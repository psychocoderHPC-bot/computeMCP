# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Persistent PTY session manager.

Sessions are independent of each other and of the MCP request loop, so a long
build in one session never blocks another call.  Output is drained by a
background task into a bounded buffer; ``read`` returns and clears it.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import re
import secrets
import time
from typing import Awaitable, Callable, Iterable

import asyncssh

from .config import SessionConfig, TargetConfig
from .files import JobAccessError
from .session_markers import MarkerEvent, SessionMarkerParser
from .ssh_backend import ManagedSession, SSHBackend, SSHError

log = logging.getLogger("compute_mcp.sessions")

ConnectionProvider = Callable[[str], Awaitable[tuple[TargetConfig, asyncssh.SSHClientConnection]]]
JobConnectionProvider = Callable[
    [str, str], Awaitable[tuple[TargetConfig, asyncssh.SSHClientConnection]]
]
# (target name, job_id) -> authorized.  Must return False for both an unknown id
# and an id owned by another client, and runs before any connection I/O.
JobAuthorizer = Callable[[str, str], Awaitable[bool]]
# Revalidates current target and job/queue authorization before an operation;
# raises JobAccessError (or SessionNotFound) when revoked.
AccessRecheck = Callable[[], Awaitable[None]]

# Bounded graceful-close, HUP-signal and abort-confirmation windows for a PTY
# session. Dropbear only acknowledges a channel close after the remote shell
# exits, so an SSH "signal" HUP request is the escalation that terminates the
# shell while keeping the shared SSH connection open.
SESSION_CLOSE_TIMEOUT = 3.0
SESSION_SIGNAL_TIMEOUT = 1.5
SESSION_CLOSE_ABORT_TIMEOUT = 2.0
# How often the janitor scans for idle or naturally closed sessions.
SESSION_REAP_INTERVAL = 30.0

# Complete terminal control sequences removed by clean_terminal_text().  An
# unterminated sequence introducer is not consumed as a whole, but complete
# sequences embedded after it (for example a CSI inside an unterminated OSC)
# are still removed by later passes.
_ANSI_OSC_RE = re.compile(r"\x1b\](?:[^\x07\x1b]|\x1b(?!\\))*(?:\x07|\x1b\\)")
_ANSI_STRING_RE = re.compile(r"\x1b[PX^_](?:[^\x1b]|\x1b(?!\\))*(?:\x1b\\)")
_ANSI_CSI_RE = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
# Complete short escapes: optional intermediate bytes (including charset
# designations such as ESC ( B and ESC % G, and ESC # 8) plus one final byte,
# excluding string/CSI introducers so unterminated sequences stay visible.
_ANSI_OTHER_ESC_RE = re.compile(
    r"\x1b(?:[ -/]+[0-~]|(?![\[\]PX^_\\])[0-~])"
)


def clean_terminal_text(text: str) -> str:
    """Return plain display text for one decoded PTY read chunk.

    Complete OSC, DCS/SOS/PM/APC string, CSI (including bracketed-paste mode
    and paste delimiters), and short ESC sequences (such as charset
    designations, DECALN, NEL/HTS, SS2/SS3, keypad modes and reset) are
    removed, standalone BEL bytes are dropped, and CRLF is normalized to LF.
    Shell prompt text, command echo, tabs, bare CR, backspace, other C0
    controls, and U+FFFD replacement characters are kept; no backspace editing
    or screen reconstruction is attempted.  The transformation is pure and
    stateless per chunk; escape sequences or CRLF pairs split across reads are
    not joined.  An unterminated sequence introducer is not consumed as a
    whole, though complete sequences embedded after it are still removed.
    """
    text = _ANSI_OSC_RE.sub("", text)
    text = _ANSI_STRING_RE.sub("", text)
    text = _ANSI_CSI_RE.sub("", text)
    text = _ANSI_OTHER_ESC_RE.sub("", text)
    text = text.replace("\x07", "")
    return text.replace("\r\n", "\n")


class SessionError(RuntimeError):
    pass


class SessionLimitError(SessionError):
    pass


class SessionNotFound(SessionError):
    pass


class SessionForbidden(SessionError):
    pass


class SessionCloseError(SSHError):
    """The remote PTY session did not confirm channel closure."""


def _close_process_transport(process) -> None:
    """Request session-channel closure, falling back for test doubles."""
    close = getattr(process, "close", None)
    if callable(close):
        close()
        return
    channel = getattr(process, "channel", None)
    channel_close = getattr(channel, "close", None)
    if callable(channel_close):
        channel_close()
        return
    terminate = getattr(process, "terminate", None)
    if callable(terminate):
        terminate()


def _signal_process_transport(process, signal_name: str) -> bool:
    """Send an SSH channel "signal" request when the transport supports it.

    ``SSHClientProcess.send_signal`` delegates to the channel request. Some
    servers (Dropbear) keep the PTY channel open after a channel close until
    the remote shell exits; SIGHUP ends the interactive shell and lets the
    server publish exit status and CHANNEL_CLOSE. Test doubles without a
    signal method return False and use the channel close/abort path.
    """
    for candidate in (process, getattr(process, "channel", None)):
        if candidate is None:
            continue
        send_signal = getattr(candidate, "send_signal", None)
        if not callable(send_signal):
            continue
        try:
            send_signal(signal_name)
            return True
        except Exception:  # noqa: BLE001 - channel may already be closed
            continue
    return False


def _abort_process_transport(process) -> None:
    """Immediately close the session channel when graceful close stalls."""
    channel = getattr(process, "channel", None)
    abort = getattr(channel, "abort", None)
    if callable(abort):
        abort()
        return
    abort = getattr(process, "abort", None)
    if callable(abort):
        abort()
        return
    kill = getattr(process, "kill", None)
    if callable(kill):
        kill()
        return
    close = getattr(process, "close", None)
    if callable(close):
        close()
        return
    terminate = getattr(process, "terminate", None)
    if callable(terminate):
        terminate()


async def _close_remote_process(process) -> None:
    """Close a PTY process and wait for confirmed channel shutdown.

    Interactive shells ignore SIGTERM and some SSH servers do not implement
    the TERM request. OpenSSH closes the PTY and HUP the shell on channel
    close, while Dropbear holds the channel open until the shell exits: send
    an SSH "signal" HUP request first when supported, then fall back to a
    graceful channel close and finally an abort (immediate CHANNEL_CLOSE)
    for buffered/input-stalled channels. A stalled or failed wait is
    reported, never treated as closed; the shared SSH connection is never
    closed here so other jobs/sessions keep working.
    """
    wait_error: Exception | None = None
    if _signal_process_transport(process, "HUP"):
        try:
            await asyncio.wait_for(
                process.wait_closed(), timeout=SESSION_SIGNAL_TIMEOUT
            )
            return
        except asyncio.TimeoutError:
            pass
        except Exception as exc:  # noqa: BLE001 - surfaced as a close failure
            wait_error = exc
    with contextlib.suppress(Exception):
        _close_process_transport(process)
    try:
        await asyncio.wait_for(
            process.wait_closed(), timeout=SESSION_CLOSE_TIMEOUT
        )
        return
    except asyncio.TimeoutError:
        pass
    except Exception as exc:  # noqa: BLE001 - surfaced as a close failure
        if wait_error is None:
            wait_error = exc
    with contextlib.suppress(Exception):
        _abort_process_transport(process)
    try:
        await asyncio.wait_for(
            process.wait_closed(), timeout=SESSION_CLOSE_ABORT_TIMEOUT
        )
        return
    except asyncio.TimeoutError:
        if wait_error is not None:
            raise SessionCloseError(
                f"remote PTY close failed: {wait_error}"
            ) from wait_error
        raise SessionCloseError("remote PTY close timed out") from None
    except Exception as exc:  # noqa: BLE001 - surfaced as a close failure
        raise SessionCloseError(
            f"remote PTY close failed: {exc}"
        ) from exc


def _utf8_safe_read_len(
    buf: bytearray, max_bytes: int, *, closed: bool = False
) -> int:
    """Return a byte count <= max_bytes that does not split a UTF-8 sequence.

    Incomplete trailing bytes stay buffered for the next read.  When the
    buffer starts with a codepoint longer than max_bytes and the whole
    codepoint is available, return it intact instead of making no progress.
    Once the session is closed no more bytes can complete a truncated tail,
    so the remaining bytes are consumed and decoded with replacement.
    """
    end = min(max_bytes, len(buf))
    if end <= 0:
        return 0
    index = end - 1
    while index >= max(0, end - 4) and 0x80 <= buf[index] <= 0xBF:
        index -= 1
    if index < 0:
        return end
    lead = buf[index]
    if lead < 0x80:
        return end
    if 0xC2 <= lead <= 0xDF:
        need = 2
    elif 0xE0 <= lead <= 0xEF:
        need = 3
    elif 0xF0 <= lead <= 0xF4:
        need = 4
    else:
        return end
    if end - index >= need:
        return end
    if closed and len(buf) < index + need:
        return end
    if index > 0:
        return index
    if len(buf) >= need:
        return need
    return 0


def _available_read_len(
    buf: bytearray, max_bytes: int, *, closed: bool = False
) -> int:
    """Readable bytes for a request; non-positive max_bytes is unbounded."""
    if not buf:
        return 0
    limit = len(buf) if max_bytes <= 0 else max_bytes
    return _utf8_safe_read_len(buf, limit, closed=closed)


def _running_view(session: ManagedSession) -> bool | None:
    """Public foreground state: False closed, None unknown, else bool."""
    if session.closed:
        return False
    if not session.shell_integration:
        return None
    return bool(session.foreground_running or session.input_pending)


def _apply_marker_event(session: ManagedSession, event: MarkerEvent) -> None:
    if event.kind == "I":
        session.shell_integration = True
    elif event.kind == "B":
        session.foreground_running = True
        session.input_pending = False
    elif event.kind == "D":
        if session.foreground_running:
            session.command_exit_status = event.exit_status
            session.command_completed_seq += 1
        session.foreground_running = False
        session.input_pending = False


class SessionManager:
    def __init__(
        self,
        backend: SSHBackend,
        provider: ConnectionProvider,
        config: SessionConfig,
        dedicated_provider: ConnectionProvider | None = None,
        job_provider: JobConnectionProvider | None = None,
        job_authorizer: JobAuthorizer | None = None,
    ) -> None:
        self.backend = backend
        self.provider = provider
        self.dedicated_provider = dedicated_provider
        # Job-scoped provider: (target name, job_id) -> connection.  Preferred
        # when a session names a job, so PTYs on different jobs never share or
        # invalidate each other's transport.
        self.job_provider = job_provider
        # Optional pre-I/O ownership check.  Without it the job_provider is
        # responsible for refusing an unknown/foreign id.
        self.job_authorizer = job_authorizer
        self.config = config
        self._sessions: dict[str, ManagedSession] = {}
        self._readers: dict[str, asyncio.Task] = {}
        self._janitor: asyncio.Task | None = None
        # Slots reserved by creates that are still awaiting connection/PTY
        # setup.  Accounting for them under a lock prevents concurrent creates
        # from all observing the same free quota before any session is inserted.
        self._reservations: dict[str, int] = {}
        self._reservation_lock = asyncio.Lock()

    def set_config(self, config: SessionConfig) -> None:
        """Replace the live session limits without touching existing sessions.

        ``SessionConfig`` is frozen, so the single reference swap is atomic:
        creates, the idle reaper and output draining all observe either the
        previous limits or the new limits, never a partial mixture.
        """
        self.config = config

    # -- lifecycle ---------------------------------------------------------
    def start(self) -> None:
        if self._janitor is None:
            self._janitor = asyncio.create_task(self._reap_idle())

    async def stop(self) -> None:
        if self._janitor is not None:
            self._janitor.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._janitor
            self._janitor = None
        detached = self._detach_matching(lambda _session: True)
        await self.finish_detached(detached, reason="closed")

    async def close_for_target(self, target: str, reason: str = "tunnel lost") -> None:
        detached = self._detach_matching(lambda session: session.target == target)
        await self.finish_detached(detached, reason=reason)

    async def close_for_job(self, job_id: str, reason: str = "job stopped") -> int:
        """Close only sessions bound to *job_id*; other jobs keep running."""
        detached = self._detach_matching(lambda session: session.job_id == job_id)
        await self.finish_detached(detached, reason=reason)
        return len(detached)

    def _detach_session(
        self, session_id: str
    ) -> tuple[ManagedSession, asyncio.Task | None]:
        """Synchronously remove and mark one session closed before any await."""
        session = self._sessions.pop(session_id, None)
        if session is None:
            raise SessionNotFound(session_id)
        session.closed = True
        session.foreground_running = False
        session.input_pending = False
        self._flush_marker_tail(session)
        reader = self._readers.pop(session_id, None)
        if reader is not None:
            reader.cancel()
        return session, reader

    def _detach_matching(
        self, predicate: Callable[[ManagedSession], bool]
    ) -> list[tuple[ManagedSession, asyncio.Task | None]]:
        ids = [
            session_id
            for session_id, session in list(self._sessions.items())
            if predicate(session)
        ]
        detached: list[tuple[ManagedSession, asyncio.Task | None]] = []
        for session_id in ids:
            try:
                detached.append(self._detach_session(session_id))
            except SessionNotFound:
                continue
        return detached

    def detach_clients(
        self, client_ids: Iterable[str]
    ) -> list[tuple[ManagedSession, asyncio.Task | None]]:
        """Synchronously detach every session owned by *client_ids*.

        Callers revoke access by detaching all affected sessions before the
        first await, so no other revoked client can use a still-queued PTY
        while one teardown waits on remote I/O.  Finish them with
        :meth:`finish_detached`.
        """
        wanted = {str(client_id) for client_id in client_ids}
        if not wanted:
            return []
        return self._detach_matching(
            lambda session: session.client_id in wanted
        )

    async def finish_detached(
        self,
        detached: Iterable[tuple[ManagedSession, asyncio.Task | None]],
        *,
        reason: str = "closed",
    ) -> None:
        cancelled = False
        for session, reader in list(detached):
            try:
                await self._finish_session_close(session, reader, reason)
            except asyncio.CancelledError:
                # Keep tearing down every detached session; cancellation is
                # re-raised once all remote closes have completed.
                cancelled = True
            except Exception as exc:  # noqa: BLE001 - bulk cleanup continues
                log.warning(
                    "session %s close failed (%s): %s",
                    session.id,
                    reason,
                    exc,
                )
        if cancelled:
            raise asyncio.CancelledError()

    async def revoke_clients(
        self, client_ids: Iterable[str], reason: str = "access changed"
    ) -> int:
        detached = self.detach_clients(client_ids)
        await self.finish_detached(detached, reason=reason)
        return len(detached)

    async def _finish_session_close(
        self,
        session: ManagedSession,
        reader: asyncio.Task | None,
        reason: str,
    ) -> None:
        """Complete remote close even if the caller is cancelled.

        Cancelling a janitor tick or a bulk finish must not abort the remote
        PTY teardown midway.  The close runs in its own task; cancellation is
        re-raised only after that task has finished.
        """
        task = asyncio.create_task(
            self._finish_session_close_inner(session, reader, reason)
        )
        cancelled = False
        while True:
            try:
                await asyncio.shield(task)
                break
            except asyncio.CancelledError:
                cancelled = True
                if task.done():
                    break
            except Exception:
                break
        error: Exception | None = None
        if not task.cancelled():
            error = task.exception()
        if cancelled:
            if error is not None:
                log.warning(
                    "session %s close failed (%s): %s",
                    session.id,
                    reason,
                    error,
                )
            raise asyncio.CancelledError()
        if task.cancelled():
            raise asyncio.CancelledError()
        if error is not None:
            raise error

    async def _finish_session_close_inner(
        self,
        session: ManagedSession,
        reader: asyncio.Task | None,
        reason: str,
    ) -> None:
        if reader is not None:
            with contextlib.suppress(asyncio.CancelledError):
                await reader
        close_error: SessionCloseError | None = None
        try:
            await _close_remote_process(session.process)
        except SessionCloseError as exc:
            close_error = exc
        if session.dedicated_conn is not None:
            conn = session.dedicated_conn
            session.dedicated_conn = None
            try:
                await asyncio.wait_for(
                    self.backend.close_connection(conn),
                    timeout=SESSION_CLOSE_TIMEOUT,
                )
            except Exception as exc:  # noqa: BLE001 - connection cleanup
                log.warning(
                    "session %s dedicated connection close failed: %s",
                    session.id,
                    exc,
                )
            if close_error is not None:
                # Tearing down a dedicated connection also closes its channel;
                # confirm before reporting a close failure.
                try:
                    await asyncio.wait_for(
                        session.process.wait_closed(),
                        timeout=SESSION_CLOSE_ABORT_TIMEOUT,
                    )
                except Exception:
                    raise close_error
                close_error = None
        if close_error is not None:
            raise close_error
        log.info("session %s closed (%s)", session.id, reason)

    # -- operations --------------------------------------------------------
    def _client_sessions(self, client_id: str) -> list[ManagedSession]:
        """Active (not naturally closed) sessions owned by *client_id*."""
        return [
            s
            for s in self._sessions.values()
            if s.client_id == client_id and not s.closed
        ]

    async def _reserve_session_slot(self, client_id: str) -> None:
        async with self._reservation_lock:
            active = len(self._client_sessions(client_id))
            pending = self._reservations.get(client_id, 0)
            if active + pending >= self.config.max_per_client:
                raise SessionLimitError("per-client session limit reached")
            self._reservations[client_id] = pending + 1

    def _release_session_slot(self, client_id: str) -> None:
        pending = self._reservations.get(client_id, 0)
        if pending <= 1:
            self._reservations.pop(client_id, None)
        else:
            self._reservations[client_id] = pending - 1

    async def _trim_closed_sessions(self, client_id: str) -> None:
        """Evict oldest naturally closed sessions beyond the retained bound.

        Closed sessions stay readable until the client drains their final
        output, but they must not accumulate unbounded entries or buffers.
        Keep total retained sessions (active plus closed, counting pending
        creates) within ``max_per_client`` by detaching the oldest closed
        sessions and completing their teardown before publishing a new one.
        """
        detached: list[tuple[ManagedSession, asyncio.Task | None]] = []
        async with self._reservation_lock:
            active = len(self._client_sessions(client_id))
            pending = self._reservations.get(client_id, 0)
            allowed_closed = max(
                self.config.max_per_client - active - pending, 0
            )
            closed = [
                s
                for s in self._sessions.values()
                if s.client_id == client_id and s.closed
            ]
            excess = len(closed) - allowed_closed
            if excess > 0:
                closed.sort(key=lambda s: s.created_at)
                for session in closed[:excess]:
                    try:
                        detached.append(self._detach_session(session.id))
                    except SessionNotFound:
                        continue
        if detached:
            await self.finish_detached(
                detached, reason="closed session retention limit"
            )

    async def _authorize_job(self, target: str, job_id: str) -> None:
        if self.job_authorizer is None:
            return
        try:
            allowed = await self.job_authorizer(target, job_id)
        except JobAccessError:
            raise
        except Exception as exc:  # noqa: BLE001 - never become an oracle
            log.debug(
                "job authorization failed for %s/%r: %s", target, job_id, exc
            )
            raise JobAccessError() from exc
        if not allowed:
            raise JobAccessError()

    async def _recheck_operation(
        self, session: ManagedSession, recheck: AccessRecheck | None
    ) -> None:
        if recheck is not None:
            await recheck()
        elif session.job_id is not None:
            await self._authorize_job(session.target, session.job_id)

    @staticmethod
    async def _discard_process(process: asyncssh.SSHClientProcess) -> None:
        task = asyncio.create_task(_close_remote_process(process))
        cancelled = False
        while True:
            try:
                await asyncio.shield(task)
                break
            except asyncio.CancelledError:
                cancelled = True
                if task.done():
                    break
            except Exception:
                break
        error: BaseException | None
        if task.cancelled():
            error = asyncio.CancelledError()
        else:
            error = task.exception()
        if isinstance(error, SessionCloseError):
            log.warning("failed to close discarded PTY process: %s", error)
            error = None
        if cancelled:
            if error is not None:
                log.warning("failed to close discarded PTY process: %s", error)
            raise asyncio.CancelledError()
        if error is not None:
            raise error

    async def create(
        self,
        client_id: str,
        target: TargetConfig,
        cwd: str | None,
        columns: int,
        rows: int,
        *,
        job_id: str | None = None,
        recheck: AccessRecheck | None = None,
    ) -> ManagedSession:
        await self._reserve_session_slot(client_id)
        try:
            if not (1 <= columns <= 1000) or not (1 <= rows <= 1000):
                raise SessionError("invalid terminal size")

            if job_id is not None:
                job_id = str(job_id)
                if not job_id:
                    raise SessionError("job_id must be a non-empty string")
                # An explicit id is never silently replaced by a shared or private
                # default.  Refuse it before any connection work when this manager
                # has no job-scoped provider to resolve it.
                if self.job_provider is None:
                    raise SessionError(
                        "job-scoped session requested but no job provider is configured"
                    )
                await self._authorize_job(target.name, job_id)
            if recheck is not None:
                await recheck()

            dedicated_conn = None
            process = None
            try:
                if job_id is not None:
                    _, conn = await self.job_provider(target.name, job_id)
                elif target.connect_mode == "dedicated" and self.dedicated_provider is not None:
                    _, conn = await self.dedicated_provider(target.name)
                    dedicated_conn = conn
                else:
                    _, conn = await self.provider(target.name)
                process = await self.backend.create_session(conn, cwd, columns, rows)
                try:
                    # Bound retained closed-but-readable sessions before publishing
                    # the new one.  This runs before the final rechecks so no await
                    # separates authorization revalidation from the synchronous
                    # session insert below.
                    await self._trim_closed_sessions(client_id)
                    # Revalidate target and job/queue authorization after the awaits
                    # and before publishing the session.  A config reload may revoke
                    # the client while the backend is creating the PTY.  Run the job
                    # check first and the caller's live-state recheck LAST: recheck
                    # resolves the current live client/config atomically, and there is
                    # no await between its return and the synchronous session insert,
                    # so a reload's synchronous detach/publication cannot interleave.
                    if job_id is not None:
                        await self._authorize_job(target.name, job_id)
                    if recheck is not None:
                        await recheck()
                    now = time.time()
                    session_id = secrets.token_urlsafe(18)
                    marker_token = getattr(process, "computemcp_shell_marker", None)
                    marker_parser = None
                    if isinstance(marker_token, str) and marker_token:
                        try:
                            marker_parser = SessionMarkerParser(marker_token)
                        except ValueError:
                            marker_token = None
                    else:
                        marker_token = None
                    session = ManagedSession(
                        id=session_id,
                        client_id=client_id,
                        target=target.name,
                        process=process,
                        created_at=now,
                        last_activity=now,
                        dedicated_conn=dedicated_conn,
                        job_id=job_id,
                        marker_token=marker_token,
                        marker_parser=marker_parser,
                    )
                    self._sessions[session_id] = session
                    self._readers[session_id] = asyncio.create_task(
                        self._drain(session)
                    )
                    process = None
                except BaseException:
                    if process is not None:
                        await self._discard_process(process)
                        process = None
                    raise
            except BaseException:
                if dedicated_conn is not None:
                    conn = dedicated_conn
                    dedicated_conn = None
                    with contextlib.suppress(BaseException):
                        await self.backend.close_connection(conn)
                raise
            log.info(
                "session %s created for client %s on %s (%s)",
                session_id,
                client_id,
                target.name,
                "dedicated" if dedicated_conn is not None else "shared",
            )
            return session
        finally:
            self._release_session_slot(client_id)

    def _get(
        self, session_id: str, client_id: str, *, admin: bool = False
    ) -> ManagedSession:
        session = self._sessions.get(session_id)
        if session is None:
            raise SessionNotFound(session_id)
        if not admin and session.client_id != client_id:
            # Do not reveal whether the session exists.
            raise SessionNotFound(session_id)
        return session

    def get_public(
        self, session_id: str, client_id: str, *, admin: bool = False
    ) -> ManagedSession:
        return self._get(session_id, client_id, admin=admin)

    async def close_all_for_client(self, client_id: str, reason: str = "admin") -> int:
        return await self.revoke_clients([client_id], reason=reason)

    async def write(
        self,
        session_id: str,
        client_id: str,
        data: str | bytes,
        *,
        recheck: AccessRecheck | None = None,
    ) -> int:
        session = self._get(session_id, client_id)
        if session.closed:
            raise SessionError("session is closed")
        await self._recheck_operation(session, recheck)
        if self._sessions.get(session_id) is not session:
            raise SessionNotFound(session_id)
        if session.closed:
            raise SessionError("session is closed")
        payload = data.encode() if isinstance(data, str) else data
        session.process.stdin.write(payload)
        if session.marker_token is not None and (
            b"\n" in payload or b"\r" in payload
        ):
            session.input_pending = True
            # A new command supersedes any completion the caller has not read
            # yet; waiting for this command must not wake on the old one.
            session.completion_acked_seq = session.command_completed_seq
        session.last_activity = time.time()
        return len(payload)

    async def read(
        self,
        session_id: str,
        client_id: str,
        max_bytes: int,
        wait: float = 0.0,
        *,
        clean: bool = False,
        recheck: AccessRecheck | None = None,
    ) -> dict:
        session = self._get(session_id, client_id)
        await self._recheck_operation(session, recheck)
        if self._sessions.get(session_id) is not session:
            raise SessionNotFound(session_id)
        session.last_activity = time.time()
        if wait > 0:
            # Block until there is new output, the session closes, a
            # foreground command completes, or timeout, then report whatever
            # arrived.  Mirrors a waiting PTY read so an agent watching a
            # build does not have to poll + sleep.  Incomplete UTF-8 prefixes
            # do not count as output, so wait for readable bytes.
            deadline = time.monotonic() + wait
            while (
                _available_read_len(
                    session.output_buffer, max_bytes, closed=session.closed
                ) <= 0
                and not session.closed
                and session.command_completed_seq <= session.completion_acked_seq
                and time.monotonic() < deadline
            ):
                # A waiting reader is active use; keep the janitor from
                # reaping the session while it is blocked in this wait.
                session.last_activity = time.time()
                await asyncio.sleep(0.1)
                session.last_activity = time.time()
        # Revalidate after any wait before returning/draining buffered output:
        # a revocation during the wait detaches the session and must not leak
        # already-buffered data.
        await self._recheck_operation(session, recheck)
        if self._sessions.get(session_id) is not session:
            raise SessionNotFound(session_id)
        buf = session.output_buffer
        length = _available_read_len(buf, max_bytes, closed=session.closed)
        chunk = bytes(buf[:length])
        del buf[:length]
        # This read reports the latest foreground state (including any
        # unconsumed completion), so mark that completion consumed.
        session.completion_acked_seq = session.command_completed_seq
        result = {
            "session_id": session.id,
            "data": chunk.decode("utf-8", errors="replace"),
            "encoding": "utf-8-replace",
            "exit_status": session.exit_status,
            "closed": session.closed,
            "buffered_bytes": len(buf),
            "running": _running_view(session),
            "command_exit_status": session.command_exit_status,
            "shell_integration": session.shell_integration,
        }
        if clean:
            result["text"] = clean_terminal_text(result["data"])
        return result

    async def resize(
        self,
        session_id: str,
        client_id: str,
        columns: int,
        rows: int,
        *,
        recheck: AccessRecheck | None = None,
    ) -> None:
        session = self._get(session_id, client_id)
        if session.closed:
            raise SessionError("session is closed")
        if not (1 <= columns <= 1000) or not (1 <= rows <= 1000):
            raise SessionError("invalid terminal size")
        await self._recheck_operation(session, recheck)
        if self._sessions.get(session_id) is not session:
            raise SessionNotFound(session_id)
        if session.closed:
            raise SessionError("session is closed")
        session.process.channel.change_terminal_size(columns, rows)
        session.last_activity = time.time()

    async def close(
        self,
        session_id: str,
        owner: str | None,
        reason: str = "closed",
        *,
        recheck: AccessRecheck | None = None,
    ) -> None:
        session = self._sessions.get(session_id)
        if session is None:
            raise SessionNotFound(session_id)
        if owner is not None and session.client_id != owner:
            raise SessionForbidden(session_id)
        if recheck is not None:
            await recheck()
        if self._sessions.get(session_id) is not session:
            raise SessionNotFound(session_id)
        closed_session, reader = self._detach_session(session_id)
        await self._finish_session_close(closed_session, reader, reason)

    def _public(self, s: ManagedSession, now: float) -> dict:
        return {
            "session_id": s.id,
            "client": s.client_id,
            "target": s.target,
            "age": round(now - s.created_at, 3),
            "idle": round(now - s.last_activity, 3),
            "closed": s.closed,
            "exit_status": s.exit_status,
            "buffered_bytes": len(s.output_buffer),
            "running": _running_view(s),
            "command_exit_status": s.command_exit_status,
            "shell_integration": s.shell_integration,
            "connection": "dedicated" if s.dedicated_conn is not None else "shared",
            "job_id": s.job_id,
        }

    def list(
        self,
        client_id: str,
        target: str | None = None,
        *,
        job_id: str | None = None,
    ) -> list[dict]:
        now = time.time()
        return [
            self._public(s, now)
            for s in self._sessions.values()
            if s.client_id == client_id
            and (target is None or s.target == target)
            and (job_id is None or s.job_id == job_id)
        ]

    def list_all(
        self,
        target: str | None = None,
        client_id: str | None = None,
        *,
        job_id: str | None = None,
    ) -> list[dict]:
        now = time.time()
        return [
            self._public(s, now)
            for s in self._sessions.values()
            if (target is None or s.target == target)
            and (client_id is None or s.client_id == client_id)
            and (job_id is None or s.job_id == job_id)
        ]

    def count_for_client(self, client_id: str) -> int:
        return len(self._client_sessions(client_id))

    def count_for_target(self, target: str) -> int:
        return sum(
            1
            for s in self._sessions.values()
            if s.target == target and not s.closed
        )

    # -- internals ---------------------------------------------------------
    def _append_output(self, session: ManagedSession, data: bytes) -> None:
        if not data:
            return
        buf = session.output_buffer
        buf.extend(data)
        overflow = len(buf) - self.config.output_buffer_bytes
        if overflow > 0:
            del buf[:overflow]

    def _flush_marker_tail(self, session: ManagedSession) -> None:
        parser = session.marker_parser
        if parser is None:
            return
        tail = parser.flush()
        self._append_output(session, tail)

    async def _drain(self, session: ManagedSession) -> None:
        try:
            while True:
                try:
                    data = await session.process.stdout.read(65536)
                except (asyncssh.Error, OSError):
                    break
                if not data:
                    break
                parser = session.marker_parser
                if parser is not None:
                    visible, events = parser.feed(data)
                    for event in events:
                        _apply_marker_event(session, event)
                    self._append_output(session, visible)
                else:
                    self._append_output(session, data)
                session.updated_at = time.time()
            self._flush_marker_tail(session)
            with contextlib.suppress(Exception):
                await session.process.wait_closed()
            rc = session.process.exit_status
            session.exit_status = rc
            session.closed = True
            session.foreground_running = False
            session.input_pending = False
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            log.exception("session %s reader failed", session.id)
            self._flush_marker_tail(session)
            session.closed = True
            session.foreground_running = False
            session.input_pending = False

    async def _reap_idle(self) -> None:
        try:
            while True:
                await asyncio.sleep(SESSION_REAP_INTERVAL)
                await self._reap_idle_once()
        except asyncio.CancelledError:
            raise

    async def _reap_idle_once(self, now: float | None = None) -> int:
        if now is None:
            now = time.time()
        reaped = 0
        for session_id, session in list(self._sessions.items()):
            if now - session.last_activity > self.config.idle_timeout:
                try:
                    await self.close(
                        session_id, owner=None, reason="idle timeout"
                    )
                    reaped += 1
                except SessionError:
                    pass
                except Exception as exc:  # noqa: BLE001
                    log.warning(
                        "idle session %s close failed: %s",
                        session_id,
                        exc,
                    )
        return reaped
