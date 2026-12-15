# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""AsyncSSH backend: container SSH connections, exec, PTY sessions and SFTP.

Host-key verification is controlled per target by ``host_key_check``.  The
default (``"on"``) requires an explicit ``host_key_sha256`` pin or a
``known_hosts`` file and refuses to connect without one, which prevents
silently trusting whatever key appears on a local forwarded port. The gateway
resolves ``"accept-new"`` to a saved pin before dialing. Without a pin, ``"off"``
accepts any key and is only safe when the endpoint itself is trusted.
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import logging
import re
import socket
from dataclasses import dataclass, field
from typing import Awaitable, Protocol

import asyncssh

from .config import TargetConfig, container_login_user
from .ssh_auth import AgentError, authentication_keys

log = logging.getLogger("compute_mcp.ssh")


class SSHError(RuntimeError):
    pass


# Bounded retry and channel budget for the SFTP subsystem.  The remote sshd
# caps session channels per connection (``MaxSessions``); a burst of file
# operations on one shared connection can exhaust that budget, so opens are
# serialized, retried a few times, and capped in number.
SFTP_OPEN_MAX_ATTEMPTS = 3
SFTP_OPEN_BACKOFF_BASE = 0.25
MAX_SFTP_SESSIONS = 8

# SSH_OPEN_ADMINISTRATIVELY_PROHIBITED (code 1): the server refuses the
# subsystem outright, so retrying and redialing cannot help.
_SFTP_OPEN_PROHIBITED = asyncssh.OPEN_ADMINISTRATIVELY_PROHIBITED


class HostKeyError(SSHError):
    pass


def is_channel_open_error(exc: BaseException) -> bool:
    """Return True when *exc* is asyncssh's channel-open failure.

    ``asyncssh.ChannelOpenError`` is exported at the top level in asyncssh
    2.24.1 (and also as ``asyncssh.misc.ChannelOpenError``).  Resolve it at call
    time so the check stays correct if a future version relocates the name,
    without hard-coding a version-specific import path.
    """
    channel_open_error = getattr(asyncssh, "ChannelOpenError", None)
    return channel_open_error is not None and isinstance(exc, channel_open_error)


# A route connection can transiently refuse the next session channel while the
# previous one is still being torn down (OpenSSH MaxSessions).  A refused open
# means the command was never sent, so a bounded retry is safe.
ROUTE_SESSION_ATTEMPTS = 3
ROUTE_SESSION_BACKOFF_BASE = 0.25


async def with_channel_open_retry(
    operation,
    *,
    attempts: int = ROUTE_SESSION_ATTEMPTS,
    base_delay: float = ROUTE_SESSION_BACKOFF_BASE,
):
    """Await ``operation()``, retrying only a refused session-channel open.

    ``operation`` must open a fresh channel and run its command.  A
    ``ChannelOpenError`` is raised before the command reaches the remote side,
    so retrying cannot duplicate side effects, including for provisioning.
    Other errors propagate unchanged.
    """
    for attempt in range(1, attempts + 1):
        try:
            return await operation()
        except asyncssh.Error as exc:
            if not is_channel_open_error(exc):
                raise
            if attempt >= attempts:
                raise
            log.warning(
                "route session channel refused (%s); retry %d/%d",
                exc,
                attempt,
                attempts - 1,
            )
            await asyncio.sleep(base_delay * 2 ** (attempt - 1))


def _channel_open_message(prefix: str, exc: BaseException) -> str:
    return (
        f"{prefix} (remote sshd MaxSessions limit may be reached); consider "
        "connect_mode='dedicated' or retrying: "
        f"{exc}"
    )


async def connect_ssh(
    host: str,
    *,
    port: int,
    name: str,
    client_keys: list[str] | tuple[str, ...] | None = None,
    agent_path: str | None = None,
    identities_only: bool = False,
    passphrase: str | None = None,
    interactive: bool = False,
    connect_timeout: float = 10.0,
    **kwargs,
) -> asyncssh.SSHClientConnection:
    """Authenticate through local identities and report network failures distinctly."""
    try:
        async with authentication_keys(
            client_keys or (),
            agent_path=agent_path,
            identities_only=identities_only,
            passphrase=passphrase,
            timeout=connect_timeout,
            interactive=interactive,
        ) as keys:
            return await asyncssh.connect(
                host,
                port=port,
                client_keys=keys,
                passphrase=passphrase,
                connect_timeout=connect_timeout,
                **({"agent_path": None, "agent_forwarding": False} if agent_path is not None else {}),
                **kwargs,
            )
    except AgentError as exc:
        raise SSHError(str(exc)) from exc
    except (OSError, asyncssh.ChannelOpenError) as exc:
        network_failure = isinstance(exc, OSError) and (
            isinstance(exc, socket.gaierror)
            or exc.errno in {errno.ECONNREFUSED, errno.EHOSTUNREACH, errno.ENETUNREACH}
        )
        jump_failure = (
            isinstance(exc, asyncssh.ChannelOpenError)
            and exc.code == asyncssh.OPEN_CONNECT_FAILED
        )
        if network_failure or jump_failure:
            raise SSHError(
                f"Cannot reach target {name!r} at {host}:{port}: {exc}. "
                "Check network connectivity and the configured address/port, then retry."
            ) from exc
        if isinstance(exc, TimeoutError):
            raise SSHError(
                f"SSH connection to target {name!r} at {host}:{port} timed out. "
                "Check network connectivity and SSH authentication, then retry."
            ) from exc
        raise


@dataclass
class ManagedSession:
    id: str
    client_id: str
    target: str
    process: asyncssh.SSHClientProcess
    created_at: float
    last_activity: float
    output_buffer: bytearray = field(default_factory=bytearray)
    updated_at: float = 0.0
    exit_status: int | None = None
    closed: bool = False
    dedicated_conn: asyncssh.SSHClientConnection | None = None
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)


class _Prompter(Protocol):
    """Interactive authentication callback used by the gateway console."""

    def __call__(self, prompt: str, echo: bool) -> Awaitable[str | None]:
        ...


class InteractiveSSHClient(asyncssh.SSHClient):
    """SSH client with host-key pinning and interactive authentication.

    AsyncSSH consults :meth:`validate_host_public_key` for the host key and the
    ``password``/``kbdint`` hooks when the server requests them.  The hooks
    delegate to an injected ``prompter`` so a second factor (password, OTP, or
    an interactive challenge) can be collected by the operator console.  Without
    a prompter, or when the target does not opt in, no secret is supplied and
    key/agent authentication is used as usual.
    """

    def __init__(
        self,
        pin: str | None = None,
        prompter: _Prompter | None = None,
        accept_any: bool = False,
    ) -> None:
        self._pin = (
            _b64_normalize(pin[len("SHA256:"):] if pin.startswith("SHA256:") else pin)
            if pin
            else None
        )
        # accept_any disables identity checking entirely (host_key_check="off").
        # It only has an effect when asyncssh actually consults this hook, which
        # it does while a trusted-host-key set is present; _dial passes an empty
        # set for that case.
        self._accept_any = accept_any
        self._prompter = prompter

    def validate_host_public_key(self, host, addr, port, key) -> bool:
        if self._accept_any:
            return True
        if self._pin is None:
            return False
        actual = key.get_fingerprint("sha256")
        actual = actual[len("SHA256:"):] if actual.startswith("SHA256:") else actual
        return _b64_normalize(actual) == self._pin

    async def password_auth_requested(self) -> str | None:
        if self._prompter is None:
            return None
        return await self._prompter("Password: ", False)

    async def kbdint_auth_requested(self) -> str:
        # Advertise keyboard-interactive so the server can issue a challenge
        # (commonly used for OTP / second factor).
        return ""

    async def kbdint_challenge_received(self, name, instructions, lang, prompts):
        if self._prompter is None:
            return None
        responses = []
        for prompt, echo in prompts:
            answer = await self._prompter(prompt.rstrip(), bool(echo))
            if answer is None:
                return None
            responses.append(answer)
        return responses


# Backwards-compatible name used by earlier code paths / tests.
PinnedHostKeyClient = InteractiveSSHClient

# A per-request second factor is single use.  Submitting a one-time code more
# than once counts as a failed login at the site and can lock the account.
FACTOR_MAX_USES = 1


class FactorPrompter:
    """One-shot prompter for a per-request second factor.

    The secret is cleared as soon as it is submitted.  A second prompt, whether
    from a retry, a second DNS name in the route list, or another hop, returns
    ``None`` instead of replaying a single-use code.
    """

    def __init__(self, secret: str) -> None:
        self._secret: str | None = secret
        self._uses = 0

    @property
    def used(self) -> bool:
        return self._uses > 0

    @property
    def exhausted(self) -> bool:
        return self._uses >= FACTOR_MAX_USES

    def clear(self) -> None:
        """Drop the secret when the connect request is over.

        A key-only route can succeed without ever calling the prompter.  Clear
        it before returning the tunnel so the connection client cannot hold a
        usable factor for a later authentication request.
        """
        self._secret = None

    async def __call__(self, prompt: str, echo: bool) -> str | None:
        self._uses += 1
        if self._uses > FACTOR_MAX_USES or self._secret is None:
            log.warning(
                "route authentication: refusing to replay a single-use second "
                "factor; aborting this attempt"
            )
            return None
        secret, self._secret = self._secret, None
        return secret


def make_factor_prompter(secret: str) -> FactorPrompter:
    """Return a prompter that submits ``secret`` at most once.

    Used for a per-request second factor (password / OTP) on the gateway ->
    login-node (route) connection.  One-time codes are single use, so a second
    prompt is not answered: replaying the same code would only add a failed
    authentication attempt at the site.  The prompter therefore returns ``None``
    after the first use, which stops that auth method instead of retrying with
    the same secret.  The secret is cleared after the first submission and is
    never logged.
    """
    return FactorPrompter(secret)


def _empty_known_hosts(host: str, addr, port) -> tuple:
    # AsyncSSH expects seven sequences: trusted/revoked public keys,
    # trusted/revoked certificates, and trusted/revoked certificate subjects.
    return ((), (), (), (), (), (), ())


def _b64_normalize(value: str) -> str:
    return value.rstrip("=")


async def dial_route(
    *,
    name: str,
    host: str,
    port: int,
    username: str | tuple,
    client_keys: list[str] | tuple[str, ...] | None,
    passphrase: str | None,
    prompter: _Prompter | None,
    host_key_sha256: str | None,
    known_hosts,
    host_key_algorithms: tuple[str, ...],
    host_key_check: str = "on",
    connect_timeout: float = 10.0,
    keepalive_interval: int = 30,
    keepalive_count_max: int = 3,
    agent_path: str | None = None,
    identities_only: bool = False,
    tunnel: asyncssh.SSHClientConnection | None = None,
) -> asyncssh.SSHClientConnection:
    """Dial the gateway -> login/route host (the hop before the container).

    This is the route-first primitive node T2 (``tunnel.py``) calls before any
    container endpoint exists.  Unlike :meth:`SSHBackend._dial` it takes raw
    connection parameters instead of a :class:`TargetConfig`, and pins the
    *route* host key (``host_key_sha256`` here) independently of the container
    pin.

    ``prompter`` supplies a per-request second factor.  Authentication /
    2FA failures are wrapped in :class:`SSHError` with a message that says so
    when a prompter or passphrase was supplied.
    """
    accept_any = host_key_check == "off"
    pin = host_key_sha256

    client_factory = lambda: InteractiveSSHClient(
        pin, prompter, accept_any=accept_any
    )

    if known_hosts is not None:
        selected_known_hosts = known_hosts
    elif pin or accept_any:
        # A pin or disabled verification must not consult the user's
        # ~/.ssh/known_hosts; pass an empty trusted-key set so asyncssh still
        # calls the client hook and host_key_algorithms can restrict negotiation.
        selected_known_hosts = _empty_known_hosts
    else:
        # No explicit source and no pin: fall back to asyncssh's default
        # (~/.ssh/known_hosts); the client hook then validates against it.
        selected_known_hosts = ()

    try:
        return await connect_ssh(
            host,
            name=name,
            port=port,
            username=username,
            client_keys=client_keys,
            agent_path=agent_path,
            identities_only=identities_only,
            passphrase=passphrase,
            interactive=prompter is not None,
            known_hosts=selected_known_hosts,
            client_factory=client_factory,
            server_host_key_algs=host_key_algorithms or (),
            # Prefer the natural 2FA method.  When a server offers both
            # ``password`` and ``keyboard-interactive``, spending a single-use
            # factor on the wrong method would leave the real prompt unanswered.
            preferred_auth=("publickey", "keyboard-interactive", "password"),
            connect_timeout=connect_timeout,
            keepalive_interval=keepalive_interval,
            keepalive_count_max=keepalive_count_max,
            tunnel=tunnel,
        )
    except (asyncssh.Error, OSError) as exc:
        if prompter is not None or passphrase is not None:
            raise SSHError(
                f"SSH route connection to {name!r} failed during authentication "
                f"(interactive/2FA may be required): {exc}"
            ) from exc
        raise SSHError(f"SSH route connection to {name!r} failed: {exc}") from exc


class SSHBackend:
    """Caches one live container SSH connection per target, keyed by endpoint.

    A cached connection is only valid for the exact container endpoint
    (host:port) it was dialed to.  The container's published port can change
    after a container restart, and a refresh/recovery re-provisions to a new
    endpoint; a cached connection dialed to a stale port must never be reused.
    ``connection`` therefore records the endpoint each cached connection was
    dialed to and redials when the requested endpoint differs.
    """

    def __init__(self) -> None:
        # Maps target name -> (connection, "host:port" it was dialed to).
        self._connections: dict[str, tuple[asyncssh.SSHClientConnection, str]] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        # SFTP open serialization and channel budget, keyed by id(conn) because
        # dedicated connections are not tracked by target name.
        self._sftp_locks: dict[int, asyncio.Lock] = {}
        self._sftp_sems: dict[int, asyncio.Semaphore] = {}

    @staticmethod
    def _endpoint_key(host: str, port: int) -> str:
        return f"{host}:{port}"

    def _lock(self, target: str) -> asyncio.Lock:
        return self._locks.setdefault(target, asyncio.Lock())

    def _release_sftp_state(self, conn: asyncssh.SSHClientConnection) -> None:
        self._sftp_locks.pop(id(conn), None)
        self._sftp_sems.pop(id(conn), None)

    async def disconnect(self, target: str) -> None:
        entry = self._connections.pop(target, None)
        if entry is not None:
            conn = entry[0]
            self._release_sftp_state(conn)
            conn.close()
            with contextlib.suppress(Exception):
                await conn.wait_closed()

    async def discard_connection(
        self, name_or_conn: str | asyncssh.SSHClientConnection
    ) -> None:
        """Drop a cached connection so the next request redials.

        Accepts either a target name or a live connection object.  Used when a
        cached SHARED connection can no longer open session channels (the
        remote sshd's per-connection ``MaxSessions`` cap was reached): keeping
        it cached would make every later request fail the same way.
        """
        if isinstance(name_or_conn, str):
            name = name_or_conn
        else:
            name = self._target_for_conn(name_or_conn)
            if name is None:
                # Not a cached connection (e.g. a dedicated one owned by the
                # caller): nothing to invalidate here.
                return
        await self.disconnect(name)

    def _target_for_conn(
        self, conn: asyncssh.SSHClientConnection
    ) -> str | None:
        """Return the cached target name for *conn*, or None if not cached."""
        for cached_name, (cached_conn, _key) in self._connections.items():
            if cached_conn is conn:
                return cached_name
        return None

    async def close_all(self) -> None:
        for name in list(self._connections):
            await self.disconnect(name)

    def known_targets(self) -> list[str]:
        return list(self._connections)

    async def connection(
        self,
        target: TargetConfig,
        host: str,
        port: int,
        prompter: _Prompter | None = None,
    ) -> asyncssh.SSHClientConnection:
        async with self._lock(target.name):
            existing = self._connections.get(target.name)
            key = self._endpoint_key(host, port)
            if (
                existing is not None
                and existing[1] == key  # same endpoint a refresh did not change
                and not existing[0].is_closed()
            ):
                return existing[0]

            # No cached connection, it is dead, or it was dialed to a different
            # (stale) endpoint.  Keep the old cached connection in place until
            # the replacement is established: a failed redial must not destroy
            # a still-usable connection and turn an exec into a 502.
            old = existing
            if old is not None and not old[0].is_closed():
                log.info(
                    "target %s: redialing container connection from %s to %s; "
                    "keeping the old connection until the new one is established",
                    target.name,
                    old[1],
                    key,
                )
            try:
                conn = await self._dial(target, host, port, prompter)
            except Exception:
                if old is not None:
                    if not old[0].is_closed():
                        log.warning(
                            "target %s: container redial to %s failed; keeping "
                            "the existing connection to %s",
                            target.name,
                            key,
                            old[1],
                        )
                    else:
                        self._connections.pop(target.name, None)
                        self._release_sftp_state(old[0])
                raise
            self._connections[target.name] = (conn, key)
            if old is not None and old[0] is not conn:
                self._release_sftp_state(old[0])
                await self.close_connection(old[0])
            return conn

    async def open_connection(
        self,
        target: TargetConfig,
        host: str,
        port: int,
        prompter: _Prompter | None = None,
    ) -> asyncssh.SSHClientConnection:
        """Open a fresh, uncached SSH connection owned by the caller.

        Used by ``connect_mode = "dedicated"`` so that each exec/session gets
        its own transport and is not bounded by the remote sshd's
        ``MaxSessions`` limit on a single connection.  The caller must close it.
        """
        return await self._dial(target, host, port, prompter)

    @staticmethod
    async def close_connection(conn: asyncssh.SSHClientConnection | None) -> None:
        if conn is None:
            return
        with contextlib.suppress(Exception):
            conn.close()
        with contextlib.suppress(Exception):
            await conn.wait_closed()

    async def _dial(
        self,
        target: TargetConfig,
        host: str,
        port: int,
        prompter: _Prompter | None = None,
        passphrase: str | None = None,
        username: str | tuple | None = None,
    ) -> asyncssh.SSHClientConnection:
        # This dials the CONTAINER hop.  The container sshd accepts only its own
        # login account (``container_user``, default ``ubuntu``), which is a
        # different account from ``target.user`` (the gateway -> login/route
        # account).  When no explicit username is threaded through, resolve the
        # container user here.  The direct-transport case reaches the container
        # directly, so it too must use the container user rather than the route
        # user.
        if username is None:
            username = container_login_user(target) or ()
        # Only pass the interactive prompter when the target opts in; otherwise
        # authentication stays key/agent-only and no secret can be injected.
        active_prompter = prompter if target.interactive_auth else None
        pin = target.host_key_sha256 if target.host_key_sha256 else None
        accept_any = target.host_key_check == "off" and not pin
        if pin:
            known_hosts = _empty_known_hosts
        elif target.known_hosts:
            known_hosts = target.known_hosts
        elif accept_any:
            # Verification intentionally disabled.  Pass an empty trusted-key
            # set (not None) so asyncssh still consults the client hook, which
            # accepts any key, and so host_key_algorithms can restrict
            # negotiation if set.
            known_hosts = _empty_known_hosts
            log.warning(
                "container for target %r has host_key_check='off': accepting "
                "any host key (not recommended for shared hosts)",
                target.name,
            )
        else:
            raise HostKeyError(
                f"target {target.name!r} has no host_key_sha256 or known_hosts; "
                "refusing to connect without host-key verification "
                "(set host_key_check='off' to disable explicitly)"
            )
        client_factory = lambda: InteractiveSSHClient(
            pin, active_prompter, accept_any=accept_any
        )

        client_keys = [target.client_key] if target.client_key else []
        if target.client_public_key:
            client_keys.append(target.client_public_key)
        server_host_key_algs = target.host_key_algorithms or ()
        try:
            return await connect_ssh(
                host,
                name=target.name,
                port=port,
                username=username,
                client_keys=client_keys,
                agent_path=target.agent_path,
                identities_only=bool(target.client_public_key),
                passphrase=passphrase,
                interactive=active_prompter is not None,
                known_hosts=known_hosts,
                client_factory=client_factory,
                server_host_key_algs=server_host_key_algs,
                connect_timeout=10.0,
                keepalive_interval=30,
                keepalive_count_max=3,
            )
        except (asyncssh.Error, OSError) as exc:
            if active_prompter is not None:
                raise SSHError(
                    f"SSH connection to target {target.name!r} failed during "
                    f"authentication (interactive/2FA may be required): {exc}"
                ) from exc
            raise SSHError(f"SSH connection to target {target.name!r} failed: {exc}") from exc

    async def run(
        self,
        conn: asyncssh.SSHClientConnection,
        command: str,
        cwd: str | None = None,
        timeout: float | None = None,
        env: dict[str, str] | None = None,
        stdin: bytes | str | None = None,
    ):
        full = command
        if env:
            # Export in the *remote* shell rather than relying on the remote
            # sshd's AcceptEnv (commonly disabled), so env works everywhere.
            # Values are shell-quoted; the resulting string is interpreted by
            # the shell inside the container and never by a local shell.
            exports = " ".join(
                f"export {_sh_identifier(k)}={_shquote(str(v))};"
                for k, v in env.items()
            )
            full = f"{exports} {full}"
        if cwd:
            # The command string is intentionally interpreted by the shell
            # *inside the remote container*; it is never interpolated into a
            # local shell.
            full = f"cd {_shquote(cwd)} && {full}"
        if isinstance(stdin, str):
            stdin = stdin.encode()
        try:
            return await asyncio.wait_for(
                conn.run(full, check=False, encoding=None, input=stdin),
                timeout=timeout,
            )
        except asyncio.TimeoutError as exc:
            raise SSHError("remote command timed out") from exc
        except asyncssh.Error as exc:
            # ChannelOpenError (a subclass of asyncssh.Error) means the remote
            # sshd refused a new session channel on this connection, typically
            # because its per-connection MaxSessions cap was reached.  Drop the
            # cached connection so the next request can redial.
            if is_channel_open_error(exc):
                await self.discard_connection(conn)
                raise SSHError(
                    _channel_open_message(
                        f"{self._conn_slot(conn)}failed to open SSH session channel",
                        exc,
                    )
                ) from exc
            raise SSHError(f"{self._conn_slot(conn)}remote command failed: {exc}") from exc

    async def create_session(
        self,
        conn: asyncssh.SSHClientConnection,
        cwd: str | None,
        columns: int,
        rows: int,
        term: str = "xterm-256color",
    ) -> asyncssh.SSHClientProcess:
        command = None
        if cwd:
            command = f"cd {_shquote(cwd)} && exec ${{SHELL:-/bin/bash}} -l"
        try:
            return await conn.create_process(
                command,
                term_type=term,
                term_size=(columns, rows),
                encoding=None,
                request_pty=True,
            )
        except asyncssh.Error as exc:
            if is_channel_open_error(exc):
                await self.discard_connection(conn)
                raise SSHError(
                    _channel_open_message(
                        f"{self._conn_slot(conn)}failed to open SSH session channel",
                        exc,
                    )
                ) from exc
            raise SSHError(
                f"{self._conn_slot(conn)}failed to create PTY session: {exc}"
            ) from exc

    def _conn_slot(self, conn: asyncssh.SSHClientConnection) -> str:
        """Return a ``target-name: `` prefix for *conn* when it is cached."""
        name = self._target_for_conn(conn)
        return f"target {name!r}: " if name is not None else ""

    def _sftp_open_lock(self, conn: asyncssh.SSHClientConnection) -> asyncio.Lock:
        return self._sftp_locks.setdefault(id(conn), asyncio.Lock())

    def _sftp_sem(
        self, conn: asyncssh.SSHClientConnection, max_sessions: int
    ) -> asyncio.Semaphore:
        return self._sftp_sems.setdefault(id(conn), asyncio.Semaphore(max_sessions))

    @contextlib.asynccontextmanager
    async def sftp_client(
        self,
        conn: asyncssh.SSHClientConnection,
        max_sessions: int = MAX_SFTP_SESSIONS,
    ):
        """Open an SFTP subsystem session bounded per connection.

        At most *max_sessions* SFTP channels stay open per connection.  Channel
        opens are serialized on a per-connection lock that is held only around
        ``start_sftp_client`` (never across the backoff sleep or ``exit``), so
        concurrent file operations queue instead of racing the sshd session
        budget.  Transient channel-open failures are retried before the cached
        connection is discarded.
        """
        async with self._sftp_sem(conn, max_sessions):
            client = None
            try:
                for attempt in range(1, SFTP_OPEN_MAX_ATTEMPTS + 1):
                    async with self._sftp_open_lock(conn):
                        try:
                            client = await conn.start_sftp_client()
                            break
                        except (asyncssh.Error, OSError) as exc:
                            # A bare OSError is not retried: only asyncssh's
                            # channel-open refusal has evidence of transience.
                            transient = (
                                is_channel_open_error(exc)
                                and getattr(exc, "code", None) != _SFTP_OPEN_PROHIBITED
                            )
                            if attempt >= SFTP_OPEN_MAX_ATTEMPTS or not transient:
                                if transient:
                                    await self.discard_connection(conn)
                                    msg = _channel_open_message(
                                        f"{self._conn_slot(conn)}failed to open "
                                        "SFTP subsystem",
                                        exc,
                                    )
                                else:
                                    msg = (
                                        f"{self._conn_slot(conn)}failed to start "
                                        f"SFTP subsystem: {exc}"
                                    )
                                raise SSHError(msg) from exc
                            log.warning(
                                "sftp channel open attempt %d/%d failed on %s: %s",
                                attempt,
                                SFTP_OPEN_MAX_ATTEMPTS,
                                conn,
                                exc,
                            )
                    # The open lock is released here: backoff must not block
                    # other open attempts on the same connection.
                    await asyncio.sleep(
                        SFTP_OPEN_BACKOFF_BASE * 2 ** (attempt - 1)
                    )
                yield client
            finally:
                if client is not None:
                    with contextlib.suppress(Exception):
                        client.exit()
                    # Release the bounded slot only after the server has
                    # dropped the channel; otherwise the next open can race a
                    # connection whose session budget is still exhausted.
                    with contextlib.suppress(Exception):
                        await client.wait_closed()
                if self._target_for_conn(conn) is None:
                    # Dedicated/one-shot connections are closed by the caller
                    # after this context exits; drop their bound state now.
                    self._release_sftp_state(conn)


def _shquote(value: str) -> str:
    return "'" + value.replace("'", "'\\''") + "'"


_ENV_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _sh_identifier(name: str) -> str:
    """Validate an environment variable name so it cannot inject shell syntax."""
    if not _ENV_NAME_RE.match(name):
        raise SSHError(f"invalid environment variable name {name!r}")
    return name
