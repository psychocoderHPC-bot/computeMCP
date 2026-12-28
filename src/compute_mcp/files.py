# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""SFTP file operations inside a remote development container.

Every path is a path inside the selected container.  The gateway host
filesystem is never exposed: all operations go through the SSH connection's
SFTP subsystem.

The module keeps two layers:

* ``stat``/``read``/``write``/... are the small, stateless helpers that operate
  on an already-open :class:`asyncssh.SFTPClient`.
* :class:`FileService` is the job-scoped entry point.  Every public operation
  takes an explicit ``job_id`` and resolves it through injected async callables
  before touching the network.  The gateway injects those callables, so this
  module never decides which job is the caller's default: an omitted
  ``job_id`` is a caller error, not an implicit private-job selection.
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import logging
import posixpath
import secrets
import stat as stat_module
from collections.abc import AsyncIterable, AsyncIterator, Awaitable, Callable
from typing import Any

import asyncssh
from aiohttp import web

from .ssh_backend import SSHError
from .tar_stream import (
    build_extract_command,
    close_process,
    stream_tar_to_process,
)

log = logging.getLogger("compute_mcp.files")

MAX_INLINE_READ = 8 * 1024 * 1024
DEFAULT_MAX_SFTP_SESSIONS = 8

# Public message shared by every unknown or foreign job id.  The gateway must
# not add detail that would let a caller distinguish "does not exist" from
# "exists but belongs to someone else".
JOB_ACCESS_DENIED_MESSAGE = "job not found or not accessible"

# Bounded public message for an absent remote path.  It never echoes the
# caller path or raw SFTP error text, which can contain host-side details.
REMOTE_PATH_NOT_FOUND_MESSAGE = "remote path not found"

_MISSING_PATH_ERRORS = (
    asyncssh.SFTPNoSuchFile,
    asyncssh.SFTPNoSuchPath,
)


class JobAccessError(RuntimeError):
    """One indistinguishable error for an unknown or foreign job id.

    The gateway maps this to its public authorization failure.  Deliberately
    not an :class:`~compute_mcp.ssh_backend.SSHError`: an inaccessible job is
    an authorization result, not an upstream SSH failure.
    """

    def __init__(self) -> None:
        super().__init__(JOB_ACCESS_DENIED_MESSAGE)


class RemotePathNotFound(SSHError):
    """A requested remote file or directory does not exist.

    The gateway maps this to a bounded 404 ``not_found`` client error instead
    of an upstream transport failure.  It remains an :class:`SSHError` for
    callers that catch the shared file-operation error type.
    """

    def __init__(self) -> None:
        super().__init__(REMOTE_PATH_NOT_FOUND_MESSAGE)


class UploadTooLarge(Exception):
    """A streamed upload exceeded the configured request body limit."""

    def __init__(self) -> None:
        super().__init__("request body exceeds the permitted size")


ConnectionResolver = Callable[[str], Awaitable[asyncssh.SSHClientConnection]]
JobAuthorizer = Callable[[str], Awaitable[bool]]


def _sftp_error(exc: Exception) -> SSHError:
    if isinstance(exc, _MISSING_PATH_ERRORS):
        return RemotePathNotFound()
    if isinstance(exc, asyncssh.SFTPError):
        return SSHError(f"SFTP error: {exc}")
    return SSHError(f"file operation failed: {exc}")


async def _read_bounded(handle: Any, max_bytes: int) -> bytes:
    """Read *handle* in bounded chunks, rejecting more than *max_bytes*.

    The stat size is only a hint: a stream can grow after ``stat`` or report a
    zero size.  Count the bytes actually read and stop before buffering more
    than the configured bound.
    """
    chunks: list[bytes] = []
    total = 0
    while True:
        request = min(65536, max_bytes - total + 1)
        chunk = await handle.read(request)
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            raise SSHError(
                f"file is too large for an inline read ({total} > "
                f"{max_bytes} bytes); use download"
            )
        chunks.append(chunk)
    return b"".join(chunks)


async def read(
    sftp: asyncssh.SFTPClient,
    path: str,
    *,
    max_bytes: int = MAX_INLINE_READ,
) -> tuple[bytes, dict]:
    if max_bytes < 0:
        raise ValueError("max_bytes must be non-negative")
    try:
        info = await sftp.stat(path)
        if _type_of(info) != "file":
            raise SSHError("not a regular file")
        async with sftp.open(path, "rb") as handle:
            data = await _read_bounded(handle, max_bytes)
    except (asyncssh.Error, OSError) as exc:
        raise _sftp_error(exc) from exc
    return data, _stat_dict(path, info)


async def write(sftp: asyncssh.SFTPClient, path: str, content: bytes) -> dict:
    try:
        async with sftp.open(path, "wb") as handle:
            await handle.write(content)
        info = await sftp.stat(path)
    except (asyncssh.Error, OSError) as exc:
        raise _sftp_error(exc) from exc
    return _stat_dict(path, info)


async def _remove_quietly(sftp: Any, path: str) -> None:
    remove = getattr(sftp, "remove", None)
    if remove is None:
        return
    try:
        await remove(path)
    except Exception as exc:
        log.warning("failed to remove temporary remote path %s: %s", path, exc)


# ``posix_rename`` exists on every AsyncSSH client object even when the peer
# only speaks SFTPv3 without the OpenSSH extension; it then raises
# SFTPOpUnsupported.  A safe equivalent is a local ENOSYS/EOPNOTSUPP failure
# from an older client or shim.  In either case plain rename is the fallback.
_POSIX_RENAME_UNSUPPORTED_ERRNOS = frozenset(
    errno_value
    for name in ("ENOSYS", "EOPNOTSUPP", "ENOTSUP")
    if (errno_value := getattr(errno, name, None)) is not None
)


async def _existing_path(sftp: Any, path: str) -> Any | None:
    """Return lstat attributes for *path*, or None when it does not exist."""
    lstat_fn = getattr(sftp, "lstat", None) or getattr(sftp, "stat", None)
    if lstat_fn is None:
        return None
    try:
        return await lstat_fn(path)
    except _MISSING_PATH_ERRORS:
        return None
    except OSError as exc:
        if exc.errno == errno.ENOENT:
            return None
        raise


async def _plain_rename_overwriting(
    sftp: Any, source: str, destination: str
) -> None:
    """Rename with SFTPv3 semantics, which reject an existing destination.

    Move an existing destination aside first, then rename the source into
    place.  If the source rename fails the original destination is restored,
    and the backup is removed only after the replacement succeeded.  An
    existing directory destination is rejected before any rename because the
    backup cleanup cannot remove directories.
    """
    existing = await _existing_path(sftp, destination)
    if existing is None:
        await sftp.rename(source, destination)
        return
    if stat_module.S_ISDIR(getattr(existing, "permissions", None) or 0):
        raise SSHError(
            f"cannot replace remote directory {destination} with a file"
        )
    directory, base = posixpath.split(destination)
    backup = posixpath.join(
        directory,
        f".{base or 'file'}.computeMCP-replace-{secrets.token_hex(8)}.bak",
    )
    await sftp.rename(destination, backup)
    try:
        await sftp.rename(source, destination)
    except BaseException as rename_error:
        try:
            await sftp.rename(backup, destination)
        except Exception as restore_error:
            message = (
                f"failed to replace {destination} and could not restore "
                f"backup {backup}: replace failed with {rename_error}; "
                f"restore failed with {restore_error}; restore the original "
                f"file manually from {backup}"
            )
            log.error("%s", message)
            raise SSHError(message) from rename_error
        raise
    await _remove_quietly(sftp, backup)


async def _replace_file(sftp: Any, source: str, destination: str) -> None:
    posix_rename = getattr(sftp, "posix_rename", None)
    if posix_rename is not None:
        try:
            await posix_rename(source, destination)
            return
        except asyncssh.SFTPOpUnsupported:
            pass
        except OSError as exc:
            if exc.errno not in _POSIX_RENAME_UNSUPPORTED_ERRNOS:
                raise
    await _plain_rename_overwriting(sftp, source, destination)


async def upload(
    sftp: asyncssh.SFTPClient,
    path: str,
    source: Any,
    *,
    append: bool = False,
    parents: bool = False,
    chunk_size: int = 262144,
    max_bytes: int | None = None,
    content_length: int | None = None,
) -> dict:
    """Stream *source* into *path* through a temporary sibling file.

    The body is written chunk-by-chunk without buffering it on the gateway.  A
    configured ``max_bytes`` bound is enforced both from a trustworthy
    ``content_length`` before any I/O and by counting every streamed chunk.
    An oversized or failed stream removes the temporary file and leaves the
    destination untouched.  Only a completely written, in-limit temporary file
    replaces the destination (or is appended to it for ``append=True``).
    """
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    if (
        max_bytes is not None
        and content_length is not None
        and content_length > max_bytes
    ):
        raise UploadTooLarge()
    if parents:
        parent = posixpath.dirname(path)
        if parent:
            with contextlib.suppress(Exception):
                await sftp.makedirs(parent, exist_ok=True)
    existing_permissions = None
    if not append:
        stat_fn = getattr(sftp, "stat", None)
        if stat_fn is not None:
            try:
                attrs = await stat_fn(path)
                existing_permissions = getattr(attrs, "permissions", None)
            except Exception:  # noqa: BLE001 - best effort mode preservation
                existing_permissions = None
    directory, base = posixpath.split(path)
    temp_name = f".{base or 'upload'}.computeMCP-upload-{secrets.token_hex(8)}.tmp"
    temp_path = posixpath.join(directory, temp_name)
    written = 0
    temp_created = False
    try:
        try:
            handle = sftp.open(temp_path, "wb")
        except (asyncssh.Error, OSError) as exc:
            raise _sftp_error(exc) from exc
        temp_created = True
        try:
            async with handle as out:
                async for chunk in _iter_source(source, chunk_size):
                    if max_bytes is not None and written + len(chunk) > max_bytes:
                        raise UploadTooLarge()
                    await out.write(chunk)
                    written += len(chunk)
        except UploadTooLarge:
            raise
        except (asyncssh.Error, OSError) as exc:
            raise _sftp_error(exc) from exc
        if append:
            try:
                async with sftp.open(temp_path, "rb") as inp:
                    async with sftp.open(path, "ab") as out:
                        while True:
                            chunk = await inp.read(chunk_size)
                            if not chunk:
                                break
                            await out.write(chunk)
            except (asyncssh.Error, OSError) as exc:
                raise _sftp_error(exc) from exc
            await _remove_quietly(sftp, temp_path)
            temp_created = False
        else:
            if existing_permissions is not None:
                chmod_fn = getattr(sftp, "chmod", None)
                if chmod_fn is not None:
                    with contextlib.suppress(Exception):
                        await chmod_fn(
                            temp_path, existing_permissions & 0o7777
                        )
            try:
                await _replace_file(sftp, temp_path, path)
            except (asyncssh.Error, OSError) as exc:
                raise _sftp_error(exc) from exc
            temp_created = False
        info = await _stat(sftp, path)
    except BaseException:
        if temp_created:
            await _remove_quietly(sftp, temp_path)
        raise
    return {"path": path, "written": written, "stat": info}


async def list_dir(sftp: asyncssh.SFTPClient, path: str) -> list[dict]:
    try:
        names = await sftp.readdir(path)
    except (asyncssh.Error, OSError) as exc:
        raise _sftp_error(exc) from exc
    entries = []
    for entry in names:
        name = entry.filename
        if name in (".", ".."):
            continue
        entries.append(
            {
                "name": name,
                "path": posixpath.join(path, name),
                "type": _type_of(entry.attrs),
                "size": entry.attrs.size,
                "mode": oct(entry.attrs.permissions & 0o7777) if entry.attrs.permissions else None,
            }
        )
    entries.sort(key=lambda item: (item["type"] != "directory", item["name"]))
    return entries


async def stat(sftp: asyncssh.SFTPClient, path: str) -> dict:
    try:
        info = await sftp.stat(path)
    except (asyncssh.Error, OSError) as exc:
        raise _sftp_error(exc) from exc
    return _stat_dict(path, info)


async def mkdir(sftp: asyncssh.SFTPClient, path: str) -> dict:
    try:
        await sftp.makedirs(path, exist_ok=False)
    except (asyncssh.Error, OSError) as exc:
        raise _sftp_error(exc) from exc
    return {"path": path, "created": True}


async def remove(sftp: asyncssh.SFTPClient, path: str) -> dict:
    try:
        info = await sftp.lstat(path)
        if stat_module.S_ISDIR(info.permissions) if info.permissions else False:
            await sftp.rmtree(path)
        else:
            # remove/unlink works for regular files, special files and
            # symlinks (including dangling and symlink-to-directory links)
            # without touching the link target.
            await sftp.remove(path)
    except (asyncssh.Error, OSError) as exc:
        raise _sftp_error(exc) from exc
    return {"path": path, "removed": True}


async def rename(sftp: asyncssh.SFTPClient, source: str, destination: str) -> dict:
    try:
        await sftp.rename(source, destination)
    except (asyncssh.Error, OSError) as exc:
        raise _sftp_error(exc) from exc
    return {"source": source, "destination": destination, "renamed": True}


async def chmod(sftp: asyncssh.SFTPClient, path: str, mode: int) -> dict:
    try:
        await sftp.chmod(path, mode)
    except (asyncssh.Error, OSError) as exc:
        raise _sftp_error(exc) from exc
    return {"path": path, "mode": oct(mode)}


def parse_mode(mode: str | int) -> int:
    """Accept ``644``, ``"644"`` or ``"0o644"`` and return an int mode."""
    if isinstance(mode, bool):
        raise SSHError(f"invalid mode {mode!r}")
    if isinstance(mode, int):
        if not 0 <= mode <= 0o7777:
            raise SSHError(f"mode out of range: {mode!r}")
        return mode
    text = str(mode).strip().lower()
    if text.startswith("0o"):
        text = text[2:]
    try:
        value = int(text, 8)
    except ValueError as exc:
        raise SSHError(f"invalid mode {mode!r}") from exc
    if not 0 <= value <= 0o7777:
        raise SSHError(f"mode out of range: {mode!r}")
    return value


# Internal aliases so the service methods can call the stateless helpers even
# though the method names are the same.  A method body resolves unqualified
# names globally, but explicit aliases keep the intent obvious to reviewers.
_stat = stat
_upload = upload
_list_dir = list_dir
_read = read
_write = write
_mkdir = mkdir
_remove = remove
_rename = rename
_chmod = chmod


@contextlib.asynccontextmanager
async def _default_sftp_session(conn: asyncssh.SSHClientConnection):
    """Open one SFTP channel on *conn* and close it on exit."""
    client = await conn.start_sftp_client()
    try:
        yield client
    finally:
        with contextlib.suppress(Exception):
            client.exit()
        with contextlib.suppress(Exception):
            await client.wait_closed()


SftpSessionFactory = Callable[
    [asyncssh.SSHClientConnection], Any
]
ExecSessionFactory = Callable[
    [asyncssh.SSHClientConnection, str], Any
]


@contextlib.asynccontextmanager
async def _default_exec_session(
    conn: asyncssh.SSHClientConnection, command: str
):
    """Open one exec channel for a streaming command and always clean up."""
    try:
        process = await conn.create_process(
            command,
            encoding=None,
            request_pty=False,
            stdin=asyncssh.PIPE,
            stdout=asyncssh.PIPE,
            stderr=asyncssh.PIPE,
        )
    except (asyncssh.Error, OSError) as exc:
        raise SSHError(f"failed to open SSH session channel: {exc}") from exc
    try:
        yield process
    finally:
        await close_process(process)


class _JobState:
    """Per-job SFTP bookkeeping, never shared between jobs."""

    __slots__ = ("lock", "sem", "active", "closing", "established")

    def __init__(self, max_sessions: int) -> None:
        self.lock = asyncio.Lock()
        self.sem = asyncio.Semaphore(max_sessions)
        self.active = 0
        self.closing = False
        # False until connection resolution succeeds.  A state that never
        # reached an operation must be dropped when its last caller leaves.
        self.established = False


class FileService:
    """Job-scoped file operations with injected resolution and authorization.

    ``resolve_job`` and ``authorize_job`` are supplied by the gateway.  Their
    contract:

    * ``authorize_job(job_id) -> bool`` returns ``False`` for an unknown id and
      for an id owned by another client.  It runs before any connection lookup
      or network I/O and must not distinguish the two cases.
    * ``resolve_job(job_id) -> connection`` returns the job-owned SSH
      connection.  It is only called after authorization succeeds.
    * ``sftp_session(connection)`` is an optional async context-manager factory
      returning an SFTP client.  The default opens ``start_sftp_client`` and
      closes the channel; the gateway may pass ``SSHBackend.sftp_client`` to
      keep its retry and channel-budget behaviour.
    """

    def __init__(
        self,
        resolve_job: ConnectionResolver,
        authorize_job: JobAuthorizer,
        *,
        max_sessions: int = DEFAULT_MAX_SFTP_SESSIONS,
        sftp_session: SftpSessionFactory | None = None,
        exec_session: ExecSessionFactory | None = None,
    ) -> None:
        if max_sessions < 1:
            raise ValueError("max_sessions must be positive")
        self.resolve_job = resolve_job
        self.authorize_job = authorize_job
        self.max_sessions = max_sessions
        self._sftp_session = sftp_session or _default_sftp_session
        self._exec_session = exec_session or _default_exec_session
        self._states: dict[str, _JobState] = {}

    # -- lifecycle ---------------------------------------------------------
    def _require_job_id(self, job_id: str | None) -> str:
        if job_id is None:
            # A missing id is a bug in the caller, not a signal to pick a
            # private job.  The gateway resolves the shared default first.
            raise ValueError(
                "job_id is required; resolve the shared or explicit job "
                "before calling a file operation"
            )
        text = str(job_id)
        if not text:
            raise ValueError("job_id must be a non-empty string")
        return text

    def _state(self, job_id: str) -> _JobState:
        state = self._states.get(job_id)
        if state is None:
            state = _JobState(self.max_sessions)
            self._states[job_id] = state
        return state

    def _release(self, job_id: str, state: _JobState) -> None:
        state.active -= 1
        if state.active <= 0 and (state.closing or not state.established):
            if self._states.get(job_id) is state:
                self._states.pop(job_id, None)

    async def close_job(self, job_id: str) -> bool:
        """Drop the per-job SFTP state for *job_id* only.

        In-flight operations hold their own ``_JobState`` reference and finish
        (or fail with their job's connection); the state is removed once the
        last one leaves.  No other job's state, connection or channel is
        touched.  Returns ``True`` when state existed.
        """
        job_id = self._require_job_id(job_id)
        state = self._states.get(job_id)
        if state is None:
            return False
        state.closing = True
        if state.active <= 0:
            self._states.pop(job_id, None)
        return True

    async def close_all(self) -> None:
        """Retire all per-job state; used by gateway shutdown."""
        for job_id in list(self._states):
            await self.close_job(job_id)

    def job_count(self) -> int:
        return len(self._states)

    # -- resolution --------------------------------------------------------
    async def _authorize(self, job_id: str) -> None:
        try:
            allowed = await self.authorize_job(job_id)
        except JobAccessError:
            raise
        except Exception as exc:  # noqa: BLE001 - never become an oracle
            log.debug("job authorization failed for %r: %s", job_id, exc)
            raise JobAccessError() from exc
        if not allowed:
            raise JobAccessError()

    async def _resolve(self, job_id: str) -> asyncssh.SSHClientConnection:
        try:
            conn = await self.resolve_job(job_id)
        except (KeyError, LookupError, web.HTTPNotFound) as exc:
            # A lookup race must not turn into "this id used to exist", and a
            # resolver 404 must not leak its own message or escape the gateway
            # error mapping.
            raise JobAccessError() from exc
        if conn is None:
            raise JobAccessError()
        return conn

    @contextlib.asynccontextmanager
    async def _channel(self, job_id: str | None, opener):
        job_id = self._require_job_id(job_id)
        # Authorization strictly precedes resolution and any network I/O.
        await self._authorize(job_id)
        # Publish per-job state before awaiting resolution so close_job() can
        # retire this job while the first lookup is still in flight.  _release
        # discards unestablished state when resolution fails.
        state = self._state(job_id)
        state.active += 1
        try:
            if state.closing:
                raise JobAccessError()
            conn = await self._resolve(job_id)
            if state.closing:
                raise JobAccessError()
            state.established = True
            async with state.sem:
                if state.closing:
                    raise JobAccessError()
                async with contextlib.AsyncExitStack() as stack:
                    # The lock only guards opening the channel.  It is never
                    # held across a transfer, so a slow read on this job does
                    # not block another job (each job has its own lock/sem).
                    async with state.lock:
                        channel = await stack.enter_async_context(opener(conn))
                    yield channel
        finally:
            self._release(job_id, state)

    @contextlib.asynccontextmanager
    async def _sftp(self, job_id: str | None):
        async with self._channel(job_id, self._sftp_session) as sftp:
            yield sftp

    # -- operations --------------------------------------------------------
    async def stat(self, job_id: str | None, path: str) -> dict:
        async with self._sftp(job_id) as sftp:
            return await _stat(sftp, path)

    async def list_dir(self, job_id: str | None, path: str) -> list[dict]:
        async with self._sftp(job_id) as sftp:
            return await _list_dir(sftp, path)

    async def read(
        self,
        job_id: str | None,
        path: str,
        *,
        max_bytes: int = MAX_INLINE_READ,
    ) -> tuple[bytes, dict]:
        if max_bytes < 0:
            raise ValueError("max_bytes must be non-negative")
        async with self._sftp(job_id) as sftp:
            info = await _stat(sftp, path)
            if info.get("type") != "file":
                raise SSHError("not a regular file")
            size = info.get("size")
            if size is not None and size > max_bytes:
                raise SSHError(
                    f"file is too large for an inline read ({size} > "
                    f"{max_bytes} bytes); use download"
                )
            data, info = await _read(sftp, path, max_bytes=max_bytes)
            return data, info

    async def write(
        self, job_id: str | None, path: str, content: bytes
    ) -> dict:
        async with self._sftp(job_id) as sftp:
            return await _write(sftp, path, content)

    async def upload(
        self,
        job_id: str | None,
        path: str,
        source: Any,
        *,
        append: bool = False,
        parents: bool = False,
        chunk_size: int = 262144,
        max_bytes: int | None = None,
        content_length: int | None = None,
    ) -> dict:
        """Stream *source* into *path* without buffering the whole body.

        *source* may be an object with an async ``readany()`` (an aiohttp
        request body), an async iterable of ``bytes``, an object with an async
        ``read(n)``, or a sync iterable of ``bytes``.  ``max_bytes`` bounds the
        streamed body; an oversized transfer removes its temporary file and
        leaves the destination unchanged.
        """
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        async with self._sftp(job_id) as sftp:
            return await _upload(
                sftp,
                path,
                source,
                append=append,
                parents=parents,
                chunk_size=chunk_size,
                max_bytes=max_bytes,
                content_length=content_length,
            )

    async def upload_tar(
        self,
        job_id: str | None,
        path: str,
        source: Any,
        *,
        parents: bool = True,
        max_bytes: int | None = None,
        content_length: int | None = None,
    ) -> Any:
        """Stream a validated tar into *path* over one job exec channel.

        This operation shares the job's authorization, connection and channel
        budget with SFTP operations but never opens an SFTP subsystem channel.
        """
        command = build_extract_command(path, parents=parents)
        async with self._channel(
            job_id, lambda conn: self._exec_session(conn, command)
        ) as process:
            return await stream_tar_to_process(
                process,
                source,
                max_bytes=max_bytes,
                content_length=content_length,
            )

    def download(
        self,
        job_id: str | None,
        path: str,
        *,
        chunk_size: int = 262144,
    ) -> AsyncIterator[bytes]:
        """Yield a regular file in bounded chunks."""
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        return self._download(job_id, path, chunk_size=chunk_size)

    async def _download(
        self,
        job_id: str | None,
        path: str,
        *,
        chunk_size: int,
    ) -> AsyncIterator[bytes]:
        async with self._sftp(job_id) as sftp:
            try:
                info = await _stat(sftp, path)
                if info["type"] != "file":
                    raise SSHError("not a regular file")
                async with sftp.open(path, "rb") as handle:
                    while True:
                        chunk = await handle.read(chunk_size)
                        if not chunk:
                            break
                        yield chunk
            except (asyncssh.Error, OSError) as exc:
                raise _sftp_error(exc) from exc

    async def mkdir(self, job_id: str | None, path: str) -> dict:
        async with self._sftp(job_id) as sftp:
            return await _mkdir(sftp, path)

    async def remove(self, job_id: str | None, path: str) -> dict:
        async with self._sftp(job_id) as sftp:
            return await _remove(sftp, path)

    async def rename(
        self, job_id: str | None, source: str, destination: str
    ) -> dict:
        async with self._sftp(job_id) as sftp:
            return await _rename(sftp, source, destination)

    async def chmod(self, job_id: str | None, path: str, mode: int) -> dict:
        async with self._sftp(job_id) as sftp:
            return await _chmod(sftp, path, mode)

    async def exists(self, job_id: str | None, path: str) -> bool:
        async with self._sftp(job_id) as sftp:
            try:
                await sftp.stat(path)
            except _MISSING_PATH_ERRORS:
                return False
            except (asyncssh.Error, OSError) as exc:
                raise _sftp_error(exc) from exc
        return True


def _iter_source(source: Any, chunk_size: int) -> AsyncIterator[bytes]:
    """Adapt the source shapes the gateway uses into an async byte stream."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")

    async def _iterate() -> AsyncIterator[bytes]:
        if hasattr(source, "readany"):
            while True:
                chunk = await source.readany()
                if not chunk:
                    break
                yield chunk
            return
        if hasattr(source, "__aiter__"):
            async for chunk in source:
                if chunk:
                    yield chunk
            return
        read = getattr(source, "read", None)
        if read is not None:
            while True:
                chunk = read(chunk_size)
                if hasattr(chunk, "__await__"):
                    chunk = await chunk
                if not chunk:
                    break
                yield chunk
            return
        for chunk in source:  # type: ignore[union-attr]
            if chunk:
                yield chunk

    return _iterate()


def _type_of(attrs) -> str:
    perms = getattr(attrs, "permissions", None) or 0
    if stat_module.S_ISDIR(perms):
        return "directory"
    if stat_module.S_ISLNK(perms):
        return "symlink"
    if stat_module.S_ISREG(perms):
        return "file"
    if stat_module.S_ISFIFO(perms):
        return "fifo"
    if stat_module.S_ISCHR(perms):
        return "character-device"
    if stat_module.S_ISBLK(perms):
        return "block-device"
    if stat_module.S_ISSOCK(perms):
        return "socket"
    return "unknown"


def _stat_dict(path: str, info) -> dict:
    return {
        "path": path,
        "type": _type_of(info),
        "size": info.size,
        "mode": oct(info.permissions & 0o7777) if info.permissions else None,
        "uid": info.uid,
        "gid": info.gid,
        "mtime": info.mtime,
    }
