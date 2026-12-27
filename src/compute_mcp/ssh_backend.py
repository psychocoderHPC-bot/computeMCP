# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""AsyncSSH backend: container SSH connections, exec, PTY sessions and SFTP.

Host-key verification is controlled per target by ``host_key_check``.  The
default (``"off"``) accepts any unpinned key when no other trust source is
configured, so it is only safe when the endpoint itself is trusted.  An
explicit ``host_key_sha256`` pin or ``known_hosts`` file always stays active
even with ``"off"``; without either, ``"on"`` refuses to connect.  The gateway
resolves ``"accept-new"`` to a saved pin before dialing.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import errno
import logging
import math
import os
import re
import secrets
import shlex
import signal
import socket
import stat as stat_module
from dataclasses import dataclass, field
from typing import Awaitable, Callable, Mapping, Protocol

import asyncssh
from asyncssh.public_key import decode_ssh_public_key

from . import mux as mux_module
from .config import SESSION_CWD_MAX_BYTES, TargetConfig, container_login_user
from .session_markers import (
    SessionMarkerParser,
    build_bash_wrapper_script,
)
from .ssh_auth import AgentError, AgentOffer, authentication_keys
from .tar_stream import close_process

log = logging.getLogger("compute_mcp.ssh")


class SSHError(RuntimeError):
    pass


# Dropbear (used by Apptainer containers) rejects SSH exec command strings
# longer than MAX_CMD_LEN (9000 bytes).  Keep a margin below that limit for
# the PTY session launch command; longer bootstraps use the short non-integrated
# fallback that still changes into the requested cwd.
SESSION_BOOTSTRAP_COMMAND_MAX_BYTES = 8192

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

# Bound combined stdout+stderr for one exec invocation so a noisy command that
# runs until its timeout cannot grow gateway memory without limit.
EXEC_MAX_OUTPUT_BYTES = 16 * 1024 * 1024


class HostKeyError(SSHError):
    pass


class StaleConnectionError(SSHError):
    """A dial raced a target invalidation and must not be cached/returned."""


class HelperError(SSHError):
    """A fixed helper invocation failed before a protocol response arrived."""


class HelperUnavailable(HelperError):
    """The route/channel/helper is absent or could not be started."""


class HelperTimeout(HelperError):
    """The helper exceeded the transport wall-clock deadline."""


class HelperTruncated(HelperError):
    """The helper's combined stdout+stderr exceeded the transport bound."""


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


def _offering_client(
    client_factory: Callable[[], InteractiveSSHClient], offer: AgentOffer
) -> Callable[[], InteractiveSSHClient]:
    def create() -> InteractiveSSHClient:
        client = client_factory()
        client.agent_offer = offer
        return client

    return create


async def connect_ssh(
    host: str,
    *,
    port: int,
    name: str,
    client_keys: list[str] | tuple[str, ...] | None = None,
    agent_path: str | None = None,
    agent_only: bool = False,
    client_key_sha256: str | None = None,
    identities_only: bool = False,
    passphrase: str | None = None,
    interactive: bool = False,
    connect_timeout: float = 10.0,
    ambient_agent: bool = True,
    **kwargs,
) -> asyncssh.SSHClientConnection:
    """Authenticate through local identities and report network failures distinctly.

    ``ambient_agent=False`` keeps asyncssh from adding the agent of
    SSH_AUTH_SOCK (or an ssh_config ``IdentityAgent``) to ``client_keys`` and
    from forwarding it, also when ``agent_path`` is not set.  ``identities_only``
    likewise disables the ambient agent so configured identities are not
    preceded by unrelated agent keys.

    ``agent_only`` offers the identities of ``agent_path`` and nothing else, or
    just the one of ``client_key_sha256``.  A login that no agent key
    authenticated is refused; otherwise the accepted key is the connection's
    ``agent_public_key`` extra info.
    """
    try:
        async with authentication_keys(
            () if agent_only else client_keys or (),
            agent_path=agent_path,
            identities_only=identities_only and not agent_only,
            passphrase=passphrase,
            timeout=connect_timeout,
            interactive=interactive and not agent_only,
            ambient_agent=ambient_agent,
        ) as keys:
            if agent_path is not None or not ambient_agent or identities_only:
                kwargs.setdefault("agent_forwarding", False)
                kwargs["agent_path"] = None
            offer = None
            if agent_only:
                offer = AgentOffer(keys, client_key_sha256)
                kwargs["client_factory"] = _offering_client(kwargs["client_factory"], offer)
                keys = None  # AsyncSSH then takes identities from the client only.
                # A ProxyJump or ProxyCommand of ssh_config would log in to its
                # jump host with the default identities.
                kwargs.setdefault("tunnel", None)
                kwargs["proxy_command"] = None
            conn = await asyncssh.connect(
                host,
                port=port,
                client_keys=keys,
                passphrase=passphrase,
                connect_timeout=connect_timeout,
                **kwargs,
            )
            if offer is not None:
                if offer.accepted is None:
                    conn.abort()
                    raise AgentError(
                        f"target {name!r} accepted the login without an agent key"
                    )
                conn.set_extra_info(
                    agent_public_key=decode_ssh_public_key(offer.accepted.public_data)
                )
            return conn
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


# -- single-channel mux transport -------------------------------------------
#
# On a Slurm target every per-job transport is an opaque byte stream carried by
# the login-node multiplexer over ONE outer SSH session channel.  The channel
# itself is a single asyncssh ``create_process`` running the helper; all
# per-job container SSH connections are rebuilt on top of mux streams, so the
# outer channel count stays at one for bootstrap (transient), probe and the
# helper.  These limits bound both directions; the mux enforces per-stream
# credit and the outer channel enforces its own SSH window.
MUX_RECV_WINDOW = 256 * 1024
MUX_SEND_BUFFER = 256 * 1024
MUX_CREDIT_THRESHOLD = 64 * 1024
MUX_MAX_DATA_FRAME = 64 * 1024
MUX_CHANNEL_WINDOW = 256 * 1024
MUX_MAX_PKTSIZE = 32 * 1024
MUX_HANDSHAKE_TIMEOUT = 15.0
MUX_STDERR_KEEP = 16 * 1024
# How long to wait for a bootstrap/probe session channel to disappear before
# the persistent helper channel is opened.  A login node may cap MaxSessions at
# one, so an overlapping bootstrap channel would make the helper unopenable.
MUX_BOOTSTRAP_DRAIN_TIMEOUT = 5.0


class MuxTransportError(SSHError):
    """The route mux helper could not be started or is no longer usable."""


def validate_helper_argv(helper_argv) -> list[str]:
    """Validate a helper argv for ``create_process``.

    A helper argv must be a non-empty sequence of strings.  The check is kept
    here so a malformed command fails before an SSH channel is opened.
    """
    if isinstance(helper_argv, str):
        argv = [helper_argv]
    else:
        argv = list(helper_argv or ())
    if not argv or not all(isinstance(part, str) and part for part in argv):
        raise MuxTransportError("mux helper argv must be non-empty strings")
    return argv


async def _wait_for_no_session_channels(
    connection: asyncssh.SSHClientConnection,
    timeout: float = MUX_BOOTSTRAP_DRAIN_TIMEOUT,
) -> None:
    """Wait until no session channel remains on *connection*.

    Provisioning and bundle deployment open short-lived channels on the route
    connection.  The persistent helper must be the only live channel when it
    starts, otherwise a ``MaxSessions=1`` login node refuses the helper.  The
    channel table is private asyncssh state; a version that moves it degrades to
    a no-op rather than breaking the route.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + max(0.0, timeout)
    while True:
        channels = getattr(connection, "_channels", None)
        if not isinstance(channels, dict):
            return
        if not channels:
            return
        if loop.time() >= deadline:
            log.warning(
                "route still has %d open SSH channel(s) after %.1fs; "
                "opening the mux helper anyway",
                len(channels),
                timeout,
            )
            return
        await asyncio.sleep(0.01)


@dataclass
class MuxLimits:
    """Bounded sizes for one mux transport (gateway side)."""

    recv_window: int = MUX_RECV_WINDOW
    send_buffer: int = MUX_SEND_BUFFER
    credit_threshold: int = MUX_CREDIT_THRESHOLD
    max_data_frame: int = MUX_MAX_DATA_FRAME
    channel_window: int = MUX_CHANNEL_WINDOW
    max_pktsize: int = MUX_MAX_PKTSIZE
    handshake_timeout: float = MUX_HANDSHAKE_TIMEOUT


def _stderr_detail(tail: bytes | bytearray, limit: int = 500) -> str:
    """The last non-empty stderr lines of the helper, on one line."""
    text = bytes(tail).decode("utf-8", errors="replace")
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    detail = " | ".join(lines[-3:])
    return detail[-limit:]


# -- fixed typed helper invocation -------------------------------------------
#
# Managed Slurm operations invoke ONE fixed helper path over the already-open
# route connection.  No request data is ever placed in argv or the environment:
# the request arrives as one JSON object on stdin and the response is bounded
# stdout.  The remote command uses ``env -i`` so the helper process sees only
# the fixed allowlist, not inherited loader hooks or SLURM_*/SBATCH_* state.
HELPER_SYSTEM_DIRS = ("/usr/local/bin", "/usr/bin", "/bin")
HELPER_SYSTEM_PATH = ":".join(HELPER_SYSTEM_DIRS)
HELPER_ENV_ALLOWED = frozenset(
    {
        "PATH",
        "LANG",
        "LC_ALL",
        "COMPUTEMCP_SLURM_TOOLS_DIR",
        "COMPUTEMCP_SLURM_PATH",
        "COMPUTEMCP_SLURM_CONF",
    }
)
HELPER_DEFAULT_MAX_OUTPUT = 256 * 1024
HELPER_KILL_GRACE = 2.0
_HELPER_SAFE_PATH_RE = re.compile(r"^/[A-Za-z0-9._/@+=-]*\Z")


def _validate_visible_trusted_directory(value: str, label: str) -> None:
    """Best-effort gateway-side validation of a trusted PATH directory.

    A path that exists only on the remote login host is validated there by
    the helper/mux, so a component missing on this host ends the local check.
    Otherwise every component from ``/`` to ``value`` must be a real
    directory owned by root or the current user and not group/world writable.
    A root-owned sticky ancestor (notably ``/tmp``) is allowed; the final
    entry must never be group/world writable.  ``lstat`` checks are followed
    by a reopen walk with ``O_NOFOLLOW|O_DIRECTORY`` relative to the parent
    descriptor and an ``fstat`` re-check so symlinks at any level fail.
    Same-uid/root races after validation remain trusted; unprivileged users
    cannot replace a validated component because ownership and write bits are
    enforced.
    """
    parts = [part for part in value.split("/") if part]
    current_uid = os.geteuid()

    def check(info, component: str, is_final: bool) -> None:
        if stat_module.S_ISLNK(info.st_mode):
            raise HelperUnavailable(
                f"{label} must not contain symlinks: {component}"
            )
        if not stat_module.S_ISDIR(info.st_mode):
            raise HelperUnavailable(f"{label} must be a directory: {component}")
        if info.st_uid not in (0, current_uid):
            raise HelperUnavailable(
                f"{label} must be owned by the current user or root: {component}"
            )
        if info.st_mode & 0o022:
            if not (
                not is_final
                and info.st_uid == 0
                and (info.st_mode & stat_module.S_ISVTX)
            ):
                raise HelperUnavailable(
                    f"{label} must not be group- or world-writable: {component}"
                )

    current = ""
    if not parts:
        try:
            info = os.lstat("/")
        except OSError as exc:
            raise HelperUnavailable(f"{label} cannot be inspected: {exc}") from None
        check(info, "/", True)
    else:
        for index, part in enumerate(parts):
            current += "/" + part
            try:
                info = os.lstat(current)
            except FileNotFoundError:
                return
            except OSError as exc:
                raise HelperUnavailable(
                    f"{label} cannot be inspected: {exc}"
                ) from None
            check(info, current, index == len(parts) - 1)
    try:
        if os.path.realpath(value) != value:
            raise HelperUnavailable(f"{label} must not traverse symlinks")
    except OSError as exc:
        raise HelperUnavailable(f"{label} cannot be inspected: {exc}") from None
    open_flags = (
        os.O_RDONLY
        | getattr(os, "O_DIRECTORY", 0)
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_CLOEXEC", 0)
    )
    try:
        fd = os.open(
            "/",
            os.O_RDONLY
            | getattr(os, "O_DIRECTORY", 0)
            | getattr(os, "O_CLOEXEC", 0),
        )
    except OSError as exc:
        raise HelperUnavailable(f"{label} cannot be inspected: {exc}") from None
    try:
        for index, part in enumerate(parts):
            try:
                next_fd = os.open(part, open_flags, dir_fd=fd)
            except FileNotFoundError:
                return
            except OSError as exc:
                if getattr(exc, "errno", None) == errno.ELOOP:
                    raise HelperUnavailable(
                        f"{label} must not contain symlinks"
                    ) from None
                raise HelperUnavailable(
                    f"{label} cannot be inspected: {exc}"
                ) from None
            try:
                info = os.fstat(next_fd)
                check(
                    info,
                    "/" + "/".join(parts[: index + 1]),
                    index == len(parts) - 1,
                )
            except BaseException:
                os.close(next_fd)
                raise
            os.close(fd)
            fd = next_fd
        if not parts:
            try:
                info = os.fstat(fd)
            except OSError as exc:
                raise HelperUnavailable(
                    f"{label} cannot be inspected: {exc}"
                ) from None
            check(info, "/", True)
    finally:
        os.close(fd)


def _validate_helper_tools_dir(value) -> str:
    if (
        not isinstance(value, str)
        or not value
        or len(value) > 1024
        or not value.startswith("/")
        or not _HELPER_SAFE_PATH_RE.match(value)
        or "\x00" in value
        or "\n" in value
        or "\r" in value
        or any(seg in ("", ".", "..") for seg in value.split("/")[1:])
    ):
        raise HelperUnavailable(
            "COMPUTEMCP_SLURM_TOOLS_DIR must be one absolute directory"
        )
    # Gateway-side best-effort check when the configured path is visible on
    # this host (shared filesystem or local adapter).  A path that exists only
    # on the remote login host is validated there by the helper/mux.
    _validate_visible_trusted_directory(value, "COMPUTEMCP_SLURM_TOOLS_DIR")
    return value


def _validate_helper_site_path(value) -> list[str]:
    if (
        not isinstance(value, str)
        or not value
        or len(value) > 4096
        or "\x00" in value
        or "\n" in value
        or "\r" in value
    ):
        raise HelperUnavailable(
            "COMPUTEMCP_SLURM_PATH must be a colon-separated absolute path"
        )
    result = []
    for part in value.split(":"):
        if (
            not part
            or len(part) > 1024
            or not part.startswith("/")
            or not _HELPER_SAFE_PATH_RE.match(part)
            or any(seg in ("", ".", "..") for seg in part.split("/")[1:])
        ):
            raise HelperUnavailable(
                "COMPUTEMCP_SLURM_PATH must be a colon-separated absolute path"
            )
        # Same gateway-side best-effort check as the tools directory: site
        # dirs precede the fixed system PATH and could otherwise inject
        # wrappers.
        _validate_visible_trusted_directory(part, "COMPUTEMCP_SLURM_PATH")
        result.append(part)
    return result


def _validate_slurm_conf(value) -> str:
    if (
        not isinstance(value, str)
        or not value
        or len(value) > 1024
        or not value.startswith("/")
        or "\x00" in value
        or "\n" in value
        or "\r" in value
        or not _HELPER_SAFE_PATH_RE.match(value)
        or value.endswith("/")
        or "//" in value
        or any(seg in ("", ".", "..") for seg in value.split("/")[1:])
    ):
        raise HelperUnavailable(
            "COMPUTEMCP_SLURM_CONF must be one absolute file path"
        )
    return value


def _validate_helper_search_path(value) -> str:
    if (
        not isinstance(value, str)
        or not value
        or len(value) > 4096
        or "\x00" in value
        or "\n" in value
        or "\r" in value
    ):
        raise HelperUnavailable(
            "COMPUTEMCP_SLURM_PATH must be a colon-separated absolute path"
        )
    dirs: list[str] = []
    for part in value.split(":"):
        # Fixed system PATH entries are constants, not operator input; some
        # distributions ship /bin as a symlink to /usr/bin.  Operator-supplied
        # tools/site entries are validated below.
        if part in HELPER_SYSTEM_DIRS:
            dirs.append(part)
            continue
        dirs.extend(_validate_helper_site_path(part))
    return ":".join(dirs)


def _compose_helper_search_path(tools_dir, site_dirs) -> str:
    dirs = []
    if tools_dir is not None:
        dirs.append(tools_dir)
    dirs.extend(site_dirs)
    dirs.extend(HELPER_SYSTEM_DIRS)
    deduped = []
    for entry in dirs:
        if entry not in deduped:
            deduped.append(entry)
    return ":".join(deduped)


def slurm_transport_env(environ=None) -> tuple[str | None, dict[str, str]]:
    """Read trusted gateway operator settings for Slurm helper children.

    Returns ``(tools_dir, extra_env)``.  Only explicit ``COMPUTEMCP_SLURM_*``
    variables are considered; inherited ``SLURM_*`` variables stay stripped.
    The removed ``COMPUTEMCP_SLURM_HELPER_PATH`` alias is rejected fail-closed
    instead of being silently ignored or used as a fallback for
    ``COMPUTEMCP_SLURM_PATH``.  Values are validated by
    :func:`helper_environment` when a helper is launched, so an invalid
    setting fails closed as unavailable instead of reaching a shell.
    """
    source = os.environ if environ is None else environ
    if "COMPUTEMCP_SLURM_HELPER_PATH" in source:
        raise HelperUnavailable(
            "COMPUTEMCP_SLURM_HELPER_PATH has been removed; "
            "use COMPUTEMCP_SLURM_PATH"
        )
    tools_dir = source.get("COMPUTEMCP_SLURM_TOOLS_DIR")
    extra = {}
    if "COMPUTEMCP_SLURM_PATH" in source:
        extra["COMPUTEMCP_SLURM_PATH"] = str(source["COMPUTEMCP_SLURM_PATH"])
    if "COMPUTEMCP_SLURM_CONF" in source:
        extra["COMPUTEMCP_SLURM_CONF"] = str(source["COMPUTEMCP_SLURM_CONF"])
    return tools_dir, extra


@dataclass(frozen=True)
class HelperResult:
    exit_status: int | None
    stdout: bytes
    stderr: bytes


def helper_environment(
    *,
    tools_dir: str | None = None,
    extra: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Build the exact, clean environment for the fixed helper process.

    Only ``LANG``/``LC_ALL`` (``C``), the optional trusted single
    ``COMPUTEMCP_SLURM_TOOLS_DIR``, optional trusted site ``PATH`` additions
    ``COMPUTEMCP_SLURM_PATH`` and an explicit ``COMPUTEMCP_SLURM_CONF`` are
    accepted.  ``PATH`` is composed from those trusted directories plus the
    fixed system directories; inherited/caller-supplied hostile keys are
    rejected and never passed on.
    """
    env = {"LANG": "C", "LC_ALL": "C"}
    validated_tools = None
    site_dirs: list[str] = []
    if tools_dir is not None:
        validated_tools = _validate_helper_tools_dir(tools_dir)
        env["COMPUTEMCP_SLURM_TOOLS_DIR"] = validated_tools
    path_override = None
    if extra:
        for raw_key, raw_value in extra.items():
            key = str(raw_key)
            value = str(raw_value)
            if key not in HELPER_ENV_ALLOWED:
                raise HelperUnavailable(
                    f"helper environment key {key!r} is not allowed"
                )
            if "\x00" in value or "\n" in value or "\r" in value:
                raise HelperUnavailable(
                    f"helper environment key {key!r} has an invalid value"
                )
            if key == "COMPUTEMCP_SLURM_TOOLS_DIR":
                validated_tools = _validate_helper_tools_dir(value)
                env[key] = validated_tools
            elif key == "COMPUTEMCP_SLURM_PATH":
                site_dirs = _validate_helper_site_path(value)
                env[key] = ":".join(site_dirs)
            elif key == "COMPUTEMCP_SLURM_CONF":
                env[key] = _validate_slurm_conf(value)
            elif key == "PATH":
                path_override = _validate_helper_search_path(value)
            elif key in ("LANG", "LC_ALL") and value != "C":
                raise HelperUnavailable(f"helper {key} must be C")
            else:
                env[key] = value
    composed = _compose_helper_search_path(validated_tools, site_dirs)
    if path_override is not None and path_override != composed:
        raise HelperUnavailable(
            "helper PATH is fixed by the transport contract"
        )
    env["PATH"] = composed
    return env


def build_helper_command(
    helper_argv,
    env: Mapping[str, str] | None = None,
) -> str:
    """Build the fixed, shell-quoted argv line for one helper invocation."""
    argv = validate_helper_argv(helper_argv)
    for token in argv:
        if "\x00" in token or "\n" in token or "\r" in token:
            raise HelperUnavailable("helper argv contains a control character")
    env_values = dict(env) if env is not None else helper_environment()
    validated_tools = None
    site_dirs: list[str] = []
    for key, value in env_values.items():
        if key not in HELPER_ENV_ALLOWED:
            raise HelperUnavailable(
                f"helper environment key {key!r} is not allowed"
            )
        value = str(value)
        if "\x00" in value or "\n" in value or "\r" in value:
            raise HelperUnavailable(
                f"helper environment key {key!r} has an invalid value"
            )
        if key in ("LANG", "LC_ALL"):
            if value != "C":
                raise HelperUnavailable(f"helper {key} must be C")
        elif key == "PATH":
            value = _validate_helper_search_path(value)
        elif key == "COMPUTEMCP_SLURM_TOOLS_DIR":
            validated_tools = _validate_helper_tools_dir(value)
            value = validated_tools
        elif key == "COMPUTEMCP_SLURM_PATH":
            site_dirs = _validate_helper_site_path(value)
            value = ":".join(site_dirs)
        elif key == "COMPUTEMCP_SLURM_CONF":
            value = _validate_slurm_conf(value)
        env_values[key] = value
    for required in ("PATH", "LANG", "LC_ALL"):
        if required not in env_values:
            raise HelperUnavailable(
                f"helper environment is missing fixed {required}"
            )
    fixed_path = _compose_helper_search_path(validated_tools, site_dirs)
    if env_values["PATH"] != fixed_path:
        raise HelperUnavailable(
            "helper PATH is fixed by the transport contract"
        )
    pieces = ["/usr/bin/env", "-i"]
    pieces.extend(f"{key}={env_values[key]}" for key in sorted(env_values))
    pieces.extend(argv)
    return shlex.join(pieces)


def _helper_process_call(process, name: str) -> None:
    method = getattr(process, name, None)
    if callable(method):
        with contextlib.suppress(Exception):
            method()


async def _stop_helper_process(process, grace: float = HELPER_KILL_GRACE) -> None:
    """Terminate then kill a helper process; best effort, never raises."""
    send_signal = getattr(process, "send_signal", None)
    if callable(send_signal):
        with contextlib.suppress(Exception):
            send_signal(signal.SIGTERM)
    else:
        _helper_process_call(process, "terminate")
    wait_closed = getattr(process, "wait_closed", None)
    if callable(wait_closed):
        with contextlib.suppress(Exception):
            await asyncio.wait_for(wait_closed(), grace)
    _helper_process_call(process, "kill")
    if callable(wait_closed):
        with contextlib.suppress(Exception):
            await asyncio.wait_for(wait_closed(), grace)
    _helper_process_call(process, "close")


async def run_helper(
    connection,
    helper_argv,
    *,
    stdin: bytes | str = b"",
    timeout: float = 15.0,
    env: Mapping[str, str] | None = None,
    max_output_bytes: int = HELPER_DEFAULT_MAX_OUTPUT,
    kill_grace: float = HELPER_KILL_GRACE,
) -> HelperResult:
    """Run one fixed helper over *connection* and return bounded output.

    The call opens exactly one session channel on the existing connection, does
    not redial, does not log in again and does not build a command from request
    fields.  Timeout, cancellation and oversize output kill the helper process
    (its own signal handler tears down the scheduler child process group).
    """
    if max_output_bytes < 1:
        raise ValueError("max_output_bytes must be positive")
    if isinstance(stdin, str):
        stdin_bytes = stdin.encode("utf-8")
    else:
        stdin_bytes = bytes(stdin or b"")
    env_values = dict(env) if env is not None else helper_environment()
    command = build_helper_command(helper_argv, env_values)
    if connection is None:
        raise HelperUnavailable("no live route connection for the helper")
    is_closed = getattr(connection, "is_closed", None)
    if callable(is_closed) and is_closed():
        raise HelperUnavailable("route connection is closed")
    try:
        process = await connection.create_process(
            command,
            encoding=None,
            request_pty=False,
            stdin=asyncssh.PIPE,
            stdout=asyncssh.PIPE,
            stderr=asyncssh.PIPE,
        )
    except asyncssh.Error as exc:
        if is_channel_open_error(exc):
            raise HelperUnavailable(
                _channel_open_message(
                    "failed to open fixed helper session channel", exc
                )
            ) from exc
        raise HelperUnavailable(f"fixed helper could not start: {exc}") from exc
    except Exception as exc:  # noqa: BLE001 - wrapped as an unavailable helper
        raise HelperUnavailable(f"fixed helper could not start: {exc}") from exc

    stdout = bytearray()
    stderr = bytearray()
    total = 0

    class _OutputExceeded(Exception):
        pass

    async def _write_stdin() -> None:
        writer = getattr(process, "stdin", None)
        if writer is None:
            return
        try:
            if stdin_bytes:
                writer.write(stdin_bytes)
                drain = getattr(writer, "drain", None)
                if callable(drain):
                    await drain()
            write_eof = getattr(writer, "write_eof", None)
            if callable(write_eof):
                write_eof()
            else:
                close = getattr(writer, "close", None)
                if callable(close):
                    close()
        except (OSError, BrokenPipeError, ConnectionError):
            return

    async def _read_into(reader, target: bytearray) -> None:
        nonlocal total
        if reader is None:
            return
        while True:
            chunk = await reader.read(4096)
            if not chunk:
                return
            if isinstance(chunk, str):
                chunk = chunk.encode("utf-8", errors="replace")
            remaining = max_output_bytes - total
            if len(chunk) > remaining:
                if remaining > 0:
                    target.extend(chunk[:remaining])
                    total += remaining
                raise _OutputExceeded()
            target.extend(chunk)
            total += len(chunk)

    async def _collect() -> None:
        tasks = [
            asyncio.ensure_future(_read_into(getattr(process, "stdout", None), stdout)),
            asyncio.ensure_future(_read_into(getattr(process, "stderr", None), stderr)),
            asyncio.ensure_future(_write_stdin()),
        ]
        try:
            await asyncio.gather(tasks[0], tasks[1])
            # The response has arrived; make sure the input pump finished.
            with contextlib.suppress(Exception):
                await tasks[2]
            wait_closed = getattr(process, "wait_closed", None)
            if callable(wait_closed):
                await wait_closed()
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            with contextlib.suppress(Exception):
                await asyncio.gather(*tasks, return_exceptions=True)

    try:
        await asyncio.wait_for(_collect(), max(0.01, float(timeout)))
    except asyncio.TimeoutError as exc:
        await _stop_helper_process(process, kill_grace)
        raise HelperTimeout(
            f"fixed helper exceeded {timeout:g}s"
        ) from exc
    except asyncio.CancelledError:
        await _stop_helper_process(process, kill_grace)
        raise
    except _OutputExceeded:
        await _stop_helper_process(process, kill_grace)
        raise HelperTruncated(
            f"helper output exceeded {max_output_bytes} bytes"
        ) from None
    except HelperError:
        await _stop_helper_process(process, kill_grace)
        raise
    except Exception as exc:  # noqa: BLE001 - channel/IO failures
        await _stop_helper_process(process, kill_grace)
        raise HelperUnavailable(f"fixed helper transport failed: {exc}") from exc
    exit_status = getattr(process, "exit_status", None)
    if isinstance(exit_status, bool) or not isinstance(exit_status, int):
        exit_status = None
    return HelperResult(
        exit_status=exit_status,
        stdout=bytes(stdout),
        stderr=bytes(stderr),
    )


class RouteMuxTransport:
    """One persistent helper process over a single outer SSH channel.

    ``start`` opens exactly one ``create_process`` channel with binary pipes and
    no PTY, then runs the gateway-side :class:`compute_mcp.mux.Multiplexer` over
    its stdin/stdout.  stderr is drained separately into a bounded buffer and
    never parsed as framed data.  ``open_stream`` opens an inner per-job stream;
    the caller adapts it to a container SSH connection.
    """

    def __init__(
        self,
        connection: asyncssh.SSHClientConnection,
        helper_argv,
        *,
        limits: MuxLimits | None = None,
        stderr_keep: int = MUX_STDERR_KEEP,
        env: Mapping[str, str] | None = None,
    ) -> None:
        self.connection = connection
        self.helper_argv = validate_helper_argv(helper_argv)
        self.limits = limits or MuxLimits()
        self._stderr_keep = stderr_keep
        self._env = dict(env) if env is not None else None
        self.process: asyncssh.SSHClientProcess | None = None
        self.mux: mux_module.Multiplexer | None = None
        self._started = False
        self._closed = False
        self._start_lock = asyncio.Lock()
        self._stderr_task: asyncio.Task | None = None
        self.stderr_tail = bytearray()

    @property
    def started(self) -> bool:
        return self._started

    def is_alive(self) -> bool:
        mux = self.mux
        return (
            self._started
            and not self._closed
            and mux is not None
            and not mux.closed
            and self.connection is not None
            and not self.connection.is_closed()
        )

    async def _cleanup_failed_start(
        self, process, mux, drain_task
    ) -> None:
        """Discard a start that failed or raced with close without publishing."""
        if mux is not None:
            with contextlib.suppress(Exception):
                await mux.close()
        if process is not None:
            with contextlib.suppress(Exception):
                process.close()
        if drain_task is not None and not drain_task.done():
            drain_task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await drain_task
        if self.process is process:
            self.process = None
        if self.mux is mux:
            self.mux = None
        if self._stderr_task is drain_task:
            self._stderr_task = None

    async def start(self) -> int:
        """Open the single helper channel and complete the mux handshake."""
        async with self._start_lock:
            if self._closed:
                raise MuxTransportError("mux transport is closed")
            if self._started:
                if self.mux is None:
                    return 1
                return self.mux.negotiated_version or 1
            if self.connection.is_closed():
                raise MuxTransportError("route connection is closed")
            await _wait_for_no_session_channels(self.connection)
            if self._closed:
                raise MuxTransportError("mux transport is closed")
            if self._env is None:
                command = shlex.join(self.helper_argv)
            else:
                try:
                    command = build_helper_command(
                        self.helper_argv, self._env
                    )
                except HelperUnavailable as exc:
                    raise MuxTransportError(
                        f"route mux helper environment is invalid: {exc}"
                    ) from exc
            try:
                process = await self.connection.create_process(
                    command,
                    encoding=None,
                    request_pty=False,
                    stdin=asyncssh.PIPE,
                    stdout=asyncssh.PIPE,
                    stderr=asyncssh.PIPE,
                    window=self.limits.channel_window,
                    max_pktsize=self.limits.max_pktsize,
                )
            except (asyncssh.Error, OSError) as exc:
                raise MuxTransportError(
                    f"could not start the route mux helper: {exc}"
                ) from exc
            if self._closed:
                with contextlib.suppress(Exception):
                    process.close()
                raise MuxTransportError("mux transport is closed")
            self.process = process
            drain_task = asyncio.create_task(self._drain_stderr(process))
            self._stderr_task = drain_task
            mux = mux_module.Multiplexer(
                process.stdout,
                process.stdin,
                recv_window=self.limits.recv_window,
                send_buffer_limit=self.limits.send_buffer,
                credit_threshold=self.limits.credit_threshold,
                max_data_frame=self.limits.max_data_frame,
                handshake_timeout=self.limits.handshake_timeout,
                initiator=True,
            )
            try:
                version = await mux.start()
            except asyncio.CancelledError:
                await self._cleanup_failed_start(process, mux, drain_task)
                raise
            except Exception as exc:
                with contextlib.suppress(Exception):
                    process.close()
                # Give the drain a moment to collect what the helper printed
                # before it exited (a missing file, an old Python, a usage
                # error); without it the cause never reaches the caller.
                with contextlib.suppress(
                    asyncio.CancelledError, Exception
                ):
                    await asyncio.wait_for(
                        asyncio.shield(drain_task), 1.0
                    )
                detail = _stderr_detail(self.stderr_tail)
                await self._cleanup_failed_start(process, mux, drain_task)
                raise MuxTransportError(
                    "route mux helper did not complete its version handshake"
                    + (f": {detail}" if detail else "")
                ) from exc
            if self._closed:
                await self._cleanup_failed_start(process, mux, drain_task)
                raise MuxTransportError("mux transport is closed")
            self.mux = mux
            self._started = True
            return version

    async def open_stream(
        self,
        job_id: str,
        endpoint: str,
        *,
        timeout: float | None = None,
    ):
        """Open one inner stream to *job_id*'s loopback relay *endpoint*.

        The endpoint travels in the ``OPEN`` frame, so the helper needs no
        registry file shared with the gateway host.  An omitted or ``None``
        timeout uses the bounded mux default instead of waiting forever.
        """
        if not self._started or self.mux is None:
            raise MuxTransportError("mux transport not started")
        if self.mux.closed:
            raise MuxTransportError("mux transport closed")
        if timeout is None:
            timeout = mux_module.DEFAULT_OPEN_TIMEOUT
        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            raise MuxTransportError(
                "mux stream open timeout must be positive and finite"
            )
        return await self.mux.open_stream(
            job_id, endpoint=endpoint, timeout=timeout
        )

    async def ping(self, timeout: float = MUX_HANDSHAKE_TIMEOUT) -> None:
        """Probe the helper control stream without opening a new SSH channel."""
        if not self._started or self.mux is None:
            raise MuxTransportError("mux transport not started")
        await self.mux.ping(timeout)

    async def _drain_stderr(self, process: asyncssh.SSHClientProcess) -> None:
        """Drain stderr into a bounded tail; never treat it as framed data."""
        try:
            while True:
                data = await process.stderr.read(4096)
                if not data:
                    return
                self.stderr_tail.extend(data)
                overflow = len(self.stderr_tail) - self._stderr_keep
                if overflow > 0:
                    del self.stderr_tail[:overflow]
        except (asyncssh.Error, OSError, asyncio.CancelledError):
            return

    async def close(self) -> None:
        """Close the mux, the helper channel and its pump, in that order.

        The closed flag is set before any await so an in-flight ``start`` that
        returns from ``create_process`` or the handshake observes it and fails
        without publishing the helper or mux.  Cleanup can run without waiting
        for that blocked start; the start path discards its own local process.
        """
        self._closed = True
        mux = self.mux
        self.mux = None
        process = self.process
        self.process = None
        task = self._stderr_task
        self._stderr_task = None
        self._started = False
        if mux is not None:
            with contextlib.suppress(Exception):
                await mux.close()
        if process is not None:
            with contextlib.suppress(Exception):
                process.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(process.wait_closed(), 5.0)
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task

    def __repr__(self) -> str:  # pragma: no cover - debug aid
        return (
            f"RouteMuxTransport(started={self._started}, closed={self._closed}, "
            f"job_streams={self.mux.stats.open_streams if self.mux else 0})"
        )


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
    job_id: str | None = None
    marker_token: str | None = None
    marker_parser: SessionMarkerParser | None = None
    shell_integration: bool = False
    foreground_running: bool = False
    command_exit_status: int | None = None
    command_completed_seq: int = 0
    completion_acked_seq: int = 0
    input_pending: bool = False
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
        self.agent_offer: AgentOffer | None = None

    def public_key_auth_requested(self) -> asyncssh.SSHKeyPair | None:
        return self.agent_offer.next_key() if self.agent_offer else None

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
    agent_only: bool = False,
    client_key_sha256: str | None = None,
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
    pin = host_key_sha256
    accept_any = (
        host_key_check == "off" and not pin and known_hosts is None
    )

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
            agent_only=agent_only,
            client_key_sha256=client_key_sha256,
            identities_only=identities_only,
            passphrase=passphrase,
            interactive=prompter is not None,
            # Never forward the agent to a route host, whatever ssh_config
            # says; connect_ssh already does so in agent mode.
            **({"agent_forwarding": False} if agent_path is None else {}),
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


@dataclass
class _JobConnection:
    """One cached inner container connection for (job_id, generation).

    ``stream``/``socket``/``pumps`` are only set for the mux path.  On that
    path the inner ``conn`` is a real asyncssh client connection whose bytes
    travel over the stream, so exec/SFTP/PTY continue to use asyncssh directly
    while the outer route keeps exactly one channel.
    """

    job_id: str
    generation: int
    endpoint_key: str
    conn: asyncssh.SSHClientConnection
    stream: object | None = None
    pump_writer: object | None = None
    pump_tasks: tuple[asyncio.Task, ...] = ()
    transport: object | None = None
    target_name: str = ""
    target_generation: int = 0
    target_signature: tuple = ()

    @property
    def key(self) -> tuple[str, int]:
        return (self.job_id, self.generation)


def _target_dial_signature(target: TargetConfig) -> tuple:
    """Fields that determine the container SSH connection for *target*.

    A cache entry is only reusable for the exact target configuration that
    dialed it: endpoint-only reuse can hand out a connection authenticated with
    old credentials/account/host-key policy after a config reload.
    """
    return (
        target.name,
        target.user,
        target.transport.kind,
        target.transport.remote_host,
        target.transport.remote_port,
        target.transport.ssh_targets,
        target.transport.proxy_jump,
        target.container_user,
        target.client_key,
        target.client_public_key,
        target.agent_path,
        target.client_key_sha256,
        target.known_hosts,
        target.host_key_sha256,
        target.route_host_key_sha256,
        target.host_key_algorithms,
        target.host_key_check,
        target.connect_mode,
        target.job_transport,
        target.interactive_auth,
        target.login,
        target.native_access,
        target.provision_command,
        target.connect_command,
        target.connect_command_mode,
        target.close_command,
        repr(target.container),
        repr(target.bundle),
    )


class _CommandOutputExceeded(Exception):
    """The combined stdout+stderr of one exec exceeded its byte budget."""


_PENDING_PROCESS_CLEANUPS: set[asyncio.Task] = set()


async def _close_created_process_when_done(
    create_task: asyncio.Future, on_channel_open_error=None
) -> None:
    try:
        late_process = await create_task
    except asyncssh.Error as exc:
        if on_channel_open_error is not None and is_channel_open_error(exc):
            with contextlib.suppress(Exception):
                await on_channel_open_error()
        return
    except BaseException:
        return
    if late_process is not None:
        await close_process(late_process)


def _defer_process_cleanup(
    create_task: asyncio.Future, on_channel_open_error=None
) -> None:
    """Close a process whose shielded create task finishes after caller exit."""
    task = asyncio.ensure_future(
        _close_created_process_when_done(create_task, on_channel_open_error)
    )
    _PENDING_PROCESS_CLEANUPS.add(task)
    task.add_done_callback(_PENDING_PROCESS_CLEANUPS.discard)


async def _claim_or_defer_created_process(
    create_task: asyncio.Future, on_channel_open_error=None
) -> None:
    """Close a process left behind by a failed or timed-out creation."""
    if not create_task.done():
        _defer_process_cleanup(create_task, on_channel_open_error)
        return
    if create_task.cancelled():
        return
    exc = create_task.exception()
    if exc is not None:
        if on_channel_open_error is not None and is_channel_open_error(exc):
            with contextlib.suppress(Exception):
                await on_channel_open_error()
        return
    late_process = create_task.result()
    if late_process is not None:
        await close_process(late_process)


async def _collect_process_result(
    process,
    stdin: bytes | None,
    command: str | None = None,
    max_output_bytes: int = EXEC_MAX_OUTPUT_BYTES,
) -> asyncssh.SSHCompletedProcess:
    """Feed stdin and collect bounded output without disabling window pauses.

    ``conn.run`` delegates to ``SSHClientProcess.communicate``, which sets
    ``_limit = 0`` so a noisy remote command can grow gateway memory without
    backpressure.  Read through the bounded stream readers instead and enforce
    a combined output budget; the caller owns timeout/cancellation and always
    cleans the process up.
    """
    stdout = bytearray()
    stderr = bytearray()
    total = 0

    async def _write_stdin() -> None:
        writer = getattr(process, "stdin", None)
        if writer is None:
            return
        try:
            if stdin:
                writer.write(stdin)
                drain = getattr(writer, "drain", None)
                if callable(drain):
                    await drain()
            write_eof = getattr(writer, "write_eof", None)
            if callable(write_eof):
                write_eof()
            else:
                close = getattr(writer, "close", None)
                if callable(close):
                    close()
        except (OSError, BrokenPipeError, ConnectionError):
            return

    async def _read_into(reader, target: bytearray) -> None:
        nonlocal total
        if reader is None:
            return
        while True:
            chunk = await reader.read(4096)
            if not chunk:
                return
            if isinstance(chunk, str):
                chunk = chunk.encode("utf-8", errors="replace")
            remaining = max_output_bytes - total
            if len(chunk) > remaining:
                if remaining > 0:
                    target.extend(chunk[:remaining])
                    total += remaining
                raise _CommandOutputExceeded()
            target.extend(chunk)
            total += len(chunk)

    tasks = [
        asyncio.ensure_future(_read_into(getattr(process, "stdout", None), stdout)),
        asyncio.ensure_future(_read_into(getattr(process, "stderr", None), stderr)),
        asyncio.ensure_future(_write_stdin()),
    ]
    try:
        await asyncio.gather(tasks[0], tasks[1])
        with contextlib.suppress(Exception):
            await tasks[2]
        wait_closed = getattr(process, "wait_closed", None)
        if callable(wait_closed):
            await wait_closed()
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        with contextlib.suppress(Exception):
            await asyncio.gather(*tasks, return_exceptions=True)

    return asyncssh.SSHCompletedProcess(
        env=None,
        command=command if command is not None else getattr(process, "command", None),
        subsystem=None,
        exit_status=getattr(process, "exit_status", None),
        exit_signal=getattr(process, "exit_signal", None),
        returncode=getattr(process, "returncode", None),
        stdout=bytes(stdout),
        stderr=bytes(stderr),
    )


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
        # Legacy/direct Docker path: maps target name -> (connection, endpoint).
        # The target name is the correct key only when one target has exactly
        # one container; a Slurm target multiplexes several jobs and must use
        # the job-keyed cache below instead.
        self._connections: dict[str, tuple[asyncssh.SSHClientConnection, str]] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        # Monotonic per-target generation, bumped synchronously when a target
        # config is invalidated/removed.  Dials capture it and refuse to
        # publish a connection when the generation changed while they ran.
        self._target_generations: dict[str, int] = {}
        # Metadata for the legacy/direct cache entry, kept out of the tuple to
        # preserve the existing (connection, endpoint) shape.
        self._connection_generations: dict[str, int] = {}
        self._connection_signatures: dict[str, tuple] = {}
        # Slurm/mux path: maps (job_id, endpoint_generation) -> JobConnection.
        # The generation fences a stale endpoint: a newer generation evicts and
        # closes older entries for the same job, and a stopped job only ever
        # touches its own entries.
        self._job_connections: dict[tuple[str, int], "_JobConnection"] = {}
        self._job_locks: dict[tuple[str, int], asyncio.Lock] = {}
        # Highest generation ever requested per job.  A late request for an
        # older generation is stale and is refused instead of redialing it.
        self._job_generations: dict[str, int] = {}
        # Publish fences bumped synchronously by disconnect_job before awaiting
        # cleanup.  Keys are (job_id, generation) for a specific generation or
        # (job_id, None) for the whole job.  An in-flight dial captures its
        # fence token before connecting and refuses to cache the connection if
        # a matching disconnect ran while it dialed.
        self._job_disconnect_fences: dict[tuple[str, int | None], int] = {}
        # Reverse lookup so a job connection can be identified from its object.
        self._conn_job_keys: dict[int, tuple[str, int]] = {}
        # SFTP open serialization and channel budget.  Legacy/dedicated
        # connections are keyed by id(conn); job connections by their
        # (job_id, generation) key so cleanup follows the job cache.
        self._sftp_locks: dict[object, asyncio.Lock] = {}
        self._sftp_sems: dict[object, asyncio.Semaphore] = {}

    @staticmethod
    def _endpoint_key(host: str, port: int) -> str:
        return f"{host}:{port}"

    def _lock(self, target: str) -> asyncio.Lock:
        return self._locks.setdefault(target, asyncio.Lock())

    def _sftp_state_key(self, conn: asyncssh.SSHClientConnection) -> object:
        """Key SFTP locks/semaphores by job when the connection is job-owned."""
        job_key = self._conn_job_keys.get(id(conn))
        return job_key if job_key is not None else id(conn)

    def _release_sftp_state(self, conn: asyncssh.SSHClientConnection) -> None:
        key = self._sftp_state_key(conn)
        self._sftp_locks.pop(key, None)
        self._sftp_sems.pop(key, None)

    def _job_lock(self, key: tuple[str, int]) -> asyncio.Lock:
        return self._job_locks.setdefault(key, asyncio.Lock())

    def _job_fence_token(
        self, job_id: str, generation: int | None = None
    ) -> tuple[int, int]:
        return (
            self._job_disconnect_fences.get((job_id, None), 0),
            self._job_disconnect_fences.get((job_id, generation), 0),
        )

    def _bump_job_fence(
        self, job_id: str, generation: int | None = None
    ) -> None:
        key = (job_id, generation)
        self._job_disconnect_fences[key] = (
            self._job_disconnect_fences.get(key, 0) + 1
        )

    def target_generation(self, target: str) -> int:
        """Return the current invalidation generation for *target*."""
        return self._target_generations.get(target, 0)

    def invalidate_target(self, target: str) -> int:
        """Synchronously fence target state before awaiting cleanup.

        In-flight dials capture the generation before connecting and check it
        again before publishing; bumping here makes an old-config dial unable
        to repopulate either cache after a reload/removal.
        """
        previous = self._target_generations.get(target, 0)
        self._target_generations[target] = previous + 1
        return previous

    async def _drop_jobs_for_target(
        self, target: str, *, generation: int, reason: str
    ) -> None:
        entries = [
            entry
            for entry in list(self._job_connections.values())
            if entry.target_name == target
            and entry.target_generation < generation
        ]
        for entry in entries:
            await self._drop_job_key_if_entry(entry, reason=reason)

    async def disconnect(self, target: str, *, include_jobs: bool = True) -> None:
        """Drop route and job-keyed cached connections for one target.

        The generation bump happens before any await so an in-flight dial
        started with the old target/config cannot publish a stale connection
        after this disconnect starts.  Only entries older than the new
        generation are removed; a connection created for the new generation
        while cleanup waits is preserved.
        """
        self.invalidate_target(target)
        generation = self.target_generation(target)
        async with self._lock(target):
            entry = self._connections.get(target)
            entry_generation = self._connection_generations.get(target, 0)
            if entry is not None and entry_generation < generation:
                self._connections.pop(target, None)
                self._connection_generations.pop(target, None)
                self._connection_signatures.pop(target, None)
                conn = entry[0]
                self._release_sftp_state(conn)
                conn.close()
                with contextlib.suppress(Exception):
                    await conn.wait_closed()
        if include_jobs:
            await self._drop_jobs_for_target(
                target, generation=generation, reason="target disconnected"
            )

    async def drop_legacy_target_connection(self, target: str) -> None:
        """Drop only the legacy target-keyed cache entry for *target*.

        Used when the container trust policy changes for a single job while
        the target generation and every other job-keyed connection must stay
        intact.  No generation is bumped, so in-flight dials and cached job
        connections are unaffected.
        """
        async with self._lock(target):
            entry = self._connections.pop(target, None)
            self._connection_generations.pop(target, None)
            self._connection_signatures.pop(target, None)
            if entry is None:
                return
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

        A job-owned connection is evicted only for its own job/generation;
        other jobs and the legacy target cache are untouched.
        """
        if isinstance(name_or_conn, str):
            name = name_or_conn
        else:
            job_key = self._conn_job_keys.get(id(name_or_conn))
            if job_key is not None:
                await self._drop_job_key(job_key, reason="discarded")
                return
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

    def _job_key_for_conn(
        self, conn: asyncssh.SSHClientConnection
    ) -> tuple[str, int] | None:
        return self._conn_job_keys.get(id(conn))

    async def close_all(self) -> None:
        targets = list(self._connections) + [
            entry.target_name
            for entry in list(self._job_connections.values())
            if entry.target_name
        ]
        for name in dict.fromkeys(targets):
            await self.disconnect(name)
        for key in list(self._job_connections):
            await self._drop_job_key(key, reason="shutdown")

    def has_connection(self, target: str) -> bool:
        """Whether an open container connection is cached for ``target``."""
        cached = self._connections.get(target)
        if cached is None or cached[0].is_closed():
            return False
        return self._connection_generations.get(target, 0) == self.target_generation(target)

    def known_targets(self) -> list[str]:
        return list(self._connections)

    def known_jobs(self) -> list[tuple[str, int]]:
        return list(self._job_connections)

    async def connection(
        self,
        target: TargetConfig,
        host: str,
        port: int,
        prompter: _Prompter | None = None,
    ) -> asyncssh.SSHClientConnection:
        name = target.name
        async with self._lock(name):
            epoch = self.target_generation(name)
            existing = self._connections.get(name)
            key = self._endpoint_key(host, port)
            signature = _target_dial_signature(target)
            cached_epoch = self._connection_generations.get(name, 0)
            cached_signature = self._connection_signatures.get(name)
            # Legacy/externally injected entries may have no metadata; treat
            # them as belonging to the current generation/signature so tests
            # and callers that seed the old two-tuple keep working.
            same_generation = cached_epoch == epoch
            same_signature = (
                cached_signature is None or cached_signature == signature
            )
            if (
                existing is not None
                and existing[1] == key  # same endpoint a refresh did not change
                and not existing[0].is_closed()
                and same_generation
                and same_signature
            ):
                return existing[0]

            old = existing
            stale = existing is not None and not (
                same_generation and same_signature
            )
            if stale:
                # Never keep a cached connection from an old target config or
                # invalidated generation: drop it before redialing.
                self._connections.pop(name, None)
                self._connection_generations.pop(name, None)
                self._connection_signatures.pop(name, None)
                self._release_sftp_state(old[0])
                await self.close_connection(old[0])
                old = None
            if old is not None and not old[0].is_closed():
                log.info(
                    "target %s: redialing container connection from %s to %s; "
                    "keeping the old connection until the new one is established",
                    target.name,
                    old[1],
                    key,
                )
            if self.target_generation(name) != epoch:
                raise StaleConnectionError(
                    f"target {name!r}: config changed during SSH dial"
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
                        self._connections.pop(name, None)
                        self._connection_generations.pop(name, None)
                        self._connection_signatures.pop(name, None)
                        self._release_sftp_state(old[0])
                raise
            if self.target_generation(name) != epoch:
                # The target was invalidated/reloaded while this dial ran.
                # Close the stale connection and refuse to publish it.
                await self.close_connection(conn)
                current = self._connections.get(name)
                if current is not None and old is not None and current[0] is old[0]:
                    self._connections.pop(name, None)
                    self._connection_generations.pop(name, None)
                    self._connection_signatures.pop(name, None)
                    self._release_sftp_state(old[0])
                    await self.close_connection(old[0])
                raise StaleConnectionError(
                    f"target {name!r}: config changed during SSH dial"
                )
            self._connections[name] = (conn, key)
            self._connection_generations[name] = epoch
            self._connection_signatures[name] = signature
            if old is not None and old[0] is not conn:
                self._release_sftp_state(old[0])
                await self.close_connection(old[0])
            return conn

    async def job_connection(
        self,
        target: TargetConfig,
        job_id: str,
        host: str,
        port: int,
        *,
        generation: int = 0,
        transport: object | None = None,
        prompter: _Prompter | None = None,
    ) -> asyncssh.SSHClientConnection:
        """Return the cached container connection for one job generation.

        The cache key is ``(job_id, generation)`` rather than the target name:
        a Slurm target owns several independent containers, so target-keyed
        caching would let one job's redial or stop invalidate another job's
        connection.  Requesting a newer generation fences and closes every
        older generation for the same job before dialing.

        With a :class:`RouteMuxTransport` the container SSH bytes travel over a
        mux stream addressed to ``job_id`` (one outer route channel total).  A
        ``None`` transport keeps the legacy direct dial but still caches per
        job/generation, which is useful for a direct per-job endpoint.
        """
        job_id = str(job_id)
        if not job_id:
            raise SSHError("job-scoped connection requires a non-empty job id")
        generation = int(generation)
        key = (job_id, generation)
        fence = self._job_fence_token(job_id, generation)
        async with self._job_lock(key):
            # Re-check the fence before any cache reuse or dial: a disconnect
            # that bumped it while we waited on the lock must reject this
            # caller instead of returning a connection about to be closed.
            if self._job_fence_token(job_id, generation) != fence:
                raise StaleConnectionError(
                    f"job {job_id!r}: generation {generation} is stale "
                    "(job disconnected while waiting for job SSH dial)"
                )
            target_epoch = self.target_generation(target.name)
            target_signature = _target_dial_signature(target)
            highest = self._job_generations.get(job_id)
            if highest is not None and generation < highest:
                raise SSHError(
                    f"job {job_id!r}: generation {generation} is stale "
                    f"(current {highest}); refusing to reuse an old endpoint"
                )
            if highest is None or generation > highest:
                self._job_generations[job_id] = generation
            await self._fence_older_generations(job_id, generation)
            existing = self._job_connections.get(key)
            endpoint = self._endpoint_key(host, port)
            same_target = (
                existing is not None
                and existing.target_name == target.name
                and existing.target_generation == target_epoch
                and existing.target_signature == target_signature
            )
            if (
                existing is not None
                and same_target
                and existing.endpoint_key == endpoint
                and not existing.conn.is_closed()
            ):
                return existing.conn
            if existing is not None:
                await self._drop_job_entry(
                    existing,
                    reason="target config changed" if not same_target else "redial",
                )
            if self.target_generation(target.name) != target_epoch:
                raise StaleConnectionError(
                    f"target {target.name!r}: config changed during job SSH dial"
                )
            if transport is None:
                conn = await self._dial(target, host, port, prompter)
                entry = _JobConnection(
                    job_id=job_id,
                    generation=generation,
                    endpoint_key=endpoint,
                    conn=conn,
                    target_name=target.name,
                    target_generation=target_epoch,
                    target_signature=target_signature,
                )
            else:
                entry = await self._dial_job_over_mux(
                    target,
                    job_id,
                    generation,
                    host,
                    port,
                    endpoint,
                    transport,
                    prompter,
                )
                entry.target_name = target.name
                entry.target_generation = target_epoch
                entry.target_signature = target_signature
            fence_bumped = self._job_fence_token(job_id, generation) != fence
            target_changed = self.target_generation(target.name) != target_epoch
            current_generation = self._job_generations.get(job_id)
            generation_superseded = (
                current_generation is not None
                and current_generation != generation
            )
            if fence_bumped or target_changed or generation_superseded:
                await self._dispose_job_entry(
                    entry,
                    reason=(
                        "job disconnected"
                        if fence_bumped
                        else "target config changed"
                        if target_changed
                        else "job generation superseded"
                    ),
                )
                if fence_bumped:
                    raise StaleConnectionError(
                        f"job {job_id!r}: generation {generation} is stale "
                        "(job disconnected during job SSH dial)"
                    )
                if generation_superseded:
                    raise StaleConnectionError(
                        f"job {job_id!r}: generation {generation} is stale "
                        f"(current {current_generation}); refusing to cache an "
                        "old endpoint"
                    )
                raise StaleConnectionError(
                    f"target {target.name!r}: config changed during job SSH dial"
                )
            self._job_connections[key] = entry
            self._conn_job_keys[id(entry.conn)] = key
            return entry.conn

    async def _dial_job_over_mux(
        self,
        target: TargetConfig,
        job_id: str,
        generation: int,
        host: str,
        port: int,
        endpoint: str,
        transport,
        prompter: _Prompter | None,
    ) -> _JobConnection:
        """Open one mux stream and run a real container SSH client over it."""
        stream = await transport.open_stream(job_id, endpoint)
        try:
            gateway_sock, pump_sock = socket.socketpair()
        except OSError as exc:
            with contextlib.suppress(Exception):
                await stream.reset("no socketpair")
            raise SSHError(f"could not create a mux pump socket: {exc}") from exc
        pump_reader = pump_writer = None
        try:
            pump_reader, pump_writer = await asyncio.open_connection(
                sock=pump_sock
            )
        except BaseException:
            with contextlib.suppress(Exception):
                gateway_sock.close()
            with contextlib.suppress(Exception):
                pump_sock.close()
            with contextlib.suppress(Exception):
                await stream.reset("no pump")
            raise
        # Start the pumps before the SSH handshake: the client and server
        # banners both travel through the stream, so a dial that ran first
        # would wait forever for bytes nobody is moving.
        tasks = (
            asyncio.create_task(
                self._pump_socket_to_stream(
                    pump_reader, stream, job_id=job_id
                )
            ),
            asyncio.create_task(
                self._pump_stream_to_socket(
                    stream, pump_writer, job_id=job_id
                )
            ),
        )
        try:
            conn = await self._dial(
                target, host, port, prompter, sock=gateway_sock
            )
        except BaseException:
            for task in tasks:
                task.cancel()
            with contextlib.suppress(Exception):
                gateway_sock.close()
            with contextlib.suppress(Exception):
                pump_writer.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(pump_writer.wait_closed(), 2.0)
            with contextlib.suppress(Exception):
                await stream.reset("container dial failed")
            with contextlib.suppress(Exception):
                await asyncio.wait_for(
                    asyncio.gather(*tasks, return_exceptions=True), 2.0
                )
            raise
        return _JobConnection(
            job_id=job_id,
            generation=generation,
            endpoint_key=endpoint,
            conn=conn,
            stream=stream,
            pump_writer=pump_writer,
            pump_tasks=tasks,
            transport=transport,
        )

    @staticmethod
    async def _pump_socket_to_stream(reader, stream, *, job_id: str) -> None:
        """Socket (inner SSH client) -> mux stream, half-closing on EOF."""
        try:
            while True:
                data = await reader.read(MUX_MAX_DATA_FRAME)
                if not data:
                    with contextlib.suppress(Exception):
                        await stream.close()
                    return
                await stream.write(data)
        except (asyncio.CancelledError, OSError):
            return
        except Exception as exc:  # noqa: BLE001 - isolate one job
            log.debug("job %s mux socket->stream pump ended: %s", job_id, exc)
            with contextlib.suppress(Exception):
                await stream.reset("pump failed")

    @staticmethod
    async def _pump_stream_to_socket(stream, writer, *, job_id: str) -> None:
        """Mux stream -> socket, closing the socket on EOF/reset."""
        try:
            while True:
                try:
                    data = await stream.read(MUX_MAX_DATA_FRAME)
                except Exception as exc:  # StreamReset / ConnectionClosed
                    log.debug("job %s mux stream reset: %s", job_id, exc)
                    return
                if not data:
                    return
                writer.write(data)
                await writer.drain()
        except (asyncio.CancelledError, OSError):
            return
        finally:
            with contextlib.suppress(Exception):
                writer.close()

    async def _fence_older_generations(
        self, job_id: str, generation: int
    ) -> None:
        """Close every cached generation of *job_id* older than *generation*."""
        for key, entry in list(self._job_connections.items()):
            if entry.job_id == job_id and entry.generation != generation:
                log.info(
                    "job %s: fencing stale connection generation %d "
                    "(requested %d)",
                    job_id,
                    entry.generation,
                    generation,
                )
                await self._drop_job_entry(entry, reason="generation fenced")

    async def _dispose_job_entry(
        self, entry: _JobConnection, *, reason: str
    ) -> None:
        for task in entry.pump_tasks:
            if not task.done():
                task.cancel()
        await self.close_connection(entry.conn)
        stream = entry.stream
        if stream is not None:
            with contextlib.suppress(Exception):
                await stream.reset(reason)
        writer = entry.pump_writer
        if writer is not None:
            with contextlib.suppress(Exception):
                writer.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(writer.wait_closed(), 2.0)
        if entry.pump_tasks:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(
                    asyncio.gather(
                        *entry.pump_tasks, return_exceptions=True
                    ),
                    3.0,
                )

    async def _drop_job_entry(self, entry: _JobConnection, *, reason: str) -> None:
        if self._job_connections.get(entry.key) is entry:
            self._job_connections.pop(entry.key, None)
        # Release the job-keyed SFTP state before dropping the reverse
        # mapping, which is what resolves the key.
        self._release_sftp_state(entry.conn)
        if self._conn_job_keys.get(id(entry.conn)) == entry.key:
            self._conn_job_keys.pop(id(entry.conn), None)
        await self._dispose_job_entry(entry, reason=reason)

    async def _drop_job_key(
        self, key: tuple[str, int], *, reason: str
    ) -> None:
        async with self._job_lock(key):
            entry = self._job_connections.get(key)
            if entry is not None:
                await self._drop_job_entry(entry, reason=reason)

    async def _drop_job_key_if_entry(
        self, entry: _JobConnection, *, reason: str
    ) -> None:
        async with self._job_lock(entry.key):
            current = self._job_connections.get(entry.key)
            if current is entry:
                await self._drop_job_entry(entry, reason=reason)

    async def disconnect_job(
        self, job_id: str, *, generation: int | None = None
    ) -> None:
        """Drop one job's cached connection(s); never touches other jobs.

        The publish fence is bumped synchronously before any await so an
        in-flight dial started before this disconnect cannot cache its
        connection after cleanup returns.
        """
        job_id = str(job_id)
        if generation is not None:
            generation = int(generation)
        self._bump_job_fence(job_id, generation)
        for key in list(self._job_connections):
            if key[0] != job_id:
                continue
            if generation is not None and key[1] != generation:
                continue
            await self._drop_job_key(key, reason="job stopped")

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
        epoch = self.target_generation(target.name)
        conn = await self._dial(target, host, port, prompter)
        if self.target_generation(target.name) != epoch:
            await self.close_connection(conn)
            raise StaleConnectionError(
                f"target {target.name!r}: config changed during SSH dial"
            )
        return conn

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
        sock: socket.socket | None = None,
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
        # A host pin or known_hosts file is active trust and must still be
        # enforced even when the policy is "off".
        accept_any = (
            target.host_key_check == "off"
            and not pin
            and not target.known_hosts
        )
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
            # ``client_public_key`` selects an agent identity. Only pass it when
            # an agent is active; legacy/disabled mode must not hand asyncssh a
            # public key file as if it were a private client key.
            if target.agent_path not in (None, "none"):
                client_keys.append(target.client_public_key)
        server_host_key_algs = target.host_key_algorithms or ()
        extra: dict[str, object] = {}
        if sock is not None:
            # The bytes come from a mux stream pumped into this socket; the
            # host/port still drive host-key checking and the reported peer.
            extra["sock"] = sock
        try:
            return await connect_ssh(
                host,
                name=target.name,
                port=port,
                **extra,
                username=username,
                client_keys=client_keys,
                agent_path=target.agent_path,
                agent_only=target.agent_only,
                client_key_sha256=target.client_key_sha256,
                # The container sshd is untrusted: never forward the agent to it,
                # and never let asyncssh add the ambient agent beside the
                # container key.  Otherwise every agent key is offered before
                # client_key and a full agent hits the sshd's MaxAuthTries.  An
                # opted-in agent (agent_path) only supplies the container key.
                ambient_agent=False,
                identities_only=bool(target.client_key or target.client_public_key),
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
                f"export {_sh_identifier(k)}={shlex.quote(str(v))};"
                for k, v in env.items()
            )
            full = f"{exports} {full}"
        if cwd:
            # The command string is intentionally interpreted by the shell
            # *inside the remote container*; it is never interpolated into a
            # local shell.
            full = f"cd {_shquote(_cd_operand(cwd))} && {full}"
        if isinstance(stdin, str):
            stdin = stdin.encode()
        if timeout is not None and timeout <= 0:
            raise SSHError("remote command timed out")
        max_output = EXEC_MAX_OUTPUT_BYTES
        loop = asyncio.get_running_loop()
        started = loop.time()
        process = None
        late_channel_open_handled = False
        create_task = asyncio.ensure_future(
            conn.create_process(
                full,
                encoding=None,
                request_pty=False,
                stdin=asyncssh.PIPE,
                stdout=asyncssh.PIPE,
                stderr=asyncssh.PIPE,
            )
        )
        try:
            # Creation is shielded because asyncssh's create()/_open() path has
            # no cancellation cleanup; timing out during channel open would
            # leave an open session channel.  Wait for the process handle first
            # and close any late result from _claim_or_defer_created_process.
            process = await asyncio.wait_for(
                asyncio.shield(create_task), timeout=timeout
            )
            if timeout is None:
                remaining = None
            else:
                remaining = timeout - (loop.time() - started)
                if remaining <= 0:
                    raise asyncio.TimeoutError
            return await asyncio.wait_for(
                _collect_process_result(process, stdin, command, max_output),
                timeout=remaining,
            )
        except asyncio.TimeoutError as exc:
            raise SSHError("remote command timed out") from exc
        except _CommandOutputExceeded as exc:
            raise SSHError(
                f"{self._conn_slot(conn)}remote command output exceeded "
                f"{max_output} bytes"
            ) from exc
        except asyncssh.Error as exc:
            # ChannelOpenError (a subclass of asyncssh.Error) means the remote
            # sshd refused a new session channel on this connection, typically
            # because its per-connection MaxSessions cap was reached.  Drop the
            # cached connection so the next request can redial.
            if is_channel_open_error(exc):
                late_channel_open_handled = True
                await self.discard_connection(conn)
                raise SSHError(
                    _channel_open_message(
                        f"{self._conn_slot(conn)}failed to open SSH session channel",
                        exc,
                    )
                ) from exc
            raise SSHError(f"{self._conn_slot(conn)}remote command failed: {exc}") from exc
        finally:
            if process is not None:
                await close_process(process)
            else:
                async def _discard_late_channel_open_error() -> None:
                    await self.discard_connection(conn)

                await _claim_or_defer_created_process(
                    create_task,
                    None
                    if late_channel_open_handled
                    else _discard_late_channel_open_error,
                )

    @contextlib.asynccontextmanager
    async def process_session(
        self,
        conn: asyncssh.SSHClientConnection,
        command: str,
        *,
        max_sessions: int | None = None,
    ):
        """Open one bounded streaming exec channel and always clean it up.

        The channel open shares the connection's SFTP/channel budget and open
        lock.  Transient channel-open refusals retry with backoff and never
        discard or tear down an active shared connection.  The yielded process
        is closed/killed on exit, including cancellation, so a truncated
        upload never leaves a remote tar running.
        """
        limit = MAX_SFTP_SESSIONS if max_sessions is None else max_sessions
        if limit < 1:
            raise ValueError("max_sessions must be positive")
        async with self._sftp_sem(conn, limit):
            try:
                process = None
                for attempt in range(1, SFTP_OPEN_MAX_ATTEMPTS + 1):
                    async with self._sftp_open_lock(conn):
                        try:
                            process = await conn.create_process(
                                command,
                                encoding=None,
                                request_pty=False,
                                stdin=asyncssh.PIPE,
                                stdout=asyncssh.PIPE,
                                stderr=asyncssh.PIPE,
                            )
                            break
                        except (asyncssh.Error, OSError) as exc:
                            transient = (
                                is_channel_open_error(exc)
                                and getattr(exc, "code", None)
                                != _SFTP_OPEN_PROHIBITED
                            )
                            if (
                                attempt >= SFTP_OPEN_MAX_ATTEMPTS
                                or not transient
                            ):
                                if transient:
                                    msg = _channel_open_message(
                                        f"{self._conn_slot(conn)}failed to "
                                        "open SSH session channel",
                                        exc,
                                    )
                                else:
                                    msg = (
                                        f"{self._conn_slot(conn)}remote command "
                                        f"failed: {exc}"
                                    )
                                raise SSHError(msg) from exc
                            log.warning(
                                "ssh session channel open attempt %d/%d "
                                "failed on %s: %s",
                                attempt,
                                SFTP_OPEN_MAX_ATTEMPTS,
                                conn,
                                exc,
                            )
                    # The open lock is released here: backoff must not block
                    # other channel opens on the same connection.
                    await asyncio.sleep(
                        SFTP_OPEN_BACKOFF_BASE * 2 ** (attempt - 1)
                    )
                if process is None:  # pragma: no cover - loop invariant
                    raise SSHError("session channel open failed")
                try:
                    yield process
                finally:
                    await close_process(process)
            finally:
                if (
                    self._target_for_conn(conn) is None
                    and self._job_key_for_conn(conn) is None
                ):
                    # Dedicated/one-shot connections are closed by the caller;
                    # drop their bound channel state when the operation ends.
                    self._release_sftp_state(conn)

    async def run_helper(
        self,
        conn: asyncssh.SSHClientConnection,
        helper_argv,
        *,
        stdin: bytes | str = b"",
        timeout: float = 15.0,
        env: Mapping[str, str] | None = None,
        max_output_bytes: int = HELPER_DEFAULT_MAX_OUTPUT,
        kill_grace: float = HELPER_KILL_GRACE,
    ) -> HelperResult:
        """Invoke one fixed helper over the existing route connection.

        Unlike :meth:`run`, a refused channel is reported as an unavailable
        helper and never discards or redials the connection: managed work must
        not fall back to a second login or a generic command string.
        """
        return await run_helper(
            conn,
            helper_argv,
            stdin=stdin,
            timeout=timeout,
            env=env,
            max_output_bytes=max_output_bytes,
            kill_grace=kill_grace,
        )

    async def create_session(
        self,
        conn: asyncssh.SSHClientConnection,
        cwd: str | None,
        columns: int,
        rows: int,
        term: str = "xterm-256color",
    ) -> asyncssh.SSHClientProcess:
        token = secrets.token_hex(12)
        command = _session_bootstrap_command(cwd, token)
        try:
            process = await conn.create_process(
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
        try:
            setattr(process, "computemcp_shell_marker", token)
        except AttributeError:
            log.warning(
                "PTY process does not accept the shell marker token; "
                "session foreground status stays unknown"
            )
        return process

    def _conn_slot(self, conn: asyncssh.SSHClientConnection) -> str:
        """Return an identifying prefix for a cached connection."""
        job_key = self._conn_job_keys.get(id(conn))
        if job_key is not None:
            return f"job {job_key[0]!r} (generation {job_key[1]}): "
        name = self._target_for_conn(conn)
        return f"target {name!r}: " if name is not None else ""

    def _sftp_open_lock(self, conn: asyncssh.SSHClientConnection) -> asyncio.Lock:
        key = self._sftp_state_key(conn)
        return self._sftp_locks.setdefault(key, asyncio.Lock())

    def _sftp_sem(
        self, conn: asyncssh.SSHClientConnection, max_sessions: int
    ) -> asyncio.Semaphore:
        key = self._sftp_state_key(conn)
        return self._sftp_sems.setdefault(key, asyncio.Semaphore(max_sessions))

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
                if (
                    self._target_for_conn(conn) is None
                    and self._job_key_for_conn(conn) is None
                ):
                    # Dedicated/one-shot connections are closed by the caller
                    # after this context exits; drop their bound state now.
                    self._release_sftp_state(conn)


def _cd_operand(cwd: str) -> str:
    """Return *cwd* as a ``cd`` operand that cannot be parsed as an option.

    Quoting removes shell metacharacters but does not stop ``cd`` from treating
    a leading ``-`` argument as an option (``-P``/``-L``/``-``), so relative
    paths beginning with ``-`` are anchored with ``./``.  Absolute paths start
    with ``/`` and are unchanged.
    """
    if cwd.startswith("-"):
        return "./" + cwd
    return cwd


def _session_bootstrap_script(cwd: str | None, token: str) -> str:
    """Build the POSIX-sh bootstrap that launches bash with the marker rcfile.

    The heredoc is attached to fd 3 and read through ``/dev/fd/3``.  The
    script itself contains POSIX syntax only; :func:`_session_bootstrap_command`
    wraps it so a non-POSIX account shell (fish, csh/tcsh) parses just one
    simple command and ``/bin/sh`` runs this script.  Managed containers wrap
    bash in an account-shell script (``computemcp-shell`` or
    ``computemcp-<user>-shell``); those wrappers are recognized as bash so the
    marker rcfile is installed.  Other non-bash shells, a missing bash, or a
    missing ``/dev/fd/3`` fall back to a plain login shell without shell
    integration, and a missing or non-executable expected shell falls back to
    ``sh -l``.
    """
    wrapper = build_bash_wrapper_script(token)
    lines = []
    if cwd:
        lines.append(f"cd -- {_shquote(_cd_operand(cwd))} || exit 1")
    lines.extend(
        [
            '_shell="${SHELL:-/bin/bash}"',
            'case "${_shell##*/}" in',
            "  bash|computemcp-shell|computemcp-*-shell)",
            '    if [ -x "$_shell" ]; then',
            "      exec 3<<'COMPUTEMCP_RC'",
            wrapper.rstrip("\n"),
            "COMPUTEMCP_RC",
            "      if [ -r /dev/fd/3 ]; then",
            '        exec "$_shell" --rcfile /dev/fd/3 -i',
            "      fi",
            '      exec "$_shell" -l',
            "    fi",
            "    ;;",
            "esac",
            'if [ -x "$_shell" ]; then',
            '  exec "$_shell" -l',
            "fi",
            "exec sh -l",
        ]
    )
    return "\n".join(lines) + "\n"


def _base64_payload(script: str) -> str:
    """Encode *script* as single-line base64 for the SSH exec string.

    The alphabet is ``[A-Za-z0-9+/=]`` with no newlines, backslashes or quote
    characters, so it survives single-quoted parsing in fish, csh/tcsh and
    POSIX shells (tcsh rejects multi-line single-quoted strings) and keeps
    the exec string well below Dropbear's 9000-byte command limit.
    """
    return base64.b64encode(script.encode("utf-8")).decode("ascii")


# Characters that are safe unescaped inside single quotes in POSIX sh, fish
# and csh/tcsh.  Fish and csh/tcsh still interpret backslash escapes inside
# single quotes, and some shells expand other metacharacters there, so the
# direct fallback accepts only this strict path charset; everything else uses
# the base64 cwd transport.
_SESSION_PLAIN_CWD_SAFE_RE = re.compile(r"^[A-Za-z0-9._/~@:+=, -]+$")


def _session_plain_command(cwd: str | None) -> str:
    """Build a short launch that keeps *cwd* and a login shell, no markers.

    Used when the integrated base64 bootstrap would exceed the bounded SSH
    exec command size.  The outer command stays parseable by fish and csh/tcsh
    and delegates to POSIX ``/bin/sh``.  A path in the strict safe charset is
    passed shell-quoted directly; any other path (backslash, quotes, newlines,
    non-ASCII, other metacharacters) is passed to the POSIX script as base64
    so the command never grows with quoting escapes and never contains a
    newline.  The base64 decoder appends a one-byte sentinel before command
    substitution and strips exactly that last byte afterwards, so trailing
    newlines in *cwd* survive command substitution.  If the cwd decoder is
    unavailable, the login shell still starts without shell integration.
    """
    wrapper = 'test -x /bin/sh || exec "$SHELL" -l; '
    if cwd is None:
        return wrapper + "/bin/sh -c 'exec \"${SHELL:-/bin/sh}\" -l'"
    direct = (
        wrapper
        + '/bin/sh -c \'cd -- "$1" || exit 1; '
        + 'exec "${SHELL:-/bin/sh}" -l\' sh '
        + _shquote(_cd_operand(cwd))
    )
    if (
        _SESSION_PLAIN_CWD_SAFE_RE.fullmatch(cwd) is not None
        and len(direct.encode("utf-8")) <= SESSION_BOOTSTRAP_COMMAND_MAX_BYTES
    ):
        return direct
    payload = base64.b64encode(_cd_operand(cwd).encode("utf-8")).decode("ascii")
    script = (
        '_c="$(printf %s "$1"|base64 -d 2>/dev/null; printf x)"; '
        '_c=${_c%x}; '
        '[ -n "$_c" ]||exec "${SHELL:-/bin/sh}" -l; '
        'cd -- "$_c"||exit 1; '
        'exec "${SHELL:-/bin/sh}" -l'
    )
    return wrapper + f"/bin/sh -c '{script}' sh '{payload}'"


def _session_bootstrap_command(cwd: str | None, token: str) -> str:
    """Wrap the POSIX bootstrap in a command non-POSIX login shells accept.

    The SSH exec string is parsed by the account's login shell.  Fish and
    csh/tcsh reject POSIX case/heredoc syntax, so the outer command consists
    only of commands and quoting they all understand.  It uses ``/bin/sh``
    when executable and falls back to the account's plain login shell if
    POSIX sh is unavailable.  Inside ``sh`` the base64 payload is decoded
    with ``base64 -d`` into an argument of the shell and evaluated; if the
    decoder is missing or fails the command falls back to a plain login
    shell without shell integration.  Keeping the payload in an argument
    leaves stdin attached to the PTY.

    The emitted command never exceeds
    :data:`SESSION_BOOTSTRAP_COMMAND_MAX_BYTES`; when the integrated bootstrap
    is larger (a very long or quote-heavy cwd), a short cwd-preserving login
    shell launches without shell integration instead.  A cwd above
    :data:`SESSION_CWD_MAX_BYTES` UTF-8 bytes is rejected before any command
    is built.
    """
    if cwd is not None and len(cwd.encode("utf-8")) > SESSION_CWD_MAX_BYTES:
        raise SSHError(
            f"session cwd must be at most {SESSION_CWD_MAX_BYTES} UTF-8 bytes"
        )
    script = _session_bootstrap_script(cwd, token)
    payload = _base64_payload(script)
    decoder = (
        '_c="$(printf %s "$1"|base64 -d 2>/dev/null)"; '
        '[ -n "$_c" ]&&eval "$_c"; '
        'exec "${SHELL:-/bin/sh}" -l'
    )
    command = (
        'test -x /bin/sh || exec "$SHELL" -l; '
        f"/bin/sh -c '{decoder}' sh '{payload}'"
    )
    if len(command.encode("utf-8")) <= SESSION_BOOTSTRAP_COMMAND_MAX_BYTES:
        return command
    fallback = _session_plain_command(cwd)
    if len(fallback.encode("utf-8")) > SESSION_BOOTSTRAP_COMMAND_MAX_BYTES:
        raise SSHError(
            "session cwd is too long for the bounded SSH launch command "
            f"(maximum {SESSION_CWD_MAX_BYTES} UTF-8 bytes)"
        )
    return fallback


def _shquote(value: str) -> str:
    return "'" + value.replace("'", "'\\''") + "'"


_ENV_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _sh_identifier(name: str) -> str:
    """Validate an environment variable name so it cannot inject shell syntax."""
    if not _ENV_NAME_RE.match(name):
        raise SSHError(f"invalid environment variable name {name!r}")
    return name
