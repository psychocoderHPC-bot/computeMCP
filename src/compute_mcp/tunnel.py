# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Route-first SSH tunneling for the gateway.

Instead of launching an external ``ssh -N -L ...`` process, the gateway now
opens the gateway -> login/route host connection itself with asyncssh (see
``ssh_backend.dial_route``) and asks that live connection to forward a local
loopback port to the container endpoint.  The same connection can run trusted
remote commands (dynamic provisioning and container recovery).

OpenSSH aliases from ``ssh_targets`` are still resolved by the local ``ssh``
client via ``ssh -G`` (no shell), so per-alias ``HostName``/``User``/``Port``/
``IdentityFile``/``ProxyJump`` settings are honored.  ``ProxyCommand`` is
rejected because it has no asyncssh equivalent.

In ``direct`` transport no connection is opened; the target is reached directly
at ``remote_host:remote_port``.  This is useful when the gateway already runs
next to the container or in tests, and keeps the same state machine for both
modes.
"""

from __future__ import annotations

import asyncio
import contextlib
import fnmatch
import functools
import glob
import inspect
import logging
import os
import posixpath
import pwd
import re
import shlex
import socket
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone

import asyncssh

from . import bundle as bundle_module
from .config import SSHConfig, TargetConfig, TransportConfig
from .ssh_backend import (
    SSHError,
    FactorPrompter,
    MuxLimits,
    RouteMuxTransport,
    dial_route,
    make_factor_prompter,
    with_channel_open_retry,
)

log = logging.getLogger("compute_mcp.tunnel")


class TunnelError(RuntimeError):
    pass


class ForwardError(TunnelError):
    """The retained route could not install or probe the new forward."""


# Let the remote deadline fire before the SSH-side safety deadline.
_REMOTE_REPLY_GRACE = 5


async def _run_bounded_command(
    connection: asyncssh.SSHClientConnection,
    command: str,
    timeout: float,
) -> asyncssh.SSHCompletedProcess[bytes]:
    """Bound the remote process group, not just the SSH client's wait.

    GNU timeout kills the helper group at its deadline even if SSH disconnects.
    Detached runtime monitors and scheduler allocations are not in this group.
    """
    wrapped = shlex.join(
        [
            "exec",
            "timeout",
            "--signal=KILL",
            f"{timeout:g}s",
            "bash",
            "-c",
            command,
        ]
    )
    try:
        result = await connection.run(
            wrapped,
            check=False,
            encoding=None,
            timeout=timeout + _REMOTE_REPLY_GRACE,
        )
    except TimeoutError as exc:
        raise TunnelError(
            f"remote command exceeded {timeout:g}s; cleanup could not be confirmed"
        ) from exc
    signal_name = (getattr(result, "exit_signal", None) or (None,))[0]
    if result.exit_status in (124, 137) or signal_name == "KILL":
        raise TunnelError(
            f"remote command timed out or was killed (timeout limit: {timeout:g}s)"
        )
    return result


# Mirrors ``gateway._parse_provision_endpoint``.  Duplicated here (rather than
# imported) to avoid a circular import: gateway imports tunnel, so tunnel must
# not import gateway at module load time.
_ENDPOINT_RE = re.compile(
    r"^(?:ENDPOINT\s+)?(?P<host>[A-Za-z0-9_.\-]+):(?P<port>\d{1,5})\s*$",
    re.IGNORECASE,
)


def format_provision_env(provision_env: dict[str, str] | None) -> str:
    """Render ``provision_env`` as quoted ``export`` statements for one command.

    The gateway cannot rely on SSH ``AcceptEnv`` (a site may not forward an
    arbitrary variable), so the resolved values are shipped as shell-quoted
    ``export NAME='value';`` statements prepended to the trusted provision
    command.  ``shlex.quote`` protects embedded whitespace and newlines; the
    command itself is still executed as a shell command string over the route
    connection, exactly as before.  Every value is validated to contain no NUL,
    which a shell string cannot carry safely.
    """
    if not provision_env:
        return ""
    statements: list[str] = []
    for name, value in provision_env.items():
        text = "" if value is None else str(value)
        if "\x00" in name or "\x00" in text:
            raise TunnelError(
                f"provisioning environment {name!r} contains a NUL byte"
            )
        statements.append(f"export {name}={shlex.quote(text)};")
    return " ".join(statements)


def parse_provision_endpoint(output: str) -> tuple[str, int] | None:
    """Return the first ``host:port`` line from provisioning stdout.

    A leading ``ENDPOINT`` marker is accepted but optional, so a script can
    print other diagnostic lines and one final endpoint line.  Kept identical
    to ``gateway._parse_provision_endpoint``.
    """
    for line in output.splitlines():
        match = _ENDPOINT_RE.match(line.strip())
        if not match:
            continue
        port = int(match.group("port"))
        if 0 < port < 65536:
            return match.group("host"), port
    return None


def _unquote(value: str) -> str:
    """Strip a single layer of surrounding quotes from an ``ssh -G`` value."""
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
        return value[1:-1]
    return value


def _default_ssh_user() -> str | None:
    """Return the local account OpenSSH uses when no ``User`` is configured."""
    try:
        return pwd.getpwuid(os.geteuid()).pw_name
    except Exception:  # noqa: BLE001 - no local account name available
        return None


def _strip_ssh_comment(line: str) -> str:
    """Remove an unquoted ``#`` comment from an SSH config line."""
    quote: str | None = None
    escaped = False
    for index, char in enumerate(line):
        if escaped:
            escaped = False
            continue
        if char == "\\" and quote != "'":
            escaped = True
            continue
        if quote is not None:
            if char == quote:
                quote = None
            continue
        if char in ("'", '"'):
            quote = char
        elif char == "#":
            return line[:index]
    return line


def _ssh_config_tokens(text: str) -> list[str]:
    """Split an SSH config directive argument list, honoring quoting."""
    text = _strip_ssh_comment(text)
    try:
        return shlex.split(text, comments=False, posix=True)
    except ValueError:
        return text.split()


def _ssh_patterns_match(
    value: str, patterns: list[str], *, case_sensitive: bool = True
) -> bool:
    """Match a value against OpenSSH host/user patterns."""
    candidate = value if case_sensitive else value.lower()
    matched = False
    for group in patterns:
        for raw_pattern in group.split(","):
            pattern = raw_pattern.strip()
            if not pattern:
                continue
            negated = pattern.startswith("!")
            if negated:
                pattern = pattern[1:]
            if not case_sensitive:
                pattern = pattern.lower()
            if fnmatch.fnmatchcase(candidate, pattern):
                if negated:
                    return False
                matched = True
    return matched


def _ssh_match_matches(
    tokens: list[str],
    alias: str,
    state: dict,
    local_user: str | None,
) -> tuple[bool, bool]:
    """Evaluate the ``Match`` criteria used to scope config directives.

    Returns ``(matched, exec_dependent)``.  ``exec_dependent`` is true when
    the match relied on conservatively treating ``Match exec`` as true.
    """
    if not tokens:
        return False, False
    # ``Match user`` sees the user known at this point in config parsing,
    # initially OpenSSH's implicit local-account default and updated by the
    # first active ``User`` directive seen so far.
    current_user = state.get("user", local_user)
    exec_dependent = False
    index = 0
    while index < len(tokens):
        raw_keyword = tokens[index]
        index += 1
        negated = raw_keyword.startswith("!")
        keyword = raw_keyword[1:].lower() if negated else raw_keyword.lower()
        criterion_exec = False
        if keyword == "all":
            condition = True
        elif keyword == "canonical":
            condition = state["canonicalize_hostname"]
        elif keyword == "final":
            condition = True
        elif keyword == "exec":
            if index >= len(tokens):
                return False, False
            index += 1
            # ``ssh -G`` already evaluated Match exec.  Re-running it here
            # would repeat side effects and block the event loop.  Treat the
            # criterion as potentially matching so an explicit User inside the
            # block is preserved instead of being cleared.
            condition = True
            criterion_exec = True
        else:
            if index >= len(tokens):
                return False, False
            argument = tokens[index]
            index += 1
            if keyword == "host":
                condition = _ssh_patterns_match(
                    state["hostname"], [argument], case_sensitive=False
                )
            elif keyword == "originalhost":
                condition = _ssh_patterns_match(
                    alias, [argument], case_sensitive=False
                )
            elif keyword == "user":
                condition = bool(current_user) and _ssh_patterns_match(
                    current_user, [argument]
                )
            elif keyword == "localuser":
                condition = bool(local_user) and _ssh_patterns_match(
                    local_user, [argument]
                )
            else:
                condition = False
        if negated:
            condition = not condition
        if not condition:
            return False, False
        if criterion_exec:
            exec_dependent = True
    return True, exec_dependent


def _scan_ssh_config_file(
    path: str,
    alias: str,
    state: dict,
    local_user: str | None,
    stack: set[str],
    directive: str,
    *,
    expected: str | None = None,
    uncertain: bool = False,
) -> bool:
    """Whether an active ``directive`` exists for ``alias`` in ``path``."""
    try:
        real_path = os.path.realpath(path)
        if real_path in stack:
            return False
        with open(path, encoding="utf-8", errors="replace") as handle:
            lines = handle.readlines()
    except OSError:
        return False
    config_dir = os.path.dirname(os.path.abspath(path))
    stack.add(real_path)
    try:
        active = True
        active_uncertain = uncertain
        for raw_line in lines:
            line = _strip_ssh_comment(raw_line).strip()
            if not line:
                continue
            match = re.match(r"^([A-Za-z][A-Za-z0-9]*)\s*(?:=\s*|\s+)(.*)$", line)
            if not match:
                continue
            keyword = match.group(1).lower()
            arguments = _ssh_config_tokens(match.group(2))
            if keyword == "include":
                if not active:
                    continue
                for pattern in arguments:
                    expanded = os.path.expanduser(pattern)
                    if not os.path.isabs(expanded):
                        expanded = os.path.join(config_dir, expanded)
                    for include_path in sorted(glob.glob(expanded)):
                        if _scan_ssh_config_file(
                            include_path,
                            alias,
                            state,
                            local_user,
                            stack,
                            directive,
                            expected=expected,
                            uncertain=active_uncertain,
                        ):
                            return True
                continue
            if keyword == "host":
                # OpenSSH host patterns are case-insensitive; Match user and
                # Match localuser remain case-sensitive.
                active = _ssh_patterns_match(
                    alias, arguments, case_sensitive=False
                )
                active_uncertain = False
                continue
            if keyword == "match":
                active, active_uncertain = _ssh_match_matches(
                    arguments, alias, state, local_user
                )
                continue
            if not active:
                continue
            if keyword == "hostname" and arguments and not state["hostname_set"]:
                state["hostname"] = arguments[0]
                state["hostname_set"] = True
            elif keyword == "port" and arguments and not state["port_set"]:
                with contextlib.suppress(ValueError):
                    state["port"] = int(arguments[0])
                    state["port_set"] = True
            elif (
                keyword == "canonicalizehostname"
                and arguments
                and not state["canonicalize_set"]
            ):
                state["canonicalize_hostname"] = (
                    arguments[0].lower() in ("yes", "always")
                )
                state["canonicalize_set"] = True
            elif keyword == "user" and arguments:
                if not state["user_set"]:
                    state["user"] = arguments[0]
                    state["user_set"] = True
                if directive == "user":
                    # Never let an uncertain Match exec block make the
                    # implicit OpenSSH local-account default look explicitly
                    # configured: a conditional User only counts when it
                    # matches the user ssh -G resolved.
                    if (
                        active_uncertain
                        and expected is not None
                        and arguments[0] != expected
                    ):
                        continue
                    return True
            elif keyword == directive and arguments:
                if expected is not None and arguments[0] != expected:
                    continue
                # Never let an uncertain Match exec block make the implicit
                # OpenSSH agent default look explicitly configured.
                if (
                    directive == "identityagent"
                    and arguments[0] == "SSH_AUTH_SOCK"
                    and active_uncertain
                ):
                    continue
                return True
        return False
    finally:
        stack.remove(real_path)


def _ssh_config_paths(ssh: SSHConfig) -> list[str]:
    """Return the SSH config files OpenSSH would read for this request."""
    if ssh.config:
        return [os.path.expanduser(ssh.config)]
    return [
        os.path.expanduser("~/.ssh/config"),
        "/etc/ssh/ssh_config",
    ]


def _ssh_config_sets_directive(
    alias: str,
    ssh: SSHConfig,
    directive: str,
    *,
    expected: str | None = None,
) -> bool:
    """Whether the effective SSH config explicitly sets ``directive`` for alias."""
    local_user = _default_ssh_user()
    state = {
        "hostname": alias,
        "hostname_set": False,
        "port": 22,
        "port_set": False,
        "canonicalize_hostname": False,
        "canonicalize_set": False,
        "user": local_user,
        "user_set": False,
    }
    stack: set[str] = set()
    for path in _ssh_config_paths(ssh):
        if _scan_ssh_config_file(
            path,
            alias,
            state,
            local_user,
            stack,
            directive,
            expected=expected,
        ):
            return True
    return False


def _ssh_config_sets_user(
    alias: str, ssh: SSHConfig, expected: str | None = None
) -> bool:
    """Whether the effective SSH config explicitly sets ``User`` for alias."""
    return _ssh_config_sets_directive(alias, ssh, "user", expected=expected)


def _ssh_config_sets_identity_agent(
    alias: str, ssh: SSHConfig, expected: str = "SSH_AUTH_SOCK"
) -> bool:
    """Whether the effective SSH config explicitly sets ``IdentityAgent``."""
    return _ssh_config_sets_directive(
        alias, ssh, "identityagent", expected=expected
    )


def _split_jump(token: str) -> tuple[str | None, str, int | None]:
    """Split a ``[user@]host[:port]`` or ``ssh://`` ProxyJump element."""
    if token.lower().startswith("ssh://"):
        token = token[len("ssh://"):]
        # ProxyJump URIs have no path/query; ignore any trailing component.
        for separator in ("/", "?", "#"):
            token = token.split(separator, 1)[0]
    user: str | None = None
    host = token
    port: int | None = None
    if "@" in host:
        user, host = host.rsplit("@", 1)
    if host.startswith("["):
        end = host.find("]")
        if end != -1:
            rest = host[end + 1:]
            host = host[1:end]
            if rest.startswith(":") and rest[1:].isdigit():
                port = int(rest[1:])
    elif ":" in host:
        candidate_host, _, candidate_port = host.rpartition(":")
        if candidate_port.isdigit():
            host = candidate_host
            port = int(candidate_port)
    return (user or None), host, port


async def _ssh_g(
    alias: str,
    ssh: SSHConfig,
    user: str | None = None,
    port: int | None = None,
) -> str:
    """Run the local ``ssh`` client in config-query mode for ``alias``."""
    argv = ["ssh"]
    if ssh.config:
        argv += ["-F", ssh.config]
    if user:
        argv += ["-l", user]
    if port is not None:
        argv += ["-p", str(port)]
    argv += ["-G", alias]
    try:
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
    except (OSError, ValueError) as exc:
        raise TunnelError(
            f"could not run local ssh to resolve alias {alias!r}: {exc}"
        ) from exc
    try:
        stdout, stderr = await asyncio.wait_for(
            proc.communicate(), timeout=ssh.connect_timeout
        )
    except asyncio.TimeoutError:
        with contextlib.suppress(Exception):
            proc.kill()
            await proc.wait()
        raise TunnelError(
            f"ssh -G {alias!r} timed out after {ssh.connect_timeout:g}s"
        ) from None
    if proc.returncode != 0:
        detail = stderr.decode(errors="replace").strip() or "no stderr"
        raise TunnelError(
            f"ssh -G {alias!r} failed (rc={proc.returncode}): {detail}"
        )
    return stdout.decode(errors="replace")


def _accepts_ssh_g_options(func, options: dict[str, object]) -> bool:
    """Whether an ``_ssh_g`` implementation accepts the given context flags."""
    try:
        parameters = list(inspect.signature(func).parameters.values())
    except (TypeError, ValueError):
        return False
    if any(parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in parameters):
        return True
    names = {
        parameter.name
        for parameter in parameters
        if parameter.kind
        in (inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY)
    }
    return all(name in names for name in options)


async def _resolve_route(
    alias: str,
    ssh: SSHConfig,
    _seen: set[str] | None = None,
    *,
    _user_override: str | None = None,
    _port_override: int | None = None,
) -> dict:
    """Resolve an OpenSSH alias into connection parameters via ``ssh -G``.

    Returns a dict with ``hostname``, ``user`` (or ``None``), ``port``,
    ``identityfiles`` (expanded, all repetitions), ``pubkey`` (False for
    ``PubkeyAuthentication no``) and ``jumps``: an ordered
    tuple of recursively resolved :func:`_resolve_route` results for the
    ``ProxyJump`` chain, client-nearest first.  Nothing is cached, so a config
    reload takes effect on the next call.
    """
    seen = set(_seen or ())
    if alias in seen:
        raise TunnelError(f"ProxyJump cycle detected at alias {alias!r}")
    seen.add(alias)

    ssh_g_options: dict[str, object] = {}
    if _user_override:
        ssh_g_options["user"] = _user_override
    if _port_override is not None:
        ssh_g_options["port"] = _port_override
    if ssh_g_options and _accepts_ssh_g_options(_ssh_g, ssh_g_options):
        output = await _ssh_g(alias, ssh, **ssh_g_options)
    else:
        output = await _ssh_g(alias, ssh)

    hostname: str | None = None
    user: str | None = None
    port: int | None = None
    identityfiles: list[str] = []
    pubkey = True
    proxyjump = ""
    proxycommand = ""
    agent_path = None
    identities_only = False

    for raw_line in output.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        key, _, value = line.partition(" ")
        key = key.strip().lower()
        value = value.strip()
        if key == "hostname" and value:
            hostname = _unquote(value)
        elif key == "user" and value:
            user = _unquote(value)
        elif key == "port" and value:
            with contextlib.suppress(ValueError):
                port = int(value)
        elif key == "identityfile" and value:
            identityfiles.append(os.path.expanduser(_unquote(value)))
        elif key == "pubkeyauthentication":
            # ``ssh -G`` prints "false" for no; older releases print "no".
            pubkey = value.lower() not in ("false", "no")
        elif key == "proxyjump":
            proxyjump = value
        elif key == "proxycommand":
            proxycommand = value
        elif key == "identityagent":
            agent_path = _unquote(value)
        elif key == "identitiesonly":
            identities_only = value == "yes"

    if _user_override:
        user = _user_override
    if _port_override is not None:
        port = _port_override

    if proxycommand:
        raise TunnelError(
            f"alias {alias!r} uses ProxyCommand, which is not supported; "
            "use ProxyJump instead"
        )

    resolved_hostname = hostname or alias
    resolved_port = port if port is not None else 22

    # OpenSSH always emits a ``user`` line in ``ssh -G`` output, falling back
    # to the local account name when the alias sets no ``User``.  Keep that
    # implicit default out of the route info so ``_dial_hop`` can apply the
    # configured target user; an explicit alias ``User`` still wins, even when
    # it happens to equal the local account name.  An explicit config file is
    # authoritative; for default configs a resolved user differing from the
    # local account is already explicit without reading the config files.
    if user is not None and _user_override is None:
        if ssh.config is not None:
            explicit_user = _ssh_config_sets_user(alias, ssh, user)
        else:
            explicit_user = user != _default_ssh_user()
            if not explicit_user:
                explicit_user = _ssh_config_sets_user(alias, ssh, user)
        if not explicit_user:
            user = None

    # OpenSSH always emits ``identityagent SSH_AUTH_SOCK`` in ``ssh -G``
    # output, even when no ``IdentityAgent`` is configured.  Keep that
    # implicit default out of the route info so ``_dial_hop`` can apply the
    # configured target ``agent_path`` (including ``"none"``); an explicit
    # alias ``IdentityAgent`` still wins, even when it selects the default
    # agent socket name.
    if agent_path == "SSH_AUTH_SOCK" and not _ssh_config_sets_identity_agent(
        alias, ssh, agent_path
    ):
        agent_path = None

    jumps: list[dict] = []
    for token in proxyjump.split(","):
        token = token.strip()
        if not token:
            continue
        jump_user, jump_host, jump_port = _split_jump(token)
        jump_info = await _resolve_route(
            jump_host,
            ssh,
            seen,
            _user_override=jump_user,
            _port_override=jump_port,
        )
        jumps.append(jump_info)

    return {
        "alias": alias,
        "hostname": resolved_hostname,
        "user": user,
        "port": resolved_port,
        "identityfiles": tuple(identityfiles),
        "pubkey": pubkey,
        "jumps": tuple(jumps),
        "agent_path": agent_path,
        "identities_only": identities_only,
    }


def _iter_hops(info: dict):
    """Yield resolved hops in dial order (jump hosts first, route last)."""
    for jump in info.get("jumps") or ():
        yield from _iter_hops(jump)
    yield info


async def _apply_configured_proxy_jump(
    route: str, info: dict, proxy_jump: str, ssh: SSHConfig
) -> dict:
    """Merge a target-level ``proxy_jump`` into the resolved route chain.

    The target's explicit ``proxy_jump`` used to be applied as
    ``ssh -J <proxy_jump> <route>`` on every attempt.  Reproduce that by
    resolving the configured alias and prepending it to the route's own
    ``ProxyJump`` chain, so ``_iter_hops`` dials the configured jump first and
    the route alias last through the same single connection chain.

    The alias's own config already honoring the same jump is left untouched, and
    an alias that would close a cycle is rejected instead of looping.
    """
    if proxy_jump == route:
        raise TunnelError(
            f"configured proxy_jump {proxy_jump!r} is the route alias itself"
        )
    if proxy_jump in {hop.get("alias") for hop in _iter_hops(info)}:
        # The route's own ProxyJump chain already goes through this alias.
        return info
    jump_info = await _resolve_route(proxy_jump, ssh)
    if route in {hop.get("alias") for hop in _iter_hops(jump_info)}:
        raise TunnelError(
            f"configured proxy_jump {proxy_jump!r} forms a cycle with "
            f"route {route!r}"
        )
    merged = dict(info)
    merged["jumps"] = (jump_info,) + tuple(info.get("jumps") or ())
    return merged


def _route_client_keys(target: TargetConfig, info: dict) -> list[str]:
    """Select route identities, never the container's separate credential.

    Legacy mode pools existing IdentityFiles across the route. Agent mode
    selects only this hop's identities and accepts public-only selectors.
    Missing OpenSSH default identity filenames are ignored in either mode.
    """
    keys: list[str] = []
    agent_mode = target.agent_path is not None
    for hop in (info,) if agent_mode else _iter_hops(info):
        for path in hop.get("identityfiles", ()):
            if agent_mode and not os.path.isfile(path):
                path += ".pub"
            if os.path.isfile(path) and path not in keys:
                keys.append(path)
    return keys


def route_agent_key(target: TargetConfig, connection) -> asyncssh.SSHKey:
    """The agent key that the login behind ``connection`` accepted.

    Provisioning authorizes this key in the container and the container dial
    selects it, so the two hops cannot use different identities.
    """
    key = connection.get_extra_info("agent_public_key") if connection else None
    if key is None:
        raise TunnelError(
            f"target {target.name!r}: no login authenticated with an agent key; "
            "reconnect the target"
        )
    return key


def _authorize_route_key(
    target: TargetConfig, connection, provision_env: dict[str, str] | None
) -> dict[str, str] | None:
    """Hand the accepted agent key of an agent-only login to the bundle."""
    if target.bundle is None or not target.agent_only:
        return provision_env
    key = route_agent_key(target, connection)
    return {
        **(provision_env or {}),
        "COMPUTEMCP_SSH_PUBLIC_KEY": key.export_public_key().decode().strip(),
    }


async def _close_connection(conn: asyncssh.SSHClientConnection | None) -> None:
    if conn is None:
        return
    with contextlib.suppress(Exception):
        conn.close()
    with contextlib.suppress(Exception):
        await conn.wait_closed()


# Host key types to ask for when a pinned route offers another key.  AsyncSSH
# preferred RSA before 2.25 and prefers Ed25519 since.
_HOST_KEY_TYPES = (
    ("rsa-sha2-512", "rsa-sha2-256"),
    ("ssh-ed25519",),
    ("ecdsa-sha2-nistp256", "ecdsa-sha2-nistp384", "ecdsa-sha2-nistp521"),
)


async def _dial_hop(
    info: dict,
    *,
    tunnel: asyncssh.SSHClientConnection | None,
    client_keys: list[str],
    prompter,
    pin: str | None,
    ssh: SSHConfig,
    name: str,
    fallback_user: str,
    passphrase: str | None = None,
    connect_timeout: float | None = None,
    agent_path: str | None = None,
    agent_only: bool = False,
    client_key_sha256: str | None = None,
) -> asyncssh.SSHClientConnection:
    """Dial one route hop, optionally through an already-open jump connection.

    ``agent_only`` ignores the hop's own identity settings: only ``agent_path``
    supplies keys.

    ``connect_timeout`` overrides ``ssh.connect_timeout`` for this dial; the
    short-lived route used during gateway shutdown passes a small value so a
    slow login node cannot stall teardown.
    """
    ssh_timeout = (
        connect_timeout if connect_timeout is not None else ssh.connect_timeout
    )
    host = info["hostname"]
    port = info["port"]
    # asyncssh's "unset" sentinel is (), not None: passing None crashes in
    # saslprep.  An empty user lets the SSH config alias / local account decide.
    username = info["user"] or fallback_user or ()
    if agent_only:
        if not info.get("pubkey", True):
            raise TunnelError(
                f"alias {info.get('alias')!r} sets PubkeyAuthentication no, "
                "which an agent-only target cannot use"
            )
        effective_agent_path = agent_path
    elif not info.get("pubkey", True):
        # PubkeyAuthentication no: no key file and no agent key.  Select the
        # explicit "none" agent so connect_ssh yields client_keys=None and
        # also keeps ambient agent/default identities out of public-key auth.
        client_keys = []
        effective_agent_path = "none"
    else:
        effective_agent_path = (
            (info.get("agent_path") or agent_path)
            if agent_path is not None
            else None
        )
    dial = functools.partial(
        dial_route,
        name=name,
        host=host,
        port=port,
        username=username,
        client_keys=client_keys,
        agent_path=effective_agent_path,
        agent_only=agent_only,
        client_key_sha256=client_key_sha256,
        identities_only=info.get("identities_only", False),
        passphrase=passphrase,
        prompter=prompter,
        host_key_sha256=pin,
        known_hosts=None,
        tunnel=tunnel,
        connect_timeout=ssh_timeout,
        keepalive_interval=ssh.server_alive_interval,
        keepalive_count_max=ssh.server_alive_count_max,
    )
    # The library's preferred key type differs between versions, but a pin names
    # one key of any type.  Host keys are checked before a login, so a further
    # attempt does not use up a second factor.
    errors: list[SSHError] = []
    for algorithms in ((), *(_HOST_KEY_TYPES if pin else ())):
        try:
            return await dial(host_key_algorithms=algorithms)
        except SSHError as exc:
            if not isinstance(
                exc.__cause__,
                (asyncssh.HostKeyNotVerifiable, asyncssh.KeyExchangeFailed),
            ):
                raise
            errors.append(exc)
    raise errors[0]


def _probe_once(host: str, port: int) -> bool:
    try:
        with socket.create_connection((host, port), timeout=0.75):
            return True
    except OSError:
        return False


async def answers_ssh(port: int, timeout: float = 10.0) -> bool:
    """Whether an SSH server answers behind a forwarded loopback port.

    The forward accepts connections even when nothing listens at its far end, so
    only the server's greeting tells that the container is up.
    """
    writer = None
    try:
        async with asyncio.timeout(timeout):
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            return (await reader.readexactly(4)) == b"SSH-"
    except (OSError, asyncio.IncompleteReadError, TimeoutError):
        return False
    finally:
        if writer is not None:
            writer.close()


async def probe(host: str, port: int, timeout: float = 8.0) -> bool:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        if await loop.run_in_executor(None, _probe_once, host, port):
            return True
        if loop.time() >= deadline:
            return False
        await asyncio.sleep(0.2)


def allocate_loopback_port(ssh: SSHConfig, reserved: set[int]) -> int:
    """Allocate a loopback port from the configured range, avoiding ``reserved``."""

    for port in range(ssh.internal_port_min, ssh.internal_port_max + 1):
        if port in reserved:
            continue
        sock = socket.socket()
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("127.0.0.1", port))
        except OSError:
            continue
        finally:
            sock.close()
        reserved.add(port)
        return port
    raise TunnelError("no free internal port in configured range")


# A refresh must not open the close/provision session while the old forward
# still has accepted direct-tcpip channels.  A login node may set MaxSessions=1,
# counting session and forwarding channels against the same budget, so the old
# forward is fenced and every accepted channel is closed and awaited first.
_FORWARD_DRAIN_TIMEOUT = 5.0
# A cancelled retirement gets a short grace to close channels before aborting
# them, so cancellation does not leave a MaxSessions slot occupied.
_CANCEL_DRAIN_TIMEOUT = 0.1
# The readiness probe opens one transient direct-tcpip channel.  It must be
# gone before the caller opens a session channel on the same connection.
_PROBE_DRAIN_TIMEOUT = 2.0
# The probe's local TCP accept and the SSH direct-tcpip channel open on the
# event loop.  Require a short channel-free window so a channel that is still
# being created is not missed by an immediate check.
_PROBE_QUIET_SECONDS = 0.05
# An accepted local connection normally opens its direct-tcpip channel within
# milliseconds.  Keep an origin pending only for this grace so a short-lived
# connection that closed before any drain was observed cannot stall a later
# shutdown until the full drain timeout.
_PENDING_ORIGIN_GRACE = 0.5


def _forwarded_tcp_channels(connection) -> list:
    """Live direct-tcpip channels on a connection, or an empty list.

    ``SSHConnection._channels`` is private.  It is the only way to find the
    channels the listener already accepted (``SSHListener.close`` leaves them
    open).  Guard every access so a different asyncssh version degrades to a
    no-op rather than crashing a refresh.
    """
    channels = getattr(connection, "_channels", None)
    if not isinstance(channels, dict):
        log.warning(
            "asyncssh connection has no channel table; cannot discover "
            "forwarded channels for draining"
        )
        return []
    tcp_cls = getattr(asyncssh, "SSHTCPChannel", None)
    if tcp_cls is None:
        log.warning(
            "asyncssh has no SSHTCPChannel class; cannot discover forwarded "
            "channels for draining"
        )
        return []
    try:
        live = list(channels.values())
    except Exception:  # noqa: BLE001 - private structure changed concurrently
        log.warning(
            "asyncssh channel table could not be iterated; cannot discover "
            "forwarded channels for draining",
            exc_info=True,
        )
        return []
    return [channel for channel in live if isinstance(channel, tcp_cls)]


_MISSING = object()


def _channel_extra_info(channel, name: str):
    """Read one extra-info key from a channel without trusting its shape."""
    getter = getattr(channel, "get_extra_info", None)
    if not callable(getter):
        return _MISSING
    try:
        return getter(name)
    except Exception:  # noqa: BLE001 - test doubles and asyncssh versions vary
        return _MISSING


class _Shared:
    """Something several environments use at once; the last one closes it."""

    def __init__(self, value, route: str | None) -> None:
        self.value = value
        self.route = route
        self.holders = 0
        self.closed = False


class _Lease:
    """One holder's handle on a shared object; behaves like the object itself."""

    def __init__(self, shared: _Shared) -> None:
        self._shared = shared
        self._held = True
        shared.holders += 1

    def __getattr__(self, name: str):
        return getattr(self._shared.value, name)

    @property
    def route(self) -> str | None:
        return self._shared.route

    def _release(self) -> bool:
        """Give up the lease; true when the caller now has to close the object."""
        if not self._held:
            return False
        self._held = False
        self._shared.holders -= 1
        if self._shared.holders or self._shared.closed:
            return False
        self._shared.closed = True
        return True


class LoginLease(_Lease):
    """An environment's share of an SSH login.

    It stands in for the connection: closing it gives up this share only, and
    the login itself closes together with its last share.
    """

    def is_closed(self) -> bool:
        return not self._held or self._shared.value.is_closed()

    def close(self) -> None:
        if self._release():
            self._shared.value.close()

    async def wait_closed(self) -> None:
        if self._shared.closed:
            await self._shared.value.wait_closed()


class JobRouteLease(_Lease):
    """An environment's share of a login's single mux helper channel."""

    def is_alive(self) -> bool:
        return self._held and self._shared.value.is_alive()

    async def stop(self, *, close_connection: bool = True) -> None:
        if self._release():
            await self._shared.value.stop(close_connection=close_connection)


def _supports_accept_handler(forward_local_port) -> bool:
    """Whether a connection's forwarder accepts an ``accept_handler``.

    ``asyncssh`` does; minimal stand-ins used by tests may not.  Checking the
    signature avoids treating an internal TypeError as "unsupported".
    """
    try:
        parameters = inspect.signature(forward_local_port).parameters.values()
    except (TypeError, ValueError):
        return False
    return any(
        parameter.name == "accept_handler"
        or parameter.kind is inspect.Parameter.VAR_KEYWORD
        for parameter in parameters
    )


@dataclass
class RouteTunnel:
    """A managed local port forwarding backed by a live asyncssh connection.

    ``connection`` is ``None`` for ``direct`` transport, where the endpoint is
    reached without any forwarding.  ``route`` is the alias name (or ``None``
    for direct) and ``local_port`` the loopback port the gateway hands to the
    container backend.  ``provisioned_endpoint`` carries the ``(host, port)``
    discovered by an on-route provisioning command, if any.
    """

    target: TargetConfig
    route: str | None
    local_port: int
    connection: asyncssh.SSHClientConnection | None = None
    provisioned_endpoint: tuple[str, int] | None = None
    forward_listener: "asyncssh.SSHListener | None" = None
    # Fence captured by the listener's accept_handler.  Once true no new
    # forwarded connection is accepted, while the outer connection stays up.
    _draining: bool = field(default=False, repr=False)
    # The destination this forward was installed for.  A shared outer route
    # carries several per-job forwards; draining one falls back to this
    # destination when channel-origin tracking is unavailable.
    channel_endpoint: tuple[str, int] | None = None
    # Local TCP peers accepted by this tunnel's listener.  asyncssh reports
    # them as the direct-tcpip channel's ``local_peername`` (the listener port
    # itself is not stored on the channel), which attributes each channel to
    # the listener that accepted it instead of only to the shared remote
    # endpoint.  Since client ports are ephemeral and reused, an observed
    # channel is bound by object identity so a sibling tunnel's later channel
    # with the same peer cannot be mistaken for this one.
    _owned_origins: dict = field(default_factory=dict, init=False, repr=False)
    _pending_origins: set = field(default_factory=set, init=False, repr=False)
    _pending_origin_times: dict = field(
        default_factory=dict, init=False, repr=False
    )
    _pending_origin_timers: dict = field(
        default_factory=dict, init=False, repr=False
    )
    _tracks_origins: bool = field(default=False, init=False, repr=False)

    def _accept_forward(self, orig_host, orig_port) -> bool:
        """Listener accept handler: deny every new connection while draining."""
        if self._draining:
            return False
        origin = (orig_host, orig_port)
        self._pending_origins.add(origin)
        self._pending_origin_times[origin] = time.monotonic()
        self._schedule_pending_origin(origin)
        return True

    def _schedule_pending_origin(self, origin, delay: float = 0.0) -> None:
        """Reconcile an accepted origin with its channel once it appears."""
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        previous = self._pending_origin_timers.pop(origin, None)
        if previous is not None:
            previous.cancel()
        self._pending_origin_timers[origin] = loop.call_later(
            delay, self._reconcile_pending_origin, origin
        )

    def _reconcile_pending_origin(self, origin) -> None:
        """Bind or expire a pending origin without waiting for a drain call."""
        self._pending_origin_timers.pop(origin, None)
        if origin not in self._pending_origins:
            return
        self._forwarded_channels()
        if origin not in self._pending_origins or origin in self._owned_origins:
            return
        accepted = self._pending_origin_times.get(origin)
        if accepted is None:
            self._pending_origins.discard(origin)
            return
        remaining = accepted + _PENDING_ORIGIN_GRACE - time.monotonic()
        if remaining <= 0:
            self._prune_pending_origins()
            return
        self._schedule_pending_origin(origin, min(0.01, remaining))

    def _prune_pending_origins(self, now: float | None = None) -> None:
        """Drop accepted origins whose channel never appeared in time."""
        if now is None:
            now = time.monotonic()
        stale = [
            origin
            for origin, accepted in self._pending_origin_times.items()
            if now - accepted >= _PENDING_ORIGIN_GRACE
        ]
        for origin in stale:
            self._pending_origins.discard(origin)
            self._pending_origin_times.pop(origin, None)
        for origin in list(self._pending_origins):
            if origin not in self._pending_origin_times:
                self._pending_origins.discard(origin)

    @property
    def is_direct(self) -> bool:
        return self.target.transport.kind == "direct"

    def is_alive(self) -> bool:
        """True while the backing connection exists and has not closed."""
        conn = self.connection
        return conn is not None and not conn.is_closed()

    def _owned_forwarded_channels(self, channels: list) -> list | None:
        """Channels whose local TCP origin was accepted by this listener.

        Returns ``None`` when the channel table exposes no origin information
        (test stand-ins or a stripped asyncssh build), so the caller can use
        the destination fallback instead of reporting no channels.
        """
        self._prune_pending_origins()
        local_peers = [
            _channel_extra_info(channel, "local_peername")
            for channel in channels
        ]
        has_peer_info = any(
            peer is not _MISSING and peer is not None for peer in local_peers
        )
        if not has_peer_info:
            # Without local peer information origins can never be matched;
            # drop them so the destination fallback handles the channels and
            # a pending origin cannot keep drain busy until its deadline.
            self._pending_origins.clear()
            self._pending_origin_times.clear()
            self._owned_origins.clear()
            return None
        present_ids = {id(channel) for channel in channels}
        owned: list = []
        now = time.monotonic()
        for channel, peer in zip(channels, local_peers):
            if peer is _MISSING or peer is None:
                continue
            try:
                hash(peer)
            except TypeError:
                continue
            channel_id = id(channel)
            bound_id = self._owned_origins.get(peer)
            if bound_id is not None:
                if bound_id == channel_id:
                    owned.append(channel)
                continue
            accepted = self._pending_origin_times.get(peer)
            if (
                peer in self._pending_origins
                and accepted is not None
                and now - accepted < _PENDING_ORIGIN_GRACE
            ):
                self._pending_origins.discard(peer)
                self._pending_origin_times.pop(peer, None)
                self._owned_origins[peer] = channel_id
                owned.append(channel)
        # Keep bindings for channels still present; once the bound channel is
        # gone its origin is free for a sibling tunnel to reuse.
        self._owned_origins = {
            peer: channel_id
            for peer, channel_id in self._owned_origins.items()
            if channel_id in present_ids
        }
        return owned

    def _forwarded_channels(self) -> list:
        """The forwarded channels of this tunnel, not those of other holders."""
        self._prune_pending_origins()
        channels = _forwarded_tcp_channels(self.connection)
        if not channels:
            return []
        if self._tracks_origins or self._pending_origins or self._owned_origins:
            owned = self._owned_forwarded_channels(channels)
            if owned is not None:
                return owned
        if self.channel_endpoint is not None:
            endpoint = self.channel_endpoint
        elif isinstance(self.connection, LoginLease):
            endpoint = self.provisioned_endpoint
            if endpoint is None:
                # A shared login without a provisioned endpoint cannot be
                # filtered by destination.  Drain every accepted channel
                # rather than leaving MaxSessions slots occupied; real
                # asyncssh forwards are attributed by origin tracking above.
                return channels
        else:
            return channels
        remote_peers = [
            _channel_extra_info(channel, "remote_peername")
            for channel in channels
        ]
        if all(
            peer is _MISSING or peer is None for peer in remote_peers
        ):
            return channels
        return [
            channel
            for channel, peer in zip(channels, remote_peers)
            if peer == endpoint
        ]

    async def fence_forward(self) -> None:
        """Stop accepting forwarded connections immediately.

        Accepted connections are deliberately left open: :meth:`drain` closes
        and awaits them separately.  The listener itself is only awaited after
        those connections are gone, because ``asyncio.Server.wait_closed()``
        waits for accepted connections on some Python versions.  Idempotent.
        """
        self._draining = True
        listener = self.forward_listener
        if listener is None:
            return
        with contextlib.suppress(Exception):
            listener.close()

    async def _wait_forward_listener(self, timeout: float | None = None) -> None:
        listener = self.forward_listener
        if listener is None:
            return
        limit = (
            _FORWARD_DRAIN_TIMEOUT
            if timeout is None
            else max(0.0, timeout)
        )
        try:
            if limit <= 0:
                return
            with contextlib.suppress(Exception):
                await asyncio.wait_for(listener.wait_closed(), limit)
        finally:
            self.forward_listener = None

    @staticmethod
    def _listener_closed(listener: object | None) -> bool:
        """Whether a listener was already closed and may be awaited safely."""
        if listener is None:
            return False
        closed = getattr(listener, "closed", None)
        if isinstance(closed, bool):
            return closed
        is_serving = getattr(listener, "is_serving", None)
        if callable(is_serving):
            with contextlib.suppress(Exception):
                return not is_serving()
        return False

    async def drain_forwarded_channels(
        self, timeout: float = _FORWARD_DRAIN_TIMEOUT, *, close: bool = True
    ) -> None:
        """Close/abort accepted direct-tcpip channels and await each close.

        Loops until no forwarded channel remains, bounded by ``timeout`` for
        both the channels and the listener close.  The outer connection is
        retained.  With ``close=False`` the channels are only awaited (used
        after the readiness probe); at the deadline they are aborted so a
        stuck probe cannot consume the last channel slot.
        """
        connection = self.connection
        if connection is None:
            return
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.0, timeout)
        drained = False
        while True:
            channels = self._forwarded_channels()
            pending = bool(self._pending_origins)
            if not channels:
                if pending:
                    # A connection was accepted but its direct-tcpip channel is
                    # still opening; wait until it appears and is drained.
                    drained = True
                    remaining = max(0.0, deadline - loop.time())
                    if remaining <= 0:
                        await self._wait_forward_listener(0.0)
                        return
                    await asyncio.sleep(min(0.01, remaining))
                    continue
                if drained:
                    remaining = max(0.0, deadline - loop.time())
                    await self._wait_forward_listener(
                        remaining if remaining > 0 else _CANCEL_DRAIN_TIMEOUT
                    )
                elif self._listener_closed(self.forward_listener):
                    # A fenced listener with no accepted channel is still
                    # awaited so its local port is fully released.
                    remaining = max(0.0, deadline - loop.time())
                    if remaining > 0:
                        await self._wait_forward_listener(remaining)
                return
            drained = True
            if close:
                for channel in channels:
                    with contextlib.suppress(Exception):
                        channel.close()
            remaining = max(0.0, deadline - loop.time())
            if remaining <= 0:
                # A forced close is the last resort when a peer never
                # acknowledges; returning with the channel still open would
                # keep a MaxSessions slot occupied.
                for channel in channels:
                    with contextlib.suppress(Exception):
                        channel.abort()
                await self._wait_forward_listener(_CANCEL_DRAIN_TIMEOUT)
                return
            with contextlib.suppress(Exception):
                await asyncio.wait_for(
                    asyncio.gather(
                        *(channel.wait_closed() for channel in channels),
                        return_exceptions=True,
                    ),
                    remaining,
                )
            # Closing is asynchronous; yield so remove_channel() can run.
            await asyncio.sleep(0)

    async def wait_forward_idle(
        self, timeout: float = _PROBE_DRAIN_TIMEOUT
    ) -> None:
        """Wait for transient forwarded channels (the readiness probe) to go.

        The outer connection and listener stay live.  A short channel-free
        window covers the race between the probe's local TCP accept and the
        asynchronous direct-tcpip channel creation; otherwise a MaxSessions=1
        login could still see the probe channel when the next session opens.
        """
        connection = self.connection
        if connection is None:
            return
        loop = asyncio.get_running_loop()
        deadline = loop.time() + max(0.0, timeout)
        quiet_since: float | None = None
        while True:
            channels = self._forwarded_channels()
            pending = bool(self._pending_origins)
            now = loop.time()
            if channels:
                quiet_since = None
                remaining = max(0.0, deadline - now)
                if remaining <= 0:
                    for channel in channels:
                        with contextlib.suppress(Exception):
                            channel.abort()
                    return
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(
                        asyncio.gather(
                            *(channel.wait_closed() for channel in channels),
                            return_exceptions=True,
                        ),
                        remaining,
                    )
                await asyncio.sleep(0)
                continue
            if pending:
                quiet_since = None
                remaining = max(0.0, deadline - now)
                if remaining <= 0:
                    return
                await asyncio.sleep(min(0.01, remaining))
                continue
            if quiet_since is None:
                quiet_since = now
            if now - quiet_since >= _PROBE_QUIET_SECONDS:
                return
            if now >= deadline:
                return
            await asyncio.sleep(min(0.01, max(0.0, deadline - now)))

    async def stop(self) -> None:
        """Fence, drain and fully close the outer connection."""
        await self.fence_forward()
        await self.drain_forwarded_channels()
        await _close_connection(self.connection)
        self.connection = None


# Backwards-compatible alias for callers (e.g. the gateway) that still import
# the old name.  The process-based implementation is gone.
Tunnel = RouteTunnel


def mux_helper_argv(
    target: TargetConfig,
    deploy_dir: str,
    *,
    python: str = "python3",
) -> tuple[str, ...]:
    """Return the argv that launches the shipped helper from a bundle dir.

    The helper is a stdlib-only Python script deployed with the bundle; the
    gateway never installs packages on the login node.  ``deploy_dir`` must be
    the resolved remote directory: the argv is quoted, so a ``$HOME`` or ``~``
    in it would reach the helper's Python literally.  The helper takes no
    registry: every ``OPEN`` names the relay endpoint to dial.
    """
    return (
        python,
        posixpath.join(deploy_dir, "computemcp-mux.py"),
    )


def slurm_ops_helper_argv(
    target: TargetConfig,
    deploy_dir: str,
    *,
    python: str = "python3",
) -> tuple[str, ...]:
    """Return the fixed argv for the typed Slurm operations helper.

    Mirrors :func:`mux_helper_argv`; the helper runs from the already deployed
    bundle directory and receives typed JSON on stdin (never request data in
    argv).
    """
    return bundle_module.slurm_ops_helper_argv(deploy_dir, python=python)


def _target_has_symbolic_host_home(target: TargetConfig) -> bool:
    container = getattr(target, "container", None)
    value = (
        getattr(container, "host_home", None)
        if container is not None
        else None
    )
    return isinstance(value, str) and (
        value == "$HOME"
        or value.startswith("$HOME/")
        or value == "~"
        or value.startswith("~/")
    )


async def _resolve_route_account_home(
    connection: asyncssh.SSHClientConnection | None,
    target: TargetConfig,
) -> str | None:
    """Resolve the remote route account home only when a target needs it."""
    if connection is None or not _target_has_symbolic_host_home(target):
        return None
    try:
        resolved = await bundle_module.resolve_remote_dir(connection, "$HOME")
    except Exception:  # noqa: BLE001 - callers fail closed when unresolved
        return None
    if isinstance(resolved, str) and resolved.startswith("/"):
        return resolved
    return None


@dataclass
class JobRouteTunnel:
    """A route connection plus the per-job transport that rides on it.

    With ``mux`` set, per-job relay endpoints are reached through streams on
    the single persistent helper channel.  With ``mux=None`` (direct job
    transport), the same authenticated route connection carries one
    direct-tcpip forward per active job/generation instead; no helper process
    is started.  ``connection`` is the shared outer route.  ``generation``
    fences a replaced endpoint: a tunnel whose generation is not the live one
    must not be used for new work.
    """

    target: TargetConfig
    route: str | None
    connection: asyncssh.SSHClientConnection
    mux: RouteMuxTransport | None
    generation: int = 0
    provisioned_endpoint: tuple[str, int] | None = None
    deploy_dir: str | None = None
    deployed_manifest: object | None = None
    account_home: str | None = None
    _forwards: dict[tuple[str, int], RouteTunnel] = field(
        default_factory=dict, init=False, repr=False
    )
    # Highest generation ever requested per job; a late older request is stale
    # and must not retire the newer forward.
    _forward_generations: dict[str, int] = field(
        default_factory=dict, init=False, repr=False
    )
    _forward_lock: asyncio.Lock = field(
        default_factory=asyncio.Lock, init=False, repr=False
    )
    _allocate_port: Callable[[], int] | None = field(
        default=None, repr=False
    )
    _release_port: Callable[[int], None] | None = field(
        default=None, repr=False
    )
    _port_owners: dict[int, RouteTunnel] = field(
        default_factory=dict, init=False, repr=False
    )

    @property
    def is_direct(self) -> bool:
        return self.mux is None

    def is_alive(self) -> bool:
        if self.mux is not None:
            return self.mux.is_alive()
        conn = self.connection
        if conn is None:
            return False
        checker = getattr(conn, "is_closed", None)
        return not (callable(checker) and checker())

    def is_current(self, generation: int) -> bool:
        return self.generation == generation and self.is_alive()

    def _release_forward_port(self, forward: RouteTunnel) -> None:
        """Release a port only while this forward still owns the reservation."""
        port = forward.local_port
        if port in self._port_owners and self._port_owners[port] is not forward:
            return
        self._port_owners.pop(port, None)
        releaser = self._release_port
        if releaser is not None:
            with contextlib.suppress(Exception):
                releaser(port)

    async def _retire_forward(
        self, key: tuple[str, int], forward: RouteTunnel
    ) -> None:
        """Fence, drain and retire one job forward without touching others.

        The port reservation is released only after retirement completes, and
        only when this forward still owns it.  A cancelled drain is finished
        with a short forced cleanup before the cancellation is re-raised; if
        that cleanup cannot complete, the forward stays tracked with its port
        reserved so a later retry cannot steal a reused port.
        """
        await forward.fence_forward()
        cancelled: asyncio.CancelledError | None = None
        try:
            await forward.drain_forwarded_channels()
        except asyncio.CancelledError as exc:
            cancelled = exc
            try:
                await forward.drain_forwarded_channels(
                    timeout=_CANCEL_DRAIN_TIMEOUT
                )
            except BaseException:
                raise exc
        self._release_forward_port(forward)
        if self._forwards.get(key) is forward:
            self._forwards.pop(key, None)
        if cancelled is not None:
            raise cancelled

    async def forward_job(
        self,
        job_id: str,
        host: str,
        port: int,
        *,
        generation: int = 0,
    ) -> tuple[str, int]:
        """Ensure a local direct-tcpip forward for one job generation.

        The returned loopback endpoint is stable for the same job/generation
        and destination.  A newer generation or changed endpoint retires the
        old forward first, closing only this job's direct-tcpip channels.  A
        request older than the highest generation seen for this job is refused
        before it can retire the newer forward.
        """
        if self.mux is not None:
            raise TunnelError(
                f"target {self.target.name!r}: mux transport has no direct "
                "job forwarding"
            )
        job_id = str(job_id)
        generation = int(generation)
        key = (job_id, generation)
        dest = (host, int(port))
        async with self._forward_lock:
            highest = self._forward_generations.get(job_id)
            if highest is not None and generation < highest:
                raise TunnelError(
                    f"route {self.route!r}: job {job_id!r}: generation "
                    f"{generation} is stale (current {highest}); refusing to "
                    "retire a newer forward"
                )
            if highest is None or generation > highest:
                self._forward_generations[job_id] = generation
            existing = self._forwards.get(key)
            if (
                existing is not None
                and existing.channel_endpoint == dest
                and not existing._draining
                and existing.is_alive()
            ):
                return "127.0.0.1", existing.local_port
            stale = [
                (old_key, old)
                for old_key, old in list(self._forwards.items())
                if old_key[0] == job_id
                and (old_key[1] < generation or old_key == key)
            ]
            try:
                for old_key, old in stale:
                    await self._retire_forward(old_key, old)
            except BaseException:
                # A cancelled or failed retirement must still clean up the
                # remaining stale forwards. Failed retirements stay tracked so
                # their port reservation cannot be stolen by a reused port.
                for rem_key, rem in list(self._forwards.items()):
                    if rem_key[0] == job_id and (
                        rem_key[1] < generation or rem_key == key
                    ):
                        try:
                            await self._retire_forward(rem_key, rem)
                        except BaseException:
                            pass
                raise
            if not self.is_alive():
                raise TunnelError(
                    f"target {self.target.name!r}: route connection is not alive"
                )
            allocator = self._allocate_port
            if allocator is None:
                raise TunnelError(
                    f"target {self.target.name!r}: direct job forwarding has no "
                    "loopback port allocator"
                )
            local_port = allocator()
            forward = RouteTunnel(
                target=self.target,
                route=self.route,
                local_port=local_port,
                connection=self.connection,
                provisioned_endpoint=dest,
                channel_endpoint=dest,
            )
            self._port_owners[local_port] = forward
            installed = False
            try:
                kwargs = {}
                if _supports_accept_handler(self.connection.forward_local_port):
                    kwargs["accept_handler"] = forward._accept_forward
                    forward._tracks_origins = True
                listener = await self.connection.forward_local_port(
                    "127.0.0.1",
                    local_port,
                    host,
                    int(port),
                    **kwargs,
                )
                installed = True
            except BaseException as exc:
                if isinstance(exc, (OSError, asyncssh.Error)):
                    raise ForwardError(
                        f"route {self.route!r} could not forward job {job_id!r} "
                        f"to {host}:{port}: {exc}"
                    ) from exc
                raise
            finally:
                if not installed:
                    self._release_forward_port(forward)
            # The job's container SSH dial is the readiness check for this
            # forward.  A separate probe would open a transient direct-tcpip
            # channel and, on a login node with a low channel cap, could race
            # the persistent job channel; direct job transport is selected for
            # sites that allow several channels per route anyway.
            forward.forward_listener = listener
            self._forwards[key] = forward
            return "127.0.0.1", local_port

    async def close_job_forward(
        self, job_id: str, *, generation: int | None = None
    ) -> None:
        """Fence, drain and release this job's forward(s), sparing other jobs."""
        job_id = str(job_id)
        async with self._forward_lock:
            if generation is not None:
                generation = int(generation)
                highest = self._forward_generations.get(job_id)
                if highest is None or generation > highest:
                    self._forward_generations[job_id] = generation
            stale = [
                (key, forward)
                for key, forward in list(self._forwards.items())
                if key[0] == job_id
                and (generation is None or key[1] == generation)
            ]
            for key, forward in stale:
                await self._retire_forward(key, forward)

    async def close_transport(self) -> None:
        """Close the job transport but keep the authenticated route open."""
        if self.mux is not None:
            await self.mux.close()
            return
        async with self._forward_lock:
            forwards = list(self._forwards.items())
            for key, forward in forwards:
                await self._retire_forward(key, forward)

    async def stop(self, *, close_connection: bool = True) -> None:
        """Close the job transport; optionally close the shared outer route."""
        await self.close_transport()
        if close_connection:
            await _close_connection(self.connection)


class TunnelManager:
    """Owns one :class:`RouteTunnel` per target and handles failover."""

    def __init__(
        self,
        ssh: SSHConfig,
        *,
        helper_env_provider=None,
    ) -> None:
        self.ssh = ssh
        self._helper_env_provider = helper_env_provider
        self._reserved: set[int] = set()
        # SSH logins and mux helpers used by several environments, by login name.
        self._logins: dict[str, _Shared] = {}
        self._job_routes: dict[str, _Shared] = {}
        self._login_locks: dict[str, asyncio.Lock] = {}
        self._job_route_locks: dict[str, asyncio.Lock] = {}
        self._deploy_locks: dict[str, asyncio.Lock] = {}
        # Extra leases that keep logins open during shutdown, None otherwise.
        self._kept: list[LoginLease] | None = None

    def _live_login(self, target: TargetConfig) -> _Shared | None:
        shared = self._logins.get(target.login) if target.login else None
        if shared is None or shared.closed or shared.value.is_closed():
            return None
        return shared

    def has_login(self, target: TargetConfig) -> bool:
        """Whether a sibling environment already holds an open login."""
        return self._live_login(target) is not None

    def keep_logins(self) -> None:
        """Keep every shared login open until :meth:`release_logins`.

        Stopping all environments one after the other would otherwise close the
        login in between and open a new one for the next container.
        """
        if self._kept is None:
            self._kept = [
                LoginLease(shared)
                for shared in self._logins.values()
                if not shared.closed
            ]

    async def release_logins(self) -> None:
        kept, self._kept = self._kept or [], None
        for lease in kept:
            await _close_connection(lease)

    def _deploy_lock(self, target: TargetConfig):
        """Environments share one deploy directory, so they upload in turn."""
        if not target.login:
            return contextlib.nullcontext()
        return self._deploy_locks.setdefault(target.login, asyncio.Lock())

    async def _lease_login(self, target: TargetConfig, route: str, dial) -> LoginLease:
        """Share the open login of ``target``, or open it with ``dial``."""
        lock = self._login_locks.setdefault(target.login, asyncio.Lock())
        async with lock:
            shared = self._live_login(target)
            if shared is None:
                shared = _Shared(await dial(), route)
                self._logins[target.login] = shared
                if self._kept is not None:
                    self._kept.append(LoginLease(shared))
            return LoginLease(shared)

    async def lease_job_route(self, target: TargetConfig, opener) -> JobRouteLease:
        """Share the mux helper of ``target``'s login, or open it with ``opener``."""
        lock = self._job_route_locks.setdefault(target.login, asyncio.Lock())
        async with lock:
            shared = self._job_routes.get(target.login)
            if shared is None or shared.closed or not shared.value.is_alive():
                tunnel = await opener()
                if shared is not None and not shared.closed:
                    # The helper died while others still held it.  They reconnect
                    # on their own; nobody else closes the dead one.
                    shared.closed = True
                    await shared.value.stop()
                shared = _Shared(tunnel, tunnel.route)
                self._job_routes[target.login] = shared
            return JobRouteLease(shared)

    async def open_route_connection(
        self,
        target: TargetConfig,
        route: str,
        connection_timeout: float | None = None,
        *,
        factor: str | None = None,
        prompter: FactorPrompter | None = None,
    ) -> asyncssh.SSHClientConnection:
        """Open a route connection without provisioning or local forwarding.

        This is the dial half of :meth:`open_for_route`: it resolves the route,
        applies a configured ``proxy_jump`` and dials the hop chain, but never
        runs the provision command and never calls ``forward_local_port``.  It
        exists for advisory work that only needs a shell on the login/route
        node, such as running the close command during gateway shutdown when no
        live tunnel remains.

        ``connection_timeout`` overrides ``ssh.connect_timeout`` for the dial;
        callers that must not stall shutdown pass a small value.  Direct
        transport is rejected: there is no login node to dial separately.

        ``factor``/``prompter`` are accepted so the persistent single-channel
        route can be opened with the same 2FA handling as a forwarding tunnel.
        """
        if target.transport.kind == "direct":
            raise TunnelError(
                f"target {target.name!r}: no route connection for direct transport"
            )
        if target.login:
            return await self._lease_login(
                target,
                route,
                lambda: self._dial_route(
                    target, route, connection_timeout, factor, prompter
                ),
            )
        return await self._dial_route(
            target, route, connection_timeout, factor, prompter
        )

    async def _dial_route(
        self,
        target: TargetConfig,
        route: str,
        connection_timeout: float | None,
        factor: str | None,
        prompter: FactorPrompter | None,
    ) -> asyncssh.SSHClientConnection:
        """Dial the hop chain of ``route`` and return the final connection."""
        if target.login and target.interactive_auth and not (factor or prompter):
            # The caller counted on a sibling's login, which closed meanwhile.
            raise TunnelError(
                f"target {target.name!r}: the shared login closed; a new login "
                "requires a second factor"
            )
        route_info = await _resolve_route(route, self.ssh)
        proxy_jump = target.transport.proxy_jump
        if proxy_jump:
            route_info = await _apply_configured_proxy_jump(
                route, route_info, proxy_jump, self.ssh
            )

        pin = target.route_host_key_sha256 or None
        if prompter is None and factor is not None:
            prompter = make_factor_prompter(factor)

        opened: list[asyncssh.SSHClientConnection] = []
        conn: asyncssh.SSHClientConnection | None = None
        try:
            for hop in _iter_hops(route_info):
                is_final = hop is route_info
                tunnel_conn = await _dial_hop(
                    hop,
                    tunnel=conn,
                    client_keys=_route_client_keys(
                        target, hop if target.agent_path is not None else route_info,
                    ),
                    agent_path=target.agent_path,
                    agent_only=target.agent_only,
                    client_key_sha256=target.client_key_sha256,
                    prompter=prompter if is_final else None,
                    pin=pin if is_final else None,
                    ssh=self.ssh,
                    name=route,
                    fallback_user=target.user,
                    passphrase=factor if is_final else None,
                    connect_timeout=connection_timeout,
                )
                opened.append(tunnel_conn)
                conn = tunnel_conn
        except (
            SSHError,
            TunnelError,
            asyncssh.KeyImportError,
            asyncssh.KeyEncryptionError,
        ) as exc:
            for opened_conn in reversed(opened):
                await _close_connection(opened_conn)
            raise TunnelError(f"route {route!r} connection failed: {exc}") from exc
        except BaseException:
            for opened_conn in reversed(opened):
                await _close_connection(opened_conn)
            raise

        assert conn is not None  # _iter_hops always yields at least the route
        return conn

    async def open_job_route(
        self,
        target: TargetConfig,
        route: str,
        *,
        helper_argv=None,
        generation: int = 0,
        connection: asyncssh.SSHClientConnection | None = None,
        provision: bool = True,
        provision_env: dict[str, str] | None = None,
        factor: str | None = None,
        prompter: FactorPrompter | None = None,
        connection_timeout: float | None = None,
        limits: MuxLimits | None = None,
    ) -> JobRouteTunnel:
        """Establish the job transport for one route.

        The sequence is: dial (or reuse) the authenticated route, run the
        bootstrap provision command if configured, wait for its sessions to
        close, then either (default ``job_transport = "direct"``) deploy the
        bundle without a helper and install one direct-tcpip forward per active
        job later or (``job_transport = "mux"``) start the persistent helper as
        exactly one binary session channel.  Both modes
        share the same authenticated route connection.  A caller-supplied
        ``connection`` is reused as-is and is never closed by this method on
        failure.  The returned tunnel's ``generation`` fences a stale endpoint.

        ``helper_argv=None`` in mux mode runs the helper of the target's
        bundle: the bundle is deployed (or its marker confirmed) over this
        connection first, so the helper always matches this gateway's
        protocol, and its directory is resolved on the remote account before
        it is quoted into the command.  Direct job transport deploys a
        configured bundle too, because stage commands still run from it.
        """
        if target.transport.kind == "direct":
            raise TunnelError(
                f"target {target.name!r}: job route transport requires tunnel transport"
            )
        direct_jobs = target.job_transport == "direct"
        owns_connection = connection is None
        mux_transport: RouteMuxTransport | None = None
        account_home: str | None = None
        try:
            if connection is None:
                if prompter is None and factor is not None:
                    prompter = make_factor_prompter(factor)
                connection = await self.open_route_connection(
                    target,
                    route,
                    connection_timeout,
                    factor=factor,
                    prompter=prompter,
                )
                if prompter is not None:
                    prompter.clear()
            provisioned: tuple[str, int] | None = None
            deploy_dir: str | None = None
            deployed_manifest: object | None = None
            # Resolve the physical remote account home before any persistent
            # MaxSessions=1 mux channel occupies the route.  The resolved value
            # is reused by bundle deploy so a symbolic host_home does not need
            # a second HOME probe, and it stays fail-closed (None) when the
            # probe cannot resolve.
            account_home = await _resolve_route_account_home(
                connection, target
            )
            if provision and (target.provision_command or target.bundle):
                provision_kwargs: dict[str, str] = {}
                if account_home is not None:
                    provision_kwargs["resolved_home"] = account_home
                _, _, provisioned = await self._provision_on_connection(
                    target,
                    route,
                    connection,
                    target.transport,
                    provision_env,
                    **provision_kwargs,
                )
            if direct_jobs:
                if target.bundle is not None:
                    deploy_dir = await self._deploy_bundle(
                        target,
                        route,
                        connection,
                        resolved_home=account_home,
                    )
            else:
                if helper_argv is None:
                    deploy_dir = await self._deploy_bundle(
                        target,
                        route,
                        connection,
                        resolved_home=account_home,
                    )
                    helper_argv = mux_helper_argv(target, deploy_dir)
                if deploy_dir:
                    # Read the actually deployed manifest before a
                    # MaxSessions=1 mux channel occupies the route, so
                    # capability/parser gates reflect the remote bundle rather
                    # than the local package.
                    with contextlib.suppress(Exception):
                        deployed_manifest = (
                            await bundle_module.read_deployed_manifest(
                                connection, deploy_dir
                            )
                        )
                mux_env = None
                if self._helper_env_provider is not None:
                    try:
                        mux_env = self._helper_env_provider()
                    except Exception as exc:  # noqa: BLE001 - fail closed
                        raise TunnelError(
                            "route mux helper environment is invalid: "
                            f"{exc}"
                        ) from exc
                mux_transport = RouteMuxTransport(
                    connection,
                    helper_argv,
                    limits=limits,
                    env=mux_env,
                )
                await mux_transport.start()
            if direct_jobs and deploy_dir:
                with contextlib.suppress(Exception):
                    deployed_manifest = (
                        await bundle_module.read_deployed_manifest(
                            connection, deploy_dir
                        )
                    )
        except BaseException:
            try:
                if mux_transport is not None:
                    with contextlib.suppress(Exception):
                        await mux_transport.close()
            finally:
                if owns_connection and connection is not None:
                    with contextlib.suppress(Exception):
                        await _close_connection(connection)
            raise
        if direct_jobs:
            log.info(
                "target %s: direct per-job transport on route %s",
                target.name,
                route,
            )
            return JobRouteTunnel(
                target=target,
                route=route,
                connection=connection,
                mux=None,
                generation=int(generation),
                provisioned_endpoint=provisioned,
                deploy_dir=deploy_dir,
                deployed_manifest=deployed_manifest,
                account_home=account_home,
                _allocate_port=lambda: allocate_loopback_port(
                    self.ssh, self._reserved
                ),
                _release_port=self._reserved.discard,
            )
        log.info(
            "target %s: single-channel mux helper started on route %s",
            target.name,
            route,
        )
        return JobRouteTunnel(
            target=target,
            route=route,
            connection=connection,
            mux=mux_transport,
            generation=int(generation),
            provisioned_endpoint=provisioned,
            deploy_dir=deploy_dir,
            deployed_manifest=deployed_manifest,
            account_home=account_home,
        )

    async def _deploy_bundle(
        self,
        target: TargetConfig,
        route: str,
        connection: asyncssh.SSHClientConnection,
        *,
        resolved_home: str | None = None,
    ) -> str:
        """Deploy the target's bundle on ``connection`` and return its dir."""
        if target.bundle is None:
            raise TunnelError(
                f"target {target.name!r}: the mux helper needs a bundle"
            )
        try:
            kwargs: dict[str, str] = {}
            if resolved_home is not None:
                kwargs["remote_home"] = resolved_home
            async with self._deploy_lock(target):
                return await bundle_module.ensure_deployed(
                    connection, target, **kwargs
                )
        except (bundle_module.BundleError, asyncssh.Error, OSError) as exc:
            raise TunnelError(
                f"target {target.name!r} bundle deploy on route "
                f"{route!r} failed: {exc}"
            ) from exc

    async def _bundle_helper_argv(
        self,
        target: TargetConfig,
        route: str,
        connection: asyncssh.SSHClientConnection,
    ) -> tuple[str, ...]:
        """Deploy the target's bundle on ``connection``; argv of its helper."""
        deploy_dir = await self._deploy_bundle(target, route, connection)
        return mux_helper_argv(target, deploy_dir)

    async def open_for_route(
        self,
        target: TargetConfig,
        route: str,
        local_port: int,
        transport: TransportConfig | None = None,
        *,
        factor: str | None = None,
        prompter: FactorPrompter | None = None,
        provision: bool = True,
        provision_env: dict[str, str] | None = None,
        force_route: bool = False,
    ) -> RouteTunnel:
        """Open a route connection and forward ``local_port`` to the endpoint.

        ``transport`` defaults to the target's static transport; the gateway
        passes an override carrying an endpoint discovered by provisioning.
        When ``provision`` is true and the target has a ``provision_command``,
        that command runs on the freshly opened route connection and its
        ``host:port`` output replaces the endpoint; the parsed value is exposed
        as :attr:`RouteTunnel.provisioned_endpoint`.

        ``provision_env`` is the resolved allocation/container environment
        contract (see gateway).  When set, shell-quoted ``export NAME='value';``
        statements are prepended to the provision command string, before the
        trusted argv.  The argv itself is unchanged; SSH ``AcceptEnv`` is never
        relied on.  ``force_route`` bypasses a live shared login and dials
        ``route`` on a fresh connection; :meth:`connect` uses it when failing
        over to a configured alias different from the live login's route.
        """
        transport = transport or target.transport

        if transport.kind == "direct":
            if not await probe(transport.remote_host, transport.remote_port):
                raise TunnelError(
                    f"Cannot reach target {target.name!r} at "
                    f"{transport.remote_host}:{transport.remote_port}. "
                    "Check network connectivity and the configured address/port, then retry."
                )
            return RouteTunnel(
                target=target, route=None, local_port=transport.remote_port
            )

        if target.login and not force_route:
            return await self._open_on_login(
                target, route, local_port, transport, factor, prompter,
                provision, provision_env,
            )

        if target.login and target.interactive_auth and not (factor or prompter):
            raise TunnelError(
                f"target {target.name!r}: the shared login is on another route; "
                "a new login requires a second factor"
            )

        route_info = await _resolve_route(route, self.ssh)
        proxy_jump = transport.proxy_jump or target.transport.proxy_jump
        if proxy_jump:
            route_info = await _apply_configured_proxy_jump(
                route, route_info, proxy_jump, self.ssh
            )

        if prompter is None and factor is not None:
            prompter = make_factor_prompter(factor)
        pin = target.route_host_key_sha256 or None

        opened: list[asyncssh.SSHClientConnection] = []
        conn: asyncssh.SSHClientConnection | None = None
        try:
            for hop in _iter_hops(route_info):
                is_final = hop is route_info
                # The per-request factor is the credential for the route
                # (final) login, never for a ProxyJump hop.  A one-time code
                # consumed by an intermediate host would leave the real 2FA
                # prompt unanswered.
                tunnel_conn = await _dial_hop(
                    hop,
                    tunnel=conn,
                    client_keys=_route_client_keys(
                        target, hop if target.agent_path is not None else route_info,
                    ),
                    agent_path=target.agent_path,
                    agent_only=target.agent_only,
                    client_key_sha256=target.client_key_sha256,
                    prompter=prompter if is_final else None,
                    pin=pin if is_final else None,
                    ssh=self.ssh,
                    name=route,
                    fallback_user=target.user,
                    passphrase=factor if is_final else None,
                )
                opened.append(tunnel_conn)
                conn = tunnel_conn
        except (
            SSHError,
            TunnelError,
            asyncssh.KeyImportError,
            asyncssh.KeyEncryptionError,
        ) as exc:
            for opened_conn in reversed(opened):
                await _close_connection(opened_conn)
            raise TunnelError(f"route {route!r} connection failed: {exc}") from exc
        except BaseException:
            for opened_conn in reversed(opened):
                await _close_connection(opened_conn)
            raise

        assert conn is not None  # _iter_hops always yields at least the route

        try:
            if provision:
                dest_host, dest_port, provisioned = (
                    await self._provision_on_connection(
                        target, route, conn, transport, provision_env
                    )
                )
            else:
                dest_host = transport.remote_host
                dest_port = transport.remote_port
                provisioned = None
            return await self._establish_forward(
                target,
                route,
                local_port,
                conn,
                dest_host,
                dest_port,
                provisioned,
            )
        except BaseException:
            # This method owns the freshly dialed connection: an error or
            # cancellation before the caller receives a RouteTunnel closes
            # every opened hop.
            for opened_conn in reversed(opened):
                await _close_connection(opened_conn)
            raise

    async def _open_on_login(
        self,
        target: TargetConfig,
        route: str,
        local_port: int,
        transport: TransportConfig,
        factor: str | None,
        prompter: FactorPrompter | None,
        provision: bool,
        provision_env: dict[str, str] | None,
    ) -> RouteTunnel:
        """:meth:`open_for_route` over the login shared by the environments."""
        login = await self.open_route_connection(
            target, route, factor=factor, prompter=prompter
        )
        try:
            if provision:
                endpoint = await self._provision_on_connection(
                    target, login.route, login, transport, provision_env
                )
            else:
                endpoint = (transport.remote_host, transport.remote_port, None)
            return await self._establish_forward(
                target, login.route, local_port, login, *endpoint
            )
        except BaseException:
            # A failed or cancelled environment must not keep the login open.
            login.close()
            raise

    async def reprovision_on_route(
        self,
        target: TargetConfig,
        route: str,
        local_port: int,
        transport: TransportConfig | None,
        connection: asyncssh.SSHClientConnection | None,
        provision_env: dict[str, str] | None = None,
    ) -> RouteTunnel:
        """Re-provision and forward on an already-authenticated route.

        The retained ``connection`` is reused exactly as-is: no dial, no
        factor, no ProxyJump and no close.  The caller owns the connection and
        must close it on failure.  Runs sequentially: deploy/provision, install
        the fenced forward, probe, then wait out the probe's transient
        direct-tcpip channel so a MaxSessions=1 login is not left full.
        """
        if transport is None:
            transport = target.transport
        if connection is None:
            raise TunnelError(
                f"target {target.name!r}: no retained route connection to "
                "re-provision"
            )
        dest_host, dest_port, provisioned = await self._provision_on_connection(
            target, route, connection, transport, provision_env
        )
        return await self._establish_forward(
            target,
            route,
            local_port,
            connection,
            dest_host,
            dest_port,
            provisioned,
        )

    async def _provision_on_connection(
        self,
        target: TargetConfig,
        route: str,
        connection: asyncssh.SSHClientConnection,
        transport: TransportConfig,
        provision_env: dict[str, str] | None,
        *,
        resolved_home: str | None = None,
    ) -> tuple[str, int, tuple[str, int] | None]:
        """Deploy/provision on ``connection``; never close it on error."""
        dest_host = transport.remote_host
        dest_port = transport.remote_port
        if not (target.provision_command or target.bundle):
            return dest_host, dest_port, None

        resolved_dir: str | None = None
        if target.bundle:
            # Deploy the shipped bundle over the live route, then run it from
            # the deploy directory.  The upload is skipped when the remote
            # content marker matches; explicit provision_command or
            # close_command still take precedence over the bundle.
            try:
                deploy_kwargs: dict[str, str] = {}
                if resolved_home is not None:
                    deploy_kwargs["remote_home"] = resolved_home
                async with self._deploy_lock(target):
                    resolved_dir = await bundle_module.ensure_deployed(
                        connection, target, **deploy_kwargs
                    )
            except (bundle_module.BundleError, asyncssh.Error, OSError) as exc:
                raise TunnelError(
                    f"target {target.name!r} bundle deploy on route "
                    f"{route!r} failed: {exc}"
                ) from exc
        argv_tuple = bundle_module.provision_argv(
            target, "provision", deploy_dir=resolved_dir
        )
        argv = " ".join(shlex.quote(p) for p in argv_tuple)
        prefix = format_provision_env(
            _authorize_route_key(target, connection, provision_env)
        )
        command = f"{prefix} {argv}" if prefix else argv
        log.info(
            "target %s: provisioning on route %s: %s",
            target.name, route, " ".join(argv_tuple),
        )
        try:
            result = await with_channel_open_retry(
                lambda: _run_bounded_command(
                    connection, command, target.provision_timeout
                )
            )
        except (asyncssh.Error, OSError, TunnelError) as exc:
            raise TunnelError(
                f"target {target.name!r} provisioning on route {route!r} "
                f"failed: {exc}"
            ) from exc
        stdout = result.stdout or b""
        stderr = result.stderr or b""
        if result.exit_status != 0:
            detail = stderr.decode(errors="replace").strip() or "no stderr"
            raise TunnelError(
                f"target {target.name!r} provisioning exited "
                f"{result.exit_status}: {detail}"
            )
        endpoint = parse_provision_endpoint(stdout.decode(errors="replace"))
        if endpoint is None:
            raise TunnelError(
                f"target {target.name!r} provisioning printed no "
                "host:port endpoint"
            )
        dest_host, dest_port = endpoint
        log.info(
            "target %s provisioned endpoint %s:%d", target.name, dest_host, dest_port
        )
        return dest_host, dest_port, endpoint

    async def _establish_forward(
        self,
        target: TargetConfig,
        route: str,
        local_port: int,
        connection: asyncssh.SSHClientConnection,
        dest_host: str,
        dest_port: int,
        provisioned: tuple[str, int] | None,
    ) -> RouteTunnel:
        """Install the fenced listener, probe, and wait out the probe channel.

        On failure the temporary listener/channels are fenced and drained, but
        ``connection`` is left open (the caller decides whether to close it).
        """
        tunnel = RouteTunnel(
            target=target,
            route=route,
            local_port=local_port,
            connection=connection,
            provisioned_endpoint=provisioned,
            channel_endpoint=(dest_host, dest_port),
        )
        try:
            try:
                kwargs = {}
                if _supports_accept_handler(connection.forward_local_port):
                    kwargs["accept_handler"] = tunnel._accept_forward
                    tunnel._tracks_origins = True
                listener = await connection.forward_local_port(
                    "127.0.0.1", local_port, dest_host, dest_port, **kwargs
                )
            except (OSError, asyncssh.Error) as exc:
                raise ForwardError(
                    f"route {route!r} could not establish forwarding to "
                    f"{dest_host}:{dest_port}: {exc}"
                ) from exc
            tunnel.forward_listener = listener
            if not await probe("127.0.0.1", local_port):
                raise ForwardError(
                    f"route {route!r} did not establish forwarding to "
                    f"{dest_host}:{dest_port}"
                )
            await tunnel.wait_forward_idle()
            return tunnel
        except BaseException:
            # A failed or cancelled setup must not leave its listener open.
            # The caller owns ``connection`` and closes it separately.
            if tunnel.forward_listener is not None:
                await tunnel.fence_forward()
                with contextlib.suppress(Exception):
                    await tunnel.drain_forwarded_channels()
            raise

    async def _run_route_command(
        self,
        label: str,
        argv: tuple[str, ...],
        timeout: float,
        target: TargetConfig,
        route: str,
        connection: asyncssh.SSHClientConnection | None,
        provision_env: dict[str, str] | None = None,
        *,
        required: bool = False,
    ) -> None:
        """Run a trusted stop or recovery command on the remote route host.

        The command runs on the REMOTE side of the live route connection (the
        machine that hosts the development container) so the gateway can
        forward stdout/stderr. Required stop hooks raise on failure; recovery
        hooks only log it.

        ``provision_env`` mirrors the provision path: for a bundle target the
        derived ``stop`` argv needs the same ``COMPUTEMCP_*`` environment, so it
        is rendered as shell-quoted exports and prefixed to the command.

        Callers must pass the live ``connection`` (the route connection stored
        on the tunnel). Missing connections fail required hooks.
        """
        if not argv:
            return
        if connection is None:
            if required:
                raise TunnelError(f"target {target.name}: {label} has no live route connection")
            log.warning(
                "target %s: %s requested without a live route connection",
                target.name, label,
            )
            return
        argv_text = " ".join(shlex.quote(p) for p in argv)
        prefix = format_provision_env(provision_env)
        command = f"{prefix} {argv_text}" if prefix else argv_text
        log.info(
            "target %s: running %s via %s: %s",
            target.name, label, route, " ".join(argv),
        )
        try:
            result = await with_channel_open_retry(
                lambda: _run_bounded_command(connection, command, timeout)
                if required
                else connection.run(
                    command, check=False, timeout=timeout, encoding=None,
                )
            )
        except Exception as exc:  # noqa: BLE001 - contextualize required hooks
            if required:
                raise TunnelError(f"target {target.name}: {label} failed: {exc}") from exc
            log.warning(
                "target %s: %s failed: %s", target.name, label, exc
            )
            return
        stdout = result.stdout or b""
        stderr = result.stderr or b""
        if stdout:
            log.debug(
                "target %s: %s stdout: %s",
                target.name, label, stdout.decode(errors="replace").strip(),
            )
        if result.exit_status != 0:
            detail = stderr.decode(errors="replace").strip() or "no stderr"
            if required:
                raise TunnelError(
                    f"target {target.name}: {label} exited {result.exit_status}: {detail}"
                )
            log.warning(
                "target %s: %s exited %s: %s",
                target.name, label, result.exit_status, detail,
            )
        else:
            log.info("target %s: %s completed", target.name, label)

    async def run_connect_command(
        self,
        target: TargetConfig,
        route: str,
        connection: asyncssh.SSHClientConnection | None = None,
        provision_env: dict[str, str] | None = None,
    ) -> None:
        """Run the target's trusted ``connect_command`` on the route host.

        The command runs on the REMOTE side of the live route connection (the
        machine that hosts the development container) so the gateway can
        forward stdout/stderr.  It is used to bring a stopped container back up.
        Exit status and output are logged but never fatal: the caller re-tries
        the connection to decide whether recovery worked.

        ``provision_env`` is forwarded for a bundle-backed recovery command so it
        sees the same ``COMPUTEMCP_*`` environment as the provision path.

        Signature changed for the route-first model: callers must pass the live
        ``connection`` (the route connection stored on the tunnel).  When it is
        missing the call is a logged no-op.
        """
        if connection is not None:
            provision_env = _authorize_route_key(target, connection, provision_env)
        await self._run_route_command(
            "connect_command",
            target.connect_command,
            target.connect_command_timeout,
            target,
            route,
            connection,
            provision_env,
        )

    async def run_close_command(
        self,
        target: TargetConfig,
        route: str,
        connection: asyncssh.SSHClientConnection | None = None,
        provision_env: dict[str, str] | None = None,
    ) -> None:
        """Run the target's trusted ``close_command`` on the route host.

        The command runs on the REMOTE side of the live route connection to
        release the target (e.g. ``scancel`` the Slurm job) before the tunnel is
        torn down. Failures raise TunnelError: refresh must not provision a new
        allocation if the old one could not be released.

        ``provision_env`` carries the ``COMPUTEMCP_*`` contract for a derived
        bundle ``stop``; without it the helper would exit because an empty
        container-runtime variable cannot be resolved.
        """
        argv = target.close_command
        if not argv and target.bundle is not None:
            if connection is None:
                raise TunnelError(
                    f"target {target.name}: close_command has no live route connection"
                )
            resolved = await bundle_module.resolve_remote_dir(
                connection, bundle_module.resolve_deploy_dir(target)
            )
            argv = bundle_module.provision_argv(target, "stop", deploy_dir=resolved)
        await self._run_route_command(
            "close_command",
            argv,
            target.close_command_timeout,
            target,
            route,
            connection,
            provision_env,
            required=True,
        )

    async def connect(
        self,
        target: TargetConfig,
        on_route: callable | None = None,
        transport: TransportConfig | None = None,
        *,
        factor: str | None = None,
        provision_env: dict[str, str] | None = None,
    ) -> RouteTunnel:
        """Try each configured route in order; return the first working tunnel.

        ``transport`` overrides the target's static transport, which the gateway
        uses to inject an endpoint discovered by a provisioning command.  When
        an override is supplied the endpoint is already known, so provisioning
        is not run again; otherwise a target ``provision_command`` runs on the
        route connection.  Failover always follows the target's own
        ``transport.ssh_targets``.

        ``provision_env`` is forwarded verbatim to :meth:`open_for_route` so the
        resolved allocation/container export statements reach the provision
        command.
        """

        override = transport is not None
        transport = transport or target.transport
        # Only forward ``provision_env`` when set, so the existing call shape
        # for a target without an allocation/container description is unchanged.
        env_kwargs = {"provision_env": provision_env} if provision_env is not None else {}
        # One prompter for the whole connect request.  It is shared by every
        # route in the failover list so a factor consumed on one DNS name can
        # never be submitted again on the next one.
        prompter = make_factor_prompter(factor) if factor is not None else None
        if transport.kind == "direct":
            tunnel = await self.open_for_route(
                target, "direct", transport.remote_port, transport,
                factor=factor, prompter=prompter, provision=False, **env_kwargs,
            )
            if prompter is not None:
                prompter.clear()
            return tunnel

        last_error: Exception | None = None
        attempted: set[str] = set()
        while True:
            # Prefer a live shared login's route, but never drop the remaining
            # configured ssh_targets when that route fails.
            candidates: list[str] = []
            login = self._live_login(target)
            if login is not None:
                candidates.append(login.route)
            for candidate in target.transport.ssh_targets:
                if candidate not in candidates:
                    candidates.append(candidate)
            route = next(
                (candidate for candidate in candidates if candidate not in attempted),
                None,
            )
            if route is None:
                break
            attempted.add(route)
            # A live shared login can stay open when a sibling still holds it.
            # Do not re-lease that login for a different fallback alias; dial
            # the configured alias on its own connection instead.
            force_route = login is not None and route != login.route
            local_port = allocate_loopback_port(self.ssh, self._reserved)
            connected = False
            try:
                tunnel = await self.open_for_route(
                    target, route, local_port, transport,
                    factor=factor, prompter=prompter, provision=not override,
                    force_route=force_route, **env_kwargs,
                )
                log.info("target %s connected via route %s on 127.0.0.1:%d",
                         target.name, route, local_port)
                if prompter is not None:
                    prompter.clear()
                connected = True
                return tunnel
            except TunnelError as exc:
                last_error = exc
                self._reserved.discard(local_port)
                log.warning("target %s route %s failed: %s", target.name, route, exc)
                if on_route is not None:
                    on_route(route, exc)
                if prompter is not None and prompter.used:
                    prompter.clear()
                    raise TunnelError(
                        f"2FA factor was already used on route {route!r}; "
                        f"refusing to replay it on another route. Supply a "
                        f"fresh factor with 'target-connect --2fa {target.name}' "
                        f"(you will be prompted)."
                    ) from exc
            finally:
                if not connected:
                    self._reserved.discard(local_port)
        if prompter is not None:
            prompter.clear()
        raise TunnelError(
            f"no working route for target {target.name!r}: {last_error}"
        )

    def reserve_local_port(self, preferred: int | None = None) -> int:
        """Keep ``preferred`` reserved (a refresh's old port) or allocate one.

        Reusing the old loopback port is safe because a live refresh fences and
        waits for the old listener before installing the new one; clients that
        already know the port keep working.  A missing value allocates cleanly.
        """
        if preferred is not None:
            self._reserved.add(preferred)
            return preferred
        return allocate_loopback_port(self.ssh, self._reserved)

    def release_local_port(self, port: int) -> None:
        self._reserved.discard(port)

    def release(self, tunnel: RouteTunnel) -> None:
        if tunnel.route is not None:
            self._reserved.discard(tunnel.local_port)

    @property
    def reserved(self) -> frozenset[int]:
        return frozenset(self._reserved)


def utcnow() -> datetime:
    return datetime.now(timezone.utc)
