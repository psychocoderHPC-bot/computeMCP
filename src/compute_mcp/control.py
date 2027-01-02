# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Operator CLI for a running computeMCP gateway.

Talks to the gateway's authenticated HTTP API, so it works against a gateway
managed by systemd where the interactive console is not available.

Examples::

    computeMCP-gatewayctl status
    computeMCP-gatewayctl clients
    computeMCP-gatewayctl client alpaka
    computeMCP-gatewayctl target-refresh hal
    computeMCP-gatewayctl target-disable hal
    computeMCP-gatewayctl target-enable hal
    computeMCP-gatewayctl client-refresh alpaka
    computeMCP-gatewayctl client-connect alpaka
    computeMCP-gatewayctl client-stop alpaka
    computeMCP-gatewayctl client-kill alpaka
    computeMCP-gatewayctl client-revoke --fingerprint sha256:0123456789ab alpaka
    computeMCP-gatewayctl reload
"""

from __future__ import annotations

import argparse
import contextlib
import ipaddress
import json
import logging
import math
import os
import re
import shlex
import sys
import urllib.parse
from collections.abc import Mapping, Sequence
from pathlib import Path

import aiohttp

from .config import (
    OPERATOR_TOKEN_NAME,
    ConfigError,
    GatewayConfig,
    default_config_path,
    load_config,
    validate_target_name,
)
from .factor import FactorPromptError, prompt_factor
from .slurm_cli import (
    INSPECTION_OPERATIONS,
    InterfaceError,
    build_diagnose_body,
    build_draft_body,
    build_inspection_body,
    build_plan_body,
    build_sbatch_test_body,
    multi_node_scope_notice,
    parse_gateway_error_payload,
    render_artifacts,
    render_diagnosis,
    render_inspection_page,
    render_test_result,
    validate_overrides,
    validate_target_selector,
)
from .slurm_policy import PolicyError

log = logging.getLogger("compute_mcp.control")

# Fallback HTTP client timeout for commands that do not know a provisioning
# deadline (status, clients, reload, ...) and when no flag overrides it.
DEFAULT_TIMEOUT = 60.0
# Extra slack on top of a target's provision_timeout so the HTTP client waits
# past the provisioning command's own deadline for the connect handshake.
PROVISION_HANDSHAKE_MARGIN = 60.0
# Extra slack on top of a job-wait deadline so the client does not time out
# before the gateway's own bounded wait returns.
JOB_WAIT_MARGIN = 15.0
# Must match the gateway's bounded job-wait deadline.
JOB_WAIT_MAX_TIMEOUT = 86400.0
# One public message for an unknown job and another client's job.  The gateway
# already collapses both to 404 with this text; the CLI normalizes to it so a
# caller can never tell the two cases apart.
JOB_NOT_FOUND_TEXT = "job not found"


def _normalize_gateway_error(message: str) -> str:
    """Collapse every job 404 to the single public not-found message."""
    if message.startswith("gateway error 404"):
        return JOB_NOT_FOUND_TEXT
    return message


def _quote_path(value: object) -> str:
    """Quote one URL path segment so '/', '?' and '%' cannot split routes."""
    return urllib.parse.quote(str(value), safe="")


def _approval_error(message: str) -> InterfaceError:
    """Local approval validation error (structured JSON, exit 2)."""
    return InterfaceError("invalid_request", message)


def _suggested_approve_command(
    request_id: object,
    targets: Sequence[str] | None = None,
    *,
    explicit_defaults: bool = False,
) -> str:
    """Build a shorthand approval command for operator guidance."""
    concrete = [
        str(target)
        for target in (targets or ())
        if str(target) and str(target) != "*"
    ]
    names = concrete or ["<target>"]
    raw_id = str(request_id)
    request_token = (
        "<request-id>" if raw_id == "<request-id>" else shlex.quote(raw_id)
    )
    if explicit_defaults:
        target_args = " ".join(
            "--access-target "
            + shlex.quote(f"{name}=max-jobs=1")
            for name in names
        )
    else:
        target_args = "--access-target " + shlex.quote(",".join(names))
    return f"computeMCP-gatewayctl approve {request_token} {target_args}"


def _suggested_approve_commands(
    request_id: object, targets: Sequence[str] | None = None
) -> tuple[str, str]:
    """Return the shorthand and explicit-default approval commands."""
    return (
        _suggested_approve_command(request_id, targets),
        _suggested_approve_command(
            request_id, targets, explicit_defaults=True
        ),
    )


def _target_visibility_hint(
    config: GatewayConfig,
    args: argparse.Namespace,
    targets: object,
    *,
    only_if_empty: bool,
) -> str | None:
    """Explain locally configured targets hidden from the caller's ACL."""
    if getattr(args, "json", False):
        return None
    configured = [
        str(name) for name in (getattr(config, "targets", None) or {})
    ]
    if not configured:
        return None
    visible = {
        str(entry.get("name"))
        for entry in (targets or ())
        if isinstance(entry, Mapping) and entry.get("name") is not None
    }
    hidden = [name for name in configured if name not in visible]
    if not hidden:
        return None
    if only_if_empty and visible:
        return None
    client_id = getattr(args, "client", None) or "admin"
    clients = getattr(config, "clients", None) or {}
    client_cfg = clients.get(client_id) if isinstance(clients, Mapping) else None
    is_admin = bool(getattr(client_cfg, "admin", False))
    if is_admin:
        return (
            f"note: gateway response omitted configured target(s) for admin "
            f"client {client_id!r}: {', '.join(hidden)}. "
            "Run 'computeMCP-gatewayctl reload' if the gateway is stale."
        )
    return (
        f"note: {len(hidden)} target(s) in the local config are not visible to "
        f"client {client_id!r}. Add an entry under "
        f"[clients.{client_id}.access.<target>] and run "
        "'computeMCP-gatewayctl reload'."
    )


def _emit_target_visibility_hint(
    config: GatewayConfig,
    args: argparse.Namespace,
    targets: object,
    *,
    only_if_empty: bool = False,
) -> None:
    hint = _target_visibility_hint(
        config, args, targets, only_if_empty=only_if_empty
    )
    if hint:
        print(hint)


def _resolve_gateway(config: GatewayConfig, override: str | None) -> str:
    if override:
        return override.rstrip("/")
    env = os.environ.get("COMPUTEMCP_GATEWAY")
    if env:
        return env.rstrip("/")
    host = config.server.listen
    if host in ("0.0.0.0", "::", ""):
        host = "127.0.0.1"
    try:
        if ipaddress.ip_address(host).version == 6:
            host = f"[{host}]"
    except ValueError:
        pass
    return f"http://{host}:{config.server.port}"


def _resolve_token(config_path: str, token_file: str | None,
                   client: str, token: str | None) -> str:
    # Explicit flag wins; then a plaintext operator token written by --bootstrap
    # next to the config; then COMPUTEMCP_TOKEN; then a plaintext token in the
    # tokens file.  The config-local token outranks the environment so a stray
    # ambient token (e.g. one exported for a MCP client) cannot shadow the
    # gateway this command was pointed at.
    if token:
        log.debug("token source: flag")
        return token
    operator_token = Path(config_path).parent / OPERATOR_TOKEN_NAME
    if operator_token.is_file():
        text = operator_token.read_text().strip()
        if text:
            log.debug("token source: operator-token (%s)", operator_token)
            return text
    env = os.environ.get("COMPUTEMCP_TOKEN")
    if env:
        log.debug("token source: environment (COMPUTEMCP_TOKEN)")
        return env
    # Fall back to reading the plaintext token from a tokens file, if present.
    path = token_file
    if path is None:
        try:
            cfg = load_config(config_path, token_file=None)
            path = cfg.token_file
        except ConfigError:
            path = None
    if path and os.path.exists(path):
        import tomllib

        with open(path, "rb") as handle:
            loaded = tomllib.load(handle)
        table = loaded.get("tokens", loaded)
        if not isinstance(table, dict):
            table = {}
        for key, value in table.items():
            if not str(key).startswith("sha256:") and str(value).startswith("sha256:"):
                continue  # hashed entries can't be reversed to a plaintext token
            if key == client:
                log.debug("token source: tokens-file (%s)", path)
                return str(value)
    raise SystemExit(
        "no token available: run --bootstrap (writes an operator token next to "
        f"the config), set COMPUTEMCP_TOKEN, pass --token, or keep a plaintext "
        "token in the tokens file (hashes cannot be used by the CLI)"
    )


def _validated_timeout(value: float) -> float:
    """Reject client timeouts that would disable or break the HTTP timeout."""
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0
    ):
        raise SystemExit("--timeout must be a finite positive number of seconds")
    return float(value)


def _resolve_timeout(
    args: argparse.Namespace,
    config: GatewayConfig,
    target_names: list[str],
) -> float:
    """Pick the HTTP client timeout for a connect/refresh request.

    Precedence: the subcommand ``--timeout`` wins, then the global ``--timeout``,
    then the longest ``provision_timeout`` among the named known targets plus a
    handshake margin, and finally :data:`DEFAULT_TIMEOUT`.
    """
    action_timeout = getattr(args, "action_timeout", None)
    if action_timeout is not None:
        return _validated_timeout(action_timeout)
    if getattr(args, "timeout", None) is not None:
        return _validated_timeout(args.timeout)
    provisions = []
    for selector in target_names:
        physical = selector
        if physical not in config.targets:
            physical = _alias_physical_target(config, selector) or selector
        if (
            physical in config.targets
            and config.targets[physical].provision_timeout > 0
        ):
            provisions.append(config.targets[physical].provision_timeout)
    if provisions:
        return _validated_timeout(
            max(provisions) + PROVISION_HANDSHAKE_MARGIN
        )
    return DEFAULT_TIMEOUT


def _parse_resource_limits(args: argparse.Namespace) -> dict | None:
    resource_limits: dict = {}
    for entry in getattr(args, "resource_limits", None) or ():
        pool, sep, rest = entry.partition(":")
        key, sep2, raw = rest.partition("=")
        pool = pool.strip()
        key = key.strip()
        raw = raw.strip()
        if not sep or not sep2 or not pool or not key or not raw:
            raise _approval_error(
                f"malformed --resource-limit {entry!r}: expected POOL:KEY=VALUE"
            )
        if raw.isdigit():
            try:
                value: object = int(raw)
            except ValueError:
                raise _approval_error(
                    f"malformed --resource-limit {entry!r}: invalid integer"
                ) from None
        else:
            value = raw
        resource_limits.setdefault(pool, {})[key] = value
    return resource_limits or None


_ACCESS_FLAG_ATTRS = (
    "access_json",
    "access_target",
    "access_environment",
    "access_queue_max_jobs",
    "access_queue_test",
    "access_queue_associations",
    "access_queue_shared_use",
    "access_environment_limit",
)


def _has_access_grant_flags(args: argparse.Namespace) -> bool:
    return any(getattr(args, attr, None) is not None for attr in _ACCESS_FLAG_ATTRS)


def _access_name(raw: str, entry: str, flag: str, what: str) -> str:
    value = raw.strip()
    if not value:
        raise _approval_error(f"malformed {flag} {entry!r}: missing {what}")
    try:
        return validate_target_name(value)
    except ConfigError as exc:
        raise _approval_error(f"malformed {flag} {entry!r}: {exc}") from None


def _access_bool(raw: str, entry: str, flag: str) -> bool:
    lowered = raw.strip().lower()
    if lowered not in ("true", "false"):
        raise _approval_error(
            f"malformed {flag} {entry!r}: expected true|false"
        )
    return lowered == "true"


def _access_int(raw: str, entry: str, flag: str) -> int:
    try:
        value = int(raw.strip(), 10)
    except ValueError:
        raise _approval_error(
            f"malformed {flag} {entry!r}: expected a non-negative integer"
        ) from None
    if value < 0:
        raise _approval_error(
            f"malformed {flag} {entry!r}: value must be non-negative"
        )
    return value


def _access_target_table(tree: dict, target: str, entry: str, flag: str) -> dict:
    table = tree.setdefault(target, {})
    if not isinstance(table, dict):
        raise _approval_error(f"malformed {flag} {entry!r}: target table conflict")
    return table


def _access_queue_table(
    tree: dict, target: str, queue: str, entry: str, flag: str
) -> dict:
    tdata = _access_target_table(tree, target, entry, flag)
    queues = tdata.setdefault("queues", {})
    if not isinstance(queues, dict):
        raise _approval_error(f"malformed {flag} {entry!r}: queue table conflict")
    qtable = queues.setdefault(queue, {})
    if not isinstance(qtable, dict):
        raise _approval_error(f"malformed {flag} {entry!r}: queue table conflict")
    return qtable


def _parse_access_flags(args: argparse.Namespace) -> dict:
    """Build the config v2 access tree from closed CLI approval flags."""
    if getattr(args, "access_json", None) is not None:
        other = [
            attr
            for attr in _ACCESS_FLAG_ATTRS
            if attr != "access_json" and getattr(args, attr, None) is not None
        ]
        if other:
            raise _approval_error(
                "cannot combine --access-json with other access grant flags"
            )
        try:
            parsed = json.loads(args.access_json)
        except (TypeError, ValueError):
            raise _approval_error("malformed --access-json: invalid JSON") from None
        if not isinstance(parsed, dict):
            raise _approval_error(
                "malformed --access-json: expected a JSON object"
            )
        return parsed
    tree: dict = {}
    bare_targets: set[str] = set()
    for entry in getattr(args, "access_target", None) or ():
        target_part, sep, rest = entry.partition("=")
        if not sep:
            raw_targets = target_part.split(",")
            if not target_part.strip() or any(
                not part.strip() for part in raw_targets
            ):
                raise _approval_error(
                    f"malformed --access-target {entry!r}: expected TARGET, "
                    "comma-separated TARGET,TARGET, or "
                    "TARGET=max-jobs=N,shared-create=BOOL"
                )
            for part in raw_targets:
                target = _access_name(
                    part, entry, "--access-target", "target"
                )
                if target in tree:
                    raise _approval_error(
                        f"malformed --access-target {entry!r}: duplicate "
                        f"target {target!r}"
                    )
                _access_target_table(
                    tree, target, entry, "--access-target"
                )
                bare_targets.add(target)
            continue
        if not target_part.strip():
            raise _approval_error(
                f"malformed --access-target {entry!r}: expected TARGET or "
                "TARGET=max-jobs=N,shared-create=BOOL"
            )
        target = _access_name(target_part, entry, "--access-target", "target")
        if target in bare_targets:
            raise _approval_error(
                f"malformed --access-target {entry!r}: duplicate target "
                f"{target!r}"
            )
        tdata = _access_target_table(tree, target, entry, "--access-target")
        if not rest.strip():
            raise _approval_error(
                f"malformed --access-target {entry!r}: expected key=value "
                "options (max-jobs, shared-create), or omit '=' for defaults"
            )
        for item in rest.split(","):
            item = item.strip()
            key_raw, eq, raw = item.partition("=")
            key = key_raw.strip().replace("_", "-")
            raw = raw.strip()
            if not eq or not key or not raw:
                raise _approval_error(
                    f"malformed --access-target {entry!r}: expected key=value "
                    "options (max-jobs, shared-create)"
                )
            if key not in ("max-jobs", "shared-create"):
                raise _approval_error(
                    f"malformed --access-target {entry!r}: unsupported option "
                    f"{key_raw.strip()!r}"
                )
            if key in tdata:
                raise _approval_error(
                    f"malformed --access-target {entry!r}: duplicate option {key!r}"
                )
            if key == "max-jobs":
                tdata[key] = _access_int(raw, entry, "--access-target")
            else:
                tdata[key] = _access_bool(raw, entry, "--access-target")
    for entry in getattr(args, "access_environment", None) or ():
        parts = entry.split(":")
        if len(parts) != 3:
            raise _approval_error(
                f"malformed --access-environment {entry!r}: expected "
                "TARGET:QUEUE:ENVIRONMENT"
            )
        target = _access_name(parts[0], entry, "--access-environment", "target")
        queue = _access_name(parts[1], entry, "--access-environment", "queue")
        env = _access_name(
            parts[2], entry, "--access-environment", "environment"
        )
        qtable = _access_queue_table(
            tree, target, queue, entry, "--access-environment"
        )
        envs = qtable.setdefault("environments", [])
        if not isinstance(envs, list):
            raise _approval_error(
                f"malformed --access-environment {entry!r}: environment conflict"
            )
        if env not in envs:
            envs.append(env)
    for attr, flag, key, parser in (
        ("access_queue_max_jobs", "--access-queue-max-jobs", "max-jobs", _access_int),
        ("access_queue_test", "--access-queue-test", "test", _access_bool),
        (
            "access_queue_associations",
            "--access-queue-associations",
            "associations",
            _access_bool,
        ),
        (
            "access_queue_shared_use",
            "--access-queue-shared-use",
            "shared-use",
            _access_bool,
        ),
    ):
        for entry in getattr(args, attr, None) or ():
            left, eq, raw = entry.partition("=")
            parts = left.split(":")
            if not eq or len(parts) != 2:
                kind = "N" if parser is _access_int else "BOOL"
                raise _approval_error(
                    f"malformed {flag} {entry!r}: expected TARGET:QUEUE={kind}"
                )
            target = _access_name(parts[0], entry, flag, "target")
            queue = _access_name(parts[1], entry, flag, "queue")
            if not raw.strip():
                kind = "N" if parser is _access_int else "BOOL"
                raise _approval_error(
                    f"malformed {flag} {entry!r}: expected TARGET:QUEUE={kind}"
                )
            qtable = _access_queue_table(tree, target, queue, entry, flag)
            qtable[key] = parser(raw, entry, flag)
    for entry in getattr(args, "access_environment_limit", None) or ():
        left, eq, raw = entry.partition("=")
        parts = left.split(":")
        if not eq or len(parts) != 2 or not raw.strip():
            raise _approval_error(
                f"malformed --access-environment-limit {entry!r}: expected "
                "TARGET:ENVIRONMENT=N"
            )
        target = _access_name(
            parts[0], entry, "--access-environment-limit", "target"
        )
        env = _access_name(
            parts[1], entry, "--access-environment-limit", "environment"
        )
        tdata = _access_target_table(
            tree, target, entry, "--access-environment-limit"
        )
        limits = tdata.setdefault("environment-limits", {})
        if not isinstance(limits, dict):
            raise _approval_error(
                f"malformed --access-environment-limit {entry!r}: "
                "environment limit conflict"
            )
        limits[env] = _access_int(
            raw, entry, "--access-environment-limit"
        )
    return tree


def _parse_overrides(entries: list[str] | None) -> dict | None:
    """Parse repeated ``--set key=value`` entries into an override dict.

    Every entry is collected before mapping: a repeated key is rejected even
    when the numeric value would normalize to the same number, so a
    last-write-wins dict can never hide a duplicate or conflicting spelling.
    Malformed entries, unknown/raw keys, container/boolean/null values and
    alternate walltime slots are rejected locally with a structured
    ``invalid_request`` before any gateway request.  A single normalized value
    is forwarded once; lock conflicts are decided by the gateway and surface
    as ``preset_locked`` with the canonical path.  Returns ``None`` when no
    entry was given, keeping the request body byte-for-byte as before.
    """
    if not entries:
        return None
    collected: dict[str, object] = {}
    seen: set[str] = set()
    for entry in entries:
        key, sep, value = entry.partition("=")
        key = key.strip()
        if not sep or not key:
            _fail_structured(
                {
                    "code": "invalid_request",
                    "message": (
                        f"malformed --set {entry!r}: expected KEY=VALUE "
                        "(e.g. --set gpus-per-node=2)"
                    ),
                },
                code=2,
            )
        if key in seen:
            _fail_structured(
                {
                    "code": "invalid_request",
                    "message": f"duplicate --set key {key!r}",
                },
                code=2,
            )
        seen.add(key)
        # A shell/argparse value is always a string; numeric-looking values are
        # handed to the gateway as integers so the allocation layer's type
        # checks accept them.  Memory quantities (e.g. 100G), mode names and
        # placement filters stay strings.
        if key in ("constraint", "exclude", "nodelist"):
            collected[key] = value
        else:
            collected[key] = int(value) if value.isdigit() else value
    try:
        validated = validate_overrides(collected)
    except InterfaceError as exc:
        _fail_structured(exc.to_dict(), code=2)
    return validated or {}


def _option_value_arity(parser: argparse.ArgumentParser) -> dict[str, bool]:
    """Map each option string of ``parser`` to whether it consumes a value."""
    arity: dict[str, bool] = {}
    for action in parser._actions:
        consumes_value = action.nargs != 0
        for option in action.option_strings:
            arity[option] = consumes_value
    return arity


def _resolve_option(token: str, known: set[str]) -> str | None:
    """Return the canonical option string for an exact or abbreviated token."""
    if token in known:
        return token
    name = token.split("=", 1)[0] if token.startswith("--") else token
    if name in known:
        return name
    if not name.startswith("--") or name == "--":
        return None
    # argparse accepts unambiguous long-option prefixes; resolve them to the
    # full option string so value arity and request-id tracking stay accurate.
    matches = [
        option for option in known
        if option.startswith("--") and option.startswith(name)
    ]
    if len(matches) == 1:
        return matches[0]
    return None


def _is_known_option(token: str, known: set[str]) -> bool:
    return _resolve_option(token, known) is not None


def _subparser_for(
    parser: argparse.ArgumentParser, command: str
) -> argparse.ArgumentParser | None:
    subparsers = getattr(parser, "_subparsers", None)
    if subparsers is None:
        return None
    for action in subparsers._group_actions:
        choices = getattr(action, "choices", None)
        if choices and command in choices:
            return choices[command]
    return None


_POSITIONAL_REQUEST_ID_OPTION = "--_request-id-positional"


def _normalize_request_id_tail(
    parser: argparse.ArgumentParser, tail: list[str]
) -> list[str]:
    """Rewrite a leading-dash positional request id to a hidden positional option.

    ``argparse`` treats a positional token beginning with ``-`` as an option,
    so a URL-safe enrollment id that starts with ``-`` makes
    ``approve <id>`` fail with ``request_id required``.  Known exact or
    abbreviated options and their values are left untouched; other leading-dash
    tokens in the request-id position are converted to an internal equals-form
    option that feeds the positional namespace.  Keeping the rewritten token
    distinct from ``--request-id`` lets the duplicate-source conflict check see
    both.  A literal ``--`` delimiter is preserved.
    """
    option_arity = _option_value_arity(parser)
    known = set(option_arity)
    out: list[str] = []
    seen_request_id = False
    i = 0
    while i < len(tail):
        token = tail[i]
        next_token = tail[i + 1] if i + 1 < len(tail) else None
        if token == "--":
            out.extend(tail[i:])
            break
        if token.startswith("--") and "=" in token:
            out.append(token)
            resolved = _resolve_option(token.split("=", 1)[0], known)
            if resolved in ("--request-id", _POSITIONAL_REQUEST_ID_OPTION):
                seen_request_id = True
            i += 1
            continue
        resolved = _resolve_option(token, known)
        if resolved == "--request-id":
            if next_token is not None:
                is_option_like = (
                    next_token != "-"
                    and next_token.startswith("-")
                    and _is_known_option(next_token, known)
                )
                if next_token == "--" or is_option_like:
                    # Leave the missing value/delimiter for argparse.
                    out.append(token)
                    i += 1
                    continue
                if next_token != "-" and next_token.startswith("-"):
                    out.append(f"--request-id={next_token}")
                else:
                    out.append(token)
                    out.append(next_token)
                seen_request_id = True
                i += 2
                continue
            out.append(token)
            i += 1
            continue
        if resolved is not None:
            out.append(token)
            if resolved == _POSITIONAL_REQUEST_ID_OPTION:
                seen_request_id = True
            if (
                option_arity.get(resolved)
                and next_token is not None
            ):
                next_is_option = (
                    next_token != "-"
                    and next_token.startswith("-")
                    and _is_known_option(next_token, known)
                )
                if next_is_option:
                    i += 1
                else:
                    out.append(next_token)
                    i += 2
                continue
            i += 1
            continue
        if (
            token.startswith("-")
            and token != "-"
            and not token.startswith("--")
        ):
            if not seen_request_id:
                out.append(f"{_POSITIONAL_REQUEST_ID_OPTION}={token}")
                seen_request_id = True
            else:
                out.append(token)
            i += 1
            continue
        out.append(token)
        if not token.startswith("--") and not seen_request_id:
            seen_request_id = True
        i += 1
    return out


def _normalize_control_argv(
    parser: argparse.ArgumentParser, argv: list[str]
) -> list[str]:
    if getattr(parser, "_request_id_command", False):
        return _normalize_request_id_tail(parser, argv)
    if getattr(parser, "_subparsers", None) is None:
        return argv
    root_options = _option_value_arity(parser)
    known_root = set(root_options)
    i = 0
    while i < len(argv):
        token = argv[i]
        if token == "--":
            return argv
        if token.startswith("-") and token != "-":
            name = token.split("=", 1)[0]
            resolved = _resolve_option(name, known_root)
            if resolved is None:
                return argv
            if "=" not in token and root_options[resolved]:
                i += 2
            else:
                i += 1
            continue
        subparser = _subparser_for(parser, token)
        if subparser is None or not getattr(
            subparser, "_request_id_command", False
        ):
            return argv
        return (
            argv[: i + 1]
            + _normalize_request_id_tail(subparser, argv[i + 1:])
        )
    return argv


def _validate_request_id_namespace(
    parser: argparse.ArgumentParser | None, args: argparse.Namespace
) -> None:
    positional = getattr(args, "request_id", None)
    rewritten = getattr(args, "_request_id_positional", None)
    option = getattr(args, "request_id_option", None)
    if rewritten is not None:
        if positional is not None and positional != rewritten:
            message = "request_id given both positionally and via --request-id"
            if parser is not None:
                parser.error(message)
            raise SystemExit(message)
        positional = rewritten
    if positional == "" or option == "":
        message = "request_id must not be empty"
        if parser is not None:
            parser.error(message)
        raise SystemExit(message)
    if positional is not None and option is not None and positional != option:
        message = "request_id given both positionally and via --request-id"
        if parser is not None:
            parser.error(message)
        raise SystemExit(message)
    if positional is None and option is None:
        message = "the following arguments are required: request_id"
        if parser is not None:
            parser.error(message)
        raise SystemExit(message)
    args.request_id = option if positional is None else positional


_DATA_REQUEST_STATUSES = ("pending", "approved", "denied", "cancelled", "all")
_DATA_GRANT_STATUSES = ("active", "revoked", "all")


def _data_limit_type(value: str) -> int:
    """Argparse type for bounded data-list page sizes (1..200)."""
    try:
        parsed = int(value, 10)
    except (TypeError, ValueError):
        raise argparse.ArgumentTypeError(
            "limit must be an integer from 1 to 200"
        ) from None
    if not 1 <= parsed <= 200:
        raise argparse.ArgumentTypeError("limit must be between 1 and 200")
    return parsed


def _add_data_filter_arguments(
    parser: argparse.ArgumentParser,
    *,
    statuses: tuple[str, ...],
    default_status: str,
) -> None:
    """Attach the shared data request/grant list filters to a subparser."""
    parser.add_argument(
        "--status",
        choices=statuses,
        default=default_status,
        help=f"filter by state (default: {default_status})",
    )
    parser.add_argument(
        "--target", default=None, metavar="TARGET",
        help="filter by target selector",
    )
    client_group = parser.add_mutually_exclusive_group()
    client_group.add_argument(
        "--for-client", dest="for_client", default=None, metavar="CLIENT",
        help="filter by requester/client identity (exact match)",
    )
    client_group.add_argument(
        "--client-regex", dest="client_regex", default=None, metavar="REGEX",
        help="filter client identity by case-sensitive regular expression",
    )
    path_group = parser.add_mutually_exclusive_group()
    path_group.add_argument(
        "--path", default=None, metavar="PATH",
        help="filter by exact native path",
    )
    path_group.add_argument(
        "--path-regex", dest="path_regex", default=None, metavar="REGEX",
        help="filter native path by case-sensitive regular expression",
    )
    parser.add_argument(
        "--approved-by", dest="approved_by", default=None, metavar="CLIENT",
        help="filter by approving operator identity",
    )
    parser.add_argument(
        "--cursor", default=None, metavar="CURSOR",
        help="opaque pagination cursor from a previous page",
    )
    parser.add_argument(
        "--limit", type=_data_limit_type, default=50, metavar="N",
        help="maximum entries to return (default: 50, range 1..200)",
    )


class _TrackedTimeoutAction(argparse.Action):
    """Record that a subcommand ``--timeout`` was explicitly supplied."""

    def __call__(self, parser, namespace, values, option_string=None):
        setattr(namespace, self.dest, values)
        setattr(namespace, "_action_timeout_supplied", True)


class _ControlArgumentParser(argparse.ArgumentParser):
    """ArgumentParser that accepts leading-dash enrollment request ids."""

    def parse_known_args(self, args=None, namespace=None):
        if args is None:
            args = sys.argv[1:]
        argv = list(args)
        if getattr(self, "_request_id_command", False):
            argv = _normalize_request_id_tail(self, argv)
            return super().parse_known_args(argv, namespace)
        if getattr(self, "_subparsers", None) is not None:
            argv = _normalize_control_argv(self, argv)
        ns, extras = super().parse_known_args(argv, namespace)
        if getattr(self, "_subparsers", None) is not None:
            command = getattr(ns, "command", None)
            if command in ("approve", "deny"):
                _validate_request_id_namespace(
                    _subparser_for(self, command), ns
                )
        return ns, extras


def build_parser() -> argparse.ArgumentParser:
    parser = _ControlArgumentParser(prog="computeMCP-gatewayctl")
    parser.add_argument(
        "--config",
        default=str(default_config_path()),
        help="gateway config.toml (default: "
        "~/.config/computeMCP-gateway/config.toml)",
    )
    parser.add_argument("--token-file", help="override [auth] token_file")
    parser.add_argument("--gateway", help="gateway base URL (default from config/env)")
    parser.add_argument("--token", help="admin/operator bearer token")
    parser.add_argument("--client", default="admin",
                        help="client id whose token to use (default: admin)")
    parser.add_argument("--json", action="store_true", help="print raw JSON")
    parser.add_argument("--timeout", type=float, default=None)
    parser.add_argument(
        "--add-target",
        action="store_true",
        help="interactively write systems/<name>.toml for a new target, append "
        "its include entry, and exit (no running gateway required)",
    )
    parser.add_argument(
        "--minimal",
        action="store_true",
        help="with --add-target/target-add, create an inspection-only target: "
        "route + bundle helper + stub queue(s) + active slurm.inspect; no "
        "container image, runnable queue, node/allocation or job grants",
    )
    sub = parser.add_subparsers(dest="command", required=False)

    p = sub.add_parser(
        "target-add",
        help="interactively write a new target include file (local; no gateway)",
    )
    p.add_argument(
        "--minimal",
        dest="minimal_sub",
        action="store_true",
        help="create an inspection-only target: route + bundle helper + stub "
        "queue(s) + active slurm.inspect; no container image, runnable queue, "
        "node/allocation or job grants",
    )

    p = sub.add_parser(
        "status", help="show targets and their state, or one target in detail"
    )
    p.add_argument(
        "target", nargs="?", default=None,
        help="show detail for one target (default: all targets)",
    )
    sub.add_parser("targets", help="list target names")
    sub.add_parser("clients", help="list clients, ACLs and live sessions")
    p = sub.add_parser(
        "sessions",
        help="list live sessions (caller-scoped; --all/--client for admins)",
    )
    p.add_argument(
        "target", nargs="?", default=None, help="limit to one target"
    )
    p.add_argument(
        "--client", dest="session_client", default=None, metavar="NAME",
        help="show sessions for one client (admin only)",
    )
    p.add_argument(
        "--all", dest="session_all", action="store_true",
        help="show sessions for all clients (admin only)",
    )
    sub.add_parser("reload", help="reload the gateway configuration")
    sub.add_parser("enrollments", help="list pending enrollment requests (admin)")

    p = sub.add_parser("approve", help="approve an enrollment request (admin)")
    p._request_id_command = True
    p.add_argument(
        "request_id", nargs="?", default=None,
        help="enrollment request id (positional form; ids beginning with '-' "
        "are also accepted via --request-id=ID or '-- ID')",
    )
    p.add_argument(
        "--request-id", dest="request_id_option", default=None, metavar="ID",
        help="enrollment request id (alternative to the positional form; "
        "use --request-id=ID when the id begins with '-')",
    )
    p.add_argument(
        _POSITIONAL_REQUEST_ID_OPTION,
        dest="_request_id_positional",
        default=argparse.SUPPRESS,
        metavar="ID",
        help=argparse.SUPPRESS,
    )
    p.add_argument(
        "--resource-limit", dest="resource_limits", action="append", default=None,
        metavar="POOL:KEY=VALUE",
        help="config v2 client resource-pool limit, used with access flags "
        "(repeatable), e.g. --resource-limit rosi-site:max-active-jobs=2",
    )
    p.add_argument(
        "--access-json", "--access", dest="access_json", default=None,
        metavar="JSON",
        help="access tree as a JSON object (cannot mix with other "
        "--access-* flags)",
    )
    p.add_argument(
        "--access-target", dest="access_target", action="append", default=None,
        metavar="TARGET[,TARGET...][=OPTIONS]",
        help="grant target access (repeatable). Bare TARGET or "
        "comma-separated TARGET,TARGET grants each target with defaults "
        "(max-jobs=1, no queues/environments); TARGET=OPTIONS sets explicit "
        "options, e.g. --access-target hal,rosi or "
        "--access-target rosi=max-jobs=2,shared-create=true",
    )
    p.add_argument(
        "--access-environment", dest="access_environment", action="append",
        default=None, metavar="TARGET:QUEUE:ENV",
        help="grant a queue-local environment (repeatable)",
    )
    p.add_argument(
        "--access-queue-max-jobs", dest="access_queue_max_jobs",
        action="append", default=None, metavar="TARGET:QUEUE=N",
        help="config v2 queue max-jobs (repeatable)",
    )
    p.add_argument(
        "--access-queue-test", dest="access_queue_test", action="append",
        default=None, metavar="TARGET:QUEUE=BOOL",
        help="config v2 scheduler test grant true|false (repeatable)",
    )
    p.add_argument(
        "--access-queue-associations", dest="access_queue_associations",
        action="append", default=None, metavar="TARGET:QUEUE=BOOL",
        help="config v2 own-association inspection grant true|false (repeatable)",
    )
    p.add_argument(
        "--access-queue-shared-use", dest="access_queue_shared_use",
        action="append", default=None, metavar="TARGET:QUEUE=BOOL",
        help="config v2 shared-use grant true|false (repeatable)",
    )
    p.add_argument(
        "--access-environment-limit", dest="access_environment_limit",
        action="append", default=None, metavar="TARGET:ENV=N",
        help="config v2 target-wide environment max-jobs (repeatable)",
    )
    p = sub.add_parser("deny", help="deny an enrollment request (admin)")
    p._request_id_command = True
    p.add_argument(
        "request_id", nargs="?", default=None,
        help="enrollment request id (positional form; ids beginning with '-' "
        "are also accepted via --request-id=ID or '-- ID')",
    )
    p.add_argument(
        "--request-id", dest="request_id_option", default=None, metavar="ID",
        help="enrollment request id (alternative to the positional form; "
        "use --request-id=ID when the id begins with '-')",
    )
    p.add_argument(
        _POSITIONAL_REQUEST_ID_OPTION,
        dest="_request_id_positional",
        default=argparse.SUPPRESS,
        metavar="ID",
        help=argparse.SUPPRESS,
    )

    p = sub.add_parser(
        "data-requests",
        allow_abbrev=False,
        help="list data access requests (pending by default; admin sees all)",
    )
    _add_data_filter_arguments(
        p, statuses=_DATA_REQUEST_STATUSES, default_status="pending"
    )

    p = sub.add_parser(
        "data-request",
        allow_abbrev=False,
        help="show one data access request (caller or admin)",
    )
    p.add_argument("request_id", metavar="REQUEST_ID", help="exact request id")

    p = sub.add_parser(
        "data-approve",
        allow_abbrev=False,
        help="approve a data access request (admin)",
    )
    p.add_argument("request_id", metavar="REQUEST_ID", help="exact request id")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument(
        "--read-only", dest="read_only", action="store_true",
        help="approve read-only access (default: inherit request mode)",
    )
    mode.add_argument(
        "--read-write", dest="read_write", action="store_true",
        help="approve read-write access; an explicit elevation if requested ro",
    )
    p.add_argument(
        "--path", default=None, metavar="PATH",
        help="corrected target-side source path (default: requested path)",
    )
    p.add_argument(
        "--mount-at", dest="mount_at", default=None, metavar="PATH",
        help="container destination path (default: approved native path)",
    )
    p.add_argument(
        "--label", default=None, metavar="TEXT",
        help="optional resource label",
    )
    p.add_argument(
        "--reason", default=None, metavar="TEXT",
        help="optional decision reason",
    )

    p = sub.add_parser(
        "data-request-cancel",
        allow_abbrev=False,
        help="cancel a pending data access request (caller or admin)",
    )
    p.add_argument("request_id", metavar="REQUEST_ID", help="exact request id")
    p.add_argument(
        "--reason", default=None, metavar="TEXT",
        help="optional cancellation reason",
    )

    p = sub.add_parser(
        "data-deny",
        allow_abbrev=False,
        help="deny a data access request (admin)",
    )
    p.add_argument("request_id", metavar="REQUEST_ID", help="exact request id")
    p.add_argument(
        "--reason", default=None, metavar="TEXT",
        help="optional denial reason",
    )

    p = sub.add_parser(
        "data-revoke",
        allow_abbrev=False, help="revoke a data access grant (admin or owner)"
    )
    p.add_argument("grant_id", metavar="GRANT_ID", help="exact grant id")
    p.add_argument(
        "--reason", default=None, metavar="TEXT",
        help="optional revocation reason",
    )

    p = sub.add_parser(
        "data-grant",
        allow_abbrev=False,
        help="proactively grant a directory to a client (admin)",
    )
    p.add_argument(
        "target", metavar="TARGET",
        help="physical target name (admin policy is enforced by the gateway)",
    )
    p.add_argument(
        "--for-client", dest="for_client", required=True, metavar="CLIENT",
        help="recipient client id",
    )
    p.add_argument(
        "--path", required=True, metavar="PATH",
        help="absolute directory path on the target",
    )
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--read-only", dest="read_only", action="store_true",
        help="grant read-only access",
    )
    mode.add_argument(
        "--read-write", dest="read_write", action="store_true",
        help="grant read-write access",
    )
    p.add_argument(
        "--mount-at", dest="mount_at", default=None, metavar="PATH",
        help="container destination path (default: native path)",
    )
    p.add_argument(
        "--label", default=None, metavar="TEXT",
        help="optional resource label",
    )
    p.add_argument(
        "--reason", default=None, metavar="TEXT",
        help="optional grant reason",
    )

    p = sub.add_parser(
        "data-grants",
        allow_abbrev=False,
        help="list data access grants (active by default; admin sees all)",
    )
    _add_data_filter_arguments(
        p, statuses=_DATA_GRANT_STATUSES, default_status="active"
    )

    p = sub.add_parser("client", help="show one client")
    p.add_argument("name")

    p = sub.add_parser(
        "target-connect",
        help="connect a physical target (preset aliases are not accepted)",
    )
    p.add_argument("target")
    p.add_argument(
        "--2fa",
        dest="use_2fa",
        action="store_true",
        help="prompt for the second factor (input is hidden); "
        "target-connect needs it for interactive_auth",
    )
    p.add_argument(
        "--set", dest="overrides", action="append", default=None,
        metavar="KEY=VALUE",
        help="allocation override (repeatable), e.g. --set gpus-per-node=2",
    )
    p.add_argument("--timeout", dest="action_timeout", type=float,
                   default=argparse.SUPPRESS, metavar="SECONDS",
                   help="override the request timeout; default is the "
                   "target's provision_timeout plus a margin")
    p.add_argument(
        "--dry-run", action="store_true",
        help="preview the allocation without connecting (no allocation)",
    )

    p = sub.add_parser(
        "target-refresh",
        help="refresh a physical target (preset aliases are not accepted)",
    )
    p.add_argument("target")
    p.add_argument(
        "--set", dest="overrides", action="append", default=None,
        metavar="KEY=VALUE",
        help="allocation override (repeatable), e.g. --set gpus-per-node=2",
    )
    p.add_argument("--timeout", dest="action_timeout", type=float,
                   default=argparse.SUPPRESS, metavar="SECONDS",
                   help="override the request timeout; default is the "
                   "target's provision_timeout plus a margin")
    p.add_argument(
        "--dry-run", action="store_true",
        help="preview the allocation without connecting (no allocation)",
    )
    p = sub.add_parser(
        "target-stop",
        help="stop a physical target (preset aliases are not accepted)",
    )
    p.add_argument("target")

    for name, help_ in (
        ("target-disable", "suspend a target: close its connections and refuse "
         "every operation on it until target-enable (admin)"),
        ("target-enable", "resume a suspended target without connecting it (admin)"),
    ):
        p = sub.add_parser(name, help=help_)
        p.add_argument("target")

    p = sub.add_parser(
        "target-open",
        help="open or reuse a physical target's login route (never submits; "
        "preset aliases are not accepted)",
    )
    p.add_argument("target")
    p.add_argument(
        "--2fa",
        dest="use_2fa",
        action="store_true",
        help="prompt for the second factor (input is hidden)",
    )
    p.add_argument(
        "--set", dest="overrides", action="append", default=None,
        metavar="KEY=VALUE",
        help="allocation override (repeatable); target-open never allocates, "
        "so this is accepted for symmetry and ignored",
    )
    p.add_argument(
        "--dry-run", action="store_true",
        help="preview the allocation without opening the route",
    )
    p.add_argument("--timeout", dest="action_timeout", type=float,
                   default=argparse.SUPPRESS, metavar="SECONDS",
                   help="override the request timeout")

    p = sub.add_parser(
        "target-shared",
        help="start or reuse a physical target's shared job (preset aliases "
        "are not accepted)",
    )
    p.add_argument("target")
    p.add_argument(
        "--set", dest="overrides", action="append", default=None,
        metavar="KEY=VALUE",
        help="allocation override (repeatable), e.g. --set gpus-per-node=2",
    )
    p.add_argument(
        "--environment", default=None, metavar="ENVIRONMENT",
        help="queue-local environment (config v2; shared pins its fixed "
        "default environment)",
    )
    p.add_argument(
        "--root-mode", choices=("fakeroot", "clean"), default=None,
        help="root filesystem mode for the shared job",
    )
    p.add_argument(
        "--clean-home", default=None, metavar="PATH",
        help="home subdirectory used as HOME (relative to the client home)",
    )
    p.add_argument(
        "--data-handle", dest="data_handles", action="append", default=None,
        metavar="HANDLE",
        help="select an approved data resource handle (repeatable; "
        "normalized to sorted unique order)",
    )
    p.add_argument(
        "--dry-run", action="store_true",
        help="preview the allocation without starting or reusing the shared job",
    )
    p.add_argument("--timeout", dest="action_timeout", type=float,
                   default=argparse.SUPPRESS, metavar="SECONDS",
                   help="override the request timeout")

    p = sub.add_parser(
        "target-sbatch",
        help="submit a private Slurm job; TARGET may be a physical target or "
        "a granted locked preset alias (private preview/submit only; locked "
        "fields must be omitted or equal after normalization)",
    )
    p.add_argument("target")
    p.add_argument(
        "--set", dest="overrides", action="append", default=None,
        metavar="KEY=VALUE",
        help="allocation override (repeatable), e.g. --set gpus-per-node=2",
    )
    p.add_argument(
        "--queue", default=None, metavar="QUEUE",
        help="managed queue alias (config v2 canonical targets)",
    )
    p.add_argument(
        "--environment", default=None, metavar="ENVIRONMENT",
        help="queue-local environment (config v2 canonical targets)",
    )
    p.add_argument(
        "--walltime", default=None, metavar="HH:MM:SS",
        help="requested managed walltime",
    )
    p.add_argument(
        "--root-mode", choices=("fakeroot", "clean"), default=None,
        help="root filesystem mode for the private job",
    )
    p.add_argument(
        "--prepared-sandbox", action="store_true", default=None,
        help="reuse the prepared fakeroot sandbox read-only with a per-job "
        "tmpfs overlay (private Apptainer jobs only)",
    )
    p.add_argument(
        "--clean-home", default=None, metavar="PATH",
        help="home subdirectory used as HOME (relative to the client home)",
    )
    p.add_argument(
        "--request-id", default=None, metavar="ID",
        help="idempotency id; reusing it with different settings is rejected",
    )
    p.add_argument(
        "--data-handle", dest="data_handles", action="append", default=None,
        metavar="HANDLE",
        help="select an approved data resource handle (repeatable; "
        "normalized to sorted unique order)",
    )
    p.add_argument(
        "--dry-run", action="store_true",
        help="preview the allocation without submitting (no job is created; "
        "strictly offline: only the gateway /preview endpoint is called)",
    )
    p.add_argument("--timeout", dest="action_timeout", type=float,
                   default=argparse.SUPPRESS, metavar="SECONDS",
                   help="override the request timeout")

    p = sub.add_parser(
        "slurm-inspect",
        help="inspect managed Slurm views through the gateway (physical "
        "targets only; preset aliases are not accepted)",
    )
    p.add_argument("target")
    p.add_argument(
        "operation",
        choices=INSPECTION_OPERATIONS,
        help="closed inspection operation",
    )
    p.add_argument(
        "--queue", default=None, metavar="QUEUE",
        help="configured queue alias for partitions/jobs views, required for nodes",
    )
    p.add_argument(
        "--environment", default=None, metavar="ENVIRONMENT",
        help="queue-local environment filter (config v2 inventory views)",
    )
    p.add_argument(
        "--job-id", default=None, metavar="JOB_ID",
        help="owned computeMCP job id for accounting/diagnose",
    )
    p.add_argument(
        "--partition", default=None, metavar="PARTITION",
        help="physical partition for discovery/own_associations",
    )
    p.add_argument(
        "--cursor", default=None, metavar="CURSOR",
        help="opaque pagination cursor from a previous page",
    )

    p = sub.add_parser(
        "target-draft",
        help="generate an offline draft target for a physical partition "
        "(physical source target only; preset aliases are not accepted)",
    )
    p.add_argument("source_target")
    p.add_argument(
        "--partition", required=True, metavar="PARTITION",
        help="observed physical Slurm partition",
    )
    p.add_argument(
        "--name", required=True, metavar="NAME",
        help="validated destination target name",
    )
    p.add_argument(
        "--set", dest="overrides", action="append", default=None,
        metavar="KEY=VALUE",
        help="typed resource override (repeatable), e.g. --set gpus-per-node=2",
    )
    p.add_argument(
        "--environment", default=None, metavar="ENVIRONMENT",
        help="queue-local source environment (config v2 canonical source)",
    )
    p.add_argument(
        "--walltime", default=None, metavar="HH:MM:SS",
        help="requested draft walltime",
    )
    p.add_argument(
        "--account", default=None, metavar="ACCOUNT",
        help="explicit approved billing account (with --qos or --use-site-qos)",
    )
    p.add_argument(
        "--qos", default=None, metavar="QOS",
        help="explicit approved QoS (with --account or --use-site-account)",
    )
    p.add_argument(
        "--use-site-account", action="store_true",
        help="explicitly request the site-default account (mutually exclusive "
        "with --account)",
    )
    p.add_argument(
        "--use-site-qos", action="store_true",
        help="explicitly request the site-default QoS (mutually exclusive "
        "with --qos)",
    )
    p.add_argument(
        "--previous", default=None, metavar="DRAFT_ID",
        help="previous draft id for a new immutable revision",
    )

    p = sub.add_parser(
        "target-sbatch-test",
        help="run a dedicated scheduler TEST_ONLY validation (never submits; "
        "physical targets only, preset aliases are not accepted)",
    )
    p.add_argument("target")
    p.add_argument(
        "--draft-id", default=None, metavar="DRAFT_ID",
        help="draft selector: immutable draft id (requires --revision)",
    )
    p.add_argument(
        "--revision", type=int, default=None, metavar="REV",
        help="draft selector: positive draft revision",
    )
    p.add_argument(
        "--queue", default=None, metavar="QUEUE",
        help="configured queue selector (mutually exclusive with draft flags)",
    )
    p.add_argument(
        "--environment", default=None, metavar="ENVIRONMENT",
        help="queue selector: queue-local environment (mutually exclusive "
        "with draft flags)",
    )
    p.add_argument(
        "--walltime", default=None, metavar="HH:MM:SS",
        help="queue selector: requested walltime",
    )
    p.add_argument(
        "--set", dest="overrides", action="append", default=None,
        metavar="KEY=VALUE",
        help="queue selector: typed resource override (repeatable)",
    )
    p.add_argument("--timeout", dest="action_timeout", type=float,
                   default=argparse.SUPPRESS, metavar="SECONDS",
                   help="override the request timeout")

    p = sub.add_parser("job-list", help="list jobs visible to the caller")
    p.add_argument("--target", default=None, help="limit to one target")

    p = sub.add_parser("job-status", help="show one job")
    p.add_argument("job_id")

    p = sub.add_parser("job-wait", help="wait until a job is ready or terminal")
    p.add_argument("job_id")
    p.add_argument(
        "--timeout", dest="action_timeout", action=_TrackedTimeoutAction,
        type=float, default=30.0, metavar="SECONDS",
        help="maximum wait in seconds (default: 30); the job is left intact",
    )

    p = sub.add_parser("job-stop", help="cancel a job")
    p.add_argument("job_id")

    p = sub.add_parser(
        "job-release",
        help="operator-only release of a proven-unsent, confirmed-absent, or pending-cancel terminal job",
    )
    p.add_argument("job_id")
    p.add_argument(
        "--reason", required=True, metavar="TEXT",
        help="audit reason for the release (recorded on the job)",
    )
    p.add_argument(
        "--scheduler-evidence", default=None, metavar="TEXT",
        help="scheduler proof of absence (required for submission_unknown or "
        "a pending-cancel terminal job without fresh scheduler proof; "
        "e.g. squeue/sacct command output summary)",
    )
    p.add_argument(
        "--confirm-absent", action="store_true",
        help="explicitly confirm the scheduler has no record of this job "
        "(required for submission_unknown or a pending-cancel terminal job "
        "without fresh scheduler proof)",
    )

    p = sub.add_parser(
        "job-diagnose",
        help="diagnose an owned managed job from projected scheduler state",
    )
    p.add_argument("job_id")
    p.add_argument(
        "--environment", default=None, metavar="ENVIRONMENT",
        help="environment filter for a schema-3/4 job",
    )

    p = sub.add_parser(
        "draft-export",
        help="operator-only local export of full (unredacted) draft artifacts",
    )
    p.add_argument("draft_id")
    p.add_argument(
        "--revision", type=int, default=None, metavar="REV",
        help="draft revision (default: latest)",
    )
    p.add_argument(
        "--owner", default=None, metavar="PRINCIPAL",
        help="draft owner principal (default: --client)",
    )
    p.add_argument(
        "--state-dir", default=None, metavar="DIR",
        help="gateway state root holding the draft store (default: "
        "COMPUTEMCP_STATE_DIR or <config-dir>/state)",
    )
    p.add_argument(
        "--output-dir", default=None, metavar="DIR",
        help="write the artifact files with restrictive permissions here",
    )

    for local_name, local_help in (
        ("installer-preview", "preview a draft target fragment install (read-only)"),
        ("installer-apply", "explicitly apply a reviewed draft target fragment"),
    ):
        p = sub.add_parser(local_name, help=local_help)
        p.add_argument(
            "config_file", nargs="?", default=None, metavar="CONFIG",
            help="gateway config.toml (default: global --config)",
        )
        p.add_argument("--fragment", required=True, metavar="FILE",
                       help="candidate TOML fragment file")
        p.add_argument("--target", required=True, metavar="NAME",
                       help="target name declared by the fragment")
        p.add_argument("--include-entry", default=None, metavar="PATH",
                       help="include entry path (default: systems/<target>.toml)")
        p.add_argument("--expected-revision", required=(local_name == "installer-apply"),
                       default=None, metavar="REV",
                       help="expected root config policy revision")
        p.add_argument("--expected-digest", default=None, metavar="DIGEST",
                       help="expected fragment digest")
        if local_name == "installer-apply":
            p.add_argument("--confirm-digest", required=True, metavar="DIGEST",
                           help="exact fragment digest confirmation")
        p.add_argument(
            "--redacted", action="store_true",
            help="redact the preview/apply diff output (unresolved or "
            "redacted placeholders in the fragment are always rejected)",
        )

    for name, help_ in (
        ("client-connect", "connect every target a client may access"),
        ("client-refresh", "refresh every target a client may access"),
        ("client-stop", "stop every target a client may access"),
        ("client-kill", "close every live session of a client"),
    ):
        p = sub.add_parser(name, help=help_)
        p.add_argument("name")
        p.add_argument("target", nargs="?", help="limit to one target")

    p = sub.add_parser(
        "client-revoke",
        help="undo the approval of a client: remove its grant and token, and "
        "close its sessions (admin)",
    )
    p.add_argument("name")
    p.add_argument(
        "--fingerprint", required=True, metavar="sha256:HEX",
        help="token fingerprint shown by 'client NAME'; another token is refused",
    )

    return parser


def _parse_success_body(text: str) -> dict:
    """Parse a 2xx response body and require a JSON object."""
    if not text:
        return {}
    try:
        parsed = json.loads(text)
    except (ValueError, TypeError):
        _fail_structured(
            {
                "code": "invalid_response",
                "message": "gateway returned invalid JSON",
            }
        )
    if not isinstance(parsed, dict):
        _fail_structured(
            {
                "code": "invalid_response",
                "message": "gateway returned a non-object response",
            }
        )
    return parsed


class Control:
    def __init__(self, base: str, token: str, timeout: float) -> None:
        self.base = base.rstrip("/")
        self.token = token
        self.timeout = timeout
        self._session: aiohttp.ClientSession | None = None

    async def __aenter__(self):
        self._session = aiohttp.ClientSession(
            headers={"Authorization": f"Bearer {self.token}"}
        )
        return self

    async def __aexit__(self, *exc):
        if self._session:
            await self._session.close()

    async def request(
        self,
        method: str,
        path: str,
        json_body: dict | None = None,
        timeout: float | None = None,
    ) -> dict:
        effective_timeout = _validated_timeout(
            self.timeout if timeout is None else timeout
        )
        assert self._session is not None
        async with self._session.request(
            method, f"{self.base}{path}",
            json=json_body,
            timeout=aiohttp.ClientTimeout(total=effective_timeout),
        ) as response:
            text = await response.text()
            if response.status >= 400:
                raise SystemExit(f"gateway error {response.status}: {text[:500]}")
            return _parse_success_body(text)

    async def job_request(
        self,
        method: str,
        path: str,
        json_body: dict | None = None,
        timeout: float | None = None,
    ) -> dict:
        """Issue a job-scoped request and hide job-id existence in a 404.

        A foreign job id and an unknown job id both become the same public
        message.  Quota and authorization failures keep the gateway's text
        (they do not reveal whether the id exists).
        """
        try:
            return await self.request(
                method, path, json_body=json_body, timeout=timeout
            )
        except SystemExit as exc:
            if not isinstance(exc.code, str):
                raise
            raise SystemExit(_normalize_gateway_error(exc.code)) from None

    async def slurm_request(
        self,
        method: str,
        path: str,
        json_body: dict | None = None,
        timeout: float | None = None,
    ) -> dict:
        """Issue a new-route Slurm request with a stable structured error.

        New routes return bounded structured error bodies (code/message/
        retry_after).  The base ``request``/``job_request`` behavior and error
        text stay unchanged.
        """
        effective_timeout = _validated_timeout(
            self.timeout if timeout is None else timeout
        )
        assert self._session is not None
        async with self._session.request(
            method, f"{self.base}{path}",
            json=json_body,
            timeout=aiohttp.ClientTimeout(total=effective_timeout),
        ) as response:
            text = await response.text()
            if response.status >= 400:
                payload = parse_gateway_error_payload(response.status, text)
                print(json.dumps(payload, sort_keys=True), file=sys.stderr)
                raise SystemExit(1)
            return _parse_success_body(text)


async def _structured_request(
    control,
    method: str,
    path: str,
    json_body: dict | None = None,
    timeout: float | None = None,
) -> dict:
    """Route through Control.slurm_request when available, else request."""
    fn = getattr(control, "slurm_request", None)
    if callable(fn):
        return await fn(
            method, path, json_body=json_body, timeout=timeout
        )
    return await control.request(
        method, path, json_body=json_body, timeout=timeout
    )


def _config_preset_aliases(config: GatewayConfig) -> set[str]:
    """Return alias names the loaded local config knows about.

    Reads names from config v2 preset definitions and the frozen snapshot
    ``presets.definitions``/``grants``; configurations without presets yield
    an empty set.  Only names are read; values and hidden grants are never
    displayed.
    """
    aliases: set[str] = set()
    definitions = getattr(config, "preset_definitions", None)
    if isinstance(definitions, Mapping):
        aliases.update(str(key) for key in definitions)
    snapshot = getattr(config, "policy_snapshot", None)
    presets = getattr(snapshot, "presets", None)
    if presets is not None:
        resolved = getattr(presets, "definitions", None)
        if isinstance(resolved, Mapping):
            aliases.update(str(key) for key in resolved)
        grants = getattr(presets, "grants", None)
        if isinstance(grants, Mapping):
            for key in grants:
                if isinstance(key, tuple) and len(key) == 2:
                    aliases.add(str(key[1]))
                elif isinstance(key, str):
                    aliases.add(key)
    raw = getattr(config, "raw", None)
    if isinstance(raw, Mapping) and isinstance(raw.get("presets"), Mapping):
        aliases.update(str(key) for key in raw["presets"])
    return aliases


def _alias_definition(config: GatewayConfig, alias: str):
    snapshot = getattr(config, "policy_snapshot", None)
    presets = getattr(snapshot, "presets", None)
    resolved = getattr(presets, "definitions", None)
    if isinstance(resolved, Mapping):
        definition = resolved.get(alias)
        if definition is not None:
            return definition
    definitions = getattr(config, "preset_definitions", None)
    if isinstance(definitions, Mapping):
        return definitions.get(alias)
    return None


def _alias_physical_target(config: GatewayConfig, alias: str) -> str | None:
    definition = _alias_definition(config, alias)
    target = getattr(definition, "target", None)
    if isinstance(target, str) and target:
        return target
    return None


def _is_alias_selector(config: GatewayConfig, target: str) -> bool:
    return target in _config_preset_aliases(config)


def _is_managed_v2_target(config: GatewayConfig, target: str) -> bool:
    """Whether ``target`` selects managed config v2 preview semantics."""
    snapshot = getattr(config, "policy_snapshot", None)
    if snapshot is not None:
        from .slurm_policy import policy_enables_managed_submit

        policy = (getattr(snapshot, "targets", None) or {}).get(target)
        if policy_enables_managed_submit(policy):
            return True
    target_cfg = (getattr(config, "targets", None) or {}).get(target)
    slurm = getattr(target_cfg, "slurm", None)
    if slurm is None:
        return False
    return bool(
        getattr(slurm, "resource_pool", None) is not None
        or getattr(slurm, "default_queue", None) is not None
        or getattr(slurm, "shared_queue", None) is not None
        or getattr(slurm, "queues", None)
    )


def _reject_managed_set_overrides(
    config: GatewayConfig,
    target: str,
    *,
    command: str,
    overrides: dict | None,
) -> None:
    """Reject ``--set`` locally for managed connect/refresh in all modes.

    The managed gateway handlers accept only ``factor`` on connect and no
    body fields on refresh, while ``/preview`` accepts ``set``.  Failing
    locally keeps dry-run and real execution aligned instead of letting the
    request fail with a 400 ``request has unknown fields`` from the gateway.
    """
    if overrides is None or not _is_managed_v2_target(config, target):
        return
    _fail_structured(
        {
            "code": "invalid_request",
            "message": (
                f"overrides are not permitted on {command} for a managed target"
            ),
        },
        code=2,
    )


def _config_preset_granted(
    config: GatewayConfig, client_id: str | None, alias: str
) -> bool | None:
    """Return grant presence for ``client_id``/``alias`` if config knows it.

    ``None`` means the local config carries no grant metadata (e.g. a
    hand-built config in front of a live gateway); callers then fail closed on
    the requested surface while the gateway remains the live authority.
    """
    if not client_id:
        return None
    snapshot = getattr(config, "policy_snapshot", None)
    presets = getattr(snapshot, "presets", None)
    if presets is not None:
        getter = getattr(presets, "get_grant", None)
        if callable(getter):
            try:
                return getter(client_id, alias) is not None
            except Exception:
                return None
        grants = getattr(presets, "grants", None)
        if isinstance(grants, Mapping):
            return (client_id, alias) in grants
    client = None
    clients = getattr(config, "clients", None)
    if isinstance(clients, Mapping):
        client = clients.get(client_id)
    preset_grants = getattr(client, "preset_grants", None)
    if isinstance(preset_grants, Mapping):
        return alias in preset_grants
    return None


def _reject_alias_surface(
    config: GatewayConfig,
    target: str,
    *,
    command: str,
    client_id: str | None = None,
) -> None:
    """Reject an alias selector locally on a non-private-preview/submit surface.

    Authorized/granted aliases see ``operation_denied``; aliases known but not
    granted to the selected local client use the same non-enumerating
    ``not_found`` answer as the gateway.  The gateway still validates the live
    configuration and remains the authority.
    """
    if not _is_alias_selector(config, target):
        return
    granted = _config_preset_granted(config, client_id, target)
    if granted is False:
        _fail_structured(
            {
                "code": "not_found",
                "message": "the requested object is not available",
            },
            code=2,
        )
    _fail_structured(
        {
            "code": "operation_denied",
            "message": (
                f"preset alias selectors are not supported for {command}; "
                "private preview and submit are the only alias operations"
            ),
        },
        code=2,
    )


def _reject_alias_target_keys(
    config: GatewayConfig,
    mapping: object,
    *,
    command: str,
    client_id: str | None,
) -> None:
    if not isinstance(mapping, Mapping):
        return
    for key in mapping:
        if isinstance(key, str):
            _reject_alias_surface(
                config, key, command=command, client_id=client_id
            )


def _checked_selector(value: object, field: str = "target") -> str:
    try:
        return validate_target_selector(value, field)
    except InterfaceError as exc:
        _fail_structured(exc.to_dict(), code=2)


_DATA_EXACT_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")


def _data_exact_id(value: object, field: str) -> str:
    """Require a literal data request/grant id; regex/wildcard syntax fails."""
    if (
        not isinstance(value, str)
        or not value
        or _DATA_EXACT_ID_RE.match(value) is None
    ):
        _fail_structured(
            {
                "code": "invalid_request",
                "message": f"{field} must be a non-empty exact id",
            },
            code=2,
        )
    return value


def _data_validate_regex(flag: str, value: object) -> str | None:
    """Bounded, compilable case-sensitive regex validation for CLI filters."""
    if value is None:
        return None
    if not isinstance(value, str) or not 1 <= len(value) <= 256:
        _fail_structured(
            {
                "code": "invalid_regex",
                "message": (
                    f"{flag} must be a non-empty regular expression of at "
                    "most 256 characters"
                ),
            },
            code=2,
        )
    try:
        re.compile(value)
    except (re.error, RecursionError, OverflowError):
        _fail_structured(
            {
                "code": "invalid_regex",
                "message": f"{flag} is not a valid regular expression",
            },
            code=2,
        )
    return value


def _data_filter_query(
    args: argparse.Namespace,
    *,
    statuses: tuple[str, ...],
    default_status: str,
) -> str:
    """Validate shared list filters and build the encoded query string."""
    for_client = getattr(args, "for_client", None)
    client_regex = getattr(args, "client_regex", None)
    path = getattr(args, "path", None)
    path_regex = getattr(args, "path_regex", None)
    if for_client is not None and client_regex is not None:
        _fail_structured(
            {
                "code": "invalid_request",
                "message": "--for-client and --client-regex are mutually exclusive",
            },
            code=2,
        )
    if path is not None and path_regex is not None:
        _fail_structured(
            {
                "code": "invalid_request",
                "message": "--path and --path-regex are mutually exclusive",
            },
            code=2,
        )
    _data_validate_regex("--client-regex", client_regex)
    _data_validate_regex("--path-regex", path_regex)
    status = getattr(args, "status", None) or default_status
    if status not in statuses:
        _fail_structured(
            {
                "code": "invalid_request",
                "message": "invalid --status value",
            },
            code=2,
        )
    target = getattr(args, "target", None)
    if target is not None:
        target = _checked_selector(target)
    limit = getattr(args, "limit", 50)
    if (
        isinstance(limit, bool)
        or not isinstance(limit, int)
        or not 1 <= limit <= 200
    ):
        _fail_structured(
            {
                "code": "invalid_request",
                "message": "--limit must be between 1 and 200",
            },
            code=2,
        )
    params: list[tuple[str, str]] = [("status", status)]
    if target is not None:
        params.append(("target", target))
    for key, value in (
        ("for_client", for_client),
        ("client_regex", client_regex),
        ("path", path),
        ("path_regex", path_regex),
        ("approved_by", getattr(args, "approved_by", None)),
        ("cursor", getattr(args, "cursor", None)),
    ):
        if value is not None:
            params.append((key, str(value)))
    params.append(("limit", str(limit)))
    return urllib.parse.urlencode(params)


def _suggested_data_approve_command(request_id: object) -> str:
    """Shell-quoted approval command for pending data request guidance."""
    return (
        "computeMCP-gatewayctl data-approve "
        + shlex.quote(str(request_id))
    )


async def _run(args: argparse.Namespace) -> int:
    config = load_config(args.config, token_file=args.token_file)
    base = _resolve_gateway(config, args.gateway)
    token = _resolve_token(args.config, args.token_file, args.client, args.token)

    cmd = args.command
    default_timeout = args.timeout if args.timeout is not None else DEFAULT_TIMEOUT
    if cmd != "job-wait":
        default_timeout = _validated_timeout(default_timeout)
    try:
        factor = (
            prompt_factor()
            if getattr(args, "use_2fa", False)
            and not getattr(args, "dry_run", False)
            else None
        )
    except FactorPromptError as exc:
        raise SystemExit(str(exc)) from None
    rc = 0
    async with Control(base, token, default_timeout) as control:
        if cmd == "targets":
            body = await control.request("GET", "/v1/targets")
            _emit(args, body, lambda b: "\n".join(t["name"] for t in b["targets"]))
            _emit_target_visibility_hint(
                config, args, body.get("targets"), only_if_empty=True
            )
        elif cmd == "status":
            if getattr(args, "target", None):
                target = _checked_selector(args.target)
                _reject_alias_surface(
                    config, target, command="status",
                    client_id=getattr(args, "client", None),
                )
                body = await control.request(
                    "GET", f"/v1/targets/{_quote_path(target)}"
                )
                _emit_status_detail(args, body)
            else:
                body = await control.request("GET", "/v1/targets")
                _emit_status(args, body)
                _emit_target_visibility_hint(config, args, body.get("targets"))
        elif cmd == "clients":
            body = await control.request("GET", "/v1/clients")
            _emit_clients(args, body)
        elif cmd == "client":
            body = await control.request(
                "GET", f"/v1/clients/{_quote_path(args.name)}"
            )
            _emit_client(args, body)
        elif cmd == "sessions":
            params = []
            if getattr(args, "target", None):
                params.append(("target", args.target))
            if getattr(args, "session_all", False):
                params.append(("all", "true"))
            if getattr(args, "session_client", None):
                params.append(("client", args.session_client))
            path = "/v1/sessions"
            if params:
                path += "?" + urllib.parse.urlencode(params)
            body = await control.request("GET", path)
            _emit_sessions(args, body)
        elif cmd == "reload":
            body = await control.request("POST", "/v1/reload")
            _emit(args, body, lambda b: f"reloaded: {b['report']}")
        elif cmd == "enrollments":
            body = await control.request("GET", "/v1/enroll-requests")
            _emit(args, body, _render_enrollments)
        elif cmd == "approve":
            access_present = _has_access_grant_flags(args)
            try:
                resource_limits = _parse_resource_limits(args)
                if not access_present:
                    if resource_limits is not None:
                        raise _approval_error(
                            "--resource-limit requires access grant flags; "
                            "approval requires an explicit access tree. Example: "
                            + _suggested_approve_command(args.request_id)
                        )
                    raise _approval_error(
                        "approval requires an explicit access tree; pass "
                        "--access-json or --access-target. Example: "
                        + _suggested_approve_command(args.request_id)
                    )
                payload: dict = {}
                if access_present:
                    from .enrollment import (
                        EnrollmentError,
                        normalize_enrollment_grants,
                    )

                    access_tree = _parse_access_flags(args)
                    try:
                        normalized = normalize_enrollment_grants(
                            access=access_tree,
                            resource_limits=resource_limits,
                        )
                    except EnrollmentError as exc:
                        raise _approval_error(str(exc)) from None
                    payload["access"] = normalized["access"]
                    if normalized.get("resource_limits"):
                        payload["resource_limits"] = normalized["resource_limits"]
                    _reject_alias_target_keys(
                        config,
                        payload.get("access"),
                        command="approve",
                        client_id=getattr(args, "client", None),
                    )
            except InterfaceError as exc:
                _fail_structured(exc.to_dict(), code=2)
            body = await control.request(
                "POST",
                f"/v1/enroll-requests/{_quote_path(args.request_id)}/approve",
                json_body=payload or None,
            )
            _emit(
                args,
                body,
                lambda b: f"approved {b['request_id']}: client {b['client_id']}",
            )
        elif cmd == "deny":
            body = await control.request(
                "POST",
                f"/v1/enroll-requests/{_quote_path(args.request_id)}/deny",
            )
            _emit(args, body, lambda b: f"denied {b['request_id']}")
        elif cmd == "target-connect":
            target = _checked_selector(args.target)
            _reject_alias_surface(
                config, target, command=cmd,
                client_id=getattr(args, "client", None),
            )
            overrides = _parse_overrides(args.overrides)
            _reject_managed_set_overrides(
                config, target, command=cmd, overrides=overrides
            )
            if args.dry_run:
                payload = _target_body(factor, overrides)
                body = await control.request(
                    "POST", f"/v1/targets/{_quote_path(target)}/preview",
                    json_body=payload,
                    timeout=_resolve_timeout(args, config, [target]),
                )
                _emit_preview(args, body)
            else:
                body = await control.request(
                    "POST", f"/v1/targets/{_quote_path(target)}/connect",
                    json_body=_target_body(factor, overrides),
                    timeout=_resolve_timeout(args, config, [target]),
                )
                _emit_target(args, body)
        elif cmd == "target-refresh":
            target = _checked_selector(args.target)
            _reject_alias_surface(
                config, target, command=cmd,
                client_id=getattr(args, "client", None),
            )
            overrides = _parse_overrides(args.overrides)
            _reject_managed_set_overrides(
                config, target, command=cmd, overrides=overrides
            )
            if getattr(args, "dry_run", False):
                payload = _target_body(None, overrides)
                body = await control.request(
                    "POST", f"/v1/targets/{_quote_path(target)}/preview",
                    json_body=payload,
                    timeout=_resolve_timeout(args, config, [target]),
                )
                _emit_preview(args, body)
            else:
                body = await control.request(
                    "POST", f"/v1/targets/{_quote_path(target)}/refresh",
                    json_body=_target_body(None, overrides),
                    timeout=_resolve_timeout(args, config, [target]),
                )
                _emit_target(args, body)
        elif cmd == "target-stop":
            target = _checked_selector(args.target)
            _reject_alias_surface(
                config, target, command=cmd,
                client_id=getattr(args, "client", None),
            )
            body = await control.request(
                "POST", f"/v1/targets/{_quote_path(target)}/stop"
            )
            _emit(args, body, lambda b: f"{b['name']} -> {b['state']}")
        elif cmd in ("target-disable", "target-enable"):
            target = _checked_selector(args.target)
            _reject_alias_surface(
                config, target, command=cmd,
                client_id=getattr(args, "client", None),
            )
            # The switch waits for a connect that already runs.
            body = await control.request(
                "POST",
                f"/v1/targets/{_quote_path(target)}/{cmd.removeprefix('target-')}",
                timeout=_resolve_timeout(args, config, [target]),
            )
            _emit(
                args,
                body,
                lambda b: f"{b['name']} -> "
                + ("enabled" if b["enabled"] else "suspended"),
            )
        elif cmd == "target-open":
            target = _checked_selector(args.target)
            _reject_alias_surface(
                config, target, command=cmd,
                client_id=getattr(args, "client", None),
            )
            if getattr(args, "dry_run", False):
                # A dry-run must never open the route; reuse the preview path.
                # target-open ignores --set overrides in both preview and open.
                body = await control.request(
                    "POST", f"/v1/targets/{_quote_path(target)}/preview",
                    json_body=_target_body(None, None),
                    timeout=_resolve_timeout(args, config, [target]),
                )
                _emit_preview(args, body)
            else:
                body = await control.request(
                    "POST", f"/v1/targets/{_quote_path(target)}/open",
                    json_body=_target_body(factor, None),
                    timeout=_resolve_timeout(args, config, [target]),
                )
                _emit_route(args, body)
        elif cmd == "target-shared":
            target = _checked_selector(args.target)
            _reject_alias_surface(
                config, target, command=cmd,
                client_id=getattr(args, "client", None),
            )
            overrides = _parse_overrides(args.overrides)
            data_handles = getattr(args, "data_handles", None)
            try:
                if args.dry_run:
                    shared_preview = _preview_body(
                        overrides, args.root_mode, args.clean_home,
                        environment=getattr(args, "environment", None),
                        kind=(
                            "shared"
                            if _is_managed_v2_target(config, target)
                            else None
                        ),
                        data_handles=data_handles,
                    )
                    shared_submit = None
                else:
                    shared_preview = None
                    shared_submit = _submit_body(
                        None, overrides, args.root_mode, args.clean_home, None,
                        environment=getattr(args, "environment", None),
                        data_handles=data_handles,
                    )
            except InterfaceError as exc:
                _fail_structured(exc.to_dict(), code=2)
            if args.dry_run:
                # Same preview contract as target-sbatch; no route dial and no
                # shared-job start or reuse happens on a dry-run.
                body = await _structured_request(control,
                    "POST", f"/v1/targets/{_quote_path(target)}/preview",
                    json_body=shared_preview,
                    timeout=_resolve_timeout(args, config, [target]),
                )
                _emit_preview(args, body)
            else:
                # The shared endpoint accepts the same allocation fields as
                # target-sbatch; only the submit idempotency id stays private.
                body = await _structured_request(control,
                    "POST", f"/v1/targets/{_quote_path(target)}/shared",
                    json_body=shared_submit,
                    timeout=_resolve_timeout(args, config, [target]),
                )
                _emit_route_job(args, body)
        elif cmd == "target-sbatch":
            target = _checked_selector(args.target)
            overrides = _parse_overrides(args.overrides)
            data_handles = getattr(args, "data_handles", None)
            try:
                if args.dry_run:
                    payload = _preview_body(
                        overrides, args.root_mode, args.clean_home,
                        queue=args.queue,
                        environment=getattr(args, "environment", None),
                        walltime=args.walltime,
                        prepared_sandbox=args.prepared_sandbox,
                        data_handles=data_handles,
                    )
                else:
                    payload = _submit_body(
                        None, overrides, args.root_mode, args.clean_home,
                        args.request_id, queue=args.queue,
                        environment=getattr(args, "environment", None),
                        walltime=args.walltime,
                        prepared_sandbox=args.prepared_sandbox,
                        data_handles=data_handles,
                    )
            except InterfaceError as exc:
                _fail_structured(exc.to_dict(), code=2)
            alias_target = _is_alias_selector(config, target)
            if args.dry_run:
                # Strictly offline: only the read-only preview endpoint is
                # called; no route open, scheduler RPC or config mutation.
                # Alias previews and managed queue selectors use the
                # structured error path so a preset_locked conflict or
                # selector rejection surfaces its code/path; legacy calls
                # keep their historical error text.
                if (
                    alias_target
                    or data_handles is not None
                    or args.queue is not None
                    or getattr(args, "environment", None) is not None
                    or args.walltime is not None
                ):
                    body = await _structured_request(control,
                        "POST", f"/v1/targets/{_quote_path(target)}/preview",
                        json_body=payload,
                        timeout=_resolve_timeout(args, config, [target]),
                    )
                else:
                    body = await control.request(
                        "POST", f"/v1/targets/{_quote_path(target)}/preview",
                        json_body=payload,
                        timeout=_resolve_timeout(args, config, [target]),
                    )
                _emit_preview(args, body)
            else:
                # Preserve the exact error/output contract for calls
                # that do not use the managed queue/environment selectors
                # or an alias selector.
                if (
                    alias_target
                    or data_handles is not None
                    or args.queue is not None
                    or getattr(args, "environment", None) is not None
                    or args.walltime is not None
                ):
                    body = await _structured_request(control,
                        "POST", f"/v1/targets/{_quote_path(target)}/sbatch",
                        json_body=payload,
                        timeout=_resolve_timeout(args, config, [target]),
                    )
                else:
                    body = await control.request(
                        "POST", f"/v1/targets/{_quote_path(target)}/sbatch",
                        json_body=payload,
                        timeout=_resolve_timeout(args, config, [target]),
                    )
                _emit_job(args, body)
        elif cmd == "slurm-inspect":
            target = _checked_selector(args.target)
            _reject_alias_surface(
                config, target, command=cmd,
                client_id=getattr(args, "client", None),
            )
            try:
                payload = build_inspection_body(
                    args.operation,
                    queue=args.queue,
                    environment=getattr(args, "environment", None),
                    job_id=args.job_id,
                    partition=args.partition,
                    cursor=args.cursor,
                )
            except InterfaceError as exc:
                _fail_structured(exc.to_dict(), code=2)
            body = await _structured_request(control,
                "POST",
                f"/v1/targets/{_quote_path(target)}/slurm",
                json_body=payload,
            )
            if args.json:
                print(json.dumps(body, indent=2))
            else:
                print(render_inspection_page(args.operation, body))
        elif cmd == "target-draft":
            source_target = _checked_selector(args.source_target, "source_target")
            _reject_alias_surface(
                config, source_target, command=cmd,
                client_id=getattr(args, "client", None),
            )
            if isinstance(args.name, str) and _is_alias_selector(config, args.name):
                _reject_alias_surface(
                    config, args.name, command=cmd,
                    client_id=getattr(args, "client", None),
                )
            try:
                association = _association_from_args(args)
                payload = build_draft_body(
                    args.partition,
                    args.name,
                    overrides=_parse_overrides(args.overrides),
                    environment=getattr(args, "environment", None),
                    walltime=args.walltime,
                    association=association,
                    previous=args.previous,
                )
            except InterfaceError as exc:
                _fail_structured(exc.to_dict(), code=2)
            body = await _structured_request(control,
                "POST",
                f"/v1/targets/{_quote_path(source_target)}/drafts",
                json_body=payload,
            )
            if args.json:
                print(json.dumps(body, indent=2))
            else:
                print(render_artifacts(body))
        elif cmd == "target-sbatch-test":
            target = _checked_selector(args.target)
            _reject_alias_surface(
                config, target, command=cmd,
                client_id=getattr(args, "client", None),
            )
            try:
                payload = build_sbatch_test_body(
                    draft_id=args.draft_id,
                    revision=args.revision,
                    queue=args.queue,
                    environment=getattr(args, "environment", None),
                    walltime=args.walltime,
                    overrides=_parse_overrides(args.overrides),
                )
            except InterfaceError as exc:
                _fail_structured(exc.to_dict(), code=2)
            except PolicyError as exc:
                _fail_structured(exc.to_dict(), code=2)
            body = await _structured_request(control,
                "POST",
                f"/v1/targets/{_quote_path(target)}/sbatch-test",
                json_body=payload,
                timeout=_resolve_timeout(args, config, [target]),
            )
            _emit_test_result(args, body)
            # CLI exits zero only for a passed scheduler test.
            rc = 0 if body.get("status") == "passed" else 1
        elif cmd == "job-list":
            path = "/v1/jobs"
            if args.target is not None:
                target = _checked_selector(args.target)
                path = f"{path}?target={_quote_path(target)}"
            body = await control.request("GET", path)
            _emit_jobs(args, body)
        elif cmd == "job-status":
            body = await control.job_request(
                "GET", f"/v1/jobs/{_quote_path(args.job_id)}"
            )
            _emit_job(args, body)
        elif cmd == "job-wait":
            wait_for = args.action_timeout
            if (
                not getattr(args, "_action_timeout_supplied", False)
                and getattr(args, "timeout", None) is not None
            ):
                wait_for = args.timeout
            if wait_for is None:
                wait_for = 30.0
            if (
                not math.isfinite(wait_for)
                or wait_for < 0
                or wait_for > JOB_WAIT_MAX_TIMEOUT
            ):
                raise SystemExit(
                    "--timeout must be a finite number between 0 and "
                    f"{JOB_WAIT_MAX_TIMEOUT:g} seconds"
                )
            body = await control.job_request(
                "GET",
                f"/v1/jobs/{_quote_path(args.job_id)}"
                f"?wait=true&timeout={wait_for:g}",
                timeout=wait_for + JOB_WAIT_MARGIN,
            )
            _emit_job(args, body)
        elif cmd == "job-stop":
            body = await control.job_request(
                "POST",
                f"/v1/jobs/{_quote_path(args.job_id)}/cancel",
            )
            _emit_job(args, body)
        elif cmd == "job-release":
            payload: dict = {
                "reason": args.reason,
                "confirm_absent": bool(args.confirm_absent),
            }
            if args.scheduler_evidence is not None:
                payload["scheduler_evidence"] = args.scheduler_evidence
            body = await _structured_request(control,
                "POST",
                f"/v1/jobs/{_quote_path(args.job_id)}/release",
                json_body=payload,
            )
            _emit_job(args, body)
        elif cmd == "job-diagnose":
            try:
                diag_body = build_diagnose_body(
                    environment=getattr(args, "environment", None)
                )
            except InterfaceError as exc:
                _fail_structured(exc.to_dict(), code=2)
            body = await _structured_request(control,
                "POST",
                f"/v1/jobs/{_quote_path(args.job_id)}/diagnose",
                json_body=diag_body,
            )
            if args.json:
                print(json.dumps(body, indent=2))
            else:
                print(render_diagnosis(body))
        elif cmd == "data-requests":
            query = _data_filter_query(
                args,
                statuses=_DATA_REQUEST_STATUSES,
                default_status="pending",
            )
            body = await _structured_request(
                control, "GET", f"/v1/data/requests?{query}"
            )
            _emit(args, body, _render_data_requests)
        elif cmd == "data-request":
            request_id = _data_exact_id(args.request_id, "request_id")
            body = await _structured_request(
                control,
                "GET",
                f"/v1/data/requests/{_quote_path(request_id)}",
            )
            _emit(args, body, _render_data_request_detail)
        elif cmd == "data-approve":
            request_id = _data_exact_id(args.request_id, "request_id")
            if getattr(args, "read_only", False) and getattr(
                args, "read_write", False
            ):
                _fail_structured(
                    {
                        "code": "invalid_request",
                        "message": "--read-only and --read-write are mutually exclusive",
                    },
                    code=2,
                )
            payload: dict = {}
            if getattr(args, "read_only", False):
                payload["access"] = "ro"
            elif getattr(args, "read_write", False):
                payload["access"] = "rw"
            for key in ("path", "mount_at", "label", "reason"):
                value = getattr(args, key, None)
                if value is not None:
                    payload[key] = value
            body = await _structured_request(
                control,
                "POST",
                f"/v1/data/requests/{_quote_path(request_id)}/approve",
                json_body=payload,
            )
            _emit(args, body, lambda b: _render_data_approve(args, b))
        elif cmd in ("data-request-cancel", "data-deny"):
            request_id = _data_exact_id(args.request_id, "request_id")
            payload = {}
            reason = getattr(args, "reason", None)
            if reason is not None:
                payload["reason"] = reason
            action = "cancel" if cmd == "data-request-cancel" else "deny"
            body = await _structured_request(
                control,
                "POST",
                f"/v1/data/requests/{_quote_path(request_id)}/{action}",
                json_body=payload,
            )
            _emit(args, body, _render_data_request_detail)
        elif cmd == "data-revoke":
            grant_id = _data_exact_id(args.grant_id, "grant_id")
            payload = {}
            reason = getattr(args, "reason", None)
            if reason is not None:
                payload["reason"] = reason
            body = await _structured_request(
                control,
                "POST",
                f"/v1/data/grants/{_quote_path(grant_id)}/revoke",
                json_body=payload,
            )
            _emit(args, body, _render_data_revoke)
        elif cmd == "data-grant":
            target = _checked_selector(args.target)
            if getattr(args, "read_only", False) and getattr(
                args, "read_write", False
            ):
                _fail_structured(
                    {
                        "code": "invalid_request",
                        "message": "--read-only and --read-write are mutually exclusive",
                    },
                    code=2,
                )
            if getattr(args, "read_only", False):
                access = "ro"
            elif getattr(args, "read_write", False):
                access = "rw"
            else:
                _fail_structured(
                    {
                        "code": "invalid_request",
                        "message": "data-grant requires --read-only or --read-write",
                    },
                    code=2,
                )
            payload = {
                "target": target,
                "for_client": args.for_client,
                "path": args.path,
                "access": access,
            }
            for key in ("mount_at", "label", "reason"):
                value = getattr(args, key, None)
                if value is not None:
                    payload[key] = value
            body = await _structured_request(
                control, "POST", "/v1/data/grants", json_body=payload
            )
            _emit(args, body, _render_data_grant_detail)
        elif cmd == "data-grants":
            query = _data_filter_query(
                args,
                statuses=_DATA_GRANT_STATUSES,
                default_status="active",
            )
            body = await _structured_request(
                control, "GET", f"/v1/data/grants?{query}"
            )
            _emit(args, body, _render_data_grants)
        elif cmd == "client-revoke":
            body = await control.request(
                "POST",
                f"/v1/clients/{_quote_path(args.name)}/revoke",
                {"token_fingerprint": args.fingerprint},
            )
            _emit(
                args,
                body,
                lambda b: f"revoked {b['client']}; closed {b['closed']} session(s)",
            )
        elif cmd.startswith("client-"):
            await _client_action(args, control, config, cmd[len("client-"):])
        else:
            raise SystemExit(f"unknown command: {cmd}")
    return rc


async def _client_action(
    args, control: Control, config: GatewayConfig, action: str
) -> None:
    name = args.name
    target = getattr(args, "target", None)
    if target is not None:
        target = _checked_selector(target)
        if action == "kill":
            _fail_structured(
                InterfaceError(
                    "invalid_request",
                    "client-kill closes every live session of a client and "
                    "does not accept a target selector",
                ).to_dict(),
                code=2,
            )
        _reject_alias_surface(
            config, target,
            command=f"client-{action}",
            client_id=getattr(args, "client", None),
        )
    body = await control.request("GET", f"/v1/clients/{_quote_path(name)}")
    if action == "kill":
        result = await control.request(
            "DELETE", f"/v1/clients/{_quote_path(name)}/sessions"
        )
        if args.json:
            print(json.dumps(result, indent=2))
        else:
            print(f"closed {result['closed']} session(s) for client {name}")
        return
    if action == "sessions":
        _emit_sessions(args, body)
        return
    targets = [target] if target is not None else body["targets"]
    request_timeout = (
        _resolve_timeout(args, config, targets)
        if action in ("connect", "refresh")
        else None
    )
    for target in targets:
        path = f"/v1/targets/{_quote_path(target)}/{action}"
        result = await control.request("POST", path, timeout=request_timeout)
        if args.json:
            print(json.dumps(result, indent=2))
        else:
            print(f"{name}: {target} -> {result['state']} ({result.get('active_route')})")


def _emit(args, body: dict, render) -> None:
    if args.json:
        print(json.dumps(body, indent=2))
    else:
        print(render(body))


def _target_body(factor: str | None, overrides: dict | None) -> dict | None:
    """Build the optional connect/refresh/preview request body.

    Returns ``None`` when neither a factor nor overrides are present, preserving
    the exact pre-existing request shape (no body).  The factor is never echoed.
    """
    body: dict = {}
    if factor is not None:
        body["factor"] = factor
    if overrides is not None:
        body["set"] = overrides
    return body or None


def _normalized_data_handles(value: object) -> list[str] | None:
    """Validate CLI ``--data-handle`` values and return the sorted list.

    ``None`` means the flag was absent and preserves the pre-existing body
    without a ``data_handles`` field.  Duplicate, malformed or oversize
    selections fail locally with the structured ``invalid_request`` error.
    """
    if value is None:
        return None
    try:
        from .schemas.data import normalize_handles

        return list(normalize_handles(value))
    except (ValueError, TypeError) as exc:
        raise InterfaceError("invalid_request", str(exc)) from None


def _build_job_plan_body(
    *,
    data_handles: object = None,
    **kwargs: object,
) -> dict | None:
    """Build a plan body and forward normalized ``data_handles`` when set."""
    normalized = _normalized_data_handles(data_handles)
    return build_plan_body(data_handles=normalized, **kwargs)


def _submit_body(
    factor: str | None,
    overrides: dict | None,
    root_mode: str | None,
    clean_home: str | None,
    request_id: str | None,
    *,
    queue: str | None = None,
    environment: str | None = None,
    walltime: str | None = None,
    prepared_sandbox: bool | None = None,
    data_handles: object = None,
) -> dict | None:
    """Build the job-submit request body, omitting every unset field.

    Shared and private submits carry the same allocation-selecting fields; only
    the private sbatch passes a submit idempotency ``request_id``.
    """
    body = _build_job_plan_body(
        overrides=overrides,
        root_mode=root_mode,
        prepared_sandbox=prepared_sandbox,
        clean_home=clean_home,
        queue=queue,
        environment=environment,
        walltime=walltime,
        request_id=request_id,
        data_handles=data_handles,
    )
    result = dict(body) if body else {}
    if factor is not None:
        result["factor"] = factor
    return result or None


def _preview_body(
    overrides: dict | None,
    root_mode: str | None,
    clean_home: str | None,
    *,
    queue: str | None = None,
    environment: str | None = None,
    walltime: str | None = None,
    kind: str | None = None,
    prepared_sandbox: bool | None = None,
    data_handles: object = None,
) -> dict | None:
    """Build a dry-run preview body without submit-only authentication data.

    The preview mirrors the allocation-selecting submit fields: repeatable
    overrides plus the requested private root mode and clean home, and the
    optional managed queue/environment/walltime selectors. A 2FA factor and a
    submit idempotency id are never part of a preview. Managed shared dry-runs
    carry ``kind = "shared"``; calls without selectors keep the base body.
    """
    return _build_job_plan_body(
        overrides=overrides,
        root_mode=root_mode,
        prepared_sandbox=prepared_sandbox,
        clean_home=clean_home,
        queue=queue,
        environment=environment,
        walltime=walltime,
        kind=kind,
        data_handles=data_handles,
    )


def _fail_structured(payload: dict, *, code: int = 1):
    """Print a stable JSON error and exit nonzero."""
    print(json.dumps(payload, sort_keys=True), file=sys.stderr)
    raise SystemExit(code)


def _association_from_args(args: argparse.Namespace) -> dict | None:
    raw: dict = {}
    use_site_account = bool(getattr(args, "use_site_account", False))
    use_site_qos = bool(getattr(args, "use_site_qos", False))
    account = getattr(args, "account", None)
    qos = getattr(args, "qos", None)
    if use_site_account and account is not None:
        raise InterfaceError(
            "invalid_request",
            "association sets both 'account' and 'use-site-account'",
        )
    if use_site_qos and qos is not None:
        raise InterfaceError(
            "invalid_request",
            "association sets both 'qos' and 'use-site-qos'",
        )
    if use_site_account:
        raw["use-site-account"] = True
    elif account is not None:
        raw["account"] = account
    if use_site_qos:
        raw["use-site-qos"] = True
    elif qos is not None:
        raw["qos"] = qos
    return raw or None


def _emit_test_result(args, body: dict) -> None:
    """Emit a scheduler test result; failures are structured JSON."""
    if getattr(args, "json", False) or body.get("status") != "passed":
        print(json.dumps(body, indent=2, sort_keys=True))
    else:
        print(render_test_result(body))


def _emit_target(args, body: dict) -> None:
    """Print a target state line plus any gateway warning (to stderr)."""
    if args.json:
        print(json.dumps(body, indent=2))
        return
    print(f"{body['name']} -> {body['state']} ({body.get('active_route')})")
    job = body.get("job")
    if isinstance(job, dict):
        print(f"job: {job.get('job_id')} state={job.get('state')}")
    warning = body.get("warning")
    if warning:
        print(f"warning: {warning}", file=sys.stderr)


def _route_lines(body: dict) -> list[str]:
    """Render route state on its own lines, apart from any job state."""
    lines = [
        f"target: {body.get('name') or body.get('target') or '-'}",
        f"route: {'open' if body.get('state') == 'connected' else 'absent'}",
        f"route_state: {body.get('state') or '-'}",
        f"active_route: {body.get('active_route') or '-'}",
    ]
    return lines


def _job_lines(job: dict) -> list[str]:
    lines = [
        f"job: {job.get('job_id') or '-'}",
        f"target: {job.get('target') or '-'}",
        f"kind: {job.get('kind') or '-'}",
        f"state: {job.get('state') or '-'}",
        f"slurm_job_id: {job.get('slurm_job_id') or '-'}",
        f"cluster: {job.get('cluster') or '-'}",
        f"scheduler_state: {job.get('scheduler_state') or '-'}",
        f"root_mode: {job.get('root_mode') or '-'}",
        f"home: {job.get('home') or '-'}",
        f"node: {job.get('node') or '-'}",
        f"terminal_reason: {job.get('terminal_reason') or '-'}",
    ]
    # Additive readiness fields when present in the payload/record.  Preserve
    # existing output for records that do not carry them.
    rendered_readiness: set[str] = set()
    for key in (
        "scheduler_running",
        "endpoint_published",
        "authenticated_ready",
    ):
        if key in job and job.get(key) is not None:
            lines.append(f"{key}: {_preview_display(job.get(key))}")
            rendered_readiness.add(key)
    readiness = job.get("readiness")
    if isinstance(readiness, dict):
        for key in (
            "scheduler_running",
            "endpoint_published",
            "authenticated_ready",
        ):
            if (
                key not in rendered_readiness
                and key in readiness
                and readiness.get(key) is not None
            ):
                lines.append(f"{key}: {_preview_display(readiness.get(key))}")
        if readiness.get("state") is not None:
            lines.append(
                "readiness.state: "
                f"{_display_text(readiness.get('state')) or '-'}"
            )
    # Additive v2 selection fields only when present; deployment_identity is
    # internal (host pin and protected paths) and is never rendered.
    for key in ("environment", "deployment_id", "recipe_build_revision"):
        if job.get(key) is not None:
            lines.append(f"{key}: {job.get(key)}")
    # Additive locked-preset provenance fields only when present; parent
    # chains stay hidden so ungranted ancestor aliases are not disclosed.
    for key in (
        "selector",
        "preset_alias",
        "preset_binding_digest",
        "preset_lock_digest",
    ):
        if job.get(key) is not None:
            lines.append(f"{key}: {_display_text(job.get(key))}")
    selectors = job.get("requested_selectors")
    if isinstance(selectors, dict) and selectors:
        lines.append(
            "requested_selectors: " + json.dumps(selectors, sort_keys=True)
        )
    resources = job.get("resources")
    nodes = job.get("nodes")
    if nodes is None and isinstance(resources, dict):
        nodes = resources.get("nodes")
    notice = multi_node_scope_notice(nodes)
    if notice is not None:
        lines.append(f"multi_node_scope: {notice}")
    return lines


def _emit_route(args, body: dict) -> None:
    """Print target route state and any gateway warning."""
    if args.json:
        print(json.dumps(body, indent=2))
        return
    print("\n".join(_route_lines(body)))
    warning = body.get("warning")
    if warning:
        print(f"warning: {warning}", file=sys.stderr)


def _emit_route_job(args, body: dict) -> None:
    """Print route state and the shared job state as separate blocks."""
    if args.json:
        print(json.dumps(body, indent=2))
        return
    print("\n".join(_route_lines(body)))
    job = body.get("job")
    if isinstance(job, dict):
        print("\n".join(_job_lines(job)))
    if body.get("settings_conflict"):
        print("settings_conflict: true")
    error = body.get("error")
    if error:
        print(f"error: {error}", file=sys.stderr)


def _emit_job(args, body: dict) -> None:
    """Print one job record as labeled lines."""
    if args.json:
        print(json.dumps(body, indent=2))
        return
    print("\n".join(_job_lines(body)))


def _emit_jobs(args, body: dict) -> None:
    """Print the visible job list as a stable table."""
    if args.json:
        print(json.dumps(body, indent=2))
        return
    jobs = body.get("jobs") or []
    if not jobs:
        print("no jobs")
        return
    show_selector = any(
        isinstance(job, dict)
        and (job.get("selector") is not None or job.get("preset_alias") is not None)
        for job in jobs
    )
    header = (
        f"{'JOB_ID':<22}{'TARGET':<16}{'KIND':<8}{'STATE':<12}"
        f"{'SLURM_JOB_ID':<16}CLUSTER"
    )
    if show_selector:
        header += " SELECTOR"
    print(header)
    for job in jobs:
        row = (
            f"{str(job.get('job_id') or '-'):<22}"
            f"{str(job.get('target') or '-'):<16}"
            f"{str(job.get('kind') or '-'):<8}"
            f"{str(job.get('state') or '-'):<12}"
            f"{str(job.get('slurm_job_id') or '-'):<16}"
            f"{job.get('cluster') or '-'}"
        )
        if show_selector:
            row += " " + (
                f"{str(job.get('selector') or job.get('preset_alias') or '-'):<16}"
            )
        print(row)


def _preview_lookup(body: dict, *keys):
    """First non-null value for any key, at top level or under ``planned``.

    Also checks ``planned.plan`` so a future gateway schema may report these
    fields next to the resolved resource plan.  The gateway's preview schema
    may grow new fields; reading them defensively lets the CLI render them
    without inventing a value when they are absent.
    """
    planned = body.get("planned")
    containers = [body]
    if isinstance(planned, dict):
        containers.append(planned)
        plan = planned.get("plan")
        if isinstance(plan, dict):
            containers.append(plan)
    for container in containers:
        for key in keys:
            if key in container and container[key] is not None:
                return container[key]
    return None


def _preview_display(value) -> str:
    if value is None:
        return "-"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (dict, list)):
        return json.dumps(value, sort_keys=True)
    return str(value)


def _emit_preview(args, body: dict) -> None:
    """Print a stable, labeled dry-run block.

    Labels sit on their own lines so the output is easy to scan (and easy to
    parse with ``grep``/``cut``).  Map-like sections are indented consistently.
    """
    if args.json:
        print(json.dumps(body, indent=2))
        return
    planned = body.get("planned") or {}
    plan = planned.get("plan") or {}
    provision_env = body.get("provision_env") or {}

    print(f"target: {body.get('target')}")
    print(f"connected: {body.get('connected')}")
    if body.get("needs_refresh"):
        print("needs_refresh: true")

    # Additive locked-preset selector/binding/window fields.  Only fields
    # actually present are rendered (no invented defaults), and values are
    # JSON-safe escaped/sanitized so sanitized gateway payloads stay sanitized.
    for label in ("selector", "physical_target", "preset"):
        value = _preview_lookup(body, label)
        if value is not None:
            print(f"{label}: {_preview_display(value)}")
    for label in (
        "preset_locks",
        "preset_binding_digest",
        "preset_lock_digest",
    ):
        value = _preview_lookup(body, label)
        if value is not None:
            print(f"{label}: {_preview_display(value)}")
    budgets = _preview_lookup(body, "budgets")
    if budgets is not None:
        print(f"budgets: {_preview_display(budgets)}")

    # Root mode, home selection, shared reuse/conflict and private quota are
    # part of the design's preview contract (design section 8).  The current
    # gateway preview route does not return them yet, so missing fields render
    # as "-" instead of a guessed value.
    shared_reuse = _preview_lookup(body, "shared_reuse", "reuse")
    if shared_reuse is None:
        shared_job_id = _preview_lookup(body, "shared_job_id")
        if shared_job_id is not None:
            shared_reuse = f"job {shared_job_id}"
    print("settings:")
    print(f"  root_mode: {_preview_display(_preview_lookup(body, 'root_mode'))}")
    home = _preview_lookup(body, "home", "clean_home")
    print(f"  home: {_preview_display(home)}")
    print(f"  shared_reuse: {_preview_display(shared_reuse)}")
    conflict = _preview_lookup(body, "settings_conflict", "shared_conflict")
    print(f"  settings_conflict: {_preview_display(conflict)}")
    quota = _preview_lookup(
        body, "quota_available", "private_quota_available", "quota"
    )
    print(f"  quota_available: {_preview_display(quota)}")
    quota_remaining = _preview_lookup(body, "quota_remaining")
    if isinstance(quota_remaining, dict) and quota_remaining.get("unavailable"):
        code = _display_text(quota_remaining.get("code")) or "unavailable"
        print(
            f"  quota_remaining: unavailable code={code}; "
            "admission blocked (fail closed until state is reconciled)"
        )
    elif isinstance(quota_remaining, dict):
        preset_slots = quota_remaining.get("preset_slots")
        if preset_slots is not None:
            print(f"  preset_slots: {_preview_display(preset_slots)}")
    for label, keys in (
        ("environment", ("environment",)),
        ("deployment_id", ("deployment_id",)),
        ("defaults_origin", ("defaults_origin",)),
        ("available_root_modes", ("available_root_modes",)),
        ("requested_selectors", ("requested_selectors",)),
    ):
        value = _preview_lookup(body, *keys)
        if value is not None:
            print(f"  {label}: {_preview_display(value)}")
    usage = body.get("usage")
    if isinstance(usage, dict) and usage:
        print(f"  usage: {_preview_display(usage)}")

    print("planned:")
    print(f"  mode: {plan.get('mode')}")
    print(f"  nodes: {plan.get('nodes')}")
    scope_notice = multi_node_scope_notice(plan.get("nodes"))
    if scope_notice is not None:
        print(f"  multi_node_scope: {scope_notice}")
    print(f"  cpus_per_node: {plan.get('cpus_per_node')}")
    print(f"  gpus_per_node: {plan.get('gpus_per_node')}")
    print(f"  memory_per_node_mib: {plan.get('memory_per_node_mib')}")
    print(f"  exclusive: {plan.get('exclusive')}")
    queue_limits = _preview_lookup(body, "queue_limits")
    if queue_limits is not None:
        print(f"  queue_limits: {_preview_display(queue_limits)}")
    print(f"  defaults_used: {planned.get('defaults_used')}")

    print("manual:")
    for stage in ("sbatch", "srun"):
        stage_options = (planned.get("manual") or {}).get(stage) or {}
        print(f"  {stage}: {json.dumps(stage_options, sort_keys=True)}")

    print("args:")
    print(f"  sbatch: {json.dumps(body.get('sbatch_args') or [])}")
    print(f"  srun: {json.dumps(body.get('srun_args') or [])}")

    print("not_emitted:")
    for field in (body.get("would_emit") or {}).get("not_emitted") or []:
        print(f"  {field}")

    print("COMPUTEMCP_SBATCH_ARGS:")
    print(provision_env.get("COMPUTEMCP_SBATCH_ARGS", ""))
    print("COMPUTEMCP_SRUN_ARGS:")
    print(provision_env.get("COMPUTEMCP_SRUN_ARGS", ""))


def _rights_lines(summary: object, *, indent: str = "") -> list[str]:
    """Render a sanitized effective-rights summary (no hidden names)."""
    if not isinstance(summary, dict):
        return []
    lines: list[str] = []
    for target in sorted(summary):
        info = summary[target]
        if not isinstance(info, dict):
            continue
        lines.append(
            f"{indent}target {target}: max-jobs={info.get('max_jobs')} "
            f"effective-max-jobs={info.get('effective_max_jobs')} "
            f"shared-create={'yes' if info.get('shared_create') else 'no'}"
        )
        limits = info.get("environment_limits") or {}
        if isinstance(limits, dict) and limits:
            rendered = ", ".join(
                f"{name}={limits[name]}" for name in sorted(limits)
            )
            lines.append(f"{indent}  environment-limits: {rendered}")
        presets = info.get("presets") or {}
        if isinstance(presets, dict):
            for alias in sorted(presets):
                preset = presets[alias] or {}
                if not isinstance(preset, dict):
                    continue
                parts: list[str] = []
                for key in ("fixed_pair", "runnable", "can_submit"):
                    if key in preset:
                        parts.append(
                            f"{key.replace('_', '-')}="
                            f"{'yes' if preset.get(key) else 'no'}"
                        )
                max_jobs = preset.get("max_jobs", preset.get("max-jobs"))
                if max_jobs is not None:
                    parts.append(f"max-jobs={max_jobs}")
                locks = preset.get("locks")
                if isinstance(locks, dict) and locks:
                    parts.append(
                        "locks=" + json.dumps(locks, sort_keys=True)
                    )
                suffix = (" " + " ".join(parts)) if parts else ""
                lines.append(
                    f"{indent}  preset {_display_text(alias)}:{suffix}"
                )
        queues = info.get("queues") or {}
        if not isinstance(queues, dict):
            continue
        for alias in sorted(queues):
            queue = queues[alias] or {}
            if not isinstance(queue, dict):
                continue
            envs = ", ".join(queue.get("environments") or ()) or "(none)"
            line = (
                f"{indent}  queue {alias}: "
                f"runnable={'yes' if queue.get('runnable') else 'no'} "
                f"max-jobs={queue.get('max_jobs')} "
                f"effective-max-jobs={queue.get('effective_max_jobs')} "
                f"environments={envs} "
                f"default-environment={queue.get('default_environment') or '(none)'} "
                f"submit={'yes' if queue.get('can_submit') else 'no'} "
                f"test={'yes' if queue.get('can_test') else 'no'} "
                f"associations={'yes' if queue.get('can_associate') else 'no'} "
                f"shared-use={'yes' if queue.get('shared_use') else 'no'}"
            )
            reasons = queue.get("reasons") or ()
            if reasons:
                line += " reasons=" + ",".join(str(reason) for reason in reasons)
            lines.append(line)
    return lines


def _display_text(value: object) -> str:
    text = "" if value is None else str(value)
    return "".join(
        ch if 32 <= ord(ch) < 127 else " " for ch in text
    ).strip()


def _usage_lines(usage: object, *, indent: str = "") -> list[str]:
    """Render a sanitized ``usage_report`` summary."""
    if not isinstance(usage, dict):
        return []
    if usage.get("unavailable"):
        code = _display_text(usage.get("code")) or "unavailable"
        return [f"{indent}unavailable: true code={code}"]
    lines: list[str] = []
    target = usage.get("target") or {}
    if isinstance(target, dict) and target:
        lines.append(
            f"{indent}target max-jobs={target.get('max_jobs')} "
            f"effective-max-jobs={target.get('effective_max_jobs')} "
            f"used={target.get('used')} remaining={target.get('remaining')}"
        )
    queues = usage.get("queues") or {}
    if isinstance(queues, dict):
        for alias in sorted(queues):
            info = queues[alias] or {}
            if not isinstance(info, dict):
                continue
            line = (
                f"{indent}queue {alias}: max-jobs={info.get('max_jobs')} "
                f"effective-max-jobs={info.get('effective_max_jobs')} "
                f"used={info.get('used')} remaining={info.get('remaining')} "
                f"runnable={'yes' if info.get('runnable') else 'no'}"
            )
            reasons = info.get("reasons") or ()
            if reasons:
                line += " reasons=" + ",".join(str(reason) for reason in reasons)
            lines.append(line)
    environments = usage.get("environments") or {}
    if isinstance(environments, dict):
        for name in sorted(environments):
            info = environments[name] or {}
            if not isinstance(info, dict):
                continue
            lines.append(
                f"{indent}environment {name}: limit={info.get('limit')} "
                f"used={info.get('used')} remaining={info.get('remaining')}"
            )
    return lines


def _emit_status(args, body: dict) -> None:
    if args.json:
        print(json.dumps(body, indent=2))
        return
    print(
        f"{'TARGET':<17} {'STATE':<13} {'ROUTE':<13} {'LOCAL':<7} "
        f"{'SHARING':<10} {'NODE_INFO':<41} {'AGENT':<29} CLIENTS"
    )
    for t in body["targets"]:
        node_info = ", ".join(t.get("node_info") or []) or "-"
        if len(node_info) > 40:
            node_info = node_info[:39] + "\u2026"
        agent = ", ".join(
            f"{a.get('agent', '?')}@{a.get('model', '?')}"
            for a in (t.get("agent") or [])
        )
        if len(agent) > 28:
            agent = agent[:27] + "\u2026"
        state = t["state"] if t.get("enabled", True) else "suspended"
        print(
            f"{t['name']:<17} {state:<13} {t.get('active_route') or '-':<13} "
            f"{t.get('local_port') or '-':<7} {t.get('sharing', 'unknown'):<10} "
            f"{node_info:<41} {agent or '-':<29} {t.get('clients', 0)}"
        )
    # Additive v2 access/usage summary; payloads that omit these keys keep
    # keep the exact pre-existing table output.
    for t in body["targets"]:
        rights = t.get("effective_rights")
        if isinstance(rights, dict) and rights:
            print(f"effective_rights ({t['name']}):")
            for line in _rights_lines({t["name"]: rights}, indent="  "):
                print(line)
        usage = t.get("usage")
        if isinstance(usage, dict) and usage:
            lines = _usage_lines(usage, indent="  ")
            if lines:
                print(f"usage ({t['name']}):")
                for line in lines:
                    print(line)


_STATUS_DETAIL_ORDER = (
    "name",
    "state",
    "enabled",
    "active_route",
    "local_port",
    "provisioned_endpoint",
    "last_error",
    "connected_since",
    "awaiting_factor",
    "needs_refresh",
    "clients",
    "sharing",
    "node_info",
    "agent",
    "environment_of",
    "container_limits",
    "job_transport",
    "shared_job_id",
    "resolved_plan",
    "resolved_overrides",
    "usage",
    "effective_rights",
    "slurm_capabilities",
)


def _status_detail_value(value: object) -> str:
    if value is None:
        return "-"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (Mapping, list, tuple)):
        rendered = json.dumps(value, sort_keys=True, default=str)
        return _display_text(rendered) or "-"
    return _display_text(value) or "-"


def _emit_status_detail(args, body: dict) -> None:
    """Print one target status mapping as labeled detail lines."""
    if args.json:
        print(json.dumps(body, indent=2))
        return
    seen: set[str] = set()
    for key in _STATUS_DETAIL_ORDER:
        if key in body:
            print(f"{key}: {_status_detail_value(body.get(key))}")
            seen.add(key)
    for key in sorted(key for key in body if key not in seen):
        print(f"{key}: {_status_detail_value(body.get(key))}")


def _data_text(value: object) -> str:
    if value is None:
        return "-"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (Mapping, list, tuple)):
        rendered = json.dumps(value, sort_keys=True, default=str)
        return _display_text(rendered) or "-"
    return _display_text(value) or "-"


def _data_get(mapping: object, *keys: str) -> object:
    if not isinstance(mapping, Mapping):
        return None
    for key in keys:
        if key in mapping and mapping[key] is not None:
            return mapping[key]
    return None


def _data_nested(mapping: object, key: str) -> Mapping:
    if not isinstance(mapping, Mapping):
        return {}
    value = mapping.get(key)
    return value if isinstance(value, Mapping) else {}


def _data_table(
    headers: Sequence[str], rows: Sequence[Sequence[object]]
) -> list[str]:
    rendered = [[_data_text(cell) for cell in row] for row in rows]
    widths = [len(header) for header in headers]
    for row in rendered:
        for index, cell in enumerate(row):
            if index < len(widths):
                widths[index] = max(widths[index], len(cell))
    lines = [
        "  ".join(
            header.ljust(widths[index])
            for index, header in enumerate(headers)
        ).rstrip()
    ]
    for row in rendered:
        lines.append(
            "  ".join(
                (row[index] if index < len(row) else "-").ljust(widths[index])
                for index in range(len(headers))
            ).rstrip()
        )
    return lines


def _data_request_state(item: object) -> object:
    return _data_get(item, "state", "request_state", "status")


def _data_request_client(item: object) -> object:
    return _data_get(item, "client", "client_id", "requester", "for_client")


def _data_request_target_label(item: object) -> str:
    target = _data_get(item, "target", "physical_target")
    selector = _data_get(item, "requested_selector", "selector")
    if target is not None and selector is not None and str(target) != str(selector):
        return f"{_data_text(selector)} (target={_data_text(target)})"
    return _data_text(selector if selector is not None else target)


def _data_request_requested_text(item: object) -> str:
    path = _data_get(item, "requested_path", "requested_native_path")
    access = _data_get(item, "requested_access", "requested_mode")
    if path is None and access is None:
        return "-"
    return f"{_data_text(path)} ({_data_text(access)})"


def _data_request_effective_text(item: object) -> str:
    approved_path = _data_get(item, "approved_path", "effective_path")
    approved_access = _data_get(
        item, "approved_access", "effective_access"
    )
    mount = _data_get(
        item, "approved_mount_path", "mount_path", "destination"
    )
    if approved_path is None and approved_access is None and mount is None:
        return "-"
    parts: list[str] = []
    if approved_path is not None:
        path_text = _data_text(approved_path)
        if approved_access is not None:
            path_text += f" ({_data_text(approved_access)})"
        parts.append(path_text)
    elif approved_access is not None:
        parts.append(f"({_data_text(approved_access)})")
    if mount is not None and str(mount) != str(approved_path):
        parts.append(f"-> {_data_text(mount)}")
    return " ".join(parts) if parts else "-"


def _data_request_destination(item: object) -> object:
    mount = _data_get(
        item, "approved_mount_path", "mount_path", "destination"
    )
    if mount is not None:
        return mount
    return _data_get(item, "approved_path", "effective_path")


def _data_request_resource_id(item: object) -> object:
    value = _data_get(item, "resource_id", "resource_handle", "handle")
    if value is not None:
        return value
    resource = _data_nested(item, "resource")
    return _data_get(resource, "resource_id", "handle")


def _data_request_grant_id(item: object) -> object:
    value = _data_get(item, "grant_id", "linked_grant_id")
    if value is not None:
        return value
    grant = _data_nested(item, "grant")
    return _data_get(grant, "grant_id")


def _data_request_grant_state(item: object) -> object:
    value = _data_get(item, "grant_state", "linked_grant_state")
    if value is not None:
        return value
    for key in ("grant", "linked_grant", "grant_record"):
        nested = _data_nested(item, key)
        value = _data_get(nested, "state", "grant_state")
        if value is not None:
            return value
    return None


def _render_data_requests(body: dict) -> str:
    items = body.get("items") if isinstance(body, Mapping) else None
    if not isinstance(items, list):
        items = []
    if not items:
        lines = ["no data requests"]
    else:
        rows: list[list[object]] = []
        for item in items:
            if not isinstance(item, Mapping):
                continue
            rows.append(
                [
                    _data_get(item, "request_id"),
                    _data_request_state(item),
                    _data_request_client(item),
                    _data_request_target_label(item),
                    _data_request_requested_text(item),
                    _data_request_effective_text(item),
                    _data_request_destination(item),
                    _data_get(item, "reason"),
                    _data_get(item, "created_at"),
                ]
            )
        lines = _data_table(
            (
                "REQUEST",
                "STATE",
                "CLIENT",
                "TARGET",
                "REQUESTED",
                "EFFECTIVE",
                "DESTINATION",
                "REASON",
                "CREATED",
            ),
            rows,
        ) if rows else ["no data requests"]
    next_cursor = body.get("next_cursor") if isinstance(body, Mapping) else None
    if next_cursor:
        lines.append(f"next_cursor: {_data_text(next_cursor)}")
    for item in items:
        if not isinstance(item, Mapping):
            continue
        if str(_data_request_state(item) or "") == "pending":
            request_id = _data_get(item, "request_id")
            if request_id is not None:
                lines.append(
                    "approve: " + _suggested_data_approve_command(request_id)
                )
    return "\n".join(lines)


def _render_data_request_detail(body: dict) -> str:
    if not isinstance(body, Mapping):
        body = {}
    target = _data_get(body, "target", "physical_target")
    selector = _data_get(body, "requested_selector", "selector")
    approved_path = _data_get(body, "approved_path", "effective_path")
    approved_access = _data_get(body, "approved_access", "effective_access")
    lines = [
        f"request_id: {_data_text(_data_get(body, 'request_id'))}",
        f"state: {_data_text(_data_request_state(body))}",
        f"client: {_data_text(_data_request_client(body))}",
        f"target: {_data_text(target if target is not None else selector)}",
        f"selector: {_data_text(selector if selector is not None else target)}",
        f"requested_path: "
        f"{_data_text(_data_get(body, 'requested_path', 'requested_native_path'))}",
        f"requested_access: "
        f"{_data_text(_data_get(body, 'requested_access', 'requested_mode'))}",
        f"effective_path: {_data_text(approved_path)}",
        f"effective_access: {_data_text(approved_access)}",
        f"destination: {_data_text(_data_request_destination(body))}",
        f"reason: {_data_text(_data_get(body, 'reason'))}",
        f"decision_actor: "
        f"{_data_text(_data_get(body, 'decision_actor', 'decided_by'))}",
        f"decision_reason: {_data_text(_data_get(body, 'decision_reason'))}",
        f"resource_id: {_data_text(_data_request_resource_id(body))}",
        f"grant_id: {_data_text(_data_request_grant_id(body))}",
        f"grant_state: {_data_text(_data_request_grant_state(body))}",
        f"label: {_data_text(_data_get(body, 'label'))}",
        f"created_at: {_data_text(_data_get(body, 'created_at'))}",
        f"updated_at: {_data_text(_data_get(body, 'updated_at'))}",
        f"decided_at: {_data_text(_data_get(body, 'decided_at'))}",
    ]
    matched_field = _data_get(body, "matched_field")
    if matched_field is not None:
        lines.append(f"matched_field: {_data_text(matched_field)}")
    return "\n".join(lines)


def _render_data_approve(args: argparse.Namespace, body: dict) -> str:
    lines = _render_data_request_detail(body).splitlines()
    requested_access = _data_get(body, "requested_access", "requested_mode")
    effective_access = _data_get(body, "approved_access", "effective_access")
    if effective_access is None:
        if getattr(args, "read_only", False):
            effective_access = "ro"
        elif getattr(args, "read_write", False):
            effective_access = "rw"
    if (
        str(requested_access) == "ro"
        and str(effective_access) == "rw"
    ):
        lines.insert(
            0,
            "elevation: requested ro -> approved rw "
            "(explicit operator elevation)",
        )
    return "\n".join(lines)


def _as_grant(body: object) -> Mapping:
    if not isinstance(body, Mapping):
        return {}
    if _data_get(body, "grant_id") is not None:
        return body
    nested = body.get("grant")
    if isinstance(nested, Mapping):
        return nested
    return body


def _data_grant_field(grant: Mapping, *keys: str) -> object:
    value = _data_get(grant, *keys)
    if value is not None:
        return value
    resource = _data_nested(grant, "resource")
    if resource:
        return _data_get(resource, *keys)
    return None


def _data_grant_target(grant: Mapping) -> object:
    return _data_grant_field(grant, "target", "physical_target", "selector")


def _data_grant_client(grant: Mapping) -> object:
    return _data_grant_field(grant, "client", "client_id", "for_client")


def _data_grant_native_path(grant: Mapping) -> object:
    return _data_grant_field(grant, "native_path", "path", "source_path")


def _data_grant_mount_path(grant: Mapping) -> object:
    return _data_grant_field(
        grant, "mount_path", "destination", "container_path"
    )


def _data_grant_access(grant: Mapping) -> object:
    return _data_grant_field(
        grant, "access", "mode", "effective_access"
    )


def _data_grant_state(grant: Mapping) -> object:
    return _data_get(grant, "state", "grant_state", "status")


def _data_grant_resource_id(grant: Mapping) -> object:
    return _data_grant_field(
        grant, "resource_id", "resource_handle", "handle"
    )


def _render_data_grants(body: dict) -> str:
    items = body.get("items") if isinstance(body, Mapping) else None
    if not isinstance(items, list):
        items = []
    if not items:
        lines = ["no data grants"]
    else:
        rows: list[list[object]] = []
        for item in items:
            if not isinstance(item, Mapping):
                continue
            grant = _as_grant(item)
            rows.append(
                [
                    _data_get(grant, "grant_id"),
                    _data_grant_client(grant),
                    _data_grant_target(grant),
                    _data_grant_native_path(grant),
                    _data_grant_mount_path(grant),
                    _data_grant_access(grant),
                    _data_grant_state(grant),
                    _data_grant_resource_id(grant),
                    _data_grant_field(
                        grant, "approved_by", "actor", "decision_actor"
                    ),
                    _data_grant_field(
                        grant,
                        "provenance_request",
                        "provenance",
                        "source_request",
                        "request_id",
                    ),
                ]
            )
        lines = _data_table(
            (
                "GRANT",
                "CLIENT",
                "TARGET",
                "NATIVE_PATH",
                "MOUNT_PATH",
                "ACCESS",
                "STATE",
                "RESOURCE",
                "APPROVED_BY",
                "REQUEST",
            ),
            rows,
        ) if rows else ["no data grants"]
    next_cursor = body.get("next_cursor") if isinstance(body, Mapping) else None
    if next_cursor:
        lines.append(f"next_cursor: {_data_text(next_cursor)}")
    return "\n".join(lines)


def _render_data_grant_detail(body: dict) -> str:
    grant = _as_grant(body)
    lines = [
        f"grant_id: {_data_text(_data_get(grant, 'grant_id'))}",
        f"state: {_data_text(_data_grant_state(grant))}",
        f"client: {_data_text(_data_grant_client(grant))}",
        f"target: {_data_text(_data_grant_target(grant))}",
        f"native_path: {_data_text(_data_grant_native_path(grant))}",
        f"mount_path: {_data_text(_data_grant_mount_path(grant))}",
        f"access: {_data_text(_data_grant_access(grant))}",
        f"resource_id: {_data_text(_data_grant_resource_id(grant))}",
        f"approved_by: "
        f"{_data_text(_data_grant_field(grant, 'approved_by', 'actor'))}",
        f"provenance_request: "
        f"{_data_text(_data_grant_field(grant, 'provenance_request', 'provenance', 'source_request'))}",
        f"reason: {_data_text(_data_get(grant, 'reason'))}",
        f"label: {_data_text(_data_grant_field(grant, 'label'))}",
        f"revision: {_data_text(_data_get(grant, 'revision'))}",
        f"resource_revision: "
        f"{_data_text(_data_get(grant, 'resource_revision'))}",
        f"approved_at: {_data_text(_data_get(grant, 'approved_at'))}",
        f"updated_at: {_data_text(_data_get(grant, 'updated_at'))}",
        f"revoked_by: {_data_text(_data_get(grant, 'revoked_by'))}",
        f"revoked_at: {_data_text(_data_get(grant, 'revoked_at'))}",
    ]
    return "\n".join(lines)


def _data_job_ids(value: object) -> list[str]:
    if value is None:
        return []
    if isinstance(value, Mapping):
        job_id = _data_get(value, "job_id", "managed_job_id", "id")
        return [str(job_id)] if job_id is not None else []
    if isinstance(value, (list, tuple)):
        result: list[str] = []
        for item in value:
            if isinstance(item, Mapping):
                job_id = _data_get(item, "job_id", "managed_job_id", "id")
                if job_id is not None:
                    result.append(str(job_id))
            elif item is not None:
                result.append(str(item))
        return result
    return [str(value)]


def _render_data_revoke(body: dict) -> str:
    grant = _as_grant(body)
    grant_id = _data_get(grant, "grant_id")
    lines = [f"revoked_grant: {_data_text(grant_id)}"]
    lines.extend(_render_data_grant_detail(grant).splitlines()[1:])
    affected = body.get("affected") if isinstance(body, Mapping) else None
    if not isinstance(affected, Mapping):
        affected = {}
    for key in ("queued", "in_flight", "running"):
        jobs = _data_job_ids(affected.get(key))
        rendered = ", ".join(_data_text(job) for job in jobs) or "(none)"
        lines.append(f"affected.{key}: {rendered}")
    return "\n".join(lines)


def _render_enrollments(body: dict) -> str:
    pending = body["pending"]
    if not pending:
        return "no pending enrollment requests"
    lines = [f"{'REQUEST':<14}{'CLIENT':<22}{'TARGETS':<28}{'STATUS':<10}SOURCE"]
    for r in pending:
        lines.append(
            f"{r['request_id']:<14}{r['client_id']:<22}"
            f"{','.join(r['targets']) or '-':<28}"
            f"{r.get('status') or '-':<10}{r.get('source') or '-'}"
        )
    for r in pending:
        status = r.get("status") or "pending"
        if status == "pending":
            for command in _suggested_approve_commands(
                r["request_id"], r.get("targets")
            ):
                lines.append("approve: " + command)
    return "\n".join(lines)


def _emit_clients(args, body: dict) -> None:
    if args.json:
        print(json.dumps(body, indent=2))
        return
    print(f"{'CLIENT':<18}{'LABEL':<22}{'TARGETS':<40}{'SESSIONS'}")
    for c in body["clients"]:
        targets = "*" if c["allow_all"] else ",".join(c["targets"])
        print(
            f"{c['name']:<18}{(c.get('label') or '-'):<22}{targets:<40}"
            f"{c['session_count']}"
        )
    for c in body["clients"]:
        rights = c.get("effective_rights")
        if isinstance(rights, dict):
            print(f"effective_rights ({c['name']}):")
            lines = _rights_lines(rights, indent="  ")
            if lines:
                for line in lines:
                    print(line)
            else:
                print("  (none)")


def _emit_client(args, body: dict) -> None:
    if args.json:
        print(json.dumps(body, indent=2))
        return
    print(f"client:    {body['name']}")
    print(f"label:     {body.get('label') or '-'}")
    print(f"token fp:  {body['token_fingerprint']}")
    print(f"allow_all: {body['allow_all']}")
    print(f"admin:     {bool(body.get('admin', False))}")
    print(f"targets:   {', '.join(body['targets']) or '-'}")
    print(f"sessions:  {body['session_count']}")
    for s in body["sessions"]:
        print(f"  {s['session_id']}  target={s['target']}  idle={s['idle']}")
    rights = body.get("effective_rights")
    if isinstance(rights, dict):
        print("effective_rights:")
        lines = _rights_lines(rights, indent="  ")
        if lines:
            for line in lines:
                print(line)
        else:
            print("  (none)")


def _emit_sessions(args, body: dict) -> None:
    if args.json:
        print(json.dumps(body, indent=2))
        return
    for s in body["sessions"]:
        print(
            f"{s['session_id']}  client={s.get('client', '?')}  target={s['target']}  "
            f"idle={s['idle']}  {s.get('connection', '')}"
        )


def _artifact_filename(name: str | None, default: str) -> str:
    candidate = name or default
    if (
        not isinstance(candidate, str)
        or not candidate
        or candidate in (".", "..")
        or "/" in candidate
        or "\\" in candidate
        or "\x00" in candidate
    ):
        raise InterfaceError("invalid_request", "unsafe artifact filename")
    return candidate


def _write_export_artifacts(output_dir: str, revision, artifacts) -> list[Path]:
    root = Path(output_dir)
    if root.is_symlink():
        raise InterfaceError("invalid_request", "output directory must not be a symlink")
    root.mkdir(parents=True, exist_ok=True, mode=0o700)
    if not root.is_dir() or root.is_symlink():
        raise InterfaceError("invalid_request", "output directory is not a directory")
    files: list[tuple[str, str, int]] = []
    name = getattr(revision, "name", "target")
    default_toml = f"{name}.toml"
    files.append((
        _artifact_filename(artifacts.toml_filename, default_toml),
        artifacts.toml_fragment,
        0o600,
    ))
    files.append(("acl-patch.toml", artifacts.acl_patch, 0o600))
    files.append(("report.txt", artifacts.report, 0o600))
    if artifacts.queue_profile_fragment:
        files.append((
            "queue-profile-alternative.toml",
            artifacts.queue_profile_fragment,
            0o600,
        ))
    if artifacts.installer:
        files.append((
            _artifact_filename(
                artifacts.installer_filename, f"configure-{name}.sh"
            ),
            artifacts.installer,
            0o700,
        ))
    destinations: list[tuple[Path, str, int]] = []
    for filename, content, mode in files:
        path = root / filename
        if path.is_symlink():
            raise InterfaceError("invalid_request", "artifact destination must not be a symlink")
        if path.exists():
            raise InterfaceError("conflict", "artifact destination already exists")
        destinations.append((path, content, mode))
    written: list[Path] = []
    for path, content, mode in destinations:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, mode)
        try:
            data = content.encode("utf-8") if isinstance(content, str) else bytes(content)
            view = memoryview(data)
            while view:
                written_count = os.write(fd, view)
                view = view[written_count:]
            os.fsync(fd)
        finally:
            os.close(fd)
        with contextlib.suppress(OSError):
            os.chmod(path, mode)
        written.append(path)
    return written


def _run_draft_export(args: argparse.Namespace) -> int:
    from .slurm_draft import SlurmDraftService

    try:
        for flag, value in (
            ("--owner", args.owner),
            ("--state-dir", args.state_dir),
            ("--output-dir", args.output_dir),
        ):
            if value is not None and (
                not isinstance(value, str) or not value.strip()
            ):
                raise InterfaceError(
                    "invalid_request", f"{flag} must be a non-empty value"
                )
        config = load_config(args.config, token_file=args.token_file)
        snapshot = config.policy_snapshot
        if snapshot is None:
            raise PolicyError(
                "invalid_request", "configuration has no policy snapshot"
            )
        if args.state_dir is not None:
            state_root = args.state_dir
        else:
            state_root = os.environ.get("COMPUTEMCP_STATE_DIR")
        if not state_root and getattr(config, "config_path", None):
            state_root = str(Path(config.config_path).resolve().parent / "state")
        if not state_root:
            raise PolicyError(
                "invalid_request", "no draft state root is configured"
            )
        owner = args.owner if args.owner is not None else args.client
        service = SlurmDraftService(state_root=state_root)
        revision = service.get(
            owner, args.draft_id, args.revision, snapshot=snapshot
        )
        artifacts = service.render_installer_artifacts(
            revision, redact=False, principal=owner, snapshot=snapshot
        )
        payload: dict[str, object] = {
            "draft_id": revision.draft_id,
            "revision": revision.revision,
            "name": revision.name,
            "source_target": revision.source_target,
            "partition": revision.partition,
            "artifacts": artifacts.to_dict(),
        }
        if args.output_dir is not None:
            written = _write_export_artifacts(
                args.output_dir, revision, artifacts
            )
            payload["written_files"] = [str(path) for path in written]
    except InterfaceError as exc:
        print(json.dumps({"error": exc.to_dict()}, sort_keys=True), file=sys.stderr)
        return 1
    except PolicyError as exc:
        print(json.dumps({"error": exc.to_dict()}, sort_keys=True), file=sys.stderr)
        return 1
    except (ConfigError, UnicodeDecodeError) as exc:
        print(
            json.dumps(
                {"error": {"code": "invalid_config", "message": str(exc)[:500]}},
                sort_keys=True,
            ),
            file=sys.stderr,
        )
        return 1
    except OSError:
        print(
            json.dumps(
                {
                    "error": {
                        "code": "draft_store_unavailable",
                        "message": "draft store or output directory is unavailable",
                    }
                },
                sort_keys=True,
            ),
            file=sys.stderr,
        )
        return 1
    print(json.dumps(payload, indent=2, sort_keys=True))
    return 0


def _run_installer_local(args: argparse.Namespace) -> int:
    from .slurm_draft import (
        InstallerError,
        installer_apply,
        installer_preview,
    )

    config_file = getattr(args, "config_file", None)
    config_path = config_file if config_file is not None else args.config
    if not isinstance(config_path, str) or not config_path.strip():
        print(
            json.dumps(
                {
                    "error": {
                        "code": "invalid_config",
                        "message": "configuration path must not be empty",
                    }
                },
                sort_keys=True,
            ),
            file=sys.stderr,
        )
        return 1
    try:
        fragment = Path(args.fragment).read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError):
        print(
            json.dumps(
                {
                    "error": {
                        "code": "invalid_fragment",
                        "message": "fragment file is unreadable",
                    }
                },
                sort_keys=True,
            ),
            file=sys.stderr,
        )
        return 1
    try:
        if args.command == "installer-preview":
            result = installer_preview(
                config_path,
                fragment,
                target_name=args.target,
                include_entry=args.include_entry,
                expected_revision=args.expected_revision,
                expected_digest=args.expected_digest,
                redacted=bool(args.redacted),
            )
        else:
            result = installer_apply(
                config_path,
                fragment,
                target_name=args.target,
                include_entry=args.include_entry,
                expected_revision=args.expected_revision,
                expected_digest=args.expected_digest,
                confirm_digest=args.confirm_digest,
                redacted=bool(args.redacted),
            )
    except InstallerError as exc:
        payload: dict[str, object] = {"error": exc.to_dict()}
        notes = getattr(exc, "recovery_notes", None)
        if notes:
            payload["recovery_notes"] = list(notes)
        print(json.dumps(payload, sort_keys=True), file=sys.stderr)
        return 1
    except (OSError, ValueError, ConfigError):
        print(
            json.dumps(
                {
                    "error": {
                        "code": "apply_failed",
                        "message": "installer operation failed",
                    }
                },
                sort_keys=True,
            ),
            file=sys.stderr,
        )
        return 1
    print(json.dumps(result.to_dict(), sort_keys=True, indent=2))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    target_add = bool(
        getattr(args, "add_target", False)
        or getattr(args, "command", None) == "target-add"
    )
    minimal = bool(
        getattr(args, "minimal", False)
        or getattr(args, "minimal_sub", False)
    )
    if minimal and not target_add:
        parser.error("--minimal requires --add-target or target-add")
    if getattr(args, "command", None) == "draft-export":
        return _run_draft_export(args)
    if getattr(args, "command", None) in ("installer-preview", "installer-apply"):
        return _run_installer_local(args)
    if target_add:
        # Setup wizard: no gateway connection, no token needed.
        from .setup import Wizard, WizardAbort, run_add_target

        try:
            return run_add_target(
                args.config,
                wizard=Wizard(terminal=None),
                minimal=minimal,
            )
        except WizardAbort as exc:
            print(f"add-target: {exc}", file=sys.stderr)
            return 2
    if not getattr(args, "command", None):
        parser.error("a command is required (or use --add-target)")
    import asyncio

    return asyncio.run(_run(args))


if __name__ == "__main__":
    raise SystemExit(main())
