# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Typed, pure parsing boundary for environment-variable and CLI-text settings.

The TOML configuration loader in ``compute_mcp.config`` stays the authoritative
typed parser for file configuration (``config-version = 2``, strict helpers and
included fragments).  This module covers only the text layers that callers
explicitly pass in: process environment mappings and CLI option text.  Parsers
never read ``os.environ``, touch the filesystem, create directories or check
path existence.  Unknown process environment keys are ignored by selecting
known keys explicitly; direct model construction still rejects unknown fields
because every model derives from :class:`ParsedTextRequest`.

Source precedence table (ranks are highest first; TOML file parsing stays
in ``config.py`` and is not migrated by this module)
--------------------------------------------------------------------------
+----------------------+----------------------------+------------------------+---------------------------+--------------------------------------------------+
| Source               | Precedence rank            | Parser                 | Model                     | Notes                                            |
+======================+============================+========================+===========================+==================================================+
| TOML config file     | 1 (file layer)             | ``config.py``          | legacy config dataclasses | Not migrated: strict config-v2 loader, includes, |
|                      |                            | ``_parse_config_v2``   |                           | authoritative typed parser for file values       |
+----------------------+----------------------------+------------------------+---------------------------+--------------------------------------------------+
| Gateway state root   | CLI ``--state-dir`` >      | ``parse_gateway_``     | ``GatewaySettings``       | Empty env ignored; TOML config-dir/state fallback|
|                      | env ``COMPUTEMCP_STATE_DIR``| ``settings``           |                           | stays in gateway.py (file < env < CLI)           |
|                      | > TOML config-dir/state    |                        |                           |                                                  |
+----------------------+----------------------------+------------------------+---------------------------+--------------------------------------------------+
| Gateway CLI overrides| CLI > TOML                 | argparse in gateway.py | not modelled              | ``--listen``/``--port``/``--transport``/         |
|                      |                            |                        |                           | ``--token-file`` are argparse/TOML plumbing       |
+----------------------+----------------------------+------------------------+---------------------------+--------------------------------------------------+
| MCP endpoint         | env only (required)        | ``parse_mcp_server_``  | ``McpServerSettings``     | ``COMPUTEMCP_GATEWAY`` and ``COMPUTEMCP_TOKEN``; |
|                      |                            | ``settings``           |                           | no trim, no URL validation, empty is missing     |
+----------------------+----------------------------+------------------------+---------------------------+--------------------------------------------------+
| Config paths         | env ``XDG_CONFIG_HOME`` >  | ``parse_config_paths`` | ``ConfigPaths``           | Explicit ``home_dir`` keeps the parser pure; no  |
|                      | ``<home_dir>/.config``     |                        |                           | expanduser or existence check                    |
+----------------------+----------------------------+------------------------+---------------------------+--------------------------------------------------+
| Container login user | TOML queue/recipe > TOML   | ``parse_container_``   | ``ContainerUserSettings`` | Explicit TOML account outranks env; env override |
|                      | target > env               | ``user_settings``      |                           | validated only when selected; default ``ubuntu``|
|                      | ``COMPUTEMCP_SSH_USER`` >  |                        |                           |                                                  |
|                      | default ``ubuntu``         |                        |                           |                                                  |
+----------------------+----------------------------+------------------------+---------------------------+--------------------------------------------------+
| Gatewayctl URL       | CLI ``--gateway`` > env    | ``parse_control_``     | ``ControlSettings``       | TOML ``server.listen``/``server.port`` fallback  |
|                      | ``COMPUTEMCP_GATEWAY`` >   | ``settings``           |                           | adds loopback wildcard and IPv6 brackets         |
|                      | TOML ``server``            |                        |                           |                                                  |
+----------------------+----------------------------+------------------------+---------------------------+--------------------------------------------------+
| Gatewayctl token     | CLI ``--token`` > config-  | ``parse_control_``     | ``ControlSettings``       | Bootstrap ``operator.token`` deliberately beats  |
|                      | local ``operator.token`` > | ``settings``           |                           | ambient env; tokens-file plaintext is last       |
|                      | env -> tokens file         |                        |                           |                                                  |
+----------------------+----------------------------+------------------------+---------------------------+--------------------------------------------------+
| Gatewayctl timeout   | subcommand ``--timeout`` > | ``parse_control_``     | ``ControlSettings``       | Config layer passes resolved target margin value |
|                      | global ``--timeout`` >     | ``settings``           |                           | as ``config_timeout``; default ``60.0``          |
|                      | TOML provision + margin >  |                        |                           |                                                  |
|                      | ``60.0``                   |                        |                           |                                                  |
+----------------------+----------------------------+------------------------+---------------------------+--------------------------------------------------+
| Gatewayctl draft dir | CLI ``--state-dir`` > env  | ``parse_control_``     | ``ControlSettings``       | CLI whitespace-only rejected; TOML config-dir    |
|                      | ``COMPUTEMCP_STATE_DIR`` > | ``settings``           |                           | fallback supplied by caller as ``config_state_`` |
|                      | TOML config-dir/state      |                        |                           | ``dir``                                          |
+----------------------+----------------------------+------------------------+---------------------------+--------------------------------------------------+
| Handshake URL        | CLI ``--gateway`` > env    | ``parse_handshake_``   | ``HandshakeSettings``     | Fallback ``http://<--host>:<--port>``; port is   |
|                      | ``COMPUTEMCP_GATEWAY`` >   | ``settings``           |                           | parsed like argparse int with no range check     |
|                      | ``--host``/``--port``      |                        |                           |                                                  |
+----------------------+----------------------------+------------------------+---------------------------+--------------------------------------------------+
| Slurm CLI endpoint   | env only (required)        | ``parse_slurm_cli_``   | ``SlurmCliSettings``      | ``COMPUTEMCP_GATEWAY`` strips trailing ``/``;    |
|                      |                            | ``settings``           |                           | ``COMPUTEMCP_TOKEN`` required, no trim           |
+----------------------+----------------------------+------------------------+---------------------------+--------------------------------------------------+
| Setup answers file   | env only (non-empty)       | ``parse_setup_settings``| ``SetupSettings``        | No existence check or expanduser                |
+----------------------+----------------------------+------------------------+---------------------------+--------------------------------------------------+
| Setup lock timeout   | env                        | ``parse_setup_settings``| ``SetupSettings``         | ``COMPUTEMCP_LOCK_WAIT_SECONDS`` parsed with     |
|                      | ``COMPUTEMCP_LOCK_WAIT_``  |                        |                           | Python float; non-finite/negative rejected,      |
|                      | ``SECONDS`` > default      |                        |                           | zero accepted; default ``10.0``                  |
|                      | ``10.0``                   |                        |                           |                                                  |
+----------------------+----------------------------+------------------------+---------------------------+--------------------------------------------------+

Paths keep the current behaviour: relative and absolute paths are accepted,
``expanduser()`` is not applied, and existence is never checked.  Text errors
are mapped to :class:`BoundaryError` with dotted ``loc`` values naming the
source variable or CLI option, stable type codes and input-free messages.
:func:`parse_text_bool` mirrors ``gateway._query_bool`` exactly (truthy
``1``/``true``/``yes`` case-insensitively, every other string false).
"""

from __future__ import annotations

import ipaddress
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Annotated, Final, NoReturn, TypeAlias, TypeVar

from pydantic import AfterValidator, BaseModel, Field, ValidationError
from pydantic_core import PydanticCustomError

from .base import BoundaryError, FieldIssue, ParsedTextRequest, field_issues

STATE_DIR_ENV: Final[str] = "COMPUTEMCP_STATE_DIR"
GATEWAY_ENV: Final[str] = "COMPUTEMCP_GATEWAY"
TOKEN_ENV: Final[str] = "COMPUTEMCP_TOKEN"
XDG_CONFIG_HOME_ENV: Final[str] = "XDG_CONFIG_HOME"
SSH_USER_ENV: Final[str] = "COMPUTEMCP_SSH_USER"
LOCK_WAIT_ENV: Final[str] = "COMPUTEMCP_LOCK_WAIT_SECONDS"
SETUP_ANSWERS_ENV: Final[str] = "COMPUTEMCP_SETUP_ANSWERS"

# config.py:143-149
DEFAULT_CONFIG_DIR: Final[str] = "computeMCP-gateway"
DEFAULT_CONFIG_NAME: Final[str] = "config.toml"
DEFAULT_TOKEN_NAME: Final[str] = "tokens.toml"
OPERATOR_TOKEN_NAME: Final[str] = "operator.token"

# handshake.py:32-33
DEFAULT_HANDSHAKE_HOST: Final[str] = "host.containers.internal"
DEFAULT_HANDSHAKE_PORT: Final[int] = 2222

# control.py:72-75, config.py:2183-2184
DEFAULT_CONTROL_TIMEOUT: Final[float] = 60.0
DEFAULT_SERVER_LISTEN: Final[str] = "127.0.0.1"
DEFAULT_SERVER_PORT: Final[int] = 2222

# setup.py:101
DEFAULT_LOCK_WAIT_SECONDS: Final[float] = 10.0

# config.py:137
_CONTAINER_USER_RE = re.compile(r"^[a-z_][a-z0-9_-]*$")
_TRUE_TEXT: Final[frozenset[str]] = frozenset({"1", "true", "yes"})

ModelT = TypeVar("ModelT", bound=BaseModel)


def _issue(loc: str, type_: str, msg: str) -> FieldIssue:
    return {"loc": loc, "type": type_, "msg": msg}


def _validate_container_user(value: str) -> str:
    if _CONTAINER_USER_RE.fullmatch(value) is None or value == "root":
        raise PydanticCustomError(
            "invalid_container_user",
            "must match '^[a-z_][a-z0-9_-]*$' and must not be 'root'",
        )
    return value


ContainerUser: TypeAlias = Annotated[
    str, AfterValidator(_validate_container_user)
]
NonEmptyStr: TypeAlias = Annotated[str, Field(min_length=1)]
PositiveTimeout: TypeAlias = Annotated[
    float, Field(gt=0.0, allow_inf_nan=False)
]
NonNegativeTimeout: TypeAlias = Annotated[
    float, Field(ge=0.0, allow_inf_nan=False)
]


class GatewaySettings(ParsedTextRequest):
    """Gateway state location parsed from ``--state-dir``/``COMPUTEMCP_STATE_DIR``."""

    state_dir: Path | None = None


class McpServerSettings(ParsedTextRequest):
    """MCP stdio bridge endpoint parsed from the process environment."""

    gateway_url: NonEmptyStr
    token: NonEmptyStr

    @property
    def url(self) -> str:
        """Source-compatible alias for the configured gateway URL."""
        return self.gateway_url


class ConfigPaths(ParsedTextRequest):
    """Resolved XDG/config default paths without checking the filesystem."""

    config_home: Path
    config_path: Path
    token_path: Path
    operator_token_path: Path

    @property
    def xdg_config_home(self) -> Path:
        return self.config_home

    @property
    def config_dir(self) -> Path:
        return self.config_path.parent


class ContainerUserSettings(ParsedTextRequest):
    """Effective container login account after source precedence is applied."""

    container_user: ContainerUser


class ControlSettings(ParsedTextRequest):
    """Resolved gatewayctl endpoint, token, timeout and draft state settings."""

    gateway_url: str
    token: str
    timeout: PositiveTimeout = DEFAULT_CONTROL_TIMEOUT
    state_dir: Path | None = None


class HandshakeSettings(ParsedTextRequest):
    """Resolved enrollment gateway URL, host and port."""

    gateway_url: str
    host: str
    port: int


class SlurmCliSettings(ParsedTextRequest):
    """Slurm shim endpoint parsed from the process environment."""

    gateway_url: str
    token: NonEmptyStr


class SetupSettings(ParsedTextRequest):
    """Setup-wizard environment settings."""

    answers_file: Path | None = None
    lock_wait_seconds: NonNegativeTimeout = DEFAULT_LOCK_WAIT_SECONDS


def _mapped_issues(
    exc: ValidationError, source_by_field: Mapping[str, str]
) -> list[FieldIssue]:
    issues: list[FieldIssue] = []
    for item in field_issues(exc):
        head, separator, tail = item["loc"].partition(".")
        mapped = source_by_field.get(head, head)
        if separator:
            mapped = f"{mapped}.{tail}"
        issues.append(_issue(mapped, item["type"], item["msg"]))
    return issues


def _validated(
    model: type[ModelT],
    data: Mapping[str, object],
    source_by_field: Mapping[str, str],
    boundary: str,
) -> ModelT:
    try:
        return model.model_validate(dict(data))
    except ValidationError as exc:
        raise BoundaryError(
            boundary, _mapped_issues(exc, source_by_field)
        ) from None


def _parse_float_text(raw: str, *, loc: str, boundary: str) -> float:
    try:
        return float(raw)
    except ValueError:
        raise BoundaryError(
            boundary,
            [_issue(loc, "float_parsing", "Input should be a valid number")],
        ) from None


def _parse_int_text(raw: str, *, loc: str, boundary: str) -> int:
    try:
        return int(raw)
    except ValueError:
        raise BoundaryError(
            boundary,
            [_issue(loc, "int_parsing", "Input should be a valid integer")],
        ) from None


def _raise_issues(boundary: str, issues: list[FieldIssue]) -> NoReturn:
    raise BoundaryError(boundary, issues)


def parse_text_bool(value: str) -> bool:
    """Mirror ``gateway._query_bool`` (gateway.py:13236-13237) exactly.

    ``1``/``true``/``yes`` are true case-insensitively and every other string,
    including empty, whitespace variations and unknown text, is false.  No
    currently modelled env/CLI setting uses a text boolean; this helper keeps
    the existing query grammar for new callers without tightening it.
    """
    return value.lower() in _TRUE_TEXT


def parse_gateway_settings(
    environ: Mapping[str, str],
    *,
    cli_state_dir: str | None = None,
) -> GatewaySettings:
    """Resolve the gateway state dir: CLI > env > TOML-derived fallback (caller).

    ``gateway.py:1063-1065`` treats an empty environment value as unset.  The
    CLI value is an explicit override (argparse ``Path`` semantics map an empty
    string to ``Path('.')``).  No path is expanded or checked and the fallback
    ``<config-dir>/state`` stays in the gateway/config layer.
    """
    state_dir: Path | None
    if cli_state_dir is not None:
        state_dir = Path(cli_state_dir)
    else:
        raw = environ.get(STATE_DIR_ENV)
        state_dir = Path(raw) if raw else None
    return _validated(
        GatewaySettings,
        {"state_dir": state_dir},
        {"state_dir": STATE_DIR_ENV},
        "settings.gateway",
    )


def parse_mcp_server_settings(
    environ: Mapping[str, str],
) -> McpServerSettings:
    """Resolve the MCP bridge endpoint; both variables are required and exact."""
    data: dict[str, object] = {}
    url = environ.get(GATEWAY_ENV)
    if url:
        data["gateway_url"] = url
    token = environ.get(TOKEN_ENV)
    if token:
        data["token"] = token
    return _validated(
        McpServerSettings,
        data,
        {"gateway_url": GATEWAY_ENV, "token": TOKEN_ENV},
        "settings.mcp_server",
    )


def parse_config_paths(
    environ: Mapping[str, str],
    *,
    home_dir: str | Path,
) -> ConfigPaths:
    """Resolve default config/token paths from ``XDG_CONFIG_HOME`` or ``home_dir``.

    ``home_dir`` is supplied explicitly so the parser stays pure: it never calls
    ``Path.home()`` or reads the process environment.  An empty
    ``XDG_CONFIG_HOME`` falls back to ``<home_dir>/.config`` and no tilde
    expansion is performed, matching ``config.py:156-172``.
    """
    xdg = environ.get(XDG_CONFIG_HOME_ENV)
    config_home = Path(xdg) if xdg else Path(home_dir) / ".config"
    config_dir = config_home / DEFAULT_CONFIG_DIR
    return _validated(
        ConfigPaths,
        {
            "config_home": config_home,
            "config_path": config_dir / DEFAULT_CONFIG_NAME,
            "token_path": config_dir / DEFAULT_TOKEN_NAME,
            "operator_token_path": config_dir / OPERATOR_TOKEN_NAME,
        },
        {"config_home": XDG_CONFIG_HOME_ENV},
        "settings.config_paths",
    )


def parse_container_user_settings(
    environ: Mapping[str, str],
    *,
    environment_user: str | None = None,
    target_user: str | None = None,
) -> ContainerUserSettings:
    """Resolve the effective container login account and validate its shape.

    Precedence matches ``config.py:394-429``: queue-local/recipe environment
    value, then target value, then non-empty ``COMPUTEMCP_SSH_USER``, then
    ``ubuntu``.  The environment override is only validated when it is
    actually selected, so an invalid ambient value does not break an explicit
    target/recipe value.
    """
    candidate: str
    source_loc: str
    if environment_user is not None:
        candidate = environment_user
        source_loc = "container_user"
    elif target_user:
        candidate = target_user
        source_loc = "container_user"
    else:
        override = environ.get(SSH_USER_ENV)
        if override:
            candidate = override
            source_loc = SSH_USER_ENV
        else:
            candidate = "ubuntu"
            source_loc = "container_user"
    return _validated(
        ContainerUserSettings,
        {"container_user": candidate},
        {"container_user": source_loc},
        "settings.container_user",
    )


def _control_gateway_url(listen: str, port: int) -> str:
    host = listen
    if host in ("0.0.0.0", "::", ""):
        host = "127.0.0.1"
    try:
        if ipaddress.ip_address(host).version == 6:
            host = f"[{host}]"
    except ValueError:
        pass
    return f"http://{host}:{port}"


def parse_control_settings(
    environ: Mapping[str, str],
    *,
    cli_gateway: str | None = None,
    config_listen: str = DEFAULT_SERVER_LISTEN,
    config_port: int = DEFAULT_SERVER_PORT,
    cli_token: str | None = None,
    operator_token_text: str | None = None,
    tokens_file_token: str | None = None,
    cli_action_timeout: str | None = None,
    cli_timeout: str | None = None,
    config_timeout: float | None = None,
    cli_state_dir: str | None = None,
    config_state_dir: str | Path | None = None,
) -> ControlSettings:
    """Resolve gatewayctl settings with every source layer supplied explicitly.

    ``operator_token_text`` is the raw content of ``<config-dir>/operator.token``
    (stripped here like ``control.py:230``) and ``tokens_file_token`` is the
    plaintext token entry found in the tokens file.  Callers read files; this
    parser stays pure.  The resolved timeout follows ``control.py:279-309``;
    the config layer passes the already-computed target margin value through
    ``config_timeout``.
    """
    gateway_raw = cli_gateway if cli_gateway else environ.get(GATEWAY_ENV)
    if gateway_raw:
        gateway_url = gateway_raw.rstrip("/")
    else:
        gateway_url = _control_gateway_url(config_listen, config_port)

    token: str | None = None
    if cli_token:
        token = cli_token
    elif operator_token_text is not None and operator_token_text.strip():
        token = operator_token_text.strip()
    else:
        env_token = environ.get(TOKEN_ENV)
        if env_token:
            token = env_token
        elif tokens_file_token is not None:
            token = tokens_file_token

    timeout_raw: str | None = None
    timeout_loc = "--timeout"
    timeout_value: object | None = None
    if cli_action_timeout is not None:
        timeout_raw = cli_action_timeout
    elif cli_timeout is not None:
        timeout_raw = cli_timeout
    elif config_timeout is not None:
        timeout_value = config_timeout
        timeout_loc = "provision_timeout"

    if timeout_raw is not None:
        timeout_value = _parse_float_text(
            timeout_raw, loc="--timeout", boundary="settings.control"
        )

    state_dir: Path | None = None
    state_loc = "--state-dir"
    if cli_state_dir is not None:
        if not cli_state_dir.strip():
            _raise_issues(
                "settings.control",
                [
                    _issue(
                        "--state-dir",
                        "value_error",
                        "must be a non-empty value",
                    )
                ],
            )
        state_dir = Path(cli_state_dir)
    else:
        env_state = environ.get(STATE_DIR_ENV)
        if env_state:
            state_dir = Path(env_state)
            state_loc = STATE_DIR_ENV
        elif config_state_dir:
            state_dir = Path(config_state_dir)
            state_loc = "config_state_dir"

    if token is None:
        _raise_issues(
            "settings.control",
            [
                _issue(
                    TOKEN_ENV,
                    "missing",
                    "no usable gateway token is configured",
                )
            ],
        )

    data: dict[str, object] = {
        "gateway_url": gateway_url,
        "token": token,
    }
    if timeout_value is not None:
        data["timeout"] = timeout_value
    if state_dir is not None:
        data["state_dir"] = state_dir
    return _validated(
        ControlSettings,
        data,
        {
            "gateway_url": "--gateway",
            "token": TOKEN_ENV,
            "timeout": timeout_loc,
            "state_dir": state_loc,
        },
        "settings.control",
    )


def parse_handshake_settings(
    environ: Mapping[str, str],
    *,
    cli_gateway: str | None = None,
    cli_host: str | None = None,
    cli_port: str | None = None,
) -> HandshakeSettings:
    """Resolve the handshake gateway URL: CLI > env > host/port fallback."""
    host = DEFAULT_HANDSHAKE_HOST if cli_host is None else cli_host
    port = (
        DEFAULT_HANDSHAKE_PORT
        if cli_port is None
        else _parse_int_text(
            cli_port, loc="--port", boundary="settings.handshake"
        )
    )
    override = cli_gateway if cli_gateway else environ.get(GATEWAY_ENV)
    if override:
        gateway_url = override.rstrip("/")
    else:
        gateway_url = f"http://{host}:{port}"
    return _validated(
        HandshakeSettings,
        {"gateway_url": gateway_url, "host": host, "port": port},
        {
            "gateway_url": "--gateway",
            "host": "--host",
            "port": "--port",
        },
        "settings.handshake",
    )


def parse_slurm_cli_settings(
    environ: Mapping[str, str],
) -> SlurmCliSettings:
    """Resolve the Slurm shim endpoint; both variables are required."""
    data: dict[str, object] = {}
    base = environ.get(GATEWAY_ENV)
    if base:
        data["gateway_url"] = base.rstrip("/")
    token = environ.get(TOKEN_ENV)
    if token:
        data["token"] = token
    return _validated(
        SlurmCliSettings,
        data,
        {"gateway_url": GATEWAY_ENV, "token": TOKEN_ENV},
        "settings.slurm_cli",
    )


def parse_setup_settings(
    environ: Mapping[str, str],
) -> SetupSettings:
    """Resolve setup answers path and lock timeout, preserving setup.py grammar."""
    data: dict[str, object] = {}
    answers = environ.get(SETUP_ANSWERS_ENV)
    if answers:
        data["answers_file"] = Path(answers)
    raw_lock = environ.get(LOCK_WAIT_ENV)
    if raw_lock is not None:
        data["lock_wait_seconds"] = _parse_float_text(
            raw_lock, loc=LOCK_WAIT_ENV, boundary="settings.setup"
        )
    return _validated(
        SetupSettings,
        data,
        {
            "answers_file": SETUP_ANSWERS_ENV,
            "lock_wait_seconds": LOCK_WAIT_ENV,
        },
        "settings.setup",
    )


__all__ = [
    "DEFAULT_CONFIG_DIR",
    "DEFAULT_CONFIG_NAME",
    "DEFAULT_CONTROL_TIMEOUT",
    "DEFAULT_HANDSHAKE_HOST",
    "DEFAULT_HANDSHAKE_PORT",
    "DEFAULT_LOCK_WAIT_SECONDS",
    "DEFAULT_SERVER_LISTEN",
    "DEFAULT_SERVER_PORT",
    "DEFAULT_TOKEN_NAME",
    "GATEWAY_ENV",
    "LOCK_WAIT_ENV",
    "OPERATOR_TOKEN_NAME",
    "SETUP_ANSWERS_ENV",
    "SSH_USER_ENV",
    "STATE_DIR_ENV",
    "TOKEN_ENV",
    "XDG_CONFIG_HOME_ENV",
    "ConfigPaths",
    "ContainerUserSettings",
    "ControlSettings",
    "GatewaySettings",
    "HandshakeSettings",
    "McpServerSettings",
    "SetupSettings",
    "SlurmCliSettings",
    "parse_config_paths",
    "parse_container_user_settings",
    "parse_control_settings",
    "parse_gateway_settings",
    "parse_handshake_settings",
    "parse_mcp_server_settings",
    "parse_setup_settings",
    "parse_slurm_cli_settings",
    "parse_text_bool",
]
