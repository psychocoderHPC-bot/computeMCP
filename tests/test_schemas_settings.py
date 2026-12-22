# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Behaviour tests for the pure environment/CLI settings boundary."""

from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from compute_mcp.schemas.base import BoundaryError, FieldIssue
from compute_mcp.schemas.settings import (
    ConfigPaths,
    ContainerUserSettings,
    GatewaySettings,
    HandshakeSettings,
    McpServerSettings,
    SetupSettings,
    SlurmCliSettings,
    parse_config_paths,
    parse_container_user_settings,
    parse_control_settings,
    parse_gateway_settings,
    parse_handshake_settings,
    parse_mcp_server_settings,
    parse_setup_settings,
    parse_slurm_cli_settings,
    parse_text_bool,
)


def _only_issue(exc: BoundaryError) -> FieldIssue:
    assert len(exc.issues) == 1
    return exc.issues[0]


def test_defaults_with_empty_environment() -> None:
    # gateway.py:1063-1071 has no default state root in the env layer.
    assert parse_gateway_settings({}) == GatewaySettings(state_dir=None)
    # mcp_server.py:712-718 requires both variables and has no defaults.
    with pytest.raises(BoundaryError) as excinfo:
        parse_mcp_server_settings({})
    assert excinfo.value.boundary == "settings.mcp_server"
    assert {issue["loc"] for issue in excinfo.value.issues} == {
        "COMPUTEMCP_GATEWAY",
        "COMPUTEMCP_TOKEN",
    }
    # config.py:143-172 default paths below ~/.config.
    paths = parse_config_paths({}, home_dir="/home/alice")
    assert paths == ConfigPaths(
        config_home=Path("/home/alice/.config"),
        config_path=Path("/home/alice/.config/computeMCP-gateway/config.toml"),
        token_path=Path("/home/alice/.config/computeMCP-gateway/tokens.toml"),
        operator_token_path=Path(
            "/home/alice/.config/computeMCP-gateway/operator.token"
        ),
    )
    # config.py:418-419 container account defaults to ubuntu.
    assert parse_container_user_settings({}) == ContainerUserSettings(
        container_user="ubuntu"
    )
    # control.py:279-309,2183-2184 default URL/timeout, explicit operator token.
    control = parse_control_settings({}, operator_token_text="op-token")
    assert control.gateway_url == "http://127.0.0.1:2222"
    assert control.token == "op-token"
    assert control.timeout == 60.0
    assert control.state_dir is None
    # handshake.py:32-33,43-49 default host/port URL.
    assert parse_handshake_settings({}) == HandshakeSettings(
        gateway_url="http://host.containers.internal:2222",
        host="host.containers.internal",
        port=2222,
    )
    # slurm_cli.py:992-1002 requires both variables and has no defaults.
    with pytest.raises(BoundaryError) as slurm_exc:
        parse_slurm_cli_settings({})
    assert slurm_exc.value.boundary == "settings.slurm_cli"
    assert {issue["loc"] for issue in slurm_exc.value.issues} == {
        "COMPUTEMCP_GATEWAY",
        "COMPUTEMCP_TOKEN",
    }
    # setup.py:101,111-122,427,536-538 defaults and empty answers handling.
    assert parse_setup_settings({}) == SetupSettings(
        answers_file=None, lock_wait_seconds=10.0
    )


def test_env_values_and_cli_override_precedence() -> None:
    env = {"COMPUTEMCP_STATE_DIR": "/env/state"}
    assert parse_gateway_settings(env).state_dir == Path("/env/state")
    assert parse_gateway_settings(
        env, cli_state_dir="/cli/state"
    ).state_dir == Path("/cli/state")

    mcp = parse_mcp_server_settings(
        {
            "COMPUTEMCP_GATEWAY": "http://gw.example:2222/",
            "COMPUTEMCP_TOKEN": "  token with spaces  ",
        }
    )
    # mcp_server.py:712-718 preserves the URL slash and does not trim.
    assert mcp.gateway_url == "http://gw.example:2222/"
    assert mcp.url == mcp.gateway_url
    assert mcp.token == "  token with spaces  "

    assert parse_slurm_cli_settings(
        {
            "COMPUTEMCP_GATEWAY": "http://gw.example:2222///",
            "COMPUTEMCP_TOKEN": "tok",
        }
    ) == SlurmCliSettings(
        gateway_url="http://gw.example:2222", token="tok"
    )


def test_handshake_precedence_and_fallback() -> None:
    env = {"COMPUTEMCP_GATEWAY": "http://env:1/"}
    assert parse_handshake_settings(env).gateway_url == "http://env:1"
    assert parse_handshake_settings(
        env, cli_gateway="http://cli:2/"
    ).gateway_url == "http://cli:2"
    # handshake.py:43-49 falls back to the CLI host/port defaults.
    parsed = parse_handshake_settings(
        {}, cli_host="gw.example", cli_port="2223"
    )
    assert parsed.host == "gw.example"
    assert parsed.port == 2223
    assert parsed.gateway_url == "http://gw.example:2223"


def test_control_url_token_timeout_and_state_precedence() -> None:
    env = {
        "COMPUTEMCP_GATEWAY": "http://env:1/",
        "COMPUTEMCP_TOKEN": "env-token",
        "COMPUTEMCP_STATE_DIR": "/env/state",
    }
    # control.py:201-215 CLI URL beats env; wildcard/IPv6 config fallbacks.
    assert parse_control_settings(
        env, cli_gateway="http://cli:2/", operator_token_text="op"
    ).gateway_url == "http://cli:2"
    wildcard = parse_control_settings(
        {},
        operator_token_text="op",
        config_listen="0.0.0.0",
        config_port=9999,
    )
    assert wildcard.gateway_url == "http://127.0.0.1:9999"
    ipv6 = parse_control_settings(
        {}, operator_token_text="op", config_listen="::1"
    )
    assert ipv6.gateway_url == "http://[::1]:2222"
    assert parse_control_settings(
        {}, operator_token_text="op", config_listen="::"
    ).gateway_url == "http://127.0.0.1:2222"
    # control.py:218-237 token order: CLI > operator file > env > tokens file.
    assert parse_control_settings(
        env,
        operator_token_text="  op-token\n ",
        tokens_file_token="file-token",
    ).token == "op-token"
    assert parse_control_settings(
        env, cli_token="", tokens_file_token="file-token"
    ).token == "env-token"
    assert parse_control_settings(
        {"COMPUTEMCP_GATEWAY": "http://env:1"},
        tokens_file_token="file-token",
    ).token == "file-token"
    # control.py:279-309 timeout order: action > global > config > default.
    assert parse_control_settings(
        {},
        operator_token_text="op",
        cli_timeout="5",
        config_timeout=30.0,
    ).timeout == 5.0
    assert parse_control_settings(
        {},
        operator_token_text="op",
        cli_action_timeout="2.5",
        cli_timeout="5",
    ).timeout == 2.5
    assert parse_control_settings(
        {}, operator_token_text="op", config_timeout=30.0
    ).timeout == 30.0
    # control.py:3070-3079 draft state: CLI > env > config, CLI non-empty check.
    assert parse_control_settings(
        env, operator_token_text="op"
    ).state_dir == Path("/env/state")
    assert parse_control_settings(
        env,
        operator_token_text="op",
        cli_state_dir="/cli/state",
        config_state_dir="/config/state",
    ).state_dir == Path("/cli/state")
    assert parse_control_settings(
        {}, operator_token_text="op", config_state_dir="/config/state"
    ).state_dir == Path("/config/state")


def test_empty_string_semantics() -> None:
    # gateway.py:1064 `if env:` treats empty env as unset.
    assert parse_gateway_settings({"COMPUTEMCP_STATE_DIR": ""}).state_dir is None
    # argparse type=Path maps an explicit empty CLI value to Path('.').
    assert parse_gateway_settings({}, cli_state_dir="").state_dir == Path(".")
    assert parse_config_paths(
        {"XDG_CONFIG_HOME": ""}, home_dir="/home/alice"
    ).config_home == Path("/home/alice/.config")
    # mcp_server.py:714-717 treats empty exactly like absent.
    with pytest.raises(BoundaryError) as excinfo:
        parse_mcp_server_settings(
            {"COMPUTEMCP_GATEWAY": "", "COMPUTEMCP_TOKEN": "tok"}
        )
    assert _only_issue(excinfo.value)["loc"] == "COMPUTEMCP_GATEWAY"
    # handshake.py:44-48 uses truthiness for both CLI and env overrides.
    assert parse_handshake_settings(
        {"COMPUTEMCP_GATEWAY": ""}, cli_gateway=""
    ).gateway_url == "http://host.containers.internal:2222"
    # control.py:204,3073 uses truthiness; empty env falls through.
    control = parse_control_settings(
        {"COMPUTEMCP_GATEWAY": "", "COMPUTEMCP_TOKEN": ""},
        operator_token_text="op",
        tokens_file_token="file-token",
    )
    assert control.gateway_url == "http://127.0.0.1:2222"
    assert control.token == "op"
    # config.py:418-419 empty SSH user override is ignored.
    assert parse_container_user_settings(
        {"COMPUTEMCP_SSH_USER": ""}
    ).container_user == "ubuntu"
    # setup.py:536-538 empty answers path is ignored.
    assert parse_setup_settings(
        {"COMPUTEMCP_SETUP_ANSWERS": ""}
    ).answers_file is None
    # setup.py:113-119 raw empty lock timeout is not None -> float('') fails.
    with pytest.raises(BoundaryError) as lock_exc:
        parse_setup_settings({"COMPUTEMCP_LOCK_WAIT_SECONDS": ""})
    lock_issue = _only_issue(lock_exc.value)
    assert lock_issue["loc"] == "COMPUTEMCP_LOCK_WAIT_SECONDS"
    assert lock_issue["type"] == "float_parsing"
    assert lock_issue["msg"] == "Input should be a valid number"
    # slurm_cli.py:994-1001 treats empty as unset.
    with pytest.raises(BoundaryError) as slurm_exc:
        parse_slurm_cli_settings(
            {"COMPUTEMCP_GATEWAY": "", "COMPUTEMCP_TOKEN": ""}
        )
    assert len(slurm_exc.value.issues) == 2


def test_whitespace_and_tilde_are_not_stripped_or_expanded() -> None:
    state = parse_gateway_settings(
        {"COMPUTEMCP_STATE_DIR": "  /state with spaces  "}
    ).state_dir
    assert state is not None
    assert state == Path("  /state with spaces  ")
    assert str(state) == "  /state with spaces  "
    assert parse_gateway_settings(
        {"COMPUTEMCP_STATE_DIR": "~/state"}
    ).state_dir == Path("~/state")
    assert parse_config_paths(
        {"XDG_CONFIG_HOME": "~/cfg"}, home_dir="/home/alice"
    ).config_home == Path("~/cfg")
    assert parse_config_paths(
        {"XDG_CONFIG_HOME": " /tmp/cfg "}, home_dir="/home/alice"
    ).config_home == Path(" /tmp/cfg ")
    # No environment path trims; Python float() itself accepts surrounding spaces.
    assert parse_setup_settings(
        {"COMPUTEMCP_LOCK_WAIT_SECONDS": " 0.5 "}
    ).lock_wait_seconds == 0.5
    assert parse_handshake_settings(
        {"COMPUTEMCP_GATEWAY": " http://gw/ "}
    ).gateway_url == " http://gw/ "
    with pytest.raises(BoundaryError) as excinfo:
        parse_container_user_settings({"COMPUTEMCP_SSH_USER": " dev "})
    assert _only_issue(excinfo.value)["type"] == "invalid_container_user"


def test_text_conversions_boolean_integer_float() -> None:
    # gateway.py:13236-13237: `.lower() in ("1", "true", "yes")`; every other
    # string (including whitespace variants) is accepted and yields False.
    for value in ("1", "true", "TRUE", "True", "yes", "YES", "Yes", "TrUe"):
        assert parse_text_bool(value) is True
    for value in (
        "0",
        "false",
        "FALSE",
        "False",
        "no",
        "NO",
        "",
        "TRUE ",
        " true",
        "true\n",
        " yes ",
        "1 ",
        "2",
        "off",
        "maybe",
        "garbage",
    ):
        assert parse_text_bool(value) is False
    # int() grammar matches argparse type=int (whitespace, sign, leading zeros).
    assert parse_handshake_settings(
        {}, cli_port=" 2223 "
    ).port == 2223
    assert parse_handshake_settings({}, cli_port="+2223").port == 2223
    assert parse_handshake_settings({}, cli_port="02223").port == 2223
    with pytest.raises(BoundaryError) as port_exc:
        parse_handshake_settings({}, cli_port="22x")
    port_issue = _only_issue(port_exc.value)
    assert port_issue["loc"] == "--port"
    assert port_issue["type"] == "int_parsing"
    assert port_issue["msg"] == "Input should be a valid integer"
    # float() grammar matches setup.py:115 exactly (exponent, whitespace).
    assert parse_setup_settings(
        {"COMPUTEMCP_LOCK_WAIT_SECONDS": "1e1"}
    ).lock_wait_seconds == 10.0
    assert parse_setup_settings(
        {"COMPUTEMCP_LOCK_WAIT_SECONDS": "+.5"}
    ).lock_wait_seconds == 0.5


def test_numeric_bounds_and_compatibility() -> None:
    # setup.py:111-122 rejects non-finite and negative, but accepts zero.
    assert parse_setup_settings(
        {"COMPUTEMCP_LOCK_WAIT_SECONDS": "0"}
    ).lock_wait_seconds == 0.0
    for raw, code in (("nan", "finite_number"), ("inf", "finite_number")):
        with pytest.raises(BoundaryError) as excinfo:
            parse_setup_settings({"COMPUTEMCP_LOCK_WAIT_SECONDS": raw})
        assert _only_issue(excinfo.value)["type"] == code
    with pytest.raises(BoundaryError) as negative:
        parse_setup_settings({"COMPUTEMCP_LOCK_WAIT_SECONDS": "-0.01"})
    assert _only_issue(negative.value)["loc"] == "COMPUTEMCP_LOCK_WAIT_SECONDS"
    assert _only_issue(negative.value)["type"] == "greater_than_equal"
    # control.py:267-276 rejects non-finite and <= 0 timeouts.
    for raw in ("0", "-1"):
        with pytest.raises(BoundaryError) as excinfo:
            parse_control_settings(
                {}, operator_token_text="op", cli_timeout=raw
            )
        assert _only_issue(excinfo.value)["loc"] == "--timeout"
        assert _only_issue(excinfo.value)["type"] == "greater_than"
    for raw in ("nan", "inf"):
        with pytest.raises(BoundaryError) as excinfo:
            parse_control_settings(
                {}, operator_token_text="op", cli_timeout=raw
            )
        assert _only_issue(excinfo.value)["type"] == "finite_number"
    # Action timeout wins and is validated; it does not fall back to global.
    with pytest.raises(BoundaryError) as action_exc:
        parse_control_settings(
            {},
            operator_token_text="op",
            cli_action_timeout="0",
            cli_timeout="5",
        )
    assert _only_issue(action_exc.value)["loc"] == "--timeout"
    # handshake.py:259 argparse type=int has no range check: preserve 0/negative.
    assert parse_handshake_settings({}, cli_port="0").port == 0
    assert parse_handshake_settings({}, cli_port="-1").port == -1


def test_unknown_process_env_keys_are_ignored() -> None:
    base = {
        "PATH": "/usr/bin",
        "HOME": "/home/alice",
        "COMPUTEMCP_UNRELATED": "ignored",
        "PYTHONPATH": "/opt/python",
    }
    assert parse_gateway_settings(
        {**base, "COMPUTEMCP_STATE_DIR": "/state"}
    ) == GatewaySettings(state_dir=Path("/state"))
    assert parse_setup_settings(base) == SetupSettings(
        answers_file=None, lock_wait_seconds=10.0
    )
    assert parse_mcp_server_settings(
        {
            **base,
            "COMPUTEMCP_GATEWAY": "http://gw:1",
            "COMPUTEMCP_TOKEN": "tok",
        }
    ) == McpServerSettings(gateway_url="http://gw:1", token="tok")


def test_unknown_model_fields_are_rejected() -> None:
    with pytest.raises(ValidationError) as excinfo:
        GatewaySettings.model_validate(
            {"state_dir": "/state", "unexpected": "value"}
        )
    assert excinfo.value.errors()[0]["type"] == "extra_forbidden"
    with pytest.raises(ValidationError) as setup_exc:
        SetupSettings.model_validate({"lock_wait_seconds": 1.0, "extra": 1})
    assert setup_exc.value.errors()[0]["type"] == "extra_forbidden"


def test_paths_are_not_checked_or_created() -> None:
    # /proc is not writable for creating this path and the path does not exist.
    probe = Path("/proc/computemcp-state-dir-does-not-exist")
    parsed = parse_gateway_settings(
        {"COMPUTEMCP_STATE_DIR": str(probe)}
    )
    assert parsed.state_dir == probe
    assert not probe.exists()
    paths = parse_config_paths(
        {"XDG_CONFIG_HOME": "/proc/computemcp-config-does-not-exist"},
        home_dir="/home/alice",
    )
    assert paths.config_path.parent.parent == Path(
        "/proc/computemcp-config-does-not-exist"
    )
    assert not paths.config_home.exists()
    answers = parse_setup_settings(
        {"COMPUTEMCP_SETUP_ANSWERS": "/proc/missing-answers.toml"}
    )
    assert answers.answers_file == Path("/proc/missing-answers.toml")


def test_secrets_never_appear_in_issue_messages() -> None:
    secret = "sk-live-SECRET-VALUE-9f3c"
    with pytest.raises(BoundaryError) as excinfo:
        parse_setup_settings({"COMPUTEMCP_LOCK_WAIT_SECONDS": secret})
    assert excinfo.value.issues
    assert all(secret not in issue["msg"] for issue in excinfo.value.issues)
    with pytest.raises(BoundaryError) as control_exc:
        parse_control_settings(
            {}, operator_token_text="op", cli_timeout=secret
        )
    assert all(
        secret not in issue["msg"] for issue in control_exc.value.issues
    )


def test_parsers_are_pure_and_do_not_mutate_input() -> None:
    env: dict[str, str] = {
        "COMPUTEMCP_STATE_DIR": "/srv/state",
        "PATH": "/usr/bin",
        "HOME": "/home/alice",
    }
    snapshot = dict(env)
    first = parse_gateway_settings(env)
    second = parse_gateway_settings(env)
    assert first == second
    assert first.state_dir == Path("/srv/state")
    assert env == snapshot

    setup_env: dict[str, str] = {
        "COMPUTEMCP_LOCK_WAIT_SECONDS": "0.5",
        "COMPUTEMCP_SETUP_ANSWERS": "/answers.toml",
    }
    setup_snapshot = dict(setup_env)
    assert parse_setup_settings(setup_env) == parse_setup_settings(setup_env)
    assert setup_env == setup_snapshot


def test_container_user_precedence_skips_invalid_unused_env() -> None:
    settings = parse_container_user_settings(
        {"COMPUTEMCP_SSH_USER": "root"},
        target_user="developer",
    )
    assert settings.container_user == "developer"
    assert parse_container_user_settings(
        {"COMPUTEMCP_SSH_USER": "siteagent"},
        environment_user="runner",
        target_user="developer",
    ).container_user == "runner"
    assert parse_container_user_settings(
        {"COMPUTEMCP_SSH_USER": "siteagent"}, target_user="developer"
    ).container_user == "developer"
    assert parse_container_user_settings(
        {"COMPUTEMCP_SSH_USER": "siteagent"}
    ).container_user == "siteagent"
    with pytest.raises(BoundaryError) as env_exc:
        parse_container_user_settings({"COMPUTEMCP_SSH_USER": "root"})
    issue = _only_issue(env_exc.value)
    assert issue["loc"] == "COMPUTEMCP_SSH_USER"
    assert issue["type"] == "invalid_container_user"
    with pytest.raises(BoundaryError) as target_exc:
        parse_container_user_settings(
            {"COMPUTEMCP_SSH_USER": "siteagent"},
            target_user="1bad",
        )
    assert _only_issue(target_exc.value)["loc"] == "container_user"


def test_cli_gateway_truthy_rstrip_preserves_compat() -> None:
    # control.py:203 `rstrip('/')` can produce an empty base for a slash-only
    # override; preserve the accepted text and compatibility behaviour.
    parsed = parse_control_settings(
        {}, cli_gateway="///", operator_token_text="op"
    )
    assert parsed.gateway_url == ""
    slurm = parse_slurm_cli_settings(
        {"COMPUTEMCP_GATEWAY": "///", "COMPUTEMCP_TOKEN": "tok"}
    )
    assert slurm.gateway_url == ""
