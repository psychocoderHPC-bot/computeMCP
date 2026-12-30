# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
import textwrap
import tomllib
from pathlib import Path

import pytest

from compute_mcp.config import (
    MAX_POLICY_COUNT,
    MAX_POLICY_MEMORY_MIB,
    BundleConfig,
    ConfigError,
    ContainerConfig,
    SlurmConfig,
    SlurmStageConfig,
    TargetConfig,
    TransportConfig,
    container_login_user,
    load_config,
    load_tokens,
    parse_config,
    parse_duration_minutes_exact,
    parse_memory_mib_exact,
    validate_literal_name,
    validate_target_name,
)


def base_raw(**target_overrides):
    target = {
        "ssh_targets": ["hal"],
        "remote_host": "127.0.0.1",
        "remote_port": 2222,
        "user": "agent",
        "host_key_sha256": "SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    }
    target.update(target_overrides)
    if "native_access" not in target and not any(
        key in target for key in ("container", "bundle", "provision_command")
    ):
        if any(key in target for key in ("node", "allocation", "slurm")):
            # Slurm/allocation fixtures need a container; they cannot opt in
            # to native host access.
            target["container"] = {
                "runtime": "apptainer",
                "storage-root": "/scratch/agent/computemcp",
                "image": "docker://ubuntu:24.04",
            }
        else:
            target["native_access"] = True
    return {
        "config-version": 2,
        "server": {"listen": "127.0.0.1", "port": 2222},
        "auth": {},
        "clients": {
            "alpaka": {
                "token": "secret",
                "access": {"hal": {"max-jobs": 1}},
            }
        },
        "targets": {"hal": target},
    }


def test_valid_config_parses():
    cfg = parse_config(base_raw())
    assert cfg.server.port == 2222
    assert "hal" in cfg.targets
    assert cfg.targets["hal"].transport.kind == "tunnel"
    assert cfg.targets["hal"].transport.ssh_targets == ("hal",)
    assert cfg.clients["alpaka"].may_access("hal")
    assert not cfg.clients["alpaka"].allow_all


def test_v2_explicit_admin_flag_parsing_and_bool():
    raw = base_raw()
    raw["clients"]["wild"] = {
        "token": "wild",
        "access": {"hal": {"max-jobs": 1}},
    }
    cfg = parse_config(raw)
    wild = cfg.clients["wild"]
    assert wild.allow_all is False
    assert wild.admin is False
    assert wild.may_access("hal") is True
    assert wild.config_version == 2

    raw = base_raw()
    raw["clients"]["operator"] = {
        "token": "operator",
        "access": {},
        "admin": True,
    }
    raw["clients"]["scoped"] = {
        "token": "scoped",
        "access": {"hal": {"max-jobs": 1}},
        "admin": True,
    }
    cfg = parse_config(raw)
    assert cfg.clients["operator"].admin is True
    assert cfg.clients["scoped"].admin is True
    assert cfg.clients["scoped"].allow_all is False
    # Explicit admin grants target access regardless of explicit access entries.
    assert cfg.clients["scoped"].may_access("missing") is True
    assert set(cfg.clients["scoped"].slurm_policy.access) == {"hal"}
    assert cfg.clients["operator"].config_version == 2

    for bad in ("true", 1, 0, [], None):
        bad_raw = base_raw()
        bad_raw["clients"]["alpaka"]["admin"] = bad
        with pytest.raises(ConfigError, match="admin must be true or false"):
            parse_config(bad_raw)

    # Versionless v1 wildcard ACL syntax is rejected.
    legacy = base_raw()
    legacy.pop("config-version")
    legacy["clients"] = {"alpaka": {"token": "secret", "targets": ["hal"]}}
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(legacy)


def test_v2_reserved_operator_client_requires_explicit_admin():
    for admin in (None, False):
        raw = base_raw()
        entry = {"token": "operator-token", "access": {}}
        if admin is not None:
            entry["admin"] = admin
        raw["clients"]["operator"] = entry
        with pytest.raises(ConfigError, match="reserved operator client id"):
            parse_config(raw)

    raw = base_raw()
    raw["clients"]["operator"] = {
        "token": "operator-token",
        "access": {},
        "admin": True,
    }
    raw["clients"]["operator-lookalike"] = {
        "token": "lookalike-token",
        "access": {"hal": {"max-jobs": 1}},
    }
    cfg = parse_config(raw)
    assert cfg.clients["operator"].admin is True
    assert cfg.clients["operator-lookalike"].admin is False
    assert cfg.clients["operator-lookalike"].may_access("hal") is True


def test_v2_admin_only_client_uses_v2_accessors():
    from compute_mcp.auth import Authenticator, is_v2_client_config

    raw = base_raw()
    raw["clients"] = {
        "operator": {"token": "operator-token", "access": {}, "admin": True}
    }
    cfg = parse_config(raw)
    operator = cfg.clients["operator"]
    assert operator.admin is True
    assert operator.config_version == 2
    assert is_v2_client_config(operator) is True
    client = Authenticator(cfg.clients).authenticate_bearer(
        "Bearer operator-token"
    )
    assert client.config_version == 2
    assert client.is_admin is True
    assert client.may_access("hal") is True
    assert client.job_limit("hal") == 2147483647

def test_empty_ssh_targets_rejected_for_tunnel():
    raw = base_raw(ssh_targets=[])
    with pytest.raises(ConfigError):
        parse_config(raw)


def test_explicit_tunnel_without_routes_rejected():
    raw = base_raw(transport="tunnel", ssh_targets=[])
    with pytest.raises(ConfigError):
        parse_config(raw)


def test_direct_transport_allowed_without_routes():
    raw = base_raw(transport="direct", ssh_targets=[])
    cfg = parse_config(raw)
    assert cfg.targets["hal"].transport.kind == "direct"


def test_connect_mode_defaults_to_shared():
    cfg = parse_config(base_raw())
    assert cfg.targets["hal"].connect_mode == "shared"


def test_connect_mode_dedicated_accepted():
    cfg = parse_config(base_raw(connect_mode="dedicated"))
    assert cfg.targets["hal"].connect_mode == "dedicated"


def test_invalid_connect_mode_rejected():
    with pytest.raises(ConfigError):
        parse_config(base_raw(connect_mode="everyone"))


def test_job_transport_defaults_to_direct_and_accepts_mux():
    assert parse_config(base_raw()).targets["hal"].job_transport == "direct"
    assert (
        parse_config(base_raw(job_transport="mux")).targets["hal"].job_transport
        == "mux"
    )
    # Direct transport targets use the direct default and need no route.
    assert (
        parse_config(base_raw(transport="direct", ssh_targets=[]))
        .targets["hal"]
        .job_transport
        == "direct"
    )


def test_invalid_job_transport_rejected():
    with pytest.raises(ConfigError, match="job_transport"):
        parse_config(base_raw(job_transport="relay"))
    with pytest.raises(ConfigError, match="job_transport"):
        parse_config(base_raw(transport="direct", ssh_targets=[], job_transport="mux"))


def test_interactive_auth_default_and_true():
    assert parse_config(base_raw()).targets["hal"].interactive_auth is False
    assert parse_config(base_raw(interactive_auth=True)).targets["hal"].interactive_auth is True


def test_route_control_default_client_and_operator_values():
    assert parse_config(base_raw()).targets["hal"].route_control == "client"
    assert (
        parse_config(base_raw(route_control="operator"))
        .targets["hal"]
        .route_control
        == "operator"
    )
    with pytest.raises(ConfigError, match="route_control"):
        parse_config(base_raw(route_control="admin"))
    with pytest.raises(ConfigError, match="route_control"):
        parse_config(base_raw(route_control=1))


def test_sharing_default_and_values():
    assert parse_config(base_raw()).targets["hal"].sharing == "unknown"
    assert parse_config(base_raw(sharing="exclusive")).targets["hal"].sharing == "exclusive"
    assert parse_config(base_raw(sharing="shared")).targets["hal"].sharing == "shared"


def test_invalid_sharing_rejected():
    with pytest.raises(ConfigError):
        parse_config(base_raw(sharing="sometimes"))


def test_node_info_default_is_empty():
    assert parse_config(base_raw()).targets["hal"].node_info == ()


def test_node_info_parsed():
    cfg = parse_config(base_raw(node_info=["GPU nvidia", "x86 CPU"]))
    assert cfg.targets["hal"].node_info == ("GPU nvidia", "x86 CPU")


def test_node_info_bare_string_rejected():
    with pytest.raises(ConfigError):
        parse_config(base_raw(node_info="GPU"))


def test_node_info_non_string_entry_rejected():
    with pytest.raises(ConfigError):
        parse_config(base_raw(node_info=["GPU", 3]))


def _direct_target(**overrides):
    kwargs = dict(
        name="hal",
        user="agent",
        transport=TransportConfig(kind="direct", remote_host="127.0.0.1", remote_port=2222),
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    kwargs.update(overrides)
    return TargetConfig(**kwargs)


def test_node_info_direct_bare_string_rejected():
    with pytest.raises(ConfigError):
        _direct_target(node_info="GPU")


def test_node_info_direct_list_normalized_to_tuple_and_hashable():
    target = _direct_target(node_info=["GPU nvidia", "x86 CPU"])
    assert target.node_info == ("GPU nvidia", "x86 CPU")
    assert isinstance(target.node_info, tuple)
    assert hash(target) is not None


def test_agent_default_is_empty():
    assert parse_config(base_raw()).targets["hal"].agent == ()


def test_agent_inline_tables_parsed_to_tuple_of_pairs():
    raw = base_raw(
        agent=[
            {"agent": "opencode", "model": "GWen 3.5"},
            {"agent": "codex", "model": "Sole"},
        ]
    )
    assert parse_config(raw).targets["hal"].agent == (
        ("opencode", "GWen 3.5"),
        ("codex", "Sole"),
    )


def test_agent_spaces_preserved():
    raw = base_raw(agent=[{"agent": "my agent", "model": "big model v2"}])
    assert parse_config(raw).targets["hal"].agent == (("my agent", "big model v2"),)


def test_agent_non_list_rejected():
    with pytest.raises(ConfigError):
        parse_config(base_raw(agent="opencode"))


def test_agent_bare_string_entry_rejected():
    with pytest.raises(ConfigError):
        parse_config(base_raw(agent=["opencode@GWen 3.5"]))


def test_agent_unknown_key_rejected():
    with pytest.raises(ConfigError):
        parse_config(base_raw(agent=[{"agent": "opencode", "model": "x", "extra": "y"}]))


def test_agent_missing_agent_key_rejected():
    with pytest.raises(ConfigError):
        parse_config(base_raw(agent=[{"model": "GWen 3.5"}]))


def test_agent_missing_model_key_rejected():
    with pytest.raises(ConfigError):
        parse_config(base_raw(agent=[{"agent": "opencode"}]))


def test_agent_empty_string_value_rejected():
    with pytest.raises(ConfigError):
        parse_config(base_raw(agent=[{"agent": "", "model": "GWen 3.5"}]))


def test_agent_non_string_value_rejected():
    with pytest.raises(ConfigError):
        parse_config(base_raw(agent=[{"agent": "opencode", "model": 3}]))


def test_agent_empty_model_value_rejected():
    with pytest.raises(ConfigError):
        parse_config(base_raw(agent=[{"agent": "opencode", "model": ""}]))


def test_agent_non_string_agent_value_rejected():
    with pytest.raises(ConfigError):
        parse_config(base_raw(agent=[{"agent": 3, "model": "x"}]))


def test_agent_normalized_tuple_entry_accepted():
    raw = base_raw(agent=[("opencode", "GWen 3.5")])
    assert parse_config(raw).targets["hal"].agent == (("opencode", "GWen 3.5"),)


def test_agent_two_element_array_entry_rejected():
    with pytest.raises(ConfigError):
        parse_config(base_raw(agent=[["a", "b"]]))


def test_agent_direct_normalized_to_tuple_and_hashable():
    target = _direct_target(
        agent=[("opencode", "GWen 3.5"), ("codex", "Sole")],
    )
    assert target.agent == (("opencode", "GWen 3.5"), ("codex", "Sole"))
    assert isinstance(target.agent, tuple)
    assert hash(target) is not None


def test_agent_direct_dict_normalized_to_tuple_and_hashable():
    target = _direct_target(agent=[{"agent": "opencode", "model": "GWen 3.5"}])
    assert target.agent == (("opencode", "GWen 3.5"),)
    assert hash(target) is not None


def test_proxy_jump_parsed_for_tunnel():
    cfg = parse_config(base_raw(proxy_jump="rosi5"))
    assert cfg.targets["hal"].transport.proxy_jump == "rosi5"


def test_proxy_jump_rejected_for_direct():
    raw = base_raw(transport="direct", ssh_targets=[], proxy_jump="rosi5")
    with pytest.raises(ConfigError):
        parse_config(raw)


def test_provision_command_parsed():
    cfg = parse_config(base_raw(provision_command=["/bin/prov.sh", "--x"]))
    assert cfg.targets["hal"].provision_command == ("/bin/prov.sh", "--x")


def test_provision_command_rejected_for_direct():
    raw = base_raw(transport="direct", ssh_targets=[], provision_command=["/bin/x"])
    with pytest.raises(ConfigError):
        parse_config(raw)


def test_close_command_parsed_with_timeout():
    cfg = parse_config(
        base_raw(close_command=["scancel", "--name", "job"], close_command_timeout=45)
    )
    t = cfg.targets["hal"]
    assert t.close_command == ("scancel", "--name", "job")
    assert t.close_command_timeout == 45.0


def test_close_command_defaults_empty_and_timeout_120():
    t = parse_config(base_raw()).targets["hal"]
    assert t.close_command == ()
    assert t.close_command_timeout == 120.0


def test_close_command_rejected_for_direct():
    raw = base_raw(transport="direct", ssh_targets=[], close_command=["scancel"])
    with pytest.raises(ConfigError, match="close_command requires tunnel transport"):
        parse_config(raw)


def test_connect_command_parsed():
    cfg = parse_config(base_raw(connect_command=["/bin/up.sh"], connect_command_timeout=30))
    t = cfg.targets["hal"]
    assert t.connect_command == ("/bin/up.sh",)
    assert t.connect_command_timeout == 30.0
    assert t.connect_command_mode == "on_failure"


def test_connect_command_mode_always():
    cfg = parse_config(base_raw(connect_command=["/bin/up.sh"], connect_command_mode="always"))
    assert cfg.targets["hal"].connect_command_mode == "always"


def test_bad_connect_command_mode_rejected():
    raw = base_raw(connect_command=["/bin/x"], connect_command_mode="sometimes")
    with pytest.raises(ConfigError):
        parse_config(raw)


def test_connect_command_rejected_for_direct():
    raw = base_raw(transport="direct", ssh_targets=[], connect_command=["/bin/x"])
    with pytest.raises(ConfigError):
        parse_config(raw)


def test_invalid_target_name_rejected():
    raw = base_raw()
    raw["targets"]["bad name!"] = raw["targets"].pop("hal")
    raw["clients"]["alpaka"]["targets"] = ["bad name!"]
    with pytest.raises(ConfigError):
        parse_config(raw)


def test_container_user_defaults_to_none():
    cfg = parse_config(base_raw())
    assert cfg.targets["hal"].container_user is None


def test_container_login_user_defaults_to_ubuntu(monkeypatch):
    monkeypatch.delenv("COMPUTEMCP_SSH_USER", raising=False)
    cfg = parse_config(base_raw())
    assert container_login_user(cfg.targets["hal"]) == "ubuntu"


def test_container_login_user_honors_explicit_and_env(monkeypatch):
    explicit = parse_config(base_raw(container_user="dev")).targets["hal"]
    assert container_login_user(explicit) == "dev"
    # An explicit value wins even when the env override is set.
    monkeypatch.setenv("COMPUTEMCP_SSH_USER", "siteagent")
    assert container_login_user(explicit) == "dev"
    # With no explicit value the env override is honored over the default.
    default = parse_config(base_raw()).targets["hal"]
    assert container_login_user(default) == "siteagent"


def test_container_user_parsed():
    cfg = parse_config(base_raw(container_user="dev"))
    assert cfg.targets["hal"].container_user == "dev"


@pytest.mark.parametrize("bad", ["", "root", "Root", "1bad", "bad name", "a/b", "A"])
def test_container_user_invalid_rejected(bad):
    with pytest.raises(ConfigError):
        parse_config(base_raw(container_user=bad))


def test_container_user_direct_default_none():
    target = TargetConfig(
        name="h",
        user="rwidera",
        transport=TransportConfig(kind="direct", remote_host="127.0.0.1", remote_port=1),
    )
    assert target.container_user is None


def test_unknown_client_access_target_rejected():
    raw = base_raw()
    raw["clients"]["alpaka"]["access"] = {"does-not-exist": {"max-jobs": 1}}
    with pytest.raises(ConfigError):
        parse_config(raw)


def test_bad_host_key_fingerprint_rejected():
    raw = base_raw(host_key_sha256="not-a-fingerprint")
    with pytest.raises(ConfigError):
        parse_config(raw)


def test_host_key_check_defaults_off():
    cfg = parse_config(base_raw())
    assert cfg.targets["hal"].host_key_check == "off"


def test_host_key_check_off_without_pin_is_valid():
    raw = base_raw()
    target = raw["targets"]["hal"]
    target.pop("host_key_sha256")
    target["host_key_check"] = "off"
    cfg = parse_config(raw)
    assert cfg.targets["hal"].host_key_check == "off"
    assert cfg.targets["hal"].host_key_sha256 is None


def test_bad_host_key_check_rejected():
    raw = base_raw(host_key_check="maybe")
    with pytest.raises(ConfigError):
        parse_config(raw)


def test_client_requires_credentials():
    raw = base_raw()
    raw["clients"] = {"alpaka": {"access": {"hal": {"max-jobs": 1}}}}
    with pytest.raises(ConfigError):
        parse_config(raw)


def test_duplicate_inline_tokens_rejected():
    raw = base_raw()
    raw["clients"] = {
        "a": {"token": "SAME", "access": {"hal": {"max-jobs": 1}}},
        "b": {"token": "SAME", "access": {}},
    }
    with pytest.raises(ConfigError) as excinfo:
        parse_config(raw)
    msg = str(excinfo.value)
    assert "'a'" in msg and "'b'" in msg
    assert "unique token" in msg


def test_inline_and_tokens_file_duplicate_rejected(tmp_path):
    from compute_mcp.auth import hash_token

    tokens = tmp_path / "tokens.toml"
    tokens.write_text(f'[tokens]\nb = "{hash_token("SAME")}"\n')
    raw = base_raw()
    raw["clients"] = {
        "a": {"token": "SAME", "access": {"hal": {"max-jobs": 1}}},
        "b": {"access": {}},
    }
    with pytest.raises(ConfigError) as excinfo:
        parse_config(raw, token_file=str(tokens))
    msg = str(excinfo.value)
    assert "'a'" in msg and "'b'" in msg
    assert "unique token" in msg


def test_tokens_file_duplicate_rejected(tmp_path):
    from compute_mcp.auth import hash_token

    tokens = tmp_path / "tokens.toml"
    # Both ids come only from the tokens file: one already hashed, one in clear
    # text that hashes to the same digest.
    tokens.write_text(f'[tokens]\na = "{hash_token("SAME")}"\nb = "SAME"\n')
    raw = base_raw()
    raw["clients"] = {
        "a": {"access": {"hal": {"max-jobs": 1}}},
        "b": {"access": {}},
    }
    with pytest.raises(ConfigError) as excinfo:
        parse_config(
            raw,
            config_path=str(tmp_path / "config.toml"),
            token_file=str(tokens),
        )
    msg = str(excinfo.value)
    assert "'a'" in msg and "'b'" in msg
    assert "unique token" in msg


def test_distinct_tokens_still_accepted():
    raw = base_raw()
    raw["clients"] = {
        "a": {"token": "one", "access": {"hal": {"max-jobs": 1}}},
        "b": {"token": "two", "access": {}},
    }
    cfg = parse_config(raw)
    assert set(cfg.clients) == {"a", "b"}


def test_enrollment_disabled_by_default():
    assert parse_config(base_raw()).server.allow_enrollment is False
    raw = base_raw()
    raw["server"]["allow_enrollment"] = True
    assert parse_config(raw).server.allow_enrollment is True


def test_malformed_toml_is_rejected(tmp_path: Path):
    bad = tmp_path / "config.toml"
    bad.write_text("this is = = not toml")
    with pytest.raises(ConfigError):
        load_config(bad)


def test_missing_config_is_rejected(tmp_path: Path):
    with pytest.raises(ConfigError):
        load_config(tmp_path / "nope.toml")


def test_load_config_roundtrip(tmp_path: Path):
    good = tmp_path / "config.toml"
    good.write_text(
        textwrap.dedent(
            """
            config-version = 2

            [server]
            listen = "127.0.0.1"
            port = 2223

            [clients.ci]
            token = "abc"

            [clients.ci.access.hal]
            max-jobs = 1

            [targets.hal]
            ssh_targets = ["hal"]
            user = "agent"
            host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
            native_access = true
            """
        )
    )
    cfg = load_config(good)
    assert cfg.config_path == str(good)
    assert cfg.server.port == 2223


def test_token_file_supplies_client_hashes(tmp_path):
    from compute_mcp.auth import hash_token

    tokens = tmp_path / "tokens.toml"
    tokens.write_text(f'[tokens]\nalpaka = "{hash_token("sekret")}"\n')
    raw = base_raw()
    raw["clients"] = {"alpaka": {"access": {"hal": {"max-jobs": 1}}}}
    cfg = parse_config(raw, token_file=str(tokens))
    assert cfg.clients["alpaka"].token_sha256 == hash_token("sekret")
    assert cfg.token_file == str(tokens)


def test_token_file_plaintext_is_hashed(tmp_path):
    from compute_mcp.auth import hash_token

    tokens = tmp_path / "tokens.toml"
    tokens.write_text('[tokens]\nalpaka = "plain-value"\n')
    raw = base_raw()
    raw["clients"] = {"alpaka": {"access": {"hal": {"max-jobs": 1}}}}
    cfg = parse_config(raw, token_file=str(tokens))
    assert cfg.clients["alpaka"].token_sha256 == hash_token("plain-value")


def test_missing_token_file_is_rejected(tmp_path):
    missing = tmp_path / "nope.toml"
    raw = base_raw()
    raw["clients"] = {"alpaka": {"access": {"hal": {"max-jobs": 1}}}}
    with pytest.raises(ConfigError, match="token file not found") as exc_info:
        parse_config(raw, token_file=str(missing))
    assert str(missing) in str(exc_info.value)
    assert isinstance(exc_info.value.__cause__, FileNotFoundError)


def test_missing_auth_token_file_is_config_error(tmp_path):
    missing = tmp_path / "nope.toml"
    raw = base_raw()
    raw["auth"] = {"token_file": str(missing)}
    raw["clients"] = {"alpaka": {"access": {"hal": {"max-jobs": 1}}}}
    with pytest.raises(ConfigError, match="token file not found") as exc_info:
        parse_config(raw)
    assert str(missing) in str(exc_info.value)
    assert isinstance(exc_info.value.__cause__, FileNotFoundError)


def test_default_paths_use_xdg_config_home(tmp_path, monkeypatch):
    from compute_mcp.config import default_config_path, default_token_path

    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    assert default_config_path() == tmp_path / "computeMCP-gateway" / "config.toml"
    assert default_token_path() == tmp_path / "computeMCP-gateway" / "tokens.toml"


def test_load_config_defaults_to_xdg_config_home(tmp_path, monkeypatch):
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    cfgdir = tmp_path / "computeMCP-gateway"
    cfgdir.mkdir(parents=True)
    (cfgdir / "config.toml").write_text(
        textwrap.dedent(
            """
            config-version = 2

            [clients.ci]
            token = "abc"

            [clients.ci.access.hal]
            max-jobs = 1

            [targets.hal]
            ssh_targets = ["hal"]
            user = "agent"
            host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
            native_access = true
            """
        )
    )
    cfg = load_config()  # no path -> conventional location
    assert cfg.server.port == 2222
    assert "hal" in cfg.targets


def test_load_config_picks_up_sibling_default_token_file(tmp_path, monkeypatch):
    from compute_mcp.auth import hash_token

    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    cfgdir = tmp_path / "computeMCP-gateway"
    cfgdir.mkdir(parents=True)
    (cfgdir / "config.toml").write_text(
        textwrap.dedent(
            """
            config-version = 2

            [clients.ci]

            [clients.ci.access.hal]
            max-jobs = 1

            [targets.hal]
            ssh_targets = ["hal"]
            user = "agent"
            host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
            native_access = true
            """
        )
    )
    (cfgdir / "tokens.toml").write_text(f'[tokens]\nci = "{hash_token("sekret")}"\n')
    cfg = load_config()
    assert cfg.clients["ci"].token_sha256 == hash_token("sekret")
    assert cfg.token_file == str(cfgdir / "tokens.toml")


def test_explicit_token_file_still_required_when_named(tmp_path):
    raw = base_raw()
    raw["clients"] = {"alpaka": {"access": {"hal": {"max-jobs": 1}}}}
    with pytest.raises(ConfigError, match="token file not found"):
        parse_config(raw, token_file=str(tmp_path / "explicit-missing.toml"))


def _write_base_config(path: Path, extra: str = "") -> None:
    path.write_text(
        textwrap.dedent(
            """
            # operator comment, must be preserved
            config-version = 2

            [clients.ci]
            token = "ci-secret"

            [clients.ci.access.hal]
            max-jobs = 1

            [targets.hal]
            ssh_targets = ["hal"]
            user = "agent"
            host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
            native_access = true
            """
        )
        + extra
    )


def test_append_client_preserves_existing_and_loads(tmp_path):
    from compute_mcp.config import append_client, append_token_hash

    cfg = tmp_path / "config.toml"
    tok = tmp_path / "tokens.toml"
    _write_base_config(cfg)
    append_token_hash(tok, "newci", "plain", create=True)
    append_client(
        cfg, "newci", label="New CI", access={"hal": {"max-jobs": 1}}
    )
    text = cfg.read_text()
    assert "# operator comment, must be preserved" in text
    assert "[clients.newci]" in text
    loaded = load_config(cfg, token_file=str(tok))
    assert set(loaded.clients) == {"ci", "newci"}
    assert loaded.clients["newci"].may_access("hal")
    assert loaded.clients["newci"].job_limit("hal") == 1
    assert not loaded.clients["newci"].allow_all


def test_append_client_validates_with_explicit_token_file_outside_config_dir(
    tmp_path,
):
    from compute_mcp.config import append_client, append_token_hash

    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir()
    cfg = cfg_dir / "config.toml"
    # A stale default token file next to the config must not be used when the
    # operator supplied an explicit CLI token_file elsewhere.
    (cfg_dir / "tokens.toml").write_text(
        '[tokens]\nci = "ci-secret"\n', encoding="utf-8"
    )
    token_dir = tmp_path / "secrets"
    token_dir.mkdir()
    tok = token_dir / "tokens.toml"
    _write_base_config(cfg)
    append_token_hash(tok, "newci", "plain", create=True)
    append_client(
        cfg,
        "newci",
        label="External token",
        access={"hal": {"max-jobs": 1}},
        token_file=str(tok),
    )
    assert "[clients.newci]" in cfg.read_text()
    loaded = load_config(cfg, token_file=str(tok))
    assert set(loaded.clients) == {"ci", "newci"}
    assert loaded.token_file == str(tok)
    assert loaded.clients["newci"].may_access("hal")


def test_append_client_without_token_file_ignores_external_token_and_restores(
    tmp_path,
):
    from compute_mcp.config import append_client, append_token_hash

    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir()
    cfg = cfg_dir / "config.toml"
    token_dir = tmp_path / "secrets"
    token_dir.mkdir()
    tok = token_dir / "tokens.toml"
    _write_base_config(cfg)
    append_token_hash(tok, "newci", "plain", create=True)
    before = cfg.read_text()
    with pytest.raises(ConfigError, match="needs token_hash, token"):
        append_client(
            cfg, "newci", access={"hal": {"max-jobs": 1}}
        )
    assert cfg.read_text() == before
@pytest.mark.parametrize("mode", [0o640, 0o644])
def test_append_client_preserves_file_mode(tmp_path, mode):
    import stat

    from compute_mcp.config import append_client, append_token_hash, load_config

    cfg = tmp_path / "config.toml"
    tok = tmp_path / "tokens.toml"
    _write_base_config(cfg)
    append_token_hash(tok, "newci", "plain", create=True)
    cfg.chmod(mode)
    append_client(cfg, "newci", access={"hal": {"max-jobs": 1}})
    assert stat.S_IMODE(cfg.stat().st_mode) == mode
    loaded = load_config(cfg)
    assert set(loaded.clients) == {"ci", "newci"}


@pytest.mark.parametrize("mode", [0o640, 0o644])
def test_append_client_preserves_file_mode_on_rollback(tmp_path, mode):
    import stat

    from compute_mcp.config import append_client, append_token_hash, load_config

    cfg = tmp_path / "config.toml"
    tok = tmp_path / "tokens.toml"
    _write_base_config(cfg)
    append_token_hash(tok, "newci", "plain", create=True)
    before = cfg.read_text()
    cfg.chmod(mode)
    with pytest.raises(ConfigError, match="unknown target"):
        append_client(cfg, "newci", access={"nope": {"max-jobs": 1}})
    assert cfg.read_text() == before
    assert stat.S_IMODE(cfg.stat().st_mode) == mode
    assert set(load_config(cfg).clients) == {"ci"}


def test_append_client_unknown_target_is_rejected(tmp_path):
    from compute_mcp.config import append_client, append_token_hash

    cfg = tmp_path / "config.toml"
    tok = tmp_path / "tokens.toml"
    _write_base_config(cfg)
    append_token_hash(tok, "newci", "plain")
    with pytest.raises(ConfigError, match="unknown target"):
        append_client(cfg, "newci", access={"nope": {"max-jobs": 1}})
    # File is left untouched on rejection.
    assert "[clients.newci]" not in cfg.read_text()


def test_append_client_duplicate_rejected(tmp_path):
    from compute_mcp.config import append_client

    cfg = tmp_path / "config.toml"
    _write_base_config(cfg)
    with pytest.raises(ConfigError):
        append_client(cfg, "ci", access={"hal": {"max-jobs": 1}})


def _include_entry_with_target_included(tmp_path, target_file="systems/hal.toml"):
    """Entry file whose targets live in an included file, like after the
    include refactor (no [targets.*] table in the entry itself)."""
    halo = tmp_path / target_file
    halo.parent.mkdir(parents=True, exist_ok=True)
    halo.write_text(
        """
        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    entry = tmp_path / "gateway.toml"
    entry.write_text(
        f'config-version = 2\ninclude = ["{target_file}"]\n\n'
        '[clients.ci]\ntoken = "ci-secret"\n\n'
        '[clients.ci.access.hal]\nmax-jobs = 1\n'
    )
    return entry, halo


def test_append_client_accepts_target_defined_in_include(tmp_path):
    from compute_mcp.config import append_client, append_token_hash

    entry, halo = _include_entry_with_target_included(tmp_path)
    tok = tmp_path / "tokens.toml"
    append_token_hash(tok, "newci", "plain", create=True)
    before = halo.read_text()
    append_client(entry, "newci", access={"hal": {"max-jobs": 1}})
    assert "[clients.newci]" in entry.read_text()
    assert halo.read_text() == before
    loaded = load_config(entry, token_file=str(tok))
    assert set(loaded.targets) == {"hal"}
    assert loaded.clients["newci"].may_access("hal")


def test_append_client_rejects_target_not_in_any_include(tmp_path):
    from compute_mcp.config import append_client

    entry, _ = _include_entry_with_target_included(tmp_path)
    (tmp_path / "tokens.toml").write_text('[tokens]\nnewci = "plain"\n')
    with pytest.raises(ConfigError, match="unknown target") as excinfo:
        append_client(entry, "newci", access={"nope": {"max-jobs": 1}})
    assert "nope" in str(excinfo.value)
    assert "[clients.newci]" not in entry.read_text()


def test_append_client_rejects_duplicate_client_defined_in_include(tmp_path):
    from compute_mcp.config import append_client

    _include_entry_with_target_included(tmp_path)
    included = tmp_path / "systems" / "hal.toml"
    included.write_text(
        """
        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true

        [clients.ci]
        token = "ci-secret"

        [clients.ci.access.hal]
        max-jobs = 1
        """
    )
    entry = tmp_path / "gateway.toml"
    entry.write_text('config-version = 2\ninclude = ["systems/hal.toml"]\n')
    before = entry.read_text()
    with pytest.raises(ConfigError, match="already exists"):
        append_client(entry, "ci", access={"hal": {"max-jobs": 1}})
    assert entry.read_text() == before


def test_append_client_empty_acl(tmp_path):
    from compute_mcp.config import append_client, append_token_hash

    cfg = tmp_path / "config.toml"
    tok = tmp_path / "tokens.toml"
    _write_base_config(cfg)
    append_token_hash(tok, "newci", "plain")
    append_client(cfg, "newci", access={})
    loaded = load_config(cfg, token_file=str(tok))
    assert loaded.clients["newci"].targets == ()
    assert not loaded.clients["newci"].allow_all


def test_append_client_legacy_signature_and_kwargs_rejected(tmp_path):
    from compute_mcp.config import append_client

    cfg = tmp_path / "config.toml"
    _write_base_config(cfg)
    before = cfg.read_text()
    with pytest.raises(TypeError):
        append_client(cfg, "newci", ("hal",))
    with pytest.raises(TypeError):
        append_client(cfg, "newci", access={}, job_limits={"hal": 1})
    with pytest.raises(TypeError):
        append_client(cfg, "newci", access={}, config_version=2)
    assert cfg.read_text() == before

def test_append_token_hash_replaces_existing(tmp_path):
    from compute_mcp.auth import hash_token
    from compute_mcp.config import append_token_hash

    tok = tmp_path / "tokens.toml"
    append_token_hash(tok, "ci", "first")
    append_token_hash(tok, "ci", "second")
    assert load_tokens(tok)["ci"] == hash_token("second")


def test_append_token_hash_creates_private_file_mode(tmp_path):
    import stat

    from compute_mcp.config import append_token_hash

    tok = tmp_path / "tokens.toml"
    append_token_hash(tok, "ci", "first")
    assert stat.S_IMODE(tok.stat().st_mode) == 0o600


@pytest.mark.parametrize("mode", [0o640, 0o644])
def test_append_token_hash_preserves_existing_file_mode(tmp_path, mode):
    import stat

    from compute_mcp.auth import hash_token
    from compute_mcp.config import append_token_hash

    tok = tmp_path / "tokens.toml"
    tok.write_text("[tokens]\n")
    tok.chmod(mode)
    append_token_hash(tok, "ci", "first")
    assert stat.S_IMODE(tok.stat().st_mode) == mode
    assert load_tokens(tok)["ci"] == hash_token("first")


@pytest.mark.parametrize(
    ("initial", "client_id", "other_id", "other_hash"),
    [
        (
            '[tokens]\n"ci"="sha256:' + "a" * 64 + '"\n',
            "ci",
            None,
            None,
        ),
        (
            "[tokens]\n'ci' = \"sha256:" + "a" * 64 + "\"\n",
            "ci",
            None,
            None,
        ),
        (
            '[ tokens ]\nci = "sha256:' + "a" * 64 + '"\n',
            "ci",
            None,
            None,
        ),
        (
            '[tokens]\n  "ci.bot" = "sha256:' + "a" * 64 + '"\n',
            "ci.bot",
            None,
            None,
        ),
        (
            '[tokens]\n"ci.bot"="sha256:' + "a" * 64 + '"\n',
            "ci.bot",
            None,
            None,
        ),
        (
            '[tokens]\n# keep\n"other" = "sha256:' + "b" * 64 + '"\n',
            "new.bot",
            "other",
            "sha256:" + "b" * 64,
        ),
    ],
)
def test_append_token_hash_handles_noncanonical_toml(
    tmp_path, initial, client_id, other_id, other_hash
):
    from compute_mcp.auth import hash_token
    from compute_mcp.config import append_token_hash

    tok = tmp_path / "tokens.toml"
    tok.write_text(initial)
    append_token_hash(tok, client_id, "new-secret")
    loaded = load_tokens(tok)
    assert loaded[client_id] == hash_token("new-secret")
    if other_id is not None:
        assert loaded[other_id] == other_hash
    text = tok.read_text()
    headers = [
        line for line in text.splitlines() if line.strip().replace(" ", "") == "[tokens]"
    ]
    assert len(headers) == 1
    if "# keep" in initial:
        assert "# keep" in text


def test_append_token_hash_malformed_file_is_unchanged(tmp_path):
    from compute_mcp.config import append_token_hash

    tok = tmp_path / "tokens.toml"
    original = "[tokens\nbroken = "
    tok.write_text(original)
    with pytest.raises(ConfigError, match="malformed token file"):
        append_token_hash(tok, "ci", "secret")
    assert tok.read_text() == original


def test_load_tokens_malformed_wrapped_as_config_error(tmp_path):
    tok = tmp_path / "tokens.toml"
    tok.write_text("[tokens\nbroken")
    with pytest.raises(ConfigError, match="malformed token file"):
        load_tokens(tok)


def test_load_tokens_invalid_utf8_wrapped_as_config_error(tmp_path):
    tok = tmp_path / "tokens.toml"
    tok.write_bytes(b"\xff\xfe[tokens]\nci = \"secret\"\n")
    with pytest.raises(ConfigError, match="malformed token file"):
        load_tokens(tok)


def test_load_tokens_missing_wrapped_as_config_error(tmp_path):
    tok = tmp_path / "missing.toml"
    with pytest.raises(ConfigError, match="token file not found") as exc_info:
        load_tokens(tok)
    assert str(tok) in str(exc_info.value)
    assert isinstance(exc_info.value.__cause__, FileNotFoundError)


def test_load_tokens_unreadable_wrapped_as_config_error(tmp_path):
    tok = tmp_path / "tokens-dir"
    tok.mkdir()
    with pytest.raises(ConfigError, match="cannot read token file") as exc_info:
        load_tokens(tok)
    assert str(tok) in str(exc_info.value)
    assert isinstance(exc_info.value.__cause__, OSError)


def test_load_tokens_flat_file_with_client_id_tokens(tmp_path):
    from compute_mcp.auth import hash_token

    tok = tmp_path / "tokens.toml"
    tok.write_text('tokens = "flat-secret"\n')
    assert load_tokens(tok) == {"tokens": "flat-secret"}
    raw = base_raw()
    raw["clients"] = {"tokens": {"access": {"hal": {"max-jobs": 1}}}}
    cfg = parse_config(raw, token_file=str(tok))
    assert cfg.clients["tokens"].token_sha256 == hash_token("flat-secret")


def test_append_token_hash_treats_flat_client_id_tokens_as_root(tmp_path):
    from compute_mcp.auth import hash_token

    tok = tmp_path / "tokens.toml"
    tok.write_text('tokens = "old-secret"\n')
    from compute_mcp.config import append_token_hash

    append_token_hash(tok, "other", "new-secret")
    parsed = tomllib.loads(tok.read_text())
    assert parsed["tokens"] == "old-secret"
    assert parsed["other"] == hash_token("new-secret")


@pytest.mark.parametrize(
    "bad_hash",
    [
        "sha256:",
        "sha256:" + "a" * 63,
        "sha256:" + "a" * 65,
        "sha256:" + "A" * 64,
        "sha256:" + "g" * 64,
        "SHA256:" + "a" * 64,
        "md5:" + "a" * 64,
    ],
)
def test_malformed_inline_token_hash_rejected(bad_hash):
    raw = base_raw()
    raw["clients"] = {
        "a": {"token_hash": bad_hash, "access": {"hal": {"max-jobs": 1}}}
    }
    with pytest.raises(ConfigError, match="token_hash must be"):
        parse_config(raw)


@pytest.mark.parametrize(
    "bad_hash",
    [
        "sha256:",
        "sha256:" + "a" * 63,
        "sha256:" + "A" * 64,
        "sha256:" + "g" * 64,
        "SHA256:" + "a" * 64,
    ],
)
def test_malformed_file_token_hash_rejected(tmp_path, bad_hash):
    tok = tmp_path / "tokens.toml"
    tok.write_text(f'[tokens]\na = "{bad_hash}"\n')
    raw = base_raw()
    raw["clients"] = {"a": {"access": {"hal": {"max-jobs": 1}}}}
    with pytest.raises(ConfigError, match="token hash for 'a'"):
        parse_config(raw, token_file=str(tok))


def test_canonical_inline_token_hash_and_duplicate_detected():
    from compute_mcp.auth import hash_token

    raw = base_raw()
    digest = hash_token("SAME")
    raw["clients"] = {
        "a": {"token": "SAME", "access": {"hal": {"max-jobs": 1}}},
        "b": {"token_hash": digest, "access": {}},
    }
    with pytest.raises(ConfigError, match="unique token"):
        parse_config(raw)


def test_uppercase_token_hash_duplicate_not_silently_bypassed(tmp_path):
    from compute_mcp.auth import hash_token

    digest = hash_token("SAME")
    tok = tmp_path / "tokens.toml"
    tok.write_text(f'[tokens]\nb = "sha256:{digest.split(":", 1)[1].upper()}"\n')
    raw = base_raw()
    raw["clients"] = {
        "a": {"token": "SAME", "access": {"hal": {"max-jobs": 1}}},
        "b": {"access": {}},
    }
    with pytest.raises(ConfigError, match="token hash for 'b'"):
        parse_config(raw, token_file=str(tok))


def test_legacy_hash_keyed_token_table_rejected(tmp_path):
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '[tokens]\n"sha256:' + "a" * 64 + '" = "alpaka"\n'
    )
    raw = base_raw()
    raw["clients"] = {"alpaka": {"access": {"hal": {"max-jobs": 1}}}}
    with pytest.raises(ConfigError, match="keyed by client id"):
        parse_config(raw, token_file=str(tokens))


def test_load_config_malformed_default_tokens_raises_config_error(tmp_path):
    cfg = tmp_path / "config.toml"
    cfg.write_text(
        'config-version = 2\n'
        '[clients.ci]\ntoken = "secret"\n'
        '[clients.ci.access]\n'
    )
    (tmp_path / "tokens.toml").write_text("not = = toml")
    with pytest.raises(ConfigError, match="malformed token file"):
        load_config(cfg)


@pytest.mark.parametrize(
    ("token_state", "expected"),
    [("malformed", ConfigError), ("missing", ConfigError)],
)
def test_append_client_restores_config_when_token_file_invalid(
    tmp_path, token_state, expected
):
    from compute_mcp.config import append_client

    cfg = tmp_path / "config.toml"
    tok = tmp_path / "tokens.toml"
    _write_base_config(cfg, extra=f'\n[auth]\ntoken_file = "{tok}"\n')
    if token_state == "malformed":
        tok.write_text("[tokens\nbroken")
    before = cfg.read_text()
    with pytest.raises(expected):
        append_client(cfg, "newci", access={"hal": {"max-jobs": 1}})
    assert cfg.read_text() == before
    assert "[clients.newci]" not in cfg.read_text()


# -- route_host_key_sha256 ---------------------------------------------------

def test_route_host_key_sha256_absent_by_default():
    cfg = parse_config(base_raw())
    assert cfg.targets["hal"].route_host_key_sha256 is None


def test_route_host_key_sha256_parsed_and_stripped():
    raw = base_raw(route_host_key_sha256="  SHA256:abcdefghijklmnopqrstuvwxyz0123456789  ")
    cfg = parse_config(raw)
    assert (
        cfg.targets["hal"].route_host_key_sha256
        == "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
    )


def test_route_host_key_sha256_malformed_rejected():
    with pytest.raises(ConfigError):
        parse_config(base_raw(route_host_key_sha256="md5:abc"))
    with pytest.raises(ConfigError):
        parse_config(base_raw(route_host_key_sha256="SHA256:x"))


def test_route_host_key_sha256_normalized_like_container_pin():
    # Both pins must apply the same validation/normalization rule.
    good = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
    for field in ("host_key_sha256", "route_host_key_sha256"):
        cfg = parse_config(base_raw(**{field: f"  {good}  "}))
        assert getattr(cfg.targets["hal"], field) == good
        with pytest.raises(ConfigError):
            parse_config(base_raw(**{field: "not-a-pin"}))


# -- include: merge semantics -------------------------------------------------

def test_include_relative_path_resolves_against_including_file(tmp_path: Path, monkeypatch):
    root = tmp_path / "cfgroot"
    shared = root / "shared"
    shared.mkdir(parents=True)
    (shared / "targets.toml").write_text(
        '[clients.ci]\ntoken = "abc"\n\n'
        '[clients.ci.access.hal]\nmax-jobs = 1\n'
        '\n'
        "[targets.hal]\n"
        'ssh_targets = ["hal"]\n'
        'user = "agent"\n'
        'host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"\n'
        'home_base = "/scratch/homes"\n'
        "[targets.hal.container]\n"
        'runtime = "apptainer"\n'
        'storage-root = "/scratch/x"\n'
    )
    entry = root / "gateway.toml"
    entry.write_text(
        'config-version = 2\ninclude = ["shared/targets.toml"]\n'
    )
    # Chdir away from the config directory: the relative include is resolved
    # against the entry file's directory, never the process CWD.
    monkeypatch.chdir(tmp_path)
    cfg = load_config(entry)
    assert cfg.targets["hal"].home_base == "/scratch/homes"
    assert cfg.targets["hal"].container.storage_root == "/scratch/x"
    assert cfg.include_paths == (str(shared / "targets.toml"),)
    assert cfg.config_path == str(entry)


def test_include_absolute_path_accepted(tmp_path: Path):
    other = tmp_path / "elsewhere"
    other.mkdir()
    shared = other / "targets.toml"
    shared.write_text(
        "[targets.hal]\n"
        'transport = "direct"\n'
        'user = "agent"\n'
        'host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"\n'
        "native_access = true\n"
        "[clients.ci]\n"
        'token = "abc"\n'
        "[clients.ci.access.hal]\n"
        "max-jobs = 1\n"
    )
    entry = tmp_path / "gateway.toml"
    entry.write_text(
        f'config-version = 2\ninclude = ["{shared}"]\n'
    )
    cfg = load_config(entry)
    assert "hal" in cfg.targets
    assert cfg.include_paths == (str(shared),)



def _write_include_tree(base, entry_text, **files):
    for rel, content in files.items():
        path = base / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    entry = base / "gateway.toml"
    entry.write_text(entry_text)
    return entry


def test_include_duplicate_leaf_names_both_files(tmp_path: Path):
    entry = _write_include_tree(
        tmp_path,
        'include = ["a.toml", "b.toml"]\n[clients.ci]\ntargets = []\n',
        **{
            "a.toml": "node.cpus = 1\n[t]\nx = 1\n",
            "b.toml": "node.cpus = 2\n[s]\ny = 2\n",
        },
    )
    with pytest.raises(ConfigError) as excinfo:
        load_config(entry)
    msg = str(excinfo.value)
    assert "node.cpus" in msg
    assert str(tmp_path / "a.toml") in msg
    assert str(tmp_path / "b.toml") in msg


def test_include_missing_file_rejected(tmp_path: Path):
    entry = _write_include_tree(
        tmp_path,
        'include = ["missing.toml"]\n[t]\nx = 1\n',
    )
    with pytest.raises(ConfigError, match="configuration file not found"):
        load_config(entry)


def test_include_cycle_rejected(tmp_path: Path):
    entry = _write_include_tree(
        tmp_path,
        'include = ["b.toml"]\n[t]\nx = 1\n',
        **{
            "a.toml": 'include = ["b.toml"]\n[a]\ny = 1\n',
            "b.toml": 'include = ["a.toml"]\n[b]\nz = 1\n',
        },
    )
    with pytest.raises(ConfigError, match="include cycle detected"):
        load_config(entry)


def test_include_diamond_is_applied_once(tmp_path: Path):
    entry = _write_include_tree(
        tmp_path,
        'config-version = 2\ninclude = ["a.toml", "b.toml"]\n',
        **{
            "a.toml": 'include = ["common.toml"]\n[targets.hal]\nnode_info = ["a"]\n[clients.ci]\ntoken = "abc"\n[clients.ci.access.hal]\nmax-jobs = 1\n',
            "b.toml": 'include = ["common.toml"]\n[targets.hal]\nsharing = "shared"\n',
            "common.toml": '[targets.hal]\ntransport = "direct"\nuser = "agent"\nhost_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"\nnative_access = true\n',
        },
    )
    cfg = load_config(entry)
    # First-seen preorder: a, common, b (a diamond is not a duplicate).
    assert cfg.include_paths == (
        str(tmp_path / "a.toml"),
        str(tmp_path / "common.toml"),
        str(tmp_path / "b.toml"),
    )
    assert cfg.include_paths.count(str(tmp_path / "common.toml")) == 1


def test_include_nested_files_use_first_seen_preorder(tmp_path: Path):
    from compute_mcp.config import _load_toml_files

    entry = _write_include_tree(
        tmp_path,
        'include = ["a.toml", "b.toml"]\n',
        **{
            "a.toml": 'include = ["c.toml"]\n[x]\na = 1\n',
            "b.toml": "[y]\nb = 2\n",
            "c.toml": "[z]\nc = 3\n",
        },
    )
    merged, ordered, _sources = _load_toml_files(entry)
    assert ordered == [
        tmp_path / "a.toml",
        tmp_path / "c.toml",
        tmp_path / "b.toml",
    ]
    assert merged["x"]["a"] == 1
    assert merged["y"]["b"] == 2
    assert merged["z"]["c"] == 3


def test_no_include_yields_empty_include_paths(tmp_path: Path):
    entry = _write_include_tree(
        tmp_path,
        "config-version = 2\n"
        "[clients.ci]\ntoken = \"abc\"\n[clients.ci.access]\n"
        "[targets.hal]\ntransport = \"direct\"\nuser = \"agent\"\n"
        'host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"\n'
        "native_access = true\n",
    )
    cfg = load_config(entry)
    assert cfg.include_paths == ()


def test_include_must_be_a_list_of_strings(tmp_path: Path):
    entry = _write_include_tree(tmp_path, "include = \"b.toml\"\n[t]\nx = 1\n")
    with pytest.raises(ConfigError, match="must be a list of file path strings"):
        load_config(entry)


# -- node allocation tables ---------------------------------------------------

@pytest.mark.parametrize(
    "overrides",
    [
        {"node": {"cpus": 32, "gpus": 2, "memory": "378000M"}},
        {"allocation": {"single-node": "gpu-proportional", "max-nodes": 2}},
        {"slurm": {"sbatch": {"constraint": "gpu"}}},
        {"node": {"cpus": 4}, "slurm": {"srun": {"ntasks-per-node": 1}}},
        {"slurm": {"sbatch-map": {"nodes": "nodes"}}},
        {"allocation": {"max-nodes": 0}},
    ],
)
def test_v2_unprofiled_slurm_node_allocation_and_legacy_maps_rejected(overrides):
    with pytest.raises(ConfigError, match="unprofiled Slurm target"):
        parse_config(base_raw(**overrides))


def test_v1_legacy_target_sectors_rejected_at_config_load():
    # Versionless configs with old node/allocation/slurm tables fail closed.
    raw = base_raw(node={"cpus": 4, "gpus": 1, "memory": "8G"})
    raw.pop("config-version")
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(raw)
    # Legacy hyphenated target aliases and sibling mapping tables are unknown.
    for key, value in (
        ("root-mode", "clean"),
        ("clean-home", "work"),
        ("home-base", "/scratch/home"),
    ):
        raw = base_raw(**{key: value})
        with pytest.raises(ConfigError, match=key):
            parse_config(raw)


def test_container_block_parsed():
    cfg = parse_config(
        base_raw(
            container={
                "runtime": "apptainer",
                "storage-root": "/scratch/x",
                "image": "ubuntu:24.04",
                "gpus": ["nvidia", "amd"],
                "host-home": "/home/agent",
                "sandbox": True,
            }
        )
    )
    ctr = cfg.targets["hal"].container
    assert ctr.runtime == "apptainer"
    assert ctr.storage_root == "/scratch/x"
    assert ctr.image == "ubuntu:24.04"
    assert ctr.gpus == ("nvidia", "amd")
    assert ctr.host_home == "/home/agent"
    assert ctr.sandbox is True


def test_container_missing_is_none():
    assert parse_config(base_raw()).targets["hal"].container is None


def test_container_requires_runtime():
    with pytest.raises(ConfigError, match="requires"):
        parse_config(base_raw(container={"storage-root": "/x"}))


def test_container_runtime_enum():
    with pytest.raises(ConfigError, match="apptainer"):
        parse_config(base_raw(container={"runtime": "containerd"}))
    for runtime in ("docker", "podman"):
        target = parse_config(base_raw(container={"runtime": runtime})).targets["hal"]
        assert target.container.runtime == runtime


def test_container_gpu_vendor_enum():
    with pytest.raises(ConfigError, match="unknown vendor"):
        parse_config(
            base_raw(container={"runtime": "docker", "gpus": ["nvidia", "intel", "zotac"]})
        )
    with pytest.raises(ConfigError, match="unknown vendor"):
        # A whitespace entry is not a vendor: rejected by the enum, not the
        # separate non-empty check (whose sorted() set renders it invisibly).
        parse_config(
            base_raw(
                container={"runtime": "docker", "gpus": ["nvidia", " "]}
            )
        )
    vendors = (
        parse_config(
            base_raw(
                container={"runtime": "docker", "gpus": ["nvidia", "amd", "nvidia"]}
            )
        )
        .targets["hal"]
        .container.gpus
    )
    assert vendors == ("nvidia", "amd")  # deduplicated on first-seen


def test_container_unknown_key_rejected():
    with pytest.raises(ConfigError, match="unknown key"):
        parse_config(base_raw(container={"runtime": "docker", "extra": 1}))


def test_container_build_location_defaults_to_login():
    ctr = parse_config(base_raw(container={"runtime": "apptainer"})).targets[
        "hal"
    ].container
    assert ctr.build_location == "login"


def test_container_build_location_compute_parsed_and_normalized():
    ctr = parse_config(
        base_raw(container={"runtime": "apptainer", "build-location": "compute"})
    ).targets["hal"].container
    assert ctr.build_location == "compute"
    # The removed legacy alias is rejected.
    with pytest.raises(ConfigError, match="build-location"):
        parse_config(
            base_raw(
                container={"runtime": "apptainer", "build-location": "compute-node"}
            )
        )
    # Case/whitespace are normalized.
    upper = parse_config(
        base_raw(container={"runtime": "apptainer", "build-location": " LOGIN "})
    ).targets["hal"].container
    assert upper.build_location == "login"


def test_container_build_location_invalid_rejected():
    with pytest.raises(ConfigError, match="build-location"):
        parse_config(
            base_raw(container={"runtime": "apptainer", "build-location": "head"})
        )
    with pytest.raises(ConfigError, match="login"):
        parse_config(
            base_raw(container={"runtime": "apptainer", "build-location": 1})
        )


def test_back_compat_config_without_new_tables_loads():
    """Existing configs without [node]/[allocation]/[slurm]/[container] load unchanged."""
    cfg = parse_config(base_raw())
    target = cfg.targets["hal"]
    assert target.node is None
    assert target.allocation is None
    assert target.slurm is None
    assert target.container is None

    raw = {
        "config-version": 2,
        "server": {"listen": "127.0.0.1", "port": 2222},
        "clients": {
            "alpaka": {
                "token": "secret",
                "access": {"x": {"max-jobs": 1}},
            }
        },
        "targets": {
            "x": {
                "transport": "direct",
                "user": "agent",
                "native_access": True,
            }
        },
    }
    cfg = parse_config(raw)
    assert cfg.targets["x"].node is None
    assert cfg.include_paths == ()


def _bare_native_raw(route: dict) -> dict:
    target = {
        "user": "agent",
        "host_key_sha256": "SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    }
    target.update(route)
    return {
        "config-version": 2,
        "clients": {
            "c": {"token": "secret", "access": {"bare": {"max-jobs": 1}}}
        },
        "targets": {"bare": target},
    }


@pytest.mark.parametrize(
    "route",
    [
        {"transport": "direct", "remote_port": 22},
        {"ssh_targets": ["bare"], "remote_port": 22},
    ],
)
def test_native_access_requires_explicit_opt_in_for_bare_targets(route):
    raw = _bare_native_raw(route)
    with pytest.raises(ConfigError, match="native_access = true"):
        parse_config(raw)
    raw["targets"]["bare"]["native_access"] = False
    with pytest.raises(ConfigError, match="native_access = true"):
        parse_config(raw)
    raw["targets"]["bare"]["native_access"] = True
    target = parse_config(raw).targets["bare"]
    assert target.native_access is True
    assert target.container is None
    assert target.bundle is None
    assert target.provision_command == ()


@pytest.mark.parametrize("bad", ["true", 1, 0, None, [], {}])
def test_native_access_is_a_strict_boolean(bad):
    raw = _bare_native_raw({"transport": "direct", "remote_port": 22})
    raw["targets"]["bare"]["native_access"] = bad
    with pytest.raises(ConfigError, match="native_access must be true or false"):
        parse_config(raw)


def test_native_access_defaults_false_for_provisioned_targets():
    container = parse_config(
        base_raw(container={"runtime": "apptainer"})
    ).targets["hal"]
    assert container.native_access is False
    provisioned = parse_config(
        base_raw(provision_command=["/bin/true"])
    ).targets["hal"]
    assert provisioned.native_access is False


@pytest.mark.parametrize(
    "override",
    [
        {"container": {"runtime": "apptainer"}},
        {
            "bundle": {
                "source": "computemcp-container",
                "deploy-dir": "/scratch/agent/bundle",
            },
            "client_key": "/home/user/.ssh/key",
        },
        {
            "container": {"runtime": "apptainer"},
            "bundle": {"source": "computemcp-container"},
            "client_key": "/home/user/.ssh/key",
        },
        {"provision_command": ["/bin/true"]},
    ],
)
def test_native_access_rejects_container_bundle_and_provision_command(override):
    with pytest.raises(ConfigError, match="native_access = true requires no"):
        parse_config(base_raw(native_access=True, **override))


def test_native_access_rejected_for_slurm_targets():
    raw = {
        "config-version": 2,
        "clients": {
            "c": {"token": "secret", "access": {"slurm": {"max-jobs": 1}}}
        },
        "targets": {
            "slurm": {
                "transport": "direct",
                "user": "agent",
                "native_access": True,
                "slurm": {
                    "sbatch": {"partition": "gpu"},
                    "srun": {"ntasks-per-node": 1},
                },
            }
        },
    }
    with pytest.raises(ConfigError, match="Slurm target"):
        parse_config(raw)


def test_v2_strict_parser_rejects_unknown_target_keys():
    raw = base_raw(native_access=True)
    raw["targets"]["hal"]["native"] = True
    with pytest.raises(ConfigError, match="unknown key"):
        parse_config(raw)
    cfg = parse_config(base_raw())
    assert cfg.targets["hal"].native_access is True


def test_bundle_block_defaults():
    cfg = parse_config(
        base_raw(
            client_key="/home/user/.ssh/key",
            container={"runtime": "apptainer", "storage-root": "/scratch/x"},
            bundle={"source": "computemcp-container"},
        )
    )
    bundle = cfg.targets["hal"].bundle
    assert bundle.source == "computemcp-container"
    assert bundle.deploy_dir is None
    assert bundle.auto_deploy is True


def test_bundle_legacy_slurm_source_rejected():
    with pytest.raises(ConfigError, match="bundle.source"):
        parse_config(
            base_raw(
                client_key="/home/user/.ssh/key",
                container={"runtime": "apptainer", "storage-root": "/scratch/x"},
                bundle={"source": "computemcp-slurm"},
            )
        )

def test_bundle_block_parsed():
    cfg = parse_config(
        base_raw(
            client_key="/home/user/.ssh/key",
            bundle={
                "source": "computemcp-container",
                "deploy-dir": "/scratch/agent/bundle",
                "auto-deploy": False,
            },
        )
    )
    bundle = cfg.targets["hal"].bundle
    assert bundle.deploy_dir == "/scratch/agent/bundle"
    assert bundle.auto_deploy is False


def test_bundle_missing_is_none():
    assert parse_config(base_raw()).targets["hal"].bundle is None


def test_bundle_requires_source():
    with pytest.raises(ConfigError, match="requires 'source'"):
        parse_config(base_raw(bundle={"deploy-dir": "/scratch/x"}))


def test_bundle_unknown_source_rejected():
    with pytest.raises(ConfigError, match="bundle.source"):
        parse_config(base_raw(bundle={"source": "nope"}))


def test_bundle_deploy_dir_must_be_absolute():
    with pytest.raises(ConfigError, match="absolute"):
        parse_config(base_raw(bundle={"source": "computemcp-container", "deploy-dir": "rel"}))


@pytest.mark.parametrize(
    "deploy_dir",
    ["/scratch/x/bundle", "$HOME", "$HOME/bundle", "~", "~/bundle"],
)
def test_bundle_deploy_dir_accepts_runtime_resolvable_prefixes(deploy_dir):
    cfg = parse_config(
        base_raw(
            client_key="/k",
            bundle={
                "source": "computemcp-container",
                "deploy-dir": deploy_dir,
            },
        )
    )
    assert cfg.targets["hal"].bundle.deploy_dir == deploy_dir


def test_pagination_cursor_max_offset_rejects_zero_or_invalid_at_load():
    raw = base_raw()
    raw["pagination"] = {"cursor-max-offset": 1}
    assert parse_config(raw).policy_snapshot.pagination.cursor_max_offset == 1
    for bad in (0, -1, True, "10", 2**31):
        raw = base_raw()
        raw["pagination"] = {"cursor-max-offset": bad}
        with pytest.raises(ConfigError, match="pagination.cursor-max-offset"):
            parse_config(raw)


def test_bundle_deploy_dir_normalizes_canonical_trailing_slash():
    for spelling, expected in (
        ("/scratch/x/bundle/", "/scratch/x/bundle"),
        ("$HOME/bundle/", "$HOME/bundle"),
        ("~/bundle/", "~/bundle"),
    ):
        cfg = parse_config(
            base_raw(
                client_key="/k",
                bundle={
                    "source": "computemcp-container",
                    "deploy-dir": spelling,
                },
            )
        )
        assert cfg.targets["hal"].bundle.deploy_dir == expected


@pytest.mark.parametrize(
    "deploy_dir",
    [
        "$HOMEfoo/bundle",
        "~other/bundle",
        "$HOME../bundle",
        "~/bundle\n",
        "/scratch/x\x00y",
        "/scratch/x\x7fy",
        "/scratch//x",
        "/scratch/./x",
        "/scratch/../x",
        "/scratch/x/../y",
        "$HOME//bundle",
        "~/../bundle",
        "/scratch/x//",
        "/",
    ],
)
def test_bundle_deploy_dir_rejects_runtime_unsupported_prefixes_and_controls(
    deploy_dir,
):
    with pytest.raises(ConfigError):
        parse_config(
            base_raw(
                client_key="/k",
                bundle={
                    "source": "computemcp-container",
                    "deploy-dir": deploy_dir,
                },
            )
        )


def test_bundle_needs_deploy_dir_or_storage_root():
    with pytest.raises(ConfigError, match="deploy-dir"):
        parse_config(base_raw(bundle={"source": "computemcp-container"}))


def test_bundle_requires_client_key():
    with pytest.raises(ConfigError, match="client_key"):
        parse_config(
            base_raw(
                container={"runtime": "apptainer", "storage-root": "/scratch/x"},
                bundle={"source": "computemcp-container"},
            )
        )


def test_bundle_auto_deploy_must_be_bool():
    with pytest.raises(ConfigError, match="auto_deploy"):
        parse_config(
            base_raw(bundle={"source": "computemcp-container", "auto-deploy": "nope"})
        )


def test_bundle_unknown_key_rejected():
    with pytest.raises(ConfigError, match="unknown key"):
        parse_config(base_raw(bundle={"source": "computemcp-container", "extra": 1}))


def test_bundle_requires_tunnel_transport():
    raw = {
        "config-version": 2,
        "server": {"listen": "127.0.0.1", "port": 2222},
        "clients": {
            "alpaka": {"token": "secret", "access": {"h": {"max-jobs": 1}}}
        },
        "targets": {
            "h": {
                "transport": "direct",
                "user": "agent",
                "bundle": {"source": "computemcp-container"},
            }
        },
    }
    with pytest.raises(ConfigError, match="bundle requires tunnel"):
        parse_config(raw)


def test_bundle_provision_env_parse():
    default = parse_config(
        base_raw(
            client_key="/home/user/.ssh/key",
            container={"runtime": "apptainer", "storage-root": "/scratch/x"},
            bundle={"source": "computemcp-container"},
        )
    ).targets["hal"].bundle
    assert default.provision_env == ()
    parsed = parse_config(
        base_raw(
            client_key="/home/user/.ssh/key",
            container={"runtime": "apptainer", "storage-root": "/scratch/x"},
            bundle={
                "source": "computemcp-container",
                "provision-env": ["module load apptainer", "source /etc/profile"],
            },
        )
    ).targets["hal"].bundle
    assert parsed.provision_env == (
        "module load apptainer",
        "source /etc/profile",
    )


@pytest.mark.parametrize(
    "bad",
    [
        [""],
        ["   "],
        ["ok", ""],
        ["a\0b"],
        ["a\rb"],
        [1],
    ],
)
def test_bundle_provision_env_reject_bad_line(bad):
    with pytest.raises(ConfigError, match="provision-env"):
        parse_config(
            base_raw(
                client_key="/home/user/.ssh/key",
                container={"runtime": "apptainer", "storage-root": "/scratch/x"},
                bundle={"source": "computemcp-container", "provision-env": bad},
            )
        )


def test_bundle_provision_env_not_array_rejected():
    with pytest.raises(ConfigError, match="provision-env"):
        parse_config(
            base_raw(
                client_key="/home/user/.ssh/key",
                container={"runtime": "apptainer", "storage-root": "/scratch/x"},
                bundle={"source": "computemcp-container", "provision-env": "x"},
            )
        )


def test_bundle_provision_env_requires_tunnel():
    raw = {
        "config-version": 2,
        "server": {"listen": "127.0.0.1", "port": 2222},
        "clients": {
            "alpaka": {"token": "secret", "access": {"h": {"max-jobs": 1}}}
        },
        "targets": {
            "h": {
                "transport": "direct",
                "user": "agent",
                "bundle": {
                    "source": "computemcp-container",
                    "provision-env": ["module load apptainer"],
                },
            }
        },
    }
    with pytest.raises(ConfigError, match="provision-env requires tunnel"):
        parse_config(raw)


def test_bundle_without_provision_command_loads():
    cfg = parse_config(
        base_raw(
            client_key="/home/user/.ssh/key",
            container={"runtime": "apptainer", "storage-root": "/scratch/x"},
            bundle={"source": "computemcp-container"},
        )
    )
    assert cfg.targets["hal"].bundle is not None
    assert cfg.targets["hal"].provision_command == ()


# -- append_include ----------------------------------------------------------

def _include_base(tmp_path, include_text=""):
    from compute_mcp.config import append_include  # noqa: F401

    tokens = tmp_path / "tokens.toml"
    tokens.write_text('[tokens]\n"a" = "sha256:' + "a" * 64 + '"\n')
    body = include_text + (
        "config-version = 2\n"
        "[server]\nport = 2222\n\n"
        f'[auth]\ntoken_file = "{tokens}"\n\n'
        '[clients.a]\n'
        '[clients.a.access]\n'
    )
    path = tmp_path / "config.toml"
    path.write_text(body)
    (tmp_path / "systems").mkdir(exist_ok=True)
    for name in ("a", "b"):
        (tmp_path / "systems" / f"{name}.toml").write_text(
            f'[targets.{name}]\nssh_targets = ["{name}"]\nuser = "agent"\n'
            "native_access = true\n"
        )
    return path


def test_append_include_inserts_when_absent(tmp_path):
    from compute_mcp.config import append_include, load_config

    path = _include_base(tmp_path)
    append_include(path, "systems/a.toml")
    assert "systems/a.toml" in path.read_text()
    assert "a" in load_config(path).targets


def test_append_include_is_idempotent(tmp_path):
    from compute_mcp.config import append_include

    path = _include_base(tmp_path)
    append_include(path, "systems/a.toml")
    append_include(path, "systems/a.toml")
    assert path.read_text().count("systems/a.toml") == 1


def test_append_include_extends_single_line(tmp_path):
    from compute_mcp.config import append_include, load_config

    path = _include_base(tmp_path, 'include = ["systems/a.toml"]\n\n')
    append_include(path, "systems/b.toml")
    assert set(load_config(path).targets) == {"a", "b"}


def test_append_include_extends_multi_line(tmp_path):
    from compute_mcp.config import append_include, load_config

    path = _include_base(tmp_path, 'include = [\n    "systems/a.toml",\n]\n\n')
    append_include(path, "systems/b.toml")
    assert set(load_config(path).targets) == {"a", "b"}


@pytest.mark.parametrize(
    "include_text",
    [
        'include = [\n    "systems/a.toml"\n]\n\n',
        'include = [\n    "systems/a.toml"  # trailing element comment\n]\n\n',
        "include = [\n    'systems/a.toml'\n]\n\n",
        'include = [\n    "systems/a.toml",\n    # comment after entry\n]\n\n',
    ],
)
def test_append_include_multiline_without_trailing_comma(tmp_path, include_text):
    from compute_mcp.config import append_include, load_config

    path = _include_base(tmp_path, include_text)
    append_include(path, "systems/b.toml")
    assert set(load_config(path).targets) == {"a", "b"}
    if "trailing element comment" in include_text:
        assert "trailing element comment" in path.read_text()
    if "comment after entry" in include_text:
        assert "comment after entry" in path.read_text()
    reparsed = tomllib.loads(path.read_text())
    assert reparsed["include"] == ["systems/a.toml", "systems/b.toml"]


@pytest.mark.parametrize("mode", [0o640, 0o644])
def test_append_include_preserves_file_mode(tmp_path, mode):
    import stat

    from compute_mcp.config import append_include, load_config

    path = _include_base(tmp_path, 'include = ["systems/a.toml"]\n\n')
    path.chmod(mode)
    append_include(path, "systems/b.toml")
    assert stat.S_IMODE(path.stat().st_mode) == mode
    assert set(load_config(path).targets) == {"a", "b"}


@pytest.mark.parametrize("mode", [0o640, 0o644])
def test_append_include_preserves_file_mode_on_rollback(tmp_path, mode):
    import stat

    from compute_mcp.config import ConfigError, append_include

    path = _include_base(tmp_path)
    before = path.read_text()
    path.chmod(mode)
    with pytest.raises(ConfigError):
        append_include(path, "systems/missing.toml")
    assert path.read_text() == before
    assert stat.S_IMODE(path.stat().st_mode) == mode


@pytest.mark.parametrize(
    ("include_literal", "include_path", "filename"),
    [
        ('"""systems/a""""', 'systems/a"', 'a"'),
        ('"""systems/a"""""', 'systems/a""', 'a""'),
        ("'''systems/a''''", "systems/a'", "a'"),
        ("'''systems/a'''''", "systems/a''", "a''"),
    ],
)
def test_append_include_multiline_string_with_trailing_quotes(
    tmp_path, include_literal, include_path, filename
):
    from compute_mcp.config import append_include, load_config

    # Valid multiline strings whose content ends in one or two quotes:
    # ``"""systems/a""""`` parses to ``systems/a"`` and
    # ``"""systems/a"""""`` parses to ``systems/a""``; literal strings behave
    # the same with apostrophes.
    (tmp_path / "systems").mkdir()
    (tmp_path / "systems" / filename).write_text(
        '[targets.a]\nssh_targets = ["a"]\nuser = "agent"\n'
        "native_access = true\n"
    )
    path = _include_base(
        tmp_path, f"include = [\n    {include_literal}\n]\n\n"
    )
    append_include(path, "systems/b.toml")
    reparsed = tomllib.loads(path.read_text())
    assert reparsed["include"] == [include_path, "systems/b.toml"]
    assert set(load_config(path).targets) == {"a", "b"}


def test_append_include_standalone_comment_after_unterminated_last_element(tmp_path):
    from compute_mcp.config import append_include, load_config

    path = _include_base(
        tmp_path, 'include=[\n  "systems/a.toml"\n  # keep\n]\n\n'
    )
    append_include(path, "systems/b.toml")
    text = path.read_text()
    assert "# keep" in text
    assert tomllib.loads(text)["include"] == [
        "systems/a.toml",
        "systems/b.toml",
    ]
    assert set(load_config(path).targets) == {"a", "b"}


def test_removed_legacy_policy_constants_and_aliases_absent():
    import compute_mcp.config as config_module

    for name in (
        "NEW_SLURM_KEYS",
        "NEW_TARGET_KEYS",
        "NEW_CLIENT_KEYS",
        "LEGACY_POLICY_SLURM_KEYS",
        "LEGACY_POLICY_TARGET_KEYS",
        "LEGACY_POLICY_CLIENT_KEYS",
        "LEGACY_POLICY_ROOT_TABLES",
        "DEFAULT_JOB_LIMIT",
    ):
        assert not hasattr(config_module, name)


def test_append_include_reverts_on_invalid(tmp_path):
    from compute_mcp.config import ConfigError, append_include

    path = _include_base(tmp_path)
    before = path.read_text()
    with pytest.raises(ConfigError):
        append_include(path, "systems/missing.toml")
    assert path.read_text() == before


def test_append_include_handles_bracket_on_last_entry_line(tmp_path):
    from compute_mcp.config import append_include, load_config

    path = _include_base(tmp_path, 'include = [\n    "systems/a.toml"]\n\n')
    append_include(path, "systems/b.toml")
    assert set(load_config(path).targets) == {"a", "b"}


def test_append_include_ignores_bracket_in_comment(tmp_path):
    from compute_mcp.config import append_include, load_config

    path = _include_base(
        tmp_path, 'include = [\n    "systems/a.toml",  # see ]\n]\n\n'
    )
    append_include(path, "systems/b.toml")
    assert set(load_config(path).targets) == {"a", "b"}


@pytest.mark.parametrize(
    "include_text",
    [
        'include = ["systems/a.toml"]\n\n',
        '  include = ["systems/a.toml"]\n\n',
        '"include" = ["systems/a.toml"]\n\n',
        "'include' = [\n    \"systems/a.toml\",\n]\n\n",
        '  "include" = [\n      "systems/a.toml",\n  ]\n\n',
    ],
)
def test_append_include_handles_indented_and_quoted_root_keys(
    tmp_path, include_text
):
    from compute_mcp.config import append_include, load_config

    path = _include_base(tmp_path, include_text)
    before = path.read_text()
    append_include(path, "systems/b.toml")
    assert set(load_config(path).targets) == {"a", "b"}
    assert path.read_text() != before


def test_append_include_preserves_single_line_trailing_comment(tmp_path):
    from compute_mcp.config import append_include, load_config

    path = _include_base(
        tmp_path, 'include = ["systems/a.toml"]  # keep ] here\n\n'
    )
    append_include(path, "systems/b.toml")
    assert set(load_config(path).targets) == {"a", "b"}
    assert "# keep ] here" in path.read_text()


def test_append_include_ignores_nested_include_like_key(tmp_path):
    from compute_mcp.config import ConfigError, append_include

    tokens = tmp_path / "tokens.toml"
    tokens.write_text('[tokens]\n"c" = "sha256:' + "a" * 64 + '"\n')
    path = tmp_path / "config.toml"
    # A nested key that starts with "include" must not be mistaken for the
    # root-level array; the edit fails cleanly and the file is left untouched.
    path.write_text(
        "config-version = 2\n"
        "[server]\n"
        'include = "nested-not-the-array"\n'
        "port = 2222\n\n"
        f'[auth]\ntoken_file = "{tokens}"\n\n'
        '[clients.c]\n'
        '[clients.c.access]\n'
    )
    before = path.read_text()
    with pytest.raises(ConfigError):
        append_include(path, "systems/a.toml")
    assert path.read_text() == before


# -- nested slurm mapping spelling -------------------------------------------

def test_unprofiled_slurm_nested_mapping_still_rejected_in_v2():
    raw = base_raw(
        slurm={
            "sbatch": {
                "partition": "gpu",
                "ntasks-per-node": 1,
                "mapping": {"gpus-per-node": "gres"},
            },
            "srun": {"mapping": {"nodes": "nodes"}},
        }
    )
    with pytest.raises(ConfigError, match="unprofiled Slurm target"):
        parse_config(raw)


# -- root mode and home selection --------------------------------------------

def test_root_mode_defaults_to_fakeroot():
    assert parse_config(base_raw()).targets["hal"].root_mode == "fakeroot"


def test_root_mode_values_accepted():
    for mode in ("fakeroot", "clean"):
        cfg = parse_config(base_raw(root_mode=mode))
        assert cfg.targets["hal"].root_mode == mode


def test_root_mode_invalid_rejected():
    with pytest.raises(ConfigError, match="root_mode must be one of"):
        parse_config(base_raw(root_mode="privileged"))


def test_root_mode_hyphen_alias_rejected():
    with pytest.raises(ConfigError, match="root-mode"):
        parse_config(base_raw(**{"root-mode": "clean"}))


def test_target_cluster_id_property_read_only_and_no_legacy_fallback():
    cfg = parse_config(base_raw())
    target = cfg.targets["hal"]
    assert target.cluster_id is None
    # Unprofiled Slurm configs no longer load.
    with pytest.raises(ConfigError, match="unprofiled Slurm target"):
        parse_config(
            base_raw(
                container={"runtime": "docker", "image": "ubuntu:24.04"},
                slurm={"sbatch": {"partition": "gpu"}},
            )
        )
    # Programmatic slurm table alone is not a policy cluster-id fallback.
    fallback = _direct_target(
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(),
            srun=SlurmStageConfig(),
            cluster_id="legacy-cluster",
        )
    )
    assert fallback.cluster_id is None
    with pytest.raises(AttributeError):
        target.cluster_id = "other"


def test_clean_home_and_home_base_parsed():
    cfg = parse_config(
        base_raw(clean_home="/benchmarks/run-42", home_base="/scratch/agent/homes")
    )
    target = cfg.targets["hal"]
    assert target.clean_home == "/benchmarks/run-42"
    assert target.home_base == "/scratch/agent/homes"


def test_clean_home_empty_rejected():
    with pytest.raises(ConfigError, match="clean_home must be a non-empty string"):
        parse_config(base_raw(clean_home="  "))


def test_home_base_non_string_rejected():
    with pytest.raises(ConfigError, match="home_base must be a non-empty string"):
        parse_config(base_raw(home_base=42))


def _docker_container_memory(value):
    raw = base_raw(
        container={
            "runtime": "docker",
            "storage-root": "/scratch/x",
            "memory": value,
        }
    )
    return parse_config(raw).targets["hal"].container.memory_mib


def test_container_memory_zero_and_whole_mib_values():
    assert _docker_container_memory(0) == 0
    assert _docker_container_memory("0") == 0
    assert _docker_container_memory(1024) == 1024
    assert _docker_container_memory("1024M") == 1024
    assert _docker_container_memory("1G") == 1024
    assert _docker_container_memory("1.5G") == 1536


@pytest.mark.parametrize(
    "value",
    ["1.5M", "1.1M", "0.5M", "1K", f"{2**63}M"],
)
def test_container_memory_rejects_fractional_sub_mib_and_overflow(value):
    with pytest.raises(ConfigError):
        _docker_container_memory(value)


def test_container_memory_rejects_integer_overflow():
    with pytest.raises(ConfigError, match="out of range"):
        _docker_container_memory(2**63)


@pytest.mark.parametrize("value, mib", [("4G", 4096), ("4g", 4096), (512, 512)])
def test_container_shm_size_in_mib(value, mib):
    raw = base_raw(container={"runtime": "docker", "shm-size": value})
    assert parse_config(raw).targets["hal"].container.shm_size_mib == mib


@pytest.mark.parametrize(
    "runtime, value",
    [
        ("apptainer", "4G"),
        ("docker", ""),
        ("docker", "0"),
        ("docker", 0),
        ("docker", True),
        ("docker", "1.5M"),
    ],
)
def test_container_shm_size_rejected(runtime, value):
    raw = base_raw(container={"runtime": runtime, "shm-size": value})
    with pytest.raises(ConfigError, match=r"targets\.hal\.container\.shm-size"):
        parse_config(raw)


@pytest.mark.parametrize(
    "runtime, memory, swap",
    [
        ("apptainer", None, "1G"),
        ("docker", "1G", ""),
        ("docker", "1G", 0),
        ("docker", "1G", "-1"),
        ("docker", "1G", "512M"),
        ("docker", "0", "4G"),
        ("docker", None, "4G"),
    ],
)
def test_container_memory_swap_rejected(runtime, memory, swap):
    container = {"runtime": runtime, "memory-swap": swap}
    if memory is not None:
        container["memory"] = memory
    with pytest.raises(ConfigError, match=r"container\.memory-swap"):
        parse_config(base_raw(container=container))


@pytest.mark.parametrize("key", ["shm-size", "memory-swap"])
def test_container_sizes_rejected_on_slurm_target(key):
    raw = _canonical_v2_raw()
    raw["targets"]["site"]["container"].update(
        {"runtime": "docker", "memory": "1G", key: "1G"}
    )
    with pytest.raises(ConfigError, match=f"{key} is not supported on a Slurm"):
        parse_config(raw)


@pytest.mark.parametrize("literal", ["nan", "inf", "-inf"])
def test_toml_non_finite_number_rejected(tmp_path, literal):
    path = tmp_path / "config.toml"
    path.write_text(
        f"config-version = 2\n[server]\nrequest_timeout = {literal}\n"
    )
    with pytest.raises(ConfigError, match="finite number"):
        load_config(path)


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_non_finite_target_timeout_rejected(value):
    with pytest.raises(ConfigError, match="finite number"):
        parse_config(base_raw(provision_timeout=value))


def test_negative_timeouts_rejected(tmp_path):
    path = tmp_path / "config.toml"
    path.write_text("config-version = 2\n[server]\nrequest_timeout = -1.0\n")
    with pytest.raises(ConfigError, match=">= 0"):
        load_config(path)
    with pytest.raises(ConfigError, match=">= 0"):
        parse_config(base_raw(provision_timeout=-0.5))
    raw = base_raw()
    raw["ssh"] = {"connect_timeout": -1}
    with pytest.raises(ConfigError, match=">= 0"):
        parse_config(raw)



# -- shipped example ---------------------------------------------------------

def test_config_example_loads_as_complete_v2():
    example = Path(__file__).resolve().parents[1] / "config.example.toml"
    config = load_config(example)
    assert config.config_version == 2
    assert config.clients
    assert config.targets


def test_shipped_examples_placement_blocks_load_when_uncommented(tmp_path):
    repo = Path(__file__).resolve().parents[1]
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '[tokens]\n'
        'alpaka = "token-alpaka"\n'
        'restricted = "token-restricted"\n'
        'newci = "token-newci"\n'
    )
    header = "# [targets.rosi.queues.gpu-v100.placement]"
    for rel in ("config.example.toml", "examples/config-v2.example.toml"):
        text = (repo / rel).read_text()
        assert header in text, rel
        lines = text.splitlines()
        start = lines.index(header)
        active = [header[2:]]
        for line in lines[start + 1 : start + 5]:
            assert line.startswith("# "), (rel, line)
            active.append(line[2:])
        joined = "\n".join(active)
        for key in ("mode =", "allowed-constraints =", "nodelist-nodes =", "excludable-nodes ="):
            assert key in joined, (rel, key)
        variant_path = tmp_path / rel.replace("/", "_")
        variant_path.write_text(
            text.replace(
                "\n".join(lines[start : start + 5]),
                "\n".join(active),
                1,
            )
        )
        config = load_config(variant_path, token_file=str(tokens))
        placement = config.policy_snapshot.targets["rosi"].queues[
            "gpu-v100"
        ].placement
        assert placement.mode == "allow"
        assert placement.allowed_constraints == ()
        assert placement.nodelist_nodes == ()
        assert placement.excludable_nodes == ()


def test_shipped_v2_examples_load(tmp_path):
    repo = Path(__file__).resolve().parents[1]
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '[tokens]\n'
        'alpaka = "token-alpaka"\n'
        'restricted = "token-restricted"\n'
        'newci = "token-newci"\n'
    )
    for rel in (
        "config.example.toml",
        "examples/config-v2.example.toml",
        "examples/manual-connect-recovery.toml",
        "examples/non-slurm-docker-host.toml",
        "examples/slurm-gpu-apptainer.toml",
    ):
        config = load_config(repo / rel, token_file=str(tokens))
        assert config.config_version == 2


_EMPTY_TABLE_BASE_TOML = textwrap.dedent(
    """\
    config-version = 2

    [clients.alpaka]
    token = "secret"

    [clients.alpaka.access.hal]
    max-jobs = 1

    [targets.hal]
    native_access = true
    ssh_targets = ["hal"]
    remote_host = "127.0.0.1"
    remote_port = 2222
    user = "agent"
    host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
    """
)

_EMPTY_ENV_TABLE_BASE_TOML = textwrap.dedent(
    """\
    config-version = 2

    [targets.host]
    ssh_targets = ["host"]
    user = "me"
    client_key = "/tmp/key"
    host_key_check = "off"

    [targets.host.container]
    runtime = "docker"
    storage-root = "/srv/computemcp"
    image = "ubuntu:24.04"

    [targets.host.bundle]
    source = "computemcp-container"

    [targets.host.environments.a]

    [clients.one]
    token = "one"

    [clients.one.access."host.a"]
    max-jobs = 1
    """
)


@pytest.mark.parametrize(
    ("snippet", "needle"),
    [
        ("[clients.alpaka.allowed_queues]", "allowed_queues"),
        ("[clients.alpaka.job_limits]", "job_limits"),
        ("[clients.alpaka.unknown]", "unknown"),
        ("[targets.hal.allowed_queues]", "allowed_queues"),
        ("[targets.hal.job_limits]", "job_limits"),
        ("[targets.hal.unknown]", "unknown"),
        ("[targets.hal.queues.q1.bindings]", "bindings"),
        ("[targets.hal.queues.q1.unknown]", "unknown"),
    ],
)
def test_empty_legacy_unknown_tables_rejected_entry_and_include(
    tmp_path, snippet, needle
):
    entry_text = _EMPTY_TABLE_BASE_TOML + "\n" + snippet + "\n"
    with pytest.raises(ConfigError, match=needle):
        parse_config(tomllib.loads(entry_text))

    entry = tmp_path / "entry.toml"
    entry.write_text(entry_text)
    with pytest.raises(ConfigError, match=needle):
        load_config(entry)

    included = tmp_path / "included.toml"
    included.write_text(snippet + "\n")
    entry_include = tmp_path / "entry-include.toml"
    entry_include.write_text(
        'include = ["included.toml"]\n' + _EMPTY_TABLE_BASE_TOML
    )
    with pytest.raises(ConfigError, match=needle):
        load_config(entry_include)


@pytest.mark.parametrize(
    ("snippet", "needle"),
    [
        ("[targets.host.environments.a.unknown]", "unknown"),
        ("[targets.host.environments.a.allowed_queues]", "allowed_queues"),
    ],
)
def test_empty_unknown_tables_in_environments_rejected_entry_and_include(
    tmp_path, snippet, needle
):
    entry_text = _EMPTY_ENV_TABLE_BASE_TOML + "\n" + snippet + "\n"
    with pytest.raises(ConfigError, match=needle):
        parse_config(tomllib.loads(entry_text))

    entry = tmp_path / "entry.toml"
    entry.write_text(entry_text)
    with pytest.raises(ConfigError, match=needle):
        load_config(entry)

    included = tmp_path / "included.toml"
    included.write_text(snippet + "\n")
    entry_include = tmp_path / "entry-include.toml"
    entry_include.write_text(
        'include = ["included.toml"]\n' + _EMPTY_ENV_TABLE_BASE_TOML
    )
    with pytest.raises(ConfigError, match=needle):
        load_config(entry_include)


def test_documented_v2_empty_tables_remain_accepted(tmp_path):
    text = textwrap.dedent(
        """\
        config-version = 2

        [presets]
        [resource_pools]

        [targets.host]
        ssh_targets = ["host"]
        user = "me"
        client_key = "/tmp/key"
        host_key_check = "off"

        [targets.host.container]
        runtime = "docker"
        storage-root = "/srv/computemcp"
        image = "ubuntu:24.04"

        [targets.host.bundle]
        source = "computemcp-container"

        [targets.host.environments.a]

        [clients.one]
        token = "one"

        [clients.one.access]
        [clients.one.presets]
        """
    )
    raw = tomllib.loads(text)
    parsed = parse_config(raw)
    assert set(parsed.targets) == {"host", "host.a"}
    assert parsed.clients["one"].targets == ()
    assert dict(parsed.preset_definitions) == {}

    path = tmp_path / "config.toml"
    path.write_text(text)
    loaded = load_config(path)
    assert set(loaded.targets) == {"host", "host.a"}
    assert loaded.clients["one"].targets == ()
    assert dict(loaded.preset_definitions) == {}


def test_names_with_a_dot_survive_loading(tmp_path):
    path = tmp_path / "config.toml"
    path.write_text(
        'config-version = 2\n'
        '[targets."host.a"]\nuser = "me"\nnative_access = true\n'
        '[clients.one]\ntoken = "one"\n'
        '[clients.one.access."host.a"]\nmax-jobs = 2\n'
    )
    config = load_config(path)
    assert config.targets["host.a"].user == "me"
    assert config.clients["one"].job_limit("host.a") == 2


# -- Slurm policy clean-start rejection / legacy non-policy behavior ---------

def test_c01_legacy_config_unknown_keys_and_slurm_are_rejected():
    for mutate in (
        lambda r: r.__setitem__("unknown_top_level", {"note": "x"}),
        lambda r: r["server"].__setitem__("unknown_server_key", 1),
        lambda r: r["clients"]["alpaka"].__setitem__("unknown_client_key", "x"),
        lambda r: r["targets"]["hal"].__setitem__("extra_target_key", "x"),
    ):
        raw = base_raw()
        mutate(raw)
        with pytest.raises(ConfigError, match="unknown key"):
            parse_config(raw)
    raw = base_raw(slurm={"sbatch": {"partition": "gpu"}})
    with pytest.raises(ConfigError, match="unprofiled Slurm target"):
        parse_config(raw)
    # No versionless permissive parser remains.
    legacy = base_raw()
    legacy.pop("config-version")
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(legacy)


def test_c01_legacy_policy_markers_rejected():
    for key, value in (
        ("allowed_queues", {}),
        ("queue_limits", {}),
        ("slurm_discovery", {}),
        ("slurm_tests", {}),
        ("shared_create", {}),
        ("targets", ["hal"]),
        ("job_limits", {"hal": 1}),
    ):
        raw = base_raw()
        raw["clients"]["alpaka"][key] = value
        with pytest.raises(ConfigError, match=key):
            parse_config(raw)
    # Versionless configs carrying those markers fail on the missing version.
    legacy = base_raw()
    legacy.pop("config-version")
    legacy["resource_pools"] = {}
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(legacy)

def test_legacy_stage_syntax_on_unprofiled_target_rejected():
    raw = base_raw(
        slurm={
            "sbatch": {"partition": "gpu", "export": "NONE"},
            "srun": {"ntasks-per-node": 1},
        }
    )
    with pytest.raises(ConfigError, match="unprofiled Slurm target"):
        parse_config(raw)

def test_c03_drafts_and_pagination_tables_strict_and_bounded():
    raw = base_raw()
    raw["drafts"] = {
        "lifetime-minutes": 30,
        "attempt-budget": 5,
        "min-interval-seconds": 0,
    }
    raw["pagination"] = {
        "default": 100,
        "max": 500,
        "cursor-ttl-seconds": 600,
        "cursor-max-offset": 100,
    }
    cfg = parse_config(raw)
    assert cfg.policy_snapshot.draft_defaults.attempt_budget == 5
    assert cfg.policy_snapshot.pagination.max == 500
    assert cfg.policy_snapshot.pagination.cursor_max_offset == 100
    raw = base_raw()
    raw["drafts"] = {"unknown": 1}
    with pytest.raises(ConfigError, match="unknown key"):
        parse_config(raw)
    raw = base_raw()
    raw["pagination"] = {"default": 500, "max": 100}
    with pytest.raises(ConfigError, match="pagination.max"):
        parse_config(raw)
    raw = base_raw()
    raw["drafts"] = {"lifetime-minutes": True}
    with pytest.raises(ConfigError):
        parse_config(raw)


def _worked_example_toml() -> str:
    return textwrap.dedent(
        """
        [targets.rosi-long]
        ssh_targets = ["rosi"]
        user = "agent"
        client_key = "/home/operator/.ssh/computemcp_container"
        host_key_sha256 = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"

        [targets.rosi-long.node]
        cpus = 96
        gpus = 4
        memory = "256000M"

        [targets.rosi-long.slurm]
        resource-pool = "pool"

        [targets.rosi-long.container]
        runtime = "apptainer"
        storage-root = "/scratch/operator/rosi-long"
        image = "docker://ubuntu:24.04"
        """
    )


def test_c05_legacy_unprofiled_include_is_rejected(tmp_path):
    systems = tmp_path / "systems"
    systems.mkdir()
    (systems / "rosi-long.toml").write_text(_worked_example_toml())
    root = tmp_path / "gateway.toml"
    root.write_text(
        'include = ["systems/rosi-long.toml"]\n\n'
        '[clients.ci]\n'
        'token = "ci-secret"\n'
        'targets = ["rosi-long"]\n'
    )
    with pytest.raises(ConfigError, match="config-version = 2"):
        load_config(root)
    root.write_text(
        'config-version = 2\n'
        'include = ["systems/rosi-long.toml"]\n\n'
        '[clients.ci]\n'
        'token = "ci-secret"\n'
        '[clients.ci.access.rosi-long]\n'
        'max-jobs = 1\n'
    )
    with pytest.raises(ConfigError, match="unprofiled Slurm target"):
        load_config(root)


# ---------------------------------------------------------------------------
# C01 legacy config-version regression
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("version", [1, 3, "2", True, None])
def test_c01_unsupported_config_version_rejected(version):
    raw = base_raw()
    raw["config-version"] = version
    with pytest.raises(ConfigError, match="config-version"):
        parse_config(raw)


def test_c01_versionless_v2_markers_rejected():
    raw = base_raw()
    raw.pop("config-version")
    raw["targets"]["hal"]["queues"] = {}
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(raw)
    raw = base_raw()
    raw.pop("config-version")
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(raw)


def test_c01_config_version_only_allowed_in_entry_file(tmp_path: Path):
    included = tmp_path / "included.toml"
    included.write_text("config-version = 2\n")
    entry = tmp_path / "config.toml"
    entry.write_text('include = ["included.toml"]\n')
    with pytest.raises(ConfigError, match="entry config file"):
        load_config(entry)
    # A v2 include graph loads only when the entry declares the version.
    included.write_text(
        '[targets.hal]\ntransport = "direct"\nuser = "agent"\n'
        "native_access = true\n"
    )
    entry.write_text(
        'include = ["included.toml"]\n'
        '[clients.alpaka]\ntoken = "secret"\ntargets = ["hal"]\n'
    )
    with pytest.raises(ConfigError, match="config-version = 2"):
        load_config(entry)
    entry.write_text(
        'config-version = 2\ninclude = ["included.toml"]\n'
        '[clients.alpaka]\ntoken = "secret"\n'
        '[clients.alpaka.access.hal]\nmax-jobs = 1\n'
    )
    cfg = load_config(entry)
    assert cfg.config_version == 2
    assert "hal" in cfg.targets


def test_mapping_cpus_per_node_ntasks_on_unprofiled_target_rejected():
    raw = base_raw(
        node={"cpus": 24, "gpus": 4, "memory": "378000M"},
        allocation={"max-nodes": 2},
        slurm={
            "sbatch": {"ntasks": 1},
            "sbatch-map": {"cpus-per-node": "cpus-per-task"},
        },
    )
    with pytest.raises(ConfigError, match="unprofiled Slurm target"):
        parse_config(raw)


# -- strict TOML type and range validation ----------------------------------


@pytest.mark.parametrize(
    "mutate",
    [
        lambda r: r["server"].__setitem__("allow_enrollment", "false"),
        lambda r: r["server"].__setitem__("port", True),
        lambda r: r["server"].__setitem__("port", 0),
        lambda r: r["server"].__setitem__("port", 65536),
        lambda r: r["server"].__setitem__("max_body_bytes", "1"),
        lambda r: r["server"].__setitem__("enroll_max_pending", True),
        lambda r: r["ssh"].__setitem__("internal_port_min", True),
        lambda r: r["ssh"].__setitem__("internal_port_max", 70000),
        lambda r: r["ssh"].__setitem__("connect_timeout", "10"),
        lambda r: r["sessions"].__setitem__("max_per_client", True),
        lambda r: r["sessions"].__setitem__("idle_timeout", "5"),
        lambda r: r["auth"].__setitem__("token_file", 5),
        lambda r: r["clients"]["alpaka"].__setitem__("label", 5),
        lambda r: r["clients"]["alpaka"].__setitem__("token", 5),
        lambda r: r["clients"]["alpaka"].__setitem__("token_hash", 5),
        lambda r: r["targets"]["hal"].__setitem__("interactive_auth", "false"),
        lambda r: r["targets"]["hal"].__setitem__("auto_connect", "false"),
        lambda r: r["targets"]["hal"].__setitem__("route_control", 1),
        lambda r: r["targets"]["hal"].__setitem__("route_control", "admin"),
        lambda r: r["targets"]["hal"].__setitem__("remote_port", True),
        lambda r: r["targets"]["hal"].__setitem__("remote_port", 70000),
        lambda r: r["targets"]["hal"].__setitem__("ssh_targets", "hal"),
        lambda r: r["targets"]["hal"].__setitem__("provision_command", "/bin/x"),
        lambda r: r["targets"]["hal"].__setitem__("close_command", "scancel"),
        lambda r: r["targets"]["hal"].__setitem__("connect_command", "/bin/up"),
        lambda r: r["targets"]["hal"].__setitem__(
            "host_key_algorithms", "ssh-ed25519"
        ),
        lambda r: r["targets"]["hal"].__setitem__("connect_backoff_initial", "1"),
        lambda r: r["targets"]["hal"].__setitem__(
            "container", {"runtime": "apptainer", "sandbox": "false"}
        ),
        lambda r: r["targets"]["hal"].__setitem__(
            "container", {"runtime": "apptainer", "gpus": "nvidia"}
        ),
    ],
)
def test_strict_toml_types_reject_coercion_and_wrong_ranges_v1(mutate):
    raw = base_raw()
    raw.setdefault("ssh", {})
    raw.setdefault("sessions", {})
    mutate(raw)
    with pytest.raises(ConfigError):
        parse_config(raw)


def test_strict_toml_root_and_target_command_arrays_reject_strings():
    raw = base_raw()
    raw["server"] = "not-a-table"
    with pytest.raises(ConfigError, match="server"):
        parse_config(raw)

    raw = base_raw()
    raw["targets"]["hal"]["provision_command"] = "/bin/x"
    with pytest.raises(ConfigError, match=r"provision_command.*array of strings"):
        parse_config(raw)

    raw = base_raw()
    raw["targets"]["hal"]["ssh_targets"] = "hal"
    with pytest.raises(ConfigError, match=r"ssh_targets.*array of strings"):
        parse_config(raw)


def test_append_client_and_token_hash_dotted_ids_round_trip(tmp_path):
    import tomllib

    from compute_mcp.auth import hash_token
    from compute_mcp.config import append_client, append_token_hash

    cfg = tmp_path / "config.toml"
    cfg.write_text(
        textwrap.dedent(
            """\
            # operator comment, must be preserved
            config-version = 2

            [targets."site.a"]
            transport = "direct"
            remote_host = "127.0.0.1"
            remote_port = 9
            user = "agent"
            host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
            native_access = true
            """
        )
    )
    tok = tmp_path / "tokens.toml"
    append_token_hash(tok, "ci.bot", "plain", create=True)
    append_client(cfg, "ci.bot", label="Bot", access={"site.a": {"max-jobs": 1}})
    text = cfg.read_text()
    assert "# operator comment, must be preserved" in text
    assert '[clients."ci.bot"]' in text
    assert "[clients.ci.bot]" not in text
    parsed = tomllib.loads(text)
    assert set(parsed["clients"]) == {"ci.bot"}
    assert "ci" not in parsed["clients"]
    assert set(parsed["targets"]) == {"site.a"}
    assert "site" not in parsed["targets"]
    loaded = load_config(cfg, token_file=str(tok))
    assert set(loaded.clients) == {"ci.bot"}
    assert set(loaded.targets) == {"site.a"}
    assert loaded.clients["ci.bot"].may_access("site.a")
    assert tomllib.loads(tok.read_text())["tokens"]["ci.bot"] == hash_token("plain")


# ---------------------------------------------------------------------------
# Policy/config regressions
# ---------------------------------------------------------------------------

_CANONICAL_PIN = "SHA256:" + "A" * 43
_CANONICAL_ROUTE_PIN = "SHA256:" + "B" * 43


def _canonical_v2_raw() -> dict:
    return {
        "config-version": 2,
        "resource_pools": {
            "pool": {
                "max-active-jobs": 4,
                "max-total-nodes": 4,
                "max-total-gpus": 16,
                "max-total-cpus": 192,
                "max-total-memory": "1200000M",
                "max-submissions-per-minute": 10,
                "max-inspections-per-minute": 30,
                "max-tests-per-minute": 4,
            }
        },
        "targets": {
            "site": {
                "ssh_targets": ["site"],
                "user": "site-login",
                "container_user": "ubuntu",
                "client_key": "/home/operator/.ssh/computemcp",
                "route_host_key_sha256": _CANONICAL_ROUTE_PIN,
                "host_key_check": "on",
                "job_transport": "mux",
                "home_base": "/scratch/operator/homes",
                "root_mode": "fakeroot",
                "bundle": {"source": "computemcp-container"},
                "container": {
                    "runtime": "apptainer",
                    "storage-root": "/scratch/operator/computemcp",
                    "image": "docker://ubuntu:24.04",
                    "gpus": ["nvidia"],
                    "build-location": "login",
                },
                "allocation": {
                    "single-node": "gpu-proportional",
                    "multi-node": "full",
                    "max-nodes": 2,
                },
                "slurm": {
                    "resource-pool": "pool",
                    "default-queue": "q1",
                    "inspect": {
                        "operations": ["partitions"],
                        "fields": [],
                    },
                    "sbatch": {
                        "ntasks-per-node": 1,
                        "mapping": {
                            "nodes": "nodes",
                            "gpus-per-node": "gres",
                            "cpus-per-node": "cpus-per-task",
                            "memory-per-node": "mem",
                        },
                    },
                    "srun": {
                        "ntasks-per-node": 1,
                        "cpu-bind": "none",
                        "mapping": {
                            "nodes": "nodes",
                            "cpus-per-node": "cpus-per-task",
                        },
                    },
                },
                "queues": {
                    "q1": {
                        "partition": "p1",
                        "account": "acct",
                        "qos": "normal",
                        "default-environment": "dev",
                        "default-time": "01:00:00",
                        "limits": {"nodes": 1, "time": "02:00:00"},
                        "node": {
                            "cpus": 48,
                            "gpus": 4,
                            "memory": "300000M",
                        },
                        "environments": {
                            "dev": {
                                "architecture": "x86_64",
                                "root_mode": "fakeroot",
                                "host_key_sha256": _CANONICAL_PIN,
                                "gpus-per-node": 1,
                                "walltime": "01:00:00",
                            }
                        },
                    }
                },
            }
        },
        "clients": {
            "ci": {
                "token": "ci-token",
                "access": {"site": {"max-jobs": 1, "queues": {"q1": {}}}},
            }
        },
    }


def test_canonical_v2_fixture_loads():
    cfg = parse_config(_canonical_v2_raw())
    assert cfg.targets["site"].slurm_policy.queues["q1"].partition == "p1"


@pytest.mark.parametrize("nodes_value", ("\u00b2", "\u0663"))
def test_canonical_load_rejects_unicode_digit_manual_nodes(nodes_value):
    raw = _canonical_v2_raw()
    sbatch = raw["targets"]["site"]["slurm"]["sbatch"]
    del sbatch["ntasks-per-node"]
    sbatch["ntasks"] = 1
    sbatch["nodes"] = nodes_value
    with pytest.raises(ConfigError, match="positive ASCII integer"):
        parse_config(raw)


def test_canonical_load_rejects_long_ascii_digit_manual_nodes():
    raw = _canonical_v2_raw()
    sbatch = raw["targets"]["site"]["slurm"]["sbatch"]
    del sbatch["ntasks-per-node"]
    sbatch["ntasks"] = 1
    sbatch["nodes"] = "9" * 5000
    with pytest.raises(ConfigError, match="out of range"):
        parse_config(raw)


@pytest.mark.parametrize(
    "value",
    [
        "1.0000000000000000000000000001G",
        "1.00000000000000000000000000001K",
    ],
)
def test_parse_memory_mib_exact_rejects_long_fraction_precision_loss(value):
    with pytest.raises(ConfigError, match="without rounding"):
        parse_memory_mib_exact(value)


def test_parse_memory_mib_exact_keeps_exact_fraction():
    assert parse_memory_mib_exact("1.5G") == 1536
    assert parse_memory_mib_exact("0.5G") == 512


def test_parse_duration_rejects_huge_digit_input_without_valueerror():
    with pytest.raises(ConfigError):
        parse_duration_minutes_exact("1" * 5000)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("1-12", 2160),
        ("1-12:30", 2190),
        ("2-00", 2880),
        ("0-01", 60),
        ("1-12:00:00", 2160),
    ],
)
def test_parse_duration_accepts_day_hour_forms(value, expected):
    assert parse_duration_minutes_exact(value) == expected


@pytest.mark.parametrize(
    "value",
    [
        "1-12.5",
        "1-12:30.5",
        "1-24",
        "1-12:60",
        "1-12:30:60",
        "0-00",
        "-1-12",
        "1--12",
    ],
)
def test_parse_duration_rejects_fractional_and_invalid_day_hour_forms(value):
    with pytest.raises(ConfigError):
        parse_duration_minutes_exact(value)


def test_literal_and_target_names_reject_trailing_newline():
    with pytest.raises(ConfigError):
        validate_literal_name("gpu\n")
    with pytest.raises(ConfigError):
        validate_target_name("site\n")


def test_canonical_target_rejects_provision_command_and_stub_also():
    raw = _canonical_v2_raw()
    raw["targets"]["site"]["provision_command"] = ["/bin/prov"]
    with pytest.raises(ConfigError, match="provision_command"):
        parse_config(raw)

    stub = _canonical_v2_raw()
    target = stub["targets"]["site"]
    target.pop("bundle")
    target["provision_command"] = ["/bin/prov"]
    target["queues"] = {"q1": {}}
    target["slurm"].pop("default-queue")
    stub["clients"]["ci"]["access"]["site"] = {"queues": {"q1": {}}}
    with pytest.raises(ConfigError, match="provision_command"):
        parse_config(stub)


def test_canonical_layout_rejects_state_and_deploy_overlap_with_configured_homes():
    raw = _canonical_v2_raw()
    env_home = "/scratch/operator/homes/site/queues/q1/environments/dev"
    raw["targets"]["site"]["container"]["storage-root"] = env_home + "/state"
    with pytest.raises(ConfigError, match="overlaps the state path"):
        parse_config(raw)

    raw = _canonical_v2_raw()
    raw["targets"]["site"]["container"]["host-home"] = (
        "/scratch/operator/computemcp/site/state/agents/ci"
    )
    with pytest.raises(ConfigError, match="overlaps the state path"):
        parse_config(raw)

    raw = _canonical_v2_raw()
    raw["targets"]["site"]["bundle"]["deploy-dir"] = env_home + "/deploy"
    with pytest.raises(ConfigError, match="overlaps the deploy"):
        parse_config(raw)

    # Deploy-dir and the target state tree must not overlap each other.
    state_path = "/scratch/operator/computemcp/site/state"
    for deploy_dir in (
        state_path,
        state_path + "/bundle",
        "/scratch/operator/computemcp/site",
    ):
        raw = _canonical_v2_raw()
        raw["targets"]["site"]["bundle"]["deploy-dir"] = deploy_dir
        with pytest.raises(ConfigError, match="overlaps the state path"):
            parse_config(raw)

    # Traversal in deploy-dir must be rejected instead of hiding an overlap.
    raw = _canonical_v2_raw()
    raw["targets"]["site"]["bundle"]["deploy-dir"] = (
        "/scratch/operator/computemcp/../homes/site/queues/q1/"
        "environments/dev/deploy"
    )
    with pytest.raises(ConfigError, match="deploy_dir"):
        parse_config(raw)


@pytest.mark.parametrize(
    "deploy_dir",
    [
        "relative/deploy",
        "/scratch/../deploy",
        "/scratch//deploy",
        "/scratch/./deploy",
        "/scratch/deploy//",
        "$HOME/../deploy",
        "~/../deploy",
        "/",
    ],
)
def test_v2_canonical_deploy_dir_validated_at_config_load(deploy_dir):
    raw = _canonical_v2_raw()
    raw["targets"]["site"]["bundle"]["deploy-dir"] = deploy_dir
    with pytest.raises(ConfigError, match="deploy_dir"):
        parse_config(raw)


def test_v2_canonical_deploy_dir_normalizes_trailing_slash():
    raw = _canonical_v2_raw()
    raw["targets"]["site"]["bundle"]["deploy-dir"] = (
        "/scratch/operator/deploy/"
    )
    target = parse_config(raw).targets["site"]
    assert target.bundle.deploy_dir == "/scratch/operator/deploy"


def test_exclusive_queue_rejects_smaller_local_node_than_base_node():
    raw = _canonical_v2_raw()
    target = raw["targets"]["site"]
    target["node"] = {"cpus": 96, "gpus": 4, "memory": "256000M"}
    target["allocation"]["single-node"] = "exclusive"
    queue = target["queues"]["q1"]
    queue["node"] = {"cpus": 24, "gpus": 1, "memory": "64000M"}
    with pytest.raises(ConfigError, match="exclusive allocation"):
        parse_config(raw)

    # A non-exclusive queue may still describe a smaller partition slice.
    raw["targets"]["site"]["allocation"]["single-node"] = "gpu-proportional"
    cfg = parse_config(raw)
    assert cfg.targets["site"].slurm_policy.queues["q1"].node.cpus == 24


def test_managed_stages_reject_array_values_and_unlisted_srun_options():
    raw = _canonical_v2_raw()
    raw["targets"]["site"]["slurm"]["sbatch"]["constraint"] = ["a", "b"]
    with pytest.raises(ConfigError, match="must be a scalar"):
        parse_config(raw)

    raw = _canonical_v2_raw()
    raw["targets"]["site"]["slurm"]["srun"]["cpu-bind"] = ["none", "cores"]
    with pytest.raises(ConfigError, match="must be a scalar"):
        parse_config(raw)

    for option, value, needle in (
        ("chdir", "/tmp", "not permitted"),
        ("uid", 0, "not permitted"),
        ("bind", "cores", "unsupported srun option"),
        ("export-file", "/tmp/x", "not permitted"),
    ):
        raw = _canonical_v2_raw()
        raw["targets"]["site"]["slurm"]["srun"][option] = value
        with pytest.raises(ConfigError, match=needle):
            parse_config(raw)


def test_inspection_and_pagination_bounds_rejected_at_config_load():
    raw = _canonical_v2_raw()
    raw["targets"]["site"]["slurm"]["inspect"]["timeout-seconds"] = 121
    with pytest.raises(ConfigError, match="timeout-seconds"):
        parse_config(raw)

    raw = _canonical_v2_raw()
    raw["targets"]["site"]["slurm"]["inspect"]["max-output-bytes"] = 1048577
    with pytest.raises(ConfigError, match="max-output-bytes"):
        parse_config(raw)

    raw = _canonical_v2_raw()
    raw["targets"]["site"]["slurm"]["inspect"]["timeout-seconds"] = 120
    raw["targets"]["site"]["slurm"]["inspect"]["max-output-bytes"] = 1048576
    parse_config(raw)

    raw = _canonical_v2_raw()
    raw["pagination"] = {"default": 500, "max": 501}
    with pytest.raises(ConfigError, match="pagination.max"):
        parse_config(raw)

    raw = _canonical_v2_raw()
    raw["pagination"] = {"default": 500, "max": 500}
    assert parse_config(raw).policy_snapshot.pagination.max == 500


def test_target_login_key_rejected():
    raw = _canonical_v2_raw()
    raw["targets"]["site"]["login"] = "elsewhere"
    with pytest.raises(ConfigError, match="unknown key.*login"):
        parse_config(raw)


def test_queue_test_policy_inherits_global_draft_defaults_and_explicit_overrides():
    raw = _canonical_v2_raw()
    raw["drafts"] = {"attempt-budget": 7, "min-interval-seconds": 9}
    raw["targets"]["site"]["queues"]["q1"]["test"] = {
        "pairs": [{"account": "acct", "qos": "normal"}],
        "max-nodes": 1,
        "max-gpus-per-node": 1,
        "max-cpus-per-node": 16,
        "max-mem-per-node": "64000M",
        "max-time": "00:10:00",
    }
    test_policy = parse_config(raw).targets["site"].slurm_policy.queues["q1"].test
    assert (test_policy.max_attempts_per_draft, test_policy.min_interval_seconds) == (7, 9)

    raw["targets"]["site"]["queues"]["q1"]["test"].update(
        {"max-attempts-per-draft": 3, "min-interval-seconds": 4}
    )
    test_policy = parse_config(raw).targets["site"].slurm_policy.queues["q1"].test
    assert (test_policy.max_attempts_per_draft, test_policy.min_interval_seconds) == (3, 4)


def test_test_policy_site_default_sentinel_requires_explicit_token():
    raw = _canonical_v2_raw()
    raw["targets"]["site"]["queues"]["q1"]["test"] = {
        "pairs": [{"account": "@site-default", "qos": "normal"}],
        "max-nodes": 1,
        "max-gpus-per-node": 1,
        "max-cpus-per-node": 16,
        "max-mem-per-node": "64000M",
        "max-time": "00:10:00",
    }
    test_policy = parse_config(raw).targets["site"].slurm_policy.queues["q1"].test
    assert test_policy.pairs == (("@site-default", "normal"),)

    raw_lists = _canonical_v2_raw()
    raw_lists["targets"]["site"]["queues"]["q1"]["test"] = {
        "accounts": ["@site-default"],
        "qos": ["normal"],
        "max-nodes": 1,
        "max-gpus-per-node": 1,
        "max-cpus-per-node": 16,
        "max-mem-per-node": "64000M",
        "max-time": "00:10:00",
    }
    list_policy = parse_config(raw_lists).targets["site"].slurm_policy.queues["q1"].test
    assert list_policy.pairs is None
    assert list_policy.accounts == ("@site-default",)
    assert list_policy.qos == ("normal",)

    stub = _canonical_v2_raw()
    target = stub["targets"]["site"]
    target.pop("bundle")
    target["queues"] = {
        "stub": {
            "test": {
                "pairs": [{"account": "@site-default", "qos": "normal"}],
                "max-nodes": 1,
                "max-gpus-per-node": 1,
                "max-cpus-per-node": 16,
                "max-mem-per-node": "64000M",
                "max-time": "00:10:00",
            }
        }
    }
    target["slurm"].pop("default-queue")
    stub["clients"]["ci"]["access"]["site"] = {"queues": {"stub": {}}}
    with pytest.raises(ConfigError, match="@site-default"):
        parse_config(stub)


def _run_writer_while_lock_held(lock_path, writer):
    import fcntl
    import threading

    done = threading.Event()
    results = []
    errors = []

    def run():
        try:
            results.append(writer())
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)
        finally:
            done.set()

    lock_path.parent.mkdir(parents=True, exist_ok=True)
    handle = open(lock_path, "a+")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        thread = threading.Thread(target=run)
        thread.start()
        assert not done.wait(0.3), "writer did not wait for the config lock"
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        assert done.wait(5), "writer did not resume after lock release"
        thread.join(5)
    finally:
        handle.close()
    if errors:
        raise errors[0]
    return results[0] if results else None


def test_config_writers_share_persistent_config_lock(tmp_path):
    from compute_mcp.auth import hash_token
    from compute_mcp.config import (
        append_client,
        append_include,
        append_token_hash,
    )

    cfg = tmp_path / "config.toml"
    secret_tokens = tmp_path / "secret-tokens.toml"
    secret_tokens.write_text("[tokens]\n", encoding="utf-8")
    append_token_hash(secret_tokens, "newci", "plain")
    _write_base_config(
        cfg, extra=f'\n[auth]\ntoken_file = "{secret_tokens}"\n'
    )
    lock_path = cfg.with_name(cfg.name + ".lock")
    inode = _run_writer_while_lock_held(
        lock_path,
        lambda: append_client(
            cfg, "newci", access={"hal": {"max-jobs": 1}}
        ),
    )
    assert inode is None
    assert "[clients.newci]" in cfg.read_text()
    assert lock_path.exists()
    lock_inode = lock_path.stat().st_ino

    tok = tmp_path / "tokens.toml"
    tok.write_text("[tokens]\n", encoding="utf-8")
    token_lock = tok.with_name(tok.name + ".lock")
    _run_writer_while_lock_held(
        token_lock,
        lambda: append_token_hash(tok, "ci", "plain"),
    )
    assert hash_token("plain") in tok.read_text()
    assert token_lock.exists()

    include_root = tmp_path / "include"
    include_root.mkdir()
    include_cfg = _include_base(include_root)
    include_lock = include_cfg.with_name(include_cfg.name + ".lock")
    _run_writer_while_lock_held(
        include_lock,
        lambda: append_include(include_cfg, "systems/a.toml"),
    )
    assert "systems/a.toml" in include_cfg.read_text()
    assert lock_path.stat().st_ino == lock_inode
    assert include_lock.exists()


def test_failed_config_writer_rollback_preserves_bytes_and_lock(tmp_path):
    from compute_mcp.config import append_client, append_token_hash

    cfg = tmp_path / "config.toml"
    secret_tokens = tmp_path / "secret-tokens.toml"
    secret_tokens.write_text("[tokens]\n", encoding="utf-8")
    append_token_hash(secret_tokens, "newci", "plain")
    _write_base_config(
        cfg, extra=f'\n[auth]\ntoken_file = "{secret_tokens}"\n'
    )
    before = cfg.read_bytes()
    lock_path = cfg.with_name(cfg.name + ".lock")
    with pytest.raises(ConfigError):
        append_client(cfg, "newci", access={"missing": {"max-jobs": 1}})
    assert cfg.read_bytes() == before
    inode = lock_path.stat().st_ino
    append_client(cfg, "newci", access={"hal": {"max-jobs": 1}})
    assert lock_path.stat().st_ino == inode
    assert "malformed" not in cfg.read_text().lower()


def test_canonical_layout_rejects_home_overlap_with_storage_and_environment():
    from compute_mcp.bundle import environment_deployment_layout

    raw = _canonical_v2_raw()
    raw["targets"]["site"]["home_base"] = "/scratch/operator/computemcp/homes"
    with pytest.raises(ConfigError, match="storage-root"):
        parse_config(raw)

    raw = _canonical_v2_raw()
    raw["targets"]["site"]["home_base"] = (
        "/scratch/operator/computemcp/site/queues/q1/environments/dev"
    )
    with pytest.raises(ConfigError, match="environment"):
        parse_config(raw)

    raw = _canonical_v2_raw()
    raw["targets"]["site"]["container"]["host-home"] = (
        "/scratch/operator/computemcp/host-home"
    )
    with pytest.raises(ConfigError, match="storage-root"):
        parse_config(raw)

    # Unset home_base derives a safe sibling base, not <environment-dir>/home.
    raw = _canonical_v2_raw()
    raw["targets"]["site"].pop("home_base")
    target = parse_config(raw).targets["site"]
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    assert layout.home_base == (
        "/scratch/operator/computemcp-homes/site/queues/q1/environments/dev"
    )
    assert layout.home_base != f"{layout.environment_dir}/home"


def test_shipped_slurm_gpu_apptainer_example_has_disjoint_homes():
    repo = Path(__file__).resolve().parents[1]
    config = load_config(
        repo / "examples" / "slurm-gpu-apptainer.toml"
    )
    target = config.targets["myTargetHost"]
    storage_root = target.container.storage_root
    assert target.home_base == "/scratch/USER/computemcp-homes"
    assert target.container.host_home == "/scratch/USER/computemcp-host-home"
    for home in (target.home_base, target.container.host_home):
        assert home != storage_root
        assert not home.startswith(storage_root.rstrip("/") + "/")
        assert not storage_root.startswith(home.rstrip("/") + "/")
        assert not home.startswith(
            f"{storage_root}/myTargetHost/queues/gpu/environments/"
        )


# -- direct config dataclass constructor validation -------------------------

@pytest.mark.parametrize(
    "kwargs",
    [
        {"remote_port": True},
        {"remote_port": False},
        {"remote_port": "2222"},
        {"remote_port": 2222.0},
        {"remote_port": None},
        {"remote_port": 0},
        {"remote_port": 65536},
        {"ssh_targets": "login"},
        {"ssh_targets": None},
        {"ssh_targets": 123},
        {"ssh_targets": ("login", 1)},
        {"ssh_targets": ["login", None]},
        {"remote_host": None},
        {"proxy_jump": 123},
    ],
)
def test_transport_config_direct_malformed_raises_config_error(kwargs):
    with pytest.raises(ConfigError):
        TransportConfig(kind="direct", **kwargs)


def test_transport_config_valid_roundtrip_and_snapshot():
    targets = ["login", "route"]
    transport = TransportConfig(
        kind="tunnel",
        remote_host="10.0.0.5",
        remote_port=2200,
        ssh_targets=targets,
        proxy_jump="jump",
    )
    assert transport.kind == "tunnel"
    assert transport.remote_host == "10.0.0.5"
    assert transport.remote_port == 2200
    assert transport.ssh_targets == ("login", "route")
    assert transport.proxy_jump == "jump"
    targets.append("mutated")
    assert transport.ssh_targets == ("login", "route")


@pytest.mark.parametrize(
    "kwargs",
    [
        {"options": None},
        {"options": ["partition"]},
        {"options": "partition=gpu"},
        {"mapping": None},
        {"mapping": ["nodes"]},
        {"mapping": "nodes=nodes"},
        {"options": {1: "gpu"}},
        {"mapping": {1: "nodes"}},
        {"account": 1},
        {"account": "acct name"},
        {"account": "acct\n--wrap=x"},
        {"account": "acct\r"},
        {"account": "acct\x00"},
    ],
)
def test_slurm_stage_config_direct_malformed_raises_config_error(kwargs):
    with pytest.raises(ConfigError):
        SlurmStageConfig(**kwargs)


def test_slurm_stage_config_valid_roundtrip_and_frozen_snapshot():
    options = {"partition": "gpu", "ntasks-per-node": 1}
    mapping = {"nodes": "nodes", "gpus-per-node": "gres"}
    stage = SlurmStageConfig(options=options, mapping=mapping, account="proj")
    assert stage.options == options
    assert stage.mapping == mapping
    assert stage.account == "proj"
    options["partition"] = "evil"
    mapping["nodes"] = "evil"
    assert stage.options["partition"] == "gpu"
    assert stage.mapping["nodes"] == "nodes"
    with pytest.raises(TypeError):
        stage.options["partition"] = "other"
    with pytest.raises(TypeError):
        stage.mapping["nodes"] = "gres"
    assert SlurmStageConfig().options == {}
    assert SlurmStageConfig().mapping == {}


def test_slurm_stage_config_deep_freezes_nested_containers():
    nested_list = ["cn1", ["cn2"]]
    nested_map = {"nested": ["a"]}
    options = {"partition": "gpu", "exclude": nested_list, "extra": nested_map}
    stage = SlurmStageConfig(options=options, mapping={"nodes": "nodes"})
    assert stage.options["exclude"] == ("cn1", ("cn2",))
    assert stage.options["extra"] == {"nested": ("a",)}
    nested_list.append("evil")
    nested_list[1].append("evil")
    nested_map["nested"].append("evil")
    assert stage.options["exclude"] == ("cn1", ("cn2",))
    assert stage.options["extra"] == {"nested": ("a",)}
    with pytest.raises(AttributeError):
        stage.options["exclude"].append("x")
    with pytest.raises(TypeError):
        stage.options["extra"]["nested"] = ("b",)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"runtime": "docker", "cpus": True},
        {"runtime": "docker", "cpus": False},
        {"runtime": "docker", "cpus": -1},
        {"runtime": "docker", "cpus": "4"},
        {"runtime": "docker", "cpus": MAX_POLICY_COUNT + 1},
        {"runtime": "docker", "memory_mib": True},
        {"runtime": "docker", "memory_mib": -1},
        {"runtime": "docker", "memory_mib": "1G"},
        {"runtime": "docker", "memory_mib": MAX_POLICY_MEMORY_MIB + 1},
        {"runtime": "apptainer", "cpus": 1},
        {"runtime": "apptainer", "memory_mib": 1024},
        {"runtime": "docker", "gpus": "nvidia"},
        {"runtime": "docker", "gpus": None},
        {"runtime": "docker", "gpus": ["nvidia", ["amd"]]},
        {"runtime": "docker", "gpus": [{"vendor": "nvidia"}]},
    ],
)
def test_container_config_direct_malformed_raises_config_error(kwargs):
    with pytest.raises(ConfigError):
        ContainerConfig(**kwargs)


def test_container_config_valid_roundtrip_and_snapshot():
    gpus = ["nvidia", "amd", "nvidia"]
    container = ContainerConfig(
        runtime="docker",
        storage_root="/scratch/x",
        image="ubuntu:24.04",
        gpus=gpus,
        host_home="/home/x",
        sandbox=True,
        build_location=" COMPUTE ",
        cpus=0,
        memory_mib=0,
    )
    assert container.runtime == "docker"
    assert container.storage_root == "/scratch/x"
    assert container.image == "ubuntu:24.04"
    assert container.gpus == ("nvidia", "amd")
    assert container.host_home == "/home/x"
    assert container.sandbox is True
    assert container.build_location == "compute"
    assert container.cpus == 0
    assert container.memory_mib == 0
    gpus.append("intel")
    assert container.gpus == ("nvidia", "amd")
    with pytest.raises(AttributeError):
        container.cpus = 2
    apptainer = ContainerConfig(runtime="apptainer")
    assert apptainer.gpus == ()
    assert apptainer.cpus is None
    assert apptainer.memory_mib is None


@pytest.mark.parametrize(
    "provision_env",
    [
        "module load apptainer",
        None,
        123,
        ("ok", 1),
        ["ok", ""],
        ["a\x00b"],
        ["a\rb"],
    ],
)
def test_bundle_config_direct_malformed_raises_config_error(provision_env):
    with pytest.raises(ConfigError):
        BundleConfig(
            source="computemcp-container", provision_env=provision_env
        )


def test_bundle_config_valid_roundtrip_and_snapshot():
    lines = ["module load apptainer", "source /etc/profile"]
    bundle = BundleConfig(
        source="computemcp-container",
        deploy_dir="/scratch/x/bundle",
        auto_deploy=False,
        provision_env=lines,
    )
    assert bundle.source == "computemcp-container"
    assert bundle.deploy_dir == "/scratch/x/bundle"
    assert bundle.auto_deploy is False
    assert bundle.provision_env == (
        "module load apptainer",
        "source /etc/profile",
    )
    lines.append("evil")
    assert bundle.provision_env == (
        "module load apptainer",
        "source /etc/profile",
    )
