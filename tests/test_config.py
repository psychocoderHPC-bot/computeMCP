# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
import textwrap
from pathlib import Path

import pytest

from compute_mcp.config import (
    ConfigError,
    TargetConfig,
    TransportConfig,
    container_login_user,
    load_config,
    load_tokens,
    parse_config,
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
        "server": {"listen": "127.0.0.1", "port": 2222},
        "auth": {},
        "clients": {"alpaka": {"token": "secret", "targets": ["hal"]}},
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


def test_v1_explicit_admin_flag_parsing_and_strict_bool():
    raw = base_raw()
    raw["clients"]["wild"] = {"token": "wild", "targets": ["*"]}
    cfg = parse_config(raw)
    wild = cfg.clients["wild"]
    assert wild.allow_all is True
    assert wild.admin is False
    assert wild.may_access("hal") is True
    assert wild.config_version == 1

    raw = base_raw()
    raw["clients"]["operator"] = {
        "token": "operator",
        "targets": ["*"],
        "admin": True,
    }
    raw["clients"]["scoped"] = {
        "token": "scoped",
        "targets": ["hal"],
        "admin": True,
    }
    cfg = parse_config(raw)
    assert cfg.clients["operator"].admin is True
    assert cfg.clients["scoped"].admin is True
    assert cfg.clients["scoped"].allow_all is False
    assert cfg.clients["scoped"].may_access("missing") is False
    assert cfg.clients["operator"].config_version == 1

    for bad in ("true", 1, 0, [], None):
        bad_raw = base_raw()
        bad_raw["clients"]["alpaka"]["admin"] = bad
        with pytest.raises(ConfigError, match="admin must be true or false"):
            parse_config(bad_raw)

    # Strict v1 accepts admin and still rejects unknown keys.
    strict = base_raw()
    strict["resource_pools"] = {}
    strict["clients"]["alpaka"]["admin"] = True
    assert parse_config(strict).clients["alpaka"].admin is True
    strict["clients"]["alpaka"]["typo"] = 1
    with pytest.raises(ConfigError, match="unknown key"):
        parse_config(strict)


def test_v1_admin_only_client_not_misclassified_as_v2():
    from compute_mcp.auth import Authenticator, is_v2_client_config

    raw = base_raw()
    raw["clients"] = {
        "operator": {"token": "operator-token", "targets": [], "admin": True}
    }
    cfg = parse_config(raw)
    operator = cfg.clients["operator"]
    assert operator.admin is True
    assert operator.config_version == 1
    assert is_v2_client_config(operator) is False
    client = Authenticator(cfg.clients).authenticate_bearer(
        "Bearer operator-token"
    )
    assert client.config_version == 1
    assert client.is_admin is True
    assert client.may_access("hal") is False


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


def test_proxy_jump_accepted_under_strict_v1_policy():
    raw = _policy_raw()
    target = raw["targets"]["rosi"]
    target["transport"] = "tunnel"
    target["ssh_targets"] = ["rosi"]
    target["proxy_jump"] = "rosi5"
    cfg = parse_config(raw)
    assert cfg.targets["rosi"].transport.proxy_jump == "rosi5"
    # The closed schema still rejects genuinely unknown target keys.
    raw = _policy_raw()
    target = raw["targets"]["rosi"]
    target["transport"] = "tunnel"
    target["ssh_targets"] = ["rosi"]
    target["proxy_jump"] = "rosi5"
    target["unknown_target_key"] = 1
    with pytest.raises(ConfigError, match="unknown key"):
        parse_config(raw)


def test_proxy_jump_direct_rejected_under_strict_v1_policy():
    raw = _policy_raw()
    raw["targets"]["rosi"]["proxy_jump"] = "rosi5"
    with pytest.raises(ConfigError, match="proxy_jump"):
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


def test_unknown_client_target_rejected():
    raw = base_raw()
    raw["clients"]["alpaka"]["targets"] = ["does-not-exist"]
    with pytest.raises(ConfigError):
        parse_config(raw)


def test_bad_host_key_fingerprint_rejected():
    raw = base_raw(host_key_sha256="not-a-fingerprint")
    with pytest.raises(ConfigError):
        parse_config(raw)


def test_host_key_check_defaults_on():
    cfg = parse_config(base_raw())
    assert cfg.targets["hal"].host_key_check == "on"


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
    raw["clients"] = {"alpaka": {"targets": ["hal"]}}
    with pytest.raises(ConfigError):
        parse_config(raw)


def test_duplicate_inline_tokens_rejected():
    raw = base_raw()
    raw["clients"] = {
        "a": {"token": "SAME", "targets": ["hal"]},
        "b": {"token": "SAME", "targets": ["*"]},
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
        "a": {"token": "SAME", "targets": ["hal"]},
        "b": {"targets": ["*"]},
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
        "a": {"targets": ["hal"]},
        "b": {"targets": ["*"]},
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
        "a": {"token": "one", "targets": ["hal"]},
        "b": {"token": "two", "targets": ["*"]},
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
            [server]
            listen = "127.0.0.1"
            port = 2223

            [clients.ci]
            token = "abc"
            targets = ["hal"]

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
    raw["clients"] = {"alpaka": {"targets": ["hal"]}}
    cfg = parse_config(raw, token_file=str(tokens))
    assert cfg.clients["alpaka"].token_sha256 == hash_token("sekret")
    assert cfg.token_file == str(tokens)


def test_token_file_plaintext_is_hashed(tmp_path):
    from compute_mcp.auth import hash_token

    tokens = tmp_path / "tokens.toml"
    tokens.write_text('[tokens]\nalpaka = "plain-value"\n')
    raw = base_raw()
    raw["clients"] = {"alpaka": {"targets": ["hal"]}}
    cfg = parse_config(raw, token_file=str(tokens))
    assert cfg.clients["alpaka"].token_sha256 == hash_token("plain-value")


def test_missing_token_file_is_rejected(tmp_path):
    raw = base_raw()
    raw["clients"] = {"alpaka": {"targets": ["hal"]}}
    with pytest.raises(FileNotFoundError):
        parse_config(raw, token_file=str(tmp_path / "nope.toml"))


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
            [clients.ci]
            token = "abc"
            targets = ["hal"]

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
            [clients.ci]
            targets = ["hal"]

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
    raw["clients"] = {"alpaka": {"targets": ["hal"]}}
    with pytest.raises(FileNotFoundError):
        parse_config(raw, token_file=str(tmp_path / "explicit-missing.toml"))


def _write_base_config(path: Path, extra: str = "") -> None:
    path.write_text(
        textwrap.dedent(
            """
            # operator comment, must be preserved
            [clients.ci]
            token = "ci-secret"
            targets = ["hal"]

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
    append_client(cfg, "newci", ("hal",), "New CI")
    text = cfg.read_text()
    assert "# operator comment, must be preserved" in text
    assert "[clients.newci]" in text
    loaded = load_config(cfg, token_file=str(tok))
    assert set(loaded.clients) == {"ci", "newci"}
    assert loaded.clients["newci"].may_access("hal")
    assert not loaded.clients["newci"].allow_all


def test_append_client_unknown_target_is_rejected(tmp_path):
    from compute_mcp.config import append_client, append_token_hash

    cfg = tmp_path / "config.toml"
    tok = tmp_path / "tokens.toml"
    _write_base_config(cfg)
    append_token_hash(tok, "newci", "plain")
    with pytest.raises(ConfigError):
        append_client(cfg, "newci", ("nope",))
    # File is left untouched on rejection.
    assert "[clients.newci]" not in cfg.read_text()


def test_append_client_duplicate_rejected(tmp_path):
    from compute_mcp.config import append_client

    cfg = tmp_path / "config.toml"
    _write_base_config(cfg)
    with pytest.raises(ConfigError):
        append_client(cfg, "ci", ("hal",))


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
        f'include = ["{target_file}"]\n\n[clients.ci]\ntoken = "ci-secret"\ntargets = ["hal"]\n'
    )
    return entry, halo


def test_append_client_accepts_target_defined_in_include(tmp_path):
    from compute_mcp.config import append_client, append_token_hash

    entry, halo = _include_entry_with_target_included(tmp_path)
    tok = tmp_path / "tokens.toml"
    append_token_hash(tok, "newci", "plain", create=True)
    before = halo.read_text()
    append_client(entry, "newci", ("hal",))
    assert "[clients.newci]" in entry.read_text()
    assert halo.read_text() == before
    loaded = load_config(entry, token_file=str(tok))
    assert set(loaded.targets) == {"hal"}
    assert loaded.clients["newci"].may_access("hal")


def test_append_client_rejects_target_not_in_any_include(tmp_path):
    from compute_mcp.config import append_client

    entry, _ = _include_entry_with_target_included(tmp_path)
    with pytest.raises(ConfigError, match="known targets") as excinfo:
        append_client(entry, "newci", ("nope",))
    assert "hal" in str(excinfo.value)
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
        targets = ["hal"]
        """
    )
    entry = tmp_path / "gateway.toml"
    entry.write_text('include = ["systems/hal.toml"]\n')
    before = entry.read_text()
    with pytest.raises(ConfigError, match="already exists"):
        append_client(entry, "ci", ("hal",))
    assert entry.read_text() == before


def test_append_client_empty_acl(tmp_path):
    from compute_mcp.config import append_client, append_token_hash

    cfg = tmp_path / "config.toml"
    tok = tmp_path / "tokens.toml"
    _write_base_config(cfg)
    append_token_hash(tok, "newci", "plain")
    append_client(cfg, "newci", ())
    loaded = load_config(cfg, token_file=str(tok))
    assert loaded.clients["newci"].targets == ()
    assert not loaded.clients["newci"].allow_all


def test_append_token_hash_replaces_existing(tmp_path):
    from compute_mcp.auth import hash_token
    from compute_mcp.config import append_token_hash

    tok = tmp_path / "tokens.toml"
    append_token_hash(tok, "ci", "first")
    append_token_hash(tok, "ci", "second")
    assert load_tokens(tok)["ci"] == hash_token("second")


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
        '[clients.ci]\ntoken = "abc"\ntargets = ["hal"]\n'
        '\n'
        "[targets.hal]\n"
        'ssh_targets = ["hal"]\n'
        'user = "agent"\n'
        'host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"\n'
        "node.cpus = 24\n"
        "node.gpus = 4\n"
        'node.memory = "378000M"\n'
        "[targets.hal.container]\n"
        'runtime = "apptainer"\n'
    )
    entry = root / "gateway.toml"
    entry.write_text('include = ["shared/targets.toml"]\n')
    # Chdir away from the config directory: the relative include is resolved
    # against the entry file's directory, never the process CWD.
    monkeypatch.chdir(tmp_path)
    cfg = load_config(entry)
    assert cfg.targets["hal"].node.cpus == 24
    assert cfg.targets["hal"].node.gpus == 4
    assert cfg.targets["hal"].node.memory == "378000M"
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
        'targets = ["hal"]\n'
    )
    entry = tmp_path / "gateway.toml"
    entry.write_text(f'include = ["{shared}"]\n')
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
        'include = ["a.toml", "b.toml"]\n',
        **{
            "a.toml": '[targets.hal]\ninclude = ["common.toml"]\nnative_access = true\n[a]\nx = 1\n[clients.ci]\ntoken = "abc"\ntargets = ["hal"]\n',
            "b.toml": 'include = ["common.toml"]\n[b]\ny = 2\n',
            "common.toml": 'transport = "direct"\nuser = "agent"\nhost_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"\nnative_access = true\n',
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


def test_no_include_yields_empty_include_paths(tmp_path: Path):
    entry = _write_include_tree(
        tmp_path,
        "[clients.ci]\ntoken = \"abc\"\ntargets = []\n"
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

def test_node_table_parsed_and_validated():
    cfg = parse_config(
        base_raw(node={"cpus": 32, "gpus": 2, "memory": "378000M"})
    )
    node = cfg.targets["hal"].node
    assert node.cpus == 32
    assert node.gpus == 2
    assert node.memory == "378000M"


def test_node_table_missing_is_none():
    assert parse_config(base_raw()).targets["hal"].node is None


def test_node_table_unknown_key_rejected():
    with pytest.raises(ConfigError, match="unknown key"):
        parse_config(base_raw(node={"cpus": 4, "accelerators": 1}))




def test_node_table_negative_cpus_rejected():
    with pytest.raises(ConfigError, match="positive integer"):
        parse_config(base_raw(node={"cpus": -4}))
    with pytest.raises(ConfigError, match="positive integer"):
        parse_config(base_raw(node={"gpus": 0}))


def test_node_table_empty_memory_rejected():
    with pytest.raises(ConfigError, match="non-empty string"):
        parse_config(base_raw(node={"memory": ""}))


def test_node_table_memory_must_be_string():
    with pytest.raises(ConfigError, match="non-empty string"):
        parse_config(base_raw(node={"memory": 378000}))


def test_allocation_table_parsed_and_validated():
    cfg = parse_config(
        base_raw(
            allocation={
                "default-gpus": 1,
                "default-cpus": 8,
                "single-node": "gpu-proportional",
                "multi-node": "full",
                "max-nodes": 4,
            }
        )
    )
    alloc = cfg.targets["hal"].allocation
    assert alloc.default_gpus == 1
    assert alloc.default_cpus == 8
    assert alloc.single_node == "gpu-proportional"
    assert alloc.multi_node == "full"
    assert alloc.max_nodes == 4


def test_allocation_missing_is_none():
    assert parse_config(base_raw()).targets["hal"].allocation is None


def test_allocation_unknown_mode_rejected():
    for field, bad in (("single-node", "sometimes"), ("multi-node", "gpu-proportional")):
        with pytest.raises(ConfigError, match="must be one of"):
            parse_config(base_raw(allocation={field: bad}))


def test_allocation_multi_node_rejects_partial_modes():
    for bad in ("gpu-proportional", "cpu-proportional"):
        with pytest.raises(ConfigError, match="must be one of"):
            parse_config(base_raw(allocation={"multi-node": bad}))


def test_allocation_max_nodes_must_be_positive():
    with pytest.raises(ConfigError, match="positive integer"):
        parse_config(base_raw(allocation={"max-nodes": 0}))
    with pytest.raises(ConfigError, match="positive integer"):
        parse_config(base_raw(allocation={"default-gpus": True}))


def test_allocation_unknown_key_rejected():
    with pytest.raises(ConfigError, match="unknown key"):
        parse_config(base_raw(allocation={"single-node": "full", "warp": "dmesg"}))


def test_slurm_stage_tables_parsed_and_stages_independent():
    cfg = parse_config(
        base_raw(
            slurm={
                "sbatch": {"partition": "gpu", "time": "02:00:00"},
                "sbatch-map": {
                    "nodes": "nodes",
                    "gpus-per-node": "gres",
                    "memory-per-node": "mem",
                },
                "srun": {"ntasks-per-node": 1, "cpu-bind": "none"},
                "srun-map": {"cpus-per-node": "cpus-per-task"},
            }
        )
    )
    slurm = cfg.targets["hal"].slurm
    assert slurm.sbatch.options == {"partition": "gpu", "time": "02:00:00"}
    assert slurm.sbatch.mapping == {
        "nodes": "nodes",
        "gpus-per-node": "gres",
        "memory-per-node": "mem",
    }
    assert slurm.srun.options == {"ntasks-per-node": 1, "cpu-bind": "none"}
    assert slurm.srun.mapping == {"cpus-per-node": "cpus-per-task"}


def test_slurm_stage_account_parsed_and_independent():
    cfg = parse_config(
        base_raw(
            slurm={
                "sbatch": {"account": "proj", "partition": "gpu"},
                "srun": {"ntasks-per-node": 1},
            }
        )
    )
    slurm = cfg.targets["hal"].slurm
    assert slurm.sbatch.account == "proj"
    # The account is pulled out of options, never left as a manual key.
    assert "account" not in slurm.sbatch.options
    assert slurm.sbatch.options == {"partition": "gpu"}
    # Stages stay independent: nothing copied to srun.
    assert slurm.srun.account is None


def test_slurm_stage_account_empty_normalizes_to_none():
    for raw in ("", "   ", "\t"):
        cfg = parse_config(
            base_raw(slurm={"sbatch": {"account": raw, "partition": "gpu"}})
        )
        stage = cfg.targets["hal"].slurm.sbatch
        assert stage.account is None
        assert "account" not in stage.options


def test_slurm_stage_account_non_string_rejected():
    for raw in (1, True, 0, ["proj"], {"a": "b"}):
        with pytest.raises(ConfigError, match="account must be a string"):
            parse_config(base_raw(slurm={"sbatch": {"account": raw}}))


def test_slurm_stage_account_whitespace_or_control_rejected():
    for raw in ("proj one", "proj\tone", "proj\none", "proj\rone", "proj\x00one"):
        with pytest.raises(ConfigError, match="account must not contain"):
            parse_config(base_raw(slurm={"sbatch": {"account": raw}}))


def test_slurm_stage_account_does_not_affect_option_parsing():
    cfg = parse_config(
        base_raw(
            slurm={
                "sbatch": {"account": "proj", "ntasks-per-node": 1, "tags": ["a", "b"]},
            }
        )
    )
    stage = cfg.targets["hal"].slurm.sbatch
    assert stage.account == "proj"
    assert stage.options == {"ntasks-per-node": 1, "tags": ["a", "b"]}


def test_slurm_unknown_key_rejected():
    with pytest.raises(ConfigError, match="unknown key"):
        parse_config(base_raw(slurm={"sbatch": {}, "wat": {}}))


def test_slurm_empty_table_is_equivalent_to_absent():
    cfg = parse_config(base_raw(slurm={}))
    assert cfg.targets["hal"].slurm is None


def test_mapping_unknown_key_rejected():
    with pytest.raises(ConfigError, match="unknown mapping key"):
        parse_config(
            base_raw(
                slurm={
                    "sbatch": {"ntasks-per-node": 1},
                    "sbatch-map": {"ntasks": "1"},
                }
            )
        )


def test_mapping_unknown_representation_rejected():
    for key, bad in (
        ("nodes", "node"),
        ("gpus-per-node", "gpus-per"),
        ("cpus-per-node", "cpus-per-node"),
        ("memory-per-node", "mem-per-cpu"),
        ("exclusive", "x"),
    ):
        options = {"ntasks-per-node": 1} if key == "cpus-per-node" else None
        with pytest.raises(ConfigError, match="must be one of"):
            parse_config(
                base_raw(
                    slurm={
                        "sbatch": options or {},
                        "sbatch-map": {key: bad},
                    }
                )
            )


def test_mapping_cpus_per_node_requires_one_task_per_node():
    # Precondition: the stage needs ntasks-per-node or ntasks of exactly 1.
    for options in ({}, {"ntasks-per-node": 2}, {"ntasks": 4}):
        with pytest.raises(ConfigError, match="one task per node"):
            parse_config(
                base_raw(
                    slurm={
                        "sbatch": options,
                        "sbatch-map": {"cpus-per-node": "cpus-per-task"},
                    }
                )
            )
    # Both accepted spellings pass.
    for options in ({"ntasks-per-node": 1}, {"ntasks": 1}):
        cfg = parse_config(
            base_raw(
                slurm={
                    "sbatch": options,
                    "sbatch-map": {"cpus-per-node": "cpus-per-task"},
                }
            )
        )
        assert cfg.targets["hal"].slurm.sbatch.mapping == {
            "cpus-per-node": "cpus-per-task"
        }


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
        parse_config(base_raw(container={"runtime": "podman"}))
    assert (
        parse_config(base_raw(container={"runtime": "docker"}))
        .targets["hal"]
        .container.runtime
        == "docker"
    )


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
    # The documented alias normalizes to the canonical value.
    alias = parse_config(
        base_raw(
            container={"runtime": "apptainer", "build-location": "compute-node"}
        )
    ).targets["hal"].container
    assert alias.build_location == "compute"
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
        "server": {"listen": "127.0.0.1", "port": 2222},
        "clients": {"alpaka": {"token": "secret", "targets": ["x"]}},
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
        "clients": {"c": {"token": "secret", "targets": ["bare"]}},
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
                "source": "computemcp-slurm",
                "deploy-dir": "/scratch/agent/bundle",
            },
            "client_key": "/home/user/.ssh/key",
        },
        {
            "container": {"runtime": "apptainer"},
            "bundle": {"source": "computemcp-slurm"},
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
        "clients": {"c": {"token": "secret", "targets": ["slurm"]}},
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
    with pytest.raises(
        ConfigError, match="native_access = true is not supported for Slurm"
    ):
        parse_config(raw)


def test_strict_v1_accepts_native_access_and_still_rejects_unknown_keys():
    raw = base_raw(native_access=True)
    raw["resource_pools"] = {}
    cfg = parse_config(raw)
    assert cfg.targets["hal"].native_access is True
    raw["targets"]["hal"]["native"] = True
    with pytest.raises(ConfigError, match="unknown key"):
        parse_config(raw)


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


def test_bundle_legacy_slurm_source_still_parses():
    # Back-compat: existing configs keep loading and resolving.
    cfg = parse_config(
        base_raw(
            client_key="/home/user/.ssh/key",
            container={"runtime": "apptainer", "storage-root": "/scratch/x"},
            bundle={"source": "computemcp-slurm"},
        )
    )
    assert cfg.targets["hal"].bundle.source == "computemcp-slurm"


def test_bundle_block_parsed():
    cfg = parse_config(
        base_raw(
            client_key="/home/user/.ssh/key",
            bundle={
                "source": "computemcp-slurm",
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
        parse_config(base_raw(bundle={"source": "computemcp-slurm", "deploy-dir": "rel"}))


def test_bundle_needs_deploy_dir_or_storage_root():
    with pytest.raises(ConfigError, match="deploy-dir"):
        parse_config(base_raw(bundle={"source": "computemcp-slurm"}))


def test_bundle_requires_client_key():
    with pytest.raises(ConfigError, match="client_key"):
        parse_config(
            base_raw(
                container={"runtime": "apptainer", "storage-root": "/scratch/x"},
                bundle={"source": "computemcp-slurm"},
            )
        )


def test_bundle_auto_deploy_must_be_bool():
    with pytest.raises(ConfigError, match="auto_deploy"):
        parse_config(
            base_raw(bundle={"source": "computemcp-slurm", "auto-deploy": "nope"})
        )


def test_bundle_unknown_key_rejected():
    with pytest.raises(ConfigError, match="unknown key"):
        parse_config(base_raw(bundle={"source": "computemcp-slurm", "extra": 1}))


def test_bundle_requires_tunnel_transport():
    raw = {
        "server": {"listen": "127.0.0.1", "port": 2222},
        "clients": {"alpaka": {"token": "secret", "targets": ["h"]}},
        "targets": {
            "h": {
                "transport": "direct",
                "user": "agent",
                "bundle": {"source": "computemcp-slurm"},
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
            bundle={"source": "computemcp-slurm"},
        )
    ).targets["hal"].bundle
    assert default.provision_env == ()
    parsed = parse_config(
        base_raw(
            client_key="/home/user/.ssh/key",
            container={"runtime": "apptainer", "storage-root": "/scratch/x"},
            bundle={
                "source": "computemcp-slurm",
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
                bundle={"source": "computemcp-slurm", "provision-env": bad},
            )
        )


def test_bundle_provision_env_not_array_rejected():
    with pytest.raises(ConfigError, match="provision-env"):
        parse_config(
            base_raw(
                client_key="/home/user/.ssh/key",
                container={"runtime": "apptainer", "storage-root": "/scratch/x"},
                bundle={"source": "computemcp-slurm", "provision-env": "x"},
            )
        )


def test_bundle_provision_env_requires_tunnel():
    raw = {
        "server": {"listen": "127.0.0.1", "port": 2222},
        "clients": {"alpaka": {"token": "secret", "targets": ["h"]}},
        "targets": {
            "h": {
                "transport": "direct",
                "user": "agent",
                "bundle": {
                    "source": "computemcp-slurm",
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
            bundle={"source": "computemcp-slurm"},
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
        "[server]\nport = 2222\n\n"
        f'[auth]\ntoken_file = "{tokens}"\n\n'
        '[clients.a]\ntargets = ["*"]\n'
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


def test_append_include_ignores_nested_include_like_key(tmp_path):
    from compute_mcp.config import ConfigError, append_include

    tokens = tmp_path / "tokens.toml"
    tokens.write_text('[tokens]\n"c" = "sha256:' + "a" * 64 + '"\n')
    path = tmp_path / "config.toml"
    # A nested key that starts with "include" must not be mistaken for the
    # root-level array; the edit fails cleanly and the file is left untouched.
    path.write_text(
        "[server]\n"
        'include = "nested-not-the-array"\n'
        "port = 2222\n\n"
        f'[auth]\ntoken_file = "{tokens}"\n\n'
        '[clients.c]\ntargets = ["*"]\n'
    )
    before = path.read_text()
    with pytest.raises(ConfigError):
        append_include(path, "systems/a.toml")
    assert path.read_text() == before


# -- nested slurm mapping spelling -------------------------------------------

def test_slurm_nested_mapping_table_accepted():
    cfg = parse_config(
        base_raw(
            slurm={
                "sbatch": {
                    "partition": "gpu",
                    "ntasks-per-node": 1,
                    "mapping": {"gpus-per-node": "gres"},
                },
                "srun": {"mapping": {"nodes": "nodes"}},
            }
        )
    )
    slurm = cfg.targets["hal"].slurm
    # ``mapping`` is reserved inside a stage and never a manual option.
    assert slurm.sbatch.options == {"partition": "gpu", "ntasks-per-node": 1}
    assert slurm.sbatch.mapping == {"gpus-per-node": "gres"}
    assert slurm.srun.mapping == {"nodes": "nodes"}


def test_slurm_mapping_spellings_merge_legacy_wins():
    cfg = parse_config(
        base_raw(
            slurm={
                "sbatch": {
                    "ntasks-per-node": 1,
                    "mapping": {"nodes": "nodes", "exclusive": "exclusive"},
                },
                "sbatch-map": {"gpus-per-node": "gres"},
            }
        )
    )
    # Keys from both spellings merge; identical duplicates are accepted and the
    # legacy value is authoritative.
    assert cfg.targets["hal"].slurm.sbatch.mapping == {
        "nodes": "nodes",
        "exclusive": "exclusive",
        "gpus-per-node": "gres",
    }


def test_slurm_mapping_spelling_conflict_rejected():
    with pytest.raises(ConfigError, match="mapping key 'nodes'"):
        parse_config(
            base_raw(
                slurm={
                    "sbatch": {"mapping": {"nodes": "nodes"}},
                    "sbatch-map": {"nodes": "exclusive"},
                }
            )
        )


def test_slurm_nested_mapping_identical_duplicate_accepted():
    cfg = parse_config(
        base_raw(
            slurm={
                "sbatch": {"mapping": {"nodes": "nodes"}},
                "sbatch-map": {"nodes": "nodes"},
            }
        )
    )
    assert cfg.targets["hal"].slurm.sbatch.mapping == {"nodes": "nodes"}


def test_slurm_nested_mapping_must_be_a_table():
    with pytest.raises(ConfigError, match=r"sbatch\.mapping\] must be a table"):
        parse_config(base_raw(slurm={"sbatch": {"mapping": "nodes"}}))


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


def test_root_mode_hyphen_alias_accepted():
    cfg = parse_config(base_raw(**{"root-mode": "clean"}))
    assert cfg.targets["hal"].root_mode == "clean"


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


# -- shipped example ---------------------------------------------------------

def test_config_example_loads_through_real_loader():
    example = Path(__file__).resolve().parents[1] / "config.example.toml"
    cfg = load_config(example)
    assert "myTargetHost" in cfg.targets
    assert "alpaka" in cfg.clients
    # The example exercises the new job_limits spelling and resolves defaults.
    assert cfg.clients["alpaka"].job_limit("myTargetHost") == 2
    assert cfg.clients["alpaka"].job_limit("secondTarget") == 0
    assert cfg.clients["alpaka"].job_limit("not-configured") == 1


def test_names_with_a_dot_survive_loading(tmp_path):
    path = tmp_path / "config.toml"
    path.write_text(
        '[targets."host.a"]\nuser = "me"\nnative_access = true\n'
        '[clients.one]\ntoken = "one"\ntargets = ["host.a"]\n'
        'job_limits = { "host.a" = 2 }\n'
    )
    config = load_config(path)
    assert config.targets["host.a"].user == "me"
    assert config.clients["one"].job_limit("host.a") == 2


# -- Slurm policy migration / strictness / acceptance IDs ---------------------

def _policy_target(**slurm_overrides):
    slurm = {
        "resource-pool": "rosi-site",
        "default-queue": "short",
        "shared-queue": "short",
        "sbatch": {
            "partition": "gpu",
            "account": "proj",
            "qos": "normal",
            "time": "01:00:00",
            "ntasks-per-node": 1,
        },
        "sbatch-map": {
            "nodes": "nodes",
            "gpus-per-node": "gres",
            "cpus-per-node": "cpus-per-task",
            "memory-per-node": "mem",
        },
        "srun": {"ntasks-per-node": 1, "cpu-bind": "none"},
        "srun-map": {"nodes": "nodes", "cpus-per-node": "cpus-per-task"},
        "queues": {
            "short": {
                "partition": "gpu-debug",
                "account": "proj",
                "qos": "debug",
                "max-nodes": 1,
                "max-gpus-per-node": 1,
                "max-cpus-per-node": 24,
                "max-mem-per-node": "64000M",
                "max-time": "00:30:00",
                "default-time": "00:10:00",
            },
            "long": {
                "partition": "gpu",
                "account": "proj",
                "qos": "normal",
                "max-nodes": 2,
                "max-gpus-per-node": 4,
                "max-cpus-per-node": 96,
                "max-mem-per-node": "256000M",
                "max-time": "08:00:00",
                "default-time": "01:00:00",
            },
        },
    }
    slurm.update(slurm_overrides)
    return slurm


def _policy_raw(*, client_overrides=None, target_overrides=None, slurm_overrides=None):
    client = {
        "token": "secret-a",
        "targets": ["rosi"],
        "job_limits": {"rosi": 2},
        "allowed_queues": {"rosi": ["short", "long"]},
        "queue_limits": {"rosi": {"short": 1, "long": 1}},
        "shared_create": {"rosi": True},
    }
    if client_overrides:
        client.update(client_overrides)
    target = {
        "transport": "direct",
        "user": "agent",
        "cluster_id": "rosi-cluster",
        "container": {
            "runtime": "apptainer",
            "storage-root": "/scratch/agent/computemcp",
            "image": "docker://ubuntu:24.04",
        },
        "node": {"cpus": 96, "gpus": 4, "memory": "256000M"},
        "allocation": {
            "single-node": "gpu-proportional",
            "multi-node": "full",
            "max-nodes": 2,
        },
        "slurm": _policy_target(**(slurm_overrides or {})),
    }
    if target_overrides:
        target.update(target_overrides)
    return {
        "clients": {"alpaka": client},
        "resource_pools": {
            "rosi-site": {
                "max-active-jobs": 8,
                "max-total-nodes": 8,
                "max-total-gpus": 32,
                "max-total-cpus": 768,
                "max-total-memory": "2048000M",
                "max-submissions-per-minute": 10,
                "max-inspections-per-minute": 30,
                "max-tests-per-minute": 4,
                "partitions": {
                    "gpu": {
                        "max-active-jobs": 3,
                        "max-total-nodes": 4,
                        "max-total-gpus": 16,
                    }
                },
            }
        },
        "targets": {"rosi": target},
    }


def test_c01_legacy_config_keeps_permissive_unknown_keys_and_behavior():
    raw = base_raw(
        extra_target_key="ignored",
        slurm={
            "sbatch": {"partition": "gpu", "time": "02:00:00"},
            "sbatch-map": {"nodes": "nodes"},
            "srun": {"ntasks-per-node": 1},
        },
    )
    raw["unknown_top_level"] = {"note": "legacy files tolerate this"}
    raw["server"]["unknown_server_key"] = 1
    raw["clients"]["alpaka"]["unknown_client_key"] = "ignored"
    cfg = parse_config(raw)
    target = cfg.targets["hal"]
    assert target.slurm.sbatch.options["partition"] == "gpu"
    assert cfg.clients["alpaka"].job_limit("hal") == 1
    assert target.slurm_policy is None
    assert cfg.policy_snapshot is not None


def test_c01_policy_opt_in_switches_root_target_client_and_slurm_to_strict():
    raw = _policy_raw()
    raw["unknown_top_level"] = 1
    with pytest.raises(ConfigError, match="unknown key"):
        parse_config(raw)
    raw = _policy_raw()
    raw["server"] = {"typo": 1}
    with pytest.raises(ConfigError, match="unknown key"):
        parse_config(raw)
    raw = _policy_raw(client_overrides={"unknown_client_key": 1})
    with pytest.raises(ConfigError, match="unknown key"):
        parse_config(raw)
    raw = _policy_raw(target_overrides={"unknown_target_key": 1})
    with pytest.raises(ConfigError, match="unknown key"):
        parse_config(raw)
    raw = _policy_raw()
    raw["targets"]["rosi"]["slurm"]["typo"] = 1
    with pytest.raises(ConfigError, match="unknown key"):
        parse_config(raw)
    # Duplicate legacy alias spellings are rejected once policy is enabled.
    raw = _policy_raw(target_overrides={"root_mode": "clean", "root-mode": "clean"})
    with pytest.raises(ConfigError, match="alias"):
        parse_config(raw)


def _mixed_legacy_policy_raw(stage_option):
    raw = _policy_raw()
    raw["targets"]["legacy"] = {
        "transport": "direct",
        "user": "agent",
        "host_key_sha256": "SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
        "container": {
            "runtime": "apptainer",
            "storage-root": "/scratch/agent/computemcp",
            "image": "docker://ubuntu:24.04",
        },
        "slurm": {
            "sbatch": {"partition": "gpu", **stage_option},
            "srun": {"ntasks-per-node": 1},
        },
    }
    return raw


@pytest.mark.parametrize(
    "stage_option",
    [
        {"export": "NONE"},
        {"reservation": "maintenance"},
        {"time": "1-12"},
    ],
)
def test_legacy_stage_syntax_survives_mixed_strict_config(stage_option):
    cfg = parse_config(_mixed_legacy_policy_raw(stage_option))
    legacy = cfg.targets["legacy"]
    assert legacy.slurm is not None
    for key, value in stage_option.items():
        assert legacy.slurm.sbatch.options[key] == value
    # The policy target in the same file still loads.
    assert cfg.targets["rosi"].slurm_policy is not None


@pytest.mark.parametrize(
    "stage_option",
    [
        {"export": "NONE"},
        {"reservation": "maintenance"},
        {"time": "1-12"},
    ],
)
def test_policy_target_still_enforces_managed_stage_controls(stage_option):
    raw = _policy_raw()
    raw["targets"]["rosi"]["slurm"]["sbatch"].update(stage_option)
    with pytest.raises(ConfigError, match="not permitted|time must be"):
        parse_config(raw)


def test_c02_include_merge_policy_pool_discovery_tests_and_grants(tmp_path):
    systems = tmp_path / "systems"
    systems.mkdir()
    (systems / "target-base.toml").write_text(
        textwrap.dedent(
            """
            [targets.rosi]
            transport = "direct"
            user = "agent"
            cluster_id = "rosi-cluster"

            [targets.rosi.node]
            cpus = 96
            gpus = 4
            memory = "256000M"

            [targets.rosi.allocation]
            single-node = "gpu-proportional"
            multi-node = "full"
            max-nodes = 2

            [targets.rosi.slurm.sbatch]
            partition = "gpu"
            account = "proj"
            qos = "normal"
            time = "01:00:00"
            ntasks-per-node = 1

            [targets.rosi.slurm.sbatch-map]
            nodes = "nodes"
            gpus-per-node = "gres"
            cpus-per-node = "cpus-per-task"
            memory-per-node = "mem"

            [targets.rosi.slurm.srun]
            ntasks-per-node = 1
            cpu-bind = "none"

            [targets.rosi.slurm.srun-map]
            nodes = "nodes"
            cpus-per-node = "cpus-per-task"

            [targets.rosi.container]
            runtime = "apptainer"
            storage-root = "/scratch/agent/computemcp"
            image = "docker://ubuntu:24.04"
            """
        )
    )
    (systems / "pool-and-queues.toml").write_text(
        textwrap.dedent(
            """
            [resource_pools.rosi-site]
            max-active-jobs = 8
            max-total-nodes = 8
            max-total-gpus = 32
            max-total-cpus = 768
            max-total-memory = "2048000M"
            max-submissions-per-minute = 10
            max-inspections-per-minute = 30
            max-tests-per-minute = 4

            [targets.rosi.slurm]
            resource-pool = "rosi-site"
            default-queue = "short"
            shared-queue = "short"

            [targets.rosi.slurm.queues.short]
            partition = "gpu-debug"
            account = "proj"
            qos = "debug"
            max-nodes = 1
            max-gpus-per-node = 1
            max-cpus-per-node = 24
            max-mem-per-node = "64000M"
            max-time = "00:30:00"
            default-time = "00:10:00"

            [targets.rosi.slurm.queues.long]
            partition = "gpu"
            account = "proj"
            qos = "normal"
            max-nodes = 2
            max-gpus-per-node = 4
            max-cpus-per-node = 96
            max-mem-per-node = "256000M"
            max-time = "08:00:00"
            default-time = "01:00:00"
            """
        )
    )
    (systems / "discovery-tests.toml").write_text(
        textwrap.dedent(
            """
            [targets.rosi.slurm.inspect]
            operations = ["partitions", "jobs", "accounting", "diagnose"]
            timeout-seconds = 10
            max-output-bytes = 262144
            cache-seconds = 30

            [targets.rosi.slurm.discovery]
            partitions = ["gpu-debug", "gpu-long"]
            fields = ["partition-limits", "node-shapes", "gpu-types", "own-associations"]

            [targets.rosi.slurm.tests.gpu]
            pairs = [{ account = "proj", qos = "normal" }]
            max-nodes = 2
            max-gpus-per-node = 4
            max-cpus-per-node = 96
            max-mem-per-node = "256000M"
            max-time = "02:00:00"

            [targets.rosi.slurm.tests.gpu-long]
            accounts = ["proj-a", "proj-b"]
            qos = ["normal"]
            max-nodes = 1
            max-gpus-per-node = 4
            max-cpus-per-node = 96
            max-mem-per-node = "256000M"
            max-time = "01:00:00"
            """
        )
    )
    entry = tmp_path / "gateway.toml"
    entry.write_text(
        textwrap.dedent(
            """
            include = [
                "systems/target-base.toml",
                "systems/pool-and-queues.toml",
                "systems/discovery-tests.toml",
            ]

            [clients.alpaka]
            token = "secret-a"
            targets = ["rosi"]
            job_limits = { rosi = 2 }
            allowed_queues = { rosi = ["short", "long"] }
            queue_limits = { rosi = { short = 1, long = 1 } }
            slurm_discovery = { rosi = ["gpu-debug", "gpu-long"] }
            slurm_tests = { rosi = ["gpu"] }
            shared_create = { rosi = true }
            resource_limits = { "rosi-site" = { max-active-jobs = 2, max-total-gpus = 8 } }

            [clients.restricted]
            token = "secret-b"
            targets = ["rosi"]
            allowed_queues = { rosi = ["short"] }
            """
        )
    )
    cfg = load_config(entry)
    snap = cfg.policy_snapshot
    assert snap is not None
    assert set(snap.targets["rosi"].queues) == {"short", "long"}
    assert snap.targets["rosi"].default_queue == "short"
    assert snap.targets["rosi"].shared_queue == "short"
    assert set(snap.targets["rosi"].inspect.operations) == {
        "partitions",
        "jobs",
        "accounting",
        "diagnose",
    }
    assert snap.targets["rosi"].discovery.fields >= {"own-associations"}
    assert set(snap.targets["rosi"].tests) == {"gpu", "gpu-long"}
    assert snap.pools["rosi-site"].max_total_gpus == 32
    assert snap.clients["alpaka"].allowed_queues["rosi"] == frozenset(
        {"short", "long"}
    )
    assert snap.clients["restricted"].allowed_queues["rosi"] == frozenset({"short"})
    # No grant widening for the restricted client.
    assert "long" not in snap.capabilities("restricted", "rosi").queue_profiles
    assert snap.clients["alpaka"].shared_create["rosi"] is True
    assert "rosi" not in snap.clients["restricted"].shared_create


def test_c02_append_client_persists_slurm_grants_roundtrip(tmp_path):
    from compute_mcp.config import append_client, append_token_hash

    cfg = tmp_path / "config.toml"
    tok = tmp_path / "tokens.toml"
    base = _policy_raw()
    # Write the base config as TOML via the real loader helpers is sufficient
    # to exercise append_client's merged-graph validation and persistence.
    import json

    # Build TOML using tomlkit to avoid hand-formatting nested tables.
    import tomlkit

    cfg.write_text(tomlkit.dumps(base))
    append_token_hash(tok, "newci", "plain", create=True)
    append_client(
        cfg,
        "newci",
        ("rosi",),
        label="New CI",
        job_limits={"rosi": 3},
        allowed_queues={"rosi": ["short"]},
        queue_limits={"rosi": {"short": 2}},
        slurm_discovery={"rosi": ["gpu-long"]},
        slurm_tests={"rosi": ["gpu"]},
        shared_create={"rosi": False},
        resource_limits={"rosi-site": {"max-active-jobs": 3}},
    )
    loaded = load_config(cfg, token_file=str(tok))
    client = loaded.clients["newci"]
    assert client.job_limits == {"rosi": 3}
    assert client.slurm_policy.allowed_queues["rosi"] == frozenset({"short"})
    assert client.slurm_policy.queue_limits["rosi"]["short"] == 2
    assert client.slurm_policy.slurm_discovery["rosi"] == frozenset({"gpu-long"})
    assert client.slurm_policy.slurm_tests["rosi"] == frozenset({"gpu"})
    assert client.slurm_policy.shared_create["rosi"] is False
    assert client.slurm_policy.resource_limits["rosi-site"]["max-active-jobs"] == 3
    # Existing operator client grants were not altered or widened.
    assert loaded.clients["alpaka"].slurm_policy.allowed_queues["rosi"] == frozenset(
        {"short", "long"}
    )
    assert loaded.clients["alpaka"].slurm_policy.shared_create["rosi"] is True
    # An invalid grant (unknown queue) is rejected and the file is restored.
    before = cfg.read_text()
    append_token_hash(tok, "badci", "plain")
    with pytest.raises(ConfigError):
        append_client(
            cfg,
            "badci",
            ("rosi",),
            allowed_queues={"rosi": ["does-not-exist"]},
        )
    assert cfg.read_text() == before


def test_c03_config_rejects_missing_default_pool_cluster_and_bad_site_pairs():
    # Missing default queue on a profiled target.
    raw = _policy_raw()
    del raw["targets"]["rosi"]["slurm"]["default-queue"]
    with pytest.raises(ConfigError, match="default-queue"):
        parse_config(raw)
    # Default queue referencing an unknown alias.
    raw = _policy_raw(slurm_overrides={"default-queue": "missing"})
    with pytest.raises(ConfigError, match="default-queue"):
        parse_config(raw)
    # Missing resource pool on a profiled target.
    raw = _policy_raw()
    del raw["targets"]["rosi"]["slurm"]["resource-pool"]
    with pytest.raises(ConfigError, match="resource-pool"):
        parse_config(raw)
    # Unknown pool reference.
    raw = _policy_raw(slurm_overrides={"resource-pool": "missing"})
    with pytest.raises(ConfigError, match="unknown resource pool"):
        parse_config(raw)
    # Missing cluster id on pooled/profiled target.
    raw = _policy_raw(target_overrides={"cluster_id": None})
    # remove the None marker so the key is absent
    raw["targets"]["rosi"].pop("cluster_id")
    with pytest.raises(ConfigError, match="cluster_id"):
        parse_config(raw)
    # Shared queue referencing an unknown alias.
    raw = _policy_raw(slurm_overrides={"shared-queue": "missing"})
    with pytest.raises(ConfigError, match="shared-queue"):
        parse_config(raw)
    # Site-default association: omitted both, both named+bool, false bool only.
    for bad in (
        {"account": None},
        {"account": "proj", "use-site-account": True},
        {"use-site-account": False},
        {"account": "proj", "use-site-account": False},
    ):
        raw = _policy_raw()
        q = raw["targets"]["rosi"]["slurm"]["queues"]["short"]
        if "account" in bad and bad["account"] is None:
            q.pop("account", None)
        else:
            q.update(bad)
        with pytest.raises(ConfigError):
            parse_config(raw)
    # Explicit site-default booleans are accepted.
    raw = _policy_raw()
    q = raw["targets"]["rosi"]["slurm"]["queues"]["short"]
    q.pop("account")
    q["use-site-account"] = True
    q.pop("qos")
    q["use-site-qos"] = True
    cfg = parse_config(raw)
    profile = cfg.policy_snapshot.targets["rosi"].queues["short"]
    assert profile.association.use_site_account is True
    assert profile.association.use_site_qos is True
    assert profile.association.account is None
    assert profile.association.qos is None


def test_c03_config_rejects_invalid_names_units_times_gpus_and_stage_aliases():
    # Invalid queue alias / physical partition / account / qos names.
    for mutate in (
        lambda raw: raw["targets"]["rosi"]["slurm"]["queues"].__setitem__(
            "bad name", raw["targets"]["rosi"]["slurm"]["queues"].pop("short")
        ),
        lambda raw: raw["targets"]["rosi"]["slurm"]["queues"]["short"].__setitem__(
            "partition", "gpu,debug"
        ),
        lambda raw: raw["targets"]["rosi"]["slurm"]["queues"]["short"].__setitem__(
            "partition", "gpu:[1-2]"
        ),
        lambda raw: raw["targets"]["rosi"]["slurm"]["queues"]["short"].__setitem__(
            "account", "-p"
        ),
        lambda raw: raw["targets"]["rosi"]["slurm"]["queues"]["short"].__setitem__(
            "qos", "debug*"
        ),
    ):
        raw = _policy_raw()
        mutate(raw)
        with pytest.raises(ConfigError):
            parse_config(raw)
    # Lossy or invalid memory/time units and unlimited time.
    for field, bad in (
        ("max-mem-per-node", "1000K"),
        ("max-mem-per-node", "1.5M"),
        ("max-mem-per-node", "0M"),
        ("max-mem-per-node", "-1M"),
        ("max-time", "00:30:30"),
        ("max-time", "UNLIMITED"),
        ("max-time", "0"),
        ("default-time", "99999999999:00:00"),
    ):
        raw = _policy_raw()
        raw["targets"]["rosi"]["slurm"]["queues"]["short"][field] = bad
        with pytest.raises(ConfigError):
            parse_config(raw)
    # Default time above max time and caps above node shape/base ceiling.
    raw = _policy_raw()
    raw["targets"]["rosi"]["slurm"]["queues"]["short"]["default-time"] = "00:31:00"
    with pytest.raises(ConfigError, match="default-time"):
        parse_config(raw)
    raw = _policy_raw()
    raw["targets"]["rosi"]["slurm"]["queues"]["short"]["max-gpus-per-node"] = 5
    with pytest.raises(ConfigError):
        parse_config(raw)
    raw = _policy_raw()
    raw["targets"]["rosi"]["slurm"]["queues"]["short"]["max-nodes"] = 3
    with pytest.raises(ConfigError, match="safety ceiling"):
        parse_config(raw)
    raw = _policy_raw()
    raw["targets"]["rosi"]["slurm"]["queues"]["long"]["allocation"] = {
        "single-node": "gpu-proportional",
        "max-nodes": 3,
    }
    with pytest.raises(ConfigError, match="safety ceiling"):
        parse_config(raw)
    # Duplicate option aliases and prohibited directives in managed stages.
    raw = _policy_raw()
    raw["targets"]["rosi"]["slurm"]["sbatch"]["q"] = "debug"
    with pytest.raises(ConfigError, match="duplicate option alias"):
        parse_config(raw)
    raw = _policy_raw()
    raw["targets"]["rosi"]["slurm"]["sbatch"]["wrap"] = "true"
    with pytest.raises(ConfigError):
        parse_config(raw)
    raw = _policy_raw()
    q = raw["targets"]["rosi"]["slurm"]["queues"]["short"]
    q["stages"] = {
        "sbatch": {"partition": "gpu-debug", "ntasks-per-node": 1},
        "srun": {"ntasks-per-node": 1},
    }
    with pytest.raises(ConfigError, match="queue-local"):
        parse_config(raw)
    # Queue-local complete replacement requires both stages.
    raw = _policy_raw()
    q = raw["targets"]["rosi"]["slurm"]["queues"]["short"]
    q["stages"] = {"sbatch": {"ntasks-per-node": 1}}
    with pytest.raises(ConfigError, match="both"):
        parse_config(raw)


def test_c03_new_tables_unknown_keys_bool_negative_overflow_and_references():
    # Unknown keys in every new table/namespace.
    cases = []
    raw = _policy_raw()
    raw["resource_pools"]["rosi-site"]["typo"] = 1
    cases.append(raw)
    raw = _policy_raw()
    raw["resource_pools"]["rosi-site"]["partitions"]["gpu"]["typo"] = 1
    cases.append(raw)
    raw = _policy_raw()
    raw["targets"]["rosi"]["slurm"]["queues"]["short"]["typo"] = 1
    cases.append(raw)
    raw = _policy_raw()
    raw["targets"]["rosi"]["slurm"]["inspect"] = {"operations": ["jobs"], "typo": 1}
    cases.append(raw)
    raw = _policy_raw()
    raw["targets"]["rosi"]["slurm"]["discovery"] = {
        "partitions": ["gpu"],
        "fields": ["node-shapes"],
        "typo": 1,
    }
    cases.append(raw)
    raw = _policy_raw()
    raw["targets"]["rosi"]["slurm"]["tests"] = {
        "gpu": {
            "pairs": [{"account": "proj", "qos": "normal"}],
            "max-nodes": 1,
            "max-gpus-per-node": 1,
            "max-cpus-per-node": 8,
            "max-mem-per-node": "8000M",
            "max-time": "00:30:00",
            "typo": 1,
        }
    }
    cases.append(raw)
    raw = _policy_raw(client_overrides={"allowed_queues": {"rosi": ["short"]}})
    raw["clients"]["alpaka"]["typo_grant"] = 1
    cases.append(raw)
    for bad in cases:
        with pytest.raises(ConfigError, match="unknown key"):
            parse_config(bad)
    # Boolean/negative/overflow counts in pools, limits and drafts.
    for bad_table in (
        {"max-active-jobs": True},
        {"max-active-jobs": -1},
        {"max-active-jobs": 2**80},
        {"max-total-nodes": False},
        {"max-total-memory": "1.5M"},
    ):
        raw = _policy_raw()
        raw["resource_pools"]["rosi-site"].update(bad_table)
        with pytest.raises(ConfigError):
            parse_config(raw)
    raw = _policy_raw()
    raw["clients"]["alpaka"]["resource_limits"] = {
        "rosi-site": {"max-active-jobs": True}
    }
    with pytest.raises(ConfigError):
        parse_config(raw)
    raw = _policy_raw()
    raw["clients"]["alpaka"]["resource_limits"] = {
        "rosi-site": {"max-total-gpus": 33}
    }
    with pytest.raises(ConfigError, match="pool maximum"):
        parse_config(raw)
    # Zero explicitly denies a client/partition dimension and is valid (CPU
    # pool zero GPU is also valid).
    raw = _policy_raw()
    raw["clients"]["alpaka"]["resource_limits"] = {
        "rosi-site": {"max-total-gpus": 0}
    }
    cfg = parse_config(raw)
    assert cfg.policy_snapshot.clients["alpaka"].resource_limits["rosi-site"][
        "max-total-gpus"
    ] == 0
    raw = _policy_raw()
    raw["resource_pools"]["rosi-site"]["partitions"]["gpu"]["max-total-memory"] = 0
    cfg = parse_config(raw)
    assert cfg.policy_snapshot.pools["rosi-site"].partitions["gpu"].max_total_memory_mib == 0
    # Invalid target/queue/pool references in grants.
    for mutate, match in (
        (
            lambda raw: raw["clients"]["alpaka"]["allowed_queues"].__setitem__(
                "rosi", ["missing"]
            ),
            "unknown queue",
        ),
        (
            lambda raw: raw["clients"]["alpaka"]["queue_limits"].__setitem__(
                "rosi", {"missing": 1}
            ),
            "unknown queue",
        ),
        (
            lambda raw: raw["clients"]["alpaka"].__setitem__(
                "allowed_queues", {"missing-target": ["short"]}
            ),
            "unknown target",
        ),
        (
            lambda raw: raw["clients"]["alpaka"].__setitem__(
                "resource_limits", {"missing-pool": {"max-active-jobs": 1}}
            ),
            "unknown resource pool",
        ),
    ):
        raw = _policy_raw()
        mutate(raw)
        with pytest.raises(ConfigError, match=match):
            parse_config(raw)
    # Targets sharing a cluster id must agree on their pool membership.
    raw = _policy_raw()
    raw["targets"]["other"] = {
        "transport": "direct",
        "user": "agent",
        "cluster_id": "rosi-cluster",
        "container": {
            "runtime": "apptainer",
            "storage-root": "/scratch/agent/computemcp",
            "image": "docker://ubuntu:24.04",
        },
        "slurm": {"inspect": {"operations": ["jobs"]}},
    }
    with pytest.raises(ConfigError, match="cluster_id"):
        parse_config(raw)


def test_c03_discovery_test_grants_and_test_policies_validate():
    raw = _policy_raw()
    raw["clients"]["alpaka"]["slurm_discovery"] = {"rosi": ["@all-visible"]}
    raw["targets"]["rosi"]["slurm"]["discovery"] = {
        "partitions": ["@all-visible"],
        "fields": ["node-shapes"],
    }
    cfg = parse_config(raw)
    assert cfg.policy_snapshot.targets["rosi"].discovery.all_visible is True
    assert cfg.policy_snapshot.clients["alpaka"].slurm_discovery["rosi"] == frozenset(
        {"@all-visible"}
    )
    # Sentinel cannot be mixed or used for tests.
    for value, key in (
        (["gpu", "@all-visible"], "discovery"),
        (["@all-visible", "gpu"], "discovery"),
    ):
        raw = _policy_raw()
        raw["targets"]["rosi"]["slurm"]["discovery"] = {
            "partitions": value,
            "fields": ["node-shapes"],
        }
        with pytest.raises(ConfigError):
            parse_config(raw)
    raw = _policy_raw(client_overrides={"slurm_tests": {"rosi": ["@all-visible"]}})
    with pytest.raises(ConfigError, match="not allowed for tests"):
        parse_config(raw)
    raw = _policy_raw(
        client_overrides={"slurm_discovery": {"rosi": ["@all-visible", "gpu"]}}
    )
    with pytest.raises(ConfigError, match="sole list element"):
        parse_config(raw)
    # Empty discovery partition list must use explicit @all-visible instead.
    raw = _policy_raw()
    raw["targets"]["rosi"]["slurm"]["discovery"] = {
        "partitions": [],
        "fields": ["node-shapes"],
    }
    with pytest.raises(ConfigError, match="explicit all-visible"):
        parse_config(raw)
    # Test policies reject mixed pairs/accounts+qos and cartesian-style missing.
    base_test = {
        "max-nodes": 1,
        "max-gpus-per-node": 1,
        "max-cpus-per-node": 8,
        "max-mem-per-node": "8000M",
        "max-time": "00:30:00",
    }
    raw = _policy_raw()
    raw["targets"]["rosi"]["slurm"]["tests"] = {
        "gpu": {
            **base_test,
            "pairs": [{"account": "proj", "qos": "normal"}],
            "accounts": ["proj"],
            "qos": ["normal"],
        }
    }
    with pytest.raises(ConfigError, match="mixed"):
        parse_config(raw)
    raw = _policy_raw()
    raw["targets"]["rosi"]["slurm"]["tests"] = {
        "gpu": {**base_test, "accounts": ["proj"]}
    }
    with pytest.raises(ConfigError, match="accounts"):
        parse_config(raw)
    raw = _policy_raw()
    raw["targets"]["rosi"]["slurm"]["tests"] = {"gpu": {**base_test}}
    with pytest.raises(ConfigError, match="pairs"):
        parse_config(raw)
    # Inspect operations are a closed enum and require a non-empty list.
    for bad_ops in ([], ["shell"], ["jobs", "jobs"]):
        raw = _policy_raw()
        raw["targets"]["rosi"]["slurm"]["inspect"] = {"operations": bad_ops}
        with pytest.raises(ConfigError):
            parse_config(raw)


def test_c03_drafts_and_pagination_tables_strict_and_bounded():
    raw = _policy_raw()
    raw["drafts"] = {
        "lifetime-minutes": 30,
        "attempt-budget": 5,
        "min-interval-seconds": 0,
    }
    raw["pagination"] = {
        "default": 100,
        "max": 500,
        "cursor-ttl-seconds": 600,
        "cursor-max-offset": 0,
    }
    cfg = parse_config(raw)
    assert cfg.policy_snapshot.draft_defaults.attempt_budget == 5
    assert cfg.policy_snapshot.pagination.max == 500
    raw = _policy_raw()
    raw["drafts"] = {"unknown": 1}
    with pytest.raises(ConfigError, match="unknown key"):
        parse_config(raw)
    raw = _policy_raw()
    raw["pagination"] = {"default": 500, "max": 100}
    with pytest.raises(ConfigError, match="pagination.max"):
        parse_config(raw)
    raw = _policy_raw()
    raw["drafts"] = {"lifetime-minutes": True}
    with pytest.raises(ConfigError):
        parse_config(raw)


def test_c02_append_client_invalid_grant_keeps_file_and_existing_grants(tmp_path):
    import tomlkit
    from compute_mcp.config import append_client, append_token_hash

    cfg = tmp_path / "config.toml"
    tok = tmp_path / "tokens.toml"
    cfg.write_text(tomlkit.dumps(_policy_raw()))
    append_token_hash(tok, "newci", "plain", create=True)
    before = cfg.read_text()
    with pytest.raises(ConfigError, match="unknown queue"):
        append_client(cfg, "newci", ("rosi",), allowed_queues={"rosi": ["nope"]})
    assert cfg.read_text() == before
    with pytest.raises(ConfigError):
        append_client(
            cfg,
            "newci",
            ("rosi",),
            shared_create={"rosi": "yes"},
        )
    assert cfg.read_text() == before


def _worked_example_toml() -> str:
    return textwrap.dedent(
        """
        [targets.rosi-long]
        ssh_targets = ["rosi"]
        job_transport = "mux"
        user = "agent"
        client_key = "/home/operator/.ssh/computemcp_container"
        host_key_sha256 = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        host_key_algorithms = ["ssh-ed25519"]
        sharing = "exclusive"
        auto_connect = false
        provision_timeout = 960.0
        root_mode = "clean"
        home_base = "/scratch/operator/rosi-long/home"

        [targets.rosi-long.bundle]
        source = "computemcp-container"

        [targets.rosi-long.node]
        cpus = 96
        gpus = 4
        memory = "256000M"

        [targets.rosi-long.allocation]
        single-node = "gpu-proportional"
        multi-node = "full"
        max-nodes = 1

        [targets.rosi-long.slurm.sbatch]
        partition = "gpu-long"
        account = "proj-a"
        qos = "normal"
        time = "01:00:00"
        ntasks-per-node = 1

        [targets.rosi-long.slurm.sbatch-map]
        nodes = "nodes"
        gpus-per-node = "gres"
        cpus-per-node = "cpus-per-task"
        memory-per-node = "mem"

        [targets.rosi-long.slurm.srun]
        ntasks-per-node = 1
        cpu-bind = "none"

        [targets.rosi-long.slurm.srun-map]
        nodes = "nodes"
        cpus-per-node = "cpus-per-task"

        [targets.rosi-long.container]
        runtime = "apptainer"
        storage-root = "/scratch/operator/rosi-long"
        image = "docker://ubuntu:24.04"
        gpus = ["nvidia"]
        host-home = "/scratch/operator/rosi-long/home"
        sandbox = true
        build-location = "compute"
        """
    )


def test_c05_worked_example_loads_through_include_and_renders_1_2_4_gpus(tmp_path):
    from compute_mcp.allocation import compute_plan, render_args
    from compute_mcp.slurm_policy import PlanInput, plan_summary, resolve_effective_plan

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
    cfg = load_config(root)
    assert cfg.include_paths == (str(systems / "rosi-long.toml"),)
    target = cfg.targets["rosi-long"]
    # Legacy target keeps the exact legacy renderer behavior.
    assert target.slurm_policy is None
    expected = {
        1: (
            24,
            64000,
            "--account=proj-a --partition=gpu-long --qos=normal --time=01:00:00 "
            "--ntasks-per-node=1 --nodes=1 --gres=gpu:1 --cpus-per-task=24 "
            "--mem=64000M",
            "--ntasks-per-node=1 --cpu-bind=none --nodes=1 --cpus-per-task=24",
        ),
        2: (
            48,
            128000,
            "--account=proj-a --partition=gpu-long --qos=normal --time=01:00:00 "
            "--ntasks-per-node=1 --nodes=1 --gres=gpu:2 --cpus-per-task=48 "
            "--mem=128000M",
            "--ntasks-per-node=1 --cpu-bind=none --nodes=1 --cpus-per-task=48",
        ),
        4: (
            96,
            256000,
            "--account=proj-a --partition=gpu-long --qos=normal --time=01:00:00 "
            "--ntasks-per-node=1 --nodes=1 --gres=gpu:4 --cpus-per-task=96 "
            "--mem=256000M",
            "--ntasks-per-node=1 --cpu-bind=none --nodes=1 --cpus-per-task=96",
        ),
    }
    for gpus, (cpus, mem, sbatch_text, srun_text) in expected.items():
        resolved = compute_plan(target, {"gpus-per-node": gpus})
        sbatch, srun = render_args(target, resolved)
        assert resolved.cpus_per_node == cpus
        assert resolved.memory_per_node_mib == mem
        assert " ".join(sbatch) == sbatch_text
        assert " ".join(srun) == srun_text
        # The policy resolver renders the same live allocation options; the
        # extra fixed submission protocol flag is the only difference.
        plan = resolve_effective_plan(
            cfg.policy_snapshot,
            PlanInput(
                principal="ci",
                target="rosi-long",
                overrides={"gpus-per-node": gpus},
            ),
            mode="preview",
        )
        assert plan.resources.cpus == cpus
        assert plan.resources.memory_mib == mem
        assert list(plan.rendered.sbatch_argv) == list(sbatch) + ["--parsable"]
        assert plan.rendered.srun_argv == srun
        assert " ".join(plan_summary(plan)["args"]["sbatch"]) == sbatch_text


# ---------------------------------------------------------------------------
# C01 legacy config-version regression
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("version", [1, 3, "2", True, None])
def test_c01_unsupported_config_version_rejected(version):
    raw = base_raw()
    raw["config-version"] = version
    with pytest.raises(ConfigError, match="config-version"):
        parse_config(raw)


def test_c01_legacy_parser_rejects_v2_markers_without_version():
    raw = base_raw()
    raw["targets"]["hal"]["queues"] = {}
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(raw)
    raw = base_raw()
    raw["clients"]["alpaka"]["access"] = {}
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(raw)


def test_c03_inspect_accounting_lookback_default_validated_and_bounded():
    def policy(raw):
        snapshot = parse_config(raw).policy_snapshot
        assert snapshot is not None
        return snapshot.targets["rosi"].inspect

    raw = _policy_raw()
    raw["targets"]["rosi"]["slurm"]["inspect"] = {"operations": ["jobs"]}
    assert policy(raw).accounting_lookback_seconds == 86400
    raw = _policy_raw()
    raw["targets"]["rosi"]["slurm"]["inspect"] = {
        "operations": ["jobs"],
        "accounting-lookback-seconds": 3600,
    }
    assert policy(raw).accounting_lookback_seconds == 3600
    raw = _policy_raw()
    raw["targets"]["rosi"]["slurm"]["inspect"] = {
        "operations": ["jobs"],
        "accounting-lookback-seconds": 30 * 24 * 60 * 60,
    }
    assert policy(raw).accounting_lookback_seconds == 30 * 24 * 60 * 60
    for bad in (
        0,
        -1,
        True,
        "3600",
        1.5,
        30 * 24 * 60 * 60 + 1,
    ):
        raw = _policy_raw()
        raw["targets"]["rosi"]["slurm"]["inspect"] = {
            "operations": ["jobs"],
            "accounting-lookback-seconds": bad,
        }
        with pytest.raises(ConfigError):
            parse_config(raw)


def test_c01_config_version_only_allowed_in_entry_file(tmp_path: Path):
    included = tmp_path / "included.toml"
    included.write_text("config-version = 2\n")
    entry = tmp_path / "config.toml"
    entry.write_text('include = ["included.toml"]\n')
    with pytest.raises(ConfigError, match="entry config file"):
        load_config(entry)
    # The versionless parser still loads an ordinary include graph unchanged.
    included.write_text(
        '[targets.hal]\ntransport = "direct"\nuser = "agent"\n'
        "native_access = true\n"
    )
    entry.write_text(
        'include = ["included.toml"]\n'
        '[clients.alpaka]\ntoken = "secret"\ntargets = ["hal"]\n'
    )
    cfg = load_config(entry)
    assert cfg.config_version == 1
    assert "hal" in cfg.targets
