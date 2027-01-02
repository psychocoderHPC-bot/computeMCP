# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Tests for the interactive setup wizard.

Prompt I/O is injected, so every flow runs without a terminal.  The tests assert
that generated TOML actually loads through the real config loader, that the
token is stored hashed, and that a bad append rolls back.
"""

from __future__ import annotations

import json
import re
import tomllib
from pathlib import Path

import pytest

from compute_mcp.auth import hash_token
from compute_mcp.config import ConfigError, load_config
from compute_mcp.setup import (
    QueueEnvironmentAnswers,
    QueueProfileAnswers,
    ResourcePoolAnswers,
    TargetAnswers,
    TestPolicyAnswers,
    Wizard,
    WizardAbort,
    collect_target,
    render_gateway_config,
    render_resource_pool_block,
    render_target_block,
    render_target_file,
    render_tokens_file,
    run_add_target,
    run_bootstrap,
    target_relative_path,
    write_target_file,
)


def _wizard(values, *, terminal=True):
    it = iter(values)

    def _input(prompt=""):
        try:
            return next(it)
        except StopIteration as exc:
            raise AssertionError(f"wizard asked more questions than provided: {prompt}") from exc

    return Wizard(input_fn=_input, print_fn=lambda *a, **k: None, terminal=terminal)


# ---------------------------------------------------------------------------
# prompt helpers
# ---------------------------------------------------------------------------

def test_ask_uses_default_on_blank():
    w = _wizard(["", "value"])
    assert w.ask("q", default="fallback") == "fallback"
    assert w.ask("q") == "value"


def test_ask_requires_value_when_no_default():
    w = _wizard(["", "", "given"])
    assert w.ask("q") == "given"


def test_ask_choice_rejects_and_lists():
    w = _wizard(["podman", "docker"])
    assert w.ask("runtime", choices=("apptainer", "docker")) == "docker"


def test_ask_validator_reprompts():
    def valid_port(value):
        if not value.isdigit() or int(value) > 65535 or int(value) == 0:
            return "bad port"
        return None

    w = _wizard(["0", "70000", "2222"])
    assert w.ask("port", validator=valid_port) == "2222"


def test_confirm_defaults():
    assert _wizard([""]).confirm("q", default=True) is True
    assert _wizard([""]).confirm("q", default=False) is False
    assert _wizard(["n"]).confirm("q", default=True) is False
    assert _wizard(["yes"]).confirm("q", default=False) is True
    assert _wizard(["Y"]).confirm("q", default=False) is True
    assert _wizard(["YES"]).confirm("q", default=False) is True
    assert _wizard(["No"]).confirm("q", default=True) is False
    assert _wizard(["maybe", "Y"]).confirm("q", default=False) is True
    assert Wizard(answers=["YES"], terminal=False).confirm(
        "q", default=False
    ) is True


def test_non_terminal_aborts():
    w = _wizard([], terminal=False)
    with pytest.raises(WizardAbort):
        w.ask("q")


# ---------------------------------------------------------------------------
# rendering round-trips through the loader
# ---------------------------------------------------------------------------

def _full_target():
    return TargetAnswers(
        name="rosi",
        ssh_targets=("rosi",),
        user="agent",
        client_key="/home/u/.ssh/computemcp_container",
        host_key_sha256="SHA256:" + "a" * 40,
        bundle=True,
        use_slurm=True,
        container_runtime="apptainer",
        container_storage_root="/scratch/u/computemcp",
        container_image="docker://ubuntu:24.04",
        container_gpus=("nvidia", "amd"),
        node_cpus=24,
        node_gpus=4,
        node_memory="378000M",
        allocation_single="gpu-proportional",
        allocation_multi="exclusive",
        allocation_max_nodes=4,
        sbatch_partition="gpu",
        sbatch_time="02:00:00",
        sbatch_account="proj",
        srun_cpu_bind="none",
        resource_pool="rosi-site",
        default_queue="gpu-v100",
        queue_profiles=(
            QueueProfileAnswers(
                name="gpu-v100",
                partition="gpu",
                account="proj",
                qos="normal",
                max_nodes=4,
                max_gpus_per_node=4,
                max_cpus_per_node=24,
                max_mem_per_node="378000M",
                max_time="02:00:00",
                default_time="00:30:00",
                default_environment="development",
                environments=(
                    QueueEnvironmentAnswers(
                        name="development",
                        image="docker://ubuntu:24.04",
                        gpus=("nvidia",),
                        architecture="x86_64",
                        gpus_per_node=4,
                        container_user="developer",
                    ),
                ),
            ),
        ),
    )


@pytest.mark.parametrize("with_public_key", [True, False])
def test_wizard_agent_only_bundle_round_trip(tmp_path, monkeypatch, with_public_key):
    monkeypatch.setattr("compute_mcp.setup.probe_ssh_alias", lambda alias: None)
    public = str(tmp_path / "container.pub") if with_public_key else ""
    answers = collect_target(_wizard([
        "login", "tunnel", "login", "tester", "-", public, "",
        "", "n", "n",  # fingerprint, interactive auth, auto-connect
        "client", "y", "docker", str(tmp_path / "storage"), "ubuntu:24.04", "",
        "y", "", "n",  # provision, environment, Slurm
    ]), set())
    assert answers.client_key == ""
    config, _ = _write_and_load(tmp_path, answers)
    target = config.targets["login"]
    assert target.agent_path == "SSH_AUTH_SOCK"
    assert target.client_public_key == (public or None)
    assert target.client_key is None
    assert target.bundle is not None


def test_render_config_loads(tmp_path):
    target = _full_target()
    tokens = tmp_path / "tokens.toml"
    tokens.write_text('[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n')
    write_target_file(tmp_path, target)
    text = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=True,
        client_id="alpaka",
        client_targets=(),
        client_label=None,
        token_file=str(tokens),
        include=[target_relative_path("rosi")],
        client_access={},
        resource_pools=[ResourcePoolAnswers(name="rosi-site")],
    )
    config_path = tmp_path / "config.toml"
    config_path.write_text(text)
    cfg = load_config(config_path)
    t = cfg.targets["rosi"]
    assert cfg.config_version == 2
    assert "config-version = 2" in text
    assert t.node.cpus == 24
    assert t.node.gpus == 4
    assert t.container.runtime == "apptainer"
    assert t.container.gpus == ("nvidia", "amd")
    assert t.bundle.source == "computemcp-container"
    assert t.allocation.single_node == "gpu-proportional"
    assert t.slurm.sbatch.account is None
    assert (
        cfg.policy_snapshot.targets["rosi"].queues["gpu-v100"].association.account
        == "proj"
    )
    assert cfg.clients["alpaka"].allow_all is False
    assert cfg.clients["alpaka"].slurm_policy.access == {}


def test_render_gateway_config_admin_defaults_false_and_operator_explicit(tmp_path):
    token_path = tmp_path / "tokens.toml"
    token_path.write_text('[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n')
    base = dict(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_label=None,
        token_file=str(token_path),
    )
    default_text = render_gateway_config(
        **base, client_targets=(), client_access={}
    )
    assert "config-version = 2" in default_text
    assert "admin = false" in default_text
    assert "admin = true" not in default_text
    default_config = tmp_path / "default.toml"
    default_config.write_text(default_text)
    cfg_default = load_config(default_config, token_file=str(token_path))
    assert cfg_default.clients["alpaka"].admin is False
    assert cfg_default.clients["alpaka"].allow_all is False
    assert cfg_default.clients["alpaka"].slurm_policy.access == {}

    admin_config = tmp_path / "admin.toml"
    admin_config.write_text(
        render_gateway_config(
            **base, client_targets=(), client_access={}, client_admin=True
        )
    )
    cfg_admin = load_config(admin_config, token_file=str(token_path))
    assert cfg_admin.clients["alpaka"].admin is True
    assert cfg_admin.clients["alpaka"].allow_all is False

    with pytest.raises(ConfigError):
        render_gateway_config(**base, client_targets=("*",), client_admin=True)
    with pytest.raises(ConfigError, match="config v2"):
        render_gateway_config(
            **base, client_targets=(), client_access={}, config_version=1
        )
    with pytest.raises(ConfigError):
        render_gateway_config(
            **base, client_targets=(), client_access={}, client_admin="true"
        )

def test_bootstrap_v2_operator_is_explicit_admin_only(tmp_path):
    config_path = tmp_path / "config.toml"
    minimal = ["127.0.0.1", "2222", "n", "n"]
    rc = run_bootstrap(
        config_path,
        config_version=2,
        client_access={},
        wizard=_wizard(minimal),
    )
    assert rc == 0
    text = config_path.read_text()
    assert "admin = true" in text
    cfg = load_config(config_path)
    assert set(cfg.clients) == {"admin"}
    assert cfg.clients["admin"].admin is True
    assert cfg.clients["admin"].allow_all is False
    assert cfg.clients["admin"].slurm_policy.access == {}


def test_render_direct_target_loads(tmp_path):
    target = TargetAnswers(
        name="hal",
        transport="direct",
        direct_host="10.0.0.5",
        direct_port=2222,
        user="agent",
        client_key="/k",
    )
    tokens = tmp_path / "tokens.toml"
    tokens.write_text('[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n')
    write_target_file(tmp_path, target)
    text = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_targets=(),
        client_label="dev",
        token_file=str(tokens),
        include=[target_relative_path("hal")],
        client_access={},
    )
    config_path = tmp_path / "config.toml"
    config_path.write_text(text)
    cfg = load_config(config_path)
    assert cfg.targets["hal"].transport.kind == "direct"
    assert cfg.targets["hal"].transport.remote_host == "10.0.0.5"


def test_render_tokens_file_is_hashed():
    text = render_tokens_file([("alpaka", "plain-secret")])
    table = tomllib.loads(text)["tokens"]
    assert table["alpaka"].startswith("sha256:")
    assert "plain-secret" not in text


def test_render_target_block_is_parseable():
    block = render_target_block(_full_target())
    parsed = tomllib.loads(block)
    assert parsed["targets"]["rosi"]["node"]["cpus"] == 24
    assert parsed["targets"]["rosi"]["bundle"]["source"] == "computemcp-container"


# ---------------------------------------------------------------------------
# commented discovery defaults
# ---------------------------------------------------------------------------

def _discovery_target():
    """A tunnel target that leaves the commented-default options unset."""
    return TargetAnswers(
        name="rosi",
        ssh_targets=("rosi",),
        user="agent",
        client_key="/home/u/.ssh/k",
        host_key_check="off",  # blank fingerprint wizard path
        container_runtime="apptainer",
        bundle=True,
        bundle_deploy_dir="$HOME/computemcp/bundle",
    )


def _write_and_render(tmp_path, answers):
    """Write one target file plus its gateway config; return (config, text)."""
    token_path = tmp_path / "tokens.toml"
    token_path.write_text('[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n')
    config_path = tmp_path / "config.toml"
    text = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=True,
        client_id="alpaka",
        client_targets=(),
        client_label=None,
        token_file=str(token_path),
        include=[target_relative_path(answers.name)],
        client_access={},
    )
    config_path.write_text(text)
    write_target_file(tmp_path, answers)
    return config_path, text


def test_target_block_commented_defaults_present():
    block = render_target_block(_discovery_target())
    assert '# connect_command_mode = "on_failure"' in block
    assert "# provision_timeout = 900.0" in block
    assert "# sandbox = false" in block
    assert "# auto-deploy = true" in block
    assert "# gpus = []" in block
    assert "# interactive_auth = false" in block
    # A hand-built target that leaves algorithms unset shows the correct
    # commentable default (the wizard always sets the value itself now).
    assert '# host_key_algorithms = ["ssh-ed25519"]' in block
    assert "# host_key_algorithms = []" not in block


def test_minimal_target_block_commented_root_defaults_when_unset():
    block = render_target_block(
        TargetAnswers(
            name="min",
            ssh_targets=("ex",),
            client_key="/k",
            bundle=True,
            bundle_deploy_dir="$HOME/computemcp/bundle",
            host_key_check="on",
            minimal=True,
            use_slurm=True,
            auto_connect=False,
            resource_pool="pool",
            queue_profiles=(
                QueueProfileAnswers(name="q", partition="q", stub=True),
            ),
            inspect_operations=("partitions",),
            inspect_timeout_seconds=10,
            inspect_max_output_bytes=262144,
            inspect_cache_seconds=30,
        )
    )
    assert '# user = ""' in block
    assert '# route_host_key_sha256 = "SHA256:REPLACE_WITH_FINGERPRINT"' in block
    assert "# interactive_auth = false" in block
    assert "# auto_connect = false" in block


def test_docker_container_commented_resource_limits():
    block = render_target_block(
        TargetAnswers(
            name="hal",
            ssh_targets=("hal",),
            user="agent",
            client_key="/k",
            container_runtime="docker",
        )
    )
    assert "# cpus = 1" in block
    assert '# memory = "20G"' in block
    assert '# shm-size = "4G"' in block
    assert '# memory-swap = "20G"' in block
    assert "oom-score-adj" not in block
    # Apptainer rejects Docker-only limits; do not emit them there.
    apptainer = render_target_block(
        TargetAnswers(
            name="hal",
            ssh_targets=("hal",),
            user="agent",
            client_key="/k",
            container_runtime="apptainer",
        )
    )
    assert "# cpus = 1" not in apptainer
    assert '# memory = "20G"' not in apptainer
    assert "shm-size" not in apptainer
    assert "memory-swap" not in apptainer


def test_slurm_target_active_mappings_and_commented_defaults():
    block = render_target_block(_full_target())
    assert "# [targets.rosi.node]" not in block  # active node values exist
    assert "# default-gpus = 1" in block
    assert "# default-cpus = 4" in block
    assert "# [targets.rosi.slurm.sbatch.mapping]" not in block
    assert "[targets.rosi.slurm.sbatch.mapping]" in block
    assert 'gpus-per-node = "gres"' in block
    assert 'nodes = "nodes"' in block
    assert 'cpus-per-node = "cpus-per-task"' in block
    assert 'memory-per-node = "mem"' in block
    assert 'exclusive = "exclusive"' in block
    assert "[targets.rosi.slurm.srun.mapping]" in block
    parsed = tomllib.loads(block)
    assert parsed["targets"]["rosi"]["slurm"]["sbatch"]["mapping"] == {
        "nodes": "nodes",
        "gpus-per-node": "gres",
        "cpus-per-node": "cpus-per-task",
        "memory-per-node": "mem",
        "exclusive": "exclusive",
    }
    assert parsed["targets"]["rosi"]["slurm"]["srun"]["mapping"] == {
        "nodes": "nodes",
        "cpus-per-node": "cpus-per-task",
    }
    minimal = render_target_block(
        TargetAnswers(
            name="rosi",
            ssh_targets=("rosi",),
            user="agent",
            client_key="/k",
            bundle=True,
            use_slurm=True,
            container_runtime="apptainer",
            container_storage_root="/scratch/u/computemcp",
            resource_pool="rosi-site",
            default_queue="gpu",
            queue_profiles=(
                QueueProfileAnswers(
                    name="gpu",
                    partition="gpu",
                    account="proj",
                    qos="normal",
                    default_environment="development",
                    environments=(
                        QueueEnvironmentAnswers(
                            name="development",
                            image="docker://ubuntu:24.04",
                        ),
                    ),
                ),
            ),
        )
    )
    assert 'account = "proj"' in minimal
    assert "[targets.rosi.node]" in minimal
    assert "# cpus = 24" in minimal
    assert '# memory = "378000M"' in minimal
    assert '# single-node = "gpu-proportional"' in minimal
    assert '# multi-node = "full"' in minimal
    assert "# max-nodes = 4" in minimal
    assert '# mem = "100G"' in minimal
    assert '# cpu-bind = "none"' in minimal


def test_slurm_active_mapping_defaults_load():
    for answers in (_full_target(), TargetAnswers(
        name="rosi",
        ssh_targets=("rosi",),
        user="agent",
        client_key="/k",
        bundle=True,
        use_slurm=True,
        container_runtime="apptainer",
        container_storage_root="/scratch/u/computemcp",
        node_cpus=24,
        node_gpus=4,
        node_memory="378000M",
        allocation_single="gpu-proportional",
        allocation_multi="exclusive",
        allocation_max_nodes=1,
        sbatch_partition="gpu",
        sbatch_time="02:00:00",
        sbatch_account="proj",
        srun_cpu_bind="none",
        resource_pool="rosi-site",
        default_queue="gpu",
        queue_profiles=(
            QueueProfileAnswers(
                name="gpu",
                partition="gpu",
                account="proj",
                qos="normal",
                default_environment="development",
                environments=(
                    QueueEnvironmentAnswers(
                        name="development",
                        image="docker://ubuntu:24.04",
                    ),
                ),
            ),
        ),
    )):
        block = render_target_block(answers)
        parsed = tomllib.loads(block)
        mapping = parsed["targets"][answers.name]["slurm"]["sbatch"]["mapping"]
        assert mapping == {
            "gpus-per-node": "gres",
            "nodes": "nodes",
            "cpus-per-node": "cpus-per-task",
            "memory-per-node": "mem",
            "exclusive": "exclusive",
        }
        assert parsed["targets"][answers.name]["slurm"]["srun"]["mapping"] == {
            "nodes": "nodes",
            "cpus-per-node": "cpus-per-task",
        }
        # Validate through the real loader.
        from compute_mcp.config import parse_config

        raw = tomllib.loads(block)
        # parse_config takes a full gateway config; wrap target with a v2
        # client and the referenced resource pool.
        raw["config-version"] = 2
        raw["resource_pools"] = {
            "rosi-site": {
                "max-active-jobs": 1,
                "max-total-nodes": 1,
                "max-total-gpus": 1,
                "max-total-cpus": 1,
                "max-total-memory": "1024M",
                "max-submissions-per-minute": 1,
                "max-inspections-per-minute": 1,
                "max-tests-per-minute": 1,
            }
        }
        raw["clients"] = {
            "ci": {
                "token": "secret",
                "access": {answers.name: {"max-jobs": 1}},
            }
        }
        cfg = parse_config(raw)
        assert cfg.targets[answers.name].slurm.sbatch.mapping == mapping
        assert cfg.targets[answers.name].slurm.srun.mapping == {
            "nodes": "nodes",
            "cpus-per-node": "cpus-per-task",
        }


def test_target_block_no_duplicate_key_across_comment_and_active():
    block = render_target_block(_discovery_target())
    table = None
    seen: set[tuple[str | None, str]] = set()
    for raw in block.splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.startswith("["):
            table = line.strip("[]")
            continue
        body = line
        if body.startswith("# "):
            body = body[2:]
        elif body.startswith("#"):
            continue
        if "=" not in body:
            continue
        key = body.split("=", 1)[0].strip()
        ident = (table, key)
        assert ident not in seen, f"duplicate key {ident} in rendered block"
        seen.add(ident)


# Representative answer sets: plain tunnel, tunnel+container (apptainer and
# docker) with bundle, 2FA, and a full Slurm target.  Each must render into a
# config that loads, and every commented option line in it must keep the
# config loadable when that single line is uncommented.
def _exhaustive_targets():
    return [
        # (a) plain tunnel
        TargetAnswers(
            name="plain",
            ssh_targets=("plain",),
            user="agent",
            client_key="/home/u/.ssh/k",
        ),
        # (b) tunnel + apptainer container + bundle, fingerprint so
        # host_key_check stays "on"
        TargetAnswers(
            name="rosa",
            ssh_targets=("rosa",),
            user="agent",
            client_key="/home/u/.ssh/k",
            host_key_sha256="SHA256:" + "a" * 40,
            auto_connect=False,
            container_runtime="apptainer",
            container_storage_root="/scratch/u/computemcp",
            bundle=True,
        ),
        # (c) tunnel + docker container + bundle
        TargetAnswers(
            name="dock",
            ssh_targets=("dock",),
            user="agent",
            client_key="/home/u/.ssh/k",
            host_key_sha256=None,
            host_key_check="off",
            container_runtime="docker",
            container_storage_root="/scratch/u/computemcp",
            bundle=True,
        ),
        # (c2) tunnel + podman container + bundle
        _container_host_target(),
        # (d) direct
        TargetAnswers(
            name="dial",
            transport="direct",
            direct_host="10.0.0.5",
            direct_port=2222,
            user="agent",
            client_key="/k",
        ),
        # (e) 2FA tunnel target
        TargetAnswers(
            name="otp",
            ssh_targets=("otp",),
            user="agent",
            client_key="/k",
            interactive_auth=True,
            auto_connect=False,
        ),
        # (f) full config v2 Slurm target (node, allocation, queues)
        _full_target(),
    ]


def _target_option_lines(text):
    """Commented option lines of a rendered target, counting occurrences.

    A prose comment line (file prologue, inline notes) is not ``# key = value``
    and is skipped; only option lines belonging to the active table are
    returned (commented subtable blocks are exercised as whole blocks by the
    other sweep).  Each table key is exercised once.
    """
    lines: list[tuple[str, tuple[str, str]]] = []
    table = ""
    comment_table = ""
    seen: set[tuple[str, str]] = set()
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("# ["):
            match = re.match(r"#\s+\[([^\]]+)\]$", stripped)
            if match:
                comment_table = match.group(1).strip()
            continue
        if stripped.startswith("[") and stripped.endswith("]"):
            table = stripped[1:-1]
            comment_table = table
            continue
        if line.startswith("# "):
            body = line[2:]
            key, sep, _value = body.partition(" = ")
            if (
                sep
                and comment_table == table
                and re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]*", key)
            ):
                if (table, key) not in seen:
                    seen.add((table, key))
                    lines.append((line, (table, key)))
            continue
        comment_table = table
    return lines


def _main_config_option_lines(text):
    """Commented option lines of the main gateway config.

    Prose lines (the file prologue starts with uppercase) are not of the shape
    ``# key = `` and are skipped; the option lines carry the defaults the
    [server] table would pick up when uncommented.
    """
    return [
        line
        for line in text.splitlines()
        if re.match(r"^# [a-z][a-z_]* = ", line)
    ]


def test_every_commented_default_loads_when_uncommented(tmp_path):
    """Exhaustive sweep: every commented option line must load uncommented.

    Each target of the matrix renders into a real include-based config; then
    every commented option line (prose skipped) is uncommented one at a time
    and ``load_config`` must succeed -- with zero exceptions, including
    ``route_host_key_sha256`` whose placeholder now passes the fingerprint
    format check (see
    :func:`test_route_fingerprint_placeholder_is_valid_toml`).
    """
    exercised = 0
    failures: list[str] = []
    targets = _exhaustive_targets()
    for answers in targets:
        config_path = tmp_path / answers.name / "config.toml"
        config_path.parent.mkdir(parents=True, exist_ok=True)
        token_path = config_path.parent / "tokens.toml"
        token_path.write_text('[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n')
        config_path.write_text(
            render_gateway_config(
                listen="127.0.0.1",
                port=2222,
                allow_enrollment=True,
                client_id="alpaka",
                client_targets=(),
                client_label=None,
                token_file=str(token_path),
                include=[target_relative_path(answers.name)],
                client_access={},
                resource_pools=(
                    [ResourcePoolAnswers(name="rosi-site")]
                    if answers.queue_profiles
                    else None
                ),
            )
        )
        target_path = write_target_file(config_path.parent, answers)
        # Main config: only the root ``key = `` option lines (prose is
        # uppercase and therefore not matched).
        main_text = config_path.read_text()
        try:
            load_config(config_path)
        except ConfigError as exc:
            failures.append(f"target {answers.name}: base config does not load: {exc}")
        main_lines, main_candidates = _active_table_commented_options(main_text)
        for index, _raw, key, table in main_candidates:
            exercised += 1
            variant = main_lines.copy()
            variant[index] = main_lines[index].lstrip()[1:].lstrip()
            config_path.write_text("\n".join(variant) + "\n")
            try:
                load_config(config_path)
            except ConfigError as exc:
                failures.append(
                    f"main config ({answers.name}) [{table}] {key}\n"
                    f"    {_classify(exc) if _looks_like_toml_error(exc) else 'rejected: ' + str(exc)}"
                )
            finally:
                config_path.write_text(main_text)
        # Target file: every table-scoped option line exactly once.
        original_text = target_path.read_text()
        table_keys = _collect_table_keys(original_text)
        for line, where in _target_option_lines(original_text):
            key = where[1]
            active_keys = table_keys.get(where[0], {}).get("active", set())
            if key in ("use-site-account", "use-site-qos") and (
                "account" in active_keys or "qos" in active_keys
            ):
                continue
            if key == "mem" and "queues" in original_text:
                continue
            if key in ("clean-image", "image-digest") and 'root_mode = "clean"' not in original_text:
                continue
            exercised += 1
            variant = original_text.replace(line, line[2:], 1)
            if key == "memory-swap":  # needs the memory limit it extends
                variant = variant.replace("# memory = ", "memory = ", 1)
            target_path.write_text(variant)
            try:
                load_config(config_path)
            except ConfigError as exc:
                failures.append(
                    f"target {answers.name} [{where[0] or 'root'}] {line!r}\n"
                    f"    {_classify(exc) if _looks_like_toml_error(exc) else 'rejected: ' + str(exc)}"
                )
            finally:
                target_path.write_text(original_text)
    assert exercised, "no commented option lines were exercised at all"
    assert not failures, "uncommentable commented defaults:\n" + "\n".join(failures)
    # Report what the sweep covered.
    print(f"exercised {exercised} commented option lines across {len(targets)} targets; zero fail")


def _looks_like_toml_error(exc: ConfigError) -> bool:
    text = str(exc)
    return "malformed TOML" in text or "TOMLDecodeError" in text


def _classify(exc: ConfigError) -> str:
    text = str(exc)
    if "malformed TOML" in text or "TOMLDecodeError" in text:
        return f"invalid TOML: {text}"
    return f"loaded as TOML but rejected by the loader: {text}"


def test_route_fingerprint_placeholder_is_valid_toml(tmp_path):
    """The route fingerprint placeholder is valid TOML and loads uncommented.

    ``SHA256:REPLACE_WITH_FINGERPRINT`` is a format-complete placeholder
    that passes the loader's route host-key check, so uncommenting the
    rendered line keeps the config loadable; a real fingerprint on the same
    line loads as well.
    """
    token_path = tmp_path / "tokens.toml"
    token_path.write_text('[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n')
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        render_gateway_config(
            listen="127.0.0.1", port=2222, allow_enrollment=False,
            client_id="alpaka", client_targets=(), client_label=None,
            token_file=str(token_path),
            include=[target_relative_path("rosi")],
            client_access={},
        )
    )
    path = write_target_file(tmp_path, _discovery_target())
    base_text = path.read_text()
    placeholder = '# route_host_key_sha256 = "SHA256:REPLACE_WITH_FINGERPRINT"'
    assert base_text.count(placeholder) == 1

    # The placeholder itself loads when uncommented.
    candidate = base_text.replace(placeholder, placeholder[2:], 1)
    tomllib.loads(candidate)
    path.write_text(candidate)
    try:
        load_config(config_path)
    finally:
        path.write_text(base_text)

    # A full fingerprint on the same line loads as well.
    fingerprint = "SHA256:" + "a" * 40
    full_line = f'# route_host_key_sha256 = "{fingerprint}"'
    candidate = base_text.replace(placeholder, full_line, 1)
    tomllib.loads(candidate)
    candidate = candidate.replace(full_line, full_line[2:], 1)
    tomllib.loads(candidate)
    path.write_text(candidate)
    try:
        load_config(config_path)
    finally:
        path.write_text(base_text)


def test_commented_bundle_deploy_dir_default():
    # A bundle target without an explicit deploy dir shows the documented
    # default location, which loads when uncommented.
    answers = TargetAnswers(
        name="rosi",
        ssh_targets=("rosi",),
        user="agent",
        client_key="/k",
        container_runtime="apptainer",
        bundle=True,
    )
    assert '# deploy-dir = "$HOME/computemcp/bundle"' in render_target_block(answers)


def test_commented_default_values_are_valid():
    # The apptainer+bundle discovery target carries the corrected values.
    block = render_target_block(_discovery_target())
    assert '# container_user = "ubuntu"' in block
    assert '# build-location = "login"' in block
    assert '# route_host_key_sha256 = "SHA256:REPLACE_WITH_FINGERPRINT"' in block
    assert '# host-home = "$HOME/computemcp-homes/rosi/home"' in block
    assert '# home_base = "/scratch/USER/computemcp-homes"' in block
    assert '# storage-root = "/scratch/USER/computemcp"' in block
    # Runtime-appropriate image per target: docker:// for Apptainer (which
    # cannot pull docker tags), plain tag for Docker.
    apptainer_block = render_target_block(
        TargetAnswers(
            name="hal",
            ssh_targets=("hal",),
            user="agent",
            client_key="/k",
            container_runtime="apptainer",
        )
    )
    docker_block = render_target_block(
        TargetAnswers(
            name="hal",
            ssh_targets=("hal",),
            user="agent",
            client_key="/k",
            container_runtime="docker",
        )
    )
    assert '# image = "docker://ubuntu:24.04"' in apptainer_block
    assert '# image = "ubuntu:24.04"' in docker_block
    # host-home substitutes the target name and is non-empty; it also shows
    # for the docker target above.
    assert f'# host-home = "$HOME/computemcp-homes/hal/home"' in docker_block
    assert f'# host-home = "$HOME/computemcp-homes/hal/home"' in apptainer_block
    assert '# route_host_key_sha256 = "SHA256:REPLACE_WITH_FINGERPRINT"' in docker_block
    assert '# route_host_key_sha256 = "SHA256:REPLACE_WITH_FINGERPRINT"' in apptainer_block
    assert '# container_user = "ubuntu"' in docker_block
    assert '# container_user = "ubuntu"' in apptainer_block


def test_default_generated_home_base_is_outside_default_storage_root(tmp_path):
    from compute_mcp.bundle import environment_deployment_layout
    from compute_mcp.config import ConfigError

    answers = _full_target()
    answers.container_storage_root = "/scratch/USER/computemcp"
    answers.home_base = "/scratch/USER/computemcp-homes"
    (tmp_path / "safe").mkdir()
    cfg, _ = _write_and_load(tmp_path / "safe", answers)
    target = cfg.targets["rosi"]
    assert target.home_base == "/scratch/USER/computemcp-homes"
    assert target.container.storage_root == "/scratch/USER/computemcp"
    assert not target.home_base.startswith(
        target.container.storage_root.rstrip("/") + "/"
    )
    layout = environment_deployment_layout(
        target, "gpu-v100", "development", principal="alpaka"
    )
    expected_profile = next(
        iter(
            cfg.policy_snapshot.targets["rosi"].queues["gpu-v100"].environments
        )
    )
    assert expected_profile == "development"
    assert layout.home_base == (
        "/scratch/USER/computemcp-homes/rosi/queues/gpu-v100/environments/development"
    )
    assert layout.environment_dir == (
        "/scratch/USER/computemcp/rosi/queues/gpu-v100/environments/development"
    )

    # The old overlapping default must still fail closed at config load.
    legacy = _full_target()
    legacy.container_storage_root = "/scratch/USER/computemcp"
    legacy.home_base = "/scratch/USER/computemcp/home"
    (tmp_path / "bad").mkdir()
    with pytest.raises(ConfigError, match="overlap"):
        _write_and_load(tmp_path / "bad", legacy)


def test_bootstrap_main_config_commented_defaults_parse_and_load(tmp_path):
    config_path, text = _write_and_render(tmp_path, _discovery_target())
    assert "# request_timeout = 30.0" in text
    assert "# exec_timeout = 900.0" in text
    assert "# enroll_ttl = 600.0" in text
    assert "# enroll_max_pending = 32" in text
    assert "# connect_timeout = 10.0" in text
    assert "# internal_port_min = 31000" in text
    assert "# idle_timeout = 3600.0" in text
    assert "# max_per_client = 16" in text
    assert "# output_buffer_bytes = 4194304" in text
    tomllib.loads(text)
    load_config(config_path)
    # Uncommenting one enrollment default keeps the file valid TOML.
    uncommented = text.replace("# enroll_ttl = 600.0", "enroll_ttl = 600.0", 1)
    assert tomllib.loads(uncommented)["server"]["enroll_ttl"] == 600.0


def test_render_direct_target_omits_tunnel_only_defaults():
    target = TargetAnswers(
        name="hal",
        transport="direct",
        direct_host="10.0.0.5",
        direct_port=2222,
        user="agent",
        client_key="/k",
    )
    block = render_target_block(target)
    assert "proxy_jump" not in block


# ---------------------------------------------------------------------------
# bootstrap flow
# ---------------------------------------------------------------------------

def _bootstrap_answers(job_transport="direct"):
    return [
        "127.0.0.1", "2222", "",               # server + enrollment (default on)
        "y",                                   # set up a target
        "rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k",
        "SHA256:" + "a" * 40,                  # fingerprint pins verification
        "ssh-ed25519",                         # host-key algorithms
        "n",                                   # no 2FA
        "y",                                   # auto-connect on gateway start
        "client",                              # route control
        "y", "apptainer", "/scratch/u/computemcp", "docker://ubuntu:24.04", "nvidia",
        "y",                                   # build/start the container? yes
        "",                                    # pre-provision environment (none)
        "y",                                   # behind a Slurm scheduler? yes
        job_transport,                         # job transport (direct default)
        "y",                                   # slurm description
        "24", "4", "378000M", "gpu-proportional", "exclusive", "4", "gpu", "02:00:00", "proj", "none",
        "gpu-v100", "gpu", "proj", "normal", "development",
        "docker://ubuntu:24.04", "04:00:00", "00:30:00", "rosi-site",
        "n",                                   # no more targets
    ]


def test_bootstrap_writes_config_and_hashed_token(tmp_path):
    config_path = tmp_path / "config.toml"
    rc = run_bootstrap(config_path, wizard=_wizard(_bootstrap_answers()))
    assert rc == 0
    assert config_path.exists()
    token_path = tmp_path / "tokens.toml"
    assert token_path.exists()
    assert (config_path.stat().st_mode & 0o777) == 0o600
    assert (token_path.stat().st_mode & 0o777) == 0o600

    cfg = load_config(config_path)
    assert set(cfg.targets) == {"rosi"}
    # Bootstrap mints only the operator token, not a per-project one.
    assert set(cfg.clients) == {"admin"}
    assert cfg.clients["admin"].allow_all is False
    assert set(cfg.clients["admin"].slurm_policy.access) == {"rosi"}
    assert cfg.clients["admin"].slurm_policy.access["rosi"].max_jobs == 2147483647
    assert cfg.clients["admin"].admin is True
    assert "admin = true" in config_path.read_text()
    assert "config-version = 2" in config_path.read_text()


async def test_bootstrap_approval_command_uses_explicit_access_tree_and_approves(
    tmp_path, monkeypatch
):
    import shlex
    import socket

    import aiohttp
    from aiohttp import web

    from compute_mcp import control as control_mod
    from compute_mcp.gateway import Gateway
    from compute_mcp.handshake import _poll, _request_enrollment

    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    answers = list(_bootstrap_answers())
    assert answers[1] == "2222"
    answers[1] = str(port)
    output: list[str] = []
    config_path = tmp_path / "config.toml"
    rc = run_bootstrap(
        config_path,
        wizard=Wizard(answers=answers, terminal=False, print_fn=output.append),
    )
    assert rc == 0
    approve_lines = [
        line.strip()
        for line in output
        if "computeMCP-gatewayctl approve" in line
    ]
    assert len(approve_lines) == 2
    commands = [
        shlex.split(line.split("#", 1)[0].strip())
        for line in approve_lines
    ]
    assert commands[0][:3] == [
        "computeMCP-gatewayctl", "approve", "<request-id>"
    ]
    assert commands[0][3:] == ["--access-target", "rosi"]
    assert commands[1][3:] == [
        "--access-target", "rosi=max-jobs=1"
    ]
    for tokens in commands:
        assert "--admin" not in tokens
        assert "--access-json" not in tokens

    cfg = load_config(config_path)
    gateway = Gateway(cfg)
    runner = web.AppRunner(gateway.create_app())
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", port)
    await site.start()
    base = f"http://127.0.0.1:{port}"
    try:
        created = await _request_enrollment(
            base, "newci", ["rosi"], "CI", 5.0
        )
        rid = created["request_id"]
        secret = created["poll_secret"]
        # Approval stays manual: no auto-approval before the operator runs it.
        async with aiohttp.ClientSession() as session:
            async with session.get(
                f"{base}/v1/enroll/{rid}",
                headers={"X-Enroll-Secret": secret},
            ) as response:
                assert response.status == 200
                assert (await response.json())["status"] == "pending"

        args = control_mod.build_parser().parse_args(
            ["--config", str(config_path)]
            + [
                rid if token == "<request-id>" else token
                for token in tokens[1:]
            ]
        )
        monkeypatch.delenv("COMPUTEMCP_GATEWAY", raising=False)
        monkeypatch.delenv("COMPUTEMCP_TOKEN", raising=False)
        assert await control_mod._run(args) == 0
        result = await _poll(base, rid, secret, 5.0, 0.05)
        assert result["status"] == "approved"
        assert result["token"]
    finally:
        await runner.cleanup()


def test_bootstrap_writes_slurm_account(tmp_path):
    config_path = tmp_path / "config.toml"
    run_bootstrap(config_path, wizard=_wizard(_bootstrap_answers()))
    target_path = tmp_path / "systems" / "rosi.toml"
    text = target_path.read_text()
    assert 'account = "proj"' in text
    cfg = load_config(config_path)
    assert cfg.targets["rosi"].slurm.sbatch.account is None
    assert (
        cfg.policy_snapshot.targets["rosi"].queues["gpu-v100"].association.account
        == "proj"
    )
    # The wizard's default job transport is direct and omits the active key.
    assert cfg.targets["rosi"].job_transport == "direct"
    active = [line for line in text.splitlines() if not line.startswith("#")]
    assert "job_transport = " not in "\n".join(active)
    assert '# job_transport = "direct"' in text


def test_bootstrap_slurm_gpus_zero_reprompts_and_generated_config_loads(tmp_path):
    answers = list(_bootstrap_answers())
    idx = answers.index("24")
    # Reject 0 at prompt time (node.gpus is positive) and accept the retry.
    answers.insert(idx + 1, "0")
    config_path = tmp_path / "config.toml"
    rc = run_bootstrap(config_path, wizard=_wizard(answers))
    assert rc == 0
    cfg = load_config(config_path)
    assert cfg.targets["rosi"].node.gpus == 4


def test_bootstrap_slurm_gpus_blank_omits_node_gpus_and_loads(tmp_path):
    answers = list(_bootstrap_answers())
    idx = answers.index("24")
    answers[idx + 1] = ""
    answers[answers.index("gpu-proportional")] = "cpu-proportional"
    config_path = tmp_path / "config.toml"
    rc = run_bootstrap(config_path, wizard=_wizard(answers))
    assert rc == 0
    cfg = load_config(config_path)
    assert cfg.targets["rosi"].node.cpus == 24
    assert cfg.targets["rosi"].node.gpus is None
    assert cfg.targets["rosi"].allocation.single_node == "cpu-proportional"
    text = (tmp_path / "systems" / "rosi.toml").read_text()
    raw = tomllib.loads(text)["targets"]["rosi"]
    assert "gpus" not in raw.get("node", {})
    assert "gpus-per-node" not in raw["queues"]["gpu-v100"]["environments"]["development"]
    assert "# gpus = 4" in text  # commented discovery default only
    profile = cfg.policy_snapshot.targets["rosi"].queues["gpu-v100"]
    assert profile.environments["development"].gpus_per_node is None


def test_render_target_rejects_non_positive_node_gpus():
    target = _full_target()
    target.node_gpus = 0
    with pytest.raises(ConfigError, match="node.gpus"):
        render_target_block(target)


def test_bootstrap_job_transport_mux_is_asked_and_rendered(tmp_path):
    config_path = tmp_path / "config.toml"
    rc = run_bootstrap(
        config_path, wizard=_wizard(_bootstrap_answers(job_transport="mux"))
    )
    assert rc == 0
    text = (tmp_path / "systems" / "rosi.toml").read_text()
    assert 'job_transport = "mux"' in text
    assert load_config(config_path).targets["rosi"].job_transport == "mux"


def test_bootstrap_omits_slurm_account_when_empty(tmp_path):
    # Same as _bootstrap_answers but the Slurm account question is answered
    # with an empty string (optional, empty allowed).
    answers = list(_bootstrap_answers())
    answers[answers.index("proj")] = ""
    config_path = tmp_path / "config.toml"
    rc = run_bootstrap(config_path, wizard=_wizard(answers))
    assert rc == 0
    target_path = tmp_path / "systems" / "rosi.toml"
    text = target_path.read_text()
    sbatch_section = text.split("[targets.rosi.slurm.sbatch]", 1)[1].split("\n[", 1)[0]
    assert "account" not in sbatch_section
    assert "[targets.rosi.slurm.sbatch]" in text
    cfg = load_config(config_path)
    assert cfg.targets["rosi"].slurm.sbatch.account is None
    assert (
        cfg.policy_snapshot.targets["rosi"].queues["gpu-v100"].association.account
        == "proj"
    )


def test_bootstrap_enables_enrollment_by_default(tmp_path):
    config_path = tmp_path / "config.toml"
    output: list[str] = []
    run_bootstrap(
        config_path,
        wizard=Wizard(
            answers=_bootstrap_answers(), terminal=False, print_fn=output.append
        ),
    )
    cfg = load_config(config_path)
    assert cfg.server.allow_enrollment is True
    assert "allow_enrollment = true" in config_path.read_text()
    prompt_text = "\n".join(output)
    assert "enabled by default" in prompt_text
    assert "approval stays manual" in prompt_text
    assert "[server] allow_enrollment" in prompt_text


def test_bootstrap_can_disable_enrollment(tmp_path):
    answers = list(_bootstrap_answers())
    answers[2] = "n"  # enrollment off
    config_path = tmp_path / "config.toml"
    run_bootstrap(config_path, wizard=_wizard(answers))
    cfg = load_config(config_path)
    assert cfg.server.allow_enrollment is False


def test_bootstrap_renders_absolute_token_file_for_relative_config(
    tmp_path, monkeypatch
):
    first = tmp_path / "first"
    second = tmp_path / "second"
    first.mkdir()
    second.mkdir()
    monkeypatch.chdir(first)
    minimal = ["127.0.0.1", "2222", "n", "n"]
    assert run_bootstrap("config.toml", wizard=_wizard(minimal)) == 0
    rendered = tomllib.loads((first / "config.toml").read_text())["auth"]
    assert Path(rendered["token_file"]).is_absolute()
    assert Path(rendered["token_file"]) == (first / "tokens.toml").resolve()
    monkeypatch.chdir(second)
    cfg = load_config(first / "config.toml")
    assert Path(cfg.token_file).is_absolute()
    assert not (second / "tokens.toml").exists()


def test_bootstrap_preserves_symlinked_config_path(tmp_path):
    from compute_mcp.config import _config_file_lock

    real = tmp_path / "real"
    real.mkdir()
    link = tmp_path / "link"
    link.symlink_to(real, target_is_directory=True)
    config_path = link / "config.toml"
    minimal = ["127.0.0.1", "2222", "n", "n"]
    assert run_bootstrap(config_path, wizard=_wizard(minimal)) == 0
    rendered = tomllib.loads(config_path.read_text())["auth"]
    token_file = Path(rendered["token_file"])
    assert token_file.is_absolute()
    assert token_file == link.absolute() / "tokens.toml"
    assert token_file.parent == link.absolute()
    for name in ("tokens.toml", "operator.token"):
        assert (link / name).samefile(real / name)
    cfg = load_config(config_path)
    assert Path(cfg.token_file) == token_file
    with _config_file_lock(config_path):
        pass
    assert (link / "config.toml.lock").samefile(real / "config.toml.lock")


def test_bootstrap_refuses_overwrite_without_force(tmp_path):
    config_path = tmp_path / "config.toml"
    run_bootstrap(config_path, wizard=_wizard(_bootstrap_answers()))
    with pytest.raises(WizardAbort):
        run_bootstrap(config_path, wizard=_wizard([]))


def test_bootstrap_force_overwrites(tmp_path):
    config_path = tmp_path / "config.toml"
    run_bootstrap(config_path, wizard=_wizard(_bootstrap_answers()))
    # A minimal second run with --force: no target.
    minimal = ["127.0.0.1", "2222", "n", "n"]
    rc = run_bootstrap(config_path, force=True, wizard=_wizard(minimal))
    assert rc == 0
    cfg = load_config(config_path)
    assert set(cfg.clients) == {"admin"}
    assert cfg.targets == {}


def test_bootstrap_keeps_existing_parent_directory_mode(tmp_path, monkeypatch):
    shared = tmp_path / "shared"
    shared.mkdir()
    shared.chmod(0o755)
    monkeypatch.chdir(shared)
    rc = run_bootstrap("config.toml", wizard=_wizard(_bootstrap_answers()))
    assert rc == 0
    assert (shared.stat().st_mode & 0o777) == 0o755


def test_bootstrap_failure_keeps_existing_parent_directory_mode(tmp_path, monkeypatch):
    import compute_mcp.setup as setup_module

    shared = tmp_path / "shared"
    shared.mkdir()
    shared.chmod(0o755)
    config_path = shared / "config.toml"

    def bad_load(path, token_file=None):
        raise ConfigError("injected failure")

    monkeypatch.setattr(setup_module, "load_config", bad_load)
    with pytest.raises(WizardAbort):
        run_bootstrap(config_path, wizard=_wizard(_bootstrap_answers()))
    assert (shared.stat().st_mode & 0o777) == 0o755
    assert not config_path.exists()


def test_bootstrap_creates_new_parent_directory_private(tmp_path):
    config_path = tmp_path / "new" / "config.toml"
    rc = run_bootstrap(config_path, wizard=_wizard(_bootstrap_answers()))
    assert rc == 0
    assert (config_path.parent.stat().st_mode & 0o777) == 0o700


def test_bootstrap_stores_only_the_hash(tmp_path, capsys):
    config_path = tmp_path / "config.toml"
    run_bootstrap(config_path, wizard=_wizard(_bootstrap_answers()))
    tokens_text = (tmp_path / "tokens.toml").read_text()
    table = tomllib.loads(tokens_text)["tokens"]
    stored = table["admin"]
    assert stored.startswith("sha256:")
    # The config itself must not contain a plaintext token.
    assert "token =" not in config_path.read_text()


def test_bootstrap_non_terminal_aborts(tmp_path):
    with pytest.raises(WizardAbort):
        run_bootstrap(tmp_path / "config.toml", wizard=_wizard([], terminal=False))


def test_bootstrap_no_orphan_token_when_validation_fails(tmp_path, monkeypatch):
    """A failed bootstrap must not leave a hashed token behind."""
    import compute_mcp.setup as setup_module

    # Force the post-write validation to fail.
    def bad_load(path, token_file=None):
        raise ConfigError("injected failure")

    monkeypatch.setattr(setup_module, "load_config", bad_load)
    with pytest.raises(WizardAbort):
        run_bootstrap(tmp_path / "config.toml", wizard=_wizard(_bootstrap_answers()))
    assert not (tmp_path / "config.toml").exists()
    assert not (tmp_path / "tokens.toml").exists()


def test_bootstrap_force_malformed_tokens_restores_preexisting_files(tmp_path):
    from compute_mcp.config import OPERATOR_TOKEN_NAME

    config_path = tmp_path / "config.toml"
    token_path = tmp_path / "tokens.toml"
    operator_path = tmp_path / OPERATOR_TOKEN_NAME
    target_path = tmp_path / "systems" / "rosi.toml"
    target_path.parent.mkdir()
    config_path.write_text("# pre-existing gateway config\n[server]\nport = 1111\n")
    token_path.write_text("[tokens\nbroken = ")
    operator_path.write_text("pre-existing-operator-token\n")
    target_path.write_text("# pre-existing target file\n")
    managed = (config_path, token_path, operator_path, target_path)
    snapshots = {
        path: (path.read_text(), path.stat().st_mode & 0o777)
        for path in managed
    }

    with pytest.raises(WizardAbort):
        run_bootstrap(
            config_path,
            force=True,
            wizard=_wizard(_bootstrap_answers()),
        )
    for path in managed:
        expected_text, expected_mode = snapshots[path]
        assert path.exists(), path
        assert path.read_text() == expected_text, path
        assert (path.stat().st_mode & 0o777) == expected_mode, path


def test_bootstrap_force_failure_restores_preexisting_files(tmp_path, monkeypatch):
    import compute_mcp.setup as setup_module
    from compute_mcp.config import OPERATOR_TOKEN_NAME

    config_path = tmp_path / "config.toml"
    token_path = tmp_path / "tokens.toml"
    operator_path = tmp_path / OPERATOR_TOKEN_NAME
    target_path = tmp_path / "systems" / "rosi.toml"
    target_path.parent.mkdir()
    config_path.write_text("# pre-existing gateway config\n[server]\nport = 1111\n")
    token_path.write_text('[tokens]\n"old" = "sha256:' + "b" * 64 + '"\n')
    operator_path.write_text("pre-existing-operator-token\n")
    target_path.write_text("# pre-existing target file\n")
    managed = (config_path, token_path, operator_path, target_path)
    snapshots = {
        path: (path.read_text(), path.stat().st_mode & 0o777)
        for path in managed
    }

    def bad_load(path, token_file=None):
        raise ConfigError("injected failure")

    monkeypatch.setattr(setup_module, "load_config", bad_load)
    with pytest.raises(WizardAbort):
        run_bootstrap(
            config_path,
            force=True,
            wizard=_wizard(_bootstrap_answers()),
        )
    for path in managed:
        expected_text, expected_mode = snapshots[path]
        assert path.exists(), path
        assert path.read_text() == expected_text, path
        assert (path.stat().st_mode & 0o777) == expected_mode, path


def test_ask_rejects_control_characters():
    w = _wizard(["bad\tvalue", "good"])
    assert w.ask("q") == "good"


# ---------------------------------------------------------------------------
# add-target flow
# ---------------------------------------------------------------------------

def _minimal_bootstrap(tmp_path):
    config_path = tmp_path / "config.toml"
    run_bootstrap(
        config_path,
        wizard=_wizard(["127.0.0.1", "2222", "n", "n"]),
    )
    return config_path


def test_add_target_appends_and_validates(tmp_path):
    config_path = _minimal_bootstrap(tmp_path)
    # name, transport, host, port, user, fingerprint, 2FA, auto-connect, container
    rc = run_add_target(
        config_path,
        wizard=_wizard(["hal", "direct", "10.0.0.9", "2222", "agent", "", "n", "y", "client", "n"]),
    )
    assert rc == 0
    # The target lives in its own include file, listed from the main config.
    target_file = tmp_path / "systems" / "hal.toml"
    assert target_file.exists()
    assert "systems/hal.toml" in config_path.read_text()
    cfg = load_config(config_path)
    assert "hal" in cfg.targets
    assert cfg.targets["hal"].transport.remote_host == "10.0.0.9"


def test_add_target_requires_existing_config(tmp_path):
    with pytest.raises(WizardAbort):
        run_add_target(tmp_path / "missing.toml", wizard=_wizard([]))


def test_add_target_rejects_duplicate_name(tmp_path):
    config_path = _minimal_bootstrap(tmp_path)
    run_add_target(
        config_path,
        wizard=_wizard(["hal", "direct", "10.0.0.9", "2222", "agent", "", "n", "y", "client", "n"]),
    )
    # Second attempt reuses the name; the validator re-asks, so supply it twice.
    before = config_path.read_text()
    with pytest.raises(AssertionError):
        # The validator rejects the duplicate and asks again; our finite input
        # runs out, proving the duplicate was refused rather than accepted.
        run_add_target(
            config_path,
            wizard=_wizard(["hal", "hal", "direct", "h", "2222", "agent", "", "n", "y", "client", "n", "n"]),
        )
    assert config_path.read_text() == before


def test_add_target_rolls_back_target_file_on_invalid_append(tmp_path, monkeypatch):
    config_path = _minimal_bootstrap(tmp_path)
    before = config_path.read_text()
    import compute_mcp.setup as setup_module

    calls = {"n": 0}
    real_load = setup_module.load_config

    def flaky_load(path, token_file=None):
        calls["n"] += 1
        if calls["n"] > 1:
            raise ConfigError("injected validation failure")
        return real_load(path, token_file=token_file)

    monkeypatch.setattr(setup_module, "load_config", flaky_load)
    with pytest.raises(WizardAbort):
        run_add_target(
            config_path,
            wizard=_wizard(["hal", "direct", "10.0.0.9", "2222", "agent", "", "n", "y", "client", "n"]),
        )
    # The orphaned target file is removed; append_include reverts the main file.
    assert not (tmp_path / "systems" / "hal.toml").exists()
    assert config_path.read_text() == before


def test_bootstrap_writes_per_target_files(tmp_path):
    config_path = tmp_path / "config.toml"
    run_bootstrap(config_path, wizard=_wizard(_bootstrap_answers()))
    text = config_path.read_text()
    assert 'include = [' in text
    assert 'systems/rosi.toml' in text
    # The target is not inline in the main file.
    assert "[targets.rosi]" not in text
    assert (tmp_path / "systems" / "rosi.toml").exists()
    cfg = load_config(config_path)
    assert "rosi" in cfg.targets


def test_render_target_file_is_includable(tmp_path):
    text = render_target_file(_full_target())
    assert text.startswith("#")
    assert "[targets.rosi]" in text
    target = tmp_path / "rosi.toml"
    target.write_text(text)
    parsed = tomllib.loads(text)
    assert parsed["targets"]["rosi"]["node"]["cpus"] == 24


def test_target_relative_path_isolated_under_systems():
    assert target_relative_path("config") == "systems/config.toml"
    assert target_relative_path("tokens") == "systems/tokens.toml"


def test_collect_target_rejects_duplicate_existing_name():
    # The duplicate 'hal' is refused, so the next input is consumed as the name.
    w = _wizard(
        ["hal", "hal2", "direct", "h", "2222", "agent", "", "n", "y", "client", "n", "n", "n", "n"]
    )
    answers = collect_target(w, {"hal"})
    assert answers.name == "hal2"
    assert answers.transport == "direct"


# -- SSH alias list ----------------------------------------------------------

def test_split_list_variants():
    from compute_mcp.setup import _split_list

    assert _split_list("hal") == ("hal",)
    assert _split_list("hal, ex_hal") == ("hal", "ex_hal")
    assert _split_list("hal ex_hal") == ("hal", "ex_hal")
    assert _split_list("hal,hal") == ("hal",)  # deduplicated, order kept


def test_validate_aliases():
    from compute_mcp.setup import _validate_aliases

    assert _validate_aliases("hal,ex_hal") is None
    assert _validate_aliases("") is not None
    assert _validate_aliases("bad alias!") is not None


def test_collect_target_accepts_alias_list():
    from compute_mcp.setup import collect_target

    # name, transport, aliases, user, key, fingerprint, 2FA, auto-connect,
    # container, bundle, slurm
    w = _wizard(
        [
            "rosi", "tunnel", "rosi,ex_rosi", "agent", "/home/u/.ssh/k", "",
            "n", "y", "client", "n", "n", "n",
        ]
    )
    answers = collect_target(w, set())
    assert answers.ssh_targets == ("rosi", "ex_rosi")


def test_render_target_block_multi_alias():
    target = TargetAnswers(
        name="rosi",
        ssh_targets=("rosi", "ex_rosi"),
        user="agent",
        client_key="/k",
    )
    block = render_target_block(target)
    parsed = tomllib.loads(block)
    assert parsed["targets"]["rosi"]["ssh_targets"] == ["rosi", "ex_rosi"]


# -- host-key + remote-path refinements --------------------------------------

def test_validate_remote_path_accepts_home_prefix_and_safe_absolute():
    from compute_mcp.setup import (
        _validate_bundle_deploy_path,
        _validate_remote_path,
    )

    assert _validate_remote_path("/scratch/x") is None
    assert _validate_remote_path("/") is not None
    assert _validate_remote_path("$HOME") is None
    assert _validate_remote_path("$HOME/computemcp") is None
    assert _validate_remote_path("~") is None
    assert _validate_remote_path("~/computemcp") is None
    for bad in (
        "$HOME/../computemcp",
        "~/../computemcp",
        "$HOME/computemcp/",
        "~/computemcp/",
        "$HOMEfoo/computemcp",
        "~other/computemcp",
        "relative/path",
        "/scratch/../x",
        "/scratch//x",
        "/scratch/./x",
        "/scratch/x/",
        "/scratch/$HOME/x",
        "/scratch/x\n",
    ):
        assert _validate_remote_path(bad) is not None, bad
    assert _validate_bundle_deploy_path("$HOME") is None
    assert _validate_bundle_deploy_path("$HOME/computemcp/bundle") is None
    assert _validate_bundle_deploy_path("~") is None
    assert _validate_bundle_deploy_path("~/computemcp/bundle") is None
    assert _validate_bundle_deploy_path("/scratch/x/bundle") is None
    assert _validate_bundle_deploy_path("relative/bundle") is not None
    assert _validate_bundle_deploy_path("$HOMEfoo/bundle") is not None
    assert _validate_bundle_deploy_path("~other/bundle") is not None
    assert _validate_bundle_deploy_path("$HOME/\nbundle") is not None
    for bad in (
        "/",
        "$HOME/../bundle",
        "~/../bundle",
        "$HOME/computemcp/../bundle",
        "$HOME/./bundle",
        "$HOME//bundle",
        "~/computemcp//bundle",
        "$HOME/computemcp/bundle//",
    ):
        assert _validate_bundle_deploy_path(bad) is not None, bad
    # Latest main normalizes canonical trailing slashes in the loader.
    assert _validate_bundle_deploy_path("/scratch/x/bundle/") is None
    assert _validate_bundle_deploy_path("$HOME/") is None
    assert _validate_bundle_deploy_path("~/") is None
    assert _validate_bundle_deploy_path("$HOME/computemcp/bundle/") is None
    assert _validate_bundle_deploy_path("~/computemcp/bundle/") is None


def test_validate_endpoint_key_path_rejects_symbolic_home():
    from compute_mcp.setup import _validate_endpoint_key_path

    assert _validate_endpoint_key_path("/home/u/.ssh/computemcp_container") is None
    assert _validate_endpoint_key_path("~/.ssh/computemcp_container") is None
    assert _validate_endpoint_key_path("~") is None
    for bad in ("$HOME", "$HOME/.ssh/computemcp_container"):
        message = _validate_endpoint_key_path(bad)
        assert message is not None, bad
        assert "enter an absolute path or a ~/... reference" in message
    hint = _validate_endpoint_key_path("relative/key")
    assert hint is not None and "~/" in hint


def test_valid_bundle_deploy_path_renders_loadable_config(tmp_path):
    answers = _full_target()
    answers.bundle_deploy_dir = "$HOME/computemcp/bundle"
    cfg, _ = _write_and_load(tmp_path, answers)
    assert cfg.targets["rosi"].bundle.deploy_dir == "$HOME/computemcp/bundle"


def test_render_target_block_allows_home_root_for_direct_docker(tmp_path):
    answers = TargetAnswers(
        name="hal",
        ssh_targets=("hal",),
        user="agent",
        client_key="/k",
        container_runtime="docker",
        container_storage_root="$HOME/computemcp",
        home_base="$HOME/computemcp-homes",
        bundle=True,
        bundle_deploy_dir="$HOME/computemcp/bundle",
    )
    block = render_target_block(answers, config_version=2)
    parsed = tomllib.loads(block)
    assert parsed["targets"]["hal"]["container"]["storage-root"] == "$HOME/computemcp"
    assert parsed["targets"]["hal"]["home_base"] == "$HOME/computemcp-homes"
    cfg, _target_path = _write_and_load(tmp_path, answers)
    target = cfg.targets["hal"]
    assert target.container.storage_root == "$HOME/computemcp"
    assert target.home_base == "$HOME/computemcp-homes"
    assert target.bundle.deploy_dir == "$HOME/computemcp/bundle"


def test_render_target_block_rejects_home_root_for_canonical_slurm():
    answers = _full_target()
    answers.container_storage_root = "$HOME/computemcp"
    with pytest.raises(ConfigError, match="must be an absolute safe path"):
        render_target_block(answers, config_version=2)
    answers = _full_target()
    answers.home_base = "~/computemcp-homes"
    with pytest.raises(ConfigError, match="must be an absolute safe path"):
        render_target_block(answers, config_version=2)


def test_collect_target_blank_fingerprint_disables_verification():
    from compute_mcp.setup import collect_target

    # name, transport, aliases, user, key, blank fingerprint, 2FA, auto-connect,
    # container n, bundle n
    w = _wizard(
        ["rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k", "", "n", "y", "client", "n", "n"]
    )
    answers = collect_target(w, set())
    assert answers.host_key_sha256 is None
    assert answers.host_key_check == "off"
    # host_key_check = "off" disables identity verification but not algorithm
    # negotiation, so the wizard must still pin a workable algorithm.
    assert answers.host_key_algorithms == ("ssh-ed25519",)


@pytest.mark.parametrize("answer, policy", [("", "off"), ("accept-new", "accept-new")])
def test_collect_target_unpinned_host_key_round_trip(tmp_path, answer, policy):
    from compute_mcp.setup import collect_target

    w = _wizard(
        ["rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k", answer, "n", "y", "client", "n", "n"]
    )
    answers = collect_target(w, set())
    block = render_target_block(answers)
    assert 'host_key_algorithms = ["ssh-ed25519"]' in block
    active = [line for line in block.splitlines() if not line.startswith("#")]
    assert any(
        line.strip() == 'host_key_algorithms = ["ssh-ed25519"]' for line in active
    )
    # The rendered target must load through the real loader.
    config_path = tmp_path / "config.toml"
    token_path = tmp_path / "tokens.toml"
    token_path.write_text('[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n')
    config_path.write_text(
        render_gateway_config(
            listen="127.0.0.1",
            port=2222,
            allow_enrollment=True,
            client_id="alpaka",
            client_targets=(),
            client_label=None,
            token_file=str(token_path),
            include=[target_relative_path(answers.name)],
            client_access={},
        )
    )
    write_target_file(tmp_path, answers)
    target = load_config(config_path).targets[answers.name]
    assert target.host_key_check == policy
    assert target.host_key_sha256 is None


def test_collect_target_pin_sets_algorithms():
    from compute_mcp.setup import collect_target

    w = _wizard(
        [
            "rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k",
            "SHA256:" + "a" * 40, "ssh-ed25519,rsa-sha2-512", "n", "y", "client", "n", "n",
        ]
    )
    answers = collect_target(w, set())
    assert answers.host_key_check == "on"
    assert answers.host_key_algorithms == ("ssh-ed25519", "rsa-sha2-512")


def test_collect_target_empty_user_is_omitted():
    from compute_mcp.setup import collect_target

    # "-" asks for no explicit user: the SSH config or local account decides.
    w = _wizard(
        ["rosi", "tunnel", "rosi", "-", "/home/u/.ssh/k", "", "n", "y", "client", "n", "n"]
    )
    answers = collect_target(w, set())
    assert answers.user == ""
    block = render_target_block(answers)
    active = [line for line in block.splitlines() if not line.startswith("#")]
    assert not any(line.startswith("user = ") for line in active)


def test_no_slurm_question_without_bundle():
    from compute_mcp.setup import collect_target

    # container yes, provision no -> no bundle, no Slurm questions; the wizard
    # must not ask for them, so the answer list ends right after the container
    # answers.
    w = _wizard(
        [
            "rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k", "", "n",
            "y",  # auto-connect on gateway start
            "client",
            "y", "apptainer", "/scratch/u/computemcp", "docker://ubuntu:24.04", "",
            "n",  # build/start the container? no
        ]
    )
    answers = collect_target(w, set())
    assert answers.bundle is False
    assert answers.node_cpus is None
    assert answers.container_storage_root == "/scratch/u/computemcp"


def test_wizard_container_target_without_slurm_gets_bundle():
    from compute_mcp.setup import collect_target

    # A plain Docker host: container yes, provision yes, slurm no.  The bundle
    # block must be written (the generic provisioner) and the container block
    # too, with no node/allocation/slurm block.
    w = _wizard(
        [
            "hal", "tunnel", "hal", "agent", "/home/u/.ssh/k", "", "n",
            "y",  # auto-connect on gateway start
            "client",
            "y", "docker", "/scratch/u/computemcp", "ubuntu:24.04", "nvidia",
            "y",   # build and start this container? yes
            "",    # pre-provision environment (none)
            "n",   # behind a Slurm scheduler? no
        ]
    )
    answers = collect_target(w, set())
    assert answers.bundle is True
    assert answers.use_slurm is False
    block = render_target_block(answers)
    assert "[targets.hal.bundle]" in block
    assert "[targets.hal.container]" in block
    assert "[targets.hal.node]" not in block
    assert "[targets.hal.allocation]" not in block
    assert "[targets.hal.slurm" not in block
    parsed = tomllib.loads(block)
    assert parsed["targets"]["hal"]["bundle"]["source"] == "computemcp-container"
    # The generated block must load through the real loader.
    import tempfile
    from pathlib import Path

    from compute_mcp.config import load_config

    with tempfile.TemporaryDirectory() as tmp:
        write_target_file(Path(tmp), answers)
        token_path = Path(tmp) / "tokens.toml"
        token_path.write_text('[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n')
        config_path = Path(tmp) / "config.toml"
        config_path.write_text(
            render_gateway_config(
                listen="127.0.0.1",
                port=2222,
                allow_enrollment=False,
                client_id="alpaka",
                client_targets=(),
                client_label=None,
                token_file=str(token_path),
                include=[target_relative_path("hal")],
            )
        )
        cfg = load_config(config_path)
    assert cfg.targets["hal"].bundle is not None
    assert cfg.targets["hal"].node is None


def test_wizard_default_container_bundle_and_explicit_native_opt_in(tmp_path):
    # Default answers: container yes and build/start bundle yes stay default.
    w = _wizard(
        [
            "hal", "tunnel", "hal", "agent", "/home/u/.ssh/k", "", "n", "y",
            "client",
            "y", "apptainer", "/scratch/u/computemcp", "docker://ubuntu:24.04", "",
            "y", "", "n",
        ]
    )
    answers = collect_target(w, set())
    assert answers.container_runtime == "apptainer"
    assert answers.bundle is True
    assert answers.native_access is False
    block = render_target_block(answers)
    parsed = tomllib.loads(block)
    assert "container" in parsed["targets"]["hal"]
    assert "bundle" in parsed["targets"]["hal"]
    assert "native_access" not in parsed["targets"]["hal"]
    cfg, _ = _write_and_load(tmp_path, answers)
    assert cfg.targets["hal"].native_access is False
    assert cfg.targets["hal"].container.runtime == "apptainer"
    assert cfg.targets["hal"].bundle is not None

    # Declining the container asks no native question but renders the
    # explicit opt-in key so the generated target is never implicitly bare.
    w = _wizard(
        ["plain", "tunnel", "plain", "agent", "/home/u/.ssh/k", "", "n", "n", "client", "n"]
    )
    answers = collect_target(w, set())
    assert answers.container_runtime is None
    assert answers.native_access is True
    bare = render_target_block(answers)
    assert "\nnative_access = true\n" in bare
    assert "container" not in tomllib.loads(bare)["targets"]["plain"]
    cfg, _ = _write_and_load(tmp_path, answers)
    assert cfg.targets["plain"].native_access is True
    assert cfg.targets["plain"].container is None


def test_collect_target_bundle_provision_env_comma_separated():
    from compute_mcp.setup import collect_target

    # name, transport, aliases, user, key, fingerprint, 2FA, auto-connect,
    # container yes, provision yes, provision-env, slurm no
    w = _wizard(
        [
            "rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k", "", "n",
            "y",  # auto-connect on gateway start
            "client",
            "y", "apptainer", "/scratch/u/computemcp", "docker://ubuntu:24.04", "",
            "y",  # build/start the container? yes
            "module load apptainer, source /etc/profile.d/spack.sh",
            "n",  # no Slurm questions
        ]
    )
    answers = collect_target(w, set())
    assert answers.bundle_provision_env == (
        "module load apptainer",
        "source /etc/profile.d/spack.sh",
    )
    parsed = tomllib.loads(render_target_block(answers))
    assert parsed["targets"]["rosi"]["bundle"]["provision-env"] == [
        "module load apptainer",
        "source /etc/profile.d/spack.sh",
    ]


def test_wizard_module_init_example_is_explicit_and_generated_config_loads(tmp_path):
    from compute_mcp.setup import collect_target, render_v2_policy_snippet

    printed: list[str] = []
    values = iter([
        "rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k", "", "n",
        "y",  # auto-connect on gateway start
        "client",
        "y", "apptainer", "/scratch/u/computemcp", "docker://ubuntu:24.04", "",
        "y",  # build/start the container? yes
        "source /etc/profile.d/modules.sh, module load apptainer",
        "n",  # no Slurm questions
    ])

    def _input(prompt=""):
        try:
            return next(values)
        except StopIteration as exc:
            raise AssertionError(
                f"wizard asked more questions than provided: {prompt}"
            ) from exc

    wizard = Wizard(input_fn=_input, print_fn=printed.append, terminal=True)
    answers = collect_target(wizard, set())
    expected = ("source /etc/profile.d/modules.sh", "module load apptainer")
    prompt_text = "\n".join(printed)
    assert "source /etc/profile.d/modules.sh, module load apptainer" in prompt_text
    assert prompt_text.index("source /etc/profile.d/modules.sh") < prompt_text.index(
        "module load apptainer"
    )
    assert answers.bundle_provision_env == expected

    rendered = render_target_block(answers)
    parsed = tomllib.loads(rendered)
    assert parsed["targets"]["rosi"]["bundle"]["provision-env"] == list(expected)

    tokens = tmp_path / "tokens.toml"
    tokens.write_text('[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n')
    write_target_file(tmp_path, answers)
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        render_gateway_config(
            listen="127.0.0.1",
            port=2222,
            allow_enrollment=False,
            client_id="alpaka",
            client_targets=(),
            client_label=None,
            token_file=str(tokens),
            include=[target_relative_path("rosi")],
        )
    )
    config = load_config(config_path)
    assert config.targets["rosi"].bundle is not None
    assert config.targets["rosi"].bundle.provision_env == expected

    # Comments-only v2 wizard snippet must also show explicit init before module.
    hooks: dict[str, list[str]] = {}
    for line in render_v2_policy_snippet("rosi").splitlines():
        stripped = line[2:] if line.startswith("# ") else line
        if stripped.startswith(("login =", "compute =")):
            key, _, value = stripped.partition("=")
            hooks[key.strip()] = tomllib.loads("v = " + value.strip())["v"]
    assert set(hooks) == {"login", "compute"}
    for values_for_stage in hooks.values():
        assert values_for_stage[0] == "source /etc/profile.d/modules.sh"
        assert "module load apptainer" in values_for_stage
        assert values_for_stage.index("source /etc/profile.d/modules.sh") < (
            values_for_stage.index("module load apptainer")
        )


# -- auto-connect / 2FA coupling -------------------------------------------

def _write_and_load(toml_dir, answers):
    """Write one wizard target as a file + a minimal gateway config, then load."""
    import tempfile
    from pathlib import Path

    token_path = toml_dir / "tokens.toml"
    token_path.write_text('[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n')
    config_path = toml_dir / "config.toml"
    config_path.write_text(
        render_gateway_config(
            listen="127.0.0.1",
            port=2222,
            allow_enrollment=False,
            client_id="alpaka",
            client_targets=(),
            client_label=None,
            token_file=str(token_path),
            include=[target_relative_path(answers.name)],
            client_access={},
            resource_pools=(
                [ResourcePoolAnswers(name=answers.resource_pool)]
                if answers.resource_pool
                else None
            ),
        )
    )
    write_target_file(toml_dir, answers)
    return load_config(config_path), toml_dir / "systems" / f"{answers.name}.toml"


def test_wizard_auto_connect_yes_renders_and_loads_true(tmp_path):
    from compute_mcp.setup import collect_target

    # name, transport, aliases, user, key, blank fingerprint, 2FA no,
    # auto-connect yes, container no
    w = _wizard(
        ["rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k", "", "n", "y", "client", "n"]
    )
    answers = collect_target(w, set())
    assert answers.interactive_auth is False
    assert answers.auto_connect is True
    # The key must be rendered explicitly: the loader default is false, so an
    # omitted key would not auto-connect after reload.
    assert "auto_connect = true" in render_target_block(answers)
    cfg, _ = _write_and_load(tmp_path, answers)
    assert cfg.targets["rosi"].auto_connect is True


def test_wizard_auto_connect_no_loads_false(tmp_path):
    from compute_mcp.setup import collect_target

    # name, transport, aliases, user, key, blank fingerprint, 2FA no,
    # auto-connect no, container no
    w = _wizard(
        ["rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k", "", "n", "n", "client", "n"]
    )
    answers = collect_target(w, set())
    assert answers.auto_connect is False
    # Omit the key entirely (loader default false); never write "true".
    block = render_target_block(answers)
    active = [line for line in block.splitlines() if not line.startswith("#")]
    assert "auto_connect = true" not in active
    assert "auto_connect = false" not in active
    cfg, _ = _write_and_load(tmp_path, answers)
    assert cfg.targets["rosi"].auto_connect is False


def test_wizard_2fa_skips_auto_connect_and_loads_false(tmp_path):
    from compute_mcp.setup import collect_target

    # name, transport, aliases, user, key, blank fingerprint, 2FA yes, container
    # no.  The auto-connect question is never asked, so no input is consumed
    # for it: after "y" (2FA) the wizard moves straight to the container.
    w = _wizard(
        ["rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k", "", "y", "client", "n"]
    )
    answers = collect_target(w, set())
    assert answers.interactive_auth is True
    assert answers.auto_connect is False
    # 2FA forces auto-connect off; the block must not claim auto-connect.
    assert "auto_connect = true" not in render_target_block(answers)
    assert "interactive_auth = true" in render_target_block(answers)
    cfg, _ = _write_and_load(tmp_path, answers)
    assert cfg.targets["rosi"].auto_connect is False
    assert cfg.targets["rosi"].interactive_auth is True
    # If the wizard wrongly asked for auto-connect it would have advanced the
    # container answer into that slot, producing a runtime mismatch.  The
    # container must be unconfigured here.
    assert answers.container_runtime is None


def test_wizard_2fa_container_yes_still_valid(tmp_path):
    from compute_mcp.setup import collect_target

    # 2FA yes, then container block: auto-connect is skipped, so the container
    # answers follow immediately after the 2FA "y".
    w = _wizard(
        [
            "rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k", "", "y",
            "client",
            "y", "apptainer", "/scratch/u/computemcp", "docker://ubuntu:24.04", "",
            "n",  # build/start the container? no
        ]
    )
    answers = collect_target(w, set())
    assert answers.interactive_auth is True
    assert answers.auto_connect is False
    assert answers.container_runtime == "apptainer"
    assert "auto_connect = true" not in render_target_block(answers)


def test_wizard_route_control_prompt_default_client_and_operator(tmp_path):
    from compute_mcp.setup import collect_target

    # Default answer keeps existing behavior: omitted active key, loader
    # default "client", and the commented default is discoverable.
    w = _wizard(
        ["rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k", "", "n", "n",
         "client", "n"]
    )
    answers = collect_target(w, set())
    assert answers.route_control == "client"
    block = render_target_block(answers)
    active = [line for line in block.splitlines() if not line.startswith("#")]
    assert not any(line.startswith("route_control = ") for line in active)
    assert '# route_control = "client"' in block
    (tmp_path / "client").mkdir()
    cfg, _ = _write_and_load(tmp_path / "client", answers)
    assert cfg.targets["rosi"].route_control == "client"

    w = _wizard(
        ["rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k", "", "n", "n",
         "operator", "n"]
    )
    answers = collect_target(w, set())
    assert answers.route_control == "operator"
    block = render_target_block(answers)
    assert 'route_control = "operator"' in block
    (tmp_path / "operator").mkdir()
    cfg, _ = _write_and_load(tmp_path / "operator", answers)
    assert cfg.targets["rosi"].route_control == "operator"


def test_answers_file_bootstrap_route_control_operator(tmp_path):
    answers = list(_bootstrap_answers())
    answers[answers.index("client")] = "operator"
    answers_path = tmp_path / "answers.json"
    answers_path.write_text(json.dumps({"answers": answers}))
    config_path = tmp_path / "config.toml"
    assert run_bootstrap(config_path, answers=answers_path) == 0
    cfg = load_config(config_path)
    assert cfg.targets["rosi"].route_control == "operator"
    target_text = (tmp_path / "systems" / "rosi.toml").read_text()
    assert 'route_control = "operator"' in target_text


def test_bootstrap_writes_readable_operator_token(tmp_path):
    from compute_mcp.config import OPERATOR_TOKEN_NAME
    from compute_mcp.control import _resolve_token

    config_path = tmp_path / "config.toml"
    run_bootstrap(config_path, wizard=_wizard(_bootstrap_answers()))
    operator = tmp_path / OPERATOR_TOKEN_NAME
    assert operator.exists()
    assert (operator.stat().st_mode & 0o777) == 0o600
    token = operator.read_text().strip()
    assert token
    # The operator CLI can resolve it straight from the config directory.
    assert _resolve_token(str(config_path), None, "admin", None) == token


def test_bootstrap_failure_removes_operator_token(tmp_path, monkeypatch):
    import compute_mcp.setup as setup_module
    from compute_mcp.config import OPERATOR_TOKEN_NAME

    def bad_load(path, token_file=None):
        raise ConfigError("injected failure")

    monkeypatch.setattr(setup_module, "load_config", bad_load)
    with pytest.raises(WizardAbort):
        run_bootstrap(tmp_path / "config.toml", wizard=_wizard(_bootstrap_answers()))
    assert not (tmp_path / OPERATOR_TOKEN_NAME).exists()
    assert not (tmp_path / "tokens.toml").exists()
    assert not (tmp_path / "config.toml").exists()


def test_setup_v2_memory_renderers_round_trip_integer_mib(tmp_path):
    from compute_mcp.auth import hash_token
    from compute_mcp.setup import QueueEnvironmentAnswers

    profile = QueueProfileAnswers(
        name="gpu",
        partition="gpu",
        account="acct",
        qos="normal",
        max_nodes=1,
        max_gpus_per_node=4,
        max_cpus_per_node=8,
        max_mem_per_node=1024,
        max_time="00:30:00",
        default_time="00:10:00",
        limits_mem_per_node=2048,
        node_cpus=8,
        node_gpus=1,
        node_memory=4096,
        default_environment="dev",
        environments=(
            QueueEnvironmentAnswers(name="dev", mem_per_node=512, gpus_per_node=1),
        ),
        test=TestPolicyAnswers(
            partition="gpu",
            accounts=("acct",),
            qos=("normal",),
            max_nodes=1,
            max_gpus_per_node=1,
            max_cpus_per_node=4,
            max_mem_per_node=1024,
            max_time="00:10:00",
        ),
    )
    answers = TargetAnswers(
        name="rosi",
        ssh_targets=("rosi",),
        user="agent",
        client_key="/k",
        host_key_sha256="SHA256:" + "a" * 40,
        auto_connect=False,
        container_runtime="apptainer",
        container_storage_root="/scratch/u/computemcp",
        container_image="docker://ubuntu:24.04",
        container_gpus=("nvidia",),
        bundle=True,
        use_slurm=True,
        resource_pool="rosi-site",
        default_queue="gpu",
        queue_profiles=(profile,),
        config_version=2,
    )
    tokens = tmp_path / "tokens.toml"
    tokens.write_text('[tokens]\n"alpaka" = "' + hash_token("alpaka") + '"\n')
    pool = ResourcePoolAnswers(
        name="rosi-site",
        max_total_memory=1048576,
        partitions={"gpu": {"max-total-memory": 8192}},
    )
    main_text = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_targets=(),
        client_label=None,
        token_file=str(tokens),
        include=[target_relative_path("rosi")],
        config_version=2,
        client_access={
            "rosi": {
                "max-jobs": 1,
                "queues": {"gpu": {"environments": ["dev"], "max-jobs": 1}},
            }
        },
        client_resource_limits={
            "rosi-site": {"max-total-memory": "256000M", "max-active-jobs": 2}
        },
        resource_pools=[pool],
    )
    config_path = tmp_path / "config.toml"
    config_path.write_text(main_text)
    write_target_file(tmp_path, answers, config_version=2)
    target_text = (tmp_path / "systems" / "rosi.toml").read_text()
    assert 'mem-per-node = "2048M"' in target_text
    assert 'memory = "4096M"' in target_text
    assert 'max-mem-per-node = "1024M"' in target_text
    assert '"1048576M"' in main_text
    assert '"max-total-memory" = 256000' in main_text
    cfg = load_config(config_path)
    assert cfg.resource_pools["rosi-site"].max_total_memory_mib == 1048576
    assert (
        cfg.resource_pools["rosi-site"].partitions["gpu"].max_total_memory_mib
        == 8192
    )
    queue = cfg.policy_snapshot.targets["rosi"].queues["gpu"]
    assert queue.node.memory_mib == 4096
    assert queue.max_mem_mib_per_node == 2048
    assert queue.test.max_mem_mib_per_node == 1024
    assert queue.environments["dev"].mem_per_node_mib == 512
    client_limits = cfg.clients["alpaka"].slurm_policy.resource_limits[
        "rosi-site"
    ]
    assert client_limits["max-total-memory"] == 256000
    assert client_limits["max-active-jobs"] == 2


@pytest.mark.parametrize("zero", [0, "0"])
def test_setup_v2_client_resource_limits_zero_memory_rendered_quoted(zero):
    main_text = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_targets=(),
        client_label=None,
        token_file=None,
        config_version=2,
        client_resource_limits={
            "rosi-site": {"max-total-memory": zero, "max-active-jobs": 2}
        },
    )
    assert (
        'resource_limits = { "rosi-site" = { "max-active-jobs" = 2, '
        '"max-total-memory" = "0" } }'
    ) in main_text
    parsed = tomllib.loads(main_text)
    limits = parsed["clients"]["alpaka"]["resource_limits"]["rosi-site"]
    assert limits["max-total-memory"] == "0"
    assert limits["max-active-jobs"] == 2


def test_setup_target_node_memory_integer_round_trips(tmp_path):
    answers = _full_target()
    answers.node_memory = 1024
    cfg, target_path = _write_and_load(tmp_path, answers)
    assert 'memory = "1024M"' in target_path.read_text()
    assert cfg.targets["rosi"].node.memory == "1024M"


def _setup_v2_paths_answers(**overrides):
    base = dict(
        name="rosi",
        ssh_targets=("rosi",),
        user="agent",
        client_key="/k",
        container_runtime="apptainer",
        container_storage_root="/scratch/u/computemcp",
    )
    base.update(overrides)
    return TargetAnswers(**base)


@pytest.mark.parametrize(
    "value",
    [
        "/scratch//x",
        "/scratch/./x",
        "/scratch/../x",
        "/scratch/x/",
        "/" + "a" * 1024,
        "/scratch/\x01x",
    ],
)
def test_setup_v2_validate_path_rejects_noncanonical(value):
    from compute_mcp.setup import _v2_validate_path

    with pytest.raises(ConfigError):
        _v2_validate_path(value, "path")


@pytest.mark.parametrize(
    "field,value",
    [
        ("container_storage_root", "/scratch//x"),
        ("container_storage_root", "/scratch/./x"),
        ("container_storage_root", "/scratch/x/"),
        ("container_storage_root", "/scratch/../x"),
        ("container_storage_root", "/scratch/\x01x"),
        ("home_base", "/scratch//homes"),
        ("home_base", "/scratch/./homes"),
        ("home_base", "/scratch/homes/"),
        ("home_base", "/scratch/../homes"),
        ("home_base", "/scratch/\x01homes"),
    ],
)
def test_render_target_block_rejects_invalid_deployment_paths(field, value):
    answers = _setup_v2_paths_answers(**{field: value})
    with pytest.raises(ConfigError):
        render_target_block(answers, config_version=2)


# ---------------------------------------------------------------------------
# Config v2 renderers, comments-only defaults, wizard add-target
# ---------------------------------------------------------------------------

def _v2_target_answers(*, with_gpu_hidden: bool = False):
    from compute_mcp.setup import QueueEnvironmentAnswers

    queues = [
        QueueProfileAnswers(
            name="gpu-v100",
            partition="gpu-v100-int",
            account="project123",
            qos="normal",
            max_nodes=2,
            max_gpus_per_node=4,
            max_cpus_per_node=48,
            max_mem_per_node="300000M",
            max_time="12:00:00",
            default_time="01:00:00",
            default_environment="development",
            environments=(
                QueueEnvironmentAnswers(
                    name="development",
                    architecture="x86_64",
                    root_mode="fakeroot",
                    gpus_per_node=1,
                    walltime="02:00:00",
                ),
                QueueEnvironmentAnswers(
                    name="benchmark",
                    image="docker://example.invalid/benchmark:1",
                    gpus=("nvidia",),
                    architecture="x86_64",
                    build_location="compute",
                    gpus_per_node=4,
                    walltime="06:00:00",
                ),
            ),
            provision_env_login=("module load apptainer",),
            provision_env_compute=(
                "module load apptainer",
                "module load openmpi/4.1",
            ),
        ),
        QueueProfileAnswers(name="cpu-new", partition="cpu-new", stub=True),
        QueueProfileAnswers(
            name="next",
            partition="gpu-next",
            stub=True,
            test=TestPolicyAnswers(
                partition="gpu-next",
                pairs=(("project123", "normal"),),
                max_nodes=1,
                max_gpus_per_node=1,
                max_cpus_per_node=16,
                max_mem_per_node="64000M",
                max_time="00:10:00",
            ),
        ),
    ]
    if with_gpu_hidden:
        queues.insert(
            1,
            QueueProfileAnswers(
                name="gpu-h100",
                partition="gpu-h100",
                account="project123",
                qos="normal",
                max_nodes=1,
                max_gpus_per_node=4,
                max_cpus_per_node=48,
                max_mem_per_node="300000M",
                max_time="04:00:00",
                default_time="00:30:00",
                default_environment="development",
                environments=(
                    QueueEnvironmentAnswers(
                        name="development",
                        architecture="x86_64",
                        gpus_per_node=1,
                        walltime="01:00:00",
                    ),
                ),
            ),
        )
    return TargetAnswers(
        name="rosi",
        ssh_targets=("rosi",),
        user="site-login",
        client_key="/home/operator/.ssh/computemcp",
        host_key_sha256="SHA256:" + "a" * 40,
        auto_connect=False,
        container_runtime="apptainer",
        container_storage_root="/scratch/operator/computemcp",
        container_image="docker://ubuntu:24.04",
        container_gpus=("nvidia",),
        bundle=True,
        bundle_provision_env=("module load apptainer",),
        use_slurm=True,
        node_cpus=48,
        node_gpus=4,
        node_memory="300000M",
        allocation_single="gpu-proportional",
        allocation_multi="full",
        allocation_max_nodes=2,
        sbatch_time="01:00:00",
        srun_cpu_bind="none",
        resource_pool="rosi-site",
        default_queue="gpu-v100",
        queue_profiles=tuple(queues),
        inspect_operations=("partitions", "jobs", "accounting", "diagnose"),
        inspect_timeout_seconds=10,
        inspect_max_output_bytes=262144,
        inspect_cache_seconds=30,
        discovery_fields=(
            "partition-limits",
            "node-shapes",
            "gpu-types",
            "own-associations",
        ),
        config_version=2,
        environment_recipes=(
            QueueEnvironmentAnswers(
                name="development",
                image="docker://ubuntu:24.04",
                gpus=("nvidia",),
                container_user="developer",
                build_location="login",
            ),
        ),
    )


def _v2_grants():
    return {
        "rosi": {
            "max-jobs": 2,
            "queues": {
                "gpu-v100": {
                    "environments": ["development", "benchmark"],
                    "max-jobs": 2,
                },
                "gpu-h100": {"environments": ["development"], "max-jobs": 1},
                "cpu-new": {},
                "next": {"test": True, "associations": True},
            },
            "environment-limits": {"development": 1},
        }
    }


def test_v2_wizard_renderers_roundtrip_exact_grants_and_no_secrets(tmp_path):
    from compute_mcp.config import load_config
    from compute_mcp.setup import (
        QueueEnvironmentAnswers,
        render_effective_rights,
        render_v2_access_block,
        render_v2_environment_recipe_block,
        render_v2_queue_environment_block,
    )

    answers = _v2_target_answers(with_gpu_hidden=True)
    target_text = render_target_file(answers)
    assert "config-version" not in target_text
    assert "[targets.rosi.queues.gpu-v100]" in target_text
    assert "[targets.rosi.queues.gpu-v100.environments.development]" in target_text
    assert "[targets.rosi.queues.gpu-v100.environments.benchmark]" in target_text
    assert "[targets.rosi.environments.development]" in target_text
    assert "[targets.rosi.slurm.inspect]" in target_text
    assert "fields = [" in target_text
    assert "[targets.rosi.queues.next.test]" in target_text
    assert "[targets.rosi.queues.cpu-new]" in target_text
    assert "slurm.queues" not in target_text
    assert "slurm.discovery" not in target_text
    assert "slurm.tests" not in target_text
    assert "shared-create" not in target_text
    assert "module load openmpi/4.1" in target_text
    write_target_file(tmp_path, answers, config_version=2)
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '[tokens]\n"alpaka" = "' + hash_token("alpaka-v2-token") + '"\n'
    )
    main_text = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_targets=(),
        client_label="Alpaka development",
        token_file=str(tokens),
        include=[target_relative_path("rosi")],
        config_version=2,
        client_access=_v2_grants(),
        client_resource_limits={"rosi-site": {"max-active-jobs": 2}},
        resource_pools=[ResourcePoolAnswers(name="rosi-site")],
    )
    assert "config-version = 2" in main_text
    assert "alpaka-v2-token" not in main_text
    assert "token =" not in main_text
    assert "[clients.alpaka.access.rosi]" in main_text
    assert 'environments = ["development", "benchmark"]' in main_text
    assert 'environment-limits = { "development" = 1 }' in main_text
    assert "targets =" not in main_text
    config_path = tmp_path / "config.toml"
    config_path.write_text(main_text)
    cfg = load_config(config_path, token_file=str(tokens))
    assert cfg.config_version == 2
    policy = cfg.policy_snapshot.targets["rosi"]
    assert set(policy.queues) == {"gpu-v100", "gpu-h100", "cpu-new", "next"}
    assert set(policy.queues["gpu-v100"].environments) == {
        "development",
        "benchmark",
    }
    assert policy.queues["gpu-v100"].default_environment == "development"
    assert policy.queues["gpu-v100"].provision_env.login == (
        "module load apptainer",
    )
    assert policy.queues["gpu-v100"].provision_env.compute == (
        "module load apptainer",
        "module load openmpi/4.1",
    )
    assert policy.queues["next"].test is not None
    assert policy.inspect is not None
    assert policy.inspect.fields == frozenset(
        {"partition-limits", "node-shapes", "gpu-types", "own-associations"}
    )
    alpaka = cfg.clients["alpaka"]
    assert alpaka.targets == ("rosi",)
    assert alpaka.label == "Alpaka development"
    from compute_mcp.auth import Authenticator

    client = Authenticator(cfg.clients).authenticate_bearer("Bearer alpaka-v2-token")
    assert client.allowed_queues("rosi") == frozenset(
        {"gpu-v100", "gpu-h100", "cpu-new", "next"}
    )
    assert client.environments("rosi", "gpu-v100") == frozenset(
        {"development", "benchmark"}
    )
    assert client.environment_limit("rosi", "development") == 1
    assert client.resource_limit("rosi-site", "max-active-jobs") == 2
    assert client.queue_test("rosi", "next") is True
    assert client.queue_associations("rosi", "next") is True
    rights = render_effective_rights(cfg.policy_snapshot, "alpaka")
    assert "target rosi: max-jobs=2" in rights
    assert "environment-limits: development=1" in rights
    assert "queue next:" in rights
    assert "reasons=stub_not_runnable" in rights
    # Standalone environment/access renderers roundtrip too.
    recipe = render_v2_environment_recipe_block(
        "rosi",
        QueueEnvironmentAnswers(
            name="benchmark",
            image="docker://example.invalid/benchmark:1",
            gpus=("nvidia",),
            architecture="x86_64",
        ),
    )
    assert "[targets.rosi.environments.benchmark]" in recipe
    env_block = render_v2_queue_environment_block(
        "rosi",
        "gpu-v100",
        QueueEnvironmentAnswers(name="development", gpus_per_node=2),
    )
    assert "[targets.rosi.queues.gpu-v100.environments.development]" in env_block
    empty_access = render_v2_access_block("empty", {})
    assert empty_access == "[clients.empty.access]\n"
    assert "[clients.empty.access.rosi]" in render_v2_access_block(
        "empty", _v2_grants()
    )
    assert "alpaka-v2-token" not in render_v2_access_block("empty", _v2_grants())


def test_v2_wizard_renders_commented_placement_block_and_roundtrips(tmp_path):
    from compute_mcp.setup import render_v2_queue_block

    answers = _v2_target_answers(with_gpu_hidden=True)
    target_text = render_target_file(answers)
    header = "# [targets.rosi.queues.gpu-v100.placement]"
    assert header in target_text
    assert "# means allow mode:" in target_text
    assert "# option. The allowlist mode keeps restrictive legacy behaviour" in target_text
    assert "# turns all three placement overrides off." in target_text
    assert "# block selects allow mode with empty lists and opts out of all three" in target_text
    assert "an empty list opts out of that single" in target_text
    assert '# mode = "allow"' in target_text
    assert "# allowed-constraints = []" in target_text
    assert "# nodelist-nodes = []" in target_text
    assert "# excludable-nodes = []" in target_text
    # Stub queues still render only their table (and optional test policy).
    stub_text = render_v2_queue_block(
        "rosi", QueueProfileAnswers(name="stub", partition="stub", stub=True)
    )
    assert stub_text == "[targets.rosi.queues.stub]\n"
    assert "placement" not in stub_text

    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '[tokens]\n"alpaka" = "' + hash_token("alpaka-token") + '"\n'
    )
    main_text = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_targets=(),
        client_label=None,
        token_file=str(tokens),
        include=[target_relative_path("rosi")],
        config_version=2,
        client_access={},
        resource_pools=[ResourcePoolAnswers(name="rosi-site")],
    )
    config_path = tmp_path / "config.toml"
    config_path.write_text(main_text)
    write_target_file(tmp_path, answers, config_version=2)
    target_path = tmp_path / "systems" / "rosi.toml"

    # Comments only: the absent table means allow mode and stays unrestricted.
    queue = load_config(
        config_path, token_file=str(tokens)
    ).policy_snapshot.targets["rosi"].queues["gpu-v100"]
    assert queue.placement.mode == "allow"
    assert queue.placement.allowed_constraints is None
    assert queue.placement.nodelist_nodes is None
    assert queue.placement.excludable_nodes is None

    # Uncomment the table and mode=allow with one empty list: only that option
    # is denied while omitted siblings stay unrestricted.
    variant = target_text.replace(header, header[2:], 1).replace(
        '# mode = "allow"', 'mode = "allow"', 1
    ).replace("# allowed-constraints = []", "allowed-constraints = []", 1)
    target_path.write_text(variant)
    queue = load_config(
        config_path, token_file=str(tokens)
    ).policy_snapshot.targets["rosi"].queues["gpu-v100"]
    assert queue.placement.mode == "allow"
    assert queue.placement.allowed_constraints == ()
    assert queue.placement.nodelist_nodes is None
    assert queue.placement.excludable_nodes is None

    # Uncomment mode=allowlist with one non-empty list: listed atom allowed.
    variant = target_text.replace(header, header[2:], 1).replace(
        '# mode = "allow"', 'mode = "allowlist"', 1
    ).replace(
        "# allowed-constraints = []",
        'allowed-constraints = ["gpu"]',
        1,
    )
    target_path.write_text(variant)
    queue = load_config(
        config_path, token_file=str(tokens)
    ).policy_snapshot.targets["rosi"].queues["gpu-v100"]
    assert queue.placement.mode == "allowlist"
    assert queue.placement.allowed_constraints == ("gpu",)
    assert queue.placement.nodelist_nodes is None
    assert queue.placement.excludable_nodes is None

    # Uncommenting the full block with [] opts out of every override.
    variant = target_text.replace(header, header[2:], 1).replace(
        '# mode = "allow"', 'mode = "allow"', 1
    )
    for key in ("allowed-constraints", "nodelist-nodes", "excludable-nodes"):
        variant = variant.replace(f"# {key} = []", f"{key} = []", 1)
    target_path.write_text(variant)
    queue = load_config(
        config_path, token_file=str(tokens)
    ).policy_snapshot.targets["rosi"].queues["gpu-v100"]
    assert queue.placement.mode == "allow"
    assert queue.placement.allowed_constraints == ()
    assert queue.placement.nodelist_nodes == ()
    assert queue.placement.excludable_nodes == ()


def test_v2_wizard_placement_block_uncomment_matrix(tmp_path):
    answers = _v2_target_answers(with_gpu_hidden=True)
    target_text = render_target_file(answers)
    header = "# [targets.rosi.queues.gpu-v100.placement]"
    assert header in target_text

    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '[tokens]\n"alpaka" = "' + hash_token("alpaka-token") + '"\n'
    )
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        render_gateway_config(
            listen="127.0.0.1",
            port=2222,
            allow_enrollment=False,
            client_id="alpaka",
            client_targets=(),
            client_label=None,
            token_file=str(tokens),
            include=[target_relative_path("rosi")],
            config_version=2,
            client_access={},
            resource_pools=[ResourcePoolAnswers(name="rosi-site")],
        )
    )
    write_target_file(tmp_path, answers, config_version=2)
    target_path = tmp_path / "systems" / "rosi.toml"

    def load_placement(text):
        target_path.write_text(text)
        queue = load_config(
            config_path, token_file=str(tokens)
        ).policy_snapshot.targets["rosi"].queues["gpu-v100"]
        return queue.placement

    base_active = target_text.replace(header, header[2:], 1).replace(
        '# mode = "allow"', 'mode = "allow"', 1
    )
    placement = load_placement(
        base_active.replace(
            "# nodelist-nodes = []", "nodelist-nodes = []", 1
        )
    )
    assert placement.mode == "allow"
    assert placement.allowed_constraints is None
    assert placement.nodelist_nodes == ()
    assert placement.excludable_nodes is None

    placement = load_placement(
        base_active.replace(
            "# excludable-nodes = []", "excludable-nodes = []", 1
        )
    )
    assert placement.mode == "allow"
    assert placement.allowed_constraints is None
    assert placement.nodelist_nodes is None
    assert placement.excludable_nodes == ()

    deny_variant = target_text.replace(header, header[2:], 1).replace(
        '# mode = "allow"', 'mode = "deny"', 1
    )
    placement = load_placement(deny_variant)
    assert placement.mode == "deny"
    assert placement.allowed_constraints is None
    assert placement.nodelist_nodes is None
    assert placement.excludable_nodes is None

    deny_full = deny_variant
    for key in ("allowed-constraints", "nodelist-nodes", "excludable-nodes"):
        deny_full = deny_full.replace(f"# {key} = []", f"{key} = []", 1)
    placement = load_placement(deny_full)
    assert placement.mode == "deny"
    assert placement.allowed_constraints == ()
    assert placement.nodelist_nodes == ()
    assert placement.excludable_nodes == ()


def test_v2_wizard_renderers_fail_closed_on_invalid_and_mixed_values(tmp_path):
    from compute_mcp.setup import (
        QueueEnvironmentAnswers,
        render_v2_access_block,
        render_v2_environment_recipe_block,
        render_v2_policy_snippet,
        render_v2_queue_block,
        render_v2_queue_environment_block,
    )

    # Environment validation (local and recipe).
    with pytest.raises(ConfigError):
        render_v2_environment_recipe_block(
            "rosi",
            QueueEnvironmentAnswers(
                name="dev", host_key_sha256="SHA256:" + "a" * 43
            ),
        )
    with pytest.raises(ConfigError):
        render_v2_environment_recipe_block(
            "rosi", QueueEnvironmentAnswers(name="dev", nodes=1)
        )
    with pytest.raises(ConfigError):
        render_v2_environment_recipe_block(
            "rosi", QueueEnvironmentAnswers(name="dev", mem_per_node="1M")
        )
    with pytest.raises(ConfigError):
        render_v2_environment_recipe_block(
            "rosi", QueueEnvironmentAnswers(name="dev", walltime="00:10:00")
        )
    for bad_env in (
        QueueEnvironmentAnswers(name="dev", gpus=("bad",)),
        QueueEnvironmentAnswers(name="dev", gpus=("nvidia", "nvidia")),
        QueueEnvironmentAnswers(name="dev", sandbox="yes"),  # type: ignore[arg-type]
        QueueEnvironmentAnswers(name="dev", image="bad image"),
        QueueEnvironmentAnswers(name="dev", architecture="../x"),
        QueueEnvironmentAnswers(name="dev", container_user="root"),
        QueueEnvironmentAnswers(
            name="dev",
            root_mode="clean",
            clean_image="/ok.sif",
            image_digest="sha256:" + "0" * 64,
            image="docker://ubuntu:24.04",
        ),
        QueueEnvironmentAnswers(
            name="dev",
            root_mode="clean",
            clean_image="/ok.sif",
            image_digest="sha256:" + "0" * 64,
            build_location="login",
        ),
        QueueEnvironmentAnswers(
            name="dev", root_mode="clean", clean_image="/ok.sif"
        ),
        QueueEnvironmentAnswers(
            name="dev",
            root_mode="clean",
            image_digest="sha256:" + "0" * 64,
        ),
        QueueEnvironmentAnswers(
            name="dev",
            root_mode="clean",
            host_key_sha256="SHA256:" + "a" * 43,
        ),
        QueueEnvironmentAnswers(name="dev", root_mode="fakeroot", clean_image="/ok.sif"),
        QueueEnvironmentAnswers(name="dev", clean_image="/a/../b"),
        QueueEnvironmentAnswers(name="dev", image_digest="sha256:bad"),
        QueueEnvironmentAnswers(name="dev", nodes=0),
        QueueEnvironmentAnswers(name="dev", mem_per_node="1.5M"),
        QueueEnvironmentAnswers(name="dev", walltime="bad"),
        QueueEnvironmentAnswers(name="bad name"),
    ):
        with pytest.raises(ConfigError):
            render_v2_queue_environment_block("rosi", "gpu-v100", bad_env)

    # Derived clean mode omits both clean artifact keys and inherits the
    # fakeroot image/build-location provenance.
    derived = render_v2_queue_environment_block(
        "rosi",
        "gpu-v100",
        QueueEnvironmentAnswers(
            name="bench",
            root_mode="clean",
            container_user="runner",
            nodes=1,
            gpus_per_node=1,
        ),
    )
    derived_active = "\n".join(
        line
        for line in derived.splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    )
    assert 'root_mode = "clean"' in derived_active
    assert "clean-image" not in derived_active
    assert "image-digest" not in derived_active
    assert "host_key_sha256" not in derived_active
    # Explicit operator clean image and digest still render (and may name a
    # different image than fakeroot).
    operator = render_v2_queue_environment_block(
        "rosi",
        "gpu-v100",
        QueueEnvironmentAnswers(
            name="bench",
            root_mode="clean",
            clean_image="/ok.sif",
            image_digest="sha256:" + "0" * 64,
        ),
    )
    operator_active = "\n".join(
        line
        for line in operator.splitlines()
        if line.strip() and not line.lstrip().startswith("#")
    )
    assert 'clean-image = "/ok.sif"' in operator_active
    assert 'image-digest = "sha256:' in operator_active

    # Queue validation: stubs, default environment, tests, node/allocation.
    stub = QueueProfileAnswers(name="stub", partition="stub", stub=True)
    assert render_v2_queue_block("rosi", stub) == "[targets.rosi.queues.stub]\n"
    stub_diff = QueueProfileAnswers(
        name="stub2", partition="gpu-next", stub=True
    )
    assert 'partition = "gpu-next"' in render_v2_queue_block("rosi", stub_diff)
    with pytest.raises(ConfigError):
        render_v2_queue_block(
            "rosi",
            QueueProfileAnswers(
                name="stub",
                partition="stub",
                stub=True,
                environments=(QueueEnvironmentAnswers(name="dev"),),
            ),
        )
    with pytest.raises(ConfigError):
        render_v2_queue_block(
            "rosi",
            QueueProfileAnswers(
                name="stub", partition="stub", stub=True, account="proj"
            ),
        )
    with pytest.raises(ConfigError):
        render_v2_queue_block(
            "rosi",
            QueueProfileAnswers(
                name="q",
                partition="p",
                account="proj",
                qos="normal",
                environments=(
                    QueueEnvironmentAnswers(name="a"),
                    QueueEnvironmentAnswers(name="b"),
                ),
            ),
        )
    with pytest.raises(ConfigError):
        render_v2_queue_block(
            "rosi",
            QueueProfileAnswers(
                name="q",
                partition="p",
                account="proj",
                qos="normal",
                default_environment="missing",
                environments=(QueueEnvironmentAnswers(name="a"),),
            ),
        )
    with pytest.raises(ConfigError):
        render_v2_queue_block(
            "rosi",
            QueueProfileAnswers(
                name="q", partition="p", account="proj", qos="normal"
            ),
        )
    with pytest.raises(ConfigError):
        render_v2_queue_block(
            "rosi",
            QueueProfileAnswers(
                name="q",
                partition="p",
                account="proj",
                qos="normal",
                environments=(
                    QueueEnvironmentAnswers(name="a"),
                    QueueEnvironmentAnswers(name="a"),
                ),
            ),
        )
    with pytest.raises(ConfigError):
        render_v2_queue_block(
            "rosi",
            QueueProfileAnswers(
                name="q",
                partition="p",
                account="proj",
                qos="normal",
                environments=(QueueEnvironmentAnswers(name="a"),),
                test=TestPolicyAnswers(
                    partition="other",
                    pairs=(("proj", "normal"),),
                ),
            ),
        )
    with pytest.raises(ConfigError):
        render_v2_queue_block(
            "rosi",
            QueueProfileAnswers(
                name="q",
                partition="p",
                account="proj",
                qos="normal",
                environments=(QueueEnvironmentAnswers(name="a"),),
                test=TestPolicyAnswers(
                    partition="p",
                    pairs=(("proj", "normal"),),
                    accounts=("proj",),
                    qos=("normal",),
                ),
            ),
        )
    with pytest.raises(ConfigError):
        render_v2_queue_block(
            "rosi",
            QueueProfileAnswers(
                name="q",
                partition="p",
                account="proj",
                qos="normal",
                environments=(QueueEnvironmentAnswers(name="a"),),
                node_cpus=24,
            ),
        )
    with pytest.raises(ConfigError):
        render_v2_queue_block(
            "rosi",
            QueueProfileAnswers(
                name="q",
                partition="p",
                account="proj",
                qos="normal",
                environments=(QueueEnvironmentAnswers(name="a"),),
                provision_env_login=("",),
            ),
        )
    with pytest.raises(ConfigError):
        render_v2_queue_block(
            "rosi",
            QueueProfileAnswers(
                name="q",
                partition="p",
                account="proj",
                qos="normal",
                environments=(QueueEnvironmentAnswers(name="a"),),
                allocation_single="not-a-mode",
            ),
        )

    # Access validation and wildcard rejection.
    with pytest.raises(ConfigError):
        render_v2_access_block("ci", {"*": {}})
    with pytest.raises(ConfigError):
        render_v2_access_block(
            "ci", {"rosi": {"queues": {"gpu-v100": {"environments": ["*"]}}}}
        )
    with pytest.raises(ConfigError):
        render_v2_access_block("ci", {"rosi": {"max-jobs": True}})
    with pytest.raises(ConfigError):
        render_v2_access_block("ci", {"rosi": {"unknown": 1}})
    with pytest.raises(ConfigError):
        render_v2_access_block("ci", {"bad name": {}})

    # Mixed legacy/v2 gateway and target renderings are rejected.
    tokens = tmp_path / "tokens.toml"
    tokens.write_text("[tokens]\n")
    base_args = dict(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_label=None,
        token_file=str(tokens),
    )
    with pytest.raises(ConfigError):
        render_gateway_config(
            **base_args,
            client_targets=("rosi",),
            config_version=2,
            client_access={},
        )
    with pytest.raises(ConfigError):
        render_gateway_config(
            **base_args,
            client_targets=(),
            config_version=2,
            client_grants={"allowed_queues": {}},
        )
    with pytest.raises(ConfigError):
        render_gateway_config(
            **base_args,
            client_targets=("rosi",),
            config_version=1,
            client_access={},
        )
    with pytest.raises(ConfigError):
        render_gateway_config(
            **base_args,
            client_targets=("rosi",),
            config_version=1,
            client_resource_limits={},
        )
    with pytest.raises(ConfigError):
        render_gateway_config(
            **base_args,
            client_targets=(),
            config_version=3,
            client_access={},
        )
    answers = _v2_target_answers()
    with pytest.raises(ConfigError):
        render_target_block(
            TargetAnswers(**{**answers.__dict__, "resource_pool": None})
        )
    with pytest.raises(ConfigError):
        render_target_block(
            TargetAnswers(**{**answers.__dict__, "default_queue": None})
        )
    with pytest.raises(ConfigError):
        render_target_block(
            TargetAnswers(**{**answers.__dict__, "inspect_operations": ()})
        )
    with pytest.raises(ConfigError):
        render_target_block(
            TargetAnswers(**{**answers.__dict__, "config_version": 3})
        )
    # Comments-only snippet is comments only and carries no secrets/pins.
    snippet = render_v2_policy_snippet("rosi")
    assert all(line.startswith("#") for line in snippet.splitlines())
    assert "# [targets.rosi.bundle]" in snippet
    assert '# source = "computemcp-container"' in snippet
    assert "config-version" not in snippet
    assert "host_key_sha256" not in snippet
    assert "token" not in snippet


def _comments_only_target():
    return TargetAnswers(
        name="rosi",
        ssh_targets=("rosi",),
        user="agent",
        client_key="/home/u/.ssh/computemcp_container",
        host_key_sha256="SHA256:" + "a" * 40,
        bundle=True,
        use_slurm=True,
        container_runtime="apptainer",
        container_storage_root="/scratch/u/computemcp",
        container_image="docker://ubuntu:24.04",
        container_gpus=("nvidia", "amd"),
        node_cpus=24,
        node_gpus=4,
        node_memory="378000M",
        allocation_single="gpu-proportional",
        allocation_multi="exclusive",
        allocation_max_nodes=4,
        sbatch_partition="gpu",
        sbatch_time="02:00:00",
        sbatch_account="proj",
        srun_cpu_bind="none",
    )


def test_v2_comments_only_defaults_load_and_uncomment_as_valid_config(tmp_path):
    answers = _comments_only_target()
    block = render_target_file(answers, config_version=2)
    assert not any(
        line.startswith("config-version") for line in block.splitlines()
    )
    assert "# [targets.rosi.node]" in block
    assert "# [targets.rosi.queues.short]" in block
    assert "# [targets.rosi.queues.short.environments.development]" in block
    assert "# [targets.rosi.queues.short.test]" in block
    assert "# [targets.rosi.environments.development]" in block
    assert "# fields = [" in block
    assert "[targets.rosi.bundle]" in block
    assert "# [targets.rosi.bundle]" not in block
    parsed_block = tomllib.loads(block)
    assert "slurm" not in parsed_block["targets"]["rosi"]
    assert "node" not in parsed_block["targets"]["rosi"]
    assert "queues" not in parsed_block["targets"]["rosi"]
    systems = tmp_path / "systems"
    systems.mkdir()
    (systems / "rosi.toml").write_text(block)
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n'
    )
    main_text = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_targets=(),
        client_label=None,
        token_file=str(tokens),
        include=[target_relative_path("rosi")],
        config_version=2,
    )
    assert "config-version = 2" in main_text
    assert "[clients.alpaka.access]" in main_text
    assert "# [clients.alpaka.access.rosi]" in main_text
    assert "# allowed_queues" not in main_text
    config_path = tmp_path / "config.toml"
    config_path.write_text(main_text)
    cfg = load_config(config_path, token_file=str(tokens))
    assert cfg.config_version == 2
    assert cfg.targets["rosi"].slurm_policy is None
    assert cfg.clients["alpaka"].slurm_policy.access == {}
    snapshot = cfg.policy_snapshot
    assert snapshot.clients["alpaka"].access == {}

    # Uncomment the target policy snippet and the resource pool snippet; the
    # result must load as a canonical v2 target with no automatic client grant.
    target_lines = block.splitlines()
    start = next(
        i for i, line in enumerate(target_lines) if line.startswith("# [targets.rosi.node]")
    )
    snippet = []
    for line in target_lines[start:]:
        if line.startswith("# "):
            snippet.append(line[2:])
        elif line == "#":
            snippet.append("")
    target_text = "\n".join(target_lines[:start] + snippet) + "\n"
    main_lines = main_text.splitlines()
    pool_start = next(
        i
        for i, line in enumerate(main_lines)
        if line.startswith("# [resource_pools.rosi-site]")
    )
    pool_lines = []
    for line in main_lines[pool_start:]:
        if line.startswith("# "):
            pool_lines.append(line[2:])
        elif line == "#":
            pool_lines.append("")
    uncommented_main = "\n".join(main_lines[:pool_start] + pool_lines) + "\n"
    (systems / "rosi.toml").write_text(target_text)
    config_path.write_text(uncommented_main)
    loaded = load_config(config_path, token_file=str(tokens))
    target_policy = loaded.targets["rosi"].slurm_policy
    assert target_policy is not None
    assert set(target_policy.queues) == {"short"}
    assert set(target_policy.queues["short"].environments) == {"development"}
    assert target_policy.queues["short"].test is not None
    assert target_policy.inspect is not None
    assert target_policy.inspect.fields == frozenset(
        {"partition-limits", "node-shapes", "gpu-types", "own-associations"}
    )
    # Client access stayed comments-only: no grants after uncommenting target.
    client = loaded.clients["alpaka"]
    assert client.slurm_policy.access == {}
    assert client.targets == ()
    assert "alpaka" in loaded.clients
    assert "sha256:" in tokens.read_text()
    assert "token =" not in uncommented_main
    assert "token =" not in target_text


def test_v2_add_target_detects_config_version_and_preserves_grants(tmp_path):
    answers = _v2_target_answers(with_gpu_hidden=True)
    write_target_file(tmp_path, answers, config_version=2)
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '[tokens]\n"alpaka" = "' + hash_token("alpaka-v2-token") + '"\n'
    )
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        render_gateway_config(
            listen="127.0.0.1",
            port=2222,
            allow_enrollment=False,
            client_id="alpaka",
            client_targets=(),
            client_label="Alpaka",
            token_file=str(tokens),
            include=[target_relative_path("rosi")],
            config_version=2,
            client_access=_v2_grants(),
            resource_pools=[ResourcePoolAnswers(name="rosi-site")],
        )
    )
    before = load_config(config_path, token_file=str(tokens))
    before_policy = before.targets["rosi"].slurm_policy
    before_grants = before.clients["alpaka"].slurm_policy

    rc = run_add_target(
        config_path,
        wizard=_wizard(
            [
                "hal", "tunnel", "hal", "agent", "/k", "", "n", "n",
                "client",
                "y", "apptainer", "/scratch/u/comp", "docker://ubuntu:24.04",
                "nvidia",
                "y", "",
                "y", "direct", "y",
                "48", "4", "300000M", "", "", "2", "gpu-v100-int",
                "01:00:00", "project123", "",
                "short", "", "", "", "development", "",
                "01:00:00", "", "",
            ]
        ),
    )
    assert rc == 0
    new_file = tmp_path / "systems" / "hal.toml"
    assert new_file.exists()
    new_text = new_file.read_text()
    assert "config-version" not in new_text
    assert "[targets.hal.queues.short]" in new_text
    assert "[targets.hal.queues.short.environments.development]" in new_text
    assert "[targets.hal.queues.short]" in new_text
    assert "slurm.queues" not in new_text
    assert "slurm.tests" not in new_text
    main_text = config_path.read_text()
    assert [line for line in main_text.splitlines() if line == "config-version = 2"] == [
        "config-version = 2"
    ]
    assert "[clients.alpaka.access.rosi]" in main_text

    after = load_config(config_path, token_file=str(tokens))
    assert set(after.targets) == {"rosi", "hal"}
    assert after.config_version == 2
    assert after.targets["rosi"].slurm_policy == before_policy
    assert after.clients["alpaka"].slurm_policy == before_grants
    assert set(after.targets["hal"].slurm_policy.queues) == {"short"}
    assert set(
        after.targets["hal"].slurm_policy.queues["short"].environments
    ) == {"development"}
    from compute_mcp.auth import Authenticator

    client = Authenticator(after.clients).authenticate_bearer(
        "Bearer alpaka-v2-token"
    )
    assert client.may_access("rosi")
    assert not client.may_access("hal")
    assert client.allowed_queues("hal") == frozenset()
    # New target is never implicitly granted to existing clients.
    assert "hal" not in client.effective_rights_summary(after.policy_snapshot)
    # A failed v2 add-target render rolls back the main config and new file.
    main_before = config_path.read_text()

    def bad_collect(wizard, existing, **kwargs):
        bad = _v2_target_answers(with_gpu_hidden=True)
        bad.name = "broken"
        bad.resource_pool = None
        bad.queue_profiles = tuple(bad.queue_profiles)
        return bad

    import compute_mcp.setup as setup_module

    original = setup_module.collect_target
    try:
        setup_module.collect_target = bad_collect
        with pytest.raises(WizardAbort):
            run_add_target(config_path, wizard=_wizard([]))
    finally:
        setup_module.collect_target = original
    assert config_path.read_text() == main_before
    assert not (tmp_path / "systems" / "broken.toml").exists()


def test_v2_effective_rights_unknown_principal_and_include_render(tmp_path):
    from compute_mcp.setup import render_effective_rights

    answers = _v2_target_answers(with_gpu_hidden=True)
    write_target_file(tmp_path, answers, config_version=2)
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '[tokens]\n"alpaka" = "' + hash_token("alpaka-v2-token") + '"\n'
    )
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        render_gateway_config(
            listen="127.0.0.1",
            port=2222,
            allow_enrollment=False,
            client_id="alpaka",
            client_targets=(),
            client_label=None,
            token_file=str(tokens),
            include=[target_relative_path("rosi")],
            config_version=2,
            client_access=_v2_grants(),
            resource_pools=[ResourcePoolAnswers(name="rosi-site")],
        )
    )
    cfg = load_config(config_path, token_file=str(tokens))
    assert render_effective_rights(cfg.policy_snapshot, "missing") == (
        "missing: no target access\n"
    )
    rights = render_effective_rights(cfg.policy_snapshot, "alpaka")
    assert "target rosi:" in rights
    assert "queue cpu-new:" in rights
    assert "reasons=stub_not_runnable" in rights
    assert "host_key_sha256" not in rights
    assert "token" not in rights
    # A config v2 include fragment carries no config-version key and renders
    # the active queue-local environment schema.
    rendered = render_target_file(_full_target())
    assert not [
        line
        for line in rendered.splitlines()
        if line.strip().startswith("config-version")
        and not line.lstrip().startswith("#")
    ]
    parsed_rendered = tomllib.loads(rendered)
    target_table = parsed_rendered["targets"]["rosi"]
    assert "queues" in target_table
    assert target_table["slurm"]["resource-pool"] == "rosi-site"
    assert target_table["slurm"]["default-queue"] == "gpu-v100"


# ---------------------------------------------------------------------------
# Locked preset rendering (config v2)
# ---------------------------------------------------------------------------

def _preset_render_base(tmp_path):
    tokens = tmp_path / "tokens.toml"
    tokens.write_text('[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n')
    return dict(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_label=None,
        token_file=str(tokens),
    )


def test_presets_setup_renderer_optional_v2_roundtrip_and_default_stable(tmp_path):
    from compute_mcp import presets as presets_module

    base = _preset_render_base(tmp_path)
    common = dict(
        **base,
        client_targets=(),
        config_version=2,
        client_access={"rosi": {"max-jobs": 2}},
    )
    plain = render_gateway_config(**common)
    plain_parsed = tomllib.loads(plain)
    assert "presets" not in plain_parsed
    assert "presets" not in plain_parsed["clients"]["alpaka"]
    assert "# [presets.example-short]" in plain
    assert "# [clients.alpaka.presets.example-short]" in plain
    assert "\n[presets" not in plain
    assert "\n[clients.alpaka.presets" not in plain
    assert render_gateway_config(
        **common, preset_definitions={}, client_presets={}
    ) == plain

    definitions = {
        "rosi-base": {
            "target": "rosi",
            "queue": "gpu-v100",
            "environment": "development",
            "allocation": {"mem-per-node": "2048M"},
            "slurm": {"sbatch": {"time": "02:00:00"}},
        },
        "rosi-short": {
            "inherits": "rosi-base",
            "allocation": {"nodes": 1, "gpus-per-node": 1},
            "slurm": {"sbatch": {"time": "00:30:00"}},
        },
        "rosi.quick": {
            "target": "rosi",
            "allocation": {"mode": "gpu-proportional"},
            "slurm": {"sbatch": {"time": "00:15:00"}},
        },
    }
    grants = {
        "alpaka": {
            "rosi-short": {"max-jobs": 1},
            "rosi.quick": {"max-jobs": 2},
        }
    }
    text = render_gateway_config(
        **common,
        preset_definitions=definitions,
        client_presets=grants,
    )
    parsed = tomllib.loads(text)
    assert parsed["presets"] == definitions
    assert parsed["clients"]["alpaka"]["presets"] == {
        "rosi-short": {"max-jobs": 1},
        "rosi.quick": {"max-jobs": 2},
    }
    # Literal dotted aliases stay quoted TOML components, not nested tables.
    assert '[presets."rosi.quick"]' in text
    assert '[clients.alpaka.presets."rosi.quick"]' in text
    # The rendered access table is still present and precedes preset grants.
    assert text.index("[clients.alpaka.access.rosi]") < text.index(
        "[clients.alpaka.presets.rosi-short]"
    )
    # Round-trip the rendered definitions through the pure registry/resolver.
    parsed_defs = presets_module.parse_preset_definitions_v2(
        parsed["presets"], real_target_names=frozenset({"rosi"})
    )
    resolved = presets_module.resolve_preset_definitions(parsed_defs)
    assert resolved["rosi-short"].locks["slurm.sbatch.time"] == 30
    assert resolved["rosi-short"].locks["allocation.mem-per-node"] == 2048
    parsed_grants = presets_module.parse_client_preset_grants_v2(
        "alpaka",
        parsed["clients"]["alpaka"]["presets"],
        parsed_defs,
        target_access={"rosi": {"max-jobs": 2}},
        effective_target_max_jobs=lambda _target: 2,
    )
    assert parsed_grants["rosi-short"].max_jobs == 1

    # Validated PresetDefinition/PresetGrant objects render canonically too.
    definition_objects = presets_module.parse_preset_definitions_v2(
        definitions, real_target_names=frozenset({"rosi"})
    )
    grant_objects = presets_module.parse_client_preset_grants_v2(
        "alpaka",
        {"rosi-short": {"max-jobs": 1}},
        definition_objects,
        target_access={"rosi": {"max-jobs": 2}},
        effective_target_max_jobs=lambda _target: 2,
    )
    object_text = render_gateway_config(
        **common,
        preset_definitions=definition_objects,
        client_presets={"alpaka": grant_objects},
    )
    object_parsed = tomllib.loads(object_text)
    assert object_parsed["presets"] == definitions
    assert object_parsed["clients"]["alpaka"]["presets"] == {
        "rosi-short": {"max-jobs": 1}
    }


def test_presets_setup_renderer_rejects_v1_malformed_and_unsupported_inputs_v2_only(tmp_path):
    from compute_mcp.setup import render_v2_access_block

    base = _preset_render_base(tmp_path)
    with pytest.raises(ConfigError, match="config v2"):
        render_gateway_config(
            **base,
            client_targets=(),
            client_access={},
            config_version=1,
            preset_definitions={"rosi-short": {"target": "rosi"}},
        )

    v2 = dict(
        **base,
        client_targets=(),
        config_version=2,
        client_access={"rosi": {"max-jobs": 2}},
    )
    invalid_definitions = [
        {"bad": {"target": "rosi", "limits": {"nodes": 1}}},
        {"bad": {"target": "rosi", "allocation": {"nodes": True}}},
        {"bad": {"target": "rosi", "allocation": {"nodes": "1"}}},
        {"bad": {"target": "rosi", "slurm": {"sbatch": {"wrap": "bash"}}}},
        {"bad": {"queue": "gpu-v100"}},
        {"bad": {"target": "rosi", "inherits": "base"}},
        {"bad": {"inherits": "missing-parent"}},
        {"bad": {"target": "rosi", "slurm.sbatch.time": "01:00:00"}},
        {"bad": {"target": "rosi", "environment": "development"}},
    ]
    for definitions in invalid_definitions:
        with pytest.raises(ConfigError):
            render_gateway_config(**v2, preset_definitions=definitions)

    valid_defs = {"rosi-short": {"target": "rosi", "queue": "gpu-v100"}}
    invalid_grants = [
        {"alpaka": {"missing": {"max-jobs": 1}}},
        {"alpaka": {"rosi-short": {}}},
        {"alpaka": {"rosi-short": {"max-jobs": True}}},
        {"alpaka": {"rosi-short": {"max-jobs": 0}}},
        {"alpaka": {"rosi-short": {"max-jobs": 1, "extra": 1}}},
        {"other": {"rosi-short": {"max-jobs": 1}}},
        {"rosi-short": "not-a-table"},
    ]
    for grants in invalid_grants:
        with pytest.raises(ConfigError):
            render_gateway_config(
                **v2, preset_definitions=valid_defs, client_presets=grants
            )
    # Access rendering remains access-only and rejects nested preset input.
    with pytest.raises(ConfigError):
        render_v2_access_block("alpaka", {"rosi": {"presets": {}}})


def test_presets_setup_renderer_rejects_grants_without_definitions(tmp_path):
    base = _preset_render_base(tmp_path)
    common = dict(
        **base,
        client_targets=(),
        config_version=2,
        client_access={"rosi": {"max-jobs": 2}},
    )
    for grants in (
        {"alpaka": {"rosi-short": {"max-jobs": 1}}},
        {"rosi-short": {"max-jobs": 1}},
    ):
        with pytest.raises(ConfigError, match="references unknown preset alias"):
            render_gateway_config(**common, client_presets=grants)
    # Omitted definitions with omitted or empty grants stay unchanged.
    plain = render_gateway_config(**common)
    assert render_gateway_config(**common, client_presets={}) == plain
    assert render_gateway_config(
        **common, preset_definitions={}, client_presets={}
    ) == plain


def test_presets_setup_renderer_accepts_include_only_alias_via_known_aliases(tmp_path):
    work = tmp_path / "include-presets"
    work.mkdir()
    tokens = work / "tokens.toml"
    tokens.write_text(
        '[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n'
    )
    target_path = write_target_file(work, _full_target(), config_version=2)
    target_path.write_text(
        target_path.read_text()
        + '\n[presets.foo]\n'
        'target = "rosi"\n'
        'queue = "gpu-v100"\n'
        'environment = "development"\n'
        'allocation.nodes = 1\n'
        'allocation.gpus-per-node = 1\n'
        'slurm.sbatch.time = "00:20:00"\n'
    )
    common = dict(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_targets=(),
        client_label=None,
        token_file=str(tokens),
        include=[target_relative_path("rosi")],
        config_version=2,
        client_access={
            "rosi": {
                "max-jobs": 2,
                "queues": {
                    "gpu-v100": {
                        "environments": ["development"],
                        "max-jobs": 1,
                    }
                },
            }
        },
        resource_pools=[ResourcePoolAnswers(name="rosi-site")],
        client_presets={"alpaka": {"foo": {"max-jobs": 1}}},
    )
    with pytest.raises(ConfigError, match="references unknown preset alias"):
        render_gateway_config(**common)
    main_text = render_gateway_config(
        **common, included_preset_aliases=("foo",)
    )
    assert "\n[presets" not in main_text
    assert "[clients.alpaka.presets.foo]" in main_text
    config_path = work / "config.toml"
    config_path.write_text(main_text)
    loaded = load_config(config_path)
    assert set(loaded.preset_definitions) == {"foo"}
    assert loaded.clients["alpaka"].preset_grants["foo"].max_jobs == 1
    # Rendering the same alias and also declaring it in an include duplicates.
    with pytest.raises(ConfigError, match="duplicate preset alias"):
        render_gateway_config(
            **common,
            preset_definitions={
                "foo": {
                    "target": "rosi",
                    "queue": "gpu-v100",
                    "environment": "development",
                    "allocation": {"nodes": 1, "gpus-per-node": 1},
                    "slurm": {"sbatch": {"time": "00:20:00"}},
                }
            },
            included_preset_aliases=("foo",),
        )


def test_presets_setup_renderer_validates_included_preset_aliases(tmp_path):
    common = dict(
        **_preset_render_base(tmp_path),
        client_targets=(),
        config_version=2,
        client_access={"rosi": {"max-jobs": 2}},
    )
    for invalid, message in (
        ("foo", "must be a sequence"),
        ({"foo"}, "must be a sequence"),
        (("",), "non-empty string"),
        ((1,), "non-empty string"),
        (("bad/alias",), "invalid target name"),
    ):
        with pytest.raises(ConfigError, match=message):
            render_gateway_config(**common, included_preset_aliases=invalid)
    # A rendered definition and a different include-only alias can coexist.
    main_text = render_gateway_config(
        **common,
        preset_definitions={
            "bar": {
                "target": "rosi",
                "queue": "gpu-v100",
                "environment": "development",
                "allocation": {"nodes": 1, "gpus-per-node": 1},
                "slurm": {"sbatch": {"time": "00:20:00"}},
            }
        },
        included_preset_aliases=("foo",),
        client_presets={
            "alpaka": {
                "foo": {"max-jobs": 1},
                "bar": {"max-jobs": 1},
            }
        },
    )
    assert "\n[presets.bar]" in main_text
    assert "[clients.alpaka.presets.foo]" in main_text
    assert "[clients.alpaka.presets.bar]" in main_text


def test_presets_bootstrap_never_creates_aliases(tmp_path):
    config_path = tmp_path / "config.toml"
    rc = run_bootstrap(
        config_path,
        config_version=2,
        client_access={},
        wizard=_wizard(["127.0.0.1", "2222", "n", "n"]),
    )
    assert rc == 0
    text = config_path.read_text()
    parsed = tomllib.loads(text)
    assert "presets" not in parsed
    assert all(
        "presets" not in client for client in parsed["clients"].values()
    )
    assert "# [presets.example-short]" in text
    assert "# [clients.admin.presets.example-short]" in text
    assert "\n[presets" not in text
    assert "\n[clients.admin.presets" not in text
    assert "--preset" not in text
    cfg = load_config(config_path)
    assert cfg.config_version == 2
    assert getattr(cfg, "preset_definitions", {}) == {}
    assert all(
        getattr(client, "preset_grants", {}) == {}
        for client in cfg.clients.values()
    )


# ---------------------------------------------------------------------------
# Deterministic answers, prompt-time validation and commented-option coverage
# for the expanded config v2 surface.
# ---------------------------------------------------------------------------
def _v2_bootstrap_answers():
    return [
        "127.0.0.1", "2222", "n",          # server
        "y",                                # set up a target
        "rosi", "tunnel", "rosi", "agent", "/k", "", "n", "n",
        "client",
        "y", "apptainer", "/scratch/u/computemcp", "docker://ubuntu:24.04", "nvidia",
        "y", "",                            # bundle + pre-provision env
        "y", "direct", "y",                 # slurm + node capacities
        "24", "4", "378000M", "", "", "1", "gpu", "01:00:00", "proj", "",
        "short", "gpu-debug", "proj", "normal", "development",
        "docker://ubuntu:24.04", "00:30:00", "00:10:00", "rosi-site",
        "n",                                # no second target
    ]


def _collect_table_keys(text):
    """Return {table: {"active": set, "commented": set}} for a TOML-ish file."""
    active: dict[str, set[str]] = {}
    commented: dict[str, set[str]] = {}
    active_table = ""
    comment_table = ""
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.startswith("# ["):
            match = re.match(r"#\s+\[([^\]]+)\]$", line)
            if match:
                comment_table = match.group(1).strip()
            continue
        if line.startswith("[") and line.endswith("]"):
            active_table = line[1:-1].strip()
            comment_table = active_table
            continue
        if line.startswith("#"):
            match = re.match(r"#\s+([A-Za-z][A-Za-z0-9_-]*)\s*=", line)
            if match:
                commented.setdefault(comment_table, set()).add(match.group(1))
            continue
        match = re.match(r'([A-Za-z][A-Za-z0-9_-]*|"[^"]+")\s*=', line)
        if match:
            active.setdefault(active_table, set()).add(match.group(1).strip('"'))
    return {
        table: {
            "active": active.get(table, set()),
            "commented": commented.get(table, set()),
        }
        for table in set(active) | set(commented)
    }


def _active_table_commented_options(text):
    """Commented option lines that belong to the currently active table."""
    lines = text.splitlines()
    active_table = ""
    comment_table = ""
    found = []
    for index, raw in enumerate(lines):
        line = raw.strip()
        if not line:
            continue
        if line.startswith("# ["):
            match = re.match(r"#\s+\[([^\]]+)\]$", line)
            if match:
                comment_table = match.group(1).strip()
            continue
        if line.startswith("[") and line.endswith("]"):
            active_table = line[1:-1].strip()
            comment_table = active_table
            continue
        if line.startswith("#"):
            match = re.match(r"#\s+([A-Za-z][A-Za-z0-9_-]*)\s*=", line)
            if match and comment_table == active_table:
                candidate = line[1:].strip()
                try:
                    tomllib.loads(candidate)
                except tomllib.TOMLDecodeError:
                    continue
                found.append((index, raw, match.group(1), active_table))
            continue
        comment_table = active_table
    return lines, found


def _container_host_target():
    return TargetAnswers(
        name="containerhost",
        ssh_targets=("containerhost",),
        user="agent",
        client_key="/k",
        container_runtime="podman",
        container_storage_root="/srv/computemcp",
        bundle=True,
    )


def _discovery_corpus(tmp_path):
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '[tokens]\n"alpaka" = "' + hash_token("alpaka-token") + '"\n'
    )
    v2_default_main = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_targets=(),
        client_label=None,
        token_file=str(tokens),
        include=[target_relative_path("rosi")],
        client_access={},
        resource_pools=[ResourcePoolAnswers(name="rosi-site")],
    )
    v2_active_main = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_targets=(),
        client_label="Alpaka",
        token_file=str(tokens),
        client_access=_v2_grants(),
        client_resource_limits={"rosi-site": {"max-active-jobs": 2}},
    )
    v2_comments_only_target = _comments_only_target()
    return {
        "v2_main": v2_default_main,
        "v2_active_main": v2_active_main,
        "v2_full_target": render_target_file(_full_target(), config_version=2),
        "v2_plain_target": render_target_file(_discovery_target(), config_version=2),
        "v2_target": render_target_file(
            _v2_target_answers(with_gpu_hidden=True), config_version=2
        ),
        "v2_comments_only_target": render_target_file(
            v2_comments_only_target, config_version=2
        ),
        "v2_container_host": render_target_file(_container_host_target()),
    }

def _has_manifest_key(text, key, default):
    leaf = key.split(".")[-1]
    if re.search(rf"(?m)^\s*#?\s*{re.escape(leaf)}\s*=", text):
        return True
    # Table-valued options appear as table headers (or in prose notes).
    return isinstance(default, dict) and key in text


def test_answers_file_and_env_support_deterministic_generation(tmp_path, monkeypatch):
    from compute_mcp.setup import (
        SETUP_ANSWERS_ENV,
        Wizard,
        WizardAbort,
        load_answers_file,
        run_bootstrap,
        run_add_target,
    )

    answers = _bootstrap_answers()
    json_path = tmp_path / "answers.json"
    json_path.write_text(json.dumps({"answers": answers}))
    toml_path = tmp_path / "answers.toml"
    toml_path.write_text("answers = " + json.dumps(answers) + "\n")
    assert load_answers_file(json_path) == answers
    assert load_answers_file(toml_path) == answers

    bool_path = tmp_path / "bools.json"
    bool_path.write_text(json.dumps([True, False, 2222, "x"]))
    assert load_answers_file(bool_path) == ["y", "n", "2222", "x"]

    quiet = lambda *args, **kwargs: None
    config_path = tmp_path / "json" / "config.toml"
    assert run_bootstrap(
        config_path, answers=json_path, wizard=None
    ) in (0,)
    cfg = load_config(config_path)
    assert cfg.clients["admin"].admin is True
    assert "rosi" in cfg.targets

    env_path = tmp_path / "env" / "config.toml"
    monkeypatch.setenv(SETUP_ANSWERS_ENV, str(toml_path))
    assert (
        run_bootstrap(
            env_path,
            wizard=Wizard(terminal=False, print_fn=quiet),
        )
        == 0
    )
    load_config(env_path)
    assert Wizard(terminal=False, print_fn=quiet).remaining_answers is not None

    # add-target also accepts deterministic answers.
    base_path = tmp_path / "add" / "config.toml"
    run_bootstrap(
        base_path, wizard=_wizard(["127.0.0.1", "2222", "n", "n"])
    )
    add_answers = [
        "hal", "direct", "10.0.0.5", "2222", "agent", "", "n", "n", "client", "n"
    ]
    assert run_add_target(base_path, answers=add_answers) == 0
    added = load_config(base_path)
    assert "hal" in added.targets
    assert added.targets["hal"].native_access is True

    with pytest.raises(WizardAbort, match="does not exist"):
        load_answers_file(tmp_path / "missing.toml")
    bad_json = tmp_path / "bad.json"
    bad_json.write_text("{not json")
    with pytest.raises(WizardAbort, match="not valid JSON"):
        load_answers_file(bad_json)
    missing = tmp_path / "missing.toml"
    missing.write_text("foo = 1\n")
    with pytest.raises(WizardAbort, match="answers"):
        load_answers_file(missing)
    bad_value = tmp_path / "bad-value.json"
    bad_value.write_text(json.dumps([None]))
    with pytest.raises(WizardAbort):
        load_answers_file(bad_value)

    with pytest.raises(WizardAbort, match="answers ended"):
        run_bootstrap(tmp_path / "exhaust" / "config.toml", answers=["127.0.0.1"])
    with pytest.raises(WizardAbort, match=r"answers\[2\]"):
        run_bootstrap(
            tmp_path / "bad-port" / "config.toml",
            answers=["127.0.0.1", "70000", "n", "n"],
        )
    with pytest.raises(WizardAbort, match="either wizard or answers"):
        run_bootstrap(
            tmp_path / "both" / "config.toml",
            wizard=_wizard([]),
            answers=[],
        )


def test_prompt_time_validation_for_ports_durations_and_memory():
    from compute_mcp.setup import collect_target
    from compute_mcp.setup import _validate_memory_quantity

    assert (
        _wizard(["70000", "2222"]).ask_int(
            "Port", default=2222, minimum=1, maximum=65535
        )
        == 2222
    )
    assert _validate_memory_quantity("378000M") is None
    assert _validate_memory_quantity("not-a-memory") is not None
    assert (
        _wizard(["bogus", "378000M"]).ask(
            "Memory", required=False, validator=_validate_memory_quantity
        )
        == "378000M"
    )

    # The v2 queue default-time validator rejects default > max at prompt time
    # and reprompts instead of failing only after all questions were answered.
    values = [
        "rosi", "tunnel", "rosi", "agent", "/k", "", "n", "n",
        "client",
        "y", "apptainer", "/scratch/u/computemcp", "docker://ubuntu:24.04", "nvidia",
        "y", "",
        "y", "direct", "y",
        "24", "4", "378000M", "", "", "1", "gpu", "01:00:00", "proj", "",
        "short", "gpu-debug", "proj", "normal", "development",
        "docker://ubuntu:24.04", "00:30:00",
        "01:00:00", "00:10:00",          # invalid then valid default-time
        "rosi-site",
    ]
    answers = collect_target(
        _wizard(values), set(), config_version=2
    )
    profile = answers.queue_profiles[0]
    assert profile.max_time == "00:30:00"
    assert profile.default_time == "00:10:00"
    assert answers.resource_pool == "rosi-site"


def test_wizard_queue_limits_nodes_uses_maximum_nodes_answer(monkeypatch):
    from compute_mcp.setup import collect_target

    monkeypatch.setattr("compute_mcp.setup.probe_ssh_alias", lambda alias: None)
    values = [
        "rosi", "tunnel", "rosi", "agent", "/k", "", "n", "n",
        "client",
        "y", "apptainer", "/scratch/u/computemcp", "docker://ubuntu:24.04", "nvidia",
        "y", "",
        "y", "direct", "y",
        "24", "4", "378000M", "", "", "2", "gpu", "01:00:00", "proj", "",
        "short", "gpu-debug", "proj", "normal", "development",
        "docker://ubuntu:24.04", "00:30:00", "00:10:00", "rosi-site",
    ]
    answers = collect_target(_wizard(values), set(), config_version=2)
    assert answers.allocation_max_nodes == 2
    assert answers.queue_profiles[0].max_nodes == 2
    parsed = tomllib.loads(render_target_file(answers, config_version=2))
    target = parsed["targets"]["rosi"]
    assert target["allocation"]["max-nodes"] == 2
    assert target["queues"]["short"]["limits"]["nodes"] == 2


def test_v2_bootstrap_answers_creates_default_pool_nested_limits_and_explicit_admin(tmp_path):
    from compute_mcp.setup import Wizard

    quiet = lambda *args, **kwargs: None
    config_path = tmp_path / "config.toml"
    rc = run_bootstrap(
        config_path,
        config_version=2,
        wizard=Wizard(answers=_v2_bootstrap_answers(), terminal=False, print_fn=quiet),
    )
    assert rc == 0
    cfg = load_config(config_path)
    assert cfg.config_version == 2
    assert set(cfg.targets) == {"rosi"}
    assert set(cfg.resource_pools) == {"rosi-site"}
    assert set(cfg.clients) == {"admin"}
    assert cfg.clients["admin"].admin is True
    assert set(cfg.clients["admin"].slurm_policy.access) == {"rosi"}

    main_text = config_path.read_text()
    assert "admin = true" in main_text
    assert "admin = true" in [
        line.split("#", 1)[0].strip() for line in main_text.splitlines()
    ]
    assert "# [drafts]" in main_text
    assert "# [pagination]" in main_text
    assert "presets" in main_text.lower()
    assert "native_access = true" not in (tmp_path / "systems" / "rosi.toml").read_text()

    target_text = (tmp_path / "systems" / "rosi.toml").read_text()
    parsed = tomllib.loads(target_text)
    queue = parsed["targets"]["rosi"]["queues"]["short"]
    assert queue["limits"] == {"nodes": 1, "time": "00:30:00"}
    assert "# gpus-per-node = 4" in target_text
    assert "# cpus-per-node = 24" in target_text
    assert '# mem-per-node = "378000M"' in target_text
    assert "config-version" not in target_text

    # A new pool name in add-target is rejected at prompt time when pools
    # already exist, keeping the existing config valid.
    from compute_mcp.setup import collect_target

    with pytest.raises(WizardAbort, match="existing resource pool"):
        collect_target(
            Wizard(
                answers=[
                    "hal", "tunnel", "hal", "agent", "/k", "", "n", "n",
                    "client",
                    "y", "apptainer", "/scratch/u/computemcp",
                    "docker://ubuntu:24.04", "", "y", "", "y", "direct",
                    "y", "24", "4", "378000M", "", "", "1", "gpu",
                    "01:00:00", "proj", "", "short", "gpu-debug", "proj",
                    "normal", "development", "docker://ubuntu:24.04",
                    "00:30:00", "00:10:00", "unknown-pool",
                ],
                terminal=False,
                print_fn=quiet,
            ),
            set(),
            config_version=2,
            existing_resource_pools=("rosi-site",),
        )


def test_v2_add_target_creates_default_pool_when_config_has_none(
    tmp_path, monkeypatch
):
    quiet = lambda *args, **kwargs: None
    config_path = tmp_path / "config.toml"
    run_bootstrap(
        config_path,
        config_version=2,
        wizard=Wizard(
            answers=["127.0.0.1", "2222", "n", "n"],
            terminal=False,
            print_fn=quiet,
        ),
    )
    before = load_config(config_path)
    assert getattr(before, "resource_pools", {}) == {}
    answers = [
        "hal", "tunnel", "hal", "agent", "/k", "", "n", "n",
        "client",
        "y", "apptainer", "/scratch/u/comp", "docker://ubuntu:24.04",
        "nvidia",
        "y", "",
        "y", "direct", "y",
        "48", "4", "300000M", "", "", "2", "gpu-v100-int",
        "01:00:00", "project123", "",
        "short", "", "", "", "development", "",
        "01:00:00", "", "hal-site",
    ]
    rc = run_add_target(config_path, wizard=_wizard(answers))
    assert rc == 0
    cfg = load_config(config_path)
    assert "hal" in cfg.targets
    assert set(cfg.resource_pools) == {"hal-site"}
    assert cfg.targets["hal"].slurm_policy.resource_pool == "hal-site"
    assert "[resource_pools.hal-site]" in config_path.read_text()
    assert (tmp_path / "systems" / "hal.toml").exists()

    rollback_dir = tmp_path / "rollback"
    rollback_dir.mkdir()
    rollback_path = rollback_dir / "config.toml"
    run_bootstrap(
        rollback_path,
        config_version=2,
        wizard=Wizard(
            answers=["127.0.0.1", "2222", "n", "n"],
            terminal=False,
            print_fn=quiet,
        ),
    )
    original = rollback_path.read_text()
    import compute_mcp.setup as setup_module

    calls = {"n": 0}
    real_load = setup_module.load_config

    def flaky_load(path, token_file=None):
        calls["n"] += 1
        if calls["n"] > 1:
            raise ConfigError("injected validation failure")
        return real_load(path, token_file=token_file)

    monkeypatch.setattr(setup_module, "load_config", flaky_load)
    with pytest.raises(WizardAbort):
        run_add_target(rollback_path, wizard=_wizard(answers))
    assert rollback_path.read_text() == original
    assert not (rollback_dir / "systems" / "hal.toml").exists()


def test_all_optional_schema_keys_discoverable_and_no_duplicates_or_hidden_defaults(tmp_path):
    from compute_mcp.setup import SCHEMA_OPTIONAL_KEYS

    corpus = _discovery_corpus(tmp_path)
    generated_text = "\n".join(corpus.values())
    examples_text = (
        (Path(__file__).resolve().parents[1] / "config.example.toml").read_text()
        + "\n"
        + (Path(__file__).resolve().parents[1] / "examples" / "config-v2.example.toml").read_text()
    )
    assert SCHEMA_OPTIONAL_KEYS
    for group, entries in SCHEMA_OPTIONAL_KEYS.items():
        assert entries, f"manifest group {group} is empty"
        for key, default, hint in entries:
            assert hint, f"{group}.{key} lacks a discovery hint"
    # Shipped examples must expose every schema option, active or commented, or
    # explain in prose when the canonical Slurm target rejects it.
    def _example_exposes_key(key, default):
        if _has_manifest_key(examples_text, key, default):
            return True
        leaf = re.escape(key.split(".")[-1])
        return bool(
            re.search(rf"(?m)\b{leaf}\b[^\n]*\bnot available on canonical\b", examples_text)
        )

    missing_examples = []
    for group, entries in SCHEMA_OPTIONAL_KEYS.items():
        for key, default, _hint in entries:
            if not _example_exposes_key(key, default):
                missing_examples.append(f"{group}:{key}")
    assert not missing_examples, missing_examples
    # Generated configuration exposes every option except the intentionally
    # preferred-out inline token spelling (token_file is rendered instead);
    # preset definitions/grants appear as concrete commented TOML.
    generated_skip = {
        ("client_v2", "token"),
    }
    missing_generated = []
    for group, entries in SCHEMA_OPTIONAL_KEYS.items():
        for key, default, _hint in entries:
            if (group, key) in generated_skip:
                continue
            if not _has_manifest_key(generated_text, key, default):
                missing_generated.append(f"{group}:{key}")
    assert not missing_generated, missing_generated
    assert "# [presets.example-short]" in corpus["v2_main"]
    assert "# [clients.alpaka.presets.example-short]" in corpus["v2_main"]

    # No key may appear both active and commented in the same table.
    for name, text in corpus.items():
        for table, keys in _collect_table_keys(text).items():
            overlap = keys["active"] & keys["commented"]
            assert not overlap, f"{name} table {table}: {sorted(overlap)}"
    for path in (
        Path(__file__).resolve().parents[1] / "config.example.toml",
        Path(__file__).resolve().parents[1] / "examples" / "config-v2.example.toml",
    ):
        for table, keys in _collect_table_keys(path.read_text()).items():
            overlap = keys["active"] & keys["commented"]
            assert not overlap, f"{path.name} table {table}: {sorted(overlap)}"

    # No hidden admin/native defaults.
    assert "admin = true" not in corpus["v2_main"]
    assert "admin = false" in corpus["v2_main"]
    assert "native_access = true" not in corpus["v2_plain_target"]
    assert "# native_access = false" in corpus["v2_plain_target"]
    parsed_v2_example = tomllib.loads(
        (Path(__file__).resolve().parents[1] / "examples" / "config-v2.example.toml").read_text()
    )
    assert not [
        client_id
        for client_id, client in parsed_v2_example["clients"].items()
        if client.get("admin") is True
    ]
    v2_example_text = (
        Path(__file__).resolve().parents[1] / "examples" / "config-v2.example.toml"
    ).read_text()
    assert "# [clients.operator]" in v2_example_text
    assert "# admin = true" in v2_example_text
    assert "Review-remediation" not in v2_example_text
    assert "docs/acceptance-matrix.md" not in (
        Path(__file__).resolve().parents[1] / "config.example.toml"
    ).read_text()
    assert not re.search(
        r"\bQE\d{2}\b",
        (Path(__file__).resolve().parents[1] / "config.example.toml").read_text(),
    )

    # The v2 example uses nested limits (no active flat caps) and keeps the
    # optional per-node ceilings discoverable as comments.
    v2_target = parsed_v2_example["targets"]["rosi"]
    for queue_alias in ("gpu-v100", "gpu-h100"):
        queue = v2_target["queues"][queue_alias]
        assert "limits" in queue and "nodes" in queue["limits"] and "time" in queue["limits"]
        for flat in (
            "max-nodes",
            "max-gpus-per-node",
            "max-cpus-per-node",
            "max-mem-per-node",
            "max-time",
        ):
            assert flat not in queue
    assert "# gpus-per-node = 4" in v2_example_text
    assert "# cpus-per-node = 48" in v2_example_text
    assert '# mem-per-node = "300000M"' in v2_example_text


def test_exhaustive_active_table_uncomment_sweep_v2_and_examples(tmp_path):
    """Every commented option in an active table loads when uncommented alone.

    Contextually exclusive alternatives (use-site account/QoS next to named
    account/QoS, fixed stage mem next to the managed memory mapping, and
    clean-image/image-digest outside clean root_mode) are skipped here and
    exercised in their valid contexts elsewhere.
    """
    quiet = lambda *args, **kwargs: None
    exercised = 0
    failures = []
    target_cases = [
        (_full_target(), 2),
        (_discovery_target(), 2),
        (_v2_target_answers(with_gpu_hidden=True), 2),
    ]
    for answers, version in target_cases:
        work = tmp_path / f"target-{answers.name}-v{version}"
        work.mkdir(parents=True, exist_ok=True)
        tokens = work / "tokens.toml"
        tokens.write_text('[tokens]\n"alpaka" = "' + hash_token("alpaka") + '"\n')
        main_text = render_gateway_config(
            listen="127.0.0.1",
            port=2222,
            allow_enrollment=False,
            client_id="alpaka",
            client_targets=(),
            client_label=None,
            token_file=str(tokens),
            include=[target_relative_path(answers.name)],
            config_version=version,
            client_access={},
            resource_pools=(
                [ResourcePoolAnswers(name=answers.resource_pool)]
                if answers.resource_pool
                else None
            ),
        )
        config_path = work / "config.toml"
        config_path.write_text(main_text)
        write_target_file(work, answers, config_version=version)
        load_config(config_path)
        target_path = work / "systems" / f"{answers.name}.toml"
        original = target_path.read_text()
        lines, candidates = _active_table_commented_options(original)
        table_keys = _collect_table_keys(original)
        for index, _raw, key, table in candidates:
            active_keys = table_keys.get(table, {}).get("active", set())
            if key in ("use-site-account", "use-site-qos") and (
                "account" in active_keys or "qos" in active_keys
            ):
                continue
            if key == "mem" and "queues" in original:
                continue
            if key in ("clean-image", "image-digest") and "root_mode = \"clean\"" not in original:
                continue
            exercised += 1
            variant = lines.copy()
            variant[index] = lines[index].lstrip()[1:].lstrip()
            target_path.write_text("\n".join(variant) + "\n")
            try:
                load_config(config_path)
            except ConfigError as exc:
                failures.append(f"{answers.name} [{table}] {key}: {exc}")
            finally:
                target_path.write_text(original)
    # Main config active-table options (server/ssh/sessions/client).
    work = tmp_path / "main"
    work.mkdir()
    tokens = work / "tokens.toml"
    tokens.write_text('[tokens]\n"alpaka" = "' + hash_token("alpaka") + '"\n')
    main_text = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_targets=(),
        client_label=None,
        token_file=str(tokens),
        config_version=2,
        client_access={},
        resource_pools=[ResourcePoolAnswers(name="rosi-site")],
    )
    config_path = work / "config.toml"
    original = main_text
    lines, candidates = _active_table_commented_options(original)
    for index, _raw, key, table in candidates:
        exercised += 1
        config_path.write_text(original)
        variant = lines.copy()
        variant[index] = lines[index].lstrip()[1:].lstrip()
        config_path.write_text("\n".join(variant) + "\n")
        try:
            load_config(config_path, token_file=str(tokens))
        except ConfigError as exc:
            failures.append(f"main v2 [{table}] {key}: {exc}")
    # Shipped v2 example: every active-table commented option loads alone.
    work = tmp_path / "example"
    work.mkdir()
    tokens = work / "tokens.toml"
    tokens.write_text(
        '[tokens]\nalpaka = "synthetic-v2-alpaka"\n'
        'restricted = "synthetic-v2-restricted"\n'
    )
    example = (
        Path(__file__).resolve().parents[1] / "examples" / "config-v2.example.toml"
    )
    original = example.read_text()
    example_path = work / "config.toml"
    example_path.write_text(original)
    lines, candidates = _active_table_commented_options(original)
    for index, _raw, key, table in candidates:
        exercised += 1
        variant = lines.copy()
        variant[index] = lines[index].lstrip()[1:].lstrip()
        example_path.write_text("\n".join(variant) + "\n")
        try:
            load_config(example_path, token_file=str(tokens))
        except ConfigError as exc:
            failures.append(f"v2 example [{table}] {key}: {exc}")
        finally:
            example_path.write_text(original)
    assert exercised > 150
    assert not failures, "uncommentable commented options:\n" + "\n".join(failures)


def test_v2_commented_blocks_and_nested_limit_overrides_load(tmp_path):
    quiet = lambda *args, **kwargs: None
    from compute_mcp.setup import (
        QueueEnvironmentAnswers,
        _commented_v2_policy_snippet,
    )

    # Example v2 nested per-node limit comments each load when uncommented.
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '[tokens]\nalpaka = "synthetic-v2-alpaka"\n'
        'restricted = "synthetic-v2-restricted"\n'
    )
    example_text = (
        Path(__file__).resolve().parents[1] / "examples" / "config-v2.example.toml"
    ).read_text()
    example_path = tmp_path / "example.toml"
    for line, value in (
        ("# gpus-per-node = 4", ("gpus-per-node", 4)),
        ("# cpus-per-node = 48", ("cpus-per-node", 48)),
        ('# mem-per-node = "300000M"', ("mem-per-node", 300000)),
    ):
        variant = example_text.replace(line, line[2:], 1)
        example_path.write_text(variant)
        cfg = load_config(example_path, token_file=str(tokens))
        queue = cfg.policy_snapshot.targets["rosi"].queues["gpu-v100"]
        assert getattr(
            queue,
            {
                "gpus-per-node": "max_gpus_per_node",
                "cpus-per-node": "max_cpus_per_node",
                "mem-per-node": "max_mem_mib_per_node",
            }[value[0]],
        ) == value[1]

    # Generated v2 main: commented drafts, pagination, pools and access blocks
    # all uncomment into valid loadable configuration.
    main_work = tmp_path / "main"
    main_work.mkdir()
    main_tokens = main_work / "tokens.toml"
    main_tokens.write_text('[tokens]\n"alpaka" = "' + hash_token("alpaka") + '"\n')
    minimal = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_targets=(),
        client_label=None,
        token_file=str(main_tokens),
        config_version=2,
        client_access={},
    )
    lines = minimal.splitlines()
    start = next(
        i for i, line in enumerate(lines) if line.startswith("# [drafts]")
    )
    end = next(
        i for i, line in enumerate(lines) if line.startswith("# [pagination]")
    )
    pool_start = next(
        i for i, line in enumerate(lines) if line.startswith("# [resource_pools.rosi-site]")
    )
    preset_start = next(
        i for i, line in enumerate(lines) if line.startswith("# [presets.")
    )
    def _uncomment_option_lines(source_lines, block_start, block_end):
        out = list(source_lines)
        for i in range(block_start, block_end):
            line = source_lines[i]
            if line == "#":
                out[i] = ""
                continue
            if not line.startswith("# "):
                continue
            candidate = line[2:]
            try:
                tomllib.loads(candidate)
            except tomllib.TOMLDecodeError:
                continue
            out[i] = candidate
        return out

    # Uncomment drafts block, pagination block and pool block as units.
    uncommented = list(lines)
    for block_start, block_end in (
        (start, end),
        (end, preset_start),
        (pool_start, len(lines)),
    ):
        uncommented = _uncomment_option_lines(uncommented, block_start, block_end)
    config_path = main_work / "config.toml"
    config_path.write_text("\n".join(uncommented) + "\n")
    cfg = load_config(config_path, token_file=str(main_tokens))
    assert cfg.draft_defaults is not None
    assert cfg.pagination.default == 100
    assert "rosi-site" in cfg.resource_pools

    # Generated v2 target: optional per-node limits comments and commented
    # optional queue subtable blocks load when uncommented.
    target_work = tmp_path / "target"
    target_work.mkdir()
    target_tokens = target_work / "tokens.toml"
    target_tokens.write_text('[tokens]\n"alpaka" = "' + hash_token("alpaka") + '"\n')
    answers = _v2_target_answers(with_gpu_hidden=True)
    main_text = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_targets=(),
        client_label=None,
        token_file=str(target_tokens),
        include=[target_relative_path(answers.name)],
        config_version=2,
        client_access=_v2_grants(),
        resource_pools=[ResourcePoolAnswers(name="rosi-site")],
    )
    target_config = target_work / "config.toml"
    target_config.write_text(main_text)
    write_target_file(target_work, answers, config_version=2)
    target_path = target_work / "systems" / f"{answers.name}.toml"
    target_text = target_path.read_text()
    # Uncomment each optional limits per-node key in queue gpu-v100.
    for comment, attr, expected in (
        ("# gpus-per-node = 4  # optional; omitted derives from the resolved node",
         "max_gpus_per_node", 4),
        ("# cpus-per-node = 48  # optional; omitted derives from the resolved node",
         "max_cpus_per_node", 48),
        ('# mem-per-node = "300000M"  # optional; omitted derives from the resolved node',
         "max_mem_mib_per_node", 300000),
    ):
        variant = target_text.replace(comment, comment[2:], 1)
        target_path.write_text(variant)
        cfg = load_config(target_config)
        queue = cfg.policy_snapshot.targets["rosi"].queues["gpu-v100"]
        assert getattr(queue, attr) == expected
    target_path.write_text(target_text)

    # Uncomment commented optional queue test block (whole table) and load.
    test_start = target_text.index(
        "# [targets.rosi.queues.gpu-v100.test]"
    )
    test_end = target_text.index(
        "[targets.rosi.queues.gpu-v100.environments.development]", test_start
    )
    variant = target_text[:test_start] + "\n".join(
        line[2:] if line.startswith("# ") else line
        for line in target_text[test_start:test_end].splitlines()
    ) + "\n\n" + target_text[test_end:]
    target_path.write_text(variant)
    cfg = load_config(target_config)
    assert cfg.policy_snapshot.targets["rosi"].queues["gpu-v100"].test is not None
    target_path.write_text(target_text)

    # Uncomment commented queue allocation block and load.
    alloc_start = target_text.index(
        "# [targets.rosi.queues.gpu-v100.allocation]"
    )
    alloc_end = target_text.index(
        "# Optional complete queue-local stage replacement", alloc_start
    )
    variant = target_text[:alloc_start] + "\n".join(
        line[2:] if line.startswith("# ") else line
        for line in target_text[alloc_start:alloc_end].splitlines()
    ) + "\n" + target_text[alloc_end:]
    target_path.write_text(variant)
    cfg = load_config(target_config)
    alloc = cfg.policy_snapshot.targets["rosi"].queues["gpu-v100"].allocation
    assert alloc.single_node == "gpu-proportional"
    assert alloc.max_nodes == 2
    target_path.write_text(target_text)

    # The comments-only v2 target snippet remains comments only and uncomments
    # into a valid target when the resource pool is present.
    snippet = _commented_v2_policy_snippet("rosi")
    assert all(line.startswith("#") for line in snippet)
    assert "config-version" not in "\n".join(snippet)
    assert "host_key_sha256" not in "\n".join(snippet)
    assert "token" not in "\n".join(snippet)

    # Rendered presets definitions/grants load through the real loader.
    preset_answers = TargetAnswers(
        name="rosi",
        ssh_targets=("rosi",),
        user="agent",
        client_key="/k",
        host_key_sha256="SHA256:" + "a" * 40,
        auto_connect=False,
        container_runtime="apptainer",
        container_storage_root="/scratch/operator/computemcp",
        bundle=True,
        use_slurm=True,
        node_cpus=24,
        node_gpus=4,
        node_memory="378000M",
        allocation_single="gpu-proportional",
        allocation_multi="full",
        allocation_max_nodes=2,
        sbatch_time="00:30:00",
        cluster_id="cluster",
        resource_pool="rosi-site",
        default_queue="short",
        queue_profiles=(
            QueueProfileAnswers(
                name="short",
                partition="gpu-debug",
                account="proj",
                qos="debug",
                max_nodes=1,
                max_time="00:30:00",
                default_time="00:10:00",
                default_environment="development",
                environments=(
                    QueueEnvironmentAnswers(
                        name="development",
                        image="docker://ubuntu:24.04",
                        architecture="x86_64",
                        gpus_per_node=1,
                        host_key_sha256="SHA256:" + "b" * 40,
                    ),
                ),
            ),
        ),
    )
    preset_work = tmp_path / "presets"
    preset_work.mkdir()
    preset_tokens = preset_work / "tokens.toml"
    preset_tokens.write_text('[tokens]\n"alpaka" = "' + hash_token("alpaka") + '"\n')
    write_target_file(preset_work, preset_answers, config_version=2)
    preset_text = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_targets=(),
        client_label=None,
        token_file=str(preset_tokens),
        include=[target_relative_path("rosi")],
        config_version=2,
        client_access={
            "rosi": {
                "max-jobs": 2,
                "queues": {
                    "short": {"environments": ["development"], "max-jobs": 1}
                },
            }
        },
        resource_pools=[ResourcePoolAnswers(name="rosi-site")],
        preset_definitions={
            "short-1": {
                "target": "rosi",
                "queue": "short",
                "environment": "development",
                "allocation": {"nodes": 1, "gpus-per-node": 1},
                "slurm": {"sbatch": {"time": "00:15:00"}},
            },
        },
        client_presets={"alpaka": {"short-1": {"max-jobs": 1}}},
    )
    preset_path = preset_work / "config.toml"
    preset_path.write_text(preset_text)
    loaded = load_config(preset_path, token_file=str(preset_tokens))
    assert set(loaded.preset_definitions) == {"short-1"}
    assert loaded.clients["alpaka"].preset_grants["short-1"].max_jobs == 1


@pytest.mark.parametrize(
    "queue_name,node_cpus,node_gpus,mode,container_gpus,"
    "expected_gpus_line,expected_cpus_line,expected_mode",
    [
        (
            "small-gpu",
            2,
            1,
            "gpu-proportional",
            ("nvidia",),
            "# default-gpus = 1",
            "# default-cpus = 2",
            '# single-node = "gpu-proportional"',
        ),
        (
            "cpu-only",
            8,
            0,
            "cpu-proportional",
            (),
            None,
            "# default-cpus = 4",
            '# single-node = "cpu-proportional"',
        ),
    ],
)
def test_v2_queue_allocation_comments_follow_node_shape_and_load(
    tmp_path,
    queue_name,
    node_cpus,
    node_gpus,
    mode,
    container_gpus,
    expected_gpus_line,
    expected_cpus_line,
    expected_mode,
):
    queue = QueueProfileAnswers(
        name=queue_name,
        partition=queue_name,
        account="proj",
        qos="normal",
        max_nodes=1,
        max_gpus_per_node=node_gpus,
        max_cpus_per_node=node_cpus,
        max_mem_per_node="4096M",
        max_time="00:30:00",
        default_environment="dev",
        environments=(
            QueueEnvironmentAnswers(name="dev", image="docker://ubuntu:24.04"),
        ),
        node_cpus=node_cpus,
        node_gpus=node_gpus,
        node_memory="4096M",
    )
    answers = TargetAnswers(
        name="rosi",
        ssh_targets=("rosi",),
        user="agent",
        client_key="/k",
        host_key_sha256="SHA256:" + "a" * 40,
        auto_connect=False,
        container_runtime="apptainer",
        container_storage_root="/scratch/u/computemcp",
        container_image="docker://ubuntu:24.04",
        container_gpus=container_gpus,
        bundle=True,
        use_slurm=True,
        allocation_single=mode,
        allocation_multi="full",
        allocation_max_nodes=1,
        sbatch_time="00:30:00",
        resource_pool="rosi-site",
        default_queue=queue_name,
        queue_profiles=(queue,),
        config_version=2,
    )
    target_text = render_target_file(answers)
    alloc_marker = f"# [targets.rosi.queues.{queue_name}.allocation]"
    alloc_start = target_text.index(alloc_marker)
    alloc_end = target_text.index(
        "# Optional complete queue-local stage replacement", alloc_start
    )
    alloc_block = target_text[alloc_start:alloc_end]
    if expected_gpus_line is None:
        assert "# default-gpus" not in alloc_block
    else:
        assert expected_gpus_line in alloc_block
    assert expected_cpus_line in alloc_block
    assert expected_mode in alloc_block

    uncommented = target_text[:alloc_start] + "\n".join(
        line[2:] if line.startswith("# ") else line
        for line in alloc_block.splitlines()
    ) + "\n" + target_text[alloc_end:]
    tokens = tmp_path / "tokens.toml"
    tokens.write_text('[tokens]\n"alpaka" = "' + hash_token("alpaka") + '"\n')
    write_target_file(tmp_path, answers, config_version=2)
    target_path = tmp_path / "systems" / "rosi.toml"
    target_path.write_text(uncommented)
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        render_gateway_config(
            listen="127.0.0.1",
            port=2222,
            allow_enrollment=False,
            client_id="alpaka",
            client_targets=(),
            client_label=None,
            token_file=str(tokens),
            include=[target_relative_path("rosi")],
            config_version=2,
            client_access={},
            resource_pools=[ResourcePoolAnswers(name="rosi-site")],
        )
    )
    cfg = load_config(config_path)
    allocation = cfg.policy_snapshot.targets["rosi"].queues[queue_name].allocation
    assert allocation.single_node == mode
    assert allocation.default_cpus == min(4, node_cpus)
    assert allocation.default_gpus == (1 if node_gpus > 0 else None)


def test_v2_commented_client_resource_limits_cap_to_tiny_pool_and_load(tmp_path):
    tokens = tmp_path / "tokens.toml"
    tokens.write_text('[tokens]\n"alpaka" = "' + hash_token("alpaka") + '"\n')
    pool = ResourcePoolAnswers(
        name="tiny",
        max_active_jobs=1,
        max_total_nodes=1,
        max_total_gpus=0,
        max_total_cpus=1,
        max_total_memory="1M",
    )
    main_text = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_targets=(),
        client_label=None,
        token_file=str(tokens),
        config_version=2,
        client_access={},
        resource_pools=[pool],
    )
    for line in (
        "# [clients.alpaka.resource_limits.tiny]",
        "# max-active-jobs = 1",
        "# max-total-nodes = 1",
        "# max-total-gpus = 0",
        "# max-total-cpus = 1",
        '# max-total-memory = "1M"',
    ):
        assert line in main_text
    lines = main_text.splitlines()
    start = lines.index("# [clients.alpaka.resource_limits.tiny]")
    end = next(
        index
        for index in range(start + 1, len(lines))
        if lines[index].startswith("# max-total-memory")
    )
    for index in range(start, end + 1):
        lines[index] = lines[index][2:]
    config_path = tmp_path / "config.toml"
    config_path.write_text("\n".join(lines) + "\n")
    cfg = load_config(config_path)
    limits = cfg.clients["alpaka"].slurm_policy.resource_limits["tiny"]
    assert dict(limits) == {
        "max-active-jobs": 1,
        "max-total-nodes": 1,
        "max-total-gpus": 0,
        "max-total-cpus": 1,
        "max-total-memory": 1,
    }


@pytest.mark.parametrize(
    "bad_login,message",
    [
        ("module load apptainer", "must be a sequence"),
        (b"module load apptainer", "must be a sequence"),
        (["ok", 1], "entries must be"),
        (["ok", ""], "entries must be"),
        (["ok", "line\nbreak"], "entries must be"),
    ],
)
def test_v2_provision_env_rejects_bare_strings_and_bad_entries(
    bad_login, message
):
    from compute_mcp.setup import render_v2_queue_block

    profile = QueueProfileAnswers(
        name="gpu",
        partition="gpu",
        account="proj",
        qos="normal",
        default_environment="dev",
        environments=(
            QueueEnvironmentAnswers(name="dev", image="docker://ubuntu:24.04"),
        ),
        provision_env_login=bad_login,
    )
    with pytest.raises(ConfigError, match=message):
        render_v2_queue_block("rosi", profile)
    assert 'login = ["ok"]' in render_v2_queue_block(
        "rosi",
        QueueProfileAnswers(
            name="gpu",
            partition="gpu",
            account="proj",
            qos="normal",
            default_environment="dev",
            environments=(
                QueueEnvironmentAnswers(name="dev", image="docker://ubuntu:24.04"),
            ),
            provision_env_login=("ok",),
        ),
    )


def test_v2_provision_env_rejects_control_characters():
    from compute_mcp.setup import render_v2_queue_block

    for bad in (
        "line\x00break",
        "line\rbreak",
        "line\nbreak",
        "line\x01break",
        "line\x1fbreak",
        "line\x7fbreak",
        "line\tbreak",
    ):
        profile = QueueProfileAnswers(
            name="gpu",
            partition="gpu",
            account="proj",
            qos="normal",
            default_environment="dev",
            environments=(
                QueueEnvironmentAnswers(name="dev", image="docker://ubuntu:24.04"),
            ),
            provision_env_login=("ok", bad),
        )
        with pytest.raises(ConfigError, match="entries must be"):
            render_v2_queue_block("rosi", profile)


def test_setup_toml_string_escapes_control_characters():
    from compute_mcp.setup import _toml_str

    for value in ("a\x01b", "a\tb", "a\nb", "a\x7fb", 'q"\\'):
        parsed = tomllib.loads(f"value = {_toml_str(value)}\n")
        assert parsed["value"] == value


@pytest.mark.parametrize(
    "flags",
    [
        {"use_site_account": True},
        {"use_site_qos": True},
        {"use_site_account": True, "use_site_qos": True},
    ],
)
def test_v2_stub_queue_rejects_site_default_flags(flags):
    from compute_mcp.setup import render_v2_queue_block

    profile = QueueProfileAnswers(
        name="stub", partition="stub", stub=True, **flags
    )
    with pytest.raises(ConfigError, match="cannot define account or qos"):
        render_v2_queue_block("rosi", profile)


def test_v2_commented_test_policy_uses_queue_values_and_limits():
    from compute_mcp.setup import render_v2_queue_block

    profile = QueueProfileAnswers(
        name="gpu",
        partition="gpu",
        account="project123",
        qos="normal",
        max_nodes=3,
        max_gpus_per_node=2,
        max_cpus_per_node=8,
        max_mem_per_node="12000M",
        max_time="02:00:00",
        default_time="00:10:00",
        default_environment="dev",
        environments=(
            QueueEnvironmentAnswers(name="dev", image="docker://ubuntu:24.04"),
        ),
        limits_gpus_per_node=1,
        limits_cpus_per_node=6,
        limits_mem_per_node="10000M",
    )
    block = render_v2_queue_block("rosi", profile)
    for line in (
        '# accounts = ["project123"]',
        '# qos = ["normal"]',
        "# max-nodes = 3",
        "# max-gpus-per-node = 1",
        "# max-cpus-per-node = 6",
        '# max-mem-per-node = "10000M"',
        '# max-time = "02:00:00"',
    ):
        assert line in block


def test_v2_commented_test_policy_uses_site_defaults_and_uncomments(tmp_path):
    queue = QueueProfileAnswers(
        name="gpu",
        partition="gpu",
        use_site_account=True,
        use_site_qos=True,
        max_nodes=2,
        max_gpus_per_node=4,
        max_cpus_per_node=16,
        max_mem_per_node="32000M",
        max_time="04:00:00",
        default_time="00:30:00",
        default_environment="dev",
        environments=(
            QueueEnvironmentAnswers(name="dev", image="docker://ubuntu:24.04"),
        ),
    )
    answers = TargetAnswers(
        name="rosi",
        ssh_targets=("rosi",),
        user="agent",
        client_key="/k",
        host_key_sha256="SHA256:" + "a" * 40,
        auto_connect=False,
        container_runtime="apptainer",
        container_storage_root="/scratch/u/computemcp",
        container_image="docker://ubuntu:24.04",
        container_gpus=("nvidia",),
        bundle=True,
        use_slurm=True,
        node_cpus=16,
        node_gpus=4,
        node_memory="32000M",
        allocation_single="gpu-proportional",
        allocation_multi="full",
        allocation_max_nodes=2,
        sbatch_time="01:00:00",
        resource_pool="rosi-site",
        default_queue="gpu",
        queue_profiles=(queue,),
        config_version=2,
    )
    _write_and_load(tmp_path, answers)
    target_path = tmp_path / "systems" / "rosi.toml"
    text = target_path.read_text()
    for line in (
        '# accounts = ["@site-default"]',
        '# qos = ["@site-default"]',
        "# max-nodes = 2",
        "# max-gpus-per-node = 4",
        "# max-cpus-per-node = 16",
        '# max-mem-per-node = "32000M"',
        '# max-time = "04:00:00"',
    ):
        assert line in text

    test_start = text.index("# [targets.rosi.queues.gpu.test]")
    test_end = text.index(
        "[targets.rosi.queues.gpu.environments.dev]", test_start
    )
    variant = text[:test_start] + "\n".join(
        line[2:] if line.startswith("# ") else line
        for line in text[test_start:test_end].splitlines()
    ) + "\n\n" + text[test_end:]
    target_path.write_text(variant)
    cfg = load_config(tmp_path / "config.toml")
    test_policy = cfg.policy_snapshot.targets["rosi"].queues["gpu"].test
    assert test_policy is not None
    assert test_policy.accounts == ("@site-default",)
    assert test_policy.qos == ("@site-default",)
    assert test_policy.max_nodes == 2
    assert test_policy.max_gpus_per_node == 4
    assert test_policy.max_cpus_per_node == 16
    assert test_policy.max_mem_mib_per_node == 32000
    assert test_policy.max_time_minutes == 240


def test_v2_provision_env_rejects_whitespace_only_entries():
    from compute_mcp.setup import render_v2_queue_block

    for bad in ("   ", " \t "):
        profile = QueueProfileAnswers(
            name="gpu",
            partition="gpu",
            account="proj",
            qos="normal",
            default_environment="dev",
            environments=(
                QueueEnvironmentAnswers(name="dev", image="docker://ubuntu:24.04"),
            ),
            provision_env_login=("ok", bad),
        )
        with pytest.raises(ConfigError, match="entries must be"):
            render_v2_queue_block("rosi", profile)


def test_v2_queue_allocation_max_nodes_enforces_global_limit(tmp_path):
    from compute_mcp.setup import render_v2_queue_block

    def profile(max_nodes):
        return QueueProfileAnswers(
            name="gpu",
            partition="gpu",
            account="proj",
            qos="normal",
            max_nodes=max_nodes,
            max_gpus_per_node=4,
            max_cpus_per_node=16,
            max_mem_per_node="32000M",
            max_time="04:00:00",
            default_time="00:30:00",
            default_environment="dev",
            environments=(
                QueueEnvironmentAnswers(name="dev", image="docker://ubuntu:24.04"),
            ),
            allocation_max_nodes=max_nodes,
        )

    with pytest.raises(
        ConfigError, match="must not exceed 100000"
    ):
        render_v2_queue_block("rosi", profile(100001))
    block = render_v2_queue_block("rosi", profile(100000))
    assert "max-nodes = 100000" in block

    answers = TargetAnswers(
        name="rosi",
        ssh_targets=("rosi",),
        user="agent",
        client_key="/k",
        host_key_sha256="SHA256:" + "a" * 40,
        auto_connect=False,
        container_runtime="apptainer",
        container_storage_root="/scratch/u/computemcp",
        container_image="docker://ubuntu:24.04",
        container_gpus=("nvidia",),
        bundle=True,
        use_slurm=True,
        node_cpus=16,
        node_gpus=4,
        node_memory="32000M",
        allocation_single="gpu-proportional",
        allocation_multi="full",
        allocation_max_nodes=100000,
        sbatch_time="01:00:00",
        resource_pool="rosi-site",
        default_queue="gpu",
        queue_profiles=(profile(100000),),
        config_version=2,
    )
    cfg, _ = _write_and_load(tmp_path, answers)
    queued = cfg.policy_snapshot.targets["rosi"].queues["gpu"]
    assert queued.allocation.max_nodes == 100000


def test_bootstrap_v2_commented_presets_and_grant_uncomment_and_load(tmp_path):
    quiet = lambda *args, **kwargs: None
    config_path = tmp_path / "config.toml"
    rc = run_bootstrap(
        config_path,
        config_version=2,
        wizard=Wizard(
            answers=_v2_bootstrap_answers(), terminal=False, print_fn=quiet
        ),
    )
    assert rc == 0
    original = config_path.read_text()
    assert "# [presets.example-short]" in original
    assert '# target = "rosi"' in original
    assert '# queue = "short"' in original
    assert '# environment = "development"' in original
    assert "# [clients.admin.presets.example-short]" in original
    lines = original.splitlines()
    access_start = next(
        i
        for i, line in enumerate(lines)
        if line.strip() == "# [clients.admin.access.rosi]"
    )
    drafts_start = next(
        i
        for i, line in enumerate(lines)
        if line.startswith("# Optional config v2 global draft defaults")
    )
    preset_start = next(
        i
        for i, line in enumerate(lines)
        if line.strip() == "# [presets.example-short]"
    )
    pool_start = next(
        i
        for i, line in enumerate(lines)
        if line.strip() == "[resource_pools.rosi-site]"
    )
    out = list(lines)
    for start, stop in (
        (access_start, drafts_start),
        (preset_start, pool_start),
    ):
        for i in range(start, stop):
            line = lines[i]
            if line == "#":
                out[i] = ""
                continue
            if not line.startswith("# "):
                continue
            candidate = line[2:]
            try:
                tomllib.loads(candidate)
            except tomllib.TOMLDecodeError:
                continue
            out[i] = candidate
    config_path.write_text("\n".join(out) + "\n")
    cfg = load_config(config_path)
    assert set(cfg.preset_definitions) == {"example-short", "example-derived"}
    grant = cfg.clients["admin"].preset_grants["example-short"]
    assert grant.max_jobs == 1
    assert "rosi" in cfg.clients["admin"].slurm_policy.access
    assert cfg.targets["rosi"].slurm_policy is not None


def test_v2_example_commented_blocks_load_with_real_loader(tmp_path):
    """Representative commented v2 example blocks load through the real loader."""
    tokens = tmp_path / "tokens.toml"
    tokens.write_text(
        '[tokens]\nalpaka = "synthetic-v2-alpaka"\n'
        'restricted = "synthetic-v2-restricted"\n'
    )
    source = (
        Path(__file__).resolve().parents[1] / "examples" / "config-v2.example.toml"
    ).read_text()

    def uncomment_block(text, start_marker, end_marker):
        lines = text.splitlines()
        start = next(i for i, line in enumerate(lines) if line.strip() == start_marker)
        if end_marker is None:
            end = len(lines)
        else:
            end = next(
                i for i in range(start + 1, len(lines))
                if lines[i].strip() == end_marker
            )
        variant = lines[:]
        for index in range(start, end):
            line = lines[index]
            if line == "#":
                variant[index] = ""
                continue
            if not line.startswith("# "):
                continue
            candidate = line[2:]
            try:
                tomllib.loads(candidate)
            except tomllib.TOMLDecodeError:
                continue
            variant[index] = candidate
        return "\n".join(variant) + "\n"

    blocks = [
        (
            "# [clients.example-ci]",
            "# Explicit operator identity: admin is a strict boolean in both schemas. Set",
        ),
        (
            "# [clients.operator]",
            "# Locked presets (config v2; comments only). A definition fixes target, queue,",
        ),
        (
            "# [targets.nativeHost]",
            "# Optional global draft defaults (comments only):",
        ),
        (
            "# [targets.rosi.queues.site-default]",
            "# Non-Slurm containerless native host (explicit opt-in, never a default):",
        ),
        (
            "# [presets.rosi-short]",
            "# Optional queue-local allocation replacement (complete table, comments only):",
        ),
    ]
    for start_marker, end_marker in blocks:
        candidate = uncomment_block(source, start_marker, end_marker)
        path = tmp_path / "config.toml"
        path.write_text(candidate)
        cfg = load_config(path, token_file=str(tokens))
        assert cfg.config_version == 2
        if start_marker == "# [targets.nativeHost]":
            assert cfg.targets["nativeHost"].native_access is True
            container = cfg.targets["containerHost"].container
            assert container.runtime == "podman"
            assert container.memory_swap_mib == container.memory_mib == 65536
        if start_marker == "# [clients.operator]":
            assert cfg.clients["operator"].admin is True
            assert set(cfg.clients["operator"].slurm_policy.access) == {"rosi"}
            assert set(cfg.clients) == {"alpaka", "restricted", "operator"}
        if start_marker == "# [presets.rosi-short]":
            assert "rosi-short" in cfg.preset_definitions
            assert "rosi-derived" in cfg.preset_definitions
            assert cfg.clients["alpaka"].preset_grants["rosi-short"].max_jobs == 1

# ---------------------------------------------------------------------------
# Dotted TOML key path writers (literal keys, never nested tables)
# ---------------------------------------------------------------------------

def test_setup_v2_only_rejects_v1_versions(tmp_path):
    token_path = tmp_path / "tokens.toml"
    token_path.write_text('[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n')
    base = dict(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_targets=(),
        client_label=None,
        token_file=str(token_path),
        client_access={},
    )
    with pytest.raises(ConfigError, match="config v2"):
        render_gateway_config(**base, config_version=1)
    with pytest.raises(ConfigError, match="config v2"):
        render_target_block(TargetAnswers(name="hal", native_access=True), config_version=1)
    with pytest.raises(WizardAbort, match="config v2"):
        collect_target(_wizard([]), set(), config_version=1)
    with pytest.raises(ConfigError, match="config v2"):
        write_target_file(
            tmp_path, TargetAnswers(name="hal", native_access=True), config_version=1
        )

    minimal = ["127.0.0.1", "2222", "n", "n"]
    with pytest.raises(WizardAbort, match="config v2"):
        run_bootstrap(
            tmp_path / "bad1" / "config.toml",
            config_version=1,
            wizard=_wizard(minimal),
        )
    with pytest.raises(WizardAbort, match="config v2"):
        run_bootstrap(
            tmp_path / "bad3" / "config.toml",
            config_version=3,
            wizard=_wizard(minimal),
        )
    default_path = tmp_path / "default" / "config.toml"
    assert run_bootstrap(default_path, wizard=_wizard(minimal)) == 0
    assert "config-version = 2" in default_path.read_text()
    assert load_config(default_path).config_version == 2
    explicit_path = tmp_path / "explicit" / "config.toml"
    assert run_bootstrap(
        explicit_path, config_version=2, wizard=_wizard(minimal)
    ) == 0
    assert "config-version = 2" in explicit_path.read_text()

    legacy_path = tmp_path / "legacy-config.toml"
    legacy_path.write_text(
        'config-version = 1\n[server]\nlisten = "127.0.0.1"\nport = 2222\n'
    )
    with pytest.raises(WizardAbort, match="config-version = 2"):
        run_add_target(legacy_path, wizard=_wizard([]))
    missing_version = tmp_path / "versionless-config.toml"
    missing_version.write_text(
        '[server]\nlisten = "127.0.0.1"\nport = 2222\n'
    )
    with pytest.raises(WizardAbort, match="config-version = 2"):
        run_add_target(missing_version, wizard=_wizard([]))


def test_v2_add_target_cpu_only_blank_gpu_omits_node_and_env_gpus(tmp_path):
    config_path = tmp_path / "config.toml"
    run_bootstrap(
        config_path,
        wizard=_wizard(["127.0.0.1", "2222", "n", "n"]),
    )
    answers = [
        "hal2", "tunnel", "hal2", "agent", "/home/u/.ssh/k", "",
        "n", "n",
        "client",
        "y", "apptainer", "/scratch/u/computemcp2", "docker://ubuntu:24.04", "",
        "y", "",
        "y", "direct", "y",
        "24", "", "378000M", "cpu-proportional", "exclusive", "1",
        "cpu", "01:00:00", "", "",
        "cpu2", "cpu", "proj", "normal", "development",
        "docker://ubuntu:24.04", "00:30:00", "00:10:00", "hal-site",
    ]
    assert run_add_target(config_path, wizard=_wizard(answers)) == 0
    cfg = load_config(config_path)
    assert cfg.config_version == 2
    target = cfg.targets["hal2"]
    assert target.node.cpus == 24
    assert target.node.gpus is None
    assert target.allocation.single_node == "cpu-proportional"
    target_text = (tmp_path / "systems" / "hal2.toml").read_text()
    raw = tomllib.loads(target_text)["targets"]["hal2"]
    assert "gpus" not in raw.get("node", {})
    env = raw["queues"]["cpu2"]["environments"]["development"]
    assert "gpus-per-node" not in env
    profile = cfg.policy_snapshot.targets["hal2"].queues["cpu2"]
    assert profile.environments["development"].gpus_per_node is None
    assert cfg.targets["hal2"].slurm_policy.resource_pool == "hal-site"
    assert "[resource_pools.hal-site]" in config_path.read_text()


def test_native_direct_wizard_generates_usable_target_fields(tmp_path):
    answers = collect_target(
        _wizard(
            ["plain", "direct", "10.0.0.5", "22222", "agent", "accept-new", "n", "n", "client", "n"]
        ),
        set(),
    )
    assert answers.native_access is True
    assert answers.container_user == "agent"
    assert answers.client_key
    block = render_target_block(answers)
    active = [line for line in block.splitlines() if not line.startswith("#")]
    assert 'native_access = true' in active
    assert 'container_user = "agent"' in active
    assert any(line.startswith("client_key = ") for line in active)
    assert 'host_key_check = "accept-new"' in active
    cfg, _target_path = _write_and_load(tmp_path, answers)
    target = cfg.targets["plain"]
    assert target.native_access is True
    assert target.container_user == "agent"
    assert target.client_key == answers.client_key
    assert target.transport.kind == "direct"
    assert target.transport.remote_port == 22222
    assert target.container is None and target.bundle is None


def test_direct_container_wizard_stores_validated_container_user(tmp_path):
    from compute_mcp.config import container_login_user

    answers = collect_target(
        _wizard(
            [
                "devbox", "direct", "10.0.0.5", "2222",
                "root", "alice",  # invalid root is rejected and re-asked
                "", "n", "n", "client",
                "y", "apptainer", "/scratch/u/computemcp",
                "docker://ubuntu:24.04", "",
            ]
        ),
        set(),
    )
    assert answers.user == ""
    assert answers.container_user == "alice"
    assert answers.direct_port == 2222
    block = render_target_block(answers)
    active = [line for line in block.splitlines() if not line.startswith("#")]
    assert 'container_user = "alice"' in active
    assert not any(line.startswith("user = ") for line in active)
    cfg, _ = _write_and_load(tmp_path, answers)
    target = cfg.targets["devbox"]
    assert target.container is not None
    assert target.container_user == "alice"
    assert container_login_user(target) == "alice"
    assert target.transport.kind == "direct"
    assert target.transport.remote_port == 2222


def test_native_wizard_targets_use_host_sshd_port_22(tmp_path):
    tunnel_answers = collect_target(
        _wizard(
            [
                "hostnative", "tunnel", "hostnative", "agent", "/k",
                "", "n", "n", "client", "n",
            ]
        ),
        set(),
    )
    assert tunnel_answers.native_access is True
    tunnel_block = render_target_block(tunnel_answers)
    tunnel_active = [
        line for line in tunnel_block.splitlines() if not line.startswith("#")
    ]
    assert "native_access = true" in tunnel_active
    assert "remote_port = 22" in tunnel_active
    tunnel_dir = tmp_path / "tunnel"
    tunnel_dir.mkdir()
    cfg, _ = _write_and_load(tunnel_dir, tunnel_answers)
    tunnel_target = cfg.targets["hostnative"]
    assert tunnel_target.native_access is True
    assert tunnel_target.transport.kind == "tunnel"
    assert tunnel_target.transport.remote_port == 22
    assert tunnel_target.container is None and tunnel_target.bundle is None

    # An explicitly entered port is preserved even when it matches the
    # container default; a host sshd on 2222 must not be rewritten to 22.
    direct_answers = collect_target(
        _wizard(
            [
                "hostdirect", "direct", "10.0.0.5", "2222", "agent",
                "", "n", "n", "client", "n",
            ]
        ),
        set(),
    )
    assert direct_answers.native_access is True
    assert direct_answers.container_user == "agent"
    assert direct_answers.direct_port == 2222
    direct_block = render_target_block(direct_answers)
    direct_active = [
        line for line in direct_block.splitlines() if not line.startswith("#")
    ]
    assert "remote_port = 2222" in direct_active
    direct_dir = tmp_path / "direct"
    direct_dir.mkdir()
    cfg, _ = _write_and_load(direct_dir, direct_answers)
    direct_target = cfg.targets["hostdirect"]
    assert direct_target.native_access is True
    assert direct_target.transport.kind == "direct"
    assert direct_target.transport.remote_port == 2222

    # Accepting the default port for a native direct target selects the host
    # sshd port 22, since the 2222 default only describes container sshd.
    default_port_answers = collect_target(
        _wizard(
            [
                "hostdefault", "direct", "10.0.0.5", "", "agent",
                "", "n", "n", "client", "n",
            ]
        ),
        set(),
    )
    assert default_port_answers.native_access is True
    assert default_port_answers.direct_port == 22
    default_block = render_target_block(default_port_answers)
    default_active = [
        line for line in default_block.splitlines() if not line.startswith("#")
    ]
    assert "remote_port = 22" in default_active
    default_dir = tmp_path / "direct-default"
    default_dir.mkdir()
    cfg, _ = _write_and_load(default_dir, default_port_answers)
    default_target = cfg.targets["hostdefault"]
    assert default_target.native_access is True
    assert default_target.transport.kind == "direct"
    assert default_target.transport.remote_port == 22

    # The renderer never rewrites an explicitly supplied port on its own.
    explicit = TargetAnswers(
        name="explicit",
        transport="direct",
        direct_host="10.0.0.5",
        direct_port=2222,
        native_access=True,
        container_user="agent",
    )
    explicit_active = [
        line for line in render_target_block(explicit).splitlines()
        if not line.startswith("#")
    ]
    assert "remote_port = 2222" in explicit_active


def test_wizard_rejects_filesystem_root_storage_root(tmp_path):
    answers = collect_target(
        _wizard(
            [
                "devbox", "direct", "10.0.0.5", "2222", "alice",
                "", "n", "n", "client",
                "y", "apptainer", "/", "/scratch/u/computemcp",
                "docker://ubuntu:24.04", "",
            ]
        ),
        set(),
    )
    assert answers.container_storage_root == "/scratch/u/computemcp"
    cfg, _ = _write_and_load(tmp_path, answers)
    assert cfg.targets["devbox"].container.storage_root == "/scratch/u/computemcp"
    with pytest.raises(ConfigError, match="filesystem root"):
        render_target_block(
            TargetAnswers(
                name="bad",
                transport="direct",
                direct_host="10.0.0.5",
                container_runtime="apptainer",
                container_storage_root="/",
            )
        )


@pytest.mark.parametrize("bad_root", ["$HOME", "~"])
def test_setup_rejects_bare_home_storage_root(bad_root):
    from compute_mcp.setup import _validate_storage_root

    assert _validate_storage_root("$HOME/computemcp") is None
    assert _validate_storage_root("~/computemcp") is None
    assert _validate_storage_root("/scratch/u/computemcp") is None
    for bare in ("$HOME", "~", "/"):
        assert _validate_storage_root(bare) is not None
    with pytest.raises(ConfigError, match="bare"):
        render_target_block(
            TargetAnswers(
                name="bad",
                transport="direct",
                direct_host="10.0.0.5",
                container_runtime="apptainer",
                container_storage_root=bad_root,
            )
        )


def test_v2_active_queue_and_client_comment_coverage(tmp_path):
    answers = _v2_target_answers(with_gpu_hidden=True)
    plain_answers = TargetAnswers(
        **{**answers.__dict__, "inspect_operations": (), "discovery_fields": ()}
    )
    target_text = render_target_file(plain_answers, config_version=2)
    for line in (
        "# cluster_id =",
        "# shared-queue =",
        "# [targets.rosi.slurm.inspect]",
        "# operations =",
        "# fields =",
        "# timeout-seconds =",
        "# max-output-bytes =",
        "# cache-seconds =",
        "# accounting-lookback-seconds =",
    ):
        assert line in target_text, line
    # An active inspect table keeps its configured keys active and still
    # documents the remaining unset options as comments.
    active_inspect_text = render_target_file(answers, config_version=2)
    assert "[targets.rosi.slurm.inspect]" in active_inspect_text
    assert "operations = [" in active_inspect_text
    assert "# accounting-lookback-seconds =" in active_inspect_text
    tokens = tmp_path / "tokens.toml"
    tokens.write_text('[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n')
    main_text = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_targets=(),
        client_label=None,
        token_file=str(tokens),
        include=[target_relative_path("rosi")],
        client_access={},
    )
    assert "# token_hash =" in main_text
    assert "# token_hash =" in main_text.split("[clients.alpaka]", 1)[1]


def test_dotted_v2_setup_renderers_round_trip_and_preserve_hints(tmp_path):
    from compute_mcp.setup import QueueEnvironmentAnswers

    env = QueueEnvironmentAnswers(name="env.a", image="docker://ubuntu:24.04")
    queue = QueueProfileAnswers(
        name="gpu.a",
        partition="gpu.a",
        account="acct.a",
        qos="qos.a",
        default_environment="env.a",
        environments=(env,),
        test=TestPolicyAnswers(partition="gpu.a", pairs=(("acct.a", "qos.a"),)),
        provision_env_login=("module load apptainer",),
        node_cpus=8,
        node_gpus=1,
        node_memory="32000M",
        allocation_single="gpu-proportional",
    )
    target = TargetAnswers(
        name="site.a",
        ssh_targets=("site",),
        user="agent",
        client_key="/k",
        host_key_sha256="SHA256:" + "a" * 40,
        auto_connect=False,
        container_runtime="apptainer",
        container_storage_root="/scratch/u/comp",
        container_image="docker://ubuntu:24.04",
        container_gpus=("nvidia",),
        bundle=True,
        use_slurm=True,
        node_cpus=24,
        node_gpus=4,
        node_memory="300000M",
        allocation_single="gpu-proportional",
        allocation_max_nodes=2,
        resource_pool="pool.a",
        default_queue="gpu.a",
        queue_profiles=(queue,),
        environment_recipes=(
            QueueEnvironmentAnswers(name="recipe.a", image="docker://ubuntu:24.04"),
        ),
        inspect_operations=("partitions",),
        config_version=2,
    )
    target_text = render_target_file(target)
    for header in (
        '[targets."site.a"]',
        '[targets."site.a".bundle]',
        '[targets."site.a".container]',
        '[targets."site.a".slurm.inspect]',
        '[targets."site.a".environments."recipe.a"]',
        '[targets."site.a".queues."gpu.a"]',
        '[targets."site.a".queues."gpu.a".limits]',
        '[targets."site.a".queues."gpu.a".node]',
        '[targets."site.a".queues."gpu.a".allocation]',
        '[targets."site.a".queues."gpu.a".provision-env]',
        '[targets."site.a".queues."gpu.a".test]',
        '[targets."site.a".queues."gpu.a".environments."env.a"]',
        '[targets."site.a".slurm.sbatch.mapping]',
        '[targets."site.a".slurm.srun.mapping]',
        '# [targets."site.a".queues."gpu.a".stages.sbatch]',
        '# [targets."site.a".queues."gpu.a".stages.srun]',
    ):
        assert header in target_text
    parsed_target = tomllib.loads(target_text)
    assert set(parsed_target["targets"]) == {"site.a"}
    site = parsed_target["targets"]["site.a"]
    assert set(site["queues"]) == {"gpu.a"}
    assert set(site["environments"]) == {"recipe.a"}
    assert set(site["queues"]["gpu.a"]["environments"]) == {"env.a"}
    assert site["queues"]["gpu.a"]["partition"] == "gpu.a"
    assert site["slurm"]["resource-pool"] == "pool.a"
    assert site["slurm"]["default-queue"] == "gpu.a"

    pool = ResourcePoolAnswers(
        name="pool.a", partitions={"gpu.a": {"max-active-jobs": 2}}
    )
    pool_text = render_resource_pool_block(pool)
    assert '[resource_pools."pool.a"]' in pool_text
    assert '[resource_pools."pool.a".partitions."gpu.a"]' in pool_text
    assert "# max-total-nodes = 4" in pool_text
    parsed_pool = tomllib.loads(pool_text)
    assert parsed_pool["resource_pools"]["pool.a"]["partitions"]["gpu.a"][
        "max-active-jobs"
    ] == 2
    assert "pool" not in parsed_pool["resource_pools"]

    tokens = tmp_path / "tokens.toml"
    tokens.write_text('[tokens]\n"ci.bot" = "sha256:' + "c" * 64 + '"\n')
    main_text = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="ci.bot",
        client_targets=(),
        client_label="Bot",
        token_file=str(tokens),
        include=[target_relative_path("site.a")],
        config_version=2,
        client_access={
            "site.a": {
                "max-jobs": 2,
                "queues": {
                    "gpu.a": {"environments": ["env.a"], "max-jobs": 1}
                },
            }
        },
        client_resource_limits={"pool.a": {"max-active-jobs": 2}},
        resource_pools=[pool],
        preset_definitions={
            "pre.a": {
                "target": "site.a",
                "queue": "gpu.a",
                "environment": "env.a",
                "allocation": {
                    "nodes": 1,
                    "mode": "gpu-proportional",
                    "gpus-per-node": 1,
                    "cpus-per-node": 4,
                    "mem-per-node": "32000M",
                },
            }
        },
        client_presets={"pre.a": {"max-jobs": 1}},
        preset_example_target="site.a",
        preset_example_queue="gpu.a",
        preset_example_environment="env.a",
    )
    for header in (
        '[presets."pre.a"]',
        '[clients."ci.bot"]',
        '[clients."ci.bot".access."site.a"]',
        '[clients."ci.bot".access."site.a".queues."gpu.a"]',
        '[clients."ci.bot".presets."pre.a"]',
        '[resource_pools."pool.a"]',
        '[resource_pools."pool.a".partitions."gpu.a"]',
    ):
        assert header in main_text
    assert "# [drafts]" in main_text
    assert "# [pagination]" in main_text
    parsed_main = tomllib.loads(main_text)
    assert set(parsed_main["clients"]) == {"ci.bot"}
    assert "ci" not in parsed_main["clients"]
    assert set(parsed_main["presets"]) == {"pre.a"}
    assert set(parsed_main["resource_pools"]) == {"pool.a"}
    assert parsed_main["clients"]["ci.bot"]["resource_limits"]["pool.a"][
        "max-active-jobs"
    ] == 2
    assert set(parsed_main["clients"]["ci.bot"]["access"]) == {"site.a"}
    assert set(parsed_main["clients"]["ci.bot"]["access"]["site.a"]["queues"]) == {
        "gpu.a"
    }
    assert set(parsed_main["clients"]["ci.bot"]["presets"]) == {"pre.a"}

    config_path = tmp_path / "config.toml"
    config_path.write_text(main_text)
    write_target_file(tmp_path, target, config_version=2)
    cfg = load_config(config_path, token_file=str(tokens))
    assert set(cfg.targets) == {"site.a"}
    assert set(cfg.clients) == {"ci.bot"}
    assert set(cfg.resource_pools) == {"pool.a"}
    assert set(cfg.policy_snapshot.targets["site.a"].queues) == {"gpu.a"}
    assert set(cfg.policy_snapshot.clients["ci.bot"].access) == {"site.a"}


def test_add_target_dotted_v2_names_append_pool_and_preserve_hints(tmp_path):
    quiet = lambda *args, **kwargs: None
    config_path = tmp_path / "config.toml"
    run_bootstrap(
        config_path,
        config_version=2,
        wizard=Wizard(
            answers=["127.0.0.1", "2222", "n", "n"],
            terminal=False,
            print_fn=quiet,
        ),
    )
    answers = [
        "site.a", "tunnel", "site", "agent", "/k", "", "n", "n",
        "client",
        "y", "apptainer", "/scratch/u/comp", "docker://ubuntu:24.04",
        "nvidia",
        "y", "",
        "y", "direct", "y",
        "48", "4", "300000M", "", "", "2", "gpu.a",
        "01:00:00", "acct.a", "",
        "q.a", "", "", "", "env.a", "",
        "01:00:00", "", "pool.a",
    ]
    rc = run_add_target(config_path, wizard=_wizard(answers))
    assert rc == 0
    main_text = config_path.read_text()
    target_path = tmp_path / "systems" / "site.a.toml"
    target_text = target_path.read_text()
    assert '[resource_pools."pool.a"]' in main_text
    assert "# [resource_pools.rosi-site]" in main_text
    assert '[targets."site.a".queues."q.a"]' in target_text
    assert '[targets."site.a".queues."q.a".environments."env.a"]' in target_text
    assert '[targets."site.a".slurm.sbatch.mapping]' in target_text
    assert '[targets."site.a".slurm.srun.mapping]' in target_text
    parsed_main = tomllib.loads(main_text)
    assert set(parsed_main["resource_pools"]) == {"pool.a"}
    parsed_target = tomllib.loads(target_text)
    assert set(parsed_target["targets"]) == {"site.a"}
    cfg = load_config(config_path)
    assert set(cfg.targets) == {"site.a"}
    assert set(cfg.resource_pools) == {"pool.a"}
    assert set(cfg.policy_snapshot.targets["site.a"].queues) == {"q.a"}
    assert cfg.targets["site.a"].slurm_policy.resource_pool == "pool.a"


def test_v2_environment_build_location_rejects_removed_compute_node_alias():
    from compute_mcp.setup import (
        QueueEnvironmentAnswers,
        render_v2_environment_recipe_block,
    )

    with pytest.raises(ConfigError, match="build-location"):
        render_v2_environment_recipe_block(
            "rosi",
            QueueEnvironmentAnswers(
                name="dev", build_location="compute-node"
            ),
        )


# ---------------------------------------------------------------------------
# shared persistent config lock, concurrent writers and rollback
# ---------------------------------------------------------------------------

def _run_writer_while_lock_held(lock_path, writer, *, wait=0.3):
    import fcntl
    import threading

    done = threading.Event()
    results = []
    errors = []

    def run():
        try:
            results.append(writer())
        except BaseException as exc:  # noqa: BLE001 - re-raised below
            errors.append(exc)
        finally:
            done.set()

    lock_path.parent.mkdir(parents=True, exist_ok=True)
    handle = open(lock_path, "a+")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        thread = threading.Thread(target=run)
        thread.start()
        assert not done.wait(wait), "setup writer did not wait for the lock"
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        assert done.wait(5), "setup writer did not resume after lock release"
        thread.join(5)
    finally:
        handle.close()
    if errors:
        raise errors[0]
    return results[0] if results else None


def test_setup_writers_share_persistent_config_lock(tmp_path):
    config_path = _minimal_bootstrap(tmp_path)
    config_lock = config_path.with_name(config_path.name + ".lock")
    assert config_lock.exists()
    config_inode = config_lock.stat().st_ino

    rc = _run_writer_while_lock_held(
        config_lock,
        lambda: run_add_target(
            config_path,
            wizard=_wizard(
                ["hal", "direct", "10.0.0.9", "2222", "agent", "", "n", "y", "client", "n"]
            ),
        ),
    )
    assert rc == 0
    assert "systems/hal.toml" in config_path.read_text()
    assert (tmp_path / "systems" / "hal.toml").exists()
    assert config_lock.stat().st_ino == config_inode

    target_lock = tmp_path / "systems" / "rosi.toml.lock"
    written = _run_writer_while_lock_held(
        target_lock,
        lambda: write_target_file(tmp_path, _full_target()),
    )
    assert written == tmp_path / "systems" / "rosi.toml"
    assert target_lock.exists()
    target_inode = target_lock.stat().st_ino
    write_target_file(tmp_path, _full_target())
    assert target_lock.stat().st_ino == target_inode


def test_bootstrap_waits_for_entry_config_lock(tmp_path):
    config_path = tmp_path / "bootstrap" / "config.toml"
    config_path.parent.mkdir()
    lock_path = config_path.with_name(config_path.name + ".lock")
    rc = _run_writer_while_lock_held(
        lock_path,
        lambda: run_bootstrap(
            config_path,
            wizard=_wizard(["127.0.0.1", "2222", "n", "n"]),
        ),
    )
    assert rc == 0
    assert config_path.exists()
    assert load_config(config_path).targets == {}
    assert lock_path.exists()


def test_add_target_fails_closed_on_lock_timeout(tmp_path, monkeypatch):
    import fcntl

    config_path = _minimal_bootstrap(tmp_path)
    before = config_path.read_bytes()
    before_mode = config_path.stat().st_mode & 0o777
    monkeypatch.setenv("COMPUTEMCP_LOCK_WAIT_SECONDS", "0.05")
    lock_path = config_path.with_name(config_path.name + ".lock")
    handle = open(lock_path, "a+")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        with pytest.raises(WizardAbort, match="lock"):
            run_add_target(
                config_path,
                wizard=_wizard(
                    ["hal", "direct", "10.0.0.9", "2222", "agent", "", "n", "y", "client", "n"]
                ),
            )
    finally:
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        handle.close()
    assert config_path.read_bytes() == before
    assert (config_path.stat().st_mode & 0o777) == before_mode
    assert not (tmp_path / "systems" / "hal.toml").exists()


def test_write_target_file_fails_closed_on_lock_timeout(tmp_path, monkeypatch):
    import fcntl

    monkeypatch.setenv("COMPUTEMCP_LOCK_WAIT_SECONDS", "0.05")
    systems_dir = tmp_path / "systems"
    systems_dir.mkdir()
    target_path = systems_dir / "rosi.toml"
    lock_path = target_path.with_name(target_path.name + ".lock")
    handle = open(lock_path, "a+")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        with pytest.raises(ConfigError, match="lock"):
            write_target_file(tmp_path, _full_target())
    finally:
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        handle.close()
    assert not target_path.exists()


def test_bootstrap_fails_closed_on_token_lock_timeout(tmp_path, monkeypatch):
    import fcntl
    from compute_mcp.config import OPERATOR_TOKEN_NAME

    monkeypatch.setenv("COMPUTEMCP_LOCK_WAIT_SECONDS", "0.05")
    config_path = tmp_path / "config.toml"
    token_path = tmp_path / "tokens.toml"
    lock_path = token_path.with_name(token_path.name + ".lock")
    handle = open(lock_path, "a+")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        with pytest.raises(WizardAbort, match="lock"):
            run_bootstrap(config_path, wizard=_wizard(_bootstrap_answers()))
    finally:
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        handle.close()
    assert not config_path.exists()
    assert not token_path.exists()
    assert not (tmp_path / OPERATOR_TOKEN_NAME).exists()
    assert not (tmp_path / "systems" / "rosi.toml").exists()


def test_concurrent_add_targets_do_not_lose_updates(tmp_path):
    import threading

    config_path = _minimal_bootstrap(tmp_path)
    barrier = threading.Barrier(2)
    results = []
    errors = []

    def add(name, host):
        try:
            barrier.wait(timeout=5)
            rc = run_add_target(
                config_path,
                wizard=_wizard(
                    [name, "direct", host, "2222", "agent", "", "n", "y", "client", "n"]
                ),
            )
            results.append((name, rc))
        except BaseException as exc:  # noqa: BLE001 - asserted below
            errors.append(exc)

    threads = [
        threading.Thread(target=add, args=("hal", "10.0.0.8")),
        threading.Thread(target=add, args=("fwk", "10.0.0.9")),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(10)
        assert not thread.is_alive()
    assert errors == []
    assert sorted(results) == [("fwk", 0), ("hal", 0)]
    cfg = load_config(config_path)
    assert set(cfg.targets) == {"fwk", "hal"}
    text = config_path.read_text()
    assert "systems/hal.toml" in text
    assert "systems/fwk.toml" in text
    assert (tmp_path / "systems" / "hal.toml").exists()
    assert (tmp_path / "systems" / "fwk.toml").exists()


def test_concurrent_duplicate_add_target_one_writer_wins(tmp_path):
    import threading

    config_path = _minimal_bootstrap(tmp_path)
    barrier = threading.Barrier(2)
    successes = []
    failures = []

    def add():
        try:
            barrier.wait(timeout=5)
            rc = run_add_target(
                config_path,
                wizard=_wizard(
                    ["hal", "direct", "10.0.0.9", "2222", "agent", "", "n", "y", "client", "n"]
                ),
            )
            successes.append(rc)
        except WizardAbort as exc:
            failures.append(exc)

    threads = [threading.Thread(target=add) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(10)
        assert not thread.is_alive()
    assert successes == [0]
    assert len(failures) == 1
    assert load_config(config_path).targets.keys() == {"hal"}
    assert config_path.read_text().count("systems/hal.toml") == 1


def test_add_target_failed_rollback_preserves_modes_and_existing_target(
    tmp_path, monkeypatch
):
    import compute_mcp.setup as setup_module

    config_path = _minimal_bootstrap(tmp_path)
    config_path.chmod(0o640)
    systems_dir = tmp_path / "systems"
    systems_dir.mkdir()
    target_path = systems_dir / "hal.toml"
    target_path.write_text("# pre-existing orphan target\n")
    target_path.chmod(0o640)
    before = config_path.read_text()
    before_mode = config_path.stat().st_mode & 0o777

    calls = {"n": 0}
    real_load = setup_module.load_config

    def flaky_load(path, token_file=None):
        calls["n"] += 1
        if calls["n"] > 1:
            raise ConfigError("injected validation failure")
        return real_load(path, token_file=token_file)

    monkeypatch.setattr(setup_module, "load_config", flaky_load)
    with pytest.raises(WizardAbort):
        run_add_target(
            config_path,
            wizard=_wizard(
                ["hal", "direct", "10.0.0.9", "2222", "agent", "", "n", "y", "client", "n"]
            ),
        )
    assert config_path.read_text() == before
    assert (config_path.stat().st_mode & 0o777) == before_mode
    assert target_path.read_text() == "# pre-existing orphan target\n"
    assert (target_path.stat().st_mode & 0o777) == 0o640
    temp_leftovers = [
        path
        for path in tmp_path.rglob("*")
        if path.is_file() and path.name.startswith("tmp") and path.suffix == ""
    ]
    assert temp_leftovers == []


def test_setup_writes_preserve_existing_permissions(tmp_path):
    from compute_mcp.config import OPERATOR_TOKEN_NAME

    config_path = _minimal_bootstrap(tmp_path)
    config_path.chmod(0o640)
    run_add_target(
        config_path,
        wizard=_wizard(
            ["hal", "direct", "10.0.0.9", "2222", "agent", "", "n", "y", "client", "n"]
        ),
    )
    assert (config_path.stat().st_mode & 0o777) == 0o640

    force_dir = tmp_path / "force"
    systems_dir = force_dir / "systems"
    systems_dir.mkdir(parents=True)
    force_config = force_dir / "config.toml"
    force_token = force_dir / "tokens.toml"
    force_operator = force_dir / OPERATOR_TOKEN_NAME
    force_target = systems_dir / "rosi.toml"
    force_config.write_text("# old config\n")
    force_token.write_text(
        '[tokens]\n"old" = "sha256:' + "b" * 64 + '"\n'
    )
    force_operator.write_text("old operator token\n")
    force_target.write_text("# old target\n")
    for path in (force_config, force_token, force_operator, force_target):
        path.chmod(0o640)
    assert run_bootstrap(
        force_config, force=True, wizard=_wizard(_bootstrap_answers())
    ) == 0
    for path in (force_config, force_token, force_operator, force_target):
        assert (path.stat().st_mode & 0o777) == 0o640, path
    assert '"old"' in force_token.read_text()


def test_v2_renderers_canonicalize_durations_memory_and_enforce_inspect_caps():
    import dataclasses

    from compute_mcp.setup import render_inspect_block, render_v2_queue_block

    profile = QueueProfileAnswers(
        name="gpu",
        partition="gpu",
        account="acct",
        qos="normal",
        max_nodes=1,
        max_mem_per_node=" 64000M\n",
        max_time=" 00:30:00\n",
        default_time="\t00:10:00 ",
        limits_mem_per_node="2048M\n",
        default_environment="dev",
        environments=(QueueEnvironmentAnswers(name="dev", walltime="02:00:00\n"),),
        test=TestPolicyAnswers(
            partition="gpu",
            pairs=(("acct", "normal"),),
            max_mem_per_node="1024M\n",
            max_time=" 00:10:00\n",
        ),
    )
    text = render_v2_queue_block("rosi", profile)
    assert 'default-time = "00:10:00"' in text
    assert 'time = "00:30:00"' in text
    assert '# memory = "64000M"' in text
    assert 'mem-per-node = "2048M"' in text
    assert 'walltime = "02:00:00"' in text
    assert 'max-mem-per-node = "1024M"' in text
    assert 'max-time = "00:10:00"' in text
    parsed = tomllib.loads(text)
    queue = parsed["targets"]["rosi"]["queues"]["gpu"]
    assert queue["default-time"] == "00:10:00"
    assert queue["limits"]["time"] == "00:30:00"
    assert queue["limits"]["mem-per-node"] == "2048M"

    with pytest.raises(ConfigError):
        render_v2_queue_block(
            "rosi", dataclasses.replace(profile, default_time="00:10:00\x01")
        )
    with pytest.raises(ConfigError):
        render_v2_queue_block(
            "rosi", dataclasses.replace(profile, limits_mem_per_node="2048M\x01")
        )
    with pytest.raises(ConfigError):
        render_v2_queue_block(
            "rosi",
            dataclasses.replace(
                profile,
                environments=(
                    QueueEnvironmentAnswers(name="dev", walltime="02:00:00\x01"),
                ),
            ),
        )
    with pytest.raises(ConfigError):
        render_v2_queue_block(
            "rosi",
            dataclasses.replace(
                profile,
                test=TestPolicyAnswers(
                    partition="gpu", pairs=(("acct", "normal"),), max_time="00:10:00\x01"
                ),
            ),
        )

    assert "timeout-seconds = 120" in render_inspect_block(
        "rosi", ("partitions",), timeout_seconds=120
    )
    assert "max-output-bytes = 1048576" in render_inspect_block(
        "rosi", ("partitions",), max_output_bytes=1048576
    )
    with pytest.raises(ConfigError):
        render_inspect_block("rosi", ("partitions",), timeout_seconds=121)
    with pytest.raises(ConfigError):
        render_inspect_block("rosi", ("partitions",), max_output_bytes=1048577)


def test_inspect_operations_default_is_commented_opt_out():
    from compute_mcp.setup import render_inspect_block, render_v2_policy_snippet

    answers = _v2_target_answers()
    plain = TargetAnswers(
        **{**answers.__dict__, "inspect_operations": (), "discovery_fields": ()}
    )
    plain_text = render_target_file(plain, config_version=2)
    assert "opt out of node inspection" in plain_text
    snippet = render_v2_policy_snippet("rosi")
    assert 'operations = ["partitions", "jobs", "accounting", "diagnose", "nodes"]' in snippet
    assert 'omit "nodes" from an explicit list to opt out of node inspection' in snippet

    # Wizard default renders the default five operations commented out under
    # an active inspect table so the loader default applies.
    from compute_mcp.config import DEFAULT_INSPECT_OPERATIONS

    default_wizard = TargetAnswers(
        **{
            **answers.__dict__,
            "inspect_operations": DEFAULT_INSPECT_OPERATIONS,
            "inspect_operations_commented": True,
        }
    )
    rendered = render_target_file(default_wizard, config_version=2)
    parsed_raw = tomllib.loads(rendered)["targets"]["rosi"]["slurm"]["inspect"]
    assert "operations" not in parsed_raw
    assert parsed_raw["fields"] == [
        "partition-limits",
        "node-shapes",
        "gpu-types",
        "own-associations",
    ]
    assert (
        '# operations = ["partitions", "jobs", "accounting", "diagnose", "nodes"]'
        in rendered
    )
    assert 'omit "nodes" from an explicit list to opt out of node inspection' in rendered

    # Explicit operator-provided operations stay active.
    active_text = render_target_file(
        TargetAnswers(
            **{
                **answers.__dict__,
                "inspect_operations": ("partitions", "jobs", "accounting", "diagnose"),
            }
        ),
        config_version=2,
    )
    inspect_section = active_text.split("[targets.rosi.slurm.inspect]", 1)[1].split(
        "\n[", 1
    )[0]
    operations_line = next(
        line for line in inspect_section.splitlines() if line.startswith("operations =")
    )
    assert '"nodes"' not in operations_line

    block = render_inspect_block("rosi", ("partitions", "nodes"))
    parsed = tomllib.loads(block)["targets"]["rosi"]["slurm"]["inspect"]
    assert parsed["operations"] == ["partitions", "nodes"]


def test_nonrunnable_queue_target_omits_commented_inspect_block():
    from compute_mcp.setup import QueueProfileAnswers

    answers = _v2_target_answers()
    stub_only = TargetAnswers(
        **{
            **answers.__dict__,
            "inspect_operations": (),
            "discovery_fields": (),
            "default_queue": None,
            "shared_queue": None,
            "queue_profiles": (
                QueueProfileAnswers(name="stub", partition="stub", stub=True),
            ),
        }
    )
    rendered = render_target_block(stub_only, config_version=2)
    assert "[targets.rosi.slurm.inspect]" not in rendered
    assert "# [targets.rosi.slurm.inspect]" not in rendered


def test_v2_test_policy_site_default_and_json_pairs_validation():
    from compute_mcp.setup import render_v2_queue_block

    profile = QueueProfileAnswers(
        name="gpu",
        partition="gpu",
        account="acct",
        qos="normal",
        default_environment="dev",
        environments=(QueueEnvironmentAnswers(name="dev"),),
        test=TestPolicyAnswers(
            partition="gpu",
            pairs=(("@site-default", "normal"),),
            max_time="00:10:00",
        ),
    )
    text = render_v2_queue_block("rosi", profile)
    assert 'pairs = [{ account = "@site-default", qos = "normal" }]' in text
    parsed = tomllib.loads(text)
    assert parsed["targets"]["rosi"]["queues"]["gpu"]["test"]["pairs"] == [
        {"account": "@site-default", "qos": "normal"}
    ]

    accounts_text = render_v2_queue_block(
        "rosi",
        QueueProfileAnswers(
            name="gpu",
            partition="gpu",
            account="acct",
            qos="normal",
            default_environment="dev",
            environments=(QueueEnvironmentAnswers(name="dev"),),
            test=TestPolicyAnswers(
                partition="gpu",
                accounts=("@site-default",),
                qos=("normal",),
                max_time="00:10:00",
            ),
        ),
    )
    assert 'accounts = ["@site-default"]' in accounts_text

    stub = QueueProfileAnswers(
        name="stub",
        partition="stub",
        stub=True,
        test=TestPolicyAnswers(
            partition="stub",
            pairs=(("@site-default", "normal"),),
            max_time="00:10:00",
        ),
    )
    with pytest.raises(ConfigError, match="@site-default"):
        render_v2_queue_block("rosi", stub)
    stub_accounts = QueueProfileAnswers(
        name="stub",
        partition="stub",
        stub=True,
        test=TestPolicyAnswers(
            partition="stub",
            accounts=("@site-default",),
            qos=("normal",),
            max_time="00:10:00",
        ),
    )
    with pytest.raises(ConfigError, match="@site-default"):
        render_v2_queue_block("rosi", stub_accounts)

    json_pairs = QueueProfileAnswers(
        name="gpu",
        partition="gpu",
        account="acct",
        qos="normal",
        default_environment="dev",
        environments=(QueueEnvironmentAnswers(name="dev"),),
        test=TestPolicyAnswers(  # type: ignore[arg-type]
            partition="gpu",
            pairs=[["acct", "normal"]],
            max_time="00:10:00",
        ),
    )
    assert 'pairs = [{ account = "acct", qos = "normal" }]' in render_v2_queue_block(
        "rosi", json_pairs
    )
    dup_pairs = QueueProfileAnswers(
        name="gpu",
        partition="gpu",
        account="acct",
        qos="normal",
        default_environment="dev",
        environments=(QueueEnvironmentAnswers(name="dev"),),
        test=TestPolicyAnswers(  # type: ignore[arg-type]
            partition="gpu",
            pairs=[["acct", "normal"], ["acct", "normal"]],
            max_time="00:10:00",
        ),
    )
    with pytest.raises(ConfigError):
        render_v2_queue_block("rosi", dup_pairs)


def test_v2_resource_pool_partition_limits_never_exceed_pool_maximum():
    import dataclasses

    root = ResourcePoolAnswers(
        name="pool",
        max_active_jobs=4,
        max_total_nodes=8,
        max_total_gpus=4,
        max_total_cpus=64,
        max_total_memory="1024M",
    )
    valid = dataclasses.replace(
        root,
        partitions={
            "gpu": {
                "max-active-jobs": 4,
                "max-total-nodes": 8,
                "max-total-gpus": 0,
                "max-total-cpus": 64,
                "max-total-memory": "1024M",
            }
        },
    )
    parsed = tomllib.loads(render_resource_pool_block(valid))
    part = parsed["resource_pools"]["pool"]["partitions"]["gpu"]
    assert part["max-total-memory"] == "1024M"
    assert part["max-total-gpus"] == 0
    for limits in (
        {"max-active-jobs": 5},
        {"max-total-nodes": 9},
        {"max-total-gpus": 5},
        {"max-total-cpus": 65},
        {"max-total-memory": "2048M"},
    ):
        bad = dataclasses.replace(root, partitions={"gpu": limits})
        with pytest.raises(ConfigError):
            render_resource_pool_block(bad)


def test_v2_queue_explicit_node_limits_match_effective_node_shape():
    import dataclasses

    from compute_mcp.setup import render_v2_queue_block

    base = QueueProfileAnswers(
        name="gpu",
        partition="gpu",
        account="acct",
        qos="normal",
        default_environment="dev",
        environments=(QueueEnvironmentAnswers(name="dev"),),
        node_cpus=8,
        node_gpus=1,
        node_memory="4096M",
    )
    valid = dataclasses.replace(
        base,
        limits_gpus_per_node=1,
        limits_cpus_per_node=8,
        limits_mem_per_node="4096M",
    )
    parsed = tomllib.loads(render_v2_queue_block("rosi", valid))
    limits = parsed["targets"]["rosi"]["queues"]["gpu"]["limits"]
    assert limits["gpus-per-node"] == 1
    assert limits["cpus-per-node"] == 8
    assert limits["mem-per-node"] == "4096M"
    for extra in (
        {"limits_gpus_per_node": 2},
        {"limits_cpus_per_node": 9},
        {"limits_mem_per_node": "8192M"},
    ):
        with pytest.raises(ConfigError):
            render_v2_queue_block("rosi", dataclasses.replace(base, **extra))

    answers = _v2_target_answers()
    profile = answers.queue_profiles[0]
    bad_profile = dataclasses.replace(
        profile, limits_cpus_per_node=(answers.node_cpus or 0) + 1
    )
    with pytest.raises(ConfigError):
        render_target_block(
            dataclasses.replace(answers, queue_profiles=(bad_profile,))
        )
    good_profile = dataclasses.replace(
        profile, limits_cpus_per_node=answers.node_cpus
    )
    assert "cpus-per-node = 48" in render_target_block(
        dataclasses.replace(answers, queue_profiles=(good_profile,))
    )


def test_v2_queue_node_replacement_cannot_exceed_base_node():
    import dataclasses

    answers = _v2_target_answers()
    profile = answers.queue_profiles[0]
    valid = dataclasses.replace(
        profile,
        node_cpus=answers.node_cpus,
        node_gpus=answers.node_gpus,
        node_memory=answers.node_memory,
    )
    parsed = tomllib.loads(
        render_target_block(dataclasses.replace(answers, queue_profiles=(valid,)))
    )
    node = parsed["targets"]["rosi"]["queues"]["gpu-v100"]["node"]
    assert node["cpus"] == answers.node_cpus
    assert node["gpus"] == answers.node_gpus
    assert node["memory"] == answers.node_memory
    for extra in (
        {"node_cpus": (answers.node_cpus or 0) + 1},
        {"node_gpus": (answers.node_gpus or 0) + 1},
        {"node_memory": "300001M"},
    ):
        bad = dataclasses.replace(profile, **extra)
        with pytest.raises(ConfigError):
            render_target_block(
                dataclasses.replace(answers, queue_profiles=(bad,))
            )
