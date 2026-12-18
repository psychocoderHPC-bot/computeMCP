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

import re
import tomllib

import pytest

from compute_mcp.auth import hash_token
from compute_mcp.config import ConfigError, load_config
from compute_mcp.setup import (
    QueueProfileAnswers,
    ResourcePoolAnswers,
    TargetAnswers,
    TestPolicyAnswers,
    Wizard,
    WizardAbort,
    collect_target,
    render_client_grant_lines,
    render_client_grants_block,
    render_discovery_block,
    render_gateway_config,
    render_inspect_block,
    render_queue_profile_block,
    render_resource_pool_block,
    render_target_block,
    render_target_file,
    render_tests_block,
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
    )


def test_wizard_agent_only_bundle_round_trip(tmp_path, monkeypatch):
    monkeypatch.setattr("compute_mcp.setup.probe_ssh_alias", lambda alias: None)
    public = str(tmp_path / "container.pub")
    answers = collect_target(_wizard([
        "login", "tunnel", "login", "tester", "-", public, "",
        "", "n", "n",  # fingerprint, interactive auth, auto-connect
        "y", "docker", str(tmp_path / "storage"), "ubuntu:24.04", "",
        "y", "", "n",  # provision, environment, Slurm
    ]), set())
    assert answers.client_key == ""
    config, _ = _write_and_load(tmp_path, answers)
    target = config.targets["login"]
    assert target.agent_path == "SSH_AUTH_SOCK"
    assert target.client_public_key == public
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
        client_targets=("*",),
        client_label=None,
        token_file=str(tokens),
        include=[target_relative_path("rosi")],
    )
    config_path = tmp_path / "config.toml"
    config_path.write_text(text)
    cfg = load_config(config_path)
    t = cfg.targets["rosi"]
    assert t.node.cpus == 24
    assert t.node.gpus == 4
    assert t.container.runtime == "apptainer"
    assert t.container.gpus == ("nvidia", "amd")
    assert t.bundle.source == "computemcp-container"
    assert t.allocation.single_node == "gpu-proportional"
    assert t.slurm.sbatch.account == "proj"
    assert cfg.clients["alpaka"].allow_all is True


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
    v1_default = render_gateway_config(
        **base, client_targets=("*",)
    )
    assert "admin = false" in v1_default
    assert "admin = true" not in v1_default
    v1_text = tmp_path / "v1.toml"
    v1_text.write_text(render_gateway_config(**base, client_targets=("*",), client_admin=True))
    cfg = load_config(v1_text, token_file=str(token_path))
    assert cfg.clients["alpaka"].allow_all is True
    assert cfg.clients["alpaka"].admin is True
    v1_explicit_false = tmp_path / "v1-false.toml"
    v1_explicit_false.write_text(v1_default)
    cfg_false = load_config(v1_explicit_false, token_file=str(token_path))
    assert cfg_false.clients["alpaka"].allow_all is True
    assert cfg_false.clients["alpaka"].admin is False
    assert cfg_false.clients["alpaka"].may_access("anything") is True
    v2_text = tmp_path / "v2.toml"
    v2_text.write_text(
        render_gateway_config(
            **base, client_targets=(), config_version=2,
            client_access={}, client_admin=True,
        )
    )
    v2_cfg = load_config(v2_text, token_file=str(token_path))
    assert v2_cfg.clients["alpaka"].admin is True
    assert v2_cfg.clients["alpaka"].allow_all is False
    v2_default = tmp_path / "v2-default.toml"
    v2_default.write_text(
        render_gateway_config(
            **base, client_targets=(), config_version=2, client_access={}
        )
    )
    assert load_config(v2_default, token_file=str(token_path)).clients["alpaka"].admin is False
    with pytest.raises(ConfigError):
        render_gateway_config(**base, client_targets=("*",), client_admin="true")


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
        client_targets=("*",),
        client_label=None,
        token_file=str(token_path),
        include=[target_relative_path(answers.name)],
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


def test_slurm_target_commented_defaults_include_mappings():
    block = render_target_block(_full_target())
    assert "# [targets.rosi.node]" not in block  # active node values exist
    assert "# default-gpus = 1" in block
    assert "# default-cpus = 4" in block
    assert "# [targets.rosi.slurm.sbatch-map]" in block
    assert '# gpus-per-node = "gres"' in block
    assert '# nodes = "nodes"' in block
    assert '# cpus-per-node = "cpus-per-task"' in block
    assert '# memory-per-node = "mem"' in block
    assert '# exclusive = "exclusive"' in block
    assert "# [targets.rosi.slurm.srun-map]" in block
    minimal = render_target_block(
        TargetAnswers(
            name="rosi",
            ssh_targets=("rosi",),
            user="agent",
            client_key="/k",
            bundle=True,
            use_slurm=True,
            container_runtime="apptainer",
            container_storage_root="$HOME/computemcp",
        )
    )
    assert '# account = ""' in minimal
    assert "[targets.rosi.node]" in minimal
    assert "# cpus = 24" in minimal
    assert '# memory = "378000M"' in minimal
    assert '# single-node = "gpu-proportional"' in minimal
    assert '# multi-node = "full"' in minimal
    assert "# max-nodes = 4" in minimal
    assert "# time = \"02:00:00\"" in minimal
    assert '# cpu-bind = "none"' in minimal


def test_slurm_commented_defaults_load_when_uncommented():
    for answers in (_full_target(), TargetAnswers(
        name="rosi",
        ssh_targets=("rosi",),
        user="agent",
        client_key="/k",
        bundle=True,
        use_slurm=True,
        container_runtime="apptainer",
        container_storage_root="$HOME/computemcp",
    )):
        block = render_target_block(answers)
        lines = block.splitlines()
        out = []
        uncomment_next = False
        for line in lines:
            if line.strip() == f"# [targets.{answers.name}.slurm.sbatch-map]":
                out.append(line[2:])
                uncomment_next = True
                continue
            if uncomment_next:
                if line.startswith("# "):
                    out.append(line[2:])
                    continue
                uncomment_next = False
            out.append(line)
        candidate = "\n".join(out) + "\n"
        parsed = tomllib.loads(candidate)
        mapping = parsed["targets"][answers.name]["slurm"]["sbatch-map"]
        assert mapping == {
            "gpus-per-node": "gres",
            "nodes": "nodes",
            "cpus-per-node": "cpus-per-task",
            "memory-per-node": "mem",
            "exclusive": "exclusive",
        }
        # Validate through the real loader.
        from compute_mcp.config import parse_config

        raw = tomllib.loads(candidate)
        # parse_config takes a full gateway config; wrap target with a client.
        raw["clients"] = {"ci": {"token": "secret", "targets": [answers.name]}}
        cfg = parse_config(raw)
        assert cfg.targets[answers.name].slurm.sbatch.mapping == mapping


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
            container_storage_root="$HOME/computemcp",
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
            container_storage_root="$HOME/computemcp",
            bundle=True,
        ),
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
        # (f) full Slurm target (node, allocation, sbatch, srun)
        TargetAnswers(
            name="rosi",
            ssh_targets=("rosi",),
            user="agent",
            client_key="/home/u/.ssh/k",
            host_key_sha256="SHA256:" + "a" * 40,
            auto_connect=False,
            container_runtime="apptainer",
            container_storage_root="$HOME/computemcp",
            bundle=True,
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
        ),
    ]


def _target_option_lines(text):
    """Commented option lines of a rendered target, counting occurrences.

    A prose comment line (file prologue, inline notes) is not ``# key = value``
    and is skipped; an option line uncommented from within the file that
    defines it belongs to the table open at its position, so each table key is
    only exercised once.
    """
    lines: list[tuple[str, tuple[str, str]]] = []
    table = ""
    seen: set[tuple[str, str]] = set()
    for line in text.splitlines():
        if line.startswith("# "):
            body = line[2:]
            key, sep, _value = body.partition(" = ")
            if sep and re.fullmatch(r"[A-Za-z][A-Za-z0-9_-]*", key):
                if (table, key) not in seen:
                    seen.add((table, key))
                    lines.append((line, (table, key)))
        elif line.startswith("[") and line.endswith("]"):
            table = line[1:-1]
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
                client_targets=("*",),
                client_label=None,
                token_file=str(token_path),
                include=[target_relative_path(answers.name)],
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
        for line in _main_config_option_lines(main_text):
            exercised += 1
            variant = main_text.replace(line, line[2:], 1)
            config_path.write_text(variant)
            try:
                load_config(config_path)
            except ConfigError as exc:
                failures.append(
                    f"main config ({answers.name}): {line!r}\n"
                    f"    {_classify(exc) if _looks_like_toml_error(exc) else 'rejected: ' + str(exc)}"
                )
            finally:
                config_path.write_text(main_text)
        # Target file: every table-scoped option line exactly once.
        original_text = target_path.read_text()
        for line, where in _target_option_lines(original_text):
            exercised += 1
            variant = original_text.replace(line, line[2:], 1)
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
            client_id="alpaka", client_targets=("*",), client_label=None,
            token_file=str(token_path),
            include=[target_relative_path("rosi")],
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
    assert '# host-home = "$HOME/computemcp/rosi/home"' in block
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
    assert f'# host-home = "$HOME/computemcp/hal/home"' in docker_block
    assert f'# host-home = "$HOME/computemcp/hal/home"' in apptainer_block
    assert '# route_host_key_sha256 = "SHA256:REPLACE_WITH_FINGERPRINT"' in docker_block
    assert '# route_host_key_sha256 = "SHA256:REPLACE_WITH_FINGERPRINT"' in apptainer_block
    assert '# container_user = "ubuntu"' in docker_block
    assert '# container_user = "ubuntu"' in apptainer_block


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
        "127.0.0.1", "2222", "y",              # server + enrollment
        "y",                                   # set up a target
        "rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k",
        "SHA256:" + "a" * 40,                  # fingerprint pins verification
        "ssh-ed25519",                         # host-key algorithms
        "n",                                   # no 2FA
        "y",                                   # auto-connect on gateway start
        "y", "apptainer", "/scratch/u/computemcp", "docker://ubuntu:24.04", "nvidia",
        "y",                                   # build/start the container? yes
        "",                                    # pre-provision environment (none)
        "y",                                   # behind a Slurm scheduler? yes
        job_transport,                         # job transport (direct default)
        "y",                                   # slurm description
        "24", "4", "378000M", "gpu-proportional", "exclusive", "4", "gpu", "02:00:00", "proj", "none",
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
    assert cfg.clients["admin"].allow_all
    assert cfg.clients["admin"].admin is True
    assert "admin = true" in config_path.read_text()


def test_bootstrap_writes_slurm_account(tmp_path):
    config_path = tmp_path / "config.toml"
    run_bootstrap(config_path, wizard=_wizard(_bootstrap_answers()))
    target_path = tmp_path / "systems" / "rosi.toml"
    text = target_path.read_text()
    assert 'account = "proj"' in text
    cfg = load_config(config_path)
    assert cfg.targets["rosi"].slurm.sbatch.account == "proj"
    # The wizard's default job transport is direct and omits the active key.
    assert cfg.targets["rosi"].job_transport == "direct"
    active = [line for line in text.splitlines() if not line.startswith("#")]
    assert "job_transport = " not in "\n".join(active)
    assert '# job_transport = "direct"' in text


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
    active = [line for line in text.splitlines() if not line.startswith("#")]
    assert "account" not in "\n".join(active)
    assert '# account = ""' in text
    assert "[targets.rosi.slurm.sbatch]" in text
    cfg = load_config(config_path)
    assert cfg.targets["rosi"].slurm.sbatch.account is None


def test_bootstrap_enables_enrollment_by_default(tmp_path):
    config_path = tmp_path / "config.toml"
    run_bootstrap(config_path, wizard=_wizard(_bootstrap_answers()))
    cfg = load_config(config_path)
    assert cfg.server.allow_enrollment is True
    assert "allow_enrollment = true" in config_path.read_text()


def test_bootstrap_can_disable_enrollment(tmp_path):
    answers = list(_bootstrap_answers())
    answers[2] = "n"  # enrollment off
    config_path = tmp_path / "config.toml"
    run_bootstrap(config_path, wizard=_wizard(answers))
    cfg = load_config(config_path)
    assert cfg.server.allow_enrollment is False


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
        wizard=_wizard(["hal", "direct", "10.0.0.9", "2222", "agent", "", "n", "y", "n"]),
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
        wizard=_wizard(["hal", "direct", "10.0.0.9", "2222", "agent", "", "n", "y", "n"]),
    )
    # Second attempt reuses the name; the validator re-asks, so supply it twice.
    before = config_path.read_text()
    with pytest.raises(AssertionError):
        # The validator rejects the duplicate and asks again; our finite input
        # runs out, proving the duplicate was refused rather than accepted.
        run_add_target(
            config_path,
            wizard=_wizard(["hal", "hal", "direct", "h", "2222", "agent", "", "n", "y", "n", "n"]),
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
            wizard=_wizard(["hal", "direct", "10.0.0.9", "2222", "agent", "", "n", "y", "n"]),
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
        ["hal", "hal2", "direct", "h", "2222", "agent", "", "n", "y", "n", "n", "n", "n"]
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
            "n", "y", "n", "n", "n",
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

def test_validate_remote_path_accepts_home_and_absolute():
    from compute_mcp.setup import _validate_remote_path

    assert _validate_remote_path("/scratch/x") is None
    assert _validate_remote_path("$HOME/computemcp") is None
    assert _validate_remote_path("~/computemcp") is None
    assert _validate_remote_path("relative/path") is not None


def test_collect_target_blank_fingerprint_disables_verification():
    from compute_mcp.setup import collect_target

    # name, transport, aliases, user, key, blank fingerprint, 2FA, auto-connect,
    # container n, bundle n
    w = _wizard(
        ["rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k", "", "n", "y", "n", "n"]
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
        ["rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k", answer, "n", "y", "n", "n"]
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
            client_targets=("*",),
            client_label=None,
            token_file=str(token_path),
            include=[target_relative_path(answers.name)],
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
            "SHA256:" + "a" * 40, "ssh-ed25519,rsa-sha2-512", "n", "y", "n", "n",
        ]
    )
    answers = collect_target(w, set())
    assert answers.host_key_check == "on"
    assert answers.host_key_algorithms == ("ssh-ed25519", "rsa-sha2-512")


def test_collect_target_empty_user_is_omitted():
    from compute_mcp.setup import collect_target

    # "-" asks for no explicit user: the SSH config or local account decides.
    w = _wizard(
        ["rosi", "tunnel", "rosi", "-", "/home/u/.ssh/k", "", "n", "y", "n", "n"]
    )
    answers = collect_target(w, set())
    assert answers.user == ""
    block = render_target_block(answers)
    active = [line for line in block.splitlines() if not line.startswith("#")]
    assert "user = " not in "\n".join(active)


def test_no_slurm_question_without_bundle():
    from compute_mcp.setup import collect_target

    # container yes, provision no -> no bundle, no Slurm questions; the wizard
    # must not ask for them, so the answer list ends right after the container
    # answers.
    w = _wizard(
        [
            "rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k", "", "n",
            "y",  # auto-connect on gateway start
            "y", "apptainer", "$HOME/computemcp", "docker://ubuntu:24.04", "",
            "n",  # build/start the container? no
        ]
    )
    answers = collect_target(w, set())
    assert answers.bundle is False
    assert answers.node_cpus is None
    assert answers.container_storage_root == "$HOME/computemcp"


def test_wizard_container_target_without_slurm_gets_bundle():
    from compute_mcp.setup import collect_target

    # A plain Docker host: container yes, provision yes, slurm no.  The bundle
    # block must be written (the generic provisioner) and the container block
    # too, with no node/allocation/slurm block.
    w = _wizard(
        [
            "hal", "tunnel", "hal", "agent", "/home/u/.ssh/k", "", "n",
            "y",  # auto-connect on gateway start
            "y", "docker", "$HOME/computemcp", "ubuntu:24.04", "nvidia",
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
            "y", "apptainer", "$HOME/computemcp", "docker://ubuntu:24.04", "",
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
        ["plain", "tunnel", "plain", "agent", "/home/u/.ssh/k", "", "n", "n", "n"]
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
            "y", "apptainer", "$HOME/computemcp", "docker://ubuntu:24.04", "",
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
        "y", "apptainer", "$HOME/computemcp", "docker://ubuntu:24.04", "",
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
        )
    )
    write_target_file(toml_dir, answers)
    return load_config(config_path), toml_dir / "systems" / f"{answers.name}.toml"


def test_wizard_auto_connect_yes_renders_and_loads_true(tmp_path):
    from compute_mcp.setup import collect_target

    # name, transport, aliases, user, key, blank fingerprint, 2FA no,
    # auto-connect yes, container no
    w = _wizard(
        ["rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k", "", "n", "y", "n"]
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
        ["rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k", "", "n", "n", "n"]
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
        ["rosi", "tunnel", "rosi", "agent", "/home/u/.ssh/k", "", "y", "n"]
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
            "y", "apptainer", "$HOME/computemcp", "docker://ubuntu:24.04", "",
            "n",  # build/start the container? no
        ]
    )
    answers = collect_target(w, set())
    assert answers.interactive_auth is True
    assert answers.auto_connect is False
    assert answers.container_runtime == "apptainer"
    assert "auto_connect = true" not in render_target_block(answers)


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


# ---------------------------------------------------------------------------
# Managed Slurm policy snippets and wizard grant safety (C01/C02/C03)
# ---------------------------------------------------------------------------

def _managed_target_answers():
    return TargetAnswers(
        name="rosi",
        ssh_targets=("rosi",),
        user="agent",
        client_key="/home/u/.ssh/k",
        host_key_sha256="SHA256:" + "a" * 40,
        auto_connect=False,
        container_runtime="apptainer",
        container_storage_root="$HOME/computemcp",
        bundle=True,
        use_slurm=True,
        node_cpus=96,
        node_gpus=4,
        node_memory="256000M",
        allocation_single="gpu-proportional",
        allocation_multi="full",
        allocation_max_nodes=2,
        sbatch_partition="gpu",
        sbatch_time="01:00:00",
        sbatch_account="proj",
        srun_cpu_bind="none",
        cluster_id="rosi-cluster",
        resource_pool="rosi-site",
        default_queue="short",
        shared_queue="short",
        shared_create=True,
        queue_profiles=(
            QueueProfileAnswers(
                name="short",
                partition="gpu-debug",
                account="proj",
                qos="debug",
                max_nodes=1,
                max_gpus_per_node=1,
                max_cpus_per_node=24,
                max_mem_per_node="64000M",
                max_time="00:30:00",
                default_time="00:10:00",
            ),
            QueueProfileAnswers(
                name="long",
                partition="gpu",
                account="proj",
                qos="normal",
                max_nodes=2,
                max_gpus_per_node=4,
                max_cpus_per_node=96,
                max_mem_per_node="256000M",
                max_time="08:00:00",
                default_time="01:00:00",
            ),
        ),
        inspect_operations=("partitions", "jobs"),
        inspect_timeout_seconds=10,
        inspect_max_output_bytes=262144,
        inspect_cache_seconds=30,
        discovery_partitions=("gpu-debug", "gpu-long"),
        discovery_fields=("node-shapes", "own-associations"),
        test_policies=(
            TestPolicyAnswers(
                partition="gpu-long",
                pairs=(("proj", "normal"),),
                max_nodes=1,
                max_gpus_per_node=4,
                max_cpus_per_node=96,
                max_mem_per_node="256000M",
                max_time="01:00:00",
            ),
        ),
    )


def _managed_grants():
    return {
        "allowed_queues": {"rosi": ["short", "long"]},
        "queue_limits": {"rosi": {"short": 1, "long": 1}},
        "slurm_discovery": {"rosi": ["gpu-debug", "gpu-long"]},
        "slurm_tests": {"rosi": ["gpu-long"]},
        "shared_create": {"rosi": True},
        "resource_limits": {"rosi-site": {"max-active-jobs": 2}},
    }


def _uncomment_from(lines, prefix):
    index = next(i for i, line in enumerate(lines) if line.startswith(prefix))
    out = []
    for line in lines[index:]:
        if line.startswith("# "):
            out.append(line[2:])
        elif line == "#":
            out.append("")
    return out


def test_c02_wizard_policy_snippets_use_documented_schema_and_comments_only(tmp_path):
    block = render_target_block(_full_target())
    for expected in (
        "# [targets.rosi.slurm]",
        '# resource-pool = "rosi-site"',
        '# default-queue = "short"',
        '# shared-queue = "short"',
        "# shared-create = false",
        "# [targets.rosi.slurm.inspect]",
        "# [targets.rosi.slurm.discovery]",
        "# [targets.rosi.slurm.queues.short]",
        "# [targets.rosi.slurm.tests.gpu-debug]",
    ):
        assert expected in block
    # Active parsed block keeps exact legacy behavior: no new policy keys.
    parsed = tomllib.loads(block)
    slurm = parsed["targets"]["rosi"]["slurm"]
    assert set(slurm) == {"sbatch", "srun"}
    assert "cluster_id" not in parsed["targets"]["rosi"]

    token_path = tmp_path / "tokens.toml"
    token_path.write_text('[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n')
    main = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=True,
        client_id="alpaka",
        client_targets=("*",),
        client_label=None,
        token_file=str(token_path),
    )
    for expected in (
        "# allowed_queues = {}",
        "# queue_limits = {}",
        "# slurm_discovery = {}",
        "# slurm_tests = {}",
        "# shared_create = {}",
        "# resource_limits = {}",
        "# [resource_pools.rosi-site]",
        "# max-active-jobs = 8",
    ):
        assert expected in main
    parsed_main = tomllib.loads(main)
    client = parsed_main["clients"]["alpaka"]
    for key in (
        "allowed_queues",
        "queue_limits",
        "slurm_discovery",
        "slurm_tests",
        "shared_create",
        "resource_limits",
    ):
        assert key not in client
    assert "resource_pools" not in parsed_main
    # No plaintext token or secret value is rendered.
    assert "token =" not in main
    assert "super-secret-token" not in main
    assert "super-secret-token" not in block


def test_c02_wizard_commented_policy_snippet_uncomments_as_valid_config(tmp_path):
    answers = _full_target()
    block = render_target_block(answers)
    lines = block.splitlines()
    snippet = _uncomment_from(lines, "# [targets.rosi.slurm]")
    index = next(i for i, line in enumerate(lines) if line.startswith("# [targets.rosi.slurm]"))
    target_text = "\n".join(lines[:index] + snippet) + "\n"

    token_path = tmp_path / "tokens.toml"
    token_path.write_text('[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n')
    main_lines = render_gateway_config(
        listen="127.0.0.1",
        port=2222,
        allow_enrollment=False,
        client_id="alpaka",
        client_targets=("*",),
        client_label=None,
        token_file=str(token_path),
        include=[target_relative_path("rosi")],
    ).splitlines()
    pool_index = next(
        i for i, line in enumerate(main_lines) if line.startswith("# [resource_pools.rosi-site]")
    )
    pool_lines = []
    for line in main_lines[pool_index:]:
        if line.startswith("# "):
            pool_lines.append(line[2:])
        elif line == "#":
            pool_lines.append("")
    main_text = "\n".join(main_lines[:pool_index] + pool_lines) + "\n"

    (tmp_path / "systems").mkdir()
    (tmp_path / "systems" / "rosi.toml").write_text(target_text)
    config_path = tmp_path / "config.toml"
    config_path.write_text(main_text)
    cfg = load_config(config_path, token_file=str(token_path))
    target = cfg.targets["rosi"]
    assert target.slurm_policy is not None
    assert target.slurm_policy.resource_pool == "rosi-site"
    assert target.slurm_policy.default_queue == "short"
    assert "rosi-site" in cfg.resource_pools
    assert set(target.slurm_policy.queues) == {"short"}
    assert "gpu-debug" in target.slurm_policy.tests
    assert target.slurm_policy.discovery is not None
    # Commented client grant defaults stayed comments: no implicit grants.
    assert cfg.clients["alpaka"].slurm_policy.allowed_queues == {}
    assert cfg.policy_snapshot.capabilities("alpaka", "rosi").queue_profiles == {}


def test_c02_wizard_active_policy_only_when_operator_supplies_and_exact_grants(tmp_path):
    answers = _managed_target_answers()
    write_target_file(tmp_path, answers)
    token_path = tmp_path / "tokens.toml"
    token_path.write_text('[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n')
    grants = _managed_grants()
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        render_gateway_config(
            listen="127.0.0.1",
            port=2222,
            allow_enrollment=False,
            client_id="alpaka",
            client_targets=("rosi",),
            client_label=None,
            token_file=str(token_path),
            include=[target_relative_path("rosi")],
            client_grants=grants,
            resource_pools=[ResourcePoolAnswers(name="rosi-site")],
        )
    )
    cfg = load_config(config_path, token_file=str(token_path))
    policy = cfg.clients["alpaka"].slurm_policy
    assert policy.allowed_queues == {"rosi": frozenset({"short", "long"})}
    assert policy.queue_limits == {"rosi": {"short": 1, "long": 1}}
    assert policy.slurm_discovery == {
        "rosi": frozenset({"gpu-debug", "gpu-long"})
    }
    assert policy.slurm_tests == {"rosi": frozenset({"gpu-long"})}
    assert policy.shared_create == {"rosi": True}
    assert policy.resource_limits == {
        "rosi-site": {"max-active-jobs": 2}
    }
    target = cfg.targets["rosi"]
    assert target.slurm_policy is not None
    assert set(target.slurm_policy.queues) == {"short", "long"}
    assert target.slurm_policy.shared_queue == "short"
    assert target.slurm_policy.shared_create_default is True
    caps = cfg.policy_snapshot.capabilities("alpaka", "rosi")
    assert set(caps.queue_profiles) == {"short", "long"}
    assert caps.shared_create is True
    assert caps.scheduler_test is True
    # Rendering the same file without operator grants stays legacy and grants
    # nothing (comments only).
    plain_path = tmp_path / "plain.toml"
    plain_path.write_text(
        render_gateway_config(
            listen="127.0.0.1",
            port=2222,
            allow_enrollment=False,
            client_id="alpaka",
            client_targets=("rosi",),
            client_label=None,
            token_file=str(token_path),
            include=[target_relative_path("rosi")],
            resource_pools=[ResourcePoolAnswers(name="rosi-site")],
        )
    )
    plain = load_config(plain_path, token_file=str(token_path))
    assert plain.clients["alpaka"].slurm_policy.allowed_queues == {}
    assert plain.clients["alpaka"].slurm_policy.shared_create == {}
    assert plain.clients["alpaka"].slurm_policy.resource_limits == {}


def test_c02_wizard_bootstrap_legacy_config_keeps_comments_only_policy(tmp_path):
    config_path = tmp_path / "config.toml"
    run_bootstrap(config_path, wizard=_wizard(_bootstrap_answers()))
    cfg = load_config(config_path)
    target = cfg.targets["rosi"]
    assert target.slurm_policy is None
    assert cfg.clients["admin"].slurm_policy.allowed_queues == {}
    target_text = (tmp_path / "systems" / "rosi.toml").read_text()
    assert "# [targets.rosi.slurm.queues.short]" in target_text
    assert "# [resource_pools.rosi-site]" in config_path.read_text()
    # Only the hashed token exists; the operator plaintext never enters config.
    assert "token =" not in config_path.read_text()
    tokens_text = (tmp_path / "tokens.toml").read_text()
    assert "sha256:" in tokens_text


def test_render_policy_blocks_roundtrip_and_validate(tmp_path):
    pool = ResourcePoolAnswers(
        name="rosi-site",
        partitions={"gpu": {"max-active-jobs": 3, "max-total-gpus": 16}},
    )
    block = "\n".join(
        [
            render_resource_pool_block(pool),
            render_queue_profile_block(
                "rosi",
                QueueProfileAnswers(
                    name="short",
                    partition="gpu-debug",
                    account="proj",
                    qos="debug",
                ),
            ),
            render_inspect_block("rosi", ("partitions", "accounting")),
            render_discovery_block(
                "rosi", ["gpu-debug", "gpu-long"], ["node-shapes"]
            ),
            render_tests_block(
                "rosi",
                TestPolicyAnswers(
                    partition="gpu-long", accounts=("proj-a",), qos=("normal",)
                ),
            ),
        ]
    )
    parsed = tomllib.loads(block)
    assert parsed["resource_pools"]["rosi-site"]["max-total-gpus"] == 32
    assert parsed["targets"]["rosi"]["slurm"]["queues"]["short"]["partition"] == "gpu-debug"
    assert parsed["targets"]["rosi"]["slurm"]["inspect"]["operations"] == [
        "partitions",
        "accounting",
    ]
    assert parsed["targets"]["rosi"]["slurm"]["discovery"]["fields"] == [
        "node-shapes"
    ]
    assert parsed["targets"]["rosi"]["slurm"]["tests"]["gpu-long"]["accounts"] == [
        "proj-a"
    ]
    # Standalone client grant helper uses documented inline table names.
    lines = render_client_grant_lines(
        "alpaka",
        allowed_queues={"rosi": ["short"]},
        shared_create={"rosi": False},
    )
    assert lines == [
        'allowed_queues = { "rosi" = ["short"] }',
        'shared_create = { "rosi" = false }',
    ]
    assert "allowed_queues = { \"rosi\" = [\"short\"] }" in render_client_grants_block(
        "alpaka", allowed_queues={"rosi": ["short"]}
    )


def test_c03_wizard_policy_renderers_fail_closed_on_invalid_values():
    with pytest.raises(ConfigError):
        render_queue_profile_block(
            "rosi",
            QueueProfileAnswers(
                name="short",
                partition="gpu",
                account="proj",
                use_site_account=True,
            ),
        )
    with pytest.raises(ConfigError):
        render_queue_profile_block(
            "rosi",
            QueueProfileAnswers(
                name="short",
                partition="gpu",
                account="proj",
                qos="debug",
                max_time="00:10:00",
                default_time="00:30:00",
            ),
        )
    with pytest.raises(ConfigError):
        render_queue_profile_block(
            "rosi",
            QueueProfileAnswers(name="bad name", partition="gpu", account="p", qos="q"),
        )
    with pytest.raises(ConfigError):
        render_inspect_block("rosi", ["shell"])
    with pytest.raises(ConfigError):
        render_inspect_block("rosi", ["jobs", "jobs"])
    with pytest.raises(ConfigError):
        render_discovery_block("rosi", [], ["node-shapes"])
    with pytest.raises(ConfigError):
        render_discovery_block("rosi", ["@all-visible", "gpu"], ["node-shapes"])
    with pytest.raises(ConfigError):
        render_discovery_block("rosi", ["gpu"], ["not-a-field"])
    with pytest.raises(ConfigError):
        render_tests_block(
            "rosi",
            TestPolicyAnswers(
                partition="gpu",
                pairs=(("proj", "normal"),),
                accounts=("proj",),
                qos=("normal",),
            ),
        )
    with pytest.raises(ConfigError):
        render_resource_pool_block(
            ResourcePoolAnswers(name="pool", partitions={"gpu": {"unknown": 1}})
        )
    with pytest.raises(ConfigError):
        render_resource_pool_block(
            ResourcePoolAnswers(name="pool", max_total_memory="1.5M")
        )
    with pytest.raises(ConfigError):
        render_gateway_config(
            listen="127.0.0.1",
            port=2222,
            allow_enrollment=False,
            client_id="alpaka",
            client_targets=(),
            client_label=None,
            token_file=None,
            client_grants={"unknown_grant": {}},
        )
    with pytest.raises(ConfigError):
        render_gateway_config(
            listen="127.0.0.1",
            port=2222,
            allow_enrollment=False,
            client_id="alpaka",
            client_targets=(),
            client_label=None,
            token_file=None,
            client_grants={"shared_create": {"rosi": "yes"}},
        )


def test_c02_add_target_preserves_existing_grants_and_policy(tmp_path):
    answers = _managed_target_answers()
    write_target_file(tmp_path, answers)
    token_path = tmp_path / "tokens.toml"
    token_path.write_text('[tokens]\n"alpaka" = "sha256:' + "a" * 64 + '"\n')
    config_path = tmp_path / "config.toml"
    config_path.write_text(
        render_gateway_config(
            listen="127.0.0.1",
            port=2222,
            allow_enrollment=False,
            client_id="alpaka",
            client_targets=("rosi",),
            client_label=None,
            token_file=str(token_path),
            include=[target_relative_path("rosi")],
            client_grants=_managed_grants(),
            resource_pools=[ResourcePoolAnswers(name="rosi-site")],
        )
    )
    before = load_config(config_path, token_file=str(token_path))
    before_grants = before.clients["alpaka"].slurm_policy
    before_policy = before.targets["rosi"].slurm_policy

    rc = run_add_target(
        config_path,
        wizard=_wizard(
            ["hal", "direct", "10.0.0.9", "2222", "agent", "", "n", "y", "n"]
        ),
    )
    assert rc == 0
    after = load_config(config_path, token_file=str(token_path))
    assert set(after.targets) == {"rosi", "hal"}
    assert after.clients["alpaka"].slurm_policy == before_grants
    assert after.targets["rosi"].slurm_policy == before_policy
    assert after.clients["alpaka"].slurm_policy.allowed_queues["rosi"] == frozenset(
        {"short", "long"}
    )
    assert after.clients["alpaka"].slurm_policy.resource_limits == {
        "rosi-site": {"max-active-jobs": 2}
    }


# ---------------------------------------------------------------------------
# Config v2 renderers, comments-only defaults, wizard add-target (QE01/QE04/QE22/QE23)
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


def test_qe23_v2_wizard_renderers_roundtrip_exact_grants_and_no_secrets(tmp_path):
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


def test_qe23_v2_wizard_renderers_fail_closed_on_invalid_and_mixed_values(tmp_path):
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
        QueueEnvironmentAnswers(name="dev", root_mode="clean"),
        QueueEnvironmentAnswers(
            name="dev",
            root_mode="clean",
            clean_image="/ok.sif",
            image_digest="sha256:" + "0" * 64,
            image="docker://ubuntu:24.04",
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
            TargetAnswers(**{**answers.__dict__, "shared_create": True})
        )
    with pytest.raises(ConfigError):
        render_target_block(
            TargetAnswers(
                **{**answers.__dict__, "discovery_partitions": ("gpu",)}
            )
        )
    with pytest.raises(ConfigError):
        render_target_block(
            TargetAnswers(
                **{
                    **answers.__dict__,
                    "test_policies": (
                        TestPolicyAnswers(
                            partition="gpu", pairs=(("proj", "normal"),)
                        ),
                    ),
                }
            )
        )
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
    assert "config-version" not in snippet
    assert "host_key_sha256" not in snippet
    assert "token" not in snippet


def test_qe22_v2_comments_only_defaults_load_and_uncomment_as_valid_config(tmp_path):
    answers = _full_target()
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


def test_qe23_v2_add_target_detects_config_version_and_preserves_grants(tmp_path):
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
    assert main_text.count("config-version = 2") == 1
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


def test_qe04_v2_effective_rights_unknown_principal_and_legacy_render_preserved(tmp_path):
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
    # Legacy v1 rendering stays untouched: no config-version and legacy snippet
    # keys remain comments-only.
    legacy = render_target_file(_full_target())
    assert "config-version" not in legacy
    assert "# [targets.rosi.slurm.queues.short]" in legacy
    assert "# [targets.rosi.slurm.discovery]" in legacy
    parsed_legacy = tomllib.loads(legacy)
    assert "queues" not in parsed_legacy["targets"]["rosi"]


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
    assert "[presets" not in plain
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


def test_presets_setup_renderer_rejects_v1_malformed_and_unsupported_inputs(tmp_path):
    from compute_mcp.setup import render_v2_access_block

    base = _preset_render_base(tmp_path)
    v1 = dict(**base, client_targets=("*",))
    valid_definition = {"rosi-short": {"target": "rosi"}}
    with pytest.raises(ConfigError, match="config_version=2"):
        render_gateway_config(**v1, preset_definitions=valid_definition)
    with pytest.raises(ConfigError, match="config_version=2"):
        render_gateway_config(**v1, client_presets={"rosi-short": {"max-jobs": 1}})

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
    assert "[presets" not in text
    assert "--preset" not in text
    cfg = load_config(config_path)
    assert cfg.config_version == 2
    assert getattr(cfg, "preset_definitions", {}) == {}
    assert all(
        getattr(client, "preset_grants", {}) == {}
        for client in cfg.clients.values()
    )
