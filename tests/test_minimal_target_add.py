# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Minimal inspection-only target-add and multi-command wizard tests.

Covers command-list parsing/prompt guidance, the inspection-only target
collector and renderer, container-less discovery-only stub loading and policy
conditions, explicit grants/no implicit ACL, route-only bundle deployment and
the draft unresolved container marker.  Everything is offline.
"""

from __future__ import annotations

import copy
import dataclasses
import json
import os
import re
import tomllib
from pathlib import Path

import pytest

import compute_mcp.control as control_mod
import compute_mcp.setup as setup_mod
from compute_mcp.bundle import resolve_deploy_dir
from compute_mcp.config import (
    BundleConfig,
    ConfigError,
    TargetConfig,
    TransportConfig,
    load_config,
    parse_config,
)
from compute_mcp.control import build_parser
from compute_mcp.setup import (
    QueueProfileAnswers,
    ResourcePoolAnswers,
    TargetAnswers,
    Wizard,
    WizardAbort,
    _parse_shell_lines_answer,
    _validate_shell_lines_answer,
    collect_minimal_target,
    collect_target,
    render_gateway_config,
    render_target_block,
    run_add_target,
    run_bootstrap,
    target_relative_path,
    write_target_file,
)
from compute_mcp.slurm_policy import (
    InspectionPolicy,
    PolicyDenied,
    PolicyError,
    StubQueue,
    TargetSlurmPolicy,
    validate_target_policy,
)

ROUTE_PIN = "SHA256:" + "A" * 43
OTHER_PIN = "SHA256:" + "B" * 43
MINIMAL_ANSWERS = [
    "rosi_min",
    "ex_rosi",
    "widera",
    "/home/operator/.ssh/computemcp_container",
    ROUTE_PIN,
    "n",
    "client",
    "$HOME/computemcp/bundle",
    "v100=gpu-v100-int,gpu-h100",
]


def _wizard(values, printed=None):
    it = iter(values)

    def _input(prompt=""):
        if printed is not None:
            printed.append(prompt)
        try:
            return next(it)
        except StopIteration as exc:
            raise AssertionError(
                f"wizard asked more questions than provided: {prompt}"
            ) from exc

    sink = printed if printed is not None else []
    return Wizard(input_fn=_input, print_fn=sink.append, terminal=True)


def _minimal_bootstrap(tmp_path):
    config_path = tmp_path / "config.toml"
    run_bootstrap(
        config_path,
        wizard=_wizard(["127.0.0.1", "2222", "n", "n"]),
    )
    return config_path


def _add_answers_file(tmp_path, answers):
    path = tmp_path / "minimal-answers.json"
    path.write_text(json.dumps({"answers": answers}))
    return path


def _write_minimal_with_access(tmp_path, access):
    answers = collect_minimal_target(
        _wizard(list(MINIMAL_ANSWERS)), set()
    )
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
            include=[target_relative_path(answers.name)],
            client_access=access,
            resource_pools=[ResourcePoolAnswers(name=answers.resource_pool)],
        )
    )
    return config_path, answers


# ---------------------------------------------------------------------------
# Multi-command shell-line answer parsing and prompt
# ---------------------------------------------------------------------------


def test_parse_shell_lines_answer_accepts_documented_forms():
    assert _parse_shell_lines_answer("") == ()
    assert _parse_shell_lines_answer("   ") == ()
    comma = (
        " source /etc/profile.d/lmod.sh , module load apptainer/1.5.0 ,, "
        "module load apptainer/1.5.0 "
    )
    assert _parse_shell_lines_answer(comma) == (
        "source /etc/profile.d/lmod.sh",
        "module load apptainer/1.5.0",
        "module load apptainer/1.5.0",
    )
    semicolon = "source /etc/profile.d/lmod.sh; module load apptainer/1.5.0"
    assert _parse_shell_lines_answer(semicolon) == (semicolon,)
    as_json = json.dumps(
        ["source /etc/profile.d/lmod.sh", "module load apptainer/1.5.0"]
    )
    assert _parse_shell_lines_answer(as_json) == (
        "source /etc/profile.d/lmod.sh",
        "module load apptainer/1.5.0",
    )
    bracket_line = "[ -f /etc/profile ] && source /etc/profile"
    assert _parse_shell_lines_answer(bracket_line) == (bracket_line,)
    assert _validate_shell_lines_answer(bracket_line) is None
    assert _parse_shell_lines_answer("[not json") == ("[not json",)


@pytest.mark.parametrize(
    "raw",
    [
        "[]",
        '[""]',
        '["ok", 1]',
        '["ok", null]',
        json.dumps(["source /etc/profile.d/lmod.sh", "module\nload x"]),
        "source /etc/profile.d/lmod.sh\tmodule load x",
    ],
)
def test_parse_shell_lines_answer_rejects_invalid_forms(raw):
    with pytest.raises(ConfigError):
        _parse_shell_lines_answer(raw)
    assert _validate_shell_lines_answer(raw) is not None


def test_provision_prompt_guidance_count_and_sequence(capsys):
    printed: list[str] = []
    wizard = _wizard(
        [
            "rosi",
            "tunnel",
            "rosi",
            "agent",
            "/home/u/.ssh/k",
            "",
            "n",
            "y",
            "client",
            "y",
            "apptainer",
            "/scratch/u/computemcp",
            "docker://ubuntu:24.04",
            "",
            "y",
            "source /etc/profile.d/lmod.sh, module load apptainer/1.5.0",
            "n",
        ],
        printed=printed,
    )
    answers = collect_target(wizard, set())
    assert answers.bundle_provision_env == (
        "source /etc/profile.d/lmod.sh",
        "module load apptainer/1.5.0",
    )
    output = "\n".join(printed)
    assert "one line" in output
    assert "Press Enter only after the full list" in output
    assert "do not press Enter between commands" in output
    assert "source /etc/profile.d/lmod.sh" in output
    assert "module load apptainer/1.5.0" in output
    assert "stored 2 ordered pre-provision line(s)" in output
    parsed = tomllib.loads(render_target_block(answers))
    assert parsed["targets"]["rosi"]["bundle"]["provision-env"] == [
        "source /etc/profile.d/lmod.sh",
        "module load apptainer/1.5.0",
    ]


def test_noninteractive_json_shell_array_answer_is_accepted():
    wizard = Wizard(answers=['["source /etc/profile.d/lmod.sh", "module load apptainer/1.5.0"]'], terminal=False)
    raw = wizard.ask(
        "Pre-provision shell lines",
        required=False,
        validator=_validate_shell_lines_answer,
    )
    assert _parse_shell_lines_answer(raw) == (
        "source /etc/profile.d/lmod.sh",
        "module load apptainer/1.5.0",
    )


# ---------------------------------------------------------------------------
# Minimal collector and renderer
# ---------------------------------------------------------------------------


def test_collect_minimal_target_render_and_answers(tmp_path):
    answers = collect_minimal_target(_wizard(list(MINIMAL_ANSWERS)), set())
    assert answers.minimal is True
    assert answers.transport == "tunnel"
    assert answers.ssh_targets == ("ex_rosi",)
    assert answers.user == "widera"
    assert answers.client_key == "/home/operator/.ssh/computemcp_container"
    assert answers.route_host_key_sha256 == ROUTE_PIN
    assert answers.host_key_check == "on"
    assert answers.bundle is True
    assert answers.bundle_deploy_dir == "$HOME/computemcp/bundle"
    assert answers.bundle_provision_env == ()
    assert answers.resource_pool == "rosi_min-pool"
    assert answers.default_queue is None
    assert answers.use_slurm is True
    assert answers.auto_connect is True
    assert answers.interactive_auth is False
    assert answers.container_runtime is None
    assert answers.container_image is None
    assert answers.inspect_operations == (
        "partitions",
        "jobs",
        "accounting",
        "diagnose",
        "nodes",
    )
    assert answers.inspect_operations_commented is True
    assert answers.discovery_fields == (
        "partition-limits",
        "node-shapes",
        "gpu-types",
        "own-associations",
    )
    assert [(p.name, p.partition, p.stub) for p in answers.queue_profiles] == [
        ("v100", "gpu-v100-int", True),
        ("gpu-h100", "gpu-h100", True),
    ]

    text = render_target_block(answers)
    parsed = tomllib.loads(text)["targets"]["rosi_min"]
    assert parsed["ssh_targets"] == ["ex_rosi"]
    assert parsed["route_host_key_sha256"] == ROUTE_PIN
    assert parsed["auto_connect"] is True
    assert "container" not in parsed
    assert "native_access" not in parsed
    assert "node" not in parsed
    assert "allocation" not in parsed
    assert parsed["host_key_check"] == "on"
    assert "host_key_sha256" not in parsed
    assert parsed["bundle"] == {
        "source": "computemcp-container",
        "deploy-dir": "$HOME/computemcp/bundle",
    }
    assert parsed["slurm"]["resource-pool"] == "rosi_min-pool"
    assert "default-queue" not in parsed["slurm"]
    assert "shared-queue" not in parsed["slurm"]
    assert "sbatch" not in parsed["slurm"]
    assert "srun" not in parsed["slurm"]
    assert "operations" not in parsed["slurm"]["inspect"]
    assert (
        '# operations = ["partitions", "jobs", "accounting", "diagnose", "nodes"]'
        in text
    )
    assert parsed["slurm"]["inspect"]["fields"] == [
        "partition-limits",
        "node-shapes",
        "gpu-types",
        "own-associations",
    ]
    assert parsed["slurm"]["inspect"]["timeout-seconds"] == 10
    assert parsed["queues"]["v100"] == {"partition": "gpu-v100-int"}
    assert parsed["queues"]["gpu-h100"] == {}
    assert "image" not in parsed["bundle"]
    assert "provision-env" not in parsed["bundle"]
    assert 'host_key_check = "on"' in text
    assert '# host_key_check = "off"' not in text
    assert '# route_control = "client"' in text
    assert "route_control" not in parsed

    # The generated target loads through the real loader and resolves the
    # explicit deploy directory for route-only helper inspection.
    config_path, _ = _write_minimal_with_access(tmp_path, {})
    config = load_config(config_path)
    target = config.targets["rosi_min"]
    assert target.container is None
    assert target.bundle.deploy_dir == "$HOME/computemcp/bundle"
    assert resolve_deploy_dir(target) == "$HOME/computemcp/bundle"
    assert target.slurm_policy is not None
    assert target.slurm_policy.default_queue is None
    assert all(
        isinstance(queue, StubQueue)
        for queue in target.slurm_policy.queues.values()
    )


def test_collect_minimal_target_reasks_unexpanded_home_key_path():
    values = [
        "home_min",
        "ex_home",
        "user",
        "$HOME/.ssh/computemcp_container",
        "/home/operator/.ssh/computemcp_container",
        ROUTE_PIN,
        "n",
        "client",
        "$HOME/computemcp/bundle",
        "gpu-v100-int",
    ]
    answers = collect_minimal_target(_wizard(values), set())
    assert answers.client_key == "/home/operator/.ssh/computemcp_container"
    rendered = tomllib.loads(render_target_block(answers))["targets"]["home_min"]
    assert rendered["client_key"] == "/home/operator/.ssh/computemcp_container"


def test_minimal_target_two_factor_route_pin_and_pool_prompts():
    printed: list[str] = []
    values = [
        "t2fa",
        "ex_tfa",
        "user",
        "/home/operator/.ssh/key",
        "",
        "y",
        "client",
        "$HOME/computemcp/bundle",
        "gpu-v100-int",
    ]
    answers = collect_minimal_target(
        _wizard(values, printed=printed),
        set(),
        existing_resource_pools=("only-pool",),
    )
    assert answers.interactive_auth is True
    assert answers.auto_connect is False
    assert answers.route_host_key_sha256 is None
    assert answers.resource_pool == "only-pool"
    rendered = tomllib.loads(render_target_block(answers))["targets"]["t2fa"]
    assert rendered["interactive_auth"] is True
    assert "auto_connect" not in rendered
    assert "route_host_key_sha256" not in rendered
    assert rendered["host_key_check"] == "on"
    assert rendered["queues"] == {"gpu-v100-int": {}}
    assert "Resource pool" not in "\n".join(printed)

    printed = []
    values = [
        "tpools",
        "ex_tp",
        "user",
        "/home/operator/.ssh/key",
        "",
        "n",
        "client",
        "$HOME/computemcp/bundle",
        "gpu-h100",
        "missing-pool",
        "b-pool",
    ]
    answers = collect_minimal_target(
        _wizard(values, printed=printed),
        set(),
        existing_resource_pools=("a-pool", "b-pool"),
    )
    assert answers.resource_pool == "b-pool"
    output = "\n".join(printed)
    assert "Resource pool" in output
    assert "choose an existing resource pool: a-pool, b-pool" in output


@pytest.mark.parametrize(
    "bad",
    [
        "gpu-v100-int,gpu-v100-int",
        "a=gpu-v100-int,b=gpu-v100-int",
        "a=b=c",
        "bad alias",
    ],
)
def test_minimal_discovery_stub_validation_rejects_bad_tokens(bad):
    with pytest.raises(AssertionError):
        collect_minimal_target(
            _wizard(
                [
                    "tbad",
                    "ex",
                    "user",
                    "/home/operator/.ssh/key",
                    "",
                    "n",
                    "client",
                    "$HOME/computemcp/bundle",
                    bad,
                ]
            ),
            set(),
        )


def _minimal_render_answers(**overrides):
    valid = dict(
        name="min",
        ssh_targets=("ex",),
        user="user",
        client_key="/home/operator/.ssh/key",
        bundle=True,
        bundle_deploy_dir="$HOME/computemcp/bundle",
        host_key_check="on",
        minimal=True,
        use_slurm=True,
        resource_pool="pool",
        queue_profiles=(
            QueueProfileAnswers(name="q", partition="q", stub=True),
        ),
        inspect_operations=("partitions",),
        inspect_timeout_seconds=10,
        inspect_max_output_bytes=262144,
        inspect_cache_seconds=30,
    )
    return TargetAnswers(**{**valid, **overrides})


def test_minimal_renderer_rejects_container_and_runnable_fields():
    for change in (
        {"container_runtime": "apptainer"},
        {"container_image": "docker://ubuntu:24.04"},
        {"container_user": "developer"},
        {"node_cpus": 24},
        {"default_queue": "q"},
        {"bundle_provision_env": ("module load apptainer",)},
        {"native_access": True},
        {"queue_profiles": (QueueProfileAnswers(name="q", partition="q"),)},
        {"cluster_id": "bad id"},
    ):
        with pytest.raises(ConfigError):
            render_target_block(_minimal_render_answers(**change))


def test_minimal_renderer_root_commented_defaults_when_unset():
    answers = _minimal_render_answers(
        user="",
        route_host_key_sha256=None,
        interactive_auth=False,
        auto_connect=False,
        route_control="client",
    )
    text = render_target_block(answers)
    parsed = tomllib.loads(text)["targets"]["min"]
    for key in (
        "user",
        "route_host_key_sha256",
        "interactive_auth",
        "auto_connect",
        "route_control",
    ):
        assert key not in parsed
    assert '# user = ""' in text
    assert '# route_host_key_sha256 = "SHA256:REPLACE_WITH_FINGERPRINT"' in text
    assert "# interactive_auth = false" in text
    assert "# auto_connect = false" in text
    assert '# route_control = "client"' in text
    assert '# transport = "tunnel"' in text

    active_text = render_target_block(
        _minimal_render_answers(
            user="widera",
            route_host_key_sha256=ROUTE_PIN,
            auto_connect=True,
        )
    )
    active = tomllib.loads(active_text)["targets"]["min"]
    assert active["user"] == "widera"
    assert active["route_host_key_sha256"] == ROUTE_PIN
    assert active["auto_connect"] is True
    assert '# user = ""' not in active_text
    assert (
        '# route_host_key_sha256 = "SHA256:REPLACE_WITH_FINGERPRINT"'
        not in active_text
    )
    assert "# auto_connect = false" not in active_text


def test_minimal_target_cluster_id_and_container_user_rejection():
    with pytest.raises(ConfigError, match="container_user"):
        render_target_block(_minimal_render_answers(container_user="developer"))
    with pytest.raises(ConfigError, match="cluster id"):
        render_target_block(_minimal_render_answers(cluster_id="bad id"))


def test_minimal_target_cluster_id_round_trip(tmp_path):
    answers = collect_minimal_target(_wizard(list(MINIMAL_ANSWERS)), set())
    answers.cluster_id = "cluster-7"
    text = render_target_block(answers)
    parsed = tomllib.loads(text)["targets"]["rosi_min"]
    assert parsed["slurm"]["cluster_id"] == "cluster-7"
    assert "# cluster_id =" not in text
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
            include=[target_relative_path(answers.name)],
            client_access={},
            resource_pools=[ResourcePoolAnswers(name=answers.resource_pool)],
        )
    )
    cfg = load_config(config_path)
    assert cfg.targets["rosi_min"].cluster_id == "cluster-7"


# ---------------------------------------------------------------------------
# CLI minimal flow, grants, capabilities and no implicit ACL
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "argv",
    [
        ["--config", "{config}", "--add-target", "--minimal"],
        ["--config", "{config}", "target-add", "--minimal"],
    ],
)
def test_minimal_add_target_cli_noninteractive_no_implicit_grant(
    tmp_path, monkeypatch, capsys, argv
):
    config_path = _minimal_bootstrap(tmp_path)
    answers_path = _add_answers_file(tmp_path, MINIMAL_ANSWERS)
    monkeypatch.setenv(setup_mod.SETUP_ANSWERS_ENV, str(answers_path))
    before_text = config_path.read_text()
    rc = control_mod.main(
        [part.format(config=str(config_path)) for part in argv]
    )
    assert rc == 0
    out = capsys.readouterr().out
    assert "inspection-only target 'rosi_min'" in out
    assert "Minimal mode wrote no client grants and no tokens." in out
    assert "operations line commented to use the opt-out default" in out
    assert "[clients.<client>.access.rosi_min]" in out
    assert "[clients.<client>.access.rosi_min.queues.v100]" in out
    assert "[clients.<client>.access.rosi_min.queues.gpu-h100]" in out
    # Existing raw client blocks are untouched by target-add; the explicit
    # admin still gains the synthesized full access tree for the new target.
    cfg = load_config(config_path)
    admin = cfg.clients["admin"]
    assert admin.admin is True
    assert admin.may_access("rosi_min") is True
    assert "rosi_min" in admin.slurm_policy.access
    assert admin.job_limit("rosi_min") == 2147483647
    assert tomllib.loads(before_text)["clients"] == tomllib.loads(
        config_path.read_text()
    )["clients"]
    assert "[resource_pools.rosi_min-pool]" in config_path.read_text()
    assert "systems/rosi_min.toml" in config_path.read_text()
    assert "access.rosi_min" not in config_path.read_text()
    assert before_text != config_path.read_text()

    # Stub-only targets remain inspection/discovery-only even for admin:
    # no runnable queue, preview/submit/test or environments exist.
    snapshot = cfg.policy_snapshot
    caps = snapshot.capabilities("admin", "rosi_min")
    assert {"inspect", "discover_partitions"} <= set(caps.operations)
    assert "submit" not in caps.operations
    assert "preview" not in caps.operations
    assert "test" not in caps.operations
    assert caps.inspect_operations == frozenset(
        {"partitions", "jobs", "accounting", "diagnose", "nodes"}
    )
    assert set(caps.queue_profiles) == {"v100", "gpu-h100"}
    for profile in caps.queue_profiles.values():
        assert profile["stub"] is True
        assert profile["discovery_only"] is True
        assert profile["runnable"] is False
        assert profile["can_submit"] is False
        assert profile["can_test"] is False
        assert profile["can_associate"] is True
        assert profile["environments"] == {}
    assert caps.drafts is True
    assert "own_associations" in caps.operations

    # Explicit access entries for admin neither grant nor restrict the
    # synthesized effective tree.
    config_path.write_text(
        config_path.read_text()
        + "\n[clients.admin.access.rosi_min]\nmax-jobs = 0\n"
        + "[clients.admin.access.rosi_min.queues.v100]\n"
        + "[clients.admin.access.rosi_min.queues.gpu-h100]\n"
    )
    narrowed = load_config(config_path)
    caps2 = narrowed.policy_snapshot.capabilities("admin", "rosi_min")
    assert caps2.queue_profiles["v100"]["can_associate"] is True
    assert caps2.queue_profiles["gpu-h100"]["can_associate"] is True
    assert narrowed.clients["admin"].job_limit("rosi_min") == 2147483647


def test_minimal_run_add_target_answers_and_duplicate_rejection(tmp_path):
    config_path = _minimal_bootstrap(tmp_path)
    assert (
        run_add_target(
            config_path, answers=MINIMAL_ANSWERS, minimal=True
        )
        == 0
    )
    target_text = (tmp_path / "systems" / "rosi_min.toml").read_text()
    parsed = tomllib.loads(target_text)["targets"]["rosi_min"]
    assert "container" not in parsed
    assert "operations" not in parsed["slurm"]["inspect"]
    assert "# operations = [" in target_text
    with pytest.raises(WizardAbort, match="already exists"):
        run_add_target(
            config_path, answers=MINIMAL_ANSWERS, minimal=True
        )


def test_minimal_add_target_route_control_operator_answers_file(tmp_path, monkeypatch):
    config_path = _minimal_bootstrap(tmp_path)
    answers = list(MINIMAL_ANSWERS)
    answers[answers.index("client")] = "operator"
    answers_path = _add_answers_file(tmp_path, answers)
    monkeypatch.setenv(setup_mod.SETUP_ANSWERS_ENV, str(answers_path))
    assert run_add_target(config_path, answers=answers_path, minimal=True) == 0
    target_text = (tmp_path / "systems" / "rosi_min.toml").read_text()
    parsed = tomllib.loads(target_text)["targets"]["rosi_min"]
    assert parsed["route_control"] == "operator"
    cfg = load_config(config_path)
    assert cfg.targets["rosi_min"].route_control == "operator"


# ---------------------------------------------------------------------------
# Container-less stub loader/policy conditions
# ---------------------------------------------------------------------------


def test_containerless_stub_policy_validation_conditions():
    inspect = InspectionPolicy(
        operations=frozenset({"partitions", "jobs", "accounting", "diagnose"}),
        timeout_seconds=10,
        max_output_bytes=262144,
        cache_seconds=30,
        fields=frozenset(
            {"partition-limits", "node-shapes", "gpu-types", "own-associations"}
        ),
    )
    policy = TargetSlurmPolicy(
        resource_pool="pool",
        inspect=inspect,
        queues={"q-stub": StubQueue(name="q-stub", partition="gpu-next")},
    )
    base = TargetConfig(
        name="rosi",
        user="site-login",
        transport=TransportConfig(kind="tunnel", ssh_targets=("rosi",)),
        client_key="/home/operator/.ssh/computemcp",
        route_host_key_sha256=ROUTE_PIN,
        bundle=BundleConfig(
            source="computemcp-container",
            deploy_dir="$HOME/computemcp/bundle",
        ),
        slurm_policy=policy,
    )
    validate_target_policy(base)

    with pytest.raises(ConfigError, match="container"):
        validate_target_policy(
            dataclasses.replace(
                base,
                bundle=BundleConfig(source="computemcp-container"),
            )
        )
    with pytest.raises(ConfigError, match="container"):
        validate_target_policy(dataclasses.replace(base, bundle=None))


def test_containerless_stub_render_load_capabilities(tmp_path):
    config_path, _ = _write_minimal_with_access(
        tmp_path,
        {
            "rosi_min": {
                "max-jobs": 0,
                "queues": {"v100": {}, "gpu-h100": {"associations": True}},
            }
        },
    )
    config = load_config(config_path)
    target = config.targets["rosi_min"]
    assert target.container is None
    assert target.native_access is False
    assert target.bundle is not None
    assert target.bundle.provision_env == ()
    caps = config.policy_snapshot.capabilities("alpaka", "rosi_min")
    assert caps.operations == frozenset(
        {"inspect", "discover_partitions", "own_associations"}
    )
    assert "preview" not in caps.operations
    assert "submit" not in caps.operations
    assert "test" not in caps.operations
    assert caps.queue_profiles["v100"]["discovery_only"] is True
    assert caps.queue_profiles["v100"]["can_submit"] is False
    assert caps.queue_profiles["gpu-h100"]["can_associate"] is True


@pytest.mark.asyncio
async def test_minimal_target_fake_transport_inspection_scope_and_no_jobs(tmp_path):
    from fakes.slurm_ops import FakeClock
    from test_slurm_inspect_v2 import (
        StubTransport,
        assoc_row,
        make_service,
        node_record,
        result,
    )

    raw = {
        "config-version": 2,
        "resource_pools": {
            "rosi-site": {
                "max-active-jobs": 4,
                "max-total-nodes": 4,
                "max-total-gpus": 4,
                "max-total-cpus": 16,
                "max-total-memory": "64000M",
                "max-submissions-per-minute": 10,
                "max-inspections-per-minute": 30,
                "max-tests-per-minute": 4,
            }
        },
        "targets": {
            "rosi": {
                "ssh_targets": ["rosi"],
                "user": "site-login",
                "client_key": "/home/operator/.ssh/computemcp",
                "route_host_key_sha256": ROUTE_PIN,
                "host_key_check": "on",
                "bundle": {
                    "source": "computemcp-container",
                    "deploy-dir": "$HOME/computemcp/bundle",
                },
                "slurm": {
                    "resource-pool": "rosi-site",
                    "inspect": {
                        "operations": [
                            "partitions",
                            "jobs",
                            "accounting",
                            "diagnose",
                        ],
                        "fields": [
                            "partition-limits",
                            "node-shapes",
                            "gpu-types",
                            "own-associations",
                        ],
                    },
                },
                "queues": {
                    "cpu-new": {},
                    "next": {"partition": "gpu-next"},
                },
            }
        },
        "clients": {
            "alpaka": {
                "token": "tok-alpaka",
                "access": {
                    "rosi": {
                        "max-jobs": 0,
                        "queues": {
                            "cpu-new": {},
                            "next": {"associations": True},
                        },
                    }
                },
            },
            "outsider": {"token": "tok-out", "access": {}},
        },
    }
    config = parse_config(raw)
    snapshot = config.policy_snapshot
    assert config.targets["rosi"].container is None

    def handler(target, request):
        if request.kind in ("partitions", "discover_partitions"):
            return result(
                [
                    node_record("cpu-new", cpus=48, memory_mib=300000),
                    node_record(
                        "gpu-next",
                        gpus=[{"type": "a100", "count": 2}],
                        gpu_count=2,
                    ),
                    node_record("hidden-part"),
                ]
            )
        if request.kind == "own_associations":
            return result([assoc_row("acct-next", partition="gpu-next")])
        return result([])

    transport = StubTransport(handler)
    env = make_service(tmp_path, snapshot=snapshot, transport=transport)
    clock = FakeClock()

    partitions = await env.service.inspect(
        snapshot, "alpaka", "rosi", "partitions", now=clock.now()
    )
    assert {row["partition"] for row in partitions.rows} == {
        "cpu-new",
        "gpu-next",
    }
    for row in partitions.rows:
        for meta in row["queue_metadata"].values():
            assert meta["discovery_only"] is True
            assert meta["runnable"] is False
            assert meta["can_submit"] is False
            assert meta["environments"] == {}
    discovered = await env.service.inspect(
        snapshot,
        "alpaka",
        "rosi",
        "discover_partitions",
        partition="gpu-next",
        now=clock.now(),
    )
    assert {row["partition"] for row in discovered.rows} == {"gpu-next"}
    associations = await env.service.inspect(
        snapshot,
        "alpaka",
        "rosi",
        "own_associations",
        partition="gpu-next",
        now=clock.now(),
    )
    assert associations.rows and associations.rows[0]["account"] == "acct-next"
    with pytest.raises(PolicyError):
        await env.service.inspect(
            snapshot,
            "outsider",
            "rosi",
            "partitions",
            now=clock.now(),
        )
    assert transport.calls
    assert all(
        call.request.kind
        in {"partitions", "jobs", "accounting", "diagnose", "discover_partitions", "own_associations"}
        for call in transport.calls
    )


# ---------------------------------------------------------------------------
# Minimal draft unresolved container marker
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_draft_from_minimal_stub_reports_container_runtime_required(tmp_path):
    from test_slurm_draft_v2 import base_v2_raw, make_v2_env

    raw = base_v2_raw()
    target = raw["targets"]["rosi"]
    target.pop("container")
    target.pop("environments", None)
    target.pop("allocation", None)
    target.pop("node", None)
    target["bundle"] = {
        "source": "computemcp-container",
        "deploy-dir": "$HOME/computemcp/bundle",
    }
    target["slurm"].pop("default-queue", None)
    target["slurm"].pop("sbatch", None)
    target["slurm"].pop("srun", None)
    keep = target["queues"]["next"]
    target["queues"] = {"next": keep}
    raw["clients"] = {
        "alpaka": {
            "token": "tok-alpaka",
            "label": "Alpaka development",
            "access": {
                "rosi": {
                    "max-jobs": 0,
                    "queues": {"next": {"test": True, "associations": True}},
                }
            },
        }
    }
    env = make_v2_env(tmp_path, raw=raw)
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "next",
        "rosi-min-full",
        now=env.clock.now(),
    )
    assert "container_runtime_required" in draft.unresolved
    assert "environment_image_required" in draft.unresolved
    assert "stub_partition_not_runnable" in draft.unresolved
    fragment = draft.artifacts.toml_fragment
    parsed = tomllib.loads(fragment)
    assert "container" not in parsed["targets"]["rosi-min-full"]
    assert draft.artifacts.installer is None
    assert "container.runtime/storage-root" in draft.artifacts.report


def test_minimal_and_multicommand_docs_and_example_contract():
    repo = Path(__file__).resolve().parents[1]
    readme = (repo / "README.md").read_text()
    configuration = (repo / "docs" / "configuration.md").read_text()
    config_v2 = (repo / "docs" / "config-v2.md").read_text()
    provisioning = (repo / "docs" / "provisioning.md").read_text()
    managed = (repo / "docs" / "slurm-managed-queues.md").read_text()
    operations = (repo / "docs" / "operations.md").read_text()
    examples_readme = (repo / "examples" / "README.md").read_text()
    for text in (readme, configuration, provisioning, managed, operations):
        assert "--minimal" in text
        assert "target-add" in text
        assert "container_runtime_required" in text or "container" in text
    for text in (readme, configuration, provisioning, operations):
        flattened = " ".join(text.split())
        lowered = flattened.lower()
        assert "do not press enter between commands" in lowered
        assert "module load apptainer/1.5.0" in flattened
    assert "stub-only targets may omit\nthe bundle" not in operations
    assert "container_runtime_required" in config_v2
    assert "container_runtime_required" in provisioning
    assert "minimal-inspection.toml" in examples_readme
    assert "minimal-inspection.toml" in readme
    example = repo / "examples" / "minimal-inspection.toml"
    assert example.is_file()
    config = load_config(example)
    target = config.targets["rosi_min"]
    assert target.container is None
    assert target.bundle is not None
    assert target.bundle.deploy_dir == "$HOME/computemcp/bundle"
    caps = config.policy_snapshot.capabilities("alpaka", "rosi_min")
    assert caps.operations == frozenset({"inspect", "discover_partitions"})
    # Documented minimal mode never advertises job submission or exec/PTY.
    assert "No jobs, exec, PTY, SFTP" in readme or "exec, PTY, SFTP" in readme
