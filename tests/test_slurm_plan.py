# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Canonical v2 allocation/plan rendering and managed submit binding tests.

Config v2 queue/environment plan coverage also lives in test_slurm_plan_v2.py
and test_slurm_policy_v2.py.  These tests keep plan verification, test-only
rendering and submit binding coverage plus managed-stage option rejection.
"""

from __future__ import annotations

import copy
import dataclasses
import importlib.resources
import json
import socket
import subprocess
import textwrap
from types import MappingProxyType

import pytest

from compute_mcp.config import ConfigError, load_config, parse_config
from compute_mcp.slurm_policy import (
    NodeShape,
    PlanInput,
    PlanInvalid,
    PolicyError,
    ResourceVector,
    bind_job_script,
    bind_submit_rendering,
    managed_job_name,
    managed_settings_path,
    plan_summary,
    render_plan,
    resolve_effective_plan,
    verify_rendered_plan,
)

PIN_A = "SHA256:" + "A" * 43


def legacy_raw() -> dict:
    """Canonical config v2 Slurm target with one queue and environment."""
    pin = "SHA256:" + "A" * 43
    return {
        "config-version": 2,
        "resource_pools": {
            "pool": {
                "max-active-jobs": 4,
                "max-total-nodes": 4,
                "max-total-gpus": 16,
                "max-total-cpus": 384,
                "max-total-memory": "1200000M",
                "max-submissions-per-minute": 10,
                "max-inspections-per-minute": 30,
                "max-tests-per-minute": 4,
            }
        },
        "clients": {
            "A": {
                "token": "tok",
                "access": {
                    "legacy": {
                        "max-jobs": 1,
                        "queues": {
                            "q1": {"environments": ["dev"], "max-jobs": 1}
                        },
                    }
                },
            }
        },
        "targets": {
            "legacy": {
                "transport": "tunnel",
                "ssh_targets": ["legacy"],
                "user": "agent",
                "client_key": "/tmp/does-not-exist-key",
                "container": {
                    "runtime": "apptainer",
                    "storage-root": "/scratch/agent/computemcp",
                    "image": "docker://ubuntu:24.04",
                    "gpus": ["nvidia"],
                },
                "bundle": {"source": "computemcp-container"},
                "node": {"cpus": 96, "gpus": 4, "memory": "256000M"},
                "allocation": {
                    "single-node": "gpu-proportional",
                    "multi-node": "full",
                    "max-nodes": 2,
                },
                "slurm": {
                    "resource-pool": "pool",
                    "default-queue": "q1",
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
                        "mapping": {
                            "nodes": "nodes",
                            "cpus-per-node": "cpus-per-task",
                        },
                    },
                },
                "queues": {
                    "q1": {
                        "partition": "gpu",
                        "account": "proj",
                        "qos": "normal",
                        "default-environment": "dev",
                        "default-time": "01:00:00",
                        "limits": {"nodes": 2, "time": "12:00:00"},
                        "environments": {
                            "dev": {
                                "architecture": "x86_64",
                                "root_mode": "fakeroot",
                                "host_key_sha256": pin,
                            }
                        },
                    }
                },
            }
        },
    }



def v2_stage_raw(stages: dict) -> dict:
    """Minimal canonical config v2 fixture with one queue-local stages table."""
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
                "transport": "tunnel",
                "ssh_targets": ["site"],
                "user": "agent",
                "client_key": "/tmp/does-not-exist-key",
                "bundle": {"source": "computemcp-container"},
                "container": {
                    "runtime": "apptainer",
                    "storage-root": "/scratch/operator/computemcp",
                    "image": "docker://ubuntu:24.04",
                    "gpus": ["nvidia"],
                },
                "node": {"cpus": 48, "gpus": 4, "memory": "300000M"},
                "allocation": {
                    "single-node": "gpu-proportional",
                    "multi-node": "full",
                    "max-nodes": 2,
                },
                "slurm": {
                    "resource-pool": "pool",
                    "default-queue": "q1",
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
                        "limits": {"nodes": 2, "time": "12:00:00"},
                        "environments": {
                            "dev": {
                                "architecture": "x86_64",
                                "root_mode": "fakeroot",
                                "host_key_sha256": PIN_A,
                                "gpus-per-node": 1,
                                "walltime": "02:00:00",
                            }
                        },
                        "stages": stages,
                    }
                },
            }
        },
        "clients": {
            "ci": {
                "token": "tok",
                "access": {
                    "site": {
                        "max-jobs": 1,
                        "queues": {"q1": {"environments": ["dev"], "max-jobs": 1}},
                    }
                },
            }
        },
    }


def snapshot_for(raw: dict | None = None):
    cfg = parse_config(raw if raw is not None else legacy_raw())
    snapshot = cfg.policy_snapshot
    assert snapshot is not None
    return cfg, snapshot


def plan_for(snapshot, *, principal="A", target="legacy", mode="preview", **kwargs):
    return resolve_effective_plan(
        snapshot,
        PlanInput(principal=principal, target=target, **kwargs),
        mode=mode,
    )


def replace_rendered(rendered, **changes):
    return dataclasses.replace(rendered, **changes)


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("nodes", 2),
        ("n", 2),
        ("gres", "gpu:1"),
        ("gpus", 1),
        ("gpus-per-task", 1),
        ("gpus-per-node", 1),
        ("cpus-per-task", 24),
        ("cpus-per-node", 24),
        ("cpus-per-gpu", 24),
        ("mem", "1G"),
        ("mem-per-cpu", "1G"),
        ("exclusive", True),
    ],
)
def test_c04_managed_manual_resource_owner_rejected_for_every_family(key, value):
    stages = {
        "sbatch": {
            "ntasks-per-node": 1,
            key: value,
            "mapping": {
                "nodes": "nodes",
                "gpus-per-node": "gres",
                "cpus-per-node": "cpus-per-task",
                "memory-per-node": "mem",
            },
        },
        "srun": {
            "ntasks-per-node": 1,
            "mapping": {"nodes": "nodes", "cpus-per-node": "cpus-per-task"},
        },
    }
    with pytest.raises(ConfigError, match="not permitted|manual option"):
        parse_config(v2_stage_raw(stages))


def _worked_example_toml() -> str:
    return textwrap.dedent(
        """
        [resource_pools.pool]
        max-active-jobs = 4
        max-total-nodes = 4
        max-total-gpus = 16
        max-total-cpus = 384
        max-total-memory = "1200000M"
        max-submissions-per-minute = 10
        max-inspections-per-minute = 30
        max-tests-per-minute = 4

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
        root_mode = "fakeroot"
        home_base = "/scratch/operator/rosi-long-homes"

        [targets.rosi-long.bundle]
        source = "computemcp-container"

        [targets.rosi-long.container]
        runtime = "apptainer"
        storage-root = "/scratch/operator/rosi-long"
        image = "docker://ubuntu:24.04"
        gpus = ["nvidia"]
        host-home = "/scratch/operator/rosi-long-host-home"
        sandbox = true
        build-location = "compute"

        [targets.rosi-long.node]
        cpus = 96
        gpus = 4
        memory = "256000M"

        [targets.rosi-long.allocation]
        single-node = "gpu-proportional"
        multi-node = "full"
        max-nodes = 1

        [targets.rosi-long.slurm]
        resource-pool = "pool"
        default-queue = "q1"

        [targets.rosi-long.slurm.sbatch]
        ntasks-per-node = 1

        [targets.rosi-long.slurm.sbatch.mapping]
        nodes = "nodes"
        gpus-per-node = "gres"
        cpus-per-node = "cpus-per-task"
        memory-per-node = "mem"

        [targets.rosi-long.slurm.srun]
        ntasks-per-node = 1
        cpu-bind = "none"

        [targets.rosi-long.slurm.srun.mapping]
        nodes = "nodes"
        cpus-per-node = "cpus-per-task"

        [targets.rosi-long.queues.q1]
        partition = "gpu-long"
        account = "proj-a"
        qos = "normal"
        default-environment = "dev"
        default-time = "01:00:00"

        [targets.rosi-long.queues.q1.limits]
        nodes = 1
        time = "12:00:00"

        [targets.rosi-long.queues.q1.environments.dev]
        root_mode = "fakeroot"
        host_key_sha256 = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        """
    )

@pytest.mark.parametrize(
    ("gpus", "cpus", "mem"),
    [(1, 24, 64000), (2, 48, 128000), (4, 96, 256000)],
)
def test_c05_worked_example_from_include_renders_1_2_4_gpus(
    tmp_path, gpus, cpus, mem
):
    systems = tmp_path / "systems"
    systems.mkdir()
    (systems / "rosi-long.toml").write_text(_worked_example_toml())
    root = tmp_path / "gateway.toml"
    root.write_text(
        'config-version = 2\n'
        'include = ["systems/rosi-long.toml"]\n\n'
        "[clients.ci]\n"
        'token = "ci-secret"\n\n'
        "[clients.ci.access.rosi-long]\n"
        "max-jobs = 1\n\n"
        "[clients.ci.access.rosi-long.queues.q1]\n"
        'environments = ["dev"]\n'
        "max-jobs = 1\n"
    )
    cfg = load_config(root)
    assert cfg.include_paths == (str(systems / "rosi-long.toml"),)
    assert cfg.targets["rosi-long"].slurm_policy is not None
    snapshot = cfg.policy_snapshot
    assert snapshot is not None
    plan = resolve_effective_plan(
        snapshot,
        PlanInput(
            principal="ci",
            target="rosi-long",
            overrides={"gpus-per-node": gpus},
        ),
        mode="preview",
    )
    assert plan.resources.cpus == cpus
    assert plan.resources.memory_mib == mem
    assert plan.resources.gpus == gpus
    assert plan.walltime_minutes == 60
    assert plan.partition == "gpu-long"
    assert plan.association.account == "proj-a"
    assert plan.association.qos == "normal"
    expected_sbatch = (
        "--account=proj-a",
        "--partition=gpu-long",
        "--qos=normal",
        "--time=01:00:00",
        "--ntasks-per-node=1",
        "--nodes=1",
        f"--gres=gpu:{gpus}",
        f"--cpus-per-task={cpus}",
        f"--mem={mem}M",
        "--parsable",
    )
    expected_srun = (
        "--ntasks-per-node=1",
        "--cpu-bind=none",
        "--nodes=1",
        f"--cpus-per-task={cpus}",
    )
    assert plan.rendered.sbatch_argv == expected_sbatch
    assert plan.rendered.srun_argv == expected_srun
    verify_rendered_plan(plan, plan.rendered)
    summary = plan_summary(plan)
    assert summary["args"]["sbatch"] == list(expected_sbatch[:-1])
    assert summary["args"]["srun"] == list(expected_srun)


# ---------------------------------------------------------------------------
# P04/P05: raw parameters, purity, rendered-plan binding
# ---------------------------------------------------------------------------

def test_p04_plan_input_rejects_raw_parameters_and_forbidden_overrides():
    _, snap = snapshot_for()
    with pytest.raises(TypeError):
        PlanInput(principal="A", target="legacy", parameters={"set": {"nodes": 1}})
    for key, value in (
        ("wrap", "true"),
        ("export", "ALL"),
        ("account", "evil"),
        ("partition", "evil"),
        ("qos", "evil"),
        ("time", "00:10:00"),
        ("sbatch_script", "#!/bin/sh\n"),
        ("parameters", {"set": {"nodes": 1}}),
        ("nested", {"nodes": 1}),
    ):
        with pytest.raises(PolicyError) as excinfo:
            plan_for(snap, overrides={key: value})
        assert excinfo.value.code == "invalid_request"
    with pytest.raises(PolicyError) as excinfo:
        plan_for(snap, overrides={"gpus-per-node": 2}, mode="bogus")
    assert excinfo.value.code == "invalid_request"


def test_p04_resolver_is_pure_no_rpc_and_deterministic(monkeypatch):
    def _boom(*_args, **_kwargs):
        raise AssertionError("resolver must not perform network or process I/O")

    monkeypatch.setattr(socket, "socket", _boom)
    monkeypatch.setattr(subprocess, "Popen", _boom)
    monkeypatch.setattr(subprocess, "run", _boom)
    cfg, snap = snapshot_for()
    original_revision = snap.revision
    request = dict(
        walltime="01:00:00",
        overrides={"gpus-per-node": 2},
    )
    plan1 = plan_for(snap, **request)
    plan2 = plan_for(snap, **request)
    assert plan1 == plan2
    assert plan1.plan_digest == plan2.plan_digest
    assert plan1.rendered.sbatch_argv == plan2.rendered.sbatch_argv
    test_only = render_plan(plan1, mode="test_only")
    verify_rendered_plan(plan1, plan1.rendered)
    verify_rendered_plan(plan1, test_only)
    assert plan_summary(plan1) == plan_summary(plan2)
    assert snap.revision == original_revision
    assert cfg.policy_snapshot is snap
    with pytest.raises(PolicyError):
        plan_for(snap, overrides={"wrap": "true"})
    with pytest.raises(PolicyError):
        plan_for(snap, mode="bogus")


def test_p05_rendered_plan_bound_to_plan_digest_and_renderer_revision():
    _, snap = snapshot_for()
    plan = plan_for(snap, overrides={"gpus-per-node": 2})
    submit = plan.rendered
    test_only = render_plan(plan, mode="test_only")
    for rendered in (submit, test_only):
        verify_rendered_plan(plan, rendered)
        with pytest.raises(PlanInvalid):
            verify_rendered_plan(
                plan, replace_rendered(rendered, plan_digest="sha256:bad")
            )
        with pytest.raises(PlanInvalid):
            verify_rendered_plan(
                plan,
                replace_rendered(rendered, renderer_revision="renderer:unknown"),
            )
    # Mutating a plan field breaks the digest binding.
    for changes in (
        {"partition": "evil"},
        {"policy_revision": "sha256:" + "0" * 64},
        {"intent_digest": "sha256:" + "1" * 64},
        {"walltime_minutes": plan.walltime_minutes + 1},
        {"resources": ResourceVector(
            nodes=plan.resources.nodes,
            gpus=plan.resources.gpus + 1,
            cpus=plan.resources.cpus,
            memory_mib=plan.resources.memory_mib,
        )},
    ):
        tampered = dataclasses.replace(plan, **changes)
        with pytest.raises(PlanInvalid):
            verify_rendered_plan(tampered, submit)


# ---------------------------------------------------------------------------
# test-only rendering and verify_rendered_plan invariants
# ---------------------------------------------------------------------------

def test_test_only_rendering_mandatory_flag_identical_options_and_script():
    _, snap = snapshot_for()
    plan = plan_for(snap, overrides={"gpus-per-node": 2})
    submit = plan.rendered
    test_only = render_plan(plan, mode="test_only")
    assert submit.mode == "submit"
    assert test_only.mode == "test_only"
    assert submit.sbatch_argv[-1] == "--parsable"
    assert test_only.sbatch_argv[-1] == "--test-only"
    assert "--parsable" not in test_only.sbatch_argv
    assert "--test-only" not in submit.sbatch_argv
    assert test_only.sbatch_argv[:-1] == submit.sbatch_argv[:-1]
    assert test_only.srun_argv == submit.srun_argv
    trusted = (
        importlib.resources.files("compute_mcp.bundles")
        .joinpath("computemcp-slurm")
        .joinpath("computemcp-job.sh")
        .read_bytes()
    )
    assert submit.sbatch_script == trusted
    assert test_only.sbatch_script == submit.sbatch_script
    assert test_only.renderer_revision == submit.renderer_revision
    assert test_only.plan_digest == submit.plan_digest
    verify_rendered_plan(plan, submit)
    verify_rendered_plan(plan, test_only)


def test_managed_stage_rejects_submission_only_protocol_options():
    # Managed config v2 stages reject options owned by the submit renderer;
    # there is no legacy config path that accepts them.
    for key, value in (
        ("job-name", "fixed-name"),
        ("comment", "fixed-comment"),
        ("output", "/tmp/out.log"),
        ("error", "/tmp/err.log"),
    ):
        raw = legacy_raw()
        raw["targets"]["legacy"]["slurm"]["sbatch"][key] = value
        with pytest.raises(ConfigError, match="not permitted|submission-only"):
            parse_config(raw)


def test_test_only_strips_protocol_flags_from_canonical_plan():
    _, snap = snapshot_for()
    plan = plan_for(snap, overrides={"gpus-per-node": 2})
    submit = plan.rendered
    test_only = render_plan(plan, mode="test_only")
    assert submit.sbatch_argv[-1] == "--parsable"
    assert test_only.sbatch_argv[-1] == "--test-only"
    assert "--parsable" not in test_only.sbatch_argv
    assert test_only.sbatch_argv[:-1] == submit.sbatch_argv[:-1]
    assert test_only.srun_argv == submit.srun_argv
    verify_rendered_plan(plan, test_only)

def test_test_only_verify_rejects_protocol_tampering():
    _, snap = snapshot_for()
    plan = plan_for(snap, overrides={"gpus-per-node": 2})
    test_only = render_plan(plan, mode="test_only")
    bad_renders = [
        replace_rendered(test_only, sbatch_argv=test_only.sbatch_argv[:-1]),
        replace_rendered(
            test_only,
            sbatch_argv=test_only.sbatch_argv + ("--parsable",),
        ),
        replace_rendered(
            test_only,
            sbatch_argv=test_only.sbatch_argv + ("--test-only",),
        ),
        replace_rendered(
            test_only,
            sbatch_argv=test_only.sbatch_argv[:-1]
            + ("--job-name=x", "--test-only"),
        ),
        replace_rendered(
            test_only,
            sbatch_argv=("--test-only",) + test_only.sbatch_argv[:-1],
        ),
        replace_rendered(test_only, mode="submit"),
    ]
    for bad in bad_renders:
        with pytest.raises(PlanInvalid):
            verify_rendered_plan(plan, bad)



# ---------------------------------------------------------------------------
# verify_rendered_plan invariants and bound submit rendering
# ---------------------------------------------------------------------------

def test_verify_rendered_plan_checks_fixed_options_mappings_uniqueness_bounds():
    _, snap = snapshot_for()
    plan = plan_for(snap, overrides={"gpus-per-node": 2})
    rendered = plan.rendered
    argv = rendered.sbatch_argv

    def replace_arg(old: str, new: str) -> tuple[str, ...]:
        assert old in argv
        return tuple(new if arg == old else arg for arg in argv)

    tampered_argv = [
        replace_arg("--partition=gpu", "--partition=evil"),
        replace_arg("--account=proj", "--account=evil"),
        replace_arg("--qos=normal", "--qos=evil"),
        replace_arg("--time=01:00:00", "--time=00:30:00"),
        replace_arg("--nodes=1", "--nodes=2"),
        replace_arg("--gres=gpu:2", "--gres=gpu:1"),
        replace_arg("--cpus-per-task=48", "--cpus-per-task=24"),
        replace_arg("--mem=128000M", "--mem=64000M"),
        tuple(a for a in argv if a != "--nodes=1"),
        argv + ("--nodes=1",),
        argv + ("--gpus-per-node=2",),
        argv + ("--mem-per-gpu=1G",),
        argv + ("--wrap=true",),
        argv + ("positional",),
        replace_arg("--gres=gpu:2", "--gres=gpu:a:2"),
        replace_arg("--mem=128000M", "--mem=128000"),
    ]
    for bad_argv in tampered_argv:
        with pytest.raises(PlanInvalid):
            verify_rendered_plan(
                plan, replace_rendered(rendered, sbatch_argv=bad_argv)
            )

    srun = rendered.srun_argv
    for bad_srun in (
        tuple("--cpus-per-task=24" if a == "--cpus-per-task=48" else a for a in srun),
        srun + ("--gres=gpu:2",),
        srun + ("--partition=gpu",),
    ):
        with pytest.raises(PlanInvalid):
            verify_rendered_plan(
                plan, replace_rendered(rendered, srun_argv=bad_srun)
            )

    for bad_script in (
        b"#!/bin/sh\n#SBATCH --wrap=true\n",
        b"#!/bin/sh\x00",
        b"\xff\xfe",
    ):
        with pytest.raises(PlanInvalid):
            verify_rendered_plan(
                plan, replace_rendered(rendered, sbatch_script=bad_script)
            )

    # Bounds/shape and plan-field inconsistencies are rejected.
    with pytest.raises(PlanInvalid):
        verify_rendered_plan(
            dataclasses.replace(
                plan,
                resources=ResourceVector(
                    nodes=1, gpus=5, cpus=48, memory_mib=128000
                ),
            ),
            rendered,
        )
    with pytest.raises(PlanInvalid):
        verify_rendered_plan(
            dataclasses.replace(
                plan,
                node_shape=NodeShape(cpus=96, gpus=2, memory_mib=256000),
            ),
            rendered,
        )
    bad_stages = {
        "sbatch": dataclasses.replace(
            plan.stages["sbatch"],
            mapping={"gpus-per-node": "unsupported"},
        ),
        "srun": plan.stages["srun"],
    }
    with pytest.raises(PlanInvalid):
        verify_rendered_plan(
            dataclasses.replace(plan, stages=MappingProxyType(bad_stages)),
            rendered,
        )
    with pytest.raises(PlanInvalid):
        render_plan(
            dataclasses.replace(plan, stages=MappingProxyType(bad_stages)),
            mode="submit",
        )


def test_plan_summary_is_sanitized_deterministic_and_structured():
    _, snap = snapshot_for()
    plan = plan_for(snap, overrides={"gpus-per-node": 2})
    summary = plan_summary(plan)
    dumped = json.dumps(summary, sort_keys=True)
    assert "secret-a" not in dumped
    assert "secret-b" not in dumped
    assert "token" not in dumped.lower()
    assert "sbatch_script" not in summary
    for forbidden in ("stdout", "stderr", "diagnostics", "scheduler_output"):
        assert forbidden not in summary
    assert summary["queue"] == "q1"
    assert summary["partition"] == "gpu"
    assert summary["association"]["account"] == "proj"
    assert summary["resources"] == {
        "nodes": 1,
        "gpus": 2,
        "cpus": 48,
        "memory_mib": 128000,
    }
    assert summary["node_shape"] == {
        "cpus": 96,
        "gpus": 4,
        "memory_mib": 256000,
    }
    assert summary["walltime_minutes"] == 60
    assert summary["args"]["sbatch"] == list(plan.rendered.sbatch_argv[:-1])
    assert summary["args"]["srun"] == list(plan.rendered.srun_argv)
    assert summary["intent_digest"].startswith("sha256:")
    assert summary["plan_digest"].startswith("sha256:")
    assert summary["policy_revision"] == snap.revision
    assert plan_summary(plan) == summary

    def _assert_clean(value):
        if isinstance(value, str):
            assert "\n" not in value and "\r" not in value and "\x00" not in value
        elif isinstance(value, dict):
            for key, item in value.items():
                _assert_clean(key)
                _assert_clean(item)
        elif isinstance(value, list):
            for item in value:
                _assert_clean(item)

    _assert_clean(summary)
    # A tampered plan is rejected before producing a summary.
    with pytest.raises(PlanInvalid):
        plan_summary(dataclasses.replace(plan, partition="evil"))


def test_cr2_bind_submit_rendering_adds_job_name_token_and_binds_script():
    _, snap = snapshot_for()
    plan = plan_for(snap, overrides={"gpus-per-node": 2})
    settings_path = "/scratch/agent/rosi/state/jobs/job-1/srun-rosi.settings"
    expected_name = managed_job_name("job-1")
    assert len(expected_name) == 31
    rendered = bind_submit_rendering(
        plan,
        managed_job_id="job-1",
        settings_path=settings_path,
    )
    assert rendered.mode == "submit"
    assert rendered.plan_digest == plan.plan_digest
    assert rendered.managed_job_id == "job-1"
    assert rendered.settings_path == settings_path
    assert rendered.job_name == expected_name
    assert not any(
        arg.split("=", 1)[0] == "--comment" for arg in rendered.sbatch_argv
    )
    job_name_args = [
        arg for arg in rendered.sbatch_argv if arg.startswith("--job-name=")
    ]
    assert job_name_args == ["--job-name=" + expected_name]
    assert rendered.sbatch_argv[-1] == "--parsable"
    assert "--test-only" not in rendered.sbatch_argv
    assert rendered.srun_argv == plan.rendered.srun_argv
    trusted = (
        importlib.resources.files("compute_mcp.bundles")
        .joinpath("computemcp-slurm")
        .joinpath("computemcp-job.sh")
        .read_bytes()
    )
    expected_script = bind_job_script(trusted, settings_path)
    assert rendered.sbatch_script == expected_script
    assert (
        "export COMPUTEMCP_SRUN_SETTINGS_FILE='%s'" % settings_path
    ).encode() in rendered.sbatch_script
    verify_rendered_plan(plan, rendered)
    # Test-only stays submission-free and is derived from the plan template.
    test_only = render_plan(plan, mode="test_only")
    assert "--job-name=" + expected_name not in test_only.sbatch_argv
    assert test_only.sbatch_script == trusted


def test_cr2_submit_binding_rejects_tampering_and_invalid_inputs():
    _, snap = snapshot_for()
    plan = plan_for(snap, overrides={"gpus-per-node": 2})
    settings_path = "/scratch/agent/rosi/state/jobs/job-1/srun-rosi.settings"
    expected_name = managed_job_name("job-1")
    rendered = bind_submit_rendering(
        plan,
        managed_job_id="job-1",
        settings_path=settings_path,
    )
    tampered_name_argv = tuple(
        arg.replace("--job-name=" + expected_name, "--job-name=computemcp-" + "0" * 20)
        for arg in rendered.sbatch_argv
    )
    old_format_argv = tuple(
        arg.replace("--job-name=" + expected_name, "--job-name=computemcp-job-1")
        for arg in rendered.sbatch_argv
    )
    bad_renders = [
        replace_rendered(rendered, sbatch_argv=tampered_name_argv),
        replace_rendered(rendered, sbatch_argv=old_format_argv),
        replace_rendered(
            rendered,
            sbatch_argv=tuple(
                a for a in rendered.sbatch_argv if not a.startswith("--job-name=")
            ),
        ),
        replace_rendered(
            rendered,
            sbatch_argv=rendered.sbatch_argv + ("--comment=ignored",),
        ),
        replace_rendered(rendered, managed_job_id="job-2"),
        replace_rendered(rendered, settings_path="/tmp/other.settings"),
        replace_rendered(
            rendered,
            sbatch_script=bind_job_script(
                importlib.resources.files("compute_mcp.bundles")
                .joinpath("computemcp-slurm")
                .joinpath("computemcp-job.sh")
                .read_bytes(),
                "/tmp/other.settings",
            ),
        ),
        replace_rendered(
            rendered, mode="test_only",
        ),
        replace_rendered(rendered, managed_job_id=None),
    ]
    for bad in bad_renders:
        with pytest.raises(PlanInvalid):
            verify_rendered_plan(plan, bad)
    for bad_path in (
        "relative/srun-rosi.settings",
        "/scratch/../etc/srun-rosi.settings",
        "/scratch//x/srun-rosi.settings",
        "/scratch/x/srun-rosi.other",
        "/scratch/with space/srun-rosi.settings",
    ):
        with pytest.raises(PlanInvalid):
            bind_submit_rendering(
                plan,
                managed_job_id="job-1",
                settings_path=bad_path,
            )
    with pytest.raises(PlanInvalid):
        bind_submit_rendering(
            plan,
            managed_job_id="bad token",
            settings_path=settings_path,
        )
    with pytest.raises(PlanInvalid):
        bind_submit_rendering(
            plan,
            managed_job_id="job-1",
            settings_path=settings_path,
            job_name="computemcp-job-1",
        )
    # Template rendering still works without per-job identity.
    assert not any(
        arg.split("=", 1)[0] in ("--job-name", "--comment")
        for arg in plan.rendered.sbatch_argv
    )


def test_cr2_managed_settings_path_validation():
    settings = {
        "COMPUTEMCP_STATE_DIR": "/scratch/agent/rosi/state/jobs/job-1",
        "COMPUTEMCP_SYSTEM": "rosi",
        "COMPUTEMCP_JOB_ID": "job-1",
    }
    assert (
        managed_settings_path(settings)
        == "/scratch/agent/rosi/state/jobs/job-1/srun-rosi.settings"
    )
    for bad in (
        {"COMPUTEMCP_STATE_DIR": "relative"},
        {"COMPUTEMCP_SYSTEM": "../evil"},
        {"COMPUTEMCP_JOB_ID": "job-1/../x"},
        {"COMPUTEMCP_JOB_ID": "bad id"},
    ):
        with pytest.raises(PlanInvalid):
            managed_settings_path({**settings, **bad})


def test_canonical_plan_multinode_total_ntasks_uses_node_count():
    raw = legacy_raw()
    raw["targets"]["legacy"]["slurm"]["sbatch"].pop("ntasks-per-node")
    raw["targets"]["legacy"]["slurm"]["sbatch"]["ntasks"] = 2
    raw["targets"]["legacy"]["queues"]["q1"]["environments"]["dev"]["nodes"] = 2
    _, snap = snapshot_for(raw)
    plan = plan_for(snap, overrides={"nodes": 2})
    assert "--ntasks=2" in plan.rendered.sbatch_argv
    assert "--nodes=2" in plan.rendered.sbatch_argv
    assert "--cpus-per-task=96" in plan.rendered.sbatch_argv
    assert "--ntasks-per-node=1" not in plan.rendered.sbatch_argv
    # The same total on one node is two tasks per node and invalid for the
    # cpus-per-node mapping.
    with pytest.raises(PolicyError, match="one task per node"):
        plan_for(snap, overrides={"nodes": 1})


def test_canonical_plan_multinode_total_ntasks_one_is_not_per_node():
    raw = legacy_raw()
    raw["targets"]["legacy"]["slurm"]["sbatch"].pop("ntasks-per-node")
    raw["targets"]["legacy"]["slurm"]["sbatch"]["ntasks"] = 1
    raw["targets"]["legacy"]["queues"]["q1"]["environments"]["dev"]["nodes"] = 2
    with pytest.raises(ConfigError, match="divisible"):
        parse_config(raw)
