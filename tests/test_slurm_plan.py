# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Allocation/plan rendering acceptance tests (S1b).

Test names carry acceptance IDs from the implementation guide: C04, C05,
P01 and the plan-side halves of P04/P05.  All tests are pure/offline: no
scheduler, network or remote RPC is involved.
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

from compute_mcp.config import (
    AllocationConfig,
    ConfigError,
    load_config,
    parse_config,
)
from compute_mcp.slurm_policy import (
    NodeShape,
    PlanInput,
    PlanInvalid,
    PolicyDenied,
    PolicyError,
    PolicySnapshot,
    RenderedPlan,
    ResourceVector,
    SubmitBinding,
    TargetSlurmPolicy,
    bind_job_script,
    bind_submit_rendering,
    managed_settings_path,
    plan_summary,
    render_plan,
    resolve_effective_plan,
    verify_rendered_plan,
)


def base_raw() -> dict:
    """A synthetic managed GPU target with short/long queues and two clients."""
    return {
        "clients": {
            "A": {
                "token": "secret-a",
                "targets": ["rosi"],
                "job_limits": {"rosi": 2},
                "allowed_queues": {"rosi": ["short", "long"]},
                "queue_limits": {"rosi": {"short": 1, "long": 1}},
                "shared_create": {"rosi": True},
            },
            "B": {
                "token": "secret-b",
                "targets": ["rosi"],
                "allowed_queues": {"rosi": ["short"]},
            },
        },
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
            }
        },
        "targets": {
            "rosi": {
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
                "slurm": {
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
                    "srun-map": {
                        "nodes": "nodes",
                        "cpus-per-node": "cpus-per-task",
                    },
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
                },
            }
        },
    }


def snapshot_for(raw: dict | None = None):
    cfg = parse_config(raw if raw is not None else base_raw())
    snapshot = cfg.policy_snapshot
    assert snapshot is not None
    return cfg, snapshot


def plan_for(snapshot, *, principal="A", target="rosi", mode="preview", **kwargs):
    return resolve_effective_plan(
        snapshot,
        PlanInput(principal=principal, target=target, **kwargs),
        mode=mode,
    )


CPU_QUEUE = {
    "partition": "cpu",
    "account": "proj",
    "qos": "normal",
    "max-nodes": 1,
    "max-gpus-per-node": 0,
    "max-cpus-per-node": 64,
    "max-mem-per-node": "128000M",
    "max-time": "02:00:00",
    "default-time": "00:20:00",
    "node": {"cpus": 64, "gpus": 0, "memory": "128000M"},
    "allocation": {
        "single-node": "cpu-proportional",
        "multi-node": "full",
        "max-nodes": 1,
    },
    "stages": {
        "sbatch": {"ntasks-per-node": 1},
        "sbatch-map": {
            "nodes": "nodes",
            "cpus-per-node": "cpus-per-task",
            "memory-per-node": "mem",
        },
        "srun": {"ntasks-per-node": 1},
        "srun-map": {"nodes": "nodes", "cpus-per-node": "cpus-per-task"},
    },
}


def add_cpu_queue(raw: dict, *, stages: dict | None = None) -> dict:
    raw = copy.deepcopy(raw)
    raw["clients"]["A"]["allowed_queues"]["rosi"].append("cpu")
    raw["clients"]["A"]["queue_limits"]["rosi"]["cpu"] = 1
    profile = copy.deepcopy(CPU_QUEUE)
    if stages is None:
        profile.pop("stages")
    else:
        profile["stages"] = stages
    raw["targets"]["rosi"]["slurm"]["queues"]["cpu"] = profile
    return raw


def full_queues_raw() -> dict:
    raw = copy.deepcopy(base_raw())
    slurm = raw["targets"]["rosi"]["slurm"]
    slurm["queues"] = {
        "full": {
            "partition": "gpu",
            "account": "proj",
            "qos": "normal",
            "max-nodes": 2,
            "max-gpus-per-node": 4,
            "max-cpus-per-node": 96,
            "max-mem-per-node": "256000M",
            "max-time": "02:00:00",
            "default-time": "01:00:00",
            "allocation": {
                "single-node": "full",
                "multi-node": "full",
                "max-nodes": 2,
            },
        },
        "excl": {
            "partition": "gpu",
            "account": "proj",
            "qos": "normal",
            "max-nodes": 1,
            "max-gpus-per-node": 4,
            "max-cpus-per-node": 96,
            "max-mem-per-node": "256000M",
            "max-time": "02:00:00",
            "default-time": "01:00:00",
            "allocation": {
                "single-node": "exclusive",
                "multi-node": "exclusive",
                "max-nodes": 1,
            },
        },
    }
    slurm["sbatch-map"]["exclusive"] = "exclusive"
    slurm["default-queue"] = "full"
    slurm["shared-queue"] = "full"
    raw["clients"]["A"]["allowed_queues"]["rosi"] = ["full", "excl"]
    raw["clients"]["A"]["queue_limits"]["rosi"] = {"full": 2, "excl": 1}
    raw["clients"]["B"]["allowed_queues"]["rosi"] = ["full"]
    return raw


def stage_target_raw(
    *,
    queue_stages: dict,
    max_gpus: int = 4,
    max_nodes: int = 1,
) -> dict:
    raw = copy.deepcopy(base_raw())
    slurm = raw["targets"]["rosi"]["slurm"]
    slurm["queues"]["long"]["max-nodes"] = max_nodes
    slurm["queues"]["long"]["max-gpus-per-node"] = max_gpus
    slurm["queues"]["long"]["stages"] = queue_stages
    return raw


def replace_rendered(rendered: RenderedPlan, **changes) -> RenderedPlan:
    return dataclasses.replace(rendered, **changes)


# ---------------------------------------------------------------------------
# C04: CPU replacement, alternate GPU maps, manual/task-mapping conflicts
# ---------------------------------------------------------------------------

def test_c04_cpu_replacement_has_no_gpu_flags_and_rejects_gpu_override():
    raw = add_cpu_queue(base_raw())
    _, snap = snapshot_for(raw)
    plan = plan_for(snap, queue="cpu")
    assert plan.resources.gpus == 0
    assert plan.resources.cpus == 64
    assert plan.resources.memory_mib == 128000
    for arg in plan.rendered.sbatch_argv + plan.rendered.srun_argv:
        assert "gpu" not in arg and "gres" not in arg
    with pytest.raises(PlanInvalid):
        plan_for(snap, queue="cpu", overrides={"gpus-per-node": 1})


def test_c04_cpu_replacement_never_inherits_gpu_mapping_or_manual_flags():
    # Inheriting the base stage map (which maps gpus-per-node -> gres) onto a
    # zero-GPU node shape emits no GPU option.
    inherited_map = add_cpu_queue(base_raw(), stages=None)
    _, snap = snapshot_for(inherited_map)
    plan = plan_for(snap, queue="cpu")
    assert plan.resources.gpus == 0
    for arg in plan.rendered.sbatch_argv + plan.rendered.srun_argv:
        assert "gpu" not in arg and "gres" not in arg
    # A base manual gres inherited by a CPU queue must fail closed, not leak.
    leaked = add_cpu_queue(base_raw(), stages=None)
    leaked["targets"]["rosi"]["slurm"]["sbatch"]["gres"] = "gpu:1"
    with pytest.raises(ConfigError):
        parse_config(leaked)


@pytest.mark.parametrize(
    ("sbatch_map", "srun_map", "expected_sbatch", "expected_srun"),
    [
        (
            {"nodes": "nodes", "gpus-per-node": "gpus-per-node",
             "cpus-per-node": "cpus-per-task", "memory-per-node": "mem"},
            {"nodes": "nodes", "gpus-per-node": "gres",
             "cpus-per-node": "cpus-per-task"},
            ("--gpus-per-node=1",),
            ("--gres=gpu:1",),
        ),
        (
            {"nodes": "nodes", "gpus-per-node": "gres",
             "cpus-per-node": "cpus-per-task", "memory-per-node": "mem"},
            {"nodes": "nodes", "cpus-per-node": "cpus-per-task"},
            ("--gres=gpu:1",),
            (),
        ),
    ],
)
def test_c04_alternate_gpu_stage_maps_do_not_cross_leak(
    sbatch_map, srun_map, expected_sbatch, expected_srun
):
    stages = {
        "sbatch": {"ntasks-per-node": 1},
        "sbatch-map": sbatch_map,
        "srun": {"ntasks-per-node": 1},
        "srun-map": srun_map,
    }
    raw = stage_target_raw(queue_stages=stages, max_gpus=1)
    raw["targets"]["rosi"]["slurm"]["queues"]["long"]["max-cpus-per-node"] = 24
    raw["targets"]["rosi"]["slurm"]["queues"]["long"]["max-mem-per-node"] = "64000M"
    _, snap = snapshot_for(raw)
    plan = plan_for(snap, queue="long")
    verify_rendered_plan(plan, plan.rendered)
    sbatch = plan.rendered.sbatch_argv
    srun = plan.rendered.srun_argv
    for flag in expected_sbatch:
        assert flag in sbatch
    for flag in expected_srun:
        assert flag in srun
    if expected_sbatch == ("--gpus-per-node=1",):
        assert not any(a.startswith("--gres") for a in sbatch)
    if expected_sbatch == ("--gres=gpu:1",):
        assert not any(a.startswith("--gpus-per-node") for a in sbatch)
    if expected_srun == ():
        assert not any("gpu" in a or "gres" in a for a in srun)
    else:
        assert not any(a.startswith("--gpus-per-node") for a in srun)


def test_c04_manual_mem_and_task_mapping_conflicts_rejected():
    # Manual mem conflict with an enabled memory mapping.
    stages = {
        "sbatch": {"ntasks-per-node": 1, "mem": "100M"},
        "sbatch-map": {
            "nodes": "nodes",
            "gpus-per-node": "gres",
            "cpus-per-node": "cpus-per-task",
            "memory-per-node": "mem",
        },
        "srun": {"ntasks-per-node": 1},
        "srun-map": {"nodes": "nodes", "cpus-per-node": "cpus-per-task"},
    }
    with pytest.raises(ConfigError):
        parse_config(stage_target_raw(queue_stages=stages))

    # Manual mem without a mapping would render a different request than the
    # charged per-node memory; managed stages reject it.
    stages_no_mem_map = copy.deepcopy(stages)
    del stages_no_mem_map["sbatch-map"]["memory-per-node"]
    with pytest.raises(ConfigError):
        parse_config(stage_target_raw(queue_stages=stages_no_mem_map))

    # Task-mapping conflict: cpus-per-node -> cpus-per-task needs one task/node.
    bad_tasks = copy.deepcopy(stages)
    del bad_tasks["sbatch"]["mem"]
    bad_tasks["sbatch"]["ntasks-per-node"] = 2
    with pytest.raises(ConfigError):
        parse_config(stage_target_raw(queue_stages=bad_tasks))

    # Implicit cpus default is incompatible with a multi-task layout.
    implicit_conflict = {
        "sbatch": {"ntasks-per-node": 2},
        "sbatch-map": {
            "nodes": "nodes",
            "gpus-per-node": "gres",
            "memory-per-node": "mem",
        },
        "srun": {"ntasks-per-node": 1},
        "srun-map": {"nodes": "nodes", "cpus-per-node": "cpus-per-task"},
    }
    with pytest.raises(ConfigError, match="multi-task layout"):
        parse_config(stage_target_raw(queue_stages=implicit_conflict))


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
        "sbatch": {"ntasks-per-node": 1, key: value},
        "sbatch-map": {
            "nodes": "nodes",
            "gpus-per-node": "gres",
            "cpus-per-node": "cpus-per-task",
            "memory-per-node": "mem",
        },
        "srun": {"ntasks-per-node": 1},
        "srun-map": {"nodes": "nodes", "cpus-per-node": "cpus-per-task"},
    }
    with pytest.raises(ConfigError):
        parse_config(stage_target_raw(queue_stages=stages))


# ---------------------------------------------------------------------------
# C05: worked example from an include
# ---------------------------------------------------------------------------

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
        'include = ["systems/rosi-long.toml"]\n\n'
        "[clients.ci]\n"
        'token = "ci-secret"\n'
        'targets = ["rosi-long"]\n'
    )
    cfg = load_config(root)
    assert cfg.include_paths == (str(systems / "rosi-long.toml"),)
    assert cfg.targets["rosi-long"].slurm_policy is None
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
# P01: exact bounds, shape, full/exclusive, zero/bool/huge, overflow
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    ("kwargs", "check"),
    [
        (
            {"overrides": {"nodes": 2}},
            lambda p: (p.resources.nodes, p.resources.gpus,
                       p.resources.cpus, p.resources.memory_mib)
            == (2, 8, 192, 512000),
        ),
        (
            {"overrides": {"gpus-per-node": 4}},
            lambda p: p.resources.gpus == 4
            and p.resources.cpus == 96
            and p.resources.memory_mib == 256000,
        ),
        (
            {"overrides": {"cpus-per-node": 96}},
            lambda p: p.resources.cpus == 96,
        ),
        (
            {"overrides": {"mem-per-node": "256000M"}},
            lambda p: p.resources.memory_mib == 256000,
        ),
        (
            {"walltime": "08:00:00"},
            lambda p: p.walltime_minutes == 480,
        ),
    ],
)
def test_p01_exact_bound_passes_every_dimension(kwargs, check):
    _, snap = snapshot_for()
    plan = plan_for(snap, queue="long", **kwargs)
    assert check(plan)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"overrides": {"nodes": 3}},
        {"overrides": {"gpus-per-node": 5}},
        {"overrides": {"cpus-per-node": 97}},
        {"overrides": {"mem-per-node": "256001M"}},
        {"walltime": "08:01:00"},
    ],
)
def test_p01_one_over_bound_denied_no_clipping(kwargs):
    _, snap = snapshot_for()
    with pytest.raises(PlanInvalid):
        plan_for(snap, queue="long", **kwargs)


def test_p01_cpu_shape_exact_and_one_over():
    _, snap = snapshot_for(add_cpu_queue(base_raw()))
    exact = plan_for(snap, queue="cpu")
    assert exact.resources.nodes == 1
    assert exact.resources.gpus == 0
    assert exact.resources.cpus == 64
    assert exact.resources.memory_mib == 128000
    # Exact per-node overrides on the CPU shape pass.
    exact_override = plan_for(
        snap,
        queue="cpu",
        overrides={
            "cpus-per-node": 64,
            "mem-per-node": "128000M",
        },
    )
    assert exact_override.resources.cpus == 64
    assert exact_override.resources.memory_mib == 128000
    for overrides in (
        {"cpus-per-node": 65},
        {"mem-per-node": "128001M"},
        {"gpus-per-node": 1},
    ):
        with pytest.raises(PlanInvalid):
            plan_for(snap, queue="cpu", overrides=overrides)


def test_p01_full_and_exclusive_charge_full_shape_and_reject_partial_overrides():
    _, snap = snapshot_for(full_queues_raw())
    one = plan_for(snap, queue="full")
    assert (
        one.resources.nodes,
        one.resources.gpus,
        one.resources.cpus,
        one.resources.memory_mib,
    ) == (1, 4, 96, 256000)
    assert "--exclusive" not in one.rendered.sbatch_argv
    two = plan_for(snap, queue="full", overrides={"nodes": 2})
    assert (
        two.resources.nodes,
        two.resources.gpus,
        two.resources.cpus,
        two.resources.memory_mib,
    ) == (2, 8, 192, 512000)
    assert two.resources.cpus == 2 * one.resources.cpus
    assert two.resources.memory_mib == 2 * one.resources.memory_mib
    excl = plan_for(snap, queue="excl")
    assert excl.allocation_mode == "exclusive"
    assert "--exclusive" in excl.rendered.sbatch_argv
    assert (
        excl.resources.gpus,
        excl.resources.cpus,
        excl.resources.memory_mib,
    ) == (4, 96, 256000)
    for queue, nodes in (("full", None), ("full", 2), ("excl", None)):
        for overrides in (
            {"gpus-per-node": 1},
            {"cpus-per-node": 24},
            {"mem-per-node": "64000M"},
        ):
            request = {"nodes": nodes, **overrides} if nodes else overrides
            with pytest.raises(PlanInvalid):
                plan_for(snap, queue=queue, overrides=request)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"overrides": {"nodes": 0}},
        {"overrides": {"gpus-per-node": 0}},
        {"overrides": {"cpus-per-node": 0}},
        {"overrides": {"mem-per-node": 0}},
        {"overrides": {"mem-per-node": "0M"}},
        {"overrides": {"nodes": True}},
        {"overrides": {"nodes": False}},
        {"overrides": {"gpus-per-node": True}},
        {"overrides": {"cpus-per-node": False}},
        {"overrides": {"gpus-per-node": 1.5}},
        {"overrides": {"mem-per-node": float("nan")}},
        {"overrides": {"mem-per-node": float("inf")}},
        {"overrides": {"nodes": 10**100}},
        {"overrides": {"gpus-per-node": 10**100}},
        {"overrides": {"cpus-per-node": 10**100}},
        {"overrides": {"mem-per-node": 10**100}},
        {"overrides": {"mem-per-node": "999999999999999999999999999T"}},
        {"overrides": {"mem-per-node": "1.5M"}},
        {"overrides": {"mem-per-node": "1000K"}},
        {"overrides": {"mode": True}},
        {"overrides": {"mode": "sometimes"}},
        {"walltime": "00:00:30"},
        {"walltime": "00:00:00"},
        {"walltime": "-1"},
        {"walltime": "UNLIMITED"},
        {"walltime": "99999999999:00:00"},
        {"walltime": True},
        {"walltime": "00:01:30"},
    ],
)
def test_p01_zero_bool_huge_lossy_values_fail_closed(kwargs):
    _, snap = snapshot_for()
    with pytest.raises(PolicyError) as excinfo:
        plan_for(snap, queue="long", **kwargs)
    assert excinfo.value.code in ("invalid_request", "plan_invalid")


def test_p01_zero_gpu_only_where_policy_permits():
    _, gpu_snap = snapshot_for()
    # A GPU profile may not be driven to zero GPUs through an override.
    with pytest.raises(PlanInvalid):
        plan_for(gpu_snap, queue="short", overrides={"gpus-per-node": 0})
    # A CPU profile with max-gpus-per-node=0 naturally charges zero GPUs.
    _, cpu_snap = snapshot_for(add_cpu_queue(base_raw()))
    plan = plan_for(cpu_snap, queue="cpu")
    assert plan.resources.gpus == 0
    assert plan.resources.cpus == 64


def test_p01_charged_resource_overflow_is_rejected_not_wrapped():
    _, snap = snapshot_for()
    pool = snap.pools["rosi-site"]
    target_policy = snap.targets["rosi"]
    profile = target_policy.queues["long"]
    huge_mem = 2**63 - 1
    huge_profile = dataclasses.replace(
        profile,
        node=NodeShape(cpus=96, gpus=4, memory_mib=huge_mem),
        allocation=AllocationConfig(
            single_node="full", multi_node="full", max_nodes=2
        ),
        max_nodes=2,
        max_mem_mib_per_node=huge_mem,
        max_time_minutes=profile.max_time_minutes,
        default_time_minutes=profile.default_time_minutes,
    )
    new_target = dataclasses.replace(
        target_policy,
        queues=MappingProxyType({"long": huge_profile}),
    )
    new_snap = dataclasses.replace(
        snap,
        targets=MappingProxyType({"rosi": new_target}),
    )
    # One full node exactly reaches the charged limit and is accepted.
    one = plan_for(new_snap, queue="long")
    assert one.resources.memory_mib == huge_mem
    # Two nodes would exceed the charged limit; reject instead of wrapping.
    with pytest.raises(PlanInvalid, match="out of range"):
        plan_for(new_snap, queue="long", overrides={"nodes": 2})
    # The schema boundary rejects values above a single resource maximum too.
    with pytest.raises(PolicyError):
        plan_for(snap, queue="long", overrides={"nodes": 2**31})
    with pytest.raises(PolicyError):
        plan_for(snap, queue="long", overrides={"mem-per-node": huge_mem + 1})


# ---------------------------------------------------------------------------
# P04: raw parameters, conflicting sources, purity / no RPC, no inventory leak
# ---------------------------------------------------------------------------

def test_p04_plan_input_rejects_raw_parameters_and_forbidden_overrides():
    _, snap = snapshot_for()
    with pytest.raises(TypeError):
        PlanInput(principal="A", target="rosi", parameters={"set": {"nodes": 1}})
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
            plan_for(snap, queue="long", overrides={key: value})
        assert excinfo.value.code == "invalid_request"
    with pytest.raises(PolicyError) as excinfo:
        plan_for(snap, queue="long", overrides={"gpus-per-node": 2}, mode="bogus")
    assert excinfo.value.code == "invalid_request"


def test_p04_conflicting_aliases_in_policy_stages_rejected():
    for mutate in (
        lambda s: s["sbatch"].__setitem__("q", "debug"),
        lambda s: s["sbatch"].update({"nodes": 1, "n": 1}),
        lambda s: s["sbatch"].update({"mem": "1G", "mem-per-cpu": "1G"}),
        lambda s: s["sbatch"].update({"gres": "gpu:1", "gpus": 1}),
    ):
        raw = copy.deepcopy(base_raw())
        mutate(raw["targets"]["rosi"]["slurm"])
        with pytest.raises(ConfigError):
            parse_config(raw)


def test_p04_resolver_is_pure_no_rpc_and_deterministic(monkeypatch):
    def _boom(*_args, **_kwargs):
        raise AssertionError("resolver must not perform network or process I/O")

    monkeypatch.setattr(socket, "socket", _boom)
    monkeypatch.setattr(subprocess, "Popen", _boom)
    monkeypatch.setattr(subprocess, "run", _boom)
    cfg, snap = snapshot_for()
    original_revision = snap.revision
    request = dict(
        queue="long",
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


def test_p04_hidden_queue_denial_is_indistinguishable_for_direct_plan_calls():
    _, snap = snapshot_for()
    with pytest.raises(PolicyError) as hidden:
        plan_for(snap, principal="B", queue="long")
    with pytest.raises(PolicyError) as unknown:
        plan_for(snap, principal="B", queue="not-a-queue")
    assert hidden.value.code == unknown.value.code == "not_found"
    assert hidden.value.safe_message == unknown.value.safe_message
    assert "long" not in hidden.value.safe_message
    with pytest.raises(PolicyDenied):
        plan_for(snap, principal="nobody", queue="short")


# ---------------------------------------------------------------------------
# P05: policy change invalidates plan/grant binding (plan-side)
# ---------------------------------------------------------------------------

def test_p05_policy_change_invalidates_old_plan_and_grant_without_leak():
    raw_old = base_raw()
    _, snap_old = snapshot_for(raw_old)
    old_plan = plan_for(
        snap_old,
        queue="long",
        walltime="01:00:00",
        overrides={"gpus-per-node": 2},
    )
    old_summary = plan_summary(old_plan)
    assert old_plan.policy_revision == snap_old.revision
    assert old_plan.rendered.plan_digest == old_plan.plan_digest

    raw_new = base_raw()
    raw_new["targets"]["rosi"]["slurm"]["queues"]["long"]["max-time"] = "00:30:00"
    raw_new["targets"]["rosi"]["slurm"]["queues"]["long"]["default-time"] = "00:20:00"
    _, snap_new = snapshot_for(raw_new)
    assert snap_new.revision != snap_old.revision
    with pytest.raises(PlanInvalid):
        plan_for(
            snap_new,
            queue="long",
            walltime="01:00:00",
            overrides={"gpus-per-node": 2},
        )
    new_plan = plan_for(
        snap_new,
        queue="long",
        walltime="00:20:00",
        overrides={"gpus-per-node": 1},
    )
    assert new_plan.policy_revision == snap_new.revision
    assert new_plan.plan_digest != old_plan.plan_digest
    # The old snapshot's plan and rendered output stay internally consistent.
    verify_rendered_plan(old_plan, old_plan.rendered)
    assert plan_summary(old_plan) == old_summary
    # A policy revision mismatch cannot be attached to an old plan/argv.
    tampered = dataclasses.replace(
        old_plan, policy_revision=snap_new.revision
    )
    with pytest.raises(PlanInvalid):
        verify_rendered_plan(tampered, old_plan.rendered)
    # Revoking the queue grant denies the request without naming hidden queues.
    raw_revoked = base_raw()
    raw_revoked["clients"]["A"]["allowed_queues"]["rosi"] = ["short"]
    _, snap_revoked = snapshot_for(raw_revoked)
    with pytest.raises(PolicyError) as excinfo:
        plan_for(snap_revoked, queue="long")
    assert excinfo.value.code == "not_found"
    assert "long" not in excinfo.value.safe_message
    caps = snap_revoked.capabilities("A", "rosi")
    assert "long" not in json.dumps(caps.to_dict())


def test_p05_rendered_plan_bound_to_plan_digest_and_renderer_revision():
    _, snap = snapshot_for()
    plan = plan_for(snap, queue="long", overrides={"gpus-per-node": 2})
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
    plan = plan_for(snap, queue="long", overrides={"gpus-per-node": 2})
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


def _raw_with_test_policy() -> dict:
    raw = copy.deepcopy(base_raw())
    raw["clients"]["A"]["slurm_tests"] = {"rosi": ["gpu"]}
    raw["targets"]["rosi"]["slurm"]["tests"] = {
        "gpu": {
            "pairs": [{"account": "proj", "qos": "normal"}],
            "max-nodes": 2,
            "max-gpus-per-node": 4,
            "max-cpus-per-node": 96,
            "max-mem-per-node": "256000M",
            "max-time": "02:00:00",
        }
    }
    return raw


@pytest.mark.parametrize(
    ("use_site_account", "use_site_qos"),
    [(True, False), (False, True), (True, True)],
)
def test_site_default_test_plan_round_trips_effective_plan_resources_and_caps(
    use_site_account, use_site_qos
):
    concrete_raw = _raw_with_test_policy()
    concrete_snap = parse_config(concrete_raw).policy_snapshot
    assert concrete_snap is not None
    concrete = resolve_effective_plan(
        concrete_snap,
        PlanInput(
            principal="A",
            target="rosi",
            kind="private",
            queue="long",
        ),
        mode="test",
    )
    raw = _raw_with_test_policy()
    profile = raw["targets"]["rosi"]["slurm"]["queues"]["long"]
    if use_site_account:
        profile.pop("account")
        profile["use-site-account"] = True
    if use_site_qos:
        profile.pop("qos")
        profile["use-site-qos"] = True
    snap = parse_config(raw).policy_snapshot
    assert snap is not None
    plan = resolve_effective_plan(
        snap,
        PlanInput(
            principal="A",
            target="rosi",
            kind="private",
            queue="long",
        ),
        mode="test",
    )
    assert isinstance(plan.resources, ResourceVector)
    assert plan.resources == concrete.resources
    assert plan.node_shape == concrete.node_shape
    assert plan.allocation_mode == concrete.allocation_mode
    assert plan.association.account == (None if use_site_account else "proj")
    assert plan.association.use_site_account is use_site_account
    assert plan.association.qos == (None if use_site_qos else "normal")
    assert plan.association.use_site_qos is use_site_qos
    assert plan.plan_digest != concrete.plan_digest
    rendered = plan.rendered
    assert rendered.mode == "test_only"
    assert rendered.sbatch_argv[-1] == "--test-only"
    account_present = any(
        arg == "--account" or arg.startswith("--account=") or arg.startswith("-A")
        for arg in rendered.sbatch_argv
    )
    qos_present = any(
        arg == "--qos" or arg.startswith("--qos=") or arg.startswith("-q")
        for arg in rendered.sbatch_argv
    )
    assert account_present is (not use_site_account)
    assert qos_present is (not use_site_qos)
    verify_rendered_plan(plan, rendered)
    test_only = render_plan(plan, mode="test_only")
    assert test_only.sbatch_argv == rendered.sbatch_argv
    assert test_only.srun_argv == rendered.srun_argv
    assert test_only.sbatch_script == rendered.sbatch_script
    assert test_only.plan_digest == plan.plan_digest
    summary = plan_summary(plan)
    assert summary["resources"] == {
        "nodes": plan.resources.nodes,
        "gpus": plan.resources.gpus,
        "cpus": plan.resources.cpus,
        "memory_mib": plan.resources.memory_mib,
    }
    assert summary["association"] == {
        "account": None if use_site_account else "proj",
        "use_site_account": use_site_account,
        "qos": None if use_site_qos else "normal",
        "use_site_qos": use_site_qos,
    }
    caps = snap.capabilities("A", "rosi")
    assert caps.queue_profiles["long"]["use_site_account"] is use_site_account
    assert caps.queue_profiles["long"]["use_site_qos"] is use_site_qos
    assert caps.scheduler_test is True


def test_test_only_removes_submission_only_protocol_flags():
    # A legacy target may carry protocol options in its configured stages; the
    # test-only variant strips those families and keeps allocation options.
    legacy = {
        "clients": {"A": {"token": "tok", "targets": ["legacy"]}},
        "targets": {
            "legacy": {
                "transport": "direct",
                "user": "agent",
                "container": {
                    "runtime": "apptainer",
                    "storage-root": "/scratch/agent/computemcp",
                    "image": "docker://ubuntu:24.04",
                },
                "node": {"cpus": 96, "gpus": 4, "memory": "256000M"},
                "allocation": {
                    "single-node": "gpu-proportional",
                    "max-nodes": 1,
                },
                "slurm": {
                    "sbatch": {
                        "partition": "gpu",
                        "account": "proj",
                        "qos": "normal",
                        "time": "01:00:00",
                        "ntasks-per-node": 1,
                        "job-name": "fixed-name",
                        "comment": "fixed-comment",
                        "output": "/tmp/out.log",
                        "error": "/tmp/err.log",
                    },
                    "sbatch-map": {
                        "nodes": "nodes",
                        "gpus-per-node": "gres",
                        "cpus-per-node": "cpus-per-task",
                        "memory-per-node": "mem",
                    },
                    "srun": {"ntasks-per-node": 1},
                    "srun-map": {"nodes": "nodes", "cpus-per-node": "cpus-per-task"},
                },
            }
        },
    }
    _, snap = snapshot_for(legacy)
    plan = plan_for(snap, target="legacy", queue=None)
    submit = plan.rendered
    for prefix in (
        "--job-name=",
        "--comment=",
        "--output=",
        "--error=",
    ):
        assert any(a.startswith(prefix) for a in submit.sbatch_argv)
    test_only = render_plan(plan, mode="test_only")
    assert test_only.sbatch_argv[-1] == "--test-only"
    for arg in test_only.sbatch_argv:
        for forbidden in (
            "--parsable",
            "--job-name",
            "--comment",
            "--output",
            "--error",
        ):
            assert not arg.startswith(forbidden)
    expected_allocation = tuple(
        arg
        for arg in submit.sbatch_argv
        if not arg.startswith(
            ("--parsable", "--job-name", "--comment", "--output", "--error")
        )
    )
    assert test_only.sbatch_argv[:-1] == expected_allocation
    assert test_only.srun_argv == submit.srun_argv
    verify_rendered_plan(plan, test_only)


def test_test_only_verify_rejects_protocol_tampering():
    _, snap = snapshot_for()
    plan = plan_for(snap, queue="long", overrides={"gpus-per-node": 2})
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


def test_verify_rendered_plan_checks_fixed_options_mappings_uniqueness_bounds():
    _, snap = snapshot_for()
    plan = plan_for(snap, queue="long", overrides={"gpus-per-node": 2})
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


def test_verify_rendered_plan_rejects_zero_gpu_leak_and_cpu_flag_mismatch():
    _, snap = snapshot_for(add_cpu_queue(base_raw()))
    plan = plan_for(snap, queue="cpu")
    rendered = plan.rendered
    assert not any("gpu" in a or "gres" in a for a in rendered.sbatch_argv)
    for bad_argv in (
        rendered.sbatch_argv + ("--gres=gpu:1",),
        rendered.sbatch_argv + ("--gpus-per-node=1",),
        rendered.sbatch_argv + ("--mem-per-cpu=1G",),
    ):
        with pytest.raises(PlanInvalid):
            verify_rendered_plan(
                plan, replace_rendered(rendered, sbatch_argv=bad_argv)
            )


def test_plan_summary_is_sanitized_deterministic_and_structured():
    _, snap = snapshot_for()
    plan = plan_for(snap, queue="long", overrides={"gpus-per-node": 2})
    summary = plan_summary(plan)
    dumped = json.dumps(summary, sort_keys=True)
    assert "secret-a" not in dumped
    assert "secret-b" not in dumped
    assert "token" not in dumped.lower()
    assert "sbatch_script" not in summary
    for forbidden in ("stdout", "stderr", "diagnostics", "scheduler_output"):
        assert forbidden not in summary
    assert summary["queue"] == "long"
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


# ---------------------------------------------------------------------------
# CR2: canonical managed submission binding (comment/script/settings)
# ---------------------------------------------------------------------------


def test_cr2_bind_submit_rendering_adds_comment_and_binds_script():
    _, snap = snapshot_for()
    plan = plan_for(snap, queue="long", overrides={"gpus-per-node": 2})
    settings_path = "/scratch/agent/rosi/state/jobs/job-1/srun-rosi.settings"
    token = "cmcp-0123456789abcdef"
    rendered = bind_submit_rendering(
        plan,
        managed_job_id="job-1",
        correlation_token=token,
        settings_path=settings_path,
    )
    assert rendered.mode == "submit"
    assert rendered.plan_digest == plan.plan_digest
    assert rendered.managed_job_id == "job-1"
    assert rendered.correlation_token == token
    assert rendered.settings_path == settings_path
    assert rendered.job_name == "computemcp-job-1"
    assert "--comment=" + token in rendered.sbatch_argv
    assert "--job-name=computemcp-job-1" in rendered.sbatch_argv
    assert rendered.sbatch_argv[-1] == "--parsable"
    assert rendered.sbatch_argv.count("--comment=" + token) == 1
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
    assert "--comment=" + token not in test_only.sbatch_argv
    assert test_only.sbatch_script == trusted


def test_cr2_submit_binding_rejects_tampering_and_invalid_inputs():
    _, snap = snapshot_for()
    plan = plan_for(snap, queue="long", overrides={"gpus-per-node": 2})
    settings_path = "/scratch/agent/rosi/state/jobs/job-1/srun-rosi.settings"
    token = "cmcp-0123456789abcdef"
    rendered = bind_submit_rendering(
        plan,
        managed_job_id="job-1",
        correlation_token=token,
        settings_path=settings_path,
    )
    tampered_argv = tuple(
        arg.replace("--comment=" + token, "--comment=other")
        for arg in rendered.sbatch_argv
    )
    bad_renders = [
        replace_rendered(rendered, sbatch_argv=tampered_argv),
        replace_rendered(rendered, correlation_token="cmcp-other"),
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
            rendered,
            sbatch_argv=tuple(a for a in rendered.sbatch_argv if not a.startswith("--comment=")),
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
                correlation_token=token,
                settings_path=bad_path,
            )
    with pytest.raises(PlanInvalid):
        bind_submit_rendering(
            plan,
            managed_job_id="job-1",
            correlation_token="bad token",
            settings_path=settings_path,
        )
    # Template rendering still works without per-job identity.
    assert "--comment=" + token not in plan.rendered.sbatch_argv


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
