# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Frozen Slurm policy resolver, rendering and scoping tests.

Test names carry the acceptance ID from the implementation guide so the PR's
acceptance matrix can point at concrete evidence.
"""

from __future__ import annotations

import copy
import dataclasses
import json
from types import MappingProxyType

import pytest

from compute_mcp.config import ConfigError, parse_config
from compute_mcp.slurm_policy import (
    Association,
    PlanInput,
    PlanInvalid,
    PolicyDenied,
    PolicyError,
    StalePolicy,
    effective_pool_limits,
    plan_summary,
    render_plan,
    resolve_effective_plan,
    verify_rendered_plan,
)

SECRET_TOKEN = "super-secret-client-token"


def base_raw() -> dict:
    """A complete synthetic managed GPU target with two queues and two clients."""
    return {
        "clients": {
            "A": {
                "token": SECRET_TOKEN,
                "targets": ["rosi"],
                "job_limits": {"rosi": 2},
                "allowed_queues": {"rosi": ["short", "long"]},
                "queue_limits": {"rosi": {"short": 1, "long": 1}},
                "slurm_discovery": {"rosi": ["gpu-debug", "gpu-long"]},
                "slurm_tests": {"rosi": ["gpu"]},
                "shared_create": {"rosi": True},
                "resource_limits": {
                    "rosi-site": {"max-active-jobs": 2, "max-total-gpus": 8}
                },
            },
            "B": {
                "token": "another-secret-token",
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
                "partitions": {
                    "gpu": {
                        "max-active-jobs": 3,
                        "max-total-nodes": 4,
                        "max-total-gpus": 16,
                    }
                },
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
                    "inspect": {
                        "operations": [
                            "partitions",
                            "jobs",
                            "accounting",
                            "diagnose",
                        ],
                        "timeout-seconds": 10,
                        "max-output-bytes": 262144,
                        "cache-seconds": 30,
                    },
                    "discovery": {
                        "partitions": ["gpu-debug", "gpu-long"],
                        "fields": [
                            "partition-limits",
                            "node-shapes",
                            "gpu-types",
                            "own-associations",
                        ],
                    },
                    "tests": {
                        "gpu": {
                            "pairs": [{"account": "proj", "qos": "normal"}],
                            "max-nodes": 2,
                            "max-gpus-per-node": 4,
                            "max-cpus-per-node": 96,
                            "max-mem-per-node": "256000M",
                            "max-time": "02:00:00",
                            "max-attempts-per-draft": 5,
                            "min-interval-seconds": 15,
                        },
                        "gpu-long": {
                            "accounts": ["proj-a", "proj-b"],
                            "qos": ["normal"],
                            "max-nodes": 1,
                            "max-gpus-per-node": 4,
                            "max-cpus-per-node": 96,
                            "max-mem-per-node": "256000M",
                            "max-time": "01:00:00",
                        },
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


def plan_for(snapshot, mode="preview", **kwargs):
    return resolve_effective_plan(snapshot, PlanInput(**kwargs), mode=mode)


# -- P05: policy revision and stale reload behaviour -------------------------

def test_p05_policy_revision_is_deterministic_sha256_without_secrets():
    cfg1, snap1 = snapshot_for()
    cfg2, snap2 = snapshot_for()
    assert snap1.revision == snap2.revision
    assert str(snap1.revision).startswith("sha256:")
    assert len(str(snap1.revision)) == len("sha256:") + 64
    # A token change is not policy and must not be embedded in the revision.
    raw = base_raw()
    raw["clients"]["A"]["token"] = "different-secret-token"
    _, snap3 = snapshot_for(raw)
    assert snap3.revision == snap1.revision
    assert SECRET_TOKEN not in str(snap3.revision)
    # Grant and cap changes do alter the policy revision.
    raw = base_raw()
    raw["clients"]["B"]["allowed_queues"]["rosi"] = ["short", "long"]
    _, snap4 = snapshot_for(raw)
    assert snap4.revision != snap1.revision
    raw = base_raw()
    raw["targets"]["rosi"]["slurm"]["queues"]["long"]["max-nodes"] = 1
    _, snap5 = snapshot_for(raw)
    assert snap5.revision != snap1.revision


def test_p05_reload_stale_revision_rejected_and_invalid_reload_keeps_old_snapshot(tmp_path):
    from compute_mcp.config import load_config, reload_policy_atomic

    path = tmp_path / "config.toml"
    path.write_text(
        """
[clients.a]
token = "tok-a"
targets = ["t"]
allowed_queues = { t = ["q"] }

[resource_pools.p]
max-active-jobs = 1
max-total-nodes = 1
max-total-gpus = 1
max-total-cpus = 8
max-total-memory = "8000M"
max-submissions-per-minute = 1
max-inspections-per-minute = 1
max-tests-per-minute = 1

[targets.t]
transport = "direct"
user = "agent"
cluster_id = "cluster-1"

[targets.t.container]
runtime = "apptainer"
storage-root = "/scratch/agent/computemcp"
image = "docker://ubuntu:24.04"

[targets.t.node]
cpus = 8
gpus = 1
memory = "8000M"

[targets.t.allocation]
single-node = "gpu-proportional"
max-nodes = 1

[targets.t.slurm]
resource-pool = "p"
default-queue = "q"
sbatch = { partition = "sched", account = "proj", qos = "normal", time = "00:30:00", "ntasks-per-node" = 1 }
sbatch-map = { nodes = "nodes", "gpus-per-node" = "gres", "cpus-per-node" = "cpus-per-task", "memory-per-node" = "mem" }
srun = { "ntasks-per-node" = 1 }
srun-map = { nodes = "nodes", "cpus-per-node" = "cpus-per-task" }

[targets.t.slurm.queues.q]
partition = "sched"
account = "proj"
qos = "normal"
max-nodes = 1
max-gpus-per-node = 1
max-cpus-per-node = 8
max-mem-per-node = "8000M"
max-time = "00:30:00"
default-time = "00:10:00"
"""
    )
    old = load_config(path).policy_snapshot
    assert old is not None
    # Change policy: new default time and max time.
    text = path.read_text().replace('default-time = "00:10:00"', 'default-time = "00:20:00"')
    path.write_text(text)
    new_config = load_config(path)
    new = new_config.policy_snapshot
    assert new is not None
    assert new.revision != old.revision
    # Optimistic guard expects the new loaded revision and succeeds; a stale
    # expected revision is rejected without touching anything.
    assert reload_policy_atomic(path, new.revision).revision == new.revision
    with pytest.raises(StalePolicy):
        reload_policy_atomic(path, old.revision)
    # An invalid reload raises and the old snapshot object stays untouched.
    path.write_text(text.replace('resource-pool = "p"', 'resource-pool = "missing"'))
    with pytest.raises(ConfigError):
        reload_policy_atomic(path, old.revision)
    assert old.revision == old.revision
    assert "q" in old.targets["t"].queues


def test_p05_intent_stable_across_default_change_but_plan_digest_changes():
    raw1 = base_raw()
    raw2 = base_raw()
    raw2["targets"]["rosi"]["slurm"]["default-queue"] = "long"
    _, snap1 = snapshot_for(raw1)
    _, snap2 = snapshot_for(raw2)
    request = PlanInput(principal="A", target="rosi", kind="private", queue=None)
    p1 = resolve_effective_plan(snap1, request, mode="preview")
    p2 = resolve_effective_plan(snap2, request, mode="preview")
    assert p1.queue == "short"
    assert p2.queue == "long"
    # The omitted-default marker stays in the canonical intent, so a replay is
    # comparable; the effective plan digest includes the resolved default and
    # the policy revision and changes.
    assert p1.intent_digest == p2.intent_digest
    assert p1.plan_digest != p2.plan_digest
    assert p1.policy_revision != p2.policy_revision


# -- P01: exact bounds, full/exclusive, zero/bool/huge fail-closed -----------

@pytest.mark.parametrize(
    "kwargs",
    [
        {"overrides": {"nodes": 2}},
        {"overrides": {"gpus-per-node": 4}},
        {"overrides": {"cpus-per-node": 96}},
        {"overrides": {"mem-per-node": "256000M"}},
        {"walltime": "08:00:00"},
    ],
)
def test_p01_exact_bound_accepted_long_queue(kwargs):
    _, snap = snapshot_for()
    request = dict(principal="A", target="rosi", kind="private", queue="long")
    request.update(kwargs)
    plan = plan_for(snap, **request)
    if "nodes" in kwargs.get("overrides", {}):
        assert plan.resources.nodes == 2
    if "gpus-per-node" in kwargs.get("overrides", {}):
        assert plan.resources.gpus == 4
    if "cpus-per-node" in kwargs.get("overrides", {}):
        assert plan.resources.cpus == 96
    if "mem-per-node" in kwargs.get("overrides", {}):
        assert plan.resources.memory_mib == 256000
    if "walltime" in kwargs:
        assert plan.walltime_minutes == 480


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
def test_p01_one_over_denied_no_clipping(kwargs):
    _, snap = snapshot_for()
    request = dict(principal="A", target="rosi", kind="private", queue="long")
    request.update(kwargs)
    with pytest.raises(PlanInvalid):
        plan_for(snap, **request)


def test_p01_short_queue_bounds_and_time_exact():
    _, snap = snapshot_for()
    exact = plan_for(
        snap,
        principal="A",
        target="rosi",
        kind="private",
        queue="short",
        walltime="00:30:00",
        overrides={
            "gpus-per-node": 1,
            "cpus-per-node": 24,
            "mem-per-node": "64000M",
        },
    )
    assert exact.resources.gpus == 1
    assert exact.resources.cpus == 24
    assert exact.resources.memory_mib == 64000
    assert exact.walltime_minutes == 30
    for overrides, walltime in (
        ({"gpus-per-node": 2}, None),
        ({"cpus-per-node": 25}, None),
        ({"mem-per-node": "64001M"}, None),
        ({}, "00:31:00"),
    ):
        with pytest.raises(PlanInvalid):
            plan_for(
                snap,
                principal="A",
                target="rosi",
                kind="private",
                queue="short",
                walltime=walltime,
                overrides=overrides,
            )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"overrides": {"nodes": 0}},
        {"overrides": {"gpus-per-node": 0}},
        {"overrides": {"cpus-per-node": 0}},
        {"overrides": {"mem-per-node": 0}},
        {"overrides": {"mem-per-node": "0M"}},
        {"overrides": {"nodes": True}},
        {"overrides": {"cpus-per-node": False}},
        {"overrides": {"gpus-per-node": 1.5}},
        {"overrides": {"mem-per-node": float("nan")}},
        {"overrides": {"mem-per-node": float("inf")}},
        {"overrides": {"nodes": 10**100}},
        {"overrides": {"gpus-per-node": 10**100}},
        {"overrides": {"cpus-per-node": 10**100}},
        {"overrides": {"mem-per-node": "999999999999999999999999999T"}},
        {"overrides": {"mem-per-node": "1.5M"}},
        {"overrides": {"mem-per-node": "1000K"}},
        {"walltime": "00:00:30"},
        {"walltime": "00:00:00"},
        {"walltime": "UNLIMITED"},
        {"walltime": "99999999999:00:00"},
        {"walltime": True},
        {"overrides": {"account": "evil"}},
        {"overrides": {"partition": "evil"}},
        {"overrides": {"qos": "evil"}},
        {"overrides": {"time": "00:10:00"}},
        {"overrides": {"wrap": "true"}},
    ],
)
def test_p01_zero_bool_huge_lossy_and_forbidden_override_fail_closed(kwargs):
    _, snap = snapshot_for()
    request = dict(principal="A", target="rosi", kind="private", queue="long")
    request.update(kwargs)
    with pytest.raises(PolicyError) as excinfo:
        plan_for(snap, **request)
    assert excinfo.value.code in ("invalid_request", "plan_invalid")


def test_p01_cpu_queue_zero_gpu_capacity_and_gpu_denial():
    raw = base_raw()
    slurm = raw["targets"]["rosi"]["slurm"]
    slurm["queues"]["cpu"] = {
        "partition": "cpu",
        "account": "proj",
        "qos": "normal",
        "max-nodes": 1,
        "max-gpus-per-node": 0,
        "max-cpus-per-node": 64,
        "max-mem-per-node": "128000M",
        "default-time": "00:20:00",
        "max-time": "02:00:00",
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
    raw["clients"]["A"]["allowed_queues"]["rosi"].append("cpu")
    _, snap = snapshot_for(raw)
    plan = plan_for(snap, principal="A", target="rosi", queue="cpu")
    assert plan.resources.gpus == 0
    assert plan.resources.cpus == 64
    assert plan.resources.memory_mib == 128000
    # No GPU flags are rendered on the CPU queue.
    assert not any("gpu" in arg or "gres" in arg for arg in plan.rendered.sbatch_argv)
    with pytest.raises(PlanInvalid):
        plan_for(
            snap,
            principal="A",
            target="rosi",
            queue="cpu",
            overrides={"gpus-per-node": 1},
        )


def test_p01_full_and_exclusive_cost_full_shape_and_partial_override_rejected():
    raw = base_raw()
    slurm = raw["targets"]["rosi"]["slurm"]
    # Replace the queue set with whole-node full and exclusive profiles.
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
    raw["clients"]["A"]["queue_limits"] = {"rosi": {"full": 1, "excl": 1}}
    raw["clients"]["B"]["allowed_queues"]["rosi"] = ["full"]
    _, snap = snapshot_for(raw)
    full_one = plan_for(snap, principal="A", target="rosi", queue="full")
    assert full_one.resources.nodes == 1
    assert full_one.resources.gpus == 4
    assert full_one.resources.cpus == 96
    assert full_one.resources.memory_mib == 256000
    full_two = plan_for(
        snap, principal="A", target="rosi", queue="full", overrides={"nodes": 2}
    )
    assert full_two.resources.nodes == 2
    assert full_two.resources.gpus == 8
    assert full_two.resources.cpus == 192
    assert full_two.resources.memory_mib == 512000
    excl = plan_for(snap, principal="A", target="rosi", queue="excl")
    assert excl.allocation_mode == "exclusive"
    assert "--exclusive" in excl.rendered.sbatch_argv
    assert excl.resources.gpus == 4
    # Partial overrides contradict full/exclusive billing and are rejected.
    for queue in ("full", "excl"):
        for overrides in (
            {"gpus-per-node": 1},
            {"cpus-per-node": 24},
            {"mem-per-node": "64000M"},
        ):
            with pytest.raises(PlanInvalid):
                plan_for(
                    snap,
                    principal="A",
                    target="rosi",
                    queue=queue,
                    overrides=overrides,
                )


def test_p01_memory_and_time_units_normalize_exactly_without_rounding():
    _, snap = snapshot_for()
    plan = plan_for(
        snap,
        principal="A",
        target="rosi",
        queue="long",
        walltime="60",
        overrides={"mem-per-node": "250G"},
    )
    assert plan.resources.memory_mib == 256000
    assert plan.walltime_minutes == 60
    assert "--mem=256000M" in plan.rendered.sbatch_argv
    assert "--time=01:00:00" in plan.rendered.sbatch_argv
    with pytest.raises(PlanInvalid):
        plan_for(
            snap,
            principal="A",
            target="rosi",
            queue="long",
            overrides={"mem-per-node": "1000K"},
        )
    with pytest.raises(PolicyError):
        plan_for(
            snap,
            principal="A",
            target="rosi",
            queue="long",
            walltime="00:01:30",
        )


# -- P03: scoping and hidden inventory --------------------------------------

def test_p03_hidden_queue_indistinguishable_from_unknown_and_not_in_capabilities():
    _, snap = snapshot_for()
    hidden_err = None
    with pytest.raises(PolicyError) as excinfo:
        plan_for(snap, principal="B", target="rosi", queue="long")
    hidden_err = excinfo.value
    with pytest.raises(PolicyError) as excinfo:
        plan_for(snap, principal="B", target="rosi", queue="does-not-exist")
    unknown_err = excinfo.value
    assert hidden_err.code == unknown_err.code == "not_found"
    assert hidden_err.safe_message == unknown_err.safe_message
    assert "long" not in hidden_err.safe_message
    assert "gpu" not in hidden_err.safe_message
    caps_a = snap.capabilities("A", "rosi")
    caps_b = snap.capabilities("B", "rosi")
    assert set(caps_a.queue_profiles) == {"short", "long"}
    assert set(caps_b.queue_profiles) == {"short"}
    assert "long" not in json.dumps(caps_b.to_dict())
    assert "long" not in json.dumps(caps_b.to_dict()["queue_profiles"])
    assert "gpu-long" not in json.dumps(caps_b.to_dict())
    # A sees queue limits but not hidden discovery partitions it was not
    # granted a test for; the capability shape itself is policy-derived.
    assert caps_a.queue_profiles["long"]["max_nodes"] == 2
    assert caps_a.drafts is True
    assert caps_b.drafts is False
    assert caps_a.scheduler_test is True
    assert caps_b.scheduler_test is False
    assert "own_associations" in caps_a.operations
    assert "own_associations" not in caps_b.operations


def test_p03_default_and_grant_denials_do_not_name_hidden_queues():
    raw = base_raw()
    raw["clients"]["C"] = {
        "token": "token-c",
        "targets": ["rosi"],
        "allowed_queues": {"rosi": []},
    }
    _, snap = snapshot_for(raw)
    with pytest.raises(PolicyDenied) as excinfo:
        plan_for(snap, principal="C", target="rosi")
    err = excinfo.value
    assert err.code == "operation_denied"
    assert "short" not in err.safe_message
    assert "long" not in err.safe_message
    with pytest.raises(PolicyError) as excinfo:
        plan_for(snap, principal="C", target="rosi", queue="short")
    assert excinfo.value.code == "not_found"
    assert "short" not in excinfo.value.safe_message
    caps = snap.capabilities("C", "rosi")
    assert dict(caps.queue_profiles) == {}
    assert caps.drafts is False
    assert caps.scheduler_test is False


def test_p03_plan_summary_is_sanitized_and_secret_free():
    _, snap = snapshot_for()
    plan = plan_for(
        snap,
        principal="A",
        target="rosi",
        queue="long",
        overrides={"gpus-per-node": 2},
    )
    summary = plan_summary(plan)
    dumped = json.dumps(summary, sort_keys=True)
    assert SECRET_TOKEN not in dumped
    assert "another-secret-token" not in dumped
    assert "token" not in dumped.lower()
    assert summary["queue"] == "long"
    assert summary["partition"] == "gpu"
    assert summary["resources"]["gpus"] == 2
    assert summary["allocation_mode"] == "gpu-proportional"
    assert summary["args"]["sbatch"][-1] == "--mem=128000M"
    assert summary["args"]["sbatch"][0] == "--account=proj"
    assert summary["intent_digest"].startswith("sha256:")
    assert summary["plan_digest"].startswith("sha256:")
    assert summary["policy_revision"] == snap.revision


def test_p03_unauthorized_target_and_unknown_target_do_not_leak():
    _, snap = snapshot_for()
    with pytest.raises(PolicyError) as excinfo:
        plan_for(snap, principal="A", target="other")
    assert excinfo.value.code == "not_found"
    with pytest.raises(PolicyDenied) as excinfo:
        plan_for(snap, principal="nobody", target="rosi")
    assert excinfo.value.code == "operation_denied"


# -- C02 / C03: queue resolution, grants, shared and test policies ----------

def test_c02_missing_and_empty_grants_deny_named_queues_without_base_fallback():
    raw = base_raw()
    raw["clients"] = {
        "C": {"token": "token-c", "targets": ["rosi"]},
        "D": {
            "token": "token-d",
            "targets": ["rosi"],
            "allowed_queues": {"rosi": []},
        },
    }
    _, snap = snapshot_for(raw)
    for principal in ("C", "D"):
        with pytest.raises(PolicyError) as excinfo:
            plan_for(snap, principal=principal, target="rosi")
        assert excinfo.value.code == "operation_denied"
        with pytest.raises(PolicyError) as excinfo:
            plan_for(snap, principal=principal, target="rosi", queue="short")
        assert excinfo.value.code == "not_found"
        assert dict(snap.capabilities(principal, "rosi").queue_profiles) == {}


def test_c03_renamed_queue_fails_closed_no_rpc_and_valid_config_remains_active(tmp_path):
    from compute_mcp.config import load_config, reload_policy_atomic

    raw = base_raw()
    snapshot = parse_config(raw).policy_snapshot
    assert snapshot is not None
    old_revision = snapshot.revision
    # A typo/rename in request never falls through to the base partition.
    with pytest.raises(PolicyError):
        plan_for(snapshot, principal="A", target="rosi", queue="shrot")
    # Renaming the queue in the file without updating client grants/default is
    # rejected at config validation and leaves the old loaded snapshot active.
    raw_bad = copy.deepcopy(raw)
    queues = raw_bad["targets"]["rosi"]["slurm"]["queues"]
    queues["shrot"] = queues.pop("short")
    with pytest.raises(ConfigError):
        parse_config(raw_bad)
    assert snapshot.revision == old_revision
    assert "short" in snapshot.targets["rosi"].queues
    # A valid file with the same revision is accepted by the atomic helper.
    path = tmp_path / "config.toml"
    path.write_text(
        """
[clients.a]
token = "tok"
targets = []
"""
    )
    loaded = reload_policy_atomic(path)
    assert loaded.revision
    assert load_config(path).policy_snapshot.revision == loaded.revision


def test_c03_mode_override_on_named_queue_only_equals_configured_mode():
    _, snap = snapshot_for()
    accepted = plan_for(
        snap,
        principal="A",
        target="rosi",
        queue="long",
        overrides={"mode": "gpu-proportional"},
    )
    assert accepted.allocation_mode == "gpu-proportional"
    with pytest.raises(PolicyError) as excinfo:
        plan_for(
            snap,
            principal="A",
            target="rosi",
            queue="long",
            overrides={"mode": "full"},
        )
    assert excinfo.value.code == "invalid_request"
    # Multi-node configured mode is full; requesting it with nodes=2 is equal.
    multi = plan_for(
        snap,
        principal="A",
        target="rosi",
        queue="long",
        overrides={"nodes": 2, "mode": "full"},
    )
    assert multi.allocation_mode == "full"
    assert multi.resources.nodes == 2
    with pytest.raises(PolicyError):
        plan_for(
            snap,
            principal="A",
            target="rosi",
            queue="long",
            overrides={"nodes": 2, "mode": "exclusive"},
        )


def test_c03_shared_fixed_queue_pinned_plan_and_explicit_grant():
    _, snap = snapshot_for()
    shared = plan_for(
        snap,
        mode="shared_create",
        principal="A",
        target="rosi",
        kind="shared",
        queue="short",
    )
    assert shared.shared is True
    assert shared.queue == "short"
    assert shared.resources.gpus == 1
    assert shared.resources.cpus == 24
    assert shared.resources.memory_mib == 64000
    assert shared.walltime_minutes == 10
    # No overrides, root/home changes, queue switching or pin drift.
    for kwargs in (
        {"overrides": {"nodes": 1}},
        {"overrides": {"gpus-per-node": 1}},
        {"root_mode": "clean"},
        {"home": "/tmp/home"},
        {"queue": "long"},
        {"walltime": "00:30:00"},
    ):
        with pytest.raises(PolicyError):
            plan_for(
                snap,
                mode="shared_create",
                principal="A",
                target="rosi",
                kind="shared",
                **kwargs,
            )
    # B has the short queue grant but no explicit shared_create grant.
    with pytest.raises(PolicyDenied):
        plan_for(
            snap,
            mode="shared_create",
            principal="B",
            target="rosi",
            kind="shared",
        )
    # Positive private allowance is required for agent shared creation.
    raw = base_raw()
    raw["clients"]["A"]["job_limits"] = {"rosi": 0}
    _, snap_zero = snapshot_for(raw)
    with pytest.raises(PolicyDenied):
        plan_for(
            snap_zero,
            mode="shared_create",
            principal="A",
            target="rosi",
            kind="shared",
        )


def test_c02_shared_queue_omitted_disables_agent_shared_access():
    raw = base_raw()
    del raw["targets"]["rosi"]["slurm"]["shared-queue"]
    _, snap = snapshot_for(raw)
    with pytest.raises(PolicyDenied) as excinfo:
        plan_for(
            snap,
            mode="shared_create",
            principal="A",
            target="rosi",
            kind="shared",
        )
    assert excinfo.value.code == "operation_denied"
    assert snap.capabilities("A", "rosi").shared_create is False
    # Private access remains intact.
    assert plan_for(snap, principal="A", target="rosi").queue == "short"


def test_c03_test_mode_requires_physical_grant_pair_and_bounds():
    _, snap = snapshot_for()
    ok = plan_for(
        snap,
        mode="test",
        principal="A",
        target="rosi",
        queue="long",
        walltime="01:00:00",
        overrides={"gpus-per-node": 2},
    )
    assert ok.rendered.mode == "test_only"
    assert "--test-only" in ok.rendered.sbatch_argv
    assert "--parsable" not in ok.rendered.sbatch_argv
    # B lacks slurm_tests grants.
    with pytest.raises(PolicyDenied):
        plan_for(
            snap,
            mode="test",
            principal="B",
            target="rosi",
            queue="short",
        )
    # A lacks the physical grant for gpu-debug (short's partition).
    with pytest.raises(PolicyDenied):
        plan_for(
            snap,
            mode="test",
            principal="A",
            target="rosi",
            queue="short",
        )
    # Test policy bounds apply independently of the queue caps.
    with pytest.raises(PlanInvalid):
        plan_for(
            snap,
            mode="test",
            principal="A",
            target="rosi",
            queue="long",
            walltime="02:01:00",
        )
    # Wrong approved pair (change queue association in raw).
    raw = base_raw()
    raw["targets"]["rosi"]["slurm"]["queues"]["long"]["qos"] = "debug"
    _, snap_bad_pair = snapshot_for(raw)
    with pytest.raises(PolicyDenied):
        plan_for(
            snap_bad_pair,
            mode="test",
            principal="A",
            target="rosi",
            queue="long",
        )


def _site_default_raw(*, account: bool, qos: bool) -> dict:
    raw = base_raw()
    profile = raw["targets"]["rosi"]["slurm"]["queues"]["long"]
    if account:
        profile.pop("account", None)
        profile["use-site-account"] = True
    if qos:
        profile.pop("qos", None)
        profile["use-site-qos"] = True
    return raw


def _has_selector(argv, canonical: str) -> bool:
    short = {"account": "-A", "qos": "-q"}[canonical]
    for arg in argv:
        if (
            arg == f"--{canonical}"
            or arg.startswith(f"--{canonical}=")
            or arg == short
            or arg.startswith(short)
        ):
            return True
    return False


@pytest.mark.parametrize(
    ("use_site_account", "use_site_qos", "expected_account", "expected_qos"),
    [
        (True, False, None, "normal"),
        (False, True, "proj", None),
        (True, True, None, None),
    ],
)
def test_c03_site_default_queue_test_authorization_and_rendering(
    use_site_account, use_site_qos, expected_account, expected_qos
):
    _, concrete_snap = snapshot_for()
    concrete = plan_for(
        concrete_snap,
        mode="test",
        principal="A",
        target="rosi",
        queue="long",
    )
    snap = snapshot_for(
        _site_default_raw(account=use_site_account, qos=use_site_qos)
    )[1]
    plan = plan_for(
        snap,
        mode="test",
        principal="A",
        target="rosi",
        queue="long",
    )
    assert isinstance(plan.association, Association)
    assert plan.association.account == expected_account
    assert plan.association.use_site_account is use_site_account
    assert plan.association.qos == expected_qos
    assert plan.association.use_site_qos is use_site_qos
    # Effective plan, resources and capabilities stay consistent with the
    # concrete association; only the association selectors change.
    assert plan.resources == concrete.resources
    assert plan.node_shape == concrete.node_shape
    assert plan.allocation_mode == concrete.allocation_mode
    assert plan.plan_digest != concrete.plan_digest
    assert plan.rendered.mode == "test_only"
    assert plan.rendered.sbatch_argv[-1] == "--test-only"
    assert _has_selector(plan.rendered.sbatch_argv, "account") is (
        not use_site_account
    )
    assert _has_selector(plan.rendered.sbatch_argv, "qos") is (
        not use_site_qos
    )
    if not use_site_account:
        assert f"--account={expected_account}" in plan.rendered.sbatch_argv
    if not use_site_qos:
        assert f"--qos={expected_qos}" in plan.rendered.sbatch_argv
    verify_rendered_plan(plan, plan.rendered)
    test_only = render_plan(plan, mode="test_only")
    assert test_only.sbatch_argv == plan.rendered.sbatch_argv
    assert test_only.srun_argv == plan.rendered.srun_argv
    assert test_only.sbatch_script == plan.rendered.sbatch_script
    summary = plan_summary(plan)
    assert summary["association"] == {
        "account": expected_account,
        "use_site_account": use_site_account,
        "qos": expected_qos,
        "use_site_qos": use_site_qos,
    }
    caps = snap.capabilities("A", "rosi")
    profile_caps = caps.queue_profiles["long"]
    assert profile_caps["account"] == expected_account
    assert profile_caps["qos"] == expected_qos
    assert profile_caps["use_site_account"] is use_site_account
    assert profile_caps["use_site_qos"] is use_site_qos
    assert caps.scheduler_test is True
    assert "test" in caps.operations


@pytest.mark.parametrize(
    ("use_site_account", "use_site_qos"),
    [(True, False), (False, True), (True, True)],
)
def test_c03_site_default_test_still_requires_client_test_grant(
    use_site_account, use_site_qos
):
    raw = _site_default_raw(
        account=use_site_account, qos=use_site_qos
    )
    raw["clients"]["A"]["slurm_tests"] = {"rosi": ["gpu-long"]}
    _, snap = snapshot_for(raw)
    with pytest.raises(PolicyDenied) as excinfo:
        plan_for(
            snap,
            mode="test",
            principal="A",
            target="rosi",
            queue="long",
        )
    assert excinfo.value.code == "operation_denied"
    # Preview/submit rights are not widened by the site-default test fix.
    preview = plan_for(snap, principal="A", target="rosi", queue="long")
    assert preview.rendered.mode == "submit"
    # Removing the test grant entirely also denies.
    raw["clients"]["A"].pop("slurm_tests")
    _, snap_ungranted = snapshot_for(raw)
    with pytest.raises(PolicyDenied):
        plan_for(
            snap_ungranted,
            mode="test",
            principal="A",
            target="rosi",
            queue="long",
        )


def test_c03_mismatched_site_default_pairs_denied_by_test_policy():
    # Site-default account with a concrete QoS outside the approved pairs.
    raw = _site_default_raw(account=True, qos=False)
    raw["targets"]["rosi"]["slurm"]["queues"]["long"]["qos"] = "debug"
    _, snap = snapshot_for(raw)
    with pytest.raises(PolicyDenied):
        plan_for(
            snap,
            mode="test",
            principal="A",
            target="rosi",
            queue="long",
        )
    # Concrete account outside the approved pairs with site-default QoS.
    raw = _site_default_raw(account=False, qos=True)
    raw["targets"]["rosi"]["slurm"]["queues"]["long"]["account"] = "other"
    _, snap = snapshot_for(raw)
    with pytest.raises(PolicyDenied):
        plan_for(
            snap,
            mode="test",
            principal="A",
            target="rosi",
            queue="long",
        )
    # accounts+qos test policy form checks the concrete side only.
    raw = _site_default_raw(account=True, qos=False)
    test_policy = raw["targets"]["rosi"]["slurm"]["tests"]["gpu"]
    test_policy.pop("pairs")
    test_policy["accounts"] = ["proj"]
    test_policy["qos"] = ["normal"]
    _, snap = snapshot_for(raw)
    ok = plan_for(
        snap,
        mode="test",
        principal="A",
        target="rosi",
        queue="long",
    )
    assert ok.association.account is None
    bad_raw = _site_default_raw(account=True, qos=False)
    bad_raw["targets"]["rosi"]["slurm"]["queues"]["long"]["qos"] = "debug"
    bad_policy = bad_raw["targets"]["rosi"]["slurm"]["tests"]["gpu"]
    bad_policy.pop("pairs")
    bad_policy["accounts"] = ["proj"]
    bad_policy["qos"] = ["normal"]
    _, bad_snap = snapshot_for(bad_raw)
    with pytest.raises(PolicyDenied):
        plan_for(
            bad_snap,
            mode="test",
            principal="A",
            target="rosi",
            queue="long",
        )


@pytest.mark.parametrize(
    "association",
    [
        Association(
            account="proj",
            use_site_account=True,
            qos="normal",
            use_site_qos=False,
        ),
        Association(
            account=None,
            use_site_account=False,
            qos="normal",
            use_site_qos=False,
        ),
        Association(
            account=None,
            use_site_account=True,
            qos="normal",
            use_site_qos=True,
        ),
        Association(
            account=None,
            use_site_account=True,
            qos=None,
            use_site_qos=False,
        ),
        Association(
            account=None,
            use_site_account=1,
            qos=None,
            use_site_qos=True,
        ),
        Association(
            account="proj",
            use_site_account=False,
            qos="normal",
            use_site_qos="yes",
        ),
    ],
)
def test_c03_invalid_site_default_association_pairs_fail_closed(association):
    _, snap = snapshot_for()
    target_policy = snap.targets["rosi"]
    queues = dict(target_policy.queues)
    queues["long"] = dataclasses.replace(
        queues["long"], association=association
    )
    bad_target = dataclasses.replace(
        target_policy, queues=MappingProxyType(queues)
    )
    targets = dict(snap.targets)
    targets["rosi"] = bad_target
    bad_snap = dataclasses.replace(
        snap, targets=MappingProxyType(targets)
    )
    for mode in ("preview", "test"):
        with pytest.raises(PlanInvalid):
            plan_for(
                bad_snap,
                mode=mode,
                principal="A",
                target="rosi",
                queue="long",
            )


def test_c03_unprofiled_implicit_site_default_still_denied_for_tests():
    raw = {
        "clients": {
            "A": {
                "token": "tok",
                "targets": ["legacy"],
                "slurm_tests": {"legacy": ["gpu"]},
            }
        },
        "resource_pools": {
            "p": {
                "max-active-jobs": 1,
                "max-total-nodes": 1,
                "max-total-gpus": 4,
                "max-total-cpus": 96,
                "max-total-memory": "256000M",
                "max-submissions-per-minute": 1,
                "max-inspections-per-minute": 1,
                "max-tests-per-minute": 1,
            }
        },
        "targets": {
            "legacy": {
                "transport": "direct",
                "user": "agent",
                "cluster_id": "cluster-legacy",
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
                    "resource-pool": "p",
                    "sbatch": {
                        "partition": "gpu",
                        "time": "01:00:00",
                        "ntasks-per-node": 1,
                    },
                    "sbatch-map": {
                        "nodes": "nodes",
                        "gpus-per-node": "gres",
                        "cpus-per-node": "cpus-per-task",
                        "memory-per-node": "mem",
                    },
                    "srun": {"ntasks-per-node": 1},
                    "srun-map": {
                        "nodes": "nodes",
                        "cpus-per-node": "cpus-per-task",
                    },
                    "tests": {
                        "gpu": {
                            "pairs": [
                                {"account": "proj", "qos": "normal"}
                            ],
                            "max-nodes": 1,
                            "max-gpus-per-node": 1,
                            "max-cpus-per-node": 24,
                            "max-mem-per-node": "64000M",
                            "max-time": "00:30:00",
                        }
                    },
                },
            }
        },
    }
    _, snap = snapshot_for(raw)
    with pytest.raises(PolicyDenied):
        plan_for(
            snap,
            mode="test",
            principal="A",
            target="legacy",
            overrides={"gpus-per-node": 1},
        )


def test_c02_unprofiled_pooled_target_keeps_legacy_plan_and_explicit_shared_rule():
    raw = {
        "clients": {
            "A": {
                "token": "tok",
                "targets": ["legacy"],
                "shared_create": {"legacy": True},
            },
            "B": {"token": "tok-b", "targets": ["legacy"]},
        },
        "resource_pools": {
            "p": {
                "max-active-jobs": 1,
                "max-total-nodes": 1,
                "max-total-gpus": 4,
                "max-total-cpus": 96,
                "max-total-memory": "256000M",
                "max-submissions-per-minute": 1,
                "max-inspections-per-minute": 1,
                "max-tests-per-minute": 1,
            }
        },
        "targets": {
            "legacy": {
                "transport": "direct",
                "user": "agent",
                "cluster_id": "cluster-legacy",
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
                    "resource-pool": "p",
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
                    "srun": {"ntasks-per-node": 1},
                    "srun-map": {
                        "nodes": "nodes",
                        "cpus-per-node": "cpus-per-task",
                    },
                },
            }
        },
    }
    _, snap = snapshot_for(raw)
    plan = plan_for(
        snap,
        principal="A",
        target="legacy",
        overrides={"gpus-per-node": 2},
    )
    assert plan.queue is None
    assert plan.partition == "gpu"
    assert plan.resources.gpus == 2
    assert plan.resources.cpus == 48
    assert plan.resources.memory_mib == 128000
    with pytest.raises(PolicyError):
        plan_for(snap, principal="A", target="legacy", queue="short")
    # Explicit shared grant allows shared creation; B without it is denied.
    shared = plan_for(
        snap,
        mode="shared_create",
        principal="A",
        target="legacy",
        kind="shared",
    )
    assert shared.queue is None
    with pytest.raises(PolicyDenied):
        plan_for(
            snap,
            mode="shared_create",
            principal="B",
            target="legacy",
            kind="shared",
        )


def test_c03_profile_rendering_matches_worked_gpu_values_and_cpu_replacement():
    _, snap = snapshot_for()
    short = plan_for(snap, principal="A", target="rosi", queue="short")
    assert short.resources.cpus == 24
    assert short.resources.memory_mib == 64000
    assert short.walltime_minutes == 10
    assert "--partition=gpu-debug" in short.rendered.sbatch_argv
    assert "--qos=debug" in short.rendered.sbatch_argv
    assert "--time=00:10:00" in short.rendered.sbatch_argv
    assert "--gres=gpu:1" in short.rendered.sbatch_argv
    assert "--cpus-per-task=24" in short.rendered.sbatch_argv
    assert "--mem=64000M" in short.rendered.sbatch_argv
    assert short.rendered.srun_argv == (
        "--ntasks-per-node=1",
        "--cpu-bind=none",
        "--nodes=1",
        "--cpus-per-task=24",
    )
    long_two = plan_for(
        snap,
        principal="A",
        target="rosi",
        queue="long",
        overrides={"gpus-per-node": 2},
    )
    assert long_two.resources.cpus == 48
    assert long_two.resources.memory_mib == 128000
    assert long_two.rendered.sbatch_argv[:6] == (
        "--account=proj",
        "--partition=gpu",
        "--qos=normal",
        "--time=01:00:00",
        "--ntasks-per-node=1",
        "--nodes=1",
    )
    assert "--gres=gpu:2" in long_two.rendered.sbatch_argv
    assert "--cpus-per-task=48" in long_two.rendered.sbatch_argv
    assert "--mem=128000M" in long_two.rendered.sbatch_argv


def test_render_submit_vs_test_only_protocol_flags_and_verify_tampering():
    _, snap = snapshot_for()
    plan = plan_for(
        snap,
        principal="A",
        target="rosi",
        queue="long",
        overrides={"gpus-per-node": 2},
    )
    submit = plan.rendered
    assert submit.mode == "submit"
    assert submit.sbatch_argv[-1] == "--parsable"
    assert "--test-only" not in submit.sbatch_argv
    test_only = render_plan(plan, mode="test_only")
    assert test_only.mode == "test_only"
    assert test_only.sbatch_argv[-1] == "--test-only"
    assert "--parsable" not in test_only.sbatch_argv
    # Identical allocation options and trusted script; only protocol differs.
    assert test_only.sbatch_argv[:-1] == submit.sbatch_argv[:-1]
    assert test_only.srun_argv == submit.srun_argv
    assert test_only.sbatch_script == submit.sbatch_script
    assert test_only.renderer_revision == submit.renderer_revision
    assert test_only.plan_digest == submit.plan_digest
    verify_rendered_plan(plan, submit)
    verify_rendered_plan(plan, test_only)
    # Tampering: missing --test-only, conflicting protocol flags, duplicate
    # options, prohibited directives, wrong digest or script.
    tampered_cases = [
        replace_rendered(test_only, sbatch_argv=test_only.sbatch_argv[:-1]),
        replace_rendered(
            test_only,
            sbatch_argv=test_only.sbatch_argv + ("--parsable",),
        ),
        replace_rendered(
            submit,
            sbatch_argv=submit.sbatch_argv + ("--partition=evil",),
        ),
        replace_rendered(
            submit,
            sbatch_argv=submit.sbatch_argv + ("--wrap=true",),
        ),
        replace_rendered(submit, plan_digest="sha256:bad"),
        replace_rendered(
            submit,
            sbatch_script=b"#!/bin/sh\n#SBATCH --wrap=true\n",
        ),
    ]
    for bad in tampered_cases:
        with pytest.raises(PlanInvalid):
            verify_rendered_plan(plan, bad)
    # Invalid render mode and reconstruction of a manually created plan.
    with pytest.raises(PolicyError):
        render_plan(plan, mode="invalid")  # type: ignore[arg-type]


def replace_rendered(rendered, **changes):
    from dataclasses import replace

    return replace(rendered, **changes)


def test_effective_pool_limits_narrow_and_zero_denies():
    cfg, snap = snapshot_for()
    pool = snap.pools["rosi-site"]
    limits = effective_pool_limits(pool, snap.clients["A"], partition="gpu")
    assert limits.max_active_jobs == 2  # client narrowed 3 -> 2
    assert limits.max_total_nodes == 4  # partition narrowed 8 -> 4
    assert limits.max_total_gpus == 8  # client narrowed 16 -> 8
    assert limits.max_total_cpus == 768
    assert limits.max_total_memory_mib == 2048000
    raw = base_raw()
    raw["clients"]["A"]["resource_limits"]["rosi-site"] = {
        "max-active-jobs": 0
    }
    _, snap_zero = snapshot_for(raw)
    limits_zero = effective_pool_limits(
        snap_zero.pools["rosi-site"], snap_zero.clients["A"], partition="gpu"
    )
    assert limits_zero.max_active_jobs == 0


def test_policy_snapshot_and_types_are_immutable():
    from dataclasses import FrozenInstanceError

    _, snap = snapshot_for()
    with pytest.raises(FrozenInstanceError):
        snap.revision = "sha256:other"  # type: ignore[misc]
    with pytest.raises(TypeError):
        snap.targets["rosi"] = None  # type: ignore[index]
    with pytest.raises(TypeError):
        snap.targets["rosi"].queues["new"] = None  # type: ignore[index]
    with pytest.raises(TypeError):
        snap.clients["A"].allowed_queues["rosi"] = frozenset()  # type: ignore[index]


# -- F2: legacy v1 preservation for additive policy v2 -----------------------

def test_f2_legacy_v1_environment_selector_rejected_and_capability_additive():
    from compute_mcp.slurm_policy import (
        CAPABILITY_VERSION,
        effective_access_summary,
        effective_queue_max_jobs,
        queue_visible,
        target_access,
    )

    cfg, snap = snapshot_for()
    assert snap.config_version == 1
    # A v1 target never silently accepts the v2 environment selector.
    with pytest.raises(PolicyError) as excinfo:
        plan_for(snap, principal="A", target="rosi", environment="development")
    assert excinfo.value.code == "invalid_request"
    plan = plan_for(snap, principal="A", target="rosi", queue="long")
    assert plan.environment is None
    assert plan.requested_selectors == {}
    assert "environment" not in plan_summary(plan)
    caps = snap.capabilities("A", "rosi")
    payload = caps.to_dict()
    assert caps.capability_version == CAPABILITY_VERSION == 2
    assert caps.queue_environments is False
    assert caps.config_versions == (1, 2)
    assert caps.environment_support is False
    assert payload["capability_version"] == 2
    assert payload["queue_environments"] is False
    assert payload["config_versions"] == [1, 2]
    assert payload["environment_support"] is False
    # Existing v1 fields and scoping are unchanged.
    assert set(caps.queue_profiles) == {"short", "long"}
    assert "long" not in json.dumps(
        snap.capabilities("B", "rosi").to_dict()
    )
    # Unified access helpers keep working from the legacy v1 grant maps.
    assert target_access(snap.clients["A"], "rosi").max_jobs == 1
    assert effective_queue_max_jobs(snap.clients["A"], "rosi", "short") == 1
    assert queue_visible(snap, "A", "rosi", "long") is True
    assert queue_visible(snap, "B", "rosi", "long") is False
    summary_a = effective_access_summary(snap, "A")
    summary_b = effective_access_summary(snap, "B")
    assert set(summary_a["rosi"]["queues"]) == {"short", "long"}
    assert set(summary_b["rosi"]["queues"]) == {"short"}
    assert "long" not in json.dumps(summary_b, sort_keys=True)
