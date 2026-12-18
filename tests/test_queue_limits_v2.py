# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Config v2 queue-limits acceptance coverage (L01-L10).

All fixtures are synthetic and offline: temporary configs/stores, synthetic
tokens and a fake Slurm transport.  No scheduler or network host is contacted.
"""

from __future__ import annotations

import asyncio
import copy
import json
import tomllib
from contextlib import asynccontextmanager
from pathlib import Path

import pytest

from compute_mcp.config import (
    ConfigError,
    load_config,
    parse_config,
)
from compute_mcp.slurm_draft import _render_generic_toml
from compute_mcp.slurm_policy import (
    AllocationConfig,
    NodeShape,
    PlanInput,
    PlanInvalid,
    PolicyError,
    QueueProfile,
    StubQueue,
    plan_summary,
    reload_policy_atomic,
    resolve_effective_plan,
)

from test_slurm_draft_v2 import base_v2_raw

FLAT_KEYS = (
    "max-nodes",
    "max-gpus-per-node",
    "max-cpus-per-node",
    "max-mem-per-node",
    "max-time",
)


def _to_nested(queue: dict, limits: dict) -> None:
    for key in FLAT_KEYS:
        queue.pop(key, None)
    queue["limits"] = copy.deepcopy(limits)


def _nested_raw() -> dict:
    raw = base_v2_raw()
    queues = raw["targets"]["rosi"]["queues"]
    _to_nested(queues["q-v100"], {"nodes": 2, "time": "12:00:00"})
    _to_nested(queues["q-h100"], {"nodes": 1, "time": "04:00:00"})
    return raw


def _plan(snapshot, *, principal="alpaka", queue="q-v100", environment="development", overrides=None, kind="private", request_id="req"):
    return resolve_effective_plan(
        snapshot,
        PlanInput(
            principal=principal,
            target="rosi",
            kind=kind,
            queue=queue,
            environment=environment,
            overrides=dict(overrides or {}),
            request_id=request_id,
        ),
        mode="preview",
    )


def _expect_config_error(raw, *needles):
    with pytest.raises(ConfigError) as excinfo:
        parse_config(raw)
    text = str(excinfo.value)
    for needle in needles:
        assert needle in text, (needle, text)
    return text


# ---------------------------------------------------------------------------
# L01: normalization equivalence, presence excluded from semantic revision
# ---------------------------------------------------------------------------


def test_l01_nested_omitted_explicit_equal_and_flat_normalize_identically():
    raw_omitted = _nested_raw()
    raw_explicit = _nested_raw()
    q_exp = raw_explicit["targets"]["rosi"]["queues"]["q-v100"]
    q_exp["limits"].update(
        {
            "gpus-per-node": 4,
            "cpus-per-node": 48,
            "mem-per-node": "300000M",
        }
    )
    raw_flat = base_v2_raw()

    configs = [
        parse_config(raw_omitted),
        parse_config(raw_explicit),
        parse_config(raw_flat),
    ]
    snapshots = [cfg.policy_snapshot for cfg in configs]
    profiles = [
        snap.targets["rosi"].queues["q-v100"] for snap in snapshots
    ]
    # Concrete limits are identical for all three spellings.
    concrete = [
        (
            p.max_nodes,
            p.max_gpus_per_node,
            p.max_cpus_per_node,
            p.max_mem_mib_per_node,
            p.max_time_minutes,
            p.default_time_minutes,
        )
        for p in profiles
    ]
    assert concrete[0] == concrete[1] == concrete[2] == (2, 4, 48, 300000, 720, 60)
    # Presence metadata is tracked but differs between omission and pins.
    assert profiles[0].limits_explicit == frozenset({"nodes", "time"})
    assert profiles[1].limits_explicit == frozenset(
        {"nodes", "time", "gpus-per-node", "cpus-per-node", "mem-per-node"}
    )
    assert profiles[2].limits_explicit == frozenset(
        {"nodes", "time", "gpus-per-node", "cpus-per-node", "mem-per-node"}
    )
    # Semantic policy revision is equal despite different presence metadata.
    revisions = {str(snap.revision) for snap in snapshots}
    assert len(revisions) == 1

    plans = [
        _plan(snap, queue="q-v100", environment="development")
        for snap in snapshots
    ]
    assert len({p.plan_digest for p in plans}) == 1
    assert len({p.intent_digest for p in plans}) == 1
    for plan in plans[1:]:
        assert plan.resources == plans[0].resources
        assert plan.rendered.sbatch_argv == plans[0].rendered.sbatch_argv
        assert plan.rendered.srun_argv == plans[0].rendered.srun_argv
        assert plan.rendered.sbatch_script == plans[0].rendered.sbatch_script
        assert plan.deployment_id == plans[0].deployment_id
        assert plan.deployment_digest == plans[0].deployment_digest
        assert plan_summary(plan)["resources"] == plan_summary(plans[0])["resources"]
        assert plan_summary(plan)["queue_limits"] == plan_summary(plans[0])["queue_limits"]


# ---------------------------------------------------------------------------
# L02: all eight optional presence combinations, local/inherited shapes
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("mask", range(8))
def test_l02_presence_combinations_local_inherited_and_independent_queues(mask):
    g_present = bool(mask & 1)
    c_present = bool(mask & 2)
    m_present = bool(mask & 4)
    raw = base_v2_raw()
    target = raw["targets"]["rosi"]
    # Base node 128/8/1024000 lets q-h100 equal it, q-v100 override smaller,
    # and an inherited queue reuse the base shape.
    target["node"] = {"cpus": 128, "gpus": 8, "memory": "1024000M"}
    queues = target["queues"]
    v100 = queues["q-v100"]
    v100["environments"].pop("benchmark", None)
    v100["node"] = {"cpus": 48, "gpus": 4, "memory": "300000M"}
    v100["default-environment"] = "development"
    v100["environments"]["development"] = {
        "architecture": "x86_64",
        "root_mode": "fakeroot",
        "host_key_sha256": "SHA256:" + "A" * 43,
        "gpus-per-node": 1,
        "walltime": "02:00:00",
    }
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["q-v100"][
        "environments"
    ] = ["development"]
    h100 = queues["q-h100"]
    h100["node"] = {"cpus": 128, "gpus": 8, "memory": "1024000M"}
    h100_limits = {"nodes": 1, "time": "04:00:00"}
    if g_present:
        h100_limits["gpus-per-node"] = 6
    if c_present:
        h100_limits["cpus-per-node"] = 100
    if m_present:
        h100_limits["mem-per-node"] = "512G"
    _to_nested(h100, h100_limits)

    v100_limits = {"nodes": 1, "time": "12:00:00"}
    if g_present:
        v100_limits["gpus-per-node"] = 3
    if c_present:
        v100_limits["cpus-per-node"] = 30
    if m_present:
        v100_limits["mem-per-node"] = "100G"
    _to_nested(v100, v100_limits)

    inherited_limits = {"nodes": 1, "time": "12:00:00"}
    if g_present:
        inherited_limits["gpus-per-node"] = 5
    if c_present:
        inherited_limits["cpus-per-node"] = 80
    if m_present:
        inherited_limits["mem-per-node"] = "200G"
    queues["q-inherit"] = {
        "partition": "gpu-inherit",
        "account": "project123",
        "qos": "normal",
        "default-environment": "development",
        "default-time": "00:30:00",
        "limits": inherited_limits,
        "environments": {
            "development": {
                "architecture": "x86_64",
                "build-location": "compute",
                "host_key_sha256": "SHA256:" + "E" * 43,
                "walltime": "01:00:00",
            }
        },
    }
    target["slurm"]["default-queue"] = "q-v100"

    cfg = parse_config(raw)
    policy = cfg.policy_snapshot.targets["rosi"].queues
    # Independent resolution per queue; omitted fields derive from that
    # queue's resolved local/inherited node, never from a sibling queue.
    v = policy["q-v100"]
    h = policy["q-h100"]
    i = policy["q-inherit"]
    assert isinstance(v, QueueProfile) and isinstance(h, QueueProfile)
    assert isinstance(i, QueueProfile)
    assert (v.max_gpus_per_node, v.max_cpus_per_node, v.max_mem_mib_per_node) == (
        3 if g_present else 4,
        30 if c_present else 48,
        100 * 1024 if m_present else 300000,
    )
    assert (h.max_gpus_per_node, h.max_cpus_per_node, h.max_mem_mib_per_node) == (
        6 if g_present else 8,
        100 if c_present else 128,
        512 * 1024 if m_present else 1024000,
    )
    assert (i.max_gpus_per_node, i.max_cpus_per_node, i.max_mem_mib_per_node) == (
        5 if g_present else 8,
        80 if c_present else 128,
        200 * 1024 if m_present else 1024000,
    )
    expected_explicit = {"nodes", "time"}
    if g_present:
        expected_explicit.add("gpus-per-node")
    if c_present:
        expected_explicit.add("cpus-per-node")
    if m_present:
        expected_explicit.add("mem-per-node")
    assert v.limits_explicit == expected_explicit
    assert h.limits_explicit == expected_explicit
    assert i.limits_explicit == expected_explicit


def test_l02_cpu_only_zero_and_explicit_gpu_zero_never_falls_back():
    # CPU-only hardware with node.gpus = 0 and explicit limits.gpus-per-node=0
    # loads and yields CPU-only plans with compatible CPU defaults.
    raw = base_v2_raw()
    q = raw["targets"]["rosi"]["queues"]["q-v100"]
    q["node"] = {"cpus": 48, "gpus": 0, "memory": "300000M"}
    q["allocation"] = {
        "single-node": "cpu-proportional",
        "multi-node": "full",
        "max-nodes": 1,
    }
    q["environments"].pop("benchmark", None)
    q["environments"]["development"].pop("gpus-per-node", None)
    q["environments"]["development"]["walltime"] = "02:00:00"
    q["default-environment"] = "development"
    _to_nested(q, {"nodes": 1, "time": "12:00:00", "gpus-per-node": 0})
    raw_q_access = raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["q-v100"]
    raw_q_access["environments"] = ["development"]
    raw_q_access.pop("test", None)
    cfg = parse_config(raw)
    profile = cfg.policy_snapshot.targets["rosi"].queues["q-v100"]
    assert profile.max_gpus_per_node == 0
    assert profile.limits_explicit == frozenset(
        {"nodes", "time", "gpus-per-node"}
    )
    plan = _plan(cfg.policy_snapshot, overrides={"cpus-per-node": 8})
    assert plan.resources.gpus == 0
    assert plan.resources.cpus == 8
    assert plan.resources.memory_mib > 0

    # Explicit GPU zero on four-GPU hardware is stored as 0 (never replaced by
    # the hardware 4), so the default GPU request is rejected against cap 0.
    raw_gpu = base_v2_raw()
    q_gpu = raw_gpu["targets"]["rosi"]["queues"]["q-v100"]
    q_gpu["node"] = {"cpus": 48, "gpus": 4, "memory": "300000M"}
    q_gpu["allocation"] = {
        "single-node": "cpu-proportional",
        "multi-node": "full",
        "max-nodes": 1,
    }
    q_gpu["environments"].pop("benchmark", None)
    q_gpu["environments"]["development"].pop("gpus-per-node", None)
    q_gpu["default-environment"] = "development"
    _to_nested(q_gpu, {"nodes": 1, "time": "12:00:00", "gpus-per-node": 0})
    raw_gpu["clients"]["alpaka"]["access"]["rosi"]["queues"]["q-v100"][
        "environments"
    ] = ["development"]
    _expect_config_error(
        raw_gpu,
        "queue 'q-v100'",
        "environment 'development'",
        "max-gpus-per-node 0",
    )


# ---------------------------------------------------------------------------
# L03: schema/type/range/hardware/cap rejection with exact paths
# ---------------------------------------------------------------------------


def test_l03_nested_schema_and_value_rejections():
    def mutate(fn):
        raw = _nested_raw()
        fn(raw["targets"]["rosi"]["queues"]["q-v100"], raw)
        return raw

    # Non-table, unknown nested key, misplaced default-time, omitted/empty.
    _expect_config_error(
        mutate(lambda q, r: q.__setitem__("limits", [])),
        "rosi.queues.q-v100.limits",
        "table",
    )
    _expect_config_error(
        mutate(lambda q, r: q["limits"].__setitem__("typo", 1)),
        "rosi.queues.q-v100.limits",
        "unknown key",
        "typo",
    )
    _expect_config_error(
        mutate(lambda q, r: q["limits"].__setitem__("default-time", "00:10:00")),
        "rosi.queues.q-v100.limits",
        "default-time",
    )
    _expect_config_error(
        mutate(lambda q, r: q["limits"].pop("nodes")),
        "rosi.queues.q-v100.limits",
        "requires 'nodes'",
    )
    _expect_config_error(
        mutate(lambda q, r: q["limits"].pop("time")),
        "rosi.queues.q-v100.limits",
        "requires 'time'",
    )
    _expect_config_error(
        mutate(lambda q, r: q.__setitem__("limits", {})),
        "rosi.queues.q-v100.limits",
        "requires 'nodes'",
    )
    _expect_config_error(
        mutate(lambda q, r: q.pop("default-time")),
        "rosi.queues.q-v100",
        "requires 'default-time'",
    )
    # Mixed flat + nested in one table.
    _expect_config_error(
        mutate(lambda q, r: q.__setitem__("max-nodes", 2)),
        "rosi.queues.q-v100",
        "mixes flat",
        "max-nodes",
    )
    # Partial legacy form stays invalid.
    for missing in FLAT_KEYS:
        def drop(q, r, key=missing):
            q.pop("limits", None)
            for k in FLAT_KEYS:
                q.pop(k, None)
            # Start from complete flat caps, then drop one.
            q.update(
                {
                    "max-nodes": 2,
                    "max-gpus-per-node": 4,
                    "max-cpus-per-node": 48,
                    "max-mem-per-node": "300000M",
                    "max-time": "12:00:00",
                }
            )
            q.pop(key)
        _expect_config_error(
            mutate(drop),
            "rosi.queues.q-v100",
            f"requires {missing!r}",
        )

    # Invalid types / ranges / overflow per key.
    bad_values = (
        ("nodes", True, "rosi.queues.q-v100.limits.nodes", "integer"),
        ("nodes", "2", "rosi.queues.q-v100.limits.nodes", "integer"),
        ("nodes", 2.0, "rosi.queues.q-v100.limits.nodes", "integer"),
        ("nodes", 0, "rosi.queues.q-v100.limits.nodes", "positive integer"),
        ("nodes", -1, "rosi.queues.q-v100.limits.nodes", "positive integer"),
        ("nodes", 2**31, "rosi.queues.q-v100.limits.nodes", "out of range"),
        ("cpus-per-node", 0, "rosi.queues.q-v100.limits.cpus-per-node", "positive integer"),
        ("cpus-per-node", True, "rosi.queues.q-v100.limits.cpus-per-node", "integer"),
        ("cpus-per-node", "4", "rosi.queues.q-v100.limits.cpus-per-node", "integer"),
        ("cpus-per-node", 2**31, "rosi.queues.q-v100.limits.cpus-per-node", "out of range"),
        ("gpus-per-node", -1, "rosi.queues.q-v100.limits.gpus-per-node", "non-negative integer"),
        ("gpus-per-node", True, "rosi.queues.q-v100.limits.gpus-per-node", "integer"),
        ("gpus-per-node", "1", "rosi.queues.q-v100.limits.gpus-per-node", "integer"),
        ("gpus-per-node", 2**31, "rosi.queues.q-v100.limits.gpus-per-node", "out of range"),
        ("mem-per-node", 0, "rosi.queues.q-v100.limits.mem-per-node", "positive memory"),
        ("mem-per-node", "0M", "rosi.queues.q-v100.limits.mem-per-node", "at least 1 MiB"),
        ("mem-per-node", "1.5M", "rosi.queues.q-v100.limits.mem-per-node", "without rounding"),
        ("mem-per-node", True, "rosi.queues.q-v100.limits.mem-per-node", "memory quantity"),
        ("mem-per-node", "999999999999999999T", "rosi.queues.q-v100.limits.mem-per-node", "out of range"),
        ("time", 60, "rosi.queues.q-v100.limits.time", "duration string"),
        ("time", "0", "rosi.queues.q-v100.limits.time", "positive bounded duration"),
        ("time", "UNLIMITED", "rosi.queues.q-v100.limits.time", "bounded duration"),
        ("time", "999999999:00:00", "rosi.queues.q-v100.limits.time", "out of range"),
    )
    for key, value, path, fragment in bad_values:
        _expect_config_error(
            mutate(lambda q, r, k=key, v=value: q["limits"].__setitem__(k, v)),
            path,
            fragment,
        )

    # Explicit limits above resolved hardware or target safety ceiling.
    _expect_config_error(
        mutate(lambda q, r: q["limits"].__setitem__("gpus-per-node", 5)),
        "rosi.queues.q-v100.limits.gpus-per-node",
        "resolved node shape gpus 4",
    )
    _expect_config_error(
        mutate(lambda q, r: q["limits"].__setitem__("cpus-per-node", 49)),
        "rosi.queues.q-v100.limits.cpus-per-node",
        "resolved node shape cpus 48",
    )
    _expect_config_error(
        mutate(lambda q, r: q["limits"].__setitem__("mem-per-node", "300001M")),
        "rosi.queues.q-v100.limits.mem-per-node",
        "resolved node shape memory 300000 MiB",
    )
    _expect_config_error(
        mutate(lambda q, r: q["limits"].__setitem__("nodes", 3)),
        "rosi.queues.q-v100.limits.nodes",
        "allocation.max-nodes safety ceiling 2",
    )
    # Default time and environment walltime above limits.time.
    _expect_config_error(
        mutate(lambda q, r: q.__setitem__("default-time", "13:00:00")),
        "rosi.queues.q-v100",
        "default-time",
        "limits.time",
    )
    _expect_config_error(
        mutate(
            lambda q, r: q["environments"]["development"].__setitem__(
                "walltime", "13:00:00"
            )
        ),
        "target 'rosi'",
        "queue 'q-v100'",
        "environment 'development'",
        "walltime exceeds the queue max-time cap",
    )


def test_l03_mixed_flat_and_nested_across_include_fragments(tmp_path):
    raw = base_v2_raw()
    q = raw["targets"]["rosi"]["queues"]["q-v100"]
    for key in FLAT_KEYS:
        q.pop(key, None)
    q["max-nodes"] = 2  # flat legacy field in the entry file
    raw["include"] = ["limits.toml"]
    main = tmp_path / "config.toml"
    main.write_text(_render_generic_toml(raw), encoding="utf-8")
    (tmp_path / "limits.toml").write_text(
        "[targets.rosi.queues.q-v100.limits]\n"
        "nodes = 2\n"
        'time = "12:00:00"\n',
        encoding="utf-8",
    )
    with pytest.raises(ConfigError) as excinfo:
        load_config(main)
    text = str(excinfo.value)
    assert "rosi.queues.q-v100" in text
    assert "mixes flat" in text
    assert "max-nodes" in text


def test_l03_limits_rejected_on_environments_recipes_grants_and_stubs():
    # Queue-local environment cannot declare limits.
    raw_env = _nested_raw()
    raw_env["targets"]["rosi"]["queues"]["q-v100"]["environments"][
        "development"
    ]["limits"] = {"nodes": 1}
    _expect_config_error(
        raw_env,
        "targets.rosi.queues.q-v100.environments.development",
        "limits",
    )
    # Target environment recipe cannot declare limits.
    raw_recipe = _nested_raw()
    raw_recipe["targets"]["rosi"]["environments"]["development"]["limits"] = {
        "nodes": 1
    }
    _expect_config_error(
        raw_recipe,
        "targets.rosi.environments.development",
        "unknown key",
    )
    # Client access grant cannot declare queue limits.
    raw_grant = _nested_raw()
    raw_grant["clients"]["alpaka"]["access"]["rosi"]["queues"]["q-v100"][
        "limits"
    ] = {"nodes": 1}
    _expect_config_error(
        raw_grant,
        "clients.alpaka.access.rosi.queues.q-v100",
        "unknown key",
    )


# ---------------------------------------------------------------------------
# L04: restricted configurations, proportional vectors, independent ceilings
# ---------------------------------------------------------------------------


def _restricted_raw(*, gpus_cap: int | None = 2, nodes: int = 1, benchmark_gpus: int = 4):
    raw = _nested_raw()
    q = raw["targets"]["rosi"]["queues"]["q-v100"]
    limits = {"nodes": nodes, "time": "12:00:00"}
    if gpus_cap is not None:
        limits["gpus-per-node"] = gpus_cap
    q["limits"] = limits
    q["environments"]["benchmark"]["gpus-per-node"] = benchmark_gpus
    return raw


def test_l04_restricted_failures_then_corrected_b_and_independent_caps():
    # Baseline A: development 1/2 GPU proportional vectors from physical node.
    base_cfg = parse_config(_nested_raw())
    base_snap = base_cfg.policy_snapshot
    one = _plan(base_snap, environment="development")
    assert one.resources.nodes == 1 and one.resources.gpus == 1
    assert one.resources.cpus == 12 and one.resources.memory_mib == 75000
    two = _plan(
        base_snap, environment="development", overrides={"gpus-per-node": 2}
    )
    assert (two.resources.cpus, two.resources.memory_mib) == (24, 150000)
    three = _plan(
        base_snap, environment="development", overrides={"gpus-per-node": 3}
    )
    assert (three.resources.cpus, three.resources.memory_mib) == (36, 225000)
    with pytest.raises(PlanInvalid) as too_many:
        _plan(base_snap, environment="development", overrides={"gpus-per-node": 5})
    assert "node capacity of 4" in str(too_many.value)

    # Restricted failure 1: cap gpus=2 with nodes=2 still requests full node
    # (4 GPUs) for the two-node validation of development.
    _expect_config_error(
        _restricted_raw(gpus_cap=2, nodes=2, benchmark_gpus=4),
        "target 'rosi'",
        "queue 'q-v100'",
        "environment 'development'",
        "two-node plan",
        "gpus-per-node 4 > max-gpus-per-node 2",
    )

    # Restricted failure 2: lower only queue nodes to 1; benchmark default
    # four GPUs now conflicts with cap 2 in the default plan.
    _expect_config_error(
        _restricted_raw(gpus_cap=2, nodes=1, benchmark_gpus=4),
        "target 'rosi'",
        "queue 'q-v100'",
        "environment 'benchmark'",
        "default plan",
        "gpus-per-node 4 > max-gpus-per-node 2",
    )

    # Corrected B loads; 1/2 GPU vectors preserved, 3 GPU and 2 nodes denied.
    raw_b = _restricted_raw(gpus_cap=2, nodes=1, benchmark_gpus=2)
    cfg_b = parse_config(raw_b)
    snap_b = cfg_b.policy_snapshot
    dev1 = _plan(snap_b, environment="development")
    assert (dev1.resources.cpus, dev1.resources.memory_mib) == (12, 75000)
    dev2 = _plan(
        snap_b, environment="development", overrides={"gpus-per-node": 2}
    )
    assert (dev2.resources.cpus, dev2.resources.memory_mib) == (24, 150000)
    with pytest.raises(PlanInvalid) as denied3:
        _plan(snap_b, environment="development", overrides={"gpus-per-node": 3})
    assert "gpus-per-node 3 > max-gpus-per-node 2" in str(denied3.value)
    with pytest.raises(PlanInvalid) as denied_nodes:
        _plan(snap_b, environment="development", overrides={"nodes": 2})
    assert "max-nodes = 1" in str(denied_nodes.value)
    bench2 = _plan(snap_b, environment="benchmark")
    assert bench2.resources.gpus == 2

    # CPU ceiling independently constrains proportional request.
    raw_cpu = _restricted_raw(gpus_cap=None, nodes=1, benchmark_gpus=2)
    q_cpu = raw_cpu["targets"]["rosi"]["queues"]["q-v100"]
    q_cpu["limits"]["cpus-per-node"] = 24
    cfg_cpu = parse_config(raw_cpu)
    snap_cpu = cfg_cpu.policy_snapshot
    allowed_cpu = _plan(
        snap_cpu, environment="development", overrides={"gpus-per-node": 2}
    )
    assert allowed_cpu.resources.cpus == 24
    with pytest.raises(PlanInvalid) as cpu_denied:
        _plan(
            snap_cpu, environment="development", overrides={"gpus-per-node": 3}
        )
    assert "cpus-per-node 36 > max-cpus-per-node 24" in str(cpu_denied.value)

    # Memory ceiling independently constrains proportional request.
    raw_mem = _restricted_raw(gpus_cap=None, nodes=1, benchmark_gpus=1)
    q_mem = raw_mem["targets"]["rosi"]["queues"]["q-v100"]
    q_mem["limits"]["mem-per-node"] = "100000M"
    cfg_mem = parse_config(raw_mem)
    snap_mem = cfg_mem.policy_snapshot
    allowed_mem = _plan(snap_mem, environment="development")
    assert allowed_mem.resources.memory_mib == 75000
    with pytest.raises(PlanInvalid) as mem_denied:
        _plan(
            snap_mem, environment="development", overrides={"gpus-per-node": 2}
        )
    assert "mem-per-node 150000 MiB > max-mem-per-node 100000 MiB" in str(
        mem_denied.value
    )

    # No silent full/exclusive expansion: full single-node asks for physical
    # node shape (4 GPUs) and fails against cap 2 at load.
    raw_full = _restricted_raw(gpus_cap=2, nodes=1, benchmark_gpus=2)
    q_full = raw_full["targets"]["rosi"]["queues"]["q-v100"]
    q_full["allocation"] = {
        "single-node": "full",
        "multi-node": "full",
        "max-nodes": 1,
    }
    q_full["environments"].pop("benchmark", None)
    q_full["environments"]["development"].pop("gpus-per-node", None)
    raw_full["clients"]["alpaka"]["access"]["rosi"]["queues"]["q-v100"][
        "environments"
    ] = ["development"]
    _expect_config_error(
        raw_full,
        "environment 'development'",
        "gpus-per-node 4 > max-gpus-per-node 2",
    )


# ---------------------------------------------------------------------------
# L05: full two-node totals, effective safety ceiling, time boundary
# ---------------------------------------------------------------------------


def test_l05_two_node_full_plan_safety_ceiling_and_time_boundary():
    raw = _nested_raw()
    q = raw["targets"]["rosi"]["queues"]["q-v100"]
    # Effective min differs only when a queue-local allocation cap is smaller.
    q["allocation"] = {"max-nodes": 1}
    cfg = parse_config(raw)
    snap = cfg.policy_snapshot
    q_limits = _plan(snap).queue_limits
    assert q_limits == {
        "max_nodes": 2,
        "effective_max_nodes": 1,
        "max_gpus_per_node": 4,
        "max_cpus_per_node": 48,
        "max_mem_per_node_mib": 300000,
        "max_time_minutes": 720,
    }
    summary = plan_summary(_plan(snap))
    assert summary["queue_limits"] == q_limits
    assert summary["resources"] == {
        "nodes": 1,
        "gpus": 1,
        "cpus": 12,
        "memory_mib": 75000,
    }
    with pytest.raises(PlanInvalid) as denied_two:
        _plan(snap, overrides={"nodes": 2})
    assert "max-nodes" in str(denied_two.value)
    assert "1" in str(denied_two.value)

    raw2 = _nested_raw()
    snap2 = parse_config(raw2).policy_snapshot
    two = _plan(
        snap2,
        environment="development",
        overrides={"nodes": 2},
        request_id="two-node",
    )
    assert two.allocation_mode == "full"
    assert two.resources.nodes == 2
    assert two.resources.gpus == 8
    assert two.resources.cpus == 96
    assert two.resources.memory_mib == 600000
    # Default plan and explicit overrides resolve separately.
    default_plan = _plan(snap2, environment="development")
    explicit_plan = _plan(
        snap2,
        environment="development",
        overrides={"gpus-per-node": 2, "cpus-per-node": 24, "mem-per-node": "150000M"},
    )
    assert default_plan.resources.gpus == 1
    assert explicit_plan.resources.gpus == 2
    assert explicit_plan.resources.cpus == 24

    # Time exactly at cap is allowed; one minute above is denied.
    # Set walltime via a dedicated PlanInput because request walltime is not
    # an override key.
    boundary_req = resolve_effective_plan(
        snap2,
        PlanInput(
            principal="alpaka",
            target="rosi",
            kind="private",
            queue="q-v100",
            environment="development",
            walltime="12:00:00",
            request_id="time-ok",
        ),
        mode="preview",
    )
    assert boundary_req.walltime_minutes == 720
    with pytest.raises(PlanInvalid) as over:
        resolve_effective_plan(
            snap2,
            PlanInput(
                principal="alpaka",
                target="rosi",
                kind="private",
                queue="q-v100",
                environment="development",
                walltime="12:01:00",
                request_id="time-bad",
            ),
            mode="preview",
        )
    assert "walltime 721 minutes > max-time 720 minutes" in str(over.value)


# ---------------------------------------------------------------------------
# L06: stubs stay stubs, test-only policy stays independent, legacy unchanged
# ---------------------------------------------------------------------------


def test_l06_stubs_not_promoted_test_caps_independent_and_v1_unchanged():
    raw = _nested_raw()
    cfg = parse_config(raw)
    queues = cfg.policy_snapshot.targets["rosi"].queues
    assert isinstance(queues["cpu-new"], StubQueue)
    assert isinstance(queues["next"], StubQueue)
    assert queues["next"].test is not None
    # Queue test caps remain exactly the test table, independent from limits.
    test_caps = (
        queues["next"].test.max_nodes,
        queues["next"].test.max_gpus_per_node,
        queues["next"].test.max_cpus_per_node,
        queues["next"].test.max_mem_mib_per_node,
        queues["next"].test.max_time_minutes,
    )
    assert test_caps == (1, 1, 16, 64000, 10)

    # Adding limits alone to a discovery/test stub never promotes it.
    raw_stub = _nested_raw()
    stub = raw_stub["targets"]["rosi"]["queues"]["next"]
    stub["limits"] = {"nodes": 1, "time": "00:10:00"}
    with pytest.raises(ConfigError):
        parse_config(raw_stub)
    cfg_still = parse_config(_nested_raw())
    assert isinstance(
        cfg_still.policy_snapshot.targets["rosi"].queues["next"], StubQueue
    )
    assert not isinstance(
        cfg_still.policy_snapshot.targets["rosi"].queues["next"], QueueProfile
    )
    # Queue test-only caps never widen even when queue limits are larger.
    raw_test = _nested_raw()
    raw_test["clients"]["alpaka"]["resource_limits"] = {
        "rosi-site": {"max-active-jobs": 8}
    }
    q_test = raw_test["targets"]["rosi"]["queues"]["q-v100"]
    q_test["limits"] = {"nodes": 2, "time": "12:00:00"}
    cfg_test = parse_config(raw_test)
    profile = cfg_test.policy_snapshot.targets["rosi"].queues["q-v100"]
    assert profile.test is not None
    assert profile.test.max_gpus_per_node == 2
    assert profile.max_gpus_per_node == 4
    # Client grants / environment limits / pool quotas are preserved.
    access = cfg_test.policy_snapshot.clients["alpaka"].access["rosi"]
    assert access.max_jobs == 2
    assert access.queues["q-v100"].max_jobs == 2
    assert cfg_test.clients["alpaka"].slurm_policy.resource_limits[
        "rosi-site"
    ]["max-active-jobs"] == 8
    # v1 parsing and generation remain untouched.
    v1 = load_config(Path(__file__).resolve().parent.parent / "config.example.toml")
    assert v1.config_version == 1
    assert v1.policy_snapshot is not None


# ---------------------------------------------------------------------------
# L07: capabilities/preview HTTP, MCP, CLI parity, redaction, submit denials
# ---------------------------------------------------------------------------


@asynccontextmanager
async def _served_gateway(env):
    from aiohttp import web

    app = env.gw.create_app()
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = site._server.sockets[0].getsockname()[1]
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        await runner.cleanup()


async def test_l07_http_mcp_cli_queue_limits_parity_redaction_and_submit(
    tmp_path, monkeypatch, capsys
):
    from test_gateway_v2 import FakeTransport, auth, http_client, open_gateway
    from test_slurm_cli_v2 import _call_mcp, _run_cli

    raw = _restricted_raw(gpus_cap=2, nodes=1, benchmark_gpus=2)
    env = await open_gateway(tmp_path, raw=raw, transport=FakeTransport())
    client = await http_client(env.gw, env.gw.create_app())
    expected_limits = {
        "max_nodes": 1,
        "effective_max_nodes": 1,
        "max_gpus_per_node": 2,
        "max_cpus_per_node": 48,
        "max_mem_per_node_mib": 300000,
        "max_time_minutes": 720,
    }
    try:
        caps_resp = await client.get(
            "/v1/targets/rosi/slurm-capabilities", headers=auth("tok-alpaka")
        )
        assert caps_resp.status == 200
        caps = await caps_resp.json()
        prof = caps["queue_profiles"]["q-v100"]
        assert prof["max_nodes"] == 1
        assert prof["max_gpus_per_node"] == 2
        assert prof["max_cpus_per_node"] == 48
        assert prof["max_mem_per_node_mib"] == 300000
        assert prof["max_time_minutes"] == 720
        # Stub maxima stay None (redacted).
        assert caps["queue_profiles"]["next"]["max_nodes"] is None
        assert caps["queue_profiles"]["next"]["max_gpus_per_node"] is None
        # Hidden queue from restricted client is absent; no cross leakage.
        caps_r = await client.get(
            "/v1/targets/rosi/slurm-capabilities", headers=auth("tok-restricted")
        )
        assert caps_r.status == 200
        body_r = await caps_r.json()
        assert set(body_r["queue_profiles"]) == {"q-v100"}
        assert "q-h100" not in json.dumps(body_r)

        # HTTP preview: caps vs requested totals, denial over cap.
        prev = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert prev.status == 200, await prev.text()
        pbody = await prev.json()
        assert pbody["resources"] == {
            "nodes": 1,
            "gpus": 1,
            "cpus": 12,
            "memory_mib": 75000,
        }
        assert pbody["queue_limits"] == expected_limits
        assert pbody["planned"]["queue_limits"] == expected_limits
        assert pbody["effective_plan"]["queue_limits"] == expected_limits
        denied = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "overrides": {"gpus-per-node": 3},
            },
        )
        assert denied.status == 422
        assert (await denied.json())["code"] == "plan_invalid"
        # Hidden queue denied without leaking its name or caps.
        hidden = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-restricted"),
            json={"queue": "q-h100", "environment": "development"},
        )
        assert hidden.status in (403, 404)
        assert "q-h100" not in await hidden.text()

        # Test-only where authorized never submits and denies over-cap requests.
        test_ok = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=auth("tok-alpaka"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert test_ok.status == 200, await test_ok.text()
        tested = await test_ok.json()
        assert tested["submitted"] is False
        assert len(env.transport.test_calls) == 1
        test_bad = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "overrides": {"gpus-per-node": 3},
            },
        )
        assert test_bad.status == 422
        assert len(env.transport.test_calls) == 1
        assert env.transport.submits == []

        # Submit allowed with fake transport, and denied over-cap never submits.
        submit_ok = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "l07-ok",
            },
        )
        assert submit_ok.status == 200, await submit_ok.text()
        assert len(env.transport.submits) == 1
        submit_bad = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "l07-bad",
                "overrides": {"gpus-per-node": 3},
            },
        )
        assert submit_bad.status == 422
        assert (await submit_bad.json())["code"] == "plan_invalid"
        assert len(env.transport.submits) == 1
    finally:
        await client.close()
        await env.gw.stop()

    # MCP and CLI parity against a fresh live gateway.
    env2 = await open_gateway(
        tmp_path, raw=raw, transport=FakeTransport(), state_name="state2"
    )
    try:
        async with _served_gateway(env2) as base:
            mcp = await _call_mcp(
                base,
                "computeMCP_job_preview",
                {"target": "rosi", "queue": "q-v100", "environment": "development"},
                token="tok-alpaka",
            )
            assert mcp["queue_limits"] == expected_limits
            assert mcp["planned"]["queue_limits"] == expected_limits
            assert mcp["resources"]["gpus"] == 1
            capsys.readouterr()
            await _run_cli(
                monkeypatch,
                base,
                [
                    "--json",
                    "target-sbatch",
                    "rosi",
                    "--queue",
                    "q-v100",
                    "--environment",
                    "development",
                    "--dry-run",
                ],
                cfg=env2.cfg,
                token="tok-alpaka",
            )
            cli_json = json.loads(capsys.readouterr().out)
            assert cli_json["queue_limits"] == expected_limits
            assert cli_json["resources"] == mcp["resources"]
            capsys.readouterr()
            await _run_cli(
                monkeypatch,
                base,
                [
                    "target-sbatch",
                    "rosi",
                    "--queue",
                    "q-v100",
                    "--environment",
                    "development",
                    "--dry-run",
                ],
                cfg=env2.cfg,
                token="tok-alpaka",
            )
            text = capsys.readouterr().out
            assert "queue_limits:" in text
            assert '"effective_max_nodes": 1' in text
    finally:
        await env2.gw.stop()


# ---------------------------------------------------------------------------
# L08: reload semantics, omitted vs pinned hardware tracking, reauth
# ---------------------------------------------------------------------------


def _write_cfg(path: Path, raw: dict) -> None:
    path.write_text(_render_generic_toml(raw), encoding="utf-8")
    path.chmod(0o600)


def _reload_base_raw(*, gpus: int = 4, limits_gpus: int | None = None) -> dict:
    raw = base_v2_raw()
    target = raw["targets"]["rosi"]
    target["node"] = {"cpus": 48, "gpus": gpus, "memory": "300000M"}
    target["queues"].pop("q-h100", None)
    for client in raw.get("clients", {}).values():
        access = (client.get("access") or {}).get("rosi")
        if isinstance(access, dict):
            (access.get("queues") or {}).pop("q-h100", None)
    q = target["queues"]["q-v100"]
    q.pop("node", None)
    limits = {"nodes": 1, "time": "12:00:00"}
    if limits_gpus is not None:
        limits["gpus-per-node"] = limits_gpus
    # benchmark env default 4 GPUs matches the 4-GPU baseline; on upgrade to 8
    # it remains valid, on downgrade to 2 the config is invalid only when the
    # explicit pin exceeds hardware (tested separately).
    _to_nested(q, limits)
    return raw


def test_l08_reload_old_to_nested_omitted_upgrade_pinned_upgrade_and_downgrade(tmp_path):
    path = tmp_path / "config.toml"
    # Old flat config -> nested equal config: identical revision and plan.
    _write_cfg(path, base_v2_raw())
    old_cfg = load_config(path)
    old_snap = old_cfg.policy_snapshot
    old_plan = _plan(old_snap, environment="development")
    _write_cfg(path, _nested_raw())
    new_snap = reload_policy_atomic(path, expected_revision=old_snap.revision)
    assert new_snap.revision == old_snap.revision
    new_plan = _plan(new_snap, environment="development")
    assert new_plan.plan_digest == old_plan.plan_digest
    assert new_plan.rendered.sbatch_argv == old_plan.rendered.sbatch_argv

    # Omitted per-node ceiling tracks hardware upgrade 4 -> 8 GPUs.
    _write_cfg(path, _reload_base_raw(gpus=4, limits_gpus=None))
    omitted_snap = load_config(path).policy_snapshot
    q_small = omitted_snap.targets["rosi"].queues["q-v100"]
    assert q_small.max_gpus_per_node == 4
    _write_cfg(path, _reload_base_raw(gpus=8, limits_gpus=None))
    upgraded = reload_policy_atomic(path)
    q_up = upgraded.targets["rosi"].queues["q-v100"]
    assert q_up.max_gpus_per_node == 8
    assert upgraded.revision != omitted_snap.revision

    # Explicit equal pin stays 4 after hardware upgrade 4 -> 8.
    _write_cfg(path, _reload_base_raw(gpus=4, limits_gpus=4))
    pinned_snap = load_config(path).policy_snapshot
    assert pinned_snap.targets["rosi"].queues["q-v100"].max_gpus_per_node == 4
    _write_cfg(path, _reload_base_raw(gpus=8, limits_gpus=4))
    pinned_up = reload_policy_atomic(path)
    assert pinned_up.targets["rosi"].queues["q-v100"].max_gpus_per_node == 4
    assert pinned_up.revision != pinned_snap.revision  # hardware shape changed
    # Pin above downgraded hardware is rejected and the prior snapshot remains
    # usable/unchanged (atomic reload keeps the caller's active snapshot).
    prior = pinned_up
    _write_cfg(path, _reload_base_raw(gpus=2, limits_gpus=4))
    with pytest.raises(ConfigError) as downgraded:
        reload_policy_atomic(path)
    assert "gpus-per-node" in str(downgraded.value)
    assert "resolved node shape gpus 2" in str(downgraded.value)
    assert prior.revision == pinned_up.revision
    still_plan = _plan(prior, environment="development")
    assert still_plan.queue_limits["effective_max_nodes"] == 1


def test_l08_tighter_bounds_between_reservation_and_dispatch_no_reprice(tmp_path):
    from compute_mcp import jobs
    from test_jobs_v2 import (
        RecordingScheduler,
        make_manager,
        settings_factory,
        v2_raw,
    )

    raw_old = v2_raw()
    q = raw_old["targets"]["site"]["queues"]["q1"]
    _to_nested(q, {"nodes": 2, "time": "12:00:00"})
    q2 = raw_old["targets"]["site"]["queues"]["q2"]
    _to_nested(q2, {"nodes": 1, "time": "12:00:00"})
    path = tmp_path / "config.toml"
    _write_cfg(path, raw_old)
    old_snap = load_config(path).policy_snapshot
    req = PlanInput(
        principal="A",
        target="site",
        kind="private",
        queue="q1",
        environment="dev",
        overrides={"nodes": 2},
        request_id="tight-running",
    )
    plan_old = resolve_effective_plan(old_snap, req, mode="submit")
    assert plan_old.resources.nodes == 2
    manager, scheduler, store = make_manager(tmp_path / "caps")
    record = asyncio.run(
        manager.submit_managed(
            plan_old, req, old_snap, settings_factory=settings_factory
        )
    )
    assert scheduler.submit_calls == 1
    assert record.resources == plan_old.resources

    raw_tight = copy.deepcopy(raw_old)
    raw_tight["targets"]["site"]["queues"]["q1"]["limits"]["nodes"] = 1
    _write_cfg(path, raw_tight)
    tight_snap = reload_policy_atomic(path)
    assert tight_snap.revision != old_snap.revision
    # Existing job charge/resources are not repriced after reload/restart.
    restarted_store = jobs.JobStore(tmp_path / "caps")
    restarted = restarted_store.load_record(record.job_id)
    assert restarted.resources == plan_old.resources
    assert restarted.charged is True
    report = jobs.usage_report(tight_snap, restarted_store.scan(), "A", "site")
    assert report["target"]["used"] == 1
    assert report["queues"]["q1"]["used"] == 1

    # New request above tightened bounds is rejected without scheduler call.
    new_req = PlanInput(
        principal="A",
        target="site",
        kind="private",
        queue="q1",
        environment="dev",
        overrides={"nodes": 2},
        request_id="tight-new",
    )
    with pytest.raises(PlanInvalid) as denied:
        resolve_effective_plan(tight_snap, new_req, mode="submit")
    assert "max-nodes = 1" in str(denied.value)

    # Reserved intent from the old snapshot cannot dispatch under tightened
    # policy: dispatch reauthorization aborts stale/denied without submit.
    store2 = jobs.JobStore(tmp_path / "store2")
    dispatch_req = PlanInput(
        principal="A",
        target="site",
        kind="private",
        queue="q1",
        environment="dev",
        overrides={"nodes": 2},
        request_id="tight-dispatch",
    )
    dispatch_plan = resolve_effective_plan(old_snap, dispatch_req, mode="submit")
    admission = store2.reserve_intent(
        old_snap, dispatch_req, dispatch_plan, now=2000.0
    )
    assert admission.status == "reserved"
    decision = store2.authorize_dispatch(
        admission.record.job_id,
        admission.dispatch_token,
        tight_snap,
        now=2001.0,
    )
    assert decision.status != "reserved"
    assert decision.code in ("stale_policy", "plan_invalid")
    assert decision.record is not None
    assert decision.record.resources == dispatch_plan.resources


# ---------------------------------------------------------------------------
# L09: wizard, draft, installer, migration round trips
# ---------------------------------------------------------------------------


def _load_rendered_queue(raw_base: dict, fragment_text: str, queue_alias: str) -> dict:
    parsed = tomllib.loads(fragment_text)["targets"]["rosi"]["queues"][queue_alias]
    raw = copy.deepcopy(raw_base)
    raw["targets"]["rosi"]["queues"][queue_alias] = parsed
    return raw


def test_l09_setup_direct_rendering_scalar_placement_pins_and_zero():
    from compute_mcp.setup import (
        QueueEnvironmentAnswers,
        QueueProfileAnswers,
        TestPolicyAnswers,
        render_v2_queue_block,
    )

    envs = (
        QueueEnvironmentAnswers(
            name="development",
            image="docker://ubuntu:24.04",
            architecture="x86_64",
            gpus_per_node=1,
            walltime="02:00:00",
        ),
    )
    omitted = QueueProfileAnswers(
        name="q-v100",
        partition="gpu-v100-int",
        account="project123",
        qos="normal",
        max_nodes=2,
        max_time="12:00:00",
        default_time="01:00:00",
        default_environment="development",
        environments=envs,
        node_cpus=48,
        node_gpus=4,
        node_memory="300000M",
    )
    text = render_v2_queue_block("rosi", omitted)
    parsed = tomllib.loads(text)["targets"]["rosi"]["queues"]["q-v100"]
    assert parsed["default-time"] == "01:00:00"
    assert parsed["default-environment"] == "development"
    assert parsed["limits"] == {"nodes": 2, "time": "12:00:00"}
    assert "default-time" not in parsed["limits"]
    for key in FLAT_KEYS:
        assert key not in parsed
    # Every queue scalar precedes the limits child table.
    assert text.index("default-time =") < text.index(".limits]")
    assert text.index("default-environment =") < text.index(".limits]")

    # Explicit pins including zero GPU and restrictive memory/CPU are preserved.
    pinned = QueueProfileAnswers(
        name="q-v100",
        partition="gpu-v100-int",
        account="project123",
        qos="normal",
        max_nodes=1,
        max_time="12:00:00",
        default_time="01:00:00",
        default_environment="development",
        environments=envs,
        node_cpus=48,
        node_gpus=4,
        node_memory="300000M",
        limits_gpus_per_node=0,
        limits_cpus_per_node=24,
        limits_mem_per_node="150000M",
    )
    ptext = render_v2_queue_block("rosi", pinned)
    pparsed = tomllib.loads(ptext)["targets"]["rosi"]["queues"]["q-v100"]
    assert pparsed["limits"] == {
        "nodes": 1,
        "time": "12:00:00",
        "gpus-per-node": 0,
        "cpus-per-node": 24,
        "mem-per-node": "150000M",
    }
    # Test table stays independent and never contains limits.
    with_test = copy.deepcopy(omitted)
    with_test.test = TestPolicyAnswers(
        partition="gpu-v100-int",
        pairs=(("project123", "normal"),),
        max_nodes=1,
        max_gpus_per_node=1,
        max_cpus_per_node=16,
        max_mem_per_node="64000M",
        max_time="00:10:00",
    )
    tparsed = tomllib.loads(
        render_v2_queue_block("rosi", with_test)
    )["targets"]["rosi"]["queues"]["q-v100"]
    assert tparsed["limits"] == {"nodes": 2, "time": "12:00:00"}
    assert tparsed["test"]["max-gpus-per-node"] == 1
    assert "limits" not in tparsed["test"]

    # Stub renders no limits and rejects runnable limit fields.
    stub = QueueProfileAnswers(name="next", partition="gpu-next", stub=True)
    assert "limits" not in tomllib.loads(
        render_v2_queue_block("rosi", stub)
    )["targets"]["rosi"]["queues"]["next"]
    with pytest.raises(ConfigError):
        render_v2_queue_block("rosi", copy.deepcopy(pinned).__class__(
            **{**pinned.__dict__, "stub": True}
        ))

    # Rendered queue loads through production validation.
    raw = _load_rendered_queue(base_v2_raw(), text, "q-v100")
    raw_q_access = raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["q-v100"]
    raw_q_access["environments"] = ["development"]
    raw_q_access.pop("test", None)
    cfg = parse_config(raw)
    profile = cfg.policy_snapshot.targets["rosi"].queues["q-v100"]
    assert (profile.max_nodes, profile.max_gpus_per_node, profile.max_cpus_per_node) == (
        2,
        4,
        48,
    )


def test_l09_setup_wizard_path_omits_per_node_caps(tmp_path):
    from compute_mcp.setup import Wizard, collect_target

    values = iter(
        [
            "rosi",
            "tunnel",
            "rosi",
            "agent",
            "/home/u/.ssh/k",
            "",
            "n",
            "y",  # auto-connect
            "y",  # configure container
            "apptainer",
            "$HOME/computemcp",
            "docker://ubuntu:24.04",
            "",
            "y",  # build/start container
            "",
            "y",  # Slurm?
            "direct",  # job transport
            "y",  # configure node capacities
            "48",  # cpus
            "4",  # gpus
            "300000M",  # memory
            "",  # single-node default
            "",  # multi-node default
            "2",  # max nodes
            "gpu-v100-int",  # sbatch partition
            "01:00:00",  # sbatch time
            "",  # sbatch account
            "",  # cpu bind default? (if asked)
            # v2 queue section
            "q-v100",
            "gpu-v100-int",
            "project123",
            "normal",
            "development",
            "docker://ubuntu:24.04",
            "12:00:00",  # max time
            "01:00:00",  # default time
            "",  # resource pool (existing or blank)
        ]
    )

    def _input(prompt=""):
        try:
            return next(values)
        except StopIteration as exc:
            raise AssertionError(f"wizard asked more questions than provided: {prompt}") from exc

    wizard = Wizard(input_fn=_input, print_fn=lambda *a, **k: None, terminal=True)
    # Reuse existing resource pool name so the wizard only needs queue answers.
    answers = collect_target(
        wizard,
        set(),
        config_version=2,
        existing_resource_pools=("rosi-site",),
    )
    profile = answers.queue_profiles[0]
    assert profile.limits_gpus_per_node is None
    assert profile.limits_cpus_per_node is None
    assert profile.limits_mem_per_node is None
    from compute_mcp.setup import render_v2_queue_block

    parsed = tomllib.loads(
        render_v2_queue_block("rosi", profile)
    )["targets"]["rosi"]["queues"][profile.name]
    assert parsed["limits"] == {"nodes": 1, "time": "12:00:00"}


async def test_l09_draft_installer_nested_limits_and_pending_trust(tmp_path):
    from test_slurm_draft_v2 import (
        make_v2_env,
        raw_without_hooks,
        validate_merged_artifact,
    )
    from compute_mcp.slurm_draft import installer_preview

    raw = raw_without_hooks()
    env = make_v2_env(tmp_path / "env", raw=raw)
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-v100",
        association={"account": "project123", "qos": "normal"},
        now=env.clock.now(),
    )
    full = env.service.render_installer_artifacts(
        draft, redact=False, principal="alpaka", snapshot=env.snapshot, now=env.clock.now()
    )
    assert full.trust_status == "pending"
    assert full.installer is not None
    parsed = tomllib.loads(full.toml_fragment)
    queue = parsed["targets"]["rosi-v100"]["queues"]["q-v100"]
    assert queue["default-environment"] == "default"
    assert queue["default-time"] in ("01:00:00", "00:10:00")
    assert "default-time" not in queue["limits"]
    # Conservative computed caps stay explicit and pinned in nested limits
    # (source queue caps narrowed by the source test policy).
    assert queue["limits"] == {
        "nodes": 1,
        "time": "01:00:00",
        "gpus-per-node": 2,
        "cpus-per-node": 24,
        "mem-per-node": "150000M",
    }
    for key in FLAT_KEYS:
        assert key not in queue
    # Scalar placement before child tables.
    qstart = full.toml_fragment.index("queues.q-v100]")
    limits_at = full.toml_fragment.index("queues.q-v100.limits]")
    node_at = full.toml_fragment.index("queues.q-v100.node]")
    assert qstart < limits_at < node_at
    # Public redacted artifact validates when merged with separate ACL patch.
    validate_merged_artifact(
        tmp_path,
        raw,
        draft.artifacts.toml_fragment,
        draft.artifacts.acl_patch,
        "rosi-v100",
    )
    assert "host_key_sha256" not in queue["environments"]["default"]
    # Installer preview remains non-mutating and validates the nested fragment.
    root_dir = tmp_path / "installer"
    root_dir.mkdir()
    config_path = root_dir / "config.toml"
    config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)
    before = config_path.read_bytes()
    revision = str(load_config(config_path).policy_snapshot.revision)
    preview = installer_preview(
        config_path,
        full.toml_fragment,
        target_name="rosi-v100",
        expected_revision=revision,
        redacted=True,
    )
    assert preview.status == "ready"
    assert preview.validated is True
    assert preview.trust_status == "pending"
    assert config_path.read_bytes() == before

    # Stub draft stays non-submittable/pending trust and writes conservative
    # computed caps in nested limits (never a flat spelling or inferred grant).
    base = base_v2_raw()
    stub_env = make_v2_env(tmp_path / "stub", raw=base)
    stub_draft = await stub_env.service.create(
        stub_env.snapshot, "alpaka", "rosi", "next", "rosi-next", now=stub_env.clock.now()
    )
    stub_queue = tomllib.loads(stub_draft.artifacts.toml_fragment)[
        "targets"
    ]["rosi-next"]["queues"]["next"]
    assert stub_queue["limits"] == {
        "nodes": 1,
        "time": "00:10:00",
        "gpus-per-node": 1,
        "cpus-per-node": 16,
        "mem-per-node": "64000M",
    }
    for key in FLAT_KEYS:
        assert key not in stub_queue
    assert stub_draft.artifacts.installer is None
    assert stub_draft.artifacts.trust_status == "pending"


def test_l09_migration_writes_nested_limits_equal_pins_and_roundtrip(tmp_path):
    from test_slurm_migrate import _managed_raw, _write_single
    from compute_mcp.slurm_migrate import migrate_config, plan_environment_migration

    raw = _managed_raw()
    entry = _write_single(tmp_path, raw)
    before = entry.read_bytes()
    report = plan_environment_migration(entry)
    assert report.status == "ok"
    assert all(item.equal for item in report.comparisons)
    out = tmp_path / "migrated"
    written = migrate_config(entry, output_dir=out, write=True)
    assert written.status == "ok"
    assert entry.read_bytes() == before
    candidate = Path(written.generated_files[0])
    parsed = tomllib.loads(candidate.read_text(encoding="utf-8"))
    queue = parsed["targets"]["rosi"]["queues"]["gpu-v100"]
    # All old explicit caps (including equal-to-hardware pins) translate to
    # nested limits; no flat spelling is left behind and default-time stays
    # a queue scalar.
    assert queue["limits"] == {
        "nodes": 2,
        "time": "12:00:00",
        "gpus-per-node": 4,
        "cpus-per-node": 48,
        "mem-per-node": "300000M",
    }
    assert queue["default-time"] == "01:00:00"
    assert "default-time" not in queue["limits"]
    for key in FLAT_KEYS:
        assert key not in queue
    loaded = load_config(candidate)
    profile = loaded.policy_snapshot.targets["rosi"].queues["gpu-v100"]
    assert (
        profile.max_nodes,
        profile.max_gpus_per_node,
        profile.max_cpus_per_node,
        profile.max_mem_mib_per_node,
        profile.max_time_minutes,
    ) == (2, 4, 48, 300000, 720)
    # Stub with test policy remains a stub with no limits.
    gpu_extra = parsed["targets"]["rosi"]["queues"].get("gpu-extra")
    if gpu_extra is not None:
        assert "limits" not in gpu_extra
    assert isinstance(
        loaded.policy_snapshot.targets["rosi"].queues.get("gpu-extra"), StubQueue
    ) or "gpu-extra" not in loaded.policy_snapshot.targets["rosi"].queues


# ---------------------------------------------------------------------------
# L10: documented A/B/C examples through loader/planner, negative old cap
# ---------------------------------------------------------------------------


def test_l10_documented_a_b_c_examples_load_and_plan():
    # Example A: standard V100 no repeated capacities (base nested raw).
    snap_a = parse_config(_nested_raw()).policy_snapshot
    plan_a = _plan(snap_a, environment="development")
    assert plan_a.resources.gpus == 1
    assert snap_a.targets["rosi"].queues["q-v100"].max_gpus_per_node == 4
    # Example B: restricted V100 with benchmark set to 2.
    snap_b = parse_config(
        _restricted_raw(gpus_cap=2, nodes=1, benchmark_gpus=2)
    ).policy_snapshot
    assert snap_b.targets["rosi"].queues["q-v100"].max_gpus_per_node == 2
    assert _plan(snap_b, environment="benchmark").resources.gpus == 2
    # Example C: independent H100 limits (queue-local node, no sibling leak).
    raw_c = _nested_raw()
    q_h = raw_c["targets"]["rosi"]["queues"]["q-h100"]
    q_h["limits"] = {"nodes": 1, "time": "04:00:00"}
    snap_c = parse_config(raw_c).policy_snapshot
    qh = snap_c.targets["rosi"].queues["q-h100"]
    assert (qh.max_nodes, qh.max_gpus_per_node, qh.max_cpus_per_node) == (
        1,
        8,
        128,
    )
    assert qh.max_mem_mib_per_node == 1024000
    assert _plan(snap_c, queue="q-h100", environment="development").resources.gpus == 2


def test_l10_negative_dropping_any_old_flat_cap_is_rejected():
    for missing in FLAT_KEYS:
        raw = base_v2_raw()
        q = raw["targets"]["rosi"]["queues"]["q-v100"]
        q.pop(missing)
        with pytest.raises(ConfigError) as excinfo:
            parse_config(raw)
        text = str(excinfo.value)
        assert "rosi.queues.q-v100" in text
        assert missing in text
