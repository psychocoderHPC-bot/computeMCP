# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Policy, planner and allocation tests for locked presets (Task C).

Pure/offline coverage: selector resolution and surface denial, fixed/open pair
authorization, presence tracking, lock comparison/injection without rounding,
zero-GPU locks, planner caps, structured argv verification, additive plan
fields/digests/summary, discovery/capability redaction and no-preset
preservation.  No gateway, transport, store or live scheduler is contacted.
"""

from __future__ import annotations

import copy
import dataclasses
import json
import textwrap
import tomllib
from types import MappingProxyType

import pytest

from compute_mcp.allocation import (
    PresetLockMismatch,
    compare_request_value_to_lock,
    compute_plan,
    merge_plan_defaults,
    merge_preset_locks_into_request,
)
from compute_mcp.config import (
    AllocationConfig,
    ConfigError,
    NodeConfig,
    SlurmConfig,
    SlurmStageConfig,
    TargetConfig,
    TransportConfig,
    parse_config,
)
from compute_mcp.presets import (
    PresetGrant,
    ResolvedPresetPolicy,
    parse_preset_definitions_v2,
)
from compute_mcp.slurm_policy import (
    PlanInput,
    PlanInvalid,
    PlanScope,
    PolicyDenied,
    PolicyError,
    PresetLocked,
    ResourceVector,
    SelectorResolution,
    build_policy_snapshot,
    effective_access_summary,
    preset_pair_authorized,
    resolve_effective_plan,
    resolve_selector,
    verify_preset_locks,
    verify_rendered_plan,
    render_plan,
    plan_summary,
    _reconstruct_target_and_resolved,
)

import test_slurm_draft_v2 as _draft_fixture

_FLAT_TO_NESTED_KEYS = {
    "max-nodes": "nodes",
    "max-time": "time",
    "max-gpus-per-node": "gpus-per-node",
    "max-cpus-per-node": "cpus-per-node",
    "max-mem-per-node": "mem-per-node",
}


def _canonicalize_raw(raw: dict) -> dict:
    for target in raw.get("targets", {}).values():
        if not isinstance(target, dict):
            continue
        slurm = target.get("slurm")
        if isinstance(slurm, dict):
            for stage in ("sbatch", "srun"):
                mapping = slurm.pop(f"{stage}-map", None)
                if mapping is not None:
                    slurm.setdefault(stage, {})["mapping"] = mapping
        for queue in target.get("queues", {}).values():
            if not isinstance(queue, dict) or "limits" in queue:
                continue
            flat = {
                key: queue.pop(key)
                for key in list(queue)
                if key in _FLAT_TO_NESTED_KEYS
            }
            if flat:
                queue["limits"] = {
                    _FLAT_TO_NESTED_KEYS[key]: value
                    for key, value in flat.items()
                }
    return raw


def base_v2_raw() -> dict:
    return _canonicalize_raw(_draft_fixture.base_v2_raw())

PIN_A = "SHA256:" + "A" * 43
PIN_C = "SHA256:" + "C" * 43


# ---------------------------------------------------------------------------
# Fixtures / helpers
# ---------------------------------------------------------------------------

DEFINITIONS_TOML = """
[presets.rosi-base]
target = "rosi"
queue = "q-v100"
environment = "development"
slurm.sbatch.time = "02:00:00"

[presets.rosi-short]
inherits = "rosi-base"
slurm.sbatch.time = "00:30:00"
allocation.nodes = 1
allocation.gpus-per-node = 1

[presets.short-two]
inherits = "rosi-short"

[presets.rosi-scaling]
inherits = "rosi-base"
slurm.sbatch.time = "01:00:00"

[presets.rosi-benchmark]
target = "rosi"
queue = "q-v100"
environment = "benchmark"
allocation.nodes = 1
allocation.gpus-per-node = 4
slurm.sbatch.time = "06:00:00"

[presets."rosi.quick"]
target = "rosi"
slurm.sbatch.time = "00:15:00"

[presets.queue-only]
target = "rosi"
queue = "q-v100"
slurm.sbatch.time = "00:15:00"

[presets.one-gpu]
target = "rosi"
queue = "q-v100"
environment = "development"
allocation.gpus-per-node = 1
slurm.sbatch.time = "00:30:00"

[presets.rosi-mem]
target = "rosi"
queue = "q-v100"
environment = "development"
allocation.nodes = 1
allocation.gpus-per-node = 1
allocation.mem-per-node = "75000M"
slurm.sbatch.time = "00:30:00"
"""


def _base_raw() -> dict:
    raw = base_v2_raw()
    raw["clients"]["ci"] = {
        "token": "tok-ci",
        "label": "Restricted CI",
        "access": {"rosi": {"max-jobs": 2}},
    }
    return raw


def _definitions(toml_text: str = DEFINITIONS_TOML):
    parsed = tomllib.loads(textwrap.dedent(toml_text))
    return parse_preset_definitions_v2(
        parsed.get("presets"), real_target_names=frozenset({"rosi"})
    )


def _grant(client_id: str, alias: str, max_jobs: int = 1) -> PresetGrant:
    return PresetGrant(
        client_id=client_id,
        alias=alias,
        max_jobs=max_jobs,
        source_path=f"clients.{client_id}.presets.{alias}",
    )


def _attach_and_build(
    config,
    definitions_toml: str = DEFINITIONS_TOML,
    grants: dict[str, tuple[tuple[str, int], ...]] | None = None,
):
    definitions = _definitions(definitions_toml)
    object.__setattr__(config, "preset_definitions", definitions)
    grants = grants or {}
    for client_id, client in config.clients.items():
        specs = grants.get(client_id, ())
        client_grants = {
            alias: _grant(client_id, alias, max_jobs)
            for alias, max_jobs in specs
        }
        object.__setattr__(
            client,
            "preset_grants",
            MappingProxyType(client_grants),
        )
    snapshot = build_policy_snapshot(config)
    object.__setattr__(config, "policy_snapshot", snapshot)
    return snapshot


def _build(
    *,
    raw: dict | None = None,
    definitions_toml: str = DEFINITIONS_TOML,
    grants: dict[str, tuple[tuple[str, int], ...]] | None = None,
):
    cfg = parse_config(_base_raw() if raw is None else raw)
    snapshot = _attach_and_build(cfg, definitions_toml, grants)
    return cfg, snapshot


def _ci_short_fixture():
    return _build(grants={"ci": (("rosi-short", 1),)})


def _raw_with_flat_to_nested_limits(limits_v100: dict, limits_h100: dict) -> dict:
    raw = _base_raw()
    queues = raw["targets"]["rosi"]["queues"]
    flat = (
        "max-nodes",
        "max-gpus-per-node",
        "max-cpus-per-node",
        "max-mem-per-node",
        "max-time",
    )
    for name, limits in (("q-v100", limits_v100), ("q-h100", limits_h100)):
        queue = queues[name]
        for key in flat:
            queue.pop(key, None)
        queue["limits"] = copy.deepcopy(limits)
    return raw


def _cpu_only_raw() -> dict:
    raw = _base_raw()
    target = raw["targets"]["rosi"]
    target["node"] = {"cpus": 16, "memory": "64000M"}
    target["allocation"]["max-nodes"] = 1
    queue = target["queues"]["q-v100"]
    queue["node"] = {"cpus": 16, "gpus": 0, "memory": "64000M"}
    queue["limits"] = {
        "nodes": 1,
        "time": "04:00:00",
        "gpus-per-node": 0,
        "cpus-per-node": 16,
        "mem-per-node": "64000M",
    }
    queue["default-time"] = "01:00:00"
    queue["allocation"] = {
        "single-node": "cpu-proportional",
        "multi-node": "full",
        "max-nodes": 1,
    }
    cpu_env = {
        "development": {
            "architecture": "x86_64",
            "root_mode": "fakeroot",
            "host_key_sha256": PIN_A,
        }
    }
    cpu_env["benchmark"] = copy.deepcopy(cpu_env["development"])
    queue["environments"] = copy.deepcopy(cpu_env)
    h100 = target["queues"]["q-h100"]
    h100["node"] = {"cpus": 16, "gpus": 0, "memory": "64000M"}
    h100["limits"] = {
        "nodes": 1,
        "time": "04:00:00",
        "gpus-per-node": 0,
        "cpus-per-node": 16,
        "mem-per-node": "64000M",
    }
    h100["default-time"] = "01:00:00"
    h100["allocation"] = {
        "single-node": "cpu-proportional",
        "multi-node": "full",
        "max-nodes": 1,
    }
    h100["environments"] = copy.deepcopy(cpu_env)
    return raw


def _exclusive_raw() -> dict:
    raw = _base_raw()
    queue = raw["targets"]["rosi"]["queues"]["q-v100"]
    queue["allocation"] = {
        "single-node": "exclusive",
        "multi-node": "full",
        "max-nodes": 2,
    }
    queue["environments"]["development"] = {
        "architecture": "x86_64",
        "root_mode": "fakeroot",
        "host_key_sha256": PIN_A,
        "gpus-per-node": 4,
        "cpus-per-node": 48,
        "mem-per-node": "300000M",
        "walltime": "02:00:00",
    }
    return raw


def _script_target():
    return TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(
            kind="direct", remote_host="127.0.0.1", remote_port=2222
        ),
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
        node=NodeConfig(cpus=48, gpus=4, memory="300000M"),
        allocation=AllocationConfig(
            single_node="gpu-proportional",
            multi_node="full",
            max_nodes=2,
        ),
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                options={"ntasks-per-node": 1},
                mapping={
                    "nodes": "nodes",
                    "gpus-per-node": "gres",
                    "cpus-per-node": "cpus-per-task",
                    "memory-per-node": "mem",
                    "exclusive": "exclusive",
                },
            ),
            srun=SlurmStageConfig(
                options={"ntasks-per-node": 1},
                mapping={
                    "nodes": "nodes",
                    "cpus-per-node": "cpus-per-task",
                },
            ),
        ),
    )


# ---------------------------------------------------------------------------
# Allocation helpers
# ---------------------------------------------------------------------------


def test_allocation_compare_request_value_to_lock_matrix():
    # Equal normalized values are accepted without changing precision.
    assert compare_request_value_to_lock("nodes", 2, 2) == (True, 2, "")
    assert compare_request_value_to_lock("gpus-per-node", 0, 0) == (True, 0, "")
    assert compare_request_value_to_lock("cpus-per-node", 12, 12) == (True, 12, "")
    assert compare_request_value_to_lock(
        "mem-per-node", "1024M", 1024
    ) == (True, 1024, "")
    assert compare_request_value_to_lock(
        "mem-per-node", 1024, 1024
    ) == (True, 1024, "")
    assert compare_request_value_to_lock("mem-per-node", "1G", 1024) == (
        True,
        1024,
        "",
    )
    assert compare_request_value_to_lock("walltime", "30", 30) == (True, 30, "")
    assert compare_request_value_to_lock(
        "walltime", "00:30:00", 30
    ) == (True, 30, "")
    assert compare_request_value_to_lock("mode", "full", "full") == (
        True,
        "full",
        "",
    )
    assert compare_request_value_to_lock("queue", "q-v100", "q-v100") == (
        True,
        "q-v100",
        "",
    )

    # Different values (including smaller/zero) are conflicts, not rounds.
    assert compare_request_value_to_lock("nodes", 1, 2)[0] is False
    assert compare_request_value_to_lock("nodes", 1, 2)[2] == "value_conflict"
    assert compare_request_value_to_lock("nodes", 0, 2) == (
        False,
        0,
        "value_conflict",
    )
    assert compare_request_value_to_lock("nodes", -1, 2)[2] == "value_conflict"
    assert compare_request_value_to_lock("gpus-per-node", 2, 1) == (
        False,
        2,
        "value_conflict",
    )
    assert compare_request_value_to_lock("gpus-per-node", 1, 0) == (
        False,
        1,
        "value_conflict",
    )
    assert compare_request_value_to_lock("mem-per-node", "512M", 1024)[2] == (
        "value_conflict"
    )
    assert compare_request_value_to_lock("mem-per-node", "0M", 1024) == (
        False,
        "0M",
        "value_conflict",
    )
    assert compare_request_value_to_lock("walltime", "00:10:00", 30)[2] == (
        "value_conflict"
    )
    assert compare_request_value_to_lock("walltime", "0", 30) == (
        False,
        "0",
        "value_conflict",
    )
    assert compare_request_value_to_lock("mode", "full", "gpu-proportional")[
        2
    ] == "value_conflict"
    assert compare_request_value_to_lock("queue", "q-h100", "q-v100")[2] == (
        "value_conflict"
    )

    # Unsupported precision / bool / float never round into equality.
    for key, value, lock in (
        ("walltime", "00:30:15", 30),
        ("walltime", "00:30", 30),  # existing MM:SS parser -> 30 seconds
        ("mem-per-node", "512K", 1024),
        ("mem-per-node", "1024.5M", 1024),
        ("nodes", True, 1),
        ("nodes", 1.0, 1),
        ("gpus-per-node", False, 0),
    ):
        equal, normalized, reason = compare_request_value_to_lock(
            key, value, lock
        )
        assert equal is False and normalized is None
        assert reason == "unsupported_precision", (key, value, reason)

    # Null/containers/wrong types are invalid values.
    for key, value in (
        ("nodes", None),
        ("nodes", [1]),
        ("nodes", {"nodes": 1}),
        ("nodes", "1"),
        ("mem-per-node", "garbage"),
        ("walltime", "not-a-duration"),
        ("queue", "bad/name"),
        ("queue", None),
        ("gpus-per-node", -1),
    ):
        equal, normalized, reason = compare_request_value_to_lock(
            key, value, 1
        )
        assert equal is False and normalized is None
        assert reason == "invalid_value", (key, value, reason)


def test_allocation_merge_locks_injects_and_rejects_without_leaking_values():
    explicit = {"nodes": 2, "mem-per-node": "1G", "cpus-per-node": 8}
    snapshot_explicit = copy.deepcopy(explicit)
    locks = {
        "nodes": 2,
        "gpus-per-node": 1,
        "mode": "full",
        "cpus-per-node": 8,
        "mem-per-node": 1024,
    }
    merged = merge_preset_locks_into_request(
        explicit, request_locks=locks
    )
    assert merged == {
        "nodes": 2,
        "gpus-per-node": 1,
        "mode": "full",
        "cpus-per-node": 8,
        "mem-per-node": 1024,
    }
    assert explicit == snapshot_explicit  # no mutation
    assert locks == {
        "nodes": 2,
        "gpus-per-node": 1,
        "mode": "full",
        "cpus-per-node": 8,
        "mem-per-node": 1024,
    }

    # Explicit conflicting value names only the canonical path/reason.
    with pytest.raises(PresetLockMismatch) as excinfo:
        merge_preset_locks_into_request(
            {"nodes": 1}, request_locks={"nodes": 2}
        )
    assert excinfo.value.path == "allocation.nodes"
    assert excinfo.value.reason == "value_conflict"
    assert "1" not in str(excinfo.value).replace("allocation", "")
    assert "2" not in str(excinfo.value).replace("allocation", "")

    assert compare_request_value_to_lock(
        "walltime", "00:30:15", 30
    ) == (False, None, "unsupported_precision")

    # Zero gpus lock: explicit equal zero accepted but not forwarded; nonzero
    # explicit conflicts; omitted lock is not injected into compute_plan.
    assert merge_preset_locks_into_request(
        {}, request_locks={"gpus-per-node": 0}
    ) == {}
    assert merge_preset_locks_into_request(
        {"gpus-per-node": 0}, request_locks={"gpus-per-node": 0}
    ) == {}
    with pytest.raises(PresetLockMismatch) as excinfo:
        merge_preset_locks_into_request(
            {"gpus-per-node": 1}, request_locks={"gpus-per-node": 0}
        )
    assert excinfo.value.path == "allocation.gpus-per-node"
    assert excinfo.value.reason == "value_conflict"

    # Unlocked explicit values are normalized but not locked.
    assert merge_preset_locks_into_request(
        {"mem-per-node": "512M"}, request_locks={}
    ) == {"mem-per-node": 512}


def test_allocation_locked_per_node_survives_defaults_and_fails_multi_node_full():
    target = _script_target()
    locks = {"gpus-per-node": 1}
    merged = merge_preset_locks_into_request(
        {"nodes": 2}, request_locks=locks
    )
    assert merged == {"nodes": 2, "gpus-per-node": 1}
    # Request-origin lock is not cleared by multi-node full expansion; the
    # contradictory partial lock remains explicit and the planner rejects it.
    layer = merge_plan_defaults(
        queue_defaults={
            "gpus-per-node": 4,
            "cpus-per-node": 48,
            "mem-per-node": 300000,
        },
        explicit_overrides=merged,
        queue_mode="full",
        max_nodes=2,
    )
    assert layer.overrides["nodes"] == 2
    assert layer.overrides["gpus-per-node"] == 1
    assert layer.origins["gpus-per-node"] == "request"
    with pytest.raises(ConfigError, match="complete configured per-node"):
        compute_plan(target, dict(layer.overrides))

    # CPU-only target: a zero lock is represented by the planner's CPU path.
    cpu_target = _script_target()
    cpu_target = dataclasses.replace(
        cpu_target,
        node=NodeConfig(cpus=16, memory="64000M"),
        allocation=AllocationConfig(
            single_node="cpu-proportional",
            multi_node="full",
            max_nodes=1,
        ),
    )
    cpu_merged = merge_preset_locks_into_request(
        {}, request_locks={"gpus-per-node": 0}
    )
    assert cpu_merged == {}
    cpu_plan = compute_plan(cpu_target, cpu_merged)
    assert cpu_plan.gpus_per_node == 0
    assert cpu_plan.cpus_per_node == 16


# ---------------------------------------------------------------------------
# Snapshot presets/revision and no-preset preservation
# ---------------------------------------------------------------------------


def test_no_preset_revision_plan_render_and_summary_unchanged():
    raw = _base_raw()
    config = parse_config(raw)
    baseline = config.policy_snapshot
    assert isinstance(baseline.presets, ResolvedPresetPolicy)
    assert dict(baseline.presets.definitions) == {}
    assert dict(baseline.presets.grants) == {}
    request = PlanInput(
        principal="alpaka",
        target="rosi",
        queue="q-v100",
        environment="development",
        overrides={"nodes": 1, "gpus-per-node": 1},
        walltime="00:30:00",
    )
    plan_a = resolve_effective_plan(baseline, request, mode="preview")
    summary_a = dict(plan_summary(plan_a))
    assert "selector" not in summary_a
    assert "preset" not in summary_a
    assert "preset_locks" not in summary_a
    assert plan_a.selector is None
    assert plan_a.preset_alias is None
    assert dict(plan_a.preset_locks) == {}
    assert plan_a.preset_binding_digest is None
    assert plan_a.preset_lock_digest is None
    assert plan_a.preset_parent_chain == ()

    # Attaching empty preset fields must not alter revision/digests/rendering.
    object.__setattr__(config, "preset_definitions", MappingProxyType({}))
    for client in config.clients.values():
        object.__setattr__(client, "preset_grants", MappingProxyType({}))
    rebuilt = build_policy_snapshot(config)
    assert rebuilt.revision == baseline.revision
    plan_b = resolve_effective_plan(rebuilt, request, mode="preview")
    assert plan_b.intent_digest == plan_a.intent_digest
    assert plan_b.plan_digest == plan_a.plan_digest
    assert plan_b.rendered == plan_a.rendered
    assert dict(plan_summary(plan_b)) == summary_a
    assert dict(effective_access_summary(rebuilt, "alpaka"))[
        "rosi"
    ]["queues"] == dict(effective_access_summary(baseline, "alpaka"))[
        "rosi"
    ]["queues"]
    assert effective_access_summary(rebuilt, "alpaka")["rosi"][
        "presets"
    ] == {}


def test_presets_revision_gating_parent_edit_and_equal_default_lock():
    raw = _base_raw()
    base_cfg = parse_config(raw)
    base_revision = base_cfg.policy_snapshot.revision

    _, snapshot = _build(grants={"ci": (("rosi-short", 1),)})
    assert dict(snapshot.presets.definitions)["rosi-short"].parent_chain == (
        "rosi-base",
        "rosi-short",
    )
    assert snapshot.revision != base_revision
    short_a = snapshot.presets.definitions["rosi-short"]

    # Definitions alone (no grants) still enter the revision; parent edit
    # changes the child provenance/binding digest and the snapshot revision.
    edited = DEFINITIONS_TOML.replace(
        'slurm.sbatch.time = "02:00:00"', 'slurm.sbatch.time = "02:30:00"', 1
    )
    _, snapshot_b = _build(definitions_toml=edited, grants={"ci": (("rosi-short", 1),)})
    short_b = snapshot_b.presets.definitions["rosi-short"]
    assert short_b.binding_digest != short_a.binding_digest
    assert snapshot_b.revision != snapshot.revision

    _, definitions_only = _build(grants={})
    assert definitions_only.revision != base_revision
    assert dict(definitions_only.presets.grants) == {}

    # A lock equal to a current default differs from no lock.
    with_lock = DEFINITIONS_TOML + """
[presets."lock-default"]
target = "rosi"
queue = "q-v100"
environment = "development"
slurm.sbatch.time = "02:00:00"
"""
    without_lock = DEFINITIONS_TOML + """
[presets."lock-default"]
target = "rosi"
queue = "q-v100"
environment = "development"
"""
    _, snap_lock = _build(definitions_toml=with_lock)
    _, snap_none = _build(definitions_toml=without_lock)
    assert (
        snap_lock.presets.definitions["lock-default"].lock_digest
        != snap_none.presets.definitions["lock-default"].lock_digest
    )
    assert snap_lock.revision != snap_none.revision


# ---------------------------------------------------------------------------
# Fixed-pair alias resolution, locks, presence and effective plan
# ---------------------------------------------------------------------------


def test_ci_fixed_pair_alias_without_direct_queue_and_additive_plan():
    _, snapshot = _ci_short_fixture()
    resolution = resolve_selector(
        snapshot, "ci", "rosi-short", kind="private", mode="preview"
    )
    assert isinstance(resolution, SelectorResolution)
    assert resolution.selector == "rosi-short"
    assert resolution.physical_target == "rosi"
    assert resolution.preset_alias == "rosi-short"
    assert resolution.fixed_pair is True
    assert resolution.grant is not None and resolution.grant.max_jobs == 1
    assert resolution.binding is not None
    assert resolution.resolved_preset is not None
    direct = resolve_selector(
        snapshot, "ci", "rosi", kind="private", mode="preview"
    )
    assert direct.preset_alias is None and direct.binding is None
    assert direct.physical_target == "rosi"

    plan = resolve_effective_plan(
        snapshot,
        PlanInput(principal="ci", target="rosi-short"),
        mode="preview",
    )
    # Physical meanings preserved; selector/alias additive.
    assert plan.target == "rosi"
    assert plan.selector == "rosi-short"
    assert plan.preset_alias == "rosi-short"
    assert plan.queue == "q-v100"
    assert plan.environment == "development"
    assert plan.resources == ResourceVector(
        nodes=1, gpus=1, cpus=12, memory_mib=75000
    )
    assert plan.walltime_minutes == 30
    assert plan.allocation_mode == "gpu-proportional"
    assert dict(plan.preset_locks) == {
        "queue": "q-v100",
        "environment": "development",
        "allocation.nodes": 1,
        "allocation.gpus-per-node": 1,
        "slurm.sbatch.time": 30,
    }
    assert plan.preset_parent_chain == ("rosi-base", "rosi-short")
    assert plan.preset_binding_digest is not None
    assert plan.preset_lock_digest is not None
    argv = plan.rendered.sbatch_argv
    for expected in (
        "--time=00:30:00",
        "--nodes=1",
        "--gres=gpu:1",
        "--cpus-per-task=12",
        "--mem=75000M",
        "--partition=gpu-v100-int",
    ):
        assert expected in argv
    verify_rendered_plan(plan, plan.rendered)
    assert render_plan(plan).sbatch_argv == argv
    # Reconstructing from physical target fields still works for alias plans.
    target_cfg, resolved_plan = _reconstruct_target_and_resolved(plan)
    assert target_cfg.name == "rosi"
    assert resolved_plan.nodes == 1

    summary = dict(plan_summary(plan))
    assert summary["target"] == "rosi"
    assert summary["selector"] == "rosi-short"
    assert summary["physical_target"] == "rosi"
    assert summary["preset"] == "rosi-short"
    assert summary["preset_locks"]["allocation.gpus-per-node"] == 1
    assert summary["preset_locks"]["slurm.sbatch.time"] == 30
    assert summary["preset_binding_digest"] == plan.preset_binding_digest
    assert summary["preset_lock_digest"] == plan.preset_lock_digest
    assert summary["queue"] == "q-v100"
    assert summary["resources"] == {
        "nodes": 1,
        "gpus": 1,
        "cpus": 12,
        "memory_mib": 75000,
    }
    assert "queue_limits" in summary

    # Physical anchor alone stays non-runnable/no default queue; direct try
    # fails and an alias conflict never falls back to direct access.
    summary_ci = dict(effective_access_summary(snapshot, "ci"))
    assert summary_ci["rosi"]["queues"] == {}
    with pytest.raises(PolicyError):
        resolve_effective_plan(
            snapshot,
            PlanInput(
                principal="ci",
                target="rosi",
                queue="q-v100",
                environment="development",
            ),
            mode="preview",
        )
    with pytest.raises(PresetLocked) as excinfo:
        resolve_effective_plan(
            snapshot,
            PlanInput(
                principal="ci", target="rosi-short", walltime="00:10:00"
            ),
            mode="preview",
        )
    assert excinfo.value.code == "preset_locked"
    assert excinfo.value.path == "slurm.sbatch.time"
    assert excinfo.value.reason == "value_conflict"


def test_alias_equal_supplied_values_presence_and_null_rejection():
    _, snapshot = _ci_short_fixture()
    base = resolve_effective_plan(
        snapshot, PlanInput(principal="ci", target="rosi-short"), mode="preview"
    )
    for request in (
        PlanInput(
            principal="ci",
            target="rosi-short",
            overrides={"nodes": 1, "gpus-per-node": 1},
        ),
        PlanInput(
            principal="ci",
            target="rosi-short",
            overrides={"nodes": 1, "gpus-per-node": 1},
            walltime="00:30:00",
            supplied=frozenset({"overrides.nodes", "overrides.gpus-per-node", "walltime"}),
        ),
        PlanInput(
            principal="ci",
            target="rosi-short",
            overrides={"nodes": 1, "gpus-per-node": 1},
            walltime="30",
        ),
    ):
        plan = resolve_effective_plan(snapshot, request, mode="preview")
        assert plan.intent_digest == base.intent_digest
        assert plan.plan_digest == base.plan_digest
        assert plan.rendered == base.rendered

    # Explicit nulls/booleans/unsupported precision on locked paths fail with
    # PresetLocked naming only the path (never treated as omitted).
    null_cases = [
        (
            PlanInput(
                principal="ci",
                target="rosi-short",
                walltime="00:30:15",
            ),
            "slurm.sbatch.time",
            "unsupported_precision",
        ),
        (
            PlanInput(
                principal="ci",
                target="rosi-short",
                walltime=None,
                supplied=frozenset({"walltime"}),
                raw_supplied={"walltime": None},
            ),
            "slurm.sbatch.time",
            "invalid_value",
        ),
        (
            PlanInput(
                principal="ci",
                target="rosi-short",
                queue=None,
                supplied=frozenset({"queue"}),
                raw_supplied={"queue": None},
            ),
            "queue",
            "invalid_value",
        ),
        (
            PlanInput(
                principal="ci",
                target="rosi-short",
                overrides={"nodes": None},
                supplied=frozenset({"overrides.nodes"}),
            ),
            "allocation.nodes",
            "invalid_value",
        ),
        (
            PlanInput(
                principal="ci",
                target="rosi-short",
                overrides={"gpus-per-node": False},
            ),
            "allocation.gpus-per-node",
            "unsupported_precision",
        ),
        (
            PlanInput(
                principal="ci",
                target="rosi-short",
                queue="q-h100",
            ),
            "queue",
            "value_conflict",
        ),
        (
            PlanInput(
                principal="ci",
                target="rosi-short",
                environment="benchmark",
            ),
            "environment",
            "value_conflict",
        ),
    ]
    for request, path, reason in null_cases:
        with pytest.raises(PresetLocked) as excinfo:
            resolve_effective_plan(snapshot, request, mode="preview")
        assert excinfo.value.code == "preset_locked"
        assert excinfo.value.path == path
        assert excinfo.value.reason == reason
        payload = excinfo.value.to_dict()
        assert payload["code"] == "preset_locked"
        assert payload["path"] == path
        assert payload["reason"] == reason
        assert "00:30:15" not in payload["message"]

    # Explicit null on an unlocked field/selector is rejected, not omitted.
    _, quick_snapshot = _build(
        grants={"alpaka": (("rosi.quick", 1),)}
    )
    with pytest.raises(PolicyError) as excinfo:
        resolve_effective_plan(
            quick_snapshot,
            PlanInput(
                principal="alpaka",
                target="rosi.quick",
                queue=None,
                supplied=frozenset({"queue"}),
                raw_supplied={"queue": None},
            ),
            mode="preview",
        )
    assert excinfo.value.code == "invalid_request"
    with pytest.raises(PolicyError) as excinfo:
        resolve_effective_plan(
            quick_snapshot,
            PlanInput(
                principal="alpaka",
                target="rosi.quick",
                overrides={},
                supplied=frozenset({"overrides.nodes"}),
            ),
            mode="preview",
        )
    assert excinfo.value.code == "invalid_request"
    # Legacy programmatic omission still works.
    plan = resolve_effective_plan(
        quick_snapshot,
        PlanInput(principal="alpaka", target="rosi.quick"),
        mode="preview",
    )
    assert plan.queue == "q-v100" and plan.environment == "development"


def test_alias_conflict_paths_memory_lock_and_planner_cap_is_plan_invalid():
    _, snapshot = _build(
        grants={
            "ci": (
                ("rosi-short", 1),
                ("rosi-mem", 1),
            )
        }
    )
    conflict_cases = [
        ({"nodes": 2}, "allocation.nodes", "value_conflict"),
        ({"nodes": 0}, "allocation.nodes", "value_conflict"),
        ({"gpus-per-node": 2}, "allocation.gpus-per-node", "value_conflict"),
        ({"gpus-per-node": 0}, "allocation.gpus-per-node", "value_conflict"),
        ({"mem-per-node": "512M"}, "allocation.mem-per-node", "value_conflict"),
        (
            {"mem-per-node": "512K"},
            "allocation.mem-per-node",
            "unsupported_precision",
        ),
    ]
    for overrides, path, reason in conflict_cases:
        target = "rosi-mem" if "mem-per-node" in overrides else "rosi-short"
        with pytest.raises(PresetLocked) as excinfo:
            resolve_effective_plan(
                snapshot,
                PlanInput(
                    principal="ci",
                    target=target,
                    overrides=overrides,
                ),
                mode="preview",
            )
        assert excinfo.value.code == "preset_locked"
        assert excinfo.value.path == path
        assert excinfo.value.reason == reason

    # Equal memory spelling (native normalization) is accepted once.
    plan = resolve_effective_plan(
        snapshot,
        PlanInput(
            principal="ci",
            target="rosi-mem",
            overrides={"mem-per-node": "75000M"},
        ),
        mode="preview",
    )
    assert plan.resources.memory_mib == 75000
    assert plan.preset_locks["allocation.mem-per-node"] == 75000

    # Valid alias plan whose lock is newly above a tightened queue cap fails
    # as plan_invalid, never preset_locked, and never bypasses caps.
    target_policy = snapshot.targets["rosi"]
    q_v100 = target_policy.queues["q-v100"]
    tightened_profile = dataclasses.replace(
        q_v100, max_time_minutes=20, default_time_minutes=20
    )
    tightened_target = dataclasses.replace(
        target_policy,
        queues=MappingProxyType(
            {
                **dict(target_policy.queues),
                "q-v100": tightened_profile,
            }
        ),
    )
    tightened_snapshot = dataclasses.replace(
        snapshot,
        targets=MappingProxyType(
            {"rosi": tightened_target}
        ),
    )
    with pytest.raises(PlanInvalid) as excinfo:
        resolve_effective_plan(
            tightened_snapshot,
            PlanInput(principal="ci", target="rosi-short"),
            mode="preview",
        )
    assert excinfo.value.code == "plan_invalid"


def test_planner_unlocked_nodes_scaling_and_locked_partial_gpu_failure():
    _, snapshot = _build(
        grants={
            "ci": (
                ("rosi-scaling", 1),
                ("rosi-short", 1),
                ("one-gpu", 1),
            )
        }
    )
    # rosi-scaling locks time only/fixed pair; 2 nodes full shape is allowed.
    plan = resolve_effective_plan(
        snapshot,
        PlanInput(
            principal="ci",
            target="rosi-scaling",
            overrides={"nodes": 2},
        ),
        mode="preview",
    )
    assert plan.resources.nodes == 2
    assert plan.resources.gpus == 8
    assert plan.resources.cpus == 96
    assert plan.resources.memory_mib == 600000
    assert plan.allocation_mode == "full"
    assert plan.walltime_minutes == 60

    # A locked gpus-per-node=1 must not be silently expanded/cleared when the
    # caller asks for two full nodes; the planner rejects it.
    with pytest.raises(PlanInvalid) as excinfo:
        resolve_effective_plan(
            snapshot,
            PlanInput(
                principal="ci",
                target="one-gpu",
                overrides={"nodes": 2},
            ),
            mode="preview",
        )
    assert excinfo.value.code == "plan_invalid"

    # Locked nodes=1 rejects a 2-node request as preset_locked (not plan error).
    with pytest.raises(PresetLocked) as excinfo:
        resolve_effective_plan(
            snapshot,
            PlanInput(
                principal="ci",
                target="rosi-short",
                overrides={"nodes": 2},
            ),
            mode="preview",
        )
    assert excinfo.value.path == "allocation.nodes"


# ---------------------------------------------------------------------------
# Open pair intersection, queue-only lock, fixed direct constraint
# ---------------------------------------------------------------------------


def test_open_alias_intersects_direct_authorization_and_queue_lock():
    _, snapshot = _build(
        grants={
            "alpaka": (
                ("rosi.quick", 1),
                ("queue-only", 1),
            ),
            "restricted": (
                ("rosi.quick", 1),
                ("queue-only", 1),
            ),
        }
    )
    # Both-open alias: any direct-authorized pair is permitted.
    plan_v100 = resolve_effective_plan(
        snapshot,
        PlanInput(
            principal="alpaka",
            target="rosi.quick",
            queue="q-v100",
            environment="development",
        ),
        mode="preview",
    )
    assert plan_v100.queue == "q-v100"
    assert plan_v100.environment == "development"
    assert plan_v100.walltime_minutes == 15
    plan_h100 = resolve_effective_plan(
        snapshot,
        PlanInput(
            principal="alpaka",
            target="rosi.quick",
            queue="q-h100",
            environment="development",
        ),
        mode="preview",
    )
    assert plan_h100.queue == "q-h100"
    assert plan_h100.environment == "development"
    assert plan_h100.walltime_minutes == 15
    # Default selection still uses direct defaults.
    plan_default = resolve_effective_plan(
        snapshot,
        PlanInput(principal="alpaka", target="rosi.quick"),
        mode="preview",
    )
    assert plan_default.queue == "q-v100"
    assert plan_default.environment == "development"

    # Ungranted direct pair is denied; no fallback to another pair.
    with pytest.raises(PolicyError) as excinfo:
        resolve_effective_plan(
            snapshot,
            PlanInput(
                principal="alpaka",
                target="rosi.quick",
                queue="q-h100",
                environment="benchmark",
            ),
            mode="preview",
        )
    assert excinfo.value.code == "not_found"

    # Restricted has only q-v100/development directly.
    with pytest.raises(PolicyError) as excinfo:
        resolve_effective_plan(
            snapshot,
            PlanInput(
                principal="restricted",
                target="rosi.quick",
                queue="q-h100",
                environment="development",
            ),
            mode="preview",
        )
    assert excinfo.value.code == "not_found"
    restricted_default = resolve_effective_plan(
        snapshot,
        PlanInput(principal="restricted", target="rosi.quick"),
        mode="preview",
    )
    assert restricted_default.queue == "q-v100"
    assert restricted_default.environment == "development"

    # Queue-fixed/open-environment alias: direct queue entry is required and
    # environment is selected from direct grants intersected with locks.
    qonly_alpaka = resolve_effective_plan(
        snapshot,
        PlanInput(
            principal="alpaka",
            target="queue-only",
            environment="benchmark",
        ),
        mode="preview",
    )
    assert qonly_alpaka.queue == "q-v100"
    assert qonly_alpaka.environment == "benchmark"
    assert qonly_alpaka.walltime_minutes == 15
    qonly_restricted = resolve_effective_plan(
        snapshot,
        PlanInput(principal="restricted", target="queue-only"),
        mode="preview",
    )
    assert qonly_restricted.queue == "q-v100"
    assert qonly_restricted.environment == "development"
    with pytest.raises(PolicyError) as excinfo:
        resolve_effective_plan(
            snapshot,
            PlanInput(
                principal="restricted",
                target="queue-only",
                environment="benchmark",
            ),
            mode="preview",
        )
    assert excinfo.value.code == "not_found"

    # Open alias grant for an anchor without direct queue entries has zero
    # authorized candidates and is rejected at load.
    raw = _base_raw()
    cfg = parse_config(raw)
    with pytest.raises(ConfigError):
        _attach_and_build(
            cfg, grants={"ci": (("rosi.quick", 1),)}
        )
    # Queue-fixed alias with anchor-only client also has no direct queue entry.
    cfg = parse_config(_base_raw())
    with pytest.raises(ConfigError):
        _attach_and_build(
            cfg, grants={"ci": (("queue-only", 1),)}
        )


def test_open_and_fixed_candidates_match_discovery_capabilities_and_preview():
    raw = _base_raw()
    h100 = raw["targets"]["rosi"]["queues"]["q-h100"]
    h100["limits"]["nodes"] = 2
    h100_env = h100["environments"]["development"]
    for partial_key in ("gpus-per-node", "cpus-per-node", "mem-per-node"):
        h100_env.pop(partial_key, None)
    h100_env["nodes"] = 2
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"] = {
        "q-v100": {
            "environments": ["development"],
            "max-jobs": 2,
        },
        "q-h100": {
            "environments": ["development"],
            "max-jobs": 1,
        },
    }
    raw["clients"]["restricted"]["access"]["rosi"]["queues"] = {
        "q-v100": {
            "environments": ["development"],
            "max-jobs": 1,
        },
    }
    definitions_toml = """
    [presets.mode-open]
    target = "rosi"
    allocation.mode = "gpu-proportional"

    [presets.mode-fixed]
    target = "rosi"
    queue = "q-v100"
    environment = "development"
    allocation.mode = "gpu-proportional"

    [presets.mode-ungranted]
    target = "rosi"
    allocation.mode = "gpu-proportional"
    """
    _, snapshot = _build(
        raw=raw,
        definitions_toml=definitions_toml,
        grants={
            "alpaka": (
                ("mode-open", 1),
                ("mode-fixed", 1),
            )
        },
    )
    summary = effective_access_summary(snapshot, "alpaka")["rosi"]
    presets = summary["presets"]
    assert set(presets) == {"mode-open", "mode-fixed"}
    expected_choice = [{"queue": "q-v100", "environment": "development"}]
    open_entry = presets["mode-open"]
    assert open_entry["fixed_pair"] is False
    assert open_entry["permitted_choices"] == expected_choice
    assert open_entry["runnable"] is True
    assert open_entry["can_submit"] is True
    fixed_entry = presets["mode-fixed"]
    assert fixed_entry["fixed_pair"] is True
    assert fixed_entry["queue"] == "q-v100"
    assert fixed_entry["environment"] == "development"
    assert fixed_entry["permitted_choices"] == expected_choice
    assert fixed_entry["runnable"] is True
    assert fixed_entry["can_submit"] is True

    caps = snapshot.capabilities("alpaka", "rosi")
    assert set(caps.presets) == {"mode-open", "mode-fixed"}
    for alias in ("mode-open", "mode-fixed"):
        entry = caps.presets[alias]
        assert entry["permitted_choices"] == expected_choice
        assert entry["can_submit"] is True
    assert "preview" in caps.operations and "submit" in caps.operations
    dumped = json.dumps(
        {"summary": summary, "caps": caps.to_dict()}, sort_keys=True
    )
    assert "mode-ungranted" not in dumped
    assert "q-h100" not in json.dumps(presets, sort_keys=True)

    # Valid candidates preview identically for open and fixed aliases.
    open_plan = resolve_effective_plan(
        snapshot,
        PlanInput(
            principal="alpaka",
            target="mode-open",
            queue="q-v100",
            environment="development",
        ),
        mode="preview",
    )
    fixed_plan = resolve_effective_plan(
        snapshot,
        PlanInput(principal="alpaka", target="mode-fixed"),
        mode="preview",
    )
    assert open_plan.queue == fixed_plan.queue == "q-v100"
    assert open_plan.environment == fixed_plan.environment == "development"
    assert open_plan.allocation_mode == "gpu-proportional"
    assert fixed_plan.allocation_mode == "gpu-proportional"

    # The incompatible 2-node candidate is excluded from discovery,
    # capabilities and authorization: preview reports not_found, not a mode
    # change error.
    with pytest.raises(PolicyError) as excinfo:
        resolve_effective_plan(
            snapshot,
            PlanInput(
                principal="alpaka",
                target="mode-open",
                queue="q-h100",
                environment="development",
            ),
            mode="preview",
        )
    assert excinfo.value.code == "not_found"

    # A fixed alias selecting the incompatible candidate is rejected at load.
    bad_definitions = """
    [presets.mode-fixed-bad]
    target = "rosi"
    queue = "q-h100"
    environment = "development"
    allocation.mode = "gpu-proportional"
    """
    cfg = parse_config(copy.deepcopy(raw))
    with pytest.raises(ConfigError):
        _attach_and_build(
            cfg,
            definitions_toml=bad_definitions,
            grants={"alpaka": (("mode-fixed-bad", 1),)},
        )


def test_capabilities_gate_inspection_on_visible_queues():
    # Normal direct queue access advertises inspection and discovery fields.
    _, normal_snapshot = _build()
    normal = normal_snapshot.capabilities("alpaka", "rosi")
    assert normal.queue_profiles
    assert "inspect" in normal.operations
    assert normal.inspect_operations == frozenset(
        {"partitions", "jobs", "accounting", "diagnose"}
    )
    assert normal.drafts is True
    assert "discover_partitions" in normal.operations
    assert "own_associations" in normal.operations

    # Anchor-only (no queue entry, no alias grant) exposes no inspection.
    anchor = normal_snapshot.capabilities("ci", "rosi")
    assert dict(anchor.queue_profiles) == {}
    assert "inspect" not in anchor.operations
    assert anchor.inspect_operations == frozenset()
    assert anchor.drafts is False
    assert "discover_partitions" not in anchor.operations
    assert "own_associations" not in anchor.operations

    # Alias-only client (granted fixed alias, no direct queue entry) may
    # preview/submit the alias but still gets no inspection or discovery.
    _, alias_snapshot = _build(
        grants={"ci": (("rosi-short", 1),)}
    )
    alias_caps = alias_snapshot.capabilities("ci", "rosi")
    assert dict(alias_caps.queue_profiles) == {}
    assert set(alias_caps.presets) == {"rosi-short"}
    assert alias_caps.presets["rosi-short"]["can_submit"] is True
    assert "preview" in alias_caps.operations
    assert "submit" in alias_caps.operations
    assert "inspect" not in alias_caps.operations
    assert alias_caps.inspect_operations == frozenset()
    assert alias_caps.drafts is False
    assert "discover_partitions" not in alias_caps.operations
    assert "own_associations" not in alias_caps.operations
    alias_dumped = json.dumps(alias_caps.to_dict(), sort_keys=True)
    assert "q-h100" not in alias_dumped
    assert "benchmark" not in alias_dumped


def test_fixed_alias_direct_entry_constraint_and_config_contradiction():
    # Compatible explicit direct entry does not veto the fixed pair.
    _, snapshot = _build(
        grants={"alpaka": (("rosi-short", 1),)}
    )
    plan = resolve_effective_plan(
        snapshot,
        PlanInput(principal="alpaka", target="rosi-short"),
        mode="preview",
    )
    assert plan.queue == "q-v100"
    assert plan.environment == "development"

    # Contradictory direct queue entry (environment not granted there) is
    # rejected at snapshot build.
    raw = _base_raw()
    cfg = parse_config(raw)
    with pytest.raises(ConfigError) as excinfo:
        _attach_and_build(
            cfg,
            grants={"restricted": (("rosi-benchmark", 1),)},
        )
    assert "contradicts" in str(excinfo.value)

    # preset_pair_authorized separates fixed pair grants from budgets.
    scope = resolve_selector(
        snapshot, "alpaka", "rosi-short", kind="private", mode="preview"
    )
    scope_obj = PlanScope(
        principal="alpaka",
        requested_selector=scope.selector,
        physical_target=scope.physical_target,
        preset_alias=scope.preset_alias,
        preset_binding=scope.binding,
        authorized_pair=("q-v100", "development"),
        fixed_pair=True,
    )
    client_policy = snapshot.clients["alpaka"]
    target_policy = snapshot.targets["rosi"]
    assert preset_pair_authorized(
        scope_obj,
        client_policy,
        target_policy,
        "q-v100",
        "development",
    )
    assert not preset_pair_authorized(
        scope_obj,
        client_policy,
        target_policy,
        "q-v100",
        "benchmark",
    )
    assert not preset_pair_authorized(
        scope_obj,
        client_policy,
        target_policy,
        "q-h100",
        "development",
    )
    # A fabricated direct entry for the same queue with max-jobs=0 or a
    # different environment contradicts the fixed pair.
    bad_policy = dataclasses.replace(
        client_policy,
        access=MappingProxyType(
            {
                "rosi": dataclasses.replace(
                    client_policy.access["rosi"],
                    queues=MappingProxyType(
                        {
                            "q-v100": dataclasses.replace(
                                client_policy.access["rosi"].queues["q-v100"],
                                environments=frozenset({"benchmark"}),
                            )
                        }
                    ),
                )
            }
        ),
    )
    assert not preset_pair_authorized(
        scope_obj, bad_policy, target_policy, "q-v100", "development"
    )
    zero_policy = dataclasses.replace(
        client_policy,
        access=MappingProxyType(
            {
                "rosi": dataclasses.replace(
                    client_policy.access["rosi"],
                    queues=MappingProxyType(
                        {
                            "q-v100": dataclasses.replace(
                                client_policy.access["rosi"].queues["q-v100"],
                                max_jobs=0,
                            )
                        }
                    ),
                )
            }
        ),
    )
    assert not preset_pair_authorized(
        scope_obj, zero_policy, target_policy, "q-v100", "development"
    )
    # Open alias helper checks direct pair + locks intersection.
    open_snapshot = _build(
        grants={"alpaka": (("rosi.quick", 1),)}
    )[1]
    open_scope = resolve_selector(
        open_snapshot, "alpaka", "rosi.quick", kind="private", mode="preview"
    )
    open_scope_obj = PlanScope(
        principal="alpaka",
        requested_selector=open_scope.selector,
        physical_target=open_scope.physical_target,
        preset_alias=open_scope.preset_alias,
        preset_binding=open_scope.binding,
        authorized_pair=(None, None),
        fixed_pair=False,
    )
    open_policy = open_snapshot.clients["alpaka"]
    open_target = open_snapshot.targets["rosi"]
    assert preset_pair_authorized(
        open_scope_obj, open_policy, open_target, "q-v100", "development"
    )
    assert preset_pair_authorized(
        open_scope_obj, open_policy, open_target, "q-h100", "development"
    )
    assert not preset_pair_authorized(
        open_scope_obj, open_policy, open_target, "q-h100", "benchmark"
    )


# ---------------------------------------------------------------------------
# Alias grant rejection / out-of-policy definitions and zero-lock / mode lock
# ---------------------------------------------------------------------------


def test_alias_grants_without_anchor_or_candidates_and_load_rejections():
    # Missing physical anchor.
    cfg = parse_config(_base_raw())
    with pytest.raises(ConfigError) as excinfo:
        _attach_and_build(
            cfg, grants={"outsider": (("rosi-short", 1),)}
        )
    assert "anchor" in str(excinfo.value)

    # Grant max-jobs above anchor ceiling or zero.
    for max_jobs in (0, 3):
        cfg = parse_config(_base_raw())
        with pytest.raises(ConfigError):
            _attach_and_build(
                cfg, grants={"ci": (("rosi-short", max_jobs),)}
            )

    # Fixed queue that is a discovery-only stub.
    bad_defs = """
[presets.stub-fixed]
target = "rosi"
queue = "cpu-new"
environment = "development"
"""
    cfg = parse_config(_base_raw())
    with pytest.raises(ConfigError):
        _attach_and_build(
            cfg,
            definitions_toml=bad_defs,
            grants={"alpaka": (("stub-fixed", 1),)},
        )

    # Foreign environment.
    bad_env = """
[presets.foreign-env]
target = "rosi"
queue = "q-h100"
environment = "benchmark"
"""
    cfg = parse_config(_base_raw())
    with pytest.raises(ConfigError):
        _attach_and_build(
            cfg,
            definitions_toml=bad_env,
            grants={"alpaka": (("foreign-env", 1),)},
        )

    # Lock above queue time cap.
    over_time = """
[presets.too-long]
target = "rosi"
queue = "q-v100"
environment = "development"
slurm.sbatch.time = "13:00:00"
"""
    cfg = parse_config(_base_raw())
    with pytest.raises(ConfigError):
        _attach_and_build(
            cfg,
            definitions_toml=over_time,
            grants={"ci": (("too-long", 1),)},
        )

    # Impossible fixed shape (5 GPUs > node 4).
    over_shape = """
[presets.too-many-gpus]
target = "rosi"
queue = "q-v100"
environment = "development"
allocation.gpus-per-node = 5
"""
    cfg = parse_config(_base_raw())
    with pytest.raises(ConfigError):
        _attach_and_build(
            cfg,
            definitions_toml=over_shape,
            grants={"ci": (("too-many-gpus", 1),)},
        )

    # Locked per-node value incompatible with multi-node full shape.
    impossible_pair = """
[presets.bad-shape]
target = "rosi"
queue = "q-v100"
environment = "development"
allocation.nodes = 2
allocation.gpus-per-node = 1
"""
    cfg = parse_config(_base_raw())
    with pytest.raises(ConfigError):
        _attach_and_build(
            cfg,
            definitions_toml=impossible_pair,
            grants={"ci": (("bad-shape", 1),)},
        )

    # Grant referencing an undefined alias.
    cfg = parse_config(_base_raw())
    with pytest.raises(ConfigError):
        _attach_and_build(
            cfg, grants={"ci": (("missing-alias", 1),)}
        )


def test_zero_gpu_lock_cpu_only_plan_and_verification():
    defs = """
[presets.cpu-only]
target = "rosi"
queue = "q-v100"
environment = "development"
allocation.mode = "cpu-proportional"
allocation.gpus-per-node = 0
slurm.sbatch.time = "00:30:00"
"""
    cfg, snapshot = _build(
        raw=_cpu_only_raw(),
        definitions_toml=defs,
        grants={"ci": (("cpu-only", 1),)},
    )
    plan = resolve_effective_plan(
        snapshot, PlanInput(principal="ci", target="cpu-only"), mode="preview"
    )
    assert plan.target == "rosi"
    assert plan.selector == "cpu-only"
    assert plan.allocation_mode == "cpu-proportional"
    assert plan.resources.nodes == 1
    assert plan.resources.gpus == 0
    assert plan.resources.cpus == 16
    assert plan.resources.memory_mib == 64000
    assert plan.walltime_minutes == 30
    assert plan.preset_locks["allocation.gpus-per-node"] == 0
    assert plan_summary(plan)["preset_locks"]["allocation.gpus-per-node"] == 0
    for arg in plan.rendered.sbatch_argv + plan.rendered.srun_argv:
        assert not arg.startswith(("--gres", "--gpus", "-G"))
    verify_rendered_plan(plan, plan.rendered)
    verify_preset_locks(plan, plan.rendered, plan)

    # Explicit equal zero accepted and identical; nonzero conflicts.
    equal = resolve_effective_plan(
        snapshot,
        PlanInput(
            principal="ci",
            target="cpu-only",
            overrides={"gpus-per-node": 0},
        ),
        mode="preview",
    )
    assert equal.plan_digest == plan.plan_digest
    with pytest.raises(PresetLocked) as excinfo:
        resolve_effective_plan(
            snapshot,
            PlanInput(
                principal="ci",
                target="cpu-only",
                overrides={"gpus-per-node": 1},
            ),
            mode="preview",
        )
    assert excinfo.value.path == "allocation.gpus-per-node"

    # Tampered rendering with any GPU flag fails final verification.
    tampered_argv = plan.rendered.sbatch_argv + ("--gres=gpu:1",)
    tampered = dataclasses.replace(
        plan.rendered, sbatch_argv=tampered_argv
    )
    with pytest.raises(PresetLocked) as excinfo:
        verify_preset_locks(plan, tampered, plan)
    assert excinfo.value.path == "allocation.gpus-per-node"
    assert excinfo.value.reason == "planner_mismatch"


def test_mode_exclusive_lock_and_tamper():
    defs = """
[presets.rosi-excl]
target = "rosi"
queue = "q-v100"
environment = "development"
allocation.mode = "exclusive"
slurm.sbatch.time = "00:30:00"
"""
    _, snapshot = _build(
        raw=_exclusive_raw(),
        definitions_toml=defs,
        grants={"ci": (("rosi-excl", 1),)},
    )
    plan = resolve_effective_plan(
        snapshot, PlanInput(principal="ci", target="rosi-excl"), mode="preview"
    )
    assert plan.allocation_mode == "exclusive"
    assert plan.resources == ResourceVector(
        nodes=1, gpus=4, cpus=48, memory_mib=300000
    )
    assert "--exclusive" in plan.rendered.sbatch_argv
    verify_rendered_plan(plan, plan.rendered)
    verify_preset_locks(plan, plan.rendered, plan)

    with pytest.raises(PresetLocked) as excinfo:
        resolve_effective_plan(
            snapshot,
            PlanInput(
                principal="ci",
                target="rosi-excl",
                overrides={"mode": "full"},
            ),
            mode="preview",
        )
    assert excinfo.value.path == "allocation.mode"

    stripped = dataclasses.replace(
        plan.rendered,
        sbatch_argv=tuple(
            arg for arg in plan.rendered.sbatch_argv if arg != "--exclusive"
        ),
    )
    with pytest.raises(PresetLocked) as excinfo:
        verify_preset_locks(plan, stripped, plan)
    assert excinfo.value.path == "allocation.mode"
    assert excinfo.value.reason == "planner_mismatch"

    # Extra --exclusive on a non-exclusive alias plan is rejected.
    _, short_snapshot = _ci_short_fixture()
    short_plan = resolve_effective_plan(
        short_snapshot,
        PlanInput(principal="ci", target="rosi-short"),
        mode="preview",
    )
    extra = dataclasses.replace(
        short_plan.rendered,
        sbatch_argv=short_plan.rendered.sbatch_argv + ("--exclusive",),
    )
    with pytest.raises(PresetLocked) as excinfo:
        verify_preset_locks(short_plan, extra, short_plan)
    assert excinfo.value.path == "allocation.mode"


# ---------------------------------------------------------------------------
# Structured argv / script / digest tamper verification
# ---------------------------------------------------------------------------


def test_verify_preset_locks_structured_argv_and_script_tampering():
    _, snapshot = _ci_short_fixture()
    resolution = resolve_selector(
        snapshot, "ci", "rosi-short", kind="private", mode="preview"
    )
    plan = resolve_effective_plan(
        snapshot, PlanInput(principal="ci", target="rosi-short"), mode="preview"
    )
    rendered = plan.rendered

    def replace_arg(old: str, new: str | None) -> tuple[str, ...]:
        out: list[str] = []
        for arg in rendered.sbatch_argv:
            if arg == old:
                if new is not None:
                    out.append(new)
            else:
                out.append(arg)
        return tuple(out)

    cases = [
        (
            dataclasses.replace(
                rendered, sbatch_argv=replace_arg("--nodes=1", "--nodes=2")
            ),
            "allocation.nodes",
        ),
        (
            dataclasses.replace(
                rendered,
                sbatch_argv=replace_arg("--time=00:30:00", "--time=00:10:00"),
            ),
            "slurm.sbatch.time",
        ),
        (
            dataclasses.replace(
                rendered,
                sbatch_argv=replace_arg("--gres=gpu:1", "--gres=gpu:2"),
            ),
            "allocation.gpus-per-node",
        ),
        (
            dataclasses.replace(
                rendered,
                sbatch_argv=replace_arg(
                    "--gres=gpu:1", "--gres=gpu:nvidia:1"
                ),
            ),
            "allocation.gpus-per-node",
        ),
        (
            dataclasses.replace(
                rendered,
                sbatch_argv=replace_arg(
                    "--cpus-per-task=12", "--cpus-per-node=12"
                ),
            ),
            "allocation.cpus-per-node",
        ),
        (
            dataclasses.replace(
                rendered, sbatch_argv=replace_arg("--mem=75000M", "--mem-per-cpu=75000M")
            ),
            "allocation.mem-per-node",
        ),
        (
            dataclasses.replace(
                rendered,
                sbatch_argv=replace_arg(
                    "--partition=gpu-v100-int", "--partition=other"
                ),
            ),
            "queue",
        ),
        (
            dataclasses.replace(
                rendered,
                sbatch_argv=rendered.sbatch_argv + ("--exclusive",),
            ),
            "allocation.mode",
        ),
        (
            dataclasses.replace(
                rendered,
                sbatch_argv=rendered.sbatch_argv + ("--test-only",),
            ),
            "target",
        ),
        (
            dataclasses.replace(
                rendered,
                sbatch_script=b"#!/bin/sh\n#SBATCH --time=00:10:00\n",
            ),
            "slurm.sbatch.time",
        ),
        (
            dataclasses.replace(
                rendered,
                sbatch_script=b"#!/bin/sh\n#sbatch --time=00:10:00\n",
            ),
            "slurm.sbatch.time",
        ),
        (
            dataclasses.replace(
                rendered,
                sbatch_script=b"#!/bin/sh\n#PBS -l nodes=1\n",
            ),
            "target",
        ),
        (
            dataclasses.replace(
                rendered,
                sbatch_script=b"#!/bin/sh\n#bsub -n 2\n",
            ),
            "target",
        ),
        (
            dataclasses.replace(
                rendered,
                sbatch_script=b"#!/bin/sh\n#SBATCH --gres=gpu:2\n",
            ),
            "allocation.gpus-per-node",
        ),
        (
            dataclasses.replace(
                rendered,
                srun_argv=rendered.srun_argv + ("--qos=normal",),
            ),
            "queue",
        ),
        (
            dataclasses.replace(
                rendered,
                sbatch_argv=rendered.sbatch_argv
                + ("--gpus-per-node=1",),
            ),
            "allocation.gpus-per-node",
        ),
    ]
    for tampered, path in cases:
        with pytest.raises(PresetLocked) as excinfo:
            verify_preset_locks(plan, tampered, resolution)
        assert excinfo.value.code == "preset_locked"
        assert excinfo.value.path == path
        assert excinfo.value.reason == "planner_mismatch"

    # Non-uniform aggregate totals are rejected even when only totals exist.
    _, scaling_snapshot = _build(
        grants={"ci": (("rosi-scaling", 1),)}
    )
    scaling = resolve_effective_plan(
        scaling_snapshot,
        PlanInput(
            principal="ci",
            target="rosi-scaling",
            overrides={"nodes": 2},
        ),
        mode="preview",
    )
    non_uniform = dataclasses.replace(
        scaling,
        resources=ResourceVector(
            nodes=2,
            gpus=7,
            cpus=scaling.resources.cpus,
            memory_mib=scaling.resources.memory_mib,
        ),
    )
    scaling_resolution = resolve_selector(
        scaling_snapshot, "ci", "rosi-scaling", kind="private", mode="preview"
    )
    with pytest.raises(PresetLocked) as excinfo:
        verify_preset_locks(non_uniform, scaling.rendered, scaling_resolution)
    assert excinfo.value.path == "allocation.gpus-per-node"
    assert excinfo.value.reason == "planner_mismatch"

    # Lock digest and preset identity tampering fail closed.
    tampered_plan = dataclasses.replace(
        plan, preset_lock_digest="sha256:" + "0" * 64
    )
    with pytest.raises(PlanInvalid):
        plan_summary(tampered_plan)
    with pytest.raises(PresetLocked):
        verify_preset_locks(tampered_plan, rendered, resolution)
    tampered_locks = dataclasses.replace(
        plan, preset_locks=MappingProxyType({"allocation.nodes": 2})
    )
    with pytest.raises(PlanInvalid):
        plan_summary(tampered_locks)


# ---------------------------------------------------------------------------
# Digests, discovery/capabilities and surface denials
# ---------------------------------------------------------------------------


def test_direct_vs_alias_and_two_alias_digests_differ():
    _, snapshot = _build(
        grants={
            "alpaka": (
                ("rosi-short", 1),
                ("short-two", 1),
            )
        }
    )
    direct = resolve_effective_plan(
        snapshot,
        PlanInput(
            principal="alpaka",
            target="rosi",
            queue="q-v100",
            environment="development",
            overrides={"nodes": 1, "gpus-per-node": 1},
            walltime="00:30:00",
        ),
        mode="preview",
    )
    alias_a = resolve_effective_plan(
        snapshot,
        PlanInput(principal="alpaka", target="rosi-short"),
        mode="preview",
    )
    alias_b = resolve_effective_plan(
        snapshot,
        PlanInput(principal="alpaka", target="short-two"),
        mode="preview",
    )
    assert direct.selector is None and direct.preset_alias is None
    assert dict(direct.preset_locks) == {}
    assert alias_a.selector == "rosi-short"
    assert alias_b.selector == "short-two"
    assert alias_a.intent_digest != direct.intent_digest
    assert alias_a.plan_digest != direct.plan_digest
    assert alias_a.intent_digest != alias_b.intent_digest
    assert alias_a.plan_digest != alias_b.plan_digest
    assert alias_a.resources == direct.resources  # same physical meaning
    assert "selector" not in plan_summary(direct)
    assert plan_summary(alias_a)["selector"] == "rosi-short"


def test_discovery_and_capabilities_only_granted_aliases_no_hidden_inventory():
    _, snapshot = _build(
        grants={"ci": (("rosi-short", 1),)}
    )
    summary = effective_access_summary(snapshot, "ci")
    assert set(summary) == {"rosi"}
    rosi = summary["rosi"]
    assert rosi["queues"] == {}  # anchor grants no direct runnable queue
    assert set(rosi["presets"]) == {"rosi-short"}
    preset_entry = rosi["presets"]["rosi-short"]
    assert preset_entry["alias"] == "rosi-short"
    assert preset_entry["target"] == "rosi"
    assert preset_entry["fixed_pair"] is True
    assert preset_entry["queue"] == "q-v100"
    assert preset_entry["environment"] == "development"
    assert preset_entry["max_jobs"] == 1
    assert preset_entry["runnable"] is True
    assert preset_entry["can_submit"] is True
    assert preset_entry["locks"] == {
        "queue": "q-v100",
        "environment": "development",
        "allocation.nodes": 1,
        "allocation.gpus-per-node": 1,
        "slurm.sbatch.time": 30,
    }
    assert preset_entry["permitted_choices"] == [
        {"queue": "q-v100", "environment": "development"}
    ]
    assert "parent_chain" not in preset_entry

    caps = snapshot.capabilities("ci", "rosi")
    assert dict(caps.queue_profiles) == {}
    assert set(caps.presets) == {"rosi-short"}
    assert "preview" in caps.operations
    assert "submit" in caps.operations
    payload = caps.to_dict()
    assert set(payload["presets"]) == {"rosi-short"}
    dumped = json.dumps(
        {"summary": summary, "caps": payload}, sort_keys=True
    )
    for hidden in (
        "rosi-base",
        "rosi-scaling",
        "rosi.quick",
        "queue-only",
        "q-h100",
        "gpu-h100",
        "benchmark",
        PIN_A,
        PIN_C,
        "tok-ci",
    ):
        assert hidden not in dumped, hidden

    # Parent definition is not exposed through another client's grant either.
    _, snap_parent = _build(
        grants={"alpaka": (("rosi-base", 1),)}
    )
    parent_summary = effective_access_summary(snap_parent, "ci")
    assert parent_summary == {} or "presets" not in parent_summary.get(
        "rosi", {}
    ) or "rosi-base" not in parent_summary.get("rosi", {}).get(
        "presets", {}
    )


def test_resolve_selector_and_plan_denied_surfaces_are_non_enumerating():
    _, snapshot = _build(
        grants={
            "ci": (("rosi-short", 1),),
            "alpaka": (("rosi-short", 1),),
        }
    )
    # Authorized alias on a denied surface -> operation_denied.
    for kwargs in (
        {"kind": "shared", "mode": "preview", "operation": "preview"},
        {"kind": "private", "mode": "test", "operation": "preview"},
        {"kind": "private", "mode": "shared_create", "operation": "preview"},
        {"kind": "private", "mode": "preview", "operation": "test"},
    ):
        with pytest.raises(PolicyDenied) as excinfo:
            resolve_selector(snapshot, "alpaka", "rosi-short", **kwargs)
        assert excinfo.value.code == "operation_denied"

    # Ungranted/unknown alias or non-anchor client -> not_found.
    for principal, selector in (
        ("outsider", "rosi-short"),
        ("ci", "rosi-scaling"),
        ("ci", "does-not-exist"),
    ):
        with pytest.raises(PolicyError) as excinfo:
            resolve_selector(snapshot, principal, selector)
        assert excinfo.value.code == "not_found"

    # Shared/test alias use through the planner is denied without fallback.
    for kind, mode in (
        ("shared", "preview"),
        ("private", "test"),
    ):
        with pytest.raises(PolicyDenied) as excinfo:
            resolve_effective_plan(
                snapshot,
                PlanInput(principal="ci", target="rosi-short", kind=kind),
                mode=mode,
            )
        assert excinfo.value.code == "operation_denied"
    with pytest.raises(PolicyError) as excinfo:
        resolve_effective_plan(
            snapshot,
            PlanInput(principal="outsider", target="rosi-short", kind="shared"),
            mode="preview",
        )
    assert excinfo.value.code == "not_found"


def test_queue_limits_caps_apply_to_alias_locks_and_preview_summary():
    _, snapshot = _build(
        raw=_raw_with_flat_to_nested_limits(
            {"nodes": 1, "time": "06:00:00"},
            {"nodes": 1, "time": "04:00:00"},
        ),
        grants={"ci": (("rosi-short", 1),)},
    )
    plan = resolve_effective_plan(
        snapshot, PlanInput(principal="ci", target="rosi-short"), mode="preview"
    )
    assert plan.resources.nodes == 1
    assert plan.walltime_minutes == 30
    summary = plan_summary(plan)
    assert summary["queue_limits"]["max_nodes"] == 1
    assert summary["queue_limits"]["effective_max_nodes"] == 1
    assert summary["queue_limits"]["max_time_minutes"] == 360
    assert summary["preset_locks"]["slurm.sbatch.time"] == 30

    # An alias lock above the effective queue limits is rejected at load.
    long_defs = """
[presets.too-long-limits]
target = "rosi"
queue = "q-v100"
environment = "development"
slurm.sbatch.time = "07:00:00"
"""
    cfg = parse_config(
        _raw_with_flat_to_nested_limits(
            {"nodes": 1, "time": "06:00:00"},
            {"nodes": 1, "time": "04:00:00"},
        )
    )
    with pytest.raises(ConfigError):
        _attach_and_build(
            cfg,
            definitions_toml=long_defs,
            grants={"ci": (("too-long-limits", 1),)},
        )


def test_presence_helpers_preset_locked_contract_and_verify_source_forms():
    from compute_mcp.slurm_policy import (
        PRESET_LOCKED_CODE,
        PRESET_QUOTA_CODE,
        request_supplied_fields,
        selector_state,
    )

    supplied = request_supplied_fields(
        PlanInput(
            principal="ci",
            target="rosi-short",
            queue="q-v100",
            overrides={"nodes": 1},
        )
    )
    assert supplied == frozenset({"queue", "overrides.nodes"})
    assert request_supplied_fields(
        PlanInput(
            principal="ci",
            target="rosi",
            supplied=frozenset({"walltime"}),
        )
    ) == frozenset({"walltime"})
    assert selector_state(None, False) == {"omitted": True}
    assert selector_state("q-v100", True) == {"named": "q-v100"}
    with pytest.raises(PolicyError) as excinfo:
        selector_state(None, True)
    assert excinfo.value.code == "invalid_request"

    assert PRESET_LOCKED_CODE == "preset_locked"
    assert PRESET_QUOTA_CODE == "preset_quota_exceeded"
    error = PresetLocked("queue", "value_conflict")
    assert error.code == "preset_locked"
    assert error.path == "queue" and error.reason == "value_conflict"
    assert "value" not in error.safe_message.replace(
        "value at queue", ""
    )
    legacy_form = PresetLocked(
        "preset_locked", "slurm.sbatch.time", "unsupported_precision"
    )
    assert legacy_form.path == "slurm.sbatch.time"
    assert legacy_form.reason == "unsupported_precision"
    assert legacy_form.to_dict()["path"] == "slurm.sbatch.time"

    _, snapshot = _ci_short_fixture()
    resolution = resolve_selector(
        snapshot, "ci", "rosi-short", kind="private", mode="preview"
    )
    plan = resolve_effective_plan(
        snapshot, PlanInput(principal="ci", target="rosi-short"), mode="preview"
    )
    # All accepted resolved-source forms prove the same locks.
    verify_preset_locks(plan, plan.rendered, plan)
    verify_preset_locks(plan, plan.rendered, resolution)
    verify_preset_locks(plan, plan.rendered, resolution.binding)
    verify_preset_locks(
        plan, plan.rendered, snapshot.presets.definitions["rosi-short"]
    )
