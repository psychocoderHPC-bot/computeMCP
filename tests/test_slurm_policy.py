# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Base legacy non-policy policy snapshot and unprofiled plan tests.

The v1 policy resolver/rendering suite was removed with the v1 policy schema.
Config v2 queue/environment/access policy coverage lives in
test_slurm_policy_v2.py, test_slurm_plan_v2.py and test_queue_limits_v2.py.
"""

from __future__ import annotations

import dataclasses
import json

import pytest

from compute_mcp.config import parse_config
from compute_mcp.slurm_policy import (
    CAPABILITY_VERSION,
    PlanInput,
    PolicyError,
    resolve_effective_plan,
)

SECRET_TOKEN = "super-secret-client-token"


def legacy_raw(token: str = SECRET_TOKEN) -> dict:
    return {
        "clients": {
            "A": {"token": token, "targets": ["legacy"]},
            "B": {"token": "another-secret-token", "targets": ["legacy"]},
        },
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
                    "max-nodes": 2,
                },
                "slurm": {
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


def snapshot_for(raw: dict | None = None):
    cfg = parse_config(raw if raw is not None else legacy_raw())
    snapshot = cfg.policy_snapshot
    assert snapshot is not None
    return cfg, snapshot


def plan_for(snapshot, mode="preview", **kwargs):
    return resolve_effective_plan(snapshot, PlanInput(**kwargs), mode=mode)


def test_p05_policy_revision_is_deterministic_sha256_without_secrets():
    cfg1, snap1 = snapshot_for()
    cfg2, snap2 = snapshot_for()
    assert snap1.revision == snap2.revision
    assert str(snap1.revision).startswith("sha256:")
    assert len(str(snap1.revision)) == len("sha256:") + 64
    # A token change is not policy and must not be embedded in the revision.
    _, snap3 = snapshot_for(legacy_raw(token="different-secret-token"))
    assert snap3.revision == snap1.revision
    assert SECRET_TOKEN not in str(snap3.revision)
    assert snap1.config_version == 1


def test_policy_snapshot_and_types_are_immutable():
    cfg, snap = snapshot_for()
    with pytest.raises(dataclasses.FrozenInstanceError):
        snap.revision = "sha256:other"  # type: ignore[misc]
    with pytest.raises(TypeError):
        snap.targets["legacy"] = None  # type: ignore[index]
    with pytest.raises(TypeError):
        snap.clients["A"] = None  # type: ignore[index]
    with pytest.raises(TypeError):
        snap.clients["A"].access["legacy"] = None  # type: ignore[index]
    assert cfg.policy_snapshot is snap


def test_c02_legacy_unprofiled_target_plan_and_explicit_queue_denial():
    _, snap = snapshot_for()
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

    # Base legacy shared creation keeps planning without a v1/v2 policy grant,
    # while capabilities report no managed shared-create policy.
    shared = plan_for(
        snap,
        mode="shared_create",
        principal="A",
        target="legacy",
        kind="shared",
    )
    assert shared.queue is None
    assert shared.shared is True
    assert snap.capabilities("A", "legacy").shared_create is False


def test_legacy_capability_and_access_helpers_have_no_queue_profiles():
    _, snap = snapshot_for()
    caps = snap.capabilities("A", "legacy")
    payload = caps.to_dict()
    assert caps.capability_version == CAPABILITY_VERSION == 2
    assert caps.config_versions == (1, 2)
    assert caps.queue_profiles == {}
    assert caps.queue_environments is False
    assert caps.environment_support is False
    assert caps.drafts is False
    assert caps.scheduler_test is False
    assert payload["capability_version"] == 2
    assert payload["config_versions"] == [1, 2]
    assert "short" not in json.dumps(payload, sort_keys=True)
