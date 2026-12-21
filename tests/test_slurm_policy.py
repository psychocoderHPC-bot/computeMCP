# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Config v2-only policy snapshot defaults and legacy rejection tests.

Config v2 queue/environment/access policy coverage lives in
test_slurm_policy_v2.py, test_slurm_plan_v2.py and test_queue_limits_v2.py.
"""

from __future__ import annotations

import dataclasses
import json

import pytest

from compute_mcp.config import ConfigError, parse_config
from compute_mcp.slurm_policy import (
    CAPABILITY_VERSION,
    CapabilitySet,
    PolicyError,
    PolicySnapshot,
    PlanInput,
    resolve_effective_plan,
)

SECRET_TOKEN = "super-secret-client-token"


def legacy_raw(token: str = SECRET_TOKEN) -> dict:
    return {
        "config-version": 2,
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
                    "srun": {"ntasks-per-node": 1},
                },
            }
        },
    }


def _minimal_v2_raw() -> dict:
    return {
        "config-version": 2,
        "clients": {
            "A": {
                "token": SECRET_TOKEN,
                "access": {"native": {"max-jobs": 1}},
            }
        },
        "targets": {
            "native": {
                "transport": "direct",
                "user": "agent",
                "native_access": True,
            }
        },
    }


def test_versionless_v1_target_and_client_config_rejected():
    raw = legacy_raw()
    raw.pop("config-version")
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(raw)
    raw["config-version"] = 1
    with pytest.raises(ConfigError, match="config-version"):
        parse_config(raw)


def test_v2_unprofiled_slurm_and_v1_client_targets_rejected():
    raw = legacy_raw()
    with pytest.raises(ConfigError, match="unprofiled Slurm target"):
        parse_config(raw)


def test_snapshot_and_capability_defaults_are_version_two():
    cfg = parse_config(_minimal_v2_raw())
    snapshot = cfg.policy_snapshot
    assert snapshot is not None
    assert cfg.config_version == 2
    assert snapshot.config_version == 2
    snap2 = parse_config(
        {
            **_minimal_v2_raw(),
            "clients": {
                "A": {
                    "token": "different-token",
                    "access": {"native": {"max-jobs": 1}},
                }
            },
        }
    ).policy_snapshot
    assert snapshot.revision == snap2.revision
    assert SECRET_TOKEN not in str(snapshot.revision)
    with pytest.raises(ConfigError, match="config_version must be 2"):
        dataclasses.replace(snapshot, config_version=1)
    caps = snapshot.capabilities("A", "native")
    assert caps.capability_version == CAPABILITY_VERSION == 2
    assert caps.config_versions == (2,)
    assert caps.queue_profiles == {}
    assert caps.queue_environments is True
    assert caps.to_dict()["config_versions"] == [2]
    assert CapabilitySet(
        target="t",
        policy_revision=snapshot.revision,
        operations=frozenset(),
        inspect_operations=frozenset(),
        queue_profiles={},
        drafts=False,
        scheduler_test=False,
        shared_create=False,
    ).config_versions == (2,)
    # Snapshot and types remain immutable/read-only.
    with pytest.raises(dataclasses.FrozenInstanceError):
        snapshot.revision = "sha256:other"  # type: ignore[misc]
    assert json.dumps(caps.to_dict(), sort_keys=True)


def test_resolver_rejects_non_canonical_unprofiled_target():
    cfg = parse_config(_minimal_v2_raw())
    snapshot = cfg.policy_snapshot
    assert isinstance(snapshot, PolicySnapshot)
    with pytest.raises(PolicyError):
        resolve_effective_plan(
            snapshot,
            PlanInput(principal="A", target="native"),
            mode="preview",
        )


@pytest.mark.parametrize(
    "argv",
    [
        ("--partition=gpu\x00", "--parsable"),
        ("--partition=gpu\n", "--parsable"),
        ("--partition=gpu\t", "--parsable"),
        ("--partition=gpu\x1b", "--parsable"),
        ("--partition=gpu\x7f", "--parsable"),
        ("--constraint", "--parsable"),
        ("--constraint=", "--parsable"),
        ("--exclusive=true", "--parsable"),
        ("--parsable=1",),
        ("--test-only=1",),
        ("--partition=bad/name", "--parsable"),
        ("--account=bad name", "--parsable"),
        ("--constraint=gpu;evil", "--parsable"),
        ("--partition=" + "a" * 129, "--parsable"),
        ("--time=" + "1" * 513, "--parsable"),
        ("--" + "a" * 65 + "=1", "--parsable"),
        ("--foo-plugin=x", "--parsable"),
    ],
)
def test_validate_argv_mirrors_helper_token_contract(argv):
    from compute_mcp import slurm_policy as policy_module

    with pytest.raises(policy_module.PlanInvalid):
        policy_module._validate_argv(argv, stage="sbatch", mode="submit")


def test_validate_argv_accepts_helper_flag_and_value_contract():
    from compute_mcp import slurm_policy as policy_module

    policy_module._validate_argv(
        (
            "--partition=gpu-v100",
            "--account=proj_1",
            "--exclusive",
            "--constraint=gpu&test:v100[0-1],debug",
            "--parsable",
        ),
        stage="sbatch",
        mode="submit",
        managed=True,
    )
