# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Offline config v1 -> v2 migration tests (F2 M1F).

Acceptance mapping: QE10, QE11, QE22 and the migration portions of QE23,
plus default report-only and output-directory safety.  Everything uses
synthetic fixtures in ``tmp_path`` and the real loaders; no live cluster,
network, key generation, hook or reload is touched.
"""

from __future__ import annotations

import copy
import errno
import hashlib
import json
import os
import threading
import tomllib
from pathlib import Path

import pytest
import tomlkit

from compute_mcp import slurm_migrate
from compute_mcp.config import ConfigError, load_config, parse_config
from compute_mcp.slurm_migrate import (
    CANDIDATE_FILENAME,
    MigrationIssue,
    MigrationReport,
    PlanComparison,
    migrate_config,
    plan_environment_migration,
)
from compute_mcp.slurm_policy import (
    QueueProfile,
    StubQueue,
    effective_queue_max_jobs,
    effective_target_max_jobs,
    environment_limit,
    queue_access,
    queue_environments_granted,
    reload_policy_atomic,
    shared_use_granted,
)

PIN_TARGET = "SHA256:" + "A" * 43
PIN_ENV = "SHA256:" + "B" * 43


def _managed_raw() -> dict:
    """Complete synthetic v1 managed Slurm target with one explicit env."""
    return copy.deepcopy(
        {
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
                "rosi": {
                    "ssh_targets": ["rosi"],
                    "user": "agent",
                    "cluster_id": "rosi-cluster",
                    "host_key_sha256": PIN_TARGET,
                    "client_key": "/home/operator/.ssh/computemcp",
                    "bundle": {
                        "source": "computemcp-container",
                        "provision-env": ["module load apptainer"],
                    },
                    "node": {"cpus": 48, "gpus": 4, "memory": "300000M"},
                    "allocation": {
                        "single-node": "gpu-proportional",
                        "multi-node": "full",
                        "max-nodes": 2,
                    },
                    "container": {
                        "runtime": "apptainer",
                        "storage-root": "/scratch/operator/computemcp",
                        "image": "docker://ubuntu:24.04",
                        "gpus": ["nvidia"],
                        "build-location": "login",
                    },
                    "environments": {
                        "development": {
                            "image": "docker://ubuntu:24.04",
                            "gpus": ["nvidia"],
                            "build-location": "login",
                            "host_key_sha256": PIN_ENV,
                        }
                    },
                    "slurm": {
                        "resource-pool": "pool",
                        "default-queue": "gpu-v100",
                        "shared-queue": "gpu-v100",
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
                            "partitions": ["gpu-v100-int"],
                            "fields": [
                                "partition-limits",
                                "node-shapes",
                                "gpu-types",
                                "own-associations",
                            ],
                        },
                        "tests": {
                            "gpu-v100-int": {
                                "pairs": [
                                    {"account": "project123", "qos": "normal"}
                                ],
                                "max-nodes": 1,
                                "max-gpus-per-node": 1,
                                "max-cpus-per-node": 16,
                                "max-mem-per-node": "64000M",
                                "max-time": "00:10:00",
                            }
                        },
                        "sbatch": {"ntasks-per-node": 1},
                        "sbatch-map": {
                            "nodes": "nodes",
                            "gpus-per-node": "gres",
                            "cpus-per-node": "cpus-per-task",
                            "memory-per-node": "mem",
                            "exclusive": "exclusive",
                        },
                        "srun": {"ntasks-per-node": 1, "cpu-bind": "none"},
                        "srun-map": {
                            "nodes": "nodes",
                            "cpus-per-node": "cpus-per-task",
                        },
                        "queues": {
                            "gpu-v100": {
                                "partition": "gpu-v100-int",
                                "account": "project123",
                                "qos": "normal",
                                "max-nodes": 2,
                                "max-gpus-per-node": 4,
                                "max-cpus-per-node": 48,
                                "max-mem-per-node": "300000M",
                                "max-time": "12:00:00",
                                "default-time": "01:00:00",
                            }
                        },
                    },
                }
            },
            "clients": {
                "alpaka": {
                    "token": "secret-a",
                    "targets": ["rosi.development"],
                    "job_limits": {"rosi.development": 2},
                    "allowed_queues": {
                        "rosi.development": ["gpu-v100"]
                    },
                    "queue_limits": {
                        "rosi.development": {"gpu-v100": 1}
                    },
                    "slurm_discovery": {
                        "rosi.development": ["gpu-v100-int"]
                    },
                    "slurm_tests": {
                        "rosi.development": ["gpu-v100-int"]
                    },
                    "shared_create": {"rosi.development": True},
                    "resource_limits": {
                        "pool": {
                            "max-active-jobs": 2,
                            "max-total-gpus": 8,
                        }
                    },
                }
            },
        }
    )


def _write_single(tmp_path: Path, raw: dict, name: str = "gateway.toml") -> Path:
    path = tmp_path / name
    path.write_text(tomlkit.dumps(raw), encoding="utf-8")
    return path


def _write_split_graph(tmp_path: Path, raw: dict) -> tuple[Path, list[Path]]:
    systems = tmp_path / "systems"
    systems.mkdir()
    pool = systems / "pool.toml"
    target = systems / "target.toml"
    slurm = systems / "slurm.toml"
    clients = systems / "clients.toml"
    pool.write_text(
        tomlkit.dumps({"resource_pools": raw["resource_pools"]}),
        encoding="utf-8",
    )
    target_body = {
        k: v
        for k, v in raw["targets"]["rosi"].items()
        if k != "slurm"
    }
    target.write_text(
        tomlkit.dumps({"targets": {"rosi": target_body}}), encoding="utf-8"
    )
    slurm.write_text(
        tomlkit.dumps(
            {"targets": {"rosi": {"slurm": raw["targets"]["rosi"]["slurm"]}}}
        ),
        encoding="utf-8",
    )
    clients.write_text(
        tomlkit.dumps({"clients": raw["clients"]}), encoding="utf-8"
    )
    entry = tmp_path / "gateway.toml"
    entry.write_text(
        tomlkit.dumps(
            {
                "include": [
                    "systems/pool.toml",
                    "systems/target.toml",
                    "systems/slurm.toml",
                    "systems/clients.toml",
                ]
            }
        ),
        encoding="utf-8",
    )
    return entry, [pool, target, slurm, clients]


# -- QE10 -------------------------------------------------------------------


def test_migration_preserves_explicit_v1_admin_flag_without_widening(tmp_path: Path):
    raw = _managed_raw()
    raw["clients"]["alpaka"]["admin"] = True
    operator = copy.deepcopy(raw["clients"]["alpaka"])
    operator["token"] = "secret-op"
    operator["admin"] = True
    raw["clients"]["operator"] = operator
    entry = _write_single(tmp_path, raw)
    out = tmp_path / "admin-out"
    written = migrate_config(entry, output_dir=out, write=True)
    assert written.status == "ok"
    loaded = load_config(Path(written.generated_files[0]))
    assert loaded.clients["alpaka"].admin is True
    assert loaded.clients["operator"].admin is True
    assert loaded.clients["operator"].allow_all is False
    assert loaded.clients["alpaka"].targets == ("rosi",)


def test_qe10_single_queue_access_include_graph_preserves_effective_and_report_only(
    tmp_path: Path,
):
    raw = _managed_raw()
    entry, fragments = _write_split_graph(tmp_path, raw)
    input_files = [entry, *fragments]
    before = {path: path.read_bytes() for path in input_files}

    report = plan_environment_migration(entry)
    assert isinstance(report, MigrationReport)
    assert report.status == "ok"
    assert report.writes_performed is False
    assert report.generated_files == ()
    assert report.output_directory is None
    assert all(isinstance(issue, MigrationIssue) for issue in report.issues)
    assert not [i for i in report.issues if i.severity == "blocking"]
    assert {i.code for i in report.issues} == {"path_relocation"}
    assert report.comparisons and all(
        isinstance(item, PlanComparison) for item in report.comparisons
    )

    selection = [
        c
        for c in report.comparisons
        if c.client == "alpaka"
        and c.queue == "gpu-v100"
        and c.environment == "development"
        and c.old_argv == c.new_argv
        and c.old_argv  # explicit plan, not a shared duplicate
    ]
    assert selection
    comparison = selection[0]
    assert comparison.equal is True
    assert comparison.differences == ()
    # Effective plan/argv/cost/grants/limits/paths/trust are preserved.
    assert comparison.old_argv == comparison.new_argv and comparison.old_argv
    assert comparison.old_cost == comparison.new_cost
    assert comparison.old_grants == comparison.new_grants
    assert comparison.old_paths == comparison.new_paths
    assert comparison.old_trust == comparison.new_trust
    assert comparison.old_trust["target_host_key_sha256"] == PIN_TARGET
    assert comparison.old_trust["environment_host_key_sha256"] == PIN_ENV
    assert comparison.old_grants["environment_limits"] == {
        "development": 2
    }
    assert comparison.old_grants["effective_queue_limits"] == {
        "development": {"gpu-v100": 1}
    }
    assert comparison.old_grants["shared_create"] == {"development": True}
    assert comparison.old_grants["resource_limits"] == {
        "pool": {"max-active-jobs": 2, "max-total-gpus": 8}
    }
    assert comparison.old_grants["pool_limits"]["pool"][
        "max-active-jobs"
    ] == 2
    assert comparison.path_changes  # path relocation is reported, not hidden
    # Report-only never modifies the input graph or creates an output dir.
    assert {path: path.read_bytes() for path in input_files} == before
    assert not (tmp_path / "out").exists()
    # No secrets or token hashes appear in the report.
    payload = json.dumps(report.to_dict(), sort_keys=True)
    assert "secret-a" not in payload
    assert (
        "sha256:" + hashlib.sha256(b"secret-a").hexdigest()
    ) not in payload

    out = tmp_path / "out"
    written = migrate_config(entry, output_dir=out, write=True)
    assert written.status == "ok"
    assert written.writes_performed is True
    assert len(written.generated_files) == 1
    candidate = Path(written.generated_files[0])
    assert candidate.name == CANDIDATE_FILENAME
    assert candidate.is_file()
    assert (out.stat().st_mode & 0o777) == 0o700
    assert (candidate.stat().st_mode & 0o777) == 0o600
    # Inputs remained byte-identical.
    assert {path: path.read_bytes() for path in input_files} == before
    text = candidate.read_text(encoding="utf-8")
    assert "config-version = 2" in text
    assert "secret-a" not in text
    assert "token_hash" in text
    assert "Generated offline by compute_mcp.slurm_migrate" in text
    loaded = load_config(candidate)
    assert loaded.config_version == 2
    assert set(loaded.targets) == {"rosi"}
    target_policy = loaded.policy_snapshot.targets["rosi"]
    assert isinstance(target_policy.queues["gpu-v100"], QueueProfile)
    profile = target_policy.queues["gpu-v100"]
    assert set(profile.environments) == {"development"}
    assert profile.default_environment == "development"
    assert profile.provision_env.login == ()
    assert target_policy.inspect is not None
    assert "own-associations" in target_policy.inspect.fields
    client = loaded.clients["alpaka"]
    assert client.targets == ("rosi",)
    assert client.job_limits == {}
    assert client.slurm_policy.allowed_queues == {}
    assert effective_target_max_jobs(client.slurm_policy, "rosi") == 2
    assert effective_queue_max_jobs(
        client.slurm_policy, "rosi", "gpu-v100"
    ) == 1
    assert queue_environments_granted(
        client.slurm_policy, "rosi", "gpu-v100"
    ) == frozenset({"development"})
    assert environment_limit(
        client.slurm_policy, "rosi", "development"
    ) == 2
    assert shared_use_granted(client.slurm_policy, "rosi", "gpu-v100") is True
    assert client.slurm_policy.resource_limits["pool"][
        "max-active-jobs"
    ] == 2

    # Second write to the same directory never overwrites.
    snapshot = candidate.read_bytes()
    again = migrate_config(entry, output_dir=out, write=True)
    assert again.status == "blocked"
    assert again.writes_performed is False
    assert again.generated_files == ()
    assert "unsafe_output_directory" in {i.code for i in again.issues}
    assert candidate.read_bytes() == snapshot


# -- QE11 -------------------------------------------------------------------


def test_qe11_multi_alias_multi_env_implicit_base_unresolved_block_no_candidate(
    tmp_path: Path,
):
    raw = _managed_raw()
    target = raw["targets"]["rosi"]
    target["environments"]["benchmark"] = {
        "image": "docker://ubuntu:24.04",
        "gpus": ["nvidia"],
        "build-location": "login",
    }
    slurm = target["slurm"]
    slurm["queues"]["gpu-v100-alt"] = copy.deepcopy(
        slurm["queues"]["gpu-v100"]
    )
    # Both aliases map to the same physical partition.
    raw["clients"] = {
        "base": {
            "token": "base-secret",
            "targets": ["rosi"],
            "job_limits": {"rosi": 1},
            "allowed_queues": {"rosi": ["gpu-v100"]},
            "slurm_discovery": {"rosi": ["gpu-v100-int"]},
        },
        "multi": {
            "token": "multi-secret",
            "targets": ["rosi.development", "rosi.benchmark"],
            "job_limits": {"rosi.development": 1, "rosi.benchmark": 1},
            "allowed_queues": {
                "rosi.development": ["gpu-v100"],
                "rosi.benchmark": ["gpu-v100"],
            },
            "slurm_discovery": {
                "rosi.development": ["gpu-v100-int", "missing-partition"]
            },
            "slurm_tests": {"rosi.development": ["gpu-v100-int"]},
        },
    }
    entry = _write_single(tmp_path, raw)
    report = plan_environment_migration(entry)
    assert report.status == "blocked"
    codes = {issue.code for issue in report.issues}
    assert {
        "duplicate_physical_alias",
        "multiple_environments_per_queue",
        "implicit_base_environment",
        "unresolved_partition_alias",
    } <= codes
    assert all(
        issue.severity == "blocking"
        for issue in report.issues
        if issue.code
        in {
            "duplicate_physical_alias",
            "multiple_environments_per_queue",
            "implicit_base_environment",
            "unresolved_partition_alias",
        }
    )
    assert report.generated_files == ()
    assert report.writes_performed is False
    assert report.comparisons == ()
    out = tmp_path / "never-created"
    written = migrate_config(entry, output_dir=out, write=True)
    assert written.status == "blocked"
    assert written.writes_performed is False
    assert written.generated_files == ()
    assert not out.exists()
    # No key cloning: no environment or target is silently synthesized.
    assert not (out / CANDIDATE_FILENAME).exists()
    payload = json.dumps(report.to_dict(), sort_keys=True)
    assert "base-secret" not in payload
    assert "multi-secret" not in payload


def test_qe11_multi_queue_shared_legacy_environment_identity_blocks(
    tmp_path: Path,
):
    raw = _managed_raw()
    target = raw["targets"]["rosi"]
    target["slurm"]["queues"]["gpu-v100"]["node"] = {
        "cpus": 48,
        "gpus": 4,
        "memory": "300000M",
    }
    second = copy.deepcopy(target["slurm"]["queues"]["gpu-v100"])
    second["partition"] = "gpu-h100"
    second["max-gpus-per-node"] = 8
    second["max-cpus-per-node"] = 128
    second["max-mem-per-node"] = "1024000M"
    second["node"] = {"cpus": 128, "gpus": 8, "memory": "1024000M"}
    target["slurm"]["queues"]["gpu-h100"] = second
    target["node"]["gpus"] = 8
    target["node"]["cpus"] = 128
    target["node"]["memory"] = "1024000M"
    target["slurm"]["discovery"]["partitions"] = [
        "gpu-v100-int",
        "gpu-h100",
    ]
    client = raw["clients"]["alpaka"]
    client["allowed_queues"] = {
        "rosi.development": ["gpu-v100", "gpu-h100"]
    }
    client["queue_limits"] = {
        "rosi.development": {"gpu-v100": 1, "gpu-h100": 1}
    }
    client["slurm_discovery"] = {
        "rosi.development": ["gpu-v100-int", "gpu-h100"]
    }
    entry = _write_single(tmp_path, raw)
    report = plan_environment_migration(entry)
    assert report.status == "blocked"
    assert "multi_queue_environment_mapping" in {
        i.code for i in report.issues
    }
    out = tmp_path / "multi-queue-out"
    assert migrate_config(entry, output_dir=out, write=True).status == "blocked"
    assert not out.exists()


def test_qe11_presets_bindings_and_provisioning_keys_report_blocking_hint(
    tmp_path: Path,
):
    raw = _managed_raw()
    queue = raw["targets"]["rosi"]["slurm"]["queues"]["gpu-v100"]
    queue["bindings"] = {"development": "nvidia"}
    queue["presets"] = ["interactive", "benchmark"]
    raw["targets"]["rosi"]["environments"]["development"][
        "provision-env"
    ] = ["module load apptainer"]
    entry = _write_single(tmp_path, raw)
    report = plan_environment_migration(entry)
    assert report.status == "blocked"
    codes = {issue.code for issue in report.issues}
    assert "unsupported_legacy_queue_key" in codes
    assert "unsupported_legacy_environment_key" in codes
    combined = " ".join(
        f"{issue.message} {issue.hint or ''}" for issue in report.issues
    ).lower()
    assert "split or cloned" in combined or "reviewed" in combined
    assert "queue-local environments" in combined
    out = tmp_path / "blocked-presets"
    result = migrate_config(entry, output_dir=out, write=True)
    assert result.status == "blocked"
    assert result.writes_performed is False
    assert not out.exists()


def test_qe11_unsupported_environment_recipe_keys_never_silently_dropped(
    tmp_path: Path,
):
    raw = _managed_raw()
    raw["targets"]["rosi"]["environments"]["development"]["host-home"] = (
        "/scratch/legacy-home"
    )
    entry = _write_single(tmp_path, raw)
    report = plan_environment_migration(entry)
    assert report.status == "blocked"
    issues = [
        issue
        for issue in report.issues
        if issue.code == "unsupported_environment_recipe_key"
    ]
    assert issues and issues[0].environment == "development"
    assert "host-home" in issues[0].message


def test_qe11_historical_unmapped_and_unpriced_charges_block(tmp_path: Path):
    raw = _managed_raw()
    entry = _write_single(tmp_path, raw)
    mapped = plan_environment_migration(
        entry,
        historical_charges=[
            {
                "target": "rosi",
                "queue": "gpu-v100",
                "environment": "development",
                "priced": True,
            }
        ],
    )
    assert mapped.status == "ok"
    unpriced = plan_environment_migration(
        entry,
        historical_charges=[
            {
                "target": "rosi",
                "queue": "gpu-v100",
                "environment": "development",
                "priced": False,
            }
        ],
    )
    assert unpriced.status == "blocked"
    assert "unpriced_historical_charge" in {
        issue.code for issue in unpriced.issues
    }
    unmapped = plan_environment_migration(
        entry,
        state=[
            {
                "target": "rosi",
                "queue": "gpu-v100",
                # No environment mapping for legacy/target-level work.
                "priced": True,
            }
        ],
    )
    assert unmapped.status == "blocked"
    assert "unmapped_historical_charge" in {
        issue.code for issue in unmapped.issues
    }
    unknown = plan_environment_migration(
        entry,
        historical_charges=[
            {"target": "unknown", "environment": "development"}
        ],
    )
    assert unknown.status == "blocked"
    assert "unmapped_historical_charge" in {
        issue.code for issue in unknown.issues
    }
    out = tmp_path / "no-write"
    written = migrate_config(
        entry,
        output_dir=out,
        write=True,
        historical_charges=[
            {
                "target": "rosi",
                "queue": "gpu-v100",
                "environment": "development",
                "priced": False,
            }
        ],
    )
    assert written.status == "blocked"
    assert not out.exists()


# -- QE22 / QE23 migration parts -------------------------------------------


def test_qe22_split_includes_dotted_grants_aliases_stub_no_secret_and_roundtrip(
    tmp_path: Path,
):
    raw = _managed_raw()
    target = raw["targets"]["rosi"]
    target["slurm"]["discovery"]["partitions"] = [
        "gpu-v100-int",
        "gpu-extra",
    ]
    target["slurm"]["tests"]["gpu-extra"] = {
        "accounts": ["project123"],
        "qos": ["normal"],
        "max-nodes": 1,
        "max-gpus-per-node": 1,
        "max-cpus-per-node": 8,
        "max-mem-per-node": "32000M",
        "max-time": "00:05:00",
    }
    client = raw["clients"]["alpaka"]
    client["token"] = "qe22-inline-secret"
    client["targets"] = ["rosi.development"]
    client["job_limits"] = {"rosi.development": 3}
    client["queue_limits"] = {"rosi.development": {"gpu-v100": 2}}
    client["slurm_discovery"] = {
        "rosi.development": ["gpu-v100-int", "gpu-extra"]
    }
    client["slurm_tests"] = {"rosi.development": ["gpu-v100-int"]}
    client["shared_create"] = {"rosi.development": True}
    client["resource_limits"] = {
        "pool": {"max-active-jobs": 1, "max-total-cpus": 64}
    }
    entry, fragments = _write_split_graph(tmp_path, raw)
    input_files = [entry, *fragments]
    before = {path: path.read_bytes() for path in input_files}
    report = plan_environment_migration(entry)
    assert report.status == "ok"
    assert not [i for i in report.issues if i.severity == "blocking"]
    codes = {i.code for i in report.issues}
    assert "wildcard_discovery" not in codes
    assert "path_relocation" in codes

    out = tmp_path / "qe22-out"
    written = migrate_config(entry, output_dir=out, write=True)
    assert written.status == "ok"
    assert written.writes_performed is True
    candidate = Path(written.generated_files[0])
    text = candidate.read_text(encoding="utf-8")
    assert "qe22-inline-secret" not in text
    assert "token_hash" in text
    payload = json.dumps(written.to_dict(), sort_keys=True)
    assert "qe22-inline-secret" not in payload
    assert (
        "sha256:" + hashlib.sha256(b"qe22-inline-secret").hexdigest()
    ) not in payload
    assert {path: path.read_bytes() for path in input_files} == before

    loaded = load_config(candidate)
    snapshot = loaded.policy_snapshot
    assert loaded.config_version == 2
    assert snapshot.config_version == 2
    assert set(loaded.targets) == {"rosi"}
    target_policy = snapshot.targets["rosi"]
    assert isinstance(target_policy.queues["gpu-v100"], QueueProfile)
    assert isinstance(target_policy.queues["gpu-extra"], StubQueue)
    assert target_policy.queues["gpu-extra"].partition == "gpu-extra"
    assert target_policy.queues["gpu-extra"].test is not None
    profile = target_policy.queues["gpu-v100"]
    assert set(profile.environments) == {"development"}
    assert profile.test is not None
    assert profile.test.partition == "gpu-v100-int"
    assert target_policy.inspect is not None
    assert "own-associations" in target_policy.inspect.fields
    alpaka = loaded.clients["alpaka"]
    assert alpaka.targets == ("rosi",)
    assert alpaka.job_limits == {}
    assert alpaka.slurm_policy.allowed_queues == {}
    assert alpaka.slurm_policy.queue_limits == {}
    assert alpaka.slurm_policy.slurm_discovery == {}
    assert alpaka.slurm_policy.slurm_tests == {}
    assert alpaka.slurm_policy.shared_create == {}
    policy = snapshot.clients["alpaka"]
    assert effective_target_max_jobs(policy, "rosi") == 3
    assert effective_queue_max_jobs(policy, "rosi", "gpu-v100") == 2
    assert environment_limit(policy, "rosi", "development") == 3
    assert queue_environments_granted(policy, "rosi", "gpu-v100") == frozenset(
        {"development"}
    )
    qaccess = queue_access(policy, "rosi", "gpu-v100")
    assert qaccess is not None
    assert qaccess.test is True
    assert qaccess.associations is True
    assert qaccess.shared_use is True
    stub_access = queue_access(policy, "rosi", "gpu-extra")
    assert stub_access is not None
    assert stub_access.environments == frozenset()
    assert stub_access.associations is True
    assert alpaka.slurm_policy.resource_limits["pool"] == {
        "max-active-jobs": 1,
        "max-total-cpus": 64,
    }
    # QE23 migration round-trip: real reload validates the candidate snapshot.
    reloaded = reload_policy_atomic(candidate)
    assert reloaded.config_version == 2
    assert queue_environments_granted(
        reloaded.clients["alpaka"], "rosi", "gpu-v100"
    ) == frozenset({"development"})

    # Mixed old/new ACL on the generated candidate is rejected atomically.
    candidate_raw = tomllib.loads(text)
    candidate_raw["clients"]["alpaka"]["allowed_queues"] = {
        "rosi": ["gpu-v100"]
    }
    with pytest.raises(ConfigError):
        parse_config(candidate_raw)
    # The untouched legacy input still loads through the v1 loader unchanged.
    legacy = load_config(entry)
    assert legacy.config_version == 1
    assert legacy.clients["alpaka"].slurm_policy.allowed_queues[
        "rosi.development"
    ] == frozenset({"gpu-v100"})


def test_qe22_wildcards_and_unsupported_mixed_conversion_block_activation(
    tmp_path: Path,
):
    # Wildcard client target membership (allow-all).
    raw = _managed_raw()
    raw["clients"]["alpaka"]["targets"] = ["*"]
    entry = _write_single(tmp_path, raw, "wildcard-target.toml")
    report = plan_environment_migration(entry)
    assert report.status == "blocked"
    assert "wildcard_client_targets" in {i.code for i in report.issues}
    out = tmp_path / "blocked-wildcard-target"
    assert migrate_config(entry, output_dir=out, write=True).status == "blocked"
    assert not out.exists()

    # Wildcard discovery (@all-visible) is never expanded.
    raw = _managed_raw()
    raw["clients"]["alpaka"]["slurm_discovery"] = {
        "rosi.development": ["@all-visible"]
    }
    entry = _write_single(tmp_path, raw, "wildcard-discovery.toml")
    report = plan_environment_migration(entry)
    assert report.status == "blocked"
    assert "wildcard_discovery" in {i.code for i in report.issues}
    out = tmp_path / "blocked-wildcard-discovery"
    assert migrate_config(entry, output_dir=out, write=True).status == "blocked"
    assert not out.exists()

    # Mixed v1/v2 schema markers in a versionless config are rejected.
    raw = _managed_raw()
    raw["targets"]["rosi"]["queues"] = {"q": {}}
    entry = _write_single(tmp_path, raw, "mixed.toml")
    report = plan_environment_migration(entry)
    assert report.status == "blocked"
    assert "mixed_schema_or_already_v2" in {i.code for i in report.issues}
    out = tmp_path / "blocked-mixed"
    assert migrate_config(entry, output_dir=out, write=True).status == "blocked"
    assert not out.exists()

    # Unprofiled legacy Slurm target cannot be silently converted to v2.
    unprofiled = {
        "targets": {
            "legacy": {
                "transport": "direct",
                "user": "agent",
                "container": {
                    "runtime": "apptainer",
                    "storage-root": "/scratch/agent/computemcp",
                    "image": "docker://ubuntu:24.04",
                },
                "node": {"cpus": 4, "gpus": 1, "memory": "16000M"},
                "slurm": {
                    "sbatch": {"partition": "debug"},
                    "srun": {"ntasks-per-node": 1},
                },
            }
        },
        "clients": {
            "ci": {"token": "ci-secret", "targets": ["legacy"]}
        },
    }
    entry = _write_single(tmp_path, unprofiled, "unprofiled.toml")
    report = plan_environment_migration(entry)
    assert report.status == "blocked"
    assert "legacy_unprofiled_slurm" in {i.code for i in report.issues}
    out = tmp_path / "blocked-unprofiled"
    assert migrate_config(entry, output_dir=out, write=True).status == "blocked"
    assert not out.exists()


# -- Safety: report-only, destination refusal, non-Slurm preservation -------


def test_default_report_only_and_destination_safety_never_overwrites(
    tmp_path: Path,
):
    raw = _managed_raw()
    entry = _write_single(tmp_path, raw)
    before = entry.read_bytes()
    default = plan_environment_migration(entry)
    assert default.status == "ok"
    assert default.writes_performed is False
    assert default.generated_files == ()
    assert entry.read_bytes() == before

    written_without_dir = migrate_config(entry, write=True)
    assert written_without_dir.status == "blocked"
    assert written_without_dir.writes_performed is False
    assert "output_directory_required" in {
        i.code for i in written_without_dir.issues
    }

    existing = tmp_path / "existing"
    existing.mkdir(mode=0o700)
    sentinel = existing / "keep.txt"
    sentinel.write_text("do not touch", encoding="utf-8")
    refused = migrate_config(entry, output_dir=existing, write=True)
    assert refused.status == "blocked"
    assert refused.writes_performed is False
    assert "unsafe_output_directory" in {i.code for i in refused.issues}
    assert sentinel.read_text(encoding="utf-8") == "do not touch"
    assert not (existing / CANDIDATE_FILENAME).exists()

    file_target = tmp_path / "not-a-directory"
    file_target.write_text("x", encoding="utf-8")
    refused_file = migrate_config(entry, output_dir=file_target, write=True)
    assert refused_file.status == "blocked"
    assert "unsafe_output_directory" in {i.code for i in refused_file.issues}
    assert file_target.read_text(encoding="utf-8") == "x"

    real_dir = tmp_path / "real-dir"
    real_dir.mkdir()
    link = tmp_path / "symlink-out"
    link.symlink_to(real_dir, target_is_directory=True)
    refused_link = migrate_config(entry, output_dir=link, write=True)
    assert refused_link.status == "blocked"
    assert "unsafe_output_directory" in {i.code for i in refused_link.issues}
    assert not list(real_dir.iterdir())

    empty = tmp_path / "empty-new"
    empty.mkdir()
    allowed_empty = migrate_config(entry, output_dir=empty, write=True)
    assert allowed_empty.status == "ok"
    assert allowed_empty.writes_performed is True
    assert (empty / CANDIDATE_FILENAME).is_file()
    assert entry.read_bytes() == before


def test_non_slurm_docker_target_and_resource_limits_preserved(tmp_path: Path):
    raw = {
        "targets": {
            "docker": {
                "transport": "direct",
                "user": "agent",
                "container": {
                    "runtime": "docker",
                    "image": "docker://ubuntu:24.04",
                },
            }
        },
        "clients": {
            "ci": {
                "token": "docker-secret",
                "targets": ["docker"],
                "job_limits": {"docker": 3},
            }
        },
    }
    entry = _write_single(tmp_path, raw)
    report = plan_environment_migration(entry)
    assert report.status == "ok"
    out = tmp_path / "docker-out"
    written = migrate_config(entry, output_dir=out, write=True)
    assert written.status == "ok"
    candidate = Path(written.generated_files[0])
    loaded = load_config(candidate)
    assert loaded.config_version == 2
    assert "docker" in loaded.targets
    assert loaded.targets["docker"].container.runtime == "docker"
    assert loaded.targets["docker"].container.image == "docker://ubuntu:24.04"
    ci = loaded.clients["ci"]
    assert ci.targets == ("docker",)
    assert effective_target_max_jobs(ci.slurm_policy, "docker") == 3
    assert ci.slurm_policy.access["docker"].max_jobs == 3


# -- Finding 09: migration writer race/ownership ---------------------------


def test_concurrent_migration_writers_publish_exactly_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    raw = _managed_raw()
    entry = _write_single(tmp_path, raw)
    os.chmod(entry, 0o640)
    entry_before = entry.read_bytes()
    entry_mode = entry.stat().st_mode & 0o777

    expected_dir = tmp_path / "expected-out"
    expected = migrate_config(entry, output_dir=expected_dir, write=True)
    assert expected.status == "ok"
    expected_bytes = Path(expected.generated_files[0]).read_bytes()
    assert (expected_dir.stat().st_mode & 0o777) == 0o700

    out = tmp_path / "concurrent-out"
    out.mkdir()
    os.chmod(out, 0o750)
    out_mode = out.stat().st_mode & 0o777

    original_preflight = slurm_migrate._output_path_problem
    barrier = threading.Barrier(2, timeout=10)

    def synchronized_preflight(path: Path) -> str | None:
        problem = original_preflight(path)
        barrier.wait()
        return problem

    monkeypatch.setattr(
        slurm_migrate, "_output_path_problem", synchronized_preflight
    )

    results: list[object] = [None, None]
    errors: list[BaseException] = []

    def run(index: int) -> None:
        try:
            results[index] = migrate_config(
                entry, output_dir=out, write=True
            )
        except BaseException as exc:  # pragma: no cover - surfaced below
            errors.append(exc)

    threads = [
        threading.Thread(target=run, args=(index,)) for index in range(2)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=15)
    assert not any(thread.is_alive() for thread in threads)
    assert errors == []
    statuses = sorted(
        result.status for result in results if result is not None
    )
    assert statuses == ["blocked", "ok"]
    winner = next(result for result in results if result.status == "ok")
    loser = next(result for result in results if result.status == "blocked")
    assert winner.writes_performed is True
    assert len(winner.generated_files) == 1
    assert loser.writes_performed is False
    assert loser.generated_files == ()
    assert "output_write_failed" in {i.code for i in loser.issues}
    assert any(
        "could not write candidate config" in i.message
        for i in loser.issues
    )
    candidate = out / CANDIDATE_FILENAME
    assert candidate.is_file()
    assert candidate.read_bytes() == expected_bytes
    assert sorted(path.name for path in out.iterdir()) == [
        CANDIDATE_FILENAME
    ]
    assert (out.stat().st_mode & 0o777) == out_mode == 0o750
    assert (entry.stat().st_mode & 0o777) == entry_mode == 0o640
    assert entry.read_bytes() == entry_before


def test_migration_permission_failure_preserves_modes_and_cleans_staging(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    raw = _managed_raw()
    entry = _write_single(tmp_path, raw)
    os.chmod(entry, 0o640)
    entry_before = entry.read_bytes()
    entry_mode = entry.stat().st_mode & 0o777
    out = tmp_path / "permission-out"
    out.mkdir()
    os.chmod(out, 0o750)
    out_mode = out.stat().st_mode & 0o777

    def deny_link(src: object, dst: object, *args: object, **kwargs: object):
        raise PermissionError(errno.EACCES, "Permission denied", str(dst))

    monkeypatch.setattr(slurm_migrate.os, "link", deny_link)

    report = migrate_config(entry, output_dir=out, write=True)
    assert report.status == "blocked"
    assert report.writes_performed is False
    assert report.generated_files == ()
    assert "output_write_failed" in {i.code for i in report.issues}
    assert any(
        "could not write candidate config" in i.message
        for i in report.issues
    )
    assert list(out.iterdir()) == []
    assert (out.stat().st_mode & 0o777) == out_mode == 0o750
    assert (entry.stat().st_mode & 0o777) == entry_mode == 0o640
    assert entry.read_bytes() == entry_before


def test_migration_short_write_failure_cleans_staging_and_preserves_modes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    raw = _managed_raw()
    entry = _write_single(tmp_path, raw)
    os.chmod(entry, 0o640)
    entry_before = entry.read_bytes()
    entry_mode = entry.stat().st_mode & 0o777
    out = tmp_path / "short-write-out"
    out.mkdir()
    os.chmod(out, 0o750)
    out_mode = out.stat().st_mode & 0o777

    real_write = os.write
    state: dict[str, object] = {"fd": None}

    def short_write(fd: int, data: object) -> int:
        payload = bytes(data)  # type: ignore[arg-type]
        if state["fd"] is None and payload.startswith(
            b"# Generated offline by compute_mcp.slurm_migrate"
        ):
            state["fd"] = fd
            return real_write(fd, payload[:8])
        if fd == state["fd"]:
            return 0
        return real_write(fd, data)  # type: ignore[arg-type]

    monkeypatch.setattr(slurm_migrate.os, "write", short_write)

    report = migrate_config(entry, output_dir=out, write=True)
    assert report.status == "blocked"
    assert report.writes_performed is False
    assert report.generated_files == ()
    assert "output_write_failed" in {i.code for i in report.issues}
    assert any(
        "could not write candidate config" in i.message
        for i in report.issues
    )
    assert list(out.iterdir()) == []
    assert (out.stat().st_mode & 0o777) == out_mode == 0o750
    assert (entry.stat().st_mode & 0o777) == entry_mode == 0o640
    assert entry.read_bytes() == entry_before


def test_migration_validation_failure_removes_only_owned_candidate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    raw = _managed_raw()
    entry = _write_single(tmp_path, raw)
    out = tmp_path / "validation-out"
    out.mkdir()
    os.chmod(out, 0o750)
    out_mode = out.stat().st_mode & 0o777

    real_load_config = slurm_migrate.load_config

    def fail_candidate(path: object, *args: object, **kwargs: object):
        if Path(path).name == CANDIDATE_FILENAME:  # type: ignore[arg-type]
            raise ConfigError("injected candidate validation failure")
        return real_load_config(path, *args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(slurm_migrate, "load_config", fail_candidate)

    report = migrate_config(entry, output_dir=out, write=True)
    assert report.status == "blocked"
    assert report.writes_performed is False
    assert report.generated_files == ()
    assert "candidate_validation_failed" in {i.code for i in report.issues}
    assert list(out.iterdir()) == []
    assert out.is_dir()
    assert (out.stat().st_mode & 0o777) == out_mode == 0o750


# ---------------------------------------------------------------------------
# Locked preset preservation / rejection
# ---------------------------------------------------------------------------

def test_presets_migration_v1_to_v2_never_invents_or_copies_presets(tmp_path):
    raw = _managed_raw()
    entry = _write_single(tmp_path, raw)
    out = tmp_path / "no-presets-out"
    report = migrate_config(entry, output_dir=out, write=True)
    assert report.status == "ok"
    candidate = Path(report.generated_files[0])
    text = candidate.read_text(encoding="utf-8")
    assert "[presets" not in text
    assert ".presets." not in text
    parsed = tomllib.loads(text)
    assert "presets" not in parsed
    for client in parsed["clients"].values():
        assert "presets" not in client
    # Queue-limits nested schema remains authoritative and no preset locks are
    # copied into queue limits.
    queue = parsed["targets"]["rosi"]["queues"]["gpu-v100"]
    assert queue["limits"]["nodes"] == 2
    assert queue["limits"]["time"] == "12:00:00"
    for old_key in (
        "max-nodes",
        "max-time",
        "max-gpus-per-node",
        "max-cpus-per-node",
        "max-mem-per-node",
    ):
        assert old_key not in queue
    loaded = load_config(candidate)
    assert getattr(loaded, "preset_definitions", {}) == {}
    assert all(
        getattr(client, "preset_grants", {}) == {}
        for client in loaded.clients.values()
    )


def test_presets_migration_blocks_v2_root_and_client_preset_tables(tmp_path):
    root_raw = copy.deepcopy(_managed_raw())
    root_raw["presets"] = {
        "rosi-short": {
            "target": "rosi",
            "queue": "gpu-v100",
            "environment": "development",
            "slurm": {"sbatch": {"time": "00:30:00"}},
        }
    }
    root_entry = _write_single(tmp_path, root_raw, "root-presets.toml")
    before = root_entry.read_bytes()
    root_report = plan_environment_migration(root_entry)
    assert root_report.status == "blocked"
    codes = {issue.code for issue in root_report.issues}
    assert "unsupported_preset_conversion" in codes
    assert root_report.writes_performed is False
    assert root_report.generated_files == ()
    combined = " ".join(
        f"{issue.message} {issue.hint or ''}" for issue in root_report.issues
    ).lower()
    assert "preset" in combined
    assert "auto-create" in combined or "never" in combined
    out = tmp_path / "root-presets-out"
    blocked = migrate_config(root_entry, output_dir=out, write=True)
    assert blocked.status == "blocked"
    assert not out.exists()
    assert root_entry.read_bytes() == before

    # A legacy client presets key stays blocked by the existing legacy scan;
    # no grant/alias is translated.
    client_raw = copy.deepcopy(_managed_raw())
    client_raw["clients"]["alpaka"]["presets"] = {
        "rosi-short": {"max-jobs": 1}
    }
    client_entry = _write_single(tmp_path, client_raw, "client-presets.toml")
    client_report = plan_environment_migration(client_entry)
    assert client_report.status == "blocked"
    assert "unsupported_legacy_client_key" in {
        issue.code for issue in client_report.issues
    }
    client_out = tmp_path / "client-presets-out"
    assert migrate_config(
        client_entry, output_dir=client_out, write=True
    ).status == "blocked"
    assert not client_out.exists()


def test_presets_migration_already_v2_reports_unsupported_conversion_no_write(tmp_path):
    entry = tmp_path / "already-v2.toml"
    entry.write_text(
        "\n".join(
            [
                "config-version = 2",
                "",
                "[presets.rosi-short]",
                'target = "rosi"',
                "",
                "[clients.ci.presets.rosi-short]",
                "max-jobs = 1",
                "",
            ]
        ),
        encoding="utf-8",
    )
    before = entry.read_bytes()
    out = tmp_path / "already-v2-out"
    report = migrate_config(entry, output_dir=out, write=True)
    assert report.status == "blocked"
    assert report.writes_performed is False
    assert report.generated_files == ()
    assert not out.exists()
    assert entry.read_bytes() == before
    codes = [issue.code for issue in report.issues]
    assert "unsupported_config_version" in codes
    preset_issues = [
        issue
        for issue in report.issues
        if issue.code == "unsupported_preset_conversion"
    ]
    assert preset_issues
    paths = {issue.path for issue in preset_issues}
    assert any(path and path.endswith("#presets") for path in paths)
    assert any(path and "clients.ci.presets" in path for path in paths)
    assert all(issue.severity == "blocking" for issue in preset_issues)
    combined = " ".join(
        f"{issue.message} {issue.hint or ''}" for issue in preset_issues
    ).lower()
    assert "preset" in combined
    assert "candidate" in combined or "copies" in combined

    # Already-v2 without preset tables keeps the existing single blocker.
    plain_entry = tmp_path / "already-v2-plain.toml"
    plain_entry.write_text("config-version = 2\n", encoding="utf-8")
    plain = plan_environment_migration(plain_entry)
    assert plain.status == "blocked"
    assert {issue.code for issue in plain.issues} == {"unsupported_config_version"}
