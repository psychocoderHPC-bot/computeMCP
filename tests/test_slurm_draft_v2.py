# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Config v2 draft, stub draft, test-only and installer tests.

Covers draft/stub/test-only/installer portions.  Everything is offline: fake
transport, recording helper, temporary config roots and synthetic fixture
values only.  Every test fails if any path invokes JobManager/JobStore
admission or submits a real job.
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import importlib.util
import json
import os
import stat
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path
from types import MappingProxyType, SimpleNamespace

import pytest

from compute_mcp import jobs as jobs_module
from compute_mcp import slurm_draft as draft_module
from compute_mcp.config import ConfigError, load_config, parse_config
from compute_mcp.jobs import JobStore, RateLimiter
from compute_mcp.slurm_draft import (
    InstallerError,
    SlurmDraftService,
    _render_generic_toml,
    _sha256_text,
    installer_apply,
    installer_preview,
    validate_sbatch_test_request,
)
from compute_mcp.slurm_policy import (
    PlanInput,
    PolicyError,
    TestPolicy as SlurmTestPolicy,
    build_policy_snapshot,
    resolve_effective_plan,
)
from fakes.slurm_ops import FakeClock, RecordingSlurmHelper

OBSERVED = "2023-11-14T22:13:20Z"
PIN_A = "SHA256:" + "A" * 43
PIN_B = "SHA256:" + "B" * 43
PIN_C = "SHA256:" + "C" * 43
PIN_D = "SHA256:" + "D" * 43
IMAGE_DIGEST = "sha256:" + "0123456789abcdef" * 4
CLEAN_IMAGE = "/scratch/operator/prepared/benchmark.sif"
STORAGE_ROOT = "/scratch/operator/computemcp"
HOME_BASE = "/scratch/operator/homes"
CLIENT_KEY_PATH = "/home/operator/.ssh/computemcp"
KNOWN_HOSTS_PATH = "/home/operator/.ssh/known_hosts_path"


def base_v2_raw() -> dict:
    return copy.deepcopy(
        {
            "config-version": 2,
            "resource_pools": {
                "rosi-site": {
                    "max-active-jobs": 8,
                    "max-total-nodes": 8,
                    "max-total-gpus": 32,
                    "max-total-cpus": 768,
                    "max-total-memory": "8192000M",
                    "max-submissions-per-minute": 10,
                    "max-inspections-per-minute": 120,
                    "max-tests-per-minute": 4,
                }
            },
            "targets": {
                "rosi": {
                    "ssh_targets": ["rosi"],
                    "user": "site-login",
                    "container_user": "ubuntu",
                    "client_key": CLIENT_KEY_PATH,
                    "known_hosts": KNOWN_HOSTS_PATH,
                    "route_host_key_sha256": PIN_D,
                    "host_key_check": "on",
                    "job_transport": "mux",
                    "home_base": HOME_BASE,
                    "root_mode": "fakeroot",
                    "bundle": {
                        "source": "computemcp-container",
                        "provision-env": ["module load apptainer"],
                    },
                    "container": {
                        "runtime": "apptainer",
                        "storage-root": STORAGE_ROOT,
                        "image": "docker://ubuntu:24.04",
                        "gpus": ["nvidia"],
                        "build-location": "login",
                    },
                    "allocation": {
                        "single-node": "gpu-proportional",
                        "multi-node": "full",
                        "max-nodes": 2,
                    },
                    "slurm": {
                        "resource-pool": "rosi-site",
                        "default-queue": "q-v100",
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
                        "sbatch": {
                            "ntasks-per-node": 1,
                            "mapping": {
                                "nodes": "nodes",
                                "gpus-per-node": "gres",
                                "cpus-per-node": "cpus-per-task",
                                "memory-per-node": "mem",
                                "exclusive": "exclusive",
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
                    "environments": {
                        "development": {
                            "image": "docker://ubuntu:24.04",
                            "gpus": ["nvidia"],
                            "container_user": "developer",
                            "build-location": "login",
                        }
                    },
                    "queues": {
                        "q-v100": {
                            "partition": "gpu-v100-int",
                            "account": "project123",
                            "qos": "normal",
                            "default-environment": "development",
                            "default-time": "01:00:00",
                            "limits": {
                                "nodes": 2,
                                "time": "12:00:00",
                                "gpus-per-node": 4,
                                "cpus-per-node": 48,
                                "mem-per-node": "300000M",
                            },
                            "node": {
                                "cpus": 48,
                                "gpus": 4,
                                "memory": "300000M",
                            },
                            "provision-env": {
                                "login": ["module load apptainer"],
                                "compute": [
                                    "module load apptainer",
                                    "module load openmpi/4.1",
                                ],
                            },
                            "test": {
                                "pairs": [
                                    {"account": "project123", "qos": "normal"}
                                ],
                                "max-nodes": 1,
                                "max-gpus-per-node": 2,
                                "max-cpus-per-node": 24,
                                "max-mem-per-node": "150000M",
                                "max-time": "02:00:00",
                                "max-attempts-per-draft": 5,
                                "min-interval-seconds": 0,
                            },
                            "environments": {
                                "development": {
                                    "architecture": "x86_64",
                                    "root_mode": "fakeroot",
                                    "host_key_sha256": PIN_A,
                                    "gpus-per-node": 1,
                                    "walltime": "02:00:00",
                                },
                                "benchmark": {
                                    "architecture": "x86_64",
                                    "container_user": "runner",
                                    "root_mode": "clean",
                                    "clean-image": CLEAN_IMAGE,
                                    "image-digest": IMAGE_DIGEST,
                                    "host_key_sha256": PIN_B,
                                    "gpus-per-node": 4,
                                    "walltime": "06:00:00",
                                },
                            },
                        },
                        "q-h100": {
                            "partition": "gpu-h100",
                            "account": "project123",
                            "qos": "normal",
                            "default-environment": "development",
                            "default-time": "00:30:00",
                            "limits": {
                                "nodes": 1,
                                "time": "04:00:00",
                                "gpus-per-node": 8,
                                "cpus-per-node": 128,
                                "mem-per-node": "1024000M",
                            },
                            "node": {
                                "cpus": 128,
                                "gpus": 8,
                                "memory": "1024000M",
                            },
                            "environments": {
                                "development": {
                                    "architecture": "x86_64",
                                    "build-location": "compute",
                                    "host_key_sha256": PIN_C,
                                    "gpus-per-node": 2,
                                    "walltime": "01:00:00",
                                }
                            },
                        },
                        "cpu-new": {},
                        "next": {
                            "partition": "gpu-next",
                            "test": {
                                "pairs": [
                                    {"account": "project123", "qos": "normal"}
                                ],
                                "max-nodes": 1,
                                "max-gpus-per-node": 1,
                                "max-cpus-per-node": 16,
                                "max-mem-per-node": "64000M",
                                "max-time": "00:10:00",
                                "max-attempts-per-draft": 5,
                                "min-interval-seconds": 0,
                            },
                        },
                    },
                }
            },
            "clients": {
                "alpaka": {
                    "token": "tok-alpaka",
                    "label": "Alpaka development",
                    "access": {
                        "rosi": {
                            "max-jobs": 2,
                            "queues": {
                                "q-v100": {
                                    "environments": [
                                        "development",
                                        "benchmark",
                                    ],
                                    "max-jobs": 2,
                                    "test": True,
                                },
                                "q-h100": {
                                    "environments": ["development"],
                                    "max-jobs": 1,
                                },
                                "cpu-new": {},
                                "next": {
                                    "test": True,
                                    "associations": True,
                                },
                            },
                        }
                    },
                },
                "restricted": {
                    "token": "tok-restricted",
                    "label": "Development only",
                    "access": {
                        "rosi": {
                            "max-jobs": 1,
                            "queues": {
                                "q-v100": {
                                    "environments": ["development"],
                                    "max-jobs": 1,
                                }
                            },
                        }
                    },
                },
                "cpuonly": {
                    "token": "tok-cpuonly",
                    "access": {
                        "rosi": {
                            "max-jobs": 1,
                            "queues": {"cpu-new": {}},
                        }
                    },
                },
                "stubtest": {
                    "token": "tok-stubtest",
                    "access": {
                        "rosi": {
                            "max-jobs": 1,
                            "queues": {"cpu-new": {}, "next": {"test": True}},
                        }
                    },
                },
                "outsider": {"token": "tok-outsider", "access": {}},
            },
        }
    )


def node_record(partition, node="n1", *, cpus=48, memory_mib=300000, gpus=0):
    return {
        "partition": partition,
        "node": node,
        "state": "idle",
        "state_flags": [],
        "unavailable": False,
        "cpus": cpus,
        "memory_mib": memory_mib,
        "gres": f"gpu:a100:{gpus}" if gpus else "",
        "gpus": [{"type": "a100", "count": gpus}] if gpus else [],
        "gpu_count": gpus,
        "features": ["gpu"] if gpus else [],
        "partition_state": "up",
        "partition_unavailable": False,
        "partition_time_limit_minutes": 60,
        "partition_time_limit_unlimited": False,
        "partition_node_count": 1,
    }


PARTITION_NODES = {
    "gpu-v100-int": dict(cpus=48, memory_mib=300000, gpus=4),
    "gpu-h100": dict(cpus=128, memory_mib=1024000, gpus=8),
    "gpu-next": dict(cpus=48, memory_mib=300000, gpus=1),
    "cpu-new": dict(cpus=48, memory_mib=300000, gpus=0),
}


def result(records=(), *, status="ok", code="ok"):
    return SimpleNamespace(
        status=status,
        code=code,
        records=tuple(records),
        observed_at=OBSERVED,
        parser_version="stub-v2",
        remote_cost=1,
    )


def request_factory(*, request_id, op, kind, filters, timeout_s, max_output_bytes):
    return SimpleNamespace(
        request_id=request_id,
        op=op,
        kind=kind,
        filters=SimpleNamespace(**filters),
        timeout_s=timeout_s,
        max_output_bytes=max_output_bytes,
    )


class StubTransport:
    def __init__(self, *, handler=None, helper=None, capabilities=None):
        self.handler = handler
        self.helper = helper
        self.capabilities_override = capabilities
        self.inspect_calls = []
        self.test_calls = []

    async def inspect(self, target, request):
        self.inspect_calls.append(SimpleNamespace(target=target, request=request))
        if self.handler is not None:
            outcome = self.handler(target, request)
            if asyncio.iscoroutine(outcome):
                outcome = await outcome
        else:
            outcome = result([])
        kind = getattr(request, "kind", None)
        if (
            isinstance(outcome, SimpleNamespace)
            and getattr(outcome, "parser_version", None) == "stub-v2"
        ):
            parser = {
                "partitions": "sinfo-delimited-v2",
                "discover_partitions": "sinfo-delimited-v2",
                "nodes": "nodes-delimited-v1",
                "jobs": "squeue-delimited-v4",
                "diagnose": "squeue-delimited-v4",
                "accounting": "sacct-delimited-v4",
                "own_associations": "sacctmgr-delimited-v1",
            }.get(kind)
            if parser is not None:
                outcome.parser_version = parser
        if kind == "accounting" and isinstance(outcome, SimpleNamespace):
            outcome.sacct_field_variant = (
                "timed_out"
                if any(
                    isinstance(row, dict) and "timed_out" in row
                    for row in (getattr(outcome, "records", None) or ())
                )
                else "base"
            )
        return outcome

    def capabilities(self, target):
        if self.capabilities_override is not None:
            return self.capabilities_override
        return SimpleNamespace(
            operations=frozenset({"INSPECT", "TEST_ONLY"}),
            capabilities=frozenset({"INSPECT", "TEST_ONLY"}),
            inspect_operations=frozenset(
                {
                    "partitions",
                    "jobs",
                    "accounting",
                    "diagnose",
                    "discover_partitions",
                    "own_associations",
                    "nodes",
                }
            ),
            available=True,
            environment_support=True,
            stdout_stderr_separated=True,
            test_only_estimate=True,
            build_manifest_v2=True,
            placement_overrides_v1=True,
            test_only_placement_verify_v1=True,
            renderer_revision="computemcp-slurm-renderer-v3",
            parser_versions={
                "sinfo": "sinfo-delimited-v2",
                "nodes": "nodes-delimited-v1",
                "squeue": "squeue-delimited-v4",
                "sacct": "sacct-delimited-v4",
                "sacctmgr": "sacctmgr-delimited-v1",
                "squeue_binding": "squeue-binding-v4",
                "sacct_binding": "sacct-binding-v4",
                "sbatch": "sbatch-delimited-v1",
            },
        )

    async def test_only(self, target, request):
        self.test_calls.append((target, request))
        constraints = request.constraints
        constraint_payload = {
            "account": constraints.account,
            "partition": constraints.partition,
            "qos": constraints.qos,
            "time_minutes": constraints.time_minutes,
            "nodes": constraints.nodes,
            "gpus_per_node": constraints.gpus_per_node,
            "cpus_per_node": constraints.cpus_per_node,
            "mem_mib_per_node": constraints.mem_mib_per_node,
            "use_site_account": constraints.use_site_account,
            "use_site_qos": constraints.use_site_qos,
        }
        for placement_key in (
            "constraint",
            "exclude",
            "nodelist",
            "srun_constraint",
        ):
            placement_value = getattr(constraints, placement_key, None)
            if placement_value is not None:
                constraint_payload[placement_key] = placement_value
        payload = {
            "protocol_version": 1,
            "request_id": request.request_id,
            "op": "TEST_ONLY",
            "plan_digest": request.plan_digest,
            "renderer_revision": request.renderer_revision,
            "sbatch_argv": list(request.sbatch_argv),
            "sbatch_script": "",
            "constraints": constraint_payload,
            "settings": dict(
                request.settings
                if request.settings is not None
                else {"COMPUTEMCP_SRUN_ARGS": ""}
            ),
        }
        response = self.helper.handle_json(payload)
        return SimpleNamespace(
            status=response.get("status"),
            code=response.get("code", ""),
            records=tuple(response.get("records") or ()),
            observed_at=response.get("observed_at"),
            parser_version=response.get("parser_version", ""),
            remote_cost=response.get("remote_cost", 0),
        )


def helper_passed(helper: RecordingSlurmHelper):
    helper.set_result(
        "TEST_ONLY",
        status="ok",
        code="test_passed",
        records=[
            {
                "submitted": False,
                "test_only": True,
                "exit_status": 0,
                "diagnostics": [],
            }
        ],
    )


@pytest.fixture(autouse=True)
def forbid_job_manager(monkeypatch):
    def boom(*_args, **_kwargs):
        raise AssertionError("JobManager/JobStore admission must not be called")

    monkeypatch.setattr(jobs_module.JobManager, "submit", boom)
    monkeypatch.setattr(jobs_module.JobManager, "submit_managed", boom)
    monkeypatch.setattr(jobs_module.JobStore, "reserve_intent", boom)
    monkeypatch.setattr(jobs_module.JobStore, "authorize_dispatch", boom)


def assert_no_job_records(store: JobStore) -> None:
    if store.jobs_dir.exists():
        assert not any(
            p.name.startswith("job-") for p in store.jobs_dir.iterdir()
        )


def make_v2_env(tmp_path, *, raw=None, handler=None, capabilities=None):
    raw = copy.deepcopy(raw if raw is not None else base_v2_raw())
    cfg = parse_config(raw)
    snapshot = cfg.policy_snapshot
    assert snapshot is not None
    store = JobStore(tmp_path / "state")
    limiter = RateLimiter(tmp_path / "state", snapshot)
    clock = FakeClock()
    helper = RecordingSlurmHelper(clock=clock)
    helper_passed(helper)

    def default_handler(target, request):
        if handler is not None:
            return handler(target, request)
        partition = request.filters.partition
        if request.kind == "discover_partitions":
            if partition in PARTITION_NODES:
                return result([node_record(partition, **PARTITION_NODES[partition])])
            return result([])
        if request.kind == "own_associations":
            return result([])
        return result([])

    transport = StubTransport(
        handler=default_handler, helper=helper, capabilities=capabilities
    )
    service = SlurmDraftService(
        transport=transport,
        job_store=store,
        rate_limiter=limiter,
        request_factory=request_factory,
        state_root=tmp_path / "state",
        clock=clock.now,
    )
    return SimpleNamespace(
        raw=raw,
        cfg=cfg,
        snapshot=snapshot,
        store=store,
        limiter=limiter,
        clock=clock,
        helper=helper,
        transport=transport,
        service=service,
    )


def validate_merged_artifact(tmp_path, raw_base, fragment, acl_patch, new_target):
    parsed_fragment = tomllib.loads(fragment)
    assert "config-version" not in parsed_fragment
    assert "clients" not in parsed_fragment
    assert new_target in parsed_fragment["targets"]
    parsed_acl = tomllib.loads(acl_patch)
    assert "targets" not in parsed_acl
    merged = copy.deepcopy(raw_base)
    merged["targets"].update(copy.deepcopy(parsed_fragment["targets"]))
    if "resource_pools" in parsed_fragment:
        merged.setdefault("resource_pools", {}).update(
            copy.deepcopy(parsed_fragment["resource_pools"])
        )
    for client_id, table in (parsed_acl.get("clients") or {}).items():
        entry = merged["clients"].setdefault(
            client_id, {"token": f"tok-synthetic-{client_id}", "access": {}}
        )
        entry.setdefault("access", {}).update(copy.deepcopy(table.get("access", {})))
    if "drafts" in parsed_acl:
        merged["drafts"] = parsed_acl["drafts"]
    root = tmp_path / "merged-config"
    root.mkdir(parents=True, exist_ok=True)
    config_path = root / "config.toml"
    config_path.write_text(_render_generic_toml(merged), encoding="utf-8")
    config_path.chmod(0o600)
    return load_config(config_path)


def replace_next_stub_test(snapshot, *, pairs):
    config = snapshot.config
    target = config.targets["rosi"]
    policy = target.slurm_policy
    stub = policy.queues["next"]
    old_test = stub.test
    new_test = SlurmTestPolicy(
        partition=old_test.partition,
        accounts=None,
        qos=None,
        pairs=pairs,
        max_nodes=old_test.max_nodes,
        max_gpus_per_node=old_test.max_gpus_per_node,
        max_cpus_per_node=old_test.max_cpus_per_node,
        max_mem_mib_per_node=old_test.max_mem_mib_per_node,
        max_time_minutes=old_test.max_time_minutes,
        max_attempts_per_draft=old_test.max_attempts_per_draft,
        min_interval_seconds=old_test.min_interval_seconds,
    )
    new_stub = dataclasses.replace(stub, test=new_test)
    new_policy = dataclasses.replace(
        policy, queues=MappingProxyType({**policy.queues, "next": new_stub})
    )
    new_target = dataclasses.replace(target, slurm_policy=new_policy)
    new_config = dataclasses.replace(
        config,
        targets={**config.targets, "rosi": new_target},
        policy_snapshot=None,
    )
    return build_policy_snapshot(new_config)


def raw_without_hooks() -> dict:
    raw = base_v2_raw()
    raw["targets"]["rosi"]["bundle"].pop("provision-env", None)
    raw["targets"]["rosi"]["queues"]["q-v100"].pop("provision-env", None)
    return raw


def raw_with_next_runnable() -> dict:
    raw = base_v2_raw()
    raw["targets"]["rosi"]["queues"]["next"] = {
        "partition": "gpu-next",
        "account": "project123",
        "qos": "normal",
        "default-environment": "runtime",
        "default-time": "00:10:00",
        "limits": {
            "nodes": 1,
            "time": "00:10:00",
            "gpus-per-node": 1,
            "cpus-per-node": 16,
            "mem-per-node": "64000M",
        },
        "node": {"cpus": 16, "gpus": 1, "memory": "64000M"},
        "test": {
            "pairs": [{"account": "project123", "qos": "normal"}],
            "max-nodes": 1,
            "max-gpus-per-node": 1,
            "max-cpus-per-node": 16,
            "max-mem-per-node": "64000M",
            "max-time": "00:10:00",
            "max-attempts-per-draft": 5,
            "min-interval-seconds": 0,
        },
        "environments": {
            "runtime": {"gpus-per-node": 1, "walltime": "00:10:00"}
        },
    }
    return raw


# ---------------------------------------------------------------------------
# Stub drafts, pending trust and discovery
# ---------------------------------------------------------------------------


async def test_stub_draft_canonical_local_config_pending_trust_no_install_or_grant(tmp_path):
    env = make_v2_env(tmp_path)
    revision_before = env.snapshot.revision
    draft = await env.service.create(
        env.snapshot, "alpaka", "rosi", "next", "rosi-next", now=env.clock.now()
    )
    assert draft.status == "incomplete"
    assert "stub_partition_not_runnable" in draft.unresolved
    assert "provision_env_omitted" in draft.unresolved
    artifacts = draft.artifacts
    assert artifacts.trust_status == "pending"
    assert artifacts.installer is None
    assert "trust_status: pending" in artifacts.report
    assert "pending trust" in artifacts.report.lower()

    fragment = artifacts.toml_fragment
    assert "config-version" not in fragment
    parsed = tomllib.loads(fragment)
    target = parsed["targets"]["rosi-next"]
    assert "queues" in target
    assert "slurm.queues" not in target.get("slurm", {})
    queue = target["queues"]["next"]
    assert queue["partition"] == "gpu-next"
    assert queue["default-environment"] == "default"
    assert "default" in queue["environments"]
    assert "default" in target["environments"]
    assert "image" in target["environments"]["default"]
    assert target["slurm"]["inspect"]["fields"] == [
        "gpu-types",
        "node-shapes",
        "own-associations",
        "partition-limits",
    ]
    assert queue["test"]["pairs"] == [
        {"account": "project123", "qos": "normal"}
    ]
    # Stub bounds come from the queue test policy / observed shape, never T.node.
    assert queue["node"] == {"cpus": 16, "gpus": 1, "memory": "64000M"}
    assert queue["limits"]["cpus-per-node"] == 16
    assert queue["limits"]["gpus-per-node"] == 1
    assert queue["limits"]["nodes"] == 1
    assert "max-cpus-per-node" not in queue
    assert "host_key_sha256" not in queue["environments"]["default"]
    assert "clients" not in parsed

    acl = artifacts.acl_patch
    parsed_acl = tomllib.loads(acl)
    access = parsed_acl["clients"]["alpaka"]["access"]["rosi-next"]
    assert access["max-jobs"] == 0
    assert access["queues"]["next"] == {}
    for legacy_key in (
        "allowed_queues",
        "queue_limits",
        "slurm_discovery",
        "slurm_tests",
        "targets",
        "job_limits",
    ):
        assert legacy_key not in acl
    assert "shared-use" not in acl and "shared-create" not in acl

    public_blob = "\n".join(
        [
            artifacts.toml_fragment,
            artifacts.acl_patch,
            artifacts.report,
            artifacts.installer or "",
        ]
    )
    for secret in (
        PIN_A,
        PIN_B,
        PIN_C,
        PIN_D,
        CLEAN_IMAGE,
        STORAGE_ROOT,
        HOME_BASE,
        CLIENT_KEY_PATH,
        KNOWN_HOSTS_PATH,
        "module load apptainer",
        "module load openmpi/4.1",
    ):
        assert secret not in public_blob
    assert not any(
        line.lstrip().startswith("host_key_sha256 =")
        for line in fragment.splitlines()
    )

    full = env.service.render_installer_artifacts(
        draft, redact=False, principal="alpaka", snapshot=env.snapshot, now=env.clock.now()
    )
    assert full.trust_status == "pending"
    assert full.redaction_markers == ()
    assert full.installer is None
    assert not any(
        line.lstrip().startswith("host_key_sha256 =")
        for line in full.toml_fragment.splitlines()
    )
    assert "module load apptainer" not in full.toml_fragment
    assert "provision_env_omitted" in full.report

    cfg = validate_merged_artifact(
        tmp_path, env.raw, artifacts.toml_fragment, artifacts.acl_patch, "rosi-next"
    )
    assert "rosi-next" in cfg.targets
    assert cfg.policy_snapshot.config_version == 2

    validation = await env.service.validate_offline(
        draft, principal="alpaka", snapshot=env.snapshot, now=env.clock.now()
    )
    assert validation["syntax_ok"] is True
    assert validation["plan_valid"] is True

    # Test-only probe on the pending stub draft round-trips to the tested digest.
    tested = await env.service.test_draft(
        env.snapshot,
        "alpaka",
        "rosi",
        draft.draft_id,
        1,
        now=env.clock.now() + 20,
    )
    assert tested.status == "passed"
    assert tested.submitted is False
    assert tested.resources_allocated is False
    assert tested.authorization_guaranteed is False
    assert env.helper.test_only_requests == 1
    assert env.helper.submission_requests == 0
    assert env.helper.real_submissions == 0
    validation2 = await env.service.validate_offline(
        draft, principal="alpaka", snapshot=env.snapshot, now=env.clock.now() + 20
    )
    assert validation2["tested_match"] is True
    assert validation2["toml_round_trip"] is True
    assert validation2["plan_digest"] == tested.plan_digest
    # Discovery + test-only only: no submission, no job record, no config mutation.
    assert env.snapshot.revision == revision_before
    assert "rosi-next" not in env.snapshot.config.targets
    assert all(
        call.request.kind in ("discover_partitions", "own_associations")
        for call in env.transport.inspect_calls
    )
    assert_no_job_records(env.store)
    assert "alpaka" not in env.cfg.targets.get("rosi-next", {})


async def test_tunnel_draft_preserves_custom_remote_host_and_port(tmp_path):
    raw = base_v2_raw()
    raw["targets"]["rosi"]["remote_host"] = "10.0.0.9"
    raw["targets"]["rosi"]["remote_port"] = 2223
    raw["targets"]["rosi"]["proxy_jump"] = "jump"
    env = make_v2_env(tmp_path, raw=raw)

    draft = await env.service.create(
        env.snapshot, "alpaka", "rosi", "next", "rosi-tunnel", now=env.clock.now()
    )
    parsed = tomllib.loads(draft.artifacts.toml_fragment)
    target = parsed["targets"]["rosi-tunnel"]
    assert target["ssh_targets"] == ["rosi"]
    assert target["proxy_jump"] == "jump"
    assert target["remote_host"] == "10.0.0.9"
    assert target["remote_port"] == 2223

    cfg = validate_merged_artifact(
        tmp_path,
        env.raw,
        draft.artifacts.toml_fragment,
        draft.artifacts.acl_patch,
        "rosi-tunnel",
    )
    transport = cfg.targets["rosi-tunnel"].transport
    assert transport.kind == "tunnel"
    assert transport.ssh_targets == ("rosi",)
    assert transport.proxy_jump == "jump"
    assert transport.remote_host == "10.0.0.9"
    assert transport.remote_port == 2223


@pytest.mark.parametrize(
    ("ntasks_per_node", "expect_default_cpus"),
    [(1, True), (2, False)],
)
async def test_v2_draft_default_cpus_mapping_follows_task_layout(
    tmp_path, ntasks_per_node, expect_default_cpus
):
    raw = raw_without_hooks()
    # The sbatch stage exercises the canonical environment default plan, which
    # requires a compatible CPU layout; multi-task coverage applies to srun.
    stages = ("sbatch", "srun") if expect_default_cpus else ("srun",)
    for stage_name in stages:
        stage = raw["targets"]["rosi"]["slurm"][stage_name]
        stage["ntasks-per-node"] = ntasks_per_node
        stage["mapping"].pop("cpus-per-node", None)
    env = make_v2_env(tmp_path / "env", raw=raw)
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-v100",
        association={"account": "project123", "qos": "normal"},
        association_confirmed=True,
        now=env.clock.now(),
    )
    parsed = tomllib.loads(draft.artifacts.toml_fragment)
    target = parsed["targets"]["rosi-v100"]
    for stage_name in stages:
        stage = target["slurm"][stage_name]
        assert stage["ntasks-per-node"] == ntasks_per_node
        if expect_default_cpus:
            assert stage["mapping"]["cpus-per-node"] == "cpus-per-task"
        else:
            assert "cpus-per-node" not in stage["mapping"]
    if not expect_default_cpus:
        # User-provided mappings are preserved unchanged.
        assert target["slurm"]["sbatch"]["mapping"]["cpus-per-node"] == (
            "cpus-per-task"
        )

    cfg = validate_merged_artifact(
        tmp_path,
        raw,
        draft.artifacts.toml_fragment,
        draft.artifacts.acl_patch,
        "rosi-v100",
    )
    assert "rosi-v100" in cfg.targets
    validation = await env.service.validate_offline(
        draft, principal="alpaka", snapshot=env.snapshot, now=env.clock.now()
    )
    assert validation["syntax_ok"] is True
    assert validation["plan_valid"] is True


@pytest.mark.parametrize(
    ("ntasks", "max_nodes", "expect_default_cpus"),
    [(1, 1, True), (1, 2, False), (2, 2, False)],
)
async def test_v2_draft_default_cpus_mapping_follows_total_ntasks_layout(
    tmp_path, ntasks, max_nodes, expect_default_cpus
):
    raw = raw_without_hooks()
    raw["targets"]["rosi"]["queues"]["q-v100"]["test"]["max-nodes"] = max_nodes
    srun = raw["targets"]["rosi"]["slurm"]["srun"]
    srun.pop("ntasks-per-node", None)
    srun["ntasks"] = ntasks
    srun["mapping"].pop("cpus-per-node", None)
    env = make_v2_env(tmp_path / "env", raw=raw)
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-v100",
        association={"account": "project123", "qos": "normal"},
        association_confirmed=True,
        now=env.clock.now(),
    )
    parsed = tomllib.loads(draft.artifacts.toml_fragment)
    srun_stage = parsed["targets"]["rosi-v100"]["slurm"]["srun"]
    assert srun_stage["ntasks"] == ntasks
    if expect_default_cpus:
        assert srun_stage["mapping"]["cpus-per-node"] == "cpus-per-task"
    else:
        assert "cpus-per-node" not in srun_stage["mapping"]

    cfg = validate_merged_artifact(
        tmp_path,
        raw,
        draft.artifacts.toml_fragment,
        draft.artifacts.acl_patch,
        "rosi-v100",
    )
    assert "rosi-v100" in cfg.targets
    validation = await env.service.validate_offline(
        draft, principal="alpaka", snapshot=env.snapshot, now=env.clock.now()
    )
    assert validation["syntax_ok"] is True
    assert validation["plan_valid"] is True


def test_draft_cpus_default_omits_stripped_manual_nodes_total_ntasks():
    cleaned = draft_module._clean_stage_options({"ntasks": 2, "nodes": 2})
    assert cleaned == {"ntasks": 2}
    assert not draft_module._default_cpus_mapping_allowed(
        cleaned, planned_node_counts=(1,)
    )


# ---------------------------------------------------------------------------
# Empty stubs and environment selection
# ---------------------------------------------------------------------------


async def test_empty_stubs_two_empty_entries_distinct_and_guesses_fail_closed(tmp_path):
    env = make_v2_env(tmp_path)
    calls_before = len(env.transport.inspect_calls)

    # Client cpuonly has the empty queue entry; target cpu-new is an empty stub.
    draft = await env.service.create(
        env.snapshot, "cpuonly", "rosi", "cpu-new", "rosi-cpu", now=env.clock.now()
    )
    assert draft.status == "incomplete"
    assert "stub_partition_not_runnable" in draft.unresolved
    assert draft.artifacts.trust_status == "pending"
    assert draft.artifacts.installer is None
    assert "[clients.cpuonly.access.rosi-cpu]" in draft.artifacts.acl_patch
    assert "max-jobs = 0" in draft.artifacts.acl_patch
    parsed = tomllib.loads(draft.artifacts.toml_fragment)
    target = parsed["targets"]["rosi-cpu"]
    assert target["queues"]["cpu-new"]["partition"] == "cpu-new"
    assert target["queues"]["cpu-new"]["node"]["gpus"] == 0
    assert target["environments"]["default"]["gpus"] == []
    assert target["queues"]["cpu-new"]["environments"]["default"]["gpus"] == []
    assert "test" not in target["queues"]["cpu-new"]
    validate_merged_artifact(
        tmp_path, env.raw, draft.artifacts.toml_fragment, draft.artifacts.acl_patch, "rosi-cpu"
    )

    # Two empty entries are distinct: alpaka also has an empty entry and can
    # draft independently; neither entry grants submission or test.
    draft_alpaka = await env.service.create(
        env.snapshot, "alpaka", "rosi", "cpu-new", "rosi-cpu-a", now=env.clock.now()
    )
    assert draft_alpaka.status == "incomplete"
    assert draft_alpaka.artifacts.installer is None
    assert "max-jobs = 0" in draft_alpaka.artifacts.acl_patch

    # Without a matching client queue entry the stub is hidden (identical to
    # an absent partition), and a target without access is denied without RPC.
    calls_now = len(env.transport.inspect_calls)
    with pytest.raises(PolicyError) as hidden:
        await env.service.create(
            env.snapshot, "restricted", "rosi", "cpu-new", "r-cpu", now=env.clock.now()
        )
    with pytest.raises(PolicyError) as absent:
        await env.service.create(
            env.snapshot, "restricted", "rosi", "cpu-missing", "r-missing", now=env.clock.now()
        )
    assert hidden.value.code == absent.value.code == "not_found"
    assert hidden.value.safe_message == absent.value.safe_message
    with pytest.raises(PolicyError) as no_target:
        await env.service.create(
            env.snapshot, "outsider", "rosi", "cpu-new", "o-cpu", now=env.clock.now()
        )
    assert no_target.value.code == "operation_denied"
    assert len(env.transport.inspect_calls) == calls_now

    # Guessed logical alias / physical partition / hidden default all fail closed.
    for principal, selector in (
        ("cpuonly", "gpu-next"),
        ("restricted", "gpu-next"),
        ("cpuonly", "gpu-v100-int"),
        ("stubtest", "cpu-new-guess"),
    ):
        with pytest.raises(PolicyError) as denied:
            await env.service.create(
                env.snapshot, principal, "rosi", selector, f"guess-{principal}", now=env.clock.now()
            )
        assert denied.value.code in ("not_found", "operation_denied")
    assert len(env.transport.inspect_calls) == calls_now

    # Stub test attempts and environment selections fail closed before any RPC.
    test_calls_before = env.helper.test_only_requests
    with pytest.raises(PolicyError) as cpu_test:
        await env.service.test_queue(
            env.snapshot, "cpuonly", "rosi", "cpu-new", now=env.clock.now()
        )
    assert cpu_test.value.code in ("operation_denied", "invalid_request")
    with pytest.raises(PolicyError) as stub_env:
        await env.service.test_queue(
            env.snapshot, "stubtest", "rosi", "next", environment="default", now=env.clock.now()
        )
    assert stub_env.value.code in ("plan_invalid", "invalid_request", "operation_denied")
    with pytest.raises(PolicyError) as hidden_test:
        await env.service.test_queue(
            env.snapshot, "restricted", "rosi", "next", now=env.clock.now()
        )
    assert hidden_test.value.code == "not_found"
    assert env.helper.test_only_requests == test_calls_before
    with pytest.raises(PolicyError) as mixed:
        validate_sbatch_test_request(
            {
                "draft_id": "draft-" + "a" * 24,
                "revision": 1,
                "queue": "next",
            }
        )
    assert mixed.value.code == "invalid_request"
    with pytest.raises(PolicyError) as wildcard:
        validate_sbatch_test_request({"queue": "next", "environment": "*"})
    assert wildcard.value.code == "invalid_request"
    assert env.helper.real_submissions == 0
    assert env.helper.submission_requests == 0
    assert_no_job_records(env.store)


async def test_zero_gpu_override_direct_cpu_only_test_and_gpu_rejection(tmp_path):
    parsed = validate_sbatch_test_request(
        {"queue": "q-v100", "overrides": {"gpus-per-node": 0}}
    )
    assert parsed["overrides"] == {"gpus-per-node": 0}
    for bad in (
        {"gpus-per-node": -1},
        {"gpus-per-node": True},
        {"nodes": 0},
        {"cpus-per-node": 0},
    ):
        with pytest.raises(PolicyError) as excinfo:
            validate_sbatch_test_request({"queue": "q-v100", "overrides": bad})
        assert excinfo.value.code == "invalid_request"

    cpu_raw = base_v2_raw()
    queue = cpu_raw["targets"]["rosi"]["queues"]["q-v100"]
    queue["node"] = {"cpus": 48, "gpus": 0, "memory": "300000M"}
    queue["limits"].update(
        {
            "gpus-per-node": 0,
            "cpus-per-node": 48,
            "mem-per-node": "300000M",
        }
    )
    queue["allocation"] = {
        "single-node": "cpu-proportional",
        "multi-node": "full",
        "max-nodes": 2,
    }
    for env_table in queue["environments"].values():
        env_table.pop("gpus-per-node", None)
        env_table["gpus"] = []
        env_table["cpus-per-node"] = 16
        env_table["mem-per-node"] = "75000M"
        env_table["walltime"] = "00:20:00"
    env = make_v2_env(tmp_path / "cpu", raw=cpu_raw)
    passed = await env.service.test_queue(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        environment="development",
        overrides={"gpus-per-node": 0},
        now=env.clock.now(),
    )
    assert passed.status == "passed"
    assert passed.submitted is False
    assert env.helper.test_only_requests == 1
    assert env.helper.requests[0]["constraints"]["gpus_per_node"] == 0
    assert env.helper.requests[0]["constraints"]["cpus_per_node"] == 16

    calls_before = env.helper.test_only_requests
    for bad in (
        {"gpus-per-node": -1},
        {"nodes": 0},
        {"cpus-per-node": 0},
    ):
        with pytest.raises(PolicyError):
            await env.service.test_queue(
                env.snapshot,
                "alpaka",
                "rosi",
                "q-v100",
                environment="development",
                overrides=bad,
                now=env.clock.now(),
            )
    assert env.helper.test_only_requests == calls_before

    gpu_env = make_v2_env(tmp_path / "gpu")
    gpu_calls_before = gpu_env.helper.test_only_requests
    with pytest.raises(PolicyError) as gpu_zero:
        await gpu_env.service.test_queue(
            gpu_env.snapshot,
            "alpaka",
            "rosi",
            "q-v100",
            environment="development",
            overrides={"gpus-per-node": 0},
            now=gpu_env.clock.now(),
        )
    assert gpu_zero.value.code == "plan_invalid"
    assert gpu_env.helper.test_only_requests == gpu_calls_before


# ---------------------------------------------------------------------------
# Stub test grants and activation
# ---------------------------------------------------------------------------


async def test_stub_test_grant_only_authorized_test_probe_no_submission(tmp_path):
    env = make_v2_env(tmp_path)
    passed = await env.service.test_queue(
        env.snapshot, "alpaka", "rosi", "next", now=env.clock.now()
    )
    assert passed.status == "passed"
    assert passed.submitted is False
    assert passed.resources_allocated is False
    assert passed.authorization_guaranteed is False
    assert env.helper.test_only_requests == 1
    assert env.helper.submission_requests == 0
    assert env.helper.real_submissions == 0
    request = env.helper.requests[0]
    assert request["op"] == "TEST_ONLY"
    assert "--test-only" in request["sbatch_argv"]
    assert "--parsable" not in request["sbatch_argv"]
    assert request["constraints"] == {
        "account": "project123",
        "partition": "gpu-next",
        "qos": "normal",
        "time_minutes": 10,
        "nodes": 1,
        "gpus_per_node": 1,
        "cpus_per_node": 16,
        "mem_mib_per_node": 64000,
        "use_site_account": False,
        "use_site_qos": False,
    }
    target_cfg = env.snapshot.config.targets["rosi"]
    assert len(env.transport.test_calls) == 1
    _, test_request = env.transport.test_calls[0]
    assert test_request.plan_digest == passed.plan_digest
    assert_no_job_records(env.store)

    # Invalid association pair on creation fails closed before any RPC.
    calls_before = env.helper.test_only_requests
    with pytest.raises(PolicyError) as invalid_pair:
        await env.service.create(
            env.snapshot,
            "alpaka",
            "rosi",
            "next",
            "bad-next",
            association={"account": "project999", "qos": "normal"},
            now=env.clock.now(),
        )
    assert invalid_pair.value.code == "operation_denied"
    assert env.helper.test_only_requests == calls_before

    # Missing test policy pairs are rejected at construction, before any RPC.
    from compute_mcp.config import ConfigError

    with pytest.raises(ConfigError):
        replace_next_stub_test(env.snapshot, pairs=())
    assert env.helper.test_only_requests == calls_before

    # A narrowed association invalidates a prior draft and denies the probe.
    draft = await env.service.create(
        env.snapshot, "alpaka", "rosi", "next", "rosi-next", now=env.clock.now() + 40
    )
    passed_draft = await env.service.test_draft(
        env.snapshot, "alpaka", "rosi", draft.draft_id, 1, now=env.clock.now() + 60
    )
    assert passed_draft.status == "passed"
    narrowed_snap = replace_next_stub_test(
        env.snapshot, pairs=(("project999", "normal"),)
    )
    calls_now = env.helper.test_only_requests
    with pytest.raises(PolicyError) as revoked_pair:
        await env.service.test_draft(
            narrowed_snap,
            "alpaka",
            "rosi",
            draft.draft_id,
            1,
            now=env.clock.now() + 80,
        )
    assert revoked_pair.value.code in ("operation_denied", "not_found")
    assert env.helper.test_only_requests == calls_now
    assert (
        env.service.get(
            "alpaka", draft.draft_id, 1, now=env.clock.now() + 80
        ).tested_shapes
        == ()
    )

    # Hidden association: restricted lacks the queue entry and is denied before RPC.
    with pytest.raises(PolicyError) as hidden:
        await env.service.test_draft(
            env.snapshot, "restricted", "rosi", draft.draft_id, 1, now=env.clock.now() + 100
        )
    assert hidden.value.code == "not_found"
    assert env.helper.test_only_requests == calls_now
    assert env.helper.real_submissions == 0
    assert env.helper.submission_requests == 0
    assert_no_job_records(env.store)


async def test_promotion_to_runnable_grants_no_submission_and_unsupported_site(tmp_path):
    # Promote the stub queue to a full runnable queue without changing the
    # client's test-only access entry: no submission rights may appear.
    raw = raw_with_next_runnable()
    env = make_v2_env(tmp_path / "runnable", raw=raw)
    assert "next" in env.snapshot.config.targets["rosi"].slurm_policy.queues
    assert (
        "runtime"
        in env.snapshot.config.targets["rosi"].slurm_policy.queues["next"].environments
    )
    access = env.snapshot.config.clients["alpaka"].slurm_policy.access["rosi"].queues["next"]
    assert access.environments == frozenset()

    calls_before = env.helper.test_only_requests
    for mode in ("preview", "submit"):
        with pytest.raises(PolicyError):
            resolve_effective_plan(
                env.snapshot,
                PlanInput(
                    principal="alpaka",
                    target="rosi",
                    kind="private",
                    queue="next",
                ),
                mode=mode,
            )
    # Full-queue test selection also requires a granted environment; unchanged
    # test-only stub access does not grant one.
    with pytest.raises(PolicyError):
        await env.service.test_queue(
            env.snapshot, "alpaka", "rosi", "next", now=env.clock.now()
        )
    assert env.helper.test_only_requests == calls_before

    draft = await env.service.create(
        env.snapshot, "alpaka", "rosi", "next", "rosi-next-full", now=env.clock.now()
    )
    assert "stub_partition_not_runnable" in draft.unresolved or "discovery_only_source" in draft.unresolved
    assert draft.artifacts.installer is None
    assert draft.artifacts.trust_status == "pending"
    assert "max-jobs = 0" in draft.artifacts.acl_patch
    assert "environments" not in draft.artifacts.acl_patch.split("max-jobs = 0", 1)[1]
    assert env.helper.real_submissions == 0
    assert env.helper.submission_requests == 0
    assert_no_job_records(env.store)

    # Unsupported site capabilities fail closed before any RPC / never submit.
    unsupported_env = make_v2_env(
        tmp_path / "unsupported",
        capabilities=SimpleNamespace(
            operations=frozenset({"INSPECT", "TEST_ONLY"}),
            capabilities=frozenset({"INSPECT", "TEST_ONLY"}),
            inspect_operations=frozenset({"partitions"}),
            available=True,
            environment_support=False,
            stdout_stderr_separated=True,
            test_only_estimate=True,
        ),
    )
    before = unsupported_env.helper.test_only_requests
    result = await unsupported_env.service.test_queue(
        unsupported_env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        environment="development",
        now=unsupported_env.clock.now(),
    )
    assert result.status == "unsupported"
    assert result.submitted is False
    assert result.resources_allocated is False
    assert unsupported_env.helper.test_only_requests == before
    assert unsupported_env.helper.real_submissions == 0
    assert unsupported_env.helper.submission_requests == 0
    assert_no_job_records(unsupported_env.store)


# ---------------------------------------------------------------------------
# v2 draft + installer artifacts (trust pending, separate ACL patch)
# ---------------------------------------------------------------------------


async def test_v2_draft_installer_preview_apply_idempotent_rollback_and_trust(tmp_path):
    raw = raw_without_hooks()
    env = make_v2_env(tmp_path / "env", raw=raw)
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-v100",
        association={"account": "project123", "qos": "normal"},
        association_confirmed=True,
        now=env.clock.now(),
    )
    assert draft.status == "incomplete"  # public view redacts protected fields
    assert draft.artifacts.trust_status == "pending"
    assert draft.artifacts.installer is None
    full = env.service.render_installer_artifacts(
        draft, redact=False, principal="alpaka", snapshot=env.snapshot, now=env.clock.now()
    )
    assert full.trust_status == "pending"
    assert full.installer is not None
    assert full.redaction_markers == ()
    assert "config-version" not in full.toml_fragment
    assert "[clients." not in full.toml_fragment
    assert "[clients.alpaka.access.rosi-v100]" in draft.artifacts.acl_patch
    assert "environments = [\"default\"]" in draft.artifacts.acl_patch
    parsed_full = tomllib.loads(full.toml_fragment)
    queue = parsed_full["targets"]["rosi-v100"]["queues"]["q-v100"]
    assert "host_key_sha256" not in queue["environments"]["default"]
    assert "provision-env" not in queue
    assert "provision-env" not in parsed_full["targets"]["rosi-v100"]["bundle"]
    assert "default-environment" in queue

    # Real v2 candidate config accepts fragment + separate ACL patch.
    validate_merged_artifact(
        tmp_path, raw, draft.artifacts.toml_fragment, draft.artifacts.acl_patch, "rosi-v100"
    )

    root_dir = tmp_path / "installer"
    root_dir.mkdir()
    config_path = root_dir / "config.toml"
    config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)
    before_bytes = config_path.read_bytes()
    before_clients = load_config(config_path).clients["alpaka"]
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
    assert any("pending trust" in note for note in preview.notes)
    assert any("ACL patch remains separate" in note for note in preview.notes)
    assert config_path.read_bytes() == before_bytes
    assert not (root_dir / "systems").exists()
    diff = preview.diff
    for secret in (
        PIN_A,
        PIN_B,
        PIN_C,
        PIN_D,
        CLEAN_IMAGE,
        STORAGE_ROOT,
        HOME_BASE,
        CLIENT_KEY_PATH,
        KNOWN_HOSTS_PATH,
    ):
        assert secret not in diff
    assert "SHA256:REDACTED" in diff or "REDACTED" in diff

    # Entry-only version and ACL payloads are rejected in include fragments.
    with pytest.raises(InstallerError) as version_fragment:
        installer_preview(
            config_path,
            "config-version = 2\n" + full.toml_fragment,
            target_name="rosi-v100",
        )
    assert version_fragment.value.code == "invalid_fragment"
    with pytest.raises(InstallerError) as acl_fragment:
        installer_preview(
            config_path,
            full.toml_fragment + "\n[clients.injected]\ntoken = \"x\"\naccess = {}\n",
            target_name="rosi-v100",
        )
    assert acl_fragment.value.code == "acl_not_in_fragment"

    # Redacted public artifact cannot be installed.
    with pytest.raises(InstallerError) as redacted:
        installer_preview(
            config_path,
            draft.artifacts.toml_fragment,
            target_name="rosi-v100",
        )
    assert redacted.value.code == "unresolved_artifact"
    assert config_path.read_bytes() == before_bytes

    # Apply is explicit (confirmation digest + expected revision), idempotent,
    # and never writes ACLs or reloads the gateway.
    confirm = _sha256_text(full.toml_fragment)
    with pytest.raises(InstallerError) as no_confirm:
        installer_apply(
            config_path,
            full.toml_fragment,
            target_name="rosi-v100",
            expected_revision=revision,
        )
    assert no_confirm.value.code == "confirmation_required"
    with pytest.raises(InstallerError) as no_revision:
        installer_apply(
            config_path,
            full.toml_fragment,
            target_name="rosi-v100",
            expected_revision=None,
            confirm_digest=confirm,
        )
    assert no_revision.value.code == "expected_revision_required"
    applied = installer_apply(
        config_path,
        full.toml_fragment,
        target_name="rosi-v100",
        expected_revision=revision,
        confirm_digest=confirm,
    )
    assert applied.status == "installed"
    assert applied.trust_status == "pending"
    destination = root_dir / "systems" / "rosi-v100.toml"
    assert destination.is_file()
    assert stat.S_IMODE(destination.stat().st_mode) == 0o600
    loaded = load_config(config_path)
    assert "rosi-v100" in loaded.targets
    assert loaded.clients["alpaka"].targets == before_clients.targets
    assert loaded.clients["alpaka"].slurm_policy.access == before_clients.slurm_policy.access

    after_bytes = config_path.read_bytes()
    rerun = installer_apply(
        config_path,
        full.toml_fragment,
        target_name="rosi-v100",
        expected_revision=applied.config_revision_after,
        confirm_digest=confirm,
    )
    assert rerun.status == "already_installed"
    assert rerun.changed_files == ()
    assert rerun.trust_status == "pending"
    assert config_path.read_bytes() == after_bytes

    # Symlink destination / conflicting destination rejection.
    conflict_root = tmp_path / "conflict"
    conflict_root.mkdir()
    conflict_config = conflict_root / "config.toml"
    conflict_config.write_text(_render_generic_toml(raw), encoding="utf-8")
    conflict_config.chmod(0o600)
    conflict_revision = str(load_config(conflict_config).policy_snapshot.revision)
    systems = conflict_root / "systems"
    systems.mkdir(mode=0o755)
    existing = systems / "rosi-v100.toml"
    existing.write_text(full.toml_fragment + "# other\n", encoding="utf-8")
    existing.chmod(0o600)
    with pytest.raises(InstallerError) as conflict:
        installer_preview(
            conflict_config, full.toml_fragment, target_name="rosi-v100"
        )
    assert conflict.value.code == "conflict"
    existing.unlink()
    external = conflict_root / "external.toml"
    external.write_text("x", encoding="utf-8")
    existing.symlink_to(external)
    with pytest.raises(InstallerError) as symlink:
        installer_preview(
            conflict_config, full.toml_fragment, target_name="rosi-v100"
        )
    assert symlink.value.code == "symlink_rejected"
    existing.unlink()

    # A v2 fragment carrying an explicit queue-local pin reports enabled trust.
    pinned = full.toml_fragment.replace(
        "[targets.rosi-v100.queues.q-v100.environments.default]\n",
        "[targets.rosi-v100.queues.q-v100.environments.default]\n"
        f'host_key_sha256 = "{PIN_A}"\n',
        1,
    )
    pinned_preview = installer_preview(
        conflict_config,
        pinned,
        target_name="rosi-v100",
        expected_revision=conflict_revision,
    )
    assert pinned_preview.status == "ready"
    assert pinned_preview.trust_status == "enabled"

    # Rollback: injected failure during root include rewrite leaves config and
    # destination unchanged and reports rollback notes.
    rollback_root = tmp_path / "rollback"
    rollback_root.mkdir()
    rollback_config = rollback_root / "config.toml"
    rollback_config.write_text(_render_generic_toml(raw), encoding="utf-8")
    rollback_config.chmod(0o600)
    rollback_bytes = rollback_config.read_bytes()
    rollback_revision = str(load_config(rollback_config).policy_snapshot.revision)
    real_atomic = draft_module._atomic_write_text

    def failing_atomic(path, text, *, mode=0o600, on_replace=None):
        if Path(path) == rollback_config:
            raise OSError("injected write failure")
        return real_atomic(path, text, mode=mode, on_replace=on_replace)

    monkeypatch = pytest.MonkeyPatch()
    monkeypatch.setattr(draft_module, "_atomic_write_text", failing_atomic)
    try:
        with pytest.raises(InstallerError) as failed:
            installer_apply(
                rollback_config,
                full.toml_fragment,
                target_name="rosi-v100",
                expected_revision=rollback_revision,
                confirm_digest=confirm,
            )
    finally:
        monkeypatch.undo()
    assert failed.value.code == "apply_failed"
    assert any("staged fragment removed" in n for n in failed.value.recovery_notes)
    assert rollback_config.read_bytes() == rollback_bytes
    assert not (rollback_root / "systems" / "rosi-v100.toml").exists()

    # Optional staged installer script: preview by default, explicit apply.
    script_root = tmp_path / "script"
    script_root.mkdir()
    script_config = script_root / "config.toml"
    script_config.write_text(_render_generic_toml(raw), encoding="utf-8")
    script_config.chmod(0o600)
    script_before = script_config.read_bytes()
    script = script_root / "configure-rosi-v100.sh"
    script.write_text(full.installer, encoding="utf-8")
    script.chmod(0o700)
    sub_env = {
        **os.environ,
        "COMPUTEMCP_PYTHON": sys.executable,
        "TMPDIR": str(tmp_path),
    }
    preview_run = subprocess.run(
        ["sh", str(script), str(script_config)],
        env=sub_env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert preview_run.returncode == 0, preview_run.stderr
    payload = json.loads(preview_run.stdout)
    assert payload["status"] == "ready"
    assert payload["trust_status"] == "pending"
    assert script_config.read_bytes() == script_before
    assert not (script_root / "systems").exists()
    stale_root = tmp_path / "script-stale"
    stale_root.mkdir()
    stale_config = stale_root / "config.toml"
    changed_raw = copy.deepcopy(raw)
    changed_raw["resource_pools"]["rosi-site"]["max-active-jobs"] = 7
    stale_config.write_text(_render_generic_toml(changed_raw), encoding="utf-8")
    stale_config.chmod(0o600)
    stale_run = subprocess.run(
        ["sh", str(script), str(stale_config)],
        env=sub_env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert stale_run.returncode != 0
    stale_error = json.loads(stale_run.stderr)
    assert stale_error["error"]["code"] == "stale_revision"
    refused = subprocess.run(
        ["sh", str(script), str(script_config), "--apply"],
        env=sub_env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert refused.returncode == 3
    assert "COMPUTEMCP_INSTALL_CONFIRM" in refused.stderr
    applied_run = subprocess.run(
        ["sh", str(script), str(script_config), "--apply"],
        env={**sub_env, "COMPUTEMCP_INSTALL_CONFIRM": confirm},
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert applied_run.returncode == 0, applied_run.stderr
    applied_payload = json.loads(applied_run.stdout)
    assert applied_payload["status"] == "installed"
    assert applied_payload["trust_status"] == "pending"
    assert "rosi-v100" in load_config(script_config).targets


async def test_v2_draft_zero_partition_memory_limit_preview_export_installer(tmp_path):
    raw = raw_without_hooks()
    raw["resource_pools"]["rosi-site"]["partitions"] = {
        "gpu-v100-int": {"max-total-memory": "0"}
    }
    env = make_v2_env(tmp_path / "env", raw=raw)
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-v100",
        association={"account": "project123", "qos": "normal"},
        association_confirmed=True,
        now=env.clock.now(),
    )
    full = env.service.render_installer_artifacts(
        draft,
        redact=False,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now(),
    )
    assert full.installer is not None
    pool_raw = draft_module._resource_pool_to_raw(
        env.snapshot.pools["rosi-site"]
    )
    assert pool_raw["max-total-memory"] == "8192000M"
    assert pool_raw["partitions"]["gpu-v100-int"]["max-total-memory"] == "0"

    validation = await env.service.validate_offline(
        draft,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now(),
    )
    assert validation["syntax_ok"] is True
    assert validation["plan_valid"] is True
    assert validation["issues"] == []

    exported_rev, exported = env.service.export_artifacts(
        draft.draft_id,
        source_target="rosi",
        snapshot=env.snapshot,
        now=env.clock.now(),
    )
    assert exported_rev.revision == 1
    assert exported.toml_fragment == full.toml_fragment

    root_dir = tmp_path / "installer"
    root_dir.mkdir()
    config_path = root_dir / "config.toml"
    config_path.write_text(_render_generic_toml(raw), encoding="utf-8")
    config_path.chmod(0o600)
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
    assert not (root_dir / "systems").exists()


async def test_v2_draft_ignores_partition_caps_on_unused_pool_partitions(tmp_path):
    raw = raw_without_hooks()
    raw["resource_pools"]["rosi-site"]["partitions"] = {
        "gpu-v100-int": {"max-total-memory": "0"},
        "gpu-h100": {"max-total-gpus": 4},
    }
    env = make_v2_env(tmp_path / "env", raw=raw)
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-v100",
        association={"account": "project123", "qos": "normal"},
        association_confirmed=True,
        now=env.clock.now(),
    )
    pool_raw = draft_module._resource_pool_to_raw(
        env.snapshot.pools["rosi-site"]
    )
    assert set(pool_raw["partitions"]) == {"gpu-v100-int", "gpu-h100"}
    full = env.service.render_installer_artifacts(
        draft,
        redact=False,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now(),
    )
    assert "[resource_pools" not in full.toml_fragment
    validation = await env.service.validate_offline(
        draft,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now(),
    )
    assert validation["syntax_ok"] is True
    assert validation["plan_valid"] is True
    assert validation["issues"] == []


async def test_v2_test_only_environment_selector_hidden_env_and_draft_roundtrip(tmp_path):
    env = make_v2_env(tmp_path)
    passed = await env.service.test_queue(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        environment="development",
        now=env.clock.now(),
    )
    assert passed.status == "passed"
    assert passed.submitted is False
    assert env.helper.test_only_requests == 1
    assert env.helper.submission_requests == 0
    assert env.helper.real_submissions == 0
    request = env.helper.requests[0]
    assert request["op"] == "TEST_ONLY"
    assert "--test-only" in request["sbatch_argv"]
    assert "--parsable" not in request["sbatch_argv"]
    assert request["constraints"]["partition"] == "gpu-v100-int"
    assert request["constraints"]["account"] == "project123"
    assert request["constraints"]["qos"] == "normal"
    expected = resolve_effective_plan(
        env.snapshot,
        PlanInput(
            principal="alpaka",
            target="rosi",
            kind="private",
            queue="q-v100",
            environment="development",
        ),
        mode="test",
    )
    assert passed.plan_digest == expected.plan_digest
    assert_no_job_records(env.store)

    # Hidden/unauthorized environment and queue fail closed before any RPC.
    calls_before = env.helper.test_only_requests
    with pytest.raises(PolicyError) as hidden_env:
        await env.service.test_queue(
            env.snapshot,
            "alpaka",
            "rosi",
            "q-v100",
            environment="not-a-real-env",
            now=env.clock.now(),
        )
    assert hidden_env.value.code == "not_found"
    with pytest.raises(PolicyError) as ungranted_env:
        await env.service.test_queue(
            env.snapshot,
            "restricted",
            "rosi",
            "q-v100",
            environment="benchmark",
            now=env.clock.now(),
        )
    assert ungranted_env.value.code in ("not_found", "operation_denied")
    with pytest.raises(PolicyError) as no_test_grant:
        await env.service.test_queue(
            env.snapshot,
            "restricted",
            "rosi",
            "q-v100",
            environment="development",
            now=env.clock.now(),
        )
    assert no_test_grant.value.code == "operation_denied"
    assert env.helper.test_only_requests == calls_before

    # Draft with an explicit granted environment selector and association.
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-v100",
        environment="benchmark",
        association={"account": "project123", "qos": "normal"},
        association_confirmed=True,
        now=env.clock.now(),
    )
    assert "rosi-v100" in draft.artifacts.toml_fragment
    assert draft.artifacts.trust_status == "pending"
    validation = await env.service.validate_offline(
        draft, principal="alpaka", snapshot=env.snapshot, now=env.clock.now()
    )
    assert validation["syntax_ok"] is True
    assert validation["plan_valid"] is True
    tested = await env.service.test_draft(
        env.snapshot,
        "alpaka",
        "rosi",
        draft.draft_id,
        1,
        now=env.clock.now() + 20,
    )
    assert tested.status == "passed"
    validation2 = await env.service.validate_offline(
        draft, principal="alpaka", snapshot=env.snapshot, now=env.clock.now() + 20
    )
    assert validation2["tested_match"] is True
    assert validation2["toml_round_trip"] is True
    assert env.helper.real_submissions == 0
    assert env.helper.submission_requests == 0
    assert_no_job_records(env.store)


async def test_draft_uses_selected_source_environment_recipe_and_overrides(tmp_path):
    raw = raw_without_hooks()
    target = raw["targets"]["rosi"]
    target["environments"]["default"] = {
        "container_user": "wrong-default",
        "build-revision": "default-rev",
        "architecture": "riscv64",
    }
    target["environments"]["development"]["build-revision"] = "dev-rev-7"
    target["environments"]["benchmark"] = {
        "container_user": "bench-default",
        "build-revision": "bench-rev-2",
        "architecture": "arm64",
    }
    env = make_v2_env(tmp_path / "env", raw=raw)
    association = {"account": "project123", "qos": "normal"}

    draft_default = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-dev",
        association=association,
        association_confirmed=True,
        now=env.clock.now(),
    )
    full_default = env.service.render_installer_artifacts(
        draft_default,
        redact=False,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now(),
    )
    parsed_default = tomllib.loads(full_default.toml_fragment)
    recipe_default = parsed_default["targets"]["rosi-dev"]["environments"]["default"]
    assert recipe_default["container_user"] == "developer"
    assert recipe_default["build-revision"] == "dev-rev-7"
    assert recipe_default["architecture"] == "x86_64"
    assert recipe_default["root_mode"] == "fakeroot"
    assert recipe_default["container_user"] != "wrong-default"
    assert recipe_default["build-revision"] != "default-rev"
    cfg_default = validate_merged_artifact(
        tmp_path,
        raw,
        full_default.toml_fragment,
        draft_default.artifacts.acl_patch,
        "rosi-dev",
    )
    resolved_default = (
        cfg_default.targets["rosi-dev"]
        .slurm_policy.queues["q-v100"]
        .environments["default"]
    )
    assert resolved_default.container_user == "developer"
    assert resolved_default.build_revision == "dev-rev-7"

    draft_benchmark = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-bench",
        environment="benchmark",
        association=association,
        association_confirmed=True,
        now=env.clock.now(),
    )
    full_benchmark = env.service.render_installer_artifacts(
        draft_benchmark,
        redact=False,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now(),
    )
    parsed_benchmark = tomllib.loads(full_benchmark.toml_fragment)
    recipe_benchmark = parsed_benchmark["targets"]["rosi-bench"][
        "environments"
    ]["default"]
    assert recipe_benchmark["container_user"] == "runner"
    assert recipe_benchmark["build-revision"] == "bench-rev-2"
    assert recipe_benchmark["architecture"] == "x86_64"
    assert recipe_benchmark["root_mode"] == "clean"
    assert recipe_benchmark["clean-image"] == CLEAN_IMAGE
    assert recipe_benchmark["image-digest"] == IMAGE_DIGEST
    assert recipe_benchmark["gpus"] == ["nvidia"]
    assert "image" not in recipe_benchmark
    assert "build-location" not in recipe_benchmark
    public_benchmark = tomllib.loads(draft_benchmark.artifacts.toml_fragment)
    public_recipe = public_benchmark["targets"]["rosi-bench"]["environments"]["default"]
    assert public_recipe["clean-image"] == "/REDACTED/clean-image.sif"
    assert CLEAN_IMAGE not in draft_benchmark.artifacts.toml_fragment
    cfg_benchmark = validate_merged_artifact(
        tmp_path,
        raw,
        full_benchmark.toml_fragment,
        draft_benchmark.artifacts.acl_patch,
        "rosi-bench",
    )
    resolved_benchmark = (
        cfg_benchmark.targets["rosi-bench"]
        .slurm_policy.queues["q-v100"].environments["default"]
    )
    assert resolved_benchmark.image == "docker://ubuntu:24.04"
    assert resolved_benchmark.container_user == "runner"
    assert resolved_benchmark.root_mode == "clean"
    assert resolved_benchmark.clean_image == CLEAN_IMAGE
    assert resolved_benchmark.image_digest == IMAGE_DIGEST
    assert resolved_benchmark.build_revision == "bench-rev-2"
    assert resolved_benchmark.architecture == "x86_64"


async def test_draft_derived_clean_environment_omits_clean_keys(tmp_path):
    from compute_mcp.slurm_policy import (
        clean_source_for,
        deployment_identity_for,
    )

    raw = raw_without_hooks()
    bench = raw["targets"]["rosi"]["queues"]["q-v100"]["environments"][
        "benchmark"
    ]
    bench.pop("clean-image", None)
    bench.pop("image-digest", None)
    bench.pop("host_key_sha256", None)
    env = make_v2_env(tmp_path, raw=raw)
    association = {"account": "project123", "qos": "normal"}
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-derived",
        environment="benchmark",
        association=association,
        association_confirmed=True,
        now=env.clock.now(),
    )
    full = env.service.render_installer_artifacts(
        draft,
        redact=False,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now(),
    )
    parsed = tomllib.loads(full.toml_fragment)
    recipe = parsed["targets"]["rosi-derived"]["environments"]["default"]
    assert recipe["root_mode"] == "clean"
    assert "clean-image" not in recipe
    assert "image-digest" not in recipe
    assert "image" not in recipe
    assert "build-location" not in recipe
    public = tomllib.loads(draft.artifacts.toml_fragment)
    public_recipe = public["targets"]["rosi-derived"]["environments"]["default"]
    assert "clean-image" not in public_recipe
    assert "image-digest" not in public_recipe
    config = validate_merged_artifact(
        tmp_path,
        raw,
        full.toml_fragment,
        draft.artifacts.acl_patch,
        "rosi-derived",
    )
    target = config.targets["rosi-derived"]
    profile = target.slurm_policy.queues["q-v100"]
    resolved = profile.environments["default"]
    assert resolved.root_mode == "clean"
    assert resolved.clean_image is None
    assert resolved.image_digest is None
    assert (
        clean_source_for(
            resolved.root_mode, resolved.clean_image, resolved.image_digest
        )
        == "derived"
    )
    identity = deployment_identity_for(target, profile, resolved)
    assert identity["clean_source"] == "derived"
    assert identity["derived_source_revision"].startswith("sha256:")


def _load_real_ops_helper():
    helper_path = (
        Path(__file__).resolve().parent.parent
        / "src"
        / "compute_mcp"
        / "bundles"
        / "computemcp-slurm"
        / "computemcp-slurm-ops.py"
    )
    spec = importlib.util.spec_from_file_location(
        "computemcp_slurm_ops_draft_v2", str(helper_path)
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class RealHelperVerifyingTestOnlyTransport:
    """Transport exposing only TEST_ONLY and verifying with the real helper."""

    def __init__(self, helper):
        self.helper = helper
        self.requests = []

    def capabilities(self, target):
        return SimpleNamespace(
            operations=frozenset({"TEST_ONLY"}),
            capabilities=frozenset({"TEST_ONLY"}),
            inspect_operations=frozenset({"partitions"}),
            available=True,
            environment_support=True,
            stdout_stderr_separated=True,
            test_only_estimate=True,
            build_manifest_v2=True,
            placement_overrides_v1=True,
            test_only_placement_verify_v1=True,
            renderer_revision="computemcp-slurm-renderer-v3",
            parser_versions={
                "sinfo": "sinfo-delimited-v2",
                "nodes": "nodes-delimited-v1",
                "squeue": "squeue-delimited-v4",
                "sacct": "sacct-delimited-v4",
                "sacctmgr": "sacctmgr-delimited-v1",
                "squeue_binding": "squeue-binding-v4",
                "sacct_binding": "sacct-binding-v4",
                "sbatch": "sbatch-delimited-v1",
            },
        )

    async def test_only(self, target, request):
        self.requests.append((target, request))
        constraints = request.constraints
        raw_constraints = {
            "account": constraints.account,
            "partition": constraints.partition,
            "qos": constraints.qos,
            "time_minutes": constraints.time_minutes,
            "nodes": constraints.nodes,
            "gpus_per_node": constraints.gpus_per_node,
            "cpus_per_node": constraints.cpus_per_node,
            "mem_mib_per_node": constraints.mem_mib_per_node,
            "use_site_account": constraints.use_site_account,
            "use_site_qos": constraints.use_site_qos,
        }
        for placement_key in (
            "constraint",
            "exclude",
            "nodelist",
            "srun_constraint",
        ):
            placement_value = getattr(constraints, placement_key, None)
            if placement_value is not None:
                raw_constraints[placement_key] = placement_value
        try:
            constraints = self.helper._validate_test_constraints(raw_constraints)
            srun_settings = self.helper._validate_test_only_settings(
                dict(
                    request.settings
                    if request.settings is not None
                    else {"COMPUTEMCP_SRUN_ARGS": ""}
                )
            )
            options = self.helper.parse_sbatch_options(
                list(request.sbatch_argv),
                self.helper.TEST_ONLY_SBATCH_OPTIONS,
                mode="test_only",
            )
            self.helper._verify_test_only_argv(options, constraints)
            self.helper._verify_srun_placement_against_constraints(
                srun_settings["COMPUTEMCP_SRUN_ARGS"], constraints
            )
        except self.helper.RequestRejected as exc:
            return SimpleNamespace(
                status="rejected",
                code=exc.code,
                records=(),
                observed_at=OBSERVED,
                parser_version="sbatch-delimited-v1",
                remote_cost=0,
            )
        return SimpleNamespace(
            status="ok",
            code="test_passed",
            records=(
                {
                    "submitted": False,
                    "test_only": True,
                    "exit_status": 0,
                    "diagnostics": [],
                },
            ),
            observed_at=OBSERVED,
            parser_version="sbatch-delimited-v1",
            remote_cost=1,
        )


async def test_test_only_transport_constraints_match_partial_plan_argv(tmp_path):
    env = make_v2_env(tmp_path)
    helper = _load_real_ops_helper()
    transport = RealHelperVerifyingTestOnlyTransport(helper)
    service = SlurmDraftService(
        transport=transport,
        job_store=env.store,
        rate_limiter=env.limiter,
        request_factory=request_factory,
        state_root=tmp_path / "state",
        clock=env.clock.now,
    )
    plan = resolve_effective_plan(
        env.snapshot,
        PlanInput(
            principal="alpaka",
            target="rosi",
            kind="private",
            queue="q-v100",
            environment="development",
        ),
        mode="test",
    )
    assert (
        plan.node_shape.gpus,
        plan.node_shape.cpus,
        plan.node_shape.memory_mib,
    ) == (4, 48, 300000)
    assert (
        plan.resources.nodes,
        plan.resources.gpus,
        plan.resources.cpus,
        plan.resources.memory_mib,
    ) == (1, 1, 12, 75000)
    passed = await service.test_queue(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        environment="development",
        now=env.clock.now(),
    )
    assert passed.status == "passed", passed
    assert len(transport.requests) == 1
    _target, request = transport.requests[0]
    constraints = request.constraints
    assert (
        constraints.nodes,
        constraints.gpus_per_node,
        constraints.cpus_per_node,
        constraints.mem_mib_per_node,
    ) == (1, 1, 12, 75000)
    assert "--gres=gpu:1" in request.sbatch_argv
    assert "--cpus-per-task=12" in request.sbatch_argv
    assert "--mem=75000M" in request.sbatch_argv
    assert "--test-only" in request.sbatch_argv
    assert env.helper.test_only_requests == 0
    assert env.helper.submission_requests == 0
    assert_no_job_records(env.store)


def test_build_test_only_request_preserves_full_node_and_fallback_behavior():
    common = dict(
        association=SimpleNamespace(
            account="proj",
            qos="normal",
            use_site_account=False,
            use_site_qos=False,
        ),
        partition="gpu-long",
        walltime_minutes=10,
        plan_digest="sha256:" + "a" * 64,
    )
    rendered = SimpleNamespace(
        renderer_revision="renderer-1",
        sbatch_argv=("--test-only",),
        sbatch_script=b"",
    )
    full = SimpleNamespace(
        **common,
        resources=SimpleNamespace(
            nodes=2, gpus=2, cpus=48, memory_mib=128000
        ),
        node_shape=SimpleNamespace(gpus=1, cpus=24, memory_mib=64000),
    )
    full_request = SlurmDraftService._build_test_only_request(
        full, rendered, "full"
    )
    assert (
        full_request.constraints.nodes,
        full_request.constraints.gpus_per_node,
        full_request.constraints.cpus_per_node,
        full_request.constraints.mem_mib_per_node,
    ) == (2, 1, 24, 64000)
    fallback = SimpleNamespace(
        **common,
        resources=SimpleNamespace(nodes=1),
        node_shape=SimpleNamespace(gpus=1, cpus=24, memory_mib=64000),
    )
    fallback_request = SlurmDraftService._build_test_only_request(
        fallback, rendered, "fallback"
    )
    assert (
        fallback_request.constraints.nodes,
        fallback_request.constraints.gpus_per_node,
        fallback_request.constraints.cpus_per_node,
        fallback_request.constraints.mem_mib_per_node,
    ) == (1, 1, 24, 64000)
    partial_multinode = SimpleNamespace(
        **common,
        resources=SimpleNamespace(nodes=2),
        node_shape=SimpleNamespace(gpus=1, cpus=24, memory_mib=64000),
    )
    partial_request = SlurmDraftService._build_test_only_request(
        partial_multinode, rendered, "partial-multinode"
    )
    assert (
        partial_request.constraints.nodes,
        partial_request.constraints.gpus_per_node,
        partial_request.constraints.cpus_per_node,
        partial_request.constraints.mem_mib_per_node,
    ) == (2, 1, 24, 64000)
    indivisible = SimpleNamespace(
        **common,
        resources=SimpleNamespace(
            nodes=2, gpus=3, cpus=48, memory_mib=128000
        ),
        node_shape=SimpleNamespace(gpus=2, cpus=24, memory_mib=64000),
    )
    with pytest.raises(ValueError):
        SlurmDraftService._build_test_only_request(
            indivisible, rendered, "indivisible"
        )


def test_build_test_only_request_rejects_malformed_integer_fields():
    rendered = SimpleNamespace(
        renderer_revision="renderer-1",
        sbatch_argv=("--test-only",),
        sbatch_script=b"",
    )

    def _plan(partial: bool = False):
        resources = SimpleNamespace(nodes=2)
        if not partial:
            resources.gpus = 2
            resources.cpus = 48
            resources.memory_mib = 128000
        return SimpleNamespace(
            association=SimpleNamespace(
                account="proj",
                qos="normal",
                use_site_account=False,
                use_site_qos=False,
            ),
            partition="gpu-long",
            walltime_minutes=10,
            plan_digest="sha256:" + "a" * 64,
            resources=resources,
            node_shape=SimpleNamespace(gpus=1, cpus=24, memory_mib=64000),
        )

    plans = []
    for bad in (True, 10.0, "10", None):
        plan = _plan()
        plan.walltime_minutes = bad
        plans.append(plan)
        plan = _plan()
        plan.resources.nodes = bad
        plans.append(plan)
        if bad is not None:
            # A missing total resource intentionally falls back to node_shape.
            for attr in ("gpus", "cpus", "memory_mib"):
                plan = _plan()
                setattr(plan.resources, attr, bad)
                plans.append(plan)
        for attr in ("gpus", "cpus", "memory_mib"):
            plan = _plan(partial=True)
            setattr(plan.node_shape, attr, bad)
            plans.append(plan)
    missing_nodes = _plan()
    del missing_nodes.resources.nodes
    plans.append(missing_nodes)
    missing_walltime = _plan()
    del missing_walltime.walltime_minutes
    plans.append(missing_walltime)

    for index, plan in enumerate(plans):
        with pytest.raises(ValueError):
            SlurmDraftService._build_test_only_request(
                plan, rendered, f"malformed-{index}"
            )


# ---------------------------------------------------------------------------
# Locked presets: draft alias denial and installer preservation
# ---------------------------------------------------------------------------

async def test_presets_draft_denies_alias_selectors_and_emits_no_presets(tmp_path):
    env = make_v2_env(tmp_path, raw=raw_without_hooks())
    config = env.snapshot.config
    # This base does not yet carry the config v2 preset loader; seed the
    # authoritative raw/config view directly so the denial path is exercised
    # identically to the integrated loader/snapshot contract.
    raw_view = config.raw
    raw_view["presets"] = {
        "rosi-short": {
            "target": "rosi",
            "queue": "q-v100",
            "environment": "development",
            "slurm": {"sbatch": {"time": "00:30:00"}},
        }
    }
    raw_view["clients"]["alpaka"]["presets"] = {
        "rosi-short": {"max-jobs": 1}
    }

    # Physical draft works and never emits preset definitions or grants.
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-v100",
        association={"account": "project123", "qos": "normal"},
        association_confirmed=True,
        now=env.clock.now(),
    )
    assert "presets" not in draft.artifacts.toml_fragment
    parsed_fragment = tomllib.loads(draft.artifacts.toml_fragment)
    assert "presets" not in parsed_fragment
    assert "clients" not in parsed_fragment
    assert "presets" not in draft.artifacts.acl_patch
    full = env.service.render_installer_artifacts(
        draft,
        redact=False,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now(),
    )
    assert "presets" not in full.toml_fragment
    assert "clients" not in tomllib.loads(full.toml_fragment)

    # Authorized alias selector on draft/test surfaces is denied.
    calls_before = env.helper.test_only_requests
    with pytest.raises(PolicyError) as granted_create:
        await env.service.create(
            env.snapshot,
            "alpaka",
            "rosi-short",
            "q-v100",
            "alias-target",
            now=env.clock.now(),
        )
    assert granted_create.value.code == "operation_denied"
    with pytest.raises(PolicyError) as ungranted_create:
        await env.service.create(
            env.snapshot,
            "restricted",
            "rosi-short",
            "q-v100",
            "alias-target",
            now=env.clock.now(),
        )
    assert ungranted_create.value.code == "not_found"
    with pytest.raises(PolicyError) as granted_test:
        await env.service.test_queue(
            env.snapshot,
            "alpaka",
            "rosi-short",
            "q-v100",
            now=env.clock.now(),
        )
    assert granted_test.value.code == "operation_denied"
    with pytest.raises(PolicyError) as outside_alias:
        await env.service.test_draft(
            env.snapshot,
            "alpaka",
            "rosi-short",
            draft.draft_id,
            1,
            now=env.clock.now(),
        )
    assert outside_alias.value.code == "operation_denied"
    assert env.helper.test_only_requests == calls_before

    # Installer candidates never carry presets and target fragments reject
    # root preset definitions explicitly.
    root_dir = tmp_path / "preset-install"
    root_dir.mkdir()
    config_path = root_dir / "config.toml"
    config_path.write_text(
        _render_generic_toml(raw_without_hooks()), encoding="utf-8"
    )
    config_path.chmod(0o600)
    before = config_path.read_bytes()
    revision = str(load_config(config_path).policy_snapshot.revision)
    bad_fragment = (
        full.toml_fragment
        + "\n[presets.injected]\n"
        + 'target = "rosi"\n'
    )
    with pytest.raises(InstallerError) as rejected:
        installer_preview(
            config_path,
            bad_fragment,
            target_name="rosi-v100",
            expected_revision=revision,
        )
    assert rejected.value.code == "invalid_fragment"
    assert config_path.read_bytes() == before
    assert not (root_dir / "systems").exists()


async def test_preset_fallback_resolves_inherits_chain_for_alias_authorization(
    tmp_path,
):
    env = make_v2_env(tmp_path / "env", raw=raw_without_hooks())
    config = env.snapshot.config
    raw_view = config.raw
    raw_view["presets"] = {
        "rosi-base": {
            "target": "rosi",
            "queue": "q-v100",
            "environment": "development",
        },
        "rosi-child": {"inherits": "rosi-base"},
    }
    raw_view["clients"]["alpaka"]["presets"] = {
        "rosi-child": {"max-jobs": 1}
    }

    with pytest.raises(PolicyError) as granted_raw:
        await env.service.create(
            env.snapshot,
            "alpaka",
            "rosi-child",
            "q-v100",
            "alias-child-raw",
            now=env.clock.now(),
        )
    assert granted_raw.value.code == "operation_denied"
    with pytest.raises(PolicyError) as ungranted_raw:
        await env.service.create(
            env.snapshot,
            "restricted",
            "rosi-child",
            "q-v100",
            "alias-child-raw-restricted",
            now=env.clock.now(),
        )
    assert ungranted_raw.value.code == "not_found"

    from compute_mcp import presets as presets_module

    definitions = presets_module.parse_preset_definitions_v2(
        copy.deepcopy(raw_view["presets"]),
        real_target_names=frozenset(config.targets),
    )
    object.__setattr__(config, "preset_definitions", definitions)
    raw_view.pop("presets", None)
    with pytest.raises(PolicyError) as granted_defs:
        await env.service.create(
            env.snapshot,
            "alpaka",
            "rosi-child",
            "q-v100",
            "alias-child-defs",
            now=env.clock.now(),
        )
    assert granted_defs.value.code == "operation_denied"


def test_presets_installer_include_insert_preserves_root_tables_and_comments():
    original = (
        "# operator header\n"
        "config-version = 2\n"
        "\n"
        "# preset comment preserved\n"
        "[presets.rosi-short]\n"
        'inherits = "rosi-base"\n'
        'slurm.sbatch.time = "00:30:00"\n'
        "\n"
        "[clients.alpaka.presets.rosi-short]\n"
        "max-jobs = 1  # keep trailing comment\n"
        "\n"
        "[clients.alpaka]\n"
        'token_hash = "sha256:' + "a" * 64 + '"\n'
        "\n"
        "[clients.alpaka.access]\n"
    )
    updated = draft_module._insert_include_text(
        original, "systems/rosi-v100.toml"
    )
    assert "# operator header" in updated
    assert "# preset comment preserved" in updated
    assert '[presets.rosi-short]\ninherits = "rosi-base"\n' in updated
    assert "max-jobs = 1  # keep trailing comment" in updated
    assert 'include = ["systems/rosi-v100.toml"]' in updated
    parsed = tomllib.loads(updated)
    assert parsed["presets"]["rosi-short"]["inherits"] == "rosi-base"
    assert parsed["clients"]["alpaka"]["presets"]["rosi-short"]["max-jobs"] == 1


async def test_presets_installer_root_roundtrip_when_config_loader_supports_presets(
    tmp_path,
):
    raw = copy.deepcopy(raw_without_hooks())
    raw["presets"] = {
        "rosi-short": {
            "target": "rosi",
            "queue": "q-v100",
            "environment": "development",
        }
    }
    raw["clients"]["alpaka"]["presets"] = {
        "rosi-short": {"max-jobs": 1}
    }
    try:
        parse_config(copy.deepcopy(raw))
    except Exception:
        pytest.skip(
            "config v2 preset loader (Task B) is not present in this checkout"
        )
    env = make_v2_env(tmp_path / "env", raw=raw)
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-v100",
        association={"account": "project123", "qos": "normal"},
        association_confirmed=True,
        now=env.clock.now(),
    )
    full = env.service.render_installer_artifacts(
        draft,
        redact=False,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now(),
    )
    fragment = full.toml_fragment
    assert "presets" not in fragment
    root_dir = tmp_path / "preset-roundtrip"
    root_dir.mkdir()
    config_path = root_dir / "config.toml"
    base_text = _render_generic_toml(raw)
    marked = (
        "# root preset comment\n"
        + base_text.replace(
            "[presets.rosi-short]\n",
            "# inline preset comment\n[presets.rosi-short]\n",
            1,
        )
        + "\n# trailing comment\n"
    )
    assert "[presets.rosi-short]" in marked
    assert "# inline preset comment" in marked
    config_path.write_text(marked, encoding="utf-8")
    config_path.chmod(0o600)
    revision = str(load_config(config_path).policy_snapshot.revision)
    preview = installer_preview(
        config_path,
        fragment,
        target_name="rosi-v100",
        expected_revision=revision,
    )
    assert preview.status == "ready"
    confirm = _sha256_text(fragment)
    applied = installer_apply(
        config_path,
        fragment,
        target_name="rosi-v100",
        expected_revision=revision,
        confirm_digest=confirm,
    )
    assert applied.status == "installed"
    after = config_path.read_text(encoding="utf-8")
    assert "# root preset comment" in after
    assert "# inline preset comment" in after
    assert "# trailing comment" in after
    assert after.count("[presets.rosi-short]") == 1
    assert after.count("[clients.alpaka.presets.rosi-short]") == 1
    loaded = load_config(config_path)
    assert "rosi-v100" in loaded.targets


# ---------------------------------------------------------------------------
# Parser/draft: multi-QOS association selection and unlimited MaxNodes
# ---------------------------------------------------------------------------


async def test_v2_draft_selects_policy_allowed_qos_from_multi_qos_association(
    tmp_path,
):
    assoc = {
        "source": "sacctmgr",
        "user": "alice",
        "account": "project123",
        "partition": "gpu-next",
        "qos": "normal,debug",
        "default_qos": "normal",
        "max_nodes": None,
        "max_nodes_unlimited": True,
    }

    def handler(target, request):
        if request.kind == "discover_partitions":
            return result(
                [node_record("gpu-next", **PARTITION_NODES["gpu-next"])]
            )
        if request.kind == "own_associations":
            return result([assoc])
        return result([])

    env = make_v2_env(tmp_path, handler=handler)
    snapshot = replace_next_stub_test(
        env.snapshot,
        pairs=(("project123", "normal"), ("project999", "debug")),
    )
    draft = await env.service.create(
        snapshot,
        "alpaka",
        "rosi",
        "next",
        "rosi-next",
        now=env.clock.now(),
    )
    assert "ambiguous_association" not in draft.unresolved
    assert "missing_association" not in draft.unresolved
    report = draft.artifacts.report
    assert (
        "observed own-associations intersected with approved policy"
        in report
    )
    assert "association=project123/normal" in report
    assert "association=project123/debug" not in report


# ---------------------------------------------------------------------------
# Draft provenance, policy, request, store and installer binding regressions
# ---------------------------------------------------------------------------


def replace_queue_test(snapshot, queue, **changes):
    target = snapshot.config.targets["rosi"]
    policy = target.slurm_policy
    profile = policy.queues[queue]
    if profile.test is None:
        raise AssertionError("queue has no test policy")
    new_test = dataclasses.replace(profile.test, **changes)
    new_profile = dataclasses.replace(profile, test=new_test)
    new_policy = dataclasses.replace(
        policy, queues=MappingProxyType({**policy.queues, queue: new_profile})
    )
    new_target = dataclasses.replace(target, slurm_policy=new_policy)
    new_config = dataclasses.replace(
        snapshot.config,
        targets={**snapshot.config.targets, "rosi": new_target},
    )
    return dataclasses.replace(
        snapshot,
        config=new_config,
        targets={**snapshot.targets, "rosi": new_policy},
    )


async def test_client_proposed_association_requires_operator_confirmation(tmp_path):
    from compute_mcp.config import ConfigError

    env = make_v2_env(tmp_path / "env", raw=raw_without_hooks())
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-client-assoc",
        association={"account": "project123", "qos": "normal"},
        now=env.clock.now(),
    )
    assert draft.status == "incomplete"
    assert "association_operator_confirmation_required" in draft.unresolved
    assert "association_source=client-proposed" in draft.artifacts.report
    assert "operator-provided" not in draft.artifacts.report
    assert draft.artifacts.installer is None
    full = env.service.render_installer_artifacts(
        draft,
        redact=False,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now(),
    )
    assert full.installer is None
    assert (
        "# unresolved: association_operator_confirmation_required"
        in full.toml_fragment
    )
    assert "association_operator_confirmation_required" in full.unresolved
    unconfirmed_config = tmp_path / "unconfirmed-install" / "config.toml"
    unconfirmed_config.parent.mkdir()
    unconfirmed_config.write_text(
        _render_generic_toml(raw_without_hooks()), encoding="utf-8"
    )
    unconfirmed_config.chmod(0o600)
    with pytest.raises(InstallerError) as unconfirmed_install:
        installer_preview(
            unconfirmed_config,
            full.toml_fragment,
            target_name="rosi-client-assoc",
        )
    assert unconfirmed_install.value.code == "unresolved_artifact"
    with pytest.raises(PolicyError) as incomplete:
        await env.service.test_draft(
            env.snapshot,
            "alpaka",
            "rosi",
            draft.draft_id,
            1,
            now=env.clock.now() + 1,
        )
    assert incomplete.value.code == "draft_incomplete"

    confirmed = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-confirmed-assoc",
        association={"account": "project123", "qos": "normal"},
        association_confirmed=True,
        now=env.clock.now(),
    )
    confirmed_full = env.service.render_installer_artifacts(
        confirmed,
        redact=False,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now(),
    )
    assert "association_source=client-proposed-operator-confirmed" in confirmed_full.report
    assert "operator-provided" not in confirmed_full.report
    assert confirmed_full.installer is not None
    assert "association_operator_confirmation_required" not in confirmed_full.unresolved

    policy_draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-policy-assoc",
        now=env.clock.now(),
    )
    policy_full = env.service.render_installer_artifacts(
        policy_draft,
        redact=False,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now(),
    )
    assert "association_source=operator-approved test policy" in policy_full.report
    assert "operator-provided" not in policy_full.report
    assert policy_full.installer is not None

    with pytest.raises(PolicyError) as stray:
        await env.service.create(
            env.snapshot,
            "alpaka",
            "rosi",
            "q-v100",
            "rosi-stray-confirm",
            association_confirmed=True,
            now=env.clock.now(),
        )
    assert stray.value.code == "invalid_request"
    with pytest.raises(ConfigError):
        draft_module.SlurmDraftService()


async def test_site_default_pairs_require_explicit_sentinel_authorization(tmp_path):
    from compute_mcp.config import ConfigError
    from compute_mcp.slurm_policy import Association

    env = make_v2_env(tmp_path, raw=raw_without_hooks())
    queue = env.snapshot.targets["rosi"].queues["q-v100"]
    policy = queue.test
    assert policy is not None
    site_account = Association(None, True, "normal", False)
    site_qos = Association("project123", False, None, True)
    both_site = Association(None, True, None, True)
    assert not draft_module._association_allowed_by_test_policy(policy, site_account)
    assert not draft_module._association_allowed_by_test_policy(policy, site_qos)
    assert not draft_module._association_allowed_by_test_policy(policy, both_site)

    sentinel_account = dataclasses.replace(
        policy, pairs=(("@site-default", "normal"),)
    )
    assert draft_module._association_allowed_by_test_policy(
        sentinel_account, site_account
    )
    assert not draft_module._association_allowed_by_test_policy(
        sentinel_account, site_qos
    )
    sentinel_both = dataclasses.replace(
        policy, pairs=(("@site-default", "@site-default"),)
    )
    assert draft_module._association_allowed_by_test_policy(sentinel_both, both_site)

    # The draft matcher delegates to the policy matcher: legacy aliases are
    # rejected by the policy contract and never authorize anything, sentinel
    # lists match only explicit defaults, and candidate enumeration skips every
    # sentinel entry.
    for legacy_alias in ("@site-account", "@site-qos"):
        with pytest.raises(ConfigError):
            dataclasses.replace(policy, pairs=((legacy_alias, "normal"),))
        legacy = dataclasses.replace(
            policy, pairs=(("@site-default", "normal"),)
        )
        object.__setattr__(legacy, "pairs", ((legacy_alias, "normal"),))
        assert not draft_module._association_allowed_by_test_policy(
            legacy, site_account
        )
    sentinel_lists = dataclasses.replace(
        policy,
        pairs=None,
        accounts=("@site-default", "project123"),
        qos=("normal",),
    )
    assert draft_module._association_allowed_by_test_policy(
        sentinel_lists, site_account
    )
    assert draft_module._association_allowed_by_test_policy(
        sentinel_lists, Association("project123", False, "normal", False)
    )
    assert not draft_module._association_allowed_by_test_policy(
        sentinel_lists, site_qos
    )
    assert draft_module._test_policy_candidates(sentinel_lists) == [
        ("project123", "normal")
    ]
    mixed_pairs = dataclasses.replace(
        policy,
        pairs=(
            ("@site-default", "normal"),
            ("project123", "normal"),
        ),
    )
    assert draft_module._test_policy_candidates(mixed_pairs) == [
        ("project123", "normal")
    ]

    for association in (
        {"use-site-account": True, "qos": "normal"},
        {"use-site-account": True, "use-site-qos": True},
    ):
        with pytest.raises(PolicyError) as denied:
            await env.service.create(
                env.snapshot,
                "alpaka",
                "rosi",
                "q-v100",
                "rosi-site-default",
                association=association,
                association_confirmed=True,
                now=env.clock.now(),
            )
        assert denied.value.code == "operation_denied"


async def test_association_pagination_reads_complete_own_associations(tmp_path):
    raw = copy.deepcopy(raw_without_hooks())
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["q-v100"][
        "associations"
    ] = True
    raw["targets"]["rosi"]["queues"]["q-v100"]["test"]["pairs"].append(
        {"account": "project123", "qos": "debug"}
    )
    raw["pagination"] = {"default": 1, "max": 1}

    def assoc(account, qos):
        return {
            "source": "sacctmgr",
            "user": "alice",
            "account": account,
            "partition": "gpu-v100-int",
            "qos": qos,
            "default_qos": qos,
            "max_nodes": None,
            "max_nodes_unlimited": True,
        }

    def handler(target, request):
        if request.kind == "discover_partitions":
            return result(
                [node_record("gpu-v100-int", **PARTITION_NODES["gpu-v100-int"])]
            )
        if request.kind == "own_associations":
            return result(
                [
                    assoc("project123", "normal"),
                    assoc("project123", "debug"),
                ]
            )
        return result([])

    env = make_v2_env(tmp_path, raw=raw, handler=handler)
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-paged",
        association_confirmed=False,
        now=env.clock.now(),
    )
    assert "ambiguous_association" in draft.unresolved
    assert (
        "association_source=observed own-associations intersected with approved policy"
        in draft.artifacts.report
    )
    assert "candidate=project123/normal" in draft.artifacts.report
    assert "candidate=project123/debug" in draft.artifacts.report


async def test_export_and_validation_reject_changed_source_revision(tmp_path):
    env = make_v2_env(tmp_path / "env", raw=raw_without_hooks())
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-source",
        now=env.clock.now(),
    )
    passed = await env.service.test_draft(
        env.snapshot,
        "alpaka",
        "rosi",
        draft.draft_id,
        1,
        now=env.clock.now() + 1,
    )
    assert passed.status == "passed"
    full = env.service.render_installer_artifacts(
        draft,
        redact=False,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now() + 1,
    )
    assert full.installer is not None
    assert "# draft source target: rosi" in full.toml_fragment
    assert "# draft source revision:" in full.toml_fragment

    changed_target = dataclasses.replace(
        env.snapshot.config.targets["rosi"], user="changed-login"
    )
    changed_config = dataclasses.replace(
        env.snapshot.config,
        targets={**env.snapshot.config.targets, "rosi": changed_target},
    )
    changed_snapshot = dataclasses.replace(env.snapshot, config=changed_config)
    with pytest.raises(PolicyError) as stale_export:
        env.service.export_artifacts(
            draft.draft_id,
            source_target="rosi",
            snapshot=changed_snapshot,
            now=env.clock.now() + 2,
        )
    assert stale_export.value.code == "stale_policy"
    with pytest.raises(PolicyError) as stale_validation:
        await env.service.validate_offline(
            draft,
            principal="alpaka",
            snapshot=changed_snapshot,
            now=env.clock.now() + 2,
        )
    assert stale_validation.value.code == "stale_policy"
    rechecked = env.service.get(
        "alpaka",
        draft.draft_id,
        1,
        snapshot=changed_snapshot,
        now=env.clock.now() + 2,
    )
    assert rechecked.tested_shapes == ()

    config_path = tmp_path / "install-source" / "config.toml"
    config_path.parent.mkdir()
    config_path.write_text(
        _render_generic_toml(raw_without_hooks()), encoding="utf-8"
    )
    config_path.chmod(0o600)
    changed_raw = raw_without_hooks()
    changed_raw["targets"]["rosi"]["user"] = "changed-login"
    config_path.write_text(_render_generic_toml(changed_raw), encoding="utf-8")
    config_path.chmod(0o600)
    with pytest.raises(InstallerError) as stale_install:
        installer_preview(
            config_path,
            full.toml_fragment,
            target_name="rosi-v100",
        )
    assert stale_install.value.code == "stale_revision"


async def test_cross_revision_passed_gpu_estimate_no_diagnostic_or_switch(
    tmp_path,
):
    env = make_v2_env(tmp_path / "env", raw=raw_without_hooks())
    env.helper.set_result(
        "TEST_ONLY",
        status="ok",
        code="test_passed",
        records=[
            {
                "submitted": False,
                "test_only": True,
                "exit_status": 0,
                "diagnostics": [
                    "sbatch: Job 4242 to start at 2026-12-17T12:00:00 "
                    "in partition gpu-v100-int"
                ],
                "estimated_start": 1797508800,
                "estimate_status": "parsed",
            }
        ],
    )
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-v100-pass",
        now=env.clock.now(),
    )
    assert 'gpus-per-node = "gres"' in draft.artifacts.toml_fragment
    tested = await env.service.test_draft(
        env.snapshot,
        "alpaka",
        "rosi",
        draft.draft_id,
        1,
        now=env.clock.now() + 1,
    )
    assert tested.status == "passed"
    assert tested.diagnostics == ()
    request = env.helper.requests[-1]
    assert request["op"] == "TEST_ONLY"
    assert "--test-only" in request["sbatch_argv"]
    assert any(arg.startswith("--gres=") for arg in request["sbatch_argv"])

    second = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-v100-pass",
        previous=draft.draft_id,
        now=env.clock.now() + 2,
    )
    assert second.revision == 2
    assert 'gpus-per-node = "gres"' in second.artifacts.toml_fragment
    assert "switched GPU representation" not in second.artifacts.report
    assert "gpu representation: gres" in second.artifacts.report
    assert env.helper.real_submissions == 0
    assert_no_job_records(env.store)


async def test_cross_revision_rejected_gres_switches_representation(tmp_path):
    env = make_v2_env(tmp_path / "env", raw=raw_without_hooks())
    env.helper.set_result(
        "TEST_ONLY",
        status="rejected",
        code="scheduler_rejected",
        records=[
            {
                "submitted": False,
                "test_only": True,
                "exit_status": 1,
                "diagnostics": [
                    "sbatch: error: Invalid generic resource "
                    "(gres) specification"
                ],
            }
        ],
    )
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-v100-reject",
        now=env.clock.now(),
    )
    assert 'gpus-per-node = "gres"' in draft.artifacts.toml_fragment
    rejected = await env.service.test_draft(
        env.snapshot,
        "alpaka",
        "rosi",
        draft.draft_id,
        1,
        now=env.clock.now() + 1,
    )
    assert rejected.status == "rejected"
    assert any(
        entry.get("code") == "unsupported_gres"
        for entry in rejected.diagnostics
    )
    second = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-v100-reject",
        previous=draft.draft_id,
        now=env.clock.now() + 2,
    )
    assert second.revision == 2
    assert (
        'gpus-per-node = "gpus-per-node"'
        in second.artifacts.toml_fragment
    )
    assert "switched GPU representation" in second.artifacts.report
    assert env.helper.real_submissions == 0
    assert_no_job_records(env.store)


async def test_cross_draft_attempt_budget_respects_effective_global_limits(tmp_path):
    env = make_v2_env(tmp_path / "env", raw=raw_without_hooks())
    snapshot = replace_queue_test(
        env.snapshot,
        "q-v100",
        max_attempts_per_draft=None,
        min_interval_seconds=None,
    )
    snapshot = dataclasses.replace(
        snapshot,
        draft_defaults=dataclasses.replace(
            snapshot.draft_defaults,
            attempt_budget=2,
            min_interval_seconds=0,
        ),
    )
    draft1 = await env.service.create(
        snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-budget-one",
        now=env.clock.now(),
    )
    first = await env.service.test_draft(
        snapshot,
        "alpaka",
        "rosi",
        draft1.draft_id,
        1,
        now=env.clock.now() + 1,
    )
    second = await env.service.test_draft(
        snapshot,
        "alpaka",
        "rosi",
        draft1.draft_id,
        1,
        now=env.clock.now() + 2,
    )
    assert first.status == second.status == "passed"
    with pytest.raises(PolicyError) as exhausted:
        await env.service.test_draft(
            snapshot,
            "alpaka",
            "rosi",
            draft1.draft_id,
            1,
            now=env.clock.now() + 3,
        )
    assert exhausted.value.code == "test_attempts_exhausted"
    draft2 = await env.service.create(
        snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-budget-two",
        now=env.clock.now() + 4,
    )
    calls_before = env.helper.test_only_requests
    with pytest.raises(PolicyError) as new_draft_bypass:
        await env.service.test_draft(
            snapshot,
            "alpaka",
            "rosi",
            draft2.draft_id,
            1,
            now=env.clock.now() + 5,
        )
    assert new_draft_bypass.value.code == "test_attempts_exhausted"
    assert env.helper.test_only_requests == calls_before
    env.clock.advance(snapshot.draft_defaults.lifetime_minutes * 60 + 1)
    rolled = await env.service.test_draft(
        snapshot,
        "alpaka",
        "rosi",
        draft2.draft_id,
        1,
        now=env.clock.now(),
    )
    assert rolled.status == "passed"

    interval_env = make_v2_env(tmp_path / "interval", raw=raw_without_hooks())
    interval_snapshot = replace_queue_test(
        interval_env.snapshot,
        "q-v100",
        max_attempts_per_draft=None,
        min_interval_seconds=None,
    )
    interval_snapshot = dataclasses.replace(
        interval_snapshot,
        draft_defaults=dataclasses.replace(
            interval_snapshot.draft_defaults,
            attempt_budget=5,
            min_interval_seconds=120,
        ),
    )
    interval_draft = await interval_env.service.create(
        interval_snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-interval",
        now=interval_env.clock.now(),
    )
    passed_interval = await interval_env.service.test_draft(
        interval_snapshot,
        "alpaka",
        "rosi",
        interval_draft.draft_id,
        1,
        now=interval_env.clock.now() + 1,
    )
    assert passed_interval.status == "passed"
    with pytest.raises(PolicyError) as throttled:
        await interval_env.service.test_draft(
            interval_snapshot,
            "alpaka",
            "rosi",
            interval_draft.draft_id,
            1,
            now=interval_env.clock.now() + 17,
        )
    assert throttled.value.code == "rate_limited"


class BlockingTestTransport(StubTransport):
    def __init__(self, *, handler=None):
        super().__init__(handler=handler)
        self.active = 0
        self.max_active = 0
        self.started = 0
        self.release = asyncio.Event()
        self.two_started = asyncio.Event()

    async def test_only(self, target, request):
        self.active += 1
        self.max_active = max(self.max_active, self.active)
        self.started += 1
        if self.started >= 2:
            self.two_started.set()
        try:
            await self.release.wait()
        finally:
            self.active -= 1
        return SimpleNamespace(
            status="ok",
            code="test_passed",
            records=(
                {
                    "submitted": False,
                    "test_only": True,
                    "exit_status": 0,
                    "diagnostics": [],
                },
            ),
            observed_at=OBSERVED,
            parser_version="sbatch-delimited-v1",
            remote_cost=1,
        )


def _blocking_handler(target, request):
    if request.kind == "discover_partitions":
        return result([node_record("gpu-v100-int", **PARTITION_NODES["gpu-v100-int"])])
    return result([])


async def test_test_only_route_concurrency_is_realized(tmp_path):
    for limit, max_expected in ((1, 1), (2, 2)):
        env = make_v2_env(tmp_path / f"conc-{limit}", raw=raw_without_hooks())
        snapshot = dataclasses.replace(
            env.snapshot,
            draft_defaults=dataclasses.replace(
                env.snapshot.draft_defaults, test_only_concurrency_per_route=limit
            ),
        )
        transport = BlockingTestTransport(handler=_blocking_handler)
        service = SlurmDraftService(
            transport=transport,
            job_store=env.store,
            rate_limiter=env.limiter,
            request_factory=request_factory,
            state_root=tmp_path / f"conc-state-{limit}",
            clock=env.clock.now,
        )
        first = asyncio.create_task(
            service.test_queue(
                snapshot,
                "alpaka",
                "rosi",
                "q-v100",
                environment="development",
                now=env.clock.now(),
            )
        )
        await asyncio.sleep(0.02)
        second = asyncio.create_task(
            service.test_queue(
                snapshot,
                "alpaka",
                "rosi",
                "q-v100",
                environment="development",
                now=env.clock.now(),
            )
        )
        await asyncio.sleep(0.05)
        if max_expected == 1:
            assert transport.max_active == 1
        else:
            await asyncio.wait_for(transport.two_started.wait(), timeout=2)
            assert transport.max_active == 2
        transport.release.set()
        outcomes = await asyncio.wait_for(
            asyncio.gather(first, second), timeout=5
        )
        assert [item.status for item in outcomes] == ["passed", "passed"]
        assert transport.max_active == max_expected


@pytest.mark.parametrize("action", ["supersede", "revoke"])
async def test_in_flight_test_draft_result_respects_lost_currency(tmp_path, action):
    env = make_v2_env(tmp_path / action, raw=raw_without_hooks())
    base = env.clock.now()
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        f"rosi-inflight-{action}",
        now=base,
    )
    started = asyncio.Event()
    release = asyncio.Event()
    original = env.service._invoke_test_transport

    async def blocked(*args, **kwargs):
        started.set()
        await release.wait()
        return await original(*args, **kwargs)

    env.service._invoke_test_transport = blocked
    task = asyncio.create_task(
        env.service.test_draft(
            env.snapshot,
            "alpaka",
            "rosi",
            draft.draft_id,
            1,
            now=base + 1,
        )
    )
    await asyncio.wait_for(started.wait(), timeout=2)
    if action == "supersede":
        second = await env.service.create(
            env.snapshot,
            "alpaka",
            "rosi",
            "q-v100",
            f"rosi-inflight-{action}",
            previous=draft.draft_id,
            now=base + 2,
        )
        assert second.revision == 2
    else:
        env.service.revoke("alpaka", draft.draft_id, now=base + 2)
    release.set()
    result = await asyncio.wait_for(task, timeout=5)
    assert result.status == "passed"
    record = env.service._store.load(draft.draft_id)
    assert record is not None
    old = record["revisions"]["1"]
    old_evidence = old.get("test_evidence")
    assert not (
        isinstance(old_evidence, dict)
        and old_evidence.get("status") == "passed"
        and not old_evidence.get("stale_reason")
    )
    assert old["tested_shapes"] == []
    if action == "supersede":
        assert old.get("superseded") is True
        old_view = env.service.get(
            "alpaka",
            draft.draft_id,
            1,
            snapshot=env.snapshot,
            now=base + 3,
        )
        assert old_view.tested_shapes == ()
        validation = await env.service.validate_offline(
            old_view,
            principal="alpaka",
            snapshot=env.snapshot,
            now=base + 3,
        )
        assert validation["tested_digest"] is None
        assert validation["tested_match"] is None


async def test_parser_advertising_capabilities_keep_transport_failures_inconclusive(
    tmp_path,
):
    raw = raw_without_hooks()
    raw["targets"]["rosi"]["slurm"]["inspect"]["timeout-seconds"] = 1
    raw["drafts"] = {"process-kill-grace-seconds": 0}
    env = make_v2_env(tmp_path / "slow", raw=raw)
    parser_caps = SimpleNamespace(
        operations=frozenset({"INSPECT", "TEST_ONLY"}),
        capabilities=frozenset({"INSPECT", "TEST_ONLY"}),
        inspect_operations=frozenset({"partitions"}),
        available=True,
        environment_support=True,
        stdout_stderr_separated=True,
        test_only_estimate=True,
        build_manifest_v2=True,
        placement_overrides_v1=True,
        test_only_placement_verify_v1=True,
        renderer_revision="computemcp-slurm-renderer-v3",
        parser_versions=MappingProxyType(
            {
                "sinfo": "sinfo-delimited-v2",
                "nodes": "nodes-delimited-v1",
                "squeue": "squeue-delimited-v4",
                "sacct": "sacct-delimited-v4",
                "sacctmgr": "sacctmgr-delimited-v1",
                "squeue_binding": "squeue-binding-v4",
                "sacct_binding": "sacct-binding-v4",
                "sbatch": "sbatch-delimited-v1",
            }
        ),
    )
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-transport-timeout",
        now=env.clock.now(),
    )
    record = env.service._store.load(draft.draft_id)
    assert record["revisions"]["1"]["status"] == "complete"
    assert not record["revisions"]["1"].get("site_unsupported")

    class SlowTestTransport(StubTransport):
        async def test_only(self, target, request):
            await asyncio.sleep(5)
            raise AssertionError("slow transport must be cancelled")

    env.service._transport = SlowTestTransport(capabilities=parser_caps)
    timed_out = await env.service.test_draft(
        env.snapshot,
        "alpaka",
        "rosi",
        draft.draft_id,
        1,
        now=env.clock.now() + 1,
    )
    assert timed_out.status == "inconclusive"
    assert [dict(entry) for entry in timed_out.diagnostics] == [
        {"code": "timeout"}
    ]
    record = env.service._store.load(draft.draft_id)
    assert record["revisions"]["1"]["status"] == "complete"
    assert not record["revisions"]["1"].get("site_unsupported")

    class FailingTestTransport(StubTransport):
        async def test_only(self, target, request):
            raise ConnectionError("transport down")

    env.service._transport = FailingTestTransport(capabilities=parser_caps)
    unavailable = await env.service.test_draft(
        env.snapshot,
        "alpaka",
        "rosi",
        draft.draft_id,
        1,
        now=env.clock.now() + 20,
    )
    assert unavailable.status == "inconclusive"
    assert [dict(entry) for entry in unavailable.diagnostics] == [
        {"code": "transport_unavailable"}
    ]
    record = env.service._store.load(draft.draft_id)
    assert record["revisions"]["1"]["status"] == "complete"
    assert not record["revisions"]["1"].get("site_unsupported")

    env.service._transport = SimpleNamespace(
        capabilities=lambda target: parser_caps
    )
    unsupported = await env.service.test_queue(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        environment="development",
        now=env.clock.now() + 40,
    )
    assert unsupported.status == "unsupported"
    assert [dict(entry) for entry in unsupported.diagnostics] == [
        {"code": "unsupported_operation"}
    ]


async def test_queue_probe_history_supports_allowance_above_fifty(tmp_path):
    raw = copy.deepcopy(raw_without_hooks())
    raw["resource_pools"]["rosi-site"]["max-tests-per-minute"] = 1000
    env = make_v2_env(tmp_path, raw=raw)
    snapshot = replace_queue_test(
        env.snapshot,
        "q-v100",
        max_attempts_per_draft=51,
        min_interval_seconds=0,
    )
    for index in range(51):
        passed = await env.service.test_queue(
            snapshot,
            "alpaka",
            "rosi",
            "q-v100",
            environment="development",
            now=env.clock.now() + index,
        )
        assert passed.status == "passed"
    calls_before = env.helper.test_only_requests
    with pytest.raises(PolicyError) as exhausted:
        await env.service.test_queue(
            snapshot,
            "alpaka",
            "rosi",
            "q-v100",
            environment="development",
            now=env.clock.now() + 51,
        )
    assert exhausted.value.code == "test_attempts_exhausted"
    assert env.helper.test_only_requests == calls_before


async def test_draft_store_prunes_records_and_indexes_per_principal(
    tmp_path, monkeypatch
):
    env = make_v2_env(tmp_path, raw=raw_without_hooks())
    draft_a = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-prune-a",
        now=env.clock.now(),
    )
    draft_b = await env.service.create(
        env.snapshot,
        "restricted",
        "rosi",
        "q-v100",
        "rosi-prune-b",
        now=env.clock.now(),
    )
    store = env.service._store
    path_a = store.draft_path(draft_a.draft_id)
    path_b = store.draft_path(draft_b.draft_id)
    assert path_a.exists() and path_b.exists()
    assert list(store.root.glob(".index-*.json"))

    real_read = draft_module._read_json
    reads = []

    def counting_read(path):
        reads.append(Path(path))
        return real_read(path)

    monkeypatch.setattr(draft_module, "_read_json", counting_read)
    env.service.list_drafts("alpaka", now=env.clock.now())
    monkeypatch.setattr(draft_module, "_read_json", real_read)
    assert path_a in reads
    assert path_b not in reads

    env.service.revoke("alpaka", draft_a.draft_id, now=env.clock.now())
    env.clock.advance(draft_module.DRAFT_PRUNE_GRACE_SECONDS + 1)
    env.service.list_drafts("alpaka", now=env.clock.now())
    assert not path_a.exists()

    draft_c = await env.service.create(
        env.snapshot,
        "restricted",
        "rosi",
        "q-v100",
        "rosi-prune-c",
        now=env.clock.now(),
    )
    path_c = store.draft_path(draft_c.draft_id)
    env.clock.advance(
        env.snapshot.draft_defaults.lifetime_minutes * 60
        + draft_module.DRAFT_PRUNE_GRACE_SECONDS
        + 1
    )
    env.service.list_drafts("restricted", now=env.clock.now())
    assert not path_c.exists()
    assert not path_b.exists()


async def test_corrupt_attempt_state_fails_closed(tmp_path):
    env = make_v2_env(tmp_path, raw=raw_without_hooks())
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-attempts",
        now=env.clock.now(),
    )
    attempts_path = env.service._store.attempts_path
    calls_before = env.helper.test_only_requests
    for content in (
        "{not-json",
        json.dumps({"version": 1, "last": {"k": "bad"}}),
        json.dumps({"version": 2}),
        json.dumps({"version": 1, "queue_probes": {"k": "bad"}}),
    ):
        attempts_path.write_text(content, encoding="utf-8")
        with pytest.raises(PolicyError) as failed:
            await env.service.test_draft(
                env.snapshot,
                "alpaka",
                "rosi",
                draft.draft_id,
                1,
                now=env.clock.now(),
            )
        assert failed.value.code == "rate_state_unavailable"
    assert env.helper.test_only_requests == calls_before


async def test_zero_process_kill_grace_is_honored(tmp_path):
    env = make_v2_env(tmp_path, raw=raw_without_hooks())
    snapshot = dataclasses.replace(
        env.snapshot,
        draft_defaults=dataclasses.replace(
            env.snapshot.draft_defaults, process_kill_grace_seconds=0
        ),
    )
    draft = await env.service.create(
        snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-grace",
        now=env.clock.now(),
    )
    captured = []
    original = env.service._invoke_test_transport

    async def capture(*args, **kwargs):
        captured.append(kwargs.get("grace"))
        return await original(*args, **kwargs)

    env.service._invoke_test_transport = capture
    tested = await env.service.test_draft(
        snapshot,
        "alpaka",
        "rosi",
        draft.draft_id,
        1,
        now=env.clock.now() + 1,
    )
    assert tested.status == "passed"
    queued = await env.service.test_queue(
        snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        environment="development",
        now=env.clock.now() + 2,
    )
    assert queued.status == "passed"
    assert captured == [0.0, 0.0]


def test_toml_key_emitter_rejects_trailing_newline():
    assert draft_module._toml_key("gpu") == "gpu"
    assert draft_module._toml_table_component("queue") == "queue"
    assert draft_module._toml_key("gpu\n") == '"gpu\\n"'
    assert draft_module._toml_table_component("gpu\n") == '"gpu\\n"'


def test_del_stage_option_key_rejected_and_toml_escaped():
    key = "x\x7fy"
    raw = raw_without_hooks()
    raw["targets"]["rosi"]["slurm"]["sbatch"][key] = "1"
    with pytest.raises(ConfigError):
        parse_config(raw)

    assert draft_module._clean_stage_options({key: 1, "ok": 2}) == {"ok": 2}
    assert draft_module._toml_quote(key) == '"x\\u007fy"'
    assert draft_module._toml_key(key) == '"x\\u007fy"'
    assert draft_module._toml_table_component(key) == '"x\\u007fy"'
    rendered = draft_module._render_generic_toml(
        {"targets": {"rosi": {"slurm": {"sbatch": {key: "v", "ok": 1}}}}}
    )
    parsed = tomllib.loads(rendered)
    assert parsed["targets"]["rosi"]["slurm"]["sbatch"] == {key: "v", "ok": 1}


async def test_path_collision_omits_foreign_target_name_and_detects_nesting(
    tmp_path,
):
    raw = copy.deepcopy(raw_without_hooks())
    foreign = copy.deepcopy(raw["targets"]["rosi"])
    foreign["home_base"] = f"{HOME_BASE}-foreign"
    foreign["container"]["storage-root"] = f"{HOME_BASE}/rosi-v100/state"
    raw["targets"]["secret-target"] = foreign
    env = make_v2_env(tmp_path, raw=raw)
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-v100",
        now=env.clock.now(),
    )
    assert any(
        item.startswith("path_collision:") for item in draft.unresolved
    )
    public_text = (
        draft.artifacts.toml_fragment
        + draft.artifacts.report
        + draft.artifacts.acl_patch
    )
    assert "path collision with another target" in public_text
    assert "secret-target" not in public_text
    assert "# unresolved: home_base path collision with another target" in (
        draft.artifacts.toml_fragment
    )

async def test_draft_create_authorizes_only_sentinel_site_default_pair(tmp_path):
    raw = copy.deepcopy(raw_without_hooks())
    raw["targets"]["rosi"]["queues"]["q-v100"]["test"]["pairs"] = [
        {"account": "@site-default", "qos": "normal"}
    ]
    env = make_v2_env(tmp_path / "sentinel", raw=raw)
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-site-default-authorized",
        association={"use-site-account": True, "qos": "normal"},
        association_confirmed=True,
        now=env.clock.now(),
    )
    full = env.service.render_installer_artifacts(
        draft,
        redact=False,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now(),
    )
    assert "association_operator_confirmation_required" not in full.unresolved
    assert "association_source=client-proposed-operator-confirmed" in full.report
    assert full.installer is not None

    # A concrete pair never widens to the site-default association.
    with pytest.raises(PolicyError) as denied:
        await env.service.create(
            env.snapshot,
            "alpaka",
            "rosi",
            "q-v100",
            "rosi-concrete-denied",
            association={"account": "project123", "qos": "normal"},
            association_confirmed=True,
            now=env.clock.now(),
        )
    assert denied.value.code == "operation_denied"


async def test_confirm_association_service_flow_is_idempotent_and_validated(
    tmp_path,
):
    env = make_v2_env(tmp_path / "env", raw=raw_without_hooks())
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-confirm-flow",
        association={"account": "project123", "qos": "normal"},
        now=env.clock.now(),
    )
    assert "association_operator_confirmation_required" in draft.unresolved
    confirmed = env.service.confirm_association(
        draft.draft_id,
        snapshot=env.snapshot,
        now=env.clock.now() + 1,
    )
    assert "association_operator_confirmation_required" not in confirmed.unresolved
    assert confirmed.digest != draft.digest
    full = env.service.render_installer_artifacts(
        confirmed,
        redact=False,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now() + 2,
    )
    assert "association_source=client-proposed-operator-confirmed" in full.report
    assert full.installer is not None
    again = env.service.confirm_association(
        draft.draft_id,
        snapshot=env.snapshot,
        now=env.clock.now() + 3,
    )
    assert again.digest == confirmed.digest

    policy_draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-policy-no-confirm",
        now=env.clock.now(),
    )
    with pytest.raises(PolicyError) as not_needed:
        env.service.confirm_association(
            policy_draft.draft_id,
            snapshot=env.snapshot,
            now=env.clock.now() + 1,
        )
    assert not_needed.value.code == "invalid_request"


async def test_test_only_rate_limiter_uses_exact_request_snapshot(tmp_path):
    raw_s1 = base_v2_raw()
    raw_s1["resource_pools"]["rosi-site"]["max-tests-per-minute"] = 5
    raw_s2 = copy.deepcopy(raw_s1)
    raw_s2["resource_pools"]["rosi-site"]["max-tests-per-minute"] = 1
    snap_s2 = parse_config(raw_s2).policy_snapshot

    # Draft TEST_ONLY: limiter shared snapshot allows 5/min, request snapshot
    # allows 1/min, so only one call may consume.
    env = make_v2_env(tmp_path / "draft-env", raw=raw_s1)
    draft = await env.service.create(
        snap_s2,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-snapshot-draft",
        now=env.clock.now(),
    )
    first = await env.service.test_draft(
        snap_s2,
        "alpaka",
        "rosi",
        draft.draft_id,
        1,
        now=env.clock.now() + 1,
    )
    assert first.status == "passed"
    with pytest.raises(PolicyError) as draft_limited:
        await env.service.test_draft(
            snap_s2,
            "alpaka",
            "rosi",
            draft.draft_id,
            1,
            now=env.clock.now() + 2,
        )
    assert draft_limited.value.code == "rate_limited"

    # Queue probe TEST_ONLY follows the same snapshot binding.
    queue_env = make_v2_env(tmp_path / "queue-env", raw=raw_s1)
    passed = await queue_env.service.test_queue(
        snap_s2,
        "alpaka",
        "rosi",
        "q-v100",
        now=queue_env.clock.now() + 1,
    )
    assert passed.status == "passed"
    with pytest.raises(PolicyError) as queue_limited:
        await queue_env.service.test_queue(
            snap_s2,
            "alpaka",
            "rosi",
            "q-v100",
            now=queue_env.clock.now() + 2,
        )
    assert queue_limited.value.code == "rate_limited"


async def test_list_drafts_rejects_tampered_revision(tmp_path):
    env = make_v2_env(tmp_path, raw=raw_without_hooks())
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-tamper-list",
        association={"account": "project123", "qos": "normal"},
        association_confirmed=True,
        now=env.clock.now(),
    )
    store = env.service._store
    record = store.load(draft.draft_id)
    rev = record["revisions"]["1"]
    rev["render"]["fragment_public"] += "\n# tampered fragment\n"
    store.save(record)
    with pytest.raises(PolicyError) as tampered:
        env.service.list_drafts("alpaka", now=env.clock.now())
    assert tampered.value.code == "stale_draft"


async def test_revoke_rejects_tampered_revision_without_persisting(tmp_path):
    env = make_v2_env(tmp_path, raw=raw_without_hooks())
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-tamper-revoke",
        association={"account": "project123", "qos": "normal"},
        association_confirmed=True,
        now=env.clock.now(),
    )
    store = env.service._store
    record = store.load(draft.draft_id)
    rev = record["revisions"]["1"]
    rev["render"]["fragment_public"] += "\n# tampered fragment\n"
    store.save(record)
    with pytest.raises(PolicyError) as tampered:
        env.service.revoke("alpaka", draft.draft_id, now=env.clock.now())
    assert tampered.value.code == "stale_draft"
    reloaded = store.load(draft.draft_id)
    assert reloaded.get("revoked") is False


async def test_revoke_succeeds_after_draft_recreated_with_new_bindings(tmp_path):
    env = make_v2_env(tmp_path, raw=raw_without_hooks())
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-revoke-policy-change",
        association={"account": "project123", "qos": "normal"},
        association_confirmed=True,
        now=env.clock.now(),
    )
    changed_raw = raw_without_hooks()
    changed_raw["resource_pools"]["rosi-site"]["max-active-jobs"] = 7
    changed_raw["targets"]["rosi"]["user"] = "changed-login"
    changed_snapshot = parse_config(changed_raw).policy_snapshot
    assert changed_snapshot is not None
    assert str(changed_snapshot.revision) != str(env.snapshot.revision)
    second = await env.service.create(
        changed_snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-revoke-policy-change",
        association={"account": "project123", "qos": "normal"},
        association_confirmed=True,
        previous=draft.draft_id,
        now=env.clock.now() + 1,
    )
    assert second.revision == 2
    assert second.policy_revision != draft.policy_revision
    assert second.source_revision != draft.source_revision
    historical = env.service.get(
        "alpaka",
        draft.draft_id,
        1,
        now=env.clock.now() + 2,
    )
    assert historical.policy_revision == draft.policy_revision
    assert historical.source_revision == draft.source_revision
    revoked = env.service.revoke(
        "alpaka", draft.draft_id, now=env.clock.now() + 3
    )
    assert revoked.status == "revoked"
    assert env.service._store.load(draft.draft_id)["revoked"] is True


async def test_revoke_still_rejects_tampered_historical_revision(tmp_path):
    env = make_v2_env(tmp_path, raw=raw_without_hooks())
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-tamper-old-revoke",
        association={"account": "project123", "qos": "normal"},
        association_confirmed=True,
        now=env.clock.now(),
    )
    changed_raw = raw_without_hooks()
    changed_raw["resource_pools"]["rosi-site"]["max-active-jobs"] = 7
    changed_snapshot = parse_config(changed_raw).policy_snapshot
    assert changed_snapshot is not None
    second = await env.service.create(
        changed_snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-tamper-old-revoke",
        association={"account": "project123", "qos": "normal"},
        association_confirmed=True,
        previous=draft.draft_id,
        now=env.clock.now() + 1,
    )
    assert second.revision == 2
    store = env.service._store
    record = store.load(draft.draft_id)
    old = record["revisions"]["1"]
    old["render"]["fragment_public"] += "\n# tampered historical fragment\n"
    store.save(record)
    with pytest.raises(PolicyError) as tampered:
        env.service.revoke("alpaka", draft.draft_id, now=env.clock.now() + 2)
    assert tampered.value.code == "stale_draft"
    assert store.load(draft.draft_id).get("revoked") is False


async def test_confirm_association_rejects_stale_policy_and_source_revision(
    tmp_path,
):
    env = make_v2_env(tmp_path / "env", raw=raw_without_hooks())
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-confirm-stale",
        association={"account": "project123", "qos": "normal"},
        now=env.clock.now(),
    )
    assert "association_operator_confirmation_required" in draft.unresolved

    raw = raw_without_hooks()
    raw["resource_pools"]["rosi-site"]["max-active-jobs"] = 7
    stale_policy_snapshot = parse_config(raw).policy_snapshot
    assert str(stale_policy_snapshot.revision) != str(env.snapshot.revision)
    with pytest.raises(PolicyError) as stale_policy:
        env.service.confirm_association(
            draft.draft_id,
            snapshot=stale_policy_snapshot,
            now=env.clock.now() + 1,
        )
    assert stale_policy.value.code == "stale_policy"

    changed_target = dataclasses.replace(
        env.snapshot.config.targets["rosi"], user="changed-login"
    )
    changed_config = dataclasses.replace(
        env.snapshot.config,
        targets={**env.snapshot.config.targets, "rosi": changed_target},
    )
    stale_source_snapshot = dataclasses.replace(
        env.snapshot, config=changed_config
    )
    with pytest.raises(PolicyError) as stale_source:
        env.service.confirm_association(
            draft.draft_id,
            snapshot=stale_source_snapshot,
            now=env.clock.now() + 2,
        )
    assert stale_source.value.code == "stale_policy"

    unchanged = env.service.get(
        "alpaka",
        draft.draft_id,
        snapshot=env.snapshot,
        now=env.clock.now() + 3,
    )
    assert "association_operator_confirmation_required" in unchanged.unresolved
    assert unchanged.digest == draft.digest
    full = env.service.render_installer_artifacts(
        unchanged,
        redact=False,
        principal="alpaka",
        snapshot=env.snapshot,
        now=env.clock.now() + 3,
    )
    assert full.installer is None

    confirmed = env.service.confirm_association(
        draft.draft_id,
        snapshot=env.snapshot,
        now=env.clock.now() + 4,
    )
    assert "association_operator_confirmation_required" not in confirmed.unresolved
    revision_obj, artifacts = env.service.export_artifacts(
        draft.draft_id,
        source_target="rosi",
        snapshot=env.snapshot,
        now=env.clock.now() + 5,
    )
    assert revision_obj.digest == confirmed.digest
    assert artifacts.installer is not None


async def test_container_capabilities_still_require_test_only_gates(tmp_path):
    env = make_v2_env(tmp_path, capabilities=frozenset({"TEST_ONLY"}))
    result = await env.service.test_queue(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        environment="development",
        now=env.clock.now(),
    )
    assert result.status == "unsupported"
    assert [dict(entry) for entry in result.diagnostics] == [
        {"code": "unsupported_capability"}
    ]
    assert env.helper.test_only_requests == 0


async def test_min_interval_attempt_key_is_scoped_per_target(tmp_path):
    raw = raw_without_hooks()
    raw["targets"]["rosi"]["queues"]["q-v100"]["test"]["min-interval-seconds"] = 15
    second = copy.deepcopy(raw["targets"]["rosi"])
    second["ssh_targets"] = ["rosi-two"]
    raw["targets"]["rosi-two"] = second
    raw["clients"]["alpaka"]["access"]["rosi-two"] = copy.deepcopy(
        raw["clients"]["alpaka"]["access"]["rosi"]
    )
    env = make_v2_env(tmp_path, raw=raw)
    first = await env.service.test_queue(
        env.snapshot, "alpaka", "rosi", "q-v100", now=env.clock.now() + 1
    )
    assert first.status == "passed"
    with pytest.raises(PolicyError) as throttled:
        await env.service.test_queue(
            env.snapshot, "alpaka", "rosi", "q-v100", now=env.clock.now() + 2
        )
    assert throttled.value.code == "rate_limited"
    other = await env.service.test_queue(
        env.snapshot, "alpaka", "rosi-two", "q-v100", now=env.clock.now() + 2
    )
    assert other.status == "passed"


async def test_draft_max_nodes_capped_by_source_queue_allocation(tmp_path):
    raw = raw_without_hooks()
    target = raw["targets"]["rosi"]
    target["allocation"]["max-nodes"] = 4
    queue = target["queues"]["q-v100"]
    queue["limits"]["nodes"] = 4
    queue["allocation"] = {
        "single-node": "gpu-proportional",
        "multi-node": "full",
        "max-nodes": 1,
    }
    queue["test"].update(
        {
            "max-nodes": 4,
            "max-gpus-per-node": 4,
            "max-cpus-per-node": 48,
            "max-mem-per-node": "300000M",
            "max-time": "12:00:00",
        }
    )
    env = make_v2_env(tmp_path / "env", raw=raw)
    association = {"account": "project123", "qos": "normal"}
    with pytest.raises(PolicyError) as rejected:
        await env.service.create(
            env.snapshot,
            "alpaka",
            "rosi",
            "q-v100",
            "rosi-capped",
            association=association,
            association_confirmed=True,
            overrides={"nodes": 2},
            now=env.clock.now(),
        )
    assert rejected.value.code == "plan_invalid"
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-capped",
        association=association,
        association_confirmed=True,
        now=env.clock.now(),
    )
    parsed = tomllib.loads(draft.artifacts.toml_fragment)
    rendered = parsed["targets"]["rosi-capped"]
    assert rendered["allocation"]["max-nodes"] == 1
    assert rendered["queues"]["q-v100"]["limits"]["nodes"] == 1
    assert "allocation" not in rendered["queues"]["q-v100"]
    merged = validate_merged_artifact(
        tmp_path,
        raw,
        draft.artifacts.toml_fragment,
        draft.artifacts.acl_patch,
        "rosi-capped",
    )
    profile = merged.targets["rosi-capped"].slurm_policy.queues["q-v100"]
    assert profile.max_nodes == 1
    assert profile.allocation.max_nodes == 1


def test_installer_preview_maps_config_read_errors_to_installer_error(tmp_path):
    fragment = '[targets.rosi-v100]\ntype = "slurm"\n'

    include_root = tmp_path / "include-root"
    include_root.mkdir()
    config_path = include_root / "config.toml"
    config_path.write_text('config-version = 2\ninclude = ["broken"]\n', encoding="utf-8")
    config_path.chmod(0o600)
    (include_root / "broken").mkdir()
    with pytest.raises(InstallerError) as unreadable_include:
        installer_preview(config_path, fragment, target_name="rosi-v100")
    assert unreadable_include.value.code == "invalid_config"

    decode_root = tmp_path / "decode-root"
    decode_root.mkdir()
    config_path = decode_root / "config.toml"
    config_path.write_bytes(b"\xff\xfe\x00")
    config_path.chmod(0o600)
    with pytest.raises(InstallerError) as undecodable_config:
        installer_preview(config_path, fragment, target_name="rosi-v100")
    assert undecodable_config.value.code == "invalid_config"

    destination_root = tmp_path / "destination-root"
    destination_root.mkdir()
    config_path = destination_root / "config.toml"
    config_path.write_text(_render_generic_toml(base_v2_raw()), encoding="utf-8")
    config_path.chmod(0o600)
    systems = destination_root / "systems"
    systems.mkdir()
    destination = systems / "rosi-v100.toml"
    destination.write_bytes(b"\xff\xfe\x00")
    destination.chmod(0o600)
    with pytest.raises(InstallerError) as undecodable_destination:
        installer_preview(config_path, fragment, target_name="rosi-v100")
    assert undecodable_destination.value.code == "invalid_include_path"


async def test_backward_clock_step_clamps_draft_attempt_timestamps(tmp_path):
    env = make_v2_env(tmp_path / "draft", raw=raw_without_hooks())
    t0 = env.clock.now() + 1
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-clock-draft",
        now=t0,
    )
    passed = await env.service.test_draft(
        env.snapshot, "alpaka", "rosi", draft.draft_id, 1, now=t0
    )
    assert passed.status == "passed"
    t_back = t0 - 300
    rerun = await env.service.test_draft(
        env.snapshot, "alpaka", "rosi", draft.draft_id, 1, now=t_back
    )
    assert rerun.status == "passed"
    ledger = env.service._store.load_attempts()
    assert all(
        t <= t_back
        for stamps in ledger["draft_attempts"].values()
        for t in stamps
    )
    assert all(value <= t_back for value in ledger["last"].values())

    budget_env = make_v2_env(tmp_path / "budget", raw=raw_without_hooks())
    budget_snapshot = replace_queue_test(
        budget_env.snapshot,
        "q-v100",
        max_attempts_per_draft=1,
        min_interval_seconds=0,
    )
    t0 = budget_env.clock.now() + 1
    budget_draft = await budget_env.service.create(
        budget_snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-clock-budget",
        now=t0,
    )
    first = await budget_env.service.test_draft(
        budget_snapshot,
        "alpaka",
        "rosi",
        budget_draft.draft_id,
        1,
        now=t0,
    )
    assert first.status == "passed"
    t_back = t0 - 300
    with pytest.raises(PolicyError) as exhausted:
        await budget_env.service.test_draft(
            budget_snapshot,
            "alpaka",
            "rosi",
            budget_draft.draft_id,
            1,
            now=t_back,
        )
    assert exhausted.value.code == "test_attempts_exhausted"
    released = await budget_env.service.test_draft(
        budget_snapshot,
        "alpaka",
        "rosi",
        budget_draft.draft_id,
        1,
        now=t_back + budget_snapshot.draft_defaults.lifetime_minutes * 60 + 1,
    )
    assert released.status == "passed"


async def test_backward_clock_step_clamps_queue_probe_timestamps(tmp_path):
    env = make_v2_env(tmp_path / "queue", raw=raw_without_hooks())
    t0 = env.clock.now() + 1
    passed = await env.service.test_queue(
        env.snapshot, "alpaka", "rosi", "q-v100", now=t0
    )
    assert passed.status == "passed"
    t_back = t0 - 300
    rerun = await env.service.test_queue(
        env.snapshot, "alpaka", "rosi", "q-v100", now=t_back
    )
    assert rerun.status == "passed"
    ledger = env.service._store.load_attempts()
    assert all(
        t <= t_back
        for stamps in ledger["queue_probes"].values()
        for t in stamps
    )

    budget_env = make_v2_env(tmp_path / "budget", raw=raw_without_hooks())
    budget_snapshot = replace_queue_test(
        budget_env.snapshot,
        "q-v100",
        max_attempts_per_draft=1,
        min_interval_seconds=0,
    )
    t0 = budget_env.clock.now() + 1
    first = await budget_env.service.test_queue(
        budget_snapshot, "alpaka", "rosi", "q-v100", now=t0
    )
    assert first.status == "passed"
    t_back = t0 - 300
    with pytest.raises(PolicyError) as exhausted:
        await budget_env.service.test_queue(
            budget_snapshot, "alpaka", "rosi", "q-v100", now=t_back
        )
    assert exhausted.value.code == "test_attempts_exhausted"
    released = await budget_env.service.test_queue(
        budget_snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        now=t_back + budget_snapshot.draft_defaults.lifetime_minutes * 60 + 1,
    )
    assert released.status == "passed"


async def test_backward_clock_step_rate_limit_uses_clamped_last(tmp_path):
    draft_env = make_v2_env(tmp_path / "draft", raw=raw_without_hooks())
    draft_snapshot = replace_queue_test(
        draft_env.snapshot,
        "q-v100",
        max_attempts_per_draft=5,
        min_interval_seconds=15,
    )
    t0 = draft_env.clock.now() + 1
    draft = await draft_env.service.create(
        draft_snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-clock-interval",
        now=t0,
    )
    first = await draft_env.service.test_draft(
        draft_snapshot, "alpaka", "rosi", draft.draft_id, 1, now=t0
    )
    assert first.status == "passed"
    t_back = t0 - 300
    with pytest.raises(PolicyError) as throttled:
        await draft_env.service.test_draft(
            draft_snapshot, "alpaka", "rosi", draft.draft_id, 1, now=t_back
        )
    assert throttled.value.code == "rate_limited"
    assert throttled.value.retry_after == 15
    retried = await draft_env.service.test_draft(
        draft_snapshot, "alpaka", "rosi", draft.draft_id, 1, now=t_back + 15
    )
    assert retried.status == "passed"

    queue_env = make_v2_env(tmp_path / "queue", raw=raw_without_hooks())
    queue_snapshot = replace_queue_test(
        queue_env.snapshot,
        "q-v100",
        max_attempts_per_draft=5,
        min_interval_seconds=15,
    )
    t0 = queue_env.clock.now() + 1
    first_queue = await queue_env.service.test_queue(
        queue_snapshot, "alpaka", "rosi", "q-v100", now=t0
    )
    assert first_queue.status == "passed"
    t_back = t0 - 300
    with pytest.raises(PolicyError) as queue_throttled:
        await queue_env.service.test_queue(
            queue_snapshot, "alpaka", "rosi", "q-v100", now=t_back
        )
    assert queue_throttled.value.code == "rate_limited"
    assert queue_throttled.value.retry_after == 15
    queue_retried = await queue_env.service.test_queue(
        queue_snapshot, "alpaka", "rosi", "q-v100", now=t_back + 15
    )
    assert queue_retried.status == "passed"


async def test_queue_test_operator_placement_inherits_and_admits_agent_override(
    tmp_path,
):
    raw = base_v2_raw()
    raw["targets"]["rosi"]["slurm"]["sbatch"]["constraint"] = "gpu&v100"
    raw["targets"]["rosi"]["slurm"]["sbatch"]["exclude"] = "gv[003-004]"
    env = make_v2_env(tmp_path, raw=raw)
    helper = _load_real_ops_helper()
    transport = RealHelperVerifyingTestOnlyTransport(helper)
    service = SlurmDraftService(
        transport=transport,
        job_store=env.store,
        rate_limiter=env.limiter,
        request_factory=request_factory,
        state_root=tmp_path / "state",
        clock=env.clock.now,
    )
    passed = await service.test_queue(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        environment="development",
        now=env.clock.now(),
    )
    assert passed.status == "passed", passed
    assert len(transport.requests) == 1
    _target, request = transport.requests[0]
    assert "--constraint=gpu&v100" in request.sbatch_argv
    assert "--exclude=gv[003-004]" in request.sbatch_argv
    assert request.constraints.constraint == "gpu&v100"
    assert request.constraints.exclude == "gv[003-004]"
    assert request.constraints.nodelist is None
    assert env.helper.test_only_requests == 0

    # Absent placement table (default allow) admits agent placement on the
    # queue test path and composes with the operator constraint.
    placed = await service.test_queue(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        environment="development",
        overrides={"constraint": "v100"},
        now=env.clock.now() + 1,
    )
    assert placed.status == "passed", placed
    assert len(transport.requests) == 2
    _target, placed_request = transport.requests[1]
    assert "--constraint=" in " ".join(placed_request.sbatch_argv)
    assert placed_request.constraints.constraint is not None
    assert "v100" in placed_request.constraints.constraint
    assert "--exclude=gv[003-004]" in placed_request.sbatch_argv
    assert placed_request.constraints.exclude == "gv[003-004]"
    assert set(placed_request.settings) == {"COMPUTEMCP_SRUN_ARGS"}
    assert all(
        not arg.startswith(("--constraint=", "--exclude=", "--nodelist="))
        for arg in placed_request.settings["COMPUTEMCP_SRUN_ARGS"].split("\n")
        if arg
    )
    assert env.helper.test_only_requests == 0


async def test_queue_test_placement_policy_deny_and_allowlist(tmp_path):
    from compute_mcp import placement as placement_module
    from compute_mcp.slurm_draft import (
        SlurmDraftService,
        _normalize_overrides,
        validate_sbatch_test_request,
    )

    helper = _load_real_ops_helper()

    def _service(raw, name):
        env = make_v2_env(tmp_path / name, raw=raw)
        transport = RealHelperVerifyingTestOnlyTransport(helper)
        service = SlurmDraftService(
            transport=transport,
            job_store=env.store,
            rate_limiter=env.limiter,
            request_factory=request_factory,
            state_root=tmp_path / f"state-{name}",
            clock=env.clock.now,
        )
        return env, service, transport

    deny_raw = base_v2_raw()
    deny_raw["targets"]["rosi"]["queues"]["q-v100"]["placement"] = {
        "mode": "deny"
    }
    env, service, transport = _service(deny_raw, "deny")
    for overrides in (
        {"constraint": "gpu"},
        {"exclude": "gv001"},
        {"nodelist": "gv001"},
    ):
        with pytest.raises(PolicyError) as denied:
            await service.test_queue(
                env.snapshot,
                "alpaka",
                "rosi",
                "q-v100",
                environment="development",
                overrides=overrides,
                now=env.clock.now(),
            )
        assert denied.value.code == "plan_invalid"
    assert transport.requests == []

    allowlist_raw = base_v2_raw()
    allowlist_raw["targets"]["rosi"]["queues"]["q-v100"]["placement"] = {
        "mode": "allowlist",
        "allowed-constraints": ["gpu"],
        "nodelist-nodes": ["gv001"],
        "excludable-nodes": ["gv003"],
    }
    env, service, transport = _service(allowlist_raw, "allowlist")
    for overrides in (
        {"constraint": "v100"},
        {"exclude": "gv001"},
        {"nodelist": "gv002"},
    ):
        with pytest.raises(PolicyError) as denied:
            await service.test_queue(
                env.snapshot,
                "alpaka",
                "rosi",
                "q-v100",
                environment="development",
                overrides=overrides,
                now=env.clock.now(),
            )
        assert denied.value.code in ("plan_invalid", "invalid_request")
    assert transport.requests == []
    accepted = await service.test_queue(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        environment="development",
        overrides={"constraint": "gpu", "exclude": "gv003"},
        now=env.clock.now() + 1,
    )
    assert accepted.status == "passed", accepted
    assert len(transport.requests) == 1
    _target, request = transport.requests[0]
    assert "--constraint=gpu" in request.sbatch_argv
    assert "--exclude=gv003" in request.sbatch_argv
    pinned = await service.test_queue(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        environment="development",
        overrides={"nodelist": "gv001"},
        now=env.clock.now() + 2,
    )
    assert pinned.status == "passed", pinned
    assert len(transport.requests) == 2
    _target, pinned_request = transport.requests[1]
    assert "--nodelist=gv001" in pinned_request.sbatch_argv

    # Explicit nulls, non-strings and invalid grammar are rejected at the
    # queue-test body boundary.
    for bad in (
        {"constraint": None},
        {"exclude": None},
        {"nodelist": None},
        {"constraint": 1},
        {"constraint": "gpu;evil"},
        {"exclude": "none"},
        {"nodelist": "gv*"},
    ):
        with pytest.raises(PolicyError) as bad_body:
            validate_sbatch_test_request(
                {"queue": "q-v100", "overrides": bad}
            )
        assert bad_body.value.code == "invalid_request"
    # Default normalizer context keeps rejecting placement for every other
    # caller (drafts, persisted revisions, shared, preset, stub).
    for key, value in (
        ("constraint", "gpu"),
        ("exclude", "gv001"),
        ("nodelist", "gv001"),
    ):
        with pytest.raises(PolicyError) as rejected:
            _normalize_overrides({key: value})
        assert rejected.value.code == "invalid_request"
        assert _normalize_overrides(
            {key: value}, allow_placement=True
        ) == {key: value}
    assert placement_module.PLACEMENT_OVERRIDE_KEYS == (
        "constraint",
        "exclude",
        "nodelist",
    )
    # Persisted draft revision revalidation keeps the closed default context.
    with pytest.raises(PolicyError) as persisted:
        env.service._validate_render_request_spec(
            {
                "spec": {
                    "overrides": {"constraint": "gpu"},
                    "walltime": None,
                    "walltime_minutes": None,
                }
            }
        )
    assert persisted.value.code == "invalid_request"


async def test_stub_queue_test_queue_rejects_placement_overrides(tmp_path):
    env = make_v2_env(tmp_path, raw=raw_without_hooks())
    # Queue "next" is a discovery-only StubQueue with a test grant.
    for overrides in (
        {"constraint": "gpu"},
        {"exclude": "gv001"},
        {"nodelist": "gv001"},
    ):
        with pytest.raises(PolicyError) as rejected:
            await env.service.test_queue(
                env.snapshot,
                "alpaka",
                "rosi",
                "next",
                overrides=overrides,
                now=env.clock.now(),
            )
        assert rejected.value.code == "invalid_request"
    assert env.helper.test_only_requests == 0
    assert_no_job_records(env.store)
    # Stub test without placement still reaches the helper with settings.
    passed = await env.service.test_queue(
        env.snapshot, "alpaka", "rosi", "next", now=env.clock.now() + 1
    )
    assert passed.status == "passed"
    assert env.helper.test_only_requests == 1
    request = env.helper.requests[0]
    assert set(request["settings"]) == {"COMPUTEMCP_SRUN_ARGS"}
    assert all(
        not arg.startswith(("--constraint=", "--exclude=", "--nodelist="))
        for arg in request["settings"]["COMPUTEMCP_SRUN_ARGS"].split("\n")
        if arg
    )


async def test_draft_create_rejects_placement_overrides(tmp_path):
    from compute_mcp.schemas.gateway import DraftCreateRequest

    env = make_v2_env(tmp_path, raw=raw_without_hooks())
    for key, value in (
        ("constraint", "gpu"),
        ("exclude", "gv001"),
        ("nodelist", "gv001"),
    ):
        with pytest.raises(PolicyError) as rejected:
            await env.service.create(
                env.snapshot,
                "alpaka",
                "rosi",
                "q-v100",
                "rosi-placement-draft",
                overrides={key: value},
                now=env.clock.now(),
            )
        assert rejected.value.code == "invalid_request"
        assert env.helper.test_only_requests == 0
        from pydantic import ValidationError

        with pytest.raises(ValidationError):
            DraftCreateRequest.model_validate(
                {
                    "partition": "gpu-v100-int",
                    "name": "rosi-placement-draft",
                    "overrides": {key: value},
                }
            )


async def test_draft_source_revision_and_fragment_include_queue_placement(
    tmp_path,
):
    association = {"account": "project123", "qos": "normal"}
    base_raw = raw_without_hooks()
    base_env = make_v2_env(tmp_path / "base", raw=base_raw)
    base_draft = await base_env.service.create(
        base_env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-placement",
        association=association,
        association_confirmed=True,
        now=base_env.clock.now(),
    )

    # The absent placement table is allow mode and carries no placement key.
    assert "placement" not in tomllib.loads(base_draft.artifacts.toml_fragment)[
        "targets"
    ]["rosi-placement"]["queues"]["q-v100"]

    # An explicit table with only mode="allow" is absent-equivalent: it keeps
    # the base source revision and omits the placement table from the fragment.
    explicit_allow_raw = raw_without_hooks()
    explicit_allow_raw["targets"]["rosi"]["queues"]["q-v100"]["placement"] = {
        "mode": "allow"
    }
    explicit_allow_env = make_v2_env(
        tmp_path / "explicit-allow", raw=explicit_allow_raw
    )
    explicit_allow_draft = await explicit_allow_env.service.create(
        explicit_allow_env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-placement",
        association=association,
        association_confirmed=True,
        now=explicit_allow_env.clock.now(),
    )
    assert explicit_allow_draft.source_revision == base_draft.source_revision
    assert "placement" not in tomllib.loads(
        explicit_allow_draft.artifacts.toml_fragment
    )["targets"]["rosi-placement"]["queues"]["q-v100"]
    merged_explicit_allow = validate_merged_artifact(
        tmp_path,
        explicit_allow_raw,
        explicit_allow_draft.artifacts.toml_fragment,
        explicit_allow_draft.artifacts.acl_patch,
        "rosi-placement",
    )
    explicit_allow_queue = merged_explicit_allow.targets[
        "rosi-placement"
    ].slurm_policy.queues["q-v100"]
    assert explicit_allow_queue.placement.mode == "allow"
    assert explicit_allow_queue.placement.allowed_constraints is None
    assert explicit_allow_queue.placement.nodelist_nodes is None
    assert explicit_allow_queue.placement.excludable_nodes is None

    # A present empty placement table defaults to legacy allowlist mode (deny)
    # and serializes its effective mode into source revision and fragment.
    empty_raw = raw_without_hooks()
    empty_raw["targets"]["rosi"]["queues"]["q-v100"]["placement"] = {}
    empty_env = make_v2_env(tmp_path / "empty", raw=empty_raw)
    empty_draft = await empty_env.service.create(
        empty_env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-placement",
        association=association,
        association_confirmed=True,
        now=empty_env.clock.now(),
    )
    assert empty_draft.source_revision != base_draft.source_revision
    empty_parsed = tomllib.loads(empty_draft.artifacts.toml_fragment)
    assert empty_parsed["targets"]["rosi-placement"]["queues"]["q-v100"][
        "placement"
    ] == {"mode": "allowlist"}

    raw = raw_without_hooks()
    raw["targets"]["rosi"]["queues"]["q-v100"]["placement"] = {
        "allowed-constraints": ["v100", "gpu"],
        "nodelist-nodes": ["gv002", "gv001"],
        "excludable-nodes": ["gv003"],
    }
    env = make_v2_env(tmp_path / "placement", raw=raw)
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-placement",
        association=association,
        association_confirmed=True,
        now=env.clock.now(),
    )
    assert draft.source_revision != base_draft.source_revision
    parsed = tomllib.loads(draft.artifacts.toml_fragment)
    placement = parsed["targets"]["rosi-placement"]["queues"]["q-v100"][
        "placement"
    ]
    assert placement == {
        "mode": "allowlist",
        "allowed-constraints": ["gpu", "v100"],
        "nodelist-nodes": ["gv001", "gv002"],
        "excludable-nodes": ["gv003"],
    }
    merged = validate_merged_artifact(
        tmp_path,
        raw,
        draft.artifacts.toml_fragment,
        draft.artifacts.acl_patch,
        "rosi-placement",
    )
    merged_queue = merged.targets["rosi-placement"].slurm_policy.queues["q-v100"]
    assert merged_queue.placement.allowed_constraints == ("gpu", "v100")
    assert merged_queue.placement.nodelist_nodes == ("gv001", "gv002")
    assert merged_queue.placement.excludable_nodes == ("gv003",)

    changed_raw = raw_without_hooks()
    changed_raw["targets"]["rosi"]["queues"]["q-v100"]["placement"] = {
        "allowed-constraints": ["gpu"],
        "nodelist-nodes": ["gv001"],
        "excludable-nodes": ["gv003"],
    }
    changed_env = make_v2_env(tmp_path / "changed", raw=changed_raw)
    changed_draft = await changed_env.service.create(
        changed_env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-placement",
        association=association,
        association_confirmed=True,
        now=changed_env.clock.now(),
    )
    assert changed_draft.source_revision != draft.source_revision
    assert changed_draft.source_revision != base_draft.source_revision

    # Allow-mode per-key opt-out and deny mode keep their mode in the fragment
    # and source revision, so allow/allowlist/deny policies never share one.
    allow_draft_revisions = {}
    for name, placement_raw, expected_fragment in (
        (
            "allow-optout",
            {"mode": "allow", "allowed-constraints": []},
            {"mode": "allow", "allowed-constraints": []},
        ),
        (
            "deny",
            {"mode": "deny"},
            {"mode": "deny"},
        ),
    ):
        mode_raw = raw_without_hooks()
        mode_raw["targets"]["rosi"]["queues"]["q-v100"]["placement"] = (
            placement_raw
        )
        mode_env = make_v2_env(tmp_path / name, raw=mode_raw)
        mode_draft = await mode_env.service.create(
            mode_env.snapshot,
            "alpaka",
            "rosi",
            "q-v100",
            "rosi-placement",
            association=association,
            association_confirmed=True,
            now=mode_env.clock.now(),
        )
        assert mode_draft.source_revision != base_draft.source_revision
        assert mode_draft.source_revision != draft.source_revision
        assert mode_draft.source_revision != empty_draft.source_revision
        parsed_mode = tomllib.loads(mode_draft.artifacts.toml_fragment)
        assert parsed_mode["targets"]["rosi-placement"]["queues"]["q-v100"][
            "placement"
        ] == expected_fragment
        merged_mode = validate_merged_artifact(
            tmp_path,
            mode_raw,
            mode_draft.artifacts.toml_fragment,
            mode_draft.artifacts.acl_patch,
            "rosi-placement",
        )
        mode_queue = merged_mode.targets["rosi-placement"].slurm_policy.queues[
            "q-v100"
        ]
        assert mode_queue.placement.mode == placement_raw["mode"]
        if placement_raw["mode"] == "allow":
            assert mode_queue.placement.allowed_constraints == ()
            assert mode_queue.placement.nodelist_nodes is None
            assert mode_queue.placement.excludable_nodes is None
        else:
            assert mode_queue.placement.allowed_constraints is None
            assert mode_queue.placement.nodelist_nodes is None
            assert mode_queue.placement.excludable_nodes is None
        allow_draft_revisions[name] = mode_draft.source_revision
    assert (
        allow_draft_revisions["allow-optout"]
        != allow_draft_revisions["deny"]
    )


async def test_draft_emits_default_five_operations_when_operations_omitted(
    tmp_path,
):
    association = {"account": "project123", "qos": "normal"}
    raw = raw_without_hooks()
    del raw["targets"]["rosi"]["slurm"]["inspect"]["operations"]
    env = make_v2_env(tmp_path / "default-ops", raw=raw)
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-default-ops",
        association=association,
        association_confirmed=True,
        now=env.clock.now(),
    )
    parsed = tomllib.loads(draft.artifacts.toml_fragment)
    ops = parsed["targets"]["rosi-default-ops"]["slurm"]["inspect"][
        "operations"
    ]
    assert ops == ["accounting", "diagnose", "jobs", "nodes", "partitions"]


async def test_draft_inherits_nodes_inspect_operation_only_when_source_enabled(
    tmp_path,
):
    association = {"account": "project123", "qos": "normal"}
    base_env = make_v2_env(tmp_path / "base", raw=raw_without_hooks())
    base_draft = await base_env.service.create(
        base_env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-nodes-base",
        association=association,
        association_confirmed=True,
        now=base_env.clock.now(),
    )
    base_parsed = tomllib.loads(base_draft.artifacts.toml_fragment)
    base_ops = base_parsed["targets"]["rosi-nodes-base"]["slurm"]["inspect"][
        "operations"
    ]
    assert base_ops == ["accounting", "diagnose", "jobs", "partitions"]
    assert "nodes" not in base_ops

    raw = raw_without_hooks()
    raw["targets"]["rosi"]["slurm"]["inspect"]["operations"].append("nodes")
    env = make_v2_env(tmp_path / "nodes", raw=raw)
    draft = await env.service.create(
        env.snapshot,
        "alpaka",
        "rosi",
        "q-v100",
        "rosi-nodes-enabled",
        association=association,
        association_confirmed=True,
        now=env.clock.now(),
    )
    parsed = tomllib.loads(draft.artifacts.toml_fragment)
    ops = parsed["targets"]["rosi-nodes-enabled"]["slurm"]["inspect"][
        "operations"
    ]
    assert ops == ["accounting", "diagnose", "jobs", "nodes", "partitions"]
    assert draft.source_revision != base_draft.source_revision
