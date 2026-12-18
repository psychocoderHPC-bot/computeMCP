# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Draft, discovery, TEST_ONLY orchestration and redaction tests (S4b).

Test names carry the acceptance IDs D01-D05, I02 and the E01/E02 preconditions.
All tests use the deterministic fake clock / recording helper fixtures and a
local transport stub; no SSH, scheduler, live cluster or real config is touched.
Every test also fails if any path invokes JobManager/submit or reserves a job.
"""

from __future__ import annotations

import asyncio
import base64
import copy
import dataclasses
import json
import os
import stat
from pathlib import Path
from types import SimpleNamespace

import pytest

from compute_mcp import jobs as jobs_module
from compute_mcp.config import load_config, parse_config
from compute_mcp.jobs import JobStore, RateLimiter
from compute_mcp.slurm_draft import (
    DRAFT_LIFETIME_MINUTES,
    DraftArtifacts,
    DraftRevision,
    SchedulerTestResult,
    SlurmDraftService,
    _MAX_ESTIMATED_START_EPOCH,
    _render_generic_toml,
    _sanitize_diagnostics,
    installer_preview,
    render_installer_artifacts,
    validate_sbatch_test_request,
)
from compute_mcp.slurm_policy import (
    PlanInput,
    PolicyError,
    PolicyRevision,
    resolve_effective_plan,
)
from fakes.slurm_ops import FakeClock, RecordingSlurmHelper

OBSERVED = "2023-11-14T22:13:20Z"


def base_raw() -> dict:
    return {
        "clients": {
            "A": {
                "token": "tok-secret-a",
                "targets": ["rosi", "source"],
                "job_limits": {"rosi": 2, "source": 0},
                "allowed_queues": {"rosi": ["short", "long"]},
                "slurm_discovery": {
                    "rosi": ["gpu-debug", "gpu-long", "gpu"],
                    "source": ["gpu-long"],
                },
                "slurm_tests": {"rosi": ["gpu-debug", "gpu-long", "gpu"]},
            },
            "B": {
                "token": "tok-secret-b",
                "targets": ["rosi", "source"],
                "job_limits": {"rosi": 0, "source": 0},
                "allowed_queues": {"rosi": ["short"]},
                "slurm_discovery": {"rosi": ["gpu-debug"]},
            },
            "S": {
                "token": "tok-secret-s",
                "targets": ["source"],
                "job_limits": {"source": 0},
                "slurm_discovery": {"source": ["gpu-long"]},
            },
        },
        "resource_pools": {
            "rosi-pool": {
                "max-active-jobs": 8,
                "max-total-nodes": 8,
                "max-total-gpus": 32,
                "max-total-cpus": 512,
                "max-total-memory": "1024000M",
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
                "node": {"cpus": 64, "gpus": 4, "memory": "64000M"},
                "allocation": {
                    "single-node": "gpu-proportional",
                    "multi-node": "full",
                    "max-nodes": 2,
                },
                "slurm": {
                    "resource-pool": "rosi-pool",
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
                    "srun": {"ntasks-per-node": 1},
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
                        "partitions": ["gpu-debug", "gpu-long", "gpu"],
                        "fields": [
                            "partition-limits",
                            "node-shapes",
                            "gpu-types",
                            "own-associations",
                        ],
                    },
                    "tests": {
                        "gpu-long": {
                            "pairs": [{"account": "proj-a", "qos": "normal"}],
                            "max-nodes": 1,
                            "max-gpus-per-node": 4,
                            "max-cpus-per-node": 64,
                            "max-mem-per-node": "64000M",
                            "max-time": "01:00:00",
                            "max-attempts-per-draft": 5,
                            "min-interval-seconds": 15,
                        },
                        "gpu": {
                            "pairs": [{"account": "proj", "qos": "normal"}],
                            "max-nodes": 2,
                            "max-gpus-per-node": 4,
                            "max-cpus-per-node": 64,
                            "max-mem-per-node": "64000M",
                            "max-time": "02:00:00",
                            "max-attempts-per-draft": 5,
                            "min-interval-seconds": 15,
                        },
                        "gpu-debug": {
                            "pairs": [{"account": "proj", "qos": "debug"}],
                            "max-nodes": 1,
                            "max-gpus-per-node": 1,
                            "max-cpus-per-node": 24,
                            "max-mem-per-node": "64000M",
                            "max-time": "00:30:00",
                            "max-attempts-per-draft": 5,
                            "min-interval-seconds": 15,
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
                            "max-cpus-per-node": 64,
                            "max-mem-per-node": "64000M",
                            "max-time": "08:00:00",
                            "default-time": "01:00:00",
                        },
                    },
                },
            },
            "source": {
                "transport": "direct",
                "user": "agent",
                "cluster_id": "source-cluster",
                "container": {
                    "runtime": "apptainer",
                    "storage-root": "/scratch/agent/computemcp",
                    "image": "docker://ubuntu:24.04",
                },
                "slurm": {
                    "discovery": {
                        "partitions": ["gpu-long"],
                        "fields": [
                            "partition-limits",
                            "node-shapes",
                            "gpu-types",
                        ],
                    },
                    "sbatch": {"partition": "gpu-debug", "ntasks-per-node": 1},
                    "srun": {"ntasks-per-node": 1},
                },
            },
        },
    }


def redaction_raw() -> dict:
    raw = base_raw()
    raw["targets"]["source"] = {
        "ssh_targets": ["source-login"],
        "user": "agent",
        "client_key": "/home/operator/.ssh/secret_key_path",
        "known_hosts": "/home/operator/.ssh/known_hosts_path",
        "host_key_sha256": "SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
        "route_host_key_sha256": "SHA256:ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789",
        "host_key_check": "on",
        "cluster_id": "source-cluster",
        "job_transport": "direct",
        "bundle": {
            "source": "computemcp-slurm",
            "deploy-dir": "/scratch/operator/bundle",
            "provision-env": ["module load secretmod"],
        },
        "container": {
            "runtime": "apptainer",
            "storage-root": "/scratch/operator/root",
            "image": "docker://ubuntu:24.04",
            "gpus": ["nvidia"],
            "host-home": "/scratch/operator/home",
            "sandbox": True,
            "build-location": "login",
        },
        "slurm": {
            "discovery": {
                "partitions": ["gpu-long"],
                "fields": ["partition-limits", "node-shapes", "gpu-types"],
            },
            "sbatch": {"partition": "gpu-debug", "ntasks-per-node": 1},
            "srun": {"ntasks-per-node": 1},
        },
    }
    return raw


def node_record(
    partition="gpu-long",
    node="n1",
    *,
    state="idle",
    cpus=64,
    memory_mib=64000,
    gpus=4,
    features=("gpu",),
):
    return {
        "partition": partition,
        "node": node,
        "state": state,
        "state_flags": [],
        "unavailable": False,
        "cpus": cpus,
        "memory_mib": memory_mib,
        "gres": f"gpu:a100:{gpus}" if gpus else "",
        "gpus": [{"type": "a100", "count": gpus}] if gpus else [],
        "gpu_count": gpus,
        "features": list(features),
        "partition_state": "up",
        "partition_unavailable": False,
        "partition_time_limit_minutes": 60,
        "partition_time_limit_unlimited": False,
        "partition_node_count": 1,
    }


def assoc_record(account, partition="gpu-long", qos="normal", default_qos=None):
    return {
        "source": "sacctmgr",
        "user": "alice",
        "account": account,
        "partition": partition,
        "qos": qos,
        "default_qos": default_qos or qos,
        "max_nodes": 4,
        "max_nodes_unlimited": False,
    }


def result(records=(), *, status="ok", code="ok"):
    return SimpleNamespace(
        status=status,
        code=code,
        records=tuple(records),
        observed_at=OBSERVED,
        parser_version="stub-1",
        remote_cost=1,
    )


def request_factory(
    *, request_id, op, kind, filters, timeout_s, max_output_bytes
):
    return SimpleNamespace(
        request_id=request_id,
        op=op,
        kind=kind,
        filters=SimpleNamespace(**filters),
        timeout_s=timeout_s,
        max_output_bytes=max_output_bytes,
    )


class StubTransport:
    """Inspection + TEST_ONLY transport double; optional RecordingSlurmHelper."""

    def __init__(self, *, handler=None, helper=None, capabilities=None):
        self.handler = handler
        self.helper = helper
        self.capabilities_override = capabilities
        self.inspect_calls: list[SimpleNamespace] = []
        self.test_calls: list[tuple[object, object]] = []
        self.plan_calls: list[tuple] = []

    async def inspect(self, target, request):
        self.inspect_calls.append(
            SimpleNamespace(target=target, request=request)
        )
        if self.handler is not None:
            outcome = self.handler(target, request)
            if asyncio.iscoroutine(outcome):
                outcome = await outcome
            return outcome
        return result([])

    def capabilities(self, target):
        if self.capabilities_override is not None:
            if callable(self.capabilities_override):
                return self.capabilities_override(target)
            return self.capabilities_override
        if self.helper is not None:
            available = (
                self.helper.protocol >= 3
                and "TEST_ONLY" in self.helper.capabilities
            )
            ops = frozenset(self.helper.capabilities) if available else frozenset()
            return SimpleNamespace(
                operations=ops,
                capabilities=ops,
                inspect_operations=frozenset({"partitions"}),
                available=available,
                environment_support=True,
                stdout_stderr_separated=True,
                test_only_estimate=True,
                build_manifest_v2=True,
            )
        ops = frozenset({"INSPECT", "TEST_ONLY"})
        return SimpleNamespace(
            operations=ops,
            capabilities=ops,
            inspect_operations=frozenset({"partitions"}),
            available=True,
            environment_support=True,
            stdout_stderr_separated=True,
            test_only_estimate=True,
            build_manifest_v2=True,
        )

    async def test_only(self, target, request):
        self.test_calls.append((target, request))
        if self.helper is None:
            return result(
                [
                    {
                        "submitted": False,
                        "test_only": True,
                        "exit_status": 0,
                        "diagnostics": [],
                    }
                ],
                code="test_passed",
            )
        constraints = request.constraints
        payload = {
            "protocol_version": 1,
            "request_id": request.request_id,
            "op": "TEST_ONLY",
            "plan_digest": request.plan_digest,
            "renderer_revision": request.renderer_revision,
            "sbatch_argv": list(request.sbatch_argv),
            "sbatch_script": base64.b64encode(
                request.sbatch_script
                if isinstance(request.sbatch_script, bytes)
                else str(request.sbatch_script).encode("utf-8")
            ).decode("ascii"),
            "constraints": {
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
            },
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


class PlanStubTransport(StubTransport):
    """Exposes ``test_plan`` to exercise the SlurmOpsTransport dedicated path."""

    async def test_plan(self, target, plan, *, request_id, rendered=None, timeout=None):
        self.plan_calls.append((target, plan, request_id, rendered))
        rendered_obj = rendered if rendered is not None else plan.rendered
        constraints = {
            "account": plan.association.account,
            "partition": plan.partition,
            "qos": plan.association.qos,
            "time_minutes": plan.walltime_minutes,
            "nodes": plan.resources.nodes,
            "gpus_per_node": plan.node_shape.gpus,
            "cpus_per_node": plan.node_shape.cpus,
            "mem_mib_per_node": plan.node_shape.memory_mib,
            "use_site_account": plan.association.use_site_account,
            "use_site_qos": plan.association.use_site_qos,
        }
        request = SimpleNamespace(
            request_id=request_id,
            op="TEST_ONLY",
            plan_digest=plan.plan_digest,
            renderer_revision=rendered_obj.renderer_revision,
            sbatch_argv=tuple(rendered_obj.sbatch_argv),
            sbatch_script=rendered_obj.sbatch_script or b"",
            constraints=SimpleNamespace(**constraints),
        )
        return await self.test_only(target, request)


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


def helper_rejected(
    helper: RecordingSlurmHelper,
    *,
    code="unsupported_gres",
    diagnostics=("unsupported gres gpu:a100:2",),
):
    helper.set_result(
        "TEST_ONLY",
        status="rejected",
        code=code,
        records=[
            {
                "submitted": False,
                "test_only": True,
                "exit_status": 1,
                "diagnostics": list(diagnostics),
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


def make_env(
    tmp_path,
    *,
    raw=None,
    records=None,
    inspection_handler=None,
    helper=None,
    transport_cls=StubTransport,
    rate_limiter=True,
    max_tests_per_minute=None,
):
    raw = copy.deepcopy(raw if raw is not None else base_raw())
    if max_tests_per_minute is not None:
        raw["resource_pools"]["rosi-pool"][
            "max-tests-per-minute"
        ] = max_tests_per_minute
    cfg = parse_config(raw)
    snapshot = cfg.policy_snapshot
    assert snapshot is not None
    store = JobStore(tmp_path / "state")
    limiter = RateLimiter(tmp_path / "state", snapshot) if rate_limiter else None
    clock = FakeClock()
    helper = helper if helper is not None else RecordingSlurmHelper(clock=clock)
    helper_passed(helper)
    records = records if records is not None else [node_record()]

    def default_handler(target, request):
        if inspection_handler is not None:
            return inspection_handler(target, request)
        return result(records)

    transport = transport_cls(handler=default_handler, helper=helper)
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


async def create_default_draft(env, *, principal="A", source="rosi", name=None, **kwargs):
    return await env.service.create(
        env.snapshot,
        principal,
        source,
        "gpu-long",
        name or "rosi-long",
        association=kwargs.pop("association", {"account": "proj-a", "qos": "normal"}),
        overrides=kwargs.pop("overrides", {"gpus-per-node": 2}),
        walltime=kwargs.pop("walltime", "00:10:00"),
        now=kwargs.pop("now", env.clock.now()),
        **kwargs,
    )


# ---------------------------------------------------------------------------
# D01
# ---------------------------------------------------------------------------


async def test_d01_discovery_only_source_draft_offline_second_client_denied(tmp_path):
    env = make_env(tmp_path)
    assert env.snapshot.targets["source"].queues == {}
    revision_before = env.snapshot.revision

    draft = await env.service.create(
        env.snapshot,
        "S",
        "source",
        "gpu-long",
        "source-long",
        now=env.clock.now(),
    )
    assert isinstance(draft, DraftRevision)
    assert draft.draft_id.startswith("draft-")
    assert "source-long" not in draft.draft_id
    assert "gpu-long" not in draft.draft_id
    assert draft.revision == 1
    assert draft.source_target == "source"
    assert draft.partition == "gpu-long"
    assert draft.name == "source-long"
    assert draft.observed_at == OBSERVED
    assert draft.policy_revision == revision_before
    assert draft.expires_at == env.clock.now() + DRAFT_LIFETIME_MINUTES * 60
    assert draft.digest.startswith("sha256:")
    assert draft.artifacts.toml_fragment
    assert "[targets.source-long]" in draft.artifacts.toml_fragment
    assert "[targets.source-long.slurm.queues.gpu-long]" in draft.artifacts.toml_fragment
    assert draft.artifacts.acl_patch and draft.artifacts.report
    assert draft.status == "incomplete"
    assert "missing_association" in draft.unresolved
    assert "resource_pool_budget_proposed" in draft.unresolved
    # Offline discovery only: no allocation/test/submit commands.
    assert env.helper.requests == []
    assert env.helper.real_submissions == 0
    assert all(
        call.request.kind in ("discover_partitions",)
        for call in env.transport.inspect_calls
    )
    assert_no_job_records(env.store)
    assert "rosi-long" not in env.snapshot.config.targets
    assert env.snapshot.revision == revision_before

    # Second client cannot read/export/test the draft.
    with pytest.raises(PolicyError) as missing:
        env.service.get("B", "draft-" + "0" * 24)
    with pytest.raises(PolicyError) as denied:
        env.service.get("B", draft.draft_id)
    assert denied.value.code == missing.value.code == "not_found"
    assert denied.value.safe_message == missing.value.safe_message
    with pytest.raises(PolicyError) as denied_test:
        await env.service.test_draft(
            env.snapshot, "B", "source", draft.draft_id, 1, now=env.clock.now()
        )
    assert denied_test.value.code == "not_found"
    with pytest.raises(PolicyError) as denied_export:
        env.service.render_installer_artifacts(
            draft, principal="B", now=env.clock.now()
        )
    assert denied_export.value.code == "not_found"
    # B has no discovery grant at all on source; hidden and absent rosi
    # partitions are identical and denial reveals no inventory.
    with pytest.raises(PolicyError) as no_discovery:
        await env.service.create(
            env.snapshot, "B", "source", "gpu-long", "b-long", now=env.clock.now()
        )
    assert no_discovery.value.code == "operation_denied"
    calls_after = len(env.transport.inspect_calls)
    with pytest.raises(PolicyError) as hidden_create:
        await env.service.create(
            env.snapshot, "B", "rosi", "gpu-long", "b-long", now=env.clock.now()
        )
    with pytest.raises(PolicyError) as absent_create:
        await env.service.create(
            env.snapshot, "B", "rosi", "no-such", "b-long", now=env.clock.now()
        )
    assert hidden_create.value.code == absent_create.value.code == "not_found"
    assert hidden_create.value.safe_message == absent_create.value.safe_message
    assert len(env.transport.inspect_calls) == calls_after == 1


async def test_d01_invalid_source_conflicting_target_and_bad_inputs_no_rpc(tmp_path):
    env = make_env(tmp_path)
    calls_before = len(env.transport.inspect_calls)
    with pytest.raises(PolicyError) as conflict:
        await env.service.create(
            env.snapshot,
            "A",
            "rosi",
            "gpu-long",
            "rosi",
            association={"account": "proj-a", "qos": "normal"},
            now=env.clock.now(),
        )
    assert conflict.value.code == "conflict"
    with pytest.raises(PolicyError) as no_source:
        await env.service.create(
            env.snapshot, "A", "nope", "gpu-long", "new-target", now=env.clock.now()
        )
    assert no_source.value.code == "not_found"
    with pytest.raises(PolicyError) as bad_partition:
        await env.service.create(
            env.snapshot, "A", "rosi", "../gpu", "new-target", now=env.clock.now()
        )
    assert bad_partition.value.code == "invalid_request"
    with pytest.raises(PolicyError) as bad_name:
        await env.service.create(
            env.snapshot, "A", "rosi", "gpu-long", "../evil", now=env.clock.now()
        )
    assert bad_name.value.code == "invalid_request"
    with pytest.raises(PolicyError) as bad_override:
        await env.service.create(
            env.snapshot,
            "A",
            "rosi",
            "gpu-long",
            "new-target",
            overrides={"wrap": "true"},
            now=env.clock.now(),
        )
    assert bad_override.value.code == "invalid_request"
    assert len(env.transport.inspect_calls) == calls_before
    assert env.helper.requests == []


# ---------------------------------------------------------------------------
# D02
# ---------------------------------------------------------------------------


async def test_d02_gpu_representation_rejected_then_second_revision_passes_round_trip(
    tmp_path,
):
    env = make_env(tmp_path)
    helper_rejected(env.helper)
    first = await create_default_draft(env)
    assert first.status == "complete"
    assert first.artifacts.installer is not None
    assert 'gpus-per-node = "gres"' in first.artifacts.toml_fragment

    result1 = await env.service.test_draft(
        env.snapshot, "A", "rosi", first.draft_id, 1, now=env.clock.now()
    )
    assert result1.status == "rejected"
    assert result1.policy_valid is True
    assert result1.submitted is False
    assert result1.resources_allocated is False
    assert result1.authorization_guaranteed is False
    assert result1.plan_digest.startswith("sha256:")
    assert any(
        entry.get("code") == "unsupported_gres"
        for entry in result1.diagnostics
    )
    assert env.helper.test_only_requests == 1
    assert env.helper.real_submissions == 0
    assert env.helper.submission_requests == 0
    assert all(
        "--test-only" in req["sbatch_argv"] for req in env.helper.requests
    )
    assert all(
        "--parsable" not in req["sbatch_argv"] for req in env.helper.requests
    )

    view1 = env.service.get("A", first.draft_id, 1, now=env.clock.now())
    assert view1.status == "incomplete"
    assert view1.tested_shapes == ()
    with pytest.raises(PolicyError) as invalidated:
        await env.service.test_draft(
            env.snapshot, "A", "rosi", first.draft_id, 1, now=env.clock.now()
        )
    assert invalidated.value.code == "draft_invalidated"
    assert env.helper.test_only_requests == 1

    # Second revision within the shared attempt budget switches the approved
    # GPU representation after the evidenced rejection.
    env.clock.advance(16)
    helper_passed(env.helper)
    second = await env.service.create(
        env.snapshot,
        "A",
        "rosi",
        "gpu-long",
        "rosi-long",
        association={"account": "proj-a", "qos": "normal"},
        overrides={"gpus-per-node": 2},
        walltime="00:10:00",
        previous=first.draft_id,
        now=env.clock.now(),
    )
    assert second.revision == 2
    assert second.digest != first.digest
    assert second.artifacts.toml_fragment != first.artifacts.toml_fragment
    assert 'gpus-per-node = "gpus-per-node"' in second.artifacts.toml_fragment
    assert "switched GPU representation" in second.artifacts.report

    result2 = await env.service.test_draft(
        env.snapshot, "A", "rosi", second.draft_id, 2, now=env.clock.now()
    )
    result2_dict = result2.to_dict()
    assert result2.status == "passed"
    assert result2.policy_valid is True
    assert result2_dict["submitted"] is False
    assert result2_dict["resources_allocated"] is False
    assert result2_dict["authorization_guaranteed"] is False
    assert "job_id" not in result2_dict
    assert result2.tested_at == "2023-11-14T22:13:36Z"
    assert result2.estimated_start is None
    assert env.helper.test_only_requests == 2
    assert env.helper.real_submissions == 0
    assert env.helper.submission_requests == 0
    argv = env.helper.requests[-1]["sbatch_argv"]
    assert "--gpus-per-node=2" in argv
    assert argv[-1] == "--test-only"
    assert "--parsable" not in argv

    view2 = env.service.get("A", second.draft_id, 2, now=env.clock.now())
    assert view2.status == "complete"
    assert len(view2.tested_shapes) == 1
    assert "gpus=2" in view2.tested_shapes[0]
    validation = await env.service.validate_offline(
        view2, principal="A", now=env.clock.now()
    )
    assert validation["syntax_ok"] is True
    assert validation["plan_valid"] is True
    assert validation["toml_round_trip"] is True
    assert validation["deployable"] is True
    assert validation["tested_match"] is True
    assert validation["plan_digest"] == validation["tested_digest"]
    assert validation["plan_digest"] == result2.plan_digest
    assert validation["issues"] == []
    assert validation["tested_shapes"] == list(view2.tested_shapes)
    assert_no_job_records(env.store)
    # The source config/snapshot was never mutated.
    assert env.snapshot.revision == view2.policy_revision
    assert "rosi-long" not in env.snapshot.config.targets


async def test_d02_attempt_budget_shared_across_revisions_zero_submissions(tmp_path):
    env = make_env(tmp_path)
    helper_rejected(env.helper)
    draft = await create_default_draft(env)
    previous = draft.draft_id
    revision = 1
    for attempt in range(5):
        if attempt > 0:
            env.clock.advance(16)
            rev_obj = await env.service.create(
                env.snapshot,
                "A",
                "rosi",
                "gpu-long",
                "rosi-long",
                association={"account": "proj-a", "qos": "normal"},
                overrides={"gpus-per-node": 2},
                walltime="00:10:00",
                previous=previous,
                now=env.clock.now(),
            )
            revision = rev_obj.revision
        if attempt > 0:
            env.clock.advance(16)
        outcome = await env.service.test_draft(
            env.snapshot, "A", "rosi", previous, revision, now=env.clock.now()
        )
        assert outcome.status == "rejected"
    assert env.helper.test_only_requests == 5
    env.clock.advance(16)
    rev6 = await env.service.create(
        env.snapshot,
        "A",
        "rosi",
        "gpu-long",
        "rosi-long",
        association={"account": "proj-a", "qos": "normal"},
        overrides={"gpus-per-node": 2},
        walltime="00:10:00",
        previous=previous,
        now=env.clock.now(),
    )
    with pytest.raises(PolicyError) as exhausted:
        await env.service.test_draft(
            env.snapshot, "A", "rosi", previous, rev6.revision, now=env.clock.now()
        )
    assert exhausted.value.code == "test_attempts_exhausted"
    assert env.helper.test_only_requests == 5
    assert env.helper.real_submissions == 0
    assert_no_job_records(env.store)


# ---------------------------------------------------------------------------
# D03
# ---------------------------------------------------------------------------


async def test_d03_missing_grants_invalid_pair_and_policy_change_no_rpc(tmp_path):
    env = make_env(tmp_path)
    helper_passed(env.helper)
    draft = await create_default_draft(env)
    passed = await env.service.test_draft(
        env.snapshot, "A", "rosi", draft.draft_id, 1, now=env.clock.now()
    )
    assert passed.status == "passed"
    before_calls = env.helper.test_only_requests

    # Invalid association pair is rejected at creation before any RPC.
    env.clock.advance(16)
    with pytest.raises(PolicyError) as invalid_pair:
        await env.service.create(
            env.snapshot,
            "A",
            "rosi",
            "gpu-long",
            "other-long",
            association={"account": "proj-x", "qos": "normal"},
            now=env.clock.now(),
        )
    assert invalid_pair.value.code == "operation_denied"
    assert env.helper.test_only_requests == before_calls

    # Missing test grant: denied before any RPC and stale success cleared.
    no_tests_raw = copy.deepcopy(base_raw())
    no_tests_raw["clients"]["A"].pop("slurm_tests")
    no_tests_snap = parse_config(no_tests_raw).policy_snapshot
    with pytest.raises(PolicyError) as no_grant:
        await env.service.test_draft(
            no_tests_snap,
            "A",
            "rosi",
            draft.draft_id,
            1,
            now=env.clock.now(),
        )
    assert no_grant.value.code == "operation_denied"
    assert env.helper.test_only_requests == before_calls
    assert (
        env.service.get("A", draft.draft_id, 1, now=env.clock.now()).tested_shapes
        == ()
    )

    # Missing discovery grant: hidden partition semantics and no RPC.
    no_disc_raw = copy.deepcopy(base_raw())
    no_disc_raw["clients"]["A"]["slurm_discovery"] = {"rosi": ["gpu-debug"]}
    no_disc_snap = parse_config(no_disc_raw).policy_snapshot
    with pytest.raises(PolicyError) as no_disc:
        await env.service.test_draft(
            no_disc_snap,
            "A",
            "rosi",
            draft.draft_id,
            1,
            now=env.clock.now(),
        )
    assert no_disc.value.code == "not_found"
    assert env.helper.test_only_requests == before_calls

    # Narrowed policy (pair removed) invalidates the earlier success.
    env2 = make_env(tmp_path / "narrow")
    draft2 = await create_default_draft(env2)
    assert (
        await env2.service.test_draft(
            env2.snapshot,
            "A",
            "rosi",
            draft2.draft_id,
            1,
            now=env2.clock.now(),
        )
    ).status == "passed"
    narrow_raw = copy.deepcopy(base_raw())
    narrow_raw["targets"]["rosi"]["slurm"]["tests"]["gpu-long"]["pairs"] = [
        {"account": "proj-z", "qos": "normal"}
    ]
    narrow_snap = parse_config(narrow_raw).policy_snapshot
    assert narrow_snap.revision != env2.snapshot.revision
    calls2 = env2.helper.test_only_requests
    with pytest.raises(PolicyError) as revoked_pair:
        await env2.service.test_draft(
            narrow_snap,
            "A",
            "rosi",
            draft2.draft_id,
            1,
            now=env2.clock.now(),
        )
    assert revoked_pair.value.code == "operation_denied"
    assert env2.helper.test_only_requests == calls2
    assert (
        env2.service.get(
            "A", draft2.draft_id, 1, now=env2.clock.now()
        ).tested_shapes
        == ()
    )
    with pytest.raises(PolicyError) as stale_export:
        env2.service.render_installer_artifacts(
            draft2,
            now=env2.clock.now(),
            snapshot=narrow_snap,
        )
    assert stale_export.value.code == "stale_policy"
    assert env2.helper.real_submissions == 0


async def test_d03_edited_revision_expired_revoked_and_unsupported_site(tmp_path):
    env = make_env(tmp_path)
    helper_passed(env.helper)
    draft = await create_default_draft(env)
    passed = await env.service.test_draft(
        env.snapshot, "A", "rosi", draft.draft_id, 1, now=env.clock.now()
    )
    assert passed.status == "passed"

    # An edited DraftRevision object is rejected by digest/binding checks.
    tampered = dataclasses.replace(
        draft,
        artifacts=dataclasses.replace(
            draft.artifacts,
            toml_fragment=draft.artifacts.toml_fragment.replace(
                'gpus-per-node = "gres"', 'gpus-per-node = "gpus-per-node"'
            ),
        ),
    )
    with pytest.raises(PolicyError) as edited:
        env.service.render_installer_artifacts(tampered, now=env.clock.now())
    assert edited.value.code == "stale_draft"

    # An edited stored revision is detected before any RPC.
    store_file = tmp_path / "state" / "drafts" / f"{draft.draft_id}.json"
    payload = json.loads(store_file.read_text())
    payload["revisions"]["1"]["render"]["fragment_public"] = payload[
        "revisions"
    ]["1"]["render"]["fragment_public"].replace(
        "max-nodes = 1", "max-nodes = 2"
    )
    store_file.write_text(json.dumps(payload))
    calls_before = env.helper.test_only_requests
    with pytest.raises(PolicyError) as stored_edit:
        await env.service.test_draft(
            env.snapshot, "A", "rosi", draft.draft_id, 1, now=env.clock.now()
        )
    assert stored_edit.value.code == "stale_draft"
    assert env.helper.test_only_requests == calls_before

    # Unsupported site: prior success is invalidated and no fallback submit.
    env2 = make_env(tmp_path / "site")
    draft2 = await create_default_draft(env2)
    assert (
        await env2.service.test_draft(
            env2.snapshot,
            "A",
            "rosi",
            draft2.draft_id,
            1,
            now=env2.clock.now(),
        )
    ).status == "passed"
    env2.transport.capabilities_override = SimpleNamespace(
        operations=frozenset({"INSPECT"}),
        capabilities=frozenset({"INSPECT"}),
        available=True,
    )
    calls2 = env2.helper.test_only_requests
    unsupported = await env2.service.test_draft(
        env2.snapshot,
        "A",
        "rosi",
        draft2.draft_id,
        1,
        now=env2.clock.now(),
    )
    assert unsupported.status == "unsupported"
    assert unsupported.policy_valid is True
    assert unsupported.submitted is False
    assert unsupported.resources_allocated is False
    assert unsupported.authorization_guaranteed is False
    assert env2.helper.test_only_requests == calls2
    assert env2.helper.real_submissions == 0
    view_unsupported = env2.service.get(
        "A", draft2.draft_id, 1, now=env2.clock.now()
    )
    assert view_unsupported.tested_shapes == ()
    assert view_unsupported.status == "incomplete"

    # Expired draft cannot be tested/exported; success is gone.
    env3 = make_env(tmp_path / "expiry")
    draft3 = await create_default_draft(env3)
    assert (
        await env3.service.test_draft(
            env3.snapshot,
            "A",
            "rosi",
            draft3.draft_id,
            1,
            now=env3.clock.now(),
        )
    ).status == "passed"
    env3.clock.advance(DRAFT_LIFETIME_MINUTES * 60 + 1)
    expired = env3.service.get(
        "A", draft3.draft_id, 1, now=env3.clock.now()
    )
    assert expired.status == "expired"
    assert expired.tested_shapes == ()
    with pytest.raises(PolicyError) as expired_test:
        await env3.service.test_draft(
            env3.snapshot,
            "A",
            "rosi",
            draft3.draft_id,
            1,
            now=env3.clock.now(),
        )
    assert expired_test.value.code == "draft_expired"
    with pytest.raises(PolicyError) as expired_export:
        env3.service.render_installer_artifacts(
            draft3, now=env3.clock.now()
        )
    assert expired_export.value.code == "draft_expired"

    # Revoked draft cannot be tested/exported.
    env4 = make_env(tmp_path / "revoke")
    draft4 = await create_default_draft(env4)
    revoked = env4.service.revoke("A", draft4.draft_id, now=env4.clock.now())
    assert revoked.status == "revoked"
    assert revoked.tested_shapes == ()
    with pytest.raises(PolicyError) as revoked_test:
        await env4.service.test_draft(
            env4.snapshot,
            "A",
            "rosi",
            draft4.draft_id,
            1,
            now=env4.clock.now(),
        )
    assert revoked_test.value.code == "draft_revoked"
    with pytest.raises(PolicyError) as revoked_export:
        env4.service.render_installer_artifacts(
            draft4, now=env4.clock.now()
        )
    assert revoked_export.value.code == "draft_revoked"


async def test_d03_site_default_draft_uses_plan_flags_without_fabrication(tmp_path):
    env = make_env(tmp_path)
    helper_passed(env.helper)
    draft = await env.service.create(
        env.snapshot,
        "A",
        "rosi",
        "gpu-long",
        "site-default-long",
        association={"use-site-account": True, "qos": "normal"},
        now=env.clock.now(),
    )
    assert draft.status == "complete"
    assert "use-site-account = true" in draft.artifacts.toml_fragment
    assert 'qos = "normal"' in draft.artifacts.toml_fragment
    assert 'account = "proj-a"' not in draft.artifacts.toml_fragment
    assert "association_site_default=explicit" in draft.artifacts.report
    outcome = await env.service.test_draft(
        env.snapshot, "A", "rosi", draft.draft_id, 1, now=env.clock.now()
    )
    assert outcome.status == "passed"
    argv = env.helper.requests[-1]["sbatch_argv"]
    assert "--test-only" in argv
    assert not any(
        arg == "--account" or arg.startswith("--account=") or arg == "-A"
        for arg in argv
    )
    assert "--qos=normal" in argv
    validation = await env.service.validate_offline(
        draft, principal="A", now=env.clock.now()
    )
    assert validation["tested_match"] is True
    assert validation["plan_summary"]["association"]["use_site_account"] is True
    assert validation["plan_summary"]["association"]["account"] is None
    assert env.helper.real_submissions == 0


# ---------------------------------------------------------------------------
# D04
# ---------------------------------------------------------------------------


async def test_d04_dedicated_test_only_for_configured_queue_and_draft(tmp_path):
    env = make_env(tmp_path)
    helper_passed(env.helper)
    queue_result = await env.service.test_queue(
        env.snapshot,
        "A",
        "rosi",
        "long",
        walltime="00:10:00",
        overrides={"gpus-per-node": 1},
        now=env.clock.now(),
    )
    assert queue_result.status == "passed"
    assert queue_result.policy_valid is True
    assert queue_result.submitted is False
    assert queue_result.resources_allocated is False
    assert queue_result.authorization_guaranteed is False
    expected_plan = resolve_effective_plan(
        env.snapshot,
        PlanInput(
            principal="A",
            target="rosi",
            kind="private",
            queue="long",
            walltime="00:10:00",
            overrides={"gpus-per-node": 1},
        ),
        mode="test",
    )
    assert queue_result.plan_digest == expected_plan.plan_digest
    assert env.helper.test_only_requests == 1
    assert env.helper.submission_requests == 0
    assert env.helper.real_submissions == 0
    request = env.helper.requests[0]
    assert request["op"] == "TEST_ONLY"
    assert "--test-only" in request["sbatch_argv"]
    assert "--parsable" not in request["sbatch_argv"]
    assert request["constraints"]["partition"] == "gpu"
    assert request["constraints"]["account"] == "proj"
    assert request["constraints"]["qos"] == "normal"

    env.clock.advance(16)
    draft = await create_default_draft(env)
    draft_result = await env.service.test_draft(
        env.snapshot, "A", "rosi", draft.draft_id, 1, now=env.clock.now()
    )
    assert draft_result.status == "passed"
    assert draft_result.submitted is False
    assert draft_result.resources_allocated is False
    assert draft_result.authorization_guaranteed is False
    assert env.helper.test_only_requests == 2
    assert env.helper.submission_requests == 0
    assert env.helper.real_submissions == 0
    assert all(
        req.get("op") == "TEST_ONLY" for req in env.helper.requests
    )
    for req in env.helper.requests:
        assert "--test-only" in req["sbatch_argv"]
    for invocation in env.helper.invocations:
        invocation.assert_no_host_shell()
    assert_no_job_records(env.store)


async def test_d04_test_plan_path_and_mixed_payload_rejection(tmp_path):
    env = make_env(tmp_path, transport_cls=PlanStubTransport)
    helper_passed(env.helper)
    outcome = await env.service.test_queue(
        env.snapshot, "A", "rosi", "long", now=env.clock.now()
    )
    assert outcome.status == "passed"
    assert len(env.transport.plan_calls) == 1
    target, plan, request_id, rendered = env.transport.plan_calls[0]
    assert target.name == "rosi"
    assert plan.plan_digest == outcome.plan_digest
    assert rendered.mode == "test_only"
    assert rendered.sbatch_argv[-1] == "--test-only"
    assert request_id.startswith("test-")
    assert env.helper.test_only_requests == 1
    assert env.helper.submission_requests == 0
    assert env.helper.real_submissions == 0

    with pytest.raises(PolicyError) as mixed:
        validate_sbatch_test_request(
            {"draft_id": "draft-" + "a" * 24, "revision": 1, "queue": "long"}
        )
    assert mixed.value.code == "invalid_request"
    with pytest.raises(PolicyError) as extra:
        validate_sbatch_test_request({"queue": "long", "extra": True})
    assert extra.value.code == "invalid_request"
    with pytest.raises(PolicyError) as neither:
        validate_sbatch_test_request({})
    assert neither.value.code == "invalid_request"
    with pytest.raises(PolicyError) as bool_revision:
        validate_sbatch_test_request(
            {"draft_id": "draft-" + "a" * 24, "revision": True}
        )
    assert bool_revision.value.code == "invalid_request"
    parsed = validate_sbatch_test_request(
        {"queue": "long", "walltime": "00:10:00", "overrides": {"gpus-per-node": 1}}
    )
    assert parsed == {
        "mode": "queue",
        "queue": "long",
        "walltime": "00:10:00",
        "overrides": {"gpus-per-node": 1},
    }
    assert env.helper.test_only_requests == 1


async def test_d04_rate_limiter_min_interval_and_queue_attempt_bounds(tmp_path):
    # Shared rate limiter: max-tests-per-minute = 1 denies a second probe even
    # after the 15 s min-interval has passed, before any transport call.
    env_rate = make_env(tmp_path / "rate", max_tests_per_minute=1)
    helper_passed(env_rate.helper)
    first = await env_rate.service.test_queue(
        env_rate.snapshot, "A", "rosi", "long", now=env_rate.clock.now()
    )
    assert first.status == "passed"
    env_rate.clock.advance(16)
    with pytest.raises(PolicyError) as limited:
        await env_rate.service.test_queue(
            env_rate.snapshot, "A", "rosi", "long", now=env_rate.clock.now()
        )
    assert limited.value.code == "rate_limited"
    assert limited.value.retry_after is not None
    assert 1 <= limited.value.retry_after <= 60
    assert env_rate.helper.test_only_requests == 1

    # Min interval + rolling queue-probe allowance (5 per draft-lifetime window).
    env = make_env(tmp_path / "bounds", max_tests_per_minute=100)
    helper_passed(env.helper)
    assert (
        await env.service.test_queue(
            env.snapshot, "A", "rosi", "long", now=env.clock.now()
        )
    ).status == "passed"
    with pytest.raises(PolicyError) as interval:
        await env.service.test_queue(
            env.snapshot, "A", "rosi", "long", now=env.clock.now()
        )
    assert interval.value.code == "rate_limited"
    assert interval.value.retry_after == 15
    assert env.helper.test_only_requests == 1
    for _ in range(4):
        env.clock.advance(16)
        assert (
            await env.service.test_queue(
                env.snapshot, "A", "rosi", "long", now=env.clock.now()
            )
        ).status == "passed"
    assert env.helper.test_only_requests == 5
    env.clock.advance(16)
    with pytest.raises(PolicyError) as exhausted:
        await env.service.test_queue(
            env.snapshot, "A", "rosi", "long", now=env.clock.now()
        )
    assert exhausted.value.code == "test_attempts_exhausted"
    assert env.helper.test_only_requests == 5
    assert env.helper.real_submissions == 0

    # Missing rate limiter (and no job store to derive one from) on a pooled
    # target fails closed before RPC.
    env_no_limiter = make_env(tmp_path / "nolim", rate_limiter=False)
    limiterless_service = SlurmDraftService(
        transport=env_no_limiter.transport,
        job_store=None,
        rate_limiter=None,
        state_root=tmp_path / "nolim-state",
        clock=env_no_limiter.clock.now,
    )
    with pytest.raises(PolicyError) as unavailable:
        await limiterless_service.test_queue(
            env_no_limiter.snapshot,
            "A",
            "rosi",
            "long",
            now=env_no_limiter.clock.now(),
        )
    assert unavailable.value.code == "rate_limit_unavailable"
    assert env_no_limiter.helper.test_only_requests == 0


# ---------------------------------------------------------------------------
# I02
# ---------------------------------------------------------------------------


async def test_i02_heterogeneous_missing_memory_no_combined_shape_or_billing(
    tmp_path,
):
    records = [
        node_record("gpu-long", "gpu-a", cpus=64, memory_mib=64000, gpus=4),
        node_record("gpu-long", "gpu-b", cpus=96, memory_mib=64000, gpus=8),
        node_record("gpu-long", "cpu-a", cpus=96, memory_mib=None, gpus=0),
    ]
    env = make_env(tmp_path, records=records)
    draft = await env.service.create(
        env.snapshot,
        "A",
        "rosi",
        "gpu-long",
        "hetero-long",
        association={"account": "proj-a", "qos": "normal"},
        now=env.clock.now(),
    )
    assert draft.status == "incomplete"
    assert "heterogeneous_node_shapes" in draft.unresolved
    assert "missing_memory" in draft.unresolved
    report = draft.artifacts.report
    assert "heterogeneous_node_shapes" in report
    assert "missing_memory" in report
    assert "do not treat as combined maxima" in report
    assert "shape[0]" in report and "shape[1]" in report and "shape[2]" in report
    assert "memory_mib=unknown" in report
    assert "UNRESOLVED-ACCOUNT" not in draft.artifacts.toml_fragment
    assert "proj-a" in draft.artifacts.toml_fragment
    # Incomplete draft cannot be tested; zero scheduler calls.
    with pytest.raises(PolicyError) as incomplete:
        await env.service.test_draft(
            env.snapshot,
            "A",
            "rosi",
            draft.draft_id,
            1,
            now=env.clock.now(),
        )
    assert incomplete.value.code == "draft_incomplete"
    assert env.helper.requests == []
    assert env.helper.test_only_requests == 0


async def test_i02_ambiguous_and_unavailable_associations_ask_operator(tmp_path):
    raw = copy.deepcopy(base_raw())
    raw["targets"]["rosi"]["slurm"]["tests"]["gpu-long"]["pairs"] = [
        {"account": "proj-a", "qos": "normal"},
        {"account": "proj-b", "qos": "normal"},
    ]

    def handler(target, request):
        if request.kind == "own_associations":
            return result(
                [
                    assoc_record("proj-b", qos="normal"),
                    assoc_record("proj-a", qos="normal"),
                    assoc_record("other", partition="gpu-debug", qos="normal"),
                ]
            )
        return result([node_record()])

    env = make_env(tmp_path / "amb", raw=raw, inspection_handler=handler)
    draft = await env.service.create(
        env.snapshot, "A", "rosi", "gpu-long", "amb-long", now=env.clock.now()
    )
    assert draft.status == "incomplete"
    assert "ambiguous_association" in draft.unresolved
    assert "UNRESOLVED-ACCOUNT" in draft.artifacts.toml_fragment
    assert "UNRESOLVED-QOS" in draft.artifacts.toml_fragment
    assert "proj-a/normal" in draft.artifacts.report
    assert "proj-b/normal" in draft.artifacts.report
    assert "other/normal" not in draft.artifacts.report
    assert all(
        call.request.filters.partition in (None, "gpu-long")
        for call in env.transport.inspect_calls
    )
    with pytest.raises(PolicyError) as blocked:
        await env.service.test_draft(
            env.snapshot,
            "A",
            "rosi",
            draft.draft_id,
            1,
            now=env.clock.now(),
        )
    assert blocked.value.code == "draft_incomplete"
    assert env.helper.test_only_requests == 0

    # Unavailable sacctmgr: fall back to approved policy only and never invent
    # a billing choice when multiple candidates remain.
    def unavailable_handler(target, request):
        if request.kind == "own_associations":
            return result((), status="unavailable", code="unavailable")
        return result([node_record()])

    env2 = make_env(
        tmp_path / "unavail", raw=raw, inspection_handler=unavailable_handler
    )
    draft2 = await env2.service.create(
        env2.snapshot, "A", "rosi", "gpu-long", "unavail-long", now=env2.clock.now()
    )
    assert draft2.status == "incomplete"
    assert "ambiguous_association" in draft2.unresolved
    assert "own_associations=unavailable" in draft2.artifacts.report
    assert "UNRESOLVED-ACCOUNT" in draft2.artifacts.toml_fragment
    assert env2.helper.test_only_requests == 0

    # Unique approved policy candidate is used when own associations are
    # unavailable, with the evidence source recorded.
    env3 = make_env(
        tmp_path / "unique", inspection_handler=unavailable_handler
    )
    draft3 = await env3.service.create(
        env3.snapshot, "A", "rosi", "gpu-long", "unique-long", now=env3.clock.now()
    )
    assert draft3.status == "complete"
    assert "own_associations=unavailable" in draft3.artifacts.report
    assert 'account = "proj-a"' in draft3.artifacts.toml_fragment
    assert draft3.unresolved == ()


# ---------------------------------------------------------------------------
# D05
# ---------------------------------------------------------------------------


async def test_d05_root_fingerprint_redaction_and_no_secret_export(tmp_path):
    env = make_env(tmp_path, raw=redaction_raw())
    draft = await env.service.create(
        env.snapshot,
        "S",
        "source",
        "gpu-long",
        "source-long",
        association={"account": "proj-a", "qos": "normal"},
        now=env.clock.now(),
    )
    artifacts = draft.artifacts
    assert artifacts.redaction_markers == (
        "client_key",
        "host_key_sha256",
        "known_hosts",
        "route_host_key_sha256",
    )
    assert draft.status == "incomplete"
    assert any(item.startswith("redacted:") for item in draft.unresolved)
    assert artifacts.installer is None
    public_blob = "\n".join(
        [
            artifacts.toml_fragment,
            artifacts.acl_patch,
            artifacts.report,
            artifacts.installer or "",
            artifacts.queue_profile_fragment or "",
        ]
    )
    for secret_value in (
        "SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
        "SHA256:ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789",
        "/home/operator/.ssh/secret_key_path",
        "/home/operator/.ssh/known_hosts_path",
        "tok-secret-s",
        "module load secretmod",
    ):
        assert secret_value not in public_blob
    assert "SHA256:REDACTED" in artifacts.toml_fragment
    assert "REDACTED_CLIENT_KEY" in artifacts.toml_fragment
    assert "redacted_fields:" in artifacts.report
    assert "provision_env_omitted" in draft.unresolved
    assert env.helper.requests == []
    assert_no_job_records(env.store)

    # Operator export from the same authorized revision restores host/key
    # references and no token/secret ever appears.
    full = env.service.render_installer_artifacts(
        draft, redact=False, principal="S", now=env.clock.now()
    )
    assert full.redaction_markers == ()
    assert "SHA256:abcdefghijklmnopqrstuvwxyz0123456789" in full.toml_fragment
    assert "/home/operator/.ssh/secret_key_path" in full.toml_fragment
    assert "tok-secret-s" not in full.toml_fragment
    assert "module load secretmod" not in full.toml_fragment
    assert "operator_export:" in full.report
    # Public export stays redacted.
    public = env.service.render_installer_artifacts(
        draft, redact=True, principal="S", now=env.clock.now()
    )
    assert "SHA256:abcdefghijklmnopqrstuvwxyz0123456789" not in public.toml_fragment
    assert "tok-secret-s" not in public.report

    # Cross-client and module-level rendering do not bypass redaction.
    with pytest.raises(PolicyError) as cross:
        env.service.render_installer_artifacts(
            draft, redact=False, principal="A", now=env.clock.now()
        )
    assert cross.value.code == "not_found"
    assert (
        render_installer_artifacts(draft).redaction_markers
        == artifacts.redaction_markers
    )


# ---------------------------------------------------------------------------
# Bounds, ownership and store protection
# ---------------------------------------------------------------------------


async def test_draft_store_bounds_revisions_expiry_ownership_permissions(tmp_path):
    env = make_env(tmp_path)
    draft = await create_default_draft(env)
    draft_dir = tmp_path / "state" / "drafts"
    assert stat.S_IMODE(draft_dir.stat().st_mode) == 0o700
    record_path = draft_dir / f"{draft.draft_id}.json"
    assert stat.S_IMODE(record_path.stat().st_mode) == 0o600
    assert "rosi-long" not in draft.draft_id
    assert "gpu-long" not in draft.draft_id

    # Cross-client lookup matches an unknown draft exactly.
    with pytest.raises(PolicyError) as foreign:
        env.service.get("B", draft.draft_id, now=env.clock.now())
    with pytest.raises(PolicyError) as unknown:
        env.service.get("B", "draft-" + "z" * 24, now=env.clock.now())
    assert foreign.value.code == unknown.value.code == "not_found"
    assert foreign.value.safe_message == unknown.value.safe_message

    # Max 8 revisions per draft; create revisions 2..8 then reject 9.
    previous = draft.draft_id
    for expected in range(2, 9):
        env.clock.advance(1)
        rev = await env.service.create(
            env.snapshot,
            "A",
            "rosi",
            "gpu-long",
            "rosi-long",
            association={"account": "proj-a", "qos": "normal"},
            overrides={"gpus-per-node": 2},
            walltime="00:10:00",
            previous=previous,
            now=env.clock.now(),
        )
        assert rev.revision == expected
    with pytest.raises(PolicyError) as limit:
        await env.service.create(
            env.snapshot,
            "A",
            "rosi",
            "gpu-long",
            "rosi-long",
            association={"account": "proj-a", "qos": "normal"},
            overrides={"gpus-per-node": 2},
            walltime="00:10:00",
            previous=previous,
            now=env.clock.now(),
        )
    assert limit.value.code == "draft_revision_limit"
    # Old revision is no longer testable after a newer revision exists.
    with pytest.raises(PolicyError) as stale:
        await env.service.test_draft(
            env.snapshot, "A", "rosi", previous, 1, now=env.clock.now()
        )
    assert stale.value.code == "stale_draft"
    with pytest.raises(PolicyError) as stale_export:
        env.service.render_installer_artifacts(draft, now=env.clock.now())
    assert stale_export.value.code == "stale_draft"

    # 8 live drafts per principal per source and 16 total per principal.
    env_bounds = make_env(tmp_path / "bounds")
    created_rosi = []
    for index in range(8):
        created_rosi.append(
            await env_bounds.service.create(
                env_bounds.snapshot,
                "A",
                "rosi",
                "gpu-long",
                f"r{index}",
                association={"account": "proj-a", "qos": "normal"},
                now=env_bounds.clock.now(),
            )
        )
    with pytest.raises(PolicyError) as per_source:
        await env_bounds.service.create(
            env_bounds.snapshot,
            "A",
            "rosi",
            "gpu-long",
            "r8",
            association={"account": "proj-a", "qos": "normal"},
            now=env_bounds.clock.now(),
        )
    assert per_source.value.code == "draft_limit_exceeded"
    for index in range(8):
        await env_bounds.service.create(
            env_bounds.snapshot,
            "A",
            "source",
            "gpu-long",
            f"s{index}",
            now=env_bounds.clock.now(),
        )
    with pytest.raises(PolicyError) as total_limit:
        await env_bounds.service.create(
            env_bounds.snapshot,
            "A",
            "source",
            "gpu-long",
            "s8",
            now=env_bounds.clock.now(),
        )
    assert total_limit.value.code == "draft_limit_exceeded"
    assert len(created_rosi) == 8
    assert_no_job_records(env_bounds.store)


async def test_r8_public_owner_and_operator_export_api(tmp_path):
    """Gateway/operator paths use public owner/export methods, not _store."""
    env = make_env(tmp_path)
    draft = await create_default_draft(env)
    now = env.clock.now()

    owner = env.service.owner_of(
        draft.draft_id, source_target="rosi", now=now
    )
    assert owner == "A"
    with pytest.raises(PolicyError) as wrong_target:
        env.service.owner_of(
            draft.draft_id, source_target="source", now=now
        )
    with pytest.raises(PolicyError) as absent:
        env.service.owner_of("draft-" + "z" * 24, now=now)
    with pytest.raises(PolicyError) as malformed:
        env.service.owner_of("../escape", now=now)
    assert wrong_target.value.code == absent.value.code == "not_found"
    assert malformed.value.code == "not_found"

    revision, artifacts = env.service.export_artifacts(
        draft.draft_id,
        revision=1,
        source_target="rosi",
        snapshot=env.snapshot,
        now=now,
    )
    assert revision.draft_id == draft.draft_id
    assert revision.revision == 1
    assert artifacts.redacted is False
    assert artifacts.toml_fragment

    # Revocation stays public and also blocks the export path.
    revoked = env.service.revoke("A", draft.draft_id, now=now)
    assert revoked.status == "revoked"
    with pytest.raises(PolicyError) as revoked_export:
        env.service.export_artifacts(
            draft.draft_id, source_target="rosi", snapshot=env.snapshot, now=now
        )
    assert revoked_export.value.code == "draft_revoked"


# ---------------------------------------------------------------------------
# E01 / E02 preconditions
# ---------------------------------------------------------------------------


async def test_e01_precondition_draft_and_test_do_not_grant_or_install(tmp_path):
    env = make_env(tmp_path)
    helper_passed(env.helper)
    config_file = tmp_path / "config.toml"
    config_file.write_text(_render_generic_toml(base_raw()), encoding="utf-8")
    config_before = config_file.read_bytes()
    revision_before = env.snapshot.revision

    draft = await create_default_draft(env)
    passed = await env.service.test_draft(
        env.snapshot, "A", "rosi", draft.draft_id, 1, now=env.clock.now()
    )
    assert passed.status == "passed"
    # Testing does not create a live target, grant, job or config mutation.
    assert env.snapshot.revision == revision_before
    assert "rosi-long" not in env.snapshot.config.targets
    assert "A" not in env.snapshot.config.targets.get("rosi-long", {})
    assert_no_job_records(env.store)
    assert env.helper.real_submissions == 0
    assert env.helper.submission_requests == 0
    # B (restricted client) cannot read or test A's draft or learn the partition.
    with pytest.raises(PolicyError) as denied_get:
        env.service.get("B", draft.draft_id, now=env.clock.now())
    assert denied_get.value.code == "not_found"
    with pytest.raises(PolicyError) as denied_test:
        await env.service.test_draft(
            env.snapshot, "B", "rosi", draft.draft_id, 1, now=env.clock.now()
        )
    assert denied_test.value.code == "not_found"
    assert env.helper.test_only_requests == 1
    # Installer preview is read-only and does not touch the config or ACLs.
    preview = installer_preview(
        config_file,
        draft.artifacts.toml_fragment,
        target_name="rosi-long",
        expected_revision=str(revision_before),
    )
    assert preview.validated is True
    assert preview.status == "ready"
    assert config_file.read_bytes() == config_before
    assert not (config_file.parent / "systems").exists()
    loaded = load_config(config_file)
    assert "rosi-long" not in loaded.targets
    assert "rosi-long" not in loaded.clients["A"].targets


async def test_e02_precondition_errors_and_result_serialization_deterministic(tmp_path):
    env = make_env(tmp_path)
    helper_passed(env.helper)
    # Equivalent malformed payloads produce the same stable error body.
    with pytest.raises(PolicyError) as one:
        validate_sbatch_test_request({"draft_id": "draft-" + "a" * 24, "revision": 1, "queue": "long"})
    with pytest.raises(PolicyError) as two:
        validate_sbatch_test_request({"queue": "long", "draft_id": "draft-" + "b" * 24, "revision": 2})
    assert one.value.to_dict() == two.value.to_dict()

    # Same normalized denial for draft and queue entry points when discovery
    # is removed from the caller's grants.
    no_disc_raw = copy.deepcopy(base_raw())
    no_disc_raw["clients"]["A"]["slurm_discovery"] = {"rosi": ["gpu-debug"]}
    no_disc_snap = parse_config(no_disc_raw).policy_snapshot
    with pytest.raises(PolicyError) as queue_denied:
        await env.service.test_queue(
            no_disc_snap, "A", "rosi", "long", now=env.clock.now()
        )
    with pytest.raises(PolicyError) as draft_denied:
        await env.service.create(
            no_disc_snap, "A", "rosi", "gpu-long", "e02-long", now=env.clock.now()
        )
    assert queue_denied.value.to_dict() == draft_denied.value.to_dict()
    assert env.helper.test_only_requests == 0

    # Sanitized diagnostics are deterministic and carry no raw scheduler text.
    malicious = env.helper
    malicious.set_result(
        "TEST_ONLY",
        status="rejected",
        code="unsupported_gres",
        records=[
            {
                "submitted": False,
                "test_only": True,
                "exit_status": 1,
                "diagnostics": [
                    "\x1b[31mtoken tok-secret-a; rm -rf /\x07",
                    "invalid gres gpu:a100:2",
                ],
            }
        ],
    )
    draft = await create_default_draft(env)
    outcome = await env.service.test_draft(
        env.snapshot, "A", "rosi", draft.draft_id, 1, now=env.clock.now()
    )
    payload = outcome.to_dict()
    serialized = json.dumps(payload, sort_keys=True)
    assert "tok-secret-a" not in serialized
    assert "rm -rf" not in serialized
    assert "\x1b" not in serialized
    assert payload["diagnostics"] == [
        {"code": "unsupported_gres"},
        {"exit_status": "1"},
    ]
    # to_dict contains all frozen literal false flags and no job id.
    assert payload["submitted"] is False
    assert payload["resources_allocated"] is False
    assert payload["authorization_guaranteed"] is False
    assert "job_id" not in payload
    assert env.helper.real_submissions == 0


async def test_legacy_v1_draft_artifacts_and_selector_behavior_unchanged(tmp_path):
    env = make_env(tmp_path)
    assert env.snapshot.config_version == 1
    draft = await create_default_draft(env)
    assert "[targets.rosi-long.slurm.queues.gpu-long]" in draft.artifacts.toml_fragment
    assert "config-version" not in draft.artifacts.toml_fragment
    assert "allowed_queues" in draft.artifacts.acl_patch
    assert "[clients.A.access." not in draft.artifacts.acl_patch
    assert draft.artifacts.trust_status is None
    assert "trust_status" not in draft.artifacts.to_dict()
    assert "trust_status:" not in draft.artifacts.report
    assert env.helper.real_submissions == 0
    assert_no_job_records(env.store)

    with pytest.raises(PolicyError) as create_env:
        await env.service.create(
            env.snapshot,
            "A",
            "rosi",
            "gpu-long",
            "rosi-long-env",
            environment="development",
            now=env.clock.now(),
        )
    assert create_env.value.code == "invalid_request"
    with pytest.raises(PolicyError) as queue_env:
        await env.service.test_queue(
            env.snapshot,
            "A",
            "rosi",
            "long",
            environment="development",
            now=env.clock.now(),
        )
    assert queue_env.value.code == "invalid_request"
    parsed = validate_sbatch_test_request(
        {"queue": "long", "environment": "development"}
    )
    assert parsed["environment"] == "development"
    assert "environment" not in validate_sbatch_test_request({"queue": "long"})
    assert env.helper.test_only_requests == 0
    assert env.helper.real_submissions == 0
    assert_no_job_records(env.store)


def test_r3_fix2_estimated_start_epoch_bounds_and_warning_diagnostics():
    def sanitize(
        value,
        *,
        estimate_status="parsed",
        diagnostics=(),
        include_status=True,
        include_start=True,
    ):
        record = {
            "submitted": False,
            "test_only": True,
            "exit_status": 0,
            "diagnostics": list(diagnostics),
        }
        if include_start:
            record["estimated_start"] = value
        if include_status:
            record["estimate_status"] = estimate_status
        result = SimpleNamespace(
            status="ok",
            code="test_passed",
            records=(record,),
        )
        return _sanitize_diagnostics(
            result, plan_digest="sha256:" + "0" * 64
        )

    # Realistic current-era epoch is preserved, not rejected or clamped.
    entries, estimate, status = sanitize(1797508800)
    assert estimate == 1797508800
    assert status == "parsed"
    assert entries == ()

    # Inclusive documented 32-bit epoch boundaries are preserved.
    assert sanitize(0)[1:] == (0, "parsed")
    assert sanitize(_MAX_ESTIMATED_START_EPOCH)[1:] == (
        _MAX_ESTIMATED_START_EPOCH,
        "parsed",
    )

    # Booleans, negatives, non-integers and overflowing epochs fail closed.
    for invalid in (
        None,
        True,
        False,
        -1,
        _MAX_ESTIMATED_START_EPOCH + 1,
        2**63,
        1797508800.0,
        "1797508800",
        [1797508800],
    ):
        entries, estimate, status = sanitize(invalid)
        assert estimate is None
        assert status == "unparseable"
        assert entries == ()

    # Absent/unparseable estimate statuses never fabricate an epoch and keep
    # their distinct propagation token.
    assert sanitize(None, estimate_status="absent") == (
        (),
        None,
        "absent",
    )
    assert sanitize(None, estimate_status="unparseable") == (
        (),
        None,
        "unparseable",
    )
    # Legacy records missing the field normalize to explicit unknown rather
    # than silently pretending the estimate was parsed.
    assert sanitize(1797508800, include_status=False) == (
        (),
        1797508800,
        "unknown",
    )
    assert sanitize(None, include_start=False, include_status=False) == (
        (),
        None,
        "unknown",
    )
    # Unrecognized status strings never leak into sanitized output.
    bogus = "parsed\nraw-untrusted-token"
    entries, estimate, status = sanitize(None, estimate_status=bogus)
    assert (entries, estimate, status) == ((), None, "unknown")
    assert "raw-untrusted-token" not in json.dumps([entries, estimate, status])

    # Sanitized stderr warnings become stable category codes without leaking
    # raw scheduler text; estimate and diagnostic semantics stay intact.
    entries, estimate, status = sanitize(
        1797508800,
        diagnostics=(
            "sbatch: warning: test-only wrapper notice",
            "invalid partition batch-x",
        ),
    )
    assert estimate == 1797508800
    assert status == "parsed"
    payload = [dict(entry) for entry in entries]
    assert payload == [
        {"code": "scheduler_warning"},
        {"code": "invalid_partition"},
    ]
    assert "test-only wrapper notice" not in json.dumps(payload)


def test_r3_fix2_scheduler_test_result_estimated_start_bound():
    for invalid in (
        True,
        False,
        -1,
        _MAX_ESTIMATED_START_EPOCH + 1,
        1.0,
        "1",
    ):
        with pytest.raises(ValueError):
            SchedulerTestResult(
                status="passed",
                policy_valid=True,
                tested_at=OBSERVED,
                plan_digest="sha256:" + "0" * 64,
                estimated_start=invalid,
            )
    for valid in (None, 0, 1797508800, _MAX_ESTIMATED_START_EPOCH):
        result = SchedulerTestResult(
            status="passed",
            policy_valid=True,
            tested_at=OBSERVED,
            plan_digest="sha256:" + "0" * 64,
            estimated_start=valid,
        )
        assert result.to_dict()["estimated_start"] == valid
        assert result.estimate_status == "unknown"
        assert result.to_dict()["estimate_status"] == "unknown"
        assert result.tested_at == OBSERVED

    # Validated estimate_status accepts the closed vocabulary and rejects
    # inconsistent combinations or arbitrary text.
    parsed = SchedulerTestResult(
        status="passed",
        policy_valid=True,
        tested_at=OBSERVED,
        plan_digest="sha256:" + "0" * 64,
        estimated_start=1797508800,
        estimate_status="parsed",
    )
    assert parsed.to_dict()["estimate_status"] == "parsed"
    for valid_status in ("absent", "unparseable"):
        result = SchedulerTestResult(
            status="passed",
            policy_valid=True,
            tested_at=OBSERVED,
            plan_digest="sha256:" + "0" * 64,
            estimate_status=valid_status,
        )
        assert result.to_dict()["estimate_status"] == valid_status
        with pytest.raises(ValueError):
            SchedulerTestResult(
                status="passed",
                policy_valid=True,
                tested_at=OBSERVED,
                plan_digest="sha256:" + "0" * 64,
                estimated_start=1,
                estimate_status=valid_status,
            )
    with pytest.raises(ValueError):
        SchedulerTestResult(
            status="passed",
            policy_valid=True,
            tested_at=OBSERVED,
            plan_digest="sha256:" + "0" * 64,
            estimate_status="parsed",
        )
    for invalid_status in ("", "maybe", "parsed\nRAW", "PARSED", 1):
        with pytest.raises(ValueError):
            SchedulerTestResult(
                status="passed",
                policy_valid=True,
                tested_at=OBSERVED,
                plan_digest="sha256:" + "0" * 64,
                estimate_status=invalid_status,
            )


async def test_r3_fix2_test_only_estimate_reaches_scheduler_test_result(tmp_path):
    env = make_env(tmp_path)
    expected_epoch = 1797508800
    env.helper.set_result(
        "TEST_ONLY",
        status="ok",
        code="test_passed",
        records=[
            {
                "submitted": False,
                "test_only": True,
                "exit_status": 0,
                "diagnostics": ["sbatch: warning: test-only wrapper notice"],
                "estimated_start": expected_epoch,
                "estimate_status": "parsed",
            }
        ],
    )
    result = await env.service.test_queue(
        env.snapshot, "A", "rosi", "long", now=env.clock.now()
    )
    assert result.status == "passed"
    assert result.estimated_start == expected_epoch
    assert result.estimate_status == "parsed"
    assert result.tested_at == OBSERVED
    payload = result.to_dict()
    assert payload["estimated_start"] == expected_epoch
    assert payload["estimate_status"] == "parsed"
    assert payload["diagnostics"] == [{"code": "scheduler_warning"}]
    assert "test-only wrapper notice" not in json.dumps(payload)
    assert env.helper.real_submissions == 0
    assert_no_job_records(env.store)
