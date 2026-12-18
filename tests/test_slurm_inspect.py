# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Scoped Slurm inspection, inventory and diagnostics tests.

Test names carry the acceptance ID from the implementation guide (I01-I04,
P03, D01) so the acceptance matrix can point at concrete evidence.  All tests
use a local stub transport with the frozen request/result field names and the
shared deterministic ``FakeClock``; nothing talks to SSH, a scheduler or a
live cluster.
"""

from __future__ import annotations

import asyncio
import copy
import hashlib
import json
from types import SimpleNamespace

import pytest

from compute_mcp.config import parse_config
from compute_mcp.jobs import (
    JobRecord,
    JobStore,
    RateLimiter,
    normalize_scheduler_state,
    scheduler_state_class,
)
from compute_mcp.slurm_inspect import (
    INSPECT_OPERATIONS,
    InspectionPage,
    InventorySnapshot,
    SlurmInspectionService,
    diagnose_job,
    inspect_slurm,
)
from compute_mcp.slurm_policy import PolicyError

from fakes.slurm_ops import FakeClock

OBSERVED = "2023-11-14T22:13:20Z"
EPOCH = 1_700_000_000.0


# ---------------------------------------------------------------------------
# Configuration fixture
# ---------------------------------------------------------------------------


def base_raw() -> dict:
    """A profiled target plus an unprofiled discovery/test source target."""
    return {
        "clients": {
            "A": {
                "token": "tok-a",
                "targets": ["rosi"],
                "job_limits": {"rosi": 2},
                "allowed_queues": {"rosi": ["short", "long"]},
                "slurm_discovery": {
                    "rosi": ["gpu-debug", "gpu-long", "gpu"]
                },
            },
            "B": {
                "token": "tok-b",
                "targets": ["rosi"],
                "job_limits": {"rosi": 2},
                "allowed_queues": {"rosi": ["short"]},
                "slurm_discovery": {"rosi": ["gpu-debug"]},
            },
            "C": {
                "token": "tok-c",
                "targets": ["rosi"],
                "job_limits": {"rosi": 0},
                "allowed_queues": {"rosi": ["short"]},
                "slurm_discovery": {"rosi": ["gpu-debug"]},
            },
            "D": {
                "token": "tok-d",
                "targets": ["source"],
                "job_limits": {"source": 0},
                "slurm_discovery": {"source": ["gpu-long"]},
            },
            "E": {
                "token": "tok-e",
                "targets": ["source"],
                "job_limits": {"source": 0},
            },
            "F": {
                "token": "tok-f",
                "targets": ["rosi"],
                "job_limits": {"rosi": 0},
                "allowed_queues": {"rosi": ["short"]},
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
                            "own-associations",
                        ],
                    },
                    "sbatch": {
                        "partition": "gpu-debug",
                        "ntasks-per-node": 1,
                    },
                    "srun": {"ntasks-per-node": 1},
                },
            },
        },
    }


def snapshot_for(raw: dict | None = None):
    snap = parse_config(raw if raw is not None else base_raw()).policy_snapshot
    assert snap is not None
    return snap


# ---------------------------------------------------------------------------
# Stub transport and request factory
# ---------------------------------------------------------------------------


class StubTransport:
    """Self-contained transport double using the frozen field names."""

    def __init__(self, handler=None):
        self.handler = handler
        self.calls: list[SimpleNamespace] = []

    async def inspect(self, target, request):
        self.calls.append(SimpleNamespace(target=target, request=request))
        if self.handler is None:
            return result()
        outcome = self.handler(target, request)
        if asyncio.iscoroutine(outcome):
            outcome = await outcome
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome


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


def result(
    records=(),
    *,
    status="ok",
    code="ok",
    observed_at=OBSERVED,
    parser_version="stub-parser-v1",
    remote_cost=1,
):
    return SimpleNamespace(
        status=status,
        code=code,
        records=records,
        observed_at=observed_at,
        parser_version=parser_version,
        remote_cost=remote_cost,
    )


def make_service(
    tmp_path,
    *,
    snapshot=None,
    transport=None,
    store=None,
    limiter=None,
    cursor_secret=b"test-cursor-secret",
    **kwargs,
):
    snap = snapshot if snapshot is not None else snapshot_for()
    store = store if store is not None else JobStore(tmp_path / "state")
    if limiter is None:
        limiter = RateLimiter(tmp_path / "state", snap)
    transport = transport if transport is not None else StubTransport()
    service = SlurmInspectionService(
        transport=transport,
        job_store=store,
        rate_limiter=limiter,
        request_factory=request_factory,
        cursor_secret=cursor_secret,
        **kwargs,
    )
    return SimpleNamespace(
        snapshot=snap,
        store=store,
        limiter=limiter,
        transport=transport,
        service=service,
    )


# ---------------------------------------------------------------------------
# Remote record builders (helper projection shapes)
# ---------------------------------------------------------------------------


def node_record(
    partition="gpu",
    node="n1",
    *,
    state="idle",
    unavailable=False,
    cpus=64,
    memory_mib=64000,
    gpus=(),
    features=(),
    state_flags=(),
    partition_state="up",
    partition_unavailable=False,
    time_limit_minutes=60,
    time_unlimited=False,
    partition_node_count=1,
    gres="",
):
    entries = []
    for item in gpus:
        if isinstance(item, tuple):
            entries.append({"type": item[0], "count": item[1]})
        else:
            entries.append(dict(item))
    return {
        "partition": partition,
        "node": node,
        "state": state,
        "state_flags": list(state_flags),
        "unavailable": unavailable,
        "cpus": cpus,
        "memory_mib": memory_mib,
        "gres": gres,
        "gpus": entries,
        "gpu_count": sum(entry["count"] for entry in entries),
        "features": list(features),
        "partition_state": partition_state,
        "partition_unavailable": partition_unavailable,
        "partition_time_limit_minutes": (
            None if time_unlimited else time_limit_minutes
        ),
        "partition_time_limit_unlimited": time_unlimited,
        "partition_node_count": partition_node_count,
    }


def job_row(
    scheduler_id="500",
    *,
    state="PENDING",
    partition="gpu",
    job_name="job",
    user="agent",
    cpus=4,
    nodes=1,
    time="00:01:00",
    nodelist=None,
    reason="Resources",
    estimated_start=None,
    source="squeue",
    comment=None,
    cluster=None,
    managed_job_id=None,
):
    row = {
        "source": source,
        "scheduler_id": scheduler_id,
        "state": state,
        "normalized_state": normalize_scheduler_state(state) or state,
        "state_class": scheduler_state_class(state),
        "partition": partition,
        "job_name": job_name,
        "user": user,
        "cpus": cpus,
        "nodes": nodes,
        "time": time,
        "nodelist": nodelist,
        "reason": reason,
        "estimated_start": estimated_start,
    }
    if comment is not None:
        row["comment"] = comment
    if cluster is not None:
        row["cluster"] = cluster
    if managed_job_id is not None:
        row["managed_job_id"] = managed_job_id
    return row


def accounting_row(
    scheduler_id="500",
    *,
    state="COMPLETED",
    partition="gpu",
    account="proj",
    user="agent",
    elapsed="00:01:00",
    exit_code="0:0",
    start=OBSERVED,
    end="2023-11-14T22:15:20Z",
    source="sacct",
    submit="2023-11-14T22:13:18Z",
    job_name="job",
    comment="",
    cluster=None,
):
    return {
        "source": source,
        "scheduler_id": scheduler_id,
        "state": state,
        "normalized_state": normalize_scheduler_state(state) or state,
        "state_class": scheduler_state_class(state),
        "partition": partition,
        "account": account,
        "user": user,
        "elapsed": elapsed,
        "exit_code": exit_code,
        "start": start,
        "end": end,
        "submit": submit,
        "job_name": job_name,
        "comment": comment,
        "cluster": cluster,
    }


def managed_job(record, **overrides):
    values = dict(
        scheduler_id=record.slurm_job_id,
        partition=record.partition,
        job_name="computemcp-" + record.job_id,
        user="agent",
        comment=record.correlation_token,
    )
    values.update(overrides)
    return job_row(**values)


def managed_accounting(record, **overrides):
    values = dict(
        scheduler_id=record.slurm_job_id,
        partition=record.partition,
        user="agent",
        job_name="computemcp-" + record.job_id,
        comment=record.correlation_token,
        cluster=None,
    )
    values.update(overrides)
    return accounting_row(**values)


def assoc_row(
    account="proj-a",
    *,
    partition=None,
    qos="normal",
    default_qos="normal",
    max_nodes=None,
    max_nodes_unlimited=False,
    user="alice",
    source="sacctmgr",
):
    return {
        "source": source,
        "user": user,
        "account": account,
        "partition": partition,
        "qos": qos,
        "default_qos": default_qos,
        "max_nodes": max_nodes,
        "max_nodes_unlimited": max_nodes_unlimited,
    }


def save_job(
    store,
    *,
    owner="A",
    target="rosi",
    state="pending",
    slurm_job_id="500",
    partition="gpu",
    queue="long",
    cluster="rosi-cluster",
    created_at=EPOCH,
    terminal_at=None,
    scheduler_state=None,
    terminal_reason=None,
    request_id="req",
):
    job_id = "job-" + hashlib.sha256(
        f"{owner}:{target}:{request_id}".encode("utf-8")
    ).hexdigest()[:32]
    record = JobRecord(
        job_id=job_id,
        request_id=request_id,
        owner_client_id=owner,
        target=target,
        kind="private",
        state=state,
        slurm_job_id=slurm_job_id,
        cluster=cluster,
        scheduler_state=scheduler_state,
        root_mode="fakeroot",
        terminal_reason=terminal_reason,
        created_at=created_at,
        updated_at=created_at,
        submitted_at=created_at,
        terminal_at=terminal_at,
        partition=partition,
        queue=queue,
    )
    store.save_record(record)
    return record


def _rows_by_partition(page):
    return {row["partition"]: row for row in page.rows}


# ---------------------------------------------------------------------------
# I01: partitions, dedup, unavailable precedence, no schedulability promise
# ---------------------------------------------------------------------------


async def test_i01_partitions_deduplicate_nodes_unavailable_precedence(tmp_path):
    records = [
        node_record("gpu-debug", "n1", partition_node_count=9, features=("gpu",)),
        # Exact duplicate row must collapse, not double the node count.
        node_record("gpu-debug", "n1", partition_node_count=9, features=("gpu",)),
        node_record(
            "gpu-debug", "n2", state="mixed", partition_node_count=9,
            features=("gpu",),
        ),
        node_record(
            "gpu-debug", "n3", state="allocated", partition_node_count=9,
            features=("gpu",),
        ),
        # idle + drain is unavailable: unavailable takes precedence over idle.
        node_record(
            "gpu-debug", "n4", state="idle", unavailable=True,
            state_flags=("drain",), partition_node_count=9, features=("gpu",),
        ),
        node_record(
            "gpu-debug", "n5", state="down", unavailable=True,
            partition_node_count=9, features=("gpu",),
        ),
        node_record(
            "gpu-debug", "n6", state="unknown", unavailable=True,
            partition_node_count=9, features=("gpu",),
        ),
        # n1 is shared with partition gpu (overlapping partitions).
        node_record("gpu", "n1", partition_node_count=4, features=("gpu",)),
        node_record(
            "gpu", "n7", state="mixed", partition_node_count=4,
            features=("gpu",),
        ),
    ]
    env = make_service(
        tmp_path,
        transport=StubTransport(lambda t, r: result(records)),
    )
    clock = FakeClock()
    page = await env.service.inspect(
        env.snapshot, "A", "rosi", "partitions", now=clock.now()
    )
    assert isinstance(page, InspectionPage)
    assert page.operation == "partitions"
    assert page.unavailable is False and page.stale is False
    assert page.zero_capacity is False
    assert page.observed_at == OBSERVED
    assert page.policy_revision == env.snapshot.revision
    rows = _rows_by_partition(page)
    assert set(rows) == {"gpu-debug", "gpu"}

    debug = rows["gpu-debug"]
    assert debug["queues"] == ["short"]
    assert debug["configured_node_count"] == 9
    # Observed unique node rows, not the configured %D count multiplied.
    assert debug["total_nodes"] == 6
    assert debug["idle_nodes"] == 1
    assert debug["mixed_nodes"] == 1
    assert debug["allocated_nodes"] == 1
    assert debug["unavailable_nodes"] == 2
    assert debug["unknown_nodes"] == 1
    assert (
        debug["idle_nodes"]
        + debug["mixed_nodes"]
        + debug["allocated_nodes"]
        + debug["unavailable_nodes"]
        + debug["unknown_nodes"]
        == debug["total_nodes"]
    )
    assert debug["total_cpus"] == 6 * 64
    assert debug["total_memory_mib"] == 6 * 64000
    assert debug["memory_complete"] is True
    assert debug["heterogeneous"] is False
    assert len(debug["node_shapes"]) == 1
    assert debug["node_shapes"][0]["count"] == 6
    # No schedulability promise is exposed; counts are observations only.
    assert not any("schedul" in key or "runnable" in key for key in debug)

    gpu = rows["gpu"]
    assert gpu["queues"] == ["long"]
    assert gpu["total_nodes"] == 2
    assert gpu["idle_nodes"] == 1 and gpu["mixed_nodes"] == 1
    assert gpu["total_nodes"] == 2

    # Overlapping partitions are not additive in the deduplicated inventory.
    listenv = make_service(
        tmp_path / "inventory",
        transport=StubTransport(lambda t, r: result(records)),
    )
    inventory = await listenv.service.inventory(
        listenv.snapshot, "A", "rosi", now=clock.now()
    )
    assert isinstance(inventory, InventorySnapshot)
    assert inventory.observed_at == OBSERVED
    assert inventory.stale is False
    assert set(_rows_by_partition(SimpleNamespace(rows=inventory.partitions))) == {
        "gpu-debug",
        "gpu",
    }
    shape_total = sum(shape["count"] for shape in inventory.node_shapes)
    # 6 nodes in gpu-debug + 2 in gpu with one shared node => 7 unique nodes.
    assert shape_total == 7
    assert shape_total < 6 + 2


async def test_i01_zero_capacity_is_distinct_from_unavailable(tmp_path):
    clock = FakeClock()
    rows = [
        node_record(
            "gpu-debug", "n1", state="down", unavailable=True,
            partition_node_count=1,
        )
    ]
    env = make_service(
        tmp_path / "down",
        transport=StubTransport(lambda t, r: result(rows)),
    )
    page = await env.service.inspect(
        env.snapshot, "A", "rosi", "partitions", queue="short",
        now=clock.now(),
    )
    assert page.unavailable is False
    assert page.stale is False
    assert page.zero_capacity is True
    assert page.rows[0]["unavailable_nodes"] == 1

    empty_env = make_service(
        tmp_path / "empty",
        transport=StubTransport(lambda t, r: result([])),
    )
    empty = await empty_env.service.inspect(
        empty_env.snapshot, "A", "rosi", "partitions", queue="short",
        now=clock.now(),
    )
    assert empty.unavailable is False
    assert empty.zero_capacity is True
    assert empty.rows == ()

    unavailable_env = make_service(
        tmp_path / "unavailable",
        transport=StubTransport(
            lambda t, r: result(
                [], status="unavailable", code="scheduler_unavailable",
                observed_at=None,
            )
        ),
    )
    failed = await unavailable_env.service.inspect(
        unavailable_env.snapshot, "A", "rosi", "partitions",
        queue="short", now=clock.now(),
    )
    assert failed.unavailable is True
    assert failed.zero_capacity is False
    assert failed.stale is False
    assert failed.rows == ()


# ---------------------------------------------------------------------------
# I02: heterogeneous shapes and billing choices are never fabricated
# ---------------------------------------------------------------------------


async def test_i02_heterogeneous_gpus_cpu_only_smt_missing_memory(tmp_path):
    records = [
        node_record(
            "gpu-long", "gpu-a", cpus=64, memory_mib=64000,
            gpus=[("a100", 4)], features=("gpu", "a100"),
            partition_node_count=99,
        ),
        node_record(
            "gpu-long", "gpu-b", cpus=64, memory_mib=128000,
            gpus=[("h100", 8)], features=("gpu", "h100"),
            partition_node_count=99,
        ),
        node_record(
            "gpu-long", "cpu-a", cpus=96, memory_mib=None,
            features=("smt",), partition_node_count=99,
        ),
        node_record(
            "gpu-long", "cpu-b", cpus=96, memory_mib=None,
            features=("smt",), partition_node_count=99,
        ),
    ]
    env = make_service(
        tmp_path,
        transport=StubTransport(lambda t, r: result(records)),
    )
    clock = FakeClock()
    page = await env.service.inspect(
        env.snapshot, "A", "rosi", "discover_partitions",
        partition="gpu-long", now=clock.now(),
    )
    assert page.unavailable is False
    assert page.rows
    row = page.rows[0]
    assert row["partition"] == "gpu-long"
    assert row["configured_node_count"] == 99
    # Never multiply a representative node by %D; count observed identities.
    assert row["total_nodes"] == 4
    assert row["total_cpus"] == 64 + 64 + 96 + 96
    assert row["total_gpus"] == 4 + 8
    # Missing memory stays unknown, never 0 and never fabricated.
    assert row["total_memory_mib"] is None
    assert row["memory_complete"] is False
    assert row["heterogeneous"] is True
    shapes = row["node_shapes"]
    assert len(shapes) == 3
    assert sum(shape["count"] for shape in shapes) == 4
    by_gpu = {shape["gpu_count"]: shape for shape in shapes}
    a100 = [s for s in shapes if s["gpu_count"] == 4][0]
    h100 = [s for s in shapes if s["gpu_count"] == 8][0]
    cpu_only = [s for s in shapes if s["gpu_count"] == 0][0]
    assert a100["gpus"] == [{"type": "a100", "count": 4}]
    assert h100["gpus"] == [{"type": "h100", "count": 8}]
    assert cpu_only["gpus"] == []
    assert cpu_only["memory_mib"] is None
    assert cpu_only["cpus"] == 96
    assert cpu_only["count"] == 2
    assert all(shape["count"] != 99 for shape in shapes)
    assert all("memory" not in shape or shape["memory_mib"] != 0 for shape in shapes)
    assert by_gpu[4] is a100 and by_gpu[8] is h100

    inventory = await env.service.inventory(
        env.snapshot, "A", "rosi", partition="gpu-long", now=clock.now()
    )
    assert len(inventory.node_shapes) == 3
    assert sum(shape["count"] for shape in inventory.node_shapes) == 4
    assert any(shape["memory_mib"] is None for shape in inventory.node_shapes)


async def test_i02_multiple_projects_and_unavailable_sacctmgr(tmp_path):
    associations = [
        assoc_row(
            "proj-a", partition="gpu-long", qos="normal",
            default_qos="normal", max_nodes=None, max_nodes_unlimited=True,
        ),
        assoc_row(
            "proj-b", partition="gpu-long", qos="debug",
            default_qos="debug", max_nodes=4, max_nodes_unlimited=False,
        ),
    ]
    env = make_service(
        tmp_path / "ok",
        transport=StubTransport(lambda t, r: result(associations)),
    )
    clock = FakeClock()
    page = await env.service.inspect(
        env.snapshot, "A", "rosi", "own_associations",
        partition="gpu-long", now=clock.now(),
    )
    assert page.unavailable is False
    assert [row["account"] for row in page.rows] == ["proj-a", "proj-b"]
    first, second = page.rows
    # Both valid projects are returned; no billing/QoS choice is fabricated.
    assert first["max_nodes"] is None and first["max_nodes_unlimited"] is True
    assert second["max_nodes"] == 4 and second["max_nodes_unlimited"] is False
    assert first["default_qos"] == "normal"
    assert second["qos"] == "debug"
    assert env.transport.calls[0].request.kind == "own_associations"

    env_unavailable = make_service(
        tmp_path / "bad",
        transport=StubTransport(
            lambda t, r: result(
                [], status="unavailable", code="accounting_unavailable",
                observed_at=None,
            )
        ),
    )
    failed = await env_unavailable.service.inspect(
        env_unavailable.snapshot, "A", "rosi", "own_associations",
        partition="gpu-long", now=clock.now(),
    )
    assert failed.unavailable is True
    assert failed.rows == ()
    assert failed.observed_at is None


# ---------------------------------------------------------------------------
# I03: verified accounting bindings, same-UID isolation, diagnostics
# ---------------------------------------------------------------------------


def _alt_service(env, transport):
    return SlurmInspectionService(
        transport=transport,
        job_store=env.store,
        rate_limiter=env.limiter,
        request_factory=request_factory,
        cursor_secret=b"test-cursor-secret",
    )


async def test_i03_accounting_recycled_ids_and_verified_bindings(tmp_path):
    env = make_service(tmp_path)
    clock = FakeClock()
    rec_a = save_job(
        env.store, owner="A", slurm_job_id="500", partition="gpu",
        queue="long", request_id="a",
    )
    rec_b = save_job(
        env.store, owner="B", slurm_job_id="501", partition="gpu-debug",
        queue="short", request_id="b",
    )
    row_a = managed_accounting(rec_a)
    row_b = managed_accounting(rec_b)
    rows = [row_a, row_b]
    env.transport.handler = lambda t, r: result(
        [row for row in rows if row["scheduler_id"] == r.filters.scheduler_id]
    )
    page = await env.service.inspect(
        env.snapshot, "A", "rosi", "accounting", job_id=rec_a.job_id,
        now=clock.now(),
    )
    assert page.unavailable is False
    assert len(page.rows) == 1
    bound = page.rows[0]
    assert bound["managed_job_id"] == rec_a.job_id
    assert bound["scheduler_id"] == "500"
    assert bound["partition"] == "gpu"
    assert bound["account"] == "proj"
    assert "user" not in bound
    assert "comment" not in bound
    assert rec_a.correlation_token not in json.dumps(page.to_dict())

    # Private/foreign accounting is not reachable via another job id; hidden
    # and absent ids produce the identical not_found error without any RPC.
    calls_before = len(env.transport.calls)
    for bad_id in (rec_b.job_id, "job-" + "0" * 32, "not-a-job"):
        with pytest.raises(PolicyError) as exc:
            await env.service.inspect(
                env.snapshot, "A", "rosi", "accounting", job_id=bad_id,
                now=clock.now(),
            )
        assert exc.value.code == "not_found"
        assert exc.value.safe_message == "the requested object is not available"
    assert len(env.transport.calls) == calls_before

    # Two contradictory rows that both claim our identity are ambiguous.
    ambiguous = [
        managed_accounting(rec_a, account="proj"),
        managed_accounting(rec_a, account="proj-other"),
    ]
    amb_service = _alt_service(
        env, StubTransport(lambda t, r: result(ambiguous))
    )
    amb_page = await amb_service.inspect(
        env.snapshot, "A", "rosi", "accounting", job_id=rec_a.job_id,
        now=clock.now(),
    )
    assert amb_page.unavailable is True
    assert amb_page.rows == ()

    # Same scheduler id with foreign metadata must never be projected.
    for foreign_row in (
        managed_accounting(rec_a, partition="cpu"),
        managed_accounting(rec_a, job_name="computemcp-job-other"),
        managed_accounting(rec_a, comment="cmcp-wrong"),
        managed_accounting(rec_a, user="other"),
        managed_accounting(rec_a, cluster="other-cluster"),
    ):
        foreign_service = _alt_service(
            env, StubTransport(lambda t, r, row=foreign_row: result([row]))
        )
        foreign_page = await foreign_service.inspect(
            env.snapshot, "A", "rosi", "accounting", job_id=rec_a.job_id,
            now=clock.now(),
        )
        assert foreign_page.unavailable is True
        assert foreign_page.rows == ()
        assert rec_a.correlation_token not in json.dumps(foreign_page.to_dict())
        assert "cmcp-wrong" not in json.dumps(foreign_page.to_dict())

    # A row for the scheduler id but a stale start time means binding failed:
    # unavailable, never a fabricated zero.
    stale_row = managed_accounting(
        rec_a, start="2023-11-14T20:00:00Z"
    )
    stale_service = _alt_service(
        env, StubTransport(lambda t, r: result([stale_row]))
    )
    stale_page = await stale_service.inspect(
        env.snapshot, "A", "rosi", "accounting", job_id=rec_a.job_id,
        now=clock.now(),
    )
    assert stale_page.unavailable is True
    assert stale_page.rows == ()

    # An empty accounting result is distinct from unavailable/inconclusive.
    zero_service = _alt_service(
        env, StubTransport(lambda t, r: result([]))
    )
    zero_page = await zero_service.inspect(
        env.snapshot, "A", "rosi", "accounting", job_id=rec_a.job_id,
        now=clock.now(),
    )
    assert zero_page.unavailable is False
    assert zero_page.rows == ()


async def test_i03_same_uid_jobs_and_private_rows_are_isolated(tmp_path):
    env = make_service(tmp_path)
    clock = FakeClock()
    rec_a = save_job(
        env.store, owner="A", slurm_job_id="500", partition="gpu",
        queue="long", request_id="a",
    )
    rec_b = save_job(
        env.store, owner="B", slurm_job_id="501", partition="gpu-debug",
        queue="short", request_id="b",
    )
    save_job(
        env.store, owner="A", state="terminal", slurm_job_id="502",
        partition="gpu", queue="long", created_at=EPOCH - 1000,
        terminal_at=EPOCH - 500, request_id="c",
    )

    # All rows come from the same login user (same UID) in one squeue output.
    squeue_rows = [
        managed_job(rec_a, user="agent"),
        managed_job(rec_b, user="agent"),
        job_row("502", partition="gpu", user="agent", job_name="terminal-old"),
        job_row("503", partition="gpu", user="agent", job_name="foreign"),
    ]
    env.transport.handler = lambda t, r: result(squeue_rows)
    page_a = await env.service.inspect(
        env.snapshot, "A", "rosi", "jobs", now=clock.now()
    )
    assert page_a.unavailable is False
    assert [row["managed_job_id"] for row in page_a.rows] == [rec_a.job_id]
    assert page_a.rows[0]["scheduler_id"] == "500"
    assert all(row["scheduler_id"] != "501" for row in page_a.rows)

    page_b = await env.service.inspect(
        env.snapshot, "B", "rosi", "jobs", now=clock.now()
    )
    assert [row["managed_job_id"] for row in page_b.rows] == [rec_b.job_id]
    assert page_b.rows[0]["scheduler_id"] == "501"
    assert page_b.rows[0]["queue"] == "short"


    # Same number/user/partition with a foreign managed name fails closed and
    # never exposes foreign metadata or the correlation token.
    foreign_service = _alt_service(
        env,
        StubTransport(
            lambda t, r: result([
                managed_job(
                    rec_a, job_name="computemcp-job-foreign",
                    comment="cmcp-foreign-token",
                )
            ])
        ),
    )
    foreign_page = await foreign_service.inspect(
        env.snapshot, "A", "rosi", "jobs", now=clock.now()
    )
    assert foreign_page.unavailable is True
    assert foreign_page.rows == ()
    dumped = json.dumps(foreign_page.to_dict())
    assert "computemcp-job-foreign" not in dumped
    assert "cmcp-foreign-token" not in dumped
    assert rec_a.correlation_token not in dumped


async def test_i03_jobs_and_diagnose_reject_recycled_id_without_comment(
    tmp_path,
):
    env = make_service(tmp_path)
    clock = FakeClock()
    rec = save_job(
        env.store, owner="A", slurm_job_id="500", partition="gpu",
        queue="long", request_id="recycled-comment",
    )

    async def project(rows):
        service = _alt_service(
            env, StubTransport(lambda t, r, value=rows: result(value))
        )
        page = await service.inspect(
            env.snapshot, "A", "rosi", "jobs", now=clock.now()
        )
        diagnosis = await service.diagnose(
            env.snapshot, rec, now=clock.now()
        )
        return page, diagnosis

    # Valid bound row carrying the durable comment is accepted by both
    # projections; unrelated same-user rows are filtered.
    valid = managed_job(rec, user="agent")
    page, diagnosis = await project(
        [
            job_row("503", partition="gpu", user="agent", job_name="foreign"),
            valid,
        ]
    )
    assert page.unavailable is False
    assert [row["managed_job_id"] for row in page.rows] == [rec.job_id]
    assert [row["scheduler_id"] for row in page.rows] == ["500"]
    assert diagnosis["unavailable"] is False
    assert diagnosis["state"] == "PENDING"
    public = json.dumps(page.to_dict()) + json.dumps(diagnosis)
    assert rec.correlation_token not in public
    assert "comment" not in page.rows[0]

    # Same numeric ID, managed name, partition and user but missing/wrong
    # durable comment (a recycled spoof) fails closed in jobs and diagnose.
    for spoof in (
        managed_job(rec, user="agent", comment=None),
        managed_job(rec, user="agent", comment=""),
        managed_job(rec, user="agent", comment="cmcp-wrong"),
        job_row(
            "500", partition="gpu", user="agent",
            job_name="computemcp-" + rec.job_id,
        ),
    ):
        spoof_page, spoof_diag = await project([spoof])
        assert spoof_page.unavailable is True
        assert spoof_page.rows == ()
        assert spoof_diag["unavailable"] is True
        assert spoof_diag["state"] is None
        for text in (
            json.dumps(spoof_page.to_dict()),
            json.dumps(spoof_diag),
        ):
            assert rec.correlation_token not in text
            assert "cmcp-wrong" not in text

    # A row for the expected numeric ID with foreign metadata and no managed
    # mention is not filtered; it fails closed rather than being skipped.
    foreign_same_id = job_row(
        "500", partition="gpu", user="agent", job_name="someone-else",
    )
    foreign_page, _ = await project([foreign_same_id])
    assert foreign_page.unavailable is True
    assert foreign_page.rows == ()


async def test_i03_diagnose_missing_estimate_unknown_reason_no_implying_action(
    tmp_path,
):
    env = make_service(tmp_path)
    clock = FakeClock()
    rec_a = save_job(
        env.store, owner="A", slurm_job_id="500", partition="gpu",
        queue="long", request_id="a",
    )

    seen_suggestions: list[str] = []
    for reason, state in (
        (None, "PENDING"),
        ("Resources", "PENDING"),
        ("Priority", "PENDING"),
        ("PartitionTimeLimit", "PENDING"),
        ("AssocMaxJobsLimit", "PENDING"),
        ("NewUnknownReason", "PENDING"),
        (None, "RUNNING"),
        (None, "COMPLETED"),
    ):
        row = managed_job(
            rec_a, state=state, reason=reason,
            estimated_start=None,
        )
        service = _alt_service(
            env, StubTransport(lambda t, r, row=row: result([row]))
        )
        diagnosis = await service.diagnose(
            env.snapshot, rec_a, now=clock.now()
        )
        assert diagnosis["job_id"] == rec_a.job_id
        assert diagnosis["state"] == state
        assert diagnosis["estimated_start"] is None
        assert diagnosis["observed_at"] == OBSERVED
        assert diagnosis["unavailable"] is False
        assert diagnosis["stale"] is False
        if reason is None and state == "PENDING":
            assert diagnosis["reason"] is None
        elif reason is not None:
            assert diagnosis["reason"] == reason
        suggestion = diagnosis["suggestion"].lower()
        assert "start" not in suggestion
        assert "cancel" not in suggestion
        assert "resubmit automatically" in suggestion or "no action" in suggestion
        seen_suggestions.append(diagnosis["suggestion"])
    assert len(set(seen_suggestions)) >= 3

    # Missing estimate in the squeue row stays null; unknown reason stays raw.
    unknown_service = _alt_service(
        env,
        StubTransport(
            lambda t, r: result([
                managed_job(
                    rec_a, reason="WeirdNewReason",
                    estimated_start=None,
                )
            ])
        ),
    )
    diagnosis = await unknown_service.diagnose(
        env.snapshot, rec_a, now=clock.now()
    )
    assert diagnosis["estimated_start"] is None
    assert diagnosis["reason"] == "WeirdNewReason"

    # Recycled row (same scheduler id, different partition) fails closed.
    recycled_service = _alt_service(
        env,
        StubTransport(
            lambda t, r: result([
                managed_job(rec_a, partition="cpu", reason="Resources")
            ])
        ),
    )
    recycled = await recycled_service.diagnose(
        env.snapshot, rec_a, now=clock.now()
    )
    assert recycled["unavailable"] is True
    assert recycled["state"] is None
    assert recycled["estimated_start"] is None

    # Unavailable queue data fails closed; no guessed state.
    down_service = _alt_service(
        env,
        StubTransport(
            lambda t, r: result(
                [], status="unavailable", code="scheduler_unavailable",
                observed_at=None,
            )
        ),
    )
    down = await down_service.diagnose(
        env.snapshot, rec_a, now=clock.now()
    )
    assert down["unavailable"] is True
    assert down["state"] is None
    assert down["reason"] is None

    # Inspect operation "diagnose" wraps the same projection and enforces the
    # same ownership rule for other principals.
    inspect_service = _alt_service(
        env,
        StubTransport(
            lambda t, r: result([
                managed_job(rec_a, reason="Resources")
            ])
        ),
    )
    page = await inspect_service.inspect(
        env.snapshot, "A", "rosi", "diagnose", job_id=rec_a.job_id,
        now=clock.now(),
    )
    assert page.unavailable is False
    assert page.rows[0]["job_id"] == rec_a.job_id
    with pytest.raises(PolicyError) as foreign:
        await inspect_service.inspect(
            env.snapshot, "B", "rosi", "diagnose", job_id=rec_a.job_id,
            now=clock.now(),
        )
    with pytest.raises(PolicyError) as absent:
        await inspect_service.inspect(
            env.snapshot, "B", "rosi", "diagnose",
            job_id="job-" + "0" * 32, now=clock.now(),
        )
    assert foreign.value.code == absent.value.code == "not_found"
    assert foreign.value.safe_message == absent.value.safe_message


# ---------------------------------------------------------------------------
# I04: malformed/truncated/control/huge/timeout output and cache safety
# ---------------------------------------------------------------------------


def _failure_outcomes():
    valid = node_record("gpu-debug", "n1")
    return [
        (
            "inconclusive",
            lambda t, r: result(
                [], status="inconclusive", code="parser_error",
                observed_at=None,
            ),
        ),
        (
            "truncated",
            lambda t, r: result(
                [], status="truncated", code="output_truncated",
                observed_at=None,
            ),
        ),
        (
            "timeout",
            lambda t, r: result(
                [], status="timeout", code="timeout", observed_at=None,
            ),
        ),
        (
            "unavailable",
            lambda t, r: result(
                [], status="unavailable", code="scheduler_unavailable",
                observed_at=None,
            ),
        ),
        (
            "unsupported",
            lambda t, r: result(
                [], status="unsupported", code="unsupported",
                observed_at=None,
            ),
        ),
        (
            "rejected",
            lambda t, r: result(
                [], status="rejected", code="invalid_request",
                observed_at=None,
            ),
        ),
        (
            "control-character",
            lambda t, r: result([
                node_record("gpu-debug", "n1", features=("a",)) | {
                    "node": "n1\x1b[31m"
                }
            ]),
        ),
        (
            "malformed-record",
            lambda t, r: result([{"partition": "gpu-debug"}]),
        ),
        (
            "json-like-malformed",
            lambda t, r: result([valid | {"cpus": True}]),
        ),
        (
            "records-not-list",
            lambda t, r: result({"unexpected": [valid]}),
        ),
        (
            "records-string",
            lambda t, r: result("123|RUN"),
        ),
        (
            "huge-record",
            lambda t, r: result([valid | {"gres": "E" * 300000}]),
        ),
        (
            "remote-cost-bool",
            lambda t, r: result([valid], remote_cost=True),
        ),
        (
            "missing-status",
            lambda t, r: SimpleNamespace(records=[valid], observed_at=OBSERVED),
        ),
        (
            "transport-timeout",
            lambda t, r: asyncio.TimeoutError(),
        ),
        (
            "transport-exception",
            lambda t, r: RuntimeError("boom with raw stderr"),
        ),
    ]


@pytest.mark.parametrize(
    "name,factory", _failure_outcomes(), ids=[item[0] for item in _failure_outcomes()]
)
async def test_i04_failure_modes_fail_closed_without_poisoning_cache(
    tmp_path, name, factory
):
    valid = node_record("gpu-debug", "n1")
    gate = {"failed": False}

    def handler(target, request):
        if not gate["failed"]:
            gate["failed"] = True
            return factory(target, request)
        return result([valid])

    env = make_service(
        tmp_path / name, transport=StubTransport(handler)
    )
    clock = FakeClock()
    first = await env.service.inspect(
        env.snapshot, "A", "rosi", "partitions", queue="short",
        now=clock.now(),
    )
    assert first.unavailable is True
    assert first.rows == ()
    assert first.observed_at is None
    assert first.stale is False
    assert first.zero_capacity is False

    second = await env.service.inspect(
        env.snapshot, "A", "rosi", "partitions", queue="short",
        now=clock.now(),
    )
    assert second.unavailable is False
    assert second.rows
    assert second.rows[0]["partition"] == "gpu-debug"
    # The failure was not cached: the second call reached the transport.
    assert len(env.transport.calls) == 2


async def test_i04_stale_cache_ttl_window_and_accounting_no_stale(tmp_path):
    clock = FakeClock()
    state = {"mode": "old"}

    def handler(target, request):
        if state["mode"] == "old":
            return result([node_record("gpu-debug", "old-node")])
        if state["mode"] == "new":
            return result([
                node_record("gpu-debug", "new-node", cpus=128)
            ])
        if state["mode"] == "bad":
            return result(
                [], status="inconclusive", code="parser_error",
                observed_at=None,
            )
        return result(
            [], status="unavailable", code="scheduler_unavailable",
            observed_at=None,
        )

    env = make_service(
        tmp_path / "stale", transport=StubTransport(handler)
    )
    first = await env.service.inspect(
        env.snapshot, "A", "rosi", "partitions", queue="short",
        now=clock.now(),
    )
    assert first.unavailable is False and first.stale is False
    assert len(env.transport.calls) == 1

    # Within TTL: cache hit, no second RPC and not stale.
    clock.advance(10)
    cached = await env.service.inspect(
        env.snapshot, "A", "rosi", "partitions", queue="short",
        now=clock.now(),
    )
    assert cached.stale is False
    assert cached.rows[0]["partition"] == "gpu-debug"
    assert len(env.transport.calls) == 1

    # After TTL a refresh is attempted; a malformed refresh serves the old
    # valid entry explicitly marked stale, and never poisons the cache.
    clock.advance(21)  # age 31
    state["mode"] = "bad"
    stale = await env.service.inspect(
        env.snapshot, "A", "rosi", "partitions", queue="short",
        now=clock.now(),
    )
    assert stale.stale is True
    assert stale.unavailable is False
    assert len(stale.rows) == 1
    assert stale.observed_at == OBSERVED
    assert len(env.transport.calls) == 2

    # A later successful refresh replaces the cache with fresh data.
    clock.advance(4)  # age 35
    state["mode"] = "new"
    fresh = await env.service.inspect(
        env.snapshot, "A", "rosi", "partitions", queue="short",
        now=clock.now(),
    )
    assert fresh.stale is False
    assert fresh.unavailable is False
    assert len(env.transport.calls) == 3
    # Fresh observation reports only the new row.
    assert fresh.rows
    assert fresh.rows[0]["total_cpus"] == 128
    assert fresh.observed_at == OBSERVED

    # Beyond the maximum stale display window even inspection returns
    # unavailable instead of serving stale data.
    clock.advance(301)
    state["mode"] = "down"
    expired = await env.service.inspect(
        env.snapshot, "A", "rosi", "partitions", queue="short",
        now=clock.now(),
    )
    assert expired.unavailable is True
    assert expired.stale is False
    assert expired.rows == ()
    assert len(env.transport.calls) == 4

    # Accounting never displays stale data beyond its TTL.
    account_env = make_service(tmp_path / "accounting")
    account_clock = FakeClock()
    rec = save_job(
        account_env.store, owner="A", slurm_job_id="500",
        partition="gpu", queue="long", request_id="acct",
    )
    acct_state = {"mode": "ok"}

    def acct_handler(target, request):
        if acct_state["mode"] == "ok":
            return result([managed_accounting(rec)])
        return result(
            [], status="inconclusive", code="parser_error",
            observed_at=None,
        )

    account_env.transport.handler = acct_handler
    account_env.limiter.set_snapshot(account_env.snapshot)
    ok_page = await account_env.service.inspect(
        account_env.snapshot, "A", "rosi", "accounting",
        job_id=rec.job_id, now=account_clock.now(),
    )
    assert ok_page.unavailable is False
    account_clock.advance(10)
    hit = await account_env.service.inspect(
        account_env.snapshot, "A", "rosi", "accounting",
        job_id=rec.job_id, now=account_clock.now(),
    )
    assert hit.unavailable is False
    assert len(account_env.transport.calls) == 1
    account_clock.advance(21)  # age 31 > TTL
    acct_state["mode"] = "bad"
    unavailable = await account_env.service.inspect(
        account_env.snapshot, "A", "rosi", "accounting",
        job_id=rec.job_id, now=account_clock.now(),
    )
    assert unavailable.unavailable is True
    assert unavailable.stale is False
    assert unavailable.rows == ()


async def test_i04_cache_is_bounded_by_entry_count(tmp_path):
    env = make_service(tmp_path, snapshot=None, cache_max_entries=1)
    clock = FakeClock()
    records = [
        node_record("gpu-debug", "n1"),
        node_record("gpu", "n2"),
    ]
    env.transport.handler = lambda t, r: result(records)
    first = await env.service.inspect(
        env.snapshot, "A", "rosi", "partitions", queue="short",
        now=clock.now(),
    )
    assert first.unavailable is False
    assert len(env.transport.calls) == 1
    await env.service.inspect(
        env.snapshot, "A", "rosi", "partitions", queue="long",
        now=clock.now(),
    )
    assert len(env.transport.calls) == 2
    # The first entry was evicted by the second (cache_max_entries=1).
    await env.service.inspect(
        env.snapshot, "A", "rosi", "partitions", queue="short",
        now=clock.now(),
    )
    assert len(env.transport.calls) == 3


async def test_i04_pagination_cursor_bounds_binding_and_expiry(tmp_path):
    raw = base_raw()
    raw["pagination"] = {
        "default": 2,
        "max": 5,
        "cursor-ttl-seconds": 10,
        "cursor-max-offset": 4,
    }
    snap = snapshot_for(raw)
    associations = [
        assoc_row(
            f"proj-{index}", partition="gpu-debug", qos="normal",
            default_qos="normal", user="alice",
        )
        for index in range(7)
    ]
    env = make_service(
        tmp_path,
        snapshot=snap,
        transport=StubTransport(lambda t, r: result(associations)),
    )
    clock = FakeClock()
    page1 = await env.service.inspect(
        env.snapshot, "A", "rosi", "own_associations",
        partition="gpu-debug", now=clock.now(),
    )
    assert page1.unavailable is False
    assert len(page1.rows) == 2
    assert [r["account"] for r in page1.rows] == ["proj-0", "proj-1"]
    assert page1.next_cursor is not None
    cursor1 = page1.next_cursor

    page2 = await env.service.inspect(
        env.snapshot, "A", "rosi", "own_associations",
        partition="gpu-debug", cursor=cursor1, now=clock.now(),
    )
    assert [r["account"] for r in page2.rows] == ["proj-2", "proj-3"]
    assert page2.next_cursor is not None
    page3 = await env.service.inspect(
        env.snapshot, "A", "rosi", "own_associations",
        partition="gpu-debug", cursor=page2.next_cursor,
        now=clock.now(),
    )
    assert [r["account"] for r in page3.rows] == ["proj-4", "proj-5"]
    # Offset 6 exceeds cursor_max_offset=4, so no further cursor is issued.
    assert page3.next_cursor is None
    # All pages came from one cached snapshot (single RPC).
    assert len(env.transport.calls) == 1

    # Tampered cursor.
    tampered = cursor1[:-2] + ("AA" if cursor1[-2:] != "AA" else "BB")
    with pytest.raises(PolicyError) as bad:
        await env.service.inspect(
            env.snapshot, "A", "rosi", "own_associations",
            partition="gpu-debug", cursor=tampered, now=clock.now(),
        )
    assert bad.value.code == "invalid_request"
    # Cursor bound to the filter: changing the partition fails identically.
    with pytest.raises(PolicyError) as filter_changed:
        await env.service.inspect(
            env.snapshot, "A", "rosi", "own_associations",
            partition="gpu", cursor=cursor1, now=clock.now(),
        )
    assert filter_changed.value.code == "invalid_request"
    assert filter_changed.value.safe_message == bad.value.safe_message
    # Cursor bound to the principal: B cannot use A's cursor.
    with pytest.raises(PolicyError) as foreign:
        await env.service.inspect(
            env.snapshot, "B", "rosi", "own_associations",
            partition="gpu-debug", cursor=cursor1, now=clock.now(),
        )
    assert foreign.value.code == "invalid_request"
    assert foreign.value.safe_message == bad.value.safe_message
    # Expired after cursor-ttl-seconds.
    clock.advance(10)
    with pytest.raises(PolicyError) as expired:
        await env.service.inspect(
            env.snapshot, "A", "rosi", "own_associations",
            partition="gpu-debug", cursor=cursor1, now=clock.now(),
        )
    assert expired.value.code == "invalid_request"
    # Cursor bound to the policy revision.
    raw2 = copy.deepcopy(raw)
    raw2["clients"]["A"]["slurm_discovery"]["rosi"] = [
        "gpu-debug",
        "gpu-long",
        "gpu",
    ]
    raw2["resource_pools"]["rosi-pool"]["max-inspections-per-minute"] = 31
    snap2 = snapshot_for(raw2)
    assert snap2.revision != snap.revision
    env2 = make_service(
        tmp_path / "revision",
        snapshot=snap2,
        transport=StubTransport(lambda t, r: result(associations)),
    )
    with pytest.raises(PolicyError) as stale_cursor:
        await env2.service.inspect(
            env2.snapshot, "A", "rosi", "own_associations",
            partition="gpu-debug", cursor=cursor1,
            now=FakeClock(start=EPOCH + 1).now(),
        )
    assert stale_cursor.value.code == "invalid_request"
    assert stale_cursor.value.safe_message == bad.value.safe_message


async def test_i04_concurrency_limits_route_and_principal(tmp_path):
    async def run_limited(raw, principals, expected_active):
        snap = snapshot_for(raw)
        active = 0
        max_active = 0
        entered = asyncio.Event()
        gate = asyncio.Event()

        async def handler(target, request):
            nonlocal active, max_active
            active += 1
            max_active = max(max_active, active)
            if active >= expected_active:
                entered.set()
            await gate.wait()
            active -= 1
            return result([node_record("gpu-debug", "n1")])

        transport = StubTransport(handler)
        store = JobStore(tmp_path / f"state-{len(principals)}-{expected_active}")
        limiter = RateLimiter(store.state_root, snap)
        service = SlurmInspectionService(
            transport=transport,
            job_store=store,
            rate_limiter=limiter,
            request_factory=request_factory,
            cursor_secret=b"test-cursor-secret",
        )
        clock = FakeClock()
        tasks = [
            asyncio.create_task(
                service.inspect(
                    snap, principal, "rosi", "partitions",
                    queue="short", now=clock.now(),
                )
            )
            for principal in principals
        ]
        await asyncio.wait_for(entered.wait(), timeout=2.0)
        assert active == expected_active
        gate.set()
        pages = await asyncio.gather(*tasks)
        assert all(page.unavailable is False for page in pages)
        return max_active

    # One principal: per-principal limit is 2.
    principal_max = await run_limited(
        base_raw(), ["A", "A", "A", "A", "A"], 2
    )
    assert principal_max == 2

    # Five principals on one route: per-route limit is 4.
    raw = copy.deepcopy(base_raw())
    for index in range(5):
        raw["clients"][f"P{index}"] = {
            "token": f"tok-p{index}",
            "targets": ["rosi"],
            "job_limits": {"rosi": 0},
            "allowed_queues": {"rosi": ["short"]},
        }
    route_max = await run_limited(
        raw, [f"P{index}" for index in range(5)], 4
    )
    assert route_max == 4


# ---------------------------------------------------------------------------
# P03: principal isolation, hidden objects and cache/cursor separation
# ---------------------------------------------------------------------------


async def test_p03_hidden_queue_and_partition_identical_to_absent(tmp_path):
    records = [
        node_record("gpu-debug", "n1"),
        node_record("gpu", "n2"),
        node_record("gpu-long", "n3"),
    ]
    env = make_service(
        tmp_path,
        transport=StubTransport(lambda t, r: result(records)),
    )
    clock = FakeClock()

    # A sees both visible queues; a second identical call hits the cache.
    page_a = await env.service.inspect(
        env.snapshot, "A", "rosi", "partitions", now=clock.now()
    )
    assert set(_rows_by_partition(page_a)) == {"gpu-debug", "gpu"}
    assert _rows_by_partition(page_a)["gpu-debug"]["queues"] == ["short"]
    assert _rows_by_partition(page_a)["gpu"]["queues"] == ["long"]
    assert len(env.transport.calls) == 1
    again = await env.service.inspect(
        env.snapshot, "A", "rosi", "partitions", now=clock.now()
    )
    assert len(env.transport.calls) == 1
    assert again.policy_revision == page_a.policy_revision

    # B's cache is separate (no cross-principal cache) and scoped to its own
    # visible queue, even though the remote rows contain the hidden partition.
    page_b = await env.service.inspect(
        env.snapshot, "B", "rosi", "partitions", now=clock.now()
    )
    assert len(env.transport.calls) == 2
    assert set(_rows_by_partition(page_b)) == {"gpu-debug"}
    assert _rows_by_partition(page_b)["gpu-debug"]["queues"] == ["short"]
    assert all(row["partition"] != "gpu" for row in page_b.rows)

    # Hidden alias and unknown alias produce the identical not_found error and
    # neither triggers a remote call.
    calls_before = len(env.transport.calls)
    with pytest.raises(PolicyError) as hidden_queue:
        await env.service.inspect(
            env.snapshot, "B", "rosi", "partitions", queue="long",
            now=clock.now(),
        )
    with pytest.raises(PolicyError) as absent_queue:
        await env.service.inspect(
            env.snapshot, "B", "rosi", "partitions", queue="no-such-queue",
            now=clock.now(),
        )
    assert hidden_queue.value.code == absent_queue.value.code == "not_found"
    assert hidden_queue.value.safe_message == absent_queue.value.safe_message
    assert len(env.transport.calls) == calls_before

    # Queue "short" works for B and returns only gpu-debug.
    short_b = await env.service.inspect(
        env.snapshot, "B", "rosi", "partitions", queue="short",
        now=clock.now(),
    )
    assert set(_rows_by_partition(short_b)) == {"gpu-debug"}

    # Discovery partition hidden vs absent: identical 404, no RPC, and no
    # hidden partition row leaks to C.
    calls_before = len(env.transport.calls)
    with pytest.raises(PolicyError) as hidden_part:
        await env.service.inspect(
            env.snapshot, "C", "rosi", "discover_partitions",
            partition="gpu-long", now=clock.now(),
        )
    with pytest.raises(PolicyError) as absent_part:
        await env.service.inspect(
            env.snapshot, "C", "rosi", "discover_partitions",
            partition="does-not-exist", now=clock.now(),
        )
    assert hidden_part.value.code == absent_part.value.code == "not_found"
    assert hidden_part.value.safe_message == absent_part.value.safe_message
    assert len(env.transport.calls) == calls_before

    disc_a = await env.service.inspect(
        env.snapshot, "A", "rosi", "discover_partitions",
        partition="gpu-long", now=clock.now(),
    )
    assert set(_rows_by_partition(disc_a)) == {"gpu-long"}
    assert disc_a.rows[0]["queues"] == []
    disc_c = await env.service.inspect(
        env.snapshot, "C", "rosi", "discover_partitions",
        partition="gpu-debug", now=clock.now(),
    )
    assert set(_rows_by_partition(disc_c)) == {"gpu-debug"}

    # Policy reload/revision change invalidates old cached results and cursors.
    raw2 = copy.deepcopy(base_raw())
    raw2["clients"]["A"]["allowed_queues"]["rosi"] = ["short"]
    raw2["clients"]["A"]["slurm_discovery"]["rosi"] = ["gpu-debug"]
    snap2 = snapshot_for(raw2)
    assert snap2.revision != env.snapshot.revision
    page_new = await env.service.inspect(
        snap2, "A", "rosi", "partitions", now=clock.now()
    )
    assert page_new.policy_revision == snap2.revision
    assert set(_rows_by_partition(page_new)) == {"gpu-debug"}
    assert len(env.transport.calls) > calls_before


async def test_p03_jobs_accounting_diagnose_and_cursor_isolation(tmp_path):
    env = make_service(tmp_path / "jobs")
    clock = FakeClock()
    rec_a = save_job(
        env.store, owner="A", slurm_job_id="500", partition="gpu",
        queue="long", request_id="a",
    )
    rec_b = save_job(
        env.store, owner="B", slurm_job_id="501", partition="gpu-debug",
        queue="short", request_id="b",
    )
    calls = {"jobs": 0, "accounting": 0}

    def handler(target, request):
        kind = request.kind
        if kind == "jobs":
            calls["jobs"] += 1
            return result(
                [
                    managed_job(rec_a, user="agent"),
                    managed_job(rec_b, user="agent"),
                ]
            )
        if kind == "accounting":
            calls["accounting"] += 1
            sid = request.filters.scheduler_id
            if sid == "500":
                return result([managed_accounting(rec_a)])
            return result([managed_accounting(rec_b)])
        return result([managed_job(rec_a)])

    env.transport.handler = handler
    page_a = await env.service.inspect(
        env.snapshot, "A", "rosi", "jobs", now=clock.now()
    )
    page_b = await env.service.inspect(
        env.snapshot, "B", "rosi", "jobs", now=clock.now()
    )
    assert [row["managed_job_id"] for row in page_a.rows] == [rec_a.job_id]
    assert [row["managed_job_id"] for row in page_b.rows] == [rec_b.job_id]
    assert calls["jobs"] == 2  # cache is per principal, never shared

    # A's accounting cache does not serve B and foreign job ids are identical
    # to absent ones.
    acct_a = await env.service.inspect(
        env.snapshot, "A", "rosi", "accounting",
        job_id=rec_a.job_id, now=clock.now(),
    )
    assert acct_a.unavailable is False
    assert acct_a.rows[0]["managed_job_id"] == rec_a.job_id
    acct_b = await env.service.inspect(
        env.snapshot, "B", "rosi", "accounting",
        job_id=rec_b.job_id, now=clock.now(),
    )
    assert acct_b.unavailable is False
    assert acct_b.rows[0]["managed_job_id"] == rec_b.job_id
    assert calls["accounting"] == 2

    for operation in ("accounting", "diagnose"):
        with pytest.raises(PolicyError) as foreign:
            await env.service.inspect(
                env.snapshot, "B", "rosi", operation,
                job_id=rec_a.job_id, now=clock.now(),
            )
        with pytest.raises(PolicyError) as absent:
            await env.service.inspect(
                env.snapshot, "B", "rosi", operation,
                job_id="job-" + "0" * 32, now=clock.now(),
            )
        assert foreign.value.code == absent.value.code == "not_found"
        assert foreign.value.safe_message == absent.value.safe_message

    # Top-level diagnose helper enforces ownership when a principal is given.
    with pytest.raises(PolicyError) as foreign_diag:
        await diagnose_job(
            env.snapshot, rec_a, principal="B", now=clock.now(),
            service=env.service,
        )
    assert foreign_diag.value.code == "not_found"

    # Cursor from A cannot be replayed by B for the same operation/filter.
    raw = base_raw()
    raw["pagination"] = {
        "default": 2,
        "max": 5,
        "cursor-ttl-seconds": 600,
        "cursor-max-offset": 10000,
    }
    snap = snapshot_for(raw)
    associations = [
        assoc_row(
            f"proj-{i}", partition="gpu-debug", user="alice",
        )
        for i in range(5)
    ]
    cursor_env = make_service(
        tmp_path / "cursor",
        snapshot=snap,
        transport=StubTransport(lambda t, r: result(associations)),
    )
    c_clock = FakeClock()
    first = await cursor_env.service.inspect(
        cursor_env.snapshot, "A", "rosi", "own_associations",
        partition="gpu-debug", now=c_clock.now(),
    )
    assert first.next_cursor is not None
    with pytest.raises(PolicyError) as foreign_cursor:
        await cursor_env.service.inspect(
            cursor_env.snapshot, "B", "rosi", "own_associations",
            partition="gpu-debug", cursor=first.next_cursor,
            now=c_clock.now(),
        )
    assert foreign_cursor.value.code == "invalid_request"
    b_page = await cursor_env.service.inspect(
        cursor_env.snapshot, "B", "rosi", "own_associations",
        partition="gpu-debug", now=c_clock.now(),
    )
    assert [row["account"] for row in b_page.rows] == ["proj-0", "proj-1"]


# ---------------------------------------------------------------------------
# D01: discovery-only unprofiled source; separate grants; no profile created
# ---------------------------------------------------------------------------


async def test_r8_inspection_injected_clock_and_target_config_transport(tmp_path):
    """Deterministic clock and TargetConfig (custom bundle) at transport."""
    clock = FakeClock(start=EPOCH)
    raw = copy.deepcopy(base_raw())
    snap = snapshot_for(raw)
    calls = {"inspect": 0}

    class RecordingCapabilitiesTransport(StubTransport):
        def __init__(self, handler):
            super().__init__(handler)
            self.cap_targets: list[object] = []

        def capabilities(self, target):
            self.cap_targets.append(target)
            return SimpleNamespace(
                operations=frozenset({"INSPECT"}),
                inspect_operations=frozenset({"partitions"}),
                available=True,
                stdout_stderr_separated=True,
            )

    def handler(target, request):
        calls["inspect"] += 1
        return result([node_record("gpu-debug", "n1", cpus=24)])

    transport = RecordingCapabilitiesTransport(handler)
    store = JobStore(tmp_path / "state")
    limiter = RateLimiter(tmp_path / "state", snap)
    service = SlurmInspectionService(
        transport=transport,
        job_store=store,
        rate_limiter=limiter,
        request_factory=request_factory,
        cursor_secret=b"r8-clock-secret",
        clock=clock.now,
    )
    # No explicit now: the injected clock supplies request time and cache TTL.
    page = await service.inspect(snap, "A", "rosi", "partitions", queue="short")
    assert page.unavailable is False
    assert calls["inspect"] == 1
    target_seen = transport.calls[-1].target
    assert target_seen is snap.config.targets["rosi"]
    assert getattr(target_seen, "name", None) == "rosi"
    assert transport.cap_targets[-1] is snap.config.targets["rosi"]

    clock.advance(10)
    page = await service.inspect(snap, "A", "rosi", "partitions", queue="short")
    assert page.unavailable is False
    assert calls["inspect"] == 1  # cache hit at injected time

    clock.advance(31)
    page = await service.inspect(snap, "A", "rosi", "partitions", queue="short")
    assert page.unavailable is False
    assert calls["inspect"] == 2  # TTL expired under the injected clock


async def test_d01_discovery_only_source_without_profile_and_grants(tmp_path):
    records = [
        node_record(
            "gpu-long", "n1", cpus=64, memory_mib=64000,
            gpus=[("a100", 4)], features=("gpu", "a100"),
        ),
    ]
    transport = StubTransport(lambda t, r: result(records))
    # Discovery on an unprofiled source must not require a job store or rate
    # limiter (the source has no resource pool).
    service = SlurmInspectionService(
        transport=transport,
        job_store=None,
        rate_limiter=None,
        request_factory=request_factory,
        cursor_secret=b"d01-secret",
    )
    snap = snapshot_for()
    assert snap.targets["source"].queues == {}
    assert snap.targets["source"].resource_pool is None
    revision_before = snap.revision
    clock = FakeClock()

    page = await service.inspect(
        snap, "D", "source", "discover_partitions",
        partition="gpu-long", now=clock.now(),
    )
    assert page.unavailable is False
    assert page.operation == "discover_partitions"
    assert set(_rows_by_partition(page)) == {"gpu-long"}
    row = page.rows[0]
    assert row["queues"] == []
    assert row["total_nodes"] == 1
    assert row["total_gpus"] == 4
    assert row["node_shapes"][0]["gpus"] == [{"type": "a100", "count": 4}]
    request = transport.calls[-1].request
    assert request.kind == "discover_partitions"
    assert request.filters.partition == "gpu-long"

    inventory = await service.inventory(
        snap, "D", "source", partition="gpu-long", now=clock.now()
    )
    assert isinstance(inventory, InventorySnapshot)
    assert inventory.observed_at == OBSERVED
    assert inventory.stale is False
    assert len(inventory.partitions) == 1
    assert len(inventory.node_shapes) == 1

    associations = [
        assoc_row(
            "proj-a", partition="gpu-long", qos="normal",
            default_qos="normal", user="alice",
        )
    ]
    transport.handler = lambda t, r: result(associations)
    assoc_page = await service.inspect(
        snap, "D", "source", "own_associations",
        partition="gpu-long", now=clock.now(),
    )
    assert assoc_page.unavailable is False
    assert [row["account"] for row in assoc_page.rows] == ["proj-a"]

    # Discovery does not confer standard queue inspection; source has no
    # inspect policy and no queue profile was created.
    with pytest.raises(PolicyError) as denied_inspect:
        await service.inspect(
            snap, "D", "source", "partitions", now=clock.now()
        )
    assert denied_inspect.value.code == "operation_denied"
    assert snap.revision == revision_before
    assert snap.targets["source"].queues == {}

    # Hidden partition for D is identical to an absent partition; E has no
    # discovery grant at all and is denied.
    transport.handler = lambda t, r: result(records)
    with pytest.raises(PolicyError) as hidden:
        await service.inspect(
            snap, "D", "source", "discover_partitions",
            partition="gpu-debug", now=clock.now(),
        )
    with pytest.raises(PolicyError) as absent:
        await service.inspect(
            snap, "D", "source", "discover_partitions",
            partition="no-such-partition", now=clock.now(),
        )
    assert hidden.value.code == absent.value.code == "not_found"
    assert hidden.value.safe_message == absent.value.safe_message
    for operation in ("discover_partitions", "own_associations"):
        with pytest.raises(PolicyError) as denied:
            await service.inspect(
                snap, "E", "source", operation, now=clock.now()
            )
        assert denied.value.code == "operation_denied"

    # Inspection on rosi and discovery are independent grants: F may inspect
    # its allowed queue but cannot discover gpu-long.
    rosi_env = make_service(
        tmp_path / "rosi",
        snapshot=snap,
        transport=StubTransport(lambda t, r: result([
            node_record("gpu-debug", "n1"),
            node_record("gpu-long", "n2"),
        ])),
    )
    assert rosi_env.service is not None
    f_page = await rosi_env.service.inspect(
        snap, "F", "rosi", "partitions", queue="short", now=clock.now(),
    )
    assert set(_rows_by_partition(f_page)) == {"gpu-debug"}
    with pytest.raises(PolicyError) as f_discover:
        await rosi_env.service.inspect(
            snap, "F", "rosi", "discover_partitions",
            partition="gpu-debug", now=clock.now(),
        )
    assert f_discover.value.code == "operation_denied"
    # Every remote call was an INSPECT request; no validation/submission path.
    assert all(call.request.kind in INSPECT_OPERATIONS for call in transport.calls)
    assert all(
        call.request.kind in INSPECT_OPERATIONS
        for call in rosi_env.transport.calls
    )


async def test_i04_rate_limiter_required_fail_closed_and_retry_after(tmp_path):
    # A pooled target requires a rate limiter; missing it fails closed before
    # any remote call.
    import os

    old_env = os.environ.pop("COMPUTEMCP_STATE_DIR", None)
    try:
        transport = StubTransport(
            lambda t, r: result([node_record("gpu-debug", "n1")])
        )
        service = SlurmInspectionService(
            transport=transport,
            job_store=None,
            rate_limiter=None,
            request_factory=request_factory,
            cursor_secret=b"rate-secret",
        )
        with pytest.raises(PolicyError) as missing:
            await service.inspect(
                snapshot_for(), "A", "rosi", "partitions", queue="short",
                now=EPOCH,
            )
        assert missing.value.code == "rate_limit_unavailable"
        assert transport.calls == []
    finally:
        if old_env is not None:
            os.environ["COMPUTEMCP_STATE_DIR"] = old_env

    raw = base_raw()
    raw["resource_pools"]["rosi-pool"]["max-inspections-per-minute"] = 1
    snap = snapshot_for(raw)
    env = make_service(tmp_path / "limit", snapshot=snap)
    first = await env.service.inspect(
        env.snapshot, "A", "rosi", "partitions", queue="short", now=EPOCH
    )
    assert first.unavailable is False
    calls_before = len(env.transport.calls)
    with pytest.raises(PolicyError) as limited:
        await env.service.inspect(
            env.snapshot, "A", "rosi", "partitions", queue="long", now=EPOCH
        )
    assert limited.value.code == "rate_limited"
    assert isinstance(limited.value.retry_after, int)
    assert 1 <= limited.value.retry_after <= 60
    # Denied request never reached the transport.
    assert len(env.transport.calls) == calls_before

    # discover_partitions costs 2, which exceeds a limit of 1 entirely.
    with pytest.raises(PolicyError) as discover_limited:
        await env.service.inspect(
            env.snapshot, "A", "rosi", "discover_partitions",
            now=EPOCH,
        )
    assert discover_limited.value.code == "rate_limited"
    assert discover_limited.value.retry_after == 60


async def test_i04_missing_capability_registry_and_field_grant_fail_closed(
    tmp_path, monkeypatch
):
    import os

    class NoInspectTransport(StubTransport):
        def capabilities(self, target):
            return SimpleNamespace(
                operations=frozenset(),
                inspect_operations=frozenset(),
            )

    transport = NoInspectTransport(
        lambda t, r: result([node_record("gpu-debug", "n1")])
    )
    snap = snapshot_for()
    store = JobStore(tmp_path / "cap-state")
    limiter = RateLimiter(tmp_path / "cap-state", snap)
    service = SlurmInspectionService(
        transport=transport,
        job_store=store,
        rate_limiter=limiter,
        request_factory=request_factory,
        cursor_secret=b"cap-secret",
    )
    page = await service.inspect(
        snap, "A", "rosi", "partitions", queue="short", now=EPOCH
    )
    assert page.unavailable is True
    assert page.rows == ()
    # Capability gate runs before rate charging and before any RPC.
    assert transport.calls == []
    assert not (tmp_path / "cap-state" / "rate").exists()

    # Missing job registry fails closed for jobs/accounting without RPC.
    monkeypatch.delenv("COMPUTEMCP_STATE_DIR", raising=False)
    no_store_transport = StubTransport(
        lambda t, r: result([job_row("500", partition="gpu")])
    )
    no_store = SlurmInspectionService(
        transport=no_store_transport,
        job_store=None,
        rate_limiter=None,
        request_factory=request_factory,
        cursor_secret=b"nostore-secret",
    )
    jobs_page = await no_store.inspect(
        snap, "A", "rosi", "jobs", now=EPOCH
    )
    assert jobs_page.unavailable is True
    assert jobs_page.rows == ()
    accounting_page = await no_store.inspect(
        snap, "A", "rosi", "accounting",
        job_id="job-" + "1" * 32, now=EPOCH,
    )
    assert accounting_page.unavailable is True
    assert accounting_page.rows == ()
    assert no_store_transport.calls == []

    # own_associations additionally requires the discovery field grant.
    raw = copy.deepcopy(base_raw())
    raw["targets"]["rosi"]["slurm"]["discovery"]["fields"] = [
        "partition-limits",
        "node-shapes",
    ]
    snap_no_field = snapshot_for(raw)
    env_no_field = make_service(tmp_path / "nofield", snapshot=snap_no_field)
    with pytest.raises(PolicyError) as denied:
        await env_no_field.service.inspect(
            snap_no_field, "A", "rosi", "own_associations",
            partition="gpu-long", now=EPOCH,
        )
    assert denied.value.code == "operation_denied"
    assert env_no_field.transport.calls == []
    # discover_partitions itself remains permitted for the same scope.
    ok = await env_no_field.service.inspect(
        snap_no_field, "A", "rosi", "discover_partitions",
        partition="gpu-long", now=EPOCH,
    )
    assert ok.unavailable is False
    assert os.environ.get("COMPUTEMCP_STATE_DIR") is None


# ---------------------------------------------------------------------------
# Legacy v1 regression: additive v2 selection/metadata never changes v1 shape
# ---------------------------------------------------------------------------


async def test_legacy_v1_inspection_payload_unchanged_and_environment_filter_rejected(
    tmp_path,
):
    records = [
        node_record("gpu-debug", "n1"),
        node_record("gpu", "n2"),
        node_record("gpu-long", "n3"),
    ]
    associations = [
        assoc_row("proj-a", partition="gpu-long", user="alice"),
    ]

    def handler(target, request):
        if request.kind in ("partitions", "discover_partitions"):
            return result(records)
        if request.kind == "jobs":
            return result([managed_job(rec)])
        if request.kind == "accounting":
            return result([managed_accounting(rec)])
        if request.kind == "diagnose":
            return result([managed_job(rec)])
        return result(associations)

    env = make_service(
        tmp_path,
        transport=StubTransport(handler),
    )
    clock = FakeClock()
    rec = save_job(
        env.store,
        owner="A",
        slurm_job_id="500",
        partition="gpu",
        queue="long",
        request_id="legacy",
    )

    partitions = await env.service.inspect(
        env.snapshot, "A", "rosi", "partitions", queue="short",
        now=clock.now(),
    )
    assert partitions.selection is None
    assert "selection" not in partitions.to_dict()
    short_row = _rows_by_partition(partitions)["gpu-debug"]
    assert short_row["queues"] == ["short"]
    assert "queue_metadata" not in short_row

    discover = await env.service.inspect(
        env.snapshot, "A", "rosi", "discover_partitions",
        partition="gpu-long", now=clock.now(),
    )
    assert discover.selection is None
    assert discover.rows[0]["queues"] == []
    assert "queue_metadata" not in discover.rows[0]

    inventory = await env.service.inventory(
        env.snapshot, "A", "rosi", partition="gpu-long", now=clock.now()
    )
    assert inventory.selection is None
    assert "selection" not in inventory.to_dict()
    assert all("queue_metadata" not in row for row in inventory.partitions)

    jobs = await env.service.inspect(
        env.snapshot, "A", "rosi", "jobs", now=clock.now()
    )
    assert [row["managed_job_id"] for row in jobs.rows] == [rec.job_id]
    assert "environment" not in jobs.rows[0]
    accounting = await env.service.inspect(
        env.snapshot, "A", "rosi", "accounting",
        job_id=rec.job_id, now=clock.now(),
    )
    assert "environment" not in accounting.rows[0]
    assert "queue" not in accounting.rows[0]
    diagnose = await env.service.inspect(
        env.snapshot, "A", "rosi", "diagnose",
        job_id=rec.job_id, now=clock.now(),
    )
    assert "environment" not in diagnose.rows[0]
    assert "queue" not in diagnose.rows[0]
    own = await env.service.inspect(
        env.snapshot, "A", "rosi", "own_associations",
        partition="gpu-long", now=clock.now(),
    )
    assert own.selection is None

    calls = len(env.transport.calls)
    for operation, kwargs in (
        ("partitions", {}),
        ("jobs", {}),
        ("accounting", {"job_id": rec.job_id}),
        ("diagnose", {"job_id": rec.job_id}),
        ("discover_partitions", {"partition": "gpu-long"}),
        ("own_associations", {"partition": "gpu-long"}),
    ):
        with pytest.raises(PolicyError) as exc:
            await env.service.inspect(
                env.snapshot,
                "A",
                "rosi",
                operation,
                environment="development",
                now=clock.now(),
                **kwargs,
            )
        assert exc.value.code == "invalid_request"
    with pytest.raises(PolicyError) as inv_exc:
        await env.service.inventory(
            env.snapshot, "A", "rosi", environment="development",
            now=clock.now(),
        )
    assert inv_exc.value.code == "invalid_request"
    with pytest.raises(PolicyError) as module_exc:
        await inspect_slurm(
            env.snapshot,
            "A",
            "rosi",
            "partitions",
            environment="development",
            now=clock.now(),
            service=env.service,
        )
    assert module_exc.value.code == "invalid_request"
    assert len(env.transport.calls) == calls


async def test_r4d_inspection_requires_capability_and_parser_version(tmp_path):
    class ParserCapTransport(StubTransport):
        def __init__(self, *, parser, advertised, separator=True):
            super().__init__(
                lambda t, r: result(
                    [node_record("gpu-debug", "n1")], parser_version=parser
                )
            )
            self.advertised = advertised
            self.separator = separator

        def capabilities(self, target):
            return SimpleNamespace(
                operations=frozenset({"INSPECT"}),
                inspect_operations=frozenset({"partitions"}),
                available=True,
                stdout_stderr_separated=self.separator,
                parser_versions=self.advertised,
            )

    snap = snapshot_for()

    def make_service(transport):
        return SlurmInspectionService(
            transport=transport,
            job_store=JobStore(tmp_path / "r4d-state"),
            rate_limiter=RateLimiter(tmp_path / "r4d-state", snap),
            request_factory=request_factory,
            cursor_secret=b"r4d-secret",
        )

    advertised = {"sinfo": "sinfo-delimited-v2"}
    good = ParserCapTransport(
        parser="sinfo-delimited-v2", advertised=advertised
    )
    page = await make_service(good).inspect(
        snap, "A", "rosi", "partitions", queue="short", now=EPOCH
    )
    assert page.unavailable is False
    assert len(page.rows) == 1

    wrong = ParserCapTransport(
        parser="sinfo-delimited-v0", advertised=advertised
    )
    page = await make_service(wrong).inspect(
        snap, "A", "rosi", "partitions", queue="short", now=EPOCH
    )
    assert page.unavailable is True
    assert page.rows == ()

    missing_sep = ParserCapTransport(
        parser="sinfo-delimited-v2",
        advertised=advertised,
        separator=False,
    )
    page = await make_service(missing_sep).inspect(
        snap, "A", "rosi", "partitions", queue="short", now=EPOCH
    )
    assert page.unavailable is True
    assert missing_sep.calls == []
