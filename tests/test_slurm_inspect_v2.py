# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Config v2 (queue-local environment) inspection tests (N1F).

Covers access-tree authorization, stub visibility, filtered inventory,
environment selection/defaults, physical partition filtering, duplicate-alias
ambiguity, cache/cursor isolation and sanitized metadata.  Everything is
offline and uses StubTransport/FakeClock with configs loaded through the real
v2 parser.
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import json
import threading
from types import MappingProxyType, SimpleNamespace

import pytest

from compute_mcp.config import ConfigError, parse_config
from compute_mcp.jobs import (
    JobRecord,
    JobStore,
    RateLimiter,
    managed_job_name,
    normalize_scheduler_state,
    scheduler_state_class,
)
from compute_mcp.slurm_inspect import (
    INSPECT_OPERATIONS,
    InventorySnapshot,
    SlurmInspectionService,
    diagnose_job,
    inspect_slurm,
)
from compute_mcp.slurm_policy import (
    PlanInput,
    PlanInvalid,
    PolicyDenied,
    PolicyError,
    build_policy_snapshot,
    resolve_effective_plan,
)

from fakes.slurm_ops import FakeClock

OBSERVED = "2023-11-14T22:13:20Z"
EPOCH = 1_700_000_000.0
PIN_A = "SHA256:" + "A" * 43
PIN_B = "SHA256:" + "B" * 43
PIN_C = "SHA256:" + "C" * 43
PIN_D = "SHA256:" + "D" * 43
IMAGE_DIGEST = "sha256:" + "0123456789abcdef" * 4
CLEAN_IMAGE = "/scratch/operator/prepared/benchmark.sif"
STORAGE_ROOT = "/scratch/operator/computemcp"
HOME_BASE = "/scratch/operator/homes"

ALL_PARTITIONS = (
    "gpu-v100-int",
    "gpu-h100",
    "cpu-new",
    "gpu-next",
    "hidden-part",
)


# ---------------------------------------------------------------------------
# Config v2 fixture
# ---------------------------------------------------------------------------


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
                    "client_key": "/home/operator/.ssh/computemcp",
                    "route_host_key_sha256": PIN_D,
                    "host_key_check": "on",
                    "job_transport": "mux",
                    "home_base": HOME_BASE,
                    "root_mode": "fakeroot",
                    "bundle": {"source": "computemcp-container"},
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
                                "time": "12:00:00",
                                "nodes": 2,
                                "gpus-per-node": 4,
                                "cpus-per-node": 48,
                                "mem-per-node": "300000M",
                            },
                            "node": {
                                "cpus": 48,
                                "gpus": 4,
                                "memory": "300000M",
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
                                "time": "04:00:00",
                                "nodes": 1,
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
                                "min-interval-seconds": 15,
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
                "outsider": {"token": "tok-outsider", "access": {}},
            },
        }
    )


def snapshot_for(raw: dict | None = None):
    cfg = parse_config(raw if raw is not None else base_v2_raw())
    snap = cfg.policy_snapshot
    assert snap is not None
    return snap


def _replace_policy_fields(snapshot, **policy_updates):
    """Build a new snapshot after editing the target policy (manual tests)."""
    config = snapshot.config
    target = config.targets["rosi"]
    policy = target.slurm_policy
    assert policy is not None
    new_policy = dataclasses.replace(policy, **policy_updates)
    new_target = dataclasses.replace(target, slurm_policy=new_policy)
    new_config = dataclasses.replace(
        config,
        targets={**config.targets, "rosi": new_target},
        policy_snapshot=None,
    )
    return build_policy_snapshot(new_config)


def _replace_stub(snapshot, alias: str, stub):
    policy = snapshot.targets["rosi"]
    queues = dict(policy.queues)
    queues[alias] = stub
    return _replace_policy_fields(snapshot, queues=MappingProxyType(queues))


# ---------------------------------------------------------------------------
# Transport, records and service helpers
# ---------------------------------------------------------------------------


class StubTransport:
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


_INFER_SACCT_VARIANT = object()


def result(
    records=(),
    *,
    status="ok",
    code="ok",
    observed_at=OBSERVED,
    parser_version="stub-parser-v1",
    remote_cost=1,
    sacct_field_variant=_INFER_SACCT_VARIANT,
):
    if sacct_field_variant is _INFER_SACCT_VARIANT:
        rows = tuple(records)
        if any(isinstance(row, dict) and "timed_out" in row for row in rows):
            sacct_field_variant = "timed_out"
        elif not rows or any(
            isinstance(row, dict)
            and {"account", "elapsed", "exit_code"} <= set(row)
            for row in rows
        ):
            sacct_field_variant = "base"
        else:
            sacct_field_variant = None
    return SimpleNamespace(
        status=status,
        code=code,
        records=records,
        observed_at=observed_at,
        parser_version=parser_version,
        remote_cost=remote_cost,
        sacct_field_variant=sacct_field_variant,
    )


def node_record(partition, node=None, **overrides):
    row = {
        "partition": partition,
        "node": node or f"{partition}-n1",
        "state": "idle",
        "state_flags": [],
        "unavailable": False,
        "cpus": 48,
        "memory_mib": 300000,
        "gres": "",
        "gpus": [],
        "gpu_count": 0,
        "features": [],
        "partition_state": "up",
        "partition_unavailable": False,
        "partition_time_limit_minutes": 60,
        "partition_time_limit_unlimited": False,
        "partition_node_count": 1,
    }
    row.update(overrides)
    return row


def nodes_row(partition, node=None, **overrides):
    row = {
        "partition": partition,
        "node": node or f"{partition}-n1",
        "state": "idle",
        "state_flags": [],
        "unavailable": False,
        "reason": None,
        "cpus": 48,
        "memory_mib": 300000,
        "gres": "",
        "gpus": [],
        "gpu_count": 0,
        "features": [],
        "partition_state": "up",
        "partition_unavailable": False,
    }
    row.update(overrides)
    return row


def job_row(scheduler_id="500", **overrides):
    state = overrides.get("state", "PENDING")
    row = {
        "source": "squeue",
        "scheduler_id": scheduler_id,
        "state": state,
        "normalized_state": normalize_scheduler_state(state) or state,
        "state_class": scheduler_state_class(state),
        "partition": "gpu-v100-int",
        "job_name": "job",
        "user": "site-login",
        "cpus": 4,
        "nodes": 1,
        "time": "00:01:00",
        "nodelist": None,
        "reason": "Resources",
        "estimated_start": None,
    }
    row.update(overrides)
    return row


def accounting_row(scheduler_id="500", **overrides):
    state = overrides.get("state", "COMPLETED")
    row = {
        "source": "sacct",
        "scheduler_id": scheduler_id,
        "state": state,
        "normalized_state": normalize_scheduler_state(state) or state,
        "state_class": scheduler_state_class(state),
        "partition": "gpu-v100-int",
        "account": "project123",
        "user": "site-login",
        "elapsed": "00:01:00",
        "exit_code": "0:0",
        "start": OBSERVED,
        "end": "2023-11-14T22:15:20Z",
        "submit": "2023-11-14T22:13:18Z",
        "job_name": "job",
        "comment": "",
        "cluster": None,
        "node_list": "gpu-v100-int-n1",
        "timed_out": False,
        "derived_exit_code": "0:0",
        "reason": None,
    }
    row.update(overrides)
    return row


def managed_job(record, **overrides):
    values = dict(
        scheduler_id=record.slurm_job_id,
        partition=record.partition,
        job_name=managed_job_name(record.job_id),
        user="site-login",
        comment="ignored-comment",
    )
    values.update(overrides)
    return job_row(**values)


def managed_accounting(record, **overrides):
    values = dict(
        scheduler_id=record.slurm_job_id,
        partition=record.partition,
        user="site-login",
        job_name=managed_job_name(record.job_id),
        comment="ignored-comment",
        cluster=None,
    )
    values.update(overrides)
    return accounting_row(**values)


def assoc_row(account="project123", **overrides):
    row = {
        "source": "sacctmgr",
        "user": "alice",
        "account": account,
        "partition": None,
        "qos": "normal",
        "default_qos": "normal",
        "max_nodes": None,
        "max_nodes_unlimited": False,
    }
    row.update(overrides)
    return row


def partition_rows(partitions=ALL_PARTITIONS):
    return [node_record(partition) for partition in partitions]


def association_rows(partitions=("gpu-next", "gpu-h100", "hidden-part")):
    return [
        assoc_row(f"acct-{index}", partition=partition)
        for index, partition in enumerate(partitions)
    ]


class MemoryStore:
    def __init__(self, records):
        self.records = list(records)
        self.last_scan_errors = []

    def scan(self):
        return list(self.records)

    def try_load_record(self, job_id):
        for record in self.records:
            if record.job_id == job_id:
                return record
        return None


def make_job_record(owner, *, request_id, queue, partition, environment, sid):
    record = JobRecord(
        job_id="job-" + __import__("hashlib").sha256(
            f"{owner}:{request_id}".encode("utf-8")
        ).hexdigest()[:32],
        request_id=request_id,
        owner_client_id=owner,
        target="rosi",
        kind="private",
        state="pending",
        slurm_job_id=sid,
        partition=partition,
        queue=queue,
        created_at=EPOCH,
        updated_at=EPOCH,
        submitted_at=EPOCH,
    )
    record.environment = environment  # additive environment identity
    return record


def make_preset_job_record(
    owner, *, request_id, queue, partition, environment, sid, alias="short"
):
    record = make_job_record(
        owner,
        request_id=request_id,
        queue=queue,
        partition=partition,
        environment=environment,
        sid=sid,
    )
    deployment_id = f"rosi/queues/{queue}/environments/{environment}"
    record.schema_version = 4
    record.deployment_id = deployment_id
    record.deployment_identity = {
        "target": "rosi",
        "queue": queue,
        "environment": environment,
        "partition": partition,
        "deployment_id": deployment_id,
    }
    record.recipe_build_revision = "sha256:" + "c" * 64
    record.selector = alias
    record.preset_alias = alias
    record.preset_binding_digest = "sha256:" + "a" * 64
    record.preset_lock_digest = "sha256:" + "b" * 64
    record.preset_parent_chain = (alias,)
    record.requested_selectors = {"target": {"named": alias}}
    return record


def make_service(
    tmp_path,
    *,
    snapshot=None,
    transport=None,
    store=None,
    limiter=None,
    cursor_secret=b"v2-test-cursor-secret",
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


def rows_by_partition(rows):
    return {row["partition"]: row for row in rows}


def _plan(
    snapshot,
    principal,
    *,
    queue=None,
    environment=None,
    mode="preview",
    kind="private",
):
    return resolve_effective_plan(
        snapshot,
        PlanInput(
            principal=principal,
            target="rosi",
            queue=queue,
            environment=environment,
            kind=kind,
            request_id="req",
        ),
        mode=mode,
    )


def _assert_no_protected_fields(payload):
    dumped = json.dumps(payload, sort_keys=True)
    for forbidden in (
        STORAGE_ROOT,
        HOME_BASE,
        CLEAN_IMAGE,
        "host_key_sha256",
        "clean-image",
        "clean_image",
        "tok-alpaka",
        "tok-restricted",
        "tok-cpuonly",
        PIN_A,
        PIN_B,
        PIN_C,
        PIN_D,
    ):
        assert forbidden not in dumped
    assert "SHA256:" not in dumped


# ---------------------------------------------------------------------------
# two users, environment scopes, dotted/wildcard, cache/pagination
# ---------------------------------------------------------------------------


async def test_two_users_inherited_local_envs_dotted_wildcard_cache_pagination_no_disclosure(
    tmp_path,
):
    snap = snapshot_for()
    transport = StubTransport(
        lambda target, request: result(partition_rows())
        if request.kind in ("partitions", "discover_partitions")
        else result(association_rows())
    )
    env = make_service(tmp_path, snapshot=snap, transport=transport)
    clock = FakeClock()

    # Restricted sees only its granted queue/physical partition and the local
    # environment it was granted (never benchmark, h100, or stubs).
    restricted = await env.service.inspect(
        env.snapshot, "restricted", "rosi", "partitions", now=clock.now()
    )
    assert restricted.unavailable is False
    assert set(rows_by_partition(restricted.rows)) == {"gpu-v100-int"}
    row = rows_by_partition(restricted.rows)["gpu-v100-int"]
    assert row["queues"] == ["q-v100"]
    assert set(row["queue_metadata"]) == {"q-v100"}
    meta = row["queue_metadata"]["q-v100"]
    assert meta["runnable"] is True and meta["can_submit"] is True
    assert set(meta["environments"]) == {"development"}
    assert meta["default_environment"] == "development"
    assert restricted.selection["queue"] is None
    assert set(restricted.selection["queues"]) == {"q-v100"}
    restricted_dump = json.dumps(restricted.to_dict(), sort_keys=True)
    for hidden in (
        "benchmark",
        "q-h100",
        "gpu-h100",
        "cpu-new",
        "gpu-next",
        "hidden-part",
    ):
        assert hidden not in restricted_dump
    _assert_no_protected_fields(restricted.to_dict())

    # Second identical call is a cache hit for the same principal.
    calls = len(transport.calls)
    cached = await env.service.inspect(
        env.snapshot, "restricted", "rosi", "partitions", now=clock.now()
    )
    assert len(transport.calls) == calls
    assert cached.rows == restricted.rows

    # Alpaka sees all its granted queues including both stubs; the ungranted
    # physical partition returned by the adapter is filtered before caching.
    alpaka = await env.service.inspect(
        env.snapshot, "alpaka", "rosi", "partitions", now=clock.now()
    )
    assert len(transport.calls) == calls + 1  # no cross-principal cache
    assert set(rows_by_partition(alpaka.rows)) == {
        "gpu-v100-int",
        "gpu-h100",
        "cpu-new",
        "gpu-next",
    }
    assert "hidden-part" not in rows_by_partition(alpaka.rows)
    assert set(alpaka.selection["queues"]) == {
        "q-v100",
        "q-h100",
        "cpu-new",
        "next",
    }
    assert set(
        rows_by_partition(alpaka.rows)["gpu-v100-int"]["queue_metadata"][
            "q-v100"
        ]["environments"]
    ) == {"development", "benchmark"}

    # Environment filter narrows queues and metadata; ungranted/hidden names
    # are indistinguishable from absent names and never reach the transport.
    dev_restricted = await env.service.inspect(
        env.snapshot,
        "restricted",
        "rosi",
        "partitions",
        environment="development",
        now=clock.now(),
    )
    assert set(rows_by_partition(dev_restricted.rows)) == {"gpu-v100-int"}
    dev_meta = dev_restricted.selection["queues"]["q-v100"]
    assert set(dev_meta["environments"]) == {"development"}
    calls = len(transport.calls)
    for bad_env in ("benchmark", "q-v100.development", "no-such-env"):
        with pytest.raises(PolicyError) as exc:
            await env.service.inspect(
                env.snapshot,
                "restricted",
                "rosi",
                "partitions",
                environment=bad_env,
                now=clock.now(),
            )
        assert exc.value.code == "not_found"
        assert exc.value.safe_message == "the requested object is not available"
    assert len(transport.calls) == calls

    bench_alpaka = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "partitions",
        environment="benchmark",
        now=clock.now(),
    )
    assert set(rows_by_partition(bench_alpaka.rows)) == {"gpu-v100-int"}
    assert set(bench_alpaka.selection["queues"]) == {"q-v100"}
    bench_meta = bench_alpaka.selection["queues"]["q-v100"]
    assert set(bench_meta["environments"]) == {"benchmark"}
    assert bench_meta["default_environment"] is None
    assert "development" not in json.dumps(bench_meta, sort_keys=True)

    # Same queue+partition but a different environment selector is a distinct
    # cache entry and cannot reuse another environment's metadata/cursor.
    calls = len(transport.calls)
    q_dev = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "partitions",
        queue="q-v100",
        environment="development",
        now=clock.now(),
    )
    q_bench = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "partitions",
        queue="q-v100",
        environment="benchmark",
        now=clock.now(),
    )
    assert len(transport.calls) == calls + 2
    assert set(q_dev.selection["queues"]["q-v100"]["environments"]) == {
        "development"
    }
    assert set(q_bench.selection["queues"]["q-v100"]["environments"]) == {
        "benchmark"
    }
    calls = len(transport.calls)
    await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "partitions",
        queue="q-v100",
        environment="development",
        now=clock.now(),
    )
    assert len(transport.calls) == calls  # exact cache key hit

    # Dotted selectors and unknown targets are second entry points that fail
    # closed; wildcard selectors are rejected before any RPC.
    calls = len(transport.calls)
    with pytest.raises(PolicyError) as dotted_queue:
        await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "partitions",
            queue="q-v100.development",
            now=clock.now(),
        )
    with pytest.raises(PolicyError) as unknown_queue:
        await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "partitions",
            queue="no-such-queue",
            now=clock.now(),
        )
    assert dotted_queue.value.code == unknown_queue.value.code == "not_found"
    assert dotted_queue.value.safe_message == unknown_queue.value.safe_message
    with pytest.raises(PolicyError) as hidden_target:
        await env.service.inspect(
            env.snapshot, "outsider", "rosi", "partitions", now=clock.now()
        )
    with pytest.raises(PolicyError) as unknown_target:
        await env.service.inspect(
            env.snapshot, "outsider", "no-such-target", "partitions",
            now=clock.now(),
        )
    assert hidden_target.value.code == unknown_target.value.code == "not_found"
    assert hidden_target.value.safe_message == unknown_target.value.safe_message
    for kwargs in (
        {"queue": "*"},
        {"environment": "*"},
    ):
        with pytest.raises(PolicyError) as wildcard:
            await env.service.inspect(
                env.snapshot,
                "alpaka",
                "rosi",
                "partitions",
                now=clock.now(),
                **kwargs,
            )
        assert wildcard.value.code == "invalid_request"
    with pytest.raises(PolicyError) as wildcard_part:
        await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "discover_partitions",
            partition="*",
            now=clock.now(),
        )
    assert wildcard_part.value.code == "invalid_request"
    assert len(transport.calls) == calls

    # Discovery for restricted filters hidden partitions before caching.
    disc = await env.service.inspect(
        env.snapshot,
        "restricted",
        "rosi",
        "discover_partitions",
        now=clock.now(),
    )
    assert set(rows_by_partition(disc.rows)) == {"gpu-v100-int"}
    assert disc.rows[0]["queues"] == ["q-v100"]
    assert "hidden-part" not in rows_by_partition(disc.rows)
    calls = len(transport.calls)
    with pytest.raises(PolicyError) as hidden_part:
        await env.service.inspect(
            env.snapshot,
            "restricted",
            "rosi",
            "discover_partitions",
            partition="gpu-h100",
            now=clock.now(),
        )
    with pytest.raises(PolicyError) as absent_part:
        await env.service.inspect(
            env.snapshot,
            "restricted",
            "rosi",
            "discover_partitions",
            partition="no-such-partition",
            now=clock.now(),
        )
    assert hidden_part.value.code == absent_part.value.code == "not_found"
    assert hidden_part.value.safe_message == absent_part.value.safe_message
    assert len(transport.calls) == calls

    # Pagination/cursor binding across principal, environment selector and
    # policy revision (pagination snapshot with page size 1).
    raw_pag = base_v2_raw()
    raw_pag["pagination"] = {
        "default": 1,
        "max": 2,
        "cursor-ttl-seconds": 600,
        "cursor-max-offset": 100,
    }
    snap_pag = snapshot_for(raw_pag)
    pag_transport = StubTransport(
        lambda target, request: result(partition_rows())
    )
    pag_env = make_service(
        tmp_path / "pag",
        snapshot=snap_pag,
        transport=pag_transport,
    )
    first = await pag_env.service.inspect(
        pag_env.snapshot,
        "alpaka",
        "rosi",
        "partitions",
        environment="development",
        now=clock.now(),
    )
    assert set(rows_by_partition(first.rows)) == {"gpu-h100"}
    assert first.next_cursor is not None
    cursor = first.next_cursor
    with pytest.raises(PolicyError) as env_changed:
        await pag_env.service.inspect(
            pag_env.snapshot,
            "alpaka",
            "rosi",
            "partitions",
            environment="benchmark",
            cursor=cursor,
            now=clock.now(),
        )
    assert env_changed.value.code == "invalid_request"
    with pytest.raises(PolicyError) as foreign_cursor:
        await pag_env.service.inspect(
            pag_env.snapshot,
            "restricted",
            "rosi",
            "partitions",
            environment="development",
            cursor=cursor,
            now=clock.now(),
        )
    assert foreign_cursor.value.code == "invalid_request"
    assert foreign_cursor.value.safe_message == env_changed.value.safe_message
    second = await pag_env.service.inspect(
        pag_env.snapshot,
        "alpaka",
        "rosi",
        "partitions",
        environment="development",
        cursor=cursor,
        now=clock.now(),
    )
    assert set(rows_by_partition(second.rows)) == {"gpu-v100-int"}
    assert len(pag_transport.calls) == 1
    assert all(
        call.request.kind in INSPECT_OPERATIONS
        for call in transport.calls + pag_transport.calls
    )


async def test_duplicate_physical_aliases_reject_ambiguous_selector_never_union(
    tmp_path,
):
    raw = base_v2_raw()
    raw["targets"]["rosi"]["queues"]["q-v100-b"] = copy.deepcopy(
        raw["targets"]["rosi"]["queues"]["q-v100"]
    )
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["q-v100-b"] = {
        "environments": ["development"],
        "max-jobs": 1,
    }
    snap = snapshot_for(raw)
    transport = StubTransport(
        lambda target, request: result(partition_rows())
        if request.kind in ("partitions", "discover_partitions")
        else result(association_rows())
    )
    env = make_service(tmp_path, snapshot=snap, transport=transport)
    clock = FakeClock()

    # Unfiltered aliases are listed separately with per-alias metadata; the
    # broader benchmark grant on q-v100 never appears on q-v100-b.
    page = await env.service.inspect(
        env.snapshot, "alpaka", "rosi", "partitions", now=clock.now()
    )
    row = rows_by_partition(page.rows)["gpu-v100-int"]
    assert row["queues"] == ["q-v100", "q-v100-b"]
    assert set(row["queue_metadata"]) == {"q-v100", "q-v100-b"}
    assert set(row["queue_metadata"]["q-v100"]["environments"]) == {
        "development",
        "benchmark",
    }
    assert set(row["queue_metadata"]["q-v100-b"]["environments"]) == {
        "development"
    }

    calls = len(transport.calls)
    # Alpaka sees both aliases of the physical partition, so the physical
    # selector stays ambiguous for it.
    with pytest.raises(PlanInvalid) as ambiguous:
        await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "discover_partitions",
            partition="gpu-v100-int",
            now=clock.now(),
        )
    assert ambiguous.value.code == "plan_invalid"
    assert len(transport.calls) == calls
    # Restricted sees only q-v100, so its visible alias set resolves uniquely.
    restricted_physical = await env.service.inspect(
        env.snapshot,
        "restricted",
        "rosi",
        "discover_partitions",
        partition="gpu-v100-int",
        now=clock.now(),
    )
    restricted_single = rows_by_partition(restricted_physical.rows)["gpu-v100-int"]
    assert restricted_single["queues"] == ["q-v100"]
    assert set(restricted_physical.selection["queues"]) == {"q-v100"}
    assert "q-v100-b" not in json.dumps(
        restricted_physical.to_dict(), sort_keys=True
    )
    assert len(transport.calls) == calls + 1
    # Association discovery is scoped to aliases granting associations (only
    # "next"); the unpermitted partition is simply absent, not ambiguous.
    with pytest.raises(PolicyError) as no_assoc_phys:
        await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "own_associations",
            partition="gpu-v100-int",
            now=clock.now(),
        )
    assert no_assoc_phys.value.code == "not_found"
    with pytest.raises(PolicyError) as no_assoc:
        await env.service.inspect(
            env.snapshot,
            "restricted",
            "rosi",
            "own_associations",
            partition="gpu-v100-int",
            now=clock.now(),
        )
    assert no_assoc.value.code == "operation_denied"
    assert len(transport.calls) == calls + 1

    # A logical alias resolves without unioning the other alias's metadata.
    for alias, expected_envs in (
        ("q-v100", {"development", "benchmark"}),
        ("q-v100-b", {"development"}),
    ):
        resolved = await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "discover_partitions",
            partition=alias,
            now=clock.now(),
        )
        assert set(rows_by_partition(resolved.rows)) == {"gpu-v100-int"}
        single = rows_by_partition(resolved.rows)["gpu-v100-int"]
        assert single["queues"] == [alias]
        assert set(single["queue_metadata"]) == {alias}
        assert set(single["queue_metadata"][alias]["environments"]) == (
            expected_envs
        )
        assert set(resolved.selection["queues"]) == {alias}
        other = "q-v100-b" if alias == "q-v100" else "q-v100"
        assert other not in single["queue_metadata"]
        assert other not in resolved.selection["queues"]
        dumped = json.dumps(resolved.to_dict(), sort_keys=True)
        assert f'"{other}"' not in dumped

    # Physical partition input is never accepted as a queue alias.
    with pytest.raises(PolicyError) as physical_as_queue:
        await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "partitions",
            queue="gpu-v100-int",
            now=clock.now(),
        )
    assert physical_as_queue.value.code == "not_found"
    # An ungranted duplicate alias remains hidden from restricted.
    with pytest.raises(PolicyError) as hidden_alias:
        await env.service.inspect(
            env.snapshot,
            "restricted",
            "rosi",
            "partitions",
            queue="q-v100-b",
            now=clock.now(),
        )
    assert hidden_alias.value.code == "not_found"
    assert all(
        call.request.kind in INSPECT_OPERATIONS for call in transport.calls
    )


async def test_jobs_accounting_diagnose_environment_scope_and_hidden_no_disclosure(
    tmp_path,
):
    snap = snapshot_for()
    rec_dev = make_job_record(
        "alpaka",
        request_id="dev",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="500",
    )
    rec_bench = make_job_record(
        "alpaka",
        request_id="bench",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="benchmark",
        sid="501",
    )
    # Owned by restricted, but benchmark is not granted on q-v100: current
    # queue+environment authorization hides it identically to an absent job.
    rec_forbidden = make_job_record(
        "restricted",
        request_id="forbidden",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="benchmark",
        sid="502",
    )
    store = MemoryStore([rec_dev, rec_bench, rec_forbidden])
    rows = [
        managed_job(rec_dev, scheduler_id="500"),
        managed_job(rec_bench, scheduler_id="501"),
        managed_job(rec_forbidden, scheduler_id="502"),
    ]
    by_sid = {
        "500": rec_dev,
        "501": rec_bench,
        "502": rec_forbidden,
    }

    def handler(target, request):
        if request.kind == "jobs":
            return result(rows)
        if request.kind == "accounting":
            sid = request.filters.scheduler_id
            return result(
                [managed_accounting(by_sid[sid], scheduler_id=sid)],
                sacct_field_variant="timed_out",
            )
        sid = request.filters.scheduler_id or "500"
        return result([managed_job(by_sid.get(sid, rec_dev), scheduler_id=sid)])

    transport = StubTransport(handler)
    env = make_service(
        tmp_path, snapshot=snap, transport=transport, store=store
    )
    clock = FakeClock()

    jobs_alpaka = await env.service.inspect(
        env.snapshot, "alpaka", "rosi", "jobs", now=clock.now()
    )
    assert [row["managed_job_id"] for row in jobs_alpaka.rows] == [
        rec_dev.job_id,
        rec_bench.job_id,
    ]
    assert [row["environment"] for row in jobs_alpaka.rows] == [
        "development",
        "benchmark",
    ]
    jobs_dev = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "jobs",
        environment="development",
        now=clock.now(),
    )
    assert [row["managed_job_id"] for row in jobs_dev.rows] == [
        rec_dev.job_id
    ]
    jobs_bench = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "jobs",
        environment="benchmark",
        now=clock.now(),
    )
    assert [row["managed_job_id"] for row in jobs_bench.rows] == [
        rec_bench.job_id
    ]

    jobs_restricted = await env.service.inspect(
        env.snapshot, "restricted", "rosi", "jobs", now=clock.now()
    )
    assert jobs_restricted.rows == ()
    jobs_restricted_dev = await env.service.inspect(
        env.snapshot,
        "restricted",
        "rosi",
        "jobs",
        environment="development",
        now=clock.now(),
    )
    assert jobs_restricted_dev.rows == ()

    # Accounting/diagnose for a hidden environment record are identical to an
    # absent job id and never reach the transport.
    calls = len(transport.calls)
    with pytest.raises(PolicyError) as hidden_job:
        await env.service.inspect(
            env.snapshot,
            "restricted",
            "rosi",
            "accounting",
            job_id=rec_forbidden.job_id,
            now=clock.now(),
        )
    with pytest.raises(PolicyError) as absent_job:
        await env.service.inspect(
            env.snapshot,
            "restricted",
            "rosi",
            "accounting",
            job_id="job-" + "0" * 32,
            now=clock.now(),
        )
    assert hidden_job.value.code == absent_job.value.code == "not_found"
    assert hidden_job.value.safe_message == absent_job.value.safe_message
    with pytest.raises(PolicyError) as hidden_diag:
        await env.service.inspect(
            env.snapshot,
            "restricted",
            "rosi",
            "diagnose",
            job_id=rec_forbidden.job_id,
            now=clock.now(),
        )
    assert hidden_diag.value.code == "not_found"
    assert len(transport.calls) == calls
    with pytest.raises(PolicyError) as public_hidden:
        await env.service.diagnose(env.snapshot, rec_forbidden, now=clock.now())
    assert public_hidden.value.code == "not_found"

    # Explicit environment filter must match the record environment.
    with pytest.raises(PolicyError) as env_mismatch:
        await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "accounting",
            job_id=rec_bench.job_id,
            environment="development",
            now=clock.now(),
        )
    with pytest.raises(PolicyError) as missing_job:
        await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "accounting",
            job_id="job-" + "1" * 32,
            environment="development",
            now=clock.now(),
        )
    assert env_mismatch.value.code == missing_job.value.code == "not_found"
    acct = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "accounting",
        job_id=rec_bench.job_id,
        environment="benchmark",
        now=clock.now(),
    )
    assert acct.unavailable is False
    assert acct.rows[0]["environment"] == "benchmark"
    assert acct.rows[0]["queue"] == "q-v100"
    assert acct.selection["environment"] == "benchmark"
    assert set(acct.selection["queues"]["q-v100"]["environments"]) == {
        "benchmark"
    }
    diag = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "diagnose",
        job_id=rec_bench.job_id,
        environment="benchmark",
        now=clock.now(),
    )
    assert diag.unavailable is False
    assert diag.rows[0]["environment"] == "benchmark"
    assert diag.rows[0]["queue"] == "q-v100"
    assert diag.rows[0]["stale"] is False
    public_diag = await env.service.diagnose(
        env.snapshot, rec_bench, now=clock.now()
    )
    assert public_diag["environment"] == "benchmark"
    assert public_diag["queue"] == "q-v100"
    assert public_diag["stale"] is False
    assert all(
        call.request.kind in INSPECT_OPERATIONS for call in transport.calls
    )


async def test_missing_environment_record_rejected_by_explicit_job_scoped_filter(
    tmp_path,
):
    raw = base_v2_raw()
    raw["clients"]["operator"] = {
        "token": "tok-operator",
        "admin": True,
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
    }
    snap = snapshot_for(raw)
    rec_missing = make_job_record(
        "alpaka",
        request_id="missing-env",
        queue="q-v100",
        partition="gpu-v100-int",
        environment=None,
        sid="510",
    )
    store = MemoryStore([rec_missing])

    def handler(target, request):
        if request.kind == "jobs" and request.filters.scheduler_id is None:
            return result([managed_job(rec_missing, scheduler_id="510")])
        if request.kind == "accounting":
            return result(
                [managed_accounting(rec_missing, scheduler_id="510")],
                sacct_field_variant="timed_out",
            )
        return result([managed_job(rec_missing, scheduler_id="510")])

    transport = StubTransport(handler)
    env = make_service(
        tmp_path, snapshot=snap, transport=transport, store=store
    )
    clock = FakeClock()

    for principal in ("alpaka", "operator"):
        jobs_filtered = await env.service.inspect(
            env.snapshot,
            principal,
            "rosi",
            "jobs",
            environment="development",
            now=clock.now(),
        )
        assert jobs_filtered.rows == ()
        for operation in ("accounting", "diagnose"):
            calls = len(transport.calls)
            with pytest.raises(PolicyError) as exc:
                await env.service.inspect(
                    env.snapshot,
                    principal,
                    "rosi",
                    operation,
                    job_id=rec_missing.job_id,
                    environment="development",
                    now=clock.now(),
                )
            assert exc.value.code == "not_found"
            assert len(transport.calls) == calls

    # An unfiltered job-scoped lookup still authorizes the legacy record.
    acct = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "accounting",
        job_id=rec_missing.job_id,
        now=clock.now(),
    )
    assert acct.unavailable is False
    assert acct.rows[0]["managed_job_id"] == rec_missing.job_id


async def test_public_diagnose_requires_private_owner_keeps_shared_and_admin(
    tmp_path,
):
    snap = snapshot_for()
    rec_dev = make_job_record(
        "alpaka",
        request_id="f85-private",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="750",
    )
    rec_shared = dataclasses.replace(
        make_job_record(
            "alpaka",
            request_id="f85-shared",
            queue="q-v100",
            partition="gpu-v100-int",
            environment="development",
            sid="751",
        ),
        kind="shared",
    )
    assert rec_shared.kind == "shared" and rec_shared.shared is True
    store = MemoryStore([rec_dev, rec_shared])
    by_sid = {"750": rec_dev, "751": rec_shared}

    def handler(target, request):
        sid = request.filters.scheduler_id
        return result(
            [managed_job(by_sid[sid], scheduler_id=sid, state="RUNNING")]
        )

    transport = StubTransport(handler)
    env = make_service(
        tmp_path, snapshot=snap, transport=transport, store=store
    )
    clock = FakeClock()

    owner_diag = await env.service.diagnose(
        env.snapshot, rec_dev, principal="alpaka", now=clock.now()
    )
    assert owner_diag["state"] == "RUNNING"
    assert owner_diag["stale"] is False

    calls = len(transport.calls)
    with pytest.raises(PolicyError) as foreign:
        await env.service.diagnose(
            env.snapshot,
            rec_dev,
            principal="restricted",
            now=clock.now(),
        )
    assert foreign.value.code == "not_found"
    assert len(transport.calls) == calls

    shared_diag = await env.service.diagnose(
        env.snapshot, rec_shared, principal="restricted", now=clock.now()
    )
    assert shared_diag["state"] == "RUNNING"
    assert shared_diag["stale"] is False

    admin_diag = await env.service.diagnose(
        env.snapshot,
        rec_dev,
        principal="restricted",
        admin=True,
        now=clock.now(),
    )
    assert admin_diag["state"] == "RUNNING"
    assert admin_diag["stale"] is False


async def test_public_diagnose_job_wrapper_authorizes_shared_visibility(
    tmp_path,
):
    snap = snapshot_for()
    rec_shared = dataclasses.replace(
        make_job_record(
            "alpaka",
            request_id="419-shared-visible",
            queue="q-v100",
            partition="gpu-v100-int",
            environment="development",
            sid="755",
        ),
        kind="shared",
    )
    rec_shared_hidden = dataclasses.replace(
        make_job_record(
            "alpaka",
            request_id="419-shared-hidden",
            queue="q-v100",
            partition="gpu-v100-int",
            environment="benchmark",
            sid="756",
        ),
        kind="shared",
    )
    rec_private = make_job_record(
        "alpaka",
        request_id="419-private",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="757",
    )
    store = MemoryStore([rec_shared, rec_shared_hidden, rec_private])
    by_sid = {"755": rec_shared, "756": rec_shared_hidden, "757": rec_private}

    def handler(target, request):
        sid = request.filters.scheduler_id
        return result(
            [managed_job(by_sid[sid], scheduler_id=sid, state="RUNNING")]
        )

    transport = StubTransport(handler)
    env = make_service(
        tmp_path, snapshot=snap, transport=transport, store=store
    )
    clock = FakeClock()

    shared_diag = await diagnose_job(
        env.snapshot,
        rec_shared,
        principal="restricted",
        now=clock.now(),
        service=env.service,
    )
    assert shared_diag["state"] == "RUNNING"
    assert shared_diag["stale"] is False

    calls = len(transport.calls)
    for record in (rec_shared_hidden, rec_private):
        with pytest.raises(PolicyError) as denied:
            await diagnose_job(
                env.snapshot,
                record,
                principal="restricted",
                now=clock.now(),
                service=env.service,
            )
        assert denied.value.code == "not_found"
    assert len(transport.calls) == calls


async def test_job_scoped_accounting_diagnose_allow_shared_visibility(
    tmp_path,
):
    snap = snapshot_for()
    rec_shared = dataclasses.replace(
        make_job_record(
            "alpaka",
            request_id="261-shared-visible",
            queue="q-v100",
            partition="gpu-v100-int",
            environment="development",
            sid="752",
        ),
        kind="shared",
    )
    rec_shared_hidden = dataclasses.replace(
        make_job_record(
            "alpaka",
            request_id="261-shared-hidden",
            queue="q-v100",
            partition="gpu-v100-int",
            environment="benchmark",
            sid="753",
        ),
        kind="shared",
    )
    rec_private = make_job_record(
        "alpaka",
        request_id="261-private",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="754",
    )
    store = MemoryStore([rec_shared, rec_shared_hidden, rec_private])
    by_sid = {
        "752": rec_shared,
        "753": rec_shared_hidden,
        "754": rec_private,
    }

    def handler(target, request):
        sid = request.filters.scheduler_id
        if request.kind == "accounting":
            return result(
                [
                    managed_accounting(
                        by_sid[sid],
                        scheduler_id=sid,
                        state="RUNNING",
                        end="Unknown",
                    )
                ],
                sacct_field_variant="timed_out",
            )
        return result(
            [managed_job(by_sid[sid], scheduler_id=sid, state="RUNNING")]
        )

    transport = StubTransport(handler)
    env = make_service(
        tmp_path, snapshot=snap, transport=transport, store=store
    )
    clock = FakeClock()

    # A non-owner principal with matching queue/environment scope may inspect
    # an existing shared job through both job-scoped operations.
    for operation, id_key in (
        ("accounting", "managed_job_id"),
        ("diagnose", "job_id"),
    ):
        page = await env.service.inspect(
            env.snapshot,
            "restricted",
            "rosi",
            operation,
            job_id=rec_shared.job_id,
            now=clock.now(),
        )
        assert page.unavailable is False
        assert len(page.rows) == 1
        assert page.rows[0][id_key] == rec_shared.job_id
        assert page.rows[0]["state"] == "RUNNING"

    # Shared access never widens beyond current queue/environment visibility,
    # and private records still require ownership or operator access.
    calls = len(transport.calls)
    for operation in ("accounting", "diagnose"):
        for job_id in (rec_shared_hidden.job_id, rec_private.job_id):
            with pytest.raises(PolicyError) as denied:
                await env.service.inspect(
                    env.snapshot,
                    "restricted",
                    "rosi",
                    operation,
                    job_id=job_id,
                    now=clock.now(),
                )
            assert denied.value.code == "not_found"
    assert len(transport.calls) == calls


async def test_jobs_inventory_allow_shared_visibility_for_non_creator(
    tmp_path,
):
    raw = base_v2_raw()
    raw["targets"]["rosi"]["slurm"]["shared-queue"] = "q-v100"
    raw["clients"]["shareduser"] = {
        "token": "tok-shareduser",
        "access": {
            "rosi": {
                "max-jobs": 2,
                "queues": {
                    "q-v100": {
                        "environments": ["development"],
                        "max-jobs": 1,
                        "shared-use": True,
                    },
                    "q-h100": {
                        "environments": ["development"],
                        "max-jobs": 1,
                        "shared-use": True,
                    },
                },
            }
        },
    }
    raw["clients"]["noshared"] = {
        "token": "tok-noshared",
        "access": {
            "rosi": {
                "max-jobs": 1,
                "queues": {
                    "q-v100": {
                        "environments": ["development"],
                        "max-jobs": 1,
                        "shared-use": False,
                    }
                },
            }
        },
    }
    snap = snapshot_for(raw)
    rec_shared = dataclasses.replace(
        make_job_record(
            "alpaka",
            request_id="394-shared-visible",
            queue="q-v100",
            partition="gpu-v100-int",
            environment="development",
            sid="760",
        ),
        kind="shared",
    )
    rec_shared_hidden = dataclasses.replace(
        make_job_record(
            "alpaka",
            request_id="394-shared-hidden",
            queue="q-v100",
            partition="gpu-v100-int",
            environment="benchmark",
            sid="761",
        ),
        kind="shared",
    )
    rec_private = make_job_record(
        "alpaka",
        request_id="394-private",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="762",
    )
    rec_shared_offqueue = dataclasses.replace(
        make_job_record(
            "alpaka",
            request_id="394-shared-offqueue",
            queue="q-h100",
            partition="gpu-h100",
            environment="development",
            sid="763",
        ),
        kind="shared",
    )
    rec_shared_preset = make_preset_job_record(
        "alpaka",
        request_id="394-shared-preset",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="764",
    )
    # Craft an invalid hybrid record to verify shared preset provenance is
    # rejected fail-closed even if it bypasses schema validation.
    rec_shared_preset.kind = "shared"
    store = MemoryStore(
        [
            rec_shared,
            rec_shared_hidden,
            rec_private,
            rec_shared_offqueue,
            rec_shared_preset,
        ]
    )
    by_sid = {
        "760": rec_shared,
        "761": rec_shared_hidden,
        "762": rec_private,
        "763": rec_shared_offqueue,
        "764": rec_shared_preset,
    }

    def handler(target, request):
        if request.kind == "jobs":
            return result(
                [managed_job(by_sid[sid], scheduler_id=sid) for sid in by_sid]
            )
        sid = request.filters.scheduler_id
        return result(
            [managed_job(by_sid[sid], scheduler_id=sid, state="RUNNING")]
        )

    transport = StubTransport(handler)
    env = make_service(
        tmp_path, snapshot=snap, transport=transport, store=store
    )
    clock = FakeClock()

    # A non-creator with shared-use plus queue/environment visibility on the
    # pinned shared queue sees the shared job in the jobs inventory.
    jobs = await env.service.inspect(
        env.snapshot, "shareduser", "rosi", "jobs", now=clock.now()
    )
    assert jobs.unavailable is False
    assert [row["managed_job_id"] for row in jobs.rows] == [rec_shared.job_id]
    assert jobs.rows[0]["queue"] == "q-v100"
    assert jobs.rows[0]["environment"] == "development"

    jobs_dev = await env.service.inspect(
        env.snapshot,
        "shareduser",
        "rosi",
        "jobs",
        environment="development",
        now=clock.now(),
    )
    assert [row["managed_job_id"] for row in jobs_dev.rows] == [
        rec_shared.job_id
    ]

    # Hidden environments, off-queue shared records, preset-identity shared
    # records and foreign private records stay omitted.
    dumped = json.dumps(jobs.to_dict(), sort_keys=True)
    for excluded in (
        rec_shared_hidden,
        rec_private,
        rec_shared_offqueue,
        rec_shared_preset,
    ):
        assert excluded.job_id not in dumped

    # A client with only queue/environment visibility but no shared-use grant
    # does not see the shared job.
    jobs_noshared = await env.service.inspect(
        env.snapshot, "noshared", "rosi", "jobs", now=clock.now()
    )
    assert jobs_noshared.rows == ()


async def test_job_scoped_env_allows_preset_owner_and_admin_filters(
    tmp_path,
):
    from compute_mcp import presets

    raw = base_v2_raw()
    raw["clients"]["presetowner"] = {
        "token": "tok-presetowner",
        "access": {"rosi": {"max-jobs": 1}},
    }
    raw["clients"]["operator"] = {
        "token": "tok-operator",
        "admin": True,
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
    }
    snap = snapshot_for(raw)
    definitions = presets.parse_preset_definitions_v2(
        {
            "rosi-dev": {
                "target": "rosi",
                "queue": "q-v100",
                "environment": "development",
                "slurm": {"sbatch": {"time": "00:30:00"}},
                "allocation": {"nodes": 1, "gpus-per-node": 1},
            }
        },
        real_target_names=frozenset(snap.config.targets),
    )
    grant = presets.PresetGrant(
        "presetowner",
        "rosi-dev",
        1,
        "clients.presetowner.presets.rosi-dev",
    )
    preset_policy = presets.resolve_preset_policy(
        snap, definitions, {("presetowner", "rosi-dev"): grant}
    )
    object.__setattr__(snap, "presets", preset_policy)

    owner_rec = make_job_record(
        "presetowner",
        request_id="preset-dev",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="700",
    )
    owner_rec.schema_version = 4
    owner_rec.selector = "rosi-dev"
    owner_rec.preset_alias = "rosi-dev"
    owner_rec.preset_binding_digest = "sha256:" + "1" * 64
    owner_rec.preset_lock_digest = "sha256:" + "2" * 64
    owner_rec.preset_parent_chain = ("rosi-dev",)
    owner_rec.deployment_id = (
        "rosi/queues/q-v100/environments/development"
    )
    owner_rec.deployment_identity = {
        "target": "rosi",
        "queue": "q-v100",
        "environment": "development",
        "partition": "gpu-v100-int",
        "deployment_id": owner_rec.deployment_id,
    }
    owner_rec.recipe_build_revision = "sha256:" + "3" * 64
    owner_rec.requested_selectors = {
        "queue": {"named": "q-v100"},
        "environment": {"named": "development"},
        "target": {"named": "rosi-dev"},
    }
    admin_rec = make_job_record(
        "alpaka",
        request_id="admin-bench",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="benchmark",
        sid="701",
    )
    store = MemoryStore([owner_rec, admin_rec])

    def handler(target, request):
        sid = request.filters.scheduler_id
        record = owner_rec if sid == "700" else admin_rec
        if request.kind == "accounting":
            return result(
                [
                    managed_accounting(
                        record,
                        scheduler_id=sid,
                        state="RUNNING",
                        start=OBSERVED,
                        end="Unknown",
                        submit="2023-11-14T22:13:18Z",
                    )
                ],
                sacct_field_variant="timed_out",
            )
        return result([managed_job(record, scheduler_id=sid, state="RUNNING")])

    transport = StubTransport(handler)
    env = make_service(
        tmp_path, snapshot=snap, transport=transport, store=store
    )
    clock = FakeClock()

    owner_page = await env.service.inspect(
        env.snapshot,
        "presetowner",
        "rosi",
        "accounting",
        job_id=owner_rec.job_id,
        environment="development",
        now=clock.now(),
    )
    assert owner_page.unavailable is False
    assert owner_page.stale is False
    assert owner_page.rows[0]["managed_job_id"] == owner_rec.job_id
    assert owner_page.rows[0]["environment"] == "development"
    assert owner_page.rows[0]["state"] == "RUNNING"

    owner_diag = await env.service.inspect(
        env.snapshot,
        "presetowner",
        "rosi",
        "diagnose",
        job_id=owner_rec.job_id,
        environment="development",
        now=clock.now(),
    )
    assert owner_diag.unavailable is False
    assert owner_diag.rows[0]["state"] == "RUNNING"
    assert owner_diag.rows[0]["environment"] == "development"
    assert owner_diag.rows[0]["stale"] is False

    admin_page = await env.service.inspect(
        env.snapshot,
        "operator",
        "rosi",
        "accounting",
        job_id=admin_rec.job_id,
        environment="benchmark",
        now=clock.now(),
    )
    assert admin_page.unavailable is False
    assert admin_page.rows[0]["managed_job_id"] == admin_rec.job_id
    assert admin_page.rows[0]["environment"] == "benchmark"
    assert admin_page.rows[0]["state"] == "RUNNING"

    calls = len(transport.calls)
    with pytest.raises(PolicyError) as owner_denied:
        await env.service.inspect(
            env.snapshot,
            "presetowner",
            "rosi",
            "accounting",
            job_id=owner_rec.job_id,
            environment="benchmark",
            now=clock.now(),
        )
    with pytest.raises(PolicyError) as admin_denied:
        await env.service.inspect(
            env.snapshot,
            "operator",
            "rosi",
            "accounting",
            job_id=admin_rec.job_id,
            environment="development",
            now=clock.now(),
        )
    with pytest.raises(PolicyError) as admin_preset_denied:
        await env.service.inspect(
            env.snapshot,
            "operator",
            "rosi",
            "accounting",
            job_id=owner_rec.job_id,
            environment="benchmark",
            now=clock.now(),
        )
    with pytest.raises(PolicyError) as admin_preset_diag_denied:
        await env.service.inspect(
            env.snapshot,
            "operator",
            "rosi",
            "diagnose",
            job_id=owner_rec.job_id,
            environment="benchmark",
            now=clock.now(),
        )
    assert owner_denied.value.code == "not_found"
    assert admin_denied.value.code == "not_found"
    assert admin_preset_denied.value.code == "not_found"
    assert admin_preset_diag_denied.value.code == "not_found"
    assert len(transport.calls) == calls


async def test_diagnose_accepts_helper_known_other_and_unknown_states(tmp_path):
    snap = snapshot_for()
    cases = (
        ("REQUEUE_FED", "REQUEUE_FED", "other"),
        ("STAGE_OUT", "STAGE_OUT", "other"),
        ("FUTURE_STATE", "FUTURE_STATE", "unknown"),
    )
    for raw_state, normalized, state_class in cases:
        rec = make_job_record(
            "alpaka",
            request_id=f"future-{raw_state}",
            queue="q-v100",
            partition="gpu-v100-int",
            environment="development",
            sid="503",
        )
        row = managed_job(
            rec,
            scheduler_id="503",
            state=raw_state,
            normalized_state=normalized,
            state_class=state_class,
            reason=None,
            estimated_start=None,
        )
        transport = StubTransport(
            lambda target, request, row=row: result(
                [row], sacct_field_variant="timed_out"
            )
        )
        env = make_service(
            tmp_path / f"state-{raw_state}",
            snapshot=snap,
            store=MemoryStore([rec]),
            transport=transport,
        )
        page = await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "diagnose",
            job_id=rec.job_id,
            now=1_700_000_000.0,
        )
        assert page.unavailable is False
        assert len(page.rows) == 1
        assert page.rows[0]["state"] == normalized
        assert page.rows[0]["stale"] is False
        assert "do not resubmit automatically" in page.rows[0]["suggestion"].lower()
        assert "terminal state" not in page.rows[0]["suggestion"].lower()
        diag = await env.service.diagnose(
            env.snapshot, rec, now=1_700_000_000.0
        )
        assert diag["unavailable"] is False
        assert diag["state"] == normalized
        assert diag["stale"] is False


# ---------------------------------------------------------------------------
# discoverable non-submittable partition (inventory side)
# ---------------------------------------------------------------------------


async def test_discoverable_non_submittable_inventory_no_default_env_or_grants(
    tmp_path,
):
    snap = snapshot_for()
    transport = StubTransport(
        lambda target, request: result(partition_rows())
    )
    env = make_service(tmp_path, snapshot=snap, transport=transport)
    clock = FakeClock()

    inventory = await env.service.inventory(
        env.snapshot, "alpaka", "rosi", now=clock.now()
    )
    assert isinstance(inventory, InventorySnapshot)
    assert set(rows_by_partition(inventory.partitions)) == {
        "gpu-v100-int",
        "gpu-h100",
        "cpu-new",
        "gpu-next",
    }
    cpu_new = rows_by_partition(inventory.partitions)["cpu-new"]
    assert cpu_new["queues"] == ["cpu-new"]
    meta = cpu_new["queue_metadata"]["cpu-new"]
    assert meta["stub"] is True
    assert meta["discovery_only"] is True
    assert meta["runnable"] is False
    assert meta["can_submit"] is False
    assert meta["can_test"] is False
    assert meta["can_associate"] is False
    assert meta["shared_use"] is False
    assert meta["default_environment"] is None
    assert meta["environments"] == {}
    assert "stub_not_runnable" in meta["reasons"]
    assert inventory.selection["queues"]["cpu-new"] == meta

    # A filtered inventory for the alias resolves to the same stub partition.
    page = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "discover_partitions",
        partition="cpu-new",
        now=clock.now(),
    )
    assert set(rows_by_partition(page.rows)) == {"cpu-new"}
    assert page.rows[0]["queue_metadata"]["cpu-new"] == meta
    assert page.selection["queues"]["cpu-new"] == meta

    # No default environment, allocation, test or shared reservation is
    # reachable through the stub (policy probe fails closed).
    for kwargs in (
        {"queue": "cpu-new", "mode": "preview"},
        {"queue": "cpu-new", "mode": "submit"},
        {"queue": "cpu-new", "environment": "development"},
        {"queue": "cpu-new", "mode": "test"},
        {"queue": "cpu-new", "mode": "shared_create", "kind": "shared"},
    ):
        with pytest.raises(PolicyError):
            _plan(snap, "alpaka", **kwargs)

    # The stub is never the configured default queue.
    default_plan = _plan(snap, "alpaka")
    assert default_plan.queue == "q-v100"
    assert default_plan.partition == "gpu-v100-int"
    assert default_plan.environment == "development"

    # Inspection never executes test/submit operations and unknown operations
    # fail closed before any remote call.
    calls = len(transport.calls)
    for bad_operation in ("test", "submit", "shared_create", "allocate"):
        with pytest.raises(PolicyError) as exc:
            await env.service.inspect(
                env.snapshot,
                "alpaka",
                "rosi",
                bad_operation,
                now=clock.now(),
            )
        assert exc.value.code == "invalid_request"
    assert len(transport.calls) == calls
    assert all(
        call.request.kind in INSPECT_OPERATIONS for call in transport.calls
    )
    _assert_no_protected_fields(inventory.to_dict())
    _assert_no_protected_fields(page.to_dict())


# ---------------------------------------------------------------------------
# filtered inventory parity
# ---------------------------------------------------------------------------


async def test_inventory_parity_equal_filtered_inventory_across_entry_shapes(
    tmp_path,
):
    snap = snapshot_for()
    transport_a = StubTransport(
        lambda target, request: result(partition_rows())
    )
    transport_b = StubTransport(
        lambda target, request: result(partition_rows())
    )
    env_a = make_service(
        tmp_path / "a", snapshot=snap, transport=transport_a
    )
    env_b = make_service(
        tmp_path / "b", snapshot=snap, transport=transport_b
    )
    clock = FakeClock()

    page = await env_a.service.inspect(
        env_a.snapshot,
        "alpaka",
        "rosi",
        "discover_partitions",
        environment="development",
        now=clock.now(),
    )
    inventory = await env_b.service.inventory(
        env_b.snapshot,
        "alpaka",
        "rosi",
        environment="development",
        now=clock.now(),
    )
    module_page = await inspect_slurm(
        env_a.snapshot,
        "alpaka",
        "rosi",
        "discover_partitions",
        environment="development",
        now=clock.now(),
        service=env_a.service,
    )
    # Same service result through the module helper (CLI/MCP/HTTP all read this
    # payload) and the same filtered rows/selection from inventory.
    assert module_page.to_dict() == page.to_dict()
    assert list(inventory.partitions) == list(page.rows)
    assert inventory.selection == page.selection
    assert inventory.observed_at == page.observed_at
    assert inventory.stale == page.stale
    assert json.dumps(
        [dict(row) for row in inventory.partitions], sort_keys=True
    ) == json.dumps([dict(row) for row in page.rows], sort_keys=True)

    # Filtering by logical alias or unique physical selector yields the same
    # normalized single-queue inventory.
    alias_page = await env_a.service.inspect(
        env_a.snapshot,
        "alpaka",
        "rosi",
        "discover_partitions",
        partition="q-v100",
        environment="development",
        now=clock.now(),
    )
    physical_page = await env_a.service.inspect(
        env_a.snapshot,
        "alpaka",
        "rosi",
        "discover_partitions",
        partition="gpu-v100-int",
        environment="development",
        now=clock.now(),
    )
    alias_inv = await env_b.service.inventory(
        env_b.snapshot,
        "alpaka",
        "rosi",
        partition="q-v100",
        environment="development",
        now=clock.now(),
    )
    assert alias_page.to_dict() == physical_page.to_dict()
    assert list(alias_inv.partitions) == list(alias_page.rows)
    assert alias_inv.selection == alias_page.selection
    single = rows_by_partition(alias_page.rows)["gpu-v100-int"]
    assert single["queues"] == ["q-v100"]
    assert set(single["queue_metadata"]) == {"q-v100"}
    assert set(single["queue_metadata"]["q-v100"]["environments"]) == {
        "development"
    }

    # Inventory metadata mirrors v2 capability defaults/flags for the same
    # normalized fixture (no divergent per-entry calculations).
    caps = snap.capabilities("alpaka", "rosi")
    for alias, queue_meta in single["queue_metadata"].items():
        cap_queue = caps.queue_profiles[alias]
        for key in (
            "partition",
            "stub",
            "runnable",
            "discovery_only",
            "can_submit",
            "can_test",
            "can_associate",
            "default_environment",
        ):
            assert queue_meta[key] == cap_queue[key]
        assert queue_meta["reasons"] == list(cap_queue["reasons"])
        assert set(queue_meta["environments"]) == {"development"}
        for env_name, actual in queue_meta["environments"].items():
            expected = cap_queue["environments"][env_name]
            for key, value in expected.items():
                assert actual[key] == value
            assert actual["deployment_id"] == (
                f"rosi/queues/{alias}/environments/{env_name}"
            )

    # Unfiltered metadata carries every permitted environment for the queue.
    unfiltered = await env_b.service.inventory(
        env_b.snapshot, "alpaka", "rosi", now=clock.now()
    )
    unfiltered_caps = snap.capabilities("alpaka", "rosi").queue_profiles
    for row in unfiltered.partitions:
        for alias, queue_meta in row["queue_metadata"].items():
            assert set(queue_meta["environments"]) == set(
                unfiltered_caps[alias]["environments"]
            )
            for env_name, actual in queue_meta["environments"].items():
                expected = unfiltered_caps[alias]["environments"][env_name]
                for key, value in expected.items():
                    assert actual[key] == value
    assert "hidden-part" not in json.dumps(
        unfiltered.to_dict(), sort_keys=True
    )

    # Deterministic JSON payloads and no protected paths/pins/credentials.
    first_dump = json.dumps(page.to_dict(), sort_keys=True)
    second_dump = json.dumps(module_page.to_dict(), sort_keys=True)
    assert first_dump == second_dump
    _assert_no_protected_fields(page.to_dict())
    _assert_no_protected_fields(inventory.to_dict())


# ---------------------------------------------------------------------------
# empty stubs with and without matching client entries
# ---------------------------------------------------------------------------


async def test_empty_stub_with_without_client_entry_no_allocation_test_implicit_env(
    tmp_path,
):
    snap = snapshot_for()
    transport = StubTransport(
        lambda target, request: result(partition_rows())
    )
    env = make_service(tmp_path, snapshot=snap, transport=transport)
    clock = FakeClock()

    # cpuonly has an empty client entry for the empty target stub cpu-new.
    inventory = await env.service.inventory(
        env.snapshot, "cpuonly", "rosi", now=clock.now()
    )
    assert set(rows_by_partition(inventory.partitions)) == {"cpu-new"}
    assert inventory.partitions[0]["queues"] == ["cpu-new"]
    meta = inventory.selection["queues"]["cpu-new"]
    assert meta["stub"] is True
    assert meta["discovery_only"] is True
    assert meta["runnable"] is False
    assert meta["can_submit"] is False
    assert meta["can_test"] is False
    assert meta["can_associate"] is False
    assert meta["shared_use"] is False
    assert meta["default_environment"] is None
    assert meta["environments"] == {}
    assert meta["reasons"] == ["stub_not_runnable"]
    dump = json.dumps(inventory.to_dict(), sort_keys=True)
    for hidden in (
        "q-v100",
        "q-h100",
        "gpu-v100-int",
        "gpu-h100",
        "gpu-next",
        "next",
        "benchmark",
    ):
        assert hidden not in dump
    _assert_no_protected_fields(inventory.to_dict())

    # The same empty stub is visible by its logical alias, but guessed aliases,
    # physical partition mismatch, environment defaults and hidden queues fail
    # closed without touching the transport.
    visible = await env.service.inspect(
        env.snapshot,
        "cpuonly",
        "rosi",
        "partitions",
        queue="cpu-new",
        now=clock.now(),
    )
    assert set(rows_by_partition(visible.rows)) == {"cpu-new"}
    assert visible.rows[0]["queue_metadata"]["cpu-new"] == meta
    calls = len(transport.calls)
    for kwargs in (
        {"queue": "next"},
        {"queue": "q-v100"},
        {"queue": "cpu-new.stub"},
        {"queue": "gpu-next"},
    ):
        with pytest.raises(PolicyError) as hidden:
            await env.service.inspect(
                env.snapshot,
                "cpuonly",
                "rosi",
                "partitions",
                now=clock.now(),
                **kwargs,
            )
        assert hidden.value.code == "not_found"
        assert hidden.value.safe_message == "the requested object is not available"
    with pytest.raises(PolicyError) as env_denied:
        await env.service.inspect(
            env.snapshot,
            "cpuonly",
            "rosi",
            "partitions",
            environment="development",
            now=clock.now(),
        )
    assert env_denied.value.code == "not_found"
    for bad_partition in ("gpu-next", "gpu-v100-int", "no-such-partition"):
        with pytest.raises(PolicyError) as exc:
            await env.service.inspect(
                env.snapshot,
                "cpuonly",
                "rosi",
                "discover_partitions",
                partition=bad_partition,
                now=clock.now(),
            )
        assert exc.value.code == "not_found"
    assert len(transport.calls) == calls

    # Without the matching client entry the target stub is hidden (restricted
    # has q-v100 but no cpu-new grant); an ungranted tail queue is also hidden.
    restricted = await env.service.inspect(
        env.snapshot, "restricted", "rosi", "partitions", now=clock.now()
    )
    assert set(rows_by_partition(restricted.rows)) == {"gpu-v100-int"}
    assert set(restricted.selection["queues"]) == {"q-v100"}
    calls = len(transport.calls)
    for principal, queue in (
        ("restricted", "cpu-new"),
        ("cpuonly", "next"),
        ("cpuonly", "q-h100"),
    ):
        with pytest.raises(PolicyError) as hidden:
            await env.service.inspect(
                env.snapshot,
                principal,
                "rosi",
                "partitions",
                queue=queue,
                now=clock.now(),
            )
        with pytest.raises(PolicyError) as absent:
            await env.service.inspect(
                env.snapshot,
                principal,
                "rosi",
                "partitions",
                queue="no-such-queue",
                now=clock.now(),
            )
        assert hidden.value.code == absent.value.code == "not_found"
        assert hidden.value.safe_message == absent.value.safe_message
    assert len(transport.calls) == calls

    # The client entry alone does not grant allocation/test/default/shared.
    for kwargs in (
        {"queue": "cpu-new", "mode": "preview"},
        {"queue": "cpu-new", "mode": "submit"},
        {"queue": "cpu-new", "mode": "test"},
        {"queue": "cpu-new", "mode": "shared_create", "kind": "shared"},
    ):
        with pytest.raises(PolicyError):
            _plan(snap, "cpuonly", **kwargs)
    assert all(
        call.request.kind in INSPECT_OPERATIONS for call in transport.calls
    )


# ---------------------------------------------------------------------------
# stub test grant, hidden associations, activation after config
# ---------------------------------------------------------------------------


async def test_stub_test_grant_missing_pair_hidden_association_activation_no_submission(
    tmp_path,
):
    snap = snapshot_for()
    transport = StubTransport(
        lambda target, request: (
            result(partition_rows())
            if request.kind in ("partitions", "discover_partitions")
            else result(association_rows())
        )
    )
    env = make_service(tmp_path, snapshot=snap, transport=transport)
    clock = FakeClock()

    # Stub test/association grant exposes only grants, never submission.
    page = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "partitions",
        queue="next",
        now=clock.now(),
    )
    meta = page.selection["queues"]["next"]
    assert meta["stub"] is True
    assert meta["runnable"] is False
    assert meta["discovery_only"] is True
    assert meta["can_submit"] is False
    assert meta["can_test"] is True
    assert meta["can_associate"] is True
    assert meta["default_environment"] is None
    assert meta["environments"] == {}
    assert meta["reasons"] == ["stub_not_runnable"]
    caps_next = snap.capabilities("alpaka", "rosi").queue_profiles["next"]
    assert meta["can_test"] is True
    assert meta["can_test"] == caps_next["can_test"]
    assert meta["can_submit"] is False
    assert meta["can_submit"] == caps_next["can_submit"]

    # Alignment with the synthetic stub test probe: test-only render with
    # policy bounds only, no environment/deployment/allocation.
    probe = _plan(snap, "alpaka", queue="next", mode="test")
    assert probe.rendered.mode == "test_only"
    assert "--test-only" in probe.rendered.sbatch_argv
    assert "--parsable" not in probe.rendered.sbatch_argv
    assert probe.queue == "next"
    assert probe.partition == "gpu-next"
    assert probe.environment is None
    assert probe.deployment_id is None
    assert probe.association.account == "project123"
    assert probe.association.qos == "normal"
    assert (
        probe.node_shape.cpus,
        probe.node_shape.gpus,
        probe.node_shape.memory_mib,
    ) == (16, 1, 64000)
    assert probe.resources.cpus == 16
    assert probe.resources.gpus == 1
    assert probe.resources.memory_mib == 64000
    assert probe.walltime_minutes == 10
    for mode in ("preview", "submit"):
        with pytest.raises(PolicyError):
            _plan(snap, "alpaka", queue="next", mode=mode)

    # Own associations is scoped to association-granted queues and filters
    # hidden/ungranted physical partitions before caching/pagination.
    assoc = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "own_associations",
        now=clock.now(),
    )
    assert assoc.unavailable is False
    assert {row["partition"] for row in assoc.rows} == {"gpu-next"}
    assert set(assoc.selection["queues"]) == {"next"}
    assert assoc.selection["queues"]["next"]["can_associate"] is True
    assert "hidden-part" not in json.dumps(assoc.to_dict(), sort_keys=True)
    by_alias = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "own_associations",
        partition="next",
        now=clock.now(),
    )
    assert {row["partition"] for row in by_alias.rows} == {"gpu-next"}
    assert transport.calls[-1].request.filters.partition == "gpu-next"
    calls = len(transport.calls)
    with pytest.raises(PolicyError) as stub_env:
        await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "own_associations",
            environment="development",
            now=clock.now(),
        )
    assert stub_env.value.code == "not_found"
    assert len(transport.calls) == calls

    # Hidden association: association flag absent on the client entry.
    raw_no_flag = base_v2_raw()
    raw_no_flag["clients"]["assoc_off"] = {
        "token": "tok-assoc-off",
        "access": {
            "rosi": {
                "max-jobs": 1,
                "queues": {"next": {"test": True}},
            }
        },
    }
    snap_no_flag = snapshot_for(raw_no_flag)
    env_no_flag = make_service(
        tmp_path / "noflag",
        snapshot=snap_no_flag,
        transport=StubTransport(lambda t, r: result(association_rows())),
    )
    meta_no_flag = (
        await env_no_flag.service.inspect(
            env_no_flag.snapshot,
            "assoc_off",
            "rosi",
            "partitions",
            queue="next",
            now=clock.now(),
        )
    ).selection["queues"]["next"]
    assert meta_no_flag["can_test"] is True
    assert meta_no_flag["can_associate"] is False
    with pytest.raises(PolicyError) as denied_flag:
        await env_no_flag.service.inspect(
            env_no_flag.snapshot,
            "assoc_off",
            "rosi",
            "own_associations",
            now=clock.now(),
        )
    assert denied_flag.value.code == "operation_denied"
    assert env_no_flag.transport.calls[-1].request.kind == "partitions"
    assert len(env_no_flag.transport.calls) == 1

    # Hidden association: client flag set but target field absent (manual
    # snapshot) must also fail closed for inspection and metadata.
    policy = snap.targets["rosi"]
    snap_no_field = _replace_policy_fields(
        snap,
        inspect=dataclasses.replace(
            policy.inspect, fields=frozenset({"partition-limits"})
        ),
    )
    env_no_field = make_service(
        tmp_path / "nofield",
        snapshot=snap_no_field,
        transport=StubTransport(lambda t, r: result(association_rows())),
    )
    meta_no_field = (
        await env_no_field.service.inspect(
            env_no_field.snapshot,
            "alpaka",
            "rosi",
            "partitions",
            queue="next",
            now=clock.now(),
        )
    ).selection["queues"]["next"]
    assert meta_no_field["can_associate"] is False
    assert meta_no_field["can_test"] is True
    with pytest.raises(PolicyError) as denied_field:
        await env_no_field.service.inspect(
            env_no_field.snapshot,
            "alpaka",
            "rosi",
            "own_associations",
            now=clock.now(),
        )
    assert denied_field.value.code == "operation_denied"
    assert len(env_no_field.transport.calls) == 1

    # No inspect fields at all disables discovery/association operations.
    snap_no_fields = _replace_policy_fields(
        snap,
        inspect=dataclasses.replace(
            policy.inspect, fields=frozenset()
        ),
    )
    env_no_fields = make_service(
        tmp_path / "nofields",
        snapshot=snap_no_fields,
        transport=StubTransport(lambda t, r: result(partition_rows())),
    )
    for operation in ("discover_partitions", "own_associations"):
        with pytest.raises(PolicyError) as denied:
            await env_no_fields.service.inspect(
                env_no_fields.snapshot,
                "alpaka",
                "rosi",
                operation,
                now=clock.now(),
            )
        assert denied.value.code == "operation_denied"
    assert env_no_fields.transport.calls == []

    # Missing approved test pair is rejected by the policy model; the
    # inspection service never performs a test/submit/allocation.
    stub = policy.queues["next"]
    assert stub.test is not None
    with pytest.raises(ConfigError):
        dataclasses.replace(stub.test, pairs=())

    # Activation after queue configuration: promote the stub to a full queue.
    # The existing test/association-only grant stays visible but gains no
    # environment, test or submission right.
    raw_promoted = base_v2_raw()
    raw_promoted["targets"]["rosi"]["queues"]["next"] = {
        "partition": "gpu-next",
        "account": "project123",
        "qos": "normal",
        "default-environment": "development",
        "default-time": "00:10:00",
        "limits": {
            "time": "00:10:00",
            "nodes": 1,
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
        },
        "environments": {
            "development": {
                "architecture": "x86_64",
                "root_mode": "fakeroot",
                "host_key_sha256": PIN_A,
                "gpus-per-node": 1,
                "walltime": "00:10:00",
            }
        },
    }
    snap_promoted = snapshot_for(raw_promoted)
    assert snap_promoted.revision != snap.revision
    env_promoted = make_service(
        tmp_path / "promoted",
        snapshot=snap_promoted,
        transport=StubTransport(lambda t, r: result(partition_rows())),
    )
    promoted_meta = (
        await env_promoted.service.inspect(
            env_promoted.snapshot,
            "alpaka",
            "rosi",
            "partitions",
            queue="next",
            now=clock.now(),
        )
    ).selection["queues"]["next"]
    assert promoted_meta["stub"] is False
    assert promoted_meta["runnable"] is False
    assert promoted_meta["discovery_only"] is True
    assert promoted_meta["can_submit"] is False
    assert promoted_meta["can_test"] is False
    assert promoted_meta["can_associate"] is True
    assert promoted_meta["default_environment"] is None
    assert promoted_meta["environments"] == {}
    assert "no_environments_granted" in promoted_meta["reasons"]
    assert "default_environment_not_granted" in promoted_meta["reasons"]
    caps_promoted = snap_promoted.capabilities(
        "alpaka", "rosi"
    ).queue_profiles["next"]
    assert promoted_meta["can_submit"] is False
    assert promoted_meta["can_submit"] == caps_promoted["can_submit"]
    assert promoted_meta["can_test"] is False
    assert promoted_meta["can_test"] == caps_promoted["can_test"]
    for kwargs in (
        {"queue": "next", "mode": "preview"},
        {"queue": "next", "mode": "submit"},
        {"queue": "next", "mode": "test"},
        {"queue": "next", "environment": "development", "mode": "preview"},
    ):
        with pytest.raises(PolicyError):
            _plan(snap_promoted, "alpaka", **kwargs)
    assert all(
        call.request.kind in INSPECT_OPERATIONS
        for call in env_promoted.transport.calls
    )


async def test_operator_preset_job_environment_filter_mismatch_is_not_found(
    tmp_path,
):
    raw = copy.deepcopy(base_v2_raw())
    raw["clients"]["operator"] = {
        "token": "tok-operator",
        "admin": True,
        "access": {
            "rosi": {
                "max-jobs": 1,
                "queues": {
                    "q-v100": {
                        "environments": ["development", "benchmark"],
                        "max-jobs": 1,
                    }
                },
            }
        },
    }
    snap = snapshot_for(raw)
    rec = make_preset_job_record(
        "alpaka",
        request_id="operator-preset",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="610",
    )
    store = MemoryStore([rec])

    def handler(target, request):
        assert request.kind == "accounting"
        return result(
            [managed_accounting(rec, scheduler_id="610")],
            sacct_field_variant="timed_out",
        )

    transport = StubTransport(handler)
    env = make_service(
        tmp_path / "preset-operator",
        snapshot=snap,
        transport=transport,
        store=store,
    )
    clock = FakeClock()
    with pytest.raises(PolicyError) as mismatch:
        await env.service.inspect(
            env.snapshot,
            "operator",
            "rosi",
            "accounting",
            job_id=rec.job_id,
            environment="benchmark",
            now=clock.now(),
        )
    assert mismatch.value.code == "not_found"
    assert transport.calls == []
    with pytest.raises(PolicyError) as diag_mismatch:
        await env.service.inspect(
            env.snapshot,
            "operator",
            "rosi",
            "diagnose",
            job_id=rec.job_id,
            environment="benchmark",
            now=clock.now(),
        )
    assert diag_mismatch.value.code == "not_found"
    assert transport.calls == []
    matched = await env.service.inspect(
        env.snapshot,
        "operator",
        "rosi",
        "accounting",
        job_id=rec.job_id,
        environment="development",
        now=clock.now(),
    )
    assert matched.rows[0]["managed_job_id"] == rec.job_id


async def test_queue_record_missing_environment_does_not_match_explicit_filter(
    tmp_path,
):
    snap = snapshot_for()
    rec_none = make_job_record(
        "alpaka",
        request_id="missing-env",
        queue="q-v100",
        partition="gpu-v100-int",
        environment=None,
        sid="611",
    )
    store = MemoryStore([rec_none])
    transport = StubTransport(
        lambda target, request: (
            result([managed_job(rec_none, scheduler_id="611")])
            if request.kind == "jobs"
            else result(
                [managed_accounting(rec_none, scheduler_id="611")],
                sacct_field_variant="timed_out",
            )
        )
    )
    env = make_service(
        tmp_path / "missing-env",
        snapshot=snap,
        transport=transport,
        store=store,
    )
    clock = FakeClock()
    jobs = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "jobs",
        environment="development",
        now=clock.now(),
    )
    assert jobs.rows == ()
    calls = len(transport.calls)
    with pytest.raises(PolicyError) as denied:
        await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "accounting",
            job_id=rec_none.job_id,
            environment="development",
            now=clock.now(),
        )
    assert denied.value.code == "not_found"
    with pytest.raises(PolicyError) as diag_denied:
        await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "diagnose",
            job_id=rec_none.job_id,
            environment="development",
            now=clock.now(),
        )
    assert diag_denied.value.code == "not_found"
    assert len(transport.calls) == calls


async def test_reserved_operator_inspection_shortcut_requires_explicit_admin(
    tmp_path,
):
    raw = copy.deepcopy(base_v2_raw())
    raw["clients"]["operator"] = {
        "token": "tok-operator",
        "admin": True,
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
    }
    admin_snap = snapshot_for(raw)
    rec_dev = make_job_record(
        "alpaka",
        request_id="operator-dev",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="600",
    )
    rec_bench = make_job_record(
        "alpaka",
        request_id="operator-bench",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="benchmark",
        sid="601",
    )
    rec_foreign = make_job_record(
        "restricted",
        request_id="operator-foreign",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="benchmark",
        sid="602",
    )
    store = MemoryStore([rec_dev, rec_bench, rec_foreign])
    by_sid = {"600": rec_dev, "601": rec_bench, "602": rec_foreign}
    rows = [
        managed_job(rec_dev, scheduler_id="600"),
        managed_job(rec_bench, scheduler_id="601"),
        managed_job(rec_foreign, scheduler_id="602"),
    ]

    def handler(target, request):
        if request.kind == "jobs":
            return result(rows)
        sid = request.filters.scheduler_id
        return result(
            [managed_accounting(by_sid[sid], scheduler_id=sid)],
            sacct_field_variant="timed_out",
        )

    transport = StubTransport(handler)
    admin_env = make_service(
        tmp_path / "admin",
        snapshot=admin_snap,
        transport=transport,
        store=store,
    )
    clock = FakeClock()
    admin_jobs = await admin_env.service.inspect(
        admin_env.snapshot, "operator", "rosi", "jobs", now=clock.now()
    )
    assert {row["managed_job_id"] for row in admin_jobs.rows} == {
        rec_dev.job_id,
        rec_bench.job_id,
        rec_foreign.job_id,
    }
    admin_accounting = await admin_env.service.inspect(
        admin_env.snapshot,
        "operator",
        "rosi",
        "accounting",
        job_id=rec_foreign.job_id,
        now=clock.now(),
    )
    assert admin_accounting.rows[0]["managed_job_id"] == rec_foreign.job_id

    # Same id built without explicit admin must not satisfy the operator
    # shortcut by name alone.
    operator_cfg = dataclasses.replace(
        admin_snap.config.clients["operator"], admin=False
    )
    denied_cfg = dataclasses.replace(
        admin_snap.config,
        clients={**admin_snap.config.clients, "operator": operator_cfg},
        policy_snapshot=None,
    )
    denied_snap = build_policy_snapshot(denied_cfg)
    denied_env = make_service(
        tmp_path / "denied",
        snapshot=denied_snap,
        transport=transport,
        store=store,
    )
    denied_jobs = await denied_env.service.inspect(
        denied_env.snapshot, "operator", "rosi", "jobs", now=clock.now()
    )
    assert denied_jobs.rows == ()
    for job_id in (rec_dev.job_id, rec_foreign.job_id):
        with pytest.raises(PolicyError) as denied:
            await denied_env.service.inspect(
                denied_env.snapshot,
                "operator",
                "rosi",
                "accounting",
                job_id=job_id,
                now=clock.now(),
            )
        assert denied.value.code == "not_found"


async def test_configured_admin_client_inspects_foreign_private_job(tmp_path):
    raw = base_v2_raw()
    raw["clients"]["admin"] = {
        "token": "tok-admin",
        "admin": True,
        "access": {"rosi": {"max-jobs": 1}},
    }
    snap = snapshot_for(raw)
    assert snap.config.clients["admin"].admin is True
    rec_foreign = make_job_record(
        "alpaka",
        request_id="admin-foreign",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="620",
    )
    store = MemoryStore([rec_foreign])
    row = managed_job(rec_foreign, scheduler_id="620", state="RUNNING")
    acct_row = managed_accounting(rec_foreign, scheduler_id="620")

    def handler(target, request):
        if request.kind == "jobs" and request.filters.scheduler_id is None:
            return result([row])
        if request.kind == "accounting":
            return result([acct_row], sacct_field_variant="timed_out")
        return result([row])

    transport = StubTransport(handler)
    env = make_service(
        tmp_path, snapshot=snap, transport=transport, store=store
    )
    clock = FakeClock()

    admin_jobs = await env.service.inspect(
        env.snapshot, "admin", "rosi", "jobs", now=clock.now()
    )
    assert [r["managed_job_id"] for r in admin_jobs.rows] == [
        rec_foreign.job_id
    ]
    admin_acct = await env.service.inspect(
        env.snapshot,
        "admin",
        "rosi",
        "accounting",
        job_id=rec_foreign.job_id,
        now=clock.now(),
    )
    assert admin_acct.rows[0]["managed_job_id"] == rec_foreign.job_id
    admin_diag = await env.service.inspect(
        env.snapshot,
        "admin",
        "rosi",
        "diagnose",
        job_id=rec_foreign.job_id,
        now=clock.now(),
    )
    assert admin_diag.rows[0]["state"] == "RUNNING"

    # Non-admin isolation is unchanged.
    denied_jobs = await env.service.inspect(
        env.snapshot, "restricted", "rosi", "jobs", now=clock.now()
    )
    assert denied_jobs.rows == ()
    calls = len(transport.calls)
    for operation in ("accounting", "diagnose"):
        with pytest.raises(PolicyError) as denied:
            await env.service.inspect(
                env.snapshot,
                "restricted",
                "rosi",
                operation,
                job_id=rec_foreign.job_id,
                now=clock.now(),
            )
        assert denied.value.code == "not_found"
    assert len(transport.calls) == calls


async def test_inspect_kinds_advertised_by_manifest_are_enforced(tmp_path):
    class CapsTransport(StubTransport):
        def __init__(self, caps):
            super().__init__(lambda target, request: result(partition_rows()))
            self.caps = caps

        def capabilities(self, target):
            return self.caps

    for index, caps in enumerate((
        {
            "available": True,
            "stdout_stderr_separated": True,
            "operations": ["INSPECT"],
            "inspect_kinds": ["partitions"],
        },
        {
            "available": True,
            "stdout_stderr_separated": True,
            "operations": ["INSPECT"],
            "inspect_operations": ["partitions"],
        },
    )):
        transport = CapsTransport(caps)
        env = make_service(
            tmp_path / f"caps-{index}",
            transport=transport,
        )
        allowed = await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "partitions",
            now=EPOCH,
        )
        assert allowed.unavailable is False
        assert len(transport.calls) == 1
        # Generic INSPECT does not widen the manifest to unlisted kinds.
        denied = await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "jobs",
            now=EPOCH,
        )
        assert denied.unavailable is True
        assert denied.rows == ()
        assert len(transport.calls) == 1

    # Empty explicit inspect kinds fail closed even with generic INSPECT.
    empty_transport = CapsTransport(
        {
            "available": True,
            "stdout_stderr_separated": True,
            "operations": ["INSPECT"],
            "inspect_kinds": [],
        }
    )
    empty_env = make_service(
        tmp_path / "caps-empty", transport=empty_transport
    )
    blocked = await empty_env.service.inspect(
        empty_env.snapshot,
        "alpaka",
        "rosi",
        "partitions",
        now=EPOCH,
    )
    assert blocked.unavailable is True
    assert empty_transport.calls == []


async def test_accounting_inspect_threads_federated_cluster_filter(tmp_path):
    """Federated accounting scopes sacct to the route/record cluster.

    A target with a configured cluster_id must pass it as filters.cluster so
    the helper runs sacct --clusters=<cluster> and filters rows by Cluster.
    Targets without a tracked cluster keep the local/default (--local) scope.
    """
    raw = base_v2_raw()
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    snap = snapshot_for(raw)
    rec = make_job_record(
        "alpaka",
        request_id="federated",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="500",
    )
    rec.cluster = "testcluster"

    def handler(target, request):
        assert request.kind == "accounting"
        return result(
            [
                managed_accounting(
                    rec, scheduler_id="500", cluster="testcluster"
                )
            ],
            sacct_field_variant="timed_out",
        )

    transport = StubTransport(handler)
    env = make_service(
        tmp_path / "federated",
        snapshot=snap,
        transport=transport,
        store=MemoryStore([rec]),
    )
    clock = FakeClock()
    page = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "accounting",
        job_id=rec.job_id,
        now=clock.now(),
    )
    assert page.unavailable is False
    assert len(page.rows) == 1
    assert transport.calls[-1].request.kind == "accounting"
    assert transport.calls[-1].request.filters.cluster == "testcluster"

    # Local target/record without a tracked cluster keeps filters.cluster None
    # so the helper defaults to the local scheduler.
    local_snap = snapshot_for()
    local_rec = make_job_record(
        "alpaka",
        request_id="local",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="501",
    )

    def local_handler(target, request):
        assert request.kind == "accounting"
        return result(
            [managed_accounting(local_rec, scheduler_id="501")],
            sacct_field_variant="timed_out",
        )

    local_transport = StubTransport(local_handler)
    local_env = make_service(
        tmp_path / "local",
        snapshot=local_snap,
        transport=local_transport,
        store=MemoryStore([local_rec]),
    )
    local_page = await local_env.service.inspect(
        local_env.snapshot,
        "alpaka",
        "rosi",
        "accounting",
        job_id=local_rec.job_id,
        now=clock.now(),
    )
    assert local_page.unavailable is False
    assert local_transport.calls[-1].request.filters.cluster is None


async def test_inspect_threads_cluster_filter_for_route_and_record_operations(
    tmp_path,
):
    """Observed record clusters and db-backed associations scope INSPECT.

    Route/config cluster identity is route identity, not proof of federation;
    fixed sinfo/squeue operations must not force --clusters from it.  A durable
    record observed on a federated cluster still scopes jobs/diagnose, and
    accounting/associations keep their cluster scope because sacct/sacctmgr
    inherently require accounting storage.
    """
    raw = base_v2_raw()
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    snap = snapshot_for(raw)
    rec = make_job_record(
        "alpaka",
        request_id="cluster-route",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="510",
    )
    rec.cluster = "testcluster"

    def handler(target, request):
        if request.kind in ("partitions", "discover_partitions"):
            return result(partition_rows())
        if request.kind == "own_associations":
            return result(association_rows())
        return result([managed_job(rec, scheduler_id="510")])

    transport = StubTransport(handler)
    env = make_service(
        tmp_path / "route-cluster",
        snapshot=snap,
        transport=transport,
        store=MemoryStore([rec]),
    )
    clock = FakeClock()
    page = await env.service.inspect(
        env.snapshot, "alpaka", "rosi", "partitions", now=clock.now()
    )
    assert page.unavailable is False
    assert transport.calls[-1].request.kind == "partitions"
    # Configured route cluster_id alone must not add --clusters to sinfo.
    assert transport.calls[-1].request.filters.cluster is None

    jobs = await env.service.inspect(
        env.snapshot, "alpaka", "rosi", "jobs", now=clock.now()
    )
    assert jobs.unavailable is False
    assert [row["managed_job_id"] for row in jobs.rows] == [rec.job_id]
    assert transport.calls[-1].request.kind == "jobs"
    assert transport.calls[-1].request.filters.cluster == "testcluster"

    diag = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "diagnose",
        job_id=rec.job_id,
        now=clock.now(),
    )
    assert diag.unavailable is False
    assert transport.calls[-1].request.kind == "diagnose"
    assert transport.calls[-1].request.filters.cluster == "testcluster"

    discover = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "discover_partitions",
        partition="gpu-v100-int",
        now=clock.now(),
    )
    assert discover.unavailable is False
    assert transport.calls[-1].request.kind == "discover_partitions"
    assert transport.calls[-1].request.filters.cluster is None

    assoc = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "own_associations",
        partition="next",
        now=clock.now(),
    )
    assert assoc.unavailable is False
    assert transport.calls[-1].request.kind == "own_associations"
    assert transport.calls[-1].request.filters.cluster == "testcluster"

    # Local target/record without a tracked cluster keeps filters.cluster None
    # so the helper defaults to the local scheduler in every operation.
    local_snap = snapshot_for()
    local_rec = make_job_record(
        "alpaka",
        request_id="cluster-local",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="511",
    )

    def local_handler(target, request):
        if request.kind in ("partitions", "discover_partitions"):
            return result(partition_rows())
        if request.kind == "own_associations":
            return result(association_rows())
        return result([managed_job(local_rec, scheduler_id="511")])

    local_transport = StubTransport(local_handler)
    local_env = make_service(
        tmp_path / "local-cluster",
        snapshot=local_snap,
        transport=local_transport,
        store=MemoryStore([local_rec]),
    )
    for operation, kwargs in (
        ("partitions", {}),
        ("jobs", {}),
        ("diagnose", {"job_id": local_rec.job_id}),
        (
            "discover_partitions",
            {"partition": "gpu-v100-int"},
        ),
        ("own_associations", {"partition": "next"}),
    ):
        result_page = await local_env.service.inspect(
            local_env.snapshot,
            "alpaka",
            "rosi",
            operation,
            now=clock.now(),
            **kwargs,
        )
        assert result_page.unavailable is False
        assert local_transport.calls[-1].request.kind == operation
        assert local_transport.calls[-1].request.filters.cluster is None

    # Without a target cluster, a single record cluster still scopes squeue;
    # mixed record clusters fall back to the historical unscoped query.
    record_only = make_job_record(
        "alpaka",
        request_id="record-cluster",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="512",
    )
    record_only.cluster = "reccluster"
    record_snap = snapshot_for()

    def record_handler(target, request):
        if request.kind in ("partitions", "discover_partitions"):
            return result(partition_rows())
        if request.kind == "own_associations":
            return result(association_rows())
        return result([managed_job(record_only, scheduler_id="512")])

    record_transport = StubTransport(record_handler)
    record_env = make_service(
        tmp_path / "record-cluster",
        snapshot=record_snap,
        transport=record_transport,
        store=MemoryStore([record_only]),
    )
    for operation, kwargs in (
        ("jobs", {}),
        ("diagnose", {"job_id": record_only.job_id}),
    ):
        result_page = await record_env.service.inspect(
            record_env.snapshot,
            "alpaka",
            "rosi",
            operation,
            now=clock.now(),
            **kwargs,
        )
        assert result_page.unavailable is False
        assert (
            record_transport.calls[-1].request.filters.cluster == "reccluster"
        )

    other = make_job_record(
        "alpaka",
        request_id="other-cluster",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="513",
    )
    other.cluster = "othercluster"
    mixed_transport = StubTransport(
        lambda target, request: result(
            [
                managed_job(record_only, scheduler_id="512"),
                managed_job(other, scheduler_id="513"),
            ]
        )
    )
    mixed_env = make_service(
        tmp_path / "mixed-cluster",
        snapshot=record_snap,
        transport=mixed_transport,
        store=MemoryStore([record_only, other]),
    )
    mixed = await mixed_env.service.inspect(
        mixed_env.snapshot, "alpaka", "rosi", "jobs", now=clock.now()
    )
    assert mixed.unavailable is False
    assert len(mixed.rows) == 2
    assert mixed_transport.calls[-1].request.filters.cluster is None


async def test_non_federated_configured_cluster_id_does_not_scope_sinfo_squeue(
    tmp_path,
):
    """A local cluster_id must not send --clusters to sinfo/squeue.

    Slurm's slurmdb_get_info_cluster opens accounting storage when --clusters
    is passed; a non-federated site without slurmdbd would fail.  Only an
    observed federated record cluster may scope squeue.
    """
    raw = base_v2_raw()
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    snap = snapshot_for(raw)
    rec = make_job_record(
        "alpaka",
        request_id="non-federated",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="520",
    )
    # No record.cluster: sbatch returned a plain local scheduler id.

    def handler(target, request):
        if request.kind in ("partitions", "discover_partitions"):
            return result(partition_rows())
        if request.kind == "own_associations":
            return result(association_rows())
        return result([managed_job(rec, scheduler_id="520")])

    transport = StubTransport(handler)
    env = make_service(
        tmp_path / "non-federated",
        snapshot=snap,
        transport=transport,
        store=MemoryStore([rec]),
    )
    clock = FakeClock()
    for operation, kwargs in (
        ("partitions", {}),
        ("jobs", {}),
        ("diagnose", {"job_id": rec.job_id}),
        ("discover_partitions", {"partition": "gpu-v100-int"}),
    ):
        page = await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            operation,
            now=clock.now(),
            **kwargs,
        )
        assert page.unavailable is False
        assert transport.calls[-1].request.kind == operation
        assert transport.calls[-1].request.filters.cluster is None, operation
    # Association discovery is sacctmgr (db-backed) and keeps route scope.
    assoc = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "own_associations",
        partition="next",
        now=clock.now(),
    )
    assert assoc.unavailable is False
    assert transport.calls[-1].request.filters.cluster == "testcluster"


async def test_accounting_cluster_uses_config_fallback_and_expectation(
    tmp_path,
):
    """Accounting cluster selection uses _record_inspect_cluster fallbacks."""
    from compute_mcp.slurm_inspect import (
        _record_inspect_cluster,
        _route_inspect_cluster,
    )
    from compute_mcp.slurm_policy import TargetSlurmPolicy

    # Policy cluster unset: accounting falls back to the record's observed
    # federated cluster (no hidden legacy config-only cluster alias).
    raw = base_v2_raw()
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    snap = snapshot_for(raw)
    config_only_snap = _replace_policy_fields(snap, cluster_id=None)
    rec = make_job_record(
        "alpaka",
        request_id="accounting-config-only",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="530",
    )
    rec.cluster = "testcluster"

    def handler(target, request):
        assert request.kind == "accounting"
        return result(
            [
                managed_accounting(
                    rec, scheduler_id="530", cluster="testcluster"
                )
            ],
            sacct_field_variant="timed_out",
        )

    transport = StubTransport(handler)
    env = make_service(
        tmp_path / "accounting-config-only",
        snapshot=config_only_snap,
        transport=transport,
        store=MemoryStore([rec]),
    )
    clock = FakeClock()
    page = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "accounting",
        job_id=rec.job_id,
        now=clock.now(),
    )
    assert page.unavailable is False
    assert transport.calls[-1].request.filters.cluster == "testcluster"

    # Expectation-only fallback: no configured policy/config cluster, but the
    # verified binding expectation carries a cluster.
    expectation = SimpleNamespace(cluster="expcluster")
    policy = TargetSlurmPolicy()
    assert _record_inspect_cluster(None, policy, rec, expectation) == "expcluster"
    assert _route_inspect_cluster(None, policy) is None

# ---------------------------------------------------------------------------
# Regression coverage: bounds, route codes, sanitization, cache, cursors
# ---------------------------------------------------------------------------


async def test_large_parsed_node_inventory_not_rejected_by_raw_byte_budget(
    tmp_path,
):
    snap = snapshot_for()
    rows = [
        node_record("gpu-v100-int", node=f"n{index}")
        for index in range(900)
    ]
    transport = StubTransport(lambda target, request: result(rows))
    env = make_service(tmp_path, snapshot=snap, transport=transport)
    page = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "partitions",
        queue="q-v100",
        now=EPOCH,
    )
    assert page.unavailable is False
    assert len(page.rows) == 1
    assert page.rows[0]["partition"] == "gpu-v100-int"
    assert page.rows[0]["total_nodes"] == 900


async def test_unavailable_inspection_propagates_distinct_route_code(tmp_path):
    snap = snapshot_for()
    transport = StubTransport(
        lambda target, request: result(
            status="unavailable",
            code="route_not_connected",
            records=[],
            observed_at=None,
        )
    )
    env = make_service(tmp_path, snapshot=snap, transport=transport)
    page = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "partitions",
        now=EPOCH,
    )
    assert page.unavailable is True
    assert page.to_dict()["code"] == "route_not_connected"

    noisy = StubTransport(
        lambda target, request: result(
            status="unavailable",
            code="bad code\n",
            records=[],
            observed_at=None,
        )
    )
    env_noisy = make_service(
        tmp_path / "noisy", snapshot=snap, transport=noisy
    )
    page_noisy = await env_noisy.service.inspect(
        env_noisy.snapshot,
        "alpaka",
        "rosi",
        "partitions",
        now=EPOCH,
    )
    assert page_noisy.unavailable is True
    assert "code" not in page_noisy.to_dict()


@pytest.mark.parametrize(
    "bad",
    [
        "job-\x9btext",
        "job-\u202etext",
        "job-\u200btext",
        "job-\u2066text",
        "job-\u2028text",
        "job-\x1btext",
    ],
)
def test_inspection_sanitizer_rejects_c1_bidi_zero_width(bad):
    from compute_mcp.slurm_inspect import _clean_str, _ProjectionError

    with pytest.raises(_ProjectionError):
        _clean_str(bad, field="job_name")
    assert _clean_str("computemcp-job-x", field="job_name") == (
        "computemcp-job-x"
    )


async def test_cursor_rejects_refetched_different_row_set(tmp_path):
    raw = copy.deepcopy(base_v2_raw())
    raw["pagination"] = {
        "default": 1,
        "max": 2,
        "cursor-ttl-seconds": 600,
        "cursor-max-offset": 100,
    }
    snap = snapshot_for(raw)
    calls = {"count": 0}

    def handler(target, request):
        calls["count"] += 1
        if calls["count"] == 1:
            return result(
                partition_rows(partitions=("gpu-v100-int", "gpu-h100"))
            )
        return result(
            partition_rows(partitions=("gpu-h100", "cpu-new")),
            observed_at="2023-11-14T22:13:21Z",
        )

    transport = StubTransport(handler)
    env = make_service(tmp_path, snapshot=snap, transport=transport)
    clock = FakeClock()
    first = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "partitions",
        now=clock.now(),
    )
    assert first.next_cursor is not None
    with pytest.raises(PolicyError) as excinfo:
        await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "partitions",
            cursor=first.next_cursor,
            now=clock.now() + 31,
        )
    assert excinfo.value.code == "invalid_request"
    assert calls["count"] == 2


async def test_inspection_single_flight_coalesces_identical_requests(tmp_path):
    snap = snapshot_for()
    started = {"count": 0}

    class SlowTransport(StubTransport):
        async def inspect(self, target, request):
            self.calls.append(SimpleNamespace(target=target, request=request))
            started["count"] += 1
            await asyncio.sleep(0.05)
            return result(partition_rows())

    transport = SlowTransport()
    env = make_service(tmp_path, snapshot=snap, transport=transport)
    pages = await asyncio.gather(
        env.service.inspect(
            env.snapshot, "alpaka", "rosi", "partitions", now=EPOCH
        ),
        env.service.inspect(
            env.snapshot, "alpaka", "rosi", "partitions", now=EPOCH
        ),
    )
    assert [page.unavailable for page in pages] == [False, False]
    assert started["count"] == 1
    assert len(transport.calls) == 1
    assert pages[0].rows == pages[1].rows


async def test_inspection_cache_bound_is_per_principal(tmp_path):
    snap = snapshot_for()
    transport = StubTransport(lambda target, request: result(partition_rows()))
    env = make_service(
        tmp_path,
        snapshot=snap,
        transport=transport,
        cache_max_entries=3,
        cache_max_entries_per_principal=2,
    )
    clock = FakeClock()
    restricted = await env.service.inspect(
        env.snapshot, "restricted", "rosi", "partitions", now=clock.now()
    )
    assert restricted.unavailable is False
    assert len(transport.calls) == 1
    # Principal alpaka fills its own bound; per-principal eviction must not
    # evict restricted's cache entry even though the global bound is tiny.
    for index, environment in enumerate(
        (None, "development", "benchmark")
    ):
        page = await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "partitions",
            environment=environment,
            now=clock.now(),
        )
        assert page.unavailable is False, index
    calls_before = len(transport.calls)
    cached = await env.service.inspect(
        env.snapshot, "restricted", "rosi", "partitions", now=clock.now()
    )
    assert cached.unavailable is False
    assert len(transport.calls) == calls_before


class _BlockingJobStore(JobStore):
    def __init__(self, root):
        super().__init__(root)
        self.block_snapshot = False
        self.entered = threading.Event()
        self.release = threading.Event()

    def snapshot(self):
        if self.block_snapshot:
            self.entered.set()
            if not self.release.wait(5.0):
                raise RuntimeError("blocking snapshot timed out")
        return super().snapshot()


async def test_jobs_inspection_offloads_store_scan_and_charges_cache_hits(
    tmp_path,
):
    snap = snapshot_for()
    rec = make_job_record(
        "alpaka",
        request_id="inspect-heartbeat",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="500",
    )
    store = _BlockingJobStore(tmp_path / "state")
    store.save_record(rec)
    transport = StubTransport(
        lambda target, request: result([managed_job(rec)])
    )
    env = make_service(
        tmp_path,
        snapshot=snap,
        transport=transport,
        store=store,
    )

    async def run_blocked():
        store.block_snapshot = True
        store.entered.clear()
        store.release.clear()
        ticks = 0
        stop = False

        async def heartbeat():
            nonlocal ticks
            while not stop:
                ticks += 1
                await asyncio.sleep(0.005)

        hb_task = asyncio.create_task(heartbeat())
        try:
            task = asyncio.create_task(
                env.service.inspect(
                    env.snapshot,
                    "alpaka",
                    "rosi",
                    "jobs",
                    now=EPOCH,
                )
            )
            for _ in range(1000):
                if store.entered.is_set():
                    break
                await asyncio.sleep(0.002)
            assert store.entered.is_set()
            before = ticks
            await asyncio.sleep(0.05)
            assert ticks - before >= 3
            store.release.set()
            return await asyncio.wait_for(task, 5.0)
        finally:
            store.release.set()
            stop = True
            hb_task.cancel()
            try:
                await hb_task
            except asyncio.CancelledError:
                pass

    first = await run_blocked()
    assert first.unavailable is False
    assert len(first.rows) == 1
    assert len(transport.calls) == 1
    second = await run_blocked()
    assert second.unavailable is False
    assert second.rows == first.rows
    assert len(transport.calls) == 1
    events = json.loads(
        env.limiter.state_path("rosi-site").read_text(encoding="utf-8")
    )["events"]
    charged = [
        entry
        for entry in events
        if entry["principal"] == "alpaka"
        and entry["bucket"] == "inspections"
    ]
    assert len(charged) == 2


# ---------------------------------------------------------------------------
# Regressions: rate-limit snapshot isolation and cursor cap marker
# ---------------------------------------------------------------------------


class _BlockingConsumeLimiter(RateLimiter):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.seen_snapshots = []
        self.entered = threading.Event()
        self.release = threading.Event()
        self._blocked_once = False

    def consume(
        self, pool_id, principal, bucket, cost, *, now=None, snapshot=None
    ):
        self.seen_snapshots.append(snapshot)
        if not self._blocked_once:
            self._blocked_once = True
            self.entered.set()
            assert self.release.wait(timeout=5.0)
        return super().consume(
            pool_id, principal, bucket, cost, now=now, snapshot=snapshot
        )


async def test_reload_during_inspection_consume_uses_exact_snapshot(tmp_path):
    raw_old = base_v2_raw()
    raw_old["resource_pools"]["rosi-site"]["max-inspections-per-minute"] = 1
    raw_new = base_v2_raw()
    raw_new["resource_pools"]["rosi-site"]["max-inspections-per-minute"] = 100
    snap_old = snapshot_for(raw_old)
    snap_new = snapshot_for(raw_new)
    limiter = _BlockingConsumeLimiter(tmp_path / "state", snapshot=snap_new)
    transport = StubTransport(lambda target, request: result(partition_rows()))
    env = make_service(
        tmp_path / "svc",
        snapshot=snap_old,
        transport=transport,
        limiter=limiter,
    )
    task = asyncio.create_task(
        env.service.inspect(
            snap_old, "alpaka", "rosi", "partitions", now=EPOCH
        )
    )
    while not limiter.entered.is_set():
        await asyncio.sleep(0.005)
    # A reload publishes a new policy snapshot while consume is in flight.
    limiter.set_snapshot(snap_new)
    limiter.release.set()
    first = await task
    assert first.unavailable is False
    assert limiter.seen_snapshots[0] is snap_old
    assert limiter._resolve_snapshot(None) is snap_new
    # The old snapshot's limit (1/min) still governs the next decision even
    # though the shared limiter snapshot was replaced by a high-limit policy.
    with pytest.raises(PolicyError) as limited:
        await env.service.inspect(
            snap_old, "alpaka", "rosi", "partitions", now=EPOCH
        )
    assert limited.value.code == "rate_limited"


async def test_inspection_cursor_max_offset_cap_marks_incomplete(tmp_path):
    raw = base_v2_raw()
    raw["pagination"] = {
        "default": 1,
        "max": 1,
        "cursor-ttl-seconds": 600,
        "cursor-max-offset": 1,
    }
    snap = snapshot_for(raw)
    rows = partition_rows(("gpu-v100-int", "gpu-h100", "cpu-new"))
    transport = StubTransport(lambda target, request: result(rows))
    env = make_service(tmp_path, snapshot=snap, transport=transport)
    clock = FakeClock()
    first = await env.service.inspect(
        env.snapshot, "alpaka", "rosi", "partitions", now=clock.now()
    )
    assert len(first.rows) == 1
    assert first.next_cursor is not None
    assert first.incomplete is False
    second = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "partitions",
        cursor=first.next_cursor,
        now=clock.now(),
    )
    assert len(second.rows) == 1
    assert second.next_cursor is None
    assert second.incomplete is True
    assert second.cap_exceeded is True
    assert second.code == "cursor_max_offset_exceeded"
    payload = second.to_dict()
    assert payload["incomplete"] is True
    assert payload["code"] == "cursor_max_offset_exceeded"

    # Exact boundary: when the second page ends the result set there is no
    # cap violation and the page remains complete.
    raw_two = copy.deepcopy(raw)
    snap_two = snapshot_for(raw_two)
    two_rows = partition_rows(("gpu-v100-int", "gpu-h100"))
    env_two = make_service(
        tmp_path / "two",
        snapshot=snap_two,
        transport=StubTransport(lambda target, request: result(two_rows)),
    )
    first_two = await env_two.service.inspect(
        env_two.snapshot, "alpaka", "rosi", "partitions", now=clock.now()
    )
    assert first_two.next_cursor is not None
    second_two = await env_two.service.inspect(
        env_two.snapshot,
        "alpaka",
        "rosi",
        "partitions",
        cursor=first_two.next_cursor,
        now=clock.now(),
    )
    assert second_two.next_cursor is None
    assert second_two.incomplete is False
    assert "incomplete" not in second_two.to_dict()


async def test_derived_clean_environment_identity_exposed_in_inspect(tmp_path):
    raw = base_v2_raw()
    bench = raw["targets"]["rosi"]["queues"]["q-v100"]["environments"][
        "benchmark"
    ]
    bench.pop("clean-image", None)
    bench.pop("image-digest", None)
    bench.pop("host_key_sha256", None)
    snap = snapshot_for(raw)
    transport = StubTransport(
        lambda target, request: result(partition_rows())
        if request.kind in ("partitions", "discover_partitions")
        else result(association_rows())
    )
    env = make_service(tmp_path / "derived-inspect", snapshot=snap, transport=transport)
    clock = FakeClock()
    page = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "partitions",
        environment="benchmark",
        now=clock.now(),
    )
    assert page.unavailable is False
    row = rows_by_partition(page.rows)["gpu-v100-int"]
    identity = row["queue_metadata"]["q-v100"]["environments"]["benchmark"]
    assert identity["root_mode"] == "clean"
    assert identity["clean_source"] == "derived"
    assert identity["derived_source_revision"].startswith("sha256:")
    assert identity["deployment_digest"].startswith("sha256:")
    _assert_no_protected_fields(page.to_dict())


# ---------------------------------------------------------------------------
# two-queue clean target / multi-target inspection grants
# ---------------------------------------------------------------------------


def _v3b_multi_queue_raw():
    raw = base_v2_raw()
    target = raw["targets"]["rosi"]
    pin = "SHA256:" + "Q" * 43
    target["slurm"]["default-queue"] = "gpu-v100"
    target["environments"]["ubuntu2604"] = {
        "root_mode": "clean",
        "clean-image": CLEAN_IMAGE,
        "image-digest": IMAGE_DIGEST,
        "container_user": "ubuntu",
        "architecture": "x86_64",
    }

    def queue(name, cpus, gpus, memory):
        return {
            "partition": name,
            "account": "default",
            "qos": "qos_default",
            "default-environment": "ubuntu2604",
            "default-time": "00:10:00",
            "limits": {"time": "00:20:00", "nodes": 1},
            "node": {"cpus": cpus, "gpus": gpus, "memory": memory},
            "environments": {
                "ubuntu2604": {
                    "host_key_sha256": pin,
                    "nodes": 1,
                    "gpus-per-node": 1,
                    "cpus-per-node": 16,
                    "mem-per-node": "95000M",
                    "walltime": "00:10:00",
                }
            },
        }

    target["queues"] = {
        "gpu-h100": queue("gpu-h100", 192, 8, "2112000M"),
        "gpu-v100": queue("gpu-v100", 64, 4, "380000M"),
        "gpu-v100-int": queue("gpu-v100-int", 64, 4, "380000M"),
    }
    raw["clients"] = {
        "v3b": {
            "token": "tok-v3b",
            "access": {
                "rosi": {
                    "max-jobs": 2,
                    "queues": {
                        "gpu-h100": {
                            "environments": ["ubuntu2604"],
                            "max-jobs": 2,
                            "associations": True,
                        },
                        "gpu-v100": {
                            "environments": ["ubuntu2604"],
                            "max-jobs": 2,
                            "associations": True,
                        },
                    },
                }
            },
        },
        "v3b_int": {
            "token": "tok-v3b-int",
            "access": {
                "rosi": {
                    "max-jobs": 1,
                    "queues": {
                        "gpu-v100-int": {
                            "environments": ["ubuntu2604"],
                            "max-jobs": 1,
                            "associations": True,
                        }
                    },
                }
            },
        },
        "outsider": {"token": "tok-outsider", "access": {}},
    }
    other = copy.deepcopy(target)
    raw["targets"]["other"] = other
    return raw


def _v3b_partition_rows():
    return [
        node_record(
            "gpu-h100",
            node="gh001",
            cpus=192,
            memory_mib=2112000,
            gres="gpu:h100:8",
            gpus=[{"type": "h100", "count": 8}],
            gpu_count=8,
            partition_time_limit_minutes=2880,
        ),
        node_record(
            "gpu-v100",
            node="gv001",
            cpus=48,
            memory_mib=380000,
            gres="gpu:v100:4",
            gpus=[{"type": "v100", "count": 4}],
            gpu_count=4,
            partition_time_limit_minutes=2880,
        ),
        node_record(
            "gpu-v100-int",
            node="gv002",
            cpus=64,
            memory_mib=380000,
            gres="gpu:v100:4",
            gpus=[{"type": "v100", "count": 4}],
            gpu_count=4,
            partition_time_limit_minutes=600,
        ),
        node_record("hidden-part", node="secret01"),
    ]


def _v3b_assoc_rows():
    return [
        assoc_row(
            "default",
            partition="gpu-h100",
            qos="qos_default",
            default_qos="qos_default",
            user="widera",
        ),
        assoc_row(
            "default",
            partition="gpu-v100",
            qos="qos_default",
            default_qos="qos_default",
            user="widera",
        ),
        assoc_row(
            "default",
            partition="gpu-v100-int",
            qos="qos_default",
            default_qos="qos_default",
            user="widera",
        ),
        assoc_row(
            "default",
            partition="hidden-part",
            qos="qos_default",
            default_qos="qos_default",
            user="widera",
        ),
    ]


async def test_two_queue_multi_target_grants_union_no_cross_leak_and_associations(
    tmp_path,
):
    raw = _v3b_multi_queue_raw()
    snap = snapshot_for(raw)
    transport = StubTransport(
        lambda target, request: (
            result(_v3b_partition_rows())
            if request.kind in ("partitions", "discover_partitions")
            else result(_v3b_assoc_rows())
            if request.kind == "own_associations"
            else result()
        )
    )
    env = make_service(tmp_path, snapshot=snap, transport=transport)
    clock = FakeClock()

    page = await env.service.inspect(
        snap, "v3b", "rosi", "partitions", now=clock.now()
    )
    assert page.unavailable is False
    rows = rows_by_partition(page.rows)
    assert set(rows) == {"gpu-h100", "gpu-v100"}
    assert set(page.selection["queues"]) == {"gpu-h100", "gpu-v100"}
    for alias in ("gpu-h100", "gpu-v100"):
        meta = page.selection["queues"][alias]
        assert rows[alias]["queues"] == [alias]
        assert set(meta["environments"]) == {"ubuntu2604"}
        assert meta["default_environment"] == "ubuntu2604"
        assert meta["runnable"] is True
        assert meta["can_submit"] is True
        assert meta["can_associate"] is True
    dumped = json.dumps(page.to_dict(), sort_keys=True)
    for hidden in (
        "gpu-v100-int",
        "hidden-part",
        "secret01",
        "development",
        "q-v100",
        "q-h100",
    ):
        assert hidden not in dumped
    assert len(transport.calls) == 1
    assert transport.calls[0].request.kind == "partitions"
    _assert_no_protected_fields(page.to_dict())

    calls = len(transport.calls)
    discover = await env.service.inspect(
        snap, "v3b", "rosi", "discover_partitions", now=clock.now()
    )
    assert set(rows_by_partition(discover.rows)) == {"gpu-h100", "gpu-v100"}
    assert discover.selection["queues"] == page.selection["queues"]
    assert len(transport.calls) == calls + 1
    assert transport.calls[-1].request.kind == "discover_partitions"
    assert "gpu-v100-int" not in json.dumps(discover.to_dict(), sort_keys=True)
    assert "hidden-part" not in json.dumps(discover.to_dict(), sort_keys=True)

    inventory = await env.service.inventory(snap, "v3b", "rosi", now=clock.now())
    assert set(rows_by_partition(inventory.partitions)) == {
        "gpu-h100",
        "gpu-v100",
    }
    assert "gpu-v100-int" not in json.dumps(inventory.to_dict(), sort_keys=True)

    calls = len(transport.calls)
    for operation, kwargs in (
        ("partitions", {"queue": "gpu-v100-int"}),
        ("partitions", {"environment": "benchmark"}),
        ("discover_partitions", {"partition": "gpu-v100-int"}),
        ("discover_partitions", {"partition": "hidden-part"}),
        ("discover_partitions", {"environment": "development"}),
        ("own_associations", {"environment": "benchmark"}),
        ("own_associations", {"partition": "gpu-v100-int"}),
    ):
        with pytest.raises(PolicyError) as exc:
            await env.service.inspect(
                snap, "v3b", "rosi", operation, now=clock.now(), **kwargs
            )
        assert exc.value.code == "not_found", (operation, kwargs)
    assert len(transport.calls) == calls

    for operation in ("discover_partitions", "own_associations"):
        with pytest.raises(PolicyError) as exc:
            await env.service.inspect(
                snap,
                "v3b",
                "rosi",
                operation,
                queue="gpu-h100",
                now=clock.now(),
            )
        assert exc.value.code == "invalid_request"
    assert len(transport.calls) == calls

    assoc = await env.service.inspect(
        snap, "v3b", "rosi", "own_associations", now=clock.now()
    )
    assert {row["partition"] for row in assoc.rows} == {
        "gpu-h100",
        "gpu-v100",
    }
    assert set(assoc.selection["queues"]) == {"gpu-h100", "gpu-v100"}
    assoc_dump = json.dumps(assoc.to_dict(), sort_keys=True)
    for hidden in ("gpu-v100-int", "hidden-part", "secret01"):
        assert hidden not in assoc_dump
    _assert_no_protected_fields(assoc.to_dict())

    calls = len(transport.calls)
    assoc_h100 = await env.service.inspect(
        snap,
        "v3b",
        "rosi",
        "own_associations",
        partition="gpu-h100",
        now=clock.now(),
    )
    assert {row["partition"] for row in assoc_h100.rows} == {"gpu-h100"}
    assert transport.calls[-1].request.filters.partition == "gpu-h100"
    assert len(transport.calls) == calls + 1

    # A principal granted only the third queue sees only that queue and row.
    int_page = await env.service.inspect(
        snap, "v3b_int", "rosi", "partitions", now=clock.now()
    )
    assert set(rows_by_partition(int_page.rows)) == {"gpu-v100-int"}
    assert set(int_page.selection["queues"]) == {"gpu-v100-int"}
    int_dump = json.dumps(int_page.to_dict(), sort_keys=True)
    assert "gpu-h100" not in int_dump
    assert '"gpu-v100"' not in int_dump
    int_assoc = await env.service.inspect(
        snap, "v3b_int", "rosi", "own_associations", now=clock.now()
    )
    assert {row["partition"] for row in int_assoc.rows} == {"gpu-v100-int"}

    # An ungranted target and unknown principal are hidden before any RPC.
    calls = len(transport.calls)
    with pytest.raises(PolicyError) as hidden_target:
        await env.service.inspect(
            snap, "v3b", "other", "partitions", now=clock.now()
        )
    assert hidden_target.value.code == "not_found"
    with pytest.raises(PolicyError) as hidden_principal:
        await env.service.inspect(
            snap, "outsider", "rosi", "partitions", now=clock.now()
        )
    assert hidden_principal.value.code == "not_found"
    assert len(transport.calls) == calls


# ---------------------------------------------------------------------------
# B1: closed queue-scoped per-node inspection
# ---------------------------------------------------------------------------


def _raw_with_nodes():
    raw = base_v2_raw()
    raw["targets"]["rosi"]["slurm"]["inspect"]["operations"].append("nodes")
    return raw


async def test_nodes_operation_default_enabled_when_operations_omitted(tmp_path):
    raw = base_v2_raw()
    del raw["targets"]["rosi"]["slurm"]["inspect"]["operations"]
    snap = snapshot_for(raw)
    caps = snap.capabilities("alpaka", "rosi")
    assert "nodes" in caps.inspect_operations
    clock = FakeClock()
    transport = StubTransport(
        lambda target, request: result([nodes_row("gpu-v100-int", "n1")])
    )
    env = make_service(
        tmp_path / "default-enabled",
        snapshot=snap,
        transport=transport,
    )
    page = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "nodes",
        queue="q-v100",
        now=clock.now(),
    )
    assert page.unavailable is False
    assert [row["node"] for row in page.rows] == ["n1"]


async def test_old_helper_without_nodes_fails_nodes_only(tmp_path):
    raw = _raw_with_nodes()
    snap = snapshot_for(raw)
    clock = FakeClock()

    class OldHelperTransport(StubTransport):
        def capabilities(self, target):
            return {
                "available": True,
                "stdout_stderr_separated": True,
                "operations": ["INSPECT"],
                "inspect_kinds": ["partitions"],
                "parser_versions": {"sinfo": "sinfo-delimited-v2"},
            }

        async def inspect(self, target, request):
            self.calls.append(SimpleNamespace(target=target, request=request))
            return result([], parser_version="sinfo-delimited-v2")

    transport = OldHelperTransport()
    env = make_service(
        tmp_path / "old-helper",
        snapshot=snap,
        transport=transport,
    )
    denied = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "nodes",
        queue="q-v100",
        now=clock.now(),
    )
    assert denied.unavailable is True
    assert denied.rows == ()
    assert transport.calls == []
    allowed = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "partitions",
        queue="q-v100",
        now=clock.now(),
    )
    assert allowed.unavailable is False
    assert transport.calls


async def test_nodes_operation_requires_target_enable_and_authorized_queue(
    tmp_path,
):
    clock = FakeClock()
    # Default v2 config does not enable nodes: target inspection is closed.
    snap_default = snapshot_for()
    transport_default = StubTransport(
        lambda target, request: result([nodes_row("gpu-v100-int", "n1")])
    )
    env_default = make_service(
        tmp_path / "default",
        snapshot=snap_default,
        transport=transport_default,
    )
    with pytest.raises(PolicyError) as disabled:
        await env_default.service.inspect(
            env_default.snapshot,
            "alpaka",
            "rosi",
            "nodes",
            queue="q-v100",
            now=clock.now(),
        )
    assert disabled.value.code == "operation_denied"
    assert transport_default.calls == []

    raw = _raw_with_nodes()
    snap = snapshot_for(raw)
    rows = [
        nodes_row(
            "gpu-v100-int",
            "n2",
            state="mixed",
            state_flags=["drain"],
            unavailable=True,
            reason="Incorrect node config",
            gres="(null)",
        ),
        nodes_row("gpu-v100-int", "n1", reason=None),
        # Decoys from a hidden partition and another queue's partition.
        nodes_row("hidden-part", "secret01", reason="secret reason"),
        nodes_row("gpu-h100", "gh001", reason="other queue reason"),
    ]
    transport = StubTransport(lambda target, request: result(rows))
    env = make_service(tmp_path / "enabled", snapshot=snap, transport=transport)
    page = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "nodes",
        queue="q-v100",
        now=clock.now(),
    )
    assert page.unavailable is False
    assert page.operation == "nodes"
    assert page.stale is False
    assert [row["node"] for row in page.rows] == ["n1", "n2"]
    assert all(row["partition"] == "gpu-v100-int" for row in page.rows)
    assert all(row["queues"] == ["q-v100"] for row in page.rows)
    first = page.rows[0]
    assert first["reason"] is None
    assert first["state"] == "idle"
    second = page.rows[1]
    assert second["reason"] == "Incorrect node config"
    assert second["state"] == "mixed"
    assert second["state_flags"] == ["drain"]
    assert second["unavailable"] is True
    assert second["gres"] == ""
    assert set(page.selection["queues"]) == {"q-v100"}
    call = transport.calls[0]
    assert call.request.kind == "nodes"
    assert call.request.filters.partition == "gpu-v100-int"
    assert call.request.filters.queue == "q-v100"
    assert call.request.filters.cluster is None
    dumped = json.dumps(page.to_dict(), sort_keys=True)
    for hidden in ("hidden-part", "secret01", "gpu-h100", "gh001", "other queue reason"):
        assert hidden not in dumped

    # Explicit queue selector is mandatory and must be caller-authorized.
    calls = len(transport.calls)
    with pytest.raises(PolicyError) as missing_queue:
        await env.service.inspect(
            env.snapshot, "alpaka", "rosi", "nodes", now=clock.now()
        )
    assert missing_queue.value.code == "invalid_request"
    for principal, queue in (
        ("restricted", "q-h100"),
        ("restricted", "no-such-queue"),
        ("cpuonly", "q-v100"),
    ):
        with pytest.raises(PolicyError) as hidden:
            await env.service.inspect(
                env.snapshot,
                principal,
                "rosi",
                "nodes",
                queue=queue,
                now=clock.now(),
            )
        assert hidden.value.code == "not_found"
    assert len(transport.calls) == calls


async def test_nodes_rejects_filter_combination_and_fails_closed_on_rows(
    tmp_path,
):
    raw = _raw_with_nodes()
    snap = snapshot_for(raw)
    clock = FakeClock()
    valid = nodes_row("gpu-v100-int", "n1")
    invalid_records = (
        [valid, {**nodes_row("gpu-v100-int", "n2"), "extra": 1}],
        [{k: v for k, v in valid.items() if k != "reason"}],
        [valid, nodes_row("gpu-v100-int", "n2", reason="bad|reason")],
        [valid, nodes_row("gpu-v100-int", "n2", reason="R" * 129)],
        [valid, nodes_row("gpu-v100-int", "n2", reason="bad\treason")],
        [valid, nodes_row("gpu-v100-int", "n2", reason="bad\u202ereason")],
        [valid, nodes_row("gpu-v100-int", "n2", reason="bad\u009breason")],
        [valid, nodes_row("gpu-v100-int", "n2", reason="bad;reason")],
        [valid, nodes_row("gpu-v100-int", "n1", state="mixed")],
        [valid, dict(valid)],
        [valid, nodes_row("gpu-v100-int", "n2", gpu_count=1)],
    )
    for index, records in enumerate(invalid_records):
        env = make_service(
            tmp_path / f"invalid-{index}",
            snapshot=snap,
            transport=StubTransport(lambda t, r, records=records: result(records)),
        )
        page = await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "nodes",
            queue="q-v100",
            now=clock.now(),
        )
        assert page.unavailable is True, (index, page)
        assert page.rows == ()
        assert page.next_cursor is None

    # Gateway null-normalizes the four documented reason tokens.
    normalized = [
        nodes_row("gpu-v100-int", f"n{index}", reason=token)
        for index, token in enumerate(("", "none", "(null)", "n/a"), 1)
    ]
    env = make_service(
        tmp_path / "normalize",
        snapshot=snap,
        transport=StubTransport(lambda t, r: result(normalized)),
    )
    page = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "nodes",
        queue="q-v100",
        now=clock.now(),
    )
    assert page.unavailable is False
    assert [row["reason"] for row in page.rows] == [None, None, None, None]

    # Filter combinations are rejected locally.
    for kwargs in (
        {"partition": "gpu-v100-int"},
        {"job_id": "job-1"},
    ):
        with pytest.raises(PolicyError) as bad_filter:
            await env.service.inspect(
                env.snapshot,
                "alpaka",
                "rosi",
                "nodes",
                queue="q-v100",
                now=clock.now(),
                **kwargs,
            )
        assert bad_filter.value.code == "invalid_request"


async def test_nodes_advertised_kind_and_parser_mismatch_fail_closed(tmp_path):
    raw = _raw_with_nodes()
    snap = snapshot_for(raw)
    clock = FakeClock()
    row = nodes_row("gpu-v100-int", "n1")
    cases = (
        # Old helper advertised no nodes kind.
        {
            "available": True,
            "stdout_stderr_separated": True,
            "operations": ["INSPECT"],
            "inspect_kinds": ["partitions"],
            "parser_versions": {"sinfo": "sinfo-delimited-v2"},
        },
        # Kind advertised but parser key missing.
        {
            "available": True,
            "stdout_stderr_separated": True,
            "operations": ["INSPECT"],
            "inspect_kinds": ["nodes"],
            "parser_versions": {"sinfo": "sinfo-delimited-v2"},
        },
        # Wrong parser identity for the nodes parser key.
        {
            "available": True,
            "stdout_stderr_separated": True,
            "operations": ["INSPECT"],
            "inspect_kinds": ["nodes"],
            "parser_versions": {"nodes": "nodes-delimited-v0"},
        },
    )

    for index, caps in enumerate(cases):
        class CapsTransport(StubTransport):
            def __init__(self, caps):
                super().__init__(lambda t, r: result([row]))
                self.caps = caps

            def capabilities(self, target):
                return self.caps

        transport = CapsTransport(caps)
        env = make_service(
            tmp_path / f"caps-{index}",
            snapshot=snap,
            transport=transport,
        )
        page = await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "nodes",
            queue="q-v100",
            now=clock.now(),
        )
        assert page.unavailable is True, (index, page)
        assert page.rows == ()

    class GoodCapsTransport(StubTransport):
        def capabilities(self, target):
            return {
                "available": True,
                "stdout_stderr_separated": True,
                "operations": ["INSPECT"],
                "inspect_kinds": ["nodes"],
                "parser_versions": {"nodes": "nodes-delimited-v1"},
            }

        async def inspect(self, target, request):
            self.calls.append(SimpleNamespace(target=target, request=request))
            return result([row], parser_version="nodes-delimited-v1")

    good = GoodCapsTransport()
    env = make_service(
        tmp_path / "caps-good",
        snapshot=snap,
        transport=good,
    )
    allowed = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "nodes",
        queue="q-v100",
        now=clock.now(),
    )
    assert allowed.unavailable is False
    assert [r["node"] for r in allowed.rows] == ["n1"]


async def test_nodes_pagination_is_bounded_and_ordered(tmp_path):
    raw = _raw_with_nodes()
    raw["pagination"] = {
        "default": 1,
        "max": 1,
        "cursor-ttl-seconds": 600,
        "cursor-max-offset": 10,
    }
    snap = snapshot_for(raw)
    rows = [
        nodes_row("gpu-v100-int", "n3"),
        nodes_row("gpu-v100-int", "n1"),
        nodes_row("gpu-v100-int", "n2"),
    ]
    env = make_service(
        tmp_path,
        snapshot=snap,
        transport=StubTransport(lambda t, r: result(rows)),
    )
    clock = FakeClock()
    first = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "nodes",
        queue="q-v100",
        now=clock.now(),
    )
    assert [row["node"] for row in first.rows] == ["n1"]
    assert first.next_cursor is not None
    second = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "nodes",
        queue="q-v100",
        cursor=first.next_cursor,
        now=clock.now(),
    )
    assert [row["node"] for row in second.rows] == ["n2"]
    assert second.next_cursor is not None
    third = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "nodes",
        queue="q-v100",
        cursor=second.next_cursor,
        now=clock.now(),
    )
    assert [row["node"] for row in third.rows] == ["n3"]
    assert third.next_cursor is None


# ---------------------------------------------------------------------------
# C1: explicit owned-job sacct node-failure fields (optional projection)
# ---------------------------------------------------------------------------


async def test_accounting_optional_node_failure_fields_project_and_old_rows_validate(
    tmp_path,
):
    snap = snapshot_for()
    rec = make_job_record(
        "alpaka",
        request_id="acct-new-fields",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="640",
    )
    store = MemoryStore([rec])
    new_row = managed_accounting(
        rec,
        scheduler_id="640",
        comment="computemcp-" + "0" * 20,
        node_list="gpu[01-02,06]",
        timed_out=True,
        derived_exit_code="1:15",
        reason="NodeFailure",
    )
    transport = StubTransport(
        lambda target, request: result(
            [new_row], sacct_field_variant="timed_out"
        )
    )
    env = make_service(
        tmp_path / "new-fields",
        snapshot=snap,
        transport=transport,
        store=store,
    )
    clock = FakeClock()
    page = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "accounting",
        job_id=rec.job_id,
        now=clock.now(),
    )
    assert page.unavailable is False
    row = page.rows[0]
    assert row["node_list"] == "gpu[01-02,06]"
    assert row["timed_out"] is True
    assert row["derived_exit_code"] == "1:15"
    assert row["reason"] == "NodeFailure"

    # Old 13-field records omitting the four optional keys still validate and
    # keep the old projected shape.
    legacy_row = managed_accounting(rec, scheduler_id="640")
    for key in ("node_list", "timed_out", "derived_exit_code", "reason"):
        legacy_row.pop(key)
    legacy_transport = StubTransport(
        lambda target, request: result(
            [legacy_row], sacct_field_variant="base"
        )
    )
    legacy_env = make_service(
        tmp_path / "legacy-fields",
        snapshot=snap,
        transport=legacy_transport,
        store=store,
    )
    legacy = await legacy_env.service.inspect(
        legacy_env.snapshot,
        "alpaka",
        "rosi",
        "accounting",
        job_id=rec.job_id,
        now=clock.now(),
    )
    assert legacy.unavailable is False
    legacy_page_row = legacy.rows[0]
    assert not any(
        key in legacy_page_row
        for key in ("node_list", "timed_out", "derived_exit_code", "reason")
    )

    # Null normalizations and explicit false/empty values round-trip.
    null_row = managed_accounting(
        rec,
        scheduler_id="640",
        node_list="(null)",
        timed_out=None,
        derived_exit_code="",
        reason="n/a",
    )
    null_transport = StubTransport(
        lambda target, request: result([null_row], sacct_field_variant="timed_out")
    )
    null_env = make_service(
        tmp_path / "null-fields",
        snapshot=snap,
        transport=null_transport,
        store=store,
    )
    nulls = await null_env.service.inspect(
        null_env.snapshot,
        "alpaka",
        "rosi",
        "accounting",
        job_id=rec.job_id,
        now=clock.now(),
    )
    assert nulls.unavailable is False
    assert nulls.rows[0]["node_list"] is None
    assert nulls.rows[0]["timed_out"] is None
    assert nulls.rows[0]["derived_exit_code"] is None
    assert nulls.rows[0]["reason"] is None


async def test_accounting_advertised_field_variants_validate_and_reject_mismatch(
    tmp_path,
):
    snap = snapshot_for()
    rec = make_job_record(
        "alpaka",
        request_id="acct-variants",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="644",
    )
    store = MemoryStore([rec])
    clock = FakeClock()

    base_row = managed_accounting(rec, scheduler_id="644")
    base_row.pop("timed_out")
    base_transport = StubTransport(
        lambda target, request: result(
            [base_row], sacct_field_variant="base"
        )
    )
    base_env = make_service(
        tmp_path / "base-variant",
        snapshot=snap,
        transport=base_transport,
        store=store,
    )
    base_page = await base_env.service.inspect(
        base_env.snapshot,
        "alpaka",
        "rosi",
        "accounting",
        job_id=rec.job_id,
        now=clock.now(),
    )
    assert base_page.unavailable is False
    assert "timed_out" not in base_page.rows[0]
    assert base_page.rows[0]["node_list"] == "gpu-v100-int-n1"

    timed_row = managed_accounting(rec, scheduler_id="644", timed_out=True)
    timed_transport = StubTransport(
        lambda target, request: result(
            [timed_row], sacct_field_variant="timed_out"
        )
    )
    timed_env = make_service(
        tmp_path / "timed-variant",
        snapshot=snap,
        transport=timed_transport,
        store=store,
    )
    timed_page = await timed_env.service.inspect(
        timed_env.snapshot,
        "alpaka",
        "rosi",
        "accounting",
        job_id=rec.job_id,
        now=clock.now(),
    )
    assert timed_page.unavailable is False
    assert timed_page.rows[0]["timed_out"] is True

    # A timed_out advertisement with a row missing timed_out fails closed.
    missing_timed_row = managed_accounting(rec, scheduler_id="644")
    missing_timed_row.pop("timed_out")
    missing_transport = StubTransport(
        lambda target, request: result(
            [missing_timed_row], sacct_field_variant="timed_out"
        )
    )
    missing_env = make_service(
        tmp_path / "missing-timed-out",
        snapshot=snap,
        transport=missing_transport,
        store=store,
    )
    missing_page = await missing_env.service.inspect(
        missing_env.snapshot,
        "alpaka",
        "rosi",
        "accounting",
        job_id=rec.job_id,
        now=clock.now(),
    )
    assert missing_page.unavailable is True
    assert missing_page.code == "accounting_unavailable"
    assert missing_page.rows == ()

    # Missing variant, unknown variants and a base advert carrying timed_out
    # fail closed.
    for index, (variant, row) in enumerate(
        (
            (None, base_row),
            ("bogus", timed_row),
            (12, timed_row),
            ("base", timed_row),
        )
    ):
        transport = StubTransport(
            lambda target, request, variant=variant, row=row: result(
                [row], sacct_field_variant=variant
            )
        )
        env = make_service(
            tmp_path / f"bad-variant-{index}",
            snapshot=snap,
            transport=transport,
            store=store,
        )
        page = await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "accounting",
            job_id=rec.job_id,
            now=clock.now(),
        )
        assert page.unavailable is True
        assert page.code == "accounting_unavailable"
        assert page.rows == ()


@pytest.mark.parametrize(
    "overrides",
    [
        {"node_list": "gpu["},
        {"node_list": ",".join(["n"] * 300)},
        {"node_list": "gpu[1-257]"},
        {"node_list": "rack[1-2]node[1-200]"},
        {"node_list": "gpu[1-2]\x1b"},
        {"timed_out": "1"},
        {"timed_out": 1},
        {"timed_out": "(null)"},
        {"derived_exit_code": "1"},
        {"derived_exit_code": "a:b"},
        {"derived_exit_code": 5},
        {"derived_exit_code": "(null)"},
        {"reason": "r" * 129},
        {"reason": "bad|reason"},
        {"reason": "bad\u202ereason"},
        {"unexpected_key": "value"},
    ],
)
async def test_accounting_new_field_validation_fails_closed(tmp_path, overrides):
    snap = snapshot_for()
    rec = make_job_record(
        "alpaka",
        request_id="acct-invalid-" + next(iter(overrides)),
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="641",
    )
    row = managed_accounting(rec, scheduler_id="641", **overrides)
    transport = StubTransport(
        lambda target, request: result(
            [row], sacct_field_variant="timed_out"
        )
    )
    env = make_service(
        tmp_path / ("invalid-" + next(iter(overrides))),
        snapshot=snap,
        transport=transport,
        store=MemoryStore([rec]),
    )
    clock = FakeClock()
    page = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "accounting",
        job_id=rec.job_id,
        now=clock.now(),
    )
    assert page.unavailable is True
    assert page.code == "accounting_unavailable"
    assert page.rows == ()


async def test_accounting_rejects_cross_user_rows(tmp_path):
    snap = snapshot_for()
    rec = make_job_record(
        "alpaka",
        request_id="acct-cross-user",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="642",
    )
    foreign = managed_accounting(
        rec,
        scheduler_id="642",
        user="other-user",
        node_list="gpu[01-02]",
        timed_out=True,
        derived_exit_code="1:15",
        reason="NodeFailure",
    )
    transport = StubTransport(
        lambda target, request: result(
            [foreign], sacct_field_variant="timed_out"
        )
    )
    env = make_service(
        tmp_path / "cross-user",
        snapshot=snap,
        transport=transport,
        store=MemoryStore([rec]),
    )
    clock = FakeClock()
    page = await env.service.inspect(
        env.snapshot,
        "alpaka",
        "rosi",
        "accounting",
        job_id=rec.job_id,
        now=clock.now(),
    )
    assert page.unavailable is True
    assert page.code == "accounting_unavailable"
    assert page.rows == ()


def _nodelist_of_bytes(total, groups=32):
    base = total - (groups - 1)
    length, extra = divmod(base, groups)
    names = []
    for index in range(groups):
        prefix = "n%02d" % index
        name_length = length + (1 if index < extra else 0)
        assert name_length >= len(prefix)
        names.append(prefix + "0" * (name_length - len(prefix)))
    value = ",".join(names)
    assert len(value.encode("utf-8")) == total
    return value


async def test_accounting_nodelist_byte_and_expansion_boundaries(tmp_path):
    snap = snapshot_for()
    rec = make_job_record(
        "alpaka",
        request_id="acct-nodelist-boundaries",
        queue="q-v100",
        partition="gpu-v100-int",
        environment="development",
        sid="643",
    )
    clock = FakeClock()
    exact_512 = _nodelist_of_bytes(512)
    for index, node_list in enumerate(
        (exact_512, "gpu[1-256]", "rack[1-2]node[1-128]")
    ):
        row = managed_accounting(
            rec,
            scheduler_id="643",
            node_list=node_list,
        )
        transport = StubTransport(
            lambda target, request, row=row: result(
                [row], sacct_field_variant="timed_out"
            )
        )
        env = make_service(
            tmp_path / f"valid-boundary-{index}",
            snapshot=snap,
            transport=transport,
            store=MemoryStore([rec]),
        )
        page = await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "accounting",
            job_id=rec.job_id,
            now=clock.now(),
        )
        assert page.unavailable is False
        assert page.rows[0]["node_list"] == node_list

    exact_513 = _nodelist_of_bytes(513)
    for index, node_list in enumerate(
        (exact_513, "gpu[1-257]", "rack[1-2]node[1-200]")
    ):
        row = managed_accounting(
            rec,
            scheduler_id="643",
            node_list=node_list,
        )
        transport = StubTransport(
            lambda target, request, row=row: result(
                [row], sacct_field_variant="timed_out"
            )
        )
        env = make_service(
            tmp_path / f"invalid-boundary-{index}",
            snapshot=snap,
            transport=transport,
            store=MemoryStore([rec]),
        )
        page = await env.service.inspect(
            env.snapshot,
            "alpaka",
            "rosi",
            "accounting",
            job_id=rec.job_id,
            now=clock.now(),
        )
        assert page.unavailable is True
        assert page.code == "accounting_unavailable"
        assert page.rows == ()
