# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Concurrency tests for quota reservation.

The last-slot race is driven through the real :class:`JobManager` with a fake
scheduler whose ``submit`` parks on a two-party barrier.  If the quota logic
let a second submission through, the barrier would see three parties and break,
so a single submission is the observable proof that reservation happens before
``sbatch``.
"""

from __future__ import annotations

import asyncio
import copy
import json
import multiprocessing
import os
import threading
import time
from pathlib import Path

import pytest

from compute_mcp import jobs
from compute_mcp.config import parse_config
from compute_mcp.jobs import (
    Admission,
    JobManager,
    JobRecord,
    JobRequest,
    JobStore,
    QuotaManager,
    QuotaExceeded,
    RateLimiter,
)
from compute_mcp.slurm_policy import PlanInput, resolve_effective_plan

PIN = "SHA256:" + "A" * 43


# ---------------------------------------------------------------------------
# Managed policy snapshots and cross-process file helpers
# ---------------------------------------------------------------------------


def base_managed_raw(*, alias: bool = False) -> dict:
    """Synthetic managed GPU target(s) sharing one ``site`` resource pool."""

    def make_target(queue: str, partition: str) -> dict:
        return {
            "transport": "tunnel",
            "ssh_targets": ["site"],
            "user": "agent",
            "container_user": "ubuntu",
            "client_key": "/tmp/does-not-exist-key",
            "cluster_id": "cluster-1",
            "bundle": {"source": "computemcp-container"},
            "container": {
                "runtime": "apptainer",
                "storage-root": "/scratch/agent/computemcp",
                "image": "docker://ubuntu:24.04",
                "gpus": ["nvidia"],
                "build-location": "login",
            },
            "node": {"cpus": 96, "gpus": 4, "memory": "256000M"},
            "allocation": {
                "single-node": "gpu-proportional",
                "multi-node": "full",
                "max-nodes": 2,
            },
            "slurm": {
                "resource-pool": "site",
                "default-queue": queue,
                "shared-queue": queue,
                "sbatch": {
                    "ntasks-per-node": 1,
                    "mapping": {
                        "nodes": "nodes",
                        "gpus-per-node": "gres",
                        "cpus-per-node": "cpus-per-task",
                        "memory-per-node": "mem",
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
            "queues": {
                queue: {
                    "partition": partition,
                    "account": "proj",
                    "qos": "normal" if partition == "gpu" else "debug",
                    "default-environment": "dev",
                    "limits": {
                        "nodes": 2 if queue != "short" else 1,
                        "gpus-per-node": 4 if queue != "short" else 1,
                        "cpus-per-node": 96 if queue != "short" else 24,
                        "mem-per-node": "256000M" if queue != "short" else "64000M",
                        "time": "08:00:00" if queue != "short" else "00:30:00",
                    },
                    "default-time": "01:00:00" if queue != "short" else "00:10:00",
                    "environments": {
                        "dev": {
                            "architecture": "x86_64",
                            "root_mode": "fakeroot",
                            "host_key_sha256": PIN,
                            "gpus-per-node": 1,
                            "walltime": (
                                "01:00:00" if queue != "short" else "00:10:00"
                            ),
                        }
                    },
                }
            },
        }

    targets = {}
    # One target with both shared profile queues.
    targets["rosi"] = {
        "transport": "tunnel",
        "ssh_targets": ["site"],
        "user": "agent",
        "container_user": "ubuntu",
        "client_key": "/tmp/does-not-exist-key",
        "cluster_id": "cluster-1",
        "bundle": {"source": "computemcp-container"},
        "container": {
            "runtime": "apptainer",
            "storage-root": "/scratch/agent/computemcp",
            "image": "docker://ubuntu:24.04",
            "gpus": ["nvidia"],
            "build-location": "login",
        },
        "node": {"cpus": 96, "gpus": 4, "memory": "256000M"},
        "allocation": {
            "single-node": "gpu-proportional",
            "multi-node": "full",
            "max-nodes": 2,
        },
        "slurm": {
            "resource-pool": "site",
            "default-queue": "short",
            "shared-queue": "short",
            "sbatch": {
                "ntasks-per-node": 1,
                "mapping": {
                    "nodes": "nodes",
                    "gpus-per-node": "gres",
                    "cpus-per-node": "cpus-per-task",
                    "memory-per-node": "mem",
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
        "queues": {
            "short": {
                "partition": "gpu-debug",
                "account": "proj",
                "qos": "debug",
                "default-environment": "dev",
                "limits": {
                    "nodes": 1,
                    "gpus-per-node": 1,
                    "cpus-per-node": 24,
                    "mem-per-node": "64000M",
                    "time": "00:30:00",
                },
                "default-time": "00:10:00",
                "environments": {
                    "dev": {
                        "architecture": "x86_64",
                        "root_mode": "fakeroot",
                        "host_key_sha256": PIN,
                        "gpus-per-node": 1,
                        "walltime": "00:10:00",
                    }
                },
            },
            "long": {
                "partition": "gpu",
                "account": "proj",
                "qos": "normal",
                "default-environment": "dev",
                "limits": {
                    "nodes": 2,
                    "gpus-per-node": 4,
                    "cpus-per-node": 96,
                    "mem-per-node": "256000M",
                    "time": "08:00:00",
                },
                "default-time": "01:00:00",
                "environments": {
                    "dev": {
                        "architecture": "x86_64",
                        "root_mode": "fakeroot",
                        "host_key_sha256": PIN,
                        "gpus-per-node": 1,
                        "walltime": "01:00:00",
                    }
                },
            },
        },
    }
    clients = {
        "A": {
            "token": "token-a",
            "access": {
                "rosi": {
                    "max-jobs": 2,
                    "shared-create": True,
                    "queues": {
                        "short": {
                            "environments": ["dev"],
                            "max-jobs": 5,
                            "shared-use": True,
                        },
                        "long": {
                            "environments": ["dev"],
                            "max-jobs": 5,
                        },
                    },
                }
            },
            "resource_limits": {
                "site": {"max-active-jobs": 2, "max-total-gpus": 8}
            },
        },
        "B": {
            "token": "token-b",
            "access": {
                "rosi": {
                    "max-jobs": 1,
                    "queues": {
                        "short": {
                            "environments": ["dev"],
                            "max-jobs": 1,
                        }
                    },
                }
            },
        },
    }
    if alias:
        targets["rosi-alt"] = make_target("altq", "gpu")
        clients["A"]["access"]["rosi-alt"] = {
            "max-jobs": 2,
            "shared-create": True,
            "queues": {
                "altq": {
                    "environments": ["dev"],
                    "max-jobs": 5,
                    "shared-use": True,
                }
            },
        }
        clients["B"]["access"]["rosi-alt"] = {
            "max-jobs": 1,
            "queues": {
                "altq": {
                    "environments": ["dev"],
                    "max-jobs": 1,
                }
            },
        }
    return {
        "config-version": 2,
        "clients": clients,
        "resource_pools": {
            "site": {
                "max-active-jobs": 8,
                "max-total-nodes": 8,
                "max-total-gpus": 32,
                "max-total-cpus": 768,
                "max-total-memory": "2048000M",
                "max-submissions-per-minute": 1000,
                "max-inspections-per-minute": 1000,
                "max-tests-per-minute": 1000,
            }
        },
        "targets": targets,
    }


def snapshot_for(raw: dict | None = None, *, alias: bool = False):
    cfg = parse_config(raw if raw is not None else base_managed_raw(alias=alias))
    assert cfg.policy_snapshot is not None
    return cfg, cfg.policy_snapshot


def plan_for(
    snapshot,
    principal: str,
    target: str,
    *,
    queue: str | None = None,
    kind: str = "private",
    request_id: str = "req",
    mode: str | None = None,
    overrides: dict | None = None,
    walltime: str | None = None,
):
    if mode is None:
        mode = "shared_create" if kind == "shared" else "submit"
    return resolve_effective_plan(
        snapshot,
        PlanInput(
            principal=principal,
            target=target,
            kind=kind,
            queue=queue,
            walltime=walltime,
            overrides=overrides or {},
            request_id=request_id,
        ),
        mode=mode,
    )


def _scheduler_id(reference):
    if isinstance(reference, JobRecord):
        return reference.slurm_job_id
    return str(reference)


class ManagedScheduler:
    """Thread-safe in-memory scheduler for managed submissions."""

    def __init__(self) -> None:
        self._next = 1000
        self.tokens: dict[str, str] = {}
        self.states: dict[str, str] = {}
        self.submit_calls = 0
        self.cancel_calls = 0
        self.query_calls = 0

    def submit(self, record: JobRecord) -> str:
        self.submit_calls += 1
        self._next += 1
        slurm_id = str(self._next)
        self.tokens[record.correlation_token] = slurm_id
        self.states[slurm_id] = "PENDING"
        return slurm_id

    def query(self, record_or_slurm_job_id) -> str | None:
        self.query_calls += 1
        return self.states.get(_scheduler_id(record_or_slurm_job_id))

    def cancel(self, record_or_slurm_job_id) -> None:
        self.cancel_calls += 1
        self.states[_scheduler_id(record_or_slurm_job_id)] = "CANCELLED"

    def find_by_token(self, token: str) -> str | None:
        return self.tokens.get(token)


def managed_manager(root, snapshot, scheduler=None):
    scheduler = scheduler or ManagedScheduler()
    store = JobStore(root)
    quota = QuotaManager({}, default_limit=100)
    manager = JobManager(store, scheduler, quota)
    return manager, scheduler, store, quota


class FileBarrier:
    """Cross-process barrier using plain marker files (no sleeps for ordering)."""

    def __init__(self, path: Path, parties: int) -> None:
        self.path = Path(path)
        self.parties = int(parties)
        self.path.mkdir(parents=True, exist_ok=True)

    def arrive(self, label: str) -> None:
        marker = self.path / f"arrive-{label}-{os.getpid()}.flag"
        marker.write_text("1", encoding="utf-8")
        deadline = time.monotonic() + 20.0
        while True:
            arrived = list(self.path.glob("arrive-*.flag"))
            if len(arrived) >= self.parties:
                return
            if time.monotonic() > deadline:
                raise TimeoutError("file barrier timed out")
            time.sleep(0.002)


def wait_for_file(path: Path, *, timeout: float = 20.0) -> None:
    deadline = time.monotonic() + timeout
    while not Path(path).exists():
        if time.monotonic() > deadline:
            raise TimeoutError(f"timed out waiting for {path}")
        time.sleep(0.002)


def _write_json(path: Path, payload: dict) -> None:
    tmp = path.with_name(path.name + f".tmp-{os.getpid()}")
    tmp.write_text(json.dumps(payload, sort_keys=True), encoding="utf-8")
    os.replace(tmp, path)


class FileScheduler:
    """Scheduler whose accepted submissions are appended to a shared log file."""

    def __init__(self, log_path: str | None) -> None:
        self.log_path = Path(log_path) if log_path else None
        self.submit_calls = 0
        self._next = 1000

    def submit(self, record: JobRecord) -> str:
        self.submit_calls += 1
        self._next += 1
        slurm_id = str(self._next)
        if self.log_path is not None:
            line = json.dumps(
                {
                    "slurm_job_id": slurm_id,
                    "token": record.correlation_token,
                    "job_id": record.job_id,
                    "pid": os.getpid(),
                },
                sort_keys=True,
            )
            fd = os.open(self.log_path, os.O_CREAT | os.O_APPEND | os.O_WRONLY, 0o600)
            try:
                os.write(fd, (line + "\n").encode("utf-8"))
            finally:
                os.close(fd)
        return slurm_id

    def query(self, record_or_slurm_job_id) -> str | None:
        return "PENDING"

    def cancel(self, record_or_slurm_job_id) -> None:
        return None

    def find_by_token(self, token: str) -> str | None:
        return None


def _pool_race_worker(
    state_root: str,
    raw: dict,
    principal: str,
    target: str,
    queue: str,
    request_id: str,
    log_path: str,
    barrier_dir: str,
    result_path: str,
) -> None:
    barrier = FileBarrier(Path(barrier_dir), 2)
    barrier.arrive(f"q01-{principal}-{target}")
    cfg = parse_config(raw)
    snapshot = cfg.policy_snapshot
    assert snapshot is not None
    store = JobStore(state_root)
    scheduler = FileScheduler(log_path)
    manager = JobManager(store, scheduler, QuotaManager({}, default_limit=100))
    plan = plan_for(
        snapshot,
        principal,
        target,
        queue=queue,
        request_id=request_id,
    )
    outcome = {"principal": principal, "target": target, "request_id": request_id}
    try:
        record = asyncio.run(
            manager.submit_managed(
                plan,
                PlanInput(
                    principal=principal,
                    target=target,
                    queue=queue,
                    request_id=request_id,
                ),
                snapshot,
            )
        )
        outcome.update(
            status="submitted",
            job_id=record.job_id,
            state=record.state,
        )
    except jobs.AdmissionDenied as exc:
        outcome.update(status="denied", code=exc.code)
    except jobs.RequestIdConflict as exc:
        outcome.update(status="conflict", code="request_id_conflict")
    _write_json(Path(result_path), outcome)


def _same_request_race_worker(
    state_root: str,
    raw: dict,
    log_path: str,
    barrier_dir: str,
    result_path: str,
) -> None:
    barrier = FileBarrier(Path(barrier_dir), 2)
    barrier.arrive("q02")
    snapshot = parse_config(raw).policy_snapshot
    assert snapshot is not None
    store = JobStore(state_root)
    manager = JobManager(store, FileScheduler(log_path), QuotaManager({}, default_limit=100))
    plan = plan_for(snapshot, "A", "rosi", queue="short", request_id="same-race")
    try:
        record = asyncio.run(
            manager.submit_managed(
                plan,
                PlanInput(
                    principal="A",
                    target="rosi",
                    queue="short",
                    request_id="same-race",
                ),
                snapshot,
            )
        )
        _write_json(
            Path(result_path),
            {"status": "ok", "job_id": record.job_id},
        )
    except Exception as exc:  # noqa: BLE001
        _write_json(
            Path(result_path),
            {"status": "error", "error": repr(exc)},
        )


def _pool_guard_workspace_worker(
    state_root: str, barrier_dir: str, marker_dir: str
) -> None:
    marker = Path(marker_dir)
    barrier = FileBarrier(Path(barrier_dir), 2)
    barrier.arrive("guard-enter")
    guard = JobStore(state_root).pool_lock("site")
    with guard.hold():
        (marker / "holder-inside.flag").write_text("1", encoding="utf-8")
        # Wait for the peer's bounded acquisition attempt to prove it was
        # blocked while this process held the pool guard.
        wait_for_file(marker / "peer-result.flag")
        (marker / "holder-releasing.flag").write_text("1", encoding="utf-8")


def _pool_guard_peer_worker(
    state_root: str, barrier_dir: str, marker_dir: str
) -> None:
    marker = Path(marker_dir)
    barrier = FileBarrier(Path(barrier_dir), 2)
    barrier.arrive("guard-peer")
    store = JobStore(state_root)
    wait_for_file(marker / "holder-inside.flag")
    (marker / "peer-attempted.flag").write_text("1", encoding="utf-8")
    try:
        lock = store._acquire_pool_file_lock(
            "site", timeout=0.3, poll_interval=0.01
        )
    except jobs.LockTimeout:
        (marker / "peer-result.flag").write_text("blocked", encoding="utf-8")
    else:
        lock.release()
        (marker / "peer-result.flag").write_text(
            "acquired-unexpectedly", encoding="utf-8"
        )
    wait_for_file(marker / "holder-releasing.flag")
    with store.pool_lock("site").hold():
        (marker / "peer-entered.flag").write_text("1", encoding="utf-8")


def _rate_race_worker(
    state_root: str,
    raw: dict,
    principal: str,
    barrier_dir: str,
    result_path: str,
) -> None:
    barrier = FileBarrier(Path(barrier_dir), 2)
    barrier.arrive(f"rate-{principal}")
    snapshot = parse_config(raw).policy_snapshot
    limiter = RateLimiter(state_root, snapshot=snapshot)
    decision = limiter.consume(
        "site", principal, "submissions", 1, now=5000.0
    )
    _write_json(
        Path(result_path),
        {
            "principal": principal,
            "allowed": decision.allowed,
            "retry_after": decision.retry_after,
        },
    )


class BarrierScheduler:
    def __init__(self) -> None:
        self.barrier = threading.Barrier(2, timeout=10)
        self.submit_calls = 0
        self.cancel_calls = 0
        self.ids: list[str] = []

    def submit(self, record: JobRecord) -> str:
        self.submit_calls += 1
        self.barrier.wait()
        slurm_id = str(9000 + self.submit_calls)
        self.ids.append(slurm_id)
        return slurm_id

    def query(self, record_or_slurm_job_id) -> str | None:
        return "PENDING"

    def cancel(self, record_or_slurm_job_id) -> None:
        self.cancel_calls += 1


def make_manager(tmp_path, scheduler, limits=None, *, default_limit=1):
    store = JobStore(tmp_path / "state")
    quota = QuotaManager(
        limits or {},
        default_limit=default_limit,
        snapshot=store.scan,
        guard=store.quota_lock,
    )
    return JobManager(store, scheduler, quota), store, quota


def request(index: int, *, target="hal", kind="private"):
    return JobRequest(
        client_id="agent",
        target=target,
        request_id=f"race-{index}",
        kind=kind,
    )


@pytest.mark.asyncio
async def test_last_slot_race_exactly_one_submission(tmp_path):
    scheduler = BarrierScheduler()
    manager, store, quota = make_manager(
        tmp_path, scheduler, {"agent": {"hal": 1}}
    )
    tasks = [
        asyncio.create_task(manager.submit(request(index))) for index in range(8)
    ]
    # The single accepted submission waits at the barrier; pair with it.  All
    # other tasks run while it is parked and must be rejected by quota.
    await asyncio.to_thread(scheduler.barrier.wait)
    results = await asyncio.gather(*tasks, return_exceptions=True)

    accepted = [item for item in results if isinstance(item, JobRecord)]
    rejected = [item for item in results if isinstance(item, QuotaExceeded)]
    assert len(accepted) == 1
    assert len(rejected) == 7
    assert scheduler.submit_calls == 1
    assert quota.counted("agent", "hal") == 1
    assert len(store.scan()) == 1


@pytest.mark.asyncio
async def test_concurrent_reserve_never_exceeds_limit():
    quota = QuotaManager({"agent": {"hal": 3}})
    job_ids = [jobs.new_job_id() for _ in range(12)]
    results = await asyncio.gather(
        *(
            quota.reserve("agent", "hal", "private", job_id)
            for job_id in job_ids
        ),
        return_exceptions=True,
    )
    accepted = [item for item in results if isinstance(item, str)]
    rejected = [item for item in results if isinstance(item, QuotaExceeded)]
    assert len(accepted) == 3
    assert len(rejected) == 9
    assert quota.counted("agent", "hal") == 3


@pytest.mark.asyncio
async def test_client_loss_never_frees_a_slot(tmp_path):
    scheduler = BarrierScheduler()
    manager, store, quota = make_manager(
        tmp_path, scheduler, {"agent": {"hal": 1}}
    )
    # Do not use the barrier here: submit without the paired wait.
    scheduler.barrier = threading.Barrier(1)
    record = await manager.submit(request(0))
    assert quota.counted("agent", "hal") == 1

    # A disconnect/lost route is not a definitive outcome.
    assert await quota.release(record.job_id, definitive=False) is False
    assert quota.counted("agent", "hal") == 1
    with pytest.raises(QuotaExceeded):
        await manager.submit(request(1))


@pytest.mark.asyncio
async def test_terminal_only_frees_when_definitive():
    quota = QuotaManager({"agent": {"hal": 1}})
    job_id = jobs.new_job_id()
    await quota.reserve("agent", "hal", "private", job_id)

    await quota.mark(job_id, jobs.TERMINAL, definitive=False)
    assert quota.counted("agent", "hal") == 1

    assert await quota.release(job_id, definitive=False) is False
    assert quota.counted("agent", "hal") == 1

    assert await quota.release(job_id, definitive=True) is True
    assert quota.counted("agent", "hal") == 0
    assert await quota.release(job_id, definitive=True) is False


@pytest.mark.asyncio
async def test_restore_counts_active_states_and_skips_terminal_and_shared():
    states = [
        jobs.SUBMITTING,
        jobs.SUBMISSION_UNKNOWN,
        jobs.PENDING,
        jobs.STARTING,
        jobs.READY,
        jobs.STOPPING,
        jobs.TERMINAL,
    ]
    records = [
        JobRecord(
            job_id=jobs.new_job_id(),
            request_id=f"r-{state}",
            owner_client_id="agent",
            target="hal",
            kind="private",
            state=state,
        )
        for state in states
    ]
    records.append(
        JobRecord(
            job_id=jobs.new_job_id(),
            request_id="shared",
            owner_client_id="agent",
            target="hal",
            kind="shared",
            state=jobs.READY,
        )
    )
    quota = QuotaManager({"agent": {"hal": 10}})
    await quota.restore(records)
    # Six active private states; terminal and shared are not counted.
    assert quota.counted("agent", "hal") == 6


@pytest.mark.asyncio
async def test_per_target_limits_are_independent():
    quota = QuotaManager({"agent": {"hal": 1, "juwels": 2}})
    await quota.reserve("agent", "hal", "private", jobs.new_job_id())
    with pytest.raises(QuotaExceeded):
        await quota.reserve("agent", "hal", "private", jobs.new_job_id())
    await quota.reserve("agent", "juwels", "private", jobs.new_job_id())
    await quota.reserve("agent", "juwels", "private", jobs.new_job_id())
    with pytest.raises(QuotaExceeded):
        await quota.reserve("agent", "juwels", "private", jobs.new_job_id())
    assert quota.counted("agent", "hal") == 1
    assert quota.counted("agent", "juwels") == 2


@pytest.mark.asyncio
async def test_two_managers_share_the_durable_last_slot(tmp_path):
    """A second QuotaManager over the same records cannot claim the last slot."""
    store = JobStore(tmp_path / "state")
    first = QuotaManager(
        {"agent": {"hal": 1}}, snapshot=store.scan, guard=store.quota_lock
    )
    second = QuotaManager(
        {"agent": {"hal": 1}}, snapshot=store.scan, guard=store.quota_lock
    )
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="durable",
        owner_client_id="agent",
        target="hal",
        kind="private",
    )
    await first.reserve(
        "agent", "hal", "private", record.job_id, persist=lambda: store.save_record(record)
    )
    with pytest.raises(QuotaExceeded):
        await second.reserve("agent", "hal", "private", jobs.new_job_id())
    assert second.counted("agent", "hal") == 1


# ---------------------------------------------------------------------------
# Q01: cross-process pool guard and cross-alias/principal last-slot races
# ---------------------------------------------------------------------------


def test_q01_pool_guard_is_single_cross_process_authority(tmp_path):
    state = tmp_path / "state"
    marker = tmp_path / "markers"
    marker.mkdir()
    barrier = tmp_path / "barrier"
    ctx = multiprocessing.get_context("fork")
    procs = [
        ctx.Process(
            target=_pool_guard_workspace_worker,
            args=(str(state), str(barrier), str(marker)),
        ),
        ctx.Process(
            target=_pool_guard_peer_worker,
            args=(str(state), str(barrier), str(marker)),
        ),
    ]
    for proc in procs:
        proc.start()
    for proc in procs:
        proc.join(timeout=30)
    assert [proc.exitcode for proc in procs] == [0, 0]
    assert (marker / "peer-result.flag").read_text(encoding="utf-8") == "blocked"
    assert (marker / "peer-entered.flag").exists()
    assert list((state / "jobs" / ".locks").glob("pool-*.lock")) == []


def _run_pool_race(tmp_path, raw, combatants):
    state = tmp_path / "state"
    barrier = tmp_path / "barrier"
    log = tmp_path / "submissions.log"
    ctx = multiprocessing.get_context("fork")
    procs = []
    result_paths = []
    for index, (principal, target, queue, request_id) in enumerate(combatants):
        result_path = tmp_path / f"result-{index}.json"
        result_paths.append(result_path)
        procs.append(
            ctx.Process(
                target=_pool_race_worker,
                args=(
                    str(state),
                    raw,
                    principal,
                    target,
                    queue,
                    request_id,
                    str(log),
                    str(barrier),
                    str(result_path),
                ),
            )
        )
    for proc in procs:
        proc.start()
    for proc in procs:
        proc.join(timeout=30)
    assert [proc.exitcode for proc in procs] == [0, 0]
    results = [
        json.loads(path.read_text(encoding="utf-8")) for path in result_paths
    ]
    return results, state, log


def test_q01_two_processes_different_aliases_compete_for_last_pool_slot(tmp_path):
    raw = base_managed_raw(alias=True)
    raw["resource_pools"]["site"]["max-active-jobs"] = 1
    raw["clients"]["A"]["resource_limits"]["site"]["max-active-jobs"] = 1
    results, state, log = _run_pool_race(
        tmp_path,
        raw,
        [
            ("A", "rosi", "short", "race-alias-1"),
            ("A", "rosi-alt", "altq", "race-alias-2"),
        ],
    )
    statuses = sorted(item["status"] for item in results)
    assert statuses == ["denied", "submitted"]
    denied = next(item for item in results if item["status"] == "denied")
    assert denied["code"] == "pool_quota_exceeded"
    records = JobStore(state).scan()
    assert len(records) == 1
    assert records[0].charged is True
    assert records[0].state == jobs.PENDING
    lines = [line for line in log.read_text(encoding="utf-8").splitlines() if line]
    assert len(lines) == 1


def test_q01_two_principals_on_aliases_compete_for_last_pool_slot(tmp_path):
    raw = base_managed_raw(alias=True)
    raw["resource_pools"]["site"]["max-active-jobs"] = 1
    raw["clients"]["A"]["resource_limits"]["site"]["max-active-jobs"] = 1
    results, state, log = _run_pool_race(
        tmp_path,
        raw,
        [
            ("A", "rosi", "short", "race-principal-a"),
            ("B", "rosi-alt", "altq", "race-principal-b"),
        ],
    )
    assert sorted(item["status"] for item in results) == ["denied", "submitted"]
    assert len(JobStore(state).scan()) == 1
    lines = [line for line in log.read_text(encoding="utf-8").splitlines() if line]
    assert len(lines) == 1


# ---------------------------------------------------------------------------
# Q02: cross-process idempotency race
# ---------------------------------------------------------------------------


def test_q02_two_processes_same_request_id_reserve_and_submit_once(tmp_path):
    raw = base_managed_raw()
    state = tmp_path / "state"
    barrier = tmp_path / "barrier"
    log = tmp_path / "submissions.log"
    ctx = multiprocessing.get_context("fork")
    result_paths = [tmp_path / f"result-{index}.json" for index in range(2)]
    procs = [
        ctx.Process(
            target=_same_request_race_worker,
            args=(str(state), raw, str(log), str(barrier), str(path)),
        )
        for path in result_paths
    ]
    for proc in procs:
        proc.start()
    for proc in procs:
        proc.join(timeout=30)
    assert [proc.exitcode for proc in procs] == [0, 0]
    results = [
        json.loads(path.read_text(encoding="utf-8")) for path in result_paths
    ]
    assert all(item["status"] == "ok" for item in results)
    assert results[0]["job_id"] == results[1]["job_id"]
    lines = [line for line in log.read_text(encoding="utf-8").splitlines() if line]
    assert len(lines) == 1
    records = JobStore(state).scan()
    assert len(records) == 1
    assert records[0].state == jobs.PENDING


# ---------------------------------------------------------------------------
# Q06: persistent rolling-window rate limits
# ---------------------------------------------------------------------------


def test_q06_rate_limiter_rolling_window_boundaries_and_restart(tmp_path):
    root = tmp_path / "state"
    limits = {"site": {"submissions": 2, "inspections": 3, "tests": 2}}
    limiter = RateLimiter(root, limits=limits)
    assert limiter.consume("site", "A", "submissions", 1, now=1000.0).allowed
    assert limiter.consume("site", "A", "submissions", 1, now=1001.0).allowed
    denied = limiter.consume("site", "A", "submissions", 1, now=1002.0)
    assert denied.allowed is False
    assert denied.retry_after == 58
    denied_later = limiter.consume("site", "A", "submissions", 1, now=1005.0)
    assert denied_later.allowed is False
    assert denied_later.retry_after == 55

    # Restart preserves the durable window; a new draft/bucket does not reset.
    restarted = RateLimiter(root, limits=limits)
    still = restarted.consume("site", "A", "submissions", 1, now=1006.0)
    assert still.allowed is False
    assert still.retry_after == 54
    # At exactly t0 + 60 the oldest event expires; one event remains.
    assert restarted.consume("site", "A", "submissions", 1, now=1060.0).allowed
    # The bucket is full again (t=1001 + t=1060).
    full_again = restarted.consume("site", "A", "submissions", 1, now=1060.0)
    assert full_again.allowed is False
    assert full_again.retry_after == 1


def test_q06_rate_limiter_multiple_principals_and_denied_attempts_preserve_limits(
    tmp_path,
):
    root = tmp_path / "state"
    limits = {"site": {"submissions": 2, "inspections": 2, "tests": 1}}
    limiter = RateLimiter(root, limits=limits)
    assert limiter.consume("site", "A", "submissions", 1, now=2000.0).allowed
    assert limiter.consume("site", "B", "submissions", 1, now=2000.0).allowed
    denied_c = limiter.consume("site", "C", "submissions", 1, now=2000.0)
    assert denied_c.allowed is False and denied_c.retry_after == 60
    # Same principal's own bucket is not full, but the pool aggregate is.
    denied_a = limiter.consume("site", "A", "submissions", 1, now=2000.0)
    assert denied_a.allowed is False
    # Repeating denied attempts does not extend or reset the window.
    assert limiter.consume("site", "C", "submissions", 1, now=2030.0).allowed is False
    assert limiter.consume("site", "A", "submissions", 1, now=2060.0).allowed

    # Tests bucket is independent and shared by new drafts/instances.
    assert limiter.consume("site", "A", "tests", 1, now=2000.0).allowed
    assert limiter.consume("site", "A", "tests", 1, now=2001.0).allowed is False
    restarted = RateLimiter(root, limits=limits)
    assert restarted.consume("site", "A", "tests", 1, now=2002.0).allowed is False
    # Corrupt state fails closed and is not silently reset.
    path = limiter.state_path("site")
    path.write_text("{corrupt", encoding="utf-8")
    corrupt = restarted.consume("site", "A", "inspections", 1, now=2003.0)
    assert corrupt.allowed is False
    assert corrupt.retry_after is None
    assert path.read_text(encoding="utf-8") == "{corrupt"


def test_q06_rate_limiter_operator_reserve_is_independent(tmp_path):
    assert jobs.OPERATOR_RESERVE_PER_POOL_PER_MINUTE == 120
    root = tmp_path / "state"
    limits = {"site": {"submissions": 1, "inspections": 1, "tests": 1}}
    limiter = RateLimiter(root, limits=limits)
    assert limiter.consume("site", "A", "submissions", 1, now=3000.0).allowed
    blocked = limiter.consume("site", "A", "submissions", 1, now=3000.0)
    assert blocked.allowed is False
    for _ in range(120):
        assert limiter.consume(
            "site", "operator", "submissions", 1, now=3000.0
        ).allowed
    operator_over = limiter.consume(
        "site", "operator", "submissions", 1, now=3000.0
    )
    assert operator_over.allowed is False
    assert operator_over.retry_after == 60
    # Operator usage did not consume the agent bucket; the agent recovers at
    # the rolling-window boundary.
    assert limiter.consume("site", "A", "submissions", 1, now=3060.0).allowed


def test_q06_rate_limiter_race_across_processes_charges_once(tmp_path):
    raw = base_managed_raw()
    raw["resource_pools"]["site"]["max-submissions-per-minute"] = 1
    state = tmp_path / "state"
    barrier = tmp_path / "barrier"
    ctx = multiprocessing.get_context("fork")
    result_paths = [tmp_path / f"rate-{index}.json" for index in range(2)]
    procs = [
        ctx.Process(
            target=_rate_race_worker,
            args=(str(state), raw, principal, str(barrier), str(path)),
        )
        for principal, path in zip(("A", "B"), result_paths)
    ]
    for proc in procs:
        proc.start()
    for proc in procs:
        proc.join(timeout=30)
    assert [proc.exitcode for proc in procs] == [0, 0]
    results = [
        json.loads(path.read_text(encoding="utf-8")) for path in result_paths
    ]
    assert sorted(item["allowed"] for item in results) == [False, True]
    denied = next(item for item in results if not item["allowed"])
    assert denied["retry_after"] == 60


@pytest.mark.asyncio
async def test_restore_counts_schema3_private_and_skips_shared_records():
    records = [
        JobRecord(
            job_id=jobs.new_job_id(),
            request_id=f"s3-{state}",
            owner_client_id="A",
            target="site",
            kind="private",
            state=state,
            schema_version=3,
            pool_id="pool",
            partition="p1",
            queue="q1",
            environment="dev",
        )
        for state in (
            jobs.SUBMITTING,
            jobs.SUBMISSION_UNKNOWN,
            jobs.PENDING,
            jobs.STARTING,
            jobs.READY,
            jobs.STOPPING,
            jobs.TERMINAL,
        )
    ]
    records.append(
        JobRecord(
            job_id=jobs.new_job_id(),
            request_id="s3-shared",
            owner_client_id="A",
            target="site",
            kind="shared",
            state=jobs.READY,
            schema_version=3,
            pool_id="pool",
            partition="p1",
            queue="q1",
            environment="dev",
        )
    )
    quota = QuotaManager({"A": {"site": 10}})
    await quota.restore(records)
    # Six active private v3 records are counted; terminal and shared are not.
    assert quota.counted("A", "site") == 6
    # Internal buckets use canonical tuple keys, never ambiguous strings.
    assert QuotaManager._bucket("A", "site") == ("A", "site")

# ---------------------------------------------------------------------------
# Round3: legacy request-id idempotency across two JobManager instances
# ---------------------------------------------------------------------------


def test_q02_two_jobmanagers_same_request_id_legacy_submit_once(
    tmp_path, monkeypatch
):
    state = tmp_path / "state"
    barrier = threading.Barrier(2, timeout=10)
    results: list[JobRecord] = []
    errors: list[BaseException] = []
    result_lock = threading.Lock()

    class ThreadScheduler:
        def __init__(self) -> None:
            self._lock = threading.Lock()
            self._next = 1000
            self.submit_calls = 0

        def submit(self, record: JobRecord) -> str:
            with self._lock:
                self.submit_calls += 1
                self._next += 1
                return str(self._next)

        def query(self, record_or_slurm_job_id) -> str | None:
            return "PENDING"

        def cancel(self, record_or_slurm_job_id) -> None:
            return None

    scheduler = ThreadScheduler()
    original_find = jobs.JobStore.find_by_request_id

    def slow_find(self, request_id, owner_client_id=None):
        result = original_find(self, request_id, owner_client_id)
        if result is None:
            time.sleep(0.1)
        return result

    monkeypatch.setattr(jobs.JobStore, "find_by_request_id", slow_find)
    request = JobRequest(
        client_id="agent",
        target="hal",
        request_id="legacy-race",
        parameters={"nodes": 1},
    )

    def worker() -> None:
        try:
            store = JobStore(state)
            quota = QuotaManager(
                {"agent": {"hal": 10}},
                snapshot=store.scan,
                guard=store.quota_lock,
            )
            manager = JobManager(store, scheduler, quota)
            barrier.wait(timeout=10)
            record = asyncio.run(manager.submit(request))
            with result_lock:
                results.append(record)
        except BaseException as exc:  # noqa: BLE001
            with result_lock:
                errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert not any(thread.is_alive() for thread in threads)
    assert errors == []
    assert len(results) == 2
    assert len({record.job_id for record in results}) == 1
    assert scheduler.submit_calls == 1
    records = JobStore(state).scan()
    assert len(records) == 1
    assert records[0].state == jobs.PENDING
