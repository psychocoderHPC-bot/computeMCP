# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Adversarial regression tests for four core invariants.

Each test is written against the public core API only (no gateway, no
``tests/fakes``) and carries its own minimal scheduler so it stays runnable on
its own.  The four themes are:

1. cross-client request-id idempotency must never leak another client's job;
2. ``QuotaManager.set_limits`` replaces the override map instead of merging;
3. shared-job creation is serialised by a cross-process, per-target lock;
4. quota slots are held across every non-terminal state and only a definitive
   outcome frees them (route loss, restart and an unknown scheduler reply do
   not).
"""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import json
import multiprocessing
import socket
import threading
import time

import pytest

from compute_mcp import jobs
from compute_mcp.auth import hash_token
from compute_mcp.config import ClientConfig, parse_config
from compute_mcp.jobs import (
    AdmissionDenied,
    JobManager,
    JobRecord,
    JobRequest,
    JobStore,
    LockTimeout,
    QuotaExceeded,
    QuotaManager,
    RequestIdConflict,
)
from compute_mcp.slurm_policy import (
    PlanInput,
    PolicyError,
    build_policy_snapshot,
    resolve_effective_plan,
)
from test_quota_concurrency import (
    ManagedScheduler,
    base_managed_raw,
    plan_for,
    snapshot_for,
)


def _scheduler_id(reference):
    if isinstance(reference, JobRecord):
        return reference.slurm_job_id
    return str(reference)


class FakeScheduler:
    """Thread-safe, minimal stateful scheduler shared by the lock test."""

    def __init__(self) -> None:
        self._next = 1000
        self._guard = threading.Lock()
        self.tokens: dict[str, str] = {}
        self.states: dict[str, str] = {}
        self.submit_calls = 0
        self.cancel_calls = 0

    def submit(self, record: JobRecord) -> str:
        with self._guard:
            self.submit_calls += 1
            self._next += 1
            slurm_id = str(self._next)
            self.tokens[record.correlation_token] = slurm_id
            self.states[slurm_id] = "PENDING"
            return slurm_id

    def query(self, record_or_slurm_job_id) -> str | None:
        with self._guard:
            return self.states.get(_scheduler_id(record_or_slurm_job_id))

    def cancel(self, record_or_slurm_job_id) -> None:
        with self._guard:
            self.cancel_calls += 1
            self.states[_scheduler_id(record_or_slurm_job_id)] = "CANCELLED"

    def find_by_token(self, token: str) -> str | None:
        with self._guard:
            return self.tokens.get(token)


def make_manager(root, scheduler=None, *, limits=None, default_limit=1):
    scheduler = scheduler or FakeScheduler()
    store = JobStore(root)
    quota = QuotaManager(
        limits or {},
        default_limit=default_limit,
        snapshot=store.scan,
        guard=store.quota_lock,
    )
    return JobManager(store, scheduler, quota), scheduler, store, quota


def request(
    request_id="req-1",
    *,
    client="agent",
    target="hal",
    kind="private",
    **params,
):
    return JobRequest(
        client_id=client,
        target=target,
        request_id=request_id,
        kind=kind,
        parameters=dict(params),
    )


# ---------------------------------------------------------------------------
# 1. Cross-client idempotency leak
# ---------------------------------------------------------------------------


def test_request_signature_binds_the_owner():
    """The owner is part of both signatures, so a foreign replay cannot match."""
    base = dict(request_id="rid", target="hal", kind="private")
    first = JobRecord(job_id=jobs.new_job_id(), owner_client_id="client-a", **base)
    second = JobRecord(job_id=jobs.new_job_id(), owner_client_id="client-b", **base)
    assert jobs._record_signature(first) != jobs._record_signature(second)
    assert jobs._request_signature_of(
        request("rid", client="client-a")
    ) != jobs._request_signature_of(request("rid", client="client-b"))


@pytest.mark.asyncio
async def test_replayed_request_id_never_returns_another_clients_job(tmp_path):
    manager, scheduler, store, quota = make_manager(tmp_path / "state")
    first = await manager.submit(request("shared-key", client="client-a", nodes=1))
    assert first.owner_client_id == "client-a"

    # Client B replays the exact same idempotency key and parameters.  It must
    # behave like an unknown id for B: a fresh, owner-scoped job, never A's.
    second = await manager.submit(request("shared-key", client="client-b", nodes=1))
    assert second.job_id != first.job_id
    assert second.owner_client_id == "client-b"
    assert scheduler.submit_calls == 2
    assert len(store.scan()) == 2

    # The store-level lookup is exact per owner, and invisible to a third
    # client that never used the key.
    assert store.find_by_request_id("shared-key", "client-a").job_id == first.job_id
    assert store.find_by_request_id("shared-key", "client-b").job_id == second.job_id
    assert store.find_by_request_id("shared-key", "client-c") is None
    # Both clients keep one counted slot in their own bucket.
    assert quota.counted("client-a", "hal") == 1
    assert quota.counted("client-b", "hal") == 1


@pytest.mark.asyncio
async def test_same_owner_idempotency_and_conflict_are_preserved(tmp_path):
    manager, scheduler, store, _ = make_manager(tmp_path / "state")
    first = await manager.submit(request("same", client="agent", nodes=1))
    again = await manager.submit(request("same", client="agent", nodes=1))
    assert again.job_id == first.job_id
    assert scheduler.submit_calls == 1
    with pytest.raises(RequestIdConflict):
        await manager.submit(request("same", client="agent", nodes=2))


# ---------------------------------------------------------------------------
# 2. set_limits replaces the override map exactly
# ---------------------------------------------------------------------------


def test_set_limits_replaces_removed_overrides_with_the_default(tmp_path):
    quota = QuotaManager(
        {"agent": {"hal": 2, "juwels": 3}, "gone": {"hal": 5}}, default_limit=1
    )
    quota.set_limits({"agent": {"hal": 0}})
    assert quota.limit_for("agent", "hal") == 0
    # Removed target and removed client both fall back to the default.
    assert quota.limit_for("agent", "juwels") == 1
    assert quota.limit_for("agent", "missing") == 1
    assert quota.limit_for("gone", "hal") == 1

    quota.set_limits({})
    assert quota.limit_for("agent", "hal") == 1


@pytest.mark.asyncio
async def test_set_limits_zero_disables_and_restoring_allows_one(tmp_path):
    quota = QuotaManager({}, default_limit=1)
    quota.set_limits({"agent": {"hal": 0}})
    with pytest.raises(QuotaExceeded):
        await quota.reserve("agent", "hal", "private", jobs.new_job_id())

    quota.set_limits({})
    await quota.reserve("agent", "hal", "private", jobs.new_job_id())
    assert quota.counted("agent", "hal") == 1


def test_set_limits_validation_is_atomic(tmp_path):
    quota = QuotaManager({"agent": {"hal": 1}})
    with pytest.raises(ValueError):
        quota.set_limits({"agent": {"hal": -1}})
    assert quota.limit_for("agent", "hal") == 1
    with pytest.raises(ValueError):
        quota.set_limits({"agent": {"hal": True}})
    assert quota.limit_for("agent", "hal") == 1


# ---------------------------------------------------------------------------
# 3. Durable shared-job uniqueness across processes
# ---------------------------------------------------------------------------


def test_shared_lock_is_exclusive_per_target_across_stores(tmp_path):
    store = JobStore(tmp_path / "state")
    other = JobStore(tmp_path / "state")
    lock = store.shared_lock("hal", "client-a", timeout=0.5)
    try:
        # A second process (another JobStore) contends even with another owner.
        with pytest.raises(LockTimeout):
            other.shared_lock("hal", "client-b", timeout=0.05, poll_interval=0.005)
        # A different target is independent.
        with other.shared_lock("juwels", "client-b", timeout=0.5):
            pass
    finally:
        lock.release()

    path = store.shared_lock_path("hal")
    with other.shared_lock("hal", "client-b", timeout=0.5):
        assert path.exists()
        payload = json.loads(path.read_text(encoding="utf-8"))
        assert payload["identity"] == "shared:hal:client-b"
    assert not path.exists()


def test_shared_lock_recovers_a_dead_holder(tmp_path):
    store = JobStore(tmp_path / "state")
    path = store.shared_lock_path("hal")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            {
                "host": socket.gethostname(),
                "boot_id": "",
                "pid": 2_000_000_000,  # never a live pid
                "start_ticks": None,
                "lease_until": time.time() + 60,
                "created_at": time.time() - 100,
                "token": "dead",
                "identity": "shared:hal:old",
            }
        ),
        encoding="utf-8",
    )
    with store.shared_lock("hal", "new-owner", timeout=1.0):
        pass
    assert not path.exists()


def _create_shared_if_absent(root, scheduler, request_id, started, results):
    """One gateway process: get-or-create a shared job under the target lock."""
    manager, _, store, _ = make_manager(root, scheduler)
    started.wait(timeout=10)
    with store.shared_lock("hal", "@shared", timeout=15):
        existing = [
            record
            for record in store.scan()
            if record.target == "hal"
            and record.kind == "shared"
            and record.state != jobs.TERMINAL
        ]
        if existing:
            results.append(existing[0].job_id)
            return
        record = asyncio.run(manager.submit(request(request_id, kind="shared")))
        results.append(record.job_id)


def test_two_manager_instances_create_only_one_shared_job(tmp_path):
    root = tmp_path / "state"
    scheduler = FakeScheduler()
    started = threading.Barrier(2, timeout=10)
    results: list[str] = []
    threads = [
        threading.Thread(
            target=_create_shared_if_absent,
            args=(root, scheduler, f"shared-{index}", started, results),
        )
        for index in range(2)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)

    assert not any(thread.is_alive() for thread in threads)
    assert len(results) == 2
    # Both "processes" converge on the same durable record; only one submitted.
    assert len(set(results)) == 1
    assert scheduler.submit_calls == 1
    shared = [r for r in JobStore(root).scan() if r.kind == "shared"]
    assert [record.job_id for record in shared] == [results[0]]
    assert not JobStore(root).shared_lock_path("hal").exists()


# ---------------------------------------------------------------------------
# 4. Quota counting / release invariants
# ---------------------------------------------------------------------------


COUNTED_STATES = [
    (None, "reserved"),  # None keeps the initial reservation
    (jobs.SUBMISSION_UNKNOWN, "uncertain"),
    (jobs.PENDING, "pending"),
    (jobs.STARTING, "starting"),
    (jobs.READY, "ready"),
    (jobs.STOPPING, "cancelling"),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("state,category", COUNTED_STATES)
async def test_counted_state_holds_the_slot_until_a_definitive_release(
    state, category
):
    quota = QuotaManager({"agent": {"hal": 2}})
    job_id = jobs.new_job_id()
    assert await quota.reserve("agent", "hal", "private", job_id) == "reserved"
    if state is not None:
        assert await quota.mark(job_id, state) == category
    assert quota.category_of(job_id) == category
    assert quota.counted("agent", "hal") == 1

    # A non-definitive terminal observation retains the previous category.
    await quota.mark(job_id, jobs.TERMINAL, definitive=False)
    assert quota.category_of(job_id) == category
    assert quota.counted("agent", "hal") == 1

    assert await quota.release(job_id, definitive=False) is False
    assert quota.counted("agent", "hal") == 1

    assert await quota.release(job_id, definitive=True) is True
    assert quota.counted("agent", "hal") == 0
    assert quota.category_of(job_id) is None


@pytest.mark.asyncio
async def test_route_loss_restart_and_unknown_reply_never_release(tmp_path):
    root = tmp_path / "state"
    scheduler = FakeScheduler()
    manager, scheduler, store, quota = make_manager(root, scheduler)
    record = await manager.submit(request("keep", client="agent", nodes=1))
    await manager.mark_ready(
        record.job_id,
        node="n1",
        container_endpoint="c:2222",
        relay_endpoint="relay:31000",
    )
    assert quota.counted("agent", "hal") == 1

    # Route loss / detach must neither scancel nor free the slot.
    await manager.shutdown()
    await manager.detach_all()
    assert scheduler.cancel_calls == 0
    assert quota.counted("agent", "hal") == 1

    # A fresh process rebuilds usage from disk and still counts the job.
    restarted, _, _, restarted_quota = make_manager(root, scheduler)
    report = await restarted.ensure_reconciled()
    assert report.total == 1
    assert restarted_quota.counted("agent", "hal") == 1

    # The scheduler forgets the job (unknown reply): still no release.
    scheduler.states.pop(record.slurm_job_id, None)
    observed = await restarted.poll(record.job_id)
    assert observed.state != jobs.TERMINAL
    assert restarted_quota.counted("agent", "hal") == 1

    # The held slot still blocks a second private job for the same client.
    with pytest.raises(QuotaExceeded):
        await restarted.submit(request("other", client="agent", nodes=1))


@pytest.mark.asyncio
async def test_cancelling_holds_the_slot_until_terminal_is_confirmed(tmp_path):
    scheduler = FakeScheduler()
    manager, scheduler, store, quota = make_manager(tmp_path / "state", scheduler)
    record = await manager.submit(request("cancel-me", client="agent"))
    await manager.stop(record.job_id)
    assert quota.category_of(record.job_id) == "cancelling"
    assert quota.counted("agent", "hal") == 1

    # Unknown scheduler state after scancel must not free the slot.
    scheduler.states.pop(record.slurm_job_id, None)
    await manager.poll(record.job_id)
    assert quota.counted("agent", "hal") == 1

    # Only a confirmed terminal state does.
    scheduler.states[record.slurm_job_id] = "CANCELLED"
    terminal = await manager.poll(record.job_id)
    assert terminal.state == jobs.TERMINAL
    assert quota.counted("agent", "hal") == 0


# ---------------------------------------------------------------------------
# P02 / P03: ownership, shared charging and revocation cleanup (managed path)
# ---------------------------------------------------------------------------


def test_p03_foreign_request_id_is_owner_scoped_and_hidden_alias_denied(tmp_path):
    cfg, snapshot = snapshot_for(base_managed_raw())
    scheduler = ManagedScheduler()
    manager = JobManager(
        JobStore(tmp_path / "state"), scheduler, QuotaManager({}, default_limit=100)
    )
    request_a = PlanInput(
        principal="A", target="rosi", queue="short", request_id="shared-key"
    )
    plan_a = resolve_effective_plan(snapshot, request_a, mode="submit")
    record_a = asyncio.run(
        manager.submit_managed(plan_a, request_a, snapshot)
    )

    # B reuses the same idempotency key; scoping is owner+target so B gets its
    # own job, never A's record or metadata.
    request_b = PlanInput(
        principal="B", target="rosi", queue="short", request_id="shared-key"
    )
    plan_b = resolve_effective_plan(snapshot, request_b, mode="submit")
    record_b = asyncio.run(
        manager.submit_managed(plan_b, request_b, snapshot)
    )
    assert record_b.job_id != record_a.job_id
    assert record_b.owner_client_id == "B"
    assert record_a.owner_client_id == "A"
    assert record_b.owner_bucket == "B"
    assert scheduler.submit_calls == 2
    store = manager.store
    assert store.find_by_request_id("shared-key", "A").job_id == record_a.job_id
    assert store.find_by_request_id("shared-key", "B").job_id == record_b.job_id
    assert store.find_by_request_id("shared-key", "C") is None

    # B has no grant for the hidden ``long`` alias: resolution denies before
    # any reservation or remote effect.
    hidden = PlanInput(
        principal="B", target="rosi", queue="long", request_id="b-hidden"
    )
    with pytest.raises(PolicyError) as excinfo:
        resolve_effective_plan(snapshot, hidden, mode="submit")
    assert excinfo.value.code in ("operation_denied", "not_found")
    assert scheduler.submit_calls == 2
    # Presenting A's plan with B's principal is rejected as invalid.
    denied = store.reserve_intent(
        snapshot,
        PlanInput(
            principal="B", target="rosi", queue="long", request_id="b-forged"
        ),
        plan_for(snapshot, "A", "rosi", queue="long", request_id="b-forged"),
        now=1700.0,
    )
    assert denied.status == "denied"
    assert denied.code == "invalid_request"
    assert len(store.scan()) == 2


def test_p02_shared_job_is_charged_once_to_creator_and_obeys_pool_limits(tmp_path):
    cfg, snapshot = snapshot_for(base_managed_raw())
    scheduler = ManagedScheduler()
    manager = JobManager(
        JobStore(tmp_path / "state"), scheduler, QuotaManager({}, default_limit=100)
    )
    shared_request = PlanInput(
        principal="A",
        target="rosi",
        kind="shared",
        queue=None,
        request_id="shared-one",
    )
    shared_plan = resolve_effective_plan(snapshot, shared_request, mode="shared_create")
    shared = asyncio.run(
        manager.submit_managed(shared_plan, shared_request, snapshot)
    )
    assert shared.kind == "shared"
    assert shared.shared is True
    assert shared.charged is True
    assert shared.owner_bucket == "A"
    assert shared.queue == "short"
    # One durable record, counted once in the pool and charged to its creator.
    store = manager.store
    active = [r for r in store.scan() if r.state != jobs.TERMINAL and r.charged]
    assert [r.job_id for r in active] == [shared.job_id]
    assert shared.resources.nodes == 1

    # Shared work does not consume the private job_limits slot, but it does
    # consume the creator's pool resource limits (max-active-jobs=2).
    private_request = PlanInput(
        principal="A", target="rosi", queue="long", request_id="priv-one"
    )
    private_plan = resolve_effective_plan(snapshot, private_request, mode="submit")
    private = asyncio.run(
        manager.submit_managed(private_plan, private_request, snapshot)
    )
    assert private.kind == "private"
    # Third job for A exceeds client resource max-active-jobs=2 (shared counts).
    third_request = PlanInput(
        principal="A", target="rosi", queue="long", request_id="priv-two"
    )
    third_plan = resolve_effective_plan(snapshot, third_request, mode="submit")
    with pytest.raises(AdmissionDenied) as excinfo:
        asyncio.run(manager.submit_managed(third_plan, third_request, snapshot))
    assert excinfo.value.code == "client_quota_exceeded"
    assert scheduler.submit_calls == 2

    # B lacks shared_create and any implicit shared path is denied.
    b_shared = PlanInput(
        principal="B",
        target="rosi",
        kind="shared",
        queue=None,
        request_id="b-shared",
    )
    with pytest.raises(PolicyError):
        resolve_effective_plan(snapshot, b_shared, mode="shared_create")
    # A shared profile is pinned to its fixed queue; switching queue is denied.
    switched = PlanInput(
        principal="A",
        target="rosi",
        kind="shared",
        queue="long",
        request_id="shared-switch",
    )
    with pytest.raises(PolicyError):
        resolve_effective_plan(snapshot, switched, mode="shared_create")


def test_p02_private_queue_limit_without_bypass(tmp_path):
    raw = base_managed_raw()
    raw["clients"]["A"]["access"]["rosi"]["queues"]["short"]["max-jobs"] = 1
    raw["clients"]["A"]["resource_limits"]["site"]["max-active-jobs"] = 5
    cfg, snapshot = snapshot_for(raw)
    scheduler = ManagedScheduler()
    manager = JobManager(
        JobStore(tmp_path / "state"), scheduler, QuotaManager({}, default_limit=100)
    )
    # Canonical v2 queue caps count private active records only; a shared job
    # does not consume the private queue slot.
    shared_request = PlanInput(
        principal="A",
        target="rosi",
        kind="shared",
        queue=None,
        request_id="shared-q",
    )
    shared_plan = resolve_effective_plan(snapshot, shared_request, mode="shared_create")
    asyncio.run(manager.submit_managed(shared_plan, shared_request, snapshot))
    assert shared_plan.queue == "short"

    private_short = PlanInput(
        principal="A", target="rosi", queue="short", request_id="priv-short"
    )
    private_plan = resolve_effective_plan(snapshot, private_short, mode="submit")
    accepted_short = asyncio.run(
        manager.submit_managed(private_plan, private_short, snapshot)
    )
    assert accepted_short.state == jobs.PENDING
    second_short = PlanInput(
        principal="A", target="rosi", queue="short", request_id="priv-short-2"
    )
    second_plan = resolve_effective_plan(snapshot, second_short, mode="submit")
    with pytest.raises(AdmissionDenied) as excinfo:
        asyncio.run(
            manager.submit_managed(second_plan, second_short, snapshot)
        )
    assert excinfo.value.code == "queue_quota_exceeded"
    assert scheduler.submit_calls == 2
    # A different queue is not blocked by the short queue limit.
    private_long = PlanInput(
        principal="A", target="rosi", queue="long", request_id="priv-long"
    )
    long_plan = resolve_effective_plan(snapshot, private_long, mode="submit")
    accepted = asyncio.run(
        manager.submit_managed(long_plan, private_long, snapshot)
    )
    assert accepted.state == jobs.PENDING


def test_p02_revoked_shared_grant_blocks_new_but_operator_cleanup_works(tmp_path):
    raw = base_managed_raw()
    cfg, snapshot = snapshot_for(raw)
    scheduler = ManagedScheduler()
    manager = JobManager(
        JobStore(tmp_path / "state"), scheduler, QuotaManager({}, default_limit=100)
    )
    shared_request = PlanInput(
        principal="A",
        target="rosi",
        kind="shared",
        queue=None,
        request_id="shared-revoke",
    )
    shared_plan = resolve_effective_plan(snapshot, shared_request, mode="shared_create")
    shared = asyncio.run(
        manager.submit_managed(shared_plan, shared_request, snapshot)
    )
    assert shared.state == jobs.PENDING

    revoked_raw = copy.deepcopy(raw)
    revoked_raw["clients"]["A"]["access"]["rosi"]["shared-create"] = False
    _, revoked_snapshot = snapshot_for(revoked_raw)
    assert revoked_snapshot.revision != snapshot.revision

    new_request = PlanInput(
        principal="A",
        target="rosi",
        kind="shared",
        queue=None,
        request_id="shared-after-revoke",
    )
    with pytest.raises(PolicyError):
        resolve_effective_plan(
            revoked_snapshot, new_request, mode="shared_create"
        )
    denied = manager.store.reserve_intent(
        revoked_snapshot, new_request, shared_plan, now=1800.0
    )
    assert denied.status == "denied"
    assert denied.code == "stale_policy"

    # Operator cleanup/reconciliation remains available after revocation and
    # releases the charge exactly once.
    terminal = manager.store.record_terminal(
        shared.job_id, "operator_cleanup", now=1801.0
    )
    assert terminal.state == jobs.TERMINAL
    assert terminal.charged is False
    assert [r for r in manager.store.scan() if r.state != jobs.TERMINAL] == []
    again = manager.store.record_terminal(shared.job_id, "operator_cleanup", now=1802.0)
    assert again.charged is False
    assert len(manager.store.scan()) == 1


def test_q01_pool_lock_is_released_before_scheduler_network_wait(tmp_path):
    cfg, snapshot = snapshot_for(base_managed_raw())
    store = JobStore(tmp_path / "state")
    observed: dict[str, object] = {}

    class InspectingScheduler(ManagedScheduler):
        def submit(self, record):
            observed["locks"] = list(
                (store.locks_dir).glob("pool-*.lock")
            )
            observed["submission_status"] = (
                store.load_submission(record.job_id) or {}
            ).get("status")
            return super().submit(record)

    scheduler = InspectingScheduler()
    manager = JobManager(store, scheduler, QuotaManager({}, default_limit=100))
    request = PlanInput(
        principal="A", target="rosi", queue="short", request_id="no-lock-io"
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    record = asyncio.run(manager.submit_managed(plan, request, snapshot))
    assert record.state == jobs.PENDING
    assert observed["locks"] == []
    assert observed["submission_status"] == "submitting"


def test_admin_shared_work_uses_creator_bucket_without_client_limits(tmp_path):
    raw = base_managed_raw()
    raw["clients"]["admin"] = {
        "token": "token-admin",
        "admin": True,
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
        "resource_limits": {"site": {"max-total-nodes": 1}},
    }
    cfg, snapshot = snapshot_for(raw)
    assert cfg.clients["admin"].may_access("rosi") is True
    assert cfg.clients["admin"].admin is True
    assert dict(cfg.clients["admin"].slurm_policy.resource_limits) == {}
    assert snapshot.clients["admin"].resource_limits == {}
    assert cfg.clients["admin"].slurm_policy.access["rosi"].shared_create is True
    assert jobs._owner_bucket_for(snapshot, "admin", "shared") == "admin"
    assert jobs._owner_bucket_for(snapshot, "operator", "shared") == (
        jobs.OPERATOR_BUCKET
    )
    assert jobs._owner_bucket_for(snapshot, "@operator", "shared") == (
        jobs.OPERATOR_BUCKET
    )

    scheduler = ManagedScheduler()
    manager = JobManager(
        JobStore(tmp_path / "state"),
        scheduler,
        QuotaManager({}, default_limit=100),
    )
    private_request = PlanInput(
        principal="admin",
        target="rosi",
        queue="short",
        request_id="admin-private",
    )
    private_plan = resolve_effective_plan(
        snapshot, private_request, mode="submit"
    )
    private = asyncio.run(
        manager.submit_managed(private_plan, private_request, snapshot)
    )
    assert private.owner_bucket == "admin"
    assert private.state == jobs.PENDING

    shared_request = PlanInput(
        principal="admin",
        target="rosi",
        kind="shared",
        queue=None,
        request_id="admin-shared",
    )
    shared_plan = resolve_effective_plan(
        snapshot, shared_request, mode="shared_create"
    )
    shared = asyncio.run(
        manager.submit_managed(shared_plan, shared_request, snapshot)
    )
    assert shared.owner_bucket == "admin"
    assert shared.state == jobs.PENDING
    assert scheduler.submit_calls == 2
    assert len(manager.store.scan()) == 2


def test_operator_cleanup_bucket_unchanged(tmp_path):
    cfg, snapshot = snapshot_for(base_managed_raw())
    assert jobs._owner_bucket_for(snapshot, "operator", "private") == (
        jobs.OPERATOR_BUCKET
    )
    # Operator cleanup rate capacity is independent of agent buckets and
    # principal ledger labels stay preserved on existing records.
    limiter = jobs.RateLimiter(
        tmp_path / "state", snapshot, operator_reserve=2
    )
    assert limiter.consume(
        "site", "operator", "submissions", 1, now=100.0
    ).allowed
    assert limiter.consume(
        "site", "operator", "submissions", 1, now=101.0
    ).allowed
    blocked = limiter.consume(
        "site", "operator", "submissions", 1, now=102.0
    )
    assert blocked.allowed is False
    assert blocked.retry_after is not None
    assert limiter.consume(
        "site", "A", "submissions", 1, now=102.0
    ).allowed


def test_reserved_operator_principal_requires_explicit_admin(tmp_path):
    cfg, snapshot = snapshot_for(base_managed_raw())
    # No configured client carries the reserved id: the internal pseudo
    # principal keeps the reserved operator bucket and reserve.
    assert jobs.operator_principal_allowed(snapshot, "operator") is True
    internal = jobs.RateLimiter(
        tmp_path / "internal", snapshot, operator_reserve=1
    )
    assert internal.consume(
        "site", "operator", "submissions", 1, now=100.0
    ).allowed
    assert not internal.consume(
        "site", "operator", "submissions", 1, now=101.0
    ).allowed

    # A hand-built non-admin client named operator must not inherit the
    # reserved bucket or reserve by name alone.
    operator_cfg = ClientConfig(
        client_id="operator",
        token_sha256=hash_token("operator-token"),
        targets=("rosi",),
        admin=False,
        config_version=2,
    )
    denied_cfg = dataclasses.replace(
        cfg,
        clients={**cfg.clients, "operator": operator_cfg},
        policy_snapshot=None,
    )
    denied_snapshot = build_policy_snapshot(denied_cfg)
    assert jobs.operator_principal_allowed(denied_snapshot, "operator") is False
    denied = jobs.RateLimiter(
        tmp_path / "denied", denied_snapshot, operator_reserve=1
    )
    assert denied.consume(
        "site", "operator", "submissions", 1, now=100.0
    ).allowed
    assert denied.consume(
        "site", "operator", "submissions", 1, now=101.0
    ).allowed

    # Explicit admin=true with the reserved id restores the operator reserve.
    admin_cfg = dataclasses.replace(
        denied_cfg,
        clients={
            **denied_cfg.clients,
            "operator": dataclasses.replace(operator_cfg, admin=True),
        },
        policy_snapshot=None,
    )
    admin_snapshot = build_policy_snapshot(admin_cfg)
    assert jobs.operator_principal_allowed(admin_snapshot, "operator") is True
    explicit = jobs.RateLimiter(
        tmp_path / "explicit", admin_snapshot, operator_reserve=1
    )
    assert explicit.consume(
        "site", "operator", "submissions", 1, now=100.0
    ).allowed
    assert not explicit.consume(
        "site", "operator", "submissions", 1, now=101.0
    ).allowed


def test_usage_report_private_counts_and_hidden_queues(tmp_path):
    cfg, snapshot = snapshot_for(base_managed_raw())
    assert snapshot.config_version == 2
    store = JobStore(tmp_path / "state")
    for owner, state, queue, kind in (
        ("A", jobs.PENDING, "short", "private"),
        ("A", jobs.READY, "long", "private"),
        ("A", jobs.TERMINAL, "short", "private"),
        ("A", jobs.PENDING, "short", "shared"),
        ("B", jobs.PENDING, "short", "private"),
    ):
        store.save_record(
            JobRecord(
                job_id=jobs.new_job_id(),
                request_id=f"legacy-usage-{jobs.new_job_id()}",
                owner_client_id=owner,
                target="rosi",
                kind=kind,
                state=state,
                schema_version=3,
                queue=queue,
            )
        )
    report = jobs.usage_report(snapshot, store.scan(), "A", "rosi")
    assert set(report) == {"target", "queues", "environments"}
    assert report["target"] == {
        "max_jobs": 2,
        "effective_max_jobs": 2,
        "used": 2,
        "remaining": 0,
        "writable_concurrency": 1,
        "active_writers": 1,
        "queued_writers": 0,
    }
    assert set(report["queues"]) == {"short", "long"}
    assert report["queues"]["short"]["max_jobs"] == 5
    assert report["queues"]["short"]["effective_max_jobs"] == 2
    assert report["queues"]["short"]["used"] == 1
    assert report["queues"]["long"]["used"] == 1
    assert report["environments"] == {}

    # B only sees its allowed queue and never A's hidden queue metadata.
    report_b = jobs.usage_report(snapshot, store.scan(), "B", "rosi")
    assert set(report_b["queues"]) == {"short"}
    assert report_b["target"]["max_jobs"] == 1
    assert report_b["target"]["used"] == 1


# ---------------------------------------------------------------------------
# Revision CAS and state-transition serialization
# ---------------------------------------------------------------------------


def _hardening_manager(root, scheduler, *, default_limit=2):
    store = JobStore(root / "state")
    quota = QuotaManager(
        {},
        default_limit=default_limit,
        snapshot=store.scan,
        guard=store.quota_lock,
    )
    return JobManager(store, scheduler, quota), store, quota


@pytest.mark.asyncio
async def test_poll_vs_stop_cas_preserves_stopping_and_terminal_precedence(
    tmp_path,
):
    class DelayedScheduler:
        def __init__(self):
            self.next_id = 1000
            self.states = {}
            self.cancels = []
            self.entered = asyncio.Event()
            self.release = asyncio.Event()

        def submit(self, record):
            self.next_id += 1
            slurm_id = str(self.next_id)
            self.states[slurm_id] = "PENDING"
            return slurm_id

        async def query(self, record):
            self.entered.set()
            await self.release.wait()
            return self.states.get(record.slurm_job_id)

        async def cancel(self, record):
            self.cancels.append(record.job_id)

    scheduler = DelayedScheduler()
    manager, store, quota = _hardening_manager(tmp_path, scheduler)
    record = await manager.submit(request("poll-stop-race"))
    scheduler.states[record.slurm_job_id] = "RUNNING"

    poll_task = asyncio.create_task(manager.poll(record.job_id))
    await scheduler.entered.wait()
    stopped = await manager.stop(record.job_id)
    assert stopped.state == jobs.STOPPING
    assert scheduler.cancels == [record.job_id]
    stopping_revision = stopped.revision

    # Release the stale RUNNING reply: CAS must discard it instead of
    # reverting STOPPING to STARTING or publishing an endpoint.
    scheduler.release.set()
    polled = await asyncio.wait_for(poll_task, timeout=5)
    disk = store.load_record(record.job_id)
    assert polled.state == jobs.STOPPING
    assert disk.state == jobs.STOPPING
    assert disk.scheduler_state == "CANCELLING"
    assert disk.revision == stopping_revision
    assert disk.container_endpoint is None and disk.relay_endpoint is None
    assert store.load_ready(record.job_id) is None
    assert store.load_relay(record.job_id) is None
    assert quota.counted("agent", "hal") == 1

    # Definitive terminal evidence leaves STOPPING and releases exactly once.
    scheduler.states[record.slurm_job_id] = "CANCELLED by 1000"
    terminal = await manager.poll(record.job_id)
    assert terminal.state == jobs.TERMINAL
    assert terminal.charged is False
    assert terminal.terminal_reason == "scheduler_cancelled"
    assert quota.counted("agent", "hal") == 0
    terminal_revision = terminal.revision
    again = await manager.poll(record.job_id)
    assert again.state == jobs.TERMINAL
    assert again.revision == terminal_revision
    assert quota.counted("agent", "hal") == 0


@pytest.mark.asyncio
async def test_poll_vs_terminal_reconciliation_stale_reply_no_revert(
    tmp_path,
):
    class TwoCallScheduler:
        def __init__(self):
            self.calls = 0
            self.entered = asyncio.Event()
            self.release = asyncio.Event()

        def submit(self, record):
            return "2000"

        async def query(self, record):
            self.calls += 1
            if self.calls == 1:
                self.entered.set()
                await self.release.wait()
                return "RUNNING"
            return "COMPLETED"

        async def cancel(self, record):
            return None

    scheduler = TwoCallScheduler()
    manager, store, quota = _hardening_manager(tmp_path, scheduler)
    record = await manager.submit(request("poll-terminal-race"))

    stale_task = asyncio.create_task(manager.poll(record.job_id))
    await scheduler.entered.wait()
    terminal_reply = await manager.poll(record.job_id)
    assert terminal_reply.state == jobs.TERMINAL
    assert terminal_reply.charged is False
    terminal_revision = terminal_reply.revision
    assert quota.counted("agent", "hal") == 0

    scheduler.release.set()
    stale = await asyncio.wait_for(stale_task, timeout=5)
    assert stale.state == jobs.TERMINAL
    disk = store.load_record(record.job_id)
    assert disk.state == jobs.TERMINAL
    assert disk.terminal_reason == "scheduler_completed"
    assert disk.scheduler_state == "COMPLETED"
    assert disk.revision == terminal_revision
    assert disk.charged is False
    assert disk.container_endpoint is None and disk.relay_endpoint is None
    assert store.load_ready(record.job_id) is None
    assert quota.counted("agent", "hal") == 0


@pytest.mark.asyncio
async def test_attach_vs_stop_generation_fence_and_no_stale_endpoint(
    tmp_path,
):
    scheduler = ManagedScheduler()
    manager, store, quota = _hardening_manager(
        tmp_path, scheduler, default_limit=4
    )
    record = await manager.submit(request("attach-stop"))
    scheduler.states[record.slurm_job_id] = "RUNNING"
    starting = await manager.poll(record.job_id)
    assert starting.state == jobs.STARTING

    # mark_ready publishes endpoint and keeps authenticated separate.
    ready = await manager.mark_ready(
        record.job_id,
        node="node-1",
        container_endpoint="10.0.0.1:2222",
        relay_endpoint="127.0.0.1:31001",
        generation=1,
    )
    assert ready.state == jobs.READY
    readiness = jobs.job_readiness(ready)
    assert readiness.scheduler_running is True
    assert readiness.endpoint_published is True
    assert readiness.authenticated_ready is False
    assert quota.counted("agent", "hal") == 1

    authenticated = await manager.mark_authenticated(
        record.job_id, generation=1
    )
    assert jobs.job_readiness(authenticated).authenticated_ready is True

    # A stale (equal/older) reattach generation is rejected and leaves the
    # published endpoint untouched.
    with pytest.raises(jobs.JobError) as excinfo:
        await manager.reattach_ready(
            record.job_id,
            relay_endpoint="127.0.0.1:31002",
            generation=1,
        )
    assert str(excinfo.value) == "stale_generation"
    assert store.load_record(record.job_id).relay_endpoint == "127.0.0.1:31001"

    reattached = await manager.reattach_ready(
        record.job_id,
        node="node-2",
        relay_endpoint="127.0.0.1:31002",
        generation=2,
    )
    assert reattached.generation == 2
    assert reattached.relay_endpoint == "127.0.0.1:31002"
    # New endpoint must authenticate again.
    assert reattached.auth_verified is False
    assert reattached.auth_verified_at is None
    assert jobs.job_readiness(reattached).authenticated_ready is False

    # Stop wins over any late attach/mark_ready publication.
    stopped = await manager.stop(record.job_id)
    assert stopped.state == jobs.STOPPING
    ready_payload = store.load_ready(record.job_id)
    ready_bytes = json.dumps(ready_payload, sort_keys=True)
    with pytest.raises(jobs.IllegalTransition):
        await manager.mark_ready(
            record.job_id,
            node="stale-node",
            container_endpoint="10.0.0.9:2222",
            relay_endpoint="127.0.0.1:31999",
            generation=3,
        )
    after = store.load_record(record.job_id)
    assert after.state == jobs.STOPPING
    assert after.relay_endpoint == "127.0.0.1:31002"
    assert json.dumps(store.load_ready(record.job_id), sort_keys=True) == ready_bytes
    readiness_after = jobs.job_readiness(after)
    assert readiness_after.endpoint_published is False
    assert readiness_after.authenticated_ready is False
    assert quota.counted("agent", "hal") == 1

    scheduler.states[record.slurm_job_id] = "CANCELLED"
    terminal = await manager.poll(record.job_id)
    assert terminal.state == jobs.TERMINAL
    assert quota.counted("agent", "hal") == 0
    with pytest.raises(jobs.IllegalTransition):
        await manager.mark_ready(
            record.job_id, node="dead", relay_endpoint="127.0.0.1:32000"
        )


def _cas_worker(state_root, job_id, start_event, done_event, result_queue):
    store = JobStore(state_root)
    if not start_event.wait(10):
        return
    def mutate(current):
        current.state = jobs.STARTING
        current.node = "child-node"
        return current
    update = store.mutate_record(
        job_id, expected_revision=0, mutate=mutate, now=200.0
    )
    result_queue.put(
        (
            update.applied,
            update.conflict,
            update.record.revision,
            update.record.state,
            update.record.node,
        )
    )
    done_event.set()


def test_cross_process_mutate_record_compare_and_set(tmp_path):
    root = tmp_path / "state"
    store = JobStore(root)
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="cas-cross-process",
        owner_client_id="agent",
        target="hal",
        kind="private",
        state=jobs.PENDING,
    )
    store.save_record(record)
    assert record.revision == 0

    ctx = multiprocessing.get_context("fork")
    start_event = ctx.Event()
    done_event = ctx.Event()
    result_queue = ctx.Queue()
    proc = ctx.Process(
        target=_cas_worker,
        args=(str(root), record.job_id, start_event, done_event, result_queue),
    )
    proc.start()
    try:
        start_event.set()
        assert done_event.wait(10)
        child = result_queue.get(timeout=10)
    finally:
        proc.join(timeout=10)
    assert proc.exitcode == 0
    assert child == (True, False, 1, jobs.STARTING, "child-node")

    # Parent loaded the record at revision 0; its CAS must conflict without
    # overwriting the child's transition.
    def mutate(current):
        current.state = jobs.TERMINAL
        current.node = "parent-node"
        return current

    update = store.mutate_record(
        record.job_id, expected_revision=0, mutate=mutate, now=201.0
    )
    assert update.applied is False
    assert update.conflict is True
    assert update.record.revision == 1
    assert update.record.state == jobs.STARTING
    assert update.record.node == "child-node"
    disk = JobStore(root).load_record(record.job_id)
    assert disk.revision == 1
    assert disk.state == jobs.STARTING
    assert disk.node == "child-node"


# ---------------------------------------------------------------------------
# shared creation is not gated by private target/queue/environment slots
# ---------------------------------------------------------------------------


def test_shared_creation_allowed_with_private_slots_full_and_preview_parity(
    tmp_path,
):
    raw = base_managed_raw()
    access = raw["clients"]["A"]["access"]["rosi"]
    access["max-jobs"] = 1
    access["queues"]["short"]["max-jobs"] = 1
    access["environment-limits"] = {"dev": 1}
    raw["clients"]["A"]["resource_limits"]["site"]["max-active-jobs"] = 4
    raw["resource_pools"]["site"]["max-active-jobs"] = 4
    cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "state")
    scheduler = ManagedScheduler()
    manager = JobManager(
        store, scheduler, QuotaManager({}, default_limit=100)
    )
    private_req = PlanInput(
        principal="A",
        target="rosi",
        queue="short",
        environment="dev",
        request_id="private-fills-slots",
    )
    private_plan = resolve_effective_plan(
        snapshot, private_req, mode="submit"
    )
    private = asyncio.run(
        manager.submit_managed(private_plan, private_req, snapshot)
    )
    assert private.state == jobs.PENDING
    assert private.environment == "dev"
    report_before = jobs.usage_report(
        snapshot, store.scan(), "A", "rosi"
    )
    assert report_before["target"]["used"] == 1

    shared_req = PlanInput(
        principal="A",
        target="rosi",
        kind="shared",
        queue=None,
        request_id="shared-with-private-full",
    )
    shared_plan = resolve_effective_plan(
        snapshot, shared_req, mode="shared_create"
    )
    preview_plan = resolve_effective_plan(
        snapshot, shared_req, mode="preview"
    )
    assert preview_plan.queue == shared_plan.queue
    assert preview_plan.environment == shared_plan.environment
    assert preview_plan.resources == shared_plan.resources
    shared = asyncio.run(
        manager.submit_managed(shared_plan, shared_req, snapshot)
    )
    assert shared.kind == "shared"
    assert shared.state == jobs.PENDING
    assert shared.charged is True
    # Shared work does not consume the displayed private counters, while both
    # records remain charged once in durable state.
    report_after = jobs.usage_report(
        snapshot, store.scan(), "A", "rosi"
    )
    assert report_after["target"]["used"] == 1
    assert report_after["queues"]["short"]["used"] == 1
    assert report_after["environments"]["dev"]["used"] == 1
    active = [
        record
        for record in store.scan()
        if record.state != jobs.TERMINAL and record.charged
    ]
    assert len(active) == 2
    assert scheduler.submit_calls == 2


# ---------------------------------------------------------------------------
# stop rechecks durable terminal state around awaits
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_stop_skips_scancel_when_terminal_transition_wins_before_cancel(
    tmp_path,
):
    class PausingQuota(QuotaManager):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.stop_entered = asyncio.Event()
            self.stop_resume = asyncio.Event()
            self._paused = False

        async def mark(self, job_id, state, *, definitive=False):
            result = await super().mark(
                job_id, state, definitive=definitive
            )
            if state == jobs.STOPPING and not self._paused:
                self._paused = True
                self.stop_entered.set()
                await self.stop_resume.wait()
            return result

    class AsyncScheduler:
        def __init__(self):
            self.states = {}
            self.cancels = []

        async def submit(self, record):
            return "9001"

        async def query(self, record_or_id):
            sid = _scheduler_id(record_or_id)
            return self.states.get(sid)

        async def cancel(self, record_or_id):
            sid = _scheduler_id(record_or_id)
            self.cancels.append(sid)
            self.states[sid] = "CANCELLED"

    scheduler = AsyncScheduler()
    store = JobStore(tmp_path / "state")
    quota = PausingQuota({}, default_limit=2)
    manager = JobManager(store, scheduler, quota)
    record = await manager.submit(request("stop-pre-cancel"))
    scheduler.states["9001"] = "RUNNING"

    stop_task = asyncio.create_task(manager.stop(record.job_id))
    await asyncio.wait_for(quota.stop_entered.wait(), timeout=5)
    assert store.load_record(record.job_id).state == jobs.STOPPING
    scheduler.states["9001"] = "COMPLETED"
    terminal = await manager.poll(record.job_id)
    assert terminal.state == jobs.TERMINAL
    assert terminal.charged is False
    assert quota.counted("agent", "hal") == 0

    quota.stop_resume.set()
    stopped = await asyncio.wait_for(stop_task, timeout=5)
    assert stopped.state == jobs.TERMINAL
    assert scheduler.cancels == []
    assert quota.counted("agent", "hal") == 0


@pytest.mark.asyncio
async def test_stop_reloads_after_cancel_await_and_returns_terminal_state(
    tmp_path,
):
    class BlockingCancelScheduler:
        def __init__(self):
            self.states = {}
            self.cancels = []
            self.cancel_entered = asyncio.Event()
            self.cancel_resume = asyncio.Event()

        async def submit(self, record):
            return "9002"

        async def query(self, record_or_id):
            return self.states.get(_scheduler_id(record_or_id))

        async def cancel(self, record_or_id):
            sid = _scheduler_id(record_or_id)
            self.cancels.append(sid)
            self.cancel_entered.set()
            await self.cancel_resume.wait()
            self.states[sid] = "CANCELLED"

    scheduler = BlockingCancelScheduler()
    store = JobStore(tmp_path / "state")
    quota = QuotaManager({}, default_limit=2)
    manager = JobManager(store, scheduler, quota)
    record = await manager.submit(request("stop-after-cancel"))
    scheduler.states["9002"] = "RUNNING"
    stop_task = asyncio.create_task(manager.stop(record.job_id))
    await asyncio.wait_for(scheduler.cancel_entered.wait(), timeout=5)
    scheduler.states["9002"] = "COMPLETED"
    terminal = await manager.poll(record.job_id)
    assert terminal.state == jobs.TERMINAL
    assert terminal.charged is False
    scheduler.cancel_resume.set()
    stopped = await asyncio.wait_for(stop_task, timeout=5)
    assert stopped.state == jobs.TERMINAL
    assert stopped.charged is False
    assert store.load_record(record.job_id).state == jobs.TERMINAL
    assert quota.counted("agent", "hal") == 0
