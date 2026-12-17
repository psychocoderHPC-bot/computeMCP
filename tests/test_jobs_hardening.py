# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Adversarial regression tests for the four T2b audit findings.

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
import json
import socket
import threading
import time

import pytest

from compute_mcp import jobs
from compute_mcp.config import parse_config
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
    resolve_effective_plan,
)
from test_quota_concurrency import (
    ManagedScheduler,
    base_managed_raw,
    plan_for,
    snapshot_for,
)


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

    def query(self, slurm_job_id: str) -> str | None:
        with self._guard:
            return self.states.get(slurm_job_id)

    def cancel(self, slurm_job_id: str) -> None:
        with self._guard:
            self.cancel_calls += 1
            self.states[slurm_job_id] = "CANCELLED"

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


def test_p02_shared_and_private_share_queue_limit_without_bypass(tmp_path):
    raw = base_managed_raw()
    raw["clients"]["A"]["queue_limits"]["rosi"]["short"] = 1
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
        request_id="shared-q",
    )
    shared_plan = resolve_effective_plan(snapshot, shared_request, mode="shared_create")
    asyncio.run(manager.submit_managed(shared_plan, shared_request, snapshot))
    assert shared_plan.queue == "short"

    private_short = PlanInput(
        principal="A", target="rosi", queue="short", request_id="priv-short"
    )
    private_plan = resolve_effective_plan(snapshot, private_short, mode="submit")
    with pytest.raises(AdmissionDenied) as excinfo:
        asyncio.run(
            manager.submit_managed(private_plan, private_short, snapshot)
        )
    assert excinfo.value.code == "queue_quota_exceeded"
    assert scheduler.submit_calls == 1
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
    revoked_raw["clients"]["A"]["shared_create"]["rosi"] = False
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


def test_p02_profiled_target_rejects_raw_parameters_in_job_request(tmp_path):
    cfg, snapshot = snapshot_for(base_managed_raw())
    store = JobStore(tmp_path / "state")
    request = PlanInput(
        principal="A", target="rosi", queue="short", request_id="raw-params"
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    for parameters in (
        {"wrap": "true"},
        {"sbatch-script": "x"},
        {"set": {"wrap": "true"}},
        {"set": {"nodes": 1}, "wrap": "true"},
    ):
        denied = store.reserve_intent(
            snapshot,
            JobRequest(
                client_id="A",
                target="rosi",
                request_id="raw-params",
                parameters=parameters,
            ),
            plan,
            now=1900.0,
        )
        assert denied.status == "denied"
        assert denied.code == "raw_parameters_denied"
    assert store.scan() == []
    # The closed typed ``set`` spelling remains acceptable.
    accepted = store.reserve_intent(
        snapshot,
        JobRequest(
            client_id="A",
            target="rosi",
            request_id="raw-params",
            parameters={"set": {"nodes": 1}},
        ),
        plan,
        now=1901.0,
    )
    assert accepted.status == "reserved"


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


def test_r13_admin_shared_work_uses_creator_bucket_and_limits(tmp_path):
    raw = base_managed_raw()
    raw["clients"]["admin"] = {
        "token": "token-admin",
        "targets": ["*"],
        "job_limits": {"rosi": 2},
        "allowed_queues": {"rosi": ["short", "long"]},
        "shared_create": {"rosi": True},
        "resource_limits": {"site": {"max-total-nodes": 1}},
    }
    cfg, snapshot = snapshot_for(raw)
    assert cfg.clients["admin"].allow_all is True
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
    with pytest.raises(AdmissionDenied) as excinfo:
        asyncio.run(
            manager.submit_managed(shared_plan, shared_request, snapshot)
        )
    assert excinfo.value.code == "client_quota_exceeded"
    assert scheduler.submit_calls == 1
    assert len(manager.store.scan()) == 1


def test_r13_operator_cleanup_bucket_unchanged(tmp_path):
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


def test_usage_report_legacy_target_private_counts_and_hidden_queues(tmp_path):
    cfg, snapshot = snapshot_for(base_managed_raw())
    assert snapshot.config_version == 1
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
                schema_version=2,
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
    }
    assert set(report["queues"]) == {"short", "long"}
    assert report["queues"]["short"]["max_jobs"] == 5
    assert report["queues"]["short"]["used"] == 1
    assert report["queues"]["long"]["used"] == 1
    assert report["environments"] == {}

    # B only sees its allowed queue and never A's hidden queue metadata.
    report_b = jobs.usage_report(snapshot, store.scan(), "B", "rosi")
    assert set(report_b["queues"]) == {"short"}
    assert report_b["target"]["max_jobs"] == 1
    assert report_b["target"]["used"] == 1
