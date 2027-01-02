# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Crash-window and restart-reconciliation tests for the durable job registry.

Each test drives the manager into a specific crash window, throws away the
in-memory manager, and starts a new one against the same state root.  The
scheduler is a stateful fake so the tests can prove that recovery never issues
a second ``sbatch`` and never calls ``scancel`` during teardown.
"""

from __future__ import annotations

import asyncio
import copy
import errno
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
    AdmissionDenied,
    JobManager,
    JobRecord,
    JobRequest,
    JobStore,
    QuotaManager,
    QuotaExceeded,
    SubmissionUncertain,
)
from compute_mcp.slurm_policy import PlanInput, resolve_effective_plan
from test_quota_concurrency import (
    ManagedScheduler,
    base_managed_raw,
    managed_manager,
    plan_for,
    snapshot_for,
)


def _scheduler_id(reference):
    if isinstance(reference, JobRecord):
        return reference.slurm_job_id
    return str(reference)


class SimulatedCrash(RuntimeError):
    """Process death at a named persistence boundary."""


class CrashAt:
    def __init__(self, point: str) -> None:
        self.point = point

    def __call__(self, phase: str, record: JobRecord) -> None:
        if phase == self.point:
            raise SimulatedCrash(phase)


class FakeScheduler:
    def __init__(self) -> None:
        self._next = 500
        self.jobs: dict[str, str] = {}
        self.tokens: dict[str, str] = {}
        self.states: dict[str, str] = {}
        self.submit_calls = 0
        self.cancel_calls = 0
        self.query_calls = 0
        self.accept_then_raise: BaseException | None = None

    def submit(self, record: JobRecord) -> str:
        self.submit_calls += 1
        self._next += 1
        slurm_id = str(self._next)
        self.jobs[slurm_id] = record.correlation_token
        self.tokens[record.correlation_token] = slurm_id
        self.states[slurm_id] = "PENDING"
        if self.accept_then_raise is not None:
            raise self.accept_then_raise
        return slurm_id

    def query(self, record_or_slurm_job_id) -> str | None:
        self.query_calls += 1
        return self.states.get(_scheduler_id(record_or_slurm_job_id))

    def cancel(self, record_or_slurm_job_id) -> None:
        self.cancel_calls += 1
        self.states[_scheduler_id(record_or_slurm_job_id)] = "CANCELLED"

    def find_by_token(self, token: str) -> str | None:
        return self.tokens.get(token)

    def set_state(self, slurm_job_id: str, state: str) -> None:
        self.states[slurm_job_id] = state


class NoTokenLookupScheduler(FakeScheduler):
    find_by_token = None  # type: ignore[assignment]


def build(tmp_path, scheduler=None, *, phase_hook=None, limits=None):
    scheduler = scheduler or FakeScheduler()
    store = JobStore(tmp_path / "state")
    quota = QuotaManager(
        limits or {},
        snapshot=store.scan,
        guard=store.quota_lock,
    )
    manager = JobManager(store, scheduler, quota, phase_hook=phase_hook)
    return manager, scheduler, store, quota


def request(request_id="req", *, kind="private", **params):
    return JobRequest(
        client_id="agent",
        target="hal",
        request_id=request_id,
        kind=kind,
        parameters=dict(params),
    )


@pytest.mark.asyncio
async def test_crash_before_submit_keeps_reservation_and_never_submits(tmp_path):
    scheduler = FakeScheduler()
    manager, scheduler, store, quota = build(
        tmp_path, scheduler, phase_hook=CrashAt("before_submit")
    )
    with pytest.raises(SimulatedCrash):
        await manager.submit(request("pre-submit"))

    assert scheduler.submit_calls == 0
    record = store.find_by_request_id("pre-submit")
    assert record.state == jobs.SUBMITTING
    assert record.slurm_job_id is None
    assert store.load_submission(record.job_id)["status"] == "intent"
    assert quota.counted("agent", "hal") == 1

    restarted, scheduler, store, quota = build(tmp_path, scheduler)
    report = await restarted.reconcile_all()
    recovered = store.load_record(record.job_id)
    assert recovered.state == jobs.SUBMISSION_UNKNOWN
    assert report.uncertain == 1
    assert scheduler.submit_calls == 0
    assert quota.counted("agent", "hal") == 1

    with pytest.raises(QuotaExceeded):
        await restarted.submit(request("another"))
    assert scheduler.submit_calls == 0


@pytest.mark.asyncio
async def test_crash_after_accept_before_persist_recovers_by_token(tmp_path):
    scheduler = FakeScheduler()
    manager, scheduler, store, quota = build(
        tmp_path, scheduler, phase_hook=CrashAt("after_submit_accept")
    )
    with pytest.raises(SimulatedCrash):
        await manager.submit(request("accepted-lost"))

    assert scheduler.submit_calls == 1
    assert scheduler.tokens
    on_disk = store.find_by_request_id("accepted-lost")
    assert on_disk.slurm_job_id is None
    assert quota.counted("agent", "hal") == 1

    restarted, scheduler, store, quota = build(tmp_path, scheduler)
    report = await restarted.reconcile_all()
    recovered = store.load_record(on_disk.job_id)
    slurm_id = next(iter(scheduler.tokens.values()))
    assert recovered.slurm_job_id == slurm_id
    assert recovered.state == jobs.PENDING
    assert report.recovered == 1
    assert scheduler.submit_calls == 1
    assert quota.counted("agent", "hal") == 1


@pytest.mark.asyncio
async def test_crash_after_persist_before_ready_reconciles_by_id(tmp_path):
    scheduler = FakeScheduler()
    manager, scheduler, store, _ = build(
        tmp_path, scheduler, phase_hook=CrashAt("after_submit_persist")
    )
    with pytest.raises(SimulatedCrash):
        await manager.submit(request("persisted"))

    record = store.find_by_request_id("persisted")
    assert record.state == jobs.PENDING
    assert record.slurm_job_id is not None
    scheduler.set_state(record.slurm_job_id, "RUNNING")

    restarted, scheduler, store, quota = build(tmp_path, scheduler)
    report = await restarted.reconcile_all()
    recovered = store.load_record(record.job_id)
    assert recovered.state == jobs.STARTING
    assert recovered.scheduler_state == "RUNNING"
    assert report.active == 1
    assert scheduler.submit_calls == 1
    assert quota.counted("agent", "hal") == 1


@pytest.mark.asyncio
async def test_crash_after_ready_before_response_restores_endpoints(tmp_path):
    scheduler = FakeScheduler()

    class ReadyCrash(CrashAt):
        def __call__(self, phase, record):
            if phase == "after_ready_publish":
                raise SimulatedCrash(phase)

    manager, scheduler, store, _ = build(tmp_path, scheduler, phase_hook=ReadyCrash("x"))
    record = await manager.submit(request("ready-crash"))
    with pytest.raises(SimulatedCrash):
        await manager.mark_ready(
            record.job_id,
            node="node-17",
            container_endpoint="10.0.0.7:2222",
            relay_endpoint="127.0.0.1:31055",
            relay_pid=4242,
            generation=4,
        )

    restarted, scheduler, store, _ = build(tmp_path, scheduler)
    loaded = store.load_record(record.job_id)
    assert loaded.state == jobs.READY
    assert loaded.node == "node-17"
    assert loaded.container_endpoint == "10.0.0.7:2222"
    assert loaded.relay_endpoint == "127.0.0.1:31055"
    assert loaded.relay_host == "127.0.0.1"
    assert loaded.relay_port == 31055
    assert loaded.relay_pid == 4242
    assert loaded.generation == 4
    assert store.load_ready(record.job_id)["node"] == "node-17"

    # A retry of the same request returns the ready job; it does not resubmit.
    retried = await restarted.submit(request("ready-crash"))
    assert retried.job_id == record.job_id
    assert retried.state == jobs.READY
    assert scheduler.submit_calls == 1

    await restarted.reconcile_all()
    assert store.load_record(record.job_id).state == jobs.READY


@pytest.mark.asyncio
async def test_ambiguous_submit_marks_unknown_and_never_resubmits(tmp_path):
    scheduler = FakeScheduler()
    scheduler.accept_then_raise = RuntimeError("lost scheduler acknowledgement")
    manager, scheduler, store, quota = build(tmp_path, scheduler)
    with pytest.raises(SubmissionUncertain):
        await manager.submit(request("ambiguous"))

    record = store.find_by_request_id("ambiguous")
    assert record.state == jobs.SUBMISSION_UNKNOWN
    assert record.slurm_job_id is None
    assert store.load_submission(record.job_id)["status"] == "unknown"
    assert scheduler.submit_calls == 1
    assert quota.counted("agent", "hal") == 1

    restarted, scheduler, store, quota = build(tmp_path, scheduler)
    report = await restarted.reconcile_all()
    recovered = store.load_record(record.job_id)
    assert recovered.state == jobs.PENDING
    assert recovered.slurm_job_id is not None
    assert report.recovered == 1
    assert scheduler.submit_calls == 1
    assert scheduler.cancel_calls == 0
    assert quota.counted("agent", "hal") == 1


@pytest.mark.asyncio
async def test_reconcile_confirmed_terminal_releases_quota(tmp_path):
    scheduler = FakeScheduler()
    manager, scheduler, store, quota = build(tmp_path, scheduler)
    record = await manager.submit(request("terminal"))

    scheduler.set_state(record.slurm_job_id, "COMPLETED")
    restarted, scheduler, store, quota = build(tmp_path, scheduler)
    report = await restarted.reconcile_all()

    recovered = store.load_record(record.job_id)
    assert recovered.state == jobs.TERMINAL
    assert recovered.terminal_reason == "scheduler_completed"
    assert store.load_terminal(record.job_id)["reason"] == "scheduler_completed"
    assert report.terminal == 1
    assert quota.counted("agent", "hal") == 0


@pytest.mark.asyncio
async def test_missing_scheduler_entry_stays_uncertain_and_holds_slot(tmp_path):
    scheduler = FakeScheduler()
    manager, scheduler, store, quota = build(tmp_path, scheduler)
    record = await manager.submit(request("missing"))
    scheduler.states.clear()

    restarted, scheduler, store, quota = build(tmp_path, scheduler)
    report = await restarted.reconcile_all()
    recovered = store.load_record(record.job_id)
    assert recovered.state == jobs.PENDING  # missing squeue proves nothing
    assert report.uncertain == 1
    assert quota.counted("agent", "hal") == 1
    assert scheduler.cancel_calls == 0


@pytest.mark.asyncio
async def test_reconcile_recovers_id_from_scheduler_file_window(tmp_path):
    store = JobStore(tmp_path / "state")
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="window",
        owner_client_id="agent",
        target="hal",
        kind="private",
    )
    store.save_record(record)
    store.save_scheduler(
        record.job_id,
        {"slurm_job_id": "777", "cluster": "site", "scheduler_state": None},
    )
    scheduler = FakeScheduler()
    scheduler.states["777"] = "RUNNING"

    restarted, scheduler, store, _ = build(tmp_path, scheduler)
    report = await restarted.reconcile_all()
    recovered = store.load_record(record.job_id)
    assert recovered.slurm_job_id == "777"
    assert recovered.state == jobs.STARTING
    assert report.recovered == 1
    assert scheduler.submit_calls == 0


@pytest.mark.asyncio
async def test_restart_restores_quota_for_private_and_shared(tmp_path):
    scheduler = FakeScheduler()
    manager, scheduler, store, quota = build(tmp_path, scheduler)
    private = await manager.submit(request("p", kind="private"))
    shared = await manager.submit(request("s", kind="shared"))

    restarted, scheduler, store, quota = build(tmp_path, scheduler)
    await restarted.reconcile_all()
    assert quota.counted("agent", "hal") == 1
    with pytest.raises(QuotaExceeded):
        await restarted.submit(request("p2", kind="private"))
    # Shared submissions remain free.
    again = await restarted.submit(request("s2", kind="shared"))
    assert again.kind == "shared"
    assert {private.job_id, shared.job_id}.issubset(
        {item.job_id for item in store.scan()}
    )


@pytest.mark.asyncio
async def test_no_token_lookup_leaves_uncertain_record_and_slot(tmp_path):
    scheduler = NoTokenLookupScheduler()
    manager, scheduler, store, quota = build(
        tmp_path, scheduler, phase_hook=CrashAt("after_submit_accept")
    )
    with pytest.raises(SimulatedCrash):
        await manager.submit(request("no-lookup"))

    restarted, scheduler, store, quota = build(tmp_path, scheduler)
    report = await restarted.reconcile_all()
    record = store.find_by_request_id("no-lookup")
    assert record.state == jobs.SUBMISSION_UNKNOWN
    assert report.uncertain == 1
    assert scheduler.submit_calls == 1
    assert quota.counted("agent", "hal") == 1


@pytest.mark.asyncio
async def test_restart_never_cancels_or_resubmits(tmp_path):
    scheduler = FakeScheduler()
    manager, scheduler, store, quota = build(tmp_path, scheduler)
    record = await manager.submit(request("stable"))
    await manager.mark_ready(record.job_id, node="n", relay_endpoint="r:1")

    restarted, scheduler, store, quota = build(tmp_path, scheduler)
    await restarted.reconcile_all()
    await restarted.shutdown()
    assert scheduler.submit_calls == 1
    assert scheduler.cancel_calls == 0
    assert quota.counted("agent", "hal") == 1


@pytest.mark.asyncio
async def test_reattach_ready_refreshes_endpoint_and_keeps_owner(tmp_path):
    scheduler = FakeScheduler()
    manager, scheduler, store, quota = build(tmp_path, scheduler)
    record = await manager.submit(request("reattach", kind="private"))
    await manager.mark_ready(
        record.job_id,
        node="node-1",
        container_endpoint="10.0.0.1:2222",
        relay_endpoint="127.0.0.1:31001",
        generation=1,
    )
    refreshed = await manager.reattach_ready(
        record.job_id,
        node="node-2",
        container_endpoint="10.0.0.2:2222",
        relay_endpoint="127.0.0.1:31002",
        relay_pid=777,
        generation=2,
    )
    assert refreshed.state == jobs.READY
    assert refreshed.owner_client_id == "agent"
    assert refreshed.node == "node-2"
    assert refreshed.container_endpoint == "10.0.0.2:2222"
    assert refreshed.relay_endpoint == "127.0.0.1:31002"
    assert refreshed.relay_host == "127.0.0.1"
    assert refreshed.relay_port == 31002
    assert refreshed.relay_pid == 777
    assert refreshed.generation == 2
    assert store.load_record(record.job_id).owner_client_id == "agent"
    assert store.load_ready(record.job_id)["relay_endpoint"] == "127.0.0.1:31002"
    relay = store.load_relay(record.job_id)
    assert relay["endpoint"] == "127.0.0.1:31002"
    assert relay["port"] == 31002
    assert relay["generation"] == 2
    assert quota.counted("agent", "hal") == 1
    assert scheduler.submit_calls == 1
    assert scheduler.cancel_calls == 0


# ---------------------------------------------------------------------------
# Managed helpers for crash/restart/replay tests
# ---------------------------------------------------------------------------


class PersistentScheduler:
    """Stateful scheduler persisted to a JSON file (shared across processes)."""

    def __init__(self, path: str) -> None:
        self.path = Path(path)
        self.submit_calls = 0
        self.cancel_calls = 0

    def _load(self) -> dict:
        if not self.path.exists():
            return {
                "next": 500,
                "submits": 0,
                "tokens": {},
                "states": {},
            }
        return json.loads(self.path.read_text(encoding="utf-8"))

    def _save(self, state: dict) -> None:
        tmp = self.path.with_name(self.path.name + f".tmp-{os.getpid()}")
        tmp.write_text(json.dumps(state, sort_keys=True), encoding="utf-8")
        os.replace(tmp, self.path)

    def submit(self, record: JobRecord) -> str:
        state = self._load()
        state["submits"] += 1
        self.submit_calls += 1
        state["next"] += 1
        slurm_id = str(state["next"])
        state["tokens"][record.correlation_token] = slurm_id
        state["states"][slurm_id] = "PENDING"
        self._save(state)
        return slurm_id

    def query(self, record_or_slurm_job_id) -> str | None:
        slurm_job_id = _scheduler_id(record_or_slurm_job_id)
        return self._load()["states"].get(str(slurm_job_id))

    def cancel(self, record_or_slurm_job_id) -> None:
        slurm_job_id = _scheduler_id(record_or_slurm_job_id)
        self.cancel_calls += 1
        state = self._load()
        state["states"][str(slurm_job_id)] = "CANCELLED"
        self._save(state)

    def find_by_token(self, token: str) -> str | None:
        return self._load()["tokens"].get(token)

    def set_state(self, slurm_job_id: str, state: str | None) -> None:
        data = self._load()
        if state is None:
            data["states"].pop(str(slurm_job_id), None)
        else:
            data["states"][str(slurm_job_id)] = state
        self._save(data)

    @property
    def submissions(self) -> int:
        return int(self._load()["submits"])


class CrashAfterAcceptScheduler(PersistentScheduler):
    def submit(self, record: JobRecord) -> str:
        super().submit(record)
        os._exit(42)


def _crash_worker(
    mode: str,
    state_root: str,
    raw: dict,
    scheduler_path: str,
    request_id: str,
    queue: str,
    principal: str = "A",
    target: str = "rosi",
) -> None:
    snapshot = parse_config(raw).policy_snapshot
    assert snapshot is not None
    store = JobStore(state_root)
    plan_input = PlanInput(
        principal=principal,
        target=target,
        queue=queue,
        request_id=request_id,
    )
    plan = resolve_effective_plan(snapshot, plan_input, mode="submit")
    if mode == "before_persist":
        jobs.os.rename = lambda *_a, **_k: os._exit(42)
        store.reserve_intent(snapshot, plan_input, plan, now=1000.0)
        os._exit(0)
    if mode == "after_intent":
        store.reserve_intent(snapshot, plan_input, plan, now=1000.0)
        os._exit(42)
    if mode == "after_authorize":
        admission = store.reserve_intent(
            snapshot, plan_input, plan, now=1000.0
        )
        store.authorize_dispatch(
            admission.record.job_id,
            admission.dispatch_token,
            snapshot,
            now=1001.0,
        )
        os._exit(42)
    if mode == "after_accept":
        manager = JobManager(
            store,
            CrashAfterAcceptScheduler(scheduler_path),
            QuotaManager({}, default_limit=100),
        )
        asyncio.run(manager.submit_managed(plan, plan_input, snapshot))
        os._exit(0)
    raise AssertionError(f"unknown crash mode {mode!r}")


def _run_crash(tmp_path, mode, raw, request_id="crash-req", queue="short"):
    state = tmp_path / "state"
    sched_path = tmp_path / "scheduler.json"
    ctx = multiprocessing.get_context("fork")
    proc = ctx.Process(
        target=_crash_worker,
        args=(
            mode,
            str(state),
            raw,
            str(sched_path),
            request_id,
            queue,
        ),
    )
    proc.start()
    proc.join(timeout=30)
    return proc.exitcode, state, sched_path


def _active_records(store: JobStore, pool_id: str = "site"):
    return [
        record
        for record in store.scan()
        if record.state != jobs.TERMINAL
        and record.charged
        and record.pool_id == pool_id
    ]


def _single_limit_raw():
    raw = copy.deepcopy(base_managed_raw())
    raw["resource_pools"]["site"]["max-active-jobs"] = 1
    raw["clients"]["A"]["resource_limits"]["site"]["max-active-jobs"] = 1
    return raw


# ---------------------------------------------------------------------------
# Q02: replay, canonical intent and no relabeling
# ---------------------------------------------------------------------------


def test_q02_replay_after_default_change_never_relabels_or_resubmits(tmp_path):
    raw_short = copy.deepcopy(base_managed_raw())
    raw_long = copy.deepcopy(raw_short)
    raw_long["targets"]["rosi"]["slurm"]["default-queue"] = "long"
    _, snap_short = snapshot_for(raw_short)
    _, snap_long = snapshot_for(raw_long)
    assert snap_short.revision != snap_long.revision
    request = PlanInput(
        principal="A", target="rosi", queue=None, request_id="default-req"
    )
    plan_short = resolve_effective_plan(snap_short, request, mode="submit")
    plan_long = resolve_effective_plan(snap_long, request, mode="submit")
    assert plan_short.queue == "short"
    assert plan_long.queue == "long"
    # Omitted-queue intent is identical even though the resolved default moved.
    assert plan_short.intent_digest == plan_long.intent_digest
    assert plan_short.plan_digest != plan_long.plan_digest

    store = JobStore(tmp_path / "state")
    first = store.reserve_intent(
        snap_short, request, plan_short, now=100.0
    )
    assert first.status == "reserved"
    assert first.record.queue == "short"

    replay = store.reserve_intent(snap_long, request, plan_long, now=101.0)
    assert replay.status == "replay"
    assert replay.record.job_id == first.record.job_id
    assert replay.record.queue == "short"
    assert replay.record.plan_digest == plan_short.plan_digest
    assert replay.record.policy_revision == snap_short.revision
    assert len(store.scan()) == 1

    # Explicit different queue changes the canonical intent -> conflict.
    explicit = PlanInput(
        principal="A", target="rosi", queue="long", request_id="default-req"
    )
    plan_explicit = resolve_effective_plan(snap_long, explicit, mode="submit")
    conflict = store.reserve_intent(
        snap_long, explicit, plan_explicit, now=102.0
    )
    assert conflict.status == "conflict"
    assert conflict.code == "request_id_conflict"

    # Restart: a new store on the same state root still replays the old result.
    restarted = JobStore(tmp_path / "state")
    replay2 = restarted.reserve_intent(
        snap_long, request, plan_long, now=103.0
    )
    assert replay2.status == "replay"
    assert replay2.record.job_id == first.record.job_id
    assert replay2.record.queue == "short"


def test_p05_policy_revision_change_during_dispatch_pending_and_replay(tmp_path):
    raw_before = copy.deepcopy(base_managed_raw())
    raw_before["resource_pools"]["site"]["max-active-jobs"] = 2
    raw_after = copy.deepcopy(raw_before)
    raw_after["resource_pools"]["site"]["max-active-jobs"] = 1
    raw_after["clients"]["A"]["resource_limits"]["site"]["max-active-jobs"] = 1
    _, snap_before = snapshot_for(raw_before)
    _, snap_after = snapshot_for(raw_after)
    store = JobStore(tmp_path / "state")
    scheduler = ManagedScheduler()

    request_one = PlanInput(
        principal="A", target="rosi", queue="short", request_id="p1"
    )
    plan_one = resolve_effective_plan(snap_before, request_one, mode="submit")
    admission = store.reserve_intent(
        snap_before, request_one, plan_one, now=200.0
    )
    assert admission.status == "reserved"
    decision = store.authorize_dispatch(
        admission.record.job_id,
        admission.dispatch_token,
        snap_before,
        now=201.0,
    )
    assert decision.status == "reserved"
    acked = store.record_ack(
        admission.record.job_id, "7001", "cluster-1", now=202.0
    )
    assert acked.state == jobs.PENDING

    request_two = PlanInput(
        principal="A", target="rosi", queue="long", request_id="p2"
    )
    plan_two_old = resolve_effective_plan(snap_before, request_two, mode="submit")
    admission_two = store.reserve_intent(
        snap_before, request_two, plan_two_old, now=203.0
    )
    assert admission_two.status == "reserved"

    # Old-plan reservation under the changed revision is rejected.
    stale_plan = resolve_effective_plan(snap_after, request_two, mode="submit")
    stale = store.reserve_intent(
        snap_before, request_two, stale_plan, now=204.0
    )
    assert stale.status == "denied"
    assert stale.code == "stale_policy"

    # Replay under the new revision returns the original record unchanged.
    replay_plan = resolve_effective_plan(snap_after, request_one, mode="submit")
    replay = store.reserve_intent(
        snap_after, request_one, replay_plan, now=205.0
    )
    assert replay.status == "replay"
    assert replay.record.queue == "short"
    assert replay.record.plan_digest == plan_one.plan_digest
    assert replay.record.policy_revision == snap_before.revision
    # Changed intent still conflicts under the new revision.
    changed = PlanInput(
        principal="A", target="rosi", queue="long", request_id="p1"
    )
    changed_plan = resolve_effective_plan(snap_after, changed, mode="submit")
    assert (
        store.reserve_intent(snap_after, changed, changed_plan, now=206.0).status
        == "conflict"
    )

    # Unsent intent is aborted and released once when the revision changed.
    aborted = store.authorize_dispatch(
        admission_two.record.job_id,
        admission_two.dispatch_token,
        snap_after,
        now=207.0,
    )
    assert aborted.status == "denied"
    assert aborted.code == "stale_policy"
    assert aborted.record.state == jobs.TERMINAL
    assert aborted.record.charged is False
    assert store.load_terminal(aborted.record.job_id)["aborted_before_dispatch"] is True
    again = store.authorize_dispatch(
        admission_two.record.job_id,
        admission_two.dispatch_token,
        snap_after,
        now=208.0,
    )
    assert again.status == "denied"
    assert store.load_record(aborted.record.job_id).charged is False

    # Pending job still drains under the new snapshot and releases once.
    scheduler.states["7001"] = "COMPLETED"
    manager = JobManager(store, scheduler, QuotaManager({}, default_limit=100))
    asyncio.run(manager.poll(admission.record.job_id))
    terminal = store.load_record(admission.record.job_id)
    assert terminal.state == jobs.TERMINAL
    assert terminal.charged is False
    # New work is denied while the old charge existed; after drain it fits the
    # lowered cap again (quota was never reset prematurely).
    manager2 = JobManager(
        store, ManagedScheduler(), QuotaManager({}, default_limit=100)
    )
    fresh = PlanInput(
        principal="A", target="rosi", queue="short", request_id="after-drain"
    )
    fresh_plan = resolve_effective_plan(snap_after, fresh, mode="submit")
    admitted = store.reserve_intent(
        snap_after, fresh, fresh_plan, now=209.0
    )
    assert admitted.status == "reserved"
    assert len(_active_records(store)) == 1


# ---------------------------------------------------------------------------
# Q03: subprocess crashes at each persistence/dispatch boundary
# ---------------------------------------------------------------------------


def test_q03_crash_before_persistence_is_safe_to_retry(tmp_path):
    raw = _single_limit_raw()
    exitcode, state, sched_path = _run_crash(
        tmp_path, "before_persist", raw, "pre-persist"
    )
    assert exitcode == 42
    store = JobStore(state)
    assert store.scan() == []
    assert store.last_scan_errors == []
    assert PersistentScheduler(str(sched_path)).submissions == 0
    # Staged temporary directories are hidden from scan.
    assert all(
        not entry.name.startswith("job-") for entry in store.jobs_dir.iterdir()
    )

    cfg = parse_config(raw)
    snapshot = cfg.policy_snapshot
    assert snapshot is not None
    request = PlanInput(
        principal="A", target="rosi", queue="short", request_id="pre-persist"
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    manager = JobManager(
        JobStore(state),
        PersistentScheduler(str(sched_path)),
        QuotaManager({}, default_limit=100),
    )
    record = asyncio.run(manager.submit_managed(plan, request, snapshot))
    assert record.state == jobs.PENDING
    assert record.charged is True
    assert PersistentScheduler(str(sched_path)).submissions == 1
    assert len(store.scan()) == 1


def test_q03_crash_after_durable_intent_releases_reserved_charge(tmp_path):
    raw = _single_limit_raw()
    exitcode, state, sched_path = _run_crash(
        tmp_path, "after_intent", raw, "after-intent"
    )
    assert exitcode == 42
    store = JobStore(state)
    records = store.scan()
    assert len(records) == 1
    record = records[0]
    assert record.state == jobs.SUBMITTING
    assert record.charged is True
    assert record.intent_digest is not None
    assert record.scheduler_binding == record.correlation_token
    assert store.load_submission(record.job_id)["dispatch_state"] == "reserved"
    assert PersistentScheduler(str(sched_path)).submissions == 0

    cfg = parse_config(raw)
    snapshot = cfg.policy_snapshot
    assert snapshot is not None
    scheduler = PersistentScheduler(str(sched_path))
    manager = JobManager(
        store, scheduler, QuotaManager({}, default_limit=100)
    )
    report = asyncio.run(manager.reconcile_all())
    recovered = store.load_record(record.job_id)
    assert recovered.state == jobs.TERMINAL
    assert recovered.charged is False
    assert recovered.terminal_reason == "dispatch_aborted: reconcile_unsent_intent"
    assert recovered.uncertainty_code is None
    assert store.load_terminal(record.job_id)["aborted_before_dispatch"] is True
    assert report.terminal == 1
    assert scheduler.submissions == 0

    # Replay returns the released terminal record (never a dead unknown) and
    # cancellation is idempotent; no scheduler call happens.
    request = PlanInput(
        principal="A", target="rosi", queue="short", request_id="after-intent"
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    replay = asyncio.run(manager.submit_managed(plan, request, snapshot))
    assert replay.job_id == record.job_id
    assert replay.state == jobs.TERMINAL
    stopped = asyncio.run(manager.stop(record.job_id))
    assert stopped.state == jobs.TERMINAL
    assert scheduler.submissions == 0

    # The released slot fits new work in the single-slot pool.
    other = PlanInput(
        principal="A", target="rosi", queue="short", request_id="other-req"
    )
    other_plan = resolve_effective_plan(snapshot, other, mode="submit")
    admitted = asyncio.run(manager.submit_managed(other_plan, other, snapshot))
    assert admitted.state == jobs.PENDING
    assert admitted.charged is True
    assert scheduler.submissions == 1


def test_job2_authorize_dispatch_storage_failure_releases_reserved_intent(
    tmp_path, monkeypatch
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "state")
    scheduler = ManagedScheduler()
    manager = JobManager(store, scheduler, QuotaManager({}, default_limit=100))
    request = PlanInput(
        principal="A", target="rosi", queue="short", request_id="auth-enospc"
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    real_update = store._update_submission
    calls = {"count": 0}

    def flaky_update(record, *, now, **updates):
        calls["count"] += 1
        if calls["count"] == 1:
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_update(record, now=now, **updates)

    monkeypatch.setattr(store, "_update_submission", flaky_update)
    with pytest.raises(OSError):
        asyncio.run(manager.submit_managed(plan, request, snapshot))
    _job = store.scan()[0]
    released = store.load_record(_job.job_id)
    assert released.state == jobs.TERMINAL
    assert released.charged is False
    terminal = store.load_terminal(_job.job_id)
    assert terminal["aborted_before_dispatch"] is True
    assert terminal["code"] == "dispatch_preparation_failed"
    assert scheduler.submit_calls == 0
    assert store.load_submission(_job.job_id)["dispatch_state"] == "aborted"
    replay = asyncio.run(manager.submit_managed(plan, request, snapshot))
    assert replay.job_id == _job.job_id
    assert replay.state == jobs.TERMINAL
    assert asyncio.run(manager.stop(_job.job_id)).state == jobs.TERMINAL
    assert scheduler.submit_calls == 0


def test_job2_authorize_dispatch_lock_timeout_releases_reserved_intent(
    tmp_path, monkeypatch
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "state")
    scheduler = ManagedScheduler()
    manager = JobManager(store, scheduler, QuotaManager({}, default_limit=100))
    request = PlanInput(
        principal="A", target="rosi", queue="short", request_id="auth-lock"
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")

    def fail_authorize(*_args, **_kwargs):
        raise jobs.LockTimeout("/tmp/job.lock", 10.0)

    monkeypatch.setattr(store, "authorize_dispatch", fail_authorize)
    with pytest.raises(jobs.LockTimeout):
        asyncio.run(manager.submit_managed(plan, request, snapshot))
    record = store.scan()[0]
    released = store.load_record(record.job_id)
    assert released.state == jobs.TERMINAL
    assert released.charged is False
    assert store.load_terminal(record.job_id)["aborted_before_dispatch"] is True
    assert scheduler.submit_calls == 0


def test_job2_operator_release_requires_proof_records_evidence_and_never_double_releases(
    tmp_path,
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "state")
    scheduler = ManagedScheduler()

    class UncertainScheduler(ManagedScheduler):
        def submit(self, record):
            self.submit_calls += 1
            raise RuntimeError("lost reply after possible acceptance")

    uncertain_scheduler = UncertainScheduler()
    manager = JobManager(
        store, uncertain_scheduler, QuotaManager({}, default_limit=100)
    )
    request = PlanInput(
        principal="A", target="rosi", queue="short", request_id="op-release"
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    with pytest.raises(SubmissionUncertain):
        asyncio.run(manager.submit_managed(plan, request, snapshot))
    record = store.scan()[0]
    assert record.state == jobs.SUBMISSION_UNKNOWN
    assert record.charged is True
    assert record.slurm_job_id is None

    with pytest.raises(jobs.JobError):
        store.operator_release(
            record.job_id, reason="operator checked", operator="admin"
        )
    with pytest.raises(jobs.JobError):
        store.operator_release(
            record.job_id,
            reason="operator checked",
            operator="admin",
            confirmed_absent=True,
        )
    released = store.operator_release(
        record.job_id,
        reason="squeue/sacct show no job",
        operator="admin",
        scheduler_evidence="squeue -u agent: no row; sacct -S now-1days: no row",
        confirmed_absent=True,
        now=500.0,
    )
    assert released.state == jobs.TERMINAL
    assert released.charged is False
    assert released.terminal_reason == "operator_released_absent"
    terminal = store.load_terminal(record.job_id)
    assert terminal["operator_released"] is True
    assert terminal["operator"] == "admin"
    assert terminal["release_reason"] == "squeue/sacct show no job"
    assert "no row" in terminal["scheduler_evidence"]
    submission = store.load_submission(record.job_id)
    assert submission["status"] == "released"
    assert submission["dispatch_state"] == "released"
    assert submission["release_reason"] == "squeue/sacct show no job"
    # Repeated release is idempotent and never resubmits/re-charges.
    again = store.operator_release(
        record.job_id,
        reason="repeat",
        operator="admin",
        scheduler_evidence="repeat",
        confirmed_absent=True,
        now=501.0,
    )
    assert again.state == jobs.TERMINAL
    assert again.charged is False
    assert uncertain_scheduler.submit_calls == 1

    # A proven-unsent intent releases without scheduler evidence and records
    # the operator path.
    unsent_req = PlanInput(
        principal="A", target="rosi", queue="short", request_id="op-unsent"
    )
    unsent_plan = resolve_effective_plan(snapshot, unsent_req, mode="submit")
    admission = store.reserve_intent(
        snapshot, unsent_req, unsent_plan, now=600.0
    )
    assert admission.status == "reserved"
    unsent_released = store.operator_release(
        admission.record.job_id,
        reason="reserved intent abandoned",
        operator="admin",
        now=601.0,
    )
    assert unsent_released.state == jobs.TERMINAL
    assert unsent_released.charged is False
    assert store.load_terminal(admission.record.job_id)["operator_released"] is True
    assert store.load_terminal(admission.record.job_id)["unsent_before_dispatch"] is True
    assert (
        store.load_submission(admission.record.job_id)["abort_code"]
        == "operator_released_unsent"
    )

    # A record with a scheduler id is never operator-released.
    live_sched = ManagedScheduler()
    live_manager = JobManager(
        store, live_sched, QuotaManager({}, default_limit=100)
    )
    live_req = PlanInput(
        principal="A", target="rosi", queue="short", request_id="op-live"
    )
    live_plan = resolve_effective_plan(snapshot, live_req, mode="submit")
    live_record = asyncio.run(
        live_manager.submit_managed(live_plan, live_req, snapshot)
    )
    with pytest.raises(jobs.JobError):
        store.operator_release(
            live_record.job_id,
            reason="should refuse",
            operator="admin",
            scheduler_evidence="fake",
            confirmed_absent=True,
        )


def test_q03_crash_after_authorize_before_submit_never_redispatches(tmp_path):
    raw = _single_limit_raw()
    exitcode, state, sched_path = _run_crash(
        tmp_path, "after_authorize", raw, "after-auth"
    )
    assert exitcode == 42
    store = JobStore(state)
    record = store.scan()[0]
    submission = store.load_submission(record.job_id)
    assert record.state == jobs.SUBMITTING
    assert submission["status"] == "submitting"
    token = submission["dispatch_token"]
    assert PersistentScheduler(str(sched_path)).submissions == 0

    cfg = parse_config(raw)
    snapshot = cfg.policy_snapshot
    assert snapshot is not None
    denied = store.authorize_dispatch(
        record.job_id, token, snapshot, now=1100.0
    )
    assert denied.status == "denied"
    assert denied.code == "already_dispatched"
    assert store.load_record(record.job_id).charged is True
    assert PersistentScheduler(str(sched_path)).submissions == 0

    scheduler = PersistentScheduler(str(sched_path))
    manager = JobManager(
        store, scheduler, QuotaManager({}, default_limit=100)
    )
    report = asyncio.run(manager.reconcile_all())
    recovered = store.load_record(record.job_id)
    assert recovered.state == jobs.SUBMISSION_UNKNOWN
    assert recovered.charged is True
    assert report.uncertain == 1
    assert scheduler.submissions == 0


def test_q03_crash_after_scheduler_accept_before_ack_recovers_by_identity(tmp_path):
    raw = _single_limit_raw()
    exitcode, state, sched_path = _run_crash(
        tmp_path, "after_accept", raw, "after-accept"
    )
    assert exitcode == 42
    store = JobStore(state)
    record = store.scan()[0]
    assert record.state == jobs.SUBMITTING
    assert record.slurm_job_id is None
    assert record.charged is True
    scheduler = PersistentScheduler(str(sched_path))
    assert scheduler.submissions == 1
    slurm_id = next(iter(scheduler._load()["tokens"].values()))

    cfg = parse_config(raw)
    snapshot = cfg.policy_snapshot
    assert snapshot is not None
    manager = JobManager(
        store, scheduler, QuotaManager({}, default_limit=100)
    )
    report = asyncio.run(manager.reconcile_all())
    recovered = store.load_record(record.job_id)
    assert recovered.slurm_job_id == slurm_id
    assert recovered.state == jobs.PENDING
    assert recovered.charged is True
    assert report.recovered == 1
    assert scheduler.submissions == 1

    request = PlanInput(
        principal="A", target="rosi", queue="short", request_id="after-accept"
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    replay = asyncio.run(manager.submit_managed(plan, request, snapshot))
    assert replay.job_id == record.job_id
    assert replay.slurm_job_id == slurm_id
    assert scheduler.submissions == 1
    assert len(_active_records(store)) == 1


# ---------------------------------------------------------------------------
# Q04: charge lifecycle through non-terminal scheduler states
# ---------------------------------------------------------------------------


def test_q04_suspended_requeued_detached_delayed_and_terminal_charge_once(
    tmp_path,
):
    raw = _single_limit_raw()
    cfg, snapshot = snapshot_for(raw)
    scheduler = ManagedScheduler()
    manager = JobManager(
        JobStore(tmp_path / "state"),
        scheduler,
        QuotaManager({}, default_limit=100),
    )
    request = PlanInput(
        principal="A", target="rosi", queue="short", request_id="q04"
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    record = asyncio.run(manager.submit_managed(plan, request, snapshot))
    slurm_id = record.slurm_job_id
    store = manager.store
    assert slurm_id is not None
    assert len(_active_records(store)) == 1

    for state in (
        "PENDING",
        "RUNNING",
        "SUSPENDED",
        "REQUEUED",
    ):
        scheduler.states[slurm_id] = state
        observed = asyncio.run(manager.poll(record.job_id))
        assert observed.state != jobs.TERMINAL
        assert observed.charged is True
        assert len(_active_records(store)) == 1

    # Detach never cancels or releases.
    asyncio.run(manager.shutdown())
    asyncio.run(manager.detach_all())
    assert scheduler.cancel_calls == 0
    assert len(_active_records(store)) == 1

    # Accounting-delayed observation (missing entry) proves nothing.
    scheduler.states.pop(slurm_id, None)
    observed = asyncio.run(manager.poll(record.job_id))
    assert observed.state != jobs.TERMINAL
    report = asyncio.run(manager.reconcile_all())
    assert report.uncertain >= 1
    assert store.load_record(record.job_id).charged is True
    assert len(_active_records(store)) == 1

    # Explicit stop holds the charge through CANCELLING until confirmed.
    stopped = asyncio.run(manager.stop(record.job_id))
    assert stopped.state == jobs.STOPPING
    assert len(_active_records(store)) == 1
    scheduler.states[slurm_id] = "CANCELLED"
    terminal = asyncio.run(manager.poll(record.job_id))
    assert terminal.state == jobs.TERMINAL
    assert terminal.charged is False
    assert len(_active_records(store)) == 0
    # Repeated terminal observations/releases never double-release.
    asyncio.run(manager.poll(record.job_id))
    store.record_terminal(record.job_id, "scheduler_cancelled", now=1300.0)
    assert len(_active_records(store)) == 0
    assert store.load_record(record.job_id).charged is False
    # The single-slot pool is free again after authoritative evidence.
    next_request = PlanInput(
        principal="A", target="rosi", queue="short", request_id="q04-next"
    )
    next_plan = resolve_effective_plan(snapshot, next_request, mode="submit")
    admitted = store.reserve_intent(
        snapshot, next_request, next_plan, now=1301.0
    )
    assert admitted.status == "reserved"


# ---------------------------------------------------------------------------
# Q05: corrupt state, disk failures, legacy drain and lowered caps
# ---------------------------------------------------------------------------


def test_q05_corrupt_snapshot_fails_closed_but_reconcile_and_drain_work(tmp_path):
    raw = _single_limit_raw()
    cfg, snapshot = snapshot_for(raw)
    scheduler = ManagedScheduler()
    store = JobStore(tmp_path / "state")
    manager = JobManager(store, scheduler, QuotaManager({}, default_limit=100))
    request = PlanInput(
        principal="A", target="rosi", queue="short", request_id="q05-corrupt"
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    record = asyncio.run(manager.submit_managed(plan, request, snapshot))
    assert len(_active_records(store)) == 1

    corrupt_id = jobs.new_job_id()
    corrupt_dir = store.jobs_dir / corrupt_id
    corrupt_dir.mkdir()
    (corrupt_dir / "job.json").write_text("{not json", encoding="utf-8")

    other = PlanInput(
        principal="A", target="rosi", queue="short", request_id="q05-new"
    )
    other_plan = resolve_effective_plan(snapshot, other, mode="submit")
    denied = store.reserve_intent(
        snapshot, other, other_plan, now=1400.0
    )
    assert denied.status == "denied"
    assert denied.code == "state_corrupt"
    assert len(_active_records(store)) == 1

    # Reconciliation still drains the healthy job; corrupted entry is reported
    # and skipped, and its presence keeps new admissions fail-closed.
    scheduler.states[record.slurm_job_id] = "COMPLETED"
    report = asyncio.run(manager.reconcile_all())
    assert any(name == corrupt_id for name, _ in store.last_scan_errors)
    assert store.load_record(record.job_id).state == jobs.TERMINAL
    assert store.load_record(record.job_id).charged is False
    denied_again = store.reserve_intent(
        snapshot, other, other_plan, now=1401.0
    )
    assert denied_again.status == "denied"
    assert denied_again.code == "state_corrupt"

    # Operator removes the corrupt snapshot; quota was never reset in between
    # (the drained job stays released, the new request now fits).
    (corrupt_dir / "job.json").unlink()
    corrupt_dir.rmdir()
    admitted = store.reserve_intent(
        snapshot, other, other_plan, now=1402.0
    )
    assert admitted.status == "reserved"
    assert len(_active_records(store)) == 1


def test_q05_disk_full_and_write_failure_fail_closed_without_charge(
    tmp_path, monkeypatch
):
    raw = _single_limit_raw()
    cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "state")
    request = PlanInput(
        principal="A", target="rosi", queue="short", request_id="q05-disk"
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    real_write = jobs._atomic_write_json

    def failing_write(path, payload):
        if Path(path).name == "job.json":
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_write(path, payload)

    monkeypatch.setattr(jobs, "_atomic_write_json", failing_write)
    denied = store.reserve_intent(snapshot, request, plan, now=1500.0)
    assert denied.status == "denied"
    assert denied.code == "state_write_failed"
    assert store.scan() == []
    assert store.last_scan_errors == []
    leftovers = [
        entry.name
        for entry in store.jobs_dir.iterdir()
        if entry.name.startswith(("job-", ".tmp-"))
    ]
    assert leftovers == []
    monkeypatch.setattr(jobs, "_atomic_write_json", real_write)

    admitted = store.reserve_intent(snapshot, request, plan, now=1501.0)
    assert admitted.status == "reserved"
    assert admitted.record.charged is True
    assert len(_active_records(store)) == 1

    # A failure while persisting terminal evidence must not uncharge early.
    def failing_terminal(*_args, **_kwargs):
        raise OSError(errno.ENOSPC, "No space left on device")

    monkeypatch.setattr(store, "save_terminal", failing_terminal)
    with pytest.raises(OSError):
        store.record_terminal(
            admitted.record.job_id, "scheduler_completed", now=1502.0
        )
    assert store.load_record(admitted.record.job_id).state == jobs.SUBMITTING
    assert store.load_record(admitted.record.job_id).charged is True
    monkeypatch.undo()
    released = store.record_terminal(
        admitted.record.job_id, "scheduler_completed", now=1503.0
    )
    assert released.charged is False
    assert store.load_record(admitted.record.job_id).charged is False


def test_q05_legacy_active_record_on_pool_target_is_rejected(tmp_path):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "state")
    legacy_id = jobs.new_job_id()
    legacy_payload = {
        "version": 1,
        "job_id": legacy_id,
        "request_id": "legacy-drain",
        "owner_client_id": "A",
        "target": "rosi",
        "kind": "private",
        "parameters": {},
        "state": jobs.PENDING,
        "slurm_job_id": "8888",
        "cluster": "cluster-1",
        "scheduler_state": "PENDING",
        "correlation_token": "cmcp-legacy-drain",
        "remote_state": "target",
        "created_at": 90.0,
        "updated_at": 91.0,
        "submitted_at": 91.0,
    }
    legacy_dir = store.jobs_dir / legacy_id
    legacy_dir.mkdir()
    (legacy_dir / "job.json").write_text(
        json.dumps(legacy_payload), encoding="utf-8"
    )
    request = PlanInput(
        principal="A", target="rosi", queue="short", request_id="q05-blocked"
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    denied = store.reserve_intent(snapshot, request, plan, now=1600.0)
    assert denied.status == "denied"
    assert denied.code == "state_corrupt"
    assert store.load_record.__name__ == "load_record"
    with pytest.raises(jobs.JobError):
        store.load_record(legacy_id)


def test_q05_reload_lowering_caps_fails_closed_for_new_work_without_reset(
    tmp_path,
):
    raw_before = copy.deepcopy(base_managed_raw())
    raw_before["resource_pools"]["site"]["max-active-jobs"] = 2
    raw_after = copy.deepcopy(raw_before)
    raw_after["resource_pools"]["site"]["max-active-jobs"] = 1
    raw_after["clients"]["A"]["resource_limits"]["site"]["max-active-jobs"] = 1
    _, snap_before = snapshot_for(raw_before)
    _, snap_after = snapshot_for(raw_after)
    assert snap_before.revision != snap_after.revision
    store = JobStore(tmp_path / "state")
    scheduler = ManagedScheduler()
    manager = JobManager(store, scheduler, QuotaManager({}, default_limit=100))
    active_ids = []
    for index in range(2):
        req = PlanInput(
            principal="A",
            target="rosi",
            queue="short",
            request_id=f"lower-{index}",
        )
        plan = resolve_effective_plan(snap_before, req, mode="submit")
        record = asyncio.run(manager.submit_managed(plan, req, snap_before))
        active_ids.append(record.job_id)
    assert len(_active_records(store)) == 2

    new_req = PlanInput(
        principal="A", target="rosi", queue="short", request_id="lower-new"
    )
    new_plan = resolve_effective_plan(snap_after, new_req, mode="submit")
    denied = store.reserve_intent(snap_after, new_req, new_plan, now=2100.0)
    assert denied.status == "denied"
    assert denied.code == "pool_quota_exceeded"
    # Existing charges are preserved (not reset by the reload).
    assert len(_active_records(store)) == 2
    assert {
        store.load_record(job_id).charged for job_id in active_ids
    } == {True}

    # Draining one leaves the pool still over the lowered cap.
    store.record_terminal(active_ids[0], "scheduler_completed", now=2101.0)
    still = store.reserve_intent(snap_after, new_req, new_plan, now=2102.0)
    assert still.status == "denied"
    assert still.code == "pool_quota_exceeded"
    # Only after both drain does new work fit the lowered cap.
    store.record_terminal(active_ids[1], "scheduler_completed", now=2103.0)
    admitted = store.reserve_intent(snap_after, new_req, new_plan, now=2104.0)
    assert admitted.status == "reserved"
    assert len(_active_records(store)) == 1


def test_reconcile_job_retries_binding_lookup_without_resubmit(tmp_path):
    class FlakyTokenScheduler(FakeScheduler):
        def __init__(self) -> None:
            super().__init__()
            self.token_available = False

        def find_by_token(self, token: str) -> str | None:
            if not self.token_available:
                return None
            return super().find_by_token(token)

    scheduler = FlakyTokenScheduler()
    manager, scheduler, store, _quota = build(tmp_path, scheduler)
    scheduler.accept_then_raise = RuntimeError("lost reply after accept")
    with pytest.raises(SubmissionUncertain):
        asyncio.run(manager.submit(request("retry-binding")))
    record = store.scan()[0]
    assert record.state == jobs.SUBMISSION_UNKNOWN
    assert record.slurm_job_id is None
    assert record.charged is True
    assert scheduler.submit_calls == 1
    slurm_id = scheduler.tokens[record.correlation_token]

    # First reconcile: token lookup misses; uncertainty and charge are held.
    report = asyncio.run(manager.reconcile_all())
    assert report.uncertain == 1
    held = store.load_record(record.job_id)
    assert held.slurm_job_id is None
    assert held.charged is True
    assert scheduler.submit_calls == 1

    # Retry via reconcile_job after the binding becomes visible: binds the
    # scheduler id and keeps the charge without resubmitting.
    scheduler.token_available = True
    report = asyncio.run(manager.reconcile_job(record.job_id))
    assert report.recovered == 1
    recovered = store.load_record(record.job_id)
    assert recovered.slurm_job_id == slurm_id
    assert recovered.state == jobs.PENDING
    assert recovered.charged is True
    assert recovered.uncertainty_code is None
    assert scheduler.submit_calls == 1


def test_legacy_schema2_record_without_v3_fields_is_rejected(tmp_path):
    """Pre-upgrade schema-2 records are rejected instead of backfilled."""
    first = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="legacy-replay",
        owner_client_id="A",
        target="rosi",
        kind="private",
        schema_version=3,
    ).to_dict()
    first["schema_version"] = 2
    for key in (
        "environment",
        "deployment_id",
        "deployment_identity",
        "recipe_build_revision",
        "requested_selectors",
    ):
        first.pop(key)
    store = JobStore(tmp_path / "state")
    job_dir = store.jobs_dir / first["job_id"]
    job_dir.mkdir(parents=True)
    (job_dir / "job.json").write_text(json.dumps(first), encoding="utf-8")
    with pytest.raises(jobs.JobError):
        store.load_record(first["job_id"])


# ---------------------------------------------------------------------------
# Cancelled suffixes, supported terminal states, requeue,
# delayed accounting and release exactly once
# ---------------------------------------------------------------------------


class _ObservationScheduler(ManagedScheduler):
    def __init__(self) -> None:
        super().__init__()
        self.observation = None

    def query(self, record_or_slurm_job_id):
        if self.observation is not None:
            return self.observation
        return super().query(record_or_slurm_job_id)


def test_terminal_state_fixtures_requeue_delayed_accounting_release_once(
    tmp_path,
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    scheduler = _ObservationScheduler()
    store = JobStore(tmp_path / "state")
    manager = JobManager(
        store, scheduler, QuotaManager({}, default_limit=100)
    )

    def next_request(request_id: str) -> PlanInput:
        return PlanInput(
            principal="A", target="rosi", queue="short", request_id=request_id
        )

    for index, state_text in enumerate(
        ("CANCELLED by 1000", "DEADLINE", "BOOT_FAIL", "REVOKED")
    ):
        req = next_request(f"term-{index}")
        plan = resolve_effective_plan(snapshot, req, mode="submit")
        record = asyncio.run(manager.submit_managed(plan, req, snapshot))
        assert len(_active_records(store)) == 1
        scheduler.states[record.slurm_job_id] = state_text
        terminal = asyncio.run(manager.poll(record.job_id))
        assert terminal.state == jobs.TERMINAL
        assert terminal.charged is False
        assert terminal.terminal_reason == (
            "scheduler_" + jobs.normalize_scheduler_state(state_text).lower()
        )
        assert terminal.scheduler_state == jobs.normalize_scheduler_state(state_text)
        assert len(_active_records(store)) == 0
        # Repeat observation and an authoritative store write never double
        # release or rewrite the terminal reason.
        again = asyncio.run(manager.poll(record.job_id))
        assert again.charged is False
        assert again.terminal_reason == terminal.terminal_reason
        reread = store.record_terminal(record.job_id, "other", now=1500.0)
        assert reread.charged is False
        assert reread.terminal_reason == terminal.terminal_reason
        # The single slot is free for the next submission.
        probe = store.reserve_intent(
            snapshot,
            next_request(f"term-probe-{index}"),
            resolve_effective_plan(
                snapshot,
                next_request(f"term-probe-{index}"),
                mode="submit",
            ),
            now=1501.0,
        )
        assert probe.status == "reserved"
        store.record_terminal(probe.record.job_id, "operator_cleanup", now=1502.0)

    # Requeued keeps the charge; delayed/unavailable accounting is inconclusive
    # and keeps it; STOPPING + CANCELLED by UID releases exactly once.
    req = next_request("requeue-main")
    plan = resolve_effective_plan(snapshot, req, mode="submit")
    record = asyncio.run(manager.submit_managed(plan, req, snapshot))
    slurm_id = record.slurm_job_id
    assert slurm_id is not None
    scheduler.states[slurm_id] = "REQUEUED"
    requeued = asyncio.run(manager.poll(record.job_id))
    assert requeued.state != jobs.TERMINAL
    assert requeued.charged is True
    assert jobs.scheduler_state_class(requeued.scheduler_state) == "other"
    assert len(_active_records(store)) == 1

    scheduler.observation = jobs.SchedulerObservation(
        state=None, status="unavailable", code="accounting_unavailable"
    )
    delayed = asyncio.run(manager.poll(record.job_id))
    assert delayed.state != jobs.TERMINAL
    assert delayed.charged is True
    assert delayed.scheduler_status == "unavailable"
    assert delayed.scheduler_code == "accounting_unavailable"
    report = asyncio.run(manager.reconcile_all())
    assert report.uncertain >= 1
    assert store.load_record(record.job_id).charged is True
    assert len(_active_records(store)) == 1

    scheduler.observation = None
    stopped = asyncio.run(manager.stop(record.job_id))
    assert stopped.state == jobs.STOPPING
    assert len(_active_records(store)) == 1
    scheduler.states[slurm_id] = "CANCELLED by 1000"
    terminal = asyncio.run(manager.poll(record.job_id))
    assert terminal.state == jobs.TERMINAL
    assert terminal.charged is False
    assert terminal.terminal_reason == "scheduler_cancelled"
    assert len(_active_records(store)) == 0
    for _ in range(2):
        assert asyncio.run(manager.poll(record.job_id)).charged is False
        store.record_terminal(record.job_id, "scheduler_cancelled", now=1600.0)
        assert len(_active_records(store)) == 0
    next_req = next_request("after-cancel-by-uid")
    next_plan = resolve_effective_plan(snapshot, next_req, mode="submit")
    admitted = store.reserve_intent(snapshot, next_req, next_plan, now=1601.0)
    assert admitted.status == "reserved"


# ---------------------------------------------------------------------------
# In-flight submit gate and late acknowledgement quarantine
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_inflight_submit_blocks_release_reconcile_and_completes_ack(
    tmp_path,
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "state")
    entered = asyncio.Event()
    proceed = asyncio.Event()

    class BlockingSubmitScheduler(ManagedScheduler):
        async def submit(self, record: JobRecord) -> str:
            self.submit_calls += 1
            # Simulate sbatch blocked before the scheduler has registered the
            # job under the correlation token.
            entered.set()
            await proceed.wait()
            slurm_id = "7777"
            self.tokens[record.correlation_token] = slurm_id
            self.states[slurm_id] = "PENDING"
            return slurm_id

    scheduler = BlockingSubmitScheduler()
    manager = JobManager(
        store, scheduler, QuotaManager({}, default_limit=100)
    )
    request = PlanInput(
        principal="A",
        target="rosi",
        queue="short",
        request_id="inflight-1",
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    task = asyncio.create_task(
        manager.submit_managed(plan, request, snapshot)
    )
    await asyncio.wait_for(entered.wait(), timeout=5)
    record = store.find_by_request_id("inflight-1")
    assert record is not None
    assert record.state == jobs.SUBMITTING
    assert record.slurm_job_id is None
    assert record.charged is True
    submission = store.load_submission(record.job_id)
    assert submission["status"] == "submitting"
    assert isinstance(submission.get("dispatch_lease"), dict)

    # While the dispatch process is live, neither operator release nor
    # reconciliation may declare the record absent or free its charge.
    with pytest.raises(jobs.JobError):
        store.operator_release(
            record.job_id,
            reason="race",
            operator="admin",
            scheduler_evidence="squeue empty",
            confirmed_absent=True,
        )
    with pytest.raises(jobs.JobError):
        await manager.operator_release(
            record.job_id,
            reason="race",
            operator="admin",
            scheduler_evidence="squeue empty",
            confirmed_absent=True,
        )
    report = await manager.reconcile_job(record.job_id)
    assert report.uncertain == 1
    still = store.load_record(record.job_id)
    assert still.state == jobs.SUBMITTING
    assert still.slurm_job_id is None
    assert still.charged is True
    assert still.state != jobs.TERMINAL

    proceed.set()
    completed = await asyncio.wait_for(task, timeout=5)
    assert completed.state == jobs.PENDING
    assert completed.slurm_job_id == "7777"
    assert completed.charged is True
    assert (
        store.load_submission(record.job_id) or {}
    ).get("dispatch_lease") is None


@pytest.mark.asyncio
async def test_late_ack_reopens_released_terminal_record_for_reconciliation(
    tmp_path,
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "late-ack")
    request = PlanInput(
        principal="A",
        target="rosi",
        queue="short",
        request_id="late-ack-1",
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    admitted = store.reserve_intent(snapshot, request, plan, now=100.0)
    assert admitted.status == "reserved"
    job_id = admitted.record.job_id
    released = store.operator_release(
        job_id, reason="operator absent", operator="admin", now=101.0
    )
    assert released.state == jobs.TERMINAL
    assert released.charged is False

    acked = store.record_ack(job_id, "8888", "cluster-1", now=102.0)
    assert acked.state == jobs.SUBMISSION_UNKNOWN
    assert acked.slurm_job_id == "8888"
    assert acked.charged is True
    assert acked.uncertainty_code == "accepted_after_terminal"
    assert acked.terminal_reason is None
    scheduler_disk = store.load_scheduler(job_id)
    assert scheduler_disk is not None
    assert scheduler_disk["slurm_job_id"] == "8888"
    assert scheduler_disk["late_ack"] is True
    submission = store.load_submission(job_id)
    assert submission["status"] == "unknown"
    assert submission["dispatch_state"] == "late_ack"
    assert submission["late_ack"] is True
    assert submission["slurm_job_id"] == "8888"
    terminal_disk = store.load_terminal(job_id)
    assert terminal_disk["superseded"] is True
    assert terminal_disk["late_slurm_job_id"] == "8888"

    scheduler = ManagedScheduler()
    scheduler.states["8888"] = "PENDING"
    manager = JobManager(
        store, scheduler, QuotaManager({}, default_limit=100)
    )
    report = await manager.reconcile_job(job_id)
    recovered = store.load_record(job_id)
    assert recovered.state == jobs.PENDING
    assert recovered.slurm_job_id == "8888"
    assert recovered.charged is True
    assert recovered.uncertainty_code is None
    assert report.recovered == 0
    assert manager.quota.counted("A", "rosi") == 1

    scheduler.states["8888"] = "COMPLETED"
    await manager.reconcile_job(job_id)
    finished = store.load_record(job_id)
    assert finished.state == jobs.TERMINAL
    assert finished.charged is False
    assert manager.quota.counted("A", "rosi") == 0
    # Duplicate late ack for the persisted terminal id is idempotent.
    again = store.record_ack(job_id, "8888", "cluster-1", now=103.0)
    assert again.state == jobs.TERMINAL
    assert again.charged is False
    assert again.slurm_job_id == "8888"


# ---------------------------------------------------------------------------
# Authorization save failure and reconcile/authorization interleaving
# ---------------------------------------------------------------------------


def test_authorization_save_failure_clears_lease_and_allows_release(
    tmp_path, monkeypatch
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "state")
    scheduler = ManagedScheduler()
    manager = JobManager(store, scheduler, QuotaManager({}, default_limit=100))
    request = PlanInput(
        principal="A",
        target="rosi",
        queue="short",
        request_id="auth-save-fail",
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    real_save = store.save_record
    calls = {"count": 0}

    def flaky_save(record, *, now=None):
        calls["count"] += 1
        if calls["count"] == 1:
            raise OSError(errno.ENOSPC, "No space left on device")
        return real_save(record, now=now)

    monkeypatch.setattr(store, "save_record", flaky_save)
    with pytest.raises(OSError):
        asyncio.run(manager.submit_managed(plan, request, snapshot))
    assert calls["count"] >= 2
    assert scheduler.submit_calls == 0
    job = store.scan()[0]
    record = store.load_record(job.job_id)
    assert record.state == jobs.SUBMISSION_UNKNOWN
    assert record.charged is True
    assert record.uncertainty_code == "authorization_failed"
    submission = store.load_submission(job.job_id)
    assert submission is not None
    assert submission["status"] == "unknown"
    assert submission["dispatch_state"] == "authorization_failed"
    assert submission["dispatch_lease"] is None
    assert submission["uncertainty_code"] == "authorization_failed"
    assert isinstance(submission.get("failed_dispatch_owner"), str)
    assert submission["failed_dispatch_owner"]
    assert jobs._submission_dispatch_in_flight(submission) is False

    report = asyncio.run(manager.reconcile_job(job.job_id))
    assert report.uncertain == 1
    still = store.load_record(job.job_id)
    assert still.charged is True
    assert still.slurm_job_id is None
    # Operator release is no longer blocked by a live dispatch lease.
    released = asyncio.run(
        manager.operator_release(
            job.job_id,
            reason="authorization failed before dispatch",
            operator="admin",
            scheduler_evidence="squeue/sacct: no row",
            confirmed_absent=True,
        )
    )
    assert released.state == jobs.TERMINAL
    assert released.charged is False
    assert manager.quota.counted("A", "rosi") == 0


def test_dispatch_lease_owner_token_is_unique_and_fences_release(tmp_path):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "state")
    request = PlanInput(
        principal="A",
        target="rosi",
        queue="short",
        request_id="lease-owner",
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    admission = store.reserve_intent(snapshot, request, plan, now=100.0)
    decision = store.authorize_dispatch(
        admission.record.job_id,
        admission.dispatch_token,
        snapshot,
        now=101.0,
    )
    assert decision.status == jobs.ADMISSION_RESERVED
    submission = store.load_submission(admission.record.job_id)
    lease = submission["dispatch_lease"]
    assert isinstance(lease, dict)
    owner = lease.get("dispatch_owner")
    assert isinstance(owner, str) and owner
    assert owner != jobs._new_dispatch_lease()["dispatch_owner"]

    # A stale owner fence must not clear the live lease.
    store.release_dispatch_lease(
        admission.record.job_id, dispatch_owner="someone-else"
    )
    assert (
        store.load_submission(admission.record.job_id)["dispatch_lease"]
        is not None
    )
    store.release_dispatch_lease(
        admission.record.job_id, dispatch_owner=owner
    )
    assert (
        store.load_submission(admission.record.job_id)["dispatch_lease"]
        is None
    )


def test_reconcile_preserves_live_reserved_intent_until_authorize(tmp_path):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "state")
    scheduler = ManagedScheduler()
    manager = JobManager(store, scheduler, QuotaManager({}, default_limit=100))
    request = PlanInput(
        principal="A",
        target="rosi",
        queue="short",
        request_id="reconcile-reserved-live",
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    admission = store.reserve_intent(snapshot, request, plan, now=100.0)
    assert admission.status == "reserved"
    job_id = admission.record.job_id
    submission = store.load_submission(job_id)
    assert submission is not None
    assert isinstance(submission.get("reservation_lease"), dict)

    report = asyncio.run(manager.reconcile_job(job_id))
    assert report.uncertain == 1
    held = store.load_record(job_id)
    assert held.state == jobs.SUBMITTING
    assert held.charged is True
    assert held.slurm_job_id is None
    still = store.load_submission(job_id)
    assert still is not None
    assert still["status"] == "intent"
    assert still["dispatch_state"] == "reserved"
    assert scheduler.submit_calls == 0

    decision = store.authorize_dispatch(
        job_id, admission.dispatch_token, snapshot, now=101.0
    )
    assert decision.status == jobs.ADMISSION_RESERVED
    assert store.load_submission(job_id)["reservation_lease"] is None


def test_reconcile_authorization_race_preserves_live_dispatch_lease(
    tmp_path, monkeypatch
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "state")
    scheduler = ManagedScheduler()
    manager = JobManager(store, scheduler, QuotaManager({}, default_limit=100))
    request = PlanInput(
        principal="A",
        target="rosi",
        queue="short",
        request_id="reconcile-auth-race",
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    admission = store.reserve_intent(snapshot, request, plan, now=100.0)
    assert admission.status == "reserved"
    job_id = admission.record.job_id
    token = admission.dispatch_token
    # Simulate a legacy record without the live reservation lease so the
    # reconciler reaches the abort recheck this test exercises.
    submission = store.load_submission(job_id)
    assert submission is not None
    submission["reservation_lease"] = None
    store.save_submission(job_id, submission)
    real_abort = store.abort_unsent_intent
    raced = {"done": False}

    def racing_abort(
        job_id_arg,
        code="dispatch_aborted",
        *,
        now=None,
        dispatch_token=None,
    ):
        # Simulate authorize_dispatch winning after reconcile loaded the stale
        # reserved submission but before abort re-checks under the guard.
        if not raced["done"] and job_id_arg == job_id:
            raced["done"] = True
            decision = store.authorize_dispatch(
                job_id, token, snapshot, now=101.0
            )
            assert decision.status == jobs.ADMISSION_RESERVED
        return real_abort(
            job_id_arg, code, now=now, dispatch_token=dispatch_token
        )

    monkeypatch.setattr(store, "abort_unsent_intent", racing_abort)
    report = asyncio.run(manager.reconcile_job(job_id))
    assert raced["done"] is True
    assert report.uncertain == 1
    assert scheduler.submit_calls == 0
    record = store.load_record(job_id)
    assert record.state == jobs.SUBMITTING
    assert record.slurm_job_id is None
    assert record.charged is True
    submission = store.load_submission(job_id)
    assert submission is not None
    assert submission["status"] == "submitting"
    assert submission["dispatch_state"] == "submitting"
    lease = submission.get("dispatch_lease")
    assert isinstance(lease, dict)
    assert lease.get("dispatch_owner")
    assert jobs._submission_dispatch_in_flight(submission) is True
    # The live in-flight lease must survive the reconciliation pass intact.
    assert store.load_submission(job_id)["dispatch_lease"]["dispatch_owner"] == (
        lease["dispatch_owner"]
    )


def test_reconcile_uncertain_transition_rechecks_in_flight_under_guard(
    tmp_path, monkeypatch
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "state")
    scheduler = ManagedScheduler()
    manager = JobManager(store, scheduler, QuotaManager({}, default_limit=100))
    request = PlanInput(
        principal="A",
        target="rosi",
        queue="short",
        request_id="reconcile-uncertain-race",
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    admission = store.reserve_intent(snapshot, request, plan, now=100.0)
    assert admission.status == "reserved"
    job_id = admission.record.job_id
    token = admission.dispatch_token
    # Simulate a legacy record without the live reservation lease so the
    # reconciler reaches the abort path this test exercises.
    submission = store.load_submission(job_id)
    assert submission is not None
    submission["reservation_lease"] = None
    store.save_submission(job_id, submission)

    # Make the pre-CAS abort path return the stale record, then authorize
    # during token lookup so the guarded mutation re-check and revision CAS
    # see the newly written submitting marker + live lease.

    def stale_abort(
        job_id_arg, code="dispatch_aborted", *, now=None, dispatch_token=None
    ):
        # Return the still-unsent record without aborting, simulating an
        # interleaving where the guard has not yet observed the authorization.
        return store.load_record(job_id_arg)

    authorize_calls = {"done": False}

    async def racing_find(binding):
        if not authorize_calls["done"]:
            authorize_calls["done"] = True
            decision = store.authorize_dispatch(
                job_id, token, snapshot, now=101.0
            )
            assert decision.status == jobs.ADMISSION_RESERVED
        return None

    monkeypatch.setattr(store, "abort_unsent_intent", stale_abort)
    monkeypatch.setattr(manager, "_find_by_token_async", racing_find)
    report = asyncio.run(manager.reconcile_job(job_id))
    assert authorize_calls["done"] is True
    assert report.uncertain == 1
    record = store.load_record(job_id)
    assert record.state == jobs.SUBMITTING
    assert record.slurm_job_id is None
    assert record.charged is True
    submission = store.load_submission(job_id)
    assert submission["status"] == "submitting"
    lease = submission.get("dispatch_lease")
    assert isinstance(lease, dict) and lease.get("dispatch_owner")
    assert jobs._submission_dispatch_in_flight(submission) is True


@pytest.mark.parametrize(
    "branch",
    [
        "dead_pid",
        "oversized_pid",
        "changed_start_ticks",
        "boot_id",
        "remote_lease_expired",
        "null_start_ticks_expired",
        "malformed_start_ticks_expired",
        "proc_unavailable_expired",
        "live_pid_expired_lease",
    ],
)
def test_stale_dispatch_lease_allows_operator_release_and_reconcile(
    tmp_path, branch, monkeypatch
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "state")
    scheduler = ManagedScheduler()
    manager = JobManager(store, scheduler, QuotaManager({}, default_limit=100))

    def seed_stale_submission(request_id):
        request = PlanInput(
            principal="A",
            target="rosi",
            queue="short",
            request_id=request_id,
        )
        plan = resolve_effective_plan(snapshot, request, mode="submit")
        admission = store.reserve_intent(snapshot, request, plan, now=100.0)
        assert admission.status == "reserved"
        decision = store.authorize_dispatch(
            admission.record.job_id,
            admission.dispatch_token,
            snapshot,
            now=101.0,
        )
        assert decision.status == jobs.ADMISSION_RESERVED
        job_id = admission.record.job_id
        submission = store.load_submission(job_id)
        assert jobs._submission_dispatch_in_flight(submission) is True
        lease = dict(submission["dispatch_lease"])
        if branch == "dead_pid":
            lease["pid"] = 2_000_000_000
        elif branch == "oversized_pid":
            lease["pid"] = 2**63
        elif branch == "changed_start_ticks":
            assert isinstance(lease.get("start_ticks"), int)
            lease["start_ticks"] = lease["start_ticks"] + 1
        elif branch == "boot_id":
            lease["boot_id"] = "previous-boot-id"
        elif branch == "null_start_ticks_expired":
            lease["start_ticks"] = None
            lease["lease_until"] = time.time() - 60.0
        elif branch == "malformed_start_ticks_expired":
            lease["start_ticks"] = "malformed"
            lease["lease_until"] = time.time() - 60.0
        elif branch == "proc_unavailable_expired":
            monkeypatch.setattr(jobs, "_proc_start_ticks", lambda pid: None)
            lease["lease_until"] = time.time() - 60.0
        elif branch == "live_pid_expired_lease":
            # A still-live same-process pid with matching start ticks must not
            # keep the dispatch gate closed past the durable lease deadline.
            lease["lease_until"] = time.time() - 60.0
        else:
            lease["host"] = "remote-host"
            lease["lease_until"] = time.time() - 60.0
        submission["dispatch_lease"] = lease
        store.save_submission(job_id, submission)
        assert (
            jobs._submission_dispatch_in_flight(store.load_submission(job_id))
            is False
        )
        return job_id

    release_id = seed_stale_submission(f"stale-release-{branch}")
    released = asyncio.run(
        manager.operator_release(
            release_id,
            reason="dispatch process is gone",
            operator="admin",
            scheduler_evidence="squeue/sacct: no row",
            confirmed_absent=True,
        )
    )
    assert released.state == jobs.TERMINAL
    assert released.terminal_reason == "operator_released_absent"
    assert released.charged is False
    assert store.load_submission(release_id)["status"] == "released"

    reconcile_id = seed_stale_submission(f"stale-reconcile-{branch}")
    report = asyncio.run(manager.reconcile_job(reconcile_id))
    assert report.uncertain == 1
    reconciled = store.load_record(reconcile_id)
    assert reconciled.state == jobs.SUBMISSION_UNKNOWN
    assert reconciled.slurm_job_id is None
    assert reconciled.charged is True
    assert scheduler.submit_calls == 0

# ---------------------------------------------------------------------------
# Round3 jobs fixes: active conflicts, crash-consistent late ack reopen
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_active_conflict_tracks_both_ids_and_retains_charge_until_both_terminal(
    tmp_path,
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "active-conflict")
    request = PlanInput(
        principal="A",
        target="rosi",
        queue="short",
        request_id="active-conflict-1",
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    admitted = store.reserve_intent(snapshot, request, plan, now=100.0)
    assert admitted.status == "reserved"
    job_id = admitted.record.job_id
    decision = store.authorize_dispatch(
        job_id, admitted.dispatch_token, snapshot, now=101.0
    )
    assert decision.status == jobs.ADMISSION_RESERVED
    first = store.record_ack(job_id, "4242", "cluster-1", now=102.0)
    assert first.state == jobs.PENDING

    conflict = store.record_ack(job_id, "9999", "cluster-2", now=103.0)
    assert conflict.state == jobs.SUBMISSION_UNKNOWN
    assert conflict.uncertainty_code == "scheduler_id_conflict"
    assert conflict.charged is True
    assert conflict.slurm_job_id == "4242"
    assert conflict.conflicting_slurm_job_ids == ("9999",)
    submission = store.load_submission(job_id)
    assert submission["conflicting_slurm_job_id"] == "9999"
    assert submission["conflicting_slurm_job_ids"] == ["9999"]

    scheduler = ManagedScheduler()
    scheduler.states["4242"] = "PENDING"
    scheduler.states["9999"] = "PENDING"
    quota = QuotaManager({}, default_limit=100)
    manager = JobManager(store, scheduler, quota)

    await manager.reconcile_job(job_id)
    both_active = store.load_record(job_id)
    assert both_active.state != jobs.TERMINAL
    assert both_active.charged is True
    assert both_active.uncertainty_code == "scheduler_id_conflict"
    assert scheduler.query_calls >= 2
    assert quota.counted("A", "rosi") == 1

    # The first scheduler id terminating must not release the second job.
    scheduler.states["4242"] = "COMPLETED"
    await manager.reconcile_job(job_id)
    one_terminal = store.load_record(job_id)
    assert one_terminal.state != jobs.TERMINAL
    assert one_terminal.charged is True
    assert one_terminal.slurm_job_id == "9999"
    assert "4242" in one_terminal.conflicting_slurm_job_ids
    assert "4242" in one_terminal.resolved_slurm_job_ids
    assert quota.counted("A", "rosi") == 1

    scheduler.states["9999"] = "COMPLETED"
    await manager.reconcile_job(job_id)
    finished = store.load_record(job_id)
    assert finished.state == jobs.TERMINAL
    assert finished.charged is False
    assert quota.counted("A", "rosi") == 0
    terminal = store.load_terminal(job_id)
    assert terminal["slurm_job_id"] == "9999"
    assert "4242" in terminal["conflicting_slurm_job_ids"]
    assert "4242" in terminal["resolved_slurm_job_ids"]


@pytest.mark.asyncio
async def test_conflicting_ack_during_stopping_preserves_cancel_and_never_ready(
    tmp_path,
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "stopping-conflict")
    request = PlanInput(
        principal="A",
        target="rosi",
        queue="short",
        request_id="stopping-conflict-1",
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    admitted = store.reserve_intent(snapshot, request, plan, now=100.0)
    assert admitted.status == "reserved"
    job_id = admitted.record.job_id
    decision = store.authorize_dispatch(
        job_id, admitted.dispatch_token, snapshot, now=101.0
    )
    assert decision.status == jobs.ADMISSION_RESERVED
    store.record_ack(job_id, "4242", "cluster-1", now=102.0)

    scheduler = ManagedScheduler()
    scheduler.states["4242"] = "RUNNING"
    quota = QuotaManager({}, default_limit=100)
    manager = JobManager(store, scheduler, quota)
    stopped = await manager.stop(job_id)
    assert stopped.state == jobs.STOPPING
    assert stopped.scheduler_state == "CANCELLING"

    conflict = store.record_ack(job_id, "9999", "cluster-2", now=104.0)
    assert conflict.state == jobs.STOPPING
    assert conflict.scheduler_state == "CANCELLING"
    assert conflict.charged is True
    assert conflict.uncertainty_code == "scheduler_id_conflict"
    assert conflict.slurm_job_id == "4242"
    assert conflict.conflicting_slurm_job_ids == ("9999",)
    submission = store.load_submission(job_id)
    assert submission["dispatch_state"] == "conflict"
    assert submission["conflicting_slurm_job_id"] == "9999"

    # Stale RUNNING observations plus a durable ready payload must never
    # revive a stopping job to PENDING/READY.
    scheduler.states["4242"] = "RUNNING"
    scheduler.states["9999"] = "RUNNING"
    store.save_ready(
        job_id,
        {
            "node": "node-1",
            "container_endpoint": "10.0.0.1:2222",
            "relay_endpoint": None,
            "generation": 0,
            "published_at": 105.0,
        },
    )
    await manager.reconcile_job(job_id)
    reconciled = store.load_record(job_id)
    assert reconciled.state == jobs.STOPPING
    assert reconciled.state not in (jobs.PENDING, jobs.READY)
    assert reconciled.charged is True
    assert reconciled.uncertainty_code == "scheduler_id_conflict"
    assert quota.counted("A", "rosi") == 1


@pytest.mark.asyncio
async def test_conflict_primary_switch_does_not_reuse_old_ready_endpoint(
    tmp_path,
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "conflict-ready-switch")
    request = PlanInput(
        principal="A",
        target="rosi",
        queue="short",
        request_id="conflict-ready-switch",
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    admitted = store.reserve_intent(snapshot, request, plan, now=100.0)
    job_id = admitted.record.job_id
    store.authorize_dispatch(
        job_id, admitted.dispatch_token, snapshot, now=101.0
    )
    store.record_ack(job_id, "4242", "cluster-1", now=102.0)

    scheduler = ManagedScheduler()
    scheduler.states["4242"] = "RUNNING"
    quota = QuotaManager({}, default_limit=100)
    manager = JobManager(store, scheduler, quota)
    starting = await manager.poll(job_id)
    assert starting.state == jobs.STARTING
    ready = await manager.mark_ready(
        job_id,
        node="old-node",
        container_endpoint="10.0.0.7:2222",
        relay_endpoint="127.0.0.1:31001",
        generation=7,
    )
    assert ready.state == jobs.READY
    assert ready.container_endpoint == "10.0.0.7:2222"

    conflict = store.record_ack(job_id, "9999", "cluster-2", now=103.0)
    assert conflict.state == jobs.SUBMISSION_UNKNOWN
    assert conflict.slurm_job_id == "4242"
    assert conflict.generation == 7

    # 4242 is terminal, so reconciliation switches the primary to never-ready
    # RUNNING 9999.  The old ready.json has the same generation but belongs to
    # 4242 and must not be copied onto the new primary.
    scheduler.states["4242"] = "COMPLETED"
    scheduler.states["9999"] = "RUNNING"
    await manager.reconcile_job(job_id)
    switched = store.load_record(job_id)
    assert switched.slurm_job_id == "9999"
    assert switched.state == jobs.STARTING
    assert switched.state != jobs.READY
    assert switched.generation == 7
    assert switched.node is None
    assert switched.container_endpoint is None
    assert switched.relay_endpoint is None
    assert switched.relay_host is None
    assert switched.relay_port is None
    assert switched.ready_at is None
    assert store.load_ready(job_id) is None
    assert store.load_relay(job_id) is None

    # Even a ready artifact whose generation is ahead of the record must be
    # rejected when it belongs to the old primary scheduler id.
    store.save_ready(
        job_id,
        {
            "node": "old-node-again",
            "container_endpoint": "10.0.0.9:2222",
            "relay_endpoint": "127.0.0.1:31009",
            "generation": 8,
            "slurm_job_id": "4242",
        },
    )
    store.save_relay(
        job_id,
        {
            "endpoint": "127.0.0.1:31009",
            "host": "127.0.0.1",
            "port": 31009,
            "pid": 4242,
            "generation": 8,
        },
    )
    await manager.reconcile_job(job_id)
    still_starting = store.load_record(job_id)
    assert still_starting.state == jobs.STARTING
    assert still_starting.generation == 7
    assert still_starting.container_endpoint is None
    assert still_starting.relay_endpoint is None
    assert store.load_ready(job_id) is None
    assert store.load_relay(job_id) is None

    with pytest.raises(jobs.JobError) as excinfo:
        await manager.mark_ready(
            job_id,
            node="stale-old-node",
            container_endpoint="10.0.0.9:2222",
            relay_endpoint="127.0.0.1:31009",
            generation=8,
            slurm_job_id="4242",
        )
    assert str(excinfo.value) == "stale_scheduler_id"
    rejected = store.load_record(job_id)
    assert rejected.state == jobs.STARTING
    assert rejected.generation == 7
    assert rejected.container_endpoint is None
    assert rejected.relay_endpoint is None
    assert store.load_ready(job_id) is None
    assert store.load_relay(job_id) is None

    re_ready = await manager.mark_ready(
        job_id,
        node="new-node",
        container_endpoint="10.0.0.8:2222",
        relay_endpoint="127.0.0.1:31002",
        generation=7,
        slurm_job_id="9999",
    )
    assert re_ready.state == jobs.READY
    assert re_ready.node == "new-node"
    assert re_ready.container_endpoint == "10.0.0.8:2222"
    assert re_ready.relay_endpoint == "127.0.0.1:31002"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("new_primary_state", "expected_state"),
    (("PENDING", jobs.PENDING), ("RUNNING", jobs.STARTING)),
)
async def test_conflict_primary_switch_from_ready_resets_lifecycle_state(
    tmp_path, new_primary_state, expected_state
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / f"conflict-ready-restore-{new_primary_state}")
    request = PlanInput(
        principal="A",
        target="rosi",
        queue="short",
        request_id=f"conflict-ready-restore-{new_primary_state}",
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    admitted = store.reserve_intent(snapshot, request, plan, now=100.0)
    job_id = admitted.record.job_id
    store.authorize_dispatch(
        job_id, admitted.dispatch_token, snapshot, now=101.0
    )
    store.record_ack(job_id, "4242", "cluster-1", now=102.0)

    scheduler = ManagedScheduler()
    scheduler.states["4242"] = "RUNNING"
    quota = QuotaManager({}, default_limit=100)
    manager = JobManager(store, scheduler, quota)
    await manager.poll(job_id)
    ready = await manager.mark_ready(
        job_id,
        node="old-node",
        container_endpoint="10.0.0.7:2222",
        relay_endpoint="127.0.0.1:31001",
        generation=7,
        slurm_job_id="4242",
    )
    assert ready.state == jobs.READY
    store.record_ack(job_id, "9999", "cluster-2", now=103.0)

    # A stays alive while 9999 is unobservable: reconciliation restores READY
    # for A with the conflict still pending.
    await manager.reconcile_job(job_id)
    restored = store.load_record(job_id)
    assert restored.state == jobs.READY
    assert restored.uncertainty_code == "scheduler_id_conflict"
    assert restored.container_endpoint == "10.0.0.7:2222"

    # A terminates and B becomes the primary.  The READY lifecycle state must
    # be reset so the new primary's observation can attach it.
    scheduler.states["4242"] = "COMPLETED"
    scheduler.states["9999"] = new_primary_state
    await manager.reconcile_job(job_id)
    switched = store.load_record(job_id)
    assert switched.slurm_job_id == "9999"
    assert switched.state == expected_state
    assert switched.state != jobs.READY
    assert switched.container_endpoint is None
    assert switched.relay_endpoint is None
    assert store.load_ready(job_id) is None
    assert store.load_relay(job_id) is None

    if expected_state == jobs.STARTING:
        attached = await manager.mark_ready(
            job_id,
            node="new-node",
            container_endpoint="10.0.0.8:2222",
            relay_endpoint="127.0.0.1:31002",
            generation=switched.generation,
            slurm_job_id="9999",
        )
        assert attached.state == jobs.READY
        assert attached.node == "new-node"
        assert attached.container_endpoint == "10.0.0.8:2222"


@pytest.mark.asyncio
async def test_inflight_mark_ready_old_scheduler_id_rejected_after_reopen(
    tmp_path,
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "inflight-ready-reopen")
    request = PlanInput(
        principal="A",
        target="rosi",
        queue="short",
        request_id="inflight-ready-reopen",
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    admitted = store.reserve_intent(snapshot, request, plan, now=100.0)
    job_id = admitted.record.job_id
    store.authorize_dispatch(
        job_id, admitted.dispatch_token, snapshot, now=101.0
    )
    store.record_ack(job_id, "4242", "cluster-1", now=102.0)

    switched: list[str] = []

    def reopen_during_ready_publish(phase, record):
        if phase != "before_ready_publish" or switched:
            return
        switched.append(phase)

        def mark_terminal(current):
            current.state = jobs.TERMINAL
            current.charged = False
            current.terminal_reason = "scheduler_completed"
            current.terminal_at = 105.0
            return current

        store.mutate_record(
            job_id,
            expected_revision=None,
            mutate=mark_terminal,
            now=105.0,
        )
        store.record_ack(job_id, "9999", "cluster-2", now=106.0)

    scheduler = ManagedScheduler()
    scheduler.states["4242"] = "RUNNING"
    quota = QuotaManager({}, default_limit=100)
    manager = JobManager(
        store,
        scheduler,
        quota,
        phase_hook=reopen_during_ready_publish,
    )
    starting = await manager.poll(job_id)
    assert starting.state == jobs.STARTING
    assert starting.generation == 0

    # A stale attach for old primary 4242 computed generation 0 + 1 before
    # the terminal reopen switched the primary to 9999 and bumped generation.
    with pytest.raises(jobs.JobError) as excinfo:
        await manager.mark_ready(
            job_id,
            node="old-node",
            container_endpoint="10.0.0.7:2222",
            relay_endpoint="127.0.0.1:31001",
            generation=1,
            slurm_job_id="4242",
        )
    assert str(excinfo.value) == "stale_scheduler_id"
    assert switched == ["before_ready_publish"]
    current = store.load_record(job_id)
    assert current.slurm_job_id == "9999"
    assert current.state == jobs.SUBMISSION_UNKNOWN
    assert current.generation == 1
    assert current.node is None
    assert current.container_endpoint is None
    assert current.relay_endpoint is None
    assert current.ready_at is None
    assert current.auth_verified is False
    assert store.load_ready(job_id) is None
    assert store.load_relay(job_id) is None


@pytest.mark.asyncio
async def test_ready_ahead_of_record_generation_recovers_after_crash(
    tmp_path, monkeypatch
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "ready-ahead-crash")
    request = PlanInput(
        principal="A",
        target="rosi",
        queue="short",
        request_id="ready-ahead-crash",
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    admitted = store.reserve_intent(snapshot, request, plan, now=100.0)
    job_id = admitted.record.job_id
    store.authorize_dispatch(
        job_id, admitted.dispatch_token, snapshot, now=101.0
    )
    store.record_ack(job_id, "4242", "cluster-1", now=102.0)

    scheduler = ManagedScheduler()
    scheduler.states["4242"] = "RUNNING"
    quota = QuotaManager({}, default_limit=100)
    manager = JobManager(store, scheduler, quota)
    starting = await manager.poll(job_id)
    assert starting.state == jobs.STARTING
    assert starting.generation == 0

    def crash_record_save(record, *, now=None):
        raise SimulatedCrash("ready_ahead_record_save")

    monkeypatch.setattr(store, "save_record", crash_record_save)
    with pytest.raises(SimulatedCrash):
        await manager.mark_ready(
            job_id,
            node="ready-ahead-node",
            container_endpoint="10.0.0.7:2222",
            relay_endpoint="127.0.0.1:31001",
            generation=7,
        )
    monkeypatch.undo()

    # ready.json was persisted before the crashing record save, so its
    # generation is ahead of the still-persisted STARTING record.
    crashed = store.load_record(job_id)
    assert crashed.state == jobs.STARTING
    assert crashed.generation == 0
    ready_payload = store.load_ready(job_id)
    assert ready_payload["generation"] == 7
    assert ready_payload["slurm_job_id"] == "4242"

    await manager.reconcile_job(job_id)
    recovered = store.load_record(job_id)
    assert recovered.state == jobs.READY
    assert recovered.generation == 7
    assert recovered.node == "ready-ahead-node"
    assert recovered.container_endpoint == "10.0.0.7:2222"
    assert recovered.relay_endpoint == "127.0.0.1:31001"


@pytest.mark.asyncio
async def test_active_conflict_unverifiable_second_id_requires_operator_resolution(
    tmp_path,
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "active-conflict-unknown")
    request = PlanInput(
        principal="A",
        target="rosi",
        queue="short",
        request_id="active-conflict-unknown",
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    admitted = store.reserve_intent(snapshot, request, plan, now=100.0)
    job_id = admitted.record.job_id
    store.authorize_dispatch(
        job_id, admitted.dispatch_token, snapshot, now=101.0
    )
    store.record_ack(job_id, "4242", "cluster-1", now=102.0)
    store.record_ack(job_id, "9999", "cluster-2", now=103.0)

    scheduler = ManagedScheduler()
    scheduler.states["4242"] = "COMPLETED"
    # 9999 has no observable scheduler row -> unavailable/inconclusive.
    quota = QuotaManager({}, default_limit=100)
    manager = JobManager(store, scheduler, quota)
    await manager.reconcile_job(job_id)
    record = store.load_record(job_id)
    assert record.state != jobs.TERMINAL
    assert record.charged is True
    assert record.slurm_job_id == "9999"
    assert record.uncertainty_code == "scheduler_id_conflict"
    assert quota.counted("A", "rosi") == 1
    with pytest.raises(jobs.JobError):
        store.operator_release(
            job_id,
            reason="cannot prove absent",
            operator="admin",
            scheduler_evidence="squeue empty",
            confirmed_absent=True,
        )


@pytest.mark.asyncio
async def test_terminal_late_ack_crash_before_record_save_recovers_charge(
    tmp_path, monkeypatch
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "late-ack-crash")
    request = PlanInput(
        principal="A",
        target="rosi",
        queue="short",
        request_id="late-ack-crash-1",
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    admitted = store.reserve_intent(snapshot, request, plan, now=100.0)
    job_id = admitted.record.job_id
    released = store.operator_release(
        job_id, reason="operator absent", operator="admin", now=101.0
    )
    assert released.state == jobs.TERMINAL and released.charged is False

    def crash_record_save(record, *, now=None):
        raise SimulatedCrash("record_ack_job_json")

    monkeypatch.setattr(store, "save_record", crash_record_save)
    with pytest.raises(SimulatedCrash):
        store.record_ack(job_id, "8888", "cluster-1", now=102.0)
    monkeypatch.undo()
    # job.json stayed terminal but scheduler/submission evidence is durable,
    # so reconciliation reopens the accepted id and retains the charge.
    assert store.load_record(job_id).state == jobs.TERMINAL
    scheduler = ManagedScheduler()
    scheduler.states["8888"] = "PENDING"
    quota = QuotaManager({}, default_limit=100)
    manager = JobManager(store, scheduler, quota)
    await manager.reconcile_job(job_id)
    recovered = store.load_record(job_id)
    assert recovered.state == jobs.PENDING
    assert recovered.slurm_job_id == "8888"
    assert recovered.charged is True
    assert quota.counted("A", "rosi") == 1
    scheduler.states["8888"] = "COMPLETED"
    await manager.reconcile_job(job_id)
    finished = store.load_record(job_id)
    assert finished.state == jobs.TERMINAL
    assert finished.charged is False
    assert quota.counted("A", "rosi") == 0


@pytest.mark.asyncio
async def test_late_ack_reopen_clears_stale_ready_artifacts_and_bumps_generation(
    tmp_path,
):
    store = JobStore(tmp_path / "late-ack-ready")
    job_id = jobs.new_job_id()
    record = JobRecord(
        job_id=job_id,
        request_id="late-ack-ready",
        owner_client_id="agent",
        target="hal",
        kind="private",
        state=jobs.TERMINAL,
        slurm_job_id="4242",
        cluster="cluster-1",
        scheduler_state="COMPLETED",
        node="old-node",
        container_endpoint="10.0.0.7:2222",
        relay_endpoint="127.0.0.1:31001",
        relay_host="127.0.0.1",
        relay_port=31001,
        relay_pid=4242,
        generation=7,
        terminal_reason="scheduler_completed",
        terminal_at=12.0,
        ready_at=10.5,
        auth_verified=True,
        auth_verified_at=10.6,
        scheduler_running_at=10.4,
        charged=False,
    )
    store.save_record(record)
    store.save_ready(
        job_id,
        {
            "node": "old-node",
            "container_endpoint": "10.0.0.7:2222",
            "relay_endpoint": "127.0.0.1:31001",
            "generation": 7,
        },
    )
    store.save_relay(
        job_id,
        {
            "endpoint": "127.0.0.1:31001",
            "host": "127.0.0.1",
            "port": 31001,
            "pid": 4242,
            "generation": 7,
        },
    )
    store.save_scheduler(
        job_id,
        {
            "slurm_job_id": "8888",
            "cluster": "cluster-1",
            "late_ack": True,
            "previous_slurm_job_id": "4242",
        },
    )
    store.save_submission(
        job_id,
        {
            "status": "unknown",
            "dispatch_state": "late_ack",
            "slurm_job_id": "8888",
            "late_ack": True,
            "previous_slurm_job_id": "4242",
        },
    )
    store.save_terminal(
        job_id,
        {
            "superseded": True,
            "late_slurm_job_id": "8888",
            "slurm_job_id": "4242",
        },
    )

    scheduler = FakeScheduler()
    scheduler.states["4242"] = "COMPLETED"
    scheduler.states["8888"] = "PENDING"
    quota = QuotaManager({}, default_limit=10)
    manager = JobManager(store, scheduler, quota)
    await manager.reconcile_job(job_id)

    reopened = store.load_record(job_id)
    assert reopened.state == jobs.PENDING
    assert reopened.slurm_job_id == "8888"
    assert reopened.charged is True
    assert reopened.generation == 8
    assert reopened.node is None
    assert reopened.container_endpoint is None
    assert reopened.relay_endpoint is None
    assert reopened.relay_host is None
    assert reopened.relay_port is None
    assert reopened.relay_pid is None
    assert reopened.ready_at is None
    assert reopened.auth_verified is False
    assert reopened.auth_verified_at is None
    assert reopened.scheduler_running_at is None
    assert store.load_ready(job_id) is None
    assert store.load_relay(job_id) is None


@pytest.mark.asyncio
async def test_terminal_conflicting_ack_crash_before_record_save_recovers_both_ids(
    tmp_path, monkeypatch
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "conflict-ack-crash")
    request = PlanInput(
        principal="A",
        target="rosi",
        queue="short",
        request_id="conflict-ack-crash-1",
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    admitted = store.reserve_intent(snapshot, request, plan, now=100.0)
    job_id = admitted.record.job_id
    store.authorize_dispatch(
        job_id, admitted.dispatch_token, snapshot, now=101.0
    )
    store.record_ack(job_id, "4242", "cluster-1", now=102.0)
    terminal = store.record_terminal(
        job_id, "scheduler_completed", scheduler_state="COMPLETED", now=103.0
    )
    assert terminal.state == jobs.TERMINAL and terminal.charged is False

    def crash_record_save(record, *, now=None):
        raise SimulatedCrash("conflicting_ack_job_json")

    monkeypatch.setattr(store, "save_record", crash_record_save)
    with pytest.raises(SimulatedCrash):
        store.record_ack(job_id, "9999", "cluster-2", now=104.0)
    monkeypatch.undo()
    assert store.load_record(job_id).state == jobs.TERMINAL
    scheduler = ManagedScheduler()
    scheduler.states["4242"] = "COMPLETED"
    scheduler.states["9999"] = "PENDING"
    quota = QuotaManager({}, default_limit=100)
    manager = JobManager(store, scheduler, quota)
    await manager.reconcile_job(job_id)
    recovered = store.load_record(job_id)
    assert recovered.state != jobs.TERMINAL
    assert recovered.charged is True
    assert recovered.slurm_job_id == "9999"
    assert "4242" in recovered.conflicting_slurm_job_ids
    assert "4242" in recovered.resolved_slurm_job_ids
    assert quota.counted("A", "rosi") == 1
    scheduler.states["9999"] = "COMPLETED"
    await manager.reconcile_job(job_id)
    finished = store.load_record(job_id)
    assert finished.state == jobs.TERMINAL
    assert finished.charged is False
    assert quota.counted("A", "rosi") == 0


@pytest.mark.asyncio
async def test_cancel_during_authorize_dispatch_releases_intent_and_lease(
    tmp_path, monkeypatch
):
    raw = _single_limit_raw()
    _cfg, snapshot = snapshot_for(raw)
    store = JobStore(tmp_path / "cancel-auth")
    scheduler = ManagedScheduler()
    quota = QuotaManager({}, default_limit=100)
    manager = JobManager(store, scheduler, quota)
    request = PlanInput(
        principal="A",
        target="rosi",
        queue="short",
        request_id="cancel-during-auth",
    )
    plan = resolve_effective_plan(snapshot, request, mode="submit")
    entered = threading.Event()
    release = threading.Event()
    real_authorize = store.authorize_dispatch

    def delayed_authorize(*args, **kwargs):
        entered.set()
        assert release.wait(timeout=5.0)
        return real_authorize(*args, **kwargs)

    monkeypatch.setattr(store, "authorize_dispatch", delayed_authorize)
    task = asyncio.create_task(manager.submit_managed(plan, request, snapshot))
    while not entered.is_set():
        await asyncio.sleep(0.005)
    task.cancel()
    # Let the worker thread finish persisting the submitting marker after the
    # waiter was cancelled; fenced cancellation cleanup must still release it.
    release.set()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert scheduler.submit_calls == 0
    records = store.scan()
    assert len(records) == 1
    job_id = records[0].job_id
    record = store.load_record(job_id)
    assert record.state == jobs.TERMINAL
    assert record.charged is False
    assert record.slurm_job_id is None
    assert record.terminal_reason == (
        "dispatch_aborted: submit_cancelled_before_dispatch"
    )
    submission = store.load_submission(job_id)
    assert submission is not None
    assert submission["status"] == "aborted"
    assert submission["dispatch_state"] == "aborted"
    assert submission["dispatch_lease"] is None
    assert jobs._submission_dispatch_in_flight(submission) is False
    assert quota.counted("A", "rosi") == 0

    # Neither reconciliation nor operator release is stuck on a phantom lease.
    report = await manager.reconcile_job(job_id)
    assert report.terminal == 1
    assert store.load_record(job_id).state == jobs.TERMINAL
    released = await manager.operator_release(
        job_id,
        reason="cancelled before dispatch",
        operator="admin",
    )
    assert released.state == jobs.TERMINAL
    assert released.charged is False


def test_late_ack_clears_rejected_failure_diagnostics(tmp_path):
    store = JobStore(tmp_path / "reopened")
    job_id = jobs.new_job_id()
    record = JobRecord(
        job_id=job_id,
        request_id="late-ack-diagnostic",
        owner_client_id="agent",
        target="hal",
        kind="private",
        schema_version=3,
        charged=True,
        correlation_token="cmcp-late-ack",
        scheduler_binding="cmcp-late-ack",
    )
    store.save_record(record)
    store.record_rejection(
        job_id,
        "scheduler_rejected: prepare_failed",
        now=20.0,
        failure_diagnostics=["prepare failed diagnostic"],
    )
    assert store.load_failure_diagnostics(job_id) == [
        "prepare failed diagnostic"
    ]

    reopened = store.record_ack(job_id, "8888", "cluster-1", now=21.0)
    assert reopened.state == jobs.SUBMISSION_UNKNOWN
    assert reopened.terminal_reason is None
    submission = store.load_submission(job_id)
    assert submission["status"] == "unknown"
    assert "failure_diagnostics" not in submission
    assert store.load_failure_diagnostics(job_id) == []

    # Even a stale submission key on a non-rejected status is not served.
    stale = dict(submission)
    stale["status"] = "unknown"
    stale["failure_diagnostics"] = ["stale diagnostic"]
    store.save_submission(job_id, stale)
    assert store.load_failure_diagnostics(job_id) == []


@pytest.mark.asyncio
async def test_rejected_failure_diagnostics_survive_restart_reconcile(tmp_path):
    manager, _scheduler, store, _quota = build(tmp_path)
    job_id = jobs.new_job_id()
    record = JobRecord(
        job_id=job_id,
        request_id="reject-recovery-diag",
        owner_client_id="agent",
        target="hal",
        kind="private",
        schema_version=3,
        charged=True,
        correlation_token="cmcp-recovery-secret",
        scheduler_binding="cmcp-recovery-secret",
    )
    store.save_record(record)
    expected = [
        "Prepared clean image lacks /computemcp/workspace/input",
        "[redacted]",
    ]
    store.record_rejection(
        job_id,
        "scheduler_rejected: prepare_failed",
        now=30.0,
        failure_diagnostics=[
            "Prepared clean image lacks /computemcp/workspace/input",
            "Authorization: Basic cmcp-recovery-secret",
        ],
    )
    terminal_before = store.load_terminal(job_id)
    submission_before = store.load_submission(job_id)
    assert terminal_before["failure_diagnostics"] == expected
    assert submission_before["failure_diagnostics"] == expected

    restarted, _scheduler2, restarted_store, _quota2 = build(tmp_path)
    await restarted.reconcile_all()
    assert restarted_store.load_terminal(job_id)["failure_diagnostics"] == expected
    assert restarted_store.load_submission(job_id)["failure_diagnostics"] == expected
    assert restarted_store.load_failure_diagnostics(
        job_id, record=restarted_store.load_record(job_id)
    ) == expected
    assert restarted_store.load_record(job_id).state == jobs.TERMINAL
