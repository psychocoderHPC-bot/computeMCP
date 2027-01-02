# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Unit tests for the durable job registry and quota core."""

from __future__ import annotations

import asyncio
import errno
import json
import os
import socket
import threading
import time
from pathlib import Path

import pytest

from compute_mcp import jobs
from compute_mcp.jobs import (
    JobManager,
    JobRecord,
    JobRequest,
    JobStore,
    QuotaManager,
    IllegalTransition,
    InvalidJobId,
    LockTimeout,
    QuotaExceeded,
    RequestIdConflict,
)


def _scheduler_id(reference):
    if isinstance(reference, JobRecord):
        return reference.slurm_job_id
    return str(reference)


class FakeScheduler:
    """Minimal stateful scheduler; every call is counted."""

    def __init__(self) -> None:
        self._next = 1000
        self.jobs: dict[str, str] = {}
        self.tokens: dict[str, str] = {}
        self.states: dict[str, str] = {}
        self.submit_calls = 0
        self.query_calls = 0
        self.cancel_calls = 0
        self.reject = False

    def submit(self, record: JobRecord) -> str:
        self.submit_calls += 1
        if self.reject:
            raise jobs.SchedulerRejected("partition unavailable")
        self._next += 1
        slurm_id = str(self._next)
        self.jobs[slurm_id] = record.correlation_token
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

    def set_state(self, slurm_job_id: str, state: str) -> None:
        self.states[slurm_job_id] = state


def make_manager(tmp_path, scheduler=None, *, limit=None, default_limit=1, **kwargs):
    scheduler = scheduler or FakeScheduler()
    store = JobStore(tmp_path / "state")
    limits = {} if limit is None else {"agent": {"hal": limit}}
    quota = QuotaManager(
        limits,
        default_limit=default_limit,
        snapshot=store.scan,
        guard=store.quota_lock,
    )
    manager = JobManager(store, scheduler, quota, **kwargs)
    return manager, scheduler, store, quota


def request(request_id="req-1", *, client="agent", target="hal", kind="private", **params):
    return JobRequest(
        client_id=client,
        target=target,
        request_id=request_id,
        kind=kind,
        parameters=dict(params),
    )


# ---------------------------------------------------------------------------
# Identity and lifecycle
# ---------------------------------------------------------------------------


def test_job_id_is_opaque_unique_and_path_safe():
    ids = {jobs.new_job_id() for _ in range(64)}
    assert len(ids) == 64
    for job_id in ids:
        assert jobs.validate_job_id(job_id) == job_id
    first, second = sorted(ids)[:2]
    assert jobs.job_name_token(first) != jobs.job_name_token(second)
    assert jobs.managed_job_name(first).startswith("computemcp-")
    assert len(jobs.managed_job_name(first)) == 31


def test_remote_state_defaults_to_the_target_and_survives_a_round_trip():
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="r",
        owner_client_id="agent",
        target="hal",
        kind="private",
    )
    assert record.remote_state == jobs.REMOTE_STATE_TARGET
    payload = record.to_dict()
    assert payload["remote_state"] == jobs.REMOTE_STATE_TARGET
    assert JobRecord.from_dict(payload).remote_state == jobs.REMOTE_STATE_TARGET


def test_a_record_without_remote_state_is_rejected():
    """The legacy gateway-side state layout is no longer accepted."""
    payload = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="r",
        owner_client_id="agent",
        target="hal",
        kind="private",
    ).to_dict()
    del payload["remote_state"]
    with pytest.raises(jobs.JobError):
        JobRecord.from_dict(payload)
    payload["remote_state"] = "gateway"
    with pytest.raises(jobs.JobError):
        JobRecord.from_dict(payload)


def test_remote_state_rejects_unknown_values():
    with pytest.raises(jobs.JobError):
        JobRecord(
            job_id=jobs.new_job_id(),
            request_id="r",
            owner_client_id="agent",
            target="hal",
            kind="private",
            remote_state="elsewhere",
        )


def test_legal_transition_graph_and_illegal_jumps():
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="r",
        owner_client_id="agent",
        target="hal",
        kind="private",
    )
    jobs.transition(record, jobs.PENDING)
    jobs.transition(record, jobs.STARTING)
    jobs.transition(record, jobs.READY)
    jobs.transition(record, jobs.STOPPING)
    jobs.transition(record, jobs.TERMINAL, reason="done")
    assert record.state == jobs.TERMINAL
    assert record.terminal_reason == "done"
    # Terminal is absorbing.
    with pytest.raises(IllegalTransition):
        jobs.transition(record, jobs.READY)
    # Repeating the current state is an idempotent no-op.
    jobs.transition(record, jobs.TERMINAL, reason="again")
    assert record.terminal_reason == "again"

    fresh = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="r2",
        owner_client_id="agent",
        target="hal",
        kind="private",
    )
    # submitting cannot jump straight to ready.
    with pytest.raises(IllegalTransition):
        jobs.transition(fresh, jobs.READY)
    jobs.transition(fresh, jobs.SUBMISSION_UNKNOWN)
    jobs.transition(fresh, jobs.PENDING)
    jobs.transition(fresh, jobs.TERMINAL)


@pytest.mark.parametrize(
    "bad",
    [
        "",
        "job-xyz",
        "job-../../etc/passwd",
        "../job-0123456789abcdef0123456789abcdef",
        "/tmp/job-0123456789abcdef0123456789abcdef",
        "job-0123456789abcdef0123456789abcde\x00",
        "job-0123456789abcdef0123456789ABCDEF",
    ],
)
def test_store_rejects_bad_and_traversal_job_ids(tmp_path, bad):
    store = JobStore(tmp_path / "state")
    with pytest.raises(InvalidJobId):
        store.load_record(bad)
    with pytest.raises(InvalidJobId):
        store.job_dir(bad)


# ---------------------------------------------------------------------------
# Durable store
# ---------------------------------------------------------------------------


def test_store_roundtrip_all_files_and_no_temp_leftovers(tmp_path):
    store = JobStore(tmp_path / "state")
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="req",
        owner_client_id="agent",
        target="hal",
        kind="private",
        parameters={"nodes": 1},
        root_mode="clean",
        base_digest="sha256:abc",
        home="/scratch/agent",
    )
    store.save_record(record)
    store.save_submission(record.job_id, {"status": "intent"})
    store.save_scheduler(record.job_id, {"slurm_job_id": "42"})
    store.write_settings(record.job_id, {"B": "2", "A": "1"})
    store.save_ready(record.job_id, {"node": "n1"})
    store.save_relay(record.job_id, {"endpoint": "r:1"})
    store.save_terminal(record.job_id, {"reason": "done"})

    loaded = store.load_record(record.job_id)
    assert loaded.to_dict() == record.to_dict()
    assert store.load_submission(record.job_id)["status"] == "intent"
    assert store.load_scheduler(record.job_id)["slurm_job_id"] == "42"
    assert store.read_settings(record.job_id) == "A=1\nB=2\n"
    assert store.load_ready(record.job_id)["node"] == "n1"
    assert store.load_relay(record.job_id)["endpoint"] == "r:1"
    assert store.load_terminal(record.job_id)["reason"] == "done"

    assert [item.job_id for item in store.scan()] == [record.job_id]
    leftovers = [
        path
        for path in store.job_dir(record.job_id).iterdir()
        if path.name.startswith(".") and ".tmp-" in path.name
    ]
    assert leftovers == []


def test_store_scan_skips_foreign_and_corrupt_entries(tmp_path):
    store = JobStore(tmp_path / "state")
    good = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="ok",
        owner_client_id="agent",
        target="hal",
        kind="private",
    )
    store.save_record(good)
    (store.jobs_dir / "not-a-job").mkdir()
    corrupt_id = jobs.new_job_id()
    (store.jobs_dir / corrupt_id).mkdir()
    (store.jobs_dir / corrupt_id / "job.json").write_text("{not json", encoding="utf-8")

    scanned = store.scan()
    assert [item.job_id for item in scanned] == [good.job_id]
    assert any(name == corrupt_id for name, _ in store.last_scan_errors)


# ---------------------------------------------------------------------------
# Locks
# ---------------------------------------------------------------------------


def _lock_payload(
    *, pid=None, lease_until=None, host=None, start_ticks=None, token="test-token"
):
    return {
        "host": socket.gethostname() if host is None else host,
        "boot_id": "",
        "pid": os.getpid() if pid is None else pid,
        "start_ticks": start_ticks,
        "lease_until": time.time() + 60 if lease_until is None else lease_until,
        "created_at": time.time() - 100,
        "token": token,
    }


def test_lock_live_and_contention(tmp_path):
    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    lock = store.acquire_lock(job_id, timeout=0.5)
    try:
        assert store.lock_is_stale(job_id) is False
        with pytest.raises(LockTimeout):
            store.acquire_lock(job_id, timeout=0.05, poll_interval=0.005)
    finally:
        lock.release()
    assert store.read_lock(job_id) is None


def test_lock_stale_by_dead_pid_and_remote_expired_lease(tmp_path):
    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    store.ensure_job_dir(job_id)
    lock_path = store.lock_path(job_id)

    lock_path.write_text(json.dumps(_lock_payload(pid=2_000_000_000)), encoding="utf-8")
    assert store.lock_is_stale(job_id) is True
    acquired = store.acquire_lock(job_id, timeout=0.5)
    acquired.release()

    lock_path.write_text(
        json.dumps(
            _lock_payload(
                host="remote-host", lease_until=time.time() - 1
            )
        ),
        encoding="utf-8",
    )
    assert store.lock_is_stale(job_id) is True
    acquired = store.acquire_lock(job_id, timeout=0.5)
    acquired.release()


def test_lock_oversized_pid_is_stale_without_overflow(tmp_path):
    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    store.ensure_job_dir(job_id)
    lock_path = store.lock_path(job_id)
    for oversized in (2**31, 2**63, 10**100):
        assert jobs._pid_alive(oversized) is False
        lock_path.write_text(
            json.dumps(_lock_payload(pid=oversized, start_ticks=None)),
            encoding="utf-8",
        )
        assert store.lock_is_stale(job_id) is True
        acquired = store.acquire_lock(job_id, timeout=0.5)
        acquired.release()


def test_proc_start_ticks_tolerates_non_ascii_comm(monkeypatch):
    stat_line = (
        b"4242 (caf\xc3\xa9\xff) S 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 "
        b"12345 21 22\n"
    )
    target = jobs.Path("/proc/4242/stat")
    original_read_bytes = jobs.Path.read_bytes

    def fake_read_bytes(self):
        if self == target:
            return stat_line
        return original_read_bytes(self)

    monkeypatch.setattr(jobs.Path, "read_bytes", fake_read_bytes)
    assert jobs._proc_start_ticks(4242) == 12345


def test_lock_live_local_pid_not_stale_after_lease_expiry(tmp_path):
    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    store.ensure_job_dir(job_id)
    lock_path = store.lock_path(job_id)
    live = _lock_payload(
        pid=os.getpid(),
        start_ticks=jobs._proc_start_ticks(os.getpid()),
        lease_until=time.time() - 1,
    )
    lock_path.write_text(json.dumps(live), encoding="utf-8")
    # The local live holder still owns the lock despite wall-clock expiry.
    assert store.lock_is_stale(job_id) is False
    with pytest.raises(LockTimeout):
        store.acquire_lock(job_id, timeout=0.05, poll_interval=0.005)
    # Even an expired lease is stale once the recorded start ticks differ.
    reused = dict(live)
    reused["start_ticks"] = (live["start_ticks"] or 0) + 1
    lock_path.write_text(json.dumps(reused), encoding="utf-8")
    assert store.lock_is_stale(job_id) is True


def test_lock_unverifiable_start_ticks_honor_expired_lease(tmp_path):
    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    store.ensure_job_dir(job_id)
    lock_path = store.lock_path(job_id)
    for bad_ticks in (None, "not-an-int", True):
        expired = _lock_payload(
            pid=os.getpid(),
            start_ticks=bad_ticks,
            lease_until=time.time() - 1,
        )
        lock_path.write_text(json.dumps(expired), encoding="utf-8")
        assert store.lock_is_stale(job_id) is True
        acquired = store.acquire_lock(job_id, timeout=0.5)
        acquired.release()
        # A still-valid lease remains authoritative even when start ticks
        # cannot be verified.
        live_lease = _lock_payload(
            pid=os.getpid(),
            start_ticks=bad_ticks,
            lease_until=time.time() + 60,
        )
        lock_path.write_text(json.dumps(live_lease), encoding="utf-8")
        assert store.lock_is_stale(job_id) is False


def test_lock_unavailable_proc_start_ticks_honors_expired_lease(
    tmp_path, monkeypatch
):
    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    store.ensure_job_dir(job_id)
    lock_path = store.lock_path(job_id)
    lock_path.write_text(
        json.dumps(
            _lock_payload(
                pid=os.getpid(),
                start_ticks=12345,
                lease_until=time.time() - 1,
            )
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(jobs, "_proc_start_ticks", lambda pid: None)
    assert store.lock_is_stale(job_id) is True


def test_lock_renew_keeps_ownership(tmp_path, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(jobs, "_now", lambda: clock[0])
    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    lock = store.acquire_lock(job_id, timeout=0.5, lease_seconds=0.05)
    try:
        before = json.loads(lock.path.read_text(encoding="utf-8"))
        assert before["lease_until"] == clock[0] + 0.05
        # A live local holder is authoritative even after lease expiry.
        assert store.lock_is_stale(
            job_id, now=before["lease_until"] + 1.0
        ) is False
        clock[0] += 5.0
        lock.renew(lease_seconds=60)
        after = json.loads(lock.path.read_text(encoding="utf-8"))
        assert after["token"] == before["token"]
        assert after["lease_until"] == clock[0] + 60.0
        assert after["lease_until"] > before["lease_until"]
        assert store.lock_is_stale(
            job_id, now=after["lease_until"] + 1.0
        ) is False
    finally:
        lock.release()


def test_lock_staleness_defaults_to_injected_clock(tmp_path, monkeypatch):
    clock = [1000.0]
    monkeypatch.setattr(jobs, "_now", lambda: clock[0])
    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    store.ensure_job_dir(job_id)
    lock_path = store.lock_path(job_id)
    lock_path.write_text(
        json.dumps(
            _lock_payload(host="remote-host", lease_until=1000.5)
        ),
        encoding="utf-8",
    )
    assert store.lock_is_stale(job_id) is False
    clock[0] = 1000.5
    assert store.lock_is_stale(job_id) is True


def test_lock_renew_and_release_fenced_against_replacement(tmp_path):
    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    lock_a = store.acquire_lock(job_id, timeout=0.5)
    try:
        path = lock_a.path
        replacement = _lock_payload(token="successor-token")
        replacement["identity"] = "shared:hal:owner-b"
        tmp = path.with_name("successor.tmp")
        tmp.write_text(json.dumps(replacement), encoding="utf-8")
        os.replace(tmp, path)
        # A's renewal must fail without overwriting B's lock.
        with pytest.raises(jobs.JobError):
            lock_a.renew(lease_seconds=60)
        assert json.loads(path.read_text(encoding="utf-8"))["token"] == (
            "successor-token"
        )
        # A's release must not unlink the successor inode.
        lock_a.release()
        assert path.exists()
        assert json.loads(path.read_text(encoding="utf-8"))["token"] == (
            "successor-token"
        )
        # The successor can still renew and release cleanly.
        lock_b = jobs._FileLock(
            path, replacement, stat=os.lstat(path)
        )
        lock_b.renew(lease_seconds=60)
        assert store.lock_is_stale(job_id) is False
        lock_b.release()
        assert not path.exists()
    finally:
        lock_a.release()


def test_lock_fallback_publish_without_hardlinks_is_complete(tmp_path, monkeypatch):
    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()

    def deny_link(_src, _dst):
        raise OSError(errno.EPERM, "hard links are not supported")

    monkeypatch.setattr(jobs.os, "link", deny_link)
    lock = store.acquire_lock(job_id, timeout=0.5)
    try:
        payload = json.loads(lock.path.read_text(encoding="utf-8"))
        assert payload["token"] == lock.owner["token"]
        assert payload["pid"] == os.getpid()
    finally:
        lock.release()
    assert not lock.path.exists()


# ---------------------------------------------------------------------------
# Submission and idempotency
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_request_id_returns_existing_job_without_resubmitting(tmp_path):
    manager, scheduler, store, quota = make_manager(tmp_path)
    first = await manager.submit(request("same", nodes=1))
    second = await manager.submit(request("same", nodes=1))
    assert second.job_id == first.job_id
    assert scheduler.submit_calls == 1
    assert quota.counted("agent", "hal") == 1
    assert store.load_submission(first.job_id)["status"] == "accepted"


@pytest.mark.asyncio
async def test_request_id_reuse_with_different_parameters_conflicts(tmp_path):
    manager, *_ = make_manager(tmp_path)
    await manager.submit(request("same", nodes=1))
    with pytest.raises(RequestIdConflict):
        await manager.submit(request("same", nodes=2))


@pytest.mark.asyncio
async def test_definitive_scheduler_rejection_releases_quota(tmp_path):
    manager, scheduler, store, quota = make_manager(tmp_path)
    scheduler.reject = True
    with pytest.raises(jobs.SubmissionRejected):
        await manager.submit(request("rejected"))
    record = store.find_by_request_id("rejected")
    assert record.state == jobs.TERMINAL
    assert quota.counted("agent", "hal") == 0
    # The slot is free again.
    scheduler.reject = False
    accepted = await manager.submit(request("after-reject"))
    assert accepted.state == jobs.PENDING


@pytest.mark.asyncio
async def test_aborted_dispatch_marker_overrides_authorized_at_for_unsent_recovery(
    tmp_path,
):
    manager, scheduler, store, quota = make_manager(tmp_path, limit=1)
    job_id = jobs.new_job_id()
    record = JobRecord(
        job_id=job_id,
        request_id="cancelled-unsent",
        owner_client_id="agent",
        target="hal",
        kind="private",
        state=jobs.SUBMITTING,
        charged=True,
        correlation_token="cmcp-cancelled-unsent",
    )
    store.save_record(record)
    store.save_submission(
        job_id,
        {
            "status": "aborted",
            "dispatch_state": "aborted",
            "dispatch_token": "dispatch-token",
            "authorized_at": 10.0,
            "aborted_before_dispatch": True,
        },
    )
    assert jobs._submission_is_unsent(store.load_submission(job_id)) is True
    await quota.restore(store.scan())
    assert quota.counted("agent", "hal") == 1

    report = await manager.reconcile_all()

    recovered = store.load_record(job_id)
    assert recovered.state == jobs.TERMINAL
    assert recovered.charged is False
    assert recovered.terminal_reason == "dispatch_aborted: reconcile_unsent_intent"
    assert report.terminal == 1
    assert report.uncertain == 0
    assert quota.counted("agent", "hal") == 0
    assert scheduler.query_calls == 0
    assert scheduler.submit_calls == 0


@pytest.mark.asyncio
async def test_shared_jobs_do_not_consume_private_quota(tmp_path):
    manager, scheduler, store, quota = make_manager(tmp_path, limit=1)
    private = await manager.submit(request("private", kind="private"))
    shared_one = await manager.submit(request("shared-1", kind="shared"))
    shared_two = await manager.submit(request("shared-2", kind="shared"))
    assert {private.kind, shared_one.kind, shared_two.kind} == {"private", "shared"}
    assert quota.counted("agent", "hal") == 1
    with pytest.raises(QuotaExceeded):
        await manager.submit(request("private-2", kind="private"))


@pytest.mark.asyncio
async def test_settings_env_written_before_submission(tmp_path):
    manager, scheduler, store, _ = make_manager(tmp_path)
    record = await manager.submit(
        JobRequest(
            client_id="agent",
            target="hal",
            request_id="settings",
            settings={"ROOT_MODE": "clean", "IMAGE": "base.sif"},
        )
    )
    assert store.read_settings(record.job_id) == "IMAGE=base.sif\nROOT_MODE=clean\n"


@pytest.mark.asyncio
async def test_failed_legacy_submit_invalid_settings_leaves_no_visible_job_dir(
    tmp_path,
):
    manager, scheduler, store, quota = make_manager(tmp_path)
    with pytest.raises(jobs.JobError):
        await manager.submit(
            JobRequest(
                client_id="agent",
                target="hal",
                request_id="bad-settings",
                settings={"X": "a\nb"},
            )
        )
    assert [
        path.name
        for path in store.jobs_dir.iterdir()
        if not path.name.startswith(".")
    ] == []
    snapshot = store.snapshot()
    assert snapshot.complete is True
    assert snapshot.errors == ()
    assert quota.counted("agent", "hal") == 0
    accepted = await manager.submit(
        JobRequest(
            client_id="agent",
            target="hal",
            request_id="after-bad-settings",
            settings={"X": "ok"},
        )
    )
    assert accepted.state == jobs.PENDING
    assert scheduler.submit_calls == 1


@pytest.mark.asyncio
async def test_crash_mid_legacy_intent_staging_does_not_poison_snapshot(
    tmp_path, monkeypatch
):
    manager, scheduler, store, quota = make_manager(tmp_path)
    real_write_json = jobs._atomic_write_json

    def fail_on_job_json(path, payload):
        if path.name == "job.json":
            raise RuntimeError("simulated crash before job.json")
        real_write_json(path, payload)

    with monkeypatch.context() as patch:
        patch.setattr(jobs, "_atomic_write_json", fail_on_job_json)
        # Simulate process death so staging cleanup never runs.
        patch.setattr(jobs.shutil, "rmtree", lambda *args, **kwargs: None)
        with pytest.raises(RuntimeError, match="simulated crash"):
            await manager.submit(
                JobRequest(
                    client_id="agent",
                    target="hal",
                    request_id="crash-intent",
                    settings={"X": "1"},
                )
            )
    assert any(
        path.name.startswith(".tmp-") for path in store.jobs_dir.iterdir()
    )
    assert [
        path.name
        for path in store.jobs_dir.iterdir()
        if not path.name.startswith(".")
    ] == []
    snapshot = store.snapshot()
    assert snapshot.complete is True
    assert snapshot.errors == ()
    assert quota.counted("agent", "hal") == 0
    accepted = await manager.submit(request("after-intent-crash"))
    assert accepted.state == jobs.PENDING
    assert scheduler.submit_calls == 1


# ---------------------------------------------------------------------------
# Quota basics
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_quota_zero_disables_and_default_is_one():
    zero = QuotaManager({"agent": {"hal": 0}})
    with pytest.raises(QuotaExceeded):
        await zero.reserve("agent", "hal", "private", jobs.new_job_id())

    default = QuotaManager()
    await default.reserve("agent", "hal", "private", jobs.new_job_id())
    with pytest.raises(QuotaExceeded):
        await default.reserve("agent", "hal", "private", jobs.new_job_id())

    per_target = QuotaManager({"agent": {"hal": 1, "juwels": 0}})
    await per_target.reserve("agent", "hal", "private", jobs.new_job_id())
    with pytest.raises(QuotaExceeded):
        await per_target.reserve("agent", "juwels", "private", jobs.new_job_id())


# ---------------------------------------------------------------------------
# Cancellation and detach
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_stop_calls_cancel_and_confirmed_terminal_frees_quota(tmp_path):
    manager, scheduler, store, quota = make_manager(tmp_path)
    record = await manager.submit(request("stop-me"))
    await manager.mark_ready(
        record.job_id,
        node="n1",
        container_endpoint="c:2222",
        relay_endpoint="relay:31000",
        generation=2,
    )
    assert quota.counted("agent", "hal") == 1

    stopped = await manager.stop(record.job_id)
    assert stopped.state == jobs.STOPPING
    assert scheduler.cancel_calls == 1
    # Cancelling still holds the slot until terminal is confirmed.
    assert quota.counted("agent", "hal") == 1

    scheduler.set_state(record.slurm_job_id, "CANCELLED")
    terminal = await manager.poll(record.job_id)
    assert terminal.state == jobs.TERMINAL
    assert terminal.terminal_reason == "scheduler_cancelled"
    assert store.load_terminal(record.job_id)["reason"] == "scheduler_cancelled"
    assert quota.counted("agent", "hal") == 0


@pytest.mark.asyncio
async def test_shutdown_detaches_and_never_cancels(tmp_path):
    manager, scheduler, store, _ = make_manager(tmp_path)
    record = await manager.submit(request("keep-alive"))
    await manager.mark_ready(record.job_id, node="n1", relay_endpoint="r:1")

    detached = await manager.shutdown()
    assert [item.job_id for item in detached] == [record.job_id]
    assert scheduler.cancel_calls == 0
    assert store.load_record(record.job_id).state == jobs.READY


@pytest.mark.asyncio
@pytest.mark.parametrize("state", [jobs.SUBMITTING, jobs.SUBMISSION_UNKNOWN])
async def test_stop_cancels_submitting_and_unknown_records_with_scheduler_id(
    tmp_path, state
):
    scheduler = FakeScheduler()
    scheduler.states["4242"] = "RUNNING"
    store = JobStore(tmp_path / "state")
    quota = QuotaManager({}, default_limit=2)
    manager = JobManager(store, scheduler, quota)
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id=f"stop-{state}",
        owner_client_id="agent",
        target="hal",
        kind="private",
        state=state,
        slurm_job_id="4242",
        charged=True,
    )
    store.save_record(record)

    stopped = await manager.stop(record.job_id)
    assert stopped.state == jobs.STOPPING
    assert stopped.scheduler_state == "CANCELLING"
    assert scheduler.cancel_calls == 1
    assert scheduler.states["4242"] == "CANCELLED"
    assert store.load_record(record.job_id).state == jobs.STOPPING


@pytest.mark.asyncio
async def test_stop_cancels_primary_and_conflicting_scheduler_ids(tmp_path):
    scheduler = FakeScheduler()
    scheduler.states["4242"] = "RUNNING"
    scheduler.states["9999"] = "RUNNING"
    store = JobStore(tmp_path / "state")
    quota = QuotaManager({}, default_limit=2)
    manager = JobManager(store, scheduler, quota)
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="stop-conflict",
        owner_client_id="agent",
        target="hal",
        kind="private",
        state=jobs.SUBMISSION_UNKNOWN,
        slurm_job_id="4242",
        conflicting_slurm_job_ids=("9999",),
        charged=True,
        uncertainty_code="scheduler_id_conflict",
    )
    store.save_record(record)

    stopped = await manager.stop(record.job_id)
    assert stopped.state == jobs.STOPPING
    assert scheduler.cancel_calls == 2
    assert scheduler.states["4242"] == "CANCELLED"
    assert scheduler.states["9999"] == "CANCELLED"


@pytest.mark.asyncio
async def test_reconcile_stopping_conflict_cancels_promoted_scheduler_id(
    tmp_path,
):
    scheduler = FakeScheduler()
    scheduler.states["4242"] = "CANCELLED"
    scheduler.states["9999"] = "RUNNING"
    store = JobStore(tmp_path / "state")
    quota = QuotaManager({}, default_limit=2)
    manager = JobManager(store, scheduler, quota)
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="reconcile-stop-conflict",
        owner_client_id="agent",
        target="hal",
        kind="private",
        state=jobs.STOPPING,
        scheduler_state="CANCELLING",
        slurm_job_id="4242",
        conflicting_slurm_job_ids=("9999",),
        charged=True,
        uncertainty_code="scheduler_id_conflict",
    )
    store.save_record(record)

    report = await manager.reconcile_job(record.job_id)
    assert report.errors == []
    promoted = store.load_record(record.job_id)
    assert promoted.state == jobs.STOPPING
    assert promoted.slurm_job_id == "9999"
    assert scheduler.cancel_calls == 1
    assert scheduler.states["9999"] == "CANCELLED"

    await manager.reconcile_job(record.job_id)
    terminal = store.load_record(record.job_id)
    assert terminal.state == jobs.TERMINAL
    assert terminal.charged is False
    assert scheduler.cancel_calls == 1


@pytest.mark.asyncio
async def test_stop_refuses_authorized_in_flight_submission_without_id(
    tmp_path,
):
    scheduler = FakeScheduler()
    store = JobStore(tmp_path / "state")
    quota = QuotaManager({}, default_limit=2)
    manager = JobManager(store, scheduler, quota)
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="stop-in-flight",
        owner_client_id="agent",
        target="hal",
        kind="private",
        state=jobs.SUBMITTING,
        slurm_job_id=None,
        charged=True,
    )
    store.save_record(record)
    store.save_submission(
        record.job_id,
        {
            "status": "submitting",
            "dispatch_state": "submitting",
            "dispatch_token": "tok",
            "authorized_at": time.time(),
            "dispatch_lease": {"lease_until": time.time() + 600},
        },
    )

    with pytest.raises(jobs.AdmissionDenied) as excinfo:
        await manager.stop(record.job_id)
    assert excinfo.value.code == "conflict"
    assert scheduler.cancel_calls == 0
    current = store.load_record(record.job_id)
    assert current.state == jobs.SUBMITTING
    assert current.slurm_job_id is None
    assert current.revision == record.revision


@pytest.mark.asyncio
async def test_stop_attempts_all_conflicting_ids_when_scancel_fails(tmp_path):
    class FailingCancelScheduler(FakeScheduler):
        def __init__(self, fail_id):
            super().__init__()
            self.fail_id = fail_id
            self.cancelled = []

        def cancel(self, reference):
            sid = _scheduler_id(reference)
            if sid == self.fail_id:
                self.cancel_calls += 1
                raise RuntimeError(f"scancel failed: {sid}")
            self.cancelled.append(sid)
            super().cancel(reference)

    scheduler = FailingCancelScheduler("4242")
    scheduler.states["4242"] = "RUNNING"
    scheduler.states["9999"] = "RUNNING"
    store = JobStore(tmp_path / "state")
    quota = QuotaManager({}, default_limit=2)
    manager = JobManager(store, scheduler, quota)
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="stop-cancel-failure",
        owner_client_id="agent",
        target="hal",
        kind="private",
        state=jobs.SUBMISSION_UNKNOWN,
        slurm_job_id="4242",
        conflicting_slurm_job_ids=("9999",),
        charged=True,
        uncertainty_code="scheduler_id_conflict",
    )
    store.save_record(record)

    with pytest.raises(RuntimeError, match="scancel failed: 4242"):
        await manager.stop(record.job_id)
    assert scheduler.cancelled == ["9999"]
    assert scheduler.cancel_calls == 2
    assert scheduler.states["9999"] == "CANCELLED"
    assert store.load_record(record.job_id).state == jobs.STOPPING


@pytest.mark.asyncio
async def test_stop_continues_after_primary_id_promotion(tmp_path):
    class PromotingCancelScheduler(FakeScheduler):
        def __init__(self, store):
            super().__init__()
            self.store = store
            self.cancelled = []

        async def cancel(self, reference):
            sid = _scheduler_id(reference)
            self.cancelled.append(sid)
            self.cancel_calls += 1
            self.states[sid] = "CANCELLED"
            if sid == "4242":
                self.store.record_terminal(
                    reference.job_id,
                    "scheduler_cancelled",
                    scheduler_state="CANCELLED",
                    slurm_job_id="4242",
                )

    store = JobStore(tmp_path / "state")
    scheduler = PromotingCancelScheduler(store)
    scheduler.states["4242"] = "RUNNING"
    scheduler.states["9999"] = "RUNNING"
    quota = QuotaManager({}, default_limit=2)
    manager = JobManager(store, scheduler, quota)
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="stop-primary-promotion",
        owner_client_id="agent",
        target="hal",
        kind="private",
        state=jobs.STOPPING,
        scheduler_state="CANCELLING",
        slurm_job_id="4242",
        conflicting_slurm_job_ids=("9999",),
        charged=True,
        uncertainty_code="scheduler_id_conflict",
    )
    store.save_record(record)

    stopped = await manager.stop(record.job_id)
    assert stopped.state == jobs.STOPPING
    assert stopped.slurm_job_id == "9999"
    assert scheduler.cancelled == ["4242", "9999"]
    assert scheduler.states["9999"] == "CANCELLED"


# ---------------------------------------------------------------------------
# DurableJobRecord schema v2 and legacy v1 backfill (C01)
# ---------------------------------------------------------------------------


def test_schema_v3_roundtrip_preserves_managed_fields(tmp_path):
    from compute_mcp.slurm_policy import ResourceVector

    token = "cmcp-binding"
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="managed",
        owner_client_id="agent",
        target="rosi",
        kind="private",
        schema_version=3,
        pool_id="site",
        partition="gpu",
        queue="long",
        resources=ResourceVector(nodes=2, gpus=8, cpus=192, memory_mib=512000),
        walltime_minutes=60,
        intent_digest="sha256:intent",
        plan_digest="sha256:plan",
        policy_revision="sha256:rev",
        scheduler_binding=token,
        correlation_token=token,
        charged=True,
        uncertainty_code="submit_uncertain",
        owner_bucket="agent",
    )
    payload = record.to_dict()
    assert payload["version"] == 2
    assert payload["schema_version"] == 3
    assert payload["resources"] == {
        "nodes": 2,
        "gpus": 8,
        "cpus": 192,
        "memory_mib": 512000,
    }
    loaded = JobRecord.from_dict(payload)
    assert loaded.to_dict() == payload
    assert loaded.queue == "long"
    assert loaded.scheduler_binding == "cmcp-binding"
    store = JobStore(tmp_path / "state")
    store.save_record(record)
    assert store.load_record(record.job_id).to_dict() == payload


def test_c01_legacy_v1_and_v2_records_are_rejected(tmp_path):
    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    v1_payload = {
        "version": 1,
        "job_id": job_id,
        "request_id": "legacy-req",
        "owner_client_id": "agent",
        "target": "hal",
        "kind": "private",
        "state": jobs.PENDING,
        "correlation_token": "cmcp-legacy-token",
        "remote_state": "target",
    }
    job_dir = store.jobs_dir / job_id
    job_dir.mkdir(parents=True)
    (job_dir / "job.json").write_text(json.dumps(v1_payload), encoding="utf-8")
    with pytest.raises(jobs.JobError):
        store.load_record(job_id)

    v2_payload = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="legacy-schema-2",
        owner_client_id="agent",
        target="hal",
        kind="private",
        schema_version=3,
    ).to_dict()
    v2_payload["schema_version"] = 2
    with pytest.raises(jobs.JobError):
        JobRecord.from_dict(v2_payload)


def test_managed_record_methods_are_idempotent_and_hold_charge(tmp_path):
    from compute_mcp.slurm_policy import ResourceVector

    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    token = "dispatch-token-1"
    record = JobRecord(
        job_id=job_id,
        request_id="ack-test",
        owner_client_id="agent",
        target="rosi",
        kind="private",
        schema_version=3,
        pool_id="site",
        partition="gpu",
        queue="short",
        resources=ResourceVector(1, 1, 24, 64000),
        walltime_minutes=10,
        intent_digest="sha256:i",
        plan_digest="sha256:p",
        policy_revision="sha256:r",
        charged=True,
    )
    store.save_record(record)
    store.save_submission(
        job_id,
        {"status": "submitting", "dispatch_token": token},
    )

    first = store.record_ack(job_id, "4242", "cluster-1", now=10.0)
    assert first.state == jobs.PENDING
    assert first.slurm_job_id == "4242"
    assert first.charged is True
    repeat = store.record_ack(job_id, "4242", "cluster-1", now=11.0)
    assert repeat.state == jobs.PENDING
    assert repeat.slurm_job_id == "4242"
    assert repeat.charged is True
    # Conflicting scheduler evidence on an active record quarantines it as a
    # charged conflict state and preserves both accepted scheduler ids.
    conflict = store.record_ack(job_id, "9999", "cluster-1", now=12.0)
    assert conflict.state == jobs.SUBMISSION_UNKNOWN
    assert conflict.uncertainty_code == "scheduler_id_conflict"
    assert conflict.charged is True
    assert conflict.slurm_job_id == "4242"
    assert conflict.conflicting_slurm_job_ids == ("9999",)
    assert (
        store.load_submission(job_id)["conflicting_slurm_job_id"] == "9999"
    )

    uncertain = store.record_uncertain(job_id, code="lost_reply", now=13.0)
    assert uncertain.charged is True
    assert uncertain.uncertainty_code == "lost_reply"

    # The first terminal observation retains the charge and keeps tracking the
    # other accepted scheduler id.
    first_terminal = store.record_terminal(
        job_id, "scheduler_completed", scheduler_state="COMPLETED", now=14.0
    )
    assert first_terminal.state != jobs.TERMINAL
    assert first_terminal.charged is True
    assert first_terminal.slurm_job_id == "9999"
    assert first_terminal.conflicting_slurm_job_ids == ("4242",)
    assert first_terminal.resolved_slurm_job_ids == ("4242",)
    assert first_terminal.uncertainty_code == "scheduler_id_conflict"
    assert store.load_terminal(job_id) is None

    terminal = store.record_terminal(
        job_id,
        "scheduler_completed",
        scheduler_state="COMPLETED",
        slurm_job_id="9999",
        now=14.5,
    )
    assert terminal.state == jobs.TERMINAL
    assert terminal.charged is False
    assert store.load_terminal(job_id)["authoritative"] is True
    assert "4242" in store.load_terminal(job_id)["resolved_slurm_job_ids"]
    # Repeated terminal observations do not double-release or rewrite evidence.
    terminal_again = store.record_terminal(job_id, "other", now=15.0)
    assert terminal_again.charged is False
    assert terminal_again.terminal_reason == "scheduler_completed"


@pytest.mark.asyncio
@pytest.mark.parametrize("old_sid", ["4242", None])
async def test_record_ack_terminal_reopen_clears_stale_readiness_and_generation(
    tmp_path, old_sid
):
    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    terminal_reason = (
        "scheduler_completed" if old_sid is not None else "operator_released"
    )
    record = JobRecord(
        job_id=job_id,
        request_id="ack-terminal-ready",
        owner_client_id="agent",
        target="hal",
        kind="private",
        state=jobs.TERMINAL,
        slurm_job_id=old_sid,
        cluster="cluster-1",
        scheduler_state="COMPLETED" if old_sid is not None else None,
        node="old-node",
        container_endpoint="10.0.0.7:2222",
        relay_endpoint="127.0.0.1:31001",
        relay_host="127.0.0.1",
        relay_port=31001,
        relay_pid=4242,
        generation=7,
        terminal_reason=terminal_reason,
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
    new_sid = "9999" if old_sid is not None else "8888"
    reopened = store.record_ack(job_id, new_sid, "cluster-2", now=20.0)
    assert reopened.state == jobs.SUBMISSION_UNKNOWN
    assert reopened.slurm_job_id == new_sid
    assert reopened.cluster == "cluster-2"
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

    scheduler = FakeScheduler()
    if old_sid is not None:
        scheduler.states[old_sid] = "COMPLETED"
    scheduler.states[new_sid] = "RUNNING"
    manager = JobManager(
        store, scheduler, QuotaManager({}, default_limit=10)
    )
    await manager.reconcile_job(job_id)
    reconciled = store.load_record(job_id)
    assert reconciled.state == jobs.STARTING
    assert reconciled.node is None
    assert reconciled.container_endpoint is None
    assert reconciled.relay_endpoint is None
    assert reconciled.auth_verified is False


@pytest.mark.asyncio
async def test_late_ack_reopen_ignores_cluster_from_unmatched_scheduler_evidence(
    tmp_path,
):
    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    record = JobRecord(
        job_id=job_id,
        request_id="late-cluster-stale",
        owner_client_id="agent",
        target="hal",
        kind="private",
        state=jobs.TERMINAL,
        slurm_job_id="4242",
        cluster="cluster-1",
        scheduler_state="COMPLETED",
        terminal_reason="scheduler_completed",
        terminal_at=10.0,
        charged=False,
    )
    store.save_record(record)
    store.save_scheduler(
        job_id,
        {
            "slurm_job_id": "4242",
            "cluster": "stale-cluster",
            "scheduler_state": "COMPLETED",
        },
    )
    store.save_submission(
        job_id,
        {
            "status": "unknown",
            "dispatch_state": "late_ack",
            "slurm_job_id": "777",
            "late_ack": True,
            "previous_slurm_job_id": "4242",
        },
    )
    scheduler = FakeScheduler()
    scheduler.states["4242"] = "COMPLETED"
    scheduler.states["777"] = "PENDING"
    manager = JobManager(
        store, scheduler, QuotaManager({}, default_limit=10)
    )

    reopened = await manager.poll(job_id)
    assert reopened.state == jobs.PENDING
    assert reopened.slurm_job_id == "777"
    assert reopened.cluster == "cluster-1"


@pytest.mark.asyncio
async def test_late_ack_reopen_adopts_new_cluster_from_scheduler_evidence(
    tmp_path,
):
    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    record = JobRecord(
        job_id=job_id,
        request_id="late-cluster",
        owner_client_id="agent",
        target="hal",
        kind="private",
        state=jobs.TERMINAL,
        slurm_job_id="4242",
        cluster="cluster-1",
        scheduler_state="COMPLETED",
        terminal_reason="scheduler_completed",
        terminal_at=10.0,
        charged=False,
    )
    store.save_record(record)
    store.save_scheduler(
        job_id,
        {
            "slurm_job_id": "777",
            "cluster": "cluster-2",
            "late_ack": True,
            "previous_slurm_job_id": "4242",
        },
    )
    store.save_submission(
        job_id,
        {
            "status": "unknown",
            "dispatch_state": "late_ack",
            "slurm_job_id": "777",
            "late_ack": True,
            "previous_slurm_job_id": "4242",
        },
    )
    scheduler = FakeScheduler()
    scheduler.states["4242"] = "COMPLETED"
    scheduler.states["777"] = "PENDING"
    manager = JobManager(
        store, scheduler, QuotaManager({}, default_limit=10)
    )

    reopened = await manager.poll(job_id)
    assert reopened.state == jobs.PENDING
    assert reopened.slurm_job_id == "777"
    assert reopened.cluster == "cluster-2"
    assert reopened.uncertainty_code is None


def test_conflicting_late_ack_on_terminal_record_reopens_charged_conflict(
    tmp_path,
):
    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    record = JobRecord(
        job_id=job_id,
        request_id="late-conflict",
        owner_client_id="agent",
        target="hal",
        kind="private",
        state=jobs.PENDING,
        slurm_job_id="4242",
        cluster="cluster-1",
        charged=True,
    )
    store.save_record(record)
    store.save_submission(
        job_id,
        {
            "status": "accepted",
            "dispatch_state": "submitted",
            "dispatch_token": "tok",
            "slurm_job_id": "4242",
        },
    )
    terminal = store.record_terminal(
        job_id, "scheduler_completed", scheduler_state="COMPLETED", now=10.0
    )
    assert terminal.state == jobs.TERMINAL
    assert terminal.charged is False

    # A different accepted scheduler id after terminal must not leak an
    # untracked/uncharged job: reopen the record as an accounted conflict.
    conflict = store.record_ack(job_id, "9999", "cluster-2", now=11.0)
    assert conflict.state == jobs.SUBMISSION_UNKNOWN
    assert conflict.slurm_job_id == "9999"
    assert conflict.cluster == "cluster-2"
    assert conflict.charged is True
    assert conflict.uncertainty_code == "scheduler_id_conflict"
    assert conflict.terminal_reason is None
    assert conflict.terminal_at is None
    submission = store.load_submission(job_id)
    assert submission["status"] == "unknown"
    assert submission["dispatch_state"] == "late_ack"
    assert submission["slurm_job_id"] == "9999"
    assert submission["conflicting_slurm_job_id"] == "4242"
    assert submission["previous_slurm_job_id"] == "4242"
    assert submission["conflict_ack"] is True
    assert submission["superseded_terminal"]["slurm_job_id"] == "4242"
    old_terminal = store.load_terminal(job_id)
    assert old_terminal["slurm_job_id"] == "4242"
    assert old_terminal["superseded"] is True
    assert old_terminal["superseded_reason"] == "conflicting_scheduler_ack"
    assert old_terminal["conflicting_slurm_job_id"] == "9999"
    scheduler_disk = store.load_scheduler(job_id)
    assert scheduler_disk["slurm_job_id"] == "9999"
    assert scheduler_disk["previous_slurm_job_id"] == "4242"

    quota = QuotaManager({}, default_limit=10)
    asyncio.run(quota.restore(store.scan()))
    assert quota.counted("agent", "hal") == 1

    class ConflictScheduler:
        def __init__(self):
            self.states = {"9999": "PENDING"}
            self.queries = 0

        def query(self, record: JobRecord):
            self.queries += 1
            return self.states.get(record.slurm_job_id)

        def cancel(self, record: JobRecord):
            return None

    scheduler = ConflictScheduler()
    manager = JobManager(
        store, scheduler, QuotaManager({}, default_limit=10)
    )
    report = asyncio.run(manager.reconcile_job(job_id))
    assert report.uncertain == 0
    active = store.load_record(job_id)
    assert active.state == jobs.PENDING
    assert active.slurm_job_id == "9999"
    assert active.charged is True
    assert active.uncertainty_code is None
    assert manager.quota.counted("agent", "hal") == 1
    # Old evidence survives reconciliation in the submission payload.
    assert (
        store.load_submission(job_id)["superseded_terminal"]["slurm_job_id"]
        == "4242"
    )

    scheduler.states["9999"] = "COMPLETED"
    asyncio.run(manager.reconcile_job(job_id))
    finished = store.load_record(job_id)
    assert finished.state == jobs.TERMINAL
    assert finished.charged is False
    assert manager.quota.counted("agent", "hal") == 0


@pytest.mark.asyncio
async def test_poll_conflict_resolution_releases_terminal_quota(tmp_path):
    manager, scheduler, store, quota = make_manager(tmp_path)
    submitted = await manager.submit(request("conflict-poll-quota"))
    job_id = submitted.job_id
    primary = submitted.slurm_job_id
    assert primary is not None
    conflict = store.record_ack(job_id, "9999", "cluster-2", now=11.0)
    assert conflict.uncertainty_code == "scheduler_id_conflict"
    assert conflict.charged is True
    assert quota.counted("agent", "hal") == 1

    scheduler.set_state(primary, "COMPLETED")
    scheduler.set_state("9999", "COMPLETED")
    finished = await manager.poll(job_id)
    assert finished.state == jobs.TERMINAL
    assert finished.charged is False
    assert quota.counted("agent", "hal") == 0


@pytest.mark.asyncio
async def test_poll_terminal_fast_path_releases_stale_quota_charge(tmp_path):
    manager, scheduler, store, quota = make_manager(tmp_path)
    submitted = await manager.submit(request("conflict-terminal-quota"))
    job_id = submitted.job_id
    primary = submitted.slurm_job_id
    assert primary is not None
    conflict = store.record_ack(job_id, "9999", "cluster-2", now=11.0)
    assert conflict.uncertainty_code == "scheduler_id_conflict"

    first = store.record_terminal(
        job_id,
        "scheduler_completed",
        scheduler_state="COMPLETED",
        slurm_job_id=primary,
        now=12.0,
    )
    assert first.state != jobs.TERMINAL
    terminal = store.record_terminal(
        job_id,
        "scheduler_completed",
        scheduler_state="COMPLETED",
        slurm_job_id="9999",
        now=13.0,
    )
    assert terminal.state == jobs.TERMINAL
    assert terminal.charged is False
    # The durable terminal write happened without the poll-side release.
    assert quota.counted("agent", "hal") == 1

    polled = await manager.poll(job_id)
    assert polled.state == jobs.TERMINAL
    assert polled.charged is False
    assert quota.counted("agent", "hal") == 0


def test_record_rejection_releases_once_and_retains_terminal_evidence(tmp_path):
    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    record = JobRecord(
        job_id=job_id,
        request_id="reject-test",
        owner_client_id="agent",
        target="rosi",
        kind="private",
        schema_version=3,
        charged=True,
    )
    store.save_record(record)
    rejected = store.record_rejection(job_id, "scheduler_rejected: bad", now=20.0)
    assert rejected.state == jobs.TERMINAL
    assert rejected.charged is False
    assert store.load_terminal(job_id)["rejected"] is True
    again = store.record_rejection(job_id, "scheduler_rejected: bad", now=21.0)
    assert again.charged is False
    assert store.load_record(job_id).state == jobs.TERMINAL


def test_record_rejection_persists_bounded_sanitized_failure_diagnostics(
    tmp_path,
):
    from compute_mcp.schemas.records import (
        load_submission_model,
        load_terminal_model,
    )

    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    record = JobRecord(
        job_id=job_id,
        request_id="reject-diag",
        owner_client_id="agent",
        target="rosi",
        kind="private",
        schema_version=3,
        charged=True,
        correlation_token="cmcp-correlation-secret",
        scheduler_binding="cmcp-correlation-secret",
    )
    store.save_record(record)
    lines = [
        "Prepared clean image lacks /computemcp/workspace/input",
        "Reused derived clean base /scratch/base; digest sha256:"
        + "a" * 64
        + " recorded.",
        "Bearer tok-a Authorization=topsecret",
        "error cmcp-leaky-token tok-leaky-token",
        "COMPUTEMCP_AUTH_TOKEN=env-secret API_KEY=api-secret",
        "secret=inline-secret password=inline-password",
        "sbatch: error: Invalid partition \x1b[31mred\x07",
        "x" * 400,
    ] + [f"line-{index}" for index in range(12)]
    rejected = store.record_rejection(
        job_id,
        "scheduler_rejected: prepare_failed",
        now=20.0,
        failure_diagnostics=lines,
    )
    assert rejected.state == jobs.TERMINAL
    assert rejected.terminal_reason == "scheduler_rejected: prepare_failed"
    terminal = store.load_terminal(job_id)
    submission = store.load_submission(job_id)
    diagnostics = terminal["failure_diagnostics"]
    assert diagnostics == submission["failure_diagnostics"]
    assert len(diagnostics) == 10
    assert diagnostics[-1] == "line-1"
    assert diagnostics[-2] == "line-0"
    assert all(len(line) <= 240 for line in diagnostics)
    joined = "\n".join(diagnostics)
    for marker in (
        "tok-a",
        "topsecret",
        "cmcp-leaky-token",
        "tok-leaky-token",
        "env-secret",
        "api-secret",
        "inline-secret",
        "inline-password",
        "\x1b",
        "\x07",
    ):
        assert marker not in joined
    assert "Prepared clean image lacks /computemcp/workspace/input" in joined
    assert "Reused derived clean base /scratch/base; digest sha256:" in joined
    assert "sbatch: error: Invalid partition red" in joined
    assert len(diagnostics[7]) == 240
    # Schema sidecars round-trip the new optional field.
    terminal_model = load_terminal_model(terminal)
    submission_model = load_submission_model(submission)
    assert terminal_model.failure_diagnostics == diagnostics
    assert submission_model.failure_diagnostics == diagnostics
    assert store.load_failure_diagnostics(
        job_id, record=store.load_record(job_id)
    ) == diagnostics

    # A repeated rejection is non-destructive and preserves diagnostics.
    again = store.record_rejection(
        job_id,
        "scheduler_rejected: different",
        now=21.0,
        failure_diagnostics=["replacement"],
    )
    assert again.terminal_reason == "scheduler_rejected: prepare_failed"
    assert store.load_terminal(job_id)["failure_diagnostics"] == diagnostics
    assert (
        store.load_submission(job_id)["failure_diagnostics"] == diagnostics
    )


def test_failure_diagnostics_sanitization_rules_are_isolated():
    from compute_mcp.jobs import sanitize_failure_diagnostics

    # Configured secret values of at least 4 characters are redacted even
    # when they appear bare; shorter values are ignored to avoid mangling.
    assert sanitize_failure_diagnostics(
        ["bare configured s3cr3t value"],
        secrets=("s3cr3t",),
    ) == ["bare configured [redacted] value"]
    assert sanitize_failure_diagnostics(
        ["short pw stays hidden"], secrets=("pw",)
    ) == ["short pw stays hidden"]
    assert sanitize_failure_diagnostics(
        ["four abcd value"], secrets=("abcd",)
    ) == ["four [redacted] value"]

    # Shell/env assignment forms are redacted including quoted tails; only
    # COMPUTEMCP_* env names are redacted, not arbitrary uppercase env vars.
    env_lines = sanitize_failure_diagnostics(
        [
            "COMPUTEMCP_QUEUE=debug",
            "export COMPUTEMCP_STORAGE_ROOT=/tmp/secretroot",
            'declare -x VAR="a b tail"',
            'export OTHER="quoted value"',
            "SLURM_JOB_ID=12345 PATH=/usr/bin:/bin",
        ]
    )
    assert env_lines == [
        "[redacted]",
        "[redacted]",
        "[redacted]",
        "[redacted]",
        "SLURM_JOB_ID=12345 PATH=/usr/bin:/bin",
    ]

    # Header/colon forms and PEM/SSH key blocks are redacted; surrounding
    # legitimate lines stay readable.
    header_lines = sanitize_failure_diagnostics(
        [
            "Authorization: Basic dXNlcjpwYXNz",
            "X-Api-Key: abc123secret",
            "password: hunter2",
            "-----BEGIN OPENSSH PRIVATE KEY-----",
            "b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQ==",
            "-----END OPENSSH PRIVATE KEY-----",
            "after key block",
        ]
    )
    assert header_lines[:3] == ["[redacted]", "[redacted]", "[redacted]"]
    assert header_lines[3] == "[redacted-key-block]"
    assert header_lines[4] == "after key block"
    joined = "\n".join(header_lines)
    for marker in (
        "dXNlcjpwYXNz",
        "abc123secret",
        "hunter2",
        "b3BlbnNzaC",
    ):
        assert marker not in joined
    # An unterminated key block drops the remaining block content.
    assert sanitize_failure_diagnostics(
        [
            "before",
            "-----BEGIN RSA PRIVATE KEY-----",
            "MIIEowIBAAKCAQEA",
            "still-secret",
        ]
    ) == ["before", "[redacted-key-block]"]


def test_failure_diagnostics_residual_forms_and_benign_text():
    from compute_mcp.jobs import sanitize_failure_diagnostics

    cleaned = sanitize_failure_diagnostics(
        [
            "Authentication: Basic dXNlcjpwYXNz",
            "password = spaced-secret",
            '{"api_key": "json-secret"}',
            "{'token': 'python-secret'}",
            "https://user:url-secret@example.org/path",
            "monkey: banana",
            "session: 42 started",
            "COMPUTEMCP_QUEUE=debug",
        ]
    )
    joined = "\n".join(cleaned)
    for marker in (
        "dXNlcjpwYXNz",
        "spaced-secret",
        "json-secret",
        "python-secret",
        "user:url-secret",
        "url-secret",
        "COMPUTEMCP_QUEUE",
        "debug",
    ):
        assert marker not in joined
    assert cleaned[0] == "[redacted]"
    assert cleaned[1] == "[redacted]"
    assert cleaned[2] == "{[redacted]}"
    assert cleaned[3] == "{[redacted]}"
    assert cleaned[4] == "https://[redacted]@example.org/path"
    assert cleaned[5] == "monkey: banana"
    assert cleaned[6] == "session: 42 started"
    assert cleaned[7] == "[redacted]"


def test_failure_diagnostics_prefixed_quoted_keys_and_assignment_forms():
    from compute_mcp.jobs import sanitize_failure_diagnostics

    cleaned = sanitize_failure_diagnostics(
        [
            '{"access_token": "abc123"}',
            "{'client_secret': 'xyz987'}",
            '{"refresh_token": "ref123"}',
            '{"password": "pw123"}',
            "COOKIE=cookieval",
            "SESSION=sessval",
            "mytoken=tokval",
            "password = my secret",
        ]
    )
    assert cleaned == [
        "{[redacted]}",
        "{[redacted]}",
        "{[redacted]}",
        "{[redacted]}",
        "[redacted]",
        "[redacted]",
        "[redacted]",
        "[redacted]",
    ]
    assert sanitize_failure_diagnostics(
        [
            "monkey=banana",
            "key = value",
            "sensitive_key = another secret",
        ]
    ) == ["monkey=banana", "key = value", "[redacted]"]
    assert sanitize_failure_diagnostics(
        [
            "password=my secret",
            "token=abc def",
            'password="quoted secret"',
            "api_key='single quoted'",
            "prefix token=abc def",
            "key=value",
            "monkey=banana",
        ]
    ) == [
        "[redacted]",
        "[redacted]",
        "[redacted]",
        "[redacted]",
        "prefix [redacted]",
        "key=value",
        "monkey=banana",
    ]


def test_failure_diagnostic_secrets_settings_names_and_minimum_length():
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="secret-selection",
        owner_client_id="agent",
        target="rosi",
        kind="private",
        schema_version=7,
        settings={
            "COMPUTEMCP_API_KEY": "key-val",
            "COMPUTEMCP_KEY": "bare-key",
            "COMPUTEMCP_COOKIE": "cook-val",
            "COMPUTEMCP_SESSION": "sess-val",
            "COMPUTEMCP_BEARER": "bear-val",
            "COMPUTEMCP_QUEUE": "queue-promiscuous",
            "COMPUTEMCP_SHORT_TOKEN": "abc",
        },
        correlation_token="cmcp-corr",
        scheduler_binding="cmcp-corr",
    )
    secrets = jobs.failure_diagnostic_secrets(record)
    for expected in (
        "key-val",
        "bare-key",
        "cook-val",
        "sess-val",
        "bear-val",
        "cmcp-corr",
    ):
        assert expected in secrets
    assert "queue-promiscuous" not in secrets
    assert "abc" not in secrets


def test_non_rejected_terminal_jobs_do_not_read_sidecars(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from compute_mcp.gateway import Gateway

    store = JobStore(tmp_path / "state")
    completed_id = jobs.new_job_id()
    completed = JobRecord(
        job_id=completed_id,
        request_id="completed-no-read",
        owner_client_id="agent",
        target="rosi",
        kind="private",
        schema_version=7,
        state=jobs.TERMINAL,
        terminal_reason="scheduler_completed",
        slurm_job_id="4321",
        charged=False,
    )
    store.save_record(completed)
    store.save_terminal(
        completed_id,
        {
            "state": jobs.TERMINAL,
            "reason": "scheduler_completed",
            "failure_diagnostics": ["stale ignored diagnostic"],
        },
    )
    reads: list[str] = []
    original_terminal = store.load_terminal
    original_submission = store.load_submission
    monkeypatch.setattr(
        store,
        "load_terminal",
        lambda jid: reads.append("terminal") or original_terminal(jid),
    )
    monkeypatch.setattr(
        store,
        "load_submission",
        lambda jid: reads.append("submission") or original_submission(jid),
    )
    assert not jobs.record_may_have_failure_diagnostics(completed)
    assert store.load_failure_diagnostics(completed_id, record=completed) == []
    assert store.load_failure_diagnostics(completed_id) == []
    assert reads == []

    gateway_store = SimpleNamespace(
        load_failure_diagnostics=lambda *args, **kwargs: ["served"]
    )
    gateway = SimpleNamespace(job_store=gateway_store)
    rejected_id = jobs.new_job_id()
    rejected = JobRecord(
        job_id=rejected_id,
        request_id="rejected-read",
        owner_client_id="agent",
        target="rosi",
        kind="private",
        schema_version=7,
        state=jobs.TERMINAL,
        terminal_reason="scheduler_rejected: prepare_failed",
        charged=False,
    )
    assert Gateway._record_failure_diagnostics(gateway, rejected) == []
    assert Gateway._record_failure_diagnostics(
        gateway,
        completed,
        client=SimpleNamespace(is_admin=False, client_id="agent"),
    ) == []
    assert Gateway._record_failure_diagnostics(
        gateway,
        rejected,
        client=SimpleNamespace(is_admin=False, client_id="other"),
    ) == []
    assert Gateway._record_failure_diagnostics(
        gateway,
        rejected,
        client=SimpleNamespace(is_admin=False, client_id="agent"),
    ) == ["served"]
    assert Gateway._record_failure_diagnostics(
        gateway,
        rejected,
        client=SimpleNamespace(is_admin=True, client_id="admin"),
    ) == ["served"]

    rejected_store = JobStore(tmp_path / "rejected-state")
    rejected_store.save_record(rejected)
    rejected_store.save_terminal(
        rejected_id,
        {
            "state": jobs.TERMINAL,
            "reason": "scheduler_rejected: prepare_failed",
            "failure_diagnostics": ["kept diagnostic"],
        },
    )
    assert rejected_store.load_failure_diagnostics(rejected_id) == [
        "kept diagnostic"
    ]


def test_failure_diagnostics_rejects_malformed_input_and_long_lines_fast():
    from compute_mcp.jobs import sanitize_failure_diagnostics

    assert sanitize_failure_diagnostics(None) == []
    assert sanitize_failure_diagnostics({"diagnostics": ["x"]}) == []
    assert sanitize_failure_diagnostics(
        ["ok", 42, None, {"x": 1}, ["nested"]]
    ) == ["ok"]
    assert sanitize_failure_diagnostics("single line") == ["single line"]
    assert len(
        sanitize_failure_diagnostics([f"line-{i}" for i in range(25)])
    ) == 10

    started = time.monotonic()
    cleaned = sanitize_failure_diagnostics(
        ["a-" * 4000, "b+" * 4000]
    )
    elapsed = time.monotonic() - started
    assert elapsed < 0.5, elapsed
    assert len(cleaned) == 2
    assert all(len(line) <= 240 for line in cleaned)


def test_record_rejection_backfills_and_preserves_terminal_diagnostics(tmp_path):
    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    record = JobRecord(
        job_id=job_id,
        request_id="terminal-backfill",
        owner_client_id="agent",
        target="rosi",
        kind="private",
        schema_version=3,
        state=jobs.TERMINAL,
        terminal_reason="scheduler_rejected: prepare_failed",
    )
    store.save_record(record)
    store.save_terminal(
        job_id,
        {
            "state": jobs.TERMINAL,
            "reason": "scheduler_rejected: prepare_failed",
            "authoritative": True,
            "rejected": True,
        },
    )
    store.save_submission(job_id, {"status": "rejected"})
    store.record_rejection(
        job_id,
        "scheduler_rejected: prepare_failed",
        failure_diagnostics=["backfilled diagnostic"],
    )
    assert store.load_terminal(job_id)["failure_diagnostics"] == [
        "backfilled diagnostic"
    ]
    assert store.load_submission(job_id)["failure_diagnostics"] == [
        "backfilled diagnostic"
    ]
    store.record_rejection(
        job_id,
        "scheduler_rejected: different",
        failure_diagnostics=["must not replace"],
    )
    assert store.load_terminal(job_id)["failure_diagnostics"] == [
        "backfilled diagnostic"
    ]
    assert store.load_terminal(job_id)["reason"] == (
        "scheduler_rejected: prepare_failed"
    )


@pytest.mark.asyncio
async def test_legacy_submit_and_persist_terminal_failure_diagnostics(tmp_path):
    class RejectingScheduler(FakeScheduler):
        def submit(self, record: JobRecord) -> str:
            self.submit_calls += 1
            raise jobs.SchedulerRejected(
                "prepare_failed",
                failure_diagnostics=[
                    "legacy stderr line",
                    "Authorization: Basic legacy-secret",
                ],
            )

    manager, _scheduler, store, quota = make_manager(
        tmp_path, RejectingScheduler()
    )
    with pytest.raises(jobs.SubmissionRejected) as exc:
        await manager.submit(request("legacy-failure-diag"))
    record = next(
        item
        for item in store.scan()
        if item.request_id == "legacy-failure-diag"
    )
    assert record.terminal_reason == "scheduler_rejected: prepare_failed"
    terminal = store.load_terminal(record.job_id)
    submission = store.load_submission(record.job_id)
    assert terminal["failure_diagnostics"] == [
        "legacy stderr line",
        "[redacted]",
    ]
    assert submission["failure_diagnostics"] == terminal["failure_diagnostics"]
    assert "legacy-secret" not in json.dumps(terminal)
    assert quota.counted("agent", "hal") == 0

    # Legacy already-terminal parity: backfill without overwriting.
    job_id = jobs.new_job_id()
    existing = JobRecord(
        job_id=job_id,
        request_id="legacy-terminal",
        owner_client_id="agent",
        target="hal",
        kind="private",
        schema_version=3,
        state=jobs.TERMINAL,
        terminal_reason="scheduler_rejected: prepare_failed",
        charged=False,
    )
    store.save_record(existing)
    store.save_terminal(
        job_id,
        {
            "state": jobs.TERMINAL,
            "reason": "scheduler_rejected: prepare_failed",
            "authoritative": True,
            "rejected": True,
        },
    )
    store.save_submission(job_id, {"status": "rejected"})
    manager._persist_terminal(
        existing,
        "scheduler_rejected: prepare_failed",
        failure_diagnostics=["legacy backfill"],
    )
    assert store.load_terminal(job_id)["failure_diagnostics"] == [
        "legacy backfill"
    ]
    assert store.load_submission(job_id)["failure_diagnostics"] == [
        "legacy backfill"
    ]
    manager._persist_terminal(
        existing,
        "scheduler_rejected: different",
        failure_diagnostics=["must not replace"],
    )
    assert store.load_terminal(job_id)["failure_diagnostics"] == [
        "legacy backfill"
    ]
    assert store.load_terminal(job_id)["reason"] == (
        "scheduler_rejected: prepare_failed"
    )


def test_scheduler_rejected_carries_optional_failure_diagnostics():
    plain = jobs.SchedulerRejected("prepare_failed")
    assert str(plain) == "prepare_failed"
    assert plain.failure_diagnostics == ()
    with_diag = jobs.SchedulerRejected(
        "prepare_failed", failure_diagnostics=("line one", 42)
    )
    assert str(with_diag) == "prepare_failed"
    assert with_diag.failure_diagnostics == ("line one", 42)


def test_gateway_extracts_bounded_malformed_outcome_diagnostics():
    from types import SimpleNamespace

    from compute_mcp.gateway import Gateway

    outcome = SimpleNamespace(
        records=(
            None,
            "not-a-mapping",
            {"diagnostics": "not-a-list"},
            {"diagnostics": {"not": "a-list"}},
            {"diagnostics": ["one", 42, None]},
            {"diagnostics": [f"two-{i}" for i in range(12)]},
        )
    )
    lines = Gateway._outcome_failure_diagnostics(outcome)
    assert len(lines) == 10
    assert lines[0] == "one"
    assert lines[-1] == "two-8"


def test_cr2_managed_binding_and_settings_are_persisted_before_dispatch(tmp_path):
    from compute_mcp.slurm_policy import PlanInput, ResourceVector
    from test_quota_concurrency import plan_for, snapshot_for

    _, snapshot = snapshot_for()
    plan_input = PlanInput(
        principal="A", target="rosi", kind="private", request_id="cr2-1"
    )
    plan = plan_for(snapshot, "A", "rosi", request_id="cr2-1")
    store = JobStore(tmp_path / "state")
    seen = {}

    def factory(record, selected_plan):
        state_dir = f"/scratch/agent/rosi/state/jobs/{record.job_id}"
        return {
            "COMPUTEMCP_SYSTEM": "rosi",
            "COMPUTEMCP_STORAGE_ROOT": "/scratch/agent",
            "COMPUTEMCP_STATE_DIR": state_dir,
            "COMPUTEMCP_JOB_ID": record.job_id,
            "COMPUTEMCP_JOB_KIND": "private",
            "COMPUTEMCP_CLIENT_ID": "A",
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_SBATCH_ARGS": "--partition=gpu-debug",
            "COMPUTEMCP_SRUN_ARGS": "--ntasks-per-node=1",
            "COMPUTEMCP_NODES": "1",
            "COMPUTEMCP_CPUS_PER_NODE": "24",
            "COMPUTEMCP_GPUS_PER_NODE": "1",
            "COMPUTEMCP_MEMORY_PER_NODE_MIB": "64000",
        }

    class Scheduler:
        def __init__(self):
            self.submit_calls = 0
            self.calls = []

        def submit(self, record):
            self.submit_calls += 1
            # The durable record must already carry the frozen plan/settings.
            disk = store.load_record(record.job_id)
            assert disk.has_managed_binding is True
            assert disk.settings == record.settings
            assert disk.settings_path == (
                f"/scratch/agent/rosi/state/jobs/{record.job_id}"
                "/srun-rosi.settings"
            )
            expected_name = "--job-name=" + jobs.managed_job_name(
                record.job_id
            )
            assert expected_name in disk.rendered_sbatch_argv
            assert not any(
                arg.split("=", 1)[0] == "--comment"
                for arg in disk.rendered_sbatch_argv
            )
            assert "--parsable" in disk.rendered_sbatch_argv
            assert disk.rendered_srun_argv == tuple(plan.rendered.srun_argv)
            assert disk.rendered_renderer_revision == "computemcp-slurm-renderer-v3"
            assert disk.rendered_sbatch_script_digest.startswith("sha256:")
            job_dir = store.job_dir(record.job_id)
            assert (job_dir / "job.json").stat().st_mode & 0o077 == 0
            assert (job_dir / "settings.env").stat().st_mode & 0o077 == 0
            self.calls.append(disk)
            return "4242"

        def query(self, record_or_slurm_job_id):
            return "PENDING"

        def cancel(self, record_or_slurm_job_id):
            return None

        def find_by_token(self, token):
            return None

    scheduler = Scheduler()
    manager = JobManager(store, scheduler, QuotaManager({}, default_limit=10))
    record = asyncio.run(
        manager.submit_managed(
            plan, plan_input, snapshot, settings_factory=factory
        )
    )
    assert scheduler.submit_calls == 1
    assert record.slurm_job_id == "4242"
    loaded = store.load_record(record.job_id)
    assert loaded.has_managed_binding is True
    assert loaded.settings_path.endswith("/srun-rosi.settings")
    # Replay after restart returns the original frozen binding unchanged.
    restarted = JobStore(tmp_path / "state")
    replay_plan = plan_for(snapshot, "A", "rosi", request_id="cr2-1")
    admission = restarted.reserve_intent(
        snapshot,
        plan_input,
        replay_plan,
        settings_factory=factory,
    )
    assert admission.status == "replay"
    assert admission.record is not None
    assert admission.record.rendered_sbatch_argv == loaded.rendered_sbatch_argv
    assert admission.record.settings == loaded.settings


def test_cr2_invalid_settings_factory_fails_closed_without_dispatch(tmp_path):
    from compute_mcp.slurm_policy import PlanInput
    from test_quota_concurrency import plan_for, snapshot_for

    _, snapshot = snapshot_for()
    plan_input = PlanInput(
        principal="A", target="rosi", kind="private", request_id="cr2-bad"
    )
    plan = plan_for(snapshot, "A", "rosi", request_id="cr2-bad")
    store = JobStore(tmp_path / "state")

    def raising_factory(record, selected_plan):
        raise RuntimeError("no settings")

    admission = store.reserve_intent(
        snapshot, plan_input, plan, settings_factory=raising_factory
    )
    assert admission.status == "denied"
    assert admission.code == "managed_settings_invalid"
    assert store.scan() == []

    def mismatched_factory(record, selected_plan):
        return {
            "COMPUTEMCP_SYSTEM": "rosi",
            "COMPUTEMCP_STORAGE_ROOT": "/scratch/agent",
            "COMPUTEMCP_STATE_DIR": "/scratch/agent/rosi/state/jobs/wrong-id",
            "COMPUTEMCP_JOB_ID": record.job_id,
            "COMPUTEMCP_JOB_KIND": "private",
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
        }

    denied = store.reserve_intent(
        snapshot, plan_input, plan, settings_factory=mismatched_factory
    )
    assert denied.status == "denied"
    assert denied.code in ("managed_settings_invalid", "managed_plan_invalid")
    assert store.scan() == []


def test_cr2_legacy_record_without_v3_fields_is_rejected():
    with pytest.raises(jobs.JobError):
        JobRecord.from_dict(
            {
                "version": 1,
                "job_id": jobs.new_job_id(),
                "request_id": "legacy",
                "owner_client_id": "agent",
                "target": "hal",
                "kind": "private",
            }
        )


def test_c01_legacy_records_without_schema3_fields_are_rejected():
    """Legacy schema-1/2 payloads are rejected instead of backfilled."""
    for payload in (
        {
            "version": 1,
            "job_id": jobs.new_job_id(),
            "request_id": "legacy-new-fields",
            "owner_client_id": "agent",
            "target": "hal",
            "kind": "private",
            "state": jobs.PENDING,
        },
        {
            "version": 2,
            "schema_version": 2,
            "job_id": jobs.new_job_id(),
            "request_id": "legacy-schema2-fields",
            "owner_client_id": "agent",
            "target": "hal",
            "kind": "private",
            "state": jobs.PENDING,
        },
    ):
        with pytest.raises(jobs.JobError):
            JobRecord.from_dict(payload)


# ---------------------------------------------------------------------------
# Scheduler identity, state normalization and revision helpers
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "raw,normalized,state_class,terminal",
    [
        ("CANCELLED by 1000", "CANCELLED", "terminal", True),
        ("CANCELLED+", "CANCELLED", "terminal", True),
        ("CANCELED", "CANCELLED", "terminal", True),
        ("cancelled (by uid 1000)", "CANCELLED", "terminal", True),
        ("DEADLINE", "DEADLINE", "terminal", True),
        ("BOOT_FAIL", "BOOT_FAIL", "terminal", True),
        ("REVOKED", "REVOKED", "terminal", True),
        ("  revoked  ", "REVOKED", "terminal", True),
        ("Revoked by 1000", "REVOKED", "terminal", True),
        ("OUT_OF_MEMORY", "OUT_OF_MEMORY", "terminal", True),
        ("COMPLETED", "COMPLETED", "terminal", True),
        ("REQUEUED", "REQUEUED", "other", False),
        ("SUSPENDED", "SUSPENDED", "other", False),
        ("RUNNING", "RUNNING", "running", False),
        ("CONFIGURING", "CONFIGURING", "pending", False),
        ("PENDING", "PENDING", "pending", False),
        ("SOMETHING_NEW", "SOMETHING_NEW", "unknown", False),
        (None, None, "unknown", False),
        ("   ", None, "unknown", False),
    ],
)
def test_normalize_scheduler_state_cancelled_suffixes_deadline_bootfail_requeue(
    raw, normalized, state_class, terminal
):
    assert jobs.normalize_scheduler_state(raw) == normalized
    assert jobs.scheduler_state_class(raw) == state_class
    assert jobs.scheduler_state_is_terminal(raw) is terminal


def test_revision_field_roundtrips(tmp_path):
    base = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="v3",
        owner_client_id="agent",
        target="hal",
        kind="private",
        schema_version=3,
    ).to_dict()
    loaded = JobRecord.from_dict(base)
    assert loaded.revision == 0

    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="rev",
        owner_client_id="agent",
        target="hal",
        kind="private",
        revision=7,
        scheduler_status="unavailable",
        scheduler_code="accounting_unavailable",
        auth_verified=True,
        auth_verified_at=12.5,
        scheduler_running_at=11.5,
        deployment_binding_digest="sha256:abc",
    )
    payload = record.to_dict()
    assert payload["revision"] == 7
    assert payload["scheduler_status"] == "unavailable"
    assert payload["scheduler_code"] == "accounting_unavailable"
    assert payload["auth_verified"] is True
    loaded = JobRecord.from_dict(payload)
    assert loaded.to_dict() == payload
    store = JobStore(tmp_path / "state")
    store.save_record(record)
    assert store.load_record(record.job_id).revision == 7
    with pytest.raises(jobs.JobError):
        JobRecord(
            job_id=jobs.new_job_id(),
            request_id="bad-revision",
            owner_client_id="agent",
            target="hal",
            kind="private",
            revision=-1,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("reverse_order", [False, True])
async def test_scheduler_query_cancel_take_exact_record_and_reject_ambiguous_numeric_id(
    tmp_path, reverse_order
):
    store = JobStore(tmp_path / "state")
    old_id = jobs.new_job_id()
    alpha_id = jobs.new_job_id()
    beta_id = jobs.new_job_id()
    old_created = 10.0
    alpha_created = 30.0 if reverse_order else 20.0
    beta_created = 20.0 if reverse_order else 30.0
    old_terminal = JobRecord(
        job_id=old_id,
        request_id="old-terminal",
        owner_client_id="agent",
        target="beta",
        kind="private",
        state=jobs.TERMINAL,
        slurm_job_id="42",
        cluster="cluster-beta",
        charged=False,
        created_at=old_created,
        updated_at=old_created,
    )
    alpha = JobRecord(
        job_id=alpha_id,
        request_id="alpha-live",
        owner_client_id="agent",
        target="alpha",
        kind="private",
        state=jobs.PENDING,
        slurm_job_id="42",
        cluster="cluster-alpha",
        charged=True,
        created_at=alpha_created,
        updated_at=alpha_created,
    )
    beta = JobRecord(
        job_id=beta_id,
        request_id="beta-live",
        owner_client_id="agent",
        target="beta",
        kind="private",
        state=jobs.PENDING,
        slurm_job_id="42",
        cluster="cluster-beta",
        charged=True,
        created_at=beta_created,
        updated_at=beta_created,
    )
    for record in (old_terminal, alpha, beta):
        store.save_record(record)

    # Legacy numeric lookup is target-scoped and refuses ambiguity including
    # terminal history; a manager resolve validates exact target/cluster.
    with pytest.raises(jobs.AmbiguousJobMatch):
        store.find_by_scheduler_id("42", target="beta")
    assert store.find_by_scheduler_id("42", target="alpha").job_id == alpha_id
    with pytest.raises(jobs.JobError):
        store.find_by_scheduler_id("42")  # target scope is mandatory
    with pytest.raises(jobs.AmbiguousJobMatch):
        store.resolve_job_reference("42", target="beta")
    with pytest.raises(jobs.ManagedBindingError):
        store.resolve_job_reference(alpha, target="beta")
    with pytest.raises(jobs.ManagedBindingError):
        store.resolve_job_reference(alpha, cluster="cluster-beta")

    class ExactRecordScheduler:
        def __init__(self, states):
            self.states = dict(states)
            self.queries = []
            self.cancels = []
            self.submit_calls = 0

        def submit(self, record):
            self.submit_calls += 1
            raise AssertionError("discovery must not submit")

        def query(self, record: JobRecord):
            assert isinstance(record, JobRecord)
            self.queries.append(
                (record.job_id, record.target, record.cluster, record.slurm_job_id)
            )
            return self.states.get(record.job_id)

        def cancel(self, record: JobRecord):
            assert isinstance(record, JobRecord)
            self.cancels.append(
                (record.job_id, record.target, record.cluster, record.slurm_job_id)
            )
            self.states[record.job_id] = "CANCELLED by 1000"

    scheduler = ExactRecordScheduler(
        {
            alpha_id: "RUNNING",
            beta_id: "RUNNING",
        }
    )
    quota = QuotaManager({"agent": {"alpha": 2, "beta": 2}})
    manager = JobManager(store, scheduler, quota)
    await quota.restore(store.scan())

    # Reconcile only the second live job: exact beta record, never alpha or
    # the older terminal record sharing the numeric id.
    report = await manager.reconcile_job(beta_id)
    assert report.errors == []
    assert scheduler.queries == [
        (beta_id, "beta", "cluster-beta", "42")
    ]
    assert scheduler.cancels == []
    assert scheduler.submit_calls == 0
    assert store.load_record(beta_id).state == jobs.STARTING
    assert store.load_record(alpha_id).state == jobs.PENDING
    assert store.load_record(old_id).state == jobs.TERMINAL
    assert quota.counted("agent", "alpha") == 1
    assert quota.counted("agent", "beta") == 1

    # Restart with fresh store/manager objects and reversed scan timestamps;
    # stop and poll still address only beta.
    restarted_store = JobStore(tmp_path / "state")
    restarted_scheduler = ExactRecordScheduler(
        {
            alpha_id: "RUNNING",
            beta_id: "RUNNING",
        }
    )
    restarted_quota = QuotaManager({"agent": {"alpha": 2, "beta": 2}})
    await restarted_quota.restore(restarted_store.scan())
    restarted = JobManager(
        restarted_store, restarted_scheduler, restarted_quota
    )

    queried = await restarted.poll(beta_id)
    # No ready payload exists, so RUNNING keeps STARTING and preserves alpha.
    assert queried.state == jobs.STARTING
    assert queried.scheduler_state == "RUNNING"
    assert restarted_scheduler.queries == [
        (beta_id, "beta", "cluster-beta", "42")
    ]
    stopped = await restarted.stop(beta_id)
    assert stopped.state == jobs.STOPPING
    assert restarted_scheduler.cancels == [
        (beta_id, "beta", "cluster-beta", "42")
    ]
    assert restarted_store.load_record(alpha_id).state == jobs.PENDING
    assert restarted_store.load_record(alpha_id).charged is True
    assert restarted_store.load_record(old_id).state == jobs.TERMINAL
    assert restarted_quota.counted("agent", "alpha") == 1
    assert restarted_quota.counted("agent", "beta") == 1

    final = await restarted.poll(beta_id)
    assert final.state == jobs.TERMINAL
    assert final.charged is False
    assert final.terminal_reason == "scheduler_cancelled"
    assert restarted_quota.counted("agent", "beta") == 0
    assert restarted_quota.counted("agent", "alpha") == 1
    alpha_after = restarted_store.load_record(alpha_id)
    old_after = restarted_store.load_record(old_id)
    assert alpha_after.state == jobs.PENDING and alpha_after.charged is True
    assert old_after.state == jobs.TERMINAL and old_after.charged is False
    assert all(entry[0] == beta_id for entry in restarted_scheduler.queries)
    assert restarted_scheduler.submit_calls == 0


@pytest.mark.asyncio
async def test_scheduler_query_and_cancel_receive_exact_record(tmp_path):
    class RecordScheduler:
        def __init__(self):
            self.calls = []
            self.states = {}

        def submit(self, record):
            return "100"

        def query(self, record):
            assert isinstance(record, JobRecord)
            self.calls.append(("query", record.job_id))
            return self.states.get(record.slurm_job_id)

        def cancel(self, record):
            assert isinstance(record, JobRecord)
            self.calls.append(("cancel", record.job_id))
            self.states[record.slurm_job_id] = "CANCELLED"

    manager, scheduler, store, _ = make_manager(
        tmp_path, RecordScheduler()
    )
    record = await manager.submit(request("record-str"))
    scheduler.calls.clear()
    scheduler.states[record.slurm_job_id] = "RUNNING"
    await manager.poll(record.job_id)
    await manager.stop(record.job_id)
    assert scheduler.calls == [
        ("query", record.job_id),
        ("cancel", record.job_id),
    ]


def test_corrupt_empty_and_unreadable_lock_files_are_stale_and_recovered(
    tmp_path, monkeypatch
):
    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    store.ensure_job_dir(job_id)
    lock_path = store.lock_path(job_id)
    for content in (
        "",
        "{not json",
        "[]",
        json.dumps({"token": "x"}),
        json.dumps(_lock_payload(lease_until=float("nan"))),
    ):
        lock_path.write_text(content, encoding="utf-8")
        assert store.lock_is_stale(job_id) is True
        acquired = store.acquire_lock(job_id, timeout=0.5)
        try:
            assert store.lock_is_stale(job_id) is False
            payload = json.loads(lock_path.read_text(encoding="utf-8"))
            assert payload["token"] == acquired.owner["token"]
        finally:
            acquired.release()
        assert not lock_path.exists()

    # Unreadable lock content is corrupt (not missing) and recovers.
    # Simulate the read failure so the test also runs as root.
    lock_path.write_text(json.dumps({"token": "unreadable"}), encoding="utf-8")
    unreadable_stat = os.lstat(lock_path)
    original_open = open

    def guarded_open(file, *args, **kwargs):
        if Path(file) == lock_path:
            try:
                current = os.lstat(lock_path)
            except FileNotFoundError:
                current = None
            if current is not None and (
                current.st_dev,
                current.st_ino,
            ) == (unreadable_stat.st_dev, unreadable_stat.st_ino):
                raise PermissionError(errno.EACCES, "Permission denied", str(file))
        return original_open(file, *args, **kwargs)

    monkeypatch.setattr("builtins.open", guarded_open)
    assert store.lock_is_stale(job_id) is True
    acquired = store.acquire_lock(job_id, timeout=0.5)
    try:
        assert store.lock_is_stale(job_id) is False
    finally:
        acquired.release()
    assert not lock_path.exists()


def test_stale_lock_cleanup_is_inode_safe_when_instance_replaced(tmp_path):
    store = JobStore(tmp_path / "state")
    job_id = jobs.new_job_id()
    store.ensure_job_dir(job_id)
    lock_path = store.lock_path(job_id)
    stale_payload = _lock_payload(pid=2_000_000_000)
    stale_payload["token"] = "stale-token"
    lock_path.write_text(json.dumps(stale_payload), encoding="utf-8")
    stale_stat = os.lstat(lock_path)
    assert store.lock_is_stale(job_id) is True

    # Replace the path with a fresh live lock instance before stale cleanup
    # (rename a new inode over the old path so inode identity changes).
    live_payload = _lock_payload()
    live_payload["token"] = "fresh-token"
    live_tmp = lock_path.with_name("fresh.lock.tmp")
    live_tmp.write_text(json.dumps(live_payload), encoding="utf-8")
    os.replace(live_tmp, lock_path)
    live_stat = os.lstat(lock_path)
    assert (live_stat.st_dev, live_stat.st_ino) != (
        stale_stat.st_dev,
        stale_stat.st_ino,
    )

    jobs.JobStore._unlink_if_token(
        lock_path, "stale-token", expected_stat=stale_stat
    )
    assert lock_path.exists()
    assert json.loads(lock_path.read_text(encoding="utf-8"))["token"] == (
        "fresh-token"
    )
    # A live lock also survives exact-token mismatched cleanup.
    jobs.JobStore._unlink_if_token(
        lock_path, "wrong-token", expected_stat=live_stat
    )
    assert lock_path.exists()

class _ControlledStopEvent(threading.Event):
    """Stop event whose wait() blocks until the test grants a renewal tick."""

    def __init__(self) -> None:
        super().__init__()
        self._cond = threading.Condition()
        self._stopped = False
        self._ticks = 0
        self.wait_timeouts: list[float | None] = []

    def is_set(self) -> bool:
        with self._cond:
            return self._stopped

    def set(self) -> None:
        with self._cond:
            self._stopped = True
            self._cond.notify_all()

    def wait(self, timeout: float | None = None) -> bool:
        with self._cond:
            self.wait_timeouts.append(timeout)
            self._cond.notify_all()
            while self._ticks == 0 and not self._stopped:
                self._cond.wait()
            if self._stopped:
                return True
            self._ticks -= 1
            return False

    def grant_renewal(self) -> None:
        with self._cond:
            self._ticks += 1
            self._cond.notify_all()

    def wait_for_waits(self, count: int) -> None:
        with self._cond:
            if not self._cond.wait_for(
                lambda: len(self.wait_timeouts) >= count, timeout=5.0
            ):
                raise AssertionError(
                    f"renewal thread reached {len(self.wait_timeouts)} "
                    f"waits, expected at least {count}"
                )


def test_shared_lock_renews_lease_while_held_and_release_stops_it(
    tmp_path, monkeypatch
):
    clock = [1000.0]
    monkeypatch.setattr(jobs, "_now", lambda: clock[0])
    store = JobStore(tmp_path / "state")
    lock = store.shared_lock(
        "site",
        "owner-a",
        timeout=0.5,
        lease_seconds=0.3,
        auto_renew=False,
    )
    stop_event = _ControlledStopEvent()
    try:
        initial = json.loads(lock.path.read_text(encoding="utf-8"))
        assert initial["lease_until"] == clock[0] + 0.3
        lock.start_renewal(
            lease_seconds=0.3,
            interval=0.05,
            stop_event=stop_event,
        )
        stop_event.wait_for_waits(1)
        clock[0] = 1000.25
        stop_event.grant_renewal()
        stop_event.wait_for_waits(2)
        renewed = json.loads(lock.path.read_text(encoding="utf-8"))
        assert renewed["token"] == initial["token"]
        assert renewed["created_at"] == initial["created_at"]
        assert renewed["identity"] == initial["identity"]
        assert renewed["lease_until"] == clock[0] + 0.3
        assert renewed["lease_until"] > initial["lease_until"]

        clock[0] = 1000.6
        stop_event.grant_renewal()
        stop_event.wait_for_waits(3)
        renewed_again = json.loads(lock.path.read_text(encoding="utf-8"))
        assert renewed_again["token"] == initial["token"]
        assert renewed_again["lease_until"] == clock[0] + 0.3
        assert renewed_again["lease_until"] > renewed["lease_until"]
        assert stop_event.wait_timeouts == [0.05, 0.05, 0.05]

        thread = lock._renew_thread
        assert thread is not None
        assert thread.is_alive()
        path = lock.path
    finally:
        lock.release()
    assert stop_event.is_set()
    assert not path.exists()
    assert thread is not None
    assert not thread.is_alive()
    assert stop_event.wait_timeouts == [0.05, 0.05, 0.05]


def test_shared_lock_auto_renew_starts_and_release_stops_thread(tmp_path):
    store = JobStore(tmp_path / "state")
    lock = store.shared_lock(
        "site",
        "owner-a",
        timeout=0.5,
        lease_seconds=0.3,
        renew_interval=3600.0,
    )
    thread = lock._renew_thread
    try:
        assert thread is not None
        assert thread.is_alive()
    finally:
        lock.release()
    assert not thread.is_alive()
    assert not store.shared_lock_path("site").exists()


def test_snapshot_prunes_only_stale_tmp_staging_dirs(tmp_path):
    store = JobStore(tmp_path / "state")
    stale = store.jobs_dir / ".tmp-job-stale"
    fresh = store.jobs_dir / ".tmp-job-fresh"
    stale.mkdir()
    fresh.mkdir()
    (stale / "job.json").write_text("{}", encoding="utf-8")
    old = time.time() - 7200.0
    os.utime(stale, (old, old))
    snapshot = store.snapshot()
    assert snapshot.complete is True
    assert not stale.exists()
    assert fresh.exists()


async def test_release_confirmed_terminal_quota_rederives_guard_and_handles_removal(
    tmp_path, monkeypatch
):
    from dataclasses import replace

    manager, _scheduler, store, _quota = make_manager(tmp_path)
    record = JobRecord(
        job_id=jobs.new_job_id(),
        request_id="guard-race",
        owner_client_id="agent",
        target="hal",
        kind="private",
        state=jobs.TERMINAL,
        terminal_reason="done",
        charged=False,
        correlation_token="cmcp-guard-race",
        remote_state="target",
    )
    store.save_new_job(record)
    original_try_load = store.try_load_record
    calls = {"count": 0}

    def changing_pool(job_id):
        calls["count"] += 1
        if calls["count"] == 1:
            return replace(record, pool_id="pool-a")
        if calls["count"] <= 4:
            return replace(record, pool_id="pool-b")
        return original_try_load(job_id)

    pool_guards: list[str] = []
    original_pool_lock = store.pool_lock

    def tracked_pool_lock(pool_id):
        pool_guards.append(pool_id)
        return original_pool_lock(pool_id)

    monkeypatch.setattr(store, "try_load_record", changing_pool)
    monkeypatch.setattr(store, "pool_lock", tracked_pool_lock)
    assert await manager.release_confirmed_terminal_quota(record.job_id) is True
    assert pool_guards[:2] == ["pool-a", "pool-b"]
    assert calls["count"] >= 3

    # A record removed before the guarded release is a confirmed no-op.
    assert (
        await manager.release_confirmed_terminal_quota(jobs.new_job_id())
        is False
    )
