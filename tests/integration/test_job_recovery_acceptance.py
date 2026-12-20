# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Integration acceptance for scheduler-id conflicts, crash reopen and races."""

from __future__ import annotations

import asyncio
import threading
import time

import pytest

from compute_mcp import jobs
import i1_helpers as H
import managed_regression_helpers as R


def _binding_transport(transport, states):
    def observe(target, kwargs):
        scheduler_id = str(kwargs.get("scheduler_id"))
        state = states.get(scheduler_id, "PENDING")
        terminal = jobs.scheduler_state_is_terminal(state)
        row_kwargs = {
            "scheduler_id": scheduler_id,
            "state": state,
            "source": "sacct" if terminal else "squeue",
        }
        if terminal:
            now = time.time()
            row_kwargs.update(
                {
                    "submit": R.iso(now - 20.0),
                    "start": R.iso(now - 10.0),
                    "end": R.iso(now - 1.0),
                }
            )
        return R.result(
            "ok",
            "ok",
            [R.binding_row(target, kwargs, **row_kwargs)],
            parser_version=(
                "sacct-binding-v4"
                if terminal
                else "squeue-binding-v4"
            ),
        )

    transport.observe_result = observe


async def test_active_scheduler_conflict_reconciles_both_ids_and_retains_charge(
    tmp_path,
):
    raw = R.managed_raw(tmp_path)
    transport = R.ScriptedManagedTransport(
        scheduler_id="4242", cluster="testcluster"
    )
    env = await R.open_gateway(tmp_path, raw, transport)
    try:
        async with H.running_client(env.gw) as client:
            submitted = await R.submit(client, "rosi", "active-conflict")
            assert submitted.status == 200, await submitted.text()
            job_id = (await submitted.json())["job_id"]
            store = env.gw.job_store
            assert store.load_record(job_id).slurm_job_id == "4242"

            conflict = store.record_ack(
                job_id, "9999", "othercluster", now=time.time()
            )
            assert conflict.state == jobs.SUBMISSION_UNKNOWN
            assert conflict.uncertainty_code == "scheduler_id_conflict"
            assert conflict.charged is True
            assert conflict.slurm_job_id == "4242"
            assert conflict.conflicting_slurm_job_ids == ("9999",)

            states = {"4242": "PENDING", "9999": "PENDING"}
            _binding_transport(transport, states)
            await env.gw.jobs.reconcile_job(job_id)
            both_active = store.load_record(job_id)
            assert both_active.state != jobs.TERMINAL
            assert both_active.charged is True
            assert both_active.uncertainty_code == "scheduler_id_conflict"
            assert env.gw.jobs.quota.counted("A", "rosi") == 1

            # Operator release refuses tracked scheduler ids while conflicted.
            release = await client.post(
                f"/v1/jobs/{job_id}/release",
                headers=H.auth(H.ADMIN_TOKEN),
                json={
                    "reason": "operator absent",
                    "confirm_absent": True,
                    "scheduler_evidence": "squeue -u agent: no row",
                },
            )
            assert release.status == 409, await release.text()
            assert (await release.json())["code"] == "conflict"
            assert store.load_record(job_id).state != jobs.TERMINAL

            # One terminal id must not release the charge of the second.
            states["4242"] = "COMPLETED"
            await env.gw.jobs.reconcile_job(job_id)
            one_terminal = store.load_record(job_id)
            assert one_terminal.state != jobs.TERMINAL
            assert one_terminal.charged is True
            assert one_terminal.slurm_job_id == "9999"
            assert "4242" in one_terminal.resolved_slurm_job_ids
            assert "4242" in one_terminal.conflicting_slurm_job_ids
            assert env.gw.jobs.quota.counted("A", "rosi") == 1

            states["9999"] = "COMPLETED"
            await env.gw.jobs.reconcile_job(job_id)
            finished = store.load_record(job_id)
            assert finished.state == jobs.TERMINAL
            assert finished.charged is False
            assert env.gw.jobs.quota.counted("A", "rosi") == 0
            terminal = store.load_terminal(job_id)
            assert terminal["slurm_job_id"] == "9999"
            assert "4242" in terminal["conflicting_slurm_job_ids"]
            assert "4242" in terminal["resolved_slurm_job_ids"]
    finally:
        await env.gw.stop()


async def test_crash_consistent_late_conflicting_ack_reopens_terminal_record(
    tmp_path, monkeypatch
):
    raw = R.managed_raw(tmp_path)
    transport = R.ScriptedManagedTransport(
        scheduler_id="4242", cluster="testcluster"
    )
    env = await R.open_gateway(tmp_path, raw, transport)
    try:
        async with H.running_client(env.gw) as client:
            submitted = await R.submit(client, "rosi", "late-ack-crash")
            assert submitted.status == 200, await submitted.text()
            job_id = (await submitted.json())["job_id"]
            store = env.gw.job_store
            terminal = store.record_terminal(
                job_id,
                "scheduler_completed",
                scheduler_state="COMPLETED",
                now=time.time(),
            )
            assert terminal.state == jobs.TERMINAL
            assert terminal.charged is False

            original_save = store.save_record

            def crash_save(record, *, now=None):
                raise RuntimeError("simulated crash before job.json save")

            monkeypatch.setattr(store, "save_record", crash_save)
            with pytest.raises(RuntimeError, match="simulated crash"):
                store.record_ack(
                    job_id, "9999", "othercluster", now=time.time()
                )
            monkeypatch.setattr(store, "save_record", original_save)
            assert store.load_record(job_id).state == jobs.TERMINAL

            states = {"4242": "COMPLETED", "9999": "PENDING"}
            _binding_transport(transport, states)
            await env.gw.jobs.reconcile_job(job_id)
            recovered = store.load_record(job_id)
            assert recovered.state != jobs.TERMINAL
            assert recovered.charged is True
            assert recovered.slurm_job_id == "9999"
            assert "4242" in recovered.conflicting_slurm_job_ids
            assert "4242" in recovered.resolved_slurm_job_ids
            assert env.gw.jobs.quota.counted("A", "rosi") == 1

            states["9999"] = "COMPLETED"
            await env.gw.jobs.reconcile_job(job_id)
            finished = store.load_record(job_id)
            assert finished.state == jobs.TERMINAL
            assert finished.charged is False
            assert env.gw.jobs.quota.counted("A", "rosi") == 0
    finally:
        await env.gw.stop()


def test_legacy_request_id_race_serializes_to_one_job_and_dispatch(
    tmp_path, monkeypatch
):
    state = tmp_path / "state"
    barrier = threading.Barrier(2, timeout=10)
    results: list[jobs.JobRecord] = []
    errors: list[BaseException] = []
    result_lock = threading.Lock()

    class ThreadScheduler:
        def __init__(self) -> None:
            self._lock = threading.Lock()
            self._next = 1000
            self.submit_calls = 0

        def submit(self, record: jobs.JobRecord) -> str:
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
    request = jobs.JobRequest(
        client_id="agent",
        target="hal",
        request_id="legacy-race",
        parameters={"nodes": 1},
    )

    def worker() -> None:
        try:
            store = jobs.JobStore(state)
            quota = jobs.QuotaManager(
                {"agent": {"hal": 10}},
                snapshot=store.scan,
                guard=store.quota_lock,
            )
            manager = jobs.JobManager(store, scheduler, quota)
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
    records = jobs.JobStore(state).scan()
    assert len(records) == 1
    assert records[0].state == jobs.PENDING
