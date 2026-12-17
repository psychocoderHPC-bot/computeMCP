# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Q03/Q04/Q05 managed crash recovery, charge lifecycle and fail-closed state.

Acceptance IDs: Q03, Q04, Q05.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest

from compute_mcp import jobs
from compute_mcp.config import load_config, parse_config
from compute_mcp.gateway import Gateway

import i1_helpers as H


class Crash(RuntimeError):
    pass


class LegacyProvisioner:
    def __init__(self):
        self.states: dict[str, str] = {}

    async def submit(self, record):
        return "9999;testcluster"

    async def observe(self, job):
        sid = job.slurm_job_id if hasattr(job, "slurm_job_id") else str(job)
        return self.states.get(sid)

    async def attach(self, record):
        return None

    async def cancel(self, job):
        return None

    async def detach(self, record):
        return None

    async def find_by_token(self, token):
        return None


def _helper_ops(helper, op: str) -> int:
    return sum(
        1
        for req in helper.requests
        if isinstance(req, dict) and req.get("op") == op
    )


@pytest.mark.parametrize("mode", ["direct", "mux"])
@pytest.mark.parametrize(
    "phase", ["before_persist", "after_intent", "after_accept", "before_ack"]
)
async def test_q03_managed_crash_windows_before_persist_after_intent_after_accept_before_ack(
    tmp_path, mode, phase
):
    raw = H.managed_raw(tmp_path)
    raw["resource_pools"]["rosi-pool"]["max-active-jobs"] = 1
    raw["resource_pools"]["rosi-pool"]["max-submissions-per-minute"] = 20
    state_name = "state"
    env = await H.open_managed(
        tmp_path, raw=raw, mode=mode, state_name=state_name
    )
    request_id = f"q03-{phase}"
    job = None
    try:
        async with H.running_client(env.gw) as client:
            headers = H.auth(H.A_TOKEN)
            if phase == "before_persist":
                store = env.gw.job_store
                original = store.reserve_intent
                raised = {"done": False}

                def failing_reserve(
                    snapshot, request, plan, *, now=None, settings_factory=None
                ):
                    if not raised["done"]:
                        raised["done"] = True
                        raise Crash("before persistence")
                    return original(
                        snapshot,
                        request,
                        plan,
                        now=now,
                        settings_factory=settings_factory,
                    )

                store.reserve_intent = failing_reserve
                resp = await client.post(
                    "/v1/targets/rosi/sbatch",
                    headers=headers,
                    json={"queue": "short", "request_id": request_id},
                )
                assert resp.status >= 500
                assert env.gw.job_store.scan() == []
                assert _helper_ops(env.helper, "SUBMIT") == 0
                assert _helper_ops(env.helper, "CANCEL") == 0
                store.reserve_intent = original
                # Safe to retry: no durable intent was published.
                resp = await client.post(
                    "/v1/targets/rosi/sbatch",
                    headers=headers,
                    json={"queue": "short", "request_id": request_id},
                )
                assert resp.status == 200, await resp.text()
                job = await resp.json()
                assert _helper_ops(env.helper, "SUBMIT") == 1
                assert len(env.gw.job_store.scan()) == 1
                return
            hook_phase = {
                "after_intent": "before_submit",
                "after_accept": "after_submit_accept",
                "before_ack": "before_response",
            }[phase]

            def hook(name, record):
                if name == hook_phase:
                    raise Crash(name)

            env.gw.jobs._phase_hook = hook
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": request_id},
            )
            assert resp.status >= 500, (phase, resp.status, await resp.text())
            old_submit = _helper_ops(env.helper, "SUBMIT")
            old_cancel = _helper_ops(env.helper, "CANCEL")
            env.gw.jobs._phase_hook = None
    finally:
        try:
            await env.gw.stop()
        finally:
            await env.harness.close()

    records = jobs.JobStore(env.state_root).scan()
    assert len(records) == 1
    crashed = records[0]
    assert crashed.charged is True
    assert old_cancel == 0
    if phase == "after_intent":
        assert old_submit == 0
    if phase == "after_accept":
        assert old_submit == 1
    if phase == "before_ack":
        assert old_submit == 1
        assert crashed.slurm_job_id == "55555"

    # Fresh gateway on the same durable state root never auto-resubmits.
    env2 = await H.open_managed(
        tmp_path, raw=raw, mode=mode, state_name=state_name
    )
    try:
        async with H.running_client(env2.gw) as client2:
            headers = H.auth(H.A_TOKEN)
            # Reconcile runs on the first request; helper2 starts with zero
            # history, so any SUBMIT here would be a duplicate.
            resp = await client2.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": request_id},
            )
            assert resp.status == 200, await resp.text()
            replay = await resp.json()
            assert replay["job_id"] == crashed.job_id
            assert _helper_ops(env2.helper, "SUBMIT") == 0
            assert _helper_ops(env2.helper, "CANCEL") == 0
            recovered = env2.gw.job_store.load_record(crashed.job_id)
            assert recovered.charged is True
            if phase == "after_intent":
                assert recovered.state == jobs.SUBMISSION_UNKNOWN
                # Held charge blocks a different request in the single slot.
                resp = await client2.post(
                    "/v1/targets/rosi/sbatch",
                    headers=headers,
                    json={"queue": "short", "request_id": "q03-other"},
                )
                assert resp.status == 409
                assert (await resp.json())["code"] == "pool_quota_exceeded"
                assert _helper_ops(env2.helper, "SUBMIT") == 0
            elif phase == "after_accept":
                # Stable managed identity reconciliation: the scheduler id is
                # recovered without a second submission.
                assert recovered.slurm_job_id == "55555", recovered
                assert recovered.state in (jobs.PENDING, jobs.SUBMISSION_UNKNOWN)
                assert _helper_ops(env2.helper, "SUBMIT") == 0
            elif phase == "before_ack":
                assert recovered.slurm_job_id == "55555"
                assert recovered.state == jobs.PENDING
                assert _helper_ops(env2.helper, "SUBMIT") == 0
    finally:
        await env2.gw.stop()
        await env2.harness.close()


async def test_q04_pending_running_suspended_requeued_cancelled_detached_delay_terminal_twice(
    tmp_path,
):
    raw = H.managed_raw(tmp_path)
    raw["resource_pools"]["rosi-pool"]["max-active-jobs"] = 1
    raw["resource_pools"]["rosi-pool"]["max-submissions-per-minute"] = 20
    env = await H.open_managed(tmp_path, raw=raw)
    try:
        async with H.running_client(env.gw) as client:
            headers = H.auth(H.A_TOKEN)
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": "q04-main"},
            )
            assert resp.status == 200, await resp.text()
            job = await resp.json()
            job_id = job["job_id"]
            assert _helper_ops(env.helper, "SUBMIT") == 1

            def block_new_submit(request_id: str):
                return client.post(
                    "/v1/targets/rosi/sbatch",
                    headers=headers,
                    json={"queue": "short", "request_id": request_id},
                )

            # PENDING / RUNNING / SUSPENDED / REQUEUED keep the full charge.
            for state in ("PENDING", "RUNNING", "SUSPENDED", "REQUEUED"):
                env.helper.set_result(
                    "OBSERVE",
                    status="ok",
                    code="ok",
                    records=[
                        {
                            "scheduler_id": "55555",
                            "state": state,
                            "partition": "gpu-debug",
                        }
                    ],
                )
                await env.gw.poll_jobs_once()
                record = env.gw.job_store.load_record(job_id)
                assert record.state != jobs.TERMINAL, state
                assert record.charged is True
                denied = await block_new_submit(f"q04-block-{state}")
                assert denied.status == 409, state
                assert (await denied.json())["code"] == "pool_quota_exceeded"
            # Detach never cancels or releases the charge.
            await env.gw.jobs.detach_all()
            assert _helper_ops(env.helper, "CANCEL") == 0
            assert env.gw.job_store.load_record(job_id).charged is True
            # Accounting delay / inconclusive observation proves nothing.
            env.helper.set_result("OBSERVE", status="unavailable", code="unavailable", records=[])
            await env.gw.poll_jobs_once()
            report = await env.gw.jobs.reconcile_all()
            assert report.uncertain >= 1
            assert env.gw.job_store.load_record(job_id).charged is True
            denied = await block_new_submit("q04-block-delay")
            assert denied.status == 409
            assert _helper_ops(env.helper, "SUBMIT") == 1

            # Cancel holds the charge until terminal evidence arrives.
            resp = await client.post(
                f"/v1/jobs/{job_id}/cancel", headers=headers
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["state"] == "stopping"
            assert _helper_ops(env.helper, "CANCEL") == 1
            assert env.gw.job_store.load_record(job_id).charged is True
            denied = await block_new_submit("q04-block-stop")
            assert denied.status == 409
            # Authoritative terminal releases once.
            env.helper.set_result(
                "OBSERVE",
                status="ok",
                code="ok",
                records=[
                    {
                        "scheduler_id": "55555",
                        "state": "CANCELLED",
                        "partition": "gpu-debug",
                    }
                ],
            )
            await env.gw.poll_jobs_once()
            terminal = env.gw.job_store.load_record(job_id)
            assert terminal.state == jobs.TERMINAL
            assert terminal.charged is False
            # Repeated terminal observations do not double-release or relabel.
            await env.gw.poll_jobs_once()
            await env.gw.jobs.reconcile_all()
            assert env.gw.job_store.load_record(job_id).charged is False
            assert _helper_ops(env.helper, "CANCEL") == 1
            # The slot is free again.
            resp = await block_new_submit("q04-next")
            assert resp.status == 200, await resp.text()
            assert _helper_ops(env.helper, "SUBMIT") == 2
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_q05_corrupt_snapshot_disk_full_legacy_live_record_reload_lowering_caps(
    tmp_path, monkeypatch
):
    raw = H.managed_raw(tmp_path)
    raw["resource_pools"]["rosi-pool"]["max-active-jobs"] = 2
    raw["resource_pools"]["rosi-pool"]["max-submissions-per-minute"] = 20
    config_path = tmp_path / "config.toml"
    env = await H.open_managed(tmp_path, raw=raw, config_path=config_path)
    try:
        async with H.running_client(env.gw) as client:
            headers = H.auth(H.A_TOKEN)
            # Create one healthy job with scheduler id 6001.
            env.helper.set_result(
                "SUBMIT",
                status="ok",
                code="accepted",
                records=[
                    {
                        "scheduler_id": "6001",
                        "cluster": "testcluster",
                        "managed_job_id": "job-x",
                    }
                ],
            )
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": "q05-healthy"},
            )
            assert resp.status == 200, await resp.text()
            healthy = await resp.json()

            # (a) Corrupt snapshot fails closed for new work; reconcile and
            # operator cleanup still work; no hidden quota reset.
            store = env.gw.job_store
            corrupt_id = jobs.new_job_id()
            corrupt_dir = store.jobs_dir / corrupt_id
            corrupt_dir.mkdir()
            (corrupt_dir / "job.json").write_text("{not json", encoding="utf-8")
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": "q05-corrupt"},
            )
            assert resp.status == 503, await resp.text()
            assert (await resp.json())["code"] == "state_corrupt"
            assert _helper_ops(env.helper, "SUBMIT") == 1
            # Healthy job drains through normal reconciliation.
            env.helper.set_result(
                "OBSERVE",
                status="ok",
                code="ok",
                records=[
                    {
                        "scheduler_id": "6001",
                        "state": "COMPLETED",
                        "partition": "gpu-debug",
                    }
                ],
            )
            await env.gw.poll_jobs_once()
            drained = store.load_record(healthy["job_id"])
            assert drained.state == jobs.TERMINAL
            assert drained.charged is False
            # Corrupt entry still blocks new admissions.
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": "q05-corrupt"},
            )
            assert resp.status == 503
            assert (await resp.json())["code"] == "state_corrupt"
            (corrupt_dir / "job.json").unlink()
            corrupt_dir.rmdir()

            # (b) Disk-full write failure fails closed without a charge.
            real_write = jobs._atomic_write_json

            def failing_write(path, payload):
                if Path(path).name == "job.json":
                    raise OSError(28, "No space left on device")
                return real_write(path, payload)

            monkeypatch.setattr(jobs, "_atomic_write_json", failing_write)
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": "q05-disk"},
            )
            assert resp.status == 503, await resp.text()
            assert (await resp.json())["code"] == "state_write_failed"
            assert _helper_ops(env.helper, "SUBMIT") == 1
            leftovers = [
                p.name
                for p in store.jobs_dir.iterdir()
                if p.name.startswith(("job-", ".tmp-")) and p.name != healthy["job_id"] and not p.name.startswith(healthy["job_id"])
            ]
            assert all(
                not p.startswith(".tmp-") for p in leftovers
            )
            monkeypatch.setattr(jobs, "_atomic_write_json", real_write)
            # Retry succeeds after the transient write failure.
            env.helper.set_result(
                "SUBMIT",
                status="ok",
                code="accepted",
                records=[
                    {
                        "scheduler_id": "6002",
                        "cluster": "testcluster",
                        "managed_job_id": "job-x",
                    }
                ],
            )
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": "q05-disk"},
            )
            assert resp.status == 200, await resp.text()
            disk_job = await resp.json()
            assert _helper_ops(env.helper, "SUBMIT") == 2

            # (c) Legacy active record on a pooled target fails closed until
            # drained.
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
                "cluster": "rosi-cluster",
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
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": "q05-priced"},
            )
            assert resp.status == 503, await resp.text()
            assert (await resp.json())["code"] == "pool_state_unpriced"
            # Remove the legacy fixture and finish the priced job so lower-cap
            # reload starts from a clean pool.
            legacy_dir.joinpath("job.json").unlink()
            legacy_dir.rmdir()
            env.helper.set_result(
                "OBSERVE",
                status="ok",
                code="ok",
                records=[
                    {
                        "scheduler_id": "6002",
                        "state": "COMPLETED",
                        "partition": "gpu-debug",
                    }
                ],
            )
            await env.gw.poll_jobs_once()
            assert store.load_record(disk_job["job_id"]).state == jobs.TERMINAL

            # (d) Reload lowering caps preserves existing charges and blocks
            # new work until the pool has room.
            env.helper.set_result(
                "SUBMIT",
                status="ok",
                code="accepted",
                records=[
                    {
                        "scheduler_id": "6010",
                        "cluster": "testcluster",
                        "managed_job_id": "job-x",
                    }
                ],
            )
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": "q05-low-1"},
            )
            assert resp.status == 200, await resp.text()
            env.helper.set_result(
                "SUBMIT",
                status="ok",
                code="accepted",
                records=[
                    {
                        "scheduler_id": "6011",
                        "cluster": "testcluster",
                        "managed_job_id": "job-x",
                    }
                ],
            )
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": "q05-low-2"},
            )
            assert resp.status == 200, await resp.text()
            changed = copy.deepcopy(raw)
            changed["resource_pools"]["rosi-pool"]["max-active-jobs"] = 1
            H.write_config(config_path, changed)
            resp = await client.post(
                "/v1/reload", headers=H.auth(H.ADMIN_TOKEN), json={}
            )
            assert resp.status == 200, await resp.text()
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": "q05-low-new"},
            )
            assert resp.status == 409
            assert (await resp.json())["code"] == "pool_quota_exceeded"
            active = [
                r for r in store.scan() if r.state != jobs.TERMINAL
            ]
            assert len(active) == 2
            assert all(r.charged for r in active)
            # Drain one: still over the lowered cap (one active + new).
            env.helper.set_result(
                "OBSERVE",
                status="ok",
                code="ok",
                records=[
                    {
                        "scheduler_id": "6010",
                        "state": "COMPLETED",
                        "partition": "gpu-debug",
                    }
                ],
            )
            await env.gw.poll_jobs_once()
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": "q05-low-new"},
            )
            assert resp.status == 409
            # Drain the second: new work fits the lowered cap.
            env.helper.set_result(
                "OBSERVE",
                status="ok",
                code="ok",
                records=[
                    {
                        "scheduler_id": "6011",
                        "state": "COMPLETED",
                        "partition": "gpu-debug",
                    }
                ],
            )
            await env.gw.poll_jobs_once()
            env.helper.set_result(
                "SUBMIT",
                status="ok",
                code="accepted",
                records=[
                    {
                        "scheduler_id": "6012",
                        "cluster": "testcluster",
                        "managed_job_id": "job-x",
                    }
                ],
            )
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": "q05-low-new"},
            )
            assert resp.status == 200, await resp.text()
    finally:
        await env.gw.stop()
        await env.harness.close()
