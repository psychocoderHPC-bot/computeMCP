# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Restart, non-admin target-open, and admin target-refresh reuse a job.

The durable gateway state is reused across a stop/start boundary. A
non-admin owner opens the route and an administrator refreshes it; both must
reattach the same running job and endpoint without a second submit or charge.
"""

from __future__ import annotations

import pytest

from compute_mcp import jobs
from test_gateway_multijob import (
    auth,
    managed_client,
    managed_raw,
    open_managed_gateway,
)

RELAY_ENDPOINT = "127.0.0.1:4100"
CONTAINER_ENDPOINT = "127.0.0.1:4101"


def _attach_result(job_id: str, scheduler_id: str) -> dict:
    return {
        "managed_job_id": job_id,
        "scheduler_id": scheduler_id,
        "node": "n1",
        "relay_endpoint": RELAY_ENDPOINT,
        "container_endpoint": CONTAINER_ENDPOINT,
    }


def _target_used(env) -> int:
    report = jobs.usage_report(
        env.gw.policy_snapshot,
        env.gw.job_store.scan(),
        "A",
        "rosi",
    )
    return report["target"]["used"]


def _observe_row(job_id: str, scheduler_id: str, partition: str) -> dict:
    return {
        "source": "squeue",
        "scheduler_id": scheduler_id,
        "state": "RUNNING",
        "partition": partition,
        "job_name": jobs.managed_job_name(job_id),
        "comment": "ignored",
        "user": "agent",
        "managed_job_id": job_id,
    }


@pytest.mark.parametrize("mode", ["direct", "mux"])
async def test_restart_nonadmin_open_admin_refresh_reuses_job_without_resubmit(
    tmp_path, mode
):
    env = await open_managed_gateway(tmp_path, mode=mode, open_route=True)
    job_id = None
    try:
        client = await managed_client(env.gw)
        try:
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json={"queue": "short", "request_id": f"restart-open-{mode}"},
            )
            assert resp.status == 200, await resp.text()
            job_id = (await resp.json())["job_id"]
            record = env.gw.job_store.load_record(job_id)
            assert record.slurm_job_id == "55555"
            assert env.helper.submission_requests == 1
            assert _target_used(env) == 1

            env.helper.set_result(
                "OBSERVE",
                status="ok",
                code="ok",
                records=[
                    _observe_row(job_id, record.slurm_job_id, record.partition)
                ],
            )
            env.helper.set_result(
                "ATTACH",
                status="ok",
                code="attached",
                records=[_attach_result(job_id, record.slurm_job_id)],
            )
            await env.gw.poll_jobs_once()
            ready = env.gw.job_store.load_record(job_id)
            assert ready.state == jobs.READY
            assert ready.charged is True
            assert ready.relay_endpoint == RELAY_ENDPOINT
            assert ready.container_endpoint == CONTAINER_ENDPOINT
            assert _target_used(env) == 1
            first_generation = ready.generation
        finally:
            await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()

    restarted = await open_managed_gateway(
        tmp_path, mode=mode, open_route=False
    )
    try:
        restarted.helper.set_result(
            "ATTACH",
            status="ok",
            code="attached",
            records=[_attach_result(job_id, "55555")],
        )
        restarted.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[_observe_row(job_id, "55555", "gpu-debug")],
        )
        client2 = await managed_client(restarted.gw)
        try:
            opened = await client2.post(
                "/v1/targets/rosi/open",
                headers=auth("tok-a"),
                json={},
            )
            assert opened.status == 200, await opened.text()
            opened_body = await opened.json()
            assert opened_body["state"] == "connected"
            reused = restarted.gw.job_store.load_record(job_id)
            assert reused.state == jobs.READY
            assert reused.slurm_job_id == "55555"
            assert reused.relay_endpoint == RELAY_ENDPOINT
            assert reused.container_endpoint == CONTAINER_ENDPOINT
            assert reused.owner_client_id == "A"
            assert reused.generation > first_generation
            assert reused.charged is True
            assert len(restarted.gw.job_store.scan()) == 1
            assert restarted.helper.submission_requests == 0
            assert _target_used(restarted) == 1

            denied = await client2.post(
                "/v1/targets/rosi/refresh",
                headers=auth("tok-a"),
                json={},
            )
            assert denied.status == 403, await denied.text()
            denied_body = await denied.json()
            assert denied_body["code"] == "operation_denied"
            assert "route is operator-managed" in denied_body["message"]
            absent = await client2.post(
                "/v1/targets/absent/refresh",
                headers=auth("tok-a"),
                json={},
            )
            assert absent.status == 404
            absent_body = await absent.json()
            assert absent_body["code"] == "not_found"

            before_admin_generation = reused.generation
            refreshed = await client2.post(
                "/v1/targets/rosi/refresh",
                headers=auth("tok-admin"),
                json={},
            )
            assert refreshed.status == 200, await refreshed.text()
            refreshed_body = await refreshed.json()
            assert refreshed_body["state"] == "connected"
            after = restarted.gw.job_store.load_record(job_id)
            assert after.state == jobs.READY
            assert after.slurm_job_id == "55555"
            assert after.relay_endpoint == RELAY_ENDPOINT
            assert after.container_endpoint == CONTAINER_ENDPOINT
            assert after.owner_client_id == "A"
            assert after.generation > before_admin_generation
            assert after.charged is True
            assert len(restarted.gw.job_store.scan()) == 1
            assert restarted.helper.submission_requests == 0
            assert _target_used(restarted) == 1
        finally:
            await client2.close()
    finally:
        await restarted.gw.stop()
        await restarted.harness.close()
