# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""End-to-end managed lifecycle on real Gateway HTTP with direct/mux harness.

Acceptance IDs: T02, T03, D04.
"""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "integration"))
import i1_helpers as H
from compute_mcp import jobs as jobcore


@pytest.mark.parametrize("mode", ["direct", "mux"])
async def test_t02_direct_and_maxsessions1_mux_managed_lifecycle_live_pty_disconnect(
    tmp_path, mode
):
    env = await H.open_managed(tmp_path, mode=mode, max_sessions=1)
    try:
        async with H.running_client(env.gw) as client:
            headers = H.auth(H.A_TOKEN)
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers,
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200 and not (await resp.json())["unavailable"]
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=headers,
                json={"queue": "short"},
            )
            assert resp.status == 200 and (await resp.json())["status"] == "passed"
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": f"e2e-{mode}"},
            )
            assert resp.status == 200, await resp.text()
            job = await resp.json()
            job_id = job["job_id"]
            record = env.gw.job_store.load_record(job_id)
            assert record.has_managed_binding is True
            assert record.settings_path.endswith(
                f"/rosi/state/jobs/{job_id}/srun-rosi.settings"
            )
            assert (
                f"--job-name={jobcore.managed_job_name(job_id)}"
                in record.rendered_sbatch_argv
            )
            # Observe RUNNING so the typed poll attaches and publishes
            # readiness through the same direct/mux session.
            env.helper.set_result(
                "OBSERVE",
                status="ok",
                code="ok",
                records=[
                    H.managed_binding_row(
                        record,
                        scheduler_id=record.slurm_job_id,
                        state="RUNNING",
                        partition=record.partition,
                    )
                ],
            )
            await env.gw.poll_jobs_once()
            ready = env.gw.job_store.load_record(job_id)
            assert ready.state == "ready"
            assert ready.charged is True
            # Additive readiness phases are exposed on the public job and keep
            # internal correlation/token material out of responses.
            status_resp = await client.get(
                f"/v1/jobs/{job_id}", headers=headers
            )
            assert status_resp.status == 200, await status_resp.text()
            public_job = await status_resp.json()
            assert public_job["state"] == "ready"
            assert public_job["scheduler_running"] is True
            assert public_job["endpoint_published"] is True
            assert public_job["authenticated_ready"] is False
            assert public_job["readiness"]["endpoint_published"] is True
            status_text = json.dumps(public_job)
            assert "correlation_token" not in status_text
            assert "scheduler_binding" not in status_text
            assert "comment" not in status_text
            # Live PTY traffic on the separate container route.
            await env.harness.open_route("container")
            pty = await env.harness.open_pty(route="container")
            await asyncio.sleep(0)
            await pty.write("echo ok\n")
            assert await pty.read() == b"echo ok\n"
            await pty.close()
            await env.harness.disconnect("container")
            resp = await client.post(
                f"/v1/jobs/{job['job_id']}/cancel", headers=headers
            )
            assert resp.status == 200 and (await resp.json())["state"] == "stopping"
            ops = [cmd.command for cmd in env.harness.commands]
            assert ops[:3] == ["INSPECT", "TEST_ONLY", "SUBMIT"]
            assert "OBSERVE" in ops
            assert "ATTACH" in ops
            assert ops[-2:] == ["CANCEL", "DETACH"]
            await env.harness.disconnect("rosi")
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers,
                json={"operation": "partitions", "queue": "long"},
            )
            assert resp.status == 200
            assert (await resp.json())["unavailable"] is True
            assert env.helper.real_submissions == 1
            assert env.helper.submission_requests == 1
            assert env.harness.second_session_detected is False
            assert env.harness.leaked_streams == 0
            assert env.harness.leaked_processes == 0
            assert env.harness.duplicate_frames == 0
            assert env.harness.violations == []
            env.harness.assert_clean()
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_t03_old_helper_v2_new_ops_unsupported_legacy_pty_never_submit(
    tmp_path,
):
    env = await H.open_managed(
        tmp_path, mode="mux", helper_protocol=2, max_sessions=1
    )
    try:
        async with H.running_client(env.gw) as client:
            headers = H.auth(H.A_TOKEN)
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers,
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200 and (await resp.json())["unavailable"] is True
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=headers,
                json={"queue": "short"},
            )
            assert resp.status == 200
            assert (await resp.json())["status"] == "unsupported"
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "request_id": "e2e-old"},
            )
            assert resp.status in (409, 502, 503)
            assert env.helper.requests == []
            assert env.helper.real_submissions == 0
            # Legacy PTY remains available; no second session on login.
            await env.harness.open_route("container")
            pty = await env.harness.open_pty(route="container")
            await pty.write("legacy\n")
            assert await pty.read() == b"legacy\n"
            await pty.close()
            await env.harness.disconnect("container")
            assert env.harness.second_session_detected is False
            assert env.harness.leaked_streams == 0
            assert env.harness.leaked_processes == 0
            assert env.harness.violations == []
    finally:
        await env.gw.stop()
        await env.harness.close()
