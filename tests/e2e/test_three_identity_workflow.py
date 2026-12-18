# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""E01 full three-identity workflow across operator CLI/HTTP/MCP.

Acceptance IDs: E01, P02, P03.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "integration"))
import i1_helpers as H


async def test_e01_operator_a_b_enrollment_draft_test_approval_submit_once_b_isolation(
    tmp_path, monkeypatch, fake_clock
):
    monkeypatch.setattr("time.time", fake_clock.now)
    raw = H.managed_raw(tmp_path)
    raw["clients"] = {"admin": raw["clients"]["admin"]}
    raw["server"] = {"allow_enrollment": True}
    config_path = tmp_path / "config.toml"
    env = await H.open_managed(tmp_path, raw=raw, config_path=config_path)
    try:
        async with H.running_client(env.gw) as client:
            base = H.server_url(client)
            admin_headers = H.auth(H.ADMIN_TOKEN)
            # --- A enrollment: operator approves short + discovery/test gpu-long
            resp = await client.post(
                "/v1/enroll",
                json={"client_id": "agentA", "targets": ["rosi"], "label": "A"},
            )
            assert resp.status == 200, await resp.text()
            enroll_a = await resp.json()
            rid_a, secret_a = enroll_a["request_id"], enroll_a["poll_secret"]
            cli = await H.run_gatewayctl(
                base,
                H.ADMIN_TOKEN,
                config_path,
                "approve",
                rid_a,
                "--access-target",
                "rosi=max-jobs=2",
                "--access-environment",
                "rosi:short:development",
                "--access-queue-test",
                "rosi:gpu-long=true",
            )
            assert cli.returncode == 0, cli.stderr
            resp = await client.get(
                f"/v1/enroll/{rid_a}", headers={"X-Enroll-Secret": secret_a}
            )
            token_a = (await resp.json())["token"]
            headers_a = H.auth(token_a)
            resp = await client.get(
                "/v1/targets/rosi/slurm-capabilities", headers=headers_a
            )
            assert resp.status == 200, await resp.text()
            caps_a = await resp.json()
            assert "short" in caps_a["queue_profiles"]
            assert "long" not in caps_a["queue_profiles"]

            # --- A discovers/tests long through MCP without a live grant.
            draft = await H.mcp_call(
                base,
                token_a,
                "computeMCP_target_draft",
                {
                    "source_target": "rosi",
                    "partition": "gpu-long",
                    "name": "rosi-long",
                    "overrides": {"gpus-per-node": 2},
                    "walltime": "00:10:00",
                    "association": {"account": "proj-a", "qos": "normal"},
                },
            )
            assert draft["draft_id"]
            tested = await H.mcp_call(
                base,
                token_a,
                "computeMCP_job_test",
                {
                    "target": "rosi",
                    "draft_id": draft["draft_id"],
                    "revision": 1,
                },
            )
            assert tested["status"] == "passed"
            assert tested["submitted"] is False
            assert env.helper.submission_requests == 0
            assert env.helper.real_submissions == 0
            assert env.gw.job_store.scan() == []
            # Before operator approval A has no live long grant.
            denied = await H.mcp_call_error(
                base,
                token_a,
                "computeMCP_job_start",
                {
                    "target": "rosi",
                    "kind": "private",
                    "queue": "long",
                    "overrides": {"gpus-per-node": 2},
                    "request_id": "e01-long",
                },
            )
            denied_payload = H.parse_structured_stderr(str(denied))
            assert denied_payload["code"] == "not_found"
            assert env.helper.submission_requests == 0
            assert env.gw.job_store.scan() == []

            # --- Operator separately grants long via an ACL edit + CLI reload.
            config_path.write_text(
                config_path.read_text(encoding="utf-8")
                + "\n[clients.agentA.access.rosi.queues.long]\n"
                + 'environments = ["development"]\n'
                + "max-jobs = 2\n",
                encoding="utf-8",
            )
            reload = await H.run_gatewayctl(
                base, H.ADMIN_TOKEN, config_path, "reload"
            )
            assert reload.returncode == 0, reload.stderr
            resp = await client.get(
                "/v1/targets/rosi/slurm-capabilities", headers=headers_a
            )
            caps_a2 = await resp.json()
            assert "long" in caps_a2["queue_profiles"]

            # A submits exactly once after approval.
            started = await H.mcp_call(
                base,
                token_a,
                "computeMCP_job_start",
                {
                    "target": "rosi",
                    "kind": "private",
                    "queue": "long",
                    "overrides": {"gpus-per-node": 2},
                    "request_id": "e01-long",
                },
            )
            assert started["state"] == "pending"
            assert started["queue"] == "long"
            job_a_id = started["job_id"]
            assert env.helper.submission_requests == 1
            assert env.helper.real_submissions == 1
            assert len(env.gw.job_store.scan()) == 1

            # --- B enrollment via HTTP: restricted to short only.
            resp = await client.post(
                "/v1/enroll",
                json={"client_id": "agentB", "targets": ["rosi"], "label": "B"},
            )
            assert resp.status == 200, await resp.text()
            enroll_b = await resp.json()
            rid_b, secret_b = enroll_b["request_id"], enroll_b["poll_secret"]
            resp = await client.post(
                f"/v1/enroll-requests/{rid_b}/approve",
                headers=admin_headers,
                json={
                    "access": {
                        "rosi": {
                            "max-jobs": 1,
                            "queues": {
                                "short": {
                                    "environments": ["development"],
                                    "max-jobs": 1,
                                }
                            },
                        }
                    }
                },
            )
            assert resp.status == 200, await resp.text()
            resp = await client.get(
                f"/v1/enroll/{rid_b}", headers={"X-Enroll-Secret": secret_b}
            )
            token_b = (await resp.json())["token"]
            headers_b = H.auth(token_b)

            # B cannot see/list/cancel/diagnose A's private long job.
            resp = await client.get("/v1/jobs", headers=headers_b)
            assert (await resp.json())["jobs"] == []
            resp = await client.get(
                f"/v1/jobs/{job_a_id}", headers=headers_b
            )
            assert resp.status == 404
            resp = await client.post(
                f"/v1/jobs/{job_a_id}/cancel", headers=headers_b
            )
            assert resp.status == 404
            resp = await client.post(
                f"/v1/jobs/{job_a_id}/diagnose", headers=headers_b, json={}
            )
            assert resp.status == 404
            # CLI and MCP show the same isolation.
            cli_jobs = await H.run_gatewayctl(
                base, token_b, config_path, "job-list", "--target", "rosi"
            )
            assert cli_jobs.returncode == 0, cli_jobs.stderr
            assert job_a_id not in cli_jobs.stdout
            mcp_status = await H.mcp_call_error(
                base, token_b, "computeMCP_job_status", {"job_id": job_a_id}
            )
            mcp_unknown = await H.mcp_call_error(
                base,
                token_b,
                "computeMCP_job_status",
                {"job_id": "job-" + "0" * 32},
            )
            assert str(mcp_status) == str(mcp_unknown)
            assert job_a_id not in str(mcp_status)
            # B cannot select long, read A's draft, or see A's cache.
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers_b,
                json={"queue": "long", "request_id": "e01-b-long"},
            )
            assert resp.status == 404
            resp = await client.get(
                f"/v1/targets/rosi/drafts/{draft['draft_id']}",
                headers=headers_b,
            )
            assert resp.status == 404
            resp = await client.get(
                "/v1/targets/rosi/slurm-capabilities", headers=headers_b
            )
            caps_b = await resp.json()
            assert caps_b["queue_profiles"] == {"short": caps_b["queue_profiles"]["short"]}
            assert env.helper.submission_requests == 1
            assert env.helper.real_submissions == 1
            assert token_a not in str(mcp_status)
    finally:
        await env.gw.stop()
        await env.harness.close()
