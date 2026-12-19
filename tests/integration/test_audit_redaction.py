# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""E03 structured audit records and client-facing redaction through the gateway.

Acceptance ID: E03.
"""

from __future__ import annotations

import json
import logging

import i1_helpers as H


def _audit_records(caplog):
    found = {}
    for record in caplog.records:
        message = record.getMessage()
        if message.startswith("slurm_audit "):
            payload = json.loads(message[len("slurm_audit ") :])
            found[payload["correlation_id"]] = payload
    return found


async def test_e03_audit_success_rejection_timeout_malformed_rate_limit_no_secrets_scripts_raw_output_foreign_ids(
    tmp_path, monkeypatch, fake_clock, caplog
):
    monkeypatch.setattr("time.time", fake_clock.now)
    raw = H.managed_raw(tmp_path)
    raw["resource_pools"]["rosi-pool"]["max-inspections-per-minute"] = 1
    raw["resource_pools"]["rosi-pool"]["max-tests-per-minute"] = 20
    for queue in raw["targets"]["rosi"]["queues"].values():
        test_policy = queue.get("test")
        if isinstance(test_policy, dict):
            test_policy["min-interval-seconds"] = 0
    config_path = tmp_path / "config.toml"
    env = await H.open_managed(tmp_path, raw=raw, config_path=config_path)
    caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
    client_texts: list[str] = []
    cids: list[str] = []
    try:
        async with H.running_client(env.gw) as client:
            base = H.server_url(client)
            headers_a = H.auth(H.A_TOKEN)

            def remember(resp, text):
                cid = resp.headers.get("X-Correlation-ID")
                assert cid
                cids.append(cid)
                client_texts.append(text)
                return cid

            # An A-owned job gives us a real ID that must not leak to B.
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers_a,
                json={"queue": "short", "request_id": "e03-a-job"},
            )
            assert resp.status == 200, await resp.text()
            job_a = await resp.json()
            remember(resp, await resp.text())

            # Success: preview is pure and audited with correlation ID.
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=headers_a,
                json={"queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            remember(resp, await resp.text())
            # Success inspection then pool-aggregate rate-limit denial.
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_a,
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            remember(resp, await resp.text())
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_a,
                json={"operation": "partitions", "queue": "long"},
            )
            assert resp.status == 429, await resp.text()
            assert int(resp.headers["Retry-After"]) >= 1
            remember(resp, await resp.text())
            # Rejection: B cannot select long or see A's job.
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=H.auth(H.B_TOKEN),
                json={"queue": "long", "request_id": "e03-b-job"},
            )
            assert resp.status == 404, await resp.text()
            b_denied_cid = remember(resp, await resp.text())
            resp = await client.get(
                f"/v1/jobs/{job_a['job_id']}", headers=H.auth(H.B_TOKEN)
            )
            assert resp.status == 404
            client_texts.append(await resp.text())
            # Malformed request (duplicate JSON keys / unknown field).
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers={**headers_a, "Content-Type": "application/json"},
                data='{"request_id":"x","request_id":"y"}',
            )
            assert resp.status == 400
            remember(resp, await resp.text())
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=headers_a,
                json={"queue": "short", "unknown_field": 1},
            )
            assert resp.status == 400
            remember(resp, await resp.text())
            # Timeout and malformed scheduler output on the TEST_ONLY path.
            env.helper.set_result("TEST_ONLY", status="timeout")
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=headers_a,
                json={"queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["status"] in (
                "inconclusive",
                "rejected",
                "unsupported",
            )
            remember(resp, await resp.text())
            env.helper.set_result("TEST_ONLY", status="malformed")
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=headers_a,
                json={"queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            remember(resp, await resp.text())
            # Scheduler rejection with a hostile-looking diagnostic marker must
            # be sanitized in both the audit log and client responses.
            env.helper.set_result(
                "TEST_ONLY",
                status="rejected",
                code="unsupported_gres",
                records=[
                    {
                        "submitted": False,
                        "test_only": True,
                        "exit_status": 1,
                        "diagnostics": [
                            "SECRET_RAW_MARKER gpu:a100:2 tok-a #!/bin/sh --wrap"
                        ],
                    }
                ],
            )
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=headers_a,
                json={"queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            rejected_text = await resp.text()
            remember(resp, rejected_text)
            assert "SECRET_RAW_MARKER" not in rejected_text
            assert "tok-a" not in rejected_text

            # MCP and CLI structured errors never echo credentials or raw
            # scheduler text.
            err = await H.mcp_call_error(
                base,
                H.B_TOKEN,
                "computeMCP_job_start",
                {"target": "rosi", "kind": "private", "queue": "long"},
            )
            err_text = str(err)
            client_texts.append(err_text)
            assert H.B_TOKEN not in err_text
            assert "SECRET_RAW_MARKER" not in err_text
            cli = await H.run_gatewayctl(
                base,
                H.A_TOKEN,
                config_path,
                "--json",
                "slurm-inspect",
                "rosi",
                "partitions",
                "--queue",
                "short",
            )
            # May be rate-limited, but the output must never leak the token or
            # raw scheduler output.
            client_texts.extend([cli.stdout, cli.stderr])
            assert H.A_TOKEN not in cli.stdout + cli.stderr
            assert "SECRET_RAW_MARKER" not in cli.stdout + cli.stderr
            assert "#!/bin/sh" not in cli.stdout + cli.stderr

            # Parse structured audit records and verify required fields.
            audited = _audit_records(caplog)
            for cid in cids:
                assert cid in audited, cid
            outcomes = {audited[cid]["outcome"] for cid in cids}
            assert "success" in outcomes
            assert "rate_limited" in outcomes
            assert "rejected" in outcomes
            assert "malformed" in outcomes
            assert "timeout" in outcomes
            for cid in cids:
                payload = audited[cid]
                assert payload["event"] == "slurm_audit"
                assert payload["correlation_id"] == cid
                assert payload["principal"] in ("A", "B", None)
                assert payload["operation"] in (
                    "preview",
                    "slurm",
                    "sbatch",
                    "sbatch-test",
                    "diagnose",
                )
                assert isinstance(payload.get("http_status"), int)
            # Denied operation audit has no A job id/metadata.
            b_record = audited[b_denied_cid]
            assert "job_id" not in b_record
            assert job_a["job_id"] not in json.dumps(b_record)
            # Global log and client-facing outputs contain no secrets, full
            # scripts, or raw scheduler markers.
            combined = caplog.text + "\n" + "\n".join(client_texts)
            for token in (H.A_TOKEN, H.B_TOKEN, H.C_TOKEN, H.ADMIN_TOKEN):
                assert token not in combined
            for marker in (
                "SECRET_RAW_MARKER",
                "#!/bin/sh",
                "--wrap=",
                "SBATCH_OPTIONS",
                "BASH_ENV",
                "/tmp/evil",
            ):
                assert marker not in combined
            # Allowed operations reveal no unrelated principal IDs.
            assert env.helper.submission_requests == 1
            assert env.helper.real_submissions == 1
    finally:
        await env.gw.stop()
        await env.harness.close()
