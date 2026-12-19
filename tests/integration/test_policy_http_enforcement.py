# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""P01/P02/P04/P05 enforcement through the real HTTP gateway.

Acceptance IDs: P01, P02, P04, P05.
"""

from __future__ import annotations

import asyncio
import copy
import json
from pathlib import Path

import pytest

from compute_mcp.config import parse_config

import i1_helpers as H


async def test_p01_exact_bound_and_one_over_http_preview_sbatch_cli_mcp_costs_zero_rpc(
    tmp_path,
):
    raw = H.managed_raw(tmp_path)
    raw["clients"]["A"]["access"]["rosi"]["queues"]["full"] = {
        "environments": ["development"],
        "max-jobs": 2,
    }
    raw["targets"]["rosi"]["queues"]["full"] = {
        "partition": "gpu",
        "account": "proj",
        "qos": "normal",
        "default-environment": "development",
        "default-time": "01:00:00",
        "limits": {
            "nodes": 2,
            "gpus-per-node": 4,
            "cpus-per-node": 64,
            "mem-per-node": "64000M",
            "time": "02:00:00",
        },
        "allocation": {
            "single-node": "full",
            "multi-node": "full",
            "max-nodes": 2,
        },
        "environments": {"development": {}},
    }
    config_path = tmp_path / "config.toml"
    env = await H.open_managed(tmp_path, raw=raw, config_path=config_path)
    try:
        async with H.running_client(env.gw) as client:
            base = H.server_url(client)
            headers = H.auth(H.A_TOKEN)
            # Exact bound accepted on short (1 node, 1 GPU, 30 min).
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=headers,
                json={
                    "queue": "short",
                    "walltime": "00:30:00",
                    "overrides": {"nodes": 1, "gpus-per-node": 1},
                },
            )
            assert resp.status == 200, await resp.text()
            exact = await resp.json()
            assert exact["queue"] == "short"
            assert exact["resources"]["nodes"] == 1
            assert exact["resources"]["gpus"] == 1
            assert exact["resources"]["cpus"] == 16
            assert exact["resources"]["memory_mib"] == 16000
            assert exact["walltime_minutes"] == 30
            assert env.helper.requests == []
            assert env.gw.job_store.scan() == []

            # MCP and CLI report the same cost/plan.
            mcp = await H.mcp_call(
                base,
                H.A_TOKEN,
                "computeMCP_job_preview",
                {
                    "target": "rosi",
                    "queue": "short",
                    "walltime": "00:30:00",
                    "overrides": {"nodes": 1, "gpus-per-node": 1},
                },
            )
            assert mcp["resources"] == exact["resources"]
            assert mcp["plan_digest"] == exact["plan_digest"]
            cli = await H.run_gatewayctl(
                base,
                H.A_TOKEN,
                config_path,
                "--json",
                "target-sbatch",
                "rosi",
                "--queue",
                "short",
                "--walltime",
                "00:30:00",
                "--set",
                "nodes=1",
                "--set",
                "gpus-per-node=1",
                "--dry-run",
            )
            assert cli.returncode == 0, cli.stderr
            cli_body = json.loads(cli.stdout)
            assert cli_body["resources"] == exact["resources"]
            assert cli_body["plan_digest"] == exact["plan_digest"]

            # One-over / invalid / boolean / huge requests fail closed.
            denials = [
                {"queue": "short", "overrides": {"nodes": 2}},
                {"queue": "short", "overrides": {"gpus-per-node": 2}},
                {"queue": "short", "overrides": {"cpus-per-node": 25}},
                {"queue": "short", "overrides": {"mem-per-node": "64001M"}},
                {"queue": "short", "walltime": "00:31:00"},
                {"queue": "short", "overrides": {"nodes": True}},
                {"queue": "short", "overrides": {"nodes": 10**30}},
                {"queue": "short", "overrides": {"gpus-per-node": -1}},
                {
                    "queue": "short",
                    "overrides": {"nodes": 1, "gpus-per-node": 1, "mode": "full"},
                },
                {
                    "queue": "long",
                    "overrides": {"mode": "full", "gpus-per-node": 1},
                },
            ]
            for payload in denials:
                resp = await client.post(
                    "/v1/targets/rosi/preview", headers=headers, json=payload
                )
                assert resp.status in (400, 422, 429), (payload, resp.status, await resp.text())
            # No scheduler RPC happened on any denial.
            assert env.helper.requests == []
            # Full cost on a full queue charges the whole node shape.
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=headers,
                json={"queue": "full"},
            )
            assert resp.status == 200, await resp.text()
            full = await resp.json()
            assert full["resources"]["gpus"] == 4
            assert full["resources"]["cpus"] == 64
            assert full["resources"]["memory_mib"] == 64000
            # Denied submission never reaches the transport or job store.
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers,
                json={"queue": "short", "overrides": {"gpus-per-node": 2}},
            )
            assert resp.status in (400, 422)
            assert env.helper.submission_requests == 0
            assert env.gw.job_store.scan() == []
            assert env.helper.requests == []
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_p02_shared_create_connect_refresh_no_id_exec_pty_file_after_revocation_no_cross_queue(
    tmp_path,
):
    raw = H.managed_raw(tmp_path)
    config_path = tmp_path / "config.toml"
    env = await H.open_managed(tmp_path, raw=raw, config_path=config_path)
    try:
        async with H.running_client(env.gw) as client:
            headers_a = H.auth(H.A_TOKEN)
            # B lacks shared_create and cannot create the pinned shared job.
            resp = await client.post(
                "/v1/targets/rosi/shared", headers=H.auth(H.B_TOKEN), json={}
            )
            assert resp.status == 403
            assert (await resp.json())["code"] == "operation_denied"
            # connect/refresh never implicitly create or submit.
            resp = await client.post(
                "/v1/targets/rosi/connect", headers=headers_a, json={}
            )
            assert resp.status == 200, await resp.text()
            resp = await client.post(
                "/v1/targets/rosi/refresh",
                headers=H.auth(H.ADMIN_TOKEN),
                json={},
            )
            assert resp.status == 200, await resp.text()
            assert env.gw._active_shared_records("rosi") == []
            assert env.helper.submission_requests == 0

            # Preview of the shared plan matches the created job's pinned plan.
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=headers_a,
                json={"kind": "shared"},
            )
            assert resp.status == 200, await resp.text()
            shared_preview = await resp.json()
            assert shared_preview["queue"] == "short"
            resp = await client.post(
                "/v1/targets/rosi/shared", headers=headers_a, json={}
            )
            assert resp.status == 200, await resp.text()
            shared_body = await resp.json()
            shared_id = shared_body["job_id"]
            assert shared_body["job"]["kind"] == "shared"
            assert shared_body["job"]["queue"] == "short"
            assert env.helper.submission_requests == 1
            submit_req = [
                r for r in env.helper.requests if r.get("op") == "SUBMIT"
            ][-1]
            assert submit_req["plan_digest"] == shared_preview["plan_digest"]
            # Reuse is stable and overrides/queue switching are rejected.
            resp = await client.post(
                "/v1/targets/rosi/shared", headers=headers_a, json={}
            )
            assert resp.status == 200
            assert (await resp.json())["job_id"] == shared_id
            assert env.helper.submission_requests == 1
            resp = await client.post(
                "/v1/targets/rosi/shared",
                headers=headers_a,
                json={"set": {"nodes": 2}},
            )
            assert resp.status == 400
            resp = await client.post(
                "/v1/targets/rosi/shared",
                headers=headers_a,
                json={"root_mode": "clean"},
            )
            assert resp.status == 400
            # C (long only) cannot discover the shared short job via any path.
            for method, path, body in (
                ("GET", f"/v1/jobs/{shared_id}", None),
                ("POST", "/v1/exec", {"target": "rosi", "command": "true"}),
                ("POST", "/v1/sessions", {"target": "rosi"}),
                ("GET", "/v1/files/list?target=rosi&path=/", None),
            ):
                if method == "GET":
                    resp = await client.get(path, headers=H.auth(H.C_TOKEN))
                else:
                    resp = await client.post(
                        path, headers=H.auth(H.C_TOKEN), json=body
                    )
                assert resp.status == 404, (path, resp.status, await resp.text())
            resp = await client.get("/v1/jobs", headers=H.auth(H.C_TOKEN))
            assert (await resp.json())["jobs"] == []

            # Revoke A's grants: new use is denied, cached info not served,
            # while operator cleanup/cancel still works.
            revoked = copy.deepcopy(raw)
            revoked["clients"]["A"]["access"]["rosi"].pop("queues", None)
            revoked["clients"]["A"]["access"]["rosi"].pop("shared-create", None)
            await env.gw.apply_config(parse_config(revoked))
            for method, path, body in (
                ("GET", f"/v1/jobs/{shared_id}", None),
                ("POST", "/v1/exec", {"target": "rosi", "command": "true"}),
                ("POST", "/v1/sessions", {"target": "rosi"}),
                ("GET", "/v1/files/list?target=rosi&path=/", None),
            ):
                if method == "GET":
                    resp = await client.get(path, headers=headers_a)
                else:
                    resp = await client.post(path, headers=headers_a, json=body)
                assert resp.status == 404, (path, resp.status, await resp.text())
            resp = await client.post(
                f"/v1/jobs/{shared_id}/cancel", headers=H.auth(H.ADMIN_TOKEN)
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["state"] == "stopping"
            assert env.helper.submission_requests == 1
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_p04_direct_http_bypass_raw_nested_conflicting_unknown_zero_launcher_calls(
    tmp_path,
):
    raw = H.managed_raw(tmp_path)
    config_path = H.write_config(tmp_path / "config.toml", raw)
    env = await H.open_managed(tmp_path, raw=raw, config_path=config_path)
    try:
        async with H.running_client(env.gw) as client:
            base = H.server_url(client)
            headers = H.auth(H.A_TOKEN)
            cases = [
                ("/v1/targets/rosi/preview", {"parameters": {"wrap": "true"}}),
                ("/v1/targets/rosi/preview", {"sbatch_script": "#!/bin/sh"}),
                ("/v1/targets/rosi/preview", {"queue": "short", "unknown": 1}),
                (
                    "/v1/targets/rosi/sbatch",
                    {"parameters": {"wrap": "true"}, "request_id": "p04"},
                ),
                (
                    "/v1/targets/rosi/sbatch",
                    {"parameters": {"sbatch_script": "#!/bin/sh"}},
                ),
                (
                    "/v1/targets/rosi/sbatch",
                    {"parameters": {"set": {"nodes": 1}, "extra": 1}},
                ),
                ("/v1/targets/rosi/sbatch", {"set": {"nodes": True}}),
                ("/v1/targets/rosi/sbatch", {"set": {"nodes": {"nested": 1}}}),
                ("/v1/targets/rosi/sbatch", {"set": {}, "overrides": {}}),
                ("/v1/targets/rosi/sbatch", {"overrides": {"account": "proj"}}),
                ("/v1/targets/rosi/sbatch", {"overrides": {"partition": "cpu"}}),
                ("/v1/targets/rosi/sbatch", {"sbatch_script": "#!/bin/sh"}),
                ("/v1/targets/rosi/sbatch", {"unknown": 1}),
                ("/v1/targets/rosi/shared", {"set": {"nodes": 2}}),
                ("/v1/targets/rosi/shared", {"root_mode": "clean"}),
                ("/v1/targets/rosi/shared", {"factor": "x"}),
                ("/v1/targets/rosi/slurm", {"operation": "raw_exec"}),
                (
                    "/v1/targets/rosi/slurm",
                    {"operation": "partitions", "queue": "short", "job_id": "x"},
                ),
                (
                    "/v1/targets/rosi/slurm",
                    {"operation": "partitions", "queue": "short", "unknown": 1},
                ),
                (
                    "/v1/targets/rosi/drafts",
                    {"partition": "gpu-long", "name": "bad name", "unknown": 1},
                ),
                (
                    "/v1/targets/rosi/sbatch-test",
                    {"queue": "short", "draft_id": "x", "revision": 1},
                ),
                ("/v1/targets/rosi/sbatch-test", {"queue": "short", "unknown": 1}),
                ("/v1/targets/rosi/sbatch-test", {}),
            ]
            for path, payload in cases:
                resp = await client.post(path, headers=headers, json=payload)
                assert resp.status == 400, (path, payload, resp.status, await resp.text())
                body = await resp.json()
                assert body["code"] == "invalid_request", (path, payload, body)
            # Duplicate JSON keys rejected.
            for path in (
                "/v1/targets/rosi/preview",
                "/v1/targets/rosi/sbatch",
                "/v1/targets/rosi/slurm",
                "/v1/targets/rosi/sbatch-test",
            ):
                resp = await client.post(
                    path,
                    headers={**headers, "Content-Type": "application/json"},
                    data='{"queue":"short","queue":"short"}',
                )
                assert resp.status == 400, path
            # Non-finite number rejected.
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers={**headers, "Content-Type": "application/json"},
                data='{"queue":"short","overrides":{"nodes":NaN}}',
            )
            assert resp.status == 400
            # Oversized body rejected before parsing.
            big = json.dumps({"queue": "short", "x": "a" * 70000})
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers={**headers, "Content-Type": "application/json"},
                data=big,
            )
            assert resp.status == 413
            assert (await resp.json())["code"] == "request_too_large"
            assert env.helper.requests == []
            assert env.helper.submission_requests == 0
            assert env.gw.job_store.scan() == []

            # Same denial code at MCP and CLI; zero launcher calls.
            err = await H.mcp_call_error(
                base,
                H.A_TOKEN,
                "computeMCP_job_test",
                {"target": "rosi", "queue": "short", "draft_id": "x", "revision": 1},
            )
            payload = H.parse_structured_stderr(str(err))
            assert payload["code"] == "invalid_request"
            cli = await H.run_gatewayctl(
                base,
                H.A_TOKEN,
                config_path,
                "target-sbatch-test",
                "rosi",
                "--queue",
                "short",
                "--draft-id",
                "x",
                "--revision",
                "1",
            )
            assert cli.returncode == 2
            assert H.parse_structured_stderr(cli.stderr)["code"] == "invalid_request"
            assert env.helper.requests == []
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_p05_policy_change_preview_dispatch_pending_test_replay_draft_export_stale_rejected(
    tmp_path,
):
    raw = H.managed_raw(tmp_path)
    config_path = tmp_path / "config.toml"
    env = await H.open_managed(tmp_path, raw=raw, config_path=config_path)
    try:
        async with H.running_client(env.gw) as client:
            base = H.server_url(client)
            headers_a = H.auth(H.A_TOKEN)
            # Preview under old policy.
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=headers_a,
                json={"queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            old_preview = await resp.json()
            # Change policy during dispatch (hook before admission).
            changed = copy.deepcopy(raw)
            changed["targets"]["rosi"]["slurm"]["default-queue"] = "long"
            fired = {"done": False}
            original_reconcile = env.gw.jobs.ensure_reconciled

            async def hooked_reconcile():
                if not fired["done"]:
                    fired["done"] = True
                    await env.gw.apply_config(parse_config(changed))
                return await original_reconcile()

            env.gw.jobs.ensure_reconciled = hooked_reconcile
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers_a,
                json={"queue": "short", "request_id": "p05-dispatch"},
            )
            env.gw.jobs.ensure_reconciled = original_reconcile
            assert resp.status == 409, await resp.text()
            body = await resp.json()
            assert body["code"] == "stale_policy"
            assert env.helper.submission_requests == 0
            assert all(not r.charged for r in env.gw.job_store.scan())
            # Old preview digest no longer matches the current policy plan.
            resp = await client.post(
                "/v1/targets/rosi/preview",
                headers=headers_a,
                json={"queue": "short"},
            )
            assert resp.status == 200
            new_preview = await resp.json()
            assert new_preview["plan_digest"] != old_preview["plan_digest"]
            assert new_preview["policy_revision"] != old_preview["policy_revision"]

            # A later submission under the new policy dispatches exactly once.
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers_a,
                json={"queue": "short", "request_id": "p05-dispatch-2"},
            )
            assert resp.status == 200, await resp.text()
            job = await resp.json()
            assert env.helper.submission_requests == 1

            # Policy change during a pending scheduler test -> stale result.
            started = asyncio.Event()
            release = asyncio.Event()
            original_test_plan = env.transport.test_plan

            async def slow_test_plan(*args, **kwargs):
                started.set()
                await release.wait()
                return await original_test_plan(*args, **kwargs)

            env.transport.test_plan = slow_test_plan
            test_task = asyncio.create_task(
                client.post(
                    "/v1/targets/rosi/sbatch-test",
                    headers=headers_a,
                    json={"queue": "short"},
                )
            )
            await asyncio.wait_for(started.wait(), 5.0)
            changed2 = copy.deepcopy(changed)
            changed2["resource_pools"]["rosi-pool"]["max-tests-per-minute"] = 3
            await env.gw.apply_config(parse_config(changed2))
            release.set()
            resp = await test_task
            env.transport.test_plan = original_test_plan
            assert resp.status == 409, await resp.text()
            assert (await resp.json())["code"] == "stale_policy"
            assert env.helper.submission_requests == 1

            # Draft created before a policy reload cannot be exported under
            # the stale policy revision.
            resp = await client.post(
                "/v1/targets/rosi/drafts",
                headers=headers_a,
                json={
                    "partition": "gpu-long",
                    "name": "rosi-long",
                    "overrides": {"gpus-per-node": 2},
                    "walltime": "00:10:00",
                    "association": {"account": "proj-a", "qos": "normal"},
                },
            )
            assert resp.status == 200, await resp.text()
            draft = await resp.json()
            changed3 = copy.deepcopy(changed2)
            changed3["resource_pools"]["rosi-pool"]["max-tests-per-minute"] = 2
            await env.gw.apply_config(parse_config(changed3))
            resp = await client.post(
                f"/v1/targets/rosi/drafts/{draft['draft_id']}/export",
                headers=H.auth(H.ADMIN_TOKEN),
                json={"revision": 1},
            )
            assert resp.status == 409
            assert (await resp.json())["code"] == "stale_policy"

            # Cached inspection is invalidated when access is revoked.
            await env.gw.apply_config(parse_config(H.managed_raw(tmp_path)))
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_a,
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            calls = len(env.helper.requests)
            revoked = H.managed_raw(tmp_path)
            revoked["clients"]["A"]["access"]["rosi"]["shared-create"] = False
            revoked["clients"]["A"]["access"]["rosi"]["queues"] = {
                "long": {
                    "environments": ["development"],
                    "max-jobs": 2,
                    "test": True,
                    "associations": True,
                }
            }
            await env.gw.apply_config(parse_config(revoked))
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_a,
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status in (403, 404)
            assert len(env.helper.requests) == calls

            # Replay after default change returns the original job (never
            # relabeled or resubmitted).
            await env.gw.apply_config(parse_config(H.managed_raw(tmp_path)))
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers_a,
                json={"request_id": "p05-replay", "overrides": {"gpus-per-node": 1}},
            )
            assert resp.status == 200, await resp.text()
            original = await resp.json()
            changed_default = H.managed_raw(tmp_path)
            changed_default["targets"]["rosi"]["slurm"]["default-queue"] = "long"
            await env.gw.apply_config(parse_config(changed_default))
            before = env.helper.submission_requests
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers_a,
                json={"request_id": "p05-replay", "overrides": {"gpus-per-node": 1}},
            )
            assert resp.status == 200, await resp.text()
            replay = await resp.json()
            assert replay["job_id"] == original["job_id"]
            assert replay["queue"] == "short"
            assert env.helper.submission_requests == before
    finally:
        await env.gw.stop()
        await env.harness.close()
