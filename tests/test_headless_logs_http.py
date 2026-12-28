# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""HTTP-level coverage for headless forwarding logs and shared preview metadata."""

from __future__ import annotations

import dataclasses
import json
import logging

from types import SimpleNamespace

import pytest

from compute_mcp import jobs as jobcore
from compute_mcp.gateway import _public_job
from test_gateway_v2 import (
    FakeTransport,
    _legacy_unprofiled_gateway,
    auth,
    http_client,
    open_gateway,
    shared_raw,
)


class _LogsTransport(FakeTransport):
    def __init__(self) -> None:
        super().__init__()
        self.workspace_capable = True
        self.logs_calls: list[object] = []

    def capabilities(self, target=None) -> dict[str, object]:
        caps = super().capabilities(target)
        caps["headless_jobs_v1"] = self.workspace_capable
        caps["target_workspace_v1"] = self.workspace_capable
        caps["job_artifacts_v1"] = self.workspace_capable
        return caps

    async def lifecycle(self, target, request, *, timeout=None):
        self.logs_calls.append(request)
        if getattr(request, "include_logs", False):
            log_offset = getattr(request, "log_offset", None)
            if log_offset is not None:
                limit = getattr(request, "log_limit", None) or 32768
                stdout = b"hello\n"
                stderr = b"warn\n"
                stdout_next = log_offset + (len(stdout) if log_offset == 0 else 0)
                stderr_next = log_offset + (len(stderr) if log_offset == 0 else 0)
                return SimpleNamespace(
                    status="ok",
                    code="ok",
                    parser_version="computemcp-slurm-logs-v1",
                    records=[
                        {
                            "managed_job_id": request.managed_job_id,
                            "scheduler_id": request.scheduler_id,
                            "paging": True,
                            "log_offset": log_offset,
                            "log_limit": limit,
                            "stdout": stdout.decode() if log_offset == 0 else "",
                            "stderr": stderr.decode() if log_offset == 0 else "",
                            "stdout_present": True,
                            "stderr_present": True,
                            "stdout_offset": log_offset,
                            "stderr_offset": log_offset,
                            "stdout_next_offset": stdout_next,
                            "stderr_next_offset": stderr_next,
                            "stdout_size": len(stdout),
                            "stderr_size": len(stderr),
                            "stdout_eof": stdout_next >= len(stdout),
                            "stderr_eof": stderr_next >= len(stderr),
                            "stdout_complete": stdout_next >= len(stdout),
                            "stderr_complete": stderr_next >= len(stderr),
                            "stdout_truncated": False,
                            "stderr_truncated": False,
                            "result": {
                                "version": 1,
                                "job_id": request.managed_job_id,
                                "slurm_job_id": request.scheduler_id,
                                "exit_code": 0,
                                "state": "completed",
                                "finished_at": 1.0,
                            },
                        }
                    ],
                )
            return SimpleNamespace(
                status="ok",
                code="ok",
                records=[
                    {
                        "stdout": "hello\n",
                        "stderr": "warn\n",
                        "stdout_present": True,
                        "stderr_present": True,
                        "stdout_truncated": False,
                        "stderr_truncated": False,
                        "result": {
                            "version": 1,
                            "job_id": request.managed_job_id,
                            "slurm_job_id": request.scheduler_id,
                            "exit_code": 0,
                            "state": "completed",
                            "finished_at": 1.0,
                        },
                    }
                ],
            )
        return SimpleNamespace(status="ok", code="ok", records=())


async def _gateway(tmp_path):
    transport = _LogsTransport()
    raw = shared_raw()
    raw["clients"]["admin"] = {
        "token": "tok-admin",
        "admin": True,
        "access": {},
    }
    env = await open_gateway(tmp_path, raw=raw, transport=transport)
    assert "rosi" in env.cfg.clients["admin"].slurm_policy.access
    client = await http_client(env.gw, env.gw.create_app())
    return env, transport, client


@pytest.mark.asyncio
async def test_http_job_logs_authorization_non_headless_and_pending(tmp_path):
    env, transport, client = await _gateway(tmp_path)
    try:
        legacy = jobcore.JobRecord(
            job_id=jobcore.new_job_id(),
            request_id="logs-legacy",
            owner_client_id="alpaka",
            target="rosi",
            kind="private",
            schema_version=3,
            queue="q-v100",
            environment="development",
            state=jobcore.PENDING,
        )
        env.gw._ensure_jobs().store.save_record(legacy)
        url = f"/v1/jobs/{legacy.job_id}/logs"

        owner = await client.get(url, headers=auth("tok-alpaka"))
        assert owner.status == 400, await owner.text()
        assert (await owner.json())["code"] == "invalid_request"

        foreign = await client.get(url, headers=auth("tok-restricted"))
        assert foreign.status == 404, await foreign.text()

        admin = await client.get(url, headers=auth("tok-admin"))
        assert admin.status == 400, await admin.text()
        assert (await admin.json())["code"] == "invalid_request"

        pending = jobcore.JobRecord(
            job_id=jobcore.new_job_id(),
            request_id="logs-pending",
            owner_client_id="alpaka",
            target="rosi",
            kind="private",
            schema_version=5,
            queue="q-v100",
            environment="development",
            state=jobcore.PENDING,
            run_mode="headless",
            run_command=("/bin/true",),
        )
        env.gw._ensure_jobs().store.save_record(pending)
        pending_url = f"/v1/jobs/{pending.job_id}/logs"

        admin_headless = await client.get(
            pending_url, headers=auth("tok-admin")
        )
        assert admin_headless.status == 404, await admin_headless.text()
        assert (await admin_headless.json())["code"] == "not_found"

        invalid = await client.get(
            pending_url + "?stream=bogus", headers=auth("tok-alpaka")
        )
        assert invalid.status == 400, await invalid.text()
        invalid_body = await invalid.json()
        assert invalid_body["code"] == "invalid_request"
        assert invalid_body["message"] == (
            "stream must be 'both', 'stdout' or 'stderr'"
        )

        response = await client.get(
            pending_url, headers=auth("tok-alpaka")
        )
        assert response.status == 200, await response.text()
        payload = await response.json()
        assert payload["available"] is False
        assert payload["code"] == "job_not_started"
        assert payload["stdout"] == ""
        assert transport.logs_calls == []
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_http_job_logs_reads_bounded_logs_and_refuses_old_helper(tmp_path):
    env, transport, client = await _gateway(tmp_path)
    try:
        submitted = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-alpaka"),
            json={
                "queue": "q-v100",
                "environment": "development",
                "request_id": "logs-http-submit",
                "run_mode": "headless",
                "command": ["/bin/true"],
                "workspace": {"scope": "private", "mode": "rw"},
            },
        )
        assert submitted.status == 200, await submitted.text()
        job_id = (await submitted.json())["job_id"]

        logs = await client.get(
            f"/v1/jobs/{job_id}/logs", headers=auth("tok-alpaka")
        )
        assert logs.status == 200, await logs.text()
        payload = await logs.json()
        assert payload["available"] is True
        assert payload["stdout"] == "hello\n"
        assert payload["stderr"] == "warn\n"
        assert payload["result"]["exit_code"] == 0
        assert transport.logs_calls

        paged = await client.get(
            f"/v1/jobs/{job_id}/logs?offset=0&limit=64",
            headers=auth("tok-alpaka"),
        )
        assert paged.status == 200, await paged.text()
        paged_body = await paged.json()
        assert paged_body["paging"] is True
        assert paged_body["available"] is True
        assert paged_body["offset"] == 0
        assert paged_body["limit"] == 64
        assert paged_body["stdout"] == "hello\n"
        assert paged_body["stdout_next_offset"] == 6
        assert len(transport.logs_calls) == 2
        assert transport.logs_calls[-1].log_offset == 0
        assert transport.logs_calls[-1].log_limit == 64

        no_offset = await client.get(
            f"/v1/jobs/{job_id}/logs?limit=64",
            headers=auth("tok-alpaka"),
        )
        assert no_offset.status == 400, await no_offset.text()
        assert (await no_offset.json())["code"] == "invalid_request"

        bad_offset = await client.get(
            f"/v1/jobs/{job_id}/logs?offset=-1",
            headers=auth("tok-alpaka"),
        )
        assert bad_offset.status == 400, await bad_offset.text()
        assert (await bad_offset.json())["code"] == "invalid_request"

        transport.workspace_capable = False
        refused = await client.get(
            f"/v1/jobs/{job_id}/logs", headers=auth("tok-alpaka")
        )
        assert refused.status in (403, 409, 422), await refused.text()
        assert (await refused.json())["code"] == "unsupported_capability"
        refused_paged = await client.get(
            f"/v1/jobs/{job_id}/logs?offset=0",
            headers=auth("tok-alpaka"),
        )
        assert refused_paged.status == 409, await refused_paged.text()
        assert (await refused_paged.json())["code"] == "unsupported_capability"

        shared_preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"kind": "shared"},
        )
        assert shared_preview.status == 200, await shared_preview.text()
        assert "workspace" not in await shared_preview.json()

        transport.workspace_capable = True
        shared_preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"kind": "shared"},
        )
        assert shared_preview.status == 200, await shared_preview.text()
        assert (await shared_preview.json())["workspace"] == {
            "scope": "shared",
            "mode": "rw",
            "mount_path": "/computemcp/workspace",
        }
    finally:
        await client.close()
        await env.gw.stop()


def test_legacy_shared_public_job_omits_workspace_until_settings_mount():
    legacy = jobcore.JobRecord(
        job_id=jobcore.new_job_id(),
        request_id="shared-legacy",
        owner_client_id="alpaka",
        target="rosi",
        kind="shared",
        schema_version=3,
        state=jobcore.PENDING,
    )
    assert "workspace" not in _public_job(legacy)
    current = jobcore.JobRecord(
        job_id=jobcore.new_job_id(),
        request_id="shared-current",
        owner_client_id="alpaka",
        target="rosi",
        kind="shared",
        schema_version=3,
        state=jobcore.PENDING,
        settings={
            "COMPUTEMCP_WORKSPACE_DIR": "/scratch/homes/rosi/shared",
            "COMPUTEMCP_WORKSPACE_MODE": "rw",
        },
    )
    assert _public_job(current)["workspace"] == {
        "scope": "shared",
        "mode": "rw",
        "mount_path": "/computemcp/workspace",
    }


@pytest.mark.asyncio
async def test_legacy_non_managed_preview_rejects_headless_workspace_fields(tmp_path):
    gw = _legacy_unprofiled_gateway()
    gw.state_root = tmp_path / "state"
    gw.slurm_transport = FakeTransport(env_support=False)
    client = await http_client(gw, gw.create_app())
    try:
        for path, payload in (
            (
                "/v1/targets/hal/preview",
                {"run_mode": "headless", "command": ["/bin/true"]},
            ),
            (
                "/v1/targets/hal/preview",
                {"workspace": {"scope": "shared", "mode": "rw"}},
            ),
            (
                "/v1/targets/hal/sbatch",
                {"run_mode": "headless", "command": ["/bin/true"]},
            ),
            (
                "/v1/targets/hal/shared",
                {"workspace": {"scope": "shared", "mode": "rw"}},
            ),
        ):
            response = await client.post(
                path, headers=auth("tok-alpaka"), json=payload
            )
            assert response.status == 400, (path, await response.text())
            body = await response.json()
            assert body["code"] == "invalid_request"
            assert "requires a managed Slurm target" in body["message"]
    finally:
        await client.close()
        await gw.stop()


@pytest.mark.asyncio
async def test_active_legacy_shared_record_reused_without_workspace_capability(
    tmp_path, caplog
):
    env, transport, client = await _gateway(tmp_path)
    try:
        created = await client.post(
            "/v1/targets/rosi/shared",
            headers=auth("tok-alpaka"),
            json={},
        )
        assert created.status == 200, await created.text()
        job_id = (await created.json())["job_id"]
        store = env.gw._ensure_jobs().store
        record = store.load_record(job_id)
        legacy_settings = {
            key: value
            for key, value in record.settings.items()
            if key
            not in (
                "COMPUTEMCP_WORKSPACE_DIR",
                "COMPUTEMCP_WORKSPACE_MODE",
                "COMPUTEMCP_WORKSPACE_SCOPE",
            )
        }
        store.save_record(dataclasses.replace(record, settings=legacy_settings))

        transport.workspace_capable = False
        caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
        caplog.clear()
        reused = await client.post(
            "/v1/targets/rosi/shared",
            headers=auth("tok-alpaka"),
            json={},
        )
        assert reused.status == 200, await reused.text()
        assert (await reused.json())["job_id"] == job_id
        audits = [
            json.loads(record.getMessage().split(" ", 1)[1])
            for record in caplog.records
            if record.getMessage().startswith("slurm_audit ")
        ]
        assert audits
        assert "workspace" not in audits[-1]

        preview = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"kind": "shared"},
        )
        assert preview.status == 200, await preview.text()
        preview_body = await preview.json()
        assert preview_body.get("shared_reuse") == job_id
        assert "workspace" not in preview_body
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_http_exec_headless_pending_trust_returns_structured_conflict(tmp_path):
    env, transport, client = await _gateway(tmp_path)
    try:
        record = jobcore.JobRecord(
            job_id=jobcore.new_job_id(),
            request_id="exec-headless-pending-trust",
            owner_client_id="alpaka",
            target="rosi",
            kind="private",
            schema_version=5,
            queue="q-v100",
            environment="development",
            state=jobcore.STARTING,
            slurm_job_id="7001",
            plan_digest="sha256:" + "a" * 64,
            policy_revision=str(env.cfg.policy_snapshot.revision),
            run_mode="headless",
            run_command=("/bin/true",),
        )
        env.gw._ensure_jobs().store.save_record(record)
        response = await client.post(
            "/v1/exec",
            headers=auth("tok-alpaka"),
            json={
                "target": "rosi",
                "command": "true",
                "job_id": record.job_id,
            },
        )
        assert response.status == 409, await response.text()
        assert (await response.json())["code"] == "headless_no_endpoint"
    finally:
        await client.close()
        await env.gw.stop()


class _RemoteReadTransport(_LogsTransport):
    def __init__(self) -> None:
        super().__init__()
        self.deployed_calls = 0
        self.deployed_available = True

    async def deployed_capabilities(self, target=None):
        self.deployed_calls += 1
        caps = self.capabilities(target)
        if not self.deployed_available:
            caps["available"] = False
        return caps


@pytest.mark.asyncio
async def test_private_preview_avoids_remote_capability_read(tmp_path):
    transport = _RemoteReadTransport()
    env = await open_gateway(
        tmp_path, raw=shared_raw(), transport=transport, admin=True
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        response = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"queue": "q-v100", "environment": "development"},
        )
        assert response.status == 200, await response.text()
        assert transport.deployed_calls == 0
    finally:
        await client.close()
        await env.gw.stop()


@pytest.mark.asyncio
async def test_shared_preview_unknown_capability_fails_closed(tmp_path):
    transport = _RemoteReadTransport()
    transport.deployed_available = False
    env = await open_gateway(
        tmp_path, raw=shared_raw(), transport=transport, admin=True
    )
    client = await http_client(env.gw, env.gw.create_app())
    try:
        response = await client.post(
            "/v1/targets/rosi/preview",
            headers=auth("tok-alpaka"),
            json={"kind": "shared"},
        )
        assert response.status == 200, await response.text()
        body = await response.json()
        assert "workspace" not in body
        assert transport.deployed_calls >= 1
    finally:
        await client.close()
        await env.gw.stop()
