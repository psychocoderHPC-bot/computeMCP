# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""P02/P03 two-principal isolation, cache/error/pagination safety, revocation.

Acceptance IDs: P02, P03.
"""

from __future__ import annotations

import copy
import json
import logging

import pytest

from compute_mcp.config import parse_config

import i1_helpers as H


def _norm_error(response, body):
    if isinstance(body, dict):
        data = dict(body)
        data.pop("correlation_id", None)
        return response.status, data
    return response.status, body.strip()


async def _json(resp):
    text = await resp.text()
    try:
        return json.loads(text)
    except Exception:  # noqa: BLE001
        return text


async def test_p03_two_principals_shared_login_lists_errors_pagination_status_logs_cache_isolated(
    tmp_path, caplog
):
    raw = H.managed_raw(tmp_path)
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    raw["clients"]["D"] = {
        "token": "tok-d",
        "access": {
            "rosi": {
                "max-jobs": 1,
                "queues": {
                    "short": {"environments": ["development"], "max-jobs": 1},
                    "long": {"environments": ["development"], "max-jobs": 1},
                    "gpu-long": {"associations": True},
                },
            }
        },
    }
    # Raise pool/rate headroom only for the pagination association call; no
    # extra submissions are needed.
    config_path = tmp_path / "config.toml"
    env = await H.open_managed(tmp_path, raw=raw, config_path=config_path)
    caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
    try:
        async with H.running_client(env.gw) as client:
            headers_a = H.auth(H.A_TOKEN)
            headers_b = H.auth(H.B_TOKEN)
            # A submits a private job and creates a draft.
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers_a,
                json={"queue": "short", "request_id": "iso-job"},
            )
            assert resp.status == 200, await resp.text()
            job = await resp.json()
            job_id = job["job_id"]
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
            draft_id = draft["draft_id"]

            # B lists no foreign job and cannot fetch/cancel/diagnose A's job.
            resp = await client.get("/v1/jobs", headers=headers_b)
            assert resp.status == 200
            assert (await resp.json())["jobs"] == []
            unknown_job = "job-" + "0" * 32
            for method, path in (
                ("GET", f"/v1/jobs/{job_id}"),
                ("POST", f"/v1/jobs/{job_id}/cancel"),
                ("POST", f"/v1/jobs/{job_id}/diagnose"),
            ):
                if method == "GET":
                    foreign = await client.get(path, headers=headers_b)
                    missing = await client.get(
                        f"/v1/jobs/{unknown_job}", headers=headers_b
                    )
                else:
                    foreign = await client.post(
                        path, headers=headers_b, json={}
                    )
                    missing = await client.post(
                        f"/v1/jobs/{unknown_job}"
                        + ("/cancel" if path.endswith("cancel") else "/diagnose"),
                        headers=headers_b,
                        json={},
                    )
                assert foreign.status == missing.status == 404
                assert _norm_error(foreign, await _json(foreign)) == _norm_error(
                    missing, await _json(missing)
                )
                assert job_id not in await foreign.text()

            # B cannot read A's draft; same 404 as an unknown draft.
            foreign = await client.get(
                f"/v1/targets/rosi/drafts/{draft_id}", headers=headers_b
            )
            missing = await client.get(
                f"/v1/targets/rosi/drafts/draft-" + "0" * 24,
                headers=headers_b,
            )
            assert foreign.status == missing.status == 404
            assert _norm_error(foreign, await _json(foreign)) == _norm_error(
                missing, await _json(missing)
            )
            # Non-admin cannot export a draft at all.
            resp = await client.post(
                f"/v1/targets/rosi/drafts/{draft_id}/export",
                headers=headers_b,
                json={"revision": 1},
            )
            assert resp.status == 403
            assert draft_id not in await resp.text()

            # Cached inventory is per principal: A's cache is never served to B.
            node_records = [H.managed_node("gpu-debug", "n1", cpus=24, gpus=1)]
            env.helper.set_result(
                "INSPECT",
                status="ok",
                code="ok",
                records=node_records,
                observed_at="2023-11-14T22:13:20Z",
            )
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_a,
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            first_calls = len(env.helper.requests)
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_a,
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200
            assert len(env.helper.requests) == first_calls  # A cache hit
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_b,
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            b_body = await _json(resp)
            assert len(env.helper.requests) == first_calls + 1
            assert not any(
                key in json.dumps(b_body) for key in ("owner", "principal")
            )
            assert H.A_TOKEN not in json.dumps(b_body)
            # Hidden queue alias looks exactly like an absent one for B.
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_b,
                json={"operation": "partitions", "queue": "long"},
            )
            hidden = _norm_error(resp, await _json(resp))
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_b,
                json={"operation": "partitions", "queue": "no-such-queue"},
            )
            absent = _norm_error(resp, await _json(resp))
            assert hidden == absent
            assert hidden[0] == 404

            # Jobs view for B never includes A's job.
            env.helper.set_result(
                "INSPECT",
                status="ok",
                code="ok",
                records=[
                    H.job_row("55555", partition="gpu-debug", user="alice")
                ],
                observed_at="2023-11-14T22:13:20Z",
            )
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_b,
                json={"operation": "jobs", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["rows"] == []

            # Pagination cursor is bound to principal: 120 associations give a
            # next cursor for A; D cannot consume A's cursor.
            assoc_records = [H.assoc_row(f"proj-{i:03d}") for i in range(120)]
            env.helper.set_result(
                "INSPECT",
                status="ok",
                code="ok",
                records=assoc_records,
                observed_at="2023-11-14T22:13:20Z",
            )
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_a,
                json={"operation": "own_associations", "partition": "gpu-long"},
            )
            assert resp.status == 200, await resp.text()
            page = await resp.json()
            assert len(page["rows"]) == 100
            cursor = page["next_cursor"]
            assert cursor
            assert "proj-000" in json.dumps(page["rows"])
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=H.auth("tok-d"),
                json={
                    "operation": "own_associations",
                    "partition": "gpu-long",
                    "cursor": cursor,
                },
            )
            assert resp.status in (400, 403, 404), await resp.text()
            body = await _json(resp)
            assert isinstance(body, dict)
            assert "proj-000" not in json.dumps(body)

            # Audit / logs do not leak tokens or foreign principal metadata.
            final = await client.get("/v1/jobs", headers=headers_b)
            text = caplog.text + await final.text()
            for token in (H.A_TOKEN, H.B_TOKEN, H.C_TOKEN, H.ADMIN_TOKEN, "tok-d"):
                assert token not in text
            assert "secret" not in text.lower()
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_p02_revoked_and_rotated_credentials_cannot_reach_other_cache_or_jobs(
    tmp_path,
):
    raw = H.managed_raw(tmp_path)
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    config_path = tmp_path / "config.toml"
    env = await H.open_managed(tmp_path, raw=raw, config_path=config_path)
    try:
        async with H.running_client(env.gw) as client:
            headers_a = H.auth(H.A_TOKEN)
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=headers_a,
                json={"queue": "short", "request_id": "rev-private"},
            )
            assert resp.status == 200, await resp.text()
            job = await resp.json()
            job_id = job["job_id"]

            # Token rotation: old credential rejected, new credential keeps
            # the same principal/job visibility and no wider grant.
            rotated = copy.deepcopy(raw)
            rotated["clients"]["A"]["token"] = "tok-a-rotated"
            await env.gw.apply_config(parse_config(rotated))
            resp = await client.get(f"/v1/jobs/{job_id}", headers=headers_a)
            assert resp.status == 401
            resp = await client.get(
                f"/v1/jobs/{job_id}", headers=H.auth("tok-a-rotated")
            )
            assert resp.status == 200, await resp.text()
            # Revocation of A's grants hides the job and blocks new use; admin
            # cleanup/cancel still works.
            revoked = copy.deepcopy(rotated)
            revoked["clients"]["A"]["access"] = {}
            await env.gw.apply_config(parse_config(revoked))
            for method, path, body in (
                ("GET", f"/v1/jobs/{job_id}", None),
                ("POST", f"/v1/jobs/{job_id}/cancel", None),
                ("POST", "/v1/exec", {"target": "rosi", "command": "true"}),
                ("POST", "/v1/sessions", {"target": "rosi"}),
            ):
                if method == "GET":
                    resp = await client.get(
                        path, headers=H.auth("tok-a-rotated")
                    )
                else:
                    resp = await client.post(
                        path,
                        headers=H.auth("tok-a-rotated"),
                        json=body or {},
                    )
                assert resp.status in (403, 404), (
                    path,
                    resp.status,
                    await resp.text(),
                )
            # B did not inherit A's revoked credentials or cache.
            resp = await client.get(f"/v1/jobs/{job_id}", headers=H.auth(H.B_TOKEN))
            assert resp.status == 404
            resp = await client.post(
                f"/v1/jobs/{job_id}/cancel", headers=H.auth(H.ADMIN_TOKEN)
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["state"] == "stopping"
            assert env.helper.submission_requests == 1
    finally:
        await env.gw.stop()
        await env.harness.close()
