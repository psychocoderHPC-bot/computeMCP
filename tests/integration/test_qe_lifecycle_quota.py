# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Concurrency, lifecycle replay and quota cap tests.

Real config files, real Gateway TestServer endpoints, real gatewayctl/MCP
surfaces and durable state roots are used throughout.  Concurrency is ordered
with asyncio events instead of sleeps; every dispatcher is a fake typed
transport recording submissions/settings.
"""

from __future__ import annotations

import asyncio
import copy
import json
from pathlib import Path

import pytest

import qe_helpers as Q
from compute_mcp import jobs as jobcore
from compute_mcp.config import load_config

H = Q.H


def _admin_operator_raw() -> dict:
    raw = Q.v2_raw()
    raw["clients"]["operator"] = {
        "label": "Operator",
        "admin": True,
        "access": {
            "rosi": {
                "max-jobs": 0,
                "queues": {
                    "gpu-v100": {
                        "environments": ["development", "benchmark"],
                        "max-jobs": 0,
                    },
                    "gpu-h100": {
                        "environments": ["development"],
                        "max-jobs": 0,
                    },
                },
            }
        },
    }
    return raw


async def _submit(
    client,
    token: str,
    *,
    queue: str,
    environment: str,
    request_id: str,
    overrides: dict | None = None,
):
    body = {
        "queue": queue,
        "environment": environment,
        "request_id": request_id,
    }
    if overrides:
        body["overrides"] = overrides
    return await client.post(
        "/v1/targets/rosi/sbatch",
        headers=Q.auth(token),
        json=body,
    )


# ---------------------------------------------------------------------------
# Concurrent envs, queue slots and dispatch buckets
# ---------------------------------------------------------------------------


async def test_concurrent_envs_last_queue_slot_one_dispatch_bucket_after_restart(
    tmp_path,
):
    raw = Q.v2_raw()
    raw["clients"]["alpaka"]["access"]["rosi"]["max-jobs"] = 2
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["gpu-v100"][
        "max-jobs"
    ] = 1
    written = Q.write_v2_config(tmp_path / "cfg", raw)
    gate = asyncio.Event()
    transport = Q.QETransport(submit_gate=gate)
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
        transport=transport,
    )
    try:
        async with Q.running_client(env.gw) as client:
            base = Q.server_url(client)
            first_task = asyncio.create_task(
                _submit(
                    client,
                    "token-alpaka",
                    queue="gpu-v100",
                    environment="benchmark",
                    request_id="race-benchmark",
                )
            )
            # Wait until the admitted request is inside the fake scheduler
            # dispatch call (admission completed, quota lock released).
            await asyncio.wait_for(transport.submit_entered.wait(), timeout=5)
            second_task = asyncio.create_task(
                _submit(
                    client,
                    "token-alpaka",
                    queue="gpu-v100",
                    environment="development",
                    request_id="race-development",
                )
            )
            done, _ = await asyncio.wait(
                {second_task}, timeout=5, return_when=asyncio.FIRST_COMPLETED
            )
            gate.set()
            responses = await asyncio.gather(first_task, second_task)
            first, second = responses
            if first.status == 200:
                winner_rid, winner_env = "race-benchmark", "benchmark"
                winner_resp = first
            else:
                winner_rid, winner_env = "race-development", "development"
                winner_resp = second
            assert sorted((first.status, second.status)) == [200, 409]
            denied = second if second.status == 409 else first
            assert (await denied.json())["code"] == "queue_quota_exceeded"
            winner = await winner_resp.json()
            assert winner["environment"] == winner_env
            assert winner["deployment_id"] == (
                f"rosi/queues/gpu-v100/environments/{winner_env}"
            )
            assert len(transport.submits) == 1
            records = env.gw.job_store.scan()
            assert len(records) == 1
            assert records[0].schema_version == 3
            assert records[0].environment == winner_env
            assert records[0].deployment_identity
            assert records[0].charged is True

            # Replay via MCP returns the same job with no duplicate dispatch.
            replay = await H.mcp_call(
                base,
                "token-alpaka",
                "computeMCP_job_start",
                {
                    "target": "rosi",
                    "kind": "private",
                    "queue": "gpu-v100",
                    "environment": winner_env,
                    "request_id": winner_rid,
                },
            )
            assert replay["job_id"] == winner["job_id"]
            assert len(transport.submits) == 1

            status = await client.get(
                "/v1/targets/rosi", headers=Q.auth("token-alpaka")
            )
            usage = (await status.json())["usage"]
            assert usage["target"]["used"] == 1
            assert usage["target"]["max_jobs"] == 2
            assert usage["queues"]["gpu-v100"]["used"] == 1
            assert usage["queues"]["gpu-v100"]["remaining"] == 0
    finally:
        await env.gw.stop()

    # Restart on the same durable state root: same single bucket/pool charge.
    restarted = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
        state_name="state",
        transport=Q.QETransport(),
    )
    try:
        async with Q.running_client(restarted.gw) as client:
            base = Q.server_url(client)
            status = await client.get(
                "/v1/targets/rosi", headers=Q.auth("token-alpaka")
            )
            usage = (await status.json())["usage"]
            assert usage["target"]["used"] == 1
            assert usage["queues"]["gpu-v100"]["used"] == 1
            assert usage["queues"]["gpu-v100"]["remaining"] == 0
            denied = await _submit(
                client,
                "token-alpaka",
                queue="gpu-v100",
                environment="development",
                request_id="after-restart",
            )
            assert denied.status == 409
            assert (await denied.json())["code"] == "queue_quota_exceeded"
            cli = await H.run_gatewayctl(
                base,
                "token-alpaka",
                written.config_path,
                "target-sbatch",
                "rosi",
                "--queue",
                "gpu-v100",
                "--environment",
                "development",
                "--request-id",
                "after-restart-cli",
            )
            assert cli.returncode != 0
            assert "queue_quota_exceeded" in cli.stderr
            mcp = await H.mcp_call_error(
                base,
                "token-alpaka",
                "computeMCP_job_start",
                {
                    "target": "rosi",
                    "kind": "private",
                    "queue": "gpu-v100",
                    "environment": "development",
                    "request_id": "after-restart-mcp",
                },
            )
            assert "queue_quota_exceeded" in str(mcp)
            assert restarted.transport.submits == []
            records = restarted.gw.job_store.scan()
            assert len(records) == 1
            assert records[0].pool_id == "rosi-site"
            assert records[0].charged is True
    finally:
        await restarted.gw.stop()


# ---------------------------------------------------------------------------
# Replay, reload, lost ack, revocation and cleanup
# ---------------------------------------------------------------------------


async def test_replay_reload_lost_ack_revoked_cleanup_and_rollback(
    tmp_path,
):
    raw = _admin_operator_raw()
    raw["clients"]["alpaka"]["access"]["rosi"]["max-jobs"] = 2
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["gpu-v100"][
        "max-jobs"
    ] = 2
    written = Q.write_v2_config(tmp_path / "cfg", raw)
    env = await Q.open_qe_gateway(
        tmp_path / "cfg",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
        transport=Q.QETransport(),
    )
    try:
        async with Q.running_client(env.gw) as client:
            base = Q.server_url(client)
            alpaka = Q.auth("token-alpaka")
            operator = Q.auth("token-operator")

            # Initial submit + identical replay + changed-intent conflict.
            first = await _submit(
                client,
                "token-alpaka",
                queue="gpu-v100",
                environment="development",
                request_id="r1",
            )
            assert first.status == 200, await first.text()
            record = await first.json()
            assert record["environment"] == "development"
            assert record["deployment_id"] == (
                "rosi/queues/gpu-v100/environments/development"
            )
            assert len(env.transport.submits) == 1

            replay = await _submit(
                client,
                "token-alpaka",
                queue="gpu-v100",
                environment="development",
                request_id="r1",
            )
            assert replay.status == 200
            assert (await replay.json())["job_id"] == record["job_id"]
            assert len(env.transport.submits) == 1
            conflict = await _submit(
                client,
                "token-alpaka",
                queue="gpu-v100",
                environment="benchmark",
                request_id="r1",
            )
            assert conflict.status == 409
            assert (await conflict.json())["code"] == "request_id_conflict"
            assert len(env.transport.submits) == 1

            # Reload changing the default environment keeps explicit replay.
            reload_raw = copy.deepcopy(raw)
            reload_raw["targets"]["rosi"]["queues"]["gpu-v100"][
                "default-environment"
            ] = "benchmark"
            old_revision = env.gw.policy_snapshot.revision
            Q.write_raw_config(
                written.config_path,
                reload_raw,
                tokens_path=written.tokens_path,
            )
            reload_cli = await H.run_gatewayctl(
                base,
                "token-operator",
                written.config_path,
                "reload",
            )
            assert reload_cli.returncode == 0, reload_cli.stderr
            assert env.gw.policy_snapshot.revision != old_revision
            replay = await _submit(
                client,
                "token-alpaka",
                queue="gpu-v100",
                environment="development",
                request_id="r1",
            )
            assert replay.status == 200
            assert (await replay.json())["job_id"] == record["job_id"]
            assert len(env.transport.submits) == 1
            # Omitted queue replay retains original intent even though defaults
            # changed; explicit changed environment still conflicts.
            conflict = await _submit(
                client,
                "token-alpaka",
                queue="gpu-v100",
                environment="benchmark",
                request_id="r1",
            )
            assert conflict.status == 409
            assert (await conflict.json())["code"] == "request_id_conflict"

            # Lost acknowledgment: uncertainty retains the charge, no duplicate.
            env.transport.fail_submit = "raise"
            uncertain = await _submit(
                client,
                "token-alpaka",
                queue="gpu-v100",
                environment="development",
                request_id="r-lost",
            )
            assert uncertain.status == 503, await uncertain.text()
            assert "submission outcome unknown" in await uncertain.text()
            records = {r.request_id: r for r in env.gw.job_store.scan()}
            lost_record = records["r-lost"]
            assert lost_record.state == jobcore.SUBMISSION_UNKNOWN
            assert lost_record.charged is True
            assert len(env.transport.submits) == 2
            env.transport.fail_submit = None
            # A retry of the uncertain request replays the original record and
            # is never dispatched a second time.
            retry = await _submit(
                client,
                "token-alpaka",
                queue="gpu-v100",
                environment="development",
                request_id="r-lost",
            )
            assert retry.status == 200, await retry.text()
            assert (await retry.json())["job_id"] == lost_record.job_id
            assert len(env.transport.submits) == 2
            assert env.gw.job_store.load_record(lost_record.job_id).state == (
                jobcore.SUBMISSION_UNKNOWN
            )
            status = await client.get("/v1/targets/rosi", headers=alpaka)
            usage = (await status.json())["usage"]
            assert usage["target"]["used"] == 2
            assert usage["queues"]["gpu-v100"]["remaining"] == 0
            third = await _submit(
                client,
                "token-alpaka",
                queue="gpu-v100",
                environment="development",
                request_id="r-third",
            )
            assert third.status == 409

            # Revocation hides the target and denies new work; operator cleanup
            # through the HTTP cancel route still succeeds.
            revoked_raw = copy.deepcopy(raw)
            revoked_raw["clients"]["alpaka"]["access"] = {}
            Q.write_raw_config(
                written.config_path,
                revoked_raw,
                tokens_path=written.tokens_path,
            )
            revoke_cli = await H.run_gatewayctl(
                base,
                "token-operator",
                written.config_path,
                "reload",
            )
            assert revoke_cli.returncode == 0, revoke_cli.stderr
            hidden = await client.post(
                "/v1/targets/rosi/preview",
                headers=alpaka,
                json={"queue": "gpu-v100", "environment": "development"},
            )
            assert hidden.status == 404
            assert (await hidden.json())["code"] == "not_found"
            # Existing durable records stay charged/readable by operator.
            assert len(env.gw.job_store.scan()) == 2
            cancelled = await client.post(
                f"/v1/jobs/{record['job_id']}/cancel",
                headers=operator,
            )
            assert cancelled.status == 200, await cancelled.text()
            cancelled_body = await cancelled.json()
            assert cancelled_body["state"] in (
                jobcore.TERMINAL,
                jobcore.STOPPING,
            )
            assert env.transport.cancel_calls
            assert (
                env.gw.job_store.load_record(record["job_id"]).state
                == jobcore.STOPPING
            )

            # Rollback restores grants/caps but never resets quota charges.
            rollback_raw = copy.deepcopy(raw)
            rollback_raw["clients"]["alpaka"]["access"]["rosi"]["max-jobs"] = 4
            rollback_raw["clients"]["alpaka"]["access"]["rosi"]["queues"][
                "gpu-v100"
            ]["max-jobs"] = 4
            Q.write_raw_config(
                written.config_path,
                rollback_raw,
                tokens_path=written.tokens_path,
            )
            rollback_cli = await H.run_gatewayctl(
                base,
                "token-operator",
                written.config_path,
                "reload",
            )
            assert rollback_cli.returncode == 0, rollback_cli.stderr
            status = await client.get("/v1/targets/rosi", headers=alpaka)
            assert status.status == 200, await status.text()
            usage = (await status.json())["usage"]
            assert usage["target"]["used"] == 2
            # The old job id replays without duplicate dispatch after rollback.
            replay = await _submit(
                client,
                "token-alpaka",
                queue="gpu-v100",
                environment="development",
                request_id="r1",
            )
            assert replay.status == 200
            assert (await replay.json())["job_id"] == record["job_id"]
            assert len(env.transport.submits) == 2
            new_job = await _submit(
                client,
                "token-alpaka",
                queue="gpu-v100",
                environment="development",
                request_id="r-rollback",
            )
            assert new_job.status == 200, await new_job.text()
            assert len(env.transport.submits) == 3
            # No duplicate schema-3 record for any request id.
            request_ids = [r.request_id for r in env.gw.job_store.scan()]
            assert request_ids.count("r1") == 1
            assert request_ids.count("r-lost") == 1
            assert request_ids.count("r-rollback") == 1
    finally:
        await env.gw.stop()


async def test_pending_preupgrade_migration_unsupported_history_and_cleanup(
    tmp_path,
):
    raw = _admin_operator_raw()
    raw["clients"]["alpaka"]["access"]["rosi"]["max-jobs"] = 1
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["gpu-v100"][
        "max-jobs"
    ] = 1
    written = Q.write_v2_config(tmp_path / "mig", raw)
    env = await Q.open_qe_gateway(
        tmp_path / "mig",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
        transport=Q.QETransport(),
    )
    try:
        async with Q.running_client(env.gw) as client:
            legacy = Q.add_legacy_schema2_record(
                env.gw.job_store,
                request_id="legacy-history",
                owner="alpaka",
            )
            # Old record remains readable and charged, never relabeled.
            stored = env.gw.job_store.load_record(legacy.job_id)
            assert stored.schema_version == 2
            assert stored.environment is None
            assert stored.charged is True

            # Canonical replay of the old request id fails closed.
            replay_old = await _submit(
                client,
                "token-alpaka",
                queue="gpu-v100",
                environment="development",
                request_id="legacy-history",
            )
            assert replay_old.status == 409, await replay_old.text()
            assert (await replay_old.json())["code"] == "unsupported_history"
            assert env.transport.submits == []
            assert env.gw.job_store.load_record(legacy.job_id).schema_version == 2

            # Unmapped historical charge blocks new admissions (503) until
            # operator cleanup, with no live dispatch.
            preview = await client.post(
                "/v1/targets/rosi/preview",
                headers=Q.auth("token-alpaka"),
                json={"queue": "gpu-v100", "environment": "development"},
            )
            assert preview.status == 200, await preview.text()
            preview_body = await preview.json()
            assert preview_body["quota_available"] is False
            assert preview_body["quota_remaining"]["pool"]["unavailable"] is True
            blocked = await _submit(
                client,
                "token-alpaka",
                queue="gpu-v100",
                environment="development",
                request_id="after-migration",
            )
            assert blocked.status == 503, await blocked.text()
            assert (await blocked.json())["code"] == "pool_state_unpriced"
            assert env.transport.submits == []

            # Authorized operator cleanup drains the historical charge once.
            operator = env.gw._operator_client()
            assert operator.is_admin is True and operator.allow_all is False
            cleaned = env.gw.job_store.record_terminal(
                legacy.job_id, "operator_cleanup"
            )
            assert cleaned.state == jobcore.TERMINAL
            assert cleaned.charged is False
            assert cleaned.schema_version == 2
            again = env.gw.job_store.record_terminal(
                legacy.job_id, "operator_cleanup"
            )
            assert again.charged is False
            admitted = await _submit(
                client,
                "token-alpaka",
                queue="gpu-v100",
                environment="development",
                request_id="after-drain",
            )
            assert admitted.status == 200, await admitted.text()
            assert len(env.transport.submits) == 1
            assert env.transport.submits[0][0].environment == "development"
    finally:
        await env.gw.stop()


# ---------------------------------------------------------------------------
# Caps, races, restart, lower caps and inheritance
# ---------------------------------------------------------------------------


async def test_race_v100_envs_h100_caps_restart_lower_caps_inherit_zero(
    tmp_path,
):
    # 1. Omitted queue cap inherits target cap; two V100 env jobs fit, third
    # (H100) hits the target cap; no extra bucket.
    raw = Q.v2_raw()
    raw["clients"]["alpaka"]["access"]["rosi"]["max-jobs"] = 2
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["gpu-v100"].pop(
        "max-jobs", None
    )
    written = Q.write_v2_config(tmp_path / "inherit", raw)
    env = await Q.open_qe_gateway(
        tmp_path / "inherit",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
        transport=Q.QETransport(),
    )
    try:
        async with Q.running_client(env.gw) as client:
            status = await client.get(
                "/v1/targets/rosi", headers=Q.auth("token-alpaka")
            )
            usage = (await status.json())["usage"]
            assert usage["queues"]["gpu-v100"]["max_jobs"] is None
            assert usage["queues"]["gpu-v100"]["effective_max_jobs"] == 2
            for env_name, rid in (
                ("development", "v100-dev"),
                ("benchmark", "v100-bench"),
            ):
                resp = await _submit(
                    client,
                    "token-alpaka",
                    queue="gpu-v100",
                    environment=env_name,
                    request_id=rid,
                )
                assert resp.status == 200, await resp.text()
            over = await _submit(
                client,
                "token-alpaka",
                queue="gpu-h100",
                environment="development",
                request_id="h100-over-target",
            )
            assert over.status == 409
            assert (await over.json())["code"] in (
                "job_limit_exceeded",
                "queue_quota_exceeded",
            )
            assert len(env.transport.submits) == 2
    finally:
        await env.gw.stop()

    # 2. Two H100 jobs on the same queue: queue cap 1 rejects the second.
    raw = Q.v2_raw()
    written = Q.write_v2_config(tmp_path / "h100", raw)
    h100 = await Q.open_qe_gateway(
        tmp_path / "h100",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
        transport=Q.QETransport(),
    )
    try:
        async with Q.running_client(h100.gw) as client:
            first = await _submit(
                client,
                "token-alpaka",
                queue="gpu-h100",
                environment="development",
                request_id="h100-1",
            )
            assert first.status == 200, await first.text()
            second = await _submit(
                client,
                "token-alpaka",
                queue="gpu-h100",
                environment="development",
                request_id="h100-2",
            )
            assert second.status == 409
            assert (await second.json())["code"] == "queue_quota_exceeded"
            assert len(h100.transport.submits) == 1
    finally:
        await h100.gw.stop()

    # 3. One V100 and one H100 job are allowed under target cap 2.
    raw = Q.v2_raw()
    written = Q.write_v2_config(tmp_path / "one-each", raw)
    one_each = await Q.open_qe_gateway(
        tmp_path / "one-each",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
        transport=Q.QETransport(),
    )
    try:
        async with Q.running_client(one_each.gw) as client:
            v100 = await _submit(
                client,
                "token-alpaka",
                queue="gpu-v100",
                environment="development",
                request_id="one-v100",
            )
            h100_resp = await _submit(
                client,
                "token-alpaka",
                queue="gpu-h100",
                environment="development",
                request_id="one-h100",
            )
            assert v100.status == 200, await v100.text()
            assert h100_resp.status == 200, await h100_resp.text()
            third = await _submit(
                client,
                "token-alpaka",
                queue="gpu-v100",
                environment="benchmark",
                request_id="one-over",
            )
            assert third.status == 409
            assert len(one_each.transport.submits) == 2
    finally:
        await one_each.gw.stop()

    # 4. Zero queue max-jobs disables new starts without submission.
    raw = Q.v2_raw()
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["gpu-v100"][
        "max-jobs"
    ] = 0
    written = Q.write_v2_config(tmp_path / "zero", raw)
    zero = await Q.open_qe_gateway(
        tmp_path / "zero",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
        transport=Q.QETransport(),
    )
    try:
        async with Q.running_client(zero.gw) as client:
            status = await client.get(
                "/v1/targets/rosi", headers=Q.auth("token-alpaka")
            )
            usage = (await status.json())["usage"]
            assert usage["queues"]["gpu-v100"]["effective_max_jobs"] == 0
            assert "max_jobs_zero" in usage["queues"]["gpu-v100"]["reasons"]
            denied = await _submit(
                client,
                "token-alpaka",
                queue="gpu-v100",
                environment="development",
                request_id="zero-1",
            )
            assert denied.status == 409
            assert (await denied.json())["code"] == "queue_quota_exceeded"
            assert zero.transport.submits == []
    finally:
        await zero.gw.stop()

    # 5. Lowering caps after active jobs blocks new work, preserves charges and
    # survives a gateway restart without resetting quota.
    raw = _admin_operator_raw()
    raw["clients"]["alpaka"]["access"]["rosi"]["max-jobs"] = 3
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["gpu-v100"][
        "max-jobs"
    ] = 3
    written = Q.write_v2_config(tmp_path / "lower", raw)
    active = await Q.open_qe_gateway(
        tmp_path / "lower",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
        transport=Q.QETransport(),
    )
    try:
        async with Q.running_client(active.gw) as client:
            base = Q.server_url(client)
            for rid in ("lower-1", "lower-2"):
                resp = await _submit(
                    client,
                    "token-alpaka",
                    queue="gpu-v100",
                    environment="development",
                    request_id=rid,
                )
                assert resp.status == 200, await resp.text()
            lowered = copy.deepcopy(raw)
            lowered["clients"]["alpaka"]["access"]["rosi"]["max-jobs"] = 1
            lowered["clients"]["alpaka"]["access"]["rosi"]["queues"][
                "gpu-v100"
            ]["max-jobs"] = 1
            Q.write_raw_config(
                written.config_path,
                lowered,
                tokens_path=written.tokens_path,
            )
            cli_reload = await H.run_gatewayctl(
                base,
                "token-operator",
                written.config_path,
                "reload",
            )
            assert cli_reload.returncode == 0, cli_reload.stderr
            status = await client.get(
                "/v1/targets/rosi", headers=Q.auth("token-alpaka")
            )
            usage = (await status.json())["usage"]
            assert usage["target"]["used"] == 2
            assert usage["queues"]["gpu-v100"]["used"] == 2
            assert usage["queues"]["gpu-v100"]["remaining"] == 0
            denied = await _submit(
                client,
                "token-alpaka",
                queue="gpu-v100",
                environment="development",
                request_id="lower-3",
            )
            assert denied.status == 409
            assert (await denied.json())["code"] in (
                "queue_quota_exceeded",
                "job_limit_exceeded",
            )
            assert len(active.transport.submits) == 2
    finally:
        await active.gw.stop()

    restarted = await Q.open_qe_gateway(
        tmp_path / "lower",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
        state_name="state",
        transport=Q.QETransport(),
    )
    try:
        async with Q.running_client(restarted.gw) as client:
            status = await client.get(
                "/v1/targets/rosi", headers=Q.auth("token-alpaka")
            )
            usage = (await status.json())["usage"]
            assert usage["target"]["used"] == 2
            assert usage["target"]["max_jobs"] == 1
            assert usage["queues"]["gpu-v100"]["effective_max_jobs"] == 1
            denied = await _submit(
                client,
                "token-alpaka",
                queue="gpu-v100",
                environment="development",
                request_id="lower-after-restart",
            )
            assert denied.status == 409
            assert restarted.transport.submits == []
    finally:
        await restarted.gw.stop()


async def test_preview_status_unavailable_not_zero_usage_and_admission_blocked(
    tmp_path, monkeypatch
):
    import threading

    raw = Q.v2_raw()
    raw["clients"]["alpaka"]["access"]["rosi"]["max-jobs"] = 2
    raw["clients"]["alpaka"]["access"]["rosi"]["queues"]["gpu-v100"][
        "max-jobs"
    ] = 2
    written = Q.write_v2_config(tmp_path / "corrupt", raw)
    env = await Q.open_qe_gateway(
        tmp_path / "corrupt",
        config_path=written.config_path,
        tokens_path=written.tokens_path,
        transport=Q.QETransport(),
    )
    try:
        store = env.gw.job_store
        async with Q.running_client(env.gw) as client:
            headers = Q.auth("token-alpaka")

            async def assert_unavailable():
                preview = await client.post(
                    "/v1/targets/rosi/preview",
                    headers=headers,
                    json={
                        "queue": "gpu-v100",
                        "environment": "development",
                    },
                )
                assert preview.status == 200, await preview.text()
                body = await preview.json()
                assert body["quota_available"] is False
                assert body["quota_remaining"] == {
                    "unavailable": True,
                    "code": "state_corrupt",
                }
                assert body["usage"] == {
                    "unavailable": True,
                    "code": "state_corrupt",
                }
                assert "job_slots" not in body["quota_remaining"]
                status = await client.get(
                    "/v1/targets/rosi", headers=headers
                )
                assert status.status == 200, await status.text()
                status_body = await status.json()
                assert status_body["usage"] == {
                    "unavailable": True,
                    "code": "state_corrupt",
                }
                assert "target" not in status_body["usage"]
                denied = await _submit(
                    client,
                    "token-alpaka",
                    queue="gpu-v100",
                    environment="development",
                    request_id="corrupt-admission",
                )
                assert denied.status == 503, await denied.text()
                assert (await denied.json())["code"] == "state_corrupt"

            # Missing job.json inside a validly named job directory.
            missing_id = jobcore.new_job_id()
            missing_dir = store.jobs_dir / missing_id
            missing_dir.mkdir()
            try:
                await assert_unavailable()
            finally:
                missing_dir.rmdir()

            # Malformed JSON.
            malformed_id = jobcore.new_job_id()
            malformed_dir = store.jobs_dir / malformed_id
            malformed_dir.mkdir()
            (malformed_dir / "job.json").write_text("{not json", encoding="utf-8")
            try:
                await assert_unavailable()
            finally:
                (malformed_dir / "job.json").unlink()
                malformed_dir.rmdir()

            # Unreadable record (sanitized operator diagnostic; no path text).
            unreadable_id = jobcore.new_job_id()
            unreadable_dir = store.jobs_dir / unreadable_id
            unreadable_dir.mkdir()
            (unreadable_dir / "job.json").write_text(
                json.dumps(
                    {
                        "version": 2,
                        "schema_version": 2,
                        "job_id": unreadable_id,
                        "request_id": "unreadable",
                        "owner_client_id": "alpaka",
                        "target": "rosi",
                        "kind": "private",
                        "state": "pending",
                    }
                ),
                encoding="utf-8",
            )
            real_reader = jobcore._read_job_payload

            def selective_reader(path):
                if Path(path).parent.name == unreadable_id:
                    raise PermissionError("sensitive /private/path")
                return real_reader(path)

            monkeypatch.setattr(jobcore, "_read_job_payload", selective_reader)
            try:
                await assert_unavailable()
                store_snapshot = store.snapshot()
                assert not store_snapshot.complete
                assert all("/" not in str(err) for err in store_snapshot.errors)
            finally:
                monkeypatch.setattr(jobcore, "_read_job_payload", real_reader)
                (unreadable_dir / "job.json").unlink()
                unreadable_dir.rmdir()

            # Clean store: preview reports real counters again, then a
            # concurrent terminal transition yields one coherent snapshot
            # through gateway preview (never partial/unavailable).
            client_obj = env.gw.auth.authenticate_bearer("Bearer token-alpaka")
            for index, terminal_before_read in enumerate((False, True)):
                admitted_race = await _submit(
                    client,
                    "token-alpaka",
                    queue="gpu-v100",
                    environment="development",
                    request_id=f"race-{index}",
                )
                assert admitted_race.status == 200, await admitted_race.text()
                race_job = await admitted_race.json()
                entered = threading.Event()
                release = threading.Event()

                def blocking_reader(path, *, _before=terminal_before_read):
                    if _before:
                        entered.set()
                        release.wait(10)
                        return real_reader(path)
                    payload = real_reader(path)
                    entered.set()
                    release.wait(10)
                    return payload

                monkeypatch.setattr(jobcore, "_read_job_payload", blocking_reader)
                results: list[dict] = []
                errors: list[BaseException] = []

                def run_preview():
                    try:
                        results.append(
                            env.gw._preview_managed_target(
                                "rosi",
                                overrides=None,
                                root_mode=None,
                                clean_home=None,
                                client=client_obj,
                                queue="gpu-v100",
                                walltime=None,
                                kind="private",
                                environment="development",
                            )
                        )
                    except BaseException as exc:  # pragma: no cover
                        errors.append(exc)

                thread = threading.Thread(target=run_preview)
                thread.start()
                assert entered.wait(10)
                # Transition while the reader is blocked: either the snapshot
                # observed the terminal record (before read) or the coherent
                # pre-transition record (after read), never partial data.
                store.record_terminal(race_job["job_id"], "operator_cleanup")
                release.set()
                thread.join(timeout=10)
                assert not thread.is_alive()
                assert errors == []
                body = results[0]
                assert "unavailable" not in body["usage"]
                used = body["usage"]["target"]["used"]
                assert used == (0 if terminal_before_read else 1)
                assert body["quota_available"] is True
                monkeypatch.setattr(jobcore, "_read_job_payload", real_reader)
            status_after = await client.get("/v1/targets/rosi", headers=headers)
            assert status_after.status == 200
            usage_after = (await status_after.json())["usage"]
            assert usage_after["target"]["used"] == 0
            assert "unavailable" not in usage_after
    finally:
        await env.gw.stop()
