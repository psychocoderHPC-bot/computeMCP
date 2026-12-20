# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Managed gateway regressions through HTTP, CLI and MCP.

Covers exact managed identity across two targets with terminal history and
restart, known-ID binding verification and zero-cancel on mismatch,
deterministic poll/stop/attach barriers at the gateway, timezone, unknown and
cancelled-before-start accounting parity between lifecycle and inspection, and
the CLI/MCP unavailable surface.
"""

from __future__ import annotations

import asyncio
import copy
import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

import i1_helpers as H
import qe_helpers as Q
import managed_regression_helpers as R
from compute_mcp import jobs as jobcore


def _auth():
    return H.auth(H.A_TOKEN)


def _sacct_timing():
    now = time.time()
    return {
        "source": "sacct",
        "submit": R.iso(now - 20.0),
        "start": R.iso(now - 10.0),
        "end": R.iso(now - 1.0),
    }


async def _wait_event(event: asyncio.Event) -> None:
    await asyncio.wait_for(event.wait(), timeout=5.0)


@pytest.mark.parametrize("order", ["forward", "reversed"])
async def test_two_targets_terminal_history_http_cli_mcp_restart(
    tmp_path, order
):
    raw = R.two_target_raw(tmp_path, pool_limit=8)
    transport1 = R.ScriptedManagedTransport(
        scheduler_id="42", cluster="testcluster"
    )
    env = await R.open_gateway(
        tmp_path, raw, transport1, open_targets=("rosi", "rosi2")
    )
    try:
        async with H.running_client(env.gw) as client:
            resp_a = await R.submit(client, "rosi", f"a-{order}")
            assert resp_a.status == 200, await resp_a.text()
            job_a = await resp_a.json()
            resp_b = await R.submit(client, "rosi2", f"b-{order}")
            assert resp_b.status == 200, await resp_b.text()
            job_b = await resp_b.json()
        store = env.gw.job_store
        terminal = jobcore.JobRecord(
            job_id=jobcore.new_job_id(),
            request_id="old-terminal",
            owner_client_id="A",
            target="rosi",
            kind="private",
            state=jobcore.TERMINAL,
            slurm_job_id="42",
            cluster="testcluster",
            terminal_reason="completed",
            charged=False,
            created_at=1.0,
            updated_at=2.0,
        )
        store.save_record(terminal)
        rec_a = store.load_record(job_a["job_id"])
        rec_b = store.load_record(job_b["job_id"])
        if order == "forward":
            rec_a.created_at, rec_b.created_at = 10.0, 20.0
        else:
            rec_a.created_at, rec_b.created_at = 20.0, 10.0
        store.save_record(rec_a)
        store.save_record(rec_b)
        terminal_id = terminal.job_id
    finally:
        await env.gw.stop()

    transport2 = R.ScriptedManagedTransport(
        scheduler_id="42", cluster="testcluster"
    )
    env2 = await R.open_gateway(
        tmp_path,
        raw,
        transport2,
        state_name="state",
        open_targets=("rosi", "rosi2"),
    )
    transport2.clear()
    try:
        async with H.running_client(env2.gw) as client:
            base = H.server_url(client)
            # Query via HTTP: only the second job's target transport is called.
            queried = await client.get(
                f"/v1/jobs/{job_b['job_id']}", headers=_auth()
            )
            assert queried.status == 200, await queried.text()
            assert transport2.ops("OBSERVE", "rosi2")
            assert transport2.ops("OBSERVE", "rosi") == []

            # MCP and CLI status read the same second job without touching the
            # first target.
            transport2.clear()
            mcp_status = await H.mcp_call(
                base,
                H.A_TOKEN,
                "computeMCP_job_status",
                {"job_id": job_b["job_id"]},
            )
            assert mcp_status["job_id"] == job_b["job_id"]
            assert transport2.ops("OBSERVE", "rosi") == []
            cli_status = await H.run_gatewayctl(
                base,
                H.A_TOKEN,
                env2.config_path,
                "--json",
                "job-status",
                job_b["job_id"],
            )
            assert cli_status.returncode == 0, cli_status.stderr
            assert json.loads(cli_status.stdout)["job_id"] == job_b["job_id"]
            assert transport2.ops("OBSERVE", "rosi") == []

            # Reconcile exactly the second job: still only its own transport.
            transport2.clear()
            report = await env2.gw.jobs.reconcile_job(job_b["job_id"])
            assert report.total == 1
            assert transport2.ops("OBSERVE", "rosi2")
            assert transport2.ops("OBSERVE", "rosi") == []

            # Legacy numeric scheduler strings refuse ambiguity (never
            # first-match across the two live jobs/terminal history).
            with pytest.raises(jobcore.AmbiguousJobMatch):
                await env2.gw.jobs.scheduler.query("42")
            with pytest.raises(jobcore.AmbiguousJobMatch):
                await env2.gw.jobs.scheduler.cancel("42")
            assert transport2.ops("CANCEL") == []

            # Stop the second job through HTTP: only its transport/cancel.
            transport2.clear()
            cancelled = await client.post(
                f"/v1/jobs/{job_b['job_id']}/cancel", headers=_auth()
            )
            assert cancelled.status == 200, await cancelled.text()
            body = await cancelled.json()
            assert body["state"] == jobcore.STOPPING
            assert transport2.scancel_calls == [("rosi2", "42")]
            assert transport2.ops("CANCEL", "rosi") == []
            assert transport2.ops("DETACH", "rosi") == []

            store2 = env2.gw.job_store
            final_a = store2.load_record(job_a["job_id"])
            final_b = store2.load_record(job_b["job_id"])
            final_t = store2.load_record(terminal_id)
            assert final_a.state == jobcore.PENDING
            assert final_a.charged is True
            assert final_a.slurm_job_id == "42"
            assert final_b.state == jobcore.STOPPING
            assert final_b.charged is True
            assert final_t.state == jobcore.TERMINAL
            assert final_t.charged is False
            assert env2.gw.quota.counted("A", "rosi") == 1
            assert env2.gw.quota.counted("A", "rosi2") == 1
    finally:
        await env2.gw.stop()


async def test_binding_mismatch_duplicate_stale_accounting_zero_cancel_positive_match(
    tmp_path,
):
    raw = R.managed_raw(tmp_path, pool_limit=2)
    transport = R.ScriptedManagedTransport(
        scheduler_id="42", cluster="testcluster"
    )
    env = await R.open_gateway(tmp_path, raw, transport)
    try:
        async with H.running_client(env.gw) as client:
            resp = await R.submit(client, "rosi", "mismatch-1")
            assert resp.status == 200, await resp.text()
            job = await resp.json()
            record = env.gw.job_store.load_record(job["job_id"])
            binding = {
                "managed_job_id": record.job_id,
                "partition": record.partition,
                "site_user": "agent",
                "cluster": "testcluster",
            }

            good = R.binding_row(
                env.gw.config.targets["rosi"],
                {**binding, "scheduler_id": record.slurm_job_id},
                state="COMPLETED",
                job_name=jobcore.managed_job_name(record.job_id),
                comment="ignored-comment",
            )
            # Same number/user/partition but foreign managed name: reject
            # without metadata/terminal transition/release or cancel.
            bad_name = dict(good, job_name="computemcp-foreign")
            transport.observe_result = lambda target, kwargs: R.result(
                "ok", "ok", [bad_name]
            )
            await env.gw.poll_jobs_once()
            held = env.gw.job_store.load_record(record.job_id)
            assert held.state != jobcore.TERMINAL
            assert held.charged is True
            assert held.scheduler_code == "binding_mismatch"
            assert held.terminal_reason is None
            public = await client.get(
                f"/v1/jobs/{record.job_id}", headers=_auth()
            )
            text = await public.text()
            assert "computemcp-foreign" not in text
            assert record.correlation_token not in text

            # Duplicate contradictory rows fail closed.
            second = dict(good, state="RUNNING")
            transport.observe_result = lambda target, kwargs: R.result(
                "ok", "ok", [good, second]
            )
            await env.gw.poll_jobs_once()
            held = env.gw.job_store.load_record(record.job_id)
            assert held.state != jobcore.TERMINAL
            assert held.charged is True

            # Stale accounting evidence is unavailable, not terminal/release.
            stale = dict(
                good,
                source="sacct",
                state="CANCELLED",
                submit="2000-01-01T00:00:00Z",
                start="2000-01-01T00:00:01Z",
                end="2000-01-01T00:00:02Z",
            )
            transport.observe_result = lambda target, kwargs: R.result(
                "ok", "ok", [stale]
            )
            await env.gw.poll_jobs_once()
            held = env.gw.job_store.load_record(record.job_id)
            assert held.state != jobcore.TERMINAL
            assert held.charged is True
            assert held.scheduler_status == "unavailable"
            assert held.scheduler_code == "accounting_unavailable"

            # Cancel with mismatched binding: no scancel, charge retained; the
            # helper request carries the persisted binding identity.
            transport.cancel_refuse = True
            refused = await client.post(
                f"/v1/jobs/{record.job_id}/cancel", headers=_auth()
            )
            assert refused.status >= 400
            assert transport.scancel_calls == []
            cancel_req = transport.ops("CANCEL", "rosi")[-1]
            assert "correlation_token" not in cancel_req
            assert cancel_req["partition"] == record.partition
            assert cancel_req["site_user"] == "agent"
            assert cancel_req["managed_job_id"] == record.job_id
            assert env.gw.job_store.load_record(record.job_id).charged is True

            # Positive matching evidence cancels, then terminals once.
            resp2 = await R.submit(client, "rosi", "match-2")
            assert resp2.status == 200, await resp2.text()
            job2 = await resp2.json()
            record2 = env.gw.job_store.load_record(job2["job_id"])
            transport.cancel_refuse = False
            transport.observe_result = lambda target, kwargs: R.result(
                "ok",
                "ok",
                [
                    R.binding_row(
                        target,
                        kwargs,
                        state="RUNNING",
                        scheduler_id=record2.slurm_job_id,
                        job_name=jobcore.managed_job_name(record2.job_id),
                        comment="ignored-comment",
                    )
                ],
            )
            await env.gw.poll_jobs_once()
            transport.clear()
            okay = await client.post(
                f"/v1/jobs/{record2.job_id}/cancel", headers=_auth()
            )
            assert okay.status == 200, await okay.text()
            assert transport.scancel_calls == [("rosi", "42")]
            public2 = await client.get(
                f"/v1/jobs/{record2.job_id}", headers=_auth()
            )
            assert public2.status == 200
            text2 = await public2.text()
            assert record2.correlation_token not in text2
            assert "comment" not in text2

            terminal_kwargs = {
                **binding,
                "managed_job_id": record2.job_id,
                "scheduler_id": record2.slurm_job_id,
            }
            terminal_squeue_row = R.binding_row(
                env.gw.config.targets["rosi"],
                terminal_kwargs,
                state="CANCELLED by 1000",
                job_name=jobcore.managed_job_name(record2.job_id),
                comment="ignored-comment",
            )
            transport.observe_result = lambda target, kwargs: R.result(
                "ok", "ok", [terminal_squeue_row]
            )
            await env.gw.poll_jobs_once()
            held2 = env.gw.job_store.load_record(record2.job_id)
            assert held2.state == jobcore.STOPPING
            assert held2.charged is True
            assert held2.scheduler_status == "unavailable"
            assert held2.scheduler_code == "accounting_unavailable"

            terminal_row = R.binding_row(
                env.gw.config.targets["rosi"],
                terminal_kwargs,
                state="CANCELLED by 1000",
                job_name=jobcore.managed_job_name(record2.job_id),
                comment="ignored-comment",
                **_sacct_timing(),
            )
            transport.observe_result = lambda target, kwargs: R.result(
                "ok", "ok", [terminal_row]
            )
            await env.gw.poll_jobs_once()
            done = env.gw.job_store.load_record(record2.job_id)
            assert done.state == jobcore.TERMINAL
            assert done.charged is False

            # Old helper capability fails closed: no numeric cancel, no release.
            transport.job_name_binding_v1 = False
            resp3 = await R.submit(client, "rosi", "old-helper")
            assert resp3.status == 200, await resp3.text()
            old_job = await resp3.json()
            transport.observe_result = None
            transport.scancel_calls.clear()
            await env.gw.poll_jobs_once()
            old_record = env.gw.job_store.load_record(old_job["job_id"])
            assert old_record.state != jobcore.TERMINAL
            assert old_record.charged is True
            assert old_record.scheduler_code == "unsupported_capability"
            refused_old = await client.post(
                f"/v1/jobs/{old_record.job_id}/cancel", headers=_auth()
            )
            assert refused_old.status >= 400
            assert transport.scancel_calls == []
            assert env.gw.job_store.load_record(old_record.job_id).charged is True
    finally:
        await env.gw.stop()


async def test_barrier_poll_stop_terminal_attach_no_revert_counters_exact(
    tmp_path,
):
    raw = R.managed_raw(tmp_path, pool_limit=3)
    transport = R.ScriptedManagedTransport(
        scheduler_id="42", cluster="testcluster"
    )
    observe_entered = asyncio.Event()
    observe_release = asyncio.Event()
    attach_entered = asyncio.Event()
    attach_release = asyncio.Event()
    mode = {"observe": "block", "block_state": "RUNNING"}

    async def blocking_observe(target, kwargs):
        if mode["observe"] == "block":
            observe_entered.set()
            await observe_release.wait()
            state = mode.get("block_state", "RUNNING")
        else:
            state = mode["observe"]
        row_overrides = (
            _sacct_timing()
            if jobcore.scheduler_state_is_terminal(state)
            else {}
        )
        return R.result(
            "ok",
            "ok",
            [R.binding_row(target, kwargs, state=state, **row_overrides)],
        )

    async def blocking_attach(target, kwargs):
        attach_entered.set()
        await attach_release.wait()
        return R.result(
            "ok",
            "ok",
            [
                {
                    "relay_endpoint": "127.0.0.1:4100",
                    "node": "n1",
                    "container_endpoint": "127.0.0.1:4101",
                }
            ],
        )

    transport.observe_result = blocking_observe
    transport.attach_result = blocking_attach
    env = await R.open_gateway(tmp_path, raw, transport)
    try:
        async with H.running_client(env.gw) as client:
            # 1. Poll awaits scheduler RUNNING; stop wins; late reply must not
            # revert STOPPING or publish an endpoint.
            resp = await R.submit(client, "rosi", "race-1")
            assert resp.status == 200, await resp.text()
            job_id = (await resp.json())["job_id"]
            poll_task = asyncio.create_task(
                client.get(f"/v1/jobs/{job_id}", headers=_auth())
            )
            await _wait_event(observe_entered)
            cancelled = await client.post(
                f"/v1/jobs/{job_id}/cancel", headers=_auth()
            )
            assert cancelled.status == 200, await cancelled.text()
            assert (await cancelled.json())["state"] == jobcore.STOPPING
            observe_release.set()
            polled = await poll_task
            assert polled.status == 200, await polled.text()
            assert (await polled.json())["state"] == jobcore.STOPPING
            current = env.gw.job_store.load_record(job_id)
            assert current.state == jobcore.STOPPING
            assert current.charged is True
            assert current.relay_endpoint is None
            assert transport.ops("ATTACH") == []
            assert transport.scancel_calls == [("rosi", "42")]

            # 2. Poll reaches STARTING, attach blocks, stop wins during attach;
            # readiness publication must reject and publish no endpoint.
            mode["observe"] = "RUNNING"
            observe_entered.clear()
            observe_release.clear()
            attach_entered.clear()
            attach_release.clear()
            resp2 = await R.submit(client, "rosi", "race-2")
            assert resp2.status == 200, await resp2.text()
            job2 = (await resp2.json())["job_id"]
            poll_task2 = asyncio.create_task(
                client.get(f"/v1/jobs/{job2}", headers=_auth())
            )
            await _wait_event(attach_entered)
            cancelled2 = await client.post(
                f"/v1/jobs/{job2}/cancel", headers=_auth()
            )
            assert cancelled2.status == 200, await cancelled2.text()
            attach_release.set()
            polled2 = await poll_task2
            assert polled2.status == 200, await polled2.text()
            assert (await polled2.json())["state"] == jobcore.STOPPING
            current2 = env.gw.job_store.load_record(job2)
            assert current2.state == jobcore.STOPPING
            assert current2.relay_endpoint is None
            assert current2.ready_at is None
            assert current2.charged is True
            assert transport.ops("CANCEL")[-1]["managed_job_id"] == job2

            # 3. Poll awaits a late terminal reply while stop sets STOPPING.
            # The stale observation cannot revert/cancel; a fresh poll applies
            # the definitive terminal evidence and releases once.
            mode["observe"] = "block"
            mode["block_state"] = "CANCELLED by 1000"
            observe_entered.clear()
            observe_release.clear()
            resp3 = await R.submit(client, "rosi", "race-3")
            assert resp3.status == 200, await resp3.text()
            job3 = (await resp3.json())["job_id"]
            poll_task3 = asyncio.create_task(
                client.get(f"/v1/jobs/{job3}", headers=_auth())
            )
            await _wait_event(observe_entered)
            cancelled3 = await client.post(
                f"/v1/jobs/{job3}/cancel", headers=_auth()
            )
            assert cancelled3.status == 200, await cancelled3.text()
            observe_release.set()
            polled3 = await poll_task3
            assert polled3.status == 200, await polled3.text()
            held3 = env.gw.job_store.load_record(job3)
            assert held3.state == jobcore.STOPPING
            assert held3.charged is True
            # Fresh observation (forced through the gateway HTTP status path).
            mode["observe"] = "CANCELLED by 1000"
            env.gw._job_last_polled.pop(job3, None)
            fresh = await client.get(
                f"/v1/jobs/{job3}", headers=_auth()
            )
            assert fresh.status == 200, await fresh.text()
            done3 = env.gw.job_store.load_record(job3)
            assert done3.state == jobcore.TERMINAL
            assert done3.charged is False
            # Terminal is absorbing: another forced status read is a no-op.
            env.gw._job_last_polled.pop(job3, None)
            await client.get(f"/v1/jobs/{job3}", headers=_auth())
            assert env.gw.job_store.load_record(job3).charged is False

            active = [
                record
                for record in env.gw.job_store.scan()
                if record.state != jobcore.TERMINAL
            ]
            assert sorted(record.job_id for record in active) == sorted(
                [job_id, job2]
            )
            assert all(record.state == jobcore.STOPPING for record in active)
            assert all(record.charged for record in active)
            usage = jobcore.usage_report(
                env.gw.policy_snapshot,
                env.gw.job_store.snapshot(),
                "A",
                "rosi",
            )
            assert usage["target"]["used"] == 2
            assert usage["target"]["remaining"] == 6
            # Cancellation never dispatched more than once per stopped job.
            cancelled_ids = [
                kwargs["managed_job_id"]
                for kwargs in transport.ops("CANCEL")
            ]
            assert cancelled_ids == [job_id, job2, job3]
    finally:
        await env.gw.stop()


def _acct_row(record, *, state="COMPLETED", source="sacct", **overrides):
    row = {
        "source": source,
        "scheduler_id": record.slurm_job_id,
        "state": state,
        "partition": record.partition,
        "account": "proj",
        "user": "agent",
        "elapsed": "00:01:00",
        "exit_code": "0:0",
        "submit": R.iso(time.time() - 20),
        "start": R.iso(time.time() - 10),
        "end": R.iso(time.time() - 1),
        "job_name": jobcore.managed_job_name(record.job_id),
        "comment": record.correlation_token,
        "cluster": "testcluster",
    }
    row.update(overrides)
    return R.v2_row(row)


def _offset_iso(ts: float, hours: int) -> str:
    tz = timezone(timedelta(hours=hours))
    return datetime.fromtimestamp(ts, tz=tz).isoformat()


async def test_timezone_unknown_cancelled_before_start_lifecycle_inspection_parity(
    tmp_path, monkeypatch
):
    raw = R.managed_raw(tmp_path, pool_limit=20)
    transport = R.ScriptedManagedTransport(
        scheduler_id="42", cluster="testcluster"
    )
    env = await R.open_gateway(tmp_path, raw, transport)
    try:
        async with H.running_client(env.gw) as client:
            now = time.time()
            cases = [
                (
                    "valid",
                    {
                        "submit": _offset_iso(now - 20, 0).replace("+00:00", "Z"),
                        "start": _offset_iso(now - 10, 0).replace("+00:00", "Z"),
                        "end": _offset_iso(now - 1, 0).replace("+00:00", "Z"),
                    },
                    True,
                    True,
                ),
                (
                    "non_utc_offsets",
                    {
                        "submit": _offset_iso(now - 20, -5),
                        "start": _offset_iso(now - 10, -4),
                        "end": _offset_iso(now - 1, -5),
                    },
                    True,
                    True,
                ),
                (
                    "cancelled_before_start",
                    {
                        "state": "CANCELLED by 1000",
                        "submit": R.iso(now - 20),
                        "start": None,
                        "end": R.iso(now - 1),
                    },
                    True,
                    True,
                ),
                (
                    "unknown_start",
                    {"start": "Unknown"},
                    False,
                    False,
                ),
                (
                    "unknown_end",
                    {"end": "Unknown"},
                    False,
                    False,
                ),
                (
                    "zone_less_local_time",
                    {
                        "submit": datetime.fromtimestamp(
                            now - 20, tz=timezone.utc
                        ).strftime("%Y-%m-%d %H:%M:%S"),
                        "start": datetime.fromtimestamp(
                            now - 10, tz=timezone.utc
                        ).strftime("%Y-%m-%d %H:%M:%S"),
                        "end": datetime.fromtimestamp(
                            now - 1, tz=timezone.utc
                        ).strftime("%Y-%m-%d %H:%M:%S"),
                    },
                    False,
                    False,
                ),
                (
                    "ignored_foreign_comment",
                    {"comment": "cmcp-foreign-token"},
                    True,
                    True,
                ),
                (
                    "reused_id_foreign_name",
                    {"job_name": "computemcp-job-deadbeef"},
                    False,
                    False,
                ),
            ]
            for index, (name, overrides, expect_available, expect_terminal) in enumerate(cases):
                resp = await R.submit(client, "rosi", f"t8-{index}")
                assert resp.status == 200, await resp.text()
                job_id = (await resp.json())["job_id"]
                record = env.gw.job_store.load_record(job_id)
                row = _acct_row(record, **overrides)

                # Inspection accounting through HTTP.
                transport.inspect_records["accounting"] = [row]
                inspected = await client.post(
                    "/v1/targets/rosi/slurm",
                    headers=_auth(),
                    json={"operation": "accounting", "job_id": job_id},
                )
                assert inspected.status == 200, (name, await inspected.text())
                page = await inspected.json()
                assert page["unavailable"] is not expect_available, name
                if expect_available:
                    assert len(page["rows"]) == 1, name
                    assert "comment" not in page["rows"][0], name
                    assert record.correlation_token not in json.dumps(page), name
                else:
                    assert page["rows"] == [], name

                # Lifecycle observation through HTTP status read.
                transport.observe_result = lambda target, kwargs, r=row: R.result(
                    "ok", "ok", [r]
                )
                polled = await client.get(
                    f"/v1/jobs/{job_id}", headers=_auth()
                )
                assert polled.status == 200, (name, await polled.text())
                current = env.gw.job_store.load_record(job_id)
                assert (current.state == jobcore.TERMINAL) is expect_terminal, (
                    name,
                    current.state,
                    current.scheduler_status,
                    current.scheduler_code,
                )
                if expect_terminal:
                    assert current.charged is False, name
                    assert env.gw.quota.counted("A", "rosi") == 0, name
                else:
                    assert current.charged is True, name
                    assert current.scheduler_status in (
                        "unavailable",
                        "inconclusive",
                    ), (name, current.scheduler_status)
    finally:
        await env.gw.stop()


async def test_cli_mcp_preview_status_unavailable_admission_blocked(
    tmp_path,
):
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
        missing_id = jobcore.new_job_id()
        missing_dir = store.jobs_dir / missing_id
        missing_dir.mkdir()
        try:
            async with Q.running_client(env.gw) as client:
                base = Q.server_url(client)
                # CLI JSON status/preview surface the unavailable snapshot.
                status_cli = await H.run_gatewayctl(
                    base,
                    "token-alpaka",
                    written.config_path,
                    "--json",
                    "status",
                )
                assert status_cli.returncode == 0, status_cli.stderr
                status_body = json.loads(status_cli.stdout)
                target_status = next(
                    t for t in status_body["targets"] if t["name"] == "rosi"
                )
                assert target_status["usage"] == {
                    "unavailable": True,
                    "code": "state_corrupt",
                }
                cli_preview = await H.run_gatewayctl(
                    base,
                    "token-alpaka",
                    written.config_path,
                    "--json",
                    "target-sbatch",
                    "rosi",
                    "--queue",
                    "gpu-v100",
                    "--environment",
                    "development",
                    "--dry-run",
                )
                assert cli_preview.returncode == 0, cli_preview.stderr
                cli_body = json.loads(cli_preview.stdout)
                assert cli_body["quota_available"] is False
                assert cli_body["quota_remaining"] == {
                    "unavailable": True,
                    "code": "state_corrupt",
                }
                assert cli_body["usage"] == {
                    "unavailable": True,
                    "code": "state_corrupt",
                }
                # Non-JSON CLI status/preview surface the unavailable reason
                # and fail-closed admission instead of dangling empty blocks.
                status_text = await H.run_gatewayctl(
                    base,
                    "token-alpaka",
                    written.config_path,
                    "status",
                )
                assert status_text.returncode == 0, status_text.stderr
                assert "usage (rosi):" in status_text.stdout
                assert (
                    "unavailable: true code=state_corrupt"
                    in status_text.stdout
                )
                preview_text = await H.run_gatewayctl(
                    base,
                    "token-alpaka",
                    written.config_path,
                    "target-sbatch",
                    "rosi",
                    "--queue",
                    "gpu-v100",
                    "--environment",
                    "development",
                    "--dry-run",
                )
                assert preview_text.returncode == 0, preview_text.stderr
                assert "quota_available: false" in preview_text.stdout
                assert (
                    "quota_remaining: unavailable code=state_corrupt"
                    in preview_text.stdout
                )
                assert (
                    "admission blocked (fail closed until state is reconciled)"
                    in preview_text.stdout
                )
                # MCP preview/status return the same unavailable shape.
                mcp_status = await H.mcp_call(
                    base,
                    "token-alpaka",
                    "computeMCP_status",
                    {"target": "rosi"},
                )
                assert mcp_status["usage"] == {
                    "unavailable": True,
                    "code": "state_corrupt",
                }
                mcp_preview = await H.mcp_call(
                    base,
                    "token-alpaka",
                    "computeMCP_job_preview",
                    {
                        "target": "rosi",
                        "queue": "gpu-v100",
                        "environment": "development",
                    },
                )
                assert mcp_preview["quota_available"] is False
                assert mcp_preview["quota_remaining"] == {
                    "unavailable": True,
                    "code": "state_corrupt",
                }
                # Admission is denied until the store is reconciled.
                denied = await client.post(
                    "/v1/targets/rosi/sbatch",
                    headers=Q.auth("token-alpaka"),
                    json={
                        "queue": "gpu-v100",
                        "environment": "development",
                        "request_id": "cli-corrupt",
                    },
                )
                assert denied.status == 503, await denied.text()
                assert (await denied.json())["code"] == "state_corrupt"
        finally:
            missing_dir.rmdir()
    finally:
        await env.gw.stop()
