# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Helper and gateway regressions through the real bundled helper and FakeSlurm.

Real squeue rows, nodelists, arrays and attach; missing-ID accounting fallback,
state normalization, requeue/unavailable and release once; stdout/stderr
separation, ack ambiguity, estimate and timeout are exercised through the real
Gateway HTTP routes and real shell-helper parser against the stateful FakeSlurm
scheduler; no live cluster is contacted.
"""

from __future__ import annotations

import asyncio
import datetime
import getpass
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

import i1_helpers as H
from compute_mcp import jobs as jobcore
from compute_mcp.bundle import (
    InspectFilters,
    InspectRequest,
    SlurmOpsTransport,
)
from compute_mcp.config import load_config
from compute_mcp.gateway import Gateway

SINFO_OUTPUT = (
    "gpu-node1|gpu-long*|up|01:00:00|2|idle|96|256000|gpu:a100:4|gpu,volta\n"
    "gpu-node2|gpu-debug|up|00:30:00|1|allocated|24|64000|gpu:a100:1|gpu\n"
)


async def _setup(root: Path, fake_slurm, *, mutate=None, tools_dir=None):
    root.mkdir(parents=True, exist_ok=True)
    H.default_fake_slurm_partitions(fake_slurm)
    if tools_dir is None:
        tools_dir = H.make_clean_tools(root, fake_slurm)
    bundle_dir = H.make_managed_bundle_with_stub(root)
    raw = H.managed_raw(root / "storage")
    raw["clients"]["A"]["access"]["rosi"]["max-jobs"] = 8
    raw["resource_pools"]["rosi-pool"]["max-active-jobs"] = 8
    raw["resource_pools"]["rosi-pool"]["max-submissions-per-minute"] = 100
    raw["resource_pools"]["rosi-pool"]["max-tests-per-minute"] = 50
    target = raw["targets"]["rosi"]
    target["user"] = getpass.getuser()
    target["cluster_id"] = "testcluster"
    target["bundle"]["deploy-dir"] = str(bundle_dir)
    target["job_transport"] = "direct"
    if mutate is not None:
        mutate(raw)
    config_path = root / "config.toml"
    H.write_config(config_path, raw)
    cfg = load_config(config_path)
    runner = H.LocalHelperRunner(cwd=bundle_dir)
    transport = SlurmOpsTransport(
        cfg.targets["rosi"],
        helper_runner=runner,
        deploy_dir=str(bundle_dir),
        tools_dir=str(tools_dir),
        timeout=30.0,
    )
    gw = Gateway(
        cfg,
        state_root=root / "state",
        slurm_transport=transport,
        job_poll_interval=3600.0,
        job_poll_steady_interval=3600.0,
    )

    async def opener(target_cfg, route, factor=None, generation=0):
        return H.ManagedTunnel(
            mux=None, route=route, deploy_dir=str(bundle_dir)
        )

    gw.route_opener = opener
    await gw.open_target("rosi")
    gw._job_last_cycle = gw._job_clock() + 10**6
    return SimpleNamespace(
        gw=gw,
        cfg=cfg,
        raw=raw,
        config_path=config_path,
        bundle_dir=bundle_dir,
        tools_dir=tools_dir,
        runner=runner,
        root=root,
    )


async def _submit_http(client, request_id: str, queue: str = "short"):
    return await client.post(
        "/v1/targets/rosi/sbatch",
        headers=H.auth(H.A_TOKEN),
        json={"queue": queue, "request_id": request_id},
    )


def _sbatch_records(fake_slurm, *, real: bool):
    return [
        rec
        for rec in fake_slurm.records("sbatch")
        if rec.test_only != real
    ]


def _binding_line(record, state: str) -> str:
    return (
        f"{record.slurm_job_id}\x1f{state}\x1f{record.partition}\x1f"
        f"{jobcore.managed_job_name(record.job_id)}\x1f{getpass.getuser()}\n"
    )


def _squeue_row(
    sid, state, reason, nodelist, start, name, user, partition, comment=""
):
    return (
        f"{sid}\x1f{state}\x1f{partition}\x1f{name}\x1f{user}\x1f4\x1f2\x1f0:05\x1f{reason}\x1f"
        f"{nodelist}\x1f{start}\x1f{comment}"
    )


async def test_real_helper_rows_projection_arrays_and_managed_attach(
    tmp_path, fake_slurm_env
):
    fake_slurm = fake_slurm_env
    env = await _setup(tmp_path / "env", fake_slurm)
    try:
        async with H.running_client(env.gw) as client:
            job_ids = []
            for index in range(3):
                resp = await _submit_http(client, f"proj-{index}")
                assert resp.status == 200, await resp.text()
                job_ids.append((await resp.json())["job_id"])
            records = [
                env.gw.job_store.load_record(job_id)
                for job_id in job_ids
            ]
            user = getpass.getuser()
            lines = [
                _squeue_row(
                    records[0].slurm_job_id,
                    "PENDING",
                    "(Resources)",
                    "",
                    "2026-12-18T12:00:00",
                    jobcore.managed_job_name(records[0].job_id),
                    user,
                    records[0].partition,
                    comment="ignored-comment",
                ),
                _squeue_row(
                    records[1].slurm_job_id,
                    "RUNNING",
                    "None",
                    "gpu[01-02,06]",
                    "2026-12-18T12:00:00",
                    jobcore.managed_job_name(records[1].job_id),
                    user,
                    records[1].partition,
                    comment="ignored-comment",
                ),
                _squeue_row(
                    records[2].slurm_job_id,
                    "COMPLETING",
                    "None",
                    "gpu[01-02],gpu06",
                    "N/A",
                    jobcore.managed_job_name(records[2].job_id),
                    user,
                    records[2].partition,
                    comment="ignored-comment",
                ),
                # Unrelated array rows owned by the same site user must not
                # break parsing/projection or leak as managed records.
                f"999001_1\x1fRUNNING\x1f{records[0].partition}\x1fother-array\x1f{user}\x1f"
                "1\x1f1\x1f0:01\x1fNone\x1fgpu01\x1fUnknown\x1f",
                f"999001_[1-9]\x1fPENDING\x1f{records[0].partition}\x1farray-job\x1f{user}\x1f"
                "1\x1f1\x1f0:00\x1f(Priority)\x1f\x1fUnknown\x1f",
            ]
            fake_slurm.set_command_behavior(
                "squeue",
                mode="raw",
                stdout="\n".join(lines) + "\n",
                stderr="",
                exit_code=0,
            )
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=H.auth(H.A_TOKEN),
                json={"operation": "jobs"},
            )
            assert resp.status == 200, await resp.text()
            page = await resp.json()
            assert page["unavailable"] is False
            rows = {row["scheduler_id"]: row for row in page["rows"]}
            sids = [record.slurm_job_id for record in records]
            assert sorted(rows) == sorted(sids)
            pending = rows[records[0].slurm_job_id]
            assert pending["managed_job_id"] == records[0].job_id
            assert pending["state"] == "PENDING"
            assert pending["reason"] == "Resources"
            assert pending["nodelist"] is None
            assert pending["estimated_start"] == "2026-12-18T12:00:00Z"
            running = rows[records[1].slurm_job_id]
            assert running["state"] == "RUNNING"
            assert running["nodelist"] == "gpu[01-02,06]"
            completing = rows[records[2].slurm_job_id]
            assert completing["state"] == "COMPLETING"
            assert completing["nodelist"] == "gpu[01-02],gpu06"
            dumped = json.dumps(page)
            assert "correlation_token" not in dumped
            assert "scheduler_binding" not in dumped
            assert "other-array" not in dumped
            assert "array-job" not in dumped

            # The managed job progresses through real-helper OBSERVE (binding
            # projection) to typed ATTACH/readiness.
            fake_slurm.clear_command_behavior("squeue")
            target_sid = records[1].slurm_job_id
            result = fake_slurm.run("slurmctl", "set-state", target_sid, "RUNNING")
            assert result.returncode == 0, result.stderr
            await env.gw.poll_jobs_once()
            ready = env.gw.job_store.load_record(records[1].job_id)
            assert ready.state == jobcore.READY
            assert ready.charged is True
            assert ready.node == "127.0.0.1"
            assert ready.relay_endpoint == "127.0.0.1:43210"
            assert ready.container_endpoint.endswith(":43210")
            ops = [
                json.loads(call["stdin"]).get("op")
                for call in env.runner.calls
            ]
            assert "OBSERVE" in ops and "ATTACH" in ops
    finally:
        await env.gw.stop()


async def test_real_helper_missing_id_sacct_fallback_states_requeue_failure_release_next_slot(
    tmp_path, fake_slurm_env
):
    fake_slurm = fake_slurm_env

    def limit_one(raw):
        raw["resource_pools"]["rosi-pool"]["max-active-jobs"] = 1
        raw["clients"]["A"]["access"]["rosi"]["max-jobs"] = 2

    env = await _setup(tmp_path / "env", fake_slurm, mutate=limit_one)
    tools_dir = env.tools_dir
    try:
        async with H.running_client(env.gw) as client:
            resp = await _submit_http(client, "state-0")
            assert resp.status == 200, await resp.text()
            record = env.gw.job_store.load_record(
                (await resp.json())["job_id"]
            )

            # REQUEUED stays charged and blocks the single slot.
            fake_slurm.set_command_behavior(
                "squeue",
                mode="raw",
                stdout=_binding_line(record, "REQUEUED"),
                stderr="",
                exit_code=0,
            )
            await env.gw.poll_jobs_once()
            requeued = env.gw.job_store.load_record(record.job_id)
            assert requeued.state != jobcore.TERMINAL
            assert requeued.charged is True
            denied = await _submit_http(client, "blocked-requeue")
            assert denied.status == 409

            # CANCELLED by UID / DEADLINE / BOOT_FAIL all release exactly once
            # and the next submission claims the freed slot.  A terminal squeue
            # row falls back to accounting timing, so supply matching rows.
            def _terminal_accounting(rec, state):
                now = datetime.datetime.now(datetime.timezone.utc)

                def stamp(seconds):
                    return (now - datetime.timedelta(seconds=seconds)).strftime(
                        "%Y-%m-%dT%H:%M:%SZ"
                    )

                return [
                    {
                        "JobID": rec.slurm_job_id,
                        "State": state,
                        "Partition": rec.partition,
                        "Account": "proj",
                        "User": getpass.getuser(),
                        "JobName": jobcore.managed_job_name(rec.job_id),
                        "Cluster": "testcluster",
                        "Submit": stamp(20),
                        "Start": stamp(10),
                        "End": stamp(1),
                    }
                ]

            for index, raw_state in enumerate(
                ("CANCELLED by 1000", "DEADLINE", "BOOT_FAIL", "REVOKED")
            ):
                fake_slurm.configure(
                    accounting_rows=_terminal_accounting(record, raw_state)
                )
                fake_slurm.set_command_behavior(
                    "squeue",
                    mode="raw",
                    stdout=_binding_line(record, raw_state),
                    stderr="",
                    exit_code=0,
                )
                await env.gw.poll_jobs_once()
                done = env.gw.job_store.load_record(record.job_id)
                assert done.state == jobcore.TERMINAL, raw_state
                assert done.charged is False
                assert env.gw.quota.counted("A", "rosi") == 0
                await env.gw.poll_jobs_once()
                assert env.gw.job_store.load_record(record.job_id).charged is False
                resp = await _submit_http(client, f"state-{index + 1}")
                assert resp.status == 200, await resp.text()
                record = env.gw.job_store.load_record(
                    (await resp.json())["job_id"]
                )

            fake_slurm.configure(accounting_rows=[])
            # Controller failure is unavailable, distinct from a terminal state;
            # charge retained and the slot stays blocked.
            fake_slurm.set_command_behavior(
                "squeue",
                mode="raw",
                stdout="",
                stderr="slurm_load_jobs error: Socket timed out on send/recv operation\n",
                exit_code=1,
            )
            await env.gw.poll_jobs_once()
            held = env.gw.job_store.load_record(record.job_id)
            assert held.state != jobcore.TERMINAL
            assert held.charged is True
            assert held.scheduler_status == "unavailable"
            assert held.scheduler_code == "scheduler_unavailable"
            denied = await _submit_http(client, "blocked-controller")
            assert denied.status == 409

            # Purged/missing-ID squeue response falls back to bounded sacct;
            # an empty accounting result is delayed evidence, not terminal.
            fake_slurm.set_command_behavior(
                "squeue",
                mode="raw",
                stdout="",
                stderr="slurm_load_jobs error: Invalid job id specified\n",
                exit_code=1,
            )
            fake_slurm.set_command_behavior(
                "sacct", mode="raw", stdout="", stderr="", exit_code=0
            )
            await env.gw.poll_jobs_once()
            delayed = env.gw.job_store.load_record(record.job_id)
            assert delayed.state != jobcore.TERMINAL
            assert delayed.charged is True
            assert delayed.scheduler_status in ("inconclusive", "unavailable")
            assert delayed.scheduler_code in (
                "binding_not_found",
                "accounting_unavailable",
            )
            denied = await _submit_http(client, "blocked-delayed")
            assert denied.status == 409

            # Cancellation by UID through squeue releases once, then the next
            # job claims the slot.
            fake_slurm.clear_command_behavior("sacct")
            fake_slurm.configure(
                accounting_rows=_terminal_accounting(record, "CANCELLED by 1000")
            )
            fake_slurm.set_command_behavior(
                "squeue",
                mode="raw",
                stdout=_binding_line(record, "CANCELLED by 1000"),
                stderr="",
                exit_code=0,
            )
            await env.gw.poll_jobs_once()
            terminal = env.gw.job_store.load_record(record.job_id)
            assert terminal.state == jobcore.TERMINAL
            assert terminal.charged is False
            resp = await _submit_http(client, "state-fallback")
            assert resp.status == 200, await resp.text()
            record = env.gw.job_store.load_record(
                (await resp.json())["job_id"]
            )

            # Missing-ID nonzero -> bounded sacct fallback for a purged job.
            fake_slurm.configure(accounting_rows=[])
            sid = record.slurm_job_id
            set_state = fake_slurm.run("slurmctl", "set-state", sid, "CANCELLED")
            assert set_state.returncode == 0, set_state.stderr
            fake_slurm.set_command_behavior(
                "squeue",
                mode="raw",
                stdout="",
                stderr="slurm_load_jobs error: Invalid job id specified\n",
                exit_code=1,
            )
            sacct_before = len(fake_slurm.records("sacct"))
            result = fake_slurm.run(
                "slurmctl", "set-state", sid, "CANCELLED"
            )
            assert result.returncode == 0
            await env.gw.poll_jobs_once()
            purged = env.gw.job_store.load_record(record.job_id)
            assert purged.state == jobcore.TERMINAL, purged.scheduler_code
            assert purged.charged is False
            sacct_calls = fake_slurm.records("sacct")[sacct_before:]
            assert any(
                "JobID,State,Partition,Account,User,JobName,Cluster,Submit,Start,End"
                in " ".join(rec.argv)
                for rec in sacct_calls
            ), [rec.argv for rec in sacct_calls]
            resp = await _submit_http(client, "after-purged")
            assert resp.status == 200, await resp.text()
            assert env.gw.job_store.load_record(
                (await resp.json())["job_id"]
            ).charged is True
            ops = [
                json.loads(call["stdin"]).get("op")
                for call in env.runner.calls
            ]
            assert "CANCEL" not in ops
    finally:
        await env.gw.stop()


def _variant_accounting_rows(record, *, timed_out=None):
    now = datetime.datetime.now(datetime.timezone.utc)

    def stamp(seconds):
        return (now - datetime.timedelta(seconds=seconds)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )

    row = {
        "JobID": record.slurm_job_id,
        "State": "COMPLETED",
        "Partition": record.partition,
        "Account": "proj",
        "User": getpass.getuser(),
        "Elapsed": "00:01:00",
        "ExitCode": "0:0",
        "JobName": jobcore.managed_job_name(record.job_id),
        "Comment": "",
        "Cluster": "testcluster",
        "NodeList": "fake-node",
        "DerivedExitCode": "0:0",
        "Reason": "",
        "Submit": stamp(20),
        "Start": stamp(10),
        "End": stamp(1),
    }
    if timed_out is not None:
        row["TimedOut"] = timed_out
    return [row]


async def test_real_helper_accounting_variant_reaches_gateway_and_direct_transport(
    tmp_path, fake_slurm_env
):
    fake_slurm = fake_slurm_env
    env = await _setup(tmp_path / "env", fake_slurm)
    target = env.cfg.targets["rosi"]
    try:
        async with H.running_client(env.gw) as client:
            resp = await _submit_http(client, "variant-timed-out")
            assert resp.status == 200, await resp.text()
            rec_timed = env.gw.job_store.load_record(
                (await resp.json())["job_id"]
            )
            fake_slurm.set_sacct_timed_out_supported(True)
            fake_slurm.set_accounting_rows(
                _variant_accounting_rows(rec_timed, timed_out="1")
            )
            response = await client.post(
                "/v1/targets/rosi/slurm",
                headers=H.auth(H.A_TOKEN),
                json={
                    "operation": "accounting",
                    "job_id": rec_timed.job_id,
                },
            )
            assert response.status == 200, await response.text()
            page = await response.json()
            assert page["unavailable"] is False, page
            assert page["rows"][0]["timed_out"] is True
            direct = await env.gw.slurm_transport.inspect(
                target,
                InspectRequest(
                    request_id="variant-direct-timed",
                    op="INSPECT",
                    kind="accounting",
                    filters=InspectFilters(
                        managed_job_id=rec_timed.job_id,
                        scheduler_id=rec_timed.slurm_job_id,
                        cluster="testcluster",
                    ),
                ),
            )
            assert direct.status == "ok", direct
            assert direct.sacct_field_variant == "timed_out"
            assert direct.to_dict()["sacct_field_variant"] == "timed_out"

            fake_slurm.set_sacct_timed_out_supported(False)
            fake_slurm.set_accounting_rows(
                _variant_accounting_rows(rec_timed)
            )
            resp = await _submit_http(client, "variant-base")
            assert resp.status == 200, await resp.text()
            rec_base = env.gw.job_store.load_record(
                (await resp.json())["job_id"]
            )
            fake_slurm.set_accounting_rows(
                _variant_accounting_rows(rec_base)
            )
            response = await client.post(
                "/v1/targets/rosi/slurm",
                headers=H.auth(H.A_TOKEN),
                json={
                    "operation": "accounting",
                    "job_id": rec_base.job_id,
                },
            )
            assert response.status == 200, await response.text()
            base_page = await response.json()
            assert base_page["unavailable"] is False, base_page
            assert "timed_out" not in base_page["rows"][0]
            direct_base = await env.gw.slurm_transport.inspect(
                target,
                InspectRequest(
                    request_id="variant-direct-base",
                    op="INSPECT",
                    kind="accounting",
                    filters=InspectFilters(
                        managed_job_id=rec_base.job_id,
                        scheduler_id=rec_base.slurm_job_id,
                        cluster="testcluster",
                    ),
                ),
            )
            assert direct_base.status == "ok", direct_base
            assert direct_base.sacct_field_variant == "base"
            assert direct_base.to_dict()["sacct_field_variant"] == "base"

            sacct_calls = fake_slurm.records("sacct")
            format_args = [
                " ".join(rec.argv)
                for rec in sacct_calls
                if "--format=" in " ".join(rec.argv)
            ]
            assert any("TimedOut" in args for args in format_args)
            assert any("TimedOut" not in args for args in format_args)
    finally:
        await env.gw.stop()


async def test_real_helper_stdout_stderr_separation_ack_estimate_timeout(
    tmp_path, fake_slurm_env
):
    fake_slurm = fake_slurm_env
    tools_dir = H.make_clean_tools(tmp_path / "tools", fake_slurm)
    env = await _setup(
        tmp_path / "env", fake_slurm, tools_dir=tools_dir
    )
    try:
        async with H.running_client(env.gw) as client:
            # Warnings on stderr before and after exactly one valid stdout id
            # never turn a successful submission into an unknown outcome.
            real_before = len(_sbatch_records(fake_slurm, real=True))
            fake_slurm.set_command_behavior(
                "sbatch",
                mode="raw",
                stdout="55555;testcluster\n",
                stderr=(
                    "sbatch: warning: site wrapper pre\n"
                    "55556;not-an-ack\n"
                    "sbatch: warning: site wrapper post\n"
                ),
                exit_code=0,
            )
            resp = await _submit_http(client, "ack-good")
            assert resp.status == 200, await resp.text()
            record = env.gw.job_store.load_record(
                (await resp.json())["job_id"]
            )
            assert record.slurm_job_id == "55555"
            assert record.cluster == "testcluster"
            assert len(_sbatch_records(fake_slurm, real=True)) == real_before + 1

            # Multiple stdout ids are conflicting -> inconclusive/unknown, no
            # retry, exactly one sbatch invocation.
            fake_slurm.set_command_behavior(
                "sbatch",
                mode="raw",
                stdout="55556;testcluster\n55557;testcluster\n",
                stderr="sbatch: warning: noisy wrapper\n",
                exit_code=0,
            )
            real_before = len(_sbatch_records(fake_slurm, real=True))
            multi = await _submit_http(client, "ack-multi")
            assert multi.status == 503, await multi.text()
            assert len(_sbatch_records(fake_slurm, real=True)) == real_before + 1
            multi_record = next(
                rec
                for rec in env.gw.job_store.scan()
                if rec.request_id == "ack-multi"
            )
            assert multi_record.state == jobcore.SUBMISSION_UNKNOWN
            assert multi_record.charged is True
            # Replaying the same request id returns the uncertain record and
            # never invokes sbatch again.
            replay = await _submit_http(client, "ack-multi")
            assert replay.status == 200, await replay.text()
            assert (await replay.json())["job_id"] == multi_record.job_id
            assert len(_sbatch_records(fake_slurm, real=True)) == real_before + 1

            # Non-parsable stdout ack is inconclusive, not a retry trigger.
            fake_slurm.set_command_behavior(
                "sbatch",
                mode="raw",
                stdout="Submitted batch job 55558\n",
                stderr="sbatch: warning: harmless\n",
                exit_code=0,
            )
            real_before = len(_sbatch_records(fake_slurm, real=True))
            malformed = await _submit_http(client, "ack-malformed")
            assert malformed.status == 503, await malformed.text()
            assert len(_sbatch_records(fake_slurm, real=True)) == real_before + 1

            # Noisy stderr under backpressure is drained concurrently with the
            # valid stdout ack and a single sbatch invocation.
            fake_slurm.set_command_behavior(
                "sbatch",
                mode="huge_stderr",
                stdout="55559;testcluster\n",
                size=100000,
                exit_code=0,
            )
            real_before = len(_sbatch_records(fake_slurm, real=True))
            noisy = await _submit_http(client, "ack-noisy")
            assert noisy.status == 200, await noisy.text()
            noisy_record = env.gw.job_store.load_record(
                (await noisy.json())["job_id"]
            )
            assert noisy_record.slurm_job_id == "55559"
            assert len(_sbatch_records(fake_slurm, real=True)) == real_before + 1

            # Successful inspection with a stderr warning still parses stdout.
            fake_slurm.set_command_behavior(
                "sinfo",
                mode="raw",
                stdout=SINFO_OUTPUT,
                stderr="sinfo: warning: site wrapper notice\n",
                exit_code=0,
            )
            sinfo_before = len(fake_slurm.records("sinfo"))
            inspect = await client.post(
                "/v1/targets/rosi/slurm",
                headers=H.auth(H.A_TOKEN),
                json={"operation": "partitions"},
            )
            assert inspect.status == 200, await inspect.text()
            inspect_body = await inspect.json()
            assert inspect_body["unavailable"] is False
            assert inspect_body["rows"]
            assert len(fake_slurm.records("sinfo")) == sinfo_before + 1

    finally:
        await env.gw.stop()


async def test_test_only_estimate_gateway_propagation(
    tmp_path, fake_slurm_env
):
    fake_slurm = fake_slurm_env
    env = await _setup(tmp_path / "env", fake_slurm)
    try:
        async with H.running_client(env.gw) as client:
            raw = env.raw
            raw["targets"]["rosi"]["queues"]["short"]["test"][
                "min-interval-seconds"
            ] = 0
            H.write_config(env.config_path, raw)
            await env.gw.apply_config(load_config(env.config_path))
            expected_epoch = int(
                datetime.datetime(
                    2026, 12, 17, 12, 0, 0, tzinfo=datetime.timezone.utc
                ).timestamp()
            )
            fake_slurm.set_command_behavior(
                "sbatch",
                mode="raw",
                stdout="sbatch: Job 4242 to start at 2026-12-17T12:00:00\n",
                stderr="sbatch: warning: test-only wrapper notice\n",
                exit_code=0,
            )
            tested = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=H.auth(H.A_TOKEN),
                json={"queue": "short"},
            )
            assert tested.status == 200, await tested.text()
            test_body = await tested.json()
            assert test_body["status"] == "passed"
            assert test_body["submitted"] is False
            assert test_body["estimated_start"] == expected_epoch
            assert test_body["diagnostics"]
            assert "test-only wrapper notice" not in json.dumps(test_body)
    finally:
        await env.gw.stop()


async def test_test_only_estimate_status_gateway_http_cli(
    tmp_path, fake_slurm_env
):
    fake_slurm = fake_slurm_env
    env = await _setup(tmp_path / "env", fake_slurm)
    try:
        raw = env.raw
        test_policy = raw["targets"]["rosi"]["queues"]["short"]["test"]
        test_policy["min-interval-seconds"] = 0
        test_policy["max-attempts-per-draft"] = 20
        H.write_config(env.config_path, raw)
        await env.gw.apply_config(load_config(env.config_path))
        expected_epoch = int(
            datetime.datetime(
                2026, 12, 17, 12, 0, 0, tzinfo=datetime.timezone.utc
            ).timestamp()
        )
        cases = (
            (
                "parsed",
                "sbatch: Job 4242 to start at 2026-12-17T12:00:00\n",
                "sbatch: warning: RAW_STDERR_TOKEN_DF4\n",
                expected_epoch,
                "RAW_STDERR_TOKEN_DF4",
            ),
            (
                "absent",
                "sbatch: Job validation passed (test-only)\n",
                "",
                None,
                None,
            ),
            (
                "unparseable",
                "sbatch: Job 4242 to start at RAW_UNPARSEABLE_TOKEN_9f3\n",
                "",
                None,
                "RAW_UNPARSEABLE_TOKEN_9f3",
            ),
        )
        async with H.running_client(env.gw) as client:
            base = H.server_url(client)
            for status, stdout, stderr, epoch, raw_token in cases:
                fake_slurm.set_command_behavior(
                    "sbatch",
                    mode="raw",
                    stdout=stdout,
                    stderr=stderr,
                    exit_code=0,
                )
                tested = await client.post(
                    "/v1/targets/rosi/sbatch-test",
                    headers=H.auth(H.A_TOKEN),
                    json={"queue": "short"},
                )
                assert tested.status == 200, (status, await tested.text())
                body = await tested.json()
                assert body["status"] == "passed", status
                assert body["estimated_start"] == epoch, status
                assert body["estimate_status"] == status
                serialized = json.dumps(body)
                if raw_token is not None:
                    assert raw_token not in serialized

                cli_json = await H.run_gatewayctl(
                    base,
                    H.A_TOKEN,
                    env.config_path,
                    "--json",
                    "target-sbatch-test",
                    "rosi",
                    "--queue",
                    "short",
                )
                assert cli_json.returncode == 0, (status, cli_json.stderr)
                cli_body = json.loads(cli_json.stdout)
                assert cli_body["estimated_start"] == epoch, status
                assert cli_body["estimate_status"] == status
                if raw_token is not None:
                    assert raw_token not in cli_json.stdout
                    assert raw_token not in cli_json.stderr

                cli_text = await H.run_gatewayctl(
                    base,
                    H.A_TOKEN,
                    env.config_path,
                    "target-sbatch-test",
                    "rosi",
                    "--queue",
                    "short",
                )
                assert cli_text.returncode == 0, (status, cli_text.stderr)
                assert "status: passed" in cli_text.stdout
                assert (
                    f"estimate_status: {status}" in cli_text.stdout
                ), cli_text.stdout
                expected_rendered = (
                    str(epoch) if epoch is not None else "-"
                )
                assert (
                    f"estimated_start: {expected_rendered}"
                    in cli_text.stdout
                ), cli_text.stdout
                if raw_token is not None:
                    assert raw_token not in cli_text.stdout
                    assert raw_token not in cli_text.stderr

                if status == "parsed":
                    mcp_body = await H.mcp_call(
                        base,
                        H.A_TOKEN,
                        "computeMCP_job_test",
                        {"target": "rosi", "queue": "short"},
                    )
                    assert mcp_body["estimated_start"] == epoch
                    assert mcp_body["estimate_status"] == "parsed"
            assert env.gw.job_store.scan() == []
    finally:
        await env.gw.stop()


async def test_real_helper_cluster_mismatch_retains_charged_uncertain_binding(
    tmp_path, fake_slurm_env
):
    fake_slurm = fake_slurm_env
    env = await _setup(tmp_path / "env", fake_slurm)
    try:
        async with H.running_client(env.gw) as client:
            # Mismatched cluster ack plus a scheduler-accepted scancel: the
            # helper reports cancel_requested=true AND cancel_unproven=true.
            fake_slurm.set_command_behavior(
                "sbatch",
                mode="raw",
                stdout="12345;foreigncluster\n",
                stderr="",
                exit_code=0,
            )
            fake_slurm.set_command_behavior(
                "scancel",
                mode="raw",
                stdout="",
                stderr="",
                exit_code=0,
            )
            before_scancel = len(fake_slurm.records("scancel"))
            before_sbatch = len(_sbatch_records(fake_slurm, real=True))
            resp = await _submit_http(client, "cluster-mismatch-foreign")
            assert resp.status == 503, await resp.text()
            assert (
                len(_sbatch_records(fake_slurm, real=True)) == before_sbatch + 1
            )
            records = [
                rec
                for rec in env.gw.job_store.scan()
                if rec.request_id == "cluster-mismatch-foreign"
            ]
            assert len(records) == 1
            record = records[0]
            assert record.charged is True
            assert record.slurm_job_id == "12345"
            assert record.cluster == "foreigncluster"
            assert record.uncertainty_code == "cluster_mismatch"
            assert record.state != jobcore.TERMINAL
            # Helper attempted the safe cluster-scoped scancel and reported it;
            # because cancel_unproven=true the gateway also attempts CANCEL
            # rather than treating scancel acceptance as terminal proof.
            scancel_calls = fake_slurm.records("scancel")[before_scancel:]
            assert any(
                "--clusters=foreigncluster" in rec.argv and "12345" in rec.argv
                for rec in scancel_calls
            ), [rec.argv for rec in scancel_calls]
            helper_ops = [
                json.loads(call["stdin"]).get("op")
                for call in env.runner.calls
            ]
            assert "CANCEL" in helper_ops
            state_dir = Path(record.settings["COMPUTEMCP_STATE_DIR"])
            assert not (state_dir / "jobid").exists()
            assert not (state_dir / "cluster").exists()
            await env.gw._ensure_jobs().reconcile_job(record.job_id)
            still = env.gw.job_store.load_record(record.job_id)
            assert still.charged is True
            assert still.slurm_job_id == "12345"
            assert still.state != jobcore.TERMINAL
    finally:
        await env.gw.stop()


async def test_submit_timeout_is_unknown_single_invocation(
    tmp_path, fake_slurm_env
):
    fake_slurm = fake_slurm_env
    tools_dir = H.make_clean_tools(tmp_path / "tools", fake_slurm)

    timeout_env = await _setup(
        tmp_path / "timeout",
        fake_slurm,
        tools_dir=tools_dir,
    )
    try:
        async with H.running_client(timeout_env.gw) as client:
            # The helper kills the sbatch process group after its bounded
            # timeout (10 s); one invocation is logged before the hang.
            fake_slurm.set_command_behavior(
                "sbatch", mode="hang", delay=12, exit_code=0
            )
            real_before = len(_sbatch_records(fake_slurm, real=True))
            timed = await _submit_http(client, "ack-timeout")
            assert timed.status == 503, await timed.text()
            assert "submission outcome unknown" in await timed.text()
            assert len(_sbatch_records(fake_slurm, real=True)) == real_before + 1
            record = next(
                rec
                for rec in timeout_env.gw.job_store.scan()
                if rec.request_id == "ack-timeout"
            )
            assert record.state == jobcore.SUBMISSION_UNKNOWN
            assert record.charged is True
    finally:
        await timeout_env.gw.stop()
