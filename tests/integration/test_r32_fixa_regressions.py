# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""R32-FIX-A regressions: cluster-mismatch cancel proof, session revocation,
fair-share waiting state, transport/fake-Slurm alignment."""

from __future__ import annotations

import asyncio
import getpass
import json
from pathlib import Path
from types import SimpleNamespace

from compute_mcp import jobs as jobcore
from compute_mcp.bundle import LifecycleRequest, SlurmOpsTransport
from compute_mcp.config import load_config, parse_config
from compute_mcp.gateway import Gateway

import i1_helpers as H


def _set_queue_row(fake_slurm, *, job_id: int, cluster: str, name: str,
                   comment: str, user: str, partition: str) -> None:
    fake_slurm.queue_path.parent.mkdir(parents=True, exist_ok=True)
    stamp = "2026-01-01T00:00:00Z"
    state = {
        "version": 1,
        "next_id": job_id + 1,
        "cluster": "testcluster",
        "jobs": {
            str(job_id): {
                "id": job_id,
                "state": "PENDING",
                "name": name,
                "user": user,
                "cluster": cluster,
                "partition": partition,
                "script_path": None,
                "script_body": None,
                "comment": comment,
                "params": {},
                "argv": [],
                "submitted_at": stamp,
                "updated_at": stamp,
                "started_at": None,
                "cancelled_at": None,
                "completed_at": None,
                "late_ready_at": None,
                "late_ready_after_cancel": False,
            }
        },
    }
    fake_slurm.queue_path.write_text(
        json.dumps(state, sort_keys=True, indent=2) + "\n", encoding="utf-8"
    )


async def _open_real_helper_env(root: Path, fake_slurm):
    root.mkdir(parents=True, exist_ok=True)
    H.default_fake_slurm_partitions(fake_slurm)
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
    return SimpleNamespace(gw=gw, cfg=cfg, runner=runner)


async def test_real_helper_mismatch_generic_cancel_keeps_charged_binding(
    tmp_path, fake_slurm_env, monkeypatch
):
    fake_slurm = fake_slurm_env
    job_id = "job-" + "1" * 32
    token = "cmcp-" + "2" * 32
    monkeypatch.setattr(jobcore, "new_job_id", lambda: job_id)
    monkeypatch.setattr(jobcore, "new_correlation_token", lambda: token)
    _set_queue_row(
        fake_slurm,
        job_id=12345,
        cluster="foreigncluster",
        name="computemcp-" + job_id,
        comment=token,
        user=getpass.getuser(),
        partition="gpu-debug",
    )
    fake_slurm.set_command_behavior(
        "sbatch",
        mode="raw",
        stdout="12345;foreigncluster\n",
        stderr="",
        exit_code=0,
    )
    # scancel exits 0 but does not mutate the queue row, so the helper's
    # generic CANCEL op sees a visible binding and reports status=ok /
    # cancel_requested=True without explicit cancel_unproven=False proof.
    fake_slurm.set_command_behavior(
        "scancel", mode="raw", stdout="", stderr="", exit_code=0
    )
    env = await _open_real_helper_env(tmp_path / "env", fake_slurm)
    try:
        async with H.running_client(env.gw) as client:
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=H.auth(H.A_TOKEN),
                json={"queue": "short", "request_id": "r32-visible-mismatch"},
            )
            assert resp.status == 503, await resp.text()
            records = [
                rec
                for rec in env.gw.job_store.scan()
                if rec.request_id == "r32-visible-mismatch"
            ]
            assert len(records) == 1
            record = records[0]
            assert record.charged is True
            assert record.slurm_job_id == "12345"
            assert record.cluster == "foreigncluster"
            assert record.uncertainty_code == "cluster_mismatch"
            assert record.state != jobcore.TERMINAL
            ops = [
                json.loads(call["stdin"]).get("op")
                for call in env.runner.calls
            ]
            assert "CANCEL" in ops
            scancel_records = fake_slurm.records("scancel")
            assert any(
                "--clusters=foreigncluster" in rec.argv and "12345" in rec.argv
                for rec in scancel_records
            ), [rec.argv for rec in scancel_records]
    finally:
        await env.gw.stop()


def test_fake_scancel_scopes_cluster_option(fake_slurm_env):
    fake = fake_slurm_env
    first = fake.run(
        "sbatch", "--parsable", "--clusters=testcluster", "--wrap", "true"
    )
    assert first.returncode == 0, first.stderr
    first_id = first.stdout.strip().split(";", 1)[0]
    second = fake.run(
        "sbatch", "--parsable", "--clusters=foreigncluster", "--wrap", "true"
    )
    assert second.returncode == 0, second.stderr
    second_id = second.stdout.strip().split(";", 1)[0]
    assert first_id != second_id

    def state(sid: str) -> str:
        result = fake.run("slurmctl", "get", sid)
        assert result.returncode == 0, result.stderr
        return json.loads(result.stdout)["state"]

    wrong = fake.run("scancel", "-M", "foreigncluster", first_id)
    assert wrong.returncode != 0
    assert state(first_id) == "PENDING"
    right = fake.run("scancel", "--clusters=foreigncluster", second_id)
    assert right.returncode == 0
    assert state(second_id) == "CANCELLED"
    assert state(first_id) == "PENDING"
    wrong_second = fake.run("scancel", "-M", "testcluster", second_id)
    assert wrong_second.returncode != 0
    cleanup = fake.run("scancel", "--clusters=testcluster", first_id)
    assert cleanup.returncode == 0
    assert state(first_id) == "CANCELLED"


async def test_stub_transport_forwards_cluster_and_accounting_lookback(
    tmp_path,
):
    raw = H.managed_raw(tmp_path / "storage")
    raw["targets"]["rosi"]["cluster_id"] = "testcluster"
    cfg = parse_config(raw)
    log_path = tmp_path / "submissions.log"
    transport = H.StubSlurmTransport(log_path=log_path, scheduler_id="7001")
    gw = Gateway(
        cfg,
        state_root=tmp_path / "state",
        slurm_transport=transport,
        job_poll_interval=3600.0,
        job_poll_steady_interval=3600.0,
    )

    async def opener(target, route, factor=None, generation=0):
        return H.ManagedTunnel(mux=None, route=route)

    gw.route_opener = opener
    await gw.open_target("rosi")
    try:
        async with H.running_client(gw) as client:
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=H.auth(H.A_TOKEN),
                json={"queue": "short", "request_id": "r32-stub-cluster"},
            )
            assert resp.status == 200, await resp.text()
        lines = [
            json.loads(line)
            for line in log_path.read_text(encoding="utf-8").splitlines()
            if line
        ]
        assert lines and lines[-1]["cluster"] == "testcluster"
        target_cfg = cfg.targets["rosi"]
        observed = await transport.observe_job(
            target_cfg,
            request_id="lookback",
            managed_job_id="job-x",
            correlation_token="cmcp-x",
            scheduler_id="7001",
            partition="gpu-debug",
            cluster="testcluster",
            site_user=target_cfg.user,
            accounting_lookback_seconds=3600,
        )
        assert observed.status == "ok"
        assert transport.observe_calls[-1]["accounting_lookback_seconds"] == 3600
        assert transport.observe_calls[-1]["cluster"] == "testcluster"
        lifecycle_observed = await transport.lifecycle(
            target_cfg,
            LifecycleRequest(
                request_id="lookback-lifecycle",
                op="OBSERVE",
                managed_job_id="job-x",
                correlation_token="cmcp-x",
                scheduler_id="7001",
                partition="gpu-debug",
                cluster="testcluster",
                site_user=target_cfg.user,
                accounting_lookback_seconds=3600,
            ),
        )
        assert lifecycle_observed.status == "ok"
        assert (
            transport.observe_calls[-1]["accounting_lookback_seconds"] == 3600
        )
    finally:
        await gw.stop()
