# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Regressions for cluster-mismatch cancel proof, session revocation,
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
                json={"queue": "short", "request_id": "visible-mismatch"},
            )
            assert resp.status == 503, await resp.text()
            records = [
                rec
                for rec in env.gw.job_store.scan()
                if rec.request_id == "visible-mismatch"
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
                json={"queue": "short", "request_id": "stub-transport-cluster"},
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


# ---------------------------------------------------------------------------
# Session creation revocation during a paused non-multijob backend PTY create
# ---------------------------------------------------------------------------


class _PausedSessionProcess:
    def __init__(self) -> None:
        self._closed = asyncio.Event()
        self.terminated = 0
        self.written: list[bytes] = []
        self.sizes: list[tuple[int, int]] = []
        self.exit_status = None

    @property
    def stdout(self):
        return self

    async def read(self, size=-1):
        await self._closed.wait()
        return b""

    @property
    def stdin(self):
        return self

    def write(self, data):
        self.written.append(bytes(data))

    @property
    def channel(self):
        return self

    def change_terminal_size(self, columns, rows):
        self.sizes.append((columns, rows))

    def terminate(self):
        self.terminated += 1
        self._closed.set()

    async def wait_closed(self):
        await self._closed.wait()


def _direct_session_raw() -> dict:
    return {
        "config-version": 2,
        "targets": {
            "local": {
                "transport": "direct",
                "user": "agent",
                "native_access": True,
            }
        },
        "clients": {
            "A": {
                "token": H.A_TOKEN,
                "access": {"local": {"max-jobs": 1}},
            },
            "B": {
                "token": H.B_TOKEN,
                "access": {"local": {"max-jobs": 1}},
            },
        },
    }


async def _paused_non_multijob_session_create(
    tmp_path,
    *,
    mutate_revoked,
    regrant_before_release: bool = False,
):
    raw = _direct_session_raw()
    env = await H.open_managed(
        tmp_path,
        raw=raw,
        target_name="local",
        open_route=False,
    )
    entered = asyncio.Event()
    release = asyncio.Event()
    processes: list[_PausedSessionProcess] = []

    async def fake_create_session(conn, cwd, columns, rows):
        process = _PausedSessionProcess()
        processes.append(process)
        entered.set()
        await release.wait()
        return process

    async def fake_provider(name):
        assert name == "local"
        return env.gw.config.targets[name], object()

    env.gw.backend.create_session = fake_create_session
    env.gw.sessions.provider = fake_provider
    try:
        async with H.running_client(env.gw) as client:
            create_task = asyncio.create_task(
                client.post(
                    "/v1/sessions",
                    headers=H.auth(H.A_TOKEN),
                    json={"target": "local"},
                )
            )
            await asyncio.wait_for(entered.wait(), timeout=5)
            revoked = mutate_revoked(raw)
            await env.gw.apply_config(parse_config(revoked))
            if regrant_before_release:
                await env.gw.apply_config(parse_config(raw))
            release.set()
            resp = await asyncio.wait_for(create_task, timeout=5)
            assert resp.status == 404, await resp.text()
            assert len(processes) == 1
            assert processes[0].terminated >= 1
            assert env.gw.sessions._sessions == {}
            assert env.gw.sessions._readers == {}

            # Regranting later must not resurrect the discarded PTY/session.
            await env.gw.apply_config(parse_config(raw))
            listed = await client.get(
                "/v1/sessions", headers=H.auth(H.A_TOKEN)
            )
            assert listed.status == 200, await listed.text()
            assert (await listed.json())["sessions"] == []
            assert env.gw.sessions._sessions == {}
            assert env.gw.sessions.count_for_client("A") == 0
    finally:
        release.set()
        await env.gw.stop()
        await env.harness.close()


async def test_paused_create_target_acl_removal_discards_session_and_regrant_no_resurrect(
    tmp_path,
):
    def remove_target_access(raw):
        modified = json.loads(json.dumps(raw))
        modified["clients"]["A"]["access"].pop("local")
        return modified

    await _paused_non_multijob_session_create(
        tmp_path, mutate_revoked=remove_target_access
    )


async def test_paused_create_client_removal_discards_session_and_regrant_no_resurrect(
    tmp_path,
):
    def remove_client(raw):
        modified = json.loads(json.dumps(raw))
        modified["clients"].pop("A")
        return modified

    await _paused_non_multijob_session_create(
        tmp_path, mutate_revoked=remove_client
    )


async def test_paused_create_revocation_then_regrant_before_release_still_discards(
    tmp_path,
):
    def remove_target_access(raw):
        modified = json.loads(json.dumps(raw))
        modified["clients"]["A"]["access"].pop("local")
        return modified

    await _paused_non_multijob_session_create(
        tmp_path,
        mutate_revoked=remove_target_access,
        regrant_before_release=True,
    )


async def test_http_unservable_cost_two_denial_does_not_block_cost_one(
    tmp_path, monkeypatch, fake_clock
):
    monkeypatch.setattr("time.time", fake_clock.now)
    raw = H.managed_raw(tmp_path / "storage")
    raw["resource_pools"]["rosi-pool"]["max-inspections-per-minute"] = 1
    # Ensure B may use cost-two discovery and short queues.
    raw["clients"]["B"]["access"]["rosi"]["queues"]["short"][
        "associations"
    ] = True
    env = await H.open_managed(tmp_path, raw=raw)
    try:
        async with H.running_client(env.gw) as client:
            headers_b = H.auth(H.B_TOKEN)
            headers_a = H.auth(H.A_TOKEN)
            # B's cost-2 operation exceeds the limit of 1 and must never join
            # the waiting set.
            denied = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_b,
                json={"operation": "discover_partitions"},
            )
            assert denied.status == 429, await denied.text()
            state = json.loads(
                env.gw.rate_limiter.state_path("rosi-pool").read_text(
                    encoding="utf-8"
                )
            )
            assert all(
                entry["principal"] != "B"
                for entry in state.get("waiting", [])
                if entry["bucket"] == "inspections"
            )
            fake_clock.advance(60)
            retry = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_b,
                json={"operation": "discover_partitions"},
            )
            assert retry.status == 429, await retry.text()
            # B's impossible waiter must not reserve capacity from A's cost-1
            # inspection, even immediately after the retry.
            allowed = await client.post(
                "/v1/targets/rosi/slurm",
                headers=headers_a,
                json={"operation": "partitions", "queue": "short"},
            )
            assert allowed.status == 200, await allowed.text()
    finally:
        await env.gw.stop()
        await env.harness.close()
