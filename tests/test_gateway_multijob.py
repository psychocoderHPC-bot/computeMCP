# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Gateway route/job split, shared/private jobs, quota and detach (T6a).

The durable scheduler is injected: :class:`FakeProvisioner` is a stateful Slurm
stand-in (submit/observe/attach/cancel/detach), so these tests never touch a
real cluster.  One focused pair also drives the real ``SlurmProvisioner`` argv
through the stateful fake Slurm harness.
"""

from __future__ import annotations

import asyncio
import dataclasses
import subprocess
import sys
from pathlib import Path

import pytest
from aiohttp.test_utils import TestClient, TestServer

from compute_mcp import jobs
from compute_mcp.auth import hash_token
from compute_mcp.config import (
    BundleConfig,
    ClientConfig,
    GatewayConfig,
    ServerConfig,
    SessionConfig,
    SSHConfig,
    SlurmConfig,
    SlurmStageConfig,
    TargetConfig,
    TransportConfig,
)
from compute_mcp.gateway import (
    JOB_NOT_FOUND_TEXT,
    Gateway,
    JobNotReady,
    SlurmProvisioner,
)

_TEST_DIR = Path(__file__).resolve().parent
if str(_TEST_DIR) not in sys.path:
    sys.path.insert(0, str(_TEST_DIR))

from fakes.conftest import fake_slurm_env  # noqa: E402,F401

FINGERPRINT = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"


# ---------------------------------------------------------------------------
# Fake scheduler + route
# ---------------------------------------------------------------------------
class FakeProvisioner:
    """Stateful Slurm stand-in with counters for every boundary operation."""

    def __init__(self) -> None:
        self.submit_calls = 0
        self.query_calls = 0
        self.attach_calls = 0
        self.cancel_calls = 0
        self.detach_calls = 0
        self._next = 0
        self.states: dict[str, str] = {}
        self.tokens: dict[str, str] = {}
        self.ready_payload: dict[str, dict] = {}
        self.submit_error: Exception | None = None

    async def submit(self, record):
        self.submit_calls += 1
        if self.submit_error is not None:
            raise self.submit_error
        self._next += 1
        slurm_id = str(1000 + self._next)
        self.states[slurm_id] = "PENDING"
        self.tokens[record.correlation_token] = slurm_id
        return f"{slurm_id};testcluster"

    async def observe(self, job):
        self.query_calls += 1
        slurm_id = job.slurm_job_id if isinstance(job, jobs.JobRecord) else str(job)
        return self.states.get(slurm_id)

    async def attach(self, record):
        self.attach_calls += 1
        slurm_id = record.slurm_job_id
        if self.states.get(slurm_id) == "RUNNING":
            return self.ready_payload.get(slurm_id)
        return None

    async def cancel(self, job):
        self.cancel_calls += 1
        slurm_id = job.slurm_job_id if isinstance(job, jobs.JobRecord) else str(job)
        if slurm_id:
            self.states[slurm_id] = "CANCELLED"

    async def detach(self, record):
        self.detach_calls += 1

    async def find_by_token(self, token):
        return self.tokens.get(token)

    def set_state(self, slurm_id: str, state: str) -> None:
        self.states[slurm_id] = state


class _FakeTunnel:
    def __init__(self, target, route):
        self.target = target
        self.route = route
        self.connection = object()
        self.local_port = None
        self.provisioned_endpoint = None
        self._alive = True

    def is_alive(self):
        return self._alive

    async def stop(self, *, close_connection=True):
        self._alive = False


async def _offline_route_opener(target, route, factor):
    return _FakeTunnel(target, route)


def _target(name="frontier", *, auto_connect=False):
    return TargetConfig(
        name=name,
        user="agent",
        transport=TransportConfig(kind="tunnel", ssh_targets=(name,)),
        host_key_sha256=FINGERPRINT,
        client_key="/tmp/does-not-exist-key",
        auto_connect=auto_connect,
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(options={"ntasks-per-node": 1}),
            srun=SlurmStageConfig(),
        ),
        bundle=BundleConfig(source="computemcp-slurm", deploy_dir="/tmp/cmcp"),
    )


def make_gateway(
    tmp_path,
    *,
    provisioner=None,
    job_limits=None,
    targets=None,
    job_poll_interval=0.02,
    job_poll_steady_interval=60.0,
):
    targets = targets or {"frontier": _target()}
    limit_map = dict(job_limits or {})
    clients = {
        "agent": ClientConfig(
            client_id="agent",
            token_sha256=hash_token("agent-token"),
            targets=tuple(targets),
            job_limits=dict(limit_map),
        ),
        "other": ClientConfig(
            client_id="other",
            token_sha256=hash_token("other-token"),
            targets=tuple(targets),
            job_limits=dict(limit_map),
        ),
        "admin": ClientConfig(
            client_id="admin",
            token_sha256=hash_token("admin-token"),
            allow_all=True,
            admin=True,
        ),
    }
    cfg = GatewayConfig(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets=targets,
        clients=clients,
    )
    gw = Gateway(
        cfg,
        state_root=tmp_path / "state",
        provisioner=provisioner,
        job_poll_interval=job_poll_interval,
        job_poll_steady_interval=job_poll_steady_interval,
    )
    gw.route_opener = _offline_route_opener
    return gw


def auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


async def make_client(gw: Gateway) -> TestClient:
    client = TestClient(TestServer(gw.create_app()))
    await client.start_server()
    return client


def agent(gw: Gateway):
    return gw.auth.authenticate_bearer("Bearer agent-token")


def agent_for(gw: Gateway, name: str):
    return gw.auth.authenticate_bearer(f"Bearer {name}-token")


# ---------------------------------------------------------------------------
# (a) open / auto_connect never submit
# ---------------------------------------------------------------------------
async def test_open_and_auto_connect_submit_nothing(tmp_path):
    provisioner = FakeProvisioner()
    gw = make_gateway(tmp_path, provisioner=provisioner)
    opened = await gw.open_target("frontier")
    assert opened["state"] == "connected"
    assert gw._active_shared_record("frontier") is None
    await gw.poll_jobs_once()
    assert provisioner.submit_calls == 0
    await gw.stop()
    assert provisioner.cancel_calls == 0

    # auto_connect is open-only too.
    gw2 = make_gateway(
        tmp_path / "auto",
        provisioner=provisioner,
        targets={"frontier": _target(auto_connect=True)},
    )
    await gw2.start()
    await asyncio.sleep(0.05)
    assert gw2._active_shared_record("frontier") is None
    assert provisioner.submit_calls == 0
    await gw2.stop()
    assert provisioner.cancel_calls == 0


# ---------------------------------------------------------------------------
# (b) shared reuse and settings conflict
# ---------------------------------------------------------------------------
async def test_shared_reuse_and_conflict(tmp_path):
    provisioner = FakeProvisioner()
    gw = make_gateway(tmp_path, provisioner=provisioner)
    await gw.open_target("frontier")
    client = await make_client(gw)
    try:
        first = await client.post(
            "/v1/targets/frontier/shared", headers=auth("agent-token")
        )
        assert first.status == 200, await first.text()
        body1 = await first.json()
        assert body1["job"]["state"] == "pending"

        second = await client.post(
            "/v1/targets/frontier/shared", headers=auth("agent-token")
        )
        body2 = await second.json()
        assert body2["job_id"] == body1["job_id"]
        assert provisioner.submit_calls == 1

        # A different client converges on the same single shared job.
        third = await client.post(
            "/v1/targets/frontier/shared", headers=auth("other-token")
        )
        assert (await third.json())["job_id"] == body1["job_id"]
        assert provisioner.submit_calls == 1

        # Conflicting settings return the existing id and an error; no replace.
        conflicted = await client.post(
            "/v1/targets/frontier/shared",
            headers=auth("agent-token"),
            json={"set": {"gpus-per-node": 2}},
        )
        body3 = await conflicted.json()
        assert body3["job_id"] == body1["job_id"]
        assert body3["settings_conflict"] is True
        assert "error" in body3
        assert provisioner.submit_calls == 1

        # Only the operator may stop a shared job.
        denied = await client.post(
            f"/v1/jobs/{body1['job_id']}/cancel", headers=auth("agent-token")
        )
        assert denied.status == 403
        allowed = await client.post(
            f"/v1/jobs/{body1['job_id']}/cancel", headers=auth("admin-token")
        )
        assert allowed.status == 200, await allowed.text()
        assert provisioner.cancel_calls == 1
    finally:
        await client.close()


# ---------------------------------------------------------------------------
# target-connect == open + shared, may return pending
# ---------------------------------------------------------------------------
async def test_connect_is_open_plus_shared(tmp_path):
    provisioner = FakeProvisioner()
    gw = make_gateway(tmp_path, provisioner=provisioner)
    client = await make_client(gw)
    try:
        first = await client.post(
            "/v1/targets/frontier/connect", headers=auth("agent-token")
        )
        assert first.status == 200, await first.text()
        body1 = await first.json()
        assert body1["state"] == "connected"
        assert body1["job_state"] == "pending"

        second = await client.post(
            "/v1/targets/frontier/connect", headers=auth("agent-token")
        )
        body2 = await second.json()
        assert body2["job_id"] == body1["job_id"]
        assert provisioner.submit_calls == 1
    finally:
        await client.close()


# ---------------------------------------------------------------------------
# (c) quota last-slot race, 0 disables, default 1
# ---------------------------------------------------------------------------
async def test_quota_last_slot_race(tmp_path):
    provisioner = FakeProvisioner()
    gw = make_gateway(
        tmp_path, provisioner=provisioner, job_limits={"frontier": 1}
    )
    who = agent(gw)
    await gw.open_target("frontier")
    results = await asyncio.gather(
        gw.target_sbatch("frontier", who, request_id="race-1"),
        gw.target_sbatch("frontier", who, request_id="race-2"),
        return_exceptions=True,
    )
    winners = [item for item in results if isinstance(item, dict)]
    losers = [item for item in results if isinstance(item, jobs.QuotaExceeded)]
    assert len(winners) == 1
    assert len(losers) == 1
    assert provisioner.submit_calls == 1


async def test_quota_zero_disables_and_default_is_one(tmp_path):
    provisioner = FakeProvisioner()
    disabled = make_gateway(
        tmp_path / "zero", provisioner=provisioner, job_limits={"frontier": 0}
    )
    await disabled.open_target("frontier")
    with pytest.raises(jobs.QuotaExceeded):
        await disabled.target_sbatch("frontier", agent(disabled))
    assert provisioner.submit_calls == 0

    default = make_gateway(tmp_path / "default", provisioner=provisioner)
    who = agent(default)
    await default.open_target("frontier")
    await default.target_sbatch("frontier", who, request_id="one")
    with pytest.raises(jobs.QuotaExceeded):
        await default.target_sbatch("frontier", who, request_id="two")
    assert provisioner.submit_calls == 1


# ---------------------------------------------------------------------------
# (d) pending -> ready via the fake scheduler
# ---------------------------------------------------------------------------
async def test_pending_to_ready_via_fake_scheduler(tmp_path):
    provisioner = FakeProvisioner()
    gw = make_gateway(tmp_path, provisioner=provisioner)
    await gw.open_target("frontier")
    record = await gw.target_sbatch("frontier", agent(gw))
    assert record["state"] == "pending"
    slurm_id = record["slurm_job_id"]
    provisioner.set_state(slurm_id, "RUNNING")
    provisioner.ready_payload[slurm_id] = {
        "node": "cn17",
        "relay_endpoint": "127.0.0.1:4100",
        "generation": 2,
    }
    await gw.poll_jobs_once()
    updated = gw.job_store.load_record(record["job_id"])
    assert updated.state == "ready"
    assert updated.node == "cn17"
    assert updated.relay_endpoint == "127.0.0.1:4100"
    assert updated.generation == 2
    assert provisioner.attach_calls == 1


# ---------------------------------------------------------------------------
# (e) cancel pending; a late ready must not resurrect it
# ---------------------------------------------------------------------------
async def test_cancel_pending_and_late_ready(tmp_path):
    provisioner = FakeProvisioner()
    gw = make_gateway(tmp_path, provisioner=provisioner)
    who = agent(gw)
    await gw.open_target("frontier")
    record = await gw.target_sbatch("frontier", who)
    slurm_id = record["slurm_job_id"]
    cancelled = await gw.cancel_job(who, record["job_id"])
    assert cancelled["state"] == "stopping"
    assert provisioner.cancel_calls == 1

    # Slurm publishes RUNNING/ready after the cancel; the record must stay
    # stopping and never become ready.
    provisioner.set_state(slurm_id, "RUNNING")
    provisioner.ready_payload[slurm_id] = {
        "node": "cn17",
        "relay_endpoint": "127.0.0.1:4100",
    }
    await gw.poll_jobs_once()
    assert gw.job_store.load_record(record["job_id"]).state == "stopping"
    assert provisioner.attach_calls == 0

    provisioner.set_state(slurm_id, "CANCELLED")
    await gw.poll_jobs_once()
    assert gw.job_store.load_record(record["job_id"]).state == "terminal"
    assert provisioner.cancel_calls == 1


# ---------------------------------------------------------------------------
# (f) outage: shutdown detaches, restart restores ids and quota
# ---------------------------------------------------------------------------
async def test_outage_detach_and_restart_restore(tmp_path):
    provisioner = FakeProvisioner()
    gw = make_gateway(
        tmp_path, provisioner=provisioner, job_limits={"frontier": 2}
    )
    who = agent(gw)
    await gw.open_target("frontier")
    pending = await gw.target_sbatch("frontier", who, request_id="p1")
    running = await gw.target_sbatch("frontier", who, request_id="p2")
    provisioner.set_state(running["slurm_job_id"], "RUNNING")
    await gw.poll_jobs_once()
    assert gw.quota.counted("agent", "frontier") == 2

    await gw.stop()
    assert provisioner.cancel_calls == 0
    # Records survive the shutdown with their native ids.
    assert (
        gw.job_store.load_record(pending["job_id"]).slurm_job_id
        == pending["slurm_job_id"]
    )
    assert (
        gw.job_store.load_record(running["job_id"]).slurm_job_id
        == running["slurm_job_id"]
    )

    # Restart against the same state root: reconcile, never resubmit.
    restarted = make_gateway(
        tmp_path, provisioner=provisioner, job_limits={"frontier": 2}
    )
    await restarted.open_target("frontier")
    assert restarted.job_store.load_record(pending["job_id"]).slurm_job_id == (
        pending["slurm_job_id"]
    )
    assert restarted.quota.counted("agent", "frontier") == 2
    assert provisioner.submit_calls == 2
    await restarted.stop()
    assert provisioner.cancel_calls == 0


# ---------------------------------------------------------------------------
# (g) two clients: visibility and identical foreign/unknown errors
# ---------------------------------------------------------------------------
async def test_two_clients_visibility_and_auth(tmp_path):
    provisioner = FakeProvisioner()
    gw = make_gateway(
        tmp_path, provisioner=provisioner, job_limits={"frontier": 2}
    )
    await gw.open_target("frontier")
    client = await make_client(gw)
    try:
        a_private = await client.post(
            "/v1/targets/frontier/sbatch", headers=auth("agent-token")
        )
        a = await a_private.json()
        shared = await client.post(
            "/v1/targets/frontier/shared", headers=auth("agent-token")
        )
        s = await shared.json()
        b_private = await client.post(
            "/v1/targets/frontier/sbatch", headers=auth("other-token")
        )
        b = await b_private.json()

        listing_a = await client.get(
            "/v1/jobs", headers=auth("agent-token"), params={"target": "frontier"}
        )
        ids_a = {entry["job_id"] for entry in (await listing_a.json())["jobs"]}
        assert ids_a == {a["job_id"], s["job_id"]}

        listing_b = await client.get(
            "/v1/jobs", headers=auth("other-token"), params={"target": "frontier"}
        )
        ids_b = {entry["job_id"] for entry in (await listing_b.json())["jobs"]}
        assert ids_b == {b["job_id"], s["job_id"]}

        listing_admin = await client.get(
            "/v1/jobs", headers=auth("admin-token"), params={"target": "frontier"}
        )
        ids_admin = {
            entry["job_id"] for entry in (await listing_admin.json())["jobs"]
        }
        assert ids_admin == {a["job_id"], b["job_id"], s["job_id"]}

        # Foreign and unknown ids are indistinguishable.
        foreign = await client.get(
            f"/v1/jobs/{b['job_id']}", headers=auth("agent-token")
        )
        unknown = await client.get(
            f"/v1/jobs/{'job-' + '0' * 32}", headers=auth("agent-token")
        )
        assert foreign.status == unknown.status == 404
        assert (await foreign.text()) == (await unknown.text()) == JOB_NOT_FOUND_TEXT
        foreign_cancel = await client.post(
            f"/v1/jobs/{b['job_id']}/cancel", headers=auth("agent-token")
        )
        unknown_cancel = await client.post(
            f"/v1/jobs/{'job-' + '0' * 32}/cancel", headers=auth("agent-token")
        )
        assert foreign_cancel.status == unknown_cancel.status == 404
        assert (await foreign_cancel.text()) == JOB_NOT_FOUND_TEXT

        # An omitted id selects the shared job, never the caller's private one.
        resolved = gw.resolve_job(agent(gw), "frontier")
        assert resolved.job_id == s["job_id"]

        # A stale shared id never selects its replacement.
        await client.post(
            f"/v1/jobs/{s['job_id']}/cancel", headers=auth("admin-token")
        )
        provisioner.set_state(gw.job_store.load_record(s["job_id"]).slurm_job_id,
                              "CANCELLED")
        await gw.poll_jobs_once()
        replacement = await client.post(
            "/v1/targets/frontier/shared", headers=auth("agent-token")
        )
        new_shared = await replacement.json()
        assert new_shared["job_id"] != s["job_id"]
        stale = gw.resolve_job(agent(gw), "frontier", s["job_id"])
        assert stale.job_id == s["job_id"]
        assert gw.resolve_job(agent(gw), "frontier").job_id == new_shared["job_id"]
    finally:
        await client.close()


# ---------------------------------------------------------------------------
# (h) non-Slurm direct-Docker keeps the legacy connect path
# ---------------------------------------------------------------------------
async def test_non_multijob_direct_regression(tmp_path, monkeypatch):
    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(kind="direct", remote_host="127.0.0.1", remote_port=9),
        host_key_sha256=FINGERPRINT,
    )
    gw = make_gateway(
        tmp_path, provisioner=FakeProvisioner(), targets={"hal": target}
    )

    class _DirectTunnel:
        route = None
        local_port = 9
        provisioned_endpoint = None

        def is_alive(self):
            return True

        async def stop(self):
            return None

    async def fake_connect(target, on_route=None, factor=None, **kwargs):
        return _DirectTunnel()

    monkeypatch.setattr(gw.tunnels, "connect", fake_connect)
    result = await gw.connect_target("hal")
    assert result["state"] == "connected"
    # The non-Slurm path never creates the durable job registry.
    assert gw.jobs is None
    await gw.stop()


# ---------------------------------------------------------------------------
# Real adapter: exact scheduler argv and token reconciliation
# ---------------------------------------------------------------------------
async def test_slurm_provisioner_uses_parsable_comment_and_token_lookup():
    calls = []

    async def run(argv):
        calls.append(list(argv))
        if argv[0] == "sbatch":
            return (0, "413872;sitecluster", "")
        if argv[0] == "squeue":
            if "%T" in " ".join(argv):
                return (0, "PENDING\n", "")
            return (0, "413872 cmcp-token-1\n", "")
        return (0, "", "")

    provisioner = SlurmProvisioner(run=run)
    record = jobs.JobRecord(
        job_id=jobs.new_job_id(),
        request_id="r",
        owner_client_id="agent",
        target="frontier",
        kind="private",
        correlation_token="cmcp-token-1",
    )
    submitted = await provisioner.submit(record)
    assert submitted == "413872;sitecluster"
    assert "--parsable" in calls[0]
    assert f"--comment={record.correlation_token}" in calls[0]

    assert await provisioner.observe("413872") == "PENDING"
    assert await provisioner.find_by_token(record.correlation_token) == "413872"

    await provisioner.cancel("413872")
    assert calls[-1] == ["scancel", "413872"]
    before = len(calls)
    await provisioner.detach(record)
    assert len(calls) == before  # detach never signals the scheduler


def test_default_job_poll_intervals_are_conservative():
    from compute_mcp.gateway import (
        DEFAULT_JOB_POLL_INTERVAL,
        DEFAULT_JOB_POLL_STEADY_INTERVAL,
    )

    assert DEFAULT_JOB_POLL_INTERVAL == 30.0
    assert DEFAULT_JOB_POLL_STEADY_INTERVAL == 120.0


async def test_job_poll_schedule_is_fast_until_ready_then_slow(tmp_path):
    provisioner = FakeProvisioner()
    gw = make_gateway(tmp_path, provisioner=provisioner)
    clock = {"now": 1000.0}
    gw._job_clock = lambda: clock["now"]
    await gw.open_target("frontier")
    record = await gw.target_sbatch("frontier", agent(gw))
    job_id = record["job_id"]
    slurm_id = record["slurm_job_id"]

    assert gw._next_job_poll_delay() == 0.0
    await gw.poll_jobs_due()
    assert provisioner.query_calls == 1
    assert gw._job_last_polled[job_id] == 1000.0
    assert gw._next_job_poll_delay() == pytest.approx(0.02)

    clock["now"] += 0.019
    await gw.poll_jobs_due()
    assert provisioner.query_calls == 1
    clock["now"] += 0.002
    await gw.poll_jobs_due()
    assert provisioner.query_calls == 2

    provisioner.set_state(slurm_id, "RUNNING")
    provisioner.ready_payload[slurm_id] = {
        "node": "cn17",
        "relay_endpoint": "127.0.0.1:4100",
        "generation": 2,
    }
    clock["now"] += 0.03
    await gw.poll_jobs_due()
    assert jobs.JobStore(gw.state_root).load_record(job_id).state == jobs.READY
    assert provisioner.attach_calls == 1
    assert gw._next_job_poll_delay() == pytest.approx(60.0)

    clock["now"] += 59.0
    await gw.poll_jobs_due()
    assert provisioner.query_calls == 3
    clock["now"] += 1.5
    await gw.poll_jobs_due()
    assert provisioner.query_calls == 4


async def test_job_monitor_waits_when_idle_and_wakes_on_submit(tmp_path):
    provisioner = FakeProvisioner()
    gw = make_gateway(tmp_path, provisioner=provisioner)
    await gw.open_target("frontier")
    gw._start_job_monitor()
    try:
        await asyncio.sleep(0.06)
        assert provisioner.query_calls == 0
        await gw.target_sbatch("frontier", agent(gw))
        for _ in range(100):
            if provisioner.query_calls:
                break
            await asyncio.sleep(0.01)
        assert provisioner.query_calls >= 1
    finally:
        await gw.stop()


async def test_status_and_list_refresh_unknown_or_stale_jobs(tmp_path):
    provisioner = FakeProvisioner()
    gw = make_gateway(
        tmp_path, provisioner=provisioner, job_poll_interval=2.0
    )
    clock = {"now": 2000.0}
    gw._job_clock = lambda: clock["now"]
    await gw.open_target("frontier")
    client = await make_client(gw)
    try:
        submitted = await client.post(
            "/v1/targets/frontier/sbatch", headers=auth("agent-token")
        )
        body = await submitted.json()
        job_id = body["job_id"]
        slurm_id = body["slurm_job_id"]
        provisioner.set_state(slurm_id, "RUNNING")
        provisioner.ready_payload[slurm_id] = {
            "node": "cn17",
            "relay_endpoint": "127.0.0.1:4100",
            "generation": 2,
        }
        clock["now"] += 2.0

        first = await client.get(
            f"/v1/jobs/{job_id}", headers=auth("agent-token")
        )
        assert (await first.json())["state"] == jobs.READY
        queries = provisioner.query_calls

        clock["now"] += 1.0
        second = await client.get(
            f"/v1/jobs/{job_id}", headers=auth("agent-token")
        )
        assert (await second.json())["state"] == jobs.READY
        assert provisioner.query_calls == queries

        clock["now"] += 2.0
        provisioner.set_state(slurm_id, "CANCELLED")
        listing = await client.get(
            "/v1/jobs",
            headers=auth("agent-token"),
            params={"target": "frontier"},
        )
        entries = {entry["job_id"]: entry for entry in (await listing.json())["jobs"]}
        assert entries[job_id]["state"] == jobs.TERMINAL
        assert provisioner.query_calls == queries + 1
    finally:
        await client.close()


async def test_slurm_provisioner_against_fake_slurm(fake_slurm_env):
    env = fake_slurm_env

    async def run(argv):
        proc = await asyncio.to_thread(
            subprocess.run,
            argv,
            env=env.environment(),
            capture_output=True,
            text=True,
        )
        return proc.returncode, proc.stdout, proc.stderr

    provisioner = SlurmProvisioner(run=run)
    record = jobs.JobRecord(
        job_id=jobs.new_job_id(),
        request_id="r",
        owner_client_id="agent",
        target="frontier",
        kind="private",
        parameters={"wrap": "true"},
    )
    submitted = await provisioner.submit(record)
    slurm_id, cluster = submitted.split(";")
    assert cluster == env.cluster
    assert await provisioner.observe(slurm_id) == "PENDING"

    sbatch_entries = [
        entry for entry in env.read_log() if entry["command"] == "sbatch"
    ]
    assert len(sbatch_entries) == 1
    argv = sbatch_entries[0]["argv"]
    assert "--parsable" in argv
    assert f"--comment={record.correlation_token}" in argv

    await provisioner.cancel(slurm_id)
    assert "scancel" in env.commands_logged()


# ---------------------------------------------------------------------------
# (i) direct job transport: relay forward on the shared route, per-job cleanup
# ---------------------------------------------------------------------------
async def test_direct_job_transport_forwards_relay_and_cleans_up(tmp_path, monkeypatch):
    class DirectFakeTunnel(_FakeTunnel):
        def __init__(self, target, route):
            super().__init__(target, route)
            self.mux = None
            self.forwards = []
            self.closed = []

        async def forward_job(self, job_id, host, port, *, generation=0):
            self.forwards.append((job_id, host, port, generation))
            return "127.0.0.1", 4500 + len(self.forwards)

        async def close_job_forward(self, job_id, *, generation=None):
            self.closed.append((job_id, generation))

    tunnel = DirectFakeTunnel(None, None)

    async def opener(target, route, factor):
        tunnel.target = target
        tunnel.route = route
        return tunnel

    provisioner = FakeProvisioner()
    gw = make_gateway(tmp_path, provisioner=provisioner)
    gw.route_opener = opener
    dials = []

    async def fake_job_connection(
        target, job_id, host, port, *, generation=0, transport=None, prompter=None
    ):
        dials.append((target.name, job_id, host, port, generation, transport))
        return object()

    monkeypatch.setattr(gw.backend, "job_connection", fake_job_connection)
    await gw.open_target("frontier")
    record = await gw.target_sbatch("frontier", agent(gw))
    slurm_id = record["slurm_job_id"]
    provisioner.set_state(slurm_id, "RUNNING")
    provisioner.ready_payload[slurm_id] = {
        "node": "cn17",
        "container_endpoint": "cn17:2222",
        "relay_endpoint": "127.0.0.1:4100",
        "generation": 3,
    }
    await gw.poll_jobs_once()
    ready = gw.job_store.load_record(record["job_id"])
    assert ready.state == jobs.READY
    assert gw.public_status("frontier")["job_transport"] == "direct"

    conn = await gw._job_connection(ready)
    assert conn is not None
    # The direct forward targets the route-side relay endpoint, not the compute
    # node address, and the backend dials the resulting loopback forward.
    assert tunnel.forwards == [
        (ready.job_id, "127.0.0.1", 4100, 3)
    ]
    assert dials == [
        ("frontier", ready.job_id, "127.0.0.1", 4501, 3, None)
    ]

    await gw._cleanup_job_resources(ready.job_id, reason="test")
    assert tunnel.closed and tunnel.closed[0][0] == ready.job_id
    await gw.stop()


async def test_target_changed_detects_job_transport_mode(tmp_path):
    """Reload refreshes a connected route whose live transport mode differs."""
    gw = make_gateway(tmp_path)
    await gw.open_target("frontier")
    runtime = gw.runtimes["frontier"]
    direct_target = _target()
    assert direct_target.job_transport == "direct"
    assert not gw._target_changed(runtime, direct_target)
    mux_target = dataclasses.replace(direct_target, job_transport="mux")
    assert gw._target_changed(runtime, mux_target)

    class _MuxFakeTunnel(_FakeTunnel):
        def __init__(self, target, route):
            super().__init__(target, route)
            self.mux = object()

    runtime.tunnel = _MuxFakeTunnel(direct_target, "frontier")
    assert not gw._target_changed(runtime, mux_target)
    assert gw._target_changed(runtime, direct_target)
    await gw.stop()


async def test_route_reconnect_reattaches_ready_jobs_and_keeps_owner(tmp_path):
    """A reconnected route recovers ready jobs without changing ownership."""
    provisioner = FakeProvisioner()
    gw = make_gateway(tmp_path, provisioner=provisioner)
    who = agent(gw)
    await gw.open_target("frontier")
    submitted = await gw.target_sbatch("frontier", who)
    job_id = submitted["job_id"]
    slurm_id = submitted["slurm_job_id"]
    provisioner.set_state(slurm_id, "RUNNING")
    provisioner.ready_payload[slurm_id] = {
        "node": "cn17",
        "relay_endpoint": "127.0.0.1:4100",
        "generation": 1,
    }
    await gw.poll_jobs_once()
    before = gw.job_store.load_record(job_id)
    assert before.state == jobs.READY
    assert before.owner_client_id == "agent"
    attaches_before = provisioner.attach_calls

    # Simulate the target route dropping while the Slurm job stays running.
    gw._mark_lost(gw.runtimes["frontier"], "route connection closed")
    assert gw.runtimes["frontier"].state == "disconnected"
    provisioner.ready_payload[slurm_id] = {
        "node": "cn18",
        "container_endpoint": "cn18:2222",
        "relay_endpoint": "127.0.0.1:4200",
        "relay_pid": 999,
        "generation": 2,
    }

    await gw.open_target("frontier")
    recovered = gw.job_store.load_record(job_id)
    assert recovered.state == jobs.READY
    assert recovered.owner_client_id == "agent"
    assert recovered.node == "cn18"
    assert recovered.container_endpoint == "cn18:2222"
    assert recovered.relay_endpoint == "127.0.0.1:4200"
    assert recovered.relay_port == 4200
    assert recovered.relay_pid == 999
    assert recovered.generation == 2
    assert provisioner.attach_calls == attaches_before + 1
    # The original client still owns the recovered job; a foreign client does not.
    assert gw._authorized_job(who, job_id).job_id == job_id
    assert job_id in {job["job_id"] for job in gw.list_jobs(who, "frontier")}
    assert job_id not in {
        job["job_id"] for job in gw.list_jobs(agent_for(gw, "other"), "frontier")
    }

    # An idempotent open on a live route does not re-run attach.
    await gw.open_target("frontier")
    assert provisioner.attach_calls == attaches_before + 1
    await gw.stop()


async def test_mark_lost_stops_non_login_route_tunnel(tmp_path):
    gw = make_gateway(tmp_path)
    await gw.open_target("frontier")
    tunnel = gw.runtimes["frontier"].tunnel
    assert tunnel is not None and tunnel.is_alive()
    gw._mark_lost(gw.runtimes["frontier"], "route connection closed")
    await asyncio.sleep(0)
    assert gw.runtimes["frontier"].tunnel is None
    assert not tunnel.is_alive()
    await gw.stop()


async def test_refresh_multijob_requires_live_route_and_reuses_it(tmp_path, monkeypatch):
    """Multi-job refresh reattaches jobs on the live route and never reopens it."""
    from compute_mcp.tunnel import TunnelError

    gw = make_gateway(tmp_path)
    await gw.open_target("frontier")
    runtime = gw.runtimes["frontier"]
    tunnel = runtime.tunnel
    assert tunnel is not None and tunnel.is_alive()

    calls = []

    async def fake_reattach(name):
        calls.append(name)

    async def fail_open(*args, **kwargs):
        pytest.fail("refresh must not open a route")

    monkeypatch.setattr(gw, "_reattach_ready_jobs", fake_reattach)
    monkeypatch.setattr(gw, "_open_route_transport", fail_open)
    result = await gw.refresh_target("frontier")
    assert result["state"] == "connected"
    assert calls == ["frontier"]
    assert runtime.tunnel is tunnel
    assert not getattr(tunnel, "stopped", False)

    # Without the live route, refresh refuses and points to target-open.
    runtime.tunnel = None
    runtime.state = "disconnected"
    with pytest.raises(TunnelError, match="live route connection.*target-open frontier") as excinfo:
        await gw.refresh_target("frontier")
    assert "target-open frontier" in str(excinfo.value)
    assert calls == ["frontier"]
    await gw.stop()


async def test_job_commands_require_live_route_without_opening(tmp_path):
    """target-shared and target-sbatch never open the route themselves."""
    from compute_mcp.tunnel import TunnelError

    gw = make_gateway(tmp_path)
    opened = []

    async def opener(target, route, factor):
        opened.append(route)
        return _FakeTunnel(target, route)

    gw.route_opener = opener
    with pytest.raises(TunnelError, match="target-open frontier") as sbatch_exc:
        await gw.target_sbatch("frontier", agent(gw))
    with pytest.raises(TunnelError, match="target-open frontier") as shared_exc:
        await gw.target_shared("frontier", agent(gw))
    assert "target-sbatch" in str(sbatch_exc.value)
    assert "target-shared" in str(shared_exc.value)
    assert opened == []

    interactive = dataclasses.replace(_target(), interactive_auth=True)
    gw.config = dataclasses.replace(
        gw.config, targets={**gw.config.targets, "frontier": interactive}
    )
    with pytest.raises(TunnelError, match="target-open frontier --2fa"):
        await gw.target_sbatch("frontier", agent(gw))


async def test_target_connect_keeps_2fa_and_open_supports_job_commands(tmp_path):
    """target-connect opens the route with --2fa; job commands reuse it."""
    target = dataclasses.replace(_target(), interactive_auth=True)
    gw = make_gateway(
        tmp_path, provisioner=FakeProvisioner(),
        targets={"frontier": target},
    )
    seen = []

    async def opener(target, route, factor):
        seen.append(factor)
        return _FakeTunnel(target, route)

    gw.route_opener = opener
    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/targets/frontier/connect",
            headers=auth("agent-token"),
            json={"factor": "otp-1234"},
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["state"] == "connected"
        assert body["job_state"] == "pending"
        assert seen == ["otp-1234"]

        # The live route is enough for standalone job commands; no factor.
        resp = await client.post(
            "/v1/targets/frontier/shared",
            headers=auth("agent-token"),
        )
        assert resp.status == 200, await resp.text()
        assert (await resp.json())["job"]["state"] == "pending"
        assert seen == ["otp-1234"]
    finally:
        await client.close()


# ---------------------------------------------------------------------------
# L2: managed Slurm gateway integration (policy resolver, routes, audit)
# ---------------------------------------------------------------------------
import copy  # noqa: E402
import json  # noqa: E402
from types import SimpleNamespace  # noqa: E402

from compute_mcp.bundle import SlurmOpsTransport  # noqa: E402
from compute_mcp.config import parse_config  # noqa: E402
from compute_mcp.slurm_policy import PolicyError  # noqa: E402
from fakes.slurm_ops import MuxTestHarness  # noqa: E402


def managed_raw() -> dict:
    return {
        "clients": {
            "A": {
                "token": "tok-a",
                "targets": ["rosi"],
                "job_limits": {"rosi": 2},
                "allowed_queues": {"rosi": ["short", "long"]},
                "slurm_discovery": {"rosi": ["gpu-debug", "gpu-long", "gpu"]},
                "slurm_tests": {"rosi": ["gpu-debug", "gpu-long", "gpu"]},
                "shared_create": {"rosi": True},
            },
            "B": {
                "token": "tok-b",
                "targets": ["rosi"],
                "job_limits": {"rosi": 1},
                "allowed_queues": {"rosi": ["short"]},
            },
            "C": {
                "token": "tok-c",
                "targets": ["rosi"],
                "job_limits": {"rosi": 1},
                "allowed_queues": {"rosi": ["long"]},
            },
            "admin": {"token": "tok-admin", "targets": ["*"], "admin": True},
        },
        "resource_pools": {
            "rosi-pool": {
                "max-active-jobs": 8,
                "max-total-nodes": 8,
                "max-total-gpus": 32,
                "max-total-cpus": 512,
                "max-total-memory": "1024000M",
                "max-submissions-per-minute": 10,
                "max-inspections-per-minute": 30,
                "max-tests-per-minute": 4,
            }
        },
        "targets": {
            "rosi": {
                "transport": "tunnel",
                "ssh_targets": ["rosi"],
                "user": "agent",
                "client_key": "/tmp/does-not-exist-key",
                "cluster_id": "testcluster",
                "node": {"cpus": 64, "gpus": 4, "memory": "64000M"},
                "allocation": {
                    "single-node": "gpu-proportional",
                    "multi-node": "full",
                    "max-nodes": 2,
                },
                "bundle": {
                    "source": "computemcp-slurm",
                    "deploy-dir": "/scratch/agent/bundle",
                },
                "container": {
                    "runtime": "apptainer",
                    "storage-root": "/scratch/agent/rosi",
                    "image": "docker://ubuntu:24.04",
                    "gpus": ["nvidia"],
                    "host-home": "/scratch/agent/rosi/home",
                },
                "slurm": {
                    "resource-pool": "rosi-pool",
                    "default-queue": "short",
                    "shared-queue": "short",
                    "sbatch": {
                        "partition": "gpu",
                        "account": "proj",
                        "qos": "normal",
                        "time": "01:00:00",
                        "ntasks-per-node": 1,
                    },
                    "sbatch-map": {
                        "nodes": "nodes",
                        "gpus-per-node": "gres",
                        "cpus-per-node": "cpus-per-task",
                        "memory-per-node": "mem",
                    },
                    "srun": {"ntasks-per-node": 1},
                    "srun-map": {
                        "nodes": "nodes",
                        "cpus-per-node": "cpus-per-task",
                    },
                    "inspect": {
                        "operations": [
                            "partitions",
                            "jobs",
                            "accounting",
                            "diagnose",
                        ],
                        "timeout-seconds": 10,
                        "max-output-bytes": 262144,
                        "cache-seconds": 30,
                    },
                    "discovery": {
                        "partitions": ["gpu-debug", "gpu-long", "gpu"],
                        "fields": [
                            "partition-limits",
                            "node-shapes",
                            "gpu-types",
                            "own-associations",
                        ],
                    },
                    "tests": {
                        "gpu-long": {
                            "pairs": [{"account": "proj-a", "qos": "normal"}],
                            "max-nodes": 1,
                            "max-gpus-per-node": 4,
                            "max-cpus-per-node": 64,
                            "max-mem-per-node": "64000M",
                            "max-time": "01:00:00",
                            "max-attempts-per-draft": 5,
                            "min-interval-seconds": 15,
                        },
                        "gpu": {
                            "pairs": [{"account": "proj", "qos": "normal"}],
                            "max-nodes": 2,
                            "max-gpus-per-node": 4,
                            "max-cpus-per-node": 64,
                            "max-mem-per-node": "64000M",
                            "max-time": "02:00:00",
                            "max-attempts-per-draft": 5,
                            "min-interval-seconds": 15,
                        },
                        "gpu-debug": {
                            "pairs": [{"account": "proj", "qos": "debug"}],
                            "max-nodes": 1,
                            "max-gpus-per-node": 1,
                            "max-cpus-per-node": 24,
                            "max-mem-per-node": "64000M",
                            "max-time": "00:30:00",
                            "max-attempts-per-draft": 5,
                            "min-interval-seconds": 15,
                        },
                    },
                    "queues": {
                        "short": {
                            "partition": "gpu-debug",
                            "account": "proj",
                            "qos": "debug",
                            "max-nodes": 1,
                            "max-gpus-per-node": 1,
                            "max-cpus-per-node": 24,
                            "max-mem-per-node": "64000M",
                            "max-time": "00:30:00",
                            "default-time": "00:10:00",
                        },
                        "long": {
                            "partition": "gpu",
                            "account": "proj",
                            "qos": "normal",
                            "max-nodes": 2,
                            "max-gpus-per-node": 4,
                            "max-cpus-per-node": 64,
                            "max-mem-per-node": "64000M",
                            "max-time": "08:00:00",
                            "default-time": "01:00:00",
                        },
                    },
                },
            }
        },
    }


def managed_node(
    partition: str = "gpu-long",
    node: str = "n1",
    *,
    cpus: int = 64,
    gpus: int = 4,
    memory_mib: int = 64000,
) -> dict:
    return {
        "partition": partition,
        "node": node,
        "state": "idle",
        "state_flags": [],
        "unavailable": False,
        "cpus": cpus,
        "memory_mib": memory_mib,
        "gres": f"gpu:a100:{gpus}" if gpus else "",
        "gpus": [{"type": "a100", "count": gpus}] if gpus else [],
        "gpu_count": gpus,
        "features": ["gpu"] if gpus else [],
        "partition_state": "up",
        "partition_unavailable": False,
        "partition_time_limit_minutes": 60,
        "partition_time_limit_unlimited": False,
        "partition_node_count": 1,
    }


def managed_helper_results(helper, *, test_status="ok", test_code="test_passed"):
    helper.set_result(
        "INSPECT",
        status="ok",
        code="ok",
        records=[
            managed_node("gpu-long", "n3"),
            managed_node("gpu", "n2"),
            managed_node("gpu-debug", "n1", cpus=24, gpus=1),
        ],
        observed_at="2023-11-14T22:13:20Z",
    )
    helper.set_result(
        "TEST_ONLY",
        status=test_status,
        code=test_code,
        records=[
            {
                "submitted": False,
                "test_only": True,
                "exit_status": 0 if test_status == "ok" else 1,
                "diagnostics": [],
            }
        ],
    )
    helper.set_result(
        "SUBMIT",
        status="ok",
        code="accepted",
        records=[
            {
                "scheduler_id": "55555",
                "cluster": "testcluster",
                "managed_job_id": "job-x",
            }
        ],
    )
    helper.set_result(
        "OBSERVE",
        status="ok",
        code="ok",
        records=[{"scheduler_id": "55555", "state": "PENDING", "partition": "gpu"}],
    )
    helper.set_result(
        "CANCEL",
        status="ok",
        code="cancel_requested",
        records=[{"scheduler_id": "55555", "cancel_requested": True}],
    )


class ManagedTunnel:
    def __init__(self, *, mux=None, deploy_dir="/scratch/agent/bundle"):
        self.connection = object()
        self.route = "rosi"
        self.local_port = None
        self.provisioned_endpoint = None
        self.mux = mux
        self.deploy_dir = deploy_dir
        self._alive = True

    def is_alive(self):
        return self._alive

    async def stop(self, *, close_connection=True):
        self._alive = False


async def open_managed_gateway(
    tmp_path,
    *,
    raw=None,
    mode="mux",
    helper_protocol=3,
    max_sessions=1,
    configure_helper=True,
    state_name="state",
    open_route=True,
):
    harness = MuxTestHarness(
        max_sessions=max_sessions, protocol=3, timeout=5.0
    )
    if helper_protocol != 3:
        harness.helper.set_protocol(helper_protocol)
    await harness.open_route("rosi")
    if mode == "mux":
        session = await harness.open_mux(route="rosi")
    else:
        session = await harness.open_direct(route="rosi")
    helper = harness.helper
    if configure_helper:
        managed_helper_results(helper)
    cfg = parse_config(copy.deepcopy(raw if raw is not None else managed_raw()))
    transport = SlurmOpsTransport(session_provider=lambda target: session)
    gw = Gateway(
        cfg,
        state_root=tmp_path / state_name,
        slurm_transport=transport,
    )

    async def opener(target, route, factor):
        return ManagedTunnel(mux=session if mode == "mux" else None)

    gw.route_opener = opener
    if open_route:
        await gw.open_target("rosi")
    return SimpleNamespace(
        gw=gw,
        harness=harness,
        helper=helper,
        session=session,
        cfg=cfg,
        transport=transport,
    )


async def managed_client(gw):
    return await make_client(gw)


# ---------------------------------------------------------------------------
# C04: shared resolver in gateway preview (CPU replacement, no GPU leakage)
# ---------------------------------------------------------------------------


async def test_c04_gateway_preview_cpu_queue_no_gpu_flags_and_rejects_gpu_override(
    tmp_path,
):
    raw = managed_raw()
    raw["clients"]["A"]["allowed_queues"] = {"rosi": ["cpu"]}
    raw["clients"]["B"]["allowed_queues"] = {"rosi": ["cpu"]}
    raw["clients"]["C"]["allowed_queues"] = {"rosi": ["cpu"]}
    raw["resource_pools"]["rosi-pool"]["max-total-gpus"] = 0
    raw["targets"]["rosi"]["slurm"]["default-queue"] = "cpu"
    raw["targets"]["rosi"]["slurm"].pop("shared-queue", None)
    raw["targets"]["rosi"]["slurm"]["queues"] = {
        "cpu": {
            "partition": "cpu",
            "account": "proj",
            "qos": "normal",
            "max-nodes": 1,
            "max-gpus-per-node": 0,
            "max-cpus-per-node": 64,
            "max-mem-per-node": "64000M",
            "max-time": "02:00:00",
            "default-time": "00:20:00",
            "node": {"cpus": 64, "gpus": 0, "memory": "64000M"},
            "allocation": {
                "single-node": "cpu-proportional",
                "multi-node": "full",
                "max-nodes": 1,
            },
            "stages": {
                "sbatch": {"ntasks-per-node": 1},
                "sbatch-map": {
                    "nodes": "nodes",
                    "cpus-per-node": "cpus-per-task",
                    "memory-per-node": "mem",
                },
                "srun": {"ntasks-per-node": 1},
                "srun-map": {
                    "nodes": "nodes",
                    "cpus-per-node": "cpus-per-task",
                },
            },
        }
    }
    env = await open_managed_gateway(tmp_path, raw=raw, open_route=False)
    try:
        client = await managed_client(env.gw)
        headers = auth("tok-a")
        resp = await client.post(
            "/v1/targets/rosi/preview", headers=headers, json={"queue": "cpu"}
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["queue"] == "cpu"
        assert body["resources"]["gpus"] == 0
        assert body["resources"]["cpus"] > 0
        assert body["quota_remaining"]["pool"]["remaining"]["gpus"] == 0
        assert "--gres" not in " ".join(body["sbatch_args"])
        assert "--gpus-per-node" not in " ".join(body["sbatch_args"])
        # A typed CPU request cannot fall through to a GPU queue.
        resp = await client.post(
            "/v1/targets/rosi/preview",
            headers=headers,
            json={"queue": "cpu", "overrides": {"gpus-per-node": 1}},
        )
        assert resp.status == 400 or resp.status == 422
        # Legacy/raw parameter spelling is rejected before any RPC.
        resp = await client.post(
            "/v1/targets/rosi/preview",
            headers=headers,
            json={"parameters": {"wrap": "true"}},
        )
        assert resp.status == 400
        assert env.helper.requests == []
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


# ---------------------------------------------------------------------------
# P02 / P04: shared creation, implicit paths, raw HTTP bypasses
# ---------------------------------------------------------------------------


async def test_p02_p04_shared_create_grants_implicit_paths_and_raw_bypasses(tmp_path):
    env = await open_managed_gateway(tmp_path)
    try:
        client = await managed_client(env.gw)
        # B lacks shared_create and cannot create the shared job.
        resp = await client.post(
            "/v1/targets/rosi/shared", headers=auth("tok-b"), json={}
        )
        assert resp.status == 403, await resp.text()
        assert (await resp.json())["code"] == "operation_denied"
        assert env.helper.submission_requests == 0

        # connect/refresh must not implicitly create a shared job.
        resp = await client.post("/v1/targets/rosi/connect", headers=auth("tok-a"), json={})
        assert resp.status == 200, await resp.text()
        resp = await client.post(
            "/v1/targets/rosi/refresh", headers=auth("tok-admin"), json={}
        )
        assert resp.status == 200, await resp.text()
        assert env.gw._active_shared_records("rosi") == []
        assert env.helper.submission_requests == 0

        # Raw HTTP bypasses on /sbatch: forbidden parameters, nested/unknown
        # fields, conflicting override sources, oversized/duplicate JSON.
        bypasses = [
            {"parameters": {"wrap": "true"}},
            {"parameters": {"sbatch_script": "#!/bin/sh"}},
            {"parameters": {"set": {"nodes": 1}, "extra": 1}},
            {"set": {"nodes": True}},
            {"set": {"nodes": {"nested": 1}}},
            {"set": {}, "overrides": {}},
            {"overrides": {"account": "proj"}},
            {"overrides": {"partition": "cpu"}},
            {"sbatch_script": "#!/bin/sh"},
            {"unknown": 1},
        ]
        for payload in bypasses:
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json=payload,
            )
            assert resp.status == 400, (payload, resp.status, await resp.text())
            body = await resp.json()
            assert body["code"] == "invalid_request"
        # Duplicate JSON keys rejected.
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers={**auth("tok-a"), "Content-Type": "application/json"},
            data='{"request_id":"x","request_id":"y"}',
        )
        assert resp.status == 400
        # Oversized body rejected (65536 byte cap).
        big = json.dumps({"request_id": "a" * 70000})
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers={**auth("tok-a"), "Content-Type": "application/json"},
            data=big,
        )
        assert resp.status == 413
        assert env.helper.submission_requests == 0
        assert env.helper.requests == []
        assert env.gw.job_store is not None
        assert env.gw.job_store.scan() == []

        # Shared creation by an allowed client, then queue switching/overrides
        # are rejected and non-authorized principals cannot use it implicitly.
        resp = await client.post(
            "/v1/targets/rosi/shared", headers=auth("tok-a"), json={}
        )
        assert resp.status == 200, await resp.text()
        shared = await resp.json()
        shared_id = shared["job_id"]
        assert shared["job"]["kind"] == "shared"
        assert shared["job"]["queue"] == "short"
        assert env.helper.submission_requests == 1
        resp = await client.post(
            "/v1/targets/rosi/shared",
            headers=auth("tok-a"),
            json={"set": {"nodes": 2}},
        )
        assert resp.status == 400
        resp = await client.post(
            "/v1/targets/rosi/shared",
            headers=auth("tok-a"),
            json={"root_mode": "clean"},
        )
        assert resp.status == 400
        with pytest.raises(PolicyError) as switch:
            await env.gw.target_shared("rosi", env.gw.auth.authenticate_bearer("Bearer tok-a"), queue="long")
        assert switch.value.code == "operation_denied"
        # C has only queue long -> no shared-use capability on shared queue
        # short: explicit job lookup, no-ID exec/PTY/files all look absent.
        resp = await client.get(f"/v1/jobs/{shared_id}", headers=auth("tok-c"))
        assert resp.status == 404
        resp = await client.post(
            "/v1/exec",
            headers=auth("tok-c"),
            json={"target": "rosi", "command": "true"},
        )
        assert resp.status == 404
        resp = await client.post(
            "/v1/sessions",
            headers=auth("tok-c"),
            json={"target": "rosi"},
        )
        assert resp.status == 404
        resp = await client.get(
            "/v1/files/list",
            headers=auth("tok-c"),
            params={"target": "rosi", "path": "/"},
        )
        assert resp.status == 404
        resp = await client.get("/v1/jobs", headers=auth("tok-c"))
        assert resp.status == 200
        assert [j["job_id"] for j in (await resp.json())["jobs"]] == []

        # Revocation: reload config removing A's queue grants.  New use is
        # blocked for A, while operator cleanup still cancels the shared job.
        revoked_raw = managed_raw()
        revoked_raw["clients"]["A"].pop("allowed_queues", None)
        revoked_raw["clients"]["A"].pop("shared_create", None)
        import compute_mcp.config as config_mod

        new_cfg = config_mod.parse_config(revoked_raw)
        await env.gw.apply_config(new_cfg)
        resp = await client.get(f"/v1/jobs/{shared_id}", headers=auth("tok-a"))
        assert resp.status == 404
        resp = await client.post(
            "/v1/exec",
            headers=auth("tok-a"),
            json={"target": "rosi", "command": "true"},
        )
        assert resp.status == 404
        resp = await client.post(
            f"/v1/jobs/{shared_id}/cancel", headers=auth("tok-admin")
        )
        assert resp.status == 200, await resp.text()
        assert (await resp.json())["state"] == "stopping"
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


# ---------------------------------------------------------------------------
# Q02 / P05: replay after default change, stale policy and cache isolation
# ---------------------------------------------------------------------------


async def test_q02_p05_gateway_replay_default_change_and_stale_policy(
    tmp_path, monkeypatch, caplog
):
    import logging
    import time as time_module

    env = await open_managed_gateway(tmp_path)
    try:
        client = await managed_client(env.gw)
        headers = auth("tok-a")
        # Submit once with omitted queue -> default short.
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=headers,
            json={"request_id": "q02", "overrides": {"gpus-per-node": 1}},
        )
        assert resp.status == 200, await resp.text()
        first = await resp.json()
        assert first["queue"] == "short"
        assert first["plan_digest"].startswith("sha256:")
        assert env.helper.submission_requests == 1

        # Operator changes default-queue to long and reloads atomically.
        changed = managed_raw()
        changed["targets"]["rosi"]["slurm"]["default-queue"] = "long"
        import compute_mcp.config as config_mod

        new_cfg = config_mod.parse_config(changed)
        await env.gw.apply_config(new_cfg)

        # Same request id with omitted queue replays the original job (short),
        # never relabeling or submitting again.
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=headers,
            json={"request_id": "q02", "overrides": {"gpus-per-node": 1}},
        )
        assert resp.status == 200, await resp.text()
        replay = await resp.json()
        assert replay["job_id"] == first["job_id"]
        assert replay["queue"] == "short"
        assert env.helper.submission_requests == 1
        assert len(env.gw.job_store.scan()) == 1

        # Changed explicit intent under the same request id conflicts.
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=headers,
            json={"request_id": "q02", "queue": "long"},
        )
        assert resp.status == 409
        assert (await resp.json())["code"] == "request_id_conflict"
        assert env.helper.submission_requests == 1

        # Inspection cache is per principal and invalidated on reload/revocation.
        caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=headers,
            json={"operation": "partitions", "queue": "short"},
        )
        assert resp.status == 200, await resp.text()
        assert resp.headers.get("X-Correlation-ID")
        calls_after_first = len(env.helper.requests)
        # Cache hit for the identical principal/filter/revision query.
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=headers,
            json={"operation": "partitions", "queue": "short"},
        )
        assert resp.status == 200, await resp.text()
        assert len(env.helper.requests) == calls_after_first
        # B is restricted to short: a different principal never reads A's
        # cached rows (it triggers its own remote call) and cannot ask long.
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-b"),
            json={"operation": "partitions", "queue": "short"},
        )
        assert resp.status == 200, await resp.text()
        assert len(env.helper.requests) == calls_after_first + 1
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-b"),
            json={"operation": "partitions", "queue": "long"},
        )
        assert resp.status == 404
        # Narrow A's queue grants; cache for the old revision cannot be read.
        narrowed = copy.deepcopy(changed)
        narrowed["clients"]["A"]["allowed_queues"] = {"rosi": ["long"]}
        narrowed["clients"]["A"]["slurm_tests"] = {"rosi": ["gpu-long"]}
        await env.gw.apply_config(config_mod.parse_config(narrowed))
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=headers,
            json={"operation": "partitions", "queue": "short"},
        )
        assert resp.status in (403, 404)

        # Draft created once; after a policy reload the stale export is rejected.
        full = managed_raw()
        await env.gw.apply_config(config_mod.parse_config(full))
        resp = await client.post(
            "/v1/targets/rosi/drafts",
            headers=headers,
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
        changed2 = copy.deepcopy(full)
        changed2["resource_pools"]["rosi-pool"]["max-tests-per-minute"] = 3
        await env.gw.apply_config(config_mod.parse_config(changed2))
        resp = await client.post(
            f"/v1/targets/rosi/drafts/{draft['draft_id']}/export",
            headers=auth("tok-admin"),
            json={"revision": 1},
        )
        assert resp.status == 409
        assert (await resp.json())["code"] == "stale_policy"
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


# ---------------------------------------------------------------------------
# D03 / E01: test-only lifecycle, grants, three identities
# ---------------------------------------------------------------------------


async def test_d03_e01_draft_test_only_grants_and_three_identities(tmp_path):
    initial = managed_raw()
    initial["clients"]["A"]["allowed_queues"] = {"rosi": ["short"]}
    env = await open_managed_gateway(tmp_path, raw=initial)
    try:
        client = await managed_client(env.gw)
        headers_a = auth("tok-a")
        # B has no test grant -> denied before any remote test.
        resp = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=auth("tok-b"),
            json={"queue": "short"},
        )
        assert resp.status == 403
        assert env.helper.test_only_requests == 0
        assert env.helper.submission_requests == 0

        # Invalid association pair fails at draft creation before any RPC.
        resp = await client.post(
            "/v1/targets/rosi/drafts",
            headers=headers_a,
            json={
                "partition": "gpu-long",
                "name": "bad-long",
                "association": {"account": "proj-x", "qos": "normal"},
            },
        )
        assert resp.status == 403
        assert env.helper.test_only_requests == 0

        # A creates a draft for the discoverable physical partition and tests
        # it through the dedicated TEST_ONLY path (never submit).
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
        did = draft["draft_id"]
        resp = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=headers_a,
            json={"draft_id": did, "revision": 1},
        )
        assert resp.status == 200, await resp.text()
        tested = await resp.json()
        assert tested["status"] == "passed"
        assert tested["submitted"] is False
        assert tested["resources_allocated"] is False
        assert tested["authorization_guaranteed"] is False
        assert "job_id" not in tested
        assert env.helper.test_only_requests == 1
        assert env.helper.submission_requests == 0
        assert env.helper.real_submissions == 0
        assert env.gw.job_store.scan() == []

        # Mixed selectors/unknown fields rejected 400 without RPC.
        for bad in (
            {"draft_id": did, "revision": 1, "queue": "short"},
            {"queue": "short", "unknown": 1},
            {},
        ):
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test", headers=headers_a, json=bad
            )
            assert resp.status == 400, (bad, resp.status)
        assert env.helper.test_only_requests == 1

        # Edited/stale draft revision is rejected.
        resp = await client.post(
            "/v1/targets/rosi/drafts",
            headers=headers_a,
            json={
                "partition": "gpu-long",
                "name": "rosi-long",
                "overrides": {"gpus-per-node": 2},
                "walltime": "00:10:00",
                "association": {"account": "proj-a", "qos": "normal"},
                "previous": did,
            },
        )
        assert resp.status == 200, await resp.text()
        rev2 = await resp.json()
        assert rev2["revision"] == 2
        resp = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=headers_a,
            json={"draft_id": did, "revision": 1},
        )
        assert resp.status == 409
        assert (await resp.json())["code"] == "stale_draft"

        # A does not have queue long yet: no live submission grant.
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=headers_a,
            json={"queue": "long", "request_id": "e01-long"},
        )
        assert resp.status == 404
        assert env.helper.submission_requests == 0

        # Operator separately approves queue long for A via reload.
        approved = managed_raw()
        approved["clients"]["A"]["allowed_queues"] = {"rosi": ["short", "long"]}
        import compute_mcp.config as config_mod

        await env.gw.apply_config(config_mod.parse_config(approved))
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=headers_a,
            json={
                "queue": "long",
                "overrides": {"gpus-per-node": 2},
                "request_id": "e01-long",
            },
        )
        assert resp.status == 200, await resp.text()
        job = await resp.json()
        assert job["state"] == "pending"
        assert job["queue"] == "long"
        assert env.helper.submission_requests == 1
        assert env.helper.real_submissions == 1
        assert len(env.gw.job_store.scan()) == 1

        # B cannot see, list, or cancel A's private job or select long.
        resp = await client.get(f"/v1/jobs/{job['job_id']}", headers=auth("tok-b"))
        assert resp.status == 404
        resp = await client.post(
            f"/v1/jobs/{job['job_id']}/cancel", headers=auth("tok-b")
        )
        assert resp.status == 404
        resp = await client.get("/v1/jobs", headers=auth("tok-b"))
        assert (await resp.json())["jobs"] == []
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-b"),
            json={"queue": "long", "request_id": "b-long"},
        )
        assert resp.status == 404
        resp = await client.get("/v1/targets/rosi/slurm-capabilities", headers=auth("tok-b"))
        caps = await resp.json()
        assert "long" not in caps["queue_profiles"]
        assert "submit" in caps["operations"]
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


# ---------------------------------------------------------------------------
# D03 unsupported site + direct/mux v3 transport scenarios
# ---------------------------------------------------------------------------


async def test_d03_unsupported_site_never_falls_back_and_direct_mux_v3(tmp_path):
    # Old helper protocol (2) -> capabilities unavailable, zero RPC.
    old = await open_managed_gateway(tmp_path, helper_protocol=2, state_name="state-old")
    try:
        client = await managed_client(old.gw)
        resp = await client.get(
            "/v1/targets/rosi/slurm-capabilities", headers=auth("tok-a")
        )
        assert resp.status == 200
        caps = await resp.json()
        assert caps["helper_available"] is False
        assert caps["helper"]["reason"] in ("unsupported_protocol", "unsupported_capability")
        resp = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=auth("tok-a"),
            json={"queue": "short"},
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["status"] == "unsupported"
        assert body["submitted"] is False
        assert old.helper.requests == []
        assert old.helper.real_submissions == 0
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-a"),
            json={"operation": "partitions", "queue": "short"},
        )
        assert resp.status == 200
        assert (await resp.json())["unavailable"] is True
        assert old.helper.requests == []
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-a"),
            json={"queue": "short", "request_id": "old-helper"},
        )
        assert resp.status in (409, 502, 503)
        assert old.helper.submission_requests == 0
        assert old.helper.real_submissions == 0
        await client.close()
    finally:
        await old.gw.stop()
        await old.harness.close()

    # Direct session and MaxSessions=1 mux v3 both work over one session.
    for mode, state_name in (("direct", "state-direct"), ("mux", "state-mux")):
        env = await open_managed_gateway(
            tmp_path, mode=mode, max_sessions=1, state_name=state_name
        )
        try:
            client = await managed_client(env.gw)
            resp = await client.post(
                "/v1/targets/rosi/slurm",
                headers=auth("tok-a"),
                json={"operation": "partitions", "queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            page = await resp.json()
            assert page["unavailable"] is False
            assert page["zero_capacity"] is False
            resp = await client.post(
                "/v1/targets/rosi/sbatch-test",
                headers=auth("tok-a"),
                json={"queue": "short"},
            )
            assert resp.status == 200, await resp.text()
            assert (await resp.json())["status"] == "passed"
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json={"queue": "short", "request_id": f"{mode}-req"},
            )
            assert resp.status == 200, await resp.text()
            job = await resp.json()
            assert job["job_id"]
            assert env.helper.submission_requests == 1
            assert env.harness.sessions_opened == 1
            assert env.harness.second_session_detected is False
            assert env.harness.violations == []
            await client.close()
        finally:
            await env.gw.stop()
            await env.harness.close()


async def test_r8_console_operator_identity_configured_admin_and_no_widening(
    tmp_path,
):
    env = await open_managed_gateway(tmp_path)
    try:
        operator = env.gw._operator_client()
        assert operator.client_id == "admin"
        assert operator.is_admin
        # Admin has no configured queue/shared grants: the console still fails
        # closed rather than widening normal client grants.
        with pytest.raises(PolicyError) as denied:
            await env.gw.target_shared("rosi", operator)
        assert denied.value.code == "operation_denied"
        assert env.helper.submission_requests == 0
    finally:
        await env.gw.stop()
        await env.harness.close()

    raw = managed_raw()
    raw["clients"]["admin"].update(
        {
            "job_limits": {"rosi": 1},
            "allowed_queues": {"rosi": ["short", "long"]},
            "shared_create": {"rosi": True},
        }
    )
    env2 = await open_managed_gateway(tmp_path, raw=raw, state_name="state2")
    try:
        operator = env2.gw._operator_client()
        assert operator.client_id == "admin"
        result = await env2.gw.target_shared("rosi", operator)
        record = env2.gw.job_store.load_record(result["job_id"])
        assert record.owner_client_id == "admin"
        # A configured administrator is still an ordinary creating principal
        # for shared work: its jobs stay in its own pool bucket/limits.
        assert record.owner_bucket == "admin"
        cancelled = await env2.gw.cancel_job(operator, result["job_id"])
        assert cancelled["state"] == "stopping"
    finally:
        await env2.gw.stop()
        await env2.harness.close()


def test_r8_operator_client_fallback_uses_operator_principal(tmp_path):
    targets = {"frontier": _target()}
    cfg = GatewayConfig(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets=targets,
        clients={
            "agent": ClientConfig(
                client_id="agent",
                token_sha256=hash_token("agent-token"),
                targets=("frontier",),
            )
        },
    )
    gw = Gateway(cfg, state_root=tmp_path / "state")
    assert gw._operator_client().client_id == jobs.OPERATOR_PRINCIPAL
    assert gw._operator_client().is_admin is True


async def test_r8_managed_job_refuses_legacy_attach_and_keeps_charge(tmp_path):
    env = await open_managed_gateway(tmp_path)
    try:
        client = await managed_client(env.gw)
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-a"),
            json={"queue": "short", "request_id": "r8-attach-guard"},
        )
        assert resp.status == 200, await resp.text()
        job_id = (await resp.json())["job_id"]
        record = env.gw.job_store.load_record(job_id)
        assert record.slurm_job_id == "55555"
        env.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[
                {
                    "scheduler_id": "55555",
                    "state": "RUNNING",
                    "partition": "gpu-debug",
                    "job_name": f"computemcp-{record.job_id}",
                    "comment": record.correlation_token,
                    "user": "agent",
                    "managed_job_id": record.job_id,
                }
            ],
        )

        class AttachSpy:
            def __init__(self) -> None:
                self.calls = 0

            async def attach(self, record):
                self.calls += 1
                return {
                    "node": "n1",
                    "relay_endpoint": "127.0.0.1:4100",
                }

        spy = AttachSpy()
        env.gw.provisioner = spy
        await env.gw.poll_jobs_once()
        updated = env.gw.job_store.load_record(job_id)
        assert updated.state == jobs.STARTING
        assert updated.charged is True
        assert updated.relay_endpoint is None
        assert spy.calls == 0
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_l2_diagnose_http_owned_job_projection_and_foreign_isolation(tmp_path):
    env = await open_managed_gateway(tmp_path)
    try:
        env.helper.set_result(
            "SUBMIT",
            status="ok",
            code="accepted",
            records=[
                {
                    "scheduler_id": "55555",
                    "cluster": "testcluster",
                    "managed_job_id": "job-x",
                }
            ],
        )
        client = await managed_client(env.gw)
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-a"),
            json={"queue": "short", "request_id": "diag-job"},
        )
        assert resp.status == 200, await resp.text()
        job = await resp.json()
        record = env.gw.job_store.load_record(job["job_id"])
        env.helper.set_result(
            "INSPECT",
            status="ok",
            code="ok",
            records=[
                {
                    "source": "squeue",
                    "scheduler_id": "55555",
                    "state": "PENDING",
                    "partition": "gpu-debug",
                    "job_name": f"computemcp-{record.job_id}",
                    "managed_job_id": record.job_id,
                    "comment": record.correlation_token,
                    "cluster": "testcluster",
                    "user": "agent",
                    "cpus": 1,
                    "nodes": 1,
                    "time": "0:00",
                    "nodelist": None,
                    "reason": "Resources",
                    "estimated_start": None,
                }
            ],
            observed_at="2023-11-14T22:13:20Z",
        )
        resp = await client.post(
            f"/v1/jobs/{job['job_id']}/diagnose",
            headers=auth("tok-a"),
            json={},
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body["job_id"] == job["job_id"]
        assert body["state"] == "PENDING"
        assert body["reason"] == "Resources"
        assert body["suggestion"]
        assert "SECRET" not in json.dumps(body)
        assert record.correlation_token not in json.dumps(body)
        # Foreign/unknown ids produce identical 404s and no remote call.
        before = len(env.helper.requests)
        resp = await client.post(
            f"/v1/jobs/{job['job_id']}/diagnose",
            headers=auth("tok-b"),
            json={},
        )
        assert resp.status == 404
        resp = await client.post(
            "/v1/jobs/job-" + "0" * 32 + "/diagnose",
            headers=auth("tok-a"),
            json={},
        )
        assert resp.status == 404
        assert len(env.helper.requests) == before
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_r9_incomplete_managed_binding_fails_closed_without_duplicate_submit(
    tmp_path,
):
    from compute_mcp import jobs as jobs_mod
    from compute_mcp.slurm_policy import ResourceVector

    env = await open_managed_gateway(tmp_path)
    try:
        gw = env.gw
        gw._ensure_jobs()
        store = gw.job_store
        incomplete = jobs_mod.JobRecord(
            job_id=jobs_mod.new_job_id(),
            request_id="incomplete-ready",
            owner_client_id="A",
            target="rosi",
            kind="private",
            schema_version=2,
            state=jobs_mod.READY,
            slurm_job_id="55555",
            queue="short",
            partition="gpu-debug",
            resources=ResourceVector(
                nodes=1, gpus=1, cpus=24, memory_mib=64000
            ),
            walltime_minutes=10,
            plan_digest="sha256:" + "b" * 64,
            policy_revision="sha256:" + "c" * 64,
            correlation_token="cmcp-broken",
            scheduler_binding="cmcp-broken",
        )
        store.save_record(incomplete)
        assert incomplete.has_managed_binding is False
        assert gw._managed_record_complete(incomplete) is False

        class NeverLegacy:
            def __init__(self):
                self.calls = 0

            async def attach(self, record):
                self.calls += 1
                raise AssertionError("legacy attach must never run")

        spy = NeverLegacy()
        gw.provisioner = spy
        env.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[{"scheduler_id": "55555", "state": "RUNNING"}],
        )
        assert await gw._managed_attach_dispatch(incomplete) is None
        assert await gw._managed_detach_dispatch(incomplete) is False
        await gw._reattach_ready_jobs("rosi")
        assert spy.calls == 0
        assert store.load_record(incomplete.job_id).state == jobs_mod.READY
        assert store.load_record(incomplete.job_id).charged is True

        client = await managed_client(gw)
        try:
            resp = await client.post(
                "/v1/exec",
                headers=auth("tok-a"),
                json={
                    "target": "rosi",
                    "job_id": incomplete.job_id,
                    "command": "id",
                },
            )
            assert resp.status == 409, await resp.text()

            try:
                await gw._managed_submit_dispatch(incomplete)
            except jobs_mod.SchedulerRejected as exc:
                assert str(exc) == "managed_binding_missing"
            else:
                raise AssertionError("expected SchedulerRejected")
            assert env.helper.submission_requests == 0
        finally:
            await client.close()

        # A STARTING record with an incomplete binding is not attached and
        # keeps its full charge.
        starting = jobs_mod.JobRecord(
            job_id=jobs_mod.new_job_id(),
            request_id="incomplete-starting",
            owner_client_id="A",
            target="rosi",
            kind="private",
            schema_version=2,
            state=jobs_mod.STARTING,
            slurm_job_id="55555",
            queue="short",
            partition="gpu-debug",
            resources=ResourceVector(
                nodes=1, gpus=1, cpus=24, memory_mib=64000
            ),
            walltime_minutes=10,
            plan_digest="sha256:" + "d" * 64,
            policy_revision="sha256:" + "e" * 64,
            correlation_token="cmcp-broken2",
            scheduler_binding="cmcp-broken2",
        )
        store.save_record(starting)
        await gw.poll_jobs_once()
        after = store.load_record(starting.job_id)
        assert after.state == jobs_mod.STARTING
        assert after.charged is True
        assert after.relay_endpoint is None
        assert spy.calls == 0
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_r9_managed_submit_without_settings_source_fails_closed(tmp_path):
    raw = managed_raw()
    raw["targets"]["rosi"]["container"].pop("storage-root")
    env = await open_managed_gateway(tmp_path, raw=raw)
    try:
        client = await managed_client(env.gw)
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-a"),
            json={"queue": "short", "request_id": "no-settings-source"},
        )
        assert resp.status == 422, await resp.text()
        body = await resp.json()
        assert body["code"] in (
            "managed_settings_invalid",
            "plan_invalid",
        )
        assert env.helper.submission_requests == 0
        assert env.gw.job_store.scan() == []
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


# ---------------------------------------------------------------------------
# R11 (DEF-1): managed submission uncertainty recovery by stable token binding
# ---------------------------------------------------------------------------

R11_BINDING_ID = "55555"


def _r11_binding_row(record, *, scheduler_id=R11_BINDING_ID, state="PENDING",
                     partition="gpu-debug", job_name=None, comment=None,
                     user="agent", managed_job_id=None):
    return {
        "source": "squeue",
        "scheduler_id": scheduler_id,
        "state": state,
        "partition": partition,
        "job_name": job_name if job_name is not None else f"computemcp-{record.job_id}",
        "comment": comment if comment is not None else record.correlation_token,
        "user": user,
        "managed_job_id": managed_job_id if managed_job_id is not None else record.job_id,
    }


def _r11_observe_binding_requests(helper, record):
    return [
        req
        for req in helper.requests
        if isinstance(req, dict)
        and req.get("op") == "OBSERVE"
        and req.get("managed_job_id") == record.job_id
        and req.get("correlation_token") == record.correlation_token
        and req.get("scheduler_id") is None
    ]


async def _r11_crash_managed_submit(
    tmp_path, *, mode, phase, state_name="state"
):
    raw = managed_raw()
    raw["resource_pools"]["rosi-pool"]["max-active-jobs"] = 1
    env = await open_managed_gateway(tmp_path, raw=raw, mode=mode)
    request_id = f"r11-{phase}"
    try:
        client = await managed_client(env.gw)
        env.gw._ensure_jobs()
        if phase == "after_accept":
            def hook(name, record):
                if name == "after_submit_accept":
                    raise RuntimeError("simulated crash after accept")
            env.gw.jobs._phase_hook = hook
        else:
            env.helper.set_result(
                "SUBMIT", status="timeout", code="timeout", records=[]
            )
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-a"),
            json={"queue": "short", "request_id": request_id},
        )
        assert resp.status >= 500, (phase, resp.status, await resp.text())
        env.gw.jobs._phase_hook = None
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()
    records = jobs.JobStore(tmp_path / state_name).scan()
    assert len(records) == 1
    crashed = records[0]
    assert crashed.charged is True
    assert crashed.slurm_job_id is None
    if phase == "after_accept":
        assert crashed.state == jobs.SUBMITTING
    else:
        assert crashed.state == jobs.SUBMISSION_UNKNOWN
    return raw, crashed, request_id


@pytest.mark.parametrize("mode", ["direct", "mux"])
@pytest.mark.parametrize("phase", ["after_accept", "lost_reply"])
async def test_r11_managed_recovery_by_binding_direct_and_mux(
    tmp_path, mode, phase
):
    raw, crashed, request_id = await _r11_crash_managed_submit(
        tmp_path, mode=mode, phase=phase
    )
    env2 = await open_managed_gateway(
        tmp_path,
        raw=raw,
        mode=mode,
        open_route=False,
        configure_helper=False,
    )
    try:
        env2.helper.set_result(
            "SUBMIT",
            status="ok",
            code="accepted",
            records=[
                {
                    "scheduler_id": R11_BINDING_ID,
                    "cluster": "testcluster",
                    "managed_job_id": crashed.job_id,
                }
            ],
        )
        env2.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[_r11_binding_row(crashed)],
        )
        await env2.gw.open_target("rosi")
        recovered = env2.gw.job_store.load_record(crashed.job_id)
        assert recovered.slurm_job_id == R11_BINDING_ID
        assert recovered.state == jobs.PENDING
        assert recovered.charged is True
        assert recovered.uncertainty_code is None
        assert env2.helper.submission_requests == 0
        binding_requests = _r11_observe_binding_requests(env2.helper, crashed)
        assert len(binding_requests) == 1
        assert env2.helper.submission_requests == 0

        # Replay by request id returns the recovered record, no resubmit.
        client = await managed_client(env2.gw)
        try:
            resp = await client.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json={"queue": "short", "request_id": request_id},
            )
            assert resp.status == 200, await resp.text()
            body = await resp.json()
            assert body["job_id"] == crashed.job_id
            assert body["slurm_job_id"] == R11_BINDING_ID
        finally:
            await client.close()
        assert env2.helper.submission_requests == 0

        # Authoritative terminal evidence releases the charge exactly once.
        releases = []
        original_release = env2.gw.quota.release

        async def counting_release(job_id, *, definitive=False):
            if definitive:
                releases.append(job_id)
            return await original_release(job_id, definitive=definitive)

        env2.gw.quota.release = counting_release
        env2.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[_r11_binding_row(crashed, state="COMPLETED")],
        )
        await env2.gw.poll_jobs_once()
        terminal = env2.gw.job_store.load_record(crashed.job_id)
        assert terminal.state == jobs.TERMINAL
        assert terminal.charged is False
        await env2.gw.poll_jobs_once()
        await env2.gw.jobs.reconcile_all()
        assert env2.gw.job_store.load_record(crashed.job_id).charged is False
        assert releases == [crashed.job_id]
        assert env2.helper.submission_requests == 0
    finally:
        await env2.gw.stop()
        await env2.harness.close()


async def test_r11_no_match_ambiguity_and_retry_keep_charge_without_submit(
    tmp_path,
):
    raw, crashed, _request_id = await _r11_crash_managed_submit(
        tmp_path, mode="direct", phase="after_accept"
    )
    env2 = await open_managed_gateway(
        tmp_path,
        raw=raw,
        mode="direct",
        open_route=False,
        configure_helper=False,
    )
    try:
        # Zero matches: binding_not_found is inconclusive -> uncertainty stays.
        env2.helper.set_result(
            "OBSERVE",
            status="inconclusive",
            code="binding_not_found",
            records=[],
        )
        await env2.gw.open_target("rosi")
        held = env2.gw.job_store.load_record(crashed.job_id)
        assert held.slurm_job_id is None
        assert held.state == jobs.SUBMISSION_UNKNOWN
        assert held.charged is True
        assert held.uncertainty_code == "reconcile_no_scheduler_record"
        assert env2.helper.submission_requests == 0

        # Multiple matching scheduler ids: gateway fail-closed even if a
        # helper returned both; charge retained and no guess.
        env2.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[
                _r11_binding_row(crashed, scheduler_id="55555"),
                _r11_binding_row(crashed, scheduler_id="55556", state="RUNNING"),
            ],
        )
        await env2.gw.poll_jobs_once()
        ambiguous = env2.gw.job_store.load_record(crashed.job_id)
        assert ambiguous.slurm_job_id is None
        assert ambiguous.charged is True
        assert ambiguous.state == jobs.SUBMISSION_UNKNOWN
        assert env2.helper.submission_requests == 0

        # A later reconcile/poll retries and recovers the unique match.
        env2.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[_r11_binding_row(crashed)],
        )
        await env2.gw.poll_jobs_once()
        recovered = env2.gw.job_store.load_record(crashed.job_id)
        assert recovered.slurm_job_id == R11_BINDING_ID
        assert recovered.state == jobs.PENDING
        assert recovered.charged is True
        assert env2.helper.submission_requests == 0
    finally:
        await env2.gw.stop()
        await env2.harness.close()


@pytest.mark.parametrize(
    "overrides",
    [
        {"partition": "gpu-long"},
        {"comment": "cmcp-wrong"},
        {"job_name": "computemcp-job-deadbeef"},
        {"user": ""},
    ],
)
async def test_r11_mismatched_binding_evidence_never_binds_scheduler_id(
    tmp_path, overrides
):
    raw, crashed, _request_id = await _r11_crash_managed_submit(
        tmp_path, mode="direct", phase="after_accept"
    )
    env2 = await open_managed_gateway(
        tmp_path,
        raw=raw,
        mode="direct",
        open_route=False,
        configure_helper=False,
    )
    try:
        bad = _r11_binding_row(crashed, **overrides)
        env2.helper.set_result(
            "OBSERVE", status="ok", code="ok", records=[bad]
        )
        await env2.gw.open_target("rosi")
        held = env2.gw.job_store.load_record(crashed.job_id)
        assert held.slurm_job_id is None
        assert held.state == jobs.SUBMISSION_UNKNOWN
        assert held.charged is True
        assert env2.helper.submission_requests == 0
    finally:
        await env2.gw.stop()
        await env2.harness.close()


async def test_r11_legacy_find_by_token_path_unchanged(tmp_path):
    provisioner = FakeProvisioner()
    provisioner.tokens["cmcp-legacy"] = "4242"
    gw = make_gateway(tmp_path, provisioner=provisioner)
    gw._ensure_jobs()
    record = jobs.JobRecord(
        job_id=jobs.new_job_id(),
        request_id="r11-legacy",
        owner_client_id="agent",
        target="frontier",
        kind="private",
        correlation_token="cmcp-legacy",
        schema_version=1,
    )
    gw.job_store.save_record(record)
    assert await gw.jobs.scheduler.find_by_token("cmcp-legacy") == "4242"


# ---------------------------------------------------------------------------
# R13: restart re-dispatch revalidates the durable managed binding
# ---------------------------------------------------------------------------


async def _r13_authorized_managed_record(
    tmp_path, *, state_name, request_id, queue=None, overrides=None
):
    from compute_mcp.slurm_policy import resolve_effective_plan

    env = await open_managed_gateway(
        tmp_path, state_name=state_name, open_route=False
    )
    try:
        gw = env.gw
        client = gw.auth.authenticate_bearer("Bearer tok-a")
        plan_input = gw._managed_plan_input(
            "rosi",
            client,
            kind="private",
            queue=queue,
            overrides=overrides,
            request_id=request_id,
        )
        snapshot = gw._policy_snapshot()
        plan = resolve_effective_plan(snapshot, plan_input, mode="submit")
        manager = gw._ensure_jobs()
        admission = manager.store.reserve_intent(
            snapshot,
            plan_input,
            plan,
            now=manager._now(),
            settings_factory=gw._managed_settings_factory,
        )
        assert admission.status == "reserved"
        record = admission.record
        decision = manager.store.authorize_dispatch(
            record.job_id,
            admission.dispatch_token or "",
            snapshot,
            now=manager._now(),
        )
        assert decision.status == "reserved"
        assert decision.record is not None
        # Simulate a gateway restart with an in-flight SUBMIT whose outcome is
        # uncertain: durable intent/binding/charge stay, no acknowledgment was
        # recorded and the in-memory plan cache is gone.
        uncertain = manager.store.record_uncertain(
            record.job_id,
            code="submit_uncertain",
            reason="simulated restart lost ack",
            now=manager._now(),
        )
        assert uncertain.state == jobs.SUBMISSION_UNKNOWN
        assert uncertain.charged is True
        assert uncertain.slurm_job_id is None
        assert gw._managed_plans == {}
        return uncertain
    finally:
        await env.gw.stop()
        await env.harness.close()


async def _r13_replay_does_not_resubmit(tmp_path, env, *,
                                        request_id, queue=None, overrides=None):
    from compute_mcp.slurm_policy import resolve_effective_plan

    gw = env.gw
    client = gw.auth.authenticate_bearer("Bearer tok-a")
    plan_input = gw._managed_plan_input(
        "rosi",
        client,
        kind="private",
        queue=queue,
        overrides=overrides,
        request_id=request_id,
    )
    snapshot = gw._policy_snapshot()
    plan = resolve_effective_plan(snapshot, plan_input, mode="submit")
    replay = await gw._ensure_jobs().submit_managed(
        plan,
        plan_input,
        snapshot,
        settings_factory=gw._managed_settings_factory,
    )
    assert gw._managed_plans == {}
    return replay


@pytest.mark.parametrize(
    "request_kwargs",
    [
        {"queue": None, "overrides": None},
        {"queue": "long", "overrides": {"gpus-per-node": 2}},
    ],
    ids=["default-queue", "explicit-overrides"],
)
async def test_r13_restart_redispatch_allows_revalidated_durable_binding(
    tmp_path, request_kwargs
):
    state_name = "state-valid-" + (
        "default" if request_kwargs["queue"] is None else "overrides"
    )
    request_id = "r13-valid-" + state_name
    record = await _r13_authorized_managed_record(
        tmp_path, state_name=state_name, request_id=request_id, **request_kwargs
    )
    env2 = await open_managed_gateway(
        tmp_path, state_name=state_name, open_route=False
    )
    try:
        # A restart replay must never dispatch on its own.
        replay = await _r13_replay_does_not_resubmit(
            tmp_path,
            env2,
            request_id=request_id,
            **request_kwargs,
        )
        assert replay.job_id == record.job_id
        assert env2.helper.submission_requests == 0

        # Explicit re-dispatch with the in-memory plan cache empty rebuilds
        # and verifies the plan from the durable record before submitting.
        fresh = env2.gw.job_store.load_record(record.job_id)
        assert env2.gw._managed_plans == {}
        result = await env2.gw._managed_submit_dispatch(fresh)
        assert result.split(";", 1)[0] == "55555"
        assert env2.helper.submission_requests == 1
        # A second replay still does not submit again.
        replay2 = await _r13_replay_does_not_resubmit(
            tmp_path,
            env2,
            request_id=request_id,
            **request_kwargs,
        )
        assert replay2.job_id == record.job_id
        assert env2.helper.submission_requests == 1
    finally:
        await env2.gw.stop()
        await env2.harness.close()


@pytest.mark.parametrize("tamper", ["tampered_argv", "incomplete_binding"])
async def test_r13_restart_redispatch_rejects_tampered_or_incomplete_binding(
    tmp_path, tamper
):
    state_name = f"state-{tamper}"
    request_id = f"r13-{tamper}"
    record = await _r13_authorized_managed_record(
        tmp_path,
        state_name=state_name,
        request_id=request_id,
    )
    store = jobs.JobStore(tmp_path / state_name)
    stored = store.load_record(record.job_id)
    if tamper == "tampered_argv":
        argv = list(stored.rendered_sbatch_argv)
        changed = False
        for index, arg in enumerate(argv):
            if arg.startswith("--partition="):
                argv[index] = "--partition=gpu-long"
                changed = True
                break
        assert changed, argv
        stored.rendered_sbatch_argv = tuple(argv)
        store.save_record(stored)
        assert stored.has_managed_binding is True
    else:
        stored.settings = {}
        store.save_record(stored)
        assert stored.has_managed_binding is False

    env2 = await open_managed_gateway(
        tmp_path, state_name=state_name, open_route=False
    )
    try:
        replay = await _r13_replay_does_not_resubmit(
            tmp_path, env2, request_id=request_id
        )
        assert replay.job_id == record.job_id
        assert env2.helper.submission_requests == 0

        fresh = env2.gw.job_store.load_record(record.job_id)
        with pytest.raises(jobs.JobError):
            await env2.gw._managed_submit_dispatch(fresh)
        assert env2.helper.submission_requests == 0
        held = env2.gw.job_store.load_record(record.job_id)
        assert held.state == jobs.SUBMISSION_UNKNOWN
        assert held.charged is True
        assert held.slurm_job_id is None
    finally:
        await env2.gw.stop()
        await env2.harness.close()


# ---------------------------------------------------------------------------
# R5-A: non-canonical/v1 route cluster drift fails closed on dial/exec/attach
# ---------------------------------------------------------------------------
async def test_r5a_v1_route_cluster_drift_fails_closed_on_dial_and_exec(
    tmp_path, monkeypatch
):
    provisioner = FakeProvisioner()
    raw = managed_raw()
    raw_snapshot = copy.deepcopy(raw)
    cfg = parse_config(raw)
    # managed_raw is a versionless v1 managed config: non-canonical for the v2
    # per-job frozen-identity dial path, but with a configured route cluster.
    assert cfg.targets["rosi"].slurm_policy.cluster_id == "testcluster"
    gw = Gateway(
        cfg,
        state_root=tmp_path / "state",
        provisioner=provisioner,
        job_poll_interval=0.02,
    )
    assert not gw._is_v2_config()
    # Keep the background job monitor out of this test; explicit polls below
    # exercise the drift guards deterministically.
    monkeypatch.setattr(gw, "_start_job_monitor", lambda: None)

    forwards = []

    class DirectSpyTunnel(_FakeTunnel):
        def __init__(self, target, route):
            super().__init__(target, route)
            self.mux = None

        async def forward_job(self, job_id, host, port, *, generation=0):
            forwards.append((job_id, host, port, generation))
            return "127.0.0.1", 4500 + len(forwards)

        async def close_job_forward(self, job_id, *, generation=None):
            return None

    tunnel = DirectSpyTunnel(None, None)

    async def opener(target, route, factor):
        tunnel.target = target
        tunnel.route = route
        return tunnel

    gw.route_opener = opener

    dials = []

    async def fake_job_connection(
        target, job_id, host, port, *, generation=0, transport=None, prompter=None
    ):
        dials.append(
            {
                "target": target.name,
                "job_id": job_id,
                "host": host,
                "port": port,
                "generation": generation,
                "transport": transport,
            }
        )
        return object()

    runs = []

    async def fake_run(conn, command, **kwargs):
        runs.append((conn, command, kwargs))
        return SimpleNamespace(exit_status=0, stdout=b"", stderr=b"")

    monkeypatch.setattr(gw.backend, "job_connection", fake_job_connection)
    monkeypatch.setattr(gw.backend, "run", fake_run)

    await gw.open_target("rosi")
    manager = gw._ensure_jobs()
    queued = await manager.submit(
        jobs.JobRequest(client_id="A", target="rosi", request_id="r5a-v1")
    )
    # A real managed v1 record carries its resolved queue/partition; set the
    # policy queue on this provisioner-created v1 record so client A can see it.
    queued.queue = "short"
    queued.partition = "gpu-debug"
    gw.job_store.save_record(queued)
    assert queued.cluster == "testcluster"
    slurm_id = queued.slurm_job_id
    provisioner.set_state(slurm_id, "RUNNING")
    provisioner.ready_payload[slurm_id] = {
        "node": "cn1",
        "container_endpoint": "cn1:2222",
        "relay_endpoint": "127.0.0.1:4100",
        "generation": 2,
    }
    await gw.poll_jobs_once()
    ready = gw.job_store.load_record(queued.job_id)
    assert ready.state == jobs.READY
    assert ready.cluster == "testcluster"
    assert not gw._is_canonical_v2_target("rosi")

    # Matching route cluster dials and forwards once.
    assert await gw._job_connection(ready) is not None
    assert len(dials) == 1
    assert len(forwards) == 1
    assert runs == []

    # A second job sits before attach so drift can prove attach is skipped too.
    second = await manager.submit(
        jobs.JobRequest(client_id="A", target="rosi", request_id="r5a-v1-attach")
    )
    second.queue = "short"
    second.partition = "gpu-debug"
    gw.job_store.save_record(second)
    assert second.cluster == "testcluster"
    second_slurm = second.slurm_job_id
    provisioner.set_state(second_slurm, "RUNNING")
    provisioner.ready_payload[second_slurm] = {
        "node": "cn2",
        "container_endpoint": "cn2:2223",
        "relay_endpoint": "127.0.0.1:4200",
        "generation": 1,
    }

    client = await managed_client(gw)
    try:
        record_path = gw.job_store.job_dir(ready.job_id) / "job.json"
        record_before = record_path.read_bytes()
        attach_before = provisioner.attach_calls

        drifted = managed_raw()
        drifted["targets"]["rosi"]["cluster_id"] = "drifted-cluster"
        await gw.apply_config(parse_config(drifted))
        revision_before = gw._policy_snapshot().revision
        assert (
            gw.config.targets["rosi"].slurm_policy.cluster_id
            == "drifted-cluster"
        )
        drift_record = gw.job_store.load_record(ready.job_id)

        with pytest.raises(JobNotReady) as dial_exc:
            await gw._job_dial_target(drift_record)
        assert dial_exc.value.state == "cluster_mismatch"
        with pytest.raises(JobNotReady) as conn_exc:
            await gw._job_connection(drift_record)
        assert conn_exc.value.state == "cluster_mismatch"
        with pytest.raises(JobNotReady) as prov_exc:
            await gw._job_connection_provider("rosi", ready.job_id)
        assert prov_exc.value.state == "cluster_mismatch"
        assert await gw._managed_attach_dispatch(drift_record) is None

        exec_resp = await client.post(
            "/v1/exec",
            headers=auth("tok-a"),
            json={
                "target": "rosi",
                "job_id": ready.job_id,
                "command": "true",
            },
        )
        assert exec_resp.status == 409
        assert "cluster_mismatch" in await exec_resp.text()

        # No backend dial, forward, run or attach happened under drift; neither
        # the drifted config nor the durable record changed.
        assert len(dials) == 1
        assert len(forwards) == 1
        assert runs == []
        assert provisioner.attach_calls == attach_before
        assert record_path.read_bytes() == record_before
        assert raw == raw_snapshot
        assert (
            gw.config.targets["rosi"].slurm_policy.cluster_id
            == "drifted-cluster"
        )
        assert gw._policy_snapshot().revision == revision_before
        unchanged = gw.job_store.load_record(ready.job_id)
        assert unchanged.cluster == "testcluster"
        assert unchanged.state == jobs.READY

        # Legacy attach during polling also refuses under route cluster drift.
        await gw._poll_one_locked(second.job_id)
        assert provisioner.attach_calls == attach_before
        second_drift = gw.job_store.load_record(second.job_id)
        assert second_drift.state == jobs.STARTING

        # Restoring the matching route cluster makes the same job dialable and
        # lets the pending attach complete again.
        await gw.apply_config(parse_config(copy.deepcopy(raw)))
        restored = gw.job_store.load_record(ready.job_id)
        assert await gw._job_connection(restored) is not None
        assert len(dials) == 2
        assert len(forwards) == 2
        await gw._poll_one_locked(second.job_id)
        assert provisioner.attach_calls == attach_before + 1
        second_ready = gw.job_store.load_record(second.job_id)
        assert second_ready.state == jobs.READY
        assert runs == []
    finally:
        await client.close()
        await gw.stop()


# ---------------------------------------------------------------------------
# Read-only policy keys keep legacy submit/shared semantics
# ---------------------------------------------------------------------------


def _legacy_policy_raw(
    *,
    name: str = "legacy",
    inspect: bool = True,
    cluster_id: str | None = None,
    resource_pool: str | None = None,
) -> dict:
    slurm = {
        "sbatch": {
            "partition": "gpu",
            "account": "proj",
            "qos": "normal",
            "time": "01:00:00",
            "ntasks-per-node": 1,
        },
        "sbatch-map": {
            "nodes": "nodes",
            "gpus-per-node": "gres",
            "cpus-per-node": "cpus-per-task",
            "memory-per-node": "mem",
        },
        "srun": {"ntasks-per-node": 1},
        "srun-map": {
            "nodes": "nodes",
            "cpus-per-node": "cpus-per-task",
        },
    }
    if inspect:
        slurm["inspect"] = {"operations": ["partitions", "jobs"]}
    if resource_pool is not None:
        slurm["resource-pool"] = resource_pool
    target = {
        "transport": "tunnel",
        "ssh_targets": [name],
        "user": "agent",
        "client_key": "/tmp/does-not-exist-key",
        "node": {"cpus": 64, "gpus": 4, "memory": "64000M"},
        "allocation": {
            "single-node": "gpu-proportional",
            "multi-node": "full",
            "max-nodes": 2,
        },
        "container": {
            "runtime": "apptainer",
            "storage-root": f"/scratch/agent/{name}",
            "image": "docker://ubuntu:24.04",
            "gpus": ["nvidia"],
        },
        "bundle": {
            "source": "computemcp-slurm",
            "deploy-dir": "/scratch/agent/bundle",
        },
        "slurm": slurm,
    }
    if cluster_id is not None:
        target["cluster_id"] = cluster_id
    raw = {
        "clients": {
            "a": {
                "token": "tok-a",
                "targets": [name],
                "job_limits": {name: 2},
                "shared_create": {name: True},
            },
            "b": {
                "token": "tok-b",
                "targets": [name],
                "job_limits": {name: 1},
            },
        },
        "targets": {name: target},
    }
    if resource_pool is not None:
        raw["resource_pools"] = {
            resource_pool: {
                "max-active-jobs": 8,
                "max-total-nodes": 8,
                "max-total-gpus": 32,
                "max-total-cpus": 512,
                "max-total-memory": "1024000M",
                "max-submissions-per-minute": 10,
                "max-inspections-per-minute": 30,
                "max-tests-per-minute": 4,
            }
        }
    return raw


async def test_read_only_inspect_keeps_legacy_submit_and_shared_visibility(
    tmp_path,
):
    from compute_mcp import jobs as jobs_module
    from compute_mcp.slurm_policy import PlanInput, resolve_effective_plan

    cfg = parse_config(copy.deepcopy(_legacy_policy_raw()))
    assert cfg.targets["legacy"].slurm_policy is not None
    assert cfg.targets["legacy"].slurm_policy.inspect is not None
    provisioner = FakeProvisioner()
    gw = Gateway(
        cfg,
        state_root=tmp_path / "state",
        provisioner=provisioner,
        job_poll_interval=0.02,
        job_poll_steady_interval=60.0,
    )
    gw.route_opener = _offline_route_opener
    assert gw._policy_enabled_target("legacy") is False
    assert (
        jobs_module._policy_enabled_target(gw._policy_snapshot(), "legacy")
        is False
    )
    caps = gw._policy_snapshot().capabilities("b", "legacy")
    assert "inspect" in caps.operations
    assert caps.inspect_operations == frozenset({"partitions", "jobs"})
    assert (
        gw._shared_use_allowed(
            gw.auth.authenticate_bearer("Bearer tok-b"), "legacy"
        )
        is True
    )
    legacy_plan = resolve_effective_plan(
        gw._policy_snapshot(),
        PlanInput(principal="b", target="legacy"),
        mode="preview",
    )
    assert legacy_plan._managed is False
    assert legacy_plan.queue is None

    await gw.open_target("legacy")
    client = await make_client(gw)
    try:
        caps_resp = await client.get(
            "/v1/targets/legacy/slurm-capabilities", headers=auth("tok-b")
        )
        assert caps_resp.status == 200, await caps_resp.text()
        caps_body = await caps_resp.json()
        assert "inspect" in caps_body["operations"]
        assert sorted(caps_body["inspect_operations"]) == [
            "jobs",
            "partitions",
        ]

        # B has no queue or shared grant; the legacy shared path still works.
        shared_resp = await client.post(
            "/v1/targets/legacy/shared", headers=auth("tok-b"), json={}
        )
        assert shared_resp.status == 200, await shared_resp.text()
        shared = await shared_resp.json()
        assert shared["job"]["kind"] == "shared"
        assert provisioner.submit_calls == 1

        # Legacy private submit accepts the historical raw parameters shape and
        # produces a non-managed record.
        private_resp = await client.post(
            "/v1/targets/legacy/sbatch",
            headers=auth("tok-b"),
            json={
                "parameters": {"set": {"nodes": 1}},
                "request_id": "legacy-raw",
            },
        )
        assert private_resp.status == 200, await private_resp.text()
        private = await private_resp.json()
        assert private["kind"] == "own"
        assert provisioner.submit_calls == 2
        record = gw.job_store.load_record(private["job_id"])
        assert record.kind == "private"
        assert record.plan_digest is None
        assert record.policy_revision is None

        # The shared job stays visible to an ordinary target client.
        job_resp = await client.get(
            f"/v1/jobs/{shared['job_id']}", headers=auth("tok-b")
        )
        assert job_resp.status == 200, await job_resp.text()
        list_resp = await client.get(
            "/v1/jobs", headers=auth("tok-b"), params={"target": "legacy"}
        )
        assert list_resp.status == 200
        ids = {
            entry["job_id"] for entry in (await list_resp.json())["jobs"]
        }
        assert shared["job_id"] in ids
    finally:
        await client.close()
        await gw.stop()


def test_read_only_policy_split_managed_gates_and_cluster_identity():
    from compute_mcp import jobs as jobs_module
    from compute_mcp.slurm_policy import (
        PlanInput,
        PolicyDenied,
        resolve_effective_plan,
    )

    managed_cfg = parse_config(
        copy.deepcopy(
            _legacy_policy_raw(
                name="managed",
                inspect=True,
                cluster_id="cl-managed",
                resource_pool="pool",
            )
        )
    )
    managed_gw = Gateway(managed_cfg, state_root=None)
    assert managed_gw._policy_enabled_target("managed") is True
    assert (
        jobs_module._policy_enabled_target(
            managed_cfg.policy_snapshot, "managed"
        )
        is True
    )
    b_client = managed_gw.auth.authenticate_bearer("Bearer tok-b")
    a_client = managed_gw.auth.authenticate_bearer("Bearer tok-a")
    assert managed_gw._shared_use_allowed(b_client, "managed") is False
    assert managed_gw._shared_use_allowed(a_client, "managed") is True
    managed_plan = resolve_effective_plan(
        managed_cfg.policy_snapshot,
        PlanInput(principal="a", target="managed"),
        mode="preview",
    )
    assert managed_plan._managed is True
    with pytest.raises(PolicyDenied):
        resolve_effective_plan(
            managed_cfg.policy_snapshot,
            PlanInput(principal="b", target="managed", kind="shared"),
            mode="shared_create",
        )
    shared_plan = resolve_effective_plan(
        managed_cfg.policy_snapshot,
        PlanInput(principal="a", target="managed", kind="shared"),
        mode="shared_create",
    )
    assert shared_plan.shared is True

    # cluster_id-only keeps read-only policy identity and the legacy path.
    cluster_cfg = parse_config(
        copy.deepcopy(
            _legacy_policy_raw(
                name="clusteronly", inspect=False, cluster_id="cl-only"
            )
        )
    )
    cluster_target = cluster_cfg.targets["clusteronly"]
    assert cluster_target.slurm_policy is not None
    assert cluster_target.slurm_policy.cluster_id == "cl-only"
    cluster_gw = Gateway(cluster_cfg, state_root=None)
    assert cluster_gw._policy_enabled_target("clusteronly") is False
    assert (
        jobs_module._policy_enabled_target(
            cluster_cfg.policy_snapshot, "clusteronly"
        )
        is False
    )
    cluster_caps = cluster_cfg.policy_snapshot.capabilities(
        "b", "clusteronly"
    )
    assert "inspect" not in cluster_caps.operations
    assert (
        cluster_gw._shared_use_allowed(
            cluster_gw.auth.authenticate_bearer("Bearer tok-b"),
            "clusteronly",
        )
        is True
    )
    cluster_plan = resolve_effective_plan(
        cluster_cfg.policy_snapshot,
        PlanInput(principal="b", target="clusteronly"),
        mode="preview",
    )
    assert cluster_plan._managed is False
    assert Gateway._route_cluster_mismatch(
        SimpleNamespace(cluster="other-cluster"), cluster_target
    ) is True
    assert Gateway._route_cluster_mismatch(
        SimpleNamespace(cluster="cl-only"), cluster_target
    ) is False


# R6 JOB-2/JOB-4/JOB-9 regressions
# ---------------------------------------------------------------------------


async def test_job2_reserved_intent_cancel_and_replay_are_terminal_not_409(
    tmp_path,
):
    from compute_mcp.slurm_policy import resolve_effective_plan

    env = await open_managed_gateway(tmp_path)
    try:
        gw = env.gw
        auth_client = gw.auth.authenticate_bearer("Bearer tok-a")
        http = await managed_client(gw)
        try:
            plan_input = gw._managed_plan_input(
                "rosi",
                auth_client,
                kind="private",
                queue="short",
                request_id="unsent-cancel",
            )
            snapshot = gw._policy_snapshot()
            plan = resolve_effective_plan(snapshot, plan_input, mode="submit")
            manager = gw._ensure_jobs()
            admission = manager.store.reserve_intent(
                snapshot,
                plan_input,
                plan,
                now=manager._now(),
                settings_factory=gw._managed_settings_factory,
            )
            assert admission.status == "reserved"
            job_id = admission.record.job_id
            resp = await http.post(
                f"/v1/jobs/{job_id}/cancel", headers=auth("tok-a")
            )
            assert resp.status == 200, await resp.text()
            body = await resp.json()
            assert body["state"] == "terminal"
            assert (
                body["terminal_reason"]
                == "dispatch_aborted: cancelled_before_dispatch"
            )
            record = gw.job_store.load_record(job_id)
            assert record.charged is False
            assert env.helper.submission_requests == 0

            replay = await http.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json={"queue": "short", "request_id": "unsent-cancel"},
            )
            assert replay.status == 200, await replay.text()
            replayed = await replay.json()
            assert replayed["job_id"] == job_id
            assert replayed["state"] == "terminal"
            assert env.helper.submission_requests == 0
            assert len(gw.job_store.scan()) == 1
        finally:
            await http.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_job2_operator_release_endpoint_guards_and_records_evidence(
    tmp_path,
):
    raw, crashed, request_id = await _r11_crash_managed_submit(
        tmp_path, mode="direct", phase="lost_reply"
    )
    env2 = await open_managed_gateway(
        tmp_path,
        raw=raw,
        mode="direct",
        open_route=False,
        configure_helper=False,
    )
    try:
        env2.helper.set_result(
            "OBSERVE",
            status="inconclusive",
            code="binding_not_found",
            records=[],
        )
        await env2.gw.open_target("rosi")
        http = await managed_client(env2.gw)
        try:
            denied = await http.post(
                f"/v1/jobs/{crashed.job_id}/release",
                headers=auth("tok-a"),
                json={"reason": "not admin"},
            )
            assert denied.status == 403
            missing = await http.post(
                f"/v1/jobs/{crashed.job_id}/release",
                headers=auth("tok-admin"),
                json={"reason": "operator checked"},
            )
            assert missing.status == 400
            assert (await missing.json())["code"] == "invalid_request"
            no_evidence = await http.post(
                f"/v1/jobs/{crashed.job_id}/release",
                headers=auth("tok-admin"),
                json={"reason": "operator checked", "confirm_absent": True},
            )
            assert no_evidence.status == 400
            assert (await no_evidence.json())["code"] == "invalid_request"

            released = await http.post(
                f"/v1/jobs/{crashed.job_id}/release",
                headers=auth("tok-admin"),
                json={
                    "reason": "operator verified absent",
                    "confirm_absent": True,
                    "scheduler_evidence": "squeue -u agent: no row; sacct: empty",
                },
            )
            assert released.status == 200, await released.text()
            body = await released.json()
            assert body["state"] == "terminal"
            assert body["terminal_reason"] == "operator_released_absent"
            record = env2.gw.job_store.load_record(crashed.job_id)
            assert record.charged is False
            terminal = env2.gw.job_store.load_terminal(crashed.job_id)
            assert terminal["operator_released"] is True
            assert terminal["operator"] == "admin"
            assert terminal["release_reason"] == "operator verified absent"
            assert "no row" in terminal["scheduler_evidence"]
            assert env2.helper.submission_requests == 0

            replay = await http.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json={"queue": "short", "request_id": request_id},
            )
            assert replay.status == 200, await replay.text()
            replayed = await replay.json()
            assert replayed["job_id"] == crashed.job_id
            assert replayed["state"] == "terminal"
            assert env2.helper.submission_requests == 0
        finally:
            await http.close()
    finally:
        await env2.gw.stop()
        await env2.harness.close()

    # A fresh binding check refuses release when a scheduler match exists.
    bound_root = tmp_path / "bound"
    raw_b, crashed_b, _ = await _r11_crash_managed_submit(
        bound_root, mode="direct", phase="lost_reply"
    )
    env3 = await open_managed_gateway(
        bound_root,
        raw=raw_b,
        mode="direct",
        open_route=False,
        configure_helper=False,
    )
    try:
        env3.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[_r11_binding_row(crashed_b)],
        )
        http = await managed_client(env3.gw)
        try:
            refused = await http.post(
                f"/v1/jobs/{crashed_b.job_id}/release",
                headers=auth("tok-admin"),
                json={
                    "reason": "operator claims absent",
                    "confirm_absent": True,
                    "scheduler_evidence": "claimed empty",
                },
            )
            assert refused.status == 409, await refused.text()
            assert (await refused.json())["code"] == "conflict"
            bounded = env3.gw.job_store.load_record(crashed_b.job_id)
            assert bounded.slurm_job_id == R11_BINDING_ID
            assert bounded.state == jobs.PENDING
            assert bounded.charged is True
            assert env3.helper.submission_requests == 0
        finally:
            await http.close()
    finally:
        await env3.gw.stop()
        await env3.harness.close()


async def test_job4_uncertain_submit_wakes_monitor_for_lone_no_id_record(
    tmp_path,
):
    env = await open_managed_gateway(tmp_path)
    try:
        gw = env.gw
        gw._ensure_jobs()
        recoveries = []
        original = gw._managed_recover_binding

        async def tracking(record):
            recoveries.append(record.job_id)
            return None

        gw._managed_recover_binding = tracking
        env.helper.set_result(
            "SUBMIT", status="timeout", code="timeout", records=[]
        )
        gw._start_job_monitor()
        await asyncio.sleep(0.05)
        http = await managed_client(gw)
        try:
            resp = await http.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json={"queue": "short", "request_id": "lone-wake"},
            )
            assert resp.status == 503, await resp.text()
        finally:
            await http.close()
        record = gw.job_store.scan()[0]
        assert record.state == jobs.SUBMISSION_UNKNOWN
        assert record.slurm_job_id is None
        assert record.charged is True
        for _ in range(100):
            if recoveries:
                break
            await asyncio.sleep(0.01)
        assert recoveries == [record.job_id]
        assert env.helper.submission_requests == 1
        assert [item.job_id for item in gw.job_store.scan()] == [record.job_id]
        assert gw._job_poll_interval() == gw.job_poll_steady_interval
        assert original is not None
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_job4_lone_no_id_unknown_record_monitor_reconciles_without_other_jobs(
    tmp_path,
):
    raw, crashed, _request_id = await _r11_crash_managed_submit(
        tmp_path, mode="direct", phase="lost_reply"
    )
    env2 = await open_managed_gateway(
        tmp_path,
        raw=raw,
        mode="direct",
        open_route=False,
        configure_helper=False,
    )
    try:
        env2.helper.set_result(
            "OBSERVE",
            status="ok",
            code="ok",
            records=[_r11_binding_row(crashed)],
        )
        gw = env2.gw
        gw._ensure_jobs()
        current = gw.job_store.load_record(crashed.job_id)
        assert current.state == jobs.SUBMISSION_UNKNOWN
        assert current.slurm_job_id is None
        assert gw._job_poll_interval() == gw.job_poll_steady_interval
        original_clock = gw._job_clock
        clock = {"now": 1000.0}
        gw._job_clock = lambda: clock["now"]
        gw._job_last_cycle = None
        assert gw._next_job_poll_delay() == 0.0
        gw._job_last_cycle = 1000.0
        assert gw._next_job_poll_delay() == pytest.approx(
            gw.job_poll_steady_interval
        )
        clock["now"] = 1001.0
        assert gw._next_job_poll_delay() == pytest.approx(
            gw.job_poll_steady_interval - 1.0
        )
        gw._job_clock = original_clock
        gw._job_last_cycle = None

        gw._start_job_monitor()
        for _ in range(100):
            current = gw.job_store.load_record(crashed.job_id)
            if current.state == jobs.PENDING:
                break
            await asyncio.sleep(0.01)
        assert current.state == jobs.PENDING
        assert current.slurm_job_id == R11_BINDING_ID
        assert current.charged is True
        assert env2.helper.submission_requests == 0
        assert [item.job_id for item in gw.job_store.scan()] == [
            crashed.job_id
        ]
    finally:
        await env2.gw.stop()
        await env2.harness.close()


async def test_job9_signal_or_unknown_sbatch_is_uncertain_and_reconciles(
    tmp_path,
):
    raw = managed_raw()
    raw["resource_pools"]["rosi-pool"]["max-active-jobs"] = 1
    env = await open_managed_gateway(tmp_path, raw=raw)
    try:
        env.helper.set_result(
            "SUBMIT",
            status="inconclusive",
            code="submit_outcome_uncertain",
            records=[
                {
                    "test_only": False,
                    "exit_status": -9,
                    "plan_digest": "sha256:" + "a" * 64,
                    "renderer_revision": "computemcp-slurm-renderer-v1",
                    "diagnostics": [],
                }
            ],
        )
        http = await managed_client(env.gw)
        try:
            resp = await http.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json={"queue": "short", "request_id": "uncertain-signal"},
            )
            assert resp.status == 503, await resp.text()
            record = next(
                item
                for item in env.gw.job_store.scan()
                if item.request_id == "uncertain-signal"
            )
            assert record.state == jobs.SUBMISSION_UNKNOWN
            assert record.slurm_job_id is None
            assert record.charged is True
            assert env.helper.submission_requests == 1
            blocked = await http.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json={"queue": "short", "request_id": "after-uncertain"},
            )
            assert blocked.status == 409, await blocked.text()
            assert env.helper.submission_requests == 1

            env.helper.set_result(
                "OBSERVE",
                status="ok",
                code="ok",
                records=[_r11_binding_row(record)],
            )
            await env.gw.poll_jobs_once()
            recovered = env.gw.job_store.load_record(record.job_id)
            assert recovered.state == jobs.PENDING
            assert recovered.slurm_job_id == R11_BINDING_ID
            assert recovered.charged is True
            assert env.helper.submission_requests == 1
        finally:
            await http.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_job9_proven_rejection_and_prepare_failure_release_once(
    tmp_path,
):
    raw = managed_raw()
    raw["resource_pools"]["rosi-pool"]["max-active-jobs"] = 1
    env = await open_managed_gateway(tmp_path, raw=raw)
    try:
        http = await managed_client(env.gw)
        try:
            for code, reason in (
                ("scheduler_rejected", "scheduler_rejected"),
                ("prepare_failed", "prepare_failed"),
            ):
                request_id = f"reject-{code}"
                env.helper.set_result(
                    "SUBMIT",
                    status="rejected",
                    code=code,
                    records=[
                        {
                            "exit_status": 1,
                            "plan_digest": "sha256:" + "a" * 64,
                            "renderer_revision": "computemcp-slurm-renderer-v1",
                            "diagnostics": [
                                "sbatch: error: Invalid partition"
                                if code == "scheduler_rejected"
                                else "injected prepare failure"
                            ],
                        }
                    ],
                )
                before = env.helper.submission_requests
                resp = await http.post(
                    "/v1/targets/rosi/sbatch",
                    headers=auth("tok-a"),
                    json={"queue": "short", "request_id": request_id},
                )
                assert resp.status == 502, await resp.text()
                record = next(
                    item
                    for item in env.gw.job_store.scan()
                    if item.request_id == request_id
                )
                assert record.state == jobs.TERMINAL
                assert record.charged is False
                assert reason in record.terminal_reason
                terminal = env.gw.job_store.load_terminal(record.job_id)
                assert terminal["rejected"] is True
                assert env.helper.submission_requests == before + 1

                # Replay returns the terminal record and never resubmits.
                replay = await http.post(
                    "/v1/targets/rosi/sbatch",
                    headers=auth("tok-a"),
                    json={"queue": "short", "request_id": request_id},
                )
                assert replay.status == 200, await replay.text()
                assert (await replay.json())["state"] == "terminal"
                assert env.helper.submission_requests == before + 1

            # The released single slot is reusable (no double charge/release).
            env.helper.set_result(
                "SUBMIT",
                status="ok",
                code="submitted",
                records=[
                    {
                        "scheduler_id": "77777",
                        "cluster": "testcluster",
                        "managed_job_id": "job-x",
                    }
                ],
            )
            resp = await http.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-a"),
                json={"queue": "short", "request_id": "after-rejection"},
            )
            assert resp.status == 200, await resp.text()
            live = env.gw.job_store.load_record((await resp.json())["job_id"])
            assert live.state == jobs.PENDING
            assert live.charged is True
            active = [
                item
                for item in env.gw.job_store.scan()
                if item.state != jobs.TERMINAL and item.charged
            ]
            assert [item.job_id for item in active] == [live.job_id]
        finally:
            await http.close()
    finally:
        await env.gw.stop()
        await env.harness.close()
