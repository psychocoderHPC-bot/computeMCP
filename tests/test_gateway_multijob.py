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
