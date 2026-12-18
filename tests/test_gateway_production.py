# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Production gateway construction, bundle stages and job-selection wiring.

These tests exercise a durable state root, the real bundle-stage adapter, the
cross-process shared-job lock, the
approval quota round-trip, 2FA forwarding, preview fields and clean-home
validation.  A fake stage runner replaces SSH/cluster execution; every other
piece is the production object graph built by ``build_production_gateway``.
"""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from types import SimpleNamespace

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from compute_mcp import jobs
from compute_mcp.auth import hash_token
from compute_mcp.config import (
    BundleConfig,
    ClientConfig,
    ConfigError,
    GatewayConfig,
    ServerConfig,
    SessionConfig,
    SlurmConfig,
    SlurmStageConfig,
    SSHConfig,
    TargetConfig,
    TransportConfig,
    load_config,
)
from compute_mcp.gateway import (
    BundleStageProvisioner,
    Gateway,
    _error_middleware,
    build_production_gateway,
)
from compute_mcp.mux import OpenError

FINGERPRINT = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
class FakeProvisioner:
    """Minimal stateful scheduler stand-in with boundary counters."""

    def __init__(self) -> None:
        self.submit_calls = 0
        self.attach_calls = 0
        self.cancel_calls = 0
        self.detach_calls = 0
        self._next = 100

    async def submit(self, record):
        self.submit_calls += 1
        self._next += 1
        return f"{self._next};site"

    async def observe(self, job):
        return "RUNNING"

    async def attach(self, record):
        self.attach_calls += 1
        return {"node": "cn01", "relay_endpoint": "127.0.0.1:4000"}

    async def cancel(self, job):
        self.cancel_calls += 1

    async def detach(self, record):
        self.detach_calls += 1


class _FakeTunnel:
    def __init__(self, target, route):
        self.target = target
        self.route = route
        self.connection = object()
        self.local_port = None
        self.provisioned_endpoint = None
        self.mux = None
        self._alive = True

    def is_alive(self):
        return self._alive

    async def stop(self, *, close_connection=True):
        self._alive = False


async def _offline_route_opener(target, route, factor):
    return _FakeTunnel(target, route)


def _target(name="frontier", *, clean_home=None, home_base=None):
    return TargetConfig(
        name=name,
        user="agent",
        transport=TransportConfig(kind="tunnel", ssh_targets=(name,)),
        host_key_sha256=FINGERPRINT,
        client_key="/tmp/does-not-exist-key",
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(options={"ntasks-per-node": 1}),
            srun=SlurmStageConfig(),
        ),
        bundle=BundleConfig(source="computemcp-slurm", deploy_dir="/tmp/cmcp"),
        clean_home=clean_home,
        home_base=home_base,
    )


def _config(targets, *, job_limits=None):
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
    return GatewayConfig(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets=targets,
        clients=clients,
    )


def make_gateway(tmp_path, *, provisioner=None, targets=None, job_limits=None):
    targets = targets or {"frontier": _target()}
    gw = Gateway(
        _config(targets, job_limits=job_limits),
        state_root=tmp_path / "state",
        provisioner=provisioner or FakeProvisioner(),
        job_poll_interval=0.02,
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


class StageRunner:
    """Records stage commands/env and returns canned helper output."""

    def __init__(self, outputs):
        self.outputs = outputs
        self.calls = []

    async def __call__(self, connection, command, *, env=None, timeout=None):
        self.calls.append({"command": command, "env": dict(env or {})})
        action = command.rsplit(" ", 1)[-1]
        return (0, self.outputs.get(action, ""), "")


# ---------------------------------------------------------------------------
# A. production constructor: durable root + stages + mux opener
# ---------------------------------------------------------------------------
async def test_production_constructor_sets_wiring_and_submits(tmp_path, monkeypatch):
    target = _target()
    runner = StageRunner(
        {
            "submit": (
                "JOB_ID job-x\nSLURM_JOB_ID 4242\nCLUSTER site\n"
                "CORRELATION_TOKEN cmcp-token\n"
                "IMAGE_DIGEST sha256:base123\nSTATE pending\n"
            )
        }
    )
    opened = {}

    async def fake_open_job_route(target, route, **kwargs):
        opened["target"] = target.name
        opened["helper_argv"] = kwargs.get("helper_argv")
        opened["provision"] = kwargs.get("provision")
        return _FakeTunnel(target, route)

    gw = build_production_gateway(
        _config({"frontier": target}),
        state_root=tmp_path / "durable",
        stage_runner=runner,
        stage_deploy_dir="/tmp/cmcp",
        stage_connection=object(),
    )
    monkeypatch.setattr(gw.tunnels, "open_job_route", fake_open_job_route)

    assert gw.state_root == tmp_path / "durable"
    assert gw.provisioner_factory is not None
    assert gw.route_opener is not None

    # Opening the route and submitting a job are separate operations.
    await gw.open_target("frontier")
    # The production route opener never provisioned and leaves the transport
    # choice and helper argv to the tunnel (direct by default, mux when
    # configured), which deploys the bundle from the resolved remote directory.
    assert opened["target"] == "frontier"
    assert opened["provision"] is False
    assert opened["helper_argv"] is None
    record = await gw.target_sbatch("frontier", agent(gw))
    assert record["state"] == "pending"
    assert record["slurm_job_id"] == "4242"
    assert record["base_digest"] == "sha256:base123"
    assert runner.calls


# ---------------------------------------------------------------------------
# B. stage env contract and base_digest read-back
# ---------------------------------------------------------------------------
async def test_bundle_stage_env_contract_and_digest(tmp_path):
    target = _target(clean_home="benchmarks/run-42")
    gw = Gateway(
        _config({"frontier": target}),
        state_root=tmp_path / "state",
        provisioner=FakeProvisioner(),
    )
    runner = StageRunner(
        {
            "submit": (
                "SLURM_JOB_ID 77\nCLUSTER site\nCORRELATION_TOKEN token-77\n"
                "IMAGE_DIGEST sha256:abc\nSTATE pending\n"
            )
        }
    )
    adapter = BundleStageProvisioner(
        gw,
        target,
        run=runner,
        deploy_dir="/tmp/cmcp",
        connection=object(),
    )
    record = jobs.JobRecord(
        job_id=jobs.new_job_id(),
        request_id="r",
        owner_client_id="agent",
        target="frontier",
        kind="private",
        root_mode="clean",
        home="benchmarks/run-42",
        correlation_token="token-77",
    )
    submitted = await adapter.submit(record)
    assert submitted == "77;site"
    assert record.base_digest == "sha256:abc"

    call = runner.calls[0]
    assert call["command"] == "bash /tmp/cmcp/computemcp-provision.sh submit"
    env = call["env"]
    for key in (
        "COMPUTEMCP_JOB_ID",
        "COMPUTEMCP_JOB_KIND",
        "COMPUTEMCP_CLIENT_ID",
        "COMPUTEMCP_ROOT_MODE",
        "COMPUTEMCP_CLEAN_HOME",
        "COMPUTEMCP_HOME_BASE",
        "COMPUTEMCP_CORRELATION_TOKEN",
        "COMPUTEMCP_SBATCH_ARGS",
        "COMPUTEMCP_SRUN_ARGS",
    ):
        assert key in env, key
    assert env["COMPUTEMCP_JOB_ID"] == record.job_id
    assert env["COMPUTEMCP_JOB_KIND"] == "private"
    assert env["COMPUTEMCP_CLIENT_ID"] == "agent"
    assert env["COMPUTEMCP_ROOT_MODE"] == "clean"
    assert env["COMPUTEMCP_CLEAN_HOME"] == "benchmarks/run-42"
    assert env["COMPUTEMCP_CORRELATION_TOKEN"] == "token-77"
    # The cluster keeps the job's state under the target's storage root,
    # which the bundle derives from the job id: no gateway path is sent.
    assert record.remote_state == jobs.REMOTE_STATE_TARGET
    assert "COMPUTEMCP_STATE_DIR" not in env
    # A record from before ``remote_state`` keeps its cluster state where it
    # was: under the gateway's state root, which it needed on shared storage.
    record.remote_state = jobs.REMOTE_STATE_GATEWAY
    legacy = adapter._stage_env(record)
    assert legacy["COMPUTEMCP_STATE_DIR"] == str(
        gw.state_root / "jobs" / record.job_id
    )
    record.remote_state = jobs.REMOTE_STATE_TARGET
    # The helper turns this token into sbatch --comment.
    script = (
        Path("src/compute_mcp/bundles/computemcp-slurm/computemcp-provision.sh")
        .read_text()
    )
    assert 'HELPER_ARGS+=(--comment="$CORRELATION_TOKEN")' in script

    runner.outputs["observe"] = "STATE terminal\nSLURM_JOB_ID 77\n"
    assert await adapter.observe(record) == "COMPLETED"
    runner.outputs["attach"] = "ENDPOINT 127.0.0.1:4100\nNODE cn02\n"
    attached = await adapter.attach(record)
    assert attached["relay_endpoint"] == "127.0.0.1:4100"
    assert attached["node"] == "cn02"


# ---------------------------------------------------------------------------
# C. two gateways -> exactly one shared job
# ---------------------------------------------------------------------------
async def test_two_gateways_create_one_shared_job(tmp_path):
    provisioner = FakeProvisioner()
    target = _target()
    cfg = _config({"frontier": target})
    first = Gateway(cfg, state_root=tmp_path / "shared", provisioner=provisioner)
    second = Gateway(cfg, state_root=tmp_path / "shared", provisioner=provisioner)
    first.route_opener = _offline_route_opener
    second.route_opener = _offline_route_opener
    await asyncio.gather(
        first.open_target("frontier"),
        second.open_target("frontier"),
    )

    one, two = await asyncio.gather(
        first.target_shared("frontier", agent(first)),
        second.target_shared("frontier", agent(second)),
    )
    assert provisioner.submit_calls == 1
    assert one["job_id"] == two["job_id"]
    assert len([r for r in first.job_store.scan() if r.kind == "shared"]) == 1


# ---------------------------------------------------------------------------
# E. approve job_limits round-trip over HTTP
# ---------------------------------------------------------------------------
async def test_approve_job_limits_round_trip(tmp_path):
    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text(
        """
        [server]
        allow_enrollment = true

        [clients.admin]
        token = "admin-token"
        targets = ["*"]
        admin = true

        [targets.hal]
        transport = "direct"
        remote_host = "127.0.0.1"
        remote_port = 9
        user = "agent"
        host_key_sha256 = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
        native_access = true
        """
    )
    gw = Gateway(load_config(cfg_path))
    client = await make_client(gw)
    try:
        resp = await client.post(
            "/v1/enroll",
            json={"client_id": "newci", "targets": ["hal"], "label": "new"},
        )
        assert resp.status == 200, await resp.text()
        rid = (await resp.json())["request_id"]

        resp = await client.post(
            f"/v1/enroll-requests/{rid}/approve",
            headers=auth("admin-token"),
            json={"job_limits": {"hal": 2}},
        )
        assert resp.status == 200, await resp.text()
        assert (await resp.json())["job_limits"] == {"hal": 2}

        assert gw.config.clients["newci"].job_limits == {"hal": 2}
        assert 'job_limits = { "hal" = 2 }' in cfg_path.read_text()

        resp = await client.get("/v1/clients/newci", headers=auth("admin-token"))
        assert (await resp.json())["job_limits"] == {"hal": 2}

        # A fresh load sees the persisted quota.
        reloaded = load_config(cfg_path)
        assert reloaded.clients["newci"].job_limits == {"hal": 2}
    finally:
        await client.close()


# ---------------------------------------------------------------------------
# F. shared/sbatch require an open route and reject --2fa/factor
# ---------------------------------------------------------------------------
async def test_job_http_commands_reject_factor_and_require_open(tmp_path):
    gw = make_gateway(tmp_path)
    client = await make_client(gw)
    try:
        for endpoint in ("shared", "sbatch"):
            resp = await client.post(
                f"/v1/targets/frontier/{endpoint}",
                headers=auth("agent-token"),
                json={"factor": "otp-1234"},
            )
            assert resp.status == 400, await resp.text()
            assert "factor" in await resp.text()

        # Without an open route, the job commands refuse instead of opening one.
        for endpoint in ("shared", "sbatch"):
            resp = await client.post(
                f"/v1/targets/frontier/{endpoint}",
                headers=auth("agent-token"),
            )
            assert resp.status == 502, await resp.text()
            assert "target-open frontier" in await resp.text()

        # Opening the route separately lets the command run without a factor.
        await gw.open_target("frontier")
        resp = await client.post(
            "/v1/targets/frontier/sbatch",
            headers=auth("agent-token"),
            json={"request_id": "after-open"},
        )
        assert resp.status == 200, await resp.text()
        assert (await resp.json())["state"] == "pending"
    finally:
        await client.close()


# ---------------------------------------------------------------------------
# G. preview exposes the job-selection fields
# ---------------------------------------------------------------------------
async def test_preview_fields_present(tmp_path):
    gw = make_gateway(tmp_path)
    await gw.open_target("frontier")
    client = await make_client(gw)
    try:
        shared = await client.post(
            "/v1/targets/frontier/shared", headers=auth("agent-token")
        )
        assert shared.status == 200, await shared.text()
        shared_id = (await shared.json())["job_id"]

        resp = await client.post(
            "/v1/targets/frontier/preview", headers=auth("agent-token")
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        for key in (
            "root_mode",
            "home",
            "clean_home",
            "shared_reuse",
            "settings_conflict",
            "quota_available",
        ):
            assert key in body, key
        assert body["root_mode"] == "fakeroot"
        assert body["shared_reuse"] == shared_id
        assert body["settings_conflict"] is False
        assert body["quota_available"] is True
    finally:
        await client.close()


# ---------------------------------------------------------------------------
# H/I. clean_home default, symlink escape and shared clean_home
# ---------------------------------------------------------------------------
async def test_clean_home_default_and_symlink_escape(tmp_path):
    home_base = tmp_path / "homes"
    target = _target(clean_home="benchmarks/run-42", home_base=str(home_base))
    gw = make_gateway(tmp_path, targets={"frontier": target})
    await gw.open_target("frontier")

    record = await gw.target_sbatch("frontier", agent(gw))
    assert record["home"] == "benchmarks/run-42"

    private = home_base / "agents" / "agent"
    private.mkdir(parents=True)
    (private / "escape").symlink_to(tmp_path)
    with pytest.raises(ConfigError, match="refusing a symlink in the home path"):
        gw._resolve_clean_home(
            "escape/run", target=target, client_id="agent"
        )
    with pytest.raises(ConfigError, match="must not contain"):
        gw._resolve_clean_home("../outside", target=target, client_id="agent")

    # target-shared accepts a clean_home and records it for conflict checks.
    shared = await gw.target_shared(
        "frontier", agent(gw), clean_home="benchmarks/shared-run"
    )
    assert shared["job"]["home"] == "benchmarks/shared-run"


# ---------------------------------------------------------------------------
# D. multijob recovery is route-open only (no submit, no scancel)
# ---------------------------------------------------------------------------
async def test_multijob_recovery_is_open_only(tmp_path, monkeypatch):
    provisioner = FakeProvisioner()
    gw = make_gateway(tmp_path, provisioner=provisioner)
    opened = []

    async def fake_open_route(target, route, factor):
        opened.append((target.name, route))
        return _FakeTunnel(target, route)

    async def forbidden_connect(*args, **kwargs):
        raise AssertionError("legacy tunnel.connect must not run for multijob")

    gw.route_opener = fake_open_route
    monkeypatch.setattr(gw.tunnels, "connect", forbidden_connect)

    runtime = await gw.ensure_connected("frontier")
    assert runtime.state == "connected"
    assert opened == [("frontier", "frontier")]
    assert provisioner.submit_calls == 0
    assert provisioner.cancel_calls == 0

    # A closed route is re-opened, still without provisioning or signalling.
    gw.runtimes["frontier"].tunnel._alive = False
    runtime = await gw.ensure_connected("frontier")
    assert runtime.state == "connected"
    assert len(opened) == 2
    assert provisioner.submit_calls == 0
    assert provisioner.cancel_calls == 0
    assert gw.quota.counted("agent", "frontier") == 0


# ---------------------------------------------------------------------------
# J. shutdown never scancels a job
# ---------------------------------------------------------------------------
async def test_shutdown_never_scancels(tmp_path):
    provisioner = FakeProvisioner()
    gw = make_gateway(tmp_path, provisioner=provisioner, job_limits={"frontier": 2})
    await gw.open_target("frontier")
    record = await gw.target_sbatch("frontier", agent(gw))
    await gw.target_shared("frontier", agent(gw))

    await gw.stop()
    assert provisioner.cancel_calls == 0
    assert gw.job_store.load_record(record["job_id"]).slurm_job_id == (
        record["slurm_job_id"]
    )
    assert any(r.kind == "shared" for r in gw.job_store.scan())


# ---------------------------------------------------------------------------
# K. token-based reconciliation of an accepted-but-unrecorded submission
# ---------------------------------------------------------------------------
class TokenRunner:
    """Stage runner whose observe-with-token result is programmable."""

    def __init__(self, observe):
        self.observe = observe
        self.calls = []

    async def __call__(self, connection, command, *, env=None, timeout=None):
        action = command.rsplit(" ", 1)[-1]
        self.calls.append(
            {
                "action": action,
                "command": command,
                "env": dict(env or {}),
                "timeout": timeout,
            }
        )
        if action != "observe":
            return (0, "", "")
        result = self.observe
        if isinstance(result, BaseException):
            raise result
        if callable(result):
            return result(dict(env or {}))
        return (0, result, "")


class TokenCrashProvisioner(FakeProvisioner):
    """Accepts the allocation, then loses the reply before the id is persisted."""

    def __init__(self, *, recovered="55555", miss_times=0):
        super().__init__()
        self.recovered = recovered
        self.miss_times = miss_times
        self.token_calls = 0
        self.submitted_tokens = []

    async def submit(self, record):
        self.submit_calls += 1
        self.submitted_tokens.append(record.correlation_token)
        raise RuntimeError("connection reset after sbatch accepted")

    async def observe(self, job):
        return "PENDING"

    async def find_by_token(self, token):
        self.token_calls += 1
        if self.token_calls <= self.miss_times:
            return None
        if token in self.submitted_tokens:
            return self.recovered
        return None


class CountingProvisioner(FakeProvisioner):
    def __init__(self):
        super().__init__()
        self.token_calls = 0

    async def find_by_token(self, token):
        self.token_calls += 1
        return None


async def test_bundle_find_by_token_observe_contract(tmp_path):
    target = _target()
    gw = Gateway(
        _config({"frontier": target}),
        state_root=tmp_path / "state",
        provisioner=FakeProvisioner(),
    )
    runner = TokenRunner("SLURM_JOB_ID 4242\nSTATE pending\n")
    adapter = BundleStageProvisioner(
        gw,
        target,
        run=runner,
        deploy_dir="/tmp/cmcp",
        connection=object(),
    )

    assert await adapter.find_by_token("cmcp-token-1") == "4242"
    call = runner.calls[-1]
    assert call["command"] == "bash /tmp/cmcp/computemcp-provision.sh observe"
    assert call["env"]["COMPUTEMCP_CORRELATION_TOKEN"] == "cmcp-token-1"
    # The lookup is keyed by token, not by a job/slurm id.
    assert "COMPUTEMCP_JOB_ID" not in call["env"]
    assert call["timeout"] is not None and call["timeout"] <= 30

    runner.observe = ""
    assert await adapter.find_by_token("cmcp-token-1") is None

    runner.observe = "SLURM_JOB_ID not-a-number\n"
    assert await adapter.find_by_token("cmcp-token-1") is None

    runner.observe = RuntimeError("route closed")
    assert await adapter.find_by_token("cmcp-token-1") is None
    assert await adapter.find_by_token("   ") is None


async def test_find_by_token_addresses_a_known_job_by_id(tmp_path):
    """A known intent record is found again on the cluster by its job id."""
    target = _target()
    gw = Gateway(
        _config({"frontier": target}),
        state_root=tmp_path / "state",
        provisioner=FakeProvisioner(),
    )
    gw._ensure_jobs()
    record = jobs.JobRecord(
        job_id=jobs.new_job_id(),
        request_id="r",
        owner_client_id="agent",
        target="frontier",
        kind="private",
        correlation_token="cmcp-token-9",
    )
    gw.job_store.save_record(record)
    runner = TokenRunner("SLURM_JOB_ID 4243\nSTATE pending\n")
    adapter = BundleStageProvisioner(
        gw, target, run=runner, deploy_dir="/tmp/cmcp", connection=object()
    )

    assert await adapter.find_by_token("cmcp-token-9") == "4243"
    env = runner.calls[-1]["env"]
    assert env["COMPUTEMCP_JOB_ID"] == record.job_id
    assert "COMPUTEMCP_STATE_DIR" not in env

    # A record from before ``remote_state`` still points at its old directory.
    record.remote_state = jobs.REMOTE_STATE_GATEWAY
    gw.job_store.save_record(record)
    assert await adapter.find_by_token("cmcp-token-9") == "4243"
    env = runner.calls[-1]["env"]
    assert env["COMPUTEMCP_STATE_DIR"] == str(gw.state_root / "jobs" / record.job_id)


async def test_ambiguous_submit_adopts_token_id_once(tmp_path):
    provisioner = TokenCrashProvisioner(recovered="55555")
    gw = make_gateway(tmp_path, provisioner=provisioner)
    await gw.open_target("frontier")

    record = await gw.target_sbatch("frontier", agent(gw))

    assert provisioner.submit_calls == 1
    assert provisioner.token_calls == 1
    assert record["slurm_job_id"] == "55555"
    assert record["state"] == jobs.PENDING
    stored = gw.job_store.load_record(record["job_id"])
    assert stored.slurm_job_id == "55555"
    assert stored.state == jobs.PENDING
    assert gw.job_store.load_submission(record["job_id"])["status"] == "accepted"
    assert gw.quota.counted("agent", "frontier") == 1


async def test_missing_token_keeps_submission_unknown_and_quota(tmp_path):
    provisioner = TokenCrashProvisioner(miss_times=10)
    gw = make_gateway(tmp_path, provisioner=provisioner)
    await gw.open_target("frontier")

    with pytest.raises(jobs.SubmissionUncertain):
        await gw.target_sbatch("frontier", agent(gw))

    assert provisioner.submit_calls == 1
    assert provisioner.token_calls == 1
    records = gw.job_store.scan()
    assert len(records) == 1
    record = records[0]
    assert record.state == jobs.SUBMISSION_UNKNOWN
    assert record.slurm_job_id is None
    assert gw.job_store.load_submission(record.job_id)["status"] == "unknown"
    # The reserved slot is held: nothing was released and nothing resubmitted.
    assert gw.quota.counted("agent", "frontier") == 1


async def test_reconcile_adopts_token_after_submission_unknown(tmp_path):
    provisioner = TokenCrashProvisioner(recovered="66666", miss_times=1)
    gw = make_gateway(tmp_path, provisioner=provisioner)
    await gw.open_target("frontier")

    with pytest.raises(jobs.SubmissionUncertain):
        await gw.target_sbatch("frontier", agent(gw))

    assert gw.job_store.scan()[0].state == jobs.SUBMISSION_UNKNOWN
    assert provisioner.submit_calls == 1

    report = await gw.jobs.reconcile_all()

    recovered = gw.job_store.scan()[0]
    assert recovered.slurm_job_id == "66666"
    assert recovered.state == jobs.PENDING
    assert report.recovered == 1
    assert provisioner.submit_calls == 1  # never a second sbatch
    assert gw.quota.counted("agent", "frontier") == 1


async def test_regular_submit_never_consults_token(tmp_path):
    provisioner = CountingProvisioner()
    gw = make_gateway(tmp_path, provisioner=provisioner)
    await gw.open_target("frontier")

    record = await gw.target_sbatch("frontier", agent(gw))

    assert record["state"] == jobs.PENDING
    assert record["slurm_job_id"] is not None
    assert provisioner.submit_calls == 1
    assert provisioner.token_calls == 0


# ---------------------------------------------------------------------------
# L. close fallback: never open a second route while a channel is live
# ---------------------------------------------------------------------------
async def test_close_fallback_skips_dial_while_stale_channel_is_live(
    tmp_path, monkeypatch, caplog
):
    """A dead-but-retained tunnel must not trigger a second authenticated dial.

    The tunnel object can outlive its liveness while the mux helper channel is
    closing.  If that outer connection still has a live session channel, the
    advisory close skips (with a warning) instead of opening a new route to the
    same login node.
    """
    gw = make_gateway(tmp_path)
    target = gw.config.targets["frontier"]
    runtime = gw.runtimes["frontier"]
    runtime.state = "connected"
    runtime.active_route = "frontier"
    stale = _FakeTunnel(target, "frontier")
    stale._alive = False
    stale.connection = SimpleNamespace(_channels={"session": object()})
    runtime.tunnel = stale

    dialed = []

    async def no_dial(*args, **kwargs):
        dialed.append((args, kwargs))
        raise AssertionError("must not open a second authenticated route")

    async def no_close(*args, **kwargs):
        raise AssertionError("close must be skipped while a channel is live")

    monkeypatch.setattr(gw.tunnels, "open_route_connection", no_dial)
    monkeypatch.setattr(gw.tunnels, "run_close_command", no_close)
    monkeypatch.setattr(
        "compute_mcp.gateway._CLOSE_CHANNEL_DRAIN_TIMEOUT", 0.0
    )

    with caplog.at_level(logging.WARNING, logger="compute_mcp.gateway"):
        await gw._run_close_command("frontier")

    assert dialed == []
    assert any(
        "still live on the stale route" in record.getMessage()
        for record in caplog.records
    )


# ---------------------------------------------------------------------------
# M. mux OPEN_ERR text reaches the caller
# ---------------------------------------------------------------------------
async def test_error_middleware_surfaces_mux_open_error():
    message = "[Errno 111] Connect call failed ('127.0.0.1', 40123)"

    async def handler(request):
        raise OpenError(message)

    with pytest.raises(web.HTTPBadGateway) as excinfo:
        await _error_middleware(SimpleNamespace(), handler)

    assert "127.0.0.1" in excinfo.value.text
    assert "40123" in excinfo.value.text


# ---------------------------------------------------------------------------
# Rate limits, reload atomicity, restart replay (managed Slurm gateway)
# ---------------------------------------------------------------------------
import copy  # noqa: E402
import json  # noqa: E402

from test_gateway_multijob import (  # noqa: E402
    auth,
    make_client,
    managed_raw,
    open_managed_gateway,
)


def _toml_scalar(value) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    if isinstance(value, str):
        return json.dumps(value)
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(_toml_scalar(item) for item in value) + "]"
    if isinstance(value, dict):
        return "{ " + ", ".join(
            f"{json.dumps(str(k))} = {_toml_scalar(v)}"
            for k, v in value.items()
        ) + " }"
    raise TypeError(type(value))


def _dump_toml(data: dict) -> str:
    lines: list[str] = []

    def emit(prefix: str, table: dict) -> None:
        scalars = {k: v for k, v in table.items() if not isinstance(v, dict)}
        subtables = {k: v for k, v in table.items() if isinstance(v, dict)}
        if prefix:
            lines.append("")
            lines.append(f"[{prefix}]")
        for key, value in scalars.items():
            lines.append(f"{json.dumps(str(key))} = {_toml_scalar(value)}")
        for key, sub in subtables.items():
            part = json.dumps(str(key))
            emit(f"{prefix}.{part}" if prefix else part, sub)

    emit("", data)
    return "\n".join(lines) + "\n"


async def test_q06_managed_rate_limits_persist_restart_window_and_operator_cleanup(
    tmp_path, monkeypatch, fake_clock, caplog
):
    import logging

    monkeypatch.setattr("time.time", fake_clock.now)
    raw = managed_raw()
    raw["resource_pools"]["rosi-pool"]["max-inspections-per-minute"] = 1
    raw["resource_pools"]["rosi-pool"]["max-tests-per-minute"] = 1
    raw["targets"]["rosi"]["queues"]["short"]["test"]["min-interval-seconds"] = 0

    env = await open_managed_gateway(tmp_path, raw=raw)
    try:
        client = await make_client(env.gw)
        # A job exists before the client exhausts its inspection budget.
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-a"),
            json={"queue": "short", "request_id": "q06-job"},
        )
        assert resp.status == 200, await resp.text()
        job_id = (await resp.json())["job_id"]
        assert env.helper.submission_requests == 1

        caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-a"),
            json={"operation": "partitions", "queue": "short"},
        )
        assert resp.status == 200, await resp.text()
        calls = len(env.helper.requests)
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-a"),
            json={"operation": "partitions", "queue": "long"},
        )
        assert resp.status == 429, await resp.text()
        body = await resp.json()
        assert body["code"] == "rate_limited"
        assert int(resp.headers["Retry-After"]) >= 1
        assert len(env.helper.requests) == calls  # denied before any RPC
        assert "rate_limited" in caplog.text

        # Scheduler test bucket is independently rate-limited before RPC.
        resp = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=auth("tok-a"),
            json={"queue": "short"},
        )
        assert resp.status == 200, await resp.text()
        assert (await resp.json())["status"] == "passed"
        test_calls = env.helper.test_only_requests
        resp = await client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=auth("tok-a"),
            json={"queue": "short"},
        )
        assert resp.status == 429, await resp.text()
        assert (await resp.json())["code"] == "rate_limited"
        assert int(resp.headers["Retry-After"]) >= 1
        assert env.helper.test_only_requests == test_calls

        # Operator cleanup remains possible while the client is rate-limited.
        resp = await client.post(
            f"/v1/jobs/{job_id}/cancel", headers=auth("tok-admin")
        )
        assert resp.status == 200, await resp.text()
        assert (await resp.json())["state"] == "stopping"
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()

    # Service restart on the same durable state preserves the rate window.
    env2 = await open_managed_gateway(tmp_path, raw=raw)
    try:
        client2 = await make_client(env2.gw)
        def inspect_calls():
            return [
                req
                for req in env2.helper.requests
                if isinstance(req, dict) and req.get("op") == "INSPECT"
            ]

        before = len(inspect_calls())
        resp = await client2.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-b"),
            json={"operation": "partitions", "queue": "short"},
        )
        # Pool aggregate bucket is shared across principals.
        assert resp.status == 429, await resp.text()
        assert len(inspect_calls()) == before
        # Window boundary: after 60 s a new inspection is allowed.
        fake_clock.advance(61)
        resp = await client2.post(
            "/v1/targets/rosi/slurm",
            headers=auth("tok-b"),
            json={"operation": "partitions", "queue": "short"},
        )
        assert resp.status == 200, await resp.text()
        assert len(inspect_calls()) == before + 1
        await client2.close()
    finally:
        await env2.gw.stop()
        await env2.harness.close()


async def test_p05_gateway_reload_atomic_preserves_and_invalidates(
    tmp_path, monkeypatch
):
    import dataclasses

    from compute_mcp.config import GatewayConfig, load_config

    raw = managed_raw()
    path = tmp_path / "config.toml"
    path.write_text(_dump_toml(raw))
    # Use open_managed_gateway's harness/transport wiring with a file-backed
    # config so reload() exercises the real loader.
    env = await open_managed_gateway(tmp_path, raw=raw, open_route=True)
    try:
        cfg = load_config(path)
        env.gw.config = cfg
        env.gw.policy_snapshot = env.gw._snapshot_for(cfg)
        env.gw.auth.replace_clients(cfg.clients)
        client = await make_client(env.gw)
        headers = auth("tok-a")
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=headers,
            json={"operation": "partitions", "queue": "short"},
        )
        assert resp.status == 200, await resp.text()
        calls = len(env.helper.requests)
        revision = env.gw.policy_snapshot.revision

        # Invalid configuration file: reload fails, old config/grants/cache stay.
        path.write_text("not = [valid toml\n")
        resp = await client.post(
            "/v1/reload", headers=auth("tok-admin"), json={}
        )
        assert resp.status == 400
        assert env.gw.policy_snapshot.revision == revision
        assert "A" in env.gw.config.clients
        assert env.gw.auth.authenticate_bearer("Bearer tok-a").client_id == "A"
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=headers,
            json={"operation": "partitions", "queue": "short"},
        )
        assert resp.status == 200, await resp.text()
        assert len(env.helper.requests) == calls  # cached result still valid

        # An invalid in-memory apply (empty clients) fails before any swap.
        bad_clients = dataclasses.replace(cfg, clients={})
        with pytest.raises(ConfigError):
            await env.gw.apply_config(bad_clients)
        assert env.gw.policy_snapshot.revision == revision
        assert env.gw.auth.authenticate_bearer("Bearer tok-a").client_id == "A"

        # Valid reload removing A's queue grant changes policy revision,
        # invalidates the old cache and takes effect for the next request.
        changed = copy.deepcopy(raw)
        changed["clients"]["A"]["access"]["rosi"] = {
            "max-jobs": 2,
            "queues": {
                "long": {
                    "environments": ["development"],
                    "test": True,
                }
            },
        }
        path.write_text(_dump_toml(changed))
        resp = await client.post("/v1/reload", headers=auth("tok-admin"), json={})
        assert resp.status == 200, await resp.text()
        assert env.gw.policy_snapshot.revision != revision
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=headers,
            json={"operation": "partitions", "queue": "short"},
        )
        assert resp.status in (403, 404)
        resp = await client.post(
            "/v1/targets/rosi/slurm",
            headers=headers,
            json={"operation": "partitions", "queue": "long"},
        )
        assert resp.status == 200, await resp.text()
        assert len(env.helper.requests) == calls + 1
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()


async def test_q02_gateway_restart_replays_original_without_resubmit(tmp_path):
    env = await open_managed_gateway(tmp_path)
    try:
        client = await make_client(env.gw)
        resp = await client.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-a"),
            json={"queue": "short", "request_id": "restart-req"},
        )
        assert resp.status == 200, await resp.text()
        first = await resp.json()
        assert env.helper.submission_requests == 1
        await client.close()
    finally:
        await env.gw.stop()
        await env.harness.close()

    env2 = await open_managed_gateway(tmp_path)
    try:
        client2 = await make_client(env2.gw)
        resp = await client2.post(
            "/v1/targets/rosi/sbatch",
            headers=auth("tok-a"),
            json={"queue": "short", "request_id": "restart-req"},
        )
        assert resp.status == 200, await resp.text()
        replay = await resp.json()
        assert replay["job_id"] == first["job_id"]
        assert env2.helper.submission_requests == 0
        assert len(env2.gw.job_store.scan()) == 1
        await client2.close()
    finally:
        await env2.gw.stop()
        await env2.harness.close()
