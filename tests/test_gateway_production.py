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
    Gateway,
    _error_middleware,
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
        bundle=BundleConfig(source="computemcp-container", deploy_dir="/tmp/cmcp"),
        clean_home=clean_home,
        home_base=home_base,
    )


def _config(targets):
    clients = {
        "agent": ClientConfig(
            client_id="agent",
            token_sha256=hash_token("agent-token"),
            targets=tuple(targets),
        ),
        "other": ClientConfig(
            client_id="other",
            token_sha256=hash_token("other-token"),
            targets=tuple(targets),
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


def make_gateway(tmp_path, *, provisioner=None, targets=None):
    targets = targets or {"frontier": _target()}
    gw = Gateway(
        _config(targets),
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
# ---------------------------------------------------------------------------
# B. stage env contract and base_digest read-back
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# C. two gateways -> exactly one shared job
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# E. approve job_limits round-trip over HTTP
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# F. shared/sbatch require an open route and reject --2fa/factor
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# G. preview exposes the job-selection fields
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# H/I. clean_home default, symlink escape and shared clean_home
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# D. multijob recovery is route-open only (no submit, no scancel)
# ---------------------------------------------------------------------------
# ---------------------------------------------------------------------------
# J. shutdown never scancels a job
# ---------------------------------------------------------------------------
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
