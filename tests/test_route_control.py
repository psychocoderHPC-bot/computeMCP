# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Target-level route_control policy (issue #77).

Covers the default "client" behavior, "operator" admin/operator-only route
start/reopen/refresh/stop, already-live route use by non-admin clients,
implicit lazy-dial denial, auto_connect startup as an operator start, 2FA
interaction, and uniform direct/tunnel/Slurm enforcement.  Everything is
offline with fake tunnels and backends.
"""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
from types import SimpleNamespace

import pytest
from aiohttp.test_utils import TestClient, TestServer

from compute_mcp import jobs as jobcore
from compute_mcp.auth import Client, hash_token
from compute_mcp.config import (
    ClientConfig,
    GatewayConfig,
    ServerConfig,
    SessionConfig,
    SSHConfig,
    TargetConfig,
    TransportConfig,
    parse_config,
)
from compute_mcp.gateway import Gateway
from compute_mcp.slurm_policy import PolicyError

PIN = "SHA256:" + "a" * 43


class FakeTunnel:
    def __init__(self, target=None, *, route="route", alive=True):
        self.target = target
        self.route = route
        self.local_port = 31000
        self.provisioned_endpoint = None
        self.connection = object()
        self.mux = None
        self.deploy_dir = "/tmp/bundle"
        self._alive = alive

    def is_alive(self):
        return self._alive

    async def stop(self, *, close_connection: bool = True):
        self._alive = False


def _target(name="hal", *, kind="direct", route_control="client", **overrides):
    if kind == "direct":
        transport = TransportConfig(
            kind="direct", remote_host="127.0.0.1", remote_port=9
        )
        extra = {"native_access": True}
    else:
        transport = TransportConfig(kind="tunnel", ssh_targets=(name,))
        extra = {
            "client_key": "/home/u/.ssh/k",
            "bundle": None,
        }
    kwargs = dict(
        name=name,
        user="agent",
        transport=transport,
        host_key_sha256=PIN,
        route_control=route_control,
    )
    kwargs.update(extra)
    kwargs.update(overrides)
    return TargetConfig(**kwargs)


def _gateway(tmp_path, targets, *, admin_access=True):
    names = tuple(targets)
    clients = {
        "client": ClientConfig(
            client_id="client",
            token_sha256=hash_token("client-token"),
            targets=names,
            label="client",
        ),
        "admin": ClientConfig(
            client_id="admin",
            token_sha256=hash_token("admin-token"),
            allow_all=admin_access,
            targets=names,
            admin=True,
        ),
    }
    cfg = GatewayConfig(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets=dict(targets),
        clients=clients,
    )
    return Gateway(cfg, state_root=tmp_path / "state")


def _auth(token):
    return {"Authorization": f"Bearer {token}"}


async def _http(gw):
    client = TestClient(TestServer(gw.create_app()))
    await client.start_server()
    return client


def _install_connect(monkeypatch, gw, calls):
    async def fake_connect(target, on_route=None, **kwargs):
        calls.append({"target": target.name, **kwargs})
        route = (
            target.transport.ssh_targets[0]
            if target.transport.ssh_targets
            else "direct"
        )
        return FakeTunnel(target, route=route)

    monkeypatch.setattr(gw.tunnels, "connect", fake_connect)


async def _wait_until(predicate, timeout=5.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate():
            return True
        await asyncio.sleep(0.02)
    return predicate()


@pytest.mark.parametrize("kind", ["direct", "tunnel"])
async def test_default_route_control_client_allows_nonadmin_connect_and_stop(
    tmp_path, monkeypatch, kind
):
    target = _target(kind=kind)  # route_control defaults to "client"
    assert target.route_control == "client"
    gw = _gateway(tmp_path, {target.name: target})
    calls = []
    _install_connect(monkeypatch, gw, calls)
    http = await _http(gw)
    try:
        connected = await http.post(
            "/v1/targets/hal/connect",
            headers=_auth("client-token"),
            json={},
        )
        assert connected.status == 200, await connected.text()
        assert (await connected.json())["state"] == "connected"
        assert len(calls) == 1
        stopped = await http.post(
            "/v1/targets/hal/stop",
            headers=_auth("client-token"),
        )
        assert stopped.status == 200, await stopped.text()
        assert (await stopped.json())["state"] == "disconnected"
    finally:
        await http.close()


@pytest.mark.parametrize("kind", ["direct", "tunnel"])
async def test_operator_route_denies_nonadmin_control_when_absent(
    tmp_path, monkeypatch, kind
):
    target = _target(kind=kind, route_control="operator")
    gw = _gateway(tmp_path, {target.name: target})
    calls = []
    _install_connect(monkeypatch, gw, calls)
    ran = []

    async def fake_run(*args, **kwargs):
        ran.append(args)
        raise AssertionError("exec must not dial on an absent operator route")

    monkeypatch.setattr(gw.backend, "run", fake_run)
    http = await _http(gw)
    try:
        for path in ("connect", "open", "refresh", "stop"):
            body = {"factor": "SECRET"} if path in ("connect", "open") else {}
            denied = await http.post(
                f"/v1/targets/hal/{path}",
                headers=_auth("client-token"),
                json=body,
            )
            assert denied.status == 403, (path, await denied.text())
            payload = await denied.json()
            assert payload["code"] == "operation_denied"
            assert "route is operator-managed" in payload["message"]
            assert "target-connect hal" in payload["message"]
        exec_denied = await http.post(
            "/v1/exec",
            headers=_auth("client-token"),
            json={"target": "hal", "command": "true"},
        )
        assert exec_denied.status == 403, await exec_denied.text()
        assert (await exec_denied.json())["code"] == "operation_denied"
        assert calls == []
        assert ran == []
    finally:
        await http.close()


async def test_admin_and_internal_operator_principal_may_start_operator_route(
    tmp_path, monkeypatch
):
    target = _target(route_control="operator")
    gw = _gateway(tmp_path, {target.name: target})
    calls = []
    _install_connect(monkeypatch, gw, calls)
    http = await _http(gw)
    try:
        started = await http.post(
            "/v1/targets/hal/connect",
            headers=_auth("admin-token"),
            json={},
        )
        assert started.status == 200, await started.text()
        assert (await started.json())["state"] == "connected"
        assert len(calls) == 1
    finally:
        await http.close()

    # The reserved internal operator principal is accepted independently of the
    # administrator flag; simulate a fresh disconnected runtime.
    gw2 = _gateway(tmp_path / "op", {target.name: target})
    op_calls = []
    _install_connect(monkeypatch, gw2, op_calls)
    operator = Client(
        client_id=jobcore.OPERATOR_PRINCIPAL,
        allow_all=True,
        targets=frozenset({"hal"}),
        admin=False,
    )
    started = await gw2.connect_target("hal", client=operator)
    assert started["state"] == "connected"
    assert len(op_calls) == 1


async def test_operator_route_2fa_nonadmin_denied_before_factor_use(
    tmp_path, monkeypatch
):
    target = _target(
        route_control="operator", interactive_auth=True
    )
    gw = _gateway(tmp_path, {target.name: target})
    calls = []
    _install_connect(monkeypatch, gw, calls)
    http = await _http(gw)
    try:
        denied = await http.post(
            "/v1/targets/hal/connect",
            headers=_auth("client-token"),
            json={"factor": "SECRET"},
        )
        assert denied.status == 403, await denied.text()
        payload = await denied.json()
        assert payload["code"] == "operation_denied"
        assert calls == []
        runtime = gw.runtimes["hal"]
        assert runtime.awaiting_factor is False

        allowed = await http.post(
            "/v1/targets/hal/connect",
            headers=_auth("admin-token"),
            json={"factor": "SECRET"},
        )
        assert allowed.status == 200, await allowed.text()
        assert (await allowed.json())["state"] == "connected"
        assert calls == [{"target": "hal", "factor": "SECRET"}]
    finally:
        await http.close()


async def test_operator_route_live_exec_file_and_pty_allowed_for_nonadmin(
    tmp_path, monkeypatch
):
    target = _target(route_control="operator")
    gw = _gateway(tmp_path, {target.name: target})
    gw.runtimes["hal"].state = "connected"
    gw.runtimes["hal"].connected_since = None
    calls = []
    _install_connect(monkeypatch, gw, calls)

    async def fake_connection(t, host, port):
        return "CONN"

    class FakeResult:
        exit_status = 0
        stdout = b"ok\n"
        stderr = b""

    async def fake_run(conn, command, **kwargs):
        assert conn == "CONN"
        return FakeResult()

    class FakeSFTP:
        async def stat(self, path):
            return SimpleNamespace(
                size=3,
                permissions=0o100644,
                uid=1000,
                gid=1000,
                mtime=1,
            )

    @contextlib.asynccontextmanager
    async def fake_used_sftp(name, conn):
        assert conn == "CONN"
        yield FakeSFTP()

    class FakeStdin:
        def write(self, data):
            return None

    class FakeChannel:
        def change_terminal_size(self, columns, rows):
            return None

    class FakeProcess:
        stdin = FakeStdin()
        channel = FakeChannel()
        exit_status = None

        async def wait_closed(self):
            return None

        def terminate(self):
            return None

    async def fake_create_session(conn, cwd, columns, rows, term="xterm-256color"):
        assert conn == "CONN"
        return FakeProcess()

    monkeypatch.setattr(gw.backend, "connection", fake_connection)
    monkeypatch.setattr(gw.backend, "run", fake_run)
    monkeypatch.setattr(gw.backend, "create_session", fake_create_session)
    monkeypatch.setattr(gw, "_used_sftp", fake_used_sftp)

    http = await _http(gw)
    try:
        exec_ok = await http.post(
            "/v1/exec",
            headers=_auth("client-token"),
            json={"target": "hal", "command": "hostname"},
        )
        assert exec_ok.status == 200, await exec_ok.text()
        assert (await exec_ok.json())["stdout"] == "ok\n"

        file_ok = await http.get(
            "/v1/files/stat",
            headers=_auth("client-token"),
            params={"target": "hal", "path": "/tmp/x"},
        )
        assert file_ok.status == 200, await file_ok.text()
        assert (await file_ok.json())["size"] == 3

        session_ok = await http.post(
            "/v1/sessions",
            headers=_auth("client-token"),
            json={"target": "hal"},
        )
        assert session_ok.status == 200, await session_ok.text()
        assert calls == []
    finally:
        await http.close()
        await gw.sessions.stop()


async def test_operator_route_lazy_dial_denied_when_disconnected(tmp_path, monkeypatch):
    target = _target(route_control="operator")
    gw = _gateway(tmp_path, {target.name: target})
    calls = []
    _install_connect(monkeypatch, gw, calls)

    nonadmin = gw.auth.authenticate_bearer("Bearer client-token")
    with pytest.raises(PolicyError) as excinfo:
        await gw.ensure_connected("hal", client=nonadmin)
    assert excinfo.value.code == "operation_denied"
    assert calls == []

    # Job lazy-route resolution uses the request principal and is denied too.
    token = gw._operation_client.set(nonadmin)
    try:
        with pytest.raises(PolicyError) as job_exc:
            await gw._job_route_tunnel("hal")
        assert job_exc.value.code == "operation_denied"
    finally:
        gw._operation_client.reset(token)
    assert calls == []


async def test_operator_route_live_connect_open_and_job_tunnel_reuse_allowed(
    tmp_path, monkeypatch
):
    target = _target(kind="tunnel", route_control="operator")
    gw = _gateway(tmp_path, {target.name: target})
    calls = []
    _install_connect(monkeypatch, gw, calls)
    runtime = gw.runtimes["hal"]
    runtime.state = "connected"
    tunnel = FakeTunnel(target, route="hal")
    runtime.tunnel = tunnel
    runtime.active_route = "hal"
    runtime.local_port = tunnel.local_port
    http = await _http(gw)
    try:
        for path in ("connect", "open"):
            resp = await http.post(
                f"/v1/targets/hal/{path}",
                headers=_auth("client-token"),
                json={},
            )
            assert resp.status == 200, (path, await resp.text())
            body = await resp.json()
            assert body["state"] == "connected"
        # refresh/stop remain operator-only even when live.
        for path in ("refresh", "stop"):
            denied = await http.post(
                f"/v1/targets/hal/{path}",
                headers=_auth("client-token"),
                json={},
            )
            assert denied.status == 403, (path, await denied.text())
            assert (await denied.json())["code"] == "operation_denied"
        assert calls == []

        nonadmin = gw.auth.authenticate_bearer("Bearer client-token")
        token = gw._operation_client.set(nonadmin)
        try:
            assert await gw._job_route_tunnel("hal") is tunnel
        finally:
            gw._operation_client.reset(token)
        assert calls == []
    finally:
        await http.close()


async def test_auto_connect_startup_counts_as_operator_start(tmp_path, monkeypatch):
    target = _target(route_control="operator", auto_connect=True)
    gw = _gateway(tmp_path, {target.name: target})
    calls = []
    _install_connect(monkeypatch, gw, calls)

    monkeypatch.setattr(gw.sessions, "start", lambda: None)

    async def idle():
        try:
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            raise

    monkeypatch.setattr(gw, "_watch_tunnels", idle)
    monkeypatch.setattr(gw, "_watch_environments", idle)
    await gw.start()
    try:
        assert await _wait_until(lambda: gw.runtimes["hal"].state == "connected")
        assert len(calls) == 1
    finally:
        await gw.stop()


async def test_operator_route_slurm_nonadmin_open_denied_admin_with_2fa_allowed(
    tmp_path, monkeypatch
):
    raw = {
        "config-version": 2,
        "resource_pools": {
            "pool": {
                "max-active-jobs": 4,
                "max-total-nodes": 4,
                "max-total-gpus": 4,
                "max-total-cpus": 16,
                "max-total-memory": "64000M",
                "max-submissions-per-minute": 10,
                "max-inspections-per-minute": 30,
                "max-tests-per-minute": 4,
            }
        },
        "targets": {
            "site": {
                "ssh_targets": ["site"],
                "user": "site-login",
                "container_user": "ubuntu",
                "client_key": "/home/operator/.ssh/computemcp",
                "route_host_key_sha256": PIN,
                "host_key_check": "on",
                "job_transport": "mux",
                "home_base": "/scratch/operator/homes",
                "root_mode": "fakeroot",
                "route_control": "operator",
                "interactive_auth": True,
                "bundle": {"source": "computemcp-container"},
                "container": {
                    "runtime": "apptainer",
                    "storage-root": "/scratch/operator/computemcp",
                    "image": "docker://ubuntu:24.04",
                    "gpus": ["nvidia"],
                    "build-location": "login",
                },
                "slurm": {
                    "resource-pool": "pool",
                    "sbatch": {"ntasks-per-node": 1},
                    "srun": {"ntasks-per-node": 1},
                },
                "queues": {"q-stub": {}},
            }
        },
        "clients": {
            "ci": {
                "token": "ci-token",
                "access": {"site": {"max-jobs": 1, "queues": {"q-stub": {}}}},
            },
            "admin": {
                "token": "admin-token",
                "admin": True,
                "access": {"site": {"max-jobs": 1, "queues": {"q-stub": {}}}},
            },
        },
    }
    gw = Gateway(parse_config(raw), state_root=tmp_path / "state")
    assert gw._route_only_slurm_target(gw.config.targets["site"]) is True
    opener_calls = []

    async def fake_opener(target, route, factor):
        opener_calls.append({"target": target.name, "route": route, "factor": factor})
        return FakeTunnel(target, route=route)

    gw.route_opener = fake_opener
    ci = gw.auth.authenticate_bearer("Bearer ci-token")
    admin = gw.auth.authenticate_bearer("Bearer admin-token")
    with pytest.raises(PolicyError) as denied:
        await gw.open_target("site", factor="SECRET", client=ci)
    assert denied.value.code == "operation_denied"
    assert opener_calls == []

    result = await gw.open_target("site", factor="SECRET", client=admin)
    assert result["state"] == "connected"
    assert opener_calls == [{"target": "site", "route": "site", "factor": "SECRET"}]
