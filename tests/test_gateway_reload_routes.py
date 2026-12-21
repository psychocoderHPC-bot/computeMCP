# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Regression coverage for reload/removal target route+job cache invalidation."""

from __future__ import annotations

import asyncio
import copy
import time

import pytest

from compute_mcp import jobs as jobcore
from compute_mcp.gateway import Gateway
from compute_mcp.config import parse_config
from compute_mcp.sessions import SessionLimitError

import test_gateway_v2 as v2


class _FakeConn:
    def __init__(self) -> None:
        self.closed = False

    def is_closed(self) -> bool:
        return self.closed

    def close(self) -> None:
        self.closed = True

    async def wait_closed(self) -> None:
        return None


class _TrackedTunnel:
    def __init__(self, target, route: str, local_port: int) -> None:
        self.target = target
        self.route = route
        self.local_port = local_port
        self.connection = _FakeConn()
        self.provisioned_endpoint = None
        self.mux = None
        self.stopped = False
        self._alive = True

    def is_alive(self) -> bool:
        return self._alive

    async def stop(self, *, close_connection: bool = True) -> None:
        self.stopped = True
        self._alive = False
        if close_connection:
            self.connection.close()


def _target_value(target, field: str):
    if field in ("remote_host", "remote_port", "ssh_targets"):
        return getattr(target.transport, field)
    return getattr(target, field)


async def _managed_env(tmp_path, monkeypatch, *, raw=None):
    cfg = parse_config(copy.deepcopy(raw if raw is not None else v2.gateway_raw()))
    gw = Gateway(
        cfg,
        state_root=tmp_path / "state",
        slurm_transport=v2.FakeTransport(),
    )
    tunnels: list[_TrackedTunnel] = []

    async def opener(target, route, factor):
        tunnel = _TrackedTunnel(target, route, 32000 + len(tunnels))
        tunnels.append(tunnel)
        return tunnel

    gw.route_opener = opener
    await gw.open_target("rosi")
    runtime = gw.runtimes["rosi"]
    old_target = gw.config.targets["rosi"]
    dialed: list[tuple[object, _FakeConn, str, int]] = []

    async def fake_dial(
        target, host, port, prompter=None, passphrase=None,
        username=None, sock=None,
    ):
        conn = _FakeConn()
        dialed.append((target, conn, host, port))
        return conn

    monkeypatch.setattr(gw.backend, "_dial", fake_dial)
    route_conn = await gw.backend.connection(
        old_target, "127.0.0.1", runtime.local_port
    )
    record = jobcore.JobRecord(
        job_id="job-" + "a" * 32,
        request_id="reload-old",
        owner_client_id="alpaka",
        target="rosi",
        kind="private",
        state=jobcore.READY,
        container_endpoint="127.0.0.1:2222",
    )
    gw.job_store.save_record(record)
    job_conn = await gw.backend.job_connection(
        old_target, record.job_id, "127.0.0.1", 2222, generation=1
    )
    gw.backend._sftp_sem(route_conn, 2)
    gw.backend._sftp_open_lock(job_conn)
    closed_targets: list[tuple[str, str]] = []
    original_close = gw.sessions.close_for_target

    async def spy_close(name: str, reason: str = "tunnel lost"):
        closed_targets.append((name, reason))
        await original_close(name, reason=reason)

    monkeypatch.setattr(gw.sessions, "close_for_target", spy_close)
    return {
        "gw": gw,
        "tunnels": tunnels,
        "old_tunnel": tunnels[0],
        "runtime": runtime,
        "old_target": old_target,
        "record": record,
        "route_conn": route_conn,
        "job_conn": job_conn,
        "dialed": dialed,
        "closed_targets": closed_targets,
    }


@pytest.mark.parametrize(
    "field,new_value",
    [
        ("user", "operator2"),
        ("client_key", "/tmp/other-key"),
        ("ssh_targets", ["rosi2"]),
        ("remote_host", "127.0.0.9"),
        ("remote_port", 2201),
        ("route_host_key_sha256", v2.PIN_B),
        ("known_hosts", "/tmp/other-known-hosts"),
    ],
)
async def test_reload_changed_tunnel_target_closes_route_jobs_and_redials(
    tmp_path, monkeypatch, field, new_value
):
    env = await _managed_env(tmp_path, monkeypatch)
    gw = env["gw"]
    try:
        edited = v2.gateway_raw()
        edited["targets"]["rosi"][field] = new_value
        report = await gw.apply_config(parse_config(edited))
        assert report["changed"] == ["rosi"], report
        assert report["unchanged"] == []
        old_tunnel = env["old_tunnel"]
        assert old_tunnel.stopped is True
        assert old_tunnel.connection.closed is True
        assert env["route_conn"].closed is True
        assert env["job_conn"].closed is True
        assert id(env["route_conn"]) not in gw.backend._sftp_sems
        assert (env["record"].job_id, 1) not in gw.backend._sftp_locks
        assert gw.backend.known_targets() == []
        assert gw.backend.known_jobs() == []
        runtime = gw.runtimes["rosi"]
        assert runtime.tunnel is None
        assert runtime.state == "disconnected"
        assert runtime.needs_refresh is True
        expected_value = (
            tuple(new_value) if field == "ssh_targets" else new_value
        )
        assert _target_value(runtime.applied_target, field) == expected_value
        assert env["closed_targets"] and env["closed_targets"][-1][0] == "rosi"

        # The next request opens a fresh route with the new target config.
        await gw.open_target("rosi")
        assert len(env["tunnels"]) == 2
        new_tunnel = env["tunnels"][-1]
        assert new_tunnel is not old_tunnel
        assert new_tunnel.is_alive() is True
        assert _target_value(new_tunnel.target, field) == expected_value
        assert runtime.tunnel is new_tunnel
        assert runtime.state == "connected"

        # Container and job dials use the reloaded target, not the old cache.
        await gw._open_container_conn(
            "rosi", queue="q-v100", environment="development"
        )
        dialed_target, dialed_conn, _host, _port = env["dialed"][-1]
        assert _target_value(dialed_target, field) == expected_value
        assert dialed_conn.closed is False
        new_target = gw.config.targets["rosi"]
        job_conn = await gw.backend.job_connection(
            new_target,
            env["record"].job_id,
            "127.0.0.1",
            2222,
            generation=2,
        )
        job_target, job_conn, _host, _port = env["dialed"][-1]
        assert _target_value(job_target, field) == expected_value
        assert job_conn.closed is False
    finally:
        await gw.stop()


async def test_reload_unchanged_preserves_route_connections_and_pty(
    tmp_path, monkeypatch
):
    env = await _managed_env(tmp_path, monkeypatch)
    gw = env["gw"]
    try:
        report = await gw.apply_config(parse_config(v2.gateway_raw()))
        assert report["unchanged"] == ["rosi"], report
        assert report["changed"] == []
        old_tunnel = env["old_tunnel"]
        assert old_tunnel.stopped is False
        assert old_tunnel.connection.closed is False
        assert env["route_conn"].closed is False
        assert env["job_conn"].closed is False
        assert gw.runtimes["rosi"].tunnel is old_tunnel
        assert gw.runtimes["rosi"].state == "connected"
        assert "rosi" in gw.backend.known_targets()
        assert (env["record"].job_id, 1) in gw.backend.known_jobs()
        assert env["closed_targets"] == []
    finally:
        await gw.stop()


async def test_reload_removal_closes_target_jobs_and_sftp(
    tmp_path, monkeypatch
):
    env = await _managed_env(tmp_path, monkeypatch)
    gw = env["gw"]
    try:
        removed_raw = v2.gateway_raw()
        removed_raw["targets"] = {}
        for client in removed_raw["clients"].values():
            if isinstance(client, dict):
                client["access"] = {}
        report = await gw.apply_config(parse_config(removed_raw))
        assert report["removed"] == ["rosi"], report
        assert "rosi" not in gw.runtimes
        assert env["old_tunnel"].stopped is True
        assert env["route_conn"].closed is True
        assert env["job_conn"].closed is True
        assert id(env["route_conn"]) not in gw.backend._sftp_sems
        assert (env["record"].job_id, 1) not in gw.backend._sftp_locks
        assert "rosi" not in gw.backend.known_targets()
        assert (env["record"].job_id, 1) not in gw.backend.known_jobs()
        assert env["closed_targets"] and env["closed_targets"][-1][0] == "rosi"
    finally:
        await gw.stop()


async def test_inflight_container_dial_racing_reload_cannot_cache_old_config(
    tmp_path, monkeypatch
):
    raw = {
        "config-version": 2,
        "clients": {
            "admin": {
                "token": "admin-token",
                "access": {"hal": {}},
                "admin": True,
            }
        },
        "targets": {
            "hal": {
                "transport": "direct",
                "remote_host": "127.0.0.1",
                "remote_port": 9,
                "user": "agent",
                "container_user": "agent",
                "client_key": "/tmp/key-a",
                "host_key_sha256": "SHA256:" + "a" * 43,
                "native_access": True,
            }
        },
    }
    gw = Gateway(parse_config(copy.deepcopy(raw)), state_root=tmp_path / "state")
    gw.runtimes["hal"].state = "connected"
    started = asyncio.Event()
    release = asyncio.Event()
    calls: list[tuple[object, _FakeConn]] = []

    async def fake_dial(
        target, host, port, prompter=None, passphrase=None,
        username=None, sock=None,
    ):
        conn = _FakeConn()
        calls.append((target, conn))
        if len(calls) == 1:
            started.set()
            await release.wait()
        return conn

    monkeypatch.setattr(gw.backend, "_dial", fake_dial)
    try:
        request_task = asyncio.create_task(gw._open_container_conn("hal"))
        await asyncio.wait_for(started.wait(), 2.0)
        changed = copy.deepcopy(raw)
        changed["targets"]["hal"]["client_key"] = "/tmp/key-b"
        changed["targets"]["hal"]["remote_host"] = "127.0.0.2"
        reload_task = asyncio.create_task(
            gw.apply_config(parse_config(changed))
        )
        await asyncio.sleep(0.05)
        release.set()
        _target, conn = await asyncio.wait_for(request_task, 5.0)
        report = await asyncio.wait_for(reload_task, 5.0)
        assert report["changed"] == ["hal"]
        assert len(calls) == 2
        old_target, old_conn = calls[0]
        new_target, new_conn = calls[1]
        assert old_target.client_key == "/tmp/key-a"
        assert old_target.transport.remote_host == "127.0.0.1"
        assert new_target.client_key == "/tmp/key-b"
        assert new_target.transport.remote_host == "127.0.0.2"
        assert old_conn.closed is True
        assert conn is new_conn
        assert conn.closed is False
        assert gw.backend._connections["hal"][0] is new_conn
        # A subsequent request reuses the newly cached generation, never the
        # old connection/config.
        await gw._open_container_conn("hal")
        assert len(calls) == 2
    finally:
        await gw.backend.close_all()
        await gw.stop()


# -- environment / container-only reload policy -----------------------------


def _user_environment_raw():
    return {
        "config-version": 2,
        "clients": {
            "admin": {
                "token": "admin-token",
                "admin": True,
                "access": {"host": {}, "host.idle": {}},
            }
        },
        "targets": {
            "host": {
                "user": "me",
                "ssh_targets": ["host"],
                "client_key": "/tmp/key",
                "host_key_check": "off",
                "connect_backoff_initial": 0.01,
                "container": {
                    "runtime": "docker",
                    "storage-root": "/srv/computemcp",
                    "image": "ubuntu:24.04",
                },
                "bundle": {"source": "computemcp-container"},
                "environments": {"idle": {"idle_stop": 5.0}},
            }
        },
    }


def _attach_connected_env(gw):
    runtime = gw.runtimes["host.idle"]
    target = gw.config.targets["host.idle"]
    tunnel = _TrackedTunnel(target, "host", 31000)
    runtime.state = "connected"
    runtime.tunnel = tunnel
    runtime.active_route = "host"
    runtime.local_port = tunnel.local_port
    runtime.recoverable = True
    return runtime, tunnel


async def test_container_only_reload_skips_never_connected_inherited_environment(
    tmp_path, monkeypatch
):
    raw = _user_environment_raw()
    gw = Gateway(parse_config(copy.deepcopy(raw)), state_root=tmp_path / "state")
    runtime = gw.runtimes["host.idle"]
    assert runtime.state == "disconnected"
    assert runtime.needs_refresh is False
    dials = []

    async def fake_ensure(name):
        dials.append(name)
        return gw.runtimes[name]

    monkeypatch.setattr(gw, "ensure_connected", fake_ensure)
    changed = copy.deepcopy(raw)
    changed["targets"]["host"]["container"]["cpus"] = 1
    try:
        report = await gw.apply_config(parse_config(changed))
        assert report["changed"] == ["host"], report
        assert "host.idle" in report["unchanged"], report
        assert runtime.needs_refresh is False
        assert runtime.recoverable is False
        assert runtime.applied_target.container.cpus == 1
        await gw._recover_tunnels_once()
        await asyncio.sleep(0)
        assert runtime.recovery_task is None
        assert dials == []
    finally:
        await gw.stop()


async def test_inherited_container_reload_keeps_connected_env_without_recovery(
    tmp_path, monkeypatch
):
    raw = _user_environment_raw()
    gw = Gateway(parse_config(copy.deepcopy(raw)), state_root=tmp_path / "state")
    runtime, tunnel = _attach_connected_env(gw)
    dials = []

    async def fake_ensure(name):
        dials.append(name)
        return gw.runtimes[name]

    async def no_close(name):
        return None

    monkeypatch.setattr(gw, "ensure_connected", fake_ensure)
    monkeypatch.setattr(gw, "_run_close_command", no_close)
    changed = copy.deepcopy(raw)
    changed["targets"]["host"]["container"]["cpus"] = 1
    try:
        report = await gw.apply_config(parse_config(changed))
        assert "host.idle" in report["changed"], report
        assert runtime.state == "connected"
        assert runtime.tunnel is tunnel
        assert tunnel.stopped is False
        assert runtime.applied_target.container.cpus == 1
        assert runtime.needs_refresh is False
        # Explicit stop clears both markers and is never undone by recovery,
        # even if a stale needs_refresh marker appears.
        stopped = await gw.stop_target("host.idle")
        assert stopped["state"] == "disconnected"
        assert runtime.needs_refresh is False
        assert runtime.recoverable is False
        runtime.needs_refresh = True
        await gw._recover_tunnels_once()
        await asyncio.sleep(0.05)
        assert runtime.recovery_task is None
        assert dials == []
    finally:
        await gw.stop()


async def test_explicit_environment_change_still_reconciles_connected_env(
    tmp_path, monkeypatch
):
    raw = _user_environment_raw()
    gw = Gateway(parse_config(copy.deepcopy(raw)), state_root=tmp_path / "state")
    runtime, tunnel = _attach_connected_env(gw)
    changed = copy.deepcopy(raw)
    changed["targets"]["host"]["environments"]["idle"]["image"] = "ubuntu:26.04"
    try:
        report = await gw.apply_config(parse_config(changed))
        assert "host.idle" in report["changed"], report
        assert "host" in report["unchanged"], report
        assert runtime.state == "connected"
        assert runtime.tunnel is tunnel
        assert tunnel.stopped is False
        assert runtime.applied_target.container.image == "ubuntu:26.04"
        assert runtime.needs_refresh is True
    finally:
        await gw.stop()


async def test_inherited_route_reload_still_recovers_connected_environment(
    tmp_path, monkeypatch
):
    raw = _user_environment_raw()
    gw = Gateway(parse_config(copy.deepcopy(raw)), state_root=tmp_path / "state")
    runtime, tunnel = _attach_connected_env(gw)
    dials = []

    async def fake_ensure(name):
        dials.append(name)
        return gw.runtimes[name]

    monkeypatch.setattr(gw, "ensure_connected", fake_ensure)
    changed = copy.deepcopy(raw)
    changed["targets"]["host"]["user"] = "operator2"
    try:
        report = await gw.apply_config(parse_config(changed))
        assert "host.idle" in report["changed"], report
        assert tunnel.stopped is True
        assert runtime.state == "disconnected"
        assert runtime.needs_refresh is True
        assert runtime.recoverable is True
        assert runtime.route_invalidated_by_reload is True
        await gw._recover_tunnels_once()
        task = runtime.recovery_task
        assert task is not None
        await asyncio.wait_for(task, timeout=5.0)
        assert dials == ["host.idle"]
    finally:
        await gw.stop()


async def test_inherited_bundle_reload_still_recovers_connected_environment(
    tmp_path, monkeypatch
):
    raw = _user_environment_raw()
    gw = Gateway(parse_config(copy.deepcopy(raw)), state_root=tmp_path / "state")
    runtime, tunnel = _attach_connected_env(gw)
    dials = []

    async def fake_ensure(name):
        dials.append(name)
        return gw.runtimes[name]

    monkeypatch.setattr(gw, "ensure_connected", fake_ensure)
    changed = copy.deepcopy(raw)
    changed["targets"]["host"]["bundle"]["deploy-dir"] = "/srv/other"
    try:
        report = await gw.apply_config(parse_config(changed))
        assert "host.idle" in report["changed"], report
        assert tunnel.stopped is True
        assert runtime.state == "disconnected"
        assert runtime.needs_refresh is True
        assert runtime.recoverable is True
        assert runtime.route_invalidated_by_reload is True
        assert runtime.applied_target.bundle.deploy_dir == "/srv/other"
        await gw._recover_tunnels_once()
        task = runtime.recovery_task
        assert task is not None
        await asyncio.wait_for(task, timeout=5.0)
        assert dials == ["host.idle"]
    finally:
        await gw.stop()


async def test_reload_teardown_holds_all_cleaned_target_locks(
    tmp_path, monkeypatch
):
    raw = _user_environment_raw()
    gw = Gateway(parse_config(copy.deepcopy(raw)), state_root=tmp_path / "state")
    idle_runtime = gw.runtimes["host.idle"]
    changed = copy.deepcopy(raw)
    changed["targets"]["host"]["container"]["cpus"] = 1

    async def no_close(name):
        return None

    monkeypatch.setattr(gw, "_run_close_command", no_close)
    teardowns = []
    original_teardown = gw._teardown_target_connection

    async def spy_teardown(name, runtime, old_tunnel, *, reason):
        teardowns.append((name, gw._lock(name).locked()))
        await original_teardown(name, runtime, old_tunnel, reason=reason)

    monkeypatch.setattr(gw, "_teardown_target_connection", spy_teardown)
    host_lock = gw._lock("host")
    await host_lock.acquire()
    try:
        reload_task = asyncio.create_task(
            gw.apply_config(parse_config(changed))
        )
        await asyncio.sleep(0)
        assert not reload_task.done()
        # The idle inherited environment becomes live while apply_config waits
        # for the base target lock.
        _attach_connected_env(gw)
        host_lock.release()
        report = await asyncio.wait_for(reload_task, timeout=5.0)
        cleaned = [
            name
            for name in ("host", "host.idle")
            if name in report["changed"]
        ]
        assert "host.idle" in cleaned, report
        assert sorted(name for name, _ in teardowns) == sorted(cleaned)
        assert all(locked for _name, locked in teardowns), teardowns
        assert idle_runtime.state == "connected"
    finally:
        if host_lock.locked():
            host_lock.release()
        await gw.stop()


async def test_explicit_environment_change_on_inactive_env_reconciles_without_start(
    tmp_path, monkeypatch
):
    raw = _user_environment_raw()
    gw = Gateway(parse_config(copy.deepcopy(raw)), state_root=tmp_path / "state")
    runtime = gw.runtimes["host.idle"]
    dials = []

    async def fake_ensure(name):
        dials.append(name)
        return gw.runtimes[name]

    monkeypatch.setattr(gw, "ensure_connected", fake_ensure)
    changed = copy.deepcopy(raw)
    changed["targets"]["host"]["environments"]["idle"]["image"] = "ubuntu:26.04"
    try:
        report = await gw.apply_config(parse_config(changed))
        assert "host.idle" in report["changed"], report
        assert runtime.state == "disconnected"
        assert runtime.applied_target.container.image == "ubuntu:26.04"
        assert runtime.needs_refresh is False
        assert runtime.recoverable is False
        await gw._recover_tunnels_once()
        await asyncio.sleep(0.05)
        assert runtime.recovery_task is None
        assert dials == []
    finally:
        await gw.stop()


class _FakeSessionProcess:
    def __init__(self) -> None:
        self.stdout = self
        self.stdin = self
        self.channel = self
        self.exit_status = None
        self._closed = asyncio.Event()
        self.terminated = 0

    async def read(self, size=-1):
        await self._closed.wait()
        return b""

    def write(self, data):
        return None

    def change_terminal_size(self, columns, rows):
        return None

    def terminate(self):
        self.terminated += 1
        self._closed.set()

    async def wait_closed(self):
        await self._closed.wait()


async def test_reload_applies_session_limits_to_live_manager(tmp_path):
    raw = v2.gateway_raw()
    raw["sessions"] = {"max_per_client": 3, "output_buffer_bytes": 1024}
    gw = Gateway(
        parse_config(copy.deepcopy(raw)),
        state_root=tmp_path / "state",
        slurm_transport=v2.FakeTransport(),
    )

    async def fake_create_session(conn, cwd, columns, rows):
        return _FakeSessionProcess()

    async def fake_provider(name):
        return gw.config.targets[name], _FakeConn()

    gw.backend.create_session = fake_create_session
    gw.sessions.provider = fake_provider
    target = gw.config.targets["rosi"]
    try:
        first = await gw.sessions.create("alpaka", target, None, 80, 24)
        second = await gw.sessions.create("alpaka", target, None, 80, 24)
        assert gw.sessions.count_for_client("alpaka") == 2

        lowered = copy.deepcopy(raw)
        lowered["sessions"] = {
            "max_per_client": 1,
            "output_buffer_bytes": 2048,
        }
        await gw.apply_config(parse_config(lowered))
        assert gw.sessions.config == gw.config.sessions
        assert gw.sessions.config.max_per_client == 1
        assert gw.sessions.config.output_buffer_bytes == 2048
        assert gw.sessions.count_for_client("alpaka") == 2
        assert first.id in gw.sessions._sessions
        assert second.id in gw.sessions._sessions
        assert first.closed is False
        with pytest.raises(SessionLimitError):
            await gw.sessions.create("alpaka", target, None, 80, 24)

        raised = copy.deepcopy(raw)
        raised["sessions"] = {"max_per_client": 4}
        await gw.apply_config(parse_config(raised))
        assert gw.sessions.config.max_per_client == 4
        await gw.sessions.create("alpaka", target, None, 80, 24)
        await gw.sessions.create("alpaka", target, None, 80, 24)
        assert gw.sessions.count_for_client("alpaka") == 4
        with pytest.raises(SessionLimitError):
            await gw.sessions.create("alpaka", target, None, 80, 24)

        now = time.time()
        for session in gw.sessions._sessions.values():
            session.last_activity = now - 10.0
        assert await gw.sessions._reap_idle_once(now=now) == 0
        assert gw.sessions.count_for_client("alpaka") == 4

        idle = copy.deepcopy(raw)
        idle["sessions"] = {
            "max_per_client": 5,
            "idle_timeout": 0.001,
            "output_buffer_bytes": 4096,
        }
        await gw.apply_config(parse_config(idle))
        assert gw.sessions.config.idle_timeout == 0.001
        assert gw.sessions.config.output_buffer_bytes == 4096
        assert await gw.sessions._reap_idle_once(now=now) == 4
        assert gw.sessions.count_for_client("alpaka") == 0
    finally:
        await gw.stop()
