# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
# SPDX-License-Identifier: ISC
"""Suspending a target keeps its grants and stops everything that reaches it.

The gateway loads real configuration files and serves real HTTP requests; only
the SSH and Slurm transports are replaced.
"""

from __future__ import annotations

import asyncio
from unittest.mock import AsyncMock, Mock

import pytest
import tomlkit
from aiohttp import ClientError, ServerDisconnectedError

from compute_mcp.config import ConfigError, load_config, write_target_enabled
from compute_mcp.gateway import Gateway
from compute_mcp.schemas.responses import GATEWAY_ERROR_CODES, TargetItem
from test_gateway import auth, make_client
from test_gateway_v2 import FakeTransport, FakeTunnel, gateway_raw

ADMIN = auth("admin-token")
WORKER = auth("worker-token")
TARGET = "/v1/targets/builder"

CLIENTS = """
[clients.admin]
token = "admin-token"
admin = true
access = {}

[clients.worker]
token = "worker-token"
access = { builder = { max-jobs = 1 } }
"""
BUILDER = """
[targets.builder] # keep this
transport = "direct"
native_access = true
auto_connect = true
"""
CONFIG = "config-version = 2\n" + CLIENTS + BUILDER
ENVIRONMENTS = """
[targets.builder]
ssh_targets = ["builder"]
client_key = "/unused/key"

[targets.builder.container]
runtime = "docker"
storage-root = "/srv/compute"
image = "ubuntu:24.04"

[targets.builder.bundle]
source = "computemcp-container"

[targets.builder.environments.cpu]
"""


# -- configuration ---------------------------------------------------------
@pytest.fixture
def entry(tmp_path):
    path = tmp_path / "config.toml"
    path.write_text(CONFIG)
    return path


def switch(entry, name, enabled):
    """Write the switch and return the configuration the files now hold."""
    write_target_enabled(load_config(entry), name, enabled)
    return load_config(entry)


@pytest.mark.parametrize("value", ['"false"', "0", "[]"])
def test_enabled_requires_a_boolean(entry, value):
    entry.write_text(CONFIG + f"enabled = {value}\n")
    with pytest.raises(ConfigError, match="enabled"):
        load_config(entry)


def test_switch_changes_one_key_of_the_file(entry):
    entry.chmod(0o640)
    before = load_config(entry)
    assert before.targets["builder"].enabled
    after = switch(entry, "builder", False)
    assert not after.targets["builder"].enabled
    assert after.targets["builder"].auto_connect
    assert after.clients == before.clients
    assert entry.read_text() == CONFIG + "enabled = false\n"
    assert entry.stat().st_mode & 0o777 == 0o640
    assert switch(entry, "builder", True).targets["builder"].enabled
    assert entry.read_text() == CONFIG + "enabled = true\n"


def test_switch_stays_in_the_file_that_declares_the_target(tmp_path, entry):
    included = tmp_path / "builder.toml"
    entry.write_text('include = ["builder.toml"]\nconfig-version = 2\n' + CLIENTS)
    included.write_text(BUILDER)
    original = entry.read_text()
    assert not switch(entry, "builder", False).targets["builder"].enabled
    assert entry.read_text() == original
    assert "enabled = false" in included.read_text()


def test_split_target_needs_the_key_in_one_file(tmp_path, entry):
    other = tmp_path / "other.toml"
    entry.write_text('include = ["other.toml"]\n' + CONFIG)
    other.write_text("[targets.builder]\nnode_info = []\n")
    before = entry.read_text()
    with pytest.raises(ConfigError, match="add 'enabled = true'"):
        switch(entry, "builder", False)
    assert entry.read_text() == before
    other.write_text("[targets.builder]\nnode_info = []\nenabled = true\n")
    assert not switch(entry, "builder", False).targets["builder"].enabled
    assert entry.read_text() == before


def test_target_and_environment_have_separate_switches(tmp_path, entry):
    entry.write_text(
        'include = ["gpu.toml"]\nconfig-version = 2\n' + CLIENTS + ENVIRONMENTS
    )
    gpu = tmp_path / "gpu.toml"
    gpu.write_text('[targets.builder.environments."gpu.dev"]\n')

    def states(config):
        return {name: target.enabled for name, target in config.targets.items()}

    assert states(switch(entry, "builder", False)) == {
        "builder": False, "builder.cpu": True, "builder.gpu.dev": True,
    }
    before = entry.read_text()
    assert states(switch(entry, "builder.gpu.dev", False)) == {
        "builder": False, "builder.cpu": True, "builder.gpu.dev": False,
    }
    assert entry.read_text() == before
    assert "enabled = false" in gpu.read_text()


def test_slurm_environment_recipe_has_no_switch():
    from compute_mcp.config import parse_config

    raw = gateway_raw()
    raw["targets"]["rosi"]["environments"]["development"]["enabled"] = False
    with pytest.raises(ConfigError, match="enabled is a target setting"):
        parse_config(raw)


def test_switch_refuses_files_it_has_not_loaded(entry):
    config = load_config(entry)
    entry.write_text(CONFIG.replace("max-jobs = 1", "max-jobs = 2"))
    changed = entry.read_text()
    with pytest.raises(ConfigError, match="reload and retry"):
        write_target_enabled(config, "builder", False)
    assert entry.read_text() == changed


# -- a direct target -------------------------------------------------------
@pytest.fixture
def gateway(entry, tmp_path, monkeypatch):
    gw = Gateway(load_config(entry), state_root=tmp_path / "state")
    monkeypatch.setattr("compute_mcp.tunnel.probe", AsyncMock(return_value=True))
    monkeypatch.setattr(gw.backend, "connection", AsyncMock(return_value=object()))
    monkeypatch.setattr(gw.backend, "close_connection", AsyncMock())

    async def open_pty(*args):
        return Mock(
            stdout=asyncio.StreamReader(), wait_closed=AsyncMock(), exit_status=None
        )

    monkeypatch.setattr(gw.backend, "create_session", open_pty)
    return gw


@pytest.fixture
async def api(gateway):
    client = await make_client(gateway)
    yield client
    await client.close()


async def post(api, path, headers, json=None, status=200):
    response = await api.post(path, headers=headers, json=json)
    assert response.status == status, (path, await response.text())
    return await response.json()


async def open_session(api, headers=WORKER):
    return (await post(api, "/v1/sessions", headers, {"target": "builder"}))["session_id"]


async def test_suspended_target_refuses_every_operation(api, gateway, entry):
    sid = await open_session(api)
    status = await post(api, f"{TARGET}/disable", ADMIN)
    assert (status["enabled"], status["state"]) == (False, "disconnected")
    assert (await api.get(f"/v1/sessions/{sid}", headers=WORKER)).status == 404
    assert not load_config(entry).targets["builder"].enabled

    # The holder of a grant sees the state and gets one structured refusal.
    listing = await (await api.get("/v1/targets", headers=WORKER)).json()
    row = TargetItem.model_validate(listing["targets"][0])
    assert (row.name, row.enabled) == ("builder", False)
    gateway.backend.connection.reset_mock()
    for method, path, body in (
        ("POST", f"{TARGET}/connect", {}),
        ("POST", f"{TARGET}/open", {}),
        ("POST", f"{TARGET}/refresh", {}),
        ("POST", f"{TARGET}/stop", {}),
        ("POST", f"{TARGET}/preview", {}),
        ("POST", "/v1/exec", {"target": "builder", "command": "true"}),
        ("POST", "/v1/sessions", {"target": "builder"}),
        ("GET", "/v1/files/stat?target=builder&path=/tmp", None),
        ("POST", "/v1/files/mkdir?target=builder", {"path": "/tmp/new"}),
        ("PUT", "/v1/files/upload?target=builder&path=/tmp/new", None),
        ("PUT", "/v1/files/upload-tar?target=builder&path=/tmp/new", None),
    ):
        response = await api.request(method, path, headers=WORKER, json=body)
        error = await response.json()
        assert (response.status, error["code"]) == (409, "target_suspended"), path
        assert "target-enable builder" in error["message"]
    assert "target_suspended" in GATEWAY_ERROR_CODES
    gateway.backend.connection.assert_not_called()


async def test_resume_restores_the_grants_without_dialing(api, gateway, entry):
    await open_session(api)
    grants = gateway.config.clients
    await post(api, f"{TARGET}/disable", ADMIN)
    gateway.backend.connection.reset_mock()
    status = await post(api, f"{TARGET}/enable", ADMIN)
    assert (status["enabled"], status["state"]) == (True, "disconnected")
    assert not status["needs_refresh"]
    gateway.backend.connection.assert_not_called()
    assert gateway.config.clients == grants
    await open_session(api)


async def test_repeating_a_switch_does_not_rewrite_the_file(api, entry):
    await post(api, f"{TARGET}/enable", ADMIN)
    assert entry.read_text() == CONFIG


async def test_suspended_target_is_not_connected_at_startup(entry, monkeypatch):
    gw = Gateway(switch(entry, "builder", False))
    probe = AsyncMock(return_value=True)
    monkeypatch.setattr("compute_mcp.tunnel.probe", probe)
    await gw.start()
    try:
        await asyncio.sleep(0.05)
        probe.assert_not_called()
        assert gw.runtimes["builder"].state == "disconnected"
    finally:
        await gw.stop()


async def test_editing_the_file_and_reloading_suspends_too(api, entry):
    sid = await open_session(api)
    entry.write_text(CONFIG + "enabled = false\n")
    report = (await post(api, "/v1/reload", ADMIN))["report"]
    assert report["changed"] == ["builder"]
    assert (await api.get(f"/v1/sessions/{sid}", headers=WORKER)).status == 404
    await post(api, f"{TARGET}/connect", WORKER, status=409)


async def test_suspending_ends_a_command_on_its_own_connection(
    api, gateway, entry, monkeypatch
):
    entry.write_text(CONFIG + 'connect_mode = "dedicated"\n')
    await post(api, "/v1/reload", ADMIN)
    running, connection = asyncio.Event(), object()

    async def endless(*args, **kwargs):
        running.set()
        await asyncio.Future()

    monkeypatch.setattr(
        gateway.backend, "open_connection", AsyncMock(return_value=connection)
    )
    monkeypatch.setattr(gateway.backend, "run", endless)
    async with asyncio.timeout(5):
        command = asyncio.create_task(
            api.post("/v1/exec", headers=WORKER, json={"target": "builder", "command": "x"})
        )
        await running.wait()
        await post(api, f"{TARGET}/disable", ADMIN)
        with pytest.raises(ServerDisconnectedError):
            await command
    gateway.backend.close_connection.assert_awaited_once_with(connection)


@pytest.mark.parametrize("paused_at", ["stat", "read", "slow client"])
async def test_suspending_ends_a_download_on_its_own_connection(
    api, gateway, entry, monkeypatch, paused_at
):
    entry.write_text(CONFIG + 'connect_mode = "dedicated"\n')
    await post(api, "/v1/reload", ADMIN)
    paused, connection = asyncio.Event(), object()

    async def reach(step):
        if step == paused_at:
            paused.set()
            await asyncio.Future()

    async def stat(path):
        await reach("stat")
        return Mock(permissions=0o100644, size=1 << 40, uid=1, gid=1, mtime=0)

    async def read(size):
        await reach("read")
        # The gateway stops reading when the buffers of a slow client are full.
        asyncio.get_running_loop().call_later(0.2, paused.set)
        return bytes(size)

    remote_file = AsyncMock()
    remote_file.__aenter__.return_value = Mock(read=read)
    sftp = AsyncMock()
    sftp.__aenter__.return_value = Mock(stat=stat, open=Mock(return_value=remote_file))
    monkeypatch.setattr(
        gateway.backend, "open_connection", AsyncMock(return_value=connection)
    )
    monkeypatch.setattr(gateway.backend, "sftp_client", Mock(return_value=sftp))

    async def download():
        query = {"target": "builder", "path": "/big", "encoding": "stream"}
        response = await api.get("/v1/files/read", headers=WORKER, params=query)
        await paused.wait()
        await disabled.wait()
        await response.read()

    disabled = asyncio.Event()
    async with asyncio.timeout(5):
        transfer = asyncio.create_task(download())
        await paused.wait()
        assert gateway.runtimes["builder"].operations
        await post(api, f"{TARGET}/disable", ADMIN)
        gateway.backend.close_connection.assert_awaited_once_with(connection)
        disabled.set()
        with pytest.raises(ClientError):
            await transfer
    assert not gateway.runtimes["builder"].operations


async def test_session_opened_during_the_suspension_is_dropped(
    api, gateway, monkeypatch
):
    opening, resume = asyncio.Event(), asyncio.Event()
    open_pty = gateway.backend.create_session

    async def slow_pty(*args):
        opening.set()
        await resume.wait()
        return await open_pty(*args)

    monkeypatch.setattr(gateway.backend, "create_session", slow_pty)
    async with asyncio.timeout(5):
        pending = asyncio.create_task(
            api.post("/v1/sessions", headers=WORKER, json={"target": "builder"})
        )
        await opening.wait()
        await post(api, f"{TARGET}/disable", ADMIN)
        resume.set()
        assert (await pending).status == 409
    assert not gateway.sessions.list("worker")


# -- who may switch, and concurrent changes --------------------------------
@pytest.mark.parametrize("readable", [True, False])
async def test_host_key_rollback_does_not_resume_the_target(
    api, gateway, entry, readable
):
    before = gateway.config
    await post(api, f"{TARGET}/disable", ADMIN)
    if not readable:
        entry.write_text("[unfinished\n")
    await gateway._restore_host_key_rollback_config("builder", before)
    assert not gateway.config.targets["builder"].enabled


@pytest.mark.parametrize("action", ["enable", "disable"])
@pytest.mark.parametrize(
    "headers,status,code",
    [({}, 401, "unauthorized"), (WORKER, 403, "operation_denied")],
)
async def test_only_an_admin_may_switch(api, entry, action, headers, status, code):
    error = await post(api, f"{TARGET}/{action}", headers, status=status)
    assert error["code"] == code
    assert entry.read_text() == CONFIG


async def test_unknown_target_and_drifted_files_are_refused(api, gateway, entry):
    error = await post(api, "/v1/targets/other/disable", ADMIN, status=404)
    assert error["code"] == "not_found"
    entry.write_text(CONFIG.replace("max-jobs = 1", "max-jobs = 2"))
    error = await post(api, f"{TARGET}/disable", ADMIN, status=400)
    assert "reload and retry" in error["message"]
    assert gateway.config.targets["builder"].enabled


@pytest.mark.parametrize(
    "change", [("admin = true", "admin = false"), ("clients.admin]", "clients.former]")]
)
async def test_admin_role_is_checked_again_after_the_wait(api, gateway, entry, change):
    async with asyncio.timeout(5):
        async with gateway._lock("builder"):
            pending = asyncio.create_task(api.post(f"{TARGET}/disable", headers=ADMIN))
            while not gateway._enrollment_lock.locked():
                await asyncio.sleep(0)
            second = '[clients.second]\ntoken = "second"\nadmin = true\naccess = {}\n'
            entry.write_text(CONFIG.replace(*change) + second)
            await gateway.reload()
        assert (await pending).status == 403
    assert load_config(entry).targets["builder"].enabled


async def test_waiting_reload_does_not_undo_a_suspension(api, gateway, entry):
    """A reload that read the files first must not publish its older state."""
    tester = BUILDER.replace("builder", "tester")
    entry.write_text(CONFIG + tester)
    await gateway.reload()
    entry.write_text(CONFIG + tester + 'user = "me"\n')
    async with asyncio.timeout(5):
        async with gateway._lock("tester"):
            reload = asyncio.create_task(gateway.reload())
            await asyncio.sleep(0)
            entry.write_text(CONFIG + tester)
            await post(api, f"{TARGET}/disable", ADMIN)
        await reload
    assert not gateway.config.targets["builder"].enabled
    await post(api, f"{TARGET}/connect", WORKER, status=409)


async def test_refused_reload_is_reported(api, gateway, monkeypatch):
    monkeypatch.setattr(
        gateway, "apply_config", AsyncMock(side_effect=ConfigError("broken"))
    )
    error = await post(api, f"{TARGET}/disable", ADMIN, status=500)
    assert error["code"] == "apply_failed"
    assert "keeps its old configuration: broken" in error["message"]


# -- a Slurm target --------------------------------------------------------
@pytest.fixture
async def cluster(tmp_path, monkeypatch):
    raw = gateway_raw()
    raw["clients"]["admin"] = {"token": "admin-token", "admin": True, "access": {}}
    entry = tmp_path / "config.toml"
    entry.write_text(tomlkit.dumps(raw))
    transport = FakeTransport()
    gw = Gateway(
        load_config(entry), state_root=tmp_path / "state", slurm_transport=transport
    )
    gw.route_opener = AsyncMock(side_effect=lambda *args: FakeTunnel())
    monkeypatch.setattr(gw, "_start_job_monitor", lambda: None)
    client = await make_client(gw)
    await gw.open_target("rosi")
    yield gw, client, transport
    await client.close()


async def test_suspended_slurm_target_keeps_its_jobs(cluster):
    gw, api, transport = cluster
    owner = auth("tok-alpaka")
    job = await post(api, "/v1/targets/rosi/sbatch", owner, {"queue": "q-v100"})
    url = f"/v1/jobs/{job['job_id']}"
    await post(api, "/v1/targets/rosi/disable", ADMIN)
    assert gw.runtimes["rosi"].tunnel is None

    gw.route_opener.reset_mock()
    selector = {"target": "rosi", "job_id": job["job_id"]}
    for path, body in (
        ("/v1/targets/rosi/open", {}),
        ("/v1/targets/rosi/sbatch", {"queue": "q-v100"}),
        ("/v1/targets/rosi/slurm", {"operation": "partitions"}),
        (f"{url}/cancel", {}),
        (f"{url}/diagnose", {}),
    ):
        error = await post(api, path, owner, body, status=409)
        assert error["code"] == "target_suspended", path
    for query in (selector, {"target": "rosi"}):
        response = await api.get("/v1/files/read", headers=owner, params=query | {"path": "/x"})
        assert (response.status, (await response.json())["code"]) == (409, "target_suspended")
    listed = await api.get("/v1/targets", headers=owner, params={"detail": "minimal"})
    states = {row["name"]: row["state"] for row in (await listed.json())["targets"]}
    assert states["rosi"] == "suspended"
    assert (await api.get("/v1/targets/rosi", headers=owner)).status == 200
    assert (await api.get(url, headers=owner)).status == 200
    assert (await api.get("/v1/jobs", headers=owner, params=selector)).status == 200
    gw.route_opener.assert_not_called()
    assert len(transport.submits) == 1 and not transport.cancel_calls

    await post(api, "/v1/targets/rosi/enable", ADMIN)
    gw.route_opener.assert_not_called()
    await post(api, "/v1/targets/rosi/open", owner)
    await post(api, f"{url}/cancel", owner)
    assert len(transport.cancel_calls) == 1


async def test_suspended_target_serves_no_job_logs(cluster, monkeypatch):
    gw, api, _transport = cluster
    owner = auth("tok-alpaka")
    job = await post(api, "/v1/targets/rosi/sbatch", owner, {"queue": "q-v100"})
    record = gw.job_store.load_record(job["job_id"])
    record.run_mode = "headless"
    monkeypatch.setattr(gw, "_authorized_job", lambda *args, **kwargs: record)
    await post(api, "/v1/targets/rosi/disable", ADMIN)
    response = await api.get(f"/v1/jobs/{job['job_id']}/logs", headers=owner)
    assert (response.status, (await response.json())["code"]) == (409, "target_suspended")


async def test_submission_waiting_during_the_suspension_is_refused(cluster):
    gw, api, transport = cluster
    waiting, resume = asyncio.Event(), asyncio.Event()
    capabilities = transport.capabilities()

    async def slow_capabilities(target=None):
        waiting.set()
        await resume.wait()
        return capabilities

    transport.capabilities = slow_capabilities
    async with asyncio.timeout(10):
        pending = asyncio.create_task(
            api.post(
                "/v1/targets/rosi/sbatch",
                headers=auth("tok-alpaka"),
                json={"queue": "q-v100"},
            )
        )
        await waiting.wait()
        await post(api, "/v1/targets/rosi/disable", ADMIN)
        resume.set()
        response = await pending
    assert "target_suspended" in await response.text()
    assert not transport.submits
