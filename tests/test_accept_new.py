# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
# SPDX-License-Identifier: ISC
"""Persistent accept-new policy against real, isolated loopback SSH servers."""

import asyncio
from unittest.mock import AsyncMock

import asyncssh
import pytest
from compute_mcp.config import ConfigError, load_config, pin_host_key
from compute_mcp.gateway import Gateway
from compute_mcp.ssh_backend import HostKeyError, SSHError
from test_host_keys import LOCALHOST, RouteServer


def first_contact(tmp_path, port, *, included=False, policy="accept-new", extra=""):
    """Keep unrelated settings and a comment next to the opt-in."""
    root = tmp_path / "config.toml"
    source = tmp_path / "system.toml" if included else root
    header = (
        'config-version = 2\n\n'
        '[clients.local]\ntoken = "test-token"\n'
        'access = { "test" = {}, "other" = {} }\n'
    )
    if included:
        root.write_text(f'include = ["{source.name}"]\n{header}')
    source.write_text(
        ("" if included else header)
        + f'''[targets.test]
remote_host = "{LOCALHOST}"
remote_port = {port}
host_key_algorithms = ["ssh-ed25519"]
host_key_check = "{policy}" # retain comment
native_access = true
{extra}
[targets.other]
host_key_check = "off"
native_access = true
'''
    )
    source.chmod(0o600)
    return root, source


@pytest.mark.parametrize("included", [False, True])
async def test_replacement_requires_explicit_pin_removal(tmp_path, monkeypatch, included):
    """Concurrent dials enroll once. A new key requires dropping the pin and reloading."""
    key = asyncssh.generate_private_key("ssh-ed25519")
    probe = AsyncMock(wraps=asyncssh.get_server_host_key)
    monkeypatch.setattr(asyncssh, "get_server_host_key", probe)
    async with asyncssh.listen(
        LOCALHOST, 0, server_factory=RouteServer, server_host_keys=[key],
    ) as server:
        port = server.get_port()
        root, source = first_contact(tmp_path, port, included=included)
        before = root.read_bytes()
        gateway = Gateway(load_config(root))
        shared, dedicated = await asyncio.gather(
            gateway._open_container_conn("test"),
            gateway._open_container_conn("test", force_dedicated=True),
        )
        await gateway.backend.close_connection(dedicated[1])
        await gateway.backend.close_all()
        assert shared[0] == dedicated[0] == load_config(root).targets["test"]
        assert shared[0].host_key_sha256 == key.get_fingerprint()
        assert shared[0].host_key_check == "accept-new"
        assert not shared[0].needs_host_key
        assert gateway.config.raw == load_config(root).raw
        assert 'host_key_check = "accept-new" # retain comment' in source.read_text()
        assert source.stat().st_mode & 0o777 == 0o600
        assert load_config(root).targets["other"].host_key_check == "off"
        if included:
            assert root.read_bytes() == before

    persisted = source.read_bytes()
    replacement = asyncssh.generate_private_key("ssh-ed25519")
    async with asyncssh.listen(
        LOCALHOST, port, server_factory=RouteServer, server_host_keys=[replacement],
    ):
        for instance in (gateway, Gateway(load_config(root))):
            with pytest.raises(SSHError, match="Host key is not trusted"):
                await instance._open_container_conn("test")
        assert source.read_bytes() == persisted
        probe.assert_awaited_once()

        source.write_bytes(b"".join(
            line for line in persisted.splitlines(keepends=True)
            if not line.startswith(b"host_key_sha256")
        ))
        await gateway.reload()
        renewed, _ = await gateway._open_container_conn("test")
        await gateway.backend.close_all()
        assert renewed == load_config(root).targets["test"]
        assert renewed.host_key_sha256 == replacement.get_fingerprint()
        assert renewed.host_key_check == "accept-new"
        assert probe.await_count == 2


async def test_unchanged_reload_after_first_contact_pin_preserves_live_state(tmp_path):
    """A byte-for-byte unchanged reload after the first pin is a no-op."""
    key = asyncssh.generate_private_key("ssh-ed25519")
    async with asyncssh.listen(
        LOCALHOST, 0, server_factory=RouteServer, server_host_keys=[key],
    ) as server:
        root, _ = first_contact(tmp_path, server.get_port())
        gateway = Gateway(load_config(root))
        try:
            target, _conn = await gateway._open_container_conn("test")
            pinned = load_config(root).targets["test"]
            assert target == pinned
            assert pinned.host_key_sha256 == key.get_fingerprint()
            runtime = gateway.runtimes["test"]
            live_tunnel = runtime.tunnel
            assert live_tunnel is not None
            assert gateway.backend.has_connection("test")
            report = await gateway.reload()
            assert report["changed"] == []
            assert sorted(report["unchanged"]) == ["other", "test"]
            assert runtime.applied_target == pinned
            assert runtime.state == "connected"
            assert runtime.tunnel is live_tunnel
            assert gateway._tunnel_matches_target(live_tunnel, pinned)
            assert gateway.backend.has_connection("test")
            assert gateway.policy_snapshot.config is gateway.config
        finally:
            await gateway.backend.close_all()
            await gateway.stop()


@pytest.mark.parametrize("invalid", ["", "not-a-fingerprint"])
def test_invalid_pin_is_not_an_enrollment_request(tmp_path, invalid):
    path, _ = first_contact(tmp_path, 22, extra=f'host_key_sha256 = "{invalid}"')
    with pytest.raises(ConfigError, match="host_key_sha256"):
        load_config(path)


@pytest.mark.parametrize("policy", ["accept-new", "off"])
async def test_existing_pin_always_wins(tmp_path, policy):
    key = asyncssh.generate_private_key("ssh-ed25519")
    other = asyncssh.generate_private_key("ssh-ed25519")
    async with asyncssh.listen(
        LOCALHOST, 0, server_factory=RouteServer, server_host_keys=[other],
    ) as server:
        path, _ = first_contact(
            tmp_path, server.get_port(), policy=policy,
            extra=f'host_key_sha256 = "{key.get_fingerprint()}"',
        )
        before = path.read_bytes()
        with pytest.raises(SSHError, match="Host key is not trusted"):
            await Gateway(load_config(path))._open_container_conn("test")
        assert path.read_bytes() == before


async def test_tunnel_pins_the_container_not_the_route(tmp_path, monkeypatch):
    route_key, inner_key = (asyncssh.generate_private_key("ssh-ed25519") for _ in range(2))
    async with (
        asyncssh.listen(LOCALHOST, 0, server_factory=RouteServer, server_host_keys=[route_key]) as route,
        asyncssh.listen(LOCALHOST, 0, server_factory=RouteServer, server_host_keys=[inner_key]) as inner,
    ):
        monkeypatch.setattr("compute_mcp.tunnel._ssh_g", AsyncMock(
            return_value=f"hostname {LOCALHOST}\nport {route.get_port()}\nuser tester"
        ))
        path, _ = first_contact(
            tmp_path, inner.get_port(),
            extra=f'ssh_targets = ["login"]\nroute_host_key_sha256 = "{route_key.get_fingerprint()}"',
        )
        gateway = Gateway(load_config(path))
        try:
            await gateway._open_container_conn("test")
            saved = load_config(path).targets["test"]
            assert saved.route_host_key_sha256 == route_key.get_fingerprint()
            assert saved.host_key_sha256 == inner_key.get_fingerprint()
        finally:
            await gateway.backend.close_all()
            if tunnel := gateway.runtimes["test"].tunnel:
                await tunnel.stop()


async def test_fails_closed_on_write_error(tmp_path, monkeypatch):
    def refuse(*args, **kwargs):
        raise PermissionError("read only")

    monkeypatch.setattr("compute_mcp.config._atomic_write", refuse)
    key = asyncssh.generate_private_key("ssh-ed25519")
    async with asyncssh.listen(
        LOCALHOST, 0, server_factory=RouteServer, server_host_keys=[key],
    ) as server:
        path, _ = first_contact(tmp_path, server.get_port())
        gateway = Gateway(load_config(path))
        with pytest.raises(HostKeyError, match="read only"):
            await gateway._open_container_conn("test")
        assert not gateway.backend.known_targets()
        assert gateway.config.targets["test"].needs_host_key
        assert load_config(path).targets["test"].needs_host_key


def test_refuses_stale_config(tmp_path):
    path, source = first_contact(tmp_path, 22, included=True)
    config = load_config(path)
    source.write_text(source.read_text().replace("accept-new", "on"))
    changed = source.read_bytes()
    with pytest.raises(ConfigError, match="configuration changed"):
        pin_host_key(config, config.targets["test"], "SHA256:temporary")
    assert source.read_bytes() == changed


def test_known_hosts_remains_authoritative(tmp_path):
    path, _ = first_contact(tmp_path, 22, extra='known_hosts = "trusted-hosts"')
    assert not load_config(path).targets["test"].needs_host_key

def test_pin_host_key_waits_for_shared_entry_config_lock(tmp_path):
    import fcntl
    import threading

    path, source = first_contact(tmp_path, 22, included=True)
    config = load_config(path)
    lock_path = path.with_name(path.name + ".lock")
    done = threading.Event()
    results = []
    errors = []

    def writer():
        try:
            results.append(
                pin_host_key(
                    config,
                    config.targets["test"],
                    "SHA256:" + "A" * 43,
                )
            )
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)
        finally:
            done.set()

    handle = open(lock_path, "a+")
    try:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        thread = threading.Thread(target=writer)
        thread.start()
        assert not done.wait(0.3)
        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
        assert done.wait(5)
        thread.join(5)
    finally:
        handle.close()
    assert not errors, errors
    assert results[0].targets["test"].host_key_sha256 == "SHA256:" + "A" * 43
    reloaded = load_config(path)
    assert reloaded.targets["test"].host_key_sha256 == "SHA256:" + "A" * 43
    assert lock_path.exists()
    assert source.exists()
