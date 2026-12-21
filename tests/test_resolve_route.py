# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Unit tests for the ``ssh -G`` route resolver in ``compute_mcp.tunnel``.

Everything is hermetic: the ``_ssh_g`` layer (or the subprocess call it wraps)
is stubbed, so no real ``ssh`` binary and no network are used.  Async tests are
bounded by ``asyncio.wait_for`` where a regression could otherwise hang.
"""
from __future__ import annotations

import asyncio
import os

import pytest

from compute_mcp.config import SSHConfig, TargetConfig, TransportConfig
from compute_mcp.tunnel import (
    TunnelError,
    _dial_hop,
    _iter_hops,
    _resolve_route,
    _route_client_keys,
    _split_jump,
    _ssh_g,
)


@pytest.fixture(autouse=True)
def _isolated_ssh_config(monkeypatch, tmp_path):
    """Keep default-config inspection away from real user/system files."""
    monkeypatch.setattr(
        "compute_mcp.tunnel._ssh_config_paths",
        lambda ssh: [str(tmp_path / "missing_ssh_config")],
    )
    monkeypatch.setattr(
        "compute_mcp.tunnel._default_ssh_user",
        lambda: "__test_local_user__",
    )


def _g_output(**fields) -> str:
    """Build a minimal ``ssh -G`` stdout string from key/value pairs."""
    return "\n".join(f"{key} {value}" for key, value in fields.items()) + "\n"


def _route(alias: str, **kw) -> dict:
    base = {
        "alias": alias,
        "hostname": alias,
        "user": None,
        "port": 22,
        "identityfiles": (),
        "jumps": (),
    }
    base.update(kw)
    return base


# ---------------------------------------------------------------------------
# Normal resolution
# ---------------------------------------------------------------------------

async def test_resolve_route_basic_fields(monkeypatch):
    async def fake_ssh_g(alias, ssh):
        assert alias == "hal"
        return _g_output(
            hostname="hal.example.org",
            user="agent",
            port="2200",
            identityfile="~/.ssh/id_ed25519",
        )

    monkeypatch.setattr("compute_mcp.tunnel._ssh_g", fake_ssh_g)
    info = await asyncio.wait_for(
        _resolve_route("hal", SSHConfig()), timeout=5.0
    )
    assert info["alias"] == "hal"
    assert info["hostname"] == "hal.example.org"
    assert info["user"] == "agent"
    assert info["port"] == 2200
    # ``~`` is expanded by the resolver.
    assert info["identityfiles"] == (os.path.expanduser("~/.ssh/id_ed25519"),)
    assert info["jumps"] == ()


async def test_resolve_route_repeated_identityfiles_and_quotes(monkeypatch):
    async def fake_ssh_g(alias, ssh):
        return (
            "hostname hal\n"
            "identityfile \"~/.ssh/id_rsa\"\n"
            "identityfile '/etc/ssh/id_ecdsa'\n"
            "identityfile ~/.ssh/id_rsa\n"
        )

    monkeypatch.setattr("compute_mcp.tunnel._ssh_g", fake_ssh_g)
    info = await _resolve_route("hal", SSHConfig())
    assert info["identityfiles"] == (
        os.path.expanduser("~/.ssh/id_rsa"),
        "/etc/ssh/id_ecdsa",
        os.path.expanduser("~/.ssh/id_rsa"),
    )


# ---------------------------------------------------------------------------
# ProxyJump parsing and recursion
# ---------------------------------------------------------------------------

def test_split_jump_user_host_port_forms():
    assert _split_jump("host") == (None, "host", None)
    assert _split_jump("hop") == (None, "hop", None)
    assert _split_jump("u@host") == ("u", "host", None)
    assert _split_jump("host:2222") == (None, "host", 2222)
    assert _split_jump("u@host:2222") == ("u", "host", 2222)
    assert _split_jump("[2001:db8::1]:2222") == (None, "2001:db8::1", 2222)
    assert _split_jump("[2001:db8::1]") == (None, "2001:db8::1", None)


async def test_proxyjump_chain_order_and_override(monkeypatch):
    """Route -> jump1 -> jump2; resolved client-nearest first, order preserved."""
    outputs = {
        "route": _g_output(
            hostname="route.example",
            user="agent",
            port="22",
            proxyjump="jump1",
        ),
        "jump1": _g_output(
            hostname="jump1.example",
            user="j1",
            port="2200",
            proxyjump="bob@jump2:2222",
        ),
        "jump2": _g_output(hostname="jump2.example", user="j2", port="22"),
    }

    async def fake_ssh_g(alias, ssh):
        return outputs[alias]

    monkeypatch.setattr("compute_mcp.tunnel._ssh_g", fake_ssh_g)
    info = await _resolve_route("route", SSHConfig())
    assert [j["alias"] for j in info["jumps"]] == ["jump1"]
    jump1 = info["jumps"][0]
    assert jump1["hostname"] == "jump1.example"
    assert [j["alias"] for j in jump1["jumps"]] == ["jump2"]
    jump2 = jump1["jumps"][0]
    # The ``bob@jump2:2222`` token overrides the resolved user and port.
    assert jump2["user"] == "bob"
    assert jump2["port"] == 2222


async def test_proxyjump_cycle_is_rejected(monkeypatch):
    outputs = {
        "a": _g_output(hostname="a", proxyjump="b"),
        "b": _g_output(hostname="b", proxyjump="a"),
    }

    async def fake_ssh_g(alias, ssh):
        return outputs[alias]

    monkeypatch.setattr("compute_mcp.tunnel._ssh_g", fake_ssh_g)
    with pytest.raises(TunnelError, match="cycle"):
        await _resolve_route("a", SSHConfig())


# ---------------------------------------------------------------------------
# ProxyCommand rejection
# ---------------------------------------------------------------------------

async def test_proxycommand_is_rejected(monkeypatch):
    async def fake_ssh_g(alias, ssh):
        return _g_output(hostname="hal", proxycommand="nc %h %p")

    monkeypatch.setattr("compute_mcp.tunnel._ssh_g", fake_ssh_g)
    with pytest.raises(TunnelError, match="ProxyCommand"):
        await _resolve_route("hal", SSHConfig())


# ---------------------------------------------------------------------------
# _ssh_g subprocess failure modes
# ---------------------------------------------------------------------------

class _FakeProc:
    def __init__(self, stdout=b"", stderr=b"", returncode=0, hang=False):
        self.stdout = stdout
        self.stderr = stderr
        self.returncode = returncode
        self._hang = hang
        self.killed = False

    async def communicate(self):
        if self._hang:
            await asyncio.sleep(3600)
        return self.stdout, self.stderr

    def kill(self):
        self.killed = True

    async def wait(self):
        return self.returncode


async def test_ssh_g_nonzero_exit_raises(monkeypatch):
    proc = _FakeProc(stderr=b"bad config", returncode=255)

    async def fake_exec(*argv, **kwargs):
        return proc

    monkeypatch.setattr(
        "compute_mcp.tunnel.asyncio.create_subprocess_exec", fake_exec
    )
    with pytest.raises(TunnelError, match="rc=255"):
        await _ssh_g("hal", SSHConfig())


async def test_ssh_g_timeout_raises_and_kills(monkeypatch):
    proc = _FakeProc(hang=True)

    async def fake_exec(*argv, **kwargs):
        return proc

    monkeypatch.setattr(
        "compute_mcp.tunnel.asyncio.create_subprocess_exec", fake_exec
    )
    ssh = SSHConfig(connect_timeout=0.05)
    with pytest.raises(TunnelError, match="timed out"):
        await asyncio.wait_for(_ssh_g("hal", ssh), timeout=5.0)
    assert proc.killed is True


async def test_ssh_g_exec_failure_raises(monkeypatch):
    async def fake_exec(*argv, **kwargs):
        raise OSError("ssh not found")

    monkeypatch.setattr(
        "compute_mcp.tunnel.asyncio.create_subprocess_exec", fake_exec
    )
    with pytest.raises(TunnelError, match="could not run local ssh"):
        await _ssh_g("hal", SSHConfig())


# ---------------------------------------------------------------------------
# _iter_hops ordering
# ---------------------------------------------------------------------------

def test_iter_hops_yields_jumps_first_then_route():
    jump2 = _route("jump2")
    jump1 = _route("jump1", jumps=(jump2,))
    route = _route("route", jumps=(jump1,))
    assert [h["alias"] for h in _iter_hops(route)] == ["jump2", "jump1", "route"]


# ---------------------------------------------------------------------------
# _route_client_keys filtering
# ---------------------------------------------------------------------------

def test_route_client_keys_skips_missing_identities(tmp_path):
    present_a = tmp_path / "id_a"
    present_a.write_text("key-a")
    present_b = tmp_path / "id_b"
    present_b.write_text("key-b")
    missing = tmp_path / "does-not-exist"

    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(kind="tunnel", ssh_targets=("hal",)),
        client_key=str(present_b),
    )
    info = _route(
        "route",
        identityfiles=(str(present_a), str(missing)),
        jumps=(
            _route(
                "jump",
                identityfiles=(str(missing), str(present_b)),
            ),
        ),
    )
    keys = _route_client_keys(target, info)
    # Jump hops come first (dial order), missing inherited defaults skipped,
    # duplicates removed.  The container client_key is never a route key.
    assert keys == [str(present_b), str(present_a)]


def test_route_client_keys_never_returns_the_container_key(tmp_path):
    """client_key authenticates the container hop, not the login node."""
    container_key = tmp_path / "container-key"
    container_key.write_text("key")
    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(kind="tunnel", ssh_targets=("hal",)),
        client_key=str(container_key),
    )
    assert _route_client_keys(target, _route("hal")) == []


@pytest.mark.parametrize("agent_path", [None, "SSH_AUTH_SOCK"])
def test_per_hop_public_identities_require_opt_in(tmp_path, agent_path):
    jump = tmp_path / "jump"
    jump.write_text("jump key")
    route = tmp_path / "route"
    public = tmp_path / "route.pub"
    public.write_text("route public key")
    fallback = str(tmp_path / "container")
    target = TargetConfig(
        name="test", user="tester", client_key=fallback, agent_path=agent_path,
        transport=TransportConfig(kind="tunnel", ssh_targets=("route",)),
    )
    info = _route(
        "route", identityfiles=(str(route),),
        jumps=(_route("jump", identityfiles=(str(jump),)),),
    )
    expected = [str(public)] if agent_path else [str(jump)]
    assert _route_client_keys(target, info) == expected


@pytest.mark.parametrize("agent_path", [None, "SSH_AUTH_SOCK"])
@pytest.mark.parametrize("override", [None, "none"])
async def test_route_agent_settings_require_opt_in(monkeypatch, agent_path, override):
    async def capture(**kwargs):
        return kwargs

    monkeypatch.setattr("compute_mcp.tunnel.dial_route", capture)
    result = await _dial_hop(
        _route("route", agent_path=override, identities_only=True),
        tunnel=None, client_keys=[], prompter=None, pin=None, ssh=SSHConfig(),
        name="test", fallback_user="tester", agent_path=agent_path,
    )
    assert result["agent_path"] == ((override or agent_path) if agent_path else None)


@pytest.mark.parametrize(
    ("value", "expected"),
    [("false", False), ("no", False), ("true", True), (None, True)],
)
async def test_resolve_route_reads_pubkey_authentication(monkeypatch, value, expected):
    fields = {"hostname": "login.example"}
    if value is not None:
        fields["pubkeyauthentication"] = value

    async def fake_g(alias, ssh):
        return _g_output(**fields)

    monkeypatch.setattr("compute_mcp.tunnel._ssh_g", fake_g)
    info = await _resolve_route("route", SSHConfig())
    assert info["pubkey"] is expected


async def _dial_route_hop(monkeypatch, info, *, client_keys, agent_path):
    """Dial one hop through the real route path and capture asyncssh.connect."""
    import asyncssh
    from contextlib import asynccontextmanager

    class FakeAgent:
        async def get_keys(self):
            return [asyncssh.generate_private_key("ssh-ed25519")]

    @asynccontextmanager
    async def fake_agent(path):
        yield FakeAgent()

    seen = {}

    async def fake_connect(host, **kwargs):
        seen.update(kwargs)
        return "connection"

    monkeypatch.setenv("SSH_AUTH_SOCK", "/nonexistent/agent.sock")
    monkeypatch.setattr(asyncssh, "connect_agent", fake_agent)
    monkeypatch.setattr(asyncssh, "connect", fake_connect)
    result = await _dial_hop(
        info, tunnel=None, client_keys=client_keys, prompter=None, pin=None,
        ssh=SSHConfig(), name="test", fallback_user="tester", agent_path=agent_path,
    )
    assert result == "connection"
    return seen


async def test_legacy_route_hop_never_forwards_the_agent(monkeypatch, tmp_path):
    # asyncssh would take ForwardAgent from ~/.ssh/config when not told.
    key = tmp_path / "route"
    key.write_text("key")
    seen = await _dial_route_hop(
        monkeypatch, _route("route", identityfiles=(str(key),)),
        client_keys=[str(key)], agent_path=None,
    )
    assert seen["client_keys"] == [str(key)]
    assert seen["agent_forwarding"] is False


@pytest.mark.parametrize("agent_path", [None, "SSH_AUTH_SOCK"])
async def test_route_hop_without_pubkey_offers_no_key(monkeypatch, tmp_path, agent_path):
    key = tmp_path / "route"
    key.write_text("key")
    seen = await _dial_route_hop(
        monkeypatch, _route("route", identityfiles=(str(key),), pubkey=False),
        client_keys=[str(key)], agent_path=agent_path,
    )
    # client_keys=None makes asyncssh skip key files and the agent alike.
    assert seen["client_keys"] is None
    assert seen["agent_forwarding"] is False
