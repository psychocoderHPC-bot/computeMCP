# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
import asyncio
import dataclasses
import os
import shlex
import socket

import pytest

from compute_mcp.config import (
    BundleConfig,
    ConfigError,
    ContainerConfig,
    SSHConfig,
    TargetConfig,
    TransportConfig,
    parse_config,
)
from compute_mcp.ssh_backend import SSHError, make_factor_prompter
from compute_mcp.tunnel import (
    JobRouteTunnel,
    TunnelError,
    TunnelManager,
    allocate_loopback_port,
    mux_helper_argv,
    probe,
    slurm_ops_helper_argv,
)


class _FakeRunResult:
    def __init__(self, exit_status, stdout, stderr):
        self.exit_status = exit_status
        self.stdout = stdout
        self.stderr = stderr


class _FakeConn:
    """Minimal asyncssh-connection stand-in for unit tests."""

    def __init__(self, addr):
        self._addr = addr
        self._closed = False
        self.forwarded = []

    def is_closed(self):
        return self._closed

    def close(self):
        self._closed = True

    async def wait_closed(self):
        return None

    async def forward_local_port(self, host, port, dest_host, dest_port):
        self.forwarded.append((host, port, dest_host, dest_port))
        return object()

    async def run(self, command, **kwargs):
        return _FakeRunResult(0, b"", b"")


def _g_output(**fields) -> str:
    """Build a minimal ``ssh -G`` stdout string from key/value pairs."""
    return "\n".join(f"{key} {value}" for key, value in fields.items()) + "\n"


def make_target(name, ssh_targets, host_key="SHA256:abcdefghijklmnopqrstuvwxyz0123456789"):
    return TargetConfig(
        name=name,
        user="agent",
        transport=TransportConfig(kind="tunnel", ssh_targets=tuple(ssh_targets)),
        client_key="/tmp/key",
        host_key_sha256=host_key,
    )


def _free_port_block(width):
    """Return the base of ``width`` currently free consecutive loopback ports."""
    for _ in range(200):
        with socket.socket() as probe_sock:
            probe_sock.bind(("127.0.0.1", 0))
            base = probe_sock.getsockname()[1]
        if base + width - 1 > 65535:
            continue
        held = []
        try:
            for port in range(base, base + width):
                sock = socket.socket()
                sock.bind(("127.0.0.1", port))
                held.append(sock)
        except OSError:
            continue
        finally:
            for sock in held:
                sock.close()
        return base
    raise RuntimeError("no free loopback port block available")


async def test_resolve_route_preserves_expanded_identity_agent_percent(monkeypatch):
    """ssh -G already expanded IdentityAgent; literal percent must stay intact."""
    from compute_mcp.ssh_auth import agent_socket
    from compute_mcp.tunnel import _resolve_route

    expanded = (
        "/run/agents/dev-1000-/home/dev-login.example.org-alice-2222-"
        "login-%h.sock"
    )

    async def fake_ssh_g(alias, ssh):
        return "\n".join(
            [
                "hostname login.example.org",
                "user alice",
                "port 2222",
                f"identityagent {expanded}",
            ]
        )

    monkeypatch.setattr("compute_mcp.tunnel._ssh_g", fake_ssh_g)
    info = await _resolve_route("login", SSHConfig())
    assert info["agent_path"] == expanded
    assert agent_socket(info["agent_path"]) == expanded


async def test_resolve_route_proxyjump_identity_agent_uses_jump_context(monkeypatch):
    """ProxyJump -l/-p overrides reach ssh -G for %r/%p expansion."""
    from compute_mcp.tunnel import _resolve_route

    calls = []

    async def fake_ssh_g(alias, ssh, *, user=None, port=None):
        calls.append((alias, user, port))
        if alias == "route":
            return "\n".join(
                [
                    "hostname route.example",
                    "user alice",
                    "port 22",
                    "proxyjump bob@jump:2200",
                ]
            )
        expanded = f"/run/agents/{user}-{port}.sock"
        return "\n".join(
            [
                "hostname jump.example",
                f"user {user}",
                f"port {port}",
                f"identityagent {expanded}",
            ]
        )

    monkeypatch.setattr("compute_mcp.tunnel._ssh_g", fake_ssh_g)
    info = await _resolve_route("route", SSHConfig())
    jump = info["jumps"][0]
    assert ("jump", "bob", 2200) in calls
    assert jump["user"] == "bob"
    assert jump["port"] == 2200
    assert jump["agent_path"] == "/run/agents/bob-2200.sock"


async def test_ssh_g_passes_jump_user_and_port_overrides(monkeypatch):
    """The ssh -G argv carries -l/-p so OpenSSH expands tokens with jump context."""
    from compute_mcp.tunnel import _ssh_g

    seen = {}

    class _Proc:
        returncode = 0
        stdout = b"hostname jump.example\n"
        stderr = b""

        async def communicate(self):
            return self.stdout, self.stderr

    async def fake_exec(*argv, **kwargs):
        seen["argv"] = list(argv)
        return _Proc()

    monkeypatch.setattr("compute_mcp.tunnel.asyncio.create_subprocess_exec", fake_exec)
    await _ssh_g("jump", SSHConfig(), user="bob", port=2200)
    argv = seen["argv"]
    assert argv[argv.index("-l") + 1] == "bob"
    assert argv[argv.index("-p") + 1] == "2200"
    assert argv[-2:] == ["-G", "jump"]


async def test_resolve_route_default_os_user_defers_to_target_fallback(
    tmp_path, monkeypatch
):
    """An implicit ``ssh -G`` user must fall back to the configured target user."""
    from compute_mcp import tunnel as tunnel_module

    config = tmp_path / "ssh_config"
    config.write_text("Host login\n  HostName login.example\n")
    ssh = SSHConfig(config=str(config))

    async def fake_ssh_g(alias, ssh):
        return _g_output(hostname="login.example", user="gateway", port="22")

    seen = {}

    async def fake_dial_route(**kwargs):
        seen.update(kwargs)
        return object()

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    monkeypatch.setattr(tunnel_module, "_default_ssh_user", lambda: "gateway")
    monkeypatch.setattr(tunnel_module, "dial_route", fake_dial_route)

    info = await tunnel_module._resolve_route("login", ssh)
    assert info["user"] is None
    await tunnel_module._dial_hop(
        info,
        tunnel=None,
        client_keys=[],
        prompter=None,
        pin=None,
        ssh=ssh,
        name="login",
        fallback_user="alice",
    )
    assert seen["username"] == "alice"


async def test_resolve_route_host_patterns_are_case_insensitive(
    tmp_path, monkeypatch
):
    from compute_mcp import tunnel as tunnel_module

    config = tmp_path / "ssh_config"
    config.write_text(
        "Host LOGIN\n"
        "  HostName login.example\n"
        "  IdentityAgent SSH_AUTH_SOCK\n"
    )
    ssh = SSHConfig(config=str(config))

    async def fake_ssh_g(alias, ssh):
        return _g_output(
            hostname="login.example",
            user="gateway",
            port="22",
            identityagent="SSH_AUTH_SOCK",
        )

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    info = await tunnel_module._resolve_route("login", ssh)
    assert info["agent_path"] == "SSH_AUTH_SOCK"


async def test_resolve_route_match_user_tracks_earlier_user_directive(
    tmp_path, monkeypatch
):
    from compute_mcp import tunnel as tunnel_module

    config = tmp_path / "ssh_config"
    config.write_text(
        "Host login\n"
        "  HostName login.example\n"
        "  User bob\n"
        "Match user bob\n"
        "  IdentityAgent SSH_AUTH_SOCK\n"
    )
    ssh = SSHConfig(config=str(config))

    async def fake_ssh_g(alias, ssh):
        return _g_output(
            hostname="login.example",
            user="bob",
            port="22",
            identityagent="SSH_AUTH_SOCK",
        )

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    info = await tunnel_module._resolve_route("login", ssh)
    assert info["user"] == "bob"
    assert info["agent_path"] == "SSH_AUTH_SOCK"


async def test_resolve_route_match_exec_identity_agent_default_is_not_explicit(
    tmp_path, monkeypatch
):
    """A conditional explicit default must not override the target agent."""
    from compute_mcp import tunnel as tunnel_module

    config = tmp_path / "ssh_config"
    config.write_text(
        'Match exec "false"\n'
        "  IdentityAgent SSH_AUTH_SOCK\n"
    )
    ssh = SSHConfig(config=str(config))

    async def fake_ssh_g(alias, ssh):
        return _g_output(
            hostname="login.example",
            user="gateway",
            port="22",
            identityagent="SSH_AUTH_SOCK",
        )

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    info = await tunnel_module._resolve_route("login", ssh)
    assert info["agent_path"] is None


async def test_resolve_route_relative_include_uses_config_directory(
    tmp_path, monkeypatch
):
    from compute_mcp import tunnel as tunnel_module

    config_dir = tmp_path / "config"
    include_dir = config_dir / "included"
    include_dir.mkdir(parents=True)
    (include_dir / "10-login.conf").write_text(
        "Host login\n"
        "  HostName login.example\n"
        "  IdentityAgent SSH_AUTH_SOCK\n"
    )
    config = config_dir / "ssh_config"
    config.write_text("Include included/*.conf\n")
    ssh = SSHConfig(config=str(config))

    async def fake_ssh_g(alias, ssh):
        return _g_output(
            hostname="login.example",
            user="gateway",
            port="22",
            identityagent="SSH_AUTH_SOCK",
        )

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    info = await tunnel_module._resolve_route("login", ssh)
    assert info["agent_path"] == "SSH_AUTH_SOCK"


async def test_resolve_route_explicit_alias_user_wins_over_fallback(
    tmp_path, monkeypatch
):
    from compute_mcp import tunnel as tunnel_module

    config = tmp_path / "ssh_config"
    config.write_text(
        "Host login\n  HostName login.example\n  User bob\n"
    )
    ssh = SSHConfig(config=str(config))

    async def fake_ssh_g(alias, ssh):
        return _g_output(hostname="login.example", user="bob", port="22")

    seen = {}

    async def fake_dial_route(**kwargs):
        seen.update(kwargs)
        return object()

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    monkeypatch.setattr(tunnel_module, "_default_ssh_user", lambda: "gateway")
    monkeypatch.setattr(tunnel_module, "dial_route", fake_dial_route)

    info = await tunnel_module._resolve_route("login", ssh)
    assert info["user"] == "bob"
    await tunnel_module._dial_hop(
        info,
        tunnel=None,
        client_keys=[],
        prompter=None,
        pin=None,
        ssh=ssh,
        name="login",
        fallback_user="alice",
    )
    assert seen["username"] == "bob"


async def test_resolve_route_implicit_user_with_config_uses_fallback(
    tmp_path, monkeypatch
):
    from compute_mcp import tunnel as tunnel_module

    config = tmp_path / "ssh_config"
    config.write_text("Host login\n  HostName login.example\n")

    async def fake_ssh_g(alias, ssh):
        return _g_output(hostname="login.example", user="gateway")

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    monkeypatch.setattr(tunnel_module, "_default_ssh_user", lambda: "gateway")
    info = await tunnel_module._resolve_route(
        "login", SSHConfig(config=str(config))
    )
    assert info["user"] is None


async def test_resolve_route_explicit_local_user_is_preserved(
    tmp_path, monkeypatch
):
    from compute_mcp import tunnel as tunnel_module

    config = tmp_path / "ssh_config"
    config.write_text(
        "Host login\n  HostName login.example\n  User gateway\n"
    )

    async def fake_ssh_g(alias, ssh):
        return _g_output(hostname="login.example", user="gateway", port="22")

    seen = {}

    async def fake_dial_route(**kwargs):
        seen.update(kwargs)
        return object()

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    monkeypatch.setattr(tunnel_module, "_default_ssh_user", lambda: "gateway")
    monkeypatch.setattr(tunnel_module, "dial_route", fake_dial_route)
    info = await tunnel_module._resolve_route(
        "login", SSHConfig(config=str(config))
    )
    assert info["user"] == "gateway"
    await tunnel_module._dial_hop(
        info,
        tunnel=None,
        client_keys=[],
        prompter=None,
        pin=None,
        ssh=SSHConfig(config=str(config)),
        name="login",
        fallback_user="alice",
    )
    assert seen["username"] == "gateway"


async def test_resolve_route_implicit_identity_agent_defers_to_target(
    tmp_path, monkeypatch
):
    """Stock ``ssh -G`` emits ``identityagent SSH_AUTH_SOCK`` without config."""
    from compute_mcp import tunnel as tunnel_module

    config = tmp_path / "ssh_config"
    config.write_text("Host login\n  HostName login.example\n")
    ssh = SSHConfig(config=str(config))

    async def fake_ssh_g(alias, ssh):
        return _g_output(
            hostname="login.example",
            user="gateway",
            port="22",
            identityagent="SSH_AUTH_SOCK",
        )

    seen = {}

    async def fake_dial_route(**kwargs):
        seen.update(kwargs)
        return object()

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    monkeypatch.setattr(tunnel_module, "dial_route", fake_dial_route)
    info = await tunnel_module._resolve_route("login", ssh)
    assert info["agent_path"] is None
    await tunnel_module._dial_hop(
        info,
        tunnel=None,
        client_keys=[],
        prompter=None,
        pin=None,
        ssh=ssh,
        name="login",
        fallback_user="alice",
        agent_path="none",
    )
    assert seen["agent_path"] == "none"


async def test_resolve_route_explicit_identity_agent_wins_over_target(
    tmp_path, monkeypatch
):
    """An explicit alias ``IdentityAgent SSH_AUTH_SOCK`` must be preserved."""
    from compute_mcp import tunnel as tunnel_module

    config = tmp_path / "ssh_config"
    config.write_text(
        "Host login\n"
        "  HostName login.example\n"
        "  IdentityAgent SSH_AUTH_SOCK\n"
    )
    ssh = SSHConfig(config=str(config))

    async def fake_ssh_g(alias, ssh):
        return _g_output(
            hostname="login.example",
            user="gateway",
            port="22",
            identityagent="SSH_AUTH_SOCK",
        )

    seen = {}

    async def fake_dial_route(**kwargs):
        seen.update(kwargs)
        return object()

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    monkeypatch.setattr(tunnel_module, "dial_route", fake_dial_route)
    info = await tunnel_module._resolve_route("login", ssh)
    assert info["agent_path"] == "SSH_AUTH_SOCK"
    await tunnel_module._dial_hop(
        info,
        tunnel=None,
        client_keys=[],
        prompter=None,
        pin=None,
        ssh=ssh,
        name="login",
        fallback_user="alice",
        agent_path="none",
    )
    assert seen["agent_path"] == "SSH_AUTH_SOCK"


async def test_resolve_route_explicit_identity_agent_none_is_preserved(
    tmp_path, monkeypatch
):
    from compute_mcp import tunnel as tunnel_module

    config = tmp_path / "ssh_config"
    config.write_text(
        "Host login\n"
        "  HostName login.example\n"
        "  IdentityAgent none\n"
    )
    ssh = SSHConfig(config=str(config))

    async def fake_ssh_g(alias, ssh):
        return _g_output(
            hostname="login.example",
            user="gateway",
            port="22",
            identityagent="none",
        )

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    info = await tunnel_module._resolve_route("login", ssh)
    assert info["agent_path"] == "none"


async def test_proxy_jump_explicit_local_user_is_preserved(
    tmp_path, monkeypatch
):
    from compute_mcp import tunnel as tunnel_module

    config = tmp_path / "ssh_config"
    config.write_text(
        "Host route\n"
        "  HostName route.example\n"
        "  ProxyJump h1\n"
        "Host h1\n"
        "  HostName h1.example\n"
        "  User gateway\n"
        "  Port 2222\n"
    )

    async def fake_ssh_g(alias, ssh):
        if alias == "route":
            return _g_output(
                hostname="route.example", user="gateway", proxyjump="h1"
            )
        return _g_output(hostname="h1.example", user="gateway", port="2222")

    seen = {}

    async def fake_dial_route(**kwargs):
        seen.update(kwargs)
        return object()

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    monkeypatch.setattr(tunnel_module, "_default_ssh_user", lambda: "gateway")
    monkeypatch.setattr(tunnel_module, "dial_route", fake_dial_route)
    ssh = SSHConfig(config=str(config))
    info = await tunnel_module._resolve_route("route", ssh)
    assert info["user"] is None
    jump = info["jumps"][0]
    assert jump["user"] == "gateway"
    assert jump["port"] == 2222
    await tunnel_module._dial_hop(
        jump,
        tunnel=None,
        client_keys=[],
        prompter=None,
        pin=None,
        ssh=ssh,
        name="route",
        fallback_user="alice",
    )
    assert seen["username"] == "gateway"


async def test_resolve_route_match_user_with_inline_comment(
    tmp_path, monkeypatch
):
    """An inline comment on ``Match`` must not hide an explicit ``User``."""
    from compute_mcp import tunnel as tunnel_module

    config = tmp_path / "ssh_config"
    config.write_text(
        "Match user gateway # local account\n"
        "  User alice # explicit override\n"
    )

    async def fake_ssh_g(alias, ssh):
        return _g_output(hostname="login.example", user="alice", port="22")

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    monkeypatch.setattr(tunnel_module, "_default_ssh_user", lambda: "gateway")
    info = await tunnel_module._resolve_route(
        "login", SSHConfig(config=str(config))
    )
    assert info["user"] == "alice"


def test_default_ssh_user_ignores_environment(monkeypatch):
    """OpenSSH uses the passwd entry, not ``USER``/``LOGNAME``."""
    import pwd as pwd_module

    from compute_mcp.tunnel import _default_ssh_user

    expected = pwd_module.getpwuid(os.geteuid()).pw_name
    monkeypatch.setenv("USER", "not-the-local-user")
    monkeypatch.setenv("LOGNAME", "also-not-the-local-user")
    assert _default_ssh_user() == expected


async def test_resolve_route_gateway_user_with_altered_env_uses_fallback(
    tmp_path, monkeypatch
):
    """Environment overrides must not make the implicit user look explicit."""
    import pwd as pwd_module

    from compute_mcp import tunnel as tunnel_module

    local_user = pwd_module.getpwuid(os.geteuid()).pw_name
    config = tmp_path / "ssh_config"
    config.write_text("Host login\n  HostName login.example\n")
    monkeypatch.setenv("USER", "not-the-local-user")
    monkeypatch.setenv("LOGNAME", "also-not-the-local-user")

    async def fake_ssh_g(alias, ssh):
        return _g_output(hostname="login.example", user=local_user, port="22")

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    info = await tunnel_module._resolve_route(
        "login", SSHConfig(config=str(config))
    )
    assert info["user"] is None


async def test_resolve_route_match_user_uses_initial_local_account(
    tmp_path, monkeypatch
):
    from compute_mcp import tunnel as tunnel_module

    config = tmp_path / "ssh_config"
    config.write_text(
        "Match user gateway\n"
        "  User alice\n"
    )

    async def fake_ssh_g(alias, ssh):
        return _g_output(hostname="login.example", user="alice", port="22")

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    monkeypatch.setattr(tunnel_module, "_default_ssh_user", lambda: "gateway")
    info = await tunnel_module._resolve_route(
        "login", SSHConfig(config=str(config))
    )
    assert info["user"] == "alice"


@pytest.mark.parametrize(
    ("criteria", "expected"),
    [
        ("Match localuser gateway", "alice"),
        ("Match localuser GATEWAY", None),
        ("Match user gateway", "alice"),
        ("Match user GATEWAY", None),
    ],
)
async def test_resolve_route_match_user_and_localuser_are_case_sensitive(
    tmp_path, monkeypatch, criteria, expected
):
    from compute_mcp import tunnel as tunnel_module

    config = tmp_path / "ssh_config"
    config.write_text(f"{criteria}\n  User alice\n")

    async def fake_ssh_g(alias, ssh):
        user = "alice" if expected else "gateway"
        return _g_output(hostname="login.example", user=user, port="22")

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    monkeypatch.setattr(tunnel_module, "_default_ssh_user", lambda: "gateway")
    info = await tunnel_module._resolve_route(
        "login", SSHConfig(config=str(config))
    )
    assert info["user"] == expected


async def test_resolve_route_include_and_wildcard_user_directive(
    tmp_path, monkeypatch
):
    from compute_mcp import tunnel as tunnel_module

    include_dir = tmp_path / "included"
    include_dir.mkdir()
    (include_dir / "10-login.conf").write_text(
        "Host *.example.com !bad.example.com\n"
        "  User gateway\n"
    )
    config = tmp_path / "ssh_config"
    config.write_text(f"Include {include_dir}/*.conf\n")

    async def fake_ssh_g(alias, ssh):
        return _g_output(hostname=f"{alias}.example", user="gateway")

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    monkeypatch.setattr(tunnel_module, "_default_ssh_user", lambda: "gateway")
    ssh = SSHConfig(config=str(config))
    good = await tunnel_module._resolve_route("login.example.com", ssh)
    bad = await tunnel_module._resolve_route("bad.example.com", ssh)
    assert good["user"] == "gateway"
    assert bad["user"] is None


@pytest.mark.parametrize("directive", ["Match exec true", "Match exec false"])
async def test_resolve_route_match_exec_preserves_explicit_user(
    tmp_path, monkeypatch, directive
):
    """Match exec is conservatively active: never re-run it or clear User."""
    from compute_mcp import tunnel as tunnel_module

    config = tmp_path / "ssh_config"
    config.write_text(f"{directive}\n  User gateway\n")

    async def fake_ssh_g(alias, ssh):
        return _g_output(hostname="login.example", user="gateway")

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    monkeypatch.setattr(tunnel_module, "_default_ssh_user", lambda: "gateway")
    info = await tunnel_module._resolve_route(
        "login", SSHConfig(config=str(config))
    )
    assert info["user"] == "gateway"


@pytest.mark.parametrize(
    ("config_text", "resolved_user", "expected_user", "dialed_user"),
    [
        pytest.param(
            'Match exec "false"\n  User bob\n',
            "gateway",
            None,
            "alice",
            id="exec-uncertain-different-user-uses-fallback",
        ),
        pytest.param(
            "Match exec true\n  User bob\n",
            "bob",
            "bob",
            "bob",
            id="exec-uncertain-matching-user-unchanged",
        ),
        pytest.param(
            "Host login\n  User bob\n",
            "bob",
            "bob",
            "bob",
            id="unconditional-user-unchanged",
        ),
    ],
)
async def test_resolve_route_user_explicitness_with_match_exec(
    tmp_path,
    monkeypatch,
    config_text,
    resolved_user,
    expected_user,
    dialed_user,
):
    from compute_mcp import tunnel as tunnel_module

    config = tmp_path / "ssh_config"
    config.write_text(config_text)
    ssh = SSHConfig(config=str(config))

    async def fake_ssh_g(alias, ssh):
        return _g_output(hostname="login.example", user=resolved_user)

    seen = {}

    async def fake_dial_route(**kwargs):
        seen.update(kwargs)
        return object()

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    monkeypatch.setattr(tunnel_module, "_default_ssh_user", lambda: "gateway")
    monkeypatch.setattr(tunnel_module, "dial_route", fake_dial_route)

    info = await tunnel_module._resolve_route("login", ssh)
    assert info["user"] == expected_user
    await tunnel_module._dial_hop(
        info,
        tunnel=None,
        client_keys=[],
        prompter=None,
        pin=None,
        ssh=ssh,
        name="login",
        fallback_user="alice",
    )
    assert seen["username"] == dialed_user


async def test_resolve_route_nested_include_and_cycle(tmp_path, monkeypatch):
    from compute_mcp import tunnel as tunnel_module

    first = tmp_path / "first.conf"
    second = tmp_path / "second.conf"
    main = tmp_path / "ssh_config"
    main.write_text(f"Include {first}\n")
    first.write_text(f"Include {second}\n")
    second.write_text(
        f"Include {first}\n"
        "Host login\n"
        "  HostName login.example\n"
        "  User gateway\n"
    )

    async def fake_ssh_g(alias, ssh):
        return _g_output(hostname="login.example", user="gateway")

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    monkeypatch.setattr(tunnel_module, "_default_ssh_user", lambda: "gateway")
    info = await tunnel_module._resolve_route(
        "login", SSHConfig(config=str(main))
    )
    assert info["user"] == "gateway"


@pytest.mark.parametrize(
    ("prefix", "expected"),
    [
        ("CanonicalizeHostname yes\n", "gateway"),
        ("", None),
    ],
)
async def test_resolve_route_match_canonical_user_directive(
    tmp_path, monkeypatch, prefix, expected
):
    from compute_mcp import tunnel as tunnel_module

    config = tmp_path / "ssh_config"
    config.write_text(
        f"{prefix}Match canonical\n  User gateway\n"
    )

    async def fake_ssh_g(alias, ssh):
        return _g_output(hostname="login.example", user="gateway")

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    monkeypatch.setattr(tunnel_module, "_default_ssh_user", lambda: "gateway")
    info = await tunnel_module._resolve_route(
        "login", SSHConfig(config=str(config))
    )
    assert info["user"] == expected


async def test_resolve_route_default_config_paths_are_injected_hermetically(
    tmp_path, monkeypatch
):
    from compute_mcp import tunnel as tunnel_module

    user_config = tmp_path / "user_config"
    system_config = tmp_path / "system_config"
    user_config.write_text("Host other\n  User bob\n")
    system_config.write_text("Host login\n  User gateway\n")

    async def fake_ssh_g(alias, ssh):
        return _g_output(hostname="login.example", user="gateway")

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    monkeypatch.setattr(tunnel_module, "_default_ssh_user", lambda: "gateway")
    monkeypatch.setattr(
        tunnel_module,
        "_ssh_config_paths",
        lambda ssh: [str(user_config), str(system_config)],
    )
    info = await tunnel_module._resolve_route("login", SSHConfig())
    assert info["user"] == "gateway"


def test_split_jump_parses_ssh_uri_user_host_and_port():
    from compute_mcp.tunnel import _split_jump

    assert _split_jump("ssh://u@h1:2222") == ("u", "h1", 2222)
    assert _split_jump("ssh://u@[2001:db8::1]:2222") == ("u", "2001:db8::1", 2222)
    assert _split_jump("ssh://h1") == (None, "h1", None)


async def test_proxy_jump_ssh_uri_hop_keeps_user_and_port(
    tmp_path, monkeypatch
):
    from compute_mcp import tunnel as tunnel_module

    config = tmp_path / "ssh_config"
    config.write_text(
        "Host route\n"
        "  HostName route.example\n"
        "  ProxyJump ssh://u@h1:2222\n"
        "Host h1\n"
        "  HostName h1.example\n"
    )

    async def fake_ssh_g(alias, ssh):
        if alias == "route":
            return _g_output(
                hostname="route.example",
                user="gateway",
                proxyjump="ssh://u@h1:2222",
            )
        assert alias == "h1"
        return _g_output(hostname="h1.example", user="gateway", port="22")

    monkeypatch.setattr(tunnel_module, "_ssh_g", fake_ssh_g)
    monkeypatch.setattr(tunnel_module, "_default_ssh_user", lambda: "gateway")
    info = await tunnel_module._resolve_route(
        "route", SSHConfig(config=str(config))
    )
    assert info["jumps"][0]["alias"] == "h1"
    assert info["jumps"][0]["hostname"] == "h1.example"
    assert info["jumps"][0]["user"] == "u"
    assert info["jumps"][0]["port"] == 2222


def test_allocate_loopback_port_avoids_reserved():
    base = _free_port_block(6)
    ssh = SSHConfig(internal_port_min=base, internal_port_max=base + 5)
    reserved = set()
    ports = [allocate_loopback_port(ssh, reserved) for _ in range(6)]
    assert len(set(ports)) == 6
    assert set(ports) <= set(range(base, base + 6))
    with pytest.raises(TunnelError):
        allocate_loopback_port(ssh, reserved)


async def test_failover_uses_first_working_route(monkeypatch):
    mgr = TunnelManager(SSHConfig(internal_port_min=31200, internal_port_max=31300))
    target = make_target("hal", ["broken-route", "good-route"])
    seen = []

    async def fake_resolve(alias, ssh, _seen=None):
        return {
            "alias": alias,
            "hostname": "127.0.0.1",
            "user": "agent",
            "port": 22,
            "identityfiles": (),
            "jumps": (),
        }

    async def fake_dial_route(**kwargs):
        if kwargs["name"] == "broken-route":
            raise SSHError("route broken")
        return _FakeConn(("127.0.0.1", kwargs["port"]))

    async def fake_probe(host, port, timeout=8.0):
        # Only the working route's forward is considered reachable.
        return port == 22 or port in mgr.reserved

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)
    monkeypatch.setattr("compute_mcp.tunnel.dial_route", fake_dial_route)
    monkeypatch.setattr("compute_mcp.tunnel.probe", fake_probe)

    # Make every allocated local port "reachable" so the failover picks the
    # second route.
    tunnel = await mgr.connect(target, on_route=lambda r, e: seen.append(r))
    try:
        assert tunnel.route == "good-route"
        assert seen == ["broken-route"]
    finally:
        await tunnel.stop()
        mgr.release(tunnel)


async def test_all_routes_fail(monkeypatch):
    mgr = TunnelManager(SSHConfig(internal_port_min=31310, internal_port_max=31320))
    target = make_target("x", ["broken-a", "broken-b"])

    async def fake_resolve(alias, ssh, _seen=None):
        return {
            "alias": alias,
            "hostname": "127.0.0.1",
            "user": "agent",
            "port": 22,
            "identityfiles": (),
            "jumps": (),
        }

    async def fake_dial_route(**kwargs):
        raise SSHError("route broken")

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)
    monkeypatch.setattr("compute_mcp.tunnel.dial_route", fake_dial_route)

    with pytest.raises(TunnelError):
        await mgr.connect(target)


async def test_connect_failover_after_live_shared_login_route_fails(monkeypatch):
    """A failed live shared-login route must still try configured fallbacks."""
    from compute_mcp.tunnel import LoginLease, _Shared

    base = _free_port_block(8)
    mgr = TunnelManager(
        SSHConfig(internal_port_min=base, internal_port_max=base + 7)
    )
    target = dataclasses.replace(
        make_target("hal", ["login-route", "backup-route"]),
        login="shared-login",
    )

    class FailingForwardConn(_FakeConn):
        async def forward_local_port(self, *args, **kwargs):
            raise OSError("forward failed on shared login")

    login_conn = FailingForwardConn(("127.0.0.1", 22))
    shared = _Shared(login_conn, "login-route")
    mgr._logins["shared-login"] = shared
    # A sibling environment keeps the live login open after our failed lease.
    sibling = LoginLease(shared)
    dialed = []
    seen = []

    async def fake_resolve(alias, ssh, _seen=None):
        return {
            "alias": alias,
            "hostname": "127.0.0.1",
            "user": "agent",
            "port": 22,
            "identityfiles": (),
            "jumps": (),
        }

    async def fake_dial_route(**kwargs):
        dialed.append(kwargs["name"])
        assert kwargs["name"] != "login-route"
        return _FakeConn(("127.0.0.1", kwargs["port"]))

    async def fake_probe(host, port, timeout=8.0):
        return True

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)
    monkeypatch.setattr("compute_mcp.tunnel.dial_route", fake_dial_route)
    monkeypatch.setattr("compute_mcp.tunnel.probe", fake_probe)

    try:
        tunnel = await mgr.connect(
            target, on_route=lambda route, exc: seen.append(route)
        )
        try:
            assert tunnel.route == "backup-route"
            assert dialed == ["backup-route"]
            assert seen == ["login-route"]
            assert not shared.closed
            assert not shared.value.is_closed()
            assert shared.holders == 1
            assert sibling.is_closed() is False
        finally:
            await tunnel.stop()
            mgr.release(tunnel)
    finally:
        sibling.close()


async def test_connect_stops_failover_after_factor_used(monkeypatch):
    """A consumed factor must not be replayed on the next DNS name."""
    mgr = TunnelManager(SSHConfig(internal_port_min=31350, internal_port_max=31360))
    target = make_target("hal", ["broken-route", "good-route"])
    seen = []

    async def fake_resolve(alias, ssh, _seen=None):
        return {
            "alias": alias,
            "hostname": "127.0.0.1",
            "user": "agent",
            "port": 22,
            "identityfiles": (),
            "jumps": (),
        }

    async def fake_dial_route(**kwargs):
        if kwargs["name"] == "broken-route":
            assert kwargs["prompter"] is not None
            assert await kwargs["prompter"]("Password:", False) == "SECRET"
            raise SSHError("route auth rejected")
        raise AssertionError("factor replay: the second route must not be dialed")

    async def fake_probe(host, port, timeout=8.0):
        return True

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)
    monkeypatch.setattr("compute_mcp.tunnel.dial_route", fake_dial_route)
    monkeypatch.setattr("compute_mcp.tunnel.probe", fake_probe)

    with pytest.raises(TunnelError, match="already used|refusing to replay"):
        await mgr.connect(
            target, factor="SECRET", on_route=lambda route, exc: seen.append(route)
        )

    assert seen == ["broken-route"]


async def test_connect_failover_before_factor_used_is_allowed(monkeypatch):
    """A route failure before the prompt can still fail over.

    The same prompter is shared, so the successful route can submit the secret
    once and a second prompt is refused.
    """
    mgr = TunnelManager(SSHConfig(internal_port_min=31370, internal_port_max=31380))
    target = make_target("hal", ["broken-route", "good-route"])

    async def fake_resolve(alias, ssh, _seen=None):
        return {
            "alias": alias,
            "hostname": "127.0.0.1",
            "user": "agent",
            "port": 22,
            "identityfiles": (),
            "jumps": (),
        }

    async def fake_dial_route(**kwargs):
        if kwargs["name"] == "broken-route":
            raise SSHError("route unreachable")
        assert kwargs["prompter"] is not None
        assert await kwargs["prompter"]("Password:", False) == "SECRET"
        assert await kwargs["prompter"]("Password:", False) is None
        return _FakeConn(("127.0.0.1", kwargs["port"]))

    async def fake_probe(host, port, timeout=8.0):
        return port == 22 or port in mgr.reserved

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)
    monkeypatch.setattr("compute_mcp.tunnel.dial_route", fake_dial_route)
    monkeypatch.setattr("compute_mcp.tunnel.probe", fake_probe)

    tunnel = await mgr.connect(target, factor="SECRET")
    try:
        assert tunnel.route == "good-route"
    finally:
        await tunnel.stop()
        mgr.release(tunnel)


async def test_factor_prompter_is_single_use_and_clears_the_secret():
    prompter = make_factor_prompter("SECRET")
    assert prompter.used is False
    assert await prompter("Password:", False) == "SECRET"
    assert prompter.used is True
    assert await prompter("Password:", False) is None

    unused = make_factor_prompter("OTHER")
    unused.clear()
    assert unused.used is False
    assert await unused("Password:", False) is None
    assert unused.used is True


async def test_stop_releases_port(monkeypatch):
    mgr = TunnelManager(SSHConfig(internal_port_min=31330, internal_port_max=31340))
    target = make_target("hal", ["good-route"])

    async def fake_resolve(alias, ssh, _seen=None):
        return {
            "alias": alias,
            "hostname": "127.0.0.1",
            "user": "agent",
            "port": 22,
            "identityfiles": (),
            "jumps": (),
        }

    conn = _FakeConn(("127.0.0.1", 22))

    async def fake_dial_route(**kwargs):
        return conn

    async def fake_probe(host, port, timeout=8.0):
        return True

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)
    monkeypatch.setattr("compute_mcp.tunnel.dial_route", fake_dial_route)
    monkeypatch.setattr("compute_mcp.tunnel.probe", fake_probe)

    tunnel = await mgr.connect(target)
    port = tunnel.local_port
    assert port in mgr.reserved
    assert tunnel.is_alive()
    await tunnel.stop()
    mgr.release(tunnel)
    assert port not in mgr.reserved
    assert not tunnel.is_alive()


async def test_proxy_jump_and_dynamic_endpoint_in_route(monkeypatch):
    """ProxyJump chains and the provisioned endpoint flow through the route."""
    mgr = TunnelManager(SSHConfig(internal_port_min=31400, internal_port_max=31410))
    target = make_target("rosi5", ["rosi5-alias"])
    transport = TransportConfig(
        kind="tunnel",
        ssh_targets=("rosi5-alias",),
        proxy_jump="rosi5",
        remote_host="cn123",
        remote_port=2345,
    )
    dialed = []
    run_calls = []

    async def fake_resolve(alias, ssh, _seen=None):
        if alias == "rosi5-alias":
            return {
                "alias": alias,
                "hostname": "127.0.0.1",
                "user": "agent",
                "port": 22,
                "identityfiles": (),
                "jumps": (
                    {
                        "alias": "rosi5",
                        "hostname": "127.0.0.1",
                        "user": "agent",
                        "port": 2200,
                        "identityfiles": (),
                        "jumps": (),
                    },
                ),
            }
        return {
            "alias": alias,
            "hostname": "127.0.0.1",
            "user": "agent",
            "port": 22,
            "identityfiles": (),
            "jumps": (),
        }

    class _SessionConn(_FakeConn):
        async def run(self, command, **kwargs):
            run_calls.append(command)
            return _FakeRunResult(0, b"cn123:2345\n", b"")

    jump_conn = _FakeConn(("127.0.0.1", 2200))
    final_conn = _SessionConn(("127.0.0.1", 22))

    async def fake_dial_route(**kwargs):
        dialed.append((kwargs["host"], kwargs["port"]))
        if kwargs["tunnel"] is None:
            return jump_conn
        assert kwargs["tunnel"] is jump_conn
        return final_conn

    async def fake_probe(host, port, timeout=8.0):
        return True

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)
    monkeypatch.setattr("compute_mcp.tunnel.dial_route", fake_dial_route)
    monkeypatch.setattr("compute_mcp.tunnel.probe", fake_probe)

    tunnel = await mgr.connect(target, transport=transport)
    try:
        assert tunnel.route == "rosi5-alias"
        # With an explicit transport override (the endpoint is already known)
        # provisioning is skipped, but the forward must still target the
        # transport endpoint through the ProxyJump chain.
        assert final_conn.forwarded == [
            ("127.0.0.1", tunnel.local_port, "cn123", 2345)
        ]
        # Both hops share the route dialer; the second uses the first's tunnel.
        assert dialed[0] == ("127.0.0.1", 2200)
        assert dialed[1] == ("127.0.0.1", 22)
    finally:
        await tunnel.stop()
        mgr.release(tunnel)


def _hop(alias, jumps=()):
    return {
        "alias": alias,
        "hostname": "127.0.0.1",
        "user": "agent",
        "port": 22,
        "identityfiles": (),
        "jumps": tuple(jumps),
    }


async def test_open_for_route_honors_configured_proxy_jump(monkeypatch):
    """An explicit ``proxy_jump`` dials one ordered two-hop chain."""
    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(
            kind="tunnel", ssh_targets=("hal",), proxy_jump="jump_alias"
        ),
        client_key="/tmp/key",
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    routes = {"hal": _hop("hal"), "jump_alias": _hop("jump_alias")}

    resolved = []

    async def fake_resolve(alias, ssh, _seen=None):
        resolved.append(alias)
        return routes[alias]

    dialed = []
    tunnels = []
    returned = []

    async def fake_dial_hop(info, **kwargs):
        dialed.append(info["alias"])
        tunnels.append(kwargs.get("tunnel"))
        conn = _FakeConn((info["hostname"], info["port"]))
        returned.append(conn)
        return conn

    async def fake_probe(host, port, timeout=8.0):
        return True

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)
    monkeypatch.setattr("compute_mcp.tunnel._dial_hop", fake_dial_hop)
    monkeypatch.setattr("compute_mcp.tunnel.probe", fake_probe)

    mgr = TunnelManager(SSHConfig(internal_port_min=31700, internal_port_max=31710))
    tunnel = await mgr.open_for_route(target, "hal", 31700)
    try:
        # The configured jump is dialed first, the route alias last.
        assert dialed == ["jump_alias", "hal"]
        assert len(dialed) == len(set(dialed))
        assert set(resolved) == {"hal", "jump_alias"}
        # Both hops share one connection chain (no duplicate dialing).
        assert tunnels[0] is None
        assert tunnels[1] is returned[0]
        assert returned[1] is tunnel.connection
    finally:
        await tunnel.stop()


async def test_open_for_route_proxy_jump_precedes_alias_own_chain(monkeypatch):
    """The configured jump is composed ahead of the alias's own ProxyJump chain."""
    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(
            kind="tunnel", ssh_targets=("hal",), proxy_jump="jump_alias"
        ),
        client_key="/tmp/key",
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    route_info = _hop(
        "hal",
        jumps=(_hop("hal_inner"),),
    )
    jump_info = _hop("jump_alias", jumps=(_hop("jump_outer"),))
    routes = {"hal": route_info, "jump_alias": jump_info}

    async def fake_resolve(alias, ssh, _seen=None):
        return routes[alias]

    dialed = []

    async def fake_dial_hop(info, **kwargs):
        dialed.append(info["alias"])
        return _FakeConn((info["hostname"], info["port"]))

    async def fake_probe(host, port, timeout=8.0):
        return True

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)
    monkeypatch.setattr("compute_mcp.tunnel._dial_hop", fake_dial_hop)
    monkeypatch.setattr("compute_mcp.tunnel.probe", fake_probe)

    mgr = TunnelManager(SSHConfig(internal_port_min=31720, internal_port_max=31730))
    tunnel = await mgr.open_for_route(target, "hal", 31720)
    try:
        assert dialed == ["jump_outer", "jump_alias", "hal_inner", "hal"]
        assert len(dialed) == len(set(dialed))
    finally:
        await tunnel.stop()


async def test_open_for_route_without_proxy_jump_is_single_hop(monkeypatch):
    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(kind="tunnel", ssh_targets=("hal",)),
        client_key="/tmp/key",
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    resolved = []

    async def fake_resolve(alias, ssh, _seen=None):
        resolved.append(alias)
        return _hop(alias)

    dialed = []

    async def fake_dial_hop(info, **kwargs):
        dialed.append(info["alias"])
        return _FakeConn((info["hostname"], info["port"]))

    async def fake_probe(host, port, timeout=8.0):
        return True

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)
    monkeypatch.setattr("compute_mcp.tunnel._dial_hop", fake_dial_hop)
    monkeypatch.setattr("compute_mcp.tunnel.probe", fake_probe)

    mgr = TunnelManager(SSHConfig(internal_port_min=31740, internal_port_max=31750))
    tunnel = await mgr.open_for_route(target, "hal", 31740)
    try:
        assert dialed == ["hal"]
        assert resolved == ["hal"]
    finally:
        await tunnel.stop()


@pytest.mark.parametrize("schema", ["legacy-v1", "v2"])
async def test_connect_uses_proxy_jump_from_legacy_and_v2_configs(
    schema, monkeypatch
):
    host_pin = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"
    if schema == "legacy-v1":
        raw = {
            "clients": {"alpaca": {"token": "secret", "targets": ["hal"]}},
            "targets": {
                "hal": {
                    "ssh_targets": ["hal"],
                    "user": "agent",
                    "host_key_sha256": host_pin,
                    "proxy_jump": "jump_alias",
                    "native_access": True,
                }
            },
        }
        with pytest.raises(ConfigError, match="config-version = 2"):
            parse_config(raw)
        return
    else:
        raw = {
            "config-version": 2,
            "clients": {
                "alpaca": {"token": "secret", "access": {"hal": {}}}
            },
            "targets": {
                "hal": {
                    "ssh_targets": ["hal"],
                    "user": "agent",
                    "host_key_sha256": host_pin,
                    "proxy_jump": "jump_alias",
                    "native_access": True,
                }
            },
        }
    target = parse_config(raw).targets["hal"]
    routes = {"hal": _hop("hal"), "jump_alias": _hop("jump_alias")}
    resolved = []

    async def fake_resolve(alias, ssh, _seen=None):
        resolved.append(alias)
        return routes[alias]

    dialed = []

    async def fake_dial_hop(info, **kwargs):
        dialed.append(info["alias"])
        return _FakeConn((info["hostname"], info["port"]))

    async def fake_probe(host, port, timeout=8.0):
        return True

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)
    monkeypatch.setattr("compute_mcp.tunnel._dial_hop", fake_dial_hop)
    monkeypatch.setattr("compute_mcp.tunnel.probe", fake_probe)

    mgr = TunnelManager(SSHConfig(internal_port_min=31760, internal_port_max=31770))
    tunnel = await mgr.open_for_route(target, "hal", 31760)
    try:
        assert dialed == ["jump_alias", "hal"]
        assert set(resolved) == {"hal", "jump_alias"}
    finally:
        await tunnel.stop()


async def test_direct_transport_uses_endpoint(tmp_path):
    # Bind a real loopback listener and point direct transport at it.
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    sock.listen(1)
    port = sock.getsockname()[1]
    try:
        mgr = TunnelManager(SSHConfig())
        target = TargetConfig(
            name="local",
            user="agent",
            transport=TransportConfig(
                kind="direct", remote_host="127.0.0.1", remote_port=port
            ),
            host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
        )
        tunnel = await mgr.connect(target)
        assert tunnel.route is None
        assert tunnel.local_port == port
    finally:
        sock.close()


def test_probe_times_out_on_closed_port():
    # Grab a port then close it; probe should fail quickly.
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    assert asyncio.run(probe("127.0.0.1", port, timeout=1.0)) is False


async def test_run_connect_command_runs_over_route_connection():
    mgr = TunnelManager(SSHConfig(internal_port_min=31500, internal_port_max=31510))
    target = make_target("hal", ["hal"])
    import dataclasses

    target = dataclasses.replace(
        target, connect_command=("/bin/up.sh", "--ensure")
    )
    seen = []

    class _Conn:
        async def run(self, command, **kwargs):
            seen.append(command)
            return _FakeRunResult(0, b"", b"")

    await mgr.run_connect_command(target, "hal", connection=_Conn())
    assert seen == ["/bin/up.sh --ensure"]


async def test_run_connect_command_without_connection_is_noop(caplog):
    mgr = TunnelManager(SSHConfig(internal_port_min=31520, internal_port_max=31530))
    target = make_target("hal", ["hal"])
    import dataclasses

    target = dataclasses.replace(target, connect_command=("/bin/up.sh",))
    with caplog.at_level("WARNING"):
        await mgr.run_connect_command(target, "hal", connection=None)
    assert "without a live route connection" in caplog.text


async def test_provision_on_route_sets_endpoint(monkeypatch):
    """Without a transport override, tunnel.connect provisions on the route."""
    mgr = TunnelManager(SSHConfig(internal_port_min=31540, internal_port_max=31550))
    target = make_target("hal", ["hal"])
    import dataclasses

    target = dataclasses.replace(
        target, provision_command=("printf", "cn7:4321\n")
    )

    class _SessionConn(_FakeConn):
        async def run(self, command, **kwargs):
            return _FakeRunResult(0, b"cn7:4321\n", b"")

    conn = _SessionConn(("127.0.0.1", 22))

    async def fake_resolve(alias, ssh, _seen=None):
        return {
            "alias": alias,
            "hostname": "127.0.0.1",
            "user": "agent",
            "port": 22,
            "identityfiles": (),
            "jumps": (),
        }

    async def fake_dial_route(**kwargs):
        return conn

    async def fake_probe(host, port, timeout=8.0):
        return True

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)
    monkeypatch.setattr("compute_mcp.tunnel.dial_route", fake_dial_route)
    monkeypatch.setattr("compute_mcp.tunnel.probe", fake_probe)

    tunnel = await mgr.connect(target)
    try:
        assert tunnel.provisioned_endpoint == ("cn7", 4321)
        assert conn.forwarded == [
            ("127.0.0.1", tunnel.local_port, "cn7", 4321)
        ]
    finally:
        await tunnel.stop()
        mgr.release(tunnel)


async def test_open_for_route_forwards_provisioned_when_provisioning_ran(monkeypatch):
    """When provisioning ran, the forward targets the PROVISIONED endpoint,
    not the value in the target's static transport.

    The static transport (remote_host:remote_port) is the placeholder the
    config author wrote; provisioning resolves the container's real published
    port, which can differ (and does, after a container restart).
    """
    mgr = TunnelManager(SSHConfig(internal_port_min=31550, internal_port_max=31560))
    target = make_target("hal", ["hal"])
    import dataclasses

    # A static endpoint that differs from what provisioning will report, so we
    # can prove provisioning wins.
    target = dataclasses.replace(
        target,
        transport=TransportConfig(
            kind="tunnel", ssh_targets=("hal",), remote_host="127.0.0.1", remote_port=2299
        ),
        provision_command=("printf", "cn7:4321\n"),
    )

    class _SessionConn(_FakeConn):
        async def run(self, command, **kwargs):
            return _FakeRunResult(0, b"cn7:4321\n", b"")

    conn = _SessionConn(("127.0.0.1", 22))

    async def fake_resolve(alias, ssh, _seen=None):
        return {
            "alias": alias,
            "hostname": "127.0.0.1",
            "user": "agent",
            "port": 22,
            "identityfiles": (),
            "jumps": (),
        }

    async def fake_dial_route(**kwargs):
        return conn

    async def fake_probe(host, port, timeout=8.0):
        return True

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)
    monkeypatch.setattr("compute_mcp.tunnel.dial_route", fake_dial_route)
    monkeypatch.setattr("compute_mcp.tunnel.probe", fake_probe)

    tunnel = await mgr.connect(target)
    try:
        assert tunnel.provisioned_endpoint == ("cn7", 4321)
        # Forward uses the provisioned endpoint, NOT the static 127.0.0.1:2299.
        assert conn.forwarded == [
            ("127.0.0.1", tunnel.local_port, "cn7", 4321)
        ]
        dests = {(h, p) for (_, _, h, p) in conn.forwarded}
        assert ("127.0.0.1", 2299) not in dests
    finally:
        await tunnel.stop()
        mgr.release(tunnel)


async def test_open_for_route_forwards_static_when_no_provisioning(monkeypatch):
    """Without a provision command (and no bundle) the forward targets the
    target's STATIC transport, and no endpoint is reported as provisioned."""
    mgr = TunnelManager(SSHConfig(internal_port_min=31560, internal_port_max=31570))
    target = make_target("hal", ["hal"])
    import dataclasses

    target = dataclasses.replace(
        target,
        transport=TransportConfig(
            kind="tunnel", ssh_targets=("hal",), remote_host="10.0.0.4", remote_port=2244
        ),
    )
    # No provision_command, no bundle: provisioning never runs.

    conn = _FakeConn(("127.0.0.1", 22))

    async def fake_resolve(alias, ssh, _seen=None):
        return {
            "alias": alias,
            "hostname": "127.0.0.1",
            "user": "agent",
            "port": 22,
            "identityfiles": (),
            "jumps": (),
        }

    async def fake_dial_route(**kwargs):
        return conn

    async def fake_probe(host, port, timeout=8.0):
        return True

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)
    monkeypatch.setattr("compute_mcp.tunnel.dial_route", fake_dial_route)
    monkeypatch.setattr("compute_mcp.tunnel.probe", fake_probe)

    tunnel = await mgr.connect(target)
    try:
        # No provisioning ran, so nothing was "provisioned".
        assert tunnel.provisioned_endpoint is None
        # The forward targets the static transport endpoint from config.
        assert conn.forwarded == [
            ("127.0.0.1", tunnel.local_port, "10.0.0.4", 2244)
        ]
    finally:
        await tunnel.stop()
        mgr.release(tunnel)


async def test_native_access_opt_in_config_opens_static_forward(monkeypatch):
    raw = {
        "config-version": 2,
        "clients": {"c": {"token": "secret", "access": {"native": {}}}},
        "targets": {
            "native": {
                "ssh_targets": ["native"],
                "user": "routeuser",
                "container_user": "nativeuser",
                "remote_host": "10.9.8.7",
                "remote_port": 22,
                "client_key": "/tmp/key",
                "host_key_sha256": "SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
                "native_access": True,
            }
        },
    }
    target = parse_config(raw).targets["native"]
    assert target.native_access is True
    assert target.container is None and target.bundle is None
    assert target.provision_command == ()
    assert target.container_user == "nativeuser"

    conn = _FakeConn(("127.0.0.1", 22))
    run_calls = []
    original_run = conn.run

    async def recording_run(command, **kwargs):
        run_calls.append(command)
        return await original_run(command, **kwargs)

    conn.run = recording_run

    async def fake_resolve(alias, ssh, _seen=None):
        return {
            "alias": alias,
            "hostname": "127.0.0.1",
            "user": "routeuser",
            "port": 22,
            "identityfiles": (),
            "jumps": (),
        }

    async def fake_dial_hop(info, **kwargs):
        return conn

    async def fake_probe(host, port, timeout=8.0):
        return True

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)
    monkeypatch.setattr("compute_mcp.tunnel._dial_hop", fake_dial_hop)
    monkeypatch.setattr("compute_mcp.tunnel.probe", fake_probe)
    mgr = TunnelManager(SSHConfig(internal_port_min=31800, internal_port_max=31810))
    tunnel = await mgr.open_for_route(target, "native", 31800)
    try:
        assert tunnel.provisioned_endpoint is None
        assert conn.forwarded == [
            ("127.0.0.1", tunnel.local_port, "10.9.8.7", 22)
        ]
        assert run_calls == []
    finally:
        await tunnel.stop()
        mgr.release(tunnel)


async def test_bundle_target_deploys_and_runs_derived_argv(monkeypatch):
    """A bundle target deploys over the route, then runs the deployed helper."""
    import dataclasses

    from compute_mcp import bundle as bundle_module
    from compute_mcp.config import BundleConfig, ContainerConfig

    mgr = TunnelManager(SSHConfig(internal_port_min=31560, internal_port_max=31570))
    target = make_target("rosi", ["rosi"])
    target = dataclasses.replace(
        target,
        transport=TransportConfig(
            kind="tunnel", ssh_targets=("rosi",), remote_port=2222
        ),
        container=ContainerConfig(
            runtime="apptainer", storage_root="/scratch/agent/computemcp"
        ),
        bundle=BundleConfig(source="computemcp-container"),
    )

    commands: list[str] = []
    deployed: list[str] = []

    async def fake_ensure(conn, tgt, **kwargs):
        deployed.append(bundle_module.resolve_deploy_dir(tgt))
        return deployed[-1]

    monkeypatch.setattr(bundle_module, "ensure_deployed", fake_ensure)

    class _SessionConn(_FakeConn):
        async def run(self, command, **kwargs):
            commands.append(command)
            return _FakeRunResult(0, b"cn9:4321\n", b"")

    conn = _SessionConn(("127.0.0.1", 22))

    async def fake_resolve(alias, ssh, _seen=None):
        return {
            "alias": alias,
            "hostname": "127.0.0.1",
            "user": "agent",
            "port": 22,
            "identityfiles": (),
            "jumps": (),
        }

    async def fake_dial_route(**kwargs):
        return conn

    async def fake_probe(host, port, timeout=8.0):
        return True

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)
    monkeypatch.setattr("compute_mcp.tunnel.dial_route", fake_dial_route)
    monkeypatch.setattr("compute_mcp.tunnel.probe", fake_probe)

    tunnel = await mgr.connect(target)
    try:
        assert deployed == ["/scratch/agent/computemcp/bundle"]
        provision = next(c for c in commands if "computemcp-provision.sh" in c)
        assert shlex.split(provision)[-1].endswith(
            "/scratch/agent/computemcp/bundle/computemcp-provision.sh submit"
        )
        assert tunnel.provisioned_endpoint == ("cn9", 4321)
    finally:
        await tunnel.stop()
        mgr.release(tunnel)


async def test_close_command_derives_bundle_stop_when_unset(monkeypatch):
    """A bundle target without close_command releases the allocation via the bundle."""
    import dataclasses

    from compute_mcp.config import BundleConfig, ContainerConfig

    mgr = TunnelManager(SSHConfig(internal_port_min=31580, internal_port_max=31590))
    target = make_target("rosi", ["rosi"])
    target = dataclasses.replace(
        target,
        transport=TransportConfig(
            kind="tunnel", ssh_targets=("rosi",), remote_port=2222
        ),
        container=ContainerConfig(
            runtime="apptainer", storage_root="/scratch/agent/computemcp"
        ),
        bundle=BundleConfig(source="computemcp-container"),
    )

    seen: list[str] = []

    class _Conn:
        async def run(self, command, **kwargs):
            seen.append(command)
            return _FakeRunResult(0, b"", b"")

    await mgr.run_close_command(target, "rosi", connection=_Conn())
    assert seen and shlex.split(seen[0])[-1].endswith(
        "/scratch/agent/computemcp/bundle/computemcp-provision.sh stop"
    )


async def test_close_command_bundle_prefixes_provision_env():
    """A derived bundle stop carries the COMPUTEMCP_* exports.

    Regression: the gateway ran the helper ``stop`` with no environment, so the
    helper exited 2 ("must be apptainer or docker") and the container leaked.
    The close command must be prefixed with the same shell-quoted exports the
    provision path emits.
    """
    import dataclasses

    from compute_mcp.config import BundleConfig, ContainerConfig

    mgr = TunnelManager(SSHConfig(internal_port_min=31580, internal_port_max=31590))
    target = make_target("rosi", ["rosi"])
    target = dataclasses.replace(
        target,
        transport=TransportConfig(
            kind="tunnel", ssh_targets=("rosi",), remote_port=2222
        ),
        container=ContainerConfig(
            runtime="apptainer", storage_root="/scratch/agent/computemcp"
        ),
        bundle=BundleConfig(source="computemcp-container"),
    )

    seen: list[str] = []

    class _Conn:
        async def run(self, command, **kwargs):
            seen.append(command)
            return _FakeRunResult(0, b"", b"")

    env = {
        "COMPUTEMCP_SYSTEM": "rosi",
        "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
        "COMPUTEMCP_STORAGE_ROOT": "/scratch/agent/computemcp",
        "COMPUTEMCP_STATE_DIR": "/scratch/agent/computemcp/rosi/state",
        "COMPUTEMCP_CONTAINER_PORT": "2222",
        "COMPUTEMCP_SANDBOX": "true",
        "COMPUTEMCP_HOST_HOME": "",
        "COMPUTEMCP_IMAGE": "",
        "COMPUTEMCP_GPU_VENDORS": "",
        "COMPUTEMCP_PROVISION_ENV": "",
    }
    await mgr.run_close_command(
        target, "rosi", connection=_Conn(), provision_env=env
    )
    assert len(seen) == 1
    command = shlex.split(seen[0])[-1]
    assert "export COMPUTEMCP_CONTAINER_RUNTIME=apptainer;" in command
    assert "export COMPUTEMCP_STATE_DIR=/scratch/agent/computemcp/rosi/state;" in command
    assert "export COMPUTEMCP_SYSTEM=rosi;" in command
    # The exports precede the helper argv.
    assert command.endswith(
        "bash /scratch/agent/computemcp/bundle/computemcp-provision.sh stop"
    )


async def test_run_close_command_without_provision_env_preserves_argv():
    """An explicit close_command keeps its argv inside the timeout wrapper."""
    import dataclasses

    mgr = TunnelManager(SSHConfig(internal_port_min=31600, internal_port_max=31610))
    target = dataclasses.replace(
        make_target("hal", ["hal"]), close_command=("scancel", "--name", "x")
    )
    seen: list[str] = []

    class _Conn:
        async def run(self, command, **kwargs):
            seen.append(command)
            return _FakeRunResult(0, b"", b"")

    await mgr.run_close_command(target, "hal", connection=_Conn())
    assert shlex.split(seen[0])[-1] == "scancel --name x"


# ---------------------------------------------------------------------------
# run_connect_command failure paths (advisory, never fatal)
# ---------------------------------------------------------------------------
async def test_run_connect_command_nonzero_exit_is_logged_not_raised(caplog):
    mgr = TunnelManager(SSHConfig(internal_port_min=31600, internal_port_max=31610))
    import dataclasses

    target = dataclasses.replace(
        make_target("hal", ["hal"]), connect_command=("/bin/up.sh",)
    )

    class _Conn:
        async def run(self, command, **kwargs):
            return _FakeRunResult(7, b"out\n", b"boom\n")

    with caplog.at_level("WARNING"):
        await mgr.run_connect_command(target, "hal", connection=_Conn())
    assert "exited 7" in caplog.text
    assert "boom" in caplog.text


async def test_run_connect_command_exception_is_logged_not_raised(caplog):
    mgr = TunnelManager(SSHConfig(internal_port_min=31610, internal_port_max=31620))
    import dataclasses

    target = dataclasses.replace(
        make_target("hal", ["hal"]), connect_command=("/bin/up.sh",)
    )

    class _Conn:
        async def run(self, command, **kwargs):
            raise OSError("channel closed")

    with caplog.at_level("WARNING"):
        # Must not raise: recovery is advisory and the caller retries.
        await mgr.run_connect_command(target, "hal", connection=_Conn())
    assert "connect_command failed" in caplog.text


# ---------------------------------------------------------------------------
# run_close_command (release failures must reach refresh)
# ---------------------------------------------------------------------------

async def test_run_close_command_runs_shlex_quoted_with_timeout():
    import dataclasses

    mgr = TunnelManager(SSHConfig(internal_port_min=31660, internal_port_max=31670))
    target = dataclasses.replace(
        make_target("hal", ["hal"]),
        close_command=("scancel", "--name", "my job"),
        close_command_timeout=45.0,
    )
    seen = []

    class _Conn:
        async def run(self, command, **kwargs):
            seen.append((command, kwargs))
            return _FakeRunResult(0, b"", b"")

    await mgr.run_close_command(target, "hal", connection=_Conn())
    assert len(seen) == 1
    command, kwargs = seen[0]
    # argv is shlex-quoted (the embedded space is protected).
    assert shlex.split(command)[-1] == "scancel --name 'my job'"
    assert kwargs["timeout"] == 50.0
    assert kwargs["check"] is False


async def test_run_close_command_nonzero_exit_is_raised():
    import dataclasses

    mgr = TunnelManager(SSHConfig(internal_port_min=31670, internal_port_max=31680))
    target = dataclasses.replace(
        make_target("hal", ["hal"]), close_command=("scancel",)
    )

    class _Conn:
        async def run(self, command, **kwargs):
            return _FakeRunResult(9, b"out\n", b"nope\n")

    with pytest.raises(TunnelError, match="close_command exited 9: nope"):
        await mgr.run_close_command(target, "hal", connection=_Conn())


async def test_run_close_command_without_connection_fails():
    import dataclasses

    mgr = TunnelManager(SSHConfig(internal_port_min=31680, internal_port_max=31690))
    target = dataclasses.replace(
        make_target("hal", ["hal"]), close_command=("scancel",)
    )
    with pytest.raises(TunnelError, match="no live route connection"):
        await mgr.run_close_command(target, "hal", connection=None)


# ---------------------------------------------------------------------------
# open_for_route failure branches (fake route connection)
# ---------------------------------------------------------------------------

def _install_route(monkeypatch, conn, local_port):
    async def fake_resolve(alias, ssh, _seen=None):
        return {
            "alias": alias,
            "hostname": "127.0.0.1",
            "user": "agent",
            "port": 22,
            "identityfiles": (),
            "jumps": (),
        }

    async def fake_dial_route(**kwargs):
        return conn

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)
    monkeypatch.setattr("compute_mcp.tunnel.dial_route", fake_dial_route)
    return TunnelManager(
        SSHConfig(internal_port_min=local_port, internal_port_max=local_port)
    )


async def test_open_for_route_provision_nonzero_closes_all(monkeypatch):
    class _Conn(_FakeConn):
        async def run(self, command, **kwargs):
            return _FakeRunResult(3, b"", b"nope")

    target = make_target("hal", ["hal"])
    import dataclasses

    target = dataclasses.replace(target, provision_command=("provision",))
    conn = _Conn(("127.0.0.1", 22))
    mgr = _install_route(monkeypatch, conn, 31630)
    with pytest.raises(TunnelError, match="exited 3"):
        await mgr.open_for_route(target, "hal", 31630)
    assert conn.is_closed()


async def test_open_for_route_provision_no_endpoint_closes_all(monkeypatch):
    class _Conn(_FakeConn):
        async def run(self, command, **kwargs):
            return _FakeRunResult(0, b"nothing here\n", b"")

    target = make_target("hal", ["hal"])
    import dataclasses

    target = dataclasses.replace(target, provision_command=("provision",))
    conn = _Conn(("127.0.0.1", 22))
    mgr = _install_route(monkeypatch, conn, 31640)
    with pytest.raises(TunnelError, match="no .*endpoint"):
        await mgr.open_for_route(target, "hal", 31640)
    assert conn.is_closed()


async def test_open_for_route_forward_failure_releases_port(monkeypatch):
    class _Conn(_FakeConn):
        async def forward_local_port(self, *args, **kwargs):
            raise OSError("cannot bind")

    target = make_target("hal", ["hal"])
    conn = _Conn(("127.0.0.1", 22))
    mgr = _install_route(monkeypatch, conn, 31650)
    # connect() reserves a port, fails forwarding, and must release it again.
    with pytest.raises(TunnelError, match="no working route"):
        await mgr.connect(target)
    assert conn.is_closed()
    assert mgr.reserved == frozenset()


@pytest.mark.parametrize("exc_type", [asyncio.CancelledError, RuntimeError])
async def test_connect_releases_port_when_open_escapes(monkeypatch, exc_type):
    """Cancellation or an unexpected error must not consume the reserved port."""
    base = _free_port_block(1)
    mgr = TunnelManager(SSHConfig(internal_port_min=base, internal_port_max=base))
    target = make_target("hal", ["hal"])

    async def abort_open(*args, **kwargs):
        raise exc_type("aborted before tunnel was returned")

    monkeypatch.setattr(mgr, "open_for_route", abort_open)

    for _ in range(2):
        with pytest.raises(exc_type):
            await mgr.connect(target)
        assert mgr.reserved == frozenset()


async def test_open_route_connection_dials_without_provision_or_forward(monkeypatch):
    """A short-lived route dials the route but must not provision or forward."""
    class _Conn(_FakeConn):
        def __init__(self, addr):
            super().__init__(addr)
            self.commands = []

        async def run(self, command, **kwargs):
            self.commands.append(command)
            return _FakeRunResult(0, b"", b"")

    target = make_target("hal", ["hal"])
    import dataclasses

    target = dataclasses.replace(target, provision_command=("provision",))
    conn = _Conn(("127.0.0.1", 22))
    mgr = _install_route(monkeypatch, conn, 31640)

    opened = await mgr.open_route_connection(
        target, "hal", connection_timeout=3.0
    )

    assert opened is conn
    # No provisioning command ran and no local port was forwarded.
    assert conn.commands == []
    assert conn.forwarded == []
    assert not conn.is_closed()



# ---------------------------------------------------------------------------
# format_provision_env: shell-quoted export statements
# ---------------------------------------------------------------------------

def test_format_provision_env_none_empty_and_plain_values():
    from compute_mcp.tunnel import format_provision_env

    assert format_provision_env(None) == ""
    assert format_provision_env({}) == ""
    text = format_provision_env(
        {"COMPUTEMCP_SYSTEM": "hal", "COMPUTEMCP_NODES": "1"}
    )
    # Simple word-safe values need no quoting (shlex.quote is a no-op for them).
    assert text == "export COMPUTEMCP_SYSTEM=hal; export COMPUTEMCP_NODES=1;"


def test_format_provision_env_quotes_values_with_spaces_newlines_and_shell_words():
    from compute_mcp.tunnel import format_provision_env

    # The SBATCH args value is one complete argument per line (no trailing
    # newline) plus shell metacharacters: the whole value must survive as a
    # single quoted word so the provision command sees it verbatim.
    value = "--gres=gpu:2\n--mem=378000M --job-name='my job' $(reboot) ;"
    text = format_provision_env({"COMPUTEMCP_SBATCH_ARGS": value})
    assert text.count("export ") == 1
    assert text.startswith("export COMPUTEMCP_SBATCH_ARGS=")
    assert text.endswith(";")
    # The quoted value must reproduce the exact byte sequence.
    quoted = text[len("export COMPUTEMCP_SBATCH_ARGS=") : -1]
    assert quoted.startswith("'") and quoted.endswith("'")
    # shlex.quote: a raw newline embedded inside a single-quoted value.
    assert "\n" in quoted and "$" in quoted


def test_format_provision_env_empty_value_is_quoted_empty():
    from compute_mcp.tunnel import format_provision_env

    text = format_provision_env(
        {"COMPUTEMCP_SBATCH_ARGS": "", "COMPUTEMCP_SANDBOX": "false"}
    )
    assert text == "export COMPUTEMCP_SBATCH_ARGS=''; export COMPUTEMCP_SANDBOX=false;"


def test_format_provision_env_rejects_nul():
    from compute_mcp.tunnel import TunnelError, format_provision_env

    with pytest.raises(TunnelError, match="NUL"):
        format_provision_env({"COMPUTEMCP_X": "a\x00b"})
    with pytest.raises(TunnelError, match="NUL"):
        format_provision_env({"COMPUTEMCP_X\x00": "a"})


async def test_dial_hop_empty_user_uses_asyncssh_sentinel(monkeypatch):
    """An empty target user must reach asyncssh as (), never None.

    _dial_hop resolves the username from the SSH config alias then the target
    fallback; when both are empty it must pass asyncssh's () sentinel so the
    local account is used, because None raises inside saslprep.
    """
    from compute_mcp import tunnel as tunnel_module
    from compute_mcp.config import SSHConfig

    seen = {}

    async def fake_dial_route(**kwargs):
        seen.update(kwargs)
        return object()

    monkeypatch.setattr(tunnel_module, "dial_route", fake_dial_route)
    await tunnel_module._dial_hop(
        {"hostname": "127.0.0.1", "port": 22, "user": ""},
        tunnel=None,
        client_keys=[],
        prompter=None,
        pin=None,
        ssh=SSHConfig(),
        name="route",
        fallback_user="",
    )
    assert seen["username"] == ()


# ---------------------------------------------------------------------------
# Live-refresh primitives: fenced listener, drained forwarding channels, and
# re-provision on a retained authenticated connection.
# ---------------------------------------------------------------------------

class _FakeListener:
    def __init__(self):
        self.closed = False
        self.waited = False

    def close(self):
        self.closed = True

    async def wait_closed(self):
        self.waited = True


class _DrainChannel:
    def __init__(self, bucket):
        self.bucket = bucket
        self.closed = False
        self.aborted = False
        self.waited = False

    def close(self):
        self.closed = True

    def abort(self):
        self.aborted = True

    async def wait_closed(self):
        self.waited = True
        self.bucket.pop(id(self), None)


class _ChanConn:
    def __init__(self):
        self._channels = {}
        self.closed = False
        self.waited = False

    def is_closed(self):
        return self.closed

    def close(self):
        self.closed = True

    async def wait_closed(self):
        self.waited = True


async def test_route_tunnel_fence_stops_accepting_but_keeps_connection():
    from compute_mcp.tunnel import RouteTunnel

    target = make_target("hal", ["hal"])
    listener = _FakeListener()
    conn = _ChanConn()
    tunnel = RouteTunnel(
        target=target, route="hal", local_port=31600,
        connection=conn, forward_listener=listener,
    )

    assert tunnel._accept_forward("127.0.0.1", 1234) is True
    await tunnel.fence_forward()

    # No new forwarded connection is accepted once fenced.  The listener is
    # closed immediately but not awaited until accepted channels are gone.
    assert tunnel._accept_forward("127.0.0.1", 1234) is False
    assert listener.closed is True
    assert listener.waited is False
    # The outer authenticated connection is retained.
    assert conn.closed is False
    assert tunnel.connection is conn

    # The accepted connection never produced a channel; draining treats the
    # pending origin as busy until its deadline, then skips a zero-timeout
    # listener wait.
    await tunnel.drain_forwarded_channels(timeout=0.05)
    assert listener.waited is False


async def test_route_tunnel_drain_waits_for_accepted_channels(monkeypatch):
    from compute_mcp.tunnel import RouteTunnel

    target = make_target("hal", ["hal"])
    conn = _ChanConn()
    bucket = {}
    channels = []
    for _ in range(2):
        channel = _DrainChannel(bucket)
        bucket[id(channel)] = channel
        channels.append(channel)
    monkeypatch.setattr(
        "compute_mcp.tunnel._forwarded_tcp_channels",
        lambda connection: list(bucket.values()),
    )
    tunnel = RouteTunnel(
        target=target, route="hal", local_port=31601, connection=conn
    )

    await tunnel.drain_forwarded_channels(timeout=1.0)

    assert bucket == {}
    assert all(channel.closed and channel.waited for channel in channels)
    assert conn.closed is False  # retained


async def test_route_tunnel_stop_closes_listener_channels_and_connection(
    monkeypatch,
):
    from compute_mcp.tunnel import RouteTunnel

    target = make_target("hal", ["hal"])
    conn = _ChanConn()
    bucket = {}
    channel = _DrainChannel(bucket)
    bucket[id(channel)] = channel
    monkeypatch.setattr(
        "compute_mcp.tunnel._forwarded_tcp_channels",
        lambda connection: list(bucket.values()),
    )
    listener = _FakeListener()
    tunnel = RouteTunnel(
        target=target, route="hal", local_port=31602,
        connection=conn, forward_listener=listener,
    )

    await tunnel.stop()

    assert listener.closed and listener.waited
    assert channel.closed and channel.waited
    assert conn.closed is True
    assert conn.waited is True
    assert tunnel.connection is None


class _ProvConn:
    def __init__(self, bucket):
        self.bucket = bucket
        self.forwarded = []
        self.listener = _FakeListener()
        self.accept_handler = None
        self.closed = False
        self.commands = []

    def is_closed(self):
        return self.closed

    def close(self):
        self.closed = True

    async def wait_closed(self):
        return None

    async def run(self, command, **kwargs):
        self.commands.append(command)
        return _FakeRunResult(0, b"ENDPOINT cn01:2222\n", b"")

    async def forward_local_port(
        self, host, port, dest_host, dest_port, accept_handler=None
    ):
        self.forwarded.append((host, port, dest_host, dest_port))
        self.accept_handler = accept_handler
        return self.listener


async def test_reprovision_on_route_reuses_connection_without_dial(monkeypatch):
    """The retained connection is re-provisioned; nothing is dialed or closed."""
    import dataclasses

    from compute_mcp.tunnel import RouteTunnel

    target = dataclasses.replace(
        make_target("hal", ["hal"]), provision_command=("provision", "--ensure")
    )
    bucket = {}
    probe = _DrainChannel(bucket)
    bucket[id(probe)] = probe
    conn = _ProvConn(bucket)
    mgr = TunnelManager(SSHConfig(internal_port_min=31610, internal_port_max=31610))

    async def no_dial(*args, **kwargs):
        raise AssertionError("reprovision must not dial the route")

    async def fake_probe(host, port, timeout=8.0):
        return True

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", no_dial)
    monkeypatch.setattr("compute_mcp.tunnel.dial_route", no_dial)
    monkeypatch.setattr("compute_mcp.tunnel.probe", fake_probe)
    monkeypatch.setattr(
        "compute_mcp.tunnel._forwarded_tcp_channels",
        lambda connection: list(bucket.values()),
    )

    tunnel = await mgr.reprovision_on_route(
        target, "hal", 31610, target.transport, conn,
        provision_env={"COMPUTEMCP_SYSTEM": "hal"},
    )

    assert isinstance(tunnel, RouteTunnel)
    assert tunnel.connection is conn
    assert conn.closed is False
    assert conn.commands and "COMPUTEMCP_SYSTEM=hal" in conn.commands[0]
    assert conn.forwarded == [("127.0.0.1", 31610, "cn01", 2222)]
    assert tunnel.provisioned_endpoint == ("cn01", 2222)
    # The accept handler is fenced with this tunnel.
    assert conn.accept_handler("127.0.0.1", 1) is True
    await tunnel.fence_forward()
    assert conn.accept_handler("127.0.0.1", 1) is False
    # The readiness probe's transient channel was awaited before returning.
    assert probe.waited is True
    assert bucket == {}


async def test_reprovision_on_route_error_keeps_connection_open(monkeypatch):
    import dataclasses

    target = dataclasses.replace(
        make_target("hal", ["hal"]), provision_command=("provision",)
    )

    class _FailConn(_ProvConn):
        async def run(self, command, **kwargs):
            return _FakeRunResult(3, b"", b"boom")

    bucket = {}
    conn = _FailConn(bucket)
    mgr = TunnelManager(SSHConfig(internal_port_min=31620, internal_port_max=31620))

    with pytest.raises(TunnelError, match="exited 3"):
        await mgr.reprovision_on_route(
            target, "hal", 31620, target.transport, conn
        )
    # Caller owns the retained connection.
    assert conn.closed is False
    assert conn.forwarded == []


async def test_reprovision_probe_failure_closes_listener_and_keeps_connection(
    monkeypatch,
):
    """A failed readiness probe must not leak the new listener or channel."""
    import dataclasses

    from compute_mcp.tunnel import ForwardError

    target = dataclasses.replace(
        make_target("hal", ["hal"]), provision_command=("provision",)
    )
    bucket = {}
    probe_channel = _DrainChannel(bucket)
    bucket[id(probe_channel)] = probe_channel
    conn = _ProvConn(bucket)
    mgr = TunnelManager(SSHConfig(internal_port_min=31630, internal_port_max=31630))

    async def fake_probe(host, port, timeout=8.0):
        return False

    monkeypatch.setattr("compute_mcp.tunnel.probe", fake_probe)
    monkeypatch.setattr(
        "compute_mcp.tunnel._forwarded_tcp_channels",
        lambda connection: list(bucket.values()),
    )

    with pytest.raises(ForwardError, match="did not establish forwarding"):
        await mgr.reprovision_on_route(
            target, "hal", 31630, target.transport, conn
        )

    assert conn.listener.closed is True
    assert conn.listener.waited is True
    assert probe_channel.closed is True
    assert probe_channel.waited is True
    assert bucket == {}
    # The retained route connection is not closed by the failed forward.
    assert conn.closed is False


class _DelayedCloseChannel:
    def __init__(self, bucket):
        self.bucket = bucket
        self.closed = 0
        self.aborted = False
        self.waited = 0

    def close(self):
        self.closed += 1

    def abort(self):
        self.aborted = True

    async def wait_closed(self):
        self.waited += 1
        if self.waited < 2:
            return
        self.bucket.pop(id(self), None)


async def test_route_tunnel_drain_loops_until_delayed_channel_closes(monkeypatch):
    from compute_mcp.tunnel import RouteTunnel

    target = make_target("hal", ["hal"])
    conn = _ChanConn()
    bucket = {}
    channel = _DelayedCloseChannel(bucket)
    bucket[id(channel)] = channel
    monkeypatch.setattr(
        "compute_mcp.tunnel._forwarded_tcp_channels",
        lambda connection: list(bucket.values()),
    )
    tunnel = RouteTunnel(
        target=target, route="hal", local_port=31631, connection=conn
    )

    await tunnel.drain_forwarded_channels(timeout=1.0)

    assert bucket == {}
    assert channel.closed == 2
    assert channel.waited == 2
    assert channel.aborted is False
    assert conn.closed is False


class _NeverCloseChannel:
    def __init__(self):
        self.closed = False
        self.aborted = False
        self.waited = False

    def close(self):
        self.closed = True

    def abort(self):
        self.aborted = True

    async def wait_closed(self):
        self.waited = True
        await asyncio.Event().wait()


async def test_route_tunnel_drain_aborts_a_channel_that_never_closes(monkeypatch):
    from compute_mcp.tunnel import RouteTunnel

    target = make_target("hal", ["hal"])
    conn = _ChanConn()
    channel = _NeverCloseChannel()
    listener = _FakeListener()
    monkeypatch.setattr(
        "compute_mcp.tunnel._forwarded_tcp_channels",
        lambda connection: [channel],
    )
    tunnel = RouteTunnel(
        target=target,
        route="hal",
        local_port=31632,
        connection=conn,
        forward_listener=listener,
    )

    await tunnel.fence_forward()
    await tunnel.drain_forwarded_channels(timeout=0.05)

    assert channel.closed is True
    assert channel.aborted is True
    assert channel.waited is True
    assert listener.closed is True
    assert conn.closed is False


class _PeerChannel:
    """Forwarded channel exposing asyncssh's TCP peer extra-info fields."""

    def __init__(self, bucket, local_peer, remote_peer):
        self.bucket = bucket
        self.local_peer = local_peer
        self.remote_peer = remote_peer
        self.closed = False
        self.aborted = False
        self.waited = False

    def get_extra_info(self, name):
        return {
            "local_peername": self.local_peer,
            "remote_peername": self.remote_peer,
        }.get(name)

    def close(self):
        self.closed = True

    def abort(self):
        self.aborted = True

    async def wait_closed(self):
        self.waited = True
        self.bucket.pop(id(self), None)


class _HangingListener:
    def __init__(self):
        self.closed = False
        self.calls = 0

    def close(self):
        self.closed = True

    async def wait_closed(self):
        self.calls += 1
        await asyncio.Event().wait()


async def test_sibling_tunnels_same_endpoint_drain_only_owned_channels(monkeypatch):
    from compute_mcp.tunnel import LoginLease, RouteTunnel, _Shared

    target = make_target("hal", ["hal"])
    base_conn = _ChanConn()
    shared = _Shared(base_conn, "hal")
    bucket = {}
    first = _PeerChannel(bucket, ("127.0.0.1", 41001), ("cn7", 2222))
    second = _PeerChannel(bucket, ("127.0.0.1", 41002), ("cn7", 2222))
    bucket[id(first)] = first
    bucket[id(second)] = second
    monkeypatch.setattr(
        "compute_mcp.tunnel._forwarded_tcp_channels",
        lambda connection: list(bucket.values()),
    )
    tunnel_a = RouteTunnel(
        target=target,
        route="hal",
        local_port=31633,
        connection=LoginLease(shared),
        provisioned_endpoint=("cn7", 2222),
        channel_endpoint=("cn7", 2222),
    )
    tunnel_b = RouteTunnel(
        target=target,
        route="hal",
        local_port=31634,
        connection=LoginLease(shared),
        provisioned_endpoint=("cn7", 2222),
        channel_endpoint=("cn7", 2222),
    )
    tunnel_a._tracks_origins = True
    tunnel_b._tracks_origins = True
    assert tunnel_a._accept_forward("127.0.0.1", 41001) is True
    assert tunnel_b._accept_forward("127.0.0.1", 41002) is True

    await tunnel_a.drain_forwarded_channels(timeout=1.0)

    assert first.closed and first.waited
    assert bucket == {id(second): second}
    assert second.closed is False and second.waited is False
    # A sibling with no accepted connection must not claim this channel just
    # because it shares the same remote endpoint.
    tunnel_c = RouteTunnel(
        target=target,
        route="hal",
        local_port=31635,
        connection=LoginLease(shared),
        provisioned_endpoint=("cn7", 2222),
        channel_endpoint=("cn7", 2222),
    )
    tunnel_c._tracks_origins = True
    await tunnel_c.drain_forwarded_channels(timeout=1.0)
    assert bucket == {id(second): second}
    assert second.closed is False


class _RemoteOnlyChannel(_PeerChannel):
    def get_extra_info(self, name):
        if name == "local_peername":
            return None
        return super().get_extra_info(name)


async def test_origin_tracking_falls_back_when_local_peername_unavailable(
    monkeypatch,
):
    from compute_mcp.tunnel import RouteTunnel

    target = make_target("hal", ["hal"])
    bucket = {}
    channel = _RemoteOnlyChannel(bucket, ("127.0.0.1", 41999), ("cn7", 2222))
    bucket[id(channel)] = channel
    monkeypatch.setattr(
        "compute_mcp.tunnel._forwarded_tcp_channels",
        lambda connection: list(bucket.values()),
    )
    tunnel = RouteTunnel(
        target=target,
        route="hal",
        local_port=31639,
        connection=_ChanConn(),
        channel_endpoint=("cn7", 2222),
    )
    tunnel._tracks_origins = True
    assert tunnel._accept_forward("127.0.0.1", 44001) is True

    await tunnel.drain_forwarded_channels(timeout=1.0)

    assert channel.closed and channel.waited
    assert bucket == {}


async def test_shared_login_drains_channels_without_provisioned_endpoint(monkeypatch):
    from compute_mcp.tunnel import LoginLease, RouteTunnel, _Shared

    target = make_target("hal", ["hal"])
    shared = _Shared(_ChanConn(), "hal")
    bucket = {}
    channel = _PeerChannel(bucket, ("127.0.0.1", 42001), ("10.0.0.4", 2244))
    bucket[id(channel)] = channel
    monkeypatch.setattr(
        "compute_mcp.tunnel._forwarded_tcp_channels",
        lambda connection: list(bucket.values()),
    )
    tunnel = RouteTunnel(
        target=target,
        route="hal",
        local_port=31636,
        connection=LoginLease(shared),
    )
    assert tunnel.provisioned_endpoint is None

    await tunnel.drain_forwarded_channels(timeout=1.0)

    assert channel.closed and channel.waited
    assert bucket == {}


async def test_drain_skips_listener_wait_when_no_channels():
    from compute_mcp.tunnel import RouteTunnel

    target = make_target("hal", ["hal"])
    listener = _HangingListener()
    tunnel = RouteTunnel(
        target=target,
        route="hal",
        local_port=31637,
        connection=_ChanConn(),
        forward_listener=listener,
    )

    await asyncio.wait_for(tunnel.drain_forwarded_channels(timeout=0.05), 0.5)

    assert listener.calls == 0


async def test_drain_waits_for_channel_opening_after_accept(monkeypatch):
    from compute_mcp.tunnel import RouteTunnel

    target = make_target("hal", ["hal"])
    bucket = {}
    monkeypatch.setattr(
        "compute_mcp.tunnel._forwarded_tcp_channels",
        lambda connection: list(bucket.values()),
    )
    tunnel = RouteTunnel(
        target=target,
        route="hal",
        local_port=31640,
        connection=_ChanConn(),
    )
    tunnel._tracks_origins = True
    assert tunnel._accept_forward("127.0.0.1", 45001) is True

    drain = asyncio.create_task(tunnel.drain_forwarded_channels(timeout=1.0))
    await asyncio.sleep(0.05)
    assert not drain.done()

    channel = _PeerChannel(bucket, ("127.0.0.1", 45001), ("cn7", 2222))
    bucket[id(channel)] = channel
    await asyncio.wait_for(drain, 0.5)

    assert channel.closed and channel.waited
    assert bucket == {}


async def test_wait_forward_idle_waits_for_pending_origin(monkeypatch):
    from compute_mcp.tunnel import RouteTunnel

    target = make_target("hal", ["hal"])
    bucket = {}
    monkeypatch.setattr(
        "compute_mcp.tunnel._forwarded_tcp_channels",
        lambda connection: list(bucket.values()),
    )
    tunnel = RouteTunnel(
        target=target,
        route="hal",
        local_port=31641,
        connection=_ChanConn(),
    )
    tunnel._tracks_origins = True
    assert tunnel._accept_forward("127.0.0.1", 45002) is True
    loop = asyncio.get_running_loop()
    started = loop.time()

    idle = asyncio.create_task(tunnel.wait_forward_idle(timeout=1.0))
    await asyncio.sleep(0.1)
    assert not idle.done()

    channel = _PeerChannel(bucket, ("127.0.0.1", 45002), ("cn7", 2222))
    bucket[id(channel)] = channel
    await asyncio.wait_for(idle, 0.5)

    assert channel.waited is True
    assert loop.time() - started >= 0.1


async def test_reused_origin_port_is_not_claimed_after_channel_closes(
    monkeypatch,
):
    from compute_mcp.tunnel import RouteTunnel

    target = make_target("hal", ["hal"])
    bucket = {}
    monkeypatch.setattr(
        "compute_mcp.tunnel._forwarded_tcp_channels",
        lambda connection: list(bucket.values()),
    )
    tunnel_a = RouteTunnel(
        target=target,
        route="hal",
        local_port=31642,
        connection=_ChanConn(),
        channel_endpoint=("cn7", 2222),
    )
    tunnel_b = RouteTunnel(
        target=target,
        route="hal",
        local_port=31643,
        connection=_ChanConn(),
        channel_endpoint=("cn7", 2222),
    )
    tunnel_a._tracks_origins = True
    tunnel_b._tracks_origins = True
    origin = ("127.0.0.1", 45003)
    assert tunnel_a._accept_forward(*origin) is True
    first = _PeerChannel(bucket, origin, ("cn7", 2222))
    bucket[id(first)] = first
    assert tunnel_a._forwarded_channels() == [first]

    # First channel closes before A drains, then the client port is reused by
    # a sibling tunnel's channel.
    bucket.clear()
    assert tunnel_b._accept_forward(*origin) is True
    second = _PeerChannel(bucket, origin, ("cn7", 2222))
    bucket[id(second)] = second

    await tunnel_a.drain_forwarded_channels(timeout=1.0)

    assert second.closed is False and second.waited is False
    assert bucket == {id(second): second}


async def test_expired_pending_origin_cannot_claim_sibling_channel(monkeypatch):
    from compute_mcp.tunnel import RouteTunnel

    target = make_target("hal", ["hal"])
    bucket = {}
    origin = ("127.0.0.1", 45004)
    channel = _PeerChannel(bucket, origin, ("cn7", 2222))
    bucket[id(channel)] = channel
    monkeypatch.setattr(
        "compute_mcp.tunnel._forwarded_tcp_channels",
        lambda connection: list(bucket.values()),
    )
    tunnel_a = RouteTunnel(
        target=target,
        route="hal",
        local_port=31644,
        connection=_ChanConn(),
        channel_endpoint=("cn7", 2222),
    )
    tunnel_b = RouteTunnel(
        target=target,
        route="hal",
        local_port=31645,
        connection=_ChanConn(),
        channel_endpoint=("cn7", 2222),
    )
    tunnel_a._tracks_origins = True
    tunnel_b._tracks_origins = True
    assert tunnel_a._accept_forward(*origin) is True
    assert tunnel_b._accept_forward(*origin) is True
    tunnel_a._pending_origin_times[origin] -= 10.0

    # The sibling channel exists on the first check; expiry must still run
    # before origin matching so tunnel A cannot claim or close it.
    assert tunnel_a._forwarded_channels() == []
    assert tunnel_a._pending_origins == set()
    await tunnel_a.drain_forwarded_channels(timeout=1.0)

    assert channel.closed is False and channel.aborted is False
    assert channel.waited is False
    assert bucket == {id(channel): channel}


async def test_drain_bounds_total_time_including_listener_wait(monkeypatch):
    from compute_mcp.tunnel import RouteTunnel

    target = make_target("hal", ["hal"])
    bucket = {}
    channel = _PeerChannel(bucket, ("127.0.0.1", 43001), ("cn7", 2222))
    bucket[id(channel)] = channel
    monkeypatch.setattr(
        "compute_mcp.tunnel._forwarded_tcp_channels",
        lambda connection: list(bucket.values()),
    )
    listener = _HangingListener()
    tunnel = RouteTunnel(
        target=target,
        route="hal",
        local_port=31638,
        connection=_ChanConn(),
        forward_listener=listener,
    )
    loop = asyncio.get_running_loop()
    started = loop.time()

    await tunnel.drain_forwarded_channels(timeout=0.1)

    assert channel.closed and bucket == {}
    assert listener.calls == 1
    assert loop.time() - started < 0.5


class _JobForwardConn:
    """Connection stand-in for direct per-job forward tests."""

    def __init__(self):
        self._channels = {}
        self._closed = False
        self.listeners = []

    def is_closed(self):
        return self._closed

    def close(self):
        self._closed = True

    async def wait_closed(self):
        return None

    async def forward_local_port(
        self, host, port, dest_host, dest_port, accept_handler=None
    ):
        listener = _FakeListener()
        self.listeners.append((port, listener))
        return listener


async def test_forward_job_stale_generation_does_not_retire_newer_forward():
    target = make_target("t", ("route",))
    conn = _JobForwardConn()
    reserved = set()
    released = []
    ports = iter([40001, 40002])

    def allocate():
        port = next(ports)
        reserved.add(port)
        return port

    def release(port):
        reserved.discard(port)
        released.append(port)

    tunnel = JobRouteTunnel(
        target=target,
        route="route",
        connection=conn,
        mux=None,
        generation=2,
        _allocate_port=allocate,
        _release_port=release,
    )

    _, local_two = await tunnel.forward_job("A", "h", 1111, generation=2)
    newer_listener = conn.listeners[0][1]
    with pytest.raises(TunnelError, match="stale"):
        await tunnel.forward_job("A", "h", 2222, generation=1)

    assert local_two == 40001
    assert ("A", 2) in tunnel._forwards
    assert newer_listener.closed is False
    assert reserved == {40001}
    assert released == []

    _, local_three = await tunnel.forward_job("A", "h", 3333, generation=3)
    assert local_three == 40002
    assert ("A", 2) not in tunnel._forwards
    assert ("A", 3) in tunnel._forwards
    assert newer_listener.closed is True
    assert reserved == {40002}
    assert released == [40001]


@pytest.mark.parametrize("exc_type", [asyncio.CancelledError, RuntimeError])
async def test_forward_job_releases_reserved_port_on_non_oserror(exc_type):
    target = make_target("t", ("route",))

    class FailingConn(_JobForwardConn):
        async def forward_local_port(
            self, host, port, dest_host, dest_port, accept_handler=None
        ):
            raise exc_type("forward failed")

    reserved = set()
    released = []

    def allocate():
        reserved.add(40010)
        return 40010

    tunnel = JobRouteTunnel(
        target=target,
        route="route",
        connection=FailingConn(),
        mux=None,
        generation=1,
        _allocate_port=allocate,
        _release_port=lambda port: (
            reserved.discard(port), released.append(port)
        ),
    )

    with pytest.raises(exc_type):
        await tunnel.forward_job("A", "h", 1111, generation=1)

    assert reserved == set()
    assert released == [40010]


async def test_retire_forward_releases_reserved_port_when_cancelled():
    target = make_target("t", ("route",))
    released = []

    class CancellingForward:
        local_port = 40011
        calls = 0

        async def fence_forward(self):
            pass

        async def drain_forwarded_channels(self, timeout=5.0):
            self.calls += 1
            if self.calls == 1:
                raise asyncio.CancelledError()

    tunnel = JobRouteTunnel(
        target=target,
        route="route",
        connection=_JobForwardConn(),
        mux=None,
        _release_port=lambda port: released.append(port),
    )

    with pytest.raises(asyncio.CancelledError):
        await tunnel._retire_forward(("A", 0), CancellingForward())

    assert released == [40011]


async def test_forward_job_cleans_remaining_stales_on_cancel_during_retire():
    target = make_target("t", ("route",))
    released = []

    class CancellingForward:
        def __init__(self, local_port):
            self.local_port = local_port
            self.calls = 0

        async def fence_forward(self):
            pass

        async def drain_forwarded_channels(self, timeout=5.0):
            self.calls += 1
            if self.calls == 1:
                raise asyncio.CancelledError()

    class CleanForward:
        def __init__(self, local_port):
            self.local_port = local_port
            self.fenced = False
            self.drained = False

        async def fence_forward(self):
            self.fenced = True

        async def drain_forwarded_channels(self):
            self.drained = True

    tunnel = JobRouteTunnel(
        target=target,
        route="route",
        connection=_JobForwardConn(),
        mux=None,
        _release_port=lambda port: released.append(port),
    )
    remaining = CleanForward(40021)
    tunnel._forwards[("A", 1)] = CancellingForward(40020)
    tunnel._forwards[("A", 2)] = remaining

    with pytest.raises(asyncio.CancelledError):
        await tunnel.forward_job("A", "h", 1111, generation=3)

    assert tunnel._forwards == {}
    assert remaining.fenced is True
    assert remaining.drained is True
    assert released == [40020, 40021]


async def test_forward_job_cleanup_preserves_unfinished_retire_entries():
    target = make_target("t", ("route",))
    released = []

    class CancellingForward:
        def __init__(self, local_port):
            self.local_port = local_port

        async def fence_forward(self):
            raise asyncio.CancelledError()

        async def drain_forwarded_channels(self):
            pass

    class FailingCleanForward:
        def __init__(self, local_port):
            self.local_port = local_port

        async def fence_forward(self):
            raise RuntimeError("cleanup failed")

        async def drain_forwarded_channels(self):
            pass

    tunnel = JobRouteTunnel(
        target=target,
        route="route",
        connection=_JobForwardConn(),
        mux=None,
        _release_port=lambda port: released.append(port),
    )
    cancelling = CancellingForward(40030)
    failing = FailingCleanForward(40031)
    tunnel._forwards[("A", 1)] = cancelling
    tunnel._forwards[("A", 2)] = failing
    tunnel._port_owners[40030] = cancelling
    tunnel._port_owners[40031] = failing

    with pytest.raises(asyncio.CancelledError):
        await tunnel.forward_job("A", "h", 1111, generation=3)

    # An unfinished retirement stays tracked with its port reservation so a
    # reused port cannot be stolen by another job.
    assert tunnel._forwards == {("A", 1): cancelling, ("A", 2): failing}
    assert tunnel._port_owners[40030] is cancelling
    assert tunnel._port_owners[40031] is failing
    assert released == []


@pytest.mark.parametrize("status", [124, 137])
async def test_close_timeout_reports_target_operation_and_deadline(status):
    import dataclasses

    target = dataclasses.replace(
        make_target("hal", ["hal"]),
        close_command=("false",),
        close_command_timeout=45,
    )

    class TimedOutRoute:
        async def run(self, command, **kwargs):
            return _FakeRunResult(status, b"", b"")

    with pytest.raises(TunnelError, match="target hal: close_command.*timeout limit: 45s"):
        await TunnelManager(SSHConfig()).run_close_command(
            target, "hal", connection=TimedOutRoute(),
        )


# ---------------------------------------------------------------------------
# Job-scoped single-channel mux route (T5)
# ---------------------------------------------------------------------------

def test_mux_helper_argv_points_at_the_deployed_helper():
    target = make_target("t", ("route",))
    argv = mux_helper_argv(target, "/home/agent/cfg")
    # No registry argument: every OPEN names its relay endpoint.
    assert argv == ("python3", "/home/agent/cfg/computemcp-mux.py")


async def test_open_job_route_runs_the_helper_from_the_resolved_bundle_dir(
    monkeypatch,
):
    """``$HOME`` in the deploy dir is resolved before it is quoted.

    The helper argv is shell-quoted, so an unresolved ``$HOME`` reached
    Python literally and the helper exited before the version handshake.
    """
    target = dataclasses.replace(
        make_target("t", ("route",)),
        job_transport="mux",
        bundle=BundleConfig(source="computemcp-container", deploy_dir="$HOME/cmcp"),
    )
    conn = _FakeConn(("login", 22))
    started = []
    deployed = []

    class FakeMux:
        def __init__(self, connection, helper_argv, **kwargs):
            started.append(tuple(helper_argv))
            self.connection = connection

        async def start(self):
            return 2

        def is_alive(self):
            return True

        async def close(self):
            pass

    async def fake_deploy(connection, target_):
        deployed.append((connection, target_.bundle.deploy_dir))
        return "/data/home2/agent/cmcp"

    monkeypatch.setattr("compute_mcp.tunnel.RouteMuxTransport", FakeMux)
    monkeypatch.setattr(
        "compute_mcp.tunnel.bundle_module.ensure_deployed", fake_deploy
    )
    mgr = TunnelManager(SSHConfig())
    await mgr.open_job_route(target, "route", connection=conn, provision=False)
    assert deployed == [(conn, "$HOME/cmcp")]
    assert started == [("python3", "/data/home2/agent/cmcp/computemcp-mux.py")]
    command = shlex.join(started[0])
    assert "$HOME" not in command


async def test_open_job_route_resolves_symbolic_host_home_before_max_sessions_one_mux(
    monkeypatch,
):
    """Resolve symbolic host_home on the route before the helper occupies it."""
    target = dataclasses.replace(
        make_target("t", ("route",)),
        job_transport="mux",
        container=ContainerConfig(
            runtime="apptainer",
            host_home="$HOME/computemcp-homes/rosi/home",
        ),
        bundle=BundleConfig(
            source="computemcp-container", deploy_dir="/scratch/operator/bundle"
        ),
    )
    from compute_mcp import bundle as bundle_module

    home_command = bundle_module.HOME_COMMAND
    commands = []
    after_start = []
    deployed = []

    class MaxSessionsOneConn(_FakeConn):
        def __init__(self, addr):
            super().__init__(addr)
            self.mux_started = False

        async def run(self, command, **kwargs):
            commands.append(command)
            if self.mux_started:
                after_start.append(command)
                raise RuntimeError("MaxSessions=1 route already has mux")
            if command == home_command:
                return _FakeRunResult(0, b"/home/rosi\n", b"")
            return _FakeRunResult(1, b"", b"")

    conn = MaxSessionsOneConn(("login", 22))

    class FakeMux:
        def __init__(self, connection, helper_argv, **kwargs):
            self.connection = connection
            self.helper_argv = helper_argv

        async def start(self):
            conn.mux_started = True
            return 3

        def is_alive(self):
            return True

        async def close(self):
            pass

    async def fake_deploy(connection, target_, **kwargs):
        deployed.append((connection, kwargs.get("remote_home")))
        return "/scratch/operator/bundle"

    monkeypatch.setattr("compute_mcp.tunnel.RouteMuxTransport", FakeMux)
    monkeypatch.setattr(
        "compute_mcp.tunnel.bundle_module.ensure_deployed", fake_deploy
    )
    mgr = TunnelManager(SSHConfig())
    tunnel = await mgr.open_job_route(
        target, "route", connection=conn, provision=False
    )
    assert tunnel.account_home == "/home/rosi"
    assert commands[0] == home_command
    assert commands.count(home_command) == 1
    assert deployed == [(conn, "/home/rosi")]
    assert after_start == []


async def test_open_job_route_symbolic_host_home_probe_failure_stays_unresolved(
    monkeypatch,
):
    """A failed route home probe keeps the tunnel fail-closed (None)."""
    from compute_mcp import bundle as bundle_module

    target = dataclasses.replace(
        make_target("t", ("route",)),
        job_transport="mux",
        container=ContainerConfig(
            runtime="apptainer",
            host_home="$HOME/computemcp-homes/rosi/home",
        ),
        bundle=BundleConfig(
            source="computemcp-container", deploy_dir="$HOME/cmcp"
        ),
    )

    class FailingHomeConn(_FakeConn):
        async def run(self, command, **kwargs):
            if command == bundle_module.HOME_COMMAND:
                return _FakeRunResult(1, b"", b"probe failed")
            return _FakeRunResult(1, b"", b"")

    conn = FailingHomeConn(("login", 22))

    class FakeMux:
        def __init__(self, connection, helper_argv, **kwargs):
            pass

        async def start(self):
            return 3

        def is_alive(self):
            return True

        async def close(self):
            pass

    async def fake_deploy(connection, target_, **kwargs):
        return "/home/rosi/cmcp"

    monkeypatch.setattr("compute_mcp.tunnel.RouteMuxTransport", FakeMux)
    monkeypatch.setattr(
        "compute_mcp.tunnel.bundle_module.ensure_deployed", fake_deploy
    )
    mgr = TunnelManager(SSHConfig())
    tunnel = await mgr.open_job_route(
        target, "route", connection=conn, provision=False
    )
    assert tunnel.account_home is None


async def test_open_job_route_provision_symbolic_host_home_passes_resolved_home(
    monkeypatch,
):
    """provision=True forwards the route HOME into provision/bundle deploy."""
    from compute_mcp import bundle as bundle_module

    target = dataclasses.replace(
        make_target("t", ("route",)),
        provision_command=("provision",),
        container=ContainerConfig(
            runtime="apptainer",
            host_home="$HOME/computemcp-homes/rosi/home",
        ),
        bundle=BundleConfig(
            source="computemcp-container", deploy_dir="$HOME/cmcp"
        ),
    )
    commands = []

    class ProvisionConn(_FakeConn):
        async def run(self, command, **kwargs):
            commands.append(command)
            if command == bundle_module.HOME_COMMAND:
                return _FakeRunResult(0, b"/home/rosi\n", b"")
            if command.startswith("test -f "):
                return _FakeRunResult(0, b"", b"")
            if command.endswith("bash -c provision"):
                return _FakeRunResult(0, b"cn7:4321\n", b"")
            return _FakeRunResult(1, b"", b"")

    conn = ProvisionConn(("login", 22))
    mgr = TunnelManager(SSHConfig())
    original_provision = mgr._provision_on_connection
    seen = {}

    async def provision_spy(*args, **kwargs):
        seen.update(kwargs)
        return await original_provision(*args, **kwargs)

    monkeypatch.setattr(mgr, "_provision_on_connection", provision_spy)
    tunnel = await mgr.open_job_route(
        target, "route", connection=conn, provision=True
    )
    try:
        assert seen.get("resolved_home") == "/home/rosi"
        assert tunnel.account_home == "/home/rosi"
        assert tunnel.deploy_dir == "/home/rosi/cmcp"
        assert tunnel.provisioned_endpoint == ("cn7", 4321)
        # The route-open probe is reused by production ensure_deployed.
        assert commands.count(bundle_module.HOME_COMMAND) == 1
        provision_index = next(
            index
            for index, command in enumerate(commands)
            if command.endswith("bash -c provision")
        )
        assert commands.index(bundle_module.HOME_COMMAND) < provision_index
    finally:
        await tunnel.stop(close_connection=False)


async def test_open_job_route_provision_symbolic_home_probe_failure_aborts_early(
    monkeypatch,
):
    """Unresolved symbolic HOME aborts in production deploy before remote ops."""
    from compute_mcp import bundle as bundle_module

    target = dataclasses.replace(
        make_target("t", ("route",)),
        provision_command=("provision",),
        container=ContainerConfig(
            runtime="apptainer",
            host_home="$HOME/computemcp-homes/rosi/home",
        ),
        bundle=BundleConfig(
            source="computemcp-container", deploy_dir="$HOME/cmcp"
        ),
    )
    commands = []

    class FailingHomeConn(_FakeConn):
        async def run(self, command, **kwargs):
            commands.append(command)
            if command == bundle_module.HOME_COMMAND:
                return _FakeRunResult(1, b"", b"probe failed")
            raise AssertionError(f"unexpected remote operation: {command!r}")

    sftp_calls = []

    def forbidden_sftp(*args, **kwargs):
        sftp_calls.append(args)
        raise AssertionError("probe failure must abort before SFTP")

    monkeypatch.setattr(bundle_module, "_sftp_client", forbidden_sftp)
    conn = FailingHomeConn(("login", 22))
    mgr = TunnelManager(SSHConfig())
    with pytest.raises(
        TunnelError, match="could not resolve the remote home directory"
    ):
        await mgr.open_job_route(
            target, "route", connection=conn, provision=True
        )
    assert commands == [
        bundle_module.HOME_COMMAND,
        bundle_module.HOME_COMMAND,
    ]
    assert sftp_calls == []


async def test_open_job_route_direct_deploys_bundle_without_helper(monkeypatch):
    """Direct job transport deploys stage files but starts no mux helper."""
    target = dataclasses.replace(
        make_target("t", ("route",)),
        bundle=BundleConfig(source="computemcp-container", deploy_dir="$HOME/cmcp"),
    )
    assert target.job_transport == "direct"
    conn = _FakeConn(("login", 22))
    deployed = []

    class NoMux:
        def __init__(self, *args, **kwargs):
            raise AssertionError("direct job transport must not start mux")

    async def fake_deploy(connection, target_):
        deployed.append((connection, target_.bundle.deploy_dir))
        return "/data/home2/agent/cmcp"

    monkeypatch.setattr("compute_mcp.tunnel.RouteMuxTransport", NoMux)
    monkeypatch.setattr(
        "compute_mcp.tunnel.bundle_module.ensure_deployed", fake_deploy
    )
    mgr = TunnelManager(SSHConfig())
    tunnel = await mgr.open_job_route(target, "route", connection=conn, provision=False)
    assert isinstance(tunnel, JobRouteTunnel)
    assert tunnel.is_direct and tunnel.mux is None
    assert tunnel.connection is conn
    assert deployed == [(conn, "$HOME/cmcp")]


async def test_open_job_route_containerless_minimal_stub_deploys_inspection_bundle(
    monkeypatch,
):
    """A containerless inspection-only stub opens the route and deploys the
    fixed helper bundle without any container runtime or provision hook."""
    target = dataclasses.replace(
        make_target("min-stub", ("route",)),
        container=None,
        host_key_sha256=None,
        bundle=BundleConfig(
            source="computemcp-container",
            deploy_dir="$HOME/computemcp/bundle",
        ),
    )
    assert target.container is None
    conn = _FakeConn(("login", 22))
    deployed = []

    class NoMux:
        def __init__(self, *args, **kwargs):
            raise AssertionError("minimal direct route must not start mux")

    async def fake_deploy(connection, target_):
        deployed.append((connection, target_.bundle.deploy_dir))
        return "/data/home2/agent/computemcp/bundle"

    async def forbidden_provision(*args, **kwargs):
        raise AssertionError("minimal route deployment must not provision")

    monkeypatch.setattr("compute_mcp.tunnel.RouteMuxTransport", NoMux)
    monkeypatch.setattr(
        "compute_mcp.tunnel.bundle_module.ensure_deployed", fake_deploy
    )
    mgr = TunnelManager(SSHConfig())
    monkeypatch.setattr(mgr, "_provision_on_connection", forbidden_provision)
    tunnel = await mgr.open_job_route(
        target, "route", connection=conn, provision=False
    )
    assert isinstance(tunnel, JobRouteTunnel)
    assert tunnel.is_direct and tunnel.mux is None
    assert tunnel.deploy_dir == "/data/home2/agent/computemcp/bundle"
    assert deployed == [(conn, "$HOME/computemcp/bundle")]


async def test_open_job_route_without_argv_needs_a_bundle():
    target = dataclasses.replace(make_target("t", ("route",)), job_transport="mux")
    mgr = TunnelManager(SSHConfig())
    with pytest.raises(TunnelError, match="needs a bundle"):
        await mgr.open_job_route(
            target, "route", connection=_FakeConn(("login", 22)), provision=False
        )


async def test_open_job_route_reuses_supplied_connection(monkeypatch):
    """A supplied authenticated route is never redialed or provisioned again."""
    target = dataclasses.replace(make_target("t", ("route",)), job_transport="mux")
    conn = _FakeConn(("login", 22))
    started = []

    class FakeMux:
        def __init__(self, connection, helper_argv, **kwargs):
            started.append((connection, tuple(helper_argv)))
            self.closed = False
            self.connection = connection

        async def start(self):
            return 1

        def is_alive(self):
            return True

        async def close(self):
            self.closed = True

    async def fail_dial(*args, **kwargs):
        raise AssertionError("open_job_route must not redial a supplied connection")

    monkeypatch.setattr("compute_mcp.tunnel.RouteMuxTransport", FakeMux)
    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fail_dial)
    mgr = TunnelManager(SSHConfig())
    tunnel = await mgr.open_job_route(
        target,
        "route",
        helper_argv=("python3", "/x/computemcp-mux.py"),
        generation=4,
        connection=conn,
        provision=False,
    )
    assert isinstance(tunnel, JobRouteTunnel)
    assert tunnel.connection is conn
    assert tunnel.generation == 4
    assert tunnel.is_current(4)
    assert not tunnel.is_current(5)
    assert started == [(conn, ("python3", "/x/computemcp-mux.py"))]


async def test_job_route_stop_closes_transport_and_keeps_by_default_route():
    target = make_target("t", ("route",))
    conn = _FakeConn(("login", 22))
    closed = []

    class FakeMux:
        def __init__(self, connection, helper_argv, **kwargs):
            self.connection = connection

        async def close(self):
            closed.append("mux")

        def is_alive(self):
            return True

    tunnel = JobRouteTunnel(
        target=target,
        route="route",
        connection=conn,
        mux=FakeMux(conn, ("h",)),
        generation=1,
    )
    await tunnel.close_transport()
    assert closed == ["mux"]
    assert conn.is_closed() is False
    await tunnel.stop()
    assert closed == ["mux", "mux"]
    assert conn.is_closed() is True


def test_slurm_ops_helper_argv_points_at_the_fixed_typed_helper():
    target = make_target("t", ("route",))
    argv = slurm_ops_helper_argv(target, "/home/agent/cfg")
    assert argv == (
        "python3",
        "/home/agent/cfg/computemcp-slurm-ops.py",
    )
    assert "--registry" not in argv


async def test_open_job_route_records_resolved_deploy_dir_for_typed_transport(
    monkeypatch,
):
    target = dataclasses.replace(
        make_target("t", ("route",)),
        job_transport="mux",
        bundle=BundleConfig(source="computemcp-container", deploy_dir="$HOME/cmcp"),
    )
    conn = _FakeConn(("login", 22))
    started = []

    class FakeMux:
        def __init__(self, connection, helper_argv, **kwargs):
            started.append(tuple(helper_argv))
            self.connection = connection

        async def start(self):
            return 3

        def is_alive(self):
            return True

        async def close(self):
            pass

    async def fake_deploy(connection, target_):
        return "/data/home2/agent/cmcp"

    monkeypatch.setattr("compute_mcp.tunnel.RouteMuxTransport", FakeMux)
    monkeypatch.setattr(
        "compute_mcp.tunnel.bundle_module.ensure_deployed", fake_deploy
    )
    mgr = TunnelManager(SSHConfig())
    tunnel = await mgr.open_job_route(
        target, "route", connection=conn, provision=False
    )
    assert tunnel.deploy_dir == "/data/home2/agent/cmcp"
    assert started == [("python3", "/data/home2/agent/cmcp/computemcp-mux.py")]
    assert slurm_ops_helper_argv(target, tunnel.deploy_dir) == (
        "python3",
        "/data/home2/agent/cmcp/computemcp-slurm-ops.py",
    )


async def test_open_job_route_direct_records_resolved_deploy_dir(monkeypatch):
    target = dataclasses.replace(
        make_target("t", ("route",)),
        bundle=BundleConfig(source="computemcp-container", deploy_dir="$HOME/cmcp"),
    )
    assert target.job_transport == "direct"
    conn = _FakeConn(("login", 22))

    async def fake_deploy(connection, target_):
        return "/data/home2/agent/cmcp"

    class NoMux:
        def __init__(self, *args, **kwargs):
            raise AssertionError("direct job transport must not start mux")

    monkeypatch.setattr("compute_mcp.tunnel.RouteMuxTransport", NoMux)
    monkeypatch.setattr(
        "compute_mcp.tunnel.bundle_module.ensure_deployed", fake_deploy
    )
    mgr = TunnelManager(SSHConfig())
    tunnel = await mgr.open_job_route(
        target, "route", connection=conn, provision=False
    )
    assert tunnel.deploy_dir == "/data/home2/agent/cmcp"
    assert tunnel.is_direct
    assert slurm_ops_helper_argv(target, tunnel.deploy_dir) == (
        "python3",
        "/data/home2/agent/cmcp/computemcp-slurm-ops.py",
    )


async def test_dial_route_wraps_key_encryption_error_and_closes_jump(
    monkeypatch,
):
    """A wrong key passphrase on the final hop must not leak the jump hop."""
    import asyncssh

    jump_info = _hop("jump_alias")
    route_info = _hop("hal", jumps=(jump_info,))

    async def fake_resolve(alias, ssh, _seen=None):
        assert alias == "hal"
        return route_info

    jump_conn = _FakeConn(("jump", 22))
    dialed = []

    async def fake_dial_hop(info, **kwargs):
        dialed.append((info["alias"], kwargs.get("tunnel")))
        if info["alias"] == "jump_alias":
            return jump_conn
        assert kwargs["tunnel"] is jump_conn
        raise asyncssh.KeyEncryptionError("wrong passphrase for OpenSSH key")

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)
    monkeypatch.setattr("compute_mcp.tunnel._dial_hop", fake_dial_hop)

    mgr = TunnelManager(SSHConfig())
    target = make_target("hal", ["hal"])
    with pytest.raises(
        TunnelError, match="route 'hal' connection failed:.*wrong passphrase"
    ) as error:
        await mgr._dial_route(target, "hal", None, None, None)

    assert dialed == [("jump_alias", None), ("hal", jump_conn)]
    assert jump_conn.is_closed()
    assert isinstance(error.value.__cause__, asyncssh.KeyEncryptionError)


@pytest.mark.parametrize("phase", ["provision", "bundle", "manifest", "mux"])
async def test_open_job_route_cancellation_cleans_owned_connection(
    monkeypatch, phase
):
    """Cancellation in any awaited setup phase closes the owned connection."""
    entered = asyncio.Event()

    async def block(*args, **kwargs):
        entered.set()
        await asyncio.Event().wait()

    target = make_target("t", ("route",))
    conn = _FakeConn(("login", 22))
    muxes = []

    async def fake_deploy(*args, **kwargs):
        return "/remote/bundle"

    if phase == "provision":
        target = dataclasses.replace(target, provision_command=("provision",))
    elif phase == "bundle":
        target = dataclasses.replace(
            target,
            bundle=BundleConfig(
                source="computemcp-container", deploy_dir="$HOME/cmcp"
            ),
        )
        monkeypatch.setattr(
            "compute_mcp.tunnel.bundle_module.ensure_deployed", block
        )
    elif phase == "manifest":
        target = dataclasses.replace(
            target,
            job_transport="mux",
            bundle=BundleConfig(
                source="computemcp-container", deploy_dir="$HOME/cmcp"
            ),
        )
        monkeypatch.setattr(
            "compute_mcp.tunnel.bundle_module.ensure_deployed", fake_deploy
        )
        monkeypatch.setattr(
            "compute_mcp.tunnel.bundle_module.read_deployed_manifest", block
        )
    else:
        target = dataclasses.replace(target, job_transport="mux")

        class BlockingMux:
            def __init__(self, *args, **kwargs):
                muxes.append(self)
                self.closed = False

            async def start(self):
                entered.set()
                await asyncio.Event().wait()

            def is_alive(self):
                return True

            async def close(self):
                self.closed = True

        monkeypatch.setattr(
            "compute_mcp.tunnel.RouteMuxTransport", BlockingMux
        )

    mgr = TunnelManager(SSHConfig())

    async def fake_open_route(*args, **kwargs):
        return conn

    monkeypatch.setattr(mgr, "open_route_connection", fake_open_route)
    if phase == "provision":
        monkeypatch.setattr(mgr, "_provision_on_connection", block)

    kwargs = {"helper_argv": ("python3", "/x/computemcp-mux.py")} if phase == "mux" else {}
    task = asyncio.create_task(
        mgr.open_job_route(
            target,
            "route",
            provision=phase == "provision",
            **kwargs,
        )
    )
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert conn.is_closed()
    if phase == "mux":
        assert muxes and muxes[0].closed


async def test_open_job_route_cancellation_releases_owned_login_lease(
    monkeypatch,
):
    """A cancelled owner must release its LoginLease and close a sole login."""
    entered = asyncio.Event()

    async def block(*args, **kwargs):
        entered.set()
        await asyncio.Event().wait()

    target = dataclasses.replace(
        make_target("t", ("route",)),
        login="shared-login",
        provision_command=("provision",),
    )
    conn = _FakeConn(("login", 22))
    mgr = TunnelManager(SSHConfig())

    async def fake_dial_route(*args, **kwargs):
        return conn

    monkeypatch.setattr(mgr, "_dial_route", fake_dial_route)
    monkeypatch.setattr(mgr, "_provision_on_connection", block)

    task = asyncio.create_task(mgr.open_job_route(target, "route"))
    await entered.wait()
    assert "shared-login" in mgr._logins
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert conn.is_closed()
    assert mgr._logins["shared-login"].closed
    assert mgr._live_login(target) is None


async def test_open_job_route_cancellation_keeps_supplied_connection(
    monkeypatch,
):
    """A caller-supplied connection is never closed, even on cancellation."""
    entered = asyncio.Event()

    async def block(*args, **kwargs):
        entered.set()
        await asyncio.Event().wait()

    target = dataclasses.replace(
        make_target("t", ("route",)), provision_command=("provision",)
    )
    conn = _FakeConn(("login", 22))
    mgr = TunnelManager(SSHConfig())
    monkeypatch.setattr(mgr, "_provision_on_connection", block)

    task = asyncio.create_task(
        mgr.open_job_route(target, "route", connection=conn)
    )
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert not conn.is_closed()


async def test_forward_job_cancellation_releases_reserved_port():
    entered = asyncio.Event()

    class BlockingConn(_FakeConn):
        async def forward_local_port(self, host, port, dest_host, dest_port):
            entered.set()
            await asyncio.Event().wait()

    port = _free_port_block(1)
    ssh = SSHConfig(internal_port_min=port, internal_port_max=port)
    reserved = set()
    target = make_target("t", ("route",))
    conn = BlockingConn(("login", 22))
    tunnel = JobRouteTunnel(
        target=target,
        route="route",
        connection=conn,
        mux=None,
        _allocate_port=lambda: allocate_loopback_port(ssh, reserved),
        _release_port=reserved.discard,
    )

    task = asyncio.create_task(tunnel.forward_job("job", "host", 22))
    await entered.wait()
    assert reserved == {port}
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert reserved == set()
    assert tunnel._forwards == {}
    assert not conn.is_closed()


class _GateChannel:
    def __init__(self, bucket):
        self.bucket = bucket
        self.closed = False
        self.aborted = False
        self.waited = 0
        self.started = asyncio.Event()
        self.release = asyncio.Event()

    def close(self):
        self.closed = True

    def abort(self):
        self.aborted = True
        self.bucket.pop(id(self), None)

    async def wait_closed(self):
        self.waited += 1
        self.started.set()
        await self.release.wait()
        self.bucket.pop(id(self), None)


class _ForwardingChanConn(_ChanConn):
    def __init__(self):
        super().__init__()
        self.listeners = []

    async def forward_local_port(
        self, host, port, dest_host, dest_port, **kwargs
    ):
        listener = _FakeListener()
        self.listeners.append(listener)
        return listener


async def test_close_job_forward_cancellation_reuses_port_without_stealing(
    monkeypatch,
):
    """Cancelled retirement drains and frees its port; a reused port stays owned."""
    from compute_mcp.tunnel import RouteTunnel

    port = _free_port_block(1)
    ssh = SSHConfig(internal_port_min=port, internal_port_max=port)
    reserved = {port}
    target = make_target("t", ("route",))
    conn = _ForwardingChanConn()
    bucket = {}
    channel = _GateChannel(bucket)
    bucket[id(channel)] = channel
    listener = _FakeListener()
    monkeypatch.setattr(
        "compute_mcp.tunnel._forwarded_tcp_channels",
        lambda connection: list(bucket.values()),
    )
    forward = RouteTunnel(
        target=target,
        route="route",
        local_port=port,
        connection=conn,
        forward_listener=listener,
    )
    tunnel = JobRouteTunnel(
        target=target,
        route="route",
        connection=conn,
        mux=None,
        _allocate_port=lambda: allocate_loopback_port(ssh, reserved),
        _release_port=reserved.discard,
    )
    tunnel._forwards[("old-job", 0)] = forward
    tunnel._port_owners[port] = forward

    task = asyncio.create_task(tunnel.close_job_forward("old-job"))
    await channel.started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    # Cancellation completes a forced drain, frees the listener and port, and
    # removes the old forward instead of deferring the channels to a retry.
    assert channel.closed and channel.aborted
    assert bucket == {}
    assert listener.closed and listener.waited
    assert port not in reserved
    assert tunnel._forwards == {}
    assert tunnel._port_owners == {}
    assert not conn.closed

    # A new job can now reuse the port. Retiring the old job again must not
    # discard the new reservation.
    _, new_port = await tunnel.forward_job("new-job", "host", 22)
    assert new_port == port
    assert reserved == {port}
    assert ("new-job", 0) in tunnel._forwards
    await tunnel.close_job_forward("old-job")
    assert reserved == {port}
    assert ("new-job", 0) in tunnel._forwards

    await tunnel.close_job_forward("new-job")
    assert reserved == set()
    assert tunnel._forwards == {}


async def test_close_job_forward_cancellation_retry_preserves_new_owner(
    monkeypatch,
):
    """Unfinished cancelled retirement keeps its port; retry never steals a new owner."""
    from compute_mcp.tunnel import RouteTunnel

    port = _free_port_block(1)
    reserved = {port}
    target = make_target("t", ("route",))
    conn = _ChanConn()
    listener = _FakeListener()
    started = asyncio.Event()
    calls = 0

    async def flaky_drain(timeout=5.0):
        nonlocal calls
        calls += 1
        if calls == 1:
            started.set()
            await asyncio.Event().wait()
        if calls == 2:
            raise RuntimeError("forced cleanup failed")

    forward = RouteTunnel(
        target=target,
        route="route",
        local_port=port,
        connection=conn,
        forward_listener=listener,
    )
    forward.drain_forwarded_channels = flaky_drain
    tunnel = JobRouteTunnel(
        target=target,
        route="route",
        connection=conn,
        mux=None,
        _release_port=reserved.discard,
    )
    tunnel._forwards[("job", 0)] = forward
    tunnel._port_owners[port] = forward

    task = asyncio.create_task(tunnel.close_job_forward("job"))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    # Forced cleanup did not finish: the forward remains tracked and the port
    # stays reserved so no other job can be assigned the same port yet.
    assert listener.closed
    assert port in reserved
    assert ("job", 0) in tunnel._forwards
    assert tunnel._port_owners[port] is forward

    # Simulate a new reservation taking over the port before the old retry
    # finishes; retrying the old retirement must not discard it.
    new_forward = RouteTunnel(
        target=target,
        route="route",
        local_port=port,
        connection=conn,
    )
    tunnel._port_owners[port] = new_forward
    await tunnel.close_job_forward("job")
    assert calls == 3
    assert port in reserved
    assert ("job", 0) not in tunnel._forwards
    assert tunnel._port_owners[port] is new_forward


@pytest.mark.parametrize("phase", ["probe", "wait_forward_idle"])
async def test_open_for_route_cancellation_closes_connection_and_listener(
    monkeypatch, phase
):
    """Cancellation during forward setup fences the listener and closes dial."""
    entered = asyncio.Event()

    async def block(*args, **kwargs):
        entered.set()
        await asyncio.Event().wait()

    bucket = {}
    conn = _ProvConn(bucket)
    target = make_target("hal", ["hal"])
    local_port = _free_port_block(1)
    mgr = _install_route(monkeypatch, conn, local_port)

    if phase == "probe":
        monkeypatch.setattr("compute_mcp.tunnel.probe", block)
    else:
        async def fake_probe(*args, **kwargs):
            return True

        monkeypatch.setattr("compute_mcp.tunnel.probe", fake_probe)
        monkeypatch.setattr(
            "compute_mcp.tunnel.RouteTunnel.wait_forward_idle", block
        )

    task = asyncio.create_task(mgr.open_for_route(target, "hal", local_port))
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert conn.closed is True
    assert conn.listener.closed is True
    assert conn.listener.waited is True


async def test_open_for_route_cancellation_during_provision_closes_connection(
    monkeypatch,
):
    """Cancellation while provisioning must close the freshly dialed route."""
    entered = asyncio.Event()

    async def block(*args, **kwargs):
        entered.set()
        await asyncio.Event().wait()

    conn = _FakeConn(("127.0.0.1", 22))
    local_port = _free_port_block(1)
    target = dataclasses.replace(
        make_target("hal", ["hal"]), provision_command=("provision",)
    )
    mgr = _install_route(monkeypatch, conn, local_port)
    monkeypatch.setattr(mgr, "_provision_on_connection", block)

    task = asyncio.create_task(mgr.open_for_route(target, "hal", local_port))
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert conn.is_closed()


async def test_bundle_close_without_connection_raises_without_release_report(
    caplog,
):
    """A derived bundle stop needs a live route and must not claim success."""
    from compute_mcp.config import BundleConfig, ContainerConfig

    mgr = TunnelManager(SSHConfig(internal_port_min=31720, internal_port_max=31730))
    target = make_target("rosi", ["rosi"])
    target = dataclasses.replace(
        target,
        transport=TransportConfig(
            kind="tunnel", ssh_targets=("rosi",), remote_port=2222
        ),
        container=ContainerConfig(
            runtime="apptainer", storage_root="/scratch/agent/computemcp"
        ),
        bundle=BundleConfig(source="computemcp-container"),
    )

    with caplog.at_level("INFO"):
        with pytest.raises(TunnelError, match="no live route connection"):
            await mgr.run_close_command(target, "rosi", connection=None)

    assert "close_command completed" not in caplog.text
