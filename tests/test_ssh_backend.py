# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
import asyncio
import base64
import dataclasses
import os
import re
import shutil
import subprocess
from types import SimpleNamespace

import pytest

import asyncssh

from compute_mcp.ssh_backend import (
    InteractiveSSHClient,
    MuxLimits,
    MuxTransportError,
    RouteMuxTransport,
)


class FakeKey:
    def get_fingerprint(self, _alg):
        return "SHA256:abc123"


async def test_no_prompter_returns_none_for_password():
    client = InteractiveSSHClient(pin=None, prompter=None)
    assert await client.password_auth_requested() is None
    assert await client.kbdint_challenge_received("n", "", "", [("Password: ", False)]) is None


async def test_kbdint_advertised_even_without_prompter():
    client = InteractiveSSHClient(pin=None, prompter=None)
    # Empty string advertises keyboard-interactive but supplies no secret itself.
    assert await client.kbdint_auth_requested() == ""


async def test_prompter_supplies_password():
    seen = []

    async def prompter(prompt, echo):
        seen.append((prompt, echo))
        return "s3cret"

    client = InteractiveSSHClient(pin=None, prompter=prompter)
    assert await client.password_auth_requested() == "s3cret"
    assert seen == [("Password: ", False)]


async def test_prompter_answers_otp_challenge_in_order():
    answers = iter(["otp-code"])

    async def prompter(prompt, echo):
        return next(answers)

    client = InteractiveSSHClient(pin=None, prompter=prompter)
    result = await client.kbdint_challenge_received(
        "OTP", "Enter your one-time code", "", [("Verification code: ", True)]
    )
    assert result == ["otp-code"]


async def test_prompter_empty_answer_cancels():
    async def prompter(prompt, echo):
        return None

    client = InteractiveSSHClient(pin=None, prompter=prompter)
    assert await client.password_auth_requested() is None


async def test_prompter_multiple_prompts():
    responses = iter(["user", "pin"])

    async def prompter(prompt, echo):
        return next(responses)

    client = InteractiveSSHClient(pin=None, prompter=prompter)
    result = await client.kbdint_challenge_received(
        "two", "", "", [("User: ", True), ("PIN: ", False)]
    )
    assert result == ["user", "pin"]


def test_host_key_pin_still_enforced():
    client = InteractiveSSHClient(pin="SHA256:abc123", prompter=None)
    assert client.validate_host_public_key("h", "1.2.3.4", 22, FakeKey()) is True
    assert client.validate_host_public_key("h", "1.2.3.4", 22, FakeKey()) is True
    bad = InteractiveSSHClient(pin="SHA256:zzz", prompter=None)
    assert bad.validate_host_public_key("h", "1.2.3.4", 22, FakeKey()) is False


def test_no_pin_means_no_host_key_accepted():
    client = InteractiveSSHClient(pin=None, prompter=None)
    assert client.validate_host_public_key("h", "1.2.3.4", 22, FakeKey()) is False


def test_accept_any_mode_accepts_any_host_key():
    client = InteractiveSSHClient(pin=None, prompter=None, accept_any=True)
    assert client.validate_host_public_key("h", "1.2.3.4", 22, FakeKey()) is True
    # A pin that would not match is also accepted when verification is off.
    client = InteractiveSSHClient(
        pin="SHA256:does-not-match", prompter=None, accept_any=True
    )
    assert client.validate_host_public_key("h", "1.2.3.4", 22, FakeKey()) is True


def test_sh_identifier_rejects_injection():
    from compute_mcp.ssh_backend import _sh_identifier, SSHError

    assert _sh_identifier("PATH") == "PATH"
    assert _sh_identifier("_X1") == "_X1"
    for bad in ["A B", "A;B", "A$(x)", "1ABC", "", "A-B", "A\nB"]:
        try:
            _sh_identifier(bad)
        except SSHError:
            continue
        raise AssertionError(f"accepted unsafe name {bad!r}")


def test_shquote_escapes():
    from compute_mcp.ssh_backend import _shquote

    assert _shquote("abc") == "'abc'"
    assert _shquote("a'b") == "'a'\\''b'"


# -- route dial: known_hosts selection and prompter threading ---------------

class _FakeSSHClient:
    def is_closed(self):
        return False


async def _capture_dial_route(monkeypatch, **kwargs):
    seen = {}

    async def fake_connect(host, **connect_kwargs):
        seen["host"] = host
        seen.update(connect_kwargs)
        return _FakeSSHClient()

    monkeypatch.setattr(
        "compute_mcp.ssh_backend.asyncssh.connect", fake_connect
    )
    from compute_mcp.ssh_backend import dial_route

    defaults = dict(
        name="route",
        host="127.0.0.1",
        port=22,
        username="agent",
        client_keys=None,
        passphrase=None,
        prompter=None,
        host_key_sha256=None,
        known_hosts=None,
        host_key_algorithms=(),
        host_key_check="on",
    )
    defaults.update(kwargs)
    await dial_route(**defaults)
    return seen


async def test_dial_route_pin_uses_empty_trusted_set(monkeypatch):
    from compute_mcp.ssh_backend import _empty_known_hosts

    async def prompter(prompt, echo):
        return "SECRET"

    seen = await _capture_dial_route(
        monkeypatch,
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
        prompter=prompter,
        passphrase="PASSPHRASE",
    )
    # A pin must not silently fall back to ~/.ssh/known_hosts: an empty trusted
    # set is passed so asyncssh still drives the client validation hook.
    assert seen["known_hosts"] is _empty_known_hosts
    assert seen["passphrase"] == "PASSPHRASE"
    # The prompter is threaded into the client factory, not dropped.
    client = seen["client_factory"]()
    assert await client.password_auth_requested() == "SECRET"


async def test_dial_route_without_pin_defers_known_hosts(monkeypatch):
    seen = await _capture_dial_route(monkeypatch, host_key_sha256=None)
    # AsyncSSH uses () for defaults; None disables host-key verification.
    assert seen["known_hosts"] == ()


async def test_dial_route_explicit_known_hosts_wins(monkeypatch):
    sentinel = lambda *a: ((), (), (), (), (), (), ())
    seen = await _capture_dial_route(
        monkeypatch,
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
        known_hosts=sentinel,
    )
    assert seen["known_hosts"] is sentinel


async def test_dial_route_accept_any_uses_empty_trusted_set(monkeypatch):
    from compute_mcp.ssh_backend import _empty_known_hosts

    seen = await _capture_dial_route(
        monkeypatch, host_key_check="off", host_key_sha256=None
    )
    assert seen["known_hosts"] is _empty_known_hosts


async def test_dial_route_off_still_enforces_pin(monkeypatch):
    from compute_mcp.ssh_backend import _empty_known_hosts

    seen = await _capture_dial_route(
        monkeypatch,
        host_key_check="off",
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    assert seen["known_hosts"] is _empty_known_hosts
    client = seen["client_factory"]()
    assert client.validate_host_public_key("h", "1.2.3.4", 22, FakeKey()) is False


async def test_dial_route_off_still_enforces_known_hosts(monkeypatch):
    sentinel = lambda *a: ((), (), (), (), (), (), ())
    seen = await _capture_dial_route(
        monkeypatch, host_key_check="off", known_hosts=sentinel
    )
    assert seen["known_hosts"] is sentinel
    client = seen["client_factory"]()
    assert client.validate_host_public_key("h", "1.2.3.4", 22, FakeKey()) is False


# -- make_factor_prompter ----------------------------------------------------

async def test_factor_prompter_answers_only_the_first_prompt():
    from compute_mcp.ssh_backend import make_factor_prompter

    prompter = make_factor_prompter("SECRET")
    assert await prompter("Password: ", False) == "SECRET"
    # A second prompt is a replay of a single-use factor and must not be sent.
    assert await prompter("OTP code: ", True) is None


async def test_factor_prompter_never_replays():
    from compute_mcp.ssh_backend import FACTOR_MAX_USES, make_factor_prompter

    assert FACTOR_MAX_USES == 1
    prompter = make_factor_prompter("SECRET")
    answers = [await prompter("p", False) for _ in range(5)]
    assert answers == ["SECRET", None, None, None, None]


async def test_factor_prompter_never_leaks_secret_in_repr(caplog):
    from compute_mcp.ssh_backend import make_factor_prompter

    prompter = make_factor_prompter("TOP-SECRET")
    with caplog.at_level("DEBUG"):
        for _ in range(4):
            await prompter("Password: ", False)
    assert "TOP-SECRET" not in repr(prompter)
    assert "TOP-SECRET" not in caplog.text


async def test_empty_route_user_uses_asyncssh_sentinel(monkeypatch):
    """An empty user must be passed as (), not None.

    asyncssh's "unset" sentinel is ``()`` (fall back to the SSH config alias /
    local account); passing ``None`` raises TypeError inside saslprep.
    """
    from compute_mcp.ssh_backend import dial_route

    seen = {}

    async def fake_connect(host, **connect_kwargs):
        seen.update(connect_kwargs)
        return _FakeSSHClient()

    monkeypatch.setattr("compute_mcp.ssh_backend.asyncssh.connect", fake_connect)
    await dial_route(
        name="route",
        host="127.0.0.1",
        port=22,
        username=(),
        client_keys=None,
        passphrase=None,
        prompter=None,
        host_key_sha256=None,
        known_hosts=None,
        host_key_algorithms=(),
        host_key_check="on",
    )
    assert seen["username"] == ()
    assert seen["username"] is not None


async def test_dial_route_prefers_keyboard_interactive_for_the_factor(monkeypatch):
    """The factor must reach the keyboard-interactive prompt, not a password.

    On a server that advertises both methods, a single-use code spent on
    ``password`` would leave the real 2FA prompt unanswered.
    """
    from compute_mcp.ssh_backend import dial_route

    seen = {}

    async def fake_connect(host, **connect_kwargs):
        seen.update(connect_kwargs)
        return _FakeSSHClient()

    monkeypatch.setattr("compute_mcp.ssh_backend.asyncssh.connect", fake_connect)
    await dial_route(
        name="route",
        host="127.0.0.1",
        port=22,
        username="agent",
        client_keys=None,
        passphrase=None,
        prompter=lambda prompt, echo: None,
        host_key_sha256=None,
        known_hosts=None,
        host_key_algorithms=(),
        host_key_check="on",
    )
    assert list(seen["preferred_auth"]) == [
        "publickey",
        "keyboard-interactive",
        "password",
    ]


# -- container hop uses the container login user, not the route user ---------

def _container_target(**overrides):
    from compute_mcp.config import TargetConfig, TransportConfig

    kwargs = dict(
        name="hal",
        user="rwidera",
        transport=TransportConfig(
            kind="direct", remote_host="127.0.0.1", remote_port=2222
        ),
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    kwargs.update(overrides)
    return TargetConfig(**kwargs)


async def _capture_container_dial(monkeypatch, target):
    seen = {}

    async def fake_connect(host, **connect_kwargs):
        seen["host"] = host
        seen.update(connect_kwargs)
        return _FakeSSHClient()

    monkeypatch.setattr("compute_mcp.ssh_backend.asyncssh.connect", fake_connect)
    from compute_mcp.ssh_backend import SSHBackend

    await SSHBackend()._dial(target, "127.0.0.1", 2222)
    return seen


async def test_container_dial_defaults_to_ubuntu(monkeypatch):
    """The container hop dials ``ubuntu`` by default, not the route login user.

    This is the bug fix: the route account (``target.user``, here ``rwidera``)
    authenticates the gateway -> login hop, but the container sshd's
    ``AllowUsers`` only accepts the container account.  Dialing ``target.user``
    inside the container failed with ``Permission denied``.
    """
    seen = await _capture_container_dial(monkeypatch, _container_target())
    assert seen["username"] == "ubuntu"
    assert seen["username"] != "rwidera"


async def test_container_dial_uses_container_user_override(monkeypatch):
    """An explicit ``container_user`` is dialed inside the container."""
    seen = await _capture_container_dial(
        monkeypatch, _container_target(container_user="dev")
    )
    assert seen["username"] == "dev"


async def test_container_dial_honors_env_override(monkeypatch):
    """``COMPUTEMCP_SSH_USER`` is honored when ``container_user`` is unset."""
    monkeypatch.setenv("COMPUTEMCP_SSH_USER", "siteagent")
    seen = await _capture_container_dial(monkeypatch, _container_target())
    assert seen["username"] == "siteagent"


async def test_container_dial_with_client_key_skips_the_ssh_agent(monkeypatch, tmp_path):
    """A full agent must not use up the container's MaxAuthTries.

    ``_capture_container_dial`` patches ``asyncssh.connect`` underneath
    ``connect_ssh``, so this checks what asyncssh really receives.
    """
    monkeypatch.setenv("SSH_AUTH_SOCK", str(tmp_path / "agent.sock"))
    seen = await _capture_container_dial(
        monkeypatch, _container_target(client_key="/keys/container")
    )
    assert seen["client_keys"] == ["/keys/container"]
    assert seen["agent_path"] is None
    assert seen["agent_forwarding"] is False


@pytest.mark.parametrize("agent_path", [None, "none"])
async def test_container_dial_with_public_selector_uses_only_private_key(
    monkeypatch, tmp_path, agent_path
):
    """Legacy/disabled-agent mode must not pass a public selector as a private key."""
    monkeypatch.setenv("SSH_AUTH_SOCK", str(tmp_path / "agent.sock"))
    seen = await _capture_container_dial(
        monkeypatch,
        _container_target(
            client_key="/keys/container",
            client_public_key="/keys/container.pub",
            agent_path=agent_path,
        ),
    )
    assert seen["client_keys"] == ["/keys/container"]


async def test_container_dial_without_key_or_agent_opt_in_uses_no_agent(monkeypatch, tmp_path):
    """Without client_key and agent_path the container gets no agent key, as before."""
    monkeypatch.setenv("SSH_AUTH_SOCK", str(tmp_path / "agent.sock"))
    seen = await _capture_container_dial(monkeypatch, _container_target())
    # None disables AsyncSSH default-key and ambient-agent loading, while
    # agent_path=None keeps the ambient agent out of the untrusted container hop.
    assert seen["client_keys"] is None
    assert seen["agent_path"] is None
    assert seen["agent_forwarding"] is False


async def test_container_dial_off_still_enforces_known_hosts(monkeypatch, tmp_path):
    """``known_hosts`` remains an active trust source under ``host_key_check='off'``."""
    known_hosts = tmp_path / "known_hosts"
    seen = await _capture_container_dial(
        monkeypatch,
        _container_target(
            host_key_sha256=None,
            known_hosts=str(known_hosts),
            host_key_check="off",
        ),
    )
    assert seen["known_hosts"] == str(known_hosts)
    client = seen["client_factory"]()
    assert client.validate_host_public_key("h", "1.2.3.4", 22, FakeKey()) is False


# -- in-process container acceptance: the wrong account fails, the container
#    account succeeds.  This stands up a real asyncssh server whose
#    ``validate_public_key`` mirrors the container sshd's ``AllowUsers``.
_container_server_support = hasattr(asyncssh, "listen") and hasattr(
    asyncssh, "SSHServer"
)


class _ContainerServer(asyncssh.SSHServer):
    def __init__(self, allowed_user: str, key) -> None:
        self.allowed_user = allowed_user
        self.key = key

    def public_key_auth_supported(self) -> bool:
        return True

    async def validate_public_key(self, username, key) -> bool:
        # Mirror ``AllowUsers $SSH_USER``: only the container account is allowed.
        return username == self.allowed_user


# -- connection cache: endpoint-keyed invalidation --------------------------
#
# The container's published SSH port can change between container restarts
# (docker/podman re-publish a fresh ephemeral port on `-p/tcp:2222`).  A
# gateway-level refresh re-provisions to the new endpoint; the SSHBackend's
# per-target cache must follow the endpoint, not just the target name, or
# exec/files/sessions keep dialing the stale port (502).

class _FakeSessionConn:
    """Minimal stand-in for an orchestrator-level asyncssh.SSHClientConnection."""

    def __init__(self) -> None:
        self._closed = False

    def is_closed(self):
        return self._closed

    def close(self):
        self._closed = True

    async def wait_closed(self):
        return None


def _tunnel_target_for_cache(name="hal", endpoint=("127.0.0.1", 2222)):
    from compute_mcp.config import TargetConfig, TransportConfig

    host, port = endpoint
    return TargetConfig(
        name=name,
        user="agent",
        transport=TransportConfig(
            kind="direct", remote_host=host, remote_port=port
        ),
    )


async def test_connection_cache_reuses_same_endpoint(monkeypatch):
    from compute_mcp.ssh_backend import SSHBackend

    target = _tunnel_target_for_cache(endpoint=("127.0.0.1", 2222))
    dialed = []
    conns = []

    async def fake_dial(self, tgt, host, port, prompter=None, passphrase=None, username=None):
        dialed.append((host, port))
        conn = _FakeSessionConn()
        conns.append(conn)
        return conn

    monkeypatch.setattr(SSHBackend, "_dial", fake_dial)

    backend = SSHBackend()
    c1 = await backend.connection(target, "127.0.0.1", 2222)
    assert c1 is conns[0]

    # Same endpoint: reuse the cached connection (no redial).
    c1b = await backend.connection(target, "127.0.0.1", 2222)
    assert c1b is c1
    assert dialed == [("127.0.0.1", 2222)]


async def test_connection_cache_invalidated_on_endpoint_change(monkeypatch):
    from compute_mcp.ssh_backend import SSHBackend

    target = _tunnel_target_for_cache(endpoint=("127.0.0.1", 2222))
    dialed = []
    conns = []

    async def fake_dial(self, tgt, host, port, prompter=None, passphrase=None, username=None):
        dialed.append((host, port))
        conn = _FakeSessionConn()
        conns.append(conn)
        return conn

    monkeypatch.setattr(SSHBackend, "_dial", fake_dial)

    backend = SSHBackend()
    c0 = await backend.connection(target, "127.0.0.1", 2222)
    assert c0 is conns[0]

    # Re-provision changed the published port to 3001: MUST NOT reuse.
    c1 = await backend.connection(target, "127.0.0.1", 3001)
    assert c1 is not c0
    assert c1 is conns[1]
    assert dialed == [("127.0.0.1", 2222), ("127.0.0.1", 3001)]

    # Route change (host, port unchanged) also invalidates: the connection
    # was opened toward a specific (host, port) on the old route.
    c2 = await backend.connection(target, "10.0.0.5", 3001)
    assert c2 is not c1
    assert c2 is conns[2]
    assert dialed == [
        ("127.0.0.1", 2222),
        ("127.0.0.1", 3001),
        ("10.0.0.5", 3001),
    ]

    # Restore the second endpoint: the top-of-stack cache is the 10.0.0.5 one,
    # so this still redials (no entry is indexed by a separate key).
    c3 = await backend.connection(target, "127.0.0.1", 3001)
    assert c3 is not c2
    assert c3 is conns[3]
    assert len(dialed) == 4


async def test_connection_redial_failure_keeps_cached_connection(monkeypatch):
    """A failed redial must not drop a still-open cached container connection."""
    from compute_mcp.ssh_backend import SSHBackend

    target = _tunnel_target_for_cache(endpoint=("127.0.0.1", 2222))
    old = _FakeSessionConn()
    old_key = SSHBackend._endpoint_key("127.0.0.1", 2222)

    async def fail_dial(self, tgt, host, port, prompter=None, passphrase=None, username=None):
        raise RuntimeError("dial failed")

    monkeypatch.setattr(SSHBackend, "_dial", fail_dial)
    backend = SSHBackend()
    backend._connections[target.name] = (old, old_key)

    with pytest.raises(RuntimeError, match="dial failed"):
        await backend.connection(target, "127.0.0.1", 3001)

    cached = backend._connections[target.name]
    assert cached[0] is old
    assert cached[1] == old_key
    assert old.is_closed() is False


async def test_disconnect_drops_endpoint_keyed_cache(monkeypatch):
    """Even when the endpoint did not change, an explicit `disconnect` from the
    gateway's refresh path must empty the cache so the redial happens."""
    from compute_mcp.ssh_backend import SSHBackend

    target = _tunnel_target_for_cache(endpoint=("127.0.0.1", 2222))
    dialed = []
    conns = []

    async def fake_dial(self, tgt, host, port, prompter=None, passphrase=None, username=None):
        dialed.append((host, port))
        conn = _FakeSessionConn()
        conns.append(conn)
        return conn

    monkeypatch.setattr(SSHBackend, "_dial", fake_dial)

    backend = SSHBackend()
    c0 = await backend.connection(target, "127.0.0.1", 2222)
    assert c0 is conns[0]

    await backend.disconnect("hal")
    assert backend.known_targets() == []

    # Redial, even for the same endpoint we just disconnected from.
    c1 = await backend.connection(target, "127.0.0.1", 2222)
    assert c1 is conns[1]
    assert c1 is not c0
    assert dialed == [("127.0.0.1", 2222), ("127.0.0.1", 2222)]


@pytest.mark.skipif(
    not _container_server_support, reason="asyncssh server support unavailable"
)
async def test_container_dial_wrong_account_fails_but_container_account_ok(    tmp_path_factory,
):
    import asyncio
    import os

    from compute_mcp.config import TargetConfig, TransportConfig
    from compute_mcp.ssh_backend import SSHBackend, SSHError
    host_key = asyncssh.generate_private_key("ssh-ed25519")
    client_key = asyncssh.generate_private_key("ssh-ed25519")
    tmp = tmp_path_factory.mktemp("container")
    host_path = os.path.join(str(tmp), "host_key")
    client_path = os.path.join(str(tmp), "client_key")
    host_key.write_private_key(host_path)
    client_key.write_private_key(client_path)

    server = await asyncssh.listen(
        "127.0.0.1",
        0,
        server_host_keys=[host_path],
        server_factory=lambda: _ContainerServer("agent", client_key),
        encoding=None,
    )
    port = server.get_port()
    pin = host_key.get_fingerprint("sha256")

    def target(container_user):
        return TargetConfig(
            name="c",
            user="rwidera",
            container_user=container_user,
            transport=TransportConfig(
                kind="direct", remote_host="127.0.0.1", remote_port=port
            ),
            client_key=client_path,
            host_key_sha256=pin,
        )

    backend = SSHBackend()
    try:
        # The container sshd allows only ``agent``; dialing the route account
        # (container_user unset would still resolve to ``ubuntu``, so use an
        # explicit wrong account) is refused -> the 502 root cause.
        with pytest.raises(SSHError):
            await asyncio.wait_for(
                backend.open_connection(target("dev"), "127.0.0.1", port), 10.0
            )
        # The container account succeeds.
        conn = await asyncio.wait_for(
            backend.open_connection(target("agent"), "127.0.0.1", port), 10.0
        )
        assert not conn.is_closed()
        await SSHBackend.close_connection(conn)
    finally:
        server.close()
        import contextlib

        with contextlib.suppress(Exception):
            await server.wait_closed()


# -- ChannelOpenError: sshd refused a new session channel (HTTP 500 fix) -----


class _ChannelOpenConn:
    """Connection whose channel-open always fails like a MaxSessions-exhausted sshd."""

    def __init__(self, exc) -> None:
        self._exc = exc
        self.closed = False

    def is_closed(self):
        return self.closed

    def close(self):
        self.closed = True

    async def wait_closed(self):
        return None

    async def run(self, *args, **kwargs):
        raise self._exc

    async def create_process(self, *args, **kwargs):
        raise self._exc


def _channel_open_error():
    return asyncssh.ChannelOpenError(asyncssh.OPEN_CONNECT_FAILED, "open failed")


async def test_run_maps_channel_open_error_to_ssherror():
    from compute_mcp.ssh_backend import SSHBackend, SSHError

    conn = _ChannelOpenConn(_channel_open_error())
    with pytest.raises(SSHError) as excinfo:
        await SSHBackend().run(conn, "echo hi")
    msg = str(excinfo.value)
    assert "session channel" in msg
    assert "MaxSessions" in msg
    assert "open failed" in msg


async def test_run_timeout_maps_to_ssherror_without_result():
    import time

    from compute_mcp.ssh_backend import SSHBackend, SSHError

    class HangingConn:
        def __init__(self) -> None:
            self.cancelled = False
            self.create_calls = 0
            self.release = asyncio.Event()
            self.process = _CollectProcess(exit_status=None)

        async def create_process(self, *args, **kwargs):
            self.create_calls += 1
            try:
                await self.release.wait()
            except asyncio.CancelledError:
                self.cancelled = True
                raise
            return self.process

    conn = HangingConn()
    started = time.monotonic()
    with pytest.raises(SSHError) as excinfo:
        await SSHBackend().run(conn, "true", timeout=0.01)
    assert "remote command timed out" in str(excinfo.value)
    assert conn.cancelled is False
    assert time.monotonic() - started < 1.0
    conn.release.set()
    await _drain_pending_process_cleanups()
    assert conn.process.calls.count("kill") == 1
    assert conn.process.calls.count("close") == 1

    zero = HangingConn()
    with pytest.raises(SSHError, match="remote command timed out"):
        await SSHBackend().run(zero, "true", timeout=0)
    assert zero.create_calls == 0
    assert zero.cancelled is False


async def test_run_collects_output_and_feeds_stdin_via_create_process():
    from compute_mcp.ssh_backend import SSHBackend

    process = _CollectProcess(
        stdout_chunks=[b"out", b"put"],
        stderr_chunks=[b"err"],
        exit_status=7,
    )
    conn = _RunCommandConn(process)
    result = await SSHBackend().run(
        conn, "cmd", env={"A": "b"}, stdin="input", timeout=1.0
    )

    assert result.stdout == b"output"
    assert result.stderr == b"err"
    assert result.exit_status == 7
    assert result.command == "cmd"
    assert bytes(process.stdin.written) == b"input"
    assert process.stdin.eof is True
    command, kwargs = conn.calls[0]
    assert command == "export A=b; cmd"
    assert kwargs["encoding"] is None
    assert kwargs["request_pty"] is False
    assert kwargs["stdin"] is asyncssh.PIPE
    assert kwargs["stdout"] is asyncssh.PIPE
    assert kwargs["stderr"] is asyncssh.PIPE
    assert "kill" not in process.calls
    assert "close" in process.calls
    assert "wait_closed" in process.calls


async def test_run_env_quotes_only_values_that_need_it():
    from compute_mcp.ssh_backend import SSHBackend

    process = _CollectProcess(exit_status=0)
    conn = _RunCommandConn(process)
    result = await SSHBackend().run(
        conn, "cmd", env={"A": "b", "B": "a b'c"}, timeout=1.0
    )

    command, _kwargs = conn.calls[0]
    assert command == "export A=b; export B='a b'\"'\"'c'; cmd"
    assert result.command == "cmd"


async def test_run_timeout_kills_and_closes_remote_process():
    from compute_mcp.ssh_backend import SSHBackend, SSHError

    process = _CollectProcess(exit_status=None, block_reads=True)
    conn = _RunCommandConn(process)
    with pytest.raises(SSHError, match="remote command timed out"):
        await SSHBackend().run(conn, "noisy", timeout=0.01)

    assert process.calls.count("kill") == 1
    assert process.calls.count("close") == 1
    assert process.calls.count("wait_closed") >= 1
    assert process.stdin.closed is True


async def test_run_cancellation_kills_and_closes_remote_process():
    from compute_mcp.ssh_backend import SSHBackend

    process = _CollectProcess(exit_status=None, block_reads=True)
    conn = _RunCommandConn(process)
    task = asyncio.create_task(SSHBackend().run(conn, "noisy"))
    await asyncio.wait_for(process.stdout.started.wait(), 1.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert process.calls.count("kill") == 1
    assert process.calls.count("close") == 1
    assert process.calls.count("wait_closed") >= 1
    assert process.stdin.closed is True


async def test_run_timeout_during_channel_open_closes_late_process():
    from compute_mcp.ssh_backend import SSHBackend, SSHError

    process = _CollectProcess(exit_status=None)
    conn = _DelayedCreateConn(process)
    with pytest.raises(SSHError, match="remote command timed out"):
        await SSHBackend().run(conn, "true", timeout=0.01)

    assert conn.started.is_set()
    assert "close" not in process.calls
    conn.release.set()
    await _drain_pending_process_cleanups()
    assert process.calls.count("kill") == 1
    assert process.calls.count("close") == 1


async def test_run_cancellation_during_channel_open_closes_late_process():
    from compute_mcp.ssh_backend import SSHBackend

    process = _CollectProcess(exit_status=None)
    conn = _DelayedCreateConn(process)
    task = asyncio.create_task(SSHBackend().run(conn, "true"))
    await asyncio.wait_for(conn.started.wait(), 1.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert "close" not in process.calls
    conn.release.set()
    await _drain_pending_process_cleanups()
    assert process.calls.count("kill") == 1
    assert process.calls.count("close") == 1


async def test_run_late_channel_open_error_discards_connection(monkeypatch):
    from compute_mcp.ssh_backend import SSHBackend, SSHError

    backend = SSHBackend()
    discarded = []

    async def fake_discard(conn):
        discarded.append(conn)

    monkeypatch.setattr(backend, "discard_connection", fake_discard)

    class LateErrorConn:
        def __init__(self):
            self.started = asyncio.Event()
            self.release = asyncio.Event()

        async def create_process(self, *args, **kwargs):
            self.started.set()
            await self.release.wait()
            raise _channel_open_error()

    conn = LateErrorConn()
    with pytest.raises(SSHError, match="remote command timed out"):
        await backend.run(conn, "true", timeout=0.01)
    conn.release.set()
    await _drain_pending_process_cleanups()
    assert discarded == [conn]


async def test_run_output_limit_kills_process_and_raises(monkeypatch):
    from compute_mcp import ssh_backend
    from compute_mcp.ssh_backend import SSHBackend, SSHError

    monkeypatch.setattr(ssh_backend, "EXEC_MAX_OUTPUT_BYTES", 5)
    process = _CollectProcess(
        stdout_chunks=[b"abcd"], stderr_chunks=[b"ef"], exit_status=None
    )
    conn = _RunCommandConn(process)
    with pytest.raises(SSHError, match="output exceeded"):
        await SSHBackend().run(conn, "noisy", timeout=1.0)

    assert process.calls.count("kill") == 1
    assert process.calls.count("close") == 1
    assert process.stdin.closed is True


async def test_create_session_maps_channel_open_error_to_ssherror():
    from compute_mcp.ssh_backend import SSHBackend, SSHError

    conn = _ChannelOpenConn(_channel_open_error())
    with pytest.raises(SSHError) as excinfo:
        await SSHBackend().create_session(conn, None, 80, 24)
    msg = str(excinfo.value)
    assert "session channel" in msg
    assert "MaxSessions" in msg
    assert "open failed" in msg


class _SessionProcessConn:
    def __init__(self):
        self.calls = []
        self.process = SimpleNamespace()

    async def create_process(self, command, **kwargs):
        self.calls.append((command, kwargs))
        return self.process


def _decode_bootstrap_script(command: str) -> str:
    """Decode the base64 payload out of the generated SSH bootstrap command."""
    match = re.search(r"sh '([A-Za-z0-9+/=]+)'$", command)
    assert match is not None, command[:200]
    return base64.b64decode(match.group(1), validate=True).decode("utf-8")


def _write_fake_shell(path, log_path, *, read_fd3_path=None, pwd_path=None):
    body = [
        "#!/bin/sh",
        f'printf \'%s\\n\' "$*" > "{log_path}"',
    ]
    if read_fd3_path is not None:
        body.append(f'cat <&3 > "{read_fd3_path}"')
    if pwd_path is not None:
        body.append(f'printf \'%s\' "$PWD" > "{pwd_path}"')
    path.write_text("\n".join(body) + "\n")
    path.chmod(0o755)


async def test_create_session_builds_bash_marker_wrapper_command():
    from compute_mcp.ssh_backend import SSHBackend
    from compute_mcp.session_markers import build_bash_wrapper_script

    token_re = re.compile(r"^[0-9a-f]{24}$")
    conn = _SessionProcessConn()
    process = await SSHBackend().create_session(
        conn, "/work/it's here", 100, 40
    )

    assert len(conn.calls) == 1
    command, kwargs = conn.calls[0]
    assert isinstance(command, str)
    assert command.startswith(
        'test -x /bin/sh || exec "$SHELL" -l; /bin/sh -c \''
    )
    assert "\n" not in command
    assert "base64 -d" in command
    assert "'$1'" not in command
    script = _decode_bootstrap_script(command)
    assert script.startswith("cd -- '/work/it'\\''s here' || exit 1\n")
    assert '_shell="${SHELL:-/bin/bash}"' in script
    assert "exec 3<<'COMPUTEMCP_RC'" in script
    assert "--rcfile /dev/fd/3 -i" in script
    assert "if [ -r /dev/fd/3 ]; then" in script
    assert 'exec "$_shell" -l' in script
    assert "exec sh -l" in script
    assert "PROMPT_COMMAND" in script
    assert "PS0=" in script
    token = process.computemcp_shell_marker
    assert token_re.match(token)
    assert f"6973;{token};B" in script
    assert f"6973;{token};D;%s" in script
    assert f"6973;{token};I" in script
    assert build_bash_wrapper_script(token) in script
    assert kwargs == {
        "term_type": "xterm-256color",
        "term_size": (100, 40),
        "encoding": None,
        "request_pty": True,
    }


async def test_create_session_without_cwd_uses_bootstrap_not_none():
    from compute_mcp.ssh_backend import SSHBackend

    conn = _SessionProcessConn()
    process = await SSHBackend().create_session(conn, None, 80, 24)
    command, kwargs = conn.calls[0]
    assert isinstance(command, str)
    assert command.startswith(
        'test -x /bin/sh || exec "$SHELL" -l; /bin/sh -c \''
    )
    script = _decode_bootstrap_script(command)
    assert not script.startswith("cd ")
    assert script.startswith('_shell="${SHELL:-/bin/bash}"\n')
    assert "--rcfile /dev/fd/3 -i" in script
    assert kwargs["request_pty"] is True
    assert kwargs["term_size"] == (80, 24)
    assert process.computemcp_shell_marker


@pytest.mark.parametrize(
    ("cwd", "token_length", "integrated"),
    [
        (None, 24, True),
        ("/home/ubuntu", 24, True),
        ("/work/it's here", 24, True),
        ("/home/agent/workspace/project", 24, True),
        # ~PATH_MAX cwd exceeds the integrated command budget.
        ("/" + "a" * 4094, 24, False),
        # Quote-heavy cwds expand under shell quoting and use the fallback;
        # the larger case also exceeds the direct-quoted fallback budget.
        ("'" * 1000, 24, False),
        ("'" * 4096, 24, False),
        # Production token lengths stay integrated; longer tokens stay within
        # the bound and take the non-integrated fallback once the readonly
        # hook probe pushes the encoded wrapper past the budget.
        ("/home/ubuntu", 64, True),
        ("/home/ubuntu", 1024, False),
        ("/home/ubuntu", 2048, False),
    ],
)
def test_bootstrap_command_stays_below_dropbear_exec_limit(
    cwd, token_length, integrated
):
    from compute_mcp.ssh_backend import (
        SESSION_BOOTSTRAP_COMMAND_MAX_BYTES,
        _session_bootstrap_command,
    )

    token = ("0123456789abcdef" * ((token_length + 15) // 16))[:token_length]
    command = _session_bootstrap_command(cwd, token)
    byte_length = len(command.encode("utf-8"))
    assert byte_length < 9000
    assert byte_length <= SESSION_BOOTSTRAP_COMMAND_MAX_BYTES
    assert "\n" not in command
    assert command.startswith(
        'test -x /bin/sh || exec "$SHELL" -l; /bin/sh -c \''
    )
    if integrated:
        assert 'eval "$_c"' in command
        assert "COMPUTEMCP_RC" in _decode_bootstrap_script(command)
    else:
        assert "COMPUTEMCP_RC" not in command
        if cwd is not None:
            assert _fallback_decodes_cwd(command, cwd)


def _fallback_decodes_cwd(command: str, cwd: str) -> bool:
    """Return True when *command* carries *cwd* safely to its cd step."""
    operand = "./" + cwd if cwd.startswith("-") else cwd
    if 'cd -- "$1"' in command:
        expected = "'" + operand.replace("'", "'\\''") + "'"
        return command.endswith(" sh " + expected)
    match = re.search(r"sh '([A-Za-z0-9+/=]+)'$", command)
    return (
        match is not None
        and base64.b64decode(match.group(1), validate=True).decode("utf-8")
        == operand
    )


@pytest.mark.parametrize(
    ("cwd", "operand"),
    [
        ("-", "./-"),
        ("-P", "./-P"),
        ("-L", "./-L"),
        ("-dir", "./-dir"),
        ("--", "./--"),
        ("/work/-dir", "/work/-dir"),
        ("work/-dir", "work/-dir"),
    ],
)
def test_cd_operand_anchors_leading_hyphen_relative_paths(cwd, operand):
    from compute_mcp.ssh_backend import _cd_operand

    assert _cd_operand(cwd) == operand


@pytest.mark.parametrize("cwd", ["-", "-P", "-L", "-dir"])
def test_session_bootstrap_script_terminates_cd_options(cwd):
    from compute_mcp.ssh_backend import _session_bootstrap_script

    script = _session_bootstrap_script(cwd, "0123456789abcdef01234567")
    assert script.startswith(f"cd -- './{cwd}' || exit 1\n")


@pytest.mark.parametrize("cwd", ["-", "-P", "-dir"])
def test_plain_fallback_direct_anchors_leading_hyphen_cwd(cwd):
    from compute_mcp.ssh_backend import _session_bootstrap_command

    command = _session_bootstrap_command(cwd, "a" * 2048)
    assert "COMPUTEMCP_RC" not in command
    assert 'cd -- "$1"' in command
    assert "base64 -d" not in command
    assert command.endswith(" sh './" + cwd + "'")


@pytest.mark.parametrize("cwd", ["-", "-P", "-dir"])
def test_plain_fallback_base64_anchors_leading_hyphen_cwd(monkeypatch, cwd):
    from compute_mcp import ssh_backend

    monkeypatch.setattr(
        ssh_backend, "_SESSION_PLAIN_CWD_SAFE_RE", re.compile(r"^$")
    )
    command = ssh_backend._session_bootstrap_command(cwd, "a" * 2048)
    assert "COMPUTEMCP_RC" not in command
    assert "base64 -d" in command
    assert 'cd -- "$_c"' in command
    assert _fallback_decodes_cwd(command, cwd)


@pytest.mark.parametrize("cwd", ["-it's", "-a$b", "-dir\n"])
def test_plain_fallback_base64_actual_unsafe_leading_hyphen_cwd(cwd):
    from compute_mcp.ssh_backend import _session_bootstrap_command

    command = _session_bootstrap_command(cwd, "a" * 2048)
    assert 'cd -- "$_c"' in command
    assert _fallback_decodes_cwd(command, cwd)


class _CollectWriter:
    def __init__(self):
        self.written = bytearray()
        self.eof = False
        self.closed = False

    def write(self, data):
        self.written.extend(data)

    async def drain(self):
        return None

    def write_eof(self):
        self.eof = True

    def close(self):
        self.closed = True


class _CollectReader:
    def __init__(self, chunks=(), *, block=False):
        self._chunks = list(chunks)
        self._block = block
        self.started = asyncio.Event()

    async def read(self, _n=-1):
        self.started.set()
        if self._block:
            await asyncio.Event().wait()
        if self._chunks:
            return self._chunks.pop(0)
        return b""


class _CollectProcess:
    def __init__(
        self,
        stdout_chunks=(),
        stderr_chunks=(),
        *,
        exit_status=0,
        block_reads=False,
    ):
        self.stdin = _CollectWriter()
        self.stdout = _CollectReader(stdout_chunks, block=block_reads)
        self.stderr = _CollectReader(stderr_chunks, block=block_reads)
        self.exit_status = exit_status
        self.exit_signal = None
        self.returncode = exit_status
        self.calls = []

    def kill(self):
        self.calls.append("kill")
        self.exit_status = -1
        self.returncode = -1

    def close(self):
        self.calls.append("close")

    async def wait_closed(self):
        self.calls.append("wait_closed")


async def _drain_pending_process_cleanups():
    from compute_mcp import ssh_backend

    while True:
        pending = list(ssh_backend._PENDING_PROCESS_CLEANUPS)
        if not pending:
            return
        await asyncio.gather(*pending, return_exceptions=True)


class _DelayedCreateConn:
    def __init__(self, process):
        self.process = process
        self.started = asyncio.Event()
        self.release = asyncio.Event()
        self.calls = []

    async def create_process(self, command, **kwargs):
        self.calls.append((command, kwargs))
        self.started.set()
        await self.release.wait()
        return self.process


class _RunCommandConn:
    def __init__(self, process=None):
        self.calls = []
        self.process = process if process is not None else _CollectProcess()

    async def create_process(self, command, **kwargs):
        self.calls.append((command, kwargs))
        return self.process

    async def run(self, *args, **kwargs):
        raise AssertionError("SSHBackend.run must use create_process")


@pytest.mark.parametrize(
    ("cwd", "operand"),
    [
        ("-", "./-"),
        ("-P", "./-P"),
        ("-L", "./-L"),
        ("-dir", "./-dir"),
        ("/work/-P", "/work/-P"),
    ],
)
async def test_run_cd_anchors_leading_hyphen_cwd(cwd, operand):
    from compute_mcp.ssh_backend import SSHBackend

    conn = _RunCommandConn()
    await SSHBackend().run(conn, "echo hi", cwd=cwd)
    assert conn.calls[0][0] == f"cd '{operand}' && echo hi"
    assert "cd --" not in conn.calls[0][0]


@pytest.mark.parametrize(
    ("shell", "shell_args"),
    [
        ("/bin/sh", ["-c"]),
        ("/bin/bash", ["-c"]),
        ("fish", ["--no-config", "-c"]),
        ("tcsh", ["-f", "-c"]),
        ("csh", ["-f", "-c"]),
    ],
)
@pytest.mark.parametrize("cwd_name", ["-", "-P", "-L", "-dir"])
async def test_run_cwd_works_in_posix_and_non_posix_shells(
    tmp_path, shell, shell_args, cwd_name
):
    from compute_mcp.ssh_backend import SSHBackend

    executable = shell if shell.startswith("/") else shutil.which(shell)
    if executable is None:
        pytest.skip(f"{shell} is not installed")
    target = tmp_path / cwd_name
    target.mkdir()
    conn = _RunCommandConn()
    await SSHBackend().run(conn, "pwd", cwd=cwd_name)
    command = conn.calls[0][0]
    assert "cd --" not in command
    assert "--" not in command
    result = subprocess.run(
        [executable, *shell_args, command],
        cwd=tmp_path,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == str(target)


@pytest.mark.parametrize(
    ("cwd", "direct"),
    [
        ("/work/safe_dir-1.2", True),
        ("/work/with space", True),
        # Backslash is an escape character inside single quotes in fish and
        # csh/tcsh even though POSIX _shquote leaves it untouched.
        (r"/work/a\b", False),
        ("/work/it's", False),
        ("/work/\u00e9", False),
        ("/work/a\nb", False),
        ("/work/a\n", False),
        ("/work/a\n\n", False),
        ("/work/a$b", False),
        ("/work/a!b", False),
    ],
)
def test_plain_fallback_direct_only_for_strict_safe_charset(cwd, direct):
    from compute_mcp.ssh_backend import _session_bootstrap_command

    # A long token forces the bounded no-integration fallback.
    command = _session_bootstrap_command(cwd, "a" * 2048)
    assert "COMPUTEMCP_RC" not in command
    assert "\n" not in command
    if direct:
        assert 'cd -- "$1"' in command
        assert "base64 -d" not in command
        assert command.endswith(" sh " + "'" + cwd + "'")
    else:
        assert 'cd -- "$1"' not in command
        assert "base64 -d" in command
        # The sentinel protects trailing newlines/x bytes through command
        # substitution and ${_c%x} strips exactly the appended sentinel.
        assert "printf x)" in command
        assert "_c=${_c%x}" in command
        assert _fallback_decodes_cwd(command, cwd)


@pytest.mark.parametrize(
    "cwd", ["/work/it'sx", "/work/it'sxx", "/work/it's\n", "/work/a\n\n"]
)
def test_plain_fallback_base64_sentinel_preserves_data_bytes(cwd):
    from compute_mcp.ssh_backend import _session_bootstrap_command

    command = _session_bootstrap_command(cwd, "a" * 2048)
    match = re.search(r"sh '([A-Za-z0-9+/=]+)'$", command)
    assert match is not None
    assert base64.b64decode(match.group(1), validate=True).decode("utf-8") == cwd


@pytest.mark.parametrize(
    "cwd",
    ["a" * 4097, "é" * 2049],
)
def test_bootstrap_command_rejects_over_limit_cwd(cwd):
    from compute_mcp.ssh_backend import SSHError, _session_bootstrap_command

    token = "0123456789abcdef01234567"
    with pytest.raises(SSHError, match="at most 4096 UTF-8 bytes"):
        _session_bootstrap_command(cwd, token)


async def test_create_session_rejects_over_limit_cwd_before_create_process():
    from compute_mcp.ssh_backend import SSHBackend, SSHError

    conn = _SessionProcessConn()
    with pytest.raises(SSHError, match="at most 4096 UTF-8 bytes"):
        await SSHBackend().create_session(conn, "a" * 4097, 80, 24)
    assert conn.calls == []


def test_bootstrap_script_falls_back_for_non_bash_and_missing_shell(tmp_path):
    from compute_mcp.ssh_backend import _session_bootstrap_script

    token = "0123456789abcdef01234567"
    script = _session_bootstrap_script(None, token)
    fake = tmp_path / "fake_shell"
    log = tmp_path / "args.log"
    _write_fake_shell(fake, log)
    env = dict(os.environ, SHELL=str(fake), LOG=str(log))
    result = subprocess.run(
        ["/bin/sh", "-c", script], env=env, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert log.read_text().strip() == "-l"

    # Missing expected shell falls back to a plain POSIX login shell.
    log.unlink()
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_sh = fake_bin / "sh"
    _write_fake_shell(fake_sh, log)
    env = {
        "SHELL": str(tmp_path / "missing_shell"),
        "PATH": str(fake_bin),
        "LOG": str(log),
    }
    result = subprocess.run(
        ["/bin/sh", "-c", script], env=env, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert log.read_text().strip() == "-l"


def test_bootstrap_script_cd_failure_stops_before_shell_startup(tmp_path):
    from compute_mcp.ssh_backend import _session_bootstrap_script

    token = "0123456789abcdef01234567"
    missing_cwd = tmp_path / "does-not-exist"
    script = _session_bootstrap_script(str(missing_cwd), token)
    assert script.startswith(
        f"cd -- '{missing_cwd}' || exit 1\n"
    )
    fake = tmp_path / "fake_shell"
    log = tmp_path / "args.log"
    _write_fake_shell(fake, log)
    env = dict(os.environ, SHELL=str(fake), LOG=str(log))
    result = subprocess.run(
        ["/bin/sh", "-c", script], env=env, capture_output=True, text=True
    )
    assert result.returncode == 1
    assert not log.exists()


def test_bootstrap_script_bash_rcfile_is_read_through_dev_fd(tmp_path):
    from compute_mcp.ssh_backend import _session_bootstrap_script
    from compute_mcp.session_markers import build_bash_wrapper_script

    token = "0123456789abcdef01234567"
    script = _session_bootstrap_script(None, token)
    fake = tmp_path / "bash"
    log = tmp_path / "args.log"
    rc = tmp_path / "rc"
    _write_fake_shell(fake, log, read_fd3_path=rc)
    env = dict(os.environ, SHELL=str(fake), LOG=str(log))
    result = subprocess.run(
        ["/bin/sh", "-c", script], env=env, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr
    assert log.read_text().strip() == "--rcfile /dev/fd/3 -i"
    assert rc.read_text() == build_bash_wrapper_script(token)


@pytest.mark.parametrize(
    ("shell", "shell_args"),
    [("/bin/sh", ["-c"]), ("/bin/bash", ["-c"]), ("fish", ["--no-config", "-c"]), ("tcsh", ["-f", "-c"])],
)
def test_bootstrap_command_parses_in_posix_and_non_posix_shells(
    tmp_path, shell, shell_args
):
    from compute_mcp.ssh_backend import _session_bootstrap_command

    executable = shell if shell.startswith("/") else shutil.which(shell)
    if executable is None:
        pytest.skip(f"{shell} is not installed")
    token = "0123456789abcdef01234567"
    command = _session_bootstrap_command(None, token)
    assert "\n" not in command
    fake = tmp_path / "fake_shell"
    log = tmp_path / "args.log"
    _write_fake_shell(fake, log)
    env = dict(os.environ, SHELL=str(fake), LOG=str(log))
    result = subprocess.run(
        [executable, *shell_args, command],
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert log.read_text().strip() == "-l"


@pytest.mark.parametrize(
    ("shell", "shell_args"),
    [("/bin/sh", ["-c"]), ("/bin/bash", ["-c"]), ("fish", ["--no-config", "-c"]), ("tcsh", ["-f", "-c"])],
)
@pytest.mark.parametrize(
    "cwd_name",
    ["work dir", "work\nit's", "work\\it", "work\n"],
)
def test_bootstrap_fallback_parses_in_posix_and_non_posix_shells(
    tmp_path, shell, shell_args, cwd_name
):
    from compute_mcp.ssh_backend import (
        SESSION_BOOTSTRAP_COMMAND_MAX_BYTES,
        _session_bootstrap_command,
    )

    executable = shell if shell.startswith("/") else shutil.which(shell)
    if executable is None:
        pytest.skip(f"{shell} is not installed")
    cwd = tmp_path / cwd_name
    cwd.mkdir()
    # A long token forces the bounded fallback for a short cwd; backslash,
    # quote, newline and trailing-newline cwds force base64 cwd transport.
    token = "a" * 2048
    command = _session_bootstrap_command(str(cwd), token)
    assert len(command.encode("utf-8")) <= SESSION_BOOTSTRAP_COMMAND_MAX_BYTES
    assert "COMPUTEMCP_RC" not in command
    assert "\n" not in command
    if cwd_name not in ("work dir",):
        assert "base64 -d" in command
    fake = tmp_path / "fake_shell"
    log = tmp_path / "args.log"
    pwd = tmp_path / "pwd.log"
    _write_fake_shell(fake, log, pwd_path=pwd)
    env = dict(os.environ, SHELL=str(fake), LOG=str(log))
    result = subprocess.run(
        [executable, *shell_args, command],
        env=env,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr
    assert log.read_text().strip() == "-l"
    assert pwd.read_bytes() == str(cwd).encode("utf-8")


async def test_channel_open_error_discards_cached_connection(monkeypatch):
    """A cached SHARED connection that cannot open a channel is dropped so the
    next request redials instead of failing the same way forever."""
    from compute_mcp.config import TargetConfig, TransportConfig
    from compute_mcp.ssh_backend import SSHBackend, SSHError

    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(kind="direct", remote_host="127.0.0.1", remote_port=2222),
    )
    dialed = []
    conns = []

    async def fake_dial(self, tgt, host, port, prompter=None, passphrase=None, username=None):
        dialed.append((host, port))
        conn = _ChannelOpenConn(_channel_open_error())
        conns.append(conn)
        return conn

    monkeypatch.setattr(SSHBackend, "_dial", fake_dial)

    backend = SSHBackend()
    conn = await backend.connection(target, "127.0.0.1", 2222)
    assert backend.known_targets() == ["hal"]

    with pytest.raises(SSHError) as excinfo:
        await backend.run(conn, "echo hi")

    assert "session channel" in str(excinfo.value)
    assert backend.known_targets() == []
    assert conns[0].closed is True

    await backend.connection(target, "127.0.0.1", 2222)
    assert dialed == [("127.0.0.1", 2222), ("127.0.0.1", 2222)]


# -- SFTP subsystem: bounded opens, retries and per-connection state --------


class _FakeSftpClient:
    def __init__(self, conn) -> None:
        self._conn = conn
        self.exited = False
        self.closed = False

    def exit(self) -> None:
        if not self.exited:
            self.exited = True
            self._conn.events.append("exit")
            self._conn.channels_open -= 1

    async def wait_closed(self) -> None:
        self.closed = True
        self._conn.events.append("wait_closed")


class _SftpConn:
    """Connection whose `start_sftp_client` follows a failure schedule.

    A schedule entry is either ``None``/absent (succeed), an int error code
    (raise ``ChannelOpenError``) or an exception instance to raise.
    """

    def __init__(self, failures=()) -> None:
        self.failures = list(failures)
        self.attempts = 0
        self.inflight = 0
        self.max_inflight = 0
        self.channels_open = 0
        self.max_channels = 0
        self.closed = False
        self.events: list[str] = []
        self.gate = None
        self.clients: list[_FakeSftpClient] = []

    def is_closed(self) -> bool:
        return self.closed

    def close(self) -> None:
        self.closed = True

    async def wait_closed(self) -> None:
        return None

    async def start_sftp_client(self):
        self.attempts += 1
        self.inflight += 1
        self.max_inflight = max(self.max_inflight, self.inflight)
        try:
            if self.gate is not None:
                await self.gate.wait()
            # Yield so a missing open lock would expose concurrent opens.
            await asyncio.sleep(0.01)
            failure = self.failures.pop(0) if self.failures else None
            if isinstance(failure, BaseException):
                raise failure
            if failure is not None:
                raise asyncssh.ChannelOpenError(failure, "Session request failed")
            self.channels_open += 1
            self.max_channels = max(self.max_channels, self.channels_open)
            client = _FakeSftpClient(self)
            self.clients.append(client)
            return client
        finally:
            self.inflight -= 1


async def _no_sleep(*_args, **_kwargs) -> None:
    return None


async def test_concurrent_sftp_opens_serialize():
    from compute_mcp.ssh_backend import SSHBackend

    conn = _SftpConn()
    backend = SSHBackend()

    async def use():
        async with backend.sftp_client(conn) as client:
            await asyncio.sleep(0.01)
            return client

    clients = await asyncio.gather(*[use() for _ in range(5)])
    assert conn.attempts == 5
    assert conn.max_inflight == 1
    assert all(client.exited for client in clients)


async def test_sftp_client_waits_for_close_before_next_use():
    """The bounded slot is released only after the channel is gone.

    A server that caps concurrent session channels must not see the next open
    while the previous SFTP channel is still counted.
    """
    from compute_mcp.ssh_backend import SSHBackend

    conn = _SftpConn()
    backend = SSHBackend()

    async with backend.sftp_client(conn) as client:
        conn.events.append("body")
    conn.events.append("after")

    assert conn.events == ["body", "exit", "wait_closed", "after"]
    assert client.closed is True


async def test_sftp_semaphore_bounds_concurrent_sessions():
    from compute_mcp.ssh_backend import SSHBackend

    conn = _SftpConn()
    backend = SSHBackend()

    async def use():
        async with backend.sftp_client(conn, max_sessions=2):
            await asyncio.sleep(0.05)

    await asyncio.gather(*[use() for _ in range(4)])
    assert conn.max_channels == 2


@pytest.mark.parametrize("code", [0xFFFFFFFF, asyncssh.OPEN_CONNECT_FAILED])
async def test_sftp_retries_transient_channel_errors(monkeypatch, code):
    from compute_mcp.ssh_backend import SSHBackend

    monkeypatch.setattr(asyncio, "sleep", _no_sleep)
    conn = _SftpConn([code])
    backend = SSHBackend()

    async with backend.sftp_client(conn) as client:
        assert isinstance(client, _FakeSftpClient)
    assert conn.attempts == 2
    assert client.exited is True


@pytest.mark.parametrize("code", [0xFFFFFFFF, asyncssh.OPEN_CONNECT_FAILED])
async def test_sftp_exhausted_retries_discard_connection(monkeypatch, code):
    from compute_mcp.ssh_backend import SSHBackend, SSHError

    monkeypatch.setattr(asyncio, "sleep", _no_sleep)
    conn = _SftpConn([code, code, code])
    backend = SSHBackend()
    discarded = []

    async def fake_discard(connection):
        discarded.append(connection)

    monkeypatch.setattr(backend, "discard_connection", fake_discard)

    with pytest.raises(SSHError) as excinfo:
        async with backend.sftp_client(conn):
            raise AssertionError("SFTP client must not be yielded")

    msg = str(excinfo.value)
    assert conn.attempts == 3
    assert discarded == [conn]
    assert "SFTP subsystem" in msg
    assert "MaxSessions" in msg
    assert "dedicated" in msg


async def test_sftp_prohibited_channel_open_is_not_retried(monkeypatch):
    from compute_mcp.ssh_backend import SSHBackend, SSHError

    monkeypatch.setattr(asyncio, "sleep", _no_sleep)
    conn = _SftpConn([asyncssh.OPEN_ADMINISTRATIVELY_PROHIBITED])
    backend = SSHBackend()
    discarded = []

    async def fake_discard(connection):
        discarded.append(connection)

    monkeypatch.setattr(backend, "discard_connection", fake_discard)

    with pytest.raises(SSHError) as excinfo:
        async with backend.sftp_client(conn):
            raise AssertionError("SFTP client must not be yielded")

    assert conn.attempts == 1
    assert discarded == []
    assert "SFTP subsystem" in str(excinfo.value)


async def test_sftp_non_channel_error_is_not_retried(monkeypatch):
    from compute_mcp.ssh_backend import SSHBackend, SSHError

    monkeypatch.setattr(asyncio, "sleep", _no_sleep)
    conn = _SftpConn([asyncssh.PermissionDenied("no sftp for you")])
    backend = SSHBackend()
    discarded = []

    async def fake_discard(connection):
        discarded.append(connection)

    monkeypatch.setattr(backend, "discard_connection", fake_discard)

    with pytest.raises(SSHError) as excinfo:
        async with backend.sftp_client(conn):
            raise AssertionError("SFTP client must not be yielded")

    assert conn.attempts == 1
    assert discarded == []
    assert "no sftp for you" in str(excinfo.value)


async def test_sftp_oserror_is_wrapped_not_retried(monkeypatch):
    from compute_mcp.ssh_backend import SSHBackend, SSHError

    monkeypatch.setattr(asyncio, "sleep", _no_sleep)
    conn = _SftpConn([OSError("socket file descriptor lost")])
    backend = SSHBackend()
    discarded = []

    async def fake_discard(connection):
        discarded.append(connection)

    monkeypatch.setattr(backend, "discard_connection", fake_discard)

    with pytest.raises(SSHError) as excinfo:
        async with backend.sftp_client(conn):
            raise AssertionError("SFTP client must not be yielded")

    assert conn.attempts == 1
    assert discarded == []
    assert "SFTP subsystem" in str(excinfo.value)
    assert "socket file descriptor lost" in str(excinfo.value)


async def test_sftp_cancellation_while_waiting_for_open_lock():
    from compute_mcp.ssh_backend import SSHBackend

    conn = _SftpConn()
    conn.gate = asyncio.Event()
    backend = SSHBackend()

    async def use():
        async with backend.sftp_client(conn) as client:
            return client

    holder = asyncio.create_task(use())
    for _ in range(1000):
        if conn.attempts:
            break
        await asyncio.sleep(0.001)
    assert conn.attempts == 1

    waiter = asyncio.create_task(use())
    await asyncio.sleep(0.01)
    waiter.cancel()
    with pytest.raises(asyncio.CancelledError):
        await waiter

    conn.gate.set()
    await asyncio.wait_for(holder, 1.0)

    # The lock must be free again after both the cancellation and the holder.
    conn.gate = None
    client = await asyncio.wait_for(use(), 1.0)
    assert client.exited is True


async def test_sftp_state_released_for_one_shot_connection():
    from compute_mcp.ssh_backend import SSHBackend

    conn = _SftpConn()
    backend = SSHBackend()
    async with backend.sftp_client(conn):
        assert id(conn) in backend._sftp_locks
        assert id(conn) in backend._sftp_sems

    assert id(conn) not in backend._sftp_locks
    assert id(conn) not in backend._sftp_sems


async def test_sftp_state_released_on_redial(monkeypatch):
    from compute_mcp.config import TargetConfig, TransportConfig
    from compute_mcp.ssh_backend import SSHBackend

    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(
            kind="direct", remote_host="127.0.0.1", remote_port=2222
        ),
    )
    old = _SftpConn()
    new = _SftpConn()
    dialed = iter([old, new])

    async def fake_dial(
        self, tgt, host, port, prompter=None, passphrase=None, username=None
    ):
        return next(dialed)

    monkeypatch.setattr(SSHBackend, "_dial", fake_dial)
    backend = SSHBackend()
    conn = await backend.connection(target, "127.0.0.1", 2222)
    async with backend.sftp_client(conn):
        pass
    assert id(conn) in backend._sftp_locks

    # A closed cached connection triggers the redial cleanup path.
    conn.closed = True
    assert await backend.connection(target, "127.0.0.1", 2222) is new
    assert id(old) not in backend._sftp_locks
    assert id(old) not in backend._sftp_sems


async def test_channel_open_retry_retries_a_refused_open(monkeypatch):
    from compute_mcp.ssh_backend import with_channel_open_retry

    monkeypatch.setattr(asyncio, "sleep", _no_sleep)
    calls = []

    async def operation():
        calls.append(1)
        if len(calls) == 1:
            raise asyncssh.ChannelOpenError(
                asyncssh.OPEN_CONNECT_FAILED, "open failed"
            )
        return "ok"

    assert await with_channel_open_retry(operation) == "ok"
    assert len(calls) == 2


async def test_channel_open_retry_gives_up_after_the_budget(monkeypatch):
    from compute_mcp.ssh_backend import (
        ROUTE_SESSION_ATTEMPTS,
        with_channel_open_retry,
    )

    monkeypatch.setattr(asyncio, "sleep", _no_sleep)
    calls = []

    async def operation():
        calls.append(1)
        raise asyncssh.ChannelOpenError(asyncssh.OPEN_CONNECT_FAILED, "open failed")

    with pytest.raises(asyncssh.ChannelOpenError):
        await with_channel_open_retry(operation)
    assert len(calls) == ROUTE_SESSION_ATTEMPTS


async def test_channel_open_retry_does_not_retry_other_errors(monkeypatch):
    from compute_mcp.ssh_backend import with_channel_open_retry

    monkeypatch.setattr(asyncio, "sleep", _no_sleep)
    calls = []

    async def operation():
        calls.append(1)
        raise ValueError("not a channel open failure")

    with pytest.raises(ValueError):
        await with_channel_open_retry(operation)
    assert len(calls) == 1


# ---------------------------------------------------------------------------
# Job-keyed connection cache (Slurm/mux path)
# ---------------------------------------------------------------------------

def _job_cache_backend(monkeypatch):
    """Return a backend with a recording fake container dial."""
    from compute_mcp.ssh_backend import SSHBackend

    dialed = []
    conns = []

    async def fake_dial(
        self, tgt, host, port, prompter=None, passphrase=None,
        username=None, sock=None,
    ):
        dialed.append((host, port))
        conn = _FakeSessionConn()
        conns.append(conn)
        return conn

    monkeypatch.setattr(SSHBackend, "_dial", fake_dial)
    return SSHBackend(), dialed, conns


async def test_job_connection_keyed_by_job_and_generation(monkeypatch):
    from compute_mcp.ssh_backend import SSHBackend  # noqa: F401

    target = _tunnel_target_for_cache()
    backend, dialed, conns = _job_cache_backend(monkeypatch)

    a1 = await backend.job_connection(
        target, "A", "127.0.0.1", 2222, generation=1
    )
    again = await backend.job_connection(
        target, "A", "127.0.0.1", 2222, generation=1
    )
    b1 = await backend.job_connection(
        target, "B", "127.0.0.1", 2222, generation=1
    )
    assert a1 is again
    assert a1 is not b1
    assert dialed == [("127.0.0.1", 2222), ("127.0.0.1", 2222)]
    # Legacy/target-keyed state is untouched by the job path.
    assert backend.known_targets() == []
    assert sorted(backend.known_jobs()) == [("A", 1), ("B", 1)]


async def test_job_generation_fence_closes_old_and_keeps_other_jobs(
    monkeypatch,
):
    from compute_mcp.ssh_backend import SSHBackend  # noqa: F401

    target = _tunnel_target_for_cache()
    backend, _dialed, conns = _job_cache_backend(monkeypatch)
    a1 = await backend.job_connection(
        target, "A", "127.0.0.1", 2222, generation=1
    )
    b1 = await backend.job_connection(
        target, "B", "127.0.0.1", 2222, generation=1
    )
    a2 = await backend.job_connection(
        target, "A", "127.0.0.1", 2222, generation=2
    )
    assert a2 is not a1
    assert a1.is_closed() is True
    assert b1.is_closed() is False
    assert sorted(backend.known_jobs()) == [("A", 2), ("B", 1)]

    # A stale generation request is refused instead of resurrecting old state.
    with pytest.raises(Exception, match="stale"):
        await backend.job_connection(
            target, "A", "127.0.0.1", 2222, generation=1
        )
    assert sorted(backend.known_jobs()) == [("A", 2), ("B", 1)]


async def test_disconnect_job_b_keeps_a_connection_and_sftp_state(monkeypatch):
    from compute_mcp.ssh_backend import SSHBackend  # noqa: F401

    target = _tunnel_target_for_cache()
    backend, _dialed, _conns = _job_cache_backend(monkeypatch)
    a1 = await backend.job_connection(
        target, "A", "127.0.0.1", 2222, generation=7
    )
    b1 = await backend.job_connection(
        target, "B", "127.0.0.1", 2222, generation=7
    )
    backend._sftp_sem(a1, 4)
    backend._sftp_sem(b1, 4)
    backend._sftp_open_lock(a1)
    backend._sftp_open_lock(b1)
    assert ("A", 7) in backend._sftp_locks
    assert ("B", 7) in backend._sftp_locks

    await backend.disconnect_job("B")
    assert b1.is_closed() is True
    assert a1.is_closed() is False
    assert ("A", 7) in backend._sftp_locks
    assert ("A", 7) in backend._sftp_sems
    assert ("B", 7) not in backend._sftp_locks
    assert ("B", 7) not in backend._sftp_sems
    assert backend.known_jobs() == [("A", 7)]


async def test_job_endpoint_change_redials_only_that_job(monkeypatch):
    target = _tunnel_target_for_cache()
    backend, dialed, _conns = _job_cache_backend(monkeypatch)
    a1 = await backend.job_connection(
        target, "A", "127.0.0.1", 2222, generation=3
    )
    a2 = await backend.job_connection(
        target, "A", "127.0.0.1", 3001, generation=3
    )
    assert a2 is not a1
    assert a1.is_closed() is True
    assert dialed == [("127.0.0.1", 2222), ("127.0.0.1", 3001)]
    assert backend.known_jobs() == [("A", 3)]


class _ExitedHelperWriter:
    """stdin of a helper process that has already exited."""

    def write(self, data):
        pass

    async def drain(self):
        pass

    def write_eof(self):
        pass

    def close(self):
        pass

    def is_closing(self):
        return True


class _ExitedHelperConnection:
    """A route whose helper prints an error and exits before VERSION."""

    def __init__(self, stderr: bytes) -> None:
        self._stderr = stderr
        self.commands: list[str] = []

    def is_closed(self) -> bool:
        return False

    async def create_process(self, command, **kwargs):
        self.commands.append(command)
        stdout = asyncio.StreamReader()
        stdout.feed_eof()
        stderr = asyncio.StreamReader()
        stderr.feed_data(self._stderr)
        stderr.feed_eof()
        return SimpleNamespace(
            stdout=stdout,
            stderr=stderr,
            stdin=_ExitedHelperWriter(),
            close=lambda: None,
        )


async def test_mux_handshake_failure_names_what_the_helper_printed():
    """The helper's stderr is the only clue when it exits before VERSION."""
    message = (
        b"python3: can't open file '/home/u/$HOME/cmcp/computemcp-mux.py': "
        b"[Errno 2] No such file or directory\n"
    )
    connection = _ExitedHelperConnection(message)
    transport = RouteMuxTransport(
        connection,
        ("python3", "/home/u/cmcp/computemcp-mux.py"),
        limits=MuxLimits(handshake_timeout=2.0),
    )
    with pytest.raises(MuxTransportError) as excinfo:
        await transport.start()
    text = str(excinfo.value)
    assert text.startswith(
        "route mux helper did not complete its version handshake: "
    )
    assert "No such file or directory" in text
    assert connection.commands == ["python3 /home/u/cmcp/computemcp-mux.py"]


# ---------------------------------------------------------------------------
# Fixed typed helper invocation
# ---------------------------------------------------------------------------


class _HelperWriter:
    def __init__(self) -> None:
        self.written = bytearray()
        self.eof = False
        self.closed = False

    def write(self, data: bytes) -> None:
        self.written.extend(data)

    async def drain(self) -> None:
        return None

    def write_eof(self) -> None:
        self.eof = True

    def close(self) -> None:
        self.closed = True

    async def wait_closed(self) -> None:
        return None


class _HelperReader:
    def __init__(self, chunks) -> None:
        self._chunks = list(chunks)

    async def read(self, _n=-1) -> bytes:
        if self._chunks:
            return self._chunks.pop(0)
        return b""


class _HelperProcess:
    def __init__(self, stdout_chunks, stderr_chunks=(b"",), exit_status=0) -> None:
        self.stdin = _HelperWriter()
        self.stdout = _HelperReader(stdout_chunks)
        self.stderr = _HelperReader(stderr_chunks)
        self.exit_status = exit_status
        self.calls: list[str] = []

    def terminate(self) -> None:
        self.calls.append("terminate")

    def kill(self) -> None:
        self.calls.append("kill")

    def close(self) -> None:
        self.calls.append("close")

    async def wait_closed(self) -> None:
        return None


class _RunHelperConn:
    def __init__(self, process=None, error=None) -> None:
        self.process = process
        self.error = error
        self.commands: list[str] = []
        self.kwargs: list[dict] = []
        self.closed = False

    def is_closed(self) -> bool:
        return False

    def close(self) -> None:
        self.closed = True

    async def create_process(self, command, **kwargs):
        self.commands.append(command)
        self.kwargs.append(kwargs)
        if self.error is not None:
            raise self.error
        return self.process


async def test_t01_run_helper_fixed_argv_clean_env_and_bounded_io(tmp_path):
    from compute_mcp.ssh_backend import (
        HELPER_SYSTEM_PATH,
        HelperUnavailable,
        helper_environment,
        run_helper,
    )

    tools_dir = tmp_path / "slurm-tools"
    tools_dir.mkdir()
    process = _HelperProcess(
        [b'{"status":"ok"}'],
        [b"diagnostic"],
        exit_status=0,
    )
    conn = _RunHelperConn(process)
    env = helper_environment(tools_dir=str(tools_dir))
    result = await run_helper(
        conn,
        ("python3", "/scratch/agent/bundle/computemcp-slurm-ops.py"),
        stdin=b'{"op":"INSPECT","request_id":"r1"}',
        timeout=5.0,
        env=env,
        max_output_bytes=1024,
    )
    assert result.exit_status == 0
    assert result.stdout == b'{"status":"ok"}'
    assert result.stderr == b"diagnostic"
    assert len(conn.commands) == 1
    command = conn.commands[0]
    assert command.startswith("/usr/bin/env -i ")
    assert f"PATH={tools_dir}:{HELPER_SYSTEM_PATH}" in command
    assert "LANG=C" in command
    assert "LC_ALL=C" in command
    assert f"COMPUTEMCP_SLURM_TOOLS_DIR={tools_dir}" in command
    assert "python3" in command
    assert "/scratch/agent/bundle/computemcp-slurm-ops.py" in command
    # No request data or shell is present in the fixed command line.
    assert "request_id" not in command
    assert "INSPECT" not in command
    assert "bash" not in command and " -c " not in command
    assert conn.kwargs[0]["request_pty"] is False
    assert conn.kwargs[0]["encoding"] is None
    assert bytes(process.stdin.written) == b'{"op":"INSPECT","request_id":"r1"}'
    assert process.stdin.eof is True

    for hostile in (
        {"LD_PRELOAD": "/tmp/evil.so"},
        {"SBATCH_OPTIONS": "--wrap=evil"},
        {"SLURM_CONF": "/tmp/slurm.conf"},
        {"PATH": "/tmp/evil"},
        {"LANG": "C.UTF-8"},
    ):
        with pytest.raises(HelperUnavailable):
            helper_environment(extra=hostile)
    with pytest.raises(HelperUnavailable):
        helper_environment(tools_dir="relative")
    with pytest.raises(HelperUnavailable):
        helper_environment(tools_dir="/opt/a:/opt/b")
    for bad in (
        {"COMPUTEMCP_SLURM_PATH": "relative/bin"},
        {"COMPUTEMCP_SLURM_PATH": "/opt/a:/opt/b:c"},
        {"COMPUTEMCP_SLURM_CONF": "relative.conf"},
        {"COMPUTEMCP_SLURM_CONF": "/etc/slurm.conf\r"},
    ):
        with pytest.raises(HelperUnavailable):
            helper_environment(extra=bad)


async def test_t03_run_helper_channel_refusal_is_unavailable_without_redial():
    from compute_mcp.ssh_backend import HelperUnavailable, run_helper

    error = asyncssh.ChannelOpenError(
        asyncssh.OPEN_CONNECT_FAILED, "channel refused"
    )
    conn = _RunHelperConn(error=error)
    with pytest.raises(HelperUnavailable) as excinfo:
        await run_helper(
            conn,
            ("python3", "/scratch/agent/bundle/computemcp-slurm-ops.py"),
            stdin=b"{}",
            timeout=1.0,
        )
    message = str(excinfo.value)
    assert "session channel" in message
    assert "MaxSessions" in message
    # No redial/discard/close and no second attempt.
    assert conn.closed is False
    assert len(conn.commands) == 1


def test_slurm_transport_env_rejects_removed_helper_path_alias():
    from compute_mcp.ssh_backend import HelperUnavailable, slurm_transport_env

    with pytest.raises(HelperUnavailable, match="COMPUTEMCP_SLURM_HELPER_PATH"):
        slurm_transport_env(
            {"COMPUTEMCP_SLURM_HELPER_PATH": "/opt/site/bin"}
        )
    with pytest.raises(HelperUnavailable, match="COMPUTEMCP_SLURM_HELPER_PATH"):
        slurm_transport_env(
            {
                "COMPUTEMCP_SLURM_PATH": "/opt/site/bin",
                "COMPUTEMCP_SLURM_HELPER_PATH": "/opt/other",
            }
        )
    tools, extra = slurm_transport_env(
        {"COMPUTEMCP_SLURM_PATH": "/opt/site/bin"}
    )
    assert tools is None
    assert extra == {"COMPUTEMCP_SLURM_PATH": "/opt/site/bin"}


async def test_disconnect_clears_target_job_connections_and_sftp(monkeypatch):
    target = _tunnel_target_for_cache()
    backend, _dialed, _conns = _job_cache_backend(monkeypatch)
    conn = await backend.job_connection(
        target, "A", "127.0.0.1", 2222, generation=1
    )
    backend._sftp_sem(conn, 4)
    backend._sftp_open_lock(conn)
    assert ("A", 1) in backend._sftp_locks
    await backend.disconnect(target.name)
    assert conn.is_closed() is True
    assert backend.known_jobs() == []
    assert ("A", 1) not in backend._sftp_locks
    assert ("A", 1) not in backend._sftp_sems


async def test_inflight_job_dial_racing_disconnect_cannot_cache_stale(monkeypatch):
    from compute_mcp.ssh_backend import SSHBackend, StaleConnectionError

    target = _tunnel_target_for_cache()
    started = asyncio.Event()
    release = asyncio.Event()
    conns = []
    dialed = []

    async def fake_dial(
        self, tgt, host, port, prompter=None, passphrase=None,
        username=None, sock=None,
    ):
        conn = _FakeSessionConn()
        conns.append(conn)
        dialed.append((host, port))
        if len(conns) == 1:
            started.set()
            await release.wait()
        return conn

    monkeypatch.setattr(SSHBackend, "_dial", fake_dial)
    backend = SSHBackend()
    dial_task = asyncio.create_task(
        backend.job_connection(
            target, "A", "127.0.0.1", 2222, generation=1
        )
    )
    await started.wait()
    disconnect_task = asyncio.create_task(backend.disconnect(target.name))
    await asyncio.sleep(0)
    release.set()
    with pytest.raises(StaleConnectionError):
        await dial_task
    await disconnect_task
    assert conns[0].is_closed() is True
    assert backend.known_jobs() == []
    # A fresh request after the invalidation redials and caches the new
    # connection, with no stale generation resurrected.
    fresh = await backend.job_connection(
        target, "A", "127.0.0.1", 2222, generation=1
    )
    assert fresh is conns[1]
    assert fresh.is_closed() is False
    assert backend.known_jobs() == [("A", 1)]
    assert dialed == [("127.0.0.1", 2222), ("127.0.0.1", 2222)]


async def test_inflight_job_dial_racing_disconnect_job_cannot_cache_stale(
    monkeypatch,
):
    from compute_mcp.ssh_backend import SSHBackend, StaleConnectionError

    target = _tunnel_target_for_cache()
    started = asyncio.Event()
    release = asyncio.Event()
    conns = []

    async def fake_dial(
        self, tgt, host, port, prompter=None, passphrase=None,
        username=None, sock=None,
    ):
        conn = _FakeSessionConn()
        conns.append(conn)
        if len(conns) == 1:
            started.set()
            await release.wait()
        return conn

    monkeypatch.setattr(SSHBackend, "_dial", fake_dial)
    backend = SSHBackend()
    dial_task = asyncio.create_task(
        backend.job_connection(
            target, "A", "127.0.0.1", 2222, generation=1
        )
    )
    await started.wait()
    # disconnect_job must return while the dial is blocked and fence it.
    await asyncio.wait_for(backend.disconnect_job("A"), 1.0)
    assert backend.known_jobs() == []
    assert conns[0].is_closed() is False
    release.set()
    with pytest.raises(StaleConnectionError, match="stale"):
        await dial_task
    assert conns[0].is_closed() is True
    assert backend.known_jobs() == []
    assert id(conns[0]) not in backend._conn_job_keys
    # A dial started after the disconnect is not fenced and caches normally.
    fresh = await backend.job_connection(
        target, "A", "127.0.0.1", 2222, generation=1
    )
    assert fresh is conns[1]
    assert fresh.is_closed() is False
    assert backend.known_jobs() == [("A", 1)]


async def test_queued_job_connection_behind_inflight_dial_rejected_on_disconnect(
    monkeypatch,
):
    from compute_mcp.ssh_backend import SSHBackend, StaleConnectionError

    target = _tunnel_target_for_cache()
    started = asyncio.Event()
    release = asyncio.Event()
    conns = []

    async def fake_dial(
        self, tgt, host, port, prompter=None, passphrase=None,
        username=None, sock=None,
    ):
        conn = _FakeSessionConn()
        conns.append(conn)
        if len(conns) == 1:
            started.set()
            await release.wait()
        return conn

    monkeypatch.setattr(SSHBackend, "_dial", fake_dial)
    backend = SSHBackend()
    dial_task = asyncio.create_task(
        backend.job_connection(
            target, "A", "127.0.0.1", 2222, generation=1
        )
    )
    await started.wait()
    # Second caller queues on the job lock and captures the current fence.
    queued_task = asyncio.create_task(
        backend.job_connection(
            target, "A", "127.0.0.1", 2222, generation=1
        )
    )
    await asyncio.sleep(0)
    # Fence the job while the first dial is still in flight.
    await asyncio.wait_for(backend.disconnect_job("A"), 1.0)
    release.set()
    with pytest.raises(StaleConnectionError, match="stale"):
        await dial_task
    with pytest.raises(StaleConnectionError, match="stale"):
        await queued_task
    # The queued waiter is rejected on fence before it can reuse or redial.
    assert len(conns) == 1
    assert conns[0].is_closed() is True
    assert backend.known_jobs() == []


async def test_concurrent_job_generations_keep_only_newest(monkeypatch):
    from compute_mcp.ssh_backend import SSHBackend, StaleConnectionError

    target = _tunnel_target_for_cache()
    gen1_started = asyncio.Event()
    gen1_release = asyncio.Event()
    conns = []

    async def fake_dial(
        self, tgt, host, port, prompter=None, passphrase=None,
        username=None, sock=None,
    ):
        conn = _FakeSessionConn()
        conns.append(conn)
        if len(conns) == 1:
            gen1_started.set()
            await gen1_release.wait()
        return conn

    monkeypatch.setattr(SSHBackend, "_dial", fake_dial)
    backend = SSHBackend()
    gen1_task = asyncio.create_task(
        backend.job_connection(
            target, "A", "127.0.0.1", 2222, generation=1
        )
    )
    await gen1_started.wait()
    gen2 = await backend.job_connection(
        target, "A", "127.0.0.1", 2222, generation=2
    )
    gen1_release.set()
    with pytest.raises(StaleConnectionError, match="stale"):
        await gen1_task
    assert conns[0].is_closed() is True
    assert gen2 is conns[1]
    assert gen2.is_closed() is False
    assert backend.known_jobs() == [("A", 2)]
    assert (
        await backend.job_connection(
            target, "A", "127.0.0.1", 2222, generation=2
        )
        is gen2
    )


class _FakeMuxStream:
    def __init__(self) -> None:
        self.reset_reasons = []

    async def read(self, _n=-1):
        await asyncio.Event().wait()

    async def write(self, _data):
        return None

    async def close(self):
        return None

    async def reset(self, reason="reset"):
        self.reset_reasons.append(reason)


class _FakeMuxTransport:
    def __init__(self, stream) -> None:
        self.stream = stream
        self.opened = []

    async def open_stream(self, job_id, endpoint):
        self.opened.append((job_id, endpoint))
        return self.stream


async def test_mux_dial_host_key_error_closes_both_socketpair_fds(monkeypatch):
    import compute_mcp.ssh_backend as ssh_backend
    from compute_mcp.ssh_backend import HostKeyError, SSHBackend

    target = dataclasses.replace(
        _tunnel_target_for_cache(), host_key_check="on"
    )
    stream = _FakeMuxStream()
    transport = _FakeMuxTransport(stream)
    sockets = []
    real_socketpair = ssh_backend.socket.socketpair

    def recording_socketpair(*args, **kwargs):
        left, right = real_socketpair(*args, **kwargs)
        sockets.extend((left, right))
        return left, right

    monkeypatch.setattr(
        ssh_backend.socket, "socketpair", recording_socketpair
    )
    backend = SSHBackend()
    with pytest.raises(HostKeyError):
        await backend.job_connection(
            target,
            "A",
            "127.0.0.1",
            2222,
            generation=1,
            transport=transport,
        )
    assert transport.opened == [("A", "127.0.0.1:2222")]
    assert len(sockets) == 2
    assert [sock.fileno() for sock in sockets] == [-1, -1]
    assert stream.reset_reasons == ["container dial failed"]
    assert backend.known_jobs() == []


def test_tools_dir_owner_and_write_bits_validated(tmp_path, monkeypatch):
    import os
    import stat as stat_module

    import compute_mcp.ssh_backend as ssh_backend

    tools = tmp_path / "tools"
    tools.mkdir()
    env = ssh_backend.helper_environment(tools_dir=str(tools))
    assert env["COMPUTEMCP_SLURM_TOOLS_DIR"] == str(tools)

    os.chmod(tools, 0o777)
    with pytest.raises(ssh_backend.HelperUnavailable):
        ssh_backend.helper_environment(tools_dir=str(tools))
    os.chmod(tools, 0o755)

    real_lstat = os.lstat
    fake = SimpleNamespace(
        st_mode=stat_module.S_IFDIR | 0o755,
        st_uid=12345,
    )
    monkeypatch.setattr(
        ssh_backend.os,
        "lstat",
        lambda path, *args, **kwargs: fake
        if str(path) == str(tools)
        else real_lstat(path, *args, **kwargs),
    )
    with pytest.raises(ssh_backend.HelperUnavailable):
        ssh_backend.helper_environment(tools_dir=str(tools))


def test_site_path_owner_and_write_bits_validated(tmp_path, monkeypatch):
    import os
    import stat as stat_module

    import compute_mcp.ssh_backend as ssh_backend

    site = tmp_path / "site-bin"
    site.mkdir()
    env = ssh_backend.helper_environment(
        extra={"COMPUTEMCP_SLURM_PATH": str(site)}
    )
    assert env["COMPUTEMCP_SLURM_PATH"] == str(site)
    assert env["PATH"].startswith(f"{site}:/usr/local/bin:/usr/bin:/bin")

    for mode in (0o775, 0o777):
        os.chmod(site, mode)
        with pytest.raises(ssh_backend.HelperUnavailable):
            ssh_backend.helper_environment(
                extra={"COMPUTEMCP_SLURM_PATH": str(site)}
            )
    os.chmod(site, 0o755)

    real_lstat = os.lstat
    fake = SimpleNamespace(
        st_mode=stat_module.S_IFDIR | 0o755,
        st_uid=12345,
    )
    monkeypatch.setattr(
        ssh_backend.os,
        "lstat",
        lambda path, *args, **kwargs: fake
        if str(path) == str(site)
        else real_lstat(path, *args, **kwargs),
    )
    with pytest.raises(ssh_backend.HelperUnavailable):
        ssh_backend.helper_environment(
            extra={"COMPUTEMCP_SLURM_PATH": str(site)}
        )


def test_site_path_rejects_symlinks_and_unsafe_ancestors(tmp_path, monkeypatch):
    import os
    import stat as stat_module

    import compute_mcp.ssh_backend as ssh_backend

    real_site = tmp_path / "real-site"
    real_site.mkdir()
    # Normal tmp_path lives below the root-owned sticky /tmp ancestor and is
    # accepted.
    assert ssh_backend.helper_environment(
        extra={"COMPUTEMCP_SLURM_PATH": str(real_site)}
    )["COMPUTEMCP_SLURM_PATH"] == str(real_site)

    link_site = tmp_path / "link-site"
    link_site.symlink_to(real_site, target_is_directory=True)
    with pytest.raises(ssh_backend.HelperUnavailable, match="symlink"):
        ssh_backend.helper_environment(
            extra={"COMPUTEMCP_SLURM_PATH": str(link_site)}
        )

    real_parent = tmp_path / "real-parent"
    real_parent.mkdir()
    (real_parent / "site").mkdir()
    link_parent = tmp_path / "link-parent"
    link_parent.symlink_to(real_parent, target_is_directory=True)
    with pytest.raises(ssh_backend.HelperUnavailable, match="symlink"):
        ssh_backend.helper_environment(
            extra={"COMPUTEMCP_SLURM_PATH": str(link_parent / "site")}
        )

    unsafe_parent = tmp_path / "unsafe-parent"
    unsafe_parent.mkdir()
    unsafe_child = unsafe_parent / "site"
    unsafe_child.mkdir()
    unsafe_child.chmod(0o755)
    unsafe_parent.chmod(0o777)
    try:
        with pytest.raises(ssh_backend.HelperUnavailable, match="writable"):
            ssh_backend.helper_environment(
                extra={"COMPUTEMCP_SLURM_PATH": str(unsafe_child)}
            )
    finally:
        unsafe_parent.chmod(0o700)

    foreign_parent = tmp_path / "foreign-parent"
    foreign_parent.mkdir()
    foreign_child = foreign_parent / "site"
    foreign_child.mkdir()
    real_lstat = os.lstat
    fake = SimpleNamespace(
        st_mode=stat_module.S_IFDIR | 0o755,
        st_uid=os.geteuid() + 12345,
    )
    monkeypatch.setattr(
        ssh_backend.os,
        "lstat",
        lambda path, *args, **kwargs: fake
        if str(path) == str(foreign_parent)
        else real_lstat(path, *args, **kwargs),
    )
    with pytest.raises(ssh_backend.HelperUnavailable, match="owned"):
        ssh_backend.helper_environment(
            extra={"COMPUTEMCP_SLURM_PATH": str(foreign_child)}
        )

    # Tools directory follows the same final/ancestor rules.
    with pytest.raises(ssh_backend.HelperUnavailable, match="symlink"):
        ssh_backend.helper_environment(
            tools_dir=str(link_site), extra={"COMPUTEMCP_SLURM_PATH": str(real_site)}
        )


def test_tools_dir_uses_safe_path_entry_validation(tmp_path):
    import compute_mcp.ssh_backend as ssh_backend

    good = tmp_path / "tools"
    good.mkdir()
    assert ssh_backend.helper_environment(tools_dir=str(good))[
        "COMPUTEMCP_SLURM_TOOLS_DIR"
    ] == str(good)
    for bad in (
        "/opt/tools with space",
        "/opt/tools\t",
        "/opt/tools\n",
        "/opt/tools\r",
        "/opt/tools\x00",
        "/opt/tools/",
        "/opt/../tools",
        "/opt//tools",
        "/",
        "/opt/a:b",
        "relative/tools",
    ):
        with pytest.raises(ssh_backend.HelperUnavailable):
            ssh_backend.helper_environment(tools_dir=bad)
        with pytest.raises(ssh_backend.HelperUnavailable):
            ssh_backend.build_helper_command(
                ("python3", "/bundle/helper.py"),
                {
                    "PATH": f"{bad}:/usr/local/bin:/usr/bin:/bin",
                    "LANG": "C",
                    "LC_ALL": "C",
                    "COMPUTEMCP_SLURM_TOOLS_DIR": bad,
                },
            )


def test_build_helper_command_enforces_fixed_env_contract():
    import compute_mcp.ssh_backend as ssh_backend

    valid = ssh_backend.helper_environment()
    command = ssh_backend.build_helper_command(
        ("python3", "/bundle/helper.py"), valid
    )
    assert command.startswith("/usr/bin/env -i ")
    for bad_env in (
        {},
        {"LANG": "C", "LC_ALL": "C"},
        {"PATH": "/etc", "LANG": "C", "LC_ALL": "C"},
        {
            "PATH": ssh_backend.HELPER_SYSTEM_PATH,
            "LANG": "C",
        },
        {
            "PATH": ssh_backend.HELPER_SYSTEM_PATH,
            "LC_ALL": "C",
        },
        {
            "PATH": ssh_backend.HELPER_SYSTEM_PATH,
            "LANG": "C.UTF-8",
            "LC_ALL": "C",
        },
        {
            "PATH": ssh_backend.HELPER_SYSTEM_PATH,
            "LANG": "C",
            "LC_ALL": "C.UTF-8",
        },
        {
            "PATH": "/usr/bin:/usr/local/bin:/bin",
            "LANG": "C",
            "LC_ALL": "C",
        },
    ):
        with pytest.raises(ssh_backend.HelperUnavailable):
            ssh_backend.build_helper_command(
                ("python3", "/bundle/helper.py"), bad_env
            )
    direct = ssh_backend.build_helper_command(
        ("python3", "/bundle/helper.py"),
        {
            "PATH": ssh_backend.HELPER_SYSTEM_PATH,
            "LANG": "C",
            "LC_ALL": "C",
        },
    )
    assert "PATH=/usr/local/bin:/usr/bin:/bin" in direct


async def test_route_mux_transport_close_clears_started_and_blocks_start():
    class _OpenConn:
        def is_closed(self) -> bool:
            return False

    transport = RouteMuxTransport(_OpenConn(), ("python3", "/bundle/mux.py"))
    transport._started = True
    await transport.close()
    assert transport.started is False
    assert transport.is_alive() is False
    with pytest.raises(MuxTransportError):
        await transport.start()


def test_validate_slurm_conf_rejects_control_characters():
    import compute_mcp.ssh_backend as ssh_backend

    assert ssh_backend._validate_slurm_conf("/etc/slurm/slurm.conf") == (
        "/etc/slurm/slurm.conf"
    )
    for bad in (
        "/etc/slurm/slurm.conf\x00",
        "/etc/slurm/slurm.conf\n",
        "/etc/slurm/slurm.conf\r",
        "/etc/slurm\n/slurm.conf",
    ):
        with pytest.raises(ssh_backend.HelperUnavailable):
            ssh_backend._validate_slurm_conf(bad)


async def test_route_mux_transport_close_during_blocked_create_process():
    entered = asyncio.Event()
    release = asyncio.Event()

    class _Process:
        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True

        async def wait_closed(self) -> None:
            return None

    process = _Process()

    class _BlockedConn:
        def is_closed(self) -> bool:
            return False

        async def create_process(self, command, **kwargs):
            entered.set()
            await release.wait()
            return process

    transport = RouteMuxTransport(_BlockedConn(), ("python3", "/bundle/mux.py"))
    start_task = asyncio.create_task(transport.start())
    await asyncio.wait_for(entered.wait(), 1.0)
    await asyncio.wait_for(transport.close(), 1.0)
    assert transport.started is False
    assert transport.process is None
    assert transport.mux is None
    release.set()
    with pytest.raises(MuxTransportError):
        await asyncio.wait_for(start_task, 1.0)
    assert process.closed is True
    assert transport.started is False
    assert transport.process is None
    assert transport.mux is None


async def test_route_mux_transport_close_during_handshake_discards_mux(
    monkeypatch,
):
    import compute_mcp.ssh_backend as ssh_backend

    handshake_started = asyncio.Event()
    handshake_release = asyncio.Event()
    muxes = []

    class _Process:
        def __init__(self) -> None:
            self.closed = False
            self.stdin = SimpleNamespace()
            self.stdout = SimpleNamespace()

            async def hold() -> bytes:
                await asyncio.Event().wait()
                return b""

            self.stderr = SimpleNamespace(read=hold)

        def close(self) -> None:
            self.closed = True

        async def wait_closed(self) -> None:
            return None

    process = _Process()

    class _Conn:
        def is_closed(self) -> bool:
            return False

        async def create_process(self, command, **kwargs):
            return process

    class _Mux:
        def __init__(self, *args, **kwargs) -> None:
            self.closed = False
            muxes.append(self)

        async def start(self) -> int:
            handshake_started.set()
            await handshake_release.wait()
            return 3

        async def close(self) -> None:
            self.closed = True

    monkeypatch.setattr(
        ssh_backend.mux_module, "Multiplexer", _Mux
    )
    transport = RouteMuxTransport(_Conn(), ("python3", "/bundle/mux.py"))
    start_task = asyncio.create_task(transport.start())
    await asyncio.wait_for(handshake_started.wait(), 1.0)
    await asyncio.wait_for(transport.close(), 1.0)
    assert process.closed is True
    handshake_release.set()
    with pytest.raises(MuxTransportError):
        await asyncio.wait_for(start_task, 1.0)
    assert muxes and muxes[0].closed is True
    assert transport.started is False
    assert transport.process is None
    assert transport.mux is None


async def test_route_mux_transport_open_stream_bounded_default_timeout(
    monkeypatch,
):
    import compute_mcp.ssh_backend as ssh_backend

    class _Conn:
        def is_closed(self) -> bool:
            return False

    class _Mux:
        def __init__(self) -> None:
            self.closed = False
            self.timeouts = []

        async def open_stream(self, job_id, *, endpoint, timeout):
            self.timeouts.append(timeout)
            return (job_id, endpoint, timeout)

    fake_mux = _Mux()
    transport = RouteMuxTransport(_Conn(), ("python3", "/bundle/mux.py"))
    transport._started = True
    transport.mux = fake_mux
    result = await transport.open_stream("job", "127.0.0.1:2222")
    assert result[2] == ssh_backend.mux_module.DEFAULT_OPEN_TIMEOUT
    assert result[2] is not None and result[2] > 0
    await transport.open_stream("job", "127.0.0.1:2222", timeout=None)
    assert fake_mux.timeouts[-1] == ssh_backend.mux_module.DEFAULT_OPEN_TIMEOUT
    await transport.open_stream("job", "127.0.0.1:2222", timeout=0.25)
    assert fake_mux.timeouts[-1] == 0.25

    monkeypatch.setattr(ssh_backend.mux_module, "DEFAULT_OPEN_TIMEOUT", 0.05)

    class _SilentMux:
        def __init__(self) -> None:
            self.closed = False
            self.seen = None

        async def open_stream(self, job_id, *, endpoint, timeout):
            self.seen = timeout
            await asyncio.wait_for(asyncio.sleep(10.0), timeout)

    silent = _SilentMux()
    transport.mux = silent
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(
            transport.open_stream("job", "127.0.0.1:2222"), 1.0
        )
    assert silent.seen == 0.05
    for bad in (0, -1, float("nan"), float("inf"), True, "1"):
        with pytest.raises(MuxTransportError):
            await transport.open_stream(
                "job", "127.0.0.1:2222", timeout=bad
            )
