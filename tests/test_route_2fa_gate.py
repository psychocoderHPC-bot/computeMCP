# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""2FA gates the route login before any listener, forward or SSH channel.

Every test stands up a real in-process asyncssh *server* and drives the real
route-dial / gateway code against it.  The invariant under test is:

* the per-request second factor (password, keyboard-interactive OTP, or
  encrypted-client-key passphrase) is submitted only to the route login;
* the gateway only installs the local loopback listener, opens the direct-tcpip
  forward, runs provisioning and (for mux targets) starts the helper session
  channel AFTER that route authentication succeeded;
* a failed or missing factor leaves no local listener, forward, channel or
  provisioned endpoint behind and never causes a factor replay on a second
  route or an automatic retry;
* once the route login succeeded, local connections are forwarded without any
  per-channel 2FA, and the container hop stays key-only.
"""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import os
import socket

import pytest

import asyncssh

from compute_mcp.auth import hash_token
from compute_mcp.config import (
    ClientConfig,
    GatewayConfig,
    ServerConfig,
    SessionConfig,
    SSHConfig,
    TargetConfig,
    TransportConfig,
)
from compute_mcp.gateway import Gateway, InteractiveAuthRequired
from compute_mcp.ssh_backend import SSHBackend, make_factor_prompter
from compute_mcp.tunnel import (
    TunnelError,
    TunnelManager,
    allocate_loopback_port,
)

pytestmark = pytest.mark.skipif(
    not hasattr(asyncssh, "listen") or not hasattr(asyncssh, "SSHServer"),
    reason="asyncssh server support unavailable",
)

CONNECT_TIMEOUT = 10.0
RUN_TIMEOUT = 5.0


# ---------------------------------------------------------------------------
# Bounded ports, sockets and cleanup helpers
# ---------------------------------------------------------------------------
def _free_port_block(width: int) -> int:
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


def _test_ssh_config() -> SSHConfig:
    base = _free_port_block(16)
    return SSHConfig(
        internal_port_min=base,
        internal_port_max=base + 15,
    )


def _port_is_free(port: int) -> bool:
    """Whether ``port`` can be bound right now (no active listener)."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            probe.bind(("127.0.0.1", port))
        except OSError:
            return False
        return True


async def _assert_port_closed(port: int) -> None:
    """A failed/gated route must leave the reserved port unbound and unreachable."""
    assert _port_is_free(port)
    with pytest.raises(OSError):
        await asyncio.wait_for(
            asyncio.open_connection("127.0.0.1", port), 1.0
        )


async def _tcp_roundtrip(port: int, payload: bytes, expected: bytes) -> None:
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection("127.0.0.1", port), RUN_TIMEOUT
    )
    try:
        writer.write(payload)
        await writer.drain()
        data = await asyncio.wait_for(reader.read(1024), RUN_TIMEOUT)
        assert data == expected
    finally:
        writer.close()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(writer.wait_closed(), 2.0)


async def _wait_until(predicate, timeout: float = 5.0) -> bool:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate():
            return True
        await asyncio.sleep(0.02)
    return predicate()


# ---------------------------------------------------------------------------
# In-process login / route server with explicit auth accounting
# ---------------------------------------------------------------------------
def _new_state(**extra) -> dict:
    state = {
        "connections": 0,
        "live_connections": 0,
        "conns": [],
        "auths": 0,
        "password_attempts": [],
        "password_rejections": 0,
        "kbdint_challenges": 0,
        "kbdint_attempts": [],
        "kbdint_rejections": 0,
        "pubkey_attempts": 0,
        "commands": [],
        "provision_requests": 0,
        "provision_count": 0,
        "close_count": 0,
        "mux_execs": 0,
        "mux_starts": 0,
        "mux_streams": 0,
        "live_channels": 0,
        "live_session_channels": 0,
        "live_forward_channels": 0,
        "max_channels": 0,
        "total_channels": 0,
        "forward_requests": 0,
        "forward_total": 0,
        "forward_rejections": 0,
        "listener_bound_at_auth": [],
        "probe_local_port": None,
        "dest_port": 9,
        "endpoint_ports": None,
        "max_live_channels": 1,
    }
    state.update(extra)
    return state


def _snapshot_listener_before_auth(state: dict) -> None:
    port = state.get("probe_local_port")
    if port is not None:
        state["listener_bound_at_auth"].append(not _port_is_free(port))


class _GateLoginSession(asyncssh.SSHServerSession):
    """Session channel that records exec/provision requests, never auth gated."""

    def __init__(self, state: dict) -> None:
        self._chan = None
        self.state = state
        self._command = ""
        self._is_mux = False
        self._counted = False

    def connection_made(self, chan) -> None:
        self._chan = chan
        self._counted = True
        self.state["live_channels"] += 1
        self.state["live_session_channels"] += 1
        self.state["total_channels"] += 1
        self.state["max_channels"] = max(
            self.state["max_channels"], self.state["live_channels"]
        )

    def connection_lost(self, exc) -> None:
        if self._counted:
            self._counted = False
            self.state["live_channels"] = max(
                0, self.state["live_channels"] - 1
            )
            self.state["live_session_channels"] = max(
                0, self.state["live_session_channels"] - 1
            )

    def exec_requested(self, command) -> bool:
        self.state["commands"].append(command)
        self._command = command
        if "provision" in command:
            self.state["provision_requests"] += 1
        if "close" in command:
            self.state["close_count"] += 1
        if "computemcp-mux" in command:
            self._is_mux = True
            self.state["mux_execs"] += 1
        return True

    def session_started(self) -> None:
        if self._is_mux:
            # A mux helper process would run here.  The negative tests assert
            # this point is never reached for a rejected route login.
            self.state["mux_starts"] += 1
            return
        out = ""
        if "provision" in self._command:
            self.state["provision_count"] += 1
            ports = self.state["endpoint_ports"] or [
                self.state["dest_port"]
            ]
            port = ports[
                min(self.state["provision_count"] - 1, len(ports) - 1)
            ]
            self.state["dest_port"] = port
            out = f"ENDPOINT 127.0.0.1:{port}\n"
        self._chan.write(out.encode())
        self._chan.exit(0)

    def data_received(self, data, datatype) -> None:
        return None

    def eof_received(self):
        return False

    def shell_requested(self) -> bool:
        return False


class _GateForwardSession(asyncssh.SSHTCPSession):
    """Count and relay one direct-tcpip channel to the requested destination."""

    def __init__(self, state: dict, dest_host: str, dest_port: int) -> None:
        self.state = state
        self.dest = (dest_host, dest_port)
        self._chan = None
        self._writer = None
        self._pending = bytearray()
        self._opened = False
        self._counted = False
        self._open_task = None
        self._reader_task = None

    def connection_made(self, chan) -> None:
        self._chan = chan
        self._counted = True
        self.state["live_channels"] += 1
        self.state["live_forward_channels"] += 1
        self.state["total_channels"] += 1
        self.state["forward_total"] += 1
        self.state["max_channels"] = max(
            self.state["max_channels"], self.state["live_channels"]
        )
        self._open_task = asyncio.create_task(self._connect())

    async def _connect(self) -> None:
        try:
            reader, writer = await asyncio.open_connection(*self.dest)
        except OSError:
            if self._chan is not None:
                self._chan.close()
            return
        self._writer = writer
        self._opened = True
        if self._pending:
            writer.write(self._pending)
            self._pending.clear()
        self._reader_task = asyncio.create_task(self._pump(reader))

    async def _pump(self, reader) -> None:
        try:
            while True:
                data = await reader.read(65536)
                if not data:
                    break
                if self._chan is not None:
                    self._chan.write(data)
        except Exception:
            pass
        finally:
            if self._chan is not None:
                with contextlib.suppress(Exception):
                    self._chan.write_eof()

    def data_received(self, data, datatype) -> None:
        if self._opened and self._writer is not None:
            self._writer.write(data)
        else:
            self._pending.extend(data)

    def eof_received(self):
        if self._writer is not None:
            with contextlib.suppress(Exception):
                self._writer.write_eof()
        return False

    def connection_lost(self, exc) -> None:
        if self._counted:
            self._counted = False
            self.state["live_channels"] = max(
                0, self.state["live_channels"] - 1
            )
            self.state["live_forward_channels"] = max(
                0, self.state["live_forward_channels"] - 1
            )
        if self._reader_task is not None:
            self._reader_task.cancel()
            self._reader_task = None
        if self._open_task is not None and not self._open_task.done():
            self._open_task.cancel()
            self._open_task = None
        if self._writer is not None:
            with contextlib.suppress(Exception):
                self._writer.close()
            self._writer = None


class _GateLoginServer(asyncssh.SSHServer):
    """Login/route host supporting password, keyboard-interactive and pubkey."""

    def __init__(
        self,
        state: dict,
        *,
        password: str | None = None,
        kbdint: str | list[str] | None = None,
        pubkey: bool = False,
        prompts: list[tuple[str, bool]] | None = None,
        expired: bool = False,
    ) -> None:
        self.state = state
        self.password = password
        self.kbdint = kbdint
        self.pubkey = pubkey
        self.prompts = prompts or [("OTP: ", False)]
        self.expired = expired

    def connection_made(self, conn) -> None:
        self.state["connections"] += 1
        self.state["live_connections"] += 1
        self.state["conns"].append(conn)

    def connection_lost(self, exc) -> None:
        self.state["live_connections"] = max(
            0, self.state["live_connections"] - 1
        )

    def begin_auth(self, username: str) -> bool:
        return True

    def auth_completed(self) -> None:
        self.state["auths"] += 1

    def password_auth_supported(self) -> bool:
        return self.password is not None

    async def validate_password(self, username: str, password: str) -> bool:
        _snapshot_listener_before_auth(self.state)
        self.state["password_attempts"].append(password)
        ok = password == self.password
        if not ok:
            self.state["password_rejections"] += 1
        return ok

    def kbdint_auth_supported(self) -> bool:
        return self.kbdint is not None

    def get_kbdint_challenge(self, username, lang, submethods):
        self.state["kbdint_challenges"] += 1
        return (
            "OTP",
            "Enter your one-time code",
            "en-US",
            list(self.prompts),
        )

    async def validate_kbdint_response(self, username, responses):
        _snapshot_listener_before_auth(self.state)
        responses = list(responses)
        self.state["kbdint_attempts"].append(responses)
        expected = (
            [self.kbdint]
            if isinstance(self.kbdint, str)
            else list(self.kbdint or [])
        )
        ok = not self.expired and responses == expected
        if not ok:
            self.state["kbdint_rejections"] += 1
        return ok

    def public_key_auth_supported(self) -> bool:
        return self.pubkey

    async def validate_public_key(self, username, key) -> bool:
        _snapshot_listener_before_auth(self.state)
        self.state["pubkey_attempts"] += 1
        return self.pubkey

    def connection_requested(self, dest_host, dest_port, orig_host, orig_port):
        limit = self.state.get("max_live_channels")
        if limit is not None and self.state["live_channels"] >= limit:
            self.state["forward_rejections"] += 1
            return False
        self.state["forward_requests"] += 1
        return _GateForwardSession(self.state, dest_host, dest_port)

    def session_requested(self):
        limit = self.state.get("max_live_channels")
        if limit is not None and self.state["live_channels"] >= limit:
            return False
        return _GateLoginSession(self.state)


class _GateLogin:
    def __init__(self, server, pin: str, state: dict) -> None:
        self.server = server
        self.pin = pin
        self.state = state

    @property
    def port(self) -> int:
        return self.server.get_port()

    async def close(self) -> None:
        self.server.close()
        for conn in list(self.state.get("conns", [])):
            with contextlib.suppress(Exception):
                if not conn.is_closed():
                    conn.abort()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(self.server.wait_closed(), 5.0)


async def _start_login(
    tmp_path_factory,
    *,
    password: str | None = None,
    kbdint: str | list[str] | None = None,
    pubkey: bool = False,
    prompts: list[tuple[str, bool]] | None = None,
    expired: bool = False,
    max_live_channels: int | None = 1,
    dest_port: int = 9,
    endpoint_ports: list[int] | None = None,
) -> _GateLogin:
    host_key = asyncssh.generate_private_key("ssh-ed25519")
    host_path = os.path.join(
        str(tmp_path_factory.mktemp("twofa-route")), "host_key"
    )
    host_key.write_private_key(host_path)
    state = _new_state(
        dest_port=dest_port,
        endpoint_ports=list(endpoint_ports) if endpoint_ports else None,
        max_live_channels=max_live_channels,
    )
    server = await asyncssh.listen(
        "127.0.0.1",
        0,
        server_host_keys=[host_path],
        server_factory=lambda: _GateLoginServer(
            state,
            password=password,
            kbdint=kbdint,
            pubkey=pubkey,
            prompts=prompts,
            expired=expired,
        ),
        encoding=None,
    )
    return _GateLogin(server, host_key.get_fingerprint("sha256"), state)


# ---------------------------------------------------------------------------
# Key-only container server for shared-login and container-hop tests
# ---------------------------------------------------------------------------
class _GateContainerSession(asyncssh.SSHServerSession):
    def __init__(self, state: dict) -> None:
        self.state = state
        self._chan = None
        self._command = ""
        self._counted = False

    def connection_made(self, chan) -> None:
        self._chan = chan
        self._counted = True
        self.state["live_channels"] += 1
        self.state["live_session_channels"] += 1
        self.state["total_channels"] += 1

    def connection_lost(self, exc) -> None:
        if self._counted:
            self._counted = False
            self.state["live_channels"] = max(
                0, self.state["live_channels"] - 1
            )
            self.state["live_session_channels"] = max(
                0, self.state["live_session_channels"] - 1
            )

    def exec_requested(self, command) -> bool:
        self._command = command
        self.state["commands"].append(command)
        return True

    def session_started(self) -> None:
        label = self.state.get("label", "container")
        self._chan.write(f"{label}:{self._command}\n".encode())
        self._chan.exit(0)

    def shell_requested(self) -> bool:
        return False


class _GateContainerServer(asyncssh.SSHServer):
    """Key-only container endpoint that records and rejects factor attempts.

    Password and keyboard-interactive are advertised so a gateway regression
    that sends the 2FA factor to the container is counted and rejected instead
    of passing vacuously because those methods were never offered.
    """

    def __init__(self, state: dict) -> None:
        self.state = state

    def connection_made(self, conn) -> None:
        self.state["connections"] += 1
        self.state["live_connections"] += 1
        self.state["conns"].append(conn)

    def connection_lost(self, exc) -> None:
        self.state["live_connections"] = max(
            0, self.state["live_connections"] - 1
        )

    def begin_auth(self, username: str) -> bool:
        return True

    def auth_completed(self) -> None:
        self.state["auths"] += 1

    def password_auth_supported(self) -> bool:
        return True

    async def validate_password(self, username: str, password: str) -> bool:
        self.state["password_attempts"].append(password)
        self.state["password_rejections"] += 1
        return False

    def kbdint_auth_supported(self) -> bool:
        return True

    def get_kbdint_challenge(self, username, lang, submethods):
        self.state["kbdint_challenges"] += 1
        return (
            "OTP",
            "Container challenge",
            "en-US",
            [("OTP: ", False)],
        )

    async def validate_kbdint_response(self, username, responses):
        self.state["kbdint_attempts"].append(list(responses))
        self.state["kbdint_rejections"] += 1
        return False

    def public_key_auth_supported(self) -> bool:
        return True

    async def validate_public_key(self, username, key) -> bool:
        self.state["pubkey_attempts"] += 1
        return True

    def session_requested(self):
        return _GateContainerSession(self.state)


class _GateContainer:
    def __init__(self, server, pin: str, state: dict) -> None:
        self.server = server
        self.pin = pin
        self.state = state

    @property
    def port(self) -> int:
        return self.server.get_port()

    async def close(self) -> None:
        self.server.close()
        for conn in list(self.state.get("conns", [])):
            with contextlib.suppress(Exception):
                if not conn.is_closed():
                    conn.abort()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(self.server.wait_closed(), 5.0)


async def _start_container(tmp_path_factory, label: str) -> _GateContainer:
    host_key = asyncssh.generate_private_key("ssh-ed25519")
    host_path = os.path.join(
        str(tmp_path_factory.mktemp(f"twofa-container-{label}")), "host_key"
    )
    host_key.write_private_key(host_path)
    state = _new_state(label=label, max_live_channels=None)
    server = await asyncssh.listen(
        "127.0.0.1",
        0,
        server_host_keys=[host_path],
        server_factory=lambda: _GateContainerServer(state),
        encoding=None,
    )
    return _GateContainer(server, host_key.get_fingerprint("sha256"), state)


# ---------------------------------------------------------------------------
# Tunnel target / route helpers
# ---------------------------------------------------------------------------
def _route_alias(
    monkeypatch,
    login: _GateLogin,
    user: str = "agent",
    identityfiles: tuple[str, ...] = (),
) -> None:
    async def fake_resolve(alias, ssh, _seen=None):
        return {
            "alias": alias,
            "hostname": "127.0.0.1",
            "user": user,
            "port": login.port,
            "identityfiles": tuple(identityfiles),
            "jumps": (),
        }

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)


def _target(login_server: _GateLogin, **overrides) -> TargetConfig:
    base = TargetConfig(
        name="t",
        user="agent",
        transport=TransportConfig(
            kind="tunnel",
            ssh_targets=("login",),
            remote_host="127.0.0.1",
            remote_port=1,
        ),
        route_host_key_sha256=login_server.pin,
    )
    if overrides:
        base = dataclasses.replace(base, **overrides)
    return base


async def _open(
    mgr: TunnelManager,
    target: TargetConfig,
    local_port: int,
    *,
    factor: str | None = None,
    prompter=None,
):
    return await asyncio.wait_for(
        mgr.open_for_route(
            target,
            "login",
            local_port,
            factor=factor,
            prompter=prompter,
        ),
        CONNECT_TIMEOUT,
    )


@pytest.fixture
async def dest_listener():
    async def handler(reader, writer):
        try:
            data = await asyncio.wait_for(reader.read(1024), RUN_TIMEOUT)
            writer.write(b"echo:" + data)
            await writer.drain()
        except Exception:
            pass
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    try:
        yield port
    finally:
        server.close()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(server.wait_closed(), 5.0)


def _write_encrypted_key(tmp_path_factory, passphrase: bytes) -> str:
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import ed25519

    key_dir = tmp_path_factory.mktemp("twofa-enc")
    key_path = str(key_dir / "id_enc")
    private = ed25519.Ed25519PrivateKey.generate()
    pem = private.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.BestAvailableEncryption(passphrase),
    )
    with open(key_path, "wb") as handle:
        handle.write(pem)
    return key_path


def _gateway_config(
    targets: dict[str, TargetConfig],
    *,
    ssh: SSHConfig | None = None,
) -> GatewayConfig:
    return GatewayConfig(
        server=ServerConfig(),
        ssh=ssh or _test_ssh_config(),
        sessions=SessionConfig(),
        targets=targets,
        clients={
            "test": ClientConfig(
                client_id="test",
                token_sha256=hash_token("test-token"),
                allow_all=True,
            )
        },
    )


async def _run_in_container(gateway: Gateway, name: str, command: str) -> str:
    _target, conn = await asyncio.wait_for(
        gateway._connection_provider(name), 15.0
    )
    result = await asyncio.wait_for(
        gateway.backend.run(conn, command, timeout=RUN_TIMEOUT), 10.0
    )
    stdout = result.stdout
    return stdout.decode() if isinstance(stdout, bytes) else stdout


def _assert_route_rejected_without_side_effects(
    state: dict, *, port: int | None = None
) -> None:
    """Shared fail-closed invariant for a rejected route authentication."""
    assert state["auths"] == 0
    assert state["commands"] == []
    assert state["provision_requests"] == 0
    assert state["provision_count"] == 0
    assert state["mux_execs"] == 0
    assert state["mux_starts"] == 0
    assert state["mux_streams"] == 0
    assert state["live_channels"] == 0
    assert state["live_session_channels"] == 0
    assert state["live_forward_channels"] == 0
    assert state["total_channels"] == 0
    assert state["forward_requests"] == 0
    assert state["forward_total"] == 0
    if port is not None:
        assert _port_is_free(port)


# ---------------------------------------------------------------------------
# Container-hop dial spies
# ---------------------------------------------------------------------------
class _DialSpy:
    """Record the auth arguments handed to the route and container SSH hops.

    Password/keyboard-interactive server counters alone cannot prove a factor
    was not forwarded: AsyncSSH offers publickey first, succeeds, and never
    invokes a forwarded prompter.  This spy records the actual prompter,
    passphrase and effective interactive flag at both the container dial
    primitive and every connect_ssh call, so forwarding a factor to a key-only
    container fails even when publickey wins.
    """

    def __init__(self, monkeypatch) -> None:
        import compute_mcp.ssh_backend as ssh_backend_module

        self.container_calls: list[dict] = []
        self.connect_calls: list[dict] = []

        original_dial = SSHBackend._dial

        async def recording_dial(
            backend,
            target,
            host,
            port,
            prompter=None,
            passphrase=None,
            username=None,
            sock=None,
        ):
            self.container_calls.append(
                {
                    "target": target.name,
                    "host": host,
                    "port": port,
                    "interactive_auth": target.interactive_auth,
                    "prompter": prompter,
                    "passphrase": passphrase,
                    "username": username,
                    "sock": sock is not None,
                }
            )
            return await original_dial(
                backend,
                target,
                host,
                port,
                prompter,
                passphrase,
                username,
                sock,
            )

        original_connect_ssh = ssh_backend_module.connect_ssh

        async def recording_connect_ssh(host, **kwargs):
            factory = kwargs.get("client_factory")
            client = factory() if callable(factory) else None
            self.connect_calls.append(
                {
                    "name": kwargs.get("name"),
                    "host": host,
                    "port": kwargs.get("port"),
                    "username": kwargs.get("username"),
                    "interactive": bool(kwargs.get("interactive", False)),
                    "passphrase": kwargs.get("passphrase"),
                    "client_prompter": getattr(client, "_prompter", None),
                }
            )
            return await original_connect_ssh(host, **kwargs)

        monkeypatch.setattr(SSHBackend, "_dial", recording_dial)
        monkeypatch.setattr(
            ssh_backend_module, "connect_ssh", recording_connect_ssh
        )


def _assert_route_login_received_prompter(connect_calls, login_port) -> None:
    """The configured route login may receive the per-request prompter."""
    route_calls = [call for call in connect_calls if call["port"] == login_port]
    assert route_calls, "route login SSH dial was not observed"
    assert any(
        call["interactive"] is True
        and call["client_prompter"] is not None
        for call in route_calls
    ), "configured route login did not receive the factor prompter"


def _assert_key_only_container_hops(
    container_dials, connect_calls, container_ports
) -> None:
    """Fail if a prompter/factor reached any key-only container hop."""
    container_ports = set(container_ports)
    assert container_dials, "container dial spy recorded no container dials"
    assert {call["port"] for call in container_dials} == container_ports
    for call in container_dials:
        assert call["interactive_auth"] is True, (
            f"container target {call['target']!r} did not opt in for the "
            "route, so the key-only check would be vacuous"
        )
        assert call["prompter"] is None, (
            f"container hop {call['target']!r} "
            f"({call['host']}:{call['port']}) received a factor prompter"
        )
        assert call["passphrase"] is None, (
            f"container hop {call['target']!r} "
            f"({call['host']}:{call['port']}) received a factor passphrase"
        )
    container_connect_calls = [
        call for call in connect_calls if call["port"] in container_ports
    ]
    assert {call["port"] for call in container_connect_calls} == container_ports
    for call in container_connect_calls:
        assert call["interactive"] is False, (
            f"container hop {call['name']!r} "
            f"({call['host']}:{call['port']}) enabled interactive auth"
        )
        assert call["passphrase"] is None, (
            f"container hop {call['name']!r} "
            f"({call['host']}:{call['port']}) received a factor passphrase"
        )
        assert call["client_prompter"] is None, (
            f"container hop {call['name']!r} "
            f"({call['host']}:{call['port']}) built a client with a prompter"
        )


def test_container_hop_spy_rejects_forwarded_factor_synthetic() -> None:
    """Synthetic regression: a forwarded prompter/factor trips the assertion."""
    good_dial = {
        "target": "host.a",
        "host": "127.0.0.1",
        "port": 2201,
        "interactive_auth": True,
        "prompter": None,
        "passphrase": None,
        "username": None,
        "sock": False,
    }
    good_connect = {
        "name": "host.a",
        "host": "127.0.0.1",
        "port": 2201,
        "username": "ubuntu",
        "interactive": False,
        "passphrase": None,
        "client_prompter": None,
    }
    _assert_key_only_container_hops([good_dial], [good_connect], {2201})
    for bad_dial, bad_connect in (
        ({**good_dial, "prompter": object()}, good_connect),
        ({**good_dial, "passphrase": "SECRET"}, good_connect),
        (good_dial, {**good_connect, "interactive": True}),
        (good_dial, {**good_connect, "passphrase": "SECRET"}),
        (good_dial, {**good_connect, "client_prompter": object()}),
    ):
        with pytest.raises(AssertionError):
            _assert_key_only_container_hops(
                [bad_dial], [bad_connect], {2201}
            )

    route_connect = {
        "name": "login",
        "host": "127.0.0.1",
        "port": 2222,
        "username": "agent",
        "interactive": True,
        "passphrase": "SECRET",
        "client_prompter": object(),
    }
    _assert_route_login_received_prompter([route_connect], 2222)
    with pytest.raises(AssertionError):
        _assert_route_login_received_prompter(
            [{**route_connect, "client_prompter": None}], 2222
        )


# ---------------------------------------------------------------------------
# 1. Wrong password on a real login server
# ---------------------------------------------------------------------------
async def test_wrong_password_route_auth_fails_closed_no_listener_channel_or_provision(
    tmp_path_factory, monkeypatch
):
    login = await _start_login(tmp_path_factory, password="SECRET")
    _route_alias(monkeypatch, login)
    mgr = TunnelManager(_test_ssh_config())
    target = _target(login, provision_command=("provision", "--ensure"))
    port = allocate_loopback_port(mgr.ssh, mgr._reserved)
    login.state["probe_local_port"] = port
    try:
        with pytest.raises(TunnelError) as exc_info:
            await _open(mgr, target, port, factor="WRONG")
        message = str(exc_info.value)
        assert "WRONG" not in message
        assert "authentication" in message.lower()

        # The real server observed exactly one rejected password attempt.
        assert login.state["password_attempts"] == ["WRONG"]
        assert login.state["password_rejections"] == 1
        assert login.state["listener_bound_at_auth"] == [False]
        _assert_route_rejected_without_side_effects(login.state, port=port)

        # No live SSH connection remains after the failed auth.
        assert await _wait_until(
            lambda: login.state["live_connections"] == 0
        )
        assert login.state["live_connections"] == 0
        # The loopback connector port was never bound and is unreachable.
        await _assert_port_closed(port)
    finally:
        mgr._reserved.discard(port)
        await login.close()


async def test_gateway_wrong_password_fails_closed_and_exec_does_not_redial(
    tmp_path_factory, monkeypatch
):
    login = await _start_login(tmp_path_factory, password="SECRET")
    _route_alias(monkeypatch, login)
    target = _target(
        login,
        interactive_auth=True,
        provision_command=("provision", "--ensure"),
        close_command=("close",),
    )
    gateway = Gateway(_gateway_config({"hal": target}))
    try:
        with pytest.raises(TunnelError):
            await asyncio.wait_for(
                gateway.connect_target("hal", factor="WRONG"), 15.0
            )
        runtime = gateway.runtimes["hal"]
        assert runtime.state == "failed"
        assert runtime.tunnel is None
        assert runtime.local_port is None
        assert runtime.provisioned_endpoint is None
        assert runtime.last_error and "WRONG" not in runtime.last_error
        assert "WRONG" not in json.dumps(runtime.public())
        assert gateway.tunnels.reserved == frozenset()

        assert login.state["password_attempts"] == ["WRONG"]
        assert login.state["password_rejections"] == 1
        _assert_route_rejected_without_side_effects(login.state)
        assert await _wait_until(
            lambda: login.state["live_connections"] == 0
        )

        # A later exec/container path must not silently redial without a fresh
        # factor; it fails closed and the server sees no second attempt.
        with pytest.raises(InteractiveAuthRequired):
            await asyncio.wait_for(
                gateway._connection_provider("hal"), 5.0
            )
        assert login.state["connections"] == 1
        assert login.state["password_attempts"] == ["WRONG"]
        assert login.state["commands"] == []
        assert runtime.awaiting_factor is True
        assert runtime.tunnel is None
    finally:
        with contextlib.suppress(Exception):
            await asyncio.wait_for(gateway.stop(), 10.0)
        await login.close()


# ---------------------------------------------------------------------------
# 2. Wrong / expired / multi-prompt keyboard-interactive OTP
# ---------------------------------------------------------------------------
async def test_wrong_keyboard_interactive_otp_rejected_no_listener_channel_or_provision(
    tmp_path_factory, monkeypatch
):
    login = await _start_login(tmp_path_factory, kbdint="123456")
    _route_alias(monkeypatch, login)
    mgr = TunnelManager(_test_ssh_config())
    target = _target(login, provision_command=("provision", "--ensure"))
    port = allocate_loopback_port(mgr.ssh, mgr._reserved)
    login.state["probe_local_port"] = port
    try:
        with pytest.raises(TunnelError) as exc_info:
            await _open(mgr, target, port, factor="000000")
        assert "000000" not in str(exc_info.value)
        assert login.state["kbdint_attempts"] == [["000000"]]
        assert login.state["kbdint_rejections"] == 1
        assert login.state["password_attempts"] == []
        assert login.state["listener_bound_at_auth"] == [False]
        _assert_route_rejected_without_side_effects(login.state, port=port)
        assert await _wait_until(
            lambda: login.state["live_connections"] == 0
        )
        await _assert_port_closed(port)
    finally:
        mgr._reserved.discard(port)
        await login.close()


async def test_expired_otp_server_rejection_no_listener_channel_or_provision(
    tmp_path_factory, monkeypatch
):
    login = await _start_login(
        tmp_path_factory, kbdint="123456", expired=True
    )
    _route_alias(monkeypatch, login)
    mgr = TunnelManager(_test_ssh_config())
    target = _target(login, provision_command=("provision", "--ensure"))
    port = allocate_loopback_port(mgr.ssh, mgr._reserved)
    login.state["probe_local_port"] = port
    try:
        with pytest.raises(TunnelError):
            await _open(mgr, target, port, factor="123456")
        # The server rejected the (now expired) code once.
        assert login.state["kbdint_attempts"] == [["123456"]]
        assert login.state["kbdint_rejections"] == 1
        assert login.state["listener_bound_at_auth"] == [False]
        _assert_route_rejected_without_side_effects(login.state, port=port)
        assert await _wait_until(
            lambda: login.state["live_connections"] == 0
        )
        await _assert_port_closed(port)
    finally:
        mgr._reserved.discard(port)
        await login.close()


async def test_multi_prompt_kbdint_never_replays_single_use_factor(
    tmp_path_factory, monkeypatch
):
    login = await _start_login(
        tmp_path_factory,
        kbdint=["123456", "654321"],
        prompts=[("OTP: ", False), ("Confirm OTP: ", False)],
    )
    _route_alias(monkeypatch, login)
    mgr = TunnelManager(_test_ssh_config())
    target = _target(login, provision_command=("provision", "--ensure"))
    port = allocate_loopback_port(mgr.ssh, mgr._reserved)
    login.state["probe_local_port"] = port
    prompter = make_factor_prompter("123456")
    try:
        with pytest.raises(TunnelError):
            await asyncio.wait_for(
                mgr.open_for_route(
                    target,
                    "login",
                    port,
                    factor=None,
                    prompter=prompter,
                ),
                CONNECT_TIMEOUT,
            )
        # Only the first prompt received the single-use secret; the second
        # prompt was refused, so no partial/multi-answer response was sent.
        assert prompter.used is True
        assert await prompter("again", False) is None
        assert login.state["kbdint_attempts"] == []
        _assert_route_rejected_without_side_effects(login.state, port=port)
        assert await _wait_until(
            lambda: login.state["live_connections"] == 0
        )
        await _assert_port_closed(port)
    finally:
        mgr._reserved.discard(port)
        await login.close()


# ---------------------------------------------------------------------------
# 3. Missing factor with interactive_auth=True
# ---------------------------------------------------------------------------
async def test_missing_factor_gateway_raises_before_dial_and_exec_stop_refresh_fail_closed(
    tmp_path_factory, monkeypatch
):
    login = await _start_login(tmp_path_factory, password="SECRET")
    _route_alias(monkeypatch, login)
    target = _target(
        login,
        interactive_auth=True,
        provision_command=("provision", "--ensure"),
        close_command=("close",),
    )
    gateway = Gateway(_gateway_config({"hal": target}))
    runtime = gateway.runtimes["hal"]
    try:
        # ensure_connected / exec / route-open all fail closed before dialing.
        with pytest.raises(InteractiveAuthRequired):
            await asyncio.wait_for(
                gateway.ensure_connected("hal"), 5.0
            )
        assert runtime.awaiting_factor is True
        assert runtime.state == "disconnected"
        assert login.state["connections"] == 0

        with pytest.raises(InteractiveAuthRequired):
            await asyncio.wait_for(
                gateway._connection_provider("hal"), 5.0
            )
        with pytest.raises(InteractiveAuthRequired):
            await asyncio.wait_for(
                gateway._open_container_conn("hal"), 5.0
            )
        with pytest.raises(InteractiveAuthRequired):
            await asyncio.wait_for(
                gateway._open_slurm_route_locked(
                    target, runtime, None
                ),
                5.0,
            )

        # connect_target without a factor skips instead of dialing.
        result = await asyncio.wait_for(
            gateway.connect_target("hal"), 5.0
        )
        assert result["state"] == "disconnected"
        assert result["awaiting_factor"] is True
        assert "warning" in result
        assert "interactive authentication" in result["warning"]

        # refresh and stop must not open a factor-less connection either.
        with pytest.raises(TunnelError):
            await asyncio.wait_for(
                gateway.refresh_target("hal"), 5.0
            )
        stopped = await asyncio.wait_for(
            gateway.stop_target("hal"), 5.0
        )
        assert stopped["state"] == "disconnected"

        _assert_route_rejected_without_side_effects(login.state)
        assert login.state["connections"] == 0
        assert login.state["live_connections"] == 0
        assert runtime.tunnel is None
        assert runtime.local_port is None
        assert gateway.tunnels.reserved == frozenset()
    finally:
        with contextlib.suppress(Exception):
            await asyncio.wait_for(gateway.stop(), 10.0)
        await login.close()


# ---------------------------------------------------------------------------
# 4. Wrong encrypted client-key passphrase
# ---------------------------------------------------------------------------
async def test_wrong_encrypted_client_key_passphrase_no_listener_channel_or_provision(
    tmp_path_factory, monkeypatch
):
    login = await _start_login(tmp_path_factory, pubkey=True)
    key_path = _write_encrypted_key(tmp_path_factory, b"SECRET")
    _route_alias(monkeypatch, login, identityfiles=(key_path,))
    mgr = TunnelManager(_test_ssh_config())
    target = _target(
        login,
        client_key=key_path,
        provision_command=("provision", "--ensure"),
    )
    port = allocate_loopback_port(mgr.ssh, mgr._reserved)
    login.state["probe_local_port"] = port
    try:
        with pytest.raises(TunnelError) as exc_info:
            await _open(mgr, target, port, factor="WRONG")
        assert "WRONG" not in str(exc_info.value)
        # The encrypted key failed to unlock before any SSH connection/auth.
        assert login.state["connections"] == 0
        assert login.state["pubkey_attempts"] == 0
        assert login.state["password_attempts"] == []
        assert login.state["kbdint_attempts"] == []
        assert login.state["live_connections"] == 0
        assert login.state["listener_bound_at_auth"] == []
        _assert_route_rejected_without_side_effects(login.state, port=port)
        await _assert_port_closed(port)
    finally:
        mgr._reserved.discard(port)
        await login.close()


# ---------------------------------------------------------------------------
# 5. Factor replay / single-use failover
# ---------------------------------------------------------------------------
async def test_factor_failover_aborts_after_use_real_server_one_attempt(
    tmp_path_factory, monkeypatch
):
    login_a = await _start_login(tmp_path_factory, password="SECRET")
    login_b = await _start_login(tmp_path_factory, password="SECRET")
    resolved = []

    async def fake_resolve(alias, ssh, _seen=None):
        resolved.append(alias)
        login = login_a if alias == "route-a" else login_b
        return {
            "alias": alias,
            "hostname": "127.0.0.1",
            "user": "agent",
            "port": login.port,
            "identityfiles": (),
            "jumps": (),
        }

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)
    import compute_mcp.tunnel as tunnel_module

    allocated: list[int] = []
    original_allocate = tunnel_module.allocate_loopback_port

    def recording_allocate(ssh, reserved):
        port = original_allocate(ssh, reserved)
        allocated.append(port)
        return port

    monkeypatch.setattr(
        "compute_mcp.tunnel.allocate_loopback_port", recording_allocate
    )
    mgr = TunnelManager(_test_ssh_config())
    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(
            kind="tunnel",
            ssh_targets=("route-a", "route-b"),
            remote_host="127.0.0.1",
            remote_port=1,
        ),
        route_host_key_sha256=login_a.pin,
        provision_command=("provision", "--ensure"),
    )
    try:
        with pytest.raises(TunnelError, match="already used|refusing to replay"):
            await asyncio.wait_for(
                mgr.connect(target, factor="WRONG"), 15.0
            )
        # Only the first route was resolved/dialed and its factor was submitted
        # exactly once; the second route was never contacted.
        assert resolved == ["route-a"]
        assert len(allocated) == 1
        assert login_a.state["connections"] == 1
        assert login_a.state["password_attempts"] == ["WRONG"]
        assert login_a.state["password_rejections"] == 1
        _assert_route_rejected_without_side_effects(
            login_a.state, port=allocated[0]
        )
        assert login_b.state["connections"] == 0
        assert login_b.state["password_attempts"] == []
        _assert_route_rejected_without_side_effects(login_b.state)
        assert await _wait_until(
            lambda: login_a.state["live_connections"] == 0
        )
        await _assert_port_closed(allocated[0])
        assert mgr.reserved == frozenset()
    finally:
        await login_a.close()
        await login_b.close()


# ---------------------------------------------------------------------------
# 6. Mux / helper path negative authentication
# ---------------------------------------------------------------------------
async def test_mux_helper_path_wrong_factor_opens_no_helper_channel_or_operation(
    tmp_path_factory, monkeypatch
):
    login = await _start_login(tmp_path_factory, password="SECRET")
    _route_alias(monkeypatch, login)
    mgr = TunnelManager(_test_ssh_config())
    target = _target(
        login,
        job_transport="mux",
        interactive_auth=True,
        provision_command=("provision",),
    )
    try:
        with pytest.raises(TunnelError) as exc_info:
            await asyncio.wait_for(
                mgr.open_job_route(
                    target,
                    "login",
                    helper_argv=("python3", "/remote/computemcp-mux.py"),
                    factor="WRONG",
                    provision=False,
                ),
                CONNECT_TIMEOUT,
            )
        assert "WRONG" not in str(exc_info.value)
        assert login.state["password_attempts"] == ["WRONG"]
        assert login.state["password_rejections"] == 1
        _assert_route_rejected_without_side_effects(login.state)
        assert login.state["mux_execs"] == 0
        assert login.state["mux_starts"] == 0
        assert login.state["mux_streams"] == 0
        assert mgr.reserved == frozenset()
        assert await _wait_until(
            lambda: login.state["live_connections"] == 0
        )
    finally:
        await login.close()


async def test_mux_helper_path_missing_factor_fails_before_dial_no_channel_or_helper(
    tmp_path_factory, monkeypatch
):
    login = await _start_login(tmp_path_factory, password="SECRET")
    _route_alias(monkeypatch, login)
    mgr = TunnelManager(_test_ssh_config())
    target = _target(
        login,
        name="hal",
        login="hal",
        job_transport="mux",
        interactive_auth=True,
        provision_command=("provision",),
    )
    try:
        with pytest.raises(TunnelError):
            await asyncio.wait_for(
                mgr.open_job_route(
                    target,
                    "login",
                    helper_argv=("python3", "/remote/computemcp-mux.py"),
                    factor=None,
                    provision=False,
                ),
                CONNECT_TIMEOUT,
            )
        # Missing factor on a shared-login mux path fails before dialing: no
        # TCP connection, no helper command, no session channel, no operation.
        assert login.state["connections"] == 0
        assert login.state["password_attempts"] == []
        assert login.state["kbdint_attempts"] == []
        _assert_route_rejected_without_side_effects(login.state)
        assert mgr.reserved == frozenset()
    finally:
        await login.close()


# ---------------------------------------------------------------------------
# 7. Positive controls: listener only after auth; container key-only; shared login
# ---------------------------------------------------------------------------
async def _exercise_positive_one_factor(
    tmp_path_factory,
    monkeypatch,
    dest_listener,
    *,
    password: str | None = None,
    kbdint: str | None = None,
):
    login = await _start_login(
        tmp_path_factory,
        password=password,
        kbdint=kbdint,
        dest_port=dest_listener,
    )
    _route_alias(monkeypatch, login)
    mgr = TunnelManager(_test_ssh_config())
    target = _target(
        login, provision_command=("provision", "--ensure")
    )
    port = allocate_loopback_port(mgr.ssh, mgr._reserved)
    login.state["probe_local_port"] = port
    secret = password if password is not None else kbdint
    tunnel = None
    try:
        tunnel = await _open(mgr, target, port, factor=secret)
        try:
            assert tunnel.is_alive()
            assert tunnel.provisioned_endpoint == ("127.0.0.1", dest_listener)
            # Auth happened before the local listener existed.
            assert login.state["auths"] == 1
            assert login.state["connections"] == 1
            assert login.state["listener_bound_at_auth"] == [False]
            if password is not None:
                assert login.state["password_attempts"] == [secret]
                assert login.state["password_rejections"] == 0
                assert login.state["kbdint_challenges"] == 0
            else:
                assert login.state["kbdint_attempts"] == [[secret]]
                assert login.state["kbdint_rejections"] == 0
                assert login.state["password_attempts"] == []
            assert login.state["provision_count"] == 1
            assert login.state["provision_requests"] == 1
            assert login.state["commands"]
            assert "provision" in login.state["commands"][0]
            # The listener is bound only after auth succeeded.
            assert not _port_is_free(port)
            assert await _wait_until(
                lambda: login.state["live_forward_channels"] == 0
            )

            await _tcp_roundtrip(port, b"ping", b"echo:ping")
            assert login.state["forward_total"] >= 1
            assert login.state["auths"] == 1
        finally:
            await asyncio.wait_for(tunnel.stop(), 10.0)
            mgr.release(tunnel)

        assert await _wait_until(lambda: login.state["live_channels"] == 0)
        assert await _wait_until(lambda: login.state["live_connections"] == 0)
        await _assert_port_closed(port)
    finally:
        mgr._reserved.discard(port)
        await login.close()


async def test_positive_password_opens_listener_after_auth_not_per_channel(
    tmp_path_factory, monkeypatch, dest_listener
):
    await _exercise_positive_one_factor(
        tmp_path_factory,
        monkeypatch,
        dest_listener,
        password="SECRET",
    )


async def test_positive_keyboard_interactive_otp_opens_listener_after_auth(
    tmp_path_factory, monkeypatch, dest_listener
):
    await _exercise_positive_one_factor(
        tmp_path_factory,
        monkeypatch,
        dest_listener,
        kbdint="123456",
    )


async def test_positive_route_2fa_gates_login_then_listener_forwards_without_per_channel_2fa(
    tmp_path_factory, monkeypatch, dest_listener
):
    """Connector perspective: route auth once, then plain local connections work.

    2FA gates the route login before any listener/channel exists; accepted
    local loopback connections are forwarded over direct-tcpip channels with no
    further authentication prompt or factor replay.
    """
    login = await _start_login(
        tmp_path_factory, password="SECRET", dest_port=dest_listener
    )
    _route_alias(monkeypatch, login)
    mgr = TunnelManager(_test_ssh_config())
    target = _target(
        login, provision_command=("provision", "--ensure")
    )
    port = allocate_loopback_port(mgr.ssh, mgr._reserved)
    login.state["probe_local_port"] = port
    tunnel = None
    try:
        tunnel = await _open(mgr, target, port, factor="SECRET")
        try:
            assert not _port_is_free(port)
            assert login.state["auths"] == 1
            assert login.state["password_attempts"] == ["SECRET"]
            assert login.state["listener_bound_at_auth"] == [False]
            await _wait_until(
                lambda: login.state["live_forward_channels"] == 0
            )
            # Repeated local connections each traverse a real forwarded channel; no
            # per-channel 2FA, no additional login/auth attempt, no prompt replay.
            for index in range(3):
                await _tcp_roundtrip(
                    port,
                    f"conn-{index}".encode(),
                    f"echo:conn-{index}".encode(),
                )
                assert await _wait_until(
                    lambda: login.state["live_forward_channels"] == 0
                )
                assert login.state["auths"] == 1
                assert login.state["connections"] == 1
                assert login.state["password_attempts"] == ["SECRET"]
                assert login.state["password_rejections"] == 0
                assert login.state["kbdint_challenges"] == 0
            assert login.state["forward_total"] >= 3
        finally:
            await asyncio.wait_for(tunnel.stop(), 10.0)
            mgr.release(tunnel)

        # After teardown a connector cannot reach the failed/stopped route.
        assert _port_is_free(port)
        with pytest.raises(OSError):
            await asyncio.wait_for(
                asyncio.open_connection("127.0.0.1", port), 1.0
            )
    finally:
        mgr._reserved.discard(port)
        await login.close()


async def test_positive_shared_login_reuse_and_container_hop_stays_key_only(
    tmp_path_factory, monkeypatch
):
    container_a = await _start_container(tmp_path_factory, "A")
    container_b = await _start_container(tmp_path_factory, "B")
    login = await _start_login(
        tmp_path_factory,
        password="SECRET",
        max_live_channels=None,
        endpoint_ports=[container_a.port, container_b.port],
    )
    _route_alias(monkeypatch, login)

    client_key = asyncssh.generate_private_key("ssh-ed25519")
    key_path = os.path.join(
        str(tmp_path_factory.mktemp("twofa-client")), "id_client"
    )
    client_key.write_private_key(key_path)

    def env_target(name: str, container: _GateContainer) -> TargetConfig:
        return TargetConfig(
            name=name,
            user="agent",
            container_user="ubuntu",
            transport=TransportConfig(
                kind="tunnel",
                ssh_targets=("login",),
                remote_host="127.0.0.1",
                remote_port=container.port,
            ),
            route_host_key_sha256=login.pin,
            host_key_sha256=container.pin,
            client_key=key_path,
            provision_command=("provision",),
            close_command=("close",),
            interactive_auth=True,
            login="host",
        )

    targets = {
        "host": env_target("host", container_a),
        "host.a": env_target("host.a", container_a),
        "host.b": env_target("host.b", container_b),
    }
    gateway = Gateway(_gateway_config(targets))
    dial_spy = _DialSpy(monkeypatch)
    try:
        # First environment logs in with one factor and provisions its endpoint.
        result = await asyncio.wait_for(
            gateway.connect_target("host.a", factor="SECRET"), 20.0
        )
        assert result["state"] == "connected"
        runtime_a = gateway.runtimes["host.a"]
        assert runtime_a.local_port is not None
        assert not _port_is_free(runtime_a.local_port)
        assert login.state["auths"] == 1
        assert login.state["connections"] == 1
        assert login.state["password_attempts"] == ["SECRET"]
        assert login.state["password_rejections"] == 0
        assert login.state["kbdint_challenges"] == 0
        assert login.state["provision_count"] == 1

        assert (
            await _run_in_container(gateway, "host.a", "hello-a")
            == "A:hello-a\n"
        )
        assert container_a.state["auths"] == 1
        assert container_a.state["commands"] == ["hello-a"]
        # Container hop is key-only: no password/OTP method was offered or used.
        assert container_a.state["password_attempts"] == []
        assert container_a.state["kbdint_attempts"] == []
        assert container_a.state["kbdint_challenges"] == 0
        assert container_a.state["pubkey_attempts"] >= 1

        # A sibling environment reuses the authenticated shared login without
        # a new factor or a second route auth; its listener is installed on the
        # existing login and its container hop is key-only too.
        assert (
            await _run_in_container(gateway, "host.b", "hello-b")
            == "B:hello-b\n"
        )
        assert login.state["auths"] == 1
        assert login.state["connections"] == 1
        assert login.state["live_connections"] == 1
        assert login.state["password_attempts"] == ["SECRET"]
        assert login.state["kbdint_challenges"] == 0
        assert login.state["provision_count"] == 2
        assert login.state["provision_requests"] == 2
        runtime_b = gateway.runtimes["host.b"]
        assert runtime_b.local_port is not None
        assert not _port_is_free(runtime_b.local_port)
        assert container_b.state["auths"] == 1
        assert container_b.state["password_attempts"] == []
        assert container_b.state["kbdint_attempts"] == []
        assert container_b.state["kbdint_challenges"] == 0
        assert container_b.state["pubkey_attempts"] >= 1

        # The configured route login received the prompter, while neither
        # container hop was handed a prompter, factor passphrase, or
        # interactive auth.  Server counters alone miss this because
        # publickey succeeds before AsyncSSH would consult a forwarded factor.
        _assert_route_login_received_prompter(dial_spy.connect_calls, login.port)
        _assert_key_only_container_hops(
            dial_spy.container_calls,
            dial_spy.connect_calls,
            {runtime_a.local_port, runtime_b.local_port},
        )
        assert {call["target"] for call in dial_spy.container_calls} == {
            "host.a",
            "host.b",
        }
        for name, runtime in (("host.a", runtime_a), ("host.b", runtime_b)):
            container_calls = [
                call
                for call in dial_spy.connect_calls
                if call["name"] == name
            ]
            assert container_calls
            assert {call["port"] for call in container_calls} == {
                runtime.local_port
            }
    finally:
        with contextlib.suppress(Exception):
            await asyncio.wait_for(gateway.stop(), 15.0)
        await login.close()
        await container_a.close()
        await container_b.close()
