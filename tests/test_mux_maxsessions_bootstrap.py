# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Real asyncssh fixtures for route channel limits.

D5 found that the existing max-session coverage used command fakes or an
already-started mux peer, so neither real bundle deployment followed by a
mux helper start nor the real direct channel requirement was exercised.  These
tests run a real in-process asyncssh login server with real exec and SFTP
sessions (and real direct-tcpip forwards for direct mode), a real shipped
bundle, and the real bundled ``computemcp-mux.py``/``computemcp-slurm-ops.py``
helpers.

The mux fixture enforces ``MaxSessions=1`` through asyncssh's server-side
session counter (exec and SFTP subsystems both count).  The direct fixture
enforces the shared route channel budget used by the D5 login fixture: two
live job forwards plus one transient helper session need a cap of three.
"""
from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import json
import shutil
import socket
import sys
from pathlib import Path

import pytest
import asyncssh

from compute_mcp import bundle as bundle_module
from compute_mcp.bundle import (
    InspectFilters,
    InspectRequest,
    SlurmOpsTransport,
    slurm_ops_helper_argv,
)
from compute_mcp.config import (
    BundleConfig,
    ContainerConfig,
    SSHConfig,
    TargetConfig,
    TransportConfig,
)
from compute_mcp.ssh_backend import (
    HelperUnavailable,
    MuxLimits,
    SSHError,
    SSHBackend,
    helper_environment,
    run_helper,
)
from compute_mcp.tunnel import TunnelManager

pytestmark = pytest.mark.skipif(
    not hasattr(asyncssh, "listen") or not hasattr(asyncssh, "SSHServer"),
    reason="asyncssh server support unavailable",
)

CONNECT_TIMEOUT = 20.0
RUN_TIMEOUT = 10.0


def _free_port_block(width: int) -> int:
    for _ in range(200):
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            base = probe.getsockname()[1]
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


def _write_tools(base: Path) -> Path:
    tools = base / "tools"
    tools.mkdir(mode=0o700)
    sinfo = tools / "sinfo"
    sinfo.write_text(
        "#!/bin/sh\n"
        "printf 'gpu-node1|gpu-long*|up|01:00:00|2|idle|96|256000|"
        "gpu:a100:4|gpu,volta\\n'\n",
        encoding="utf-8",
    )
    sinfo.chmod(0o755)
    for name in ("squeue", "sbatch", "scancel"):
        tool = tools / name
        tool.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        tool.chmod(0o755)
    return tools


def _route_resolver(alias: str, port: int, client_key: Path):
    async def fake_resolve(requested_alias, ssh, _seen=None):
        assert requested_alias == alias
        return {
            "alias": alias,
            "hostname": "127.0.0.1",
            "user": "agent",
            "port": port,
            "identityfiles": (str(client_key),),
            "jumps": (),
        }

    return fake_resolve


def _target(
    name: str,
    *,
    alias: str,
    route_pin: str,
    client_key: Path,
    deploy_dir: Path | None = None,
    job_transport: str = "mux",
    container_pin: str | None = None,
    remote_port: int = 2222,
) -> TargetConfig:
    return TargetConfig(
        name=name,
        user="agent",
        client_key=str(client_key),
        host_key_sha256=container_pin,
        route_host_key_sha256=route_pin,
        transport=TransportConfig(
            kind="tunnel",
            ssh_targets=(alias,),
            remote_host="127.0.0.1",
            remote_port=remote_port,
        ),
        job_transport=job_transport,
        bundle=(
            BundleConfig(
                source="computemcp-container",
                deploy_dir=str(deploy_dir),
            )
            if deploy_dir is not None
            else None
        ),
    )


async def _wait_until(predicate, timeout: float = 5.0) -> bool:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        if predicate():
            return True
        await asyncio.sleep(0.01)
    return predicate()


# ---------------------------------------------------------------------------
# Mux: real bundle deploy/SFTP + manifest read + real helper under MaxSessions=1
# ---------------------------------------------------------------------------


class _MuxLoginServer(asyncssh.SSHServer):
    def __init__(self, state: dict) -> None:
        self.state = state

    def connection_made(self, conn) -> None:
        self.state["connections"] += 1

    def begin_auth(self, username: str) -> bool:
        return True

    def public_key_auth_supported(self) -> bool:
        return True

    async def validate_public_key(self, username, key) -> bool:
        return True

    def auth_completed(self) -> None:
        self.state["auths"] += 1


class _MuxProcessFactory:
    """Run each login exec locally with real stdin/stdout/stderr plumbing."""

    def __init__(self, state: dict, env: dict[str, str], cwd: str) -> None:
        self.state = state
        self.env = env
        self.cwd = cwd

    async def __call__(self, process) -> None:
        command = process.command or ""
        self.state["commands"].append(command)
        self.state["events"].append(("exec", command))
        self.state["active"] += 1
        self.state["max_active"] = max(
            self.state["max_active"], self.state["active"]
        )
        self.state["sessions_started"] += 1
        try:
            child = await asyncio.create_subprocess_exec(
                "/bin/bash",
                "-c",
                command,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=self.env,
                cwd=self.cwd,
            )
            self.state["spawned"] += 1

            async def feed_in() -> None:
                try:
                    while True:
                        chunk = await process.stdin.read(4096)
                        if not chunk:
                            break
                        child.stdin.write(chunk)
                        await child.stdin.drain()
                except Exception:
                    pass
                finally:
                    with contextlib.suppress(Exception):
                        child.stdin.close()

            async def pump_out(reader, writer) -> None:
                try:
                    while True:
                        chunk = await reader.read(4096)
                        if not chunk:
                            break
                        writer.write(chunk)
                        await writer.drain()
                except Exception:
                    pass

            tasks = [
                asyncio.create_task(feed_in()),
                asyncio.create_task(pump_out(child.stdout, process.stdout)),
                asyncio.create_task(pump_out(child.stderr, process.stderr)),
            ]
            rc = await child.wait()
            with contextlib.suppress(Exception):
                await asyncio.gather(tasks[1], tasks[2], timeout=5.0)
            tasks[0].cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await tasks[0]
            # One channel-wide EOF after both output streams drained.
            with contextlib.suppress(Exception):
                process.stdout.write_eof()
            process.exit(rc if rc >= 0 else 1)
        except Exception as exc:
            self.state["process_errors"].append(repr(exc))
            with contextlib.suppress(Exception):
                process.exit(1)
        finally:
            self.state["active"] -= 1


@contextlib.asynccontextmanager
async def _mux_login(
    tmp_path: Path,
    monkeypatch,
    *,
    client_key: Path,
    deploy_dir: Path,
    tools: Path,
):
    state = {
        "connections": 0,
        "auths": 0,
        "commands": [],
        "events": [],
        "active": 0,
        "max_active": 0,
        "sessions_started": 0,
        "spawned": 0,
        "sftp_opened": 0,
        "process_errors": [],
    }
    env = {
        "PATH": f"{Path(sys.executable).parent}:/usr/local/bin:/usr/bin:/bin",
        "LANG": "C",
        "LC_ALL": "C",
        "TZ": "UTC",
        "HOME": str(tmp_path),
        "COMPUTEMCP_SLURM_TOOLS_DIR": str(tools),
    }
    host_key = asyncssh.generate_private_key("ssh-ed25519")
    host_path = tmp_path / "mux_login_host_key"
    host_key.write_private_key(str(host_path))

    def sftp_factory(chan):
        state["sftp_opened"] += 1
        state["events"].append(("sftp", None))
        return asyncssh.SFTPServer(chan)

    server = await asyncssh.listen(
        "127.0.0.1",
        0,
        server_host_keys=[host_path],
        server_factory=lambda: _MuxLoginServer(state),
        process_factory=_MuxProcessFactory(state, env, str(tmp_path)),
        sftp_factory=sftp_factory,
        max_sessions=1,
        encoding=None,
    )
    alias = "mux-login"
    monkeypatch.setattr(
        "compute_mcp.tunnel._resolve_route",
        _route_resolver(alias, server.get_port(), client_key),
    )
    target = _target(
        "muxreal",
        alias=alias,
        route_pin=host_key.get_fingerprint("sha256"),
        client_key=client_key,
        deploy_dir=deploy_dir,
    )
    mgr = TunnelManager(_test_ssh_config())
    try:
        yield state, mgr, target, alias, server
    finally:
        with contextlib.suppress(Exception):
            server.close()
            await asyncio.wait_for(server.wait_closed(), 5.0)
        await _wait_until(lambda: state["active"] == 0, timeout=5.0)


async def _echo_relay() -> tuple[asyncio.AbstractServer, int]:
    async def handler(reader, writer):
        try:
            while True:
                data = await reader.read(65536)
                if not data:
                    break
                writer.write(data)
                await writer.drain()
        except (OSError, asyncio.CancelledError):
            pass
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    return server, server.sockets[0].getsockname()[1]


async def test_mux_bootstrap_deploys_bundle_and_runs_real_helper_at_max_sessions_one(
    tmp_path, monkeypatch
):
    """Fresh deploy+SFTP+manifest read+helper start+two concurrent ops at cap 1."""
    client_key = tmp_path / "route_client_key"
    asyncssh.generate_private_key("ssh-ed25519").write_private_key(
        str(client_key)
    )
    tools = _write_tools(tmp_path)
    deploy_dir = tmp_path / "deploy"
    relays = []
    try:
        async with _mux_login(
            tmp_path,
            monkeypatch,
            client_key=client_key,
            deploy_dir=deploy_dir,
            tools=tools,
        ) as (state, mgr, target, alias, _server):
            tunnel = await asyncio.wait_for(
                mgr.open_job_route(
                    target,
                    alias,
                    provision=False,
                    limits=MuxLimits(handshake_timeout=10.0),
                ),
                CONNECT_TIMEOUT,
            )
            try:
                assert tunnel.is_alive()
                assert tunnel.mux is not None
                assert tunnel.mux.mux.negotiated_version == 3
                assert tunnel.deploy_dir == str(deploy_dir)
                assert (deploy_dir / "bundle-manifest.json").is_file()
                assert (deploy_dir / "computemcp-mux.py").is_file()
                assert list(deploy_dir.glob(".computemcp-bundle-*"))
                manifest = json.loads(
                    (deploy_dir / "bundle-manifest.json").read_text(
                        encoding="utf-8"
                    )
                )
                assert manifest["bundle"] == "computemcp-container"
                assert state["sftp_opened"] == 1
                commands = state["commands"]
                assert len(commands) == 4, commands
                assert commands[0].startswith("test -f ")
                assert commands[1].startswith("mkdir -p ")
                assert commands[2].startswith("head -c ")
                assert "bundle-manifest.json" in commands[2]
                assert "computemcp-mux.py" in commands[3]
                assert not any("base64 -d" in cmd for cmd in commands)
                assert state["connections"] == 1
                assert state["auths"] == 1
                assert state["max_active"] == 1
                assert state["process_errors"] == []
                assert len(tunnel.connection._channels) == 1

                # Two concurrent typed helper operations over the single
                # channel must not open another login session.
                transport = SlurmOpsTransport(
                    target, mux=tunnel.mux, deploy_dir=tunnel.deploy_dir
                )

                async def inspect(request_id: str):
                    return await transport.inspect(
                        target,
                        InspectRequest(
                            request_id=request_id,
                            op="INSPECT",
                            kind="partitions",
                            filters=InspectFilters(),
                            timeout_s=10,
                            max_output_bytes=262144,
                        ),
                    )

                results = await asyncio.wait_for(
                    asyncio.gather(
                        inspect("real-mux-a"), inspect("real-mux-b")
                    ),
                    15.0,
                )
                assert [result.status for result in results] == ["ok", "ok"]
                for result in results:
                    assert result.records[0]["partition"] == "gpu-long"

                # Two concurrent real mux relay streams share the same outer
                # helper channel.
                streams = []
                for label in ("A", "B"):
                    relay, port = await _echo_relay()
                    relays.append(relay)
                    stream = await asyncio.wait_for(
                        tunnel.mux.open_stream(
                            f"job-{label}",
                            f"127.0.0.1:{port}",
                            timeout=10.0,
                        ),
                        10.0,
                    )
                    streams.append((label, stream))

                async def roundtrip(label, stream):
                    payload = (label * 2048).encode("ascii")
                    await stream.write(payload)
                    received = bytearray()
                    while len(received) < len(payload):
                        chunk = await asyncio.wait_for(
                            stream.read(len(payload) - len(received)), 5.0
                        )
                        if not chunk:
                            break
                        received.extend(chunk)
                    await stream.close()
                    return bytes(received)

                stream_results = await asyncio.wait_for(
                    asyncio.gather(
                        *(roundtrip(label, stream) for label, stream in streams)
                    ),
                    15.0,
                )
                assert stream_results == [b"A" * 2048, b"B" * 2048]
                assert len(tunnel.connection._channels) == 1
                assert len(state["commands"]) == 4
                assert state["sessions_started"] == 4
                assert state["max_active"] == 1
                assert state["connections"] == 1
                assert state["auths"] == 1
                assert await _wait_until(
                    lambda: tunnel.mux.mux.stats.open_streams == 0
                )
                assert tunnel.mux.mux.stats.protocol_errors == 0
                assert tunnel.mux.mux.stats.resets == 0
            finally:
                await asyncio.wait_for(tunnel.stop(), RUN_TIMEOUT)
            assert tunnel.connection.is_closed()
            assert await _wait_until(lambda: state["active"] == 0)
    finally:
        for relay in relays:
            relay.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(relay.wait_closed(), 5.0)


async def test_mux_bootstrap_resolves_symbolic_host_home_before_helper_at_max_sessions_one(
    tmp_path, monkeypatch
):
    """Symbolic host_home must resolve before the single mux session opens."""
    client_key = tmp_path / "route_client_key"
    asyncssh.generate_private_key("ssh-ed25519").write_private_key(
        str(client_key)
    )
    tools = _write_tools(tmp_path)
    deploy_dir = tmp_path / "deploy"
    expected_home = str(tmp_path.resolve())
    async with _mux_login(
        tmp_path,
        monkeypatch,
        client_key=client_key,
        deploy_dir=deploy_dir,
        tools=tools,
    ) as (state, mgr, target, alias, _server):
        target = dataclasses.replace(
            target,
            container=ContainerConfig(
                runtime="apptainer",
                host_home="$HOME/computemcp-homes/rosi/home",
            ),
        )
        tunnel = await asyncio.wait_for(
            mgr.open_job_route(
                target,
                alias,
                provision=False,
                limits=MuxLimits(handshake_timeout=10.0),
            ),
            CONNECT_TIMEOUT,
        )
        try:
            assert tunnel.is_alive()
            assert tunnel.account_home == expected_home
            commands = state["commands"]
            assert commands.count(bundle_module.HOME_COMMAND) == 1
            home_index = commands.index(bundle_module.HOME_COMMAND)
            helper_index = next(
                index
                for index, command in enumerate(commands)
                if "computemcp-mux.py" in command
            )
            mkdir_index = next(
                index
                for index, command in enumerate(commands)
                if command.startswith("mkdir -p ")
            )
            manifest_index = next(
                index
                for index, command in enumerate(commands)
                if command.startswith("head -c ")
            )
            assert home_index < mkdir_index < manifest_index < helper_index
            # The HOME probe also preceded every SFTP subsystem session.
            events = state["events"]
            home_event = events.index(
                ("exec", bundle_module.HOME_COMMAND)
            )
            sftp_events = [
                index
                for index, (kind, _detail) in enumerate(events)
                if kind == "sftp"
            ]
            assert sftp_events
            assert all(home_event < index for index in sftp_events)
            assert state["process_errors"] == []
            assert state["max_active"] == 1
        finally:
            await asyncio.wait_for(tunnel.stop(), RUN_TIMEOUT)
        assert await _wait_until(lambda: state["active"] == 0)


# ---------------------------------------------------------------------------
# Direct: real fixture with shared session+forward cap (1/2/3)
# ---------------------------------------------------------------------------


class _SharedExecSession(asyncssh.SSHServerSession):
    def __init__(self, state: dict, env: dict[str, str], cwd: str) -> None:
        self.state = state
        self.env = env
        self.cwd = cwd
        self._chan = None
        self._command = ""
        self._input: asyncio.Queue = asyncio.Queue()
        self._tasks: list[asyncio.Task] = []
        self._counted = False

    def connection_made(self, chan) -> None:
        self._chan = chan
        self._counted = True
        self.state["live_channels"] += 1
        self.state["live_sessions"] += 1
        self.state["session_channels"] += 1
        self.state["max_channels"] = max(
            self.state["max_channels"], self.state["live_channels"]
        )

    def connection_lost(self, exc) -> None:
        if self._counted:
            self._counted = False
            self.state["live_channels"] = max(
                0, self.state["live_channels"] - 1
            )
            self.state["live_sessions"] = max(
                0, self.state["live_sessions"] - 1
            )
        for task in self._tasks:
            if not task.done():
                task.cancel()

    def exec_requested(self, command: str) -> bool:
        self._command = command
        self.state["commands"].append(command)
        return True

    def data_received(self, data, datatype) -> None:
        self._input.put_nowait(data)

    def eof_received(self):
        self._input.put_nowait(None)
        return True

    def shell_requested(self) -> bool:
        return False

    def session_started(self) -> None:
        self._tasks = [asyncio.create_task(self._run())]

    async def _run(self) -> None:
        proc = await asyncio.create_subprocess_exec(
            "/bin/bash",
            "-c",
            self._command,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=self.env,
            cwd=self.cwd,
        )

        async def feed() -> None:
            while True:
                chunk = await self._input.get()
                if chunk is None:
                    break
                proc.stdin.write(chunk)
                await proc.stdin.drain()
            with contextlib.suppress(Exception):
                proc.stdin.close()

        async def pump(reader, is_err: bool = False) -> None:
            try:
                while True:
                    chunk = await reader.read(4096)
                    if not chunk:
                        break
                    if is_err:
                        self._chan.write_stderr(chunk)
                    else:
                        self._chan.write(chunk)
            except Exception:
                pass

        tasks = [
            asyncio.create_task(feed()),
            asyncio.create_task(pump(proc.stdout)),
            asyncio.create_task(pump(proc.stderr, True)),
        ]
        rc = await proc.wait()
        with contextlib.suppress(Exception):
            await asyncio.gather(tasks[1], tasks[2], timeout=5.0)
        tasks[0].cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await tasks[0]
        with contextlib.suppress(Exception):
            self._chan.write_eof()
        with contextlib.suppress(Exception):
            self._chan.exit(rc if rc >= 0 else 1)


class _SharedForwardSession(asyncssh.SSHTCPSession):
    def __init__(self, state: dict, dest: tuple[str, int]) -> None:
        self.state = state
        self.dest = dest
        self._chan = None
        self._writer = None
        self._pending = bytearray()
        self._counted = False
        self._open_task = None
        self._reader_task = None

    def connection_made(self, chan) -> None:
        self._chan = chan
        self._counted = True
        self.state["live_channels"] += 1
        self.state["live_forwards"] += 1
        self.state["forward_channels"] += 1
        self.state["max_channels"] = max(
            self.state["max_channels"], self.state["live_channels"]
        )
        self._open_task = asyncio.create_task(self._connect())

    async def _connect(self) -> None:
        try:
            reader, writer = await asyncio.open_connection(*self.dest)
        except OSError:
            self._chan.close()
            return
        self._writer = writer
        if self._pending:
            writer.write(bytes(self._pending))
            self._pending.clear()
        self._reader_task = asyncio.create_task(self._pump(reader))

    async def _pump(self, reader) -> None:
        try:
            while True:
                data = await reader.read(65536)
                if not data:
                    break
                self._chan.write(data)
        except Exception:
            pass
        with contextlib.suppress(Exception):
            self._chan.write_eof()

    def data_received(self, data, datatype) -> None:
        if self._writer is not None:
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
            self.state["live_forwards"] = max(
                0, self.state["live_forwards"] - 1
            )
        for task in (self._open_task, self._reader_task):
            if task is not None and not task.done():
                task.cancel()
        if self._writer is not None:
            with contextlib.suppress(Exception):
                self._writer.close()
            self._writer = None


class _SharedLoginServer(asyncssh.SSHServer):
    def __init__(
        self, state: dict, env: dict[str, str], cwd: str, limit: int
    ) -> None:
        self.state = state
        self.env = env
        self.cwd = cwd
        self.limit = limit

    def connection_made(self, conn) -> None:
        self.state["connections"] += 1

    def begin_auth(self, username: str) -> bool:
        return True

    def public_key_auth_supported(self) -> bool:
        return True

    async def validate_public_key(self, username, key) -> bool:
        return True

    def auth_completed(self) -> None:
        self.state["auths"] += 1

    def session_requested(self):
        if self.state["live_channels"] >= self.limit:
            self.state["session_rejections"] += 1
            return False
        return _SharedExecSession(self.state, self.env, self.cwd)

    def connection_requested(
        self, dest_host, dest_port, orig_host, orig_port
    ):
        if self.state["live_channels"] >= self.limit:
            self.state["forward_rejections"] += 1
            return False
        return _SharedForwardSession(
            self.state, (dest_host, int(dest_port))
        )


class _DirectContainerSession(asyncssh.SSHServerSession):
    def __init__(self, state: dict) -> None:
        self.state = state
        self._chan = None
        self._command = ""

    def connection_made(self, chan) -> None:
        self._chan = chan

    def exec_requested(self, command: str) -> bool:
        self._command = command
        self.state["commands"].append(command)
        return True

    def session_started(self) -> None:
        self._chan.write(b"container:" + self._command.encode() + b"\n")
        self._chan.exit(0)

    def shell_requested(self) -> bool:
        return False


class _DirectContainerServer(asyncssh.SSHServer):
    def __init__(self, state: dict) -> None:
        self.state = state

    def begin_auth(self, username: str) -> bool:
        return True

    def public_key_auth_supported(self) -> bool:
        return True

    async def validate_public_key(self, username, key) -> bool:
        return True

    def session_requested(self):
        return _DirectContainerSession(self.state)


@contextlib.asynccontextmanager
async def _direct_route_fixture(
    tmp_path: Path,
    monkeypatch,
    *,
    cap: int,
):
    base = tmp_path
    client_key = base / "route_client_key"
    asyncssh.generate_private_key("ssh-ed25519").write_private_key(
        str(client_key)
    )
    tools = _write_tools(base)
    deploy_dir = base / "bundle"
    source_bundle = (
        Path(bundle_module.__file__).resolve().parent
        / "bundles"
        / "computemcp-slurm"
    )
    shutil.copytree(source_bundle, deploy_dir)
    env = {
        "PATH": "/usr/local/bin:/usr/bin:/bin",
        "LANG": "C",
        "LC_ALL": "C",
        "TZ": "UTC",
        "HOME": str(base),
        "COMPUTEMCP_SLURM_TOOLS_DIR": str(tools),
    }
    state = {
        "connections": 0,
        "auths": 0,
        "commands": [],
        "live_channels": 0,
        "live_sessions": 0,
        "live_forwards": 0,
        "session_channels": 0,
        "forward_channels": 0,
        "max_channels": 0,
        "session_rejections": 0,
        "forward_rejections": 0,
    }
    route_host_key = asyncssh.generate_private_key("ssh-ed25519")
    route_host_path = base / "direct_login_host_key"
    route_host_key.write_private_key(str(route_host_path))
    login = await asyncssh.listen(
        "127.0.0.1",
        0,
        server_host_keys=[route_host_path],
        server_factory=lambda: _SharedLoginServer(
            state, env, str(base), cap
        ),
        encoding=None,
    )
    alias = f"direct-login-{cap}"
    monkeypatch.setattr(
        "compute_mcp.tunnel._resolve_route",
        _route_resolver(alias, login.get_port(), client_key),
    )

    container_key = asyncssh.generate_private_key("ssh-ed25519")
    container_path = base / "direct_container_host_key"
    container_key.write_private_key(str(container_path))
    container_states = {"A": {"commands": []}, "B": {"commands": []}}
    containers = []
    ports = {}
    for job in ("A", "B"):
        server = await asyncssh.listen(
            "127.0.0.1",
            0,
            server_host_keys=[container_path],
            server_factory=lambda st=container_states[job]: (
                _DirectContainerServer(st)
            ),
            encoding=None,
        )
        containers.append(server)
        ports[job] = server.get_port()
    container_pin = container_key.get_fingerprint("sha256")
    target = _target(
        f"direct{cap}",
        alias=alias,
        route_pin=route_host_key.get_fingerprint("sha256"),
        client_key=client_key,
        deploy_dir=None,
        job_transport="direct",
        container_pin=container_pin,
        remote_port=ports["A"],
    )
    mgr = TunnelManager(_test_ssh_config())
    backend = SSHBackend()
    try:
        yield {
            "state": state,
            "mgr": mgr,
            "backend": backend,
            "target": target,
            "alias": alias,
            "ports": ports,
            "deploy_dir": deploy_dir,
            "tools": tools,
            "container_states": container_states,
        }
    finally:
        with contextlib.suppress(Exception):
            await asyncio.wait_for(backend.close_all(), 5.0)
        with contextlib.suppress(Exception):
            login.close()
            await asyncio.wait_for(login.wait_closed(), 5.0)
        for server in containers:
            with contextlib.suppress(Exception):
                server.close()
                await asyncio.wait_for(server.wait_closed(), 5.0)


@pytest.fixture
async def direct_route_factory(tmp_path, monkeypatch):
    """Yield a helper that opens a direct route fixture for a given cap."""
    contexts = []

    async def make(cap: int):
        name = f"direct-{cap}"
        base = tmp_path / name
        base.mkdir()
        base.chmod(0o700)
        cm = _direct_route_fixture(base, monkeypatch, cap=cap)
        env = await cm.__aenter__()
        route = await asyncio.wait_for(
            env["mgr"].open_job_route(
                env["target"],
                env["alias"],
                provision=False,
            ),
            CONNECT_TIMEOUT,
        )
        env["route"] = route
        contexts.append((cm, env))
        return env

    try:
        yield make
    finally:
        for cm, env in reversed(contexts):
            with contextlib.suppress(Exception):
                await asyncio.wait_for(env["route"].stop(), 10.0)
            with contextlib.suppress(Exception):
                await cm.__aexit__(None, None, None)


async def test_direct_real_fixture_cap3_runs_two_forwards_and_helper(
    direct_route_factory,
):
    env = await direct_route_factory(3)
    route = env["route"]
    state = env["state"]
    target = env["target"]
    backend = env["backend"]
    ports = env["ports"]
    try:
        assert route.is_direct
        assert route.mux is None
        assert state["live_channels"] == 0

        local_a = await asyncio.wait_for(
            route.forward_job("A", "127.0.0.1", ports["A"], generation=1),
            10.0,
        )
        conn_a = await asyncio.wait_for(
            backend.job_connection(
                target, "A", *local_a, generation=1, transport=None
            ),
            15.0,
        )
        local_b = await asyncio.wait_for(
            route.forward_job("B", "127.0.0.1", ports["B"], generation=1),
            10.0,
        )
        conn_b = await asyncio.wait_for(
            backend.job_connection(
                target, "B", *local_b, generation=1, transport=None
            ),
            15.0,
        )
        assert state["live_forwards"] == 2
        assert state["live_channels"] == 2

        async def read_both():
            return await asyncio.wait_for(
                asyncio.gather(
                    conn_a.run("on-a", encoding=None),
                    conn_b.run("on-b", encoding=None),
                ),
                15.0,
            )

        result_a, result_b = await read_both()
        assert result_a.stdout == b"container:on-a\n"
        assert result_b.stdout == b"container:on-b\n"

        transport = SlurmOpsTransport(
            target,
            connection=route.connection,
            deploy_dir=str(env["deploy_dir"]),
            tools_dir=str(env["tools"]),
        )
        result = await asyncio.wait_for(
            transport.inspect(
                target,
                InspectRequest(
                    request_id="direct-cap3-inspect",
                    op="INSPECT",
                    kind="partitions",
                    filters=InspectFilters(),
                    timeout_s=10,
                    max_output_bytes=262144,
                ),
            ),
            15.0,
        )
        assert result.status == "ok", result
        assert result.records[0]["partition"] == "gpu-long"
        assert state["max_channels"] == 3
        assert state["forward_channels"] == 2
        assert state["session_channels"] == 1
        assert state["forward_rejections"] == 0
        assert state["session_rejections"] == 0
        assert len(state["commands"]) == 1
        assert state["commands"][0].startswith("/usr/bin/env -i ")
        assert "computemcp-slurm-ops.py" in state["commands"][0]
        assert state["connections"] == 1
        assert state["auths"] == 1
    finally:
        with contextlib.suppress(Exception):
            await asyncio.wait_for(route.close_job_forward("B"), 10.0)
        with contextlib.suppress(Exception):
            await asyncio.wait_for(
                backend.disconnect("direct3", include_jobs=True), 10.0
            )
        with contextlib.suppress(Exception):
            await asyncio.wait_for(route.close_job_forward("A"), 10.0)
        with contextlib.suppress(Exception):
            await asyncio.wait_for(backend.disconnect("direct3"), 10.0)
    assert state["live_channels"] == 0
    assert route.is_alive()
    assert env["mgr"].reserved == frozenset()


async def test_direct_real_fixture_cap1_refuses_second_job_forward_cleanly(
    direct_route_factory,
):
    env = await direct_route_factory(1)
    route = env["route"]
    state = env["state"]
    target = env["target"]
    backend = env["backend"]
    ports = env["ports"]
    try:
        local_a = await asyncio.wait_for(
            route.forward_job("A", "127.0.0.1", ports["A"], generation=1),
            10.0,
        )
        conn_a = await asyncio.wait_for(
            backend.job_connection(
                target, "A", *local_a, generation=1, transport=None
            ),
            15.0,
        )
        assert state["live_channels"] == 1
        assert conn_a.is_closed() is False
        local_b = await asyncio.wait_for(
            route.forward_job("B", "127.0.0.1", ports["B"], generation=1),
            10.0,
        )
        with pytest.raises((SSHError, asyncssh.Error)) as exc_info:
            await asyncio.wait_for(
                backend.job_connection(
                    target, "B", *local_b, generation=1, transport=None
                ),
                15.0,
            )
        message = str(exc_info.value)
        assert any(
            token in message
            for token in (
                "Connection lost",
                "MaxSessions",
                "Session refused",
                "ChannelOpenError",
                "administratively prohibited",
            )
        ), message
        assert state["forward_rejections"] == 1
        assert state["live_channels"] == 1
        assert state["session_channels"] == 0
        assert state["commands"] == []
        live = await asyncio.wait_for(
            conn_a.run("still-a", encoding=None), 10.0
        )
        assert live.stdout == b"container:still-a\n"
        assert env["container_states"]["A"]["commands"] == ["still-a"]
        await asyncio.wait_for(route.close_job_forward("B"), 10.0)
        await asyncio.wait_for(
            backend.disconnect("direct1", include_jobs=True), 10.0
        )
        await asyncio.wait_for(route.close_job_forward("A"), 10.0)
        await asyncio.wait_for(backend.disconnect("direct1"), 10.0)
        assert await _wait_until(lambda: state["live_channels"] == 0)
        assert route.is_alive()
        assert env["mgr"].reserved == frozenset()
    finally:
        with contextlib.suppress(Exception):
            await asyncio.wait_for(route.stop(), 10.0)


async def test_direct_real_fixture_cap2_refuses_helper_session_cleanly(
    direct_route_factory,
):
    env = await direct_route_factory(2)
    route = env["route"]
    state = env["state"]
    target = env["target"]
    backend = env["backend"]
    ports = env["ports"]
    try:
        local_a = await asyncio.wait_for(
            route.forward_job("A", "127.0.0.1", ports["A"], generation=1),
            10.0,
        )
        conn_a = await asyncio.wait_for(
            backend.job_connection(
                target, "A", *local_a, generation=1, transport=None
            ),
            15.0,
        )
        local_b = await asyncio.wait_for(
            route.forward_job("B", "127.0.0.1", ports["B"], generation=1),
            10.0,
        )
        conn_b = await asyncio.wait_for(
            backend.job_connection(
                target, "B", *local_b, generation=1, transport=None
            ),
            15.0,
        )
        assert state["live_channels"] == 2
        assert conn_a.is_closed() is False
        assert conn_b.is_closed() is False

        transport = SlurmOpsTransport(
            target,
            connection=route.connection,
            deploy_dir=str(env["deploy_dir"]),
            tools_dir=str(env["tools"]),
        )
        result = await asyncio.wait_for(
            transport.inspect(
                target,
                InspectRequest(
                    request_id="direct-cap2-inspect",
                    op="INSPECT",
                    kind="partitions",
                    filters=InspectFilters(),
                    timeout_s=10,
                    max_output_bytes=262144,
                ),
            ),
            15.0,
        )
        assert result.status == "unavailable", result
        assert result.code == "operator_action_required", result
        assert state["session_rejections"] == 1
        assert state["commands"] == []
        assert state["live_channels"] == 2

        with pytest.raises(HelperUnavailable) as exc_info:
            await asyncio.wait_for(
                run_helper(
                    route.connection,
                    slurm_ops_helper_argv(str(env["deploy_dir"])),
                    stdin=b"{}",
                    timeout=5.0,
                    env=helper_environment(tools_dir=str(env["tools"])),
                ),
                10.0,
            )
        assert "MaxSessions" in str(exc_info.value)
        assert state["session_rejections"] == 2
        assert state["commands"] == []
        assert env["mgr"].reserved  # forwards still hold their ports
        await asyncio.wait_for(route.close_job_forward("B"), 10.0)
        await asyncio.wait_for(
            backend.disconnect("direct2", include_jobs=True), 10.0
        )
        await asyncio.wait_for(route.close_job_forward("A"), 10.0)
        await asyncio.wait_for(backend.disconnect("direct2"), 10.0)
        assert await _wait_until(lambda: state["live_channels"] == 0)
        assert route.is_alive()
        assert env["mgr"].reserved == frozenset()
    finally:
        with contextlib.suppress(Exception):
            await asyncio.wait_for(route.stop(), 10.0)
