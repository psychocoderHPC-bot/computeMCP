# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Gateway wiring of the mux transport and job-scoped services.

An in-process asyncssh login server counts the actual outer channels and
authentications.  Each Slurm job is a separate in-process asyncssh container
endpoint reached through the mux stream, so the tests prove the acceptance
properties without a real cluster or Docker:

* two jobs run exec and file transfer concurrently while the login route shows
  ``max_channels == 1`` and exactly one authentication;
* exec, SFTP and PTY use the job-keyed connection, never the target cache;
* stopping one job closes only its sessions/files and leaves another job's
  transfer and PTY usable;
* file routes reject unknown and foreign ids with one identical answer and an
  omitted id selects the shared job only;
* a direct Docker target keeps the legacy transport and job service untouched.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import os
import pwd
import re
from pathlib import Path
from types import SimpleNamespace

import asyncssh
import pytest
from aiohttp.test_utils import TestClient, TestServer

from compute_mcp import jobs
from compute_mcp.auth import hash_token
from compute_mcp.session_markers import make_marker
from compute_mcp.config import (
    BundleConfig,
    ClientConfig,
    GatewayConfig,
    ServerConfig,
    SessionConfig,
    SlurmConfig,
    SlurmStageConfig,
    SSHConfig,
    TargetConfig,
    TransportConfig,
)
from compute_mcp.files import JOB_ACCESS_DENIED_MESSAGE
from compute_mcp.gateway import Gateway
from compute_mcp.mux import Multiplexer

pytestmark = pytest.mark.skipif(
    not hasattr(asyncssh, "listen") or not hasattr(asyncssh, "SSHServer"),
    reason="asyncssh server support unavailable",
)

_BUNDLE_MANIFEST_BYTES = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "compute_mcp"
    / "bundles"
    / "computemcp-slurm"
    / "bundle-manifest.json"
).read_bytes()

CONNECT_TIMEOUT = 15.0
FINGERPRINT = "SHA256:abcdefghijklmnopqrstuvwxyz0123456789"


# ---------------------------------------------------------------------------
# In-process login/route server with an in-process mux helper
# ---------------------------------------------------------------------------
class _ChannelReader:
    """``read``-only adapter over an asyncssh server session channel."""

    def __init__(self) -> None:
        self._buffer = bytearray()
        self._eof = False
        self._wake = asyncio.Event()

    def feed(self, data: bytes) -> None:
        self._buffer.extend(data)
        self._wake.set()

    def feed_eof(self) -> None:
        self._eof = True
        self._wake.set()

    async def read(self, n: int = -1) -> bytes:
        while True:
            if self._buffer:
                if n is None or n < 0:
                    data = bytes(self._buffer)
                    self._buffer.clear()
                else:
                    data = bytes(self._buffer[:n])
                    del self._buffer[:n]
                return data
            if self._eof:
                return b""
            self._wake.clear()
            if self._buffer or self._eof:
                continue
            await self._wake.wait()


class _ChannelWriter:
    """``write``/``drain`` adapter over an asyncssh server session channel."""

    def __init__(self, chan) -> None:
        self._chan = chan

    def write(self, data: bytes) -> None:
        self._chan.write(data)

    async def drain(self) -> None:
        await asyncio.sleep(0)

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._chan.close()

    async def wait_closed(self) -> None:
        with contextlib.suppress(Exception):
            await self._chan.wait_closed()


class _MuxHelperPeer:
    """Stand-in for ``computemcp-mux.py`` on the login node.

    Speaks the real gateway wire protocol with ``initiator=False`` and forwards
    each ``OPEN`` to the loopback endpoint the gateway named in it, as the real
    helper does.  ``opened`` records the (job_id, endpoint) pairs it saw.
    """

    def __init__(self, session: "_LoginSession") -> None:
        self.session = session
        self.state = session.state
        self.reader = session._mux_reader
        self.writer = _ChannelWriter(session._chan)
        self.mux = None
        self._serving: set[asyncio.Task] = set()

    async def run(self) -> None:
        self.mux = Multiplexer(self.reader, self.writer, initiator=False)
        await self.mux.start()
        self.state["mux_starts"] = self.state.get("mux_starts", 0) + 1
        try:
            while True:
                stream = await self.mux.accept()
                self.state["mux_streams"] = self.state.get("mux_streams", 0) + 1
                task = asyncio.create_task(self._serve(stream))
                self._serving.add(task)
                task.add_done_callback(self._serving.discard)
        except Exception:
            return
        finally:
            if self.mux is not None and not self.mux.closed:
                with contextlib.suppress(Exception):
                    await self.mux.close()
            for task in list(self._serving):
                task.cancel()
            if self._serving:
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(
                        asyncio.gather(*self._serving, return_exceptions=True),
                        2.0,
                    )

    async def _serve(self, stream) -> None:
        self.state.setdefault("opened", []).append((stream.job_id, stream.endpoint))
        if not stream.endpoint:
            await stream.reset(f"OPEN for {stream.job_id!r} names no endpoint")
            return
        host, _, port = stream.endpoint.rpartition(":")
        writer = None
        relay_reader = None
        try:
            relay_reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, int(port)), 5.0
            )
        except Exception:
            await stream.reset("relay unavailable")
            return

        async def relay_to_stream():
            while True:
                data = await relay_reader.read(65536)
                if not data:
                    await stream.close()
                    return
                await stream.write(data)

        async def stream_to_relay():
            while True:
                try:
                    data = await stream.read(65536)
                except Exception:
                    return
                if not data:
                    return
                writer.write(data)
                await writer.drain()

        tasks = [
            asyncio.create_task(relay_to_stream()),
            asyncio.create_task(stream_to_relay()),
        ]
        try:
            await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            with contextlib.suppress(Exception):
                writer.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(
                    asyncio.gather(*tasks, return_exceptions=True), 2.0
                )


class _LoginSession(asyncssh.SSHServerSession):
    def __init__(self, state: dict) -> None:
        self._chan = None
        self.state = state
        self._command = ""
        self._is_mux = False
        self._mux_task: asyncio.Task | None = None
        self._mux_reader: _ChannelReader | None = None

    def connection_made(self, chan) -> None:
        self._chan = chan
        self.state["live_channels"] = self.state.get("live_channels", 0) + 1
        self.state["max_channels"] = max(
            self.state.get("max_channels", 0), self.state["live_channels"]
        )

    def connection_lost(self, exc) -> None:
        self.state["live_channels"] = max(
            0, self.state.get("live_channels", 0) - 1
        )
        if self._mux_reader is not None:
            self._mux_reader.feed_eof()
        if self._mux_task is not None and not self._mux_task.done():
            self._mux_task.cancel()
            self._mux_task = None

    def exec_requested(self, command) -> bool:
        self.state["commands"].append(command)
        self._command = command
        if "computemcp-mux" in command:
            self._is_mux = True
            self.state["mux_execs"] = self.state.get("mux_execs", 0) + 1
        return True

    def session_started(self) -> None:
        if self._is_mux:
            self._mux_reader = _ChannelReader()
            self._mux_task = asyncio.create_task(
                _MuxHelperPeer(self).run()
            )
            return
        if self._command.startswith("test -f ") and ".computemcp-bundle-" in self._command:
            # The route confirms the bundle's marker before it starts the
            # helper, so the helper always matches the gateway's protocol.
            self.state["bundle_checks"] = self.state.get("bundle_checks", 0) + 1
            self._chan.exit(0)
            return
        if (
            self._command.startswith(("head -c ", "cat "))
            and self._command.endswith(
                ("bundle-manifest.json'", "bundle-manifest.json")
            )
        ):
            # The route performs a bounded manifest read to verify capability
            # and parser gates before the single mux channel starts.
            self.state["manifest_reads"] = (
                self.state.get("manifest_reads", 0) + 1
            )
            self._chan.write(_BUNDLE_MANIFEST_BYTES)
            self._chan.exit(0)
            return
        # Any other command is an unexpected extra outer channel; answer it so
        # the test can assert it never happens rather than hang.
        self.state["unexpected_commands"] = (
            self.state.get("unexpected_commands", 0) + 1
        )
        self._chan.write(b"unexpected\n")
        self._chan.exit(0)

    def data_received(self, data, datatype) -> None:
        if self._mux_reader is not None:
            self._mux_reader.feed(data)

    def eof_received(self):
        if self._mux_reader is not None:
            self._mux_reader.feed_eof()
        return False

    def shell_requested(self) -> bool:
        return False


class _LoginServer(asyncssh.SSHServer):
    def __init__(self, state: dict, *, password: str = "SECRET") -> None:
        self.state = state
        self.password = password

    def connection_made(self, conn) -> None:
        self.state["connections"] = self.state.get("connections", 0) + 1
        self.state["conn"] = conn

    def begin_auth(self, username: str) -> bool:
        return True

    def auth_completed(self) -> None:
        self.state["auths"] = self.state.get("auths", 0) + 1

    def password_auth_supported(self) -> bool:
        return True

    async def validate_password(self, username: str, password: str) -> bool:
        return password == self.password

    def connection_requested(self, dest_host, dest_port, orig_host, orig_port):
        # Every direct-tcpip channel would be a second outer channel.
        self.state["forwarded_channels"] = self.state.get(
            "forwarded_channels", 0
        ) + 1
        return False

    def session_requested(self):
        if self.state.get("live_channels", 0) >= 1:
            self.state["refused_channels"] = self.state.get(
                "refused_channels", 0
            ) + 1
            return False
        return _LoginSession(self.state)


class _Login:
    def __init__(self, server, pin: str, state: dict) -> None:
        self.server = server
        self.pin = pin
        self.state = state

    @property
    def port(self) -> int:
        return self.server.get_port()

    async def close(self) -> None:
        self.server.close()
        with contextlib.suppress(Exception):
            await self.server.wait_closed()


async def _start_login(tmp_path) -> _Login:
    host_key = asyncssh.generate_private_key("ssh-ed25519")
    host_path = os.path.join(str(tmp_path), "login_host_key")
    host_key.write_private_key(host_path)
    state: dict = {
        "commands": [],
        "connections": 0,
        "auths": 0,
        "live_channels": 0,
        "max_channels": 0,
    }
    server = await asyncssh.listen(
        "127.0.0.1",
        0,
        server_host_keys=[host_path],
        server_factory=lambda: _LoginServer(state),
        encoding=None,
    )
    return _Login(server, host_key.get_fingerprint("sha256"), state)


def _route_alias(monkeypatch, login: _Login, user: str = "agent") -> None:
    async def fake_resolve(alias, ssh, _seen=None):
        return {
            "alias": alias,
            "hostname": "127.0.0.1",
            "user": user,
            "port": login.port,
            "identityfiles": (),
            "jumps": (),
        }

    monkeypatch.setattr("compute_mcp.tunnel._resolve_route", fake_resolve)


# ---------------------------------------------------------------------------
# In-process container endpoints (exec + PTY + SFTP)
# ---------------------------------------------------------------------------
class _ContainerServer(asyncssh.SSHServer):
    def __init__(self, state: dict) -> None:
        self.state = state

    def begin_auth(self, username: str) -> bool:
        return True

    def public_key_auth_supported(self) -> bool:
        return True

    async def validate_public_key(self, username, key) -> bool:
        return True


def _bootstrap_session_token(command: str) -> str | None:
    """Return the marker token when *command* starts the marker bash shell.

    The SSH session bootstrap ships its POSIX script as a base64 payload
    inside a ``/bin/sh -c`` wrapper, so the marker bytes only appear after
    decoding the payload.  Other exec commands return ``None``.
    """
    match = re.search(r" sh '([A-Za-z0-9+/=]+)'$", command)
    if match is None:
        return None
    try:
        script = base64.b64decode(match.group(1), validate=True).decode("utf-8")
    except (ValueError, UnicodeDecodeError):
        return None
    if (
        "COMPUTEMCP_RC" not in script
        or '--rcfile /dev/fd/3 -i' not in script
        or "6973;" not in script
    ):
        return None
    token = re.search(r"6973;([0-9A-Za-z_-]+);B", script)
    return token.group(1) if token is not None else None


async def _start_container(tmp_path, host_key_path: str, label: str, files: dict):
    root = tmp_path / f"root-{label}"
    root.mkdir()
    for name, content in files.items():
        path = root / name.lstrip("/")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    state = {"label": label, "commands": []}

    async def process_factory(process):
        command = process.command
        token = (
            _bootstrap_session_token(command)
            if isinstance(command, str)
            else None
        )
        if command is not None and token is None:
            state["commands"].append(command)
            process.stdout.write(f"{label}:{command}\n".encode())
            process.exit(0)
            return
        # Interactive shell (PTY): announce readiness, then echo input.  A
        # shell-integration bootstrap reports markers so sessions behave like
        # the real bash wrapper.
        if token is not None:
            process.stdout.write(
                make_marker(token, "I") + make_marker(token, "D", 0)
            )
        else:
            process.stdout.write(b"ready\n")
        while True:
            data = await process.stdin.read(65536)
            if not data:
                break
            if token is not None and (b"\n" in data or b"\r" in data):
                process.stdout.write(make_marker(token, "B"))
                process.stdout.write(data)
                process.stdout.write(make_marker(token, "D", 0))
            else:
                process.stdout.write(data)

    server = await asyncssh.listen(
        "127.0.0.1",
        0,
        server_host_keys=[host_key_path],
        server_factory=lambda: _ContainerServer(state),
        process_factory=process_factory,
        sftp_factory=lambda chan, r=root: asyncssh.SFTPServer(
            chan, chroot=str(r).encode()
        ),
        encoding=None,
    )
    return server, state, root


# ---------------------------------------------------------------------------
# Gateway harness
# ---------------------------------------------------------------------------
def _target(login: _Login, container_pin: str, client_key: str, deploy_dir: str):
    return TargetConfig(
        name="frontier",
        user="agent",
        container_user="ubuntu",
        transport=TransportConfig(
            kind="tunnel",
            ssh_targets=("login",),
            remote_host="127.0.0.1",
            remote_port=1,
        ),
        route_host_key_sha256=login.pin,
        host_key_sha256=container_pin,
        client_key=client_key,
        job_transport="mux",
        interactive_auth=True,
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(options={"ntasks-per-node": 1}),
            srun=SlurmStageConfig(),
        ),
        bundle=BundleConfig(source="computemcp-container", deploy_dir=deploy_dir),
    )


def _config(target: TargetConfig) -> GatewayConfig:
    clients = {
        "agent": ClientConfig(
            client_id="agent",
            token_sha256=hash_token("agent-token"),
            targets=("frontier",),
        ),
        "other": ClientConfig(
            client_id="other",
            token_sha256=hash_token("other-token"),
            targets=("frontier",),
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
        targets={"frontier": target},
        clients=clients,
    )


def _seed(gw: Gateway, label, endpoint, *, kind="private", owner="agent"):
    record = jobs.JobRecord(
        job_id=jobs.new_job_id(),
        request_id=f"req-{label}",
        owner_client_id=owner,
        target="frontier",
        kind=kind,
        state=jobs.READY,
        node="cn1",
        relay_endpoint=endpoint,
        generation=1,
    )
    gw.job_store.save_record(record)
    return record


@contextlib.asynccontextmanager
async def _wired(tmp_path, monkeypatch, *, b_owner="agent", shared=True):
    """Two private jobs (A, B) plus an optional shared job (S)."""
    login = await _start_login(tmp_path)
    host_key = asyncssh.generate_private_key("ssh-ed25519")
    host_key_path = str(tmp_path / "container_host_key")
    host_key.write_private_key(host_key_path)
    container_pin = host_key.get_fingerprint("sha256")
    client_key = asyncssh.generate_private_key("ssh-ed25519")
    client_key_path = str(tmp_path / "client_key")
    client_key.write_private_key(client_key_path)

    labels = ["A", "B"] + (["S"] if shared else [])
    containers = {}
    for label in labels:
        files = {
            f"/{label}.txt": label.encode(),
            "/shared.txt": b"shared" if label == "S" else label.encode(),
        }
        server, state, root = await _start_container(
            tmp_path, host_key_path, label, files
        )
        containers[label] = SimpleNamespace(server=server, state=state, root=root)

    _route_alias(monkeypatch, login)
    target = _target(login, container_pin, client_key_path, str(tmp_path / "cmcp"))
    gw = Gateway(_config(target), state_root=tmp_path / "state", job_poll_interval=0.05)
    gw._ensure_jobs()

    records = {
        "A": _seed(gw, "A", f"127.0.0.1:{containers['A'].server.get_port()}"),
        "B": _seed(
            gw,
            "B",
            f"127.0.0.1:{containers['B'].server.get_port()}",
            owner=b_owner,
        ),
    }
    if shared:
        records["S"] = _seed(
            gw,
            "S",
            f"127.0.0.1:{containers['S'].server.get_port()}",
            kind="shared",
        )
    await asyncio.wait_for(gw.open_target("frontier", factor="SECRET"), CONNECT_TIMEOUT)
    client = TestClient(TestServer(gw.create_app()))
    await client.start_server()
    try:
        yield SimpleNamespace(
            gw=gw,
            client=client,
            login=login,
            containers=containers,
            records=records,
            target=target,
        )
    finally:
        with contextlib.suppress(Exception):
            await client.close()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(gw.stop(), 10)
        for container in containers.values():
            container.server.close()
            with contextlib.suppress(Exception):
                await asyncio.wait_for(container.server.wait_closed(), 5)
        with contextlib.suppress(Exception):
            await login.close()


def _auth(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


# ---------------------------------------------------------------------------
# One outer channel, two jobs, concurrent exec + transfer
# ---------------------------------------------------------------------------
async def test_two_jobs_concurrent_exec_and_transfer_single_channel(
    tmp_path, monkeypatch
):
    async with _wired(tmp_path, monkeypatch) as h:
        a, b = h.records["A"].job_id, h.records["B"].job_id
        exec_a, exec_b, upload_a, read_b = await asyncio.gather(
            h.client.post(
                "/v1/exec",
                headers=_auth("agent-token"),
                json={"target": "frontier", "job_id": a, "command": "who"},
            ),
            h.client.post(
                "/v1/exec",
                headers=_auth("agent-token"),
                json={"target": "frontier", "job_id": b, "command": "who"},
            ),
            h.client.put(
                "/v1/files/upload",
                headers=_auth("agent-token"),
                params={"target": "frontier", "job_id": a, "path": "/up.txt"},
                data=b"payload-a",
            ),
            h.client.get(
                "/v1/files/read",
                headers=_auth("agent-token"),
                params={"target": "frontier", "job_id": b, "path": "/B.txt"},
            ),
        )
        assert exec_a.status == 200, await exec_a.text()
        assert exec_b.status == 200, await exec_b.text()
        body_a = await exec_a.json()
        body_b = await exec_b.json()
        assert body_a["stdout"] == "A:who\n"
        assert body_b["stdout"] == "B:who\n"
        assert upload_a.status == 200, await upload_a.text()
        assert (await upload_a.json())["written"] == len(b"payload-a")
        assert read_b.status == 200, await read_b.text()
        assert (await read_b.json())["content"] == "B"

        # Each job's endpoint saw only its own traffic.
        assert h.containers["A"].root.joinpath("up.txt").read_bytes() == b"payload-a"
        assert h.containers["B"].state["commands"] == ["who"]
        assert h.containers["A"].state["commands"] == ["who"]

        # Exactly one authenticated outer channel; no extra sessions or forwards.
        assert h.login.state["auths"] == 1
        assert h.login.state["connections"] == 1
        assert h.login.state["max_channels"] == 1
        assert h.login.state["mux_execs"] == 1
        assert h.login.state["bundle_checks"] == 1
        assert h.login.state.get("unexpected_commands", 0) == 0
        # Every OPEN named the relay of its own job; nothing was looked up in
        # a file on the login node.
        opened = dict(h.login.state["opened"])
        for label in ("A", "B"):
            assert opened[h.records[label].job_id] == h.records[label].relay_endpoint
        assert h.login.state.get("forwarded_channels", 0) == 0
        assert h.login.state.get("refused_channels", 0) == 0


async def test_job_connection_reloads_record_after_lazy_route_open(
    tmp_path, monkeypatch
):
    """A lazy route open may reattach the job on a new generation/endpoint."""
    async with _wired(tmp_path, monkeypatch) as h:
        a = h.records["A"].job_id
        endpoint_b = h.records["B"].relay_endpoint
        original = h.gw._job_route_tunnel
        published = False

        async def lazy_open_then_reattach(target_name):
            nonlocal published
            tunnel = await original(target_name)
            if not published:
                published = True
                current = h.gw.job_store.load_record(a)
                current.generation += 1
                current.relay_endpoint = endpoint_b
                h.gw.job_store.save_record(current)
            return tunnel

        monkeypatch.setattr(h.gw, "_job_route_tunnel", lazy_open_then_reattach)
        resp = await h.client.post(
            "/v1/exec",
            headers=_auth("agent-token"),
            json={"target": "frontier", "job_id": a, "command": "uname"},
        )
        assert resp.status == 200, await resp.text()
        assert (await resp.json())["stdout"] == "B:uname\n"
        assert (a, 2) in h.gw.backend.known_jobs()
        assert (a, 1) not in h.gw.backend.known_jobs()
        assert dict(h.login.state["opened"])[a] == endpoint_b


async def test_exec_uses_job_connection_not_target_cache(tmp_path, monkeypatch):
    async with _wired(tmp_path, monkeypatch) as h:
        a = h.records["A"].job_id
        resp = await h.client.post(
            "/v1/exec",
            headers=_auth("agent-token"),
            json={"target": "frontier", "job_id": a, "command": "uname"},
        )
        assert resp.status == 200, await resp.text()
        # The job-keyed cache is used; the legacy target-keyed cache stays empty.
        assert h.gw.backend.known_targets() == []
        assert (a, 1) in h.gw.backend.known_jobs()
        assert h.containers["A"].state["commands"] == ["uname"]
        assert h.containers["B"].state["commands"] == []


# ---------------------------------------------------------------------------
# Stopping B closes only B; A's transfer and PTY survive
# ---------------------------------------------------------------------------
async def test_job_stop_is_isolated_between_jobs(tmp_path, monkeypatch):
    async with _wired(tmp_path, monkeypatch) as h:
        a, b = h.records["A"].job_id, h.records["B"].job_id
        sess_a = await h.client.post(
            "/v1/sessions",
            headers=_auth("agent-token"),
            json={"target": "frontier", "job_id": a},
        )
        sess_b = await h.client.post(
            "/v1/sessions",
            headers=_auth("agent-token"),
            json={"target": "frontier", "job_id": b},
        )
        assert sess_a.status == 200, await sess_a.text()
        assert sess_b.status == 200, await sess_b.text()
        sid_a = (await sess_a.json())["session_id"]
        sid_b = (await sess_b.json())["session_id"]

        # Touch both jobs' file state so close_job has something to retire.
        for job_id in (a, b):
            resp = await h.client.get(
                "/v1/files/stat",
                headers=_auth("agent-token"),
                params={"target": "frontier", "job_id": job_id, "path": "/shared.txt"},
            )
            assert resp.status == 200, await resp.text()
        assert set(h.gw.files._states) == {a, b}

        conn_a = await h.gw.backend.job_connection(
            h.target, a, "127.0.0.1", h.containers["A"].server.get_port(),
            generation=1, transport=h.gw.runtimes["frontier"].tunnel.mux,
        )

        stopped = await h.client.post(
            f"/v1/jobs/{b}/cancel", headers=_auth("agent-token")
        )
        assert stopped.status == 200, await stopped.text()

        # B's PTY, file state and cached connection are gone.
        assert sid_b not in h.gw.sessions._sessions
        assert b not in h.gw.files._states
        assert (b, 1) not in h.gw.backend.known_jobs()

        # A's PTY, file state, cached connection and file access are untouched.
        assert sid_a in h.gw.sessions._sessions
        assert a in h.gw.files._states
        assert conn_a.is_closed() is False
        read_a = await h.client.get(
            "/v1/files/read",
            headers=_auth("agent-token"),
            params={"target": "frontier", "job_id": a, "path": "/A.txt"},
        )
        assert read_a.status == 200, await read_a.text()
        assert (await read_a.json())["content"] == "A"

        # Stopping A now closes the remaining session.
        await h.client.post(f"/v1/jobs/{a}/cancel", headers=_auth("agent-token"))
        assert sid_a not in h.gw.sessions._sessions


# ---------------------------------------------------------------------------
# Session job_id checks: never silently ignore a mismatched or legacy job_id
# ---------------------------------------------------------------------------
async def test_session_job_id_is_checked_and_filters(tmp_path, monkeypatch):
    async with _wired(tmp_path, monkeypatch) as h:
        a, b = h.records["A"].job_id, h.records["B"].job_id
        responses = []
        for job_id in (a, b):
            responses.append(
                await h.client.post(
                    "/v1/sessions",
                    headers=_auth("agent-token"),
                    json={"target": "frontier", "job_id": job_id},
                )
            )
        assert [r.status for r in responses] == [200, 200]
        sid_a = (await responses[0].json())["session_id"]
        sid_b = (await responses[1].json())["session_id"]

        # A mismatched session job_id is rejected before touching the PTY.
        wrong = await h.client.post(
            f"/v1/sessions/{sid_a}/write",
            headers=_auth("agent-token"),
            json={"data": "x", "job_id": b},
        )
        assert wrong.status == 400
        assert "does not match this session's job" in await wrong.text()
        good = await h.client.post(
            f"/v1/sessions/{sid_a}/write",
            headers=_auth("agent-token"),
            json={"data": "x", "job_id": a},
        )
        assert good.status == 200, await good.text()
        for resp in (
            await h.client.post(
                f"/v1/sessions/{sid_a}/read",
                headers=_auth("agent-token"),
                json={"job_id": b},
            ),
            await h.client.post(
                f"/v1/sessions/{sid_a}/resize",
                headers=_auth("agent-token"),
                json={"columns": 80, "rows": 24, "job_id": b},
            ),
            await h.client.get(
                f"/v1/sessions/{sid_a}",
                headers=_auth("agent-token"),
                params={"job_id": b},
            ),
            await h.client.delete(
                f"/v1/sessions/{sid_a}",
                headers=_auth("agent-token"),
                params={"job_id": b},
            ),
        ):
            assert resp.status == 400, await resp.text()
            assert "does not match this session's job" in await resp.text()

        # Listing with job_id filters to sessions bound to that job.
        listed_a = await h.client.get(
            "/v1/sessions",
            headers=_auth("agent-token"),
            params={"target": "frontier", "job_id": a},
        )
        assert listed_a.status == 200, await listed_a.text()
        assert [s["session_id"] for s in (await listed_a.json())["sessions"]] == [sid_a]
        listed_b = await h.client.get(
            "/v1/sessions",
            headers=_auth("agent-token"),
            params={"target": "frontier", "job_id": b},
        )
        assert [s["session_id"] for s in (await listed_b.json())["sessions"]] == [sid_b]

        deleted = await h.client.delete(
            f"/v1/sessions/{sid_a}",
            headers=_auth("agent-token"),
            params={"job_id": a},
        )
        assert deleted.status == 200, await deleted.text()


# ---------------------------------------------------------------------------
# File route authorization: foreign and unknown ids are identical
# ---------------------------------------------------------------------------
async def test_file_routes_reject_foreign_and_unknown_identically(
    tmp_path, monkeypatch
):
    async with _wired(tmp_path, monkeypatch, b_owner="other") as h:
        foreign = h.records["B"].job_id
        unknown = "job-" + "0" * 32
        responses = []
        for job_id in (foreign, unknown):
            responses.append(
                await h.client.get(
                    "/v1/files/stat",
                    headers=_auth("agent-token"),
                    params={
                        "target": "frontier",
                        "job_id": job_id,
                        "path": "/shared.txt",
                    },
                )
            )
        assert [r.status for r in responses] == [404, 404]
        texts = [await r.text() for r in responses]
        assert texts[0] == texts[1] == JOB_ACCESS_DENIED_MESSAGE
        # No resolver/network work happened for either rejected id.
        assert h.gw.files._states == {}
        assert h.gw.backend.known_jobs() == []


async def test_omitted_job_id_selects_shared_only(tmp_path, monkeypatch):
    async with _wired(tmp_path, monkeypatch) as h:
        # A and S both have /shared.txt with different contents.
        resp = await h.client.get(
            "/v1/files/read",
            headers=_auth("agent-token"),
            params={"target": "frontier", "path": "/shared.txt"},
        )
        assert resp.status == 200, await resp.text()
        assert (await resp.json())["content"] == "shared"
        # The shared job's connection was used, not a private job's.
        assert (h.records["S"].job_id, 1) in h.gw.backend.known_jobs()
        assert (h.records["A"].job_id, 1) not in h.gw.backend.known_jobs()


# ---------------------------------------------------------------------------
# Direct Docker target keeps the legacy path and never builds job services
# ---------------------------------------------------------------------------
async def test_docker_legacy_path_is_unchanged(tmp_path, monkeypatch):
    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(
            kind="direct", remote_host="127.0.0.1", remote_port=9
        ),
        host_key_sha256=FINGERPRINT,
    )
    cfg = GatewayConfig(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets={"hal": target},
        clients={
            "admin": ClientConfig(
                client_id="admin",
                token_sha256=hash_token("admin-token"),
                allow_all=True,
                admin=True,
            )
        },
    )
    gw = Gateway(cfg)
    assert gw.jobs is None

    class _Result:
        exit_status = 0
        stdout = b"legacy\n"
        stderr = b""

    async def fake_run(conn, command, cwd=None, timeout=None, env=None, stdin=None):
        return _Result()

    async def fake_provider(name):
        return gw.config.targets[name], object()

    class FakeSFTP:
        def __init__(self):
            self.calls = []

        def exit(self):
            pass

        async def chmod(self, path, mode):
            self.calls.append((path, mode))

    holder = {}

    class FakeSftpCtx:
        def __init__(self, conn):
            self._sftp = FakeSFTP()
            holder["sftp"] = self._sftp

        async def __aenter__(self):
            return self._sftp

        async def __aexit__(self, *exc):
            return False

    monkeypatch.setattr(gw.backend, "run", fake_run)
    monkeypatch.setattr(gw, "_connection_provider", fake_provider)
    monkeypatch.setattr(gw.backend, "sftp_client", lambda conn: FakeSftpCtx(conn))

    client = TestClient(TestServer(gw.create_app()))
    await client.start_server()
    try:
        resp = await client.post(
            "/v1/exec",
            headers=_auth("admin-token"),
            json={"target": "hal", "command": "hostname"},
        )
        assert resp.status == 200, await resp.text()
        assert (await resp.json())["stdout"] == "legacy\n"

        # A legacy target has no jobs: an explicit job_id must fail instead of
        # silently running against the target container.
        job_id = "job-" + "0" * 32
        for resp in (
            await client.post(
                "/v1/exec",
                headers=_auth("admin-token"),
                json={"target": "hal", "command": "x", "job_id": job_id},
            ),
            await client.get(
                "/v1/files/stat",
                headers=_auth("admin-token"),
                params={"target": "hal", "path": "/work/x.sh", "job_id": job_id},
            ),
            await client.post(
                "/v1/files/chmod",
                headers=_auth("admin-token"),
                params={"target": "hal"},
                json={"path": "/work/x.sh", "mode": "755", "job_id": job_id},
            ),
            await client.post(
                "/v1/sessions",
                headers=_auth("admin-token"),
                json={"target": "hal", "job_id": job_id},
            ),
            await client.get(
                "/v1/sessions",
                headers=_auth("admin-token"),
                params={"target": "hal", "job_id": job_id},
            ),
        ):
            assert resp.status == 400, await resp.text()
            assert "'job_id' is only valid on a Slurm job target" in await resp.text()

        resp = await client.post(
            "/v1/files/chmod",
            headers=_auth("admin-token"),
            params={"target": "hal"},
            json={"path": "/work/x.sh", "mode": "755"},
        )
        assert resp.status == 200, await resp.text()
        assert holder["sftp"].calls == [("/work/x.sh", 0o755)]
        # The job-scoped file service was never touched.
        assert gw.files.job_count() == 0
        assert gw.jobs is None
    finally:
        await client.close()


# ---------------------------------------------------------------------------
# Managed Slurm lifecycle (submit -> settings -> attach -> exec/PTY/files
# -> detach -> cancel -> restart/reattach) with the real typed helper
# ---------------------------------------------------------------------------
import json  # noqa: E402
import shutil  # noqa: E402
import sys  # noqa: E402

from compute_mcp.bundle import SlurmOpsTransport  # noqa: E402
from compute_mcp.config import parse_config  # noqa: E402


def _managed_bundle_with_stub(tmp_path: Path, container_port: int):
    source = (
        Path(__import__("compute_mcp").__file__).resolve().parent
        / "bundles"
        / "computemcp-slurm"
    )
    dest = tmp_path / "managed-bundle"
    shutil.copytree(source, dest)
    log = str(tmp_path / "provision.log")
    stub = dest / "computemcp-provision.sh"
    stub.write_text(
        """#!/usr/bin/env bash
set -euo pipefail
ACTION="${1:-}"; JOB_ID="${2:-}"
LOG=__LOG__
{
  printf 'ACTION %s\\n' "$ACTION"
  printf 'JOB_ID %s\\n' "$JOB_ID"
  env | LC_ALL=C sort
  printf -- '--\\n'
} >> "$LOG"
if [ "$ACTION" = prepare ]; then
  STATE="${COMPUTEMCP_STATE_DIR:?}"; SYSTEM="${COMPUTEMCP_SYSTEM:?}"
  mkdir -p "$STATE"; chmod 700 "$STATE"
  SETTINGS="$STATE/srun-$SYSTEM.settings"
  {
    printf '# computeMCP per-job settings for job %s (slurm none)\\n' "$JOB_ID"
    printf 'export COMPUTEMCP_SYSTEM=%q\\n' "$SYSTEM"
    printf 'export COMPUTEMCP_STORAGE_ROOT=%q\\n' "${COMPUTEMCP_STORAGE_ROOT:?}"
    printf 'export COMPUTEMCP_JOB_ID=%q\\n' "$JOB_ID"
    printf 'export COMPUTEMCP_STATE_DIR=%q\\n' "$STATE"
    printf 'export COMPUTEMCP_JOB_KIND=%q\\n' "${COMPUTEMCP_JOB_KIND:?}"
    printf 'export COMPUTEMCP_ROOT_MODE=%q\\n' "${COMPUTEMCP_ROOT_MODE:?}"
    printf 'export COMPUTEMCP_CONTAINER_RUNTIME=%q\\n' "${COMPUTEMCP_CONTAINER_RUNTIME:?}"
  } > "$SETTINGS.tmp"
  chmod 600 "$SETTINGS.tmp"
  mv -- "$SETTINGS.tmp" "$SETTINGS"
elif [ "$ACTION" = attach ]; then
  STATE="${COMPUTEMCP_STATE_DIR:?}"
  printf '127.0.0.1\\n' > "$STATE/ready"
  printf '%s\\n' __PORT__ > "$STATE/container.port"
  printf 'ENDPOINT 127.0.0.1:__PORT__\\n'
elif [ "$ACTION" = detach ]; then
  :
fi
exit 0
""".replace("__LOG__", repr(log)).replace("__PORT__", str(int(container_port))),
        encoding="utf-8",
    )
    stub.chmod(0o755)
    return dest


def _managed_tools(tmp_path: Path):
    tools = tmp_path / "managed-tools"
    tools.mkdir()
    log = tools / "tools.log"
    real = tools / "real-submits.log"
    state_path = tools / "state.json"
    state_path.write_text(json.dumps({"squeue_state": "RUNNING"}), encoding="utf-8")
    user = __import__("pwd").getpwuid(os.getuid()).pw_name
    source = f"""#!{sys.executable}
import base64
import json
import os
import sys

LOG = {str(log)!r}
REAL = {str(real)!r}
STATE = {str(state_path)!r}
USER = {user!r}
TOOL = os.path.basename(sys.argv[0])
ARGV = sys.argv[1:]
STDIN = sys.stdin.buffer.read()
try:
    state = json.load(open(STATE, encoding="utf-8"))
except Exception:
    state = {{"squeue_state": "RUNNING"}}
with open(LOG, "a", encoding="utf-8") as fh:
    fh.write(json.dumps({{
        "tool": TOOL,
        "argv": ARGV,
        "stdin": base64.b64encode(STDIN).decode("ascii"),
        "env": dict(os.environ),
        "cwd": os.getcwd(),
        "squeue_state": state.get("squeue_state"),
    }}, sort_keys=True) + "\\n")
if TOOL == "sbatch":
    if "--test-only" in ARGV:
        sys.stdout.write("sbatch: Job validation passed (test-only)\\n")
        sys.stdout.flush()
        raise SystemExit(0)
    with open(REAL, "a", encoding="utf-8") as fh:
        fh.write(json.dumps({{"argv": ARGV, "stdin": base64.b64encode(STDIN).decode("ascii")}}) + "\\n")
    sys.stdout.write("9001;testcluster\\n")
    sys.stdout.flush()
    raise SystemExit(0)
if TOOL == "squeue":
    current = state.get("squeue_state", "RUNNING")
    binding = "%i\x1f%T\x1f%P\x1f%j\x1f%u" in " ".join(ARGV)
    if current != "NONE":
        job_name = state.get("job_name")
        partition = state.get("partition", "gpu-debug")
        if not job_name:
            try:
                lines = open(REAL, encoding="utf-8").read().splitlines()
                sub = json.loads(lines[-1])["argv"] if lines else []
            except Exception:
                sub = []
            for arg in sub:
                if arg.startswith("--job-name="):
                    job_name = arg.split("=", 1)[1]
        if binding:
            if job_name:
                sys.stdout.write(
                    "9001\x1f%s\x1f%s\x1f%s\x1f%s\\n"
                    % (current, partition, job_name, USER)
                )
        else:
            sys.stdout.write(
                "9001\x1f%s\x1fgpu-debug\x1f%s\x1f%s\x1f24\x1f1\x1f0:01\x1fNone\x1f127.0.0.1\x1f2026-01-01T00:00:00\x1f\\n"
                % (current, job_name or "computemcp-job-1", USER)
            )
    sys.stdout.flush()
    raise SystemExit(0)
if TOOL == "scancel":
    raise SystemExit(0)
if TOOL == "sacct":
    current = state.get("squeue_state", "RUNNING")
    if current == "NONE":
        raise SystemExit(1)
    job_name = state.get("job_name")
    if not job_name:
        try:
            lines = open(REAL, encoding="utf-8").read().splitlines()
            sub = json.loads(lines[-1])["argv"] if lines else []
        except Exception:
            sub = []
        for arg in sub:
            if arg.startswith("--job-name="):
                job_name = arg.split("=", 1)[1]
    import datetime
    now = datetime.datetime.now(datetime.timezone.utc)
    stamp = lambda delta: (
        now - datetime.timedelta(seconds=delta)
    ).strftime("%Y-%m-%dT%H:%M:%SZ")
    sys.stdout.write(
        "9001|%s|gpu-debug|proj|%s|%s|testcluster|%s|%s|%s\\n"
        % (
            current,
            USER,
            job_name or "computemcp-job-1",
            stamp(5),
            stamp(4),
            stamp(0),
        )
    )
    sys.stdout.flush()
    raise SystemExit(0)
raise SystemExit(2)
"""
    for tool in ("sbatch", "squeue", "scancel", "sacct"):
        path = tools / tool
        path.write_text(source, encoding="utf-8")
        path.chmod(0o755)
    return tools, log, real, state_path


def _read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    return [
        json.loads(line)
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]


async def _local_helper_runner(
    connection,
    helper_argv,
    *,
    stdin=b"",
    timeout=15.0,
    env=None,
    max_output_bytes=262144,
):
    process = await asyncio.create_subprocess_exec(
        *[str(item) for item in helper_argv],
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=dict(env or {}),
    )
    try:
        stdout, stderr = await asyncio.wait_for(
            process.communicate(bytes(stdin)), timeout=float(timeout)
        )
    except asyncio.TimeoutError:
        process.kill()
        await process.wait()
        raise
    return SimpleNamespace(
        exit_status=process.returncode, stdout=stdout, stderr=stderr
    )


class _ManagedTunnel:
    def __init__(self, deploy_dir: str):
        self.connection = object()
        self.route = "rosi"
        self.local_port = None
        self.provisioned_endpoint = None
        self.mux = None
        self.deploy_dir = deploy_dir
        self._alive = True

    def is_alive(self):
        return self._alive

    async def stop(self, *, close_connection=True):
        self._alive = False


class _ManagedRouteOpener:
    def __init__(self, deploy_dir: str):
        self.deploy_dir = deploy_dir
        self.opened = 0

    async def __call__(self, target, route, factor):
        self.opened += 1
        return _ManagedTunnel(self.deploy_dir)


def _write_managed_manifest(cfg, *, target="rosi", queue="short",
                           environment="development", principal="A",
                           kind="private"):
    """Write the immutable <image-dir>/manifest.json a real deploy would have."""
    from compute_mcp.bundle import (
        deployment_manifest_payload,
        environment_deployment_layout,
        environment_settings_for_plan,
    )
    from compute_mcp.slurm_policy import PlanInput, resolve_effective_plan

    target_cfg = cfg.targets[target]
    plan = resolve_effective_plan(
        cfg.policy_snapshot,
        PlanInput(
            principal=principal,
            target=target,
            queue=queue,
            environment=environment,
            kind=kind,
            request_id="manifest-fixture",
        ),
        mode="submit" if kind == "private" else "shared_create",
    )
    settings = environment_settings_for_plan(
        target_cfg, plan, principal=principal, kind=kind
    )
    profile = target_cfg.slurm_policy.queues[queue]
    recipe = profile.environments[environment]
    layout = environment_deployment_layout(
        target_cfg,
        queue,
        environment,
        recipe=recipe,
        principal=principal,
        kind=kind,
    )
    assert layout.image_dir == settings["COMPUTEMCP_IMAGE_DIR"]
    Path(layout.image_dir).mkdir(parents=True, exist_ok=True)
    if settings["COMPUTEMCP_ROOT_MODE"] == "fakeroot":
        Path(layout.sandbox_template).mkdir(parents=True, exist_ok=True)
    payload = deployment_manifest_payload(
        layout,
        recipe_build_revision=settings["COMPUTEMCP_RECIPE_BUILD_REVISION"],
        root_mode=settings["COMPUTEMCP_ROOT_MODE"],
        container_user=settings["COMPUTEMCP_SSH_USER"],
        runtime=settings["COMPUTEMCP_CONTAINER_RUNTIME"],
        image=settings["COMPUTEMCP_IMAGE"],
        gpus=settings["COMPUTEMCP_GPU_VENDORS"],
        build_location=settings["COMPUTEMCP_BUILD_LOCATION"],
        architecture=settings["COMPUTEMCP_ARCHITECTURE"],
        clean_image=settings["COMPUTEMCP_CLEAN_IMAGE"],
        image_digest=settings["COMPUTEMCP_IMAGE_DIGEST"],
        build_manifest_version=2,
        build_setup_digest=settings["COMPUTEMCP_BUILD_SETUP_DIGEST"],
        build_helper_revision=settings["COMPUTEMCP_BUILD_HELPER_REVISION"],
        build_revision=settings["COMPUTEMCP_BUILD_REVISION"],
    )
    Path(layout.manifest_path).write_text(
        json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )


async def _managed_gateway_env(
    tmp_path,
    monkeypatch,
    *,
    raw=None,
    bundle_dir: Path,
    tools_dir: Path,
    state_root: Path | None = None,
    container_pin: str,
    client_key_path: Path,
):
    from test_gateway_multijob import managed_raw

    data = raw if raw is not None else managed_raw()
    target = data["targets"]["rosi"]
    target["transport"] = "tunnel"
    target["ssh_targets"] = ["rosi"]
    target["user"] = __import__("pwd").getpwuid(os.getuid()).pw_name
    target["client_key"] = str(client_key_path)
    target["host_key_sha256"] = container_pin
    target["cluster_id"] = "testcluster"
    target["host_key_algorithms"] = ["ssh-ed25519"]
    for queue_table in target["queues"].values():
        for env_table in (queue_table.get("environments") or {}).values():
            if "host_key_sha256" in env_table:
                env_table["host_key_sha256"] = container_pin
    target["container"] = {
        "runtime": "apptainer",
        "storage-root": str(tmp_path / "store"),
        "image": "docker://ubuntu:24.04",
        "host-home": str(tmp_path / "home"),
    }
    target["bundle"] = {
        "source": "computemcp-container",
        "deploy-dir": str(bundle_dir),
    }
    target["job_transport"] = "direct"
    cfg = parse_config(data)
    _write_managed_manifest(cfg)
    transport = SlurmOpsTransport(
        cfg.targets["rosi"],
        helper_runner=_local_helper_runner,
        deploy_dir=str(bundle_dir),
        tools_dir=str(tools_dir),
        timeout=30.0,
    )
    gw = Gateway(
        cfg,
        state_root=state_root or (tmp_path / "state"),
        slurm_transport=transport,
        job_poll_interval=3600.0,
        job_poll_steady_interval=3600.0,
    )
    opener = _ManagedRouteOpener(str(bundle_dir))
    gw.route_opener = opener
    await gw.open_target("rosi")
    return gw, cfg, transport


def _provision_entries(path: Path) -> list[dict]:
    entries = []
    current = None
    if not path.exists():
        return entries
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.startswith("ACTION "):
            current = {"ACTION": line.split(" ", 1)[1], "env": {}}
            entries.append(current)
        elif line == "--":
            current = None
        elif current is not None and line.startswith("JOB_ID "):
            current["JOB_ID"] = line.split(" ", 1)[1]
        elif current is not None and "=" in line:
            key, value = line.split("=", 1)
            current["env"][key] = value
    return entries


async def _managed_fixture(tmp_path, monkeypatch):
    host_key = asyncssh.generate_private_key("ssh-ed25519")
    host_key_path = str(tmp_path / "container_host_key")
    host_key.write_private_key(host_key_path)
    container_pin = host_key.get_fingerprint("sha256")
    client_key = asyncssh.generate_private_key("ssh-ed25519")
    client_key_path = tmp_path / "client_key"
    client_key.write_private_key(str(client_key_path))
    client_key_path.with_name("client_key.pub").write_text(
        client_key.export_public_key().decode(), encoding="utf-8"
    )
    container, cstate, croot = await _start_container(
        tmp_path,
        host_key_path,
        "M",
        {"/greet.txt": b"hello-managed"},
    )
    port = container.get_port()
    bundle_dir = _managed_bundle_with_stub(tmp_path, port)
    tools_dir, tool_log, real_log, state_path = _managed_tools(tmp_path)
    gw, cfg, transport = await _managed_gateway_env(
        tmp_path,
        monkeypatch,
        bundle_dir=bundle_dir,
        tools_dir=tools_dir,
        container_pin=container_pin,
        client_key_path=client_key_path,
    )
    client = TestClient(TestServer(gw.create_app()))
    await client.start_server()
    return SimpleNamespace(
        gw=gw,
        cfg=cfg,
        transport=transport,
        client=client,
        container=container,
        container_state=cstate,
        container_root=croot,
        container_pin=container_pin,
        client_key_path=client_key_path,
        bundle_dir=bundle_dir,
        tools_dir=tools_dir,
        tool_log=tool_log,
        real_log=real_log,
        state_path=state_path,
        provision_log=tmp_path / "provision.log",
        tmp_path=tmp_path,
    )


async def _close_managed_fixture(h):
    with contextlib.suppress(Exception):
        await h.client.close()
    with contextlib.suppress(Exception):
        await asyncio.wait_for(h.gw.stop(), 10)
    with contextlib.suppress(Exception):
        h.container.close()
        await asyncio.wait_for(h.container.wait_closed(), 5)


async def test_managed_lifecycle_end_to_end_direct(tmp_path, monkeypatch):
    async with contextlib.AsyncExitStack() as stack:
        h = await _managed_fixture(tmp_path, monkeypatch)
        stack.push_async_callback(_close_managed_fixture, h)
        token = {"Authorization": "Bearer tok-a"}
        # TEST_ONLY remains zero-submit through the real gateway path.
        test_resp = await h.client.post(
            "/v1/targets/rosi/sbatch-test",
            headers=token,
            json={"queue": "short"},
        )
        assert test_resp.status == 200, await test_resp.text()
        assert (await test_resp.json())["status"] == "passed"
        assert _read_jsonl(h.real_log) == []
        tools = _read_jsonl(h.tool_log)
        test_entries = [
            e for e in tools if e["tool"] == "sbatch" and "--test-only" in e["argv"]
        ]
        assert len(test_entries) == 1
        assert test_entries[0]["env"] == {
            "PATH": f"{h.tools_dir}:/usr/local/bin:/usr/bin:/bin",
            "LANG": "C",
            "LC_ALL": "C",
            "TZ": "UTC",
            "HOME": pwd.getpwuid(os.getuid()).pw_dir,
        }

        resp = await h.client.post(
            "/v1/targets/rosi/sbatch",
            headers=token,
            json={"queue": "short", "request_id": "managed-e2e"},
        )
        assert resp.status == 200, await resp.text()
        job = await resp.json()
        job_id = job["job_id"]
        record = h.gw.job_store.load_record(job_id)
        assert record.slurm_job_id == "9001"
        assert record.has_managed_binding is True
        assert record.settings_path == (
            f"{tmp_path}/store/rosi/state/jobs/{job_id}/srun-rosi.settings"
        )
        expected_name = "--job-name=" + jobs.managed_job_name(record.job_id)
        assert expected_name in record.rendered_sbatch_argv
        assert not any(
            arg.split("=", 1)[0] == "--comment"
            for arg in record.rendered_sbatch_argv
        )
        assert "--parsable" in record.rendered_sbatch_argv
        assert record.settings["COMPUTEMCP_JOB_ID"] == job_id
        assert record.settings["COMPUTEMCP_STATE_DIR"].endswith(
            f"/rosi/state/jobs/{job_id}"
        )
        # The settings file was created institutionally on the login side and
        # protected before the scheduler was invoked.
        settings_file = Path(record.settings_path)
        assert settings_file.is_file()
        assert settings_file.stat().st_mode & 0o077 == 0
        real = _read_jsonl(h.real_log)
        assert len(real) == 1
        argv = real[0]["argv"]
        assert expected_name in argv
        assert not any(arg.split("=", 1)[0] == "--comment" for arg in argv)
        assert "--partition=gpu-debug" in argv
        assert "--account=proj" in argv
        assert "--parsable" in argv
        assert "--test-only" not in argv
        script = base64.b64decode(real[0]["stdin"])
        assert (
            "export COMPUTEMCP_SRUN_SETTINGS_FILE='%s'" % record.settings_path
        ).encode() in script
        sbatch_entry = [
            e for e in _read_jsonl(h.tool_log)
            if e["tool"] == "sbatch" and "--test-only" not in e["argv"]
        ][-1]
        assert sbatch_entry["env"] == {
            "PATH": f"{h.tools_dir}:/usr/local/bin:/usr/bin:/bin",
            "LANG": "C",
            "LC_ALL": "C",
            "TZ": "UTC",
            "HOME": pwd.getpwuid(os.getuid()).pw_dir,
        }
        assert sbatch_entry["stdin"] == real[0]["stdin"]
        assert [e["ACTION"] for e in _provision_entries(h.provision_log)] == [
            "prepare"
        ]

        # Observe -> starting -> managed attach -> ready.
        await h.gw.poll_jobs_once()
        ready = h.gw.job_store.load_record(job_id)
        assert ready.state == jobs.READY, ready.state
        assert ready.charged is True
        assert ready.node == "127.0.0.1"
        assert ready.relay_endpoint == f"127.0.0.1:{h.container.get_port()}"
        assert ready.container_endpoint == f"127.0.0.1:{h.container.get_port()}"
        assert [e["ACTION"] for e in _provision_entries(h.provision_log)] == [
            "prepare",
            "attach",
        ]

        # exec goes to the container of this job.
        exec_resp = await h.client.post(
            "/v1/exec",
            headers=token,
            json={"target": "rosi", "job_id": job_id, "command": "whoami"},
        )
        assert exec_resp.status == 200, await exec_resp.text()
        assert (await exec_resp.json())["stdout"] == "M:whoami\n"

        # PTY (live session over the same job connection).
        sess = await h.client.post(
            "/v1/sessions",
            headers=token,
            json={"target": "rosi", "job_id": job_id},
        )
        assert sess.status == 200, await sess.text()
        sid = (await sess.json())["session_id"]
        write = await h.client.post(
            f"/v1/sessions/{sid}/write",
            headers=token,
            json={"data": "echo managed\n"},
        )
        assert write.status == 200, await write.text()
        read = await h.client.post(
            f"/v1/sessions/{sid}/read",
            headers=token,
            json={"wait": 0.2},
        )
        assert read.status == 200, await read.text()
        assert "echo managed" in (await read.json())["data"]
        await h.client.delete(f"/v1/sessions/{sid}", headers=token)

        # Files are scoped to the job's container.
        read_file = await h.client.get(
            "/v1/files/read",
            headers=token,
            params={
                "target": "rosi",
                "job_id": job_id,
                "path": "/greet.txt",
            },
        )
        assert read_file.status == 200, await read_file.text()
        assert (await read_file.json())["content"] == "hello-managed"
        upload = await h.client.put(
            "/v1/files/upload",
            headers=token,
            params={
                "target": "rosi",
                "job_id": job_id,
                "path": "/managed.txt",
            },
            data=b"written",
        )
        assert upload.status == 200, await upload.text()
        assert (h.container_root / "managed.txt").read_bytes() == b"written"

        # Another client cannot see or use A's private job.
        other = {"Authorization": "Bearer tok-b"}
        for response in (
            await h.client.get(f"/v1/jobs/{job_id}", headers=other),
            await h.client.post(
                "/v1/exec",
                headers=other,
                json={"target": "rosi", "job_id": job_id, "command": "id"},
            ),
            await h.client.get(
                "/v1/files/read",
                headers=other,
                params={"target": "rosi", "job_id": job_id, "path": "/greet.txt"},
            ),
        ):
            assert response.status == 404, await response.text()

        # Detach stops the relay without cancelling the scheduler job.
        detach = await h.client.post(
            f"/v1/jobs/{job_id}/detach", headers=token
        )
        assert detach.status == 200, await detach.text()
        assert [e["ACTION"] for e in _provision_entries(h.provision_log)] == [
            "prepare",
            "attach",
            "detach",
        ]
        assert _read_jsonl(h.real_log) and len(_read_jsonl(h.real_log)) == 1

        # Explicit cancel runs typed scancel and a terminal observation releases.
        cancel = await h.client.post(
            f"/v1/jobs/{job_id}/cancel", headers=token
        )
        assert cancel.status == 200, await cancel.text()
        assert (await cancel.json())["state"] == jobs.STOPPING
        scancel_entries = [
            e for e in _read_jsonl(h.tool_log) if e["tool"] == "scancel"
        ]
        assert len(scancel_entries) == 1
        assert scancel_entries[0]["argv"] == ["--clusters=testcluster", "9001"]
        h.state_path.write_text(
            json.dumps({"squeue_state": "CANCELLED"}), encoding="utf-8"
        )
        await h.gw.poll_jobs_once()
        terminal = h.gw.job_store.load_record(job_id)
        assert terminal.state == jobs.TERMINAL
        assert terminal.charged is False
        assert len(_read_jsonl(h.real_log)) == 1


async def test_managed_restart_reattaches_ready_job_via_binding(
    tmp_path, monkeypatch
):
    h = await _managed_fixture(tmp_path, monkeypatch)
    try:
        token = {"Authorization": "Bearer tok-a"}
        resp = await h.client.post(
            "/v1/targets/rosi/sbatch",
            headers=token,
            json={"queue": "short", "request_id": "managed-restart"},
        )
        assert resp.status == 200, await resp.text()
        job_id = (await resp.json())["job_id"]
        await h.gw.poll_jobs_once()
        ready = h.gw.job_store.load_record(job_id)
        assert ready.state == jobs.READY
        first_generation = ready.generation
        await h.client.close()  # app cleanup stops the gateway once
        # New gateway instance over the same state/config; container stays up.
        gw2, cfg2, transport2 = await _managed_gateway_env(
            tmp_path,
            monkeypatch,
            raw=None,
            bundle_dir=h.bundle_dir,
            tools_dir=h.tools_dir,
            state_root=tmp_path / "state",
            container_pin=h.container_pin,
            client_key_path=h.client_key_path,
        )
        client2 = TestClient(TestServer(gw2.create_app()))
        await client2.start_server()
        try:
            reopened = await gw2.open_target("rosi")
            assert reopened["state"] == "connected"
            reloaded = gw2.job_store.load_record(job_id)
            assert reloaded.state == jobs.READY
            assert reloaded.charged is True
            assert reloaded.generation > first_generation
            assert reloaded.owner_client_id == "A"
            actions = [e["ACTION"] for e in _provision_entries(h.provision_log)]
            assert actions == ["prepare", "attach", "detach", "attach"]
            assert len(_read_jsonl(h.real_log)) == 1
            exec_resp = await client2.post(
                "/v1/exec",
                headers=token,
                json={"target": "rosi", "job_id": job_id, "command": "after"},
            )
            assert exec_resp.status == 200, await exec_resp.text()
            assert (await exec_resp.json())["stdout"] == "M:after\n"
        finally:
            with contextlib.suppress(Exception):
                await client2.close()
            with contextlib.suppress(Exception):
                await gw2.stop()
    finally:
        await _close_managed_fixture(h)
