# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""End-to-end tests for the stdlib login-node multiplexer helper.

Each test spawns ``computemcp-mux.py`` as a real subprocess, hands it one end of
a Unix socketpair through ``--fd``, and talks to it with the gateway-side
:class:`compute_mcp.mux.Multiplexer`.  Fake loopback echo servers stand in for
the per-job relays.  This proves wire compatibility between the two
implementations, not just the gateway side against itself.
"""

import asyncio
import ast
import base64
import importlib.util
import json
import os
import pathlib
import shutil
import socket
import struct
import subprocess
import sys
import time
import uuid

import pytest

from compute_mcp.mux import (
    HEADER_STRUCT,
    TYPED_OPERATIONS,
    FrameType,
    Multiplexer,
    OpenError,
    StreamReset,
    UnsupportedOperation,
)

HELPER = (
    pathlib.Path(__file__).resolve().parents[1]
    / "src"
    / "compute_mcp"
    / "bundles"
    / "computemcp-slurm"
    / "computemcp-mux.py"
)
TESTS_DIR = pathlib.Path(__file__).resolve().parent
TIMEOUT = 10.0


def load_helper_module(path=HELPER):
    spec = importlib.util.spec_from_file_location(
        "computemcp_mux_helper", str(path)
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class RelayServer:
    """Tiny loopback echo server that identifies itself with a label."""

    def __init__(self, label):
        self.label = label
        self._server = None
        self.port = None
        self._writers = set()

    async def start(self):
        self._server = await asyncio.start_server(
            self._handle, "127.0.0.1", 0
        )
        self.port = self._server.sockets[0].getsockname()[1]
        return self

    async def _handle(self, reader, writer):
        self._writers.add(writer)
        try:
            writer.write(self.label)
            await writer.drain()
            while True:
                data = await reader.read(65536)
                if not data:
                    break
                writer.write(data)
                await writer.drain()
        except (OSError, asyncio.CancelledError):
            pass
        finally:
            self._writers.discard(writer)
            writer.close()

    async def stop(self):
        if self._server is not None:
            self._server.close()
            # Python 3.12 ``wait_closed`` waits for live connections, so close
            # them explicitly before waiting.
            for writer in list(self._writers):
                writer.close()
            await self._server.wait_closed()


async def spawn_helper(helper_path=HELPER, *, env=None, **mux_kwargs):
    parent, child = socket.socketpair()
    child_fd = child.fileno()
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        str(helper_path),
        "--fd",
        str(child_fd),
        pass_fds=(child_fd,),
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
        env=env,
    )
    child.close()
    parent.setblocking(False)
    reader, writer = await asyncio.open_connection(sock=parent)
    mux = Multiplexer(reader, writer, initiator=True, **mux_kwargs)
    await mux.start()
    return proc, mux


async def stop_helper(proc, mux):
    await mux.close()
    try:
        await asyncio.wait_for(proc.wait(), TIMEOUT)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()


class RawMuxPeer:
    """Minimal raw frame peer for helper protocol-error checks."""

    def __init__(self, reader, writer):
        self.reader = reader
        self.writer = writer

    async def send_frame(
        self, frame_type, stream_id, payload=b"", *, version=3
    ):
        header = HEADER_STRUCT.pack(
            version, int(frame_type), 0, stream_id, len(payload)
        )
        self.writer.write(header + payload)
        await self.writer.drain()

    async def send_version(self, *, version=3, min_version=3, capabilities=None):
        body = {
            "type": "VERSION",
            "version": version,
            "min_version": min_version,
        }
        if capabilities is not None:
            body["capabilities"] = list(capabilities)
        await self.send_frame(
            FrameType.VERSION,
            0,
            json.dumps(body, separators=(",", ":")).encode(),
            version=version,
        )

    async def recv_frame(self, timeout=TIMEOUT):
        async def _inner():
            header = await self.reader.readexactly(HEADER_STRUCT.size)
            version, frame_type, flags, stream_id, length = (
                HEADER_STRUCT.unpack(header)
            )
            payload = (
                await self.reader.readexactly(length) if length else b""
            )
            return version, FrameType(frame_type), flags, stream_id, payload

        return await asyncio.wait_for(_inner(), timeout)

    async def recv_until(
        self, frame_type, stream_id=None, timeout=TIMEOUT
    ):
        async def _inner():
            while True:
                version, kind, flags, sid, payload = await self.recv_frame(
                    timeout
                )
                if kind is frame_type and (
                    stream_id is None or sid == stream_id
                ):
                    return version, kind, flags, sid, payload

        return await asyncio.wait_for(_inner(), timeout)

    async def send_open(self, stream_id, *, kind=None, request_id=None, **extra):
        body = {"type": "OPEN", "stream_id": stream_id}
        if kind is not None:
            body["kind"] = kind
        if request_id is not None:
            body["request_id"] = request_id
        body.update(extra)
        await self.send_frame(
            FrameType.OPEN,
            0,
            json.dumps(body, separators=(",", ":")).encode(),
        )

    async def send_ping(self, version=3):
        await self.send_frame(
            FrameType.PING,
            0,
            b'{"type":"PING"}',
            version=version,
        )

    async def send_credit(self, stream_id, credit=262144, version=3):
        body = json.dumps(
            {"type": "CREDIT", "stream_id": stream_id, "credit": credit},
            separators=(",", ":"),
        ).encode()
        await self.send_frame(FrameType.CREDIT, 0, body, version=version)

    def close(self):
        self.writer.close()


async def spawn_raw_helper(helper_path=HELPER, *, env=None):
    parent, child = socket.socketpair()
    child_fd = child.fileno()
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        str(helper_path),
        "--fd",
        str(child_fd),
        pass_fds=(child_fd,),
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.PIPE,
        env=env,
    )
    child.close()
    parent.setblocking(False)
    reader, writer = await asyncio.open_connection(sock=parent)
    peer = RawMuxPeer(reader, writer)
    version, frame_type, _flags, _sid, payload = await peer.recv_frame()
    assert frame_type is FrameType.VERSION
    assert version == 3
    return proc, peer, json.loads(payload.decode("utf-8"))


def make_v2_helper_copy(tmp_path):
    text = HELPER.read_text(encoding="utf-8").replace(
        "PROTOCOL_VERSION = 3\n", "PROTOCOL_VERSION = 2\n", 1
    )
    assert "PROTOCOL_VERSION = 2\n" in text
    path = tmp_path / "computemcp-mux-v2.py"
    path.write_text(text, encoding="utf-8")
    return path


def make_stub_bundle(tmp_path, name="bundle"):
    """Copy the real mux helper next to a deterministic stub typed helper."""
    root = tmp_path / name
    root.mkdir()
    calls = root / "calls"
    calls.mkdir()
    barriers = root / "barriers"
    barriers.mkdir()
    bundle = root / "deploy"
    bundle.mkdir()
    helper = bundle / "computemcp-mux.py"
    shutil.copy2(HELPER, helper)
    stub = bundle / "computemcp-slurm-ops.py"
    stub.write_text(
        f"""#!{sys.executable}
import json
import os
import sys
import time
import uuid

ROOT = {str(root)!r}
CALLS = os.path.join(ROOT, "calls")
BARRIERS = os.path.join(ROOT, "barriers")
TESTS_DIR = {str(TESTS_DIR)!r}
raw = sys.stdin.buffer.read()
try:
    request = json.loads(raw.decode("utf-8"))
except Exception:
    request = {{}}
request_id = request.get("request_id") if isinstance(request, dict) else None
op = request.get("op") if isinstance(request, dict) else None
entry = {{
    "argv": list(sys.argv),
    "cwd": os.getcwd(),
    "env": dict(os.environ),
    "stdin": raw.decode("utf-8", "replace"),
    "pid": os.getpid(),
    "request_id": request_id,
    "op": op,
}}
name = "%d-%s.json" % (os.getpid(), uuid.uuid4().hex)
path = os.path.join(CALLS, name)
tmp = path + ".tmp"
with open(tmp, "w", encoding="utf-8") as handle:
    json.dump(entry, handle, sort_keys=True)
    handle.flush()
    os.fsync(handle.fileno())
os.replace(tmp, path)
if isinstance(request_id, str) and request_id.startswith("hang"):
    time.sleep(30)
if isinstance(request_id, str) and request_id.startswith("delay"):
    try:
        delay = float(request_id[len("delay"):].split("-", 1)[0])
    except ValueError:
        delay = 0.0
    time.sleep(delay)
if isinstance(request_id, str) and request_id.startswith("slow"):
    sys.path.insert(0, TESTS_DIR)
    from fakes.slurm_ops import Barrier

    Barrier("started", 2, root=BARRIERS, timeout=15).arrive()
    Barrier("release", 2, root=BARRIERS, timeout=15).arrive()
if isinstance(request_id, str) and request_id.startswith("oversize"):
    sys.stdout.buffer.write(b"x" * (300 * 1024))
    sys.stdout.buffer.flush()
    raise SystemExit(0)
result = {{
    "status": "ok",
    "code": "stub_ok",
    "records": [{{"op": op, "request_id": request_id}}],
    "observed_at": None,
    "parser_version": "stub-v1",
    "remote_cost": 0,
}}
sys.stdout.write(json.dumps(result, sort_keys=True, separators=(",", ":")) + "\\n")
sys.stdout.flush()
""",
        encoding="utf-8",
    )
    stub.chmod(0o755)
    return bundle, helper, root


def read_stub_calls(root):
    calls = []
    for path in sorted((root / "calls").glob("*.json")):
        calls.append(json.loads(path.read_text(encoding="utf-8")))
    return calls


def stub_payload(op, request_id, **extra):
    body = {
        "protocol_version": 1,
        "request_id": request_id,
        "op": op,
    }
    body.update(extra)
    return json.dumps(body, separators=(",", ":")).encode("utf-8")


async def wait_pid_gone(pid, timeout=3.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while loop.time() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return True
        except OSError:
            return True
        await asyncio.sleep(0.02)
    return False


def endpoint(relay):
    return "127.0.0.1:%d" % relay.port


async def read_exactly(stream, size):
    received = bytearray()
    while len(received) < size:
        chunk = await asyncio.wait_for(
            stream.read(size - len(received)), TIMEOUT
        )
        if not chunk:
            break
        received += chunk
    return bytes(received)


async def test_open_routes_to_the_right_relay_and_streams_are_isolated():
    relay_a = await RelayServer(b"A:").start()
    relay_b = await RelayServer(b"B:").start()
    proc, mux = await spawn_helper()
    try:
        stream_a = await mux.open_stream(
            "job-a", endpoint=endpoint(relay_a), timeout=TIMEOUT
        )
        assert await read_exactly(stream_a, 2) == b"A:"

        stream_b = await mux.open_stream(
            "job-b", endpoint=endpoint(relay_b), timeout=TIMEOUT
        )
        assert await read_exactly(stream_b, 2) == b"B:"

        # A write on one stream must never surface on the other.
        await stream_a.write(b"only-a")
        assert await read_exactly(stream_a, 6) == b"only-a"
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(stream_b.read(1), 0.2)

        await stream_b.write(b"only-b")
        assert await read_exactly(stream_b, 6) == b"only-b"
    finally:
        await stop_helper(proc, mux)
        await relay_a.stop()
        await relay_b.stop()


async def test_eof_propagates_through_the_helper():
    relay = await RelayServer(b"R:").start()
    proc, mux = await spawn_helper()
    try:
        stream = await mux.open_stream(
            "job-eof", endpoint=endpoint(relay), timeout=TIMEOUT
        )
        assert await read_exactly(stream, 2) == b"R:"
        await stream.write(b"ping")
        assert await read_exactly(stream, 4) == b"ping"

        await stream.close()  # half-close; the relay then closes its side
        assert await asyncio.wait_for(stream.read(16), TIMEOUT) == b""
    finally:
        await stop_helper(proc, mux)
        await relay.stop()


async def test_stream_payload_larger_than_the_mux_window_round_trips():
    """Data past the initial 256 KiB credit window must keep flowing."""
    relay = await RelayServer(b"R:").start()
    proc, mux = await spawn_helper()
    try:
        stream = await mux.open_stream(
            "job-large", endpoint=endpoint(relay), timeout=TIMEOUT
        )
        assert await read_exactly(stream, 2) == b"R:"
        payload = bytes(range(256)) * 4096  # 1 MiB
        write_task = asyncio.create_task(stream.write(payload))
        received = await read_exactly(stream, len(payload))
        await asyncio.wait_for(write_task, TIMEOUT)
        assert received == payload
        await stream.close()
        assert await asyncio.wait_for(stream.read(16), TIMEOUT) == b""
    finally:
        await stop_helper(proc, mux)
        await relay.stop()


async def test_helper_reset_targets_the_stream_not_the_control_stream():
    """A per-stream RESET must carry its stream id in the frame header."""
    module = load_helper_module()

    class Writer:
        def __init__(self):
            self.data = bytearray()

        def write(self, data):
            self.data.extend(data)

        async def drain(self):
            return None

    writer = Writer()
    helper = module.Helper(None, writer)
    await helper.send_reset(7, "stream failed")
    raw = bytes(writer.data)
    version, frame_type, flags, stream_id, length = module.HEADER.unpack(
        raw[: module.HEADER_SIZE]
    )
    assert frame_type == module.RESET
    assert stream_id == 7
    assert flags == 0
    assert length == len(raw) - module.HEADER_SIZE
    assert json.loads(raw[module.HEADER_SIZE :].decode("utf-8"))["reason"] == (
        "stream failed"
    )
    assert version == module.PROTOCOL_VERSION


async def test_open_without_endpoint_returns_open_error():
    proc, mux = await spawn_helper()
    try:
        with pytest.raises(OpenError) as excinfo:
            await mux.open_stream("missing-job", timeout=TIMEOUT)
        assert str(excinfo.value) == "invalid_request"
        # The helper and connection survive a rejected OPEN.
        live = await RelayServer(b"L:").start()
        stream = await mux.open_stream(
            "job-live", endpoint=endpoint(live), timeout=TIMEOUT
        )
        assert await read_exactly(stream, 2) == b"L:"
        await live.stop()
    finally:
        await stop_helper(proc, mux)


@pytest.mark.parametrize(
    "bad",
    ["192.0.2.1:22", "example.org:22", "127.0.0.1", "127.0.0.1:0", "127.0.0.1:x"],
)
async def test_open_refuses_an_endpoint_that_is_not_a_loopback_port(bad):
    """The helper dials loopback relays only, whatever the gateway sends."""
    proc, mux = await spawn_helper()
    try:
        with pytest.raises(OpenError):
            await mux.open_stream("job-bad", endpoint=bad, timeout=TIMEOUT)
    finally:
        await stop_helper(proc, mux)


async def test_open_reports_a_relay_that_does_not_answer():
    relay = await RelayServer(b"X:").start()
    port = relay.port
    await relay.stop()
    proc, mux = await spawn_helper()
    try:
        with pytest.raises(OpenError):
            await mux.open_stream(
                "job-gone", endpoint="127.0.0.1:%d" % port, timeout=TIMEOUT
            )
    finally:
        await stop_helper(proc, mux)


async def test_helper_exits_without_deadlock_when_the_gateway_closes():
    relay = await RelayServer(b"D:").start()
    proc, mux = await spawn_helper()
    stream = await mux.open_stream(
        "job-deadlock", endpoint=endpoint(relay), timeout=TIMEOUT
    )
    assert await read_exactly(stream, 2) == b"D:"

    await mux.close()
    try:
        assert await asyncio.wait_for(proc.wait(), TIMEOUT) is not None
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
        await relay.stop()


def test_version_and_help_paths():
    version = subprocess.run(
        [sys.executable, str(HELPER), "--version"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert version.returncode == 0
    assert "protocol 3" in version.stdout
    assert "min 3" in version.stdout

    helped = subprocess.run(
        [sys.executable, str(HELPER), "--help"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert helped.returncode == 0
    assert "--registry" not in helped.stdout


def test_registry_option_is_gone(tmp_path):
    """No argument names a gateway-side path, so a separate host works."""
    result = subprocess.run(
        [sys.executable, str(HELPER), "--registry", str(tmp_path / "r.json")],
        capture_output=True,
        text=True,
        timeout=30,
    )
    # The option is gone: a gateway that still passes it is too old for this
    # helper, and says so through argparse rather than a missing file.
    assert result.returncode == 2
    assert "unrecognized arguments: --registry" in result.stderr


def test_old_python_check_errors_cleanly(monkeypatch, capsys):
    module = load_helper_module()
    monkeypatch.setattr(module, "MIN_PYTHON", (99, 0))
    with pytest.raises(SystemExit) as excinfo:
        module.check_python((3, 8, 0))
    assert excinfo.value.code == 2
    err = capsys.readouterr().err
    assert "Python >=" in err
    assert "99.0" in err


async def test_v2_peer_handshake_is_rejected_by_current_helper():
    """The current helper advertises minimum 3 and rejects a protocol-2 peer."""
    proc, peer, version_body = await spawn_raw_helper(HELPER)
    try:
        assert version_body["version"] == 3
        assert version_body["min_version"] == 3
        await peer.send_version(version=2, min_version=2)
        await asyncio.wait_for(proc.wait(), TIMEOUT)
        assert proc.returncode != 0
    finally:
        peer.close()
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


# ---------------------------------------------------------------------------
# Protocol 3: typed operations on the existing single channel
# ---------------------------------------------------------------------------


async def test_v3_typed_operations_dispatch_to_fixed_sibling_helper_with_clean_env(
    tmp_path,
):
    bundle, helper, root = make_stub_bundle(tmp_path, "typed-dispatch")
    evil = tmp_path / "evil"
    evil.mkdir()
    env = {
        "PATH": "/tmp/evil:/usr/bin:/bin",
        "LANG": "fr_FR.UTF-8",
        "LC_ALL": "fr_FR.UTF-8",
        "SLURM_CONF": "/tmp/evil",
        "SBATCH_OPTIONS": "--wrap=evil",
        "PYTHONPATH": str(evil),
        "HOME": str(tmp_path),
    }
    proc, mux = await spawn_helper(helper, env=env)
    try:
        assert mux.negotiated_version == 3
        assert mux.negotiated_capabilities == TYPED_OPERATIONS
        expected_ops = [
            "INSPECT",
            "TEST_ONLY",
            "SUBMIT",
            "OBSERVE",
            "CANCEL",
            "ATTACH",
            "DETACH",
            "DATA_PROBE",
            "DATA_ACTIVATE",
            "DATA_CREATE_SOURCE",
        ]
        for op in expected_ops:
            rid = "req-" + op.lower()
            raw = await mux.typed_request(
                op, rid, stub_payload(op, rid), timeout=TIMEOUT
            )
            result = json.loads(raw.decode("utf-8"))
            assert result["status"] == "ok"
            assert result["code"] == "stub_ok"
            assert result["records"][0] == {"op": op, "request_id": rid}
        calls = read_stub_calls(root)
        assert len(calls) == len(expected_ops)
        by_id = {call["request_id"]: call for call in calls}
        assert set(by_id) == {"req-" + op.lower() for op in expected_ops}
        fixed_script = str(bundle / "computemcp-slurm-ops.py")
        for call in calls:
            assert call["argv"] == [fixed_script]
            assert pathlib.Path(call["cwd"]).resolve() == bundle.resolve()
            assert call["env"] == {
                "PATH": "/usr/local/bin:/usr/bin:/bin",
                "LANG": "C",
                "LC_ALL": "C",
            }
            request = json.loads(call["stdin"])
            assert request["op"] == call["op"]
            assert request["request_id"] == call["request_id"]
        assert mux.stats.protocol_errors == 0
        await mux.ping(TIMEOUT)
    finally:
        await stop_helper(proc, mux)


async def test_typed_helper_forwards_only_validated_tools_dir(tmp_path):
    bundle, helper, root = make_stub_bundle(tmp_path, "typed-tools")
    tools = tmp_path / "tools"
    tools.mkdir()
    env = dict(os.environ)
    env["COMPUTEMCP_SLURM_TOOLS_DIR"] = str(tools)
    env["SLURM_CONF"] = "/tmp/evil"
    proc, mux = await spawn_helper(helper, env=env)
    try:
        raw = await mux.typed_request(
            "INSPECT",
            "req-tools",
            stub_payload("INSPECT", "req-tools"),
            timeout=TIMEOUT,
        )
        assert json.loads(raw)["status"] == "ok"
        calls = read_stub_calls(root)
        assert len(calls) == 1
        assert calls[0]["env"] == {
            "PATH": "/usr/local/bin:/usr/bin:/bin",
            "LANG": "C",
            "LC_ALL": "C",
            "COMPUTEMCP_SLURM_TOOLS_DIR": str(tools),
        }
    finally:
        await stop_helper(proc, mux)

    site = tmp_path / "site-bin"
    site.mkdir()
    env = dict(os.environ)
    env["COMPUTEMCP_SLURM_TOOLS_DIR"] = str(tools)
    env["COMPUTEMCP_SLURM_PATH"] = str(site)
    env["COMPUTEMCP_SLURM_CONF"] = "/etc/slurm/site-slurm.conf"
    env["SLURM_CONF"] = "/tmp/evil"
    proc, mux = await spawn_helper(helper, env=env)
    try:
        raw = await mux.typed_request(
            "INSPECT",
            "req-tools-extra",
            stub_payload("INSPECT", "req-tools-extra"),
            timeout=TIMEOUT,
        )
        assert json.loads(raw)["status"] == "ok"
        calls = read_stub_calls(root)
        assert len(calls) == 2
        assert calls[-1]["env"] == {
            "PATH": "/usr/local/bin:/usr/bin:/bin",
            "LANG": "C",
            "LC_ALL": "C",
            "COMPUTEMCP_SLURM_TOOLS_DIR": str(tools),
            "COMPUTEMCP_SLURM_PATH": str(site),
            "COMPUTEMCP_SLURM_CONF": "/etc/slurm/site-slurm.conf",
        }
    finally:
        await stop_helper(proc, mux)

    bad_env = dict(os.environ)
    bad_env["COMPUTEMCP_SLURM_TOOLS_DIR"] = "relative/path"
    proc, mux = await spawn_helper(helper, env=bad_env)
    try:
        raw = await mux.typed_request(
            "INSPECT",
            "req-bad-tools",
            stub_payload("INSPECT", "req-bad-tools"),
            timeout=TIMEOUT,
        )
        result = json.loads(raw)
        assert result["status"] == "unavailable"
        assert result["code"] == "operator_action_required"
        assert len(read_stub_calls(root)) == 2
        await mux.ping(TIMEOUT)
    finally:
        await stop_helper(proc, mux)

    for mode in (0o775, 0o777):
        insecure = tmp_path / ("insecure-tools-%o" % mode)
        insecure.mkdir()
        insecure.chmod(mode)
        bad_env = dict(os.environ)
        bad_env["COMPUTEMCP_SLURM_TOOLS_DIR"] = str(insecure)
        proc, mux = await spawn_helper(helper, env=bad_env)
        try:
            raw = await mux.typed_request(
                "INSPECT",
                "req-insecure-tools-%o" % mode,
                stub_payload("INSPECT", "req-insecure-tools-%o" % mode),
                timeout=TIMEOUT,
            )
            result = json.loads(raw)
            assert result["status"] == "unavailable"
            assert result["code"] == "operator_action_required"
            assert len(read_stub_calls(root)) == 2
            await mux.ping(TIMEOUT)
        finally:
            await stop_helper(proc, mux)

    missing_env = dict(os.environ)
    missing_env["COMPUTEMCP_SLURM_TOOLS_DIR"] = str(tmp_path / "missing-tools")
    proc, mux = await spawn_helper(helper, env=missing_env)
    try:
        raw = await mux.typed_request(
            "INSPECT",
            "req-missing-tools",
            stub_payload("INSPECT", "req-missing-tools"),
            timeout=TIMEOUT,
        )
        result = json.loads(raw)
        assert result["status"] == "unavailable"
        assert result["code"] == "operator_action_required"
        assert len(read_stub_calls(root)) == 2
        await mux.ping(TIMEOUT)
    finally:
        await stop_helper(proc, mux)

    for mode in (0o775, 0o777):
        insecure = tmp_path / ("insecure-site-%o" % mode)
        insecure.mkdir()
        insecure.chmod(mode)
        bad_env = dict(os.environ)
        bad_env["COMPUTEMCP_SLURM_TOOLS_DIR"] = str(tools)
        bad_env["COMPUTEMCP_SLURM_PATH"] = str(insecure)
        proc, mux = await spawn_helper(helper, env=bad_env)
        try:
            raw = await mux.typed_request(
                "INSPECT",
                "req-insecure-site-%o" % mode,
                stub_payload("INSPECT", "req-insecure-site-%o" % mode),
                timeout=TIMEOUT,
            )
            result = json.loads(raw)
            assert result["status"] == "unavailable"
            assert result["code"] == "operator_action_required"
            assert len(read_stub_calls(root)) == 2
            await mux.ping(TIMEOUT)
        finally:
            await stop_helper(proc, mux)

    missing_site_env = dict(os.environ)
    missing_site_env["COMPUTEMCP_SLURM_TOOLS_DIR"] = str(tools)
    missing_site_env["COMPUTEMCP_SLURM_PATH"] = str(
        tmp_path / "missing-site"
    )
    proc, mux = await spawn_helper(helper, env=missing_site_env)
    try:
        raw = await mux.typed_request(
            "INSPECT",
            "req-missing-site",
            stub_payload("INSPECT", "req-missing-site"),
            timeout=TIMEOUT,
        )
        result = json.loads(raw)
        assert result["status"] == "unavailable"
        assert result["code"] == "operator_action_required"
        assert len(read_stub_calls(root)) == 2
        await mux.ping(TIMEOUT)
    finally:
        await stop_helper(proc, mux)


async def test_v3_raw_open_errors_are_isolated_and_keep_link(tmp_path):
    bundle, helper, root = make_stub_bundle(tmp_path, "raw-open")
    proc, peer, version_body = await spawn_raw_helper(helper)
    try:
        assert version_body["version"] == 3
        assert version_body["min_version"] == 3
        assert version_body["capabilities"] == sorted(TYPED_OPERATIONS)
        await peer.send_version(
            version=3, min_version=3, capabilities=["INSPECT"]
        )
        await peer.send_ping()
        await peer.recv_until(FrameType.PONG)

        await peer.send_open(3, kind="EXEC", request_id="r-exec")
        err = await peer.recv_until(FrameType.OPEN_ERR)
        assert json.loads(err[4])["error"] == "unsupported_operation"

        await peer.send_open(5, kind="TEST_ONLY", request_id="r-test")
        err = await peer.recv_until(FrameType.OPEN_ERR)
        assert json.loads(err[4])["error"] == "unsupported_capability"

        await peer.send_open(7, kind="INSPECT")
        err = await peer.recv_until(FrameType.OPEN_ERR)
        assert json.loads(err[4])["error"] == "invalid_request"

        await peer.send_open(
            9,
            kind="INSPECT",
            request_id="r-endpoint",
            endpoint="127.0.0.1:1",
        )
        err = await peer.recv_until(FrameType.OPEN_ERR)
        assert json.loads(err[4])["error"] == "invalid_request"

        await peer.send_open(11, kind="INSPECT", request_id="r-ok")
        ok = await peer.recv_until(FrameType.OPEN_OK)
        assert json.loads(ok[4])["stream_id"] == 11
        await peer.send_credit(11)
        await peer.send_open(11, kind="INSPECT", request_id="r-dup")
        err = await peer.recv_until(FrameType.OPEN_ERR)
        assert json.loads(err[4])["error"] == "stream already open"

        request = stub_payload("INSPECT", "r-ok")
        await peer.send_frame(FrameType.DATA, 11, request[:7], version=3)
        await peer.send_frame(FrameType.DATA, 11, request[7:], version=3)
        await peer.send_frame(FrameType.EOF, 11, version=3)
        response = bytearray()
        async def _collect():
            while True:
                _version, kind, _flags, sid, payload = await peer.recv_frame()
                if sid != 11:
                    continue
                if kind is FrameType.DATA:
                    response.extend(payload)
                elif kind is FrameType.EOF:
                    return
        await asyncio.wait_for(_collect(), TIMEOUT)
        result = json.loads(response.decode("utf-8"))
        assert result["status"] == "ok"
        assert result["records"][0] == {"op": "INSPECT", "request_id": "r-ok"}
        assert len(read_stub_calls(root)) == 1

        await peer.send_ping()
        await peer.recv_until(FrameType.PONG)
    finally:
        peer.close()
        try:
            await asyncio.wait_for(proc.wait(), TIMEOUT)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()


async def test_raw_peer_requires_explicit_kind_and_handles_relay_and_typed():
    relay = await RelayServer(b"V3L:").start()
    proc, peer, _version_body = await spawn_raw_helper(HELPER)
    try:
        await peer.send_version(version=3, min_version=3)
        await peer.send_ping()
        await peer.recv_until(FrameType.PONG)

        missing_kind = json.dumps(
            {
                "type": "OPEN",
                "stream_id": 5,
                "job_id": "no-kind",
                "endpoint": endpoint(relay),
            },
            separators=(",", ":"),
        ).encode()
        await peer.send_frame(FrameType.OPEN, 0, missing_kind)
        err = await peer.recv_until(FrameType.OPEN_ERR)
        assert json.loads(err[4])["error"] == "unsupported_operation"

        legacy_kind = json.dumps(
            {
                "type": "OPEN",
                "stream_id": 6,
                "kind": "legacy",
                "job_id": "legacy-kind",
                "endpoint": endpoint(relay),
            },
            separators=(",", ":"),
        ).encode()
        await peer.send_frame(FrameType.OPEN, 0, legacy_kind)
        err = await peer.recv_until(FrameType.OPEN_ERR)
        assert json.loads(err[4])["error"] == "unsupported_operation"

        open_body = json.dumps(
            {
                "type": "OPEN",
                "stream_id": 7,
                "kind": "relay",
                "job_id": "relay-v3",
                "endpoint": endpoint(relay),
            },
            separators=(",", ":"),
        ).encode()
        await peer.send_frame(FrameType.OPEN, 0, open_body)
        ok = await peer.recv_until(FrameType.OPEN_OK)
        assert ok[0] == 3
        await peer.recv_until(FrameType.CREDIT, 0)
        await peer.send_credit(7)
        banner = await peer.recv_until(FrameType.DATA, 7)
        assert banner[4].startswith(b"V3L:")
        await peer.send_frame(FrameType.DATA, 7, b"echo")
        echoed = await peer.recv_until(FrameType.DATA, 7)
        assert echoed[4] == b"echo"
        await peer.send_frame(FrameType.RESET, 7, b"{}")
    finally:
        peer.close()
        try:
            await asyncio.wait_for(proc.wait(), TIMEOUT)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
        await relay.stop()


async def test_raw_peer_reports_reset_instead_of_eof_when_relay_aborts():
    async def _abort(reader, writer):
        sock = writer.get_extra_info("socket")
        if sock is not None:
            sock.setsockopt(
                socket.SOL_SOCKET,
                socket.SO_LINGER,
                struct.pack("ii", 1, 0),
            )
        writer.close()

    server = await asyncio.start_server(_abort, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    proc, peer, _version_body = await spawn_raw_helper(HELPER)
    try:
        await peer.send_version(version=3, min_version=3)
        await peer.send_ping()
        await peer.recv_until(FrameType.PONG)
        await peer.send_open(
            13,
            kind="relay",
            job_id="reset-relay",
            endpoint="127.0.0.1:%d" % port,
        )
        await peer.recv_until(FrameType.OPEN_OK)
        await peer.recv_until(FrameType.CREDIT, 0)
        await peer.send_credit(13, version=3)
        while True:
            frame = await peer.recv_frame()
            if frame[3] == 13 and frame[1] in (
                FrameType.EOF,
                FrameType.RESET,
            ):
                break
        assert frame[1] is FrameType.RESET
        assert "relay read failed" in json.loads(frame[4])["reason"]
    finally:
        peer.close()
        try:
            await asyncio.wait_for(proc.wait(), TIMEOUT)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
        server.close()
        await server.wait_closed()


async def test_raw_peer_oversize_data_frame_closes_stream_for_reopen(tmp_path):
    bundle, helper, root = make_stub_bundle(tmp_path, "oversize-data")
    relay = await RelayServer(b"OVR:").start()
    proc, peer, _version_body = await spawn_raw_helper(helper)
    try:
        await peer.send_version(
            version=3, min_version=3, capabilities=["INSPECT"]
        )
        await peer.send_ping()
        await peer.recv_until(FrameType.PONG)
        oversize = b"x" * (65536 + 1)

        await peer.send_open(21, kind="INSPECT", request_id="oversize-typed")
        await peer.recv_until(FrameType.OPEN_OK)
        await peer.recv_until(FrameType.CREDIT, 0)
        await peer.send_frame(FrameType.DATA, 21, oversize, version=3)
        reset = await peer.recv_until(FrameType.RESET, 21)
        assert "oversize DATA frame" in json.loads(reset[4])["reason"]
        await peer.send_open(
            21, kind="INSPECT", request_id="reopen-typed"
        )
        ok = await peer.recv_until(FrameType.OPEN_OK)
        assert json.loads(ok[4])["stream_id"] == 21
        await peer.send_frame(FrameType.RESET, 21, b"{}", version=3)

        await peer.send_open(
            23,
            kind="relay",
            job_id="oversize-relay",
            endpoint=endpoint(relay),
        )
        await peer.recv_until(FrameType.OPEN_OK)
        await peer.recv_until(FrameType.CREDIT, 0)
        await peer.send_frame(FrameType.DATA, 23, oversize, version=3)
        reset = await peer.recv_until(FrameType.RESET, 23)
        assert "oversize DATA frame" in json.loads(reset[4])["reason"]
        await peer.send_open(
            23,
            kind="relay",
            job_id="reopen-relay",
            endpoint=endpoint(relay),
        )
        ok = await peer.recv_until(FrameType.OPEN_OK)
        assert json.loads(ok[4])["stream_id"] == 23
        assert read_stub_calls(root) == []
    finally:
        peer.close()
        try:
            await asyncio.wait_for(proc.wait(), TIMEOUT)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
        await relay.stop()


async def test_helper_bad_version_unknown_frame_and_bad_caps_fail_closed(tmp_path):
    bundle, helper, root = make_stub_bundle(tmp_path, "bad-proto")
    # Bad VERSION range fails the handshake without dispatching anything.
    proc, peer, _body = await spawn_raw_helper(helper)
    try:
        await peer.send_version(version=4, min_version=4)
        returncode = await asyncio.wait_for(proc.wait(), TIMEOUT)
        assert returncode != 0
    finally:
        peer.close()
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
    assert read_stub_calls(root) == []

    # Invalid VERSION capabilities is a fatal handshake error.
    proc, peer, _body = await spawn_raw_helper(helper)
    try:
        await peer.send_frame(
            FrameType.VERSION,
            0,
            b'{"type":"VERSION","version":3,"min_version":2,"capabilities":"bad"}',
            version=3,
        )
        returncode = await asyncio.wait_for(proc.wait(), TIMEOUT)
        assert returncode != 0
    finally:
        peer.close()
        if proc.returncode is None:
            proc.kill()
            await proc.wait()

    # Unknown frame types after handshake are fatal, never dispatched.
    proc, peer, _body = await spawn_raw_helper(helper)
    try:
        await peer.send_version(
            version=3, min_version=3, capabilities=sorted(TYPED_OPERATIONS)
        )
        await peer.send_ping()
        await peer.recv_until(FrameType.PONG)
        await peer.send_frame(0x7F, 0, b"{}", version=3)
        returncode = await asyncio.wait_for(proc.wait(), TIMEOUT)
        assert returncode != 0
    finally:
        peer.close()
        if proc.returncode is None:
            proc.kill()
            await proc.wait()
    assert read_stub_calls(root) == []


async def test_raw_peer_rejects_nonzero_control_header_stream_id():
    # OPEN and CREDIT must carry stream id 0 in the header even if the body
    # names a stream. Nonzero header ids fail the link instead of dispatching.
    for frame_type, payload in (
        (
            FrameType.OPEN,
            b'{"type":"OPEN","stream_id":5,"kind":"INSPECT","request_id":"r"}',
        ),
        (
            FrameType.CREDIT,
            b'{"type":"CREDIT","stream_id":5,"credit":1024}',
        ),
        (
            FrameType.PING,
            b'{"type":"PING"}',
        ),
        (
            FrameType.PONG,
            b'{"type":"PONG"}',
        ),
    ):
        proc, peer, _body = await spawn_raw_helper(HELPER)
        try:
            await peer.send_version(
                version=3, min_version=3, capabilities=sorted(TYPED_OPERATIONS)
            )
            await peer.send_ping()
            await peer.recv_until(FrameType.PONG)
            await peer.send_frame(frame_type, 5, payload, version=3)
            returncode = await asyncio.wait_for(proc.wait(), TIMEOUT)
            assert returncode != 0
        finally:
            peer.close()
            if proc.returncode is None:
                proc.kill()
                await proc.wait()

    # Valid frames with header stream id 0 continue to work.
    relay = await RelayServer(b"V3C:").start()
    proc, peer, _body = await spawn_raw_helper(HELPER)
    try:
        await peer.send_version(
            version=3, min_version=3, capabilities=sorted(TYPED_OPERATIONS)
        )
        await peer.send_open(5, kind="relay", job_id="job", endpoint=endpoint(relay))
        ok = await peer.recv_until(FrameType.OPEN_OK)
        assert json.loads(ok[4])["stream_id"] == 5
        await peer.recv_until(FrameType.CREDIT, 0)
        await peer.send_credit(5)
        await peer.send_ping()
        await peer.recv_until(FrameType.PONG)
        await peer.send_frame(FrameType.PONG, 0, b'{"type":"PONG"}', version=3)
        await peer.send_ping()
        await peer.recv_until(FrameType.PONG)
        await peer.send_frame(FrameType.RESET, 5, b"{}", version=3)
    finally:
        peer.close()
        try:
            await asyncio.wait_for(proc.wait(), TIMEOUT)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
        await relay.stop()


async def test_typed_op_mismatch_and_oversize_request_fail_closed(tmp_path):
    bundle, helper, root = make_stub_bundle(tmp_path, "guard")
    proc, mux = await spawn_helper(helper)
    try:
        raw = await mux.typed_request(
            "TEST_ONLY",
            "req-mismatch",
            stub_payload("SUBMIT", "req-mismatch"),
            timeout=TIMEOUT,
        )
        result = json.loads(raw)
        assert result["status"] == "unsupported"
        assert result["code"] == "unsupported_operation"
        raw = await mux.typed_request(
            "SUBMIT",
            "req-mismatch-2",
            stub_payload("TEST_ONLY", "req-mismatch-2"),
            timeout=TIMEOUT,
        )
        result = json.loads(raw)
        assert result["status"] == "unsupported"
        assert result["code"] == "unsupported_operation"
        assert read_stub_calls(root) == []

        with pytest.raises(StreamReset):
            await mux.typed_request(
                "INSPECT", "req-big", b"x" * 70000, timeout=TIMEOUT
            )
        await mux.ping(TIMEOUT)
        good = await mux.typed_request(
            "INSPECT",
            "req-good",
            stub_payload("INSPECT", "req-good"),
            timeout=TIMEOUT,
        )
        assert json.loads(good)["status"] == "ok"
        assert [c["request_id"] for c in read_stub_calls(root)] == ["req-good"]
    finally:
        await stop_helper(proc, mux)


async def test_typed_cancel_kills_only_target_child_and_other_streams_continue(
    tmp_path,
):
    from fakes.slurm_ops import Barrier

    bundle, helper, root = make_stub_bundle(tmp_path, "cancel")
    barrier_root = root / "barriers"
    proc, mux = await spawn_helper(helper)
    try:
        slow_task = asyncio.create_task(
            mux.typed_request(
                "TEST_ONLY",
                "slow-1",
                stub_payload("TEST_ONLY", "slow-1"),
                timeout=10.0,
            )
        )
        started = Barrier("started", 2, root=barrier_root, timeout=15)
        await asyncio.wait_for(asyncio.to_thread(started.arrive), 10)
        slow_calls = [
            call
            for call in read_stub_calls(root)
            if call["request_id"] == "slow-1"
        ]
        assert len(slow_calls) == 1
        slow_pid = slow_calls[0]["pid"]

        fast = await mux.typed_request(
            "OBSERVE",
            "fast-1",
            stub_payload("OBSERVE", "fast-1"),
            timeout=5.0,
        )
        assert json.loads(fast)["status"] == "ok"
        assert not slow_task.done()

        slow_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await slow_task
        assert await wait_pid_gone(slow_pid)
        await mux.ping(TIMEOUT)

        fast2 = await mux.typed_request(
            "INSPECT",
            "fast-2",
            stub_payload("INSPECT", "fast-2"),
            timeout=TIMEOUT,
        )
        assert json.loads(fast2)["status"] == "ok"
        request_ids = [call["request_id"] for call in read_stub_calls(root)]
        assert sorted(request_ids) == ["fast-1", "fast-2", "slow-1"]
    finally:
        await stop_helper(proc, mux)


async def test_typed_timeout_and_response_oversize_fail_closed_isolated(tmp_path):
    bundle, helper, root = make_stub_bundle(tmp_path, "oversize")
    proc, mux = await spawn_helper(helper)
    try:
        raw = await mux.typed_request(
            "INSPECT",
            "oversize-1",
            stub_payload("INSPECT", "oversize-1"),
            timeout=TIMEOUT,
        )
        result = json.loads(raw)
        assert result["status"] == "truncated"
        assert result["code"] == "output_truncated"
        over_calls = read_stub_calls(root)
        assert len(over_calls) == 1
        assert await wait_pid_gone(over_calls[0]["pid"])
        await mux.ping(TIMEOUT)
        good = await mux.typed_request(
            "INSPECT",
            "after-oversize",
            stub_payload("INSPECT", "after-oversize"),
            timeout=TIMEOUT,
        )
        assert json.loads(good)["status"] == "ok"
    finally:
        await stop_helper(proc, mux)

    # The helper's own wall-clock deadline is enforced in-process with a short
    # bound; the child is killed and the link stays usable.
    bundle2, helper2, root2 = make_stub_bundle(tmp_path, "timeout")
    module = load_helper_module(helper2)
    module.TYPED_DEFAULT_TIMEOUT = 0.2
    module.TYPED_LIFECYCLE_DEFAULT_TIMEOUT = 0.2
    module.TYPED_TIMEOUT_GRACE = 0.1
    module.TYPED_KILL_GRACE = 0.5
    left, right = socket.socketpair()
    left.setblocking(False)
    right.setblocking(False)
    helper_reader, helper_writer = await asyncio.open_connection(sock=left)
    gw_reader, gw_writer = await asyncio.open_connection(sock=right)
    helper_obj = module.Helper(helper_reader, helper_writer)
    run_task = asyncio.create_task(helper_obj.run())
    mux = Multiplexer(gw_reader, gw_writer, initiator=True)
    await mux.start()
    try:
        raw = await mux.typed_request(
            "OBSERVE",
            "hang-1",
            stub_payload("OBSERVE", "hang-1"),
            timeout=5.0,
        )
        result = json.loads(raw)
        assert result["status"] == "timeout"
        assert result["code"] == "timeout"
        calls = read_stub_calls(root2)
        assert len(calls) == 1 and calls[0]["request_id"] == "hang-1"
        assert await wait_pid_gone(calls[0]["pid"])
        await mux.ping(TIMEOUT)
        good = await mux.typed_request(
            "INSPECT",
            "after-timeout",
            stub_payload("INSPECT", "after-timeout"),
            timeout=TIMEOUT,
        )
        assert json.loads(good)["status"] == "ok"

        # Missing or invalid timeout_s on managed lifecycle operations falls
        # back to the bounded lifecycle default, still kills the child and
        # returns a protocol-valid timeout result.
        for op, rid, extra in (
            ("SUBMIT", "hang-submit-missing", {}),
            ("DETACH", "hang-detach-invalid", {"timeout_s": 0}),
        ):
            raw = await mux.typed_request(
                op,
                rid,
                stub_payload(op, rid, **extra),
                timeout=5.0,
            )
            result = json.loads(raw)
            assert result["status"] == "timeout", (op, result)
            assert result["code"] == "timeout"
            timed_calls = [
                call
                for call in read_stub_calls(root2)
                if call["request_id"] == rid
            ]
            assert len(timed_calls) == 1
            assert await wait_pid_gone(timed_calls[0]["pid"])
            await mux.ping(TIMEOUT)
    finally:
        await mux.close()
        try:
            await asyncio.wait_for(run_task, 2.0)
        except asyncio.TimeoutError:
            run_task.cancel()
            await asyncio.gather(run_task, return_exceptions=True)
        await helper_obj.close()


async def test_typed_request_honors_timeout_s_beyond_15s_for_all_ops(tmp_path):
    """SUBMIT/ATTACH/DETACH/INSPECT with a >15 s stub are not cut at 15 s."""
    bundle, helper, root = make_stub_bundle(tmp_path, "long-timeout")
    proc, mux = await spawn_helper(helper)
    try:
        requests = [
            ("SUBMIT", "delay17-submit", 900),
            ("ATTACH", "delay17-attach", 900),
            ("DETACH", "delay17-detach", 900),
            ("INSPECT", "delay17-inspect", 120),
        ]
        started = time.monotonic()
        raw_results = await asyncio.gather(
            *[
                mux.typed_request(
                    op,
                    request_id,
                    stub_payload(op, request_id, timeout_s=timeout_s),
                    timeout=40.0,
                )
                for op, request_id, timeout_s in requests
            ]
        )
        elapsed = time.monotonic() - started
        assert elapsed >= 16.5
        for raw, (op, request_id, _timeout_s) in zip(raw_results, requests):
            result = json.loads(raw)
            assert result["status"] == "ok", (op, result)
            assert result["code"] == "stub_ok"
            assert result["records"][0] == {
                "op": op,
                "request_id": request_id,
            }
        calls = read_stub_calls(root)
        assert sorted(call["request_id"] for call in calls) == sorted(
            request_id for _op, request_id, _timeout_s in requests
        )
        for call in calls:
            assert await wait_pid_gone(call["pid"])
        await mux.ping(TIMEOUT)
        assert mux.stats.protocol_errors == 0
    finally:
        await stop_helper(proc, mux)


_ABSENT_TIMEOUT = object()


@pytest.mark.parametrize(
    "op,timeout_s,expected",
    [
        # Valid integer timeout_s is honored for every typed operation.
        ("SUBMIT", 17, 22.0),
        ("ATTACH", 900, 905.0),
        ("DETACH", 1, 6.0),
        ("INSPECT", 10, 15.0),
        ("INSPECT", 120, 125.0),
        ("INSPECT", 7200, 7205.0),
        ("TEST_ONLY", 17, 22.0),
        ("OBSERVE", 30, 35.0),
        ("CANCEL", 30, 35.0),
        ("SUBMIT", 7200, 7205.0),
        # Missing/invalid timeout uses the helper's per-operation default.
        ("SUBMIT", _ABSENT_TIMEOUT, 905.0),
        ("ATTACH", _ABSENT_TIMEOUT, 905.0),
        ("DETACH", _ABSENT_TIMEOUT, 905.0),
        ("SUBMIT", None, 905.0),
        ("ATTACH", 0, 905.0),
        ("DETACH", -1, 905.0),
        ("SUBMIT", True, 905.0),
        ("SUBMIT", 17.0, 905.0),
        ("SUBMIT", "17", 905.0),
        ("SUBMIT", 7201, 905.0),
        ("INSPECT", _ABSENT_TIMEOUT, 15.0),
        ("INSPECT", None, 15.0),
        ("INSPECT", 0, 15.0),
        ("INSPECT", 7201, 15.0),
        ("INSPECT", True, 15.0),
        ("TEST_ONLY", _ABSENT_TIMEOUT, 15.0),
        ("TEST_ONLY", None, 15.0),
        ("TEST_ONLY", "17", 15.0),
        ("OBSERVE", _ABSENT_TIMEOUT, 905.0),
        ("OBSERVE", None, 905.0),
        ("OBSERVE", 0, 905.0),
        ("OBSERVE", 7201, 905.0),
        ("CANCEL", _ABSENT_TIMEOUT, 905.0),
        ("CANCEL", True, 905.0),
        ("CANCEL", 0, 905.0),
    ],
)
def test_request_timeout_per_operation_defaults_and_bounds(op, timeout_s, expected):
    module = load_helper_module()
    body = {"protocol_version": 1, "request_id": "rid", "op": op}
    if timeout_s is not _ABSENT_TIMEOUT:
        body["timeout_s"] = timeout_s
    payload = json.dumps(body, separators=(",", ":")).encode("utf-8")
    assert module._request_timeout(payload) == expected


def test_request_timeout_malformed_payload_uses_transport_default():
    module = load_helper_module()
    assert module._request_timeout(b"not json") == module.TYPED_DEFAULT_TIMEOUT
    assert module._request_timeout(b"[]") == module.TYPED_DEFAULT_TIMEOUT
    for op in ([], {}):
        payload = json.dumps({"op": op}, separators=(",", ":")).encode()
        assert module._request_timeout(payload) == module.TYPED_DEFAULT_TIMEOUT


def test_bundled_mux_helper_is_python38_v3_and_in_bundle():
    ast.parse(
        HELPER.read_text(encoding="utf-8"),
        filename=HELPER.name,
        feature_version=(3, 8),
    )
    module = load_helper_module()
    assert module.PROTOCOL_VERSION == 3
    assert module.MIN_PROTOCOL_VERSION == 3
    assert module.TYPED_OPERATIONS == TYPED_OPERATIONS
    from compute_mcp.bundle import load_bundle, load_bundle_manifest

    contents = load_bundle("computemcp-container")
    files = dict(contents.files)
    assert files["computemcp-mux.py"].decode("utf-8") == HELPER.read_text(
        encoding="utf-8"
    )
    assert "computemcp-mux.py" in load_bundle_manifest(
        "computemcp-container"
    ).files


async def test_typed_helper_rejects_symlinked_and_unsafe_path_ancestors(tmp_path):
    bundle, helper, root = make_stub_bundle(tmp_path, "typed-paths")
    real_site = tmp_path / "real-site"
    real_site.mkdir()

    async def expect_unavailable(env_extra, request_id):
        env = dict(os.environ)
        env.update(env_extra)
        proc, mux = await spawn_helper(helper, env=env)
        try:
            raw = await mux.typed_request(
                "INSPECT",
                request_id,
                stub_payload("INSPECT", request_id),
                timeout=TIMEOUT,
            )
            result = json.loads(raw)
            assert result["status"] == "unavailable", result
            assert result["code"] == "operator_action_required"
        finally:
            await stop_helper(proc, mux)

    # Normal tmp tree below the root-owned sticky /tmp ancestor works.
    env = dict(os.environ)
    env["COMPUTEMCP_SLURM_TOOLS_DIR"] = str(real_site)
    proc, mux = await spawn_helper(helper, env=env)
    try:
        raw = await mux.typed_request(
            "INSPECT",
            "req-normal",
            stub_payload("INSPECT", "req-normal"),
            timeout=TIMEOUT,
        )
        assert json.loads(raw)["status"] == "ok"
    finally:
        await stop_helper(proc, mux)

    link_site = tmp_path / "link-site"
    link_site.symlink_to(real_site, target_is_directory=True)
    await expect_unavailable(
        {"COMPUTEMCP_SLURM_PATH": str(link_site)}, "req-link-final"
    )
    real_parent = tmp_path / "real-parent"
    real_parent.mkdir()
    (real_parent / "site").mkdir()
    link_parent = tmp_path / "link-parent"
    link_parent.symlink_to(real_parent, target_is_directory=True)
    await expect_unavailable(
        {"COMPUTEMCP_SLURM_PATH": str(link_parent / "site")},
        "req-link-ancestor",
    )
    unsafe_parent = tmp_path / "unsafe-parent"
    unsafe_parent.mkdir()
    unsafe_child = unsafe_parent / "site"
    unsafe_child.mkdir()
    unsafe_child.chmod(0o755)
    unsafe_parent.chmod(0o777)
    try:
        await expect_unavailable(
            {"COMPUTEMCP_SLURM_PATH": str(unsafe_child)},
            "req-unsafe-ancestor",
        )
    finally:
        unsafe_parent.chmod(0o700)
    await expect_unavailable(
        {"COMPUTEMCP_SLURM_TOOLS_DIR": str(link_site)},
        "req-link-tools",
    )
