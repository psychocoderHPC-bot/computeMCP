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
import importlib.util
import json
import pathlib
import socket
import subprocess
import sys

import pytest

from compute_mcp.mux import Multiplexer, OpenError, UnsupportedOperation

HELPER = (
    pathlib.Path(__file__).resolve().parents[1]
    / "src"
    / "compute_mcp"
    / "bundles"
    / "computemcp-slurm"
    / "computemcp-mux.py"
)
TIMEOUT = 10.0


def load_helper_module():
    spec = importlib.util.spec_from_file_location(
        "computemcp_mux_helper", str(HELPER)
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


async def spawn_helper():
    parent, child = socket.socketpair()
    child_fd = child.fileno()
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        str(HELPER),
        "--fd",
        str(child_fd),
        pass_fds=(child_fd,),
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    child.close()
    parent.setblocking(False)
    reader, writer = await asyncio.open_connection(sock=parent)
    mux = Multiplexer(reader, writer, initiator=True)
    await mux.start()
    return proc, mux


async def stop_helper(proc, mux):
    await mux.close()
    try:
        await asyncio.wait_for(proc.wait(), TIMEOUT)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()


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
        assert "names no relay endpoint" in str(excinfo.value)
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
    assert "protocol 2" in version.stdout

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


async def test_v3_gateway_with_v2_helper_negotiates_legacy_only():
    """The shipped protocol-2 mux helper negotiates down to 2 on a v3 gateway.

    Legacy relay streams keep working; typed v3 operations are refused locally
    with no frame written to the old helper, so the connection cannot wedge on
    an unknown OPEN kind.
    """
    relay = await RelayServer(b"V2:").start()
    proc, mux = await spawn_helper()
    try:
        assert mux.negotiated_version == 2
        assert mux.negotiated_capabilities == frozenset()
        with pytest.raises(UnsupportedOperation) as excinfo:
            await mux.open_typed_stream("INSPECT", "req-typed")
        assert excinfo.value.code == "unsupported_protocol"
        # The refusal happened before any OPEN frame; legacy relay still works.
        stream = await mux.open_stream(
            "legacy-v2", endpoint=endpoint(relay), timeout=TIMEOUT
        )
        assert await read_exactly(stream, 3) == b"V2:"
        await stream.write(b"still-works")
        assert await read_exactly(stream, 11) == b"still-works"
    finally:
        await stop_helper(proc, mux)
        await relay.stop()


async def test_v2_gateway_with_v2_helper_negotiates_and_relays():
    """An old v2 gateway keeps the exact v2 wire behavior with the helper."""
    relay = await RelayServer(b"OLD:").start()
    parent, child = socket.socketpair()
    child_fd = child.fileno()
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        str(HELPER),
        "--fd",
        str(child_fd),
        pass_fds=(child_fd,),
        stdin=asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.DEVNULL,
        stderr=asyncio.subprocess.DEVNULL,
    )
    child.close()
    parent.setblocking(False)
    reader, writer = await asyncio.open_connection(sock=parent)
    mux = Multiplexer(
        reader, writer, initiator=True, version=2, min_version=2
    )
    try:
        assert await mux.start() == 2
        assert mux.negotiated_version == 2
        assert mux.negotiated_capabilities == frozenset()
        stream = await mux.open_stream(
            "legacy-v2-old", endpoint=endpoint(relay), timeout=TIMEOUT
        )
        assert await read_exactly(stream, 4) == b"OLD:"
        await stream.close()
        assert await asyncio.wait_for(stream.read(16), TIMEOUT) == b""
    finally:
        await stop_helper(proc, mux)
        await relay.stop()
