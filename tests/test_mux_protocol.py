# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Wire-level and behavioural tests for ``compute_mcp.mux``.

The tests use ``socket.socketpair`` so no network is involved.  A raw peer that
speaks the frame format directly proves the codec against fragmented and
coalesced input and against deliberate protocol violations; a second
``Multiplexer`` covers the normal stream and flow-control behaviour.
"""

import argparse
import asyncio
import contextlib
import importlib.util
import json
import logging
import random
import socket
import sys
from pathlib import Path

import pytest

from compute_mcp.mux import (
    MIN_PROTOCOL_VERSION,
    PROTOCOL_VERSION,
    TYPED_OPERATIONS,
    HEADER_SIZE,
    HEADER_STRUCT,
    MAX_SEND_CREDIT,
    ConnectionClosed,
    Frame,
    FrameType,
    Multiplexer,
    OpenError,
    ProtocolError,
    ResponseTooLarge,
    StreamClosed,
    StreamReset,
    UnsupportedOperation,
)

HANDSHAKE_TIMEOUT = 5.0


class RawPeer:
    """Minimal frame peer used to exercise the codec and error paths."""

    def __init__(self, reader, writer):
        self.reader = reader
        self.writer = writer

    async def send_frame(
        self,
        frame_type,
        stream_id,
        payload=b"",
        *,
        version=PROTOCOL_VERSION,
        flags=0,
        length_override=None,
    ):
        length = len(payload) if length_override is None else length_override
        header = HEADER_STRUCT.pack(
            version, int(frame_type), flags, stream_id, length
        )
        self.writer.write(header + payload)
        await self.writer.drain()

    async def send_fragmented(self, frame_type, stream_id, payload, piece=1):
        length = len(payload)
        header = HEADER_STRUCT.pack(
            PROTOCOL_VERSION, int(frame_type), 0, stream_id, length
        )
        for chunk in _pieces(header + payload, piece):
            self.writer.write(chunk)
            await self.writer.drain()

    async def send_version(
        self,
        version=PROTOCOL_VERSION,
        min_version=PROTOCOL_VERSION,
        capabilities=None,
    ):
        fields = {
            "type": "VERSION",
            "version": version,
            "min_version": min_version,
        }
        if capabilities is not None:
            fields["capabilities"] = list(capabilities)
        body = json.dumps(fields, separators=(",", ":")).encode()
        await self.send_frame(FrameType.VERSION, 0, body, version=version)

    async def recv_frame(self):
        header = await self.reader.readexactly(HEADER_SIZE)
        version, frame_type, flags, stream_id, length = HEADER_STRUCT.unpack(
            header
        )
        payload = await self.reader.readexactly(length) if length else b""
        return Frame(version, FrameType(frame_type), flags, stream_id, payload)

    async def recv_until(self, frame_type, stream_id=None, timeout=HANDSHAKE_TIMEOUT):
        async def _inner():
            while True:
                frame = await self.recv_frame()
                if frame.type is frame_type and (
                    stream_id is None or frame.stream_id == stream_id
                ):
                    return frame

        return await asyncio.wait_for(_inner(), timeout)

    def close(self):
        self.writer.close()


def _pieces(data, size):
    for start in range(0, len(data), size):
        yield data[start : start + size]


async def _socket_reader_writer(sock):
    sock.setblocking(False)
    return await asyncio.open_connection(sock=sock)


async def make_pair(**kwargs):
    left, right = socket.socketpair()
    left_reader, left_writer = await _socket_reader_writer(left)
    right_reader, right_writer = await _socket_reader_writer(right)
    mux_a = Multiplexer(left_reader, left_writer, initiator=True, **kwargs)
    mux_b = Multiplexer(right_reader, right_writer, initiator=False, **kwargs)
    await asyncio.gather(mux_a.start(), mux_b.start())
    return mux_a, mux_b


async def make_raw_pair(**kwargs):
    left, right = socket.socketpair()
    mux_reader, mux_writer = await _socket_reader_writer(left)
    peer_reader, peer_writer = await _socket_reader_writer(right)
    mux = Multiplexer(mux_reader, mux_writer, initiator=True, **kwargs)
    peer = RawPeer(peer_reader, peer_writer)
    start = asyncio.ensure_future(mux.start())
    await peer.send_version()
    version_frame = await peer.recv_frame()
    assert version_frame.type is FrameType.VERSION
    await asyncio.wait_for(start, HANDSHAKE_TIMEOUT)
    return mux, peer


async def close_all(*muxes):
    await asyncio.gather(*(mux.close() for mux in muxes), return_exceptions=True)


async def echo_accept(mux):
    while True:
        try:
            stream = await mux.accept()
        except ConnectionClosed:
            return
        asyncio.ensure_future(_echo(stream))


async def _echo(stream):
    try:
        while True:
            data = await stream.read(65536)
            if not data:
                break
            await stream.write(data)
        await stream.close()
    except (StreamReset, StreamClosed, ConnectionClosed):
        pass


class FragmentingWriter:
    """Split every write into small pieces to exercise partial frames."""

    def __init__(self, inner, rng, max_piece=7):
        self._inner = inner
        self._rng = rng
        self._max_piece = max_piece

    def write(self, data):
        offset = 0
        while offset < len(data):
            step = self._rng.randint(1, min(self._max_piece, len(data) - offset))
            self._inner.write(data[offset : offset + step])
            offset += step

    async def drain(self):
        await self._inner.drain()

    def close(self):
        self._inner.close()

    def __getattr__(self, name):
        return getattr(self._inner, name)


class FragmentingReader:
    """Expose only ``read`` with a random small limit; no ``readexactly``."""

    def __init__(self, inner, rng, max_piece=7):
        self._inner = inner
        self._rng = rng
        self._max_piece = max_piece

    readexactly = None

    async def read(self, n=-1):
        if n is not None and n >= 0:
            limit = min(n, self._rng.randint(1, self._max_piece))
        else:
            limit = self._max_piece
        return await self._inner.read(limit)

    def __getattr__(self, name):
        return getattr(self._inner, name)


async def test_fragmented_header_and_coalesced_frames():
    mux, peer = await make_raw_pair()
    try:
        open_body = json.dumps(
            {"type": "OPEN", "stream_id": 7, "kind": "relay", "job_id": "job-a", "endpoint": "127.0.0.1:1"},
            separators=(",", ":"),
        ).encode()
        # One byte per write forces the reader to reassemble a fragmented frame.
        await peer.send_fragmented(FrameType.OPEN, 0, open_body, piece=1)
        await peer.recv_until(FrameType.OPEN_OK, 0)
        await peer.recv_until(FrameType.CREDIT, 0)

        stream = await asyncio.wait_for(mux.accept(), HANDSHAKE_TIMEOUT)
        assert stream.stream_id == 7
        assert stream.job_id == "job-a"

        first = b"alpha\x00\x00binary"
        second = b"\x00\x00second\x00"
        # Both frames arrive in a single TCP write (coalesced).
        frames = (
            HEADER_STRUCT.pack(PROTOCOL_VERSION, int(FrameType.DATA), 0, 7, len(first))
            + first
            + HEADER_STRUCT.pack(PROTOCOL_VERSION, int(FrameType.DATA), 0, 7, len(second))
            + second
        )
        peer.writer.write(frames)
        await peer.writer.drain()

        assert await asyncio.wait_for(
            stream.read(len(first)), HANDSHAKE_TIMEOUT
        ) == first
        assert await asyncio.wait_for(
            stream.read(len(second)), HANDSHAKE_TIMEOUT
        ) == second
    finally:
        peer.close()
        await close_all(mux)


async def test_binary_zeros_roundtrip():
    mux_a, mux_b = await make_pair()
    server = asyncio.ensure_future(echo_accept(mux_b))
    try:
        stream = await mux_a.open_stream("job-zeros", endpoint="127.0.0.1:1")
        payload = bytes(range(256)) + b"\x00" * 300 + b"\xff\x00\xff"
        await stream.write(payload)
        assert await asyncio.wait_for(stream.read(len(payload)), HANDSHAKE_TIMEOUT) == payload
    finally:
        server.cancel()
        await close_all(mux_a, mux_b)


async def test_oversize_data_frame_resets_only_its_stream():
    mux, peer = await make_raw_pair(max_data_frame=64)
    try:
        open_body = json.dumps(
            {"type": "OPEN", "stream_id": 9, "kind": "relay", "job_id": "job-oversize", "endpoint": "127.0.0.1:1"},
            separators=(",", ":"),
        ).encode()
        await peer.send_frame(FrameType.OPEN, 0, open_body)
        await peer.recv_until(FrameType.OPEN_OK, 0)
        await peer.recv_until(FrameType.CREDIT, 0)
        await asyncio.wait_for(mux.accept(), HANDSHAKE_TIMEOUT)

        # Declared 100 bytes with a 64-byte limit: the stream is reset, but the
        # connection stays usable.
        await peer.send_frame(FrameType.DATA, 9, b"x" * 100)
        reset = await peer.recv_until(FrameType.RESET, 9)
        assert b"oversize" in reset.payload

        await peer.send_frame(
            FrameType.PING,
            0,
            json.dumps({"type": "PING"}).encode(),
        )
        pong = await peer.recv_until(FrameType.PONG, 0)
        assert json.loads(pong.payload)["type"] == "PONG"
    finally:
        peer.close()
        await close_all(mux)


async def test_unknown_stream_id_is_reset_and_connection_survives():
    mux, peer = await make_raw_pair()
    try:
        await peer.send_frame(FrameType.DATA, 777, b"orphan")
        reset = await peer.recv_until(FrameType.RESET, 777)
        assert b"unknown stream" in reset.payload

        await peer.send_frame(FrameType.PING, 0, b'{"type":"PING"}')
        await peer.recv_until(FrameType.PONG, 0)
    finally:
        peer.close()
        await close_all(mux)


@pytest.mark.parametrize(
    ("frame_type", "payload"),
    (
        (
            FrameType.OPEN,
            b'{"type":"OPEN","stream_id":7,"kind":"relay","job_id":"job"}',
        ),
        (
            FrameType.CREDIT,
            b'{"type":"CREDIT","stream_id":7,"credit":1024}',
        ),
        (FrameType.PING, b'{"type":"PING"}'),
        (FrameType.PONG, b'{"type":"PONG"}'),
    ),
)
async def test_control_frame_nonzero_header_fails_connection(
    frame_type, payload
):
    mux, peer = await make_raw_pair()
    try:
        await peer.send_frame(frame_type, 7, payload)
        reset = await peer.recv_until(FrameType.RESET, 0)
        assert b"non-control stream" in reset.payload
        await asyncio.wait_for(mux.wait_closed(), HANDSHAKE_TIMEOUT)
    finally:
        peer.close()
        await close_all(mux)


async def test_bad_frame_version_is_fatal_after_emitting_reset():
    mux, peer = await make_raw_pair()
    try:
        # Handshake is done, so a frame with a different header version must
        # fail the connection, but only after a diagnostic RESET.
        await peer.send_frame(FrameType.DATA, 3, b"data", version=9)
        reset = await peer.recv_until(FrameType.RESET, 0)
        assert b"version" in reset.payload
        await asyncio.wait_for(mux.wait_closed(), HANDSHAKE_TIMEOUT)
    finally:
        peer.close()
        await close_all(mux)


async def test_version_mismatch_fails_handshake():
    left, right = socket.socketpair()
    mux_reader, mux_writer = await _socket_reader_writer(left)
    peer_reader, peer_writer = await _socket_reader_writer(right)
    mux = Multiplexer(mux_reader, mux_writer, initiator=True)
    peer = RawPeer(peer_reader, peer_writer)
    try:
        start = asyncio.ensure_future(mux.start())
        await peer.send_version(
            version=PROTOCOL_VERSION + 1, min_version=PROTOCOL_VERSION + 1
        )
        with pytest.raises(ProtocolError):
            await asyncio.wait_for(start, HANDSHAKE_TIMEOUT)
    finally:
        peer.close()
        await close_all(mux)


async def test_credit_exhaustion_then_refill():
    mux_a, mux_b = await make_pair(
        recv_window=8,
        send_buffer_limit=8,
        max_data_frame=8,
        credit_threshold=4,
    )
    release = asyncio.Event()

    async def slow_echo():
        peer_stream = await mux_b.accept()
        await release.wait()
        while True:
            data = await peer_stream.read(65536)
            if not data:
                break
            await peer_stream.write(data)

    server = asyncio.ensure_future(slow_echo())
    try:
        stream = await mux_a.open_stream("job-credit", endpoint="127.0.0.1:1")
        await asyncio.sleep(0.05)  # let the peer's initial CREDIT arrive
        await stream.write(b"aaaaaaaa")
        await asyncio.sleep(0.05)  # first chunk consumes all peer credit
        await stream.write(b"bbbbbbbb")  # buffered, no credit left
        blocked = asyncio.ensure_future(stream.write(b"cccccccc"))
        await asyncio.sleep(0.1)
        assert not blocked.done()

        # Releasing the reader refunds credit and the blocked write completes.
        release.set()
        await asyncio.wait_for(blocked, HANDSHAKE_TIMEOUT)

        received = bytearray()
        while len(received) < 24:
            chunk = await asyncio.wait_for(
                stream.read(24 - len(received)), HANDSHAKE_TIMEOUT
            )
            if not chunk:
                break
            received += chunk
        assert bytes(received) == b"aaaaaaaa" + b"bbbbbbbb" + b"cccccccc"
    finally:
        server.cancel()
        await close_all(mux_a, mux_b)


async def test_accept_cancel_preserves_consumed_stream():
    mux_a, mux_b = await make_pair()
    try:
        stream = await mux_a.open_stream("job-accept-cancel", endpoint="127.0.0.1:1")
        peer_stream = await asyncio.wait_for(mux_b.accept(), HANDSHAKE_TIMEOUT)
        assert peer_stream is not None

        # Start accept, let it await the internal get task, queue a stream but
        # cancel before accept can return it: the stream must not be dropped.
        accept_task = asyncio.ensure_future(mux_b.accept())
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        mux_b._incoming.put_nowait(peer_stream)
        accept_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await accept_task

        recovered = await asyncio.wait_for(mux_b.accept(), HANDSHAKE_TIMEOUT)
        assert recovered is peer_stream
        await stream.close()
        await peer_stream.close()
    finally:
        await close_all(mux_a, mux_b)


async def test_half_close_preserves_the_reverse_direction():
    mux_a, mux_b = await make_pair()

    async def server():
        stream = await mux_b.accept()
        received = b""
        while True:
            chunk = await stream.read(65536)
            if not chunk:
                break
            received += chunk
        await stream.write(b"reply:" + received)
        await stream.close()

    task = asyncio.ensure_future(server())
    try:
        stream = await mux_a.open_stream("job-half", endpoint="127.0.0.1:1")
        await stream.write(b"hello")
        await stream.close()  # half-close: we may still read the reply
        assert await asyncio.wait_for(stream.read(64), HANDSHAKE_TIMEOUT) == b"reply:hello"
        assert await asyncio.wait_for(stream.read(64), HANDSHAKE_TIMEOUT) == b""
    finally:
        task.cancel()
        await close_all(mux_a, mux_b)


async def test_reset_propagates_to_the_peer():
    mux_a, mux_b = await make_pair()

    async def server():
        return await mux_b.accept()

    task = asyncio.ensure_future(server())
    try:
        stream = await mux_a.open_stream("job-reset", endpoint="127.0.0.1:1")
        peer_stream = await asyncio.wait_for(task, HANDSHAKE_TIMEOUT)
        await stream.reset("boom")
        with pytest.raises(StreamReset):
            await asyncio.wait_for(peer_stream.read(16), HANDSHAKE_TIMEOUT)
        with pytest.raises(StreamReset):
            await stream.write(b"after-reset")
    finally:
        task.cancel()
        await close_all(mux_a, mux_b)


async def test_receive_buffer_stays_bounded():
    mux_a, mux_b = await make_pair(
        recv_window=32,
        send_buffer_limit=8,
        max_data_frame=8,
        credit_threshold=16,
    )
    accepted = asyncio.ensure_future(mux_b.accept())
    try:
        stream = await mux_a.open_stream("job-bounded", endpoint="127.0.0.1:1")
        await asyncio.wait_for(accepted, HANDSHAKE_TIMEOUT)
        # Nobody reads on B, so A blocks once credit and its buffer are spent.
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(stream.write(b"z" * 1000), 0.15)
        await asyncio.sleep(0.1)
        assert mux_b.stats.peak_recv_buffer <= 32
        peer_stream = accepted.result()
        assert len(peer_stream._recv) <= 32
    finally:
        await close_all(mux_a, mux_b)


async def test_fair_round_robin_across_streams():
    written = []
    mux_a, mux_b = await make_pair(
        recv_window=1_000_000,
        send_buffer_limit=1_000_000,
        max_data_frame=1000,
        credit_threshold=64 * 1024,
        on_frame_written=lambda frame: written.append(frame)
        if frame.type is FrameType.DATA
        else None,
    )
    accepted = []

    async def accept_two():
        for _ in range(2):
            accepted.append(await mux_b.accept())

    task = asyncio.ensure_future(accept_two())
    try:
        first = await mux_a.open_stream("job-fair-a", endpoint="127.0.0.1:1")
        second = await mux_a.open_stream("job-fair-b", endpoint="127.0.0.1:1")
        await asyncio.wait_for(task, HANDSHAKE_TIMEOUT)
        payload = b"p" * 5000
        # Both writes complete without yielding, so both queues are full before
        # the writer runs; a fair scheduler must interleave the two streams.
        await first.write(payload)
        await second.write(payload)
        deadline = asyncio.get_running_loop().time() + HANDSHAKE_TIMEOUT
        while len(written) < 8 and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.01)
        sids = [frame.stream_id for frame in written if frame.type is FrameType.DATA]
        assert first.stream_id in sids[:3]
        assert second.stream_id in sids[:3]
        assert sids[:4].count(first.stream_id) == 2
        assert sids[:4].count(second.stream_id) == 2
    finally:
        task.cancel()
        await close_all(mux_a, mux_b)


async def test_randomized_chunking_and_fragmentation_fuzz():
    for seed in (0, 1, 2):
        rng = random.Random(seed)
        left, right = socket.socketpair()
        left_reader, left_writer = await _socket_reader_writer(left)
        right_reader, right_writer = await _socket_reader_writer(right)
        mux_a = Multiplexer(
            FragmentingReader(left_reader, rng),
            FragmentingWriter(left_writer, rng),
            initiator=True,
            max_data_frame=64,
            recv_window=256,
            send_buffer_limit=256,
            credit_threshold=64,
        )
        mux_b = Multiplexer(
            FragmentingReader(right_reader, rng),
            FragmentingWriter(right_writer, rng),
            initiator=False,
            max_data_frame=64,
            recv_window=256,
            send_buffer_limit=256,
            credit_threshold=64,
        )
        await asyncio.gather(mux_a.start(), mux_b.start())
        server = asyncio.ensure_future(echo_accept(mux_b))
        try:
            payload = bytes(rng.randrange(256) for _ in range(3000))
            stream = await mux_a.open_stream("job-fuzz-%d" % seed, endpoint="127.0.0.1:1")
            received = bytearray()

            async def reader():
                # Read concurrently: the echo cannot drain if this side only
                # writes, and the resulting full-duplex stall is not a mux bug.
                while len(received) < len(payload):
                    chunk = await stream.read(rng.randint(1, 300))
                    if not chunk:
                        break
                    received.extend(chunk)

            reader_task = asyncio.ensure_future(reader())
            offset = 0
            while offset < len(payload):
                step = rng.randint(1, 200)
                await stream.write(payload[offset : offset + step])
                offset += step
            await asyncio.wait_for(reader_task, HANDSHAKE_TIMEOUT)
            assert bytes(received) == payload
        finally:
            server.cancel()
            await close_all(mux_a, mux_b)


async def test_write_after_close_raises():
    mux_a, mux_b = await make_pair()

    async def server():
        return await mux_b.accept()

    task = asyncio.ensure_future(server())
    try:
        stream = await mux_a.open_stream("job-write-closed", endpoint="127.0.0.1:1")
        await asyncio.wait_for(task, HANDSHAKE_TIMEOUT)
        await stream.close()
        with pytest.raises(StreamClosed):
            await stream.write(b"too late")
    finally:
        task.cancel()
        await close_all(mux_a, mux_b)


# ---------------------------------------------------------------------------
# Protocol 3: typed operations on the existing channel
# ---------------------------------------------------------------------------


def test_mux_constants_require_current_v3_protocol():
    assert PROTOCOL_VERSION == 3
    assert MIN_PROTOCOL_VERSION == 3
    assert TYPED_OPERATIONS == frozenset(
        {
            "INSPECT",
            "TEST_ONLY",
            "SUBMIT",
            "OBSERVE",
            "CANCEL",
            "ATTACH",
            "DETACH",
            "DATA_PROBE",
            "DATA_CREATE_SOURCE",
            "DATA_ACTIVATE",
        }
    )


async def test_v3_negotiation_and_typed_stream_exchange():
    mux_a, mux_b = await make_pair()
    try:
        assert mux_a.negotiated_version == 3
        assert mux_b.negotiated_version == 3
        assert mux_a.negotiated_capabilities == TYPED_OPERATIONS
        assert mux_b.negotiated_capabilities == TYPED_OPERATIONS

        async def server():
            stream = await mux_b.accept()
            assert stream.kind == "INSPECT"
            assert stream.request_id == "req-1"
            request = b""
            while True:
                chunk = await stream.read(65536)
                if not chunk:
                    break
                request += chunk
            assert json.loads(request.decode())["op"] == "INSPECT"
            await stream.write(b'{"status":"ok","code":"ok"}')
            await stream.close()

        task = asyncio.ensure_future(server())
        response = await asyncio.wait_for(
            mux_a.typed_request(
                "INSPECT", "req-1", b'{"op":"INSPECT"}', timeout=5.0
            ),
            HANDSHAKE_TIMEOUT,
        )
        assert json.loads(response.decode())["status"] == "ok"
        await asyncio.wait_for(task, HANDSHAKE_TIMEOUT)
        with pytest.raises(UnsupportedOperation) as excinfo:
            await mux_a.open_typed_stream("EXEC", "req-2")
        assert excinfo.value.code == "unsupported_operation"
    finally:
        await close_all(mux_a, mux_b)


async def test_legacy_v2_peer_is_rejected_at_handshake():
    left, right = socket.socketpair()
    left_reader, left_writer = await _socket_reader_writer(left)
    right_reader, right_writer = await _socket_reader_writer(right)
    mux = Multiplexer(left_reader, left_writer, initiator=True)
    peer = RawPeer(right_reader, right_writer)
    try:
        start = asyncio.ensure_future(mux.start())
        await peer.send_version(version=2, min_version=2)
        frame = await peer.recv_frame()
        assert frame.type in (FrameType.VERSION, FrameType.RESET)
        with pytest.raises(ProtocolError):
            await asyncio.wait_for(start, HANDSHAKE_TIMEOUT)
        with pytest.raises(ValueError):
            Multiplexer(
                left_reader,
                left_writer,
                initiator=True,
                version=2,
                min_version=2,
            )
    finally:
        peer.close()
        await mux.close()


async def test_v3_unknown_kind_and_missing_capability_return_open_err_and_keep_link():
    left, right = socket.socketpair()
    mux_reader, mux_writer = await _socket_reader_writer(left)
    peer_reader, peer_writer = await _socket_reader_writer(right)
    mux = Multiplexer(
        mux_reader,
        mux_writer,
        initiator=True,
        capabilities={"INSPECT"},
    )
    peer = RawPeer(peer_reader, peer_writer)
    try:
        start = asyncio.ensure_future(mux.start())
        await peer.send_version(
            version=3, min_version=3, capabilities=["INSPECT"]
        )
        version_frame = await peer.recv_frame()
        assert version_frame.type is FrameType.VERSION
        await asyncio.wait_for(start, HANDSHAKE_TIMEOUT)
        assert mux.negotiated_capabilities == frozenset({"INSPECT"})

        async def open_error(stream_id, kind, request_id):
            body = json.dumps(
                {
                    "type": "OPEN",
                    "stream_id": stream_id,
                    "kind": kind,
                    "request_id": request_id,
                },
                separators=(",", ":"),
            ).encode()
            await peer.send_frame(FrameType.OPEN, 0, body)
            frame = await peer.recv_until(FrameType.OPEN_ERR, 0)
            return json.loads(frame.payload.decode("utf-8"))

        unknown = await open_error(7, "EXEC", "req-exec")
        assert unknown["error"] == "unsupported_operation"
        missing = await open_error(9, "TEST_ONLY", "req-test")
        assert missing["error"] == "unsupported_capability"

        # The connection is still alive and an allowed typed stream works.
        await peer.send_frame(
            FrameType.PING, 0, json.dumps({"type": "PING"}).encode()
        )
        await peer.recv_until(FrameType.PONG, 0)
        allowed_body = json.dumps(
            {
                "type": "OPEN",
                "stream_id": 11,
                "kind": "INSPECT",
                "request_id": "req-ok",
            },
            separators=(",", ":"),
        ).encode()
        await peer.send_frame(FrameType.OPEN, 0, allowed_body)
        ok = await peer.recv_until(FrameType.OPEN_OK, 0)
        stream = await asyncio.wait_for(mux.accept(), HANDSHAKE_TIMEOUT)
        assert stream.stream_id == 11
        assert stream.kind == "INSPECT"
        assert stream.request_id == "req-ok"
        assert json.loads(ok.payload.decode())["stream_id"] == 11
    finally:
        peer.close()
        await close_all(mux)


async def test_legacy_relay_kind_aliases_are_rejected_on_open():
    left, right = socket.socketpair()
    mux_reader, mux_writer = await _socket_reader_writer(left)
    peer_reader, peer_writer = await _socket_reader_writer(right)
    mux = Multiplexer(mux_reader, mux_writer, initiator=True)
    peer = RawPeer(peer_reader, peer_writer)
    try:
        start = asyncio.ensure_future(mux.start())
        await peer.send_version(
            version=3, min_version=3, capabilities=["INSPECT"]
        )
        version_frame = await peer.recv_frame()
        assert version_frame.type is FrameType.VERSION
        await asyncio.wait_for(start, HANDSHAKE_TIMEOUT)

        async def rejected(stream_id, body):
            await peer.send_frame(
                FrameType.OPEN, 0, json.dumps(body).encode()
            )
            frame = await peer.recv_until(FrameType.OPEN_ERR, 0)
            return json.loads(frame.payload.decode("utf-8"))

        missing = await rejected(
            5, {"type": "OPEN", "stream_id": 5, "endpoint": "127.0.0.1:1"}
        )
        assert missing["error"] == "unsupported_operation"
        legacy = await rejected(
            7,
            {
                "type": "OPEN",
                "stream_id": 7,
                "kind": "legacy",
                "endpoint": "127.0.0.1:1",
            },
        )
        assert legacy["error"] == "unsupported_operation"
        await peer.send_frame(
            FrameType.OPEN,
            0,
            json.dumps(
                {
                    "type": "OPEN",
                    "stream_id": 9,
                    "kind": "relay",
                    "endpoint": "127.0.0.1:1",
                }
            ).encode(),
        )
        ok = await peer.recv_until(FrameType.OPEN_OK, 0)
        assert json.loads(ok.payload.decode())["stream_id"] == 9
    finally:
        peer.close()
        await close_all(mux)


async def test_credit_overflow_resets_only_offending_stream():
    errors = []
    mux, peer = await make_raw_pair(
        on_protocol_error=lambda stream_id, message: errors.append(
            (stream_id, message)
        )
    )
    try:
        async def open_inbound(stream_id, job_id):
            body = json.dumps(
                {
                    "type": "OPEN",
                    "stream_id": stream_id,
                    "kind": "relay",
                    "job_id": job_id,
                    "endpoint": "127.0.0.1:1",
                },
                separators=(",", ":"),
            ).encode()
            await peer.send_frame(FrameType.OPEN, 0, body)
            await peer.recv_until(FrameType.OPEN_OK, 0)
            await peer.recv_until(FrameType.CREDIT, 0)
            return await asyncio.wait_for(mux.accept(), HANDSHAKE_TIMEOUT)

        offending = await open_inbound(7, "job-credit-a")
        survivor = await open_inbound(9, "job-credit-b")

        overflow = json.dumps(
            {
                "type": "CREDIT",
                "stream_id": 7,
                "credit": MAX_SEND_CREDIT + 1,
            },
            separators=(",", ":"),
        ).encode()
        await peer.send_frame(FrameType.CREDIT, 0, overflow)
        reset = await peer.recv_until(FrameType.RESET, 7)
        assert b"credit" in reset.payload
        assert b"7" in reset.payload

        # Credit errors belong to the payload stream, not the control stream.
        assert mux.stats.protocol_errors == 1
        assert len(errors) == 1
        assert errors[0][0] == 7
        assert "7" in errors[0][1]

        with pytest.raises(StreamReset):
            await asyncio.wait_for(offending.read(1), HANDSHAKE_TIMEOUT)
        await peer.send_frame(FrameType.PING, 0, b'{"type":"PING"}')
        await peer.recv_until(FrameType.PONG, 0)
        await peer.send_frame(FrameType.DATA, 9, b"still-alive")
        assert await asyncio.wait_for(
            survivor.read(64), HANDSHAKE_TIMEOUT
        ) == b"still-alive"
    finally:
        peer.close()
        await close_all(mux)


async def test_oversize_frame_before_handshake_fails_connection():
    left, right = socket.socketpair()
    mux_reader, mux_writer = await _socket_reader_writer(left)
    peer_reader, peer_writer = await _socket_reader_writer(right)
    errors = []
    mux = Multiplexer(
        mux_reader,
        mux_writer,
        initiator=True,
        max_data_frame=16,
        on_protocol_error=lambda stream_id, message: errors.append(
            (stream_id, message)
        ),
    )
    peer = RawPeer(peer_reader, peer_writer)
    try:
        start = asyncio.ensure_future(mux.start())
        await peer.send_frame(FrameType.DATA, 9, b"x" * 64)
        reset = await peer.recv_until(FrameType.RESET, 0)
        assert b"handshake" in reset.payload
        with pytest.raises(ProtocolError) as excinfo:
            await asyncio.wait_for(start, HANDSHAKE_TIMEOUT)
        assert "handshake" in str(excinfo.value)
        assert mux.stats.protocol_errors == 1
        assert len(errors) == 1
    finally:
        peer.close()
        await close_all(mux)


async def test_oversize_frame_with_bad_version_fails_connection():
    errors = []
    mux, peer = await make_raw_pair(
        max_data_frame=64,
        on_protocol_error=lambda stream_id, message: errors.append(
            (stream_id, message)
        ),
    )
    try:
        await peer.send_frame(FrameType.DATA, 9, b"x" * 100, version=9)
        reset = await peer.recv_until(FrameType.RESET, 0)
        assert b"version" in reset.payload
        await asyncio.wait_for(mux.wait_closed(), HANDSHAKE_TIMEOUT)
        assert mux.stats.protocol_errors == 1
        assert len(errors) == 1
    finally:
        peer.close()
        await close_all(mux)


async def test_concurrent_pings_complete():
    mux_a, mux_b = await make_pair()
    try:
        await asyncio.wait_for(
            asyncio.gather(*(mux_a.ping(timeout=2.0) for _ in range(4))),
            HANDSHAKE_TIMEOUT,
        )
    finally:
        await close_all(mux_a, mux_b)


async def test_pending_ping_fails_on_connection_loss():
    mux, peer = await make_raw_pair()
    try:
        ping_task = asyncio.ensure_future(mux.ping(timeout=5.0))
        await peer.recv_until(FrameType.PING, 0)
        peer.close()
        with pytest.raises(ConnectionClosed):
            await asyncio.wait_for(ping_task, HANDSHAKE_TIMEOUT)
        await asyncio.wait_for(mux.wait_closed(), HANDSHAKE_TIMEOUT)
    finally:
        peer.close()
        await close_all(mux)


async def test_open_err_only_applies_to_matching_outbound_open():
    mux, peer = await make_raw_pair()
    try:
        inbound_body = json.dumps(
            {
                "type": "OPEN",
                "stream_id": 7,
                "kind": "relay",
                "job_id": "inbound",
                "endpoint": "127.0.0.1:1",
            },
            separators=(",", ":"),
        ).encode()
        await peer.send_frame(FrameType.OPEN, 0, inbound_body)
        await peer.recv_until(FrameType.OPEN_OK, 0)
        await peer.recv_until(FrameType.CREDIT, 0)
        inbound = await asyncio.wait_for(mux.accept(), HANDSHAKE_TIMEOUT)

        async def send_open_err(stream_id, error):
            await peer.send_frame(
                FrameType.OPEN_ERR,
                0,
                json.dumps(
                    {
                        "type": "OPEN_ERR",
                        "stream_id": stream_id,
                        "error": error,
                    },
                    separators=(",", ":"),
                ).encode(),
            )

        # OPEN_ERR for an inbound stream is ignored.
        await send_open_err(7, "bogus")
        await peer.send_frame(FrameType.DATA, 7, b"still-open")
        assert await asyncio.wait_for(
            inbound.read(64), HANDSHAKE_TIMEOUT
        ) == b"still-open"

        open_task = asyncio.ensure_future(mux.open_stream("outbound", endpoint="127.0.0.1:1"))
        open_frame = await peer.recv_until(FrameType.OPEN, 0)
        outbound_id = json.loads(open_frame.payload.decode())["stream_id"]
        # OPEN_ERR for inbound/unknown ids must not decide this outbound open.
        await send_open_err(7, "wrong-stream")
        await send_open_err(999, "unknown-stream")
        await asyncio.sleep(0.05)
        assert not open_task.done()
        await peer.send_frame(FrameType.DATA, 7, b"still-ok")
        assert await asyncio.wait_for(
            inbound.read(64), HANDSHAKE_TIMEOUT
        ) == b"still-ok"

        await send_open_err(outbound_id, "denied")
        with pytest.raises(OpenError) as excinfo:
            await asyncio.wait_for(open_task, HANDSHAKE_TIMEOUT)
        assert "denied" in str(excinfo.value)
        assert outbound_id not in mux._streams

        # OPEN_ERR after a successful OPEN_OK is ignored and leaves the stream.
        second_task = asyncio.ensure_future(mux.open_stream("outbound-2", endpoint="127.0.0.1:1"))
        second_open = await peer.recv_until(FrameType.OPEN, 0)
        second_id = json.loads(second_open.payload.decode())["stream_id"]
        await peer.send_frame(
            FrameType.OPEN_OK,
            0,
            json.dumps(
                {"type": "OPEN_OK", "stream_id": second_id},
                separators=(",", ":"),
            ).encode(),
        )
        opened = await asyncio.wait_for(second_task, HANDSHAKE_TIMEOUT)
        await send_open_err(second_id, "late")
        await peer.send_frame(
            FrameType.CREDIT,
            0,
            json.dumps(
                {
                    "type": "CREDIT",
                    "stream_id": second_id,
                    "credit": 16,
                },
                separators=(",", ":"),
            ).encode(),
        )
        await opened.write(b"hello")
        data = await peer.recv_until(FrameType.DATA, second_id)
        assert data.payload == b"hello"
    finally:
        peer.close()
        await close_all(mux)


async def test_non_string_open_fields_return_open_err_and_keep_link():
    mux, peer = await make_raw_pair()
    try:
        async def open_error(stream_id, body):
            await peer.send_frame(
                FrameType.OPEN,
                0,
                json.dumps(body, separators=(",", ":")).encode(),
            )
            frame = await peer.recv_until(FrameType.OPEN_ERR, 0)
            payload = json.loads(frame.payload.decode("utf-8"))
            assert payload["stream_id"] == stream_id
            assert payload["error"] == "invalid_request"
            assert stream_id not in mux._streams

        await open_error(
            5,
            {
                "type": "OPEN",
                "stream_id": 5,
                "kind": "relay",
                "endpoint": 12345,
            },
        )
        await open_error(
            7,
            {
                "type": "OPEN",
                "stream_id": 7,
                "kind": "relay",
                "job_id": ["not", "a", "string"],
                "endpoint": "127.0.0.1:1",
            },
        )

        # The connection stays usable after the invalid OPEN frames.
        await peer.send_frame(
            FrameType.PING, 0, json.dumps({"type": "PING"}).encode()
        )
        await peer.recv_until(FrameType.PONG, 0)
        await peer.send_frame(
            FrameType.OPEN,
            0,
            json.dumps(
                {
                    "type": "OPEN",
                    "stream_id": 9,
                    "kind": "relay",
                    "endpoint": "127.0.0.1:1",
                },
                separators=(",", ":"),
            ).encode(),
        )
        ok = await peer.recv_until(FrameType.OPEN_OK, 0)
        assert json.loads(ok.payload.decode())["stream_id"] == 9
        assert mux.stats.open_streams == 1
    finally:
        peer.close()
        await close_all(mux)


async def test_relay_open_missing_or_empty_endpoint_returns_open_err_and_keep_link():
    mux, peer = await make_raw_pair()
    try:
        async def open_error(stream_id, body):
            await peer.send_frame(
                FrameType.OPEN,
                0,
                json.dumps(body, separators=(",", ":")).encode(),
            )
            frame = await peer.recv_until(FrameType.OPEN_ERR, 0)
            payload = json.loads(frame.payload.decode("utf-8"))
            assert payload["stream_id"] == stream_id
            assert payload["error"] == "invalid_request"
            assert stream_id not in mux._streams

        await open_error(
            5,
            {
                "type": "OPEN",
                "stream_id": 5,
                "kind": "relay",
                "job_id": "job-missing-endpoint",
            },
        )
        await open_error(
            7,
            {
                "type": "OPEN",
                "stream_id": 7,
                "kind": "relay",
                "job_id": "job-empty-endpoint",
                "endpoint": "",
            },
        )
        assert mux.stats.open_streams == 0

        await peer.send_frame(
            FrameType.PING, 0, json.dumps({"type": "PING"}).encode()
        )
        pong = await peer.recv_until(FrameType.PONG, 0)
        assert json.loads(pong.payload)["type"] == "PONG"

        await peer.send_frame(
            FrameType.OPEN,
            0,
            json.dumps(
                {
                    "type": "OPEN",
                    "stream_id": 9,
                    "kind": "relay",
                    "job_id": "job-valid-endpoint",
                    "endpoint": "127.0.0.1:1",
                },
                separators=(",", ":"),
            ).encode(),
        )
        ok = await peer.recv_until(FrameType.OPEN_OK, 0)
        assert json.loads(ok.payload.decode())["stream_id"] == 9
        stream = await asyncio.wait_for(mux.accept(), HANDSHAKE_TIMEOUT)
        assert stream.endpoint == "127.0.0.1:1"
    finally:
        peer.close()
        await close_all(mux)


async def test_reset_and_close_during_open_fail_immediately():
    mux, peer = await make_raw_pair()
    try:
        open_task = asyncio.ensure_future(
            mux.open_stream("job-open-reset", endpoint="127.0.0.1:1", timeout=10.0)
        )
        open_frame = await peer.recv_until(FrameType.OPEN, 0)
        stream_id = json.loads(open_frame.payload.decode())["stream_id"]
        await peer.send_frame(
            FrameType.RESET,
            stream_id,
            json.dumps(
                {"type": "RESET", "reason": "peer abort"},
                separators=(",", ":"),
            ).encode(),
        )
        with pytest.raises(StreamReset) as excinfo:
            await asyncio.wait_for(open_task, 1.0)
        assert "peer abort" in str(excinfo.value)
        assert stream_id not in mux._streams

        second_task = asyncio.ensure_future(
            mux.open_stream("job-open-close", endpoint="127.0.0.1:1", timeout=10.0)
        )
        await peer.recv_until(FrameType.OPEN, 0)
        peer.close()
        with pytest.raises(ConnectionClosed):
            await asyncio.wait_for(second_task, HANDSHAKE_TIMEOUT)
    finally:
        peer.close()
        await close_all(mux)


async def test_repeated_start_reflects_failed_handshake():
    left, right = socket.socketpair()
    mux_reader, mux_writer = await _socket_reader_writer(left)
    peer_reader, peer_writer = await _socket_reader_writer(right)
    mux = Multiplexer(mux_reader, mux_writer, initiator=True)
    peer = RawPeer(peer_reader, peer_writer)
    try:
        start = asyncio.ensure_future(mux.start())
        await peer.send_version(
            version=PROTOCOL_VERSION + 1,
            min_version=PROTOCOL_VERSION + 1,
        )
        with pytest.raises(ProtocolError):
            await asyncio.wait_for(start, HANDSHAKE_TIMEOUT)
        assert mux.negotiated_version is None
        with pytest.raises(ProtocolError):
            await asyncio.wait_for(mux.start(), HANDSHAKE_TIMEOUT)
        assert mux.negotiated_version is None
    finally:
        peer.close()
        await close_all(mux)


async def test_concurrent_starts_wait_for_handshake():
    left, right = socket.socketpair()
    mux_reader, mux_writer = await _socket_reader_writer(left)
    peer_reader, peer_writer = await _socket_reader_writer(right)
    mux = Multiplexer(mux_reader, mux_writer, initiator=True)
    peer = RawPeer(peer_reader, peer_writer)
    try:
        first = asyncio.ensure_future(mux.start())
        version_frame = await peer.recv_frame()
        assert version_frame.type is FrameType.VERSION
        second = asyncio.ensure_future(mux.start())
        await asyncio.sleep(0.05)
        assert not first.done()
        assert not second.done()

        await peer.send_version()
        results = await asyncio.wait_for(
            asyncio.gather(first, second), HANDSHAKE_TIMEOUT
        )
        assert results == [PROTOCOL_VERSION, PROTOCOL_VERSION]
        assert mux.negotiated_version == PROTOCOL_VERSION
    finally:
        peer.close()
        await close_all(mux)


async def test_read_after_reset_raises_despite_buffered_bytes():
    mux, peer = await make_raw_pair()
    try:
        body = json.dumps(
            {
                "type": "OPEN",
                "stream_id": 7,
                "kind": "relay",
                "job_id": "job-reset-read",
                "endpoint": "127.0.0.1:1",
            },
            separators=(",", ":"),
        ).encode()
        await peer.send_frame(FrameType.OPEN, 0, body)
        await peer.recv_until(FrameType.OPEN_OK, 0)
        await peer.recv_until(FrameType.CREDIT, 0)
        stream = await asyncio.wait_for(mux.accept(), HANDSHAKE_TIMEOUT)

        await peer.send_frame(FrameType.DATA, 7, b"buffered-before-reset")
        await asyncio.sleep(0.05)
        assert stream._recv
        await peer.send_frame(
            FrameType.RESET,
            7,
            json.dumps(
                {"type": "RESET", "reason": "drop buffered"},
                separators=(",", ":"),
            ).encode(),
        )
        deadline = asyncio.get_running_loop().time() + HANDSHAKE_TIMEOUT
        while not stream._reset and asyncio.get_running_loop().time() < deadline:
            await asyncio.sleep(0.01)
        assert stream._reset
        with pytest.raises(StreamReset):
            await asyncio.wait_for(stream.read(64), HANDSHAKE_TIMEOUT)
    finally:
        peer.close()
        await close_all(mux)


async def test_cancelled_open_sends_reset_to_peer():
    mux, peer = await make_raw_pair()
    try:
        open_task = asyncio.ensure_future(
            mux.open_stream("job-cancel-open", endpoint="127.0.0.1:1", timeout=10.0)
        )
        open_frame = await peer.recv_until(FrameType.OPEN, 0)
        stream_id = json.loads(open_frame.payload.decode())["stream_id"]
        open_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await open_task
        reset = await peer.recv_until(FrameType.RESET, stream_id)
        payload = json.loads(reset.payload.decode())
        assert payload["type"] == "RESET"
        assert "cancel" in payload["reason"]
        assert stream_id not in mux._streams
    finally:
        peer.close()
        await close_all(mux)


async def test_protocol_error_accounted_once():
    errors = []
    mux, peer = await make_raw_pair(
        on_protocol_error=lambda stream_id, message: errors.append(
            (stream_id, message)
        )
    )
    try:
        await peer.send_frame(FrameType.CREDIT, 0, b"not-json")
        reset = await peer.recv_until(FrameType.RESET, 0)
        assert b"invalid control payload" in reset.payload
        await asyncio.wait_for(mux.wait_closed(), HANDSHAKE_TIMEOUT)
        assert mux.stats.protocol_errors == 1
        assert len(errors) == 1
        assert errors[0][0] == 0
    finally:
        peer.close()
        await close_all(mux)


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        (b"{not json", "invalid control payload"),
        (
            b'{"type":"VERSION","version":"x","min_version":3}',
            "must be an integer",
        ),
    ],
)
async def test_malformed_version_is_reported_without_reader_crash(
    payload, expected, caplog
):
    left, right = socket.socketpair()
    mux_reader, mux_writer = await _socket_reader_writer(left)
    peer_reader, peer_writer = await _socket_reader_writer(right)
    errors = []
    mux = Multiplexer(
        mux_reader,
        mux_writer,
        initiator=True,
        on_protocol_error=lambda stream_id, message: errors.append(
            (stream_id, message)
        ),
    )
    peer = RawPeer(peer_reader, peer_writer)
    caplog.set_level(logging.ERROR, logger="compute_mcp.mux")
    try:
        start = asyncio.ensure_future(mux.start())
        await peer.send_frame(FrameType.VERSION, 0, payload)
        reset = await peer.recv_until(FrameType.RESET, 0)
        assert expected.encode() in reset.payload
        with pytest.raises(ProtocolError) as excinfo:
            await asyncio.wait_for(start, HANDSHAKE_TIMEOUT)
        assert expected in str(excinfo.value)
        await asyncio.wait_for(mux.wait_closed(), HANDSHAKE_TIMEOUT)
        assert mux.stats.protocol_errors == 1
        assert len(errors) == 1
        assert errors[0][0] == 0
        assert "reader crashed" not in caplog.text
    finally:
        peer.close()
        await close_all(mux)


async def test_typed_request_rejects_invalid_payload_before_open():
    written = []
    mux, peer = await make_raw_pair(on_frame_written=written.append)
    seen = []
    try:
        with pytest.raises(TypeError):
            await mux.typed_request(
                "INSPECT",
                "req-bad-payload",
                "not-bytes",
                timeout=1.0,
                on_stream=seen.append,
            )
        with pytest.raises(ValueError):
            await mux.typed_request(
                "INSPECT",
                "req-zero-response",
                b"{}",
                timeout=1.0,
                max_response_bytes=0,
                on_stream=seen.append,
            )
        assert not any(frame.type is FrameType.OPEN for frame in written)
        assert seen == []
        assert mux.stats.open_streams == 0
        assert mux._streams == {}
        await peer.send_frame(FrameType.PING, 0, b'{"type":"PING"}')
        await peer.recv_until(FrameType.PONG, 0)
    finally:
        peer.close()
        await close_all(mux)


async def test_typed_stream_timeout_cancel_oversize_and_fair_scheduling():
    mux_a, mux_b = await make_pair()
    try:
        accepted = asyncio.Queue()
        release_slow = asyncio.Event()

        async def handler(stream):
            await accepted.put(stream)
            request = b""
            while True:
                chunk = await stream.read(65536)
                if not chunk:
                    break
                request += chunk
            if b"slow" in request:
                await release_slow.wait()
                await stream.write(b'{"slow":true}')
                await stream.close()
            elif b"oversize" in request:
                await stream.write(b"x" * 200)
                await stream.close()
            elif b"hold" in request:
                await release_slow.wait()
            else:
                await stream.write(b'{"fast":true}')
                await stream.close()

        async def serve():
            while True:
                stream = await mux_b.accept()
                asyncio.ensure_future(handler(stream))

        server = asyncio.ensure_future(serve())
        try:
            # One slow typed stream must not starve a concurrent fast stream.
            slow_task = asyncio.ensure_future(
                mux_a.typed_request(
                    "INSPECT", "slow-1", b"slow", timeout=2.0
                )
            )
            await asyncio.wait_for(accepted.get(), HANDSHAKE_TIMEOUT)
            fast = await asyncio.wait_for(
                mux_a.typed_request(
                    "INSPECT", "fast-1", b"fast", timeout=1.0
                ),
                HANDSHAKE_TIMEOUT,
            )
            assert json.loads(fast.decode())["fast"] is True
            fast_stream = await asyncio.wait_for(
                accepted.get(), HANDSHAKE_TIMEOUT
            )
            assert fast_stream.request_id == "fast-1"
            assert not slow_task.done()
            release_slow.set()
            slow = await asyncio.wait_for(slow_task, HANDSHAKE_TIMEOUT)
            assert json.loads(slow.decode())["slow"] is True

            # Timeout resets only the timed-out stream.
            with pytest.raises(asyncio.TimeoutError):
                await mux_a.typed_request(
                    "INSPECT", "timeout-1", b"hold", timeout=0.05
                )
            await mux_a.ping(timeout=2.0)
            timed_out_stream = await asyncio.wait_for(
                accepted.get(), HANDSHAKE_TIMEOUT
            )
            with pytest.raises(StreamReset):
                await asyncio.wait_for(timed_out_stream.read(1), HANDSHAKE_TIMEOUT)

            # Caller cancellation resets its stream too.
            cancel_task = asyncio.ensure_future(
                mux_a.typed_request(
                    "INSPECT", "cancel-1", b"hold", timeout=5.0
                )
            )
            cancelled_stream = await asyncio.wait_for(
                accepted.get(), HANDSHAKE_TIMEOUT
            )
            cancel_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await cancel_task
            await mux_a.ping(timeout=2.0)
            with pytest.raises(StreamReset):
                await asyncio.wait_for(cancelled_stream.read(1), HANDSHAKE_TIMEOUT)

            # Oversize response fails closed for that stream only.
            with pytest.raises(ResponseTooLarge):
                await mux_a.typed_request(
                    "INSPECT",
                    "oversize-1",
                    b"oversize",
                    timeout=1.0,
                    max_response_bytes=32,
                )
            # Connection remains usable after all failures.
            still_ok = await mux_a.typed_request(
                "INSPECT", "fast-2", b"fast", timeout=1.0
            )
            assert json.loads(still_ok.decode())["fast"] is True
            await mux_a.ping(timeout=2.0)
        finally:
            release_slow.set()
            server.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await server
    finally:
        await close_all(mux_a, mux_b)


BENCH_MUX = (
    Path(__file__).resolve().parent.parent / "scripts" / "bench_mux.py"
)


def _load_bench_mux_module():
    spec = importlib.util.spec_from_file_location("bench_mux", BENCH_MUX)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


async def test_bench_mux_roundtrip_and_latency_complete():
    bench = _load_bench_mux_module()
    elapsed = await bench._mux_roundtrip(4096, 1024)
    assert elapsed > 0.0

    samples = await bench._mux_latency(3, b"\x42" * 64)
    assert len(samples) == 3
    assert all(sample > 0.0 for sample in samples)


async def test_bench_mux_run_produces_both_measurements():
    bench = _load_bench_mux_module()
    args = argparse.Namespace(
        size_mib=1,
        chunk=1024,
        latency_count=3,
        latency_size=64,
    )
    report = await bench.run(args)
    names = [result["name"] for result in report["results"]]
    assert names == ["raw-socketpair", "mux-framing"]
    assert all(result["seconds"] > 0.0 for result in report["results"])
