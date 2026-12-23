# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Streaming tar folder upload: validation, gateway streaming and MCP tool."""

from __future__ import annotations

import asyncio
import contextlib
import dataclasses
import io
import json
import logging
import os
import pathlib
import shlex
import shutil
import stat as stat_module
import subprocess
import sys
import tarfile

import asyncssh
import pytest
from aiohttp.test_utils import TestClient, TestServer

_TEST_DIR = pathlib.Path(__file__).resolve().parent
if str(_TEST_DIR) not in sys.path:
    sys.path.insert(0, str(_TEST_DIR))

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
from compute_mcp.gateway import Gateway
import compute_mcp.tar_stream as ts
from compute_mcp.mcp_server import GatewayClient, build_server


def _target(name="hal"):
    return TargetConfig(
        name=name,
        user="agent",
        transport=TransportConfig(
            kind="direct", remote_host="127.0.0.1", remote_port=9
        ),
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )


def _gateway(*, max_body_bytes=None, dedicated=False):
    target_hal = _target("hal")
    if dedicated:
        target_hal = dataclasses.replace(target_hal, connect_mode="dedicated")
    targets = {"hal": target_hal, "gpu03": _target("gpu03")}
    server = ServerConfig()
    if max_body_bytes is not None:
        server = dataclasses.replace(server, max_body_bytes=max_body_bytes)
    cfg = GatewayConfig(
        server=server,
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets=targets,
        clients={
            "alpaka": ClientConfig(
                client_id="alpaka",
                token_sha256=hash_token("alpaka-token"),
                targets=("hal",),
            ),
            "admin": ClientConfig(
                client_id="admin",
                token_sha256=hash_token("admin-token"),
                allow_all=True,
                admin=True,
            ),
        },
    )
    return Gateway(cfg)


def _auth(token="alpaka-token"):
    return {"Authorization": f"Bearer {token}"}


async def _make_client(gw):
    client = TestClient(TestServer(gw.create_app()))
    await client.start_server()
    return client


async def _tar_bytes(root):
    stream = ts.TarFolderStream(str(root))
    payload = bytearray()
    async for chunk in stream:
        payload.extend(chunk)
    return bytes(payload), stream


class _ScriptedReader:
    def __init__(self, process, chunks=None):
        self.process = process
        self.chunks = list(chunks or [])

    async def read(self, size=4096):
        if self.chunks:
            return self.chunks.pop(0)
        await self.process.done.wait()
        return b""


class _FakeStdin:
    def __init__(self, process):
        self.process = process
        self.data = bytearray()
        self.writes = []
        self.eof = False
        self.closed = False
        self.drain_gate = None
        self.drain_started = asyncio.Event()

    def write(self, data):
        if self.process.exit_status is not None:
            raise BrokenPipeError("remote process exited")
        self.data.extend(data)
        self.writes.append(len(data))

    async def drain(self):
        self.drain_started.set()
        if self.drain_gate is not None:
            await self.drain_gate.wait()
        await asyncio.sleep(0)

    def write_eof(self):
        self.eof = True
        if self.process.exit_status is None:
            self.process.finish(self.process.exit_status_on_eof)

    def close(self):
        self.closed = True
        self.process.done.set()


class _FakeProcess:
    def __init__(
        self,
        command,
        *,
        exit_status_on_eof=0,
        stderr_chunks=None,
        drain_gate=None,
    ):
        self.command = command
        self.exit_status_on_eof = exit_status_on_eof
        self.stdin = _FakeStdin(self)
        self.stdin.drain_gate = drain_gate
        self.stdout = _ScriptedReader(self)
        self.stderr = _ScriptedReader(self, stderr_chunks)
        self.done = asyncio.Event()
        self.exit_status = None
        self.killed = 0
        self.terminated = 0
        self.closed = 0
        self.wait_closed_calls = 0

    def finish(self, status):
        if self.exit_status is None:
            self.exit_status = status
            self.done.set()

    def kill(self):
        self.killed += 1
        self.finish(-9)

    def terminate(self):
        self.terminated += 1
        self.finish(-15)

    def close(self):
        self.closed += 1
        self.done.set()

    async def wait_closed(self):
        self.wait_closed_calls += 1
        await self.done.wait()


class _FakeConnection:
    def __init__(
        self,
        *,
        exit_status_on_eof=0,
        stderr_chunks=None,
        drain_gate=None,
    ):
        self.channels = []
        self.sftp_opens = 0
        self.exit_status_on_eof = exit_status_on_eof
        self.stderr_chunks = stderr_chunks
        self.drain_gate = drain_gate
        self.closed = False
        self.close_calls = 0

    def is_closed(self):
        return self.closed

    def close(self):
        self.closed = True
        self.close_calls += 1

    async def wait_closed(self):
        return None

    async def create_process(self, command, **kwargs):
        process = _FakeProcess(
            command,
            exit_status_on_eof=self.exit_status_on_eof,
            stderr_chunks=self.stderr_chunks,
            drain_gate=self.drain_gate,
        )
        self.channels.append(process)
        return process

    async def start_sftp_client(self):
        self.sftp_opens += 1
        raise AssertionError("tar upload must not open an SFTP channel")


class _ChannelRetryConnection(_FakeConnection):
    def __init__(self, failures=(), **kwargs):
        super().__init__(**kwargs)
        self.failures = list(failures)
        self.attempts = 0

    async def create_process(self, command, **kwargs):
        self.attempts += 1
        if self.failures:
            failure = self.failures.pop(0)
            if isinstance(failure, BaseException):
                raise failure
            raise asyncssh.ChannelOpenError(
                failure, "Session request failed"
            )
        return await super().create_process(command, **kwargs)


class _FakeSftpClient:
    def __init__(self, conn):
        self.conn = conn
        self.exited = False
        self.closed = False

    def exit(self):
        self.exited = True

    async def wait_closed(self):
        self.closed = True


class _MixedConnection(_FakeConnection):
    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self.sftp_clients = []
        self.sftp_open_started = asyncio.Event()
        self.release_sftp_open = None
        self.process_started = asyncio.Event()

    async def start_sftp_client(self):
        self.sftp_opens += 1
        self.sftp_open_started.set()
        if self.release_sftp_open is not None:
            await self.release_sftp_open.wait()
        client = _FakeSftpClient(self)
        self.sftp_clients.append(client)
        return client

    async def create_process(self, command, **kwargs):
        self.process_started.set()
        return await super().create_process(command, **kwargs)


def _install_provider(gw, conn):
    calls = []

    async def provider(name):
        calls.append(name)
        return gw.config.targets[name], conn

    gw._connection_provider = provider
    return calls


def _one_header_tar(
    name="a.txt",
    *,
    data=b"hello",
    mode=0o644,
    typeflag=b"0",
    prefix=b"",
):
    header = ts._build_header(
        name.encode("utf-8"), mode, len(data), typeflag, prefix, 0
    )
    pad = b"\x00" * ((-len(data)) % ts.BLOCK_SIZE)
    return header + data + pad + b"\x00" * (2 * ts.BLOCK_SIZE)


def test_build_extract_command_quotes_destination_and_is_fixed():
    destination = " /work/a b'; touch /tmp/pwned; echo '"
    command = ts.build_extract_command(destination)
    assert "mkdir -p -- " in command
    assert "exec tar --no-same-owner --no-same-permissions --no-overwrite-dir" in command
    assert "-xf - --directory=" in command
    tokens = shlex.split(command)
    assert tokens[:3] == ["mkdir", "-p", "--"]
    assert tokens[3] == destination
    assert "touch" not in tokens[4:]
    assert tokens[4] == "&&"
    assert tokens[5:7] == ["exec", "tar"]
    without_parents = ts.build_extract_command("/dest", parents=False)
    assert without_parents.startswith("exec tar ")
    assert "mkdir" not in without_parents
    with pytest.raises(ts.TarStreamError):
        ts.build_extract_command("")
    with pytest.raises(ts.UnsafeTarError):
        ts.build_extract_command("/bad\x00path")


async def test_local_folder_streams_roundtrip_with_long_names_and_dirs(tmp_path):
    root = tmp_path / "src"
    (root / "sub").mkdir(parents=True)
    (root / "empty").mkdir()
    (root / "a.txt").write_text("hello")
    (root / "sub" / "b.bin").write_bytes(bytes(range(256)) * 20)
    long_name = "x" * 120
    (root / "sub" / long_name).write_text("long")
    (root / "sub" / "unicodé.txt").write_text("u")

    stream = ts.TarFolderStream(str(root))
    assert stream.members == 6

    validator = ts.TarStreamValidator()
    payload = bytearray()
    total = 0
    async for chunk in stream:
        total += len(chunk)
        payload.extend(validator.feed(chunk))
    validator.finish()
    assert total == stream.size == len(payload)
    assert validator.members == stream.members

    out = tmp_path / "out"
    out.mkdir()
    with tarfile.open(fileobj=io.BytesIO(bytes(payload)), mode="r:") as archive:
        archive.extractall(out)
    assert (out / "a.txt").read_text() == "hello"
    assert (out / "empty").is_dir()
    assert (out / "sub" / "b.bin").read_bytes() == bytes(range(256)) * 20
    assert (out / "sub" / long_name).read_text() == "long"
    assert (out / "sub" / "unicodé.txt").read_text() == "u"

    # The validator accepts the stream even when fed byte-by-byte chunks.
    incremental = ts.TarStreamValidator()
    pieces = []
    for offset in range(0, len(payload), 37):
        pieces.append(incremental.feed(bytes(payload[offset : offset + 37])))
    incremental.finish()
    assert b"".join(pieces) == bytes(payload)


@pytest.mark.skipif(
    shutil.which("tar") is None, reason="GNU tar is not installed"
)
async def test_local_folder_stream_extracts_with_real_gnu_tar(tmp_path):
    root = tmp_path / "src"
    (root / "sub").mkdir(parents=True)
    (root / "empty").mkdir()
    (root / "a.txt").write_text("hello")
    (root / "sub" / "b.bin").write_bytes(bytes(range(256)) * 4)
    long_name = "x" * 120
    (root / "sub" / long_name).write_text("long")
    payload, stream = await _tar_bytes(root)
    destination = tmp_path / "dest dir"
    command = ts.build_extract_command(str(destination), parents=True)
    result = subprocess.run(
        ["/bin/sh", "-c", command],
        input=payload,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr.decode("utf-8", "replace")
    assert (destination / "a.txt").read_text() == "hello"
    assert (destination / "empty").is_dir()
    assert (destination / "sub" / "b.bin").read_bytes() == bytes(range(256)) * 4
    assert (destination / "sub" / long_name).read_text() == "long"
    assert stream.members == len(list(destination.rglob("*")))


def test_local_folder_rejects_symlink_and_special_files_with_relative_path(tmp_path):
    root = tmp_path / "src"
    root.mkdir()
    (root / "target.txt").write_text("secret")
    link = root / "sub" / "link"
    (root / "sub").mkdir()
    link.symlink_to("../target.txt")
    with pytest.raises(ts.UnsafeTarError) as info:
        ts.scan_local_folder(str(root))
    message = str(info.value)
    assert "symlink" in message
    assert "sub/link" in message
    assert "secret" not in message

    root2 = tmp_path / "src2"
    root2.mkdir()
    fifo = root2 / "pipe"
    os.mkfifo(fifo)
    with pytest.raises(ts.UnsafeTarError) as info:
        ts.scan_local_folder(str(root2))
    assert "special file" in str(info.value)
    assert "pipe" in str(info.value)

    root3 = tmp_path / "src3"
    root3.mkdir()
    unsafe = root3 / "suid"
    unsafe.write_text("x")
    os.chmod(unsafe, 0o4755)
    with pytest.raises(ts.UnsafeTarError) as info:
        ts.scan_local_folder(str(root3))
    assert "unsafe file mode" in str(info.value)
    assert "suid" in str(info.value)


@pytest.mark.parametrize("directory_mode", [0o2775, 0o3775])
def test_local_folder_masks_inherited_directory_mode_bits(
    tmp_path, directory_mode
):
    root = tmp_path / "src"
    shared = root / "shared"
    shared.mkdir(parents=True)
    (shared / "a.txt").write_text("hello")
    os.chmod(shared, directory_mode)
    assert stat_module.S_IMODE(os.stat(shared).st_mode) == directory_mode

    entries = ts.scan_local_folder(str(root))
    by_path = {entry.path: entry for entry in entries}
    assert by_path["shared"].kind == "directory"
    assert by_path["shared"].mode == 0o775
    assert by_path["shared/a.txt"].kind == "file"


def test_local_folder_rejects_setuid_directory(tmp_path):
    root = tmp_path / "src"
    suid_dir = root / "suid"
    suid_dir.mkdir(parents=True)
    os.chmod(suid_dir, 0o4775)
    with pytest.raises(ts.UnsafeTarError, match="unsafe file mode"):
        ts.scan_local_folder(str(root))


async def test_local_folder_rejects_intermediate_symlink_replacement(tmp_path):
    root = tmp_path / "root"
    (root / "sub").mkdir(parents=True)
    (root / "sub" / "a.txt").write_text("inside")
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "a.txt").write_text("SECRET")
    stream = ts.TarFolderStream(str(root))
    (root / "sub").rename(tmp_path / "original-sub")
    (root / "sub").symlink_to(outside, target_is_directory=True)
    data = bytearray()
    with pytest.raises(ts.UnsafeTarError) as info:
        async for chunk in stream:
            data.extend(chunk)
    assert "sub/a.txt" in str(info.value)
    assert b"SECRET" not in data


async def test_scan_rejects_directory_swap_without_entering_outside(
    tmp_path, monkeypatch
):
    root = tmp_path / "root"
    (root / "sub").mkdir(parents=True)
    (root / "sub" / "a.txt").write_text("inside")
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret.txt").write_text("SECRET")
    real_os = ts.os
    swapped = {"done": False}

    class SwapOS:
        def __getattr__(self, name):
            return getattr(real_os, name)

        def open(self, *args, **kwargs):
            return real_os.open(*args, **kwargs)

        def close(self, fd):
            return real_os.close(fd)

        def stat(self, path, *args, **kwargs):
            info = real_os.stat(path, *args, **kwargs)
            if (
                not swapped["done"]
                and path == "sub"
                and kwargs.get("dir_fd") is not None
                and stat_module.S_ISDIR(info.st_mode)
            ):
                swapped["done"] = True
                (root / "sub").rename(tmp_path / "original-sub")
                (root / "sub").symlink_to(
                    outside, target_is_directory=True
                )
            return info

    monkeypatch.setattr(ts, "os", SwapOS())
    with pytest.raises(ts.UnsafeTarError) as info:
        ts.scan_local_folder(str(root))
    assert "sub" in str(info.value)
    assert "SECRET" not in str(info.value)


async def test_producer_cancellation_during_traversal_closes_fds(
    tmp_path, monkeypatch
):
    root = tmp_path / "root"
    (root / "a_dir").mkdir(parents=True)
    (root / "a_dir" / "a.txt").write_text("hello")
    real_os = ts.os
    opened = set()

    class TrackingOS:
        def __getattr__(self, name):
            return getattr(real_os, name)

        def open(self, *args, **kwargs):
            fd = real_os.open(*args, **kwargs)
            opened.add(fd)
            return fd

        def close(self, fd):
            opened.discard(fd)
            return real_os.close(fd)

    monkeypatch.setattr(ts, "os", TrackingOS())
    stream = ts.TarFolderStream(str(root))
    started = asyncio.Event()
    release = asyncio.Event()
    chunks = []

    async def consume():
        try:
            async for chunk in stream:
                chunks.append(chunk)
                started.set()
                await release.wait()
        finally:
            await stream.aclose()

    task = asyncio.create_task(consume())
    await asyncio.wait_for(started.wait(), timeout=2)
    assert opened
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert opened == set()


async def test_local_folder_rejects_replaced_root_symlink(tmp_path):
    root = tmp_path / "root"
    root.mkdir()
    (root / "a.txt").write_text("inside")
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "a.txt").write_text("SECRET")
    stream = ts.TarFolderStream(str(root))
    root.rename(tmp_path / "original-root")
    root.symlink_to(outside, target_is_directory=True)
    data = bytearray()
    with pytest.raises(ts.UnsafeTarError, match="symlink"):
        async for chunk in stream:
            data.extend(chunk)
    assert b"SECRET" not in data


def test_local_folder_rejects_symlink_root_without_following(tmp_path):
    target = tmp_path / "real"
    target.mkdir()
    (target / "a.txt").write_text("x")
    link = tmp_path / "link"
    link.symlink_to(target)
    with pytest.raises(ts.UnsafeTarError, match="symlink"):
        ts.TarFolderStream(str(link))


@pytest.mark.parametrize("name", ["/etc/passwd", "../escape", "a/../b", "./a", "a//b"])
def test_validator_rejects_unsafe_member_paths(name):
    payload = _one_header_tar(name)
    validator = ts.TarStreamValidator()
    with pytest.raises(ts.UnsafeTarError):
        validator.feed(payload)


@pytest.mark.parametrize(
    ("typeflag", "expected"),
    [(b"2", "symlink"), (b"1", "hardlink"), (b"3", "special"), (b"6", "special")],
)
def test_validator_rejects_links_and_special_members(typeflag, expected):
    payload = _one_header_tar("bad-entry", typeflag=typeflag, data=b"")
    validator = ts.TarStreamValidator()
    with pytest.raises(ts.UnsafeTarError) as info:
        validator.feed(payload)
    assert expected in str(info.value)
    assert "bad-entry" in str(info.value)


def _metadata_tar(metadata_type, payload, *, entry_header=None):
    metadata_header = ts._build_header(
        b"PaxHeaders/meta", 0o644, len(payload), metadata_type, b"", 0
    )
    entry = (
        entry_header
        if entry_header is not None
        else ts._build_header(b"ok.txt", 0o644, 0, b"0", b"", 0)
    )
    return (
        metadata_header
        + payload
        + b"\x00" * ((-len(payload)) % ts.BLOCK_SIZE)
        + entry
        + b"\x00" * (2 * ts.BLOCK_SIZE)
    )


def test_validator_rejects_empty_and_zero_record_pax_metadata():
    for payload in (b"", b"0 \n", b"\n"):
        with pytest.raises(ts.MalformedTarError):
            ts.validate_tar_bytes(_metadata_tar(b"x", payload))
        with pytest.raises(ts.MalformedTarError):
            ts.validate_tar_bytes(
                ts._build_header(
                    b"PaxHeaders/meta",
                    0o644,
                    len(payload),
                    b"x",
                    b"",
                    0,
                )
                + payload
                + b"\x00" * ((-len(payload)) % ts.BLOCK_SIZE)
                + b"\x00" * (2 * ts.BLOCK_SIZE)
            )


def test_validator_accepts_pax_ignored_metadata_and_gnu_longname():
    pax = (
        ts._pax_record("mtime", b"1234567890")
        + ts._pax_record("atime", b"1234567890")
        + ts._pax_record("uid", b"1000")
        + ts._pax_record("uname", b"user")
    )
    assert ts.validate_tar_bytes(_metadata_tar(b"x", pax)) == 1

    longname = b"a" * 120 + b"\x00"
    assert ts.validate_tar_bytes(_metadata_tar(b"L", longname)) == 1
    with pytest.raises(ts.UnsafeTarError, match="evil"):
        ts.validate_tar_bytes(_metadata_tar(b"L", b"../evil\x00"))

    # Metadata-only PAX headers cannot dangle at end-of-archive.
    dangling = (
        ts._build_header(
            b"PaxHeaders/meta", 0o644, len(pax), b"x", b"", 0
        )
        + pax
        + b"\x00" * ((-len(pax)) % ts.BLOCK_SIZE)
        + b"\x00" * (2 * ts.BLOCK_SIZE)
    )
    with pytest.raises(ts.MalformedTarError, match="not followed"):
        ts.validate_tar_bytes(dangling)


def test_validator_rejects_invalid_header_path_even_with_valid_pax_override():
    pax = ts._pax_record("path", b"safe.txt")
    entry = ts._build_header(b"../evil", 0o644, 0, b"0", b"", 0)
    with pytest.raises(ts.UnsafeTarError):
        ts.validate_tar_bytes(_metadata_tar(b"x", pax, entry_header=entry))


@pytest.mark.parametrize(
    "path",
    [
        "a" * 100,
        "p" * 155 + "/" + "n" * 100,
        "p" * 154 + "/" + "n" * 100,
    ],
)
def test_ustar_name_prefix_boundaries_fit_without_pax(path):
    entry = ts.LocalEntry(
        path=path, kind="file", mode=0o644, size=0, mtime=0, source_path=""
    )
    pax_header, pax_payload, header = ts._entry_layout(entry)
    assert pax_header is None and pax_payload is None
    assert ts.validate_tar_bytes(header + b"\x00" * (2 * ts.BLOCK_SIZE)) == 1


@pytest.mark.parametrize(
    "path",
    [
        "a" * 101,
        "p" * 155 + "/" + "n" * 101,
    ],
)
def test_long_names_over_ustar_limits_use_safe_pax_fallback(path):
    entry = ts.LocalEntry(
        path=path, kind="file", mode=0o644, size=0, mtime=0, source_path=""
    )
    pax_header, pax_payload, header = ts._entry_layout(entry)
    assert pax_header is not None and pax_payload is not None
    full = (
        pax_header
        + pax_payload
        + b"\x00" * ((-len(pax_payload)) % ts.BLOCK_SIZE)
        + header
        + b"\x00" * (2 * ts.BLOCK_SIZE)
    )
    assert ts.validate_tar_bytes(full) == 1


def test_path_limit_fits_coherent_pax_metadata_limit():
    path = "a" * ts.MAX_PATH_BYTES
    assert ts.validate_member_path(path) == path
    record = ts._pax_record("path", path.encode("utf-8"))
    assert len(record) <= ts.MAX_METADATA_BYTES
    entry = ts.LocalEntry(
        path=path, kind="file", mode=0o644, size=0, mtime=0, source_path=""
    )
    pax_header, pax_payload, header = ts._entry_layout(entry)
    assert pax_header is not None and pax_payload is not None
    assert len(pax_payload) <= ts.MAX_METADATA_BYTES
    full = (
        pax_header
        + pax_payload
        + b"\x00" * ((-len(pax_payload)) % ts.BLOCK_SIZE)
        + header
        + b"\x00" * (2 * ts.BLOCK_SIZE)
    )
    assert ts.validate_tar_bytes(full) == 1
    with pytest.raises(ts.UnsafeTarError, match="too long") as info:
        ts.validate_member_path("a" * (ts.MAX_PATH_BYTES + 1))
    assert len(str(info.value)) < 512


def test_validator_rejects_pax_override_tricks_and_unsafe_modes():
    pax = ts._pax_record("path", b"../evil")
    pax_header = ts._build_header(
        b"PaxHeaders/path", 0o644, len(pax), b"x", b"", 0
    )
    pax_padding = b"\x00" * ((-len(pax)) % ts.BLOCK_SIZE)
    entry = ts._build_header(b"pax-entry", 0o644, 0, b"0", b"", 0)
    payload = pax_header + pax + pax_padding + entry + b"\x00" * 1024
    validator = ts.TarStreamValidator()
    with pytest.raises(ts.UnsafeTarError, match=r"\.\./evil"):
        validator.feed(payload)

    # Unsupported PAX keys (size/linkpath) are rejected before extraction.
    for key in ("linkpath", "size"):
        pax = ts._pax_record(key, b"x")
        pax_header = ts._build_header(
            b"PaxHeaders/path", 0o644, len(pax), b"x", b"", 0
        )
        payload = (
            pax_header
            + pax
            + b"\x00" * ((-len(pax)) % ts.BLOCK_SIZE)
            + entry
            + b"\x00" * 1024
        )
        with pytest.raises(ts.UnsafeTarError):
            ts.validate_tar_bytes(payload)

    with pytest.raises(ts.UnsafeTarError, match="unsafe file mode"):
        ts.validate_tar_bytes(_one_header_tar("suid", mode=0o4755))


def test_validator_allows_inherited_directory_bits_and_keeps_file_mode_strict():
    for mode in (0o2775, 0o3775):
        assert (
            ts.validate_tar_bytes(
                _one_header_tar(
                    "shared/", data=b"", mode=mode, typeflag=b"5"
                )
            )
            == 1
        )
    with pytest.raises(ts.UnsafeTarError, match="unsafe file mode"):
        ts.validate_tar_bytes(
            _one_header_tar(
                "shared/", data=b"", mode=0o4775, typeflag=b"5"
            )
        )
    for mode in (0o2755, 0o1644):
        with pytest.raises(ts.UnsafeTarError, match="unsafe file mode"):
            ts.validate_tar_bytes(_one_header_tar("file.txt", mode=mode))


def test_validator_rejects_malformed_truncated_and_trailing_data():
    valid = _one_header_tar("a.txt", data=b"payload")
    assert ts.validate_tar_bytes(valid) == 1

    bad_checksum = bytearray(valid)
    bad_checksum[150] = ord("7") if bad_checksum[150] != ord("7") else ord("6")
    with pytest.raises(ts.MalformedTarError, match="checksum"):
        ts.validate_tar_bytes(bytes(bad_checksum))

    with pytest.raises(ts.MalformedTarError, match="truncated"):
        ts.validate_tar_bytes(valid[: ts.BLOCK_SIZE + 100])
    with pytest.raises(ts.MalformedTarError, match="truncated"):
        ts.validate_tar_bytes(valid[:-ts.BLOCK_SIZE])
    with pytest.raises(ts.MalformedTarError, match="truncated"):
        ts.validate_tar_bytes(valid[: ts.BLOCK_SIZE - 1])

    with pytest.raises(ts.MalformedTarError, match="nonzero"):
        ts.validate_tar_bytes(valid + b"x" * ts.BLOCK_SIZE)


async def test_gateway_legacy_upload_tar_one_channel_roundtrip_and_audit(
    tmp_path, caplog
):
    gw = _gateway()
    conn = _FakeConnection()
    provider_calls = _install_provider(gw, conn)
    root = tmp_path / "src"
    (root / "sub").mkdir(parents=True)
    (root / "a.txt").write_text("hello")
    (root / "sub" / "b.bin").write_bytes(b"B" * 4096)
    payload, stream = await _tar_bytes(root)
    client = await _make_client(gw)
    caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
    try:
        resp = await client.put(
            "/v1/files/upload-tar",
            headers=_auth(),
            params={"target": "hal", "path": "/work/out dir"},
            data=payload,
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body == {
            "path": "/work/out dir",
            "bytes": len(payload),
            "members": stream.members,
            "complete": True,
        }
        assert provider_calls == ["hal"]
        assert len(conn.channels) == 1
        assert conn.sftp_opens == 0
        process = conn.channels[0]
        assert process.command == ts.build_extract_command("/work/out dir")
        assert bytes(process.stdin.data) == payload
        assert process.stdin.eof is True
        assert process.killed == 0
        assert process.closed >= 1
        with tarfile.open(fileobj=io.BytesIO(bytes(process.stdin.data)), mode="r:") as archive:
            extracted = {
                member.name: archive.extractfile(member).read()
                for member in archive.getmembers()
                if member.isfile()
            }
        assert extracted == {"a.txt": b"hello", "sub/b.bin": b"B" * 4096}
    finally:
        await client.close()
        await gw.stop()

    audits = [
        json.loads(record.getMessage()[len("slurm_audit ") :])
        for record in caplog.records
        if record.getMessage().startswith("slurm_audit ")
    ]
    assert audits
    audit = audits[-1]
    assert audit["event"] == "slurm_audit"
    assert audit["operation"] == "files"
    assert audit["target"] == "hal"
    assert audit["principal"] == "alpaka"
    assert audit["outcome"] == "success"
    assert audit["http_status"] == 200


async def test_gateway_streams_with_backpressure_and_bounded_stderr():
    gate = asyncio.Event()
    conn = _FakeConnection(drain_gate=gate)
    process = await conn.create_process(ts.build_extract_command("/dest"))
    process.stdin.drain_gate = gate
    tar_payload = _one_header_tar("a", data=b"x" * 1024)
    pieces = [tar_payload[i : i + 128] for i in range(0, len(tar_payload), 128)]
    progress = {"index": 0}

    async def source():
        for piece in pieces:
            progress["index"] += 1
            yield piece

    task = asyncio.create_task(
        ts.stream_tar_to_process(process, source(), max_bytes=len(tar_payload))
    )
    await asyncio.wait_for(process.stdin.drain_started.wait(), timeout=2)
    # The first write is blocked in drain; the source must not have been
    # consumed into an unbounded buffer.
    assert progress["index"] < len(pieces)
    gate.set()
    result = await asyncio.wait_for(task, timeout=2)
    assert result.bytes == len(tar_payload)
    assert result.members == 1
    assert bytes(process.stdin.data) == tar_payload
    assert progress["index"] == len(pieces)


async def test_gateway_remote_failure_stderr_is_bounded(tmp_path):
    gw = _gateway()
    conn = _FakeConnection(
        exit_status_on_eof=2, stderr_chunks=[b"E" * 20000]
    )
    _install_provider(gw, conn)
    payload = _one_header_tar("a.txt")
    client = await _make_client(gw)
    try:
        resp = await client.put(
            "/v1/files/upload-tar",
            headers=_auth(),
            params={"target": "hal", "path": "/dest"},
            data=payload,
        )
        assert resp.status == 502
        text = await resp.text()
        assert "remote tar extraction failed" in text
        assert "exit status 2" in text
        assert len(text) < 512
        assert "E" * 300 not in text
        assert conn.channels[0].killed == 0
    finally:
        await client.close()
        await gw.stop()


async def test_gateway_rejects_malformed_truncated_and_size_overflow_with_cleanup(
    tmp_path,
):
    gw = _gateway(max_body_bytes=4096)
    conn = _FakeConnection()
    _install_provider(gw, conn)
    client = await _make_client(gw)
    try:
        valid = _one_header_tar("a.txt", data=b"x" * 100)
        too_big = b"a" * 5000
        resp = await client.put(
            "/v1/files/upload-tar",
            headers=_auth(),
            params={"target": "hal", "path": "/dest"},
            data=too_big,
        )
        assert resp.status == 413
        body = await resp.json()
        assert body["code"] == "request_too_large"
        assert body["message"] == "request body exceeds the permitted size"
        assert conn.channels == []

        # Chunked body without Content-Length overflow kills the channel.
        async def chunks():
            yield b"a" * 3000
            yield b"b" * 3000

        resp = await client.put(
            "/v1/files/upload-tar",
            headers=_auth(),
            params={"target": "hal", "path": "/dest"},
            data=chunks(),
        )
        assert resp.status == 413
        assert (await resp.json())["code"] == "request_too_large"
        assert len(conn.channels) == 1
        overflow_process = conn.channels[0]
        assert overflow_process.killed >= 1
        assert overflow_process.closed >= 1
        assert overflow_process.stdin.eof is False

        malformed_cases = (
            b"not a tar archive",
            valid[:-ts.BLOCK_SIZE],
            valid[: ts.BLOCK_SIZE + 10],
        )
        for index, payload in enumerate(malformed_cases, start=1):
            resp = await client.put(
                "/v1/files/upload-tar",
                headers=_auth(),
                params={"target": "hal", "path": "/dest"},
                data=payload,
            )
            assert resp.status == 400
            body = await resp.json()
            assert body["code"] == "invalid_request"
            assert len(body["message"]) < 512
            assert "Traceback" not in body["message"]
            process = conn.channels[index]
            assert process.killed >= 1
            assert process.closed >= 1
            assert process.stdin.eof is False
    finally:
        await client.close()
        await gw.stop()


async def test_stream_tar_to_process_cancellation_kills_and_closes():
    gate = asyncio.Event()
    conn = _FakeConnection(drain_gate=gate)
    process = await conn.create_process("tar")
    process.stdin.drain_gate = gate
    payload = _one_header_tar("a.txt", data=b"x" * 512)
    pieces = [payload[i : i + 128] for i in range(0, len(payload), 128)]

    async def source():
        for piece in pieces:
            yield piece

    task = asyncio.create_task(ts.stream_tar_to_process(process, source()))
    await asyncio.wait_for(process.stdin.drain_started.wait(), timeout=2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert process.killed >= 1
    assert process.closed >= 1
    assert process.stdin.closed is True


async def test_gateway_upload_tar_legacy_acl_and_job_override_parity():
    gw = _gateway()
    conn = _FakeConnection()
    _install_provider(gw, conn)
    payload = _one_header_tar("a.txt")
    client = await _make_client(gw)
    try:
        denied = await client.put(
            "/v1/files/upload-tar",
            headers=_auth(),
            params={"target": "gpu03", "path": "/dest"},
            data=payload,
        )
        assert denied.status == 403
        legacy_job = await client.put(
            "/v1/files/upload-tar",
            headers=_auth(),
            params={
                "target": "hal",
                "path": "/dest",
                "job_id": "job-" + "0" * 32,
            },
            data=payload,
        )
        assert legacy_job.status == 400
        assert "'job_id' is only valid on a Slurm job target" in await legacy_job.text()
        assert conn.channels == []
    finally:
        await client.close()
        await gw.stop()


async def test_process_session_retries_channel_refusal_without_discard(
    monkeypatch,
):
    from compute_mcp.ssh_backend import SSHBackend, SSHError

    monkeypatch.setattr(
        "compute_mcp.ssh_backend.SFTP_OPEN_BACKOFF_BASE", 0.0
    )
    conn = _ChannelRetryConnection([asyncssh.OPEN_CONNECT_FAILED])
    backend = SSHBackend()
    discarded = []

    async def fake_discard(connection):
        discarded.append(connection)

    monkeypatch.setattr(backend, "discard_connection", fake_discard)
    async with backend.process_session(conn, "tar") as process:
        assert isinstance(process, _FakeProcess)
    assert conn.attempts == 2
    assert discarded == []
    assert conn.closed is False

    failing = _ChannelRetryConnection(
        [
            asyncssh.OPEN_CONNECT_FAILED,
            asyncssh.OPEN_CONNECT_FAILED,
            asyncssh.OPEN_CONNECT_FAILED,
        ]
    )
    with pytest.raises(SSHError) as info:
        async with backend.process_session(failing, "tar"):
            raise AssertionError("channel must not be yielded")
    assert failing.attempts == 3
    assert discarded == []
    assert failing.closed is False
    assert "MaxSessions" in str(info.value)


async def test_gateway_legacy_upload_tar_retries_channel_without_discard(
    monkeypatch,
):
    gw = _gateway()
    conn = _ChannelRetryConnection([asyncssh.OPEN_CONNECT_FAILED])
    _install_provider(gw, conn)
    gw.backend._connections["hal"] = (conn, "127.0.0.1:9")
    monkeypatch.setattr(
        "compute_mcp.ssh_backend.SFTP_OPEN_BACKOFF_BASE", 0.0
    )
    discarded = []

    async def fake_discard(connection):
        discarded.append(connection)

    monkeypatch.setattr(gw.backend, "discard_connection", fake_discard)
    client = await _make_client(gw)
    try:
        resp = await client.put(
            "/v1/files/upload-tar",
            headers=_auth(),
            params={"target": "hal", "path": "/dest"},
            data=_one_header_tar("a.txt"),
        )
        assert resp.status == 200, await resp.text()
        assert conn.attempts == 2
        assert len(conn.channels) == 1
        assert discarded == []
        assert "hal" in gw.backend.known_targets()
        assert conn.closed is False
    finally:
        await client.close()
        await gw.stop()


async def test_gateway_legacy_upload_tar_shares_channel_budget(monkeypatch):
    monkeypatch.setattr("compute_mcp.ssh_backend.MAX_SFTP_SESSIONS", 1)
    gate = asyncio.Event()
    gw = _gateway()
    conn = _FakeConnection(drain_gate=gate)
    _install_provider(gw, conn)
    gw.backend._connections["hal"] = (conn, "127.0.0.1:9")
    payload = _one_header_tar("a.txt", data=b"x" * 128)
    client = await _make_client(gw)
    try:
        first = asyncio.create_task(
            client.put(
                "/v1/files/upload-tar",
                headers=_auth(),
                params={"target": "hal", "path": "/first"},
                data=payload,
            )
        )
        for _ in range(200):
            if conn.channels:
                break
            await asyncio.sleep(0.01)
        assert conn.channels
        await asyncio.wait_for(
            conn.channels[0].stdin.drain_started.wait(), timeout=2
        )
        second = asyncio.create_task(
            client.put(
                "/v1/files/upload-tar",
                headers=_auth(),
                params={"target": "hal", "path": "/second"},
                data=payload,
            )
        )
        await asyncio.sleep(0.05)
        assert len(conn.channels) == 1
        assert not second.done()
        gate.set()
        responses = await asyncio.wait_for(
            asyncio.gather(first, second), timeout=2
        )
        assert [response.status for response in responses] == [200, 200]
        assert len(conn.channels) == 2
    finally:
        await client.close()
        await gw.stop()


async def test_legacy_sftp_and_tar_share_channel_budget_and_open_lock(
    monkeypatch,
):
    monkeypatch.setattr("compute_mcp.ssh_backend.MAX_SFTP_SESSIONS", 1)
    gw = _gateway()
    conn = _MixedConnection()
    _install_provider(gw, conn)
    gw.backend._connections["hal"] = (conn, "127.0.0.1:9")
    discarded = []

    async def fake_discard(connection):
        discarded.append(connection)

    monkeypatch.setattr(gw.backend, "discard_connection", fake_discard)
    payload = _one_header_tar("a.txt")
    client = await _make_client(gw)
    try:
        async with gw.backend.sftp_client(conn, max_sessions=1):
            upload = asyncio.create_task(
                client.put(
                    "/v1/files/upload-tar",
                    headers=_auth(),
                    params={"target": "hal", "path": "/dest"},
                    data=payload,
                )
            )
            await asyncio.sleep(0.05)
            assert conn.channels == []
            assert not upload.done()
        resp = await asyncio.wait_for(upload, timeout=2)
        assert resp.status == 200, await resp.text()
        assert len(conn.channels) == 1
        assert conn.sftp_clients[0].exited is True
        assert discarded == []
        assert "hal" in gw.backend.known_targets()
        assert conn.closed is False
    finally:
        await client.close()
        await gw.stop()

    # The same open lock serializes SFTP open and tar channel open when budget
    # has room for both.
    monkeypatch.setattr("compute_mcp.ssh_backend.MAX_SFTP_SESSIONS", 2)
    gw2 = _gateway()
    conn2 = _MixedConnection()
    conn2.release_sftp_open = asyncio.Event()
    _install_provider(gw2, conn2)
    gw2.backend._connections["hal"] = (conn2, "127.0.0.1:9")
    discarded2 = []

    async def fake_discard2(connection):
        discarded2.append(connection)

    monkeypatch.setattr(gw2.backend, "discard_connection", fake_discard2)
    client2 = await _make_client(gw2)
    sftp_task = None
    try:
        async def use_sftp():
            async with gw2.backend.sftp_client(conn2, max_sessions=2):
                await asyncio.sleep(0.02)

        sftp_task = asyncio.create_task(use_sftp())
        await asyncio.wait_for(conn2.sftp_open_started.wait(), timeout=2)
        upload2 = asyncio.create_task(
            client2.put(
                "/v1/files/upload-tar",
                headers=_auth(),
                params={"target": "hal", "path": "/dest2"},
                data=payload,
            )
        )
        await asyncio.sleep(0.05)
        assert conn2.process_started.is_set() is False
        assert conn2.channels == []
        conn2.release_sftp_open.set()
        resp2 = await asyncio.wait_for(upload2, timeout=2)
        assert resp2.status == 200, await resp2.text()
        await asyncio.wait_for(sftp_task, timeout=2)
        assert conn2.process_started.is_set() is True
        assert len(conn2.channels) == 1
        assert discarded2 == []
        assert "hal" in gw2.backend.known_targets()
        assert conn2.closed is False
    finally:
        if sftp_task is not None and not sftp_task.done():
            sftp_task.cancel()
            with contextlib.suppress(Exception):
                await sftp_task
        await client2.close()
        await gw2.stop()


async def test_gateway_legacy_dedicated_upload_tar_closes_connection():
    gw = _gateway(dedicated=True)
    conn = _FakeConnection()
    _install_provider(gw, conn)
    client = await _make_client(gw)
    try:
        resp = await client.put(
            "/v1/files/upload-tar",
            headers=_auth(),
            params={"target": "hal", "path": "/dest"},
            data=_one_header_tar("a.txt"),
        )
        assert resp.status == 200, await resp.text()
        assert len(conn.channels) == 1
        assert conn.closed is True
        assert conn.close_calls == 1
    finally:
        await client.close()
        await gw.stop()


async def test_gateway_upload_tar_http_disconnect_cleans_process(tmp_path):
    gw = _gateway()
    conn = _FakeConnection()
    _install_provider(gw, conn)
    payload, _ = await _tar_bytes(_make_local_src(tmp_path))
    client = await _make_client(gw)
    writer = None
    try:
        _reader, writer = await asyncio.open_connection(
            "127.0.0.1", client.server.port
        )
        headers = (
            "PUT /v1/files/upload-tar?target=hal&path=/dest HTTP/1.1\r\n"
            f"Host: 127.0.0.1:{client.server.port}\r\n"
            "Authorization: Bearer alpaka-token\r\n"
            f"Content-Length: {len(payload) + 4096}\r\n"
            "Content-Type: application/octet-stream\r\n"
            "Connection: close\r\n\r\n"
        )
        writer.write(headers.encode("ascii") + payload[:600])
        await writer.drain()
        for _ in range(200):
            if conn.channels and conn.channels[0].stdin.writes:
                break
            await asyncio.sleep(0.01)
        assert conn.channels and conn.channels[0].stdin.writes
        writer.close()
        with contextlib.suppress(Exception):
            await writer.wait_closed()
        writer = None
        for _ in range(200):
            if conn.channels[0].killed >= 1 and conn.channels[0].closed >= 1:
                break
            await asyncio.sleep(0.01)
        assert conn.channels[0].killed >= 1
        assert conn.channels[0].closed >= 1
    finally:
        if writer is not None:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()
        await client.close()
        await gw.stop()


async def test_mcp_upload_tar_cancellation_closes_local_fds(tmp_path, monkeypatch):
    root = tmp_path / "src"
    root.mkdir()
    (root / "big.bin").write_bytes(b"x" * (200 * 1024))
    real_os = ts.os
    opened = set()

    class TrackingOS:
        def __getattr__(self, name):
            return getattr(real_os, name)

        def open(self, *args, **kwargs):
            fd = real_os.open(*args, **kwargs)
            opened.add(fd)
            return fd

        def close(self, fd):
            opened.discard(fd)
            return real_os.close(fd)

    monkeypatch.setattr(ts, "os", TrackingOS())
    seen = {}

    class CancelContext:
        def __init__(self, data):
            self.data = data

        async def __aenter__(self):
            iterator = self.data.__aiter__()
            seen["header"] = await iterator.__anext__()
            seen["file_chunk"] = await iterator.__anext__()
            seen["open_fds"] = set(opened)
            raise asyncio.CancelledError()

        async def __aexit__(self, *exc):
            return False

    class CancelSession:
        def put(self, url, *, params, data, headers):
            return CancelContext(data)

    client = GatewayClient("http://unused", "tok")

    async def fake_session():
        return CancelSession()

    client.session = fake_session
    with pytest.raises(asyncio.CancelledError):
        await client.upload_tar("hal", str(root), "/dest")
    assert seen["open_fds"], "producer should have an open local fd"
    assert opened == set()


def _make_local_src(tmp_path):
    root = tmp_path / "src"
    (root / "sub").mkdir(parents=True)
    (root / "a.txt").write_text("hello")
    (root / "sub" / "b.bin").write_bytes(b"B" * 1024)
    return root


async def test_mcp_file_upload_tar_streams_folder_and_surfaces_errors(tmp_path):
    gw = _gateway(max_body_bytes=1024 * 1024)
    conn = _FakeConnection()
    _install_provider(gw, conn)
    server = TestServer(gw.create_app())
    await server.start_server()
    base = str(server.make_url("/")).rstrip("/")
    client = GatewayClient(base, "alpaka-token")
    try:
        root = tmp_path / "src"
        (root / "sub").mkdir(parents=True)
        (root / "a.txt").write_text("hello")
        (root / "sub" / "b.bin").write_bytes(b"B" * 2048)
        mcp = build_server(client)
        result = await mcp.call_tool(
            "computeMCP_file_upload_tar",
            {
                "target": "hal",
                "local_path": str(root),
                "remote_path": "/remote/dst",
                "parents": False,
            },
        )
        body = json.loads(result.content[0].text)
        assert body["path"] == "/remote/dst"
        assert body["members"] == 3
        assert body["complete"] is True
        assert body["bytes"] > 2048
        assert len(conn.channels) == 1
        assert conn.sftp_opens == 0
        process = conn.channels[0]
        assert process.command == ts.build_extract_command(
            "/remote/dst", parents=False
        )
        assert len(process.stdin.data) == body["bytes"]
        with tarfile.open(
            fileobj=io.BytesIO(bytes(process.stdin.data)), mode="r:"
        ) as archive:
            assert set(archive.getnames()) == {"a.txt", "sub", "sub/b.bin"}

        # Missing local directory fails before any HTTP/channel work.
        channels_before = len(conn.channels)
        with pytest.raises(Exception) as excinfo:
            await mcp.call_tool(
                "computeMCP_file_upload_tar",
                {
                    "target": "hal",
                    "local_path": str(tmp_path / "missing"),
                    "remote_path": "/remote/dst",
                },
            )
        assert "local directory not found" in str(excinfo.value)
        assert len(conn.channels) == channels_before

        # Invalid target/job validation is rejected before local work.
        for args in (
            {"target": "", "local_path": str(root), "remote_path": "/x"},
            {
                "target": "hal",
                "local_path": str(root),
                "remote_path": "/x",
                "job_id": "",
            },
        ):
            with pytest.raises(Exception) as excinfo:
                await mcp.call_tool("computeMCP_file_upload_tar", args)
            assert "invalid_request" in str(excinfo.value)
        assert len(conn.channels) == channels_before
    finally:
        await client.close()
        await server.close()
        await gw.stop()


async def test_gateway_job_scoped_upload_tar_404_parity_and_audit(
    tmp_path, monkeypatch, caplog
):
    from compute_mcp.files import JOB_ACCESS_DENIED_MESSAGE
    from test_gateway_job_wiring import _auth as job_auth
    from test_gateway_job_wiring import _wired

    async with _wired(tmp_path, monkeypatch, b_owner="other") as h:
        fake_conn = _FakeConnection()

        @contextlib.asynccontextmanager
        async def fake_session(conn, command):
            process = await fake_conn.create_process(command)
            try:
                yield process
            finally:
                await ts.close_process(process)

        async def forbidden_sftp(conn):
            raise AssertionError("tar upload must not open SFTP")

        h.gw.files._exec_session = fake_session
        h.gw.files._sftp_session = forbidden_sftp
        root = tmp_path / "src"
        (root / "sub").mkdir(parents=True)
        (root / "a.txt").write_text("hello")
        (root / "sub" / "b.bin").write_bytes(b"B" * 2048)
        payload, stream = await _tar_bytes(root)
        headers = job_auth("agent-token")

        foreign = h.records["B"].job_id
        unknown = "job-" + "0" * 32
        responses = []
        for job_id in (foreign, unknown):
            responses.append(
                await h.client.put(
                    "/v1/files/upload-tar",
                    headers=headers,
                    params={
                        "target": "frontier",
                        "job_id": job_id,
                        "path": "/dest",
                    },
                    data=payload,
                )
            )
        assert [r.status for r in responses] == [404, 404]
        texts = [await r.text() for r in responses]
        assert texts[0] == texts[1] == JOB_ACCESS_DENIED_MESSAGE
        assert fake_conn.channels == []
        assert h.gw.files._states == {}
        assert h.gw.backend.known_jobs() == []

        # Omitted job_id selects the shared job only, on its own connection.
        caplog.set_level(logging.INFO, logger="compute_mcp.gateway")
        resp = await h.client.put(
            "/v1/files/upload-tar",
            headers=headers,
            params={"target": "frontier", "path": "/shared-dest"},
            data=payload,
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body == {
            "path": "/shared-dest",
            "bytes": len(payload),
            "members": stream.members,
            "complete": True,
        }
        assert len(fake_conn.channels) == 1
        process = fake_conn.channels[0]
        assert process.command == ts.build_extract_command("/shared-dest")
        assert bytes(process.stdin.data) == payload
        assert process.stdin.eof is True
        audits = [
            json.loads(record.getMessage()[len("slurm_audit ") :])
            for record in caplog.records
            if record.getMessage().startswith("slurm_audit ")
        ]
        assert audits
        audit = audits[-1]
        assert audit["operation"] == "files"
        assert audit["target"] == "frontier"
        assert audit["job_id"] == h.records["S"].job_id
        assert audit["outcome"] == "success"
        assert audit["http_status"] == 200

        # Authorized explicit private job_id succeeds and audits that job.
        caplog.clear()
        private = h.records["A"].job_id
        resp = await h.client.put(
            "/v1/files/upload-tar",
            headers=headers,
            params={
                "target": "frontier",
                "job_id": private,
                "path": "/private-dest",
            },
            data=payload,
        )
        assert resp.status == 200, await resp.text()
        body = await resp.json()
        assert body == {
            "path": "/private-dest",
            "bytes": len(payload),
            "members": stream.members,
            "complete": True,
        }
        assert len(fake_conn.channels) == 2
        private_process = fake_conn.channels[1]
        assert private_process.command == ts.build_extract_command(
            "/private-dest"
        )
        assert bytes(private_process.stdin.data) == payload
        audits = [
            json.loads(record.getMessage()[len("slurm_audit ") :])
            for record in caplog.records
            if record.getMessage().startswith("slurm_audit ")
        ]
        assert audits
        audit = audits[-1]
        assert audit["operation"] == "files"
        assert audit["target"] == "frontier"
        assert audit["job_id"] == private
        assert audit["outcome"] == "success"
        assert audit["http_status"] == 200


async def test_mcp_file_upload_tar_surfaces_request_too_large(tmp_path):
    gw = _gateway(max_body_bytes=256)
    conn = _FakeConnection()
    _install_provider(gw, conn)
    server = TestServer(gw.create_app())
    await server.start_server()
    base = str(server.make_url("/")).rstrip("/")
    client = GatewayClient(base, "alpaka-token")
    try:
        root = tmp_path / "src"
        root.mkdir()
        (root / "big.bin").write_bytes(b"b" * 512)
        mcp = build_server(client)
        with pytest.raises(Exception) as excinfo:
            await mcp.call_tool(
                "computeMCP_file_upload_tar",
                {
                    "target": "hal",
                    "local_path": str(root),
                    "remote_path": "/dest",
                },
            )
        text = str(excinfo.value)
        assert "request_too_large" in text
        assert "request body exceeds the permitted size" in text
        assert "Traceback" not in text
        assert len(text) < 512
        assert conn.channels == []
    finally:
        await client.close()
        await server.close()
        await gw.stop()
