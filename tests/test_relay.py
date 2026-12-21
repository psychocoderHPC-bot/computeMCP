# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Tests for the Slurm loopback relay script's CLI modes."""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
RELAY = REPO / "src" / "compute_mcp" / "bundles" / "computemcp-slurm" / "computemcp-relay.py"


def _relay_env() -> dict[str, str]:
    env = os.environ.copy()
    env["COMPUTEMCP_CONTAINER_PORT"] = "2222"
    env["COMPUTEMCP_CPU_BIND"] = "none"
    return env


def _wait_for_ready(path: Path, timeout: float = 5.0) -> tuple[int, int]:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            text = path.read_text().strip()
            fields = text.split()
            if len(fields) == 2 and all(field.isdigit() for field in fields):
                return int(fields[0]), int(fields[1])
        time.sleep(0.02)
    raise AssertionError(f"relay did not publish ready file {path}")


def _stop(proc: subprocess.Popen[bytes]) -> None:
    if proc.poll() is None:
        proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def test_connect_half_closes_on_stdin_eof_and_exits():
    server = socket.socket()
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("127.0.0.1", 0))
    server.listen(1)
    port = server.getsockname()[1]
    seen: dict[str, object] = {}

    def serve() -> None:
        try:
            with server:
                conn, _ = server.accept()
                with conn:
                    conn.settimeout(5)
                    chunks = []
                    while True:
                        data = conn.recv(4096)
                        if not data:
                            break
                        chunks.append(data)
                    seen["payload"] = b"".join(chunks)
                    seen["eof"] = True
                    conn.sendall(b"server-ok")
                    conn.shutdown(socket.SHUT_WR)
        except BaseException as error:  # pragma: no cover - surfaced by assertion
            seen["error"] = error

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    proc = subprocess.Popen(
        [sys.executable, str(RELAY), "--connect", str(port)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        out, err = proc.communicate(input=b"hello", timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        out, err = proc.communicate()
        raise AssertionError(f"--connect did not exit after server EOF: {err!r}")
    finally:
        thread.join(timeout=5)

    assert "error" not in seen, seen.get("error")
    assert seen.get("eof") is True
    assert seen.get("payload") == b"hello"
    assert proc.returncode == 0, err
    assert out == b"server-ok"
    assert err == b""


def test_server_accepts_positional_ready_alias(tmp_path):
    ready = tmp_path / "relay.ready"
    proc = subprocess.Popen(
        [sys.executable, str(RELAY), "0", "12345", "node1", str(ready)],
        env=_relay_env(),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        pid, port = _wait_for_ready(ready)
        assert pid == proc.pid
        assert 1 <= port <= 65535
    finally:
        _stop(proc)


def test_server_accepts_ready_file_flag(tmp_path):
    ready = tmp_path / "relay.ready"
    proc = subprocess.Popen(
        [
            sys.executable,
            str(RELAY),
            "--job-id",
            "job-1",
            "--ready-file",
            str(ready),
            "0",
            "12345",
            "node1",
        ],
        env=_relay_env(),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        pid, port = _wait_for_ready(ready)
        assert pid == proc.pid
        assert 1 <= port <= 65535
    finally:
        _stop(proc)


def test_server_rejects_both_ready_forms(tmp_path):
    ready = tmp_path / "relay.ready"
    result = subprocess.run(
        [
            sys.executable,
            str(RELAY),
            "--ready-file",
            str(ready),
            "0",
            "12345",
            "node1",
            str(ready),
        ],
        env=_relay_env(),
        capture_output=True,
        text=True,
        timeout=5,
    )
    assert result.returncode != 0
    assert "not both" in result.stderr
