# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Receiver-level validation boundary tests through the real gateway app."""

from __future__ import annotations

import json
from types import TracebackType
from typing import TypeGuard

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from compute_mcp import gateway as gateway_module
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
from compute_mcp.schemas.base import BoundaryError
from compute_mcp.schemas.responses import (
    JobListResponse,
    parse_gateway_error_envelope,
    parse_response,
)


def _make_gateway() -> Gateway:
    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(
            kind="direct", remote_host="127.0.0.1", remote_port=9
        ),
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    cfg = GatewayConfig(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets={"hal": target},
        clients={
            "alpaka": ClientConfig(
                client_id="alpaka",
                token_sha256=hash_token("alpaka-token"),
                targets=("hal",),
                label="alpaka project",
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


async def _make_client(
    gw: Gateway,
) -> TestClient[web.Request, web.Application]:
    client = TestClient(TestServer(gw.create_app()))
    await client.start_server()
    return client


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _is_str_key_dict(value: object) -> TypeGuard[dict[str, object]]:
    return isinstance(value, dict)


def _json_object(text: str) -> dict[str, object]:
    raw: object = json.loads(text)
    assert _is_str_key_dict(raw)
    return raw


class _FakeResult:
    def __init__(
        self,
        exit_status: int = 0,
        stdout: bytes = b"",
        stderr: bytes = b"",
    ) -> None:
        self.exit_status = exit_status
        self.stdout = stdout
        self.stderr = stderr


class _FakeSftpContext:
    async def __aenter__(self) -> object:
        return object()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> bool:
        return False


async def test_invalid_exec_is_rejected_before_any_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gw = _make_gateway()
    calls: list[str] = []

    async def fake_provider(name: str) -> tuple[TargetConfig, object]:
        calls.append("provider")
        return gw.config.targets[name], object()

    async def fake_run(
        conn: object,
        command: str,
        cwd: str | None = None,
        timeout: float | None = None,
        env: dict[str, str] | None = None,
        stdin: str | None = None,
    ) -> _FakeResult:
        calls.append("run")
        raise AssertionError("backend run must not be reached")

    monkeypatch.setattr(gw, "_connection_provider", fake_provider)
    monkeypatch.setattr(gw.backend, "run", fake_run)
    client = await _make_client(gw)
    try:
        secret = "TOP-SECRET-EXEC-VALUE"
        resp = await client.post(
            "/v1/exec",
            headers=_auth("alpaka-token"),
            json={
                "target": "hal",
                "command": "true",
                "timeout": secret,
                "env": secret,
            },
        )
        assert resp.status == 400
        text = await resp.text()
        body = _json_object(text)
        assert body["code"] == "invalid_request"
        assert "timeout" in str(body["message"])
        assert "env" in str(body["message"])
        assert secret not in text
        assert calls == []
    finally:
        await client.close()


async def test_invalid_file_write_is_rejected_before_sftp_or_connect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gw = _make_gateway()
    calls: list[str] = []

    async def fake_provider(name: str) -> tuple[TargetConfig, object]:
        calls.append("provider")
        return gw.config.targets[name], object()

    def fake_sftp_client(conn: object) -> _FakeSftpContext:
        calls.append("sftp")
        return _FakeSftpContext()

    monkeypatch.setattr(gw, "_connection_provider", fake_provider)
    monkeypatch.setattr(gw.backend, "sftp_client", fake_sftp_client)
    client = await _make_client(gw)
    try:
        secret = "TOP-SECRET-PATH"
        resp = await client.put(
            "/v1/files/write",
            headers=_auth("alpaka-token"),
            params={"target": "hal"},
            json={"path": [secret], "content": "x"},
        )
        assert resp.status == 400
        text = await resp.text()
        body = _json_object(text)
        assert body["code"] == "invalid_request"
        assert "path" in str(body["message"])
        assert secret not in text
        assert calls == []
    finally:
        await client.close()


async def test_invalid_session_resize_is_rejected_before_session_lookup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gw = _make_gateway()
    calls: list[str] = []

    def fake_get_public(
        session_id: str,
        client_id: str,
        *,
        admin: bool = False,
    ) -> object:
        calls.append("get_public")
        raise AssertionError("session lookup must not be reached")

    async def fake_resize(
        session_id: str,
        client_id: str,
        columns: int,
        rows: int,
        *,
        recheck: object = None,
    ) -> None:
        calls.append("resize")

    monkeypatch.setattr(gw.sessions, "get_public", fake_get_public)
    monkeypatch.setattr(gw.sessions, "resize", fake_resize)
    client = await _make_client(gw)
    try:
        secret = "TOP-SECRET-COLUMNS"
        resp = await client.post(
            "/v1/sessions/session-x/resize",
            headers=_auth("alpaka-token"),
            json={"columns": secret, "rows": 24},
        )
        assert resp.status == 400
        text = await resp.text()
        body = _json_object(text)
        assert body["code"] == "invalid_request"
        assert "columns" in str(body["message"])
        assert secret not in text
        assert calls == []
    finally:
        await client.close()


async def test_valid_exec_reaches_backend_with_compatible_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gw = _make_gateway()
    provider_calls: list[str] = []
    seen: dict[str, object] = {}

    async def fake_provider(name: str) -> tuple[TargetConfig, object]:
        provider_calls.append(name)
        return gw.config.targets[name], object()

    async def fake_run(
        conn: object,
        command: str,
        cwd: str | None = None,
        timeout: float | None = None,
        env: dict[str, str] | None = None,
        stdin: str | None = None,
    ) -> _FakeResult:
        seen.update(
            command=command,
            cwd=cwd,
            timeout=timeout,
            env=env,
            stdin=stdin,
        )
        return _FakeResult(stdout=b"ok\n")

    monkeypatch.setattr(gw, "_connection_provider", fake_provider)
    monkeypatch.setattr(gw.backend, "run", fake_run)
    client = await _make_client(gw)
    try:
        resp = await client.post(
            "/v1/exec",
            headers=_auth("alpaka-token"),
            json={
                "target": "hal",
                "command": "cat",
                "cwd": "",
                "stdin": "hello\n",
                "timeout": "",
                "env": {"COUNT": 2, "FLAG": True},
                "unknown_legacy_key": 1,
            },
        )
        assert resp.status == 200, await resp.text()
        body = _json_object(await resp.text())
        assert body["stdout"] == "ok\n"
        assert provider_calls == ["hal"]
        assert seen["command"] == "cat"
        assert seen["cwd"] == ""
        assert seen["stdin"] == "hello\n"
        assert seen["timeout"] == float(gw.config.server.exec_timeout)
        assert seen["env"] == {"COUNT": "2", "FLAG": "True"}
    finally:
        await client.close()


async def test_valid_file_write_reaches_sftp_side_effect_path(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gw = _make_gateway()
    calls: list[object] = []

    async def fake_provider(name: str) -> tuple[TargetConfig, object]:
        calls.append(("provider", name))
        return gw.config.targets[name], object()

    def fake_sftp_client(conn: object) -> _FakeSftpContext:
        calls.append("sftp")
        return _FakeSftpContext()

    async def fake_files_write(
        sftp: object, path: str, content: bytes
    ) -> dict[str, object]:
        calls.append(("write", path, content))
        return {"path": path, "written": len(content)}

    monkeypatch.setattr(gw, "_connection_provider", fake_provider)
    monkeypatch.setattr(gw.backend, "sftp_client", fake_sftp_client)
    monkeypatch.setattr(gateway_module, "files_write", fake_files_write)
    client = await _make_client(gw)
    try:
        resp = await client.put(
            "/v1/files/write",
            headers=_auth("alpaka-token"),
            params={"target": "hal"},
            json={"path": "/work/x.txt", "content": "hello", "encoding": "utf-8"},
        )
        assert resp.status == 200, await resp.text()
        body = _json_object(await resp.text())
        assert body["written"] == 5
        assert ("provider", "hal") in calls
        assert "sftp" in calls
        assert ("write", "/work/x.txt", b"hello") in calls
    finally:
        await client.close()


async def test_unauthenticated_invalid_request_is_still_401() -> None:
    gw = _make_gateway()
    client = await _make_client(gw)
    try:
        resp = await client.post(
            "/v1/exec",
            json={"target": "hal", "command": "true", "timeout": "bad"},
        )
        assert resp.status == 401
    finally:
        await client.close()


async def test_existing_operational_job_check_still_runs_after_validation() -> None:
    gw = _make_gateway()
    client = await _make_client(gw)
    try:
        job_id = "job-" + "0" * 32
        resp = await client.post(
            "/v1/exec",
            headers=_auth("alpaka-token"),
            json={"target": "hal", "job_id": job_id, "command": "true"},
        )
        assert resp.status == 400
        text = await resp.text()
        assert "'job_id' is only valid on a Slurm job target" in text
    finally:
        await client.close()


def test_malformed_remote_response_is_rejected_at_receiving_boundary() -> None:
    with pytest.raises(BoundaryError) as excinfo:
        parse_response(JobListResponse, {"jobs": [{"state": "running"}]})
    assert any(
        "job_id" in issue["loc"] for issue in excinfo.value.issues
    )
    with pytest.raises(BoundaryError):
        parse_gateway_error_envelope({"code": "", "message": "x"})
