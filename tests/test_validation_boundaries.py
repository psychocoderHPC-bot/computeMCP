# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Receiver-level validation boundary tests through the real gateway app."""

from __future__ import annotations

import json
from pathlib import Path
from types import TracebackType
from typing import TypeGuard

import pytest
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from compute_mcp import gateway as gateway_module
from compute_mcp import jobs as jobcore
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
# Legacy untyped config loader outside the strict scope.
from compute_mcp.config import parse_config  # pyright: ignore[reportUnknownVariableType]
from compute_mcp.gateway import Gateway
from compute_mcp.schemas.base import BoundaryError
from compute_mcp.schemas.responses import (
    JobListResponse,
    parse_gateway_error_envelope,
    parse_response,
)


def _make_gateway(state_root: Path | None = None) -> Gateway:
    target = TargetConfig(
        name="hal",
        user="agent",
        transport=TransportConfig(
            kind="direct", remote_host="127.0.0.1", remote_port=9
        ),
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    )
    other = TargetConfig(
        name="gpu03",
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
        targets={"hal": target, "gpu03": other},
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
    return Gateway(cfg, state_root=state_root)


def _make_managed_gateway(tmp_path: Path) -> Gateway:
    pin = "SHA256:" + "A" * 43
    raw: dict[str, object] = {
        "config-version": 2,
        "resource_pools": {
            "pool": {
                "max-active-jobs": 4,
                "max-total-nodes": 4,
                "max-total-gpus": 4,
                "max-total-cpus": 16,
                "max-total-memory": "64000M",
                "max-submissions-per-minute": 10,
                "max-inspections-per-minute": 30,
                "max-tests-per-minute": 4,
            }
        },
        "targets": {
            "site": {
                "ssh_targets": ["site"],
                "user": "site-login",
                "container_user": "ubuntu",
                "client_key": "/home/operator/.ssh/computemcp",
                "route_host_key_sha256": pin,
                "host_key_check": "on",
                "job_transport": "mux",
                "home_base": "/scratch/operator/homes",
                "root_mode": "fakeroot",
                "container": {
                    "runtime": "apptainer",
                    "storage-root": "/scratch/operator/computemcp",
                    "image": "docker://ubuntu:24.04",
                    "gpus": ["nvidia"],
                    "build-location": "login",
                },
                "slurm": {
                    "resource-pool": "pool",
                    "sbatch": {"ntasks-per-node": 1},
                    "srun": {"ntasks-per-node": 1},
                },
                "queues": {"q-stub": {}},
            }
        },
        "clients": {
            "alpaka": {
                "token": "alpaka-token",
                "access": {
                    "site": {
                        "max-jobs": 1,
                        "queues": {"q-stub": {}},
                    }
                },
            },
            "admin": {
                "token": "admin-token",
                "admin": True,
                "access": {
                    "site": {
                        "max-jobs": 1,
                        "queues": {"q-stub": {}},
                    }
                },
            },
        },
    }
    return Gateway(parse_config(raw), state_root=tmp_path / "state")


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


async def test_exec_authorization_precedes_body_validation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gw = _make_gateway()
    calls: list[str] = []

    async def fake_provider(name: str) -> tuple[TargetConfig, object]:
        calls.append("provider")
        raise AssertionError("connection must not be opened")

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
        valid = await client.post(
            "/v1/exec",
            headers=_auth("alpaka-token"),
            json={"target": "gpu03", "command": "true"},
        )
        malformed = await client.post(
            "/v1/exec",
            headers=_auth("alpaka-token"),
            json={"target": "gpu03", "command": "true", "timeout": "bad"},
        )
        assert valid.status == 403
        assert malformed.status == valid.status
        valid_body = _json_object(await valid.text())
        malformed_body = _json_object(await malformed.text())
        assert malformed_body["code"] == valid_body["code"]
        assert malformed_body["code"] == "operation_denied"
        assert malformed_body["message"] == valid_body["message"]
        # The same malformed timeout on an allowed target is reached only
        # after authorization and fails the body boundary.
        allowed = await client.post(
            "/v1/exec",
            headers=_auth("alpaka-token"),
            json={"target": "hal", "command": "true", "timeout": "bad"},
        )
        assert allowed.status == 400
        allowed_body = _json_object(await allowed.text())
        assert allowed_body["code"] == "invalid_request"
        message = allowed_body["message"]
        assert isinstance(message, str)
        assert "timeout" in message
        assert calls == []
    finally:
        await client.close()


async def test_exec_selector_gate_preserves_base_command_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gw = _make_gateway()
    calls: list[str] = []

    async def fake_provider(name: str) -> tuple[TargetConfig, object]:
        calls.append("provider")
        raise AssertionError("connection must not be opened")

    monkeypatch.setattr(gw, "_connection_provider", fake_provider)
    client = await _make_client(gw)
    try:
        payloads: tuple[dict[str, object], ...] = (
            {"target": "hal"},
            {"target": "hal", "command": 5},
        )
        for payload in payloads:
            resp = await client.post(
                "/v1/exec",
                headers=_auth("alpaka-token"),
                json=payload,
            )
            assert resp.status == 400
            body = _json_object(await resp.text())
            assert body["code"] == "invalid_request"
            assert body["message"] == "'target' and 'command' are required"
        assert calls == []
    finally:
        await client.close()


async def test_session_create_authorization_precedes_body_validation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gw = _make_gateway()
    calls: list[str] = []

    async def fake_create(
        client_id: str,
        target: TargetConfig,
        cwd: str | None,
        columns: int,
        rows: int,
        *,
        job_id: str | None = None,
        recheck: object | None = None,
    ) -> object:
        calls.append("create")
        raise AssertionError("sessions.create must not be reached")

    monkeypatch.setattr(gw.sessions, "create", fake_create)
    client = await _make_client(gw)
    try:
        valid = await client.post(
            "/v1/sessions",
            headers=_auth("alpaka-token"),
            json={"target": "gpu03"},
        )
        malformed = await client.post(
            "/v1/sessions",
            headers=_auth("alpaka-token"),
            json={"target": "gpu03", "columns": "bad"},
        )
        assert valid.status == 403
        assert malformed.status == valid.status
        valid_body = _json_object(await valid.text())
        malformed_body = _json_object(await malformed.text())
        assert malformed_body["code"] == valid_body["code"]
        assert malformed_body["code"] == "operation_denied"
        assert malformed_body["message"] == valid_body["message"]
        allowed = await client.post(
            "/v1/sessions",
            headers=_auth("alpaka-token"),
            json={"target": "hal", "columns": "bad"},
        )
        assert allowed.status == 400
        allowed_body = _json_object(await allowed.text())
        assert allowed_body["code"] == "invalid_request"
        message = allowed_body["message"]
        assert isinstance(message, str)
        assert "columns" in message
        long_cwd = await client.post(
            "/v1/sessions",
            headers=_auth("alpaka-token"),
            json={"target": "hal", "cwd": "/" + "a" * 4096},
        )
        assert long_cwd.status == 400
        long_cwd_body = _json_object(await long_cwd.text())
        assert long_cwd_body["code"] == "invalid_request"
        long_message = long_cwd_body["message"]
        assert isinstance(long_message, str)
        assert "cwd" in long_message
        assert calls == []
    finally:
        await client.close()


async def test_closed_routes_reject_unknown_fields_before_service_side_effects(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gw = _make_managed_gateway(tmp_path)
    calls: list[str] = []
    client = await _make_client(gw)
    try:
        # Trigger public lazy job-manager initialization through /v1/jobs.
        listed = await client.get(
            "/v1/jobs",
            headers=_auth("admin-token"),
        )
        assert listed.status == 200, await listed.text()
        manager = gw.jobs
        assert manager is not None
        job_id = "job-" + "0" * 32
        manager.store.save_record(
            jobcore.JobRecord(
                job_id=job_id,
                request_id="req-" + job_id,
                owner_client_id="alpaka",
                target="site",
                kind="private",
            )
        )

        def fake_services() -> tuple[object, object]:
            calls.append("slurm_services")
            raise AssertionError("Slurm services must not be reached")

        async def fake_release(
            target_job_id: str,
            *,
            reason: str,
            operator: str,
            scheduler_evidence: str | None = None,
            confirmed_absent: bool = False,
        ) -> object:
            calls.append("operator_release")
            raise AssertionError("operator release must not be reached")

        async def fake_reconcile(target_job_id: str) -> object:
            calls.append("reconcile_job")
            raise AssertionError("reconcile must not be reached")

        monkeypatch.setattr(gw, "_ensure_slurm_services", fake_services)
        monkeypatch.setattr(manager, "operator_release", fake_release)
        monkeypatch.setattr(manager, "reconcile_job", fake_reconcile)
        requests: tuple[tuple[str, dict[str, object]], ...] = (
            (
                "/v1/targets/site/slurm",
                {"operation": "partitions", "unknown_field": 1},
            ),
            (
                "/v1/targets/site/drafts/draft-0123456789abcdef/revoke",
                {"unknown_field": 1},
            ),
            (
                "/v1/targets/site/drafts/draft-0123456789abcdef/confirm",
                {"unknown_field": 1},
            ),
            (f"/v1/jobs/{job_id}/diagnose", {"unknown_field": 1}),
            (
                f"/v1/jobs/{job_id}/release",
                {"reason": "operator cleanup", "unknown_field": 1},
            ),
        )
        for path, payload in requests:
            resp = await client.post(
                path,
                headers=_auth("admin-token"),
                json=payload,
            )
            assert resp.status == 400, (path, await resp.text())
            body = _json_object(await resp.text())
            assert body["code"] == "invalid_request", (path, body)
        assert calls == []
        assert manager.store.load_record(job_id).state == jobcore.SUBMITTING
    finally:
        await client.close()


async def test_file_route_invalid_bodies_reject_before_sftp_or_job_op(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    gw = _make_gateway()
    calls: list[str] = []

    async def fake_provider(name: str) -> tuple[TargetConfig, object]:
        calls.append("provider")
        raise AssertionError("connection must not be opened")

    def fake_sftp_client(conn: object) -> _FakeSftpContext:
        calls.append("sftp")
        raise AssertionError("SFTP must not be opened")

    async def fake_run_file_op(
        client: object,
        job_id: str,
        op: object,
    ) -> object:
        calls.append("file_op")
        raise AssertionError("job file op must not be reached")

    monkeypatch.setattr(gw, "_connection_provider", fake_provider)
    monkeypatch.setattr(gw.backend, "sftp_client", fake_sftp_client)
    monkeypatch.setattr(gw, "_run_file_op", fake_run_file_op)
    client = await _make_client(gw)
    try:
        cases: tuple[tuple[str, dict[str, object], str], ...] = (
            ("/v1/files/mkdir", {}, "path"),
            ("/v1/files/remove", {"path": 5}, "path"),
            ("/v1/files/rename", {"source": "/work/a"}, "destination"),
            ("/v1/files/chmod", {"mode": "755"}, "path"),
        )
        for path, payload, field in cases:
            resp = await client.post(
                path,
                headers=_auth("alpaka-token"),
                params={"target": "hal"},
                json=payload,
            )
            assert resp.status == 400, (path, await resp.text())
            body = _json_object(await resp.text())
            assert body["code"] == "invalid_request", (path, body)
            message = body["message"]
            assert isinstance(message, str)
            assert field in message, (path, message)
        assert calls == []
    finally:
        await client.close()


async def test_session_write_and_read_invalid_scalars_reject_before_await(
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

    async def fake_write(
        session_id: str,
        client_id: str,
        data: str | bytes,
        *,
        recheck: object | None = None,
    ) -> int:
        calls.append("write")
        raise AssertionError("sessions.write must not be awaited")

    async def fake_read(
        session_id: str,
        client_id: str,
        max_bytes: int,
        wait: float = 0.0,
        *,
        clean: bool = False,
        recheck: object | None = None,
    ) -> dict[str, object]:
        calls.append("read")
        raise AssertionError("sessions.read must not be awaited")

    monkeypatch.setattr(gw.sessions, "get_public", fake_get_public)
    monkeypatch.setattr(gw.sessions, "write", fake_write)
    monkeypatch.setattr(gw.sessions, "read", fake_read)
    client = await _make_client(gw)
    try:
        write_resp = await client.post(
            "/v1/sessions/session-x/write",
            headers=_auth("alpaka-token"),
            json={"data": 5},
        )
        assert write_resp.status == 400
        write_body = _json_object(await write_resp.text())
        assert write_body["code"] == "invalid_request"
        write_message = write_body["message"]
        assert isinstance(write_message, str)
        assert "data" in write_message

        read_resp = await client.post(
            "/v1/sessions/session-x/read",
            headers=_auth("alpaka-token"),
            json={"wait": "x"},
        )
        assert read_resp.status == 400
        read_body = _json_object(await read_resp.text())
        assert read_body["code"] == "invalid_request"
        read_message = read_body["message"]
        assert isinstance(read_message, str)
        assert "wait" in read_message

        clean_resp = await client.post(
            "/v1/sessions/session-x/read",
            headers=_auth("alpaka-token"),
            json={"clean": "yes"},
        )
        assert clean_resp.status == 400
        clean_body = _json_object(await clean_resp.text())
        assert clean_body["code"] == "invalid_request"
        clean_message = clean_body["message"]
        assert isinstance(clean_message, str)
        assert "clean" in clean_message
        assert calls == []
    finally:
        await client.close()


async def test_long_unknown_field_error_message_is_bounded_and_value_free() -> None:
    gw = _make_gateway()
    client = await _make_client(gw)
    try:
        long_name = "field-" + "x" * (10 * 1024)
        secret = "TOP-SECRET-LONG-FIELD-VALUE"
        resp = await client.post(
            "/v1/jobs/job-" + "0" * 32 + "/diagnose",
            headers=_auth("admin-token"),
            json={long_name: secret},
        )
        assert resp.status == 400
        text = await resp.text()
        body = _json_object(text)
        assert body["code"] == "invalid_request"
        message = body["message"]
        assert isinstance(message, str)
        assert len(message) <= 1000
        assert long_name not in text
        assert secret not in text
    finally:
        await client.close()
