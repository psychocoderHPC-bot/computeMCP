# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Shared helpers for the live GitHub Actions computeMCP stack tests."""

from __future__ import annotations

import asyncio
import base64
import io
import json
import os
import sys
import tarfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Sequence

import aiohttp

REQUIRED_ENV = (
    "COMPUTEMCP_LIVE_CI",
    "COMPUTEMCP_LIVE_RUNTIME",
    "COMPUTEMCP_LIVE_HOST_KEY_MODE",
    "COMPUTEMCP_LIVE_CONFIG_FILE",
    "COMPUTEMCP_LIVE_GATEWAY",
    "COMPUTEMCP_LIVE_GATEWAY_LOG",
    "COMPUTEMCP_LIVE_SLURM_CONF",
    "COMPUTEMCP_LIVE_STORAGE",
    "COMPUTEMCP_LIVE_HOMES",
    "COMPUTEMCP_LIVE_DATA_ROOT",
    "COMPUTEMCP_LIVE_GATEWAY_STATE",
    "COMPUTEMCP_LIVE_GATEWAY_PID_FILE",
    "COMPUTEMCP_LIVE_GATEWAY_CMD_FILE",
    "COMPUTEMCP_LIVE_ROUTE_USER",
    "COMPUTEMCP_LIVE_DIRECT_STORAGE",
    "COMPUTEMCP_LIVE_DIRECT_HOMES",
    "COMPUTEMCP_LIVE_DIRECT_BUNDLE",
    "COMPUTEMCP_LIVE_DIRECT_BIN",
    "COMPUTEMCP_LIVE_TOKEN_LIVE",
    "COMPUTEMCP_LIVE_TOKEN_LIVE2",
    "COMPUTEMCP_LIVE_TOKEN_LATE",
    "COMPUTEMCP_LIVE_TOKEN_QUOTA",
    "COMPUTEMCP_LIVE_TOKEN_CONC1",
    "COMPUTEMCP_LIVE_TOKEN_CONC2",
    "COMPUTEMCP_LIVE_TOKEN_VIEWER",
    "COMPUTEMCP_LIVE_TOKEN_OPERATOR",
)


@dataclass(frozen=True)
class LiveStack:
    runtime: str
    host_key_mode: str
    config_file: Path
    base_url: str
    gateway_log: Path
    slurm_conf: str
    storage: Path
    homes: Path
    direct_storage: Path
    direct_homes: Path
    direct_bundle: Path
    direct_bin: Path
    tokens: dict[str, str] = field(repr=False)
    data_root: Path = Path("/nonexistent")
    gateway_state: Path = Path("/tmp/cmcp-live-gateway/state")
    gateway_pid_file: Path = Path("/tmp/cmcp-live-gateway/gateway.pid")
    gateway_cmd_file: Path = Path("/tmp/cmcp-live-gateway/gateway.cmd")
    route_user: str = "runner"
    modulepath: Path = Path("/tmp/cmcp-live-stack/modulefiles")

    @classmethod
    def from_env(cls) -> "LiveStack":
        missing = [name for name in REQUIRED_ENV if not os.environ.get(name)]
        if missing:
            raise RuntimeError(
                "COMPUTEMCP_LIVE_CI=1 but provisioned environment is missing: "
                + ", ".join(missing)
            )
        tokens = {
            name: os.environ[f"COMPUTEMCP_LIVE_TOKEN_{name.upper()}"]
            for name in (
                "live",
                "live2",
                "late",
                "quota",
                "conc1",
                "conc2",
                "viewer",
                "operator",
            )
        }
        return cls(
            runtime=os.environ["COMPUTEMCP_LIVE_RUNTIME"],
            host_key_mode=os.environ["COMPUTEMCP_LIVE_HOST_KEY_MODE"],
            config_file=Path(os.environ["COMPUTEMCP_LIVE_CONFIG_FILE"]),
            base_url=os.environ["COMPUTEMCP_LIVE_GATEWAY"].rstrip("/"),
            gateway_log=Path(os.environ["COMPUTEMCP_LIVE_GATEWAY_LOG"]),
            slurm_conf=os.environ["COMPUTEMCP_LIVE_SLURM_CONF"],
            storage=Path(os.environ["COMPUTEMCP_LIVE_STORAGE"]),
            homes=Path(os.environ["COMPUTEMCP_LIVE_HOMES"]),
            direct_storage=Path(os.environ["COMPUTEMCP_LIVE_DIRECT_STORAGE"]),
            direct_homes=Path(os.environ["COMPUTEMCP_LIVE_DIRECT_HOMES"]),
            direct_bundle=Path(os.environ["COMPUTEMCP_LIVE_DIRECT_BUNDLE"]),
            direct_bin=Path(os.environ["COMPUTEMCP_LIVE_DIRECT_BIN"]),
            tokens=tokens,
            data_root=Path(os.environ["COMPUTEMCP_LIVE_DATA_ROOT"]),
            gateway_state=Path(os.environ["COMPUTEMCP_LIVE_GATEWAY_STATE"]),
            gateway_pid_file=Path(os.environ["COMPUTEMCP_LIVE_GATEWAY_PID_FILE"]),
            gateway_cmd_file=Path(os.environ["COMPUTEMCP_LIVE_GATEWAY_CMD_FILE"]),
            route_user=os.environ["COMPUTEMCP_LIVE_ROUTE_USER"],
            modulepath=Path(
                os.environ.get(
                    "COMPUTEMCP_LIVE_MODULEPATH",
                    "/tmp/cmcp-live-stack/modulefiles",
                )
            ),
        )

    def token(self, client: str) -> str:
        return self.tokens[client]

    @property
    def container_user(self) -> str:
        """Login identity inside the container for this runtime.

        Apptainer root-mapped fakeroot runs login/exec as UID 0 (root); Docker
        runs as the configured non-root container_user (ubuntu).
        """
        return "root" if self.runtime == "apptainer" else "ubuntu"

    @property
    def all_tokens(self) -> list[str]:
        return list(self.tokens.values())


@dataclass
class Response:
    status: int
    text: str
    data: Any

    def json(self) -> Any:
        return self.data


class LiveHttp:
    def __init__(self, base_url: str) -> None:
        self.base_url = base_url.rstrip("/")
        self._session: aiohttp.ClientSession | None = None

    async def start(self) -> None:
        self._session = aiohttp.ClientSession()

    async def close(self) -> None:
        if self._session is not None:
            await self._session.close()
            self._session = None

    def _timeout(self, timeout: float | None) -> aiohttp.ClientTimeout:
        if timeout is None:
            return aiohttp.ClientTimeout(total=120.0, sock_connect=15.0)
        return aiohttp.ClientTimeout(total=timeout, sock_connect=15.0)

    async def request(
        self,
        method: str,
        path: str,
        *,
        token: str | None = None,
        json_body: Any = None,
        params: dict[str, Any] | None = None,
        data: bytes | None = None,
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
    ) -> Response:
        assert self._session is not None
        request_headers = dict(headers or {})
        if token is not None:
            request_headers["Authorization"] = f"Bearer {token}"
        url = f"{self.base_url}{path}"
        async with self._session.request(
            method,
            url,
            headers=request_headers,
            json=json_body,
            params=params,
            data=data,
            timeout=self._timeout(timeout),
        ) as response:
            raw = await response.read()
            text = raw.decode("utf-8", errors="replace")
            try:
                decoded = json.loads(text) if text else None
            except json.JSONDecodeError:
                decoded = None
            return Response(status=response.status, text=text, data=decoded)

    async def request_raw(
        self,
        method: str,
        path: str,
        *,
        token: str | None = None,
        params: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> tuple[int, bytes, str]:
        assert self._session is not None
        headers = {}
        if token is not None:
            headers["Authorization"] = f"Bearer {token}"
        url = f"{self.base_url}{path}"
        async with self._session.request(
            method,
            url,
            headers=headers,
            params=params,
            timeout=self._timeout(timeout),
        ) as response:
            raw = await response.read()
            text = raw.decode("utf-8", errors="replace")
            return response.status, raw, text


def auth_header(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def require_ok(response: Response, what: str = "") -> Any:
    if not 200 <= response.status < 300:
        raise AssertionError(
            f"{what or 'request'} failed: HTTP {response.status}: {response.text[:1000]}"
        )
    return response.data


async def _target_connect_cycle(
    ctx: LiveStack,
    http: LiveHttp,
    client: str,
    target: str,
    action: str,
    *,
    timeout: float,
    poll_timeout: float,
) -> dict[str, Any]:
    token = ctx.token(client)
    response = await http.request(
        "POST",
        f"/v1/targets/{target}/{action}",
        token=token,
        json_body={},
        timeout=timeout,
    )
    data = require_ok(response, f"{target} {action}")
    if isinstance(data, dict) and data.get("state") == "connected":
        return data
    deadline = time.monotonic() + poll_timeout
    while time.monotonic() < deadline:
        status = require_ok(
            await http.request("GET", f"/v1/targets/{target}", token=token),
            f"{target} status",
        )
        if isinstance(status, dict) and status.get("state") == "connected":
            return status
        await asyncio.sleep(0.5)
    raise AssertionError(f"target {target} did not become connected: {data}")


async def open_target(
    ctx: LiveStack, http: LiveHttp, client: str, target: str
) -> dict[str, Any]:
    """Open/reconcile a managed Slurm target route (target-open)."""
    return await _target_connect_cycle(
        ctx,
        http,
        client,
        target,
        "open",
        timeout=300.0,
        poll_timeout=90.0,
    )


async def connect_target(
    ctx: LiveStack,
    http: LiveHttp,
    client: str,
    target: str,
    *,
    timeout: float = 300.0,
) -> dict[str, Any]:
    """Connect a non-Slurm direct target container (target-connect)."""
    return await _target_connect_cycle(
        ctx,
        http,
        client,
        target,
        "connect",
        timeout=timeout,
        poll_timeout=min(30.0, timeout),
    )


async def ensure_route(ctx: LiveStack, http: LiveHttp, client: str = "live") -> dict[str, Any]:
    return await open_target(ctx, http, client, "live")


def submit_private_body(
    request_id: str,
    *,
    overrides: dict[str, Any] | None = None,
    walltime: str = "00:05:00",
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "queue": "cpu",
        "environment": "ubuntu",
        "request_id": request_id,
        "walltime": walltime,
    }
    if overrides is not None:
        body["overrides"] = overrides
    return body


async def wait_job_ready(
    http: LiveHttp,
    token: str,
    job_id: str,
    *,
    timeout: float = 420.0,
) -> dict[str, Any]:
    response = await http.request(
        "GET",
        f"/v1/jobs/{job_id}",
        token=token,
        params={"wait": "true", "timeout": str(timeout)},
        timeout=timeout + 30.0,
    )
    job = require_ok(response, "job wait")
    if not isinstance(job, dict):
        raise AssertionError(f"unexpected job wait payload: {job!r}")
    return job


async def job_status(http: LiveHttp, token: str, job_id: str) -> dict[str, Any]:
    return require_ok(
        await http.request("GET", f"/v1/jobs/{job_id}", token=token),
        "job status",
    )


async def exec_in_target(
    http: LiveHttp,
    token: str,
    target: str,
    command: str,
    *,
    job_id: str | None = None,
    cwd: str | None = None,
    env: dict[str, str] | None = None,
    stdin: str | None = None,
    timeout: float = 60.0,
) -> dict[str, Any]:
    body: dict[str, Any] = {
        "target": target,
        "command": command,
        "timeout": timeout,
    }
    if job_id is not None:
        body["job_id"] = job_id
    if cwd is not None:
        body["cwd"] = cwd
    if env is not None:
        body["env"] = env
    if stdin is not None:
        body["stdin"] = stdin
    return require_ok(
        await http.request(
            "POST", "/v1/exec", token=token, json_body=body, timeout=timeout + 20
        ),
        "exec",
    )


async def exec_in_job(
    http: LiveHttp,
    token: str,
    job_id: str,
    command: str,
    *,
    cwd: str | None = None,
    env: dict[str, str] | None = None,
    stdin: str | None = None,
    timeout: float = 60.0,
) -> dict[str, Any]:
    return await exec_in_target(
        http,
        token,
        "live",
        command,
        job_id=job_id,
        cwd=cwd,
        env=env,
        stdin=stdin,
        timeout=timeout,
    )


def file_params(job_id: str, **extra: Any) -> dict[str, Any]:
    params: dict[str, Any] = {"target": "live", "job_id": job_id}
    params.update(extra)
    return params


async def file_write(
    http: LiveHttp, token: str, job_id: str, path: str, content: str
) -> dict[str, Any]:
    return require_ok(
        await http.request(
            "PUT",
            "/v1/files/write",
            token=token,
            params=file_params(job_id),
            json_body={"path": path, "content": content},
        ),
        "file write",
    )


async def file_read(http: LiveHttp, token: str, job_id: str, path: str) -> dict[str, Any]:
    return require_ok(
        await http.request(
            "GET",
            "/v1/files/read",
            token=token,
            params=file_params(job_id, path=path),
        ),
        "file read",
    )


async def file_read_base64(
    http: LiveHttp, token: str, job_id: str, path: str
) -> bytes:
    data = require_ok(
        await http.request(
            "GET",
            "/v1/files/read",
            token=token,
            params=file_params(job_id, path=path, encoding="base64"),
        ),
        "file read base64",
    )
    return base64.b64decode(data["content"])


async def file_download(http: LiveHttp, token: str, job_id: str, path: str) -> bytes:
    status, raw, text = await http.request_raw(
        "GET",
        "/v1/files/read",
        token=token,
        params=file_params(job_id, path=path, encoding="stream"),
    )
    if status != 200:
        raise AssertionError(f"file download failed: HTTP {status}: {text[:1000]}")
    return raw


async def file_upload(
    http: LiveHttp,
    token: str,
    job_id: str,
    path: str,
    payload: bytes,
    *,
    append: bool = False,
    parents: bool = True,
) -> dict[str, Any]:
    params = file_params(job_id, path=path)
    if append:
        params["append"] = "true"
    if parents:
        params["parents"] = "true"
    return require_ok(
        await http.request(
            "PUT",
            "/v1/files/upload",
            token=token,
            params=params,
            data=payload,
            headers={"Content-Length": str(len(payload))},
        ),
        "file upload",
    )


def make_tar(members: dict[str, bytes]) -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as archive:
        for name, content in members.items():
            info = tarfile.TarInfo(name=name)
            info.size = len(content)
            info.mode = 0o644
            archive.addfile(info, io.BytesIO(content))
    return buffer.getvalue()


async def upload_tar(
    http: LiveHttp,
    token: str,
    job_id: str,
    remote_path: str,
    archive: bytes,
) -> dict[str, Any]:
    return require_ok(
        await http.request(
            "PUT",
            "/v1/files/upload-tar",
            token=token,
            params=file_params(job_id, path=remote_path, parents="true"),
            data=archive,
            headers={
                "Content-Type": "application/x-tar",
                "Content-Length": str(len(archive)),
            },
        ),
        "file upload-tar",
    )


async def run_pty(
    http: LiveHttp, token: str, job_id: str, command_line: str, marker: str
) -> dict[str, Any]:
    created = require_ok(
        await http.request(
            "POST",
            "/v1/sessions",
            token=token,
            json_body={
                "target": "live",
                "job_id": job_id,
                "columns": 120,
                "rows": 40,
                "cwd": "/home/ubuntu",
            },
        ),
        "session create",
    )
    session_id = created["session_id"]
    try:
        require_ok(
            await http.request(
                "POST",
                f"/v1/sessions/{session_id}/write",
                token=token,
                json_body={"data": command_line, "job_id": job_id},
            ),
            "session write",
        )
        collected = ""
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            chunk = require_ok(
                await http.request(
                    "POST",
                    f"/v1/sessions/{session_id}/read",
                    token=token,
                    json_body={"max_bytes": 65536, "wait": 0.5, "job_id": job_id},
                ),
                "session read",
            )
            collected += str(chunk.get("data", ""))
            if marker in collected:
                break
        resized = await http.request(
            "POST",
            f"/v1/sessions/{session_id}/resize",
            token=token,
            json_body={"columns": 100, "rows": 30},
        )
        require_ok(resized, "session resize")
    finally:
        closed = require_ok(
            await http.request(
                "DELETE",
                f"/v1/sessions/{session_id}",
                token=token,
                params={"job_id": job_id},
            ),
            "session close",
        )
        assert closed.get("closed") is True
    assert marker in collected, f"PTY output did not contain {marker!r}: {collected!r}"
    return {"session_id": session_id, "output": collected}


async def check_session_foreground_completion(
    http: LiveHttp, token: str, job_id: str, *, expected_bash: bool = True
) -> None:
    """Drive targeted short/long commands with redirected output via sessions.

    Uses only the session API (create/write/read/get/list/close); no remote
    file polling.  Fails when the expected bash target reports shell
    integration unavailable; only an explicitly non-bash target
    (``expected_bash=False``) verifies the documented unknown-state fallback.
    """
    created = require_ok(
        await http.request(
            "POST",
            "/v1/sessions",
            token=token,
            json_body={
                "target": "live",
                "job_id": job_id,
                "columns": 120,
                "rows": 40,
                "cwd": "/home/ubuntu",
            },
        ),
        "session create",
    )
    session_id = created["session_id"]

    async def session_state() -> dict[str, Any]:
        return require_ok(
            await http.request(
                "GET",
                f"/v1/sessions/{session_id}",
                token=token,
                params={"job_id": job_id},
            ),
            "session get",
        )

    try:
        state: dict[str, Any] = {}
        for _ in range(100):
            state = await session_state()
            if state.get("shell_integration") is True:
                break
            await asyncio.sleep(0.05)
        if state.get("shell_integration") is not True:
            assert not expected_bash, (
                "expected bash shell integration on the live target, got "
                f"{state!r}"
            )
            assert state.get("running") is None
            assert state.get("command_exit_status") is None
            return
        assert state.get("running") in (True, False)

        collected: list[str] = []

        async def wait_for_completion(seconds: float) -> dict[str, Any]:
            deadline = time.monotonic() + seconds
            last = await session_state()
            while time.monotonic() < deadline:
                chunk = require_ok(
                    await http.request(
                        "POST",
                        f"/v1/sessions/{session_id}/read",
                        token=token,
                        json_body={
                            "max_bytes": 65536,
                            "wait": 0.5,
                            "job_id": job_id,
                        },
                    ),
                    "session read",
                )
                collected.append(str(chunk.get("data", "")))
                last = chunk
                if (
                    last.get("running") is False
                    and last.get("command_exit_status") is not None
                ):
                    return last
            return last

        # Wait for the initial idle prompt state.
        for _ in range(100):
            state = await session_state()
            if state.get("running") is False:
                break
            await asyncio.sleep(0.05)

        # Short command with redirected output (no visible command output).
        require_ok(
            await http.request(
                "POST",
                f"/v1/sessions/{session_id}/write",
                token=token,
                json_body={
                    "data": "true >/dev/null\n",
                    "job_id": job_id,
                },
            ),
            "session write",
        )
        short = await wait_for_completion(10.0)
        assert short.get("running") is False, short
        assert short.get("command_exit_status") == 0, short
        assert short.get("closed") is False, short

        # Long command: observe an actual command-start output line, then
        # verify the session reports running while the trailing sleep is still
        # executing (not just the optimistic post-write field).
        require_ok(
            await http.request(
                "POST",
                f"/v1/sessions/{session_id}/write",
                token=token,
                json_body={
                    "data": "printf 'CMCP_%s\\n' LONG_STARTED; sleep 3 >/dev/null\n",
                    "job_id": job_id,
                },
            ),
            "session write",
        )
        started = time.monotonic()
        start_output_seen = False
        running_seen = False
        state = await session_state()
        while time.monotonic() - started < 5.0:
            chunk = require_ok(
                await http.request(
                    "POST",
                    f"/v1/sessions/{session_id}/read",
                    token=token,
                    json_body={
                        "max_bytes": 65536,
                        "wait": 0.2,
                        "job_id": job_id,
                    },
                ),
                "session read",
            )
            collected.append(str(chunk.get("data", "")))
            if "CMCP_LONG_STARTED" in str(chunk.get("data", "")):
                start_output_seen = True
                state = await session_state()
                if state.get("running") is True:
                    running_seen = True
                break
        assert start_output_seen, collected
        assert running_seen, state
        long_result = await wait_for_completion(15.0)
        elapsed = time.monotonic() - started
        assert elapsed >= 1.0
        assert elapsed < 12.0
        assert long_result.get("running") is False, long_result
        assert long_result.get("command_exit_status") == 0, long_result

        listed = require_ok(
            await http.request(
                "GET",
                "/v1/sessions",
                token=token,
                params={"job_id": job_id},
            ),
            "sessions list",
        )
        rows = [row for row in listed.get("sessions", []) if row.get("session_id") == session_id]
        assert rows, listed
        assert rows[0].get("shell_integration") is True
        assert rows[0].get("running") is False
        assert rows[0].get("command_exit_status") == 0
        assert "\x1b]6973;" not in "".join(collected)
    finally:
        closed = require_ok(
            await http.request(
                "DELETE",
                f"/v1/sessions/{session_id}",
                token=token,
                params={"job_id": job_id},
            ),
            "session close",
        )
        assert closed.get("closed") is True


async def slurm_inspect(
    http: LiveHttp, token: str, body: dict[str, Any]
) -> dict[str, Any]:
    response = await http.request(
        "POST", "/v1/targets/live/slurm", token=token, json_body=body, timeout=60.0
    )
    return require_ok(response, f"slurm inspect {body.get('operation')}")


async def cancel_job(http: LiveHttp, token: str, job_id: str) -> dict[str, Any]:
    response = await http.request(
        "POST", f"/v1/jobs/{job_id}/cancel", token=token, json_body={}
    )
    return require_ok(response, f"cancel {job_id}")


async def wait_job_terminal(
    http: LiveHttp,
    token: str,
    job_id: str,
    *,
    timeout: float = 240.0,
) -> dict[str, Any]:
    """Wait for the API's authoritative terminal job state."""
    response = await http.request(
        "GET",
        f"/v1/jobs/{job_id}",
        token=token,
        params={"wait": "true", "timeout": str(timeout)},
        timeout=timeout + 30.0,
    )
    job = require_ok(response, f"job terminal wait {job_id}")
    if not isinstance(job, dict):
        raise AssertionError(f"unexpected job wait payload: {job!r}")
    if job.get("state") != "terminal":
        raise AssertionError(
            f"job {job_id} did not reach terminal state within {timeout:.0f}s: {job!r}"
        )
    return job


async def wait_accounting_terminal(
    http: LiveHttp,
    token: str,
    job_id: str,
    *,
    timeout: float = 120.0,
) -> dict[str, Any]:
    """Wait for a bound terminal sacct row for the given managed job."""
    deadline = time.monotonic() + timeout
    last: Any = None
    while True:
        page = await slurm_inspect(
            http, token, {"operation": "accounting", "job_id": job_id}
        )
        rows = page.get("rows") or []
        rows = [
            row
            for row in rows
            if isinstance(row, dict) and row.get("managed_job_id") == job_id
        ]
        last = page
        if page.get("unavailable") is False and rows:
            row = rows[0]
            state = str(row.get("state") or "").upper()
            if state in {
                "COMPLETED",
                "CANCELLED",
                "CANCELED",
                "FAILED",
                "TIMEOUT",
                "NODE_FAIL",
                "PREEMPTED",
                "OUT_OF_MEMORY",
                "BOOT_FAIL",
                "DEADLINE",
            }:
                return row
        if time.monotonic() >= deadline:
            raise AssertionError(
                f"terminal accounting row did not appear for {job_id} within "
                f"{timeout:.0f}s: {last!r}"
            )
        await asyncio.sleep(1.0)


async def job_logs(
    http: LiveHttp, token: str, job_id: str, *, stream: str = "both"
) -> dict[str, Any]:
    return require_ok(
        await http.request(
            "GET",
            f"/v1/jobs/{job_id}/logs",
            token=token,
            params={"stream": stream},
        ),
        "job logs",
    )


async def cancel_all_active_jobs(
    http: LiveHttp, token: str, *, timeout: float = 240.0
) -> None:
    listed = require_ok(
        await http.request("GET", "/v1/jobs", token=token), "admin job list"
    )
    pending: list[str] = []
    for job in listed.get("jobs") or []:
        job_id = str(job["job_id"])
        state = str(job.get("state") or "")
        if state == "terminal":
            continue
        if state == "stopping":
            pending.append(job_id)
            continue
        response = await http.request(
            "POST",
            f"/v1/jobs/{job_id}/cancel",
            token=token,
            json_body={},
        )
        if not 200 <= response.status < 300:
            current = await job_status(http, token, job_id)
            if current.get("state") != "terminal":
                require_ok(response, f"cancel {job_id}")
        pending.append(job_id)
    for job_id in pending:
        await wait_job_terminal(http, token, job_id, timeout=timeout)


@dataclass
class CLIResult:
    returncode: int
    stdout: str
    stderr: str
    data: Any = None


async def run_gatewayctl(
    ctx: LiveStack,
    client: str,
    args: Sequence[str],
    *,
    json_output: bool = True,
    timeout: float = 90.0,
) -> CLIResult:
    """Run the real gatewayctl entrypoint as a subprocess."""
    argv = [
        sys.executable,
        "-m",
        "compute_mcp.control",
        "--config",
        str(ctx.config_file),
        "--gateway",
        ctx.base_url,
        "--client",
        client,
        # Use the equals form: random URL-safe tokens may start with '-',
        # which a separate argv token would make argparse mistake for an option.
        f"--token={ctx.token(client)}",
    ]
    if json_output:
        argv.append("--json")
    argv.extend(str(arg) for arg in args)
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("COMPUTEMCP_LIVE_TOKEN_")
    }
    env.pop("COMPUTEMCP_TOKEN", None)
    proc = await asyncio.create_subprocess_exec(
        *argv,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=env,
    )
    try:
        raw_out, raw_err = await asyncio.wait_for(
            proc.communicate(), timeout=timeout
        )
    except asyncio.TimeoutError:
        proc.kill()
        await proc.communicate()
        raise AssertionError(f"gatewayctl command timed out: {args[0]}") from None
    stdout = raw_out.decode("utf-8", errors="replace")
    stderr = raw_err.decode("utf-8", errors="replace")
    data: Any = None
    if json_output and stdout.strip():
        try:
            data = json.loads(stdout)
        except json.JSONDecodeError:
            data = None
    return CLIResult(
        returncode=int(proc.returncode or 0),
        stdout=stdout,
        stderr=stderr,
        data=data,
    )


async def gatewayctl_ok(
    ctx: LiveStack,
    client: str,
    args: Sequence[str],
    *,
    json_output: bool = True,
    timeout: float = 90.0,
) -> Any:
    result = await run_gatewayctl(
        ctx, client, args, json_output=json_output, timeout=timeout
    )
    if result.returncode != 0:
        raise AssertionError(
            f"gatewayctl {' '.join(str(a) for a in args[:1])} failed with "
            f"rc={result.returncode}: {result.stderr[:1000]} {result.stdout[:500]}"
        )
    if json_output:
        if result.data is None:
            raise AssertionError(
                f"gatewayctl did not emit JSON for {args[:1]}: {result.stdout[:500]}"
            )
        return result.data
    return result


async def gatewayctl_error(
    ctx: LiveStack, client: str, args: Sequence[str], *, timeout: float = 90.0
) -> tuple[CLIResult, dict[str, Any]]:
    result = await run_gatewayctl(ctx, client, args, timeout=timeout)
    if result.returncode == 0:
        raise AssertionError(
            f"expected gatewayctl failure for {args[:1]}, got rc=0: "
            f"{result.stdout[:500]}"
        )
    payload: dict[str, Any] = {}
    text = result.stderr.strip()
    start = text.find("{")
    if start >= 0:
        try:
            decoded = json.loads(text[start:])
        except json.JSONDecodeError:
            decoded = None
        if isinstance(decoded, dict):
            payload = decoded
    if not payload:
        raise AssertionError(
            f"gatewayctl error was not a structured JSON payload for "
            f"{args[:1]}: rc={result.returncode} stderr={text[:500]}"
        )
    assert isinstance(payload.get("code"), str) and payload["code"], payload
    assert isinstance(payload.get("message"), str), payload
    return result, payload


async def restart_gateway(ctx: LiveStack, *, timeout: float = 150.0) -> None:
    """Stop and relaunch the real gateway via the provisioned launch command."""
    script = (
        Path(__file__).resolve().parent.parent
        / "scripts"
        / "ci"
        / "live_stack"
        / "gateway_restart.sh"
    )
    if not script.is_file():
        raise AssertionError(f"gateway restart helper missing: {script}")
    proc = await asyncio.create_subprocess_exec(
        "bash",
        str(script),
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=dict(os.environ),
    )
    try:
        raw_out, raw_err = await asyncio.wait_for(
            proc.communicate(), timeout=timeout
        )
    except asyncio.TimeoutError:
        proc.kill()
        await proc.communicate()
        raise AssertionError("gateway restart timed out") from None
    if proc.returncode != 0:
        raise AssertionError(
            "gateway restart failed: "
            + raw_err.decode("utf-8", errors="replace")[-1000:]
            + raw_out.decode("utf-8", errors="replace")[-500:]
        )


def decode_mountinfo_path(value: str) -> str:
    return (
        value.replace("\\040", " ")
        .replace("\\011", "\t")
        .replace("\\012", "\n")
        .replace("\\134", "\\")
    )


def parse_mountinfo(text: str) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    for line in text.splitlines():
        if " - " not in line:
            continue
        before, after = line.split(" - ", 1)
        fields = before.split()
        tail = after.split()
        if len(fields) < 6 or not tail:
            continue
        entries.append(
            {
                "mount_point": decode_mountinfo_path(fields[4]),
                "options": fields[5],
                "fstype": tail[0],
                "source": decode_mountinfo_path(tail[1]) if len(tail) > 1 else "",
                "super_options": tail[-1],
                "raw": line,
            }
        )
    return entries


def find_mountinfo(
    mountinfo_text: str, mount_path: str
) -> dict[str, Any] | None:
    for entry in parse_mountinfo(mountinfo_text):
        if entry["mount_point"] == mount_path:
            return entry
    return None


def mountinfo_is_readonly(entry: dict[str, Any]) -> bool:
    mount_opts = set(str(entry.get("options", "")).split(","))
    super_opts = set(str(entry.get("super_options", "")).split(","))
    if "ro" in mount_opts:
        return True
    # Bind mounts report the locked VFS mount flag in the per-mount options;
    # fall back to the superblock option only when it explicitly says ro.
    return "ro" in super_opts


def _find_field(payload: object, key: str, depth: int = 0) -> Any:
    if depth > 4 or not isinstance(payload, dict):
        return None
    if key in payload:
        return payload[key]
    for nested_key in (
        "job",
        "plan",
        "planned",
        "effective_plan",
        "preview",
    ):
        nested = payload.get(nested_key)
        if isinstance(nested, dict):
            found = _find_field(nested, key, depth + 1)
            if found is not None:
                return found
    return None


def job_data_mounts(payload: dict[str, Any]) -> list[dict[str, Any]]:
    if not isinstance(payload, dict):
        raise AssertionError(f"expected dict job payload, got {payload!r}")
    mounts = _find_field(payload, "data_mounts")
    if isinstance(mounts, list):
        return [dict(item) for item in mounts if isinstance(item, dict)]
    return []


def job_data_handles(payload: dict[str, Any]) -> list[str]:
    handles = _find_field(payload, "data_handles")
    if isinstance(handles, list):
        return [str(item) for item in handles]
    return []
