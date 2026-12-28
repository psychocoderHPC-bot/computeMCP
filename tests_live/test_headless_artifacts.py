# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Live-stack coverage for headless artifact and full-log retrieval.

Every scenario runs against the provisioned real gateway, Slurm scheduler,
SSH route and Docker/Podman/Apptainer runtime (all six host-key/runtime matrix
cells).  The tests read
and write only temporary fixture trees and clean up grants and jobs.
"""

from __future__ import annotations

import base64
import contextlib
import hashlib
import importlib.util
import json
import os
import shlex
import shutil
import sys
import tempfile
import tomllib
import uuid
from pathlib import Path
from typing import Any

import pytest
from mcp import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client

from compute_mcp.mcp_server import MCP_TOOL_NAMES

from data_fixtures import DataTree
from live_helpers import (
    LiveHttp,
    LiveStack,
    cancel_job,
    ensure_route,
    gatewayctl_ok,
    job_data_handles,
    job_logs,
    job_status,
    open_target,
    require_ok,
    run_gatewayctl,
    wait_job_terminal,
)

pytestmark = pytest.mark.live

LIVE = "live"


def _load_helper():
    helper_path = (
        Path(__file__).resolve().parents[1]
        / "src"
        / "compute_mcp"
        / "bundles"
        / "computemcp-slurm"
        / "computemcp-slurm-ops.py"
    )
    spec = importlib.util.spec_from_file_location(
        "computemcp_live_headless_artifacts_helper", str(helper_path)
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _job_id(payload: dict[str, Any]) -> str:
    job_id = payload.get("job_id")
    if not job_id and isinstance(payload.get("job"), dict):
        job_id = payload["job"].get("job_id")
    assert isinstance(job_id, str) and job_id.startswith("job-"), payload
    return job_id


def _request_obj(payload: dict[str, Any]) -> dict[str, Any]:
    nested = payload.get("request")
    return nested if isinstance(nested, dict) else payload


def _grant_obj(payload: dict[str, Any]) -> dict[str, Any]:
    nested = payload.get("grant")
    return nested if isinstance(nested, dict) else payload


async def _request_and_approve(
    ctx: LiveStack,
    http: LiveHttp,
    client: str,
    path: Path | str,
    *,
    access: str = "ro",
    flags: tuple[str, ...] = (),
) -> dict[str, Any]:
    created_response = await http.request(
        "POST",
        "/v1/data/requests",
        token=ctx.token(client),
        json_body={
            "target": LIVE,
            "path": str(path),
            "access": access,
            "reason": f"{client} live artifact test {path}",
        },
    )
    created = _request_obj(require_ok(created_response, "data request"))
    request_id = str(created["request_id"])
    approved = await gatewayctl_ok(
        ctx, "operator", ["data-approve", request_id, *flags]
    )
    req = _request_obj(approved)
    grant = _grant_obj(approved)
    handle = req.get("resource_id") or req.get("handle") or grant.get("handle")
    grant_id = req.get("grant_id") or grant.get("grant_id")
    assert isinstance(handle, str) and handle.startswith("data_"), approved
    assert isinstance(grant_id, str) and grant_id.startswith("dgrant_"), approved
    return {
        "request_id": request_id,
        "handle": handle,
        "grant_id": grant_id,
        "access": req.get("approved_access") or grant.get("access"),
    }


async def _revoke_safely(ctx: LiveStack, grant_ids: list[str]) -> None:
    for grant_id in list(grant_ids):
        if not grant_id:
            continue
        with contextlib.suppress(Exception):
            await run_gatewayctl(
                ctx,
                "operator",
                ["data-revoke", grant_id, "--reason", "live artifact cleanup"],
            )
    grant_ids.clear()


async def _submit_headless(
    http: LiveHttp,
    token: str,
    *,
    request_id: str,
    command: list[str],
    workspace: dict[str, Any] | None = None,
    data_handles: list[str] | None = None,
    cwd: str = "/computemcp/workspace",
) -> str:
    body: dict[str, Any] = {
        "queue": "cpu",
        "environment": "ubuntu",
        "request_id": request_id,
        "walltime": "00:05:00",
        "run_mode": "headless",
        "command": command,
        "cwd": cwd,
    }
    if workspace is not None:
        body["workspace"] = workspace
    if data_handles is not None:
        body["data_handles"] = list(data_handles)
    response = await http.request(
        "POST",
        "/v1/targets/live/sbatch",
        token=token,
        json_body=body,
        timeout=560.0,
    )
    return _job_id(require_ok(response, "headless submit"))


async def _cancel_if_active(http: LiveHttp, token: str, job_id: str) -> None:
    with contextlib.suppress(Exception):
        status = await job_status(http, token, job_id)
        if status.get("state") != "terminal":
            await cancel_job(http, token, job_id)
            await wait_job_terminal(http, token, job_id, timeout=180.0)


async def _artifact_request(
    http: LiveHttp,
    token: str,
    job_id: str,
    route: str,
    mount: str,
    **params: Any,
):
    query = {"mount": mount}
    for key, value in params.items():
        if value is None:
            continue
        if isinstance(value, bool):
            query[key] = "true" if value else "false"
        else:
            query[key] = str(value)
    return await http.request(
        "GET",
        f"/v1/jobs/{job_id}/{route}",
        token=token,
        params=query,
        timeout=120.0,
    )


def _assert_http_error(response, status: int, codes: set[str]) -> dict[str, Any]:
    assert response.status == status, (response.status, response.text[:1000])
    body = response.json()
    assert isinstance(body, dict), response.text
    assert body.get("code") in codes, (body, response.text[:1000])
    return body


async def _list_all(
    http: LiveHttp,
    token: str,
    job_id: str,
    mount: str,
    *,
    recursive: bool = True,
    limit: int = 50,
    path: str = "",
) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    cursor: str | None = None
    for _ in range(100):
        response = await _artifact_request(
            http,
            token,
            job_id,
            "artifacts",
            mount,
            path=path,
            recursive=recursive,
            limit=limit,
            cursor=cursor,
        )
        body = require_ok(response, f"artifact list {mount}")
        entries.extend(body.get("entries") or [])
        cursor = body.get("next_cursor")
        if not cursor:
            if body.get("truncated"):
                raise AssertionError(f"artifact list truncated: {body}")
            assert body.get("complete") is True, body
            return entries
    raise AssertionError("artifact list pagination did not terminate")


async def _read_artifact_bytes(
    http: LiveHttp,
    token: str,
    job_id: str,
    mount: str,
    path: str,
    *,
    limit: int = 65536,
) -> tuple[bytes, int, str, dict[str, Any]]:
    offset = 0
    version: str | None = None
    chunks: list[bytes] = []
    pages = 0
    last: dict[str, Any] = {}
    expected_size: int | None = None
    while True:
        response = await _artifact_request(
            http,
            token,
            job_id,
            "artifacts/read",
            mount,
            path=path,
            offset=offset,
            limit=limit,
            version=version,
        )
        body = require_ok(response, f"artifact read {mount}:{path}@{offset}")
        size = int(body["size"])
        if expected_size is None:
            expected_size = size
        assert size == expected_size
        assert body["offset"] == offset
        raw_page = base64.b64decode(body["data_base64"], validate=True)
        assert body["bytes_read"] == len(raw_page)
        assert body["next_offset"] == offset + len(raw_page)
        assert body["sha256"] == hashlib.sha256(raw_page).hexdigest()
        assert len(body["artifact_version"]) == 64
        if version is not None:
            assert body["artifact_version"] == version
        version = body["artifact_version"]
        assert body["eof"] is (body["next_offset"] >= size)
        assert body["complete"] is body["eof"]
        assert body["truncated"] is (not body["eof"])
        chunks.append(raw_page)
        pages += 1
        last = body
        offset = int(body["next_offset"])
        if body["complete"]:
            break
        assert pages < 100
    payload = b"".join(chunks)
    assert len(payload) == expected_size
    assert version is not None
    return payload, pages, version, last


async def _collect_log_stream(
    http: LiveHttp,
    token: str,
    job_id: str,
    stream: str,
    *,
    limit: int = 32768,
    expected_exit: int | None = None,
) -> tuple[str, int, dict[str, Any]]:
    offset = 0
    chunks: list[str] = []
    pages = 0
    final: dict[str, Any] = {}
    while True:
        response = await http.request(
            "GET",
            f"/v1/jobs/{job_id}/logs",
            token=token,
            params={
                "stream": stream,
                "offset": str(offset),
                "limit": str(limit),
            },
            timeout=120.0,
        )
        body = require_ok(response, f"logs {stream}@{offset}")
        assert body.get("paging") is True, body
        assert body.get("offset") == offset, body
        assert body.get("limit") == limit, body
        assert body.get("available") is True, body
        if expected_exit is not None:
            assert (body.get("result") or {}).get("exit_code") == expected_exit, body
        other_stream = "stderr" if stream == "stdout" else "stdout"
        assert not any(key.startswith(other_stream) for key in body), body
        present = body.get(f"{stream}_present")
        assert present is True, body
        assert body.get(f"{stream}_offset") == offset, body
        next_offset = body.get(f"{stream}_next_offset")
        size = body.get(f"{stream}_size")
        assert isinstance(next_offset, int) and isinstance(size, int), body
        assert next_offset > offset, body
        assert next_offset <= size, body
        assert next_offset - offset <= limit + 1024, body
        assert body.get(f"{stream}_eof") is (next_offset >= size), body
        assert body.get(f"{stream}_complete") is body.get(f"{stream}_eof"), body
        assert body.get(f"{stream}_truncated") is (next_offset < size), body
        chunks.append(str(body.get(stream, "")))
        pages += 1
        offset = next_offset
        final = body
        if body.get(f"{stream}_complete"):
            break
        assert pages < 100
    return "".join(chunks), pages, final


def _stdio_text(result: object) -> tuple[bool, str, object]:
    content = getattr(result, "content", None) or []
    parts = []
    for item in content:
        text = getattr(item, "text", None)
        if isinstance(text, str):
            parts.append(text)
    text = "".join(parts)
    is_error = bool(
        getattr(result, "isError", False) or getattr(result, "is_error", False)
    )
    decoded: object = None
    if text.strip():
        try:
            decoded = json.loads(text)
        except json.JSONDecodeError:
            start = text.find("{")
            if start >= 0:
                try:
                    decoded = json.JSONDecoder().raw_decode(text[start:])[0]
                except json.JSONDecodeError:
                    decoded = None
    if decoded is None:
        decoded = getattr(result, "structuredContent", None)
    return is_error, text, decoded


async def _stdio_call(session: ClientSession, name: str, arguments: dict) -> Any:
    result = await session.call_tool(name, arguments)
    is_error, text, decoded = _stdio_text(result)
    if is_error:
        raise AssertionError(f"MCP stdio tool {name} failed: {text[:1000]}")
    if decoded is None:
        raise AssertionError(f"MCP stdio tool {name} returned no JSON: {text[:500]}")
    return decoded


async def _stdio_error(session: ClientSession, name: str, arguments: dict) -> dict:
    try:
        result = await session.call_tool(name, arguments)
    except Exception as exc:  # noqa: BLE001 - SDK may raise or return isError
        _is_error, text, decoded = _stdio_text(exc)
        if not isinstance(decoded, dict):
            raw = str(exc)
            start = raw.find("{")
            if start >= 0:
                try:
                    decoded = json.loads(raw[start:])
                except json.JSONDecodeError:
                    decoded = None
            text = raw
    else:
        _is_error, text, decoded = _stdio_text(result)
    if isinstance(decoded, dict) and decoded.get("code"):
        return decoded
    raw = text if isinstance(decoded, dict) is False else ""
    start = raw.find("{")
    if start >= 0:
        try:
            parsed = json.loads(raw[start:])
        except json.JSONDecodeError:
            parsed = None
        if isinstance(parsed, dict) and parsed.get("code"):
            return parsed
    raise AssertionError(
        f"expected structured MCP stdio error for {name}: {text[:1000]}"
    )


async def _stop_live_route(http: LiveHttp, operator: str) -> None:
    response = await http.request(
        "POST",
        "/v1/targets/live/stop",
        token=operator,
        json_body={},
    )
    require_ok(response, "target stop")


async def _disable_live_shared_use(ctx: LiveStack) -> str:
    original = ctx.config_file.read_text(encoding="utf-8")
    lines = original.splitlines(keepends=True)

    def _remove_section_line(
        header: str, entry: str, missing_message: str
    ) -> None:
        start = next(
            (index for index, line in enumerate(lines) if line.strip() == header),
            None,
        )
        assert start is not None, f"{header} section missing from config"
        end = len(lines)
        for index in range(start + 1, len(lines)):
            if lines[index].lstrip().startswith("["):
                end = index
                break
        section = lines[start + 1 : end]
        filtered = [line for line in section if line.strip() != entry]
        assert len(filtered) < len(section), missing_message
        lines[start + 1 : end] = filtered

    _remove_section_line(
        "[clients.live.access.live]",
        "shared-create = true",
        "live shared-create grant already absent",
    )
    _remove_section_line(
        "[clients.live.access.live.queues.cpu]",
        "shared-use = true",
        "live shared-use grant already absent",
    )
    ctx.config_file.write_text("".join(lines), encoding="utf-8")
    try:
        await gatewayctl_ok(ctx, "operator", ["reload"])
    except Exception:
        ctx.config_file.write_text(original, encoding="utf-8")
        with contextlib.suppress(Exception):
            await gatewayctl_ok(ctx, "operator", ["reload"])
        raise
    return original


async def _restore_config(ctx: LiveStack, original: str) -> None:
    ctx.config_file.write_text(original, encoding="utf-8")
    await gatewayctl_ok(ctx, "operator", ["reload"])


async def test_headless_artifact_and_log_retrieval_live_matrix(
    ctx: LiveStack, http: LiveHttp, data_tree: DataTree, tmp_path: Path
) -> None:
    await ensure_route(ctx, http, LIVE)
    live = ctx.token("live")
    live2 = ctx.token("live2")
    operator = ctx.token("operator")
    jobs: list[str] = []
    grant_ids: list[str] = []
    workspace_cleanup: list[Path] = []
    workspace_host = ctx.homes / "live" / "workspaces" / "shared"
    try:
        grant = await _request_and_approve(
            ctx,
            http,
            "live",
            data_tree.headless,
            access="rw",
            flags=("--read-write",),
        )
        grant_ids.append(grant["grant_id"])
        handle = grant["handle"]
        marker = uuid.uuid4().hex
        data_dir = shlex.quote(str(data_tree.headless))
        script = f"""set -eu
printf 'small-ws-%s\\n' '{marker}' > /computemcp/workspace/ws-small-{marker}.txt
head -c 131072 /dev/zero | tr '\\0' 'W' > /computemcp/workspace/ws-large-{marker}.bin
printf 'small-data-%s\\n' '{marker}' > {data_dir}/data-small-{marker}.txt
head -c 131072 /dev/zero | tr '\\0' 'D' > {data_dir}/data-large-{marker}.bin
i=0
while [ "$i" -lt 1800 ]; do
    printf 'out-%04d-%s\\n' "$i" '{marker}'
    printf 'err-%04d-%s\\n' "$i" '{marker}' >&2
    i=$((i + 1))
done
exit 7
"""
        job_id = await _submit_headless(
            http,
            live,
            request_id=f"headless-artifacts-{marker}",
            command=["/bin/sh", "-c", script],
            workspace={"scope": "shared", "mode": "rw"},
            data_handles=[handle],
        )
        jobs.append(job_id)
        terminal = await wait_job_terminal(http, live, job_id, timeout=300.0)
        assert terminal.get("run_mode") == "headless"
        assert job_data_handles(terminal) == [handle]
        slurm_id = str(terminal.get("slurm_job_id"))
        assert slurm_id.isdigit()

        ws_small_name = f"ws-small-{marker}.txt"
        ws_large_name = f"ws-large-{marker}.bin"
        data_small_name = f"data-small-{marker}.txt"
        data_large_name = f"data-large-{marker}.bin"
        ws_small = workspace_host / ws_small_name
        ws_large = workspace_host / ws_large_name
        workspace_cleanup.extend([ws_small, ws_large])
        data_small = data_tree.headless / data_small_name
        data_large = data_tree.headless / data_large_name
        for path in (ws_small, ws_large, data_small, data_large):
            assert path.is_file(), path
        assert ws_small.read_text(encoding="utf-8") == f"small-ws-{marker}\n"
        assert data_small.read_text(encoding="utf-8") == f"small-data-{marker}\n"
        assert ws_large.read_bytes() == b"W" * 131072
        assert data_large.read_bytes() == b"D" * 131072

        jobs_before = require_ok(
            await http.request("GET", "/v1/jobs", token=operator),
            "job list before retrieval",
        )
        ids_before = sorted(
            item["job_id"]
            for item in (jobs_before.get("jobs") or [])
            if isinstance(item, dict)
        )

        # Listings: recursive workspace and data mount, pagination cursor.
        workspace_entries = await _list_all(
            http, live, job_id, "workspace", recursive=True, limit=100
        )
        workspace_by_path = {entry["path"]: entry for entry in workspace_entries}
        assert workspace_by_path[ws_small_name] == {
            "path": ws_small_name,
            "type": "file",
            "size": ws_small.stat().st_size,
        }
        assert workspace_by_path[ws_large_name]["size"] == 131072
        data_entries = await _list_all(
            http, live, job_id, handle, recursive=True, limit=3
        )
        data_by_path = {entry["path"]: entry for entry in data_entries}
        assert data_by_path[data_small_name]["size"] == data_small.stat().st_size
        assert data_by_path[data_large_name]["size"] == 131072
        first_list = require_ok(
            await _artifact_request(
                http,
                live,
                job_id,
                "artifacts",
                "workspace",
                path="",
                recursive=True,
                limit=100,
            ),
            "workspace list result metadata",
        )
        assert first_list.get("result", {}).get("exit_code") == 7
        assert first_list.get("run_mode") == "headless"

        # Exact bytes and checksums for small/large workspace and data files.
        for mount, path, host_path in (
            ("workspace", ws_small_name, ws_small),
            ("workspace", ws_large_name, ws_large),
            (handle, data_small_name, data_small),
            (handle, data_large_name, data_large),
        ):
            payload, pages, _version, last = await _read_artifact_bytes(
                http, live, job_id, mount, path
            )
            assert payload == host_path.read_bytes()
            assert last["sha256"] == hashlib.sha256(payload[-65536:]).hexdigest()
            if host_path.stat().st_size > 65536:
                assert pages == 2
            else:
                assert pages == 1
                assert last["complete"] is True
        assert first_list.get("result", {}).get("job_id") == job_id

        # Logs: legacy tail unchanged and full >32KiB paging both streams.
        script_stdout = "".join(
            f"out-{index:04d}-{marker}\n" for index in range(1800)
        )
        script_stderr = "".join(
            f"err-{index:04d}-{marker}\n" for index in range(1800)
        )
        assert len(script_stdout.encode()) > 32768
        assert len(script_stderr.encode()) > 32768
        state_dir = ctx.storage / "live" / "state" / "jobs" / job_id
        raw_stdout = (state_dir / f"slurm-{slurm_id}.out").read_bytes()
        raw_stderr = (state_dir / f"slurm-{slurm_id}.err").read_bytes()
        helper = _load_helper()
        expected_stdout = helper._sanitize_log_bytes(raw_stdout)
        expected_stderr = helper._sanitize_log_bytes(raw_stderr)
        assert script_stdout in expected_stdout
        assert script_stderr in expected_stderr
        legacy = await job_logs(http, live, job_id)
        assert legacy.get("available") is True, legacy
        assert legacy.get("stdout") == helper._sanitize_log_bytes(
            raw_stdout[-32768:]
        )
        assert legacy.get("stderr") == helper._sanitize_log_bytes(
            raw_stderr[-32768:]
        )
        assert legacy.get("stdout_truncated") is True
        assert legacy.get("stderr_truncated") is True
        assert legacy.get("result", {}).get("exit_code") == 7
        assert "paging" not in legacy

        both_page = require_ok(
            await http.request(
                "GET",
                f"/v1/jobs/{job_id}/logs",
                token=live,
                params={"stream": "both", "offset": "0", "limit": "32768"},
                timeout=120.0,
            ),
            "logs both first page",
        )
        assert both_page.get("paging") is True
        assert both_page.get("offset") == 0
        assert both_page.get("limit") == 32768
        assert both_page.get("stdout_present") is True
        assert both_page.get("stderr_present") is True
        assert both_page.get("result", {}).get("exit_code") == 7

        reconstructed_out, out_pages, final_out = await _collect_log_stream(
            http, live, job_id, "stdout", expected_exit=7
        )
        reconstructed_err, err_pages, final_err = await _collect_log_stream(
            http, live, job_id, "stderr", expected_exit=7
        )
        assert reconstructed_out == expected_stdout
        assert reconstructed_err == expected_stderr
        assert out_pages >= 2 and err_pages >= 2
        assert final_out["stdout_complete"] is True
        assert final_err["stderr_complete"] is True

        # MCP stdio tool surface and exact download through the real server.
        env = {
            key: value
            for key, value in os.environ.items()
            if not key.startswith("COMPUTEMCP_LIVE_TOKEN_")
        }
        env["COMPUTEMCP_GATEWAY"] = ctx.base_url
        env["COMPUTEMCP_TOKEN"] = live
        env.pop("COMPUTEMCP_TOKEN_FILE", None)
        params = StdioServerParameters(
            command=sys.executable,
            args=["-m", "compute_mcp.mcp_server"],
            env=env,
        )
        errlog = tempfile.TemporaryFile(mode="w+", encoding="utf-8")
        try:
            async with stdio_client(params, errlog=errlog) as (read, write):
                async with ClientSession(read, write) as session:
                    await session.initialize()
                    listed = await session.list_tools()
                    tools = {tool.name: tool for tool in listed.tools}
                    for name in (
                        "computeMCP_job_artifacts",
                        "computeMCP_job_artifact_download",
                        "computeMCP_job_logs",
                    ):
                        assert name in tools, name
                        assert name in MCP_TOOL_NAMES
                    logs_schema = getattr(
                        tools["computeMCP_job_logs"], "inputSchema", None
                    ) or getattr(tools["computeMCP_job_logs"], "input_schema", {})
                    assert "offset" in (logs_schema.get("properties") or {})
                    assert "limit" in (logs_schema.get("properties") or {})
                    for name in (
                        "computeMCP_job_artifacts",
                        "computeMCP_job_artifact_download",
                    ):
                        schema = getattr(tools[name], "inputSchema", None) or getattr(
                            tools[name], "input_schema", {}
                        )
                        assert schema.get("additionalProperties") is False, name

                    mcp_list = await _stdio_call(
                        session,
                        "computeMCP_job_artifacts",
                        {
                            "job_id": job_id,
                            "mount": "workspace",
                            "path": "",
                            "recursive": True,
                            "limit": 100,
                        },
                    )
                    assert {
                        "path": ws_small_name,
                        "type": "file",
                        "size": ws_small.stat().st_size,
                    } in (mcp_list.get("entries") or [])

                    local_path = tmp_path / "mcp-download.bin"
                    downloaded = await _stdio_call(
                        session,
                        "computeMCP_job_artifact_download",
                        {
                            "job_id": job_id,
                            "mount": "workspace",
                            "path": ws_large_name,
                            "local_path": str(local_path),
                        },
                    )
                    assert local_path.read_bytes() == ws_large.read_bytes()
                    assert downloaded.get("bytes_written") == 131072
                    assert (
                        downloaded.get("sha256")
                        == hashlib.sha256(ws_large.read_bytes()).hexdigest()
                    )
                    assert downloaded.get("complete") is True
                    assert downloaded.get("truncated") is False

                    mcp_logs = await _stdio_call(
                        session,
                        "computeMCP_job_logs",
                        {
                            "job_id": job_id,
                            "stream": "stdout",
                            "offset": 0,
                            "limit": 32768,
                        },
                    )
                    assert mcp_logs.get("paging") is True
                    assert mcp_logs.get("stdout_present") is True
                    assert mcp_logs.get("stdout_offset") == 0
                    assert (mcp_logs.get("result") or {}).get("exit_code") == 7
            errlog.flush()
            errlog.seek(0)
            server_stderr = errlog.read()
            assert live not in server_stderr
            assert "Traceback (most recent call last)" not in server_stderr
        finally:
            errlog.close()

        # Current-bytes semantics: add, change and remove after completion.
        added_ws = workspace_host / f"ws-added-{marker}.txt"
        added_data = data_tree.headless / f"data-added-{marker}.txt"
        added_ws.write_text("added-ws\n", encoding="utf-8")
        added_data.write_text("added-data\n", encoding="utf-8")
        workspace_cleanup.append(added_ws)
        added_list = await _list_all(
            http, live, job_id, handle, recursive=True, limit=100
        )
        assert any(
            entry["path"] == added_data.name for entry in added_list
        )
        added_bytes, _, _, _ = await _read_artifact_bytes(
            http, live, job_id, "workspace", added_ws.name
        )
        assert added_bytes == b"added-ws\n"
        added_data_bytes, _, _, _ = await _read_artifact_bytes(
            http, live, job_id, handle, added_data.name
        )
        assert added_data_bytes == b"added-data\n"

        ws_small.unlink()
        ws_small.write_text(f"ws-small-changed-{marker}\n", encoding="utf-8")
        workspace_cleanup.append(ws_small)
        changed_bytes, _, _, _ = await _read_artifact_bytes(
            http, live, job_id, "workspace", ws_small_name
        )
        assert changed_bytes == f"ws-small-changed-{marker}\n".encode()

        data_small.unlink()
        missing = await _artifact_request(
            http,
            live,
            job_id,
            "artifacts/read",
            handle,
            path=data_small_name,
        )
        _assert_http_error(missing, 404, {"artifact_not_found"})

        # Mutation between download pages is rejected as artifact_changed.
        first_page = require_ok(
            await _artifact_request(
                http,
                live,
                job_id,
                "artifacts/read",
                handle,
                path=data_large_name,
                offset=0,
                limit=65536,
            ),
            "large file first page",
        )
        first_version = first_page["artifact_version"]
        assert first_page["next_offset"] == 65536
        # Advance mtime explicitly so the size/dev/ino/mtime/ctime version
        # token differs even on coarse timestamp filesystems.
        original_data_large_stat = data_large.stat()
        data_large.unlink()
        data_large.write_bytes(b"Z" * 131072)
        mutated_mtime = original_data_large_stat.st_mtime_ns + 10_000_000_000
        os.utime(data_large, ns=(mutated_mtime, mutated_mtime))
        assert data_large.stat().st_size == original_data_large_stat.st_size
        assert data_large.stat().st_mtime_ns != original_data_large_stat.st_mtime_ns
        changed_page = await _artifact_request(
            http,
            live,
            job_id,
            "artifacts/read",
            handle,
            path=data_large_name,
            offset=65536,
            limit=65536,
            version=first_version,
        )
        _assert_http_error(changed_page, 409, {"artifact_changed"})

        # Traversal, absolute and symlink rejection; listings skip symlinks.
        symlink_ws = workspace_host / f"ws-link-{marker}"
        symlink_ws.symlink_to(ws_large)
        workspace_cleanup.append(symlink_ws)
        symlink_data = data_tree.headless / f"data-link-{marker}"
        symlink_data.symlink_to(data_tree.input_readme)
        ws_entries_after = await _list_all(
            http, live, job_id, "workspace", recursive=True, limit=100
        )
        assert all(
            entry["path"] != symlink_ws.name for entry in ws_entries_after
        )
        symlink_read = await _artifact_request(
            http,
            live,
            job_id,
            "artifacts/read",
            "workspace",
            path=symlink_ws.name,
        )
        _assert_http_error(symlink_read, 400, {"symlink_rejected"})
        data_symlink_read = await _artifact_request(
            http,
            live,
            job_id,
            "artifacts/read",
            handle,
            path=symlink_data.name,
        )
        _assert_http_error(data_symlink_read, 400, {"symlink_rejected"})
        for path_value in ("../etc/passwd", "/etc/passwd"):
            traversal = await _artifact_request(
                http,
                live,
                job_id,
                "artifacts/read",
                "workspace",
                path=path_value,
            )
            _assert_http_error(traversal, 400, {"invalid_request"})
        traversal_list = await _artifact_request(
            http,
            live,
            job_id,
            "artifacts",
            "workspace",
            path="../etc",
        )
        _assert_http_error(traversal_list, 400, {"invalid_request"})

        # Foreign job, unrecorded mount and revoked grant fail closed.
        foreign = await _artifact_request(
            http, live2, job_id, "artifacts", "workspace", path=""
        )
        _assert_http_error(foreign, 404, {"not_found"})
        unrecorded = await _artifact_request(
            http,
            live,
            job_id,
            "artifacts",
            "data_" + "0" * 16,
            path="",
        )
        _assert_http_error(unrecorded, 409, {"mount_not_selected"})

        await gatewayctl_ok(
            ctx,
            "operator",
            [
                "data-revoke",
                grant["grant_id"],
                "--reason",
                "revocation before artifact read",
            ],
        )
        if grant["grant_id"] in grant_ids:
            grant_ids.remove(grant["grant_id"])
        revoked_read = await _artifact_request(
            http,
            live,
            job_id,
            "artifacts/read",
            handle,
            path=added_data.name,
        )
        _assert_http_error(
            revoked_read,
            409,
            {"data_grant_revoked", "data_not_found", "data_access_denied"},
        )
        revoked_list = await _artifact_request(
            http, live, job_id, "artifacts", handle, path=""
        )
        _assert_http_error(
            revoked_list,
            409,
            {"data_grant_revoked", "data_not_found", "data_access_denied"},
        )
        workspace_still_ok = await _artifact_request(
            http, live, job_id, "artifacts", "workspace", path=""
        )
        assert workspace_still_ok.status == 200, workspace_still_ok.text

        # Revoking the shared-use policy capability fails workspace reads closed.
        original_config = await _disable_live_shared_use(ctx)
        try:
            shared_revoked = await _artifact_request(
                http, live, job_id, "artifacts", "workspace", path=""
            )
            _assert_http_error(shared_revoked, 403, {"data_access_denied"})
        finally:
            await _restore_config(ctx, original_config)

        # Retrieval never allocates a new job or mutates the terminal record.
        jobs_after = require_ok(
            await http.request("GET", "/v1/jobs", token=operator),
            "job list after retrieval",
        )
        ids_after = sorted(
            item["job_id"]
            for item in (jobs_after.get("jobs") or [])
            if isinstance(item, dict)
        )
        assert ids_after == ids_before
        final_status = await job_status(http, live, job_id)
        assert final_status.get("state") == "terminal"
        assert str(final_status.get("slurm_job_id")) == slurm_id
    finally:
        for path in workspace_cleanup:
            with contextlib.suppress(OSError):
                path.unlink()
        for job_id in jobs:
            await _cancel_if_active(http, operator, job_id)
        await _revoke_safely(ctx, grant_ids)


async def test_headless_artifacts_expired_state_route_closed_and_old_manifest(
    ctx: LiveStack, http: LiveHttp
) -> None:
    await ensure_route(ctx, http, LIVE)
    live = ctx.token("live")
    operator = ctx.token("operator")
    jobs: list[str] = []
    workspace_host = ctx.homes / "live" / "workspaces" / "shared"
    marker = uuid.uuid4().hex
    workspace_file = workspace_host / f"edge-{marker}.txt"
    manifest_path: Path | None = None
    original_manifest: str | None = None
    try:
        job_id = await _submit_headless(
            http,
            live,
            request_id=f"headless-edge-{marker}",
            command=[
                "/bin/sh",
                "-c",
                f"printf 'edge-%s\\n' '{marker}' > /computemcp/workspace/edge-{marker}.txt",
            ],
            workspace={"scope": "shared", "mode": "rw"},
        )
        jobs.append(job_id)
        terminal = await wait_job_terminal(http, live, job_id, timeout=300.0)
        assert terminal.get("run_mode") == "headless"
        assert workspace_file.is_file(), workspace_file
        jobs_before = require_ok(
            await http.request("GET", "/v1/jobs", token=operator),
            "job list before edge checks",
        )
        ids_before = sorted(
            item["job_id"]
            for item in (jobs_before.get("jobs") or [])
            if isinstance(item, dict)
        )

        # Missing cluster state for an owned terminal record -> job_expired.
        state_dir = ctx.storage / "live" / "state" / "jobs" / job_id
        assert state_dir.is_dir(), state_dir
        backup = state_dir.with_name(f"{state_dir.name}-artifact-backup")
        if backup.exists():
            shutil.rmtree(backup)
        state_dir.rename(backup)
        try:
            expired = await _artifact_request(
                http, live, job_id, "artifacts", "workspace", path=""
            )
            _assert_http_error(expired, 409, {"job_expired"})
        finally:
            if backup.exists():
                if state_dir.exists():
                    shutil.rmtree(state_dir)
                backup.rename(state_dir)

        # Route closed pre-dispatch -> structured 503 job_unavailable.
        await _stop_live_route(http, operator)
        try:
            closed_artifact = await _artifact_request(
                http, live, job_id, "artifacts", "workspace", path=""
            )
            _assert_http_error(closed_artifact, 503, {"job_unavailable"})
            closed_logs = await http.request(
                "GET",
                f"/v1/jobs/{job_id}/logs",
                token=live,
                params={"stream": "both", "offset": "0", "limit": "32768"},
                timeout=120.0,
            )
            _assert_http_error(closed_logs, 503, {"job_unavailable"})
        finally:
            await ensure_route(ctx, http, LIVE)

        # Old deployed manifest lacking job_artifacts_v1 fails closed with 409.
        config = tomllib.loads(ctx.config_file.read_text(encoding="utf-8"))
        bundle_cfg = config["targets"]["live"].get("bundle") or {}
        deploy_dir = bundle_cfg.get("deploy-dir") or bundle_cfg.get("deploy_dir")
        assert isinstance(deploy_dir, str) and deploy_dir.startswith("/"), bundle_cfg
        manifest_path = Path(deploy_dir) / "bundle-manifest.json"
        assert manifest_path.is_file(), manifest_path
        original_manifest = manifest_path.read_text(encoding="utf-8")
        manifest_payload = json.loads(original_manifest)
        assert manifest_payload.get("job_artifacts_v1") is True
        manifest_payload.pop("job_artifacts_v1")
        manifest_path.write_text(
            json.dumps(manifest_payload, indent=2, sort_keys=True) + "\n",
            encoding="utf-8",
        )
        await _stop_live_route(http, operator)
        await ensure_route(ctx, http, LIVE)
        try:
            old_artifact = await _artifact_request(
                http, live, job_id, "artifacts", "workspace", path=""
            )
            _assert_http_error(old_artifact, 409, {"unsupported_capability"})
            old_logs = await http.request(
                "GET",
                f"/v1/jobs/{job_id}/logs",
                token=live,
                params={"stream": "both", "offset": "0", "limit": "32768"},
                timeout=120.0,
            )
            _assert_http_error(old_logs, 409, {"unsupported_capability"})
        finally:
            manifest_path.write_text(original_manifest, encoding="utf-8")
            original_manifest = None
            await _stop_live_route(http, operator)
            await ensure_route(ctx, http, LIVE)

        restored = await _artifact_request(
            http, live, job_id, "artifacts", "workspace", path=""
        )
        assert restored.status == 200, restored.text
        assert (restored.json().get("result") or {}).get("exit_code") == 0

        jobs_after = require_ok(
            await http.request("GET", "/v1/jobs", token=operator),
            "job list after edge checks",
        )
        ids_after = sorted(
            item["job_id"]
            for item in (jobs_after.get("jobs") or [])
            if isinstance(item, dict)
        )
        assert ids_after == ids_before
    finally:
        if manifest_path is not None and original_manifest is not None:
            with contextlib.suppress(OSError):
                manifest_path.write_text(original_manifest, encoding="utf-8")
            with contextlib.suppress(Exception):
                await _stop_live_route(http, operator)
                await ensure_route(ctx, http, LIVE)
        with contextlib.suppress(OSError):
            workspace_file.unlink()
        for job_id in jobs:
            await _cancel_if_active(http, operator, job_id)
