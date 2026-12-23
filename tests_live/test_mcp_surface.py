# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Live MCP surface tests through the real MCP server and gateway HTTP API."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import os
import shlex
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

import pytest
from mcp import ClientSession
from mcp.client.stdio import StdioServerParameters, stdio_client

from compute_mcp.mcp_server import GatewayClient, MCP_TOOL_NAMES, build_server

from data_fixtures import INPUT_README, create_unique_tree
from live_helpers import (
    LiveHttp,
    LiveStack,
    cancel_job,
    ensure_route,
    gatewayctl_error,
    gatewayctl_ok,
    job_data_handles,
    job_data_mounts,
    run_gatewayctl,
    wait_job_ready,
    wait_job_terminal,
)

pytestmark = pytest.mark.live


async def _call(server, name: str, arguments: dict | None = None):
    result = await server.call_tool(name, arguments or {})
    content = getattr(result, "content", None)
    if content:
        text = content[0].text
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return text
    structured = getattr(result, "structuredContent", None)
    if structured is not None:
        return structured
    raise AssertionError(f"unexpected MCP result: {result!r}")


async def _call_error(server, name: str, arguments: dict | None = None) -> Exception:
    try:
        await server.call_tool(name, arguments or {})
    except Exception as exc:  # noqa: BLE001 - tests inspect the tool error
        return exc
    raise AssertionError(f"expected MCP tool error for {name}")


async def test_mcp_tool_surface_and_real_workflow(
    ctx: LiveStack, http: LiveHttp, tmp_path: Path
) -> None:
    await ensure_route(ctx, http, "live2")
    token = ctx.token("live2")
    client = GatewayClient(ctx.base_url, token)
    server = build_server(client)
    shared_id: str | None = None
    try:
        tools = {tool.name: tool for tool in await server.list_tools()}
        for name in MCP_TOOL_NAMES:
            assert name in tools, f"MCP tool missing: {name}"
        for name in (
            "computeMCP_targets",
            "computeMCP_status",
            "computeMCP_exec",
            "computeMCP_job_start",
            "computeMCP_job_preview",
            "computeMCP_data_request",
            "computeMCP_data_requests",
            "computeMCP_data_request_status",
            "computeMCP_data_request_cancel",
            "computeMCP_data_list",
            "computeMCP_data_resolve",
            "computeMCP_data_release",
            "computeMCP_slurm",
            "computeMCP_job_test",
            "computeMCP_job_diagnose",
            "computeMCP_job_list",
            "computeMCP_job_status",
            "computeMCP_job_wait",
            "computeMCP_job_stop",
            "computeMCP_session_create",
            "computeMCP_session_write",
            "computeMCP_session_read",
            "computeMCP_session_close",
            "computeMCP_file_read",
            "computeMCP_file_read_base64",
            "computeMCP_file_write",
            "computeMCP_file_list",
            "computeMCP_file_stat",
            "computeMCP_file_mkdir",
            "computeMCP_file_remove",
            "computeMCP_file_rename",
            "computeMCP_file_upload",
            "computeMCP_file_upload_tar",
            "computeMCP_file_download",
        ):
            assert name in tools, name
        for name in (
            "computeMCP_status",
            "computeMCP_job_start",
            "computeMCP_job_preview",
            "computeMCP_data_request",
            "computeMCP_data_requests",
            "computeMCP_data_request_status",
            "computeMCP_data_request_cancel",
            "computeMCP_data_list",
            "computeMCP_data_resolve",
            "computeMCP_data_release",
            "computeMCP_slurm",
            "computeMCP_target_draft",
            "computeMCP_job_test",
            "computeMCP_job_diagnose",
        ):
            schema = getattr(tools[name], "input_schema", None)
            assert isinstance(schema, dict), name
            assert schema.get("additionalProperties") is False, name
        for name, tool in tools.items():
            annotations = getattr(tool, "annotations", None)
            if annotations is None:
                continue
            read_only = getattr(annotations, "readOnlyHint", None)
            destructive = getattr(annotations, "destructiveHint", None)
            assert not (read_only is True and destructive is True), name

        targets = await _call(server, "computeMCP_targets")
        assert any(item.get("name") == "live" for item in targets["targets"])
        assert any(item.get("name") == "direct" for item in targets["targets"])
        status = await _call(server, "computeMCP_status", {"target": "live"})
        assert status["sharing"] == "exclusive"
        caps = status["slurm_capabilities"]
        assert caps["queue_profiles"]["cpu"]["environments"]["ubuntu"][
            "gpus_per_node"
        ] == 0

        preview = await _call(
            server,
            "computeMCP_job_preview",
            {
                "target": "live",
                "kind": "private",
                "queue": "cpu",
                "environment": "ubuntu",
                "overrides": {"cpus-per-node": 2},
            },
        )
        assert preview["resources"]["cpus"] == 2
        assert preview["resources"]["gpus"] == 0
        assert preview["planned"]["environment"] == "ubuntu"

        test_only = await _call(
            server,
            "computeMCP_job_test",
            {
                "target": "live",
                "queue": "cpu",
                "environment": "ubuntu",
                "walltime": "00:05:00",
                "overrides": {"cpus-per-node": 1},
            },
        )
        assert test_only["status"] == "passed", test_only
        assert test_only["submitted"] is False

        shared = await _call(
            server,
            "computeMCP_job_start",
            {"target": "live", "kind": "shared"},
        )
        job_id = shared.get("job_id") or shared["job"]["job_id"]
        shared_id = job_id
        assert shared.get("route") == "open"
        waited = await _call(
            server,
            "computeMCP_job_wait",
            {"job_id": job_id, "timeout": 420.0},
        )
        assert waited["state"] == "ready", waited
        job_status = await _call(
            server, "computeMCP_job_status", {"job_id": job_id}
        )
        assert job_status["queue"] == "cpu"
        assert job_status["environment"] == "ubuntu"
        assert job_status["resources"]["cpus"] == 1
        assert job_status["resources"]["gpus"] == 0
        jobs = await _call(server, "computeMCP_job_list", {"target": "live"})
        assert any(job["job_id"] == job_id for job in jobs["jobs"])

        partitions = await _call(
            server,
            "computeMCP_slurm",
            {"target": "live", "operation": "partitions", "queue": "cpu"},
        )
        assert partitions["unavailable"] is False
        assert any(
            row.get("partition") == "cpu" and row.get("total_cpus") == 2
            for row in partitions["rows"]
        )
        diagnosis = await _call(
            server, "computeMCP_job_diagnose", {"job_id": job_id}
        )
        assert "state" in diagnosis

        executed = await _call(
            server,
            "computeMCP_exec",
            {
                "target": "live",
                "job_id": job_id,
                "command": (
                    "printf 'mcp-exec-%s\\n' ok; "
                    "printf 'user=%s uid=%s\\n' \"$(id -un)\" \"$(id -u)\""
                ),
            },
        )
        assert executed["exit_status"] == 0, executed
        assert "mcp-exec-ok" in executed["stdout"]
        if ctx.runtime == "apptainer":
            assert "user=root uid=0" in executed["stdout"]
        else:
            assert "user=ubuntu" in executed["stdout"]
            assert "user=root" not in executed["stdout"]

        base_dir = "/home/ubuntu/mcp-live"
        await _call(
            server,
            "computeMCP_file_mkdir",
            {"target": "live", "path": base_dir, "job_id": job_id},
        )
        remote_text = f"{base_dir}/text.txt"
        await _call(
            server,
            "computeMCP_file_write",
            {
                "target": "live",
                "path": remote_text,
                "content": "mcp-live-content",
                "job_id": job_id,
            },
        )
        read_text = await _call(
            server,
            "computeMCP_file_read",
            {"target": "live", "path": remote_text, "job_id": job_id},
        )
        assert read_text["content"] == "mcp-live-content"
        stat = await _call(
            server,
            "computeMCP_file_stat",
            {"target": "live", "path": remote_text, "job_id": job_id},
        )
        assert stat["type"] == "file"
        listing = await _call(
            server,
            "computeMCP_file_list",
            {"target": "live", "path": base_dir, "job_id": job_id},
        )
        assert any(entry["name"] == "text.txt" for entry in listing["entries"])

        local_bin = tmp_path / "upload.bin"
        payload = b"mcp-upload-\x00\x01\xff"
        local_bin.write_bytes(payload)
        remote_bin = f"{base_dir}/upload.bin"
        uploaded = await _call(
            server,
            "computeMCP_file_upload",
            {
                "target": "live",
                "local_path": str(local_bin),
                "remote_path": remote_bin,
                "job_id": job_id,
            },
        )
        assert uploaded["written"] == len(payload)
        encoded = await _call(
            server,
            "computeMCP_file_read_base64",
            {"target": "live", "path": remote_bin, "job_id": job_id},
        )
        assert base64.b64decode(encoded["content"]) == payload
        downloaded = tmp_path / "downloaded.bin"
        download = await _call(
            server,
            "computeMCP_file_download",
            {
                "target": "live",
                "remote_path": remote_bin,
                "local_path": str(downloaded),
                "job_id": job_id,
            },
        )
        assert download["written"] == len(payload)
        assert downloaded.read_bytes() == payload

        local_tree = tmp_path / "tree"
        (local_tree / "sub").mkdir(parents=True)
        (local_tree / "a.txt").write_text("tar-a", encoding="utf-8")
        (local_tree / "sub" / "b.txt").write_text("tar-b", encoding="utf-8")
        tar_result = await _call(
            server,
            "computeMCP_file_upload_tar",
            {
                "target": "live",
                "local_path": str(local_tree),
                "remote_path": f"{base_dir}/tree",
                "job_id": job_id,
            },
        )
        assert tar_result["bytes"] > 0
        tar_read = await _call(
            server,
            "computeMCP_file_read",
            {"target": "live", "path": f"{base_dir}/tree/sub/b.txt", "job_id": job_id},
        )
        assert tar_read["content"] == "tar-b"

        renamed = await _call(
            server,
            "computeMCP_file_rename",
            {
                "target": "live",
                "source": remote_text,
                "destination": f"{base_dir}/moved.txt",
                "job_id": job_id,
            },
        )
        assert renamed is not None
        await _call(
            server,
            "computeMCP_file_remove",
            {"target": "live", "path": f"{base_dir}/moved.txt", "job_id": job_id},
        )

        created = await _call(
            server,
            "computeMCP_session_create",
            {
                "target": "live",
                "job_id": job_id,
                "cwd": "/home/ubuntu",
                "columns": 100,
                "rows": 30,
            },
        )
        session_id = created["session_id"]
        try:
            written = await _call(
                server,
                "computeMCP_session_write",
                {
                    "session_id": session_id,
                    "data": "printf 'MCP_PTY_%s\\n' 77\n",
                    "job_id": job_id,
                },
            )
            assert written["written"] > 0
            collected = ""
            collected_text = ""
            deadline = time.monotonic() + 20.0
            while time.monotonic() < deadline:
                chunk = await _call(
                    server,
                    "computeMCP_session_read",
                    {
                        "session_id": session_id,
                        "max_bytes": 8192,
                        "wait": 0.5,
                        "clean": True,
                        "job_id": job_id,
                    },
                )
                collected += str(chunk.get("data", ""))
                text = chunk.get("text")
                assert isinstance(text, str), chunk
                assert "\r\n" not in text, text
                collected_text += text
                if "MCP_PTY_77" in collected:
                    break
            assert "MCP_PTY_77" in collected, collected
            assert "MCP_PTY_77" in collected_text, collected_text
        finally:
            closed = await _call(
                server,
                "computeMCP_session_close",
                {"session_id": session_id, "job_id": job_id},
            )
            assert closed["closed"] is True

        # Read-only client is denied private submission and cannot see a job
        # it has no shared-use grant for.
        viewer_client = GatewayClient(ctx.base_url, ctx.token("viewer"))
        viewer_server = build_server(viewer_client)
        try:
            error = await _call_error(
                viewer_server,
                "computeMCP_job_start",
                {
                    "target": "live",
                    "kind": "private",
                    "queue": "cpu",
                    "environment": "ubuntu",
                    "request_id": f"viewer-mcp-{uuid.uuid4().hex}",
                },
            )
            text = str(error).lower()
            assert any(
                token in text
                for token in ("not_found", "not found", "not available", "denied", "quota")
            ), text
            hidden = await _call_error(
                viewer_server,
                "computeMCP_job_status",
                {"job_id": job_id},
            )
            hidden_text = str(hidden).lower()
            assert any(
                token in hidden_text
                for token in ("job not found", "not_found", "not found", "not available")
            ), hidden_text
        finally:
            await viewer_client.close()
    finally:
        try:
            if shared_id is not None:
                await cancel_job(http, ctx.token("operator"), shared_id)
                await wait_job_terminal(http, ctx.token("live2"), shared_id)
        finally:
            await client.close()


def test_mcp_cli_entrypoint_help_lists_tools() -> None:
    proc = subprocess.run(
        [sys.executable, "-m", "compute_mcp.mcp_server", "--help"],
        check=False,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 0, proc.stderr
    assert "computeMCP_job_start" in proc.stdout
    assert "computeMCP_file_upload_tar" in proc.stdout


DATA_TOOLS = (
    "computeMCP_data_request",
    "computeMCP_data_requests",
    "computeMCP_data_request_status",
    "computeMCP_data_request_cancel",
    "computeMCP_data_list",
    "computeMCP_data_resolve",
    "computeMCP_data_release",
)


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


async def _stdio_call(session: ClientSession, name: str, arguments: dict) -> object:
    result = await session.call_tool(name, arguments)
    is_error, text, decoded = _stdio_text(result)
    if is_error:
        raise AssertionError(f"MCP stdio tool {name} failed: {text[:1000]}")
    if decoded is None:
        raise AssertionError(f"MCP stdio tool {name} returned no JSON: {text[:500]}")
    return decoded


async def _stdio_error(
    session: ClientSession, name: str, arguments: dict
) -> dict:
    try:
        result = await session.call_tool(name, arguments)
    except Exception as exc:  # noqa: BLE001 - SDK may raise or return isError
        is_error, text, decoded = _stdio_text(exc)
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
        is_error, text, decoded = _stdio_text(result)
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
    raise AssertionError(f"expected structured MCP stdio error for {name}: {text[:1000]}")


def _stdio_tool_schema(tool: object) -> dict:
    schema = getattr(tool, "input_schema", None)
    if not isinstance(schema, dict):
        schema = getattr(tool, "inputSchema", None)
    if not isinstance(schema, dict) and isinstance(tool, dict):
        schema = tool.get("input_schema") or tool.get("inputSchema")
    assert isinstance(schema, dict), f"tool has no input schema: {tool!r}"
    return schema


def _unwrap_request_payload(payload: object) -> dict:
    assert isinstance(payload, dict), payload
    nested = payload.get("request")
    return nested if isinstance(nested, dict) else payload


async def test_mcp_stdio_real_server_data_tools_and_job_handles(
    ctx: LiveStack, http: LiveHttp
) -> None:
    await ensure_route(ctx, http, "live")
    tree = create_unique_tree(
        ctx.data_root, "mcp-stdio", suffix=uuid.uuid4().hex[:8]
    )
    token = ctx.token("live")
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("COMPUTEMCP_LIVE_TOKEN_")
    }
    env["COMPUTEMCP_GATEWAY"] = ctx.base_url
    env["COMPUTEMCP_TOKEN"] = token
    env.pop("COMPUTEMCP_TOKEN_FILE", None)
    params = StdioServerParameters(
        command=sys.executable,
        args=["-m", "compute_mcp.mcp_server"],
        env=env,
    )
    grant_ids: list[str] = []
    job_id: str | None = None
    errlog = tempfile.TemporaryFile(mode="w+", encoding="utf-8")
    try:
        async with stdio_client(params, errlog=errlog) as (read, write):
            async with ClientSession(read, write) as session:
                await session.initialize()
                listed_tools = await session.list_tools()
                tools = {tool.name: tool for tool in listed_tools.tools}
                for name in MCP_TOOL_NAMES:
                    assert name in tools, f"stdio MCP tool missing: {name}"
                for name in DATA_TOOLS:
                    schema = _stdio_tool_schema(tools[name])
                    assert schema.get("additionalProperties") is False, name
                    assert schema.get("properties"), name
                request_schema = _stdio_tool_schema(
                    tools["computeMCP_data_request"]
                )
                assert set(request_schema.get("required") or []) == {
                    "target",
                    "path",
                    "access",
                    "reason",
                }
                resolve_schema = _stdio_tool_schema(
                    tools["computeMCP_data_resolve"]
                )
                assert set(resolve_schema.get("required") or []) == {
                    "target",
                    "path",
                    "access",
                }
                for name in (
                    "computeMCP_job_start",
                    "computeMCP_job_preview",
                ):
                    schema = _stdio_tool_schema(tools[name])
                    assert schema.get("additionalProperties") is False, name
                    assert "data_handles" in (schema.get("properties") or {}), name

                created = await _stdio_call(
                    session,
                    "computeMCP_data_request",
                    {
                        "target": "live",
                        "path": str(tree.input),
                        "access": "ro",
                        "reason": "MCP stdio data request",
                        "label": "stdio-input",
                        "request_id": f"stdio-{uuid.uuid4().hex}",
                    },
                )
                created_obj = _unwrap_request_payload(created)
                req_id = created_obj.get("request_id")
                assert isinstance(req_id, str) and req_id.startswith("dreq_")
                assert created_obj.get("state") == "pending"
                approved = await gatewayctl_ok(
                    ctx, "operator", ["data-approve", req_id]
                )
                approve_req = _unwrap_request_payload(approved)
                grant = approved.get("grant") if isinstance(approved.get("grant"), dict) else approved
                handle = (
                    approve_req.get("resource_id")
                    or approve_req.get("handle")
                    or grant.get("resource_id")
                    or grant.get("handle")
                )
                grant_id = approve_req.get("grant_id") or grant.get("grant_id")
                assert isinstance(handle, str) and handle.startswith("data_")
                assert isinstance(grant_id, str) and grant_id.startswith("dgrant_")
                grant_ids.append(grant_id)

                status = await _stdio_call(
                    session,
                    "computeMCP_data_request_status",
                    {"request_id": req_id},
                )
                status_obj = _unwrap_request_payload(status)
                assert status_obj.get("state") == "approved", status
                assert status_obj.get("approved_path") == str(tree.input)
                assert status_obj.get("grant_id") == grant_id

                requests = await _stdio_call(
                    session,
                    "computeMCP_data_requests",
                    {"status": "approved", "target": "live"},
                )
                req_items = requests.get("items") if isinstance(requests, dict) else None
                assert isinstance(req_items, list), requests
                assert any(
                    _unwrap_request_payload(item).get("request_id") == req_id
                    for item in req_items
                    if isinstance(item, dict)
                )

                resources = await _stdio_call(
                    session, "computeMCP_data_list", {"target": "live"}
                )
                res_items = resources.get("items") if isinstance(resources, dict) else None
                assert isinstance(res_items, list), resources
                resource = next(
                    (
                        item
                        for item in res_items
                        if isinstance(item, dict) and item.get("handle") == handle
                    ),
                    None,
                )
                assert resource is not None, resources
                assert resource.get("native_path") == str(tree.input)
                assert resource.get("mount_path") == str(tree.input)
                assert resource.get("access") == "ro"

                resolved = await _stdio_call(
                    session,
                    "computeMCP_data_resolve",
                    {
                        "target": "live",
                        "path": str(tree.input_readme),
                        "access": "ro",
                    },
                )
                assert resolved.get("matched") is True, resolved
                assert resolved.get("handle") == handle
                assert resolved.get("grant_id") == grant_id
                assert resolved.get("container_path") == str(tree.input_readme)
                assert resolved.get("relative_suffix") in (
                    "README.txt",
                    "/README.txt",
                )
                no_rw = await _stdio_call(
                    session,
                    "computeMCP_data_resolve",
                    {
                        "target": "live",
                        "path": str(tree.input_readme),
                        "access": "rw",
                    },
                )
                assert no_rw.get("matched") is False, no_rw
                assert no_rw.get("reason") in ("no_match", "ambiguous")

                preview = await _stdio_call(
                    session,
                    "computeMCP_job_preview",
                    {
                        "target": "live",
                        "kind": "private",
                        "queue": "cpu",
                        "environment": "ubuntu",
                        "data_handles": [handle],
                    },
                )
                assert job_data_handles(preview) == [handle]
                preview_mounts = job_data_mounts(preview)
                assert len(preview_mounts) == 1
                assert preview_mounts[0].get("handle") == handle
                assert preview_mounts[0].get("access") == "ro"
                assert preview_mounts[0].get("mount_path") == str(tree.input)

                started = await _stdio_call(
                    session,
                    "computeMCP_job_start",
                    {
                        "target": "live",
                        "kind": "private",
                        "queue": "cpu",
                        "environment": "ubuntu",
                        "request_id": f"stdio-job-{uuid.uuid4().hex}",
                        "run_mode": "headless",
                        "command": [
                            "/bin/sh",
                            "-c",
                            (
                                f"cat {shlex.quote(str(tree.input_readme))} && "
                                f"echo mcp-stdio-data-ok"
                            ),
                        ],
                        "cwd": str(tree.input),
                        "data_handles": [handle],
                    },
                )
                if isinstance(started, dict) and started.get("job_id"):
                    job_id = str(started["job_id"])
                elif isinstance(started, dict) and isinstance(started.get("job"), dict):
                    job_id = str(started["job"].get("job_id"))
                assert isinstance(job_id, str) and job_id.startswith("job-"), started
                assert job_data_handles(started) in ([], [handle])
                if job_data_mounts(started):
                    assert job_data_mounts(started)[0].get("handle") == handle

                waited = await _stdio_call(
                    session,
                    "computeMCP_job_wait",
                    {"job_id": job_id, "timeout": 360.0},
                )
                waited_job = (
                    waited.get("job", waited) if isinstance(waited, dict) else waited
                )
                assert waited_job.get("state") == "terminal", waited
                assert job_data_handles(waited_job) == [handle]
                logs = await _stdio_call(
                    session, "computeMCP_job_logs", {"job_id": job_id}
                )
                assert logs.get("available") is True, logs
                assert INPUT_README.strip() in str(logs.get("stdout", ""))
                assert "mcp-stdio-data-ok" in str(logs.get("stdout", ""))
                result_info = logs.get("result") or {}
                assert result_info.get("exit_code") == 0, result_info

                pending = await _stdio_call(
                    session,
                    "computeMCP_data_request",
                    {
                        "target": "live",
                        "path": str(tree.output),
                        "access": "ro",
                        "reason": "cancel through stdio",
                    },
                )
                pending_id = _unwrap_request_payload(pending).get("request_id")
                cancelled = await _stdio_call(
                    session,
                    "computeMCP_data_request_cancel",
                    {"request_id": pending_id, "reason": "No longer needed"},
                )
                assert _unwrap_request_payload(cancelled).get("state") == "cancelled"

                error = await _stdio_error(
                    session,
                    "computeMCP_data_request_status",
                    {"request_id": "dreq_" + "0" * 16},
                )
                assert error.get("code") == "data_not_found", error

                unknown_handle = await _stdio_error(
                    session,
                    "computeMCP_job_preview",
                    {
                        "target": "live",
                        "kind": "private",
                        "queue": "cpu",
                        "environment": "ubuntu",
                        "data_handles": ["data_" + "0" * 16],
                    },
                )
                assert unknown_handle.get("code") == "data_not_found", unknown_handle

                released = await _stdio_call(
                    session,
                    "computeMCP_data_release",
                    {"grant_id": grant_id, "reason": "stdio cleanup"},
                )
                released_grant = (
                    released.get("grant")
                    if isinstance(released, dict)
                    and isinstance(released.get("grant"), dict)
                    else released
                )
                assert released_grant.get("state") == "revoked", released
                grant_ids.clear()
                after_release = await _stdio_call(
                    session, "computeMCP_data_list", {"target": "live"}
                )
                after_items = (
                    after_release.get("items")
                    if isinstance(after_release, dict)
                    else None
                )
                assert isinstance(after_items, list), after_release
                assert all(
                    item.get("handle") != handle
                    for item in after_items
                    if isinstance(item, dict)
                )
        errlog.flush()
        errlog.seek(0)
        server_stderr = errlog.read()
        assert token not in server_stderr
        assert "Traceback (most recent call last)" not in server_stderr
    finally:
        errlog.close()
        if job_id is not None:
            with contextlib.suppress(Exception):
                current = await http.request(
                    "GET", f"/v1/jobs/{job_id}", token=ctx.token("operator")
                )
                if current.status == 200 and current.json().get("state") != "terminal":
                    await cancel_job(http, ctx.token("operator"), job_id)
                    await wait_job_terminal(
                        http, ctx.token("operator"), job_id, timeout=180.0
                    )
        for grant_id in grant_ids:
            with contextlib.suppress(Exception):
                await run_gatewayctl(
                    ctx,
                    "operator",
                    ["data-revoke", grant_id, "--reason", "stdio test cleanup"],
                )


async def test_gatewayctl_real_subprocess_data_surface(
    ctx: LiveStack, http: LiveHttp
) -> None:
    await ensure_route(ctx, http, "live")
    pending = await gatewayctl_ok(
        ctx, "live", ["data-requests", "--status", "pending"]
    )
    assert isinstance(pending, dict) and isinstance(pending.get("items"), list)
    grants = await gatewayctl_ok(
        ctx, "operator", ["data-grants", "--status", "active", "--limit", "5"]
    )
    assert isinstance(grants, dict) and isinstance(grants.get("items"), list)
    human = await gatewayctl_ok(
        ctx, "operator", ["data-requests"], json_output=False
    )
    assert "REQUEST" in human.stdout or "no data requests" in human.stdout
    error_result, error = await gatewayctl_error(
        ctx, "operator", ["data-request", "dreq_" + "0" * 16]
    )
    assert error_result.returncode != 0
    assert error.get("code") == "data_not_found", error
    bad = await run_gatewayctl(
        ctx, "operator", ["data-requests", "--limit", "999"]
    )
    assert bad.returncode != 0
    forbidden = await gatewayctl_error(
        ctx, "live", ["data-approve", "dreq_" + "0" * 16]
    )
    assert forbidden[1].get("code") in {
        "data_access_denied",
        "data_not_found",
    }, forbidden[1]
