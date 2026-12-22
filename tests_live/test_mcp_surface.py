# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Live MCP surface tests through the real MCP server and gateway HTTP API."""

from __future__ import annotations

import asyncio
import base64
import json
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest

from compute_mcp.mcp_server import GatewayClient, MCP_TOOL_NAMES, build_server

from live_helpers import (
    LiveHttp,
    LiveStack,
    cancel_job,
    ensure_route,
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
