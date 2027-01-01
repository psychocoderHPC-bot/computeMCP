# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Offline tests for the single MCP tool request boundary.

The MCP SDK still builds its per-parameter argument model from the Python
signature (``mcp/server/mcpserver/utilities/func_metadata.py``); the closed
models in ``compute_mcp.schemas.mcp`` are the authoritative wire validation and
run exactly once at the top of each tool handler, before any gateway call or
other side effect.  The pre-change required/optional sets below were captured
from the registered tool signatures before the boundary migration.
"""

from __future__ import annotations

import base64
import hashlib
import json
from pathlib import Path
from typing import IO, NamedTuple, TypeGuard, TypeVar

import pytest
from pydantic import BaseModel

from compute_mcp import mcp_server
from compute_mcp.mcp_server import MCP_TOOL_NAMES, GatewayClient, build_server

_DRAFT_ID = "draft-" + "a" * 24


class _CallRecord(NamedTuple):
    method: str
    path: str
    json: dict[str, object] | None
    params: dict[str, object] | None
    timeout: float | None


class _UploadRecord(NamedTuple):
    target: str
    remote_path: str
    payload: bytes
    length: int
    append: bool
    parents: bool
    job_id: str | None


class _TarUploadRecord(NamedTuple):
    target: str
    local_path: str
    remote_path: str
    parents: bool
    job_id: str | None


class _DownloadRecord(NamedTuple):
    target: str
    remote_path: str
    job_id: str | None


class _PlanBodyCall(NamedTuple):
    overrides: object
    root_mode: str | None
    clean_home: str | None
    queue: str | None
    environment: str | None
    walltime: str | None
    request_id: str | None
    kind: str | None
    run_mode: str | None
    prepared_sandbox: bool | None
    command: object
    env: object
    cwd: str | None
    workspace: object
    supplied: object
    preserve_overrides: bool


class _InspectionBodyCall(NamedTuple):
    operation: str
    queue: str | None
    environment: str | None
    job_id: str | None
    partition: str | None
    cursor: str | None


class _DraftBodyCall(NamedTuple):
    partition: object
    name: object
    overrides: object
    environment: str | None
    walltime: object
    association: object
    previous: object


class _SbatchTestBodyCall(NamedTuple):
    draft_id: object
    revision: object
    queue: object
    environment: str | None
    walltime: object
    overrides: object
    supplied: object


class _RecordingClient(GatewayClient):
    """Typed gateway stand-in that records every request without networking."""

    def __init__(self, response: dict[str, object] | None = None) -> None:
        super().__init__("http://127.0.0.1:1", "test-token")
        self.response: dict[str, object] = (
            response if response is not None else {"ok": True}
        )
        self.calls: list[_CallRecord] = []
        self.uploads: list[_UploadRecord] = []
        self.tar_uploads: list[_TarUploadRecord] = []
        self.downloads: list[_DownloadRecord] = []

    async def request(
        self,
        method: str,
        path: str,
        *,
        json: dict[str, object] | None = None,
        params: dict[str, object] | None = None,
        timeout: float | None = None,
    ) -> dict[str, object]:
        self.calls.append(_CallRecord(method, path, json, params, timeout))
        return self.response

    async def upload(
        self,
        target: str,
        remote_path: str,
        data: IO[bytes],
        length: int,
        *,
        append: bool = False,
        parents: bool = False,
        job_id: str | None = None,
    ) -> dict[str, object]:
        payload = data.read()
        self.uploads.append(
            _UploadRecord(
                target, remote_path, payload, length, append, parents, job_id
            )
        )
        return {"path": remote_path, "written": len(payload)}

    async def upload_tar(
        self,
        target: str,
        local_path: str,
        remote_path: str,
        *,
        parents: bool = True,
        job_id: str | None = None,
    ) -> dict[str, object]:
        self.tar_uploads.append(
            _TarUploadRecord(target, local_path, remote_path, parents, job_id)
        )
        return {"path": remote_path, "bytes": 1}

    async def download(
        self,
        target: str,
        remote_path: str,
        sink: IO[bytes],
        *,
        job_id: str | None = None,
    ) -> dict[str, object]:
        payload = b"downloaded"
        sink.write(payload)
        self.downloads.append(_DownloadRecord(target, remote_path, job_id))
        return {"path": remote_path, "written": len(payload)}


def _is_str_key_dict(value: object) -> TypeGuard[dict[str, object]]:
    return isinstance(value, dict)


def _is_object_list(value: object) -> TypeGuard[list[object]]:
    return isinstance(value, list)


def _string_set(value: object) -> set[str]:
    assert _is_object_list(value), value
    result: set[str] = set()
    for item in value:
        assert isinstance(item, str), item
        result.add(item)
    return result


def _error_payload(text: str) -> dict[str, object]:
    start = text.find("{")
    assert start >= 0, text
    decoded: object = json.JSONDecoder().raw_decode(text[start:])[0]
    assert _is_str_key_dict(decoded), text
    return decoded


async def _list_tool_schemas() -> dict[str, dict[str, object]]:
    client = _RecordingClient()
    server = build_server(client)
    schemas: dict[str, dict[str, object]] = {}
    for tool in await server.list_tools():
        raw: object = tool.input_schema
        assert _is_str_key_dict(raw), tool.name
        schemas[tool.name] = raw
    return schemas


_CALL_CASES: tuple[tuple[str, dict[str, object], _CallRecord], ...] = (
    (
        "computeMCP_targets",
        {},
        _CallRecord("GET", "/v1/targets", None, None, None),
    ),
    (
        "computeMCP_status",
        {"target": "rosi"},
        _CallRecord("GET", "/v1/targets/rosi", None, None, None),
    ),
    (
        "computeMCP_exec",
        {
            "target": "rosi",
            "command": "echo hi",
            "cwd": "/work",
            "timeout": 120,
            "env": {"OMP_NUM_THREADS": "4"},
            "stdin": "in\n",
            "job_id": "J1",
        },
        _CallRecord(
            "POST",
            "/v1/exec",
            {
                "target": "rosi",
                "command": "echo hi",
                "cwd": "/work",
                "job_id": "J1",
                "timeout": 120.0,
                "env": {"OMP_NUM_THREADS": "4"},
                "stdin": "in\n",
            },
            None,
            150.0,
        ),
    ),
    (
        "computeMCP_job_start",
        {
            "target": "rosi",
            "kind": "private",
            "overrides": {"gpus-per-node": 2},
            "root_mode": "clean",
            "clean_home": "bench",
            "request_id": "r1",
            "queue": "long",
            "environment": "development",
            "walltime": "01:00:00",
            "prepared_sandbox": True,
        },
        _CallRecord(
            "POST",
            "/v1/targets/rosi/sbatch",
            {
                "set": {"gpus-per-node": 2},
                "root_mode": "clean",
                "prepared_sandbox": True,
                "clean_home": "bench",
                "queue": "long",
                "environment": "development",
                "walltime": "01:00:00",
                "request_id": "r1",
            },
            None,
            None,
        ),
    ),
    (
        "computeMCP_job_preview",
        {
            "target": "rosi",
            "kind": "private",
            "queue": "long",
            "environment": "development",
            "walltime": "01:00:00",
            "overrides": {"gpus-per-node": 2},
            "root_mode": "clean",
            "clean_home": "bench",
            "run_mode": "headless",
            "command": "echo hi",
            "env": {"A": "1"},
            "cwd": "/work",
            "workspace": {"scope": "private", "mode": "rw"},
        },
        _CallRecord(
            "POST",
            "/v1/targets/rosi/preview",
            {
                "set": {"gpus-per-node": 2},
                "root_mode": "clean",
                "clean_home": "bench",
                "queue": "long",
                "environment": "development",
                "walltime": "01:00:00",
                "run_mode": "headless",
                "command": "echo hi",
                "env": {"A": "1"},
                "cwd": "/work",
                "workspace": {"scope": "private", "mode": "rw"},
            },
            None,
            None,
        ),
    ),
    (
        "computeMCP_slurm",
        {
            "target": "rosi",
            "operation": "accounting",
            "job_id": "J7",
            "environment": "development",
            "cursor": "c1",
        },
        _CallRecord(
            "POST",
            "/v1/targets/rosi/slurm",
            {
                "operation": "accounting",
                "environment": "development",
                "job_id": "J7",
                "cursor": "c1",
            },
            None,
            None,
        ),
    ),
    (
        "computeMCP_target_draft",
        {
            "source_target": "rosi",
            "partition": "gpu-long",
            "name": "rosi-long",
            "overrides": {"gpus-per-node": 2},
            "environment": "development",
            "walltime": "00:10:00",
            "association": {"account": "proj-a", "qos": "normal"},
            "previous": _DRAFT_ID,
        },
        _CallRecord(
            "POST",
            "/v1/targets/rosi/drafts",
            {
                "partition": "gpu-long",
                "name": "rosi-long",
                "environment": "development",
                "overrides": {"gpus-per-node": 2},
                "walltime": "00:10:00",
                "association": {"account": "proj-a", "qos": "normal"},
                "previous": _DRAFT_ID,
            },
            None,
            None,
        ),
    ),
    (
        "computeMCP_job_test",
        {
            "target": "rosi",
            "queue": "short",
            "environment": "development",
            "walltime": "00:10:00",
            "overrides": {"gpus-per-node": 1},
        },
        _CallRecord(
            "POST",
            "/v1/targets/rosi/sbatch-test",
            {
                "queue": "short",
                "environment": "development",
                "walltime": "00:10:00",
                "overrides": {"gpus-per-node": 1},
            },
            None,
            None,
        ),
    ),
    (
        "computeMCP_job_diagnose",
        {"job_id": "J7", "environment": "development"},
        _CallRecord(
            "POST",
            "/v1/jobs/J7/diagnose",
            {"environment": "development"},
            None,
            None,
        ),
    ),
    (
        "computeMCP_job_list",
        {"target": "rosi"},
        _CallRecord("GET", "/v1/jobs", None, {"target": "rosi"}, None),
    ),
    (
        "computeMCP_job_status",
        {"job_id": "J7"},
        _CallRecord("GET", "/v1/jobs/J7", None, None, None),
    ),
    (
        "computeMCP_job_logs",
        {"job_id": "J7", "stream": "stderr"},
        _CallRecord("GET", "/v1/jobs/J7/logs", None, {"stream": "stderr"}, None),
    ),
    (
        "computeMCP_job_logs",
        {"job_id": "J7", "stream": "stdout", "offset": 0, "limit": 4096},
        _CallRecord(
            "GET",
            "/v1/jobs/J7/logs",
            None,
            {"stream": "stdout", "offset": 0, "limit": 4096},
            None,
        ),
    ),
    (
        "computeMCP_job_artifacts",
        {
            "job_id": "J7",
            "mount": "workspace",
            "path": "out",
            "recursive": True,
            "cursor": "eyJhZnRlciI6ImEiLCJ2IjoxfQ",
            "limit": 25,
        },
        _CallRecord(
            "GET",
            "/v1/jobs/J7/artifacts",
            None,
            {
                "mount": "workspace",
                "path": "out",
                "recursive": "true",
                "limit": "25",
                "cursor": "eyJhZnRlciI6ImEiLCJ2IjoxfQ",
            },
            None,
        ),
    ),
    (
        "computeMCP_job_wait",
        {"job_id": "J7", "timeout": 5},
        _CallRecord(
            "GET",
            "/v1/jobs/J7",
            None,
            {"wait": "true", "timeout": 5.0},
            20.0,
        ),
    ),
    (
        "computeMCP_job_stop",
        {"job_id": "J7"},
        _CallRecord("POST", "/v1/jobs/J7/cancel", None, None, None),
    ),
    (
        "computeMCP_session_create",
        {
            "target": "hal",
            "columns": 100,
            "rows": 30,
            "job_id": "J1",
        },
        _CallRecord(
            "POST",
            "/v1/sessions",
            {
                "target": "hal",
                "cwd": None,
                "columns": 100,
                "rows": 30,
                "job_id": "J1",
            },
            None,
            None,
        ),
    ),
    (
        "computeMCP_session_write",
        {"session_id": "s1", "data": "ls\n", "job_id": "J1"},
        _CallRecord(
            "POST",
            "/v1/sessions/s1/write",
            {"data": "ls\n", "job_id": "J1"},
            None,
            None,
        ),
    ),
    (
        "computeMCP_session_read",
        {
            "session_id": "s1",
            "max_bytes": 1024,
            "wait": 0.0,
            "job_id": "J1",
        },
        _CallRecord(
            "POST",
            "/v1/sessions/s1/read",
            {"max_bytes": 1024, "wait": 0.0, "job_id": "J1"},
            None,
            None,
        ),
    ),
    (
        "computeMCP_session_read",
        {
            "session_id": "s1",
            "max_bytes": 1024,
            "wait": 0.0,
            "clean": True,
            "job_id": "J1",
        },
        _CallRecord(
            "POST",
            "/v1/sessions/s1/read",
            {
                "max_bytes": 1024,
                "wait": 0.0,
                "clean": True,
                "job_id": "J1",
            },
            None,
            None,
        ),
    ),
    (
        "computeMCP_session_resize",
        {"session_id": "s1", "columns": 80, "rows": 24, "job_id": "J1"},
        _CallRecord(
            "POST",
            "/v1/sessions/s1/resize",
            {"columns": 80, "rows": 24, "job_id": "J1"},
            None,
            None,
        ),
    ),
    (
        "computeMCP_session_close",
        {"session_id": "s1", "job_id": "J1"},
        _CallRecord(
            "DELETE", "/v1/sessions/s1", None, {"job_id": "J1"}, None
        ),
    ),
    (
        "computeMCP_sessions",
        {"target": "rosi", "job_id": "J1"},
        _CallRecord(
            "GET",
            "/v1/sessions",
            None,
            {"target": "rosi", "job_id": "J1"},
            None,
        ),
    ),
    (
        "computeMCP_file_read",
        {"target": "rosi", "path": "/tmp/x", "job_id": "J1"},
        _CallRecord(
            "GET",
            "/v1/files/read",
            None,
            {"target": "rosi", "path": "/tmp/x", "job_id": "J1"},
            None,
        ),
    ),
    (
        "computeMCP_file_read_base64",
        {"target": "rosi", "path": "/tmp/x"},
        _CallRecord(
            "GET",
            "/v1/files/read",
            None,
            {"target": "rosi", "path": "/tmp/x", "encoding": "base64"},
            None,
        ),
    ),
    (
        "computeMCP_file_write",
        {
            "target": "rosi",
            "path": "/tmp/x",
            "content": "hello",
            "encoding": "base64",
            "job_id": "J1",
        },
        _CallRecord(
            "PUT",
            "/v1/files/write",
            {"path": "/tmp/x", "content": "hello", "encoding": "base64"},
            {"target": "rosi", "job_id": "J1"},
            None,
        ),
    ),
    (
        "computeMCP_file_list",
        {"target": "rosi", "path": "/tmp", "job_id": "J1"},
        _CallRecord(
            "GET",
            "/v1/files/list",
            None,
            {"target": "rosi", "path": "/tmp", "job_id": "J1"},
            None,
        ),
    ),
    (
        "computeMCP_file_stat",
        {"target": "rosi", "path": "/tmp/x"},
        _CallRecord(
            "GET",
            "/v1/files/stat",
            None,
            {"target": "rosi", "path": "/tmp/x"},
            None,
        ),
    ),
    (
        "computeMCP_file_mkdir",
        {"target": "rosi", "path": "/tmp/new", "job_id": "J1"},
        _CallRecord(
            "POST",
            "/v1/files/mkdir",
            {"path": "/tmp/new"},
            {"target": "rosi", "job_id": "J1"},
            None,
        ),
    ),
    (
        "computeMCP_file_remove",
        {"target": "rosi", "path": "/tmp/x"},
        _CallRecord(
            "POST",
            "/v1/files/remove",
            {"path": "/tmp/x"},
            {"target": "rosi"},
            None,
        ),
    ),
    (
        "computeMCP_file_rename",
        {
            "target": "rosi",
            "source": "/tmp/a",
            "destination": "/tmp/b",
            "job_id": "J1",
        },
        _CallRecord(
            "POST",
            "/v1/files/rename",
            {"source": "/tmp/a", "destination": "/tmp/b"},
            {"target": "rosi", "job_id": "J1"},
            None,
        ),
    ),
    (
        "computeMCP_file_chmod",
        {
            "target": "rosi",
            "path": "/tmp/x",
            "mode": "644",
            "job_id": "J1",
        },
        _CallRecord(
            "POST",
            "/v1/files/chmod",
            {"path": "/tmp/x", "mode": "644"},
            {"target": "rosi", "job_id": "J1"},
            None,
        ),
    ),
)

_SCHEMA_CONTRACT: dict[str, tuple[frozenset[str], frozenset[str]]] = {
    "computeMCP_targets": (frozenset(), frozenset({"detail"})),
    "computeMCP_status": (frozenset({"target"}), frozenset()),
    "computeMCP_exec": (
        frozenset({"target", "command"}),
        frozenset({"cwd", "timeout", "env", "stdin", "job_id"}),
    ),
    "computeMCP_job_start": (
        frozenset({"target"}),
        frozenset(
            {
                "kind",
                "overrides",
                "root_mode",
                "clean_home",
                "request_id",
                "queue",
                "environment",
                "walltime",
                "run_mode",
                "prepared_sandbox",
                "command",
                "env",
                "cwd",
                "workspace",
                "data_handles",
            }
        ),
    ),
    "computeMCP_job_preview": (
        frozenset({"target"}),
        frozenset(
            {
                "kind",
                "queue",
                "environment",
                "walltime",
                "overrides",
                "root_mode",
                "clean_home",
                "run_mode",
                "prepared_sandbox",
                "command",
                "env",
                "cwd",
                "workspace",
                "data_handles",
            }
        ),
    ),
    "computeMCP_data_request": (
        frozenset({"target", "path", "access", "reason"}),
        frozenset({"label", "request_id"}),
    ),
    "computeMCP_data_requests": (
        frozenset(),
        frozenset({"target", "status", "cursor", "limit"}),
    ),
    "computeMCP_data_request_status": (
        frozenset({"request_id"}),
        frozenset(),
    ),
    "computeMCP_data_request_cancel": (
        frozenset({"request_id"}),
        frozenset({"reason"}),
    ),
    "computeMCP_data_list": (
        frozenset({"target"}),
        frozenset({"path", "cursor", "limit"}),
    ),
    "computeMCP_data_resolve": (
        frozenset({"target", "path", "access"}),
        frozenset(),
    ),
    "computeMCP_data_release": (
        frozenset({"grant_id"}),
        frozenset({"reason"}),
    ),
    "computeMCP_slurm": (
        frozenset({"target", "operation"}),
        frozenset({"queue", "environment", "job_id", "partition", "cursor"}),
    ),
    "computeMCP_target_draft": (
        frozenset({"source_target", "partition", "name"}),
        frozenset(
            {
                "overrides",
                "environment",
                "walltime",
                "association",
                "previous",
            }
        ),
    ),
    "computeMCP_job_test": (
        frozenset({"target"}),
        frozenset(
            {
                "draft_id",
                "revision",
                "queue",
                "environment",
                "walltime",
                "overrides",
            }
        ),
    ),
    "computeMCP_job_diagnose": (
        frozenset({"job_id"}),
        frozenset({"environment"}),
    ),
    "computeMCP_job_list": (frozenset(), frozenset({"target"})),
    "computeMCP_job_status": (frozenset({"job_id"}), frozenset()),
    "computeMCP_job_logs": (
        frozenset({"job_id"}),
        frozenset({"stream", "offset", "limit"}),
    ),
    "computeMCP_job_artifacts": (
        frozenset({"job_id", "mount"}),
        frozenset({"path", "recursive", "cursor", "limit"}),
    ),
    "computeMCP_job_artifact_download": (
        frozenset({"job_id", "mount", "path", "local_path"}),
        frozenset(),
    ),
    "computeMCP_job_wait": (
        frozenset({"job_id"}),
        frozenset({"timeout"}),
    ),
    "computeMCP_job_stop": (frozenset({"job_id"}), frozenset()),
    "computeMCP_session_create": (
        frozenset({"target"}),
        frozenset({"cwd", "columns", "rows", "job_id"}),
    ),
    "computeMCP_session_write": (
        frozenset({"session_id", "data"}),
        frozenset({"job_id"}),
    ),
    "computeMCP_session_read": (
        frozenset({"session_id"}),
        frozenset({"max_bytes", "wait", "clean", "job_id"}),
    ),
    "computeMCP_session_resize": (
        frozenset({"session_id", "columns", "rows"}),
        frozenset({"job_id"}),
    ),
    "computeMCP_session_close": (
        frozenset({"session_id"}),
        frozenset({"job_id"}),
    ),
    "computeMCP_sessions": (
        frozenset(),
        frozenset({"target", "job_id"}),
    ),
    "computeMCP_file_read": (
        frozenset({"target", "path"}),
        frozenset({"job_id"}),
    ),
    "computeMCP_file_read_base64": (
        frozenset({"target", "path"}),
        frozenset({"job_id"}),
    ),
    "computeMCP_file_write": (
        frozenset({"target", "path", "content"}),
        frozenset({"encoding", "job_id"}),
    ),
    "computeMCP_file_list": (
        frozenset({"target", "path"}),
        frozenset({"job_id"}),
    ),
    "computeMCP_file_stat": (
        frozenset({"target", "path"}),
        frozenset({"job_id"}),
    ),
    "computeMCP_file_mkdir": (
        frozenset({"target", "path"}),
        frozenset({"job_id"}),
    ),
    "computeMCP_file_remove": (
        frozenset({"target", "path"}),
        frozenset({"job_id"}),
    ),
    "computeMCP_file_rename": (
        frozenset({"target", "source", "destination"}),
        frozenset({"job_id"}),
    ),
    "computeMCP_file_upload": (
        frozenset({"target", "local_path", "remote_path"}),
        frozenset({"append", "parents", "recursive", "job_id"}),
    ),
    "computeMCP_file_upload_tar": (
        frozenset({"target", "local_path", "remote_path"}),
        frozenset({"parents", "job_id"}),
    ),
    "computeMCP_file_upload_tree": (
        frozenset({"target", "local_path", "remote_path"}),
        frozenset(
            {
                "overwrite",
                "skip_existing",
                "parents",
                "max_files",
                "include",
                "exclude",
                "job_id",
            }
        ),
    ),
    "computeMCP_file_download": (
        frozenset({"target", "remote_path", "local_path"}),
        frozenset({"recursive", "job_id"}),
    ),
    "computeMCP_file_chmod": (
        frozenset({"target", "path", "mode"}),
        frozenset({"job_id"}),
    ),
}

_BASE_DRAFT: dict[str, object] = {
    "source_target": "rosi",
    "partition": "gpu-long",
    "name": "rosi-long",
}

_INVALID_CASES: tuple[tuple[str, dict[str, object], str], ...] = (
    (
        "computeMCP_targets",
        {"detail": "bogus"},
        "detail",
    ),
    (
        "computeMCP_status",
        {"target": "rosi", "extra": 1},
        "extra",
    ),
    (
        "computeMCP_job_start",
        {"target": "rosi", "run_mode": "headless"},
        "headless",
    ),
    (
        "computeMCP_job_preview",
        {"target": "rosi", "run_mode": "headless"},
        "headless",
    ),
    (
        "computeMCP_job_test",
        {"target": "rosi", "draft_id": _DRAFT_ID},
        "revision",
    ),
    (
        "computeMCP_target_draft",
        {**_BASE_DRAFT, "overrides": {"nodes": True}},
        "overrides.nodes",
    ),
    (
        "computeMCP_target_draft",
        {**_BASE_DRAFT, "overrides": {"nodes": "2"}},
        "overrides.nodes",
    ),
    (
        "computeMCP_target_draft",
        {**_BASE_DRAFT, "overrides": {"nodes": 0}},
        "overrides.nodes",
    ),
    (
        "computeMCP_target_draft",
        {
            **_BASE_DRAFT,
            "association": {
                "account": "proj",
                "use-site-account": True,
                "qos": "normal",
            },
        },
        "association",
    ),
    (
        "computeMCP_slurm",
        {"target": "rosi", "operation": "accounting"},
        "job_id",
    ),
    (
        "computeMCP_session_read",
        {"session_id": "s1", "clean": "true"},
        "clean",
    ),
    (
        "computeMCP_job_artifacts",
        {"job_id": "J7", "mount": "workspace", "path": "../escape"},
        "path",
    ),
    (
        "computeMCP_job_artifact_download",
        {
            "job_id": "J7",
            "mount": "workspace",
            "path": "a.txt",
            "local_path": "",
        },
        "local_path",
    ),
    (
        "computeMCP_job_logs",
        {"job_id": "J7", "offset": -1},
        "offset",
    ),
)


async def test_migrated_tools_forward_identical_gateway_payloads() -> None:
    client = _RecordingClient()
    server = build_server(client)
    for tool, arguments, expected in _CALL_CASES:
        client.calls.clear()
        await server.call_tool(tool, arguments)
        assert client.calls == [expected], tool


async def test_targets_detail_minimal_forwards_query() -> None:
    client = _RecordingClient()
    server = build_server(client)
    await server.call_tool("computeMCP_targets", {"detail": "minimal"})
    await server.call_tool("computeMCP_targets", {"detail": "full"})
    await server.call_tool("computeMCP_targets", {})
    assert client.calls == [
        _CallRecord("GET", "/v1/targets", None, {"detail": "minimal"}, None),
        _CallRecord("GET", "/v1/targets", None, None, None),
        _CallRecord("GET", "/v1/targets", None, None, None),
    ]


async def test_shared_preview_forwards_explicit_null_clean_home() -> None:
    omitted = _RecordingClient()
    await build_server(omitted).call_tool(
        "computeMCP_job_preview",
        {"target": "rosi", "kind": "shared", "environment": "development"},
    )
    assert omitted.calls == [
        _CallRecord(
            "POST",
            "/v1/targets/rosi/preview",
            {"environment": "development", "kind": "shared"},
            None,
            None,
        )
    ]
    explicit = _RecordingClient()
    await build_server(explicit).call_tool(
        "computeMCP_job_preview",
        {
            "target": "rosi",
            "kind": "shared",
            "environment": "development",
            "clean_home": None,
        },
    )
    assert explicit.calls == [
        _CallRecord(
            "POST",
            "/v1/targets/rosi/preview",
            {
                "environment": "development",
                "clean_home": None,
                "kind": "shared",
            },
            None,
            None,
        )
    ]


async def test_file_transfer_tools_forward_identical_payloads(
    tmp_path: Path,
) -> None:
    client = _RecordingClient()
    server = build_server(client)

    upload_file = tmp_path / "upload.bin"
    upload_file.write_bytes(b"payload")
    await server.call_tool(
        "computeMCP_file_upload",
        {
            "target": "hal",
            "local_path": str(upload_file),
            "remote_path": "/remote/x",
            "append": True,
            "parents": True,
            "recursive": False,
            "job_id": "J1",
        },
    )
    assert client.uploads == [
        _UploadRecord(
            "hal", "/remote/x", b"payload", 7, True, True, "J1"
        )
    ]
    assert client.calls == []

    tar_root = tmp_path / "tar_src"
    tar_root.mkdir()
    await server.call_tool(
        "computeMCP_file_upload_tar",
        {
            "target": "hal",
            "local_path": str(tar_root),
            "remote_path": "/remote/dst",
            "parents": False,
            "job_id": "J1",
        },
    )
    assert client.tar_uploads == [
        _TarUploadRecord("hal", str(tar_root), "/remote/dst", False, "J1")
    ]

    tree_root = tmp_path / "tree_src"
    tree_root.mkdir()
    client.calls.clear()
    await server.call_tool(
        "computeMCP_file_upload_tree",
        {
            "target": "hal",
            "local_path": str(tree_root),
            "remote_path": "/remote/tree",
            "overwrite": False,
            "skip_existing": True,
            "parents": True,
            "max_files": 5,
            "include": ["*.txt"],
            "exclude": ["*.o"],
            "job_id": "J1",
        },
    )
    assert client.calls == [
        _CallRecord(
            "GET",
            "/v1/files/stat",
            None,
            {"target": "hal", "path": "/remote/tree", "job_id": "J1"},
            None,
        ),
        _CallRecord(
            "POST",
            "/v1/files/mkdir",
            {"path": "/remote/tree"},
            {"target": "hal", "job_id": "J1"},
            None,
        ),
    ]

    download_file = tmp_path / "downloaded.bin"
    await server.call_tool(
        "computeMCP_file_download",
        {
            "target": "hal",
            "remote_path": "/remote/x",
            "local_path": str(download_file),
            "recursive": False,
            "job_id": "J1",
        },
    )
    assert client.downloads == [
        _DownloadRecord("hal", "/remote/x", "J1")
    ]
    assert download_file.read_bytes() == b"downloaded"


class _ArtifactPageClient(_RecordingClient):
    def __init__(self, pages: list[dict[str, object]]) -> None:
        super().__init__()
        self.pages = list(pages)
        self.index = 0

    async def request(
        self,
        method: str,
        path: str,
        *,
        json: dict[str, object] | None = None,
        params: dict[str, object] | None = None,
        timeout: float | None = None,
    ) -> dict[str, object]:
        self.calls.append(_CallRecord(method, path, json, params, timeout))
        page = self.pages[self.index]
        self.index += 1
        return page


def _artifact_page(
    *,
    job_id: str,
    content: bytes,
    offset: int,
    next_offset: int,
    eof: bool,
    version: str,
) -> dict[str, object]:
    page = content
    size = 6
    return {
        "job_id": job_id,
        "target": "rosi",
        "run_mode": "headless",
        "mount": "workspace",
        "path": "out.bin",
        "size": size,
        "offset": offset,
        "next_offset": next_offset,
        "eof": eof,
        "complete": eof,
        "truncated": not eof,
        "bytes_read": len(page),
        "sha256": hashlib.sha256(page).hexdigest(),
        "data_base64": base64.b64encode(page).decode("ascii"),
        "artifact_version": version,
        "result": None,
    }


async def test_job_artifact_download_pages_and_replaces_atomically(
    tmp_path: Path,
) -> None:
    version = "a" * 64
    client = _ArtifactPageClient(
        [
            _artifact_page(
                job_id="J7",
                content=b"abc",
                offset=0,
                next_offset=3,
                eof=False,
                version=version,
            ),
            _artifact_page(
                job_id="J7",
                content=b"def",
                offset=3,
                next_offset=6,
                eof=True,
                version=version,
            ),
        ]
    )
    server = build_server(client)
    destination = tmp_path / "nested" / "out.bin"
    await server.call_tool(
        "computeMCP_job_artifact_download",
        {
            "job_id": "J7",
            "mount": "workspace",
            "path": "out.bin",
            "local_path": str(destination),
        },
    )
    assert destination.read_bytes() == b"abcdef"
    assert client.calls == [
        _CallRecord(
            "GET",
            "/v1/jobs/J7/artifacts/read",
            None,
            {"mount": "workspace", "path": "out.bin", "offset": 0, "limit": 65536},
            None,
        ),
        _CallRecord(
            "GET",
            "/v1/jobs/J7/artifacts/read",
            None,
            {
                "mount": "workspace",
                "path": "out.bin",
                "offset": 3,
                "limit": 65536,
                "version": version,
            },
            None,
        ),
    ]


async def test_closed_schemas_match_pre_change_required_optional_sets() -> None:
    schemas = await _list_tool_schemas()
    assert set(schemas) == set(MCP_TOOL_NAMES)
    assert set(_SCHEMA_CONTRACT) == set(MCP_TOOL_NAMES)
    for name, (required, optional) in _SCHEMA_CONTRACT.items():
        schema = schemas[name]
        assert schema.get("additionalProperties") is False, name
        raw_properties: object = schema.get("properties")
        assert _is_str_key_dict(raw_properties), name
        properties = set(raw_properties)
        required_names = _string_set(schema.get("required") or [])
        assert required_names == required, name
        assert properties == required | optional, name
        assert properties - required_names == optional, name


async def test_invalid_requests_return_error_payload_without_gateway_calls(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = _install_builder_recorders(monkeypatch)
    for tool, arguments, expected_path in _INVALID_CASES:
        calls.plan.clear()
        calls.inspection.clear()
        calls.draft.clear()
        calls.test.clear()
        client = _RecordingClient()
        server = build_server(client)
        with pytest.raises(Exception) as excinfo:
            await server.call_tool(tool, arguments)
        payload = _error_payload(str(excinfo.value))
        assert payload.get("code") == "invalid_request", (tool, payload)
        message = payload.get("message")
        assert isinstance(message, str), (tool, payload)
        assert message.startswith(f"invalid request for {tool}:"), (
            tool,
            message,
        )
        assert expected_path in message, (tool, message)
        assert client.calls == [], tool
        assert calls.plan == [], tool
        assert calls.inspection == [], tool
        assert calls.draft == [], tool
        assert calls.test == [], tool


async def test_boundary_error_does_not_echo_secret_input(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "sk-secret/token-12345"
    cases: tuple[tuple[str, dict[str, object], str], ...] = (
        ("computeMCP_status", {"target": secret}, "target"),
        (
            "computeMCP_target_draft",
            {**_BASE_DRAFT, "overrides": {"nodes": secret}},
            "overrides.nodes",
        ),
        (
            "computeMCP_job_start",
            {"target": "rosi", "kind": secret},
            "",
        ),
    )
    calls = _install_builder_recorders(monkeypatch)
    for tool, arguments, expected_path in cases:
        calls.plan.clear()
        calls.inspection.clear()
        calls.draft.clear()
        calls.test.clear()
        client = _RecordingClient()
        server = build_server(client)
        with pytest.raises(Exception) as excinfo:
            await server.call_tool(tool, arguments)
        text = str(excinfo.value)
        assert secret not in text, tool
        payload = _error_payload(text)
        assert payload.get("code") == "invalid_request", tool
        message = payload.get("message")
        assert isinstance(message, str), tool
        assert message.startswith(f"invalid request for {tool}:"), (
            tool,
            message,
        )
        if expected_path:
            assert expected_path in message, (tool, message)
        assert client.calls == [], tool
        assert calls.plan == [], tool
        assert calls.inspection == [], tool
        assert calls.draft == [], tool
        assert calls.test == [], tool


_ModelT = TypeVar("_ModelT", bound=BaseModel)


class _BuilderCalls(NamedTuple):
    plan: list[_PlanBodyCall]
    inspection: list[_InspectionBodyCall]
    draft: list[_DraftBodyCall]
    test: list[_SbatchTestBodyCall]


def _install_builder_recorders(
    monkeypatch: pytest.MonkeyPatch,
) -> _BuilderCalls:
    plan_calls: list[_PlanBodyCall] = []
    original_plan = mcp_server.build_plan_body

    def recording_plan(
        *,
        overrides: object = None,
        root_mode: str | None = None,
        clean_home: str | None = None,
        queue: str | None = None,
        environment: str | None = None,
        walltime: str | None = None,
        request_id: str | None = None,
        kind: str | None = None,
        run_mode: str | None = None,
        prepared_sandbox: bool | None = None,
        command: object = None,
        env: object = None,
        cwd: str | None = None,
        workspace: object = None,
        supplied: object = None,
        preserve_overrides: bool = False,
    ) -> dict[str, object] | None:
        plan_calls.append(
            _PlanBodyCall(
                overrides=overrides,
                root_mode=root_mode,
                clean_home=clean_home,
                queue=queue,
                environment=environment,
                walltime=walltime,
                request_id=request_id,
                kind=kind,
                run_mode=run_mode,
                prepared_sandbox=prepared_sandbox,
                command=command,
                env=env,
                cwd=cwd,
                workspace=workspace,
                supplied=supplied,
                preserve_overrides=preserve_overrides,
            )
        )
        return original_plan(
            overrides=overrides,
            root_mode=root_mode,
            clean_home=clean_home,
            queue=queue,
            environment=environment,
            walltime=walltime,
            request_id=request_id,
            kind=kind,
            run_mode=run_mode,
            prepared_sandbox=prepared_sandbox,
            command=command,
            env=env,
            cwd=cwd,
            workspace=workspace,
            supplied=supplied,
            preserve_overrides=preserve_overrides,
        )

    inspection_calls: list[_InspectionBodyCall] = []
    original_inspection = mcp_server.build_inspection_body

    def recording_inspection(
        operation: str,
        *,
        queue: str | None = None,
        environment: str | None = None,
        job_id: str | None = None,
        partition: str | None = None,
        cursor: str | None = None,
    ) -> dict[str, object]:
        inspection_calls.append(
            _InspectionBodyCall(
                operation=operation,
                queue=queue,
                environment=environment,
                job_id=job_id,
                partition=partition,
                cursor=cursor,
            )
        )
        return original_inspection(
            operation,
            queue=queue,
            environment=environment,
            job_id=job_id,
            partition=partition,
            cursor=cursor,
        )

    draft_calls: list[_DraftBodyCall] = []
    original_draft = mcp_server.build_draft_body

    def recording_draft(
        partition: object,
        name: object,
        *,
        overrides: object = None,
        environment: str | None = None,
        walltime: object = None,
        association: object = None,
        previous: object = None,
    ) -> dict[str, object]:
        draft_calls.append(
            _DraftBodyCall(
                partition=partition,
                name=name,
                overrides=overrides,
                environment=environment,
                walltime=walltime,
                association=association,
                previous=previous,
            )
        )
        return original_draft(
            partition,
            name,
            overrides=overrides,
            environment=environment,
            walltime=walltime,
            association=association,
            previous=previous,
        )

    test_calls: list[_SbatchTestBodyCall] = []
    original_test = mcp_server.build_sbatch_test_body

    def recording_test(
        *,
        draft_id: object = None,
        revision: object = None,
        queue: object = None,
        environment: str | None = None,
        walltime: object = None,
        overrides: object = None,
        supplied: object = None,
    ) -> dict[str, object]:
        test_calls.append(
            _SbatchTestBodyCall(
                draft_id=draft_id,
                revision=revision,
                queue=queue,
                environment=environment,
                walltime=walltime,
                overrides=overrides,
                supplied=supplied,
            )
        )
        return original_test(
            draft_id=draft_id,
            revision=revision,
            queue=queue,
            environment=environment,
            walltime=walltime,
            overrides=overrides,
            supplied=supplied,
        )

    monkeypatch.setattr(mcp_server, "build_plan_body", recording_plan)
    monkeypatch.setattr(
        mcp_server, "build_inspection_body", recording_inspection
    )
    monkeypatch.setattr(mcp_server, "build_draft_body", recording_draft)
    monkeypatch.setattr(
        mcp_server, "build_sbatch_test_body", recording_test
    )
    return _BuilderCalls(
        plan=plan_calls,
        inspection=inspection_calls,
        draft=draft_calls,
        test=test_calls,
    )


async def test_boundary_validated_once_per_request(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = mcp_server.parse_closed
    boundaries: list[str] = []

    def counting(
        model: type[_ModelT], data: object, boundary: str
    ) -> _ModelT:
        boundaries.append(boundary)
        return original(model, data, boundary)

    monkeypatch.setattr(mcp_server, "parse_closed", counting)
    client = _RecordingClient()
    server = build_server(client)
    cases: tuple[tuple[str, dict[str, object], str], ...] = (
        (
            "computeMCP_targets",
            {"detail": "minimal"},
            "computeMCP_targets",
        ),
        (
            "computeMCP_job_wait",
            {"job_id": "J7", "timeout": 1},
            "computeMCP_job_wait",
        ),
        (
            "computeMCP_session_read",
            {"session_id": "s1", "max_bytes": 1, "wait": 0.0},
            "computeMCP_session_read",
        ),
        (
            "computeMCP_job_logs",
            {"job_id": "J7", "stream": "both"},
            "computeMCP_job_logs",
        ),
        ("computeMCP_job_start", {"target": "rosi"}, "computeMCP_job_start"),
        ("computeMCP_job_preview", {"target": "rosi"}, "computeMCP_job_preview"),
        (
            "computeMCP_slurm",
            {"target": "rosi", "operation": "partitions"},
            "computeMCP_slurm",
        ),
        ("computeMCP_target_draft", _BASE_DRAFT, "computeMCP_target_draft"),
        (
            "computeMCP_job_test",
            {"target": "rosi", "draft_id": _DRAFT_ID, "revision": 1},
            "computeMCP_job_test",
        ),
    )
    for tool, arguments, boundary in cases:
        before = len(boundaries)
        await server.call_tool(tool, arguments)
        assert len(boundaries) == before + 1, tool
        assert boundaries[-1] == boundary, tool


async def test_builders_receive_model_validated_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original_parse = mcp_server.parse_closed
    boundaries: list[str] = []

    def counting(
        model: type[_ModelT], data: object, boundary: str
    ) -> _ModelT:
        boundaries.append(boundary)
        return original_parse(model, data, boundary)

    calls = _install_builder_recorders(monkeypatch)
    plan_calls = calls.plan
    inspection_calls = calls.inspection
    draft_calls = calls.draft
    test_calls = calls.test
    monkeypatch.setattr(mcp_server, "parse_closed", counting)
    client = _RecordingClient()
    server = build_server(client)

    plan_calls.clear()
    inspection_calls.clear()
    draft_calls.clear()
    test_calls.clear()
    before = len(boundaries)
    await server.call_tool(
        "computeMCP_job_start",
        {
            "target": "rosi",
            "kind": "private",
            "overrides": {"nodes": None, "gpus-per-node": 2},
            "root_mode": None,
            "clean_home": "bench",
            "queue": "long",
            "run_mode": "headless",
            "prepared_sandbox": True,
            "command": ["bash", "-c", "true"],
            "env": {"A": "1"},
            "cwd": "/work",
            "workspace": {"scope": "private", "mode": "rw"},
        },
    )
    assert len(boundaries) == before + 1
    assert boundaries[-1] == "computeMCP_job_start"
    assert plan_calls == [
        _PlanBodyCall(
            overrides={"nodes": None, "gpus-per-node": 2},
            root_mode=None,
            clean_home="bench",
            queue="long",
            environment=None,
            walltime=None,
            request_id=None,
            kind=None,
            run_mode="headless",
            prepared_sandbox=True,
            command=["bash", "-c", "true"],
            env={"A": "1"},
            cwd="/work",
            workspace={"scope": "private", "mode": "rw"},
            supplied=frozenset(
                {
                    "overrides",
                    "root_mode",
                    "clean_home",
                    "queue",
                    "run_mode",
                    "prepared_sandbox",
                    "command",
                    "env",
                    "cwd",
                    "workspace",
                }
            ),
            preserve_overrides=True,
        )
    ]
    assert inspection_calls == []
    assert draft_calls == []
    assert test_calls == []

    plan_calls.clear()
    before = len(boundaries)
    await server.call_tool(
        "computeMCP_job_preview",
        {
            "target": "rosi",
            "kind": "private",
            "queue": None,
            "environment": None,
            "overrides": None,
            "root_mode": "clean",
            "workspace": {"scope": "shared", "mode": "ro"},
        },
    )
    assert len(boundaries) == before + 1
    assert boundaries[-1] == "computeMCP_job_preview"
    assert plan_calls == [
        _PlanBodyCall(
            overrides=None,
            root_mode="clean",
            clean_home=None,
            queue=None,
            environment=None,
            walltime=None,
            request_id=None,
            kind="private",
            run_mode=None,
            prepared_sandbox=None,
            command=None,
            env=None,
            cwd=None,
            workspace={"scope": "shared", "mode": "ro"},
            supplied=frozenset(
                {"queue", "environment", "overrides", "root_mode", "workspace"}
            ),
            preserve_overrides=True,
        )
    ]

    inspection_calls.clear()
    before = len(boundaries)
    await server.call_tool(
        "computeMCP_slurm",
        {
            "target": "rosi",
            "operation": "partitions",
            "queue": "short",
            "environment": None,
            "job_id": None,
            "partition": None,
            "cursor": None,
        },
    )
    assert len(boundaries) == before + 1
    assert boundaries[-1] == "computeMCP_slurm"
    assert inspection_calls == [
        _InspectionBodyCall(
            operation="partitions",
            queue="short",
            environment=None,
            job_id=None,
            partition=None,
            cursor=None,
        )
    ]

    draft_calls.clear()
    before = len(boundaries)
    await server.call_tool(
        "computeMCP_target_draft",
        {
            **_BASE_DRAFT,
            "overrides": {
                "nodes": 2,
                "gpus-per-node": 0,
                "mem-per-node": "2048M",
                "mode": "full",
            },
            "environment": "development",
            "association": {"account": "proj", "use-site-qos": True},
            "previous": {"draft_id": _DRAFT_ID, "revision": 2},
        },
    )
    assert len(boundaries) == before + 1
    assert boundaries[-1] == "computeMCP_target_draft"
    assert draft_calls == [
        _DraftBodyCall(
            partition="gpu-long",
            name="rosi-long",
            overrides={
                "nodes": 2,
                "gpus-per-node": 0,
                "mem-per-node": "2048M",
                "mode": "full",
            },
            environment="development",
            walltime=None,
            association={"account": "proj", "use-site-qos": True},
            previous={"draft_id": _DRAFT_ID, "revision": 2},
        )
    ]

    test_calls.clear()
    before = len(boundaries)
    await server.call_tool(
        "computeMCP_job_test",
        {
            "target": "rosi",
            "queue": "short",
            "environment": None,
            "walltime": "10:00",
            "overrides": {"mem-per-node": "2G"},
        },
    )
    assert len(boundaries) == before + 1
    assert boundaries[-1] == "computeMCP_job_test"
    assert test_calls == [
        _SbatchTestBodyCall(
            draft_id=None,
            revision=None,
            queue="short",
            environment=None,
            walltime="10:00",
            overrides={"mem-per-node": "2G"},
            supplied=frozenset(
                {"target", "queue", "environment", "walltime", "overrides"}
            ),
        )
    ]

    test_calls.clear()
    before = len(boundaries)
    await server.call_tool(
        "computeMCP_job_test",
        {"target": "rosi", "draft_id": _DRAFT_ID, "revision": 2},
    )
    assert len(boundaries) == before + 1
    assert boundaries[-1] == "computeMCP_job_test"
    assert test_calls == [
        _SbatchTestBodyCall(
            draft_id=_DRAFT_ID,
            revision=2,
            queue=None,
            environment=None,
            walltime=None,
            overrides=None,
            supplied=frozenset({"target", "draft_id", "revision"}),
        )
    ]
    for tool, arguments, _ in _INVALID_CASES:
        invalid_client = _RecordingClient()
        invalid_server = build_server(invalid_client)
        with pytest.raises(Exception):
            await invalid_server.call_tool(tool, arguments)
        assert invalid_client.calls == [], tool
