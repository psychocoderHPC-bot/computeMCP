# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Behavior tests for the closed MCP request boundary models."""

from __future__ import annotations

import builtins
import json
import math
import os
from pathlib import Path
import socket
from typing import NoReturn, TypeGuard

import pytest
from pydantic import BaseModel, ValidationError

from compute_mcp.schemas.base import (
    MAX_ISSUES,
    MAX_LOC_LENGTH,
    MAX_MSG_LENGTH,
    BoundaryError,
    ClosedRequest,
    ForwardResponse,
    ParsedTextRequest,
    field_issues,
    parse_closed,
    parse_text,
    to_issue,
)
from compute_mcp.schemas.mcp import (
    AssociationSelector,
    DraftJobTestRequest,
    DraftOverrides,
    ExecRequest,
    FileChmodRequest,
    FileDownloadRequest,
    FileListRequest,
    FileMkdirRequest,
    FileReadBase64Request,
    FileReadRequest,
    FileRemoveRequest,
    FileRenameRequest,
    FileStatRequest,
    FileUploadRequest,
    FileUploadTarRequest,
    FileUploadTreeRequest,
    FileWriteRequest,
    ARTIFACT_CURSOR_MAX_CHARS,
    ARTIFACT_LIST_DEFAULT_LIMIT,
    ARTIFACT_READ_DEFAULT_LIMIT,
    JOB_LOG_PAGING_DEFAULT_LIMIT,
    JobArtifactDownloadRequest,
    JobArtifactsRequest,
    JobDiagnoseRequest,
    JobListRequest,
    JobLogsRequest,
    JobPreviewRequest,
    JobStartRequest,
    JobStatusRequest,
    JobStopRequest,
    JobTestRequest,
    JobWaitRequest,
    PreservedOverrides,
    PrivateJobPreviewRequest,
    PrivateJobStartRequest,
    QueueJobTestRequest,
    SessionCloseRequest,
    SessionCreateRequest,
    SessionReadRequest,
    SessionResizeRequest,
    SessionWriteRequest,
    SessionsRequest,
    SharedJobPreviewRequest,
    SharedJobStartRequest,
    SlurmAccountingRequest,
    SlurmDiagnoseRequest,
    SlurmDiscoverPartitionsRequest,
    SlurmJobsRequest,
    SlurmNodesRequest,
    SlurmOwnAssociationsRequest,
    SlurmPartitionsRequest,
    SlurmRequest,
    StatusRequest,
    TargetDraftRequest,
    TargetsRequest,
    TestOverrides,
    Workspace,
)

DRAFT_ID = "draft-" + "a" * 24

VALID_PAYLOADS: list[tuple[type[BaseModel], dict[str, object]]] = [
    (TargetsRequest, {}),
    (StatusRequest, {"target": "rosi"}),
    (
        ExecRequest,
        {
            "target": "rosi",
            "command": "echo hi",
            "cwd": "/work",
            "timeout": 12,
            "env": {"OMP_NUM_THREADS": "4"},
            "stdin": "input\n",
            "job_id": "J1",
        },
    ),
    (
        JobStartRequest,
        {
            "target": "rosi",
            "kind": "private",
            "queue": "short",
            "environment": "development",
            "walltime": "01:00:00",
            "overrides": {"gpus-per-node": 1},
        },
    ),
    (JobPreviewRequest, {"target": "rosi"}),
    (SlurmRequest, {"target": "rosi", "operation": "partitions"}),
    (
        TargetDraftRequest,
        {
            "source_target": "rosi",
            "partition": "gpu-long",
            "name": "rosi-long",
        },
    ),
    (JobTestRequest, {"target": "rosi", "queue": "short"}),
    (JobDiagnoseRequest, {"job_id": "J7"}),
    (JobListRequest, {}),
    (JobStatusRequest, {"job_id": "J7"}),
    (JobLogsRequest, {"job_id": "J7", "stream": "both"}),
    (JobLogsRequest, {"job_id": "J7", "offset": 0, "limit": 4096}),
    (
        JobArtifactsRequest,
        {
            "job_id": "J7",
            "mount": "workspace",
            "path": "out",
            "recursive": True,
            "cursor": "eyJhZnRlciI6ImEiLCJ2IjoxfQ",
            "limit": 25,
        },
    ),
    (
        JobArtifactDownloadRequest,
        {
            "job_id": "J7",
            "mount": "data_" + "a" * 16,
            "path": "run/output.h5",
            "local_path": "/tmp/output.h5",
        },
    ),
    (JobWaitRequest, {"job_id": "J7"}),
    (JobStopRequest, {"job_id": "J7"}),
    (SessionCreateRequest, {"target": "rosi"}),
    (SessionWriteRequest, {"session_id": "s1", "data": "ls\n"}),
    (SessionReadRequest, {"session_id": "s1", "clean": True}),
    (SessionResizeRequest, {"session_id": "s1", "columns": 80, "rows": 24}),
    (SessionCloseRequest, {"session_id": "s1"}),
    (SessionsRequest, {}),
    (FileReadRequest, {"target": "rosi", "path": "/tmp/x"}),
    (FileReadBase64Request, {"target": "rosi", "path": "/tmp/x"}),
    (
        FileWriteRequest,
        {"target": "rosi", "path": "/tmp/x", "content": "hello"},
    ),
    (FileListRequest, {"target": "rosi", "path": "/tmp"}),
    (FileStatRequest, {"target": "rosi", "path": "/tmp/x"}),
    (FileMkdirRequest, {"target": "rosi", "path": "/tmp/new"}),
    (FileRemoveRequest, {"target": "rosi", "path": "/tmp/x"}),
    (
        FileRenameRequest,
        {"target": "rosi", "source": "/tmp/a", "destination": "/tmp/b"},
    ),
    (
        FileUploadRequest,
        {"target": "rosi", "local_path": "/tmp/local", "remote_path": "/remote/x"},
    ),
    (
        FileUploadTarRequest,
        {"target": "rosi", "local_path": "/tmp/local", "remote_path": "/remote/x"},
    ),
    (
        FileUploadTreeRequest,
        {"target": "rosi", "local_path": "/tmp/local", "remote_path": "/remote/x"},
    ),
    (
        FileDownloadRequest,
        {
            "target": "rosi",
            "remote_path": "/remote/x",
            "local_path": "/tmp/local",
        },
    ),
    (FileChmodRequest, {"target": "rosi", "path": "/tmp/x", "mode": "755"}),
]

ROOT_VARIANTS: list[type[BaseModel]] = [
    PrivateJobStartRequest,
    SharedJobStartRequest,
    PrivateJobPreviewRequest,
    SharedJobPreviewRequest,
    DraftJobTestRequest,
    QueueJobTestRequest,
    SlurmPartitionsRequest,
    SlurmJobsRequest,
    SlurmAccountingRequest,
    SlurmDiagnoseRequest,
    SlurmDiscoverPartitionsRequest,
    SlurmOwnAssociationsRequest,
    SlurmNodesRequest,
]


class _BulkIssueModel(ClosedRequest):
    items: list[int]


class _TextModel(ParsedTextRequest):
    count: int


class _ForwardModel(ForwardResponse):
    value: int = 0


def _is_str_key_dict(value: object) -> TypeGuard[dict[str, object]]:
    return isinstance(value, dict)


def _is_object_list(value: object) -> TypeGuard[list[object]]:
    return isinstance(value, list)


def _object_mapping(value: object) -> dict[str, object]:
    assert _is_str_key_dict(value)
    return value


def _schema(model: type[BaseModel]) -> dict[str, object]:
    raw: object = model.model_json_schema()
    return _object_mapping(raw)


def _keys(value: object) -> set[str]:
    return set(_object_mapping(value).keys())


def _string_set(value: object) -> set[str]:
    assert _is_object_list(value)
    result: set[str] = set()
    for item in value:
        assert isinstance(item, str)
        result.add(item)
    return result


def _invalid(
    model: type[BaseModel], payload: object
) -> ValidationError:
    with pytest.raises(ValidationError) as excinfo:
        model.model_validate(payload)
    return excinfo.value


def test_every_tool_has_a_valid_representative_payload() -> None:
    assert len(VALID_PAYLOADS) == 36
    covered = {model.__name__ for model, _ in VALID_PAYLOADS}
    expected = {
        "TargetsRequest",
        "StatusRequest",
        "ExecRequest",
        "JobStartRequest",
        "JobPreviewRequest",
        "SlurmRequest",
        "TargetDraftRequest",
        "JobTestRequest",
        "JobDiagnoseRequest",
        "JobListRequest",
        "JobStatusRequest",
        "JobLogsRequest",
        "JobArtifactsRequest",
        "JobArtifactDownloadRequest",
        "JobWaitRequest",
        "JobStopRequest",
        "SessionCreateRequest",
        "SessionWriteRequest",
        "SessionReadRequest",
        "SessionResizeRequest",
        "SessionCloseRequest",
        "SessionsRequest",
        "FileReadRequest",
        "FileReadBase64Request",
        "FileWriteRequest",
        "FileListRequest",
        "FileStatRequest",
        "FileMkdirRequest",
        "FileRemoveRequest",
        "FileRenameRequest",
        "FileUploadRequest",
        "FileUploadTarRequest",
        "FileUploadTreeRequest",
        "FileDownloadRequest",
        "FileChmodRequest",
    }
    assert covered == expected
    for model, payload in VALID_PAYLOADS:
        parsed = model.model_validate(payload)
        assert isinstance(parsed, BaseModel)


def test_round_trip_and_closed_unknown_field_rejection() -> None:
    for model, payload in VALID_PAYLOADS:
        parsed = model.model_validate(payload)
        dumped: object = parsed.model_dump(exclude_unset=True)
        assert isinstance(dumped, dict)
        reparsed = model.model_validate(dumped)
        assert reparsed == parsed

        unknown = dict(payload)
        unknown["__unexpected_field__"] = 1
        _invalid(model, unknown)


def test_missing_required_and_wrong_scalar_types() -> None:
    _invalid(StatusRequest, {})
    _invalid(ExecRequest, {"target": "rosi"})
    _invalid(FileRenameRequest, {"target": "rosi", "source": "/a"})
    _invalid(StatusRequest, {"target": 123})
    _invalid(JobLogsRequest, {"job_id": "J7", "stream": 1})
    _invalid(FileWriteRequest, {"target": "rosi", "path": "/x", "content": 1})
    _invalid(FileUploadRequest, {
        "target": "rosi",
        "local_path": "/tmp/x",
        "remote_path": "/remote/x",
        "append": 1,
    })
    _invalid(FileChmodRequest, {
        "target": "rosi",
        "path": "/tmp/x",
        "mode": 999,
    })
    _invalid(SessionReadRequest, {"session_id": "s1", "clean": 1})
    _invalid(SessionReadRequest, {"session_id": "s1", "clean": "true"})
    _invalid(SessionReadRequest, {"session_id": "s1", "clean": None})


def test_bool_and_numeric_string_never_satisfy_json_numeric_fields() -> None:
    _invalid(SessionCreateRequest, {"target": "rosi", "columns": True})
    _invalid(FileUploadTreeRequest, {
        "target": "rosi",
        "local_path": "/tmp/local",
        "remote_path": "/remote/x",
        "max_files": True,
    })
    _invalid(ExecRequest, {
        "target": "rosi",
        "command": "true",
        "timeout": "60",
    })
    _invalid(JobWaitRequest, {"job_id": "J7", "timeout": "30"})
    _invalid(SessionCreateRequest, {"target": "rosi", "columns": "160"})
    _invalid(FileUploadTreeRequest, {
        "target": "rosi",
        "local_path": "/tmp/local",
        "remote_path": "/remote/x",
        "max_files": "0",
    })
    _invalid(TargetDraftRequest, {
        "source_target": "rosi",
        "partition": "gpu",
        "name": "n",
        "overrides": {"nodes": True},
    })
    _invalid(TargetDraftRequest, {
        "source_target": "rosi",
        "partition": "gpu",
        "name": "n",
        "overrides": {"gpus-per-node": "2"},
    })
    _invalid(JobTestRequest, {
        "target": "rosi",
        "queue": "short",
        "overrides": {"cpus-per-node": True},
    })
    _invalid(JobTestRequest, {
        "target": "rosi",
        "queue": "short",
        "overrides": {"nodes": "2"},
    })


def test_resource_ranges_and_finite_timeouts() -> None:
    # The MCP exec handler forwarded any finite number; zero and negative
    # values remain the gateway's decision.
    assert ExecRequest.model_validate({
        "target": "rosi",
        "command": "true",
        "timeout": 0,
    }).timeout == 0.0
    assert ExecRequest.model_validate({
        "target": "rosi",
        "command": "true",
        "timeout": -1,
    }).timeout == -1.0
    assert ExecRequest.model_validate({
        "target": "rosi",
        "command": "true",
        "timeout": 100000,
    }).timeout == 100000.0
    exec_schema = _schema(ExecRequest)
    properties = _object_mapping(exec_schema.get("properties"))
    timeout_schema = _object_mapping(properties.get("timeout"))
    description = timeout_schema.get("description")
    assert isinstance(description, str)
    normalized = " ".join(description.lower().split())
    from compute_mcp.config import ServerConfig

    default_timeout = f"{ServerConfig().exec_timeout:g}"
    for anchor in (
        "server.exec_timeout",
        default_timeout,
        "finite",
        "http 502",
    ):
        assert anchor in normalized, anchor
    _invalid(ExecRequest, {
        "target": "rosi",
        "command": "true",
        "timeout": math.inf,
    })
    _invalid(ExecRequest, {
        "target": "rosi",
        "command": "true",
        "timeout": math.nan,
    })
    _invalid(JobWaitRequest, {"job_id": "J7", "timeout": -1})
    _invalid(JobWaitRequest, {"job_id": "J7", "timeout": 86400.1})
    _invalid(JobWaitRequest, {"job_id": "J7", "timeout": math.nan})
    _invalid(SessionReadRequest, {"session_id": "s1", "wait": -0.1})
    _invalid(SessionReadRequest, {"session_id": "s1", "max_bytes": -1})
    _invalid(SessionCreateRequest, {"target": "rosi", "columns": 0})
    _invalid(SessionCreateRequest, {"target": "rosi", "rows": 1001})
    _invalid(SessionResizeRequest, {
        "session_id": "s1",
        "columns": -1,
        "rows": 24,
    })
    _invalid(FileUploadTreeRequest, {
        "target": "rosi",
        "local_path": "/tmp/local",
        "remote_path": "/remote/x",
        "max_files": -1,
    })
    _invalid(TargetDraftRequest, {
        "source_target": "rosi",
        "partition": "gpu",
        "name": "n",
        "overrides": {"nodes": 0},
    })
    _invalid(TargetDraftRequest, {
        "source_target": "rosi",
        "partition": "gpu",
        "name": "n",
        "overrides": {"cpus-per-node": -1},
    })
    _invalid(TargetDraftRequest, {
        "source_target": "rosi",
        "partition": "gpu",
        "name": "n",
        "overrides": {"gpus-per-node": -1},
    })
    _invalid(TargetDraftRequest, {
        "source_target": "rosi",
        "partition": "gpu",
        "name": "n",
        "overrides": {"nodes": None},
    })
    _invalid(JobTestRequest, {
        "target": "rosi",
        "queue": "short",
        "overrides": {"mem-per-node": "1.5M"},
    })
    _invalid(JobTestRequest, {
        "target": "rosi",
        "queue": "short",
        "overrides": {"mem-per-node": "512K"},
    })
    # Boundary values and exact SLURM duration/memory forms remain accepted.
    assert JobWaitRequest.model_validate({"job_id": "J7", "timeout": 0}).timeout == 0
    assert JobWaitRequest.model_validate({
        "job_id": "J7",
        "timeout": 86400,
    }).timeout == 86400.0
    draft = TargetDraftRequest.model_validate({
        "source_target": "rosi",
        "partition": "gpu",
        "name": "n",
        "overrides": {"gpus-per-node": 0, "mem-per-node": "378000M"},
    })
    assert draft.overrides is not None
    assert draft.overrides.mem_per_node == "378000M"
    test_req = JobTestRequest.model_validate({
        "target": "rosi",
        "queue": "short",
        "walltime": "01:00:00",
        "overrides": {"mem-per-node": "1024K"},
    })
    assert isinstance(test_req.root, QueueJobTestRequest)


def test_targets_request_detail_selector() -> None:
    assert TargetsRequest.model_validate({}).detail == "full"
    assert (
        TargetsRequest.model_validate({"detail": "full"}).detail == "full"
    )
    assert (
        TargetsRequest.model_validate({"detail": "minimal"}).detail
        == "minimal"
    )
    _invalid(TargetsRequest, {"detail": "bogus"})
    _invalid(TargetsRequest, {"detail": 1})
    _invalid(TargetsRequest, {"detail": None})
    _invalid(TargetsRequest, {"detail": "minimal", "extra": 1})


def test_invalid_enum_literals_and_identifiers() -> None:
    _invalid(JobStartRequest, {
        "target": "rosi",
        "root_mode": "invalid",
        "overrides": None,
    })
    _invalid(JobStartRequest, {
        "target": "rosi",
        "kind": "shared",
        "environment": "bad*name",
    })
    _invalid(JobLogsRequest, {"job_id": "J7", "stream": "stdoutt"})
    _invalid(FileWriteRequest, {
        "target": "rosi",
        "path": "/x",
        "content": "c",
        "encoding": "latin-1",
    })
    _invalid(SlurmRequest, {"target": "rosi", "operation": "bogus"})
    _invalid(StatusRequest, {"target": "bad/name"})
    _invalid(JobStatusRequest, {"job_id": "../J7"})
    _invalid(SessionWriteRequest, {"session_id": "bad/name", "data": "x"})
    _invalid(TargetDraftRequest, {
        "source_target": "bad/name",
        "partition": "gpu",
        "name": "n",
    })
    _invalid(JobTestRequest, {
        "target": "rosi",
        "queue": "short",
        "walltime": "00:30:15",
    })
    _invalid(JobTestRequest, {
        "target": "rosi",
        "draft_id": "not-a-draft",
        "revision": 1,
    })
    _invalid(JobTestRequest, {
        "target": "rosi",
        "draft_id": DRAFT_ID,
        "revision": 0,
    })
    _invalid(JobTestRequest, {
        "target": "rosi",
        "draft_id": DRAFT_ID,
        "revision": True,
    })


def test_job_start_and_preview_private_shared_and_run_modes() -> None:
    private = JobStartRequest.model_validate({"target": "rosi"})
    assert isinstance(private.root, PrivateJobStartRequest)
    assert private.root.kind == "private"
    assert private.kind == "private"
    assert private.target == "rosi"
    assert private.queue is None
    assert private.model_dump(exclude_unset=True) == {"target": "rosi"}

    preview = JobPreviewRequest.model_validate({"target": "rosi"})
    assert isinstance(preview.root, PrivateJobPreviewRequest)
    assert preview.kind == "private"
    assert preview.target == "rosi"
    assert preview.model_dump(exclude_unset=True) == {"target": "rosi"}

    headless = JobStartRequest.model_validate({
        "target": "rosi",
        "kind": "private",
        "run_mode": "headless",
        "command": ["bash", "-c", "true"],
        "env": {"A": "B"},
        "cwd": "/work",
    })
    assert isinstance(headless.root, PrivateJobStartRequest)
    assert headless.root.command == ["bash", "-c", "true"]

    workspace = JobPreviewRequest.model_validate({
        "target": "rosi",
        "workspace": {"scope": "private", "mode": "rw"},
    })
    assert isinstance(workspace.root, PrivateJobPreviewRequest)
    assert workspace.root.workspace == Workspace(scope="private", mode="rw")
    assert workspace.workspace == Workspace(scope="private", mode="rw")

    _invalid(JobStartRequest, {
        "target": "rosi",
        "kind": "private",
        "run_mode": "headless",
    })
    _invalid(JobStartRequest, {
        "target": "rosi",
        "kind": "private",
        "run_mode": "headless",
        "command": [],
    })
    _invalid(JobStartRequest, {
        "target": "rosi",
        "kind": "private",
        "command": "true",
    })
    _invalid(JobStartRequest, {
        "target": "rosi",
        "kind": "private",
        "env": {},
    })
    _invalid(JobStartRequest, {
        "target": "rosi",
        "kind": "private",
        "workspace": {"scope": "private"},
    })

    shared = JobStartRequest.model_validate({
        "target": "rosi",
        "kind": "shared",
        "clean_home": None,
        "request_id": None,
    })
    assert isinstance(shared.root, SharedJobStartRequest)
    assert shared.model_dump(exclude_unset=True) == {
        "kind": "shared",
        "target": "rosi",
        "clean_home": None,
        "request_id": None,
    }
    shared_preview = JobPreviewRequest.model_validate({
        "target": "rosi",
        "kind": "shared",
        "clean_home": None,
    })
    assert isinstance(shared_preview.root, SharedJobPreviewRequest)

    for payload in (
        {"target": "rosi", "kind": "shared", "queue": None},
        {"target": "rosi", "kind": "shared", "queue": "short"},
        {"target": "rosi", "kind": "shared", "walltime": None},
        {"target": "rosi", "kind": "shared", "root_mode": None},
        {"target": "rosi", "kind": "shared", "run_mode": None},
        {"target": "rosi", "kind": "shared", "command": None},
        {"target": "rosi", "kind": "shared", "env": None},
        {"target": "rosi", "kind": "shared", "cwd": None},
        {"target": "rosi", "kind": "shared", "workspace": None},
        {"target": "rosi", "kind": "shared", "clean_home": "bench"},
        {"target": "rosi", "kind": "shared", "request_id": "r1"},
    ):
        _invalid(JobStartRequest, payload)

    for payload in (
        {"target": "rosi", "kind": "shared", "queue": None},
        {"target": "rosi", "kind": "shared", "walltime": None},
        {"target": "rosi", "kind": "shared", "root_mode": None},
        {"target": "rosi", "kind": "shared", "clean_home": "bench"},
        {"target": "rosi", "kind": "shared", "run_mode": None},
    ):
        _invalid(JobPreviewRequest, payload)

    shared_preview_queue = _invalid(
        JobPreviewRequest,
        {"target": "rosi", "kind": "shared", "queue": "short"},
    )
    assert shared_preview_queue.errors()


def test_private_explicit_nulls_are_preserved_while_omissions_are_not() -> None:
    parsed = JobPreviewRequest.model_validate({
        "target": "rosi-short",
        "kind": "private",
        "queue": None,
        "environment": None,
        "walltime": None,
        "root_mode": None,
        "clean_home": None,
    })
    assert parsed.model_dump(exclude_unset=True) == {
        "kind": "private",
        "target": "rosi-short",
        "queue": None,
        "environment": None,
        "walltime": None,
        "root_mode": None,
        "clean_home": None,
    }
    omitted = JobPreviewRequest.model_validate({"target": "rosi-short"})
    assert omitted.model_dump(exclude_unset=True) == {"target": "rosi-short"}

    for overrides, expected in (
        (None, {"set": None}),
        ({"nodes": None}, {"set": {"nodes": None}}),
        ({"nodes": False}, {"set": {"nodes": False}}),
        ({"nodes": 0}, {"set": {"nodes": 0}}),
        ({"nodes": 1.5}, {"set": {"nodes": 1.5}}),
        ({"nodes": [1]}, {"set": {"nodes": [1]}}),
        ({"mem-per-node": {"value": 1}}, {"set": {"mem-per-node": {"value": 1}}}),
    ):
        req = JobStartRequest.model_validate({
            "target": "rosi",
            "kind": "private",
            "overrides": overrides,
        })
        assert isinstance(req.root, PrivateJobStartRequest)
        dumped = req.model_dump(exclude_unset=True)
        assert dumped == {
            "kind": "private",
            "target": "rosi",
            "overrides": expected["set"],
        }
        reparsed = JobStartRequest.model_validate(dumped)
        assert reparsed == req

    _invalid(JobStartRequest, {
        "target": "rosi",
        "kind": "private",
        "overrides": {"walltime": "00:30:00"},
    })
    _invalid(JobStartRequest, {
        "target": "rosi",
        "kind": "private",
        "overrides": {"container": "evil"},
    })
    assert PreservedOverrides.model_validate({"gpus-per-node": 2}).gpus_per_node == 2


def test_job_test_selector_presence_and_draft_queue_union() -> None:
    draft = JobTestRequest.model_validate({
        "target": "rosi",
        "draft_id": DRAFT_ID,
        "revision": 1,
    })
    assert isinstance(draft.root, DraftJobTestRequest)
    assert draft.target == "rosi"
    assert draft.draft_id == DRAFT_ID
    assert draft.queue is None
    assert draft.model_dump(exclude_unset=True) == {
        "target": "rosi",
        "draft_id": DRAFT_ID,
        "revision": 1,
    }

    queue = JobTestRequest.model_validate({
        "target": "rosi",
        "queue": "short",
        "environment": None,
        "walltime": None,
        "overrides": None,
    })
    assert isinstance(queue.root, QueueJobTestRequest)
    assert queue.queue == "short"
    assert queue.draft_id is None
    assert queue.model_dump(exclude_unset=True) == {
        "target": "rosi",
        "queue": "short",
        "environment": None,
        "walltime": None,
        "overrides": None,
    }

    placed = JobTestRequest.model_validate({
        "target": "rosi",
        "queue": "short",
        "overrides": {
            "constraint": "gpu&v100",
            "exclude": "gv[003-004]",
            "nodelist": "gv001",
        },
    })
    assert isinstance(placed.root, QueueJobTestRequest)
    assert placed.overrides is not None
    assert placed.overrides.constraint == "gpu&v100"
    assert placed.overrides.exclude == "gv[003-004]"
    assert placed.overrides.nodelist == "gv001"
    for key in ("constraint", "exclude", "nodelist"):
        _invalid(TestOverrides, {key: None})
        _invalid(TestOverrides, {key: 1})
        _invalid(TestOverrides, {key: "bad;value" if key != "exclude" else "none"})
    _invalid(DraftOverrides, {"constraint": "gpu"})
    _invalid(DraftOverrides, {"exclude": "gv001"})
    _invalid(DraftOverrides, {"nodelist": "gv001"})

    for payload in (
        {"target": "rosi"},
        {"target": "rosi", "draft_id": DRAFT_ID},
        {"target": "rosi", "revision": 1},
        {"target": "rosi", "queue": None},
        {"target": "rosi", "environment": None},
        {"target": "rosi", "draft_id": DRAFT_ID, "revision": 1, "queue": "short"},
        {"target": "rosi", "draft_id": DRAFT_ID, "revision": 1, "queue": None},
        {"target": "rosi", "draft_id": DRAFT_ID, "revision": 1, "environment": None},
        {"target": "rosi", "draft_id": DRAFT_ID, "revision": 1, "walltime": None},
        {"target": "rosi", "draft_id": DRAFT_ID, "revision": 1, "overrides": None},
        {"target": "rosi", "draft_id": DRAFT_ID, "revision": 1, "unknown": True},
    ):
        _invalid(JobTestRequest, payload)


def test_slurm_operation_discriminated_union() -> None:
    payloads = (
        {"target": "rosi", "operation": "jobs", "queue": "short"},
        {"target": "rosi", "operation": "accounting", "job_id": "J7"},
        {"target": "rosi", "operation": "diagnose", "job_id": "J7"},
        {"target": "rosi", "operation": "discover_partitions", "partition": "gpu"},
        {"target": "rosi", "operation": "own_associations", "partition": "gpu"},
        {"target": "rosi", "operation": "nodes", "queue": "short"},
    )
    for payload in payloads:
        parsed = SlurmRequest.model_validate(payload)
        assert parsed.model_dump(exclude_unset=True) == payload

    # Explicit null filters are accepted as omission, matching the handler.
    null_filter = SlurmRequest.model_validate({
        "target": "rosi",
        "operation": "partitions",
        "partition": None,
        "job_id": None,
        "queue": "short",
    })
    assert isinstance(null_filter.root, SlurmPartitionsRequest)
    assert null_filter.root.queue == "short"
    assert null_filter.operation == "partitions"
    assert null_filter.queue == "short"
    assert null_filter.partition is None
    assert null_filter.job_id is None

    for payload in (
        {"target": "rosi", "operation": "partitions", "partition": "gpu"},
        {"target": "rosi", "operation": "partitions", "job_id": "J7"},
        {"target": "rosi", "operation": "jobs", "partition": "gpu"},
        {"target": "rosi", "operation": "accounting", "queue": "short"},
        {"target": "rosi", "operation": "accounting", "partition": "gpu"},
        {"target": "rosi", "operation": "accounting"},
        {"target": "rosi", "operation": "diagnose", "queue": "short"},
        {"target": "rosi", "operation": "discover_partitions", "queue": "short"},
        {"target": "rosi", "operation": "own_associations", "job_id": "J7"},
        {"target": "rosi", "operation": "nodes", "queue": "short", "partition": "gpu"},
        {"target": "rosi", "operation": "nodes", "queue": "short", "job_id": "J7"},
        {"target": "rosi", "operation": "nodes"},
        {"target": "rosi", "operation": "nodes", "queue": None},
        {"target": "rosi", "operation": "partitions", "raw": True},
    ):
        _invalid(SlurmRequest, payload)


def test_target_draft_association_previous_and_overrides() -> None:
    valid = TargetDraftRequest.model_validate({
        "source_target": "rosi",
        "partition": "gpu-long",
        "name": "rosi-long",
        "environment": "development",
        "walltime": "04:00:00",
        "overrides": {"nodes": 2, "gpus-per-node": 0, "mode": "full"},
        "association": {"account": "proj", "qos": "normal"},
        "previous": {"draft_id": DRAFT_ID, "revision": 1},
    })
    assert isinstance(valid.association, AssociationSelector)
    assert valid.association.account == "proj"
    assert valid.previous is not None
    assert valid.model_dump(exclude_unset=True)["association"] == {
        "account": "proj",
        "qos": "normal",
    }

    site = TargetDraftRequest.model_validate({
        "source_target": "rosi",
        "partition": "gpu",
        "name": "n",
        "association": {"use-site-account": True, "use-site-qos": True},
        "previous": DRAFT_ID,
    })
    assert site.association is not None
    assert site.association.use_site_account is True
    assert site.previous == DRAFT_ID

    for association in (
        {"account": "proj"},
        {"qos": "normal"},
        {"account": "proj", "use-site-account": True, "qos": "normal"},
        {"account": "proj", "qos": "normal", "use-site-qos": True},
        {"account": None, "qos": "normal"},
        {"account": "proj", "qos": "normal", "use-site-account": False},
        {"account": "proj", "qos": "normal", "use-site-qos": 1},
        {"account": "proj", "qos": "normal", "unknown": True},
    ):
        _invalid(TargetDraftRequest, {
            "source_target": "rosi",
            "partition": "gpu",
            "name": "n",
            "association": association,
        })

    for previous in (
        "",
        {"draft_id": ""},
        {"draft_id": DRAFT_ID, "revision": 0},
        {"draft_id": DRAFT_ID, "revision": True},
        {"draft_id": DRAFT_ID, "extra": 1},
    ):
        _invalid(TargetDraftRequest, {
            "source_target": "rosi",
            "partition": "gpu",
            "name": "n",
            "previous": previous,
        })


def test_artifact_request_boundaries() -> None:
    _invalid(JobArtifactsRequest, {"job_id": "J7", "mount": "raw-path"})
    _invalid(
        JobArtifactsRequest,
        {"job_id": "J7", "mount": "data_" + "a" * 15},
    )
    _invalid(
        JobArtifactsRequest,
        {"job_id": "J7", "mount": "workspace", "path": "/abs"},
    )
    _invalid(
        JobArtifactsRequest,
        {"job_id": "J7", "mount": "workspace", "path": "a/../b"},
    )
    _invalid(
        JobArtifactsRequest,
        {"job_id": "J7", "mount": "workspace", "path": "a//b"},
    )
    _invalid(
        JobArtifactsRequest,
        {"job_id": "J7", "mount": "workspace", "path": "a\\b"},
    )
    _invalid(
        JobArtifactsRequest,
        {"job_id": "J7", "mount": "workspace", "path": "a\x00b"},
    )
    _invalid(
        JobArtifactsRequest,
        {"job_id": "J7", "mount": "workspace", "path": "a\u200bb"},
    )
    _invalid(
        JobArtifactsRequest,
        {"job_id": "J7", "mount": "workspace", "path": "\udc80"},
    )
    _invalid(
        JobArtifactsRequest,
        {"job_id": "J7", "mount": "workspace", "path": "a" * 1025},
    )
    _invalid(
        JobArtifactsRequest,
        {"job_id": "J7", "mount": "workspace", "cursor": "x" * 4097},
    )
    _invalid(
        JobArtifactsRequest,
        {"job_id": "J7", "mount": "workspace", "cursor": "bad="},
    )
    _invalid(
        JobArtifactsRequest,
        {"job_id": "J7", "mount": "workspace", "limit": 101},
    )
    _invalid(
        JobArtifactsRequest,
        {"job_id": "J7", "mount": "workspace", "limit": 0},
    )
    _invalid(
        JobArtifactsRequest,
        {"job_id": "J7", "mount": "workspace", "recursive": "true"},
    )
    _invalid(
        JobArtifactDownloadRequest,
        {
            "job_id": "J7",
            "mount": "workspace",
            "path": "",
            "local_path": "/tmp/x",
        },
    )
    _invalid(
        JobLogsRequest,
        {"job_id": "J7", "limit": 64},
    )
    _invalid(
        JobLogsRequest,
        {"job_id": "J7", "offset": -1},
    )
    _invalid(
        JobLogsRequest,
        {"job_id": "J7", "offset": 0, "limit": 3},
    )
    _invalid(
        JobLogsRequest,
        {"job_id": "J7", "offset": 0, "limit": 32769},
    )
    _invalid(
        JobLogsRequest,
        {"job_id": "J7", "offset": True},
    )
    valid = JobLogsRequest.model_validate(
        {"job_id": "J7", "offset": 0, "limit": 4}
    )
    assert valid.limit == 4


def test_session_create_cwd_is_bounded_by_utf8_bytes() -> None:
    from compute_mcp.config import SESSION_CWD_MAX_BYTES

    assert SESSION_CWD_MAX_BYTES == 4096
    valid = "/" + "a" * (SESSION_CWD_MAX_BYTES - 1)
    parsed = SessionCreateRequest.model_validate({"target": "rosi", "cwd": valid})
    assert parsed.cwd == valid
    error = _invalid(
        SessionCreateRequest,
        {"target": "rosi", "cwd": "/" + "a" * SESSION_CWD_MAX_BYTES},
    )
    assert "at most 4096 UTF-8 bytes" in str(error)
    _invalid(
        SessionCreateRequest,
        {"target": "rosi", "cwd": "é" * (SESSION_CWD_MAX_BYTES // 2 + 1)},
    )


def test_defaults_and_explicit_field_values_match_handler_contract() -> None:
    exec_req = ExecRequest.model_validate({"target": "rosi", "command": "true"})
    assert exec_req.cwd is None
    assert exec_req.timeout is None
    assert exec_req.env is None
    assert exec_req.stdin is None
    assert exec_req.job_id is None

    logs = JobLogsRequest.model_validate({"job_id": "J7"})
    assert logs.stream == "both"
    assert logs.offset is None
    assert logs.limit is None
    paged_logs = JobLogsRequest.model_validate({"job_id": "J7", "offset": 0})
    assert paged_logs.limit is None
    paged_limit = JobLogsRequest.model_validate(
        {"job_id": "J7", "offset": 0, "limit": JOB_LOG_PAGING_DEFAULT_LIMIT}
    )
    assert paged_limit.limit == JOB_LOG_PAGING_DEFAULT_LIMIT
    artifacts = JobArtifactsRequest.model_validate(
        {"job_id": "J7", "mount": "workspace"}
    )
    assert artifacts.path == ""
    assert artifacts.recursive is False
    assert artifacts.cursor is None
    assert artifacts.limit == ARTIFACT_LIST_DEFAULT_LIMIT
    download = JobArtifactDownloadRequest.model_validate(
        {
            "job_id": "J7",
            "mount": "workspace",
            "path": "a.txt",
            "local_path": "/tmp/a.txt",
        }
    )
    assert download.path == "a.txt"
    assert ARTIFACT_READ_DEFAULT_LIMIT == 65536
    assert ARTIFACT_CURSOR_MAX_CHARS == 4096
    wait = JobWaitRequest.model_validate({"job_id": "J7"})
    assert wait.timeout == 30.0
    session = SessionCreateRequest.model_validate({"target": "rosi"})
    assert session.columns == 160
    assert session.rows == 50
    read = SessionReadRequest.model_validate({"session_id": "s1"})
    assert read.max_bytes == 0
    assert read.wait == 0.0
    assert read.clean is False
    assert SessionReadRequest.model_validate({
        "session_id": "s1",
        "clean": True,
    }).clean is True
    write = FileWriteRequest.model_validate({
        "target": "rosi",
        "path": "/x",
        "content": "c",
    })
    assert write.encoding == "utf-8"
    upload = FileUploadRequest.model_validate({
        "target": "rosi",
        "local_path": "/tmp/x",
        "remote_path": "/remote/x",
    })
    assert upload.append is False
    assert upload.parents is False
    assert upload.recursive is False
    tar = FileUploadTarRequest.model_validate({
        "target": "rosi",
        "local_path": "/tmp/x",
        "remote_path": "/remote/x",
    })
    assert tar.parents is True
    tree = FileUploadTreeRequest.model_validate({
        "target": "rosi",
        "local_path": "/tmp/x",
        "remote_path": "/remote/x",
    })
    assert tree.overwrite is True
    assert tree.skip_existing is False
    assert tree.parents is True
    assert tree.max_files == 0
    assert tree.include is None
    assert tree.exclude is None
    download = FileDownloadRequest.model_validate({
        "target": "rosi",
        "remote_path": "/remote/x",
        "local_path": "/tmp/x",
    })
    assert download.recursive is False


def test_wire_field_names_and_closed_json_schemas() -> None:
    overrides_schema = _schema(PreservedOverrides)
    assert _keys(overrides_schema.get("properties")) == {
        "nodes",
        "gpus-per-node",
        "cpus-per-node",
        "mem-per-node",
        "mode",
        "constraint",
        "exclude",
        "nodelist",
    }
    assert overrides_schema.get("additionalProperties") is False

    association_schema = _schema(AssociationSelector)
    assert _keys(association_schema.get("properties")) == {
        "account",
        "qos",
        "use-site-account",
        "use-site-qos",
    }
    assert association_schema.get("additionalProperties") is False

    write_schema = _schema(FileWriteRequest)
    assert _keys(write_schema.get("properties")) == {
        "target",
        "path",
        "content",
        "encoding",
        "job_id",
    }
    assert _string_set(write_schema.get("required")) == {
        "target",
        "path",
        "content",
    }
    assert write_schema.get("additionalProperties") is False

    workspace_schema = _schema(Workspace)
    assert _string_set(workspace_schema.get("required")) == {"scope", "mode"}
    assert workspace_schema.get("additionalProperties") is False

    targets_schema = _schema(TargetsRequest)
    targets_properties = _object_mapping(targets_schema.get("properties"))
    assert set(targets_properties.keys()) == {"detail"}
    targets_detail = _object_mapping(targets_properties["detail"])
    assert targets_detail.get("enum") == ["minimal", "full"]
    assert targets_detail.get("default") == "full"
    assert targets_schema.get("additionalProperties") is False
    assert targets_schema.get("required", []) == []

    slurm_schema = _schema(SlurmRequest)
    assert _string_set(slurm_schema.get("required")) == {
        "target",
        "operation",
    }
    slurm_properties = _object_mapping(slurm_schema.get("properties"))
    assert set(slurm_properties.keys()) == {
        "target",
        "operation",
        "queue",
        "environment",
        "cursor",
        "job_id",
        "partition",
    }
    operation = _object_mapping(slurm_properties.get("operation"))
    assert operation.get("enum") == [
        "partitions",
        "jobs",
        "accounting",
        "diagnose",
        "discover_partitions",
        "own_associations",
        "nodes",
    ]

    start_schema = _schema(JobStartRequest)
    start_properties = _object_mapping(start_schema.get("properties"))
    kind = _object_mapping(start_properties.get("kind"))
    assert kind.get("default") == "private"
    assert kind.get("enum") == ["private", "shared"]
    assert _string_set(start_schema.get("required")) == {"target"}

    for model, _ in VALID_PAYLOADS:
        schema = _schema(model)
        assert isinstance(schema, dict)
        assert schema.get("additionalProperties") is False
        assert isinstance(schema.get("properties"), dict)

    for variant in ROOT_VARIANTS:
        variant_schema = _schema(variant)
        assert variant_schema.get("additionalProperties") is False
        assert isinstance(variant_schema.get("properties"), dict)


def test_error_mapping_dotted_locs_type_codes_and_secret_redaction() -> None:
    secret = "s3cr3t-token-xxx"

    with pytest.raises(BoundaryError) as excinfo:
        parse_closed(
            ExecRequest,
            {"target": "rosi", "command": "true", "timeout": secret},
            "mcp.exec",
        )
    error = excinfo.value
    assert error.boundary == "mcp.exec"
    assert error.issues
    assert error.issues[0]["loc"] == "timeout"
    assert error.issues[0]["type"]
    assert secret not in error.issues[0]["msg"]
    assert all(secret not in issue["msg"] for issue in error.issues)
    assert secret not in str(error)

    with pytest.raises(BoundaryError) as excinfo:
        parse_closed(
            TargetDraftRequest,
            {
                "source_target": "rosi",
                "partition": "gpu",
                "name": "n",
                "overrides": {"nodes": 0},
            },
            "gateway.drafts",
        )
    issues = excinfo.value.issues
    assert any(issue["loc"] == "overrides.nodes" for issue in issues)
    assert any(issue["type"] == "greater_than" for issue in issues)

    with pytest.raises(BoundaryError) as excinfo:
        parse_closed(
            SlurmRequest,
            {"target": "rosi", "operation": secret},
            "mcp.slurm",
        )
    assert excinfo.value.issues
    assert all(secret not in issue["msg"] for issue in excinfo.value.issues)

    with pytest.raises(BoundaryError) as excinfo:
        parse_closed(
            JobStartRequest,
            {"target": "rosi", "kind": secret},
            "mcp.job_start",
        )
    assert excinfo.value.issues
    assert all(secret not in issue["msg"] for issue in excinfo.value.issues)

    with pytest.raises(BoundaryError) as excinfo:
        parse_closed(
            FileWriteRequest,
            {
                "target": "rosi",
                "path": "/x",
                "content": "c",
                "encoding": secret,
            },
            "mcp.file_write",
        )
    assert excinfo.value.issues
    assert all(secret not in issue["msg"] for issue in excinfo.value.issues)

    direct = to_issue(
        secret,
        loc="field",
        type_="value_error",
        msg=f"Value error, bad {secret}",
    )
    assert secret not in direct["msg"]

    missing = _invalid(StatusRequest, {"unexpected": secret})
    missing_issues = field_issues(missing)
    assert any(issue["type"] == "extra_forbidden" for issue in missing_issues)
    assert any(issue["type"] == "missing" for issue in missing_issues)
    assert all(secret not in issue["msg"] for issue in missing_issues)


def test_field_issues_caps_count_and_stringifies_numeric_locations() -> None:
    payload: dict[str, object] = {
        "items": [str(index) for index in range(MAX_ISSUES + 5)]
    }
    exc = _invalid(_BulkIssueModel, payload)
    issues = field_issues(exc)
    assert len(issues) == MAX_ISSUES
    assert issues[0]["loc"] == "items.0"
    assert issues[1]["loc"] == "items.1"
    assert all("." in issue["loc"] for issue in issues)


def test_base_boundary_models_configuration() -> None:
    with pytest.raises(ValidationError):
        StatusRequest.model_validate({"target": "rosi", "extra": 1})
    assert _TextModel.model_validate({"count": "2"}).count == 2
    text = parse_text(_TextModel, {"count": "3"}, "cli.test")
    assert text.count == 3
    with pytest.raises(BoundaryError) as excinfo:
        parse_text(_TextModel, {"count": "bad"}, "cli.test")
    assert excinfo.value.boundary == "cli.test"
    assert excinfo.value.issues[0]["loc"] == "count"

    forwarded = _ForwardModel.model_validate({"value": 2, "future_field": True})
    assert forwarded.value == 2
    assert forwarded.model_dump() == {"value": 2}

    parsed = parse_closed(StatusRequest, {"target": "rosi"}, "mcp.status")
    assert parsed.target == "rosi"
    direct_error = BoundaryError("boundary.x", [{"loc": "a", "type": "t", "msg": "m"}])
    assert direct_error.boundary == "boundary.x"
    assert direct_error.issues == [{"loc": "a", "type": "t", "msg": "m"}]


def test_documented_and_existing_mcp_payloads_remain_valid() -> None:
    # Payloads copied verbatim from repository docs, skills and tests.
    payloads: list[tuple[type[BaseModel], dict[str, object], str]] = [
        (
            JobStartRequest,
            {
                "target": "hal",
                "kind": "private",
                "overrides": {"gpus-per-node": 1},
                "root_mode": "clean",
                "clean_home": "/benchmarks/run-42",
                "request_id": "r1",
            },
            "tests/test_mcp_server.py:261-270",
        ),
        (
            JobStartRequest,
            {
                "target": "rosi",
                "kind": "private",
                "queue": "long",
                "walltime": "01:00:00",
                "overrides": {"gpus-per-node": 2},
                "request_id": "bench-17",
            },
            "tests/test_mcp_server.py:774-784",
        ),
        (
            JobStartRequest,
            {
                "target": "rosi",
                "kind": "shared",
                "clean_home": None,
                "request_id": None,
            },
            "tests/test_mcp_server.py:827-835",
        ),
        (
            JobStartRequest,
            {
                "target": "rosi",
                "kind": "shared",
                "environment": "development",
            },
            "tests/test_mcp_server.py:853-860",
        ),
        (
            JobPreviewRequest,
            {
                "target": "rosi",
                "kind": "private",
                "queue": "long",
                "walltime": "01:00:00",
                "overrides": {"gpus-per-node": 2},
                "root_mode": "clean",
                "clean_home": "bench",
            },
            "tests/test_mcp_server.py:873-884",
        ),
        (
            SlurmRequest,
            {
                "target": "rosi",
                "operation": "partitions",
                "queue": "short",
                "cursor": "c1",
            },
            "tests/test_mcp_server.py:937-940",
        ),
        (
            TargetDraftRequest,
            {
                "source_target": "rosi",
                "partition": "gpu-long",
                "name": "rosi-long",
                "overrides": {"gpus-per-node": 2},
                "walltime": "00:10:00",
                "association": {"account": "proj-a", "qos": "normal"},
                "previous": "draft-" + "b" * 24,
            },
            "tests/test_mcp_server.py:989-1000",
        ),
        (
            JobTestRequest,
            {
                "target": "rosi",
                "draft_id": "draft-" + "a" * 24,
                "revision": 1,
            },
            "tests/test_mcp_server.py:1055-1058",
        ),
        (
            JobTestRequest,
            {
                "target": "rosi",
                "queue": "short",
                "walltime": "00:10:00",
                "overrides": {"gpus-per-node": 1},
            },
            "tests/test_mcp_server.py:1064-1072",
        ),
        (
            JobPreviewRequest,
            {
                "target": "rosi",
                "queue": "long",
                "walltime": "01:00:00",
                "overrides": {"gpus-per-node": 2},
            },
            "docs/slurm-managed-queues.md:1274-1275",
        ),
        (
            JobStartRequest,
            {
                "target": "rosi",
                "kind": "private",
                "queue": "long",
                "walltime": "01:00:00",
                "overrides": {"gpus-per-node": 2},
                "request_id": "bench-42",
            },
            "docs/slurm-managed-queues.md:1276-1278",
        ),
        (
            JobPreviewRequest,
            {
                "target": "rosi",
                "queue": "gpu-v100",
                "environment": "benchmark",
                "data_handles": ["data_aaaaaaaaaaaaaaaa"],
            },
            "skills/computeMCP/SKILL.md: Preview, submit once, then wait",
        ),
        (
            ExecRequest,
            {"target": "hal", "command": "nvidia-smi"},
            "skills/computeMCP/SKILL.md: Short commands",
        ),
        (
            FileUploadRequest,
            {
                "target": "hal",
                "local_path": "/tmp/run.sh",
                "remote_path": "/work/run.sh",
            },
            "skills/computeMCP/SKILL.md: Files and installs",
        ),
        (
            FileWriteRequest,
            {
                "target": "myTargetHost",
                "path": "/work/notes.txt",
                "content": "hello\n",
            },
            "skills/computeMCP/SKILL.md: Files and installs",
        ),
        (
            FileDownloadRequest,
            {
                "target": "myTargetHost",
                "remote_path": "/work/results.dat",
                "local_path": "/tmp/results.dat",
            },
            "skills/computeMCP/SKILL.md: Files and installs",
        ),
        (
            JobPreviewRequest,
            {
                "target": "live",
                "kind": "private",
                "queue": "cpu",
                "environment": "ubuntu",
                "overrides": {"cpus-per-node": 2},
            },
            "tests_live/test_mcp_surface.py:127-137",
        ),
        (
            JobTestRequest,
            {
                "target": "live",
                "queue": "cpu",
                "environment": "ubuntu",
                "walltime": "00:05:00",
                "overrides": {"cpus-per-node": 1},
            },
            "tests_live/test_mcp_surface.py:142-152",
        ),
        (
            SessionCreateRequest,
            {
                "target": "live",
                "job_id": "job-" + "a" * 32,
                "cwd": "/home/ubuntu",
                "columns": 100,
                "rows": 30,
            },
            "tests_live/test_mcp_surface.py:327-334",
        ),
        (
            SessionReadRequest,
            {
                "session_id": "session-1",
                "max_bytes": 8192,
                "wait": 0.5,
                "job_id": "job-" + "a" * 32,
            },
            "tests_live/test_mcp_surface.py:352-361",
        ),
        (
            SessionReadRequest,
            {"session_id": "s1", "clean": True},
            "docs/operations.md",
        ),
    ]
    for model, payload, source in payloads:
        assert isinstance(model.model_validate(payload), BaseModel), source


def _forbidden_io(*_args: object, **_kwargs: object) -> NoReturn:
    raise AssertionError(
        "model validation must not perform filesystem or network I/O"
    )


def test_validation_performs_no_filesystem_or_network_io(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    missing_local = "/tmp/compute-mcp-schema-no-such-file-9f8e7d6c"
    with monkeypatch.context() as guarded:
        guarded.setattr(os, "stat", _forbidden_io)
        guarded.setattr(os, "lstat", _forbidden_io)
        guarded.setattr(os, "open", _forbidden_io)
        guarded.setattr(builtins, "open", _forbidden_io)
        guarded.setattr(Path, "exists", _forbidden_io)
        guarded.setattr(Path, "stat", _forbidden_io)
        guarded.setattr(socket, "socket", _forbidden_io)
        guarded.setattr(socket, "create_connection", _forbidden_io)

        upload = FileUploadRequest.model_validate({
            "target": "unreachable.invalid",
            "local_path": missing_local,
            "remote_path": "/remote/../opaque/path",
            "recursive": True,
        })
        assert upload.local_path == missing_local
        assert upload.remote_path == "/remote/../opaque/path"

        read = FileReadRequest.model_validate({
            "target": "unreachable.invalid",
            "path": "/does/not/exist",
        })
        assert read.path == "/does/not/exist"

        start = JobStartRequest.model_validate({
            "target": "unreachable.invalid",
            "kind": "private",
            "run_mode": "headless",
            "command": "true",
            "cwd": "/definitely/missing",
        })
        assert isinstance(start.root, PrivateJobStartRequest)
        assert start.root.cwd == "/definitely/missing"

        for model, payload in VALID_PAYLOADS:
            assert isinstance(model.model_validate(payload), BaseModel), model.__name__


@pytest.mark.parametrize("bad_target", ["_x", "-x", "a" * 65])
def test_slurm_and_draft_targets_enforce_target_name_grammar(
    bad_target: str,
) -> None:
    _invalid(SlurmRequest, {"target": bad_target, "operation": "partitions"})
    _invalid(
        TargetDraftRequest,
        {
            "source_target": bad_target,
            "partition": "gpu",
            "name": "n",
        },
    )
    _invalid(
        TargetDraftRequest,
        {
            "source_target": "rosi",
            "partition": "gpu",
            "name": bad_target,
        },
    )


def test_target_name_upper_boundary_remains_accepted() -> None:
    target = "a" * 64
    slurm = SlurmRequest.model_validate({
        "target": target,
        "operation": "partitions",
    })
    assert slurm.target == target
    draft = TargetDraftRequest.model_validate({
        "source_target": target,
        "partition": "gpu",
        "name": "n",
    })
    assert draft.source_target == target


def test_aliased_mcp_models_reject_python_field_names_on_the_wire() -> None:
    _invalid(PreservedOverrides, {"gpus_per_node": 1})
    _invalid(PreservedOverrides, {"cpus_per_node": 1})
    _invalid(PreservedOverrides, {"mem_per_node": 1})
    _invalid(DraftOverrides, {"gpus_per_node": 1})
    _invalid(DraftOverrides, {"cpus_per_node": 1})
    _invalid(TestOverrides, {"mem_per_node": 1024})
    _invalid(
        AssociationSelector,
        {"account": "a", "qos": "b", "use_site_account": True},
    )
    _invalid(
        AssociationSelector,
        {"account": "a", "qos": "b", "use_site_qos": True},
    )
    assert PreservedOverrides.model_validate({"gpus-per-node": 1}).gpus_per_node == 1
    assert AssociationSelector.model_validate({
        "use-site-account": True,
        "use-site-qos": True,
    }).use_site_account is True


def test_client_supplied_clean_source_and_derived_revision_rejected() -> None:
    values = (
        ("clean_source", "derived"),
        ("derived_source_revision", "sha256:" + "a" * 64),
    )
    for key, value in values:
        _invalid(PreservedOverrides, {key: value})
        _invalid(DraftOverrides, {key: value})
        _invalid(TestOverrides, {key: value})
        _invalid(PrivateJobStartRequest, {"target": "rosi", key: value})
        _invalid(
            PrivateJobStartRequest,
            {"target": "rosi", "overrides": {key: value}},
        )
        _invalid(PrivateJobPreviewRequest, {"target": "rosi", key: value})
        _invalid(SharedJobStartRequest, {"target": "rosi", key: value})
        _invalid(SharedJobPreviewRequest, {"target": "rosi", key: value})
        _invalid(
            TargetDraftRequest,
            {
                "source_target": "rosi",
                "partition": "gpu",
                "name": "derived-draft",
                key: value,
            },
        )


def test_aliased_mcp_model_schemas_publish_only_wire_names() -> None:
    expected: dict[type[BaseModel], set[str]] = {
        PreservedOverrides: {
            "nodes",
            "gpus-per-node",
            "cpus-per-node",
            "mem-per-node",
            "mode",
            "constraint",
            "exclude",
            "nodelist",
        },
        DraftOverrides: {
            "nodes",
            "gpus-per-node",
            "cpus-per-node",
            "mem-per-node",
            "mode",
        },
        TestOverrides: {
            "nodes",
            "gpus-per-node",
            "cpus-per-node",
            "mem-per-node",
            "mode",
            "constraint",
            "exclude",
            "nodelist",
        },
        AssociationSelector: {
            "account",
            "qos",
            "use-site-account",
            "use-site-qos",
        },
    }
    for model, properties in expected.items():
        schema = _schema(model)
        assert _keys(schema.get("properties")) == properties, model.__name__
        assert schema.get("additionalProperties") is False, model.__name__


@pytest.mark.parametrize("mode", ["+755", "7_5_5", "0755", "755", "0o755"])
def test_chmod_mode_preserves_files_parse_mode_compatible_strings(
    mode: str,
) -> None:
    parsed = FileChmodRequest.model_validate({
        "target": "rosi",
        "path": "/tmp/x",
        "mode": mode,
    })
    assert parsed.mode == mode


def test_invalid_chmod_mode_is_deferred_to_gateway_parse_mode() -> None:
    parsed = FileChmodRequest.model_validate({
        "target": "rosi",
        "path": "/tmp/x",
        "mode": "99z",
    })
    assert parsed.mode == "99z"


def test_field_issues_cap_long_locations_and_messages() -> None:
    long_field = "f" * 10_240
    payload = {"target": "rosi", long_field: 1}
    issues = field_issues(_invalid(StatusRequest, payload))
    assert len(issues) <= MAX_ISSUES
    assert all(
        len(issue["loc"]) <= MAX_LOC_LENGTH
        and len(issue["msg"]) <= MAX_MSG_LENGTH
        for issue in issues
    )
    extra = next(issue for issue in issues if issue["type"] == "extra_forbidden")
    assert extra["loc"] == long_field[:MAX_LOC_LENGTH]

    with pytest.raises(BoundaryError) as excinfo:
        parse_closed(StatusRequest, payload, "mcp.status")
    rendered = str(excinfo.value)
    assert len(rendered) < 512
    assert long_field not in rendered
    assert len(json.dumps(excinfo.value.issues)) < 4096

    direct = to_issue(
        "unrelated",
        loc="L" * 1000,
        type_="value_error",
        msg="M" * 1000,
    )
    assert len(direct["loc"]) == MAX_LOC_LENGTH
    assert len(direct["msg"]) == MAX_MSG_LENGTH
