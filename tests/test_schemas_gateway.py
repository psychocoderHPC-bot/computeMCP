# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Behaviour tests for the closed gateway request boundary models."""

from __future__ import annotations

import json
from typing import TypeGuard

import pytest
from pydantic import BaseModel, ValidationError

from compute_mcp.schemas.base import BoundaryError
from compute_mcp.schemas.gateway import (
    ClientRevokeRequest,
    ConnectRequest,
    DraftConfirmRequest,
    DraftCreateRequest,
    DraftRevokeRequest,
    DraftTestRequest,
    EnrollApproveRequest,
    EnrollCreateRequest,
    EnrollDenyRequest,
    ExecRequest,
    FileChmodRequest,
    FileMkdirRequest,
    FileRemoveRequest,
    FileRenameRequest,
    FileWriteRequest,
    GatewaySlurmRequest,
    JobCancelRequest,
    JobDetachRequest,
    JobDiagnoseRequest,
    JobReleaseRequest,
    ManagedOverrides,
    PreviewRequest,
    QueueTestRequest,
    RefreshRequest,
    ReloadRequest,
    SbatchTestRequest,
    SessionCreateRequest,
    SessionReadRequest,
    SessionResizeRequest,
    SessionWriteRequest,
    SlurmAccountingRequest,
    SlurmDiagnoseRequest,
    SlurmDiscoverPartitionsRequest,
    SlurmJobsRequest,
    SlurmNodesRequest,
    SlurmOwnAssociationsRequest,
    SlurmPartitionsRequest,
    StopRequest,
    TargetOpenRequest,
    TargetSbatchRequest,
    TargetSharedRequest,
    TargetsListQuery,
    WorkspaceMount,
)
from compute_mcp.validation import (
    boundary_error_message,
    boundary_to_policy_error,
    gateway_error_payload,
    parse_gateway_request,
)

DRAFT_ID = "draft-" + "a" * 24

VALID_PAYLOADS: list[tuple[type[BaseModel], dict[str, object]]] = [
    (ExecRequest, {"target": "hal", "command": "hostname"}),
    (ConnectRequest, {"factor": "SECRET", "set": {"gpus-per-node": 2}}),
    (RefreshRequest, {"set": {"nodes": 2}}),
    (TargetOpenRequest, {"factor": "OTP"}),
    (TargetsListQuery, {"detail": "minimal"}),
    (
        TargetSharedRequest,
        {
            "set": {"gpus-per-node": 2},
            "environment": "development",
            "root_mode": "fakeroot",
            "clean_home": "/home/agent",
        },
    ),
    (
        TargetSbatchRequest,
        {
            "queue": "q-v100",
            "environment": "development",
            "overrides": {"gpus-per-node": 2},
            "walltime": "01:00:00",
            "root_mode": "fakeroot",
            "clean_home": "/home/agent",
            "request_id": "req-1",
        },
    ),
    (
        PreviewRequest,
        {
            "queue": "q-v100",
            "environment": "development",
            "overrides": {"gpus-per-node": 2},
        },
    ),
    (PreviewRequest, {"kind": "shared", "clean_home": "/home/agent"}),
    (StopRequest, {}),
    (
        GatewaySlurmRequest,
        {
            "operation": "partitions",
            "queue": "q-v100",
            "environment": "development",
            "cursor": "next",
        },
    ),
    (SbatchTestRequest, {"queue": "short"}),
    (SbatchTestRequest, {"draft_id": DRAFT_ID, "revision": 1}),
    (JobCancelRequest, {}),
    (JobDetachRequest, {}),
    (
        JobReleaseRequest,
        {
            "reason": "operator verified absent",
            "scheduler_evidence": "squeue: no row",
            "confirm_absent": True,
        },
    ),
    (JobDiagnoseRequest, {"environment": "development"}),
    (
        SessionCreateRequest,
        {"target": "hal", "cwd": None, "columns": 80, "rows": 24},
    ),
    (SessionWriteRequest, {"data": "ls\n"}),
    (SessionReadRequest, {"max_bytes": 0, "wait": 2.0}),
    (SessionReadRequest, {"max_bytes": 0, "wait": 2.0, "clean": True}),
    (SessionResizeRequest, {"columns": 80, "rows": 24}),
    (ReloadRequest, {}),
    (
        DraftCreateRequest,
        {
            "partition": "gpu-long",
            "name": "rosi-long",
            "environment": "development",
            "overrides": {"gpus-per-node": 2},
            "walltime": "00:10:00",
            "association": {"account": "project123", "qos": "normal"},
            "association_confirmed": False,
            "previous": DRAFT_ID,
        },
    ),
    (DraftRevokeRequest, {}),
    (DraftConfirmRequest, {"revision": 1}),
    (
        EnrollCreateRequest,
        {"client_id": "newci", "targets": ["hal"], "label": "New CI"},
    ),
    (
        EnrollApproveRequest,
        {
            "access": {"rosi": {"max-jobs": 1}},
            "resource_limits": {"rosi-pool": {"max-active-jobs": 1}},
        },
    ),
    (EnrollDenyRequest, {}),
    (ClientRevokeRequest, {"token_fingerprint": "sha256:0123456789ab"}),
    (
        FileWriteRequest,
        {"path": "/tmp/x", "content": "hello", "encoding": "utf-8"},
    ),
    (FileMkdirRequest, {"path": "/tmp/new"}),
    (FileRemoveRequest, {"path": "/tmp/x"}),
    (FileRenameRequest, {"source": "/tmp/a", "destination": "/tmp/b"}),
    (FileChmodRequest, {"path": "/work/x.sh", "mode": "755"}),
]

CLOSED_MODELS: list[type[BaseModel]] = [
    ConnectRequest,
    RefreshRequest,
    TargetOpenRequest,
    TargetSharedRequest,
    TargetSbatchRequest,
    TargetsListQuery,
    PreviewRequest,
    StopRequest,
    ManagedOverrides,
    WorkspaceMount,
    DraftTestRequest,
    QueueTestRequest,
    JobCancelRequest,
    JobDetachRequest,
    JobReleaseRequest,
    JobDiagnoseRequest,
    ReloadRequest,
    DraftCreateRequest,
    DraftRevokeRequest,
    DraftConfirmRequest,
    EnrollApproveRequest,
    EnrollDenyRequest,
    ClientRevokeRequest,
    SlurmPartitionsRequest,
    SlurmJobsRequest,
    SlurmAccountingRequest,
    SlurmDiagnoseRequest,
    SlurmDiscoverPartitionsRequest,
    SlurmOwnAssociationsRequest,
    SlurmNodesRequest,
]


def _is_str_key_dict(value: object) -> TypeGuard[dict[str, object]]:
    return isinstance(value, dict)


def _schema(model: type[BaseModel]) -> dict[str, object]:
    raw: object = model.model_json_schema()
    assert _is_str_key_dict(raw)
    return raw


def _invalid(model: type[BaseModel], payload: object) -> ValidationError:
    with pytest.raises(ValidationError) as excinfo:
        model.model_validate(payload)
    return excinfo.value


def test_targets_list_query_detail_selector() -> None:
    assert TargetsListQuery.model_validate({}).detail == "full"
    assert (
        TargetsListQuery.model_validate({"detail": "full"}).detail == "full"
    )
    assert (
        TargetsListQuery.model_validate({"detail": "minimal"}).detail
        == "minimal"
    )
    _invalid(TargetsListQuery, {"detail": "bogus"})
    _invalid(TargetsListQuery, {"detail": 1})
    _invalid(TargetsListQuery, {"detail": None})
    _invalid(TargetsListQuery, {"detail": "minimal", "extra": 1})


def test_every_gateway_route_model_has_a_valid_payload() -> None:
    for model, payload in VALID_PAYLOADS:
        parsed = model.model_validate(payload)
        assert isinstance(parsed, BaseModel)


def test_round_trip_and_closed_unknown_field_rejection() -> None:
    for model, payload in VALID_PAYLOADS:
        parsed = model.model_validate(payload)
        dumped: object = parsed.model_dump(exclude_unset=True, by_alias=True)
        assert isinstance(dumped, dict)
        reparsed = model.model_validate(dumped)
        assert reparsed == parsed
    base_payloads: dict[type[BaseModel], dict[str, object]] = {}
    for model, payload in VALID_PAYLOADS:
        base_payloads.setdefault(model, payload)
    base_payloads.update(
        {
            ManagedOverrides: {"nodes": 1},
            WorkspaceMount: {"scope": "private", "mode": "rw"},
            DraftTestRequest: {"draft_id": DRAFT_ID, "revision": 1},
            QueueTestRequest: {"queue": "short"},
            SlurmPartitionsRequest: {"operation": "partitions"},
            SlurmJobsRequest: {"operation": "jobs"},
            SlurmAccountingRequest: {"operation": "accounting", "job_id": "J1"},
            SlurmDiagnoseRequest: {"operation": "diagnose", "job_id": "J1"},
            SlurmDiscoverPartitionsRequest: {
                "operation": "discover_partitions",
                "partition": "gpu",
            },
            SlurmOwnAssociationsRequest: {
                "operation": "own_associations",
                "partition": "gpu",
            },
            SlurmNodesRequest: {"operation": "nodes", "queue": "short"},
        }
    )
    for model in CLOSED_MODELS:
        payload = dict(base_payloads[model])
        payload["__unexpected_field__"] = 1
        _invalid(model, payload)


def test_closed_models_declare_additional_properties_false() -> None:
    for model in CLOSED_MODELS:
        assert _schema(model)["additionalProperties"] is False, model.__name__
    for variant in (
        SlurmPartitionsRequest,
        SlurmJobsRequest,
        SlurmAccountingRequest,
        SlurmDiagnoseRequest,
        SlurmDiscoverPartitionsRequest,
        SlurmOwnAssociationsRequest,
        SlurmNodesRequest,
        DraftTestRequest,
        QueueTestRequest,
    ):
        assert _schema(variant)["additionalProperties"] is False


def test_legacy_routes_keep_ignoring_unknown_top_level_keys() -> None:
    base_models: list[tuple[type[BaseModel], dict[str, object]]] = [
        (ExecRequest, {"target": "hal", "command": "true"}),
        (SessionCreateRequest, {"target": "hal"}),
        (SessionWriteRequest, {"data": "x"}),
        (SessionReadRequest, {"max_bytes": 0}),
        (SessionResizeRequest, {"columns": 80, "rows": 24}),
        (FileWriteRequest, {"path": "/tmp/x"}),
        (FileMkdirRequest, {"path": "/tmp/x"}),
        (FileRemoveRequest, {"path": "/tmp/x"}),
        (
            FileRenameRequest,
            {"source": "/tmp/a", "destination": "/tmp/b"},
        ),
        (FileChmodRequest, {"path": "/tmp/x", "mode": "755"}),
        (EnrollCreateRequest, {"client_id": "newci"}),
    ]
    for model, payload in base_models:
        with_unknown = dict(payload)
        with_unknown["unknown_legacy_key"] = 1
        assert model.model_validate(with_unknown) == model.model_validate(payload)


def test_missing_required_unknown_and_wrong_scalar_types() -> None:
    _invalid(ExecRequest, {"target": "hal"})
    _invalid(ExecRequest, {"target": "hal", "command": 1})
    _invalid(ExecRequest, {"target": "", "command": "true"})
    _invalid(FileRenameRequest, {"source": "/a"})
    _invalid(FileWriteRequest, {"path": "/x", "content": 1})
    _invalid(FileChmodRequest, {"path": "/x"})
    _invalid(FileMkdirRequest, {"path": 7})
    _invalid(JobDiagnoseRequest, {"environment": 1})
    _invalid(JobReleaseRequest, {"reason": "x", "confirm_absent": 1})
    _invalid(JobReleaseRequest, {"reason": "x", "unknown": True})
    _invalid(TargetSharedRequest, {"queue": "q"})
    _invalid(PreviewRequest, {"unknown": 1})
    _invalid(PreviewRequest, {"kind": "other"})
    _invalid(DraftConfirmRequest, {"revision": True})
    _invalid(DraftCreateRequest, {"name": "x"})
    _invalid(EnrollCreateRequest, {"client_id": "newci", "targets": "hal"})
    _invalid(EnrollApproveRequest, {"access": []})
    _invalid(EnrollApproveRequest, {"access": {}, "admin": True})
    _invalid(SessionReadRequest, {"clean": 1})
    _invalid(SessionReadRequest, {"clean": "true"})
    _invalid(SessionReadRequest, {"clean": None})


def test_numeric_fields_reject_bool_numeric_strings_and_bad_ranges() -> None:
    _invalid(ExecRequest, {"target": "hal", "command": "true", "timeout": True})
    _invalid(ExecRequest, {"target": "hal", "command": "true", "timeout": "60"})
    _invalid(
        ExecRequest,
        {"target": "hal", "command": "true", "timeout": float("inf")},
    )
    _invalid(SessionCreateRequest, {"target": "hal", "columns": True})
    _invalid(SessionCreateRequest, {"target": "hal", "columns": "80"})
    _invalid(SessionCreateRequest, {"target": "hal", "rows": "24"})
    _invalid(SessionReadRequest, {"max_bytes": "lots"})
    _invalid(SessionReadRequest, {"max_bytes": -1})
    _invalid(SessionReadRequest, {"wait": "1"})
    _invalid(SessionReadRequest, {"wait": float("nan")})
    _invalid(SessionReadRequest, {"wait": -0.1})
    _invalid(SessionReadRequest, {"wait": 3600000})
    _invalid(SessionReadRequest, {"wait": 1e308})
    _invalid(SessionReadRequest, {"wait": float("inf")})
    _invalid(SessionResizeRequest, {"columns": "80", "rows": 24})
    _invalid(SessionResizeRequest, {"columns": True, "rows": 24})
    _invalid(DraftConfirmRequest, {"revision": 0})
    _invalid(DraftConfirmRequest, {"revision": "1"})
    _invalid(SbatchTestRequest, {"draft_id": DRAFT_ID, "revision": 0})
    _invalid(SbatchTestRequest, {"draft_id": DRAFT_ID, "revision": True})
    _invalid(SbatchTestRequest, {"draft_id": DRAFT_ID, "revision": "1"})
    _invalid(SbatchTestRequest, {"queue": "short", "overrides": {"nodes": 0}})
    _invalid(
        SbatchTestRequest,
        {"queue": "short", "overrides": {"gpus-per-node": -1}},
    )
    _invalid(
        SbatchTestRequest,
        {"queue": "short", "overrides": {"cpus-per-node": True}},
    )
    _invalid(
        SbatchTestRequest,
        {"queue": "short", "overrides": {"mem-per-node": "1.5M"}},
    )
    _invalid(SbatchTestRequest, {"queue": "short", "walltime": "00:30:15"})
    _invalid(SbatchTestRequest, {"queue": "*"})


def test_session_read_wait_shares_mcp_upper_bound() -> None:
    from compute_mcp.schemas.mcp import JOB_WAIT_MAX_TIMEOUT

    assert JOB_WAIT_MAX_TIMEOUT == 86400.0
    assert SessionReadRequest.model_validate(
        {"wait": JOB_WAIT_MAX_TIMEOUT}
    ).wait == JOB_WAIT_MAX_TIMEOUT
    _invalid(SessionReadRequest, {"wait": JOB_WAIT_MAX_TIMEOUT + 1})


def test_override_sources_are_mutually_exclusive_and_preserve_scalars() -> None:
    _invalid(TargetSharedRequest, {"set": {}, "overrides": {}})
    _invalid(
        PreviewRequest,
        {"parameters": {"set": {}}, "overrides": {"nodes": 1}},
    )
    _invalid(TargetSharedRequest, {"parameters": {"set": {}, "extra": 1}})
    _invalid(TargetSharedRequest, {"parameters": {"nodes": 1}})
    _invalid(TargetSharedRequest, {"set": None})
    _invalid(TargetSharedRequest, {"set": {"bogus": 1}})
    _invalid(TargetSharedRequest, {"set": {"nodes": [1]}})

    overrides = ManagedOverrides.model_validate(
        {
            "nodes": None,
            "gpus-per-node": False,
            "cpus-per-node": 0,
            "mem-per-node": 1.5,
            "mode": "full",
        }
    )
    assert overrides.nodes is None
    assert overrides.gpus_per_node is False
    assert overrides.cpus_per_node == 0
    assert overrides.mem_per_node == 1.5
    assert overrides.mode == "full"
    assert overrides.model_dump(exclude_unset=True) == {
        "nodes": None,
        "gpus-per-node": False,
        "cpus-per-node": 0,
        "mem-per-node": 1.5,
        "mode": "full",
    }
    assert "set" in TargetSharedRequest.model_validate(
        {"set": {"nodes": 1}}
    ).model_dump(exclude_unset=True)


def test_aliased_gateway_models_reject_python_field_names_on_the_wire() -> None:
    _invalid(ManagedOverrides, {"gpus_per_node": 1})
    _invalid(ManagedOverrides, {"cpus_per_node": 1})
    _invalid(ManagedOverrides, {"mem_per_node": 1})
    _invalid(TargetSharedRequest, {"set": {"gpus_per_node": 1}})
    _invalid(
        DraftCreateRequest,
        {
            "partition": "gpu",
            "name": "rosi-long",
            "association": {
                "account": "project123",
                "qos": "normal",
                "use_site_account": True,
            },
        },
    )
    _invalid(
        SbatchTestRequest,
        {"queue": "short", "overrides": {"gpus_per_node": 1}},
    )


def test_client_supplied_clean_source_and_derived_revision_rejected() -> None:
    values = (
        ("clean_source", "derived"),
        ("derived_source_revision", "sha256:" + "a" * 64),
    )
    for key, value in values:
        _invalid(ManagedOverrides, {key: value})
        _invalid(PreviewRequest, {key: value})
        _invalid(PreviewRequest, {"overrides": {key: value}})
        _invalid(TargetSharedRequest, {key: value})
        _invalid(TargetSbatchRequest, {key: value})
        _invalid(TargetOpenRequest, {"overrides": {key: value}})
        _invalid(
            DraftCreateRequest,
            {"partition": "gpu", "name": "derived-draft", key: value},
        )


def test_aliased_gateway_model_schema_has_only_wire_names() -> None:
    schema = _schema(ManagedOverrides)
    properties = schema.get("properties")
    assert _is_str_key_dict(properties)
    assert set(properties.keys()) == {
        "nodes",
        "gpus-per-node",
        "cpus-per-node",
        "mem-per-node",
        "mode",
        "constraint",
        "exclude",
        "nodelist",
    }
    assert schema.get("additionalProperties") is False


def test_session_create_cwd_is_bounded_by_utf8_bytes() -> None:
    from compute_mcp.config import SESSION_CWD_MAX_BYTES

    assert SESSION_CWD_MAX_BYTES == 4096
    valid = "/" + "a" * (SESSION_CWD_MAX_BYTES - 1)
    parsed = SessionCreateRequest.model_validate({"target": "hal", "cwd": valid})
    assert parsed.cwd == valid
    error = _invalid(
        SessionCreateRequest,
        {"target": "hal", "cwd": "/" + "a" * SESSION_CWD_MAX_BYTES},
    )
    assert "at most 4096 UTF-8 bytes" in str(error)
    _invalid(
        SessionCreateRequest,
        {"target": "hal", "cwd": "é" * (SESSION_CWD_MAX_BYTES // 2 + 1)},
    )


def test_exec_coercions_and_session_timeout_semantics_match_handlers() -> None:
    parsed = ExecRequest.model_validate(
        {
            "target": "hal",
            "command": "true",
            "cwd": None,
            "timeout": "",
            "env": {"COUNT": 2, "FLAG": True},
        }
    )
    assert parsed.cwd is None
    assert parsed.timeout is None
    assert parsed.stdin is None
    assert parsed.env == {"COUNT": "2", "FLAG": "True"}
    assert parsed.job_id is None
    for value, expected in ((5, 5.0), (2.5, 2.5), (None, None), ("", None)):
        assert (
            ExecRequest.model_validate(
                {"target": "hal", "command": "true", "timeout": value}
            ).timeout
            == expected
        )
    assert ExecRequest.model_validate(
        {"target": "hal", "command": ""}
    ).command == ""

    read = SessionReadRequest.model_validate({"wait": None, "max_bytes": 0})
    assert read.wait == 0.0
    assert read.clean is False
    assert SessionReadRequest.model_validate({"wait": ""}).wait == 0.0
    assert SessionReadRequest.model_validate({"wait": 2}).wait == 2.0
    assert SessionReadRequest.model_validate({"clean": True}).clean is True
    assert SessionWriteRequest.model_validate({}).data == ""
    create = SessionCreateRequest.model_validate({"target": "hal"})
    assert create.columns == 160
    assert create.rows == 50
    assert create.cwd is None
    assert create.job_id is None


def test_workspace_run_fields_and_shared_preview_combinations() -> None:
    private = PreviewRequest.model_validate(
        {
            "kind": "private",
            "run_mode": "headless",
            "command": ["bash", "-c", "true"],
            "env": {"A": "B"},
            "cwd": "/work",
            "workspace": {"scope": "private", "mode": "rw"},
        }
    )
    assert private.command == ["bash", "-c", "true"]
    assert private.workspace == WorkspaceMount(scope="private", mode="rw")
    assert PreviewRequest.model_validate({}).kind == "private"
    _invalid(
        PreviewRequest,
        {"kind": "shared", "command": None},
    )
    _invalid(
        PreviewRequest,
        {"workspace": {"scope": "private", "mode": "rw", "extra": 1}},
    )
    _invalid(PreviewRequest, {"workspace": {"scope": "other", "mode": "rw"}})
    _invalid(
        TargetSbatchRequest,
        {"run_mode": "headless", "command": ["bash", 1]},
    )
    _invalid(TargetSbatchRequest, {"run_mode": "other"})
    _invalid(TargetSbatchRequest, {"env": {"A": 1}})
    _invalid(TargetSharedRequest, {"root_mode": "invalid"})
    assert TargetSbatchRequest.model_validate(
        {"run_mode": "headless", "command": "true", "env": {"A": "B"}}
    ).command == "true"


def test_slurm_operation_discriminated_union_and_filters() -> None:
    cases: list[tuple[dict[str, object], type[BaseModel]]] = [
        ({"operation": "partitions", "queue": "short"}, SlurmPartitionsRequest),
        ({"operation": "jobs", "queue": "short"}, SlurmJobsRequest),
        ({"operation": "accounting", "job_id": "J1"}, SlurmAccountingRequest),
        ({"operation": "diagnose", "job_id": "J1"}, SlurmDiagnoseRequest),
        (
            {"operation": "discover_partitions", "partition": "gpu"},
            SlurmDiscoverPartitionsRequest,
        ),
        (
            {"operation": "own_associations", "partition": "gpu"},
            SlurmOwnAssociationsRequest,
        ),
        ({"operation": "nodes", "queue": "short"}, SlurmNodesRequest),
    ]
    for payload, variant in cases:
        parsed = GatewaySlurmRequest.model_validate(payload)
        assert isinstance(parsed.root, variant)
        assert parsed.operation == payload["operation"]
    partition_case = GatewaySlurmRequest.model_validate(
        {"operation": "partitions", "queue": "short"}
    )
    assert partition_case.queue == "short"
    assert partition_case.job_id is None
    assert partition_case.partition is None
    accounting_case = GatewaySlurmRequest.model_validate(
        {"operation": "accounting", "job_id": "J1", "queue": None}
    )
    assert accounting_case.job_id == "J1"
    assert accounting_case.queue is None
    discover_case = GatewaySlurmRequest.model_validate(
        {"operation": "discover_partitions", "partition": "gpu"}
    )
    assert discover_case.partition == "gpu"
    nodes_case = GatewaySlurmRequest.model_validate(
        {"operation": "nodes", "queue": "short"}
    )
    assert nodes_case.queue == "short"
    assert nodes_case.partition is None
    assert nodes_case.job_id is None

    _invalid(GatewaySlurmRequest, {"operation": "bogus"})
    _invalid(GatewaySlurmRequest, {})
    _invalid(GatewaySlurmRequest, {"operation": "partitions", "job_id": "J1"})
    _invalid(
        GatewaySlurmRequest,
        {"operation": "accounting", "job_id": "J1", "queue": "short"},
    )
    _invalid(GatewaySlurmRequest, {"operation": "accounting"})
    _invalid(
        GatewaySlurmRequest,
        {"operation": "partitions", "environment": "*"},
    )
    _invalid(
        GatewaySlurmRequest,
        {"operation": "partitions", "queue": 1},
    )
    _invalid(GatewaySlurmRequest, {"operation": "nodes"})
    _invalid(GatewaySlurmRequest, {"operation": "nodes", "queue": None})
    _invalid(
        GatewaySlurmRequest,
        {"operation": "nodes", "queue": "short", "partition": "gpu"},
    )


def test_sbatch_test_draft_and_queue_discriminated_union() -> None:
    draft = SbatchTestRequest.model_validate(
        {"draft_id": DRAFT_ID, "revision": 1}
    )
    assert isinstance(draft.root, DraftTestRequest)
    assert draft.draft_id == DRAFT_ID
    assert draft.revision == 1
    assert draft.queue is None
    queue = SbatchTestRequest.model_validate(
        {
            "queue": "short",
            "environment": "development",
            "walltime": "00:30:00",
            "overrides": {"gpus-per-node": 2},
        }
    )
    assert isinstance(queue.root, QueueTestRequest)
    assert queue.queue == "short"
    assert queue.environment == "development"
    assert queue.walltime == "00:30:00"
    assert queue.overrides is not None
    assert queue.overrides.gpus_per_node == 2

    _invalid(
        SbatchTestRequest,
        {"draft_id": DRAFT_ID, "revision": 1, "queue": "short"},
    )
    _invalid(SbatchTestRequest, {"queue": "short", "unknown": 1})
    _invalid(SbatchTestRequest, {})
    _invalid(SbatchTestRequest, {"draft_id": "not-a-draft", "revision": 1})
    _invalid(
        SbatchTestRequest,
        {"draft_id": DRAFT_ID, "revision": 1, "environment": "development"},
    )
    _invalid(SbatchTestRequest, {"queue": "short", "environment": "*"})


def test_sbatch_test_placement_overrides_and_draft_closed() -> None:
    queue = SbatchTestRequest.model_validate(
        {
            "queue": "short",
            "overrides": {
                "constraint": "gpu&v100",
                "exclude": "gv003",
                "nodelist": "gv001",
            },
        }
    )
    assert queue.overrides is not None
    assert queue.overrides.constraint == "gpu&v100"
    assert queue.overrides.exclude == "gv003"
    assert queue.overrides.nodelist == "gv001"
    for key in ("constraint", "exclude", "nodelist"):
        _invalid(
            SbatchTestRequest,
            {"queue": "short", "overrides": {key: None}},
        )
        _invalid(
            SbatchTestRequest,
            {"queue": "short", "overrides": {key: 1}},
        )
        _invalid(
            DraftCreateRequest,
            {
                "partition": "gpu",
                "name": "rosi-long",
                "overrides": {key: "gpu" if key == "constraint" else "gv001"},
            },
        )


def test_draft_association_previous_and_enrollment_models() -> None:
    _invalid(
        DraftCreateRequest,
        {
            "partition": "gpu",
            "name": "rosi-long",
            "association": {"account": "project123"},
        },
    )
    _invalid(
        DraftCreateRequest,
        {
            "partition": "gpu",
            "name": "rosi-long",
            "association": {
                "account": "project123",
                "use-site-account": True,
                "qos": "normal",
            },
        },
    )
    _invalid(
        DraftCreateRequest,
        {
            "partition": "gpu",
            "name": "rosi-long",
            "association": {
                "use-site-account": False,
                "qos": "normal",
            },
        },
    )
    _invalid(
        DraftCreateRequest,
        {
            "partition": "gpu",
            "name": "rosi-long",
            "previous": {"draft_id": DRAFT_ID, "extra": 1},
        },
    )
    _invalid(
        DraftCreateRequest,
        {
            "partition": "gpu",
            "name": "rosi-long",
            "walltime": "00:30:15",
        },
    )
    _invalid(
        DraftCreateRequest,
        {"partition": "gpu", "name": "rosi-long", "association_confirmed": 1},
    )
    _invalid(
        EnrollCreateRequest,
        {"client_id": "newci", "admin": True},
    )
    _invalid(
        EnrollCreateRequest,
        {"client_id": "newci", "admin": None},
    )
    _invalid(EnrollCreateRequest, {"client_id": "bad/name"})
    _invalid(
        EnrollApproveRequest,
        {"access": {"rosi": {"max-jobs": 1}}, "job_limits": {"rosi": 1}},
    )


def test_redaction_and_error_mapping_never_echo_submitted_values() -> None:
    secret = "TOP-SECRET-VALUE-123"
    with pytest.raises(ValidationError):
        ExecRequest.model_validate(
            {"target": "hal", "command": "true", "timeout": secret}
        )

    with pytest.raises(BoundaryError) as boundary_exc:
        parse_gateway_request(
            ExecRequest,
            {"target": "hal", "command": "true", "timeout": secret},
            "exec",
        )
    error = boundary_exc.value
    assert error.boundary == "exec"
    issues_json = json.dumps(error.issues)
    assert secret not in issues_json
    assert any(issue["loc"] == "timeout" for issue in error.issues)
    message = boundary_error_message(error)
    assert "timeout" in message
    assert secret not in message
    payload = gateway_error_payload(error)
    assert payload == {"code": "invalid_request", "message": message}
    policy_error = boundary_to_policy_error(error)
    assert policy_error.code == "invalid_request"
    assert policy_error.safe_message == message

    with pytest.raises(BoundaryError) as env_exc:
        parse_gateway_request(
            ExecRequest,
            {"target": "hal", "command": "true", "env": secret},
            "exec",
        )
    env_error = env_exc.value
    assert secret not in boundary_error_message(env_error)
    assert secret not in json.dumps(env_error.issues)
    assert any(issue["loc"] == "env" for issue in env_error.issues)

    with pytest.raises(BoundaryError) as union_exc:
        parse_gateway_request(
            SbatchTestRequest, {"bogus": secret}, "sbatch-test"
        )
    union_messages = json.dumps(union_exc.value.issues)
    assert secret not in union_messages
    assert "__invalid__" not in union_messages
    assert "Input is not one of the allowed variants" in union_messages

    with pytest.raises(BoundaryError) as body_exc:
        parse_gateway_request(DraftRevokeRequest, ["not", "an", "object"], "draft")
    assert body_exc.value.issues


def test_compatibility_fixtures_from_existing_tests_and_docs() -> None:
    valid_cases: list[tuple[type[BaseModel], dict[str, object]]] = [
        # tests/test_gateway.py exec payloads.
        (ExecRequest, {"target": "hal", "command": "hostname"}),
        (
            ExecRequest,
            {
                "target": "hal",
                "command": "cat",
                "env": {"FOO": "bar"},
                "stdin": "hello\n",
            },
        ),
        (ExecRequest, {"target": "hal", "command": "true", "cwd": None}),
        # tests/test_gateway_v2.py preview/sbatch payloads.
        (PreviewRequest, {"queue": "q-v100"}),
        (
            PreviewRequest,
            {
                "queue": "q-v100",
                "environment": "development",
                "overrides": {"gpus-per-node": 2},
            },
        ),
        (
            PreviewRequest,
            {
                "queue": "q-v100",
                "environment": "development",
                "overrides": {"nodes": 2},
            },
        ),
        (
            PreviewRequest,
            {
                "queue": "q-v100",
                "environment": "development",
                "walltime": "13:00:00",
            },
        ),
        (
            PreviewRequest,
            {
                "queue": "q-v100",
                "environment": "development",
                "overrides": {"gpus-per-node": 99},
            },
        ),
        (
            PreviewRequest,
            {
                "queue": "q-v100",
                "environment": "development",
                "overrides": {"nodes": 2, "gpus-per-node": 1},
            },
        ),
        (
            TargetSbatchRequest,
            {"queue": "long", "overrides": {"gpus-per-node": 2}, "request_id": "e01-long"},
        ),
        (
            TargetSbatchRequest,
            {"queue": "short", "request_id": "unsent-cancel"},
        ),
        (
            TargetSbatchRequest,
            {
                "queue": "q-v100",
                "environment": "development",
                "request_id": "over-cap",
                "overrides": {"gpus-per-node": 99},
            },
        ),
        (
            TargetSbatchRequest,
            {"queue": "q-v100", "environment": "development", "request_id": "cluster-mismatch"},
        ),
        # tests/test_gateway.py connect/open/refresh/shared payloads.
        (ConnectRequest, {"factor": "SECRET"}),
        (ConnectRequest, {"set": {"gpus-per-node": 2}}),
        (TargetOpenRequest, {}),
        (RefreshRequest, {}),
        (TargetSharedRequest, {}),
        (
            TargetSharedRequest,
            {
                "set": {"gpus-per-node": 2},
                "environment": "development",
                "root_mode": "fakeroot",
                "clean_home": "/home/agent",
            },
        ),
        # tests/test_gateway_v2.py / multijob Slurm payloads.
        (GatewaySlurmRequest, {"operation": "partitions", "queue": "short"}),
        (
            GatewaySlurmRequest,
            {"operation": "partitions", "environment": "development"},
        ),
        (
            GatewaySlurmRequest,
            {"operation": "accounting", "job_id": "job-" + "a" * 32},
        ),
        (GatewaySlurmRequest, {"operation": "partitions", "queue": None}),
        # tests/test_gateway_multijob.py sbatch-test payloads.
        (SbatchTestRequest, {"queue": "short"}),
        (SbatchTestRequest, {"draft_id": DRAFT_ID, "revision": 1}),
        # tests/test_gateway.py / multijob session payloads.
        (SessionCreateRequest, {"target": "hal"}),
        (
            SessionCreateRequest,
            {"target": "hal", "cwd": None, "columns": 80, "rows": 24},
        ),
        (SessionWriteRequest, {"data": "x"}),
        (SessionReadRequest, {"max_bytes": 0, "wait": 0}),
        (SessionReadRequest, {"max_bytes": 0, "wait": 2.0}),
        (SessionReadRequest, {"max_bytes": 0, "wait": 2.0, "clean": True}),
        (SessionReadRequest, {"wait": 0.2}),
        (SessionResizeRequest, {"columns": 80, "rows": 24}),
        # tests/test_gateway.py file payloads.
        (FileWriteRequest, {"path": "/tmp/x", "content": "hello-managed", "encoding": "utf-8"}),
        (FileWriteRequest, {"path": "/work/x", "content": "x", "encoding": "base64"}),
        (FileWriteRequest, {"path": "/tmp/x"}),
        (FileMkdirRequest, {"path": "/tmp/new"}),
        (FileRemoveRequest, {"path": "/missing-file"}),
        (FileRenameRequest, {"source": "/a", "destination": "/b"}),
        (FileChmodRequest, {"path": "/work/x.sh", "mode": "755"}),
        (FileChmodRequest, {"path": "/work/x.sh", "mode": "0755"}),
        (FileChmodRequest, {"path": "/work/x.sh", "mode": 0o755}),
        # Invalid-octal mode stays accepted by the model and is rejected by
        # files.parse_mode with its existing transport error mapping.
        (FileChmodRequest, {"path": "/work/x.sh", "mode": "99z"}),
        # docs/operations.md release/diagnose payloads.
        (
            JobReleaseRequest,
            {
                "reason": "operator verified absent",
                "confirm_absent": True,
                "scheduler_evidence": "squeue: no row",
            },
        ),
        (JobDiagnoseRequest, {"environment": "development"}),
        # tests/test_gateway_multijob.py / v2 draft payloads.
        (
            DraftCreateRequest,
            {
                "partition": "gpu-long",
                "name": "rosi-long",
                "overrides": {"gpus-per-node": 2},
                "walltime": "00:10:00",
            },
        ),
        (
            DraftCreateRequest,
            {
                "partition": "gpu-v100-int",
                "name": "client-assoc",
                "association": {"account": "project123", "qos": "normal"},
            },
        ),
        (
            DraftCreateRequest,
            {
                "partition": "gpu-v100-int",
                "name": "admin-assoc",
                "association": {"account": "project123", "qos": "normal"},
                "association_confirmed": True,
            },
        ),
        (DraftConfirmRequest, {"revision": 1}),
        (DraftRevokeRequest, {}),
        # tests/test_gateway.py / v2 enrollment payloads.
        (
            EnrollCreateRequest,
            {
                "client_id": "picongpu-bot-dev2",
                "targets": ["hal"],
                "label": "PIC",
            },
        ),
        (EnrollCreateRequest, {"client_id": "newci", "label": "New CI"}),
        (
            EnrollApproveRequest,
            {
                "access": {
                    "rosi": {
                        "max-jobs": 1,
                        "queues": {
                            "q-v100": {
                                "environments": ["development"],
                                "max-jobs": 1,
                            }
                        },
                    }
                }
            },
        ),
        (EnrollApproveRequest, {"access": {"hal": {}}}),
    ]
    for model, payload in valid_cases:
        parsed = model.model_validate(payload)
        assert isinstance(parsed, BaseModel)

    # Managed closed preview rejects unknown keys; the legacy unprofiled
    # handler keeps ignoring them (not wired to this model).
    _invalid(PreviewRequest, {"unknown_legacy_key": 1})
    # Current test payloads that the existing gateway rejects must remain
    # rejected by the boundary model too.
    _invalid(TargetSharedRequest, {"queue": "q"})
    _invalid(ConnectRequest, {"set": {"bogus": 1}})


def test_every_policy_status_code_is_a_known_gateway_error_code() -> None:
    """Codes the gateway emits must be in the documented stable vocabulary."""
    from compute_mcp.gateway import POLICY_STATUS_CODES
    from compute_mcp.schemas.responses import is_known_error_code

    unknown = sorted(
        code for code in POLICY_STATUS_CODES if not is_known_error_code(code)
    )
    assert unknown == []
    assert is_known_error_code("route_not_connected")
