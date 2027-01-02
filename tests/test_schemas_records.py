# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Offline tests for persisted-record and gateway-response boundary models."""

from __future__ import annotations

from collections.abc import Callable
import json

import pytest

from compute_mcp import jobs
from compute_mcp.schemas.base import BoundaryError, FieldIssue
from compute_mcp.schemas.records import (
    JobRecordV3,
    JobRecordV4,
    JobRecordV5,
    JobRecordV6,
    JobRecordV7,
    dump_record_model,
    load_envelope,
    load_ready_model,
    load_record_model,
    load_relay_model,
    load_scheduler_model,
    load_submission_model,
    load_terminal_model,
)
from compute_mcp.schemas.responses import (
    FileListResponse,
    FileStatEntry,
    GATEWAY_ERROR_CODES,
    GatewayErrorEnvelope,
    JobArtifactDownloadView,
    JobArtifactEntryView,
    JobArtifactReadView,
    JobArtifactsView,
    JobListResponse,
    JobLogsPageView,
    JobLogsView,
    JobView,
    SacctJobRow,
    SacctmgrAssociationRow,
    SessionReadView,
    SessionView,
    SinfoPartitionRow,
    SlurmDiagnoseRow,
    SlurmInspectPage,
    SqueueJobRow,
    TargetItem,
    TargetListResponse,
    TargetMinimalItem,
    TargetMinimalListResponse,
    is_known_error_code,
    parse_gateway_error_envelope,
    parse_response,
    parse_success_envelope,
)
from compute_mcp.slurm_policy import ResourceVector

_JOB_ID = "job-" + "a" * 32
_DIGEST_B = "sha256:" + "b" * 64
_DIGEST_C = "sha256:" + "c" * 64

EXPECTED_RECORD_KEYS: frozenset[str] = frozenset(
    {
        "version",
        "schema_version",
        "job_id",
        "request_id",
        "owner_client_id",
        "target",
        "kind",
        "parameters",
        "state",
        "slurm_job_id",
        "cluster",
        "scheduler_state",
        "root_mode",
        "base_digest",
        "home",
        "node",
        "container_endpoint",
        "relay_endpoint",
        "relay_host",
        "relay_port",
        "relay_pid",
        "generation",
        "terminal_reason",
        "correlation_token",
        "remote_state",
        "created_at",
        "updated_at",
        "submitted_at",
        "ready_at",
        "terminal_at",
        "created_at_iso",
        "updated_at_iso",
        "pool_id",
        "partition",
        "queue",
        "resources",
        "walltime_minutes",
        "intent_digest",
        "plan_digest",
        "policy_revision",
        "scheduler_binding",
        "conflicting_slurm_job_ids",
        "resolved_slurm_job_ids",
        "charged",
        "uncertainty_code",
        "owner_bucket",
        "shared",
        "operator_released",
        "operator",
        "release_reason",
        "scheduler_evidence",
        "confirmed_absent",
        "settings",
        "settings_path",
        "rendered_sbatch_argv",
        "rendered_srun_argv",
        "rendered_sbatch_script_digest",
        "rendered_renderer_revision",
        "placement_overrides",
        "environment",
        "deployment_id",
        "deployment_identity",
        "recipe_build_revision",
        "requested_selectors",
        "selector",
        "preset_alias",
        "preset_binding_digest",
        "preset_lock_digest",
        "preset_parent_chain",
        "run_mode",
        "run_command",
        "run_env",
        "run_cwd",
        "workspace_scope",
        "workspace_mode",
        "workspace_dir",
        "prepared_sandbox",
        "data_handles",
        "data_mounts",
        "data_audience",
        "data_audience_grants",
        "data_plan_digest",
        "data_attached_clients",
        "data_activated_at",
        "revision",
        "scheduler_status",
        "scheduler_code",
        "auth_verified",
        "auth_verified_at",
        "scheduler_running_at",
        "deployment_binding_digest",
        "host_key_adopted_fingerprint",
        "host_key_adopted_at",
    }
)


def _base_payload(schema_version: int) -> dict[str, object]:
    return {
        "version": 2,
        "schema_version": schema_version,
        "job_id": _JOB_ID,
        "request_id": "req-1",
        "owner_client_id": "alpaka",
        "target": "rosi",
        "kind": "private",
        "parameters": {},
        "state": "pending",
        "slurm_job_id": "12345",
        "cluster": "cluster-a",
        "scheduler_state": "PENDING",
        "root_mode": None,
        "base_digest": None,
        "home": None,
        "node": None,
        "container_endpoint": None,
        "relay_endpoint": None,
        "relay_host": None,
        "relay_port": None,
        "relay_pid": None,
        "generation": 0,
        "terminal_reason": None,
        "correlation_token": "token-abc",
        "remote_state": "target",
        "created_at": 100.0,
        "updated_at": 101.0,
        "submitted_at": None,
        "ready_at": None,
        "terminal_at": None,
        "created_at_iso": "stale-value",
        "updated_at_iso": "stale-value",
        "pool_id": "pool-1",
        "partition": "gpu",
        "queue": "q-v100",
        "resources": {
            "nodes": 1,
            "gpus": 1,
            "cpus": 4,
            "memory_mib": 1024,
        },
        "walltime_minutes": 30,
        "intent_digest": "intent-1",
        "plan_digest": "plan-1",
        "policy_revision": "rev-1",
        "scheduler_binding": "token-abc",
        "conflicting_slurm_job_ids": [],
        "resolved_slurm_job_ids": [],
        "charged": True,
        "uncertainty_code": None,
        "owner_bucket": "alpaka",
        "shared": False,
        "settings": {},
        "settings_path": None,
        "rendered_sbatch_argv": [],
        "rendered_srun_argv": [],
        "rendered_sbatch_script_digest": None,
        "rendered_renderer_revision": None,
        "placement_overrides": {},
        "environment": "dev",
        "deployment_id": "dep",
        "deployment_identity": {
            "target": "rosi",
            "deployment_id": "dep",
            "queue": "q-v100",
            "environment": "dev",
            "partition": "gpu",
        },
        "recipe_build_revision": "r1",
        "requested_selectors": {},
        "selector": None,
        "preset_alias": None,
        "preset_binding_digest": None,
        "preset_lock_digest": None,
        "preset_parent_chain": [],
        "run_mode": None,
        "run_command": [],
        "run_env": [],
        "run_cwd": None,
        "workspace_scope": None,
        "workspace_mode": None,
        "workspace_dir": None,
        "revision": 2,
        "scheduler_status": None,
        "scheduler_code": None,
        "auth_verified": False,
        "auth_verified_at": None,
        "scheduler_running_at": None,
        "deployment_binding_digest": None,
        "host_key_adopted_fingerprint": None,
        "host_key_adopted_at": None,
    }


def _valid_v3_payload() -> dict[str, object]:
    return _base_payload(3)


def _valid_v4_payload() -> dict[str, object]:
    payload = _base_payload(4)
    payload.update(
        {
            "selector": "my-preset",
            "preset_alias": "my-preset",
            "preset_binding_digest": _DIGEST_B,
            "preset_lock_digest": _DIGEST_C,
            "preset_parent_chain": ["my-preset"],
            "requested_selectors": {"target": {"named": "my-preset"}},
        }
    )
    return payload


def _valid_v5_payload() -> dict[str, object]:
    payload = _base_payload(5)
    payload.update(
        {
            "run_mode": "headless",
            "run_command": ["echo", "hi"],
            "run_env": [["A", "B"]],
            "run_cwd": "/tmp/work",
            "workspace_scope": "private",
            "workspace_mode": "rw",
            "workspace_dir": "/tmp/workspace",
        }
    )
    return payload


def _valid_v6_payload() -> dict[str, object]:
    return _base_payload(6)


def _valid_v7_payload() -> dict[str, object]:
    payload = _base_payload(7)
    payload.update(
        {
            "placement_overrides": {
                "constraint": "gpu&v100",
                "exclude": "gv003",
            }
        }
    )
    return payload


def _assert_record_error(
    data: object, *, loc: str, type_: str
) -> list[FieldIssue]:
    with pytest.raises(BoundaryError) as excinfo:
        load_record_model(data)
    error = excinfo.value
    assert error.boundary == "records.job"
    matches = [
        issue
        for issue in error.issues
        if issue["loc"] == loc and issue["type"] == type_
    ]
    assert matches, error.issues
    return error.issues


# ---------------------------------------------------------------------------
# Valid schema versions and serialization round-trips
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("payload_factory", "model_type"),
    [
        (_valid_v3_payload, JobRecordV3),
        (_valid_v4_payload, JobRecordV4),
        (_valid_v5_payload, JobRecordV5),
        (_valid_v6_payload, JobRecordV6),
        (_valid_v7_payload, JobRecordV7),
    ],
)
def test_job_record_versions_round_trip_exact_keys(
    payload_factory: Callable[[], dict[str, object]],
    model_type: type[object],
) -> None:
    payload = payload_factory()
    model = load_record_model(payload)
    assert isinstance(model, model_type)
    dumped = dump_record_model(model)
    assert set(dumped) == EXPECTED_RECORD_KEYS
    assert dumped["version"] == 2
    assert dumped["schema_version"] == payload["schema_version"]
    assert dumped["created_at_iso"] == "1970-01-01T00:01:40Z"
    assert dumped["updated_at_iso"] == "1970-01-01T00:01:41Z"
    reloaded = load_record_model(dumped)
    assert reloaded == model
    assert dump_record_model(reloaded) == dumped


def test_job_record_operator_release_provenance_round_trips_exactly() -> None:
    payload = _valid_v6_payload()
    payload.update(
        {
            "state": "terminal",
            "charged": False,
            "terminal_reason": "data_activation_failed:data_source_missing:scheduler_completed",
            "operator_released": True,
            "operator": "admin",
            "release_reason": "scheduler proved terminal",
            "scheduler_evidence": "sacct COMPLETED",
            "confirmed_absent": False,
        }
    )
    model = load_record_model(payload)
    assert model.operator_released is True
    assert model.operator == "admin"
    assert model.release_reason == "scheduler proved terminal"
    assert model.scheduler_evidence == "sacct COMPLETED"
    assert model.confirmed_absent is False
    dumped = dump_record_model(model)
    assert dumped["operator_released"] is True
    assert dumped["operator"] == "admin"
    assert dumped["release_reason"] == "scheduler proved terminal"
    assert dumped["scheduler_evidence"] == "sacct COMPLETED"
    assert dumped["confirmed_absent"] is False
    assert load_record_model(dumped) == model
    assert dump_record_model(load_record_model(dumped)) == dumped
    record = jobs.JobRecord.from_dict(payload)
    loaded = jobs.JobRecord.from_dict(record.to_dict())
    assert loaded.to_dict() == record.to_dict()
    assert loaded.operator_released is True
    assert loaded.release_reason == "scheduler proved terminal"


def test_load_envelope_decodes_bytes_and_str() -> None:
    payload = _valid_v3_payload()
    encoded = json.dumps(payload)
    from_bytes = load_envelope(encoded.encode("utf-8"))
    from_text = load_envelope(encoded)
    assert from_bytes == from_text
    assert isinstance(from_bytes, JobRecordV3)


def test_v4_preset_provenance_is_preserved() -> None:
    model = load_record_model(_valid_v4_payload())
    assert isinstance(model, JobRecordV4)
    assert model.selector == "my-preset"
    assert model.preset_parent_chain == ["my-preset"]
    assert dump_record_model(model)["selector"] == "my-preset"


def test_v5_execution_fields_are_preserved() -> None:
    model = load_record_model(_valid_v5_payload())
    assert isinstance(model, JobRecordV5)
    dumped = dump_record_model(model)
    assert dumped["run_command"] == ["echo", "hi"]
    assert dumped["run_env"] == [["A", "B"]]
    assert dumped["workspace_dir"] == "/tmp/workspace"


def test_v7_placement_overrides_require_schema_7_and_survive_rewrite() -> None:
    model = load_record_model(_valid_v7_payload())
    assert isinstance(model, JobRecordV7)
    dumped = dump_record_model(model)
    assert dumped["schema_version"] == 7
    assert dumped["placement_overrides"] == {
        "constraint": "gpu&v100",
        "exclude": "gv003",
    }
    assert load_record_model(dumped) == model

    # Schema 3/4/5/6 readers must not silently accept nonempty placement
    # overrides; the newer record fails closed unless schema 7 is supported.
    for schema_version, factory in (
        (3, _valid_v3_payload),
        (4, _valid_v4_payload),
        (5, _valid_v5_payload),
        (6, _valid_v6_payload),
    ):
        payload = factory()
        payload["schema_version"] = schema_version
        payload["placement_overrides"] = {"constraint": "gpu"}
        issues = _assert_record_error(payload, loc="", type_="value_error")
        assert any(
            "placement_overrides require schema_version 7" in item["msg"]
            for item in issues
        )

    # Rewriting a schema-7 record with placement data through an older
    # schema-6 envelope is rejected rather than dropping the field.
    downgraded = _valid_v7_payload()
    downgraded["schema_version"] = 6
    issues = _assert_record_error(downgraded, loc="", type_="value_error")
    assert any("schema_version 7" in item["msg"] for item in issues)

    # Schema 7 also composes with schema-6 data fields.
    combined = _valid_v7_payload()
    combined.update(
        {
            "data_handles": ["data_" + "a" * 16],
            "data_mounts": [
                {
                    "handle": "data_" + "a" * 16,
                    "grant_id": "dgrant_" + "b" * 16,
                    "native_path": "/scratch/data",
                    "mount_path": "/mnt/data",
                    "access": "ro",
                    "resource_revision": 1,
                    "grant_revision": 1,
                }
            ],
            "data_audience": ["alpaka"],
            "data_plan_digest": "sha256:" + "c" * 64,
        }
    )
    combined_model = load_record_model(combined)
    assert isinstance(combined_model, JobRecordV7)
    assert dump_record_model(combined_model)["data_handles"] == [
        "data_" + "a" * 16
    ]


# ---------------------------------------------------------------------------
# Malformed records
# ---------------------------------------------------------------------------


def test_non_mapping_record_is_rejected() -> None:
    issues = _assert_record_error(
        ["not", "a", "mapping"],
        loc="",
        type_="not_a_mapping",
    )
    assert issues[0]["msg"]


def test_missing_required_key_reports_dotted_field() -> None:
    payload = _valid_v3_payload()
    del payload["job_id"]
    _assert_record_error(payload, loc="job_id", type_="missing")


def test_wrong_scalar_type_reports_field() -> None:
    payload = _valid_v3_payload()
    payload["walltime_minutes"] = "thirty"
    _assert_record_error(
        payload, loc="walltime_minutes", type_="int_type"
    )


def test_nested_resource_type_error_has_dotted_path() -> None:
    payload = _valid_v3_payload()
    payload["resources"] = {
        "nodes": "many",
        "gpus": 0,
        "cpus": 1,
        "memory_mib": 128,
    }
    _assert_record_error(payload, loc="resources.nodes", type_="int_type")


@pytest.mark.parametrize("version", [1, 2, 99])
def test_unsupported_schema_versions_are_explicit(version: int) -> None:
    payload = _valid_v3_payload()
    payload["schema_version"] = version
    issues = _assert_record_error(
        payload,
        loc="schema_version",
        type_="unsupported_schema_version",
    )
    message = issues[0]["msg"]
    if version in (1, 2):
        assert "legacy" in message
        assert "no migration path" in message
    else:
        assert "readable versions" in message


def test_invalid_envelope_version_is_rejected() -> None:
    payload = _valid_v3_payload()
    payload["version"] = 1
    _assert_record_error(
        payload, loc="version", type_="unsupported_envelope_version"
    )


def test_invalid_schema_version_type_is_rejected() -> None:
    payload = _valid_v3_payload()
    payload["schema_version"] = "3"
    _assert_record_error(
        payload, loc="schema_version", type_="invalid_schema_version"
    )


def test_malformed_envelope_json_and_encoding() -> None:
    with pytest.raises(BoundaryError) as excinfo:
        load_envelope("not json")
    issue = excinfo.value.issues[0]
    assert excinfo.value.boundary == "records.job"
    assert issue["loc"] == "" and issue["type"] == "invalid_json"
    with pytest.raises(BoundaryError) as excinfo:
        load_envelope(b"\xff")
    issue = excinfo.value.issues[0]
    assert issue["loc"] == "" and issue["type"] == "invalid_encoding"


def test_schema_specific_rules_still_reject_invalid_records() -> None:
    payload = _valid_v4_payload()
    payload["kind"] = "shared"
    issues = _assert_record_error(payload, loc="", type_="value_error")
    assert any("preset records must be private" in item["msg"] for item in issues)

    payload = _valid_v3_payload()
    payload["selector"] = "my-preset"
    _assert_record_error(payload, loc="", type_="value_error")


# ---------------------------------------------------------------------------
# Compatibility: preserved coercions, ignored keys, defaults
# ---------------------------------------------------------------------------


def test_preserved_coercions_and_defaults_from_minimal_document() -> None:
    payload: dict[str, object] = {
        "version": 2,
        "schema_version": 3,
        "job_id": _JOB_ID,
        "request_id": 123,
        "owner_client_id": 456,
        "target": 789,
        "kind": "private",
        "correlation_token": "tok",
        "scheduler_binding": "tok",
        "remote_state": "target",
        "generation": "7",
        "created_at": "123.5",
        "updated_at": 0,
        "charged": "false",
    }
    model = load_record_model(payload)
    assert isinstance(model, JobRecordV3)
    assert model.request_id == "123"
    assert model.owner_client_id == "456"
    assert model.target == "789"
    assert model.generation == 7
    assert model.created_at == 123.5
    assert model.updated_at > 0
    assert model.charged is True
    assert model.state == "submitting"
    assert model.owner_bucket == "456"
    assert model.shared is False
    assert model.parameters == {}
    assert model.settings == {}
    assert model.conflicting_slurm_job_ids == []
    assert model.resolved_slurm_job_ids == []
    assert model.preset_parent_chain == []
    assert model.walltime_minutes == 0
    assert model.revision == 0
    assert model.auth_verified is False


def test_unknown_record_keys_are_ignored_and_iso_fields_recomputed() -> None:
    payload = _valid_v3_payload()
    payload["future_rollout_field"] = {"new": True}
    payload["created_at_iso"] = "not-the-computed-value"
    model = load_record_model(payload)
    dumped = dump_record_model(model)
    assert "future_rollout_field" not in dumped
    assert dumped["created_at_iso"] == "1970-01-01T00:01:40Z"


def test_previously_accepted_odd_values_remain_accepted_and_preserved() -> None:
    payload = _valid_v3_payload()
    payload["cluster"] = 123
    payload["relay_port"] = "not-an-int"
    payload["submitted_at"] = {"unexpected": True}
    payload["rendered_sbatch_argv"] = "echo"
    model = load_record_model(payload)
    dumped = dump_record_model(model)
    assert dumped["cluster"] == 123
    assert dumped["relay_port"] == "not-an-int"
    assert dumped["submitted_at"] == {"unexpected": True}
    assert dumped["rendered_sbatch_argv"] == ["e", "c", "h", "o"]


# ---------------------------------------------------------------------------
# Sidecar models
# ---------------------------------------------------------------------------


def test_sidecar_models_valid_specimens() -> None:
    submission = load_submission_model(
        {
            "request_id": "req-1",
            "correlation_token": "tok",
            "kind": "private",
            "target": "rosi",
            "parameters": {"x": 1},
            "status": "intent",
            "dispatch_state": "reserved",
            "dispatch_token": "dispatch-1",
            "reservation_lease": {
                "host": "host",
                "pid": 10,
                "start_ticks": 20,
                "lease_until": 30.0,
                "created_at": 1.0,
                "dispatch_owner": "owner",
            },
            "walltime_minutes": 5,
            "resources": {
                "nodes": 1,
                "gpus": 0,
                "cpus": 2,
                "memory_mib": 512,
            },
            "conflicting_slurm_job_ids": ["1", "2"],
            "updated_at": 2.0,
            "failure_diagnostics": ["prepare failed"],
            "future_extra": "ignored",
        }
    )
    assert submission.status == "intent"
    assert submission.failure_diagnostics == ["prepare failed"]
    assert submission.reservation_lease == {
        "host": "host",
        "pid": 10,
        "start_ticks": 20,
        "lease_until": 30.0,
        "created_at": 1.0,
        "dispatch_owner": "owner",
    }
    assert "future_extra" not in submission.model_dump()

    scheduler = load_scheduler_model(
        {
            "slurm_job_id": "123",
            "cluster": "cluster-a",
            "scheduler_state": "RUNNING",
            "managed_job_id": _JOB_ID,
            "scheduler_binding": "tok",
            "updated_at": 3.0,
            "conflicting_slurm_job_ids": ["4"],
            "resolved_slurm_job_ids": ["4"],
            "late_ack": True,
        }
    )
    assert scheduler.slurm_job_id == "123"
    assert scheduler.late_ack is True

    ready = load_ready_model(
        {
            "node": "n1",
            "container_endpoint": "127.0.0.1:1000",
            "relay_endpoint": "127.0.0.1:1001",
            "generation": 2,
            "slurm_job_id": "123",
            "published_at": 4.0,
        }
    )
    assert ready.node == "n1" and ready.generation == 2

    relay = load_relay_model(
        {
            "endpoint": "127.0.0.1:1001",
            "host": "127.0.0.1",
            "port": 1001,
            "pid": 99,
            "generation": 2,
            "updated_at": 4.0,
        }
    )
    assert relay.host == "127.0.0.1" and relay.port == 1001

    terminal = load_terminal_model(
        {
            "state": "terminal",
            "reason": "scheduler_completed",
            "scheduler_state": "COMPLETED",
            "slurm_job_id": "123",
            "at": 5.0,
            "authoritative": True,
            "rejected": False,
            "conflicting_slurm_job_ids": [],
            "superseded": False,
            "operator_released": True,
            "operator": "admin",
            "release_reason": "done",
            "scheduler_evidence": "absent",
            "confirmed_absent": True,
            "unsent_before_dispatch": False,
            "failure_diagnostics": ["prepare failed"],
        }
    )
    assert terminal.state == "terminal"
    assert terminal.authoritative is True
    assert terminal.failure_diagnostics == ["prepare failed"]


def _assert_sidecar_non_mapping(
    loader: Callable[[object], object], boundary: str
) -> None:
    with pytest.raises(BoundaryError) as excinfo:
        loader(["not", "a", "mapping"])
    assert excinfo.value.boundary == boundary
    issue = excinfo.value.issues[0]
    assert issue["loc"] == "" and issue["type"] == "not_a_mapping"


def test_sidecar_models_reject_non_mapping_specimens() -> None:
    _assert_sidecar_non_mapping(
        load_submission_model, "records.submission"
    )
    _assert_sidecar_non_mapping(load_scheduler_model, "records.scheduler")
    _assert_sidecar_non_mapping(load_ready_model, "records.ready")
    _assert_sidecar_non_mapping(load_relay_model, "records.relay")
    _assert_sidecar_non_mapping(load_terminal_model, "records.terminal")


def test_sidecar_models_keep_accepting_odd_scalars() -> None:
    submission = load_submission_model(
        {"target": 42, "walltime_minutes": "five", "status": {"x": 1}}
    )
    assert submission.target == 42
    assert submission.walltime_minutes == "five"
    assert submission.status == {"x": 1}
    ready = load_ready_model({"generation": "two"})
    assert ready.generation == "two"
    terminal = load_terminal_model({"authoritative": 1})
    assert terminal.authoritative == 1


# ---------------------------------------------------------------------------
# Real repository fixtures (copied from existing tests)
# ---------------------------------------------------------------------------


def _assert_real_record_fixture(
    record: jobs.JobRecord, expected_type: type[object]
) -> None:
    model = load_record_model(record.to_dict())
    assert isinstance(model, expected_type)
    dumped = dump_record_model(model)
    assert dumped == record.to_dict()
    assert load_record_model(dumped) == model


def test_persisted_record_fixtures_from_jobs_tests_validate() -> None:
    # tests/test_jobs.py:651-671 (managed schema-3 record).
    managed = jobs.JobRecord(
        job_id=_JOB_ID,
        request_id="managed",
        owner_client_id="agent",
        target="rosi",
        kind="private",
        schema_version=3,
        pool_id="site",
        partition="gpu",
        queue="long",
        resources=ResourceVector(
            nodes=2, gpus=8, cpus=192, memory_mib=512000
        ),
        walltime_minutes=60,
        intent_digest="sha256:intent",
        plan_digest="sha256:plan",
        policy_revision="sha256:rev",
        scheduler_binding="cmcp-binding",
        correlation_token="cmcp-binding",
        charged=True,
        uncertainty_code="submit_uncertain",
        owner_bucket="agent",
    )
    _assert_real_record_fixture(managed, JobRecordV3)

    # tests/test_jobs.py:1343-1368 (revision/auth evidence record).
    revisioned = jobs.JobRecord(
        job_id=_JOB_ID,
        request_id="rev",
        owner_client_id="agent",
        target="hal",
        kind="private",
        revision=7,
        scheduler_status="unavailable",
        scheduler_code="accounting_unavailable",
        auth_verified=True,
        auth_verified_at=12.5,
        scheduler_running_at=11.5,
        deployment_binding_digest="sha256:abc",
    )
    _assert_real_record_fixture(revisioned, JobRecordV3)

    # tests/test_jobs_v2.py:642-676 (full schema-3 managed binding).
    full_managed = jobs.JobRecord(
        job_id=_JOB_ID,
        request_id="schema-3",
        owner_client_id="A",
        target="site",
        kind="private",
        schema_version=3,
        pool_id="pool",
        partition="p1",
        queue="q1",
        resources=ResourceVector(1, 1, 48, 300000),
        walltime_minutes=120,
        intent_digest="sha256:intent",
        plan_digest="sha256:plan",
        policy_revision="sha256:rev",
        scheduler_binding="cmcp-schema3-token",
        correlation_token="cmcp-schema3-token",
        charged=True,
        settings={"COMPUTEMCP_SYSTEM": "site"},
        settings_path=(
            "/scratch/computemcp/site/state/jobs/job-x/srun-site.settings"
        ),
        rendered_sbatch_argv=("--parsable",),
        rendered_renderer_revision="computemcp-slurm-renderer-v3",
        rendered_sbatch_script_digest="sha256:" + "0" * 64,
        environment="dev",
        deployment_id="site/queues/q1/environments/dev",
        deployment_identity={
            "deployment_id": "site/queues/q1/environments/dev",
            "root_mode": "fakeroot",
        },
        recipe_build_revision="sha256:recipe",
        requested_selectors={
            "queue": {"named": "q1"},
            "environment": {"named": "dev"},
        },
    )
    _assert_real_record_fixture(full_managed, JobRecordV3)

    # tests/test_managed_binding_helpers.py:32-69 (_record fixture).
    helper_record = jobs.JobRecord(
        job_id=_JOB_ID,
        request_id="req-" + _JOB_ID,
        owner_client_id="A",
        target="site",
        kind="private",
        schema_version=3,
        partition="p1",
        queue="q1",
        environment="dev",
        deployment_id="site/queues/q1/environments/dev",
        deployment_identity={
            "target": "site",
            "queue": "q1",
            "environment": "dev",
            "partition": "p1",
            "deployment_id": "site/queues/q1/environments/dev",
            "container_user": "developer",
            "root_mode": "fakeroot",
            "recipe_build_revision": "sha256:recipe",
            "host_key_sha256": None,
        },
        recipe_build_revision="sha256:recipe",
        slurm_job_id="42",
        cluster="cluster-1",
        state=jobs.PENDING,
        created_at=1700000000.0,
        submitted_at=1700000005.0,
    )
    _assert_real_record_fixture(helper_record, JobRecordV3)

    # tests/test_presets_jobs_v2.py:346-360 (direct schema-3 record).
    direct = jobs.JobRecord(
        job_id=_JOB_ID,
        request_id="direct-s3",
        owner_client_id="A",
        target="site",
        kind="private",
        schema_version=3,
        environment="dev",
        deployment_id="site/queues/q1/environments/dev",
        deployment_identity={
            "deployment_id": "site/queues/q1/environments/dev"
        },
        recipe_build_revision="sha256:recipe",
        intent_digest="sha256:intent",
        plan_digest="sha256:plan",
        policy_revision="sha256:rev",
    )
    _assert_real_record_fixture(direct, JobRecordV3)

    # tests/test_headless_workspace.py:324-340 (schema-5 roundtrip).
    headless = jobs.JobRecord(
        job_id=_JOB_ID,
        request_id="req-schema5",
        owner_client_id="A",
        target="site",
        kind="private",
        state=jobs.PENDING,
        schema_version=5,
        run_mode="headless",
        run_command=("/bin/echo", "hello"),
        run_env=(("OMP_NUM_THREADS", "2"),),
        run_cwd="/home/ubuntu",
        workspace_scope="private",
        workspace_mode="ro",
        workspace_dir="/scratch/operator/homes/site/workspaces/agents/A",
    )
    _assert_real_record_fixture(headless, JobRecordV5)

    # tests/test_presets_jobs_v2.py:300-333 (schema-4 preset record shape).
    preset = jobs.JobRecord(
        job_id=_JOB_ID,
        request_id="s4-roundtrip",
        owner_client_id="A",
        target="site",
        kind="private",
        schema_version=4,
        pool_id="pool",
        partition="p1",
        queue="q1",
        environment="dev",
        deployment_id="site/queues/q1/environments/dev",
        deployment_identity={
            "target": "site",
            "queue": "q1",
            "environment": "dev",
            "partition": "p1",
            "deployment_id": "site/queues/q1/environments/dev",
        },
        recipe_build_revision="sha256:recipe",
        selector="short",
        preset_alias="short",
        preset_binding_digest=_DIGEST_B,
        preset_lock_digest=_DIGEST_C,
        preset_parent_chain=("rosi-base", "short"),
        requested_selectors={"target": {"named": "short"}},
        parameters={},
    )
    _assert_real_record_fixture(preset, JobRecordV4)


def test_sidecar_fixtures_from_repository_tests_validate() -> None:
    # tests/test_jobs.py:237-242
    assert load_submission_model({"status": "intent"}).status == "intent"
    assert load_scheduler_model({"slurm_job_id": "42"}).slurm_job_id == "42"
    assert load_ready_model({"node": "n1"}).node == "n1"
    assert load_relay_model({"endpoint": "r:1"}).endpoint == "r:1"
    assert load_terminal_model({"reason": "done"}).reason == "done"

    # tests/test_jobs.py:842-860
    ready = load_ready_model(
        {
            "node": "old-node",
            "container_endpoint": "10.0.0.7:2222",
            "relay_endpoint": "127.0.0.1:31001",
            "generation": 7,
        }
    )
    assert ready.generation == 7
    relay = load_relay_model(
        {
            "endpoint": "127.0.0.1:31001",
            "host": "127.0.0.1",
            "port": 31001,
            "pid": 4242,
            "generation": 7,
        }
    )
    assert relay.port == 31001

    # tests/test_jobs_recovery.py:2669-2713 (late/conflicting ack evidence).
    assert load_ready_model(
        {
            "node": "old-node",
            "container_endpoint": "10.0.0.7:2222",
            "relay_endpoint": "127.0.0.1:31001",
            "generation": 7,
        }
    ).node == "old-node"
    assert load_scheduler_model(
        {
            "slurm_job_id": "8888",
            "cluster": "cluster-1",
            "late_ack": True,
            "previous_slurm_job_id": "4242",
        }
    ).late_ack is True
    submission = load_submission_model(
        {
            "status": "unknown",
            "dispatch_state": "late_ack",
            "slurm_job_id": "8888",
            "late_ack": True,
            "previous_slurm_job_id": "4242",
        }
    )
    assert submission.previous_slurm_job_id == "4242"
    assert load_terminal_model(
        {
            "superseded": True,
            "late_slurm_job_id": "8888",
            "slurm_job_id": "4242",
        }
    ).superseded is True

    # tests/test_jobs_v2.py:3323-3325
    scoped = load_submission_model(
        {"target": "other-target", "pool_id": "other-pool"}
    )
    assert scoped.target == "other-target"

    # tests/test_headless_workspace.py:303-311
    assert load_ready_model(
        {
            "generation": 0,
            "slurm_job_id": "123",
            "node": "node1",
            "container_endpoint": "127.0.0.1:4000",
            "relay_endpoint": "127.0.0.1:5000",
        }
    ).relay_endpoint == "127.0.0.1:5000"


def test_response_fixtures_from_mcp_and_gateway_tests_validate() -> None:
    # tests/test_mcp_server.py:49-54 and :59-68
    assert parse_response(
        FileStatEntry, {"path": "/remote", "type": "directory"}
    ).type == "directory"
    assert parse_response(
        FileStatEntry, {"path": "/remote/a", "type": "file", "size": 3}
    ).size == 3
    listing = parse_response(
        FileListResponse,
        {
            "path": "/remote",
            "entries": [
                {
                    "name": "a",
                    "path": "/remote/a",
                    "type": "file",
                }
            ],
        },
    )
    assert listing.entries[0].name == "a"
    # tests/test_mcp_server.py:456
    assert parse_response(FileListResponse, {"entries": []}).entries == []

    # tests/test_mcp_server.py:259, :296, :302, :1410-1414
    assert parse_response(
        JobView, {"job_id": "J7", "state": "pending"}
    ).job_id == "J7"
    assert parse_response(JobListResponse, {"jobs": []}).jobs == []
    assert parse_response(
        JobView, {"job_id": "J7", "state": "ready"}
    ).state == "ready"
    started = parse_response(
        JobView,
        {
            "job_id": "J1",
            "state": "pending",
            "resources": {"nodes": 3},
        },
    )
    resources = started.resources
    assert resources is not None and resources.nodes == 3

    # tests/test_mcp_server.py:684-688 (shared route response; job ignored).
    shared_route = parse_response(
        TargetItem,
        {
            "name": "rosi",
            "state": "connected",
            "job": {"job_id": "S1", "state": "pending"},
        },
    )
    assert shared_route.state == "connected"

    # tests/test_mcp_server.py:1001-1011 (diagnose response).
    diagnose = parse_response(
        SlurmDiagnoseRow,
        {
            "job_id": "J7",
            "state": "PENDING",
            "reason": "Resources",
            "estimated_start": None,
            "observed_at": "2026-12-17T12:01:00Z",
            "suggestion": "Wait for capacity; do not resubmit automatically.",
            "unavailable": False,
            "stale": False,
        },
    )
    assert diagnose.state == "PENDING"

    # tests/test_mcp_server.py:815, :1158-1163
    assert parse_response(
        SlurmInspectPage, {"operation": "partitions", "rows": []}
    ).operation == "partitions"
    status = parse_response(
        TargetItem,
        {
            "name": "rosi",
            "state": "connected",
            "slurm_capabilities": {
                "operations": ["INSPECT"],
                "queue_profiles": ["short"],
            },
        },
    )
    assert status.name == "rosi"
    assert "slurm_capabilities" not in status.model_dump()

    # tests/test_gateway.py:1988-1990, :2016-2024, :2052-2065 and
    # tests/test_gateway_v2.py:998-1000 (public target status shape).
    gateway_status = parse_response(
        TargetItem,
        {
            "name": "hal",
            "state": "connected",
            "active_route": "hal",
            "local_port": 2222,
            "last_error": None,
            "connected_since": "2026-01-01T00:00:00Z",
            "clients": 0,
            "needs_refresh": False,
            "provisioned_endpoint": None,
            "awaiting_factor": False,
            "resolved_plan": None,
            "resolved_overrides": {},
            "environment_of": None,
            "container_limits": None,
            "sharing": "exclusive",
            "node_info": ["GPU nvidia", "x86 CPU"],
            "agent": [{"agent": "opencode", "model": "GWen 3.5"}],
            "job_transport": None,
            "shared_job_id": None,
            "usage": {
                "target": {
                    "max_jobs": 1,
                    "effective_max_jobs": 1,
                    "used": 0,
                    "remaining": 1,
                },
                "queues": {
                    "q-v100": {
                        "max_jobs": 1,
                        "effective_max_jobs": 1,
                        "used": 0,
                        "remaining": 1,
                    }
                },
                "environments": {},
            },
            "effective_rights": {},
        },
    )
    assert gateway_status.node_info == ["GPU nvidia", "x86 CPU"]

    # Gateway _public_job shape (tests/test_gateway.py job endpoints and
    # tests/e2e/test_managed_lifecycle_e2e.py:88-90).
    public_job = parse_response(
        JobView,
        {
            "job_id": _JOB_ID,
            "target": "rosi",
            "kind": "own",
            "state": "ready",
            "slurm_job_id": "12345",
            "cluster": "cluster-a",
            "scheduler_state": "RUNNING",
            "root_mode": None,
            "base_digest": None,
            "home": None,
            "node": "node1",
            "container_endpoint": "127.0.0.1:4000",
            "generation": 1,
            "terminal_reason": None,
            "parameters": {},
            "created_at": 100.0,
            "updated_at": 101.0,
            "ready_at": 100.5,
            "terminal_at": None,
            "scheduler_running": True,
            "endpoint_published": True,
            "authenticated_ready": False,
            "detached": False,
            "readiness": {
                "scheduler_running": True,
                "endpoint_published": True,
                "authenticated_ready": False,
                "detached": False,
                "state": "ready",
            },
            "queue": "q-v100",
            "partition": "gpu",
            "walltime_minutes": 30,
            "plan_digest": "sha256:plan",
            "policy_revision": "rev-1",
            "resources": {
                "nodes": 1,
                "gpus": 1,
                "cpus": 12,
                "memory_mib": 75000,
            },
            "environment": "development",
            "deployment_id": "site/queues/q-v100/environments/development",
            "recipe_build_revision": "sha256:recipe",
            "requested_selectors": {},
        },
    )
    assert public_job.endpoint_published
    readiness = public_job.readiness
    assert readiness is not None and readiness.endpoint_published


# ---------------------------------------------------------------------------
# Secret non-disclosure
# ---------------------------------------------------------------------------


def test_secret_value_is_not_echoed_in_issue_messages() -> None:
    secret = "ghp_SUPERSECRETVALUE0123456789"
    payload = _valid_v3_payload()
    payload["host_key_adopted_fingerprint"] = secret
    issues = _assert_record_error(
        payload,
        loc="host_key_adopted_fingerprint",
        type_="value_error",
    )
    assert all(secret not in issue["msg"] for issue in issues)

    payload = _valid_v3_payload()
    payload["generation"] = "secret-" + "S" * 20
    issues = _assert_record_error(payload, loc="generation", type_="value_error")
    assert all("secret-" not in issue["msg"] for issue in issues)


# ---------------------------------------------------------------------------
# Gateway response envelopes and typed payloads
# ---------------------------------------------------------------------------


def test_success_envelope_accepts_object_and_rejects_non_object() -> None:
    envelope = parse_success_envelope({"jobs": [], "extra_field": 1})
    assert envelope.root == {"jobs": [], "extra_field": 1}
    with pytest.raises(BoundaryError) as excinfo:
        parse_success_envelope(["not", "an", "object"])
    assert excinfo.value.boundary == "gateway.response"
    issue = excinfo.value.issues[0]
    assert issue["loc"] == "" and issue["type"] == "not_a_mapping"


def test_error_envelope_flat_and_nested_contract() -> None:
    payload: dict[str, object] = {
        "code": "preset_locked",
        "message": "request conflicts with a locked preset value",
        "retry_after": 7,
        "path": "slurm.sbatch.time",
        "reason": "value_conflict",
        "correlation_id": "corr-1",
        "details": {"field": "slurm.sbatch.time"},
        "future_field": "ignored",
    }
    model = parse_gateway_error_envelope(payload)
    assert isinstance(model, GatewayErrorEnvelope)
    assert model.code == "preset_locked"
    assert model.message == "request conflicts with a locked preset value"
    assert model.retry_after == 7
    assert model.path == "slurm.sbatch.time"
    assert model.reason == "value_conflict"
    assert model.correlation_id == "corr-1"
    assert model.details == {"field": "slurm.sbatch.time"}
    assert "future_field" not in model.model_dump()

    nested = parse_gateway_error_envelope(
        {"error": {"code": "invalid_request", "message": "bad"}}
    )
    assert nested.code == "invalid_request" and nested.message == "bad"


def test_error_envelope_malformed_and_stable_codes() -> None:
    with pytest.raises(BoundaryError) as excinfo:
        parse_gateway_error_envelope({"message": "missing code"})
    issue = excinfo.value.issues[0]
    assert excinfo.value.boundary == "gateway.error"
    assert issue["loc"] == "code" and issue["type"] == "missing"

    with pytest.raises(BoundaryError) as excinfo:
        parse_gateway_error_envelope("not a mapping")
    issue = excinfo.value.issues[0]
    assert excinfo.value.boundary == "gateway.error"
    assert issue["loc"] == "" and issue["type"] == "not_a_mapping"

    for code in (
        "preset_locked",
        "rate_limited",
        "invalid_request",
        "not_found",
        "unauthorized",
        "operation_denied",
        "route_not_connected",
        "http_502",
    ):
        model = parse_gateway_error_envelope(
            {"code": code, "message": "m"}
        )
        assert model.code == code
        assert is_known_error_code(code)
    assert "preset_locked" in GATEWAY_ERROR_CODES
    assert "route_not_connected" in GATEWAY_ERROR_CODES
    assert is_known_error_code("route_not_connected")


def test_artifact_and_log_retrieval_views_parse() -> None:
    artifacts = parse_response(
        JobArtifactsView,
        {
            "job_id": _JOB_ID,
            "target": "rosi",
            "run_mode": "headless",
            "mount": "workspace",
            "path": "",
            "recursive": False,
            "entries": [
                {"path": "a.txt", "type": "file", "size": 3},
                {"path": "dir", "type": "directory", "size": None},
            ],
            "next_cursor": None,
            "truncated": False,
            "complete": True,
            "result": {"exit_code": 0},
        },
    )
    assert artifacts.entries[0].path == "a.txt"
    assert artifacts.entries[1].size is None
    assert isinstance(artifacts.entries[0], JobArtifactEntryView)
    page = parse_response(
        JobArtifactReadView,
        {
            "job_id": _JOB_ID,
            "target": "rosi",
            "run_mode": "headless",
            "mount": "workspace",
            "path": "a.txt",
            "size": 3,
            "offset": 0,
            "next_offset": 3,
            "eof": True,
            "complete": True,
            "truncated": False,
            "bytes_read": 3,
            "sha256": "b" * 64,
            "data_base64": "YWJj",
            "artifact_version": "c" * 64,
            "result": None,
        },
    )
    assert page.data_base64 == "YWJj"
    downloaded = parse_response(
        JobArtifactDownloadView,
        {
            "job_id": _JOB_ID,
            "target": "rosi",
            "mount": "workspace",
            "path": "a.txt",
            "local_path": "/tmp/a.txt",
            "size": 3,
            "bytes_written": 3,
            "sha256": "b" * 64,
            "complete": True,
            "truncated": False,
            "pages": 1,
            "result": None,
        },
    )
    assert downloaded.pages == 1
    legacy_logs = parse_response(
        JobLogsView,
        {
            "job_id": _JOB_ID,
            "target": "rosi",
            "run_mode": "headless",
            "available": True,
            "code": "",
            "stdout": "ok\n",
            "stderr": "",
            "result": None,
        },
    )
    assert legacy_logs.stdout == "ok\n"
    paged_logs = parse_response(
        JobLogsPageView,
        {
            "job_id": _JOB_ID,
            "target": "rosi",
            "run_mode": "headless",
            "available": True,
            "code": "",
            "paging": True,
            "offset": 0,
            "limit": 32768,
            "stdout": "ok\n",
            "stdout_offset": 0,
            "stdout_next_offset": 3,
            "stdout_size": 3,
            "stdout_eof": True,
            "stdout_complete": True,
            "stdout_truncated": False,
            "result": None,
        },
    )
    assert paged_logs.paging is True
    for code in (
        "job_not_started",
        "job_expired",
        "job_unavailable",
        "mount_not_selected",
        "artifact_not_found",
        "artifact_changed",
        "incomplete_binding",
        "target_mismatch",
        "unsupported_capability",
    ):
        assert code in GATEWAY_ERROR_CODES


def test_minimal_target_response_contract() -> None:
    assert "connected" not in TargetItem.model_fields
    assert "remaining_jobs" not in TargetItem.model_fields
    parsed = parse_response(
        TargetMinimalListResponse,
        {
            "targets": [
                {
                    "name": "hal",
                    "state": "connected",
                    "sharing": "exclusive",
                    "remaining_jobs": 3,
                    "connected": True,
                    "future_key": "ignored",
                },
                {
                    "name": "gpu03",
                    "state": "disconnected",
                    "sharing": None,
                    "remaining_jobs": None,
                    "connected": False,
                },
            ],
            "future_top": 1,
        },
    )
    first = parsed.targets[0]
    assert list(first.model_dump().keys()) == [
        "name",
        "state",
        "sharing",
        "remaining_jobs",
        "connected",
    ]
    assert first.model_dump() == {
        "name": "hal",
        "state": "connected",
        "sharing": "exclusive",
        "remaining_jobs": 3,
        "connected": True,
    }
    assert "future_key" not in first.model_dump()
    second = parsed.targets[1]
    assert second.remaining_jobs is None
    assert second.connected is False
    single = parse_response(
        TargetMinimalItem,
        {
            "name": "hal",
            "state": "connected",
            "sharing": "exclusive",
            "remaining_jobs": None,
            "connected": True,
        },
    )
    assert single.remaining_jobs is None


def test_typed_responses_and_unknown_key_tolerance() -> None:
    targets = parse_response(
        TargetListResponse,
        {
            "targets": [
                {
                    "name": "rosi",
                    "state": "connected",
                    "sharing": "exclusive",
                    "node_info": ["GPU"],
                    "agent": [{"agent": "a", "model": "m"}],
                    "clients": 1,
                    "future_key": True,
                }
            ],
            "future_top": 1,
        },
    )
    assert targets.targets[0].name == "rosi"
    assert targets.targets[0].sharing == "exclusive"
    assert "future_key" not in targets.targets[0].model_dump()

    job_payload: dict[str, object] = {
        "job_id": _JOB_ID,
        "target": "rosi",
        "kind": "own",
        "state": "ready",
        "slurm_job_id": "12345",
        "parameters": {"x": 1},
        "created_at": 10.0,
        "updated_at": 11.0,
        "readiness": {
            "scheduler_running": True,
            "endpoint_published": True,
            "authenticated_ready": False,
            "detached": False,
            "state": "ready",
        },
        "resources": {
            "nodes": 1,
            "gpus": 1,
            "cpus": 4,
            "memory_mib": 1024,
        },
        "workspace": {
            "scope": "private",
            "mode": "rw",
            "mount_path": "/computemcp/workspace",
        },
        "future_key": "ignored",
    }
    job = parse_response(JobView, job_payload)
    assert job.job_id == _JOB_ID and job.state == "ready"
    readiness = job.readiness
    assert readiness is not None
    assert readiness.scheduler_running
    assert "future_key" not in job.model_dump()

    jobs = parse_response(JobListResponse, {"jobs": [job_payload]})
    assert len(jobs.jobs) == 1 and jobs.jobs[0].job_id == _JOB_ID


def test_session_views_accept_foreground_completion_fields() -> None:
    session = parse_response(
        SessionView,
        {
            "session_id": "s1",
            "client": "c",
            "target": "rosi",
            "job_id": None,
            "closed": False,
            "exit_status": None,
            "buffered_bytes": 0,
            "running": None,
            "command_exit_status": None,
            "shell_integration": False,
            "future_key": True,
        },
    )
    assert session.running is None
    assert session.command_exit_status is None
    assert session.shell_integration is False
    assert "future_key" not in session.model_dump()

    read = parse_response(
        SessionReadView,
        {
            "session_id": "s1",
            "data": "",
            "encoding": "utf-8-replace",
            "closed": False,
            "running": False,
            "command_exit_status": 7,
            "shell_integration": True,
        },
    )
    assert read.data == ""
    assert read.text is None
    assert read.running is False
    assert read.command_exit_status == 7
    assert read.shell_integration is True

    cleaned = parse_response(
        SessionReadView,
        {
            "session_id": "s1",
            "data": "\x1b[31mready\x1b[0m",
            "encoding": "utf-8-replace",
            "text": "ready",
            "closed": False,
        },
    )
    assert cleaned.data == "\x1b[31mready\x1b[0m"
    assert cleaned.text == "ready"
    assert cleaned.encoding == "utf-8-replace"


def test_slurm_inspect_rows_and_file_entries() -> None:
    partition = parse_response(
        SinfoPartitionRow,
        {
            "partition": "gpu",
            "queues": ["gpu-h100"],
            "partition_state": "up",
            "partition_unavailable": False,
            "time_limit_minutes": 60,
            "time_limit_unlimited": False,
            "configured_node_count": 2,
            "total_nodes": 2,
            "idle_nodes": 1,
            "mixed_nodes": 0,
            "allocated_nodes": 1,
            "unavailable_nodes": 0,
            "unknown_nodes": 0,
            "total_cpus": 128,
            "total_gpus": 8,
            "total_memory_mib": 524288,
            "memory_complete": True,
            "heterogeneous": False,
            "features": ["gpu"],
            "node_shapes": [
                {
                    "cpus": 64,
                    "memory_mib": 262144,
                    "gpus": [{"type": "h100", "count": 4}],
                    "gpu_count": 4,
                    "features": ["gpu"],
                    "count": 2,
                }
            ],
            "future_key": "ignored",
        },
    )
    assert partition.partition == "gpu"
    assert partition.node_shapes[0].gpus[0].count == 4

    squeue = parse_response(
        SqueueJobRow,
        {
            "source": "squeue",
            "scheduler_id": "12345",
            "state": "RUNNING",
            "normalized_state": "running",
            "state_class": "running",
            "partition": "gpu",
            "job_name": "job",
            "user": "alice",
            "cpus": 4,
            "nodes": 1,
            "time": "00:05:00",
            "nodelist": "node1",
            "reason": None,
            "estimated_start": None,
            "comment": None,
            "managed_job_id": _JOB_ID,
            "cluster": "cluster-a",
        },
    )
    assert squeue.scheduler_id == "12345" and squeue.cpus == 4

    sacct = parse_response(
        SacctJobRow,
        {
            "source": "sacct",
            "scheduler_id": "12345",
            "state": "COMPLETED",
            "normalized_state": "terminal",
            "state_class": "terminal",
            "partition": "gpu",
            "account": None,
            "user": "alice",
            "elapsed": "00:05:00",
            "exit_code": "0:0",
            "start": "2026-01-01T00:00:00Z",
            "end": "2026-01-01T00:05:00Z",
            "submit": "2026-01-01T00:00:00Z",
            "job_name": "job",
            "comment": None,
            "managed_job_id": _JOB_ID,
            "cluster": "cluster-a",
            "node_list": "gpu[01-02,06]",
            "timed_out": True,
            "derived_exit_code": "1:2",
            "reason": "NodeFailure",
        },
    )
    assert sacct.state == "COMPLETED" and sacct.exit_code == "0:0"
    assert sacct.node_list == "gpu[01-02,06]"
    assert sacct.timed_out is True
    assert sacct.derived_exit_code == "1:2"
    assert sacct.reason == "NodeFailure"

    legacy_sacct = parse_response(
        SacctJobRow,
        {
            "source": "sacct",
            "scheduler_id": "12345",
            "state": "COMPLETED",
            "exit_code": "0:0",
        },
    )
    assert legacy_sacct.node_list is None
    assert legacy_sacct.timed_out is None
    assert legacy_sacct.derived_exit_code is None
    assert legacy_sacct.reason is None

    association = parse_response(
        SacctmgrAssociationRow,
        {
            "source": "sacctmgr",
            "user": "alice",
            "account": "acc",
            "partition": "gpu",
            "qos": None,
            "default_qos": "normal",
            "max_nodes": None,
            "max_nodes_unlimited": True,
        },
    )
    assert association.account == "acc" and association.max_nodes_unlimited

    diagnose = parse_response(
        SlurmDiagnoseRow,
        {
            "job_id": _JOB_ID,
            "state": "running",
            "reason": None,
            "estimated_start": None,
            "observed_at": "2026-01-01T00:00:00Z",
            "suggestion": "s",
            "unavailable": False,
            "stale": False,
            "queue": "q-v100",
            "environment": "dev",
        },
    )
    assert diagnose.job_id == _JOB_ID
    assert diagnose.state == "running" and diagnose.code is None

    # Unavailable diagnose payloads carry state=null (optional code); see
    # slurm_inspect._unavailable_diagnosis and gateway diagnose handler.
    unavailable_diagnose = parse_response(
        SlurmDiagnoseRow,
        {
            "job_id": _JOB_ID,
            "state": None,
            "reason": None,
            "estimated_start": None,
            "observed_at": None,
            "suggestion": "Job diagnostics are unavailable.",
            "unavailable": True,
            "stale": False,
            "code": "route_not_connected",
        },
    )
    assert unavailable_diagnose.state is None
    assert unavailable_diagnose.unavailable is True
    assert unavailable_diagnose.code == "route_not_connected"

    unavailable_without_code = parse_response(
        SlurmDiagnoseRow,
        {
            "job_id": _JOB_ID,
            "state": None,
            "suggestion": "Job diagnostics are unavailable.",
            "unavailable": True,
            "stale": False,
        },
    )
    assert unavailable_without_code.state is None
    assert unavailable_without_code.code is None

    page = parse_response(
        SlurmInspectPage,
        {
            "operation": "jobs",
            "observed_at": "2026-01-01T00:00:00Z",
            "stale": False,
            "policy_revision": "rev-1",
            "rows": [{"scheduler_id": "12345", "state": "RUNNING"}],
            "next_cursor": None,
            "unavailable": False,
            "zero_capacity": False,
            "incomplete": False,
        },
    )
    assert page.operation == "jobs" and len(page.rows) == 1

    stat = parse_response(
        FileStatEntry,
        {
            "path": "/tmp/file",
            "type": "file",
            "size": 12,
            "mode": "0o644",
            "uid": 1000,
            "gid": 1000,
            "mtime": 1700000000,
            "future_key": "ignored",
        },
    )
    assert stat.path == "/tmp/file" and stat.size == 12

    listing = parse_response(
        FileListResponse,
        {
            "path": "/tmp",
            "entries": [
                {
                    "name": "file",
                    "path": "/tmp/file",
                    "type": "file",
                    "size": 12,
                    "mode": "0o644",
                }
            ],
        },
    )
    assert listing.entries[0].name == "file"


def test_malformed_remote_payload_rejected_with_dotted_paths() -> None:
    with pytest.raises(BoundaryError) as excinfo:
        parse_response(JobView, ["not", "a", "mapping"])
    assert excinfo.value.boundary == "gateway.response"
    issue = excinfo.value.issues[0]
    assert issue["loc"] == "" and issue["type"] == "not_a_mapping"

    with pytest.raises(BoundaryError) as excinfo:
        parse_response(
            JobView,
            {"target": "rosi", "kind": "own", "state": "pending"},
        )
    assert excinfo.value.boundary == "gateway.response"
    assert any(
        item["loc"] == "job_id" and item["type"] == "missing"
        for item in excinfo.value.issues
    ), excinfo.value.issues

    secret = "ghp_REMOTESECRET0123456789"
    with pytest.raises(BoundaryError) as excinfo:
        parse_response(
            JobView,
            {
                "job_id": _JOB_ID,
                "target": "rosi",
                "kind": "own",
                "state": "pending",
                "generation": secret,
            },
        )
    issues = excinfo.value.issues
    assert any(
        item["loc"] == "generation" and item["type"] == "int_type"
        for item in issues
    ), issues
    assert all(secret not in item["msg"] for item in issues)

    with pytest.raises(BoundaryError) as excinfo:
        parse_response(
            SinfoPartitionRow,
            {"partition": "gpu", "total_nodes": "many"},
        )
    assert any(
        item["loc"] == "total_nodes" and item["type"] == "int_type"
        for item in excinfo.value.issues
    ), excinfo.value.issues
