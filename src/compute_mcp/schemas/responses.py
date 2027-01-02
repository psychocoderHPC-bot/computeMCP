# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Typed models for gateway responses consumed by the MCP client.

The gateway has no wrapper envelope on success: ``GatewayClient.request`` in
``mcp_server.py`` returns the decoded JSON body directly (or ``{}`` for an
empty 2xx body). Errors use the structured body produced by
``gateway._structured_error`` / ``parse_gateway_error_payload``::

    {"code": "...", "message": "...", "retry_after": 7,
     "path": "...", "reason": "...", "correlation_id": "..."}

``parse_gateway_error_payload`` also accepts a nested ``{"error": {...}}``
object, so that legacy shape is modelled without changing the wire contract.
All response models ignore unknown keys so a newer gateway can add fields
without breaking an older MCP client.
"""

from collections.abc import Mapping
from typing import TypeAlias, TypeGuard, TypeVar, cast

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    RootModel,
    ValidationError,
)

from .base import BoundaryError, FieldIssue, field_issues

JsonObject: TypeAlias = dict[str, JsonValue]
Timestamp: TypeAlias = int | float

ModelT = TypeVar("ModelT", bound=BaseModel)


def _empty_inspect_rows() -> list[JsonObject]:
    return []


def _issue(path: str, code: str, msg: str) -> FieldIssue:
    return {"loc": path, "type": code, "msg": msg}


def _is_str_mapping(value: object) -> TypeGuard[Mapping[str, object]]:
    if not isinstance(value, Mapping):
        return False
    raw = cast(Mapping[object, object], value)
    return all(isinstance(key, str) for key in raw)


class _ResponseModel(BaseModel):
    """Receiving-boundary model: strict scalar types, extra keys ignored."""

    model_config = ConfigDict(
        extra="ignore",
        strict=True,
        validate_default=True,
        frozen=True,
    )


# ---------------------------------------------------------------------------
# Gateway success/error response contract
# ---------------------------------------------------------------------------

#: Stable error codes currently emitted by the gateway plus the transport and
#: middleware fallbacks used by ``parse_gateway_error_payload``/``_http_code_for``.
#: New codes are accepted as strings (forward compatibility); this set only
#: documents the stable vocabulary for callers and tests.
GATEWAY_ERROR_CODES: frozenset[str] = frozenset(
    {
        "invalid_request",
        "request_too_large",
        "operation_denied",
        "not_found",
        "plan_invalid",
        "preset_locked",
        "managed_settings_invalid",
        "managed_plan_invalid",
        "managed_binding_missing",
        "managed_binding_mismatch",
        "conflict",
        "headless_no_endpoint",
        "sandbox_busy",
        "stale_policy",
        "stale_draft",
        "draft_expired",
        "draft_revoked",
        "draft_invalidated",
        "draft_incomplete",
        "draft_limit_exceeded",
        "draft_revision_limit",
        "test_attempts_exhausted",
        "rate_limited",
        "rate_limit_unavailable",
        "unavailable",
        "timeout",
        "response_too_large",
        "unsupported",
        "raw_parameters_denied",
        "shared_create_denied",
        "request_id_conflict",
        "intent_mismatch",
        "plan_mismatch",
        "already_dispatched",
        "invalid_dispatch_token",
        "job_terminal",
        "job_not_found",
        "job_limit_exceeded",
        "queue_quota_exceeded",
        "preset_quota_exceeded",
        "environment_quota_exceeded",
        "unsupported_history",
        "pool_quota_exceeded",
        "partition_quota_exceeded",
        "client_quota_exceeded",
        "state_corrupt",
        "state_inconsistent",
        "state_write_failed",
        "pool_state_unpriced",
        "pool_missing",
        "rate_state_unavailable",
        "invalid_resources",
        "route_closed",
        "route_not_connected",
        "target_suspended",
        "unresolved_artifact",
        "digest_mismatch",
        "stale_revision",
        "duplicate_target",
        "duplicate_include",
        "confirmation_required",
        "invalid_fragment",
        "acl_not_in_fragment",
        "invalid_config",
        "invalid_target",
        "invalid_include_path",
        "symlink_rejected",
        "unsafe_permissions",
        "lock_busy",
        "validation_failed",
        "config_not_found",
        "expected_revision_required",
        "apply_failed",
        "shared_profile_conflict",
        "cluster_mismatch",
        "data_not_found",
        "data_access_denied",
        "data_grant_revoked",
        "data_source_missing",
        "data_source_not_directory",
        "data_source_changed",
        "data_source_unavailable",
        "data_source_protected",
        "data_source_invalid",
        "mount_path_conflict",
        "shared_data_access_conflict",
        "data_activation_timeout",
        "data_capability_missing",
        "request_state_conflict",
        "route_required",
        "invalid_regex",
        "invalid_cursor",
        "job_not_started",
        "job_expired",
        "job_unavailable",
        "mount_not_selected",
        "artifact_not_found",
        "artifact_changed",
        "incomplete_binding",
        "target_mismatch",
        "unsupported_capability",
        "path_invalid",
        "mount_unavailable",
        "logs_unavailable",
        "logs_not_created",
        "malformed_logs_response",
        # Middleware/parser fallbacks observed in gateway.py/mcp_server.py.
        "unauthorized",
        "transport_error",
        "error",
        "gateway_error",
        "gateway_unavailable",
        "submission_rejected",
        "submission_uncertain",
        "quota_exceeded",
        "admission_denied",
        "dispatch_denied",
    }
)


def is_known_error_code(code: str) -> bool:
    """Whether *code* is in the documented stable gateway vocabulary."""
    return code in GATEWAY_ERROR_CODES or code.startswith("http_")


class GatewaySuccessEnvelope(RootModel[JsonObject]):
    """A decoded 2xx gateway body.

    The gateway returns the payload object directly (or ``{}`` for an empty
    body), so this root model validates that the decoded body is a JSON object
    without introducing a wrapper key.
    """

    model_config = ConfigDict(strict=True, frozen=True)


class GatewayErrorEnvelope(_ResponseModel):
    """Structured gateway error body (flat form)."""

    code: str = Field(min_length=1, max_length=500)
    message: str
    retry_after: int | None = Field(default=None, ge=0)
    path: str | None = None
    reason: str | None = None
    correlation_id: str | None = None
    details: JsonObject | None = None


class GatewayNestedErrorEnvelope(_ResponseModel):
    """Parser-compatible nested error body ``{"error": {...}}``."""

    error: GatewayErrorEnvelope


def parse_response(
    model: type[ModelT],
    payload: object,
    boundary: str = "gateway.response",
) -> ModelT:
    """Validate a remote payload against *model*, mapping errors to BoundaryError."""
    if not _is_str_mapping(payload):
        raise BoundaryError(
            boundary,
            [
                _issue(
                    "",
                    "not_a_mapping",
                    "gateway response must be a JSON object",
                )
            ],
        )
    try:
        return model.model_validate(payload)
    except ValidationError as exc:
        raise BoundaryError(boundary, field_issues(exc)) from None


def parse_success_envelope(
    payload: object, boundary: str = "gateway.response"
) -> GatewaySuccessEnvelope:
    """Validate a successful gateway JSON body (must be an object)."""
    return parse_response(GatewaySuccessEnvelope, payload, boundary)


def parse_gateway_error_envelope(
    payload: object, boundary: str = "gateway.error"
) -> GatewayErrorEnvelope:
    """Validate a structured gateway error body (flat or nested)."""
    if not _is_str_mapping(payload):
        raise BoundaryError(
            boundary,
            [
                _issue(
                    "",
                    "not_a_mapping",
                    "gateway error response must be a JSON object",
                )
            ],
        )
    nested = payload.get("error")
    if isinstance(nested, Mapping):
        wrapper = parse_response(
            GatewayNestedErrorEnvelope, payload, boundary
        )
        return wrapper.error
    return parse_response(GatewayErrorEnvelope, payload, boundary)


# ---------------------------------------------------------------------------
# Targets
# ---------------------------------------------------------------------------


class TargetAgent(_ResponseModel):
    agent: str
    model: str


def _empty_target_agents() -> list[TargetAgent]:
    return []


class TargetContainerLimits(_ResponseModel):
    cpus: int | None = None
    memory_mib: int | None = None


class TargetItem(_ResponseModel):
    """One row of ``GET /v1/targets`` / one target status object."""

    name: str
    state: str
    enabled: bool = True
    active_route: str | None = None
    local_port: int | None = None
    last_error: str | None = None
    connected_since: str | None = None
    clients: int = 0
    needs_refresh: bool = False
    provisioned_endpoint: str | None = None
    awaiting_factor: bool = False
    resolved_plan: JsonObject | None = None
    resolved_overrides: JsonObject = Field(default_factory=dict)
    environment_of: str | None = None
    container_limits: TargetContainerLimits | None = None
    sharing: str | None = None
    node_info: list[str] = Field(default_factory=list)
    agent: list[TargetAgent] = Field(default_factory=_empty_target_agents)
    job_transport: str | None = None
    shared_job_id: str | None = None
    usage: JsonObject | None = None
    effective_rights: JsonObject = Field(default_factory=dict)


class TargetListResponse(_ResponseModel):
    targets: list[TargetItem]


class TargetMinimalItem(_ResponseModel):
    """One row of ``GET /v1/targets?detail=minimal``."""

    name: str
    state: str
    sharing: str | None
    remaining_jobs: int | None
    connected: bool


class TargetMinimalListResponse(_ResponseModel):
    targets: list[TargetMinimalItem]


# ---------------------------------------------------------------------------
# Jobs
# ---------------------------------------------------------------------------


class JobReadinessView(_ResponseModel):
    scheduler_running: bool
    endpoint_published: bool
    authenticated_ready: bool
    detached: bool | None = None
    state: str


class JobResourcesView(_ResponseModel):
    nodes: int | None = None
    gpus: int | None = None
    cpus: int | None = None
    memory_mib: int | None = None


class JobWorkspaceView(_ResponseModel):
    scope: str
    mode: str
    mount_path: str


class JobDataMountView(_ResponseModel):
    handle: str
    grant_id: str
    native_path: str
    mount_path: str
    access: str
    resource_revision: int
    grant_revision: int
    availability: str | None = None
    label: str | None = None


def _empty_data_mount_views() -> list[JobDataMountView]:
    return []


class JobView(_ResponseModel):
    """Caller-facing job record view from ``_public_job``.

    Only ``job_id`` and ``state`` are required: the existing MCP client and
    tests pass through minimal job objects with those two keys. All other
    fields from ``_public_job`` are typed when present.
    """

    job_id: str
    state: str
    target: str | None = None
    kind: str | None = None
    slurm_job_id: str | None = None
    cluster: str | None = None
    scheduler_state: str | None = None
    root_mode: str | None = None
    base_digest: str | None = None
    home: str | None = None
    node: str | None = None
    container_endpoint: str | None = None
    generation: int = 0
    terminal_reason: str | None = None
    failure_diagnostics: list[str] = Field(default_factory=list)
    parameters: JsonObject = Field(default_factory=dict)
    created_at: Timestamp | None = None
    updated_at: Timestamp | None = None
    ready_at: Timestamp | None = None
    terminal_at: Timestamp | None = None
    scheduler_running: bool = False
    endpoint_published: bool = False
    authenticated_ready: bool = False
    detached: bool = False
    readiness: JobReadinessView | None = None
    queue: str | None = None
    partition: str | None = None
    walltime_minutes: int | None = None
    plan_digest: str | None = None
    policy_revision: str | None = None
    resources: JobResourcesView | None = None
    environment: str | None = None
    deployment_id: str | None = None
    recipe_build_revision: str | None = None
    requested_selectors: JsonObject | None = None
    selector: str | None = None
    preset: str | None = None
    run_mode: str | None = None
    workspace: JobWorkspaceView | None = None
    data_handles: list[str] = Field(default_factory=list)
    data_mounts: list[JobDataMountView] = Field(
        default_factory=_empty_data_mount_views
    )
    owner: str | None = None


class JobListItem(JobView):
    """One row of ``GET /v1/jobs`` (same wire shape as job status)."""


class JobListResponse(_ResponseModel):
    jobs: list[JobListItem]


# ---------------------------------------------------------------------------
# PTY sessions
# ---------------------------------------------------------------------------


class SessionView(_ResponseModel):
    """Forward-compatible view of a session read/get/list record."""

    session_id: str
    client: str | None = None
    target: str | None = None
    job_id: str | None = None
    closed: bool | None = None
    exit_status: int | None = None
    buffered_bytes: int | None = None
    running: bool | None = None
    command_exit_status: int | None = None
    shell_integration: bool | None = None
    connection: str | None = None
    age: Timestamp | None = None
    idle: Timestamp | None = None


class SessionReadView(SessionView):
    """View of ``POST /v1/sessions/{session}/read`` (adds output fields)."""

    data: str | None = None
    encoding: str | None = None
    text: str | None = None


# ---------------------------------------------------------------------------
# Slurm inspection projections
# ---------------------------------------------------------------------------


class GpuEntry(_ResponseModel):
    type: str | None = None
    count: int


def _empty_gpu_entries() -> list[GpuEntry]:
    return []


class SinfoNodeShapeRow(_ResponseModel):
    cpus: int
    memory_mib: int | None = None
    gpus: list[GpuEntry] = Field(default_factory=_empty_gpu_entries)
    gpu_count: int
    features: list[str] = Field(default_factory=list)
    count: int


def _empty_node_shapes() -> list[SinfoNodeShapeRow]:
    return []


class SinfoPartitionRow(_ResponseModel):
    """Projected ``sinfo``/partition summary row produced by ``_aggregate_partitions``."""

    partition: str
    queues: list[str] = Field(default_factory=list)
    partition_state: str | None = None
    partition_unavailable: bool = False
    time_limit_minutes: int | None = None
    time_limit_unlimited: bool = False
    configured_node_count: int | None = None
    total_nodes: int = 0
    idle_nodes: int = 0
    mixed_nodes: int = 0
    allocated_nodes: int = 0
    unavailable_nodes: int = 0
    unknown_nodes: int = 0
    total_cpus: int = 0
    total_gpus: int = 0
    total_memory_mib: int | None = None
    memory_complete: bool = True
    heterogeneous: bool = False
    features: list[str] = Field(default_factory=list)
    node_shapes: list[SinfoNodeShapeRow] = Field(default_factory=_empty_node_shapes)
    queue_metadata: JsonObject | None = None


class SqueueJobRow(_ResponseModel):
    """Projected ``squeue`` row produced by ``_validate_job_record``."""

    scheduler_id: str
    state: str
    source: str | None = None
    normalized_state: str | None = None
    state_class: str | None = None
    partition: str | None = None
    job_name: str | None = None
    user: str | None = None
    cpus: int | None = None
    nodes: int | None = None
    time: str | None = None
    nodelist: str | None = None
    reason: str | None = None
    estimated_start: str | None = None
    comment: str | None = None
    managed_job_id: str | None = None
    cluster: str | None = None


class SacctJobRow(_ResponseModel):
    """Projected ``sacct`` accounting row."""

    scheduler_id: str
    state: str
    source: str | None = None
    normalized_state: str | None = None
    state_class: str | None = None
    partition: str | None = None
    account: str | None = None
    user: str | None = None
    elapsed: str | None = None
    exit_code: str | None = None
    start: str | None = None
    end: str | None = None
    submit: str | None = None
    job_name: str | None = None
    comment: str | None = None
    managed_job_id: str | None = None
    cluster: str | None = None
    node_list: str | None = None
    timed_out: bool | None = None
    derived_exit_code: str | None = None
    reason: str | None = None


class SacctmgrAssociationRow(_ResponseModel):
    """Projected ``sacctmgr`` own-association row."""

    user: str
    account: str
    source: str | None = None
    partition: str | None = None
    qos: str | None = None
    default_qos: str | None = None
    max_nodes: int | None = None
    max_nodes_unlimited: bool = False


class SlurmDiagnoseRow(_ResponseModel):
    """Projected ``jobs diagnose`` row."""

    job_id: str
    state: str | None = None
    reason: str | None = None
    estimated_start: str | None = None
    observed_at: str | None = None
    suggestion: str | None = None
    unavailable: bool = False
    stale: bool = False
    queue: str | None = None
    environment: str | None = None
    code: str | None = None


class SlurmInspectPage(_ResponseModel):
    """Paginated wrapper returned by the ``slurm`` inspection tool."""

    operation: str
    observed_at: str | None = None
    stale: bool = False
    policy_revision: str | None = None
    rows: list[JsonObject] = Field(default_factory=_empty_inspect_rows)
    next_cursor: str | None = None
    unavailable: bool = False
    zero_capacity: bool = False
    selection: JsonObject | None = None
    code: str | None = None
    incomplete: bool = False


# ---------------------------------------------------------------------------
# File stat/list payloads
# ---------------------------------------------------------------------------


class FileStatEntry(_ResponseModel):
    path: str
    type: str
    size: int | None = None
    mode: str | None = None
    uid: int | None = None
    gid: int | None = None
    mtime: Timestamp | None = None


class FileListEntry(_ResponseModel):
    name: str
    path: str
    type: str
    size: int | None = None
    mode: str | None = None


class FileListResponse(_ResponseModel):
    path: str | None = None
    entries: list[FileListEntry]


# ---------------------------------------------------------------------------
# Headless job artifact and log retrieval payloads
# ---------------------------------------------------------------------------


class JobArtifactEntryView(_ResponseModel):
    path: str
    type: str
    size: int | None = None


def _empty_artifact_entries() -> list[JobArtifactEntryView]:
    return []


class JobArtifactsView(_ResponseModel):
    job_id: str
    target: str
    run_mode: str
    mount: str
    path: str
    recursive: bool
    entries: list[JobArtifactEntryView] = Field(
        default_factory=_empty_artifact_entries
    )
    next_cursor: str | None = None
    truncated: bool
    complete: bool
    result: JsonObject | None = None


class JobArtifactReadView(_ResponseModel):
    job_id: str
    target: str
    run_mode: str
    mount: str
    path: str
    size: int
    offset: int
    next_offset: int
    eof: bool
    complete: bool
    truncated: bool
    bytes_read: int
    sha256: str
    data_base64: str
    artifact_version: str
    result: JsonObject | None = None


class JobArtifactDownloadView(_ResponseModel):
    job_id: str
    target: str
    mount: str
    path: str
    local_path: str
    size: int
    bytes_written: int
    sha256: str
    complete: bool
    truncated: bool
    pages: int
    result: JsonObject | None = None


class JobLogsView(_ResponseModel):
    job_id: str
    target: str
    run_mode: str
    state: str | None = None
    scheduler_state: str | None = None
    terminal_reason: str | None = None
    slurm_job_id: str | None = None
    available: bool = False
    code: str = ""
    failure_diagnostics: list[str] = Field(default_factory=list)
    stdout: str | None = None
    stderr: str | None = None
    stdout_present: bool | None = None
    stderr_present: bool | None = None
    stdout_truncated: bool | None = None
    stderr_truncated: bool | None = None
    result: JsonObject | None = None


class JobLogsPageView(JobLogsView):
    paging: bool | None = None
    offset: int | None = None
    limit: int | None = None
    stdout_offset: int | None = None
    stdout_next_offset: int | None = None
    stdout_size: int | None = None
    stdout_eof: bool | None = None
    stdout_complete: bool | None = None
    stderr_offset: int | None = None
    stderr_next_offset: int | None = None
    stderr_size: int | None = None
    stderr_eof: bool | None = None
    stderr_complete: bool | None = None
