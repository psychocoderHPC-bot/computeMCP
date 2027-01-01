# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Boundary models for gateway HTTP/JSON request bodies.

These models sit on the gateway receiving boundary.  They mirror the payload
shapes accepted by the handlers in ``gateway.py`` and perform pure validation
only: no filesystem, network, environment or authentication access.  Remote
paths and identifiers remain opaque.

Routes whose existing handler deliberately ignored unknown top-level keys
(``/v1/exec``, the session and file routes) use ``extra="ignore"`` so valid
existing workflows keep working.  Closed managed routes reject unknown keys.
The ``set``/``overrides``/``parameters`` override sources are mutually
exclusive where the gateway enforces that; SLURM inspection operations and
``sbatch-test`` draft-versus-queue payloads are discriminated unions.

Compatibility of loose existing coercions is intentional:

* ``exec`` ``timeout`` accepts ``null``/``""`` as the default and any finite
  JSON number (including ints) as seconds; ``exec`` ``env`` keeps the historical
  ``str(key) -> str(value)`` coercion.
* session ``read`` ``wait`` accepts ``null``/``""`` as ``0.0`` and ints as
  floats; it shares the MCP boundary's ``0 <= wait <= JOB_WAIT_MAX_TIMEOUT``
  bound, while session ``columns``/``rows``/``max_bytes`` remain strict
  integers.
* ``file chmod`` ``mode`` is passed through as JSON so ``files.parse_mode``
  keeps owning the octal parse and its existing transport error mapping.
"""

from __future__ import annotations

import math
from collections.abc import Mapping
from typing import (
    Annotated,
    Final,
    Literal,
    Self,
    TypeAlias,
    TypeGuard,
    cast,
)

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Discriminator,
    Field,
    JsonValue,
    RootModel,
    Tag,
    model_validator,
)

from ..config import (
    ConfigError,
    parse_duration_minutes_exact,
    validate_target_name,
)
from .base import ClosedRequest
from .mcp import (
    JOB_WAIT_MAX_TIMEOUT,
    AssociationSelector,
    DraftOverrides,
    PreviousDraftRef,
    SessionCwd,
    TestOverrides,
)

_DRAFT_ID_RE: Final[str] = r"^draft-[A-Za-z0-9_-]{16,96}$"
_SLURM_NULLABLE_FILTERS: Final[frozenset[str]] = frozenset(
    {"queue", "environment", "job_id", "partition", "cursor"}
)
_DRAFT_TEST_KEYS: Final[frozenset[str]] = frozenset({"draft_id", "revision"})
_QUEUE_TEST_KEYS: Final[frozenset[str]] = frozenset(
    {"queue", "environment", "walltime", "overrides"}
)


class _LegacyRequest(BaseModel):
    """Gateway request preserving the historical ignored-unknown-keys contract."""

    model_config = ConfigDict(
        extra="ignore",
        strict=True,
        validate_default=True,
        frozen=True,
    )


class _AliasedRequest(ClosedRequest):
    """Closed request whose wire keys use aliases (for hyphenated keys)."""

    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        validate_default=True,
        frozen=True,
        validate_by_alias=True,
        validate_by_name=False,
        serialize_by_alias=True,
    )


def _validate_target_name_value(value: str) -> str:
    try:
        validate_target_name(value)
    except ConfigError:
        raise ValueError("must be a valid target name") from None
    return value


def _validate_environment_name(value: str) -> str:
    if not value or "*" in value:
        raise ValueError("must be a valid environment name")
    try:
        return validate_target_name(value)
    except ConfigError:
        raise ValueError("must be a valid environment name") from None


def _validate_queue_alias(value: str) -> str:
    try:
        return validate_target_name(value)
    except ConfigError:
        raise ValueError("must be a valid queue alias") from None


def _validate_walltime(value: str) -> str:
    try:
        minutes = parse_duration_minutes_exact(value, where="walltime")
    except ConfigError:
        raise ValueError("invalid walltime") from None
    if minutes <= 0:
        raise ValueError("walltime must be positive")
    return value


def _finite_float(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("must be a finite number")
    try:
        result = float(value)
    except OverflowError:
        raise ValueError("must be a finite number") from None
    if not math.isfinite(result):
        raise ValueError("must be a finite number")
    return result


def _optional_json_number(value: object) -> float | None:
    if value is None or value == "":
        return None
    return _finite_float(value)


def _json_number_or_zero(value: object) -> float:
    if value is None or value == "":
        return 0.0
    return _finite_float(value)


def _coerce_optional_env(value: object) -> dict[str, str] | None:
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise ValueError("must be an object of strings")
    raw = cast(Mapping[object, object], value)
    return {str(key): str(item) for key, item in raw.items()}


def _validate_release_reason(value: str) -> str:
    if not value.strip() or "\x00" in value or "\r" in value:
        raise ValueError("operator release requires a bounded non-empty reason")
    return value


def _validate_scheduler_evidence(value: str) -> str:
    if "\x00" in value or "\r" in value:
        raise ValueError("invalid scheduler_evidence")
    return value


def _normalize_data_handles(value: object) -> list[str] | None:
    """Validate the explicit data selection at the gateway boundary.

    Omitted/null/empty selections normalize to no selected data; valid
    identifiers are returned in sorted order.  Invalid identifiers, duplicate
    entries, wrong types and selections above the contract bound are rejected.
    """
    if value is None:
        return None
    try:
        from .data import normalize_handles
    except ImportError as exc:  # pragma: no cover - contract module ships with gateway
        raise ValueError("data_handles are not supported") from exc
    try:
        normalized = normalize_handles(value)
    except (ValueError, TypeError) as exc:
        message = str(exc).strip().splitlines()[0] if str(exc).strip() else ""
        raise ValueError(message or "invalid data_handles") from exc
    if any(not item for item in normalized):
        raise ValueError("invalid data_handles")
    if not normalized:
        return None
    return list(normalized)


TargetName: TypeAlias = Annotated[str, AfterValidator(_validate_target_name_value)]
EnvironmentName: TypeAlias = Annotated[
    str, AfterValidator(_validate_environment_name)
]
QueueName: TypeAlias = Annotated[str, AfterValidator(_validate_queue_alias)]
WalltimeValue: TypeAlias = Annotated[str, AfterValidator(_validate_walltime)]
NonEmptyStr: TypeAlias = Annotated[str, Field(min_length=1)]
PositiveInt: TypeAlias = Annotated[int, Field(gt=0)]
NonNegativeInt: TypeAlias = Annotated[int, Field(ge=0)]
OptionalJsonNumber: TypeAlias = Annotated[
    float | None, BeforeValidator(_optional_json_number)
]
JsonNumberOrZero: TypeAlias = Annotated[
    float, BeforeValidator(_json_number_or_zero)
]
BoundedJsonNumberOrZero: TypeAlias = Annotated[
    float,
    BeforeValidator(_json_number_or_zero),
    Field(ge=0, le=JOB_WAIT_MAX_TIMEOUT, allow_inf_nan=False),
]
OptionalEnvMap: TypeAlias = Annotated[
    dict[str, str] | None, BeforeValidator(_coerce_optional_env)
]
ReleaseReason: TypeAlias = Annotated[
    str,
    Field(min_length=1, max_length=1024),
    AfterValidator(_validate_release_reason),
]
SchedulerEvidence: TypeAlias = Annotated[
    str,
    Field(max_length=2048),
    AfterValidator(_validate_scheduler_evidence),
]
DataHandles: TypeAlias = Annotated[
    list[str] | None,
    AfterValidator(_normalize_data_handles),
]

ScalarValue: TypeAlias = str | int | float | bool | None


def _is_mapping(value: object) -> TypeGuard[Mapping[object, object]]:
    return isinstance(value, Mapping)


class ManagedOverrides(_AliasedRequest):
    """Closed managed allocation override map preserving scalar JSON values.

    Known keys keep the caller's JSON scalar (including explicit null, bool,
    int and float) so the planner performs lock-aware validation and reports
    ``preset_locked`` instead of silently dropping values.  Mappings and lists
    are rejected here exactly like ``_parse_managed_overrides``.
    """

    nodes: ScalarValue = Field(default=None)
    gpus_per_node: ScalarValue = Field(default=None, alias="gpus-per-node")
    cpus_per_node: ScalarValue = Field(default=None, alias="cpus-per-node")
    mem_per_node: ScalarValue = Field(default=None, alias="mem-per-node")
    mode: ScalarValue = Field(default=None)
    constraint: ScalarValue = Field(default=None)
    exclude: ScalarValue = Field(default=None)
    nodelist: ScalarValue = Field(default=None)


class ManagedParameters(ClosedRequest):
    """Raw ``parameters`` wrapper accepted only as ``{"set": {...}}``."""

    set: ManagedOverrides


class WorkspaceMount(ClosedRequest):
    """Workspace selector for a private headless/preview job."""

    scope: Literal["private", "shared"]
    mode: Literal["ro", "rw"]


class ExecRequest(_LegacyRequest):
    """Body for ``POST /v1/exec`` (unknown legacy keys are ignored)."""

    target: NonEmptyStr
    command: str
    timeout: OptionalJsonNumber = None
    cwd: str | None = None
    stdin: str | None = None
    env: OptionalEnvMap = None
    job_id: NonEmptyStr | None = None


class ConnectRequest(ClosedRequest):
    """Legacy/documented connect body: one-time factor and allocation overrides."""

    factor: str | None = None
    set: ManagedOverrides | None = None


class RefreshRequest(ClosedRequest):
    """Refresh body: allocation overrides only; ``factor`` is not accepted."""

    set: ManagedOverrides | None = None


class TargetOpenRequest(ClosedRequest):
    """Target-open body: optional one-time factor and legacy overrides."""

    factor: str | None = None
    set: ManagedOverrides | None = None


class TargetsListQuery(ClosedRequest):
    """Query parameters for ``GET /v1/targets``."""

    detail: Literal["minimal", "full"] = Field(
        default="full",
        description="Response detail: 'full' (default) or 'minimal'.",
    )


class _ManagedOverridesBase(ClosedRequest):
    """Common managed request fields and exclusive override-source checks."""

    set: ManagedOverrides | None = None
    overrides: ManagedOverrides | None = None
    parameters: ManagedParameters | None = None
    environment: EnvironmentName | None = None
    root_mode: Literal["fakeroot", "clean"] | None = None
    clean_home: str | None = None
    data_handles: DataHandles = None

    @model_validator(mode="after")
    def _validate_override_sources(self) -> Self:
        present = [
            name
            for name in ("parameters", "overrides", "set")
            if name in self.model_fields_set
        ]
        if len(present) > 1:
            raise ValueError("conflicting override sources are not permitted")
        if present:
            values: dict[str, object] = {
                "parameters": self.parameters,
                "overrides": self.overrides,
                "set": self.set,
            }
            if values[present[0]] is None:
                raise ValueError(
                    "override source must be an object of override values"
                )
        return self


class TargetSharedRequest(_ManagedOverridesBase):
    """Managed target-shared body; queue/walltime/factor are not accepted."""


class TargetSbatchRequest(_ManagedOverridesBase):
    """Managed target-sbatch body with optional headless/workspace fields."""

    queue: str | None = None
    walltime: str | None = None
    request_id: NonEmptyStr | None = None
    run_mode: Literal["interactive", "headless"] | None = None
    prepared_sandbox: bool | None = None
    command: str | list[str] | None = None
    env: dict[str, str] | None = None
    cwd: str | None = None
    workspace: WorkspaceMount | None = None


class PreviewRequest(_ManagedOverridesBase):
    """Managed preview body; shared jobs reject run/workspace fields."""

    queue: str | None = None
    walltime: str | None = None
    kind: Literal["private", "shared"] = "private"
    run_mode: Literal["interactive", "headless"] | None = None
    prepared_sandbox: bool | None = None
    command: str | list[str] | None = None
    env: dict[str, str] | None = None
    cwd: str | None = None
    workspace: WorkspaceMount | None = None

    @model_validator(mode="after")
    def _validate_shared_run_fields(self) -> Self:
        if self.kind == "shared":
            if self.prepared_sandbox:
                raise ValueError(
                    "prepared_sandbox is only permitted for private jobs"
                )
            for name in (
                "run_mode",
                "prepared_sandbox",
                "command",
                "env",
                "cwd",
                "workspace",
            ):
                if name in self.model_fields_set:
                    raise ValueError(
                        "run/workspace fields are not permitted for shared jobs"
                    )
        return self


class StopRequest(ClosedRequest):
    """Target stop takes no structured body fields."""


# -- SLURM inspection --------------------------------------------------------


def _strip_null_slurm_filters(value: object) -> object:
    if not _is_mapping(value):
        return value
    cleaned: dict[object, object] = {}
    for key, item in value.items():
        if (
            isinstance(key, str)
            and key in _SLURM_NULLABLE_FILTERS
            and item is None
        ):
            continue
        cleaned[key] = item
    return cleaned


class _SlurmBaseRequest(ClosedRequest):
    environment: EnvironmentName | None = None
    cursor: str | None = None


class _SlurmQueueScopedRequest(_SlurmBaseRequest):
    queue: str | None = None


class _SlurmJobScopedRequest(_SlurmBaseRequest):
    job_id: str


class _SlurmPartitionScopedRequest(_SlurmBaseRequest):
    partition: str | None = None


SlurmOperation: TypeAlias = Literal[
    "partitions",
    "jobs",
    "accounting",
    "diagnose",
    "discover_partitions",
    "own_associations",
    "nodes",
]


class SlurmPartitionsRequest(_SlurmQueueScopedRequest):
    operation: Literal["partitions"]


class SlurmJobsRequest(_SlurmQueueScopedRequest):
    operation: Literal["jobs"]


class SlurmAccountingRequest(_SlurmJobScopedRequest):
    operation: Literal["accounting"]


class SlurmDiagnoseRequest(_SlurmJobScopedRequest):
    operation: Literal["diagnose"]


class SlurmDiscoverPartitionsRequest(_SlurmPartitionScopedRequest):
    operation: Literal["discover_partitions"]


class SlurmOwnAssociationsRequest(_SlurmPartitionScopedRequest):
    operation: Literal["own_associations"]


class SlurmNodesRequest(_SlurmBaseRequest):
    queue: str
    operation: Literal["nodes"]


SlurmPayload: TypeAlias = Annotated[
    SlurmPartitionsRequest
    | SlurmJobsRequest
    | SlurmAccountingRequest
    | SlurmDiagnoseRequest
    | SlurmDiscoverPartitionsRequest
    | SlurmOwnAssociationsRequest
    | SlurmNodesRequest,
    Field(discriminator="operation"),
]


class GatewaySlurmRequest(RootModel[SlurmPayload]):
    """Closed SLURM inspection request with per-operation filters."""

    model_config = ConfigDict(
        strict=True, validate_default=True, frozen=True
    )

    @model_validator(mode="before")
    @classmethod
    def _drop_null_filters(cls, value: object) -> object:
        return _strip_null_slurm_filters(value)

    @property
    def operation(self) -> SlurmOperation:
        return self.root.operation

    @property
    def environment(self) -> str | None:
        return self.root.environment

    @property
    def cursor(self) -> str | None:
        return self.root.cursor

    @property
    def queue(self) -> str | None:
        if isinstance(
            self.root,
            (SlurmPartitionsRequest, SlurmJobsRequest, SlurmNodesRequest),
        ):
            return self.root.queue
        return None

    @property
    def job_id(self) -> str | None:
        if isinstance(
            self.root,
            (SlurmAccountingRequest, SlurmDiagnoseRequest),
        ):
            return self.root.job_id
        return None

    @property
    def partition(self) -> str | None:
        if isinstance(
            self.root,
            (
                SlurmDiscoverPartitionsRequest,
                SlurmOwnAssociationsRequest,
            ),
        ):
            return self.root.partition
        return None


# -- sbatch-test -------------------------------------------------------------


class DraftTestRequest(ClosedRequest):
    """Draft selector for ``POST /v1/targets/{target}/sbatch-test``."""

    draft_id: Annotated[str, Field(pattern=_DRAFT_ID_RE)]
    revision: PositiveInt


class QueueTestRequest(ClosedRequest):
    """Queue selector for ``POST /v1/targets/{target}/sbatch-test``."""

    queue: QueueName
    environment: EnvironmentName | None = None
    walltime: WalltimeValue | None = None
    overrides: TestOverrides | None = None


def _sbatch_test_tag(value: object) -> str:
    if isinstance(value, DraftTestRequest):
        return "draft"
    if isinstance(value, QueueTestRequest):
        return "queue"
    if _is_mapping(value):
        keys = set(value.keys())
        has_draft = not _DRAFT_TEST_KEYS.isdisjoint(keys)
        has_queue = not _QUEUE_TEST_KEYS.isdisjoint(keys)
        if has_draft and not has_queue:
            return "draft"
        if has_queue and not has_draft:
            return "queue"
    return "__invalid__"


SbatchTestPayload: TypeAlias = Annotated[
    Annotated[DraftTestRequest, Tag("draft")]
    | Annotated[QueueTestRequest, Tag("queue")],
    Discriminator(_sbatch_test_tag),
]


class SbatchTestRequest(RootModel[SbatchTestPayload]):
    """Discriminated draft-versus-queue ``sbatch-test`` request."""

    model_config = ConfigDict(
        strict=True, validate_default=True, frozen=True
    )

    @property
    def draft_id(self) -> str | None:
        if isinstance(self.root, DraftTestRequest):
            return self.root.draft_id
        return None

    @property
    def revision(self) -> int | None:
        if isinstance(self.root, DraftTestRequest):
            return self.root.revision
        return None

    @property
    def queue(self) -> str | None:
        if isinstance(self.root, QueueTestRequest):
            return self.root.queue
        return None

    @property
    def environment(self) -> str | None:
        if isinstance(self.root, QueueTestRequest):
            return self.root.environment
        return None

    @property
    def walltime(self) -> str | None:
        if isinstance(self.root, QueueTestRequest):
            return self.root.walltime
        return None

    @property
    def overrides(self) -> TestOverrides | None:
        if isinstance(self.root, QueueTestRequest):
            return self.root.overrides
        return None


# -- jobs --------------------------------------------------------------------


class JobCancelRequest(ClosedRequest):
    """Job cancel takes no structured body fields."""


class JobDetachRequest(ClosedRequest):
    """Job detach takes no structured body fields."""


class JobReleaseRequest(ClosedRequest):
    """Operator release body."""

    reason: ReleaseReason
    scheduler_evidence: SchedulerEvidence | None = None
    confirm_absent: bool = False


class JobDiagnoseRequest(ClosedRequest):
    """Job diagnose body."""

    environment: EnvironmentName | None = None


# -- sessions ----------------------------------------------------------------


class SessionCreateRequest(_LegacyRequest):
    """PTY session creation body (unknown legacy keys are ignored)."""

    target: NonEmptyStr
    cwd: SessionCwd | None = None
    columns: int = 160
    rows: int = 50
    job_id: NonEmptyStr | None = None


class SessionWriteRequest(_LegacyRequest):
    """PTY session write body (implicit empty input matches the handler)."""

    data: str = ""
    job_id: NonEmptyStr | None = None


class SessionReadRequest(_LegacyRequest):
    """PTY session read body."""

    max_bytes: NonNegativeInt = 0
    wait: BoundedJsonNumberOrZero = 0.0
    clean: bool = False
    job_id: NonEmptyStr | None = None


class SessionResizeRequest(_LegacyRequest):
    """PTY session resize body."""

    columns: int
    rows: int
    job_id: NonEmptyStr | None = None


# -- admin / drafts / enrollment --------------------------------------------


class ReloadRequest(ClosedRequest):
    """Reload takes no structured body fields."""


class DraftCreateRequest(ClosedRequest):
    """Closed draft creation body."""

    partition: str
    name: TargetName
    environment: EnvironmentName | None = None
    overrides: DraftOverrides | None = None
    walltime: WalltimeValue | None = None
    association: AssociationSelector | None = None
    association_confirmed: bool = False
    previous: NonEmptyStr | PreviousDraftRef | None = None


class DraftRevokeRequest(ClosedRequest):
    """Draft revocation takes no structured body fields."""


class DraftConfirmRequest(ClosedRequest):
    """Draft association confirmation body."""

    revision: PositiveInt | None = None


class EnrollCreateRequest(_LegacyRequest):
    """Unauthenticated enrollment request body.

    The historical handler ignores unknown keys but rejects ``admin`` even when
    its value is null; that presence check is preserved here.
    """

    client_id: TargetName
    targets: list[str] = Field(default_factory=list)
    label: str | None = None
    admin: JsonValue = Field(default=None, exclude=True)

    @model_validator(mode="after")
    def _reject_admin(self) -> Self:
        if "admin" in self.model_fields_set:
            raise ValueError(
                "'admin' cannot be requested or granted through enrollment"
            )
        return self


class EnrollApproveRequest(ClosedRequest):
    """Admin enrollment approval body with an explicit access tree."""

    access: dict[str, JsonValue]
    resource_limits: dict[str, JsonValue] | None = None


class EnrollDenyRequest(ClosedRequest):
    """Enrollment denial takes no structured body fields."""


class ClientRevokeRequest(ClosedRequest):
    """Client revocation body: the credential the administrator reviewed."""

    token_fingerprint: str = Field(pattern=r"^sha256:[0-9a-f]{12}$")


# -- files -------------------------------------------------------------------


class FileWriteRequest(_LegacyRequest):
    """File write body (unknown legacy keys are ignored)."""

    path: NonEmptyStr
    encoding: Literal["base64", "utf-8", "utf8"] | None = None
    content: str = ""
    job_id: NonEmptyStr | None = None


class FileMkdirRequest(_LegacyRequest):
    """Remote mkdir body (unknown legacy keys are ignored)."""

    path: NonEmptyStr
    job_id: NonEmptyStr | None = None


class FileRemoveRequest(_LegacyRequest):
    """Remote remove body (unknown legacy keys are ignored)."""

    path: NonEmptyStr
    job_id: NonEmptyStr | None = None


class FileRenameRequest(_LegacyRequest):
    """Remote rename body (unknown legacy keys are ignored)."""

    source: NonEmptyStr
    destination: NonEmptyStr
    job_id: NonEmptyStr | None = None


class FileChmodRequest(_LegacyRequest):
    """Remote chmod body (unknown legacy keys are ignored).

    ``mode`` stays an opaque JSON value because ``files.parse_mode`` owns the
    octal conversion and its historical ``SSHError`` (502) error mapping.
    """

    path: NonEmptyStr
    mode: JsonValue
    job_id: NonEmptyStr | None = None


__all__ = [
    "ClientRevokeRequest",
    "ConnectRequest",
    "DataHandles",
    "DraftConfirmRequest",
    "DraftCreateRequest",
    "DraftRevokeRequest",
    "DraftTestRequest",
    "EnrollApproveRequest",
    "EnrollCreateRequest",
    "EnrollDenyRequest",
    "ExecRequest",
    "FileChmodRequest",
    "FileMkdirRequest",
    "FileRemoveRequest",
    "FileRenameRequest",
    "FileWriteRequest",
    "GatewaySlurmRequest",
    "JobCancelRequest",
    "JobDetachRequest",
    "JobDiagnoseRequest",
    "JobReleaseRequest",
    "ManagedOverrides",
    "ManagedParameters",
    "PreviewRequest",
    "QueueTestRequest",
    "RefreshRequest",
    "ReloadRequest",
    "SbatchTestRequest",
    "SessionCreateRequest",
    "SessionReadRequest",
    "SessionResizeRequest",
    "SessionWriteRequest",
    "SlurmAccountingRequest",
    "SlurmDiagnoseRequest",
    "SlurmDiscoverPartitionsRequest",
    "SlurmJobsRequest",
    "SlurmNodesRequest",
    "SlurmOwnAssociationsRequest",
    "SlurmPartitionsRequest",
    "StopRequest",
    "TargetOpenRequest",
    "TargetSbatchRequest",
    "TargetSharedRequest",
    "TargetsListQuery",
    "WorkspaceMount",
]
