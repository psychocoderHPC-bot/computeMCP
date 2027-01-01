# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Closed Pydantic v2 request models for the computeMCP MCP tools.

Every public MCP tool has one ``<ToolCamel>Request`` model.  Models reject
unknown keys, keep strict scalar types, preserve wire-visible omission versus
explicit ``null`` where the tool contract distinguishes them, and perform only
pure validation.  Remote paths, job/session identifiers, hosts and SLURM
resource strings remain opaque data: validators never touch the local
filesystem, environment, network or credentials.

Discriminated unions are used where selector combinations are mutually
exclusive: ``job_start``/``job_preview`` private versus shared jobs,
``job_test`` draft versus queue selectors, and the six closed ``slurm``
inspection operations.  The root union wrappers expose ``.root``; dumping a
root wrapper returns the flat wire object.
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Mapping
from typing import Annotated, Final, Literal, Self, TypeAlias, TypeGuard

from pydantic import (
    AfterValidator,
    BeforeValidator,
    ConfigDict,
    Discriminator,
    Field,
    JsonValue,
    RootModel,
    StrictBool,
    Tag,
    model_validator,
)

from ..config import (
    SESSION_CWD_MAX_BYTES,
    ConfigError,
    parse_duration_minutes_exact,
    parse_memory_mib_exact,
    validate_target_name,
)
from .base import ClosedRequest
from .. import placement as placement_module

JOB_WAIT_MAX_TIMEOUT: Final[float] = 86400.0
_PATH_SEGMENT_RE = re.compile(r"^[A-Za-z0-9_-][A-Za-z0-9_.-]{0,127}$")
_DRAFT_ID_RE = re.compile(r"^draft-[A-Za-z0-9_-]{16,96}$")
_DATA_HANDLE_RE = re.compile(r"^data_[A-Za-z0-9_-]{16,64}$")
ARTIFACT_MOUNT_RE: Final = re.compile(
    r"^(workspace|data_[A-Za-z0-9_-]{16,64})$"
)
ARTIFACT_CURSOR_MAX_CHARS: Final[int] = 4096
ARTIFACT_PATH_MAX_BYTES: Final[int] = 1024
ARTIFACT_PATH_COMPONENT_MAX_BYTES: Final[int] = 255
ARTIFACT_LIST_DEFAULT_LIMIT: Final[int] = 50
ARTIFACT_LIST_MIN_LIMIT: Final[int] = 1
ARTIFACT_LIST_MAX_LIMIT: Final[int] = 100
ARTIFACT_READ_DEFAULT_LIMIT: Final[int] = 65536
ARTIFACT_READ_MIN_LIMIT: Final[int] = 1
ARTIFACT_READ_MAX_LIMIT: Final[int] = 65536
JOB_LOG_PAGING_DEFAULT_LIMIT: Final[int] = 32768
JOB_LOG_PAGING_MIN_LIMIT: Final[int] = 4
JOB_LOG_PAGING_MAX_LIMIT: Final[int] = 32768
LOG_ANSI_CSI_MAX_BYTES: Final[int] = 1024
_ARTIFACT_BASE64URL_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_DATA_REQUEST_ID_RE = re.compile(r"^dreq_[A-Za-z0-9_-]{16,64}$")
_DATA_GRANT_ID_RE = re.compile(r"^dgrant_[A-Za-z0-9_-]{16,64}$")
_MAX_DATA_HANDLES: Final[int] = 32
_MAX_DATA_PATH_BYTES: Final[int] = 1024
_MAX_DATA_REASON_LENGTH: Final[int] = 2000
_MAX_DATA_LABEL_LENGTH: Final[int] = 128
_MAX_DATA_IDEMPOTENCY_KEY_LENGTH: Final[int] = 128
_MAX_DATA_CURSOR_LENGTH: Final[int] = 4096
_SLURM_NULLABLE_FILTERS: Final[frozenset[str]] = frozenset(
    {"queue", "environment", "job_id", "partition", "cursor"}
)
_DRAFT_TEST_KEYS: Final[frozenset[str]] = frozenset({"draft_id", "revision"})
_QUEUE_TEST_KEYS: Final[frozenset[str]] = frozenset(
    {"queue", "environment", "walltime", "overrides"}
)


def _validate_target_name(value: str) -> str:
    try:
        return validate_target_name(value)
    except ConfigError:
        raise ValueError("must be a valid target or alias name") from None


def _validate_queue_name(value: str) -> str:
    try:
        return validate_target_name(value)
    except ConfigError:
        raise ValueError("must be a valid queue alias") from None


def _validate_environment_name(value: str) -> str:
    try:
        return validate_target_name(value)
    except ConfigError:
        raise ValueError("must be a valid environment name") from None


def _validate_path_segment(value: str) -> str:
    if _PATH_SEGMENT_RE.fullmatch(value) is None:
        raise ValueError("must be a single path identifier")
    return value


def _validate_walltime(value: str) -> str:
    try:
        parse_duration_minutes_exact(value, where="walltime")
    except ConfigError:
        raise ValueError("invalid walltime") from None
    return value


def _validate_session_cwd(value: str) -> str:
    if len(value.encode("utf-8")) > SESSION_CWD_MAX_BYTES:
        raise ValueError(
            f"cwd must be at most {SESSION_CWD_MAX_BYTES} UTF-8 bytes"
        )
    return value


def _validate_data_text(value: str, what: str, max_length: int) -> str:
    if not value or len(value) > max_length:
        raise ValueError(f"{what} has an invalid length")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise ValueError(f"{what} contains control characters")
    return value


def _validate_data_path(value: str) -> str:
    if not value:
        raise ValueError("path has an invalid length")
    try:
        size = len(value.encode("utf-8"))
    except UnicodeEncodeError:
        raise ValueError("path must be valid UTF-8") from None
    if size > _MAX_DATA_PATH_BYTES:
        raise ValueError(
            f"path must be at most {_MAX_DATA_PATH_BYTES} UTF-8 bytes"
        )
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise ValueError("path contains control characters")
    return value


def _validate_data_reason(value: str) -> str:
    return _validate_data_text(
        value, "reason", _MAX_DATA_REASON_LENGTH
    )


def _validate_data_label(value: str) -> str:
    return _validate_data_text(value, "label", _MAX_DATA_LABEL_LENGTH)


def _validate_data_idempotency_key(value: str) -> str:
    return _validate_data_text(
        value, "request_id idempotency key", _MAX_DATA_IDEMPOTENCY_KEY_LENGTH
    )


def _validate_data_cursor(value: str) -> str:
    return _validate_data_text(value, "cursor", _MAX_DATA_CURSOR_LENGTH)


def _validate_artifact_mount(value: str) -> str:
    if ARTIFACT_MOUNT_RE.fullmatch(value) is None:
        raise ValueError("mount must be 'workspace' or a recorded data handle")
    return value


def _validate_artifact_relative_path(
    value: str, *, allow_empty: bool
) -> str:
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError("path must be valid UTF-8") from None
    if len(encoded) > ARTIFACT_PATH_MAX_BYTES:
        raise ValueError(
            f"path must be at most {ARTIFACT_PATH_MAX_BYTES} UTF-8 bytes"
        )
    for ch in value:
        code = ord(ch)
        if code == 0x5C:
            raise ValueError("path must not contain backslashes")
        if code < 0x20 or code == 0x7F:
            raise ValueError("path contains control characters")
        if unicodedata.category(ch) in ("Cs", "Cc", "Cf"):
            raise ValueError("path contains disallowed characters")
    if value == "":
        if allow_empty:
            return value
        raise ValueError("path must not be empty")
    if value.startswith("/") or value.endswith("/") or "//" in value:
        raise ValueError("path must be a canonical relative path")
    for part in value.split("/"):
        if part in ("", ".", ".."):
            raise ValueError("path contains an invalid component")
        if len(part.encode("utf-8")) > ARTIFACT_PATH_COMPONENT_MAX_BYTES:
            raise ValueError(
                "path component must be at most "
                f"{ARTIFACT_PATH_COMPONENT_MAX_BYTES} UTF-8 bytes"
            )
    return value


def _validate_artifact_path_allow_empty(value: str) -> str:
    return _validate_artifact_relative_path(value, allow_empty=True)


def _validate_artifact_path_non_empty(value: str) -> str:
    return _validate_artifact_relative_path(value, allow_empty=False)


def _validate_artifact_cursor(value: str) -> str:
    if (
        not value
        or len(value) > ARTIFACT_CURSOR_MAX_CHARS
        or _ARTIFACT_BASE64URL_RE.fullmatch(value) is None
    ):
        raise ValueError(
            f"cursor must be 1..{ARTIFACT_CURSOR_MAX_CHARS} base64url characters"
        )
    return value


def _validate_data_request_id(value: str) -> str:
    if not value:
        raise ValueError("request_id must be a non-empty string")
    if _DATA_REQUEST_ID_RE.fullmatch(value) is None:
        raise ValueError("request_id has an invalid format")
    return value


def _validate_data_grant_id(value: str) -> str:
    if not value:
        raise ValueError("grant_id must be a non-empty string")
    if _DATA_GRANT_ID_RE.fullmatch(value) is None:
        raise ValueError("grant_id has an invalid format")
    return value


def _validate_data_handles_field(value: object) -> list[str] | None:
    """Normalize optional job data_handles to a sorted, unique list or None."""
    if value is None:
        return None
    if not _is_object_list(value):
        raise ValueError("data_handles must be a list of strings or null")
    if len(value) > _MAX_DATA_HANDLES:
        raise ValueError(
            f"data_handles accepts at most {_MAX_DATA_HANDLES} handles"
        )
    handles: list[str] = []
    seen: set[str] = set()
    for item in value:
        if not isinstance(item, str) or not item:
            raise ValueError("data handle must be a non-empty string")
        if _DATA_HANDLE_RE.fullmatch(item) is None:
            raise ValueError("data handle has an invalid format")
        if item in seen:
            raise ValueError("duplicate data handle")
        seen.add(item)
        handles.append(item)
    if not handles:
        return None
    handles.sort()
    return handles


def _json_number_as_float(value: object) -> object:
    if isinstance(value, bool):
        raise ValueError("must be a finite number")
    if isinstance(value, int):
        try:
            return float(value)
        except OverflowError:
            raise ValueError("must be a finite number") from None
    return value


def _is_object_mapping(
    value: object,
) -> TypeGuard[Mapping[object, object]]:
    return isinstance(value, Mapping)


TargetName: TypeAlias = Annotated[str, AfterValidator(_validate_target_name)]
QueueName: TypeAlias = Annotated[str, AfterValidator(_validate_queue_name)]
EnvironmentName: TypeAlias = Annotated[
    str, AfterValidator(_validate_environment_name)
]
PathSegment: TypeAlias = Annotated[str, AfterValidator(_validate_path_segment)]
NonEmptyStr: TypeAlias = Annotated[str, Field(min_length=1)]
RemotePath: TypeAlias = Annotated[str, Field(min_length=1)]
SessionCwd: TypeAlias = Annotated[str, AfterValidator(_validate_session_cwd)]
WalltimeDuration: TypeAlias = Annotated[
    str, AfterValidator(_validate_walltime)
]
DataAccess: TypeAlias = Literal["ro", "rw"]
DataRequestStatus: TypeAlias = Literal[
    "pending", "approved", "denied", "cancelled", "all"
]
DataPath: TypeAlias = Annotated[str, AfterValidator(_validate_data_path)]
DataReason: TypeAlias = Annotated[str, AfterValidator(_validate_data_reason)]
DataLabel: TypeAlias = Annotated[str, AfterValidator(_validate_data_label)]
DataIdempotencyKey: TypeAlias = Annotated[
    str, AfterValidator(_validate_data_idempotency_key)
]
DataCursor: TypeAlias = Annotated[
    str, AfterValidator(_validate_data_cursor)
]
DataRequestId: TypeAlias = Annotated[
    str, AfterValidator(_validate_data_request_id)
]
DataGrantId: TypeAlias = Annotated[
    str, AfterValidator(_validate_data_grant_id)
]
DataLimit: TypeAlias = Annotated[int, Field(ge=1, le=200)]
ArtifactMount: TypeAlias = Annotated[
    str, AfterValidator(_validate_artifact_mount)
]
ArtifactRelativePath: TypeAlias = Annotated[
    str, AfterValidator(_validate_artifact_path_allow_empty)
]
ArtifactRelativePathNonEmpty: TypeAlias = Annotated[
    str, AfterValidator(_validate_artifact_path_non_empty)
]
ArtifactCursor: TypeAlias = Annotated[
    str, AfterValidator(_validate_artifact_cursor)
]
DataHandles: TypeAlias = Annotated[
    list[str] | None, BeforeValidator(_validate_data_handles_field)
]
# The gateway's ``files.parse_mode`` owns the octal grammar (including
# leading ``+`` and digit underscores) and its historical 502 error mapping,
# so the MCP boundary preserves the caller's string verbatim.
ChmodMode: TypeAlias = str
PositiveInt: TypeAlias = Annotated[int, Field(gt=0)]
NonNegativeInt: TypeAlias = Annotated[int, Field(ge=0)]
TerminalSize: TypeAlias = Annotated[int, Field(ge=1, le=1000)]
FiniteTimeout: TypeAlias = Annotated[
    float,
    BeforeValidator(_json_number_as_float),
    Field(allow_inf_nan=False),
]
BoundedWait: TypeAlias = Annotated[
    float,
    BeforeValidator(_json_number_as_float),
    Field(ge=0, le=JOB_WAIT_MAX_TIMEOUT, allow_inf_nan=False),
]


def _is_str_key_dict(value: object) -> TypeGuard[dict[str, object]]:
    # JSON Schema objects always have string keys; this guard narrows
    # validated schema dictionaries without inspecting arbitrary user values.
    return isinstance(value, dict)


def _is_object_list(value: object) -> TypeGuard[list[object]]:
    return isinstance(value, list)


def _schema_literal_values(
    schema: dict[str, object],
) -> list[object] | None:
    enum_values = schema.get("enum")
    if _is_object_list(enum_values):
        return list(enum_values)
    if "const" in schema:
        return [schema["const"]]
    return None


def _is_null_only_schema(schema: dict[str, object]) -> bool:
    return (
        schema.get("type") == "null"
        and "properties" not in schema
        and "enum" not in schema
        and "const" not in schema
    )


def _merge_property_schema(first: object, second: object) -> object:
    if first == second:
        return first
    if _is_str_key_dict(first) and _is_str_key_dict(second):
        first_literals = _schema_literal_values(first)
        second_literals = _schema_literal_values(second)
        if first_literals is not None and second_literals is not None:
            merged = dict(first)
            merged.pop("const", None)
            values: list[object] = []
            for item in (*first_literals, *second_literals):
                if item not in values:
                    values.append(item)
            merged["enum"] = values
            default = merged.get("default")
            if "default" in merged and default not in values:
                merged.pop("default", None)
            return merged
        if _is_null_only_schema(first) and not _is_null_only_schema(second):
            return second
        if _is_null_only_schema(second) and not _is_null_only_schema(first):
            return first
        return {"anyOf": [first, second]}
    return {"anyOf": [first, second]}


def _merge_union_schema(
    title: str,
    description: str | None,
    variants: tuple[type[ClosedRequest], ...],
    *,
    by_alias: bool | None,
) -> dict[str, object]:
    merged_properties: dict[str, object] = {}
    merged_defs: dict[str, object] = {}
    required_sets: list[set[str]] = []
    required_order: list[str] = []
    for variant in variants:
        raw_schema: object = variant.model_json_schema(by_alias=by_alias)
        if not _is_str_key_dict(raw_schema):
            continue
        raw_properties = raw_schema.get("properties")
        if _is_str_key_dict(raw_properties):
            for key, prop in raw_properties.items():
                if key in merged_properties:
                    merged_properties[key] = _merge_property_schema(
                        merged_properties[key], prop
                    )
                else:
                    merged_properties[key] = prop
        raw_defs = raw_schema.get("$defs")
        if _is_str_key_dict(raw_defs):
            merged_defs.update(raw_defs)
        raw_required = raw_schema.get("required")
        if _is_object_list(raw_required):
            names: list[str] = []
            for item in raw_required:
                if isinstance(item, str):
                    names.append(item)
            required_sets.append(set(names))
            if not required_order:
                required_order = names
    common_required: set[str] = set()
    if required_sets:
        common_required = set(required_sets[0])
        for names_set in required_sets[1:]:
            common_required &= names_set
    required = [
        name for name in required_order if name in common_required
    ]
    result: dict[str, object] = {
        "additionalProperties": False,
        "properties": merged_properties,
        "required": required,
        "title": title,
        "type": "object",
    }
    if merged_defs:
        result["$defs"] = merged_defs
    if description:
        result["description"] = description.strip()
    return result


class _AliasedClosedRequest(ClosedRequest):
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


def _reject_explicit_nulls(
    fields_set: set[str],
    values: tuple[tuple[str, str, object], ...],
) -> None:
    for field_name, wire_name, value in values:
        if field_name in fields_set and value is None:
            raise ValueError(f"override {wire_name!r} must not be null")


class Workspace(ClosedRequest):
    """Workspace mount selector for a private job: scope and access mode."""

    scope: Literal["private", "shared"] = Field(
        description=(
            "Workspace scope: private (owner only) or shared (requires "
            "shared-use)."
        )
    )
    mode: Literal["ro", "rw"] = Field(
        description="Read-only or read-write mount mode."
    )


class PreservedOverrides(ClosedRequest):
    """Closed allocation override map that preserves supplied value types.

    Known keys keep the caller's JSON value and type (including null, boolean,
    float and container values) so the gateway can perform lock-aware
    validation and report preset_locked instead of silently dropping values.
    """

    model_config = ConfigDict(
        extra="forbid",
        strict=True,
        validate_default=True,
        frozen=True,
        validate_by_alias=True,
        validate_by_name=False,
        serialize_by_alias=True,
    )

    nodes: JsonValue = Field(
        default=None,
        description="Requested node count override; value is forwarded as supplied.",
    )
    gpus_per_node: JsonValue = Field(
        default=None,
        alias="gpus-per-node",
        description="Requested GPUs-per-node override; forwarded as supplied.",
    )
    cpus_per_node: JsonValue = Field(
        default=None,
        alias="cpus-per-node",
        description="Requested CPUs-per-node override; forwarded as supplied.",
    )
    mem_per_node: JsonValue = Field(
        default=None,
        alias="mem-per-node",
        description="Requested memory-per-node override; forwarded as supplied.",
    )
    mode: JsonValue = Field(
        default=None,
        description="Requested allocation mode override; forwarded as supplied.",
    )
    constraint: JsonValue = Field(
        default=None,
        description=(
            "Native Slurm feature-expression placement filter override "
            "(subject to the optional queue placement policy); forwarded as "
            "supplied."
        ),
    )
    exclude: JsonValue = Field(
        default=None,
        description=(
            "Native Slurm hostlist placement filter excluding nodes "
            "(subject to the optional queue placement policy); forwarded as "
            "supplied."
        ),
    )
    nodelist: JsonValue = Field(
        default=None,
        description=(
            "Native Slurm hostlist placement filter requesting nodes "
            "(subject to the optional queue placement policy); forwarded as "
            "supplied."
        ),
    )


class DraftOverrides(_AliasedClosedRequest):
    """Closed typed allocation overrides for target draft generation."""

    nodes: PositiveInt | None = Field(
        default=None,
        description="Positive node count override.",
    )
    gpus_per_node: NonNegativeInt | None = Field(
        default=None,
        alias="gpus-per-node",
        description="Non-negative GPUs-per-node override.",
    )
    cpus_per_node: PositiveInt | None = Field(
        default=None,
        alias="cpus-per-node",
        description="Positive CPUs-per-node override.",
    )
    mem_per_node: PositiveInt | NonEmptyStr | None = Field(
        default=None,
        alias="mem-per-node",
        description="Positive memory quantity in whole MiB or a memory string such as 378000M.",
    )
    mode: Literal[
        "gpu-proportional", "cpu-proportional", "full", "exclusive"
    ] | None = Field(
        default=None,
        description="Allocation mode.",
    )

    @model_validator(mode="after")
    def _validate_draft_overrides(self) -> Self:
        _reject_explicit_nulls(
            self.model_fields_set,
            (
                ("nodes", "nodes", self.nodes),
                ("gpus_per_node", "gpus-per-node", self.gpus_per_node),
                ("cpus_per_node", "cpus-per-node", self.cpus_per_node),
                ("mem_per_node", "mem-per-node", self.mem_per_node),
                ("mode", "mode", self.mode),
            ),
        )
        return self


class TestOverrides(_AliasedClosedRequest):
    """Closed typed allocation overrides for scheduler test-only requests."""

    nodes: PositiveInt | None = Field(
        default=None,
        description="Positive node count override.",
    )
    gpus_per_node: NonNegativeInt | None = Field(
        default=None,
        alias="gpus-per-node",
        description="Non-negative GPUs-per-node override.",
    )
    cpus_per_node: PositiveInt | None = Field(
        default=None,
        alias="cpus-per-node",
        description="Positive CPUs-per-node override.",
    )
    mem_per_node: PositiveInt | NonEmptyStr | None = Field(
        default=None,
        alias="mem-per-node",
        description=(
            "Memory quantity in whole MiB or an exact whole-MiB memory string "
            "with K/M/G/T unit and optional i/B suffix."
        ),
    )
    mode: Literal[
        "gpu-proportional", "cpu-proportional", "full", "exclusive"
    ] | None = Field(
        default=None,
        description="Allocation mode.",
    )
    constraint: str | None = Field(
        default=None,
        description=(
            "Native Slurm feature-expression placement filter (subject to the "
            "selected queue placement policy)."
        ),
    )
    exclude: str | None = Field(
        default=None,
        description=(
            "Native Slurm hostlist placement filter excluding nodes (subject "
            "to the selected queue placement policy)."
        ),
    )
    nodelist: str | None = Field(
        default=None,
        description=(
            "Native Slurm hostlist placement filter requesting nodes (subject "
            "to the selected queue placement policy)."
        ),
    )

    @model_validator(mode="after")
    def _validate_test_overrides(self) -> Self:
        _reject_explicit_nulls(
            self.model_fields_set,
            (
                ("nodes", "nodes", self.nodes),
                ("gpus_per_node", "gpus-per-node", self.gpus_per_node),
                ("cpus_per_node", "cpus-per-node", self.cpus_per_node),
                ("mem_per_node", "mem-per-node", self.mem_per_node),
                ("mode", "mode", self.mode),
                ("constraint", "constraint", self.constraint),
                ("exclude", "exclude", self.exclude),
                ("nodelist", "nodelist", self.nodelist),
            ),
        )
        if self.mem_per_node is not None:
            try:
                parse_memory_mib_exact(
                    self.mem_per_node, where="override mem-per-node"
                )
            except ConfigError:
                raise ValueError(
                    "override 'mem-per-node' must resolve to a whole-MiB quantity"
                ) from None
        if self.constraint is not None:
            try:
                placement_module.validate_constraint_expression(
                    self.constraint, None, field="override constraint"
                )
            except placement_module.PlacementError:
                raise ValueError(
                    "override 'constraint' must be a valid placement filter"
                ) from None
        for key, value in (
            ("exclude", self.exclude),
            ("nodelist", self.nodelist),
        ):
            if value is None:
                continue
            try:
                placement_module.canonical_hostlist(
                    value, field=f"override {key}"
                )
            except placement_module.PlacementError:
                raise ValueError(
                    f"override {key!r} must be a valid placement filter"
                ) from None
        return self


class AssociationSelector(_AliasedClosedRequest):
    """Closed draft association selector.

    Exactly one of account/use-site-account and one of
    qos/use-site-qos must be selected.
    """

    account: NonEmptyStr | None = Field(
        default=None,
        description="Literal scheduler account name.",
    )
    qos: NonEmptyStr | None = Field(
        default=None,
        description="Literal scheduler QoS name.",
    )
    use_site_account: bool | None = Field(
        default=None,
        alias="use-site-account",
        description="Set to true to inherit the site account.",
    )
    use_site_qos: bool | None = Field(
        default=None,
        alias="use-site-qos",
        description="Set to true to inherit the site QoS.",
    )

    @model_validator(mode="after")
    def _validate_association(self) -> Self:
        account_given = self.account is not None
        site_account_given = "use_site_account" in self.model_fields_set
        if site_account_given and self.use_site_account is not True:
            raise ValueError("association 'use-site-account' must be true")
        if account_given and site_account_given:
            raise ValueError(
                "association must not set both 'account' and 'use-site-account'"
            )
        if not account_given and not site_account_given:
            raise ValueError(
                "association requires 'account' or 'use-site-account' = true"
            )
        qos_given = self.qos is not None
        site_qos_given = "use_site_qos" in self.model_fields_set
        if site_qos_given and self.use_site_qos is not True:
            raise ValueError("association 'use-site-qos' must be true")
        if qos_given and site_qos_given:
            raise ValueError(
                "association must not set both 'qos' and 'use-site-qos'"
            )
        if not qos_given and not site_qos_given:
            raise ValueError(
                "association requires 'qos' or 'use-site-qos' = true"
            )
        return self


class PreviousDraftRef(ClosedRequest):
    """Reference to an immutable prior draft revision."""

    draft_id: NonEmptyStr = Field(description="Prior draft identifier.")
    revision: PositiveInt | None = Field(
        default=None,
        description="Optional positive prior revision number.",
    )


class TargetsRequest(ClosedRequest):
    """List remote compute targets available to this Terok task."""

    detail: Literal["minimal", "full"] = Field(
        default="full",
        description=(
            "Response detail: 'full' (default) returns the complete target "
            "rows; 'minimal' returns only name, state, sharing, remaining_jobs "
            "and connected."
        ),
    )


class StatusRequest(ClosedRequest):
    """Get one target's state, route, clients, sharing, node_info and agent."""

    target: TargetName = Field(
        description="Physical target name only; preset aliases are denied for status inspection (403 operation_denied when granted, 404 otherwise)."
    )


class ExecRequest(ClosedRequest):
    """Run a short non-interactive command inside a remote container."""

    target: TargetName = Field(
        description="Physical target name or granted preset alias."
    )
    command: str = Field(
        description="Shell command string to run in the remote container."
    )
    cwd: str | None = Field(
        default=None,
        description="Working directory inside the container.",
    )
    timeout: FiniteTimeout | None = Field(
        default=None,
        description=(
            "Timeout in seconds. Omit to use the gateway's server.exec_timeout "
            "default (900). Any finite number is accepted with no tool-level upper "
            "bound; zero or negative values expire immediately. On timeout the "
            "gateway returns HTTP 502 plain text 'remote command timed out' and "
            "the MCP tool call fails; partial stdout/stderr is discarded, no "
            "exit_status is returned, and there is no resumable handle. Use "
            "persistent sessions or Slurm jobs for long-running commands."
        ),
    )
    env: dict[str, str] | None = Field(
        default=None,
        description="Extra environment variables exported to the remote shell.",
    )
    stdin: str | None = Field(
        default=None,
        description="Text piped to the command's standard input.",
    )
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Specific shared or owned job; omit for the target's shared job.",
    )


def _validate_private_run(
    *,
    run_mode: Literal["interactive", "headless"] | None,
    command: str | list[str] | None,
    env: dict[str, str] | None,
    cwd: str | None,
) -> None:
    if run_mode == "headless":
        if command is None:
            raise ValueError("headless jobs require command")
        if isinstance(command, str):
            if not command:
                raise ValueError("headless jobs require a non-empty command")
        elif not command:
            raise ValueError("headless jobs require a non-empty command")
    elif command is not None or env is not None or cwd is not None:
        raise ValueError("command, env and cwd require run_mode='headless'")


class DataRequestCreateRequest(ClosedRequest):
    """Create a pending operator-approved request for a research directory."""

    target: TargetName = Field(
        description="Physical target name or granted preset alias."
    )
    path: DataPath = Field(
        description=(
            "Native directory path on the target (at most 1024 UTF-8 bytes, "
            "no control characters)."
        )
    )
    access: DataAccess = Field(
        description="Explicit requested access mode: 'ro' or 'rw'."
    )
    reason: DataReason = Field(
        description="Reason for requesting access (bounded non-empty text)."
    )
    label: DataLabel | None = Field(
        default=None,
        description="Optional short label for the request.",
    )
    request_id: DataIdempotencyKey | None = Field(
        default=None,
        description=(
            "Optional idempotency key (1..128 characters), not the issued "
            "request identifier."
        ),
    )


class DataRequestsListRequest(ClosedRequest):
    """List this client's own data requests."""

    target: TargetName | None = Field(
        default=None,
        description="Optional target filter.",
    )
    status: DataRequestStatus = Field(
        default="pending",
        description=(
            "Request state filter: pending (default), approved, denied, "
            "cancelled or all."
        ),
    )
    cursor: DataCursor | None = Field(
        default=None,
        description="Opaque pagination cursor.",
    )
    limit: DataLimit | None = Field(
        default=None,
        description="Maximum items per page (1..200); omit for the gateway default.",
    )


class DataRequestStatusRequest(ClosedRequest):
    """Inspect one of this client's data requests, including its decision."""

    request_id: DataRequestId = Field(
        description="Data request identifier returned by computeMCP_data_request."
    )


class DataRequestCancelRequest(ClosedRequest):
    """Cancel one of this client's pending data requests."""

    request_id: DataRequestId = Field(
        description="Pending data request identifier."
    )
    reason: DataReason | None = Field(
        default=None,
        description="Optional cancellation reason.",
    )


class DataListRequest(ClosedRequest):
    """List active data resources accessible to this client on a target."""

    target: TargetName = Field(
        description="Physical target name or granted preset alias."
    )
    path: DataPath | None = Field(
        default=None,
        description="Optional exact native path filter.",
    )
    cursor: DataCursor | None = Field(
        default=None,
        description="Opaque pagination cursor.",
    )
    limit: DataLimit | None = Field(
        default=None,
        description="Maximum items per page (1..200); omit for the gateway default.",
    )


class DataResolveRequest(ClosedRequest):
    """Resolve a native path to an active data resource handle and container path."""

    target: TargetName = Field(
        description="Physical target name or granted preset alias."
    )
    path: DataPath = Field(
        description=(
            "Native path to resolve under approved roots (at most 1024 UTF-8 "
            "bytes, no control characters)."
        )
    )
    access: DataAccess = Field(
        description="Required access mode for the path: 'ro' or 'rw'."
    )


class DataReleaseRequest(ClosedRequest):
    """Relinquish one of this client's own data grants."""

    grant_id: DataGrantId = Field(
        description="Grant identifier returned by a data resource listing."
    )
    reason: DataReason | None = Field(
        default=None,
        description="Optional release reason.",
    )


class PrivateJobStartRequest(ClosedRequest):
    """Start or submit one private job on a target."""

    kind: Literal["private"] = Field(
        default="private",
        description="Job kind: private (default) or shared.",
    )
    target: TargetName = Field(
        description="Physical target name or granted locked preset alias."
    )
    overrides: PreservedOverrides | None = Field(
        default=None,
        description="Typed allocation overrides; unknown keys are rejected and known values are forwarded as supplied.",
    )
    root_mode: Literal["fakeroot", "clean"] | None = Field(
        default=None,
        description="Container root mode.",
    )
    clean_home: NonEmptyStr | None = Field(
        default=None,
        description="Home subdirectory selector for a private job.",
    )
    request_id: NonEmptyStr | None = Field(
        default=None,
        description="Idempotency key for submission.",
    )
    queue: NonEmptyStr | None = Field(
        default=None,
        description="Authorized managed queue alias on a config v2 target.",
    )
    environment: EnvironmentName | None = Field(
        default=None,
        description="Authorized queue-local environment name.",
    )
    walltime: NonEmptyStr | None = Field(
        default=None,
        description="Managed duration request in a SLURM wall-time format.",
    )
    run_mode: Literal["interactive", "headless"] | None = Field(
        default=None,
        description="Run mode: interactive or headless.",
    )
    prepared_sandbox: StrictBool | None = Field(
        default=None,
        description=(
            "Reuse the prepared fakeroot sandbox read-only with a per-job "
            "tmpfs overlay; private Apptainer jobs only."
        ),
    )
    command: str | list[str] | None = Field(
        default=None,
        description="Headless command as a shell string or argv list.",
    )
    env: dict[str, str] | None = Field(
        default=None,
        description="Headless environment variables.",
    )
    cwd: NonEmptyStr | None = Field(
        default=None,
        description="Headless working directory inside the container.",
    )
    workspace: Workspace | None = Field(
        default=None,
        description="Target-scoped workspace mount for private jobs.",
    )
    data_handles: DataHandles = Field(
        default=None,
        description=(
            "Explicit data resource handles (data_...) to mount; omitted, "
            "null or [] selects no data mounts. At most 32 unique handles; "
            "invalid handles and duplicates are rejected and the list is "
            "normalized to sorted order."
        ),
    )

    @model_validator(mode="after")
    def _validate_run_mode_fields(self) -> Self:
        _validate_private_run(
            run_mode=self.run_mode,
            command=self.command,
            env=self.env,
            cwd=self.cwd,
        )
        return self


class SharedJobStartRequest(ClosedRequest):
    """Get or create the target's single shared job on the pinned plan."""

    kind: Literal["shared"] = Field(
        description="Job kind: private (default) or shared."
    )
    target: TargetName = Field(
        description="Physical target name; preset aliases are denied for shared jobs."
    )
    overrides: PreservedOverrides | None = Field(
        default=None,
        description="Typed allocation overrides; unknown keys are rejected.",
    )
    environment: EnvironmentName | None = Field(
        default=None,
        description="Authorized queue-local environment name.",
    )
    clean_home: None = Field(
        default=None,
        description="Not accepted for shared jobs; explicit null is equivalent to omission.",
    )
    request_id: None = Field(
        default=None,
        description="Not accepted for shared jobs; explicit null is equivalent to omission.",
    )
    data_handles: DataHandles = Field(
        default=None,
        description=(
            "Explicit data resource handles (data_...) to mount; omitted, "
            "null or [] selects no data mounts. At most 32 unique handles; "
            "invalid handles and duplicates are rejected and the list is "
            "normalized to sorted order."
        ),
    )


def _job_kind_tag(value: object) -> str:
    if isinstance(
        value,
        (
            PrivateJobStartRequest,
            SharedJobStartRequest,
            PrivateJobPreviewRequest,
            SharedJobPreviewRequest,
        ),
    ):
        return value.kind
    if _is_object_mapping(value):
        kind = value.get("kind", "private")
        if kind == "private":
            return "private"
        if kind == "shared":
            return "shared"
    return "__invalid__"


JobStartPayload: TypeAlias = Annotated[
    Annotated[PrivateJobStartRequest, Tag("private")]
    | Annotated[SharedJobStartRequest, Tag("shared")],
    Discriminator(_job_kind_tag),
]


class JobStartRequest(RootModel[JobStartPayload]):
    """Request wrapper for computeMCP_job_start (private or shared)."""

    model_config = ConfigDict(
        strict=True, validate_default=True, frozen=True
    )

    @classmethod
    def model_json_schema(
        cls,
        by_alias: bool | None = None,
        ref_template: str = "#/$defs/{model}",
        schema_generator: type[object] | None = None,
        mode: Literal["validation", "serialization"] = "validation",
        *,
        union_format: Literal["any_of", "primitive_type_array"] = "any_of",
    ) -> dict[str, object]:
        _ = (ref_template, schema_generator, mode, union_format)
        return _merge_union_schema(
            cls.__name__,
            cls.__doc__,
            (PrivateJobStartRequest, SharedJobStartRequest),
            by_alias=by_alias,
        )

    @property
    def kind(self) -> Literal["private", "shared"]:
        return self.root.kind

    @property
    def target(self) -> str:
        return self.root.target

    @property
    def overrides(self) -> PreservedOverrides | None:
        return self.root.overrides

    @property
    def clean_home(self) -> str | None:
        return self.root.clean_home

    @property
    def request_id(self) -> str | None:
        return self.root.request_id

    @property
    def environment(self) -> str | None:
        return self.root.environment

    @property
    def root_mode(self) -> Literal["fakeroot", "clean"] | None:
        if isinstance(self.root, PrivateJobStartRequest):
            return self.root.root_mode
        return None

    @property
    def queue(self) -> str | None:
        if isinstance(self.root, PrivateJobStartRequest):
            return self.root.queue
        return None

    @property
    def walltime(self) -> str | None:
        if isinstance(self.root, PrivateJobStartRequest):
            return self.root.walltime
        return None

    @property
    def run_mode(self) -> Literal["interactive", "headless"] | None:
        if isinstance(self.root, PrivateJobStartRequest):
            return self.root.run_mode
        return None

    @property
    def prepared_sandbox(self) -> bool | None:
        if isinstance(self.root, PrivateJobStartRequest):
            return self.root.prepared_sandbox
        return None

    @property
    def command(self) -> str | list[str] | None:
        if isinstance(self.root, PrivateJobStartRequest):
            return self.root.command
        return None

    @property
    def env(self) -> dict[str, str] | None:
        if isinstance(self.root, PrivateJobStartRequest):
            return self.root.env
        return None

    @property
    def cwd(self) -> str | None:
        if isinstance(self.root, PrivateJobStartRequest):
            return self.root.cwd
        return None

    @property
    def workspace(self) -> Workspace | None:
        if isinstance(self.root, PrivateJobStartRequest):
            return self.root.workspace
        return None

    @property
    def data_handles(self) -> list[str] | None:
        return self.root.data_handles


class PrivateJobPreviewRequest(ClosedRequest):
    """Preview one private managed allocation without submitting it."""

    kind: Literal["private"] = Field(
        default="private",
        description="Job kind: private (default) or shared.",
    )
    target: TargetName = Field(
        description="Physical target name or granted locked preset alias."
    )
    queue: NonEmptyStr | None = Field(
        default=None,
        description="Authorized managed queue alias on a config v2 target.",
    )
    environment: EnvironmentName | None = Field(
        default=None,
        description="Authorized queue-local environment name.",
    )
    walltime: NonEmptyStr | None = Field(
        default=None,
        description="Managed duration request in a SLURM wall-time format.",
    )
    overrides: PreservedOverrides | None = Field(
        default=None,
        description="Typed allocation overrides; unknown keys are rejected and known values are forwarded as supplied.",
    )
    root_mode: Literal["fakeroot", "clean"] | None = Field(
        default=None,
        description="Container root mode.",
    )
    clean_home: NonEmptyStr | None = Field(
        default=None,
        description="Home subdirectory selector for a private job.",
    )
    run_mode: Literal["interactive", "headless"] | None = Field(
        default=None,
        description="Run mode: interactive or headless.",
    )
    prepared_sandbox: StrictBool | None = Field(
        default=None,
        description=(
            "Reuse the prepared fakeroot sandbox read-only with a per-job "
            "tmpfs overlay; private Apptainer jobs only."
        ),
    )
    command: str | list[str] | None = Field(
        default=None,
        description="Headless command as a shell string or argv list.",
    )
    env: dict[str, str] | None = Field(
        default=None,
        description="Headless environment variables.",
    )
    cwd: NonEmptyStr | None = Field(
        default=None,
        description="Headless working directory inside the container.",
    )
    workspace: Workspace | None = Field(
        default=None,
        description="Target-scoped workspace mount for private jobs.",
    )
    data_handles: DataHandles = Field(
        default=None,
        description=(
            "Explicit data resource handles (data_...) to mount; omitted, "
            "null or [] selects no data mounts. At most 32 unique handles; "
            "invalid handles and duplicates are rejected and the list is "
            "normalized to sorted order."
        ),
    )

    @model_validator(mode="after")
    def _validate_run_mode_fields(self) -> Self:
        _validate_private_run(
            run_mode=self.run_mode,
            command=self.command,
            env=self.env,
            cwd=self.cwd,
        )
        return self


class SharedJobPreviewRequest(ClosedRequest):
    """Preview the target's pinned shared allocation without reserving it."""

    kind: Literal["shared"] = Field(
        description="Job kind: private (default) or shared."
    )
    target: TargetName = Field(
        description="Physical target name; preset aliases are denied for shared preview."
    )
    overrides: PreservedOverrides | None = Field(
        default=None,
        description="Typed allocation overrides; unknown keys are rejected.",
    )
    environment: EnvironmentName | None = Field(
        default=None,
        description="Authorized queue-local environment name.",
    )
    clean_home: None = Field(
        default=None,
        description="Not accepted for shared jobs; explicit null is equivalent to omission.",
    )
    data_handles: DataHandles = Field(
        default=None,
        description=(
            "Explicit data resource handles (data_...) to mount; omitted, "
            "null or [] selects no data mounts. At most 32 unique handles; "
            "invalid handles and duplicates are rejected and the list is "
            "normalized to sorted order."
        ),
    )


JobPreviewPayload: TypeAlias = Annotated[
    Annotated[PrivateJobPreviewRequest, Tag("private")]
    | Annotated[SharedJobPreviewRequest, Tag("shared")],
    Discriminator(_job_kind_tag),
]


class JobPreviewRequest(RootModel[JobPreviewPayload]):
    """Request wrapper for computeMCP_job_preview (private or shared)."""

    model_config = ConfigDict(
        strict=True, validate_default=True, frozen=True
    )

    @classmethod
    def model_json_schema(
        cls,
        by_alias: bool | None = None,
        ref_template: str = "#/$defs/{model}",
        schema_generator: type[object] | None = None,
        mode: Literal["validation", "serialization"] = "validation",
        *,
        union_format: Literal["any_of", "primitive_type_array"] = "any_of",
    ) -> dict[str, object]:
        _ = (ref_template, schema_generator, mode, union_format)
        return _merge_union_schema(
            cls.__name__,
            cls.__doc__,
            (PrivateJobPreviewRequest, SharedJobPreviewRequest),
            by_alias=by_alias,
        )

    @property
    def kind(self) -> Literal["private", "shared"]:
        return self.root.kind

    @property
    def target(self) -> str:
        return self.root.target

    @property
    def overrides(self) -> PreservedOverrides | None:
        return self.root.overrides

    @property
    def clean_home(self) -> str | None:
        return self.root.clean_home

    @property
    def environment(self) -> str | None:
        return self.root.environment

    @property
    def root_mode(self) -> Literal["fakeroot", "clean"] | None:
        if isinstance(self.root, PrivateJobPreviewRequest):
            return self.root.root_mode
        return None

    @property
    def queue(self) -> str | None:
        if isinstance(self.root, PrivateJobPreviewRequest):
            return self.root.queue
        return None

    @property
    def walltime(self) -> str | None:
        if isinstance(self.root, PrivateJobPreviewRequest):
            return self.root.walltime
        return None

    @property
    def run_mode(self) -> Literal["interactive", "headless"] | None:
        if isinstance(self.root, PrivateJobPreviewRequest):
            return self.root.run_mode
        return None

    @property
    def prepared_sandbox(self) -> bool | None:
        if isinstance(self.root, PrivateJobPreviewRequest):
            return self.root.prepared_sandbox
        return None

    @property
    def command(self) -> str | list[str] | None:
        if isinstance(self.root, PrivateJobPreviewRequest):
            return self.root.command
        return None

    @property
    def env(self) -> dict[str, str] | None:
        if isinstance(self.root, PrivateJobPreviewRequest):
            return self.root.env
        return None

    @property
    def cwd(self) -> str | None:
        if isinstance(self.root, PrivateJobPreviewRequest):
            return self.root.cwd
        return None

    @property
    def workspace(self) -> Workspace | None:
        if isinstance(self.root, PrivateJobPreviewRequest):
            return self.root.workspace
        return None

    @property
    def data_handles(self) -> list[str] | None:
        return self.root.data_handles


def _strip_null_slurm_filters(value: object) -> object:
    if not _is_object_mapping(value):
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
    """Common fields for closed Slurm inspection operations."""

    target: TargetName = Field(
        description="Physical Slurm target name."
    )
    environment: EnvironmentName | None = Field(
        default=None,
        description="Optional queue-local environment filter.",
    )
    cursor: NonEmptyStr | None = Field(
        default=None,
        description="Opaque pagination cursor bound to the caller, filter and policy revision.",
    )


class _SlurmQueueScopedRequest(_SlurmBaseRequest):
    queue: NonEmptyStr | None = Field(
        default=None,
        description="Configured queue alias filter (never a physical partition name).",
    )


class _SlurmJobScopedRequest(_SlurmBaseRequest):
    job_id: NonEmptyStr = Field(
        description="Owned managed job identifier."
    )


class _SlurmPartitionScopedRequest(_SlurmBaseRequest):
    partition: NonEmptyStr | None = Field(
        default=None,
        description="Physical Slurm partition name or inventory selector.",
    )


_SLURM_OPERATION_DESCRIPTION = (
    "Closed read-only Slurm inspection operation: partitions, jobs, "
    "accounting, diagnose, discover_partitions, own_associations or nodes."
)


class SlurmPartitionsRequest(_SlurmQueueScopedRequest):
    operation: Literal["partitions"] = Field(
        description=_SLURM_OPERATION_DESCRIPTION
    )


class SlurmJobsRequest(_SlurmQueueScopedRequest):
    operation: Literal["jobs"] = Field(
        description=_SLURM_OPERATION_DESCRIPTION
    )


class SlurmAccountingRequest(_SlurmJobScopedRequest):
    operation: Literal["accounting"] = Field(
        description=_SLURM_OPERATION_DESCRIPTION
    )


class SlurmDiagnoseRequest(_SlurmJobScopedRequest):
    operation: Literal["diagnose"] = Field(
        description=_SLURM_OPERATION_DESCRIPTION
    )


class SlurmDiscoverPartitionsRequest(_SlurmPartitionScopedRequest):
    operation: Literal["discover_partitions"] = Field(
        description=_SLURM_OPERATION_DESCRIPTION
    )


class SlurmOwnAssociationsRequest(_SlurmPartitionScopedRequest):
    operation: Literal["own_associations"] = Field(
        description=_SLURM_OPERATION_DESCRIPTION
    )


class SlurmNodesRequest(_SlurmBaseRequest):
    queue: NonEmptyStr = Field(
        description="Configured queue alias selector (required for nodes)."
    )
    operation: Literal["nodes"] = Field(
        description=_SLURM_OPERATION_DESCRIPTION
    )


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


class SlurmRequest(RootModel[SlurmPayload]):
    """Request wrapper for one closed read-only computeMCP_slurm operation."""

    model_config = ConfigDict(
        strict=True, validate_default=True, frozen=True
    )

    @model_validator(mode="before")
    @classmethod
    def _drop_null_filters(cls, value: object) -> object:
        return _strip_null_slurm_filters(value)

    @classmethod
    def model_json_schema(
        cls,
        by_alias: bool | None = None,
        ref_template: str = "#/$defs/{model}",
        schema_generator: type[object] | None = None,
        mode: Literal["validation", "serialization"] = "validation",
        *,
        union_format: Literal["any_of", "primitive_type_array"] = "any_of",
    ) -> dict[str, object]:
        _ = (ref_template, schema_generator, mode, union_format)
        return _merge_union_schema(
            cls.__name__,
            cls.__doc__,
            (
                SlurmPartitionsRequest,
                SlurmJobsRequest,
                SlurmAccountingRequest,
                SlurmDiagnoseRequest,
                SlurmDiscoverPartitionsRequest,
                SlurmOwnAssociationsRequest,
                SlurmNodesRequest,
            ),
            by_alias=by_alias,
        )

    @property
    def target(self) -> str:
        return self.root.target

    @property
    def operation(self) -> Literal[
        "partitions",
        "jobs",
        "accounting",
        "diagnose",
        "discover_partitions",
        "own_associations",
        "nodes",
    ]:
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


class TargetDraftRequest(ClosedRequest):
    """Generate an offline immutable draft target from a physical partition."""

    source_target: TargetName = Field(
        description="Physical config v2 Slurm source target name."
    )
    partition: NonEmptyStr = Field(
        description="Physical source partition name."
    )
    name: TargetName = Field(
        description="Destination target name for the generated draft."
    )
    overrides: DraftOverrides | None = Field(
        default=None,
        description="Closed typed allocation overrides.",
    )
    environment: EnvironmentName | None = Field(
        default=None,
        description="Optional permitted source environment.",
    )
    walltime: NonEmptyStr | None = Field(
        default=None,
        description="Optional wall-time request in a SLURM duration format.",
    )
    association: AssociationSelector | None = Field(
        default=None,
        description="Closed association selector with account/site-account and qos/site-qos choices.",
    )
    previous: NonEmptyStr | PreviousDraftRef | None = Field(
        default=None,
        description="Prior draft id or {draft_id, revision} reference for a new immutable revision.",
    )


class DraftJobTestRequest(ClosedRequest):
    """Validate an existing draft revision with scheduler --test-only."""

    target: TargetName = Field(
        description="Physical target name."
    )
    draft_id: str = Field(
        pattern=_DRAFT_ID_RE.pattern,
        description="Immutable draft identifier.",
    )
    revision: PositiveInt = Field(
        description="Positive draft revision number.",
    )


class QueueJobTestRequest(ClosedRequest):
    """Validate a configured queue request with scheduler --test-only."""

    target: TargetName = Field(
        description="Physical target name."
    )
    queue: QueueName = Field(
        description="Configured queue alias."
    )
    environment: EnvironmentName | None = Field(
        default=None,
        description="Optional permitted queue-local environment name.",
    )
    walltime: WalltimeDuration | None = Field(
        default=None,
        description="Optional bounded wall time in a SLURM duration format.",
    )
    overrides: TestOverrides | None = Field(
        default=None,
        description="Closed typed allocation overrides.",
    )


def _job_test_tag(value: object) -> str:
    if isinstance(value, DraftJobTestRequest):
        return "draft"
    if isinstance(value, QueueJobTestRequest):
        return "queue"
    if _is_object_mapping(value):
        keys = set(value.keys())
        has_draft = not _DRAFT_TEST_KEYS.isdisjoint(keys)
        has_queue = not _QUEUE_TEST_KEYS.isdisjoint(keys)
        if has_draft and not has_queue:
            return "draft"
        if has_queue and not has_draft:
            return "queue"
    return "__invalid__"


JobTestPayload: TypeAlias = Annotated[
    Annotated[DraftJobTestRequest, Tag("draft")]
    | Annotated[QueueJobTestRequest, Tag("queue")],
    Discriminator(_job_test_tag),
]


class JobTestRequest(RootModel[JobTestPayload]):
    """Request wrapper for computeMCP_job_test (draft or queue selector)."""

    model_config = ConfigDict(
        strict=True, validate_default=True, frozen=True
    )

    @classmethod
    def model_json_schema(
        cls,
        by_alias: bool | None = None,
        ref_template: str = "#/$defs/{model}",
        schema_generator: type[object] | None = None,
        mode: Literal["validation", "serialization"] = "validation",
        *,
        union_format: Literal["any_of", "primitive_type_array"] = "any_of",
    ) -> dict[str, object]:
        _ = (ref_template, schema_generator, mode, union_format)
        return _merge_union_schema(
            cls.__name__,
            cls.__doc__,
            (DraftJobTestRequest, QueueJobTestRequest),
            by_alias=by_alias,
        )

    @property
    def target(self) -> str:
        return self.root.target

    @property
    def draft_id(self) -> str | None:
        if isinstance(self.root, DraftJobTestRequest):
            return self.root.draft_id
        return None

    @property
    def revision(self) -> int | None:
        if isinstance(self.root, DraftJobTestRequest):
            return self.root.revision
        return None

    @property
    def queue(self) -> str | None:
        if isinstance(self.root, QueueJobTestRequest):
            return self.root.queue
        return None

    @property
    def environment(self) -> str | None:
        if isinstance(self.root, QueueJobTestRequest):
            return self.root.environment
        return None

    @property
    def walltime(self) -> str | None:
        if isinstance(self.root, QueueJobTestRequest):
            return self.root.walltime
        return None

    @property
    def overrides(self) -> TestOverrides | None:
        if isinstance(self.root, QueueJobTestRequest):
            return self.root.overrides
        return None


class JobDiagnoseRequest(ClosedRequest):
    """Diagnose an owned managed job without cancelling or resubmitting it."""

    job_id: PathSegment = Field(
        description="Owned managed job identifier."
    )
    environment: EnvironmentName | None = Field(
        default=None,
        description="Optional queue-local environment filter for a readable managed job record (schema 3/4/5/6/7).",
    )


class JobListRequest(ClosedRequest):
    """List jobs visible to this client, optionally filtered by target."""

    target: TargetName | None = Field(
        default=None,
        description="Optional physical target or granted alias filter.",
    )


class JobStatusRequest(ClosedRequest):
    """Return one job's state, Slurm id and effective container settings."""

    job_id: PathSegment = Field(
        description="Managed job identifier."
    )


class JobArtifactsRequest(ClosedRequest):
    """List directories/files under a recorded headless job mount."""

    job_id: PathSegment = Field(
        description="Completed managed headless job identifier."
    )
    mount: ArtifactMount = Field(
        description="Recorded mount selector: 'workspace' or a data handle."
    )
    path: ArtifactRelativePath = Field(
        default="",
        description="Relative directory path inside the mount; empty is the root.",
    )
    recursive: bool = Field(
        default=False,
        description="Recursively list subdirectories up to the depth bound.",
    )
    cursor: ArtifactCursor | None = Field(
        default=None,
        description="Opaque pagination cursor returned by the previous page.",
    )
    limit: Annotated[
        int,
        Field(ge=ARTIFACT_LIST_MIN_LIMIT, le=ARTIFACT_LIST_MAX_LIMIT),
    ] = ARTIFACT_LIST_DEFAULT_LIMIT


class JobArtifactDownloadRequest(ClosedRequest):
    """Download one recorded headless job artifact file to a local path."""

    job_id: PathSegment = Field(
        description="Completed managed headless job identifier."
    )
    mount: ArtifactMount = Field(
        description="Recorded mount selector: 'workspace' or a data handle."
    )
    path: ArtifactRelativePathNonEmpty = Field(
        description="Relative file path inside the mount.",
    )
    local_path: NonEmptyStr = Field(
        description="Local destination path in this Terok container."
    )


class JobLogsRequest(ClosedRequest):
    """Return bounded Slurm stdout/stderr and result metadata for a headless job."""

    job_id: PathSegment = Field(
        description="Headless managed job identifier."
    )
    stream: Literal["both", "stdout", "stderr"] = Field(
        default="both",
        description="Selected output stream.",
    )
    offset: Annotated[int, Field(ge=0)] | None = Field(
        default=None,
        description="Raw log-file byte offset for paging mode.",
    )
    limit: Annotated[
        int,
        Field(
            ge=JOB_LOG_PAGING_MIN_LIMIT,
            le=JOB_LOG_PAGING_MAX_LIMIT,
        ),
    ] | None = Field(
        default=None,
        description="Raw-byte page bound per selected stream in paging mode.",
    )

    @model_validator(mode="after")
    def _require_offset_for_limit(self) -> Self:
        if self.limit is not None and self.offset is None:
            raise ValueError("limit requires offset")
        return self


class JobWaitRequest(ClosedRequest):
    """Wait until a job is ready or terminal, or the timeout elapses."""

    job_id: PathSegment = Field(
        description="Managed job identifier."
    )
    timeout: BoundedWait = Field(
        default=30.0,
        description="Finite wait deadline in seconds between 0 and 86400.",
    )


class JobStopRequest(ClosedRequest):
    """Cancel a pending, starting or ready job."""

    job_id: PathSegment = Field(
        description="Managed job identifier."
    )


class SessionCreateRequest(ClosedRequest):
    """Create an independent persistent PTY session on a target."""

    target: TargetName = Field(
        description="Physical target name or granted alias."
    )
    cwd: SessionCwd | None = Field(
        default=None,
        description=(
            "Working directory inside the remote container (at most "
            f"{SESSION_CWD_MAX_BYTES} UTF-8 bytes)."
        ),
    )
    columns: TerminalSize = Field(
        default=160,
        description="Terminal width in columns (1..1000).",
    )
    rows: TerminalSize = Field(
        default=50,
        description="Terminal height in rows (1..1000).",
    )
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Specific shared or owned job; omit for the target's shared job.",
    )


class SessionWriteRequest(ClosedRequest):
    """Send input, including any trailing newline, to a PTY session."""

    session_id: PathSegment = Field(
        description="Session identifier."
    )
    data: str = Field(
        description="Text to send to the session stdin."
    )
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Optional job identifier that must match the session's job.",
    )


class SessionReadRequest(ClosedRequest):
    """Read and clear buffered output from a PTY session."""

    session_id: PathSegment = Field(
        description="Session identifier."
    )
    max_bytes: NonNegativeInt = Field(
        default=0,
        description="Maximum bytes to read; 0 drains all complete UTF-8 buffered output (an incomplete trailing UTF-8 sequence stays buffered for the next read while the session is open; after the PTY exits and the session is closed, a read drains the remaining tail decoded with replacement characters).",
    )
    wait: BoundedWait = Field(
        default=0.0,
        description=(
            "Finite wait deadline in seconds between 0 and 86400; 0 returns "
            "immediately. Wait ends early on output, close, or foreground "
            "command completion; a timeout is not an error."
        ),
    )
    clean: bool = Field(
        default=False,
        description="Return cleaned plain text in `text` alongside raw data.",
    )
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Optional job identifier that must match the session's job.",
    )


class SessionResizeRequest(ClosedRequest):
    """Resize a PTY session's terminal."""

    session_id: PathSegment = Field(
        description="Session identifier."
    )
    columns: TerminalSize = Field(
        description="Terminal width in columns (1..1000)."
    )
    rows: TerminalSize = Field(
        description="Terminal height in rows (1..1000)."
    )
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Optional job identifier that must match the session's job.",
    )


class SessionCloseRequest(ClosedRequest):
    """Close a PTY session and wait for the remote process to exit."""

    session_id: PathSegment = Field(
        description="Session identifier."
    )
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Optional job identifier that must match the session's job.",
    )


class SessionsRequest(ClosedRequest):
    """List sessions owned by this client, optionally filtered by target/job."""

    target: TargetName | None = Field(
        default=None,
        description="Optional target filter.",
    )
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Optional job identifier filter.",
    )


class FileReadRequest(ClosedRequest):
    """Read a remote container file as UTF-8 text."""

    target: TargetName = Field(description="Physical target name or granted alias.")
    path: RemotePath = Field(description="Opaque remote path inside the container.")
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Specific shared or owned job; omit for the target's shared job.",
    )


class FileReadBase64Request(ClosedRequest):
    """Read a binary remote container file as base64."""

    target: TargetName = Field(description="Physical target name or granted alias.")
    path: RemotePath = Field(description="Opaque remote path inside the container.")
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Specific shared or owned job; omit for the target's shared job.",
    )


class FileWriteRequest(ClosedRequest):
    """Write text or base64-encoded bytes to a remote container file."""

    target: TargetName = Field(description="Physical target name or granted alias.")
    path: RemotePath = Field(description="Opaque remote path inside the container.")
    content: str = Field(description="File content encoded as selected by encoding.")
    encoding: Literal["base64", "utf-8", "utf8"] = Field(
        default="utf-8",
        description="Content encoding: utf-8 (default) or base64.",
    )
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Specific shared or owned job; omit for the target's shared job.",
    )


class FileListRequest(ClosedRequest):
    """List a directory inside a remote container."""

    target: TargetName = Field(description="Physical target name or granted alias.")
    path: RemotePath = Field(description="Opaque remote directory path.")
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Specific shared or owned job; omit for the target's shared job.",
    )


class FileStatRequest(ClosedRequest):
    """Stat a path inside a remote container."""

    target: TargetName = Field(description="Physical target name or granted alias.")
    path: RemotePath = Field(description="Opaque remote path inside the container.")
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Specific shared or owned job; omit for the target's shared job.",
    )


class FileMkdirRequest(ClosedRequest):
    """Create a directory and its parents inside a remote container."""

    target: TargetName = Field(description="Physical target name or granted alias.")
    path: RemotePath = Field(description="Opaque remote directory path.")
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Specific shared or owned job; omit for the target's shared job.",
    )


class FileRemoveRequest(ClosedRequest):
    """Remove a file or directory inside a remote container."""

    target: TargetName = Field(description="Physical target name or granted alias.")
    path: RemotePath = Field(description="Opaque remote path inside the container.")
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Specific shared or owned job; omit for the target's shared job.",
    )


class FileRenameRequest(ClosedRequest):
    """Rename or move a path inside a remote container."""

    target: TargetName = Field(description="Physical target name or granted alias.")
    source: RemotePath = Field(description="Opaque existing remote path.")
    destination: RemotePath = Field(description="Opaque destination remote path.")
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Specific shared or owned job; omit for the target's shared job.",
    )


class FileUploadRequest(ClosedRequest):
    """Upload a local file or directory into a remote container."""

    target: TargetName = Field(description="Physical target name or granted alias.")
    local_path: NonEmptyStr = Field(
        description="Local path in this Terok container; validated without filesystem access."
    )
    remote_path: RemotePath = Field(description="Opaque remote destination path.")
    append: bool = Field(
        default=False,
        description="Append to an existing remote file (not allowed with recursive).",
    )
    parents: bool = Field(
        default=False,
        description="Create intermediate remote directories.",
    )
    recursive: bool = Field(
        default=False,
        description=(
            "Mirror a local directory tree; existing remote files are refused "
            "by a best-effort non-atomic stat pre-check."
        ),
    )
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Specific shared or owned job; omit for the target's shared job.",
    )


class FileUploadTarRequest(ClosedRequest):
    """Stream a local directory tree as plain tar into a remote container."""

    target: TargetName = Field(description="Physical target name or granted alias.")
    local_path: NonEmptyStr = Field(
        description="Local directory in this Terok container; validated without filesystem access."
    )
    remote_path: RemotePath = Field(description="Opaque remote extraction directory.")
    parents: bool = Field(
        default=True,
        description="Create intermediate remote directories.",
    )
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Specific shared or owned job; omit for the target's shared job.",
    )


class FileUploadTreeRequest(ClosedRequest):
    """Recursively upload a local directory tree into a remote container."""

    target: TargetName = Field(description="Physical target name or granted alias.")
    local_path: NonEmptyStr = Field(
        description="Local directory in this Terok container; validated without filesystem access."
    )
    remote_path: RemotePath = Field(description="Opaque remote destination directory.")
    overwrite: bool = Field(
        default=True,
        description=(
            "Overwrite existing remote files; when false, a best-effort "
            "non-atomic stat pre-check refuses existing paths."
        ),
    )
    skip_existing: bool = Field(
        default=False,
        description="Skip files that already exist remotely.",
    )
    parents: bool = Field(
        default=True,
        description=(
            "Accepted for signature parity and ignored: tree uploads always "
            "create intermediate remote directories."
        ),
    )
    max_files: NonNegativeInt = Field(
        default=0,
        description="Maximum files to upload; 0 means no limit.",
    )
    include: list[str] | None = Field(
        default=None,
        description="Optional fnmatch globs matched against the path relative to local_path.",
    )
    exclude: list[str] | None = Field(
        default=None,
        description="Optional fnmatch globs excluded relative to local_path.",
    )
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Specific shared or owned job; omit for the target's shared job.",
    )


class FileDownloadRequest(ClosedRequest):
    """Download a remote container file or directory into this Terok container."""

    target: TargetName = Field(description="Physical target name or granted alias.")
    remote_path: RemotePath = Field(description="Opaque remote source path.")
    local_path: NonEmptyStr = Field(
        description="Local destination path in this Terok container."
    )
    recursive: bool = Field(
        default=False,
        description="Mirror a remote directory tree under local_path.",
    )
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Specific shared or owned job; omit for the target's shared job.",
    )


class FileChmodRequest(ClosedRequest):
    """Change permissions of a path inside a remote container."""

    target: TargetName = Field(description="Physical target name or granted alias.")
    path: RemotePath = Field(description="Opaque remote path inside the container.")
    mode: ChmodMode = Field(
        description=(
            "Octal permission string such as '644', '755', '0755' or '0o755'; "
            "the gateway's files.parse_mode owns parsing."
        )
    )
    job_id: NonEmptyStr | None = Field(
        default=None,
        description="Specific shared or owned job; omit for the target's shared job.",
    )


__all__ = [
    "ARTIFACT_CURSOR_MAX_CHARS",
    "ARTIFACT_LIST_DEFAULT_LIMIT",
    "ARTIFACT_LIST_MAX_LIMIT",
    "ARTIFACT_LIST_MIN_LIMIT",
    "ARTIFACT_MOUNT_RE",
    "ARTIFACT_PATH_COMPONENT_MAX_BYTES",
    "ARTIFACT_PATH_MAX_BYTES",
    "ARTIFACT_READ_DEFAULT_LIMIT",
    "ARTIFACT_READ_MAX_LIMIT",
    "ARTIFACT_READ_MIN_LIMIT",
    "JOB_LOG_PAGING_DEFAULT_LIMIT",
    "JOB_LOG_PAGING_MAX_LIMIT",
    "JOB_LOG_PAGING_MIN_LIMIT",
    "LOG_ANSI_CSI_MAX_BYTES",
    "ArtifactCursor",
    "ArtifactMount",
    "ArtifactRelativePath",
    "ArtifactRelativePathNonEmpty",
    "AssociationSelector",
    "DataGrantId",
    "DataHandles",
    "DataLabel",
    "DataLimit",
    "DataListRequest",
    "DataPath",
    "DataReason",
    "DataReleaseRequest",
    "DataRequestCancelRequest",
    "DataRequestCreateRequest",
    "DataRequestId",
    "DataRequestStatus",
    "DataRequestStatusRequest",
    "DataRequestsListRequest",
    "DataResolveRequest",
    "DraftJobTestRequest",
    "DraftOverrides",
    "ExecRequest",
    "FileChmodRequest",
    "FileDownloadRequest",
    "FileListRequest",
    "FileMkdirRequest",
    "FileReadBase64Request",
    "FileReadRequest",
    "FileRemoveRequest",
    "FileRenameRequest",
    "FileStatRequest",
    "FileUploadRequest",
    "FileUploadTarRequest",
    "FileUploadTreeRequest",
    "FileWriteRequest",
    "JobArtifactDownloadRequest",
    "JobArtifactsRequest",
    "JobDiagnoseRequest",
    "JobListRequest",
    "JobLogsRequest",
    "JobPreviewRequest",
    "JobStartRequest",
    "JobStatusRequest",
    "JobStopRequest",
    "JobTestRequest",
    "JobWaitRequest",
    "PreservedOverrides",
    "PreviousDraftRef",
    "PrivateJobPreviewRequest",
    "PrivateJobStartRequest",
    "QueueJobTestRequest",
    "SessionCloseRequest",
    "SessionCreateRequest",
    "SessionReadRequest",
    "SessionResizeRequest",
    "SessionWriteRequest",
    "SessionsRequest",
    "SharedJobPreviewRequest",
    "SharedJobStartRequest",
    "SlurmAccountingRequest",
    "SlurmDiagnoseRequest",
    "SlurmDiscoverPartitionsRequest",
    "SlurmJobsRequest",
    "SlurmNodesRequest",
    "SlurmOwnAssociationsRequest",
    "SlurmPartitionsRequest",
    "SlurmRequest",
    "StatusRequest",
    "TargetDraftRequest",
    "TargetsRequest",
    "TestOverrides",
    "Workspace",
]
