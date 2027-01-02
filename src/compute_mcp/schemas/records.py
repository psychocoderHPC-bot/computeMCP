# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Typed validation for persisted job records and per-job sidecar files.

Wire contract and versioning
============================

``job.json`` is a JSON object envelope with ``version == 2`` and a
``schema_version`` discriminator:

* ``schema_version == 3``: canonical config-v2 queue/environment record. Preset
  provenance fields must be absent/empty.
* ``schema_version == 4``: adds locked preset provenance. Preset records must
  be complete private managed records.
* ``schema_version == 5``: adds headless execution and workspace fields.
  Preset provenance is optional; if present it must be complete.
* ``schema_version == 6``: adds frozen explicit data-mount selection,
  audience, plan digest and per-client shared attach state.  Empty data
  selection fields stay valid defaults for schema 3/4/5 records.
* ``schema_version == 7``: adds canonical agent placement overrides
  (``constraint``/``exclude``/``nodelist``).  Nonempty placement overrides
  require schema 7; empty defaults stay valid for schemas 3/4/5/6.

Legacy ``schema_version`` 1/2 records are rejected with
``unsupported_schema_version`` (the historical reader had no migration hook
either). Unknown newer schema versions are rejected the same way with a
message naming the readable versions (3, 4, 5, 6 and 7). There is no automatic
upgrade/downgrade path: an older gateway refuses newer records and a newer
gateway still understands schema 3/4/5/6/7.

Compatibility policy
--------------------

Records are read at a rolling-upgrade boundary, so unknown record keys are
ignored (``extra="ignore"``) rather than rejected. The scalar coercions that
``JobRecord.from_dict`` historically applied are deliberately preserved:

* ``job_id``, ``request_id``, ``owner_client_id``, ``target``, ``kind`` and
  ``state`` go through ``str(...)`` before validation.
* ``generation`` uses ``int(value or 0)``.
* ``created_at``/``updated_at`` use ``float(value or now)``.
* ``charged`` uses ``bool(value)`` (with default ``True``); ``shared`` is
  normalized from ``kind`` exactly as ``__post_init__`` did.
* mapping fields (``parameters``, ``settings``, ``deployment_identity``,
  ``requested_selectors``) treat a falsy value as ``{}`` and copy mappings.
* ``resource`` payloads remain closed and require non-negative integers.
* default filling matches ``JobRecord.from_dict``: state, generation, empty
  collections, timestamps, flags and revision.

Compatibility without narrowing
-------------------------------

The historical reader tolerated semantically odd JSON values in several
fields that it never validated in ``__post_init__`` (for example
``slurm_job_id``, ``cluster``, ``scheduler_state``, ``relay_port``,
``relay_pid``, ``pool_id``, ``partition``, ``queue``, digest fields,
``terminal_reason``, ``submitted_at``/``ready_at``/``terminal_at`` and
``uncertainty_code``). Those fields are typed as JSON values and passed
through verbatim so every document accepted by ``from_dict`` still loads and
round-trips without changing its effective value.

The historical coercions are also preserved rather than tightened:

* mapping fields accept a falsy value as ``{}`` and ``dict(...)``-style
  mappings or key/value pair sequences, matching ``dict(payload.get(...) or
  {})``.
* ``rendered_sbatch_argv``/``rendered_srun_argv`` use ``tuple(value or ())``
  semantics, including character splitting for a bare string.
* ``run_command``/``run_env`` reject ``None`` differently from other falsy
  values exactly like ``_parse_run_command_payload``/``_parse_run_env_payload``.
* ``auth_verified_at``/``scheduler_running_at``/``host_key_adopted_at`` accept
  and preserve non-boolean int/float values.

Tests covering the real persisted fixtures live in
``tests/test_schemas_records.py``.

Sidecar files
-------------

``submission.json``, ``scheduler.json``, ``ready.json``, ``relay.json`` and
``terminal.json`` are crash-recovery evidence, not the primary record. Their
models are forward-compatible (extra keys ignored) and every field is optional.
Sidecar readers historically accepted any decoded JSON object and interpreted
known fields defensively, so the models keep every known field as a JSON value
and validate only that the top-level payload is an object.
"""

from collections.abc import Mapping
import json
import re
import time
from typing import (
    Annotated,
    Generic,
    Literal,
    Self,
    TypeAlias,
    TypeGuard,
    TypeVar,
    cast,
)

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    StrictBool,
    StrictInt,
    StrictStr,
    ValidationError,
    ValidationInfo,
    computed_field,
    field_validator,
    model_validator,
)

from .. import placement as placement_module
from .base import (
    BoundaryError,
    FieldIssue,
    ForwardResponse,
    field_issues,
)

# ---------------------------------------------------------------------------
# Shared JSON value types and boundary issue helpers
# ---------------------------------------------------------------------------

JsonObject: TypeAlias = dict[str, JsonValue]

ModelT = TypeVar("ModelT", bound=BaseModel)
SchemaVersionT = TypeVar("SchemaVersionT", bound=int)


def _empty_run_env() -> list[tuple[str, str]]:
    return []


def _empty_json_objects() -> list[JsonObject]:
    return []

_JOB_ID_RE = re.compile(r"^job-[0-9a-f]{32}$")
_SCHEDULER_ID_RE = re.compile(r"^[0-9]+$")
_PRESET_SELECTOR_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
_PRESET_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_HOST_KEY_FINGERPRINT_RE = re.compile(r"^SHA256:[A-Za-z0-9+/=_-]{8,}$")
_DATA_PLAN_DIGEST_RE = re.compile(r"^(?:sha256:)?[0-9a-f]{64}$")
_DATA_GRANT_ID_RE = re.compile(r"^dgrant_[A-Za-z0-9_-]{16,64}$")
_DATA_MOUNT_KEYS = frozenset(
    {
        "handle",
        "grant_id",
        "native_path",
        "mount_path",
        "access",
        "resource_revision",
        "grant_revision",
    }
)
_DATA_AUDIENCE_GRANT_KEYS = frozenset(
    {
        "handle",
        "client",
        "grant_id",
        "grant_revision",
        "access",
        "resource_revision",
    }
)

_KINDS = frozenset({"shared", "private"})
_VALID_STATES = frozenset(
    {
        "submitting",
        "pending",
        "starting",
        "ready",
        "stopping",
        "terminal",
        "submission_unknown",
    }
)
_MULTILINE_SETTINGS = frozenset(
    {
        "COMPUTEMCP_SBATCH_ARGS",
        "COMPUTEMCP_SRUN_ARGS",
        "COMPUTEMCP_PROVISION_ENV",
        "COMPUTEMCP_COMPUTE_PROVISION_ENV",
    }
)


def _issue(path: str, code: str, msg: str) -> FieldIssue:
    return {"loc": path, "type": code, "msg": msg}


def _is_str_mapping(value: object) -> TypeGuard[Mapping[str, object]]:
    if not isinstance(value, Mapping):
        return False
    raw = cast(Mapping[object, object], value)
    return all(isinstance(key, str) for key in raw)


def _is_object_list(value: object) -> TypeGuard[list[object]]:
    return isinstance(value, list)


def _is_object_tuple(value: object) -> TypeGuard[tuple[object, ...]]:
    return isinstance(value, tuple)


def _plain_json_value(value: object, *, what: str) -> JsonValue:
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    if _is_str_mapping(value):
        result: dict[str, JsonValue] = {}
        for key, item in value.items():
            if not key:
                raise ValueError(f"{what} keys must be non-empty strings")
            result[key] = _plain_json_value(item, what=what)
        return result
    if _is_object_list(value):
        return [_plain_json_value(item, what=what) for item in value]
    if _is_object_tuple(value):
        return [_plain_json_value(item, what=what) for item in value]
    raise ValueError(f"{what} contains an unsupported value")


def _coerce_plain_mapping(value: object, *, what: str) -> dict[str, JsonValue]:
    if not value:
        return {}
    if not _is_str_mapping(value):
        raise ValueError(f"{what} must be a mapping")
    result: dict[str, JsonValue] = {}
    for key, item in value.items():
        if not key:
            raise ValueError(f"{what} keys must be non-empty strings")
        result[key] = _plain_json_value(item, what=what)
    return result


def _coerce_mapping_or_empty(value: object, *, what: str) -> object:
    if not value:
        return {}
    if _is_str_mapping(value):
        return dict(value)
    if _is_object_list(value):
        items: list[object] = list(value)
    elif _is_object_tuple(value):
        items = list(value)
    else:
        raise ValueError(f"{what} must be a mapping")
    result: dict[str, object] = {}
    for item in items:
        if _is_object_list(item):
            pair: list[object] = list(item)
        elif _is_object_tuple(item):
            pair = list(item)
        else:
            raise ValueError(f"{what} must be a mapping")
        if len(pair) != 2:
            raise ValueError(f"{what} must be a mapping")
        key_obj = pair[0]
        value_obj = pair[1]
        if not isinstance(key_obj, str):
            raise ValueError(f"{what} must be a mapping")
        result[key_obj] = value_obj
    return result


def _coerce_scheduler_ids(value: object, *, what: str) -> list[str]:
    if not value:
        return []
    if _is_object_list(value):
        items: list[object] = list(value)
    elif _is_object_tuple(value):
        items = list(value)
    else:
        raise ValueError(f"{what} must be a tuple of scheduler ids")
    cleaned: list[str] = []
    for item in items:
        if not isinstance(item, str) or not _SCHEDULER_ID_RE.match(item):
            raise ValueError(f"{what} entries must be numeric scheduler ids")
        normalized = item.strip()
        if normalized not in cleaned:
            cleaned.append(normalized)
    return cleaned


def _coerce_preset_parent_chain(value: object) -> list[str]:
    if not value:
        return []
    if _is_object_list(value):
        items: list[object] = list(value)
    elif _is_object_tuple(value):
        items = list(value)
    else:
        raise ValueError("preset_parent_chain must be a tuple of strings")
    cleaned: list[str] = []
    for item in items:
        if not isinstance(item, str):
            raise ValueError("preset_parent_chain must be a tuple of strings")
        if not _PRESET_SELECTOR_RE.match(item):
            raise ValueError("preset_parent_chain contains an invalid alias")
        cleaned.append(item)
    return cleaned


def _coerce_argv_list(value: object, *, what: str) -> list[str]:
    if not value:
        return []
    if isinstance(value, str):
        items: list[object] = list(value)
    elif _is_object_list(value):
        items = list(value)
    elif _is_object_tuple(value):
        items = list(value)
    elif _is_str_mapping(value):
        items = list(value.keys())
    else:
        raise ValueError(f"{what} must be a list of argument strings")
    result: list[str] = []
    for item in items:
        if not isinstance(item, str) or not item:
            raise ValueError(f"{what} must be a list of argument strings")
        result.append(item)
    return result


def _coerce_run_command(value: object) -> list[str]:
    if value is None:
        return []
    if _is_object_list(value):
        items: list[object] = list(value)
    elif _is_object_tuple(value):
        items = list(value)
    else:
        raise ValueError("run_command must be an argv list")
    result: list[str] = []
    for item in items:
        if not isinstance(item, str) or not item:
            raise ValueError("run_command entries must be non-empty strings")
        if "\x00" in item or "\r" in item:
            raise ValueError(
                "run_command must be a tuple of non-empty safe strings"
            )
        result.append(item)
    return result


def _coerce_run_env(value: object) -> list[tuple[str, str]]:
    if value is None:
        return []
    if _is_object_list(value):
        items: list[object] = list(value)
    elif _is_object_tuple(value):
        items = list(value)
    else:
        raise ValueError("run_env must be a list of key/value pairs")
    result: list[tuple[str, str]] = []
    for item in items:
        if _is_object_list(item):
            pair: list[object] = list(item)
        elif _is_object_tuple(item):
            pair = list(item)
        else:
            raise ValueError("run_env entries must be string pairs")
        if len(pair) != 2:
            raise ValueError("run_env entries must be string pairs")
        raw_key = pair[0]
        raw_val = pair[1]
        if (
            not isinstance(raw_key, str)
            or not raw_key
            or not isinstance(raw_val, str)
        ):
            raise ValueError("run_env entries must be string pairs")
        if (
            "\x00" in raw_key
            or "\r" in raw_key
            or "\x00" in raw_val
            or "\r" in raw_val
        ):
            raise ValueError("run_env entries must be safe string pairs")
        result.append((raw_key, raw_val))
    return result


def _coerce_generation(value: object) -> int:
    if not value:
        return 0
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, (int, float)):
        return int(value)
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            raise ValueError("generation must be an integer") from None
    raise ValueError("generation must be an integer")


def _coerce_required_timestamp(value: object) -> float:
    if not value:
        return time.time()
    if isinstance(value, bool):
        return float(value)
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value)
        except ValueError:
            raise ValueError("timestamp must be a number") from None
    raise ValueError("timestamp must be a number")


def _coerce_checked_timestamp(value: object) -> int | float | None:
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError("timestamp must be a number or null")
    return value


def _iso(timestamp: float | None) -> str | None:
    if timestamp is None:
        return None
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(timestamp))


def _valid_preset_selector(value: object) -> bool:
    return isinstance(value, str) and bool(_PRESET_SELECTOR_RE.match(value))


def _valid_preset_digest(value: object) -> bool:
    return isinstance(value, str) and bool(_PRESET_DIGEST_RE.match(value))


def _coerce_string_sequence(value: object, *, what: str) -> list[str]:
    if value is None:
        return []
    if _is_object_list(value):
        items: list[object] = list(value)
    elif _is_object_tuple(value):
        items = list(value)
    else:
        raise ValueError(f"{what} must be a list of strings")
    result: list[str] = []
    for item in items:
        if not isinstance(item, str) or not item:
            raise ValueError(f"{what} must be a list of non-empty strings")
        result.append(item)
    return result


def _coerce_mount_sequence(value: object) -> list[dict[str, object]]:
    if value is None:
        return []
    if _is_object_list(value):
        items: list[object] = list(value)
    elif _is_object_tuple(value):
        items = list(value)
    else:
        raise ValueError("data_mounts must be a list of mount objects")
    result: list[dict[str, object]] = []
    for item in items:
        if not isinstance(item, Mapping):
            raise ValueError("data_mounts entries must be objects")
        result.append(dict(cast(Mapping[str, object], item)))
    return result


def _validate_audience_grants(
    value: object, handles: tuple[str, ...], error_cls: type[Exception]
) -> tuple[JsonObject, ...]:
    if value is None:
        return ()
    if _is_object_list(value):
        items: list[object] = list(value)
    elif _is_object_tuple(value):
        items = list(value)
    else:
        raise error_cls("data_audience_grants must be a list of objects")
    entries: list[JsonObject] = []
    for item in items:
        if not isinstance(item, Mapping):
            raise error_cls("data_audience_grants entries must be objects")
        raw_item = cast(Mapping[object, object], item)
        if not _is_str_mapping(raw_item):
            raise error_cls("data_audience_grants entries have unexpected fields")
        if frozenset(raw_item.keys()) != _DATA_AUDIENCE_GRANT_KEYS:
            raise error_cls("data_audience_grants entries have unexpected fields")
        try:
            cleaned = _plain_json_value(
                dict(raw_item), what="data_audience_grants"
            )
        except ValueError as exc:
            raise error_cls(str(exc)) from exc
        if not isinstance(cleaned, dict):
            raise error_cls("data_audience_grants entries must be objects")
        handle = cleaned.get("handle")
        client = cleaned.get("client")
        grant_id = cleaned.get("grant_id")
        access = cleaned.get("access")
        grant_revision = cleaned.get("grant_revision")
        resource_revision = cleaned.get("resource_revision")
        if not isinstance(handle, str) or not handle:
            raise error_cls("data_audience_grants handle is invalid")
        if not isinstance(client, str) or not client:
            raise error_cls("data_audience_grants client is invalid")
        if not isinstance(grant_id, str) or not _DATA_GRANT_ID_RE.match(grant_id):
            raise error_cls("data_audience_grants grant_id is invalid")
        if access not in ("ro", "rw"):
            raise error_cls("data_audience_grants access is invalid")
        for revision in (grant_revision, resource_revision):
            if (
                isinstance(revision, bool)
                or not isinstance(revision, int)
                or revision < 1
            ):
                raise error_cls("data_audience_grants revision is invalid")
        entries.append(cleaned)
    entries.sort(key=lambda entry: (str(entry["handle"]), str(entry["client"])))
    keys = [(entry["handle"], entry["client"]) for entry in entries]
    if len(set(keys)) != len(keys):
        raise error_cls("data_audience_grants must be unique")
    for entry in entries:
        if entry["handle"] not in handles:
            raise error_cls("data_audience_grants handle must be selected")
    return tuple(entries)


def _validate_data_fields(
    *,
    schema_version: int,
    data_handles: object,
    data_mounts: object,
    data_audience: object,
    data_audience_grants: object = None,
    data_plan_digest: object,
    data_attached_clients: object,
    data_activated_at: object,
    error_cls: type[Exception],
) -> tuple[
    tuple[str, ...],
    tuple[JsonObject, ...],
    tuple[str, ...],
    tuple[JsonObject, ...],
    str | None,
    tuple[str, ...],
    int | float | None,
]:
    if data_handles is None:
        handles: tuple[str, ...] = ()
    else:
        if _is_object_list(data_handles):
            raw_handle_items: list[object] = list(data_handles)
        elif _is_object_tuple(data_handles):
            raw_handle_items = list(data_handles)
        else:
            raise error_cls("data_handles must be a tuple of strings")
        handles_list: list[str] = []
        for item in raw_handle_items:
            if not isinstance(item, str) or not item:
                raise error_cls("data_handles must be a tuple of strings")
            handles_list.append(item)
        handles = tuple(handles_list)
        if handles:
            try:
                from .data import normalize_handles
            except ImportError as exc:  # pragma: no cover
                raise error_cls("data_handles validation is unavailable") from exc
            try:
                normalized = normalize_handles(list(handles))
            except (ValueError, TypeError) as exc:
                raise error_cls("invalid data_handles") from exc
            if normalized != handles:
                raise error_cls(
                    "data_handles must be sorted, unique valid handles"
                )

    if data_mounts is None:
        raw_mounts: list[object] = []
    elif _is_object_list(data_mounts):
        raw_mounts = list(data_mounts)
    elif _is_object_tuple(data_mounts):
        raw_mounts = list(data_mounts)
    else:
        raise error_cls("data_mounts must be a list of mount objects")
    mounts: list[JsonObject] = []
    for item in raw_mounts:
        if not isinstance(item, Mapping):
            raise error_cls("data_mounts entries must be objects")
        raw_item = cast(Mapping[object, object], item)
        if not _is_str_mapping(raw_item):
            raise error_cls("data_mounts entries have unexpected fields")
        if frozenset(raw_item.keys()) != _DATA_MOUNT_KEYS:
            raise error_cls("data_mounts entries have unexpected fields")
        try:
            cleaned = _plain_json_value(dict(raw_item), what="data_mounts")
        except ValueError as exc:
            raise error_cls(str(exc)) from exc
        if not isinstance(cleaned, dict):
            raise error_cls("data_mounts entries must be objects")
        handle = cleaned.get("handle")
        grant_id = cleaned.get("grant_id")
        native_path = cleaned.get("native_path")
        mount_path = cleaned.get("mount_path")
        access = cleaned.get("access")
        resource_revision = cleaned.get("resource_revision")
        grant_revision = cleaned.get("grant_revision")
        if not isinstance(handle, str) or not handle:
            raise error_cls("data_mounts handle is invalid")
        if not isinstance(grant_id, str) or not _DATA_GRANT_ID_RE.match(grant_id):
            raise error_cls("data_mounts grant_id is invalid")
        for path_value in (native_path, mount_path):
            if (
                not isinstance(path_value, str)
                or not path_value.startswith("/")
                or ".." in path_value.split("/")
                or any(
                    ord(ch) < 0x20 or ord(ch) == 0x7F for ch in path_value
                )
            ):
                raise error_cls("data_mounts path is invalid")
        if access not in ("ro", "rw"):
            raise error_cls("data_mounts access is invalid")
        for revision in (resource_revision, grant_revision):
            if (
                isinstance(revision, bool)
                or not isinstance(revision, int)
                or revision < 1
            ):
                raise error_cls("data_mounts revision is invalid")
        mounts.append(cleaned)
    if mounts:
        mount_handles = tuple(str(item["handle"]) for item in mounts)
        if mount_handles != handles:
            raise error_cls("data_mounts must match data_handles")

    audience = _coerce_string_sequence(data_audience, what="data_audience")
    attached = _coerce_string_sequence(
        data_attached_clients, what="data_attached_clients"
    )
    audience_tuple = tuple(sorted(set(audience)))
    attached_tuple = tuple(sorted(set(attached)))
    audience_grants = _validate_audience_grants(
        data_audience_grants, handles, error_cls
    )
    if data_plan_digest is not None:
        if not isinstance(data_plan_digest, str) or not _DATA_PLAN_DIGEST_RE.match(
            data_plan_digest
        ):
            raise error_cls("data_plan_digest is invalid")
    if data_activated_at is not None:
        if isinstance(data_activated_at, bool) or not isinstance(
            data_activated_at, (int, float)
        ):
            raise error_cls("data_activated_at must be a timestamp or null")
    if schema_version not in (6, 7) and (
        handles
        or mounts
        or audience_tuple
        or audience_grants
        or data_plan_digest is not None
        or attached_tuple
        or data_activated_at is not None
    ):
        raise error_cls("data selection fields require schema_version 6")
    return (
        handles,
        tuple(mounts),
        audience_tuple,
        audience_grants,
        data_plan_digest,
        attached_tuple,
        data_activated_at,
    )


# ---------------------------------------------------------------------------
# Nested closed payloads
# ---------------------------------------------------------------------------


class ResourcePayload(ForwardResponse):
    """Frozen resource vector exactly as written by ``_resources_to_payload``."""

    model_config = ConfigDict(
        extra="forbid",
        validate_default=True,
        frozen=True,
    )

    nodes: Annotated[StrictInt, Field(ge=0)]
    gpus: Annotated[StrictInt, Field(ge=0)]
    cpus: Annotated[StrictInt, Field(ge=0)]
    memory_mib: Annotated[StrictInt, Field(ge=0)]


# ---------------------------------------------------------------------------
# Job record models
# ---------------------------------------------------------------------------


class _JobRecordBase(ForwardResponse, Generic[SchemaVersionT]):
    """Fields and validation common to durable job record schema versions."""

    version: Literal[2] = 2
    schema_version: SchemaVersionT

    job_id: str
    request_id: str
    owner_client_id: str
    target: str
    kind: str
    parameters: JsonObject = Field(default_factory=dict)
    state: str = "submitting"
    slurm_job_id: JsonValue = None
    cluster: JsonValue = None
    scheduler_state: JsonValue = None
    root_mode: JsonValue = None
    base_digest: JsonValue = None
    home: JsonValue = None
    node: JsonValue = None
    container_endpoint: JsonValue = None
    relay_endpoint: JsonValue = None
    relay_host: JsonValue = None
    relay_port: JsonValue = None
    relay_pid: JsonValue = None
    generation: int = 0
    terminal_reason: JsonValue = None
    correlation_token: StrictStr
    remote_state: Literal["target"]
    created_at: float = Field(default_factory=time.time)
    updated_at: float = Field(default_factory=time.time)
    submitted_at: JsonValue = None
    ready_at: JsonValue = None
    terminal_at: JsonValue = None
    pool_id: JsonValue = None
    partition: JsonValue = None
    queue: JsonValue = None
    resources: ResourcePayload | None = None
    walltime_minutes: Annotated[StrictInt, Field(ge=0)] = 0
    intent_digest: JsonValue = None
    plan_digest: JsonValue = None
    policy_revision: JsonValue = None
    scheduler_binding: StrictStr
    conflicting_slurm_job_ids: list[str] = Field(default_factory=list)
    resolved_slurm_job_ids: list[str] = Field(default_factory=list)
    charged: bool = True
    uncertainty_code: JsonValue = None
    owner_bucket: StrictStr | None = None
    shared: bool = False
    operator_released: StrictBool | None = None
    operator: StrictStr | None = None
    release_reason: StrictStr | None = None
    scheduler_evidence: StrictStr | None = None
    confirmed_absent: StrictBool | None = None
    settings: dict[StrictStr, StrictStr] = Field(default_factory=dict)
    settings_path: StrictStr | None = None
    rendered_sbatch_argv: list[str] = Field(default_factory=list)
    rendered_srun_argv: list[str] = Field(default_factory=list)
    rendered_sbatch_script_digest: StrictStr | None = None
    rendered_renderer_revision: StrictStr | None = None
    placement_overrides: dict[StrictStr, StrictStr] = Field(default_factory=dict)
    environment: StrictStr | None = None
    deployment_id: StrictStr | None = None
    deployment_identity: JsonObject = Field(default_factory=dict)
    recipe_build_revision: StrictStr | None = None
    requested_selectors: JsonObject = Field(default_factory=dict)
    selector: StrictStr | None = None
    preset_alias: StrictStr | None = None
    preset_binding_digest: StrictStr | None = None
    preset_lock_digest: StrictStr | None = None
    preset_parent_chain: list[str] = Field(default_factory=list)
    run_mode: StrictStr | None = None
    run_command: list[str] = Field(default_factory=list)
    run_env: list[tuple[str, str]] = Field(default_factory=_empty_run_env)
    run_cwd: StrictStr | None = None
    workspace_scope: StrictStr | None = None
    workspace_mode: StrictStr | None = None
    workspace_dir: StrictStr | None = None
    prepared_sandbox: StrictBool = False
    data_handles: list[str] = Field(default_factory=list)
    data_mounts: list[JsonObject] = Field(default_factory=_empty_json_objects)
    data_audience: list[str] = Field(default_factory=list)
    data_audience_grants: list[JsonObject] = Field(
        default_factory=_empty_json_objects
    )
    data_plan_digest: StrictStr | None = None
    data_attached_clients: list[str] = Field(default_factory=list)
    data_activated_at: int | float | None = None
    revision: Annotated[StrictInt, Field(ge=0)] = 0
    scheduler_status: StrictStr | None = None
    scheduler_code: StrictStr | None = None
    auth_verified: StrictBool = False
    auth_verified_at: int | float | None = None
    scheduler_running_at: int | float | None = None
    deployment_binding_digest: StrictStr | None = None
    host_key_adopted_fingerprint: StrictStr | None = None
    host_key_adopted_at: int | float | None = None

    # -- preserved coercion validators ------------------------------------

    @field_validator(
        "job_id",
        "request_id",
        "owner_client_id",
        "target",
        "kind",
        mode="before",
    )
    @classmethod
    def _coerce_identity_strings(cls, value: object) -> object:
        if isinstance(value, str):
            return value
        return str(value)

    @field_validator("state", mode="before")
    @classmethod
    def _coerce_state(cls, value: object) -> object:
        if isinstance(value, str):
            return value
        return str(value)

    @field_validator("parameters", mode="before")
    @classmethod
    def _coerce_parameters(cls, value: object) -> object:
        return _coerce_mapping_or_empty(value, what="parameters")

    @field_validator("settings", mode="before")
    @classmethod
    def _coerce_settings(cls, value: object) -> object:
        return _coerce_mapping_or_empty(value, what="settings")

    @field_validator("deployment_identity", mode="before")
    @classmethod
    def _coerce_deployment_identity(cls, value: object) -> object:
        return _coerce_plain_mapping(value, what="deployment_identity")

    @field_validator("requested_selectors", mode="before")
    @classmethod
    def _coerce_requested_selectors(cls, value: object) -> object:
        return _coerce_plain_mapping(value, what="requested_selectors")

    @field_validator("generation", mode="before")
    @classmethod
    def _coerce_generation_field(cls, value: object) -> object:
        return _coerce_generation(value)

    @field_validator("created_at", mode="before")
    @classmethod
    def _coerce_created_at(cls, value: object) -> object:
        return _coerce_required_timestamp(value)

    @field_validator("updated_at", mode="before")
    @classmethod
    def _coerce_updated_at(cls, value: object) -> object:
        return _coerce_required_timestamp(value)

    @field_validator(
        "auth_verified_at",
        "scheduler_running_at",
        "host_key_adopted_at",
        "data_activated_at",
        mode="before",
    )
    @classmethod
    def _coerce_checked_timestamps(cls, value: object) -> object:
        return _coerce_checked_timestamp(value)

    @field_validator("charged", mode="before")
    @classmethod
    def _coerce_charged(cls, value: object) -> object:
        return bool(value)

    @field_validator("shared", mode="before")
    @classmethod
    def _coerce_shared(cls, value: object) -> object:
        return bool(value)

    @field_validator("owner_bucket", mode="before")
    @classmethod
    def _coerce_owner_bucket(cls, value: object) -> object:
        if not value:
            return None
        return value

    @field_validator("conflicting_slurm_job_ids", mode="before")
    @classmethod
    def _coerce_conflicting_ids(cls, value: object) -> object:
        return _coerce_scheduler_ids(
            value, what="conflicting_slurm_job_ids"
        )

    @field_validator("resolved_slurm_job_ids", mode="before")
    @classmethod
    def _coerce_resolved_ids(cls, value: object) -> object:
        return _coerce_scheduler_ids(value, what="resolved_slurm_job_ids")

    @field_validator("preset_parent_chain", mode="before")
    @classmethod
    def _coerce_preset_chain(cls, value: object) -> object:
        return _coerce_preset_parent_chain(value)

    @field_validator("placement_overrides", mode="before")
    @classmethod
    def _coerce_placement_overrides(cls, value: object) -> object:
        if not value:
            return {}
        if not _is_str_mapping(value):
            raise ValueError("placement_overrides must be a mapping")
        return dict(value)

    @field_validator("placement_overrides")
    @classmethod
    def _validate_placement_overrides(
        cls, value: dict[str, str]
    ) -> dict[str, str]:
        for key, item in value.items():
            if key not in placement_module.PLACEMENT_OVERRIDE_KEYS:
                raise ValueError("placement_overrides contains an unsupported key")
            try:
                if key == "constraint":
                    placement_module.validate_constraint_expression(
                        item, None, field="placement_overrides.constraint"
                    )
                else:
                    canonical = placement_module.canonical_hostlist(
                        item, field=f"placement_overrides.{key}"
                    )
                    if canonical != item:
                        raise ValueError(
                            "placement_overrides must use canonical values"
                        )
            except placement_module.PlacementError as exc:
                raise ValueError(str(exc)) from None
        return dict(value)

    @field_validator("rendered_sbatch_argv", mode="before")
    @classmethod
    def _coerce_rendered_sbatch_argv(cls, value: object) -> object:
        return _coerce_argv_list(value, what="rendered_sbatch_argv")

    @field_validator("rendered_srun_argv", mode="before")
    @classmethod
    def _coerce_rendered_srun_argv(cls, value: object) -> object:
        return _coerce_argv_list(value, what="rendered_srun_argv")

    @field_validator("run_command", mode="before")
    @classmethod
    def _coerce_run_command_field(cls, value: object) -> object:
        return _coerce_run_command(value)

    @field_validator("run_env", mode="before")
    @classmethod
    def _coerce_run_env_field(cls, value: object) -> object:
        return _coerce_run_env(value)

    @field_validator("resources", mode="before")
    @classmethod
    def _coerce_resources(cls, value: object) -> object:
        if value is None:
            return None
        if not _is_str_mapping(value):
            raise ValueError("resources must be a mapping")
        return dict(value)

    @field_validator("run_mode", mode="before")
    @classmethod
    def _normalize_run_mode(cls, value: object) -> object:
        if value == "interactive":
            return None
        return value

    @field_validator(
        "data_handles", "data_audience", "data_attached_clients", mode="before"
    )
    @classmethod
    def _coerce_data_string_lists(
        cls, value: object, info: ValidationInfo
    ) -> object:
        return _coerce_string_sequence(
            value, what=info.field_name or "data field"
        )

    @field_validator("data_mounts", mode="before")
    @classmethod
    def _coerce_data_mounts(cls, value: object) -> object:
        return _coerce_mount_sequence(value)

    @field_validator("data_audience_grants", mode="before")
    @classmethod
    def _coerce_data_audience_grants(cls, value: object) -> object:
        return _coerce_mount_sequence(value)

    # -- scalar/domain field checks ---------------------------------------

    @field_validator("job_id")
    @classmethod
    def _validate_job_id(cls, value: str) -> str:
        if not _JOB_ID_RE.match(value):
            raise ValueError("job_id must be job-<32 lowercase hex>")
        return value

    @field_validator("kind")
    @classmethod
    def _validate_kind(cls, value: str) -> str:
        if value not in _KINDS:
            raise ValueError("invalid job kind")
        return value

    @field_validator("state")
    @classmethod
    def _validate_state(cls, value: str) -> str:
        if value not in _VALID_STATES:
            raise ValueError("invalid job state")
        return value

    @field_validator("request_id", "owner_client_id", "target")
    @classmethod
    def _validate_non_empty_identity(cls, value: str, info: ValidationInfo) -> str:
        if not value:
            field = info.field_name or "field"
            raise ValueError(f"{field} must be a non-empty string")
        return value

    @field_validator("correlation_token")
    @classmethod
    def _validate_correlation_token(cls, value: str) -> str:
        if not value.strip():
            raise ValueError(
                "record requires a non-empty correlation_token"
            )
        return value

    @field_validator("scheduler_binding")
    @classmethod
    def _validate_scheduler_binding(cls, value: str) -> str:
        if not value:
            raise ValueError("scheduler_binding must be a non-empty string")
        return value

    @field_validator("settings")
    @classmethod
    def _validate_settings(cls, value: dict[str, str]) -> dict[str, str]:
        cleaned: dict[str, str] = {}
        for key, item in value.items():
            if not key:
                raise ValueError("settings keys must be non-empty strings")
            if any(ch in key for ch in ("\x00", "\r", "\n")):
                raise ValueError(
                    "settings keys contain a forbidden character"
                )
            if "\x00" in item or "\r" in item:
                raise ValueError("settings contain a forbidden character")
            if "\n" in item and key not in _MULTILINE_SETTINGS:
                raise ValueError("settings contain an illegal newline")
            cleaned[key] = item
        return cleaned

    @field_validator("settings_path")
    @classmethod
    def _validate_settings_path(cls, value: str | None) -> str | None:
        if value is not None and not value:
            raise ValueError("settings_path must be a non-empty string or None")
        return value

    @field_validator(
        "rendered_sbatch_script_digest",
    )
    @classmethod
    def _validate_rendered_digest(cls, value: str | None) -> str | None:
        if value is not None and not value.startswith("sha256:"):
            raise ValueError("rendered script digest is invalid")
        return value

    @field_validator("rendered_renderer_revision")
    @classmethod
    def _validate_rendered_revision(cls, value: str | None) -> str | None:
        if value is not None and not value:
            raise ValueError("rendered renderer revision is invalid")
        return value

    @field_validator("environment", "deployment_id", "recipe_build_revision")
    @classmethod
    def _validate_managed_strings(cls, value: str | None, info: ValidationInfo) -> str | None:
        if value is None:
            return None
        if not value or any(ch in value for ch in ("\x00", "\r", "\n")):
            field = info.field_name or "field"
            raise ValueError(
                f"{field} must be a non-empty string or None"
            )
        return value

    @field_validator("scheduler_status", "scheduler_code", "deployment_binding_digest")
    @classmethod
    def _validate_status_strings(cls, value: str | None, info: ValidationInfo) -> str | None:
        if value is None:
            return None
        if not value or any(ch in value for ch in ("\x00", "\r", "\n")):
            field = info.field_name or "field"
            raise ValueError(
                f"{field} must be a non-empty string or None"
            )
        return value

    @field_validator("host_key_adopted_fingerprint")
    @classmethod
    def _validate_host_key_fingerprint(cls, value: str | None) -> str | None:
        if value is not None and not _HOST_KEY_FINGERPRINT_RE.match(value):
            raise ValueError(
                "host_key_adopted_fingerprint must look like 'SHA256:...'"
            )
        return value

    @field_validator("run_cwd")
    @classmethod
    def _validate_run_cwd(cls, value: str | None) -> str | None:
        if value is not None and (
            not value.startswith("/")
            or ".." in value.split("/")
            or any(ch in value for ch in ("\x00", "\r", "\n"))
        ):
            raise ValueError("invalid run_cwd")
        return value

    # -- cross-field validation -------------------------------------------

    @model_validator(mode="after")
    def _validate_record_rules(self) -> Self:
        object.__setattr__(self, "shared", self.kind == "shared")
        if self.owner_bucket is None:
            object.__setattr__(self, "owner_bucket", self.owner_client_id)
        if self.scheduler_binding != self.correlation_token:
            raise ValueError(
                "scheduler_binding must equal correlation_token"
            )

        preset_present = bool(
            self.selector is not None
            or self.preset_alias is not None
            or self.preset_binding_digest is not None
            or self.preset_lock_digest is not None
            or self.preset_parent_chain
        )
        if self.schema_version == 3 and preset_present:
            raise ValueError(
                "preset provenance fields require schema_version 4"
            )
        preset_complete = self.schema_version == 4 or (
            self.schema_version in (5, 6, 7) and preset_present
        )
        if preset_complete:
            if self.kind != "private":
                raise ValueError("preset records must be private jobs")
            if not _valid_preset_selector(self.selector):
                raise ValueError("schema 4 selector must be a safe non-empty name")
            if not _valid_preset_selector(self.preset_alias):
                raise ValueError(
                    "schema 4 preset_alias must be a safe non-empty name"
                )
            if self.selector != self.preset_alias:
                raise ValueError("schema 4 selector must equal preset_alias")
            if not _valid_preset_digest(self.preset_binding_digest):
                raise ValueError(
                    "schema 4 preset_binding_digest must be a sha256 digest"
                )
            if not _valid_preset_digest(self.preset_lock_digest):
                raise ValueError(
                    "schema 4 preset_lock_digest must be a sha256 digest"
                )
            if not self.preset_parent_chain:
                raise ValueError("schema 4 preset_parent_chain must not be empty")
            if self.preset_parent_chain[-1] != self.preset_alias:
                raise ValueError(
                    "schema 4 preset_parent_chain must end with preset_alias"
                )
            if len(set(self.preset_parent_chain)) != len(
                self.preset_parent_chain
            ):
                raise ValueError(
                    "schema 4 preset_parent_chain must not repeat aliases"
                )
            if self.parameters:
                raise ValueError(
                    "schema 4 preset records must not carry raw parameters"
                )
            if not self.environment:
                raise ValueError(
                    "schema 4 preset record requires a managed environment"
                )
            if not self.deployment_id:
                raise ValueError(
                    "schema 4 preset record requires a deployment_id"
                )
            if not self.deployment_identity:
                raise ValueError(
                    "schema 4 preset record requires a deployment_identity"
                )
            if not self.recipe_build_revision:
                raise ValueError(
                    "schema 4 preset record requires recipe_build_revision"
                )
            if self.requested_selectors.get("target") != {
                "named": self.preset_alias
            }:
                raise ValueError(
                    "schema 4 requested_selectors.target must name preset_alias"
                )
            identity = self.deployment_identity
            if "target" in identity and identity.get("target") != self.target:
                raise ValueError("schema 4 deployment_identity target mismatch")
            if (
                "deployment_id" in identity
                and identity.get("deployment_id") != self.deployment_id
            ):
                raise ValueError("schema 4 deployment_id mismatch")
            for key in ("queue", "environment", "partition"):
                if key in identity and identity.get(key) != getattr(
                    self, key
                ):
                    raise ValueError(
                        f"schema 4 deployment_identity {key} mismatch"
                    )

        if self.run_mode not in (None, "headless"):
            raise ValueError("invalid run_mode")
        if self.run_mode == "headless" and self.kind != "private":
            raise ValueError("headless records must be private")
        if self.run_mode != "headless" and (
            self.run_command or self.run_env or self.run_cwd is not None
        ):
            raise ValueError("command/env/cwd require headless run_mode")
        if self.run_mode == "headless" and not self.run_command:
            raise ValueError("headless records require run_command")
        if (self.workspace_scope is None) != (self.workspace_mode is None):
            raise ValueError("workspace scope and mode must be set together")
        if self.workspace_scope is not None:
            if self.workspace_scope not in ("private", "shared"):
                raise ValueError("invalid workspace_scope")
            if self.workspace_mode not in ("ro", "rw"):
                raise ValueError("invalid workspace_mode")
            workspace_dir = self.workspace_dir
            if (
                workspace_dir is None
                or not workspace_dir.startswith("/")
                or ".." in workspace_dir.split("/")
                or any(
                    ch in workspace_dir for ch in ("\x00", "\r", "\n")
                )
            ):
                raise ValueError(
                    "workspace records require a safe workspace_dir"
                )
        elif self.workspace_dir is not None:
            raise ValueError("workspace_dir requires workspace scope/mode")
        has_execution_fields = bool(
            self.run_mode is not None
            or self.run_command
            or self.run_env
            or self.run_cwd is not None
            or self.workspace_scope is not None
            or self.workspace_mode is not None
            or self.workspace_dir is not None
        )
        if has_execution_fields and self.schema_version not in (5, 6, 7):
            raise ValueError(
                "headless/workspace fields require schema_version 5"
            )
        if self.placement_overrides and self.schema_version != 7:
            raise ValueError(
                "placement_overrides require schema_version 7"
            )
        try:
            (
                data_handles,
                data_mounts,
                data_audience,
                data_audience_grants,
                data_plan_digest,
                data_attached_clients,
                data_activated_at,
            ) = _validate_data_fields(
                schema_version=self.schema_version,
                data_handles=self.data_handles,
                data_mounts=self.data_mounts,
                data_audience=self.data_audience,
                data_audience_grants=self.data_audience_grants,
                data_plan_digest=self.data_plan_digest,
                data_attached_clients=self.data_attached_clients,
                data_activated_at=self.data_activated_at,
                error_cls=ValueError,
            )
        except ValueError as exc:
            raise ValueError(str(exc)) from None
        object.__setattr__(self, "data_handles", list(data_handles))
        object.__setattr__(
            self, "data_mounts", [dict(item) for item in data_mounts]
        )
        object.__setattr__(self, "data_audience", list(data_audience))
        object.__setattr__(
            self, "data_audience_grants", [dict(item) for item in data_audience_grants]
        )
        object.__setattr__(self, "data_plan_digest", data_plan_digest)
        object.__setattr__(
            self, "data_attached_clients", list(data_attached_clients)
        )
        object.__setattr__(self, "data_activated_at", data_activated_at)
        return self

    @computed_field
    @property
    def created_at_iso(self) -> str | None:
        return _iso(self.created_at)

    @computed_field
    @property
    def updated_at_iso(self) -> str | None:
        return _iso(self.updated_at)


class JobRecordV3(_JobRecordBase[Literal[3]]):
    """Durable job record schema 3 (queue/environment identity)."""


class JobRecordV4(_JobRecordBase[Literal[4]]):
    """Durable job record schema 4 (locked preset provenance)."""


class JobRecordV5(_JobRecordBase[Literal[5]]):
    """Durable job record schema 5 (headless execution/workspace fields)."""


class JobRecordV6(_JobRecordBase[Literal[6]]):
    """Durable job record schema 6 (frozen data-mount selection/ledger)."""


class JobRecordV7(_JobRecordBase[Literal[7]]):
    """Durable job record schema 7 (canonical agent placement overrides)."""


JobRecordModel: TypeAlias = Annotated[
    JobRecordV3 | JobRecordV4 | JobRecordV5 | JobRecordV6 | JobRecordV7,
    Field(discriminator="schema_version"),
]

_REQUIRED_RECORD_KEYS = (
    "job_id",
    "request_id",
    "owner_client_id",
    "target",
    "kind",
)
_READABLE_SCHEMA_VERSIONS = (3, 4, 5, 6, 7)


def _load_model(
    model_type: type[ModelT],
    data: object,
    *,
    boundary: str,
) -> ModelT:
    if not _is_str_mapping(data):
        raise BoundaryError(
            boundary,
            [
                _issue(
                    "",
                    "not_a_mapping",
                    "payload must be a JSON object",
                )
            ],
        )
    try:
        return model_type.model_validate(data)
    except ValidationError as exc:
        raise BoundaryError(boundary, field_issues(exc)) from None


def load_record_model(data: object) -> JobRecordModel:
    """Validate a decoded ``job.json`` mapping and dispatch on schema_version.

    Non-mappings, unsupported envelope/schema versions and Pydantic field
    failures raise :class:`BoundaryError` at ``records.job`` with dotted field
    paths. Versions 1/2 and unknown future versions are rejected explicitly.
    """
    if not _is_str_mapping(data):
        raise BoundaryError(
            "records.job",
            [
                _issue(
                    "",
                    "not_a_mapping",
                    "job record must be a JSON object",
                )
            ],
        )
    missing = [
        name for name in _REQUIRED_RECORD_KEYS if name not in data
    ]
    if missing:
        raise BoundaryError(
            "records.job",
            [
                _issue(name, "missing", "required field is missing")
                for name in missing
            ],
        )
    raw_version = data.get("version")
    if (
        isinstance(raw_version, bool)
        or not isinstance(raw_version, int)
        or raw_version != 2
    ):
        raise BoundaryError(
            "records.job",
            [
                _issue(
                    "version",
                    "unsupported_envelope_version",
                    "unsupported job record envelope version; version 2 is required",
                )
            ],
        )
    raw_schema = data.get("schema_version")
    if isinstance(raw_schema, bool) or not isinstance(raw_schema, int):
        raise BoundaryError(
            "records.job",
            [
                _issue(
                    "schema_version",
                    "invalid_schema_version",
                    "schema_version must be an integer",
                )
            ],
        )
    if raw_schema not in _READABLE_SCHEMA_VERSIONS:
        if raw_schema in (1, 2):
            message = (
                f"unsupported schema_version {raw_schema}: legacy schema "
                "versions 1 and 2 are not readable and have no migration path; "
                "readable versions are 3, 4, 5, 6 and 7"
            )
        else:
            message = (
                f"unsupported schema_version {raw_schema}: readable versions "
                "are 3, 4, 5, 6 and 7"
            )
        raise BoundaryError(
            "records.job",
            [
                _issue(
                    "schema_version",
                    "unsupported_schema_version",
                    message,
                )
            ],
        )
    if raw_schema == 3:
        return _load_model(JobRecordV3, data, boundary="records.job")
    if raw_schema == 4:
        return _load_model(JobRecordV4, data, boundary="records.job")
    if raw_schema == 5:
        return _load_model(JobRecordV5, data, boundary="records.job")
    if raw_schema == 6:
        return _load_model(JobRecordV6, data, boundary="records.job")
    return _load_model(JobRecordV7, data, boundary="records.job")


def load_envelope(raw: bytes | str) -> JobRecordModel:
    """Decode and validate a raw JSON ``job.json`` envelope."""
    if isinstance(raw, bytes):
        try:
            text = raw.decode("utf-8")
        except UnicodeDecodeError:
            raise BoundaryError(
                "records.job",
                [
                    _issue(
                        "",
                        "invalid_encoding",
                        "job record envelope is not valid UTF-8",
                    )
                ],
            ) from None
    else:
        text = raw
    try:
        decoded: object = json.loads(text)
    except (ValueError, TypeError):
        raise BoundaryError(
            "records.job",
            [
                _issue(
                    "",
                    "invalid_json",
                    "job record envelope is not valid JSON",
                )
            ],
        ) from None
    return load_record_model(decoded)


def _dump_resources(resources: ResourcePayload | None) -> dict[str, object] | None:
    if resources is None:
        return None
    return {
        "nodes": resources.nodes,
        "gpus": resources.gpus,
        "cpus": resources.cpus,
        "memory_mib": resources.memory_mib,
    }


def dump_record_model(model: JobRecordModel) -> dict[str, object]:
    """Serialize a validated record to the exact wire form of ``to_dict``."""
    return {
        "version": model.version,
        "schema_version": model.schema_version,
        "job_id": model.job_id,
        "request_id": model.request_id,
        "owner_client_id": model.owner_client_id,
        "target": model.target,
        "kind": model.kind,
        "parameters": dict(model.parameters),
        "state": model.state,
        "slurm_job_id": model.slurm_job_id,
        "cluster": model.cluster,
        "scheduler_state": model.scheduler_state,
        "root_mode": model.root_mode,
        "base_digest": model.base_digest,
        "home": model.home,
        "node": model.node,
        "container_endpoint": model.container_endpoint,
        "relay_endpoint": model.relay_endpoint,
        "relay_host": model.relay_host,
        "relay_port": model.relay_port,
        "relay_pid": model.relay_pid,
        "generation": model.generation,
        "terminal_reason": model.terminal_reason,
        "correlation_token": model.correlation_token,
        "remote_state": model.remote_state,
        "created_at": model.created_at,
        "updated_at": model.updated_at,
        "submitted_at": model.submitted_at,
        "ready_at": model.ready_at,
        "terminal_at": model.terminal_at,
        "created_at_iso": _iso(model.created_at),
        "updated_at_iso": _iso(model.updated_at),
        "pool_id": model.pool_id,
        "partition": model.partition,
        "queue": model.queue,
        "resources": _dump_resources(model.resources),
        "walltime_minutes": model.walltime_minutes,
        "intent_digest": model.intent_digest,
        "plan_digest": model.plan_digest,
        "policy_revision": model.policy_revision,
        "scheduler_binding": model.scheduler_binding,
        "conflicting_slurm_job_ids": list(model.conflicting_slurm_job_ids),
        "resolved_slurm_job_ids": list(model.resolved_slurm_job_ids),
        "charged": model.charged,
        "uncertainty_code": model.uncertainty_code,
        "owner_bucket": model.owner_bucket,
        "shared": model.shared,
        "operator_released": model.operator_released,
        "operator": model.operator,
        "release_reason": model.release_reason,
        "scheduler_evidence": model.scheduler_evidence,
        "confirmed_absent": model.confirmed_absent,
        "settings": dict(model.settings),
        "settings_path": model.settings_path,
        "rendered_sbatch_argv": list(model.rendered_sbatch_argv),
        "rendered_srun_argv": list(model.rendered_srun_argv),
        "rendered_sbatch_script_digest": model.rendered_sbatch_script_digest,
        "rendered_renderer_revision": model.rendered_renderer_revision,
        "placement_overrides": dict(model.placement_overrides),
        "environment": model.environment,
        "deployment_id": model.deployment_id,
        "deployment_identity": dict(model.deployment_identity),
        "recipe_build_revision": model.recipe_build_revision,
        "requested_selectors": dict(model.requested_selectors),
        "selector": model.selector,
        "preset_alias": model.preset_alias,
        "preset_binding_digest": model.preset_binding_digest,
        "preset_lock_digest": model.preset_lock_digest,
        "preset_parent_chain": list(model.preset_parent_chain),
        "run_mode": model.run_mode,
        "run_command": list(model.run_command),
        "run_env": [[key, value] for key, value in model.run_env],
        "run_cwd": model.run_cwd,
        "workspace_scope": model.workspace_scope,
        "workspace_mode": model.workspace_mode,
        "workspace_dir": model.workspace_dir,
        "prepared_sandbox": model.prepared_sandbox,
        "data_handles": list(model.data_handles),
        "data_mounts": [dict(item) for item in model.data_mounts],
        "data_audience": list(model.data_audience),
        "data_audience_grants": [dict(item) for item in model.data_audience_grants],
        "data_plan_digest": model.data_plan_digest,
        "data_attached_clients": list(model.data_attached_clients),
        "data_activated_at": model.data_activated_at,
        "revision": model.revision,
        "scheduler_status": model.scheduler_status,
        "scheduler_code": model.scheduler_code,
        "auth_verified": model.auth_verified,
        "auth_verified_at": model.auth_verified_at,
        "scheduler_running_at": model.scheduler_running_at,
        "deployment_binding_digest": model.deployment_binding_digest,
        "host_key_adopted_fingerprint": model.host_key_adopted_fingerprint,
        "host_key_adopted_at": model.host_key_adopted_at,
    }


# ---------------------------------------------------------------------------
# Per-job sidecar files
# ---------------------------------------------------------------------------


class SubmissionSidecar(ForwardResponse):
    """Known ``submission.json`` fields, carried as JSON values for compatibility."""

    request_id: JsonValue = None
    correlation_token: JsonValue = None
    kind: JsonValue = None
    target: JsonValue = None
    parameters: JsonValue = None
    root_mode: JsonValue = None
    base_digest: JsonValue = None
    home: JsonValue = None
    status: JsonValue = None
    dispatch_state: JsonValue = None
    dispatch_token: JsonValue = None
    reservation_lease: JsonValue = None
    dispatch_lease: JsonValue = None
    slurm_job_id: JsonValue = None
    previous_slurm_job_id: JsonValue = None
    intent_digest: JsonValue = None
    plan_digest: JsonValue = None
    policy_revision: JsonValue = None
    queue: JsonValue = None
    partition: JsonValue = None
    walltime_minutes: JsonValue = None
    resources: JsonValue = None
    pool_id: JsonValue = None
    owner_bucket: JsonValue = None
    scheduler_binding: JsonValue = None
    conflicting_slurm_job_id: JsonValue = None
    conflicting_slurm_job_ids: JsonValue = None
    resolved_slurm_job_ids: JsonValue = None
    settings_path: JsonValue = None
    rendered_sbatch_script_digest: JsonValue = None
    environment: JsonValue = None
    deployment_id: JsonValue = None
    deployment_identity: JsonValue = None
    recipe_build_revision: JsonValue = None
    requested_selectors: JsonValue = None
    selector: JsonValue = None
    preset_alias: JsonValue = None
    preset_binding_digest: JsonValue = None
    preset_lock_digest: JsonValue = None
    preset_parent_chain: JsonValue = None
    data_handles: JsonValue = None
    data_mounts: JsonValue = None
    data_audience: JsonValue = None
    data_audience_grants: JsonValue = None
    data_plan_digest: JsonValue = None
    data_attached_clients: JsonValue = None
    data_activated_at: JsonValue = None
    updated_at: JsonValue = None
    authorized_at: JsonValue = None
    accepted_at: JsonValue = None
    uncertainty_code: JsonValue = None
    terminal_reason: JsonValue = None
    failure_diagnostics: JsonValue = None
    abort_code: JsonValue = None
    late_ack: JsonValue = None
    conflict_ack: JsonValue = None
    operator_released: JsonValue = None
    operator: JsonValue = None
    release_reason: JsonValue = None
    scheduler_evidence: JsonValue = None
    confirmed_absent: JsonValue = None
    unsent_before_dispatch: JsonValue = None


class SchedulerSidecar(ForwardResponse):
    """Known ``scheduler.json`` fields, carried as JSON values."""

    slurm_job_id: JsonValue = None
    cluster: JsonValue = None
    scheduler_state: JsonValue = None
    managed_job_id: JsonValue = None
    scheduler_binding: JsonValue = None
    updated_at: JsonValue = None
    conflicting_slurm_job_id: JsonValue = None
    conflicting_slurm_job_ids: JsonValue = None
    resolved_slurm_job_ids: JsonValue = None
    slurm_job_ids: JsonValue = None
    previous_slurm_job_id: JsonValue = None
    late_ack: JsonValue = None
    conflicting_ack: JsonValue = None


class ReadySidecar(ForwardResponse):
    """Known ``ready.json`` fields, carried as JSON values."""

    node: JsonValue = None
    container_endpoint: JsonValue = None
    relay_endpoint: JsonValue = None
    generation: JsonValue = None
    slurm_job_id: JsonValue = None
    published_at: JsonValue = None


class RelaySidecar(ForwardResponse):
    """Known ``relay.json`` fields, carried as JSON values."""

    endpoint: JsonValue = None
    host: JsonValue = None
    port: JsonValue = None
    pid: JsonValue = None
    generation: JsonValue = None
    updated_at: JsonValue = None


class TerminalSidecar(ForwardResponse):
    """Known ``terminal.json`` fields, carried as JSON values."""

    state: JsonValue = None
    reason: JsonValue = None
    scheduler_state: JsonValue = None
    slurm_job_id: JsonValue = None
    at: JsonValue = None
    authoritative: JsonValue = None
    rejected: JsonValue = None
    failure_diagnostics: JsonValue = None
    aborted_before_dispatch: JsonValue = None
    code: JsonValue = None
    conflicting_slurm_job_id: JsonValue = None
    conflicting_slurm_job_ids: JsonValue = None
    resolved_slurm_job_ids: JsonValue = None
    slurm_job_ids: JsonValue = None
    superseded: JsonValue = None
    superseded_reason: JsonValue = None
    late_slurm_job_id: JsonValue = None
    superseded_at: JsonValue = None
    operator_released: JsonValue = None
    operator: JsonValue = None
    release_reason: JsonValue = None
    scheduler_evidence: JsonValue = None
    confirmed_absent: JsonValue = None
    unsent_before_dispatch: JsonValue = None
    scheduler_absent: JsonValue = None
    cancel_confirmed: JsonValue = None


def load_submission_model(data: object) -> SubmissionSidecar:
    """Validate ``submission.json`` at boundary ``records.submission``."""
    return _load_model(
        SubmissionSidecar, data, boundary="records.submission"
    )


def load_scheduler_model(data: object) -> SchedulerSidecar:
    """Validate ``scheduler.json`` at boundary ``records.scheduler``."""
    return _load_model(
        SchedulerSidecar, data, boundary="records.scheduler"
    )


def load_ready_model(data: object) -> ReadySidecar:
    """Validate ``ready.json`` at boundary ``records.ready``."""
    return _load_model(ReadySidecar, data, boundary="records.ready")


def load_relay_model(data: object) -> RelaySidecar:
    """Validate ``relay.json`` at boundary ``records.relay``."""
    return _load_model(RelaySidecar, data, boundary="records.relay")


def load_terminal_model(data: object) -> TerminalSidecar:
    """Validate ``terminal.json`` at boundary ``records.terminal``."""
    return _load_model(
        TerminalSidecar, data, boundary="records.terminal"
    )
