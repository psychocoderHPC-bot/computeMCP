# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Strict Pydantic v2 models for operator-approved data directory grants.

All models are pure boundary/record validators: they never perform I/O,
network access or environment reads.  Persisted records use ``schema_version
= 1``, reject unknown keys (``extra="forbid"``), are frozen and serialize to
canonical sorted JSON via :meth:`to_json` so digests and on-disk bytes are
deterministic.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from typing import Final, Literal, Self, TypeGuard

from pydantic import Field, JsonValue, field_validator, model_validator

from ..data_paths import DataPathError, normalize_native_path
from .base import ClosedRequest

# ---------------------------------------------------------------------------
# Public constants and scalar types
# ---------------------------------------------------------------------------

MAX_DATA_HANDLES: Final[int] = 32
MAX_ID_SUFFIX: Final[int] = 64
MIN_ID_SUFFIX: Final[int] = 16
MAX_LABEL_LENGTH: Final[int] = 128
MAX_REASON_LENGTH: Final[int] = 2000
MAX_IDEMPOTENCY_KEY_LENGTH: Final[int] = 128
MAX_TARGET_LENGTH: Final[int] = 256
MAX_CLIENT_LENGTH: Final[int] = 256
MAX_PATH_LENGTH: Final[int] = 1024

DATA_REQUEST_PREFIX: Final[str] = "dreq_"
DATA_RESOURCE_PREFIX: Final[str] = "data_"
DATA_GRANT_PREFIX: Final[str] = "dgrant_"
DATA_MOUNTS_CAPABILITY: Final[str] = "data_mounts_v1"

_SUFFIX_PATTERN = f"[A-Za-z0-9_-]{{{MIN_ID_SUFFIX},{MAX_ID_SUFFIX}}}"
DATA_ID_RE: Final[re.Pattern[str]] = re.compile(
    rf"^{DATA_RESOURCE_PREFIX}{_SUFFIX_PATTERN}$"
)
DATA_REQUEST_ID_RE: Final[re.Pattern[str]] = re.compile(
    rf"^{DATA_REQUEST_PREFIX}{_SUFFIX_PATTERN}$"
)
DATA_GRANT_ID_RE: Final[re.Pattern[str]] = re.compile(
    rf"^{DATA_GRANT_PREFIX}{_SUFFIX_PATTERN}$"
)
CLIENT_GENERATION_RE: Final[re.Pattern[str]] = re.compile(
    r"^idg_[0-9a-f]{16,64}$"
)
DIGEST_RE: Final[re.Pattern[str]] = re.compile(r"^sha256:[0-9a-f]{64}$")
_SAFE_JOB_ID_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")

DataAccessMode = Literal["ro", "rw"]
DataRequestState = Literal["pending", "approved", "denied", "cancelled"]
DataGrantState = Literal["active", "revoked"]
DataAvailability = Literal["unchecked", "verified_on_route", "verified_at_start"]
DataResourceAvailability = Literal[
    "unchecked", "verified_on_route", "verified_at_start", "missing", "stale"
]

_ACCESS_MODES = frozenset({"ro", "rw"})

# ---------------------------------------------------------------------------
# Scalar validators
# ---------------------------------------------------------------------------


def _valid_id(value: object, pattern: re.Pattern[str]) -> bool:
    return isinstance(value, str) and pattern.match(value) is not None


def _is_object_list(value: object) -> TypeGuard[list[object]]:
    return isinstance(value, list)


def _is_object_tuple(value: object) -> TypeGuard[tuple[object, ...]]:
    return isinstance(value, tuple)


def validate_data_handle(value: object) -> str:
    """Return a valid resource handle or raise a static :class:`ValueError`."""
    if not isinstance(value, str) or not value:
        raise ValueError("data handle must be a non-empty string")
    if not _valid_id(value, DATA_ID_RE):
        raise ValueError("data handle has an invalid format")
    return value


def validate_request_id(value: object) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("request id must be a non-empty string")
    if not _valid_id(value, DATA_REQUEST_ID_RE):
        raise ValueError("request id has an invalid format")
    return value


def validate_grant_id(value: object) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("grant id must be a non-empty string")
    if not _valid_id(value, DATA_GRANT_ID_RE):
        raise ValueError("grant id has an invalid format")
    return value


def validate_resource_id(value: object) -> str:
    return validate_data_handle(value)


def validate_generation(value: object) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("client generation must be a non-empty string")
    if not CLIENT_GENERATION_RE.match(value):
        raise ValueError("client generation has an invalid format")
    return value


def normalize_handles(value: object) -> tuple[str, ...]:
    """Normalize a job selection handle list to a sorted tuple.

    ``None`` means no data selection.  Only lists/tuples of strings are
    accepted.  Invalid handles, duplicates and lists longer than
    :data:`MAX_DATA_HANDLES` are rejected.
    """
    if value is None:
        return ()
    if _is_object_list(value):
        items: list[object] = list(value)
    elif _is_object_tuple(value):
        items = list(value)
    else:
        raise ValueError("data_handles must be a list of strings or null")
    if len(items) > MAX_DATA_HANDLES:
        raise ValueError("too many data handles")
    normalized: list[str] = []
    seen: set[str] = set()
    for item in items:
        if not isinstance(item, str) or not item:
            raise ValueError("data handle must be a non-empty string")
        if not _valid_id(item, DATA_ID_RE):
            raise ValueError("data handle has an invalid format")
        if item in seen:
            raise ValueError("duplicate data handle")
        seen.add(item)
        normalized.append(item)
    normalized.sort()
    return tuple(normalized)


def normalize_data_handles_field(value: object) -> list[str] | None:
    """Job request field helper converting empty/None selections to ``None``."""
    if value is None:
        return None
    normalized = normalize_handles(value)
    if not normalized:
        return None
    return list(normalized)


# ---------------------------------------------------------------------------
# Common record serialization
# ---------------------------------------------------------------------------


class _DataRecordBase(ClosedRequest):
    """Strict closed record with deterministic JSON serialization."""

    def to_dict(self) -> dict[str, object]:
        return self.model_dump(mode="json")

    def to_json(self) -> str:
        return (
            json.dumps(
                self.to_dict(),
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=True,
                allow_nan=False,
            )
            + "\n"
        )

    @classmethod
    def from_dict(cls, payload: object) -> Self:
        if not isinstance(payload, dict):
            raise ValueError("persisted record must be a JSON object")
        return cls.model_validate(payload)


def _canonical_json_bytes(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")


def _path_validator(value: str) -> str:
    try:
        return normalize_native_path(value, allow_root=False, bind_safe=True)
    except DataPathError as exc:
        raise ValueError(exc.message) from None


def _nonempty_text(value: object, what: str, max_length: int) -> str:
    if not isinstance(value, str):
        raise ValueError(f"{what} must be a string")
    if not value or len(value) > max_length:
        raise ValueError(f"{what} has an invalid length")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise ValueError(f"{what} contains control characters")
    return value


# ---------------------------------------------------------------------------
# Persisted record models
# ---------------------------------------------------------------------------


class DataRequestRecord(_DataRecordBase):
    schema_version: Literal[1] = 1
    request_id: str
    client: str
    client_generation: str
    target: str
    requested_selector: str
    requested_path: str
    requested_access: DataAccessMode
    reason: str
    label: str | None = None
    idempotency_key: str | None = None
    created_at: float
    updated_at: float
    state: DataRequestState = "pending"
    decision_actor: str | None = None
    decision_reason: str | None = None
    decided_at: float | None = None
    approved_path: str | None = None
    approved_mount_path: str | None = None
    approved_access: DataAccessMode | None = None
    resource_id: str | None = None
    grant_id: str | None = None

    @field_validator("request_id")
    @classmethod
    def _validate_request_id(cls, value: str) -> str:
        return validate_request_id(value)

    @field_validator("client_generation")
    @classmethod
    def _validate_generation(cls, value: str) -> str:
        return validate_generation(value)

    @field_validator("client")
    @classmethod
    def _validate_client(cls, value: str) -> str:
        return _nonempty_text(value, "client", MAX_CLIENT_LENGTH)

    @field_validator("target", "requested_selector")
    @classmethod
    def _validate_target(cls, value: str) -> str:
        return _nonempty_text(value, "target", MAX_TARGET_LENGTH)

    @field_validator("requested_path", "approved_path", "approved_mount_path")
    @classmethod
    def _validate_paths(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _path_validator(value)

    @field_validator("reason")
    @classmethod
    def _validate_reason(cls, value: str) -> str:
        return _nonempty_text(value, "reason", MAX_REASON_LENGTH)

    @field_validator("label")
    @classmethod
    def _validate_label(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _nonempty_text(value, "label", MAX_LABEL_LENGTH)

    @field_validator("idempotency_key")
    @classmethod
    def _validate_idempotency_key(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _nonempty_text(
            value, "idempotency key", MAX_IDEMPOTENCY_KEY_LENGTH
        )

    @field_validator("decision_actor", "decision_reason")
    @classmethod
    def _validate_decision_text(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _nonempty_text(value, "decision field", MAX_REASON_LENGTH)

    @field_validator("resource_id")
    @classmethod
    def _validate_resource_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return validate_data_handle(value)

    @field_validator("grant_id")
    @classmethod
    def _validate_grant_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return validate_grant_id(value)

    @model_validator(mode="after")
    def _validate_state_consistency(self) -> Self:
        if self.state == "pending":
            if (
                self.decided_at is not None
                or self.decision_actor is not None
                or self.approved_path is not None
                or self.approved_mount_path is not None
                or self.approved_access is not None
                or self.resource_id is not None
                or self.grant_id is not None
            ):
                raise ValueError("pending request cannot carry decision fields")
        elif self.state == "approved":
            if (
                self.decided_at is None
                or self.approved_path is None
                or self.approved_mount_path is None
                or self.approved_access is None
                or self.resource_id is None
                or self.grant_id is None
            ):
                raise ValueError("approved request requires effective values")
        return self


class DataResourceRecord(_DataRecordBase):
    schema_version: Literal[1] = 1
    resource_id: str
    target: str
    native_path: str
    mount_path: str
    label: str | None = None
    revision: int = Field(default=1, ge=1)
    created_at: float
    updated_at: float
    source_metadata: dict[str, JsonValue] = Field(default_factory=dict)

    @field_validator("resource_id")
    @classmethod
    def _validate_resource_id(cls, value: str) -> str:
        return validate_data_handle(value)

    @field_validator("target")
    @classmethod
    def _validate_target(cls, value: str) -> str:
        return _nonempty_text(value, "target", MAX_TARGET_LENGTH)

    @field_validator("native_path", "mount_path")
    @classmethod
    def _validate_paths(cls, value: str) -> str:
        return _path_validator(value)

    @field_validator("label")
    @classmethod
    def _validate_label(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _nonempty_text(value, "label", MAX_LABEL_LENGTH)


class DataGrantRecord(_DataRecordBase):
    schema_version: Literal[1] = 1
    grant_id: str
    resource_id: str
    resource_revision: int = Field(ge=1)
    client: str
    client_generation: str
    access: DataAccessMode
    state: DataGrantState = "active"
    revision: int = Field(default=1, ge=1)
    provenance_request: str | None = None
    approved_by: str
    approved_at: float
    updated_at: float
    revoked_by: str | None = None
    revoked_at: float | None = None
    reason: str | None = None

    @field_validator("grant_id")
    @classmethod
    def _validate_grant_id(cls, value: str) -> str:
        return validate_grant_id(value)

    @field_validator("resource_id")
    @classmethod
    def _validate_resource_id(cls, value: str) -> str:
        return validate_data_handle(value)

    @field_validator("client_generation")
    @classmethod
    def _validate_generation(cls, value: str) -> str:
        return validate_generation(value)

    @field_validator("client", "approved_by")
    @classmethod
    def _validate_client(cls, value: str) -> str:
        return _nonempty_text(value, "client", MAX_CLIENT_LENGTH)

    @field_validator("provenance_request")
    @classmethod
    def _validate_provenance(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return validate_request_id(value)

    @field_validator("revoked_by")
    @classmethod
    def _validate_revoked_by(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _nonempty_text(value, "revoked_by", MAX_CLIENT_LENGTH)

    @field_validator("reason")
    @classmethod
    def _validate_reason(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _nonempty_text(value, "reason", MAX_REASON_LENGTH)


class DataMountSpec(ClosedRequest):
    handle: str
    grant_id: str
    native_path: str
    mount_path: str
    access: DataAccessMode
    resource_revision: int = Field(ge=1)
    grant_revision: int = Field(ge=1)
    availability: DataAvailability = "unchecked"
    label: str | None = None

    @field_validator("handle")
    @classmethod
    def _validate_handle(cls, value: str) -> str:
        return validate_data_handle(value)

    @field_validator("grant_id")
    @classmethod
    def _validate_grant_id(cls, value: str) -> str:
        return validate_grant_id(value)

    @field_validator("native_path", "mount_path")
    @classmethod
    def _validate_paths(cls, value: str) -> str:
        return _path_validator(value)

    @field_validator("label")
    @classmethod
    def _validate_label(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _nonempty_text(value, "label", MAX_LABEL_LENGTH)

    def digest_dict(self) -> dict[str, object]:
        return {
            "handle": self.handle,
            "grant_id": self.grant_id,
            "native_path": self.native_path,
            "mount_path": self.mount_path,
            "access": self.access,
            "resource_revision": self.resource_revision,
            "grant_revision": self.grant_revision,
        }


def compute_digest(
    *,
    handles: tuple[str, ...],
    mounts: tuple[DataMountSpec, ...],
    shared: bool = False,
    audience: tuple[str, ...] = (),
) -> str:
    """Compute the canonical sha256 digest of a mount plan.

    Shared plans describe one target-wide container and must be equal across
    every eligible client selecting the same shared handles.  Their digest is
    therefore computed from client-independent frozen facts only: sorted
    handles, each shared mount's ``(handle, native_path, mount_path, access,
    resource_revision)`` and the frozen shared audience.  Per-client grant IDs
    and grant revisions are carried separately as audience evidence.  Private
    plans keep the full mount spec (including grant identity/revision) in the
    digest so grant changes fingerprint private selections.
    """
    mount_payloads: list[Mapping[str, object]] = []
    for mount in mounts:
        entry: Mapping[str, object] = mount.digest_dict()
        if shared:
            entry = {
                "handle": mount.handle,
                "native_path": mount.native_path,
                "mount_path": mount.mount_path,
                "access": mount.access,
                "resource_revision": mount.resource_revision,
            }
        mount_payloads.append(entry)
    payload = {
        "handles": list(handles),
        "mounts": mount_payloads,
        "shared": bool(shared),
        "audience": list(audience),
    }
    return "sha256:" + hashlib.sha256(_canonical_json_bytes(payload)).hexdigest()


class AudienceGrantEvidence(ClosedRequest):
    """Frozen per-participant grant evidence for a shared mount plan.

    Ordered by ``(handle, client)`` and excluded from the plan digest so it can
    be carried as additive record evidence without changing mount semantics.
    """

    handle: str
    client: str
    grant_id: str
    grant_revision: int = Field(ge=1)
    access: DataAccessMode
    resource_revision: int = Field(ge=1)

    @field_validator("handle")
    @classmethod
    def _validate_handle(cls, value: str) -> str:
        return validate_data_handle(value)

    @field_validator("client")
    @classmethod
    def _validate_client(cls, value: str) -> str:
        return _nonempty_text(value, "client", MAX_CLIENT_LENGTH)

    @field_validator("grant_id")
    @classmethod
    def _validate_grant_id(cls, value: str) -> str:
        return validate_grant_id(value)


class DataMountPlan(_DataRecordBase):
    handles: tuple[str, ...]
    mounts: tuple[DataMountSpec, ...]
    shared: bool = False
    audience: tuple[str, ...] = ()
    digest: str
    audience_grants: tuple[AudienceGrantEvidence, ...] = ()

    @field_validator("handles", mode="before")
    @classmethod
    def _normalize_handles(cls, value: object) -> tuple[str, ...]:
        if value is None:
            raise ValueError("handles must be a list of strings")
        return normalize_handles(value)

    @field_validator("audience", mode="before")
    @classmethod
    def _normalize_audience(cls, value: object) -> tuple[str, ...]:
        if value is None:
            return ()
        if _is_object_list(value):
            items: list[object] = list(value)
        elif _is_object_tuple(value):
            items = list(value)
        else:
            raise ValueError("audience must be a list of strings")
        result: list[str] = []
        seen: set[str] = set()
        for item in items:
            if not isinstance(item, str) or not item:
                raise ValueError("audience entries must be non-empty strings")
            if len(item) > MAX_CLIENT_LENGTH:
                raise ValueError("audience entry is too long")
            if item in seen:
                continue
            seen.add(item)
            result.append(item)
        result.sort()
        return tuple(result)

    @field_validator("mounts", mode="before")
    @classmethod
    def _normalize_mounts(cls, value: object) -> tuple[object, ...]:
        if _is_object_list(value):
            items: list[object] = list(value)
        elif _is_object_tuple(value):
            items = list(value)
        else:
            raise ValueError("mounts must be a list")
        return tuple(items)

    @field_validator("digest")
    @classmethod
    def _validate_digest(cls, value: str) -> str:
        if not DIGEST_RE.match(value):
            raise ValueError("plan digest has an invalid format")
        return value

    @field_validator("audience_grants", mode="before")
    @classmethod
    def _normalize_audience_grants(cls, value: object) -> tuple[object, ...]:
        if value is None:
            return ()
        if _is_object_list(value):
            items: list[object] = list(value)
        elif _is_object_tuple(value):
            items = list(value)
        else:
            raise ValueError("audience_grants must be a list")
        return tuple(items)

    @model_validator(mode="after")
    def _validate_plan(self) -> Self:
        if list(self.handles) != sorted(self.handles):
            raise ValueError("handles must be sorted")
        if self.audience_grants:
            keys = [
                (item.handle, item.client) for item in self.audience_grants
            ]
            if keys != sorted(keys) or len(set(keys)) != len(keys):
                raise ValueError(
                    "audience_grants must be sorted and unique by handle/client"
                )
            for item in self.audience_grants:
                if item.handle not in self.handles:
                    raise ValueError(
                        "audience_grants handle must be selected"
                    )
        if len(set(self.audience)) != len(self.audience) or list(
            self.audience
        ) != sorted(self.audience):
            raise ValueError("audience must be sorted and unique")
        mount_handles = tuple(mount.handle for mount in self.mounts)
        if mount_handles != tuple(sorted(mount_handles)):
            raise ValueError("mounts must be ordered by handle")
        if mount_handles != self.handles:
            raise ValueError("mounts must match selected handles")
        expected = compute_digest(
            handles=self.handles,
            mounts=self.mounts,
            shared=self.shared,
            audience=self.audience,
        )
        if self.digest != expected:
            raise ValueError("plan digest does not match contents")
        return self


class DataActivationRequest(_DataRecordBase):
    job_id: str
    deployment_generation: int = Field(ge=0)
    nonce: str
    plan_digest: str
    target: str
    shared: bool
    handles: tuple[str, ...]
    requested_at: float

    @field_validator("job_id")
    @classmethod
    def _validate_job_id(cls, value: str) -> str:
        if not _SAFE_JOB_ID_RE.match(value):
            raise ValueError("job id has an invalid format")
        return value

    @field_validator("nonce")
    @classmethod
    def _validate_nonce(cls, value: str) -> str:
        return _nonempty_text(value, "nonce", 256)

    @field_validator("plan_digest")
    @classmethod
    def _validate_plan_digest(cls, value: str) -> str:
        if not DIGEST_RE.match(value):
            raise ValueError("plan digest has an invalid format")
        return value

    @field_validator("target")
    @classmethod
    def _validate_target(cls, value: str) -> str:
        return _nonempty_text(value, "target", MAX_TARGET_LENGTH)

    @field_validator("handles", mode="before")
    @classmethod
    def _normalize_handles(cls, value: object) -> tuple[str, ...]:
        if value is None:
            raise ValueError("handles must be a list of strings")
        return normalize_handles(value)


class DataActivationDecision(_DataRecordBase):
    job_id: str
    deployment_generation: int = Field(ge=0)
    nonce: str
    plan_digest: str
    allowed: bool
    reason_code: str | None = None
    issued_at: float
    expires_at: float

    @field_validator("job_id")
    @classmethod
    def _validate_job_id(cls, value: str) -> str:
        if not _SAFE_JOB_ID_RE.match(value):
            raise ValueError("job id has an invalid format")
        return value

    @field_validator("nonce")
    @classmethod
    def _validate_nonce(cls, value: str) -> str:
        return _nonempty_text(value, "nonce", 256)

    @field_validator("plan_digest")
    @classmethod
    def _validate_plan_digest(cls, value: str) -> str:
        if not DIGEST_RE.match(value):
            raise ValueError("plan digest has an invalid format")
        return value

    @field_validator("reason_code")
    @classmethod
    def _validate_reason_code(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _nonempty_text(value, "reason_code", 128)

    @model_validator(mode="after")
    def _validate_window(self) -> Self:
        if self.expires_at < self.issued_at:
            raise ValueError("decision expiry precedes issue time")
        if self.allowed and self.reason_code is not None:
            raise ValueError("allowed decision cannot carry a reason code")
        return self


# ---------------------------------------------------------------------------
# Request / query models
# ---------------------------------------------------------------------------


def _validate_optional_override_path(value: str | None) -> str | None:
    if value is None:
        return None
    return _path_validator(value)


def _validate_optional_reason(value: str | None) -> str | None:
    if value is None:
        return None
    return _nonempty_text(value, "reason", MAX_REASON_LENGTH)


def _validate_optional_label(value: str | None) -> str | None:
    if value is None:
        return None
    return _nonempty_text(value, "label", MAX_LABEL_LENGTH)


def _validate_optional_target(value: str | None) -> str | None:
    if value is None:
        return None
    return _nonempty_text(value, "target", MAX_TARGET_LENGTH)


class DataRequestCreateRequest(ClosedRequest):
    target: str
    path: str
    access: DataAccessMode
    reason: str
    label: str | None = None
    request_id: str | None = None

    @field_validator("target")
    @classmethod
    def _validate_target(cls, value: str) -> str:
        return _nonempty_text(value, "target", MAX_TARGET_LENGTH)

    @field_validator("path")
    @classmethod
    def _validate_path(cls, value: str) -> str:
        return _path_validator(value)

    @field_validator("reason")
    @classmethod
    def _validate_reason(cls, value: str) -> str:
        return _nonempty_text(value, "reason", MAX_REASON_LENGTH)

    @field_validator("label")
    @classmethod
    def _validate_label(cls, value: str | None) -> str | None:
        return _validate_optional_label(value)

    @field_validator("request_id")
    @classmethod
    def _validate_idempotency_key(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _nonempty_text(
            value, "idempotency key", MAX_IDEMPOTENCY_KEY_LENGTH
        )


class DataRequestCancelRequest(ClosedRequest):
    request_id: str
    reason: str | None = None

    @field_validator("request_id")
    @classmethod
    def _validate_request_id(cls, value: str) -> str:
        return validate_request_id(value)

    @field_validator("reason")
    @classmethod
    def _validate_reason(cls, value: str | None) -> str | None:
        return _validate_optional_reason(value)


class DataRequestStatusRequest(ClosedRequest):
    request_id: str

    @field_validator("request_id")
    @classmethod
    def _validate_request_id(cls, value: str) -> str:
        return validate_request_id(value)


class DataRequestsListRequest(ClosedRequest):
    target: str | None = None
    status: DataRequestState | Literal["all"] | None = "pending"
    for_client: str | None = None
    client_regex: str | None = None
    path: str | None = None
    path_regex: str | None = None
    approved_by: str | None = None
    cursor: str | None = None
    limit: int = Field(default=50, ge=1, le=200)

    @field_validator("target")
    @classmethod
    def _validate_target(cls, value: str | None) -> str | None:
        return _validate_optional_target(value)

    @field_validator("for_client", "approved_by")
    @classmethod
    def _validate_client_text(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _nonempty_text(value, "client filter", MAX_CLIENT_LENGTH)

    @field_validator("path")
    @classmethod
    def _validate_path(cls, value: str | None) -> str | None:
        return _validate_optional_override_path(value)

    @field_validator("client_regex", "path_regex")
    @classmethod
    def _validate_regex_text(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if not value or len(value) > 256:
            raise ValueError("regex filter has an invalid length")
        return value

    @field_validator("cursor")
    @classmethod
    def _validate_cursor(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if not value or len(value) > 4096:
            raise ValueError("cursor has an invalid length")
        return value

    @model_validator(mode="after")
    def _validate_exclusive(self) -> Self:
        if self.for_client is not None and self.client_regex is not None:
            raise ValueError("for_client and client_regex are mutually exclusive")
        if self.path is not None and self.path_regex is not None:
            raise ValueError("path and path_regex are mutually exclusive")
        return self


class DataGrantListRequest(ClosedRequest):
    target: str | None = None
    status: DataGrantState | Literal["all"] | None = "active"
    for_client: str | None = None
    client_regex: str | None = None
    path: str | None = None
    path_regex: str | None = None
    approved_by: str | None = None
    cursor: str | None = None
    limit: int = Field(default=50, ge=1, le=200)

    @field_validator("target")
    @classmethod
    def _validate_target(cls, value: str | None) -> str | None:
        return _validate_optional_target(value)

    @field_validator("for_client", "approved_by")
    @classmethod
    def _validate_client_text(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _nonempty_text(value, "client filter", MAX_CLIENT_LENGTH)

    @field_validator("path")
    @classmethod
    def _validate_path(cls, value: str | None) -> str | None:
        return _validate_optional_override_path(value)

    @field_validator("client_regex", "path_regex")
    @classmethod
    def _validate_regex_text(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if not value or len(value) > 256:
            raise ValueError("regex filter has an invalid length")
        return value

    @field_validator("cursor")
    @classmethod
    def _validate_cursor(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if not value or len(value) > 4096:
            raise ValueError("cursor has an invalid length")
        return value

    @model_validator(mode="after")
    def _validate_exclusive(self) -> Self:
        if self.for_client is not None and self.client_regex is not None:
            raise ValueError("for_client and client_regex are mutually exclusive")
        if self.path is not None and self.path_regex is not None:
            raise ValueError("path and path_regex are mutually exclusive")
        return self


class DataListRequest(ClosedRequest):
    target: str
    path: str | None = None
    cursor: str | None = None
    limit: int = Field(default=50, ge=1, le=200)

    @field_validator("target")
    @classmethod
    def _validate_target(cls, value: str) -> str:
        return _nonempty_text(value, "target", MAX_TARGET_LENGTH)

    @field_validator("path")
    @classmethod
    def _validate_path(cls, value: str | None) -> str | None:
        return _validate_optional_override_path(value)

    @field_validator("cursor")
    @classmethod
    def _validate_cursor(cls, value: str | None) -> str | None:
        if value is None:
            return None
        if not value or len(value) > 4096:
            raise ValueError("cursor has an invalid length")
        return value


class DataResourceListRequest(DataListRequest):
    pass


class DataResolveRequest(ClosedRequest):
    target: str
    path: str
    access: DataAccessMode

    @field_validator("target")
    @classmethod
    def _validate_target(cls, value: str) -> str:
        return _nonempty_text(value, "target", MAX_TARGET_LENGTH)

    @field_validator("path")
    @classmethod
    def _validate_path(cls, value: str) -> str:
        try:
            return normalize_native_path(value, allow_root=True, bind_safe=True)
        except DataPathError as exc:
            raise ValueError(exc.message) from None


class DataReleaseRequest(ClosedRequest):
    grant_id: str
    reason: str | None = None

    @field_validator("grant_id")
    @classmethod
    def _validate_grant_id(cls, value: str) -> str:
        return validate_grant_id(value)

    @field_validator("reason")
    @classmethod
    def _validate_reason(cls, value: str | None) -> str | None:
        return _validate_optional_reason(value)


class DataApproveRequest(ClosedRequest):
    access: DataAccessMode | None = None
    path: str | None = None
    mount_at: str | None = None
    label: str | None = None
    reason: str | None = None

    @field_validator("path", "mount_at")
    @classmethod
    def _validate_paths(cls, value: str | None) -> str | None:
        return _validate_optional_override_path(value)

    @field_validator("label")
    @classmethod
    def _validate_label(cls, value: str | None) -> str | None:
        return _validate_optional_label(value)

    @field_validator("reason")
    @classmethod
    def _validate_reason(cls, value: str | None) -> str | None:
        return _validate_optional_reason(value)


class DataDenyRequest(ClosedRequest):
    reason: str | None = None

    @field_validator("reason")
    @classmethod
    def _validate_reason(cls, value: str | None) -> str | None:
        return _validate_optional_reason(value)


class DataRevokeRequest(ClosedRequest):
    reason: str | None = None

    @field_validator("reason")
    @classmethod
    def _validate_reason(cls, value: str | None) -> str | None:
        return _validate_optional_reason(value)


class DataGrantCreateRequest(ClosedRequest):
    target: str
    for_client: str
    path: str
    access: DataAccessMode
    mount_at: str | None = None
    label: str | None = None
    reason: str | None = None

    @field_validator("target")
    @classmethod
    def _validate_target(cls, value: str) -> str:
        return _nonempty_text(value, "target", MAX_TARGET_LENGTH)

    @field_validator("for_client")
    @classmethod
    def _validate_client(cls, value: str) -> str:
        return _nonempty_text(value, "client", MAX_CLIENT_LENGTH)

    @field_validator("path", "mount_at")
    @classmethod
    def _validate_paths(cls, value: str | None) -> str | None:
        if value is None:
            return None
        return _path_validator(value)

    @field_validator("label")
    @classmethod
    def _validate_label(cls, value: str | None) -> str | None:
        return _validate_optional_label(value)

    @field_validator("reason")
    @classmethod
    def _validate_reason(cls, value: str | None) -> str | None:
        return _validate_optional_reason(value)


__all__ = [
    "CLIENT_GENERATION_RE",
    "DATA_GRANT_ID_RE",
    "DATA_GRANT_PREFIX",
    "DATA_ID_RE",
    "DATA_MOUNTS_CAPABILITY",
    "DATA_REQUEST_ID_RE",
    "DATA_REQUEST_PREFIX",
    "DATA_RESOURCE_PREFIX",
    "DIGEST_RE",
    "MAX_DATA_HANDLES",
    "AudienceGrantEvidence",
    "DataAccessMode",
    "DataActivationDecision",
    "DataActivationRequest",
    "DataApproveRequest",
    "DataAvailability",
    "DataResourceAvailability",
    "DataDenyRequest",
    "DataGrantCreateRequest",
    "DataGrantListRequest",
    "DataGrantRecord",
    "DataGrantState",
    "DataListRequest",
    "DataMountPlan",
    "DataMountSpec",
    "DataReleaseRequest",
    "DataRequestCancelRequest",
    "DataRequestCreateRequest",
    "DataRequestRecord",
    "DataRequestState",
    "DataRequestStatusRequest",
    "DataRequestsListRequest",
    "DataResolveRequest",
    "DataResourceListRequest",
    "DataResourceRecord",
    "DataRevokeRequest",
    "compute_digest",
    "normalize_data_handles_field",
    "normalize_handles",
    "validate_data_handle",
    "validate_generation",
    "validate_grant_id",
    "validate_request_id",
    "validate_resource_id",
]
