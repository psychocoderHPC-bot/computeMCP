# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Scoped Slurm inspection, inventory and diagnostics.

This module is the policy-side service behind ``POST /v1/targets/{target}/slurm``
and ``POST /v1/jobs/{job_id}/diagnose``.  It performs authorization, rate
limiting, caching, pagination, response projection and fail-closed handling.
It never imports the gateway and it never talks to SSH or a scheduler directly:
a transport object is injected (or lazily wired through the default factory) and
must expose ``inspect(target, InspectRequest) -> RemoteResult`` with the frozen
field names from the interface contract.

Design boundaries:

* The public transport dataclasses (``InspectRequest``, ``InspectFilters``,
  ``RemoteResult``, ``CapabilitySet``) live in :mod:`compute_mcp.bundle`.  This
  module only builds requests through
  :meth:`SlurmInspectionService.build_request` and reads responses through
  attribute/mapping access; the default wiring imports the bundle types lazily
  so tests can inject a self-contained stub.
* Every operation is authorized independently from the authenticated principal
  (never a request parameter) and the frozen policy snapshot.  Hidden and absent
  objects raise the identical ``not_found`` error.
* Cache keys include principal, target, operation, resolved filter and policy
  revision.  Cached data is never shared across principals and is invalidated
  when the policy revision changes.  Cursors are opaque HMAC-signed tokens bound
  to the same key.
* Every remote failure (malformed, truncated, control characters, oversized,
  timeout, unavailable, unsupported capability/helper) fails closed: no partial
  rows and no cache write.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import hashlib
import hmac
import inspect as inspectlib
import json
import math
import os
import re
import secrets
import time
import unicodedata
import uuid
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any

from .config import TargetConfig
from .jobs import (
    operator_principal_allowed,
    RATE_BUCKET_BY_OPERATION,
    REMOTE_COSTS,
    JobRecord,
    JobStore,
    ManagedBindingError,
    ManagedBindingEvidence,
    ManagedBindingExpectation,
    accounting_active_observation_matches,
    accounting_cancelled_before_start,
    accounting_evidence_matches,
    accounting_interval_matches,
    accounting_timestamp_order,
    managed_binding_expectation,
    normalize_scheduler_state,
    parse_scheduler_timestamp,
    preset_job_record_authorized,
    scheduler_state_class,
    scheduler_state_is_terminal,
    store_scan_error_blocks,
    target_config_cluster_id,
    validate_job_id,
    verify_managed_binding_records,
    verify_managed_binding_row,
)
from .slurm_policy import (
    ClientSlurmPolicy,
    PolicyDenied,
    PolicyError,
    PolicyRevision,
    PolicySnapshot,
    QueueProfile,
    StubQueue,
    TargetSlurmPolicy,
    deployment_digest_for,
    deployment_identity_for,
    deployment_id_for,
    environment_granted,
    queue_access,
    queue_environments_granted,
    queue_visible,
    resolve_partition_selector,
    shared_use_granted,
)

if TYPE_CHECKING:  # pragma: no cover - typing only
    from .bundle import RemoteResult

__all__ = [
    "INSPECT_OPERATIONS",
    "InspectionPage",
    "InventorySnapshot",
    "SlurmInspectionService",
    "diagnose_job",
    "inspect_slurm",
]

#: Frozen operation enum for the inspection service.
INSPECT_OPERATIONS: tuple[str, ...] = (
    "partitions",
    "jobs",
    "accounting",
    "diagnose",
    "discover_partitions",
    "own_associations",
    "nodes",
)

_INSPECT_POLICY_OPERATIONS = frozenset(
    {"partitions", "jobs", "accounting", "diagnose", "nodes"}
)
#: Operations that may serve an expired cache entry (stale=True) up to the
#: maximum stale display age when the refresh fails.  Accounting, diagnose and
#: association data never display stale rows.
_STALE_ALLOWED_OPERATIONS = frozenset(
    {"partitions", "discover_partitions", "jobs"}
)

# Frozen inspection defaults.
_DEFAULT_TIMEOUT_SECONDS = 10
_MAX_TIMEOUT_SECONDS = 120
_DEFAULT_MAX_OUTPUT_BYTES = 262144
_MAX_OUTPUT_BYTES_LIMIT = 1048576
_DEFAULT_CACHE_SECONDS = 30
_DEFAULT_MAX_STALE_DISPLAY_SECONDS = 300
_DEFAULT_PAGE_SIZE = 100
_MAX_PAGE_SIZE = 500
_DEFAULT_CURSOR_TTL_SECONDS = 600
_DEFAULT_CURSOR_MAX_OFFSET = 10000
_DEFAULT_ROUTE_CONCURRENCY = 4
_DEFAULT_PRINCIPAL_CONCURRENCY = 2
_DEFAULT_KILL_GRACE_SECONDS = 2.0
_MAX_RECORDS = 50000
#: Bound for the expanded parsed-record structure, independent of the raw
#: helper stdout byte budget (one JSON record per node expands well beyond its
#: compact scheduler line).
_MAX_PARSED_RECORD_BYTES = 8 * 1024 * 1024
_MAX_CACHE_ENTRIES = 256
_MAX_CACHE_ENTRIES_PER_PRINCIPAL = 64
_MAX_CURSOR_BYTES = 2048

# Identifier shapes mirror the fixed helper protocol.
_IDENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_QUEUE_ALIAS_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
_SAFE_WORD_RE = re.compile(r"^[A-Za-z0-9_.:@+-]{1,256}$")
_FEATURE_RE = re.compile(r"^[A-Za-z0-9_.:@+(),-]{1,256}$")
_MAX_PARTITION_LIST_ITEMS = 16
_MAX_SKIPPED_RECORDS = 64
_USER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.+-]{0,63}$")
_SCHEDULER_ID_RE = re.compile(r"^[0-9]{1,20}$")
_ELAPSED_RE = re.compile(r"^[0-9:-]{1,32}$")
_EXIT_CODE_RE = re.compile(r"^[0-9]{1,4}:[0-9]{1,4}$")
_QOS_RE = re.compile(r"^[A-Za-z0-9_.+-]+(?:,[A-Za-z0-9_.+-]+)*$")
_OBSERVED_AT_RE = re.compile(r"^[A-Za-z0-9:.+_-]{4,64}$")
_REMOTE_CODE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")

_ALLOCATED_STATES = frozenset(
    {"allocated", "completing", "reserved", "busy"}
)
_STATE_RE = re.compile(r"^[A-Za-z0-9_+.-]+(?: .*)?$")
_REASON_RE = re.compile(r"^[A-Za-z0-9_.:+@ ,()/\[\]-]{1,128}$")
_STATUS_VALUES = frozenset(
    {"terminal", "pending", "running", "other", "unknown"}
)

_PARTITION_KEYS = frozenset(
    {
        "partition",
        "node",
        "state",
        "state_flags",
        "unavailable",
        "cpus",
        "memory_mib",
        "gres",
        "gpus",
        "gpu_count",
        "features",
        "partition_state",
        "partition_unavailable",
        "partition_time_limit_minutes",
        "partition_time_limit_unlimited",
        "partition_node_count",
    }
)
_NODE_KEYS = frozenset(
    {
        "partition",
        "node",
        "state",
        "state_flags",
        "unavailable",
        "reason",
        "cpus",
        "memory_mib",
        "gres",
        "gpus",
        "gpu_count",
        "features",
        "partition_state",
        "partition_unavailable",
    }
)
_JOB_KEYS = frozenset(
    {
        "source",
        "scheduler_id",
        "state",
        "partition",
        "job_name",
        "user",
        "cpus",
        "nodes",
        "time",
        "nodelist",
        "reason",
        "estimated_start",
    }
)
_JOB_OPTIONAL_KEYS = frozenset(
    {
        "normalized_state",
        "state_class",
        "comment",
        "managed_job_id",
        "cluster",
    }
)
_ACCOUNTING_KEYS = frozenset(
    {
        "source",
        "scheduler_id",
        "state",
        "partition",
        "account",
        "user",
        "elapsed",
        "exit_code",
        "start",
        "end",
    }
)
_ACCOUNTING_OPTIONAL_KEYS = frozenset(
    {
        "normalized_state",
        "state_class",
        "submit",
        "job_name",
        "comment",
        "cluster",
        "managed_job_id",
        "node_list",
        "timed_out",
        "derived_exit_code",
        "reason",
    }
)
_ACCOUNTING_NEW_KEYS = (
    "node_list",
    "timed_out",
    "derived_exit_code",
    "reason",
)
_SACCT_FIELD_VARIANT_TIMED_OUT = "timed_out"
_SACCT_FIELD_VARIANT_BASE = "base"
_SACCT_FIELD_VARIANTS = frozenset(
    {_SACCT_FIELD_VARIANT_TIMED_OUT, _SACCT_FIELD_VARIANT_BASE}
)
_ASSOCIATION_KEYS = frozenset(
    {
        "source",
        "user",
        "account",
        "partition",
        "qos",
        "default_qos",
        "max_nodes",
        "max_nodes_unlimited",
    }
)
_GPU_ENTRY_KEYS = frozenset({"type", "count"})


# ---------------------------------------------------------------------------
# Public result types
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class InspectionPage:
    """One paginated inspection result."""

    operation: str
    observed_at: str | None
    stale: bool
    policy_revision: PolicyRevision
    rows: tuple[Mapping[str, object], ...]
    next_cursor: str | None
    unavailable: bool
    zero_capacity: bool
    selection: Mapping[str, object] | None = None
    code: str | None = None
    #: True when more rows exist beyond the configured cursor offset cap.
    #: Consumers must not treat such a page as a complete result set.
    incomplete: bool = False

    @property
    def cap_exceeded(self) -> bool:
        return self.incomplete

    def to_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "operation": self.operation,
            "observed_at": self.observed_at,
            "stale": self.stale,
            "policy_revision": self.policy_revision,
            "rows": [dict(row) for row in self.rows],
            "next_cursor": self.next_cursor,
            "unavailable": self.unavailable,
            "zero_capacity": self.zero_capacity,
        }
        if self.selection is not None:
            payload["selection"] = _copy_value(dict(self.selection))
        if self.code is not None:
            payload["code"] = self.code
        if self.incomplete:
            payload["incomplete"] = True
        return payload


@dataclass(frozen=True)
class InventorySnapshot:
    """Deduplicated discovery inventory (partition summaries and shapes)."""

    observed_at: str | None
    stale: bool
    partitions: tuple[Mapping[str, object], ...]
    node_shapes: tuple[Mapping[str, object], ...]
    selection: Mapping[str, object] | None = None

    def to_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "observed_at": self.observed_at,
            "stale": self.stale,
            "partitions": [dict(row) for row in self.partitions],
            "node_shapes": [dict(row) for row in self.node_shapes],
        }
        if self.selection is not None:
            payload["selection"] = _copy_value(dict(self.selection))
        return payload


# ---------------------------------------------------------------------------
# Internal errors / helpers
# ---------------------------------------------------------------------------


class _ProjectionError(Exception):
    """Remote records could not be projected safely; fail closed."""


class _LocalUnavailable(Exception):
    """A required local dependency (registry, binding) is unavailable."""


def _not_found() -> PolicyError:
    # Identical error for hidden and absent objects (no hidden inventory).
    return PolicyError("not_found", "the requested object is not available")


def _invalid(message: str) -> PolicyError:
    return PolicyError("invalid_request", message)


def _denied(message: str = "operation denied") -> PolicyDenied:
    return PolicyDenied(message)


def _iso(timestamp: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(timestamp))


def _coerce_now(now: object) -> float:
    if now is None:
        return time.time()
    if isinstance(now, bool) or not isinstance(now, (int, float)):
        raise _invalid("now must be a finite epoch timestamp")
    value = float(now)
    if not math.isfinite(value):
        raise _invalid("now must be a finite epoch timestamp")
    return value


def _clean_str(
    value: object,
    *,
    field: str,
    max_len: int = 256,
    allow_none: bool = False,
    allow_empty: bool = False,
) -> str | None:
    if value is None:
        if allow_none:
            return None
        raise _ProjectionError(f"{field} must be a string")
    if not isinstance(value, str):
        raise _ProjectionError(f"{field} must be a string")
    if len(value) > max_len:
        raise _ProjectionError(f"{field} is too long")
    if not allow_empty and not value:
        raise _ProjectionError(f"{field} is empty")
    for ch in value:
        code = ord(ch)
        if code < 0x20 or 0x7F <= code <= 0x9F:
            raise _ProjectionError(f"{field} contains control characters")
        # Reject all Unicode control/format/separator characters too:
        # C1 controls, bidi overrides, zero-width joiners and line/paragraph
        # separators are all output-spoofing vectors in projected text.
        if unicodedata.category(ch) in ("Cc", "Cf", "Cs", "Zl", "Zp"):
            raise _ProjectionError(f"{field} contains control characters")
    return value


def _clean_int(
    value: object,
    *,
    field: str,
    minimum: int = 0,
    maximum: int = 2**63 - 1,
    allow_none: bool = False,
) -> int | None:
    if value is None:
        if allow_none:
            return None
        raise _ProjectionError(f"{field} must be an integer")
    if isinstance(value, bool) or not isinstance(value, int):
        raise _ProjectionError(f"{field} must be an integer")
    if value < minimum or value > maximum:
        raise _ProjectionError(f"{field} is out of range")
    return value


def _clean_bool(value: object, *, field: str) -> bool:
    if not isinstance(value, bool):
        raise _ProjectionError(f"{field} must be a boolean")
    return value


def _clean_identifier(
    value: object,
    *,
    field: str,
    required: bool = True,
) -> str | None:
    if value is None:
        if required:
            raise _ProjectionError(f"{field} is required")
        return None
    if not isinstance(value, str):
        raise _ProjectionError(f"{field} must be a string")
    if len(value) > 128 or not _IDENT_RE.match(value):
        raise _ProjectionError(f"{field} is invalid")
    return value


def _clean_partition_field(
    value: object, *, field: str, required: bool = True
) -> str | None:
    """Validate a single partition or a bounded comma-separated list."""
    if value is None:
        if required:
            raise _ProjectionError(f"{field} is required")
        return None
    if not isinstance(value, str):
        raise _ProjectionError(f"{field} must be a string")
    text = value.strip()
    if not text:
        if required:
            raise _ProjectionError(f"{field} is empty")
        return None
    if len(text) > 256:
        raise _ProjectionError(f"{field} is invalid")
    parts = text.split(",")
    if len(parts) > _MAX_PARTITION_LIST_ITEMS:
        raise _ProjectionError(f"{field} is invalid")
    for part in parts:
        if not _IDENT_RE.match(part):
            raise _ProjectionError(f"{field} is invalid")
    return ",".join(parts)


def _validate_filter_identifier(
    value: object, *, field: str, queue: bool = False
) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise _invalid(f"{field} must be a string")
    pattern = _QUEUE_ALIAS_RE if queue else _IDENT_RE
    if not pattern.match(value):
        raise _invalid(f"invalid {field}")
    return value


def _validate_observed_at(value: object) -> str:
    if value is None:
        raise _ProjectionError("observed_at is required for ok results")
    if not isinstance(value, str):
        raise _ProjectionError("observed_at must be a string")
    if len(value) > 64 or not _OBSERVED_AT_RE.match(value):
        raise _ProjectionError("observed_at is malformed")
    return value


def _parse_slurm_time(value: object) -> float | None:
    """Compatibility wrapper around the shared scheduler timestamp parser."""
    return parse_scheduler_timestamp(value)


def _require_record_keys(
    row: Mapping[str, object],
    required: frozenset[str],
    optional: frozenset[str],
    field: str,
) -> None:
    keys = set(row.keys())
    missing = sorted(required - keys)
    extra = sorted(keys - required - optional)
    if missing:
        raise _ProjectionError(
            f"{field} record is missing fields: {', '.join(missing)}"
        )
    if extra:
        raise _ProjectionError(
            f"{field} record has unknown fields: {', '.join(extra)}"
        )


def _split_hostlist_groups(value: str) -> list[str]:
    groups: list[str] = []
    start = 0
    depth = 0
    for index, ch in enumerate(value):
        if ch == "[":
            if depth:
                raise _ProjectionError("nested hostlist range")
            depth = 1
        elif ch == "]":
            if not depth:
                raise _ProjectionError("unmatched hostlist bracket")
            depth = 0
        elif ch == "," and depth == 0:
            part = value[start:index]
            if not part:
                raise _ProjectionError("empty hostlist group")
            groups.append(part)
            start = index + 1
    if depth:
        raise _ProjectionError("unterminated hostlist range")
    last = value[start:]
    if not last:
        raise _ProjectionError("empty hostlist group")
    groups.append(last)
    if len(groups) > 64:
        raise _ProjectionError("too many hostlist groups")
    return groups


def _validate_hostlist_range(content: str) -> None:
    if not content or len(content) > 256:
        raise _ProjectionError("invalid hostlist range")
    if "[" in content or "]" in content:
        raise _ProjectionError("nested hostlist range")
    items = content.split(",")
    if len(items) > 64:
        raise _ProjectionError("too many hostlist range items")
    for item in items:
        if not item:
            raise _ProjectionError("empty hostlist range item")
        if ":" in item:
            item, _sep, stride = item.partition(":")
            if not re.match(r"^[0-9]{1,6}$", stride) or int(stride) <= 0:
                raise _ProjectionError("invalid hostlist range stride")
        if "-" in item:
            if item.count("-") != 1:
                raise _ProjectionError("invalid hostlist range")
            low, high = item.split("-", 1)
            if not re.match(r"^[0-9]{1,18}$", low) or not re.match(
                r"^[0-9]{1,18}$", high
            ):
                raise _ProjectionError("invalid hostlist range")
            if int(low) > int(high):
                raise _ProjectionError("descending hostlist range")
        elif not re.match(r"^[0-9]{1,18}$", item):
            raise _ProjectionError("invalid hostlist range item")


_HOSTLIST_MAX_NODES = 256


def _hostlist_range_node_count(content: str) -> int:
    total = 0
    for item in content.split(","):
        item_text, _sep, stride_text = item.partition(":")
        stride = int(stride_text) if stride_text else 1
        if "-" in item_text:
            low, high = item_text.split("-", 1)
            total += (int(high) - int(low)) // stride + 1
        else:
            total += 1
        if total > _HOSTLIST_MAX_NODES:
            raise _ProjectionError("hostlist expands to too many nodes")
    return total


def _validate_slurm_nodelist(raw: object) -> str | None:
    """Bounded Slurm hostlist validation aligned with the helper grammar."""
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise _ProjectionError("nodelist must be a string")
    value = raw.strip()
    if value.lower() in ("", "(null)", "none", "n/a", "unknown"):
        return None
    if len(value.encode("utf-8")) > 512:
        raise _ProjectionError("nodelist too long")
    for ch in value:
        if ord(ch) < 0x20 or ord(ch) >= 0x7F or ch.isspace():
            raise _ProjectionError("invalid character in nodelist")
    total_nodes = 0
    for group in _split_hostlist_groups(value):
        if not group or len(group) > 256:
            raise _ProjectionError("invalid nodelist group")
        index = 0
        outside: list[str] = []
        group_nodes = 1
        while index < len(group):
            ch = group[index]
            if ch == "[":
                end = group.find("]", index + 1)
                if end == -1:
                    raise _ProjectionError("unterminated hostlist range")
                content = group[index + 1 : end]
                _validate_hostlist_range(content)
                group_nodes *= _hostlist_range_node_count(content)
                if group_nodes > _HOSTLIST_MAX_NODES:
                    raise _ProjectionError("hostlist expands to too many nodes")
                outside.append("[range]")
                index = end + 1
            elif ch == "]":
                raise _ProjectionError("unmatched hostlist bracket")
            elif re.match(r"^[A-Za-z0-9_.-]$", ch):
                outside.append(ch)
                index += 1
            else:
                raise _ProjectionError("invalid nodelist character")
        skeleton = "".join(outside)
        if "[" not in skeleton and "]" not in skeleton:
            if not re.match(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$", skeleton):
                raise _ProjectionError("invalid host name")
        else:
            if not any(ch.isalnum() for ch in skeleton):
                raise _ProjectionError("invalid hostlist group")
            if skeleton.startswith("-") or skeleton.startswith("."):
                raise _ProjectionError("invalid hostlist group")
        total_nodes += group_nodes
        if total_nodes > _HOSTLIST_MAX_NODES:
            raise _ProjectionError("hostlist expands to too many nodes")
    return value


def _parse_slurm_job_id(raw: object) -> tuple[str, bool]:
    """Parse bounded plain or array/step Slurm job IDs (helper-compatible)."""
    if not isinstance(raw, str):
        raise _ProjectionError("scheduler id must be a string")
    text = raw.strip()
    if not text or len(text) > 128:
        raise _ProjectionError("invalid scheduler id")
    if _SCHEDULER_ID_RE.match(text):
        return text, True
    match = re.match(r"^([0-9]{1,20})(.*)$", text)
    if match is None:
        raise _ProjectionError("invalid scheduler id")
    rest = match.group(2)
    index = 0
    while index < len(rest):
        ch = rest[index]
        if ch == "_":
            index += 1
            if index >= len(rest):
                raise _ProjectionError("invalid scheduler id")
            if rest[index] == "[":
                end = rest.find("]", index + 1)
                if end == -1:
                    raise _ProjectionError("invalid scheduler id")
                _validate_hostlist_range(rest[index + 1 : end])
                index = end + 1
            elif re.match(r"^[0-9]$", rest[index]):
                start = index
                while (
                    index < len(rest)
                    and re.match(r"^[0-9]$", rest[index])
                    and index - start < 20
                ):
                    index += 1
                if index - start > 20:
                    raise _ProjectionError("invalid scheduler id")
            else:
                raise _ProjectionError("invalid scheduler id")
        elif ch == ".":
            index += 1
            token = re.match(r"^[A-Za-z0-9_-]{1,32}", rest[index:])
            if token is None:
                raise _ProjectionError("invalid scheduler id")
            index += len(token.group(0))
        elif ch == "+":
            index += 1
            start = index
            while index < len(rest) and re.match(r"^[0-9]$", rest[index]):
                index += 1
            if index == start or index - start > 20:
                raise _ProjectionError("invalid scheduler id")
        else:
            raise _ProjectionError("invalid scheduler id")
    return text, False


def _normalize_row_state(
    raw_state: object,
    row: Mapping[str, object],
    *,
    field: str,
) -> tuple[str, str, str]:
    """Validate raw state + optional v2 normalized fields via shared helpers."""
    state = _clean_str(raw_state, field=field, max_len=64)
    assert state is not None
    if not _STATE_RE.match(state):
        raise _ProjectionError(f"invalid {field}")
    normalized = normalize_scheduler_state(state)
    if normalized is None:
        raise _ProjectionError(f"invalid {field}")
    state_class = scheduler_state_class(state)
    has_v2 = "normalized_state" in row or "state_class" in row
    if has_v2:
        if "normalized_state" not in row or "state_class" not in row:
            raise _ProjectionError(f"{field} v2 fields are incomplete")
        reported_raw = row.get("normalized_state")
        if reported_raw is not None:
            if not isinstance(reported_raw, str) or reported_raw != normalized:
                raise _ProjectionError(f"{field} normalized_state mismatch")
        elif state_class != "unknown":
            raise _ProjectionError(f"{field} normalized_state is missing")
        reported_class = row.get("state_class")
        if (
            not isinstance(reported_class, str)
            or reported_class not in _STATUS_VALUES
            or reported_class != state_class
        ):
            raise _ProjectionError(f"{field} state_class mismatch")
    return state, normalized, state_class


def _clean_timestamp_value(value: object) -> tuple[str | None, float | None]:
    if value is None:
        return None, None
    text = _clean_str(
        value,
        field="timestamp",
        max_len=64,
        allow_none=True,
        allow_empty=True,
    )
    if not text:
        return None, None
    parsed = parse_scheduler_timestamp(text)
    if parsed is None:
        return None, None
    return text, parsed


def _copy_value(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {str(k): _copy_value(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_copy_value(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_copy_value(item) for item in value)
    return value


def _copy_rows(
    rows: Sequence[Mapping[str, object]],
) -> tuple[Mapping[str, object], ...]:
    return tuple(
        {str(k): _copy_value(v) for k, v in row.items()} for row in rows
    )


def _canonical_json(value: Any) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")


def _digest(value: Any) -> str:
    return hashlib.sha256(_canonical_json(value)).hexdigest()


def _records_within_bounds(
    records: object,
    *,
    max_bytes: int = _MAX_PARSED_RECORD_BYTES,
    max_records: int = _MAX_RECORDS,
) -> tuple[Mapping[str, object], ...]:
    """Validate a remote record list and bound its parsed size before staging."""
    if not isinstance(records, (list, tuple)):
        raise _ProjectionError("records must be a list")
    if len(records) > max_records:
        raise _ProjectionError("too many records")
    total = 0
    staged: list[Mapping[str, object]] = []
    for row in records:
        if not isinstance(row, Mapping):
            raise _ProjectionError("record must be an object")
        total += _bounded_size(row, limit=max_bytes - total, depth=0)
        if total > max_bytes:
            raise _ProjectionError("records exceed output bound")
        staged.append(row)
    return tuple(staged)


def _bounded_size(value: object, *, limit: int, depth: int) -> int:
    if limit < 0:
        raise _ProjectionError("records exceed output bound")
    if depth > 16:
        raise _ProjectionError("nested record too deep")
    if value is None or isinstance(value, bool):
        return 4
    if isinstance(value, int):
        return len(str(value))
    if isinstance(value, float):
        if not math.isfinite(value):
            raise _ProjectionError("non-finite number")
        return 24
    if isinstance(value, str):
        return len(value.encode("utf-8")) + 2
    if isinstance(value, (list, tuple)):
        total = 2
        for item in value:
            total += (
                _bounded_size(item, limit=limit - total, depth=depth + 1) + 1
            )
            if total > limit:
                raise _ProjectionError("records exceed output bound")
        return total
    if isinstance(value, Mapping):
        total = 2
        for key, item in value.items():
            if not isinstance(key, str):
                raise _ProjectionError("record keys must be strings")
            total += len(key.encode("utf-8")) + 3
            total += _bounded_size(item, limit=limit - total, depth=depth + 1)
            if total > limit:
                raise _ProjectionError("records exceed output bound")
        return total
    raise _ProjectionError("record contains unsupported value")


def _require_keys(
    row: Mapping[str, object], allowed: frozenset[str], field: str
) -> None:
    keys = set(row.keys())
    missing = sorted(allowed - keys)
    extra = sorted(keys - allowed)
    if missing:
        raise _ProjectionError(
            f"{field} record is missing fields: {', '.join(missing)}"
        )
    if extra:
        raise _ProjectionError(
            f"{field} record has unknown fields: {', '.join(extra)}"
        )


def _rget(obj: object, name: str, default: object = None) -> object:
    if isinstance(obj, Mapping):
        return obj.get(name, default)
    return getattr(obj, name, default)


# ---------------------------------------------------------------------------
# Authorization helpers
# ---------------------------------------------------------------------------


def _client_policy(snapshot: PolicySnapshot, principal: str) -> ClientSlurmPolicy:
    policy = snapshot.clients.get(principal)
    if policy is not None:
        return policy
    return ClientSlurmPolicy()


def _target_policy(snapshot: PolicySnapshot, target: str) -> TargetSlurmPolicy:
    policy = snapshot.targets.get(target)
    if policy is not None:
        return policy
    return TargetSlurmPolicy()


def _record_has_preset_identity(record: JobRecord) -> bool:
    """Whether a record carries schema-4 preset provenance."""
    if getattr(record, "preset_alias", None) is not None:
        return True
    if getattr(record, "selector", None) is not None:
        return True
    if any(
        getattr(record, name, None) is not None
        for name in ("preset_binding_digest", "preset_lock_digest")
    ) or bool(getattr(record, "preset_parent_chain", ())):
        return True
    try:
        return int(getattr(record, "schema_version", 0)) == 4
    except Exception:  # noqa: BLE001 - malformed schema fails closed
        return True


def _active_preset_grant_visible(
    snapshot: PolicySnapshot, principal: str, record: JobRecord
) -> bool:
    """Whether ``principal`` currently holds the job's stored alias grant."""
    alias = getattr(record, "preset_alias", None)
    if not isinstance(alias, str) or not alias:
        return False
    selector = getattr(record, "selector", None)
    if selector != alias:
        return False
    policy = getattr(snapshot, "presets", None)
    if policy is None:
        return False
    definitions = getattr(policy, "definitions", {}) or {}
    try:
        if alias not in definitions:
            return False
    except TypeError:
        return False
    getter = getattr(policy, "get_grant", None)
    if callable(getter):
        grant = getter(principal, alias)
    else:
        grant = (getattr(policy, "grants", {}) or {}).get((principal, alias))
    if grant is None:
        return False
    try:
        return int(getattr(grant, "max_jobs", 0)) > 0
    except Exception:  # noqa: BLE001
        return False


def _visible_queues(
    target_policy: TargetSlurmPolicy,
    client_policy: ClientSlurmPolicy,
    target: str,
) -> tuple[str, ...]:
    access = client_policy.access.get(target)
    granted = frozenset(access.queues) if access is not None else frozenset()
    return tuple(name for name in target_policy.queues if name in granted)


def _v2_slurm(snapshot: PolicySnapshot, target_policy: TargetSlurmPolicy) -> bool:
    """Whether this target uses the canonical Slurm access tree."""
    return bool(
        target_policy.queues
        or target_policy.inspect is not None
        or target_policy.resource_pool is not None
        or target_policy.default_queue is not None
    )


def _v2_visible_queue_names(
    snapshot: PolicySnapshot,
    principal: str,
    target: str,
    target_policy: TargetSlurmPolicy,
) -> tuple[str, ...]:
    """Visible queues, including empty stub grants, via the P1F helper."""
    return tuple(
        name
        for name in target_policy.queues
        if queue_visible(snapshot, principal, target, name)
    )


def _v2_permitted_environments(
    target_policy: TargetSlurmPolicy,
    client_policy: ClientSlurmPolicy,
    target: str,
    alias: str,
) -> tuple[str, ...]:
    """Queue-local environments both configured and granted for the caller."""
    profile = target_policy.queues.get(alias)
    if not isinstance(profile, QueueProfile):
        return ()
    granted = queue_environments_granted(client_policy, target, alias)
    return tuple(sorted(set(granted) & set(profile.environments)))


def _v2_scoped_aliases(
    snapshot: PolicySnapshot,
    principal: str,
    target: str,
    target_policy: TargetSlurmPolicy,
    client_policy: ClientSlurmPolicy,
    environment: str | None,
    *,
    base: Sequence[str] | None = None,
    raise_on_empty: bool = True,
) -> tuple[str, ...]:
    """Restrict ``base`` (default: visible queues) to those granting env.

    Job-scoped accounting/diagnose pass ``raise_on_empty=False`` so a
    schema-4 preset owner or authorized administrator can still be
    authorized from the stored record when no direct queue grant covers the
    requested environment.  All other callers keep failing closed.
    """
    aliases = (
        tuple(base)
        if base is not None
        else _v2_visible_queue_names(
            snapshot, principal, target, target_policy
        )
    )
    if environment is None:
        return aliases
    scoped = tuple(
        alias
        for alias in aliases
        if environment
        in _v2_permitted_environments(
            target_policy, client_policy, target, alias
        )
    )
    if not scoped and raise_on_empty:
        raise _not_found()
    return scoped


def _v2_queue_associations_granted(
    client_policy: ClientSlurmPolicy,
    target: str,
    alias: str,
) -> bool:
    entry = queue_access(client_policy, target, alias)
    return bool(entry is not None and entry.associations)


def _sanitized_environment_identity(
    target_config: TargetConfig,
    target_policy: TargetSlurmPolicy,
    alias: str,
    environment: str,
) -> dict[str, object]:
    """Agent-safe deployment identity fields (never paths, pins, accounts)."""
    profile = target_policy.queues.get(alias)
    if not isinstance(profile, QueueProfile):
        return {}
    env = profile.environments.get(environment)
    if env is None:
        return {}
    result: dict[str, object] = {
        "deployment_id": deployment_id_for(
            target_config.name, alias, environment
        )
    }
    try:
        identity = deployment_identity_for(target_config, profile, env)
    except Exception:
        return result
    for key in (
        "recipe_build_revision",
        "root_mode",
        "clean_source",
        "derived_source_revision",
        "image_digest",
    ):
        value = identity.get(key)
        if value is not None:
            result[key] = value
    try:
        result["deployment_digest"] = deployment_digest_for(
            target_config, profile, env
        )
    except Exception:
        pass
    return result


def _v2_queue_metadata(
    context: dict[str, object],
    aliases: Sequence[str],
    *,
    environment: str | None = None,
) -> dict[str, dict[str, object]]:
    """Authorized per-queue metadata mirrored from v2 capabilities."""
    snapshot: PolicySnapshot = context["snapshot"]  # type: ignore[assignment]
    principal: str = context["principal"]  # type: ignore[assignment]
    target: str = context["target"]  # type: ignore[assignment]
    target_config: TargetConfig = context["target_config"]  # type: ignore[assignment]
    target_policy: TargetSlurmPolicy = context["target_policy"]  # type: ignore[assignment]
    client_policy: ClientSlurmPolicy = context["client_policy"]  # type: ignore[assignment]
    capabilities = snapshot.capabilities(principal, target)
    profiles = capabilities.queue_profiles
    result: dict[str, dict[str, object]] = {}
    for alias in sorted(set(aliases)):
        raw = profiles.get(alias)
        if not isinstance(raw, Mapping):
            continue
        entry = queue_access(client_policy, target, alias)
        raw_envs = raw.get("environments") or {}
        if environment is None:
            env_names = sorted(raw_envs)
        else:
            env_names = (
                [environment] if environment in raw_envs else []
            )
        environments: dict[str, dict[str, object]] = {}
        for env_name in env_names:
            env_raw = raw_envs.get(env_name)
            if not isinstance(env_raw, Mapping):
                continue
            env_meta: dict[str, object] = {
                key: env_raw.get(key)
                for key in (
                    "nodes",
                    "gpus_per_node",
                    "cpus_per_node",
                    "mem_per_node_mib",
                    "walltime_minutes",
                    "architecture",
                )
            }
            env_meta.update(
                _sanitized_environment_identity(
                    target_config,
                    target_policy,
                    alias,
                    env_name,
                )
            )
            environments[env_name] = env_meta
        default_env = raw.get("default_environment")
        if environment is not None and default_env not in environments:
            default_env = None
        result[alias] = {
            "partition": raw.get("partition"),
            "stub": bool(raw.get("stub", False)),
            "runnable": bool(raw.get("runnable", False)),
            "discovery_only": bool(raw.get("discovery_only", False)),
            "can_submit": bool(raw.get("can_submit", False)),
            "can_test": bool(raw.get("can_test", False)),
            "can_associate": bool(raw.get("can_associate", False)),
            "shared_use": bool(entry is not None and entry.shared_use),
            "max_jobs": raw.get("max_jobs"),
            "effective_max_jobs": raw.get("effective_max_jobs"),
            "default_environment": default_env,
            "reasons": [str(reason) for reason in (raw.get("reasons") or ())],
            "environments": environments,
        }
    return result


def _v2_selection(
    context: dict[str, object],
    environment: str | None,
    queue_name: str | None,
    aliases: Sequence[str],
) -> dict[str, object]:
    return {
        "queue": queue_name,
        "environment": environment,
        "queues": _v2_queue_metadata(
            context, aliases, environment=environment
        ),
    }


def _v2_discovery_scope(
    context: dict[str, object],
    *,
    associations: bool,
) -> tuple[
    tuple[str, ...],
    dict[str, list[str]],
    frozenset[str],
]:
    snapshot: PolicySnapshot = context["snapshot"]  # type: ignore[assignment]
    principal: str = context["principal"]  # type: ignore[assignment]
    target: str = context["target"]  # type: ignore[assignment]
    target_policy: TargetSlurmPolicy = context["target_policy"]  # type: ignore[assignment]
    client_policy: ClientSlurmPolicy = context["client_policy"]  # type: ignore[assignment]
    environment: str | None = context.get("environment")  # type: ignore[assignment]
    policy = target_policy.inspect
    if policy is None:
        raise _denied("discovery is not permitted")
    fields = frozenset(getattr(policy, "fields", frozenset()))
    if not fields:
        raise _denied("discovery is not permitted")
    visible = _v2_visible_queue_names(
        snapshot, principal, target, target_policy
    )
    if not visible:
        raise _denied("discovery is not permitted")
    if associations:
        if "own-associations" not in fields:
            raise _denied("discovery of associations is not permitted")
        base = tuple(
            alias
            for alias in visible
            if _v2_queue_associations_granted(
                client_policy, target, alias
            )
        )
        if not base:
            raise _denied("discovery of associations is not permitted")
    else:
        base = visible
    scoped = _v2_scoped_aliases(
        snapshot,
        principal,
        target,
        target_policy,
        client_policy,
        environment,
        base=base,
    )
    partition_map: dict[str, list[str]] = {}
    for alias in scoped:
        profile = target_policy.queues[alias]
        partition_map.setdefault(profile.partition, []).append(alias)
    for aliases in partition_map.values():
        aliases.sort()
    return scoped, partition_map, frozenset(partition_map)


def _v2_partition_scope(
    context: dict[str, object],
    scoped_aliases: Sequence[str],
    partition_map: Mapping[str, Sequence[str]],
    requested: str | None,
) -> tuple[
    str | None,
    set[str],
    dict[str, list[str]],
    tuple[str, ...],
]:
    """Resolve a physical/logical selector without unioning alias grants."""
    target_policy: TargetSlurmPolicy = context["target_policy"]  # type: ignore[assignment]
    if requested is None:
        return (
            None,
            set(partition_map),
            {key: list(value) for key, value in partition_map.items()},
            tuple(scoped_aliases),
        )
    resolved = resolve_partition_selector(
        target_policy,
        requested,
        permitted_queues=frozenset(scoped_aliases),
    )
    profile = target_policy.queues[resolved]
    physical = profile.partition
    return physical, {physical}, {physical: [resolved]}, (resolved,)


def _record_environment(record: JobRecord) -> str | None:
    value = getattr(record, "environment", None)
    return value if isinstance(value, str) and value else None


def _record_inspect_fingerprint(
    record: JobRecord, expected_partition: str
) -> tuple[object, ...]:
    """Cache identity for mutable record fields used by job projections."""
    return (
        record.job_id,
        str(record.slurm_job_id),
        expected_partition,
        record.state,
        getattr(record, "scheduler_state", None),
        getattr(record, "terminal_reason", None),
        getattr(record, "terminal_at", None),
        getattr(record, "created_at", None),
        getattr(record, "submitted_at", None),
        record.queue,
        _record_environment(record),
    )


def _v2_record_visible(
    snapshot: PolicySnapshot,
    target_policy: TargetSlurmPolicy,
    client_policy: ClientSlurmPolicy,
    target: str,
    record: JobRecord,
    *,
    operator: bool,
    principal: str,
    environment_filter: str | None = None,
) -> bool:
    env = _record_environment(record)
    if operator:
        if environment_filter is not None and env != environment_filter:
            return False
        return True
    visible = _v2_visible_queue_names(
        snapshot, principal, target, target_policy
    )
    if not visible:
        return False

    def queue_allows(alias: str) -> bool:
        if alias not in visible:
            return False
        profile = target_policy.queues.get(alias)
        if not isinstance(profile, QueueProfile):
            return False
        if environment_filter is not None and env != environment_filter:
            return False
        if env is not None:
            if env not in profile.environments:
                return False
            if not environment_granted(client_policy, target, alias, env):
                return False
        return True

    if record.queue is not None:
        return queue_allows(record.queue)
    if record.partition is not None:
        return any(
            target_policy.queues[alias].partition == record.partition
            and queue_allows(alias)
            for alias in visible
        )
    return False


def _jobs_shared_record_visible(
    snapshot: PolicySnapshot,
    target_policy: TargetSlurmPolicy,
    client_policy: ClientSlurmPolicy,
    target: str,
    record: JobRecord,
    *,
    principal: str,
    environment_filter: str | None = None,
) -> bool:
    """Fail-closed shared-job visibility for the jobs/squeue inventory.

    Mirrors gateway ``_job_record_visible``: shared records never expose preset
    identity, must name the pinned shared queue, and require the caller's
    shared-use and queue/environment grants.  Targets without canonical v2
    Slurm policy fail closed.
    """
    if not _v2_slurm(snapshot, target_policy):
        return False
    if _record_has_preset_identity(record):
        return False
    shared_queue = target_policy.shared_queue
    if shared_queue is None:
        return False
    profile = target_policy.queues.get(shared_queue)
    if not isinstance(profile, QueueProfile):
        return False
    if not queue_visible(snapshot, principal, target, shared_queue):
        return False
    if record.queue != shared_queue:
        return False
    if not shared_use_granted(client_policy, target, shared_queue):
        return False
    default_env = profile.default_environment
    if default_env is None and len(profile.environments) == 1:
        default_env = next(iter(profile.environments))
    if default_env is None or not environment_granted(
        client_policy, target, shared_queue, default_env
    ):
        return False
    env = _record_environment(record)
    if environment_filter is not None and env != environment_filter:
        return False
    if env is not None:
        if env not in profile.environments:
            return False
        if not environment_granted(client_policy, target, shared_queue, env):
            return False
    return True


def _record_visible(
    target_policy: TargetSlurmPolicy,
    client_policy: ClientSlurmPolicy,
    target: str,
    record: JobRecord,
    *,
    operator: bool,
    snapshot: PolicySnapshot | None = None,
    principal: str | None = None,
    environment_filter: str | None = None,
) -> bool:
    """Whether ``record`` remains within the caller's current scope."""
    if (
        snapshot is not None
        and principal is not None
        and _v2_slurm(snapshot, target_policy)
    ):
        return _v2_record_visible(
            snapshot,
            target_policy,
            client_policy,
            target,
            record,
            operator=operator,
            principal=principal,
            environment_filter=environment_filter,
        )
    if operator:
        return True
    if not target_policy.queues:
        return True
    visible = frozenset(_visible_queues(target_policy, client_policy, target))
    if not visible:
        return False
    if record.queue is not None:
        return record.queue in visible
    if record.partition is not None:
        return any(
            target_policy.queues[name].partition == record.partition
            for name in visible
        )
    return False


def _inspection_admin_allowed(snapshot: Any, principal: str) -> bool:
    """Whether ``principal`` may inspect jobs across client ownership.

    The reserved operator shortcut and an explicitly configured
    ``admin = true`` client are both privileged for inspection-wide job
    visibility.  Non-admin clients keep owner and scoped visibility only.
    """
    if operator_principal_allowed(snapshot, principal):
        return True
    cfg = getattr(snapshot, "config", None)
    clients = getattr(cfg, "clients", None)
    if isinstance(clients, Mapping) and principal in clients:
        return getattr(clients[principal], "admin", False) is True
    return False


def _record_authorized_for_job_inspect(
    snapshot: PolicySnapshot,
    target_policy: TargetSlurmPolicy,
    client_policy: ClientSlurmPolicy,
    target: str,
    record: JobRecord,
    *,
    principal: str,
    operator_request: bool,
    environment_filter: str | None,
) -> bool:
    """Authorize job-scoped accounting/diagnose for one stored record."""
    environment_matches = True
    if environment_filter is not None:
        record_env = _record_environment(record)
        if record_env != environment_filter:
            environment_matches = False
    if _record_has_preset_identity(record):
        # Schema-4 alias jobs authorize ownership from stored provenance
        # (never sibling masquerading), matching the gateway job routes.
        if not preset_job_record_authorized(
            snapshot,
            record,
            principal=principal,
            admin_control=operator_request,
            operation="use",
        ):
            return False
        if not environment_matches:
            return False
        if not operator_request:
            direct_visible = _record_visible(
                target_policy,
                client_policy,
                target,
                record,
                operator=operator_request,
                snapshot=snapshot,
                principal=principal,
                environment_filter=environment_filter,
            )
            if not direct_visible and not _active_preset_grant_visible(
                snapshot, principal, record
            ):
                return False
        return True
    operator = operator_request or _inspection_admin_allowed(
        snapshot, principal
    )
    if (
        getattr(record, "kind", None) != "shared"
        and not operator
        and record.owner_client_id != principal
    ):
        return False
    return environment_matches and _record_visible(
        target_policy,
        client_policy,
        target,
        record,
        operator=operator,
        snapshot=snapshot,
        principal=principal,
        environment_filter=environment_filter,
    )


# ---------------------------------------------------------------------------
# Record validation and projection
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _GpuEntry:
    type: str | None
    count: int


@dataclass(frozen=True)
class _NodeRow:
    partition: str
    node: str
    state: str
    state_flags: tuple[str, ...]
    unavailable: bool
    cpus: int
    memory_mib: int | None
    gpus: tuple[_GpuEntry, ...]
    gpu_count: int
    features: tuple[str, ...]
    partition_state: str
    partition_unavailable: bool
    partition_time_limit_minutes: int | None
    partition_time_limit_unlimited: bool
    partition_node_count: int

    def hardware_key(self) -> tuple:
        return (
            self.cpus,
            self.memory_mib,
            tuple(sorted((g.type or "", g.count) for g in self.gpus)),
        )

    def shape_key(self) -> tuple:
        return self.hardware_key() + (tuple(sorted(self.features)),)


@dataclass(frozen=True)
class _NodeInventoryRow:
    partition: str
    node: str
    state: str
    state_flags: tuple[str, ...]
    unavailable: bool
    reason: str | None
    cpus: int
    memory_mib: int | None
    gres: str
    gpus: tuple[_GpuEntry, ...]
    gpu_count: int
    features: tuple[str, ...]
    partition_state: str
    partition_unavailable: bool


def _validate_node_reason(raw: object) -> str | None:
    """Validate one node ``%E`` reason with the shared helper rule."""
    if raw is None:
        return None
    value = _clean_str(
        raw,
        field="reason",
        max_len=128,
        allow_none=True,
        allow_empty=True,
    )
    if value is None:
        return None
    text = value.strip()
    if not text or text.lower() in ("none", "(null)", "n/a"):
        return None
    if not _REASON_RE.match(text):
        raise _ProjectionError("invalid node reason")
    return text


def _validate_node_records(
    records: Sequence[Mapping[str, object]],
) -> tuple[_NodeInventoryRow, ...]:
    normalized: list[_NodeInventoryRow] = []
    seen: dict[tuple[str, str], _NodeInventoryRow] = {}
    for raw in records:
        _require_keys(raw, _NODE_KEYS, "nodes")
        partition = _clean_partition_field(
            raw.get("partition"), field="partition"
        )
        assert partition is not None
        if "," in partition:
            raise _ProjectionError("invalid node partition")
        node = _clean_str(raw.get("node"), field="node", max_len=256)
        assert node is not None
        if not _SAFE_WORD_RE.match(node):
            raise _ProjectionError("invalid node name")
        state = _clean_str(raw.get("state"), field="state", max_len=64)
        assert state is not None
        flags_raw = raw.get("state_flags")
        if not isinstance(flags_raw, (list, tuple)):
            raise _ProjectionError("state_flags must be a list")
        if len(flags_raw) > 32:
            raise _ProjectionError("too many state flags")
        flags: list[str] = []
        for entry in flags_raw:
            text = _clean_str(entry, field="state_flag", max_len=64)
            assert text is not None
            if not _SAFE_WORD_RE.match(text):
                raise _ProjectionError("invalid state flag")
            flags.append(text)
        unavailable = _clean_bool(raw.get("unavailable"), field="unavailable")
        reason = _validate_node_reason(raw.get("reason"))
        cpus = _clean_int(raw.get("cpus"), field="cpus", minimum=1)
        assert cpus is not None
        memory_mib = _clean_int(
            raw.get("memory_mib"),
            field="memory_mib",
            minimum=0,
            allow_none=True,
        )
        gres_value = _clean_str(
            raw.get("gres"), field="gres", max_len=256, allow_empty=True
        )
        assert gres_value is not None
        if gres_value.strip().lower() in ("", "(null)", "n/a", "none"):
            gres_value = ""
        gpus_raw = raw.get("gpus")
        if not isinstance(gpus_raw, (list, tuple)):
            raise _ProjectionError("gpus must be a list")
        if len(gpus_raw) > 64:
            raise _ProjectionError("too many gpu entries")
        gpus: list[_GpuEntry] = []
        for entry in gpus_raw:
            if not isinstance(entry, Mapping):
                raise _ProjectionError("gpu entry must be an object")
            _require_keys(entry, _GPU_ENTRY_KEYS, "gpu")
            gtype = entry.get("type")
            if gtype is not None:
                if not isinstance(gtype, str) or not _IDENT_RE.match(gtype):
                    raise _ProjectionError("invalid gpu type")
            gcount = _clean_int(
                entry.get("count"), field="gpu count", minimum=1
            )
            assert gcount is not None
            gpus.append(_GpuEntry(type=gtype, count=gcount))
        gpu_count = _clean_int(
            raw.get("gpu_count"), field="gpu_count", minimum=0
        )
        assert gpu_count is not None
        if gpu_count != sum(entry.count for entry in gpus):
            raise _ProjectionError("gpu_count does not match gpus")
        features_raw = raw.get("features")
        if not isinstance(features_raw, (list, tuple)):
            raise _ProjectionError("features must be a list")
        if len(features_raw) > 128:
            raise _ProjectionError("too many features")
        features: list[str] = []
        for entry in features_raw:
            text = _clean_str(entry, field="feature", max_len=256)
            assert text is not None
            if not _FEATURE_RE.match(text):
                raise _ProjectionError("invalid feature")
            features.append(text)
        partition_state = _clean_str(
            raw.get("partition_state"), field="partition_state", max_len=64
        )
        assert partition_state is not None
        partition_unavailable = _clean_bool(
            raw.get("partition_unavailable"), field="partition_unavailable"
        )
        row = _NodeInventoryRow(
            partition=partition,
            node=node,
            state=state,
            state_flags=tuple(flags),
            unavailable=unavailable,
            reason=reason,
            cpus=cpus,
            memory_mib=memory_mib,
            gres=gres_value,
            gpus=tuple(gpus),
            gpu_count=gpu_count,
            features=tuple(features),
            partition_state=partition_state,
            partition_unavailable=partition_unavailable,
        )
        key = (partition, node)
        if key in seen:
            raise _ProjectionError("duplicate node row")
        seen[key] = row
        normalized.append(row)
    return tuple(normalized)


def _validate_partition_records(
    records: Sequence[Mapping[str, object]],
) -> tuple[_NodeRow, ...]:
    normalized: list[_NodeRow] = []
    seen: dict[tuple[str, str], _NodeRow] = {}
    for raw in records:
        _require_keys(raw, _PARTITION_KEYS, "partition")
        partition = _clean_partition_field(
            raw.get("partition"), field="partition"
        )
        assert partition is not None
        node = _clean_str(raw.get("node"), field="node", max_len=256)
        assert node is not None
        if not _SAFE_WORD_RE.match(node):
            raise _ProjectionError("invalid node name")
        state = _clean_str(raw.get("state"), field="state", max_len=64)
        assert state is not None
        flags_raw = raw.get("state_flags")
        if not isinstance(flags_raw, (list, tuple)):
            raise _ProjectionError("state_flags must be a list")
        if len(flags_raw) > 32:
            raise _ProjectionError("too many state flags")
        flags: list[str] = []
        for entry in flags_raw:
            text = _clean_str(entry, field="state_flag", max_len=64)
            assert text is not None
            if not _SAFE_WORD_RE.match(text):
                raise _ProjectionError("invalid state flag")
            flags.append(text)
        unavailable = _clean_bool(raw.get("unavailable"), field="unavailable")
        cpus = _clean_int(raw.get("cpus"), field="cpus", minimum=1)
        assert cpus is not None
        memory_mib = _clean_int(
            raw.get("memory_mib"),
            field="memory_mib",
            minimum=0,
            allow_none=True,
        )
        gpus_raw = raw.get("gpus")
        if not isinstance(gpus_raw, (list, tuple)):
            raise _ProjectionError("gpus must be a list")
        if len(gpus_raw) > 64:
            raise _ProjectionError("too many gpu entries")
        gpus: list[_GpuEntry] = []
        for entry in gpus_raw:
            if not isinstance(entry, Mapping):
                raise _ProjectionError("gpu entry must be an object")
            _require_keys(entry, _GPU_ENTRY_KEYS, "gpu")
            gtype = entry.get("type")
            if gtype is not None:
                if not isinstance(gtype, str) or not _IDENT_RE.match(gtype):
                    raise _ProjectionError("invalid gpu type")
            gcount = _clean_int(
                entry.get("count"), field="gpu count", minimum=1
            )
            assert gcount is not None
            gpus.append(_GpuEntry(type=gtype, count=gcount))
        gpu_count = _clean_int(
            raw.get("gpu_count"), field="gpu_count", minimum=0
        )
        assert gpu_count is not None
        if gpu_count != sum(entry.count for entry in gpus):
            raise _ProjectionError("gpu_count does not match gpus")
        if raw.get("gres") is not None:
            _clean_str(
                raw.get("gres"), field="gres", max_len=256, allow_empty=True
            )
        features_raw = raw.get("features")
        if not isinstance(features_raw, (list, tuple)):
            raise _ProjectionError("features must be a list")
        if len(features_raw) > 128:
            raise _ProjectionError("too many features")
        features: list[str] = []
        for entry in features_raw:
            text = _clean_str(entry, field="feature", max_len=256)
            assert text is not None
            if not _FEATURE_RE.match(text):
                raise _ProjectionError("invalid feature")
            features.append(text)
        partition_state = _clean_str(
            raw.get("partition_state"), field="partition_state", max_len=64
        )
        assert partition_state is not None
        partition_unavailable = _clean_bool(
            raw.get("partition_unavailable"), field="partition_unavailable"
        )
        time_limit = _clean_int(
            raw.get("partition_time_limit_minutes"),
            field="partition_time_limit_minutes",
            minimum=0,
            allow_none=True,
        )
        time_unlimited = _clean_bool(
            raw.get("partition_time_limit_unlimited"),
            field="partition_time_limit_unlimited",
        )
        if time_unlimited and time_limit is not None:
            raise _ProjectionError("unlimited time limit carries minutes")
        if not time_unlimited and time_limit is None:
            raise _ProjectionError("finite time limit is missing")
        node_count = _clean_int(
            raw.get("partition_node_count"),
            field="partition_node_count",
            minimum=0,
        )
        assert node_count is not None
        row = _NodeRow(
            partition=partition,
            node=node,
            state=state,
            state_flags=tuple(flags),
            unavailable=unavailable,
            cpus=cpus,
            memory_mib=memory_mib,
            gpus=tuple(gpus),
            gpu_count=gpu_count,
            features=tuple(features),
            partition_state=partition_state,
            partition_unavailable=partition_unavailable,
            partition_time_limit_minutes=time_limit,
            partition_time_limit_unlimited=time_unlimited,
            partition_node_count=node_count,
        )
        key = (partition, node)
        if key in seen:
            raise _ProjectionError("duplicate node row")
        seen[key] = row
        normalized.append(row)
    return tuple(normalized)


def _shape_payload(
    node: _NodeRow,
    *,
    count: int,
    features: Sequence[str] | None = None,
) -> dict[str, object]:
    gpus_sorted = sorted(
        node.gpus,
        key=lambda entry: (
            entry.type is not None,
            entry.type or "",
            entry.count,
        ),
    )
    return {
        "cpus": node.cpus,
        "memory_mib": node.memory_mib,
        "gpus": [
            {"type": entry.type, "count": entry.count}
            for entry in gpus_sorted
        ],
        "gpu_count": node.gpu_count,
        "features": sorted(
            features if features is not None else node.features
        ),
        "count": count,
    }


def _aggregate_partitions(
    rows: Sequence[_NodeRow],
    *,
    allowed_partitions: set[str] | None,
    queue_map: Mapping[str, Sequence[str]] | None,
    queue_metadata: Mapping[str, Mapping[str, object]] | None = None,
) -> tuple[tuple[dict[str, object], ...], tuple[dict[str, object], ...]]:
    filtered = [
        row
        for row in rows
        if allowed_partitions is None or row.partition in allowed_partitions
    ]
    partitions: dict[str, list[_NodeRow]] = {}
    for row in filtered:
        partitions.setdefault(row.partition, []).append(row)

    partition_summaries: list[dict[str, object]] = []
    global_nodes: dict[str, tuple[tuple, set[str], _NodeRow]] = {}

    for partition in sorted(partitions):
        nodes = partitions[partition]
        meta = nodes[0]
        for node in nodes[1:]:
            if (
                node.partition_state != meta.partition_state
                or node.partition_unavailable != meta.partition_unavailable
                or node.partition_time_limit_minutes
                != meta.partition_time_limit_minutes
                or node.partition_time_limit_unlimited
                != meta.partition_time_limit_unlimited
                or node.partition_node_count != meta.partition_node_count
            ):
                raise _ProjectionError("conflicting partition metadata")
        unique_nodes: dict[str, _NodeRow] = {}
        for node in nodes:
            existing = unique_nodes.get(node.node)
            if existing is not None and existing != node:
                raise _ProjectionError("conflicting duplicate node identity")
            unique_nodes[node.node] = node
        idle = mixed = allocated = unavailable = unknown = 0
        shape_counts: dict[tuple, list[object]] = {}
        total_cpus = 0
        total_gpus = 0
        memory_total = 0
        memory_complete = True
        feature_union: set[str] = set()
        for node in unique_nodes.values():
            feature_union.update(node.features)
            effective_unavailable = (
                node.unavailable or meta.partition_unavailable
            )
            if node.state == "unknown":
                unknown += 1
            elif effective_unavailable:
                unavailable += 1
            elif node.state in ("idle", "planned", "degraded"):
                # Slurm renders IDLE nodes with the backfill planned flag as
                # PLANNED and IDLE with degraded TRES as DEGRADED; both keep
                # usable capacity instead of becoming unavailable.
                idle += 1
            elif node.state == "mixed":
                mixed += 1
            elif node.state in _ALLOCATED_STATES:
                allocated += 1
            else:
                unavailable += 1
            key = node.shape_key()
            bucket = shape_counts.get(key)
            if bucket is None:
                shape_counts[key] = [node, 1]
            else:
                bucket[1] = int(bucket[1]) + 1
            total_cpus += node.cpus
            total_gpus += node.gpu_count
            if node.memory_mib is None:
                memory_complete = False
            else:
                memory_total += node.memory_mib

            existing_global = global_nodes.get(node.node)
            hw = node.hardware_key()
            if existing_global is None:
                global_nodes[node.node] = (hw, set(node.features), node)
            else:
                prev_hw, prev_features, _ = existing_global
                if prev_hw != hw:
                    raise _ProjectionError(
                        "conflicting node shape across partitions"
                    )
                prev_features.update(node.features)

        shape_rows = [
            _shape_payload(node, count=int(count))
            for _key, (node, count) in sorted(
                shape_counts.items(),
                key=lambda item: (
                    item[0][0],
                    -1 if item[0][1] is None else item[0][1],
                    item[0][2],
                    item[0][3],
                ),
            )
        ]
        total_nodes = len(unique_nodes)
        aliases: list[str] = []
        if queue_map is not None:
            aliases = sorted(queue_map.get(partition, ()))
        summary_row: dict[str, object] = {
            "partition": partition,
            "queues": aliases,
            "partition_state": meta.partition_state,
            "partition_unavailable": meta.partition_unavailable,
            "time_limit_minutes": meta.partition_time_limit_minutes,
            "time_limit_unlimited": meta.partition_time_limit_unlimited,
            "configured_node_count": meta.partition_node_count,
            "total_nodes": total_nodes,
            "idle_nodes": idle,
            "mixed_nodes": mixed,
            "allocated_nodes": allocated,
            "unavailable_nodes": unavailable,
            "unknown_nodes": unknown,
            "total_cpus": total_cpus,
            "total_gpus": total_gpus,
            "total_memory_mib": (
                memory_total if memory_complete else None
            ),
            "memory_complete": memory_complete,
            "heterogeneous": len(shape_rows) > 1,
            "features": sorted(feature_union),
            "node_shapes": shape_rows,
        }
        if queue_metadata is not None:
            per_queue: dict[str, object] = {}
            for alias in aliases:
                meta_entry = queue_metadata.get(alias)
                if meta_entry is not None:
                    per_queue[alias] = _copy_value(meta_entry)
            summary_row["queue_metadata"] = per_queue
        partition_summaries.append(summary_row)

    global_shapes: dict[tuple, list[object]] = {}
    for _node_name, (hw, features, node) in global_nodes.items():
        key = hw + (tuple(sorted(features)),)
        bucket = global_shapes.get(key)
        if bucket is None:
            global_shapes[key] = [node, 1]
        else:
            bucket[1] = int(bucket[1]) + 1
    global_rows = [
        _shape_payload(node, count=int(count), features=features)
        for _key, (node, count, features) in sorted(
            (
                (
                    key,
                    (
                        value[0],
                        int(value[1]),
                        sorted(key[-1]),
                    ),
                )
                for key, value in global_shapes.items()
            ),
            key=lambda item: (
                item[0][0],
                -1 if item[0][1] is None else item[0][1],
                item[0][2],
                item[0][3],
            ),
        )
    ]
    return tuple(partition_summaries), tuple(global_rows)


def _raw_job_row_protected(
    raw: object, expectations: Sequence[ManagedBindingExpectation]
) -> bool:
    if not isinstance(raw, Mapping):
        return False
    for expected in expectations:
        sid = raw.get("scheduler_id")
        if (
            expected.scheduler_id is not None
            and isinstance(sid, str)
            and sid == expected.scheduler_id
        ):
            return True
        if raw.get("job_name") == expected.job_name:
            return True
        if raw.get("managed_job_id") == expected.managed_job_id:
            return True
    return False


def _validate_job_record(raw: Mapping[str, object]) -> dict[str, object]:
    _require_record_keys(raw, _JOB_KEYS, _JOB_OPTIONAL_KEYS, "jobs")
    source = _clean_str(raw.get("source"), field="source", max_len=32)
    if source != "squeue":
        raise _ProjectionError("unexpected jobs source")
    scheduler_id_raw = _clean_str(
        raw.get("scheduler_id"), field="scheduler_id", max_len=128
    )
    assert scheduler_id_raw is not None
    scheduler_id, _is_plain = _parse_slurm_job_id(scheduler_id_raw)
    state, normalized_state, state_class = _normalize_row_state(
        raw.get("state"), raw, field="state"
    )
    partition = _clean_partition_field(raw.get("partition"), field="partition")
    assert partition is not None
    job_name = _clean_str(
        raw.get("job_name"),
        field="job_name",
        max_len=256,
        allow_empty=True,
    )
    assert job_name is not None
    user = _clean_str(raw.get("user"), field="user", max_len=64)
    assert user is not None
    if not _USER_RE.match(user):
        raise _ProjectionError("invalid user")
    cpus = _clean_int(raw.get("cpus"), field="cpus", minimum=0)
    assert cpus is not None
    nodes = _clean_int(raw.get("nodes"), field="nodes", minimum=0)
    assert nodes is not None
    elapsed = _clean_str(raw.get("time"), field="time", max_len=32)
    assert elapsed is not None
    if not _ELAPSED_RE.match(elapsed):
        raise _ProjectionError("invalid elapsed time")
    nodelist = _validate_slurm_nodelist(raw.get("nodelist"))
    reason = _clean_str(
        raw.get("reason"),
        field="reason",
        max_len=128,
        allow_none=True,
        allow_empty=True,
    )
    if reason:
        if not _REASON_RE.match(reason):
            raise _ProjectionError("invalid job reason")
    else:
        reason = None
    estimated = raw.get("estimated_start")
    if estimated is not None:
        estimated = _clean_str(
            estimated,
            field="estimated_start",
            max_len=64,
            allow_none=True,
            allow_empty=True,
        )
        if estimated is None or not estimated.strip():
            estimated = None
        elif estimated.strip().lower() in {
            "n/a",
            "unknown",
            "none",
            "(null)",
        }:
            estimated = None
        elif parse_scheduler_timestamp(estimated) is None:
            estimated = None
        else:
            estimated = estimated.strip()
    row: dict[str, object] = {
        "source": source,
        "scheduler_id": scheduler_id,
        "state": state,
        "normalized_state": normalized_state,
        "state_class": state_class,
        "partition": partition,
        "job_name": job_name,
        "user": user,
        "cpus": cpus,
        "nodes": nodes,
        "time": elapsed,
        "nodelist": nodelist,
        "reason": reason,
        "estimated_start": estimated,
    }
    for key in ("comment", "managed_job_id"):
        if key in raw:
            row[key] = _clean_str(
                raw.get(key),
                field=key,
                max_len=256,
                allow_none=True,
                allow_empty=True,
            )
    if "cluster" in raw:
        cluster_raw = raw.get("cluster")
        if cluster_raw is None or cluster_raw == "":
            row["cluster"] = None
        else:
            row["cluster"] = _clean_identifier(
                cluster_raw, field="cluster", required=False
            )
    return row


def _validate_job_records(
    records: Sequence[Mapping[str, object]],
    *,
    protected_expectations: Sequence[ManagedBindingExpectation] = (),
) -> tuple[dict[str, object], ...]:
    normalized: list[dict[str, object]] = []
    skipped = 0
    for raw in records:
        try:
            normalized.append(_validate_job_record(raw))
        except _ProjectionError:
            if _raw_job_row_protected(raw, protected_expectations):
                raise
            skipped += 1
            if skipped > _MAX_SKIPPED_RECORDS:
                raise _ProjectionError("too many invalid job records")
            continue
    if skipped and not normalized:
        raise _ProjectionError("no valid job records")
    return tuple(normalized)


def _validate_accounting_records(
    records: Sequence[Mapping[str, object]],
) -> tuple[dict[str, object], ...]:
    normalized: list[dict[str, object]] = []
    for raw in records:
        _require_record_keys(
            raw, _ACCOUNTING_KEYS, _ACCOUNTING_OPTIONAL_KEYS, "accounting"
        )
        source = _clean_str(raw.get("source"), field="source", max_len=32)
        if source != "sacct":
            raise _ProjectionError("unexpected accounting source")
        scheduler_id_raw = _clean_str(
            raw.get("scheduler_id"), field="scheduler_id", max_len=128
        )
        assert scheduler_id_raw is not None
        scheduler_id, _is_plain = _parse_slurm_job_id(scheduler_id_raw)
        state, normalized_state, state_class = _normalize_row_state(
            raw.get("state"), raw, field="state"
        )
        partition = _clean_partition_field(
            raw.get("partition"), field="partition", required=False
        )
        account = _clean_identifier(
            raw.get("account"), field="account", required=False
        )
        user = _clean_str(raw.get("user"), field="user", max_len=64)
        assert user is not None
        if not _USER_RE.match(user):
            raise _ProjectionError("invalid user")
        elapsed = _clean_str(raw.get("elapsed"), field="elapsed", max_len=32)
        assert elapsed is not None
        if not _ELAPSED_RE.match(elapsed):
            raise _ProjectionError("invalid elapsed")
        exit_code = _clean_str(
            raw.get("exit_code"), field="exit_code", max_len=16
        )
        assert exit_code is not None
        if not _EXIT_CODE_RE.match(exit_code):
            raise _ProjectionError("invalid exit code")
        start, _start_epoch = _clean_timestamp_value(raw.get("start"))
        end, _end_epoch = _clean_timestamp_value(raw.get("end"))
        row: dict[str, object] = {
            "source": source,
            "scheduler_id": scheduler_id,
            "state": state,
            "normalized_state": normalized_state,
            "state_class": state_class,
            "partition": partition,
            "account": account,
            "user": user,
            "elapsed": elapsed,
            "exit_code": exit_code,
            "start": start,
            "end": end,
        }
        if "submit" in raw:
            submit, _submit_epoch = _clean_timestamp_value(raw.get("submit"))
            row["submit"] = submit
        for key in ("job_name", "comment", "managed_job_id"):
            if key in raw:
                row[key] = _clean_str(
                    raw.get(key),
                    field=key,
                    max_len=256,
                    allow_none=True,
                    allow_empty=True,
                )
        if "cluster" in raw:
            cluster_raw = raw.get("cluster")
            if cluster_raw is None or cluster_raw == "":
                row["cluster"] = None
            else:
                row["cluster"] = _clean_identifier(
                    cluster_raw, field="cluster", required=False
                )
        if "node_list" in raw:
            row["node_list"] = _validate_slurm_nodelist(raw.get("node_list"))
        if "timed_out" in raw:
            timed_out = raw.get("timed_out")
            if timed_out is not None and not isinstance(timed_out, bool):
                raise _ProjectionError("timed_out must be a boolean")
            row["timed_out"] = timed_out
        if "derived_exit_code" in raw:
            derived_raw = raw.get("derived_exit_code")
            if derived_raw is None or derived_raw == "":
                row["derived_exit_code"] = None
            else:
                derived_exit_code = _clean_str(
                    derived_raw,
                    field="derived_exit_code",
                    max_len=16,
                )
                assert derived_exit_code is not None
                if not _EXIT_CODE_RE.match(derived_exit_code):
                    raise _ProjectionError("invalid derived exit code")
                row["derived_exit_code"] = derived_exit_code
        if "reason" in raw:
            row["reason"] = _validate_node_reason(raw.get("reason"))
        normalized.append(row)
    return tuple(normalized)


def _row_mentions_expected(
    expected: ManagedBindingExpectation, row: Mapping[str, object]
) -> bool:
    if not isinstance(row, Mapping):
        return False
    job_name = row.get("job_name")
    if isinstance(job_name, str) and job_name == expected.job_name:
        return True
    managed = row.get("managed_job_id")
    if isinstance(managed, str) and managed == expected.managed_job_id:
        return True
    return False


def _row_is_relevant_to_expectation(
    expected: ManagedBindingExpectation, row: Mapping[str, object]
) -> bool:
    try:
        sid, plain = _parse_slurm_job_id(row.get("scheduler_id"))
    except _ProjectionError:
        return True
    if plain and expected.scheduler_id is not None and sid == expected.scheduler_id:
        return True
    return _row_mentions_expected(expected, row)


def _verify_squeue_binding_row(
    expected: ManagedBindingExpectation, row: Mapping[str, object]
) -> ManagedBindingEvidence | None:
    """Verify a squeue projection row against the managed expectation.

    General squeue jobs/diagnose rows may carry an informational comment column
    (`%k`), which is ignored.  Every managed row must prove the exact canonical
    job-name token through the shared strict row verifier; a missing or
    mismatched name fails closed.
    """
    if not isinstance(row, Mapping):
        return None
    return verify_managed_binding_row(expected, row)


def _verify_squeue_binding_records(
    expected: ManagedBindingExpectation,
    rows: Sequence[Mapping[str, object]],
) -> ManagedBindingEvidence | None:
    if rows is None:
        return None
    if isinstance(rows, Mapping):
        rows = [rows]  # type: ignore[list-item]
    evidence: list[ManagedBindingEvidence] = []
    for row in rows:
        if not isinstance(row, Mapping):
            return None
        try:
            sid, plain = _parse_slurm_job_id(row.get("scheduler_id"))
        except _ProjectionError:
            return None
        mentions = _row_mentions_expected(expected, row)
        if not plain:
            if mentions:
                return None
            continue
        if expected.scheduler_id is not None:
            if sid == expected.scheduler_id:
                checked = _verify_squeue_binding_row(expected, row)
                if checked is None:
                    return None
                evidence.append(checked)
            elif mentions:
                return None
            else:
                continue
        else:
            if mentions:
                checked = _verify_squeue_binding_row(expected, row)
                if checked is None:
                    return None
                evidence.append(checked)
            else:
                continue
    if len(evidence) != 1:
        return None
    return evidence[0]


def _accounting_timing_valid(
    record: JobRecord,
    row: Mapping[str, object],
    state: object,
    *,
    now: float,
) -> bool:
    submit = parse_scheduler_timestamp(row.get("submit"))
    start = parse_scheduler_timestamp(row.get("start"))
    end = parse_scheduler_timestamp(row.get("end"))
    cancelled_before_start = (
        start is None and accounting_cancelled_before_start(state)
    )
    if start is None and not cancelled_before_start:
        return False
    if not accounting_timestamp_order(
        submit,
        start,
        end,
        cancelled_before_start=cancelled_before_start,
    ):
        return False
    return accounting_interval_matches(
        record, submit, start, end, now=now
    )


def _expectation_for_record(
    record: JobRecord,
    target_config: TargetConfig | None,
    target_policy: TargetSlurmPolicy | None = None,
) -> ManagedBindingExpectation | None:
    candidate = record
    if record.partition is None and target_policy is not None:
        expected_partition = _record_expected_partition(record, target_policy)
        if expected_partition is not None:
            try:
                candidate = replace(record, partition=expected_partition)
            except Exception:
                return None
    try:
        return managed_binding_expectation(
            candidate, target_config=target_config
        )
    except ManagedBindingError:
        return None


def _validate_association_records(
    records: Sequence[Mapping[str, object]],
) -> tuple[dict[str, object], ...]:
    normalized: list[dict[str, object]] = []
    for raw in records:
        _require_keys(raw, _ASSOCIATION_KEYS, "own_associations")
        source = _clean_str(raw.get("source"), field="source", max_len=32)
        if source != "sacctmgr":
            raise _ProjectionError("unexpected association source")
        user = _clean_str(raw.get("user"), field="user", max_len=64)
        assert user is not None
        if not _USER_RE.match(user):
            raise _ProjectionError("invalid user")
        account = _clean_identifier(raw.get("account"), field="account")
        assert account is not None
        partition = _clean_identifier(
            raw.get("partition"), field="partition", required=False
        )
        qos = _clean_str(
            raw.get("qos"),
            field="qos",
            max_len=256,
            allow_none=True,
            allow_empty=True,
        )
        if qos:
            if not _QOS_RE.match(qos):
                raise _ProjectionError("invalid qos")
            qos = qos or None
        default_qos = _clean_identifier(
            raw.get("default_qos"), field="default_qos", required=False
        )
        max_nodes = _clean_int(
            raw.get("max_nodes"),
            field="max_nodes",
            minimum=0,
            allow_none=True,
        )
        max_unlimited = _clean_bool(
            raw.get("max_nodes_unlimited"), field="max_nodes_unlimited"
        )
        if max_unlimited and max_nodes is not None:
            raise _ProjectionError(
                "unlimited max_nodes carries a numeric limit"
            )
        normalized.append(
            {
                "source": source,
                "user": user,
                "account": account,
                "partition": partition,
                "qos": qos or None,
                "default_qos": default_qos,
                "max_nodes": max_nodes,
                "max_nodes_unlimited": max_unlimited,
            }
        )
    return tuple(normalized)


def _suggestion_for(state: str | None, reason: str | None) -> str:
    """Deterministic operator hint that never recommends starting or cancelling."""
    if scheduler_state_is_terminal(state):
        return (
            "Job is in a terminal state; inspect accounting for final "
            "status; do not resubmit automatically."
        )
    running = scheduler_state_class(state) == "running"
    if reason is None or not str(reason).strip():
        if running:
            return "Job is active in the queue; no action is required."
        return "Reason is unknown; review the job state; do not resubmit automatically."
    text = str(reason)
    lowered = text.lower()
    if "partition" in lowered:
        return "Review the plan and partition limits; do not resubmit automatically."
    if (
        "assoc" in lowered
        or "account" in lowered
        or "qos" in lowered
    ):
        return (
            "Contact the operator to review the account and QoS association; "
            "do not resubmit automatically."
        )
    if lowered in {"resources", "priority", "beginTime".lower(), "dependency"}:
        return "Wait for capacity or scheduling eligibility; do not resubmit automatically."
    if running:
        return "Job is active in the queue; no action is required."
    return "Reason is unknown; review the job state; do not resubmit automatically."


# ---------------------------------------------------------------------------
# Operation helpers
# ---------------------------------------------------------------------------


def _filters(
    *,
    partition: str | None = None,
    queue: str | None = None,
    managed_job_id: str | None = None,
    scheduler_id: str | None = None,
    cluster: str | None = None,
) -> dict[str, str | None]:
    return {
        "partition": partition,
        "queue": queue,
        "managed_job_id": managed_job_id,
        "scheduler_id": scheduler_id,
        "cluster": cluster,
    }


def _route_inspect_cluster(
    target_config: object | None, target_policy: TargetSlurmPolicy
) -> str | None:
    """Cluster that scopes a route-level INSPECT query, if one is configured.

    The validated policy cluster id wins; legacy/programmatic targets fall back
    to the target config value.  ``None`` keeps the historical local scope.
    """
    policy_cluster = target_policy.cluster_id
    if policy_cluster is not None:
        text = str(policy_cluster).strip()
        if text:
            return text
    config_cluster = target_config_cluster_id(target_config)
    if config_cluster is not None:
        text = str(config_cluster).strip()
        if text:
            return text
    return None


def _record_inspect_cluster(
    target_config: object | None,
    target_policy: TargetSlurmPolicy,
    record: JobRecord,
    expectation: ManagedBindingExpectation | None = None,
) -> str | None:
    """Cluster for a single-record INSPECT (route policy or record identity)."""
    route_cluster = _route_inspect_cluster(target_config, target_policy)
    if route_cluster is not None:
        return route_cluster
    candidates = (
        expectation.cluster if expectation is not None else None,
        record.cluster,
    )
    for candidate in candidates:
        if candidate is not None:
            text = str(candidate).strip()
            if text:
                return text
    return None


def _observed_record_cluster(record: JobRecord) -> str | None:
    """Return a federation cluster observed from the scheduler record.

    Only a cluster learned from an actual federated scheduler interaction
    (``sbatch --parsable`` returning ``id;cluster``) is safe to forward as
    ``--clusters=`` to fixed ``sinfo``/``squeue`` queries.  A merely configured
    local ``cluster_id`` is route identity and must not force the helper to
    open accounting storage on a non-federated site.
    """
    if record.cluster is None:
        return None
    text = str(record.cluster).strip()
    return text or None


def _jobs_inspect_cluster(
    target_config: object | None,
    target_policy: TargetSlurmPolicy,
    candidate_bindings: Sequence[
        tuple[JobRecord, ManagedBindingExpectation]
    ],
) -> str | None:
    """Cluster for a multi-record INSPECT jobs query.

    ``squeue`` has no cluster column, so ``--clusters`` is only safe when the
    durable records prove a federation cluster.  Route/config cluster identity
    is deliberately ignored here (see ``_observed_record_cluster``); only an
    unambiguous single observed record cluster scopes the query and mixed or
    unset clusters preserve the historical unscoped behavior.
    """
    del target_config, target_policy
    if not candidate_bindings:
        return None
    clusters: set[str | None] = {
        _observed_record_cluster(record)
        for record, _expectation in candidate_bindings
    }
    if len(clusters) == 1:
        only = next(iter(clusters))
        if only:
            return only
    return None


def _require_inspect_operation(
    target_policy: TargetSlurmPolicy, operation: str
) -> None:
    policy = target_policy.inspect
    if policy is None or operation not in policy.operations:
        raise _denied("inspection is not permitted")


def _partitions_zero_capacity(
    summaries: Sequence[Mapping[str, object]],
) -> bool:
    if not summaries:
        return True
    total_nodes = 0
    usable = 0
    for row in summaries:
        total_nodes += int(row["total_nodes"])  # type: ignore[arg-type]
        usable += (
            int(row["idle_nodes"])  # type: ignore[arg-type]
            + int(row["mixed_nodes"])  # type: ignore[arg-type]
            + int(row["allocated_nodes"])  # type: ignore[arg-type]
        )
    return total_nodes == 0 or usable == 0


def _record_expected_partition(
    record: JobRecord, target_policy: TargetSlurmPolicy
) -> str | None:
    if record.partition is not None:
        return record.partition
    if record.queue is not None:
        profile = target_policy.queues.get(record.queue)
        if profile is not None:
            return profile.partition
    return None




# ---------------------------------------------------------------------------
# Pipeline helpers and defaults
# ---------------------------------------------------------------------------


_VALID_REMOTE_STATUSES = frozenset(
    {
        "ok",
        "rejected",
        "inconclusive",
        "unsupported",
        "timeout",
        "truncated",
        "unavailable",
    }
)

#: Inspection kinds map to the helper's per-scheduler parser_versions keys.
_INSPECT_PARSER_KEYS = {
    "partitions": "sinfo",
    "discover_partitions": "sinfo",
    "nodes": "nodes",
    "jobs": "squeue",
    "diagnose": "squeue",
    "accounting": "sacct",
    "own_associations": "sacctmgr",
}


def _positive_int(value: object, default: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        return default
    return value


def _nonneg_int(value: object, default: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return default
    return value


def _pagination_settings(
    snapshot: PolicySnapshot,
) -> tuple[int, int, int, int]:
    policy = getattr(snapshot, "pagination", None)
    default = _positive_int(
        getattr(policy, "default", _DEFAULT_PAGE_SIZE), _DEFAULT_PAGE_SIZE
    )
    maximum = _positive_int(
        getattr(policy, "max", _MAX_PAGE_SIZE), _MAX_PAGE_SIZE
    )
    if default > maximum:
        default = maximum
    ttl = _positive_int(
        getattr(policy, "cursor_ttl_seconds", _DEFAULT_CURSOR_TTL_SECONDS),
        _DEFAULT_CURSOR_TTL_SECONDS,
    )
    max_offset = _nonneg_int(
        getattr(policy, "cursor_max_offset", _DEFAULT_CURSOR_MAX_OFFSET),
        _DEFAULT_CURSOR_MAX_OFFSET,
    )
    return default, maximum, ttl, max_offset


def _max_stale_seconds(snapshot: PolicySnapshot) -> int:
    defaults = getattr(snapshot, "draft_defaults", None)
    return _nonneg_int(
        getattr(
            defaults,
            "max_stale_display_seconds",
            _DEFAULT_MAX_STALE_DISPLAY_SECONDS,
        ),
        _DEFAULT_MAX_STALE_DISPLAY_SECONDS,
    )


def _inspect_policy_values(
    target_policy: TargetSlurmPolicy,
) -> tuple[int, int, int]:
    policy = target_policy.inspect
    timeout = _DEFAULT_TIMEOUT_SECONDS
    max_output = _DEFAULT_MAX_OUTPUT_BYTES
    cache_seconds = _DEFAULT_CACHE_SECONDS
    if policy is not None:
        timeout = _positive_int(
            getattr(policy, "timeout_seconds", timeout), timeout
        )
        timeout = max(1, min(_MAX_TIMEOUT_SECONDS, timeout))
        max_output = _positive_int(
            getattr(policy, "max_output_bytes", max_output), max_output
        )
        max_output = max(1, min(_MAX_OUTPUT_BYTES_LIMIT, max_output))
        cache_seconds = _nonneg_int(
            getattr(policy, "cache_seconds", cache_seconds), cache_seconds
        )
    return timeout, max_output, cache_seconds


@dataclass(frozen=True)
class _ProjectionResult:
    rows: tuple[Mapping[str, object], ...]
    zero_capacity: bool = False
    node_shapes: tuple[Mapping[str, object], ...] = ()


@dataclass(frozen=True)
class _CacheEntry:
    fetched_at: float
    observed_at: str
    rows: tuple[Mapping[str, object], ...]
    zero_capacity: bool
    node_shapes: tuple[Mapping[str, object], ...]


@dataclass(frozen=True)
class _ViewResult:
    rows: tuple[Mapping[str, object], ...]
    observed_at: str | None
    stale: bool
    unavailable: bool
    zero_capacity: bool
    node_shapes: tuple[Mapping[str, object], ...]
    entry: _CacheEntry | None = None
    code: str | None = None


@dataclass
class _PreparedOperation:
    operation: str
    target: str
    principal: str
    helper_kind: str
    filters: dict[str, str | None]
    timeout_s: int
    max_output_bytes: int
    cache_seconds: int
    pool_id: str | None
    cost: int
    bucket: str
    stale_allowed: bool
    route_key: str
    filter_digest: str
    cache_key: tuple[str, str, str, str, str]
    project: Callable[
        [tuple[Mapping[str, object], ...], str], _ProjectionResult
    ]
    #: Resolved target configuration passed to the transport, so bundle
    #: sources/deploy-dir providers see the configured target rather than a
    #: bare name.
    target_config: object | None = None
    #: Additive v2 sanitized selection/queue/environment metadata.
    selection: Mapping[str, object] | None = None


def _default_request_factory(
    *,
    request_id: str,
    op: str,
    kind: str,
    filters: Mapping[str, str | None],
    timeout_s: int,
    max_output_bytes: int,
) -> "RemoteResult":
    """Lazy default factory for the transport request dataclasses."""
    from .bundle import InspectFilters, InspectRequest

    return InspectRequest(
        request_id=request_id,
        op="INSPECT",
        kind=kind,
        filters=InspectFilters(
            partition=filters.get("partition"),
            queue=filters.get("queue"),
            managed_job_id=filters.get("managed_job_id"),
            scheduler_id=filters.get("scheduler_id"),
            cluster=filters.get("cluster"),
        ),
        timeout_s=timeout_s,
        max_output_bytes=max_output_bytes,
    )


def _default_transport() -> object:
    """Lazy default transport wiring."""
    from . import bundle

    for name in ("TransportClient", "SlurmOpsTransport"):
        candidate = getattr(bundle, name, None)
        if candidate is not None:
            return candidate()
    raise RuntimeError("managed Slurm transport is not available")


# ---------------------------------------------------------------------------
# Inspection service
# ---------------------------------------------------------------------------


class SlurmInspectionService:
    """Authorized, cached, paginated Slurm inspection and diagnostics.

    The service takes an injected ``transport`` (async ``inspect(target,
    request)``), an optional :class:`JobStore`, an optional S2
    :class:`RateLimiter`, and an optional request factory.  Tests inject a
    self-contained stub; production wiring injects the real transport and store
    and the default factory lazily imports the bundle dataclasses.
    """

    def __init__(
        self,
        *,
        transport: object | None = None,
        job_store: JobStore | None = None,
        rate_limiter: object | None = None,
        request_factory: Callable[..., object] | None = None,
        cursor_secret: bytes | str | None = None,
        state_root: str | os.PathLike[str] | None = None,
        cache_max_entries: int = _MAX_CACHE_ENTRIES,
        cache_max_entries_per_principal: int | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self._transport = transport
        self._job_store = job_store
        self._rate_limiter = rate_limiter
        self._request_factory = request_factory
        self._state_root = (
            os.fspath(state_root) if state_root is not None else None
        )
        self._clock = clock
        if cursor_secret is None:
            self._cursor_secret = secrets.token_bytes(32)
        elif isinstance(cursor_secret, str):
            self._cursor_secret = cursor_secret.encode("utf-8")
        else:
            self._cursor_secret = bytes(cursor_secret)
        self._cache_max_entries = _positive_int(
            cache_max_entries, _MAX_CACHE_ENTRIES
        )
        if cache_max_entries_per_principal is None:
            per_principal = max(
                1,
                min(
                    self._cache_max_entries,
                    _MAX_CACHE_ENTRIES_PER_PRINCIPAL,
                ),
            )
        else:
            per_principal = _positive_int(
                cache_max_entries_per_principal,
                _MAX_CACHE_ENTRIES_PER_PRINCIPAL,
            )
        self._cache_max_entries_per_principal = max(
            1, min(self._cache_max_entries, per_principal)
        )
        self._cache: dict[tuple[str, str, str, str, str], _CacheEntry] = {}
        self._inflight: dict[
            tuple[str, str, str, str, str], asyncio.Task[object]
        ] = {}
        self._sem_loop: asyncio.AbstractEventLoop | None = None
        self._route_sems: dict[str, tuple[int, asyncio.Semaphore]] = {}
        self._principal_sems: dict[str, tuple[int, asyncio.Semaphore]] = {}

    # -- clock --------------------------------------------------------------

    def _now(self, now: object) -> float:
        """Resolve the request time, using the injected clock when present."""
        if now is not None:
            return _coerce_now(now)
        if self._clock is not None:
            try:
                return _coerce_now(self._clock())
            except Exception:
                pass
        return _coerce_now(None)

    # -- overridable request factory ---------------------------------------

    def build_request(
        self,
        *,
        request_id: str,
        kind: str,
        filters: Mapping[str, str | None],
        timeout_s: int,
        max_output_bytes: int,
    ) -> object:
        if self._request_factory is not None:
            return self._request_factory(
                request_id=request_id,
                op="INSPECT",
                kind=kind,
                filters=dict(filters),
                timeout_s=timeout_s,
                max_output_bytes=max_output_bytes,
            )
        return _default_request_factory(
            request_id=request_id,
            op="INSPECT",
            kind=kind,
            filters=filters,
            timeout_s=timeout_s,
            max_output_bytes=max_output_bytes,
        )

    # -- cache / invalidation ----------------------------------------------

    def invalidate(self, policy_revision: object | None = None) -> None:
        """Drop cached results, optionally only those of another revision."""
        if policy_revision is None:
            self._cache.clear()
            return
        current = str(policy_revision)
        for key in list(self._cache.keys()):
            if key[4] != current:
                self._cache.pop(key, None)

    def _prune_revision(self, revision: object) -> None:
        current = str(revision)
        for key in list(self._cache.keys()):
            if key[4] != current:
                self._cache.pop(key, None)

    def _store_cache(
        self,
        key: tuple[str, str, str, str, str],
        entry: _CacheEntry,
    ) -> None:
        if key in self._cache:
            self._cache[key] = entry
            return
        principal = key[0]
        principal_keys = [
            item for item in self._cache if item[0] == principal
        ]
        while (
            principal_keys
            and len(principal_keys) >= self._cache_max_entries_per_principal
        ):
            oldest_key = min(
                principal_keys,
                key=lambda item: self._cache[item].fetched_at,
            )
            self._cache.pop(oldest_key, None)
            principal_keys.remove(oldest_key)
        while len(self._cache) >= self._cache_max_entries:
            oldest_key = min(
                self._cache, key=lambda item: self._cache[item].fetched_at
            )
            self._cache.pop(oldest_key, None)
        self._cache[key] = entry

    # -- dependency resolution ---------------------------------------------

    def _resolve_transport(self) -> object | None:
        if self._transport is not None:
            return self._transport
        try:
            transport = _default_transport()
        except Exception:
            return None
        self._transport = transport
        return transport

    def _state_root_path(self) -> str | None:
        if self._state_root is not None:
            return self._state_root
        root = os.environ.get("COMPUTEMCP_STATE_DIR")
        return root or None

    def _resolve_store(self) -> JobStore | None:
        if self._job_store is not None:
            return self._job_store
        root = self._state_root_path()
        if not root:
            return None
        try:
            self._job_store = JobStore(root)
        except Exception:
            return None
        return self._job_store

    def _resolve_rate_limiter(
        self, snapshot: PolicySnapshot
    ) -> object | None:
        if self._rate_limiter is not None:
            return self._rate_limiter
        root = self._state_root_path()
        if not root:
            return None
        try:
            from .jobs import RateLimiter

            self._rate_limiter = RateLimiter(root, snapshot)
        except Exception:
            return None
        return self._rate_limiter

    # -- cursors ------------------------------------------------------------

    def _cursor_binding(
        self, prepared: _PreparedOperation, snapshot: PolicySnapshot
    ) -> str:
        return _digest(
            {
                "v": 1,
                "op": prepared.operation,
                "target": prepared.target,
                "principal": hashlib.sha256(
                    prepared.principal.encode("utf-8")
                ).hexdigest()[:32],
                "filter": prepared.filter_digest,
                "revision": str(snapshot.revision),
            }
        )

    @staticmethod
    def _b64_encode(data: bytes) -> str:
        return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")

    @staticmethod
    def _b64_decode(text: str) -> bytes:
        padding = "=" * (-len(text) % 4)
        return base64.urlsafe_b64decode(text + padding)

    @staticmethod
    def _view_digest(view: _ViewResult) -> str:
        return _digest(
            {
                "observed_at": view.observed_at,
                "rows": view.rows,
                "zero_capacity": view.zero_capacity,
            }
        )

    def _encode_cursor(
        self,
        prepared: _PreparedOperation,
        snapshot: PolicySnapshot,
        *,
        offset: int,
        when: float,
        ttl: int,
        digest: str,
    ) -> str:
        payload = {
            "v": 1,
            "b": self._cursor_binding(prepared, snapshot),
            "o": offset,
            "e": when + ttl,
            "d": digest,
        }
        raw = _canonical_json(payload)
        signature = hmac.new(
            self._cursor_secret, raw, hashlib.sha256
        ).digest()
        return self._b64_encode(raw) + "." + self._b64_encode(signature)

    def _decode_cursor(
        self,
        cursor: object,
        prepared: _PreparedOperation,
        snapshot: PolicySnapshot,
        when: float,
        max_offset: int,
    ) -> tuple[int, str]:
        invalid = _invalid("invalid cursor")
        if (
            not isinstance(cursor, str)
            or not cursor
            or len(cursor) > _MAX_CURSOR_BYTES
            or cursor.count(".") != 1
        ):
            raise invalid
        raw_part, sig_part = cursor.split(".", 1)
        try:
            raw = self._b64_decode(raw_part)
            signature = self._b64_decode(sig_part)
        except (binascii.Error, ValueError):
            raise invalid
        expected = hmac.new(
            self._cursor_secret, raw, hashlib.sha256
        ).digest()
        if not hmac.compare_digest(signature, expected):
            raise invalid
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            raise invalid
        if not isinstance(payload, dict) or payload.get("v") != 1:
            raise invalid
        if payload.get("b") != self._cursor_binding(prepared, snapshot):
            raise invalid
        offset = payload.get("o")
        expires = payload.get("e")
        digest = payload.get("d")
        if isinstance(offset, bool) or not isinstance(offset, int):
            raise invalid
        if offset < 0 or offset > max_offset:
            raise invalid
        if isinstance(expires, bool) or not isinstance(expires, (int, float)):
            raise invalid
        if (
            not isinstance(digest, str)
            or len(digest) != 64
            or any(ch not in "0123456789abcdef" for ch in digest)
        ):
            raise invalid
        expires_f = float(expires)
        if not math.isfinite(expires_f) or when >= expires_f:
            raise invalid
        return offset, digest

    # -- concurrency --------------------------------------------------------

    def _semaphores(
        self,
        snapshot: PolicySnapshot,
        prepared: _PreparedOperation,
    ) -> tuple[asyncio.Semaphore, asyncio.Semaphore]:
        loop = asyncio.get_running_loop()
        if self._sem_loop is not loop:
            self._sem_loop = loop
            self._route_sems = {}
            self._principal_sems = {}
        defaults = getattr(snapshot, "draft_defaults", None)
        route_limit = _positive_int(
            getattr(
                defaults,
                "inspect_concurrency_per_route",
                _DEFAULT_ROUTE_CONCURRENCY,
            ),
            _DEFAULT_ROUTE_CONCURRENCY,
        )
        principal_limit = _positive_int(
            getattr(
                defaults,
                "inspect_concurrency_per_principal",
                _DEFAULT_PRINCIPAL_CONCURRENCY,
            ),
            _DEFAULT_PRINCIPAL_CONCURRENCY,
        )
        route_key = prepared.route_key
        route_entry = self._route_sems.get(route_key)
        if route_entry is None or route_entry[0] != route_limit:
            route_entry = (route_limit, asyncio.Semaphore(route_limit))
            self._route_sems[route_key] = route_entry
        principal_entry = self._principal_sems.get(prepared.principal)
        if principal_entry is None or principal_entry[0] != principal_limit:
            principal_entry = (
                principal_limit,
                asyncio.Semaphore(principal_limit),
            )
            self._principal_sems[prepared.principal] = principal_entry
        return principal_entry[1], route_entry[1]

    # -- transport ----------------------------------------------------------

    @staticmethod
    def _capability_attr(caps: object, name: str, default=None):
        if isinstance(caps, Mapping):
            return caps.get(name, default)
        return getattr(caps, name, default)

    async def _capability_allows(
        self,
        transport: object,
        target: object,
        kind: str,
        timeout_s: int,
    ) -> tuple[bool, Mapping[str, str]]:
        """Return (inspection allowed, advertised parser_versions)."""
        fn = getattr(transport, "deployed_capabilities", None)
        if not callable(fn):
            fn = getattr(transport, "capabilities", None)
        if not callable(fn):
            return True, {}
        try:
            caps = fn(target)
            if inspectlib.isawaitable(caps):
                caps = await asyncio.wait_for(
                    caps, timeout=max(1.0, min(float(timeout_s), 10.0))
                )
        except Exception:
            return False, {}
        if caps is None:
            return False, {}
        if isinstance(caps, (list, tuple, set, frozenset)):
            try:
                values = set(caps)
            except TypeError:
                return False, {}
            allowed = "INSPECT" in values or kind in values
            return allowed, {}
        available = self._capability_attr(caps, "available", None)
        if available is False:
            return False, {}
        # Typed inspection parses machine records only from stdout and
        # separates stderr diagnostics; a helper expected to advertise this
        # capability must explicitly report True.
        if self._capability_attr(caps, "stdout_stderr_separated", False) is not True:
            return False, {}
        ops = self._capability_attr(caps, "operations", None)
        inspect_kinds = self._capability_attr(caps, "inspect_kinds", None)
        inspect_ops = self._capability_attr(caps, "inspect_operations", None)
        raw_caps = self._capability_attr(caps, "capabilities", None)
        advertised_kinds = (
            inspect_kinds if inspect_kinds is not None else inspect_ops
        )
        allowed = False
        if advertised_kinds is not None:
            # An explicitly advertised inspect kind list is authoritative: a
            # generic INSPECT operation never widens it to every parser kind.
            if isinstance(advertised_kinds, (str, bytes)):
                return False, {}
            try:
                allowed = kind in set(advertised_kinds)
            except TypeError:
                return False, {}
        else:
            for candidate in (ops, raw_caps):
                if candidate is None:
                    continue
                if isinstance(candidate, (str, bytes)):
                    continue
                try:
                    values = set(candidate)
                except TypeError:
                    continue
                if "INSPECT" in values or "inspect" in values or kind in values:
                    allowed = True
                    break
            if not allowed and ops is not None:
                if not isinstance(ops, (str, bytes)):
                    try:
                        allowed = kind in set(ops)
                    except TypeError:
                        allowed = False
        if not allowed:
            return False, {}
        parser_versions_raw = self._capability_attr(
            caps, "parser_versions", None
        )
        if isinstance(parser_versions_raw, Mapping):
            parser_versions = {
                str(key): str(value)
                for key, value in parser_versions_raw.items()
                if isinstance(key, str) and isinstance(value, str) and value
            }
        else:
            parser_versions = {}
        return True, parser_versions

    async def _invoke_transport(
        self,
        transport: object,
        target: object,
        request: object,
        *,
        timeout_s: int,
        grace: float,
    ) -> object | None:
        fn = getattr(transport, "inspect", None)
        if not callable(fn):
            return None
        try:
            outcome = fn(target, request)
            if inspectlib.isawaitable(outcome):
                outcome = await asyncio.wait_for(
                    outcome, timeout=float(timeout_s) + max(0.0, grace)
                )
            return outcome
        except (asyncio.TimeoutError, TimeoutError):
            return None
        except Exception:
            return None

    def _consume_rate(
        self,
        prepared: _PreparedOperation,
        snapshot: PolicySnapshot,
        when: float,
    ) -> None:
        if prepared.pool_id is None:
            return
        limiter = self._resolve_rate_limiter(snapshot)
        if limiter is None:
            raise PolicyError(
                "rate_limit_unavailable",
                "inspection rate limiting is unavailable",
            )
        try:
            # Bind the decision to the caller's exact policy snapshot instead
            # of mutating the shared limiter snapshot: a concurrent reload or
            # inspection must never change limits mid-decision or be
            # overwritten by an older inspection.
            decision = limiter.consume(
                prepared.pool_id,
                prepared.principal,
                prepared.bucket,
                prepared.cost,
                now=when,
                snapshot=snapshot,
            )
        except PolicyError:
            raise
        except Exception:
            raise PolicyError(
                "rate_limit_unavailable",
                "inspection rate limiting is unavailable",
            )
        allowed = bool(getattr(decision, "allowed", False))
        if allowed:
            return
        retry = getattr(decision, "retry_after", None)
        if isinstance(retry, bool) or not isinstance(retry, int):
            raise PolicyError(
                "rate_limit_unavailable",
                "inspection rate limiting is unavailable",
            )
        raise PolicyError(
            "rate_limited",
            "inspection rate limit exceeded",
            retry_after=max(1, min(60, retry)),
        )

    @staticmethod
    def _remote_code(value: object) -> str | None:
        if not isinstance(value, str):
            return None
        return value if _REMOTE_CODE_RE.match(value) else None

    async def _fetch(
        self,
        prepared: _PreparedOperation,
        snapshot: PolicySnapshot,
        when: float,
    ) -> tuple[_CacheEntry | None, str | None]:
        transport = self._resolve_transport()
        if transport is None:
            return None, None
        transport_target = (
            prepared.target_config
            if prepared.target_config is not None
            else prepared.target
        )
        allowed, parser_versions = await self._capability_allows(
            transport,
            transport_target,
            prepared.helper_kind,
            prepared.timeout_s,
        )
        if not allowed:
            return None, None
        expected_parser_key = _INSPECT_PARSER_KEYS.get(prepared.helper_kind)
        expected_parser_version = (
            parser_versions.get(expected_parser_key)
            if parser_versions and expected_parser_key
            else None
        )
        if parser_versions and not expected_parser_version:
            return None, None
        try:
            request = self.build_request(
                request_id="insp-" + uuid.uuid4().hex,
                kind=prepared.helper_kind,
                filters=prepared.filters,
                timeout_s=prepared.timeout_s,
                max_output_bytes=prepared.max_output_bytes,
            )
        except Exception:
            return None, None
        defaults = getattr(snapshot, "draft_defaults", None)
        grace_raw = getattr(
            defaults,
            "process_kill_grace_seconds",
            _DEFAULT_KILL_GRACE_SECONDS,
        )
        grace = (
            float(grace_raw)
            if isinstance(grace_raw, (int, float))
            and not isinstance(grace_raw, bool)
            and math.isfinite(float(grace_raw))
            else _DEFAULT_KILL_GRACE_SECONDS
        )
        principal_sem, route_sem = self._semaphores(snapshot, prepared)
        async with principal_sem:
            async with route_sem:
                result = await self._invoke_transport(
                    transport,
                    transport_target,
                    request,
                    timeout_s=prepared.timeout_s,
                    grace=grace,
                )
        if result is None:
            return None, None
        status = _rget(result, "status", None)
        if not isinstance(status, str) or status not in _VALID_REMOTE_STATUSES:
            return None, None
        if status != "ok":
            return None, self._remote_code(_rget(result, "code", None))
        remote_cost = _rget(result, "remote_cost", None)
        if remote_cost is not None and (
            isinstance(remote_cost, bool)
            or not isinstance(remote_cost, int)
            or remote_cost < 0
        ):
            return None, None
        parser_version = _rget(result, "parser_version", None)
        if parser_version is not None and not isinstance(parser_version, str):
            return None, None
        if expected_parser_version is not None and parser_version != expected_parser_version:
            return None, None
        sacct_variant = _rget(result, "sacct_field_variant", None)
        if prepared.helper_kind == "accounting" and (
            not isinstance(sacct_variant, str)
            or sacct_variant not in _SACCT_FIELD_VARIANTS
        ):
            return None, "accounting_unavailable"
        try:
            observed_at = _validate_observed_at(
                _rget(result, "observed_at", None)
            )
            # The helper already enforced the raw stdout byte budget.  Parsed
            # records expand (key names, booleans, integers, nested GPU lists)
            # and need an independent structural bound.
            records = _records_within_bounds(_rget(result, "records", None))
            if prepared.helper_kind == "accounting":
                if sacct_variant == _SACCT_FIELD_VARIANT_BASE and any(
                    isinstance(raw, Mapping) and "timed_out" in raw
                    for raw in records
                ):
                    return None, "accounting_unavailable"
                if sacct_variant == _SACCT_FIELD_VARIANT_TIMED_OUT and any(
                    isinstance(raw, Mapping) and "timed_out" not in raw
                    for raw in records
                ):
                    return None, "accounting_unavailable"
            projected = prepared.project(records, observed_at)
            rows = _copy_rows(projected.rows)
            node_shapes = _copy_rows(projected.node_shapes)
        except _ProjectionError:
            code = (
                "accounting_unavailable"
                if prepared.helper_kind == "accounting"
                else None
            )
            return None, code
        if len(rows) > _MAX_RECORDS or len(node_shapes) > _MAX_RECORDS:
            return None, None
        return (
            _CacheEntry(
                fetched_at=when,
                observed_at=observed_at,
                rows=rows,
                zero_capacity=bool(projected.zero_capacity),
                node_shapes=node_shapes,
            ),
            None,
        )

    async def _fetch_and_store(
        self,
        prepared: _PreparedOperation,
        snapshot: PolicySnapshot,
        when: float,
    ) -> tuple[_CacheEntry | None, str | None]:
        entry, code = await self._fetch(prepared, snapshot, when)
        if entry is not None:
            self._store_cache(prepared.cache_key, entry)
        return entry, code

    async def _fetch_once(
        self,
        prepared: _PreparedOperation,
        snapshot: PolicySnapshot,
        when: float,
    ) -> tuple[_CacheEntry | None, str | None]:
        key = prepared.cache_key
        task = self._inflight.get(key)
        if task is None or task.done():
            task = asyncio.create_task(
                self._fetch_and_store(prepared, snapshot, when)
            )
            self._inflight[key] = task

            def _cleanup(
                finished: asyncio.Task[object],
                *,
                cache_key: tuple[str, str, str, str, str] = key,
            ) -> None:
                if self._inflight.get(cache_key) is finished:
                    self._inflight.pop(cache_key, None)

            task.add_done_callback(_cleanup)
        return await asyncio.shield(task)  # type: ignore[return-value]

    async def _execute(
        self,
        prepared: _PreparedOperation,
        snapshot: PolicySnapshot,
        when: float,
    ) -> _ViewResult:
        # Every inspection request consumes budget, including cached replies;
        # otherwise a client can poll a cached view without ever hitting 429.
        if prepared.pool_id is not None:
            await asyncio.to_thread(
                self._consume_rate, prepared, snapshot, when
            )
        entry = self._cache.get(prepared.cache_key)
        if entry is not None:
            age = when - entry.fetched_at
            if 0.0 <= age <= float(prepared.cache_seconds):
                return _ViewResult(
                    rows=entry.rows,
                    observed_at=entry.observed_at,
                    stale=False,
                    unavailable=False,
                    zero_capacity=entry.zero_capacity,
                    node_shapes=entry.node_shapes,
                    entry=entry,
                )
        fresh, code = await self._fetch_once(prepared, snapshot, when)
        if fresh is not None:
            return _ViewResult(
                rows=fresh.rows,
                observed_at=fresh.observed_at,
                stale=False,
                unavailable=False,
                zero_capacity=fresh.zero_capacity,
                node_shapes=fresh.node_shapes,
                entry=fresh,
            )
        if prepared.stale_allowed and entry is not None:
            age = when - entry.fetched_at
            max_stale = float(_max_stale_seconds(snapshot))
            if 0.0 <= age <= max_stale:
                return _ViewResult(
                    rows=entry.rows,
                    observed_at=entry.observed_at,
                    stale=True,
                    unavailable=False,
                    zero_capacity=entry.zero_capacity,
                    node_shapes=entry.node_shapes,
                    entry=entry,
                )
        return _ViewResult(
            rows=(),
            observed_at=None,
            stale=False,
            unavailable=True,
            zero_capacity=False,
            node_shapes=(),
            entry=None,
            code=code,
        )

    # -- preparation --------------------------------------------------------

    def _build_prepared(
        self,
        *,
        snapshot: PolicySnapshot,
        principal: str,
        target: str,
        target_policy: TargetSlurmPolicy,
        route_key: str,
        operation: str,
        helper_kind: str,
        filters: Mapping[str, str | None],
        cache_extra: tuple,
        timeout_s: int,
        max_output_bytes: int,
        cache_seconds: int,
        project: Callable[
            [tuple[Mapping[str, object], ...], str], _ProjectionResult
        ],
        selection: Mapping[str, object] | None = None,
    ) -> _PreparedOperation:
        filter_digest = _digest(
            {
                "helper_kind": helper_kind,
                "filters": dict(filters),
                "extra": list(cache_extra),
            }
        )
        cache_key = (
            principal,
            target,
            operation,
            filter_digest,
            str(snapshot.revision),
        )
        return _PreparedOperation(
            operation=operation,
            target=target,
            target_config=snapshot.config.targets.get(target),
            principal=principal,
            helper_kind=helper_kind,
            filters=dict(filters),
            timeout_s=timeout_s,
            max_output_bytes=max_output_bytes,
            cache_seconds=cache_seconds,
            pool_id=target_policy.resource_pool,
            cost=int(REMOTE_COSTS.get(operation, 1)),
            bucket=str(
                RATE_BUCKET_BY_OPERATION.get(operation, "inspections")
            ),
            stale_allowed=operation in _STALE_ALLOWED_OPERATIONS,
            route_key=route_key,
            filter_digest=filter_digest,
            cache_key=cache_key,
            project=project,
            selection=selection,
        )

    def _prepare(
        self,
        snapshot: PolicySnapshot,
        principal: str,
        target: str,
        operation: str,
        *,
        queue: object,
        job_id: object,
        partition: object,
        environment: object = None,
        when: float,
    ) -> _PreparedOperation:
        if not isinstance(snapshot, PolicySnapshot):
            raise _invalid("snapshot must be a PolicySnapshot")
        if not isinstance(principal, str) or not principal:
            raise _invalid("principal must be a non-empty string")
        if not isinstance(target, str) or not target:
            raise _invalid("target must be a non-empty string")
        if not isinstance(operation, str) or operation not in INSPECT_OPERATIONS:
            raise _invalid("unknown inspection operation")
        target_config = snapshot.config.targets.get(target)
        if target_config is None:
            raise _not_found()
        target_policy = _target_policy(snapshot, target)
        client_policy = _client_policy(snapshot, principal)
        client_config = snapshot.config.clients.get(principal)
        if client_config is None:
            raise _not_found()
        allowed = client_config.may_access(target) or (
            target in client_policy.access
        )
        if not allowed:
            raise _not_found()
        env_name: str | None = None
        if environment is not None:
            if not isinstance(environment, str):
                raise _invalid("environment must be a string")
            env_name = _validate_filter_identifier(
                environment, field="environment"
            )
            if not _v2_slurm(snapshot, target_policy):
                raise _invalid(
                    "environment filter is not supported for this target"
                )
        route_key = getattr(target_config, "login", None) or target
        context = {
            "snapshot": snapshot,
            "principal": principal,
            "target": target,
            "target_config": target_config,
            "target_policy": target_policy,
            "client_policy": client_policy,
            "client_config": client_config,
            "route_key": route_key,
            "environment": env_name,
            "when": when,
        }
        if operation == "partitions":
            if partition is not None:
                raise _invalid("partition filter is not allowed for this operation")
            if job_id is not None:
                raise _invalid("job_id filter is not allowed for this operation")
            return self._prepare_partitions(context, queue=queue)
        if operation == "nodes":
            if partition is not None:
                raise _invalid("partition filter is not allowed for this operation")
            if job_id is not None:
                raise _invalid("job_id filter is not allowed for this operation")
            return self._prepare_nodes(context, queue=queue)
        if operation == "jobs":
            if partition is not None:
                raise _invalid("partition filter is not allowed for this operation")
            if job_id is not None:
                raise _invalid("job_id filter is not allowed for this operation")
            return self._prepare_jobs(context, queue=queue)
        if operation == "accounting":
            if queue is not None or partition is not None:
                raise _invalid(
                    "queue/partition filters are not allowed for accounting"
                )
            return self._prepare_accounting(context, job_id=job_id)
        if operation == "diagnose":
            if queue is not None or partition is not None:
                raise _invalid(
                    "queue/partition filters are not allowed for diagnose"
                )
            return self._prepare_diagnose(context, job_id=job_id)
        if operation == "discover_partitions":
            if queue is not None or job_id is not None:
                raise _invalid(
                    "queue/job_id filters are not allowed for discovery"
                )
            return self._prepare_discover(context, partition=partition)
        if operation == "own_associations":
            if queue is not None or job_id is not None:
                raise _invalid(
                    "queue/job_id filters are not allowed for associations"
                )
            return self._prepare_own_associations(context, partition=partition)
        raise _invalid("unknown inspection operation")

    def _standard_queue_scope(
        self,
        context: dict[str, object],
        queue: object,
    ) -> tuple[
        str | None,
        set[str] | None,
        str | None,
        dict[str, list[str]],
        tuple[str, ...],
    ]:
        snapshot: PolicySnapshot = context["snapshot"]  # type: ignore[assignment]
        principal: str = context["principal"]  # type: ignore[assignment]
        target: str = context["target"]  # type: ignore[assignment]
        target_config: TargetConfig = context["target_config"]  # type: ignore[assignment]
        target_policy: TargetSlurmPolicy = context["target_policy"]  # type: ignore[assignment]
        client_policy: ClientSlurmPolicy = context["client_policy"]  # type: ignore[assignment]
        env_filter: str | None = context.get("environment")  # type: ignore[assignment]
        queue_name = _validate_filter_identifier(queue, field="queue", queue=True)
        if _v2_slurm(snapshot, target_policy):
            visible = _v2_visible_queue_names(
                snapshot, principal, target, target_policy
            )
            if queue_name is not None:
                if (
                    queue_name not in target_policy.queues
                    or queue_name not in visible
                ):
                    raise _not_found()
                if env_filter is not None and env_filter not in _v2_permitted_environments(
                    target_policy, client_policy, target, queue_name
                ):
                    raise _not_found()
                profile = target_policy.queues[queue_name]
                return (
                    queue_name,
                    {profile.partition},
                    profile.partition,
                    {profile.partition: [queue_name]},
                    (queue_name,),
                )
            if not visible:
                raise _denied("queue access is not permitted")
            scoped = _v2_scoped_aliases(
                snapshot,
                principal,
                target,
                target_policy,
                client_policy,
                env_filter,
                base=visible,
            )
            queue_map: dict[str, list[str]] = {}
            for alias in sorted(scoped):
                profile = target_policy.queues[alias]
                queue_map.setdefault(profile.partition, []).append(alias)
            selected = set(queue_map)
            rpc_partition = (
                next(iter(selected)) if len(selected) == 1 else None
            )
            return None, selected, rpc_partition, queue_map, tuple(scoped)
        if queue_name is not None:
            raise _not_found()
        return None, None, None, {}, ()

    def _prepare_partitions(
        self, context: dict[str, object], *, queue: object
    ) -> _PreparedOperation:
        snapshot: PolicySnapshot = context["snapshot"]  # type: ignore[assignment]
        principal: str = context["principal"]  # type: ignore[assignment]
        target: str = context["target"]  # type: ignore[assignment]
        target_config: TargetConfig = context["target_config"]  # type: ignore[assignment]
        target_policy: TargetSlurmPolicy = context["target_policy"]  # type: ignore[assignment]
        client_policy: ClientSlurmPolicy = context["client_policy"]  # type: ignore[assignment]
        route_key: str = context["route_key"]  # type: ignore[assignment]
        _require_inspect_operation(target_policy, "partitions")
        v2 = _v2_slurm(snapshot, target_policy)
        env_filter: str | None = context.get("environment")  # type: ignore[assignment]
        (
            queue_name,
            selected,
            rpc_partition,
            queue_map,
            scoped_aliases,
        ) = self._standard_queue_scope(context, queue)
        selection = (
            _v2_selection(
                context, env_filter, queue_name, scoped_aliases
            )
            if v2
            else None
        )
        metadata = selection["queues"] if selection is not None else None
        filters = _filters(
            partition=rpc_partition,
            queue=queue_name,
            # sinfo --clusters opens accounting storage; a configured local
            # cluster_id must not force it on a non-federated site.
            cluster=None,
        )
        timeout, max_output, cache_seconds = _inspect_policy_values(
            target_policy
        )

        def project(
            records: tuple[Mapping[str, object], ...], observed_at: str
        ) -> _ProjectionResult:
            node_rows = _validate_partition_records(records)
            summaries, shapes = _aggregate_partitions(
                node_rows,
                allowed_partitions=selected,
                queue_map=queue_map,
                queue_metadata=metadata,  # type: ignore[arg-type]
            )
            return _ProjectionResult(
                tuple(summaries),
                _partitions_zero_capacity(summaries),
                shapes,
            )

        cache_extra: tuple[object, ...] = (
            sorted(selected) if selected is not None else None,
            queue_name,
        )
        if v2:
            cache_extra += (
                env_filter,
                sorted(scoped_aliases),
            )
        return self._build_prepared(
            snapshot=snapshot,
            principal=principal,
            target=target,
            target_policy=target_policy,
            route_key=route_key,
            operation="partitions",
            helper_kind="partitions",
            filters=filters,
            cache_extra=cache_extra,
            timeout_s=timeout,
            max_output_bytes=max_output,
            cache_seconds=cache_seconds,
            project=project,
            selection=selection,
        )

    def _prepare_nodes(
        self, context: dict[str, object], *, queue: object
    ) -> _PreparedOperation:
        snapshot: PolicySnapshot = context["snapshot"]  # type: ignore[assignment]
        principal: str = context["principal"]  # type: ignore[assignment]
        target: str = context["target"]  # type: ignore[assignment]
        target_config: TargetConfig = context["target_config"]  # type: ignore[assignment]
        target_policy: TargetSlurmPolicy = context["target_policy"]  # type: ignore[assignment]
        client_policy: ClientSlurmPolicy = context["client_policy"]  # type: ignore[assignment]
        route_key: str = context["route_key"]  # type: ignore[assignment]
        _require_inspect_operation(target_policy, "nodes")
        if queue is None:
            raise _invalid("queue filter is required for nodes")
        v2 = _v2_slurm(snapshot, target_policy)
        env_filter: str | None = context.get("environment")  # type: ignore[assignment]
        (
            queue_name,
            selected,
            rpc_partition,
            queue_map,
            scoped_aliases,
        ) = self._standard_queue_scope(context, queue)
        if (
            queue_name is None
            or selected is None
            or rpc_partition is None
        ):
            raise _not_found()
        selection = (
            _v2_selection(
                context, env_filter, queue_name, scoped_aliases
            )
            if v2
            else None
        )
        allowed_partitions = frozenset(selected)
        filters = _filters(
            partition=rpc_partition,
            queue=queue_name,
            # Like partitions, avoid sinfo --clusters accounting-storage open.
            cluster=None,
        )
        timeout, max_output, cache_seconds = _inspect_policy_values(
            target_policy
        )

        def project(
            records: tuple[Mapping[str, object], ...], observed_at: str
        ) -> _ProjectionResult:
            node_rows = _validate_node_records(records)
            output: list[dict[str, object]] = []
            for row in node_rows:
                # Hidden/unauthorized partition rows are omitted server-side.
                if row.partition not in allowed_partitions:
                    continue
                gpus_sorted = sorted(
                    row.gpus,
                    key=lambda entry: (
                        entry.type is not None,
                        entry.type or "",
                        entry.count,
                    ),
                )
                output.append(
                    {
                        "node": row.node,
                        "partition": row.partition,
                        "queues": sorted(queue_map.get(row.partition, ())),
                        "state": row.state,
                        "state_flags": list(row.state_flags),
                        "unavailable": (
                            row.unavailable or row.partition_unavailable
                        ),
                        "reason": row.reason,
                        "cpus": row.cpus,
                        "memory_mib": row.memory_mib,
                        "gres": row.gres,
                        "gpus": [
                            {"type": entry.type, "count": entry.count}
                            for entry in gpus_sorted
                        ],
                        "gpu_count": row.gpu_count,
                        "features": sorted(row.features),
                        "partition_state": row.partition_state,
                        "partition_unavailable": row.partition_unavailable,
                    }
                )
            output.sort(
                key=lambda item: (
                    str(item["partition"]),
                    str(item["node"]),
                )
            )
            return _ProjectionResult(tuple(output))

        cache_extra: tuple[object, ...] = (
            sorted(allowed_partitions),
            queue_name,
        )
        if v2:
            cache_extra += (
                env_filter,
                sorted(scoped_aliases),
            )
        return self._build_prepared(
            snapshot=snapshot,
            principal=principal,
            target=target,
            target_policy=target_policy,
            route_key=route_key,
            operation="nodes",
            helper_kind="nodes",
            filters=filters,
            cache_extra=cache_extra,
            timeout_s=timeout,
            max_output_bytes=max_output,
            cache_seconds=cache_seconds,
            project=project,
            selection=selection,
        )

    def _prepare_jobs(
        self, context: dict[str, object], *, queue: object
    ) -> _PreparedOperation:
        snapshot: PolicySnapshot = context["snapshot"]  # type: ignore[assignment]
        principal: str = context["principal"]  # type: ignore[assignment]
        target: str = context["target"]  # type: ignore[assignment]
        target_config: TargetConfig = context["target_config"]  # type: ignore[assignment]
        target_policy: TargetSlurmPolicy = context["target_policy"]  # type: ignore[assignment]
        client_policy: ClientSlurmPolicy = context["client_policy"]  # type: ignore[assignment]
        route_key: str = context["route_key"]  # type: ignore[assignment]
        _require_inspect_operation(target_policy, "jobs")
        v2 = _v2_slurm(snapshot, target_policy)
        env_filter: str | None = context.get("environment")  # type: ignore[assignment]
        (
            queue_name,
            selected,
            rpc_partition,
            _queue_map,
            scoped_aliases,
        ) = self._standard_queue_scope(context, queue)
        selection = (
            _v2_selection(
                context, env_filter, queue_name, scoped_aliases
            )
            if v2
            else None
        )
        store = self._resolve_store()
        if store is None:
            raise _LocalUnavailable()
        pool_members = (
            {
                name
                for name, policy in snapshot.targets.items()
                if getattr(policy, "resource_pool", None)
                == target_policy.resource_pool
            }
            if target_policy.resource_pool
            else ()
        )
        records = self._store_records_for_inspection(
            store,
            target=target,
            pool_id=target_policy.resource_pool,
            pool_members=pool_members,
        )
        operator = _inspection_admin_allowed(snapshot, principal)
        visible_queues = set(
            _v2_visible_queue_names(
                snapshot, principal, target, target_policy
            )
            if v2
            else _visible_queues(target_policy, client_policy, target)
        )
        allowed_partitions = set(selected) if selected is not None else None
        candidates: list[JobRecord] = []
        for record in records:
            if record.target != target:
                continue
            if getattr(record, "kind", None) == "shared":
                if not _jobs_shared_record_visible(
                    snapshot,
                    target_policy,
                    client_policy,
                    target,
                    record,
                    principal=principal,
                    environment_filter=env_filter,
                ):
                    continue
            elif not operator and record.owner_client_id != principal:
                continue
            if record.state == "terminal":
                continue
            sid = record.slurm_job_id
            if not isinstance(sid, str) or not _SCHEDULER_ID_RE.match(sid):
                continue
            if (
                target_policy.cluster_id
                and record.cluster
                and record.cluster != target_policy.cluster_id
            ):
                continue
            if v2:
                if not operator:
                    if not _v2_record_visible(
                        snapshot,
                        target_policy,
                        client_policy,
                        target,
                        record,
                        operator=False,
                        principal=principal,
                        environment_filter=env_filter,
                    ):
                        continue
                    if queue_name is not None:
                        if record.queue is not None:
                            if record.queue != queue_name:
                                continue
                        elif record.partition is not None:
                            if (
                                allowed_partitions is None
                                or record.partition not in allowed_partitions
                            ):
                                continue
                        else:
                            continue
                else:
                    if queue_name is not None:
                        profile = target_policy.queues.get(queue_name)
                        if (
                            profile is not None
                            and record.partition is not None
                            and record.partition != profile.partition
                        ):
                            continue
                        if (
                            record.queue is not None
                            and record.queue != queue_name
                        ):
                            continue
                    if env_filter is not None:
                        rec_env = _record_environment(record)
                        if rec_env != env_filter:
                            continue
            elif target_policy.queues and not operator:
                if record.queue is not None:
                    if record.queue not in visible_queues:
                        continue
                    if (
                        queue_name is not None
                        and record.queue != queue_name
                    ):
                        continue
                elif record.partition is not None:
                    if (
                        allowed_partitions is not None
                        and record.partition not in allowed_partitions
                    ):
                        continue
                else:
                    continue
            elif target_policy.queues and operator:
                if queue_name is not None:
                    profile = target_policy.queues.get(queue_name)
                    if (
                        profile is not None
                        and record.partition is not None
                        and record.partition != profile.partition
                    ):
                        continue
                    if (
                        record.queue is not None
                        and record.queue != queue_name
                    ):
                        continue
            else:
                if (
                    allowed_partitions is not None
                    and record.partition is not None
                    and record.partition not in allowed_partitions
                ):
                    continue
            candidates.append(record)
        seen_sids: set[str] = set()
        for record in candidates:
            assert record.slurm_job_id is not None
            if record.slurm_job_id in seen_sids:
                raise _LocalUnavailable()
            seen_sids.add(record.slurm_job_id)
        candidates.sort(key=lambda item: (item.created_at, item.job_id))
        candidate_bindings: list[
            tuple[JobRecord, ManagedBindingExpectation]
        ] = []
        for record in candidates:
            expected = _expectation_for_record(
                record, target_config, target_policy
            )
            if expected is None:
                raise _LocalUnavailable()
            candidate_bindings.append((record, expected))
        filters = _filters(
            partition=rpc_partition,
            queue=queue_name,
            cluster=_jobs_inspect_cluster(
                target_config, target_policy, candidate_bindings
            ),
        )
        timeout, max_output, cache_seconds = _inspect_policy_values(
            target_policy
        )

        def project(
            remote_records: tuple[Mapping[str, object], ...],
            observed_at: str,
        ) -> _ProjectionResult:
            parsed = _validate_job_records(
                remote_records,
                protected_expectations=tuple(
                    expected for _record, expected in candidate_bindings
                ),
            )
            output: list[Mapping[str, object]] = []
            for record, expected in candidate_bindings:
                relevant = [
                    row
                    for row in parsed
                    if _row_is_relevant_to_expectation(expected, row)
                ]
                if not relevant:
                    continue
                evidence = _verify_squeue_binding_records(
                    expected, relevant
                )
                if evidence is None:
                    raise _ProjectionError(
                        "job row binding could not be verified"
                    )
                matched: Mapping[str, object] | None = None
                for row in relevant:
                    try:
                        sid, plain = _parse_slurm_job_id(row.get("scheduler_id"))
                    except _ProjectionError:
                        continue
                    if (
                        plain
                        and sid == evidence.scheduler_id
                        and _verify_squeue_binding_row(expected, row)
                        == evidence
                    ):
                        matched = row
                        break
                if matched is None:
                    raise _ProjectionError(
                        "job row binding could not be verified"
                    )
                state = evidence.normalized_state or str(matched["state"])
                output_row: dict[str, object] = {
                    "managed_job_id": record.job_id,
                    "scheduler_id": evidence.scheduler_id,
                    "state": state,
                    "partition": matched["partition"],
                    "queue": record.queue,
                    "job_name": matched["job_name"],
                    "cpus": matched["cpus"],
                    "nodes": matched["nodes"],
                    "time": matched["time"],
                    "nodelist": matched["nodelist"],
                    "reason": matched["reason"],
                    "estimated_start": matched["estimated_start"],
                }
                if v2:
                    output_row["environment"] = _record_environment(record)
                output.append(output_row)
            return _ProjectionResult(tuple(output))

        candidate_fingerprint = tuple(
            sorted(
                (
                    record.job_id,
                    str(record.slurm_job_id),
                    expected.partition,
                    record.queue,
                    _record_environment(record),
                    record.state,
                    record.cluster,
                )
                for record, expected in candidate_bindings
            )
        )
        cache_extra: tuple[object, ...] = (
            sorted(selected) if selected is not None else None,
            queue_name,
            candidate_fingerprint,
        )
        if v2:
            cache_extra += (env_filter, sorted(scoped_aliases))
        return self._build_prepared(
            snapshot=snapshot,
            principal=principal,
            target=target,
            target_policy=target_policy,
            route_key=route_key,
            operation="jobs",
            helper_kind="jobs",
            filters=filters,
            cache_extra=cache_extra,
            timeout_s=timeout,
            max_output_bytes=max_output,
            cache_seconds=cache_seconds,
            project=project,
            selection=selection,
        )

    def _store_records_for_inspection(
        self,
        store: JobStore,
        *,
        target: str | None = None,
        pool_id: str | None = None,
        pool_members: Sequence[str] = (),
    ) -> list[JobRecord]:
        snapshot_fn = getattr(store, "snapshot", None)
        if callable(snapshot_fn):
            try:
                snapshot = snapshot_fn()
            except Exception:
                raise _LocalUnavailable()
            errors = tuple(getattr(snapshot, "errors", ()) or ())
            if errors:
                blocking = [
                    error
                    for error in errors
                    if store_scan_error_blocks(
                        error,
                        target=target,
                        pool_id=pool_id,
                        pool_members=pool_members,
                    )
                ]
                if blocking or not getattr(snapshot, "complete", False) and not all(
                    hasattr(error, "code") for error in errors
                ):
                    raise _LocalUnavailable()
            elif not getattr(snapshot, "complete", False):
                raise _LocalUnavailable()
            try:
                return list(getattr(snapshot, "records", ()))
            except Exception:
                raise _LocalUnavailable()
        try:
            records = store.scan()
        except Exception:
            raise _LocalUnavailable()
        if getattr(store, "last_scan_errors", None):
            raise _LocalUnavailable()
        return list(records)

    def _load_owned_record(
        self,
        store: JobStore,
        snapshot: PolicySnapshot,
        principal: str,
        target: str,
        job_id: object,
    ) -> JobRecord:
        if not isinstance(job_id, str):
            raise _invalid("job_id must be a string")
        try:
            validate_job_id(job_id)
        except Exception:
            raise _not_found()
        try:
            record = store.try_load_record(job_id)
        except Exception:
            record = None
        if record is None:
            raise _not_found()
        if record.target != target:
            raise _not_found()
        if (
            not _inspection_admin_allowed(snapshot, principal)
            and record.owner_client_id != principal
            and getattr(record, "kind", None) != "shared"
        ):
            raise _not_found()
        return record

    def _prepare_accounting(
        self, context: dict[str, object], *, job_id: object
    ) -> _PreparedOperation:
        snapshot: PolicySnapshot = context["snapshot"]  # type: ignore[assignment]
        principal: str = context["principal"]  # type: ignore[assignment]
        target: str = context["target"]  # type: ignore[assignment]
        target_policy: TargetSlurmPolicy = context["target_policy"]  # type: ignore[assignment]
        client_policy: ClientSlurmPolicy = context["client_policy"]  # type: ignore[assignment]
        route_key: str = context["route_key"]  # type: ignore[assignment]
        _require_inspect_operation(target_policy, "accounting")
        if job_id is None:
            raise _invalid("job_id is required")
        v2 = _v2_slurm(snapshot, target_policy)
        env_filter: str | None = context.get("environment")  # type: ignore[assignment]
        scoped_aliases: tuple[str, ...] = ()
        if v2:
            visible = _v2_visible_queue_names(
                snapshot, principal, target, target_policy
            )
            scoped_aliases = _v2_scoped_aliases(
                snapshot,
                principal,
                target,
                target_policy,
                client_policy,
                env_filter,
                base=visible,
                raise_on_empty=False,
            )
        store = self._resolve_store()
        if store is None:
            raise _LocalUnavailable()
        record = self._load_owned_record(
            store, snapshot, principal, target, job_id
        )
        operator = _inspection_admin_allowed(snapshot, principal)
        if not _record_authorized_for_job_inspect(
            snapshot,
            target_policy,
            client_policy,
            target,
            record,
            principal=principal,
            operator_request=operator,
            environment_filter=env_filter,
        ):
            raise _not_found()
        if (
            target_policy.cluster_id
            and record.cluster
            and record.cluster != target_policy.cluster_id
        ):
            raise _LocalUnavailable()
        scheduler_id = record.slurm_job_id
        if not isinstance(scheduler_id, str) or not _SCHEDULER_ID_RE.match(
            scheduler_id
        ):
            raise _LocalUnavailable()
        target_config = context["target_config"]  # type: ignore[assignment]
        expected = _expectation_for_record(
            record, target_config, target_policy
        )
        if expected is None or expected.scheduler_id is None:
            raise _LocalUnavailable()
        verify_record = record
        if record.partition != expected.partition:
            try:
                verify_record = replace(
                    record, partition=expected.partition
                )
            except Exception:
                raise _LocalUnavailable()
        expected_partition = expected.partition
        when_value = context["when"]  # type: ignore[assignment]
        # Federated accounting must query the tracked route/record cluster
        # instead of letting sacct default to the login node's local cluster.
        filters = _filters(
            managed_job_id=record.job_id,
            scheduler_id=scheduler_id,
            cluster=_record_inspect_cluster(
                target_config, target_policy, record, expected
            ),
        )
        timeout, max_output, cache_seconds = _inspect_policy_values(
            target_policy
        )

        def project(
            records: tuple[Mapping[str, object], ...], observed_at: str
        ) -> _ProjectionResult:
            parsed = _validate_accounting_records(records)
            if not parsed:
                return _ProjectionResult(())
            plain_rows: list[dict[str, object]] = []
            for row in parsed:
                _sid, plain = _parse_slurm_job_id(row.get("scheduler_id"))
                if plain:
                    plain_rows.append(row)
                elif _row_mentions_expected(expected, row):
                    raise _ProjectionError(
                        "accounting row binding could not be verified"
                    )
            if not plain_rows:
                return _ProjectionResult(())
            evidence = verify_managed_binding_records(
                expected, plain_rows  # type: ignore[arg-type]
            )
            if evidence is None:
                raise _ProjectionError(
                    "accounting row binding could not be verified"
                )
            matched: dict[str, object] | None = None
            state_class = scheduler_state_class(evidence.normalized_state)
            for row in plain_rows:
                if row["scheduler_id"] != evidence.scheduler_id:
                    continue
                if verify_managed_binding_row(expected, row) != evidence:
                    continue
                if state_class == "terminal":
                    if not _accounting_timing_valid(
                        verify_record,
                        row,
                        evidence.normalized_state,
                        now=float(when_value),
                    ):
                        continue
                    if accounting_evidence_matches(
                        verify_record,
                        evidence,
                        row,
                        expected=expected,
                        now=float(when_value),
                    ):
                        matched = row
                        break
                elif accounting_active_observation_matches(
                    verify_record,
                    evidence,
                    row,
                    expected=expected,
                    now=float(when_value),
                ):
                    matched = row
                    break
            if matched is None:
                raise _ProjectionError(
                    "accounting row binding could not be verified"
                )
            state = evidence.normalized_state or str(matched["state"])
            output: dict[str, object] = {
                "managed_job_id": record.job_id,
                "scheduler_id": matched["scheduler_id"],
                "state": state,
                "partition": matched["partition"],
                "account": matched["account"],
                "elapsed": matched["elapsed"],
                "exit_code": matched["exit_code"],
                "start": matched["start"],
                "end": matched["end"],
            }
            for key in _ACCOUNTING_NEW_KEYS:
                if key in matched:
                    output[key] = matched[key]
            if v2:
                output["queue"] = record.queue
                output["environment"] = _record_environment(record)
            return _ProjectionResult((output,))

        selection = (
            _v2_selection(context, env_filter, None, scoped_aliases)
            if v2
            else None
        )
        cache_extra: tuple[object, ...] = _record_inspect_fingerprint(
            record, expected_partition
        )
        if v2:
            cache_extra += (env_filter, sorted(scoped_aliases))
        return self._build_prepared(
            snapshot=snapshot,
            principal=principal,
            target=target,
            target_policy=target_policy,
            route_key=route_key,
            operation="accounting",
            helper_kind="accounting",
            filters=filters,
            cache_extra=cache_extra,
            timeout_s=timeout,
            max_output_bytes=max_output,
            cache_seconds=cache_seconds,
            project=project,
            selection=selection,
        )

    def _prepare_diagnose(
        self, context: dict[str, object], *, job_id: object
    ) -> _PreparedOperation:
        snapshot: PolicySnapshot = context["snapshot"]  # type: ignore[assignment]
        principal: str = context["principal"]  # type: ignore[assignment]
        target: str = context["target"]  # type: ignore[assignment]
        target_policy: TargetSlurmPolicy = context["target_policy"]  # type: ignore[assignment]
        _require_inspect_operation(target_policy, "diagnose")
        if job_id is None:
            raise _invalid("job_id is required")
        store = self._resolve_store()
        if store is None:
            raise _LocalUnavailable()
        record = self._load_owned_record(
            store, snapshot, principal, target, job_id
        )
        operator = _inspection_admin_allowed(snapshot, principal)
        env_filter: str | None = context.get("environment")  # type: ignore[assignment]
        return self._prepare_diagnose_record(
            snapshot,
            principal,
            target,
            record,
            operator_request=operator,
            environment_filter=env_filter,
        )

    def _prepare_diagnose_record(
        self,
        snapshot: PolicySnapshot,
        principal: str,
        target: str,
        record: JobRecord,
        *,
        operator_request: bool,
        environment_filter: str | None = None,
    ) -> _PreparedOperation:
        target_config = snapshot.config.targets.get(target)
        if target_config is None:
            raise _not_found()
        target_policy = _target_policy(snapshot, target)
        client_policy = _client_policy(snapshot, principal)
        client_config = snapshot.config.clients.get(principal)
        operator_request = operator_request or _inspection_admin_allowed(
            snapshot, principal
        )
        allowed = bool(
            (client_config is not None and client_config.may_access(target))
            or target in client_policy.access
        )
        if not allowed and not operator_request:
            raise _not_found()
        _require_inspect_operation(target_policy, "diagnose")
        v2 = _v2_slurm(snapshot, target_policy)
        scoped_aliases: tuple[str, ...] = ()
        if v2:
            visible = _v2_visible_queue_names(
                snapshot, principal, target, target_policy
            )
            scoped_aliases = _v2_scoped_aliases(
                snapshot,
                principal,
                target,
                target_policy,
                client_policy,
                environment_filter,
                base=visible,
                raise_on_empty=False,
            )
        if not _record_authorized_for_job_inspect(
            snapshot,
            target_policy,
            client_policy,
            target,
            record,
            principal=principal,
            operator_request=operator_request,
            environment_filter=environment_filter,
        ):
            raise _not_found()
        if (
            target_policy.cluster_id
            and record.cluster
            and record.cluster != target_policy.cluster_id
        ):
            raise _LocalUnavailable()
        scheduler_id = record.slurm_job_id
        if not isinstance(scheduler_id, str) or not _SCHEDULER_ID_RE.match(
            scheduler_id
        ):
            raise _LocalUnavailable()
        expected = _expectation_for_record(
            record, target_config, target_policy
        )
        if expected is None or expected.scheduler_id is None:
            raise _LocalUnavailable()
        expected_partition = expected.partition
        filters = _filters(
            managed_job_id=record.job_id,
            scheduler_id=scheduler_id,
            # diagnose runs squeue, so only a federation cluster observed on
            # the durable record is safe to forward as --clusters.
            cluster=_observed_record_cluster(record),
        )
        timeout, max_output, cache_seconds = _inspect_policy_values(
            target_policy
        )
        route_key = getattr(target_config, "login", None) or target

        def project(
            records: tuple[Mapping[str, object], ...], observed_at: str
        ) -> _ProjectionResult:
            parsed = _validate_job_records(
                records, protected_expectations=(expected,)
            )
            relevant = [
                row
                for row in parsed
                if _row_is_relevant_to_expectation(expected, row)
            ]
            if relevant:
                evidence = _verify_squeue_binding_records(
                    expected, relevant
                )
                if evidence is None:
                    raise _ProjectionError(
                        "diagnose row binding could not be verified"
                    )
                matched: Mapping[str, object] | None = None
                for row in relevant:
                    try:
                        sid, plain = _parse_slurm_job_id(row.get("scheduler_id"))
                    except _ProjectionError:
                        continue
                    if (
                        plain
                        and sid == evidence.scheduler_id
                        and _verify_squeue_binding_row(expected, row)
                        == evidence
                    ):
                        matched = row
                        break
                if matched is None:
                    raise _ProjectionError(
                        "diagnose row binding could not be verified"
                    )
                state = (
                    evidence.normalized_state or str(matched["state"])
                )
                mapping = {
                    "job_id": record.job_id,
                    "state": state,
                    "reason": matched["reason"],
                    "estimated_start": matched["estimated_start"],
                    "observed_at": observed_at,
                    "suggestion": _suggestion_for(
                        state, matched["reason"]
                    ),
                    "unavailable": False,
                    "stale": False,
                }
                if v2:
                    mapping["queue"] = record.queue
                    mapping["environment"] = _record_environment(record)
                return _ProjectionResult((mapping,))
            plain_rows = [
                row
                for row in parsed
                if _parse_slurm_job_id(row.get("scheduler_id"))[1]
            ]
            if plain_rows:
                raise _ProjectionError(
                    "diagnose row binding could not be verified"
                )
            registry_state = (
                normalize_scheduler_state(record.scheduler_state)
                or record.state.upper()
            )
            mapping = {
                "job_id": record.job_id,
                "state": registry_state,
                "reason": record.terminal_reason,
                "estimated_start": None,
                "observed_at": observed_at,
                "suggestion": (
                    "Job is not present in the active queue; review the "
                    "registry and accounting status; do not resubmit "
                    "automatically."
                ),
                "unavailable": False,
                "stale": False,
            }
            if v2:
                mapping["queue"] = record.queue
                mapping["environment"] = _record_environment(record)
            return _ProjectionResult((mapping,))

        selection = None
        if v2:
            diag_context = {
                "snapshot": snapshot,
                "principal": principal,
                "target": target,
                "target_config": target_config,
                "target_policy": target_policy,
                "client_policy": client_policy,
            }
            selection = _v2_selection(
                diag_context,
                environment_filter,
                None,
                scoped_aliases,
            )
        cache_extra: tuple[object, ...] = _record_inspect_fingerprint(
            record, expected_partition
        )
        if v2:
            cache_extra += (
                environment_filter,
                sorted(scoped_aliases),
            )
        return self._build_prepared(
            snapshot=snapshot,
            principal=principal,
            target=target,
            target_policy=target_policy,
            route_key=route_key,
            operation="diagnose",
            helper_kind="diagnose",
            filters=filters,
            cache_extra=cache_extra,
            timeout_s=timeout,
            max_output_bytes=max_output,
            cache_seconds=cache_seconds,
            project=project,
            selection=selection,
        )

    def _prepare_discover(
        self, context: dict[str, object], *, partition: object
    ) -> _PreparedOperation:
        snapshot: PolicySnapshot = context["snapshot"]  # type: ignore[assignment]
        principal: str = context["principal"]  # type: ignore[assignment]
        target: str = context["target"]  # type: ignore[assignment]
        target_config: TargetConfig = context["target_config"]  # type: ignore[assignment]
        target_policy: TargetSlurmPolicy = context["target_policy"]  # type: ignore[assignment]
        client_policy: ClientSlurmPolicy = context["client_policy"]  # type: ignore[assignment]
        route_key: str = context["route_key"]  # type: ignore[assignment]
        v2 = _v2_slurm(snapshot, target_policy)
        requested = _validate_filter_identifier(partition, field="partition")
        env_filter: str | None = context.get("environment")  # type: ignore[assignment]
        selection: dict[str, object] | None = None
        metadata: Mapping[str, Mapping[str, object]] | None = None
        queue_map: dict[str, list[str]] = {}
        if v2:
            scoped_aliases, partition_map, _allowed_parts = (
                _v2_discovery_scope(context, associations=False)
            )
            (
                physical_requested,
                allowed_set,
                queue_map,
                metadata_aliases,
            ) = _v2_partition_scope(
                context, scoped_aliases, partition_map, requested
            )
            allowed_filter: set[str] | None = allowed_set
            filters = _filters(
                partition=physical_requested,
                # Route-level discovery has no federation provenance; omit the
                # cluster filter so local configured cluster_id stays local.
                cluster=None,
            )
            selection = _v2_selection(
                context, env_filter, None, metadata_aliases
            )
            metadata = selection["queues"]  # type: ignore[assignment]
            cache_extra: tuple[object, ...] = (
                sorted(allowed_set),
                requested,
                env_filter,
                sorted(metadata_aliases),
            )
        else:
            # Discovery requires the canonical inspect policy.
            raise _denied("discovery is not permitted")
        timeout, max_output, cache_seconds = _inspect_policy_values(
            target_policy
        )

        def project(
            records: tuple[Mapping[str, object], ...], observed_at: str
        ) -> _ProjectionResult:
            node_rows = _validate_partition_records(records)
            summaries, shapes = _aggregate_partitions(
                node_rows,
                allowed_partitions=allowed_filter,
                queue_map=queue_map if v2 else {},
                queue_metadata=metadata,
            )
            return _ProjectionResult(
                tuple(summaries),
                _partitions_zero_capacity(summaries),
                shapes,
            )

        return self._build_prepared(
            snapshot=snapshot,
            principal=principal,
            target=target,
            target_policy=target_policy,
            route_key=route_key,
            operation="discover_partitions",
            helper_kind="discover_partitions",
            filters=filters,
            cache_extra=cache_extra,
            timeout_s=timeout,
            max_output_bytes=max_output,
            cache_seconds=cache_seconds,
            project=project,
            selection=selection,
        )

    def _prepare_own_associations(
        self, context: dict[str, object], *, partition: object
    ) -> _PreparedOperation:
        snapshot: PolicySnapshot = context["snapshot"]  # type: ignore[assignment]
        principal: str = context["principal"]  # type: ignore[assignment]
        target: str = context["target"]  # type: ignore[assignment]
        target_config: TargetConfig = context["target_config"]  # type: ignore[assignment]
        target_policy: TargetSlurmPolicy = context["target_policy"]  # type: ignore[assignment]
        client_policy: ClientSlurmPolicy = context["client_policy"]  # type: ignore[assignment]
        route_key: str = context["route_key"]  # type: ignore[assignment]
        v2 = _v2_slurm(snapshot, target_policy)
        requested = _validate_filter_identifier(partition, field="partition")
        env_filter: str | None = context.get("environment")  # type: ignore[assignment]
        selection: dict[str, object] | None = None
        if v2:
            scoped_aliases, partition_map, _allowed_parts = (
                _v2_discovery_scope(context, associations=True)
            )
            (
                physical_requested,
                allowed_filter_v2,
                _queue_map,
                metadata_aliases,
            ) = _v2_partition_scope(
                context, scoped_aliases, partition_map, requested
            )
            all_visible = False
            allowed_parts: frozenset[str] | None = frozenset(
                allowed_filter_v2
            )
            filters = _filters(
                partition=physical_requested,
                cluster=_route_inspect_cluster(target_config, target_policy),
            )
            selection = _v2_selection(
                context, env_filter, None, metadata_aliases
            )
            cache_extra: tuple[object, ...] = (
                requested,
                sorted(allowed_filter_v2),
                all_visible,
                env_filter,
                sorted(metadata_aliases),
            )
        else:
            # Association discovery requires the canonical inspect policy.
            raise _denied("discovery is not permitted")
        timeout, max_output, cache_seconds = _inspect_policy_values(
            target_policy
        )

        def project(
            records: tuple[Mapping[str, object], ...], observed_at: str
        ) -> _ProjectionResult:
            parsed = _validate_association_records(records)
            output: list[dict[str, object]] = []
            for row in parsed:
                row_partition = row["partition"]
                if v2:
                    if (
                        row_partition is not None
                        and row_partition not in allowed_filter_v2
                    ):
                        continue
                else:
                    if requested is not None:
                        if (
                            row_partition is not None
                            and row_partition != requested
                        ):
                            continue
                    if not all_visible and row_partition is not None:
                        if (
                            allowed_parts is None
                            or row_partition not in allowed_parts
                        ):
                            continue
                output.append(
                    {
                        "account": row["account"],
                        "partition": row["partition"],
                        "qos": row["qos"],
                        "default_qos": row["default_qos"],
                        "max_nodes": row["max_nodes"],
                        "max_nodes_unlimited": row["max_nodes_unlimited"],
                    }
                )
            output.sort(
                key=lambda item: (
                    str(item["account"]),
                    str(item["partition"] or ""),
                    str(item["qos"] or ""),
                    str(item["default_qos"] or ""),
                    -1
                    if item["max_nodes"] is None
                    else int(item["max_nodes"]),  # type: ignore[arg-type]
                    bool(item["max_nodes_unlimited"]),
                )
            )
            return _ProjectionResult(tuple(output))

        return self._build_prepared(
            snapshot=snapshot,
            principal=principal,
            target=target,
            target_policy=target_policy,
            route_key=route_key,
            operation="own_associations",
            helper_kind="own_associations",
            filters=filters,
            cache_extra=cache_extra,
            timeout_s=timeout,
            max_output_bytes=max_output,
            cache_seconds=cache_seconds,
            project=project,
            selection=selection,
        )

    # -- public API ---------------------------------------------------------

    async def inspect(
        self,
        snapshot: PolicySnapshot,
        principal: str,
        target: str,
        operation: str,
        *,
        queue: str | None = None,
        job_id: str | None = None,
        partition: str | None = None,
        environment: str | None = None,
        cursor: str | None = None,
        now: float | None = None,
    ) -> InspectionPage:
        when = self._now(now)
        if not isinstance(snapshot, PolicySnapshot):
            raise _invalid("snapshot must be a PolicySnapshot")
        self._prune_revision(snapshot.revision)
        try:
            # Preparation may read the durable job store for jobs/accounting/
            # diagnose; keep that filesystem work off the event loop.
            prepared = await asyncio.to_thread(
                self._prepare,
                snapshot,
                principal,
                target,
                operation,
                queue=queue,
                job_id=job_id,
                partition=partition,
                environment=environment,
                when=when,
            )
        except _LocalUnavailable:
            return InspectionPage(
                operation=operation,
                observed_at=None,
                stale=False,
                policy_revision=snapshot.revision,
                rows=(),
                next_cursor=None,
                unavailable=True,
                zero_capacity=False,
            )
        default_size, maximum, cursor_ttl, max_offset = (
            _pagination_settings(snapshot)
        )
        offset = 0
        expected_digest: str | None = None
        if cursor is not None:
            offset, expected_digest = self._decode_cursor(
                cursor, prepared, snapshot, when, max_offset
            )
        view = await self._execute(prepared, snapshot, when)
        if view.unavailable:
            return InspectionPage(
                operation=operation,
                observed_at=None,
                stale=False,
                policy_revision=snapshot.revision,
                rows=(),
                next_cursor=None,
                unavailable=True,
                zero_capacity=False,
                selection=prepared.selection,
                code=view.code,
            )
        if (
            expected_digest is not None
            and self._view_digest(view) != expected_digest
        ):
            raise _invalid("invalid cursor")
        page_size = min(default_size, maximum)
        end = offset + page_size
        sliced = view.rows[offset:end]
        next_cursor: str | None = None
        incomplete = False
        if end < len(view.rows):
            if end <= max_offset:
                next_cursor = self._encode_cursor(
                    prepared,
                    snapshot,
                    offset=end,
                    when=when,
                    ttl=cursor_ttl,
                    digest=self._view_digest(view),
                )
            else:
                # More rows exist but the configured cursor offset cap forbids
                # issuing another cursor.  Never report this page as complete.
                incomplete = True
        return InspectionPage(
            operation=operation,
            observed_at=view.observed_at,
            stale=view.stale,
            policy_revision=snapshot.revision,
            rows=_copy_rows(sliced),
            next_cursor=next_cursor,
            unavailable=False,
            zero_capacity=view.zero_capacity,
            selection=prepared.selection,
            code="cursor_max_offset_exceeded" if incomplete else None,
            incomplete=incomplete,
        )

    async def inventory(
        self,
        snapshot: PolicySnapshot,
        principal: str,
        target: str,
        *,
        partition: str | None = None,
        environment: str | None = None,
        now: float | None = None,
    ) -> InventorySnapshot:
        when = self._now(now)
        if not isinstance(snapshot, PolicySnapshot):
            raise _invalid("snapshot must be a PolicySnapshot")
        self._prune_revision(snapshot.revision)
        try:
            prepared = await asyncio.to_thread(
                self._prepare,
                snapshot,
                principal,
                target,
                "discover_partitions",
                queue=None,
                job_id=None,
                partition=partition,
                environment=environment,
                when=when,
            )
        except _LocalUnavailable:
            return InventorySnapshot(
                observed_at=None,
                stale=False,
                partitions=(),
                node_shapes=(),
            )
        view = await self._execute(prepared, snapshot, when)
        if view.unavailable:
            return InventorySnapshot(
                observed_at=None,
                stale=False,
                partitions=(),
                node_shapes=(),
                selection=prepared.selection,
            )
        return InventorySnapshot(
            observed_at=view.observed_at,
            stale=view.stale,
            partitions=_copy_rows(view.rows),
            node_shapes=_copy_rows(view.node_shapes),
            selection=prepared.selection,
        )

    def _unavailable_diagnosis(
        self,
        record: JobRecord,
        *,
        stale: bool = False,
        code: str | None = None,
        failure_diagnostics: Sequence[str] | None = None,
    ) -> dict[str, object]:
        payload: dict[str, object] = {
            "job_id": getattr(record, "job_id", None),
            "state": None,
            "reason": None,
            "estimated_start": None,
            "observed_at": None,
            "suggestion": (
                "Job diagnostics are unavailable; do not resubmit "
                "automatically."
            ),
            "unavailable": True,
            "stale": stale,
        }
        if code is not None:
            payload["code"] = code
        if failure_diagnostics:
            payload["failure_diagnostics"] = list(failure_diagnostics)
        return payload

    async def diagnose(
        self,
        snapshot: PolicySnapshot,
        record: JobRecord,
        *,
        now: float | None = None,
        principal: str | None = None,
        admin: bool = False,
    ) -> dict[str, object]:
        when = self._now(now)
        if not isinstance(snapshot, PolicySnapshot):
            raise _invalid("snapshot must be a PolicySnapshot")
        if not isinstance(record, JobRecord):
            raise _invalid("record must be a JobRecord")
        if principal is not None and (
            not isinstance(principal, str) or not principal
        ):
            raise _invalid("principal must be a non-empty string")
        if type(admin) is not bool:
            raise _invalid("admin must be true or false")
        self._prune_revision(snapshot.revision)
        store = self._resolve_store()
        if store is None:
            return self._unavailable_diagnosis(record)
        try:
            validate_job_id(record.job_id)
        except Exception:
            raise _not_found()
        try:
            authoritative = await asyncio.to_thread(
                store.try_load_record, record.job_id
            )
        except Exception:
            authoritative = None
        if authoritative is None:
            raise _not_found()
        if (
            authoritative.job_id != record.job_id
            or authoritative.owner_client_id != record.owner_client_id
            or authoritative.target != record.target
        ):
            raise _not_found()
        caller_principal = (
            principal
            if isinstance(principal, str) and principal
            else authoritative.owner_client_id
        )
        operator_request = bool(admin) or _inspection_admin_allowed(
            snapshot, caller_principal
        )
        if (
            not _record_has_preset_identity(authoritative)
            and getattr(authoritative, "kind", None) != "shared"
            and not operator_request
            and authoritative.owner_client_id != caller_principal
        ):
            raise _not_found()
        failure_diagnostics: list[str] = []
        if (
            operator_request
            or authoritative.owner_client_id == caller_principal
        ):
            try:
                failure_diagnostics = store.load_failure_diagnostics(
                    authoritative.job_id, record=authoritative
                )
            except Exception:
                failure_diagnostics = []
        try:
            prepared = self._prepare_diagnose_record(
                snapshot,
                caller_principal,
                authoritative.target,
                authoritative,
                operator_request=operator_request,
            )
        except _LocalUnavailable:
            return self._unavailable_diagnosis(
                authoritative,
                failure_diagnostics=failure_diagnostics,
            )
        view = await self._execute(prepared, snapshot, when)
        if view.unavailable or not view.rows:
            return self._unavailable_diagnosis(
                authoritative,
                code=view.code,
                failure_diagnostics=failure_diagnostics,
            )
        mapping = dict(_copy_rows(view.rows[:1])[0])
        mapping["stale"] = view.stale
        return mapping


# ---------------------------------------------------------------------------
# Module-level convenience entry points
# ---------------------------------------------------------------------------


async def inspect_slurm(
    snapshot: PolicySnapshot,
    principal: str,
    target: str,
    operation: str,
    *,
    queue: str | None = None,
    job_id: str | None = None,
    partition: str | None = None,
    environment: str | None = None,
    cursor: str | None = None,
    now: float | None = None,
    service: SlurmInspectionService | None = None,
) -> InspectionPage:
    """Run one inspection operation through a default or injected service."""
    svc = service if service is not None else SlurmInspectionService()
    return await svc.inspect(
        snapshot,
        principal,
        target,
        operation,
        queue=queue,
        job_id=job_id,
        partition=partition,
        environment=environment,
        cursor=cursor,
        now=now,
    )


async def diagnose_job(
    snapshot: PolicySnapshot,
    record: JobRecord,
    *,
    now: float | None = None,
    principal: str | None = None,
    admin: bool = False,
    service: SlurmInspectionService | None = None,
) -> dict[str, object]:
    """Diagnose an owned or operator-visible job through a service."""
    if type(admin) is not bool:
        raise _invalid("admin must be true or false")
    if principal is not None:
        if not isinstance(record, JobRecord):
            raise _invalid("record must be a JobRecord")
        if (
            not admin
            and not _inspection_admin_allowed(snapshot, principal)
            and not _record_has_preset_identity(record)
            and getattr(record, "kind", None) != "shared"
            and record.owner_client_id != principal
        ):
            raise _not_found()
    svc = service if service is not None else SlurmInspectionService()
    return await svc.diagnose(
        snapshot, record, now=now, principal=principal, admin=admin
    )
