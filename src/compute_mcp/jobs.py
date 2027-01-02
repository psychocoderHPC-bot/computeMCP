# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Durable job registry, quota reservation and crash-consistent recovery.

This module is the gateway-independent core for computeMCP multi-job Slurm
support.  It knows nothing about HTTP, SSH or the control stream: callers hand
it a :class:`Scheduler` implementation and a state root, and it persists every
job decision *before* the action it describes can be observed by a peer.

Design invariants
-----------------
* Each job owns ``<state_root>/jobs/<job_id>/`` and only ever writes inside it,
  using temp-file + ``fsync`` + ``os.replace`` + directory ``fsync``.  A crash
  leaves either the previous or the next complete file, never a torn one.
* A private Slurm job consumes one quota slot from the moment it is reserved
  (before ``sbatch``) until a *definitive* failure or a scheduler-confirmed
  terminal state.  An ambiguous submit, a disconnected client or a lost route
  never frees the slot.
* The deterministic job-name token (and legacy internal record identity) is
  derived from the immutable job id before ``sbatch``.  If submission
  acknowledgement is lost, the record is marked ``submission_unknown`` and is
  never resubmitted automatically; reconciliation looks the canonical job name
  up in the scheduler before a new request is accepted.
* Teardown detaches.  Only an explicit stop calls ``scancel``.
* Shared-job creation takes :meth:`JobStore.shared_lock`, an ``O_EXCL``
  lockfile keyed by target, so two gateway processes cannot both pass the
  get-or-create check and submit a second shared job.
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import fcntl
import hashlib
import inspect
import json
import math
import os
import re
import shutil
import socket
import threading
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import datetime
from pathlib import Path
from types import MappingProxyType
from typing import Any, Callable, ContextManager, Iterable, Literal, Mapping, Protocol, Sequence

from .config import RESERVED_OPERATOR_CLIENT_ID

# ---------------------------------------------------------------------------
# Job states and transitions
# ---------------------------------------------------------------------------

SUBMITTING = "submitting"
PENDING = "pending"
STARTING = "starting"
READY = "ready"
STOPPING = "stopping"
TERMINAL = "terminal"
SUBMISSION_UNKNOWN = "submission_unknown"

# Where the cluster keeps a job's state directory (``remote_state``).
# Current jobs always keep it under the target's storage root on the cluster;
# the gateway-side layout of pre-v2 records is no longer accepted.
REMOTE_STATE_TARGET = "target"

#: The only settings values allowed to carry newlines (the legacy
#: ``COMPUTEMCP_*_ARGS`` / ``COMPUTEMCP_PROVISION_ENV`` contract plus the
#: config v2 queue-local compute hook list, matching
#: :data:`compute_mcp.bundle._MANAGED_SETTINGS_MULTILINE`).
_MULTILINE_SETTINGS = frozenset(
    {
        "COMPUTEMCP_SBATCH_ARGS",
        "COMPUTEMCP_SRUN_ARGS",
        "COMPUTEMCP_PROVISION_ENV",
        "COMPUTEMCP_COMPUTE_PROVISION_ENV",
    }
)

VALID_STATES = frozenset(
    {
        SUBMITTING,
        PENDING,
        STARTING,
        READY,
        STOPPING,
        TERMINAL,
        SUBMISSION_UNKNOWN,
    }
)

#: States during which a job still owns its durable record / quota slot.
ACTIVE_STATES = frozenset(
    {SUBMITTING, PENDING, STARTING, READY, STOPPING, SUBMISSION_UNKNOWN}
)

#: Explicit legal state graph.  A terminal record is absorbing; repeating the
#: current state is an idempotent no-op rather than a transition.
ALLOWED_TRANSITIONS: dict[str, frozenset[str]] = {
    SUBMITTING: frozenset({PENDING, STOPPING, SUBMISSION_UNKNOWN, TERMINAL}),
    SUBMISSION_UNKNOWN: frozenset({PENDING, STOPPING, TERMINAL}),
    PENDING: frozenset({STARTING, STOPPING, TERMINAL}),
    STARTING: frozenset({READY, STOPPING, TERMINAL}),
    READY: frozenset({STOPPING, TERMINAL}),
    STOPPING: frozenset({TERMINAL}),
    TERMINAL: frozenset(),
}

#: Quota buckets.  ``None`` means the state does not consume a private slot.
QUOTA_CATEGORY_BY_STATE: dict[str, str | None] = {
    SUBMITTING: "reserved",
    SUBMISSION_UNKNOWN: "uncertain",
    PENDING: "pending",
    STARTING: "starting",
    READY: "ready",
    STOPPING: "cancelling",
    TERMINAL: None,
}

COUNTED_CATEGORIES = frozenset(
    {"reserved", "uncertain", "pending", "starting", "ready", "cancelling"}
)

KINDS = frozenset({"shared", "private"})

#: Native Slurm states that prove a job can no longer be running.
#: Extend only with documented, site-confirmed terminal states.
SCHEDULER_TERMINAL_STATES = frozenset(
    {
        "COMPLETED",
        "CANCELLED",
        "FAILED",
        "TIMEOUT",
        "NODE_FAIL",
        "PREEMPTED",
        "OUT_OF_MEMORY",
        "BOOT_FAIL",
        "DEADLINE",
        "REVOKED",
    }
)
SCHEDULER_PENDING_STATES = frozenset({"PENDING", "CONFIGURING"})
SCHEDULER_RUNNING_STATES = frozenset({"RUNNING", "COMPLETING"})
#: Non-terminal Slurm states that keep the durable charge but are not one of
#: the pending/running lifecycle buckets.  Unknown tokens are classified as
#: ``unknown`` and are treated exactly as conservatively.
SCHEDULER_OTHER_STATES = frozenset(
    {
        "REQUEUED",
        "REQUEUE_HOLD",
        "REQUEUE_FED",
        "SUSPENDED",
        "STOPPED",
        "RESIZING",
        "SIGNALING",
        "STAGE_OUT",
        "SPECIAL_EXIT",
        "POWER_UP_NODE",
        "RESV_DEL_HOLD",
        "CANCELLING",
    }
)

_JOB_ID_RE = re.compile(r"^job-[0-9a-f]{32}$")
_SCHEDULER_ID_RE = re.compile(r"^[0-9]{1,20}$")
_SITE_USER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.+-]{0,63}$")
#: Slurm array/step/heterogeneous id suffix after the numeric job id.
_ARRAY_OR_STEP_ID_RE = re.compile(r"^[0-9]{1,20}[_\[.].*$")
_HOST_KEY_FINGERPRINT_RE = re.compile(r"^SHA256:[A-Za-z0-9+/=_-]{8,}$")
#: Schema versions supported by this reader.  Schema 3 is the canonical
#: config-v2 queue/env record; schema 4 adds locked preset provenance, schema
#: 5 headless/workspace fields, schema 6 explicit data-mount selection/attach
#: state, and schema 7 canonical agent placement overrides.  Legacy
#: version-1/2 records are rejected instead of being migrated.
SUPPORTED_JOB_SCHEMA_VERSIONS = frozenset({3, 4, 5, 6, 7})
_PRESET_SELECTOR_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
_PRESET_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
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
#: Upper bound for how long a persisted dispatch lease without a live local
#: owner pid is considered in flight.  A local live pid with the same
#: process start ticks is authoritative regardless of wall-clock drift.
DISPATCH_LEASE_SECONDS = 300.0


def _valid_preset_selector(value: object) -> bool:
    return isinstance(value, str) and bool(_PRESET_SELECTOR_RE.match(value))


def _valid_preset_digest(value: object) -> bool:
    return isinstance(value, str) and bool(_PRESET_DIGEST_RE.match(value))


def _coerce_preset_parent_chain(value: object) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, list):
        value = tuple(value)
    if not isinstance(value, tuple) or any(
        not isinstance(item, str) for item in value
    ):
        raise JobError("preset_parent_chain must be a tuple of strings")
    if any(not _valid_preset_selector(item) for item in value):
        raise JobError("preset_parent_chain contains an invalid alias")
    return value

# ---------------------------------------------------------------------------
# Frozen rate-limit defaults and remote operation costs
# ---------------------------------------------------------------------------

RATE_WINDOW_SECONDS = 60
OPERATOR_RESERVE_PER_POOL_PER_MINUTE = 120
RATE_BUCKETS = ("submissions", "inspections", "tests")
#: A denied principal stays in the durable waiting set across window
#: boundaries long enough to be served in the following rolling window.
RATE_WAITING_TTL_MULTIPLIER = 3
#: Bound persisted waiting principals per pool/bucket (oldest expiry evicted)
#: so repeated denied requests cannot grow the rate state without bound.
RATE_WAITING_MAX_PER_BUCKET = 128
OPERATOR_PRINCIPAL = RESERVED_OPERATOR_CLIENT_ID
OPERATOR_BUCKET = RESERVED_OPERATOR_CLIENT_ID

#: Frozen remote operation cost table.
REMOTE_COSTS: Mapping[str, int] = MappingProxyType(
    {
        "partitions": 1,
        "jobs": 1,
        "accounting": 1,
        "diagnose": 1,
        "own_associations": 1,
        "nodes": 1,
        "discover_partitions": 2,
        "test_only": 1,
        "submit": 1,
        "observe": 1,
        "cancel": 1,
    }
)

RATE_BUCKET_BY_OPERATION: Mapping[str, str] = MappingProxyType(
    {
        "submit": "submissions",
        "observe": "submissions",
        "cancel": "submissions",
        "test_only": "tests",
        "partitions": "inspections",
        "jobs": "inspections",
        "accounting": "inspections",
        "diagnose": "inspections",
        "own_associations": "inspections",
        "nodes": "inspections",
        "discover_partitions": "inspections",
    }
)

#: Admission error codes (stable, machine-readable).
ADMISSION_REPLAY = "replay"
ADMISSION_RESERVED = "reserved"
ADMISSION_CONFLICT = "conflict"
ADMISSION_DENIED = "denied"
ADMISSION_RETRY = "retry"

# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class JobError(Exception):
    """Base class for job registry errors."""


class IllegalTransition(JobError):
    """A state transition that the lifecycle graph does not permit."""

    def __init__(self, current: str, requested: str) -> None:
        super().__init__(f"illegal job transition {current!r} -> {requested!r}")
        self.current = current
        self.requested = requested


class InvalidJobId(JobError):
    """A job id is malformed or would escape the state root."""

    def __init__(self, job_id: object) -> None:
        super().__init__(f"invalid job id: {job_id!r}")
        self.job_id = job_id


class JobNotFound(JobError):
    """No persisted record exists for the requested job id."""

    def __init__(self, job_id: str) -> None:
        super().__init__(f"job not found: {job_id}")
        self.job_id = job_id


class AmbiguousJobMatch(JobError):
    """A legacy numeric scheduler id matched zero or multiple records."""

    def __init__(self, slurm_job_id: object, target: str | None = None) -> None:
        scope = f" on target {target!r}" if target else ""
        super().__init__(
            f"ambiguous scheduler id {slurm_job_id!r}{scope}: refused"
        )
        self.slurm_job_id = slurm_job_id
        self.target = target


class JobStateUnavailable(JobError):
    """The durable job store cannot be read completely and safely."""

    def __init__(
        self,
        code: str = "state_corrupt",
        *,
        errors: Sequence["StoreScanError"] = (),
    ) -> None:
        super().__init__("job state is unavailable")
        self.code = code
        self.safe_message = "job state is unavailable"
        self.errors = tuple(errors)


class ManagedBindingError(JobError):
    """A managed scheduler binding could not be proven; fail closed."""

    def __init__(self, code: str, message: str | None = None) -> None:
        text = message or f"managed binding rejected: {code}"
        super().__init__(text)
        self.code = code
        self.safe_message = text


class LockTimeout(JobError):
    """A per-job or per-quota lock could not be acquired in time."""

    def __init__(self, path: object, timeout: float) -> None:
        super().__init__(f"timed out after {timeout}s waiting for lock {path}")
        self.path = str(path)
        self.timeout = timeout


class QuotaExceeded(JobError):
    """A private job would exceed the client's per-target limit."""

    def __init__(self, client_id: str, target: str, limit: int) -> None:
        super().__init__(
            f"private job quota exhausted for client {client_id!r} on target "
            f"{target!r} (limit {limit})"
        )
        self.client_id = client_id
        self.target = target
        self.limit = limit


class RequestIdConflict(JobError):
    """A request id was reused with a different effective request."""

    def __init__(self, request_id: str) -> None:
        super().__init__(f"request id {request_id!r} reused with different parameters")
        self.request_id = request_id


class _ExistingRequest(Exception):
    """Internal signal that a durable request-id replay won the race."""

    def __init__(self, record: "JobRecord") -> None:
        super().__init__(record.job_id)
        self.record = record


class SchedulerRejected(Exception):
    """Raised by a :class:`Scheduler` when submission was *definitely* refused.

    The manager treats this as a definitive failure: the record becomes
    terminal and the quota slot is released.  Any other exception from
    ``submit`` is ambiguous and keeps both the record and the slot.
    """

    def __init__(
        self,
        message: str = "scheduler_rejected",
        *,
        failure_diagnostics: Sequence[object] = (),
    ) -> None:
        super().__init__(message)
        self.failure_diagnostics = tuple(failure_diagnostics or ())


FAILURE_DIAGNOSTICS_MAX_LINES = 10
FAILURE_DIAGNOSTICS_MAX_CHARS = 240
FAILURE_DIAGNOSTIC_SECRET_MIN_CHARS = 4

_ANSI_ESCAPE_RE = re.compile(
    r"\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\)|[@-Z\\-_])"
)
_BEARER_HEADER_RE = re.compile(r"(?i)\bbearer\s+\S+")
_CORRELATION_TOKEN_RE = re.compile(r"\bcmcp-[A-Za-z0-9._:-]+")
_SESSION_TOKEN_RE = re.compile(r"\btok-[A-Za-z0-9._:-]+")
_PEM_BEGIN_RE = re.compile(r"-----BEGIN [A-Z0-9 ]+-----")
_PEM_END_RE = re.compile(r"-----END [A-Z0-9 ]+-----")
_URL_USERINFO_RE = re.compile(
    r"(?i)\b([a-z][a-z0-9+.-]*://)([^/\s@]+)@"
)
_SENSITIVE_HEADER_NAMES = (
    r"authorization|proxy-authorization|x-authorization|authentication|"
    r"x[-_]api[-_]key|api[-_]?key|x[-_]auth[-_]token|"
    r"x[-_]access[-_]token|x[-_]token|x[-_]secret|"
    r"password|passwd|secret|token|private[-_]?key|credential|"
    r"cookie|set[-_]cookie"
)
_SENSITIVE_HEADER_RE = re.compile(
    r"(?i)\b(?:" + _SENSITIVE_HEADER_NAMES + r")\s*:\s*.*$"
)
_SHELL_ASSIGNMENT_RE = re.compile(
    r"(?i)\b(?:export|declare\s+-[xX]|typeset\s+-[xX])\s+"
    r"[A-Za-z_][A-Za-z0-9_]*=(?:\"[^\"]*\"|'[^']*'|[^\s]*)"
)
_COMPUTEMCP_ENV_ASSIGNMENT_RE = re.compile(
    r"\bCOMPUTEMCP_[A-Za-z0-9_]*=(?:\"[^\"]*\"|'[^']*'|[^\s]*)"
)
_SENSITIVE_ASSIGNMENT_NAMES = (
    r"[A-Za-z0-9_-]*(?:token|secret|password|passwd|credential|"
    r"api[-_]?key|access[-_]?key|private[-_]?key|auth(?:orization)?|"
    r"authentication|bearer|cookie|session|[_-]key)"
)
_SENSITIVE_SPACED_ASSIGNMENT_RE = re.compile(
    r"(?i)\b" + _SENSITIVE_ASSIGNMENT_NAMES + r"(?:\s+=\s*|\s*=\s+).*$"
)
_SENSITIVE_ASSIGNMENT_RE = re.compile(
    r"(?i)\b" + _SENSITIVE_ASSIGNMENT_NAMES + r"\s*=\s*"
    r"(?:\"[^\"]*\"|'[^']*'|[^\s,;}]+)"
)
_QUOTED_SENSITIVE_KEY_RE = re.compile(
    r"(?i)([\"'])(?:[A-Za-z0-9_-]*(?:token|secret|password|passwd|"
    r"credential|api[-_]?key|access[-_]?key|private[-_]?key|"
    r"auth(?:orization)?|authentication|bearer|cookie|session|[_-]key)|key)"
    r"\1\s*:\s*(?:\"[^\"]*\"|'[^']*'|[^,}\s]+)"
)
_FAILURE_SECRET_KEY_RE = re.compile(
    r"(?i)(?:token|secret|password|passwd|credential|"
    r"private[-_]?key|api[_-]?key|access[_-]?key|auth(?:orization)?|"
    r"authentication|bearer|cookie|session|(?:^|[_-])key(?:$|[_-]))"
)


def record_may_have_failure_diagnostics(record: object) -> bool:
    """Only rejected terminal records can carry pre-dispatch diagnostics."""
    if getattr(record, "state", None) != TERMINAL:
        return False
    reason = getattr(record, "terminal_reason", None)
    return isinstance(reason, str) and (
        reason == "scheduler_rejected"
        or reason.startswith("scheduler_rejected:")
    )


def failure_diagnostic_secrets(record: "JobRecord | None") -> tuple[str, ...]:
    """Known secret values that must never appear in failure diagnostics.

    Values shorter than :data:`FAILURE_DIAGNOSTIC_SECRET_MIN_CHARS` (4) are
    ignored so short configuration values cannot mangle ordinary text.
    """
    if record is None:
        return ()
    secrets: list[str] = []
    for attr in ("correlation_token", "scheduler_binding"):
        value = getattr(record, attr, None)
        if (
            isinstance(value, str)
            and len(value) >= FAILURE_DIAGNOSTIC_SECRET_MIN_CHARS
        ):
            secrets.append(value)
    settings = getattr(record, "settings", None)
    if isinstance(settings, Mapping):
        for key, value in settings.items():
            if (
                isinstance(key, str)
                and isinstance(value, str)
                and len(value) >= FAILURE_DIAGNOSTIC_SECRET_MIN_CHARS
                and _FAILURE_SECRET_KEY_RE.search(key)
            ):
                secrets.append(value)
    return tuple(dict.fromkeys(secrets))


def _sanitize_failure_diagnostic_line(
    line: str, secrets: Sequence[str]
) -> str:
    # Bound before any regex so pathological helper output cannot trigger
    # backtracking over an unbounded line.
    text = line[:FAILURE_DIAGNOSTICS_MAX_CHARS]
    text = _ANSI_ESCAPE_RE.sub("", text)
    text = "".join(
        ch if ch.isprintable() else " " for ch in text
    )
    for secret in secrets:
        if secret:
            text = text.replace(secret, "[redacted]")
    text = _URL_USERINFO_RE.sub(r"\1[redacted]@", text)
    text = _SENSITIVE_HEADER_RE.sub("[redacted]", text)
    text = _QUOTED_SENSITIVE_KEY_RE.sub("[redacted]", text)
    text = _BEARER_HEADER_RE.sub("Bearer [redacted]", text)
    text = _CORRELATION_TOKEN_RE.sub("[redacted-token]", text)
    text = _SESSION_TOKEN_RE.sub("[redacted-token]", text)
    text = _SHELL_ASSIGNMENT_RE.sub("[redacted]", text)
    text = _COMPUTEMCP_ENV_ASSIGNMENT_RE.sub("[redacted]", text)
    text = _SENSITIVE_SPACED_ASSIGNMENT_RE.sub("[redacted]", text)
    text = _SENSITIVE_ASSIGNMENT_RE.sub("[redacted]", text)
    text = " ".join(text.split())
    if not text:
        return ""
    if len(text) > FAILURE_DIAGNOSTICS_MAX_CHARS:
        text = text[:FAILURE_DIAGNOSTICS_MAX_CHARS]
    return text


def sanitize_failure_diagnostics(
    values: object,
    *,
    secrets: Sequence[str] = (),
) -> list[str]:
    """Bound and sanitize operator/owner failure diagnostics.

    Keeps at most :data:`FAILURE_DIAGNOSTICS_MAX_LINES` printable lines of at
    most :data:`FAILURE_DIAGNOSTICS_MAX_CHARS` characters, removing ANSI and
    control characters and redacting bearer/session/correlation tokens,
    sensitive header/colon, quoted-key and shell assignment values, URL
    userinfo, PEM/SSH key blocks and configured secret values of at least
    :data:`FAILURE_DIAGNOSTIC_SECRET_MIN_CHARS` characters.
    """
    if isinstance(values, str):
        items: Sequence[object] = (values,)
    elif isinstance(values, (list, tuple)):
        items = values
    else:
        return []
    clean_secrets = tuple(
        sorted(
            {
                secret
                for secret in secrets
                if isinstance(secret, str)
                and len(secret) >= FAILURE_DIAGNOSTIC_SECRET_MIN_CHARS
            },
            key=len,
            reverse=True,
        )
    )
    result: list[str] = []
    in_key_block = False
    for value in items:
        if not isinstance(value, str):
            continue
        bounded = value[:FAILURE_DIAGNOSTICS_MAX_CHARS]
        if in_key_block:
            if _PEM_END_RE.search(bounded):
                in_key_block = False
            continue
        if _PEM_BEGIN_RE.search(bounded):
            result.append("[redacted-key-block]")
            if not _PEM_END_RE.search(bounded):
                in_key_block = True
            if len(result) >= FAILURE_DIAGNOSTICS_MAX_LINES:
                break
            continue
        line = _sanitize_failure_diagnostic_line(value, clean_secrets)
        if not line:
            continue
        result.append(line)
        if len(result) >= FAILURE_DIAGNOSTICS_MAX_LINES:
            break
    return result


class SchedulerUncertain(Exception):
    """Raised by a :class:`Scheduler` when an accepted outcome is ambiguous.

    Unlike :class:`SchedulerRejected`, this never releases the durable charge.
    The manager records an uncertain submission with the supplied stable code so
    reconciliation can resolve it safely (for example a cluster mismatch
    reported without a usable scheduler binding).
    """

    def __init__(self, code: str = "submit_uncertain", reason: str | None = None) -> None:
        super().__init__(reason or code)
        self.code = code
        self.reason = reason or code


class SubmissionRejected(JobError):
    """The scheduler definitively refused the submission."""

    def __init__(self, record: "JobRecord", cause: BaseException) -> None:
        super().__init__(f"submission rejected for {record.job_id}: {cause}")
        self.record = record
        self.cause = cause


class SubmissionUncertain(JobError):
    """Submission acknowledgement was lost; the record must be reconciled.

    The job is persisted as ``submission_unknown`` and is never resubmitted
    automatically.
    """

    def __init__(self, record: "JobRecord", cause: BaseException) -> None:
        super().__init__(f"submission outcome unknown for {record.job_id}: {cause}")
        self.record = record
        self.cause = cause


class AdmissionDenied(JobError):
    """Managed admission was denied or rate-limited before any remote effect.

    ``code`` is a stable machine-readable code and ``retry_after`` is set only
    for rate-limit denials.
    """

    def __init__(
        self,
        code: str,
        message: str | None = None,
        *,
        retry_after: int | None = None,
    ) -> None:
        super().__init__(message or f"admission denied: {code}")
        self.code = code
        self.retry_after = retry_after
        self.safe_message = message or f"admission denied: {code}"


# ---------------------------------------------------------------------------
# Identifiers and helpers
# ---------------------------------------------------------------------------


def new_job_id() -> str:
    """Return a new opaque, path-safe job id."""
    return "job-" + uuid.uuid4().hex


JOB_NAME_PREFIX = "computemcp-"
_JOB_NAME_TOKEN_DOMAIN = b"computemcp-job-name-v1:"
_JOB_NAME_TOKEN_RE = re.compile(r"^[0-9a-f]{20}$")
_CANONICAL_MANAGED_JOB_NAME_RE = re.compile(r"^computemcp-[0-9a-f]{20}$")


def job_name_token(job_id: str) -> str:
    """Return the deterministic non-secret token embedded in the Slurm JobName."""
    if not isinstance(job_id, str) or not job_id:
        raise JobError("job id must be a non-empty string")
    return hashlib.sha256(
        _JOB_NAME_TOKEN_DOMAIN + job_id.encode("utf-8")
    ).hexdigest()[:20]


def managed_job_name(job_id: str) -> str:
    """Return the canonical ``computemcp-<20hex>`` Slurm job name."""
    return JOB_NAME_PREFIX + job_name_token(job_id)


def _now() -> float:
    return time.time()


def _iso(timestamp: float | None) -> str | None:
    if timestamp is None:
        return None
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(timestamp))


@dataclass(frozen=True)
class SchedulerObservation:
    """Backward-compatible scheduler query result with explicit status.

    A plain string (or ``None``) returned by a legacy :class:`Scheduler` is
    still accepted; implementations may return this record instead to
    distinguish an unavailable/inconclusive observation from a real terminal
    state without ever guessing.
    """

    state: str | None = None
    status: str = "ok"
    code: str = ""


def normalize_scheduler_state(state: object) -> str | None:
    """Return the canonical leading Slurm state token.

    Handles the documented ``CANCELLED by <uid>`` / ``CANCELLED+`` / ``CANCELED``
    variants and ignores trailing parenthetical text.  Unknown text returns its
    leading upper-case token; callers classify it conservatively.
    """
    if state is None:
        return None
    if isinstance(state, SchedulerObservation):
        if state.status != "ok":
            return None
        state = state.state
        if state is None:
            return None
    text = str(state).strip().upper()
    if not text:
        return None
    paren = text.find("(")
    if paren != -1:
        text = text[:paren].strip()
    if not text:
        return None
    token = text.split()[0].rstrip("+")
    if token == "CANCELED":
        token = "CANCELLED"
    return token or None


def scheduler_state_is_terminal(state: object) -> bool:
    """Whether *state* is a definitive terminal Slurm state."""
    normalized = normalize_scheduler_state(state)
    return normalized in SCHEDULER_TERMINAL_STATES


def scheduler_state_class(
    state: object,
) -> Literal["terminal", "pending", "running", "other", "unknown"]:
    """Classify a scheduler state for lifecycle, inspection and accounting."""
    normalized = normalize_scheduler_state(state)
    if normalized is None:
        return "unknown"
    if normalized in SCHEDULER_TERMINAL_STATES:
        return "terminal"
    if normalized in SCHEDULER_PENDING_STATES:
        return "pending"
    if normalized in SCHEDULER_RUNNING_STATES:
        return "running"
    if normalized in SCHEDULER_OTHER_STATES:
        return "other"
    return "unknown"


def normalize_scheduler_observation(value: object) -> SchedulerObservation:
    """Coerce a legacy string/None or :class:`SchedulerObservation` result."""
    if isinstance(value, SchedulerObservation):
        status = value.status if isinstance(value.status, str) and value.status else "ok"
        code = value.code if isinstance(value.code, str) else ""
        state = value.state
        if state is not None and not isinstance(state, str):
            state = str(state)
        return SchedulerObservation(state=state, status=status, code=code)
    if isinstance(value, Mapping):
        raw_state = value.get("state")
        raw_status = value.get("status", "ok")
        raw_code = value.get("code", "")
        return SchedulerObservation(
            state=(
                raw_state
                if raw_state is None or isinstance(raw_state, str)
                else str(raw_state)
            ),
            status=(
                raw_status
                if isinstance(raw_status, str) and raw_status
                else "ok"
            ),
            code=raw_code if isinstance(raw_code, str) else "",
        )
    if value is None:
        return SchedulerObservation(
            state=None, status="unavailable", code="no_observation"
        )
    state = value if isinstance(value, str) else str(value)
    if not state.strip():
        return SchedulerObservation(
            state=None, status="unavailable", code="empty_observation"
        )
    return SchedulerObservation(state=state, status="ok", code="")


def scheduler_observation_state(observation: SchedulerObservation) -> str | None:
    """Return the canonical state only for an affirmative ``ok`` observation."""
    if observation.status != "ok":
        return None
    return normalize_scheduler_state(observation.state)


def validate_job_id(job_id: object) -> str:
    """Validate a job id and reject anything that could traverse paths.

    The canonical form is ``job-<32 lowercase hex>``; dot segments, separators
    and NUL bytes can therefore never reach the filesystem.
    """
    if not isinstance(job_id, str) or not _JOB_ID_RE.match(job_id):
        raise InvalidJobId(job_id)
    if job_id in (".", "..") or "/" in job_id or "\\" in job_id or "\x00" in job_id:
        raise InvalidJobId(job_id)
    return job_id


def transition(
    record: "JobRecord",
    new_state: str,
    *,
    reason: str | None = None,
    scheduler_state: str | None = None,
    now: float | None = None,
) -> "JobRecord":
    """Apply a state transition to ``record`` after checking the legal graph."""
    if new_state not in VALID_STATES:
        raise IllegalTransition(record.state, new_state)
    whenever = _now() if now is None else now

    if record.state == new_state:
        # Idempotent repeat; refresh only the observation fields.
        if scheduler_state is not None:
            record.scheduler_state = scheduler_state
        if new_state == TERMINAL and reason is not None:
            record.terminal_reason = reason
        record.updated_at = whenever
        return record

    allowed = ALLOWED_TRANSITIONS.get(record.state, frozenset())
    if new_state not in allowed:
        raise IllegalTransition(record.state, new_state)

    record.state = new_state
    record.updated_at = whenever
    if scheduler_state is not None:
        record.scheduler_state = scheduler_state
    if new_state == PENDING and record.submitted_at is None:
        record.submitted_at = whenever
    if new_state == READY:
        record.ready_at = whenever
    if new_state == TERMINAL:
        record.terminal_at = whenever
        if reason is not None:
            record.terminal_reason = reason
    return record


# ---------------------------------------------------------------------------
# Job record
# ---------------------------------------------------------------------------


def _plain_json_value(value: Any, *, what: str) -> Any:
    """Convert a mapping/proxy value into plain JSON-compatible containers."""
    if isinstance(value, Mapping):
        result: dict[str, Any] = {}
        for key, item in value.items():
            if not isinstance(key, str) or not key:
                raise JobError(f"{what} keys must be non-empty strings")
            result[key] = _plain_json_value(item, what=what)
        return result
    if isinstance(value, (list, tuple)):
        return [_plain_json_value(item, what=what) for item in value]
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    raise JobError(f"{what} contains an unsupported value")


def _resources_to_payload(resources: Any) -> dict[str, int] | None:
    if resources is None:
        return None
    return {
        "nodes": int(resources.nodes),
        "gpus": int(resources.gpus),
        "cpus": int(resources.cpus),
        "memory_mib": int(resources.memory_mib),
    }


def _parse_run_command_payload(raw: object) -> tuple[str, ...]:
    if raw is None:
        return ()
    if not isinstance(raw, (list, tuple)):
        raise JobError("run_command must be an argv list")
    result: list[str] = []
    for item in raw:
        if not isinstance(item, str) or not item:
            raise JobError("run_command entries must be non-empty strings")
        result.append(item)
    return tuple(result)


def _parse_run_env_payload(raw: object) -> tuple[tuple[str, str], ...]:
    if raw is None:
        return ()
    if not isinstance(raw, (list, tuple)):
        raise JobError("run_env must be a list of key/value pairs")
    result: list[tuple[str, str]] = []
    for item in raw:
        if (
            not isinstance(item, (list, tuple))
            or len(item) != 2
            or not isinstance(item[0], str)
            or not item[0]
            or not isinstance(item[1], str)
        ):
            raise JobError("run_env entries must be string pairs")
        result.append((item[0], item[1]))
    return tuple(result)


def _resources_from_payload(raw: Any) -> Any:
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise JobError("resources must be a mapping")
    allowed = {"nodes", "gpus", "cpus", "memory_mib"}
    unknown = set(raw) - allowed
    if unknown:
        raise JobError(f"unknown resource fields: {', '.join(sorted(unknown))}")
    values: dict[str, int] = {}
    for name in sorted(allowed):
        value = raw.get(name)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise JobError(f"invalid resource value for {name!r}")
        values[name] = value
    from .slurm_policy import ResourceVector

    return ResourceVector(
        nodes=values["nodes"],
        gpus=values["gpus"],
        cpus=values["cpus"],
        memory_mib=values["memory_mib"],
    )


def _normalize_handle_selection(
    value: object, *, what: str = "data_handles", require_sorted: bool = True
) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, list):
        value = tuple(value)
    if not isinstance(value, tuple) or any(
        not isinstance(item, str) or not item for item in value
    ):
        raise JobError(f"{what} must be a tuple of strings")
    if not value:
        return ()
    try:
        from .schemas.data import normalize_handles
    except ImportError as exc:  # pragma: no cover
        raise JobError("data_handles validation is unavailable") from exc
    try:
        normalized = normalize_handles(list(value))
    except (ValueError, TypeError) as exc:
        raise JobError("invalid data_handles") from exc
    if require_sorted and normalized != value:
        raise JobError("data_handles must be sorted, unique valid handles")
    return normalized


def _normalize_data_mount_records(
    value: object, handles: tuple[str, ...]
) -> tuple[dict[str, Any], ...]:
    if value is None:
        return ()
    if not isinstance(value, (list, tuple)):
        raise JobError("data_mounts must be a tuple of mount objects")
    mounts: list[dict[str, Any]] = []
    for item in value:
        if not isinstance(item, Mapping):
            raise JobError("data_mounts entries must be objects")
        if set(item.keys()) != _DATA_MOUNT_KEYS:
            raise JobError("data_mounts entries have unexpected fields")
        cleaned = _plain_json_value(dict(item), what="data_mounts")
        if not isinstance(cleaned, dict):
            raise JobError("data_mounts entries must be objects")
        handle = cleaned.get("handle")
        grant_id = cleaned.get("grant_id")
        native_path = cleaned.get("native_path")
        mount_path = cleaned.get("mount_path")
        access = cleaned.get("access")
        resource_revision = cleaned.get("resource_revision")
        grant_revision = cleaned.get("grant_revision")
        if not isinstance(handle, str) or not handle:
            raise JobError("data_mounts handle is invalid")
        if not isinstance(grant_id, str) or not _DATA_GRANT_ID_RE.match(grant_id):
            raise JobError("data_mounts grant_id is invalid")
        for path_value in (native_path, mount_path):
            if (
                not isinstance(path_value, str)
                or not path_value.startswith("/")
                or ".." in path_value.split("/")
                or any(
                    ord(ch) < 0x20 or ord(ch) == 0x7F for ch in path_value
                )
            ):
                raise JobError("data_mounts path is invalid")
        if access not in ("ro", "rw"):
            raise JobError("data_mounts access is invalid")
        for revision in (resource_revision, grant_revision):
            if (
                isinstance(revision, bool)
                or not isinstance(revision, int)
                or revision < 1
            ):
                raise JobError("data_mounts revision is invalid")
        mounts.append(cleaned)
    if mounts:
        mount_handles = tuple(str(item["handle"]) for item in mounts)
        if mount_handles != handles:
            raise JobError("data_mounts must match data_handles")
    return tuple(mounts)


def _normalize_name_tuple(value: object, *, what: str) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, list):
        value = tuple(value)
    if not isinstance(value, tuple) or any(
        not isinstance(item, str) or not item for item in value
    ):
        raise JobError(f"{what} must be a tuple of non-empty strings")
    return tuple(sorted(set(value)))


def _normalize_data_audience_grants(
    value: object, handles: tuple[str, ...]
) -> tuple[dict[str, Any], ...]:
    if value is None:
        return ()
    if not isinstance(value, (list, tuple)):
        raise JobError("data_audience_grants must be a tuple of objects")
    entries: list[dict[str, Any]] = []
    for item in value:
        if not isinstance(item, Mapping):
            raise JobError("data_audience_grants entries must be objects")
        if set(item.keys()) != _DATA_AUDIENCE_GRANT_KEYS:
            raise JobError("data_audience_grants entries have unexpected fields")
        cleaned = _plain_json_value(dict(item), what="data_audience_grants")
        if not isinstance(cleaned, dict):
            raise JobError("data_audience_grants entries must be objects")
        handle = cleaned.get("handle")
        client = cleaned.get("client")
        grant_id = cleaned.get("grant_id")
        access = cleaned.get("access")
        grant_revision = cleaned.get("grant_revision")
        resource_revision = cleaned.get("resource_revision")
        if not isinstance(handle, str) or not handle:
            raise JobError("data_audience_grants handle is invalid")
        if not isinstance(client, str) or not client:
            raise JobError("data_audience_grants client is invalid")
        if not isinstance(grant_id, str) or not _DATA_GRANT_ID_RE.match(grant_id):
            raise JobError("data_audience_grants grant_id is invalid")
        if access not in ("ro", "rw"):
            raise JobError("data_audience_grants access is invalid")
        for revision in (grant_revision, resource_revision):
            if (
                isinstance(revision, bool)
                or not isinstance(revision, int)
                or revision < 1
            ):
                raise JobError("data_audience_grants revision is invalid")
        entries.append(cleaned)
    entries.sort(key=lambda entry: (str(entry["handle"]), str(entry["client"])))
    keys = [(entry["handle"], entry["client"]) for entry in entries]
    if len(set(keys)) != len(keys):
        raise JobError("data_audience_grants must be unique by handle/client")
    for entry in entries:
        if entry["handle"] not in handles:
            raise JobError("data_audience_grants handle must be selected")
    return tuple(entries)


def _normalize_job_data_fields(
    *,
    schema_version: int,
    data_handles: object,
    data_mounts: object,
    data_audience: object,
    data_plan_digest: object,
    data_attached_clients: object,
    data_activated_at: object,
    data_audience_grants: object = None,
) -> dict[str, Any]:
    handles = _normalize_handle_selection(data_handles)
    mounts = _normalize_data_mount_records(data_mounts, handles)
    audience = _normalize_name_tuple(data_audience, what="data_audience")
    attached = _normalize_name_tuple(
        data_attached_clients, what="data_attached_clients"
    )
    audience_grants = _normalize_data_audience_grants(
        data_audience_grants, handles
    )
    if data_plan_digest is not None:
        if not isinstance(data_plan_digest, str) or not _DATA_PLAN_DIGEST_RE.match(
            data_plan_digest
        ):
            raise JobError("data_plan_digest is invalid")
    if data_activated_at is not None:
        if isinstance(data_activated_at, bool) or not isinstance(
            data_activated_at, (int, float)
        ):
            raise JobError("data_activated_at must be a timestamp or null")
    if schema_version not in (6, 7) and (
        handles
        or mounts
        or audience
        or audience_grants
        or data_plan_digest is not None
        or attached
        or data_activated_at is not None
    ):
        raise JobError("data selection fields require schema_version 6")
    return {
        "data_handles": handles,
        "data_mounts": mounts,
        "data_audience": audience,
        "data_audience_grants": audience_grants,
        "data_plan_digest": data_plan_digest,
        "data_attached_clients": attached,
        "data_activated_at": data_activated_at,
    }


def _field_from(value: object, name: str, default: object = None) -> object:
    if isinstance(value, Mapping):
        return value.get(name, default)
    return getattr(value, name, default)


def _plan_data_selection(plan: Any) -> dict[str, Any]:
    """Extract and normalize the frozen data selection from an EffectivePlan."""
    raw_handles = getattr(plan, "data_handles", ()) or ()
    handles = _normalize_handle_selection(raw_handles)
    if not handles:
        return {
            "data_handles": (),
            "data_mounts": (),
            "data_audience": (),
            "data_audience_grants": (),
            "data_plan_digest": None,
        }
    raw_mounts = getattr(plan, "data_mounts", ()) or ()
    mounts: list[dict[str, Any]] = []
    for spec in raw_mounts:
        entry = {
            key: _field_from(spec, key)
            for key in (
                "handle",
                "grant_id",
                "native_path",
                "mount_path",
                "access",
                "resource_revision",
                "grant_revision",
            )
        }
        mounts.append(entry)
    audience = getattr(plan, "data_audience", ()) or ()
    digest = getattr(plan, "data_plan_digest", None)
    normalized = _normalize_job_data_fields(
        schema_version=6,
        data_handles=handles,
        data_mounts=tuple(mounts),
        data_audience=audience,
        data_plan_digest=digest,
        data_attached_clients=(),
        data_activated_at=None,
        data_audience_grants=getattr(plan, "data_audience_grants", ()),
    )
    return normalized


def _data_selection_matches(
    record: "JobRecord",
    handles: tuple[str, ...],
    plan_digest: str | None,
    audience_grants: tuple[dict[str, Any], ...] = (),
) -> bool:
    record_handles = tuple(getattr(record, "data_handles", ()) or ())
    record_mounts = tuple(getattr(record, "data_mounts", ()) or ())
    record_digest = getattr(record, "data_plan_digest", None)
    if not handles:
        return record_handles == () and not record_mounts
    if record_handles != handles:
        return False
    if record_digest != plan_digest:
        return False
    if audience_grants:
        record_evidence = tuple(
            dict(item) for item in getattr(record, "data_audience_grants", ()) or ()
        )
        if record_evidence != tuple(dict(item) for item in audience_grants):
            return False
    if record_mounts:
        mount_handles = tuple(
            str(item.get("handle")) if isinstance(item, Mapping) else ""
            for item in record_mounts
        )
        if mount_handles != handles:
            return False
    return True


def shared_data_selection_matches(
    record: "JobRecord",
    handles: object,
    plan_digest: str | None,
) -> bool:
    """Whether *record* carries exactly the requested normalized data selection.

    Old records without data fields match only an empty selection.  Raw
    handle order is irrelevant because validation normalizes to sorted order;
    invalid selections never match.
    """
    try:
        normalized = _normalize_handle_selection(handles, require_sorted=False)
    except JobError:
        return False
    return _data_selection_matches(record, normalized, plan_digest)


def shared_client_attached(record: "JobRecord", client: object) -> bool:
    """Whether *client* has an explicit attach/selection ledger entry."""
    if not isinstance(client, str) or not client:
        return False
    return client in tuple(getattr(record, "data_attached_clients", ()) or ())


def record_shared_attach(record: "JobRecord", client: str) -> "JobRecord":
    """Record an explicit shared-job selection/attach for one client.

    The ledger is sorted and unique; an old record is upgraded to schema 6
    when a ledger entry is added so the write stays readable by this gateway.
    """
    if not isinstance(client, str) or not client:
        raise JobError("shared attach client must be a non-empty string")
    existing = tuple(getattr(record, "data_attached_clients", ()) or ())
    if client in existing:
        return record
    updated = tuple(sorted(set(existing) | {client}))
    schema_version = max(int(record.schema_version), 6)
    return replace(
        record,
        schema_version=schema_version,
        data_attached_clients=updated,
    )


def data_plan_from_record(record: "JobRecord") -> Any:
    """Reconstruct and validate the frozen DataMountPlan from a job record."""
    handles = tuple(getattr(record, "data_handles", ()) or ())
    if not handles:
        return None
    try:
        from .schemas.data import (
            AudienceGrantEvidence,
            DataMountPlan,
            DataMountSpec,
            compute_digest,
        )
    except ImportError as exc:  # pragma: no cover
        raise JobError("data plan validation is unavailable") from exc
    mounts = []
    for item in getattr(record, "data_mounts", ()) or ():
        try:
            mounts.append(
                DataMountSpec(
                    handle=item["handle"],
                    grant_id=item["grant_id"],
                    native_path=item["native_path"],
                    mount_path=item["mount_path"],
                    access=item["access"],
                    resource_revision=item["resource_revision"],
                    grant_revision=item["grant_revision"],
                    availability="unchecked",
                )
            )
        except Exception as exc:  # noqa: BLE001 - corrupt frozen mount
            raise JobError("frozen data mount is invalid") from exc
    audience = tuple(getattr(record, "data_audience", ()) or ())
    shared = str(getattr(record, "kind", "")) == "shared"
    digest = compute_digest(
        handles=handles,
        mounts=tuple(mounts),
        shared=shared,
        audience=audience,
    )
    stored_digest = getattr(record, "data_plan_digest", None)
    if stored_digest != digest:
        raise JobError("frozen data plan digest mismatch")
    evidence = []
    for item in getattr(record, "data_audience_grants", ()) or ():
        try:
            evidence.append(AudienceGrantEvidence(**dict(item)))
        except Exception as exc:  # noqa: BLE001 - corrupt frozen evidence
            raise JobError("frozen data audience evidence is invalid") from exc
    return DataMountPlan(
        handles=handles,
        mounts=tuple(mounts),
        shared=shared,
        audience=audience,
        digest=digest,
        audience_grants=tuple(evidence),
    )


@dataclass
class JobRecord:
    """Durable description of one computeMCP job (schema v3/v4/v5/v6/v7).

    The dataclass is deliberately plain: :meth:`to_dict` / :meth:`from_dict`
    are the on-disk contract.  Only the current schema versions load: schema 3
    carries the config-v2 queue/environment identity, schema 4 adds locked
    preset provenance, schema 5 adds headless/workspace fields, schema 6
    adds frozen explicit data-mount selection and shared attach state, and
    schema 7 adds canonical agent placement overrides.  Legacy schema-1/2
    snapshots are rejected.
    """

    job_id: str
    request_id: str
    owner_client_id: str
    target: str
    kind: str
    parameters: dict[str, Any] = field(default_factory=dict)
    state: str = SUBMITTING
    slurm_job_id: str | None = None
    cluster: str | None = None
    scheduler_state: str | None = None
    root_mode: str | None = None
    base_digest: str | None = None
    home: str | None = None
    node: str | None = None
    container_endpoint: str | None = None
    relay_endpoint: str | None = None
    relay_host: str | None = None
    relay_port: int | None = None
    relay_pid: int | None = None
    generation: int = 0
    terminal_reason: str | None = None
    correlation_token: str | None = None
    remote_state: str = REMOTE_STATE_TARGET
    created_at: float = field(default_factory=_now)
    updated_at: float = field(default_factory=_now)
    submitted_at: float | None = None
    ready_at: float | None = None
    terminal_at: float | None = None
    # -- additive schema v2 fields -----------------------------------------
    schema_version: int = 3
    pool_id: str | None = None
    partition: str | None = None
    queue: str | None = None
    resources: Any = None  # ResourceVector | None (imported lazily)
    walltime_minutes: int = 0
    intent_digest: str | None = None
    plan_digest: str | None = None
    policy_revision: str | None = None
    scheduler_binding: str | None = None
    charged: bool = True
    uncertainty_code: str | None = None
    owner_bucket: str | None = None
    shared: bool = False
    # -- additive operator release provenance fields ------------------------
    operator_released: bool | None = None
    operator: str | None = None
    release_reason: str | None = None
    scheduler_evidence: str | None = None
    confirmed_absent: bool | None = None
    # -- additive frozen managed binding/settings fields -------------------
    settings: dict[str, str] = field(default_factory=dict)
    settings_path: str | None = None
    rendered_sbatch_argv: tuple[str, ...] = ()
    rendered_srun_argv: tuple[str, ...] = ()
    rendered_sbatch_script_digest: str | None = None
    rendered_renderer_revision: str | None = None
    # Additive schema v7 canonical agent placement overrides applied to the
    # effective sbatch stage (constraint/exclude/nodelist); empty for plans
    # without them.
    placement_overrides: dict[str, str] = field(default_factory=dict)
    # -- additive schema v3 queue-local environment fields ------------------
    environment: str | None = None
    deployment_id: str | None = None
    deployment_identity: dict[str, Any] = field(default_factory=dict)
    recipe_build_revision: str | None = None
    requested_selectors: dict[str, Any] = field(default_factory=dict)
    # -- additive schema v4 preset provenance fields -------------------------
    selector: str | None = None
    preset_alias: str | None = None
    preset_binding_digest: str | None = None
    preset_lock_digest: str | None = None
    preset_parent_chain: tuple[str, ...] = ()
    # -- additive schema v5 headless/workspace fields ------------------------
    run_mode: str | None = None
    run_command: tuple[str, ...] = ()
    run_env: tuple[tuple[str, str], ...] = ()
    run_cwd: str | None = None
    workspace_scope: str | None = None
    workspace_mode: str | None = None
    workspace_dir: str | None = None
    # -- additive schema v6 data-mount selection/ledger fields --------------
    data_handles: tuple[str, ...] = ()
    data_mounts: tuple[dict[str, Any], ...] = ()
    data_audience: tuple[str, ...] = ()
    data_audience_grants: tuple[dict[str, Any], ...] = ()
    data_plan_digest: str | None = None
    data_attached_clients: tuple[str, ...] = ()
    data_activated_at: float | None = None
    # -- additive scheduler conflict tracking fields ------------------------
    conflicting_slurm_job_ids: tuple[str, ...] = ()
    resolved_slurm_job_ids: tuple[str, ...] = ()
    # -- additive compatibility fields (schema 1/2/3/4) ---------------------
    revision: int = 0
    scheduler_status: str | None = None
    scheduler_code: str | None = None
    auth_verified: bool = False
    auth_verified_at: float | None = None
    scheduler_running_at: float | None = None
    deployment_binding_digest: str | None = None
    host_key_adopted_fingerprint: str | None = None
    host_key_adopted_at: float | None = None
    # Additive per-job prepared-sandbox reader flag.  Persisted so the
    # admission guard can distinguish a reader from a writer using the
    # durable record alone; the default preserves existing records.
    prepared_sandbox: bool = False

    def __post_init__(self) -> None:
        validate_job_id(self.job_id)
        if self.kind not in KINDS:
            raise JobError(f"invalid job kind: {self.kind!r}")
        if self.state not in VALID_STATES:
            raise JobError(f"invalid job state: {self.state!r}")
        if not isinstance(self.request_id, str) or not self.request_id:
            raise JobError("request_id must be a non-empty string")
        if not isinstance(self.owner_client_id, str) or not self.owner_client_id:
            raise JobError("owner_client_id must be a non-empty string")
        if not isinstance(self.target, str) or not self.target:
            raise JobError("target must be a non-empty string")
        if not isinstance(self.parameters, dict):
            raise JobError("parameters must be a dict")
        if self.correlation_token is None:
            self.correlation_token = job_name_token(self.job_id)
        if not isinstance(self.correlation_token, str) or not self.correlation_token:
            raise JobError("correlation_token must be a non-empty string")
        if self.remote_state != REMOTE_STATE_TARGET:
            raise JobError(f"invalid remote_state: {self.remote_state!r}")
        if (
            isinstance(self.schema_version, bool)
            or not isinstance(self.schema_version, int)
            or self.schema_version not in SUPPORTED_JOB_SCHEMA_VERSIONS
        ):
            raise JobError(f"invalid schema_version: {self.schema_version!r}")
        self.preset_parent_chain = _coerce_preset_parent_chain(
            self.preset_parent_chain
        )
        for attr in ("conflicting_slurm_job_ids", "resolved_slurm_job_ids"):
            value = getattr(self, attr)
            if value is None:
                value = ()
            if isinstance(value, list):
                value = tuple(value)
            if not isinstance(value, tuple):
                raise JobError(f"{attr} must be a tuple of scheduler ids")
            cleaned_ids: list[str] = []
            for item in value:
                if not isinstance(item, str) or not _valid_slurm_id(item):
                    raise JobError(
                        f"{attr} entries must be numeric scheduler ids"
                    )
                normalized = item.strip()
                if normalized not in cleaned_ids:
                    cleaned_ids.append(normalized)
            setattr(self, attr, tuple(cleaned_ids))
        preset_present = bool(
            self.selector is not None
            or self.preset_alias is not None
            or self.preset_binding_digest is not None
            or self.preset_lock_digest is not None
            or self.preset_parent_chain
        )
        if self.schema_version == 3 and preset_present:
            raise JobError(
                "preset provenance fields require schema_version 4"
            )
        if self.schema_version == 4 or (
            self.schema_version in (5, 6, 7) and preset_present
        ):
            if self.kind != "private":
                raise JobError("preset records must be private jobs")
            if not _valid_preset_selector(self.selector):
                raise JobError(
                    "schema 4 selector must be a safe non-empty name"
                )
            if not _valid_preset_selector(self.preset_alias):
                raise JobError(
                    "schema 4 preset_alias must be a safe non-empty name"
                )
            if self.selector != self.preset_alias:
                raise JobError("schema 4 selector must equal preset_alias")
            if not _valid_preset_digest(self.preset_binding_digest):
                raise JobError(
                    "schema 4 preset_binding_digest must be a sha256 digest"
                )
            if not _valid_preset_digest(self.preset_lock_digest):
                raise JobError(
                    "schema 4 preset_lock_digest must be a sha256 digest"
                )
            if not self.preset_parent_chain:
                raise JobError("schema 4 preset_parent_chain must not be empty")
            if self.preset_parent_chain[-1] != self.preset_alias:
                raise JobError(
                    "schema 4 preset_parent_chain must end with preset_alias"
                )
            if len(set(self.preset_parent_chain)) != len(
                self.preset_parent_chain
            ):
                raise JobError(
                    "schema 4 preset_parent_chain must not repeat aliases"
                )
            if self.parameters:
                raise JobError(
                    "schema 4 preset records must not carry raw parameters"
                )
            if not isinstance(self.environment, str) or not self.environment:
                raise JobError(
                    "schema 4 preset record requires a managed environment"
                )
            if not isinstance(self.deployment_id, str) or not self.deployment_id:
                raise JobError(
                    "schema 4 preset record requires a deployment_id"
                )
            if (
                not isinstance(self.deployment_identity, Mapping)
                or not self.deployment_identity
            ):
                raise JobError(
                    "schema 4 preset record requires a deployment_identity"
                )
            if (
                not isinstance(self.recipe_build_revision, str)
                or not self.recipe_build_revision
            ):
                raise JobError(
                    "schema 4 preset record requires recipe_build_revision"
                )
        # Validate additive schema-5 execution/workspace fields.  Older schema
        # records default to the interactive behavior.
        if self.run_mode == "interactive":
            self.run_mode = None
        if self.run_mode not in (None, "headless"):
            raise JobError("invalid run_mode")
        raw_command = self.run_command
        if isinstance(raw_command, list):
            raw_command = tuple(raw_command)
        if not isinstance(raw_command, tuple) or any(
            not isinstance(item, str)
            or not item
            or "\x00" in item
            or "\r" in item
            for item in raw_command
        ):
            raise JobError("run_command must be a tuple of non-empty safe strings")
        self.run_command = raw_command
        raw_env = self.run_env
        if isinstance(raw_env, Mapping):
            raw_env = tuple(sorted(raw_env.items()))
        if isinstance(raw_env, list):
            raw_env = tuple(
                tuple(item) if isinstance(item, list) else item
                for item in raw_env
            )
        if not isinstance(raw_env, tuple):
            raise JobError("run_env must be a tuple of key/value pairs")
        env_clean: list[tuple[str, str]] = []
        for item in raw_env:
            if (
                not isinstance(item, (tuple, list))
                or len(item) != 2
                or not isinstance(item[0], str)
                or not item[0]
                or not isinstance(item[1], str)
                or "\x00" in item[0]
                or "\r" in item[0]
                or "\x00" in item[1]
                or "\r" in item[1]
            ):
                raise JobError("run_env entries must be safe string pairs")
            env_clean.append((item[0], item[1]))
        self.run_env = tuple(env_clean)
        if self.run_mode == "headless" and self.kind != "private":
            raise JobError("headless records must be private")
        if self.run_cwd is not None and (
            not isinstance(self.run_cwd, str)
            or not self.run_cwd.startswith("/")
            or ".." in self.run_cwd.split("/")
            or any(ch in self.run_cwd for ch in ("\x00", "\r", "\n"))
        ):
            raise JobError("invalid run_cwd")
        if self.run_mode != "headless" and (
            self.run_command or self.run_env or self.run_cwd is not None
        ):
            raise JobError("command/env/cwd require headless run_mode")
        if self.run_mode == "headless" and not self.run_command:
            raise JobError("headless records require run_command")
        if (self.workspace_scope is None) != (self.workspace_mode is None):
            raise JobError("workspace scope and mode must be set together")
        if self.workspace_scope is not None:
            if self.workspace_scope not in ("private", "shared"):
                raise JobError("invalid workspace_scope")
            if self.workspace_mode not in ("ro", "rw"):
                raise JobError("invalid workspace_mode")
            if (
                not isinstance(self.workspace_dir, str)
                or not self.workspace_dir.startswith("/")
                or ".." in self.workspace_dir.split("/")
                or any(ch in self.workspace_dir for ch in ("\x00", "\r", "\n"))
            ):
                raise JobError("workspace records require a safe workspace_dir")
        elif self.workspace_dir is not None:
            raise JobError("workspace_dir requires workspace scope/mode")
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
            raise JobError("headless/workspace fields require schema_version 5")
        data_fields = _normalize_job_data_fields(
            schema_version=self.schema_version,
            data_handles=self.data_handles,
            data_mounts=self.data_mounts,
            data_audience=self.data_audience,
            data_audience_grants=getattr(self, "data_audience_grants", ()),
            data_plan_digest=self.data_plan_digest,
            data_attached_clients=self.data_attached_clients,
            data_activated_at=self.data_activated_at,
        )
        self.data_handles = data_fields["data_handles"]
        self.data_mounts = data_fields["data_mounts"]
        self.data_audience = data_fields["data_audience"]
        self.data_audience_grants = data_fields["data_audience_grants"]
        self.data_plan_digest = data_fields["data_plan_digest"]
        self.data_attached_clients = data_fields["data_attached_clients"]
        self.data_activated_at = data_fields["data_activated_at"]
        if not isinstance(self.walltime_minutes, int) or isinstance(
            self.walltime_minutes, bool
        ) or self.walltime_minutes < 0:
            raise JobError("walltime_minutes must be a non-negative integer")
        if not isinstance(self.charged, bool):
            raise JobError("charged must be a boolean")
        if self.resources is not None:
            if isinstance(self.resources, Mapping):
                self.resources = _resources_from_payload(self.resources)
            else:
                from .slurm_policy import ResourceVector

                values = {}
                for name in ("nodes", "gpus", "cpus", "memory_mib"):
                    value = getattr(self.resources, name, None)
                    if (
                        isinstance(value, bool)
                        or not isinstance(value, int)
                        or value < 0
                    ):
                        raise JobError(f"invalid resource value for {name!r}")
                    values[name] = value
                self.resources = ResourceVector(**values)
        if not isinstance(self.settings, dict):
            raise JobError("settings must be a dict")
        cleaned_settings: dict[str, str] = {}
        for key, value in self.settings.items():
            if not isinstance(key, str) or not key or not isinstance(value, str):
                raise JobError("settings must map non-empty strings to strings")
            if any(ch in key for ch in ("\x00", "\r", "\n")):
                raise JobError("settings keys contain a forbidden character")
            if "\x00" in value or "\r" in value:
                raise JobError(f"setting {key!r} contains a forbidden character")
            if "\n" in value and key not in _MULTILINE_SETTINGS:
                raise JobError(f"setting {key!r} contains a newline")
            cleaned_settings[key] = value
        self.settings = cleaned_settings
        for attr in ("rendered_sbatch_argv", "rendered_srun_argv"):
            value = getattr(self, attr)
            if isinstance(value, list):
                value = tuple(value)
                setattr(self, attr, value)
            if not isinstance(value, tuple) or any(
                not isinstance(item, str) or not item for item in value
            ):
                raise JobError(f"{attr} must be a tuple of argument strings")
        if self.settings_path is not None and (
            not isinstance(self.settings_path, str) or not self.settings_path
        ):
            raise JobError("settings_path must be a non-empty string or None")
        if self.rendered_sbatch_script_digest is not None and (
            not isinstance(self.rendered_sbatch_script_digest, str)
            or not self.rendered_sbatch_script_digest.startswith("sha256:")
        ):
            raise JobError("rendered script digest is invalid")
        if self.rendered_renderer_revision is not None and (
            not isinstance(self.rendered_renderer_revision, str)
            or not self.rendered_renderer_revision
        ):
            raise JobError("rendered renderer revision is invalid")
        if not isinstance(self.placement_overrides, Mapping):
            raise JobError("placement_overrides must be a mapping")
        normalized_placement: dict[str, str] = {}
        from . import placement as placement_module

        for key, value in self.placement_overrides.items():
            if not isinstance(key, str) or key not in placement_module.PLACEMENT_OVERRIDE_KEYS:
                raise JobError("placement_overrides contains an unsupported key")
            if not isinstance(value, str) or not value:
                raise JobError("placement_overrides values must be non-empty strings")
            try:
                if key == "constraint":
                    normalized = placement_module.validate_constraint_expression(
                        value, None, field="placement_overrides.constraint"
                    )
                else:
                    normalized = placement_module.canonical_hostlist(
                        value, field=f"placement_overrides.{key}"
                    )
            except placement_module.PlacementError as exc:
                raise JobError(str(exc)) from exc
            if normalized != value:
                raise JobError(
                    "placement_overrides must use canonical normalized values"
                )
            normalized_placement[key] = normalized
        if normalized_placement and self.schema_version != 7:
            raise JobError(
                "placement_overrides require schema_version 7"
            )
        self.placement_overrides = normalized_placement
        for attr in ("environment", "deployment_id", "recipe_build_revision"):
            value = getattr(self, attr)
            if value is None:
                continue
            if (
                not isinstance(value, str)
                or not value
                or any(ch in value for ch in ("\x00", "\r", "\n"))
            ):
                raise JobError(f"{attr} must be a non-empty string or None")
        if not isinstance(self.deployment_identity, Mapping):
            raise JobError("deployment_identity must be a mapping")
        self.deployment_identity = _plain_json_value(
            self.deployment_identity, what="deployment_identity"
        )
        if not isinstance(self.requested_selectors, Mapping):
            raise JobError("requested_selectors must be a mapping")
        self.requested_selectors = _plain_json_value(
            self.requested_selectors, what="requested_selectors"
        )
        if self.schema_version == 4 or self.preset_alias is not None:
            # Preset records must carry their stored alias/target provenance:
            # a missing or mismatched target selector must never be silently
            # accepted and later authorized against the current alias target.
            if self.requested_selectors.get("target") != {
                "named": self.preset_alias
            }:
                raise JobError(
                    "schema 4 requested_selectors.target must name preset_alias"
                )
            identity = self.deployment_identity
            if "target" in identity and identity.get("target") != self.target:
                raise JobError(
                    "schema 4 deployment_identity target mismatch"
                )
            if (
                "deployment_id" in identity
                and identity.get("deployment_id") != self.deployment_id
            ):
                raise JobError("schema 4 deployment_id mismatch")
            for key in ("queue", "environment", "partition"):
                if key in identity and identity.get(key) != getattr(
                    self, key
                ):
                    raise JobError(
                        f"schema 4 deployment_identity {key} mismatch"
                    )
        if isinstance(self.revision, bool) or not isinstance(self.revision, int) or self.revision < 0:
            raise JobError("revision must be a non-negative integer")
        if not isinstance(self.auth_verified, bool):
            raise JobError("auth_verified must be a boolean")
        for attr in ("scheduler_status", "scheduler_code", "deployment_binding_digest"):
            value = getattr(self, attr)
            if value is not None and (
                not isinstance(value, str)
                or not value
                or any(ch in value for ch in ("\x00", "\r", "\n"))
            ):
                raise JobError(f"{attr} must be a non-empty string or None")
        if self.host_key_adopted_fingerprint is not None:
            if (
                not isinstance(self.host_key_adopted_fingerprint, str)
                or not _HOST_KEY_FINGERPRINT_RE.match(
                    self.host_key_adopted_fingerprint
                )
            ):
                raise JobError("host_key_adopted_fingerprint must look like 'SHA256:...'")
        for attr in ("auth_verified_at", "scheduler_running_at", "host_key_adopted_at"):
            value = getattr(self, attr)
            if value is not None and (
                isinstance(value, bool) or not isinstance(value, (int, float))
            ):
                raise JobError(f"{attr} must be a timestamp or None")
        if self.owner_bucket is None:
            self.owner_bucket = self.owner_client_id
        if not isinstance(self.owner_bucket, str) or not self.owner_bucket:
            raise JobError("owner_bucket must be a non-empty string")
        # ``shared`` mirrors the kind so direct construction cannot disagree
        # with the existing kind field.
        self.shared = self.kind == "shared"
        if self.scheduler_binding is None:
            self.scheduler_binding = self.correlation_token
        if self.scheduler_binding != self.correlation_token:
            raise JobError(
                "scheduler_binding must equal correlation_token"
            )

    @property
    def has_managed_binding(self) -> bool:
        """Whether the frozen plan/settings/binding was persisted.

        A managed record without a complete binding must fail closed on attach
        and submission instead of falling back to target defaults or the shell
        provisioning stage.
        """
        complete = bool(
            self.plan_digest is not None
            and self.policy_revision is not None
            and self.settings
            and self.settings_path
            and self.rendered_sbatch_argv
            and self.rendered_renderer_revision
            and self.rendered_sbatch_script_digest
            and self.correlation_token
            and self.environment
            and self.deployment_id
            and self.deployment_identity
            and self.recipe_build_revision
        )
        if complete and (
            self.schema_version == 4 or self.preset_alias is not None
        ):
            complete = bool(
                _valid_preset_selector(self.selector)
                and _valid_preset_selector(self.preset_alias)
                and self.selector == self.preset_alias
                and _valid_preset_digest(self.preset_binding_digest)
                and _valid_preset_digest(self.preset_lock_digest)
                and self.preset_parent_chain
                and self.preset_parent_chain[-1] == self.preset_alias
            )
        return complete

    # -- serialisation ------------------------------------------------------

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "version": 2,
            "schema_version": self.schema_version,
            "job_id": self.job_id,
            "request_id": self.request_id,
            "owner_client_id": self.owner_client_id,
            "target": self.target,
            "kind": self.kind,
            "parameters": dict(self.parameters),
            "state": self.state,
            "slurm_job_id": self.slurm_job_id,
            "cluster": self.cluster,
            "scheduler_state": self.scheduler_state,
            "root_mode": self.root_mode,
            "base_digest": self.base_digest,
            "home": self.home,
            "node": self.node,
            "container_endpoint": self.container_endpoint,
            "relay_endpoint": self.relay_endpoint,
            "relay_host": self.relay_host,
            "relay_port": self.relay_port,
            "relay_pid": self.relay_pid,
            "generation": self.generation,
            "terminal_reason": self.terminal_reason,
            "correlation_token": self.correlation_token,
            "remote_state": self.remote_state,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "submitted_at": self.submitted_at,
            "ready_at": self.ready_at,
            "terminal_at": self.terminal_at,
            "created_at_iso": _iso(self.created_at),
            "updated_at_iso": _iso(self.updated_at),
            "pool_id": self.pool_id,
            "partition": self.partition,
            "queue": self.queue,
            "resources": _resources_to_payload(self.resources),
            "walltime_minutes": self.walltime_minutes,
            "intent_digest": self.intent_digest,
            "plan_digest": self.plan_digest,
            "policy_revision": self.policy_revision,
            "scheduler_binding": self.scheduler_binding,
            "conflicting_slurm_job_ids": list(self.conflicting_slurm_job_ids),
            "resolved_slurm_job_ids": list(self.resolved_slurm_job_ids),
            "charged": self.charged,
            "uncertainty_code": self.uncertainty_code,
            "owner_bucket": self.owner_bucket,
            "shared": self.shared,
            "operator_released": self.operator_released,
            "operator": self.operator,
            "release_reason": self.release_reason,
            "scheduler_evidence": self.scheduler_evidence,
            "confirmed_absent": self.confirmed_absent,
            "settings": dict(self.settings),
            "settings_path": self.settings_path,
            "rendered_sbatch_argv": list(self.rendered_sbatch_argv),
            "rendered_srun_argv": list(self.rendered_srun_argv),
            "rendered_sbatch_script_digest": self.rendered_sbatch_script_digest,
            "rendered_renderer_revision": self.rendered_renderer_revision,
            "placement_overrides": dict(self.placement_overrides),
            "environment": self.environment,
            "deployment_id": self.deployment_id,
            "deployment_identity": dict(self.deployment_identity),
            "recipe_build_revision": self.recipe_build_revision,
            "requested_selectors": dict(self.requested_selectors),
            "selector": self.selector,
            "preset_alias": self.preset_alias,
            "preset_binding_digest": self.preset_binding_digest,
            "preset_lock_digest": self.preset_lock_digest,
            "preset_parent_chain": list(self.preset_parent_chain),
            "run_mode": self.run_mode,
            "run_command": list(self.run_command),
            "run_env": [[key, value] for key, value in self.run_env],
            "run_cwd": self.run_cwd,
            "workspace_scope": self.workspace_scope,
            "workspace_mode": self.workspace_mode,
            "workspace_dir": self.workspace_dir,
            "data_handles": list(self.data_handles),
            "data_mounts": [dict(item) for item in self.data_mounts],
            "data_audience": list(self.data_audience),
            "data_audience_grants": [
                dict(item) for item in self.data_audience_grants
            ],
            "data_plan_digest": self.data_plan_digest,
            "data_attached_clients": list(self.data_attached_clients),
            "data_activated_at": self.data_activated_at,
            "revision": self.revision,
            "scheduler_status": self.scheduler_status,
            "scheduler_code": self.scheduler_code,
            "auth_verified": self.auth_verified,
            "auth_verified_at": self.auth_verified_at,
            "scheduler_running_at": self.scheduler_running_at,
            "deployment_binding_digest": self.deployment_binding_digest,
            "host_key_adopted_fingerprint": self.host_key_adopted_fingerprint,
            "host_key_adopted_at": self.host_key_adopted_at,
            "prepared_sandbox": self.prepared_sandbox,
        }
        return payload

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "JobRecord":
        if not isinstance(payload, Mapping):
            raise JobError("job record is not a mapping")
        required = ("job_id", "request_id", "owner_client_id", "target", "kind")
        missing = [name for name in required if name not in payload]
        if missing:
            raise JobError(f"job record is missing fields: {', '.join(missing)}")
        raw_version = payload.get("version")
        if (
            isinstance(raw_version, bool)
            or not isinstance(raw_version, int)
            or raw_version != 2
        ):
            raise JobError(
                f"unsupported job record envelope version: {raw_version!r}"
            )
        raw_schema = payload.get("schema_version")
        if isinstance(raw_schema, bool) or not isinstance(raw_schema, int):
            raise JobError(f"invalid schema_version: {raw_schema!r}")
        schema_version = raw_schema
        if schema_version not in SUPPORTED_JOB_SCHEMA_VERSIONS:
            raise JobError(
                f"unsupported schema_version: {schema_version!r}"
            )
        raw_token = payload.get("correlation_token")
        if not isinstance(raw_token, str) or not raw_token.strip():
            raise JobError(
                f"schema {schema_version} record requires a non-empty "
                "correlation_token"
            )
        correlation_token = raw_token
        raw_binding = payload.get("scheduler_binding")
        if (
            not isinstance(raw_binding, str)
            or not raw_binding
            or raw_binding != correlation_token
        ):
            raise JobError(
                f"schema {schema_version} record requires "
                "scheduler_binding equal to correlation_token"
            )
        raw_remote_state = payload.get("remote_state")
        if raw_remote_state != REMOTE_STATE_TARGET:
            raise JobError(
                f"schema {schema_version} record requires "
                f"remote_state={REMOTE_STATE_TARGET!r}"
            )
        raw_selectors = payload.get("requested_selectors") or {}
        if not isinstance(raw_selectors, Mapping):
            raise JobError("requested_selectors must be a mapping")
        raw_identity = payload.get("deployment_identity") or {}
        if not isinstance(raw_identity, Mapping):
            raise JobError("deployment_identity must be a mapping")
        extra = {
            "pool_id": payload.get("pool_id"),
            "partition": payload.get("partition"),
            "queue": payload.get("queue"),
            "resources": _resources_from_payload(payload.get("resources")),
            "walltime_minutes": payload.get("walltime_minutes", 0),
            "intent_digest": payload.get("intent_digest"),
            "plan_digest": payload.get("plan_digest"),
            "policy_revision": payload.get("policy_revision"),
            "conflicting_slurm_job_ids": payload.get(
                "conflicting_slurm_job_ids"
            )
            or (),
            "resolved_slurm_job_ids": payload.get(
                "resolved_slurm_job_ids"
            )
            or (),
            "charged": bool(payload.get("charged", True)),
            "uncertainty_code": payload.get("uncertainty_code"),
            "owner_bucket": payload.get("owner_bucket")
            or str(payload["owner_client_id"]),
            "shared": bool(payload.get("shared", str(payload["kind"]) == "shared")),
            "settings": dict(payload.get("settings") or {}),
            "settings_path": payload.get("settings_path"),
            "rendered_sbatch_argv": tuple(
                payload.get("rendered_sbatch_argv") or ()
            ),
            "rendered_srun_argv": tuple(
                payload.get("rendered_srun_argv") or ()
            ),
            "rendered_sbatch_script_digest": payload.get(
                "rendered_sbatch_script_digest"
            ),
            "rendered_renderer_revision": payload.get(
                "rendered_renderer_revision"
            ),
            "placement_overrides": dict(payload.get("placement_overrides") or {}),
            "environment": payload.get("environment"),
            "deployment_id": payload.get("deployment_id"),
            "deployment_identity": dict(raw_identity),
            "recipe_build_revision": payload.get("recipe_build_revision"),
            "requested_selectors": dict(raw_selectors),
            "run_mode": payload.get("run_mode"),
            "run_command": _parse_run_command_payload(payload.get("run_command")),
            "run_env": _parse_run_env_payload(payload.get("run_env")),
            "run_cwd": payload.get("run_cwd"),
            "workspace_scope": payload.get("workspace_scope"),
            "workspace_mode": payload.get("workspace_mode"),
            "workspace_dir": payload.get("workspace_dir"),
            "data_handles": payload.get("data_handles") or (),
            "data_mounts": payload.get("data_mounts") or (),
            "data_audience": payload.get("data_audience") or (),
            "data_audience_grants": payload.get("data_audience_grants") or (),
            "data_plan_digest": payload.get("data_plan_digest"),
            "data_attached_clients": payload.get("data_attached_clients") or (),
            "data_activated_at": payload.get("data_activated_at"),
            "prepared_sandbox": bool(payload.get("prepared_sandbox", False)),
            "operator_released": payload.get("operator_released"),
            "operator": payload.get("operator"),
            "release_reason": payload.get("release_reason"),
            "scheduler_evidence": payload.get("scheduler_evidence"),
            "confirmed_absent": payload.get("confirmed_absent"),
        }
        return cls(
            job_id=str(payload["job_id"]),
            request_id=str(payload["request_id"]),
            owner_client_id=str(payload["owner_client_id"]),
            target=str(payload["target"]),
            kind=str(payload["kind"]),
            parameters=dict(payload.get("parameters") or {}),
            state=str(payload.get("state", SUBMITTING)),
            slurm_job_id=payload.get("slurm_job_id"),
            cluster=payload.get("cluster"),
            scheduler_state=payload.get("scheduler_state"),
            root_mode=payload.get("root_mode"),
            base_digest=payload.get("base_digest"),
            home=payload.get("home"),
            node=payload.get("node"),
            container_endpoint=payload.get("container_endpoint"),
            relay_endpoint=payload.get("relay_endpoint"),
            relay_host=payload.get("relay_host"),
            relay_port=payload.get("relay_port"),
            relay_pid=payload.get("relay_pid"),
            generation=int(payload.get("generation") or 0),
            terminal_reason=payload.get("terminal_reason"),
            correlation_token=correlation_token,
            remote_state=REMOTE_STATE_TARGET,
            created_at=float(payload.get("created_at") or _now()),
            updated_at=float(payload.get("updated_at") or _now()),
            submitted_at=payload.get("submitted_at"),
            ready_at=payload.get("ready_at"),
            terminal_at=payload.get("terminal_at"),
            schema_version=schema_version,
            scheduler_binding=raw_binding,
            revision=payload.get("revision", 0),
            scheduler_status=payload.get("scheduler_status"),
            scheduler_code=payload.get("scheduler_code"),
            auth_verified=payload.get("auth_verified", False),
            auth_verified_at=payload.get("auth_verified_at"),
            scheduler_running_at=payload.get("scheduler_running_at"),
            deployment_binding_digest=payload.get("deployment_binding_digest"),
            host_key_adopted_fingerprint=payload.get(
                "host_key_adopted_fingerprint"
            ),
            host_key_adopted_at=payload.get("host_key_adopted_at"),
            selector=payload.get("selector"),
            preset_alias=payload.get("preset_alias"),
            preset_binding_digest=payload.get("preset_binding_digest"),
            preset_lock_digest=payload.get("preset_lock_digest"),
            preset_parent_chain=payload.get("preset_parent_chain") or (),
            **extra,
        )


# Backward-compatible alias for the durable job record type.
DurableJobRecord = JobRecord


# ---------------------------------------------------------------------------
# Readiness, managed binding verification and accounting evidence
# ---------------------------------------------------------------------------

ACCOUNTING_TIME_TOLERANCE_SECONDS = 300.0
ACCOUNTING_ORDER_TOLERANCE_SECONDS = 5.0


@dataclass(frozen=True)
class JobReadiness:
    """Separate scheduler, endpoint and authenticated-session readiness."""

    scheduler_running: bool
    endpoint_published: bool
    authenticated_ready: bool
    state: str


def job_readiness(record: JobRecord) -> JobReadiness:
    """Classify the three independent lifecycle phases of a job."""
    state = record.state
    scheduler_class = scheduler_state_class(record.scheduler_state)
    scheduler_running = bool(
        state != TERMINAL
        and (
            state in (STARTING, READY, STOPPING)
            or scheduler_class == "running"
        )
    )
    endpoint_published = bool(
        state == READY and (record.relay_endpoint or record.container_endpoint)
    )
    authenticated_ready = bool(endpoint_published and record.auth_verified)
    return JobReadiness(
        scheduler_running=scheduler_running,
        endpoint_published=endpoint_published,
        authenticated_ready=authenticated_ready,
        state=state,
    )


@dataclass(frozen=True)
class ManagedBindingExpectation:
    """The durable identity a scheduler binding row must prove."""

    managed_job_id: str
    target: str
    queue: str | None
    environment: str | None
    cluster: str | None
    scheduler_id: str | None
    partition: str
    job_name: str
    site_user: str | None = None

    @property
    def job_name_token(self) -> str:
        if self.job_name.startswith(JOB_NAME_PREFIX):
            return self.job_name[len(JOB_NAME_PREFIX):]
        return ""


@dataclass(frozen=True)
class ManagedBindingEvidence:
    """Sanitized proof extracted from one verified scheduler binding row.

    The job-name token is non-secret routing identity; internal record
    correlation fields are deliberately absent and never appear in public job
    projections.
    """

    scheduler_id: str
    state: str
    normalized_state: str | None
    partition: str
    user: str | None
    cluster: str | None
    source: str


def _is_plain_scheduler_id(value: object) -> bool:
    if value is None or isinstance(value, bool):
        return False
    text = str(value).strip()
    return bool(_SCHEDULER_ID_RE.match(text))


def _is_array_or_step_id(value: object) -> bool:
    if value is None or isinstance(value, bool):
        return False
    return bool(_ARRAY_OR_STEP_ID_RE.match(str(value).strip()))


def _valid_site_user(value: object) -> bool:
    return isinstance(value, str) and bool(_SITE_USER_RE.match(value.strip()))


def target_config_cluster_id(target_config: Any) -> str | None:
    """Return the configured cluster id for a target from the v2 policy.

    Config v2 stores the cluster id on ``slurm_policy`` (or exposes it via the
    ``TargetConfig.cluster_id`` property).  Missing fields fall back to ``None``.
    """
    if target_config is None:
        return None
    candidates = (
        getattr(target_config, "cluster_id", None),
        getattr(
            getattr(target_config, "slurm_policy", None), "cluster_id", None
        ),
    )
    for candidate in candidates:
        if candidate is not None:
            return candidate
    return None


def managed_binding_expectation(
    record: JobRecord,
    *,
    target_config: Any = None,
    site_user: str | None = None,
) -> ManagedBindingExpectation:
    """Build the exact expectation for *record*, validating frozen context."""
    if not isinstance(record, JobRecord):
        raise ManagedBindingError("invalid_record", "binding requires a JobRecord")
    validate_job_id(record.job_id)
    if not isinstance(record.partition, str) or not record.partition.strip():
        raise ManagedBindingError("binding_incomplete", "missing partition")
    partition = record.partition.strip()
    cluster = record.cluster
    if target_config is not None:
        config_name = getattr(target_config, "name", None)
        if config_name is not None and config_name != record.target:
            raise ManagedBindingError("target_mismatch", "target context mismatch")
        config_cluster = target_config_cluster_id(target_config)
        if config_cluster is not None:
            if not isinstance(config_cluster, str) or not config_cluster.strip():
                raise ManagedBindingError(
                    "cluster_mismatch", "invalid target cluster id"
                )
            config_cluster = config_cluster.strip()
            if cluster is not None and cluster != config_cluster:
                raise ManagedBindingError("cluster_mismatch", "cluster context mismatch")
            cluster = config_cluster
        if site_user is None:
            config_user = getattr(target_config, "user", None)
            if isinstance(config_user, str) and config_user.strip():
                site_user = config_user.strip()
    if cluster is not None and (
        not isinstance(cluster, str) or not cluster.strip()
    ):
        raise ManagedBindingError("cluster_mismatch", "invalid cluster")
    if cluster is not None:
        cluster = cluster.strip()
    identity = record.deployment_identity if isinstance(record.deployment_identity, Mapping) else {}
    for key, actual, expected_value in (
        ("target", identity.get("target"), record.target),
        ("queue", identity.get("queue"), record.queue),
        ("environment", identity.get("environment"), record.environment),
        ("partition", identity.get("partition"), partition),
        (
            "deployment_id",
            identity.get("deployment_id"),
            record.deployment_id,
        ),
    ):
        if actual is not None and expected_value is not None and actual != expected_value:
            raise ManagedBindingError("binding_mismatch", f"frozen {key} mismatch")
    scheduler_id = record.slurm_job_id
    if scheduler_id is not None:
        if not _is_plain_scheduler_id(scheduler_id):
            raise ManagedBindingError(
                "invalid_scheduler_id", "managed scheduler id is not numeric"
            )
        scheduler_id = str(scheduler_id).strip()
    if site_user is not None:
        if not _valid_site_user(site_user):
            raise ManagedBindingError("invalid_site_user", "invalid site user")
        site_user = site_user.strip()
    return ManagedBindingExpectation(
        managed_job_id=record.job_id,
        target=record.target,
        queue=record.queue,
        environment=record.environment,
        cluster=cluster,
        scheduler_id=scheduler_id,
        partition=partition,
        job_name=managed_job_name(record.job_id),
        site_user=site_user,
    )


def verify_managed_binding_row(
    expectation: ManagedBindingExpectation,
    row: Mapping[str, Any],
) -> ManagedBindingEvidence | None:
    """Verify one scheduler row against the complete managed binding.

    Returns sanitized evidence only when every required field matches;
    missing, mismatched, array/step or contradictory fields fail closed.
    Comments and legacy record tokens are ignored: the canonical job-name token
    is the single durable scheduler binding.
    """
    if not isinstance(row, Mapping):
        return None
    sid_raw = row.get("scheduler_id")
    if not _is_plain_scheduler_id(sid_raw):
        return None
    sid = str(sid_raw).strip()
    if expectation.scheduler_id is not None and sid != expectation.scheduler_id:
        return None
    state_raw = row.get("state")
    if not isinstance(state_raw, str):
        return None
    state = state_raw.strip()
    if not state or len(state) > 128 or any(ord(ch) < 32 for ch in state):
        return None
    normalized_state = normalize_scheduler_state(state)
    if normalized_state is None:
        return None
    partition_raw = row.get("partition")
    if not isinstance(partition_raw, str):
        return None
    partition = partition_raw.strip().rstrip("*")
    if not partition or partition != expectation.partition:
        return None
    # The canonical job name is mandatory and exact; an optional managed job id
    # hint must agree. Comment/correlation_token fields are deliberately ignored.
    job_name = row.get("job_name")
    if not isinstance(job_name, str) or job_name != expectation.job_name:
        return None
    managed_hint = row.get("managed_job_id")
    if managed_hint is not None:
        if (
            not isinstance(managed_hint, str)
            or managed_hint != expectation.managed_job_id
        ):
            return None
    # Authenticated site user (shared UID is not ownership evidence alone).
    row_user = row.get("user")
    if row_user is not None:
        if not _valid_site_user(row_user):
            return None
        row_user = row_user.strip()
    if expectation.site_user is not None:
        if row_user is None or row_user != expectation.site_user:
            return None
    # Cluster: the authenticated route binding may establish it when the row
    # omits the field, but a present cluster must agree exactly.
    row_cluster = row.get("cluster")
    if row_cluster is not None:
        if not isinstance(row_cluster, str) or not row_cluster.strip():
            return None
        row_cluster = row_cluster.strip()
        if expectation.cluster is not None and row_cluster != expectation.cluster:
            return None
    cluster = row_cluster if row_cluster is not None else expectation.cluster
    source_raw = row.get("source")
    if source_raw is None:
        source = (
            "sacct"
            if any(
                key in row
                for key in ("submit", "start", "end", "account", "elapsed", "exit_code")
            )
            else "squeue"
        )
    elif isinstance(source_raw, str) and source_raw in ("squeue", "sacct"):
        source = source_raw
    else:
        return None
    return ManagedBindingEvidence(
        scheduler_id=sid,
        state=state,
        normalized_state=normalized_state,
        partition=partition,
        user=row_user,
        cluster=cluster,
        source=source,
    )


def _row_mentions_managed_binding(
    expectation: ManagedBindingExpectation, row: Mapping[str, Any]
) -> bool:
    if not isinstance(row, Mapping):
        return False
    job_name = row.get("job_name")
    if isinstance(job_name, str) and job_name == expectation.job_name:
        return True
    managed = row.get("managed_job_id")
    if isinstance(managed, str) and managed == expectation.managed_job_id:
        return True
    return False


def verify_managed_binding_records(
    expectation: ManagedBindingExpectation,
    rows: Sequence[Mapping[str, Any]],
) -> ManagedBindingEvidence | None:
    """Return the one unique verified row, or ``None`` on ambiguity/absence.

    Unrelated valid array/step rows are ignored; any row that mentions the
    managed name/token with an array/step id is an ambiguity and fails closed.
    A row for the expected scheduler id with foreign metadata also fails closed
    rather than being skipped.
    """
    if rows is None:
        return None
    if isinstance(rows, Mapping):
        rows = [rows]  # type: ignore[list-item]
    evidence: list[ManagedBindingEvidence] = []
    for row in rows:
        if not isinstance(row, Mapping):
            return None
        sid_raw = row.get("scheduler_id")
        if not _is_plain_scheduler_id(sid_raw):
            if _row_mentions_managed_binding(expectation, row):
                # Managed markers on an array/step/malformed id are ambiguous.
                return None
            if _is_array_or_step_id(sid_raw):
                continue
            # Ignore unrelated non-numeric rows only if they do not claim this
            # managed identity; malformed input that mentions nothing cannot
            # prove or disprove this binding.
            continue
        sid = str(sid_raw).strip()
        mentions = _row_mentions_managed_binding(expectation, row)
        if expectation.scheduler_id is not None:
            if sid == expectation.scheduler_id:
                checked = verify_managed_binding_row(expectation, row)
                if checked is None:
                    return None
                evidence.append(checked)
            elif mentions:
                # A row carrying our managed name/token under another id is
                # contradictory/recycled evidence.
                return None
            else:
                continue
        else:
            if mentions:
                checked = verify_managed_binding_row(expectation, row)
                if checked is None:
                    return None
                evidence.append(checked)
            else:
                continue
    if len(evidence) != 1:
        return None
    return evidence[0]


def parse_scheduler_timestamp(value: object) -> float | None:
    """Parse an epoch or an ISO-8601 timestamp with an explicit offset/Z.

    Zone-less text, ``Unknown`` and any unparseable value return ``None``:
    missing evidence is unknown, never affirmative.
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        try:
            number = float(value)
        except (OverflowError, ValueError):
            return None
        return number if math.isfinite(number) and number >= 0.0 else None
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text:
        return None
    if text.lower() in {"unknown", "none", "n/a", "na", "null", "-"}:
        return None
    if re.match(r"^[+-]?[0-9]+(?:\.[0-9]+)?$", text):
        try:
            number = float(text)
        except (OverflowError, ValueError):
            return None
        return number if math.isfinite(number) and number >= 0.0 else None
    iso = text
    if iso.endswith(("Z", "z")):
        iso = iso[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(iso)
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    try:
        timestamp = parsed.timestamp()
    except (OverflowError, OSError, ValueError):
        return None
    return timestamp if math.isfinite(timestamp) and timestamp >= 0.0 else None


def accounting_cancelled_before_start(state: object) -> bool:
    """Whether *state* is a definitive cancellation that may lack a start."""
    return normalize_scheduler_state(state) in {"CANCELLED", "REVOKED"}


def accounting_timestamp_order(
    submit: float | None,
    start: float | None,
    end: float | None,
    *,
    cancelled_before_start: bool = False,
    tolerance: float = ACCOUNTING_ORDER_TOLERANCE_SECONDS,
) -> bool:
    """Validate scheduler submit <= start <= end ordering with tolerance."""
    if submit is None or end is None:
        return False
    tol = max(0.0, float(tolerance))
    if end < submit - tol:
        return False
    if start is None:
        return bool(cancelled_before_start)
    if start < submit - tol:
        return False
    if end < start - tol:
        return False
    return True


def _record_timestamp(record: JobRecord, name: str) -> float | None:
    value = getattr(record, name, None)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        number = float(value)
    except (OverflowError, ValueError):
        return None
    return number if math.isfinite(number) and number >= 0.0 else None


def accounting_interval_matches(
    record: JobRecord,
    submit: float | None,
    start: float | None,
    end: float | None,
    *,
    now: float | None = None,
    tolerance: float = ACCOUNTING_TIME_TOLERANCE_SECONDS,
) -> bool:
    """Bounds-check scheduler accounting times against the job record."""
    if submit is None or end is None:
        return False
    tol = max(0.0, float(tolerance))
    created = _record_timestamp(record, "created_at")
    if created is None:
        return False
    lower = created - tol
    if submit < lower or end < lower:
        return False
    if start is not None and start < lower:
        return False
    submitted = _record_timestamp(record, "submitted_at")
    if submitted is not None and submit > submitted + tol:
        return False
    terminal = _record_timestamp(record, "terminal_at")
    upper_base = (
        terminal
        if terminal is not None
        else (time.time() if now is None else float(now))
    )
    upper = upper_base + tol
    if end > upper:
        return False
    if start is not None and start > upper:
        return False
    return True


def _accounting_binding_evidence(
    record: JobRecord,
    evidence: ManagedBindingEvidence | None,
    row: Mapping[str, Any],
    expected: ManagedBindingExpectation,
) -> tuple[ManagedBindingEvidence, str] | None:
    if not isinstance(record, JobRecord):
        return None
    if not isinstance(evidence, ManagedBindingEvidence):
        return None
    if not isinstance(row, Mapping):
        return None
    if expected.managed_job_id != record.job_id:
        return None
    if expected.job_name != managed_job_name(record.job_id):
        return None
    if expected.target != record.target:
        return None
    if expected.partition != record.partition:
        return None
    if not evidence.scheduler_id or not _is_plain_scheduler_id(evidence.scheduler_id):
        return None
    if record.slurm_job_id is not None and str(record.slurm_job_id) != evidence.scheduler_id:
        return None
    if expected.scheduler_id is not None and expected.scheduler_id != evidence.scheduler_id:
        return None
    verified = verify_managed_binding_row(expected, row)
    if verified is None:
        return None
    if verified.scheduler_id != evidence.scheduler_id:
        return None
    if verified.normalized_state != evidence.normalized_state:
        return None
    if verified.source != "sacct" or evidence.source != "sacct":
        # Accounting requires the submit identity fields of the accounting row.
        return None
    state = verified.normalized_state
    if state is None:
        return None
    return verified, state


def accounting_evidence_matches(
    record: JobRecord,
    evidence: ManagedBindingEvidence | None,
    row: Mapping[str, Any],
    *,
    expected: ManagedBindingExpectation,
    now: float | None = None,
) -> bool:
    """Return True only for definitive, identity-bound accounting evidence.

    Missing/unparseable timing or identity evidence is unknown and returns
    False; cancelled-before-start is accepted only with a definitive cancel
    state, identity, parseable submit/end and valid bounds.
    """
    bound = _accounting_binding_evidence(record, evidence, row, expected)
    if bound is None:
        return False
    _verified, state = bound
    submit = parse_scheduler_timestamp(row.get("submit"))
    start = parse_scheduler_timestamp(row.get("start"))
    end = parse_scheduler_timestamp(row.get("end"))
    if submit is None or end is None:
        return False
    cancelled_before_start = start is None
    if cancelled_before_start and not accounting_cancelled_before_start(state):
        return False
    if not accounting_timestamp_order(
        submit,
        start,
        end,
        cancelled_before_start=cancelled_before_start,
    ):
        return False
    if not accounting_interval_matches(record, submit, start, end, now=now):
        return False
    return True


def accounting_active_observation_matches(
    record: JobRecord,
    evidence: ManagedBindingEvidence | None,
    row: Mapping[str, Any],
    *,
    expected: ManagedBindingExpectation,
    now: float | None = None,
) -> bool:
    """Return True only for identity-bound nonterminal accounting observation.

    Active rows are read-only observations and never terminal evidence.  They
    require a nonterminal durable record, nonterminal row state, null end, a
    parseable submit and bounds inside the record admission/current interval.
    """
    bound = _accounting_binding_evidence(record, evidence, row, expected)
    if bound is None:
        return False
    _verified, state = bound
    if record.terminal_at is not None or record.state == TERMINAL:
        return False
    state_class = scheduler_state_class(state)
    if state_class not in ("pending", "running", "other"):
        return False
    if parse_scheduler_timestamp(row.get("end")) is not None:
        return False
    submit = parse_scheduler_timestamp(row.get("submit"))
    if submit is None:
        return False
    start = parse_scheduler_timestamp(row.get("start"))
    if start is None and state_class != "pending":
        return False
    created = _record_timestamp(record, "created_at")
    if created is None:
        return False
    tolerance = max(0.0, float(ACCOUNTING_TIME_TOLERANCE_SECONDS))
    lower = created - tolerance
    if submit < lower:
        return False
    if start is not None and start < lower:
        return False
    submitted = _record_timestamp(record, "submitted_at")
    if submitted is not None and submit > submitted + tolerance:
        return False
    upper = (time.time() if now is None else float(now)) + tolerance
    if submit > upper:
        return False
    if start is not None and start > upper:
        return False
    if start is not None:
        order_tolerance = max(0.0, float(ACCOUNTING_ORDER_TOLERANCE_SECONDS))
        if start < submit - order_tolerance:
            return False
    return True


# ---------------------------------------------------------------------------
# Pending-trust one-time host-key binding
# ---------------------------------------------------------------------------


def deployment_identity_binding_digest(identity: Mapping[str, object]) -> str:
    """Canonical digest of a frozen deployment identity.

    Uses :func:`compute_mcp.slurm_policy.deployment_identity_digest` when that
    helper is available so gateway/slurm_policy and jobs agree byte-for-byte;
    otherwise computes the same canonical JSON SHA-256 representation.
    """
    if not isinstance(identity, Mapping):
        raise ManagedBindingError("invalid_identity", "identity must be a mapping")
    try:
        from . import slurm_policy as _policy
    except Exception:  # pragma: no cover - defensive
        _policy = None
    digest_fn = getattr(_policy, "deployment_identity_digest", None)
    if callable(digest_fn):
        return str(digest_fn(identity))
    normalized = _plain_json_value(identity, what="deployment_identity")
    payload = json.dumps(
        normalized,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")
    return "sha256:" + hashlib.sha256(payload).hexdigest()


def _validate_pending_fingerprint(fingerprint: object) -> str:
    if not isinstance(fingerprint, str):
        raise ManagedBindingError("invalid_fingerprint", "fingerprint is required")
    text = fingerprint.strip()
    if not _HOST_KEY_FINGERPRINT_RE.match(text):
        raise ManagedBindingError(
            "invalid_fingerprint", "fingerprint must look like 'SHA256:...'"
        )
    return text


def bind_pending_host_key(
    record: JobRecord,
    *,
    fingerprint: str,
    expected_identity: Mapping[str, object] | None = None,
    expected_cluster: str | None = None,
    now: float | None = None,
) -> JobRecord:
    """Return a record with the verified pin atomically bound once.

    Pure helper for the operator-only gateway flow: the caller persists the
    returned record with :meth:`JobStore.mutate_record` under its revision
    guard.  It never copies a pin onto a stale/conflicting identity, never
    relaxes host-key verification and never changes the scheduler binding.
    When *expected_cluster* names the current route policy cluster, a non-None
    record cluster must agree with it before any pin is bound.
    """
    if not isinstance(record, JobRecord):
        raise ManagedBindingError("invalid_record", "binding requires a JobRecord")
    if not isinstance(record.deployment_identity, Mapping) or not record.deployment_identity:
        raise ManagedBindingError(
            "binding_incomplete", "job has no frozen deployment identity"
        )
    if record.state in (TERMINAL, STOPPING):
        raise ManagedBindingError(
            "not_pending", "only an active pending-trust job can be bound"
        )
    if not record.slurm_job_id or not _is_plain_scheduler_id(record.slurm_job_id):
        raise ManagedBindingError(
            "scheduler_id_required", "job has no scheduler id yet"
        )
    if not record.deployment_id or not record.environment or not record.partition:
        raise ManagedBindingError(
            "binding_incomplete", "frozen deployment identity is incomplete"
        )
    # Validate frozen target/partition/deployment consistency.
    managed_binding_expectation(record)
    if expected_cluster is not None:
        if not isinstance(expected_cluster, str) or not expected_cluster.strip():
            raise ManagedBindingError(
                "cluster_mismatch", "invalid target cluster id"
            )
        route_cluster = expected_cluster.strip()
        if record.cluster is not None and record.cluster != route_cluster:
            raise ManagedBindingError(
                "cluster_mismatch", "cluster context mismatch"
            )
    pin = _validate_pending_fingerprint(fingerprint)
    when = _now() if now is None else float(now)
    identity = dict(record.deployment_identity)
    if expected_identity is not None:
        if not isinstance(expected_identity, Mapping):
            raise ManagedBindingError(
                "invalid_identity", "expected identity must be a mapping"
            )
        actual_cmp = {
            key: value
            for key, value in identity.items()
            if key != "host_key_sha256"
        }
        expected_cmp = {
            key: value
            for key, value in expected_identity.items()
            if key != "host_key_sha256"
        }
        if _plain_json_value(actual_cmp, what="deployment_identity") != _plain_json_value(
            expected_cmp, what="deployment_identity"
        ):
            raise ManagedBindingError(
                "stale_generation", "job identity does not match current config"
            )
    existing_pin = identity.get("host_key_sha256")
    if existing_pin is not None:
        if not isinstance(existing_pin, str) or not existing_pin.strip():
            raise ManagedBindingError("binding_incomplete", "invalid existing pin")
        existing_pin = existing_pin.strip()
        if existing_pin != pin:
            raise ManagedBindingError(
                "binding_conflict", "job already has a different frozen pin"
            )
        if record.host_key_adopted_fingerprint not in (None, pin):
            raise ManagedBindingError(
                "binding_conflict", "job already adopted a different fingerprint"
            )
        # Idempotent retry after a successful commit (or an already-pinned
        # job): never rebind a different key and never touch another job.
        digest = record.deployment_binding_digest or deployment_identity_binding_digest(
            identity
        )
        return replace(
            record,
            deployment_binding_digest=digest,
            host_key_adopted_fingerprint=pin,
            host_key_adopted_at=(
                record.host_key_adopted_at
                if record.host_key_adopted_at is not None
                else when
            ),
            auth_verified=False,
            auth_verified_at=None,
            updated_at=when,
        )
    if record.host_key_adopted_fingerprint is not None:
        raise ManagedBindingError(
            "binding_conflict", "job already used its one-time pin binding"
        )
    identity["host_key_sha256"] = pin
    digest = deployment_identity_binding_digest(identity)
    return replace(
        record,
        deployment_identity=identity,
        deployment_binding_digest=digest,
        host_key_adopted_fingerprint=pin,
        host_key_adopted_at=when,
        auth_verified=False,
        auth_verified_at=None,
        updated_at=when,
    )


def pending_host_key_binding_update(
    record: JobRecord,
    *,
    fingerprint: str,
    expected_identity: Mapping[str, object] | None = None,
    expected_cluster: str | None = None,
    now: float | None = None,
) -> dict[str, Any]:
    """Sanitized field update for the gateway operator binding flow.

    Contains no correlation token/comment and no client secret; persist the
    fields under ``JobStore.mutate_record`` with the expected revision.
    """
    bound = bind_pending_host_key(
        record,
        fingerprint=fingerprint,
        expected_identity=expected_identity,
        expected_cluster=expected_cluster,
        now=now,
    )
    return {
        "deployment_identity": dict(bound.deployment_identity),
        "deployment_binding_digest": bound.deployment_binding_digest,
        "host_key_adopted_fingerprint": bound.host_key_adopted_fingerprint,
        "host_key_adopted_at": bound.host_key_adopted_at,
        "auth_verified": bound.auth_verified,
        "auth_verified_at": bound.auth_verified_at,
        "updated_at": bound.updated_at,
    }


@dataclass(frozen=True)
class Admission:
    """Result of managed admission/dispatch checks (union by ``status``)."""

    status: Literal["replay", "reserved", "conflict", "denied", "retry"]
    record: JobRecord | None = None
    dispatch_token: str | None = None
    code: str | None = None
    retry_after: int | None = None


#: ``authorize_dispatch`` uses the same structured result shape.
DispatchDecision = Admission


@dataclass(frozen=True)
class RateDecision:
    allowed: bool
    retry_after: int | None
    bucket: str
    cost: int


@dataclass(frozen=True)
class PoolGuard:
    """Durable cross-process authority for one ``resource_pool``.

    Acquiring this guard always happens before any narrower target/job lock.
    It never wraps network I/O: callers release it before scheduler RPCs.
    """

    pool_id: str
    state_root: Path

    def __post_init__(self) -> None:
        if not isinstance(self.pool_id, str) or not self.pool_id.strip():
            raise JobError("pool_id must be a non-empty string")
        object.__setattr__(self, "state_root", Path(self.state_root))

    def hold(self) -> ContextManager[None]:
        return self._hold()

    @contextlib.contextmanager
    def _hold(self):
        store = JobStore(self.state_root)
        lock = store._acquire_pool_file_lock(self.pool_id)
        try:
            yield None
        finally:
            lock.release()


def operator_principal_allowed(snapshot: Any, principal: str) -> bool:
    """Whether ``principal`` may use a reserved operator shortcut.

    The reserved id is only privileged with an explicit admin identity: a
    configured client carrying ``admin = true`` (the config loader rejects a
    non-admin ``operator`` client), or the unconfigured internal
    pseudo-principal used by legitimate local cleanup paths.  A hand-built
    non-admin client entry named ``operator`` never qualifies by name alone.
    """
    if principal not in (OPERATOR_PRINCIPAL, OPERATOR_BUCKET, "@operator"):
        return False
    cfg = getattr(snapshot, "config", None)
    clients = getattr(cfg, "clients", None)
    if isinstance(clients, Mapping) and principal in clients:
        return getattr(clients[principal], "admin", False) is True
    return True


def _owner_bucket_for(snapshot: Any, principal: str, kind: str) -> str:
    # Only the reserved operator identity maps to the operator bucket.  An
    # administrator client with ``allow_all`` is still an ordinary creating
    # principal: charging its shared work to the operator bucket would exclude
    # it from that client's own pool resource limits.  Operator cleanup uses
    # the separate reserved rate-limit bucket and never needs a relabeled job.
    if operator_principal_allowed(snapshot, principal):
        return OPERATOR_BUCKET
    return principal


def _resource_totals(resources: Any) -> dict[str, int] | None:
    if resources is None:
        return None
    values: dict[str, int] = {}
    for name in ("nodes", "gpus", "cpus", "memory_mib"):
        value = getattr(resources, name, None)
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            return None
        values[name] = value
    return values


def _resource_values(resources: Any) -> dict[str, int] | None:
    values = _resource_totals(resources)
    if values is None or values["nodes"] < 1:
        return None
    return values


def _check_profile_caps(
    resources: dict[str, int],
    walltime_minutes: int,
    profile: Any,
) -> str | None:
    nodes = resources["nodes"]
    effective_max_nodes = profile.max_nodes
    allocation = getattr(profile, "allocation", None)
    allocation_max_nodes = getattr(allocation, "max_nodes", None)
    if allocation_max_nodes is not None:
        effective_max_nodes = min(effective_max_nodes, allocation_max_nodes)
    if nodes > effective_max_nodes:
        return "plan_invalid"
    if resources["gpus"] > profile.max_gpus_per_node * nodes:
        return "plan_invalid"
    if resources["cpus"] > profile.max_cpus_per_node * nodes:
        return "plan_invalid"
    if resources["memory_mib"] > profile.max_mem_mib_per_node * nodes:
        return "plan_invalid"
    if (
        not isinstance(walltime_minutes, int)
        or isinstance(walltime_minutes, bool)
        or walltime_minutes <= 0
        or walltime_minutes > profile.max_time_minutes
    ):
        return "plan_invalid"
    return None


def _canonical_v2_target(snapshot: Any, target: str) -> bool:
    """Whether ``target`` is a canonical config-v2 Slurm queue target."""
    target_policy = snapshot.targets.get(target)
    return bool(target_policy is not None and target_policy.queues)


def _preset_record_identity_valid(record: "JobRecord") -> bool:
    """Whether a record carries complete, well-formed schema-4 provenance."""
    if not isinstance(record, JobRecord):
        return False
    if record.schema_version not in (4, 5, 6, 7) or record.kind != "private":
        return False
    if not _valid_preset_selector(record.selector):
        return False
    if not _valid_preset_selector(record.preset_alias):
        return False
    if record.selector != record.preset_alias:
        return False
    if not _valid_preset_digest(record.preset_binding_digest):
        return False
    if not _valid_preset_digest(record.preset_lock_digest):
        return False
    chain = record.preset_parent_chain
    if not isinstance(chain, tuple) or not chain:
        return False
    if any(not _valid_preset_selector(item) for item in chain):
        return False
    if chain[-1] != record.preset_alias or len(set(chain)) != len(chain):
        return False
    if record.parameters:
        return False
    if not record.environment or not record.deployment_id:
        return False
    if not record.deployment_identity or not record.recipe_build_revision:
        return False
    if record.requested_selectors.get("target") != {
        "named": record.preset_alias
    }:
        return False
    identity = record.deployment_identity
    if "target" in identity and identity.get("target") != record.target:
        return False
    if (
        "deployment_id" in identity
        and identity.get("deployment_id") != record.deployment_id
    ):
        return False
    return True


def _preset_record_stored_target_identity_valid(record: "JobRecord") -> bool:
    """Whether stored schema-4 provenance proves the record's physical target.

    Used when the preset alias has been retargeted since the job was
    submitted: authorization must come from the frozen deployment identity,
    never from the alias's current target.  Minimal synthetic identities
    without a stored ``target`` are not accepted across a retarget.
    """
    if not _preset_record_identity_valid(record):
        return False
    identity = record.deployment_identity
    if not isinstance(identity, Mapping):
        return False
    stored_target = identity.get("target")
    if not isinstance(stored_target, str) or stored_target != record.target:
        return False
    deployment_id = identity.get("deployment_id")
    if (
        not isinstance(deployment_id, str)
        or not deployment_id
        or deployment_id != record.deployment_id
    ):
        return False
    if not deployment_id.startswith(record.target + "/queues/"):
        return False
    for key in ("queue", "environment", "partition"):
        if key in identity and identity.get(key) != getattr(record, key):
            return False
    return True


def _preset_recheck_code(
    snapshot: Any,
    *,
    principal: str,
    physical_target: str,
    kind: str,
    queue: str | None,
    partition: str | None,
    resources: Any,
    walltime_minutes: int,
    environment: str | None,
    association: Any = None,
    preset_alias: str | None = None,
    selector: str | None = None,
    preset_binding_digest: str | None = None,
    preset_lock_digest: str | None = None,
    preset_parent_chain: Sequence[str] | None = None,
) -> str | None:
    """Recheck one schema-4 preset job against the current frozen snapshot.

    Fixed-pair aliases are authorized by their own grant plus the physical
    anchor even when no direct queue entry exists; an explicit direct queue
    entry for that pair still constrains it.  Open aliases need the direct
    queue/environment grants for the selected pair.  Stored provenance must
    match the recomputed binding; nothing here charges a second slot.
    """
    from .presets import make_preset_binding
    from .slurm_policy import (
        QueueProfile,
        effective_queue_max_jobs,
        effective_target_max_jobs,
        empty_client_slurm_policy,
        environment_granted,
        environment_limit,
        queue_access,
        queue_visible,
    )

    if kind != "private":
        return "operation_denied"
    if not _valid_preset_selector(preset_alias) or not _valid_preset_selector(
        selector
    ):
        return "operation_denied"
    if selector != preset_alias:
        return "plan_mismatch"
    if not _valid_preset_digest(preset_binding_digest) or not _valid_preset_digest(
        preset_lock_digest
    ):
        return "operation_denied"
    chain = tuple(preset_parent_chain or ())
    if (
        not chain
        or any(not _valid_preset_selector(item) for item in chain)
        or chain[-1] != preset_alias
    ):
        return "plan_mismatch"
    presets = getattr(snapshot, "presets", None)
    if presets is None:
        return "operation_denied"
    definitions = getattr(presets, "definitions", {}) or {}
    resolved = definitions.get(preset_alias)
    if resolved is None:
        return "operation_denied"
    getter = getattr(presets, "get_grant", None)
    if callable(getter):
        grant = getter(principal, preset_alias)
    else:  # pragma: no cover - structural fallback for minimal test doubles
        grant = (getattr(presets, "grants", {}) or {}).get(
            (principal, preset_alias)
        )
    if grant is None or getattr(grant, "max_jobs", 0) <= 0:
        return "operation_denied"
    if resolved.target != physical_target:
        return "plan_mismatch"
    binding = make_preset_binding(resolved)
    if binding.binding_digest != preset_binding_digest:
        return "plan_mismatch"
    if binding.lock_digest != preset_lock_digest:
        return "plan_mismatch"
    if tuple(binding.parent_chain) != chain:
        return "plan_mismatch"
    cfg = snapshot.config
    target_cfg = cfg.targets.get(physical_target)
    client_cfg = cfg.clients.get(principal)
    target_policy = snapshot.targets.get(physical_target)
    if target_cfg is None or client_cfg is None or target_policy is None:
        return "operation_denied"
    client_policy = (
        snapshot.clients.get(principal) or empty_client_slurm_policy()
    )
    access = client_policy.access.get(physical_target)
    if access is None:
        return "operation_denied"
    if effective_target_max_jobs(client_policy, physical_target) <= 0:
        return "operation_denied"
    if queue is None or queue not in target_policy.queues:
        return "operation_denied"
    profile = target_policy.queues[queue]
    if not isinstance(profile, QueueProfile):
        return "operation_denied"
    if (
        not isinstance(environment, str)
        or not environment
        or environment not in profile.environments
    ):
        return "operation_denied"
    values = _resource_values(resources)
    if values is None:
        return "invalid_resources"
    fixed_pair = resolved.queue is not None and resolved.environment is not None
    entry = queue_access(client_policy, physical_target, queue)
    if fixed_pair:
        if queue != resolved.queue or environment != resolved.environment:
            return "plan_mismatch"
        if entry is not None:
            if not environment_granted(
                client_policy, physical_target, queue, environment
            ):
                return "operation_denied"
            if (
                effective_queue_max_jobs(client_policy, physical_target, queue)
                <= 0
            ):
                return "operation_denied"
    else:
        if resolved.queue is not None and queue != resolved.queue:
            return "plan_mismatch"
        if resolved.environment is not None and environment != resolved.environment:
            return "plan_mismatch"
        if entry is None or not queue_visible(
            snapshot, principal, physical_target, queue
        ):
            return "operation_denied"
        if not environment_granted(
            client_policy, physical_target, queue, environment
        ):
            return "operation_denied"
        if effective_queue_max_jobs(client_policy, physical_target, queue) <= 0:
            return "operation_denied"
    locks = dict(getattr(resolved, "locks", {}) or {})
    nodes = values["nodes"]
    if "allocation.nodes" in locks and nodes != locks["allocation.nodes"]:
        return "plan_mismatch"
    if "allocation.gpus-per-node" in locks:
        if (
            values["gpus"] % nodes != 0
            or values["gpus"] // nodes != locks["allocation.gpus-per-node"]
        ):
            return "plan_mismatch"
    if "allocation.cpus-per-node" in locks:
        if (
            values["cpus"] % nodes != 0
            or values["cpus"] // nodes != locks["allocation.cpus-per-node"]
        ):
            return "plan_mismatch"
    if "allocation.mem-per-node" in locks:
        if (
            values["memory_mib"] % nodes != 0
            or values["memory_mib"] // nodes
            != locks["allocation.mem-per-node"]
        ):
            return "plan_mismatch"
    if "slurm.sbatch.time" in locks:
        if walltime_minutes != locks["slurm.sbatch.time"]:
            return "plan_mismatch"
    if partition != profile.partition:
        return "plan_mismatch"
    if association is not None and association != profile.association:
        return "plan_mismatch"
    env_limit = environment_limit(client_policy, physical_target, environment)
    if env_limit is not None and env_limit <= 0:
        return "environment_quota_exceeded"
    caps_code = _check_profile_caps(values, walltime_minutes, profile)
    if caps_code:
        return caps_code
    return None


def preset_job_record_authorized(
    snapshot: Any,
    record: "JobRecord",
    *,
    principal: str,
    admin_control: bool = False,
    operation: str = "use",
) -> bool:
    """Authorize access to a schema-4 preset job by its stored identity.

    Owners keep access to their own already-persisted preset jobs after grant
    revocation (including cleanup/stop), without needing direct queue grants.
    A different client is denied unless explicit administrator cleanup is
    requested by an explicit ``admin=true`` principal with target access
    (administrators have target-level access to configured targets).
    Wildcard/allow_all never grants administration, and legacy records are
    never inferred to be preset jobs.
    """
    if not _preset_record_identity_valid(record):
        return False
    if not isinstance(principal, str) or not principal:
        return False
    target_meta = record.requested_selectors.get("target")
    if target_meta is not None and target_meta != {
        "named": record.selector
    }:
        return False
    presets = getattr(snapshot, "presets", None)
    definitions = getattr(presets, "definitions", {}) if presets else {}
    resolved = definitions.get(record.preset_alias)
    if resolved is not None and resolved.target != record.target:
        # The alias was retargeted after this job was created.  Keep the
        # stored job visible and cleanable for its owner/operator by trusting
        # only the frozen schema-4 deployment identity, never the new alias
        # target; this also rejects a sibling-target record masquerading as a
        # stored alias job.
        if not _preset_record_stored_target_identity_valid(record):
            return False
    if record.owner_client_id == principal:
        return True
    if not admin_control:
        return False
    cfg = getattr(snapshot, "config", None)
    targets = getattr(cfg, "targets", None) or {}
    clients = getattr(cfg, "clients", None) or {}
    if record.target not in targets:
        return False
    client_cfg = clients.get(principal)
    if client_cfg is None:
        # Only the unconfigured internal pseudo-principal keeps the global
        # operator shortcut.  A configured client (including one named
        # ``operator``) must pass its own target access check below.
        return operator_principal_allowed(snapshot, principal)
    if getattr(client_cfg, "admin", False) is not True:
        return False
    try:
        if client_cfg.may_access(record.target):
            return True
    except Exception:  # noqa: BLE001 - fail closed
        return False
    client_policy = (getattr(snapshot, "clients", {}) or {}).get(principal)
    if client_policy is not None and record.target in getattr(
        client_policy, "access", {}
    ):
        return True
    return False


def _recheck_grants_for_fields(
    snapshot: Any,
    *,
    principal: str,
    target: str,
    kind: str,
    queue: str | None,
    partition: str | None,
    resources: Any,
    walltime_minutes: int,
    root_mode: str | None = None,
    home: str | None = None,
    association: Any = None,
    environment: str | None = None,
    preset_alias: str | None = None,
    selector: str | None = None,
    preset_binding_digest: str | None = None,
    preset_lock_digest: str | None = None,
    preset_parent_chain: Sequence[str] | None = None,
) -> str | None:
    """Re-verify grants and hard caps under the durable pool guard."""
    from .slurm_policy import (
        QueueProfile,
        effective_queue_max_jobs,
        effective_target_max_jobs,
        environment_granted,
        environment_limit,
        queue_access,
        shared_create_granted,
        shared_use_granted,
    )

    cfg = snapshot.config
    target_cfg = cfg.targets.get(target)
    client_cfg = cfg.clients.get(principal)
    if target_cfg is None:
        return "not_found"
    policy = snapshot.targets.get(target)
    client_policy = snapshot.clients.get(principal)
    if policy is None or client_policy is None:
        return "operation_denied"
    access = client_policy.access.get(target)
    if client_cfg is None or (
        not client_cfg.may_access(target) and access is None
    ):
        return "operation_denied"
    values = _resource_values(resources)
    if values is None:
        return "invalid_resources"
    if not policy.queues:
        return "operation_denied"
    if preset_alias is not None:
        return _preset_recheck_code(
            snapshot,
            principal=principal,
            physical_target=target,
            kind=kind,
            queue=queue,
            partition=partition,
            resources=resources,
            walltime_minutes=walltime_minutes,
            environment=environment,
            association=association,
            preset_alias=preset_alias,
            selector=selector,
            preset_binding_digest=preset_binding_digest,
            preset_lock_digest=preset_lock_digest,
            preset_parent_chain=preset_parent_chain,
        )
    if access is None:
        return "operation_denied"
    if kind not in ("private", "shared"):
        return "invalid_request"
    if kind == "shared":
        shared_queue = policy.shared_queue
        if shared_queue is None or queue != shared_queue:
            return "operation_denied"
        if not shared_use_granted(client_policy, target, queue):
            return "operation_denied"
    if queue is None or queue not in policy.queues:
        return "not_found"
    profile = policy.queues[queue]
    if not isinstance(profile, QueueProfile):
        # Discovery-only stubs can never start or shared-create jobs.
        return "operation_denied"
    entry = queue_access(client_policy, target, queue)
    if entry is None:
        return "operation_denied"
    if (
        not isinstance(environment, str)
        or not environment
        or environment not in profile.environments
    ):
        return "operation_denied"
    if not environment_granted(
        client_policy, target, queue, environment
    ):
        return "operation_denied"
    if kind == "shared":
        if root_mode is not None or home is not None:
            return "invalid_request"
        if not shared_create_granted(
            client_policy, target, queue, client_cfg
        ):
            return "shared_create_denied"
        default_environment = profile.default_environment
        if default_environment is None and len(profile.environments) == 1:
            default_environment = next(iter(profile.environments))
        if environment != default_environment:
            return "operation_denied"
    elif kind == "private":
        if effective_target_max_jobs(client_policy, target) <= 0:
            return "job_limit_exceeded"
        if effective_queue_max_jobs(client_policy, target, queue) <= 0:
            return "queue_quota_exceeded"
        limit = environment_limit(client_policy, target, environment)
        if limit is not None and limit <= 0:
            return "environment_quota_exceeded"
    if partition != profile.partition:
        return "plan_mismatch"
    if association is not None and association != profile.association:
        return "plan_mismatch"
    caps_code = _check_profile_caps(values, walltime_minutes, profile)
    if caps_code:
        return caps_code
    return None


def _usage_of(records: Iterable[JobRecord]) -> dict[str, int]:
    usage = {
        "active_jobs": 0,
        "nodes": 0,
        "gpus": 0,
        "cpus": 0,
        "memory_mib": 0,
    }
    for record in records:
        # Every active pool record occupies an active-job slot even when its
        # schema-valid resource vector charges zero nodes, matching preview.
        usage["active_jobs"] += 1
        values = _resource_totals(record.resources)
        if values is None:
            continue
        for name in ("nodes", "gpus", "cpus", "memory_mib"):
            usage[name] += values[name]
    return usage


def _exceeds_usage(
    usage: Mapping[str, int],
    request: Mapping[str, int],
    limits: Any,
) -> str | None:
    checks = (
        ("active_jobs", 1, getattr(limits, "max_active_jobs", None)),
        ("nodes", request["nodes"], getattr(limits, "max_total_nodes", None)),
        ("gpus", request["gpus"], getattr(limits, "max_total_gpus", None)),
        ("cpus", request["cpus"], getattr(limits, "max_total_cpus", None)),
        (
            "memory_mib",
            request["memory_mib"],
            getattr(limits, "max_total_memory_mib", None),
        ),
    )
    for name, add, limit in checks:
        if limit is None:
            continue
        proposed = usage.get(name, 0) + add
        if limit == 0 and proposed == 0:
            continue
        if proposed > limit:
            return name
    return None

def _record_sandbox_generation(record: JobRecord) -> str | None:
    identity = getattr(record, "deployment_identity", None)
    if isinstance(identity, Mapping):
        generation = identity.get("generation")
        if isinstance(generation, str) and generation:
            return generation[7:] if generation.startswith("sha256:") else generation
    if isinstance(identity, Mapping):
        revision = identity.get("recipe_build_revision")
        if isinstance(revision, str) and revision:
            return revision[7:] if revision.startswith("sha256:") else revision
    revision = getattr(record, "recipe_build_revision", None)
    if isinstance(revision, str) and revision:
        return revision[7:] if revision.startswith("sha256:") else revision
    return None


def _record_is_fakeroot_apptainer(record: JobRecord) -> bool:
    identity = getattr(record, "deployment_identity", None)
    mapping = identity if isinstance(identity, Mapping) else {}
    root_mode = getattr(record, "root_mode", None)
    if root_mode is None:
        root_mode = mapping.get("root_mode")
    runtime = mapping.get("runtime")
    if root_mode is not None and root_mode != "fakeroot":
        return False
    if runtime is not None and runtime != "apptainer":
        return False
    return True


def _record_prepared_sandbox(record: JobRecord) -> bool:
    """True when the record is a read-only prepared-sandbox reader."""
    return bool(getattr(record, "prepared_sandbox", False))


@dataclass(frozen=True)
class _SandboxKeyAttrs:
    """Record-shaped attributes for the not-yet-persisted submission."""

    target: str
    kind: str
    owner_client_id: str | None
    queue: str | None
    environment: str | None
    recipe_build_revision: str | None = None


def _sandbox_key(
    record_attrs: Any,
) -> tuple[str, str, str | None, str | None, str | None, str | None]:
    """Persistent sandbox key, matching the ``_writer_counts`` grouping.

    The tuple is ``(target, kind, principal_or_none, queue, environment,
    generation_or_none)``.  Private records group by their client principal,
    shared records ignore it.  The generation comes from
    :func:`_record_sandbox_generation`; a ``None`` generation groups
    conservatively with every generation of the same prefix (see
    :func:`_sandbox_keys_conflict`).
    """
    kind_raw = getattr(record_attrs, "kind", None)
    kind = kind_raw if isinstance(kind_raw, str) else ""
    owner = getattr(record_attrs, "owner_client_id", None)
    principal: str | None = (
        owner
        if kind == "private" and isinstance(owner, str)
        else None
    )
    target_raw = getattr(record_attrs, "target", None)
    queue_raw = getattr(record_attrs, "queue", None)
    environment_raw = getattr(record_attrs, "environment", None)
    return (
        target_raw if isinstance(target_raw, str) else "",
        kind,
        principal,
        queue_raw if isinstance(queue_raw, str) else None,
        environment_raw if isinstance(environment_raw, str) else None,
        _record_sandbox_generation(record_attrs),
    )


def _sandbox_keys_conflict(
    left: tuple[str, str, str | None, str | None, str | None, str | None],
    right: tuple[str, str, str | None, str | None, str | None, str | None],
) -> bool:
    """Whether two sandbox keys name the same persistent sandbox."""
    if left[:5] != right[:5]:
        return False
    if left[5] is None or right[5] is None:
        return True
    return left[5] == right[5]


def _plan_is_fakeroot_apptainer(plan: Any) -> bool:
    """Incoming plan writes or reads a persistent fakeroot Apptainer sandbox."""
    root_mode = getattr(plan, "root_mode", None)
    runtime = getattr(plan, "runtime", None)
    if root_mode is not None and root_mode != "fakeroot":
        return False
    if runtime is not None and runtime != "apptainer":
        return False
    return True


ACTIVATION_CANCEL_MARKER = ":uncancelled_scheduler:"


def terminal_activation_cancel_pending(record: JobRecord) -> bool:
    """Whether a terminal record still charges quota for a live allocation."""
    if (
        record.state != TERMINAL
        or not record.charged
        or not isinstance(record.terminal_reason, str)
    ):
        return False
    return ACTIVATION_CANCEL_MARKER in record.terminal_reason


def _writer_counts(
    snapshot: Any,
    records: list[JobRecord],
    principal: str,
    target: str,
    *,
    queue: str | None,
    environment: str | None,
    writable_concurrency: int | None,
) -> dict[str, int]:
    """Conservative active/queued writer counts for persistent sandboxes.

    Counts active records sharing a private client/environment/generation
    sandbox (legacy records without generation are conservatively grouped
    together) and shared sandboxes globally across clients.  The visible
    report uses the busiest sandbox key.  Prepared-sandbox readers never
    write the sandbox and are excluded from writer counts.  Clean/non-Apptainer
    modes have no persistent sandbox writer and report zero.
    """
    if writable_concurrency is None:
        return {"active_writers": 0, "queued_writers": 0}
    scopes: dict[tuple[str, str | None, str | None, str | None], list[JobRecord]] = {}
    for record in records:
        if (
            record.state == TERMINAL
            and not terminal_activation_cancel_pending(record)
        ) or record.target != target:
            continue
        if queue is not None and getattr(record, "queue", None) != queue:
            continue
        if environment is not None and getattr(record, "environment", None) != environment:
            continue
        if not _record_is_fakeroot_apptainer(record):
            continue
        if _record_prepared_sandbox(record):
            continue
        if record.kind == "private":
            if record.owner_client_id != principal:
                continue
            scope: tuple[str, str | None, str | None, str | None] = (
                "private",
                principal,
                getattr(record, "queue", None),
                getattr(record, "environment", None),
            )
        elif record.kind == "shared":
            scope = (
                "shared",
                None,
                getattr(record, "queue", None),
                getattr(record, "environment", None),
            )
        else:
            continue
        scopes.setdefault(scope, []).append(record)
    active = 0
    for items in scopes.values():
        generations = [_record_sandbox_generation(item) for item in items]
        if any(generation is None for generation in generations):
            count = len(items)
        else:
            groups: dict[str, int] = {}
            for generation in generations:
                assert generation is not None
                groups[generation] = groups.get(generation, 0) + 1
            count = max(groups.values(), default=0)
        active = max(active, count)
    return {
        "active_writers": active,
        "queued_writers": max(0, active - int(writable_concurrency)),
    }


def _active_private_records(
    records: Iterable[JobRecord], principal: str, target: str
) -> list[JobRecord]:
    return [
        record
        for record in records
        if (record.state != TERMINAL or terminal_activation_cancel_pending(record))
        and record.kind == "private"
        and record.owner_client_id == principal
        and record.target == target
    ]


def usage_report(
    snapshot: Any,
    records: Iterable[JobRecord] | JobStoreSnapshot,
    principal: str,
    target: str,
) -> dict[str, Any]:
    """Sanitized per-principal quota usage for preview/status/CLI.

    ``records`` may be a :class:`JobStoreSnapshot`; an incomplete snapshot
    returns the sanitized unavailable shape and never numeric/zero capacity.
    Return shape::

        {
          "target": {"max_jobs", "effective_max_jobs", "used", "remaining",
                     "writable_concurrency", "active_writers",
                     "queued_writers"},
          "queues": {alias: {"max_jobs", "effective_max_jobs", "used",
                             "remaining", "runnable", "reasons",
                             "writable_concurrency", "active_writers",
                             "queued_writers"}},
          "environments": {name: {"limit", "used", "remaining",
                                  "writable_concurrency", "active_writers",
                                  "queued_writers"}},
        }

    Only private active records (pending/running/cancelling/uncertain) are
    counted in max_jobs usage; shared jobs count once in physical pool
    accounting and never in the displayed private counters.  Additive
    ``writable_concurrency`` is 1 for Apptainer fakeroot persistent sandboxes
    and null for clean/non-Apptainer modes; ``active_writers`` and
    ``queued_writers`` report the busiest shared/private sandbox key without
    changing max_jobs admission.  Hidden queue and environment names are
    never returned and no pins, protected paths or credentials are exposed.
    """
    from .slurm_policy import (
        QueueProfile,
        effective_queue_max_jobs,
        effective_target_max_jobs,
        empty_client_slurm_policy,
        environment_limit,
        queue_access,
        queue_runnable_reasons,
        queue_visible,
        writable_concurrency_for,
    )

    if isinstance(records, JobStoreSnapshot):
        if not records.complete:
            return unavailable_usage_report()
        records_list = list(records.records)
    else:
        records_list = list(records)
    cfg = snapshot.config
    target_cfg = cfg.targets.get(target)
    client_cfg = cfg.clients.get(principal)
    target_policy = snapshot.targets.get(target)
    client_policy = snapshot.clients.get(principal) or empty_client_slurm_policy()
    private_active = _active_private_records(records_list, principal, target)
    target_used = len(private_active)
    presets_policy = getattr(snapshot, "presets", None)
    has_presets = bool(
        presets_policy is not None
        and (
            getattr(presets_policy, "definitions", {})
            or getattr(presets_policy, "grants", {})
        )
    )

    def _preset_slots() -> dict[str, Any]:
        slots: dict[str, Any] = {}
        if not has_presets:
            return slots
        granted = []
        granted_for = getattr(presets_policy, "granted_for", None)
        if callable(granted_for):
            granted = list(granted_for(principal))
        else:  # pragma: no cover - structural fallback
            definitions = getattr(presets_policy, "definitions", {}) or {}
            grants = getattr(presets_policy, "grants", {}) or {}
            granted = [
                definitions[alias]
                for (client, alias) in sorted(grants)
                if client == principal and alias in definitions
            ]
        for resolved in granted:
            if getattr(resolved, "target", None) != target:
                continue
            alias = resolved.alias
            getter = getattr(presets_policy, "get_grant", None)
            if callable(getter):
                grant = getter(principal, alias)
            else:  # pragma: no cover
                grant = (getattr(presets_policy, "grants", {}) or {}).get(
                    (principal, alias)
                )
            if grant is None:
                continue
            used = sum(
                1
                for record in records_list
                if record.schema_version in (4, 5, 6, 7)
                and record.preset_alias == alias
                and record.kind == "private"
                and (
                    record.state != TERMINAL
                    or terminal_activation_cancel_pending(record)
                )
                and record.owner_client_id == principal
                and record.target == target
            )
            slots[alias] = {
                "alias": alias,
                "max_jobs": int(grant.max_jobs),
                "used": used,
                "remaining": max(0, int(grant.max_jobs) - used),
            }
        return {alias: slots[alias] for alias in sorted(slots)}

    def _empty(
        max_jobs: int = 0, effective: int = 0, *, used: int = 0
    ) -> dict[str, Any]:
        result = {
            "target": {
                "max_jobs": int(max_jobs),
                "effective_max_jobs": int(effective),
                "used": int(used),
                "remaining": max(0, int(effective) - int(used)),
                "writable_concurrency": None,
                "active_writers": 0,
                "queued_writers": 0,
            },
            "queues": {},
            "environments": {},
        }
        if has_presets:
            result["preset_slots"] = {}
        return result

    if target_cfg is None or client_cfg is None:
        return _empty()
    access = client_policy.access.get(target)
    if not client_cfg.may_access(target) and access is None:
        return _empty()
    blocking_reasons = {
        "missing_queue_grant",
        "no_environments_granted",
        "stub_not_runnable",
        "max_jobs_zero",
    }
    if access is not None:
        effective = effective_target_max_jobs(client_policy, target)
        queues_report: dict[str, Any] = {}
        usable_envs: set[str] = set()
        if target_policy is not None:
            for queue_name in sorted(target_policy.queues):
                if not queue_visible(snapshot, principal, target, queue_name):
                    continue
                profile = target_policy.queues[queue_name]
                entry = queue_access(client_policy, target, queue_name)
                if entry is None:
                    continue
                queue_used = sum(
                    1 for record in private_active if record.queue == queue_name
                )
                queue_effective = effective_queue_max_jobs(
                    client_policy, target, queue_name
                )
                reasons = queue_runnable_reasons(
                    target_policy, client_policy, target, queue_name, client_cfg
                )
                queue_concurrency = None
                if isinstance(profile, QueueProfile):
                    for env_candidate in sorted(profile.environments):
                        if (
                            env_candidate in entry.environments
                            and writable_concurrency_for(
                                snapshot,
                                target,
                                queue_name,
                                env_candidate,
                            )
                            == 1
                        ):
                            queue_concurrency = 1
                            break
                queue_writers = _writer_counts(
                    snapshot,
                    records_list,
                    principal,
                    target,
                    queue=queue_name,
                    environment=None,
                    writable_concurrency=queue_concurrency,
                )
                queues_report[queue_name] = {
                    "max_jobs": entry.max_jobs,
                    "effective_max_jobs": queue_effective,
                    "used": queue_used,
                    "remaining": max(0, queue_effective - queue_used),
                    "runnable": not any(
                        reason in blocking_reasons for reason in reasons
                    ),
                    "reasons": list(reasons),
                    "writable_concurrency": queue_concurrency,
                    "active_writers": queue_writers["active_writers"],
                    "queued_writers": queue_writers["queued_writers"],
                }
                if isinstance(profile, QueueProfile):
                    usable_envs.update(
                        set(entry.environments) & set(profile.environments)
                    )
        environments_report: dict[str, Any] = {}
        for env_name in sorted(access.environment_limits):
            if env_name not in usable_envs:
                continue
            limit = environment_limit(client_policy, target, env_name)
            if limit is None:
                continue
            env_used = sum(
                1
                for record in private_active
                if record.environment == env_name
            )
            env_concurrency = None
            if target_policy is not None:
                for queue_name in sorted(target_policy.queues):
                    if not queue_visible(snapshot, principal, target, queue_name):
                        continue
                    queue_entry = queue_access(client_policy, target, queue_name)
                    if queue_entry is None or env_name not in queue_entry.environments:
                        continue
                    profile = target_policy.queues[queue_name]
                    if (
                        isinstance(profile, QueueProfile)
                        and env_name in profile.environments
                        and writable_concurrency_for(
                            snapshot, target, queue_name, env_name
                        )
                        == 1
                    ):
                        env_concurrency = 1
                        break
            env_writers = _writer_counts(
                snapshot,
                records_list,
                principal,
                target,
                queue=None,
                environment=env_name,
                writable_concurrency=env_concurrency,
            )
            environments_report[env_name] = {
                "limit": int(limit),
                "used": env_used,
                "remaining": max(0, int(limit) - env_used),
                "writable_concurrency": env_concurrency,
                "active_writers": env_writers["active_writers"],
                "queued_writers": env_writers["queued_writers"],
            }
        target_concurrency = (
            1
            if any(
                item.get("writable_concurrency") == 1
                for item in queues_report.values()
            )
            else None
        )
        target_writers = _writer_counts(
            snapshot,
            records_list,
            principal,
            target,
            queue=None,
            environment=None,
            writable_concurrency=target_concurrency,
        )
        report = {
            "target": {
                "max_jobs": int(access.max_jobs),
                "effective_max_jobs": int(effective),
                "used": target_used,
                "remaining": max(0, int(effective) - target_used),
                "writable_concurrency": target_concurrency,
                "active_writers": target_writers["active_writers"],
                "queued_writers": target_writers["queued_writers"],
            },
            "queues": queues_report,
            "environments": environments_report,
        }
        if has_presets:
            report["preset_slots"] = _preset_slots()
        return report
    # Legacy non-policy target report: base upstream job limit only; queue
    # grants and queue limits are config v2 access-tree features.
    max_jobs = int(client_cfg.job_limit(target))
    legacy_concurrency = writable_concurrency_for(
        snapshot, target, None, None
    )
    legacy_writers = _writer_counts(
        snapshot,
        records_list,
        principal,
        target,
        queue=None,
        environment=None,
        writable_concurrency=legacy_concurrency,
    )
    report = {
        "target": {
            "max_jobs": max_jobs,
            "effective_max_jobs": max_jobs,
            "used": target_used,
            "remaining": max(0, max_jobs - target_used),
            "writable_concurrency": legacy_concurrency,
            "active_writers": legacy_writers["active_writers"],
            "queued_writers": legacy_writers["queued_writers"],
        },
        "queues": {},
        "environments": {},
    }
    if has_presets:
        report["preset_slots"] = _preset_slots()
    return report



# ---------------------------------------------------------------------------
# Durable store
# ---------------------------------------------------------------------------

_JOB_FILES = frozenset(
    {
        "job.json",
        "submission.json",
        "scheduler.json",
        "settings.env",
        "ready.json",
        "relay.json",
        "terminal.json",
    }
)

LOCK_FILE = "job.lock"


def _boot_id() -> str:
    try:
        return Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip()
    except OSError:
        return ""


def _proc_start_ticks(pid: int) -> int | None:
    """Return field 22 (starttime) from ``/proc/<pid>/stat`` when available."""
    try:
        raw = Path(f"/proc/{pid}/stat").read_bytes()
    except OSError:
        return None
    # The process comm field is user-controlled and may contain non-ASCII
    # bytes; decoding with replacement keeps numeric fields parseable without
    # aborting lock staleness detection.
    text = raw.decode("ascii", errors="replace")
    try:
        tail = text.rsplit(")", 1)[1].split()
        # tail[0] is field 3 (state); starttime is field 22.
        return int(tail[19])
    except (IndexError, ValueError):
        return None


def _pid_alive(pid: int) -> bool:
    if (
        not isinstance(pid, int)
        or isinstance(pid, bool)
        or pid <= 0
        or pid > 2**31 - 1
    ):
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except (OSError, OverflowError, ValueError):
        return False
    return True


def _owner_payload(
    *, lease_seconds: float, identity: str | None = None
) -> dict[str, Any]:
    pid = os.getpid()
    now = _now()
    payload = {
        "host": socket.gethostname(),
        "boot_id": _boot_id(),
        "pid": pid,
        "start_ticks": _proc_start_ticks(pid),
        "lease_until": now + float(lease_seconds),
        "created_at": now,
        "token": uuid.uuid4().hex,
    }
    if identity is not None:
        payload["identity"] = identity
    return payload


@contextlib.contextmanager
def _lock_guard(path: Path):
    """Serialize lock ownership transitions with a persistent flock guard.

    The guard file is never unlinked.  Every mutate/check/unlink transition
    (acquire, renew, release, stale cleanup) takes this exclusive lock so an
    observed token/inode cannot be replaced before the follow-up action.
    """
    guard = path.with_name(f".{path.name}.guard")
    flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_CLOEXEC", 0)
    fd = os.open(guard, flags, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)


class _FileLock:
    """An acquired O_EXCL lock; renew/release are token+inode fenced."""

    def __init__(
        self,
        path: Path,
        owner: dict[str, Any],
        *,
        stat: os.stat_result | None = None,
    ) -> None:
        self.path = path
        self.owner = owner
        self._stat = (
            (stat.st_dev, stat.st_ino) if stat is not None else None
        )
        self._released = False
        self._state_lock = threading.RLock()
        self._renew_stop = threading.Event()
        self._renew_thread: threading.Thread | None = None

    def _current_instance_locked(self) -> os.stat_result | None:
        """Return the lock stat only while this exact lock still owns the path."""
        try:
            current_stat = os.lstat(self.path)
        except OSError:
            return None
        identity = (current_stat.st_dev, current_stat.st_ino)
        if self._stat is not None and identity != self._stat:
            return None
        status, payload, _stat = JobStore._inspect_lock_file(self.path)
        if status != "ok" or payload is None:
            return None
        if payload.get("token") != self.owner.get("token"):
            return None
        return current_stat

    def start_renewal(
        self,
        *,
        lease_seconds: float = 60.0,
        interval: float | None = None,
        stop_event: threading.Event | None = None,
    ) -> None:
        """Keep the durable lease alive while a long operation holds the lock."""
        with self._state_lock:
            if self._released:
                raise JobError("cannot renew a released lock")
            if self._renew_thread is not None:
                return
            wait = (
                max(0.05, float(lease_seconds) / 3.0)
                if interval is None
                else max(0.01, float(interval))
            )
            stop = self._renew_stop if stop_event is None else stop_event
            self._renew_stop = stop

            def _loop() -> None:
                while not stop.wait(wait):
                    try:
                        self.renew(lease_seconds)
                    except JobError:
                        return
                    except OSError:
                        continue
                    except Exception:  # noqa: BLE001 - never crash a daemon
                        return

            thread = threading.Thread(
                target=_loop,
                name="computemcp-lock-renew",
                daemon=True,
            )
            self._renew_thread = thread
            thread.start()

    def renew(self, lease_seconds: float = 60.0) -> None:
        with self._state_lock:
            if self._released:
                raise JobError("cannot renew a released lock")
            if not self.path.parent.is_dir():
                self._released = True
                raise JobError("lock ownership lost")
            with _lock_guard(self.path):
                if self._current_instance_locked() is None:
                    self._released = True
                    raise JobError("lock ownership lost")
                owner = dict(self.owner)
                owner["lease_until"] = _now() + float(lease_seconds)
                _atomic_write_bytes(
                    self.path, json.dumps(owner).encode("utf-8")
                )
                try:
                    new_stat = os.lstat(self.path)
                except OSError:
                    self._released = True
                    raise JobError("lock ownership lost") from None
                self._stat = (new_stat.st_dev, new_stat.st_ino)
                self.owner = owner

    def release(self) -> None:
        with self._state_lock:
            self._renew_stop.set()
            if self._released:
                return
            self._released = True
            thread = self._renew_thread
            if not self.path.parent.is_dir():
                return
            with contextlib.suppress(OSError):
                with _lock_guard(self.path):
                    if self._current_instance_locked() is None:
                        return
                    os.unlink(self.path)
                    _fsync_dir(self.path.parent)
        if (
            thread is not None
            and thread is not threading.current_thread()
        ):
            thread.join(timeout=1.0)

    def __enter__(self) -> "_FileLock":
        return self

    def __exit__(self, *_exc: object) -> None:
        self.release()


@dataclass(frozen=True)
class StoreScanError:
    """Sanitized description of one unreadable/invalid job state entry.

    ``target``/``pool_id`` are populated only when they survive in the
    damaged record or its durable ``submission.json`` sidecar; unknown scope
    remains fail-closed for every pool.
    """

    job_id: str
    code: str
    target: str | None = None
    pool_id: str | None = None


def store_scan_error_blocks(
    error: StoreScanError,
    *,
    target: str | None = None,
    pool_id: str | None = None,
    pool_members: Iterable[str] = (),
) -> bool:
    """Return whether *error* must fail closed for the requested scope."""
    members = set(pool_members)
    if error.target is None and error.pool_id is None:
        return True
    if target is not None and error.target == target:
        return True
    if error.target is not None and error.target in members:
        return True
    if pool_id is None:
        # No pool context: a known different target is unrelated; an entry
        # whose target is unknown remains fail-closed.
        return error.target is None
    if error.pool_id is not None:
        return error.pool_id == pool_id
    return False


@dataclass(frozen=True)
class JobStoreSnapshot:
    """One coherent validated scan of the durable job store."""

    records: tuple[JobRecord, ...]
    errors: tuple[StoreScanError, ...]

    @property
    def complete(self) -> bool:
        return not self.errors

    def blocking_errors(
        self,
        *,
        target: str | None = None,
        pool_id: str | None = None,
        pool_members: Iterable[str] = (),
    ) -> tuple[StoreScanError, ...]:
        return tuple(
            error
            for error in self.errors
            if store_scan_error_blocks(
                error,
                target=target,
                pool_id=pool_id,
                pool_members=pool_members,
            )
        )

    def require_complete(self) -> tuple[JobRecord, ...]:
        if self.errors:
            raise JobStateUnavailable("state_corrupt", errors=self.errors)
        return self.records


@dataclass(frozen=True)
class RecordUpdate:
    """Result of a guarded compare-and-set record mutation."""

    applied: bool
    record: JobRecord
    conflict: bool = False


class _ScanFailure(Exception):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def _read_job_payload(path: Path) -> dict[str, Any]:
    """Read one ``job.json`` and classify failures with sanitized codes."""
    try:
        with open(path, "r", encoding="utf-8") as handle:
            payload = json.load(handle)
    except FileNotFoundError:
        raise _ScanFailure("missing_state") from None
    except PermissionError:
        raise _ScanFailure("unreadable") from None
    except (OSError, UnicodeError):
        raise _ScanFailure("unreadable") from None
    except ValueError:
        raise _ScanFailure("invalid_json") from None
    if not isinstance(payload, dict):
        raise _ScanFailure("invalid_json")
    return payload


def _immutable_record_identity(record: JobRecord) -> tuple[Any, ...]:
    return (
        record.job_id,
        record.target,
        record.owner_client_id,
        record.kind,
        record.correlation_token,
        record.deployment_id,
        record.selector,
        record.preset_alias,
        record.preset_binding_digest,
        record.preset_lock_digest,
        record.preset_parent_chain,
        record.data_handles,
        record.data_mounts,
        record.data_audience,
        record.data_audience_grants,
        record.data_plan_digest,
    )


def unavailable_usage_report(code: str = "state_corrupt") -> dict[str, Any]:
    """Sanitized unavailable report: never numeric/zero remaining capacity."""
    return {"unavailable": True, "code": code}


def _sanitized_scope_value(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    text = value.strip()
    if not text or len(text) > 256:
        return None
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in text):
        return None
    return text


def _stored_scope(
    payload: object, job_dir: Path
) -> tuple[str | None, str | None]:
    target = None
    pool_id = None
    if isinstance(payload, Mapping):
        target = _sanitized_scope_value(payload.get("target"))
        pool_id = _sanitized_scope_value(payload.get("pool_id"))
    if target is None or pool_id is None:
        submission = _read_json(job_dir / "submission.json")
        if isinstance(submission, Mapping):
            if target is None:
                target = _sanitized_scope_value(submission.get("target"))
            if pool_id is None:
                pool_id = _sanitized_scope_value(submission.get("pool_id"))
    return target, pool_id


#: Orphaned staging directories older than this are removed during scans.
_STAGING_TMP_MAX_AGE_SECONDS = 3600.0


class JobStore:
    """Crash-consistent, filesystem-backed job records under a state root.

    ``state_root`` is the provisioner's ``$COMPUTEMCP_STATE_DIR`` (normally
    ``$STORAGE_ROOT/$SYSTEM/state``); jobs live under ``<state_root>/jobs``.
    """

    def __init__(
        self,
        state_root: str | os.PathLike[str],
        *,
        rate_limiter: "RateLimiter | None" = None,
    ) -> None:
        self.state_root = Path(state_root)
        self.jobs_dir = self.state_root / "jobs"
        self.locks_dir = self.jobs_dir / ".locks"
        self.last_scan_errors: list[tuple[str, str]] = []
        self._rate_limiter = rate_limiter
        self._ensure_dir(self.state_root)
        self._ensure_dir(self.jobs_dir)

    @property
    def rate_limiter(self) -> "RateLimiter":
        if self._rate_limiter is None:
            self._rate_limiter = RateLimiter(self.state_root)
        return self._rate_limiter

    # -- paths --------------------------------------------------------------

    @staticmethod
    def _ensure_dir(path: Path) -> None:
        path.mkdir(parents=True, exist_ok=True, mode=0o700)
        with contextlib.suppress(OSError):
            os.chmod(path, 0o700)

    def job_dir(self, job_id: str) -> Path:
        validate_job_id(job_id)
        path = self.jobs_dir / job_id
        # Defence in depth: a validated id cannot escape, but prove it.
        try:
            resolved = path.resolve()
            resolved.relative_to(self.jobs_dir.resolve())
        except (ValueError, OSError) as exc:  # pragma: no cover - defensive
            raise InvalidJobId(job_id) from exc
        return path

    def _file(self, job_id: str, name: str) -> Path:
        if name not in _JOB_FILES:
            raise JobError(f"unknown job file: {name!r}")
        return self.job_dir(job_id) / name

    def ensure_job_dir(self, job_id: str) -> Path:
        path = self.job_dir(job_id)
        self._ensure_dir(path)
        return path

    # -- records ------------------------------------------------------------

    def save_record(self, record: JobRecord, *, now: float | None = None) -> JobRecord:
        if now is not None:
            record.updated_at = now
        self.ensure_job_dir(record.job_id)
        _atomic_write_json(self._file(record.job_id, "job.json"), record.to_dict())
        return record

    def save_new_job(
        self,
        record: JobRecord,
        *,
        settings: Mapping[str, Any] | None = None,
        submission: Mapping[str, Any] | None = None,
    ) -> JobRecord:
        """Stage a new job directory and publish it atomically.

        Nothing becomes visible under ``jobs/<job_id>/`` until ``job.json``
        is complete; a failure removes the ignored staging directory.
        """
        job_id = record.job_id
        destination = self.job_dir(job_id)
        tmp_dir = self.jobs_dir / f".tmp-{job_id}-{uuid.uuid4().hex}"
        self._ensure_dir(tmp_dir)
        try:
            if settings:
                _atomic_write_bytes(
                    tmp_dir / "settings.env", self._settings_bytes(settings)
                )
            if submission is not None:
                _atomic_write_json(tmp_dir / "submission.json", dict(submission))
            _atomic_write_json(tmp_dir / "job.json", record.to_dict())
            os.rename(tmp_dir, destination)
            _fsync_dir(self.jobs_dir)
        except BaseException:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            raise
        return record

    def load_record(self, job_id: str) -> JobRecord:
        path = self._file(job_id, "job.json")
        payload = _read_json(path)
        if payload is None:
            raise JobNotFound(job_id)
        return JobRecord.from_dict(payload)

    def try_load_record(self, job_id: str) -> JobRecord | None:
        try:
            return self.load_record(job_id)
        except (JobNotFound, JobError, OSError):
            return None

    def snapshot(self) -> JobStoreSnapshot:
        """Read the store once into a validated, all-or-nothing snapshot.

        Invalid/missing/malformed/unreadable job directories are reported with
        sanitized codes; callers must not treat a partial record tuple as zero
        usage.  ``last_scan_errors`` remains a compatibility mirror only.
        """
        records: list[JobRecord] = []
        errors: list[StoreScanError] = []
        try:
            if self.jobs_dir.is_dir():
                entries = list(os.scandir(self.jobs_dir))
            else:
                entries = []
        except OSError:
            entries = []
            errors.append(StoreScanError(job_id="", code="unreadable"))
        current = time.time()
        for entry in entries:
            if entry.name.startswith(".tmp-"):
                try:
                    if (
                        entry.is_dir(follow_symlinks=False)
                        and current
                        - entry.stat(follow_symlinks=False).st_mtime
                        >= _STAGING_TMP_MAX_AGE_SECONDS
                    ):
                        shutil.rmtree(entry.path, ignore_errors=True)
                except OSError:
                    pass
                continue
            if not _JOB_ID_RE.match(entry.name):
                continue
            job_dir = Path(entry.path)
            try:
                is_dir = entry.is_dir(follow_symlinks=False)
            except OSError:
                errors.append(StoreScanError(entry.name, "unreadable"))
                continue
            if not is_dir:
                errors.append(StoreScanError(entry.name, "unreadable"))
                continue
            try:
                payload = _read_job_payload(job_dir / "job.json")
            except _ScanFailure as exc:
                scope_target, scope_pool = _stored_scope(None, job_dir)
                errors.append(
                    StoreScanError(
                        entry.name,
                        exc.code,
                        target=scope_target,
                        pool_id=scope_pool,
                    )
                )
                continue
            except Exception:  # noqa: BLE001 - sanitize every read failure
                scope_target, scope_pool = _stored_scope(None, job_dir)
                errors.append(
                    StoreScanError(
                        entry.name,
                        "unreadable",
                        target=scope_target,
                        pool_id=scope_pool,
                    )
                )
                continue
            try:
                records.append(JobRecord.from_dict(payload))
            except Exception:  # noqa: BLE001 - malformed/invalid record schema
                scope_target, scope_pool = _stored_scope(payload, job_dir)
                errors.append(
                    StoreScanError(
                        entry.name,
                        "invalid_record",
                        target=scope_target,
                        pool_id=scope_pool,
                    )
                )
        records.sort(key=lambda item: item.created_at)
        errors.sort(key=lambda item: (item.job_id, item.code))
        snapshot = JobStoreSnapshot(tuple(records), tuple(errors))
        self.last_scan_errors = [(item.job_id, item.code) for item in errors]
        return snapshot

    def scan(self) -> list[JobRecord]:
        """Compatibility wrapper returning valid records from one snapshot."""
        return list(self.snapshot().records)

    def list_jobs(self) -> list[JobRecord]:
        return self.scan()

    def prune_staging_dirs(
        self,
        *,
        now: float | None = None,
        max_age_seconds: float = _STAGING_TMP_MAX_AGE_SECONDS,
    ) -> int:
        """Remove stale ``.tmp-*`` publication directories from a hard crash."""
        if not self.jobs_dir.is_dir():
            return 0
        current = time.time() if now is None else float(now)
        removed = 0
        try:
            entries = list(os.scandir(self.jobs_dir))
        except OSError:
            return 0
        for entry in entries:
            if not entry.name.startswith(".tmp-"):
                continue
            try:
                if not entry.is_dir(follow_symlinks=False):
                    continue
                mtime = entry.stat(follow_symlinks=False).st_mtime
            except OSError:
                continue
            if current - mtime < max_age_seconds:
                continue
            shutil.rmtree(entry.path, ignore_errors=True)
            if not Path(entry.path).exists():
                removed += 1
        if removed:
            _fsync_dir(self.jobs_dir)
        return removed

    def find_by_scheduler_id(
        self,
        slurm_job_id: object,
        *,
        target: str | None = None,
        cluster: str | None = None,
    ) -> JobRecord | None:
        """Resolve a legacy numeric scheduler id, strictly target-scoped.

        Never first-matches across targets or terminal history: the target is
        mandatory and any ambiguity (zero/multiple matching records) is
        refused with :class:`AmbiguousJobMatch` (missing returns ``None``).
        """
        if not _is_plain_scheduler_id(slurm_job_id):
            raise AmbiguousJobMatch(slurm_job_id, target)
        if not isinstance(target, str) or not target:
            raise JobError("legacy scheduler id lookup requires a target scope")
        wanted = str(slurm_job_id).strip()
        snapshot = self.snapshot()
        if not snapshot.complete:
            raise JobStateUnavailable("state_corrupt", errors=snapshot.errors)
        matches = [
            record
            for record in snapshot.records
            if record.slurm_job_id == wanted
            and record.target == target
            and (cluster is None or record.cluster == cluster)
        ]
        if not matches:
            return None
        if len(matches) != 1:
            raise AmbiguousJobMatch(slurm_job_id, target)
        return matches[0]

    def resolve_job_reference(
        self,
        job_reference: JobRecord | str,
        *,
        target: str | None = None,
        cluster: str | None = None,
    ) -> JobRecord:
        """Resolve an exact JobRecord/managed job id, or a scoped numeric id."""
        if isinstance(job_reference, JobRecord):
            record = job_reference
        elif isinstance(job_reference, str):
            text = job_reference.strip()
            if not text:
                raise InvalidJobId(job_reference)
            if _JOB_ID_RE.match(text):
                record = self.load_record(text)
            elif _is_plain_scheduler_id(text):
                record = self.find_by_scheduler_id(
                    text, target=target, cluster=cluster
                )
                if record is None:
                    raise JobNotFound(text)
                return record
            else:
                raise AmbiguousJobMatch(job_reference, target)
        else:
            raise InvalidJobId(job_reference)
        if target is not None and record.target != target:
            raise ManagedBindingError("target_mismatch", "record target mismatch")
        if cluster is not None:
            if record.cluster is None or record.cluster != cluster:
                raise ManagedBindingError("cluster_mismatch", "record cluster mismatch")
        return record

    def mutate_record(
        self,
        job_id: str,
        *,
        expected_revision: int | None,
        mutate: Callable[[JobRecord], JobRecord | None],
        now: float | None = None,
    ) -> RecordUpdate:
        """Guarded compare-and-set mutation of one durable record.

        The pool guard (when pooled) is acquired before the per-job lock; no
        scheduler/network I/O ever runs while either lock is held by the
        manager.  A stale revision returns ``conflict=True`` without writing.
        """
        validate_job_id(job_id)
        outer = self.load_record(job_id)
        when = _now() if now is None else float(now)
        with self._record_guard(outer):
            current = self.load_record(job_id)
            if (
                expected_revision is not None
                and current.revision != expected_revision
            ):
                return RecordUpdate(applied=False, record=current, conflict=True)
            before_identity = _immutable_record_identity(current)
            old_revision = current.revision
            result = mutate(current)
            if result is None:
                return RecordUpdate(applied=False, record=current)
            if not isinstance(result, JobRecord):
                raise JobError("record mutator must return a JobRecord or None")
            if result.job_id != job_id:
                raise JobError("record mutator changed the job id")
            if _immutable_record_identity(result) != before_identity:
                raise JobError("record mutator changed immutable job identity")
            result.revision = old_revision + 1
            result.updated_at = when
            self.save_record(result)
            return RecordUpdate(applied=True, record=result)

    def iter_job_ids(self) -> Iterable[str]:
        for record in self.scan():
            yield record.job_id

    def find_by_request_id(
        self, request_id: str, owner_client_id: str | None = None
    ) -> JobRecord | None:
        """Return a record carrying ``request_id``, optionally owner-scoped.

        Submission paths must pass ``owner_client_id``: two clients may use
        the same idempotency key, and a caller must never observe another
        client's job through a request-id replay.  ``None`` is an
        administrative scan and returns the first match.
        """
        for record in self.scan():
            if record.request_id != request_id:
                continue
            if (
                owner_client_id is not None
                and record.owner_client_id != owner_client_id
            ):
                continue
            return record
        return None

    # -- per-job auxiliary files -------------------------------------------

    def _write_json(self, job_id: str, name: str, payload: Mapping[str, Any]) -> None:
        self.ensure_job_dir(job_id)
        _atomic_write_json(self._file(job_id, name), dict(payload))

    def _read_json(self, job_id: str, name: str) -> dict[str, Any] | None:
        return _read_json(self._file(job_id, name))

    def save_submission(self, job_id: str, payload: Mapping[str, Any]) -> None:
        self._write_json(job_id, "submission.json", payload)

    def load_submission(self, job_id: str) -> dict[str, Any] | None:
        return self._read_json(job_id, "submission.json")

    def save_scheduler(self, job_id: str, payload: Mapping[str, Any]) -> None:
        self._write_json(job_id, "scheduler.json", payload)

    def load_scheduler(self, job_id: str) -> dict[str, Any] | None:
        return self._read_json(job_id, "scheduler.json")

    def write_settings(self, job_id: str, settings: Mapping[str, Any]) -> None:
        """Write ``settings.env`` in ``KEY=VALUE`` form, atomically."""
        self.ensure_job_dir(job_id)
        _atomic_write_bytes(
            self._file(job_id, "settings.env"), self._settings_bytes(settings)
        )

    def read_settings(self, job_id: str) -> str | None:
        path = self._file(job_id, "settings.env")
        try:
            return path.read_text(encoding="utf-8")
        except FileNotFoundError:
            return None

    def save_ready(self, job_id: str, payload: Mapping[str, Any]) -> None:
        self._write_json(job_id, "ready.json", payload)

    def load_ready(self, job_id: str) -> dict[str, Any] | None:
        return self._read_json(job_id, "ready.json")

    def clear_ready(self, job_id: str) -> None:
        """Remove persisted readiness endpoint artifacts for *job_id*."""
        removed = False
        for name in ("ready.json", "relay.json"):
            try:
                self._file(job_id, name).unlink()
            except FileNotFoundError:
                continue
            removed = True
        if removed:
            _fsync_dir(self.job_dir(job_id))

    def reset_reopened_terminal_readiness(self, record: JobRecord) -> None:
        """Discard readiness/auth state from a terminal record being reopened."""
        record.node = None
        record.container_endpoint = None
        record.relay_endpoint = None
        record.relay_host = None
        record.relay_port = None
        record.relay_pid = None
        record.ready_at = None
        record.auth_verified = False
        record.auth_verified_at = None
        record.scheduler_running_at = None
        record.generation += 1
        self.clear_ready(record.job_id)

    def save_relay(self, job_id: str, payload: Mapping[str, Any]) -> None:
        self._write_json(job_id, "relay.json", payload)

    def load_relay(self, job_id: str) -> dict[str, Any] | None:
        return self._read_json(job_id, "relay.json")

    def save_terminal(self, job_id: str, payload: Mapping[str, Any]) -> None:
        self._write_json(job_id, "terminal.json", payload)
        self._mirror_cluster_terminal_marker(job_id, payload)

    def _mirror_cluster_terminal_marker(
        self, job_id: str, payload: Mapping[str, Any]
    ) -> None:
        """Best-effort mirror of terminal evidence for the sandbox backstop.

        The shell ``sandbox-marker`` pruning reads
        ``<storage>/<system>/state/jobs/<job_id>/terminal.json`` from shared
        storage, while the durable gateway state root is local to the gateway.
        When the gateway host can see that existing cluster-side per-job state
        directory (for example the single-host live stack), mirror the
        terminal evidence there.  When the directory is absent, symlinked or
        unwritable this is a no-op: the login helper OBSERVE writer and the
        managed job shell cleanup provide the marker on shared storage.  This
        never touches any sandbox ``.writer`` marker.
        """
        try:
            record = self.try_load_record(job_id)
            if record is None:
                return
            state_dir = _cluster_terminal_state_dir(record)
            if state_dir is None:
                return
            if os.path.islink(state_dir) or not os.path.isdir(state_dir):
                return
            if os.path.realpath(state_dir) != state_dir:
                return
            target = os.path.join(state_dir, "terminal.json")
            if os.path.islink(target):
                return
            mirror = dict(payload)
            mirror.setdefault("job_id", job_id)
            mirror["marker_source"] = "gateway:job-store"
            document = (
                json.dumps(mirror, sort_keys=True, indent=2, default=str)
                + "\n"
            ).encode("utf-8")
            tmp = os.path.join(
                state_dir,
                f".terminal.json.tmp-{os.getpid()}-{uuid.uuid4().hex}",
            )
            fd = os.open(
                tmp,
                os.O_CREAT
                | os.O_EXCL
                | os.O_WRONLY
                | getattr(os, "O_NOFOLLOW", 0),
                0o600,
            )
            try:
                _write_all(fd, document)
                os.fsync(fd)
            except BaseException:
                os.close(fd)
                with contextlib.suppress(OSError):
                    os.unlink(tmp)
                raise
            else:
                os.close(fd)
            os.replace(tmp, target)
            _fsync_dir(Path(state_dir))
        except OSError:
            return

    def load_terminal(self, job_id: str) -> dict[str, Any] | None:
        return self._read_json(job_id, "terminal.json")

    def load_failure_diagnostics(
        self, job_id: str, *, record: "JobRecord | None" = None
    ) -> list[str]:
        """Return bounded sanitized pre-dispatch failure diagnostics if stored."""
        if record is None:
            try:
                record = self.try_load_record(job_id)
            except Exception:
                record = None
        if record is None or not record_may_have_failure_diagnostics(record):
            return []
        secrets = failure_diagnostic_secrets(record)
        for name, loader in (
            ("terminal.json", self.load_terminal),
            ("submission.json", self.load_submission),
        ):
            try:
                payload = loader(job_id)
            except Exception:
                continue
            if not isinstance(payload, Mapping):
                continue
            if name == "submission.json" and payload.get("status") != "rejected":
                continue
            raw = payload.get("failure_diagnostics")
            if not isinstance(raw, (list, tuple)):
                continue
            cleaned = sanitize_failure_diagnostics(raw, secrets=secrets)
            if cleaned:
                return cleaned
        return []

    def attach_failure_diagnostics_if_missing(
        self, job_id: str, diagnostics: Sequence[str]
    ) -> None:
        """Backfill diagnostics on an already-terminal record without overwrite."""
        clean = [str(line) for line in diagnostics if isinstance(line, str)]
        if not clean:
            return
        existing_terminal = self.load_terminal(job_id)
        if isinstance(existing_terminal, Mapping) and not (
            existing_terminal.get("failure_diagnostics")
        ):
            terminal_payload = dict(existing_terminal)
            terminal_payload["failure_diagnostics"] = clean
            self.save_terminal(job_id, terminal_payload)
        existing_submission = self.load_submission(job_id)
        if isinstance(existing_submission, Mapping) and not (
            existing_submission.get("failure_diagnostics")
        ):
            submission_payload = dict(existing_submission)
            submission_payload["failure_diagnostics"] = clean
            self.save_submission(job_id, submission_payload)

    # -- locking ------------------------------------------------------------

    def lock_path(self, job_id: str) -> Path:
        return self.job_dir(job_id) / LOCK_FILE

    def read_lock(self, job_id: str) -> dict[str, Any] | None:
        return _read_json(self.lock_path(job_id))

    def lock_is_stale(self, job_id: str, *, now: float | None = None) -> bool:
        return self._lock_file_is_stale(self.lock_path(job_id), now=now)

    def acquire_lock(
        self,
        job_id: str,
        *,
        timeout: float = 5.0,
        lease_seconds: float = 60.0,
        poll_interval: float = 0.01,
    ) -> _FileLock:
        self.ensure_job_dir(job_id)
        return self._acquire_file_lock(
            self.lock_path(job_id),
            timeout=timeout,
            lease_seconds=lease_seconds,
            poll_interval=poll_interval,
        )

    def lock(self, job_id: str, **kwargs: Any) -> _FileLock:
        return self.acquire_lock(job_id, **kwargs)

    def quota_lock(
        self,
        client_id: str,
        target: str,
        *,
        timeout: float = 10.0,
        lease_seconds: float = 60.0,
        poll_interval: float = 0.01,
    ) -> _FileLock:
        digest = hashlib.sha256(
            f"{client_id}\x00{target}".encode("utf-8", "surrogatepass")
        ).hexdigest()[:32]
        self._ensure_dir(self.locks_dir)
        return self._acquire_file_lock(
            self.locks_dir / f"quota-{digest}.lock",
            timeout=timeout,
            lease_seconds=lease_seconds,
            poll_interval=poll_interval,
        )

    def shared_lock_path(self, target: str) -> Path:
        """Lockfile path for the per-target shared-job creation lock."""
        if not isinstance(target, str) or not target:
            raise JobError("shared lock target must be a non-empty string")
        digest = hashlib.sha256(
            target.encode("utf-8", "surrogatepass")
        ).hexdigest()[:32]
        return self.locks_dir / f"shared-{digest}.lock"

    def shared_lock(
        self,
        target: str,
        owner: str,
        *,
        timeout: float = 10.0,
        lease_seconds: float = 60.0,
        poll_interval: float = 0.01,
        auto_renew: bool = True,
        renew_interval: float | None = None,
    ) -> _FileLock:
        """Cross-process, per-target lock around shared-job creation.

        The lock is keyed by ``target`` only, so two gateway processes using
        different owner labels still contend for the same target: at most one
        of them can pass the get-or-create check and persist a shared record
        at a time.  ``owner`` is validated and recorded in the lock payload
        for diagnostics.  It reuses the same ``O_EXCL`` + lease/staleness
        machinery as :meth:`acquire_lock` and :meth:`quota_lock`, so a dead
        holder is recovered after its lease expires or its pid disappears.
        While held, the lease is renewed automatically so a sender on another
        host cannot steal the lock during a remote submission that outlives
        the initial lease.
        """
        if not isinstance(owner, str) or not owner:
            raise JobError("shared lock owner must be a non-empty string")
        self._ensure_dir(self.locks_dir)
        return self._acquire_file_lock(
            self.shared_lock_path(target),
            timeout=timeout,
            lease_seconds=lease_seconds,
            poll_interval=poll_interval,
            identity=f"shared:{target}:{owner}",
            auto_renew=auto_renew,
            renew_interval=renew_interval,
        )

    def request_lock_path(
        self, owner_client_id: str, request_id: str
    ) -> Path:
        """Lockfile path serializing one owner's request-id admission."""
        if not isinstance(owner_client_id, str) or not owner_client_id:
            raise JobError("request lock owner must be a non-empty string")
        if not isinstance(request_id, str) or not request_id:
            raise JobError("request lock request_id must be a non-empty string")
        digest = hashlib.sha256(
            f"{owner_client_id}\x00{request_id}".encode(
                "utf-8", "surrogatepass"
            )
        ).hexdigest()[:32]
        return self.locks_dir / f"request-{digest}.lock"

    def request_lock(
        self,
        owner_client_id: str,
        request_id: str,
        *,
        timeout: float = 10.0,
        lease_seconds: float = 60.0,
        poll_interval: float = 0.01,
    ) -> _FileLock:
        """Cross-process guard for one (owner, request_id) idempotency key.

        The legacy submission path checks the durable request id inside this
        lock so two gateway processes cannot both pass a stale absence check
        and persist/schedule duplicate jobs.
        """
        path = self.request_lock_path(owner_client_id, request_id)
        self._ensure_dir(self.locks_dir)
        digest = path.stem
        return self._acquire_file_lock(
            path,
            timeout=timeout,
            lease_seconds=lease_seconds,
            poll_interval=poll_interval,
            identity=f"request:{digest}",
        )

    # -- pool guard and managed admission ---------------------------------

    def pool_lock_path(self, pool_id: str) -> Path:
        if not isinstance(pool_id, str) or not pool_id.strip():
            raise JobError("pool_id must be a non-empty string")
        digest = hashlib.sha256(
            pool_id.encode("utf-8", "surrogatepass")
        ).hexdigest()[:32]
        return self.locks_dir / f"pool-{digest}.lock"

    def pool_lock(self, pool_id: str) -> PoolGuard:
        """Return the single cross-process guard for ``pool_id``."""
        return PoolGuard(pool_id=pool_id, state_root=self.state_root)

    def _acquire_pool_file_lock(
        self,
        pool_id: str,
        *,
        timeout: float = 10.0,
        lease_seconds: float = 60.0,
        poll_interval: float = 0.01,
    ) -> _FileLock:
        path = self.pool_lock_path(pool_id)
        self._ensure_dir(self.locks_dir)
        return self._acquire_file_lock(
            path,
            timeout=timeout,
            lease_seconds=lease_seconds,
            poll_interval=poll_interval,
            identity=f"pool:{pool_id}",
        )

    @contextlib.contextmanager
    def _record_guard(self, record: JobRecord):
        """Serialize record mutations: pool guard first, then job lock."""
        with contextlib.ExitStack() as stack:
            if record.pool_id:
                stack.enter_context(self.pool_lock(record.pool_id).hold())
            stack.enter_context(self.acquire_lock(record.job_id, timeout=10.0))
            yield

    def _settings_bytes(self, settings: Mapping[str, Any]) -> bytes:
        lines = []
        for key in sorted(settings):
            value = settings[key]
            text = str(value)
            if any(ch in str(key) for ch in ("\x00", "\r", "\n")):
                raise JobError("setting key contains a forbidden character")
            if "\x00" in text or "\r" in text:
                raise JobError(f"setting {key!r} contains a forbidden character")
            if "\n" in text and key not in _MULTILINE_SETTINGS:
                raise JobError(f"setting {key!r} contains a newline")
            lines.append(f"{key}={text}\n")
        return "".join(lines).encode("utf-8")

    def _new_submission_payload(
        self,
        record: JobRecord,
        dispatch_token: str,
        *,
        now: float,
    ) -> dict[str, Any]:
        return {
            "request_id": record.request_id,
            "correlation_token": record.correlation_token,
            "kind": record.kind,
            "target": record.target,
            "parameters": dict(record.parameters),
            "root_mode": record.root_mode,
            "base_digest": record.base_digest,
            "home": record.home,
            "status": "intent",
            "dispatch_state": "reserved",
            "dispatch_token": dispatch_token,
            "reservation_lease": _new_dispatch_lease(),
            "slurm_job_id": record.slurm_job_id,
            "intent_digest": record.intent_digest,
            "plan_digest": record.plan_digest,
            "policy_revision": record.policy_revision,
            "queue": record.queue,
            "partition": record.partition,
            "walltime_minutes": record.walltime_minutes,
            "resources": _resources_to_payload(record.resources),
            "pool_id": record.pool_id,
            "owner_bucket": record.owner_bucket,
            "scheduler_binding": record.scheduler_binding,
            "conflicting_slurm_job_ids": list(
                record.conflicting_slurm_job_ids
            ),
            "resolved_slurm_job_ids": list(record.resolved_slurm_job_ids),
            "settings_path": record.settings_path,
            "rendered_sbatch_script_digest": (
                record.rendered_sbatch_script_digest
            ),
            "environment": record.environment,
            "deployment_id": record.deployment_id,
            "deployment_identity": dict(record.deployment_identity),
            "recipe_build_revision": record.recipe_build_revision,
            "requested_selectors": dict(record.requested_selectors),
            "selector": record.selector,
            "preset_alias": record.preset_alias,
            "preset_binding_digest": record.preset_binding_digest,
            "preset_lock_digest": record.preset_lock_digest,
            "preset_parent_chain": list(record.preset_parent_chain),
            "data_handles": list(record.data_handles),
            "data_mounts": [dict(item) for item in record.data_mounts],
            "data_audience": list(record.data_audience),
            "data_audience_grants": [
                dict(item) for item in record.data_audience_grants
            ],
            "data_plan_digest": record.data_plan_digest,
            "data_attached_clients": list(record.data_attached_clients),
            "data_activated_at": record.data_activated_at,
            "updated_at": now,
        }

    def _update_submission(
        self, record: JobRecord, *, now: float, **updates: Any
    ) -> None:
        payload = dict(self.load_submission(record.job_id) or {})
        payload.update(
            {
                "request_id": record.request_id,
                "correlation_token": record.correlation_token,
                "kind": record.kind,
                "target": record.target,
                "parameters": dict(record.parameters),
                "root_mode": record.root_mode,
                "base_digest": record.base_digest,
                "home": record.home,
                "slurm_job_id": record.slurm_job_id,
                "intent_digest": record.intent_digest,
                "plan_digest": record.plan_digest,
                "policy_revision": record.policy_revision,
                "queue": record.queue,
                "partition": record.partition,
                "walltime_minutes": record.walltime_minutes,
                "resources": _resources_to_payload(record.resources),
                "pool_id": record.pool_id,
                "owner_bucket": record.owner_bucket,
                "scheduler_binding": record.scheduler_binding,
                "conflicting_slurm_job_ids": list(
                    record.conflicting_slurm_job_ids
                ),
                "resolved_slurm_job_ids": list(
                    record.resolved_slurm_job_ids
                ),
                "environment": record.environment,
                "deployment_id": record.deployment_id,
                "deployment_identity": dict(record.deployment_identity),
                "recipe_build_revision": record.recipe_build_revision,
                "requested_selectors": dict(record.requested_selectors),
                "selector": record.selector,
                "preset_alias": record.preset_alias,
                "preset_binding_digest": record.preset_binding_digest,
                "preset_lock_digest": record.preset_lock_digest,
                "preset_parent_chain": list(record.preset_parent_chain),
                "data_handles": list(record.data_handles),
                "data_mounts": [dict(item) for item in record.data_mounts],
                "data_audience": list(record.data_audience),
                "data_audience_grants": [
                    dict(item) for item in record.data_audience_grants
                ],
                "data_plan_digest": record.data_plan_digest,
                "data_attached_clients": list(record.data_attached_clients),
                "data_activated_at": record.data_activated_at,
                "updated_at": now,
            }
        )
        payload.update(updates)
        if "failure_diagnostics" in payload and payload.get("status") != "rejected":
            payload.pop("failure_diagnostics", None)
        self.save_submission(record.job_id, payload)

    def _persist_new_job(
        self,
        record: JobRecord,
        dispatch_token: str,
        *,
        settings: Mapping[str, Any] | None,
        now: float,
    ) -> None:
        """Stage a new job directory and publish it atomically.

        Until the directory rename succeeds there is no visible ``job.json``
        (the staging directory name is ignored by :meth:`scan`), so a crash
        before persistence is safe to retry.
        """
        job_id = record.job_id
        tmp_dir = self.jobs_dir / f".tmp-{job_id}-{uuid.uuid4().hex}"
        self._ensure_dir(tmp_dir)
        try:
            if settings:
                _atomic_write_bytes(
                    tmp_dir / "settings.env", self._settings_bytes(settings)
                )
            _atomic_write_json(
                tmp_dir / "submission.json",
                self._new_submission_payload(record, dispatch_token, now=now),
            )
            _atomic_write_json(tmp_dir / "job.json", record.to_dict())
            destination = self.job_dir(job_id)
            os.rename(tmp_dir, destination)
            _fsync_dir(self.jobs_dir)
        except BaseException:
            shutil.rmtree(tmp_dir, ignore_errors=True)
            raise

    def _abort_unsent_locked(
        self,
        record: JobRecord,
        code: str,
        now: float,
        *,
        submission_extra: Mapping[str, Any] | None = None,
        terminal_extra: Mapping[str, Any] | None = None,
    ) -> JobRecord:
        reason = f"dispatch_aborted: {code}"
        transition(record, TERMINAL, reason=reason, now=now)
        record.charged = False
        record.uncertainty_code = None
        updates: dict[str, Any] = {
            "status": "aborted",
            "dispatch_state": "aborted",
            "abort_code": code,
            "dispatch_lease": None,
            "reservation_lease": None,
        }
        if submission_extra:
            updates.update(submission_extra)
        self._update_submission(record, now=now, **updates)
        terminal_payload: dict[str, Any] = {
            "state": record.state,
            "reason": record.terminal_reason,
            "aborted_before_dispatch": True,
            "code": code,
            "at": record.terminal_at,
            "authoritative": True,
        }
        if terminal_extra:
            terminal_payload.update(terminal_extra)
        self.save_terminal(record.job_id, terminal_payload)
        record.revision += 1
        self.save_record(record)
        return record

    def abort_unsent_intent(
        self,
        job_id: str,
        code: str = "dispatch_aborted",
        *,
        now: float | None = None,
        dispatch_token: str | None = None,
    ) -> JobRecord:
        """Abort and release a durable intent only if it was never dispatched.

        Re-checks the submission marker under the record guard so a concurrent
        authorization or scheduler acknowledgement can never be overwritten.
        A record that is not a proven-unsent intent is returned unchanged.
        """
        when = _now() if now is None else float(now)
        validate_job_id(job_id)
        outer = self.load_record(job_id)
        with self._record_guard(outer):
            record = self.load_record(job_id)
            if record.state == TERMINAL:
                return record
            if record.slurm_job_id or record.state not in (
                SUBMITTING,
                SUBMISSION_UNKNOWN,
            ):
                return record
            submission = self.load_submission(job_id)
            if not _submission_is_unsent(submission):
                return record
            if (
                dispatch_token is not None
                and isinstance(submission, Mapping)
                and submission.get("dispatch_token") != dispatch_token
            ):
                return record
            return self._abort_unsent_locked(record, code, when)

    def abort_cancelled_dispatch(
        self,
        job_id: str,
        dispatch_token: str,
        *,
        code: str = "submit_cancelled_before_dispatch",
        now: float | None = None,
    ) -> JobRecord:
        """Release an intent whose dispatch task was cancelled in authorize.

        The caller only invokes this while unwinding before ``scheduler.submit``
        was reached, so the remote job is proven absent.  The clear is fenced to
        the exact dispatch token and refuses any record carrying scheduler
        evidence; it releases the charge and dispatch lease exactly once.
        """
        when = _now() if now is None else float(now)
        validate_job_id(job_id)
        if not isinstance(dispatch_token, str) or not dispatch_token:
            return self.load_record(job_id)
        outer = self.load_record(job_id)
        with self._record_guard(outer):
            record = self.load_record(job_id)
            if record.state == TERMINAL or record.slurm_job_id:
                return record
            if (
                record.conflicting_slurm_job_ids
                or record.resolved_slurm_job_ids
            ):
                return record
            if record.state not in (SUBMITTING, SUBMISSION_UNKNOWN):
                return record
            submission = self.load_submission(job_id)
            if not isinstance(submission, Mapping):
                return record
            if submission.get("dispatch_token") != dispatch_token:
                return record
            status = submission.get("status")
            dispatch_state = submission.get("dispatch_state")
            if not (
                _submission_is_unsent(submission)
                or (
                    status == "submitting"
                    and dispatch_state == "submitting"
                )
            ):
                return record
            persisted = self.load_scheduler(job_id)
            if isinstance(persisted, Mapping):
                if _valid_slurm_id(persisted.get("slurm_job_id")):
                    return record
                raw_ids = persisted.get("conflicting_slurm_job_ids")
                if isinstance(raw_ids, (list, tuple)) and any(
                    _valid_slurm_id(item) for item in raw_ids
                ):
                    return record
            return self._abort_unsent_locked(record, code, when)

    def _cleanup_failed_authorization(
        self, job_id: str, dispatch_token: str, *, now: float
    ) -> JobRecord | None:
        """Recover after ``authorize_dispatch`` fails while persisting markers.

        If the submitting marker was written but the record save failed, no
        scheduler call was made.  Clear the dispatch lease and quarantine the
        record as uncertain (retaining its charge) so reconciliation or an
        explicit operator release can proceed instead of waiting for pid death.
        A still-reserved intent is aborted exactly once.
        """
        outer = self.load_record(job_id)
        with self._record_guard(outer):
            record = self.load_record(job_id)
            if record.state == TERMINAL or record.slurm_job_id:
                return record
            submission = self.load_submission(job_id)
            if not isinstance(submission, Mapping):
                return record
            if submission.get("dispatch_token") != dispatch_token:
                return record
            if _submission_is_unsent(submission):
                return self._abort_unsent_locked(
                    record, "dispatch_preparation_failed", now
                )
            if submission.get("status") != "submitting":
                return record
            lease = submission.get("dispatch_lease")
            if record.state == SUBMITTING:
                transition(
                    record,
                    SUBMISSION_UNKNOWN,
                    reason="authorization_failed",
                    now=now,
                )
            record.uncertainty_code = "authorization_failed"
            record.updated_at = now
            updates: dict[str, Any] = {
                "status": "unknown",
                "dispatch_state": "authorization_failed",
                "uncertainty_code": "authorization_failed",
                "authorization_failed_at": now,
                "dispatch_lease": None,
            }
            if isinstance(lease, Mapping):
                owner = lease.get("dispatch_owner")
                if isinstance(owner, str) and owner:
                    updates["failed_dispatch_owner"] = owner
            # Clear the lease in submission first: even if the record write
            # fails again, the in-flight gate is open for reconciliation and
            # operator release.
            self._update_submission(record, now=now, **updates)
            record.revision += 1
            self.save_record(record)
            return record

    def release_dispatch_lease(
        self,
        job_id: str,
        *,
        dispatch_owner: str | None = None,
    ) -> None:
        """Clear an in-flight dispatch lease after the submitting task unwinds.

        Normal success/failure paths clear the lease as part of their state
        update; this fallback covers an exception escaping between scheduling
        and acknowledgement while the process stays alive (for example an
        injected phase-hook crash simulation).  When ``dispatch_owner`` is
        supplied, only that exact lease is cleared so a stale unwind can never
        erase a successor dispatch's live lease.  A real process death is still
        detected by pid/start-ticks, so this never hides a live remote call.
        """
        validate_job_id(job_id)
        outer = self.load_record(job_id)
        with self._record_guard(outer):
            self.load_record(job_id)
            submission = self.load_submission(job_id)
            if not isinstance(submission, Mapping):
                return
            lease = submission.get("dispatch_lease")
            if lease is None:
                return
            if dispatch_owner is not None:
                if (
                    not isinstance(lease, Mapping)
                    or lease.get("dispatch_owner") != dispatch_owner
                ):
                    return
            payload = dict(submission)
            payload["dispatch_lease"] = None
            self.save_submission(job_id, payload)

    def operator_release(
        self,
        job_id: str,
        *,
        reason: str,
        operator: str,
        scheduler_evidence: str | None = None,
        confirmed_absent: bool = False,
        now: float | None = None,
    ) -> JobRecord:
        """Operator-only terminal release of a proven-unsent/confirmed-absent job.

        Never applies to a record with a scheduler id.  An unsent intent
        (``dispatch_state=reserved``) is released directly; a genuinely stuck
        ``submission_unknown`` record additionally requires an explicit
        operator confirmation plus scheduler evidence.  The reason, operator
        and evidence are recorded in the terminal and submission payloads.
        """
        when = _now() if now is None else float(now)
        validate_job_id(job_id)
        if not isinstance(reason, str) or not reason.strip() or len(reason) > 1024:
            raise JobError("operator release requires a bounded non-empty reason")
        if "\x00" in reason or "\r" in reason:
            raise JobError("operator release reason contains a forbidden character")
        clean_reason = reason.strip()
        if not isinstance(operator, str) or not operator.strip() or len(operator) > 128:
            raise JobError("operator release requires a valid operator")
        clean_operator = operator.strip()
        if scheduler_evidence is None:
            clean_evidence = ""
        else:
            if not isinstance(scheduler_evidence, str) or len(scheduler_evidence) > 2048:
                raise JobError("operator release evidence is invalid or too large")
            if "\x00" in scheduler_evidence or "\r" in scheduler_evidence:
                raise JobError("operator release evidence contains a forbidden character")
            clean_evidence = scheduler_evidence.strip()
        if not isinstance(confirmed_absent, bool):
            raise JobError("confirmed_absent must be a boolean")
        outer = self.load_record(job_id)
        with self._record_guard(outer):
            record = self.load_record(job_id)
            if record.state == TERMINAL:
                return record
            if record.slurm_job_id or record.conflicting_slurm_job_ids:
                raise JobError(
                    "job has a scheduler id; reconcile or cancel instead"
                )
            persisted = self.load_scheduler(job_id)
            persisted_conflict_ids = (
                persisted.get("conflicting_slurm_job_ids")
                if isinstance(persisted, Mapping)
                else None
            )
            if persisted is not None and (
                _valid_slurm_id(persisted.get("slurm_job_id"))
                or (
                    isinstance(persisted_conflict_ids, (list, tuple))
                    and any(
                        _valid_slurm_id(item)
                        for item in persisted_conflict_ids
                    )
                )
            ):
                raise JobError(
                    "job has a persisted scheduler id; reconcile instead"
                )
            if record.state not in (SUBMITTING, SUBMISSION_UNKNOWN):
                raise JobError(
                    "only unsent or submission_unknown records can be released"
                )
            submission = self.load_submission(job_id)
            unsent = _submission_is_unsent(submission)
            if not unsent and _submission_dispatch_in_flight(submission):
                raise AdmissionDenied(
                    "conflict",
                    "submission is in flight; retry after dispatch completes",
                )
            if not unsent:
                if not confirmed_absent:
                    raise JobError(
                        "operator release requires confirmed scheduler absence"
                    )
                if not clean_evidence:
                    raise JobError(
                        "operator release requires scheduler evidence"
                    )
            extra = {
                "operator_released": True,
                "operator": clean_operator,
                "release_reason": clean_reason,
                "scheduler_evidence": clean_evidence,
                "confirmed_absent": bool(confirmed_absent or unsent),
                "unsent_before_dispatch": unsent,
            }
            if unsent:
                return self._abort_unsent_locked(
                    record,
                    "operator_released_unsent",
                    when,
                    submission_extra=extra,
                    terminal_extra=extra,
                )
            transition(
                record,
                TERMINAL,
                reason="operator_released_absent",
                now=when,
            )
            record.charged = False
            record.uncertainty_code = None
            self._update_submission(
                record,
                now=when,
                status="released",
                dispatch_state="released",
                **extra,
            )
            terminal_payload = {
                "state": record.state,
                "reason": record.terminal_reason,
                "scheduler_state": record.scheduler_state,
                "slurm_job_id": record.slurm_job_id,
                "at": record.terminal_at,
                "authoritative": True,
                **extra,
            }
            self.save_terminal(record.job_id, terminal_payload)
            record.revision += 1
            self.save_record(record)
            return record

    def reserve_intent(
        self,
        snapshot: Any,
        request: Any,
        plan: Any,
        *,
        now: float | None = None,
        settings_factory: Callable[[JobRecord, Any], Mapping[str, str]] | None = None,
        data_audience_grants: object = None,
    ) -> Admission:
        """Atomically validate, reserve and persist a managed job intent.

        Requires the canonical :class:`~compute_mcp.slurm_policy.PlanInput` and
        a config-v2 queue-local environment plan.  Legacy job request shapes
        are rejected.  The returned :class:`Admission` never has a remote
        effect.
        """
        when = _now() if now is None else float(now)
        from .presets import make_preset_binding
        from .slurm_policy import (
            EffectivePlan,
            PlanInput,
            PolicyError,
            QueueProfile,
            deployment_identity_for,
            effective_pool_limits,
            effective_target_max_jobs,
            empty_client_slurm_policy,
            resolve_effective_plan,
        )

        if not isinstance(request, PlanInput):
            return Admission(ADMISSION_DENIED, code="invalid_request")
        principal = request.principal
        target = request.target
        kind = request.kind
        request_id = request.request_id
        parameters: dict[str, Any] = {}
        root_mode = request.root_mode
        home = request.home
        base_digest = None
        settings = None
        if not isinstance(plan, EffectivePlan):
            return Admission(ADMISSION_DENIED, code="invalid_request")
        if (
            not isinstance(request_id, str)
            or not request_id.strip()
            or plan.principal != principal
            or plan.kind != kind
            or bool(plan.shared) != (kind == "shared")
        ):
            return Admission(ADMISSION_DENIED, code="invalid_request")
        presets_policy = getattr(snapshot, "presets", None)
        known_definitions = (
            getattr(presets_policy, "definitions", {}) or {}
            if presets_policy is not None
            else {}
        )
        plan_selector = getattr(plan, "selector", None)
        plan_preset_alias = getattr(plan, "preset_alias", None)
        plan_binding_digest = getattr(plan, "preset_binding_digest", None)
        plan_lock_digest = getattr(plan, "preset_lock_digest", None)
        raw_parent_chain = getattr(plan, "preset_parent_chain", ()) or ()
        plan_parent_chain = (
            tuple(raw_parent_chain)
            if isinstance(raw_parent_chain, (tuple, list))
            else ()
        )
        if plan_preset_alias is not None or target in known_definitions:
            # Preset selector: the requested target is the alias, while the
            # physical target and binding come only from the frozen plan.
            if plan_preset_alias != target or plan_selector != target:
                return Admission(ADMISSION_DENIED, code="invalid_request")
            if kind != "private" or plan.kind != "private" or bool(plan.shared):
                return Admission(ADMISSION_DENIED, code="operation_denied")
            if not _valid_preset_selector(plan_preset_alias):
                return Admission(ADMISSION_DENIED, code="invalid_request")
            if not _valid_preset_digest(
                plan_binding_digest
            ) or not _valid_preset_digest(plan_lock_digest):
                return Admission(ADMISSION_DENIED, code="invalid_request")
            if (
                not plan_parent_chain
                or any(
                    not _valid_preset_selector(item)
                    for item in plan_parent_chain
                )
                or plan_parent_chain[-1] != plan_preset_alias
            ):
                return Admission(ADMISSION_DENIED, code="invalid_request")
            if (
                not isinstance(plan.target, str)
                or not plan.target
                or plan.target == target
            ):
                return Admission(ADMISSION_DENIED, code="invalid_request")
            incoming_alias: str | None = target
            physical_target = plan.target
        else:
            if (
                plan_preset_alias is not None
                or plan_binding_digest is not None
                or plan_lock_digest is not None
                or bool(plan_parent_chain)
            ):
                return Admission(ADMISSION_DENIED, code="invalid_request")
            if plan_selector is not None and plan_selector != target:
                return Admission(ADMISSION_DENIED, code="invalid_request")
            if plan.target != target:
                return Admission(ADMISSION_DENIED, code="invalid_request")
            incoming_alias = None
            physical_target = target
        target_policy = snapshot.targets.get(physical_target)
        if not _canonical_v2_target(snapshot, physical_target):
            return Admission(ADMISSION_DENIED, code="operation_denied")
        if getattr(plan, "environment", None) is None:
            return Admission(ADMISSION_DENIED, code="invalid_request")
        try:
            plan_data = _plan_data_selection(plan)
        except JobError:
            return Admission(ADMISSION_DENIED, code="plan_invalid")
        plan_handles: tuple[str, ...] = plan_data["data_handles"]
        plan_mounts: tuple[dict[str, Any], ...] = plan_data["data_mounts"]
        plan_audience: tuple[str, ...] = plan_data["data_audience"]
        plan_data_digest: str | None = plan_data["data_plan_digest"]
        if data_audience_grants is not None:
            try:
                plan_data["data_audience_grants"] = (
                    _normalize_data_audience_grants(
                        data_audience_grants, plan_handles
                    )
                )
            except JobError:
                return Admission(ADMISSION_DENIED, code="plan_invalid")
        plan_audience_grants = tuple(
            plan_data.get("data_audience_grants", ()) or ()
        )
        pool_id = (
            getattr(target_policy, "resource_pool", None)
            if target_policy is not None
            else None
        )
        pool_members = (
            {
                name
                for name, policy in snapshot.targets.items()
                if getattr(policy, "resource_pool", None) == pool_id
            }
            if pool_id
            else set()
        )
        lock_cm: ContextManager[Any]
        if pool_id:
            lock_cm = self.pool_lock(pool_id).hold()
        else:
            lock_cm = self.quota_lock(principal, physical_target)
        with lock_cm:
            store_snapshot = self.snapshot()
            if store_snapshot.blocking_errors(
                target=physical_target,
                pool_id=pool_id,
                pool_members=pool_members,
            ):
                return Admission(ADMISSION_DENIED, code="state_corrupt")
            records = list(store_snapshot.records)

            # Alias-involved idempotency runs before replanning/charging so a
            # matching retry returns the original record even after config
            # changes, and a conflicting selector/binding never creates a
            # second job or leaks the other alias.
            matching_request_records = [
                record
                for record in records
                if record.request_id == request_id
                and record.owner_client_id == principal
            ]
            existing_alias_records = [
                record
                for record in matching_request_records
                if record.preset_alias is not None
                or record.schema_version == 4
            ]
            if incoming_alias is not None or existing_alias_records:
                for existing_match in matching_request_records:
                    if (
                        existing_match.schema_version not in (4, 5, 6, 7)
                        or existing_match.preset_alias is None
                    ):
                        return Admission(
                            ADMISSION_CONFLICT, code="request_id_conflict"
                        )
                    if incoming_alias is None:
                        return Admission(
                            ADMISSION_CONFLICT, code="request_id_conflict"
                        )
                    if (
                        existing_match.selector != incoming_alias
                        or existing_match.preset_alias != incoming_alias
                        or existing_match.preset_binding_digest
                        != plan_binding_digest
                        or existing_match.preset_lock_digest
                        != plan_lock_digest
                        or tuple(existing_match.preset_parent_chain)
                        != plan_parent_chain
                        or existing_match.target != physical_target
                        or existing_match.intent_digest != plan.intent_digest
                        or not _data_selection_matches(
                            existing_match,
                            plan_handles,
                            plan_data_digest,
                            plan_audience_grants,
                        )
                    ):
                        return Admission(
                            ADMISSION_CONFLICT, code="request_id_conflict"
                        )
                    return Admission(ADMISSION_REPLAY, record=existing_match)
                if incoming_alias is None and existing_alias_records:
                    return Admission(
                        ADMISSION_CONFLICT, code="request_id_conflict"
                    )

            if plan.policy_revision != snapshot.revision:
                return Admission(ADMISSION_DENIED, code="stale_policy")
            mode = "shared_create" if kind == "shared" else "submit"
            try:
                fresh = resolve_effective_plan(snapshot, request, mode=mode)
            except PolicyError as exc:
                return Admission(ADMISSION_DENIED, code=exc.code)
            except Exception:  # noqa: BLE001 - fail closed on any resolver error
                return Admission(ADMISSION_DENIED, code="plan_invalid")
            if fresh.intent_digest != plan.intent_digest:
                return Admission(ADMISSION_DENIED, code="intent_mismatch")
            if fresh.plan_digest != plan.plan_digest:
                return Admission(ADMISSION_DENIED, code="plan_mismatch")
            if incoming_alias is not None:
                fresh_parent_chain = tuple(
                    getattr(fresh, "preset_parent_chain", ()) or ()
                )
                if (
                    getattr(fresh, "selector", None) != incoming_alias
                    or getattr(fresh, "preset_alias", None)
                    != incoming_alias
                    or getattr(fresh, "target", None) != physical_target
                    or getattr(fresh, "preset_binding_digest", None)
                    != plan_binding_digest
                    or getattr(fresh, "preset_lock_digest", None)
                    != plan_lock_digest
                    or fresh_parent_chain != plan_parent_chain
                ):
                    return Admission(ADMISSION_DENIED, code="plan_mismatch")
                resolved_definition = known_definitions.get(incoming_alias)
                if resolved_definition is None:
                    return Admission(
                        ADMISSION_DENIED, code="operation_denied"
                    )
                if resolved_definition.target != physical_target:
                    return Admission(
                        ADMISSION_DENIED, code="plan_mismatch"
                    )
                current_binding = make_preset_binding(
                    resolved_definition
                )
                if (
                    current_binding.binding_digest
                    != plan_binding_digest
                    or current_binding.lock_digest != plan_lock_digest
                    or tuple(current_binding.parent_chain)
                    != plan_parent_chain
                ):
                    return Admission(
                        ADMISSION_DENIED, code="plan_mismatch"
                    )
            elif getattr(fresh, "preset_alias", None) is not None:
                return Admission(ADMISSION_DENIED, code="plan_mismatch")
            # Scoped idempotency: owner + target + request id.
            existing: JobRecord | None = None
            for record in records:
                if (
                    record.request_id == request_id
                    and record.owner_client_id == principal
                    and record.target == physical_target
                ):
                    existing = record
                    break
            if existing is not None:
                # Canonical replay compares the persisted original intent
                # (including raw selectors/environment identity) after the
                # current authorization above.  Incomplete records fail closed.
                if (
                    existing.schema_version not in SUPPORTED_JOB_SCHEMA_VERSIONS
                    or existing.intent_digest is None
                    or not existing.environment
                    or not existing.requested_selectors
                ):
                    return Admission(
                        ADMISSION_DENIED, code="unsupported_history"
                    )
                if existing.intent_digest == plan.intent_digest and _data_selection_matches(
                    existing,
                    plan_handles,
                    plan_data_digest,
                    plan_audience_grants,
                ):
                    return Admission(ADMISSION_REPLAY, record=existing)
                return Admission(
                    ADMISSION_CONFLICT, code="request_id_conflict"
                )

            owner_bucket = _owner_bucket_for(snapshot, principal, kind)
            request_values = _resource_values(plan.resources)
            if request_values is None:
                return Admission(ADMISSION_DENIED, code="invalid_resources")

            # Fail closed on active-but-uncharged or unpriced pooled state.
            active_records: list[JobRecord] = []
            for record in records:
                if record.state == TERMINAL:
                    if terminal_activation_cancel_pending(record):
                        active_records.append(record)
                    continue
                if not record.charged:
                    return Admission(
                        ADMISSION_DENIED, code="state_inconsistent"
                    )
                active_records.append(record)

            # Authoritative cross-node prepared-sandbox admission guard.
            # The node-local writable-sandbox flock is not an exclusion
            # guard: it was measured not to exclude writers on different
            # compute nodes.  Readers and writers of one sandbox key are
            # mutually exclusive while either side is non-terminal; readers
            # never consume writer slots.  This check and the record write
            # below both run under the same durable lock, so two concurrent
            # submissions cannot both pass.
            prepared_sandbox = bool(
                getattr(plan, "prepared_sandbox", False)
                or getattr(request, "prepared_sandbox", False)
            )
            if _plan_is_fakeroot_apptainer(plan):
                incoming_key = _sandbox_key(
                    _SandboxKeyAttrs(
                        target=physical_target,
                        kind=kind,
                        owner_client_id=principal,
                        queue=getattr(plan, "queue", None),
                        environment=getattr(plan, "environment", None),
                        recipe_build_revision=getattr(
                            plan, "recipe_build_revision", None
                        ),
                    )
                )
                for record in active_records:
                    if not _sandbox_keys_conflict(
                        incoming_key, _sandbox_key(record)
                    ):
                        continue
                    if prepared_sandbox:
                        # A reader may not start while a writer is active.
                        if _record_is_fakeroot_apptainer(
                            record
                        ) and not _record_prepared_sandbox(record):
                            return Admission(
                                ADMISSION_DENIED, code="sandbox_busy"
                            )
                    elif _record_prepared_sandbox(record):
                        # A writer may not start while a reader is active.
                        return Admission(
                            ADMISSION_DENIED, code="sandbox_busy"
                        )

            if pool_id:
                pool_records: list[JobRecord] = []
                for record in active_records:
                    if record.target in pool_members:
                        if (
                            record.schema_version not in SUPPORTED_JOB_SCHEMA_VERSIONS
                            or _resource_totals(record.resources) is None
                            or record.pool_id != pool_id
                            or record.environment is None
                        ):
                            return Admission(
                                ADMISSION_DENIED, code="pool_state_unpriced"
                            )
                        pool_records.append(record)
                    elif record.pool_id == pool_id:
                        if (
                            record.schema_version not in SUPPORTED_JOB_SCHEMA_VERSIONS
                            or _resource_totals(record.resources) is None
                            or record.environment is None
                        ):
                            return Admission(
                                ADMISSION_DENIED, code="pool_state_unpriced"
                            )
                        pool_records.append(record)
                pool_policy = snapshot.pools.get(pool_id)
                if pool_policy is None:
                    return Admission(ADMISSION_DENIED, code="pool_missing")
                if request_values["cpus"] < 1 or request_values["memory_mib"] < 1:
                    return Admission(
                        ADMISSION_DENIED, code="pool_state_unpriced"
                    )
                client_policy = snapshot.clients.get(principal)
                if client_policy is None:
                    client_policy = empty_client_slurm_policy()
                empty_client = empty_client_slurm_policy()
                root_limits = effective_pool_limits(
                    pool_policy, empty_client, None
                )
                partition_limits = effective_pool_limits(
                    pool_policy, empty_client, plan.partition
                )
                client_limits = effective_pool_limits(
                    pool_policy, client_policy, None
                )
                root_usage = _usage_of(pool_records)
                partition_usage = _usage_of(
                    rec
                    for rec in pool_records
                    if rec.partition == plan.partition
                )
                client_usage = _usage_of(
                    rec
                    for rec in pool_records
                    if (rec.owner_bucket or rec.owner_client_id) == owner_bucket
                )
                if _exceeds_usage(root_usage, request_values, root_limits):
                    return Admission(
                        ADMISSION_DENIED, code="pool_quota_exceeded"
                    )
                if _exceeds_usage(
                    partition_usage, request_values, partition_limits
                ):
                    return Admission(
                        ADMISSION_DENIED, code="partition_quota_exceeded"
                    )
                if _exceeds_usage(client_usage, request_values, client_limits):
                    return Admission(
                        ADMISSION_DENIED, code="client_quota_exceeded"
                    )

            client_cfg = snapshot.config.clients.get(principal)
            if client_cfg is None:
                return Admission(ADMISSION_DENIED, code="operation_denied")
            client_policy = snapshot.clients.get(principal)
            if client_policy is None:
                client_policy = empty_client_slurm_policy()
            from .presets import PRESET_QUOTA_CODE
            from .slurm_policy import (
                effective_queue_max_jobs,
                environment_granted,
                environment_limit,
                queue_access,
                shared_create_granted,
                shared_use_granted,
            )

            if kind == "shared":
                if plan.queue is None or not shared_use_granted(
                    client_policy, physical_target, plan.queue
                ):
                    return Admission(
                        ADMISSION_DENIED, code="operation_denied"
                    )
                if (
                    plan.environment is None
                    or not environment_granted(
                        client_policy,
                        physical_target,
                        plan.queue,
                        plan.environment,
                    )
                ):
                    return Admission(
                        ADMISSION_DENIED, code="operation_denied"
                    )
                if not shared_create_granted(
                    client_policy,
                    physical_target,
                    plan.queue,
                    client_cfg,
                ):
                    return Admission(
                        ADMISSION_DENIED, code="shared_create_denied"
                    )
            elif kind == "private":
                # Target/queue/environment private slot counters apply
                # only to private jobs.  Shared creation is gated above by
                # shared_use/shared_create and positive allowance plus the
                # pool/partition resource charge, never by private slots.
                alias_definition = (
                    known_definitions.get(incoming_alias)
                    if incoming_alias is not None
                    else None
                )
                alias_grant = None
                if incoming_alias is not None:
                    alias_code = _preset_recheck_code(
                        snapshot,
                        principal=principal,
                        physical_target=physical_target,
                        kind=kind,
                        queue=plan.queue,
                        partition=plan.partition,
                        resources=plan.resources,
                        walltime_minutes=plan.walltime_minutes,
                        environment=plan.environment,
                        association=getattr(plan, "association", None),
                        preset_alias=incoming_alias,
                        selector=incoming_alias,
                        preset_binding_digest=plan_binding_digest,
                        preset_lock_digest=plan_lock_digest,
                        preset_parent_chain=plan_parent_chain,
                    )
                    if alias_code is not None:
                        return Admission(
                            ADMISSION_DENIED, code=alias_code
                        )
                    getter = getattr(
                        presets_policy, "get_grant", None
                    ) if presets_policy is not None else None
                    if callable(getter):
                        alias_grant = getter(
                            principal, incoming_alias
                        )
                    elif presets_policy is not None:  # pragma: no cover
                        alias_grant = (
                            getattr(presets_policy, "grants", {}) or {}
                        ).get((principal, incoming_alias))
                    if alias_grant is None:
                        return Admission(
                            ADMISSION_DENIED, code="operation_denied"
                        )
                # Canonical tuple keys: (client, target), (client, target,
                # queue) and (client, target, environment).  Only private
                # active records are displayed/charged against these caps.
                private_active = [
                    rec for rec in active_records if rec.kind == "private"
                ]
                target_usage = Counter(
                    (rec.owner_client_id, rec.target)
                    for rec in private_active
                )
                queue_usage = Counter(
                    (rec.owner_client_id, rec.target, rec.queue)
                    for rec in private_active
                )
                environment_usage = Counter(
                    (rec.owner_client_id, rec.target, rec.environment)
                    for rec in private_active
                )
                target_limit = effective_target_max_jobs(
                    client_policy, physical_target
                )
                target_used = target_usage.get(
                    (principal, physical_target), 0
                )
                if target_limit <= 0 or target_used + 1 > target_limit:
                    return Admission(
                        ADMISSION_DENIED, code="job_limit_exceeded"
                    )
                if plan.queue is not None:
                    fixed_pair = bool(
                        alias_definition is not None
                        and alias_definition.queue is not None
                        and alias_definition.environment is not None
                    )
                    direct_entry = queue_access(
                        client_policy, physical_target, plan.queue
                    )
                    if not (
                        incoming_alias is not None
                        and fixed_pair
                        and direct_entry is None
                    ):
                        queue_limit = effective_queue_max_jobs(
                            client_policy, physical_target, plan.queue
                        )
                        queue_used = queue_usage.get(
                            (principal, physical_target, plan.queue), 0
                        )
                        if queue_limit <= 0 or queue_used + 1 > queue_limit:
                            return Admission(
                                ADMISSION_DENIED,
                                code="queue_quota_exceeded",
                            )
                if plan.environment is not None:
                    env_limit = environment_limit(
                        client_policy, physical_target, plan.environment
                    )
                    if env_limit is not None:
                        env_used = environment_usage.get(
                            (
                                principal,
                                physical_target,
                                plan.environment,
                            ),
                            0,
                        )
                        if env_limit <= 0 or env_used + 1 > env_limit:
                            return Admission(
                                ADMISSION_DENIED,
                                code="environment_quota_exceeded",
                            )
                if incoming_alias is not None:
                    # Count alias slots only for this physical target.  A
                    # retargeted alias leaves old-target jobs charged to
                    # the old target instead of consuming the new one.
                    alias_used = sum(
                        1
                        for rec in active_records
                        if rec.schema_version in (4, 5, 6, 7)
                        and rec.preset_alias == incoming_alias
                        and rec.kind == "private"
                        and rec.owner_client_id == principal
                        and rec.target == physical_target
                    )
                    if alias_grant is None:
                        return Admission(
                            ADMISSION_DENIED, code="operation_denied"
                        )
                    if alias_used + 1 > alias_grant.max_jobs:
                        return Admission(
                            ADMISSION_DENIED,
                            code=PRESET_QUOTA_CODE,
                        )
            has_execution_fields = bool(
                getattr(plan, "run_mode", None)
                or getattr(plan, "workspace_scope", None) is not None
                or getattr(plan, "workspace_dir", None) is not None
            )
            has_data_fields = bool(
                plan_handles
                or plan_mounts
                or plan_audience
                or plan_audience_grants
                or plan_data_digest is not None
            )
            has_placement_fields = bool(
                getattr(plan, "placement_overrides", {}) or {}
            )
            if has_placement_fields:
                schema_version = 7
            elif has_data_fields:
                schema_version = 6
            elif has_execution_fields:
                schema_version = 5
            elif incoming_alias is not None:
                schema_version = 4
            else:
                schema_version = 3
            plan_environment = getattr(plan, "environment", None)
            plan_deployment_id = getattr(plan, "deployment_id", None)
            plan_recipe_revision = getattr(plan, "recipe_build_revision", None)
            plan_identity: dict[str, Any] = {}
            raw_selectors = getattr(plan, "requested_selectors", None)
            if isinstance(raw_selectors, Mapping) and raw_selectors:
                requested_selectors = _plain_json_value(
                    raw_selectors, what="requested_selectors"
                )
            else:
                requested_selectors = {
                    "queue": (
                        {"omitted": True}
                        if request.queue is None
                        else {"named": request.queue}
                    ),
                    "environment": (
                        {"omitted": True}
                        if request.environment is None
                        else {"named": request.environment}
                    ),
                }
            if incoming_alias is not None:
                requested_selectors = dict(requested_selectors)
                requested_selectors["target"] = {"named": incoming_alias}
            if plan_environment is not None:
                target_config_obj = snapshot.config.targets.get(
                    physical_target
                )
                profile_obj = None
                if target_policy is not None:
                    profile_obj = target_policy.queues.get(plan.queue)
                    if not isinstance(profile_obj, QueueProfile):
                        profile_obj = None
                environment_obj = None
                if profile_obj is not None:
                    environment_obj = profile_obj.environments.get(
                        plan_environment
                    )
                if (
                    target_config_obj is None
                    or profile_obj is None
                    or environment_obj is None
                ):
                    return Admission(
                        ADMISSION_DENIED, code="managed_plan_invalid"
                    )
                try:
                    identity = deployment_identity_for(
                        target_config_obj,
                        profile_obj,
                        environment_obj,
                        root_mode=getattr(plan, "root_mode", None),
                        container_user=getattr(plan, "container_user", None),
                        home_base=getattr(plan, "home_base", None),
                        data_handles=plan_handles,
                        data_plan_digest=plan_data_digest,
                    )
                    plan_identity = _plain_json_value(
                        identity, what="deployment_identity"
                    )
                except Exception:  # noqa: BLE001 - no dispatch without identity
                    return Admission(
                        ADMISSION_DENIED, code="managed_plan_invalid"
                    )
                if plan_deployment_id is None:
                    plan_deployment_id = plan_identity.get("deployment_id")
                if plan_recipe_revision is None:
                    plan_recipe_revision = plan_identity.get(
                        "recipe_build_revision"
                    )

            if pool_id:
                rate_decision = self.rate_limiter._consume_locked(
                    snapshot,
                    pool_id,
                    principal,
                    "submissions",
                    REMOTE_COSTS["submit"],
                    now=when,
                )
                if not rate_decision.allowed:
                    if rate_decision.retry_after is not None:
                        return Admission(
                            ADMISSION_RETRY,
                            code="rate_limited",
                            retry_after=rate_decision.retry_after,
                        )
                    return Admission(
                        ADMISSION_DENIED, code="rate_state_unavailable"
                    )

            job_id = new_job_id()
            dispatch_token = "dispatch-" + uuid.uuid4().hex
            correlation_token = job_name_token(job_id)
            initial_settings = (
                dict(settings)
                if isinstance(settings, Mapping)
                else {}
            )
            record = JobRecord(
                job_id=job_id,
                request_id=request_id,
                owner_client_id=principal,
                target=physical_target,
                kind=kind,
                parameters=parameters,
                root_mode=root_mode,
                base_digest=base_digest,
                home=home,
                state=SUBMITTING,
                correlation_token=correlation_token,
                created_at=when,
                updated_at=when,
                schema_version=schema_version,
                pool_id=pool_id,
                partition=plan.partition,
                queue=plan.queue,
                resources=plan.resources,
                walltime_minutes=plan.walltime_minutes,
                intent_digest=plan.intent_digest,
                plan_digest=plan.plan_digest,
                policy_revision=plan.policy_revision,
                scheduler_binding=correlation_token,
                charged=True,
                uncertainty_code=None,
                owner_bucket=owner_bucket,
                shared=kind == "shared",
                settings=initial_settings,
                environment=plan_environment,
                deployment_id=plan_deployment_id,
                deployment_identity=plan_identity,
                recipe_build_revision=plan_recipe_revision,
                placement_overrides=dict(
                    getattr(plan, "placement_overrides", {}) or {}
                ),
                requested_selectors=requested_selectors,
                run_mode=getattr(plan, "run_mode", None),
                run_command=tuple(getattr(plan, "run_command", ()) or ()),
                run_env=tuple(getattr(plan, "run_env", ()) or ()),
                run_cwd=getattr(plan, "run_cwd", None),
                workspace_scope=getattr(plan, "workspace_scope", None),
                workspace_mode=getattr(plan, "workspace_mode", None),
                workspace_dir=getattr(plan, "workspace_dir", None),
                data_handles=plan_handles,
                data_mounts=plan_mounts,
                data_audience=plan_audience,
                data_audience_grants=plan_audience_grants,
                data_plan_digest=plan_data_digest,
                selector=incoming_alias,
                preset_alias=incoming_alias,
                preset_binding_digest=(
                    plan_binding_digest if incoming_alias is not None else None
                ),
                preset_lock_digest=(
                    plan_lock_digest if incoming_alias is not None else None
                ),
                preset_parent_chain=(
                    plan_parent_chain if incoming_alias is not None else ()
                ),
                prepared_sandbox=prepared_sandbox,
            )
            if settings_factory is not None:
                try:
                    built = settings_factory(record, plan)
                except Exception:  # noqa: BLE001 - fail closed before dispatch
                    return Admission(
                        ADMISSION_DENIED,
                        code="managed_settings_invalid",
                    )
                if not isinstance(built, Mapping) or not built:
                    return Admission(
                        ADMISSION_DENIED,
                        code="managed_settings_invalid",
                    )
                managed_settings: dict[str, str] = {}
                for key, value in built.items():
                    if (
                        not isinstance(key, str)
                        or not key
                        or not isinstance(value, str)
                    ):
                        return Admission(
                            ADMISSION_DENIED,
                            code="managed_settings_invalid",
                        )
                    if any(ch in key for ch in ("\x00", "\r", "\n")):
                        return Admission(
                            ADMISSION_DENIED,
                            code="managed_settings_invalid",
                        )
                    if "\x00" in value or "\r" in value:
                        return Admission(
                            ADMISSION_DENIED,
                            code="managed_settings_invalid",
                        )
                    if "\n" in value and key not in _MULTILINE_SETTINGS:
                        return Admission(
                            ADMISSION_DENIED,
                            code="managed_settings_invalid",
                        )
                    managed_settings[key] = value
                try:
                    from . import slurm_policy as _policy_module

                    settings_path = _policy_module.managed_settings_path(
                        managed_settings
                    )
                    bound = _policy_module.bind_submit_rendering(
                        plan,
                        managed_job_id=job_id,
                        settings_path=settings_path,
                    )
                except Exception:  # noqa: BLE001 - no dispatch without a binding
                    return Admission(
                        ADMISSION_DENIED,
                        code="managed_plan_invalid",
                    )
                try:
                    record = replace(
                        record,
                        settings=managed_settings,
                        settings_path=settings_path,
                        rendered_sbatch_argv=tuple(bound.sbatch_argv),
                        rendered_srun_argv=tuple(bound.srun_argv),
                        rendered_sbatch_script_digest=(
                            "sha256:"
                            + hashlib.sha256(
                                bound.sbatch_script or b""
                            ).hexdigest()
                        ),
                        rendered_renderer_revision=bound.renderer_revision,
                    )
                except JobError:
                    return Admission(
                        ADMISSION_DENIED,
                        code="managed_settings_invalid",
                    )
            else:
                rendered = getattr(plan, "rendered", None)
                argv = tuple(getattr(rendered, "sbatch_argv", ()) or ())
                srun_argv = tuple(getattr(rendered, "srun_argv", ()) or ())
                if rendered is not None and argv:
                    script_bytes = getattr(rendered, "sbatch_script", None) or b""
                    try:
                        record = replace(
                            record,
                            rendered_sbatch_argv=argv,
                            rendered_srun_argv=srun_argv,
                            rendered_renderer_revision=getattr(
                                rendered, "renderer_revision", None
                            ),
                            rendered_sbatch_script_digest=(
                                "sha256:"
                                + hashlib.sha256(script_bytes).hexdigest()
                            ),
                        )
                    except JobError:
                        pass
            try:
                persisted_settings = (
                    record.settings if record.settings else settings
                )
                self._persist_new_job(
                    record,
                    dispatch_token,
                    settings=persisted_settings,
                    now=when,
                )
            except Exception:  # noqa: BLE001 - disk failure fails closed
                return Admission(
                    ADMISSION_DENIED, code="state_write_failed"
                )
            return Admission(
                ADMISSION_RESERVED,
                record=record,
                dispatch_token=dispatch_token,
            )

    def authorize_dispatch(
        self,
        job_id: str,
        dispatch_token: str,
        snapshot: Any,
        *,
        now: float | None = None,
    ) -> Admission:
        """Recheck grants/revision under the guard and mark submitting.

        The lock is released before returning; the caller performs the remote
        submission outside any durable lock.  A revoked/stale unsent intent is
        aborted and released exactly once.
        """
        when = _now() if now is None else float(now)
        validate_job_id(job_id)
        try:
            outer = self.load_record(job_id)
        except JobNotFound:
            return Admission(ADMISSION_DENIED, code="job_not_found")
        try:
            with self._record_guard(outer):
                record = self.load_record(job_id)
                if not isinstance(dispatch_token, str) or not dispatch_token:
                    return Admission(
                        ADMISSION_DENIED,
                        record=record,
                        code="invalid_dispatch_token",
                    )
                submission = self.load_submission(job_id) or {}
                if submission.get("dispatch_token") != dispatch_token:
                    return Admission(
                        ADMISSION_DENIED,
                        record=record,
                        code="invalid_dispatch_token",
                    )
                if record.state == TERMINAL:
                    return Admission(
                        ADMISSION_DENIED, record=record, code="job_terminal"
                    )
                status = submission.get("status")
                if record.state != SUBMITTING or status != "intent":
                    return Admission(
                        ADMISSION_DENIED, record=record, code="already_dispatched"
                    )
                if record.policy_revision != snapshot.revision:
                    aborted = self._abort_unsent_locked(
                        record, "stale_policy", when
                    )
                    return Admission(
                        ADMISSION_DENIED, record=aborted, code="stale_policy"
                    )
                if (
                    not record.environment
                    or not record.deployment_id
                    or not record.deployment_identity
                    or not record.recipe_build_revision
                ):
                    aborted = self._abort_unsent_locked(
                        record, "managed_binding_incomplete", when
                    )
                    return Admission(
                        ADMISSION_DENIED,
                        record=aborted,
                        code="managed_binding_incomplete",
                    )
                record_is_preset = (
                    record.schema_version == 4
                    or record.preset_alias is not None
                )
                if record_is_preset and not _preset_record_identity_valid(record):
                    aborted = self._abort_unsent_locked(
                        record, "managed_binding_incomplete", when
                    )
                    return Admission(
                        ADMISSION_DENIED,
                        record=aborted,
                        code="managed_binding_incomplete",
                    )
                denial = _recheck_grants_for_fields(
                    snapshot,
                    principal=record.owner_client_id,
                    target=record.target,
                    kind=record.kind,
                    queue=record.queue,
                    partition=record.partition,
                    resources=record.resources,
                    walltime_minutes=record.walltime_minutes,
                    root_mode=record.root_mode,
                    home=record.home,
                    environment=record.environment,
                    preset_alias=(
                        record.preset_alias if record_is_preset else None
                    ),
                    selector=record.selector if record_is_preset else None,
                    preset_binding_digest=(
                        record.preset_binding_digest
                        if record_is_preset
                        else None
                    ),
                    preset_lock_digest=(
                        record.preset_lock_digest if record_is_preset else None
                    ),
                    preset_parent_chain=(
                        record.preset_parent_chain
                        if record_is_preset
                        else None
                    ),
                )
                if denial is not None:
                    aborted = self._abort_unsent_locked(record, denial, when)
                    return Admission(ADMISSION_DENIED, record=aborted, code=denial)
                # Persist the authorization marker before releasing the guard so a
                # crash after this point can never be retried as a new dispatch.
                self._update_submission(
                    record,
                    now=when,
                    status="submitting",
                    dispatch_state="submitting",
                    authorized_at=when,
                    dispatch_lease=_new_dispatch_lease(),
                    reservation_lease=None,
                )
                record.updated_at = when
                record.uncertainty_code = None
                record.revision += 1
                self.save_record(record)
                return Admission(
                    ADMISSION_RESERVED,
                    record=record,
                    dispatch_token=dispatch_token,
                )
        except Exception:
            # Guard acquisition/dispatch-preparation failed.  When the marker
            # was already persisted but the record save failed, clear the
            # dispatch lease and quarantine the record as uncertain so an
            # operator release/reconcile is not blocked until pid death.
            with contextlib.suppress(Exception):
                self._cleanup_failed_authorization(
                    job_id, dispatch_token, now=when
                )
            with contextlib.suppress(Exception):
                self.abort_unsent_intent(
                    job_id,
                    "dispatch_preparation_failed",
                    now=when,
                    dispatch_token=dispatch_token,
                )
            raise

    def record_ack(
        self,
        job_id: str,
        slurm_job_id: str,
        cluster: str | None = None,
        *,
        now: float | None = None,
    ) -> JobRecord:
        """Idempotently persist a scheduler acknowledgement (charge held)."""
        when = _now() if now is None else float(now)
        validate_job_id(job_id)
        if not _valid_slurm_id(str(slurm_job_id)):
            raise JobError(f"invalid scheduler job id: {slurm_job_id!r}")

        def save_reopened(
            record: JobRecord,
            scheduler_payload: Mapping[str, Any],
            submission_updates: Mapping[str, Any] | None = None,
            terminal_payload: Mapping[str, Any] | None = None,
        ) -> None:
            # Persist the reopened/reclassified job.json first: after this the
            # durable charge/identity is authoritative.  If that write fails
            # (crash injection / ENOSPC), still best-effort publish the
            # scheduler/submission evidence so reconciliation can reopen the
            # record conservatively from durable late/conflict-ack files.
            try:
                self.save_record(record)
            except BaseException:
                with contextlib.suppress(Exception):
                    self.save_scheduler(record.job_id, scheduler_payload)
                if submission_updates is not None:
                    with contextlib.suppress(Exception):
                        self._update_submission(
                            record, now=when, **dict(submission_updates)
                        )
                raise
            self.save_scheduler(record.job_id, scheduler_payload)
            if submission_updates is not None:
                self._update_submission(
                    record, now=when, **dict(submission_updates)
                )
            if terminal_payload is not None:
                self.save_terminal(record.job_id, terminal_payload)

        outer = self.load_record(job_id)
        with self._record_guard(outer):
            record = self.load_record(job_id)
            sid = str(slurm_job_id).strip()
            known_ids = _known_scheduler_ids(record)

            # Duplicate acknowledgement for any already-tracked scheduler id.
            # Never let a repeated primary/conflict ack erase conflict state
            # while another accepted id is still tracked.
            if sid in known_ids:
                if record.state == TERMINAL:
                    if record.slurm_job_id == sid:
                        return record
                    if _record_has_conflict_ids(record):
                        return record
                elif _record_has_conflict_ids(
                    record
                ) or record.uncertainty_code == "scheduler_id_conflict":
                    return record

            if record.slurm_job_id and record.slurm_job_id != sid:
                if record.state == TERMINAL:
                    # A different accepted id arrived after this record was
                    # terminal (for example a retried/raced submit).  Reopen
                    # the record as an uncertain charged conflict owned by
                    # reconciliation so the second accepted job cannot leak
                    # untracked/uncharged; preserve the old terminal evidence.
                    old_sid = str(record.slurm_job_id)
                    all_ids = list(_known_scheduler_ids(record))
                    if sid not in all_ids:
                        all_ids.append(sid)
                    resolved = set(record.resolved_slurm_job_ids)
                    resolved.add(old_sid)
                    record.slurm_job_id = sid
                    record.conflicting_slurm_job_ids = tuple(
                        item for item in all_ids if item != sid
                    )
                    record.resolved_slurm_job_ids = tuple(
                        item for item in all_ids if item in resolved
                    )
                    if cluster is not None:
                        record.cluster = cluster
                    record.state = SUBMISSION_UNKNOWN
                    record.charged = True
                    record.uncertainty_code = "scheduler_id_conflict"
                    record.terminal_reason = None
                    record.terminal_at = None
                    record.scheduler_state = None
                    record.scheduler_status = None
                    record.scheduler_code = None
                    self.reset_reopened_terminal_readiness(record)
                    record.updated_at = when
                    record.revision += 1
                    existing_terminal = self.load_terminal(record.job_id)
                    old_terminal_evidence = (
                        dict(existing_terminal)
                        if isinstance(existing_terminal, Mapping)
                        else None
                    )
                    scheduler_payload = {
                        "slurm_job_id": record.slurm_job_id,
                        "cluster": record.cluster,
                        "scheduler_state": record.scheduler_state,
                        "managed_job_id": record.job_id,
                        "scheduler_binding": record.scheduler_binding,
                        "late_ack": True,
                        "conflicting_ack": True,
                        "previous_slurm_job_id": old_sid,
                        "conflicting_slurm_job_ids": list(
                            record.conflicting_slurm_job_ids
                        ),
                        "resolved_slurm_job_ids": list(
                            record.resolved_slurm_job_ids
                        ),
                        "updated_at": when,
                    }
                    submission_updates: dict[str, Any] = {
                        "status": "unknown",
                        "dispatch_state": "late_ack",
                        "slurm_job_id": record.slurm_job_id,
                        "accepted_at": when,
                        "late_ack": True,
                        "conflict_ack": True,
                        "previous_slurm_job_id": old_sid,
                        "conflicting_slurm_job_id": old_sid,
                        "conflicting_slurm_job_ids": list(
                            record.conflicting_slurm_job_ids
                        ),
                        "resolved_slurm_job_ids": list(
                            record.resolved_slurm_job_ids
                        ),
                        "uncertainty_code": "scheduler_id_conflict",
                        "dispatch_lease": None,
                    }
                    if old_terminal_evidence is not None:
                        submission_updates[
                            "superseded_terminal"
                        ] = old_terminal_evidence
                    terminal_payload: dict[str, Any] | None = None
                    if old_terminal_evidence is not None:
                        superseded = dict(old_terminal_evidence)
                        superseded.update(
                            {
                                "superseded": True,
                                "superseded_reason": "conflicting_scheduler_ack",
                                "conflicting_slurm_job_id": sid,
                                "superseded_at": when,
                            }
                        )
                        terminal_payload = superseded
                    save_reopened(
                        record,
                        scheduler_payload,
                        submission_updates,
                        terminal_payload,
                    )
                    return record

                # Active record received a second accepted scheduler id.  Keep
                # both ids durable and quarantine as a charged conflict state:
                # reconciliation verifies every unresolved id before release.
                all_ids = list(known_ids)
                if sid not in all_ids:
                    all_ids.append(sid)
                resolved = set(record.resolved_slurm_job_ids)
                record.conflicting_slurm_job_ids = tuple(
                    item for item in all_ids if item != record.slurm_job_id
                )
                record.resolved_slurm_job_ids = tuple(
                    item for item in all_ids if item in resolved
                )
                if record.state == STOPPING:
                    # A conflicting ack must not clobber an explicit stop:
                    # keep STOPPING/CANCELLING so reconciliation can only
                    # release it through authoritative terminal evidence.
                    record.scheduler_state = "CANCELLING"
                else:
                    record.state = SUBMISSION_UNKNOWN
                    record.scheduler_state = None
                    record.scheduler_status = None
                    record.scheduler_code = None
                record.charged = True
                record.uncertainty_code = "scheduler_id_conflict"
                record.terminal_reason = None
                record.terminal_at = None
                record.updated_at = when
                record.revision += 1
                scheduler_payload = {
                    "slurm_job_id": record.slurm_job_id,
                    "cluster": record.cluster,
                    "scheduler_state": record.scheduler_state,
                    "managed_job_id": record.job_id,
                    "scheduler_binding": record.scheduler_binding,
                    "conflicting_ack": True,
                    "conflicting_slurm_job_id": sid,
                    "conflicting_slurm_job_ids": list(
                        record.conflicting_slurm_job_ids
                    ),
                    "resolved_slurm_job_ids": list(
                        record.resolved_slurm_job_ids
                    ),
                    "updated_at": when,
                }
                submission_updates = {
                    "status": "unknown",
                    "dispatch_state": "conflict",
                    "accepted_at": when,
                    "conflicting_slurm_job_id": sid,
                    "conflicting_slurm_job_ids": list(
                        record.conflicting_slurm_job_ids
                    ),
                    "resolved_slurm_job_ids": list(
                        record.resolved_slurm_job_ids
                    ),
                    "uncertainty_code": "scheduler_id_conflict",
                    "dispatch_lease": None,
                }
                save_reopened(record, scheduler_payload, submission_updates)
                return record

            if record.state == TERMINAL:
                if record.slurm_job_id == sid:
                    # Duplicate acknowledgement for an already-persisted
                    # terminal scheduler id is idempotent.
                    return record
                # The scheduler accepted a job after this record was released
                # terminal (for example an operator release raced the submit).
                # Quarantine the accepted id in an uncertain non-terminal state
                # so reconciliation owns it and the charge is retained.
                all_ids = list(_known_scheduler_ids(record))
                if sid not in all_ids:
                    all_ids.append(sid)
                resolved = set(record.resolved_slurm_job_ids)
                record.slurm_job_id = sid
                record.conflicting_slurm_job_ids = tuple(
                    item for item in all_ids if item != sid
                )
                record.resolved_slurm_job_ids = tuple(
                    item for item in all_ids if item in resolved
                )
                if cluster is not None:
                    record.cluster = cluster
                record.state = SUBMISSION_UNKNOWN
                record.charged = True
                record.uncertainty_code = "accepted_after_terminal"
                record.terminal_reason = None
                record.terminal_at = None
                record.scheduler_state = None
                record.scheduler_status = None
                record.scheduler_code = None
                self.reset_reopened_terminal_readiness(record)
                record.updated_at = when
                record.revision += 1
                existing_terminal = self.load_terminal(record.job_id)
                scheduler_payload = {
                    "slurm_job_id": record.slurm_job_id,
                    "cluster": record.cluster,
                    "scheduler_state": record.scheduler_state,
                    "managed_job_id": record.job_id,
                    "scheduler_binding": record.scheduler_binding,
                    "late_ack": True,
                    "conflicting_slurm_job_ids": list(
                        record.conflicting_slurm_job_ids
                    ),
                    "resolved_slurm_job_ids": list(
                        record.resolved_slurm_job_ids
                    ),
                    "updated_at": when,
                }
                submission_updates = {
                    "status": "unknown",
                    "dispatch_state": "late_ack",
                    "slurm_job_id": record.slurm_job_id,
                    "accepted_at": when,
                    "late_ack": True,
                    "uncertainty_code": "accepted_after_terminal",
                    "conflicting_slurm_job_ids": list(
                        record.conflicting_slurm_job_ids
                    ),
                    "resolved_slurm_job_ids": list(
                        record.resolved_slurm_job_ids
                    ),
                    "dispatch_lease": None,
                }
                terminal_payload = None
                if isinstance(existing_terminal, Mapping):
                    superseded = dict(existing_terminal)
                    superseded.update(
                        {
                            "superseded": True,
                            "superseded_reason": "late_scheduler_ack",
                            "late_slurm_job_id": record.slurm_job_id,
                            "superseded_at": when,
                        }
                    )
                    terminal_payload = superseded
                save_reopened(
                    record,
                    scheduler_payload,
                    submission_updates,
                    terminal_payload,
                )
                return record

            record.slurm_job_id = sid
            if cluster is not None:
                record.cluster = cluster
            if record.state in (SUBMITTING, SUBMISSION_UNKNOWN):
                transition(record, PENDING, now=when)
            else:
                record.updated_at = when
            record.uncertainty_code = None
            self.save_scheduler(
                record.job_id,
                {
                    "slurm_job_id": record.slurm_job_id,
                    "cluster": record.cluster,
                    "scheduler_state": record.scheduler_state,
                    "managed_job_id": record.job_id,
                    "scheduler_binding": record.scheduler_binding,
                    "updated_at": when,
                },
            )
            self._update_submission(
                record,
                now=when,
                status="accepted",
                dispatch_state="submitted",
                accepted_at=when,
                dispatch_lease=None,
            )
            record.revision += 1
            self.save_record(record)
            return record

    def record_uncertain(
        self,
        job_id: str,
        code: str = "submit_uncertain",
        *,
        reason: str | None = None,
        now: float | None = None,
    ) -> JobRecord:
        """Mark an ambiguous outcome; the full charge is retained."""
        when = _now() if now is None else float(now)
        validate_job_id(job_id)
        outer = self.load_record(job_id)
        with self._record_guard(outer):
            record = self.load_record(job_id)
            if record.state == TERMINAL:
                return record
            record.uncertainty_code = code
            if record.state == SUBMITTING:
                transition(
                    record,
                    SUBMISSION_UNKNOWN,
                    reason=reason or code,
                    now=when,
                )
            else:
                record.updated_at = when
            self._update_submission(
                record,
                now=when,
                status="unknown",
                uncertainty_code=code,
                dispatch_lease=None,
            )
            record.revision += 1
            self.save_record(record)
            return record

    def record_rejection(
        self,
        job_id: str,
        reason: str = "scheduler_rejected",
        *,
        now: float | None = None,
        failure_diagnostics: Sequence[object] | None = None,
    ) -> JobRecord:
        """Definitive rejection proving no job exists; release once."""
        when = _now() if now is None else float(now)
        validate_job_id(job_id)
        outer = self.load_record(job_id)
        with self._record_guard(outer):
            record = self.load_record(job_id)
            clean_diagnostics = sanitize_failure_diagnostics(
                failure_diagnostics,
                secrets=failure_diagnostic_secrets(record),
            )
            if record.state == TERMINAL:
                if clean_diagnostics:
                    self.attach_failure_diagnostics_if_missing(
                        job_id, clean_diagnostics
                    )
                if (
                    record.charged
                    and not terminal_activation_cancel_pending(record)
                    and not (
                        _record_has_conflict_ids(record)
                        and _unresolved_scheduler_ids(record)
                    )
                ):
                    record.charged = False
                    record.updated_at = when
                    record.revision += 1
                    self.save_record(record)
                return record
            if _record_has_conflict_ids(
                record
            ) and _unresolved_scheduler_ids(record):
                # A single rejection cannot release a record that tracks other
                # accepted scheduler ids.
                record.charged = True
                record.uncertainty_code = "scheduler_id_conflict"
                record.updated_at = when
                record.revision += 1
                self.save_record(record)
                return record
            transition(record, TERMINAL, reason=reason, now=when)
            record.charged = False
            record.uncertainty_code = None
            terminal_payload: dict[str, Any] = {
                "state": record.state,
                "reason": record.terminal_reason,
                "scheduler_state": record.scheduler_state,
                "slurm_job_id": record.slurm_job_id,
                "at": record.terminal_at,
                "authoritative": True,
                "rejected": True,
            }
            submission_updates: dict[str, Any] = {
                "status": "rejected",
                "dispatch_state": "rejected",
                "dispatch_lease": None,
            }
            if clean_diagnostics:
                terminal_payload["failure_diagnostics"] = clean_diagnostics
                submission_updates["failure_diagnostics"] = clean_diagnostics
            self.save_terminal(record.job_id, terminal_payload)
            self._update_submission(
                record,
                now=when,
                **submission_updates,
            )
            record.revision += 1
            self.save_record(record)
            return record

    def record_terminal(
        self,
        job_id: str,
        reason: str = "terminal",
        *,
        scheduler_state: str | None = None,
        scheduler_absent: bool | None = None,
        slurm_job_id: str | None = None,
        retain_charge: bool = False,
        now: float | None = None,
    ) -> JobRecord:
        """Persist authoritative terminal evidence and release the charge once.

        When a scheduler-id conflict is tracked, one terminal observation is
        folded into the durable conflict state and the charge is retained until
        every accepted id is terminal/proven absent.
        """
        when = _now() if now is None else float(now)
        validate_job_id(job_id)
        outer = self.load_record(job_id)
        with self._record_guard(outer):
            record = self.load_record(job_id)
            if record.state == TERMINAL:
                if record.charged and not (
                    _record_has_conflict_ids(record)
                    and _unresolved_scheduler_ids(record)
                ):
                    record.charged = False
                    record.updated_at = when
                    record.revision += 1
                    self.save_record(record)
                return record
            explicit_sid = str(slurm_job_id) if slurm_job_id is not None else None
            if explicit_sid is not None and record.slurm_job_id is None:
                record.slurm_job_id = explicit_sid
            if scheduler_state is not None:
                record.scheduler_state = (
                    normalize_scheduler_state(scheduler_state)
                    or scheduler_state
                )
            target_sid = (
                explicit_sid
                if explicit_sid is not None
                else record.slurm_job_id
            )
            track_conflict = _record_has_conflict_ids(record) or (
                explicit_sid is not None
                and record.slurm_job_id is not None
                and explicit_sid != record.slurm_job_id
            )
            if explicit_sid is not None and record.slurm_job_id is not None and explicit_sid != record.slurm_job_id:
                known = list(_known_scheduler_ids(record))
                if explicit_sid not in known:
                    known.append(explicit_sid)
                record.conflicting_slurm_job_ids = tuple(
                    item for item in known if item != record.slurm_job_id
                )
            if track_conflict:
                final = _promote_resolved_primary(
                    record, resolved_ids=(target_sid,)
                )
                if not final:
                    record.charged = True
                    record.uncertainty_code = "scheduler_id_conflict"
                    record.updated_at = when
                    record.revision += 1
                    self.save_record(record)
                    other_id = (
                        record.conflicting_slurm_job_ids[-1]
                        if record.conflicting_slurm_job_ids
                        else None
                    )
                    self.save_scheduler(
                        record.job_id,
                        {
                            "slurm_job_id": record.slurm_job_id,
                            "cluster": record.cluster,
                            "scheduler_state": record.scheduler_state,
                            "managed_job_id": record.job_id,
                            "scheduler_binding": record.scheduler_binding,
                            "conflicting_slurm_job_ids": list(
                                record.conflicting_slurm_job_ids
                            ),
                            "resolved_slurm_job_ids": list(
                                record.resolved_slurm_job_ids
                            ),
                            "updated_at": when,
                        },
                    )
                    self._update_submission(
                        record,
                        now=when,
                        status="unknown",
                        conflicting_slurm_job_id=other_id,
                        conflicting_slurm_job_ids=list(
                            record.conflicting_slurm_job_ids
                        ),
                        resolved_slurm_job_ids=list(
                            record.resolved_slurm_job_ids
                        ),
                        uncertainty_code="scheduler_id_conflict",
                        dispatch_lease=None,
                    )
                    return record
            transition(
                record,
                TERMINAL,
                reason=reason,
                scheduler_state=record.scheduler_state,
                now=when,
            )
            record.charged = bool(retain_charge)
            record.uncertainty_code = (
                "activation_cancel_pending" if retain_charge else None
            )
            terminal_payload: dict[str, Any] = {
                "state": record.state,
                "reason": record.terminal_reason,
                "scheduler_state": record.scheduler_state,
                "slurm_job_id": record.slurm_job_id,
                "at": record.terminal_at,
                "authoritative": True,
            }
            if scheduler_absent is not None:
                terminal_payload["scheduler_absent"] = bool(scheduler_absent)
            if record.conflicting_slurm_job_ids or record.resolved_slurm_job_ids:
                terminal_payload["conflicting_slurm_job_ids"] = list(
                    record.conflicting_slurm_job_ids
                )
                terminal_payload["resolved_slurm_job_ids"] = list(
                    record.resolved_slurm_job_ids
                )
            self.save_terminal(record.job_id, terminal_payload)
            update_fields: dict[str, Any] = {
                "status": "terminal",
                "dispatch_state": "terminal",
                "terminal_reason": record.terminal_reason,
                "dispatch_lease": None,
            }
            if record.conflicting_slurm_job_ids or record.resolved_slurm_job_ids:
                update_fields["conflicting_slurm_job_ids"] = list(
                    record.conflicting_slurm_job_ids
                )
                update_fields["resolved_slurm_job_ids"] = list(
                    record.resolved_slurm_job_ids
                )
            self._update_submission(record, now=when, **update_fields)
            record.revision += 1
            self.save_record(record)
            return record

    def confirm_terminal_cancellation(
        self,
        job_id: str,
        *,
        cancel_outcome: str = "scheduler_cancelled",
        operator: str | None = None,
        release_reason: str | None = None,
        scheduler_evidence: str | None = None,
        confirmed_absent: bool = False,
        scheduler_absent: bool = False,
        now: float | None = None,
    ) -> JobRecord:
        """Persist that a terminal job's scheduler cancellation is confirmed.

        Returns the current record.  Callers must check that the record is
        still TERMINAL and uncharged before releasing quota or reporting
        success, because a concurrent late acknowledgement may have reopened
        it.
        """
        when = _now() if now is None else float(now)
        validate_job_id(job_id)
        if (
            not isinstance(cancel_outcome, str)
            or not cancel_outcome
            or len(cancel_outcome) > 128
            or any(
                ch in cancel_outcome
                for ch in ("\x00", "\r", "\n", ":", " ")
            )
            or not cancel_outcome.replace("_", "").isalnum()
        ):
            raise JobError("invalid cancellation outcome")
        clean_operator: str | None = None
        clean_reason: str | None = None
        clean_evidence: str | None = None
        if operator is not None:
            if (
                not isinstance(operator, str)
                or not operator.strip()
                or len(operator) > 128
            ):
                raise JobError("operator release requires a valid operator")
            if "\x00" in operator or "\r" in operator:
                raise JobError("operator release operator is invalid")
            clean_operator = operator.strip()
            if (
                not isinstance(release_reason, str)
                or not release_reason.strip()
                or len(release_reason) > 1024
            ):
                raise JobError(
                    "operator release requires a bounded non-empty reason"
                )
            if "\x00" in release_reason or "\r" in release_reason:
                raise JobError(
                    "operator release reason contains a forbidden character"
                )
            clean_reason = release_reason.strip()
            if scheduler_evidence is None:
                clean_evidence = ""
            else:
                if (
                    not isinstance(scheduler_evidence, str)
                    or len(scheduler_evidence) > 2048
                ):
                    raise JobError(
                        "operator release evidence is invalid or too large"
                    )
                if (
                    "\x00" in scheduler_evidence
                    or "\r" in scheduler_evidence
                ):
                    raise JobError(
                        "operator release evidence contains a forbidden character"
                    )
                clean_evidence = scheduler_evidence.strip()
            if not isinstance(confirmed_absent, bool):
                raise JobError("confirmed_absent must be a boolean")
        outer = self.load_record(job_id)
        with self._record_guard(outer):
            record = self.load_record(job_id)
            if record.state != TERMINAL:
                return record
            reason = record.terminal_reason
            marker = ACTIVATION_CANCEL_MARKER
            if isinstance(reason, str) and marker in reason:
                base = reason.rsplit(marker, 1)[0]
                new_reason = (
                    f"{base}:{cancel_outcome}"
                    if base
                    else cancel_outcome
                )
            else:
                new_reason = reason
            provenance_changed = False
            if clean_operator is not None:
                if (
                    record.operator_released is not True
                    or record.operator != clean_operator
                    or record.release_reason != clean_reason
                    or record.scheduler_evidence != clean_evidence
                    or record.confirmed_absent != bool(confirmed_absent)
                ):
                    provenance_changed = True
            if (
                not record.charged
                and new_reason == reason
                and not provenance_changed
            ):
                return record
            record.terminal_reason = new_reason
            record.charged = False
            if record.uncertainty_code == "activation_cancel_pending":
                record.uncertainty_code = None
            submission_extra: dict[str, Any] = {}
            if clean_operator is not None:
                record.operator_released = True
                record.operator = clean_operator
                record.release_reason = clean_reason
                record.scheduler_evidence = clean_evidence
                record.confirmed_absent = bool(confirmed_absent)
                submission_extra = {
                    "operator_released": True,
                    "operator": clean_operator,
                    "release_reason": clean_reason,
                    "scheduler_evidence": clean_evidence,
                    "confirmed_absent": bool(confirmed_absent),
                }
            record.updated_at = when
            record.revision += 1
            self.save_record(record)
            existing = self.load_terminal(job_id)
            payload = (
                dict(existing) if isinstance(existing, Mapping) else {}
            )
            payload.update(
                {
                    "state": record.state,
                    "reason": record.terminal_reason,
                    "scheduler_state": record.scheduler_state,
                    "slurm_job_id": record.slurm_job_id,
                    "at": record.terminal_at,
                    "authoritative": True,
                    "cancel_confirmed": True,
                    "scheduler_absent": bool(scheduler_absent),
                }
            )
            if clean_operator is not None:
                payload.update(submission_extra)
            self.save_terminal(job_id, payload)
            self._update_submission(
                record,
                now=when,
                status="released" if clean_operator is not None else "terminal",
                dispatch_state=(
                    "released" if clean_operator is not None else "terminal"
                ),
                terminal_reason=record.terminal_reason,
                dispatch_lease=None,
                **submission_extra,
            )
            return record

    @staticmethod
    def _read_lock_file(path: Path) -> dict[str, Any] | None:
        return _read_json(path)

    @classmethod
    def _inspect_lock_file(
        cls, path: Path
    ) -> tuple[str, dict[str, Any] | None, os.stat_result | None]:
        """Classify a lock path as missing, valid JSON dict, or corrupt.

        ``_read_json`` intentionally maps malformed/unreadable files to
        ``None`` for state payloads; locks must distinguish that from a
        genuinely absent lock file, otherwise a corrupt lock can never become
        stale and blocks every waiter forever.
        """
        try:
            st = os.lstat(path)
        except FileNotFoundError:
            return "missing", None, None
        except OSError:
            return "corrupt", None, None
        try:
            with open(path, "r", encoding="utf-8") as handle:
                payload = json.load(handle)
        except (FileNotFoundError, NotADirectoryError):
            return "missing", None, None
        except (OSError, ValueError):
            return "corrupt", None, st
        if not isinstance(payload, dict):
            return "corrupt", None, st
        return "ok", payload, st

    @classmethod
    def _lock_file_is_stale(cls, path: Path, *, now: float | None = None) -> bool:
        status, payload, _stat = cls._inspect_lock_file(path)
        if status == "missing":
            return False
        if status == "corrupt" or payload is None:
            return True
        lease = payload.get("lease_until")
        if not isinstance(lease, (int, float)) or isinstance(lease, bool):
            return True
        if not math.isfinite(float(lease)):
            return True
        current = _now() if now is None else float(now)
        host = payload.get("host")
        if host == socket.gethostname():
            boot = payload.get("boot_id")
            if boot and boot != _boot_id():
                return True
            pid = payload.get("pid")
            if (
                not isinstance(pid, int)
                or isinstance(pid, bool)
                or not _pid_alive(pid)
            ):
                return True
            recorded_ticks = payload.get("start_ticks")
            live_ticks = _proc_start_ticks(pid)
            recorded_valid = isinstance(recorded_ticks, int) and not isinstance(
                recorded_ticks, bool
            )
            live_valid = isinstance(live_ticks, int) and not isinstance(
                live_ticks, bool
            )
            if recorded_valid and live_valid:
                if recorded_ticks != live_ticks:
                    return True
                # A live local process with matching start ticks still owns the
                # lock even when its wall-clock lease expired (long
                # refresh/sbatch operations).  Only a dead/recycled pid or
                # another boot is stale.
                return False
            # Start ticks are missing/malformed (or /proc is unavailable), so
            # local pid liveness cannot grant indefinite authority.  Fall back
            # to the durable lease deadline.
            return float(lease) <= current
        return float(lease) <= current

    @staticmethod
    def _publish_lock_locked(path: Path, tmp: Path) -> bool:
        """Publish a fully written lock file without replacing a live one.

        Callers hold :func:`_lock_guard`.  ``link`` is the atomic no-replace
        primitive; when the filesystem rejects hard links the guarded
        absence check plus atomic ``rename`` publishes the complete file
        without ever exposing a torn/empty lock.
        """
        try:
            os.link(tmp, path)
            return True
        except FileExistsError:
            return False
        except OSError as exc:
            if exc.errno not in (
                errno.EPERM,
                errno.ENOTSUP,
                errno.EOPNOTSUPP,
                errno.EXDEV,
            ):
                raise
        try:
            os.lstat(path)
        except FileNotFoundError:
            pass
        else:
            return False
        os.rename(tmp, path)
        return True

    def _acquire_file_lock(
        self,
        path: Path,
        *,
        timeout: float,
        lease_seconds: float,
        poll_interval: float,
        identity: str | None = None,
        auto_renew: bool = False,
        renew_interval: float | None = None,
    ) -> _FileLock:
        self._ensure_dir(path.parent)
        deadline = time.monotonic() + float(timeout)
        while True:
            owner = _owner_payload(lease_seconds=lease_seconds, identity=identity)
            data = json.dumps(owner, sort_keys=True).encode("utf-8")
            tmp = path.with_name(
                f".{path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex}"
            )
            try:
                fd = os.open(
                    tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600
                )
                try:
                    _write_all(fd, data)
                    os.fsync(fd)
                finally:
                    os.close(fd)
                acquired_stat: os.stat_result | None = None
                with _lock_guard(path):
                    status, payload, st = self._inspect_lock_file(path)
                    token = (
                        payload.get("token")
                        if isinstance(payload, dict)
                        else None
                    )
                    if status != "missing" and self._lock_file_is_stale(path):
                        self._unlink_if_token_locked(
                            path, token, expected_stat=st
                        )
                        status, _payload, _st = self._inspect_lock_file(path)
                    if status == "missing":
                        if self._publish_lock_locked(path, tmp):
                            _fsync_dir(path.parent)
                            acquired_stat = os.lstat(path)
                if acquired_stat is not None:
                    lock = _FileLock(path, owner, stat=acquired_stat)
                    if auto_renew:
                        lock.start_renewal(
                            lease_seconds=lease_seconds,
                            interval=renew_interval,
                        )
                    return lock
            finally:
                with contextlib.suppress(OSError):
                    os.unlink(tmp)
            if time.monotonic() >= deadline:
                raise LockTimeout(path, timeout)
            time.sleep(poll_interval)

    @staticmethod
    def _unlink_if_token_locked(
        path: Path,
        token: str | None,
        *,
        expected_stat: os.stat_result | None = None,
    ) -> None:
        """Remove a stale lock while the ownership guard is held."""
        try:
            current_stat = os.lstat(path)
        except (FileNotFoundError, OSError):
            return
        if expected_stat is not None and (
            current_stat.st_dev != expected_stat.st_dev
            or current_stat.st_ino != expected_stat.st_ino
        ):
            return
        status, payload, _stat = JobStore._inspect_lock_file(path)
        if status == "missing":
            return
        if status == "ok" and payload is not None:
            current_token = payload.get("token")
            if token is not None and current_token != token:
                return
            if token is None and (
                current_token is not None or expected_stat is None
            ):
                return
        else:
            if expected_stat is None:
                return
        with contextlib.suppress(OSError):
            os.unlink(path)
            _fsync_dir(path.parent)

    @staticmethod
    def _unlink_if_token(
        path: Path,
        token: str | None,
        *,
        expected_stat: os.stat_result | None = None,
    ) -> None:
        """Remove a stale lock only if the observed instance is unchanged."""
        if not path.parent.is_dir():
            return
        with contextlib.suppress(OSError):
            with _lock_guard(path):
                JobStore._unlink_if_token_locked(
                    path, token, expected_stat=expected_stat
                )


# ---------------------------------------------------------------------------
# Atomic file helpers
# ---------------------------------------------------------------------------


def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:  # pragma: no cover - defensive
            raise OSError("short write")
        view = view[written:]


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError as exc:  # some filesystems refuse directory fsync
        if exc.errno not in (errno.EINVAL, errno.ENOTSUP, errno.EBADF):
            raise
    finally:
        os.close(fd)


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex}")
    fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        _write_all(fd, data)
        os.fsync(fd)
    except BaseException:
        os.close(fd)
        with contextlib.suppress(OSError):
            os.unlink(tmp)
        raise
    else:
        os.close(fd)
    os.replace(tmp, path)
    _fsync_dir(path.parent)


def _atomic_write_json(path: Path, payload: Mapping[str, Any]) -> None:
    text = json.dumps(payload, sort_keys=True, indent=2, default=str) + "\n"
    _atomic_write_bytes(path, text.encode("utf-8"))


def _cluster_terminal_state_dir(record: JobRecord) -> str | None:
    """Validate the frozen cluster-side per-job state directory of a record.

    Only the canonical managed layout ``<storage>/<system>/state/jobs/<job_id>``
    is accepted; the gateway-local state root is deliberately not used for
    sandbox marker evidence.
    """
    settings = record.settings if isinstance(record.settings, Mapping) else {}
    state_dir = settings.get("COMPUTEMCP_STATE_DIR")
    if not isinstance(state_dir, str) or not state_dir.startswith("/"):
        return None
    if settings.get("COMPUTEMCP_JOB_ID") != record.job_id:
        return None
    settings_path = record.settings_path
    if (
        not isinstance(settings_path, str)
        or not settings_path.startswith(state_dir + "/")
    ):
        return None
    if "/" in settings_path[len(state_dir) + 1:]:
        return None
    parts = state_dir.split("/")
    if (
        len(parts) < 5
        or parts[-1] != record.job_id
        or parts[-2] != "jobs"
        or parts[-3] != "state"
    ):
        return None
    if any(part in ("", ".", "..") for part in parts[1:]):
        return None
    if any(ch in state_dir for ch in ("\x00", "\r", "\n")):
        return None
    return state_dir


def _read_json(path: Path) -> dict[str, Any] | None:
    try:
        with open(path, "r", encoding="utf-8") as handle:
            payload = json.load(handle)
    except (FileNotFoundError, NotADirectoryError):
        return None
    except (OSError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None
    return payload


# ---------------------------------------------------------------------------
# Persistent rolling-window rate limiter
# ---------------------------------------------------------------------------


class _CorruptRateState(Exception):
    """Persistent rate-limit state is unreadable; fail closed without reset."""


class RateLimiter:
    """Durable rolling 60-second rate limiter per pool/principal/bucket.

    State lives under ``<state_root>/rate/`` and every mutation is serialized
    by the same :class:`PoolGuard` used for admission.  Failed remote calls
    stay counted because callers consume before the RPC and nothing refunds.
    Operator calls use a separate reserved bucket (120/min/pool) and never
    consume or block the agent bucket.
    """

    def __init__(
        self,
        state_root: str | os.PathLike[str],
        snapshot: Any = None,
        *,
        limits: Mapping[str, Any] | None = None,
        window_seconds: int = RATE_WINDOW_SECONDS,
        operator_reserve: int = OPERATOR_RESERVE_PER_POOL_PER_MINUTE,
    ) -> None:
        if (
            isinstance(window_seconds, bool)
            or not isinstance(window_seconds, int)
            or window_seconds <= 0
        ):
            raise ValueError("window_seconds must be a positive integer")
        if (
            isinstance(operator_reserve, bool)
            or not isinstance(operator_reserve, int)
            or operator_reserve <= 0
        ):
            raise ValueError("operator_reserve must be a positive integer")
        self.state_root = Path(state_root)
        self.rate_dir = self.state_root / "rate"
        self._snapshot = snapshot
        self._snapshot_lock = threading.RLock()
        self._limits = limits
        self.window_seconds = window_seconds
        self.waiting_seconds = window_seconds * RATE_WAITING_TTL_MULTIPLIER
        self.operator_reserve = operator_reserve

    def set_snapshot(self, snapshot: Any) -> None:
        with self._snapshot_lock:
            self._snapshot = snapshot

    def _resolve_snapshot(self, snapshot: Any = None) -> Any:
        if snapshot is not None:
            return snapshot
        with self._snapshot_lock:
            return self._snapshot

    def state_path(self, pool_id: str) -> Path:
        if not isinstance(pool_id, str) or not pool_id.strip():
            raise JobError("pool_id must be a non-empty string")
        digest = hashlib.sha256(
            pool_id.encode("utf-8", "surrogatepass")
        ).hexdigest()[:32]
        return self.rate_dir / f"pool-{digest}.json"

    def _limit_for(
        self, pool_id: str, bucket: str, snapshot: Any = None
    ) -> int | None:
        policy_snapshot = self._resolve_snapshot(snapshot)
        attr = {
            "submissions": "max_submissions_per_minute",
            "inspections": "max_inspections_per_minute",
            "tests": "max_tests_per_minute",
        }[bucket]
        if policy_snapshot is not None:
            pool = policy_snapshot.pools.get(pool_id)
            if pool is None:
                return None
            return getattr(pool, attr)
        if self._limits is not None:
            entry = self._limits.get(pool_id)
            if entry is None:
                return None
            if isinstance(entry, Mapping):
                return entry.get(bucket, entry.get(attr))
            return getattr(entry, attr, None)
        return None

    def _load_state(
        self, pool_id: str, path: Path
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        if not path.exists():
            return [], []
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise _CorruptRateState() from exc
        if not isinstance(raw, dict) or raw.get("version") != 1:
            raise _CorruptRateState()
        events = raw.get("events")
        if not isinstance(events, list):
            raise _CorruptRateState()
        parsed: list[dict[str, Any]] = []
        for entry in events:
            if not isinstance(entry, dict):
                raise _CorruptRateState()
            t = entry.get("t")
            principal = entry.get("principal")
            bucket = entry.get("bucket")
            cost = entry.get("cost")
            if (
                isinstance(t, bool)
                or not isinstance(t, (int, float))
                or not math.isfinite(float(t))
            ):
                raise _CorruptRateState()
            if not isinstance(principal, str) or not principal:
                raise _CorruptRateState()
            if bucket not in RATE_BUCKETS:
                raise _CorruptRateState()
            if isinstance(cost, bool) or not isinstance(cost, int) or cost < 1:
                raise _CorruptRateState()
            parsed.append(
                {
                    "t": float(t),
                    "principal": principal,
                    "bucket": bucket,
                    "cost": cost,
                }
            )
        waiting_raw = raw.get("waiting", [])
        if not isinstance(waiting_raw, list):
            raise _CorruptRateState()
        waiting: list[dict[str, Any]] = []
        for entry in waiting_raw:
            if not isinstance(entry, dict):
                raise _CorruptRateState()
            until = entry.get("until")
            since = entry.get("since", 0.0)
            cost = entry.get("cost", 1)
            principal = entry.get("principal")
            bucket = entry.get("bucket")
            if (
                isinstance(until, bool)
                or not isinstance(until, (int, float))
                or not math.isfinite(float(until))
            ):
                raise _CorruptRateState()
            if (
                isinstance(since, bool)
                or not isinstance(since, (int, float))
                or not math.isfinite(float(since))
            ):
                raise _CorruptRateState()
            if isinstance(cost, bool) or not isinstance(cost, int) or cost < 1:
                raise _CorruptRateState()
            if not isinstance(principal, str) or not principal:
                raise _CorruptRateState()
            if bucket not in RATE_BUCKETS:
                raise _CorruptRateState()
            waiting.append(
                {
                    "principal": principal,
                    "bucket": bucket,
                    "until": float(until),
                    "since": float(since),
                    "cost": cost,
                }
            )
        return parsed, waiting

    def _load_events(self, pool_id: str, path: Path) -> list[dict[str, Any]]:
        return self._load_state(pool_id, path)[0]

    def _save_state(
        self,
        pool_id: str,
        path: Path,
        events: list[dict[str, Any]],
        waiting: list[dict[str, Any]],
    ) -> None:
        self.rate_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        with contextlib.suppress(OSError):
            os.chmod(self.rate_dir, 0o700)
        payload: dict[str, Any] = {
            "version": 1,
            "pool_id": pool_id,
            "events": events,
        }
        if waiting:
            payload["waiting"] = waiting
        _atomic_write_json(path, payload)

    def _save_events(
        self, pool_id: str, path: Path, events: list[dict[str, Any]]
    ) -> None:
        self._save_state(pool_id, path, events, [])

    @staticmethod
    def _remove_waiting(
        waiting: list[dict[str, Any]], principal: str, bucket: str
    ) -> list[dict[str, Any]]:
        return [
            entry
            for entry in waiting
            if not (
                entry["principal"] == principal
                and entry["bucket"] == bucket
            )
        ]

    def _update_waiting(
        self,
        waiting: list[dict[str, Any]],
        principal: str,
        bucket: str,
        now: float,
        *,
        served: bool,
        cost: int = 1,
    ) -> list[dict[str, Any]]:
        existing_since = None
        filtered = []
        for entry in waiting:
            if (
                entry["principal"] == principal
                and entry["bucket"] == bucket
            ):
                existing_since = entry.get("since", 0.0)
                continue
            filtered.append(entry)
        if not served:
            since = float(now) if existing_since is None else float(existing_since)
            filtered.append(
                {
                    "principal": principal,
                    "bucket": bucket,
                    "until": float(now) + float(self.waiting_seconds),
                    "since": since,
                    "cost": int(cost),
                }
            )
            bucket_entries = [
                entry for entry in filtered if entry["bucket"] == bucket
            ]
            excess = len(bucket_entries) - RATE_WAITING_MAX_PER_BUCKET
            if excess > 0:
                ordered = sorted(
                    bucket_entries,
                    key=lambda entry: (
                        entry["principal"] == principal,
                        entry.get("since", entry["until"]),
                        entry["principal"],
                    ),
                )
                evicted = {
                    (entry["principal"], entry["bucket"])
                    for entry in ordered[:excess]
                }
                filtered = [
                    entry
                    for entry in filtered
                    if (entry["principal"], entry["bucket"]) not in evicted
                ]
        return filtered

    def _retry_after_for(
        self,
        events: list[dict[str, Any]],
        limit: int,
        cost: int,
        now: float,
    ) -> int | None:
        total = sum(entry["cost"] for entry in events)
        if total + cost <= limit:
            return None
        if cost > limit:
            return self.window_seconds
        remaining = total
        for entry in sorted(events, key=lambda item: item["t"]):
            remaining -= entry["cost"]
            if remaining + cost <= limit:
                delta = (entry["t"] + self.window_seconds) - now
                if delta <= 0:
                    return 1
                return max(1, min(self.window_seconds, int(math.ceil(delta))))
        return self.window_seconds

    def _consume_locked(
        self,
        snapshot: Any,
        pool_id: str,
        principal: str,
        bucket: str,
        cost: int,
        *,
        now: float,
    ) -> RateDecision:
        if bucket not in RATE_BUCKETS:
            raise ValueError(f"invalid rate-limit bucket: {bucket!r}")
        if not isinstance(principal, str) or not principal:
            raise ValueError("principal must be a non-empty string")
        if (
            isinstance(cost, bool)
            or not isinstance(cost, int)
            or cost < 1
        ):
            raise ValueError("cost must be a positive integer")
        path = self.state_path(pool_id)
        try:
            events, waiting = self._load_state(pool_id, path)
        except _CorruptRateState:
            return RateDecision(False, None, bucket, cost)
        now_value = float(now)
        clamped = False
        for entry in events:
            if entry["t"] > now_value:
                # A backward wall-clock step must not keep future-dated
                # events alive until the clock catches up again.
                entry["t"] = now_value
                clamped = True
        cutoff = now_value - self.window_seconds
        retained = [entry for entry in events if entry["t"] > cutoff]
        waiting_before = waiting
        waiting_clamped = False
        max_waiting_until = now_value + float(self.waiting_seconds)
        for entry in waiting:
            # A backward wall-clock step must not leave a future-dated waiter
            # alive past the corrected waiting TTL or make its ordering
            # timestamp outlive the corrected clock.
            if entry["since"] > now_value:
                entry["since"] = now_value
                waiting_clamped = True
            if entry["until"] > max_waiting_until:
                entry["until"] = max_waiting_until
                waiting_clamped = True
        waiting = [entry for entry in waiting if entry["until"] > now_value]
        policy_snapshot = self._resolve_snapshot(snapshot)
        limit = self._limit_for(pool_id, bucket, policy_snapshot)

        def _waiting_entry_servable(entry: dict[str, Any]) -> bool:
            if operator_principal_allowed(policy_snapshot, entry["principal"]):
                return True
            # Each bucket has its own effective limit: compare a waiter
            # against the limit of its own bucket, never the bucket whose
            # consume call happened to trigger this cleanup.
            entry_limit = self._limit_for(
                pool_id, entry["bucket"], policy_snapshot
            )
            if entry_limit is None:
                return True
            return entry.get("cost", 1) <= entry_limit

        # A waiting entry whose pending cost exceeds the current effective
        # limit of its own bucket can never be served (for example after a
        # reload lowered the limit).  Drop it instead of letting it reserve
        # fair share or refresh its TTL forever.
        waiting = [entry for entry in waiting if _waiting_entry_servable(entry)]
        waiting_changed = waiting != waiting_before
        if clamped or waiting_clamped or waiting_changed:
            try:
                self._save_state(pool_id, path, retained, waiting)
            except OSError:
                return RateDecision(False, None, bucket, cost)
        if operator_principal_allowed(policy_snapshot, principal):
            operator_events = [
                entry
                for entry in retained
                if entry["principal"] == principal
                and entry["bucket"] == bucket
            ]
            retry = self._retry_after_for(
                operator_events, self.operator_reserve, cost, float(now)
            )
            if retry is not None:
                return RateDecision(False, retry, bucket, cost)
            retained.append(
                {
                    "t": float(now),
                    "principal": principal,
                    "bucket": bucket,
                    "cost": cost,
                }
            )
            try:
                self._save_state(pool_id, path, retained, waiting)
            except OSError:
                return RateDecision(False, None, bucket, cost)
            return RateDecision(True, None, bucket, cost)
        if limit is None:
            # No configured pool rate limit; do not create unbounded state.
            return RateDecision(True, None, bucket, cost)
        principal_events = [
            entry
            for entry in retained
            if entry["principal"] == principal and entry["bucket"] == bucket
        ]
        aggregate_events = [
            entry
            for entry in retained
            if not operator_principal_allowed(policy_snapshot, entry["principal"])
            and entry["bucket"] == bucket
        ]
        # A policy snapshot (or direct ``limits=`` budget) carries a
        # pool-wide cap.  Split that budget fairly across the principals
        # active in this rolling window AND the principals that were denied and
        # are still waiting for service.  The durable waiting set prevents one
        # principal from consuming the whole budget at every window boundary
        # while another principal is denied.  A lone principal with nobody
        # waiting still uses the full configured allowance, and the aggregate
        # cap below remains authoritative.
        waiting_bucket = [
            entry
            for entry in waiting
            if entry["bucket"] == bucket
            and not operator_principal_allowed(
                policy_snapshot, entry["principal"]
            )
        ]
        waiting_principals = {
            entry["principal"] for entry in waiting_bucket
        }
        active_principals = {
            entry["principal"]
            for entry in retained
            if entry["bucket"] == bucket
            and not operator_principal_allowed(
                policy_snapshot, entry["principal"]
            )
        }
        active_principals |= waiting_principals
        active_principals.add(principal)
        share_count = len(active_principals)
        base_limit = (
            max(1, (limit + share_count - 1) // share_count)
            if limit > 1
            else limit
        )
        waiting_by_principal = {
            entry["principal"]: entry for entry in waiting_bucket
        }
        waiting_since = {
            entry["principal"]: entry.get("since", entry["until"])
            for entry in waiting_bucket
        }
        if principal in waiting_principals:
            current_since = waiting_since.get(principal, now_value)
            older_waiters = {
                name
                for name, since in waiting_since.items()
                if name != principal and since < current_since
            }
        else:
            # A fresh denial would take ``since = now``.  Only principals
            # already waiting strictly earlier are ahead of it; simultaneous
            # denials share the oldest tier (matching the waiter branch above)
            # instead of reserving capacity against each other.
            older_waiters = {
                name
                for name, since in waiting_since.items()
                if since < now_value
            }
        # Each older waiter reserves its effective fair share (at least the
        # fair-share unit, and enough for its pending request).  Reserving a
        # single unit underestimated the reservation whenever base_limit > 1,
        # letting fresh/newer principals consume the share reserved for the
        # oldest waiting tier.  The reservation also caps the aggregate budget
        # available to the caller so several newer principals cannot jointly
        # drain it.
        reserved_units = 0
        for name in older_waiters:
            entry = waiting_by_principal.get(name)
            waiter_cost = int(entry.get("cost", 1)) if entry is not None else 1
            reserved_units += min(limit, max(base_limit, waiter_cost))
        reserved_units = min(limit, reserved_units)
        capacity_for_current = max(0, limit - reserved_units)
        if older_waiters:
            principal_limit = min(base_limit, capacity_for_current)
            aggregate_limit = capacity_for_current
        else:
            # The oldest waiting tier (including simultaneous denials) keeps
            # its fair share without yielding to newer waiters.
            principal_limit = base_limit
            aggregate_limit = limit
        retry_values: list[int | None] = [
            self._retry_after_for(
                principal_events, principal_limit, cost, now_value
            ),
            self._retry_after_for(
                aggregate_events, aggregate_limit, cost, now_value
            ),
        ]
        retries = [value for value in retry_values if value is not None]
        if retries:
            unservable = cost > limit or cost > principal_limit
            if unservable:
                # Never enqueue or refresh a waiter the effective limits or
                # fair-share reservation can never serve: it would reserve
                # capacity forever and starve servable principals.  Also drop
                # any stale entry this principal previously held so it cannot
                # keep holding capacity for an impossible request.
                waiting = self._remove_waiting(waiting, principal, bucket)
            else:
                waiting = self._update_waiting(
                    waiting,
                    principal,
                    bucket,
                    now_value,
                    served=False,
                    cost=cost,
                )
            try:
                self._save_state(pool_id, path, retained, waiting)
            except OSError:
                return RateDecision(False, None, bucket, cost)
            return RateDecision(False, max(retries), bucket, cost)
        waiting = self._update_waiting(
            waiting,
            principal,
            bucket,
            now_value,
            served=True,
        )
        retained.append(
            {
                "t": float(now),
                "principal": principal,
                "bucket": bucket,
                "cost": cost,
            }
        )
        try:
            self._save_state(pool_id, path, retained, waiting)
        except OSError:
            return RateDecision(False, None, bucket, cost)
        return RateDecision(True, None, bucket, cost)

    def consume(
        self,
        pool_id: str,
        principal: str,
        bucket: Literal["submissions", "inspections", "tests"],
        cost: int,
        *,
        now: float | None = None,
        snapshot: Any = None,
    ) -> RateDecision:
        """Check and persist one rate charge under the pool guard.

        An explicit *snapshot* binds this decision to the caller's policy
        revision; it never mutates the shared limiter snapshot, so concurrent
        reloads cannot change an in-flight decision's limits.
        """
        when = _now() if now is None else float(now)
        if bucket not in RATE_BUCKETS:
            raise ValueError(f"invalid rate-limit bucket: {bucket!r}")
        with JobStore(self.state_root).pool_lock(pool_id).hold():
            return self._consume_locked(
                snapshot, pool_id, principal, bucket, cost, now=when
            )


# ---------------------------------------------------------------------------
# Quota
# ---------------------------------------------------------------------------

DEFAULT_JOB_LIMIT = 1

#: A guard factory: ``guard(client_id, target)`` returns a context manager that
#: serialises a quota transaction with other processes.
GuardFactory = Callable[[str, str], ContextManager[Any]]


@dataclass(frozen=True)
class QuotaUsage:
    client_id: str
    target: str
    limit: int
    counted: int
    jobs: Mapping[str, str]

    @property
    def available(self) -> int:
        return max(0, self.limit - self.counted)


class QuotaManager:
    """Per-client, per-target private-job quota with durable-aware snapshots.

    The manager is safe for concurrent asyncio tasks: every mutation is taken
    under one asyncio lock (and a thread lock, so synchronous inspection from a
    worker thread cannot observe a half-updated map).  When ``snapshot`` and
    ``guard`` are supplied, a reservation first re-reads the durable records
    under a cross-process lock, so two gateway processes cannot both consume
    the last slot.
    """

    def __init__(
        self,
        job_limits: Mapping[str, Mapping[str, int]] | None = None,
        *,
        default_limit: int = DEFAULT_JOB_LIMIT,
        snapshot: Callable[[], Sequence[JobRecord]] | None = None,
        guard: GuardFactory | None = None,
    ) -> None:
        if default_limit < 0:
            raise ValueError("default_limit must be non-negative")
        self._limits: dict[str, dict[str, int]] = {}
        for client_id, limits in (job_limits or {}).items():
            self._limits[str(client_id)] = {
                str(target): int(limit) for target, limit in dict(limits).items()
            }
        self._default_limit = int(default_limit)
        self._snapshot = snapshot
        self._guard = guard
        self._entries: dict[tuple[str, str], dict[str, str]] = {}
        self._kinds: dict[str, str] = {}
        self._lock = asyncio.Lock()
        self._thread_lock = threading.RLock()

    # -- configuration ------------------------------------------------------

    @staticmethod
    def _coerce_limit(limit: int) -> int:
        if not isinstance(limit, int) or isinstance(limit, bool) or limit < 0:
            raise ValueError("job limit must be a non-negative integer")
        return int(limit)

    def limit_for(self, client_id: str, target: str) -> int:
        return self._limits.get(client_id, {}).get(target, self._default_limit)

    def set_limit(self, client_id: str, target: str, limit: int) -> None:
        value = self._coerce_limit(limit)
        with self._thread_lock:
            self._limits.setdefault(str(client_id), {})[str(target)] = value

    def set_limits(self, limits: Mapping[str, Mapping[str, int]]) -> None:
        """Replace the override map *exactly* with ``limits``.

        An absent client/target falls back to ``default_limit`` and an
        explicit ``0`` disables private jobs.  Incremental merging is wrong
        here: removing a ``job_limits`` entry from the config must not leave
        the stale override (and its old value) in force after a reload.
        Validation is done before the swap so a malformed map leaves the
        current overrides untouched.
        """
        replacement: dict[str, dict[str, int]] = {}
        for client_id, per_target in limits.items():
            if not isinstance(per_target, Mapping):
                raise ValueError("job limits must map targets to integers")
            replacement[str(client_id)] = {
                str(target): self._coerce_limit(limit)
                for target, limit in per_target.items()
            }
        with self._thread_lock:
            self._limits = replacement

    # -- inspection ---------------------------------------------------------

    def usage(self, client_id: str, target: str) -> QuotaUsage:
        with self._thread_lock:
            jobs = dict(self._entries.get(self._bucket(client_id, target), {}))
            counted = sum(1 for cat in jobs.values() if cat in COUNTED_CATEGORIES)
            return QuotaUsage(
                client_id=client_id,
                target=target,
                limit=self.limit_for(client_id, target),
                counted=counted,
                jobs=jobs,
            )

    def counted(self, client_id: str, target: str) -> int:
        return self.usage(client_id, target).counted

    def available(self, client_id: str, target: str) -> int:
        return self.usage(client_id, target).available

    def category_of(self, job_id: str) -> str | None:
        with self._thread_lock:
            for jobs in self._entries.values():
                if job_id in jobs:
                    return jobs[job_id]
            return None

    # -- reservation --------------------------------------------------------

    async def reserve(
        self,
        client_id: str,
        target: str,
        kind: str,
        job_id: str,
        *,
        persist: Callable[[], None] | None = None,
        recheck: Callable[[], None] | None = None,
    ) -> str | None:
        """Reserve a slot before submission; returns the quota category.

        ``persist`` runs *inside* the cross-process guard, so the durable
        submission intent becomes visible before another process can re-read
        the records and claim the same last slot.  A failing ``persist`` rolls
        the reservation back and re-raises.  ``recheck`` runs after the guard
        refreshes the durable snapshot and before capacity is consumed, so an
        idempotent replay returns before quota is checked/persisted.
        """
        if kind not in KINDS:
            raise ValueError(f"invalid job kind: {kind!r}")
        async with self._lock:
            if self._snapshot is not None and self._guard is not None:
                with self._guard(client_id, target):
                    self._restore_locked(self._snapshot())
                    if recheck is not None:
                        recheck()
                    return self._reserve_and_persist(
                        client_id, target, kind, job_id, persist
                    )
            if recheck is not None:
                recheck()
            return self._reserve_and_persist(client_id, target, kind, job_id, persist)

    def _reserve_and_persist(
        self,
        client_id: str,
        target: str,
        kind: str,
        job_id: str,
        persist: Callable[[], None] | None,
    ) -> str | None:
        category = self._reserve_locked(client_id, target, kind, job_id)
        if persist is not None:
            try:
                persist()
            except BaseException:
                self._release_locked(job_id)
                raise
        return category

    def _reserve_locked(
        self, client_id: str, target: str, kind: str, job_id: str
    ) -> str | None:
        with self._thread_lock:
            existing = self.category_of(job_id)
            if existing is not None:
                if self._kinds.get(job_id) != kind:
                    raise JobError(f"job {job_id} already reserved with another kind")
                return existing
            if kind == "shared":
                # Shared jobs are tracked for observability but never counted.
                self._entries.setdefault(self._bucket(client_id, target), {})[
                    job_id
                ] = "shared"
                self._kinds[job_id] = kind
                return "shared"

            limit = self.limit_for(client_id, target)
            if limit == 0:
                raise QuotaExceeded(client_id, target, limit)
            bucket = self._entries.setdefault(self._bucket(client_id, target), {})
            used = sum(1 for cat in bucket.values() if cat in COUNTED_CATEGORIES)
            if used >= limit:
                raise QuotaExceeded(client_id, target, limit)
            bucket[job_id] = "reserved"
            self._kinds[job_id] = kind
            return "reserved"

    async def mark(
        self,
        job_id: str,
        state: str,
        *,
        definitive: bool = False,
    ) -> str | None:
        """Update the bucket for a job after a persisted state change.

        A ``terminal`` state only frees the slot when ``definitive`` is true
        (a scheduler-confirmed terminal state or a definitive submission
        failure).  Otherwise the previous category is retained.
        """
        async with self._lock:
            with self._thread_lock:
                return self._mark_locked(job_id, state, definitive=definitive)

    def _mark_locked(
        self, job_id: str, state: str, *, definitive: bool
    ) -> str | None:
        category = QUOTA_CATEGORY_BY_STATE.get(state)
        for bucket in self._entries.values():
            if job_id not in bucket:
                continue
            if category is None:
                if definitive:
                    bucket.pop(job_id, None)
                    self._kinds.pop(job_id, None)
                    return None
                return bucket[job_id]
            if bucket[job_id] == "shared":
                return "shared"
            bucket[job_id] = category
            return category
        return None

    async def release(
        self,
        job_id: str,
        *,
        definitive: bool,
        confirm: Callable[[], ContextManager[bool]] | None = None,
    ) -> bool:
        """Release a slot only for a definitive outcome; otherwise keep it.

        With ``confirm``, the slot is removed only while the supplied guarded
        context confirms the durable record is still definitively releasable.
        """
        if not definitive:
            return False
        async with self._lock:
            if confirm is not None:
                with confirm() as confirmed:
                    if not confirmed:
                        return False
                    return self._release_locked(job_id)
            return self._release_locked(job_id)

    def _release_locked(self, job_id: str) -> bool:
        with self._thread_lock:
            removed = False
            for bucket in self._entries.values():
                if bucket.pop(job_id, None) is not None:
                    removed = True
            self._kinds.pop(job_id, None)
            return removed

    # -- reconciliation -----------------------------------------------------

    async def restore(self, records: Iterable[JobRecord]) -> None:
        """Rebuild quota usage from durable records (terminal jobs excluded)."""
        async with self._lock:
            self._restore_locked(list(records))

    def _restore_locked(self, records: Iterable[JobRecord]) -> None:
        with self._thread_lock:
            self._entries = {}
            self._kinds = {}
            for record in records:
                if record.kind != "private":
                    continue
                category = (
                    "cancelling"
                    if terminal_activation_cancel_pending(record)
                    else QUOTA_CATEGORY_BY_STATE.get(record.state)
                )
                if category is None:
                    continue
                self._entries.setdefault(self._bucket(record.owner_client_id, record.target), {})[
                    record.job_id
                ] = category
                self._kinds[record.job_id] = record.kind

    @staticmethod
    def _bucket(client_id: str, target: str) -> tuple[str, str]:
        # Canonical tuple key: never join client and target into a string.
        return (str(client_id), str(target))


# ---------------------------------------------------------------------------
# Scheduler protocol and requests
# ---------------------------------------------------------------------------


class Scheduler(Protocol):
    """Injectable scheduler boundary used by :class:`JobManager`.

    ``submit`` returns the numeric scheduler job id (a ``"<id>;<cluster>"``
    tuple is also accepted).  ``query``/``cancel`` receive the exact
    :class:`JobRecord` so implementations resolve by unique managed identity
    (target/cluster/scheduler id/generation) instead of scanning numeric ids.
    Implementations should raise :class:`SchedulerRejected` only when the
    scheduler *definitely* refused the job; any other error is treated as an
    ambiguous outcome.
    """

    def submit(self, record: JobRecord) -> str: ...

    def query(self, record: JobRecord) -> str | None | SchedulerObservation: ...

    def cancel(self, record: JobRecord) -> None: ...


def _split_submit_result(result: Any) -> tuple[str, str | None]:
    if isinstance(result, (tuple, list)) and len(result) == 2:
        return str(result[0]), (str(result[1]) if result[1] else None)
    text = str(result).strip()
    if ";" in text:
        job_id, cluster = text.split(";", 1)
        return job_id.strip(), cluster.strip() or None
    return text, None


def _valid_slurm_id(value: str | None) -> bool:
    return bool(value) and bool(re.match(r"^[0-9]+$", str(value)))


def _ordered_scheduler_ids(values: Iterable[Any]) -> tuple[str, ...]:
    ordered: list[str] = []
    for value in values:
        if value is None:
            continue
        text = str(value).strip()
        if not _valid_slurm_id(text):
            continue
        if text not in ordered:
            ordered.append(text)
    return tuple(ordered)


def _known_scheduler_ids(record: "JobRecord") -> tuple[str, ...]:
    """Every durable scheduler id associated with a record (incl. resolved)."""
    return _ordered_scheduler_ids(
        (
            record.slurm_job_id,
            *record.conflicting_slurm_job_ids,
            *record.resolved_slurm_job_ids,
        )
    )


def _unresolved_scheduler_ids(record: "JobRecord") -> tuple[str, ...]:
    resolved = set(record.resolved_slurm_job_ids)
    return tuple(
        sid for sid in _known_scheduler_ids(record) if sid not in resolved
    )


def _unresolved_other_scheduler_ids(record: "JobRecord") -> tuple[str, ...]:
    primary = record.slurm_job_id
    resolved = set(record.resolved_slurm_job_ids)
    return tuple(
        sid
        for sid in _known_scheduler_ids(record)
        if sid != primary and sid not in resolved
    )


def _record_has_conflict_ids(record: "JobRecord") -> bool:
    return bool(record.conflicting_slurm_job_ids or record.resolved_slurm_job_ids)


def _promote_resolved_primary(
    record: "JobRecord",
    *,
    resolved_ids: Iterable[Any],
) -> bool:
    """Fold known terminal ids into conflict state; return True if done.

    Keeps every scheduler id associated with the record durable while ensuring
    ``slurm_job_id`` names an unresolved id.  Returns ``True`` only when all
    known ids are resolved terminal.
    """
    known = list(_known_scheduler_ids(record))
    resolved = set(record.resolved_slurm_job_ids)
    for value in resolved_ids:
        if value is None:
            continue
        sid = str(value).strip()
        if _valid_slurm_id(sid):
            if sid not in known:
                known.append(sid)
            resolved.add(sid)
    record.resolved_slurm_job_ids = tuple(
        sid for sid in known if sid in resolved
    )
    unresolved = [sid for sid in known if sid not in resolved]
    if not unresolved:
        record.conflicting_slurm_job_ids = tuple(
            sid for sid in known if sid != record.slurm_job_id
        )
        return True
    current_primary = record.slurm_job_id
    if current_primary in unresolved:
        new_primary = current_primary
    else:
        new_primary = unresolved[0]
    record.slurm_job_id = new_primary
    record.conflicting_slurm_job_ids = tuple(
        sid for sid in known if sid != new_primary
    )
    return False


def _submission_is_unsent(submission: Mapping[str, Any] | None) -> bool:
    """Whether a durable submission proves that ``sbatch`` was never called.

    Managed intents are persisted as ``status=intent``/``dispatch_state=reserved``.
    Only :meth:`JobStore.authorize_dispatch` advances the marker to
    ``submitting`` before any scheduler I/O, so a reserved submission can be
    released safely without a scheduler lookup.  An aborted marker is written
    only by unwind paths that prove ``scheduler.submit`` was never reached, so
    it remains authoritative even when ``authorized_at`` was already persisted.
    Legacy records carry no dispatch marker and are never classified as proven
    unsent.
    """
    if not isinstance(submission, Mapping):
        return False
    status = submission.get("status")
    dispatch_state = submission.get("dispatch_state")
    if dispatch_state == "aborted" and status in ("aborted", "intent"):
        return True
    if submission.get("authorized_at") is not None:
        return False
    if dispatch_state == "reserved" and status == "intent":
        return True
    return False


def _new_dispatch_lease(
    *, lease_seconds: float = DISPATCH_LEASE_SECONDS
) -> dict[str, Any]:
    """Describe the process currently inside ``scheduler.submit``.

    The lease is persisted before any scheduler I/O and cleared by every
    terminal/uncertain acknowledgement.  A crashed local process is detected by
    pid/start-ticks (or boot id), so recovery is not blocked by a long lease.
    """
    pid = os.getpid()
    wall = time.time()
    return {
        "host": socket.gethostname(),
        "boot_id": _boot_id(),
        "pid": pid,
        "start_ticks": _proc_start_ticks(pid),
        "lease_until": wall + float(lease_seconds),
        "created_at": wall,
        "dispatch_owner": uuid.uuid4().hex,
    }


def _dispatch_lease_active(
    lease: object, *, now: float | None = None
) -> bool:
    """Whether a persisted process lease still owns its dispatch/reserve slot."""
    if not isinstance(lease, Mapping):
        return True
    current = time.time() if now is None else float(now)

    def _lease_is_active() -> bool:
        lease_until = lease.get("lease_until")
        if (
            isinstance(lease_until, bool)
            or not isinstance(lease_until, (int, float))
        ):
            return True
        return float(lease_until) > current

    host = lease.get("host")
    if host == socket.gethostname():
        boot = lease.get("boot_id")
        if boot and boot != _boot_id():
            return False
        pid = lease.get("pid")
        if (
            not isinstance(pid, int)
            or isinstance(pid, bool)
            or pid <= 0
            or not _pid_alive(pid)
        ):
            return False
        recorded_ticks = lease.get("start_ticks")
        live_ticks = _proc_start_ticks(pid)
        recorded_valid = isinstance(recorded_ticks, int) and not isinstance(
            recorded_ticks, bool
        )
        live_valid = isinstance(live_ticks, int) and not isinstance(
            live_ticks, bool
        )
        if recorded_valid and live_valid and recorded_ticks != live_ticks:
            return False
        return _lease_is_active()
    return _lease_is_active()


def _reservation_owner_active(
    submission: Mapping[str, Any] | None,
    *,
    now: float | None = None,
) -> bool:
    """Whether a reserved intent still has a live process between reserve and authorize."""
    if not isinstance(submission, Mapping):
        return False
    if (
        submission.get("status") != "intent"
        or submission.get("dispatch_state") != "reserved"
    ):
        return False
    lease = submission.get("reservation_lease")
    if lease is None:
        return False
    return _dispatch_lease_active(lease, now=now)


def _submission_dispatch_in_flight(
    submission: Mapping[str, Any] | None,
    *,
    now: float | None = None,
) -> bool:
    """Whether a durable submission is currently inside ``sbatch``.

    A reserved intent is never in flight.  For ``status=submitting`` a valid
    persisted lease is authoritative: a live local pid with matching start
    ticks keeps the gate closed; a dead/changed pid or expired remote lease
    reopens recovery/operator release.  Records written before leases existed
    are treated as in flight for a bounded wall-clock grace after
    ``authorized_at`` (or until explicitly resolved when no timestamp exists).
    """
    if not isinstance(submission, Mapping):
        return False
    status = submission.get("status")
    dispatch_state = submission.get("dispatch_state")
    if status is not None and status != "submitting":
        return False
    if status != "submitting" and dispatch_state != "submitting":
        return False
    if _submission_is_unsent(submission):
        return False
    if "dispatch_lease" in submission:
        lease = submission.get("dispatch_lease")
        if lease is None:
            # Explicitly cleared/released gate by the unwinding dispatcher.
            return False
        return _dispatch_lease_active(lease, now=now)
    authorized_at = submission.get("authorized_at")
    if (
        isinstance(authorized_at, (int, float))
        and not isinstance(authorized_at, bool)
    ):
        current = time.time() if now is None else float(now)
        return current <= float(authorized_at) + DISPATCH_LEASE_SECONDS
    return True


@dataclass
class JobRequest:
    """One caller submission; ``request_id`` makes it idempotent."""

    client_id: str
    target: str
    request_id: str
    kind: str = "private"
    parameters: dict[str, Any] = field(default_factory=dict)
    root_mode: str | None = None
    base_digest: str | None = None
    home: str | None = None
    settings: Mapping[str, Any] | None = None
    selector: str | None = None
    preset_binding_digest: str | None = None

    def __post_init__(self) -> None:
        for name in ("client_id", "target", "request_id"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value:
                raise JobError(f"{name} must be a non-empty string")
        if self.kind not in KINDS:
            raise JobError(f"invalid job kind: {self.kind!r}")
        if not isinstance(self.parameters, dict):
            raise JobError("parameters must be a dict")
        if (self.selector is None) != (self.preset_binding_digest is None):
            raise JobError(
                "selector and preset_binding_digest must be set together"
            )
        if self.selector is not None:
            if not _valid_preset_selector(self.selector):
                raise JobError("selector must be a safe non-empty name")
            if not _valid_preset_digest(self.preset_binding_digest):
                raise JobError(
                    "preset_binding_digest must be a sha256 digest"
                )
        try:
            json.dumps(self.parameters)
        except (TypeError, ValueError) as exc:
            raise JobError(f"parameters are not JSON serialisable: {exc}") from exc


def _request_signature(
    *,
    kind: str,
    target: str,
    owner_client_id: str,
    parameters: Mapping[str, Any],
    root_mode: str | None,
    base_digest: str | None,
    home: str | None,
    selector: str | None = None,
    preset_binding_digest: str | None = None,
) -> str:
    # The owner is part of the signature even though lookups are scoped by
    # owner: it keeps a same-named request from another client from ever
    # comparing equal, so a lookup bug degrades to a conflict, not a leak.
    payload: dict[str, Any] = {
        "kind": kind,
        "target": target,
        "owner_client_id": owner_client_id,
        "parameters": dict(parameters),
        "root_mode": root_mode,
        "base_digest": base_digest,
        "home": home,
    }
    # Additive preset identity keys only for preset requests; direct/legacy
    # signatures stay byte-for-byte unchanged.
    if selector is not None or preset_binding_digest is not None:
        payload["selector"] = selector
        payload["preset_binding_digest"] = preset_binding_digest
    return json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )


def _record_signature(record: JobRecord) -> str:
    preset = record.preset_alias is not None
    return _request_signature(
        kind=record.kind,
        target=record.target,
        owner_client_id=record.owner_client_id,
        parameters=record.parameters,
        root_mode=record.root_mode,
        base_digest=record.base_digest,
        home=record.home,
        selector=record.selector if preset else None,
        preset_binding_digest=(
            record.preset_binding_digest if preset else None
        ),
    )


def _request_signature_of(request: JobRequest) -> str:
    return _request_signature(
        kind=request.kind,
        target=request.target,
        owner_client_id=request.client_id,
        parameters=request.parameters,
        root_mode=request.root_mode,
        base_digest=request.base_digest,
        home=request.home,
        selector=request.selector,
        preset_binding_digest=request.preset_binding_digest,
    )


@dataclass
class ReconciliationReport:
    total: int = 0
    recovered: int = 0
    active: int = 0
    terminal: int = 0
    uncertain: int = 0
    errors: list[str] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Job manager
# ---------------------------------------------------------------------------

PhaseHook = Callable[[str, JobRecord], None]


class JobManager:
    """Coordinates durable submission, readiness, cancellation and recovery.

    The manager is gateway-independent.  A caller (gateway, CLI, tests) injects
    a :class:`Scheduler`, a :class:`JobStore` and optionally a
    :class:`QuotaManager`; the manager never talks to SSH or HTTP itself.
    """

    def __init__(
        self,
        store: JobStore,
        scheduler: Scheduler,
        quota: QuotaManager | None = None,
        *,
        default_limit: int = DEFAULT_JOB_LIMIT,
        job_limits: Mapping[str, Mapping[str, int]] | None = None,
        phase_hook: PhaseHook | None = None,
        run_scheduler_in_thread: bool = True,
        clock: Callable[[], float] = _now,
    ) -> None:
        self.store = store
        self.scheduler = scheduler
        self.quota = quota or QuotaManager(
            job_limits,
            default_limit=default_limit,
            snapshot=store.scan,
            guard=store.quota_lock,
        )
        self._phase_hook = phase_hook
        self._run_scheduler_in_thread = run_scheduler_in_thread
        self._clock = clock
        self._submit_lock = asyncio.Lock()
        self._reconcile_lock = asyncio.Lock()
        self._reconciled = False

    # -- internals ----------------------------------------------------------

    def _now(self) -> float:
        return float(self._clock())

    def _phase(self, name: str, record: JobRecord) -> None:
        if self._phase_hook is not None:
            self._phase_hook(name, record)

    async def _call(self, func: Callable[..., Any], *args: Any) -> Any:
        if inspect.iscoroutinefunction(func):
            return await func(*args)
        if self._run_scheduler_in_thread:
            result = await asyncio.to_thread(func, *args)
        else:
            result = func(*args)
        if inspect.isawaitable(result):
            result = await result
        return result

    async def _query_scheduler(self, record: JobRecord) -> SchedulerObservation:
        result = await self._call(self.scheduler.query, record)
        return normalize_scheduler_observation(result)

    async def _cancel_scheduler(self, record: JobRecord) -> None:
        await self._call(self.scheduler.cancel, record)

    async def _cancel_unresolved_scheduler_ids(
        self, job_id: str, record: JobRecord
    ) -> JobRecord:
        """Cancel every unresolved scheduler id; recheck durable state.

        Recomputes the unresolved ids after each scheduler await so a primary
        id promotion or newly tracked conflicting id is still cancelled.  Only
        a job/token/generation identity change or terminal transition
        suppresses further cancellations.  Every unresolved id is attempted;
        the first scancel failure is raised after the remaining ids have been
        attempted.
        """
        identity = (
            record.job_id,
            record.correlation_token,
            record.generation,
        )
        attempted: set[str] = set()
        failure: Exception | None = None
        while True:
            current = self._reload_record_under_guard(job_id)
            if current.state == TERMINAL:
                break
            if (
                current.job_id,
                current.correlation_token,
                current.generation,
            ) != identity:
                break
            pending = [
                sid
                for sid in _unresolved_scheduler_ids(current)
                if sid not in attempted
            ]
            if not pending:
                break
            slurm_job_id = pending[0]
            attempted.add(slurm_job_id)
            try:
                await self._cancel_scheduler(
                    replace(current, slurm_job_id=slurm_job_id)
                )
            except Exception as exc:  # noqa: BLE001 - finish remaining ids
                if failure is None:
                    failure = exc
        final = self._reload_record_under_guard(job_id)
        if failure is not None:
            raise failure
        return final

    @staticmethod
    def _observation_identity(record: JobRecord) -> tuple[Any, ...]:
        try:
            identity_text = json.dumps(
                record.deployment_identity,
                sort_keys=True,
                separators=(",", ":"),
                default=str,
            )
        except (TypeError, ValueError):
            identity_text = repr(record.deployment_identity)
        return (
            record.job_id,
            record.slurm_job_id,
            record.generation,
            record.correlation_token,
            record.deployment_id,
            identity_text,
        )

    def _find_by_token(self, token: str) -> str | None:
        finder = getattr(self.scheduler, "find_by_token", None)
        if finder is None:
            return None
        try:
            found = finder(token)
        except Exception:  # noqa: BLE001 - recovery must not crash on this
            return None
        if found is None:
            return None
        value = str(found).strip()
        return value or None

    async def _find_by_token_async(self, token: str) -> str | None:
        finder = getattr(self.scheduler, "find_by_token", None)
        if finder is None:
            return None
        try:
            found = await self._call(finder, token)
        except Exception:  # noqa: BLE001
            return None
        if found is None:
            return None
        value = str(found).strip()
        return value or None

    def _persist_intent(self, record: JobRecord, request: JobRequest) -> None:
        """Write the pre-submit intent; called inside the quota guard."""
        existing = self.store.find_by_request_id(
            request.request_id, request.client_id
        )
        if existing is not None and existing.job_id != record.job_id:
            if _record_signature(existing) != _request_signature_of(request):
                raise RequestIdConflict(request.request_id)
            raise _ExistingRequest(existing)
        self.store.save_new_job(
            record,
            settings=request.settings if request.settings else None,
            submission=self._submission_payload(record, "intent"),
        )

    def _submission_payload(
        self, record: JobRecord, status: str
    ) -> dict[str, Any]:
        return {
            "request_id": record.request_id,
            "correlation_token": record.correlation_token,
            "kind": record.kind,
            "target": record.target,
            "parameters": dict(record.parameters),
            "root_mode": record.root_mode,
            "base_digest": record.base_digest,
            "home": record.home,
            "status": status,
            "slurm_job_id": record.slurm_job_id,
            "conflicting_slurm_job_ids": list(
                record.conflicting_slurm_job_ids
            ),
            "resolved_slurm_job_ids": list(record.resolved_slurm_job_ids),
            "updated_at": self._now(),
        }

    def _scheduler_payload(
        self, record: JobRecord, state: str | None, *, now: float | None = None
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "slurm_job_id": record.slurm_job_id,
            "cluster": record.cluster,
            "scheduler_state": state,
            "managed_job_id": record.job_id,
            "scheduler_binding": record.scheduler_binding,
            "updated_at": self._now() if now is None else float(now),
        }
        if record.conflicting_slurm_job_ids or record.resolved_slurm_job_ids:
            payload["conflicting_slurm_job_ids"] = list(
                record.conflicting_slurm_job_ids
            )
            payload["resolved_slurm_job_ids"] = list(
                record.resolved_slurm_job_ids
            )
        return payload

    def _persist_terminal(
        self,
        record: JobRecord,
        reason: str,
        *,
        failure_diagnostics: Sequence[object] | None = None,
    ) -> JobRecord:
        """Persist a definitive terminal outcome under CAS (legacy path)."""
        when = self._now()

        def mutate(current: JobRecord) -> JobRecord | None:
            if current.state != TERMINAL:
                if _record_has_conflict_ids(
                    current
                ) and _unresolved_scheduler_ids(current):
                    current.charged = True
                    current.uncertainty_code = "scheduler_id_conflict"
                    return current
                transition(current, TERMINAL, reason=reason, now=when)
                current.charged = False
                current.uncertainty_code = None
                clean_diagnostics = sanitize_failure_diagnostics(
                    failure_diagnostics,
                    secrets=failure_diagnostic_secrets(current),
                )
                terminal_payload: dict[str, Any] = {
                    "state": current.state,
                    "reason": current.terminal_reason,
                    "scheduler_state": current.scheduler_state,
                    "slurm_job_id": current.slurm_job_id,
                    "at": current.terminal_at,
                    "authoritative": True,
                }
                submission_updates: dict[str, Any] = {
                    "status": "rejected",
                    "dispatch_state": "rejected",
                    "terminal_reason": current.terminal_reason,
                    "dispatch_lease": None,
                }
                if clean_diagnostics:
                    terminal_payload["failure_diagnostics"] = (
                        clean_diagnostics
                    )
                    submission_updates["failure_diagnostics"] = (
                        clean_diagnostics
                    )
                self.store.save_terminal(
                    current.job_id,
                    terminal_payload,
                )
                self.store._update_submission(
                    current,
                    now=when,
                    **submission_updates,
                )
                return current
            if current.state == TERMINAL:
                clean_diagnostics = sanitize_failure_diagnostics(
                    failure_diagnostics,
                    secrets=failure_diagnostic_secrets(current),
                )
                if clean_diagnostics:
                    self.store.attach_failure_diagnostics_if_missing(
                        current.job_id, clean_diagnostics
                    )
            if current.charged:
                current.charged = False
                current.uncertainty_code = None
                return current
            return None

        update = self.store.mutate_record(
            record.job_id,
            expected_revision=record.revision,
            mutate=mutate,
            now=when,
        )
        return update.record

    def _reload_record_under_guard(self, job_id: str) -> JobRecord:
        """Re-read a record through the durable CAS/guard without writing.

        A no-op CAS mutation acquires the pool/job guards, loads the current
        record, and returns it.  Used around awaits in lifecycle operations so
        a concurrent terminal transition or identity change is observed before
        any scheduler I/O.
        """
        update = self.store.mutate_record(
            job_id,
            expected_revision=None,
            mutate=lambda _current: None,
            now=self._now(),
        )
        return update.record

    # -- submission ---------------------------------------------------------

    async def submit(self, request: JobRequest) -> JobRecord:
        """Reserve, persist intent and submit once (idempotent by request id)."""
        if not isinstance(request, JobRequest):
            raise TypeError("submit() expects a JobRequest")
        await self.ensure_reconciled()
        if not self.store.snapshot().complete:
            raise AdmissionDenied("state_corrupt")
        signature = _request_signature_of(request)

        async with self._submit_lock:
            with self.store.request_lock(
                request.client_id, request.request_id
            ):
                def recheck() -> None:
                    existing = self.store.find_by_request_id(
                        request.request_id, request.client_id
                    )
                    if existing is None:
                        return
                    if _record_signature(existing) != signature:
                        raise RequestIdConflict(request.request_id)
                    raise _ExistingRequest(existing)

                existing = self.store.find_by_request_id(
                    request.request_id, request.client_id
                )
                if existing is not None:
                    if _record_signature(existing) != signature:
                        raise RequestIdConflict(request.request_id)
                    return existing

                job_id = new_job_id()
                record = JobRecord(
                    job_id=job_id,
                    request_id=request.request_id,
                    owner_client_id=request.client_id,
                    target=request.target,
                    kind=request.kind,
                    parameters=dict(request.parameters),
                    root_mode=request.root_mode,
                    base_digest=request.base_digest,
                    home=request.home,
                    state=SUBMITTING,
                    created_at=self._now(),
                    updated_at=self._now(),
                )
                try:
                    await self.quota.reserve(
                        record.owner_client_id,
                        record.target,
                        record.kind,
                        job_id,
                        persist=lambda: self._persist_intent(record, request),
                        recheck=recheck,
                    )
                except _ExistingRequest as replay:
                    return replay.record

        # The reservation and intent are durable; submission happens outside
        # the idempotency lock so distinct requests can overlap.
        self._phase("before_submit", record)
        try:
            result = await self._call(self.scheduler.submit, record)
        except SchedulerRejected as exc:
            rejected = self._persist_terminal(
                record,
                f"scheduler_rejected: {exc}",
                failure_diagnostics=getattr(
                    exc, "failure_diagnostics", ()
                ),
            )
            if rejected.state == TERMINAL:
                await self.quota.release(record.job_id, definitive=True)
            raise SubmissionRejected(rejected, exc) from exc
        except SchedulerUncertain as exc:
            uncertain = self.store.record_uncertain(
                record.job_id,
                code=exc.code or "submit_uncertain",
                reason=exc.reason,
                now=self._now(),
            )
            await self.quota.mark(uncertain.job_id, uncertain.state)
            raise SubmissionUncertain(uncertain, exc) from exc
        except asyncio.CancelledError:
            self.store.record_uncertain(
                record.job_id,
                code="submit_cancelled",
                reason="submit_cancelled",
                now=self._now(),
            )
            raise
        except Exception as exc:  # noqa: BLE001 - outcome is ambiguous
            reason = f"submit_error: {exc!r}"
            when = self._now()

            def uncertain_mutate(current: JobRecord) -> JobRecord | None:
                if current.state == TERMINAL:
                    return None
                current.uncertainty_code = "submit_uncertain"
                if current.state == SUBMITTING:
                    transition(
                        current,
                        SUBMISSION_UNKNOWN,
                        reason=reason,
                        now=when,
                    )
                self.store.save_submission(
                    current.job_id, self._submission_payload(current, "unknown")
                )
                return current

            update = self.store.mutate_record(
                record.job_id,
                expected_revision=record.revision,
                mutate=uncertain_mutate,
                now=when,
            )
            record = update.record
            await self.quota.mark(record.job_id, record.state)
            raise SubmissionUncertain(record, exc) from exc

        slurm_job_id, cluster = _split_submit_result(result)
        if not _valid_slurm_id(slurm_job_id):
            reason = f"invalid_scheduler_id: {result!r}"
            when = self._now()

            def invalid_mutate(current: JobRecord) -> JobRecord | None:
                if current.state == TERMINAL:
                    return None
                current.uncertainty_code = "invalid_scheduler_id"
                if current.state == SUBMITTING:
                    transition(
                        current,
                        SUBMISSION_UNKNOWN,
                        reason=reason,
                        now=when,
                    )
                self.store.save_submission(
                    current.job_id, self._submission_payload(current, "unknown")
                )
                return current

            update = self.store.mutate_record(
                record.job_id,
                expected_revision=record.revision,
                mutate=invalid_mutate,
                now=when,
            )
            record = update.record
            await self.quota.mark(record.job_id, record.state)
            raise SubmissionUncertain(record, ValueError("invalid scheduler job id"))

        # ---- crash window: scheduler accepted, numeric id not yet persisted.
        self._phase("after_submit_accept", record)
        acked = self.store.record_ack(
            record.job_id, slurm_job_id, cluster, now=self._now()
        )
        if acked.uncertainty_code in (
            "accepted_after_terminal",
            "scheduler_id_conflict",
        ):
            await self.quota.restore(self.store.scan())
        else:
            await self.quota.mark(acked.job_id, acked.state)
        self._phase("after_submit_persist", acked)
        self._phase("before_response", acked)
        return acked

    async def submit_managed(
        self,
        plan: Any,
        request: Any,
        snapshot: Any,
        *,
        settings_factory: Callable[[JobRecord, Any], Mapping[str, str]] | None = None,
        data_audience_grants: object = None,
    ) -> JobRecord:
        """Managed submission: reserve, authorize and dispatch exactly once.

        Denials never invoke the scheduler.  The durable pool guard is
        released before the remote ``submit`` call; ambiguous outcomes are
        marked uncertain and never retried automatically.
        """
        await self.ensure_reconciled()
        request_id = getattr(request, "request_id", None)
        # Store admission takes the pool/job locks and scans the durable
        # registry; keep that blocking work off the event loop.
        reserve_kwargs: dict[str, Any] = {
            "now": self._now(),
            "settings_factory": settings_factory,
        }
        # Keep the historical reserve_intent signature for jobs without data
        # evidence (existing wrappers/hooks may only accept the original
        # keyword set).
        if data_audience_grants is not None:
            reserve_kwargs["data_audience_grants"] = data_audience_grants
        admission = await asyncio.to_thread(
            self.store.reserve_intent,
            snapshot,
            request,
            plan,
            **reserve_kwargs,
        )
        if admission.status == ADMISSION_REPLAY:
            if admission.record is None:  # pragma: no cover - defensive
                raise JobError("replay without a durable record")
            return admission.record
        if admission.status == ADMISSION_CONFLICT:
            raise RequestIdConflict(str(request_id))
        if admission.status in (ADMISSION_DENIED, ADMISSION_RETRY):
            raise AdmissionDenied(
                admission.code or "admission_denied",
                retry_after=admission.retry_after,
            )
        if admission.status != ADMISSION_RESERVED or admission.record is None:
            raise AdmissionDenied(admission.code or "admission_denied")
        record = admission.record
        token = admission.dispatch_token or ""
        auth_task = asyncio.create_task(
            asyncio.to_thread(
                self.store.authorize_dispatch,
                record.job_id,
                token,
                snapshot,
                now=self._now(),
            )
        )
        try:
            decision = await asyncio.shield(auth_task)
        except asyncio.CancelledError:
            # The worker thread may still persist the submitting marker.  Wait
            # for it to settle without being cancelled again, then release the
            # durable intent fenced to our dispatch token: scheduler.submit was
            # never reached, so no remote job can exist.
            while not auth_task.done():
                try:
                    await asyncio.shield(auth_task)
                except asyncio.CancelledError:
                    continue
            with contextlib.suppress(BaseException):
                auth_task.result()
            with contextlib.suppress(Exception):
                await asyncio.to_thread(
                    self.store.abort_cancelled_dispatch,
                    record.job_id,
                    token,
                    now=self._now(),
                )
            with contextlib.suppress(Exception):
                await self.quota.release(record.job_id, definitive=True)
            raise
        except Exception:
            with contextlib.suppress(Exception):
                await asyncio.to_thread(
                    self.store.abort_unsent_intent,
                    record.job_id,
                    "dispatch_preparation_failed",
                    now=self._now(),
                    dispatch_token=token,
                )
            raise
        if decision.status != ADMISSION_RESERVED:
            raise AdmissionDenied(
                decision.code or "dispatch_denied",
                retry_after=decision.retry_after,
            )
        if decision.record is not None:
            record = decision.record
        # Lock is released; the frozen plan is dispatched once.
        try:
            self._phase("before_submit", record)
            try:
                result = await self._call(self.scheduler.submit, record)
            except SchedulerRejected as exc:
                await asyncio.to_thread(
                    self.store.record_rejection,
                    record.job_id,
                    f"scheduler_rejected: {exc}",
                    now=self._now(),
                    failure_diagnostics=getattr(
                        exc, "failure_diagnostics", ()
                    ),
                )
                raise SubmissionRejected(record, exc) from exc
            except SchedulerUncertain as exc:
                uncertain = await asyncio.to_thread(
                    self.store.record_uncertain,
                    record.job_id,
                    code=exc.code or "submit_uncertain",
                    reason=exc.reason,
                    now=self._now(),
                )
                await self.quota.mark(uncertain.job_id, uncertain.state)
                raise SubmissionUncertain(uncertain, exc) from exc
            except asyncio.CancelledError:
                self.store.record_uncertain(
                    record.job_id,
                    code="submit_cancelled",
                    reason="submit_cancelled",
                    now=self._now(),
                )
                raise
            except Exception as exc:  # noqa: BLE001 - ambiguous outcome
                await asyncio.to_thread(
                    self.store.record_uncertain,
                    record.job_id,
                    code="submit_uncertain",
                    reason=f"submit_error: {exc!r}",
                    now=self._now(),
                )
                raise SubmissionUncertain(record, exc) from exc
            slurm_job_id, cluster = _split_submit_result(result)
            if not _valid_slurm_id(slurm_job_id):
                await asyncio.to_thread(
                    self.store.record_uncertain,
                    record.job_id,
                    code="invalid_scheduler_id",
                    reason=f"invalid_scheduler_id: {result!r}",
                    now=self._now(),
                )
                raise SubmissionUncertain(
                    record, ValueError("invalid scheduler job id")
                )
            # ---- crash window: scheduler accepted, numeric id not yet persisted.
            self._phase("after_submit_accept", record)
            acked = await asyncio.to_thread(
                self.store.record_ack,
                record.job_id,
                slurm_job_id,
                cluster,
                now=self._now(),
            )
            targets_config = (
                getattr(getattr(snapshot, "config", None), "targets", None)
                or {}
            )
            configured_cluster = target_config_cluster_id(
                targets_config.get(record.target)
            )
            cluster_mismatch = bool(
                cluster is not None
                and configured_cluster is not None
                and str(cluster).strip()
                != str(configured_cluster).strip()
            )
            if cluster_mismatch:
                # The scheduler accepted the job, so keep its durable binding
                # and charge, but report the mismatch at submit time instead
                # of letting every later poll/attach/accounting call fail.
                acked = await asyncio.to_thread(
                    self.store.record_uncertain,
                    acked.job_id,
                    code="cluster_mismatch",
                    reason="scheduler cluster does not match configured cluster_id",
                    now=self._now(),
                )
            if acked.uncertainty_code in (
                "accepted_after_terminal",
                "scheduler_id_conflict",
            ):
                await self.quota.restore(self.store.scan())
            else:
                await self.quota.mark(acked.job_id, acked.state)
            if cluster_mismatch:
                raise SubmissionUncertain(
                    acked,
                    ManagedBindingError(
                        "cluster_mismatch",
                        "scheduler cluster does not match configured cluster_id",
                    ),
                )
            self._phase("after_submit_persist", acked)
            self._phase("before_response", acked)
            return acked
        except BaseException:
            # The submitting task is unwinding while this process is still
            # alive; release the in-flight gate so reconciliation can recover
            # the scheduler binding by id/token instead of waiting for pid
            # death that will never happen in this process.  Fence the clear
            # to the lease owner we actually dispatched with.
            with contextlib.suppress(Exception):
                submission = self.store.load_submission(record.job_id)
                lease = (
                    submission.get("dispatch_lease")
                    if isinstance(submission, Mapping)
                    else None
                )
                owner = (
                    lease.get("dispatch_owner")
                    if isinstance(lease, Mapping)
                    else None
                )
                self.store.release_dispatch_lease(
                    record.job_id,
                    dispatch_owner=owner if isinstance(owner, str) else None,
                )
            raise

    # -- readiness ----------------------------------------------------------

    async def mark_ready(
        self,
        job_id: str,
        *,
        node: str,
        container_endpoint: str | None = None,
        relay_endpoint: str | None = None,
        relay_pid: int | None = None,
        generation: int | None = None,
        slurm_job_id: str | None = None,
    ) -> JobRecord:
        """Publish readiness atomically under the per-record guard.

        *slurm_job_id* fences an attach that started against an older primary
        scheduler id: publication is rejected if the durable record's primary
        has switched or been reopened before the endpoint is published.
        """
        validate_job_id(job_id)
        when = self._now()
        try:
            initial = self.store.load_record(job_id)
        except JobNotFound:
            raise
        if getattr(initial, "run_mode", None) == "headless":
            raise JobError("headless jobs cannot become ready")
        self._phase("before_ready_publish", initial)
        rejected: list[str] = []

        def mutate(current: JobRecord) -> JobRecord | None:
            if current.state in (STOPPING, TERMINAL):
                rejected.append(current.state)
                return None
            current_scheduler_id = (
                str(current.slurm_job_id).strip()
                if current.slurm_job_id is not None
                else None
            )
            expected_scheduler_id = (
                str(slurm_job_id).strip()
                if slurm_job_id is not None
                else None
            )
            if (
                expected_scheduler_id is not None
                and expected_scheduler_id != current_scheduler_id
            ):
                rejected.append("stale_scheduler_id")
                return None
            if current.state in (SUBMITTING, SUBMISSION_UNKNOWN):
                transition(current, PENDING, now=when)
            if current.state == PENDING:
                transition(current, STARTING, now=when)
            if current.state != STARTING:
                rejected.append(current.state)
                return None
            target_generation = (
                current.generation
                if generation is None
                else int(generation)
            )
            if target_generation < current.generation:
                rejected.append("stale_generation")
                return None
            host, port = _split_endpoint(relay_endpoint)
            payload = {
                "node": node,
                "container_endpoint": container_endpoint,
                "relay_endpoint": relay_endpoint,
                "generation": target_generation,
                "slurm_job_id": current.slurm_job_id,
                "published_at": when,
            }
            # Ready/relay payloads are written under the same guard before the
            # record becomes READY, so no reader sees READY without endpoint.
            self.store.save_ready(job_id, payload)
            if relay_endpoint:
                self.store.save_relay(
                    job_id,
                    {
                        "endpoint": relay_endpoint,
                        "host": host,
                        "port": port,
                        "pid": relay_pid,
                        "generation": target_generation,
                        "updated_at": when,
                    },
                )
            current.node = node
            current.container_endpoint = container_endpoint
            current.relay_endpoint = relay_endpoint
            current.relay_host = host
            current.relay_port = port
            if relay_pid is not None:
                current.relay_pid = relay_pid
            current.generation = target_generation
            current.auth_verified = False
            current.auth_verified_at = None
            if current.scheduler_running_at is None:
                current.scheduler_running_at = when
            transition(current, READY, now=when)
            return current

        update = self.store.mutate_record(
            job_id,
            expected_revision=None,
            mutate=mutate,
            now=when,
        )
        if not update.applied:
            reason = rejected[-1] if rejected else update.record.state
            if reason in ("stale_generation", "stale_scheduler_id"):
                raise JobError(reason)
            raise IllegalTransition(update.record.state, READY)
        record = update.record
        await self.quota.mark(job_id, record.state)
        # ---- crash window: readiness persisted, caller has not been answered.
        self._phase("after_ready_publish", record)
        return record

    async def reattach_ready(
        self,
        job_id: str,
        *,
        node: str | None = None,
        container_endpoint: str | None = None,
        relay_endpoint: str | None = None,
        relay_pid: int | None = None,
        generation: int | None = None,
        slurm_job_id: str | None = None,
    ) -> JobRecord:
        """Refresh a ready job's endpoint only while it remains READY.

        A concurrent stop/terminal transition, primary scheduler switch or
        stale generation rejects the publication; no stale endpoint is ever
        written.
        """
        validate_job_id(job_id)
        if not relay_endpoint:
            raise JobError("reattach_ready requires a relay endpoint")
        when = self._now()
        rejected: list[str] = []

        def mutate(current: JobRecord) -> JobRecord | None:
            if current.state != READY:
                rejected.append(current.state)
                return None
            current_scheduler_id = (
                str(current.slurm_job_id).strip()
                if current.slurm_job_id is not None
                else None
            )
            if slurm_job_id is not None and (
                str(slurm_job_id).strip() != current_scheduler_id
            ):
                rejected.append("stale_scheduler_id")
                return None
            if generation is not None:
                requested = int(generation)
                if requested <= current.generation:
                    rejected.append("stale_generation")
                    return None
                current.generation = requested
            host, port = _split_endpoint(relay_endpoint)
            current.node = str(node) if node else current.node
            if container_endpoint is not None:
                current.container_endpoint = container_endpoint
            current.relay_endpoint = relay_endpoint
            current.relay_host = host
            current.relay_port = port
            if relay_pid is not None:
                current.relay_pid = relay_pid
            current.auth_verified = False
            current.auth_verified_at = None
            published_at = when
            payload = {
                "node": current.node,
                "container_endpoint": current.container_endpoint,
                "relay_endpoint": current.relay_endpoint,
                "generation": current.generation,
                "slurm_job_id": current.slurm_job_id,
                "published_at": published_at,
            }
            self.store.save_ready(job_id, payload)
            self.store.save_relay(
                job_id,
                {
                    "endpoint": current.relay_endpoint,
                    "host": host,
                    "port": port,
                    "pid": current.relay_pid,
                    "generation": current.generation,
                    "updated_at": published_at,
                },
            )
            return current

        update = self.store.mutate_record(
            job_id,
            expected_revision=None,
            mutate=mutate,
            now=when,
        )
        if not update.applied:
            reason = rejected[-1] if rejected else update.record.state
            if reason in ("stale_generation", "stale_scheduler_id"):
                raise JobError(reason)
            raise IllegalTransition(update.record.state, READY)
        return update.record

    async def mark_authenticated(
        self,
        job_id: str,
        *,
        generation: int | None = None,
        now: float | None = None,
    ) -> JobRecord:
        """CAS-mark a published endpoint as authenticated after a verified dial."""
        validate_job_id(job_id)
        when = self._now() if now is None else float(now)
        rejected: list[str] = []

        def mutate(current: JobRecord) -> JobRecord | None:
            readiness = job_readiness(current)
            if not readiness.endpoint_published:
                rejected.append(current.state)
                return None
            if generation is not None and int(generation) != current.generation:
                rejected.append("stale_generation")
                return None
            current.auth_verified = True
            current.auth_verified_at = when
            return current

        update = self.store.mutate_record(
            job_id,
            expected_revision=None,
            mutate=mutate,
            now=when,
        )
        if not update.applied:
            reason = rejected[-1] if rejected else update.record.state
            if reason == "stale_generation":
                raise JobError("stale_generation")
            raise JobError("job endpoint is not ready")
        return update.record

    async def bind_pending_host_key(
        self,
        job_id: str,
        *,
        fingerprint: str,
        expected_identity: Mapping[str, object] | None = None,
        expected_cluster: str | None = None,
        now: float | None = None,
    ) -> JobRecord:
        """CAS wrapper for the operator-only pending-trust pin binding."""
        validate_job_id(job_id)
        when = self._now() if now is None else float(now)

        def mutate(current: JobRecord) -> JobRecord:
            return bind_pending_host_key(
                current,
                fingerprint=fingerprint,
                expected_identity=expected_identity,
                expected_cluster=expected_cluster,
                now=when,
            )

        update = self.store.mutate_record(
            job_id,
            expected_revision=None,
            mutate=mutate,
            now=when,
        )
        if not update.applied:
            raise ManagedBindingError(
                "binding_conflict", "pending host-key binding was not applied"
            )
        return update.record

    async def _query_scheduler_for_id(
        self, record: JobRecord, slurm_job_id: str
    ) -> SchedulerObservation:
        query_record = replace(record, slurm_job_id=slurm_job_id)
        return await self._query_scheduler(query_record)

    def _merge_conflict_ids_from_evidence(self, record: JobRecord) -> JobRecord:
        """Fold durable conflict ids from submission/scheduler files.

        Covers a crash between auxiliary evidence and the record write from an
        older writer as well as any legacy partial state.  Records with no
        unaccounted durable id are returned untouched.
        """
        if record.state == TERMINAL:
            return record
        when = self._now()

        def mutate(current: JobRecord) -> JobRecord | None:
            if current.state == TERMINAL:
                return None
            candidates: list[Any] = []
            submission = self.store.load_submission(current.job_id)
            if isinstance(submission, Mapping):
                raw_ids = submission.get("conflicting_slurm_job_ids")
                if isinstance(raw_ids, (list, tuple)):
                    candidates.extend(raw_ids)
                candidates.append(submission.get("conflicting_slurm_job_id"))
                if submission.get("conflict_ack") or submission.get(
                    "uncertainty_code"
                ) == "scheduler_id_conflict":
                    candidates.append(submission.get("slurm_job_id"))
            scheduler = self.store.load_scheduler(current.job_id)
            if isinstance(scheduler, Mapping):
                raw_ids = scheduler.get("conflicting_slurm_job_ids")
                if isinstance(raw_ids, (list, tuple)):
                    candidates.extend(raw_ids)
                candidates.append(scheduler.get("conflicting_slurm_job_id"))
                if scheduler.get("late_ack") or scheduler.get(
                    "conflicting_ack"
                ):
                    candidates.append(scheduler.get("previous_slurm_job_id"))
                    candidates.append(scheduler.get("slurm_job_id"))
            known = list(_known_scheduler_ids(current))
            new_ids = [
                sid
                for sid in _ordered_scheduler_ids(candidates)
                if sid not in known
            ]
            if not new_ids:
                return None
            all_ids = list(known)
            for sid in new_ids:
                if sid not in all_ids:
                    all_ids.append(sid)
            if not _valid_slurm_id(current.slurm_job_id):
                current.slurm_job_id = all_ids[0]
            current.conflicting_slurm_job_ids = tuple(
                sid for sid in all_ids if sid != current.slurm_job_id
            )
            resolved = set(current.resolved_slurm_job_ids)
            current.resolved_slurm_job_ids = tuple(
                sid for sid in all_ids if sid in resolved
            )
            current.charged = True
            current.uncertainty_code = "scheduler_id_conflict"
            if current.state in (SUBMITTING, SUBMISSION_UNKNOWN):
                current.state = SUBMISSION_UNKNOWN
            elif current.state != STOPPING:
                current.state = SUBMISSION_UNKNOWN
            return current

        update = self.store.mutate_record(
            record.job_id,
            expected_revision=record.revision,
            mutate=mutate,
            now=when,
        )
        return update.record

    def _reopen_terminal_from_late_ack(self, record: JobRecord) -> JobRecord:
        """Reopen a terminal record when durable late/conflicting ack files
        prove an unaccounted accepted scheduler id.

        This is the defensive half of the crash-consistency fix: writers save
        the reopened job.json before auxiliary evidence, and reconciliation
        also repairs any older crash state that left TERMINAL/charged=False in
        job.json beside late-ack scheduler/submission/terminal files.
        """
        if record.state != TERMINAL:
            return record
        when = self._now()

        def mutate(current: JobRecord) -> JobRecord | None:
            if current.state != TERMINAL:
                return None
            accepted_candidates: list[Any] = []
            submission = self.store.load_submission(current.job_id)
            if isinstance(submission, Mapping):
                if submission.get("late_ack") is True:
                    accepted_candidates.append(submission.get("slurm_job_id"))
                if submission.get("conflict_ack") is True or submission.get(
                    "uncertainty_code"
                ) == "scheduler_id_conflict":
                    accepted_candidates.append(
                        submission.get("conflicting_slurm_job_id")
                    )
                    accepted_candidates.append(submission.get("slurm_job_id"))
                raw_ids = submission.get("conflicting_slurm_job_ids")
                if isinstance(raw_ids, (list, tuple)):
                    accepted_candidates.extend(raw_ids)
            scheduler = self.store.load_scheduler(current.job_id)
            scheduler_cluster: str | None = None
            scheduler_evidence_ids: set[str] = set()
            if isinstance(scheduler, Mapping):
                raw_cluster = scheduler.get("cluster")
                if isinstance(raw_cluster, str) and raw_cluster.strip():
                    scheduler_cluster = raw_cluster.strip()
                scheduler_evidence_ids.update(
                    _ordered_scheduler_ids(
                        (
                            scheduler.get("slurm_job_id"),
                            scheduler.get("previous_slurm_job_id"),
                            scheduler.get("conflicting_slurm_job_id"),
                        )
                    )
                )
                raw_ids = scheduler.get("conflicting_slurm_job_ids")
                if isinstance(raw_ids, (list, tuple)):
                    scheduler_evidence_ids.update(_ordered_scheduler_ids(raw_ids))
                    accepted_candidates.extend(raw_ids)
                if scheduler.get("late_ack") is True or scheduler.get(
                    "conflicting_ack"
                ):
                    accepted_candidates.append(scheduler.get("slurm_job_id"))
                    accepted_candidates.append(
                        scheduler.get("previous_slurm_job_id")
                    )
                accepted_candidates.append(
                    scheduler.get("conflicting_slurm_job_id")
                )
            terminal = self.store.load_terminal(current.job_id)
            if isinstance(terminal, Mapping) and terminal.get("superseded") is True:
                accepted_candidates.append(
                    terminal.get("late_slurm_job_id")
                )
                accepted_candidates.append(
                    terminal.get("conflicting_slurm_job_id")
                )
            known = list(_known_scheduler_ids(current))
            candidates = _ordered_scheduler_ids(accepted_candidates)
            new_ids = [sid for sid in candidates if sid not in known]
            current_id = (
                str(current.slurm_job_id).strip()
                if current.slurm_job_id is not None
                else None
            )
            if current_id is None:
                new_ids = list(candidates)
            elif not new_ids:
                return None
            if not new_ids:
                return None
            all_ids = list(known)
            for sid in new_ids:
                if sid not in all_ids:
                    all_ids.append(sid)
            old_resolved = set(current.resolved_slurm_job_ids)
            if current_id is not None and _valid_slurm_id(current_id):
                old_resolved.add(current_id)
            new_primary = new_ids[0]
            current.slurm_job_id = new_primary
            if (
                scheduler_cluster is not None
                and new_primary in scheduler_evidence_ids
                and scheduler_cluster != current.cluster
            ):
                current.cluster = scheduler_cluster
            current.conflicting_slurm_job_ids = tuple(
                sid for sid in all_ids if sid != new_primary
            )
            current.resolved_slurm_job_ids = tuple(
                sid for sid in all_ids if sid in old_resolved
            )
            current.state = SUBMISSION_UNKNOWN
            current.charged = True
            current.terminal_reason = None
            current.terminal_at = None
            current.scheduler_state = None
            current.scheduler_status = None
            current.scheduler_code = None
            self.store.reset_reopened_terminal_readiness(current)
            current.uncertainty_code = (
                "accepted_after_terminal"
                if current_id is None
                else "scheduler_id_conflict"
            )
            current.updated_at = when
            return current

        update = self.store.mutate_record(
            record.job_id,
            expected_revision=record.revision,
            mutate=mutate,
            now=when,
        )
        return update.record

    async def _account_quota(self, record: JobRecord) -> None:
        """Apply quota accounting for a terminal or state-changing result."""
        if record.state == TERMINAL:
            if terminal_activation_cancel_pending(record):
                # Retained charge is released only after confirmed cancel.
                await self.quota.mark(
                    record.job_id, record.state, definitive=False
                )
                return
            await self.quota.release(record.job_id, definitive=True)
        else:
            await self.quota.mark(record.job_id, record.state)

    async def _reconcile_conflict_ids(self, record: JobRecord) -> JobRecord:
        """Verify every unresolved scheduler id of a conflict record.

        Only terminal observations resolve an id; unavailable/ambiguous
        observations keep the charge and uncertainty.  The charge is released
        only after every tracked id is resolved terminal.
        """
        known = list(_known_scheduler_ids(record))
        resolved = set(record.resolved_slurm_job_ids)
        pending_ids = [sid for sid in known if sid not in resolved]
        observations: dict[str, SchedulerObservation] = {}
        for sid in pending_ids:
            observations[sid] = await self._query_scheduler_for_id(record, sid)
        when = self._now()

        def mutate(current: JobRecord) -> JobRecord | None:
            if current.state == TERMINAL:
                return None
            current_known = list(_known_scheduler_ids(current))
            current_resolved = set(current.resolved_slurm_job_ids)
            terminal_states: dict[str, str] = {}
            for sid, observation in observations.items():
                state = scheduler_observation_state(observation)
                if state is not None and scheduler_state_is_terminal(state):
                    current_resolved.add(sid)
                    terminal_states[sid] = state
            unresolved = [
                sid for sid in current_known if sid not in current_resolved
            ]
            if not unresolved:
                primary = (
                    current.slurm_job_id
                    if current.slurm_job_id in current_known
                    else (current_known[0] if current_known else None)
                )
                if primary is not None:
                    current.slurm_job_id = primary
                current.conflicting_slurm_job_ids = tuple(
                    sid for sid in current_known if sid != current.slurm_job_id
                )
                current.resolved_slurm_job_ids = tuple(
                    sid for sid in current_known if sid in current_resolved
                )
                final_state = terminal_states.get(primary)
                if final_state is None and terminal_states:
                    final_state = next(iter(terminal_states.values()))
                if final_state is None:
                    final_state = current.scheduler_state
                current.scheduler_state = final_state
                reason = (
                    f"scheduler_{final_state.lower()}"
                    if final_state
                    else "scheduler_conflict_resolved"
                )
                transition(
                    current,
                    TERMINAL,
                    reason=reason,
                    scheduler_state=final_state,
                    now=when,
                )
                current.charged = False
                current.uncertainty_code = None
                scheduler_payload = self._scheduler_payload(
                    current, final_state, now=when
                )
                if current_known:
                    scheduler_payload["slurm_job_ids"] = current_known
                self.store.save_scheduler(current.job_id, scheduler_payload)
                terminal_payload: dict[str, Any] = {
                    "state": current.state,
                    "reason": current.terminal_reason,
                    "scheduler_state": final_state,
                    "slurm_job_id": current.slurm_job_id,
                    "at": current.terminal_at,
                    "authoritative": True,
                }
                if current_known:
                    terminal_payload["conflicting_slurm_job_ids"] = list(
                        current.conflicting_slurm_job_ids
                    )
                    terminal_payload["resolved_slurm_job_ids"] = list(
                        current.resolved_slurm_job_ids
                    )
                    terminal_payload["slurm_job_ids"] = current_known
                self.store.save_terminal(current.job_id, terminal_payload)
                self.store._update_submission(
                    current,
                    now=when,
                    status="terminal",
                    dispatch_state="terminal",
                    terminal_reason=current.terminal_reason,
                    dispatch_lease=None,
                )
                return current

            active_unresolved = [
                sid
                for sid in unresolved
                if sid in observations
                and scheduler_observation_state(observations[sid]) is not None
            ]
            if current.slurm_job_id in unresolved:
                new_primary = current.slurm_job_id
            else:
                new_primary = next(
                    (sid for sid in unresolved if sid in active_unresolved),
                    unresolved[0],
                )
            previous_primary = current.slurm_job_id
            if new_primary != previous_primary:
                self._clear_record_readiness(current)
                self.store.clear_ready(current.job_id)
                if current.state == READY:
                    # READY only allows STOPPING/TERMINAL transitions.  Match
                    # the record_ack conflict quarantine so the new primary's
                    # observation below can attach or mark it ready.
                    current.state = SUBMISSION_UNKNOWN
                    current.scheduler_state = None
                    current.scheduler_status = None
                    current.scheduler_code = None
                    current.updated_at = when
            current.slurm_job_id = new_primary
            current.conflicting_slurm_job_ids = tuple(
                sid for sid in current_known if sid != new_primary
            )
            current.resolved_slurm_job_ids = tuple(
                sid for sid in current_known if sid in current_resolved
            )
            observation = observations.get(new_primary)
            state = (
                scheduler_observation_state(observation)
                if observation is not None
                else None
            )
            if observation is not None:
                current.scheduler_status = observation.status
                current.scheduler_code = observation.code or None
            conflict_persists = len(unresolved) > 1
            if state is not None:
                current.scheduler_state = state
                if scheduler_state_is_terminal(state):
                    pass
                elif current.state == STOPPING:
                    pass
                elif state in SCHEDULER_PENDING_STATES:
                    if current.state in (SUBMITTING, SUBMISSION_UNKNOWN):
                        transition(
                            current,
                            PENDING,
                            scheduler_state=state,
                            now=when,
                        )
                elif state in SCHEDULER_RUNNING_STATES:
                    if current.state in (SUBMITTING, SUBMISSION_UNKNOWN):
                        transition(
                            current,
                            PENDING,
                            scheduler_state=state,
                            now=when,
                        )
                    if current.state == PENDING:
                        transition(
                            current,
                            STARTING,
                            scheduler_state=state,
                            now=when,
                        )
                    if current.scheduler_running_at is None:
                        current.scheduler_running_at = when
                    if current.run_mode != "headless":
                        ready = self.store.load_ready(current.job_id)
                        if current.state == STARTING and ready is not None:
                            if self._ready_matches_primary(current, ready):
                                self._apply_ready_payload(current, ready)
                                transition(
                                    current,
                                    READY,
                                    scheduler_state=state,
                                    now=when,
                                )
                                current.auth_verified = False
                                current.auth_verified_at = None
                            else:
                                self._clear_record_readiness(current)
                                self.store.clear_ready(current.job_id)
            if conflict_persists:
                current.uncertainty_code = "scheduler_id_conflict"
            elif state is not None and (
                state in SCHEDULER_PENDING_STATES
                or state in SCHEDULER_RUNNING_STATES
            ):
                if current.uncertainty_code in (
                    "accepted_after_terminal",
                    "scheduler_id_conflict",
                ):
                    current.uncertainty_code = None
            elif state is None and current.uncertainty_code in (
                "accepted_after_terminal",
                "scheduler_id_conflict",
            ):
                current.uncertainty_code = "scheduler_id_conflict"
            self.store.save_scheduler(
                current.job_id,
                self._scheduler_payload(current, state, now=when),
            )
            other_id = next(
                (
                    sid
                    for sid in current.conflicting_slurm_job_ids
                    if sid != new_primary
                ),
                None,
            )
            self.store._update_submission(
                current,
                now=when,
                uncertainty_code=current.uncertainty_code,
                conflicting_slurm_job_id=other_id,
                conflicting_slurm_job_ids=list(
                    current.conflicting_slurm_job_ids
                ),
                resolved_slurm_job_ids=list(current.resolved_slurm_job_ids),
            )
            return current

        update = self.store.mutate_record(
            record.job_id,
            expected_revision=record.revision,
            mutate=mutate,
            now=when,
        )
        updated = update.record
        if update.applied and updated.state == STOPPING:
            updated = await self._cancel_unresolved_scheduler_ids(
                updated.job_id, updated
            )
        return updated

    # -- observation --------------------------------------------------------

    async def poll(self, job_id: str) -> JobRecord:
        """Query the scheduler once and fold the result under CAS."""
        validate_job_id(job_id)
        loaded = self.store.load_record(job_id)
        if loaded.state == TERMINAL:
            reopened = self._reopen_terminal_from_late_ack(loaded)
            if reopened.state == TERMINAL:
                await self._account_quota(reopened)
                return reopened
            loaded = reopened
            await self.quota.mark(loaded.job_id, loaded.state)
        if _record_has_conflict_ids(
            loaded
        ) or loaded.uncertainty_code == "scheduler_id_conflict":
            loaded = self._merge_conflict_ids_from_evidence(loaded)
        if not loaded.slurm_job_id:
            await self._account_quota(loaded)
            return loaded
        if _record_has_conflict_ids(loaded):
            result = await self._reconcile_conflict_ids(loaded)
        else:
            observation = await self._query_scheduler(loaded)
            result = await self._apply_scheduler_state(loaded, observation)
        await self._account_quota(result)
        return result

    async def _apply_scheduler_state(
        self, record: JobRecord, scheduler_state: Any
    ) -> JobRecord:
        loaded = record
        observation = normalize_scheduler_observation(scheduler_state)
        state = scheduler_observation_state(observation)
        when = self._now()
        expected_identity = self._observation_identity(loaded)

        if state is None:
            # Unavailable/inconclusive/empty observation: record sanitized status
            # metadata only, never a lifecycle transition and never free quota.
            def metadata_mutate(current: JobRecord) -> JobRecord | None:
                if self._observation_identity(current) != expected_identity:
                    return None
                if current.state == TERMINAL:
                    return None
                current.scheduler_status = observation.status
                current.scheduler_code = observation.code or None
                return current

            update = self.store.mutate_record(
                loaded.job_id,
                expected_revision=loaded.revision,
                mutate=metadata_mutate,
                now=when,
            )
            return update.record

        def mutate(current: JobRecord) -> JobRecord | None:
            if self._observation_identity(current) != expected_identity:
                return None
            if current.state == TERMINAL:
                return None
            if _record_has_conflict_ids(current):
                # Never release a conflicted record from a single-id
                # observation; the conflict reconciliation path must verify
                # every unresolved accepted id first.
                return None
            current.scheduler_state = state
            current.scheduler_status = observation.status
            current.scheduler_code = observation.code or None

            if scheduler_state_is_terminal(state):
                transition(
                    current,
                    TERMINAL,
                    reason=f"scheduler_{state.lower()}",
                    scheduler_state=state,
                    now=when,
                )
                current.charged = False
                current.uncertainty_code = None
                self.store.save_scheduler(
                    current.job_id,
                    self._scheduler_payload(current, state, now=when),
                )
                self.store.save_terminal(
                    current.job_id,
                    {
                        "state": current.state,
                        "reason": current.terminal_reason,
                        "scheduler_state": state,
                        "slurm_job_id": current.slurm_job_id,
                        "at": current.terminal_at,
                        "authoritative": True,
                    },
                )
                self.store._update_submission(
                    current,
                    now=when,
                    status="terminal",
                    dispatch_state="terminal",
                    terminal_reason=current.terminal_reason,
                    dispatch_lease=None,
                )
                return current

            if current.state == STOPPING:
                # A stale PENDING/RUNNING reply must never revert STOPPING;
                # only definitive terminal evidence above leaves it.
                self.store.save_scheduler(
                    current.job_id,
                    self._scheduler_payload(current, state, now=when),
                )
                return current

            if state in SCHEDULER_PENDING_STATES:
                if current.state in (SUBMITTING, SUBMISSION_UNKNOWN):
                    transition(
                        current,
                        PENDING,
                        scheduler_state=state,
                        now=when,
                    )
                    if current.uncertainty_code in (
                        "accepted_after_terminal",
                        "scheduler_id_conflict",
                    ):
                        current.uncertainty_code = None
                # A starting/ready job never moves backwards on stale PENDING.
                self.store.save_scheduler(
                    current.job_id,
                    self._scheduler_payload(current, state, now=when),
                )
                return current

            if state in SCHEDULER_RUNNING_STATES:
                if current.state in (SUBMITTING, SUBMISSION_UNKNOWN):
                    transition(
                        current,
                        PENDING,
                        scheduler_state=state,
                        now=when,
                    )
                    if current.uncertainty_code in (
                        "accepted_after_terminal",
                        "scheduler_id_conflict",
                    ):
                        current.uncertainty_code = None
                if current.state == PENDING:
                    transition(
                        current,
                        STARTING,
                        scheduler_state=state,
                        now=when,
                    )
                if current.scheduler_running_at is None:
                    current.scheduler_running_at = when
                if current.run_mode != "headless":
                    ready = self.store.load_ready(current.job_id)
                    if current.state == STARTING and ready is not None:
                        if self._ready_matches_primary(current, ready):
                            self._apply_ready_payload(current, ready)
                            transition(
                                current,
                                READY,
                                scheduler_state=state,
                                now=when,
                            )
                            current.auth_verified = False
                            current.auth_verified_at = None
                        else:
                            self._clear_record_readiness(current)
                            self.store.clear_ready(current.job_id)
                self.store.save_scheduler(
                    current.job_id,
                    self._scheduler_payload(current, state, now=when),
                )
                return current

            # Requeued/suspended/unknown/other: observation only, full charge.
            self.store.save_scheduler(
                current.job_id,
                self._scheduler_payload(current, state, now=when),
            )
            return current

        update = self.store.mutate_record(
            loaded.job_id,
            expected_revision=loaded.revision,
            mutate=mutate,
            now=when,
        )
        return update.record

    @staticmethod
    def _ready_matches_primary(
        record: JobRecord, payload: Mapping[str, Any] | None
    ) -> bool:
        """Reject readiness published for another scheduler id or generation."""
        if not isinstance(payload, Mapping):
            return False
        ready_generation = payload.get("generation")
        if (
            not isinstance(ready_generation, int)
            or isinstance(ready_generation, bool)
            or ready_generation < record.generation
        ):
            return False
        ready_scheduler_id = payload.get("slurm_job_id")
        return (
            record.slurm_job_id is not None
            and ready_scheduler_id == record.slurm_job_id
        )

    @staticmethod
    def _clear_record_readiness(record: JobRecord) -> None:
        record.node = None
        record.container_endpoint = None
        record.relay_endpoint = None
        record.relay_host = None
        record.relay_port = None
        record.relay_pid = None
        record.ready_at = None
        record.auth_verified = False
        record.auth_verified_at = None

    @staticmethod
    def _apply_ready_payload(record: JobRecord, payload: Mapping[str, Any]) -> None:
        record.node = payload.get("node", record.node)
        record.container_endpoint = payload.get(
            "container_endpoint", record.container_endpoint
        )
        record.relay_endpoint = payload.get("relay_endpoint", record.relay_endpoint)
        record.relay_host, record.relay_port = _split_endpoint(record.relay_endpoint)
        generation = payload.get("generation")
        if isinstance(generation, int) and not isinstance(generation, bool):
            record.generation = generation

    # -- cancellation and detach -------------------------------------------

    async def stop(self, job_id: str, *, reason: str = "cancelled") -> JobRecord:
        """Explicitly cancel a job and every unresolved scheduler id it owns.

        STOPPING is persisted under the record guard before any scheduler I/O
        (never while holding the guard).  Both the primary ``slurm_job_id`` and
        any conflicting accepted ids are cancelled.  The durable record is
        re-read under the CAS guard immediately before and after awaits; a
        concurrent terminal transition or identity change wins and suppresses
        ``scancel``.
        """
        validate_job_id(job_id)
        loaded = self.store.load_record(job_id)
        if loaded.state == TERMINAL:
            return loaded
        when = self._now()
        if loaded.state in (
            SUBMITTING,
            SUBMISSION_UNKNOWN,
        ) and not _unresolved_scheduler_ids(loaded):
            aborted = self.store.abort_unsent_intent(
                job_id, "cancelled_before_dispatch", now=when
            )
            if aborted.state == TERMINAL:
                await self.quota.release(job_id, definitive=True)
                return aborted

        def mutate(current: JobRecord) -> JobRecord | None:
            if current.state == TERMINAL:
                return None
            if current.state in (
                SUBMITTING,
                SUBMISSION_UNKNOWN,
            ) and not _unresolved_scheduler_ids(current):
                # Without an accepted id there is nothing to scancel and a
                # STOPPING record could never be reconciled or released.
                raise AdmissionDenied(
                    "conflict",
                    "submission has no scheduler id; retry after dispatch completes",
                )
            transition(
                current,
                STOPPING,
                reason=reason,
                scheduler_state="CANCELLING",
                now=when,
            )
            return current

        update = self.store.mutate_record(
            job_id,
            expected_revision=None,
            mutate=mutate,
            now=when,
        )
        record = update.record
        if record.state == TERMINAL:
            await self.quota.release(job_id, definitive=True)
            return record
        if update.applied:
            await self.quota.mark(job_id, record.state)
        cancel_identity = (
            record.job_id,
            record.correlation_token,
            record.generation,
        )
        # Re-read durable state under the CAS guard after the quota await.
        current = self._reload_record_under_guard(job_id)
        if current.state == TERMINAL:
            await self.quota.release(job_id, definitive=True)
            return current
        if (
            current.job_id,
            current.correlation_token,
            current.generation,
        ) != cancel_identity:
            await self.quota.mark(job_id, current.state)
            return current
        if _unresolved_scheduler_ids(current):
            current = await self._cancel_unresolved_scheduler_ids(
                job_id, current
            )
        # Re-read once more after the scheduler await; never return a stale
        # STOPPING snapshot over a concurrent terminal transition.
        current = self._reload_record_under_guard(job_id)
        if current.state == TERMINAL:
            await self.quota.release(job_id, definitive=True)
        else:
            await self.quota.mark(job_id, current.state)
        return current

    async def release_confirmed_terminal_quota(self, job_id: str) -> bool:
        """Atomically release quota if the durable record is still confirmed."""
        validate_job_id(job_id)
        confirmed = {"value": False}

        @contextlib.contextmanager
        def confirm():
            stack = contextlib.ExitStack()
            try:
                for _attempt in range(4):
                    record = self.store.try_load_record(job_id)
                    if record is None:
                        confirmed["value"] = False
                        yield False
                        return
                    if record.pool_id:
                        stack.enter_context(
                            self.store.pool_lock(record.pool_id).hold()
                        )
                    stack.enter_context(
                        self.store.acquire_lock(job_id, timeout=10.0)
                    )
                    current = self.store.try_load_record(job_id)
                    if current is None:
                        confirmed["value"] = False
                        yield False
                        return
                    if current.pool_id != record.pool_id:
                        stack.close()
                        stack = contextlib.ExitStack()
                        continue
                    ok = (
                        current.state == TERMINAL
                        and not current.charged
                        and not terminal_activation_cancel_pending(current)
                    )
                    confirmed["value"] = ok
                    yield ok
                    return
                confirmed["value"] = False
                yield False
            finally:
                stack.close()

        await self.quota.release(job_id, definitive=True, confirm=confirm)
        return bool(confirmed["value"])

    async def operator_release(
        self,
        job_id: str,
        *,
        reason: str,
        operator: str,
        scheduler_evidence: str | None = None,
        confirmed_absent: bool = False,
    ) -> JobRecord:
        """Operator-only release of a proven-unsent/confirmed-absent record."""
        record = self.store.operator_release(
            job_id,
            reason=reason,
            operator=operator,
            scheduler_evidence=scheduler_evidence,
            confirmed_absent=confirmed_absent,
            now=self._now(),
        )
        await self.quota.release(record.job_id, definitive=True)
        return record

    async def shutdown(self) -> list[JobRecord]:
        """Detach from every job without cancelling anything.

        A gateway shutdown, route loss or reconnect must not signal Slurm.  The
        durable records remain the source of truth for the next reconciliation.
        """
        return self.store.scan()

    async def detach_all(self) -> list[JobRecord]:
        return await self.shutdown()

    # -- reconciliation -----------------------------------------------------

    async def ensure_reconciled(self) -> ReconciliationReport:
        """Run reconciliation once before accepting submissions."""
        if self._reconciled:
            return ReconciliationReport()
        async with self._reconcile_lock:
            if self._reconciled:
                return ReconciliationReport()
            report = await self.reconcile_all()
            self._reconciled = True
            return report

    async def reconcile_all(self) -> ReconciliationReport:
        """Reconcile every durable record with the scheduler; never submits."""
        records = self.store.scan()
        await self.quota.restore(records)
        report = ReconciliationReport(total=len(records))
        for record in records:
            try:
                await self._reconcile_one(record, report)
            except Exception as exc:  # noqa: BLE001 - keep reconciling others
                report.errors.append(f"{record.job_id}: {exc}")
        # Transitions above persisted first; rebuild once more so the in-memory
        # quota exactly matches disk even if a step partially failed.
        await self.quota.restore(self.store.scan())
        return report

    async def reconcile_job(self, job_id: str) -> ReconciliationReport:
        """Reconcile one durable record (retry path for uncertain recovery)."""
        validate_job_id(job_id)
        records = self.store.scan()
        await self.quota.restore(records)
        record = self.store.load_record(job_id)
        report = ReconciliationReport(total=1)
        try:
            await self._reconcile_one(record, report)
        except Exception as exc:  # noqa: BLE001 - report and keep charge
            report.errors.append(f"{record.job_id}: {exc}")
        await self.quota.restore(self.store.scan())
        return report

    async def _reconcile_one(
        self, record: JobRecord, report: ReconciliationReport
    ) -> None:
        if record.state == TERMINAL:
            reopened = self._reopen_terminal_from_late_ack(record)
            if reopened.state == TERMINAL:
                report.terminal += 1
                return
            record = reopened
            await self.quota.mark(record.job_id, record.state)
            report.recovered += 1

        record = self._merge_conflict_ids_from_evidence(record)

        if not record.slurm_job_id:
            # Close the window between persisting scheduler.json and job.json.
            persisted = self.store.load_scheduler(record.job_id)
            if persisted is not None and _valid_slurm_id(persisted.get("slurm_job_id")):
                persisted_sid = str(persisted["slurm_job_id"])
                persisted_cluster = persisted.get("cluster")
                when = self._now()

                def recover_mutate(current: JobRecord) -> JobRecord | None:
                    if current.state == TERMINAL or current.slurm_job_id:
                        return None
                    current.slurm_job_id = persisted_sid
                    if persisted_cluster is not None:
                        current.cluster = persisted_cluster
                    if current.state in (SUBMITTING, SUBMISSION_UNKNOWN):
                        transition(current, PENDING, now=when)
                    current.uncertainty_code = None
                    self.store.save_submission(
                        current.job_id,
                        self._submission_payload(current, "accepted"),
                    )
                    return current

                update = self.store.mutate_record(
                    record.job_id,
                    expected_revision=record.revision,
                    mutate=recover_mutate,
                    now=when,
                )
                record = update.record
                if update.applied:
                    report.recovered += 1
                if record.state == TERMINAL:
                    report.terminal += 1
                    return

        if not record.slurm_job_id:
            if record.state not in (SUBMITTING, SUBMISSION_UNKNOWN):
                # A non-submitting record without a scheduler id is corrupt but
                # still occupies its slot; leave it for an operator.
                report.uncertain += 1
                return
            submission = self.store.load_submission(record.job_id)
            if _submission_is_unsent(submission):
                if _reservation_owner_active(submission, now=self._now()):
                    await self.quota.mark(record.job_id, record.state)
                    report.uncertain += 1
                    return
                aborted = self.store.abort_unsent_intent(
                    record.job_id, "reconcile_unsent_intent", now=self._now()
                )
                if aborted.state == TERMINAL:
                    await self.quota.release(aborted.job_id, definitive=True)
                    report.terminal += 1
                    return
                record = aborted
                # abort_unsent_intent no-ops once authorize_dispatch advanced
                # the submission marker.  Reload both files under the guard so
                # a concurrent authorization's live lease is observed instead
                # of the stale local unsent snapshot.
                with self.store._record_guard(record):
                    record = self.store.load_record(record.job_id)
                    submission = self.store.load_submission(record.job_id)
            if _submission_dispatch_in_flight(submission):
                # A live dispatch process owns the outcome of this submit.
                # Never declare it unknown or release it from under the
                # in-flight call; retain the charge and wait for its ack.
                await self.quota.mark(record.job_id, record.state)
                report.uncertain += 1
                return
            binding = record.scheduler_binding or record.correlation_token
            found = await self._find_by_token_async(binding)
            if not found:
                if record.state == SUBMITTING:
                    when = self._now()

                    def uncertain_mutate(current: JobRecord) -> JobRecord | None:
                        if current.state != SUBMITTING:
                            return None
                        fresh_submission = self.store.load_submission(
                            current.job_id
                        )
                        if (
                            _submission_is_unsent(fresh_submission)
                            or _submission_dispatch_in_flight(fresh_submission)
                        ):
                            # A concurrent authorization/dispatch now owns the
                            # marker; never erase its lease or declare unknown.
                            return None
                        transition(
                            current,
                            SUBMISSION_UNKNOWN,
                            reason="reconcile_no_scheduler_record",
                            now=when,
                        )
                        current.uncertainty_code = "reconcile_no_scheduler_record"
                        self.store.save_submission(
                            current.job_id,
                            self._submission_payload(current, "unknown"),
                        )
                        return current

                    update = self.store.mutate_record(
                        record.job_id,
                        expected_revision=record.revision,
                        mutate=uncertain_mutate,
                        now=when,
                    )
                    record = update.record
                await self.quota.mark(record.job_id, record.state)
                report.uncertain += 1
                return
            when = self._now()

            def bind_mutate(current: JobRecord) -> JobRecord | None:
                if current.state == TERMINAL or current.slurm_job_id:
                    return None
                fresh_submission = self.store.load_submission(current.job_id)
                if (
                    _submission_is_unsent(fresh_submission)
                    or _submission_dispatch_in_flight(fresh_submission)
                ):
                    return None
                current.slurm_job_id = found
                if current.state in (SUBMITTING, SUBMISSION_UNKNOWN):
                    transition(current, PENDING, now=when)
                current.uncertainty_code = None
                self.store.save_scheduler(
                    current.job_id,
                    self._scheduler_payload(current, None, now=when),
                )
                self.store.save_submission(
                    current.job_id,
                    self._submission_payload(current, "accepted"),
                )
                return current

            update = self.store.mutate_record(
                record.job_id,
                expected_revision=record.revision,
                mutate=bind_mutate,
                now=when,
            )
            record = update.record
            if update.applied:
                report.recovered += 1
            if not record.slurm_job_id:
                await self.quota.mark(record.job_id, record.state)
                report.uncertain += 1
                return

        if _record_has_conflict_ids(
            record
        ) or record.uncertainty_code == "scheduler_id_conflict":
            record = self._merge_conflict_ids_from_evidence(record)
        if _record_has_conflict_ids(record):
            updated = await self._reconcile_conflict_ids(record)
            await self._account_quota(updated)
            if updated.state == TERMINAL:
                report.terminal += 1
            elif updated.state in (
                SUBMITTING,
                SUBMISSION_UNKNOWN,
            ) or updated.uncertainty_code == "scheduler_id_conflict":
                report.uncertain += 1
            else:
                report.active += 1
            return

        observation = await self._query_scheduler(record)
        if scheduler_observation_state(observation) is None:
            record = await self._apply_scheduler_state(record, observation)
            await self._account_quota(record)
            report.uncertain += 1
            return

        record = await self._apply_scheduler_state(record, observation)
        await self._account_quota(record)
        if record.state == TERMINAL:
            report.terminal += 1
        else:
            report.active += 1


def _split_endpoint(endpoint: str | None) -> tuple[str | None, int | None]:
    if not endpoint:
        return None, None
    text = str(endpoint).strip()
    if not text:
        return None, None
    if text.startswith("["):
        # [ipv6]:port
        end = text.find("]")
        if end != -1:
            host = text[1:end]
            rest = text[end + 1 :]
            port = None
            if rest.startswith(":") and rest[1:].isdigit():
                port = int(rest[1:])
            return host, port
    if ":" in text:
        host, port_text = text.rsplit(":", 1)
        if port_text.isdigit():
            return host, int(port_text)
    return text, None
