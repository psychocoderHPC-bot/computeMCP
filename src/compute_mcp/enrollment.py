# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Out-of-band client enrollment with operator approval.

A Terok container that has never been configured can ask the gateway for
access.  The request is **unauthenticated** but grants nothing: it only places a
pending entry in an in-memory queue.  An operator must approve it on the gateway
console (or admin CLI); only then is a token minted, the client appended to the
gateway configuration, and the plaintext token handed back to the requester.

Security properties:

- The pending queue is bounded and entries expire, so an attacker who can reach
  the gateway port cannot grow state without limit.
- A requester proves ownership of its own request with a high-entropy poll
  secret; another client cannot read or hijack the token.
- The plaintext token is held in memory only between approval and the first
  successful poll, then dropped.  The config never stores plaintext.
- Approval is always an explicit human action; there is no path from an
  unauthenticated request to access without it.
"""

from __future__ import annotations

import hmac
import time
from collections.abc import Mapping
from dataclasses import dataclass, field

from .auth import hash_token, new_token

PENDING = "pending"
APPROVED = "approved"
CONSUMED = "consumed"
DENIED = "denied"
EXPIRED = "expired"


class EnrollmentError(Exception):
    """A malformed or rejected enrollment request.  Maps to HTTP 400/404."""


class EnrollmentQueueFull(EnrollmentError):
    """Too many pending requests; maps to HTTP 429."""


def _normalize_list_map(name: str, raw: object) -> dict[str, list[str]] | None:
    """Validate a ``target -> [name, ...]`` grant map (shape only).

    Referential checks (unknown queues/partitions, ``@all-visible`` placement,
    name syntax) belong to the configuration loader and are applied when the
    approved client block is written and re-read.  This helper only guarantees
    the pending record never stores a shape that cannot be rendered.
    """
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise EnrollmentError(f"{name} must be a mapping of target -> list")
    result: dict[str, list[str]] = {}
    for target, value in raw.items():
        if not isinstance(target, str) or not target:
            raise EnrollmentError(f"{name} keys must be target names")
        if not isinstance(value, (list, tuple, set, frozenset)) or isinstance(
            value, str
        ):
            raise EnrollmentError(f"{name}[{target!r}] must be a list of strings")
        if not all(isinstance(item, str) for item in value):
            raise EnrollmentError(f"{name}[{target!r}] must contain only strings")
        items = sorted(value) if isinstance(value, (set, frozenset)) else list(value)
        if len(items) != len(set(items)):
            raise EnrollmentError(f"{name}[{target!r}] contains duplicates")
        result[target] = items
    return result


def _normalize_nested_int_map(name: str, raw: object) -> dict[str, dict[str, int]] | None:
    """Validate a ``target/pool -> {key: non-negative int}`` grant map."""
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise EnrollmentError(f"{name} must be a mapping of key -> table")
    result: dict[str, dict[str, int]] = {}
    for outer, value in raw.items():
        if not isinstance(outer, str) or not outer:
            raise EnrollmentError(f"{name} keys must be names")
        if not isinstance(value, Mapping):
            raise EnrollmentError(f"{name}[{outer!r}] must be a table")
        inner: dict[str, int] = {}
        for key, limit in value.items():
            if not isinstance(key, str) or not key:
                raise EnrollmentError(f"{name}[{outer!r}] keys must be names")
            if (
                not isinstance(limit, int)
                or isinstance(limit, bool)
                or limit < 0
            ):
                raise EnrollmentError(
                    f"{name}[{outer!r}][{key!r}] must be a non-negative integer"
                )
            inner[key] = limit
        result[outer] = inner
    return result


def _normalize_bool_map(name: str, raw: object) -> dict[str, bool] | None:
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise EnrollmentError(f"{name} must be a mapping of target -> bool")
    result: dict[str, bool] = {}
    for target, flag in raw.items():
        if not isinstance(target, str) or not target:
            raise EnrollmentError(f"{name} keys must be target names")
        if not isinstance(flag, bool):
            raise EnrollmentError(f"{name}[{target!r}] must be true or false")
        result[target] = flag
    return result


def normalize_enrollment_grants(
    *,
    allowed_queues: object = None,
    queue_limits: object = None,
    slurm_discovery: object = None,
    slurm_tests: object = None,
    shared_create: object = None,
    resource_limits: object = None,
) -> dict[str, object]:
    """Validate operator-approved Slurm grants before anything is persisted.

    Returns a dict keyed by the ``[clients.<id>]`` schema names; a key whose
    input was ``None`` maps to ``None`` so callers can distinguish "leave the
    stored grant unchanged" from "explicitly empty".  All validation happens
    before any value is returned or applied, so a rejected approval cannot
    partially mutate a pending request or a client block.
    """
    return {
        "allowed_queues": _normalize_list_map("allowed_queues", allowed_queues),
        "queue_limits": _normalize_nested_int_map("queue_limits", queue_limits),
        "slurm_discovery": _normalize_list_map("slurm_discovery", slurm_discovery),
        "slurm_tests": _normalize_list_map("slurm_tests", slurm_tests),
        "shared_create": _normalize_bool_map("shared_create", shared_create),
        "resource_limits": _normalize_nested_int_map(
            "resource_limits", resource_limits
        ),
    }


@dataclass
class PendingEnrollment:
    request_id: str
    client_id: str
    targets: tuple[str, ...]
    label: str | None
    source: str | None
    created_at: float
    expires_at: float
    secret_hash: str
    status: str = PENDING
    # Operator-set per-target private-job limits.  This is deliberately *not* a
    # field of the unauthenticated request: only an operator approval may set
    # quota.  Empty means "use the configured default".
    job_limits: dict[str, int] = field(default_factory=dict)
    # Operator-approved Slurm grants.  Like ``job_limits`` these are *not*
    # fields of the unauthenticated request; pending requests carry empty maps
    # and therefore create no authority.  Persisted through ``append_client``
    # by the gateway when the operator approves the request.
    allowed_queues: dict[str, list[str]] = field(default_factory=dict)
    queue_limits: dict[str, dict[str, int]] = field(default_factory=dict)
    slurm_discovery: dict[str, list[str]] = field(default_factory=dict)
    slurm_tests: dict[str, list[str]] = field(default_factory=dict)
    shared_create: dict[str, bool] = field(default_factory=dict)
    resource_limits: dict[str, dict[str, int]] = field(default_factory=dict)
    # Plaintext token is populated on approval and cleared after first delivery.
    token: str | None = field(default=None, repr=False)

    def is_expired(self, now: float | None = None) -> bool:
        return (now if now is not None else time.time()) >= self.expires_at

    def client_grant_kwargs(self) -> dict[str, object]:
        """Fresh keyword arguments for ``config.append_client``.

        Only the approved Slurm grant fields are returned (``job_limits`` is
        passed separately by the existing approval flow).  Empty maps render no
        client keys, so an approval without grants cannot switch a legacy
        configuration into policy mode or widen another client.
        """
        return {
            "allowed_queues": {
                target: list(values)
                for target, values in self.allowed_queues.items()
            },
            "queue_limits": {
                target: dict(limits)
                for target, limits in self.queue_limits.items()
            },
            "slurm_discovery": {
                target: list(values)
                for target, values in self.slurm_discovery.items()
            },
            "slurm_tests": {
                target: list(values)
                for target, values in self.slurm_tests.items()
            },
            "shared_create": dict(self.shared_create),
            "resource_limits": {
                pool: dict(limits)
                for pool, limits in self.resource_limits.items()
            },
        }


class EnrollmentManager:
    """In-memory, bounded, expiring queue of pending enrollment requests."""

    def __init__(self, *, ttl: float = 600.0, max_pending: int = 32) -> None:
        self._ttl = ttl
        self._max_pending = max_pending
        self._requests: dict[str, PendingEnrollment] = {}

    # -- request side ------------------------------------------------------
    def create(
        self,
        client_id: str,
        targets: tuple[str, ...],
        label: str | None,
        source: str | None,
    ) -> tuple[PendingEnrollment, str]:
        """Register a pending request; return it and the plaintext poll secret."""
        self._expire()
        pending_count = sum(
            1 for r in self._requests.values() if r.status == PENDING
        )
        if pending_count >= self._max_pending:
            raise EnrollmentQueueFull(
                "too many pending enrollment requests; try again later"
            )
        # A client id already queued (or approved but not yet collected) cannot
        # be queued a second time; ids are validated upstream, so collisions
        # here are honest duplicates.
        if any(
            r.client_id == client_id and r.status in (PENDING, APPROVED)
            for r in self._requests.values()
        ):
            raise EnrollmentError(
                f"an enrollment for client {client_id!r} is already pending"
            )
        now = time.time()
        secret = new_token()
        request = PendingEnrollment(
            request_id=new_token(9),
            client_id=client_id,
            targets=targets,
            label=label,
            source=source,
            created_at=now,
            expires_at=now + self._ttl,
            secret_hash=hash_token(secret),
        )
        self._requests[request.request_id] = request
        return request, secret

    def get(self, request_id: str, secret: str) -> PendingEnrollment:
        """Return a request if the poll secret matches, else raise."""
        self._expire()
        request = self._requests.get(request_id)
        # Compare in constant time so a bad request id and a bad secret are
        # indistinguishable, and neither can be probed by timing.
        supplied = hash_token(secret) if secret else ""
        expected = request.secret_hash if request is not None else ""
        if request is None or not hmac.compare_digest(supplied, expected):
            raise EnrollmentError("unknown enrollment request")
        return request

    # -- operator side -----------------------------------------------------
    def list_pending(self) -> list[PendingEnrollment]:
        self._expire()
        return sorted(self._requests.values(), key=lambda r: r.created_at)

    def get_by_id(self, request_id: str) -> PendingEnrollment:
        self._expire()
        request = self._requests.get(request_id)
        if request is None:
            raise EnrollmentError("unknown enrollment request")
        return request

    def approve(
        self,
        request_id: str,
        job_limits: dict[str, int] | None = None,
        *,
        allowed_queues: object = None,
        queue_limits: object = None,
        slurm_discovery: object = None,
        slurm_tests: object = None,
        shared_create: object = None,
        resource_limits: object = None,
    ) -> tuple[PendingEnrollment, str]:
        """Mark a pending request approved and mint its token.

        ``job_limits`` and the Slurm grant kwargs are the operator-supplied
        per-target grants.  The unauthenticated ``create`` path never accepts
        them, so a requester cannot grant itself quota or queue access.  Values
        are validated here for shape; target existence, queue/pool references
        and client authorization are enforced when the client is appended to
        the configuration and the loader re-validates it.

        All validation completes before any field or status is mutated, so an
        invalid or denied approval leaves the pending request untouched.
        """
        request = self.get_by_id(request_id)
        normalized_job_limits: dict[str, int] | None = None
        if job_limits is not None:
            normalized_job_limits = {}
            if not isinstance(job_limits, dict):
                raise EnrollmentError("job_limits must be a mapping")
            for target, value in job_limits.items():
                if (
                    not isinstance(value, int)
                    or isinstance(value, bool)
                    or value < 0
                ):
                    raise EnrollmentError(
                        f"job limit for {str(target)!r} must be a "
                        "non-negative integer"
                    )
                normalized_job_limits[str(target)] = value
        normalized_grants = normalize_enrollment_grants(
            allowed_queues=allowed_queues,
            queue_limits=queue_limits,
            slurm_discovery=slurm_discovery,
            slurm_tests=slurm_tests,
            shared_create=shared_create,
            resource_limits=resource_limits,
        )
        if request.status == PENDING:
            status = APPROVED
            token = new_token()
        elif request.status in (APPROVED, CONSUMED):
            status = request.status
            token = request.token or ""
        else:
            raise EnrollmentError(
                f"request {request_id!r} is {request.status}, cannot approve"
            )
        # Apply only after every validation and status check succeeded.
        if normalized_job_limits is not None:
            request.job_limits = normalized_job_limits
        for name, grant in normalized_grants.items():
            if grant is not None:
                setattr(request, name, grant)
        if status == APPROVED and request.status != APPROVED:
            request.status = APPROVED
            request.token = token
        return request, request.token or ""

    def deny(self, request_id: str) -> PendingEnrollment:
        """Permanently reject a pending (or not-yet-collected) request.

        Denial is terminal: a denied request can never be approved and any
        already-minted but undelivered token is discarded, so a subsequent poll
        cannot reveal it.  A consumed request already delivered its token and is
        left as consumed.
        """
        request = self.get_by_id(request_id)
        if request.status in (PENDING, APPROVED):
            request.status = DENIED
            request.token = None
        return request

    def consume(self, request: PendingEnrollment) -> str | None:
        """Return the approved token exactly once, then clear it from memory."""
        if request.status != APPROVED:
            return None
        token = request.token
        request.token = None
        request.status = CONSUMED
        return token

    def drop(self, request_id: str) -> None:
        self._requests.pop(request_id, None)

    def _expire(self) -> None:
        now = time.time()
        for request in self._requests.values():
            if request.status == PENDING and request.is_expired(now):
                request.status = EXPIRED
        for request_id in [
            r.request_id for r in self._requests.values() if r.status == EXPIRED
        ]:
            del self._requests[request_id]
