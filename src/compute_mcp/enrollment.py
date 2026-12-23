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
- Enrollment and approval never carry, request or persist the gateway
  administrator flag: approved clients keep ``admin = false`` even when the
  granted targets include ``"*"``.  Only a reviewed local configuration edit
  can create an administrator.
"""

from __future__ import annotations

import hmac
import time
from collections.abc import Mapping
from dataclasses import dataclass, field

from .auth import hash_token, new_token
from .config import (
    MAX_POLICY_COUNT,
    ConfigError,
    _normalize_v2_access_parameter,
    parse_limit_memory_mib,
    validate_literal_name,
    validate_target_name,
)

_RESOURCE_LIMIT_INT_DIMENSIONS = frozenset(
    {
        "max-active-jobs",
        "max-total-nodes",
        "max-total-gpus",
        "max-total-cpus",
    }
)
_RESOURCE_LIMIT_DIMENSIONS = _RESOURCE_LIMIT_INT_DIMENSIONS | frozenset(
    {"max-total-memory"}
)

PENDING = "pending"
APPROVED = "approved"
CONSUMED = "consumed"
DENIED = "denied"
EXPIRED = "expired"


class EnrollmentError(Exception):
    """A malformed or rejected enrollment request.  Maps to HTTP 400/404."""


class EnrollmentQueueFull(EnrollmentError):
    """Too many pending requests; maps to HTTP 429."""


class EnrollmentBusy(EnrollmentError):
    """A request is currently being approved; maps to HTTP 409."""


def _normalize_resource_limits(
    name: str, raw: object
) -> dict[str, dict[str, int]] | None:
    """Validate a ``pool -> {dimension: non-negative int}`` grant map.

    ``max-total-memory`` accepts the same memory quantities as the config
    loader (whole MiB integers or unit strings such as ``"512000M"``) and is
    normalized to integer MiB here so enrollment and config reload agree.
    """
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise EnrollmentError(f"{name} must be a mapping of key -> table")
    result: dict[str, dict[str, int]] = {}
    for outer, value in raw.items():
        if not isinstance(outer, str) or not outer:
            raise EnrollmentError(f"{name} keys must be names")
        try:
            outer_name = validate_literal_name(outer, what="resource pool name")
        except ConfigError as exc:
            raise EnrollmentError(str(exc)) from exc
        if not isinstance(value, Mapping):
            raise EnrollmentError(f"{name}[{outer!r}] must be a table")
        inner: dict[str, int] = {}
        for key, limit in value.items():
            if not isinstance(key, str) or not key:
                raise EnrollmentError(f"{name}[{outer!r}] keys must be names")
            if key not in _RESOURCE_LIMIT_DIMENSIONS:
                raise EnrollmentError(
                    f"{name}[{outer!r}] has unsupported dimension {key!r}; "
                    f"valid dimensions: {', '.join(sorted(_RESOURCE_LIMIT_DIMENSIONS))}"
                )
            if key == "max-total-memory":
                try:
                    parsed = parse_limit_memory_mib(
                        limit, where=f"{name}[{outer!r}][{key!r}]"
                    )
                except ConfigError as exc:
                    raise EnrollmentError(str(exc)) from exc
                inner[key] = parsed
                continue
            if (
                isinstance(limit, bool)
                or not isinstance(limit, int)
                or limit < 0
            ):
                raise EnrollmentError(
                    f"{name}[{outer!r}][{key!r}] must be a non-negative integer"
                )
            if limit > MAX_POLICY_COUNT:
                raise EnrollmentError(
                    f"{name}[{outer!r}][{key!r}] is out of range"
                )
            inner[key] = limit
        result[outer_name] = inner
    return result


def _v2_nonneg_int(value: object, where: str) -> int:
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or value < 0
        or value > MAX_POLICY_COUNT
    ):
        raise EnrollmentError(f"{where} must be a non-negative integer")
    return value


def _v2_bool(value: object, where: str) -> bool:
    if type(value) is not bool:
        raise EnrollmentError(f"{where} must be true or false")
    return value


def _normalize_v2_access(raw: object) -> dict[str, object]:
    """Validate an operator-approved config v2 access tree.

    Key spelling (underscore aliases, dotted aliases, wildcard rejection,
    duplicate keys, unknown keys) is delegated to the config writer's
    normalizer so enrollment and ``append_client`` agree exactly.  Value shapes
    are validated here so a pending request can never store a grant tree that
    cannot be rendered or reloaded.  Referential checks (target/queue/
    environment existence) remain with the configuration loader on approve.
    """
    try:
        normalized = _normalize_v2_access_parameter(raw)
    except ConfigError as exc:
        raise EnrollmentError(str(exc)) from exc
    result: dict[str, object] = {}
    for target_name in sorted(normalized):
        table = normalized[target_name]
        if not isinstance(table, dict):
            raise EnrollmentError(
                f"access[{target_name!r}] must be a table of target grants"
            )
        tdata: dict[str, object] = {}
        if "max-jobs" in table:
            tdata["max-jobs"] = _v2_nonneg_int(
                table["max-jobs"], f"access[{target_name!r}].max-jobs"
            )
        if "shared-create" in table:
            tdata["shared-create"] = _v2_bool(
                table["shared-create"],
                f"access[{target_name!r}].shared-create",
            )
        if "environment-limits" in table:
            raw_limits = table["environment-limits"]
            if not isinstance(raw_limits, Mapping):
                raise EnrollmentError(
                    f"access[{target_name!r}].environment-limits must be a table"
                )
            limits: dict[str, int] = {}
            for env_name, limit in raw_limits.items():
                if not isinstance(env_name, str):
                    raise EnrollmentError(
                        "environment-limit keys must be strings"
                    )
                try:
                    validated = validate_target_name(env_name)
                except ConfigError as exc:
                    raise EnrollmentError(str(exc)) from exc
                limits[validated] = _v2_nonneg_int(
                    limit,
                    f"access[{target_name!r}].environment-limits[{env_name!r}]",
                )
            tdata["environment-limits"] = limits
        if "queues" in table:
            raw_queues = table["queues"]
            if not isinstance(raw_queues, Mapping):
                raise EnrollmentError(
                    f"access[{target_name!r}].queues must be a table"
                )
            queues: dict[str, object] = {}
            for alias in sorted(raw_queues):
                raw_qtable = raw_queues[alias]
                if not isinstance(alias, str):
                    raise EnrollmentError("access queue keys must be strings")
                try:
                    queue_name = validate_target_name(alias)
                except ConfigError as exc:
                    raise EnrollmentError(str(exc)) from exc
                if not isinstance(raw_qtable, Mapping):
                    raise EnrollmentError(
                        f"access[{target_name!r}].queues[{alias!r}] must be a table"
                    )
                qdata: dict[str, object] = {}
                if "environments" in raw_qtable:
                    raw_envs = raw_qtable["environments"]
                    if not isinstance(raw_envs, (list, tuple)) or isinstance(
                        raw_envs, str
                    ):
                        raise EnrollmentError(
                            f"access[{target_name!r}].queues[{alias!r}].environments "
                            "must be an array of environment names"
                        )
                    envs: list[str] = []
                    for item in raw_envs:
                        if not isinstance(item, str):
                            raise EnrollmentError(
                                f"access[{target_name!r}].queues[{alias!r}].environments "
                                "must contain only strings"
                            )
                        try:
                            env_name = validate_target_name(item)
                        except ConfigError as exc:
                            raise EnrollmentError(str(exc)) from exc
                        if env_name in envs:
                            raise EnrollmentError(
                                f"access[{target_name!r}].queues[{alias!r}].environments "
                                f"contains duplicate {env_name!r}"
                            )
                        envs.append(env_name)
                    qdata["environments"] = envs
                if "max-jobs" in raw_qtable:
                    qdata["max-jobs"] = _v2_nonneg_int(
                        raw_qtable["max-jobs"],
                        f"access[{target_name!r}].queues[{alias!r}].max-jobs",
                    )
                for flag in ("test", "associations", "shared-use"):
                    if flag in raw_qtable:
                        qdata[flag] = _v2_bool(
                            raw_qtable[flag],
                            f"access[{target_name!r}].queues[{alias!r}].{flag}",
                        )
                queues[queue_name] = qdata
            tdata["queues"] = queues
        result[target_name] = tdata
    return result


def _copy_access(access: Mapping[str, object]) -> dict[str, object]:
    copied: dict[str, object] = {}
    for target, table in access.items():
        assert isinstance(table, Mapping)
        tdata: dict[str, object] = {}
        for key, value in table.items():
            if key == "queues" and isinstance(value, Mapping):
                queues: dict[str, object] = {}
                for alias, qtable in value.items():
                    assert isinstance(qtable, Mapping)
                    qdata: dict[str, object] = {}
                    for qkey, qvalue in qtable.items():
                        if isinstance(qvalue, list):
                            qdata[qkey] = list(qvalue)
                        else:
                            qdata[qkey] = qvalue
                    queues[alias] = qdata
                tdata[key] = queues
            elif key == "environment-limits" and isinstance(value, Mapping):
                tdata[key] = dict(value)
            else:
                tdata[key] = value
        copied[target] = tdata
    return copied


def normalize_enrollment_grants(
    *,
    access: object = None,
    resource_limits: object = None,
) -> dict[str, object]:
    """Validate operator-approved access grants before anything is persisted.

    Enrollment approvals always pass ``access`` (the v2 access tree) and
    optional pool ``resource_limits`` for ``append_client``.  All validation
    happens before any value is returned, so a rejected approval cannot
    partially mutate a pending request or a client block.
    """
    if access is None:
        raise EnrollmentError("access grants are required")
    return {
        "access": _normalize_v2_access(access),
        "resource_limits": _normalize_resource_limits(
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
    # Operator-approved pool resource limits.  These are *not* fields of the
    # unauthenticated request; pending requests carry empty maps and therefore
    # create no authority.  Persisted through ``append_client`` when the
    # operator approves the request.
    resource_limits: dict[str, dict[str, int]] = field(default_factory=dict)
    # Operator-approved access tree (target -> grants).  ``None`` means the
    # request has not been approved yet; an explicitly approved empty tree is
    # ``{}`` and still grants nothing.
    access: dict[str, object] | None = None
    # Plaintext token is populated on approval and cleared after first delivery.
    token: str | None = field(default=None, repr=False)

    def is_expired(self, now: float | None = None) -> bool:
        return (now if now is not None else time.time()) >= self.expires_at

    def client_grant_kwargs(self) -> dict[str, object]:
        """Fresh keyword arguments for ``config.append_client``.

        An approved request returns only ``access`` plus pool
        ``resource_limits``.  Returned structures are copies, never live
        handles into pending state.
        """
        if self.access is None:
            return {}
        return {
            "access": _copy_access(self.access),
            "resource_limits": {
                pool: dict(limits)
                for pool, limits in self.resource_limits.items()
            },
        }


def _new_request_id(existing: Mapping[str, object] | None = None) -> str:
    """Return a request id that cannot be mistaken for a CLI option.

    ``secrets.token_urlsafe`` may produce a leading ``-``, which ``argparse``
    would treat as an option on the operator ``approve <id>`` command.  Re-roll
    on that single-character rejection (and on the unlikely queued-id
    collision) so the generated format and length stay ``new_token(9)`` (12
    URL-safe base64 characters) and the distribution stays uniform over safe
    ids.  Existing ids remain readable because lookup is unchanged.
    """
    while True:
        request_id = new_token(9)
        if not request_id or request_id.startswith("-"):
            continue
        if existing is not None and request_id in existing:
            continue
        return request_id


class EnrollmentManager:
    """In-memory, bounded, expiring queue of pending enrollment requests."""

    def __init__(self, *, ttl: float = 600.0, max_pending: int = 32) -> None:
        self._ttl = ttl
        self._max_pending = max_pending
        self._requests: dict[str, PendingEnrollment] = {}
        self._claimed: set[str] = set()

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
        # Approved-but-uncollected requests retain their plaintext token and
        # access tree until collected or denied and no longer expire with the
        # pending TTL, so they consume the same bounded queue capacity as
        # pending requests.
        live_count = sum(
            1
            for r in self._requests.values()
            if r.status in (PENDING, APPROVED)
        )
        if live_count >= self._max_pending:
            raise EnrollmentQueueFull(
                "too many pending or approved enrollment requests; try again later"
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
            request_id=_new_request_id(self._requests),
            client_id=client_id,
            targets=targets,
            label=label,
            source=source,
            created_at=now,
            expires_at=now + self._ttl,
            secret_hash=hash_token(secret),
        )
        self._requests[request.request_id] = request
        self._prune_terminal_history()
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
        """Return live requests awaiting operator approval or collection.

        Terminal history (denied, consumed, expired) is retained only in a
        bounded window so a requester can still observe the final poll status,
        and is never presented as a pending operator action.
        """
        self._expire()
        return sorted(
            (
                r
                for r in self._requests.values()
                if r.status in (PENDING, APPROVED)
            ),
            key=lambda r: r.created_at,
        )

    def claim(self, request_id: str) -> PendingEnrollment:
        """Atomically claim a pending request for an in-flight approval.

        The gateway claims a request before writing files or awaiting reload
        so a concurrent approve/deny of the same request is rejected instead
        of racing the file mutations or flipping the request state under the
        approval.
        """
        self._expire()
        if request_id in self._claimed:
            raise EnrollmentBusy("enrollment request is being processed")
        request = self._requests.get(request_id)
        if request is None:
            raise EnrollmentError("unknown enrollment request")
        if request.status != PENDING:
            raise EnrollmentError(f"request is {request.status}, not pending")
        self._claimed.add(request_id)
        return request

    def release_claim(self, request_id: str) -> None:
        """Release an approval claim after a failed/aborted attempt."""
        self._claimed.discard(request_id)

    def _prune_terminal_history(self) -> None:
        """Keep the in-memory queue bounded to ``max_pending`` entries total.

        Live requests always win over terminal status tombstones; the oldest
        terminal entries are evicted once live requests plus terminal history
        exceed the bound.
        """
        live = sum(
            1
            for r in self._requests.values()
            if r.status in (PENDING, APPROVED)
        )
        budget = max(0, self._max_pending - live)
        terminals = sorted(
            (
                r
                for r in self._requests.values()
                if r.status in (DENIED, CONSUMED, EXPIRED)
            ),
            key=lambda r: (r.created_at, r.request_id),
        )
        while len(terminals) > budget:
            victim = terminals.pop(0)
            if victim.request_id in self._claimed:
                continue
            self._requests.pop(victim.request_id, None)

    def get_by_id(self, request_id: str) -> PendingEnrollment:
        self._expire()
        request = self._requests.get(request_id)
        if request is None:
            raise EnrollmentError("unknown enrollment request")
        return request

    def approve(
        self,
        request_id: str,
        *,
        resource_limits: object = None,
        access: object = None,
    ) -> tuple[PendingEnrollment, str]:
        """Mark a pending request approved and mint its token.

        Approval requires the validated ``access`` tree (with optional pool
        ``resource_limits``).  The unauthenticated ``create`` path never
        accepts operator grants, so a requester cannot grant itself quota or
        queue access.  Values are validated here for shape; target existence,
        queue/pool references and client authorization are enforced when the
        client is appended to the configuration and the loader re-validates
        it.

        All validation completes before any field or status is mutated, so an
        invalid or denied approval leaves the pending request untouched.
        """
        request = self.get_by_id(request_id)
        if access is None:
            raise EnrollmentError(
                "access grants are required for enrollment approval"
            )
        normalized_grants = normalize_enrollment_grants(
            access=access,
            resource_limits=resource_limits,
        )
        if request.status != PENDING:
            raise EnrollmentError(
                f"request {request_id!r} is {request.status}, cannot approve"
            )
        token = new_token()
        # Apply only after every validation and status check succeeded.
        for name, grant in normalized_grants.items():
            if grant is not None:
                setattr(request, name, grant)
        request.status = APPROVED
        request.token = token
        self._claimed.discard(request_id)
        self._prune_terminal_history()
        return request, token

    def begin_deny(self, request_id: str) -> PendingEnrollment:
        """Reserve a request for operator denial without mutating its status.

        The gateway uses this to serialize file cleanup for an approved but
        uncollected request against concurrent poll/consume and other
        enrollment operations.  Callers must finish with :meth:`finish_deny`
        or abort with :meth:`abort_deny`.
        """
        self._expire()
        if request_id in self._claimed:
            raise EnrollmentBusy("enrollment request is being processed")
        request = self._requests.get(request_id)
        if request is None:
            raise EnrollmentError("unknown enrollment request")
        if request.status in (PENDING, APPROVED):
            self._claimed.add(request_id)
        return request

    def finish_deny(self, request_id: str) -> PendingEnrollment:
        """Complete a denial previously reserved by :meth:`begin_deny`."""
        request = self._requests.get(request_id)
        if request is None:
            self._claimed.discard(request_id)
            raise EnrollmentError("unknown enrollment request")
        if request.status in (PENDING, APPROVED):
            request.status = DENIED
            request.token = None
        self._claimed.discard(request_id)
        self._prune_terminal_history()
        return request

    def abort_deny(self, request_id: str) -> None:
        """Release a denial reservation after a failed cleanup/rollback."""
        self._claimed.discard(request_id)

    def deny(self, request_id: str) -> PendingEnrollment:
        """Permanently reject a pending (or not-yet-collected) request.

        Denial is terminal: a denied request can never be approved and any
        already-minted but undelivered token is discarded, so a subsequent poll
        cannot reveal it.  A consumed request already delivered its token and is
        left as consumed.
        """
        self._expire()
        if request_id in self._claimed:
            raise EnrollmentBusy("enrollment request is being processed")
        request = self._requests.get(request_id)
        if request is None:
            raise EnrollmentError("unknown enrollment request")
        if request.status in (PENDING, APPROVED):
            request.status = DENIED
            request.token = None
        self._prune_terminal_history()
        return request

    def consume(self, request: PendingEnrollment) -> str | None:
        """Return the approved token exactly once, then clear it from memory."""
        if request.status != APPROVED or request.request_id in self._claimed:
            return None
        token = request.token
        request.token = None
        request.status = CONSUMED
        self._prune_terminal_history()
        return token

    def drop(self, request_id: str) -> None:
        self._requests.pop(request_id, None)

    def _expire(self) -> None:
        now = time.time()
        for request in self._requests.values():
            # Only never-approved requests expire here.  Approving a request
            # persists its grant to the client config and token file, and this
            # synchronous in-memory queue cannot perform the gateway's locked
            # file rollback.  Expiring an APPROVED request into EXPIRED would
            # orphan that persisted grant: deny_enrollment only cleans up
            # APPROVED requests, and the plaintext token would be dropped.  Keep
            # approved requests live so they stay collectible and deniable
            # (the gateway deny path removes the appended client block and
            # token hash under the enrollment lock).
            if request.status == PENDING and request.is_expired(now):
                request.status = EXPIRED
                request.token = None
        self._prune_terminal_history()
