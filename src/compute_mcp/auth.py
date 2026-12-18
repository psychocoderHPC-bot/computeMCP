# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Constant-time bearer-token authentication and per-client ACLs."""

from __future__ import annotations

import hashlib
import hmac
import secrets
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from .config import DEFAULT_JOB_LIMIT, ClientConfig, ConfigError
from .slurm_policy import (
    ClientSlurmPolicy,
    effective_access_summary,
    effective_queue_max_jobs as _effective_queue_max_jobs,
    effective_target_max_jobs as _effective_target_max_jobs,
    environment_granted as _environment_granted,
    environment_limit as _environment_limit,
    queue_environments_granted as _queue_environments_granted,
    queue_access as _queue_access,
    shared_create_granted as _shared_create_granted,
    shared_use_granted as _shared_use_granted,
)

TOKEN_PREFIX = "sha256:"


def _default_client_slurm_policy() -> "ClientSlurmPolicy":
    from .slurm_policy import empty_client_slurm_policy

    return empty_client_slurm_policy()


def is_v2_client_config(client: ClientConfig) -> bool:
    """Whether ``client`` was built by the config v2 access-tree loader.

    Loaded clients carry an explicit ``config_version`` marker so an
    admin-only v1 client with no targets/grants is not mistaken for an
    empty-access v2 client.  Hand-built ``ClientConfig`` values without the
    marker fall back to the historical shape check: config v2 clients carry
    only ``slurm_policy.access`` (plus optional pool ``resource_limits``), and
    the empty-access shape is recognised so ``job_limit`` reports the effective
    v2 value (0) rather than the legacy default (1).
    """
    explicit_version = getattr(client, "config_version", None)
    if explicit_version is not None:
        return explicit_version == 2
    policy = client.slurm_policy
    if policy.access:
        return True
    legacy_grant_maps = (
        policy.allowed_queues
        or policy.queue_limits
        or policy.slurm_discovery
        or policy.slurm_tests
        or policy.shared_create
        or policy.resource_limits
    )
    return (
        not client.allow_all
        and not client.admin
        and not client.job_limits
        and not client.targets
        and not legacy_grant_maps
    )


def hash_token(token: str) -> str:
    return TOKEN_PREFIX + hashlib.sha256(token.encode("utf-8")).hexdigest()


def new_token(nbytes: int = 32) -> str:
    return secrets.token_urlsafe(nbytes)


@dataclass(frozen=True)
class Client:
    client_id: str
    allow_all: bool
    targets: frozenset[str]
    label: str | None = None
    # Effective per-target private-job limits (see ``ClientConfig``).  Only the
    # accessor below is the public contract for quota code.
    job_limits: dict[str, int] = field(default_factory=dict)
    # Frozen per-client Slurm grants/limits (see ``ClientConfig.slurm_policy``).
    # It is carried on the authenticated principal so admission and capability
    # code receive exactly the grants that were active at authentication time.
    # Missing/empty maps deny all named queues, discovery and tests; the
    # default keeps every existing ``Client(...)`` constructor valid.
    slurm_policy: "ClientSlurmPolicy" = field(
        default_factory=_default_client_slurm_policy
    )
    # Config schema version the principal was loaded from.  ``1`` preserves the
    # legacy accessors; ``2`` selects the effective values of the access tree.
    config_version: int = 1
    # Explicit gateway administrator identity.  Authorizes the administrator
    # routes and never implies ``allow_all``, target, queue or environment
    # access; ``allow_all`` likewise never grants administration.  Enrollment
    # never sets this flag.
    admin: bool = False

    @property
    def is_admin(self) -> bool:
        return bool(self.admin)

    @property
    def uses_v2_access(self) -> bool:
        """True when this principal carries a config v2 access tree."""
        return self.config_version == 2 or bool(self.slurm_policy.access)

    def _target_access(self, target: str):
        access = self.slurm_policy.access.get(target)
        return access

    def job_limit(self, target: str) -> int:
        """Effective private-job limit for ``target``.

        Config v2 returns the access tree's effective target max-jobs (0 for
        a target without an access entry).  Legacy clients keep the documented
        behaviour: a configured ``job_limits`` value wins, an absent key
        resolves to one private Slurm job.  ``0`` disables private submissions.
        """
        if self.uses_v2_access:
            return _effective_target_max_jobs(self.slurm_policy, target)
        return self.job_limits.get(target, DEFAULT_JOB_LIMIT)

    def effective_target_max_jobs(self, target: str) -> int:
        """Unified effective target max-jobs (v2 access tree or legacy limit)."""
        if self.uses_v2_access:
            return _effective_target_max_jobs(self.slurm_policy, target)
        return self.job_limit(target)

    # -- additive Slurm grant accessors ----------------------------------
    def allowed_queues(self, target: str) -> frozenset[str]:
        """Visible queue aliases for ``target`` (never hidden names).

        Config v2 returns only explicitly listed access queues (including
        discovery-only empty entries); legacy clients keep ``allowed_queues``.
        """
        if self.uses_v2_access:
            access = self._target_access(target)
            return frozenset(access.queues if access is not None else ())
        return frozenset(self.slurm_policy.allowed_queues.get(target, ()))

    def visible_queues(self, target: str) -> frozenset[str]:
        """Alias of :meth:`allowed_queues` with a v2-safe name."""
        return self.allowed_queues(target)

    def may_use_queue(self, target: str, queue: str) -> bool:
        if self.uses_v2_access:
            access = self._target_access(target)
            return bool(access is not None and queue in access.queues)
        return queue in self.slurm_policy.allowed_queues.get(target, frozenset())

    def queue_limit(self, target: str, queue: str) -> int | None:
        """Effective queue max-jobs (v2) or legacy explicit queue limit.

        For config v2 this is always the effective value ``min(queue, target)``
        (0 when the queue is not granted), never an inherited ``None``.
        """
        if self.uses_v2_access:
            return _effective_queue_max_jobs(self.slurm_policy, target, queue)
        return self.slurm_policy.queue_limits.get(target, {}).get(queue)

    def environments(self, target: str, queue: str) -> frozenset[str]:
        """Environment names granted on ``queue`` (empty for hidden/legacy)."""
        if not self.uses_v2_access:
            return frozenset()
        return _queue_environments_granted(self.slurm_policy, target, queue)

    def may_use_queue_environment(
        self, target: str, queue: str, environment: str
    ) -> bool:
        if not self.uses_v2_access:
            return False
        return _environment_granted(
            self.slurm_policy, target, queue, environment
        )

    def environment_limit(self, target: str, environment: str) -> int | None:
        """Target-wide config v2 environment cap (``None`` when unlimited)."""
        if not self.uses_v2_access:
            return None
        return _environment_limit(self.slurm_policy, target, environment)

    def environment_limits(self, target: str) -> dict[str, int]:
        access = self._target_access(target)
        if access is None:
            return {}
        return dict(access.environment_limits)

    def queue_test(self, target: str, queue: str) -> bool:
        """Whether the bounded scheduler-test grant exists on ``queue``."""
        if not self.uses_v2_access:
            return False
        entry = _queue_access(self.slurm_policy, target, queue)
        return bool(entry is not None and entry.test)

    def queue_associations(self, target: str, queue: str) -> bool:
        """Whether own-account association inspection is granted on ``queue``."""
        if not self.uses_v2_access:
            return False
        entry = _queue_access(self.slurm_policy, target, queue)
        return bool(entry is not None and entry.associations)

    def may_shared_use(self, target: str, queue: str) -> bool:
        """Whether attaching to the fixed shared job on ``queue`` is granted."""
        if not self.uses_v2_access:
            return False
        return _shared_use_granted(self.slurm_policy, target, queue)

    def slurm_discovery(self, target: str) -> frozenset[str]:
        # Legacy partition grant map.  Config v2 carries discovery in the
        # access tree/inspect.fields and exposes no legacy partition list.
        return frozenset(self.slurm_policy.slurm_discovery.get(target, ()))

    def slurm_tests(self, target: str) -> frozenset[str]:
        # Legacy partition test map; config v2 uses ``queue_test``.
        return frozenset(self.slurm_policy.slurm_tests.get(target, ()))

    def may_shared_create(self, target: str) -> bool:
        """Raw explicit shared-creation grant; queue/profile rules still apply."""
        if self.uses_v2_access:
            access = self._target_access(target)
            return bool(access is not None and access.shared_create)
        return self.slurm_policy.shared_create.get(target) is True

    def shared_create_allowed(self, target: str, queue: str) -> bool:
        """Full shared-creation check (target flag, queue shared-use, caps)."""
        return bool(
            _shared_create_granted(self.slurm_policy, target, queue, self)
        )

    def resource_limit(self, pool: str, dimension: str) -> int | None:
        return self.slurm_policy.resource_limits.get(pool, {}).get(dimension)

    def resource_limits(self, pool: str) -> dict[str, int]:
        """Copy of the client's pool resource limits (empty means inherit)."""
        return dict(self.slurm_policy.resource_limits.get(pool, {}))

    def effective_rights_summary(self, snapshot=None) -> dict[str, object]:
        """Sanitized effective-rights summary for this principal.

        With a :class:`PolicySnapshot` this delegates to the policy resolver's
        ``effective_access_summary`` (target/queue/environment rights, allowed
        maxima and not-runnable reasons, without hidden names).  Without a
        snapshot it reports only the grants frozen on this principal.
        """
        if snapshot is not None:
            return dict(effective_access_summary(snapshot, self.client_id))
        summary: dict[str, object] = {}
        if self.uses_v2_access:
            for target in sorted(self.slurm_policy.access):
                access = self.slurm_policy.access[target]
                queues: dict[str, object] = {}
                for alias in sorted(access.queues):
                    entry = access.queues[alias]
                    queues[alias] = {
                        "max_jobs": entry.max_jobs,
                        "effective_max_jobs": _effective_queue_max_jobs(
                            self.slurm_policy, target, alias
                        ),
                        "environments": sorted(entry.environments),
                        "test": bool(entry.test),
                        "associations": bool(entry.associations),
                        "shared_use": bool(entry.shared_use),
                    }
                summary[target] = {
                    "max_jobs": access.max_jobs,
                    "effective_max_jobs": _effective_target_max_jobs(
                        self.slurm_policy, target
                    ),
                    "shared_create": bool(access.shared_create),
                    "environment_limits": dict(access.environment_limits),
                    "queues": queues,
                }
            return summary
        for target in sorted(self.slurm_policy.allowed_queues):
            queues = {}
            for alias in sorted(self.slurm_policy.allowed_queues[target]):
                queues[alias] = {
                    "max_jobs": self.slurm_policy.queue_limits.get(
                        target, {}
                    ).get(alias),
                    "effective_max_jobs": _effective_queue_max_jobs(
                        self.slurm_policy, target, alias
                    ),
                    "environments": [],
                    "test": alias
                    in self.slurm_policy.slurm_tests.get(target, frozenset()),
                    "associations": False,
                    "shared_use": False,
                }
            summary[target] = {
                "max_jobs": self.job_limit(target),
                "effective_max_jobs": self.job_limit(target),
                "shared_create": self.may_shared_create(target),
                "environment_limits": {},
                "queues": queues,
            }
        return summary

    def require_admin(self) -> None:
        if not self.is_admin:
            raise ForbiddenTarget("*")

    def may_access(self, target: str) -> bool:
        return self.allow_all or target in self.targets

    def require_target(self, target: str) -> None:
        if not self.may_access(target):
            raise ForbiddenTarget(target)


class AuthError(Exception):
    """Missing or invalid credentials.  Maps to HTTP 401."""


class ForbiddenTarget(Exception):
    """Authenticated but not allowed to use the requested target.  Maps to 403."""

    def __init__(self, target: str) -> None:
        super().__init__(target)
        self.target = target


class Authenticator:
    """Authenticates bearer tokens against configured client token hashes.

    Comparison is constant-time with respect to the token value.  The client is
    identified before ACL checks, but the error returned for an unknown token
    and the error returned for a known token are deliberately indistinguishable
    to the caller.
    """

    def __init__(self, clients: dict[str, ClientConfig]) -> None:
        if not clients:
            raise ConfigError("authenticator requires at least one client")
        self._clients = dict(clients)
        self._hashes = {cid: c.token_sha256 for cid, c in clients.items()}

    def replace_clients(self, clients: dict[str, ClientConfig]) -> None:
        """Atomically swap the credential/ACL table after a config reload.

        A rotated token, revoked client or reduced grant takes effect in one
        reference swap: callers cannot observe a half-updated table, and the
        next request re-authenticates against the new hashes.  The input is
        validated like the constructor before the swap happens, so a rejected
        reload leaves the previously active credentials untouched.
        """
        if not clients:
            raise ConfigError("authenticator requires at least one client")
        new_clients = dict(clients)
        new_hashes = {cid: c.token_sha256 for cid, c in new_clients.items()}
        # Build both maps first, then publish them with single assignments.
        self._clients = new_clients
        self._hashes = new_hashes

    def _lookup(self, token: str) -> ClientConfig | None:
        """Resolve the client for ``token``, comparing in constant time.

        If more than one configured client carries the candidate hash the
        lookup fails closed with :class:`AuthError` instead of returning an
        order-dependent match.  Config validation rejects duplicate tokens, so
        this guards any path that bypasses it (e.g. a directly built
        ``Authenticator``).
        """
        if not token:
            return None
        candidate = hash_token(token)
        match: ClientConfig | None = None
        for client in self._clients.values():
            if hmac.compare_digest(candidate, client.token_sha256):
                if match is not None:
                    raise AuthError("multiple clients share the same token")
                match = client
        return match

    def authenticate_bearer(self, header: str | None) -> Client:
        if not header:
            raise AuthError("missing Authorization header")
        parts = header.split(None, 1)
        if len(parts) != 2 or parts[0].lower() != "bearer":
            raise AuthError("expected 'Bearer <token>'")
        client = self._lookup(parts[1].strip())
        if client is None:
            raise AuthError("invalid token")
        return Client(
            client_id=client.client_id,
            allow_all=client.allow_all,
            targets=frozenset(client.targets),
            label=client.label,
            job_limits=dict(client.job_limits),
            slurm_policy=client.slurm_policy,
            config_version=2 if is_v2_client_config(client) else 1,
            admin=bool(getattr(client, "admin", False)),
        )

    def known_client(self, token: str) -> Client | None:
        client = self._lookup(token)
        if client is None:
            return None
        return Client(
            client_id=client.client_id,
            allow_all=client.allow_all,
            targets=frozenset(client.targets),
            label=client.label,
            job_limits=dict(client.job_limits),
            slurm_policy=client.slurm_policy,
            config_version=2 if is_v2_client_config(client) else 1,
            admin=bool(getattr(client, "admin", False)),
        )
