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

if TYPE_CHECKING:
    from .slurm_policy import ClientSlurmPolicy

TOKEN_PREFIX = "sha256:"


def _default_client_slurm_policy() -> "ClientSlurmPolicy":
    # Imported lazily: slurm_policy imports the config types at module load and
    # config imports auth lazily from its loader helpers.
    from .slurm_policy import empty_client_slurm_policy

    return empty_client_slurm_policy()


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

    @property
    def is_admin(self) -> bool:
        return self.allow_all

    def job_limit(self, target: str) -> int:
        """Effective private-job limit for ``target``.

        A configured value wins; an absent key resolves to the documented
        default of one private Slurm job per authorized target.  ``0`` disables
        private submissions.  Shared jobs and PTY/exec/file operations are not
        quota'd, so quota code applies the target-kind rule before calling
        this.
        """
        return self.job_limits.get(target, DEFAULT_JOB_LIMIT)

    # -- additive Slurm grant accessors ----------------------------------
    def allowed_queues(self, target: str) -> frozenset[str]:
        """Queue aliases explicitly granted for ``target`` (never implicit)."""
        return frozenset(self.slurm_policy.allowed_queues.get(target, ()))

    def may_use_queue(self, target: str, queue: str) -> bool:
        return queue in self.slurm_policy.allowed_queues.get(target, frozenset())

    def queue_limit(self, target: str, queue: str) -> int | None:
        return self.slurm_policy.queue_limits.get(target, {}).get(queue)

    def slurm_discovery(self, target: str) -> frozenset[str]:
        return frozenset(self.slurm_policy.slurm_discovery.get(target, ()))

    def slurm_tests(self, target: str) -> frozenset[str]:
        return frozenset(self.slurm_policy.slurm_tests.get(target, ()))

    def may_shared_create(self, target: str) -> bool:
        """Raw explicit shared-creation grant; queue/profile rules still apply."""
        return self.slurm_policy.shared_create.get(target) is True

    def resource_limit(self, pool: str, dimension: str) -> int | None:
        return self.slurm_policy.resource_limits.get(pool, {}).get(dimension)

    def resource_limits(self, pool: str) -> dict[str, int]:
        """Copy of the client's pool resource limits (empty means inherit)."""
        return dict(self.slurm_policy.resource_limits.get(pool, {}))

    def require_admin(self) -> None:
        if not self.allow_all:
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
        )
