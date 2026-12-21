# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Constant-time bearer-token authentication and per-client ACLs."""

from __future__ import annotations

import hashlib
import hmac
import re
import secrets
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING, Mapping

from .config import CONFIG_VERSION_V2, ClientConfig, ConfigError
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

if TYPE_CHECKING:
    from .presets import PresetGrant

TOKEN_PREFIX = "sha256:"
_CANONICAL_TOKEN_HASH_RE = re.compile(r"^sha256:[0-9a-f]{64}$")


def _default_client_slurm_policy() -> "ClientSlurmPolicy":
    from .slurm_policy import empty_client_slurm_policy

    return empty_client_slurm_policy()


def is_v2_client_config(client: ClientConfig) -> bool:
    """Whether ``client`` is a config v2 client (all supported configs are)."""
    return getattr(client, "config_version", CONFIG_VERSION_V2) == CONFIG_VERSION_V2


def hash_token(token: str) -> str:
    try:
        encoded = token.encode("utf-8")
    except UnicodeEncodeError:
        # HTTP header decoding with surrogateescape can yield lone surrogates.
        raise AuthError("invalid token") from None
    return TOKEN_PREFIX + hashlib.sha256(encoded).hexdigest()


def new_token(nbytes: int = 32) -> str:
    return secrets.token_urlsafe(nbytes)


@dataclass(frozen=True)
class Client:
    client_id: str
    allow_all: bool
    targets: frozenset[str]
    label: str | None = None
    # Frozen per-client Slurm grants/limits (see ``ClientConfig.slurm_policy``).
    # It is carried on the authenticated principal so admission and capability
    # code receive exactly the grants that were active at authentication time.
    # Missing/empty maps deny all named queues, discovery and tests.
    slurm_policy: "ClientSlurmPolicy" = field(
        default_factory=_default_client_slurm_policy
    )
    # Config schema version; only config v2 is supported.
    config_version: int = CONFIG_VERSION_V2
    # Explicit gateway administrator identity.  Authorizes the administrator
    # routes and grants target-level access to every configured target; the
    # loader also synthesizes full queue/environment/private-job grants into
    # this principal's policy without changing ``allow_all``.  Enrollment
    # never sets this flag, and wildcard target access never implies it.
    admin: bool = False
    # Frozen per-client preset grants keyed by preset alias.  Missing/empty
    # grants deny every preset; this mirrors ``ClientConfig.preset_grants``.
    preset_grants: Mapping[str, "PresetGrant"] = field(
        default_factory=lambda: MappingProxyType({})
    )

    def __post_init__(self) -> None:
        if type(self.config_version) is not int or self.config_version != CONFIG_VERSION_V2:
            raise ConfigError("Client config_version must be 2")
        if not isinstance(self.preset_grants, Mapping):
            raise ConfigError("Client preset_grants must be a mapping")
        object.__setattr__(
            self, "preset_grants", MappingProxyType(dict(self.preset_grants))
        )

    @property
    def is_admin(self) -> bool:
        return bool(self.admin)

    def _target_access(self, target: str):
        return self.slurm_policy.access.get(target)

    def job_limit(self, target: str) -> int:
        """Effective private-job limit from the v2 access tree (0 if ungranted)."""
        return _effective_target_max_jobs(self.slurm_policy, target)

    def effective_target_max_jobs(self, target: str) -> int:
        """Effective target max-jobs from the v2 access tree."""
        return _effective_target_max_jobs(self.slurm_policy, target)

    # -- additive Slurm grant accessors ----------------------------------
    def allowed_queues(self, target: str) -> frozenset[str]:
        """Visible queue aliases for ``target`` (never hidden names)."""
        access = self._target_access(target)
        return frozenset(access.queues if access is not None else ())

    def visible_queues(self, target: str) -> frozenset[str]:
        """Alias of :meth:`allowed_queues` with a v2-safe name."""
        return self.allowed_queues(target)

    def may_use_queue(self, target: str, queue: str) -> bool:
        access = self._target_access(target)
        return bool(access is not None and queue in access.queues)

    def queue_limit(self, target: str, queue: str) -> int:
        """Effective queue max-jobs ``min(queue, target)`` (0 when ungranted)."""
        return _effective_queue_max_jobs(self.slurm_policy, target, queue)

    def environments(self, target: str, queue: str) -> frozenset[str]:
        """Environment names granted on ``queue`` (empty when hidden)."""
        return _queue_environments_granted(self.slurm_policy, target, queue)

    def may_use_queue_environment(
        self, target: str, queue: str, environment: str
    ) -> bool:
        return _environment_granted(
            self.slurm_policy, target, queue, environment
        )

    def environment_limit(self, target: str, environment: str) -> int | None:
        """Target-wide environment cap (``None`` when unlimited)."""
        return _environment_limit(self.slurm_policy, target, environment)

    def environment_limits(self, target: str) -> dict[str, int]:
        access = self._target_access(target)
        if access is None:
            return {}
        return dict(access.environment_limits)

    def queue_test(self, target: str, queue: str) -> bool:
        """Whether the bounded scheduler-test grant exists on ``queue``."""
        entry = _queue_access(self.slurm_policy, target, queue)
        return bool(entry is not None and entry.test)

    def queue_associations(self, target: str, queue: str) -> bool:
        """Whether own-account association inspection is granted on ``queue``."""
        entry = _queue_access(self.slurm_policy, target, queue)
        return bool(entry is not None and entry.associations)

    def may_shared_use(self, target: str, queue: str) -> bool:
        """Whether attaching to the fixed shared job on ``queue`` is granted."""
        return _shared_use_granted(self.slurm_policy, target, queue)

    def may_shared_create(self, target: str) -> bool:
        """Raw explicit shared-creation grant; queue/profile rules still apply."""
        access = self._target_access(target)
        return bool(access is not None and access.shared_create)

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

    def require_admin(self) -> None:
        if not self.is_admin:
            raise ForbiddenTarget("*")

    def may_access(self, target: str) -> bool:
        return self.allow_all or self.is_admin or target in self.targets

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
        for client_id, client in new_clients.items():
            configured = client.token_sha256
            if not (
                isinstance(configured, str)
                and _CANONICAL_TOKEN_HASH_RE.fullmatch(configured)
            ):
                raise ConfigError(
                    f"client {client_id!r} has an invalid configured token hash"
                )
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
            configured = client.token_sha256
            if not (
                isinstance(configured, str)
                and _CANONICAL_TOKEN_HASH_RE.fullmatch(configured)
            ):
                # Directly built Authenticators can bypass loader validation.
                # Reject non-canonical (e.g. non-ASCII) hashes fail-closed:
                # hmac.compare_digest raises TypeError on non-ASCII str.
                raise AuthError("invalid configured token hash")
            if hmac.compare_digest(candidate, configured):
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
        token = parts[1].strip()
        try:
            token.encode("utf-8")
        except UnicodeEncodeError:
            raise AuthError("invalid token") from None
        client = self._lookup(token)
        if client is None:
            raise AuthError("invalid token")
        return Client(
            client_id=client.client_id,
            allow_all=client.allow_all,
            targets=frozenset(client.targets),
            label=client.label,
            slurm_policy=client.slurm_policy,
            config_version=CONFIG_VERSION_V2,
            admin=bool(getattr(client, "admin", False)),
            preset_grants=client.preset_grants,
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
            slurm_policy=client.slurm_policy,
            config_version=CONFIG_VERSION_V2,
            admin=bool(getattr(client, "admin", False)),
            preset_grants=client.preset_grants,
        )
