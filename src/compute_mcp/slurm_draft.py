# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Offline Slurm target drafts, bounded TEST_ONLY validation and installer artifacts.

This module is the policy-side service behind ``POST /v1/targets/{source}/drafts``
and ``POST /v1/targets/{target}/sbatch-test``.  It never imports the gateway and
never talks to SSH or a scheduler directly: inspection results come from an
injected :class:`~compute_mcp.slurm_inspect.SlurmInspectionService` and scheduler
validation goes through a dedicated ``test_only``/``test_plan`` transport path.

Design boundaries:

* Drafts are immutable revisions stored durably under the gateway state root,
  protected with restrictive permissions, bounded per principal/source and per
  principal total, and addressed by opaque ids.  Revisions share one attempt
  budget; expired, revoked, cross-client or stale references cannot be exported
  or tested.
* Draft generation only reads discovery inventory.  It never reserves, submits,
  allocates, tests or writes live configuration.  Candidate TOML is rendered by
  a deterministic serializer from a sanitized template, never by exposing the
  operator's entire configuration; trust-root fingerprints and local key paths
  are redacted from agent-facing artifacts and the draft is marked incomplete.
* Scheduler validation always resolves through
  :func:`compute_mcp.slurm_policy.resolve_effective_plan` in ``mode="test"``,
  renders the test-only variant, rechecks discovery/test grants and the exact
  approved association, enforces attempt/min-interval/rate limits before the
  RPC, and maps the result to :class:`SchedulerTestResult`.  The literal flags
  ``submitted``, ``resources_allocated`` and ``authorization_guaranteed`` are
  always ``False`` and no job id is ever returned.  There is no fallback to a
  live submission.
* Installer artifacts are preview-only by default.  Application is an explicit
  operator action with locking, revision/digest checks, backups, include-graph
  validation, rollback and idempotent rerun; ACL patches and gateway reloads
  are never applied automatically.
* Drafts, bounded test-only validation and installer artifacts require a
  config v2 snapshot (``config-version = 2``); legacy versionless configurations
  do not carry Slurm policy drafts or queue-local test grants.
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import copy
import difflib
import hashlib
import inspect as inspectlib
import json
import math
import os
import re
import secrets
import shutil
import stat
import sys
import tempfile
import time
import tomllib
import uuid
from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, replace
from functools import lru_cache
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Literal

from .config import (
    CONFIG_VERSION_V2,
    DEFAULT_ACCOUNTING_LOOKBACK_SECONDS,
    ConfigError,
    GatewayConfig,
    TargetConfig,
    effective_tasks_per_node,
    format_duration_minutes,
    load_config,
    parse_duration_minutes_exact,
    parse_memory_mib_exact,
    strict_int,
    validate_literal_name,
    validate_target_name,
)
from . import placement as placement_module
from .jobs import (
    REMOTE_COSTS,
    JobStore,
    RateLimiter,
    _fsync_dir,
    _read_json,
    _write_all,
)
from .slurm_policy import (
    SITE_DEFAULT_SENTINEL,
    Association,
    ClientSlurmPolicy,
    EffectivePlan,
    PlanInput,
    PlanInvalid,
    PolicyDenied,
    PolicyError,
    PolicyRevision,
    PolicySnapshot,
    QueueProfile,
    RENDERER_REVISION,
    ResourcePoolPolicy,
    StalePolicy,
    StubQueue,
    TargetSlurmPolicy,
    TestPolicy,
    association_matches_test_policy,
    environment_granted,
    queue_access,
    queue_environments_granted,
    queue_visible,
    resolve_effective_plan,
    resolve_partition_selector,
)

if TYPE_CHECKING:  # pragma: no cover - typing only
    from .slurm_inspect import SlurmInspectionService

__all__ = [
    "DRAFT_LIFETIME_MINUTES",
    "DraftArtifacts",
    "DraftRevision",
    "InstallerApplyResult",
    "InstallerError",
    "InstallerPreview",
    "SchedulerTestResult",
    "SlurmDraftService",
    "create_draft",
    "get_draft",
    "installer_apply",
    "installer_preview",
    "render_installer_artifacts",
    "test_draft",
    "test_queue",
    "validate_sbatch_test_request",
]

# Frozen operational defaults for draft lifetime and TEST_ONLY limits.
DRAFT_LIFETIME_MINUTES = 30
DEFAULT_TEST_ATTEMPT_BUDGET = 5
DEFAULT_TEST_MIN_INTERVAL_SECONDS = 15
MAX_DRAFT_REVISIONS = 8
MAX_LIVE_DRAFTS_PER_PRINCIPAL_SOURCE = 8
MAX_LIVE_DRAFTS_PER_PRINCIPAL = 16
DEFAULT_RESPONSE_MAX_BYTES = 1048576
DRAFT_PRUNE_GRACE_SECONDS = 3600.0

_RATE_RETRY_MAX = 60
_SOURCE_REVISION_PREFIX = "sha256:"
_DRAFT_ID_RE = re.compile(r"^draft-[A-Za-z0-9_-]{16,96}$")


class _CandidateSyntaxInvalid(PlanInvalid):
    """Internal candidate TOML/load failure distinct from semantic plan errors."""


_SAFE_TOKEN_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:@+-]{0,127}$")
_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")
_RESERVED_STAGE_OPTIONS = frozenset({"partition", "account", "qos", "time"})
_PROHIBITED_STAGE_OPTIONS = frozenset(
    {
        "wrap",
        "export",
        "get-user-env",
        "array",
        "dependency",
        "reservation",
        "license",
        "licenses",
        "plugin",
        "plugins",
        "hetjob",
        "test-only",
        "parsable",
        "quiet",
    }
)
_MAPPING_OPTIONS = {
    "nodes": frozenset({"nodes"}),
    "gpus-per-node": frozenset({"gres", "gpus-per-node"}),
    "cpus-per-node": frozenset({"cpus-per-task"}),
    "memory-per-node": frozenset({"mem"}),
    "exclusive": frozenset({"exclusive"}),
}
_REDACTED_PLACEHOLDERS = {
    "client_key": "REDACTED_CLIENT_KEY",
    "client_public_key": "REDACTED_CLIENT_PUBLIC_KEY",
    "agent_path": "REDACTED_AGENT_PATH",
    "client_key_sha256": "SHA256:REDACTED",
    "known_hosts": "REDACTED_KNOWN_HOSTS",
    "host_key_sha256": "SHA256:REDACTED",
    "route_host_key_sha256": "SHA256:REDACTED",
}
_GPU_REPRESENTATION_REJECTION_HINTS = (
    "gres",
    "gpu",
    "unsupported_gres",
    "invalid_gres",
    "invalid_gpus",
    "gpus_per_node",
    "gpus-per-node",
)
_MAX_DIAGNOSTIC_LINES = 8
_MAX_DIFF_BYTES = 65536
_DEFAULT_INCLUDE_DIR = "systems"
_FRAGMENT_ALLOWED_TOP_LEVEL = frozenset({"targets", "resource_pools"})
# Scheduler estimates are POSIX epoch seconds in the signed 32-bit time_t
# range (0 = 1970-01-01T00:00:00Z, max = 2038-01-19T03:14:07Z).  Larger values
# are rejected rather than clamped so malformed helper output fails closed.
_MAX_ESTIMATED_START_EPOCH = 2**31 - 1
# Closed estimate-status vocabulary.  Helper records emit parsed/absent/
# unparseable; ``unknown`` marks legacy results missing the field or a
# malformed/unrecognized token, never a silently guessed ``parsed``.
EstimateStatus = Literal["parsed", "absent", "unparseable", "unknown"]
_ESTIMATE_STATUS_VALUES = ("parsed", "absent", "unparseable", "unknown")


# ---------------------------------------------------------------------------
# Public result types
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DraftArtifacts:
    """Reviewable, deterministic draft artifacts (redacted by default)."""

    toml_fragment: str
    acl_patch: str
    report: str
    digest: str
    redaction_markers: tuple[str, ...] = ()
    unresolved: tuple[str, ...] = ()
    installer: str | None = None
    queue_profile_fragment: str | None = None
    toml_filename: str | None = None
    installer_filename: str | None = None
    trust_status: str | None = None

    @property
    def redacted(self) -> bool:
        return bool(self.redaction_markers)

    def to_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "toml_fragment": self.toml_fragment,
            "acl_patch": self.acl_patch,
            "report": self.report,
            "digest": self.digest,
            "redaction_markers": list(self.redaction_markers),
            "unresolved": list(self.unresolved),
            "installer": self.installer,
            "queue_profile_fragment": self.queue_profile_fragment,
            "toml_filename": self.toml_filename,
            "installer_filename": self.installer_filename,
        }
        if self.trust_status is not None:
            payload["trust_status"] = self.trust_status
        return payload

    @classmethod
    def from_dict(cls, raw: Mapping[str, object]) -> "DraftArtifacts":
        if not isinstance(raw, Mapping):
            raise ValueError("draft artifacts must be a mapping")
        return cls(
            toml_fragment=str(raw.get("toml_fragment", "")),
            acl_patch=str(raw.get("acl_patch", "")),
            report=str(raw.get("report", "")),
            digest=str(raw.get("digest", "")),
            redaction_markers=tuple(
                str(x) for x in (raw.get("redaction_markers") or ())
            ),
            unresolved=tuple(str(x) for x in (raw.get("unresolved") or ())),
            installer=(
                None if raw.get("installer") is None else str(raw.get("installer"))
            ),
            queue_profile_fragment=(
                None
                if raw.get("queue_profile_fragment") is None
                else str(raw.get("queue_profile_fragment"))
            ),
            toml_filename=(
                None
                if raw.get("toml_filename") is None
                else str(raw.get("toml_filename"))
            ),
            installer_filename=(
                None
                if raw.get("installer_filename") is None
                else str(raw.get("installer_filename"))
            ),
            trust_status=(
                None
                if raw.get("trust_status") is None
                else str(raw.get("trust_status"))
            ),
        )


@dataclass(frozen=True)
class DraftRevision:
    """One immutable draft revision."""

    draft_id: str
    revision: int
    expires_at: float
    source_target: str
    partition: str
    name: str
    observed_at: str | None
    source_revision: str
    policy_revision: PolicyRevision
    digest: str
    artifacts: DraftArtifacts
    status: Literal["complete", "incomplete", "expired", "revoked"]
    tested_shapes: tuple[str, ...] = ()
    unresolved: tuple[str, ...] = ()
    nodes: int | None = None
    resources: Mapping[str, object] | None = None

    def to_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "draft_id": self.draft_id,
            "revision": self.revision,
            "expires_at": self.expires_at,
            "source_target": self.source_target,
            "partition": self.partition,
            "name": self.name,
            "observed_at": self.observed_at,
            "source_revision": self.source_revision,
            "policy_revision": self.policy_revision,
            "digest": self.digest,
            "artifacts": self.artifacts.to_dict(),
            "status": self.status,
            "tested_shapes": list(self.tested_shapes),
            "unresolved": list(self.unresolved),
        }
        if self.nodes is not None:
            payload["nodes"] = self.nodes
        if self.resources is not None:
            payload["resources"] = dict(self.resources)
        return payload


def _normalize_estimated_start(value: object) -> int | None:
    """Return a validated scheduler epoch or ``None`` (fail closed).

    Accepted values are integers from 0 through
    ``_MAX_ESTIMATED_START_EPOCH``; booleans, negatives, non-integers and
    overflowing values are rejected without clamping.
    """
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or value < 0
        or value > _MAX_ESTIMATED_START_EPOCH
    ):
        return None
    return value


@dataclass(frozen=True)
class SchedulerTestResult:
    """Result of a bounded ``sbatch --test-only`` validation."""

    status: Literal["passed", "rejected", "inconclusive", "unsupported"]
    policy_valid: bool
    tested_at: str
    plan_digest: str
    diagnostics: tuple[Mapping[str, str], ...] = ()
    estimated_start: int | None = None
    estimate_status: EstimateStatus = "unknown"
    submitted: Literal[False] = False
    resources_allocated: Literal[False] = False
    authorization_guaranteed: Literal[False] = False
    nodes: int | None = None
    resources: Mapping[str, object] | None = None

    def __post_init__(self) -> None:
        if self.status not in (
            "passed",
            "rejected",
            "inconclusive",
            "unsupported",
        ):
            raise ValueError("invalid scheduler test status")
        for name in (
            "submitted",
            "resources_allocated",
            "authorization_guaranteed",
        ):
            if getattr(self, name) is not False:
                raise ValueError(f"{name} must always be False")
        if self.estimated_start is not None and (
            _normalize_estimated_start(self.estimated_start) is None
        ):
            raise ValueError(
                "estimated_start must be a non-negative 32-bit epoch integer or None"
            )
        if self.estimate_status not in _ESTIMATE_STATUS_VALUES:
            raise ValueError("invalid estimate_status")
        if self.estimate_status == "parsed" and self.estimated_start is None:
            raise ValueError("parsed estimate_status requires estimated_start")
        if self.estimate_status in ("absent", "unparseable") and (
            self.estimated_start is not None
        ):
            raise ValueError(
                f"{self.estimate_status} estimate_status requires estimated_start=None"
            )

    def to_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "status": self.status,
            "policy_valid": bool(self.policy_valid),
            "submitted": False,
            "resources_allocated": False,
            "authorization_guaranteed": False,
            "tested_at": self.tested_at,
            "estimated_start": self.estimated_start,
            "estimate_status": self.estimate_status,
            "plan_digest": self.plan_digest,
            "diagnostics": [dict(entry) for entry in self.diagnostics],
        }
        if self.nodes is not None:
            payload["nodes"] = self.nodes
        if self.resources is not None:
            payload["resources"] = dict(self.resources)
        return payload


class InstallerError(Exception):
    """Stable installer error (no secrets or raw file contents in message)."""

    def __init__(self, code: str, safe_message: str) -> None:
        self.code = code
        self.safe_message = safe_message
        super().__init__(safe_message)

    @property
    def message(self) -> str:
        return self.safe_message

    def to_dict(self) -> dict[str, object]:
        return {"code": self.code, "message": self.safe_message}


@dataclass(frozen=True)
class InstallerPreview:
    """Result of a read-only installer preview."""

    target_name: str
    include_entry: str
    destination_path: str
    fragment_digest: str
    config_revision_before: str
    config_revision_after: str | None
    status: str
    changed_files: tuple[str, ...]
    diff: str
    destination_exists: bool
    include_present: bool
    validated: bool
    redacted: bool
    notes: tuple[str, ...] = ()
    trust_status: str | None = None

    def to_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "target_name": self.target_name,
            "include_entry": self.include_entry,
            "destination_path": self.destination_path,
            "fragment_digest": self.fragment_digest,
            "config_revision_before": self.config_revision_before,
            "config_revision_after": self.config_revision_after,
            "status": self.status,
            "changed_files": list(self.changed_files),
            "diff": self.diff,
            "destination_exists": self.destination_exists,
            "include_present": self.include_present,
            "validated": self.validated,
            "redacted": self.redacted,
            "notes": list(self.notes),
        }
        if self.trust_status is not None:
            payload["trust_status"] = self.trust_status
        return payload


@dataclass(frozen=True)
class InstallerApplyResult:
    """Result of an explicit operator apply."""

    status: str
    target_name: str
    include_entry: str
    destination_path: str
    fragment_digest: str
    config_revision_before: str
    config_revision_after: str
    changed_files: tuple[str, ...]
    diff: str
    recovery_notes: tuple[str, ...] = ()
    trust_status: str | None = None

    def to_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "status": self.status,
            "target_name": self.target_name,
            "include_entry": self.include_entry,
            "destination_path": self.destination_path,
            "fragment_digest": self.fragment_digest,
            "config_revision_before": self.config_revision_before,
            "config_revision_after": self.config_revision_after,
            "changed_files": list(self.changed_files),
            "diff": self.diff,
            "recovery_notes": list(self.recovery_notes),
        }
        if self.trust_status is not None:
            payload["trust_status"] = self.trust_status
        return payload


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------


def _invalid(message: str) -> PolicyError:
    return PolicyError("invalid_request", message)


def _draft_not_found() -> PolicyError:
    return PolicyError("not_found", "draft not found")


def _denied(message: str = "operation denied") -> PolicyDenied:
    return PolicyDenied(message)


def _iso(timestamp: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(float(timestamp)))


def _coerce_now(now: object) -> float:
    if now is None:
        return time.time()
    if isinstance(now, bool) or not isinstance(now, (int, float)):
        raise _invalid("now must be a finite epoch timestamp")
    try:
        value = float(now)
    except OverflowError as exc:
        raise _invalid("now must be a finite epoch timestamp") from exc
    if not math.isfinite(value):
        raise _invalid("now must be a finite epoch timestamp")
    try:
        time.gmtime(value)
    except (OverflowError, OSError, ValueError) as exc:
        raise _invalid("now is outside the supported timestamp range") from exc
    return value


def _canonical_json(value: Any) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
        default=str,
    ).encode("utf-8")


def _digest_value(value: Any) -> str:
    return _SOURCE_REVISION_PREFIX + hashlib.sha256(
        _canonical_json(value)
    ).hexdigest()


def _sha256_text(text: str) -> str:
    return _SOURCE_REVISION_PREFIX + hashlib.sha256(
        text.encode("utf-8")
    ).hexdigest()


def _safe_token(value: object, default: str = "invalid") -> str:
    if not isinstance(value, str):
        return default
    cleaned = _CONTROL_RE.sub("", value).strip()
    if not cleaned or len(cleaned) > 128 or not _SAFE_TOKEN_RE.match(cleaned):
        return default
    return cleaned


def _safe_int(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _json_attr(obj: object, name: str, default: object = None) -> object:
    if isinstance(obj, Mapping):
        return obj.get(name, default)
    return getattr(obj, name, default)


def _client_policy_for(
    snapshot: PolicySnapshot, principal: str
) -> ClientSlurmPolicy:
    policy = snapshot.clients.get(principal)
    if policy is not None:
        return policy
    return ClientSlurmPolicy()


def _target_policy_for(
    snapshot: PolicySnapshot, target: str
) -> TargetSlurmPolicy:
    policy = snapshot.targets.get(target)
    if policy is not None:
        return policy
    return TargetSlurmPolicy()


def _is_v2_snapshot(snapshot: PolicySnapshot) -> bool:
    return getattr(snapshot, "config_version", 1) == 2


def _v2_visible_queues(
    snapshot: PolicySnapshot, principal: str, target: str
) -> tuple[str, ...]:
    target_policy = _target_policy_for(snapshot, target)
    return tuple(
        name
        for name in target_policy.queues
        if queue_visible(snapshot, principal, target, name)
    )


def _v2_source_queue_for(
    snapshot: PolicySnapshot,
    principal: str,
    target: str,
    selector: str,
) -> tuple[str, QueueProfile | StubQueue]:
    target_policy = _target_policy_for(snapshot, target)
    if not target_policy.queues:
        raise PolicyError("not_found", "partition not found")
    visible = _v2_visible_queues(snapshot, principal, target)
    if not visible:
        raise PolicyError("not_found", "partition not found")
    alias = resolve_partition_selector(
        target_policy, selector, permitted_queues=frozenset(visible)
    )
    profile = target_policy.queues.get(alias)
    if profile is None:
        raise PolicyError("not_found", "partition not found")
    return alias, profile


def _validate_environment_selector(value: object) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or "*" in value:
        raise _invalid("invalid environment name")
    try:
        return validate_target_name(value)
    except ConfigError as exc:
        raise _invalid("invalid environment name") from exc


def _v2_source_test_policy(
    snapshot: PolicySnapshot,
    principal: str,
    target: str,
    source_queue: str,
) -> tuple[TestPolicy | None, str]:
    """Return (test_policy, denial_code) for a canonical source queue."""
    target_policy = _target_policy_for(snapshot, target)
    client_policy = _client_policy_for(snapshot, principal)
    profile = target_policy.queues.get(source_queue)
    if profile is None:
        return None, "not_found"
    if not queue_visible(snapshot, principal, target, source_queue):
        return None, "not_found"
    test_policy = profile.test
    if test_policy is None:
        return None, "test_disabled"
    entry = queue_access(client_policy, target, source_queue)
    if entry is None or not entry.test:
        return None, "test_denied"
    return test_policy, ""


def _require_v2_queue_discovery(
    snapshot: PolicySnapshot,
    principal: str,
    target: str,
    source_queue: str,
) -> None:
    target_policy = _target_policy_for(snapshot, target)
    if (
        source_queue not in target_policy.queues
        or not queue_visible(snapshot, principal, target, source_queue)
    ):
        raise PolicyError("not_found", "partition not found")
    inspect_policy = target_policy.inspect
    if inspect_policy is None or not inspect_policy.fields:
        raise _denied("discovery is not permitted")


def _require_draft_source_access(
    snapshot: PolicySnapshot,
    principal: str,
    source_target: str,
    render: Mapping[str, object],
) -> None:
    _require_source_access(snapshot, principal, source_target)
    if not _is_v2_snapshot(snapshot):
        raise _denied("drafts require config-version = 2")
    if int(render.get("config_version", 0) or 0) != 2:
        raise _denied("draft revisions require config-version = 2")
    source_queue = render.get("source_queue")
    if not isinstance(source_queue, str):
        raise PolicyError("not_found", "partition not found")
    _require_v2_queue_discovery(snapshot, principal, source_target, source_queue)


def _preset_alias_names(snapshot: PolicySnapshot) -> set[str]:
    """Alias selectors known to the frozen snapshot/config (never physical)."""
    names: set[str] = set()
    preset_policy = getattr(snapshot, "presets", None)
    definitions = getattr(preset_policy, "definitions", None)
    if isinstance(definitions, Mapping):
        names.update(str(alias) for alias in definitions)
    config = getattr(snapshot, "config", None)
    config_defs = getattr(config, "preset_definitions", None)
    if isinstance(config_defs, Mapping):
        names.update(str(alias) for alias in config_defs)
    raw = getattr(config, "raw", None)
    if isinstance(raw, Mapping):
        raw_presets = raw.get("presets")
        if isinstance(raw_presets, Mapping):
            names.update(str(alias) for alias in raw_presets)
    return names


def _raw_preset_target(raw_presets: Mapping, alias: str) -> object:
    """Resolve the root target of a raw preset definition through ``inherits``."""
    seen: set[str] = set()
    current = alias
    while current not in seen and len(seen) < 16:
        seen.add(current)
        raw_def = raw_presets.get(current)
        if not isinstance(raw_def, Mapping):
            return None
        target = raw_def.get("target")
        if isinstance(target, str) and target:
            return target
        inherits = raw_def.get("inherits")
        if not isinstance(inherits, str) or not inherits:
            return None
        current = inherits
    return None


def _client_preset_alias_authorized(
    snapshot: PolicySnapshot, principal: str, alias: str
) -> bool:
    """Whether a grant + physical anchor authorize using this alias.

    Authorized aliases receive the standard surface denial; unknown or
    ungranted aliases stay non-enumerating ``not_found``.  The frozen
    policy resolver is authoritative when the snapshot carries alias
    definitions; the config/raw fallback keeps defensive behavior for
    snapshots built before preset resolution.
    """
    preset_policy = getattr(snapshot, "presets", None)
    definitions = getattr(preset_policy, "definitions", None)
    if isinstance(definitions, Mapping) and alias in definitions:
        from .slurm_policy import resolve_selector

        try:
            resolve_selector(
                snapshot,
                principal,
                alias,
                kind="draft",
                mode="inspect",
                operation="inspect",
            )
        except PolicyDenied:
            return True
        except PolicyError:
            return False
        return False
    config = getattr(snapshot, "config", None)
    resolved_target: object = None
    config_defs = getattr(config, "preset_definitions", None)
    has_config_definition = (
        isinstance(config_defs, Mapping) and alias in config_defs
    )
    if has_config_definition:
        definition = config_defs[alias]
        direct_target = getattr(definition, "target", None)
        if direct_target is None and isinstance(definition, Mapping):
            direct_target = definition.get("target")
        if isinstance(direct_target, str) and direct_target:
            resolved_target = direct_target
        else:
            from .presets import resolve_preset_definitions

            try:
                resolved_defs = resolve_preset_definitions(config_defs)
            except Exception:  # noqa: BLE001 - fail closed on broken definitions
                return False
            resolved = (
                resolved_defs.get(alias)
                if isinstance(resolved_defs, Mapping)
                else None
            )
            resolved_target = getattr(resolved, "target", None)
    raw = getattr(config, "raw", None)
    if (
        not has_config_definition
        and not isinstance(resolved_target, str)
        and isinstance(raw, Mapping)
    ):
        raw_presets = raw.get("presets")
        if isinstance(raw_presets, Mapping):
            resolved_target = _raw_preset_target(raw_presets, alias)
    if not isinstance(resolved_target, str) or not resolved_target:
        return False
    max_jobs: object = None
    get_grant = getattr(preset_policy, "get_grant", None)
    if callable(get_grant):
        try:
            grant = get_grant(principal, alias)
        except Exception:  # noqa: BLE001 - fail closed as no grant
            grant = None
        if grant is not None:
            max_jobs = getattr(grant, "max_jobs", 0)
    if max_jobs is None:
        clients = getattr(config, "clients", None)
        client = clients.get(principal) if isinstance(clients, Mapping) else None
        grants = getattr(client, "preset_grants", None)
        if isinstance(grants, Mapping) and alias in grants:
            max_jobs = getattr(grants[alias], "max_jobs", 0)
    if max_jobs is None and isinstance(raw, Mapping):
        raw_clients = raw.get("clients")
        raw_client = (
            raw_clients.get(principal)
            if isinstance(raw_clients, Mapping)
            else None
        )
        if isinstance(raw_client, Mapping):
            raw_grants = raw_client.get("presets")
            raw_grant = (
                raw_grants.get(alias)
                if isinstance(raw_grants, Mapping)
                else None
            )
            if isinstance(raw_grant, Mapping):
                max_jobs = raw_grant.get("max-jobs")
    if (
        isinstance(max_jobs, bool)
        or not isinstance(max_jobs, int)
        or max_jobs <= 0
    ):
        return False
    client_policy = snapshot.clients.get(principal)
    access_map = (
        getattr(client_policy, "access", None)
        if client_policy is not None
        else None
    )
    entry = (
        access_map.get(resolved_target)
        if isinstance(access_map, Mapping)
        else None
    )
    if entry is None:
        return False
    ceiling = getattr(entry, "max_jobs", None)
    if ceiling is None:
        ceiling = 1
    if (
        isinstance(ceiling, bool)
        or not isinstance(ceiling, int)
        or ceiling <= 0
    ):
        return False
    return max_jobs <= ceiling


def _reject_preset_alias_selector(
    snapshot: PolicySnapshot, principal: str, target: str
) -> None:
    """Draft surfaces require physical permissions; alias selectors are denied.

    Authorized aliases receive the standard surface denial; unknown or
    ungranted aliases stay non-enumerating ``not_found``.  Alias grants never
    derive draft, testing or inspection rights.
    """
    config = getattr(snapshot, "config", None)
    targets = getattr(config, "targets", None)
    if isinstance(targets, Mapping) and target in targets:
        return
    if target not in _preset_alias_names(snapshot):
        return
    if _client_preset_alias_authorized(snapshot, principal, target):
        raise _denied("preset aliases are not permitted for drafts")
    raise PolicyError("not_found", "target not found")


def _require_source_access(
    snapshot: PolicySnapshot, principal: str, target: str
) -> TargetConfig:
    if not isinstance(snapshot, PolicySnapshot):
        raise _invalid("snapshot must be a PolicySnapshot")
    _reject_preset_alias_selector(snapshot, principal, target)
    target_config = snapshot.config.targets.get(target)
    if target_config is None:
        raise PolicyError("not_found", "target not found")
    client_config = snapshot.config.clients.get(principal)
    if client_config is None or not client_config.may_access(target):
        raise _denied("target access denied")
    return target_config


def _validate_partition_name(partition: object) -> str:
    if not isinstance(partition, str):
        raise _invalid("partition must be a string")
    try:
        return validate_literal_name(partition, what="partition name")
    except ConfigError as exc:
        raise _invalid("invalid partition name") from exc


def _validate_destination_name(name: object) -> str:
    if not isinstance(name, str):
        raise _invalid("name must be a string")
    try:
        return validate_target_name(name)
    except ConfigError as exc:
        raise _invalid("invalid target name") from exc


def _normalize_overrides(
    overrides: object, *, allow_placement: bool = False
) -> dict[str, object]:
    if overrides is None:
        return {}
    if not isinstance(overrides, Mapping):
        raise _invalid("overrides must be an object")
    normalized: dict[str, object] = {}
    allowed = {
        "nodes",
        "gpus-per-node",
        "cpus-per-node",
        "mem-per-node",
        "mode",
    }
    if allow_placement:
        allowed.update(placement_module.PLACEMENT_OVERRIDE_KEYS)
    for key in sorted(overrides, key=str):
        if not isinstance(key, str) or key not in allowed:
            raise _invalid("unsupported override field")
        value = overrides[key]
        if key in placement_module.PLACEMENT_OVERRIDE_KEYS:
            if not isinstance(value, str):
                raise _invalid(f"override {key!r} must be a string")
            try:
                if key == "constraint":
                    placement_module.validate_constraint_expression(
                        value, None, field="override constraint"
                    )
                else:
                    placement_module.canonical_hostlist(
                        value, field=f"override {key}"
                    )
            except placement_module.PlacementError as exc:
                raise _invalid(
                    f"override {key!r} is not a valid placement filter"
                ) from exc
            normalized[key] = value
        elif key in ("nodes", "gpus-per-node", "cpus-per-node"):
            if isinstance(value, bool) or not isinstance(value, int):
                raise _invalid(f"override {key!r} must be an integer")
            if key == "gpus-per-node":
                # Zero is structurally valid for CPU-only hardware/presets;
                # the planner/gateway decides whether the plan is CPU-only.
                if value < 0:
                    raise _invalid(
                        "override 'gpus-per-node' must be a non-negative integer"
                    )
            elif value <= 0:
                raise _invalid(f"override {key!r} must be a positive integer")
            normalized[key] = value
        elif key == "mem-per-node":
            if isinstance(value, bool) or not isinstance(value, (int, str)):
                raise _invalid(
                    "override 'mem-per-node' must be a memory quantity"
                )
            try:
                normalized[key] = parse_memory_mib_exact(
                    value, where="override mem-per-node"
                )
            except ConfigError as exc:
                raise PlanInvalid(
                    "override 'mem-per-node' is not a valid whole-MiB quantity"
                ) from exc
        else:
            if not isinstance(value, str) or value not in (
                "gpu-proportional",
                "cpu-proportional",
                "full",
                "exclusive",
            ):
                raise _invalid("override 'mode' is not a valid allocation mode")
            normalized[key] = value
    return normalized


def _parse_walltime(walltime: object) -> tuple[str | None, int | None]:
    if walltime is None:
        return None, None
    if not isinstance(walltime, str):
        raise _invalid("walltime must be a duration string or omitted")
    try:
        minutes = parse_duration_minutes_exact(walltime, where="walltime")
    except ConfigError as exc:
        raise _invalid("invalid walltime") from exc
    if minutes <= 0:
        raise PlanInvalid("walltime must be positive")
    return format_duration_minutes(minutes), minutes


def _normalize_association_input(raw: object) -> Association | None:
    if raw is None:
        return None
    if not isinstance(raw, Mapping):
        raise _invalid("association must be an object")
    allowed = {"account", "qos", "use-site-account", "use-site-qos"}
    unknown = sorted(str(k) for k in set(raw) - allowed)
    if unknown:
        raise _invalid("association has unsupported fields")

    def side(value_key: str, site_key: str) -> tuple[str | None, bool]:
        has_value = value_key in raw and raw[value_key] is not None
        has_site = site_key in raw
        if has_value and has_site:
            raise _invalid(
                f"association sets both {value_key!r} and {site_key!r}"
            )
        if has_site:
            if raw[site_key] is not True:
                raise _invalid(f"association {site_key!r} must be true")
            return None, True
        if not has_value:
            raise _invalid(
                f"association requires {value_key!r} or {site_key} = true"
            )
        value = raw[value_key]
        if not isinstance(value, str):
            raise _invalid(f"association {value_key!r} must be a string")
        try:
            validated = validate_literal_name(value, what=f"{value_key} name")
        except ConfigError as exc:
            raise _invalid(f"invalid association {value_key}") from exc
        return validated, False

    account, use_site_account = side("account", "use-site-account")
    qos, use_site_qos = side("qos", "use-site-qos")
    return Association(
        account=account,
        use_site_account=use_site_account,
        qos=qos,
        use_site_qos=use_site_qos,
    )


def _association_to_dict(association: Association) -> dict[str, object]:
    return {
        "account": association.account,
        "use_site_account": association.use_site_account,
        "qos": association.qos,
        "use_site_qos": association.use_site_qos,
    }


def _association_from_dict(raw: Mapping[str, object]) -> Association:
    account = raw.get("account")
    qos = raw.get("qos")
    return Association(
        account=account if isinstance(account, str) else None,
        use_site_account=raw.get("use_site_account") is True,
        qos=qos if isinstance(qos, str) else None,
        use_site_qos=raw.get("use_site_qos") is True,
    )


def _pair_is_concrete(pair: tuple[object, object]) -> bool:
    account, qos = pair
    return (
        isinstance(account, str)
        and account != SITE_DEFAULT_SENTINEL
        and isinstance(qos, str)
        and qos != SITE_DEFAULT_SENTINEL
    )


def _association_allowed_by_test_policy(
    policy: TestPolicy, association: Association
) -> bool:
    return association_matches_test_policy(policy, association)


def _test_policy_candidates(policy: TestPolicy | None) -> list[tuple[str, str]]:
    if policy is None:
        return []
    if policy.pairs is not None:
        return [
            (account, qos)
            for account, qos in sorted(set(policy.pairs))
            if _pair_is_concrete((account, qos))
        ]
    accounts = sorted(
        entry
        for entry in (policy.accounts or ())
        if entry != SITE_DEFAULT_SENTINEL
    )
    qos_values = sorted(
        entry
        for entry in (policy.qos or ())
        if entry != SITE_DEFAULT_SENTINEL
    )
    if not accounts or not qos_values:
        return []
    if len(accounts) * len(qos_values) > 32:
        return []
    return [(a, q) for a in accounts for q in qos_values]


def _effective_test_limits(
    policy: TestPolicy | None, defaults: object
) -> tuple[int, int]:
    """Resolve queue TEST_ONLY overrides over global draft defaults."""
    attempt_override: object = None
    interval_override: object = None
    if policy is not None:
        attempt_flag = getattr(
            policy,
            "max_attempts_per_draft_explicit",
            getattr(policy, "max_attempts_explicit", True),
        )
        interval_flag = getattr(
            policy,
            "min_interval_seconds_explicit",
            getattr(policy, "min_interval_explicit", True),
        )
        if attempt_flag is not False:
            attempt_override = getattr(policy, "max_attempts_per_draft", None)
        if interval_flag is not False:
            interval_override = getattr(policy, "min_interval_seconds", None)
    if attempt_override is None:
        attempt_override = getattr(
            defaults, "attempt_budget", DEFAULT_TEST_ATTEMPT_BUDGET
        )
    if interval_override is None:
        interval_override = getattr(
            defaults, "min_interval_seconds", DEFAULT_TEST_MIN_INTERVAL_SECONDS
        )
    attempt_limit = max(1, int(attempt_override))
    min_interval = max(0, int(interval_override))
    return attempt_limit, min_interval


def _process_kill_grace_seconds(defaults: object) -> float:
    value = getattr(defaults, "process_kill_grace_seconds", 2)
    if value is None:
        return 2.0
    try:
        grace = float(value)
    except (TypeError, ValueError) as exc:
        raise _invalid("process kill grace must be a finite non-negative number") from exc
    if not math.isfinite(grace) or grace < 0:
        raise _invalid("process kill grace must be a finite non-negative number")
    return grace


def _test_policy_to_raw(policy: TestPolicy) -> dict[str, object]:
    raw: dict[str, object] = {}
    if policy.pairs is not None:
        raw["pairs"] = [
            {"account": account, "qos": qos}
            for account, qos in policy.pairs
            if account is not None and qos is not None
        ]
    else:
        raw["accounts"] = list(policy.accounts or ())
        raw["qos"] = list(policy.qos or ())
    raw.update(
        {
            "max-nodes": policy.max_nodes,
            "max-gpus-per-node": policy.max_gpus_per_node,
            "max-cpus-per-node": policy.max_cpus_per_node,
            "max-mem-per-node": f"{policy.max_mem_mib_per_node}M",
            "max-time": format_duration_minutes(policy.max_time_minutes),
        }
    )
    attempts = getattr(policy, "max_attempts_per_draft", None)
    if attempts is not None:
        raw["max-attempts-per-draft"] = attempts
    interval = getattr(policy, "min_interval_seconds", None)
    if interval is not None:
        raw["min-interval-seconds"] = interval
    return raw


def _render_limit_memory_mib(value: int) -> str:
    """Render a limit memory ceiling: zero is the explicit ``"0"`` deny."""
    return "0" if value == 0 else f"{value}M"


def _resource_pool_to_raw(pool: ResourcePoolPolicy) -> dict[str, object]:
    raw: dict[str, object] = {
        "max-active-jobs": pool.max_active_jobs,
        "max-total-nodes": pool.max_total_nodes,
        "max-total-gpus": pool.max_total_gpus,
        "max-total-cpus": pool.max_total_cpus,
        "max-total-memory": _render_limit_memory_mib(
            pool.max_total_memory_mib
        ),
        "max-submissions-per-minute": pool.max_submissions_per_minute,
        "max-inspections-per-minute": pool.max_inspections_per_minute,
        "max-tests-per-minute": pool.max_tests_per_minute,
    }
    if pool.partitions:
        parts: dict[str, dict[str, object]] = {}
        for partition, limits in sorted(pool.partitions.items()):
            entry: dict[str, object] = {}
            if limits.max_active_jobs is not None:
                entry["max-active-jobs"] = limits.max_active_jobs
            if limits.max_total_nodes is not None:
                entry["max-total-nodes"] = limits.max_total_nodes
            if limits.max_total_gpus is not None:
                entry["max-total-gpus"] = limits.max_total_gpus
            if limits.max_total_cpus is not None:
                entry["max-total-cpus"] = limits.max_total_cpus
            if limits.max_total_memory_mib is not None:
                entry["max-total-memory"] = _render_limit_memory_mib(
                    limits.max_total_memory_mib
                )
            parts[partition] = entry
        raw["partitions"] = parts
    return raw


def _v2_queue_environment_digest(env: object) -> dict[str, object]:
    return {
        "name": getattr(env, "name", None),
        "image": getattr(env, "image", None),
        "gpus": list(getattr(env, "gpus", ()) or ()),
        "sandbox": bool(getattr(env, "sandbox", False)),
        "build_location": getattr(env, "build_location", None),
        "architecture": getattr(env, "architecture", None),
        "host_key_sha256": getattr(env, "host_key_sha256", None),
        "container_user": getattr(env, "container_user", None),
        "root_mode": getattr(env, "root_mode", None),
        "clean_image": getattr(env, "clean_image", None),
        "image_digest": getattr(env, "image_digest", None),
        "build_revision": getattr(env, "build_revision", None),
        "nodes": getattr(env, "nodes", None),
        "gpus_per_node": getattr(env, "gpus_per_node", None),
        "cpus_per_node": getattr(env, "cpus_per_node", None),
        "mem_per_node_mib": getattr(env, "mem_per_node_mib", None),
        "walltime_minutes": getattr(env, "walltime_minutes", None),
        "defaults_origin": dict(getattr(env, "defaults_origin", {}) or {}),
    }


def _v2_source_policy_payload(
    target_config: TargetConfig, target_policy: TargetSlurmPolicy
) -> dict[str, object] | None:
    if not target_policy.queues and target_policy.inspect is None:
        return None
    queues: dict[str, object] = {}
    for name, queue in sorted(target_policy.queues.items()):
        if isinstance(queue, StubQueue):
            queues[name] = {
                "stub": True,
                "partition": queue.partition,
                "explicit_partition": queue.explicit_partition,
                "test": (
                    _test_policy_to_raw(queue.test)
                    if queue.test is not None
                    else None
                ),
            }
            continue
        if isinstance(queue, QueueProfile):
            queue_payload: dict[str, object] = {
                "stub": False,
                "name": getattr(queue, "name", name),
                "partition": queue.partition,
                "association": {
                    "account": queue.association.account,
                    "use_site_account": queue.association.use_site_account,
                    "qos": queue.association.qos,
                    "use_site_qos": queue.association.use_site_qos,
                },
                "node": {
                    "cpus": queue.node.cpus,
                    "gpus": queue.node.gpus,
                    "memory_mib": queue.node.memory_mib,
                },
                "allocation": {
                    "default_gpus": queue.allocation.default_gpus,
                    "default_cpus": queue.allocation.default_cpus,
                    "single_node": queue.allocation.single_node,
                    "multi_node": queue.allocation.multi_node,
                    "max_nodes": queue.allocation.max_nodes,
                },
                "stages": {
                    stage_name: {
                        "options": dict(stage.options),
                        "mapping": dict(stage.mapping),
                    }
                    for stage_name, stage in sorted(queue.stages.items())
                },
                "max_nodes": queue.max_nodes,
                "max_gpus_per_node": queue.max_gpus_per_node,
                "max_cpus_per_node": queue.max_cpus_per_node,
                "max_mem_mib_per_node": queue.max_mem_mib_per_node,
                "max_time_minutes": queue.max_time_minutes,
                "default_time_minutes": queue.default_time_minutes,
                "environments": {
                    env_name: _v2_queue_environment_digest(env)
                    for env_name, env in sorted(queue.environments.items())
                },
                "default_environment": queue.default_environment,
                "provision_env": {
                    "login": list(queue.provision_env.login),
                    "compute": list(queue.provision_env.compute),
                },
                "test": (
                    _test_policy_to_raw(queue.test)
                    if queue.test is not None
                    else None
                ),
                "limits_explicit": sorted(
                    getattr(queue, "limits_explicit", ()) or ()
                ),
            }
            placement_policy = getattr(queue, "placement", None)
            placement_mode = getattr(placement_policy, "mode", "allow")
            placement_fields = {
                "allowed_constraints": getattr(
                    placement_policy, "allowed_constraints", None
                ),
                "nodelist_nodes": getattr(
                    placement_policy, "nodelist_nodes", None
                ),
                "excludable_nodes": getattr(
                    placement_policy, "excludable_nodes", None
                ),
            }
            if placement_mode != "allow" or any(
                value is not None for value in placement_fields.values()
            ):
                queue_payload["placement"] = {
                    "mode": placement_mode,
                    **{
                        key: None if value is None else list(value)
                        for key, value in placement_fields.items()
                    },
                }
            queues[name] = queue_payload
    inspect_payload = None
    if target_policy.inspect is not None:
        inspect_payload = {
            "operations": sorted(target_policy.inspect.operations),
            "fields": sorted(target_policy.inspect.fields),
            "timeout_seconds": target_policy.inspect.timeout_seconds,
            "max_output_bytes": target_policy.inspect.max_output_bytes,
            "cache_seconds": target_policy.inspect.cache_seconds,
            "accounting_lookback_seconds": (
                target_policy.inspect.accounting_lookback_seconds
            ),
        }
    recipes: dict[str, object] = {}
    for recipe_name, recipe in sorted(
        (getattr(target_config, "environment_recipes", {}) or {}).items()
    ):
        recipes[recipe_name] = {
            attr: (
                list(getattr(recipe, attr))
                if isinstance(getattr(recipe, attr), tuple)
                else getattr(recipe, attr)
            )
            for attr in (
                "image",
                "gpus",
                "sandbox",
                "build_location",
                "architecture",
                "container_user",
                "root_mode",
                "clean_image",
                "image_digest",
                "build_revision",
            )
            if getattr(recipe, attr, None) is not None
        }
    return {
        "queues": queues,
        "inspect": inspect_payload,
        "recipes": recipes,
        "cluster_id": target_policy.cluster_id,
        "resource_pool": target_policy.resource_pool,
        "default_queue": target_policy.default_queue,
        "shared_queue": target_policy.shared_queue,
    }


def _source_revision_for(
    target_config: TargetConfig,
    target_policy: TargetSlurmPolicy,
) -> str:
    transport = target_config.transport
    container = target_config.container
    bundle = target_config.bundle
    slurm = getattr(target_config, "slurm", None)

    def _stage_payload(stage: object | None) -> dict[str, object] | None:
        if stage is None:
            return None
        return {
            "account": getattr(stage, "account", None),
            "options": dict(getattr(stage, "options", {}) or {}),
            "mapping": dict(getattr(stage, "mapping", {}) or {}),
        }

    recipes_payload: dict[str, object] = {}
    for recipe_name, recipe in sorted(
        (getattr(target_config, "environment_recipes", {}) or {}).items()
    ):
        recipes_payload[recipe_name] = {
            attr: (
                list(getattr(recipe, attr))
                if isinstance(getattr(recipe, attr), tuple)
                else getattr(recipe, attr)
            )
            for attr in (
                "image",
                "gpus",
                "sandbox",
                "build_location",
                "architecture",
                "container_user",
                "root_mode",
                "clean_image",
                "image_digest",
                "build_revision",
            )
            if getattr(recipe, attr, None) is not None
        }

    payload = {
        "name": target_config.name,
        "transport": {
            "kind": transport.kind,
            "ssh_targets": list(transport.ssh_targets),
            "remote_host": transport.remote_host,
            "remote_port": transport.remote_port,
            "proxy_jump": transport.proxy_jump,
        },
        "user": target_config.user,
        "container_user": target_config.container_user,
        "client_key": target_config.client_key,
        "client_public_key": target_config.client_public_key,
        "agent_path": target_config.agent_path,
        "client_key_sha256": target_config.client_key_sha256,
        "known_hosts": target_config.known_hosts,
        "host_key_sha256": target_config.host_key_sha256,
        "route_host_key_sha256": target_config.route_host_key_sha256,
        "host_key_algorithms": list(target_config.host_key_algorithms),
        "host_key_check": target_config.host_key_check,
        "connect_mode": target_config.connect_mode,
        "job_transport": target_config.job_transport,
        "sharing": target_config.sharing,
        "node_info": list(target_config.node_info),
        "agent": [
            [str(pair[0]), str(pair[1])]
            for pair in target_config.agent
            if isinstance(pair, (tuple, list)) and len(pair) == 2
        ],
        "interactive_auth": bool(target_config.interactive_auth),
        "provision_command": list(target_config.provision_command),
        "provision_timeout": target_config.provision_timeout,
        "close_command": list(target_config.close_command),
        "close_command_timeout": target_config.close_command_timeout,
        "connect_command": list(target_config.connect_command),
        "connect_command_timeout": target_config.connect_command_timeout,
        "connect_command_mode": target_config.connect_command_mode,
        "auto_connect": bool(target_config.auto_connect),
        "route_control": target_config.route_control,
        "connect_backoff_initial": target_config.connect_backoff_initial,
        "connect_backoff_max": target_config.connect_backoff_max,
        "root_mode": target_config.root_mode,
        "home_base": target_config.home_base,
        "clean_home": target_config.clean_home,
        "login": target_config.login,
        "idle_stop": target_config.idle_stop,
        "native_access": bool(target_config.native_access),
        "node": (
            {
                "cpus": target_config.node.cpus,
                "gpus": target_config.node.gpus,
                "memory": target_config.node.memory,
            }
            if target_config.node is not None
            else None
        ),
        "allocation": (
            {
                "default_gpus": target_config.allocation.default_gpus,
                "default_cpus": target_config.allocation.default_cpus,
                "single_node": target_config.allocation.single_node,
                "multi_node": target_config.allocation.multi_node,
                "max_nodes": target_config.allocation.max_nodes,
            }
            if target_config.allocation is not None
            else None
        ),
        "slurm": (
            {
                "sbatch": _stage_payload(getattr(slurm, "sbatch", None)),
                "srun": _stage_payload(getattr(slurm, "srun", None)),
                "resource_pool": getattr(slurm, "resource_pool", None),
                "default_queue": getattr(slurm, "default_queue", None),
                "shared_queue": getattr(slurm, "shared_queue", None),
                "cluster_id": getattr(slurm, "cluster_id", None),
            }
            if slurm is not None
            else None
        ),
        "slurm_policy": {
            "cluster_id": target_policy.cluster_id,
            "resource_pool": target_policy.resource_pool,
            "default_queue": target_policy.default_queue,
            "shared_queue": target_policy.shared_queue,
        },
        "container": (
            {
                "runtime": container.runtime,
                "storage_root": container.storage_root,
                "image": container.image,
                "gpus": list(container.gpus),
                "host_home": container.host_home,
                "sandbox": container.sandbox,
                "build_location": container.build_location,
                "cpus": container.cpus,
                "memory_mib": container.memory_mib,
            }
            if container is not None
            else None
        ),
        "bundle": (
            {
                "source": bundle.source,
                "deploy_dir": bundle.deploy_dir,
                "auto_deploy": bundle.auto_deploy,
                "provision_env": list(bundle.provision_env),
            }
            if bundle is not None
            else None
        ),
        "environment_recipes": recipes_payload,
    }
    v2_payload = _v2_source_policy_payload(target_config, target_policy)
    if v2_payload is not None:
        payload["v2_policy"] = v2_payload
    return _digest_value(payload)


def _current_source_revision(
    snapshot: PolicySnapshot, source_target: str
) -> str | None:
    target_config = snapshot.config.targets.get(source_target)
    if target_config is None:
        return None
    target_policy = _target_policy_for(snapshot, source_target)
    return _source_revision_for(target_config, target_policy)


def _require_current_source_revision(
    snapshot: PolicySnapshot, source_target: str, render: Mapping[str, object]
) -> None:
    current = _current_source_revision(snapshot, source_target)
    if current is None or render.get("source_revision") != current:
        raise StalePolicy("source target configuration changed")


# ---------------------------------------------------------------------------
# Deterministic TOML rendering helpers
# ---------------------------------------------------------------------------


def _toml_quote(value: str) -> str:
    return json.dumps(value, ensure_ascii=False).replace("\x7f", "\\u007f")


def _toml_key(key: str) -> str:
    if isinstance(key, str) and re.fullmatch(r"[A-Za-z0-9_-]+", key):
        return key
    return _toml_quote(key)


def _toml_table_component(part: str) -> str:
    if isinstance(part, str) and re.fullmatch(r"[A-Za-z0-9_-]+", part):
        return part
    return _toml_quote(part)


def _toml_value(value: object) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ConfigError("non-finite number is not representable in TOML")
        return repr(value)
    if isinstance(value, str):
        return _toml_quote(value)
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(_toml_value(item) for item in value) + "]"
    if isinstance(value, Mapping):
        items = ", ".join(
            f"{_toml_key(str(k))} = {_toml_value(v)}"
            for k, v in sorted(value.items(), key=lambda kv: str(kv[0]))
        )
        return "{ " + items + " }"
    raise ConfigError(f"unsupported TOML value type: {type(value).__name__}")


def _render_generic_toml(data: Mapping[str, Any]) -> str:
    """Deterministic TOML writer used for isolated validation configs."""
    lines: list[str] = []

    def emit_table(prefix: tuple[str, ...], table: Mapping[str, Any]) -> None:
        if prefix:
            header = ".".join(_toml_table_component(part) for part in prefix)
            if lines and lines[-1] != "":
                lines.append("")
            lines.append(f"[{header}]")
        scalars = [
            (str(k), v)
            for k, v in sorted(table.items(), key=lambda kv: str(kv[0]))
            if not isinstance(v, Mapping)
        ]
        for key, value in scalars:
            lines.append(f"{_toml_key(key)} = {_toml_value(value)}")
        for key, value in sorted(table.items(), key=lambda kv: str(kv[0])):
            if isinstance(value, Mapping):
                emit_table(prefix + (str(key),), value)

    emit_table((), data)
    return "\n".join(lines).rstrip("\n") + "\n"


def _clean_stage_options(
    options: Mapping[str, object] | None,
) -> dict[str, object]:
    if not isinstance(options, Mapping):
        return {}
    from .allocation import manual_resource_family_keys

    owned = manual_resource_family_keys(options)
    cleaned: dict[str, object] = {}
    for key, value in options.items():
        name = str(key)
        if name in _RESERVED_STAGE_OPTIONS or name in _PROHIBITED_STAGE_OPTIONS:
            continue
        if name in owned:
            continue
        if name == "mapping":
            continue
        if any(
            ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in name
        ):
            continue
        if name.startswith(("-", ",", "\\", '"', "'")):
            continue
        if isinstance(value, (bool, int, float, str)):
            cleaned[name] = value
        elif isinstance(value, (list, tuple)) and all(
            isinstance(item, (bool, int, float, str)) for item in value
        ):
            cleaned[name] = list(value)
    return cleaned


def _default_cpus_mapping_allowed(
    options: Mapping[str, object], *, planned_node_counts: Collection[int]
) -> bool:
    """Whether the default cpus-per-node mapping is valid for every plan.

    The emitted candidate is validated at plan time with concrete node counts.
    Share ``config.effective_tasks_per_node`` so the mapping is seeded only
    when each validated plan resolves to exactly one task per node.
    """
    if not planned_node_counts:
        return False
    for nodes in planned_node_counts:
        try:
            if effective_tasks_per_node(options, nodes) != 1:
                return False
        except ConfigError:
            return False
    return True


def _clean_stage_mapping(
    mapping: Mapping[str, object] | None,
) -> dict[str, str]:
    cleaned: dict[str, str] = {}
    if not isinstance(mapping, Mapping):
        return cleaned
    for key, value in mapping.items():
        allowed = _MAPPING_OPTIONS.get(str(key))
        if allowed is not None and isinstance(value, str) and value in allowed:
            cleaned[str(key)] = value
    return cleaned


def _render_v2_acl_patch(
    *,
    principal: str,
    target_name: str,
    queue_alias: str,
    environment_name: str,
    non_submittable: bool,
    source_client: object,
) -> str:
    """Separate v2 access-tree patch; never mixed into the target fragment."""
    client_id = _toml_table_component(principal)
    target = _toml_table_component(target_name)
    alias = _toml_table_component(queue_alias)
    lines = [
        f"# Proposed v2 ACL patch for principal {principal!r} on target {target_name!r}.",
        "# Separate from the target fragment; never applied automatically.",
        "# Merge additively into the existing client access tree; do not overwrite existing grants.",
        "# Contains no credentials, host hooks, pins or client grant keys.",
        "# No gateway reload is performed by this artifact.",
    ]
    if non_submittable:
        lines.extend(
            [
                "# Discovery-only / non-submittable partition: no submission grant is proposed.",
                f"[clients.{client_id}.access.{target}]",
                "max-jobs = 0",
                "",
                f"[clients.{client_id}.access.{target}.queues.{alias}]",
            ]
        )
        return "\n".join(lines) + "\n"
    lines.extend(
        [
            "# Confirm the budget and environment grant before use.",
            f"[clients.{client_id}.access.{target}]",
            "max-jobs = 1",
            "",
            f"[clients.{client_id}.access.{target}.queues.{alias}]",
            f"environments = {_toml_value([environment_name])}",
            "max-jobs = 1",
        ]
    )
    return "\n".join(lines) + "\n"


def _render_v2_target_fragment(
    target_name: str,
    *,
    source_target: str | None = None,
    source_revision: str | None = None,
    root_scalars: Sequence[tuple[str, object]],
    bundle_table: Mapping[str, object] | None,
    container_table: Mapping[str, object] | None,
    node_table: Mapping[str, object],
    allocation_table: Mapping[str, object],
    slurm_scalars: Sequence[tuple[str, object]],
    sbatch_options: Mapping[str, object],
    sbatch_map: Mapping[str, object],
    srun_options: Mapping[str, object],
    srun_map: Mapping[str, object],
    inspect_table: Mapping[str, object] | None,
    recipe_name: str,
    recipe_table: Mapping[str, object] | None,
    queue_alias: str,
    queue_table: Sequence[tuple[str, object]],
    queue_limits_table: Mapping[str, object],
    queue_node_table: Mapping[str, object],
    queue_test_table: Mapping[str, object] | None,
    queue_placement_table: Mapping[str, object] | None = None,
    environment_name: str,
    environment_table: Mapping[str, object],
    pending_trust: bool,
    pool_name: str | None,
    pool_table: Mapping[str, object] | None,
    annotations: Sequence[str],
    redaction_markers: Sequence[str] = (),
    unresolved: Sequence[str] = (),
) -> str:
    """Render a canonical v2 target include fragment (no config-version)."""
    target = _toml_table_component(target_name)
    lines: list[str] = []
    lines.append(f"# computeMCP v2 draft target fragment for {target_name}.")
    lines.append(
        "# Include fragment only: the entry file sets the v2 configuration version."
    )
    lines.append(
        "# Review before installing. Never applied automatically; no ACL or reload is included."
    )
    if source_target is not None:
        lines.append(f"# draft source target: {source_target}")
    if source_revision is not None:
        lines.append(f"# draft source revision: {source_revision}")
    for note in annotations:
        lines.append(f"# {note}")
    if pending_trust:
        lines.append(
            "# pending trust: deployment host pin omitted; operator must enroll/pin the queue-local environment"
        )
    if redaction_markers:
        lines.append("# redacted: " + ", ".join(redaction_markers))
    for item in unresolved:
        lines.append(f"# unresolved: {item}")
    lines.append("")
    lines.append(f"[targets.{target}]")
    for key, value in root_scalars:
        if value is None:
            continue
        lines.append(f"{_toml_key(key)} = {_toml_value(value)}")

    def emit_table(header: str, table: Mapping[str, object] | None) -> None:
        if not table:
            return
        lines.append("")
        lines.append(f"[{header}]")
        for key, value in table.items():
            if value is None:
                continue
            lines.append(f"{_toml_key(str(key))} = {_toml_value(value)}")

    if bundle_table:
        emit_table(f"targets.{target}.bundle", bundle_table)
    if container_table:
        emit_table(f"targets.{target}.container", container_table)
    if node_table:
        emit_table(f"targets.{target}.node", node_table)
    if allocation_table:
        emit_table(f"targets.{target}.allocation", allocation_table)
    lines.append("")
    lines.append(f"[targets.{target}.slurm]")
    for key, value in slurm_scalars:
        if value is None:
            continue
        lines.append(f"{_toml_key(key)} = {_toml_value(value)}")
    if inspect_table:
        emit_table(f"targets.{target}.slurm.inspect", inspect_table)
    lines.append("")
    lines.append(f"[targets.{target}.slurm.sbatch]")
    for key, value in sbatch_options.items():
        lines.append(f"{_toml_key(str(key))} = {_toml_value(value)}")
    if sbatch_map:
        lines.append("")
        lines.append(f"[targets.{target}.slurm.sbatch.mapping]")
        for key, value in sbatch_map.items():
            lines.append(f"{_toml_key(str(key))} = {_toml_value(value)}")
    lines.append("")
    lines.append(f"[targets.{target}.slurm.srun]")
    for key, value in srun_options.items():
        lines.append(f"{_toml_key(str(key))} = {_toml_value(value)}")
    if srun_map:
        lines.append("")
        lines.append(f"[targets.{target}.slurm.srun.mapping]")
        for key, value in srun_map.items():
            lines.append(f"{_toml_key(str(key))} = {_toml_value(value)}")
    if recipe_table is not None:
        recipe_key = _toml_table_component(recipe_name)
        lines.append("")
        lines.append(f"[targets.{target}.environments.{recipe_key}]")
        for key, value in recipe_table.items():
            if value is None:
                continue
            lines.append(f"{_toml_key(str(key))} = {_toml_value(value)}")
    alias = _toml_table_component(queue_alias)
    lines.append("")
    lines.append(f"[targets.{target}.queues.{alias}]")
    for key, value in queue_table:
        if value is None:
            continue
        lines.append(f"{_toml_key(key)} = {_toml_value(value)}")
    lines.append("")
    lines.append(f"[targets.{target}.queues.{alias}.limits]")
    for key, value in queue_limits_table.items():
        if value is None:
            continue
        lines.append(f"{_toml_key(str(key))} = {_toml_value(value)}")
    lines.append("")
    lines.append(f"[targets.{target}.queues.{alias}.node]")
    for key, value in queue_node_table.items():
        lines.append(f"{_toml_key(str(key))} = {_toml_value(value)}")
    if queue_test_table is not None:
        lines.append("")
        lines.append(f"[targets.{target}.queues.{alias}.test]")
        for key, value in queue_test_table.items():
            if value is None:
                continue
            lines.append(f"{_toml_key(str(key))} = {_toml_value(value)}")
    if queue_placement_table is not None:
        lines.append("")
        lines.append(f"[targets.{target}.queues.{alias}.placement]")
        for key, value in queue_placement_table.items():
            if value is None:
                continue
            lines.append(f"{_toml_key(str(key))} = {_toml_value(value)}")
    env_key = _toml_table_component(environment_name)
    lines.append("")
    lines.append(f"[targets.{target}.queues.{alias}.environments.{env_key}]")
    if pending_trust:
        lines.append(
            "# pending trust: deployment host pin intentionally omitted; trusted pin is enrolled separately"
        )
    for key, value in environment_table.items():
        if value is None:
            continue
        lines.append(f"{_toml_key(str(key))} = {_toml_value(value)}")
    if pool_name is not None and pool_table is not None:
        pool = _toml_table_component(pool_name)
        lines.append("")
        lines.append(
            "# Proposed resource pool; operator budget decision (not applied automatically)."
        )
        lines.append(f"[resource_pools.{pool}]")
        for key, value in pool_table.items():
            if value is None:
                continue
            lines.append(f"{_toml_key(str(key))} = {_toml_value(value)}")
    return "\n".join(lines) + "\n"


def _render_report(
    report_data: Mapping[str, object],
    *,
    status: str,
    tested_shapes: Sequence[str],
    redacted: bool,
    full_operator: bool,
    installer_present: bool,
) -> str:
    lines: list[str] = []
    lines.append("computeMCP Slurm target draft report")
    lines.append(f"revision_status: {status}")
    lines.append(f"source_target: {report_data.get('source_target')}")
    lines.append(f"partition: {report_data.get('partition')}")
    lines.append(f"destination_target: {report_data.get('name')}")
    lines.append(f"queue_alias: {report_data.get('queue_alias')}")
    lines.append(f"observed_at: {report_data.get('observed_at')}")
    lines.append(f"source_revision: {report_data.get('source_revision')}")
    lines.append(f"policy_revision: {report_data.get('policy_revision')}")
    lines.append(f"candidate_digest: {report_data.get('digest')}")
    lines.append(f"redacted_public_artifact: {'yes' if redacted else 'no'}")
    if report_data.get("trust_status") is not None:
        lines.append(f"trust_status: {report_data.get('trust_status')}")
    if full_operator:
        lines.append(
            "operator_export: full host/key references included; do not distribute"
        )
    markers = list(report_data.get("redaction_markers") or ())
    if markers:
        lines.append("redacted_fields: " + ", ".join(str(x) for x in markers))
    unresolved = list(report_data.get("unresolved") or ())
    lines.append(
        "unresolved: "
        + (", ".join(str(x) for x in unresolved) if unresolved else "none")
    )
    lines.append("")
    lines.append("Observed inventory (authorized discovery only):")
    for line in report_data.get("observed_lines") or ():
        lines.append(f"  {line}")
    lines.append("")
    lines.append("Candidate annotations:")
    for note in report_data.get("annotations") or ():
        lines.append(f"  {note}")
    lines.append("")
    lines.append("Proposed target and queue profile:")
    for line in report_data.get("proposed_lines") or ():
        lines.append(f"  {line}")
    lines.append("")
    lines.append("Association / billing evidence:")
    for line in report_data.get("association_lines") or ():
        lines.append(f"  {line}")
    lines.append("")
    lines.append("Offline validation:")
    for line in report_data.get("validation_lines") or ():
        lines.append(f"  {line}")
    lines.append("")
    lines.append("Scheduler test evidence (TEST_ONLY, never a submission):")
    if tested_shapes:
        for label in tested_shapes:
            lines.append(f"  tested: {label}")
    else:
        lines.append("  tested_shapes: none")
    untested = report_data.get("untested_shapes") or ()
    for label in untested:
        lines.append(f"  untested: {label}")
    lines.append("")
    lines.append("Operator actions:")
    lines.append(
        "  - Target fragment and ACL patch are separate; neither is applied automatically."
    )
    lines.append(
        "  - Installer preview is read-only; apply requires an explicit operator command."
    )
    lines.append(
        "  - No ACL write, gateway reload or job start is performed by these artifacts."
    )
    if not full_operator and redacted:
        lines.append(
            "  - Redacted host/key references require operator export/fill-in before deploy."
        )
    if installer_present:
        lines.append(
            "  - A staged installer is included; it previews by default and requires confirmation for apply."
        )
    else:
        lines.append(
            "  - No staged installer was generated for this revision status."
        )
    questions = report_data.get("questions") or ()
    if questions:
        lines.append("")
        lines.append("Open questions:")
        for question in questions:
            lines.append(f"  - {question}")
    lines.append("")
    return "\n".join(lines)


def _shell_quote(value: str) -> str:
    return "'" + value.replace("'", "'\"'\"'") + "'"


def _render_installer_script(
    *,
    target_name: str,
    include_entry: str,
    fragment_digest: str,
    expected_revision: str,
    fragment: str,
) -> str:
    delimiter = "__COMPUTEMCP_DRAFT_FRAGMENT__"
    if delimiter in fragment:
        raise PolicyError("plan_invalid", "generated fragment cannot be staged safely")
    script = f"""#!/bin/sh
# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
# SPDX-License-Identifier: ISC
# computeMCP staged installer preview for target {target_name}.
# Preview by default; apply is explicit and requires an exact confirmation digest.
set -eu
if [ "$#" -lt 1 ]; then
    echo "usage: $0 CONFIG_PATH [--apply]" >&2
    exit 2
fi
config=$1
shift || true
mode=preview
if [ "${{1:-}}" = "--apply" ]; then
    mode=apply
    shift || true
fi
if [ "$#" -ne 0 ]; then
    echo "unexpected arguments" >&2
    exit 2
fi
PYTHON="${{COMPUTEMCP_PYTHON:-python3}}"
tmp=$(mktemp "${{TMPDIR:-/tmp}}/computemcp-draft-XXXXXX")
trap 'rm -f "$tmp"' EXIT HUP INT TERM
cat <<'{delimiter}' >"$tmp"
{fragment.rstrip()}
{delimiter}
if [ "$mode" = "preview" ]; then
    "$PYTHON" -m compute_mcp.slurm_draft installer-preview \\
        "$config" --fragment "$tmp" --target {_shell_quote(target_name)} \\
        --include-entry {_shell_quote(include_entry)} --redacted \\
        --expected-revision {_shell_quote(expected_revision)} \\
        --expected-digest {_shell_quote(fragment_digest)}
    exit $?
fi
if [ "${{COMPUTEMCP_INSTALL_CONFIRM:-}}" != {_shell_quote(fragment_digest)} ]; then
    echo "apply requires COMPUTEMCP_INSTALL_CONFIRM={fragment_digest}" >&2
    exit 3
fi
"$PYTHON" -m compute_mcp.slurm_draft installer-apply \\
    "$config" --fragment "$tmp" --target {_shell_quote(target_name)} \\
    --include-entry {_shell_quote(include_entry)} \\
    --expected-revision {_shell_quote(expected_revision)} \\
    --confirm-digest {_shell_quote(fragment_digest)}
"""
    return script


def _artifact_digest(fields: Mapping[str, object]) -> str:
    return _digest_value(fields)


def _build_artifacts(
    render: Mapping[str, object],
    *,
    redact: bool,
    status: str,
    tested_shapes: Sequence[str],
    full_operator: bool = False,
) -> DraftArtifacts:
    target_name = str(render["target_name"])
    queue_fragment = render.get("queue_profile_fragment")
    queue_fragment_text = None if queue_fragment is None else str(queue_fragment)
    fragment = (
        str(render["fragment_public"]) if redact else str(render["fragment_full"])
    )
    markers = tuple(str(x) for x in (render.get("redaction_markers") or ()))
    blocking = tuple(str(x) for x in (render.get("blocking_unresolved") or ()))
    operator_resolved = tuple(
        str(x) for x in (render.get("operator_unresolved") or ())
    )
    if redact:
        unresolved = blocking + operator_resolved + tuple(
            f"redacted:{name}" for name in markers
        )
    else:
        unresolved = blocking + operator_resolved
    effective_status = status
    if effective_status in ("complete", "incomplete") and (blocking or operator_resolved):
        effective_status = "incomplete"
    if effective_status == "complete" and redact and markers:
        effective_status = "incomplete"
    installer_allowed = (
        effective_status == "complete"
        and not blocking
        and not operator_resolved
        and (not redact or not markers)
    )
    report_data = dict(render["report_data"])
    report_data["digest"] = render.get("digest")
    if redact:
        report_data["redaction_markers"] = list(markers)
        report_data["unresolved"] = list(unresolved)
    else:
        report_data["redaction_markers"] = []
        report_data["unresolved"] = list(unresolved)
    report_text = _render_report(
        report_data,
        status=effective_status,
        tested_shapes=tuple(tested_shapes),
        redacted=redact and bool(markers),
        full_operator=full_operator,
        installer_present=installer_allowed,
    )
    installer: str | None = None
    installer_filename: str | None = None
    toml_filename = f"{target_name}.toml"
    if installer_allowed:
        installer_filename = f"configure-{target_name}.sh"
        installer = _render_installer_script(
            target_name=target_name,
            include_entry=f"{_DEFAULT_INCLUDE_DIR}/{toml_filename}",
            fragment_digest=_sha256_text(fragment),
            expected_revision=str(render.get("policy_revision")),
            fragment=fragment,
        )
    trust_status = render.get("trust_status")
    trust_text = None if trust_status is None else str(trust_status)
    fields = {
        "toml_fragment": fragment,
        "acl_patch": str(render["acl_patch"]),
        "report": report_text,
        "installer": installer,
        "queue_profile_fragment": queue_fragment_text,
        "toml_filename": toml_filename,
        "installer_filename": installer_filename,
        "redaction_markers": list(markers if redact else ()),
        "unresolved": list(unresolved),
    }
    if trust_text is not None:
        fields["trust_status"] = trust_text
    digest = _artifact_digest(fields)
    return DraftArtifacts(
        toml_fragment=fragment,
        acl_patch=str(render["acl_patch"]),
        report=report_text,
        digest=digest,
        redaction_markers=markers if redact else (),
        unresolved=unresolved,
        installer=installer,
        queue_profile_fragment=queue_fragment_text,
        toml_filename=toml_filename,
        installer_filename=installer_filename,
        trust_status=trust_text,
    )


# ---------------------------------------------------------------------------
# Candidate plan construction / isolated validation
# ---------------------------------------------------------------------------


def _candidate_config_raw_v2(
    *,
    fragment_text: str,
    target_name: str,
    queue_alias: str,
    principal: str,
    environment: str,
    pool_name: str | None,
    pool_raw: Mapping[str, object] | None,
) -> dict[str, Any]:
    try:
        parsed = tomllib.loads(fragment_text)
    except tomllib.TOMLDecodeError as exc:
        raise _CandidateSyntaxInvalid("generated candidate is not valid TOML") from exc
    if "config-version" in parsed:
        raise _CandidateSyntaxInvalid(
            "include fragment must not carry config-version"
        )
    if "presets" in parsed:
        raise _CandidateSyntaxInvalid("draft fragment must not carry preset tables")
    fragment_targets = parsed.get("targets")
    if not isinstance(fragment_targets, Mapping):
        raise _CandidateSyntaxInvalid("generated candidate has no target")
    target_raw = fragment_targets.get(target_name)
    if not isinstance(target_raw, Mapping):
        raise _CandidateSyntaxInvalid("generated candidate target is missing")
    if any(
        marker in target_raw
        for marker in ("preset", "presets", "default-preset", "bindings")
    ):
        raise _CandidateSyntaxInvalid("draft fragment must not carry preset tables")
    target = copy.deepcopy(dict(target_raw))
    queues = target.get("queues")
    if not isinstance(queues, Mapping) or queue_alias not in queues:
        raise _CandidateSyntaxInvalid(
            "generated candidate has no canonical queue table"
        )
    queue_table = queues[queue_alias]
    if not isinstance(queue_table, Mapping):
        raise _CandidateSyntaxInvalid("generated candidate queue is invalid")
    pools: dict[str, Any] = {}
    fragment_pools = parsed.get("resource_pools")
    if isinstance(fragment_pools, Mapping):
        for name, table in fragment_pools.items():
            if isinstance(table, Mapping):
                pools[str(name)] = copy.deepcopy(dict(table))
    if pool_name is not None and pool_raw is not None and pool_name not in pools:
        # Keep partition caps only for partitions reachable by candidate queues;
        # the single-queue validation config rejects caps on absent partitions.
        validation_pool = copy.deepcopy(dict(pool_raw))
        partitions = validation_pool.get("partitions")
        if isinstance(partitions, Mapping):
            used_partitions = {
                str(table["partition"])
                for table in queues.values()
                if isinstance(table, Mapping) and "partition" in table
            }
            filtered_partitions = {
                name: limits
                for name, limits in partitions.items()
                if str(name) in used_partitions
            }
            if filtered_partitions:
                validation_pool["partitions"] = filtered_partitions
            else:
                validation_pool.pop("partitions", None)
        pools[pool_name] = validation_pool
    queue_access_raw: dict[str, Any] = {
        "environments": [environment],
        "max-jobs": 1,
    }
    if "test" in queue_table:
        queue_access_raw["test"] = True
    client_raw: dict[str, Any] = {
        "token": "draft-offline-validation-token",
        "access": {
            target_name: {
                "max-jobs": 1,
                "queues": {queue_alias: queue_access_raw},
            }
        },
    }
    raw: dict[str, Any] = {
        "config-version": 2,
        "clients": {principal: client_raw},
        "targets": {target_name: target},
    }
    if pools:
        raw["resource_pools"] = pools
    return raw


def _load_candidate_config(
    *,
    fragment_text: str,
    target_name: str,
    queue_alias: str,
    principal: str,
    pool_name: str | None,
    pool_raw: Mapping[str, object] | None,
    environment: str | None = None,
) -> GatewayConfig:
    raw = _candidate_config_raw_v2(
        fragment_text=fragment_text,
        target_name=target_name,
        queue_alias=queue_alias,
        principal=principal,
        environment=environment or "default",
        pool_name=pool_name,
        pool_raw=pool_raw,
    )
    text = _render_generic_toml(raw)
    temp_dir = tempfile.mkdtemp(prefix="computemcp-draft-validate-")
    try:
        os.chmod(temp_dir, 0o700)
        path = Path(temp_dir) / "candidate.toml"
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        try:
            _write_all(fd, text.encode("utf-8"))
            os.fsync(fd)
        finally:
            os.close(fd)
        try:
            return load_config(path)
        except (ConfigError, tomllib.TOMLDecodeError) as exc:
            raise _CandidateSyntaxInvalid(
                "generated candidate does not pass the configuration loader"
            ) from exc
    finally:
        shutil.rmtree(temp_dir, ignore_errors=True)


def _candidate_plan_kwargs(render: Mapping[str, object]) -> dict[str, object]:
    return {
        "environment": (
            None
            if render.get("candidate_environment") is None
            else str(render.get("candidate_environment"))
        ),
    }


def _resolve_candidate_plan(
    *,
    fragment_text: str,
    target_name: str,
    queue_alias: str,
    principal: str,
    pool_name: str | None,
    pool_raw: Mapping[str, object] | None,
    overrides: Mapping[str, object],
    walltime: str | None,
    mode: str,
    environment: str | None = None,
) -> EffectivePlan:
    config = _load_candidate_config(
        fragment_text=fragment_text,
        target_name=target_name,
        queue_alias=queue_alias,
        principal=principal,
        pool_name=pool_name,
        pool_raw=pool_raw,
        environment=environment,
    )
    snapshot = config.policy_snapshot
    if snapshot is None:
        raise PlanInvalid("isolated candidate snapshot is unavailable")
    request = PlanInput(
        principal=principal,
        target=target_name,
        kind="private",
        queue=queue_alias,
        environment=environment,
        walltime=walltime,
        overrides=dict(overrides),
    )
    return resolve_effective_plan(snapshot, request, mode=mode)  # type: ignore[arg-type]


def _validate_candidate_render_plan(
    render: Mapping[str, object],
    *,
    principal: str,
    blocking: Sequence[str],
) -> tuple[PolicyError | None, EffectivePlan | None]:
    report_data = render["report_data"]
    assert isinstance(report_data, dict)
    validation_lines = list(report_data.get("validation_lines") or ())
    test_ctx = render["test_context"]
    assert isinstance(test_ctx, Mapping)
    spec = render["spec"]
    assert isinstance(spec, Mapping)
    plan_kwargs = _candidate_plan_kwargs(render)
    preview_plan: EffectivePlan | None = None
    default_plan: EffectivePlan | None = None
    error: PolicyError | None = None
    try:
        preview_plan = _resolve_candidate_plan(
            fragment_text=str(render["fragment_public"]),
            target_name=str(render["target_name"]),
            queue_alias=str(render["queue_alias"]),
            principal=principal,
            pool_name=test_ctx.get("pool_name"),
            pool_raw=test_ctx.get("pool_raw"),
            overrides=spec["overrides"],
            walltime=spec["walltime"],
            mode="preview",
            **plan_kwargs,
        )
        if spec["overrides"] or spec["walltime"] is not None:
            default_plan = _resolve_candidate_plan(
                fragment_text=str(render["fragment_public"]),
                target_name=str(render["target_name"]),
                queue_alias=str(render["queue_alias"]),
                principal=principal,
                pool_name=test_ctx.get("pool_name"),
                pool_raw=test_ctx.get("pool_raw"),
                overrides={},
                walltime=None,
                mode="preview",
                **plan_kwargs,
            )
        else:
            default_plan = preview_plan
        validation_lines.append(
            "syntax=ok (isolated candidate config accepted by real loader)"
        )
        validation_lines.append(
            f"plan_preview=ok (overrides={dict(sorted(spec['overrides'].items()))}, "
            f"walltime={spec['walltime']}) digest={preview_plan.plan_digest}"
        )
        validation_lines.append(
            f"default_plan=ok digest="
            f"{default_plan.plan_digest if default_plan else 'unavailable'}"
        )
    except PolicyError as exc:
        error = exc
        if not blocking:
            raise
        validation_lines.append(
            f"offline_validation=incomplete ({exc.code}: {exc.safe_message})"
        )
    report_data["validation_lines"] = validation_lines
    untested: list[str] = []
    if preview_plan is not None and default_plan is not None:
        tested_label = _shape_label(preview_plan)
        default_label = _shape_label(default_plan)
        if default_label != tested_label:
            untested.append(default_label)
    report_data["untested_shapes"] = untested
    return error, preview_plan


def _shape_label(plan: EffectivePlan) -> str:
    return (
        f"nodes={plan.resources.nodes},gpus={plan.resources.gpus},"
        f"cpus={plan.resources.cpus},memory_mib={plan.resources.memory_mib},"
        f"time_minutes={plan.walltime_minutes}"
    )


def _resolved_resources(plan: EffectivePlan | None) -> dict[str, int] | None:
    """Sanitized resource vector of a resolved effective plan."""
    if plan is None:
        return None
    resources = getattr(plan, "resources", None)
    if resources is None:
        return None
    values: dict[str, int] = {}
    for attr in ("nodes", "gpus", "cpus", "memory_mib"):
        raw = getattr(resources, attr, None)
        if isinstance(raw, bool) or not isinstance(raw, int) or raw < 0:
            return None
        values[attr] = raw
    if values["nodes"] <= 0:
        return None
    return values


def _is_gpu_representation_rejection(evidence: Mapping[str, object] | None) -> bool:
    if not isinstance(evidence, Mapping):
        return False
    status = evidence.get("status")
    if not isinstance(status, str) or status.strip().lower() != "rejected":
        return False
    strings: list[str] = []
    for key in ("code", "diagnostic_code"):
        value = evidence.get(key)
        if isinstance(value, str):
            strings.append(value.lower())
    for entry in evidence.get("diagnostics") or ():
        if isinstance(entry, Mapping):
            for value in entry.values():
                if isinstance(value, str):
                    strings.append(value.lower())
        elif isinstance(entry, str):
            strings.append(entry.lower())
    return any(
        hint in text
        for text in strings
        for hint in _GPU_REPRESENTATION_REJECTION_HINTS
    )


def _v2_candidate_render_context(
    *,
    snapshot: PolicySnapshot,
    principal: str,
    source_target: str,
    source_queue: str,
    partition: str,
    name: str,
    inventory_row: Mapping[str, object],
    queue_metadata: Mapping[str, object],
    observed_at: str,
    test_policy: TestPolicy | None,
    environment_name: str | None,
    overrides: Mapping[str, object],
    walltime: str | None,
    walltime_minutes: int | None,
    association_arg: Association | None,
    association_candidates: Sequence[tuple[str, str]],
    association_provenance: str,
    association_confirmed: bool,
    own_association_unavailable: bool,
    previous_mapping: str | None,
    previous_evidence: Mapping[str, object] | None,
) -> dict[str, object]:
    source_target_config = snapshot.config.targets[source_target]
    source_policy = _target_policy_for(snapshot, source_target)
    source_client = snapshot.config.clients[principal]
    source_profile = source_policy.queues[source_queue]
    is_stub = isinstance(source_profile, StubQueue)

    blocking: list[str] = []
    operator_unresolved: list[str] = []
    redaction_markers: list[str] = []
    annotations: list[str] = []
    questions: list[str] = []
    observed_lines: list[str] = []
    proposed_lines: list[str] = []
    association_lines: list[str] = []
    validation_lines: list[str] = []

    # --- observed node shape ------------------------------------------------
    shapes_raw = inventory_row.get("node_shapes")
    shapes = [
        dict(item)
        for item in (shapes_raw if isinstance(shapes_raw, (list, tuple)) else ())
        if isinstance(item, Mapping)
    ]
    if not shapes:
        raise PolicyError("unavailable", "no observed node shapes are available")

    def _shape_sort_int(value: object, default: int = 0) -> int:
        if isinstance(value, bool) or not isinstance(value, int):
            return default
        return value

    shapes_sorted = sorted(
        shapes,
        key=lambda item: (
            _shape_sort_int(item.get("gpu_count")),
            _shape_sort_int(item.get("cpus")),
            1 if item.get("memory_mib") is None else 0,
            _shape_sort_int(item.get("memory_mib")),
            json.dumps(item, sort_keys=True, default=str),
        ),
    )
    heterogeneous = len(shapes_sorted) > 1
    if heterogeneous:
        blocking.append("heterogeneous_node_shapes")
        questions.append(
            f"partition {partition} exposes {len(shapes_sorted)} distinct node shapes; "
            "provide a verified selector or confirm which shape to target"
        )
        annotations.append(
            f"unresolved: heterogeneous node shapes ({len(shapes_sorted)} kinds); "
            "one shape selected deterministically, do not treat as combined maxima"
        )
    chosen = shapes_sorted[0]

    def _shape_int(value: object, *, minimum: int = 0) -> int | None:
        if isinstance(value, bool) or not isinstance(value, int):
            return None
        if value < minimum:
            return None
        return value

    shape_cpus = _shape_int(chosen.get("cpus"), minimum=1)
    shape_gpu_count = _shape_int(chosen.get("gpu_count"), minimum=0)
    if shape_gpu_count is None:
        gpu_entries = chosen.get("gpus")
        total = 0
        valid = isinstance(gpu_entries, (list, tuple))
        if valid:
            for entry in gpu_entries:
                if not isinstance(entry, Mapping):
                    valid = False
                    break
                count = _shape_int(entry.get("count"), minimum=0)
                if count is None:
                    valid = False
                    break
                total += count
        shape_gpu_count = total if valid else 0
    if shape_cpus is None:
        blocking.append("missing_cpu_count")
        shape_cpus = 1
    shape_memory = _shape_int(chosen.get("memory_mib"), minimum=1)
    memory_missing = shape_memory is None
    if memory_missing:
        blocking.append("missing_memory")
        questions.append(
            f"partition {partition} does not report allocatable memory for the selected shape"
        )
        if test_policy is not None:
            shape_memory = test_policy.max_mem_mib_per_node
        elif isinstance(source_profile, QueueProfile):
            shape_memory = source_profile.max_mem_mib_per_node
        else:
            shape_memory = 1024
            annotations.append(
                "unresolved: memory unknown; 1024 MiB placeholder used for parsing only"
            )
    assert shape_memory is not None
    observed_lines.append(
        f"partition={partition} state={_safe_token(inventory_row.get('partition_state'), 'unknown')} "
        f"partition_unavailable={inventory_row.get('partition_unavailable') is True}"
    )
    observed_lines.append(
        "nodes total={} idle={} mixed={} allocated={} unavailable={} unknown={}".format(
            _safe_int(inventory_row.get("total_nodes")),
            _safe_int(inventory_row.get("idle_nodes")),
            _safe_int(inventory_row.get("mixed_nodes")),
            _safe_int(inventory_row.get("allocated_nodes")),
            _safe_int(inventory_row.get("unavailable_nodes")),
            _safe_int(inventory_row.get("unknown_nodes")),
        )
    )
    observed_lines.append(
        f"selected_shape cpus={shape_cpus} gpus={shape_gpu_count} "
        f"memory_mib={'unknown' if memory_missing else shape_memory} "
        f"observed_count={_safe_int(chosen.get('count'))}"
    )
    if heterogeneous:
        for index, shape in enumerate(shapes_sorted[:8]):
            observed_lines.append(
                f"shape[{index}] cpus={_safe_int(shape.get('cpus'))} "
                f"gpu_count={_safe_int(shape.get('gpu_count'))} "
                f"memory_mib={_safe_int(shape.get('memory_mib'))} "
                f"count={_safe_int(shape.get('count'))}"
            )

    # --- policy bounds ------------------------------------------------------
    source_alloc = source_target_config.allocation
    if isinstance(source_profile, QueueProfile):
        base_max_nodes = source_profile.max_nodes
        if source_profile.allocation.max_nodes is not None:
            base_max_nodes = min(
                base_max_nodes, source_profile.allocation.max_nodes
            )
    elif test_policy is not None:
        base_max_nodes = test_policy.max_nodes
    elif (
        source_alloc is not None
        and isinstance(source_alloc.max_nodes, int)
        and not isinstance(source_alloc.max_nodes, bool)
        and source_alloc.max_nodes > 0
    ):
        base_max_nodes = source_alloc.max_nodes
    else:
        base_max_nodes = 1
    max_nodes = max(1, base_max_nodes)
    if test_policy is not None:
        max_nodes = min(max_nodes, test_policy.max_nodes)
    max_nodes = max(1, max_nodes)

    max_gpus = shape_gpu_count
    max_cpus = shape_cpus
    max_mem = shape_memory
    if isinstance(source_profile, QueueProfile):
        max_gpus = min(max_gpus, source_profile.max_gpus_per_node)
        max_cpus = min(max_cpus, source_profile.max_cpus_per_node)
        max_mem = min(max_mem, source_profile.max_mem_mib_per_node)
    if test_policy is not None:
        max_gpus = min(max_gpus, test_policy.max_gpus_per_node)
        max_cpus = min(max_cpus, test_policy.max_cpus_per_node)
        max_mem = min(max_mem, test_policy.max_mem_mib_per_node)
    max_gpus = max(0, max_gpus)
    max_cpus = max(1, max_cpus)
    max_mem = max(1, max_mem)
    effective_shape_cpus = max_cpus
    effective_shape_gpus = max_gpus
    effective_shape_mem = max_mem

    override_limits = {
        "nodes": max_nodes,
        "gpus-per-node": max_gpus,
        "cpus-per-node": max_cpus,
        "mem-per-node": max_mem,
    }
    for key, limit in override_limits.items():
        value = overrides.get(key)
        if (
            isinstance(value, int)
            and not isinstance(value, bool)
            and value > limit
        ):
            raise PlanInvalid(f"override {key!r} is out of range")

    observed_limit = _shape_int(
        inventory_row.get("time_limit_minutes"), minimum=1
    )
    if inventory_row.get("time_limit_unlimited") is True:
        observed_limit = None
    time_bounds: list[int] = []
    if observed_limit is not None:
        time_bounds.append(observed_limit)
    if isinstance(source_profile, QueueProfile):
        time_bounds.append(source_profile.max_time_minutes)
    if test_policy is not None:
        time_bounds.append(test_policy.max_time_minutes)
    if time_bounds:
        max_time = min(time_bounds)
    else:
        max_time = 60
        blocking.append("time_limit_unknown")
        questions.append(
            f"partition {partition} does not advertise a bounded time limit; "
            "confirm the queue max-time budget"
        )
    max_time = max(1, max_time)
    if walltime_minutes is not None:
        if walltime_minutes > max_time:
            raise PlanInvalid(
                "requested duration exceeds the permitted queue bounds"
            )
        default_time = walltime_minutes
    elif isinstance(source_profile, QueueProfile):
        default_time = min(source_profile.default_time_minutes, max_time)
    else:
        default_time = min(10, max_time)
    default_time = max(1, default_time)

    # --- resource pool ------------------------------------------------------
    pool_name: str | None = None
    pool_raw: dict[str, object] | None = None
    if source_policy.resource_pool is not None:
        pool_name = source_policy.resource_pool
        pool_obj = snapshot.pools.get(pool_name)
        if pool_obj is None:
            blocking.append("resource_pool_missing")
            questions.append(
                f"source resource pool {pool_name!r} is not present in the policy snapshot"
            )
        else:
            pool_raw = _resource_pool_to_raw(pool_obj)
        annotations.append(f"inherited resource-pool {pool_name!r} from source target")
    else:
        proposed_pool = f"{name}-pool"
        if proposed_pool in snapshot.pools:
            proposed_pool = f"{name}-draft-pool"
        pool_name = proposed_pool
        pool_raw = {
            "max-active-jobs": 1,
            "max-total-nodes": max_nodes,
            "max-total-gpus": max_nodes * max_gpus,
            "max-total-cpus": max_nodes * max_cpus,
            "max-total-memory": f"{max_nodes * max_mem}M",
            "max-submissions-per-minute": 10,
            "max-inspections-per-minute": 30,
            "max-tests-per-minute": 4,
        }
        operator_unresolved.append("resource_pool_budget_proposed")
        annotations.append(
            f"proposed resource-pool {pool_name!r}; operator must confirm aggregate budget"
        )
    cluster_id = source_policy.cluster_id
    if cluster_id is not None:
        annotations.append(f"inherited cluster_id {cluster_id!r} from source target")

    # --- association selection ---------------------------------------------
    placeholder_assoc = Association(
        account="UNRESOLVED-ACCOUNT",
        use_site_account=False,
        qos="UNRESOLVED-QOS",
        use_site_qos=False,
    )
    chosen_assoc: Association
    association_source = "unresolved"
    if association_arg is not None:
        if test_policy is not None and not _association_allowed_by_test_policy(
            test_policy, association_arg
        ):
            raise _denied("association is not approved for this partition")
        chosen_assoc = association_arg
        if association_confirmed:
            association_source = "client-proposed-operator-confirmed"
            association_lines.append(
                "association=client-proposed; explicitly confirmed by operator"
            )
            association_lines.append(
                "association_source=client-proposed-operator-confirmed"
            )
        else:
            association_source = "client-proposed"
            association_lines.append(
                "association=client-proposed; operator confirmation required"
            )
            association_lines.append("association_source=client-proposed")
            blocking.append("association_operator_confirmation_required")
            questions.append(
                "confirm the client-proposed account/QoS association before export or install"
            )
            annotations.append(
                "unresolved: client-proposed association awaits operator confirmation"
            )
        association_lines.append(
            "association rechecked against the test policy at probe time"
        )
        if test_policy is None:
            association_lines.append(
                "association_test_policy=absent (no queue test policy configured)"
            )
    elif association_candidates:
        if len(association_candidates) == 1:
            account, qos = association_candidates[0]
            chosen_assoc = Association(
                account=account,
                use_site_account=False,
                qos=qos,
                use_site_qos=False,
            )
            association_source = association_provenance or "unresolved"
            association_lines.append(f"association_source={association_source}")
            if own_association_unavailable:
                association_lines.append(
                    "own_associations=unavailable; using the unique approved candidate"
                )
            association_lines.append(f"association={account}/{qos}")
        else:
            chosen_assoc = placeholder_assoc
            association_source = association_provenance or "unresolved"
            blocking.append("ambiguous_association")
            association_lines.append(
                f"association_source={association_source}; multiple approved "
                f"candidates ({len(association_candidates)}) require operator choice"
            )
            if own_association_unavailable:
                association_lines.append(
                    "own_associations=unavailable; no billing choice fabricated"
                )
            for account, qos in association_candidates[:8]:
                association_lines.append(f"candidate={account}/{qos}")
            questions.append(
                "multiple approved account/QoS combinations remain; choose one explicitly"
            )
    else:
        chosen_assoc = placeholder_assoc
        association_source = "unresolved"
        blocking.append("missing_association")
        association_lines.append(
            "association_source=unresolved; no approved or observed association"
        )
        if own_association_unavailable:
            association_lines.append(
                "own_associations=unavailable; no billing choice fabricated"
            )
        questions.append(
            "provide an approved account and QoS pair (or explicit site-default selection)"
        )
    if chosen_assoc is placeholder_assoc:
        association_lines.append(
            "association_placeholder=UNRESOLVED-ACCOUNT/UNRESOLVED-QOS (not deployable)"
        )
    elif chosen_assoc.use_site_account or chosen_assoc.use_site_qos:
        association_lines.append(
            "association_site_default=explicit; operator verification required"
        )

    # --- stage mapping / representation ------------------------------------
    source_slurm = source_target_config.slurm
    source_sbatch_options = (
        source_slurm.sbatch.options if source_slurm is not None else {}
    )
    source_srun_options = (
        source_slurm.srun.options if source_slurm is not None else {}
    )
    source_sbatch_map = (
        source_slurm.sbatch.mapping if source_slurm is not None else {}
    )
    source_srun_map = (
        source_slurm.srun.mapping if source_slurm is not None else {}
    )
    sbatch_options_clean = _clean_stage_options(source_sbatch_options)
    srun_options_clean = _clean_stage_options(source_srun_options)
    if not sbatch_options_clean:
        sbatch_options_clean = {"ntasks-per-node": 1}
    if not srun_options_clean:
        srun_options_clean = {"ntasks-per-node": 1}
    cleaned_sbatch_map = _clean_stage_mapping(source_sbatch_map)
    cleaned_srun_map = _clean_stage_mapping(source_srun_map)
    mapping_representation: str | None = None
    if effective_shape_gpus > 0:
        preferred = cleaned_sbatch_map.get("gpus-per-node")
        if preferred not in ("gres", "gpus-per-node"):
            preferred = "gres"
        if (
            previous_evidence is not None
            and previous_mapping in ("gres", "gpus-per-node")
            and _is_gpu_representation_rejection(previous_evidence)
        ):
            alternate = "gpus-per-node" if previous_mapping == "gres" else "gres"
            if alternate != previous_mapping:
                mapping_representation = alternate
                annotations.append(
                    "proposed: switched GPU representation after previous scheduler "
                    f"rejection ({previous_mapping} -> {alternate}) within policy"
                )
            else:
                mapping_representation = preferred
        else:
            mapping_representation = preferred
    else:
        annotations.append("observed: CPU-only shape; no GPU mapping is emitted")
    # Candidate validation resolves the default plan (nodes = 1), the
    # canonical two-node plan when permitted, and any preview nodes override.
    planned_node_counts = {1}
    if max_nodes >= 2:
        planned_node_counts.add(2)
    override_nodes = overrides.get("nodes")
    if (
        isinstance(override_nodes, int)
        and not isinstance(override_nodes, bool)
        and override_nodes > 0
    ):
        planned_node_counts.add(override_nodes)
    sbatch_map: dict[str, str] = {"nodes": "nodes"}
    if _default_cpus_mapping_allowed(
        sbatch_options_clean, planned_node_counts=planned_node_counts
    ):
        sbatch_map["cpus-per-node"] = "cpus-per-task"
    sbatch_map["memory-per-node"] = "mem"
    for key, value in cleaned_sbatch_map.items():
        if key == "gpus-per-node":
            continue
        sbatch_map[key] = value
    if mapping_representation is not None:
        sbatch_map["gpus-per-node"] = mapping_representation
    srun_map: dict[str, str] = {"nodes": "nodes"}
    if _default_cpus_mapping_allowed(
        srun_options_clean, planned_node_counts=planned_node_counts
    ):
        srun_map["cpus-per-node"] = "cpus-per-task"
    for key, value in cleaned_srun_map.items():
        srun_map[key] = value

    # --- paths / roots (distinct and collision-checked) --------------------
    existing_paths: dict[str, str] = {}
    for tname, tconf in snapshot.config.targets.items():
        if tname == source_target:
            continue
        candidates = {
            "home_base": tconf.home_base,
            "container.storage_root": (
                tconf.container.storage_root if tconf.container is not None else None
            ),
            "container.host_home": (
                tconf.container.host_home if tconf.container is not None else None
            ),
            "bundle.deploy_dir": (
                tconf.bundle.deploy_dir if tconf.bundle is not None else None
            ),
        }
        for field_name, value in candidates.items():
            if isinstance(value, str) and value:
                existing_paths[value] = tname

    def _path_overlaps(candidate: str, existing: str) -> bool:
        candidate_n = candidate.rstrip("/") or "/"
        existing_n = existing.rstrip("/") or "/"
        if candidate_n == existing_n:
            return True
        if candidate_n == "/":
            return existing_n.startswith("/")
        if existing_n == "/":
            return candidate_n.startswith("/")
        return (
            candidate_n.startswith(existing_n + "/")
            or existing_n.startswith(candidate_n + "/")
        )

    def _distinct_path(value: str | None, field_name: str) -> str | None:
        if not isinstance(value, str) or not value:
            return None
        proposed = f"{value.rstrip('/')}/{name}"
        collides = any(
            _path_overlaps(proposed, existing)
            for existing in existing_paths
        )
        if collides:
            operator_unresolved.append(f"path_collision:{field_name}")
            questions.append(
                f"derived {field_name} path collides with another target; choose a unique path"
            )
            annotations.append(
                f"unresolved: {field_name} path collision with another target"
            )
        return proposed

    source_container = source_target_config.container
    source_bundle = source_target_config.bundle
    home_base_real = _distinct_path(source_target_config.home_base, "home_base")
    storage_root_real = _distinct_path(
        source_container.storage_root if source_container is not None else None,
        "container.storage_root",
    )
    host_home_real = _distinct_path(
        source_container.host_home if source_container is not None else None,
        "container.host_home",
    )
    deploy_dir_real = _distinct_path(
        source_bundle.deploy_dir if source_bundle is not None else None,
        "bundle.deploy_dir",
    )

    # --- selected environment metadata -------------------------------------
    meta_envs = queue_metadata.get("environments")
    meta_envs_map = (
        dict(meta_envs) if isinstance(meta_envs, Mapping) else {}
    )
    selected_meta_env: str | None = environment_name
    if selected_meta_env is None:
        default_meta_env = queue_metadata.get("default_environment")
        if isinstance(default_meta_env, str) and default_meta_env in meta_envs_map:
            selected_meta_env = default_meta_env
        elif len(meta_envs_map) == 1:
            selected_meta_env = next(iter(meta_envs_map))
    selected_meta: Mapping[str, object] = {}
    if selected_meta_env is not None:
        raw_meta = meta_envs_map.get(selected_meta_env)
        if isinstance(raw_meta, Mapping):
            selected_meta = raw_meta

    # --- target recipe (selected source environment) -----------------------
    recipes = getattr(source_target_config, "environment_recipes", {}) or {}
    source_recipe = (
        recipes.get(selected_meta_env)
        if selected_meta_env is not None
        else recipes.get("default")
    )
    selected_env = (
        source_profile.environments.get(selected_meta_env)
        if isinstance(source_profile, QueueProfile) and selected_meta_env is not None
        else None
    )
    recipe_real: dict[str, object] = {}
    if selected_env is not None:
        if selected_env.image:
            recipe_real["image"] = selected_env.image
        recipe_real["gpus"] = list(selected_env.gpus)
        if selected_env.sandbox or (
            source_container is not None and source_container.sandbox
        ):
            recipe_real["sandbox"] = selected_env.sandbox
        if selected_env.build_location != "login" or (
            source_container is not None
            and source_container.build_location != "login"
        ):
            recipe_real["build-location"] = selected_env.build_location
        if selected_env.architecture is not None:
            recipe_real["architecture"] = selected_env.architecture
        if selected_env.container_user is not None:
            recipe_real["container_user"] = selected_env.container_user
        if selected_env.root_mode is not None:
            recipe_real["root_mode"] = selected_env.root_mode
        if selected_env.build_revision is not None and (
            selected_env.build_revision != "0"
            or "build_revision" in selected_env.defaults_origin
        ):
            recipe_real["build-revision"] = selected_env.build_revision
    elif source_recipe is not None:
        for attr, key in (
            ("image", "image"),
            ("gpus", "gpus"),
            ("sandbox", "sandbox"),
            ("build_location", "build-location"),
            ("architecture", "architecture"),
            ("container_user", "container_user"),
            ("root_mode", "root_mode"),
            ("clean_image", "clean-image"),
            ("image_digest", "image-digest"),
            ("build_revision", "build-revision"),
        ):
            value = getattr(source_recipe, attr, None)
            if value is not None:
                recipe_real[key] = list(value) if isinstance(value, tuple) else value
    else:
        if source_container is not None:
            if source_container.image:
                recipe_real["image"] = source_container.image
            if source_container.gpus:
                recipe_real["gpus"] = list(source_container.gpus)
            if source_container.sandbox:
                recipe_real["sandbox"] = True
            if source_container.build_location != "login":
                recipe_real["build-location"] = source_container.build_location
        arch = selected_meta.get("architecture")
        if isinstance(arch, str) and arch:
            recipe_real["architecture"] = arch
        build_revision = selected_meta.get("recipe_build_revision")
        if isinstance(build_revision, str) and build_revision != "0":
            recipe_real["build-revision"] = build_revision
    if effective_shape_gpus == 0:
        recipe_real["gpus"] = []
    effective_root_mode = (
        selected_env.root_mode
        if selected_env is not None and selected_env.root_mode is not None
        else (
            source_recipe.root_mode
            if source_recipe is not None
            and source_recipe.root_mode is not None
            else source_target_config.root_mode
        )
    )
    if effective_root_mode == "clean":
        recipe_real.pop("image", None)
        recipe_real.pop("build-location", None)
        recipe_real["root_mode"] = "clean"
        clean_image_value = None
        digest_value = None
        if selected_env is not None:
            clean_image_value = selected_env.clean_image
            digest_value = selected_env.image_digest
        elif source_recipe is not None:
            clean_image_value = getattr(source_recipe, "clean_image", None)
            digest_value = getattr(source_recipe, "image_digest", None)
        if not isinstance(digest_value, str):
            digest_value = selected_meta.get("image_digest")
        if (
            (not clean_image_value or not isinstance(digest_value, str))
            and selected_meta_env is not None
            and isinstance(source_profile, QueueProfile)
        ):
            source_env = source_profile.environments.get(selected_meta_env)
            if source_env is not None:
                clean_image_value = clean_image_value or source_env.clean_image
                digest_value = source_env.image_digest or digest_value
        has_clean_image = isinstance(clean_image_value, str) and bool(
            clean_image_value
        )
        has_digest = isinstance(digest_value, str) and bool(digest_value)
        if has_clean_image and has_digest:
            # Explicit operator clean image (may differ from the fakeroot
            # image) takes precedence over derived clean mode.
            recipe_real["clean-image"] = clean_image_value
            recipe_real["image-digest"] = digest_value
        elif has_clean_image or has_digest:
            blocking.append("clean_artifact_required")
            questions.append(
                "clean root_mode requires an operator-approved clean-image and "
                "digest, or neither for a derived clean image"
            )
            clean_image_value = clean_image_value or "/REDACTED/clean-image.sif"
            digest_value = digest_value or ("sha256:" + "0" * 64)
            recipe_real["clean-image"] = clean_image_value
            recipe_real["image-digest"] = digest_value
        else:
            # Both clean artifact keys are absent: derived clean mode snapshots
            # the fakeroot generation's shared sandbox/template.
            recipe_real.pop("clean-image", None)
            recipe_real.pop("image-digest", None)
    else:
        recipe_real.pop("clean-image", None)
        recipe_real.pop("image-digest", None)
    if "image" not in recipe_real and recipe_real.get("root_mode") != "clean":
        blocking.append("environment_image_required")
        annotations.append(
            "unresolved: source container has no image; operator must supply one"
        )
        recipe_real["image"] = "docker://REDACTED_IMAGE"
    if source_container is None:
        blocking.append("container_runtime_required")
        annotations.append(
            "unresolved: source target has no container.runtime/storage-root; "
            "operator must add [container] before running jobs"
        )
    clean_image_real = recipe_real.get("clean-image")

    # --- local environment defaults ----------------------------------------
    environment_table: dict[str, object] = {}
    if selected_meta:
        nodes_meta = _shape_int(selected_meta.get("nodes"), minimum=1)
        gpus_meta = _shape_int(selected_meta.get("gpus_per_node"), minimum=1)
        cpus_meta = _shape_int(selected_meta.get("cpus_per_node"), minimum=1)
        mem_meta = _shape_int(selected_meta.get("mem_per_node_mib"), minimum=1)
        wall_meta = _shape_int(selected_meta.get("walltime_minutes"), minimum=1)
        if nodes_meta is not None:
            nodes_meta = min(nodes_meta, max_nodes)
        if gpus_meta is not None:
            gpus_meta = min(gpus_meta, max_gpus) if max_gpus > 0 else None
        if cpus_meta is not None:
            cpus_meta = min(cpus_meta, max_cpus)
        if mem_meta is not None:
            mem_meta = min(mem_meta, max_mem)
        if wall_meta is not None:
            wall_meta = min(wall_meta, max_time)
        if nodes_meta and nodes_meta > 1 and (
            gpus_meta is not None or cpus_meta is not None or mem_meta is not None
        ):
            gpus_meta = cpus_meta = mem_meta = None
        if nodes_meta is not None:
            environment_table["nodes"] = nodes_meta
        if gpus_meta is not None:
            environment_table["gpus-per-node"] = gpus_meta
        if cpus_meta is not None:
            environment_table["cpus-per-node"] = cpus_meta
        if mem_meta is not None:
            environment_table["mem-per-node"] = f"{mem_meta}M"
        if wall_meta is not None:
            environment_table["walltime"] = format_duration_minutes(
                min(wall_meta, max_time)
            )
    if effective_shape_gpus == 0:
        environment_table["gpus"] = []
    if walltime_minutes is not None and "walltime" not in environment_table:
        environment_table["walltime"] = format_duration_minutes(walltime_minutes)

    # --- route/transport and redaction -------------------------------------
    transport = source_target_config.transport
    credential_fields = (
        "client_key",
        "client_public_key",
        "agent_path",
        "client_key_sha256",
        "known_hosts",
        "host_key_sha256",
        "route_host_key_sha256",
    )
    cred_full: dict[str, object] = {}
    cred_public: dict[str, object] = {}
    for field_name in credential_fields:
        value = getattr(source_target_config, field_name)
        if isinstance(value, str) and value:
            cred_full[field_name] = value
            cred_public[field_name] = _REDACTED_PLACEHOLDERS[field_name]
            if field_name not in redaction_markers:
                redaction_markers.append(field_name)
    if source_target_config.host_key_algorithms:
        algos = list(source_target_config.host_key_algorithms)
        cred_full["host_key_algorithms"] = algos
        cred_public["host_key_algorithms"] = algos
    if source_target_config.host_key_check != "off":
        cred_full["host_key_check"] = source_target_config.host_key_check
        cred_public["host_key_check"] = source_target_config.host_key_check
    if (
        source_target_config.provision_command
        or source_target_config.close_command
        or source_target_config.connect_command
    ):
        operator_unresolved.append("provision_commands_omitted")
        annotations.append(
            "unresolved: source provision/close/connect commands were not copied; "
            "operator must re-add reviewed commands"
        )
    queue_hooks = (
        isinstance(source_profile, QueueProfile)
        and (
            bool(source_profile.provision_env.login)
            or bool(source_profile.provision_env.compute)
        )
    )
    if (source_bundle is not None and source_bundle.provision_env) or queue_hooks:
        if "provision_env_omitted" not in operator_unresolved:
            operator_unresolved.append("provision_env_omitted")
        annotations.append(
            "unresolved: raw provision-env hooks were not copied; operator must review"
        )

    protected_roots: dict[str, tuple[str | None, str]] = {
        "home_base": (home_base_real, "/REDACTED/home_base"),
        "storage_root": (storage_root_real, "/REDACTED/storage-root"),
        "host_home": (host_home_real, "/REDACTED/host-home"),
        "deploy_dir": (deploy_dir_real, "/REDACTED/deploy-dir"),
        "clean_image": (
            None if clean_image_real is None else str(clean_image_real),
            "/REDACTED/clean-image.sif",
        ),
    }
    for marker, (real_value, _placeholder) in protected_roots.items():
        if real_value is not None and marker not in redaction_markers:
            redaction_markers.append(marker)

    def _root_scalars(public: bool) -> list[tuple[str, object]]:
        cred = cred_public if public else cred_full
        items: list[tuple[str, object]] = []
        if transport.kind == "direct":
            items.append(("transport", "direct"))
        else:
            items.append(("ssh_targets", list(transport.ssh_targets)))
            if transport.proxy_jump:
                items.append(("proxy_jump", transport.proxy_jump))
        items.append(("remote_host", transport.remote_host))
        items.append(("remote_port", transport.remote_port))
        items.append(("user", source_target_config.user))
        if source_target_config.container_user is not None:
            items.append(("container_user", source_target_config.container_user))
        for key in (
            "client_key",
            "client_public_key",
            "agent_path",
            "client_key_sha256",
            "known_hosts",
            "host_key_sha256",
            "route_host_key_sha256",
            "host_key_algorithms",
            "host_key_check",
        ):
            if key in cred:
                items.append((key, cred[key]))
        for key in ("job_transport", "sharing", "auto_connect", "clean_home"):
            value = getattr(source_target_config, key)
            if key == "sharing" and value == "unknown":
                continue
            if key == "auto_connect" and not value:
                continue
            if key == "clean_home" and value is None:
                continue
            items.append((key, value))
        if source_target_config.root_mode != "fakeroot":
            items.append(("root_mode", source_target_config.root_mode))
        if home_base_real is not None:
            items.append(
                (
                    "home_base",
                    protected_roots["home_base"][1] if public else home_base_real,
                )
            )
        if source_target_config.connect_mode != "shared":
            items.append(("connect_mode", source_target_config.connect_mode))
        if source_target_config.provision_timeout != 900.0:
            items.append(("provision_timeout", source_target_config.provision_timeout))
        if source_target_config.connect_command_mode != "on_failure":
            items.append(
                ("connect_command_mode", source_target_config.connect_command_mode)
            )
        if source_target_config.interactive_auth:
            items.append(("interactive_auth", True))
        if source_target_config.route_control != "client":
            items.append(("route_control", source_target_config.route_control))
        if source_target_config.agent:
            items.append(
                (
                    "agent",
                    [
                        {"agent": agent_name, "model": model}
                        for agent_name, model in source_target_config.agent
                    ],
                )
            )
        if source_target_config.close_command_timeout != 120.0:
            items.append(
                (
                    "close_command_timeout",
                    source_target_config.close_command_timeout,
                )
            )
        if source_target_config.connect_command_timeout != 120.0:
            items.append(
                (
                    "connect_command_timeout",
                    source_target_config.connect_command_timeout,
                )
            )
        if source_target_config.connect_backoff_initial != 1.0:
            items.append(
                (
                    "connect_backoff_initial",
                    source_target_config.connect_backoff_initial,
                )
            )
        if source_target_config.connect_backoff_max != 60.0:
            items.append(
                (
                    "connect_backoff_max",
                    source_target_config.connect_backoff_max,
                )
            )
        if source_target_config.node_info:
            items.append(("node_info", list(source_target_config.node_info)))
        if cluster_id is not None:
            items.append(("cluster_id", cluster_id))
        return items

    bundle_full: dict[str, object] | None = None
    bundle_public: dict[str, object] | None = None
    if source_bundle is not None:
        bundle_full = {"source": source_bundle.source}
        bundle_public = {"source": source_bundle.source}
        if deploy_dir_real is not None:
            bundle_full["deploy-dir"] = deploy_dir_real
            bundle_public["deploy-dir"] = protected_roots["deploy_dir"][1]
        if source_bundle.auto_deploy is False:
            bundle_full["auto-deploy"] = False
            bundle_public["auto-deploy"] = False

    container_full: dict[str, object] | None = None
    container_public: dict[str, object] | None = None
    if source_container is not None:
        container_full = {"runtime": source_container.runtime}
        container_public = {"runtime": source_container.runtime}
        if storage_root_real is not None:
            container_full["storage-root"] = storage_root_real
            container_public["storage-root"] = protected_roots["storage_root"][1]
        if source_container.image:
            container_full["image"] = source_container.image
            container_public["image"] = source_container.image
        if source_container.gpus:
            container_full["gpus"] = list(source_container.gpus)
            container_public["gpus"] = list(source_container.gpus)
        if host_home_real is not None:
            container_full["host-home"] = host_home_real
            container_public["host-home"] = protected_roots["host_home"][1]
        if source_container.sandbox:
            container_full["sandbox"] = True
            container_public["sandbox"] = True
        if source_container.build_location != "login":
            container_full["build-location"] = source_container.build_location
            container_public["build-location"] = source_container.build_location
        if source_container.cpus is not None:
            container_full["cpus"] = source_container.cpus
            container_public["cpus"] = source_container.cpus
        if source_container.memory_mib is not None:
            container_full["memory"] = f"{source_container.memory_mib}M"
            container_public["memory"] = f"{source_container.memory_mib}M"

    node_table: dict[str, object] = {"cpus": effective_shape_cpus}
    if effective_shape_gpus > 0:
        node_table["gpus"] = effective_shape_gpus
    node_table["memory"] = f"{effective_shape_mem}M"
    queue_node_table: dict[str, object] = {
        "cpus": effective_shape_cpus,
        "gpus": effective_shape_gpus,
        "memory": f"{effective_shape_mem}M",
    }
    single_node = (
        "gpu-proportional" if effective_shape_gpus > 0 else "cpu-proportional"
    )
    multi_node = "full"
    alloc_source = (
        source_profile.allocation
        if isinstance(source_profile, QueueProfile)
        else source_alloc
    )
    if alloc_source is not None:
        if alloc_source.single_node is not None and (
            effective_shape_gpus > 0
            or alloc_source.single_node != "gpu-proportional"
        ):
            single_node = alloc_source.single_node
        if alloc_source.multi_node is not None:
            multi_node = alloc_source.multi_node
    if effective_shape_gpus == 0 and single_node == "gpu-proportional":
        single_node = "cpu-proportional"
    allocation_table: dict[str, object] = {
        "single-node": single_node,
        "multi-node": multi_node,
        "max-nodes": max_nodes,
    }

    inspect_table: dict[str, object] | None = None
    if source_policy.inspect is not None:
        inspect_table = {
            "operations": sorted(source_policy.inspect.operations),
            "fields": sorted(source_policy.inspect.fields),
            "timeout-seconds": source_policy.inspect.timeout_seconds,
            "max-output-bytes": source_policy.inspect.max_output_bytes,
            "cache-seconds": source_policy.inspect.cache_seconds,
        }
        if (
            source_policy.inspect.accounting_lookback_seconds
            != DEFAULT_ACCOUNTING_LOOKBACK_SECONDS
        ):
            inspect_table["accounting-lookback-seconds"] = (
                source_policy.inspect.accounting_lookback_seconds
            )
        annotations.append("inherited inspect policy from source target")
    if selected_env is not None:
        annotations.append(
            f"inherited source environment '{selected_meta_env}' as target recipe "
            "'default'; queue-local environment inherits it"
        )
    elif source_recipe is not None:
        annotations.append(
            f"inherited target recipe '{selected_meta_env or 'default'}' from source "
            "target; queue-local environment inherits it"
        )
    else:
        annotations.append(
            "proposed target recipe 'default'; queue-local environment inherits it"
        )

    queue_alias = source_queue
    slurm_scalars: list[tuple[str, object]] = [
        ("resource-pool", pool_name),
        ("default-queue", queue_alias),
    ]
    queue_table: list[tuple[str, object]] = [("partition", partition)]
    if chosen_assoc.use_site_account:
        queue_table.append(("use-site-account", True))
    else:
        queue_table.append(("account", chosen_assoc.account))
    if chosen_assoc.use_site_qos:
        queue_table.append(("use-site-qos", True))
    else:
        queue_table.append(("qos", chosen_assoc.qos))
    queue_table.extend(
        [
            ("default-environment", "default"),
            ("default-time", format_duration_minutes(default_time)),
        ]
    )
    # Conservative caps derived from the observed shape, source queue policy
    # and any test-policy restriction stay explicit (pinned) in the draft.
    queue_limits_table: dict[str, object] = {
        "nodes": max_nodes,
        "time": format_duration_minutes(max_time),
        "gpus-per-node": max_gpus,
        "cpus-per-node": max_cpus,
        "mem-per-node": f"{max_mem}M",
    }
    queue_test_table: dict[str, object] | None = None
    if test_policy is not None:
        queue_test_table = _test_policy_to_raw(test_policy)
    queue_placement_table: dict[str, object] | None = None
    if isinstance(source_profile, QueueProfile):
        placement_policy = source_profile.placement
        placement_mode = getattr(placement_policy, "mode", "allow")
        placement_table: dict[str, object] = {}
        if placement_policy.allowed_constraints is not None:
            placement_table["allowed-constraints"] = list(
                placement_policy.allowed_constraints
            )
        if placement_policy.nodelist_nodes is not None:
            placement_table["nodelist-nodes"] = list(
                placement_policy.nodelist_nodes
            )
        if placement_policy.excludable_nodes is not None:
            placement_table["excludable-nodes"] = list(
                placement_policy.excludable_nodes
            )
        if placement_mode != "allow" or placement_table:
            queue_placement_table = {
                "mode": placement_mode,
                **placement_table,
            }
            annotations.append(
                "inherited queue placement policy from source queue"
            )

    # --- non-submittable / pending trust status ----------------------------
    meta_can_submit = queue_metadata.get("can_submit")
    meta_runnable = queue_metadata.get("runnable")
    client_policy = _client_policy_for(snapshot, principal)
    granted_envs = queue_environments_granted(client_policy, source_target, source_queue)
    non_submittable = (
        is_stub
        or not granted_envs
        or meta_can_submit is False
        or meta_runnable is False
    )
    trust_status = "pending"
    if non_submittable:
        reason = (
            "stub_partition_not_runnable" if is_stub else "discovery_only_source"
        )
        if reason not in operator_unresolved:
            operator_unresolved.append(reason)
        annotations.append(
            "pending: partition is not currently submittable; no install, submission or "
            "submission ACL grant is proposed"
        )
    annotations.append(
        "pending trust: deployment host pin omitted; operator enrollment required"
    )

    # --- render artifacts ---------------------------------------------------
    annotations.insert(
        0,
        f"observed: node shape from authorized inventory at {observed_at} (partition {partition})",
    )
    if (
        source_container is not None
        or source_bundle is not None
        or source_slurm is not None
    ):
        annotations.insert(
            1,
            f"inherited: compatible route/transport/stages and runtime from source target {source_target}",
        )
    annotations.append(
        "proposed: queue caps and default-time are candidates; operator must confirm budget"
    )
    annotations.append(
        "proposed: queue-local environment 'default' inherits target recipe defaults and omits host pin (pending trust)"
    )
    annotations.append(
        "not included: host hooks, credentials, deployment pins; apply separately after operator review"
    )

    proposed_lines.append(
        f"target={name} queue_alias={queue_alias} partition={partition} source_queue={source_queue}"
    )
    proposed_lines.append(
        f"node cpus={shape_cpus} gpus={shape_gpu_count} memory_mib={shape_memory}"
    )
    proposed_lines.append(
        "queue limits: nodes={} gpus-per-node={} cpus-per-node={} "
        "mem-per-node={}M time={} default-time={}".format(
            max_nodes,
            max_gpus,
            max_cpus,
            max_mem,
            format_duration_minutes(max_time),
            format_duration_minutes(default_time),
        )
    )
    proposed_lines.append(
        f"queue-local environment: default (inherits target recipe default; host pin pending)"
    )
    proposed_lines.append(
        f"request spec: overrides={dict(sorted(overrides.items()))} walltime={walltime}"
    )
    if mapping_representation is not None:
        proposed_lines.append(f"gpu representation: {mapping_representation}")
    observed_lines.append(
        "requested cpus={} gpus={} memory_mib={} mode={}".format(
            overrides.get("cpus-per-node", "auto"),
            overrides.get("gpus-per-node", "auto"),
            overrides.get("mem-per-node", "auto"),
            overrides.get("mode", "auto"),
        )
    )

    redaction_markers = sorted(set(redaction_markers))
    public_recipe = dict(recipe_real)
    full_recipe = dict(recipe_real)
    if "clean-image" in full_recipe:
        public_recipe["clean-image"] = protected_roots["clean_image"][1]
    pool_in_fragment = source_policy.resource_pool is None
    unresolved_public = (
        blocking
        + operator_unresolved
        + [f"redacted:{m}" for m in redaction_markers]
    )
    source_rev = _source_revision_for(source_target_config, source_policy)
    public_fragment = _render_v2_target_fragment(
        name,
        root_scalars=_root_scalars(True),
        bundle_table=bundle_public,
        container_table=container_public,
        node_table=node_table,
        allocation_table=allocation_table,
        slurm_scalars=slurm_scalars,
        sbatch_options=sbatch_options_clean,
        sbatch_map=sbatch_map,
        srun_options=srun_options_clean,
        srun_map=srun_map,
        inspect_table=inspect_table,
        recipe_name="default",
        recipe_table=public_recipe,
        queue_alias=queue_alias,
        queue_table=queue_table,
        queue_limits_table=queue_limits_table,
        queue_node_table=queue_node_table,
        queue_test_table=queue_test_table,
        queue_placement_table=queue_placement_table,
        environment_name="default",
        environment_table=environment_table,
        pending_trust=True,
        pool_name=pool_name if pool_in_fragment else None,
        pool_table=pool_raw if pool_in_fragment else None,
        annotations=annotations,
        redaction_markers=redaction_markers,
        unresolved=unresolved_public,
        source_target=source_target,
        source_revision=source_rev,
    )
    full_fragment = _render_v2_target_fragment(
        name,
        root_scalars=_root_scalars(False),
        bundle_table=bundle_full,
        container_table=container_full,
        node_table=node_table,
        allocation_table=allocation_table,
        slurm_scalars=slurm_scalars,
        sbatch_options=sbatch_options_clean,
        sbatch_map=sbatch_map,
        srun_options=srun_options_clean,
        srun_map=srun_map,
        inspect_table=inspect_table,
        recipe_name="default",
        recipe_table=full_recipe,
        queue_alias=queue_alias,
        queue_table=queue_table,
        queue_limits_table=queue_limits_table,
        queue_node_table=queue_node_table,
        queue_test_table=queue_test_table,
        queue_placement_table=queue_placement_table,
        environment_name="default",
        environment_table=environment_table,
        pending_trust=True,
        pool_name=pool_name if pool_in_fragment else None,
        pool_table=pool_raw if pool_in_fragment else None,
        annotations=annotations,
        redaction_markers=[],
        unresolved=blocking + operator_unresolved,
        source_target=source_target,
        source_revision=source_rev,
    )
    acl_patch = _render_v2_acl_patch(
        principal=principal,
        target_name=name,
        queue_alias=queue_alias,
        environment_name="default",
        non_submittable=non_submittable,
        source_client=source_client,
    )
    policy_revision = str(snapshot.revision)
    digest_payload = {
        "source_target": source_target,
        "source_queue": source_queue,
        "partition": partition,
        "name": name,
        "queue_alias": queue_alias,
        "config_version": 2,
        "candidate_environment": "default",
        "trust_status": trust_status,
        "observed_at": observed_at,
        "source_revision": source_rev,
        "policy_revision": policy_revision,
        "overrides": dict(sorted(overrides.items())),
        "walltime": walltime,
        "walltime_minutes": walltime_minutes,
        "association": _association_to_dict(chosen_assoc),
        "association_source": association_source,
        "association_confirmed": bool(
            association_arg is not None and association_confirmed
        ),
        "mapping_representation": mapping_representation,
        "full_fragment": full_fragment,
        "fragment_public_digest": None,
        "queue_profile_fragment": None,
        "pool_name": pool_name,
        "pool_raw": pool_raw,
    }
    digest_payload["fragment_public_digest"] = _sha256_text(public_fragment)
    digest = _digest_value(digest_payload)
    unresolved_all = (
        blocking
        + operator_unresolved
        + [f"redacted:{m}" for m in redaction_markers]
    )
    report_data: dict[str, object] = {
        "source_target": source_target,
        "partition": partition,
        "name": name,
        "queue_alias": queue_alias,
        "observed_at": observed_at,
        "source_revision": source_rev,
        "policy_revision": policy_revision,
        "digest": digest,
        "redaction_markers": redaction_markers,
        "unresolved": unresolved_all,
        "observed_lines": observed_lines,
        "annotations": annotations,
        "proposed_lines": proposed_lines,
        "association_lines": association_lines,
        "validation_lines": validation_lines,
        "questions": questions,
        "untested_shapes": (),
        "trust_status": trust_status,
    }
    return {
        "target_name": name,
        "source_target": source_target,
        "source_queue": source_queue,
        "config_version": 2,
        "candidate_environment": "default",
        "queue_alias": queue_alias,
        "partition": partition,
        "fragment_public": public_fragment,
        "fragment_public_digest": _sha256_text(public_fragment),
        "fragment_full": full_fragment,
        "queue_profile_fragment": None,
        "acl_patch": acl_patch,
        "redaction_markers": redaction_markers,
        "blocking_unresolved": blocking,
        "operator_unresolved": operator_unresolved,
        "unresolved": unresolved_all,
        "report_data": report_data,
        "digest": digest,
        "source_revision": source_rev,
        "policy_revision": policy_revision,
        "observed_at": observed_at,
        "association": _association_to_dict(chosen_assoc),
        "association_source": association_source,
        "association_confirmed": bool(
            association_arg is not None and association_confirmed
        ),
        "digest_payload": digest_payload,
        "mapping_representation": mapping_representation,
        "trust_status": trust_status,
        "spec": {
            "overrides": dict(sorted(overrides.items())),
            "walltime": walltime,
            "walltime_minutes": walltime_minutes,
        },
        "test_context": {
            "pool_name": pool_name,
            "pool_raw": pool_raw,
            "principal": principal,
            "cluster_id": cluster_id,
        },
        "validation_lines": validation_lines,
        "annotations": annotations,
    }


_KNOWN_DIAGNOSTIC_CODES = frozenset(
    {
        "scheduler_rejected",
        "timeout",
        "output_truncated",
        "sbatch_unavailable",
        "tool_path_invalid",
        "operator_action_required",
        "unsupported_capability",
        "unsupported_operation",
        "unsupported_kind",
        "unsupported_option",
        "invalid_request",
        "invalid_account",
        "unsupported_gres",
        "time_limit",
        "invalid_partition",
        "invalid_qos",
        "invalid_memory",
        "invalid_cpu",
        "missing_test_only",
        "test_only_required",
        "test_only_submitted_claim",
        "round_trip_mismatch",
        "round_trip_failed",
        "transport_unavailable",
        "invalid_constraints",
        "site_account_unresolved",
        "invalid_rendered_plan",
        "renderer_revision_mismatch",
        "invalid_plan_digest",
        "invalid_sbatch_argv",
        "forbidden_option",
        "invalid_sbatch_script",
        "request_too_large",
        "scheduler_warning",
    }
)


_DIAGNOSTIC_REJECTION_WORD = (
    r"(?:invalid|unsupported|unknown|unrecognized|unrecognised|bad|"
    r"malformed|illegal|exceed(?:s|ed)?|not\s+supported|not\s+available|"
    r"unavailable|not\s+allowed|not\s+permitted|denied|not\s+found|"
    r"does\s+not\s+exist|out\s+of\s+range)"
)
_BENIGN_SCHEDULER_OUTPUT_RE = re.compile(
    r"^(?:sbatch:\s*)?job\s+\S+\s+to\s+start\s+at(?:\s+[^\s]+)?"
    r"(?:\s+in\s+partition\s+[^\s]+)?[.,;:]*$"
    r"|^(?:sbatch:\s*)?job\s+validation\s+passed(?:\s+\(test-only\))?"
    r"[.,;:]*$"
    r"|^(?:sbatch:\s*)?submitted\s+batch\s+job\s+\d+[.,;:]*$"
)
_DIAGNOSTIC_PATTERNS = (
    (
        "invalid_account",
        re.compile(
            r"\binvalid\s+account\b|\baccount\b[^\n]{0,80}\b"
            + _DIAGNOSTIC_REJECTION_WORD
            + r"\b"
        ),
    ),
    (
        "unsupported_gres",
        re.compile(
            r"\b(?:invalid|unsupported|unknown|unrecognized|unrecognised|"
            r"bad|malformed|illegal)\s+(?:generic\s+resource|gres|gpus?|"
            r"-{1,2}gpus?)\b|\b(?:gres|gpus?)\b[^\n]{0,80}\b"
            + _DIAGNOSTIC_REJECTION_WORD
            + r"\b"
        ),
    ),
    (
        "time_limit",
        re.compile(
            r"\b(?:invalid|unsupported|unknown|unrecognized|unrecognised|"
            r"bad|malformed|illegal|exceed(?:s|ed)?|too\s+(?:long|high)|"
            r"error)\b[^\n]{0,40}\b(?:time[\s-]+limit|walltime)\b|"
            r"\b(?:time[\s-]+limit|walltime)\b[^\n]{0,80}\b"
            + _DIAGNOSTIC_REJECTION_WORD
            + r"\b"
        ),
    ),
    (
        "invalid_partition",
        re.compile(
            r"\binvalid\s+partition\b|\bpartition\b[^\n]{0,80}\b"
            + _DIAGNOSTIC_REJECTION_WORD
            + r"\b|\bunknown\s+partition\b"
        ),
    ),
    (
        "invalid_qos",
        re.compile(
            r"\binvalid\s+qos\b|\bqos\b[^\n]{0,80}\b"
            + _DIAGNOSTIC_REJECTION_WORD
            + r"\b"
        ),
    ),
    (
        "invalid_memory",
        re.compile(
            r"\b(?:invalid|unsupported|unknown|unrecognized|unrecognised|"
            r"bad|malformed|illegal)\s+(?:--)?(?:memory|mem)\b|"
            r"\b(?:memory|mem)\b[^\n]{0,80}\b"
            + _DIAGNOSTIC_REJECTION_WORD
            + r"\b"
        ),
    ),
    (
        "invalid_cpu",
        re.compile(
            r"\b(?:invalid|unsupported|unknown|unrecognized|unrecognised|"
            r"bad|malformed|illegal)\s+(?:--)?cpus?\b|"
            r"\bcpus?\b[^\n]{0,80}\b"
            + _DIAGNOSTIC_REJECTION_WORD
            + r"\b"
        ),
    ),
    (
        "unsupported_option",
        re.compile(
            r"\bunsupported\b|\bnot\s+supported\b|\binvalid\s+option\b"
        ),
    ),
    (
        "invalid_request",
        re.compile(r"\binvalid\b|\berror\b"),
    ),
    (
        "scheduler_warning",
        re.compile(r"\bwarning\b"),
    ),
)


def _classify_diagnostic(value: object) -> str | None:
    if not isinstance(value, str):
        return None
    text = _CONTROL_RE.sub("", value).strip()
    if not text:
        return None
    lowered = text.lower()
    if lowered in _KNOWN_DIAGNOSTIC_CODES:
        return lowered
    # Never classify documented scheduler success/estimate/ack lines, even
    # when a partition name contains words such as ``gpu`` or ``invalid``.
    if _BENIGN_SCHEDULER_OUTPUT_RE.fullmatch(lowered):
        return None
    # Topic words alone (``gpu``, ``partition``, ``account``, ``mem``) occur in
    # benign success/estimate text such as the Slurm timeout partition name.
    # Require an explicit rejection word in the line or adjacent to the topic.
    normalized = lowered.replace("_", " ")
    for category, pattern in _DIAGNOSTIC_PATTERNS:
        if pattern.search(normalized):
            return category
    return None


def _normalize_estimate_status(value: object) -> EstimateStatus:
    """Return a closed estimate-status token; never echo untrusted text."""
    if isinstance(value, str) and value in _ESTIMATE_STATUS_VALUES:
        return value  # type: ignore[return-value]
    return "unknown"


def _normalize_estimate_pair(
    record: Mapping[str, object],
) -> tuple[int | None, EstimateStatus]:
    """Normalize one test record's estimate epoch and status consistently."""
    epoch = _normalize_estimated_start(record.get("estimated_start"))
    status = _normalize_estimate_status(record.get("estimate_status"))
    if status == "parsed":
        if epoch is None:
            return None, "unparseable"
        return epoch, "parsed"
    if status in ("absent", "unparseable"):
        return None, status
    # ``unknown`` covers legacy records missing the field (the validated epoch
    # may still be preserved) and unrecognized/malformed status tokens.
    return epoch, "unknown"


def _sanitize_diagnostics(
    result: object, *, plan_digest: str
) -> tuple[tuple[Mapping[str, str], ...], int | None, EstimateStatus]:
    code_raw = _json_attr(result, "code", "")
    code_token = _safe_token(code_raw, default="")
    code = (
        code_token
        if code_token in _KNOWN_DIAGNOSTIC_CODES
        else _classify_diagnostic(code_token)
    )
    entries: list[dict[str, str]] = []
    if code and code not in ("ok", "test_passed"):
        entries.append({"code": code})
    estimated_start: int | None = None
    estimate_status: EstimateStatus = "unknown"
    estimate_candidate: tuple[int | None, EstimateStatus] | None = None
    estimate_captured = False
    records = _json_attr(result, "records", ())
    if isinstance(records, (list, tuple)):
        for record in list(records)[:8]:
            if not isinstance(record, Mapping):
                continue
            if not estimate_captured and (
                "estimated_start" in record or "estimate_status" in record
            ):
                pair = _normalize_estimate_pair(record)
                if estimate_candidate is None:
                    estimate_candidate = pair
                if pair[0] is not None or pair[1] != "unknown":
                    estimated_start, estimate_status = pair
                    estimate_captured = True
            if record.get("submitted") is True:
                entries.append({"code": "test_only_submitted_claim"})
            diagnostics_raw = record.get("diagnostics")
            if isinstance(diagnostics_raw, (list, tuple)):
                for line in list(diagnostics_raw)[:_MAX_DIAGNOSTIC_LINES]:
                    category = _classify_diagnostic(line)
                    if category is not None:
                        entries.append({"code": category})
            exit_status = record.get("exit_status")
            if (
                isinstance(exit_status, int)
                and not isinstance(exit_status, bool)
                and exit_status != 0
            ):
                entries.append({"exit_status": str(exit_status)})
    if not estimate_captured and estimate_candidate is not None:
        estimated_start, estimate_status = estimate_candidate
    seen: set[tuple[tuple[str, str], ...]] = set()
    unique: list[Mapping[str, str]] = []
    for entry in entries:
        key = tuple(sorted(entry.items()))
        if key in seen:
            continue
        seen.add(key)
        unique.append(MappingProxyType(entry))
    return tuple(unique), estimated_start, estimate_status


_PARSERLESS_TRANSPORT_STATUSES = frozenset(
    {"timeout", "unavailable", "unsupported", "truncated"}
)
#: Bundle-local rejection sentinel used for outcomes produced before a helper
#: parser ran (route failures, malformed responses, rejected payloads).
_TRANSPORT_PARSER_VERSION = "transport"


@lru_cache(maxsize=1)
def _expected_sbatch_parser_identity() -> str | None:
    """Return the shipped manifest's sbatch parser identity (single source)."""
    try:
        from .bundle import load_bundle_manifest

        manifest = load_bundle_manifest("computemcp-container")
    except Exception:
        return None
    value = manifest.parser_versions.get("sbatch")
    return value if isinstance(value, str) and value else None


def _is_transport_local_outcome(*, status: str, parser_version: object) -> bool:
    """Non-ok transport outcomes carry no sbatch parser output to attest."""
    if parser_version == _TRANSPORT_PARSER_VERSION and status != "ok":
        return True
    return (
        parser_version in (None, "")
        and status in _PARSERLESS_TRANSPORT_STATUSES
    )


def _map_remote_result(
    result: object,
    *,
    plan_digest: str,
    now: float,
    expected_parser_version: str | None = None,
    resources: Mapping[str, object] | None = None,
) -> SchedulerTestResult:
    status_raw = _json_attr(result, "status", None)
    status = status_raw if isinstance(status_raw, str) else "inconclusive"
    if expected_parser_version is not None:
        parser_version = _json_attr(result, "parser_version", None)
        if parser_version != expected_parser_version and not (
            _is_transport_local_outcome(
                status=status, parser_version=parser_version
            )
        ):
            return _test_result_from_code(
                status="unsupported",
                plan_digest=plan_digest,
                now=now,
                code="unsupported_capability",
                resources=resources,
            )
    diagnostics, estimated_start, estimate_status = _sanitize_diagnostics(
        result, plan_digest=plan_digest
    )
    if status == "ok":
        mapped = "passed"
    elif status == "rejected":
        mapped = "rejected"
    elif status == "unsupported":
        mapped = "unsupported"
    else:
        mapped = "inconclusive"
    if any(
        entry.get("code") == "test_only_submitted_claim" for entry in diagnostics
    ):
        mapped = "inconclusive"
    return SchedulerTestResult(
        status=mapped,  # type: ignore[arg-type]
        policy_valid=True,
        tested_at=_iso(now),
        plan_digest=plan_digest,
        diagnostics=diagnostics,
        estimated_start=estimated_start,
        estimate_status=estimate_status,
        nodes=_resource_nodes(resources),
        resources=resources,
    )


def _resource_nodes(resources: Mapping[str, object] | None) -> int | None:
    if not isinstance(resources, Mapping):
        return None
    nodes = resources.get("nodes")
    if isinstance(nodes, bool) or not isinstance(nodes, int) or nodes <= 0:
        return None
    return nodes


def _test_result_evidence(result: SchedulerTestResult) -> dict[str, object]:
    reason_code = ""
    for entry in result.diagnostics:
        value = entry.get("code")
        if isinstance(value, str):
            reason_code = value
            break
    return {
        "status": result.status,
        "policy_valid": bool(result.policy_valid),
        "tested_at": result.tested_at,
        "plan_digest": result.plan_digest,
        "estimated_start": result.estimated_start,
        "estimate_status": result.estimate_status,
        "code": reason_code,
        "diagnostics": [dict(entry) for entry in result.diagnostics],
    }


def _test_result_from_code(
    *,
    status: Literal["passed", "rejected", "inconclusive", "unsupported"],
    plan_digest: str,
    now: float,
    code: str,
    resources: Mapping[str, object] | None = None,
) -> SchedulerTestResult:
    return SchedulerTestResult(
        status=status,
        policy_valid=True,
        tested_at=_iso(now),
        plan_digest=plan_digest,
        diagnostics=(MappingProxyType({"code": code}),),
        nodes=_resource_nodes(resources),
        resources=resources,
    )


async def _capability_allows_test_async(
    transport: object,
    target: object,
    *,
    require_environment_support: bool = False,
) -> tuple[bool, str | None]:
    fn = getattr(transport, "deployed_capabilities", None)
    if not callable(fn):
        fn = getattr(transport, "capabilities", None)
    if not callable(fn):
        return False, None
    try:
        caps = fn(target)
        if inspectlib.isawaitable(caps):
            caps = await asyncio.wait_for(caps, timeout=5.0)
    except Exception:
        return False, None
    if caps is None:
        return False, None
    available = _json_attr(caps, "available", None)
    if available is False:
        return False, None
    ops_ok = False
    if isinstance(caps, (list, tuple, set, frozenset)):
        try:
            values = set(caps)
        except TypeError:
            return False, None
        ops_ok = "TEST_ONLY" in values or "test" in values
    else:
        for attr in ("operations", "capabilities"):
            candidate = _json_attr(caps, attr, None)
            if candidate is None:
                continue
            try:
                values = set(candidate)
            except TypeError:
                continue
            if "TEST_ONLY" in values or "test" in values:
                ops_ok = True
                break
    if not ops_ok:
        return False, None
    # Typed TEST_ONLY depends on stdout/stderr separation and the documented
    # estimate parser; require explicit True from a capability-advertising helper.
    if _json_attr(caps, "stdout_stderr_separated", False) is not True:
        return False, None
    if _json_attr(caps, "test_only_estimate", False) is not True:
        return False, None
    if require_environment_support:
        if _json_attr(caps, "environment_support", False) is not True:
            return False, None
    # Placement-bearing TEST_ONLY depends on the placement capability, the
    # TEST_ONLY srun-verification marker, the renderer contract and the
    # expected sbatch parser identity; any missing/wrong piece fails closed.
    if _json_attr(caps, "placement_overrides_v1", False) is not True:
        return False, None
    if (
        _json_attr(caps, "test_only_placement_verify_v1", False)
        is not True
    ):
        return False, None
    if _json_attr(caps, "renderer_revision", None) != RENDERER_REVISION:
        return False, None
    parser_versions = _json_attr(caps, "parser_versions", None)
    expected_parser: str | None = None
    if isinstance(parser_versions, Mapping) and parser_versions:
        value = parser_versions.get("sbatch")
        if not isinstance(value, str) or not value:
            return False, None
        expected_identity = _expected_sbatch_parser_identity()
        if expected_identity is None or value != expected_identity:
            return False, None
        expected_parser = value
    else:
        return False, None
    return True, expected_parser


def validate_sbatch_test_request(body: object) -> dict[str, object]:
    """Validate and normalize the closed ``sbatch-test`` payload.

    Exactly one of the draft selector (``draft_id`` + ``revision``) or the
    queue selector (``queue`` + optional ``walltime``/``overrides``) is
    accepted.  Mixed payloads and unknown fields are rejected before any
    service or transport call.
    """
    if not isinstance(body, Mapping):
        raise _invalid("test request body must be an object")
    allowed = {
        "draft_id",
        "revision",
        "queue",
        "environment",
        "walltime",
        "overrides",
    }
    unknown = sorted(str(k) for k in set(body) - allowed)
    if unknown:
        raise _invalid("test request has unknown fields")
    draft_keys = {"draft_id", "revision"}
    queue_keys = {"queue", "environment", "walltime", "overrides"}
    has_draft = any(k in body for k in draft_keys)
    has_queue = any(k in body for k in queue_keys)
    if has_draft and has_queue:
        raise _invalid("mixed draft and queue selectors are not permitted")
    if not has_draft and not has_queue:
        raise _invalid("test request requires a draft or queue selector")
    if has_draft:
        if set(body) - draft_keys:
            raise _invalid("draft test request has unsupported fields")
        draft_id = body.get("draft_id")
        revision = body.get("revision")
        if not isinstance(draft_id, str) or not _DRAFT_ID_RE.fullmatch(draft_id):
            raise _invalid("invalid draft_id")
        if (
            isinstance(revision, bool)
            or not isinstance(revision, int)
            or revision < 1
        ):
            raise _invalid("invalid draft revision")
        return {"mode": "draft", "draft_id": draft_id, "revision": revision}
    if set(body) - queue_keys:
        raise _invalid("queue test request has unsupported fields")
    queue = body.get("queue")
    if not isinstance(queue, str):
        raise _invalid("queue must be a string")
    try:
        validate_target_name(queue)
    except ConfigError as exc:
        raise _invalid("invalid queue alias") from exc
    environment = _validate_environment_selector(body.get("environment"))
    walltime, _minutes = _parse_walltime(body.get("walltime"))
    try:
        overrides = _normalize_overrides(
            body.get("overrides"), allow_placement=True
        )
    except PlanInvalid as exc:
        raise _invalid(str(exc)) from exc
    result: dict[str, object] = {
        "mode": "queue",
        "queue": queue,
        "walltime": walltime,
        "overrides": overrides,
    }
    if environment is not None:
        result["environment"] = environment
    return result


# ---------------------------------------------------------------------------
# Durable draft store
# ---------------------------------------------------------------------------


def _atomic_write_json_file(path: Path, payload: Mapping[str, object], *, mode: int = 0o600) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex}")
    data = (
        json.dumps(payload, sort_keys=True, indent=2, default=str) + "\n"
    ).encode("utf-8")
    fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY, mode)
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
    with contextlib.suppress(OSError):
        os.chmod(path, mode)
    _fsync_dir(path.parent)


def _attempt_key(principal: str, target: str, partition: str) -> str:
    return hashlib.sha256(
        f"{principal}\x1f{target}\x1f{partition}".encode("utf-8")
    ).hexdigest()


def _queue_attempt_key(
    principal: str, target: str, queue: str, partition: str
) -> str:
    return hashlib.sha256(
        f"{principal}\x1f{target}\x1f{queue}\x1f{partition}".encode("utf-8")
    ).hexdigest()


def _draft_attempt_key(principal: str, target: str, partition: str) -> str:
    return hashlib.sha256(
        f"draft\x1f{principal}\x1f{target}\x1f{partition}".encode("utf-8")
    ).hexdigest()


_INCOMPLETE_PAGE_FLAGS = (
    "incomplete",
    "truncated",
    "cap_exceeded",
    "cursor_cap_exceeded",
    "pagination_incomplete",
    "pagination_truncated",
    "has_more",
    "more",
)


def _inspection_page_incomplete(page: object) -> bool:
    """Return True when an inspection page explicitly signals truncation.

    The inspector must not report a max-offset truncation as a complete page
    with ``next_cursor=None``.  It may mark the page with any of the positive
    boolean flags above, set ``complete=False``/``exhausted=False``, attach a
    non-success ``code``, or raise a ``PolicyError``; all such cases fail
    closed here instead of trusting partial association rows.
    """
    for attr in _INCOMPLETE_PAGE_FLAGS:
        if getattr(page, attr, False) is True:
            return True
    if getattr(page, "complete", None) is False:
        return True
    if (
        getattr(page, "exhausted", None) is False
        and getattr(page, "next_cursor", None) is None
    ):
        return True
    code = getattr(page, "code", None)
    if isinstance(code, str) and code.strip():
        if code.strip().lower() not in ("ok", "available", "complete"):
            return True
    selection = getattr(page, "selection", None)
    if isinstance(selection, Mapping):
        for attr in _INCOMPLETE_PAGE_FLAGS:
            if selection.get(attr) is True:
                return True
        selected_code = selection.get("code")
        if isinstance(selected_code, str) and selected_code.strip().lower() not in (
            "ok",
            "available",
            "complete",
        ):
            return True
    return False


class _DraftStore:
    """Filesystem-backed draft records under ``<state_root>/drafts``."""

    def __init__(self, state_root: Path) -> None:
        self.root = Path(state_root) / "drafts"
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        with contextlib.suppress(OSError):
            os.chmod(self.root, 0o700)
        self.lock_path = self.root / ".store.lock"
        self.attempts_path = self.root / ".attempts.json"

    def locked(self):
        store = self

        class _Ctx:
            def __init__(self) -> None:
                self.fd: int | None = None

            def __enter__(self) -> None:
                import fcntl  # POSIX

                self.fd = os.open(
                    store.lock_path, os.O_CREAT | os.O_RDWR, 0o600
                )
                fcntl.flock(self.fd, fcntl.LOCK_EX)

            def __exit__(self, *_exc: object) -> None:
                import fcntl

                if self.fd is not None:
                    with contextlib.suppress(OSError):
                        fcntl.flock(self.fd, fcntl.LOCK_UN)
                    os.close(self.fd)
                    self.fd = None

        return _Ctx()

    def draft_path(self, draft_id: str) -> Path:
        if not isinstance(draft_id, str) or not _DRAFT_ID_RE.fullmatch(draft_id):
            raise _draft_not_found()
        path = self.root / f"{draft_id}.json"
        try:
            resolved = path.resolve()
            resolved.relative_to(self.root.resolve())
        except (OSError, ValueError) as exc:
            raise _draft_not_found() from exc
        return path

    def _index_path(self, principal: str) -> Path:
        digest = hashlib.sha256(principal.encode("utf-8")).hexdigest()
        return self.root / f".index-{digest}.json"

    @staticmethod
    def _entry_for_record(record: Mapping[str, Any]) -> dict[str, object]:
        expires = record.get("expires_at")
        revoked_at = record.get("revoked_at")
        entry: dict[str, object] = {
            "draft_id": str(record.get("draft_id")),
            "expires_at": (
                float(expires)
                if isinstance(expires, (int, float))
                and not isinstance(expires, bool)
                and math.isfinite(float(expires))
                else None
            ),
            "revoked": bool(record.get("revoked")),
            "revoked_at": (
                float(revoked_at)
                if isinstance(revoked_at, (int, float))
                and not isinstance(revoked_at, bool)
                and math.isfinite(float(revoked_at))
                else None
            ),
        }
        return entry

    def _valid_entries(self, raw: object, principal: str) -> list[dict[str, object]] | None:
        if not isinstance(raw, Mapping):
            return None
        if raw.get("version") != 1 or raw.get("principal") != principal:
            return None
        items = raw.get("entries")
        if not isinstance(items, list):
            return None
        entries: list[dict[str, object]] = []
        seen: set[str] = set()
        for item in items:
            if not isinstance(item, Mapping):
                return None
            did = item.get("draft_id")
            if not isinstance(did, str) or not _DRAFT_ID_RE.fullmatch(did):
                return None
            if did in seen:
                return None
            seen.add(did)
            expires = item.get("expires_at")
            revoked_at = item.get("revoked_at")
            for value in (expires, revoked_at):
                if value is not None and (
                    isinstance(value, bool)
                    or not isinstance(value, (int, float))
                    or not math.isfinite(float(value))
                ):
                    return None
            entries.append(
                {
                    "draft_id": did,
                    "expires_at": None if expires is None else float(expires),
                    "revoked": item.get("revoked") is True,
                    "revoked_at": (
                        None if revoked_at is None else float(revoked_at)
                    ),
                }
            )
        return entries

    def _load_index(self, principal: str) -> list[dict[str, object]] | None:
        path = self._index_path(principal)
        if not path.exists():
            return None
        raw = _read_json(path)
        return self._valid_entries(raw, principal)

    def _write_index(
        self, principal: str, entries: Sequence[Mapping[str, object]]
    ) -> None:
        _atomic_write_json_file(
            self._index_path(principal),
            {
                "version": 1,
                "principal": principal,
                "entries": [dict(entry) for entry in entries],
            },
            mode=0o600,
        )

    def _rebuild_index(self, principal: str) -> list[dict[str, object]]:
        entries: list[dict[str, object]] = []
        for path in sorted(self.root.glob("draft-*.json")):
            payload = _read_json(path)
            if (
                not isinstance(payload, dict)
                or not isinstance(payload.get("revisions"), dict)
                or payload.get("principal") != principal
            ):
                continue
            try:
                self.draft_path(str(payload.get("draft_id")))
            except PolicyError:
                continue
            entries.append(self._entry_for_record(payload))
        with contextlib.suppress(OSError):
            self._write_index(principal, entries)
        return entries

    def _tracked_draft_ids(self) -> set[str]:
        tracked: set[str] = set()
        if not self.root.exists():
            return tracked
        for path in sorted(self.root.glob(".index-*.json")):
            raw = _read_json(path)
            if not isinstance(raw, Mapping):
                continue
            principal = raw.get("principal")
            if not isinstance(principal, str) or not principal:
                continue
            entries = self._valid_entries(raw, principal)
            if entries is None:
                continue
            for entry in entries:
                tracked.add(str(entry.get("draft_id")))
        return tracked

    def _reconcile_untracked(self) -> dict[str, list[dict[str, object]]]:
        """Merge valid draft files missing from every index into their index.

        Record files are authoritative and written before the advisory index.
        A crash or index-write failure between the two must not hide or leak a
        valid draft; expired untracked records are still exposed here so the
        normal per-principal prune pass removes them.
        """
        if not self.root.exists():
            return {}
        tracked = self._tracked_draft_ids()
        additions: dict[str, list[dict[str, object]]] = {}
        for path in sorted(self.root.glob("draft-*.json")):
            if path.stem in tracked:
                continue
            payload = _read_json(path)
            if (
                not isinstance(payload, dict)
                or not isinstance(payload.get("revisions"), dict)
            ):
                continue
            draft_id = payload.get("draft_id")
            principal = payload.get("principal")
            if not isinstance(draft_id, str) or draft_id != path.stem:
                continue
            if not isinstance(principal, str) or not principal:
                continue
            try:
                self.draft_path(draft_id)
            except PolicyError:
                continue
            additions.setdefault(principal, []).append(
                self._entry_for_record(payload)
            )
            tracked.add(draft_id)
        reconciled: dict[str, list[dict[str, object]]] = {}
        for principal, extra in additions.items():
            entries = self._load_index(principal)
            if entries is None:
                entries = self._rebuild_index(principal)
            else:
                positions = {
                    str(entry.get("draft_id")): index
                    for index, entry in enumerate(entries)
                }
                changed = False
                for item in extra:
                    did = str(item.get("draft_id"))
                    if did in positions:
                        if entries[positions[did]] != item:
                            entries[positions[did]] = item
                            changed = True
                    else:
                        positions[did] = len(entries)
                        entries.append(item)
                        changed = True
                if changed:
                    with contextlib.suppress(OSError):
                        self._write_index(principal, entries)
            reconciled[principal] = entries
        return reconciled

    def load(self, draft_id: str) -> dict[str, Any] | None:
        try:
            path = self.draft_path(draft_id)
        except PolicyError:
            return None
        payload = _read_json(path)
        if payload is None or payload.get("draft_id") != draft_id:
            return None
        if not isinstance(payload.get("revisions"), dict):
            return None
        return payload

    def save(self, record: Mapping[str, object]) -> None:
        draft_id = record.get("draft_id")
        principal = record.get("principal")
        if not isinstance(draft_id, str):
            raise _draft_not_found()
        if not isinstance(principal, str) or not principal:
            raise _draft_not_found()
        _atomic_write_json_file(self.draft_path(draft_id), dict(record), mode=0o600)
        entries = self._load_index(principal)
        if entries is None:
            entries = self._rebuild_index(principal)
        updated = False
        new_entry = self._entry_for_record(record)
        for index, entry in enumerate(entries):
            if entry.get("draft_id") == draft_id:
                entries[index] = new_entry
                updated = True
                break
        if not updated:
            entries.append(new_entry)
        self._write_index(principal, entries)

    @staticmethod
    def _entry_expired(entry: Mapping[str, object], when: float) -> bool:
        expires = entry.get("expires_at")
        if isinstance(expires, (int, float)) and not isinstance(expires, bool):
            if when >= float(expires) + DRAFT_PRUNE_GRACE_SECONDS:
                return True
        revoked_at = entry.get("revoked_at")
        if isinstance(revoked_at, (int, float)) and not isinstance(revoked_at, bool):
            if when >= float(revoked_at) + DRAFT_PRUNE_GRACE_SECONDS:
                return True
        return False

    def _prune_entries(
        self,
        entries: list[dict[str, object]],
        when: float,
        *,
        verify_payload: bool,
        principal: str | None = None,
    ) -> tuple[list[dict[str, object]], bool]:
        kept: list[dict[str, object]] = []
        changed = False
        for entry in entries:
            did = str(entry.get("draft_id"))
            try:
                path = self.draft_path(did)
            except PolicyError:
                changed = True
                continue
            if not path.exists():
                changed = True
                continue
            current = entry
            if verify_payload:
                payload = self.load(did)
                if payload is not None and principal is not None and payload.get("principal") != principal:
                    changed = True
                    continue
                if isinstance(payload, Mapping):
                    current = self._entry_for_record(payload)
            if self._entry_expired(current, when):
                with contextlib.suppress(OSError):
                    path.unlink()
                changed = True
                continue
            if current != entry:
                changed = True
            kept.append(current)
        return kept, changed

    def prune_all(self, when: float) -> None:
        if not self.root.exists():
            return
        for path in sorted(self.root.glob(".index-*.json")):
            raw = _read_json(path)
            if not isinstance(raw, Mapping):
                continue
            principal = raw.get("principal")
            if not isinstance(principal, str) or not principal:
                continue
            entries = self._valid_entries(raw, principal)
            if entries is None:
                continue
            kept, changed = self._prune_entries(
                entries, when, verify_payload=False
            )
            if changed:
                with contextlib.suppress(OSError):
                    self._write_index(principal, kept)

    def list_records_for_principal(
        self, principal: str, *, when: float
    ) -> list[dict[str, Any]]:
        reconciled = self._reconcile_untracked()
        self.prune_all(when)
        entries = reconciled.get(principal)
        if entries is None:
            entries = self._load_index(principal)
        if entries is None:
            entries = self._rebuild_index(principal)
        kept, changed = self._prune_entries(
            entries, when, verify_payload=True, principal=principal
        )
        if changed:
            with contextlib.suppress(OSError):
                self._write_index(principal, kept)
        records: list[dict[str, Any]] = []
        for entry in kept:
            payload = self.load(str(entry.get("draft_id")))
            if isinstance(payload, dict) and payload.get("principal") == principal:
                records.append(payload)
        return records

    def list_records(self) -> list[dict[str, Any]]:
        records: list[dict[str, Any]] = []
        if not self.root.exists():
            return records
        for path in sorted(self.root.glob("draft-*.json")):
            try:
                payload = _read_json(path)
            except Exception:
                payload = None
            if isinstance(payload, dict) and isinstance(
                payload.get("revisions"), dict
            ):
                records.append(payload)
        return records

    def load_attempts(self) -> dict[str, Any]:
        if not self.attempts_path.exists():
            return {
                "version": 1,
                "last": {},
                "queue_probes": {},
                "draft_attempts": {},
            }
        payload = _read_json(self.attempts_path)
        if not isinstance(payload, dict) or payload.get("version") != 1:
            raise PolicyError(
                "rate_state_unavailable",
                "scheduler test state is unavailable",
            )
        allowed = {"version", "last", "queue_probes", "draft_attempts"}
        if set(payload) - allowed:
            raise PolicyError(
                "rate_state_unavailable",
                "scheduler test state is unavailable",
            )

        def _ts(value: object) -> float:
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise PolicyError(
                    "rate_state_unavailable",
                    "scheduler test state is unavailable",
                )
            result = float(value)
            if not math.isfinite(result) or result < 0:
                raise PolicyError(
                    "rate_state_unavailable",
                    "scheduler test state is unavailable",
                )
            return result

        def _map(name: str, *, lists: bool) -> dict[str, Any]:
            raw = payload.get(name, {})
            if not isinstance(raw, dict):
                raise PolicyError(
                    "rate_state_unavailable",
                    "scheduler test state is unavailable",
                )
            out: dict[str, Any] = {}
            for key, value in raw.items():
                if not isinstance(key, str):
                    raise PolicyError(
                        "rate_state_unavailable",
                        "scheduler test state is unavailable",
                    )
                if lists:
                    if not isinstance(value, list):
                        raise PolicyError(
                            "rate_state_unavailable",
                            "scheduler test state is unavailable",
                        )
                    out[key] = [_ts(item) for item in value]
                else:
                    out[key] = _ts(value)
            return out

        return {
            "version": 1,
            "last": _map("last", lists=False),
            "queue_probes": _map("queue_probes", lists=True),
            "draft_attempts": _map("draft_attempts", lists=True),
        }

    def save_attempts(self, payload: Mapping[str, object]) -> None:
        _atomic_write_json_file(self.attempts_path, dict(payload), mode=0o600)


# ---------------------------------------------------------------------------
# Draft service
# ---------------------------------------------------------------------------


def _artifact_fields_for_digest(artifacts: DraftArtifacts) -> dict[str, object]:
    fields: dict[str, object] = {
        "toml_fragment": artifacts.toml_fragment,
        "acl_patch": artifacts.acl_patch,
        "report": artifacts.report,
        "installer": artifacts.installer,
        "queue_profile_fragment": artifacts.queue_profile_fragment,
        "toml_filename": artifacts.toml_filename,
        "installer_filename": artifacts.installer_filename,
        "redaction_markers": list(artifacts.redaction_markers),
        "unresolved": list(artifacts.unresolved),
    }
    if artifacts.trust_status is not None:
        fields["trust_status"] = artifacts.trust_status
    return fields


class SlurmDraftService:
    """Authorized draft store, offline validation, TEST_ONLY and installer artifacts."""

    def __init__(
        self,
        *,
        transport: object | None = None,
        inspection: "SlurmInspectionService | None" = None,
        job_store: JobStore | None = None,
        rate_limiter: RateLimiter | None = None,
        request_factory: Callable[..., object] | None = None,
        state_root: str | os.PathLike[str] | None = None,
        clock: Callable[[], float] | None = None,
    ) -> None:
        if inspection is None:
            from .slurm_inspect import SlurmInspectionService

            inspection = SlurmInspectionService(
                transport=transport,
                job_store=job_store,
                rate_limiter=rate_limiter,
                request_factory=request_factory,
                state_root=state_root,
            )
        self._inspection = inspection
        self._transport = transport if transport is not None else getattr(
            inspection, "_transport", None
        )
        self._job_store = job_store if job_store is not None else getattr(
            inspection, "_job_store", None
        )
        self._rate_limiter = rate_limiter if rate_limiter is not None else getattr(
            inspection, "_rate_limiter", None
        )
        resolved_root = state_root
        if resolved_root is None and self._job_store is not None:
            resolved_root = getattr(self._job_store, "state_root", None)
        if resolved_root is None:
            inspect_root = getattr(inspection, "_state_root", None)
            if inspect_root is not None:
                resolved_root = inspect_root
        if resolved_root is None:
            resolved_root = os.environ.get("COMPUTEMCP_STATE_DIR")
        if not resolved_root:
            raise ConfigError(
                "draft service requires an explicit state_root or state directory"
            )
        self._state_root = Path(resolved_root)
        self._state_root.mkdir(parents=True, exist_ok=True, mode=0o700)
        with contextlib.suppress(OSError):
            os.chmod(self._state_root, 0o700)
        self._store = _DraftStore(self._state_root)
        self._clock = clock
        self._sem_loop: asyncio.AbstractEventLoop | None = None
        self._test_route_sems: dict[str, tuple[int, asyncio.Semaphore]] = {}

    # -- basic accessors ---------------------------------------------------

    def _now(self, now: object) -> float:
        if now is not None:
            return _coerce_now(now)
        if self._clock is not None:
            try:
                return _coerce_now(self._clock())
            except Exception:
                pass
        return time.time()

    @staticmethod
    def _draft_defaults(snapshot: PolicySnapshot):
        defaults = getattr(snapshot, "draft_defaults", None)
        if defaults is None:
            from .slurm_policy import DraftDefaults

            return DraftDefaults()
        return defaults

    def _limiter_for(self) -> object | None:
        limiter = self._rate_limiter
        if limiter is None:
            limiter = getattr(self._inspection, "_rate_limiter", None)
        if limiter is None and self._job_store is not None:
            limiter = getattr(self._job_store, "rate_limiter", None)
        return limiter

    def _transport_for(self) -> object | None:
        if self._transport is not None:
            return self._transport
        return getattr(self._inspection, "_transport", None)

    def _test_route_semaphore(
        self, snapshot: PolicySnapshot, target_config: TargetConfig, target: str
    ) -> asyncio.Semaphore:
        loop = asyncio.get_running_loop()
        if self._sem_loop is not loop:
            self._sem_loop = loop
            self._test_route_sems = {}
        defaults = self._draft_defaults(snapshot)
        raw_limit = getattr(defaults, "test_only_concurrency_per_route", 1)
        if isinstance(raw_limit, bool) or not isinstance(raw_limit, int) or raw_limit < 1:
            raise _invalid("test-only route concurrency must be a positive integer")
        route_key = getattr(target_config, "login", None) or target
        entry = self._test_route_sems.get(route_key)
        if entry is None or entry[0] != raw_limit:
            entry = (raw_limit, asyncio.Semaphore(raw_limit))
            self._test_route_sems[route_key] = entry
        return entry[1]

    # -- record/revision helpers ------------------------------------------

    def _load_owned(
        self,
        principal: str,
        draft_id: str,
        *,
        when: float,
        revision: int | None = None,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        if not isinstance(principal, str) or not principal.strip():
            raise _invalid("principal must be a non-empty string")
        if not isinstance(draft_id, str) or not _DRAFT_ID_RE.fullmatch(draft_id):
            raise _draft_not_found()
        record = self._store.load(draft_id)
        if record is None or record.get("principal") != principal:
            raise _draft_not_found()
        if revision is None:
            revision = int(record.get("latest_revision", 0))
        if (
            isinstance(revision, bool)
            or not isinstance(revision, int)
            or revision < 1
        ):
            raise _invalid("revision must be a positive integer")
        rev = (record.get("revisions") or {}).get(str(revision))
        if not isinstance(rev, dict):
            raise _draft_not_found()
        return record, rev

    @staticmethod
    def _validate_render_request_spec(render: Mapping[str, Any]) -> None:
        """Validate the stored request spec (overrides/walltime) fail closed.

        Stored revisions are validated on every preview/validation/export path
        so malformed or non-scalar override payloads cannot survive a
        round-trip through persisted draft state.
        """
        spec = render.get("spec")
        if not isinstance(spec, Mapping):
            raise PolicyError("stale_draft", "draft revision has been modified")
        if set(spec) - {"overrides", "walltime", "walltime_minutes"}:
            raise PolicyError("invalid_request", "draft request spec is invalid")
        raw_overrides = spec.get("overrides")
        normalized = _normalize_overrides(raw_overrides)
        if not isinstance(raw_overrides, Mapping) or dict(raw_overrides) != normalized:
            raise PolicyError("invalid_request", "draft overrides are not normalized")
        walltime_value = spec.get("walltime")
        formatted_walltime, walltime_minutes = _parse_walltime(walltime_value)
        if formatted_walltime != walltime_value:
            raise PolicyError("invalid_request", "draft walltime is not normalized")
        if "walltime_minutes" not in spec:
            raise PolicyError("invalid_request", "draft walltime is inconsistent")
        stored_minutes = spec.get("walltime_minutes")
        if isinstance(stored_minutes, bool) or stored_minutes != walltime_minutes:
            raise PolicyError("invalid_request", "draft walltime is inconsistent")

    def _verify_revision_integrity(
        self, record: Mapping[str, Any], rev: Mapping[str, Any]
    ) -> None:
        render = rev.get("render")
        digest = rev.get("digest")
        if not isinstance(render, Mapping) or not isinstance(digest, str):
            raise PolicyError("stale_draft", "draft revision is corrupted")
        spec = render.get("spec")
        if not isinstance(spec, Mapping):
            raise PolicyError("stale_draft", "draft revision has been modified")
        if int(render.get("config_version", 0) or 0) != 2:
            raise PolicyError(
                "stale_draft", "draft revision requires config-version = 2"
            )
        if render.get("digest") != digest:
            raise PolicyError("stale_draft", "draft revision digest mismatch")
        payload = rev.get("digest_payload")
        if not isinstance(payload, Mapping) or _digest_value(payload) != digest:
            raise PolicyError("stale_draft", "draft revision digest mismatch")
        if (
            render.get("fragment_full") != payload.get("full_fragment")
            or _sha256_text(str(render.get("fragment_public", "")))
            != payload.get("fragment_public_digest")
            or render.get("fragment_public_digest")
            != payload.get("fragment_public_digest")
            or render.get("source_target") != payload.get("source_target")
            or render.get("partition") != payload.get("partition")
            or render.get("target_name") != payload.get("name")
            or render.get("queue_alias") != payload.get("queue_alias")
            or render.get("source_revision") != payload.get("source_revision")
            or str(render.get("policy_revision")) != str(payload.get("policy_revision"))
            or spec.get("overrides") != payload.get("overrides")
            or spec.get("walltime") != payload.get("walltime")
        ):
            raise PolicyError("stale_draft", "draft revision has been modified")
        if "config_version" in payload and render.get("config_version") != payload.get("config_version"):
            raise PolicyError("stale_draft", "draft revision has been modified")
        if "source_queue" in payload and render.get("source_queue") != payload.get("source_queue"):
            raise PolicyError("stale_draft", "draft revision has been modified")
        if "candidate_environment" in payload and render.get("candidate_environment") != payload.get("candidate_environment"):
            raise PolicyError("stale_draft", "draft revision has been modified")
        if "trust_status" in payload and render.get("trust_status") != payload.get("trust_status"):
            raise PolicyError("stale_draft", "draft revision has been modified")
        latest_revision = str(record.get("latest_revision"))
        is_latest_revision = str(rev.get("revision")) == latest_revision
        if is_latest_revision and render.get("policy_revision") != record.get(
            "policy_revision"
        ):
            raise PolicyError("stale_draft", "draft revision policy binding mismatch")
        if (
            render.get("source_target") != record.get("source_target")
            or render.get("partition") != record.get("partition")
            or render.get("target_name") != record.get("name")
            or (
                is_latest_revision
                and render.get("source_revision") != record.get("source_revision")
            )
        ):
            raise PolicyError("stale_draft", "draft revision binding mismatch")
        if "source_queue" in payload and render.get("source_queue") != record.get("source_queue"):
            raise PolicyError("stale_draft", "draft revision binding mismatch")
        self._validate_render_request_spec(render)

    def _validate_revision_object(
        self,
        draft_revision: DraftRevision,
        record: Mapping[str, Any],
        rev: Mapping[str, Any],
    ) -> None:
        if not isinstance(draft_revision, DraftRevision):
            raise _invalid("draft_revision must be a DraftRevision")
        if (
            draft_revision.draft_id != record.get("draft_id")
            or draft_revision.revision != rev.get("revision")
        ):
            raise _draft_not_found()
        render = rev["render"]
        if draft_revision.digest != rev.get("digest"):
            raise PolicyError("stale_draft", "draft revision has been modified")
        if str(draft_revision.policy_revision) != str(render.get("policy_revision")):
            raise PolicyError("stale_draft", "draft revision has been modified")
        if (
            draft_revision.source_target != render.get("source_target")
            or draft_revision.partition != render.get("partition")
            or draft_revision.name != render.get("target_name")
        ):
            raise PolicyError("stale_draft", "draft revision has been modified")
        if draft_revision.artifacts.toml_fragment not in (
            render.get("fragment_public"),
            render.get("fragment_full"),
        ):
            raise PolicyError("stale_draft", "draft revision has been modified")
        computed = _artifact_digest(
            _artifact_fields_for_digest(draft_revision.artifacts)
        )
        if computed != draft_revision.artifacts.digest:
            raise PolicyError("stale_draft", "draft revision has been modified")

    def _success_validity(
        self,
        record: Mapping[str, Any],
        rev: Mapping[str, Any],
        snapshot: PolicySnapshot,
        when: float,
    ) -> tuple[bool, str]:
        evidence = rev.get("test_evidence")
        if not isinstance(evidence, Mapping) or evidence.get("status") != "passed":
            return False, "not_passed"
        if evidence.get("stale_reason") or rev.get("invalidated"):
            return False, "invalidated"
        if record.get("revoked"):
            return False, "revoked"
        if when >= float(record.get("expires_at", 0)):
            return False, "expired"
        if str(snapshot.revision) != str(record.get("policy_revision")):
            return False, "stale_policy"
        render = rev["render"]
        if not _is_v2_snapshot(snapshot):
            return False, "test_grant_revoked"
        try:
            _require_source_access(
                snapshot, record["principal"], record["source_target"]
            )
        except PolicyError:
            return False, "revoked"
        source_queue = render.get("source_queue") or record.get("source_queue")
        if not isinstance(source_queue, str) or not source_queue:
            return False, "test_grant_revoked"
        target_policy = _target_policy_for(snapshot, record["source_target"])
        if (
            source_queue not in target_policy.queues
            or not queue_visible(
                snapshot,
                record["principal"],
                record["source_target"],
                source_queue,
            )
        ):
            return False, "revoked"
        test_policy, denial = _v2_source_test_policy(
            snapshot,
            record["principal"],
            record["source_target"],
            source_queue,
        )
        if denial == "not_found":
            return False, "revoked"
        if test_policy is None:
            return False, "test_grant_revoked"
        association = _association_from_dict(render["association"])
        if not _association_allowed_by_test_policy(test_policy, association):
            return False, "association_revoked"
        current_source = _current_source_revision(
            snapshot, record["source_target"]
        )
        if current_source is None or render.get("source_revision") != current_source:
            return False, "stale_source"
        if not evidence.get("plan_digest"):
            return False, "missing_digest"
        return True, ""

    def _invalidate_success(
        self,
        draft_id: str,
        revision: int,
        *,
        reason: str,
        when: float,
        mark_invalidated: bool = False,
    ) -> None:
        with self._store.locked():
            record = self._store.load(draft_id)
            if record is None:
                return
            rev = (record.get("revisions") or {}).get(str(revision))
            if not isinstance(rev, dict):
                return
            rev["tested_shapes"] = []
            evidence = rev.get("test_evidence")
            if isinstance(evidence, dict):
                evidence["stale_reason"] = reason
            if mark_invalidated:
                rev["invalidated"] = True
                rev["invalidated_reason"] = reason
            self._store.save(record)

    def _view_revision(
        self,
        record: Mapping[str, Any],
        rev: Mapping[str, Any],
        *,
        when: float,
        snapshot: PolicySnapshot | None = None,
        redact: bool = True,
        full_operator: bool = False,
    ) -> DraftRevision:
        render = rev["render"]
        if int(render.get("config_version", 0) or 0) != 2:
            raise PolicyError(
                "stale_draft", "draft revision requires config-version = 2"
            )
        status = str(rev.get("status", "complete"))
        if status not in ("complete", "incomplete"):
            status = "incomplete"
        if record.get("revoked"):
            status = "revoked"
        elif when >= float(record.get("expires_at", 0)):
            status = "expired"
        elif rev.get("invalidated") or rev.get("site_unsupported"):
            status = "incomplete"
        if snapshot is not None and status not in ("expired", "revoked"):
            try:
                _require_draft_source_access(
                    snapshot,
                    record["principal"],
                    record["source_target"],
                    render,
                )
            except PolicyError:
                status = "revoked"
        tested = (
            tuple(str(x) for x in (rev.get("tested_shapes") or ()))
            if status not in ("expired", "revoked")
            and not rev.get("invalidated")
            and not rev.get("site_unsupported")
            else ()
        )
        evidence = rev.get("test_evidence")
        if isinstance(evidence, Mapping) and evidence.get("stale_reason"):
            tested = ()
        if tested and snapshot is not None:
            valid, _reason = self._success_validity(record, rev, snapshot, when)
            if not valid:
                tested = ()
        markers = tuple(str(x) for x in (render.get("redaction_markers") or ()))
        blocking = tuple(str(x) for x in (render.get("blocking_unresolved") or ()))
        operator_resolved = tuple(
            str(x) for x in (render.get("operator_unresolved") or ())
        )
        if status == "complete":
            if blocking or operator_resolved or rev.get("invalidated"):
                status = "incomplete"
            elif redact and markers:
                status = "incomplete"
            elif not redact and full_operator and (blocking or operator_resolved):
                status = "incomplete"
        artifacts = _build_artifacts(
            render,
            redact=redact,
            status=status,
            tested_shapes=tested,
            full_operator=full_operator and not redact,
        )
        raw_resources = rev.get("resolved_resources")
        resolved_resources: Mapping[str, object] | None = None
        if isinstance(raw_resources, Mapping):
            nodes = raw_resources.get("nodes")
            if (
                not isinstance(nodes, bool)
                and isinstance(nodes, int)
                and nodes > 0
            ):
                resolved_resources = {
                    str(key): value
                    for key, value in raw_resources.items()
                    if isinstance(value, int) and not isinstance(value, bool)
                }
        return DraftRevision(
            draft_id=str(record["draft_id"]),
            revision=int(rev["revision"]),
            expires_at=float(record["expires_at"]),
            source_target=str(render["source_target"]),
            partition=str(render["partition"]),
            name=str(render["target_name"]),
            observed_at=render.get("observed_at"),
            source_revision=str(render["source_revision"]),
            policy_revision=PolicyRevision(str(render["policy_revision"])),
            digest=str(rev["digest"]),
            artifacts=artifacts,
            status=status,  # type: ignore[arg-type]
            tested_shapes=tested,
            unresolved=artifacts.unresolved,
            nodes=_resource_nodes(resolved_resources),
            resources=resolved_resources,
        )

    # -- request builders / transport -------------------------------------

    @staticmethod
    def _build_test_only_request(plan: EffectivePlan, rendered: object, request_id: str):
        from .bundle import TestConstraints, TestOnlyRequest

        association = plan.association
        resources = getattr(plan, "resources", None)
        node = getattr(plan, "node_shape", None)
        nodes = strict_int(getattr(resources, "nodes", None))
        if nodes is None:
            raise ValueError("plan has invalid nodes")
        if nodes <= 0:
            raise ValueError("plan has no nodes")

        def _per_node(attr: str, shape_attr: str) -> int:
            total = getattr(resources, attr, None)
            if total is None:
                # node_shape is already a per-node resource vector.
                per_node = getattr(node, shape_attr, None)
                value = strict_int(per_node)
                if value is None:
                    raise ValueError("plan node resource is invalid")
                if value < 0:
                    raise ValueError("plan node resource is negative")
                return value
            value = strict_int(total)
            if value is None:
                raise ValueError("plan resource is invalid")
            if value < 0 or value % nodes != 0:
                raise ValueError("plan resource total is not divisible by nodes")
            return value // nodes

        gpus_per_node = _per_node("gpus", "gpus")
        cpus_per_node = _per_node("cpus", "cpus")
        mem_mib_per_node = _per_node("memory_mib", "memory_mib")
        if cpus_per_node < 1 or mem_mib_per_node < 1:
            raise ValueError("plan per-node resources are below safe floors")
        time_minutes = strict_int(getattr(plan, "walltime_minutes", None))
        if time_minutes is None:
            raise ValueError("plan walltime is invalid")
        from .slurm_policy import plan_placement_constraints

        placement = plan_placement_constraints(plan)
        constraints = TestConstraints(
            account=None if association.use_site_account else association.account,
            partition=plan.partition,
            qos=None if association.use_site_qos else association.qos,
            time_minutes=time_minutes,
            nodes=nodes,
            gpus_per_node=gpus_per_node,
            cpus_per_node=cpus_per_node,
            mem_mib_per_node=mem_mib_per_node,
            use_site_account=bool(association.use_site_account),
            use_site_qos=bool(association.use_site_qos),
            constraint=placement["constraint"],
            exclude=placement["exclude"],
            nodelist=placement["nodelist"],
            srun_constraint=placement["srun_constraint"],
        )
        srun_argv = tuple(
            str(item)
            for item in (getattr(rendered, "srun_argv", ()) or ())
        )
        return TestOnlyRequest(
            request_id=request_id,
            op="TEST_ONLY",
            plan_digest=str(plan.plan_digest),
            renderer_revision=str(getattr(rendered, "renderer_revision")),
            sbatch_argv=tuple(getattr(rendered, "sbatch_argv")),
            sbatch_script=getattr(rendered, "sbatch_script") or b"",
            constraints=constraints,
            settings={
                "COMPUTEMCP_SRUN_ARGS": "\n".join(srun_argv)
            },
        )

    @staticmethod
    def _accepts_timeout(fn: object) -> bool:
        try:
            sig = inspectlib.signature(fn)
        except (TypeError, ValueError):
            return False
        if "timeout" in sig.parameters:
            return True
        return any(
            p.kind == inspectlib.Parameter.VAR_KEYWORD
            for p in sig.parameters.values()
        )

    async def _invoke_test_transport(
        self,
        transport: object,
        target_config: TargetConfig,
        plan: EffectivePlan,
        rendered: object,
        *,
        request_id: str,
        timeout_s: float,
        grace: float,
    ) -> object:
        from .slurm_policy import verify_rendered_plan

        verify_rendered_plan(plan, rendered)  # type: ignore[arg-type]
        test_plan = getattr(transport, "test_plan", None)
        test_only = getattr(transport, "test_only", None)
        try:
            if callable(test_plan):
                kwargs: dict[str, object] = {
                    "request_id": request_id,
                    "rendered": rendered,
                }
                if self._accepts_timeout(test_plan):
                    kwargs["timeout"] = timeout_s
                outcome = test_plan(target_config, plan, **kwargs)
            elif callable(test_only):
                request = self._build_test_only_request(plan, rendered, request_id)
                if self._accepts_timeout(test_only):
                    outcome = test_only(target_config, request, timeout=timeout_s)
                else:
                    outcome = test_only(target_config, request)
            else:
                return {
                    "status": "unsupported",
                    "code": "unsupported_operation",
                    "parser_version": _TRANSPORT_PARSER_VERSION,
                }
            if inspectlib.isawaitable(outcome):
                outcome = await asyncio.wait_for(
                    outcome, timeout=float(timeout_s) + float(grace)
                )
            return outcome
        except asyncio.TimeoutError:
            return {
                "status": "timeout",
                "code": "timeout",
                "parser_version": _TRANSPORT_PARSER_VERSION,
            }
        except Exception:
            return {
                "status": "unavailable",
                "code": "transport_unavailable",
                "parser_version": _TRANSPORT_PARSER_VERSION,
            }

    # -- public service operations ----------------------------------------

    async def create(
        self,
        snapshot: PolicySnapshot,
        principal: str,
        source_target: str,
        partition: str,
        name: str,
        *,
        overrides: object = None,
        walltime: object = None,
        association: object = None,
        association_confirmed: object = False,
        previous: object = None,
        now: object = None,
        environment: object = None,
    ) -> DraftRevision:
        when = self._now(now)
        if not isinstance(snapshot, PolicySnapshot):
            raise _invalid("snapshot must be a PolicySnapshot")
        if not isinstance(principal, str) or not principal.strip():
            raise _invalid("principal must be a non-empty string")
        if not isinstance(source_target, str):
            raise _invalid("source_target must be a string")
        try:
            validate_target_name(source_target)
        except ConfigError as exc:
            raise _invalid("invalid source target name") from exc
        source_tc = _require_source_access(snapshot, principal, source_target)
        partition_v = _validate_partition_name(partition)
        name_v = _validate_destination_name(name)
        if name_v in snapshot.config.targets:
            raise PolicyError("conflict", "target already exists")
        overrides_v = _normalize_overrides(overrides)
        walltime_v, walltime_minutes = _parse_walltime(walltime)
        if type(association_confirmed) is not bool:
            raise _invalid("association_confirmed must be a boolean")
        association_v = _normalize_association_input(association)
        if association_confirmed and association_v is None:
            raise _invalid("association_confirmed requires an explicit association")
        if not _is_v2_snapshot(snapshot):
            raise _denied("drafts require config-version = 2")
        target_policy = _target_policy_for(snapshot, source_target)
        environment_v = _validate_environment_selector(environment)
        if not target_policy.queues:
            raise _denied("target has no canonical Slurm queues")
        draft_source_queue, source_profile = _v2_source_queue_for(
            snapshot, principal, source_target, partition_v
        )
        if environment_v is not None:
            if not isinstance(source_profile, QueueProfile):
                raise PlanInvalid("queue does not provide environments")
            if (
                environment_v not in source_profile.environments
                or not environment_granted(
                    _client_policy_for(snapshot, principal),
                    source_target,
                    draft_source_queue,
                    environment_v,
                )
            ):
                raise PolicyError("not_found", "environment not found")
        draft_partition = source_profile.partition
        test_policy = source_profile.test
        if association_v is not None and test_policy is not None:
            if not _association_allowed_by_test_policy(
                test_policy, association_v
            ):
                raise _denied("association is not approved for this partition")

        previous_id: str | None = None
        previous_revision: int | None = None
        prev_mapping: str | None = None
        prev_evidence: Mapping[str, object] | None = None
        if previous is not None:
            if isinstance(previous, str):
                previous_id = previous
            elif isinstance(previous, Mapping):
                unknown = sorted(
                    str(k) for k in set(previous) - {"draft_id", "revision"}
                )
                if unknown:
                    raise _invalid("previous reference has unsupported fields")
                pid = previous.get("draft_id")
                if not isinstance(pid, str):
                    raise _invalid("previous draft_id must be a string")
                previous_id = pid
                prev_rev_raw = previous.get("revision")
                if prev_rev_raw is not None:
                    if (
                        isinstance(prev_rev_raw, bool)
                        or not isinstance(prev_rev_raw, int)
                        or prev_rev_raw < 1
                    ):
                        raise _invalid("previous revision must be a positive integer")
                    previous_revision = prev_rev_raw
            else:
                raise _invalid("previous must be a draft id or reference object")
            if not _DRAFT_ID_RE.fullmatch(previous_id):
                raise _draft_not_found()
            with self._store.locked():
                prev_record = self._store.load(previous_id)
            if prev_record is None or prev_record.get("principal") != principal:
                raise _draft_not_found()
            if prev_record.get("revoked"):
                raise PolicyError("draft_revoked", "draft has been revoked")
            if when >= float(prev_record.get("expires_at", 0)):
                raise PolicyError("draft_expired", "draft has expired")
            latest_num = int(prev_record.get("latest_revision", 0))
            if previous_revision is not None and previous_revision != latest_num:
                raise PolicyError("stale_draft", "draft revision is not current")
            if (
                source_target != prev_record.get("source_target")
                or draft_partition != prev_record.get("partition")
                or name_v != prev_record.get("name")
            ):
                raise _invalid(
                    "previous draft identity must match source, partition and name"
                )
            if draft_source_queue != prev_record.get("source_queue"):
                raise _invalid(
                    "previous draft identity must match source queue"
                )
            prev_latest = (prev_record.get("revisions") or {}).get(str(latest_num))
            if not isinstance(prev_latest, Mapping):
                raise _draft_not_found()
            prev_mapping = prev_latest.get("render", {}).get(
                "mapping_representation"
            )
            prev_evidence = prev_latest.get("test_evidence")

        # Discovery inventory only (no allocation, test or submit).
        inventory = await self._inspection.inventory(
            snapshot,
            principal,
            source_target,
            partition=draft_source_queue,
            environment=environment_v,
            now=when,
        )
        if inventory.observed_at is None:
            raise PolicyError("unavailable", "scheduler inventory is unavailable")
        row = next(
            (
                item
                for item in inventory.partitions
                if isinstance(item, Mapping)
                and item.get("partition") == draft_partition
            ),
            None,
        )
        if row is None:
            raise PolicyError("not_found", "partition not found")
        observed_at = str(inventory.observed_at)
        queue_metadata: dict[str, object] = {}
        raw_qm = row.get("queue_metadata")
        if isinstance(raw_qm, Mapping) and isinstance(
            raw_qm.get(draft_source_queue), Mapping
        ):
            queue_metadata = dict(raw_qm[draft_source_queue])
        elif isinstance(inventory.selection, Mapping):
            sel_queues = inventory.selection.get("queues")
            if isinstance(sel_queues, Mapping) and isinstance(
                sel_queues.get(draft_source_queue), Mapping
            ):
                queue_metadata = dict(sel_queues[draft_source_queue])
        candidates = []
        provenance = ""
        own_unavailable = False
        if association_v is None:
            candidates = _test_policy_candidates(test_policy)
            if test_policy is not None and candidates:
                provenance = "operator-approved test policy"
            client_policy_v2 = _client_policy_for(snapshot, principal)
            qacc = queue_access(client_policy_v2, source_target, draft_source_queue)
            inspect_policy = target_policy.inspect
            allow_own = (
                inspect_policy is not None
                and "own-associations" in inspect_policy.fields
                and qacc is not None
                and qacc.associations
            )
            if allow_own:
                rows_acc: list[Mapping[str, object]] | None = []
                seen_cursors: set[str] = set()
                cursor: str | None = None
                complete = False
                try:
                    for _page_index in range(1024):
                        page = await self._inspection.inspect(
                            snapshot,
                            principal,
                            source_target,
                            "own_associations",
                            partition=draft_source_queue,
                            cursor=cursor,
                            now=when,
                        )
                        if page.unavailable or _inspection_page_incomplete(page):
                            own_unavailable = True
                            rows_acc = None
                            break
                        if rows_acc is not None:
                            rows_acc.extend(page.rows)
                        next_cursor = getattr(page, "next_cursor", None)
                        if next_cursor is None:
                            complete = True
                            break
                        if (
                            not isinstance(next_cursor, str)
                            or not next_cursor
                            or next_cursor in seen_cursors
                        ):
                            own_unavailable = True
                            rows_acc = None
                            break
                        seen_cursors.add(next_cursor)
                        cursor = next_cursor
                    else:
                        own_unavailable = True
                        rows_acc = None
                except asyncio.CancelledError:
                    raise
                except Exception:
                    own_unavailable = True
                    rows_acc = None
                rows: Sequence[Mapping[str, object]] | None = (
                    rows_acc if complete and rows_acc is not None else None
                )
                pairs: set[tuple[str, str]] = set()
                if rows:
                    for assoc_row in rows:
                        if not isinstance(assoc_row, Mapping):
                            continue
                        rpart = assoc_row.get("partition")
                        if rpart not in (
                            None,
                            "",
                            draft_partition,
                            draft_source_queue,
                        ):
                            continue
                        acct_raw = assoc_row.get("account")
                        qos_raw = assoc_row.get("qos") or assoc_row.get(
                            "default_qos"
                        )
                        if not isinstance(acct_raw, str) or not isinstance(
                            qos_raw, str
                        ):
                            continue
                        try:
                            acct = validate_literal_name(
                                acct_raw, what="account name"
                            )
                        except ConfigError:
                            continue
                        # sacctmgr reports an association's QOS set as a
                        # comma-separated list; select only literal entries
                        # admitted by the test policy, never the joined string.
                        for qos_item in qos_raw.split(","):
                            qos_text = qos_item.strip()
                            if not qos_text:
                                continue
                            try:
                                qos = validate_literal_name(
                                    qos_text, what="qos name"
                                )
                            except ConfigError:
                                continue
                            if (
                                test_policy is not None
                                and not _association_allowed_by_test_policy(
                                    test_policy,
                                    Association(acct, False, qos, False),
                                )
                            ):
                                continue
                            pairs.add((acct, qos))
                if pairs:
                    candidates = sorted(pairs)
                    provenance = (
                        "observed own-associations intersected with approved policy"
                        if test_policy is not None
                        else "observed own-associations"
                    )
                elif test_policy is not None:
                    candidates = _test_policy_candidates(test_policy)
                    provenance = "operator-approved test policy"
                else:
                    candidates = []
                    provenance = "unresolved"
            elif test_policy is None:
                provenance = "unresolved"
        context = _v2_candidate_render_context(
            snapshot=snapshot,
            principal=principal,
            source_target=source_target,
            source_queue=draft_source_queue,
            partition=draft_partition,
            name=name_v,
            inventory_row=row,
            queue_metadata=queue_metadata,
            observed_at=observed_at,
            test_policy=test_policy,
            environment_name=environment_v,
            overrides=overrides_v,
            walltime=walltime_v,
            walltime_minutes=walltime_minutes,
            association_arg=association_v,
            association_candidates=candidates,
            association_provenance=provenance,
            association_confirmed=bool(association_confirmed),
            own_association_unavailable=own_unavailable,
            previous_mapping=prev_mapping,
            previous_evidence=prev_evidence,
        )
        confirmed_context = None
        if (
            association_v is not None
            and not association_confirmed
            and context.get("association_source") == "client-proposed"
        ):
            # Pre-render the operator-confirmed variant from the same frozen
            # snapshot/inventory inputs.  It stays server-side until an
            # administrator explicitly confirms the association.
            confirmed_context = _v2_candidate_render_context(
                snapshot=snapshot,
                principal=principal,
                source_target=source_target,
                source_queue=draft_source_queue,
                partition=draft_partition,
                name=name_v,
                inventory_row=row,
                queue_metadata=queue_metadata,
                observed_at=observed_at,
                test_policy=test_policy,
                environment_name=environment_v,
                overrides=overrides_v,
                walltime=walltime_v,
                walltime_minutes=walltime_minutes,
                association_arg=association_v,
                association_candidates=candidates,
                association_provenance=provenance,
                association_confirmed=True,
                own_association_unavailable=own_unavailable,
                previous_mapping=prev_mapping,
                previous_evidence=prev_evidence,
            )
        blocking = list(context["blocking_unresolved"])
        operator_resolved = list(context["operator_unresolved"])
        _preview_error, preview_plan = _validate_candidate_render_plan(
            context,
            principal=principal,
            blocking=blocking,
        )

        status_base = (
            "incomplete" if (blocking or operator_resolved) else "complete"
        )
        public_artifacts = _build_artifacts(
            context,
            redact=True,
            status=status_base,
            tested_shapes=(),
            full_operator=False,
        )
        defaults = self._draft_defaults(snapshot)
        response_limit = int(
            getattr(defaults, "response_max_bytes", DEFAULT_RESPONSE_MAX_BYTES)
            or DEFAULT_RESPONSE_MAX_BYTES
        )
        total_size = sum(
            len(text.encode("utf-8"))
            for text in (
                public_artifacts.toml_fragment,
                public_artifacts.acl_patch,
                public_artifacts.report,
                public_artifacts.installer or "",
                public_artifacts.queue_profile_fragment or "",
            )
        )
        if total_size > response_limit:
            raise PolicyError("plan_invalid", "generated draft artifacts exceed the size bound")

        with self._store.locked():
            revision: int
            if previous_id is not None:
                record = self._store.load(previous_id)
                if record is None or record.get("principal") != principal:
                    raise _draft_not_found()
                if record.get("revoked"):
                    raise PolicyError("draft_revoked", "draft has been revoked")
                if when >= float(record.get("expires_at", 0)):
                    raise PolicyError("draft_expired", "draft has expired")
                latest_num = int(record.get("latest_revision", 0))
                if previous_revision is not None and previous_revision != latest_num:
                    raise PolicyError("stale_draft", "draft revision is not current")
                max_revisions = int(
                    getattr(defaults, "max_revisions", MAX_DRAFT_REVISIONS)
                    or MAX_DRAFT_REVISIONS
                )
                if latest_num >= max_revisions:
                    raise PolicyError(
                        "draft_revision_limit",
                        "maximum draft revisions reached",
                    )
                if (
                    source_target != record.get("source_target")
                    or draft_partition != record.get("partition")
                    or name_v != record.get("name")
                ):
                    raise _invalid(
                        "previous draft identity must match source, partition and name"
                    )
                if draft_source_queue != record.get("source_queue"):
                    raise _invalid(
                        "previous draft identity must match source queue"
                    )
                draft_id = str(record["draft_id"])
                revision = latest_num + 1
                expires_at = float(record["expires_at"])
                for old in (record.get("revisions") or {}).values():
                    if isinstance(old, dict):
                        old["superseded"] = True
                        old["tested_shapes"] = []
                        evidence = old.get("test_evidence")
                        if isinstance(evidence, dict) and evidence.get("status") == "passed":
                            evidence["stale_reason"] = "draft_edited"
            else:
                lifetime_minutes = int(
                    getattr(
                        defaults,
                        "lifetime_minutes",
                        DRAFT_LIFETIME_MINUTES,
                    )
                    or DRAFT_LIFETIME_MINUTES
                )
                max_per_source = int(
                    getattr(
                        defaults,
                        "max_live_per_principal_per_source",
                        MAX_LIVE_DRAFTS_PER_PRINCIPAL_SOURCE,
                    )
                    or MAX_LIVE_DRAFTS_PER_PRINCIPAL_SOURCE
                )
                max_total = int(
                    getattr(
                        defaults,
                        "max_live_total_per_principal",
                        MAX_LIVE_DRAFTS_PER_PRINCIPAL,
                    )
                    or MAX_LIVE_DRAFTS_PER_PRINCIPAL
                )
                live_total = 0
                live_source = 0
                for existing in self._store.list_records_for_principal(
                    principal, when=when
                ):
                    if existing.get("revoked"):
                        continue
                    if when >= float(existing.get("expires_at", 0)):
                        continue
                    live_total += 1
                    if existing.get("source_target") == source_target:
                        live_source += 1
                if live_source >= max_per_source or live_total >= max_total:
                    raise PolicyError(
                        "draft_limit_exceeded",
                        "live draft limit reached",
                    )
                draft_id = "draft-" + secrets.token_urlsafe(18)
                revision = 1
                expires_at = when + lifetime_minutes * 60.0
                record = {
                    "version": 1,
                    "draft_id": draft_id,
                    "principal": principal,
                    "source_target": source_target,
                    "partition": draft_partition,
                    "name": name_v,
                    "queue_alias": context["queue_alias"],
                    "source_queue": context.get("source_queue"),
                    "created_at": when,
                    "expires_at": expires_at,
                    "source_revision": context["source_revision"],
                    "policy_revision": context["policy_revision"],
                    "latest_revision": 0,
                    "revoked": False,
                    "revoked_reason": None,
                    "revoked_at": None,
                    "attempt_count": 0,
                    "attempt_timestamps": [],
                    "revisions": {},
                }
            rev_record = {
                "revision": revision,
                "digest": context["digest"],
                "digest_payload": context["digest_payload"],
                "render": context,
                "spec": context["spec"],
                "resolved_resources": _resolved_resources(preview_plan),
                "status": status_base,
                "blocking_unresolved": blocking,
                "operator_unresolved": operator_resolved,
                "redaction_markers": list(context["redaction_markers"]),
                "tested_shapes": [],
                "test_evidence": None,
                "invalidated": False,
                "invalidated_reason": None,
                "site_unsupported": False,
                "superseded": False,
                "created_at": when,
            }
            if confirmed_context is not None:
                rev_record["confirmed_render"] = confirmed_context
            record["revisions"][str(revision)] = rev_record
            record["latest_revision"] = revision
            record["source_revision"] = context["source_revision"]
            record["policy_revision"] = context["policy_revision"]
            self._store.save(record)
            return self._view_revision(
                record, rev_record, when=when, snapshot=None, redact=True
            )

    def confirm_association(
        self,
        draft_id: str,
        *,
        revision: int | None = None,
        source_target: str | None = None,
        now: object = None,
        snapshot: PolicySnapshot | None = None,
    ) -> DraftRevision:
        """Operator confirmation of a client-proposed account/QoS association."""
        when = self._now(now)
        if revision is not None and (
            isinstance(revision, bool)
            or not isinstance(revision, int)
            or revision < 1
        ):
            raise _invalid("revision must be a positive integer")
        owner = self.owner_of(
            draft_id, source_target=source_target, now=when
        )
        with self._store.locked():
            record = self._store.load(draft_id)
            if record is None or record.get("principal") != owner:
                raise _draft_not_found()
            if record.get("revoked"):
                raise PolicyError("draft_revoked", "draft has been revoked")
            if when >= float(record.get("expires_at", 0)):
                raise PolicyError("draft_expired", "draft has expired")
            latest = int(record.get("latest_revision", 0))
            target_revision = latest if revision is None else revision
            rev = (record.get("revisions") or {}).get(str(target_revision))
            if not isinstance(rev, dict):
                raise _draft_not_found()
            self._verify_revision_integrity(record, rev)
            if target_revision != latest:
                raise PolicyError(
                    "stale_draft", "draft revision is not current"
                )
            render = rev["render"]
            if snapshot is not None:
                if str(snapshot.revision) != str(record.get("policy_revision")):
                    raise StalePolicy("draft policy revision is stale")
                _require_current_source_revision(
                    snapshot, str(record["source_target"]), render
                )
            if render.get("association_confirmed") is True:
                return self._view_revision(
                    record,
                    rev,
                    when=when,
                    snapshot=snapshot,
                    redact=True,
                )
            if render.get("association_source") != "client-proposed":
                raise PolicyError(
                    "invalid_request",
                    "draft association does not require operator confirmation",
                )
            confirmed = rev.get("confirmed_render")
            if not isinstance(confirmed, Mapping):
                raise PolicyError(
                    "stale_draft",
                    "draft confirmation state is unavailable; create a fresh revision",
                )
            confirmed = dict(confirmed)
            probe = dict(rev)
            probe["render"] = confirmed
            probe["digest"] = confirmed.get("digest")
            probe["digest_payload"] = confirmed.get("digest_payload")
            self._verify_revision_integrity(record, probe)
            blocking = list(confirmed.get("blocking_unresolved") or ())
            operator_resolved = list(
                confirmed.get("operator_unresolved") or ()
            )
            _validate_candidate_render_plan(
                confirmed,
                principal=str(record["principal"]),
                blocking=blocking,
            )
            rev["render"] = confirmed
            rev["digest"] = confirmed["digest"]
            rev["digest_payload"] = confirmed["digest_payload"]
            rev["blocking_unresolved"] = blocking
            rev["operator_unresolved"] = operator_resolved
            rev["status"] = (
                "incomplete"
                if (blocking or operator_resolved)
                else "complete"
            )
            rev["tested_shapes"] = []
            evidence = rev.get("test_evidence")
            if isinstance(evidence, dict):
                evidence["stale_reason"] = "association_confirmed"
            rev.pop("confirmed_render", None)
            self._store.save(record)
            return self._view_revision(
                record,
                rev,
                when=when,
                snapshot=snapshot,
                redact=True,
            )

    def get(
        self,
        principal: str,
        draft_id: str,
        revision: int | None = None,
        *,
        now: object = None,
        snapshot: PolicySnapshot | None = None,
    ) -> DraftRevision:
        when = self._now(now)
        with self._store.locked():
            record, rev = self._load_owned(
                principal, draft_id, when=when, revision=revision
            )
            self._verify_revision_integrity(record, rev)
            return self._view_revision(
                record, rev, when=when, snapshot=snapshot, redact=True
            )

    def owner_of(
        self,
        draft_id: str,
        *,
        source_target: str | None = None,
        now: object = None,
    ) -> str:
        """Return the owner principal of a stored draft (operator lookup).

        This is the public replacement for reaching into the draft store.  The
        same ``not_found`` error is raised for an absent draft, a malformed
        record, an empty owner or a source-target mismatch so callers cannot
        distinguish hidden drafts.
        """
        self._now(now)
        if not isinstance(draft_id, str) or not _DRAFT_ID_RE.fullmatch(draft_id):
            raise _draft_not_found()
        try:
            with self._store.locked():
                record = self._store.load(draft_id)
        except Exception:  # noqa: BLE001 - fail closed as not found
            record = None
        if not isinstance(record, Mapping):
            raise _draft_not_found()
        if (
            source_target is not None
            and record.get("source_target") != source_target
        ):
            raise _draft_not_found()
        owner = record.get("principal")
        if not isinstance(owner, str) or not owner.strip():
            raise _draft_not_found()
        return owner

    def export_artifacts(
        self,
        draft_id: str,
        *,
        revision: int | None = None,
        source_target: str | None = None,
        now: object = None,
        snapshot: PolicySnapshot | None = None,
    ) -> tuple[DraftRevision, DraftArtifacts]:
        """Public operator export path: full unredacted artifacts for a draft.

        Only the gateway's administrator path or the local operator command
        should call this.  Ownership is resolved through :meth:`owner_of`; the
        revision, expiry, revocation, integrity and optional policy/source
        checks are then enforced exactly as for :meth:`get` and
        :meth:`render_installer_artifacts`.
        """
        when = self._now(now)
        owner = self.owner_of(
            draft_id, source_target=source_target, now=when
        )
        revision_obj = self.get(
            owner, draft_id, revision, now=when, snapshot=snapshot
        )
        artifacts = self.render_installer_artifacts(
            revision_obj,
            redact=False,
            now=when,
            principal=owner,
            snapshot=snapshot,
        )
        return revision_obj, artifacts

    async def validate_offline(
        self,
        draft_revision: DraftRevision,
        *,
        principal: str | None = None,
        now: object = None,
        snapshot: PolicySnapshot | None = None,
    ) -> Mapping[str, object]:
        when = self._now(now)
        if not isinstance(draft_revision, DraftRevision):
            raise _invalid("draft_revision must be a DraftRevision")
        with self._store.locked():
            record = self._store.load(draft_revision.draft_id)
            if record is None:
                raise _draft_not_found()
            if principal is not None and record.get("principal") != principal:
                raise _draft_not_found()
            rev = (record.get("revisions") or {}).get(
                str(draft_revision.revision)
            )
            if not isinstance(rev, dict):
                raise _draft_not_found()
            self._verify_revision_integrity(record, rev)
            self._validate_revision_object(draft_revision, record, rev)
            if snapshot is not None and str(snapshot.revision) != str(
                record.get("policy_revision")
            ):
                raise StalePolicy("draft policy revision is stale")
            if snapshot is not None:
                _require_current_source_revision(
                    snapshot, str(record["source_target"]), rev["render"]
                )
            view = self._view_revision(
                record, rev, when=when, snapshot=snapshot, redact=True
            )
            render = rev["render"]
            test_ctx = render["test_context"]
            spec = render["spec"]
            issues: list[str] = []
            plan: EffectivePlan | None = None
            default_plan: EffectivePlan | None = None
            syntax_ok = True
            plan_valid = False
            plan_kwargs = _candidate_plan_kwargs(render)
            try:
                plan = _resolve_candidate_plan(
                    fragment_text=str(render["fragment_public"]),
                    target_name=str(render["target_name"]),
                    queue_alias=str(render["queue_alias"]),
                    principal=str(record["principal"]),
                    pool_name=test_ctx.get("pool_name"),
                    pool_raw=test_ctx.get("pool_raw"),
                    overrides=spec["overrides"],
                    walltime=spec["walltime"],
                    mode="preview",
                    **plan_kwargs,
                )
                plan_valid = True
                if spec["overrides"] or spec["walltime"] is not None:
                    default_plan = _resolve_candidate_plan(
                        fragment_text=str(render["fragment_public"]),
                        target_name=str(render["target_name"]),
                        queue_alias=str(render["queue_alias"]),
                        principal=str(record["principal"]),
                        pool_name=test_ctx.get("pool_name"),
                        pool_raw=test_ctx.get("pool_raw"),
                        overrides={},
                        walltime=None,
                        mode="preview",
                        **plan_kwargs,
                    )
                else:
                    default_plan = plan
            except PolicyError as exc:
                issues.append(exc.code)
                if isinstance(exc, _CandidateSyntaxInvalid):
                    syntax_ok = False
                elif exc.code == "plan_invalid":
                    syntax_ok = True
                else:
                    syntax_ok = False
            tested_evidence = rev.get("test_evidence")
            tested_digest = (
                tested_evidence.get("plan_digest")
                if isinstance(tested_evidence, Mapping)
                and tested_evidence.get("status") == "passed"
                and not tested_evidence.get("stale_reason")
                else None
            )
            tested_match = None
            if tested_digest is not None and plan is not None:
                tested_match = tested_digest == plan.plan_digest
                if not tested_match:
                    issues.append("tested_digest_mismatch")
            elif tested_digest is not None and plan is None:
                tested_match = False
            deployable = (
                view.status == "complete"
                and plan_valid
                and tested_match is not False
            )
            untested_shapes: list[str] = []
            if plan is not None and default_plan is not None:
                if _shape_label(default_plan) != _shape_label(plan):
                    untested_shapes.append(_shape_label(default_plan))
            summary = None
            if plan is not None:
                summary = {
                    "target": plan.target,
                    "queue": plan.queue,
                    "partition": plan.partition,
                    "association": _association_to_dict(plan.association),
                    "node_shape": {
                        "cpus": plan.node_shape.cpus,
                        "gpus": plan.node_shape.gpus,
                        "memory_mib": plan.node_shape.memory_mib,
                    },
                    "resources": {
                        "nodes": plan.resources.nodes,
                        "gpus": plan.resources.gpus,
                        "cpus": plan.resources.cpus,
                        "memory_mib": plan.resources.memory_mib,
                    },
                    "walltime_minutes": plan.walltime_minutes,
                    "plan_digest": plan.plan_digest,
                    "policy_revision": plan.policy_revision,
                }
            return {
                "draft_id": draft_revision.draft_id,
                "revision": draft_revision.revision,
                "status": view.status,
                "syntax_ok": bool(syntax_ok),
                "plan_valid": bool(plan_valid),
                "deployable": bool(deployable),
                "toml_round_trip": bool(plan_valid and tested_match is not False),
                "plan_digest": plan.plan_digest if plan is not None else None,
                "default_plan_digest": (
                    default_plan.plan_digest if default_plan is not None else None
                ),
                "tested_digest": tested_digest,
                "tested_match": tested_match,
                "tested_shapes": list(view.tested_shapes),
                "untested_shapes": untested_shapes,
                "issues": issues,
                "plan_summary": summary,
                "toml_fragment_digest": _sha256_text(render["fragment_public"]),
            }

    async def test_draft(
        self,
        snapshot: PolicySnapshot,
        principal: str,
        target: str,
        draft_id: str,
        revision: int,
        *,
        now: object = None,
    ) -> SchedulerTestResult:
        when = self._now(now)
        if not isinstance(snapshot, PolicySnapshot):
            raise _invalid("snapshot must be a PolicySnapshot")
        if not isinstance(target, str):
            raise _invalid("target must be a string")
        if not _is_v2_snapshot(snapshot):
            raise _denied("drafts require config-version = 2")
        target_config = _require_source_access(snapshot, principal, target)
        if (
            isinstance(revision, bool)
            or not isinstance(revision, int)
            or revision < 1
        ):
            raise _invalid("revision must be a positive integer")
        with self._store.locked():
            record, rev = self._load_owned(
                principal, draft_id, when=when, revision=revision
            )
            self._verify_revision_integrity(record, rev)
        if target != record.get("source_target"):
            raise PolicyError(
                "operation_denied", "test target does not match draft source"
            )
        if record.get("revoked"):
            raise PolicyError("draft_revoked", "draft has been revoked")
        if when >= float(record.get("expires_at", 0)):
            raise PolicyError("draft_expired", "draft has expired")
        if rev.get("invalidated"):
            raise PolicyError("draft_invalidated", "draft revision was rejected")
        if revision != int(record.get("latest_revision", 0)):
            raise PolicyError("stale_draft", "draft revision is not current")
        render = rev["render"]
        if int(render.get("config_version", 0) or 0) != 2:
            raise _denied("draft revisions require config-version = 2")
        partition = str(render["partition"])
        target_policy = _target_policy_for(snapshot, target)
        test_policy: TestPolicy | None = None
        source_queue = render.get("source_queue") or record.get("source_queue")
        if (
            not isinstance(source_queue, str)
            or source_queue not in target_policy.queues
            or not queue_visible(snapshot, principal, target, source_queue)
        ):
            self._invalidate_success(
                draft_id,
                revision,
                reason="discovery_revoked",
                when=when,
            )
            raise PolicyError("not_found", "partition not found")
        try:
            _require_source_access(snapshot, principal, target)
        except PolicyError:
            self._invalidate_success(
                draft_id,
                revision,
                reason="discovery_revoked",
                when=when,
            )
            raise
        test_policy, denial = _v2_source_test_policy(
            snapshot, principal, target, source_queue
        )
        if denial == "not_found":
            self._invalidate_success(
                draft_id,
                revision,
                reason="discovery_revoked",
                when=when,
            )
            raise PolicyError("not_found", "partition not found")
        if test_policy is None:
            self._invalidate_success(
                draft_id,
                revision,
                reason="test_grant_revoked",
                when=when,
            )
            if denial == "test_disabled":
                raise _denied("scheduler testing is not enabled")
            raise _denied("scheduler testing is not permitted")
        if render.get("blocking_unresolved"):
            raise PolicyError(
                "draft_incomplete",
                "draft has unresolved decisions; create a fresh revision",
            )
        association = _association_from_dict(render["association"])
        if not _association_allowed_by_test_policy(test_policy, association):
            self._invalidate_success(
                draft_id,
                revision,
                reason="association_revoked",
                when=when,
            )
            raise _denied("scheduler testing is not permitted for this association")
        if str(snapshot.revision) != str(record.get("policy_revision")):
            self._invalidate_success(
                draft_id,
                revision,
                reason="stale_policy",
                when=when,
            )
            raise StalePolicy("draft policy revision is stale")
        current_source_revision = _source_revision_for(
            target_config, target_policy
        )
        if render.get("source_revision") != current_source_revision:
            self._invalidate_success(
                draft_id,
                revision,
                reason="stale_source",
                when=when,
            )
            raise StalePolicy("source target configuration changed")
        test_ctx = render["test_context"]
        spec = render["spec"]
        plan_kwargs = _candidate_plan_kwargs(render)
        plan = _resolve_candidate_plan(
            fragment_text=str(render["fragment_public"]),
            target_name=str(render["target_name"]),
            queue_alias=str(render["queue_alias"]),
            principal=principal,
            pool_name=test_ctx.get("pool_name"),
            pool_raw=test_ctx.get("pool_raw"),
            overrides=spec["overrides"],
            walltime=spec["walltime"],
            mode="test",
            **plan_kwargs,
        )
        plan_resources = _resolved_resources(plan)
        rendered = plan.rendered
        transport = self._transport_for()
        if transport is None:
            self._invalidate_success(
                draft_id,
                revision,
                reason="site_unsupported",
                when=when,
            )
            return _test_result_from_code(
                status="unsupported",
                plan_digest=plan.plan_digest,
                now=when,
                code="operator_action_required",
                resources=plan_resources,
            )
        allowed, expected_parser = await _capability_allows_test_async(
            transport,
            target_config,
            require_environment_support=bool(plan.environment is not None),
        )
        if not allowed:
            self._invalidate_success(
                draft_id,
                revision,
                reason="site_unsupported",
                when=when,
            )
            with self._store.locked():
                record2 = self._store.load(draft_id)
                if record2 is not None:
                    rev2 = record2["revisions"].get(str(revision))
                    if isinstance(rev2, dict):
                        rev2["site_unsupported"] = True
                        rev2["site_unsupported_code"] = "unsupported_capability"
                        self._store.save(record2)
            return _test_result_from_code(
                status="unsupported",
                plan_digest=plan.plan_digest,
                now=when,
                code="unsupported_capability",
                resources=plan_resources,
            )

        defaults = self._draft_defaults(snapshot)
        attempt_limit, min_interval = _effective_test_limits(
            test_policy, defaults
        )
        lifetime_minutes = int(
            getattr(defaults, "lifetime_minutes", DRAFT_LIFETIME_MINUTES)
            or DRAFT_LIFETIME_MINUTES
        )
        lifetime_seconds = lifetime_minutes * 60.0
        route_sem = self._test_route_semaphore(snapshot, target_config, target)
        pool_id = target_policy.resource_pool
        with self._store.locked():
            record = self._store.load(draft_id)
            if record is None or record.get("principal") != principal:
                raise _draft_not_found()
            rev = (record.get("revisions") or {}).get(str(revision))
            if not isinstance(rev, dict):
                raise _draft_not_found()
            if record.get("revoked"):
                raise PolicyError("draft_revoked", "draft has been revoked")
            if when >= float(record.get("expires_at", 0)):
                raise PolicyError("draft_expired", "draft has expired")
            if rev.get("invalidated"):
                raise PolicyError("draft_invalidated", "draft revision was rejected")
            if revision != int(record.get("latest_revision", 0)):
                raise PolicyError("stale_draft", "draft revision is not current")
            ledger = self._store.load_attempts()
            draft_key = _draft_attempt_key(principal, target, partition)
            raw_stamps = ledger["draft_attempts"].get(draft_key, [])
            clamped_stamps = [min(t, when) for t in raw_stamps]
            stamps = [
                t
                for t in clamped_stamps
                if 0 <= when - t < lifetime_seconds
            ]
            last_key = _attempt_key(principal, target, partition)
            last = ledger["last"].get(last_key)
            ledger_clamped = False
            if clamped_stamps != raw_stamps:
                ledger["draft_attempts"][draft_key] = clamped_stamps
                ledger_clamped = True
            if last is not None and last > when:
                # A backward wall-clock step must not leave future-dated
                # attempt timestamps alive until the clock catches up again.
                last = when
                ledger["last"][last_key] = when
                ledger_clamped = True
            if ledger_clamped:
                self._store.save_attempts(ledger)
            if len(stamps) >= attempt_limit:
                raise PolicyError(
                    "test_attempts_exhausted",
                    "draft scheduler test attempt budget exhausted",
                )
            if last is not None and when - last < min_interval:
                retry = math.ceil(min_interval - (when - last))
                retry = min(_RATE_RETRY_MAX, max(1, retry))
                raise PolicyError(
                    "rate_limited",
                    "minimum scheduler test interval has not elapsed",
                    retry_after=retry,
                )
            if pool_id is not None:
                limiter = self._limiter_for()
                if limiter is None:
                    raise PolicyError(
                        "rate_limit_unavailable",
                        "rate limiter is unavailable",
                    )
                decision = limiter.consume(  # type: ignore[attr-defined]
                    pool_id,
                    principal,
                    "tests",
                    REMOTE_COSTS["test_only"],
                    now=when,
                    snapshot=snapshot,
                )
                if not decision.allowed:
                    retry = decision.retry_after
                    if retry is not None:
                        retry = min(_RATE_RETRY_MAX, max(1, int(retry)))
                    raise PolicyError(
                        "rate_limited",
                        "scheduler test rate limit exceeded",
                        retry_after=retry,
                    )
            record["attempt_count"] = int(record.get("attempt_count", 0)) + 1
            record["attempt_timestamps"] = (
                list(record.get("attempt_timestamps") or []) + [when]
            )[-attempt_limit:]
            ledger["last"][last_key] = when
            ledger["draft_attempts"][draft_key] = (
                stamps + [when]
            )[-attempt_limit:]
            self._store.save(record)
            self._store.save_attempts(ledger)

        inspect_policy = target_policy.inspect
        timeout_s = (
            float(inspect_policy.timeout_seconds)
            if inspect_policy is not None
            else 10.0
        )
        grace = _process_kill_grace_seconds(defaults)
        request_id = "test-" + secrets.token_hex(16)
        async with route_sem:
            raw_result = await self._invoke_test_transport(
                transport,
                target_config,
                plan,
                rendered,
                request_id=request_id,
                timeout_s=timeout_s,
                grace=grace,
            )
        mapped = _map_remote_result(
            raw_result,
            plan_digest=plan.plan_digest,
            now=when,
            expected_parser_version=expected_parser,
            resources=plan_resources,
        )
        if mapped.status == "passed":
            try:
                round_trip = _resolve_candidate_plan(
                    fragment_text=str(render["fragment_public"]),
                    target_name=str(render["target_name"]),
                    queue_alias=str(render["queue_alias"]),
                    principal=principal,
                    pool_name=test_ctx.get("pool_name"),
                    pool_raw=test_ctx.get("pool_raw"),
                    overrides=spec["overrides"],
                    walltime=spec["walltime"],
                    mode="preview",
                    **plan_kwargs,
                )
                if round_trip.plan_digest != plan.plan_digest:
                    mapped = _test_result_from_code(
                        status="inconclusive",
                        plan_digest=plan.plan_digest,
                        now=when,
                        code="round_trip_mismatch",
                        resources=plan_resources,
                    )
            except PolicyError:
                mapped = _test_result_from_code(
                    status="inconclusive",
                    plan_digest=plan.plan_digest,
                    now=when,
                    code="round_trip_failed",
                    resources=plan_resources,
                )
        evidence = _test_result_evidence(mapped)
        with self._store.locked():
            record = self._store.load(draft_id)
            if (
                record is not None
                and record.get("principal") == principal
                and not record.get("revoked")
                and when < float(record.get("expires_at", 0))
            ):
                rev = (record.get("revisions") or {}).get(str(revision))
                if (
                    isinstance(rev, dict)
                    and not rev.get("invalidated")
                    and not rev.get("superseded")
                    and revision == int(record.get("latest_revision", 0))
                ):
                    rev["test_evidence"] = evidence
                    if mapped.status == "passed":
                        label = _shape_label(plan)
                        shapes = list(rev.get("tested_shapes") or [])
                        if label not in shapes:
                            shapes.append(label)
                        rev["tested_shapes"] = shapes
                        rev["site_unsupported"] = False
                    elif mapped.status == "rejected":
                        rev["tested_shapes"] = []
                        rev["invalidated"] = True
                        rev["invalidated_reason"] = "test_rejected"
                    elif mapped.status == "unsupported":
                        rev["tested_shapes"] = []
                        rev["site_unsupported"] = True
                        rev["site_unsupported_code"] = (
                            mapped.diagnostics[0].get("code")
                            if mapped.diagnostics
                            else "unsupported"
                        )
                    else:
                        rev["tested_shapes"] = []
                    self._store.save(record)
        return mapped

    async def test_queue(
        self,
        snapshot: PolicySnapshot,
        principal: str,
        target: str,
        queue: str,
        *,
        environment: object = None,
        walltime: object = None,
        overrides: object = None,
        now: object = None,
    ) -> SchedulerTestResult:
        when = self._now(now)
        if not isinstance(snapshot, PolicySnapshot):
            raise _invalid("snapshot must be a PolicySnapshot")
        if not isinstance(target, str):
            raise _invalid("target must be a string")
        if not isinstance(queue, str):
            raise _invalid("queue must be a string")
        try:
            validate_target_name(queue)
        except ConfigError as exc:
            raise _invalid("invalid queue alias") from exc
        if not _is_v2_snapshot(snapshot):
            raise _denied("scheduler testing requires config-version = 2")
        target_config = _require_source_access(snapshot, principal, target)
        target_policy = _target_policy_for(snapshot, target)
        selected_queue = target_policy.queues.get(queue)
        # Placement is admitted only for a runnable queue profile; the queue
        # placement policy (allow/allowlist/deny) is enforced by the resolver.
        overrides_v = _normalize_overrides(
            overrides, allow_placement=isinstance(selected_queue, QueueProfile)
        )
        walltime_v, _minutes = _parse_walltime(walltime)
        environment_v = _validate_environment_selector(environment)
        plan = resolve_effective_plan(
            snapshot,
            PlanInput(
                principal=principal,
                target=target,
                kind="private",
                queue=queue,
                environment=environment_v,
                walltime=walltime_v,
                overrides=overrides_v,
            ),
            mode="test",
        )
        plan_resources = _resolved_resources(plan)
        profile = target_policy.queues.get(plan.queue)
        if profile is None:
            raise PolicyError("not_found", "queue not found")
        test_policy = profile.test
        if test_policy is None:
            raise _denied("scheduler testing is not enabled")
        if plan.environment is not None and not environment_granted(
            _client_policy_for(snapshot, principal),
            target,
            plan.queue,
            plan.environment,
        ):
            raise _denied("scheduler testing is not permitted")
        rendered = plan.rendered
        transport = self._transport_for()
        if transport is None:
            return _test_result_from_code(
                status="unsupported",
                plan_digest=plan.plan_digest,
                now=when,
                code="operator_action_required",
                resources=plan_resources,
            )
        allowed, expected_parser = await _capability_allows_test_async(
            transport,
            target_config,
            require_environment_support=bool(plan.environment is not None),
        )
        if not allowed:
            return _test_result_from_code(
                status="unsupported",
                plan_digest=plan.plan_digest,
                now=when,
                code="unsupported_capability",
                resources=plan_resources,
            )
        defaults = self._draft_defaults(snapshot)
        attempt_limit, min_interval = _effective_test_limits(
            test_policy, defaults
        )
        lifetime_minutes = int(
            getattr(defaults, "lifetime_minutes", DRAFT_LIFETIME_MINUTES)
            or DRAFT_LIFETIME_MINUTES
        )
        lifetime_seconds = lifetime_minutes * 60.0
        route_sem = self._test_route_semaphore(snapshot, target_config, target)
        pool_id = target_policy.resource_pool
        with self._store.locked():
            ledger = self._store.load_attempts()
            last_key = _attempt_key(principal, target, plan.partition)
            last = ledger["last"].get(last_key)
            ledger_clamped = False
            if last is not None and last > when:
                # A backward wall-clock step must not leave future-dated
                # attempt timestamps alive until the clock catches up again.
                last = when
                ledger["last"][last_key] = when
                ledger_clamped = True
            probe_key = _queue_attempt_key(
                principal, target, queue, plan.partition
            )
            raw_stamps = ledger["queue_probes"].get(probe_key, [])
            clamped_stamps = [min(t, when) for t in raw_stamps]
            stamps = [
                t
                for t in clamped_stamps
                if 0 <= when - t < lifetime_seconds
            ]
            if clamped_stamps != raw_stamps:
                ledger["queue_probes"][probe_key] = clamped_stamps
                ledger_clamped = True
            if ledger_clamped:
                self._store.save_attempts(ledger)
            if last is not None and when - last < min_interval:
                retry = math.ceil(min_interval - (when - last))
                retry = min(_RATE_RETRY_MAX, max(1, retry))
                raise PolicyError(
                    "rate_limited",
                    "minimum scheduler test interval has not elapsed",
                    retry_after=retry,
                )
            if len(stamps) >= attempt_limit:
                raise PolicyError(
                    "test_attempts_exhausted",
                    "configured queue scheduler test allowance exhausted",
                )
            if pool_id is not None:
                limiter = self._limiter_for()
                if limiter is None:
                    raise PolicyError(
                        "rate_limit_unavailable",
                        "rate limiter is unavailable",
                    )
                decision = limiter.consume(  # type: ignore[attr-defined]
                    pool_id,
                    principal,
                    "tests",
                    REMOTE_COSTS["test_only"],
                    now=when,
                    snapshot=snapshot,
                )
                if not decision.allowed:
                    retry = decision.retry_after
                    if retry is not None:
                        retry = min(_RATE_RETRY_MAX, max(1, int(retry)))
                    raise PolicyError(
                        "rate_limited",
                        "scheduler test rate limit exceeded",
                        retry_after=retry,
                    )
            ledger["last"][last_key] = when
            ledger["queue_probes"][probe_key] = (
                stamps + [when]
            )[-attempt_limit:]
            self._store.save_attempts(ledger)
        inspect_policy = target_policy.inspect
        timeout_s = (
            float(inspect_policy.timeout_seconds)
            if inspect_policy is not None
            else 10.0
        )
        grace = _process_kill_grace_seconds(defaults)
        request_id = "test-" + secrets.token_hex(16)
        async with route_sem:
            raw_result = await self._invoke_test_transport(
                transport,
                target_config,
                plan,
                rendered,
                request_id=request_id,
                timeout_s=timeout_s,
                grace=grace,
            )
        return _map_remote_result(
            raw_result,
            plan_digest=plan.plan_digest,
            now=when,
            expected_parser_version=expected_parser,
            resources=plan_resources,
        )

    def render_installer_artifacts(
        self,
        draft_revision: DraftRevision,
        *,
        redact: bool = True,
        now: object = None,
        snapshot: PolicySnapshot | None = None,
        principal: str | None = None,
    ) -> DraftArtifacts:
        when = self._now(now)
        if not isinstance(draft_revision, DraftRevision):
            raise _invalid("draft_revision must be a DraftRevision")
        with self._store.locked():
            record = self._store.load(draft_revision.draft_id)
            if record is None:
                raise _draft_not_found()
            if principal is not None and record.get("principal") != principal:
                raise _draft_not_found()
            rev = (record.get("revisions") or {}).get(
                str(draft_revision.revision)
            )
            if not isinstance(rev, dict):
                raise _draft_not_found()
            self._verify_revision_integrity(record, rev)
            self._validate_revision_object(draft_revision, record, rev)
            if record.get("revoked"):
                raise PolicyError("draft_revoked", "draft has been revoked")
            if when >= float(record.get("expires_at", 0)):
                raise PolicyError("draft_expired", "draft has expired")
            if draft_revision.revision != int(record.get("latest_revision", 0)):
                raise PolicyError("stale_draft", "draft revision is not current")
            if snapshot is not None:
                if str(snapshot.revision) != str(record.get("policy_revision")):
                    raise StalePolicy("draft policy revision is stale")
                try:
                    _require_draft_source_access(
                        snapshot,
                        record["principal"],
                        record["source_target"],
                        rev["render"],
                    )
                except PolicyError as exc:
                    raise _denied("draft source access is no longer permitted") from exc
                _require_current_source_revision(
                    snapshot, str(record["source_target"]), rev["render"]
                )
            if rev.get("invalidated"):
                raise PolicyError("draft_invalidated", "draft revision was rejected")
            view = self._view_revision(
                record,
                rev,
                when=when,
                snapshot=snapshot,
                redact=redact,
                full_operator=not redact,
            )
            return view.artifacts

    def revoke(
        self,
        principal: str,
        draft_id: str,
        *,
        reason: str | None = None,
        now: object = None,
    ) -> DraftRevision:
        when = self._now(now)
        with self._store.locked():
            record, rev = self._load_owned(principal, draft_id, when=when)
            self._verify_revision_integrity(record, rev)
            for item in (record.get("revisions") or {}).values():
                if isinstance(item, dict) and item is not rev:
                    self._verify_revision_integrity(record, item)
            record["revoked"] = True
            record["revoked_reason"] = (
                _safe_token(reason, default="revoked") if reason else "revoked"
            )
            record["revoked_at"] = when
            for item in (record.get("revisions") or {}).values():
                if isinstance(item, dict):
                    item["tested_shapes"] = []
            self._store.save(record)
            return self._view_revision(
                record, rev, when=when, snapshot=None, redact=True
            )

    def list_drafts(
        self,
        principal: str,
        *,
        source_target: str | None = None,
        now: object = None,
        snapshot: PolicySnapshot | None = None,
    ) -> tuple[DraftRevision, ...]:
        when = self._now(now)
        with self._store.locked():
            out: list[DraftRevision] = []
            for record in self._store.list_records_for_principal(
                principal, when=when
            ):
                if record.get("principal") != principal:
                    continue
                if source_target is not None and record.get(
                    "source_target"
                ) != source_target:
                    continue
                latest = int(record.get("latest_revision", 0))
                rev = (record.get("revisions") or {}).get(str(latest))
                if not isinstance(rev, dict):
                    continue
                self._verify_revision_integrity(record, rev)
                out.append(
                    self._view_revision(
                        record, rev, when=when, snapshot=snapshot, redact=True
                    )
                )
            out.sort(key=lambda item: (item.expires_at, item.draft_id))
            return tuple(out)


# ---------------------------------------------------------------------------
# Installer preview / apply engine
# ---------------------------------------------------------------------------


def _atomic_write_text_impl(
    path: Path,
    text: str,
    *,
    mode: int,
    owner: tuple[int, int] | None,
    on_replace: Callable[[], None] | None = None,
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o755)
    desired_owner = owner
    if desired_owner is None:
        try:
            if path.exists() and not path.is_symlink():
                st = path.stat()
                desired_owner = (st.st_uid, st.st_gid)
        except OSError:
            desired_owner = None
    tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}-{uuid.uuid4().hex}")
    data = text.encode("utf-8")
    fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY, mode)
    replaced = False
    try:
        try:
            if desired_owner is not None:
                try:
                    os.fchown(fd, desired_owner[0], desired_owner[1])
                except OSError:
                    st = os.fstat(fd)
                    if (st.st_uid, st.st_gid) != desired_owner:
                        raise
                os.fchmod(fd, mode)
            _write_all(fd, data)
            os.fsync(fd)
        except BaseException:
            with contextlib.suppress(OSError):
                os.close(fd)
            raise
        else:
            os.close(fd)
        with contextlib.suppress(OSError):
            os.chmod(tmp, mode)
        os.replace(tmp, path)
        replaced = True
        if on_replace is not None:
            on_replace()
    finally:
        if not replaced:
            with contextlib.suppress(OSError):
                os.unlink(tmp)
    _fsync_dir(path.parent)


def _atomic_write_text(
    path: Path,
    text: str,
    *,
    mode: int = 0o600,
    on_replace: Callable[[], None] | None = None,
) -> None:
    """Atomically replace ``path``, preserving an existing file's owner."""
    _atomic_write_text_impl(
        path, text, mode=mode, owner=None, on_replace=on_replace
    )


def _atomic_write_text_owned(
    path: Path,
    text: str,
    *,
    mode: int,
    owner: tuple[int, int],
    on_replace: Callable[[], None] | None = None,
) -> None:
    _atomic_write_text_impl(
        path, text, mode=mode, owner=owner, on_replace=on_replace
    )


def _validate_install_paths(
    config_path: Path,
    target_name: str,
    include_entry: str | None,
) -> tuple[Path, str, Path]:
    if not isinstance(config_path, Path):
        config_path = Path(config_path)
    try:
        if config_path.is_symlink():
            raise InstallerError(
                "symlink_rejected", "configuration path must not be a symlink"
            )
        if not config_path.exists():
            raise InstallerError("config_not_found", "configuration file not found")
        if not config_path.is_file():
            raise InstallerError("invalid_config", "configuration path is not a regular file")
        config_stat = config_path.stat()
        mode = config_stat.st_mode
        if mode & 0o022:
            raise InstallerError(
                "unsafe_permissions",
                "configuration file must not be group- or world-writable",
            )
        if os.geteuid() != 0 and config_stat.st_uid != os.geteuid():
            raise InstallerError(
                "unsafe_permissions",
                "configuration file must be owned by the current user",
            )
        config_owner_uid = config_stat.st_uid
        config_owner_gid = config_stat.st_gid
    except OSError as exc:
        raise InstallerError("invalid_config", "configuration file is unreadable") from exc
    try:
        validate_target_name(target_name)
    except ConfigError as exc:
        raise InstallerError("invalid_target", "invalid target name") from exc
    if include_entry is None:
        include_entry = f"{_DEFAULT_INCLUDE_DIR}/{target_name}.toml"
    if not isinstance(include_entry, str) or not include_entry:
        raise InstallerError("invalid_include_path", "include path is invalid")
    if len(include_entry) > 240 or "\\" in include_entry:
        raise InstallerError("invalid_include_path", "include path is invalid")
    if include_entry.startswith("/") or include_entry.startswith("~"):
        raise InstallerError("invalid_include_path", "include path must be relative")
    parts = include_entry.split("/")
    if any(
        part in ("", ".", "..")
        or _CONTROL_RE.search(part)
        or not re.match(r"^[A-Za-z0-9_.-]+$", part)
        for part in parts
    ):
        raise InstallerError("invalid_include_path", "include path is invalid")
    if not parts[-1].endswith(".toml"):
        raise InstallerError("invalid_include_path", "include path must end with .toml")
    root_dir = config_path.parent
    try:
        if root_dir.is_symlink():
            raise InstallerError(
                "symlink_rejected", "configuration directory must not be a symlink"
            )
        dir_stat = root_dir.stat()
        if dir_stat.st_mode & 0o022:
            raise InstallerError(
                "unsafe_permissions",
                "configuration directory must not be group- or world-writable",
            )
        if dir_stat.st_uid not in (config_owner_uid, 0):
            raise InstallerError(
                "unsafe_permissions",
                "configuration directory has an untrusted owner",
            )
    except OSError as exc:
        raise InstallerError("invalid_config", "configuration directory is unreadable") from exc
    cur = root_dir
    for index, part in enumerate(parts):
        cur = cur / part
        try:
            exists = cur.exists() or cur.is_symlink()
        except OSError as exc:
            raise InstallerError("invalid_include_path", "include path is invalid") from exc
        if not exists:
            continue
        if cur.is_symlink():
            raise InstallerError(
                "symlink_rejected", "include path contains a symlink"
            )
        if index < len(parts) - 1:
            if not cur.is_dir():
                raise InstallerError(
                    "invalid_include_path", "include parent is not a directory"
                )
            try:
                dir_stat = cur.stat()
                if dir_stat.st_mode & 0o022:
                    raise InstallerError(
                        "unsafe_permissions",
                        "include directory must not be group- or world-writable",
                    )
                if dir_stat.st_uid not in (config_owner_uid, 0):
                    raise InstallerError(
                        "unsafe_permissions",
                        "include directory has an untrusted owner",
                    )
            except OSError as exc:
                raise InstallerError(
                    "invalid_include_path", "include path is unreadable"
                ) from exc
        else:
            if not cur.is_file():
                raise InstallerError(
                    "invalid_include_path", "include destination is not a regular file"
                )
            try:
                dest_stat = cur.stat()
                if dest_stat.st_mode & 0o022:
                    raise InstallerError(
                        "unsafe_permissions",
                        "destination file must not be group- or world-writable",
                    )
                if (dest_stat.st_uid, dest_stat.st_gid) != (
                    config_owner_uid,
                    config_owner_gid,
                ):
                    raise InstallerError(
                        "unsafe_permissions",
                        "destination file must be owned by the configuration owner",
                    )
            except OSError as exc:
                raise InstallerError(
                    "invalid_include_path", "destination is unreadable"
                ) from exc
    destination = root_dir / Path(*parts)
    try:
        resolved_root = root_dir.resolve()
        resolved_dest = destination.resolve(strict=False)
        resolved_dest.relative_to(resolved_root)
    except (OSError, ValueError) as exc:
        raise InstallerError(
            "invalid_include_path", "include path escapes the configuration directory"
        ) from exc
    return root_dir, "/".join(parts), destination


def _insert_include_text(text: str, entry: str) -> str:
    try:
        raw = tomllib.loads(text)
    except tomllib.TOMLDecodeError as exc:
        raise InstallerError("invalid_config", "configuration file is not valid TOML") from exc
    current = raw.get("include", [])
    if not isinstance(current, list) or not all(isinstance(e, str) for e in current):
        raise InstallerError(
            "invalid_config", "configured include value is not a list of strings"
        )
    if entry in current:
        return text
    if "include" in raw:
        prepared = text
        if current:
            try:
                from .config import _ensure_include_trailing_comma
            except ImportError:
                _ensure_include_trailing_comma = None  # type: ignore[assignment]
            if _ensure_include_trailing_comma is not None:
                try:
                    prepared = _ensure_include_trailing_comma(
                        text, Path("<configuration>")
                    )
                except ConfigError as exc:
                    raise InstallerError(
                        "invalid_config",
                        "configuration include array is malformed",
                    ) from exc
        try:
            import tomlkit

            document = tomlkit.parse(prepared)
            if "include" in raw:
                document["include"].append(entry)
            else:
                document["include"] = [entry]
            updated = document.as_string()
            if not updated.endswith("\n"):
                updated += "\n"
        except InstallerError:
            raise
        except Exception as exc:
            raise InstallerError(
                "invalid_config",
                "configuration include array could not be updated safely",
            ) from exc
        expected = dict(raw)
        expected["include"] = [*current, entry]
        try:
            reparsed = tomllib.loads(updated)
        except tomllib.TOMLDecodeError as exc:
            raise InstallerError(
                "invalid_config",
                "configuration include array could not be updated safely",
            ) from exc
        if reparsed != expected:
            raise InstallerError(
                "invalid_config",
                "configuration include array could not be updated safely",
            )
        return updated
    lines = text.splitlines()
    quote = _toml_quote(entry)
    start_line = next(
        (
            i
            for i, line in enumerate(lines)
            if line.startswith("include")
            and line[len("include") :].lstrip().startswith("=")
        ),
        None,
    )
    if start_line is None:
        insert_at = 0
        for i, line in enumerate(lines):
            stripped = line.strip()
            if stripped.startswith("#") or not stripped:
                insert_at = i + 1
                continue
            insert_at = i
            break
        lines[insert_at:insert_at] = ["", f"include = [{quote}]"]
        return "\n".join(lines).rstrip("\n") + "\n"
    raise InstallerError(
        "invalid_config", "configuration include array could not be updated safely"
    )


def _redact_line(line: str) -> str:
    redacted = re.sub(
        r"SHA256:[A-Za-z0-9+/=_-]{4,}", "SHA256:REDACTED", line
    )
    redacted = re.sub(
        r"sha256:[0-9a-fA-F]{16,}", "sha256:REDACTED", redacted
    )
    if re.match(
        r"^\s*[+]?\s*(client_key|client_public_key|known_hosts|agent_path|"
        r"home_base|home-base|storage-root|host-home|deploy-dir|clean-image)\s*=",
        redacted,
    ):
        prefix = redacted.split("=", 1)[0]
        redacted = f'{prefix}= "REDACTED"'
    return redacted


def _fragment_trust_status(
    parsed_fragment: object, target_name: str
) -> str | None:
    """Return v2 queue-local environment trust status (None without queues)."""
    if not isinstance(parsed_fragment, Mapping):
        return None
    targets = parsed_fragment.get("targets")
    if not isinstance(targets, Mapping):
        return None
    target = targets.get(target_name)
    if not isinstance(target, Mapping):
        return None
    queues = target.get("queues")
    if not isinstance(queues, Mapping):
        return None
    for queue in queues.values():
        if not isinstance(queue, Mapping):
            continue
        environments = queue.get("environments")
        if not isinstance(environments, Mapping):
            continue
        for environment in environments.values():
            if not isinstance(environment, Mapping):
                continue
            pin = environment.get("host_key_sha256")
            if (
                isinstance(pin, str)
                and pin
                and "REDACTED" not in pin
            ):
                return "enabled"
    return "pending"


def _compute_install_diff(
    original_text: str,
    updated_text: str,
    fragment: str,
    include_entry: str,
    *,
    config_name: str,
    redacted: bool,
) -> str:
    fragment_lines = fragment.splitlines()
    if redacted:
        fragment_lines = [_redact_line(line) for line in fragment_lines]
    diff_lines: list[str] = [
        "--- /dev/null",
        f"+++ b/{include_entry}",
    ]
    diff_lines.extend(f"+{line}" for line in fragment_lines)
    root_diff = list(
        difflib.unified_diff(
            original_text.splitlines(),
            updated_text.splitlines(),
            fromfile=f"a/{config_name}",
            tofile=f"b/{config_name}",
            lineterm="",
            n=0,
        )
    )
    for line in root_diff:
        if redacted and (
            line.startswith(("+", "-")) and not line.startswith(("+++", "---"))
        ):
            diff_lines.append(line[:1] + _redact_line(line[1:]))
        elif redacted:
            diff_lines.append(_redact_line(line))
        else:
            diff_lines.append(line)
    output = "\n".join(diff_lines).rstrip("\n") + "\n"
    encoded = output.encode("utf-8")
    if len(encoded) > _MAX_DIFF_BYTES:
        raw = encoded[:_MAX_DIFF_BYTES].decode("utf-8", "ignore")
        output = raw + "\n[diff truncated]\n"
    return output


def _root_include_entries(config_path: Path) -> list[str]:
    try:
        with open(config_path, "rb") as handle:
            raw = tomllib.load(handle)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise InstallerError("invalid_config", "configuration file is not valid TOML") from exc
    entries = raw.get("include", [])
    if not isinstance(entries, list) or not all(isinstance(e, str) for e in entries):
        raise InstallerError(
            "invalid_config", "configured include value is not a list of strings"
        )
    return list(entries)


def _resolve_include_entry(config_path: Path, entry: str) -> Path:
    path = Path(entry)
    if not path.is_absolute():
        path = config_path.parent / path
    return path.resolve(strict=False)


def _absolute_include_text(
    text: str,
    *,
    base_dir: Path,
    fragment_path: Path,
) -> str:
    """Return a validation-only root config with absolute include paths.

    The candidate root lives in the system temp directory so preview never
    writes into the configuration directory.  Existing relative includes are
    rebased to absolute paths against ``base_dir`` so include resolution is
    unchanged, and the staged fragment is appended by absolute path.
    """
    try:
        raw = tomllib.loads(text)
    except tomllib.TOMLDecodeError as exc:
        raise InstallerError(
            "invalid_config", "configuration file is not valid TOML"
        ) from exc
    current = raw.get("include", [])
    if not isinstance(current, list) or not all(isinstance(e, str) for e in current):
        raise InstallerError(
            "invalid_config", "configured include value is not a list of strings"
        )
    entries = [
        entry
        if Path(entry).is_absolute()
        else str((base_dir / entry).resolve())
        for entry in current
    ]
    entries.append(str(fragment_path.resolve()))
    prepared = text
    if current:
        try:
            from .config import _ensure_include_trailing_comma
        except ImportError:
            _ensure_include_trailing_comma = None  # type: ignore[assignment]
        if _ensure_include_trailing_comma is not None:
            try:
                prepared = _ensure_include_trailing_comma(
                    text, Path("<configuration>")
                )
            except ConfigError as exc:
                raise InstallerError(
                    "invalid_config",
                    "configuration include array is malformed",
                ) from exc
    try:
        import tomlkit

        document = tomlkit.parse(prepared)
        if "include" in raw:
            document["include"] = entries
        else:
            document["include"] = [entries[-1]]
        updated = document.as_string()
        if not updated.endswith("\n"):
            updated += "\n"
    except InstallerError:
        raise
    except Exception as exc:
        raise InstallerError(
            "validation_failed",
            "candidate configuration could not be staged for validation",
        ) from exc
    expected = dict(raw)
    expected["include"] = entries
    try:
        reparsed = tomllib.loads(updated)
    except tomllib.TOMLDecodeError as exc:
        raise InstallerError(
            "validation_failed",
            "candidate configuration could not be staged for validation",
        ) from exc
    if reparsed != expected:
        raise InstallerError(
            "validation_failed",
            "candidate configuration could not be staged for validation",
        )
    return updated


def _stage_validate_candidate(
    config_path: Path,
    fragment: str,
    target_name: str,
    *,
    token_file: str | Path | None = None,
) -> str:
    config_path = Path(config_path)
    stage_dir: Path | None = None
    try:
        try:
            stage_dir = Path(
                tempfile.mkdtemp(prefix="computemcp-install-stage-")
            )
            os.chmod(stage_dir, 0o700)
            staged_fragment = stage_dir / "fragment.toml"
            _atomic_write_text(staged_fragment, fragment, mode=0o600)
            original_text = config_path.read_text(encoding="utf-8")
            temp_root = stage_dir / "root.toml"
            updated_root = _absolute_include_text(
                original_text,
                base_dir=config_path.parent,
                fragment_path=staged_fragment,
            )
            _atomic_write_text(temp_root, updated_root, mode=0o600)
        except InstallerError:
            raise
        except OSError as exc:
            raise InstallerError(
                "validation_failed",
                "candidate configuration could not be staged for validation",
            ) from exc
        try:
            config = load_config(temp_root, token_file=token_file)
        except (ConfigError, tomllib.TOMLDecodeError) as exc:
            raise InstallerError(
                "validation_failed",
                "candidate configuration does not pass the configuration loader",
            ) from exc
        except OSError as exc:
            raise InstallerError(
                "validation_failed",
                "candidate configuration could not be read during validation",
            ) from exc
        if getattr(config, "config_version", 1) != CONFIG_VERSION_V2:
            raise InstallerError(
                "validation_failed",
                "candidate configuration requires config-version = 2",
            )
        if target_name not in config.targets:
            raise InstallerError(
                "validation_failed", "candidate fragment does not define the target"
            )
        snapshot = config.policy_snapshot
        if snapshot is None or not str(snapshot.revision):
            raise InstallerError(
                "validation_failed", "candidate configuration has no policy revision"
            )
        return str(snapshot.revision)
    finally:
        if stage_dir is not None:
            shutil.rmtree(stage_dir, ignore_errors=True)


def _fragment_source_binding(
    fragment: str,
) -> tuple[str | None, str | None]:
    source_target: str | None = None
    source_revision: str | None = None
    for line in fragment.splitlines()[:16]:
        if not line.startswith("#"):
            continue
        stripped = line[1:].strip()
        if stripped.startswith("draft source target:"):
            value = stripped.split(":", 1)[1].strip()
            if value:
                source_target = value
        elif stripped.startswith("draft source revision:"):
            value = stripped.split(":", 1)[1].strip()
            if value:
                source_revision = value
    if (source_target is None) != (source_revision is None):
        raise InstallerError(
            "invalid_fragment",
            "fragment source binding is incomplete",
        )
    return source_target, source_revision


def _prepare_install_state(
    config_path: Path | str,
    fragment: str,
    *,
    target_name: str,
    include_entry: str | None,
    expected_revision: str | None,
    expected_digest: str | None,
    redacted: bool,
) -> dict[str, object]:
    if not isinstance(fragment, str) or not fragment.strip():
        raise InstallerError("invalid_fragment", "fragment must be a non-empty TOML string")
    fragment_digest = _sha256_text(fragment)
    if expected_digest is not None and str(expected_digest) != fragment_digest:
        raise InstallerError("digest_mismatch", "fragment digest does not match expected digest")
    config_path = Path(config_path)
    root_dir, include_entry_v, destination = _validate_install_paths(
        config_path, target_name, include_entry
    )
    try:
        current_config = load_config(config_path)
    except (ConfigError, tomllib.TOMLDecodeError, OSError, UnicodeDecodeError) as exc:
        raise InstallerError(
            "invalid_config", "current configuration does not load"
        ) from exc
    if getattr(current_config, "config_version", 1) != CONFIG_VERSION_V2:
        raise InstallerError(
            "invalid_config",
            "installer requires config-version = 2 in the entry configuration",
        )
    current_revision = str(current_config.policy_snapshot.revision)
    bound_source_target, bound_source_revision = _fragment_source_binding(fragment)
    if bound_source_target is not None and bound_source_revision is not None:
        source_tc = current_config.targets.get(bound_source_target)
        if source_tc is None:
            raise InstallerError(
                "stale_revision",
                "source target configuration changed",
            )
        snapshot = current_config.policy_snapshot
        source_policy = snapshot.targets.get(bound_source_target)
        if source_policy is None:
            source_policy = TargetSlurmPolicy()
        if (
            _source_revision_for(source_tc, source_policy)
            != bound_source_revision
        ):
            raise InstallerError(
                "stale_revision",
                "source target configuration changed",
            )
    # The fragment must itself be valid TOML and define the requested target.
    try:
        parsed_fragment = tomllib.loads(fragment)
    except tomllib.TOMLDecodeError as exc:
        raise InstallerError("invalid_fragment", "fragment is not valid TOML") from exc
    if "config-version" in parsed_fragment:
        raise InstallerError(
            "invalid_fragment",
            "config-version belongs in the entry file, not an include fragment",
        )
    if "clients" in parsed_fragment:
        raise InstallerError(
            "acl_not_in_fragment",
            "ACL patch must remain separate; the target fragment cannot contain clients",
        )
    if "presets" in parsed_fragment:
        raise InstallerError(
            "invalid_fragment",
            "preset definitions belong in the root/entry configuration, not a target include fragment",
        )
    if "include" in parsed_fragment:
        raise InstallerError(
            "invalid_fragment",
            "include is not permitted in a target fragment",
        )
    unsupported_top_level = sorted(
        str(key)
        for key in set(parsed_fragment) - _FRAGMENT_ALLOWED_TOP_LEVEL
    )
    if unsupported_top_level:
        raise InstallerError(
            "invalid_fragment",
            "fragment contains unsupported top-level keys",
        )
    fragment_targets = parsed_fragment.get("targets")
    if not isinstance(fragment_targets, Mapping) or target_name not in fragment_targets:
        raise InstallerError(
            "invalid_fragment", "fragment does not define the requested target"
        )
    trust_status = _fragment_trust_status(parsed_fragment, target_name)
    unresolved_markers = tuple(_REDACTED_PLACEHOLDERS.values()) + (
        "UNRESOLVED-ACCOUNT",
        "UNRESOLVED-QOS",
        "UNRESOLVED-CLUSTER",
        "/REDACTED/",
    )
    if any(marker in fragment for marker in unresolved_markers) or any(
        line.strip().startswith(("# unresolved:", "# redacted:"))
        for line in fragment.splitlines()
    ):
        raise InstallerError(
            "unresolved_artifact",
            "redacted or unresolved draft artifacts cannot be installed",
        )
    # Detect a conflicting target defined by another include file.
    try:
        from .config import _load_toml_files

        merged_raw, _ordered, sources = _load_toml_files(config_path)
    except (ConfigError, tomllib.TOMLDecodeError, OSError, UnicodeDecodeError) as exc:
        raise InstallerError(
            "invalid_config", "current configuration include graph is invalid"
        ) from exc
    dest_resolved = destination.resolve(strict=False)
    for leaf, source_path in sources.items():
        if (
            len(leaf) >= 2
            and leaf[0] == "targets"
            and leaf[1] == target_name
            and source_path.resolve() != dest_resolved
        ):
            raise InstallerError(
                "duplicate_target",
                "target name is already defined by another include file",
            )
    existing_includes = _root_include_entries(config_path)
    include_matches = [
        entry
        for entry in existing_includes
        if _resolve_include_entry(config_path, entry) == dest_resolved
    ]
    if len(include_matches) > 1:
        raise InstallerError(
            "duplicate_include", "include path is listed more than once"
        )
    include_present = bool(include_matches)
    destination_exists = destination.exists() or destination.is_symlink()
    if destination.is_symlink():
        raise InstallerError(
            "symlink_rejected", "destination path must not be a symlink"
        )
    if destination_exists:
        if not destination.is_file():
            raise InstallerError(
                "invalid_include_path", "destination is not a regular file"
            )
        try:
            dest_stat = destination.stat()
            config_stat = config_path.stat()
        except OSError as exc:
            raise InstallerError(
                "invalid_include_path", "destination is unreadable"
            ) from exc
        if (dest_stat.st_uid, dest_stat.st_gid) != (
            config_stat.st_uid,
            config_stat.st_gid,
        ):
            raise InstallerError(
                "unsafe_permissions",
                "destination file must be owned by the configuration owner",
            )
        if dest_stat.st_mode & 0o022:
            raise InstallerError(
                "unsafe_permissions",
                "destination file must not be group- or world-writable",
            )
        try:
            existing_text = destination.read_text(encoding="utf-8")
        except (OSError, UnicodeDecodeError) as exc:
            raise InstallerError(
                "invalid_include_path", "destination is unreadable"
            ) from exc
        if existing_text != fragment:
            raise InstallerError(
                "conflict", "destination file already exists with different content"
            )
        if not include_present:
            # The fragment was staged by an interrupted run; completing the
            # include is the recovery action.
            state_status = "recovery"
        else:
            try:
                current_text = config_path.read_text(encoding="utf-8")
            except (OSError, UnicodeDecodeError) as exc:
                raise InstallerError(
                    "invalid_config", "current configuration is unreadable"
                ) from exc
            if target_name not in current_config.targets:
                raise InstallerError(
                    "conflict",
                    "include is present but the target is not active; manual recovery required",
                )
            installed_notes = ["configuration already matches the staged fragment"]
            if trust_status is not None:
                installed_notes.append(
                    f"v2 queue-local environment trust status: {trust_status}"
                )
                installed_notes.append(
                    "v2 ACL patch remains separate; no client access or gateway reload is written"
                )
            return {
                "config_path": config_path,
                "root_dir": root_dir,
                "include_entry": include_entry_v,
                "destination": destination,
                "current_text": current_text,
                "updated_text": current_text,
                "current_revision": current_revision,
                "candidate_revision": current_revision,
                "fragment_digest": fragment_digest,
                "destination_exists": True,
                "include_present": True,
                "status": "already_installed",
                "trust_status": trust_status,
                "notes": installed_notes,
            }
    else:
        if include_present:
            raise InstallerError(
                "conflict",
                "include is present but the destination file is missing; manual recovery required",
            )
        state_status = "ready"
    if expected_revision is not None and str(expected_revision) != current_revision:
        raise InstallerError(
            "stale_revision", "configuration policy revision changed"
        )
    candidate_revision = _stage_validate_candidate(
        config_path,
        fragment,
        target_name,
        token_file=getattr(current_config, "token_file", None),
    )
    try:
        current_text = config_path.read_text(encoding="utf-8")
    except (OSError, UnicodeDecodeError) as exc:
        raise InstallerError(
            "invalid_config", "current configuration is unreadable"
        ) from exc
    updated_text = (
        current_text
        if include_present
        else _insert_include_text(current_text, include_entry_v)
    )
    notes = ["preview is read-only; apply requires an explicit operator command"]
    if state_status == "recovery":
        notes.insert(
            0,
            "interrupted install detected: staged fragment matches; include will be added",
        )
    if trust_status is not None:
        notes.append(f"v2 queue-local environment trust status: {trust_status}")
        if trust_status == "pending":
            notes.append(
                "v2 queue-local environment is pending trust: host_key_sha256 is absent; operator enrollment is required"
            )
        notes.append(
            "v2 ACL patch remains separate; no client access or gateway reload is written"
        )
    return {
        "config_path": config_path,
        "root_dir": root_dir,
        "include_entry": include_entry_v,
        "destination": destination,
        "current_text": current_text,
        "updated_text": updated_text,
        "current_revision": current_revision,
        "candidate_revision": candidate_revision,
        "fragment_digest": fragment_digest,
        "destination_exists": destination_exists,
        "include_present": include_present,
        "status": state_status,
        "trust_status": trust_status,
        "notes": notes,
    }


def installer_preview(
    config_path: Path | str,
    fragment: str,
    *,
    target_name: str,
    include_entry: str | None = None,
    expected_revision: str | None = None,
    expected_digest: str | None = None,
    redacted: bool = True,
) -> InstallerPreview:
    state = _prepare_install_state(
        config_path,
        fragment,
        target_name=target_name,
        include_entry=include_entry,
        expected_revision=expected_revision,
        expected_digest=expected_digest,
        redacted=redacted,
    )
    config_path_p = Path(config_path)
    include_entry_v = str(state["include_entry"])
    status = str(state["status"])
    if status == "already_installed":
        changed: tuple[str, ...] = ()
        diff = ""
    else:
        changed_list = [include_entry_v]
        if not state["include_present"]:
            changed_list.append(config_path_p.name)
        changed = tuple(changed_list)
        diff = _compute_install_diff(
            str(state["current_text"]),
            str(state["updated_text"]),
            fragment,
            include_entry_v,
            config_name=config_path_p.name,
            redacted=redacted,
        )
    return InstallerPreview(
        target_name=target_name,
        include_entry=include_entry_v,
        destination_path=str(state["destination"]),
        fragment_digest=str(state["fragment_digest"]),
        config_revision_before=str(state["current_revision"]),
        config_revision_after=(
            str(state["candidate_revision"])
            if status != "already_installed"
            else str(state["current_revision"])
        ),
        status=status,
        changed_files=changed,
        diff=diff,
        destination_exists=bool(state["destination_exists"]),
        include_present=bool(state["include_present"]),
        validated=True,
        redacted=bool(redacted),
        notes=tuple(str(n) for n in state["notes"]),
        trust_status=(
            None
            if state.get("trust_status") is None
            else str(state["trust_status"])
        ),
    )


class _InstallLock:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.fd: int | None = None

    def __enter__(self) -> "_InstallLock":
        import fcntl

        self.fd = os.open(self.path, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            os.close(self.fd)
            self.fd = None
            raise InstallerError(
                "lock_busy", "another installer operation holds the configuration lock"
            ) from exc
        return self

    def __exit__(self, *_exc: object) -> None:
        import fcntl

        if self.fd is not None:
            with contextlib.suppress(OSError):
                fcntl.flock(self.fd, fcntl.LOCK_UN)
            os.close(self.fd)
            self.fd = None


def installer_apply(
    config_path: Path | str,
    fragment: str,
    *,
    target_name: str,
    include_entry: str | None = None,
    expected_revision: str | None,
    expected_digest: str | None = None,
    confirm_digest: str | None = None,
    redacted: bool = True,
) -> InstallerApplyResult:
    if not isinstance(expected_revision, str) or not expected_revision.strip():
        raise InstallerError(
            "expected_revision_required",
            "explicit operator apply requires the expected root revision",
        )
    if not isinstance(fragment, str) or not fragment.strip():
        raise InstallerError("invalid_fragment", "fragment must be a non-empty TOML string")
    actual_digest = _sha256_text(fragment)
    if confirm_digest is None or str(confirm_digest) != actual_digest:
        raise InstallerError(
            "confirmation_required",
            "apply requires the exact fragment digest as confirmation",
        )
    config_path_p = Path(config_path)
    lock_path = config_path_p.with_name(config_path_p.name + ".lock")
    with _InstallLock(lock_path):
        state = _prepare_install_state(
            config_path_p,
            fragment,
            target_name=target_name,
            include_entry=include_entry,
            expected_revision=expected_revision,
            expected_digest=expected_digest,
            redacted=redacted,
        )
        include_entry_v = str(state["include_entry"])
        destination = Path(state["destination"])
        original_text = str(state["current_text"])
        config_stat = config_path_p.stat()
        original_mode = config_stat.st_mode & 0o777
        config_owner = (config_stat.st_uid, config_stat.st_gid)
        if state["status"] == "already_installed":
            return InstallerApplyResult(
                status="already_installed",
                target_name=target_name,
                include_entry=include_entry_v,
                destination_path=str(destination),
                fragment_digest=str(state["fragment_digest"]),
                config_revision_before=str(state["current_revision"]),
                config_revision_after=str(state["current_revision"]),
                changed_files=(),
                diff="",
                recovery_notes=("no changes: configuration already matches the artifact",),
                trust_status=(
                    None
                    if state.get("trust_status") is None
                    else str(state["trust_status"])
                ),
            )
        updated_text = str(state["updated_text"])
        destination_existed_before = bool(state["destination_exists"])
        root_replaced = False

        def _mark_root_replaced() -> None:
            nonlocal root_replaced
            root_replaced = True
        backup_path = config_path_p.with_name(
            f".{config_path_p.name}.computemcp-backup-{uuid.uuid4().hex[:8]}"
        )
        recovery_notes: list[str] = list(state["notes"])
        try:
            _atomic_write_text_owned(
                backup_path, original_text, mode=0o600, owner=config_owner
            )
            if not destination.exists():
                # Re-validate every existing component just before writing.
                _validate_install_paths(
                    config_path_p, target_name, include_entry_v
                )
                _atomic_write_text_owned(
                    destination, fragment, mode=0o600, owner=config_owner
                )
                dest_stat = destination.stat()
                if (dest_stat.st_uid, dest_stat.st_gid) != config_owner:
                    raise InstallerError(
                        "unsafe_permissions",
                        "staged fragment owner does not match configuration owner",
                    )
            elif destination.read_text(encoding="utf-8") != fragment:
                raise InstallerError(
                    "conflict",
                    "destination file already exists with different content",
                )
            if not state["include_present"]:
                if config_path_p.read_text(encoding="utf-8") != original_text:
                    raise InstallerError(
                        "conflict", "configuration changed concurrently"
                    )
                _atomic_write_text(
                    config_path_p,
                    updated_text,
                    mode=original_mode,
                    on_replace=_mark_root_replaced,
                )
                if config_path_p.read_text(encoding="utf-8") != updated_text:
                    raise InstallerError(
                        "conflict", "configuration changed concurrently"
                    )
            try:
                new_config = load_config(config_path_p)
            except (ConfigError, tomllib.TOMLDecodeError) as exc:
                raise InstallerError(
                    "validation_failed",
                    "installed configuration failed validation",
                ) from exc
            if target_name not in new_config.targets:
                raise InstallerError(
                    "validation_failed",
                    "installed configuration does not contain the target",
                )
            new_revision = str(new_config.policy_snapshot.revision)
            changed_list = [include_entry_v]
            if root_replaced:
                changed_list.append(config_path_p.name)
            diff = _compute_install_diff(
                original_text,
                updated_text,
                fragment,
                include_entry_v,
                config_name=config_path_p.name,
                redacted=redacted,
            )
            with contextlib.suppress(OSError):
                backup_path.unlink()
            recovery_notes.append(
                "fragment and include installed atomically; configuration validated; backup removed"
            )
            return InstallerApplyResult(
                status="installed",
                target_name=target_name,
                include_entry=include_entry_v,
                destination_path=str(destination),
                fragment_digest=str(state["fragment_digest"]),
                config_revision_before=str(state["current_revision"]),
                config_revision_after=new_revision,
                changed_files=tuple(changed_list),
                diff=diff,
                recovery_notes=tuple(recovery_notes),
                trust_status=(
                    None
                    if state.get("trust_status") is None
                    else str(state["trust_status"])
                ),
            )
        except BaseException as exc:
            notes = list(recovery_notes)
            rollback_ok = True
            try:
                current_now = config_path_p.read_text(encoding="utf-8")
            except OSError:
                current_now = None
            if state["include_present"]:
                if current_now == original_text:
                    notes.append("configuration was not modified")
                elif current_now is not None and current_now != original_text:
                    rollback_ok = False
                    notes.append(
                        "configuration changed concurrently; existing edit was not overwritten"
                    )
                elif current_now is None and root_replaced:
                    rollback_ok = False
                    notes.append(
                        "configuration unreadable during rollback; backup copy retained for manual recovery"
                    )
            else:
                if current_now == original_text:
                    notes.append("configuration was not modified")
                elif root_replaced and current_now == updated_text:
                    try:
                        _atomic_write_text(
                            config_path_p, original_text, mode=original_mode
                        )
                        notes.append("configuration restored from backup")
                    except OSError:
                        try:
                            restored_now = config_path_p.read_text(encoding="utf-8")
                        except OSError:
                            restored_now = None
                        if restored_now == original_text:
                            notes.append("configuration restored from backup")
                        else:
                            rollback_ok = False
                            notes.append(
                                "configuration rollback failed; backup copy retained for manual recovery"
                            )
                elif current_now is None:
                    if root_replaced:
                        rollback_ok = False
                        notes.append(
                            "configuration unreadable during rollback; backup copy retained for manual recovery"
                        )
                elif root_replaced:
                    rollback_ok = False
                    notes.append(
                        "configuration changed concurrently; existing edit was not overwritten"
                    )
                else:
                    notes.append(
                        "configuration changed concurrently; existing edit was not overwritten"
                    )
            if not destination_existed_before and destination.exists():
                if not rollback_ok:
                    notes.append(
                        "staged fragment retained because rollback failed; manual cleanup required"
                    )
                else:
                    try:
                        destination_text = destination.read_text(encoding="utf-8")
                    except OSError:
                        destination_text = None
                    if destination_text is None:
                        rollback_ok = False
                        notes.append(
                            "staged fragment cleanup failed; manual cleanup required"
                        )
                    elif destination_text != fragment:
                        rollback_ok = False
                        notes.append(
                            "staged fragment changed concurrently; manual cleanup required"
                        )
                    else:
                        references_fragment = True
                        try:
                            includes = _root_include_entries(config_path_p)
                            dest_resolved = destination.resolve(strict=False)
                            references_fragment = any(
                                _resolve_include_entry(config_path_p, item)
                                == dest_resolved
                                for item in includes
                            )
                        except (InstallerError, OSError):
                            references_fragment = True
                        if references_fragment:
                            rollback_ok = False
                            notes.append(
                                "staged fragment retained because the configuration still references it; manual cleanup required"
                            )
                        else:
                            try:
                                destination.unlink()
                                notes.append("staged fragment removed")
                            except OSError:
                                rollback_ok = False
                                notes.append(
                                    "staged fragment cleanup failed; manual cleanup required"
                                )
            if rollback_ok:
                with contextlib.suppress(OSError):
                    backup_path.unlink()
            else:
                notes.append(f"backup retained at {backup_path.name}")
            if isinstance(exc, InstallerError):
                setattr(exc, "recovery_notes", tuple(notes))
                raise
            if isinstance(exc, (OSError, ConfigError, tomllib.TOMLDecodeError)):
                error = InstallerError(
                    "apply_failed", "installer apply failed and was rolled back"
                )
                setattr(error, "recovery_notes", tuple(notes))
                raise error from exc
            raise


# ---------------------------------------------------------------------------
# Convenience wrappers (a persisted SlurmDraftService should be injected by
# the gateway; these helpers mirror the inspection service's module-level API)
# ---------------------------------------------------------------------------


def _default_draft_service() -> SlurmDraftService:
    state_root = os.environ.get("COMPUTEMCP_STATE_DIR")
    if not state_root:
        raise ConfigError(
            "draft service requires an explicit state_root or state directory"
        )
    return SlurmDraftService(state_root=state_root)


async def create_draft(
    snapshot: PolicySnapshot,
    principal: str,
    source_target: str,
    partition: str,
    name: str,
    *,
    overrides: object = None,
    walltime: object = None,
    association: object = None,
    association_confirmed: object = False,
    previous: object = None,
    now: object = None,
    environment: object = None,
    service: SlurmDraftService | None = None,
) -> DraftRevision:
    svc = service if service is not None else _default_draft_service()
    return await svc.create(
        snapshot,
        principal,
        source_target,
        partition,
        name,
        overrides=overrides,
        walltime=walltime,
        association=association,
        association_confirmed=association_confirmed,
        previous=previous,
        now=now,
        environment=environment,
    )


def get_draft(
    principal: str,
    draft_id: str,
    revision: int | None = None,
    *,
    now: object = None,
    snapshot: PolicySnapshot | None = None,
    service: SlurmDraftService | None = None,
) -> DraftRevision:
    svc = service if service is not None else _default_draft_service()
    return svc.get(
        principal, draft_id, revision, now=now, snapshot=snapshot
    )


async def test_draft(
    snapshot: PolicySnapshot,
    principal: str,
    target: str,
    draft_id: str,
    revision: int,
    *,
    now: object = None,
    service: SlurmDraftService | None = None,
) -> SchedulerTestResult:
    svc = service if service is not None else _default_draft_service()
    return await svc.test_draft(
        snapshot, principal, target, draft_id, revision, now=now
    )


async def test_queue(
    snapshot: PolicySnapshot,
    principal: str,
    target: str,
    queue: str,
    *,
    environment: object = None,
    walltime: object = None,
    overrides: object = None,
    now: object = None,
    service: SlurmDraftService | None = None,
) -> SchedulerTestResult:
    svc = service if service is not None else _default_draft_service()
    return await svc.test_queue(
        snapshot,
        principal,
        target,
        queue,
        environment=environment,
        walltime=walltime,
        overrides=overrides,
        now=now,
    )


def render_installer_artifacts(
    draft_revision: DraftRevision,
    *,
    redact: bool = True,
    now: object = None,
    snapshot: PolicySnapshot | None = None,
    principal: str | None = None,
    service: SlurmDraftService | None = None,
) -> DraftArtifacts:
    if service is not None:
        return service.render_installer_artifacts(
            draft_revision,
            redact=redact,
            now=now,
            snapshot=snapshot,
            principal=principal,
        )
    if redact:
        return draft_revision.artifacts
    return _default_draft_service().render_installer_artifacts(
        draft_revision,
        redact=False,
        now=now,
        snapshot=snapshot,
        principal=principal,
    )


# ---------------------------------------------------------------------------
# Internal installer CLI used by the optional staged installer script
# ---------------------------------------------------------------------------


def _read_fragment_file(path: str) -> str:
    try:
        return Path(path).read_text(encoding="utf-8")
    except OSError as exc:
        raise InstallerError(
            "invalid_fragment", "fragment file is unreadable"
        ) from exc


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m compute_mcp.slurm_draft",
        description="computeMCP draft installer preview/apply helper",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    preview_p = sub.add_parser("installer-preview")
    preview_p.add_argument("config")
    preview_p.add_argument("--fragment", required=True)
    preview_p.add_argument("--target", required=True)
    preview_p.add_argument("--include-entry", default=None)
    preview_p.add_argument("--expected-revision", default=None)
    preview_p.add_argument("--expected-digest", default=None)
    preview_p.add_argument("--redacted", action="store_true")

    apply_p = sub.add_parser("installer-apply")
    apply_p.add_argument("config")
    apply_p.add_argument("--fragment", required=True)
    apply_p.add_argument("--target", required=True)
    apply_p.add_argument("--include-entry", default=None)
    apply_p.add_argument("--expected-revision", required=True)
    apply_p.add_argument("--expected-digest", default=None)
    apply_p.add_argument("--confirm-digest", required=True)
    apply_p.add_argument("--redacted", action="store_true")

    args = parser.parse_args(list(argv) if argv is not None else None)
    try:
        fragment = _read_fragment_file(args.fragment)
        if args.command == "installer-preview":
            preview = installer_preview(
                args.config,
                fragment,
                target_name=args.target,
                include_entry=args.include_entry,
                expected_revision=args.expected_revision,
                expected_digest=args.expected_digest,
                redacted=bool(args.redacted),
            )
            sys.stdout.write(
                json.dumps(preview.to_dict(), sort_keys=True, indent=2) + "\n"
            )
            return 0
        result = installer_apply(
            args.config,
            fragment,
            target_name=args.target,
            include_entry=args.include_entry,
            expected_revision=args.expected_revision,
            expected_digest=args.expected_digest,
            confirm_digest=args.confirm_digest,
            redacted=bool(args.redacted),
        )
        sys.stdout.write(
            json.dumps(result.to_dict(), sort_keys=True, indent=2) + "\n"
        )
        return 0
    except InstallerError as exc:
        payload: dict[str, object] = {"error": exc.to_dict()}
        notes = getattr(exc, "recovery_notes", None)
        if notes:
            payload["recovery_notes"] = list(notes)
        sys.stderr.write(json.dumps(payload, sort_keys=True) + "\n")
        return 1


if __name__ == "__main__":  # pragma: no cover - module CLI
    raise SystemExit(main())
