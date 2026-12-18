# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Offline, report-only-by-default migration from config v1 to config v2.

This module translates the queue/policy schema that actually exists on the
first-PR branch: legacy managed Slurm targets with ``T.slurm.queues`` and
legacy target-level environments (``T.environments.E`` / dotted child target
``T.E``), target discovery/tests and per-client legacy grant maps.  It never
touches a live gateway, scheduler, network, key material or the input files.

No legacy preset/binding/provisioning schema exists on this branch.  Raw input
that nevertheless carries such keys is reported as blocking with a migration
hint instead of being coerced into invented identities.

The frozen public surface is :class:`MigrationIssue`,
:class:`PlanComparison`, :class:`MigrationReport`,
:func:`plan_environment_migration` and :func:`migrate_config`.
"""

from __future__ import annotations

import copy
import os
import stat
import tempfile
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Any, Iterable, Literal, Mapping

import tomlkit

from . import bundle as bundle_module
from . import config as config_module
from .config import (
    ALL_VISIBLE_DISCOVERY,
    CONFIG_VERSION_KEY,
    CONFIG_VERSION_V2,
    DEFAULT_JOB_LIMIT,
    GatewayConfig,
    TargetConfig,
    ConfigError,
    container_login_user,
    format_duration_minutes,
    load_config,
    parse_config,
    validate_literal_name,
    validate_target_name,
)
from .slurm_policy import (
    ALL_VISIBLE_DISCOVERY as POLICY_ALL_VISIBLE_DISCOVERY,
    ClientSlurmPolicy,
    EffectivePlan,
    PlanInput,
    PolicyError,
    QueueProfile,
    StubQueue,
    TargetSlurmPolicy,
    effective_pool_limits,
    effective_queue_max_jobs,
    effective_target_max_jobs,
    environment_limit,
    load_policy_snapshot,
    queue_access,
    queue_environments_granted,
    resolve_effective_plan,
    shared_create_granted,
    shared_use_granted,
    target_access,
)

Severity = Literal["blocking", "warning", "info"]
Status = Literal["ok", "blocked"]

CANDIDATE_FILENAME = "gateway.v2.toml"

_UNSUPPORTED_LEGACY_QUEUE_KEYS = frozenset(
    {
        "bindings",
        "presets",
        "default-preset",
        "provision-env",
        "provision_env",
        "provisioning",
        "hooks",
        "environments",
        "default-environment",
        "test",
    }
)
_UNSUPPORTED_LEGACY_ENV_KEYS = frozenset(
    {
        "bindings",
        "presets",
        "default-preset",
        "provision-env",
        "provision_env",
        "provisioning",
        "hooks",
    }
)
_UNSUPPORTED_LEGACY_TARGET_KEYS = frozenset(
    {"bindings", "presets", "default-preset", "provisioning"}
)
_UNSUPPORTED_LEGACY_CLIENT_KEYS = frozenset(
    {"bindings", "presets", "provisioning"}
)

_RECIPE_SUPPORTED_KEYS = {
    "image": "image",
    "gpus": "gpus",
    "sandbox": "sandbox",
    "build-location": "build-location",
}
_LEGACY_ENV_UNSUPPORTED_KEYS = frozenset(
    {"host-home", "cpus", "memory", "auto_connect", "idle_stop", "node_info"}
)
_LEGACY_ENV_PIN_KEY = "host_key_sha256"

_QUEUE_COPY_KEYS = (
    "partition",
    "account",
    "qos",
    "use-site-account",
    "use-site-qos",
    "node",
    "allocation",
    "stages",
    "default-time",
)
_QUEUE_LIMIT_KEY_MAP = (
    ("max-nodes", "nodes"),
    ("max-time", "time"),
    ("max-gpus-per-node", "gpus-per-node"),
    ("max-cpus-per-node", "cpus-per-node"),
    ("max-mem-per-node", "mem-per-node"),
)


@dataclass(frozen=True)
class MigrationIssue:
    """Structured, operator-facing migration issue (never carries secrets)."""

    code: str
    severity: Severity
    message: str
    target: str | None = None
    client: str | None = None
    queue: str | None = None
    environment: str | None = None
    path: str | None = None
    hint: str | None = None

    def is_blocking(self) -> bool:
        return self.severity == "blocking"


@dataclass(frozen=True)
class PlanComparison:
    """Comparison of one old effective selection with its v2 replacement."""

    client: str
    target: str
    queue: str | None
    environment: str | None
    old_plan_digest: str | None
    new_plan_digest: str | None
    old_argv: tuple[str, ...]
    new_argv: tuple[str, ...]
    old_grants: Mapping[str, object]
    new_grants: Mapping[str, object]
    old_cost: Mapping[str, int]
    new_cost: Mapping[str, int]
    old_paths: Mapping[str, str]
    new_paths: Mapping[str, str]
    old_trust: Mapping[str, object]
    new_trust: Mapping[str, object]
    equal: bool
    differences: tuple[str, ...]
    path_changes: tuple[str, ...] = ()


@dataclass(frozen=True)
class MigrationReport:
    """Result of an offline migration plan or candidate generation run."""

    status: Status
    source_config: str
    output_directory: str | None
    issues: tuple[MigrationIssue, ...]
    comparisons: tuple[PlanComparison, ...]
    generated_files: tuple[str, ...]
    writes_performed: bool

    @property
    def blocking_issues(self) -> tuple[MigrationIssue, ...]:
        return tuple(issue for issue in self.issues if issue.is_blocking())

    def to_dict(self) -> dict[str, object]:
        """Sanitized JSON-serializable view of the report."""
        return {
            "status": self.status,
            "source_config": self.source_config,
            "output_directory": self.output_directory,
            "writes_performed": self.writes_performed,
            "generated_files": list(self.generated_files),
            "issues": [
                {
                    "code": issue.code,
                    "severity": issue.severity,
                    "message": issue.message,
                    "target": issue.target,
                    "client": issue.client,
                    "queue": issue.queue,
                    "environment": issue.environment,
                    "path": issue.path,
                    "hint": issue.hint,
                }
                for issue in self.issues
            ],
            "comparisons": [
                {
                    "client": item.client,
                    "target": item.target,
                    "queue": item.queue,
                    "environment": item.environment,
                    "old_plan_digest": item.old_plan_digest,
                    "new_plan_digest": item.new_plan_digest,
                    "old_argv": list(item.old_argv),
                    "new_argv": list(item.new_argv),
                    "old_grants": _jsonable(item.old_grants),
                    "new_grants": _jsonable(item.new_grants),
                    "old_cost": dict(item.old_cost),
                    "new_cost": dict(item.new_cost),
                    "old_paths": dict(item.old_paths),
                    "new_paths": dict(item.new_paths),
                    "old_trust": _jsonable(item.old_trust),
                    "new_trust": _jsonable(item.new_trust),
                    "equal": item.equal,
                    "differences": list(item.differences),
                    "path_changes": list(item.path_changes),
                }
                for item in self.comparisons
            ],
        }


def _jsonable(value: object) -> object:
    if isinstance(value, Mapping):
        return {str(key): _jsonable(val) for key, val in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    if isinstance(value, (set, frozenset)):
        return sorted(_jsonable(item) for item in value)
    return value


class _Problems:
    """Deduplicating issue collector."""

    def __init__(self) -> None:
        self._items: list[MigrationIssue] = []
        self._seen: set[tuple[object, ...]] = set()

    def add(
        self,
        code: str,
        severity: Severity,
        message: str,
        *,
        target: str | None = None,
        client: str | None = None,
        queue: str | None = None,
        environment: str | None = None,
        path: str | None = None,
        hint: str | None = None,
    ) -> None:
        key = (
            code,
            severity,
            message,
            target,
            client,
            queue,
            environment,
            path,
            hint,
        )
        if key in self._seen:
            return
        self._seen.add(key)
        self._items.append(
            MigrationIssue(
                code=code,
                severity=severity,
                message=message,
                target=target,
                client=client,
                queue=queue,
                environment=environment,
                path=path,
                hint=hint,
            )
        )

    def blocking(self) -> bool:
        return any(issue.severity == "blocking" for issue in self._items)

    @property
    def issues(self) -> tuple[MigrationIssue, ...]:
        return tuple(self._items)


def _collect_secrets(raw: Mapping[str, Any], cfg: GatewayConfig | None) -> tuple[str, ...]:
    secrets: set[str] = set()
    clients = raw.get("clients")
    if isinstance(clients, dict):
        for value in clients.values():
            if not isinstance(value, dict):
                continue
            token = value.get("token")
            if isinstance(token, str) and token:
                secrets.add(token)
            token_hash = value.get("token_hash")
            if isinstance(token_hash, str) and token_hash:
                secrets.add(token_hash)
    if cfg is not None:
        for client in cfg.clients.values():
            if client.token_sha256:
                secrets.add(client.token_sha256)
    return tuple(sorted(secrets, key=len, reverse=True))


def _sanitize(text: object, secrets: Iterable[str]) -> str:
    result = str(text)
    for secret in secrets:
        if secret:
            result = result.replace(secret, "<redacted>")
    return result


def _scan_preset_tables(
    raw: Mapping[str, Any],
    problems: _Problems,
    path: str,
    *,
    v2: bool,
) -> None:
    """Report config v2 preset tables instead of copying or translating them.

    Legacy queue/target/environment/client preset keys remain blocked by the
    existing legacy-key scans.  Config v2 ``[presets]`` definitions and
    ``[clients.<id>.presets]`` grants are a different schema: migration never
    translates them, copies them into a candidate or invents aliases.  An
    already-v2 input is rejected before generation, preserving dry-run and
    no-overwrite behavior while naming the unsupported preset conversion.
    """
    if "presets" in raw:
        problems.add(
            "unsupported_preset_conversion",
            "blocking",
            "[presets] declares config v2 locked preset definitions; migration "
            "never translates, copies or auto-creates preset aliases, locks or "
            "client grants",
            path=f"{path}#presets",
            hint=(
                "keep the source configuration active; author config v2 presets "
                "explicitly after reviewing the migrated targets and ACL"
            ),
        )
    if not v2:
        return
    clients = raw.get("clients")
    if isinstance(clients, dict):
        for client_id, client in clients.items():
            if not isinstance(client, dict) or "presets" not in client:
                continue
            problems.add(
                "unsupported_preset_conversion",
                "blocking",
                f"[clients.{client_id}.presets] declares config v2 locked "
                "preset grants; migration never translates, copies or "
                "auto-creates preset grants",
                client=str(client_id),
                path=f"{path}#clients.{client_id}.presets",
                hint=(
                    "keep the existing config v2 file and review its preset "
                    "grants directly; no candidate is written"
                ),
            )


def _raw_unsupported_scan(
    raw: Mapping[str, Any], problems: _Problems, path: str
) -> None:
    _scan_preset_tables(raw, problems, path, v2=False)
    targets = raw.get("targets")
    if isinstance(targets, dict):
        for target_name, target in targets.items():
            if not isinstance(target, dict):
                continue
            for key in sorted(set(target) & _UNSUPPORTED_LEGACY_TARGET_KEYS):
                problems.add(
                    "unsupported_legacy_target_key",
                    "blocking",
                    f"[targets.{target_name}] uses legacy key {key!r}; presets, "
                    "bindings and provisioning hooks are not automatically "
                    "translated and deployments are never split or cloned",
                    target=str(target_name),
                    path=f"{path}#targets.{target_name}.{key}",
                    hint=(
                        "config v2 migration: define explicit queue-local "
                        "environments under targets.<target>.queues.<alias>.environments "
                        "after a reviewed identity/ACL mapping"
                    ),
                )
            slurm = target.get("slurm")
            if isinstance(slurm, dict) and isinstance(slurm.get("queues"), dict):
                for alias, qtable in slurm["queues"].items():
                    if not isinstance(qtable, dict):
                        continue
                    for key in sorted(
                        set(qtable) & _UNSUPPORTED_LEGACY_QUEUE_KEYS
                    ):
                        problems.add(
                            "unsupported_legacy_queue_key",
                            "blocking",
                            f"[targets.{target_name}.slurm.queues.{alias}] "
                            f"uses legacy key {key!r}; multiple presets/bindings "
                            "sharing one deployment are reported instead of being "
                            "split or cloned into new keys",
                            target=str(target_name),
                            queue=str(alias),
                            path=(
                                f"{path}#targets.{target_name}.slurm.queues."
                                f"{alias}.{key}"
                            ),
                            hint=(
                                "config v2 migration: use queue-local "
                                "environments under targets.<target>.queues.<alias>.environments "
                                "and queue.test; bindings/presets/provisioning "
                                "keys need a reviewed conversion"
                            ),
                        )
            envs = target.get("environments")
            if isinstance(envs, dict):
                for env_name, etable in envs.items():
                    if not isinstance(etable, dict):
                        continue
                    for key in sorted(
                        set(etable) & _UNSUPPORTED_LEGACY_ENV_KEYS
                    ):
                        problems.add(
                            "unsupported_legacy_environment_key",
                            "blocking",
                            f"[targets.{target_name}.environments.{env_name}] "
                            f"uses legacy key {key!r}; preset/binding/provisioning "
                            "metadata is not copied into a queue-local environment",
                            target=str(target_name),
                            environment=str(env_name),
                            path=(
                                f"{path}#targets.{target_name}.environments."
                                f"{env_name}.{key}"
                            ),
                            hint=(
                                "config v2 migration: review deployment identity, "
                                "ACL, trust and quotas before declaring a queue-local environment"
                            ),
                        )
    clients = raw.get("clients")
    if isinstance(clients, dict):
        for client_id, client in clients.items():
            if not isinstance(client, dict):
                continue
            for key in sorted(set(client) & _UNSUPPORTED_LEGACY_CLIENT_KEYS):
                problems.add(
                    "unsupported_legacy_client_key",
                    "blocking",
                    f"[clients.{client_id}] uses legacy key {key!r}; no automatic "
                    "grant or credential conversion is attempted",
                    client=str(client_id),
                    path=f"{path}#clients.{client_id}.{key}",
                    hint=(
                        "config v2 migration: use clients.<id>.access.<target> "
                        "after reviewing effective rights"
                    ),
                )


def _format_memory(mib: int) -> str:
    return f"{mib}M"


def _test_policy_raw(policy: object) -> dict[str, object]:
    raw: dict[str, object] = {}
    pairs = getattr(policy, "pairs", None)
    if pairs is not None:
        raw["pairs"] = [
            {"account": account, "qos": qos} for account, qos in pairs
        ]
    else:
        raw["accounts"] = list(getattr(policy, "accounts", ()) or ())
        raw["qos"] = list(getattr(policy, "qos", ()) or ())
    raw.update(
        {
            "max-nodes": int(getattr(policy, "max_nodes")),
            "max-gpus-per-node": int(getattr(policy, "max_gpus_per_node")),
            "max-cpus-per-node": int(getattr(policy, "max_cpus_per_node")),
            "max-mem-per-node": _format_memory(
                int(getattr(policy, "max_mem_mib_per_node"))
            ),
            "max-time": format_duration_minutes(
                int(getattr(policy, "max_time_minutes"))
            ),
            "max-attempts-per-draft": int(
                getattr(policy, "max_attempts_per_draft")
            ),
            "min-interval-seconds": int(
                getattr(policy, "min_interval_seconds")
            ),
        }
    )
    return raw


def _target_is_managed_slurm(target: TargetConfig) -> bool:
    policy = target.slurm_policy
    return policy is not None and bool(policy.queues)


def _target_has_policy_slurm(target: TargetConfig) -> bool:
    return target.slurm_policy is not None


def _old_effective_discovery(
    cfg: GatewayConfig,
    old_target_name: str,
    client_policy: ClientSlurmPolicy,
) -> frozenset[str]:
    target = cfg.targets.get(old_target_name)
    if target is None:
        return frozenset()
    policy = target.slurm_policy
    if policy is None or policy.discovery is None:
        return frozenset()
    grant = client_policy.slurm_discovery.get(old_target_name, frozenset())
    if not grant:
        return frozenset()
    if ALL_VISIBLE_DISCOVERY in grant:
        # Wildcard discovery is blocked separately; do not expand it here.
        return frozenset()
    if policy.discovery.all_visible:
        return frozenset(
            entry for entry in grant if entry != ALL_VISIBLE_DISCOVERY
        )
    return frozenset(policy.discovery.partitions or frozenset()) & frozenset(
        grant
    )


def _old_effective_tests(
    cfg: GatewayConfig,
    old_target_name: str,
    client_policy: ClientSlurmPolicy,
    partition: str,
) -> bool:
    target = cfg.targets.get(old_target_name)
    if target is None:
        return False
    policy = target.slurm_policy
    if policy is None or partition not in policy.tests:
        return False
    return partition in client_policy.slurm_tests.get(
        old_target_name, frozenset()
    )


def _old_shared_create_allowed(
    cfg: GatewayConfig,
    old_target_name: str,
    client_id: str,
) -> bool:
    client = cfg.clients.get(client_id)
    target = cfg.targets.get(old_target_name)
    if client is None or target is None:
        return False
    policy = target.slurm_policy
    if policy is None or policy.shared_queue is None:
        return False
    client_policy = client.slurm_policy
    if policy.shared_queue not in client_policy.allowed_queues.get(
        old_target_name, frozenset()
    ):
        return False
    if client_policy.shared_create.get(old_target_name) is not True:
        return False
    return client.job_limit(old_target_name) > 0


def _old_queue_limit(client: GatewayConfig, client_id: str, old_target: str, queue: str) -> int:
    c = client.clients[client_id]
    raw_limit = c.slurm_policy.queue_limits.get(old_target, {}).get(queue)
    job_limit = c.job_limit(old_target)
    if raw_limit is None:
        return job_limit
    return min(job_limit, int(raw_limit))


@dataclass
class _TargetBuild:
    name: str
    target: TargetConfig
    policy: TargetSlurmPolicy
    raw: dict[str, Any]
    declared_envs: list[str]
    recipes: dict[str, dict[str, object]]
    env_pins: dict[str, str]
    queue_raw: dict[str, dict[str, Any]]
    # alias -> materialized env names, full queues only
    queue_envs: dict[str, set[str]]
    # translated queue raw tables (full + stub)
    new_queues: dict[str, dict[str, Any]]
    stubs: set[str]
    partition_to_alias: dict[str, str]
    inspect_fields: bool
    queue_test_partitions: dict[str, str]  # alias -> partition that has test
    old_queue_tests: dict[str, object]  # partition -> TestPolicy
    new_slurm: dict[str, Any]


@dataclass
class _ClientIdentity:
    client: str
    target: str
    environment: str | None
    old_name: str
    queues: tuple[str, ...]


def _scan_env_recipe(
    target_name: str,
    env_name: str,
    env_raw: Mapping[str, Any],
    recipe: dict[str, object],
    env_pins: dict[str, str],
    problems: _Problems,
    source_path: str,
) -> None:
    for key, value in env_raw.items():
        if key in _RECIPE_SUPPORTED_KEYS:
            recipe[_RECIPE_SUPPORTED_KEYS[key]] = copy.deepcopy(value)
        elif key == _LEGACY_ENV_PIN_KEY:
            if isinstance(value, str) and value.strip():
                env_pins[env_name] = value.strip()
            else:
                problems.add(
                    "invalid_environment_pin",
                    "blocking",
                    f"environment {env_name!r} has an invalid host_key_sha256",
                    target=target_name,
                    environment=env_name,
                    path=source_path,
                )
        elif key in _LEGACY_ENV_UNSUPPORTED_KEYS:
            problems.add(
                "unsupported_environment_recipe_key",
                "blocking",
                f"[targets.{target_name}.environments.{env_name}] sets legacy "
                f"key {key!r}; config v2 recipes cannot carry target-level "
                "container limits, host homes or target controls, and the "
                "migration will not silently drop them",
                target=target_name,
                environment=env_name,
                path=f"{source_path}#targets.{target_name}.environments.{env_name}.{key}",
                hint=(
                    "config v2 migration: move target controls to the target, "
                    "review a queue-local recipe, or stay on the legacy schema"
                ),
            )
        else:
            problems.add(
                "unsupported_environment_recipe_key",
                "blocking",
                f"[targets.{target_name}.environments.{env_name}] has "
                f"unsupported key {key!r} for a v2 recipe",
                target=target_name,
                environment=env_name,
                path=f"{source_path}#targets.{target_name}.environments.{env_name}.{key}",
            )


def _translate_test_policy(policy: object) -> dict[str, object]:
    return _test_policy_raw(policy)


def _materialize_target(
    cfg: GatewayConfig,
    raw: Mapping[str, Any],
    name: str,
    identities_by_target: Mapping[str, list[_ClientIdentity]],
    problems: _Problems,
    source_path: str,
) -> _TargetBuild | None:
    target = cfg.targets[name]
    policy = target.slurm_policy
    if policy is None or not policy.queues:
        return None
    raw_target = raw.get("targets", {}).get(name, {})
    if not isinstance(raw_target, dict):
        raw_target = {}
    raw_envs = raw_target.get("environments", {})
    if not isinstance(raw_envs, dict):
        raw_envs = {}
    declared_envs: list[str] = []
    recipes: dict[str, dict[str, object]] = {}
    env_pins: dict[str, str] = {}
    for env_name, env_table in raw_envs.items():
        try:
            env_name = validate_target_name(env_name)
        except ConfigError as exc:
            problems.add(
                "invalid_environment_name",
                "blocking",
                str(exc),
                target=name,
                path=source_path,
            )
            continue
        if not isinstance(env_table, dict):
            problems.add(
                "invalid_environment_table",
                "blocking",
                f"[targets.{name}.environments.{env_name}] must be a table",
                target=name,
                environment=env_name,
            )
            continue
        declared_envs.append(env_name)
        recipe: dict[str, object] = {}
        _scan_env_recipe(
            name,
            env_name,
            env_table,
            recipe,
            env_pins,
            problems,
            source_path,
        )
        recipes[env_name] = recipe
    if not declared_envs:
        problems.add(
            "no_declared_environment",
            "blocking",
            f"target {name!r} has managed Slurm queues but no explicit legacy "
            "environment; an implicit base environment is not invented or renamed",
            target=name,
            path=f"{source_path}#targets.{name}",
            hint=(
                "config v2 migration: declare reviewed [targets.<target>.environments.<name>] "
                "recipes and grant them explicitly, or stay on the legacy schema"
            ),
        )

    raw_queues = raw_target.get("slurm", {}).get("queues", {})
    if not isinstance(raw_queues, dict):
        raw_queues = {}
    raw_queue_aliases = list(policy.queues)
    # Duplicate physical aliases are never silently folded.
    partition_aliases: dict[str, list[str]] = {}
    for alias, profile in policy.queues.items():
        if isinstance(profile, StubQueue):
            continue
        partition_aliases.setdefault(profile.partition, []).append(alias)
    for partition, aliases in sorted(partition_aliases.items()):
        if len(aliases) > 1:
            problems.add(
                "duplicate_physical_alias",
                "blocking",
                f"target {name!r}: physical partition {partition!r} is mapped "
                f"by multiple queue aliases {sorted(aliases)!r}; alias-specific "
                "rights cannot be preserved without a reviewed logical alias",
                target=name,
                path=f"{source_path}#targets.{name}.slurm.queues",
                hint=(
                    "config v2 migration: keep one logical alias per physical "
                    "partition or review explicit alias grants"
                ),
            )

    # Determine runnable environment names per queue from old client rights.
    envs_on_queue: dict[str, set[str]] = {alias: set() for alias in raw_queue_aliases}
    for ident in identities_by_target.get(name, ()):
        if ident.environment is None:
            continue
        for queue in ident.queues:
            if queue in envs_on_queue:
                envs_on_queue[queue].add(ident.environment)
    env_queue_usage: dict[str, set[str]] = {}
    for queue, envs in envs_on_queue.items():
        for env_name in envs:
            env_queue_usage.setdefault(env_name, set()).add(queue)
    for env_name, queues in sorted(env_queue_usage.items()):
        if len(queues) > 1:
            problems.add(
                "multi_queue_environment_mapping",
                "blocking",
                f"target {name!r} legacy environment {env_name!r} is shared "
                f"across queues {sorted(queues)!r}; v2 splits one legacy "
                "identity into per-queue deployments and paths, which is not "
                "performed silently",
                target=name,
                environment=env_name,
                hint=(
                    "config v2 migration: review one queue-local deployment "
                    "per queue or keep the legacy schema active"
                ),
            )

    default_queue = policy.default_queue
    shared_queue = policy.shared_queue
    old_tests = dict(policy.tests)
    inspect_fields = bool(
        policy.inspect is not None
        and policy.discovery is not None
        and getattr(policy.discovery, "fields", frozenset())
    )
    new_queues: dict[str, dict[str, Any]] = {}
    stubs: set[str] = set()
    queue_envs: dict[str, set[str]] = {}
    partition_to_alias: dict[str, str] = {}
    queue_test_partitions: dict[str, str] = {}

    for alias in raw_queue_aliases:
        profile = policy.queues[alias]
        if isinstance(profile, StubQueue):
            # Not produced by the current v1 loader but keep safe handling.
            new_queues[alias] = {"partition": profile.partition}
            stubs.add(alias)
            partition_to_alias.setdefault(profile.partition, alias)
            continue
        runnable_envs = envs_on_queue.get(alias, set())
        chosen_envs: set[str]
        if len(runnable_envs) > 1:
            problems.add(
                "multiple_environments_per_queue",
                "blocking",
                f"target {name!r} queue {alias!r} is used with multiple legacy "
                f"environments {sorted(runnable_envs)!r}; a single queue default "
                "and deployment identity cannot be chosen without review",
                target=name,
                queue=alias,
                hint=(
                    "config v2 migration: choose one reviewed queue-local "
                    "deployment or split into explicit named environments with "
                    "new grants, costs and test evidence"
                ),
            )
            chosen_envs = set(runnable_envs)
        elif len(runnable_envs) == 1:
            chosen_envs = set(runnable_envs)
        elif len(declared_envs) == 1:
            chosen_envs = {declared_envs[0]}
        else:
            chosen_envs = set()
        if not chosen_envs:
            # No runnable environment can be materialized.  A queue that
            # previously existed but was not runnable is preserved as a stub;
            # referenced defaults/shared queues block instead of changing
            # selection semantics.
            if alias == default_queue:
                problems.add(
                    "default_queue_not_runnable",
                    "blocking",
                    f"target {name!r}: default queue {alias!r} has no unambiguous "
                    "environment and would become a discovery-only stub",
                    target=name,
                    queue=alias,
                    hint=(
                        "config v2 migration: declare an explicit environment "
                        "and a reviewed default queue"
                    ),
                )
            if alias == shared_queue:
                problems.add(
                    "shared_queue_not_runnable",
                    "blocking",
                    f"target {name!r}: shared queue {alias!r} has no unambiguous "
                    "environment and would become a discovery-only stub",
                    target=name,
                    queue=alias,
                )
            stub_table: dict[str, Any] = {"partition": profile.partition}
            if profile.partition in old_tests:
                stub_table["test"] = _translate_test_policy(
                    old_tests[profile.partition]
                )
                queue_test_partitions[alias] = profile.partition
            new_queues[alias] = stub_table
            stubs.add(alias)
            partition_to_alias.setdefault(profile.partition, alias)
            problems.add(
                "queue_without_grants_becomes_stub",
                "warning",
                f"target {name!r}: queue {alias!r} has no runnable old grant "
                "and is preserved as a discovery-only stub",
                target=name,
                queue=alias,
            )
            continue
        env_name = next(iter(chosen_envs))
        queue_raw = raw_queues.get(alias, {})
        if not isinstance(queue_raw, dict):
            queue_raw = {}
        table: dict[str, Any] = {}
        for key in _QUEUE_COPY_KEYS:
            if key in queue_raw:
                table[key] = copy.deepcopy(queue_raw[key])
        limits_table: dict[str, Any] = {}
        for flat_key, nested_key in _QUEUE_LIMIT_KEY_MAP:
            if flat_key in queue_raw:
                limits_table[nested_key] = copy.deepcopy(queue_raw[flat_key])
        if limits_table:
            table["limits"] = limits_table
        local_env: dict[str, Any] = {}
        if env_name in env_pins:
            local_env["host_key_sha256"] = env_pins[env_name]
        table["environments"] = {env_name: local_env}
        table["default-environment"] = env_name
        if profile.partition in old_tests:
            table["test"] = _translate_test_policy(
                old_tests[profile.partition]
            )
            queue_test_partitions[alias] = profile.partition
        new_queues[alias] = table
        queue_envs[alias] = {env_name}
        if profile.partition in partition_to_alias:
            problems.add(
                "duplicate_physical_alias",
                "blocking",
                f"target {name!r}: physical partition {profile.partition!r} "
                "is mapped by multiple queue aliases",
                target=name,
                queue=alias,
            )
        else:
            partition_to_alias[profile.partition] = alias

    # Stubs for previously discoverable/testable partitions with no queue.
    explicit_discovery_parts: set[str] = set()
    if policy.discovery is not None and not getattr(
        policy.discovery, "all_visible", False
    ):
        explicit_discovery_parts = set(policy.discovery.partitions or frozenset())
    candidate_stub_partitions: set[str] = set(explicit_discovery_parts)
    candidate_stub_partitions.update(old_tests)
    # Client test grants may name physical partitions that are only stubs.
    for client in cfg.clients.values():
        for old_name, grants in client.slurm_policy.slurm_tests.items():
            if old_name == name or old_name.startswith(f"{name}."):
                candidate_stub_partitions.update(
                    entry for entry in grants if entry != ALL_VISIBLE_DISCOVERY
                )
    for partition in sorted(candidate_stub_partitions):
        if partition in partition_to_alias:
            continue
        if partition not in explicit_discovery_parts and partition not in old_tests:
            continue
        try:
            alias = validate_target_name(partition)
        except ConfigError:
            problems.add(
                "unresolved_partition_alias",
                "blocking",
                f"target {name!r}: discoverable physical partition "
                f"{partition!r} cannot be represented as a literal queue alias",
                target=name,
                queue=partition,
                hint=(
                    "config v2 migration: choose a reviewed literal alias "
                    "for this physical partition"
                ),
            )
            continue
        if alias in new_queues:
            problems.add(
                "unresolved_partition_alias",
                "blocking",
                f"target {name!r}: physical partition {partition!r} collides "
                f"with existing queue alias {alias!r}",
                target=name,
                queue=alias,
            )
            continue
        stub_table = {"partition": partition}
        if partition in old_tests:
            stub_table["test"] = _translate_test_policy(old_tests[partition])
            queue_test_partitions[alias] = partition
        new_queues[alias] = stub_table
        stubs.add(alias)
        partition_to_alias[partition] = alias

    # Any old test policy whose partition resolves to no alias is an
    # unresolved conversion and blocks activation.
    for partition in sorted(old_tests):
        if partition not in partition_to_alias:
            problems.add(
                "unresolved_test_partition",
                "blocking",
                f"target {name!r}: legacy test policy partition {partition!r} "
                "does not map to any queue alias or discoverable stub",
                target=name,
                queue=partition,
                hint=(
                    "config v2 migration: configure test policy under a reviewed "
                    "queue or discovery stub"
                ),
            )

    # Discovery fields require an inspect policy in v2.
    if policy.discovery is not None and policy.inspect is None:
        problems.add(
            "discovery_without_inspect",
            "blocking",
            f"target {name!r} has slurm.discovery without slurm.inspect; v2 "
            "discovery fields live under slurm.inspect.fields",
            target=name,
            path=f"{source_path}#targets.{name}.slurm.discovery",
            hint=(
                "config v2 migration: add a reviewed [targets.<target>.slurm.inspect] "
                "operations table and move discovery fields to inspect.fields"
            ),
        )
    if policy.discovery is not None and getattr(
        policy.discovery, "all_visible", False
    ):
        problems.add(
            "wildcard_discovery",
            "blocking",
            f"target {name!r} uses all-visible discovery wildcard; wildcard "
            "grants are never expanded during migration",
            target=name,
            path=f"{source_path}#targets.{name}.slurm.discovery",
            hint=(
                "config v2 migration: list explicit physical partitions as "
                "reviewed queue/stub entries and grant them per client"
            ),
        )

    # Build new target slurm table.
    raw_slurm = raw_target.get("slurm", {})
    if not isinstance(raw_slurm, dict):
        raw_slurm = {}
    new_slurm: dict[str, Any] = {}
    for key, value in raw_slurm.items():
        if key in (
            "queues",
            "discovery",
            "tests",
            "shared-create",
            "shared_create",
            "inspect",
        ):
            continue
        new_slurm[key] = copy.deepcopy(value)
    if policy.inspect is not None:
        inspect_raw: dict[str, Any] = {}
        raw_inspect = raw_slurm.get("inspect", {})
        if isinstance(raw_inspect, dict):
            for key in (
                "operations",
                "timeout-seconds",
                "max-output-bytes",
                "cache-seconds",
                "accounting-lookback-seconds",
            ):
                if key in raw_inspect:
                    inspect_raw[key] = copy.deepcopy(raw_inspect[key])
        if "operations" not in inspect_raw:
            inspect_raw["operations"] = sorted(policy.inspect.operations)
        fields: list[str] = []
        if policy.discovery is not None:
            fields = sorted(policy.discovery.fields)
        if fields:
            inspect_raw["fields"] = fields
        new_slurm["inspect"] = inspect_raw

    return _TargetBuild(
        name=name,
        target=target,
        policy=policy,
        raw=raw_target,
        declared_envs=declared_envs,
        recipes=recipes,
        env_pins=env_pins,
        queue_raw=raw_queues,
        queue_envs=queue_envs,
        new_queues=new_queues,
        stubs=stubs,
        partition_to_alias=partition_to_alias,
        inspect_fields=inspect_fields,
        queue_test_partitions=queue_test_partitions,
        old_queue_tests=old_tests,
        new_slurm=new_slurm,
    )


def _old_grant_summary(
    cfg: GatewayConfig,
    client_id: str,
    target_name: str,
    build: _TargetBuild,
    identities: list[_ClientIdentity],
) -> dict[str, object]:
    client = cfg.clients[client_id]
    client_policy = client.slurm_policy
    env_limits: dict[str, int] = {}
    allowed_queues: dict[str, list[str]] = {}
    effective_queue_limits: dict[str, dict[str, int]] = {}
    shared_create: dict[str, bool] = {}
    shared_use_queues: dict[str, list[str]] = {}
    test_partitions: set[str] = set()
    discovery_partitions: set[str] = set()
    for ident in identities:
        env_name = ident.environment
        if env_name is None:
            continue
        job_limit = client.job_limit(ident.old_name)
        env_limits[env_name] = min(
            env_limits.get(env_name, job_limit), job_limit
        )
        allowed = sorted(
            q for q in ident.queues if q in build.policy.queues
        )
        allowed_queues[env_name] = allowed
        quota = client.slurm_policy.queue_limits.get(
            ident.old_name, {}
        )
        effective_queue_limits[env_name] = {
            q: min(job_limit, int(quota.get(q, job_limit))) for q in allowed
        }
        shared_create[env_name] = _old_shared_create_allowed(
            cfg, ident.old_name, client_id
        )
        shared_use_queues[env_name] = [
            q for q in allowed if q == build.policy.shared_queue
        ]
        for q in allowed:
            profile = build.policy.queues.get(q)
            if isinstance(profile, QueueProfile) and _old_effective_tests(
                cfg,
                ident.old_name,
                client_policy,
                profile.partition,
            ):
                test_partitions.add(profile.partition)
        discovery_partitions.update(
            _old_effective_discovery(
                cfg, ident.old_name, client_policy
            )
        )
    resource_limits = {
        str(pool): {str(key): int(value) for key, value in dict(limits).items()}
        for pool, limits in client_policy.resource_limits.items()
    }
    pool_limits: dict[str, dict[str, int | None]] = {}
    pool_name = build.policy.resource_pool
    if pool_name is not None and pool_name in cfg.resource_pools:
        eff = effective_pool_limits(
            cfg.resource_pools[pool_name], client_policy
        )
        pool_limits[pool_name] = {
            "max-active-jobs": eff.max_active_jobs,
            "max-total-nodes": eff.max_total_nodes,
            "max-total-gpus": eff.max_total_gpus,
            "max-total-cpus": eff.max_total_cpus,
            "max-total-memory": eff.max_total_memory_mib,
        }
    return {
        "environment_limits": env_limits,
        "allowed_queues": allowed_queues,
        "effective_queue_limits": effective_queue_limits,
        "shared_create": shared_create,
        "shared_use_queues": shared_use_queues,
        "test_partitions": sorted(test_partitions),
        "discovery_partitions": sorted(discovery_partitions),
        "resource_limits": resource_limits,
        "pool_limits": pool_limits,
    }


def _new_grant_summary(
    new_cfg: GatewayConfig,
    new_snapshot: object,
    client_id: str,
    target_name: str,
) -> dict[str, object]:
    from .slurm_policy import PolicySnapshot

    assert isinstance(new_snapshot, PolicySnapshot)
    client = new_cfg.clients[client_id]
    client_policy = new_snapshot.clients.get(
        client_id
    ) or ClientSlurmPolicy()
    target_policy = new_snapshot.targets.get(target_name) or TargetSlurmPolicy()
    access = target_access(client_policy, target_name)
    env_limits: dict[str, int] = {}
    allowed_queues: dict[str, list[str]] = {}
    effective_queue_limits: dict[str, dict[str, int]] = {}
    shared_create: dict[str, bool] = {}
    shared_use_queues: dict[str, list[str]] = {}
    test_partitions: set[str] = set()
    discovery_partitions: set[str] = set()
    if access is not None:
        env_limits = {
            str(name): int(value)
            for name, value in access.environment_limits.items()
        }
        for queue_name, qaccess in access.queues.items():
            profile = target_policy.queues.get(queue_name)
            partition = getattr(profile, "partition", None)
            for env_name in qaccess.environments:
                allowed_queues.setdefault(env_name, []).append(queue_name)
                eff = effective_queue_max_jobs(
                    client_policy, target_name, queue_name
                )
                limit = access.environment_limits.get(env_name)
                if limit is not None:
                    eff = min(eff, limit)
                effective_queue_limits.setdefault(env_name, {})[
                    queue_name
                ] = eff
                if shared_use_granted(client_policy, target_name, queue_name):
                    shared_use_queues.setdefault(env_name, []).append(
                        queue_name
                    )
            if (
                qaccess.test
                and profile is not None
                and getattr(profile, "test", None) is not None
                and partition is not None
            ):
                test_partitions.add(partition)
        for env_name in set(env_limits) | set(allowed_queues):
            shared_queue = target_policy.shared_queue
            granted = False
            if (
                shared_queue is not None
                and shared_queue in allowed_queues.get(env_name, [])
            ):
                granted = shared_create_granted(
                    client_policy,
                    target_name,
                    shared_queue,
                    client,
                )
            shared_create[env_name] = bool(granted)
        if (
            target_policy.inspect is not None
            and getattr(target_policy.inspect, "fields", frozenset())
        ):
            for queue_name in access.queues:
                profile = target_policy.queues.get(queue_name)
                partition = getattr(profile, "partition", None)
                if partition is not None:
                    discovery_partitions.add(partition)
    for env_name in allowed_queues:
        allowed_queues[env_name] = sorted(allowed_queues[env_name])
        shared_use_queues[env_name] = sorted(
            shared_use_queues.get(env_name, [])
        )
    resource_limits = {
        str(pool): {str(key): int(value) for key, value in dict(limits).items()}
        for pool, limits in client_policy.resource_limits.items()
    }
    pool_limits: dict[str, dict[str, int | None]] = {}
    pool_name = target_policy.resource_pool
    if pool_name is not None and pool_name in new_cfg.resource_pools:
        eff = effective_pool_limits(
            new_cfg.resource_pools[pool_name], client_policy
        )
        pool_limits[pool_name] = {
            "max-active-jobs": eff.max_active_jobs,
            "max-total-nodes": eff.max_total_nodes,
            "max-total-gpus": eff.max_total_gpus,
            "max-total-cpus": eff.max_total_cpus,
            "max-total-memory": eff.max_total_memory_mib,
        }
    return {
        "environment_limits": env_limits,
        "allowed_queues": allowed_queues,
        "effective_queue_limits": effective_queue_limits,
        "shared_create": shared_create,
        "shared_use_queues": shared_use_queues,
        "test_partitions": sorted(test_partitions),
        "discovery_partitions": sorted(discovery_partitions),
        "resource_limits": resource_limits,
        "pool_limits": pool_limits,
    }


def _plan_semantics(plan: EffectivePlan) -> dict[str, object]:
    return {
        "partition": plan.partition,
        "association": [
            plan.association.account,
            plan.association.use_site_account,
            plan.association.qos,
            plan.association.use_site_qos,
        ],
        "node_shape": [
            plan.node_shape.cpus,
            plan.node_shape.gpus,
            plan.node_shape.memory_mib,
        ],
        "resources": [
            plan.resources.nodes,
            plan.resources.gpus,
            plan.resources.cpus,
            plan.resources.memory_mib,
        ],
        "allocation_mode": plan.allocation_mode,
        "walltime_minutes": plan.walltime_minutes,
        "runtime": plan.runtime,
        "shared": plan.shared,
    }


def _plan_cost(plan: EffectivePlan) -> dict[str, int]:
    return {
        "nodes": int(plan.resources.nodes),
        "gpus": int(plan.resources.gpus),
        "cpus": int(plan.resources.cpus),
        "memory_mib": int(plan.resources.memory_mib),
    }


def _plan_argv(plan: EffectivePlan) -> tuple[str, ...]:
    return tuple(plan.rendered.sbatch_argv) + tuple(plan.rendered.srun_argv)


def _old_trust(
    cfg: GatewayConfig,
    old_target_name: str,
    plan: EffectivePlan | None,
) -> dict[str, object]:
    target = cfg.targets[old_target_name]
    base_name = target.environment_of or target.name
    base_target = cfg.targets.get(base_name, target)
    return {
        "target_host_key_sha256": base_target.host_key_sha256,
        "environment_host_key_sha256": target.host_key_sha256
        if target.environment_of is not None
        else base_target.host_key_sha256,
        "route_host_key_sha256": target.route_host_key_sha256,
        "host_key_check": target.host_key_check,
        "container_user": (
            getattr(plan, "container_user", None)
            or container_login_user(target)
        ),
        "root_mode": getattr(plan, "root_mode", None) or target.root_mode,
    }


def _new_trust(
    new_cfg: GatewayConfig,
    new_snapshot: object,
    target_name: str,
    queue: str,
    environment: str,
    plan: EffectivePlan | None,
) -> dict[str, object]:
    from .slurm_policy import PolicySnapshot

    assert isinstance(new_snapshot, PolicySnapshot)
    target = new_cfg.targets[target_name]
    target_policy = new_snapshot.targets.get(target_name)
    env_obj = None
    if target_policy is not None:
        profile = target_policy.queues.get(queue)
        if isinstance(profile, QueueProfile):
            env_obj = profile.environments.get(environment)
    env_pin = env_obj.host_key_sha256 if env_obj is not None else None
    return {
        "target_host_key_sha256": target.host_key_sha256,
        "environment_host_key_sha256": env_pin,
        "route_host_key_sha256": target.route_host_key_sha256,
        "host_key_check": target.host_key_check,
        "container_user": (
            getattr(plan, "container_user", None)
            or container_login_user(target)
        ),
        "root_mode": getattr(plan, "root_mode", None) or target.root_mode,
    }


def _compare_grants(
    old_grants: Mapping[str, object], new_grants: Mapping[str, object]
) -> list[str]:
    differences: list[str] = []
    keys = sorted(set(old_grants) | set(new_grants))
    for key in keys:
        old_value = old_grants.get(key)
        new_value = new_grants.get(key)
        if old_value != new_value:
            differences.append(
                f"grants.{key}: old={old_value!r} new={new_value!r}"
            )
    return differences


def _next_paths(
    old_cfg: GatewayConfig,
    new_cfg: GatewayConfig,
    old_target_name: str,
    new_target_name: str,
    queue: str,
    environment: str,
    client_id: str,
    problems: _Problems,
) -> tuple[
    dict[str, str], dict[str, str], tuple[str, ...], tuple[str, ...]
]:
    old_target = old_cfg.targets[old_target_name]
    new_target = new_cfg.targets[new_target_name]
    old_root = (
        old_target.container.storage_root
        if old_target.container is not None
        else None
    )
    new_root = (
        new_target.container.storage_root
        if new_target.container is not None
        else None
    )
    old_home_root = old_target.home_base or old_root
    new_home_root = new_target.home_base or new_root
    old_paths = {
        "storage_root": "" if old_root is None else str(old_root),
        "home_base_root": ""
        if old_home_root is None
        else str(old_home_root),
    }
    new_paths = {
        "storage_root": "" if new_root is None else str(new_root),
        "home_base_root": ""
        if new_home_root is None
        else str(new_home_root),
    }
    differences: list[str] = []
    for key in ("storage_root", "home_base_root"):
        if old_paths[key] != new_paths[key]:
            differences.append(
                f"paths.{key}: old={old_paths[key]!r} new={new_paths[key]!r}"
            )
    changes: list[str] = []
    try:
        layout = bundle_module.environment_deployment_layout(
            new_target,
            queue,
            environment,
            principal=client_id,
            kind="private",
        )
    except Exception as exc:  # noqa: BLE001 - report as blocking comparison issue
        problems.add(
            "path_layout_unavailable",
            "blocking",
            f"cannot derive v2 deployment layout for target {new_target_name!r} "
            f"queue {queue!r} environment {environment!r}: {exc}",
            target=new_target_name,
            client=client_id,
            queue=queue,
            environment=environment,
            hint="review container storage-root and home_base paths",
        )
        return old_paths, new_paths, differences, ()
    if old_root:
        legacy_system_dir = f"{str(old_root).rstrip('/')}/{old_target_name}"
        if legacy_system_dir != layout.environment_dir:
            changes.append(
                f"legacy sandbox root {legacy_system_dir} -> "
                f"queue-local {layout.environment_dir}/images/<generation>/sandbox"
            )
        legacy_home = (
            f"{str(old_target.home_base).rstrip('/')}/{old_target_name}"
            if old_target.home_base
            else f"{legacy_system_dir}/home"
        )
        if legacy_home != layout.home_base:
            changes.append(
                f"legacy home base {legacy_home} -> queue-local "
                f"{layout.home_base}"
            )
    if changes:
        problems.add(
            "path_relocation",
            "warning",
            f"target {new_target_name!r} queue {queue!r} environment "
            f"{environment!r}: legacy v1 paths relocate under the queue-local "
            f"layout ({'; '.join(changes)}); review data movement before switching",
            target=new_target_name,
            queue=queue,
            environment=environment,
            hint=(
                "config v2 migration: back up legacy homes/sandboxes and plan "
                "reviewed data movement or an explicit preserved mapping"
            ),
        )
    return old_paths, new_paths, differences, tuple(changes)


def _make_comparison(
    *,
    client: str,
    old_target: str,
    new_target: str,
    queue: str | None,
    environment: str | None,
    old_plan: EffectivePlan | None,
    new_plan: EffectivePlan | None,
    old_grants: Mapping[str, object],
    new_grants: Mapping[str, object],
    old_paths: Mapping[str, str],
    new_paths: Mapping[str, str],
    old_trust: Mapping[str, object],
    new_trust: Mapping[str, object],
    path_changes: tuple[str, ...],
) -> PlanComparison:
    differences: list[str] = []
    if old_plan is not None and new_plan is not None:
        old_sem = _plan_semantics(old_plan)
        new_sem = _plan_semantics(new_plan)
        for key in sorted(set(old_sem) | set(new_sem)):
            if old_sem.get(key) != new_sem.get(key):
                differences.append(
                    f"plan.{key}: old={old_sem.get(key)!r} "
                    f"new={new_sem.get(key)!r}"
                )
    elif old_plan is None and new_plan is None:
        old_sem = new_sem = {}
    else:
        differences.append("plan resolution differs between old and new config")
    old_argv = _plan_argv(old_plan) if old_plan is not None else ()
    new_argv = _plan_argv(new_plan) if new_plan is not None else ()
    if old_argv != new_argv:
        differences.append(
            f"argv: old={list(old_argv)!r} new={list(new_argv)!r}"
        )
    old_cost = (
        _plan_cost(old_plan) if old_plan is not None else {}
    )
    new_cost = (
        _plan_cost(new_plan) if new_plan is not None else {}
    )
    if old_cost != new_cost:
        differences.append(
            f"cost: old={old_cost!r} new={new_cost!r}"
        )
    differences.extend(_compare_grants(old_grants, new_grants))
    for key in sorted(set(old_paths) | set(new_paths)):
        if old_paths.get(key) != new_paths.get(key):
            differences.append(
                f"paths.{key}: old={old_paths.get(key)!r} "
                f"new={new_paths.get(key)!r}"
            )
    for key in sorted(set(old_trust) | set(new_trust)):
        if old_trust.get(key) != new_trust.get(key):
            differences.append(
                f"trust.{key}: old={old_trust.get(key)!r} "
                f"new={new_trust.get(key)!r}"
            )
    return PlanComparison(
        client=client,
        target=new_target,
        queue=queue,
        environment=environment,
        old_plan_digest=(
            old_plan.plan_digest if old_plan is not None else None
        ),
        new_plan_digest=(
            new_plan.plan_digest if new_plan is not None else None
        ),
        old_argv=old_argv,
        new_argv=new_argv,
        old_grants=MappingProxyType(dict(old_grants)),
        new_grants=MappingProxyType(dict(new_grants)),
        old_cost=MappingProxyType(old_cost),
        new_cost=MappingProxyType(new_cost),
        old_paths=MappingProxyType(dict(old_paths)),
        new_paths=MappingProxyType(dict(new_paths)),
        old_trust=MappingProxyType(dict(old_trust)),
        new_trust=MappingProxyType(dict(new_trust)),
        equal=not differences,
        differences=tuple(differences),
        path_changes=path_changes,
    )


def _historical_charge_issues(
    raw_records: object,
    builds: Mapping[str, _TargetBuild],
    problems: _Problems,
) -> None:
    if raw_records is None:
        return
    if isinstance(raw_records, Mapping):
        if "charges" in raw_records:
            records = raw_records.get("charges")
        elif "records" in raw_records:
            records = raw_records.get("records")
        else:
            records = [raw_records]
    else:
        records = raw_records
    if isinstance(records, (str, bytes)) or not isinstance(records, Iterable):
        problems.add(
            "invalid_historical_state",
            "blocking",
            "historical charge input must be an iterable of records",
            hint="provide job/charge records as mappings for offline mapping checks",
        )
        return
    for index, record in enumerate(records):
        if not isinstance(record, Mapping):
            problems.add(
                "invalid_historical_state",
                "blocking",
                f"historical charge record {index} is not a mapping",
            )
            continue
        target = record.get("target")
        target_build = builds.get(str(target)) if target is not None else None
        if target_build is None:
            problems.add(
                "unmapped_historical_charge",
                "blocking",
                f"historical charge record {index} references target "
                f"{target!r} which is not a migrated managed Slurm target",
                target=str(target) if target is not None else None,
                hint=(
                    "config v2 migration: reconcile historical/unpriced charges "
                    "before enabling new admissions on the v2 config"
                ),
            )
            continue
        queue_selector = record.get("queue", record.get("partition"))
        env_name = record.get("environment")
        resolved_alias: str | None = None
        if queue_selector is not None:
            selector = str(queue_selector)
            if selector in target_build.new_queues:
                resolved_alias = selector
            else:
                resolved_alias = target_build.partition_to_alias.get(selector)
            if resolved_alias is None:
                problems.add(
                    "unmapped_historical_charge",
                    "blocking",
                    f"historical charge record {index} on target "
                    f"{target_build.name!r} references unmapped queue/partition "
                    f"{selector!r}",
                    target=target_build.name,
                    queue=selector,
                    hint=(
                        "config v2 migration: map the historical charge to a "
                        "reviewed canonical queue and environment before switching"
                    ),
                )
                continue
        if not isinstance(env_name, str) or not env_name:
            problems.add(
                "unmapped_historical_charge",
                "blocking",
                f"historical charge record {index} on target "
                f"{target_build.name!r} has no canonical environment mapping",
                target=target_build.name,
                queue=resolved_alias,
                hint=(
                    "config v2 migration: resolve legacy/target-level charges "
                    "to a queue-local environment before enabling v2"
                ),
            )
            continue
        if resolved_alias is not None:
            allowed_envs = target_build.queue_envs.get(resolved_alias, set())
            if env_name not in allowed_envs:
                problems.add(
                    "unmapped_historical_charge",
                    "blocking",
                    f"historical charge record {index} on target "
                    f"{target_build.name!r} queue {resolved_alias!r} names "
                    f"unmapped environment {env_name!r}",
                    target=target_build.name,
                    queue=resolved_alias,
                    environment=env_name,
                    hint=(
                        "config v2 migration: reconcile the environment identity "
                        "or keep the legacy config active"
                    ),
                )
                continue
        elif env_name not in target_build.declared_envs:
            problems.add(
                "unmapped_historical_charge",
                "blocking",
                f"historical charge record {index} on target "
                f"{target_build.name!r} names unmapped environment {env_name!r}",
                target=target_build.name,
                environment=env_name,
            )
            continue
        priced = True
        if "priced" in record:
            priced = record.get("priced") is True
        for price_key in ("cost", "price", "unit_cost", "rate"):
            if price_key in record and record.get(price_key) is None:
                priced = False
        if not priced:
            problems.add(
                "unpriced_historical_charge",
                "blocking",
                f"historical charge record {index} on target "
                f"{target_build.name!r} is unpriced; unpriced charges block "
                "new admissions until reconciled",
                target=target_build.name,
                queue=resolved_alias,
                environment=env_name,
                hint=(
                    "config v2 migration: assign reviewed pricing or reconcile "
                    "the charge before enabling the canonical config"
                ),
            )


def _output_path_problem(path: Path) -> str | None:
    if path.exists() or path.is_symlink():
        if path.is_symlink():
            return "output directory must not be a symbolic link"
        if not path.is_dir():
            return "output path exists and is not a directory"
        try:
            if any(path.iterdir()):
                return "output directory already exists and is not empty"
        except OSError as exc:
            return f"cannot inspect output directory: {exc}"
    # Reject symlink components in existing ancestors.
    current = path
    while True:
        parent = current.parent
        if parent == current:
            break
        if parent.exists() and parent.is_symlink():
            return "output directory path contains a symbolic link"
        current = parent
    return None


@dataclass(frozen=True)
class _WriteOutcome:
    generated: tuple[str, ...] = ()
    wrote: bool = False
    candidate_path: Path | None = None
    candidate_identity: tuple[int, int] | None = None
    output_dir: Path | None = None
    created_output_dir: bool = False
    output_dir_identity: tuple[int, int] | None = None


def _file_identity(st: os.stat_result) -> tuple[int, int]:
    return (st.st_dev, st.st_ino)


def _unlink_owned_file(
    path: Path, identity: tuple[int, int] | None
) -> None:
    if identity is None:
        return
    try:
        current = os.lstat(path)
    except OSError:
        return
    if not stat.S_ISREG(current.st_mode):
        return
    if _file_identity(current) != identity:
        return
    try:
        os.unlink(path)
    except OSError:
        pass


def _rmdir_owned_dir(
    path: Path, identity: tuple[int, int] | None
) -> None:
    if identity is None:
        return
    try:
        current = os.lstat(path)
    except OSError:
        return
    if not stat.S_ISDIR(current.st_mode):
        return
    if _file_identity(current) != identity:
        return
    try:
        os.rmdir(path)
    except OSError:
        pass


def _write_all(fd: int, data: bytes) -> None:
    remaining = memoryview(data)
    while remaining:
        written = os.write(fd, remaining)
        if written <= 0:
            raise OSError("short write while writing candidate config")
        remaining = remaining[written:]


def _discard_published_candidate(outcome: _WriteOutcome) -> None:
    if outcome.candidate_path is not None:
        _unlink_owned_file(
            outcome.candidate_path, outcome.candidate_identity
        )
    if outcome.created_output_dir and outcome.output_dir is not None:
        _rmdir_owned_dir(
            outcome.output_dir, outcome.output_dir_identity
        )


def _write_candidate(
    output_dir: Path,
    text: str,
    problems: _Problems,
) -> _WriteOutcome:
    problem = _output_path_problem(output_dir)
    if problem is not None:
        problems.add(
            "unsafe_output_directory",
            "blocking",
            problem,
            path=str(output_dir),
            hint=(
                "config v2 migration: choose a new or empty directory outside "
                "the input include graph; existing files are never overwritten"
            ),
        )
        return _WriteOutcome()
    candidate_path = output_dir / CANDIDATE_FILENAME
    payload = text.encode("utf-8")
    created_dir = False
    output_identity: tuple[int, int] | None = None
    staging_fd: int | None = None
    staging_path: Path | None = None
    staging_identity: tuple[int, int] | None = None
    try:
        if not output_dir.exists():
            output_dir.parent.mkdir(parents=True, exist_ok=True)
            os.mkdir(output_dir, 0o700)
            created_dir = True
            output_identity = _file_identity(os.lstat(output_dir))
            os.chmod(output_dir, 0o700)
        staging_fd, staging_name = tempfile.mkstemp(
            prefix=f".{CANDIDATE_FILENAME}.",
            suffix=".tmp",
            dir=str(output_dir),
        )
        staging_path = Path(staging_name)
        staging_identity = _file_identity(os.fstat(staging_fd))
        os.fchmod(staging_fd, 0o600)
        _write_all(staging_fd, payload)
        os.close(staging_fd)
        staging_fd = None
        # Publish atomically without replacing an existing candidate.  If a
        # competing writer published first, link() fails with EEXIST.
        os.link(staging_path, candidate_path)
        _unlink_owned_file(staging_path, staging_identity)
        staging_path = None
    except OSError as exc:
        if staging_fd is not None:
            try:
                os.close(staging_fd)
            except OSError:
                pass
        if staging_path is not None:
            _unlink_owned_file(staging_path, staging_identity)
        if created_dir:
            _rmdir_owned_dir(output_dir, output_identity)
        problems.add(
            "output_write_failed",
            "blocking",
            f"could not write candidate config: {exc}",
            path=str(output_dir),
        )
        return _WriteOutcome()
    return _WriteOutcome(
        generated=(str(candidate_path),),
        wrote=True,
        candidate_path=candidate_path,
        candidate_identity=staging_identity,
        output_dir=output_dir,
        created_output_dir=created_dir,
        output_dir_identity=output_identity,
    )


def _run_migration(
    config_path: str | Path,
    *,
    output_dir: str | Path | None,
    write: bool,
    historical_charges: object,
    state: object,
) -> MigrationReport:
    source = Path(config_path)
    source_text = str(source)
    out_value: Path | None = None
    if output_dir is not None:
        out_value = Path(output_dir)
    out_text = None if out_value is None else str(out_value)
    problems = _Problems()
    base_report = dict(
        source_config=source_text,
        output_directory=out_text,
        comparisons=(),
        generated_files=(),
        writes_performed=False,
    )

    def finish() -> MigrationReport:
        status: Status = "blocked" if problems.blocking() else "ok"
        return MigrationReport(
            status=status,
            source_config=source_text,
            output_directory=out_text,
            issues=problems.issues,
            comparisons=base_report["comparisons"],  # type: ignore[arg-type]
            generated_files=base_report["generated_files"],  # type: ignore[arg-type]
            writes_performed=bool(base_report["writes_performed"]),
        )

    try:
        raw, ordered, sources = config_module._load_toml_files(source)
    except ConfigError as exc:
        problems.add(
            "config_load_failed",
            "blocking",
            f"could not read v1 config: {exc}",
            path=source_text,
        )
        return finish()

    if CONFIG_VERSION_KEY in raw:
        problems.add(
            "unsupported_config_version",
            "blocking",
            f"input already declares {CONFIG_VERSION_KEY}; only absent-version "
            "v1 configs are translated offline",
            path=source_text,
            hint=(
                "config v2 migration: validate an already-v2 config directly "
                "and keep v1 migration inputs versionless"
            ),
        )
        _scan_preset_tables(raw, problems, source_text, v2=True)
        return finish()

    _raw_unsupported_scan(raw, problems, source_text)
    targets_raw = raw.get("targets")
    if isinstance(targets_raw, dict):
        for target_name, target_raw in targets_raw.items():
            if isinstance(target_raw, dict) and "queues" in target_raw:
                problems.add(
                    "mixed_schema_or_already_v2",
                    "blocking",
                    f"[targets.{target_name}] uses v2 key 'queues' in a "
                    "versionless config; mixed schemas are rejected atomically",
                    target=str(target_name),
                    path=source_text,
                    hint=(
                        f"set '{CONFIG_VERSION_KEY} = 2' only when the whole "
                        "include graph is canonical v2"
                    ),
                )
    clients_raw = raw.get("clients")
    if isinstance(clients_raw, dict):
        for client_id, client_raw in clients_raw.items():
            if isinstance(client_raw, dict) and "access" in client_raw:
                problems.add(
                    "mixed_schema_or_already_v2",
                    "blocking",
                    f"[clients.{client_id}] uses v2 key 'access' in a "
                    "versionless config; mixed schemas are rejected atomically",
                    client=str(client_id),
                    path=source_text,
                    hint=(
                        f"set '{CONFIG_VERSION_KEY} = 2' only when the whole "
                        "include graph is canonical v2"
                    ),
                )

    secrets = _collect_secrets(raw, None)
    if problems.blocking():
        return finish()

    try:
        cfg = load_config(source)
    except (ConfigError, OSError) as exc:
        problems.add(
            "config_load_failed",
            "blocking",
            f"v1 loader rejected config: {_sanitize(exc, secrets)}",
            path=source_text,
        )
        return finish()
    if cfg.config_version != 1:
        problems.add(
            "unsupported_config_version",
            "blocking",
            "input did not load through the versionless v1 loader",
            path=source_text,
        )
        return finish()
    secrets = _collect_secrets(raw, cfg)
    old_snapshot = cfg.policy_snapshot or load_policy_snapshot(cfg)

    target_env_names: dict[str, tuple[str, str]] = {}
    base_targets: list[str] = []
    for name, target in cfg.targets.items():
        if target.environment_of is not None:
            continue
        base_targets.append(name)
        raw_envs = raw.get("targets", {}).get(name, {}).get("environments", {})
        if isinstance(raw_envs, dict):
            for env_name in raw_envs:
                full = f"{name}.{env_name}"
                if full in cfg.targets:
                    target_env_names[full] = (name, env_name)

    # Identify unprofiled Slurm and non-Slurm targets.
    for name in base_targets:
        target = cfg.targets[name]
        raw_target = raw.get("targets", {}).get(name, {})
        if not isinstance(raw_target, dict):
            raw_target = {}
        if _target_is_managed_slurm(target):
            if target.container is None or not target.container.storage_root:
                problems.add(
                    "missing_container_storage_root",
                    "blocking",
                    f"target {name!r} has no container storage-root; v2 "
                    "queue-local deployment paths cannot be derived",
                    target=name,
                    hint=(
                        "config v2 migration: configure [targets.<target>.container] "
                        "with storage-root or stay on the legacy schema"
                    ),
                )
            continue
        if _target_has_policy_slurm(target):
            problems.add(
                "unprofiled_slurm_requires_queues",
                "blocking",
                f"target {name!r} has Slurm policy without named queues; "
                "canonical v2 requires reviewed queues and environments",
                target=name,
                hint=(
                    "config v2 migration: define reviewed [targets.<target>.queues] "
                    "and environments, or keep the legacy schema active"
                ),
            )
            continue
        if config_module._v2_has_unprofiled_slurm(raw_target):
            problems.add(
                "legacy_unprofiled_slurm",
                "blocking",
                f"target {name!r} is a legacy unprofiled Slurm target; config v2 "
                "rejects it rather than changing its semantics silently",
                target=name,
                hint=(
                    "config v2 migration: stay on the versionless schema or "
                    "migrate to a reviewed canonical queue and environment"
                ),
            )

    # Build client identity view.
    identities_by_target: dict[str, list[_ClientIdentity]] = {}
    identities_by_client_target: dict[tuple[str, str], list[_ClientIdentity]] = {}
    for client_id, client in cfg.clients.items():
        if client.allow_all:
            problems.add(
                "wildcard_client_targets",
                "blocking",
                f"client {client_id!r} uses targets = ['*'] (allow-all); "
                "wildcard ACLs are never expanded or narrowed silently",
                client=client_id,
                hint=(
                    "config v2 migration: list explicit clients.<id>.access.<target> "
                    "and queue/environment grants"
                ),
            )
        for old_name in sorted(client.targets):
            mapped = target_env_names.get(old_name)
            if mapped is not None:
                base_name, env_name = mapped
                if _target_is_managed_slurm(cfg.targets[base_name]):
                    allowed = tuple(
                        sorted(
                            q
                            for q in client.slurm_policy.allowed_queues.get(
                                old_name, frozenset()
                            )
                            if q in cfg.targets[base_name].slurm_policy.queues
                        )
                    )
                    ident = _ClientIdentity(
                        client=client_id,
                        target=base_name,
                        environment=env_name,
                        old_name=old_name,
                        queues=allowed,
                    )
                    identities_by_target.setdefault(base_name, []).append(ident)
                    identities_by_client_target.setdefault(
                        (client_id, base_name), []
                    ).append(ident)
                continue
            if old_name in cfg.targets:
                target_cfg = cfg.targets[old_name]
                base_name = target_cfg.environment_of or old_name
                if _target_is_managed_slurm(cfg.targets.get(base_name, target_cfg)):
                    problems.add(
                        "implicit_base_environment",
                        "blocking",
                        f"client {client_id!r} accesses base target {old_name!r} "
                        "without an explicit named environment; the implicit "
                        "base container is not renamed into a queue-local "
                        "environment",
                        target=base_name,
                        client=client_id,
                        hint=(
                            "config v2 migration: review a named environment "
                            "identity and grant it explicitly, or stay on v1"
                        ),
                    )
        for old_name, grant in sorted(
            client.slurm_policy.slurm_discovery.items()
        ):
            if ALL_VISIBLE_DISCOVERY in grant or (
                POLICY_ALL_VISIBLE_DISCOVERY in grant
            ):
                problems.add(
                    "wildcard_discovery",
                    "blocking",
                    f"client {client_id!r} has wildcard discovery grant for "
                    f"target {old_name!r}; @all-visible is never expanded",
                    client=client_id,
                    target=(
                        target_env_names[old_name][0]
                        if old_name in target_env_names
                        else old_name
                    ),
                    hint=(
                        "config v2 migration: enumerate reviewed queue/stub "
                        "entries with explicit discovery visibility"
                    ),
                )

    # Validate client target references to managed targets even when a
    # base-target client has no queue grants (loader already restricts keys).
    for client_id, client in cfg.clients.items():
        for old_name, value in sorted(
            client.slurm_policy.shared_create.items()
        ):
            mapped = target_env_names.get(old_name)
            if mapped is None:
                continue
            base_name, env_name = mapped
            if not _target_is_managed_slurm(cfg.targets[base_name]):
                continue
            if old_name not in client.targets:
                problems.add(
                    "unresolved_shared_grant",
                    "blocking",
                    f"client {client_id!r} has shared_create for {old_name!r} "
                    "outside its target membership",
                    client=client_id,
                    target=base_name,
                    environment=env_name,
                )

    # Materialize managed targets.
    builds: dict[str, _TargetBuild] = {}
    for name in base_targets:
        if not _target_is_managed_slurm(cfg.targets[name]):
            continue
        build = _materialize_target(
            cfg,
            raw,
            name,
            identities_by_target,
            problems,
            source_text,
        )
        if build is not None:
            builds[name] = build

    # Verify unresolved physical selectors and build client access trees.
    new_clients_raw: dict[str, dict[str, Any]] = {}
    for client_id in raw.get("clients", {}):
        client = cfg.clients.get(str(client_id))
        if client is None:
            continue
        raw_client = raw.get("clients", {}).get(client_id, {})
        if not isinstance(raw_client, dict):
            raw_client = {}
        access: dict[str, Any] = {}
        client_policy = client.slurm_policy

        # Non-Slurm / Docker exact target access.
        for old_name in sorted(client.targets):
            if old_name in target_env_names:
                base_name, _ = target_env_names[old_name]
                if _target_is_managed_slurm(cfg.targets.get(base_name)):
                    continue
            if old_name in cfg.targets:
                target_cfg = cfg.targets[old_name]
                base_name = target_cfg.environment_of or old_name
                if _target_is_managed_slurm(cfg.targets.get(base_name, target_cfg)):
                    continue
                entry: dict[str, Any] = {
                    "max-jobs": client.job_limit(old_name)
                }
                if client_policy.shared_create.get(old_name) is True:
                    entry["shared-create"] = True
                access[old_name] = entry

        # Managed Slurm target access trees.
        for base_name in sorted(builds):
            idents = identities_by_client_target.get((client_id, base_name), [])
            if not idents:
                # A client may still have discovery/test grants only through
                # explicit target membership; all such keys are in idents.
                continue
            build = builds[base_name]
            env_idents: list[_ClientIdentity] = []
            seen_envs: set[str] = set()
            for ident in idents:
                if ident.environment is None:
                    continue
                env_idents.append(ident)
                seen_envs.add(ident.environment)
            if not env_idents:
                continue
            # Strictly intersect every legacy right before materialization.
            for ident in env_idents:
                if ident.environment not in build.recipes and (
                    ident.environment not in build.declared_envs
                ):
                    problems.add(
                        "unresolved_environment_alias",
                        "blocking",
                        f"client {client_id!r} target {ident.old_name!r} maps "
                        f"to undeclared environment {ident.environment!r}",
                        target=base_name,
                        client=client_id,
                        environment=ident.environment,
                    )
            env_limits: dict[str, int] = {}
            target_max = 0
            for ident in env_idents:
                limit = int(client.job_limit(ident.old_name))
                env_name = ident.environment or ""
                if limit > config_module.MAX_POLICY_COUNT:
                    problems.add(
                        "limit_out_of_range",
                        "blocking",
                        f"client {client_id!r} target {ident.old_name!r} "
                        "job limit is out of range",
                        target=base_name,
                        client=client_id,
                    )
                env_limits[env_name] = min(
                    env_limits.get(env_name, limit), limit
                )
                target_max += limit
            if target_max > config_module.MAX_POLICY_COUNT:
                problems.add(
                    "limit_out_of_range",
                    "blocking",
                    f"client {client_id!r} target {base_name!r} combined "
                    "target max-jobs is out of range",
                    target=base_name,
                    client=client_id,
                )
                target_max = config_module.MAX_POLICY_COUNT
            queues: dict[str, dict[str, Any]] = {}
            old_discovery_union: set[str] = set()
            for ident in env_idents:
                env_name = ident.environment or ""
                old_discovery_union.update(
                    _old_effective_discovery(
                        cfg, ident.old_name, client_policy
                    )
                )
                # Unresolved physical selectors are never silently dropped.
                for physical in sorted(
                    client_policy.slurm_discovery.get(
                        ident.old_name, frozenset()
                    )
                ):
                    if physical == ALL_VISIBLE_DISCOVERY:
                        continue
                    if physical not in build.partition_to_alias:
                        problems.add(
                            "unresolved_partition_alias",
                            "blocking",
                            f"client {client_id!r} target {ident.old_name!r} "
                            f"references unresolved discoverable partition "
                            f"{physical!r}",
                            target=base_name,
                            client=client_id,
                            queue=physical,
                            hint=(
                                "config v2 migration: map the physical "
                                "partition to a reviewed queue alias or stub"
                            ),
                        )
                for physical in sorted(
                    client_policy.slurm_tests.get(ident.old_name, frozenset())
                ):
                    if physical == ALL_VISIBLE_DISCOVERY:
                        continue
                    if physical not in build.old_queue_tests:
                        problems.add(
                            "unresolved_partition_alias",
                            "blocking",
                            f"client {client_id!r} target {ident.old_name!r} "
                            f"references test partition {physical!r} with no "
                            "configured queue test policy",
                            target=base_name,
                            client=client_id,
                            queue=physical,
                            hint=(
                                "config v2 migration: configure reviewed "
                                "queue-local test policy or drop the stale grant"
                            ),
                        )
                    elif physical not in {
                        profile.partition
                        for alias, profile in cfg.targets[
                            base_name
                        ].slurm_policy.queues.items()
                        if isinstance(profile, QueueProfile)
                    }:
                        problems.add(
                            "unresolved_test_partition",
                            "blocking",
                            f"client {client_id!r} target {ident.old_name!r} "
                            f"references test partition {physical!r} that does "
                            "not map to a runnable queue alias",
                            target=base_name,
                            client=client_id,
                            queue=physical,
                        )
                for queue in ident.queues:
                    if queue in build.stubs:
                        problems.add(
                            "stub_environment_grant",
                            "blocking",
                            f"client {client_id!r} has legacy runnable access "
                            f"to queue {queue!r} which became a discovery-only stub",
                            target=base_name,
                            client=client_id,
                            queue=queue,
                        )
                        continue
                    if env_name not in build.queue_envs.get(queue, set()):
                        problems.add(
                            "unmaterialized_environment",
                            "blocking",
                            f"client {client_id!r} target {base_name!r} "
                            f"queue {queue!r} environment {env_name!r} was not "
                            "materialized on that queue",
                            target=base_name,
                            client=client_id,
                            queue=queue,
                            environment=env_name,
                        )
                        continue
                    entry = queues.setdefault(queue, {})
                    envs = set(entry.get("environments", ()))
                    envs.add(env_name)
                    entry["environments"] = sorted(envs)
                    qlimit = client_policy.queue_limits.get(
                        ident.old_name, {}
                    ).get(queue)
                    if qlimit is not None:
                        existing = entry.get("max-jobs")
                        entry["max-jobs"] = (
                            int(qlimit)
                            if existing is None
                            else min(int(existing), int(qlimit))
                        )
                    profile = cfg.targets[base_name].slurm_policy.queues.get(
                        queue
                    )
                    partition = (
                        profile.partition
                        if isinstance(profile, QueueProfile)
                        else None
                    )
                    if partition is not None and _old_effective_tests(
                        cfg, ident.old_name, client_policy, partition
                    ):
                        entry["test"] = True
                    if build.policy.shared_queue == queue:
                        entry["shared-use"] = True
            # Add discovery-only entries for old effective discovery scope.
            for partition in sorted(old_discovery_union):
                alias = build.partition_to_alias.get(partition)
                if alias is None:
                    problems.add(
                        "unresolved_partition_alias",
                        "blocking",
                        f"client {client_id!r} target {base_name!r} has "
                        f"discoverable partition {partition!r} with no reviewed "
                        "queue alias or stub",
                        target=base_name,
                        client=client_id,
                        queue=partition,
                        hint=(
                            "config v2 migration: choose a reviewed literal "
                            "queue alias for the physical partition"
                        ),
                    )
                    continue
                queues.setdefault(alias, {})
            # Associations flags follow old discovery field + scope.
            discovery_fields = (
                set(build.policy.discovery.fields)
                if build.policy.discovery is not None
                else set()
            )
            if "own-associations" in discovery_fields:
                for alias, entry in queues.items():
                    queue_table = build.new_queues.get(alias, {})
                    partition = queue_table.get("partition")
                    if partition in old_discovery_union:
                        entry["associations"] = True
            # Visibility must match exactly when v2 fields enable discovery.
            new_visible: set[str] = set()
            if build.inspect_fields:
                for alias in queues:
                    partition = build.new_queues.get(alias, {}).get("partition")
                    if isinstance(partition, str):
                        new_visible.add(partition)
            if old_discovery_union != new_visible:
                problems.add(
                    "visibility_mismatch",
                    "blocking",
                    f"client {client_id!r} target {base_name!r}: old "
                    f"discoverable partitions {sorted(old_discovery_union)!r} "
                    f"differ from v2 visible partitions {sorted(new_visible)!r}; "
                    "inspection visibility is never widened or narrowed silently",
                    target=base_name,
                    client=client_id,
                    hint=(
                        "config v2 migration: align client discovery grants and "
                        "queue access entries explicitly"
                    ),
                )
            # Submission visibility must match old allowed queues.
            for ident in env_idents:
                env_name = ident.environment or ""
                granted_queues = {
                    q
                    for q, entry in queues.items()
                    if env_name in set(entry.get("environments", ()))
                }
                if set(ident.queues) != granted_queues:
                    problems.add(
                        "submission_visibility_mismatch",
                        "blocking",
                        f"client {client_id!r} target {base_name!r} "
                        f"environment {env_name!r}: old allowed queues "
                        f"{sorted(ident.queues)!r} differ from v2 grants "
                        f"{sorted(granted_queues)!r}",
                        target=base_name,
                        client=client_id,
                        environment=env_name,
                    )
            shared_create = any(
                _old_shared_create_allowed(cfg, ident.old_name, client_id)
                for ident in env_idents
            )
            target_entry: dict[str, Any] = {
                "max-jobs": target_max,
                "queues": queues,
            }
            if shared_create:
                target_entry["shared-create"] = True
            if env_limits:
                target_entry["environment-limits"] = env_limits
            access[base_name] = target_entry

        new_client: dict[str, Any] = {
            "token_hash": client.token_sha256,
            "access": access,
        }
        if client.label is not None:
            new_client["label"] = client.label
        # Preserve the explicit administrator identity; wildcard target ACLs
        # never imply it, and migration must neither grant nor drop it silently.
        if client.admin is True:
            new_client["admin"] = True
        if "resource_limits" in raw_client:
            new_client["resource_limits"] = copy.deepcopy(
                raw_client["resource_limits"]
            )
        new_clients_raw[str(client_id)] = new_client

    # Historical job/charge state (optional offline input) may block.
    _historical_charge_issues(
        historical_charges if historical_charges is not None else state,
        builds,
        problems,
    )

    if write and out_value is None:
        problems.add(
            "output_directory_required",
            "blocking",
            "write=True requires output_dir/output_directory; nothing was written",
            hint=(
                "use computeMCP-gatewayctl config-migrate-environments --config "
                "PATH --output NEW_DIRECTORY"
            ),
        )

    if problems.blocking():
        return finish()

    # Assemble the canonical candidate raw table.
    new_targets_raw: dict[str, Any] = {}
    for name in raw.get("targets", {}):
        name_str = str(name)
        raw_target = raw.get("targets", {}).get(name, {})
        if not isinstance(raw_target, dict):
            raw_target = {}
        build = builds.get(name_str)
        if build is None:
            new_targets_raw[name_str] = copy.deepcopy(raw_target)
            continue
        target_copy = copy.deepcopy(raw_target)
        target_copy.pop("environments", None)
        if build.declared_envs:
            target_copy["environments"] = copy.deepcopy(build.recipes)
        target_copy["slurm"] = copy.deepcopy(build.new_slurm)
        target_copy["queues"] = copy.deepcopy(build.new_queues)
        new_targets_raw[name_str] = target_copy

    candidate_raw: dict[str, Any] = {CONFIG_VERSION_KEY: CONFIG_VERSION_V2}
    for root_key, value in raw.items():
        if root_key in (
            CONFIG_VERSION_KEY,
            "include",
            "targets",
            "clients",
            "auth",
        ):
            continue
        candidate_raw[root_key] = copy.deepcopy(value)
    candidate_raw["targets"] = new_targets_raw
    candidate_raw["clients"] = new_clients_raw

    provenance_lines = [
        "# Generated offline by compute_mcp.slurm_migrate (config v1 -> v2).",
        f"# Source config: {source_text}",
    ]
    if ordered:
        provenance_lines.append(
            "# Resolved include graph (in merge order): "
            + ", ".join(str(item) for item in ordered)
        )
    provenance_lines.append(
        "# Credentials are never copied as plaintext; clients carry token_hash only."
    )
    provenance_lines.append(
        "# Review the migration report (plan, argv, grants, cost, paths, trust) "
        "before activation."
    )
    candidate_text = "\n".join(provenance_lines) + "\n\n" + tomlkit.dumps(
        candidate_raw
    )
    try:
        candidate_cfg = parse_config(
            candidate_raw,
            config_path=source_text,
            include_paths=tuple(str(p) for p in ordered),
        )
    except (ConfigError, OSError, ValueError) as exc:
        problems.add(
            "candidate_validation_failed",
            "blocking",
            f"generated v2 candidate failed real loader validation: "
            f"{_sanitize(exc, secrets)}",
            path=source_text,
            hint=(
                "config v2 migration: resolve the reported conversion issue; "
                "the legacy config remains active"
            ),
        )
        return finish()
    new_snapshot = candidate_cfg.policy_snapshot or load_policy_snapshot(
        candidate_cfg
    )

    # Compare old and new effective selections and grants.
    comparisons: list[PlanComparison] = []
    for client_id in sorted(cfg.clients):
        for base_name in sorted(builds):
            idents = identities_by_client_target.get((client_id, base_name), [])
            if not idents:
                continue
            build = builds[base_name]
            old_grants = _old_grant_summary(
                cfg, client_id, base_name, build, idents
            )
            new_grants = _new_grant_summary(
                candidate_cfg, new_snapshot, client_id, base_name
            )
            emitted = 0
            for ident in idents:
                env_name = ident.environment or ""
                old_target = ident.old_name
                for queue in ident.queues:
                    try:
                        old_plan = resolve_effective_plan(
                            old_snapshot,
                            PlanInput(
                                principal=client_id,
                                target=old_target,
                                kind="private",
                                queue=queue,
                            ),
                            mode="preview",
                        )
                        new_plan = resolve_effective_plan(
                            new_snapshot,
                            PlanInput(
                                principal=client_id,
                                target=base_name,
                                kind="private",
                                queue=queue,
                                environment=env_name,
                            ),
                            mode="preview",
                        )
                    except (PolicyError, ConfigError) as exc:
                        problems.add(
                            "plan_comparison_failed",
                            "blocking",
                            f"cannot resolve effective plan for client "
                            f"{client_id!r} target {base_name!r} queue "
                            f"{queue!r} environment {env_name!r}: {exc}",
                            target=base_name,
                            client=client_id,
                            queue=queue,
                            environment=env_name,
                        )
                        continue
                    old_paths, new_paths, path_diffs, path_changes = (
                        _next_paths(
                            cfg,
                            candidate_cfg,
                            old_target,
                            base_name,
                            queue,
                            env_name,
                            client_id,
                            problems,
                        )
                    )
                    comparison = _make_comparison(
                        client=client_id,
                        old_target=old_target,
                        new_target=base_name,
                        queue=queue,
                        environment=env_name,
                        old_plan=old_plan,
                        new_plan=new_plan,
                        old_grants=old_grants,
                        new_grants=new_grants,
                        old_paths=old_paths,
                        new_paths=new_paths,
                        old_trust=_old_trust(cfg, old_target, old_plan),
                        new_trust=_new_trust(
                            candidate_cfg,
                            new_snapshot,
                            base_name,
                            queue,
                            env_name,
                            new_plan,
                        ),
                        path_changes=path_changes,
                    )
                    comparisons.append(comparison)
                    emitted += 1
                    if not comparison.equal:
                        problems.add(
                            "plan_mismatch",
                            "blocking",
                            f"effective comparison differs for client "
                            f"{client_id!r} target {base_name!r} queue "
                            f"{queue!r} environment {env_name!r}: "
                            + "; ".join(comparison.differences),
                            target=base_name,
                            client=client_id,
                            queue=queue,
                            environment=env_name,
                            hint=(
                                "config v2 migration: resolve the difference "
                                "and keep the v1 config active until approved"
                            ),
                        )
                    # Omitted queue/environment default selection semantics.
                    if queue == build.policy.default_queue:
                        try:
                            old_default = resolve_effective_plan(
                                old_snapshot,
                                PlanInput(
                                    principal=client_id,
                                    target=old_target,
                                    kind="private",
                                    queue=None,
                                ),
                                mode="preview",
                            )
                            new_default = resolve_effective_plan(
                                new_snapshot,
                                PlanInput(
                                    principal=client_id,
                                    target=base_name,
                                    kind="private",
                                    queue=None,
                                    environment=None,
                                ),
                                mode="preview",
                            )
                        except (PolicyError, ConfigError) as exc:
                            problems.add(
                                "plan_comparison_failed",
                                "blocking",
                                f"cannot resolve omitted-queue default plan "
                                f"for client {client_id!r} target "
                                f"{base_name!r}: {exc}",
                                target=base_name,
                                client=client_id,
                                environment=env_name,
                            )
                        else:
                            default_comparison = _make_comparison(
                                client=client_id,
                                old_target=old_target,
                                new_target=base_name,
                                queue=None,
                                environment=None,
                                old_plan=old_default,
                                new_plan=new_default,
                                old_grants=old_grants,
                                new_grants=new_grants,
                                old_paths=old_paths,
                                new_paths=new_paths,
                                old_trust=_old_trust(
                                    cfg, old_target, old_default
                                ),
                                new_trust=_new_trust(
                                    candidate_cfg,
                                    new_snapshot,
                                    base_name,
                                    queue,
                                    env_name,
                                    new_default,
                                ),
                                path_changes=path_changes,
                            )
                            comparisons.append(default_comparison)
                            if not default_comparison.equal:
                                problems.add(
                                    "plan_mismatch",
                                    "blocking",
                                    f"omitted-queue default comparison differs "
                                    f"for client {client_id!r} target "
                                    f"{base_name!r}: "
                                    + "; ".join(default_comparison.differences),
                                    target=base_name,
                                    client=client_id,
                                    environment=env_name,
                                )
                    # Shared plan comparison on the fixed shared queue.
                    if (
                        build.policy.shared_queue == queue
                        and queue in ident.queues
                    ):
                        try:
                            old_shared = resolve_effective_plan(
                                old_snapshot,
                                PlanInput(
                                    principal=client_id,
                                    target=old_target,
                                    kind="shared",
                                    queue=queue,
                                ),
                                mode="preview",
                            )
                            new_shared = resolve_effective_plan(
                                new_snapshot,
                                PlanInput(
                                    principal=client_id,
                                    target=base_name,
                                    kind="shared",
                                    queue=queue,
                                    environment=env_name,
                                ),
                                mode="preview",
                            )
                        except (PolicyError, ConfigError) as exc:
                            problems.add(
                                "shared_plan_comparison_failed",
                                "blocking",
                                f"cannot resolve shared plan for client "
                                f"{client_id!r} target {base_name!r} queue "
                                f"{queue!r} environment {env_name!r}: {exc}",
                                target=base_name,
                                client=client_id,
                                queue=queue,
                                environment=env_name,
                            )
                        else:
                            shared_comparison = _make_comparison(
                                client=client_id,
                                old_target=old_target,
                                new_target=base_name,
                                queue=queue,
                                environment=env_name,
                                old_plan=old_shared,
                                new_plan=new_shared,
                                old_grants=old_grants,
                                new_grants=new_grants,
                                old_paths=old_paths,
                                new_paths=new_paths,
                                old_trust=_old_trust(
                                    cfg, old_target, old_shared
                                ),
                                new_trust=_new_trust(
                                    candidate_cfg,
                                    new_snapshot,
                                    base_name,
                                    queue,
                                    env_name,
                                    new_shared,
                                ),
                                path_changes=path_changes,
                            )
                            comparisons.append(shared_comparison)
                            if not shared_comparison.equal:
                                problems.add(
                                    "plan_mismatch",
                                    "blocking",
                                    f"shared comparison differs for client "
                                    f"{client_id!r} target {base_name!r}: "
                                    + "; ".join(
                                        shared_comparison.differences
                                    ),
                                    target=base_name,
                                    client=client_id,
                                    queue=queue,
                                    environment=env_name,
                                )
            if emitted == 0:
                summary = _make_comparison(
                    client=client_id,
                    old_target=idents[0].old_name,
                    new_target=base_name,
                    queue=None,
                    environment=None,
                    old_plan=None,
                    new_plan=None,
                    old_grants=old_grants,
                    new_grants=new_grants,
                    old_paths={},
                    new_paths={},
                    old_trust={},
                    new_trust={},
                    path_changes=(),
                )
                comparisons.append(summary)
                if not summary.equal:
                    problems.add(
                        "grant_mismatch",
                        "blocking",
                        f"grant comparison differs for client {client_id!r} "
                        f"target {base_name!r}: "
                        + "; ".join(summary.differences),
                        target=base_name,
                        client=client_id,
                    )

    base_report["comparisons"] = tuple(comparisons)
    if problems.blocking():
        return finish()

    if write and out_value is not None:
        outcome = _write_candidate(
            out_value, candidate_text, problems
        )
        if problems.blocking():
            return finish()
        if outcome.wrote:
            assert outcome.candidate_path is not None
            try:
                load_config(outcome.candidate_path)
            except (ConfigError, OSError, ValueError) as exc:
                _discard_published_candidate(outcome)
                problems.add(
                    "candidate_validation_failed",
                    "blocking",
                    f"generated candidate failed load_config validation: "
                    f"{_sanitize(exc, secrets)}",
                    path=outcome.generated[0],
                )
                return finish()
        base_report["generated_files"] = outcome.generated
        base_report["writes_performed"] = outcome.wrote

    return finish()


def plan_environment_migration(
    config_path: str | Path,
    *,
    output_dir: str | Path | None = None,
    write: bool = False,
    output_directory: str | Path | None = None,
    historical_charges: object = None,
    state: object = None,
) -> MigrationReport:
    """Plan (and optionally write) an offline v1 -> v2 migration.

    The default is report-only: input files, includes and output directories
    are never touched when ``write`` is false.  ``output_directory`` is an
    accepted alias for ``output_dir``.  ``historical_charges``/``state`` is an
    optional offline iterable of charge records used only to detect unmapped
    or unpriced work; no live job store is read.
    """
    if output_dir is None:
        output_dir = output_directory
    elif output_directory is not None and Path(output_dir) != Path(output_directory):
        raise ValueError(
            "output_dir and output_directory refer to different directories"
        )
    return _run_migration(
        config_path,
        output_dir=output_dir,
        write=bool(write),
        historical_charges=historical_charges,
        state=state,
    )


def migrate_config(
    config_path: str | Path,
    *,
    output_dir: str | Path | None = None,
    write: bool = False,
    output_directory: str | Path | None = None,
    historical_charges: object = None,
    state: object = None,
) -> MigrationReport:
    """Generate a validated v2 candidate when ``write=True`` and an output
    directory is given; otherwise behave exactly like
    :func:`plan_environment_migration` (report-only)."""
    return plan_environment_migration(
        config_path,
        output_dir=output_dir,
        write=write,
        output_directory=output_directory,
        historical_charges=historical_charges,
        state=state,
    )
