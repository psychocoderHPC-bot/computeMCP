# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Frozen Slurm policy types and the pure effective-plan resolver.

This module is deliberately free of gateway, jobs, transport and scheduler
I/O.  Configuration loading validates raw TOML and builds a
:class:`PolicySnapshot`; request handling calls :func:`resolve_effective_plan`
and the renderer helpers here so every interface (HTTP, MCP, CLI, preview,
submit and test-only) shares exactly one authorization and allocation path.
"""

from __future__ import annotations

import hashlib
import importlib.resources
import json
import functools
import math
import re
from dataclasses import dataclass, field, replace
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal, Mapping, NewType

from . import allocation as allocation_module
from .allocation import ResolvedPlan
from .config import (
    ALLOCATION_MODES,
    ALL_VISIBLE_DISCOVERY,
    MAPPING_VOCABULARY,
    MAX_CHARGED_RESOURCE,
    MAX_POLICY_COUNT,
    MAX_POLICY_MEMORY_MIB,
    MAX_POLICY_MINUTES,
    NodeConfig,
    AllocationConfig,
    ConfigError,
    GatewayConfig,
    ROOT_MODES,
    SlurmConfig,
    SlurmStageConfig,
    TargetConfig,
    TransportConfig,
    ClientConfig,
    format_duration_minutes,
    parse_duration_minutes_exact,
    parse_memory_mib_exact,
    validate_literal_name,
    validate_target_name,
)

PolicyRevision = NewType("PolicyRevision", str)
PlanMode = Literal["preview", "submit", "shared_create", "test"]
RenderMode = Literal["submit", "test_only"]

#: Renderer contract version sent to the trusted helper.
RENDERER_REVISION = "computemcp-slurm-renderer-v1"
#: Helper protocol revision advertised by policy capabilities.
HELPER_PROTOCOL_VERSION = 1
#: Fixed protocol flag added to a submission argv (removed for test-only).
SUBMISSION_PROTOCOL_FLAGS: tuple[str, ...] = ("--parsable",)
TEST_ONLY_FLAG = "--test-only"
#: Option families that only make sense for a real submission and are removed
#: when rendering the test-only variant.
SUBMISSION_ONLY_PROTOCOL_OPTIONS = frozenset(
    {"parsable", "comment", "job-name", "output", "error"}
)
#: Scheduler directives a managed plan must never render.
PROHIBITED_RENDER_OPTIONS = frozenset(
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
    }
)
_ALLOWED_OVERRIDE_KEYS = (
    "nodes",
    "gpus-per-node",
    "cpus-per-node",
    "mem-per-node",
    "mode",
)
#: Canonical managed submission binding (CR2).  The helper requires
#: ``--comment=<correlation_token>`` and a trusted script bound to the protected
#: per-job settings path; the bonded rendering is the only wire-valid SUBMIT
#: argv for managed targets.
_CORRELATION_TOKEN_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_JOB_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_MANAGED_PATH_RE = re.compile(r"^/[A-Za-z0-9._/@+=-]*$")
_JOB_SCRIPT_MARKER = (
    'SETTINGS="${1:-${COMPUTEMCP_SRUN_SETTINGS_FILE:-}}"'
)
_SETTINGS_PATH_SUFFIX = ".settings"


def _readonly(mapping: Mapping[str, Any]) -> Mapping[str, Any]:
    return MappingProxyType(dict(mapping))


def _empty_map() -> Mapping[str, Any]:
    return MappingProxyType({})


@dataclass(frozen=True)
class NodeShape:
    cpus: int
    gpus: int
    memory_mib: int


@dataclass(frozen=True)
class ResourceVector:
    """Totals actually charged: per-node values multiplied by ``nodes``."""

    nodes: int
    gpus: int
    cpus: int
    memory_mib: int


@dataclass(frozen=True)
class Association:
    account: str | None
    use_site_account: bool
    qos: str | None
    use_site_qos: bool


@dataclass(frozen=True)
class QueueProfile:
    name: str
    partition: str
    association: Association
    node: NodeShape
    allocation: AllocationConfig
    stages: Mapping[str, SlurmStageConfig]
    max_nodes: int
    max_gpus_per_node: int
    max_cpus_per_node: int
    max_mem_mib_per_node: int
    max_time_minutes: int
    default_time_minutes: int


@dataclass(frozen=True)
class InspectionPolicy:
    operations: frozenset[str]
    timeout_seconds: int
    max_output_bytes: int
    cache_seconds: int


@dataclass(frozen=True)
class DiscoveryPolicy:
    partitions: frozenset[str] | None
    fields: frozenset[str]
    all_visible: bool


@dataclass(frozen=True)
class TestPolicy:
    partition: str
    accounts: tuple[str, ...] | None
    qos: tuple[str, ...] | None
    pairs: tuple[tuple[str, str], ...] | None
    max_nodes: int
    max_gpus_per_node: int
    max_cpus_per_node: int
    max_mem_mib_per_node: int
    max_time_minutes: int
    max_attempts_per_draft: int
    min_interval_seconds: int


@dataclass(frozen=True)
class TargetSlurmPolicy:
    cluster_id: str | None = None
    resource_pool: str | None = None
    default_queue: str | None = None
    shared_queue: str | None = None
    shared_create_default: bool = False
    inspect: InspectionPolicy | None = None
    queues: Mapping[str, QueueProfile] = field(default_factory=_empty_map)
    discovery: DiscoveryPolicy | None = None
    tests: Mapping[str, TestPolicy] = field(default_factory=_empty_map)


@dataclass(frozen=True)
class ClientSlurmPolicy:
    allowed_queues: Mapping[str, frozenset[str]] = field(default_factory=_empty_map)
    queue_limits: Mapping[str, Mapping[str, int]] = field(default_factory=_empty_map)
    slurm_discovery: Mapping[str, frozenset[str]] = field(default_factory=_empty_map)
    slurm_tests: Mapping[str, frozenset[str]] = field(default_factory=_empty_map)
    shared_create: Mapping[str, bool] = field(default_factory=_empty_map)
    resource_limits: Mapping[str, Mapping[str, int]] = field(default_factory=_empty_map)


@dataclass(frozen=True)
class PoolLimits:
    """Optional per-partition or per-client pool bounds (``None`` inherits)."""

    max_active_jobs: int | None = None
    max_total_nodes: int | None = None
    max_total_gpus: int | None = None
    max_total_cpus: int | None = None
    max_total_memory_mib: int | None = None


@dataclass(frozen=True)
class ResourcePoolPolicy:
    name: str
    max_active_jobs: int
    max_total_nodes: int
    max_total_gpus: int
    max_total_cpus: int
    max_total_memory_mib: int
    max_submissions_per_minute: int
    max_inspections_per_minute: int
    max_tests_per_minute: int
    partitions: Mapping[str, PoolLimits] = field(default_factory=_empty_map)


@dataclass(frozen=True)
class DraftDefaults:
    lifetime_minutes: int = 30
    max_live_per_principal_per_source: int = 8
    max_live_total_per_principal: int = 16
    max_revisions: int = 8
    attempt_budget: int = 5
    min_interval_seconds: int = 15
    test_only_concurrency_per_route: int = 1
    process_kill_grace_seconds: int = 2
    max_stale_display_seconds: int = 300
    response_max_bytes: int = 1048576
    inspect_concurrency_per_route: int = 4
    inspect_concurrency_per_principal: int = 2

    # Signoff.yaml key-name aliases used by the draft/inspection services.
    @property
    def draft_lifetime_minutes(self) -> int:
        return self.lifetime_minutes

    @property
    def drafts_max_live_per_principal_per_source(self) -> int:
        return self.max_live_per_principal_per_source

    @property
    def drafts_max_live_total_per_principal(self) -> int:
        return self.max_live_total_per_principal

    @property
    def draft_max_revisions(self) -> int:
        return self.max_revisions

    @property
    def test_attempt_budget(self) -> int:
        return self.attempt_budget

    @property
    def test_min_interval_seconds(self) -> int:
        return self.min_interval_seconds

    @property
    def draft_response_max_bytes(self) -> int:
        return self.response_max_bytes


@dataclass(frozen=True)
class PaginationPolicy:
    default: int = 100
    max: int = 500
    cursor_ttl_seconds: int = 600
    cursor_max_offset: int = 10000

    @property
    def pagination_default(self) -> int:
        return self.default

    @property
    def pagination_max(self) -> int:
        return self.max


class PolicyError(Exception):
    """Base error for a denied or invalid policy/plan decision.

    ``code`` is a stable machine-readable identifier, ``safe_message`` is safe
    to show to the requester (no hidden inventory, secrets or raw scheduler
    output) and ``retry_after`` is only set for rate-limit responses.
    """

    default_code = "operation_denied"

    def __init__(
        self,
        code: str,
        safe_message: str,
        retry_after: int | None = None,
    ) -> None:
        self.code = code
        self.safe_message = safe_message
        self.retry_after = retry_after
        super().__init__(safe_message)

    @property
    def message(self) -> str:
        return self.safe_message

    def to_dict(self) -> dict[str, object]:
        data: dict[str, object] = {
            "code": self.code,
            "message": self.safe_message,
        }
        if self.retry_after is not None:
            data["retry_after"] = self.retry_after
        return data


class PlanInvalid(PolicyError):
    def __init__(self, safe_message: str = "the requested plan is invalid", *, retry_after: int | None = None) -> None:
        super().__init__("plan_invalid", safe_message, retry_after)


class PolicyDenied(PolicyError):
    def __init__(
        self,
        safe_message: str = "operation denied",
        *,
        code: str = "operation_denied",
        retry_after: int | None = None,
    ) -> None:
        super().__init__(code, safe_message, retry_after)


class StalePolicy(PolicyError):
    def __init__(self, safe_message: str = "policy revision is stale", *, retry_after: int | None = None) -> None:
        super().__init__("stale_policy", safe_message, retry_after)


class UnsupportedFeature(PolicyError):
    def __init__(self, safe_message: str = "operation is not supported", *, retry_after: int | None = None) -> None:
        super().__init__("unsupported", safe_message, retry_after)


def _invalid_request(message: str) -> PolicyError:
    return PolicyError("invalid_request", message)


def _not_found() -> PolicyError:
    return PolicyError("not_found", "the requested object is not available")


def empty_client_slurm_policy() -> ClientSlurmPolicy:
    return ClientSlurmPolicy(
        allowed_queues=MappingProxyType({}),
        queue_limits=MappingProxyType({}),
        slurm_discovery=MappingProxyType({}),
        slurm_tests=MappingProxyType({}),
        shared_create=MappingProxyType({}),
        resource_limits=MappingProxyType({}),
    )


# ---------------------------------------------------------------------------
# Frozen snapshot, canonical revision and capabilities
# ---------------------------------------------------------------------------

def _freeze_target_policy(policy: TargetSlurmPolicy) -> TargetSlurmPolicy:
    queues = MappingProxyType(dict(policy.queues))
    tests = MappingProxyType(dict(policy.tests))
    inspect = policy.inspect
    if inspect is not None and not isinstance(inspect.operations, frozenset):
        inspect = replace(inspect, operations=frozenset(inspect.operations))
    discovery = policy.discovery
    if discovery is not None:
        discovery = replace(
            discovery,
            partitions=(
                frozenset(discovery.partitions)
                if discovery.partitions is not None
                else None
            ),
            fields=frozenset(discovery.fields),
        )
    return replace(
        policy, queues=queues, tests=tests, inspect=inspect, discovery=discovery
    )


def _freeze_client_policy(policy: ClientSlurmPolicy) -> ClientSlurmPolicy:
    def outer(raw: Mapping[str, Any]) -> Mapping[str, Any]:
        return MappingProxyType(
            {
                str(target): (
                    MappingProxyType(dict(value))
                    if isinstance(value, Mapping)
                    else frozenset(value)
                )
                for target, value in raw.items()
            }
        )

    return ClientSlurmPolicy(
        allowed_queues=MappingProxyType(
            {t: frozenset(v) for t, v in policy.allowed_queues.items()}
        ),
        queue_limits=MappingProxyType(
            {
                t: MappingProxyType(dict(v))
                for t, v in policy.queue_limits.items()
            }
        ),
        slurm_discovery=MappingProxyType(
            {t: frozenset(v) for t, v in policy.slurm_discovery.items()}
        ),
        slurm_tests=MappingProxyType(
            {t: frozenset(v) for t, v in policy.slurm_tests.items()}
        ),
        shared_create=MappingProxyType(dict(policy.shared_create)),
        resource_limits=MappingProxyType(
            {
                t: MappingProxyType(dict(v))
                for t, v in policy.resource_limits.items()
            }
        ),
    )


def _jsonable(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {str(k): _jsonable(v) for k, v in sorted(value.items(), key=lambda kv: str(kv[0]))}
    if isinstance(value, (set, frozenset)):
        return sorted((_jsonable(v) for v in value), key=lambda x: json.dumps(x, sort_keys=True))
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if isinstance(value, bool) or value is None or isinstance(value, (int, str)):
        return value
    if isinstance(value, float):
        if not math.isfinite(value):
            return None
        return value
    return str(value)


def _canonical_json(value: Any) -> bytes:
    return json.dumps(
        _jsonable(value),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")


def _digest(value: Any) -> str:
    return "sha256:" + hashlib.sha256(_canonical_json(value)).hexdigest()


def _canonical_stage(stage: SlurmStageConfig) -> dict[str, Any]:
    return {
        "account": stage.account,
        "mapping": dict(stage.mapping),
        "options": dict(stage.options),
    }


def _canonical_stages(stages: Mapping[str, SlurmStageConfig]) -> dict[str, Any]:
    return {name: _canonical_stage(stage) for name, stage in sorted(stages.items())}


def _canonical_target_base(target: TargetConfig) -> dict[str, Any]:
    node = target.node
    allocation = target.allocation
    slurm = target.slurm
    return {
        "name": target.name,
        "node": (
            {
                "cpus": node.cpus,
                "gpus": node.gpus,
                "memory": node.memory,
            }
            if node is not None
            else None
        ),
        "allocation": (
            {
                "default_gpus": allocation.default_gpus,
                "default_cpus": allocation.default_cpus,
                "single_node": allocation.single_node,
                "multi_node": allocation.multi_node,
                "max_nodes": allocation.max_nodes,
            }
            if allocation is not None
            else None
        ),
        "slurm": (
            {
                "sbatch": _canonical_stage(slurm.sbatch),
                "srun": _canonical_stage(slurm.srun),
            }
            if slurm is not None
            else None
        ),
        "root_mode": target.root_mode,
    }


def _canonical_target_policy(policy: TargetSlurmPolicy) -> dict[str, Any]:
    queues = {}
    for name in sorted(policy.queues):
        queue = policy.queues[name]
        queues[name] = {
            "name": queue.name,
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
            "stages": _canonical_stages(queue.stages),
            "max_nodes": queue.max_nodes,
            "max_gpus_per_node": queue.max_gpus_per_node,
            "max_cpus_per_node": queue.max_cpus_per_node,
            "max_mem_mib_per_node": queue.max_mem_mib_per_node,
            "max_time_minutes": queue.max_time_minutes,
            "default_time_minutes": queue.default_time_minutes,
        }
    tests = {}
    for partition in sorted(policy.tests):
        test = policy.tests[partition]
        tests[partition] = {
            "partition": test.partition,
            "accounts": list(test.accounts) if test.accounts is not None else None,
            "qos": list(test.qos) if test.qos is not None else None,
            "pairs": [list(pair) for pair in test.pairs] if test.pairs is not None else None,
            "max_nodes": test.max_nodes,
            "max_gpus_per_node": test.max_gpus_per_node,
            "max_cpus_per_node": test.max_cpus_per_node,
            "max_mem_mib_per_node": test.max_mem_mib_per_node,
            "max_time_minutes": test.max_time_minutes,
            "max_attempts_per_draft": test.max_attempts_per_draft,
            "min_interval_seconds": test.min_interval_seconds,
        }
    inspect = None
    if policy.inspect is not None:
        inspect = {
            "operations": sorted(policy.inspect.operations),
            "timeout_seconds": policy.inspect.timeout_seconds,
            "max_output_bytes": policy.inspect.max_output_bytes,
            "cache_seconds": policy.inspect.cache_seconds,
        }
    discovery = None
    if policy.discovery is not None:
        discovery = {
            "partitions": (
                sorted(policy.discovery.partitions)
                if policy.discovery.partitions is not None
                else None
            ),
            "fields": sorted(policy.discovery.fields),
            "all_visible": policy.discovery.all_visible,
        }
    return {
        "cluster_id": policy.cluster_id,
        "resource_pool": policy.resource_pool,
        "default_queue": policy.default_queue,
        "shared_queue": policy.shared_queue,
        "shared_create_default": policy.shared_create_default,
        "inspect": inspect,
        "queues": queues,
        "discovery": discovery,
        "tests": tests,
    }


def _canonical_client_policy(policy: ClientSlurmPolicy) -> dict[str, Any]:
    return {
        "allowed_queues": {
            t: sorted(v) for t, v in sorted(policy.allowed_queues.items())
        },
        "queue_limits": {
            t: dict(sorted(v.items()))
            for t, v in sorted(policy.queue_limits.items())
        },
        "slurm_discovery": {
            t: sorted(v) for t, v in sorted(policy.slurm_discovery.items())
        },
        "slurm_tests": {
            t: sorted(v) for t, v in sorted(policy.slurm_tests.items())
        },
        "shared_create": dict(sorted(policy.shared_create.items())),
        "resource_limits": {
            p: dict(sorted(v.items()))
            for p, v in sorted(policy.resource_limits.items())
        },
    }


def _canonical_pool(pool: ResourcePoolPolicy) -> dict[str, Any]:
    return {
        "name": pool.name,
        "max_active_jobs": pool.max_active_jobs,
        "max_total_nodes": pool.max_total_nodes,
        "max_total_gpus": pool.max_total_gpus,
        "max_total_cpus": pool.max_total_cpus,
        "max_total_memory_mib": pool.max_total_memory_mib,
        "max_submissions_per_minute": pool.max_submissions_per_minute,
        "max_inspections_per_minute": pool.max_inspections_per_minute,
        "max_tests_per_minute": pool.max_tests_per_minute,
        "partitions": {
            name: {
                "max_active_jobs": limits.max_active_jobs,
                "max_total_nodes": limits.max_total_nodes,
                "max_total_gpus": limits.max_total_gpus,
                "max_total_cpus": limits.max_total_cpus,
                "max_total_memory_mib": limits.max_total_memory_mib,
            }
            for name, limits in sorted(pool.partitions.items())
        },
    }


def _compute_policy_revision(
    config: GatewayConfig,
    targets: Mapping[str, TargetSlurmPolicy],
    clients: Mapping[str, ClientSlurmPolicy],
    pools: Mapping[str, ResourcePoolPolicy],
    draft_defaults: DraftDefaults,
    pagination: PaginationPolicy,
) -> PolicyRevision:
    canonical = {
        "targets": {
            name: {
                "base": _canonical_target_base(config.targets[name]),
                "policy": _canonical_target_policy(targets[name]),
            }
            for name in sorted(targets)
        },
        "clients": {
            client_id: {
                "targets": sorted(client.targets),
                "allow_all": client.allow_all,
                "job_limits": dict(sorted(client.job_limits.items())),
                "policy": _canonical_client_policy(clients[client_id]),
            }
            for client_id, client in sorted(config.clients.items())
            if client_id in clients
        },
        "pools": {name: _canonical_pool(pool) for name, pool in sorted(pools.items())},
        "draft_defaults": {
            "lifetime_minutes": draft_defaults.lifetime_minutes,
            "max_live_per_principal_per_source": draft_defaults.max_live_per_principal_per_source,
            "max_live_total_per_principal": draft_defaults.max_live_total_per_principal,
            "max_revisions": draft_defaults.max_revisions,
            "attempt_budget": draft_defaults.attempt_budget,
            "min_interval_seconds": draft_defaults.min_interval_seconds,
            "test_only_concurrency_per_route": draft_defaults.test_only_concurrency_per_route,
            "process_kill_grace_seconds": draft_defaults.process_kill_grace_seconds,
            "max_stale_display_seconds": draft_defaults.max_stale_display_seconds,
            "response_max_bytes": draft_defaults.response_max_bytes,
            "inspect_concurrency_per_route": draft_defaults.inspect_concurrency_per_route,
            "inspect_concurrency_per_principal": draft_defaults.inspect_concurrency_per_principal,
        },
        "pagination": {
            "default": pagination.default,
            "max": pagination.max,
            "cursor_ttl_seconds": pagination.cursor_ttl_seconds,
            "cursor_max_offset": pagination.cursor_max_offset,
        },
    }
    return PolicyRevision(_digest(canonical))


@dataclass(frozen=True)
class CapabilitySet:
    """Client-visible capability view; hidden queues and scopes never appear."""

    target: str
    policy_revision: PolicyRevision
    operations: frozenset[str]
    inspect_operations: frozenset[str]
    queue_profiles: Mapping[str, Mapping[str, object]]
    drafts: bool
    scheduler_test: bool
    shared_create: bool
    shared_queue: str | None = None
    helper_protocol: int = HELPER_PROTOCOL_VERSION

    def to_dict(self) -> dict[str, object]:
        return {
            "target": self.target,
            "policy_revision": self.policy_revision,
            "operations": sorted(self.operations),
            "inspect_operations": sorted(self.inspect_operations),
            "queue_profiles": _jsonable(self.queue_profiles),
            "drafts": self.drafts,
            "scheduler_test": self.scheduler_test,
            "shared_create": self.shared_create,
            "shared_queue": self.shared_queue,
            "helper_protocol": self.helper_protocol,
        }


@dataclass(frozen=True)
class PolicySnapshot:
    revision: PolicyRevision
    config: GatewayConfig
    targets: Mapping[str, TargetSlurmPolicy]
    clients: Mapping[str, ClientSlurmPolicy]
    pools: Mapping[str, ResourcePoolPolicy]
    draft_defaults: DraftDefaults
    pagination: PaginationPolicy

    def capabilities(self, principal: str, target: str) -> CapabilitySet:
        return _capabilities(self, principal, target)


def build_policy_snapshot(config: GatewayConfig) -> PolicySnapshot:
    """Build a frozen snapshot from a validated or manually built config."""
    targets: dict[str, TargetSlurmPolicy] = {}
    for name, target in config.targets.items():
        policy = target.slurm_policy
        if policy is None:
            policy = TargetSlurmPolicy()
        targets[name] = _freeze_target_policy(policy)
    clients: dict[str, ClientSlurmPolicy] = {}
    for client_id, client in config.clients.items():
        clients[client_id] = _freeze_client_policy(client.slurm_policy)
    pools_raw = getattr(config, "resource_pools", None) or {}
    pools: dict[str, ResourcePoolPolicy] = {}
    for name, pool in pools_raw.items():
        if not isinstance(pool, ResourcePoolPolicy):
            continue
        pools[name] = replace(
            pool, partitions=MappingProxyType(dict(pool.partitions))
        )
    draft_defaults = getattr(config, "draft_defaults", None) or DraftDefaults()
    pagination = getattr(config, "pagination", None) or PaginationPolicy()
    revision = _compute_policy_revision(
        config, targets, clients, pools, draft_defaults, pagination
    )
    return PolicySnapshot(
        revision=revision,
        config=config,
        targets=_readonly(targets),
        clients=_readonly(clients),
        pools=_readonly(pools),
        draft_defaults=draft_defaults,
        pagination=pagination,
    )


def load_policy_snapshot(config: GatewayConfig) -> PolicySnapshot:
    if config.policy_snapshot is not None:
        return config.policy_snapshot
    return build_policy_snapshot(config)


def reload_policy_atomic(
    path: str | Path,
    expected_revision: PolicyRevision | str | None = None,
) -> PolicySnapshot:
    """Load and validate ``path`` without mutating any active state.

    The loader builds a fresh validated snapshot.  An invalid file raises
    :class:`ConfigError` and the caller's active snapshot/config remains
    untouched.  ``expected_revision`` is an optional optimistic guard: when
    supplied, the loaded snapshot must carry exactly that revision or
    :class:`StalePolicy` is raised.
    """
    from .config import load_config

    config = load_config(path)
    snapshot = load_policy_snapshot(config)
    if expected_revision is not None and snapshot.revision != expected_revision:
        raise StalePolicy("configuration policy revision does not match the expected revision")
    return snapshot


# ---------------------------------------------------------------------------
# Plan input / effective plan / rendering types
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class PlanInput:
    principal: str
    target: str
    kind: Literal["private", "shared"] = "private"
    queue: str | None = None
    walltime: str | None = None
    overrides: Mapping[str, object] = field(default_factory=dict)
    root_mode: str | None = None
    home: str | None = None
    request_id: str | None = None


@dataclass(frozen=True)
class SubmitBinding:
    """Per-job identity bound into a canonical managed SUBMIT rendering."""

    managed_job_id: str
    correlation_token: str
    settings_path: str
    job_name: str | None = None


@dataclass(frozen=True)
class RenderedPlan:
    sbatch_argv: tuple[str, ...]
    srun_argv: tuple[str, ...]
    sbatch_script: bytes | None
    renderer_revision: str
    plan_digest: str
    mode: str | None = None
    # Additive CR2 per-job binding fields.  ``None`` for a plan template or a
    # test-only rendering; all three are set on a canonical managed submission.
    managed_job_id: str | None = None
    correlation_token: str | None = None
    settings_path: str | None = None
    job_name: str | None = None


@dataclass(frozen=True)
class EffectivePlan:
    principal: str
    target: str
    kind: str
    queue: str | None
    partition: str
    association: Association
    node_shape: NodeShape
    resources: ResourceVector
    allocation_mode: str
    stages: Mapping[str, SlurmStageConfig]
    walltime_minutes: int
    runtime: str | None
    bundle_revision: str | None
    policy_revision: PolicyRevision
    intent_digest: str
    plan_digest: str
    shared: bool
    rendered: RenderedPlan
    _target_config: TargetConfig | None = field(
        default=None, repr=False, compare=False
    )
    _resolved_plan: ResolvedPlan | None = field(
        default=None, repr=False, compare=False
    )
    _managed: bool = field(default=False, repr=False, compare=False)


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _bundle_digest(source: str) -> str:
    root = importlib.resources.files("compute_mcp.bundles").joinpath(
        "computemcp-slurm"
    )
    names = sorted(
        entry.name for entry in root.iterdir() if entry.is_file()
    )
    digest = hashlib.sha256()
    for name in names:
        data = (root / name).read_bytes()
        digest.update(name.encode("utf-8"))
        digest.update(b"\0")
        digest.update(str(len(data)).encode("ascii"))
        digest.update(b"\0")
        digest.update(data)
    return digest.hexdigest()


@functools.lru_cache(maxsize=8)
def _cached_bundle_digest(source: str) -> str:
    return _bundle_digest(source)


def _bundle_revision(target: TargetConfig) -> str | None:
    bundle = target.bundle
    if bundle is None:
        return None
    try:
        return "bundle:" + _cached_bundle_digest(bundle.source)
    except Exception:
        return "source:" + bundle.source


@functools.lru_cache(maxsize=1)
def _trusted_job_script() -> bytes | None:
    try:
        root = importlib.resources.files("compute_mcp.bundles").joinpath(
            "computemcp-slurm"
        )
        return (root / "computemcp-job.sh").read_bytes()
    except Exception:
        return None


def _validate_managed_path(value: object, *, what: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 1024:
        raise PlanInvalid(f"{what} must be an absolute safe path")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise PlanInvalid(f"{what} contains a control character")
    if not value.startswith("/") or not _MANAGED_PATH_RE.match(value):
        raise PlanInvalid(f"{what} must be an absolute safe path")
    if value.endswith("/") or "//" in value:
        raise PlanInvalid(f"{what} is not a canonical path")
    parts = value.split("/")[1:]
    if any(part in ("", ".", "..") for part in parts):
        raise PlanInvalid(f"{what} is not a canonical path")
    return value


def validate_managed_settings_path(
    value: object, *, what: str = "settings_path"
) -> str:
    """Validate the canonical, shell-safe absolute per-job settings path."""
    path = _validate_managed_path(value, what=what)
    if not path.endswith(_SETTINGS_PATH_SUFFIX):
        raise PlanInvalid(f"{what} must end with {_SETTINGS_PATH_SUFFIX!r}")
    return path


def managed_settings_path(settings: Mapping[str, object]) -> str:
    """Derive the canonical ``<state>/srun-<system>.settings`` path."""
    if not isinstance(settings, Mapping):
        raise PlanInvalid("managed settings must be a mapping")
    state_dir = _validate_managed_path(
        settings.get("COMPUTEMCP_STATE_DIR"), what="COMPUTEMCP_STATE_DIR"
    )
    system = settings.get("COMPUTEMCP_SYSTEM")
    job_id = settings.get("COMPUTEMCP_JOB_ID")
    ident = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
    for value, what in ((system, "COMPUTEMCP_SYSTEM"), (job_id, "COMPUTEMCP_JOB_ID")):
        if (
            not isinstance(value, str)
            or not ident.match(value)
            or value in (".", "..")
        ):
            raise PlanInvalid(f"{what} is invalid")
    if settings.get("COMPUTEMCP_STORAGE_ROOT") is not None:
        storage_root = _validate_managed_path(
            settings.get("COMPUTEMCP_STORAGE_ROOT"),
            what="COMPUTEMCP_STORAGE_ROOT",
        )
        expected_state = f"{storage_root}/{system}/state/jobs/{job_id}"
        if state_dir != expected_state:
            raise PlanInvalid(
                "managed state directory does not match the frozen job path"
            )
    return validate_managed_settings_path(
        f"{state_dir}/srun-{system}.settings", what="settings_path"
    )


def _validated_binding(binding: SubmitBinding) -> tuple[str, SubmitBinding]:
    if not isinstance(binding, SubmitBinding):
        raise _invalid_request("binding must be a SubmitBinding")
    job_id = binding.managed_job_id
    if (
        not isinstance(job_id, str)
        or not re.match(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$", job_id)
        or job_id in (".", "..")
    ):
        raise PlanInvalid("managed job id is invalid")
    if (
        not isinstance(binding.correlation_token, str)
        or not _CORRELATION_TOKEN_RE.match(binding.correlation_token)
    ):
        raise PlanInvalid("correlation token is invalid")
    settings_path = validate_managed_settings_path(binding.settings_path)
    canonical_job_name = f"computemcp-{job_id}"
    job_name = (
        binding.job_name
        if binding.job_name is not None
        else canonical_job_name
    )
    if (
        not isinstance(job_name, str)
        or not _JOB_NAME_RE.match(job_name)
        or job_name != canonical_job_name
    ):
        raise PlanInvalid("job name is not the canonical managed job name")
    normalized = SubmitBinding(
        managed_job_id=job_id,
        correlation_token=binding.correlation_token,
        settings_path=settings_path,
        job_name=job_name,
    )
    return job_name, normalized


def bind_job_script(
    trusted_script: bytes, settings_path: str
) -> bytes:
    """Bind the trusted job script to the protected per-job settings path.

    The export is placed immediately before the canonical ``SETTINGS=`` line so
    it survives ``--export=NONE`` and any custom Slurm export policy.
    """
    validate_managed_settings_path(settings_path)
    if not isinstance(trusted_script, (bytes, bytearray)):
        raise PlanInvalid("trusted job script is unavailable")
    try:
        text = bytes(trusted_script).decode("utf-8")
    except UnicodeDecodeError as exc:
        raise PlanInvalid("trusted job script is not UTF-8") from exc
    lines = text.splitlines(keepends=True)
    markers = [
        index
        for index, line in enumerate(lines)
        if line.rstrip("\r\n") == _JOB_SCRIPT_MARKER
    ]
    if len(markers) != 1:
        raise PlanInvalid(
            "trusted job script has an unexpected settings-file marker"
        )
    lines.insert(
        markers[0],
        f"export COMPUTEMCP_SRUN_SETTINGS_FILE='{settings_path}'\n",
    )
    return "".join(lines).encode("utf-8")


def _target_policy_for(
    snapshot: PolicySnapshot, target: str
) -> TargetSlurmPolicy:
    policy = snapshot.targets.get(target)
    if policy is None:
        return TargetSlurmPolicy()
    return policy


def _empty_client_policy() -> ClientSlurmPolicy:
    return empty_client_slurm_policy()


def _client_policy_for(
    snapshot: PolicySnapshot, principal: str
) -> ClientSlurmPolicy:
    policy = snapshot.clients.get(principal)
    if policy is None:
        return _empty_client_policy()
    return policy


def _authorize_target(
    snapshot: PolicySnapshot, principal: str, target: str
) -> tuple[ClientConfig, TargetConfig]:
    target_config = snapshot.config.targets.get(target)
    if target_config is None:
        raise _not_found()
    client_config = snapshot.config.clients.get(principal)
    if client_config is None or not client_config.may_access(target):
        raise PolicyDenied("target access denied")
    return client_config, target_config


def _policy_enabled(target: TargetConfig, policy: TargetSlurmPolicy) -> bool:
    if target.slurm_policy is not None:
        return True
    return bool(
        policy.cluster_id is not None
        or policy.resource_pool is not None
        or policy.default_queue is not None
        or policy.shared_queue is not None
        or policy.shared_create_default
        or policy.inspect is not None
        or policy.discovery is not None
        or policy.queues
        or policy.tests
    )


def _validate_request_schema(request: PlanInput) -> dict[str, object]:
    if not isinstance(request, PlanInput):
        raise _invalid_request("request must be a PlanInput object")
    if not isinstance(request.principal, str) or not request.principal.strip():
        raise _invalid_request("principal must be a non-empty string")
    if not isinstance(request.target, str):
        raise _invalid_request("target must be a string")
    try:
        validate_target_name(request.target)
    except ConfigError as exc:
        raise _invalid_request("invalid target name") from exc
    if request.kind not in ("private", "shared"):
        raise _invalid_request("kind must be 'private' or 'shared'")
    if request.queue is not None:
        if not isinstance(request.queue, str):
            raise _invalid_request("queue must be a string or omitted")
        try:
            validate_target_name(request.queue)
        except ConfigError as exc:
            raise _invalid_request("invalid queue alias") from exc
    walltime_minutes: int | None = None
    if request.walltime is not None:
        if not isinstance(request.walltime, str):
            raise _invalid_request("walltime must be a duration string or omitted")
        try:
            walltime_minutes = parse_duration_minutes_exact(
                request.walltime, where="walltime"
            )
        except ConfigError as exc:
            raise _invalid_request("invalid walltime") from exc
    if not isinstance(request.overrides, Mapping):
        raise _invalid_request("overrides must be an object")
    normalized_overrides: dict[str, object] = {}
    for key, value in sorted(request.overrides.items(), key=lambda kv: str(kv[0])):
        if not isinstance(key, str):
            raise _invalid_request("override keys must be strings")
        if key not in _ALLOWED_OVERRIDE_KEYS:
            raise _invalid_request(f"unsupported override field {key!r}")
        if key in ("nodes", "gpus-per-node", "cpus-per-node"):
            if isinstance(value, bool) or not isinstance(value, int):
                raise _invalid_request(f"override {key!r} must be an integer")
            if value <= 0:
                raise PlanInvalid(f"override {key!r} must be positive")
            if value > MAX_POLICY_COUNT:
                raise PlanInvalid(f"override {key!r} is out of range")
            normalized_overrides[key] = value
        elif key == "mem-per-node":
            if isinstance(value, bool) or not isinstance(value, (int, str)):
                raise _invalid_request("override 'mem-per-node' must be a memory quantity")
            try:
                parsed = parse_memory_mib_exact(
                    value, where="override mem-per-node"
                )
            except ConfigError as exc:
                raise PlanInvalid("override 'mem-per-node' is not a valid whole-MiB quantity") from exc
            if parsed > MAX_POLICY_MEMORY_MIB:
                raise PlanInvalid("override 'mem-per-node' is out of range")
            normalized_overrides[key] = parsed
        else:  # mode
            if not isinstance(value, str) or value not in ALLOCATION_MODES:
                raise _invalid_request("override 'mode' is not a valid allocation mode")
            normalized_overrides[key] = value
    if request.root_mode is not None:
        if not isinstance(request.root_mode, str) or request.root_mode not in ROOT_MODES:
            raise _invalid_request("invalid root_mode")
    if request.home is not None:
        if (
            not isinstance(request.home, str)
            or not request.home.strip()
            or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in request.home)
        ):
            raise _invalid_request("invalid home path")
    if request.request_id is not None:
        if (
            not isinstance(request.request_id, str)
            or not request.request_id.strip()
            or len(request.request_id) > 512
            or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in request.request_id)
        ):
            raise _invalid_request("invalid request_id")
    return {
        "walltime_minutes": walltime_minutes,
        "overrides": normalized_overrides,
    }


def _intent_digest_for(
    request: PlanInput,
    normalized: Mapping[str, object],
) -> str:
    payload = {
        "principal": request.principal,
        "target": request.target,
        "kind": request.kind,
        "queue": (
            {"omitted": True}
            if request.queue is None
            else {"named": request.queue}
        ),
        "walltime_minutes": normalized["walltime_minutes"],
        "overrides": normalized["overrides"],
        "root_mode": request.root_mode,
        "home": request.home,
    }
    return _digest(payload)


def _plan_digest_for(
    *,
    intent_digest: str,
    policy_revision: PolicyRevision,
    target: str,
    kind: str,
    queue: str | None,
    partition: str,
    association: Association,
    node_shape: NodeShape,
    resources: ResourceVector,
    allocation_mode: str,
    stages: Mapping[str, SlurmStageConfig],
    walltime_minutes: int,
    runtime: str | None,
    bundle_revision: str | None,
    shared: bool,
) -> str:
    payload = {
        "intent_digest": intent_digest,
        "policy_revision": policy_revision,
        "target": target,
        "kind": kind,
        "queue": queue,
        "partition": partition,
        "association": {
            "account": association.account,
            "use_site_account": association.use_site_account,
            "qos": association.qos,
            "use_site_qos": association.use_site_qos,
        },
        "node_shape": {
            "cpus": node_shape.cpus,
            "gpus": node_shape.gpus,
            "memory_mib": node_shape.memory_mib,
        },
        "resources": {
            "nodes": resources.nodes,
            "gpus": resources.gpus,
            "cpus": resources.cpus,
            "memory_mib": resources.memory_mib,
        },
        "allocation_mode": allocation_mode,
        "stages": _canonical_stages(stages),
        "walltime_minutes": walltime_minutes,
        "runtime": runtime,
        "bundle_revision": bundle_revision,
        "renderer_revision": RENDERER_REVISION,
        "shared": shared,
    }
    return _digest(payload)


def _derived_target(
    target: TargetConfig,
    node_shape: NodeShape,
    allocation: AllocationConfig,
    stages: Mapping[str, SlurmStageConfig],
) -> TargetConfig:
    node = NodeConfig(
        cpus=node_shape.cpus if node_shape.cpus > 0 else None,
        gpus=node_shape.gpus if node_shape.gpus > 0 else None,
        memory=(
            f"{node_shape.memory_mib}M" if node_shape.memory_mib > 0 else None
        ),
    )
    slurm = SlurmConfig(
        sbatch=stages.get("sbatch", SlurmStageConfig()),
        srun=stages.get("srun", SlurmStageConfig()),
    )
    try:
        return replace(target, node=node, allocation=allocation, slurm=slurm)
    except ConfigError as exc:
        raise PlanInvalid("the requested target shape is not valid") from exc


def _validate_association(
    association: Association,
) -> tuple[str | None, str | None]:
    """Validate an association and return its concrete (account, qos).

    An explicit site-default dimension is ``None`` with its boolean flag set
    to ``True``; a named dimension is a non-empty string with the flag
    ``False``.  Site-default values are never fabricated here.  Inconsistent
    pairs (named plus site default, missing named value without the site flag,
    or non-boolean flags) fail closed.
    """
    if not isinstance(association, Association):
        raise PlanInvalid("queue association is inconsistent")
    if (
        type(association.use_site_account) is not bool
        or type(association.use_site_qos) is not bool
    ):
        raise PlanInvalid("queue association is inconsistent")
    if association.use_site_account:
        if association.account is not None:
            raise PlanInvalid("queue association is inconsistent")
        account = None
    else:
        account = association.account
        if not isinstance(account, str) or not account:
            raise PlanInvalid("queue association is inconsistent")
    if association.use_site_qos:
        if association.qos is not None:
            raise PlanInvalid("queue association is inconsistent")
        qos = None
    else:
        qos = association.qos
        if not isinstance(qos, str) or not qos:
            raise PlanInvalid("queue association is inconsistent")
    return account, qos


def _profile_effective_stages(
    profile: QueueProfile, walltime_minutes: int
) -> Mapping[str, SlurmStageConfig]:
    association = profile.association
    account, qos = _validate_association(association)
    sbatch_template = profile.stages.get("sbatch", SlurmStageConfig())
    srun_template = profile.stages.get("srun", SlurmStageConfig())
    sbatch_options: dict[str, object] = {"partition": profile.partition}
    if qos is not None:
        sbatch_options["qos"] = qos
    sbatch_options["time"] = format_duration_minutes(walltime_minutes)
    for key, value in sbatch_template.options.items():
        if key in ("partition", "qos", "time", "account"):
            continue
        sbatch_options[key] = value
    srun_options = {
        key: value
        for key, value in srun_template.options.items()
        if key not in ("partition", "qos", "time", "account")
    }
    sbatch_stage = SlurmStageConfig(
        options=sbatch_options,
        mapping=dict(sbatch_template.mapping),
        account=account,
    )
    srun_stage = SlurmStageConfig(
        options=srun_options,
        mapping=dict(srun_template.mapping),
        account=None,
    )
    return MappingProxyType({"sbatch": sbatch_stage, "srun": srun_stage})


def _effective_max_nodes(profile: QueueProfile) -> int:
    if profile.allocation.max_nodes is None:
        return profile.max_nodes
    return min(profile.max_nodes, profile.allocation.max_nodes)


def _validate_profile_bounds(profile: QueueProfile) -> None:
    node = profile.node
    if (
        not isinstance(node, NodeShape)
        or isinstance(node.cpus, bool)
        or isinstance(node.gpus, bool)
        or isinstance(node.memory_mib, bool)
        or not isinstance(node.cpus, int)
        or not isinstance(node.gpus, int)
        or not isinstance(node.memory_mib, int)
        or node.cpus < 1
        or node.gpus < 0
        or node.memory_mib < 1
    ):
        raise PlanInvalid("queue node shape is not valid")
    bounds = (
        profile.max_nodes,
        profile.max_gpus_per_node,
        profile.max_cpus_per_node,
        profile.max_mem_mib_per_node,
        profile.max_time_minutes,
        profile.default_time_minutes,
    )
    for value in bounds:
        if isinstance(value, bool) or not isinstance(value, int):
            raise PlanInvalid("queue policy bounds are not valid")
    if (
        profile.max_nodes < 1
        or profile.max_gpus_per_node < 0
        or profile.max_cpus_per_node < 1
        or profile.max_mem_mib_per_node < 1
        or profile.max_time_minutes < 1
        or profile.default_time_minutes < 1
    ):
        raise PlanInvalid("queue policy bounds are not valid")
    if profile.default_time_minutes > profile.max_time_minutes:
        raise PlanInvalid("queue policy bounds are not valid")
    if (
        profile.max_nodes > MAX_POLICY_COUNT
        or profile.max_gpus_per_node > MAX_POLICY_COUNT
        or profile.max_cpus_per_node > MAX_POLICY_COUNT
        or profile.max_time_minutes > MAX_POLICY_MINUTES
        or profile.default_time_minutes > MAX_POLICY_MINUTES
        or profile.max_mem_mib_per_node > MAX_POLICY_MEMORY_MIB
    ):
        raise PlanInvalid("queue policy bounds are out of range")
    if (
        profile.max_cpus_per_node > node.cpus
        or profile.max_gpus_per_node > node.gpus
        or profile.max_mem_mib_per_node > node.memory_mib
    ):
        raise PlanInvalid("queue policy bounds exceed the node shape")


def _compute_profile_values(
    target: TargetConfig,
    profile: QueueProfile,
    normalized_overrides: Mapping[str, object],
    walltime_minutes: int,
) -> dict[str, object]:
    _validate_profile_bounds(profile)
    _validate_association(profile.association)
    stages = _profile_effective_stages(profile, walltime_minutes)
    allocation = replace(
        profile.allocation, max_nodes=_effective_max_nodes(profile)
    )
    derived = _derived_target(
        target, profile.node, allocation, stages
    )
    try:
        # Managed queue plans own the calculated resource request; a manual
        # stage resource option or impossible mapping/task layout must fail
        # closed before any rendering or remote effect.
        allocation_module.validate_managed_stages(derived)
        allocation_module.validate_conflicts(derived)
        resolved = allocation_module.compute_plan(
            derived, dict(normalized_overrides)
        )
        allocation_module.render_args(derived, resolved)
    except ConfigError as exc:
        raise PlanInvalid(str(exc)) from exc
    except AssertionError as exc:
        raise PlanInvalid("the effective plan does not render to valid flags") from exc
    nodes = resolved.nodes
    if nodes <= 0 or nodes > MAX_POLICY_COUNT:
        raise PlanInvalid("requested node count is out of range")
    gpus_per = resolved.gpus_per_node if resolved.gpus_per_node is not None else 0
    cpus_per = resolved.cpus_per_node
    mem_per = resolved.memory_per_node_mib
    if cpus_per is None or cpus_per < 1 or mem_per is None or mem_per < 1:
        raise PlanInvalid("resource cost cannot be bounded")
    if gpus_per < 0:
        raise PlanInvalid("resource cost cannot be bounded")
    # The resolved per-node request may never exceed the queue's declared
    # node shape (fail closed if a stage/mapping could relax it).
    if (
        gpus_per > profile.node.gpus
        or cpus_per > profile.node.cpus
        or mem_per > profile.node.memory_mib
    ):
        raise PlanInvalid("requested resources exceed the node shape")
    if (
        nodes > profile.max_nodes
        or gpus_per > profile.max_gpus_per_node
        or cpus_per > profile.max_cpus_per_node
        or mem_per > profile.max_mem_mib_per_node
    ):
        raise PlanInvalid("requested resources exceed the permitted queue bounds")
    if (
        walltime_minutes <= 0
        or walltime_minutes > profile.max_time_minutes
        or walltime_minutes > MAX_POLICY_MINUTES
    ):
        raise PlanInvalid("requested duration exceeds the permitted queue bounds")
    if resolved.mode in ("full", "exclusive"):
        # Full/exclusive billing charges the complete node shape; a partial
        # override contradicts the mode and must be rejected, never charged
        # as the smaller request.
        if (
            cpus_per != profile.node.cpus
            or gpus_per != profile.node.gpus
            or mem_per != profile.node.memory_mib
        ):
            raise PlanInvalid(
                "partial overrides are not permitted for full or exclusive allocation"
            )
    if nodes > MAX_POLICY_COUNT or cpus_per > MAX_POLICY_COUNT or gpus_per > MAX_POLICY_COUNT:
        raise PlanInvalid("requested resources are out of range")
    if mem_per > MAX_POLICY_MEMORY_MIB:
        raise PlanInvalid("requested memory is out of range")
    total_gpus = nodes * gpus_per
    total_cpus = nodes * cpus_per
    total_memory = nodes * mem_per
    if (
        total_gpus > MAX_CHARGED_RESOURCE
        or total_cpus > MAX_CHARGED_RESOURCE
        or total_memory > MAX_CHARGED_RESOURCE
        or nodes > MAX_CHARGED_RESOURCE
    ):
        raise PlanInvalid("charged resource cost is out of range")
    return {
        "resolved": resolved,
        "derived": derived,
        "stages": stages,
        "resources": ResourceVector(
            nodes=nodes,
            gpus=total_gpus,
            cpus=total_cpus,
            memory_mib=total_memory,
        ),
        "allocation_mode": resolved.mode,
        "association": profile.association,
        "partition": profile.partition,
        "node_shape": profile.node,
    }


def validate_target_policy(target: TargetConfig) -> None:
    """Config-load validation of a policy-enabled target.

    Reuses ``allocation.validate_conflicts`` and ``compute_plan`` so every
    configured queue default and reachable multi-node mode is known to produce
    a bounded plan before the gateway starts or reloads.
    """
    policy = target.slurm_policy
    if policy is None:
        return
    if target.slurm is not None:
        try:
            allocation_module.validate_conflicts(target)
        except ConfigError:
            raise
    for name, profile in policy.queues.items():
        if profile.name != name:
            raise ConfigError(
                f"target {target.name!r}: queue mapping key {name!r} does not "
                f"match profile name {profile.name!r}"
            )
        try:
            _compute_profile_values(
                target, profile, {}, profile.default_time_minutes
            )
            if _effective_max_nodes(profile) >= 2:
                _compute_profile_values(
                    target, profile, {"nodes": 2}, profile.default_time_minutes
                )
        except PolicyError as exc:
            raise ConfigError(
                f"target {target.name!r}: queue {name!r} is not a valid plan: "
                f"{exc.safe_message}"
            ) from exc


def _visible_queue_names(
    policy: TargetSlurmPolicy, client_policy: ClientSlurmPolicy, target: str
) -> tuple[str, ...]:
    granted = client_policy.allowed_queues.get(target, frozenset())
    return tuple(
        name for name in policy.queues if name in granted
    )


def _discovery_visibility(
    policy: TargetSlurmPolicy,
    client_policy: ClientSlurmPolicy,
    target: str,
) -> tuple[bool, frozenset[str] | None] | None:
    """Return ``(all_visible, explicit_partitions)`` or None."""
    discovery = policy.discovery
    if discovery is None:
        return None
    grant = client_policy.slurm_discovery.get(target, frozenset())
    if not grant:
        return None
    client_all = ALL_VISIBLE_DISCOVERY in grant
    target_all = discovery.all_visible
    if client_all and target_all:
        return True, None
    if client_all:
        parts = frozenset(discovery.partitions or ())
        return (False, parts) if parts else None
    if target_all:
        return False, frozenset(grant)
    parts = frozenset(grant) & frozenset(discovery.partitions or ())
    return (False, parts) if parts else None


def _shared_create_allowed(
    target_config: TargetConfig,
    policy: TargetSlurmPolicy,
    client_config: ClientConfig,
    client_policy: ClientSlurmPolicy,
    target: str,
    *,
    profiled: bool,
) -> bool:
    if profiled:
        if policy.shared_queue is None:
            return False
        if policy.shared_queue not in client_policy.allowed_queues.get(
            target, frozenset()
        ):
            return False
        if client_policy.shared_create.get(target) is not True:
            return False
        if client_config.job_limit(target) <= 0:
            return False
        return True
    if _policy_enabled(target_config, policy):
        return (
            client_policy.shared_create.get(
                target, policy.shared_create_default
            )
            is True
        )
    return False


def _capabilities(
    snapshot: PolicySnapshot, principal: str, target: str
) -> CapabilitySet:
    target_config = snapshot.config.targets.get(target)
    if target_config is None:
        raise _not_found()
    client_config = snapshot.config.clients.get(principal)
    if client_config is None or not client_config.may_access(target):
        raise PolicyDenied("target access denied")
    policy = _target_policy_for(snapshot, target)
    client_policy = _client_policy_for(snapshot, principal)
    profiled = bool(policy.queues)
    visible_queues = _visible_queue_names(policy, client_policy, target)
    queue_profiles: dict[str, Mapping[str, object]] = {}
    for name in visible_queues:
        queue = policy.queues[name]
        queue_profiles[name] = MappingProxyType(
            {
                "partition": queue.partition,
                "account": queue.association.account,
                "use_site_account": queue.association.use_site_account,
                "qos": queue.association.qos,
                "use_site_qos": queue.association.use_site_qos,
                "max_nodes": queue.max_nodes,
                "max_gpus_per_node": queue.max_gpus_per_node,
                "max_cpus_per_node": queue.max_cpus_per_node,
                "max_mem_per_node_mib": queue.max_mem_mib_per_node,
                "max_time_minutes": queue.max_time_minutes,
                "default_time_minutes": queue.default_time_minutes,
            }
        )
    inspect_operations = (
        frozenset(policy.inspect.operations)
        if policy.inspect is not None
        else frozenset()
    )
    discovery_visible = _discovery_visibility(policy, client_policy, target)
    drafts = discovery_visible is not None
    discovery_fields = (
        policy.discovery.fields if policy.discovery is not None else frozenset()
    )
    own_associations = bool(
        discovery_visible is not None
        and "own-associations" in discovery_fields
    )
    tests_granted = client_policy.slurm_tests.get(target, frozenset())
    scheduler_test = any(
        partition in tests_granted for partition in policy.tests
    )
    shared_create_allowed = _shared_create_allowed(
        target_config,
        policy,
        client_config,
        client_policy,
        target,
        profiled=profiled,
    )
    shared_use = False
    shared_queue_visible: str | None = None
    if profiled and policy.shared_queue is not None:
        if policy.shared_queue in visible_queues:
            shared_use = True
            shared_queue_visible = policy.shared_queue
    elif _policy_enabled(target_config, policy):
        shared_use = shared_create_allowed
    operations: set[str] = set()
    operations.update({"preview", "submit"})
    if inspect_operations:
        operations.add("inspect")
    if discovery_visible is not None:
        operations.add("discover_partitions")
    if own_associations:
        operations.add("own_associations")
    if scheduler_test:
        operations.add("test")
    if shared_use:
        operations.add("shared_use")
    if shared_create_allowed:
        operations.add("shared_create")
    return CapabilitySet(
        target=target,
        policy_revision=snapshot.revision,
        operations=frozenset(operations),
        inspect_operations=inspect_operations,
        queue_profiles=MappingProxyType(queue_profiles),
        drafts=drafts,
        scheduler_test=scheduler_test,
        shared_create=shared_create_allowed,
        shared_queue=shared_queue_visible,
        helper_protocol=HELPER_PROTOCOL_VERSION,
    )


def _check_test_policy(
    target_policy: TargetSlurmPolicy,
    client_policy: ClientSlurmPolicy,
    target: str,
    *,
    partition: str,
    association: Association,
    node_shape: NodeShape,
    resources: ResourceVector,
    walltime_minutes: int,
    site_default_authorized: bool,
) -> None:
    test_policy = target_policy.tests.get(partition)
    if test_policy is None:
        raise PolicyDenied("scheduler testing is not enabled")
    grant = client_policy.slurm_tests.get(target, frozenset())
    if partition not in grant:
        raise PolicyDenied("scheduler testing is not permitted")
    account, qos = _validate_association(association)
    if (
        association.use_site_account or association.use_site_qos
    ) and not site_default_authorized:
        # Only an explicit queue-profile site-default selection authorizes the
        # scheduler default for tests; inferred legacy omissions stay denied.
        raise PolicyDenied("scheduler testing is not permitted for this association")
    if test_policy.pairs is not None:
        allowed_pairs = set(test_policy.pairs)
        if not allowed_pairs:
            raise PolicyDenied("scheduler testing is not permitted for this association")
        if association.use_site_account and association.use_site_qos:
            # Both dimensions are explicitly authorized site defaults by the
            # queue profile; the test policy still bounds the request below.
            pass
        elif association.use_site_account:
            # Only the concrete QoS is comparable to approved pairs; the
            # explicit profile site-default account is never fabricated.
            if not any(
                pair_qos == qos for _pair_account, pair_qos in allowed_pairs
            ):
                raise PolicyDenied(
                    "scheduler testing is not permitted for this association"
                )
        elif association.use_site_qos:
            # Only the concrete account is comparable to approved pairs.
            if not any(
                pair_account == account
                for pair_account, _pair_qos in allowed_pairs
            ):
                raise PolicyDenied(
                    "scheduler testing is not permitted for this association"
                )
        elif (account, qos) not in allowed_pairs:
            raise PolicyDenied("scheduler testing is not permitted for this association")
    else:
        allowed_accounts = test_policy.accounts or ()
        allowed_qos = test_policy.qos or ()
        if not allowed_accounts or not allowed_qos:
            raise PolicyDenied("scheduler testing is not permitted for this association")
        if (
            not association.use_site_account and account not in allowed_accounts
        ) or (not association.use_site_qos and qos not in allowed_qos):
            raise PolicyDenied("scheduler testing is not permitted for this association")
    if (
        resources.nodes > test_policy.max_nodes
        or resources.gpus > test_policy.max_nodes * test_policy.max_gpus_per_node
        or resources.cpus > test_policy.max_nodes * test_policy.max_cpus_per_node
        or resources.memory_mib > test_policy.max_nodes * test_policy.max_mem_mib_per_node
        or walltime_minutes > test_policy.max_time_minutes
    ):
        raise PlanInvalid("test request exceeds permitted bounds")
    # A queue profile's node-shape caps are already enforced; the test policy
    # additionally bounds the per-node requested values.
    nodes = resources.nodes
    if (
        nodes <= 0
        or resources.gpus // nodes > test_policy.max_gpus_per_node
        or resources.cpus // nodes > test_policy.max_cpus_per_node
        or resources.memory_mib // nodes > test_policy.max_mem_mib_per_node
    ):
        raise PlanInvalid("test request exceeds permitted bounds")


def _legacy_association_and_partition(
    target_config: TargetConfig, *, strict: bool
) -> tuple[Association, str, int, Mapping[str, SlurmStageConfig]]:
    slurm = target_config.slurm
    if slurm is None:
        stages: Mapping[str, SlurmStageConfig] = MappingProxyType({})
        return (
            Association(
                account=None,
                use_site_account=True,
                qos=None,
                use_site_qos=True,
            ),
            "",
            0,
            stages,
        )
    stages = MappingProxyType({"sbatch": slurm.sbatch, "srun": slurm.srun})
    sbatch = slurm.sbatch
    account = sbatch.account
    qos_raw = sbatch.options.get("qos")
    qos = qos_raw if isinstance(qos_raw, str) and qos_raw else None
    partition_raw = sbatch.options.get("partition")
    partition = (
        partition_raw if isinstance(partition_raw, str) else ""
    )
    walltime_minutes = 0
    time_raw = sbatch.options.get("time")
    if isinstance(time_raw, str):
        try:
            walltime_minutes = parse_duration_minutes_exact(
                time_raw, where="target time"
            )
        except ConfigError as exc:
            if strict:
                raise ConfigError(
                    "target time is not a valid whole-minute duration"
                ) from exc
            walltime_minutes = 0
    return (
        Association(
            account=account,
            use_site_account=account is None,
            qos=qos,
            use_site_qos=qos is None,
        ),
        partition,
        walltime_minutes,
        stages,
    )


def _legacy_node_shape(target_config: TargetConfig, *, strict: bool) -> NodeShape:
    node = target_config.node
    if node is None:
        return NodeShape(cpus=0, gpus=0, memory_mib=0)
    cpus = node.cpus if node.cpus is not None else 0
    gpus = node.gpus if node.gpus is not None else 0
    memory = 0
    if node.memory:
        try:
            memory = parse_memory_mib_exact(node.memory, where="node.memory")
        except ConfigError:
            if strict:
                raise
            memory = 0
    return NodeShape(cpus=cpus, gpus=gpus, memory_mib=memory)


def _compute_legacy_values(
    target_config: TargetConfig,
    normalized_overrides: Mapping[str, object],
    *,
    strict: bool,
) -> dict[str, object]:
    try:
        if strict:
            allocation_module.validate_managed_stages(target_config)
        allocation_module.validate_conflicts(target_config)
        resolved = allocation_module.compute_plan(
            target_config, dict(normalized_overrides)
        )
        if strict:
            allocation_module.render_args(target_config, resolved)
    except ConfigError as exc:
        raise PlanInvalid(str(exc)) from exc
    except AssertionError as exc:
        raise PlanInvalid("the effective plan does not render to valid flags") from exc
    association, partition, configured_minutes, stages = _legacy_association_and_partition(
        target_config, strict=strict
    )
    node_shape = _legacy_node_shape(target_config, strict=strict)
    nodes = resolved.nodes
    if nodes <= 0:
        raise PlanInvalid("requested node count is out of range")
    gpus_per = resolved.gpus_per_node if resolved.gpus_per_node is not None else 0
    cpus_per = resolved.cpus_per_node if resolved.cpus_per_node is not None else 0
    mem_per = resolved.memory_per_node_mib if resolved.memory_per_node_mib is not None else 0
    if strict:
        if cpus_per < 1 or mem_per < 1 or gpus_per < 0:
            raise PlanInvalid("resource cost cannot be bounded")
        if (
            cpus_per > node_shape.cpus
            or gpus_per > node_shape.gpus
            or mem_per > node_shape.memory_mib
        ):
            raise PlanInvalid("requested resources exceed the node shape")
        if resolved.mode in ("full", "exclusive"):
            if (
                node_shape.cpus != cpus_per
                or node_shape.gpus != gpus_per
                or node_shape.memory_mib != mem_per
            ):
                raise PlanInvalid(
                    "partial overrides are not permitted for full or exclusive allocation"
                )
    total_gpus = nodes * gpus_per
    total_cpus = nodes * cpus_per
    total_memory = nodes * mem_per
    if strict and (
        any(
            isinstance(v, int) and v > MAX_CHARGED_RESOURCE
            for v in (nodes, total_gpus, total_cpus, total_memory)
        )
    ):
        raise PlanInvalid("charged resource cost is out of range")
    return {
        "resolved": resolved,
        "resources": ResourceVector(
            nodes=nodes,
            gpus=total_gpus,
            cpus=total_cpus,
            memory_mib=total_memory,
        ),
        "allocation_mode": resolved.mode,
        "association": association,
        "partition": partition,
        "node_shape": node_shape,
        "configured_walltime_minutes": configured_minutes,
        "stages": stages,
    }


# ---------------------------------------------------------------------------
# Public resolver
# ---------------------------------------------------------------------------

def resolve_effective_plan(
    snapshot: PolicySnapshot,
    request: PlanInput,
    *,
    mode: PlanMode,
) -> EffectivePlan:
    if not isinstance(snapshot, PolicySnapshot):
        raise _invalid_request("snapshot must be a PolicySnapshot")
    if mode not in ("preview", "submit", "shared_create", "test"):
        raise _invalid_request("invalid plan mode")
    if not isinstance(request, PlanInput):
        raise _invalid_request("request must be a PlanInput object")
    normalized = _validate_request_schema(request)
    if mode == "shared_create" and request.kind != "shared":
        raise _invalid_request("shared_create requires kind='shared'")
    if mode == "test" and request.kind == "shared":
        raise _invalid_request("shared plans cannot be scheduler-tested")

    # Authorize the target before any resolution or default lookup.
    client_config, target_config = _authorize_target(
        snapshot, request.principal, request.target
    )
    target_policy = _target_policy_for(snapshot, request.target)
    client_policy = _client_policy_for(snapshot, request.principal)
    profiled = bool(target_policy.queues)
    policy_enabled = _policy_enabled(target_config, target_policy)
    overrides = dict(normalized["overrides"])
    requested_minutes = normalized["walltime_minutes"]
    intent_digest = _intent_digest_for(request, normalized)

    if profiled:
        queue_name: str
        if request.kind == "shared":
            if mode == "test":
                raise _invalid_request("shared plans cannot be scheduler-tested")
            if target_policy.shared_queue is None:
                raise PolicyDenied("shared access is not enabled")
            allowed = client_policy.allowed_queues.get(
                request.target, frozenset()
            )
            if request.queue is not None:
                if (
                    request.queue not in target_policy.queues
                    or request.queue not in allowed
                ):
                    raise _not_found()
                if request.queue != target_policy.shared_queue:
                    raise PolicyDenied("shared jobs use the fixed shared queue")
            queue_name = target_policy.shared_queue
            if queue_name not in allowed:
                raise PolicyDenied("shared queue is not permitted")
            if mode in ("shared_create", "submit"):
                if not _shared_create_allowed(
                    target_config,
                    target_policy,
                    client_config,
                    client_policy,
                    request.target,
                    profiled=True,
                ):
                    raise PolicyDenied("shared creation is not permitted")
            if overrides:
                raise _invalid_request(
                    "overrides are not permitted for shared jobs"
                )
            if request.root_mode is not None or request.home is not None:
                raise _invalid_request(
                    "root/home overrides are not permitted for shared jobs"
                )
            profile = target_policy.queues[queue_name]
            walltime_minutes = profile.default_time_minutes
            if requested_minutes is not None and requested_minutes != walltime_minutes:
                raise PolicyDenied("shared jobs use the pinned plan")
            if mode == "shared_create" and not _shared_create_allowed(
                target_config,
                target_policy,
                client_config,
                client_policy,
                request.target,
                profiled=True,
            ):
                raise PolicyDenied("shared creation is not permitted")
        else:
            allowed = client_policy.allowed_queues.get(
                request.target, frozenset()
            )
            if request.queue is not None:
                if (
                    request.queue not in target_policy.queues
                    or request.queue not in allowed
                ):
                    raise _not_found()
                queue_name = request.queue
            else:
                default_queue = target_policy.default_queue
                if (
                    default_queue is None
                    or default_queue not in target_policy.queues
                ):
                    raise PolicyDenied("default queue is not available")
                if default_queue not in allowed:
                    raise PolicyDenied("default queue is not permitted")
                queue_name = default_queue
            profile = target_policy.queues[queue_name]
            if "mode" in overrides:
                nodes_requested = int(overrides.get("nodes", 1))
                configured = (
                    profile.allocation.single_node or "gpu-proportional"
                    if nodes_requested == 1
                    else profile.allocation.multi_node or "full"
                )
                if overrides["mode"] != configured:
                    raise _invalid_request(
                        "mode changes are not permitted on named queues"
                    )
            walltime_minutes = (
                int(requested_minutes)
                if requested_minutes is not None
                else profile.default_time_minutes
            )
            if walltime_minutes > profile.max_time_minutes:
                raise PlanInvalid(
                    "requested duration exceeds the permitted queue bounds"
                )
        values = _compute_profile_values(
            target_config, profile, overrides, walltime_minutes
        )
        if mode == "test":
            _check_test_policy(
                target_policy,
                client_policy,
                request.target,
                partition=profile.partition,
                association=profile.association,
                node_shape=profile.node,
                resources=values["resources"],
                walltime_minutes=walltime_minutes,
                site_default_authorized=True,
            )
        partition = values["partition"]
        association = values["association"]
        node_shape = values["node_shape"]
        resources = values["resources"]
        allocation_mode = values["allocation_mode"]
        stages = values["stages"]
        resolved = values["resolved"]
        derived = values["derived"]
        queue_value: str | None = queue_name
    else:
        if request.queue is not None:
            raise _not_found()
        if policy_enabled and request.kind == "shared":
            if overrides:
                raise _invalid_request(
                    "overrides are not permitted for shared jobs"
                )
            if request.root_mode is not None or request.home is not None:
                raise _invalid_request(
                    "root/home overrides are not permitted for shared jobs"
                )
            if mode in ("shared_create", "submit"):
                if not _shared_create_allowed(
                    target_config,
                    target_policy,
                    client_config,
                    client_policy,
                    request.target,
                    profiled=False,
                ):
                    raise PolicyDenied("shared creation is not permitted")
        values = _compute_legacy_values(
            target_config, overrides, strict=policy_enabled
        )
        partition = values["partition"]
        association = values["association"]
        node_shape = values["node_shape"]
        resources = values["resources"]
        allocation_mode = values["allocation_mode"]
        stages = values["stages"]
        resolved = values["resolved"]
        derived = target_config
        configured_minutes = values["configured_walltime_minutes"]
        if requested_minutes is not None:
            walltime_minutes = int(requested_minutes)
        elif isinstance(configured_minutes, int) and configured_minutes > 0:
            walltime_minutes = configured_minutes
        else:
            walltime_minutes = 0
        queue_value = None
        if mode == "test":
            _check_test_policy(
                target_policy,
                client_policy,
                request.target,
                partition=partition,
                association=association,
                node_shape=node_shape,
                resources=resources,
                walltime_minutes=walltime_minutes,
                site_default_authorized=False,
            )

    runtime = (
        target_config.container.runtime
        if target_config.container is not None
        else None
    )
    bundle_revision = _bundle_revision(target_config)
    shared = request.kind == "shared"
    plan_digest = _plan_digest_for(
        intent_digest=intent_digest,
        policy_revision=snapshot.revision,
        target=request.target,
        kind=request.kind,
        queue=queue_value,
        partition=partition,
        association=association,
        node_shape=node_shape,
        resources=resources,
        allocation_mode=allocation_mode,
        stages=stages,
        walltime_minutes=walltime_minutes,
        runtime=runtime,
        bundle_revision=bundle_revision,
        shared=shared,
    )
    effective = EffectivePlan(
        principal=request.principal,
        target=request.target,
        kind=request.kind,
        queue=queue_value,
        partition=partition,
        association=association,
        node_shape=node_shape,
        resources=resources,
        allocation_mode=allocation_mode,
        stages=stages,
        walltime_minutes=walltime_minutes,
        runtime=runtime,
        bundle_revision=bundle_revision,
        policy_revision=snapshot.revision,
        intent_digest=intent_digest,
        plan_digest=plan_digest,
        shared=shared,
        rendered=RenderedPlan(
            sbatch_argv=(),
            srun_argv=(),
            sbatch_script=None,
            renderer_revision=RENDERER_REVISION,
            plan_digest=plan_digest,
        ),
        _target_config=derived,
        _resolved_plan=resolved,
        _managed=bool(policy_enabled or profiled),
    )
    render_mode: RenderMode = "test_only" if mode == "test" else "submit"
    rendered = _render_plan_impl(effective, render_mode)
    effective = replace(effective, rendered=rendered)
    verify_rendered_plan(effective, rendered)
    return effective


# ---------------------------------------------------------------------------
# Rendering and verification
# ---------------------------------------------------------------------------

def _reconstruct_target_and_resolved(
    plan: EffectivePlan,
) -> tuple[TargetConfig, ResolvedPlan]:
    if plan._target_config is not None and plan._resolved_plan is not None:
        return plan._target_config, plan._resolved_plan
    stages = plan.stages or MappingProxyType({})
    sbatch = stages.get("sbatch", SlurmStageConfig())
    srun = stages.get("srun", SlurmStageConfig())
    node = NodeConfig(
        cpus=plan.node_shape.cpus if plan.node_shape.cpus > 0 else None,
        gpus=plan.node_shape.gpus if plan.node_shape.gpus > 0 else None,
        memory=(
            f"{plan.node_shape.memory_mib}M"
            if plan.node_shape.memory_mib > 0
            else None
        ),
    )
    allocation = AllocationConfig(
        max_nodes=max(1, plan.resources.nodes)
    )
    try:
        target = TargetConfig(
            name=plan.target,
            user="",
            transport=TransportConfig(
                kind="direct", remote_host="127.0.0.1", remote_port=1
            ),
            node=node,
            allocation=allocation,
            slurm=SlurmConfig(sbatch=sbatch, srun=srun),
        )
    except ConfigError as exc:
        raise PlanInvalid("effective plan is not renderable") from exc
    nodes = plan.resources.nodes
    if nodes <= 0:
        raise PlanInvalid("effective plan has no nodes")
    if (
        plan.resources.cpus % nodes != 0
        or plan.resources.gpus % nodes != 0
        or plan.resources.memory_mib % nodes != 0
    ):
        raise PlanInvalid("effective plan resource totals are inconsistent")
    resolved = ResolvedPlan(
        nodes=nodes,
        cpus_per_node=plan.resources.cpus // nodes,
        gpus_per_node=plan.resources.gpus // nodes,
        memory_per_node_mib=plan.resources.memory_mib // nodes,
        exclusive=plan.allocation_mode == "exclusive",
        mode=plan.allocation_mode,
        defaults_used=False,
        overrides={},
    )
    return target, resolved


def _option_name(arg: str) -> tuple[str, str | None]:
    text = arg
    if text.startswith("--"):
        body = text[2:]
        if "=" in body:
            name, value = body.split("=", 1)
            return name, value
        return body, None
    if text.startswith("-") and len(text) >= 2:
        body = text[1:]
        if "=" in body:
            name, value = body.split("=", 1)
            return name, value
        return body, None
    return "", None


_CANONICAL_OPTION_NAMES = {
    "A": "account",
    "p": "partition",
    "q": "qos",
    "t": "time",
    "N": "nodes",
    "n": "nodes",
    "J": "job-name",
    "o": "output",
    "e": "error",
    "a": "array",
    "d": "dependency",
}
_SHORT_NAMES_WITH_VALUE = frozenset({"A", "p", "q", "t", "N", "n", "J", "o", "e", "a", "d"})


def _canonical_opt_name(name: str) -> str:
    return _CANONICAL_OPTION_NAMES.get(name, name)


def _validate_argv(
    argv: tuple[str, ...], *, stage: str, mode: RenderMode
) -> None:
    if not isinstance(argv, tuple):
        raise PlanInvalid(f"{stage} argv must be a tuple")
    seen_exact: set[str] = set()
    seen_names: set[str] = set()
    family_counts: dict[str, int] = {}
    optional_repeat_ok: set[str] = set()
    test_only_count = 0
    parsable_count = 0
    for arg in argv:
        if not isinstance(arg, str) or not arg:
            raise PlanInvalid(f"{stage} argv contains an invalid argument")
        if any(ch in arg for ch in ("\n", "\r", "\x00")):
            raise PlanInvalid(f"{stage} argv contains a control character")
        name, value = _option_name(arg)
        if not name:
            raise PlanInvalid(f"{stage} argv contains an unexpected positional argument")
        canonical = _canonical_opt_name(name)
        if canonical in PROHIBITED_RENDER_OPTIONS:
            raise PlanInvalid(f"{stage} argv contains a prohibited scheduler option")
        if name == "test-only" or canonical == "test-only":
            test_only_count += 1
        if canonical == "parsable":
            parsable_count += 1
        if arg in seen_exact:
            raise PlanInvalid(f"{stage} argv repeats an identical option")
        seen_exact.add(arg)
        if canonical in {
            "account",
            "partition",
            "qos",
            "time",
            "nodes",
            "gres",
            "gpus",
            "gpus-per-node",
            "gpus-per-task",
            "cpus-per-task",
            "cpus-per-node",
            "cpus-per-gpu",
            "mem",
            "mem-per-cpu",
            "exclusive",
            "test-only",
            "parsable",
            "comment",
            "job-name",
            "output",
            "error",
        }:
            family_counts[canonical] = family_counts.get(canonical, 0) + 1
        # Same long option repeated with distinct values is only allowed for
        # the existing array-option spelling; reserve families are unique.
        if name in seen_names and canonical not in optional_repeat_ok:
            # Generic repeated options are allowed only when they are not a
            # reserved/control family; allocation.render_args already supports
            # repeated arrays.  Detect duplicate alias spellings below.
            pass
        seen_names.add(name)
    # Duplicate alias families (e.g. --gres and --gpus-per-node) and duplicate
    # fixed resource/control options.
    gpu_family = sum(
        family_counts.get(k, 0)
        for k in ("gres", "gpus", "gpus-per-node", "gpus-per-task")
    )
    if gpu_family > 1:
        raise PlanInvalid(f"{stage} argv contains duplicate GPU option aliases")
    cpu_family = sum(
        family_counts.get(k, 0)
        for k in ("cpus-per-task", "cpus-per-node", "cpus-per-gpu")
    )
    if cpu_family > 1:
        raise PlanInvalid(f"{stage} argv contains duplicate CPU option aliases")
    mem_family = sum(
        family_counts.get(k, 0) for k in ("mem", "mem-per-cpu")
    )
    if mem_family > 1:
        raise PlanInvalid(f"{stage} argv contains duplicate memory option aliases")
    for single in (
        "account",
        "partition",
        "qos",
        "time",
        "nodes",
        "exclusive",
        "test-only",
        "parsable",
        "comment",
        "job-name",
        "output",
        "error",
    ):
        if family_counts.get(single, 0) > 1:
            raise PlanInvalid(
                f"{stage} argv repeats the fixed option family {single!r}"
            )
    if parsable_count > 1:
        raise PlanInvalid(f"{stage} argv repeats a protocol option")
    if mode == "test_only":
        if test_only_count != 1:
            raise PlanInvalid("test-only rendering requires exactly one --test-only")
        if parsable_count:
            raise PlanInvalid("test-only rendering must not contain submission protocol flags")
        for arg in argv:
            name, _value = _option_name(arg)
            canonical = _canonical_opt_name(name)
            if canonical in SUBMISSION_ONLY_PROTOCOL_OPTIONS:
                raise PlanInvalid(
                    "test-only rendering must not contain submission-only protocol flags"
                )
    else:
        if test_only_count:
            raise PlanInvalid("submission rendering must not contain --test-only")
        if stage == "sbatch":
            if parsable_count != 1:
                raise PlanInvalid(
                    "submission rendering requires exactly one --parsable"
                )
        elif parsable_count:
            raise PlanInvalid("srun rendering must not contain submission protocol flags")


def _validate_script(script: bytes | None) -> None:
    if script is None:
        return
    if not isinstance(script, (bytes, bytearray)):
        raise PlanInvalid("sbatch script must be bytes")
    if b"\x00" in bytes(script):
        raise PlanInvalid("sbatch script contains a NUL byte")
    try:
        text = bytes(script).decode("utf-8")
    except UnicodeDecodeError as exc:
        raise PlanInvalid("sbatch script must be UTF-8") from exc
    for line in text.splitlines():
        stripped = line.lstrip()
        if stripped.startswith("#SBATCH"):
            raise PlanInvalid("sbatch script must not contain #SBATCH directives")


def _target_is_managed(target: TargetConfig) -> bool:
    return target.slurm_policy is not None


def _validate_stage_mappings(stages: Mapping[str, SlurmStageConfig]) -> None:
    if not isinstance(stages, Mapping):
        raise PlanInvalid("the effective plan has invalid stage declarations")
    for name, stage in stages.items():
        if name not in ("sbatch", "srun") or not isinstance(stage, SlurmStageConfig):
            raise PlanInvalid("the effective plan has invalid stage declarations")
        if not isinstance(stage.options, Mapping) or not isinstance(
            stage.mapping, Mapping
        ):
            raise PlanInvalid("the effective plan has invalid stage declarations")
        for key, representation in stage.mapping.items():
            allowed = MAPPING_VOCABULARY.get(key)
            if (
                allowed is None
                or not isinstance(representation, str)
                or representation not in allowed
            ):
                raise PlanInvalid("the effective plan has an unsupported stage mapping")


def _check_plan_consistency(
    plan: EffectivePlan,
    target: TargetConfig,
    resolved: ResolvedPlan,
    managed: bool,
) -> None:
    if not isinstance(resolved, ResolvedPlan) or not isinstance(target, TargetConfig):
        raise PlanInvalid("effective plan is not renderable")
    shape = _legacy_node_shape(target, strict=managed)
    if (
        shape.cpus != plan.node_shape.cpus
        or shape.gpus != plan.node_shape.gpus
        or shape.memory_mib != plan.node_shape.memory_mib
    ):
        raise PlanInvalid("effective plan node shape does not match its stages")
    if target.slurm is None:
        for stage_canon in (
            _canonical_stages(plan.stages).values() if plan.stages else ()
        ):
            if stage_canon != _canonical_stage(SlurmStageConfig()):
                raise PlanInvalid(
                    "effective plan stages do not match the rendered target"
                )
    else:
        target_canon = {
            "sbatch": _canonical_stage(target.slurm.sbatch),
            "srun": _canonical_stage(target.slurm.srun),
        }
        plan_canon = _canonical_stages(plan.stages) if plan.stages else {}
        empty_stage = _canonical_stage(SlurmStageConfig())
        for key in set(plan_canon) | set(target_canon):
            expected_stage = plan_canon.get(key, empty_stage)
            if target_canon.get(key) != expected_stage:
                raise PlanInvalid(
                    "effective plan stages do not match the rendered target"
                )
        sbatch = target.slurm.sbatch
        expected_account = (
            None
            if plan.association.use_site_account
            else (plan.association.account or None)
        )
        actual_account = sbatch.account or None
        if actual_account != expected_account:
            raise PlanInvalid("effective plan account does not match its stages")
        qos_raw = sbatch.options.get("qos")
        actual_qos = qos_raw if isinstance(qos_raw, str) and qos_raw else None
        expected_qos = (
            None
            if plan.association.use_site_qos
            else (plan.association.qos or None)
        )
        if actual_qos != expected_qos:
            raise PlanInvalid("effective plan qos does not match its stages")
        partition_raw = sbatch.options.get("partition")
        actual_partition = partition_raw if isinstance(partition_raw, str) else ""
        if actual_partition != (plan.partition or ""):
            raise PlanInvalid("effective plan partition does not match its stages")
        time_raw = sbatch.options.get("time")
        actual_minutes = 0
        if time_raw is not None:
            try:
                actual_minutes = parse_duration_minutes_exact(
                    time_raw, where="stage time"
                )
            except ConfigError as exc:
                raise PlanInvalid(
                    "effective plan duration does not match its stages"
                ) from exc
        if actual_minutes != plan.walltime_minutes:
            raise PlanInvalid("effective plan duration does not match its stages")
    nodes = plan.resources.nodes
    if nodes <= 0:
        raise PlanInvalid("effective plan has no nodes")
    if any(
        value < 0
        for value in (
            plan.resources.gpus,
            plan.resources.cpus,
            plan.resources.memory_mib,
        )
    ):
        raise PlanInvalid("effective plan resources are negative")
    if any(
        value > MAX_CHARGED_RESOURCE
        for value in (
            plan.resources.nodes,
            plan.resources.gpus,
            plan.resources.cpus,
            plan.resources.memory_mib,
        )
    ):
        raise PlanInvalid("charged resource cost is out of range")
    per_node: dict[str, int] = {}
    for field_name, total in (
        ("cpus_per_node", plan.resources.cpus),
        ("gpus_per_node", plan.resources.gpus),
        ("memory_per_node_mib", plan.resources.memory_mib),
    ):
        if total % nodes != 0:
            raise PlanInvalid("effective plan resource totals are inconsistent")
        per_node[field_name] = total // nodes
    if (
        resolved.nodes != nodes
        or (resolved.cpus_per_node or 0) != per_node["cpus_per_node"]
        or (resolved.gpus_per_node or 0) != per_node["gpus_per_node"]
        or (resolved.memory_per_node_mib or 0) != per_node["memory_per_node_mib"]
    ):
        raise PlanInvalid("effective plan resource totals are inconsistent")
    if resolved.mode != plan.allocation_mode:
        raise PlanInvalid("effective plan allocation mode is inconsistent")
    if bool(resolved.exclusive) != (plan.allocation_mode == "exclusive"):
        raise PlanInvalid("effective plan exclusivity is inconsistent")
    if managed:
        if plan.allocation_mode not in ALLOCATION_MODES:
            raise PlanInvalid("effective plan allocation mode is not valid")
        if (
            plan.node_shape.cpus < 1
            or plan.node_shape.gpus < 0
            or plan.node_shape.memory_mib < 1
        ):
            raise PlanInvalid("effective plan node shape is not valid")
        if (
            per_node["cpus_per_node"] < 1
            or per_node["gpus_per_node"] < 0
            or per_node["memory_per_node_mib"] < 1
        ):
            raise PlanInvalid("resource cost cannot be bounded")
        if (
            per_node["cpus_per_node"] > plan.node_shape.cpus
            or per_node["gpus_per_node"] > plan.node_shape.gpus
            or per_node["memory_per_node_mib"] > plan.node_shape.memory_mib
        ):
            raise PlanInvalid("requested resources exceed the node shape")
        if plan.allocation_mode in ("full", "exclusive"):
            if (
                per_node["cpus_per_node"] != plan.node_shape.cpus
                or per_node["gpus_per_node"] != plan.node_shape.gpus
                or per_node["memory_per_node_mib"] != plan.node_shape.memory_mib
            ):
                raise PlanInvalid(
                    "partial overrides are not permitted for full or exclusive allocation"
                )


def _validated_plan_render_inputs(
    plan: EffectivePlan,
) -> tuple[TargetConfig, ResolvedPlan, bool]:
    if not isinstance(plan, EffectivePlan):
        raise _invalid_request("plan must be an EffectivePlan")
    if (
        not isinstance(plan.resources, ResourceVector)
        or not isinstance(plan.node_shape, NodeShape)
        or not isinstance(plan.association, Association)
        or not isinstance(plan.stages, Mapping)
    ):
        raise PlanInvalid("effective plan fields are not valid")
    _validate_association(plan.association)
    for value in (
        plan.resources.nodes,
        plan.resources.gpus,
        plan.resources.cpus,
        plan.resources.memory_mib,
        plan.node_shape.cpus,
        plan.node_shape.gpus,
        plan.node_shape.memory_mib,
    ):
        if isinstance(value, bool) or not isinstance(value, int):
            raise PlanInvalid("effective plan fields are not valid")
    if (
        isinstance(plan.walltime_minutes, bool)
        or not isinstance(plan.walltime_minutes, int)
        or plan.walltime_minutes < 0
    ):
        raise PlanInvalid("effective plan duration is not valid")
    if not isinstance(plan.allocation_mode, str):
        raise PlanInvalid("effective plan allocation mode is not valid")
    _validate_stage_mappings(plan.stages)
    expected_digest = _plan_digest_for(
        intent_digest=plan.intent_digest,
        policy_revision=plan.policy_revision,
        target=plan.target,
        kind=plan.kind,
        queue=plan.queue,
        partition=plan.partition,
        association=plan.association,
        node_shape=plan.node_shape,
        resources=plan.resources,
        allocation_mode=plan.allocation_mode,
        stages=plan.stages,
        walltime_minutes=plan.walltime_minutes,
        runtime=plan.runtime,
        bundle_revision=plan.bundle_revision,
        shared=plan.shared,
    )
    if expected_digest != plan.plan_digest:
        raise PlanInvalid("effective plan digest does not match the plan fields")
    managed = bool(plan._managed) or plan.queue is not None
    target, resolved = _reconstruct_target_and_resolved(plan)
    managed = managed or _target_is_managed(target)
    _check_plan_consistency(plan, target, resolved, managed)
    try:
        if managed:
            allocation_module.validate_managed_stages(target)
        allocation_module.validate_conflicts(target)
    except ConfigError as exc:
        raise PlanInvalid(str(exc)) from exc
    return target, resolved, managed


def _argv_items(
    argv: tuple[str, ...],
) -> list[tuple[str, str, str | None]]:
    items: list[tuple[str, str, str | None]] = []
    for arg in argv:
        name, value = _option_name(arg)
        items.append((name, _canonical_opt_name(name), value))
    return items


def _matches(
    items: list[tuple[str, str, str | None]], canonical: str
) -> list[tuple[str, str | None]]:
    return [(name, value) for name, canon, value in items if canon == canonical]


def _parse_int_option(value: str | None, *, what: str) -> int:
    if value is None or not value.isdigit():
        raise PlanInvalid(f"{what} option must be a positive integer")
    parsed = int(value)
    if parsed <= 0:
        raise PlanInvalid(f"{what} option must be a positive integer")
    return parsed


def _parse_gpu_option(canonical: str, value: str | None) -> int:
    if value is None:
        raise PlanInvalid("GPU option is not a valid request")
    if canonical == "gres":
        if not value.startswith("gpu:"):
            raise PlanInvalid("GPU option is not a supported GPU request")
        value = value[4:]
    if not value.isdigit():
        raise PlanInvalid("GPU option is not a supported GPU request")
    parsed = int(value)
    if parsed <= 0:
        raise PlanInvalid("GPU option is not a supported GPU request")
    return parsed


def _parse_memory_option(value: str | None) -> int:
    if value is None:
        raise PlanInvalid("memory option is not a valid whole-MiB quantity")
    try:
        return parse_memory_mib_exact(value, where="rendered memory")
    except ConfigError as exc:
        raise PlanInvalid(
            "memory option is not a valid whole-MiB quantity"
        ) from exc


def _verify_rendered_against_plan(
    plan: EffectivePlan,
    rendered: RenderedPlan,
    target: TargetConfig,
    managed: bool,
) -> None:
    if target.slurm is None:
        if managed:
            raise PlanInvalid("managed plan has no scheduler stages")
        return
    sbatch_stage = target.slurm.sbatch
    srun_stage = target.slurm.srun
    sbatch_items = _argv_items(rendered.sbatch_argv)
    srun_items = _argv_items(rendered.srun_argv)
    nodes = plan.resources.nodes
    per_cpus = plan.resources.cpus // nodes
    per_gpus = plan.resources.gpus // nodes
    per_mem = plan.resources.memory_mib // nodes

    # Fixed selector options must match the resolved plan.
    partition_expected = plan.partition or None
    partition_matches = _matches(sbatch_items, "partition")
    if partition_expected is None:
        if partition_matches:
            raise PlanInvalid("sbatch argv contains an unexpected partition option")
    elif (
        len(partition_matches) != 1
        or partition_matches[0][1] != partition_expected
    ):
        raise PlanInvalid("sbatch argv partition does not match the effective plan")

    expected_account = (
        None
        if plan.association.use_site_account
        else (plan.association.account or None)
    )
    account_matches = _matches(sbatch_items, "account")
    if expected_account is None:
        if account_matches:
            raise PlanInvalid("sbatch argv contains an unexpected account option")
    elif (
        len(account_matches) != 1
        or account_matches[0][1] != expected_account
    ):
        raise PlanInvalid("sbatch argv account does not match the effective plan")

    expected_qos = (
        None
        if plan.association.use_site_qos
        else (plan.association.qos or None)
    )
    qos_matches = _matches(sbatch_items, "qos")
    if expected_qos is None:
        if qos_matches:
            raise PlanInvalid("sbatch argv contains an unexpected qos option")
    elif len(qos_matches) != 1 or qos_matches[0][1] != expected_qos:
        raise PlanInvalid("sbatch argv qos does not match the effective plan")

    time_matches = _matches(sbatch_items, "time")
    if plan.walltime_minutes > 0:
        if len(time_matches) != 1:
            raise PlanInvalid("sbatch argv is missing or repeats the time option")
        time_value = time_matches[0][1]
        if time_value is None:
            raise PlanInvalid("sbatch argv time option is not bounded")
        try:
            parsed_time = parse_duration_minutes_exact(
                time_value, where="sbatch time"
            )
        except ConfigError as exc:
            raise PlanInvalid(
                "sbatch argv time option is not a valid whole-minute duration"
            ) from exc
        if parsed_time != plan.walltime_minutes:
            raise PlanInvalid(
                "sbatch argv duration does not match the effective plan"
            )
    elif time_matches:
        raise PlanInvalid("sbatch argv contains an unexpected time option")

    sbatch_owners = (
        {}
        if managed
        else allocation_module.manual_resource_owners(sbatch_stage.options)
    )
    srun_owners = (
        {}
        if managed
        else allocation_module.manual_resource_owners(srun_stage.options)
    )

    # Fixed resource requests must match the resolved per-node values (legacy
    # manual-owner suppression stays allowed only on unprofiled targets).
    if "nodes" not in sbatch_owners:
        node_matches = _matches(sbatch_items, "nodes")
        if len(node_matches) != 1:
            raise PlanInvalid("sbatch argv is missing or repeats the nodes option")
        if _parse_int_option(node_matches[0][1], what="nodes") != nodes:
            raise PlanInvalid(
                "sbatch argv nodes does not match the effective plan"
            )
    gpu_names = ("gres", "gpus", "gpus-per-node", "gpus-per-task")
    gpu_matches = [
        (canon, value)
        for _name, canon, value in sbatch_items
        if canon in gpu_names
    ]
    if "gpus-per-node" not in sbatch_owners:
        if per_gpus == 0:
            if gpu_matches:
                raise PlanInvalid(
                    "sbatch argv contains a GPU option for a zero-GPU plan"
                )
        else:
            if len(gpu_matches) != 1:
                raise PlanInvalid(
                    "sbatch argv is missing or repeats GPU options"
                )
            canon, value = gpu_matches[0]
            if _parse_gpu_option(canon, value) != per_gpus:
                raise PlanInvalid(
                    "sbatch argv GPU request does not match the effective plan"
                )
    cpu_names = ("cpus-per-task", "cpus-per-node", "cpus-per-gpu")
    cpu_matches = [
        (canon, value)
        for _name, canon, value in sbatch_items
        if canon in cpu_names
    ]
    if "cpus-per-node" not in sbatch_owners:
        if per_cpus <= 0:
            if cpu_matches:
                raise PlanInvalid(
                    "sbatch argv contains a CPU option for a zero-CPU plan"
                )
        else:
            if len(cpu_matches) != 1:
                raise PlanInvalid(
                    "sbatch argv is missing or repeats CPU options"
                )
            canon, value = cpu_matches[0]
            if _parse_int_option(value, what="CPU") != per_cpus:
                raise PlanInvalid(
                    "sbatch argv CPU request does not match the effective plan"
                )
    mem_names = ("mem", "mem-per-cpu")
    mem_matches = [
        (canon, value)
        for _name, canon, value in sbatch_items
        if canon in mem_names
    ]
    if "memory-per-node" not in sbatch_owners:
        if per_mem <= 0:
            if mem_matches:
                raise PlanInvalid(
                    "sbatch argv contains a memory option for a zero-memory plan"
                )
        else:
            if len(mem_matches) != 1:
                raise PlanInvalid(
                    "sbatch argv is missing or repeats memory options"
                )
            canon, value = mem_matches[0]
            if canon != "mem":
                raise PlanInvalid(
                    "sbatch argv uses a per-CPU memory option for a per-node plan"
                )
            if _parse_memory_option(value) != per_mem:
                raise PlanInvalid(
                    "sbatch argv memory request does not match the effective plan"
                )
    exclusive_matches = _matches(sbatch_items, "exclusive")
    if "exclusive" not in sbatch_owners:
        if plan.allocation_mode == "exclusive":
            if len(exclusive_matches) != 1 or exclusive_matches[0][1] is not None:
                raise PlanInvalid(
                    "sbatch argv exclusive option does not match the effective plan"
                )
        elif exclusive_matches:
            raise PlanInvalid(
                "sbatch argv requests exclusive access for a non-exclusive plan"
            )

    def _check_stage_mapping(
        stage_name: str, stage: SlurmStageConfig, items: list[tuple[str, str, str | None]]
    ) -> None:
        for key, representation in stage.mapping.items():
            if key == "nodes":
                expected_name, expected_value = "nodes", str(nodes)
            elif key == "gpus-per-node":
                if per_gpus <= 0:
                    expected_name, expected_value = None, None
                elif representation == "gres":
                    expected_name, expected_value = "gres", f"gpu:{per_gpus}"
                else:
                    expected_name, expected_value = (
                        "gpus-per-node",
                        str(per_gpus),
                    )
            elif key == "cpus-per-node":
                if per_cpus <= 0:
                    expected_name, expected_value = None, None
                else:
                    expected_name, expected_value = (
                        "cpus-per-task",
                        str(per_cpus),
                    )
            elif key == "memory-per-node":
                if per_mem <= 0:
                    expected_name, expected_value = None, None
                else:
                    expected_name, expected_value = "mem", f"{per_mem}M"
            elif key == "exclusive":
                if plan.allocation_mode == "exclusive":
                    expected_name, expected_value = "exclusive", None
                else:
                    expected_name, expected_value = None, None
            else:
                raise PlanInvalid(
                    "the effective plan has an unsupported stage mapping"
                )
            if expected_name is None:
                continue
            matches = _matches(items, expected_name)
            if len(matches) != 1:
                raise PlanInvalid(
                    f"{stage_name} argv is missing or repeats the mapped {key} option"
                )
            value = matches[0][1]
            if expected_name == "exclusive":
                if value is not None:
                    raise PlanInvalid(
                        f"{stage_name} argv mapped {key} option is not valid"
                    )
            elif value != expected_value:
                raise PlanInvalid(
                    f"{stage_name} argv mapped {key} option does not match the effective plan"
                )

    _check_stage_mapping("sbatch", sbatch_stage, sbatch_items)
    _check_stage_mapping("srun", srun_stage, srun_items)

    if managed:
        for forbidden in ("partition", "qos", "time"):
            if _matches(srun_items, forbidden):
                raise PlanInvalid(
                    "srun argv contains a scheduler selector owned by the queue profile"
                )
        srun_account = _matches(srun_items, "account")
        if srun_account:
            if (
                expected_account is None
                or len(srun_account) != 1
                or srun_account[0][1] != expected_account
            ):
                raise PlanInvalid(
                    "srun argv account does not match the resolved billing account"
                )

    # srun is independent: calculated values are only rendered when mapped,
    # and any rendered resource option must still match the effective plan.
    if "nodes" not in srun_owners:
        node_matches = _matches(srun_items, "nodes")
        if node_matches:
            if len(node_matches) != 1:
                raise PlanInvalid("srun argv repeats the nodes option")
            if _parse_int_option(node_matches[0][1], what="nodes") != nodes:
                raise PlanInvalid("srun argv nodes does not match the effective plan")
    gpu_matches = [
        (canon, value)
        for _name, canon, value in srun_items
        if canon in gpu_names
    ]
    if "gpus-per-node" not in srun_owners:
        if per_gpus == 0:
            if gpu_matches:
                raise PlanInvalid(
                    "srun argv contains a GPU option for a zero-GPU plan"
                )
        elif gpu_matches:
            if len(gpu_matches) != 1:
                raise PlanInvalid("srun argv repeats GPU options")
            canon, value = gpu_matches[0]
            if _parse_gpu_option(canon, value) != per_gpus:
                raise PlanInvalid(
                    "srun argv GPU request does not match the effective plan"
                )
    cpu_matches = [
        (canon, value)
        for _name, canon, value in srun_items
        if canon in cpu_names
    ]
    if "cpus-per-node" not in srun_owners:
        if per_cpus <= 0:
            if cpu_matches:
                raise PlanInvalid(
                    "srun argv contains a CPU option for a zero-CPU plan"
                )
        elif cpu_matches:
            if len(cpu_matches) != 1:
                raise PlanInvalid("srun argv repeats CPU options")
            canon, value = cpu_matches[0]
            if _parse_int_option(value, what="CPU") != per_cpus:
                raise PlanInvalid(
                    "srun argv CPU request does not match the effective plan"
                )
    mem_matches = [
        (canon, value)
        for _name, canon, value in srun_items
        if canon in mem_names
    ]
    if "memory-per-node" not in srun_owners:
        if per_mem <= 0:
            if mem_matches:
                raise PlanInvalid(
                    "srun argv contains a memory option for a zero-memory plan"
                )
        elif mem_matches:
            if len(mem_matches) != 1:
                raise PlanInvalid("srun argv repeats memory options")
            canon, value = mem_matches[0]
            if canon != "mem":
                raise PlanInvalid(
                    "srun argv uses a per-CPU memory option for a per-node plan"
                )
            if _parse_memory_option(value) != per_mem:
                raise PlanInvalid(
                    "srun argv memory request does not match the effective plan"
                )
    exclusive_matches = _matches(srun_items, "exclusive")
    if "exclusive" not in srun_owners:
        if plan.allocation_mode != "exclusive" and exclusive_matches:
            raise PlanInvalid(
                "srun argv requests exclusive access for a non-exclusive plan"
            )
        if exclusive_matches and exclusive_matches[0][1] is not None:
            raise PlanInvalid("srun argv exclusive option is not valid")


def _render_plan_impl(
    plan: EffectivePlan,
    mode: RenderMode,
    *,
    binding: SubmitBinding | None = None,
) -> RenderedPlan:
    if mode not in ("submit", "test_only"):
        raise _invalid_request("invalid render mode")
    if not isinstance(plan, EffectivePlan):
        raise _invalid_request("plan must be an EffectivePlan")
    if binding is not None and mode != "submit":
        raise PlanInvalid("test-only rendering cannot carry a submission binding")
    target, resolved, _managed = _validated_plan_render_inputs(plan)
    try:
        sbatch_args, srun_args = allocation_module.render_args(target, resolved)
    except ConfigError as exc:
        raise PlanInvalid("the effective plan does not render to valid flags") from exc
    except AssertionError as exc:
        raise PlanInvalid("the effective plan does not render to valid flags") from exc
    bound_job_name: str | None = None
    if mode == "test_only":
        sbatch_list: list[str] = []
        for arg in sbatch_args:
            name, _value = _option_name(arg)
            canonical = _canonical_opt_name(name)
            if canonical in SUBMISSION_ONLY_PROTOCOL_OPTIONS:
                continue
            if name == "test-only":
                continue
            sbatch_list.append(arg)
        sbatch_list.append(TEST_ONLY_FLAG)
    elif binding is not None:
        bound_job_name, normalized = _validated_binding(binding)
        sbatch_list = []
        for arg in sbatch_args:
            name, _value = _option_name(arg)
            canonical = _canonical_opt_name(name)
            if (
                canonical in SUBMISSION_ONLY_PROTOCOL_OPTIONS
                or canonical == "test-only"
            ):
                raise PlanInvalid(
                    "managed submission options are owned by the renderer"
                )
            sbatch_list.append(arg)
        sbatch_list.extend(
            (
                f"--job-name={bound_job_name}",
                f"--comment={normalized.correlation_token}",
                "--parsable",
            )
        )
    else:
        sbatch_list = list(sbatch_args)
        sbatch_list.extend(SUBMISSION_PROTOCOL_FLAGS)
    script = _trusted_job_script()
    if binding is not None:
        if script is None:
            raise PlanInvalid("trusted job script is unavailable")
        script = bind_job_script(script, binding.settings_path)
    rendered = RenderedPlan(
        sbatch_argv=tuple(sbatch_list),
        srun_argv=tuple(srun_args),
        sbatch_script=script,
        renderer_revision=RENDERER_REVISION,
        plan_digest=plan.plan_digest,
        mode=mode,
        managed_job_id=(
            binding.managed_job_id if binding is not None else None
        ),
        correlation_token=(
            binding.correlation_token if binding is not None else None
        ),
        settings_path=(
            binding.settings_path if binding is not None else None
        ),
        job_name=bound_job_name,
    )
    return rendered


def render_plan(
    plan: EffectivePlan, *, mode: RenderMode = "submit"
) -> RenderedPlan:
    """Render the plan template (``submit``) or the test-only variant.

    A template submission carries allocation options and ``--parsable`` but no
    per-job identity; a managed submission must use
    :func:`bind_submit_rendering`, which adds ``--comment=<correlation_token>``
    and binds the trusted script to the protected settings path.
    """
    if mode not in ("submit", "test_only"):
        raise _invalid_request("invalid render mode")
    rendered = _render_plan_impl(plan, mode)
    verify_rendered_plan(plan, rendered)
    return rendered


def bind_submit_rendering(
    plan: EffectivePlan,
    *,
    managed_job_id: str,
    correlation_token: str,
    settings_path: str,
    job_name: str | None = None,
) -> RenderedPlan:
    """Return the canonical per-job SUBMIT rendering for a managed plan."""
    binding = SubmitBinding(
        managed_job_id=managed_job_id,
        correlation_token=correlation_token,
        settings_path=settings_path,
        job_name=job_name,
    )
    _validated_binding(binding)
    rendered = _render_plan_impl(plan, "submit", binding=binding)
    verify_rendered_plan(plan, rendered)
    return rendered


def verify_rendered_plan(plan: EffectivePlan, rendered: RenderedPlan) -> None:
    if not isinstance(plan, EffectivePlan):
        raise _invalid_request("plan must be an EffectivePlan")
    if not isinstance(rendered, RenderedPlan):
        raise _invalid_request("rendered must be a RenderedPlan")
    if rendered.plan_digest != plan.plan_digest:
        raise PlanInvalid("rendered plan digest does not match the effective plan")
    if rendered.renderer_revision != RENDERER_REVISION:
        raise PlanInvalid("rendered plan uses an unsupported renderer revision")
    mode = rendered.mode
    if mode is None:
        mode = "test_only" if TEST_ONLY_FLAG in rendered.sbatch_argv else "submit"
    if mode not in ("submit", "test_only"):
        raise PlanInvalid("rendered plan has an invalid mode")
    _validate_argv(rendered.sbatch_argv, stage="sbatch", mode=mode)
    _validate_argv(rendered.srun_argv, stage="srun", mode="submit")
    _validate_script(rendered.sbatch_script)
    target, _resolved, managed = _validated_plan_render_inputs(plan)
    has_binding = (
        rendered.managed_job_id is not None
        or rendered.correlation_token is not None
        or rendered.settings_path is not None
    )
    if has_binding:
        if mode != "submit":
            raise PlanInvalid("only submission rendering may carry a binding")
        if (
            rendered.managed_job_id is None
            or rendered.correlation_token is None
            or rendered.settings_path is None
        ):
            raise PlanInvalid("rendered plan has an incomplete submission binding")
        binding = SubmitBinding(
            managed_job_id=rendered.managed_job_id,
            correlation_token=rendered.correlation_token,
            settings_path=rendered.settings_path,
            job_name=rendered.job_name,
        )
        expected = _render_plan_impl(plan, mode, binding=binding)
        if (
            rendered.sbatch_argv != expected.sbatch_argv
            or rendered.srun_argv != expected.srun_argv
            or rendered.sbatch_script != expected.sbatch_script
            or rendered.renderer_revision != expected.renderer_revision
            or rendered.plan_digest != expected.plan_digest
            or rendered.managed_job_id != expected.managed_job_id
            or rendered.correlation_token != expected.correlation_token
            or rendered.settings_path != expected.settings_path
            or rendered.job_name != expected.job_name
        ):
            raise PlanInvalid("rendered plan does not match the effective plan")
        _verify_rendered_against_plan(plan, rendered, target, managed)
        return None
    expected = _render_plan_impl(plan, mode)
    if (
        rendered.sbatch_argv != expected.sbatch_argv
        or rendered.srun_argv != expected.srun_argv
        or rendered.sbatch_script != expected.sbatch_script
        or rendered.renderer_revision != expected.renderer_revision
        or rendered.plan_digest != expected.plan_digest
    ):
        raise PlanInvalid("rendered plan does not match the effective plan")
    _verify_rendered_against_plan(plan, rendered, target, managed)
    return None


# ---------------------------------------------------------------------------
# Sanitized summary and pool limit helper
# ---------------------------------------------------------------------------

def plan_summary(plan: EffectivePlan) -> Mapping[str, object]:
    """Sanitized preview/status view of an effective plan.

    The allocation fields come directly from ``allocation.plan_summary`` so
    the preview and executed renderer cannot drift.  No secrets, raw scheduler
    output or hidden inventory are included.
    """
    if not isinstance(plan, EffectivePlan):
        raise _invalid_request("plan must be an EffectivePlan")
    target, resolved, _managed = _validated_plan_render_inputs(plan)
    try:
        base = allocation_module.plan_summary(target, resolved)
    except (ConfigError, AssertionError) as exc:
        raise PlanInvalid("the effective plan summary is not renderable") from exc
    summary = dict(_jsonable(base))
    summary.update(
        {
            "principal": plan.principal,
            "kind": plan.kind,
            "queue": plan.queue,
            "partition": plan.partition,
            "association": {
                "account": plan.association.account,
                "use_site_account": plan.association.use_site_account,
                "qos": plan.association.qos,
                "use_site_qos": plan.association.use_site_qos,
            },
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
            "allocation_mode": plan.allocation_mode,
            "walltime_minutes": plan.walltime_minutes,
            "runtime": plan.runtime,
            "bundle_revision": plan.bundle_revision,
            "policy_revision": plan.policy_revision,
            "intent_digest": plan.intent_digest,
            "plan_digest": plan.plan_digest,
            "shared": plan.shared,
        }
    )
    return summary


def effective_pool_limits(
    pool: ResourcePoolPolicy,
    client_policy: ClientSlurmPolicy,
    partition: str | None = None,
) -> PoolLimits:
    """Resolve partition and client narrowing over a pool's root maxima.

    Omitted dimensions inherit; an explicit zero denies consumption of that
    dimension.  Keys in ``ClientSlurmPolicy.resource_limits[pool]`` use the
    TOML names ``max-active-jobs``, ``max-total-nodes``, ``max-total-gpus``,
    ``max-total-cpus`` and ``max-total-memory`` (MiB).
    """
    values = {
        "max_active_jobs": pool.max_active_jobs,
        "max_total_nodes": pool.max_total_nodes,
        "max_total_gpus": pool.max_total_gpus,
        "max_total_cpus": pool.max_total_cpus,
        "max_total_memory_mib": pool.max_total_memory_mib,
    }
    key_map = {
        "max-active-jobs": "max_active_jobs",
        "max_total_jobs": "max_active_jobs",
        "max-total-nodes": "max_total_nodes",
        "max_total_nodes": "max_total_nodes",
        "max-total-gpus": "max_total_gpus",
        "max_total_gpus": "max_total_gpus",
        "max-total-cpus": "max_total_cpus",
        "max_total_cpus": "max_total_cpus",
        "max-total-memory": "max_total_memory_mib",
        "max_total_memory_mib": "max_total_memory_mib",
    }
    if partition is not None:
        part_limits = pool.partitions.get(partition)
        if part_limits is not None:
            for field_name in list(values):
                value = getattr(part_limits, field_name)
                if value is not None:
                    values[field_name] = value
    client_limits = client_policy.resource_limits.get(pool.name, {})
    for key, value in client_limits.items():
        mapped = key_map.get(key)
        if mapped is not None and isinstance(value, int) and not isinstance(value, bool):
            values[mapped] = value
    return PoolLimits(
        max_active_jobs=values["max_active_jobs"],
        max_total_nodes=values["max_total_nodes"],
        max_total_gpus=values["max_total_gpus"],
        max_total_cpus=values["max_total_cpus"],
        max_total_memory_mib=values["max_total_memory_mib"],
    )
