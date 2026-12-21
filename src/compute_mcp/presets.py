# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Pure locked-target preset definitions, grants and resolution.

This module is deliberately free of gateway, jobs, transport and scheduler
I/O.  It owns the closed preset leaf registry, the strict v2 definition and
client-grant parsers, the single-parent inheritance resolver, the canonical
lock/binding/provenance digests and the immutable resolved policy structures.

Only the standard library is imported at module import time.  ``config`` and
``slurm_policy`` helpers are imported lazily inside functions so ``config`` can
import :mod:`compute_mcp.presets` from its v2 loaders without a circular
import.  All validation here is pure: it never connects, submits, enrolls a
pin or probes trust.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any, Callable, Literal, Mapping, Sequence

PRESET_SCHEMA_VERSION = 1
PRESET_MAX_INHERITANCE_DEPTH = 16

PRESET_LOCKED_CODE = "preset_locked"
PRESET_QUOTA_CODE = "preset_quota_exceeded"

PresetLeafPath = Literal[
    "target",
    "queue",
    "environment",
    "allocation.nodes",
    "allocation.mode",
    "allocation.gpus-per-node",
    "allocation.cpus-per-node",
    "allocation.mem-per-node",
    "slurm.sbatch.time",
]
PresetLockPath = Literal[
    "queue",
    "environment",
    "allocation.nodes",
    "allocation.mode",
    "allocation.gpus-per-node",
    "allocation.cpus-per-node",
    "allocation.mem-per-node",
    "slurm.sbatch.time",
]
PresetRequestLockPath = Literal[
    "allocation.nodes",
    "allocation.mode",
    "allocation.gpus-per-node",
    "allocation.cpus-per-node",
    "allocation.mem-per-node",
    "slurm.sbatch.time",
]
PresetScalar = str | int
LockMap = Mapping[PresetLockPath, PresetScalar]


def _config_error(message: str) -> Exception:
    from .config import ConfigError

    return ConfigError(message)


# ---------------------------------------------------------------------------
# Lock normalization / comparison helpers (pure, shared with policy/allocation)
# ---------------------------------------------------------------------------


class PresetLockConflict(Exception):
    """Pure helper signal for a lock conflict; policy wraps it as PresetLocked.

    The message names only the canonical lock path.  Supplied values, hidden
    policy and other clients' bindings are never included.
    """

    def __init__(self, path: str, reason: str = "value_conflict") -> None:
        self.path = path
        self.reason = reason
        super().__init__(
            f"request conflicts with a locked preset value at {path}"
        )


PRESET_OVERRIDE_KEY_TO_LOCK_PATH: Mapping[str, PresetLockPath] = MappingProxyType(
    {
        "nodes": "allocation.nodes",
        "mode": "allocation.mode",
        "gpus-per-node": "allocation.gpus-per-node",
        "cpus-per-node": "allocation.cpus-per-node",
        "mem-per-node": "allocation.mem-per-node",
        "walltime": "slurm.sbatch.time",
    }
)


def canonical_path_for_override_key(override_key: str) -> str | None:
    """Map an allocation/walltime override key to its canonical lock path."""
    return PRESET_OVERRIDE_KEY_TO_LOCK_PATH.get(override_key)


def _resolve_lock_path(path_or_key: str) -> PresetLockPath:
    if path_or_key in PRESET_LEAF_REGISTRY:
        path = path_or_key
    else:
        mapped = PRESET_OVERRIDE_KEY_TO_LOCK_PATH.get(path_or_key)
        if mapped is None:
            raise _config_error(f"unknown preset lock path {path_or_key!r}")
        path = mapped
    if path not in PRESET_LOCK_PATHS:
        raise _config_error(f"{path} is not a preset lock path")
    return path  # type: ignore[return-value]


def normalize_lock_value(
    path: PresetLeafPath | str,
    value: object,
    *,
    where: str | None = None,
) -> PresetScalar:
    """Parse ``value`` with the registered leaf parser for ``path``.

    The canonical path must be a registered leaf path (or a known override-key
    alias).  No rounding or type coercion beyond the registered parser occurs.
    """
    resolved = _resolve_lock_path(str(path))
    spec = PRESET_LEAF_REGISTRY[resolved]
    return spec.parse(value, where if where is not None else str(resolved))


_PRECISION_ERROR_MESSAGES = (
    "must resolve to whole MiB without rounding",
    "must resolve to whole minutes without rounding",
)


def _is_precision_config_error(exc: Exception, where: str) -> bool:
    """Recognize precision rejections by fixed message prefix, not value text.

    Both parsers prefix errors with the caller-supplied ``where`` and may append
    a ``(got ...)`` suffix containing arbitrary input text.  Strip only the
    exact context prefix and match the fixed diagnostic phrase so an invalid
    value such as ``"precision"`` cannot masquerade as a precision refusal.
    """
    message = str(exc)
    prefix = f"{where} "
    if not message.startswith(prefix):
        return False
    detail = message[len(prefix):]
    for phrase in _PRECISION_ERROR_MESSAGES:
        if detail == phrase or detail.startswith(f"{phrase} (got "):
            return True
    return False


def compare_lock_value(
    path: PresetLeafPath | str,
    supplied: object,
    lock_value: PresetScalar,
    *,
    where: str | None = None,
) -> tuple[bool, PresetScalar | None, str]:
    """Compare an explicitly supplied request value to a canonical lock value.

    Returns ``(equal, normalized_value, reason)``.  ``reason`` is ``""`` on
    equality and otherwise one of ``value_conflict``,
    ``unsupported_precision`` or ``invalid_value``.  Precision is never
    rounded: sub-minute/sub-MiB quantities and floats/booleans are reported as
    unsupported precision, containers/null as invalid values.
    """
    lock_path = _resolve_lock_path(str(path))
    spec = PRESET_LEAF_REGISTRY[lock_path]
    error_where = where if where is not None else str(lock_path)
    if supplied is None or isinstance(
        supplied, (list, tuple, dict, set, frozenset)
    ):
        return (False, None, "invalid_value")
    if isinstance(supplied, bool) or isinstance(supplied, float):
        return (False, None, "unsupported_precision")
    from .config import ConfigError

    try:
        parsed = spec.parse(supplied, error_where)
    except ConfigError as exc:
        if _is_precision_config_error(exc, error_where):
            return (False, None, "unsupported_precision")
        return (False, None, "invalid_value")
    if parsed == lock_value:
        return (True, parsed, "")
    return (False, parsed, "value_conflict")


# ---------------------------------------------------------------------------
# Closed leaf registry
# ---------------------------------------------------------------------------


def _parse_leaf_name(value: object, where: str) -> PresetScalar:
    from .config import ConfigError, validate_target_name

    if not isinstance(value, str) or not value:
        raise ConfigError(f"{where} must be a non-empty name string")
    try:
        validate_target_name(value)
    except ConfigError as exc:
        raise ConfigError(f"{where} is not a valid name") from exc
    return value


def _parse_leaf_count(
    value: object, where: str, *, minimum: int
) -> PresetScalar:
    from .config import ConfigError, MAX_POLICY_COUNT

    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"{where} must be an integer")
    if value < minimum:
        qualifier = "non-negative" if minimum == 0 else "positive"
        raise ConfigError(f"{where} must be a {qualifier} integer")
    if value > MAX_POLICY_COUNT:
        raise ConfigError(f"{where} is out of range")
    return value


def _parse_leaf_nodes(value: object, where: str) -> PresetScalar:
    return _parse_leaf_count(value, where, minimum=1)


def _parse_leaf_gpus_per_node(value: object, where: str) -> PresetScalar:
    return _parse_leaf_count(value, where, minimum=0)


def _parse_leaf_cpus_per_node(value: object, where: str) -> PresetScalar:
    return _parse_leaf_count(value, where, minimum=1)


def _parse_leaf_mode(value: object, where: str) -> PresetScalar:
    from .config import ALLOCATION_MODES, ConfigError

    if not isinstance(value, str) or value not in ALLOCATION_MODES:
        raise ConfigError(f"{where} must be one of {', '.join(ALLOCATION_MODES)}")
    return value


def _parse_leaf_memory(value: object, where: str) -> PresetScalar:
    from .config import parse_memory_mib_exact

    return parse_memory_mib_exact(value, where=where)


def _parse_leaf_time(value: object, where: str) -> PresetScalar:
    from .config import parse_duration_minutes_exact

    return parse_duration_minutes_exact(value, where=where)


def _plan_resource_attr(plan: Any, attr: str) -> object:
    resources = getattr(plan, "resources", None)
    return getattr(resources, attr, None)


def _plan_per_node(plan: Any, attr: str) -> object:
    resources = getattr(plan, "resources", None)
    nodes = getattr(resources, "nodes", None)
    total = getattr(resources, attr, None)
    if isinstance(nodes, bool) or not isinstance(nodes, int) or nodes <= 0:
        return None
    if isinstance(total, bool) or not isinstance(total, int):
        return None
    if total % nodes != 0:
        return None
    return total // nodes


def _plan_nodes(plan: Any) -> object:
    return _plan_resource_attr(plan, "nodes")


def _plan_mode(plan: Any) -> object:
    return getattr(plan, "allocation_mode", None)


def _plan_environment(plan: Any) -> object:
    return getattr(plan, "environment", None)


def _plan_queue(plan: Any) -> object:
    return getattr(plan, "queue", None)


def _plan_target(plan: Any) -> object:
    return getattr(plan, "target", None)


def _plan_walltime(plan: Any) -> object:
    return getattr(plan, "walltime_minutes", None)


def _plan_gpus_per_node(plan: Any) -> object:
    return _plan_per_node(plan, "gpus")


def _plan_cpus_per_node(plan: Any) -> object:
    return _plan_per_node(plan, "cpus")


def _plan_mem_per_node(plan: Any) -> object:
    return _plan_per_node(plan, "memory_mib")


@dataclass(frozen=True)
class PresetLeafSpec:
    path: PresetLeafPath
    toml_parts: tuple[str, ...]
    kind: Literal["identity", "selector", "request"]
    request_slot: str
    diagnostic_path: str
    override_key: str | None
    parse: Callable[[object, str], PresetScalar]
    final_accessor: Callable[[Any], object]


_LEAF_SPECS: tuple[PresetLeafSpec, ...] = (
    PresetLeafSpec(
        path="target",
        toml_parts=("target",),
        kind="identity",
        request_slot="target",
        diagnostic_path="target",
        override_key=None,
        parse=_parse_leaf_name,
        final_accessor=_plan_target,
    ),
    PresetLeafSpec(
        path="queue",
        toml_parts=("queue",),
        kind="selector",
        request_slot="queue",
        diagnostic_path="queue",
        override_key=None,
        parse=_parse_leaf_name,
        final_accessor=_plan_queue,
    ),
    PresetLeafSpec(
        path="environment",
        toml_parts=("environment",),
        kind="selector",
        request_slot="environment",
        diagnostic_path="environment",
        override_key=None,
        parse=_parse_leaf_name,
        final_accessor=_plan_environment,
    ),
    PresetLeafSpec(
        path="allocation.nodes",
        toml_parts=("allocation", "nodes"),
        kind="request",
        request_slot="overrides.nodes",
        diagnostic_path="allocation.nodes",
        override_key="nodes",
        parse=_parse_leaf_nodes,
        final_accessor=_plan_nodes,
    ),
    PresetLeafSpec(
        path="allocation.mode",
        toml_parts=("allocation", "mode"),
        kind="request",
        request_slot="overrides.mode",
        diagnostic_path="allocation.mode",
        override_key="mode",
        parse=_parse_leaf_mode,
        final_accessor=_plan_mode,
    ),
    PresetLeafSpec(
        path="allocation.gpus-per-node",
        toml_parts=("allocation", "gpus-per-node"),
        kind="request",
        request_slot="overrides.gpus-per-node",
        diagnostic_path="allocation.gpus-per-node",
        override_key="gpus-per-node",
        parse=_parse_leaf_gpus_per_node,
        final_accessor=_plan_gpus_per_node,
    ),
    PresetLeafSpec(
        path="allocation.cpus-per-node",
        toml_parts=("allocation", "cpus-per-node"),
        kind="request",
        request_slot="overrides.cpus-per-node",
        diagnostic_path="allocation.cpus-per-node",
        override_key="cpus-per-node",
        parse=_parse_leaf_cpus_per_node,
        final_accessor=_plan_cpus_per_node,
    ),
    PresetLeafSpec(
        path="allocation.mem-per-node",
        toml_parts=("allocation", "mem-per-node"),
        kind="request",
        request_slot="overrides.mem-per-node",
        diagnostic_path="allocation.mem-per-node",
        override_key="mem-per-node",
        parse=_parse_leaf_memory,
        final_accessor=_plan_mem_per_node,
    ),
    PresetLeafSpec(
        path="slurm.sbatch.time",
        toml_parts=("slurm", "sbatch", "time"),
        kind="request",
        request_slot="walltime",
        diagnostic_path="slurm.sbatch.time",
        override_key="walltime",
        parse=_parse_leaf_time,
        final_accessor=_plan_walltime,
    ),
)

PRESET_LEAF_REGISTRY: Mapping[PresetLeafPath, PresetLeafSpec] = MappingProxyType(
    {spec.path: spec for spec in _LEAF_SPECS}
)
PRESET_LEAF_PATHS = frozenset(PRESET_LEAF_REGISTRY)
PRESET_LOCK_PATHS = frozenset(
    path for path in PRESET_LEAF_REGISTRY if path != "target"
)
PRESET_REQUEST_LOCK_PATHS = frozenset(
    spec.path
    for spec in PRESET_LEAF_REGISTRY.values()
    if spec.kind == "request"
)


def override_key_for_lock_path(path: PresetLockPath | str) -> str | None:
    spec = PRESET_LEAF_REGISTRY.get(path)  # type: ignore[arg-type]
    return spec.override_key if spec is not None else None


# ---------------------------------------------------------------------------
# Canonical digests
# ---------------------------------------------------------------------------


def canonical_digest(value: object) -> str:
    """Hash ``value`` with the policy canonical JSON rules (``sha256:...``).

    Reuses :func:`slurm_policy._canonical_json` lazily so the encoder rules
    (sorted keys, compact separators, UTF-8, ``ensure_ascii=True``, finite
    values, deterministic set ordering) cannot drift from the policy module.
    """
    from .slurm_policy import _canonical_json

    return "sha256:" + hashlib.sha256(_canonical_json(value)).hexdigest()


def _canonical_lock_map(locks: Mapping[str, PresetScalar]) -> dict[str, PresetScalar]:
    return {str(path): locks[path] for path in sorted(locks, key=str)}


def canonical_lock_payload(locks: Mapping[str, PresetScalar]) -> dict[str, object]:
    return {
        "schema": PRESET_SCHEMA_VERSION,
        "locks": _canonical_lock_map(locks),
    }


def lock_digest_for(locks: Mapping[str, PresetScalar]) -> str:
    return canonical_digest(canonical_lock_payload(locks))


def preset_definition_digest(
    alias: str,
    target: str | None,
    inherits: str | None,
    explicit_locks: Mapping[str, PresetScalar],
) -> str:
    return canonical_digest(
        {
            "schema": PRESET_SCHEMA_VERSION,
            "alias": alias,
            "target": target,
            "inherits": inherits,
            "locks": _canonical_lock_map(explicit_locks),
        }
    )


# ---------------------------------------------------------------------------
# Immutable data model
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PresetDefinition:
    alias: str
    target: str | None
    inherits: str | None
    explicit_locks: Mapping[PresetLockPath, PresetScalar]
    source_path: str
    definition_digest: str = ""

    def __post_init__(self) -> None:
        from .config import ConfigError

        locks = dict(self.explicit_locks or {})
        normalized: dict[str, PresetScalar] = {}
        for key in sorted(locks, key=str):
            if key not in PRESET_LOCK_PATHS:
                raise ConfigError(
                    f"presets.{self.alias}: unknown preset lock path {key!r}"
                )
            value = locks[key]
            if isinstance(value, bool) or not isinstance(value, (str, int)):
                raise ConfigError(
                    f"presets.{self.alias}.{key}: invalid preset lock value"
                )
            normalized[str(key)] = value
        object.__setattr__(
            self, "explicit_locks", MappingProxyType(normalized)
        )
        if not self.definition_digest:
            object.__setattr__(
                self,
                "definition_digest",
                preset_definition_digest(
                    self.alias,
                    self.target,
                    self.inherits,
                    normalized,
                ),
            )


@dataclass(frozen=True)
class PresetGrant:
    client_id: str
    alias: str
    max_jobs: int
    source_path: str


@dataclass(frozen=True)
class ResolvedPreset:
    alias: str
    target: str
    queue: str | None
    environment: str | None
    locks: Mapping[PresetLockPath, PresetScalar]
    request_locks: Mapping[PresetRequestLockPath, PresetScalar]
    lock_paths: tuple[str, ...]
    parent_chain: tuple[str, ...]
    definition_digest: str
    provenance_digest: str
    binding_digest: str
    lock_digest: str
    ancestor_definition_digests: tuple[str, ...] = field(
        default=(), compare=False, repr=False
    )

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "locks",
            MappingProxyType(
                {
                    str(key): self.locks[key]
                    for key in sorted(self.locks, key=str)
                }
            ),
        )
        object.__setattr__(
            self,
            "request_locks",
            MappingProxyType(
                {
                    str(key): self.request_locks[key]
                    for key in sorted(self.request_locks, key=str)
                }
            ),
        )
        object.__setattr__(self, "lock_paths", tuple(self.lock_paths))
        object.__setattr__(self, "parent_chain", tuple(self.parent_chain))
        object.__setattr__(
            self,
            "ancestor_definition_digests",
            tuple(self.ancestor_definition_digests),
        )

    @property
    def is_fixed_pair(self) -> bool:
        return self.queue is not None and self.environment is not None


@dataclass(frozen=True)
class PresetBinding:
    alias: str
    target: str
    queue: str | None
    environment: str | None
    locks: Mapping[PresetLockPath, PresetScalar]
    lock_paths: tuple[str, ...]
    binding_digest: str
    lock_digest: str
    parent_chain: tuple[str, ...]
    definition_digest: str
    provenance_digest: str
    ancestor_definition_digests: tuple[str, ...] = field(
        default=(), compare=False, repr=False
    )

    def __post_init__(self) -> None:
        object.__setattr__(
            self,
            "locks",
            MappingProxyType(
                {
                    str(key): self.locks[key]
                    for key in sorted(self.locks, key=str)
                }
            ),
        )
        object.__setattr__(self, "lock_paths", tuple(self.lock_paths))
        object.__setattr__(self, "parent_chain", tuple(self.parent_chain))
        object.__setattr__(
            self,
            "ancestor_definition_digests",
            tuple(self.ancestor_definition_digests),
        )


def canonical_binding_payload(
    resolved_or_binding: ResolvedPreset | PresetBinding,
) -> dict[str, object]:
    """Return the canonical binding digest input object."""
    if not hasattr(resolved_or_binding, "alias") or not hasattr(
        resolved_or_binding, "target"
    ):
        raise TypeError(
            "canonical_binding_payload expects a ResolvedPreset or PresetBinding"
        )
    locks = getattr(resolved_or_binding, "locks", {}) or {}
    return {
        "schema": PRESET_SCHEMA_VERSION,
        "alias": resolved_or_binding.alias,
        "target": resolved_or_binding.target,
        "queue": resolved_or_binding.queue,
        "environment": resolved_or_binding.environment,
        "locks": _canonical_lock_map(locks),
        "parent_chain": list(getattr(resolved_or_binding, "parent_chain", ())),
        "ancestor_definition_digests": list(
            getattr(resolved_or_binding, "ancestor_definition_digests", ()) or ()
        ),
    }


def make_preset_binding(resolved: ResolvedPreset) -> PresetBinding:
    if not isinstance(resolved, ResolvedPreset):
        raise TypeError("make_preset_binding expects a ResolvedPreset")
    return PresetBinding(
        alias=resolved.alias,
        target=resolved.target,
        queue=resolved.queue,
        environment=resolved.environment,
        locks=resolved.locks,
        lock_paths=resolved.lock_paths,
        binding_digest=resolved.binding_digest,
        lock_digest=resolved.lock_digest,
        parent_chain=resolved.parent_chain,
        definition_digest=resolved.definition_digest,
        provenance_digest=resolved.provenance_digest,
        ancestor_definition_digests=resolved.ancestor_definition_digests,
    )


# ---------------------------------------------------------------------------
# Strict v2 definition / grant parsing
# ---------------------------------------------------------------------------


_ALLOWED_DEFINITION_KEYS = frozenset(
    {"target", "inherits", "queue", "environment", "allocation", "slurm"}
)
_ALLOWED_ALLOCATION_KEYS = frozenset(
    {
        "nodes",
        "mode",
        "gpus-per-node",
        "cpus-per-node",
        "mem-per-node",
    }
)
_ALLOWED_SLURM_KEYS = frozenset({"sbatch"})
_ALLOWED_SBATCH_KEYS = frozenset({"time"})
_ALLOWED_GRANT_KEYS = frozenset({"max-jobs"})

_DEFINITION_HINTS = {
    "node": "hardware/node facts are not preset locks",
    "partition": "queue selection is locked by 'queue', not partition",
    "account": "account is site policy, not a preset lock",
    "qos": "qos is site policy, not a preset lock",
    "stage": "stage mappings are not preset locks",
    "stages": "stage mappings are not preset locks",
    "mapping": "stage mappings are not preset locks",
    "mappings": "stage mappings are not preset locks",
    "route": "routes are not preset locks",
    "routes": "routes are not preset locks",
    "pool": "pools are not preset locks",
    "resource-pool": "pools are not preset locks",
    "resource_pool": "pools are not preset locks",
    "ssh": "SSH settings are not preset locks",
    "host_key_sha256": "host keys are not preset locks",
    "host-key-sha256": "host keys are not preset locks",
    "image": "select a different environment for another image",
    "image-digest": "select a different environment for another image",
    "image_digest": "select a different environment for another image",
    "build-location": "build settings are not preset locks",
    "build_location": "build settings are not preset locks",
    "build-revision": "build settings are not preset locks",
    "build_revision": "build settings are not preset locks",
    "provision-env": "provisioning is not a preset lock",
    "provision_env": "provisioning is not a preset lock",
    "commands": "hook/command fields are not preset locks",
    "hooks": "hook fields are not preset locks",
    "root_mode": "runtime options are not preset locks",
    "root-mode": "runtime options are not preset locks",
    "clean-home": "runtime options are not preset locks",
    "clean_home": "runtime options are not preset locks",
    "runtime": "runtime options are not preset locks",
    "default-preset": "legacy preset selectors are not supported",
    "bindings": "legacy bindings are not supported",
    "preset": "preset tables are not allowed inside a preset definition",
    "presets": "preset tables are not allowed inside a preset definition",
    "wrap": "raw Slurm options are not preset locks",
    "gres": "raw GPU/gres options are not preset locks",
    "gpus": "use 'allocation.gpus-per-node'",
    "mem": "use 'allocation.mem-per-node'",
    "cpus-per-task": "use 'allocation.cpus-per-node'",
    "time": "use 'slurm.sbatch.time'",
    "output": "raw Slurm options are not preset locks",
}


def _unknown_leaf_paths(
    path: str, key: str, value: object
) -> list[str]:
    full = f"{path}.{key}" if path else str(key)
    if isinstance(value, Mapping) and value:
        nested: list[str] = []
        for child_key, child_value in value.items():
            nested.extend(
                _unknown_leaf_paths(full, str(child_key), child_value)
            )
        return nested
    return [full]


def _reject_unknown_keys(
    table: Mapping[object, object],
    allowed: frozenset[str],
    where: str,
    hints: Mapping[str, str] | None = None,
) -> None:
    from .config import ConfigError

    hints = hints or {}
    unknown = []
    for key in table:
        if isinstance(key, str) and key in allowed:
            continue
        unknown.append(key)
    if not unknown:
        return
    unknown.sort(key=lambda item: str(item))
    details: list[str] = []
    for key in unknown:
        key_text = str(key)
        value = table[key]
        if key_text == "limits":
            details.append(
                f"{where}.limits ('limits' is a queue ceiling, not a preset "
                "lock; queue ceilings belong to "
                "targets.<T>.queues.<Q>.limits)"
            )
            continue
        leaves = _unknown_leaf_paths(where, key_text, value)
        rendered = ", ".join(leaves)
        if "." in key_text:
            details.append(
                f"{rendered} (quoted literal dotted key is not a lock path; "
                "use nested TOML tables and keys)"
            )
        elif key_text.replace("_", "-") in allowed:
            details.append(
                f"{rendered} (use '{key_text.replace('_', '-')}')"
            )
        elif key_text in hints:
            details.append(f"{rendered} ({hints[key_text]})")
        else:
            details.append(rendered)
    raise ConfigError(
        f"{where} has unsupported key(s): {'; '.join(details)}"
    )


def _validate_leaf_name(
    value: object, *, where: str, what: str = "name"
) -> str:
    from .config import ConfigError, validate_target_name

    if not isinstance(value, str) or not value:
        raise ConfigError(f"{where} must be a non-empty {what} string")
    try:
        return validate_target_name(value)
    except ConfigError as exc:
        raise ConfigError(f"{where} is not a valid {what}") from exc


def _parse_leaf_value(path: PresetLeafPath, value: object, where: str) -> PresetScalar:
    return PRESET_LEAF_REGISTRY[path].parse(value, where)


def parse_preset_definitions_v2(
    raw_presets: object,
    *,
    real_target_names: frozenset[str],
) -> Mapping[str, PresetDefinition]:
    """Strictly parse ``[presets.<alias>]`` v2 definition tables.

    Rejects unknown/forbidden keys at every depth (including ``limits`` and
    quoted literal dotted keys), bad types/names, missing/duplicate
    ``target``/``inherits``, bad leaf values and aliases colliding with real
    target selector names.  Forward parent references are allowed and resolved
    later by :func:`resolve_preset_definitions`.
    """
    from .config import ConfigError

    if raw_presets is None:
        return MappingProxyType({})
    if not isinstance(raw_presets, Mapping):
        raise ConfigError("[presets] must be a table")
    if not raw_presets:
        return MappingProxyType({})

    real_targets = frozenset(str(name) for name in (real_target_names or ()))

    # Validate alias key grammar up front, without splitting literal dots.
    parsed_tables: dict[str, object] = {}
    for raw_alias in raw_presets:
        if not isinstance(raw_alias, str) or not raw_alias:
            raise ConfigError(
                "presets: preset alias key must be a non-empty string"
            )
        alias = _validate_leaf_name(
            raw_alias,
            where=f"presets.{raw_alias}",
            what="preset alias",
        )
        if alias in parsed_tables:
            raise ConfigError(
                f"presets.{alias}: duplicate preset definition"
            )
        parsed_tables[alias] = raw_presets[raw_alias]

    aliases = frozenset(parsed_tables)
    definitions: dict[str, PresetDefinition] = {}
    for alias in sorted(parsed_tables):
        table = parsed_tables[alias]
        where = f"presets.{alias}"
        if not isinstance(table, Mapping):
            raise ConfigError(f"[{where}] must be a table")
        _reject_unknown_keys(
            table, _ALLOWED_DEFINITION_KEYS, where, _DEFINITION_HINTS
        )

        has_target = "target" in table
        has_inherits = "inherits" in table
        if has_target and has_inherits:
            raise ConfigError(
                f"{where}: 'target' and 'inherits' are mutually exclusive"
            )
        if not has_target and not has_inherits:
            raise ConfigError(
                f"{where}: definition must set exactly one of 'target' or "
                "'inherits'"
            )

        target: str | None = None
        inherits: str | None = None
        if has_target:
            target = str(
                _parse_leaf_value(
                    "target", table["target"], f"{where}.target"
                )
            )
        if has_inherits:
            raw_inherits = table["inherits"]
            if not isinstance(raw_inherits, str) or not raw_inherits:
                raise ConfigError(
                    f"{where}.inherits must be a non-empty preset alias string"
                )
            inherits = _validate_leaf_name(
                raw_inherits,
                where=f"{where}.inherits",
                what="preset alias",
            )

        explicit_locks: dict[str, PresetScalar] = {}
        if "queue" in table:
            explicit_locks["queue"] = _parse_leaf_value(
                "queue", table["queue"], f"{where}.queue"
            )
        if "environment" in table:
            explicit_locks["environment"] = _parse_leaf_value(
                "environment", table["environment"], f"{where}.environment"
            )
        if "allocation" in table:
            allocation_table = table["allocation"]
            alloc_where = f"{where}.allocation"
            if not isinstance(allocation_table, Mapping):
                raise ConfigError(f"[{alloc_where}] must be a table")
            _reject_unknown_keys(
                allocation_table,
                _ALLOWED_ALLOCATION_KEYS,
                alloc_where,
                _DEFINITION_HINTS,
            )
            for key in sorted(allocation_table, key=str):
                path = f"allocation.{key}"
                explicit_locks[path] = _parse_leaf_value(
                    path,  # type: ignore[arg-type]
                    allocation_table[key],
                    f"{alloc_where}.{key}",
                )
        if "slurm" in table:
            slurm_table = table["slurm"]
            slurm_where = f"{where}.slurm"
            if not isinstance(slurm_table, Mapping):
                raise ConfigError(f"[{slurm_where}] must be a table")
            _reject_unknown_keys(
                slurm_table, _ALLOWED_SLURM_KEYS, slurm_where, _DEFINITION_HINTS
            )
            if "sbatch" in slurm_table:
                sbatch_table = slurm_table["sbatch"]
                sbatch_where = f"{slurm_where}.sbatch"
                if not isinstance(sbatch_table, Mapping):
                    raise ConfigError(f"[{sbatch_where}] must be a table")
                _reject_unknown_keys(
                    sbatch_table,
                    _ALLOWED_SBATCH_KEYS,
                    sbatch_where,
                    _DEFINITION_HINTS,
                )
                if "time" in sbatch_table:
                    explicit_locks["slurm.sbatch.time"] = _parse_leaf_value(
                        "slurm.sbatch.time",
                        sbatch_table["time"],
                        f"{sbatch_where}.time",
                    )

        definitions[alias] = PresetDefinition(
            alias=alias,
            target=target,
            inherits=inherits,
            explicit_locks=MappingProxyType(explicit_locks),
            source_path=where,
        )

    # Alias collisions use equality only; literal dots are never split.
    for alias in sorted(definitions):
        if alias in real_targets:
            raise ConfigError(
                f"presets.{alias}: preset alias collides with a configured "
                "target/environment selector name"
            )
    # Target references must name a real physical target, never an alias.
    for alias in sorted(definitions):
        definition = definitions[alias]
        if definition.target is None:
            continue
        target = definition.target
        if target in aliases:
            raise ConfigError(
                f"presets.{alias}.target: target must be a real target, not "
                "a preset alias"
            )
        if target not in real_targets:
            raise ConfigError(
                f"presets.{alias}.target references unknown target {target!r}"
            )
    return MappingProxyType(
        {alias: definitions[alias] for alias in sorted(definitions)}
    )


def _access_queue_map(entry: object) -> Mapping[str, object] | None:
    if isinstance(entry, Mapping):
        queues = entry.get("queues")
        return queues if isinstance(queues, Mapping) else None
    queues = getattr(entry, "queues", None)
    return queues if isinstance(queues, Mapping) else None


def _queue_entry_attr(entry: object, name: str, default: object = None) -> object:
    if isinstance(entry, Mapping):
        if name in entry:
            return entry[name]
        alternate = name.replace("_", "-")
        if alternate in entry:
            return entry[alternate]
        return default
    return getattr(entry, name, default)


def _parse_positive_count(value: object, where: str) -> int:
    from .config import ConfigError, MAX_POLICY_COUNT

    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"{where} must be a positive integer")
    if value <= 0:
        raise ConfigError(f"{where} must be a positive integer")
    if value > MAX_POLICY_COUNT:
        raise ConfigError(f"{where} is out of range")
    return value


def _fixed_pair_direct_conflict(
    access_entry: object,
    resolved: ResolvedPreset,
    *,
    target_ceiling: int,
) -> bool:
    """Whether an explicit direct queue entry contradicts a fixed alias pair.

    Returns ``True`` when the fixed pair violates an explicit direct queue
    entry for the same queue (missing environment or non-positive effective
    queue/target budget).  A missing direct queue entry never vetoes a fixed
    alias grant.
    """
    if not resolved.is_fixed_pair:
        return False
    queues = _access_queue_map(access_entry)
    if queues is None or resolved.queue not in queues:
        return False
    queue_entry = queues[resolved.queue]
    environments = _queue_entry_attr(queue_entry, "environments", ()) or ()
    if isinstance(environments, str) or resolved.environment not in environments:
        return True
    raw_max = _queue_entry_attr(queue_entry, "max_jobs", None)
    if raw_max is None:
        effective = target_ceiling
    elif isinstance(raw_max, bool) or not isinstance(raw_max, int) or raw_max < 0:
        return True
    else:
        effective = min(raw_max, target_ceiling)
    return effective <= 0


def parse_client_preset_grants_v2(
    client_id: str,
    raw_presets: object,
    definitions: Mapping[str, PresetDefinition],
    *,
    target_access: Mapping[str, object],
    effective_target_max_jobs: Callable[[str], int],
) -> Mapping[str, PresetGrant]:
    """Strictly parse ``[clients.<id>.presets.<alias>]`` grant tables.

    Each grant table is closed to mandatory positive integer ``max-jobs``.
    The alias must exist, the client must have an explicit physical budget
    anchor ``access.<target>``, and ``max-jobs`` may not exceed the effective
    target ceiling.  A fixed alias pair must not contradict an explicit direct
    queue entry for the same queue.
    """
    from .config import ConfigError, MAX_POLICY_COUNT

    if raw_presets is None:
        return MappingProxyType({})
    if not isinstance(raw_presets, Mapping):
        raise ConfigError(f"[clients.{client_id}.presets] must be a table")
    if not raw_presets:
        return MappingProxyType({})
    if not isinstance(definitions, Mapping):
        raise ConfigError("preset definitions must be a mapping")

    parsed_grants: dict[str, PresetGrant] = {}
    resolved_definitions: Mapping[str, ResolvedPreset] | None = None

    for raw_alias in sorted(raw_presets, key=str):
        if not isinstance(raw_alias, str) or not raw_alias:
            raise ConfigError(
                f"clients.{client_id}.presets: alias key must be a non-empty "
                "string"
            )
        alias = _validate_leaf_name(
            raw_alias,
            where=f"clients.{client_id}.presets.{raw_alias}",
            what="preset alias",
        )
        where = f"clients.{client_id}.presets.{alias}"
        table = raw_presets[raw_alias]
        if not isinstance(table, Mapping):
            raise ConfigError(f"[{where}] must be a table")
        _reject_unknown_keys(table, _ALLOWED_GRANT_KEYS, where, _DEFINITION_HINTS)
        if "max-jobs" not in table:
            raise ConfigError(f"{where}.max-jobs is required")
        max_jobs = _parse_positive_count(table["max-jobs"], f"{where}.max-jobs")
        if max_jobs > MAX_POLICY_COUNT:  # pragma: no cover - defensive
            raise ConfigError(f"{where}.max-jobs is out of range")
        if alias not in definitions:
            raise ConfigError(f"{where} references unknown preset alias")
        if resolved_definitions is None:
            resolved_definitions = resolve_preset_definitions(definitions)
        resolved = resolved_definitions[alias]
        target = resolved.target

        if not isinstance(target_access, Mapping) or target not in target_access:
            raise ConfigError(
                f"{where} requires an explicit physical budget anchor "
                f"[clients.{client_id}.access.{target}]"
            )
        access_entry = target_access[target]
        if access_entry is None:
            raise ConfigError(
                f"{where} requires an explicit physical budget anchor "
                f"[clients.{client_id}.access.{target}]"
            )
        ceiling = effective_target_max_jobs(target)
        if isinstance(ceiling, bool) or not isinstance(ceiling, int) or ceiling < 0:
            raise ConfigError(
                f"{where}.max-jobs cannot use the target budget ceiling"
            )
        if ceiling <= 0 or max_jobs > ceiling:
            raise ConfigError(
                f"{where}.max-jobs exceeds the client's effective target "
                "max-jobs budget"
            )
        if _fixed_pair_direct_conflict(
            access_entry, resolved, target_ceiling=ceiling
        ):
            raise ConfigError(
                f"{where}: fixed alias pair contradicts the explicit direct "
                f"queue grant at clients.{client_id}.access.{target}.queues."
                f"{resolved.queue}"
            )
        parsed_grants[alias] = PresetGrant(
            client_id=client_id,
            alias=alias,
            max_jobs=max_jobs,
            source_path=where,
        )

    return MappingProxyType(
        {alias: parsed_grants[alias] for alias in sorted(parsed_grants)}
    )


# ---------------------------------------------------------------------------
# Single-parent inheritance resolution
# ---------------------------------------------------------------------------


def _validate_def_graph_node(
    alias: str, definition: PresetDefinition, definitions: Mapping[str, PresetDefinition]
) -> PresetDefinition:
    from .config import ConfigError

    if not isinstance(definition, PresetDefinition):
        raise ConfigError(f"presets.{alias}: definition is not a PresetDefinition")
    if definition.alias != alias:
        raise ConfigError(
            f"presets.{alias}: definition alias does not match its map key"
        )
    has_target = definition.target is not None
    has_inherits = definition.inherits is not None
    if has_target and has_inherits:
        raise ConfigError(
            f"presets.{alias}: 'target' and 'inherits' are mutually exclusive"
        )
    if not has_target and not has_inherits:
        raise ConfigError(
            f"presets.{alias}: definition must set exactly one of 'target' "
            "or 'inherits'"
        )
    if has_target:
        _validate_leaf_name(
            definition.target,
            where=f"presets.{alias}.target",
            what="target",
        )
    if has_inherits:
        _validate_leaf_name(
            definition.inherits,
            where=f"presets.{alias}.inherits",
            what="preset alias",
        )
        if definition.inherits not in definitions:
            raise ConfigError(
                f"presets.{alias}.inherits references unknown preset alias"
            )
    return definition


def _resolved_payloads(
    *,
    alias: str,
    target: str,
    queue: str | None,
    environment: str | None,
    locks: Mapping[str, PresetScalar],
    parent_chain: tuple[str, ...],
    ancestor_definition_digests: tuple[str, ...],
    definition_digest: str,
) -> tuple[str, str, str]:
    canonical_locks = _canonical_lock_map(locks)
    binding_payload = {
        "schema": PRESET_SCHEMA_VERSION,
        "alias": alias,
        "target": target,
        "queue": queue,
        "environment": environment,
        "locks": canonical_locks,
        "parent_chain": list(parent_chain),
        "ancestor_definition_digests": list(ancestor_definition_digests),
    }
    binding_digest = canonical_digest(binding_payload)
    provenance_payload = {
        "schema": PRESET_SCHEMA_VERSION,
        "alias": alias,
        "target": target,
        "queue": queue,
        "environment": environment,
        "locks": canonical_locks,
        "parent_chain": list(parent_chain),
        "ancestor_definition_digests": list(ancestor_definition_digests),
        "definition_digest": definition_digest,
    }
    provenance_digest = canonical_digest(provenance_payload)
    lock_digest = lock_digest_for(locks)
    return provenance_digest, binding_digest, lock_digest


def resolve_preset_definitions(
    definitions: Mapping[str, PresetDefinition],
) -> Mapping[str, ResolvedPreset]:
    """Resolve the single-parent preset graph into canonical resolved presets.

    Forward references are allowed.  Enforces one ``target`` or ``inherits``,
    immutable root target, explicit environment replacement on a queue change,
    environment requiring a fixed queue, cycle detection and a maximum chain
    depth of :data:`PRESET_MAX_INHERITANCE_DEPTH` definitions inclusive.
    """
    from .config import ConfigError

    if not isinstance(definitions, Mapping):
        raise ConfigError("preset definitions must be a mapping")

    resolved_cache: dict[str, ResolvedPreset] = {}

    def resolve_one(alias: str, stack: list[str]) -> ResolvedPreset:
        if alias in stack:
            cycle_start = stack.index(alias)
            cycle_chain = stack[cycle_start:] + [alias]
            raise ConfigError(
                f"presets.{alias}.inherits: preset inheritance cycle: "
                + " -> ".join(cycle_chain)
            )
        cached = resolved_cache.get(alias)
        if cached is not None:
            return cached
        if len(stack) >= PRESET_MAX_INHERITANCE_DEPTH:
            chain = tuple(stack) + (alias,)
            raise ConfigError(
                f"presets.{alias}.inherits: preset inheritance depth "
                f"{len(chain)} exceeds maximum "
                f"{PRESET_MAX_INHERITANCE_DEPTH}"
            )
        if alias not in definitions:
            raise ConfigError(f"presets.{alias} definition is missing")
        definition = _validate_def_graph_node(
            alias, definitions[alias], definitions
        )
        stack.append(alias)
        try:
            parent: ResolvedPreset | None = None
            if definition.inherits is not None:
                parent = resolve_one(definition.inherits, stack)
            if parent is None:
                target = definition.target
                if target is None:  # pragma: no cover - validated above
                    raise ConfigError(
                        f"presets.{alias}.target is required on a root preset"
                    )
                parent_locks: Mapping[str, PresetScalar] = {}
                parent_queue: str | None = None
                parent_environment: str | None = None
                parent_chain: tuple[str, ...] = ()
                ancestor_digests: tuple[str, ...] = ()
            else:
                target = parent.target
                parent_locks = parent.locks
                parent_queue = parent.queue
                parent_environment = parent.environment
                parent_chain = parent.parent_chain
                ancestor_digests = parent.ancestor_definition_digests
                if definition.target is not None:  # validated above, defensive
                    raise ConfigError(
                        f"presets.{alias}: 'target' is immutable in descendants"
                    )

            merged: dict[str, PresetScalar] = dict(parent_locks)
            merged.update(dict(definition.explicit_locks))

            child_explicit = definition.explicit_locks
            if parent is not None:
                effective_queue = merged.get("queue")
                if effective_queue != parent_queue:
                    if (
                        "environment" not in child_explicit
                        and parent_environment is not None
                    ):
                        raise ConfigError(
                            f"presets.{alias}.environment: changing queue "
                            "requires an explicit environment replacement"
                        )
                    if "environment" not in child_explicit:
                        # No inherited environment is carried across a queue
                        # change.  parent_environment is None here, so no
                        # inherited environment lock exists in merged.
                        pass

            queue_value = merged.get("queue")
            environment_value = merged.get("environment")
            queue = str(queue_value) if queue_value is not None else None
            environment = (
                str(environment_value)
                if environment_value is not None
                else None
            )
            if environment is not None and queue is None:
                raise ConfigError(
                    f"presets.{alias}.environment requires a fixed queue"
                )

            chain = parent_chain + (alias,)
            if len(chain) > PRESET_MAX_INHERITANCE_DEPTH:
                raise ConfigError(
                    f"presets.{alias}.inherits: preset inheritance depth "
                    f"{len(chain)} exceeds maximum "
                    f"{PRESET_MAX_INHERITANCE_DEPTH}"
                )
            ancestors = ancestor_digests + (definition.definition_digest,)
            request_locks = {
                path: value
                for path, value in merged.items()
                if path in PRESET_REQUEST_LOCK_PATHS
            }
            lock_paths = tuple(sorted(merged))
            definition_digest = definition.definition_digest
            provenance_digest, binding_digest, lock_digest = _resolved_payloads(
                alias=alias,
                target=target,
                queue=queue,
                environment=environment,
                locks=merged,
                parent_chain=chain,
                ancestor_definition_digests=ancestors,
                definition_digest=definition_digest,
            )
            resolved = ResolvedPreset(
                alias=alias,
                target=target,
                queue=queue,
                environment=environment,
                locks=MappingProxyType(merged),
                request_locks=MappingProxyType(request_locks),
                lock_paths=lock_paths,
                parent_chain=chain,
                definition_digest=definition_digest,
                provenance_digest=provenance_digest,
                binding_digest=binding_digest,
                lock_digest=lock_digest,
                ancestor_definition_digests=ancestors,
            )
            resolved_cache[alias] = resolved
            return resolved
        finally:
            stack.pop()

    ordered = sorted(definitions, key=str)
    for alias in ordered:
        resolve_one(alias, [])
    return MappingProxyType(
        {alias: resolved_cache[alias] for alias in sorted(resolved_cache)}
    )


# ---------------------------------------------------------------------------
# Policy-level structural/reference/candidate validation and frozen policy
# ---------------------------------------------------------------------------


def _resolved_canonical_payload(resolved: ResolvedPreset) -> dict[str, object]:
    return {
        "alias": resolved.alias,
        "target": resolved.target,
        "queue": resolved.queue,
        "environment": resolved.environment,
        "locks": _canonical_lock_map(resolved.locks),
        "request_locks": _canonical_lock_map(resolved.request_locks),
        "lock_paths": list(resolved.lock_paths),
        "parent_chain": list(resolved.parent_chain),
        "ancestor_definition_digests": list(
            resolved.ancestor_definition_digests
        ),
        "definition_digest": resolved.definition_digest,
        "provenance_digest": resolved.provenance_digest,
        "binding_digest": resolved.binding_digest,
        "lock_digest": resolved.lock_digest,
    }


def _access_ceiling(access_entry: object) -> int:
    from .config import ConfigError, MAX_POLICY_COUNT

    raw = _queue_entry_attr(access_entry, "max_jobs", None)
    if raw is None:
        # Existing v2 loader semantics: anchor without max-jobs defaults to 1.
        return 1
    if isinstance(raw, bool) or not isinstance(raw, int) or raw < 0:
        raise ConfigError("client target access max-jobs is not valid")
    if raw > MAX_POLICY_COUNT:
        raise ConfigError("client target access max-jobs is out of range")
    return raw


def _authorized_open_pairs(
    access_entry: object,
    definition_candidates: Sequence[tuple[str, str]],
    resolved: ResolvedPreset,
    *,
    target_ceiling: int,
) -> tuple[tuple[str, str], ...]:
    queues = _access_queue_map(access_entry) or {}
    candidate_set = set(definition_candidates)
    authorized: list[tuple[str, str]] = []
    for queue_name in sorted(queues, key=str):
        if resolved.queue is not None and queue_name != resolved.queue:
            continue
        queue_entry = queues[queue_name]
        raw_max = _queue_entry_attr(queue_entry, "max_jobs", None)
        if raw_max is None:
            effective_queue_max = target_ceiling
        elif (
            isinstance(raw_max, bool)
            or not isinstance(raw_max, int)
            or raw_max < 0
        ):
            continue
        else:
            effective_queue_max = min(raw_max, target_ceiling)
        if effective_queue_max <= 0:
            continue
        environments = _queue_entry_attr(queue_entry, "environments", ()) or ()
        if isinstance(environments, str):
            continue
        for environment_name in sorted(environments, key=str):
            if (
                resolved.environment is not None
                and environment_name != resolved.environment
            ):
                continue
            pair = (queue_name, environment_name)
            if pair in candidate_set and pair not in authorized:
                authorized.append(pair)
    return tuple(sorted(authorized))


def _discovery_anchor_ok(
    snapshot: Any, client_id: str, target: str, grant: PresetGrant
) -> bool:
    try:
        clients = getattr(snapshot, "clients", {})
        client_policy = clients.get(client_id) if isinstance(clients, Mapping) else None
        access_map = getattr(client_policy, "access", None)
        if not isinstance(access_map, Mapping) or target not in access_map:
            return False
        access_entry = access_map[target]
        if access_entry is None:
            return False
        if (
            isinstance(grant.max_jobs, bool)
            or not isinstance(grant.max_jobs, int)
            or grant.max_jobs <= 0
        ):
            return False
        ceiling = _access_ceiling(access_entry)
        return ceiling > 0 and grant.max_jobs <= ceiling
    except Exception:
        return False


def _discovery_choices(
    snapshot: Any,
    client_id: str,
    resolved: ResolvedPreset,
    *,
    grant: PresetGrant,
    candidates: Sequence[tuple[str, str]] | None = None,
) -> tuple[tuple[str, str], ...]:
    try:
        targets = getattr(snapshot, "targets", {})
        clients = getattr(snapshot, "clients", {})
        target_policy = targets.get(resolved.target) if isinstance(targets, Mapping) else None
        client_policy = clients.get(client_id) if isinstance(clients, Mapping) else None
        access_map = getattr(client_policy, "access", None)
        if (
            target_policy is None
            or not isinstance(access_map, Mapping)
            or resolved.target not in access_map
        ):
            return ()
        access_entry = access_map[resolved.target]
        ceiling = _access_ceiling(access_entry)
        if ceiling <= 0 or grant.max_jobs <= 0:
            return ()
        queues = getattr(target_policy, "queues", {}) or {}
        candidate_set = set(candidates) if candidates is not None else None
        if resolved.is_fixed_pair:
            if resolved.queue not in queues:
                return ()
            if (
                candidate_set is not None
                and (resolved.queue, resolved.environment) not in candidate_set
            ):
                return ()
            profile = queues[resolved.queue]
            environments = getattr(profile, "environments", None)
            if not isinstance(environments, Mapping) or resolved.environment not in environments:
                return ()
            queue_map = _access_queue_map(access_entry)
            if queue_map is not None and resolved.queue in queue_map:
                queue_entry = queue_map[resolved.queue]
                envs = _queue_entry_attr(queue_entry, "environments", ()) or ()
                raw_max = _queue_entry_attr(queue_entry, "max_jobs", None)
                if raw_max is None:
                    effective_queue_max = ceiling
                elif (
                    isinstance(raw_max, bool)
                    or not isinstance(raw_max, int)
                    or raw_max < 0
                ):
                    return ()
                else:
                    effective_queue_max = min(raw_max, ceiling)
                if (
                    isinstance(envs, str)
                    or resolved.environment not in envs
                    or effective_queue_max <= 0
                ):
                    return ()
            return ((resolved.queue, resolved.environment),)
        queue_map = _access_queue_map(access_entry) or {}
        pairs: list[tuple[str, str]] = []
        for queue_name in sorted(queue_map, key=str):
            if resolved.queue is not None and queue_name != resolved.queue:
                continue
            profile = queues.get(queue_name)
            environment_map = getattr(profile, "environments", None)
            if not isinstance(environment_map, Mapping):
                continue
            queue_entry = queue_map[queue_name]
            raw_max = _queue_entry_attr(queue_entry, "max_jobs", None)
            if raw_max is None:
                effective_queue_max = ceiling
            elif (
                isinstance(raw_max, bool)
                or not isinstance(raw_max, int)
                or raw_max < 0
            ):
                continue
            else:
                effective_queue_max = min(raw_max, ceiling)
            if effective_queue_max <= 0:
                continue
            envs = _queue_entry_attr(queue_entry, "environments", ()) or ()
            if isinstance(envs, str):
                continue
            for environment_name in sorted(envs, key=str):
                if (
                    resolved.environment is not None
                    and environment_name != resolved.environment
                ):
                    continue
                if environment_name not in environment_map:
                    continue
                pair = (queue_name, environment_name)
                if candidate_set is not None and pair not in candidate_set:
                    continue
                if pair not in pairs:
                    pairs.append(pair)
        return tuple(sorted(pairs))
    except Exception:
        # Discovery is non-enumerating on partial snapshots; the policy itself
        # validated candidates at load time.
        return ()


@dataclass(frozen=True)
class ResolvedPresetPolicy:
    definitions: Mapping[str, ResolvedPreset]
    grants: Mapping[tuple[str, str], PresetGrant]
    revision: str = ""
    # Validated (queue, environment) candidate pairs per alias, computed once
    # at load time.  Absent aliases (hand-built policies) fall back to the
    # structural direct-grant intersection for backwards compatibility.
    candidates: Mapping[str, tuple[tuple[str, str], ...]] = field(
        default_factory=dict
    )

    def __post_init__(self) -> None:
        defs = dict(self.definitions or {})
        grants = dict(self.grants or {})
        candidates: dict[str, tuple[tuple[str, str], ...]] = {}
        raw_candidates = self.candidates or {}
        if isinstance(raw_candidates, Mapping):
            for alias in sorted(raw_candidates, key=str):
                pairs = raw_candidates[alias]
                if not isinstance(pairs, Sequence) or isinstance(pairs, str):
                    continue
                candidates[str(alias)] = tuple(
                    sorted(
                        {
                            (str(pair[0]), str(pair[1]))
                            for pair in pairs
                            if isinstance(pair, Sequence)
                            and not isinstance(pair, str)
                            and len(pair) == 2
                        }
                    )
                )
        object.__setattr__(
            self,
            "candidates",
            MappingProxyType(candidates),
        )
        object.__setattr__(
            self,
            "definitions",
            MappingProxyType({key: defs[key] for key in sorted(defs, key=str)}),
        )
        object.__setattr__(
            self,
            "grants",
            MappingProxyType(
                {
                    key: grants[key]
                    for key in sorted(
                        grants,
                        key=lambda item: (str(item[0]), str(item[1])),
                    )
                }
            ),
        )
        if not self.revision:
            object.__setattr__(
                self, "revision", canonical_digest(self.canonical_payload())
            )

    @classmethod
    def empty(cls) -> "ResolvedPresetPolicy":
        return cls(
            definitions=MappingProxyType({}),
            grants=MappingProxyType({}),
            revision="",
        )

    def granted_for(self, client_id: str) -> tuple[ResolvedPreset, ...]:
        aliases = sorted(
            alias
            for (grant_client, alias) in self.grants
            if grant_client == client_id and alias in self.definitions
        )
        return tuple(self.definitions[alias] for alias in aliases)

    def get_grant(self, client_id: str, alias: str) -> PresetGrant | None:
        return self.grants.get((client_id, alias))

    def candidates_for(
        self, alias: str
    ) -> tuple[tuple[str, str], ...] | None:
        return self.candidates.get(alias)

    def canonical_payload(self) -> Mapping[str, object]:
        definitions_payload = {
            alias: _resolved_canonical_payload(self.definitions[alias])
            for alias in sorted(self.definitions, key=str)
        }
        grant_keys = sorted(self.grants, key=lambda item: (str(item[0]), str(item[1])))
        grants_payload = []
        for key in grant_keys:
            grant = self.grants[key]
            grants_payload.append(
                {
                    "client_id": grant.client_id,
                    "alias": grant.alias,
                    "max_jobs": grant.max_jobs,
                }
            )
        return {
            "schema": PRESET_SCHEMA_VERSION,
            "definitions": definitions_payload,
            "grants": grants_payload,
        }

    def discovery_for(
        self, snapshot: Any, client_id: str, target: str
    ) -> Mapping[str, object]:
        result: dict[str, object] = {}
        grant_keys = sorted(
            (
                key
                for key in self.grants
                if key[0] == client_id
            ),
            key=lambda item: (str(item[0]), str(item[1])),
        )
        for key in grant_keys:
            grant = self.grants[key]
            resolved = self.definitions.get(grant.alias)
            if resolved is None or resolved.target != target:
                continue
            if not _discovery_anchor_ok(
                snapshot, client_id, resolved.target, grant
            ):
                continue
            choices = _discovery_choices(
                snapshot,
                client_id,
                resolved,
                grant=grant,
                candidates=self.candidates_for(grant.alias),
            )
            result[grant.alias] = {
                "alias": grant.alias,
                "target": resolved.target,
                "queue": resolved.queue,
                "environment": resolved.environment,
                "fixed_pair": resolved.is_fixed_pair,
                "locks": dict(_canonical_lock_map(resolved.locks)),
                "lock_paths": list(resolved.lock_paths),
                "max_jobs": grant.max_jobs,
                "binding_digest": resolved.binding_digest,
                "lock_digest": resolved.lock_digest,
                "permitted_choices": [
                    {"queue": queue, "environment": environment}
                    for queue, environment in choices
                ],
                "runnable": bool(choices),
                "can_submit": bool(choices) and grant.max_jobs > 0,
            }
        return MappingProxyType(result)


PresetPolicy = ResolvedPresetPolicy


def _wrap_policy_error(alias: str, exc: Exception) -> Exception:
    from .config import ConfigError

    path = f"presets.{alias}"
    message = str(exc) or "preset candidate is not valid"
    return ConfigError(f"{path}: {message}")


def _validate_preset_candidate(
    snapshot: Any,
    *,
    alias: str,
    target_config: Any,
    target_policy: Any,
    resolved: ResolvedPreset,
    queue_name: str,
    environment_name: str,
) -> None:
    from . import allocation as allocation_module
    from . import slurm_policy as sp
    from .config import ConfigError, MAX_POLICY_MINUTES, MULTI_NODE_MODES

    queues = getattr(target_policy, "queues", {}) or {}
    profile = queues.get(queue_name)
    if profile is None:
        raise ConfigError(f"presets.{alias}.queue references unknown queue")
    if isinstance(profile, sp.StubQueue):
        raise ConfigError(
            f"presets.{alias}.queue references a discovery-only stub queue"
        )
    if not isinstance(profile, sp.QueueProfile):
        raise ConfigError(f"presets.{alias}.queue is not a runnable queue")
    environment = profile.environments.get(environment_name)
    if environment is None:
        raise ConfigError(
            f"presets.{alias}.environment references unknown environment "
            "in the fixed queue"
        )

    locks = dict(resolved.request_locks)
    overrides: dict[str, object] = {}
    nodes_lock = locks.get("allocation.nodes")
    mode_lock = locks.get("allocation.mode")
    gpus_lock = locks.get("allocation.gpus-per-node")
    cpus_lock = locks.get("allocation.cpus-per-node")
    mem_lock = locks.get("allocation.mem-per-node")
    time_lock = locks.get("slurm.sbatch.time")

    effective_max_nodes = sp._effective_max_nodes(profile)
    if nodes_lock is not None and int(nodes_lock) > effective_max_nodes:
        raise ConfigError(
            f"presets.{alias}.allocation.nodes exceeds the effective queue "
            "node bound"
        )
    if gpus_lock is not None:
        if int(gpus_lock) > profile.max_gpus_per_node:
            raise ConfigError(
                f"presets.{alias}.allocation.gpus-per-node exceeds the "
                "queue bound"
            )
        if int(gpus_lock) > profile.node.gpus:
            raise ConfigError(
                f"presets.{alias}.allocation.gpus-per-node exceeds the "
                "node shape"
            )
    if cpus_lock is not None:
        if int(cpus_lock) > profile.max_cpus_per_node:
            raise ConfigError(
                f"presets.{alias}.allocation.cpus-per-node exceeds the "
                "queue bound"
            )
        if int(cpus_lock) > profile.node.cpus:
            raise ConfigError(
                f"presets.{alias}.allocation.cpus-per-node exceeds the "
                "node shape"
            )
    if mem_lock is not None:
        if int(mem_lock) > profile.max_mem_mib_per_node:
            raise ConfigError(
                f"presets.{alias}.allocation.mem-per-node exceeds the "
                "queue bound"
            )
        if int(mem_lock) > profile.node.memory_mib:
            raise ConfigError(
                f"presets.{alias}.allocation.mem-per-node exceeds the "
                "node shape"
            )
    if time_lock is not None:
        if int(time_lock) > profile.max_time_minutes or int(time_lock) > MAX_POLICY_MINUTES:
            raise ConfigError(
                f"presets.{alias}.slurm.sbatch.time exceeds the permitted "
                "queue bounds"
            )

    if nodes_lock is not None:
        overrides["nodes"] = int(nodes_lock)
    if mode_lock is not None:
        overrides["mode"] = str(mode_lock)
    if gpus_lock is not None and int(gpus_lock) != 0:
        overrides["gpus-per-node"] = int(gpus_lock)
    if cpus_lock is not None:
        overrides["cpus-per-node"] = int(cpus_lock)
    if mem_lock is not None:
        overrides["mem-per-node"] = int(mem_lock)
    requested_minutes = int(time_lock) if time_lock is not None else None

    if mode_lock is not None:
        tentative_nodes = (
            int(nodes_lock)
            if nodes_lock is not None
            else (
                environment.nodes
                if isinstance(environment.nodes, int)
                and not isinstance(environment.nodes, bool)
                and environment.nodes > 0
                else 1
            )
        )
        configured_mode = (
            (profile.allocation.single_node or "gpu-proportional")
            if tentative_nodes == 1
            else (profile.allocation.multi_node or "full")
        )
        if str(mode_lock) != configured_mode:
            raise ConfigError(
                f"presets.{alias}.allocation.mode: mode changes are not "
                "permitted on a named queue"
            )
        if tentative_nodes > 1 and str(mode_lock) not in MULTI_NODE_MODES:
            raise ConfigError(
                f"presets.{alias}.allocation.mode is not allowed for "
                "multiple nodes"
            )

    try:
        fields = sp._canonical_environment_fields(
            target_config,
            profile,
            environment,
            explicit_overrides=overrides,
            requested_minutes=requested_minutes,
            request_root_mode=None,
        )
    except (sp.PolicyError, ConfigError) as exc:
        message = str(exc).lower()
        path = f"presets.{alias}"
        if time_lock is not None and (
            "duration" in message or "walltime" in message or "time" in message
        ):
            path = f"presets.{alias}.slurm.sbatch.time"
        elif gpus_lock is not None and ("gpu" in message or "gres" in message):
            path = f"presets.{alias}.allocation.gpus-per-node"
        elif cpus_lock is not None and "cpu" in message:
            path = f"presets.{alias}.allocation.cpus-per-node"
        elif mem_lock is not None and "mem" in message:
            path = f"presets.{alias}.allocation.mem-per-node"
        elif mode_lock is not None and (
            "mode" in message
            or "exclusive" in message
            or "full" in message
            or "multi-node" in message
            or "partial" in message
        ):
            path = f"presets.{alias}.allocation.mode"
        elif nodes_lock is not None and "node" in message:
            path = f"presets.{alias}.allocation.nodes"
        raise ConfigError(f"{path}: {exc}") from exc

    resources = fields["resources"]
    nodes = resources.nodes
    if nodes_lock is not None and nodes != int(nodes_lock):
        raise ConfigError(
            f"presets.{alias}.allocation.nodes: resolved plan does not "
            "match the locked node count"
        )
    for lock_value, attr, path in (
        (gpus_lock, "gpus", "allocation.gpus-per-node"),
        (cpus_lock, "cpus", "allocation.cpus-per-node"),
        (mem_lock, "memory_mib", "allocation.mem-per-node"),
    ):
        if lock_value is None:
            continue
        if nodes <= 0 or getattr(resources, attr) % nodes != 0:
            raise ConfigError(
                f"presets.{alias}.{path}: resolved plan does not prove a "
                "uniform per-node shape"
            )
        per_node = getattr(resources, attr) // nodes
        if per_node != int(lock_value):
            raise ConfigError(
                f"presets.{alias}.{path}: resolved plan does not match the "
                "locked per-node value"
            )
    if mode_lock is not None and fields["allocation_mode"] != str(mode_lock):
        raise ConfigError(
            f"presets.{alias}.allocation.mode: resolved plan does not match "
            "the locked mode"
        )
    if time_lock is not None and fields["walltime_minutes"] != int(time_lock):
        raise ConfigError(
            f"presets.{alias}.slurm.sbatch.time: resolved plan does not "
            "match the locked walltime"
        )
    if gpus_lock is not None and int(gpus_lock) == 0:
        if resources.nodes <= 0 or resources.gpus != 0:
            raise ConfigError(
                f"presets.{alias}.allocation.gpus-per-node: zero GPU lock "
                "requires a CPU-only final plan"
            )
        try:
            sbatch_args, srun_args = allocation_module.render_args(
                fields["derived"], fields["resolved"]
            )
        except ConfigError as exc:
            raise _wrap_policy_error(alias, exc) from exc
        for arg in tuple(sbatch_args) + tuple(srun_args):
            if (
                arg.startswith("--gres")
                or arg.startswith("--gpus")
                or arg.startswith("-G")
            ):
                raise ConfigError(
                    f"presets.{alias}.allocation.gpus-per-node: zero GPU "
                    "lock must not render a GPU/gres argument"
                )


def _definition_targets_for_policy(
    snapshot: Any,
) -> tuple[Mapping[str, Any], Mapping[str, Any], Mapping[str, Any]]:
    from .config import ConfigError

    config = getattr(snapshot, "config", None)
    config_targets = getattr(config, "targets", None)
    targets_policy = getattr(snapshot, "targets", None)
    clients_policy = getattr(snapshot, "clients", None)
    if not isinstance(config_targets, Mapping) or not isinstance(
        targets_policy, Mapping
    ):
        raise ConfigError("policy snapshot is missing target policy data")
    if not isinstance(clients_policy, Mapping):
        raise ConfigError("policy snapshot is missing client policy data")
    return config_targets, targets_policy, clients_policy


def resolve_preset_policy(
    base_snapshot: Any,
    definitions: Mapping[str, PresetDefinition],
    grants: Mapping[tuple[str, str], PresetGrant],
) -> ResolvedPresetPolicy:
    """Resolve definitions and grants against a frozen policy snapshot.

    Performs graph resolution, target/queue/environment reference and runnable
    checks, pure planner candidate validation of every fixed lock, physical
    anchor/max-jobs checks and per-grant allowed-candidate validation.  All
    failures raise :class:`ConfigError`; the snapshot is never mutated.
    """
    from . import slurm_policy as sp
    from .config import ConfigError

    config_version = getattr(base_snapshot, "config_version", 2)
    if config_version != 2:
        raise ConfigError("preset definitions are supported only in config v2")

    resolved_defs = resolve_preset_definitions(definitions)
    if not grants and not resolved_defs:
        return ResolvedPresetPolicy.empty()

    config_targets, targets_policy, clients_policy = _definition_targets_for_policy(
        base_snapshot
    )
    config = getattr(base_snapshot, "config", None)
    config_clients = getattr(config, "clients", None)
    definition_candidates: dict[str, tuple[tuple[str, str], ...]] = {}

    for alias in sorted(resolved_defs):
        resolved = resolved_defs[alias]
        target = resolved.target
        if target not in config_targets or target not in targets_policy:
            raise ConfigError(
                f"presets.{alias}.target references unknown target {target!r}"
            )
        target_config = config_targets[target]
        target_policy = targets_policy[target]
        queues = getattr(target_policy, "queues", {}) or {}

        fixed_profile = None
        if resolved.queue is not None:
            fixed_profile = queues.get(resolved.queue)
            if fixed_profile is None:
                raise ConfigError(
                    f"presets.{alias}.queue references unknown queue"
                )
            if isinstance(fixed_profile, sp.StubQueue):
                raise ConfigError(
                    f"presets.{alias}.queue references a discovery-only stub "
                    "queue"
                )
            if not isinstance(fixed_profile, sp.QueueProfile):
                raise ConfigError(
                    f"presets.{alias}.queue is not a runnable queue"
                )
        if resolved.environment is not None:
            if resolved.queue is None:
                raise ConfigError(
                    f"presets.{alias}.environment requires a fixed queue"
                )
            environment_map = getattr(fixed_profile, "environments", {}) or {}
            if resolved.environment not in environment_map:
                raise ConfigError(
                    f"presets.{alias}.environment references unknown "
                    "environment in the fixed queue"
                )

        queue_items: list[tuple[str, Any]] = []
        if resolved.queue is not None:
            queue_items.append((resolved.queue, fixed_profile))
        else:
            for queue_name in sorted(queues, key=str):
                profile = queues[queue_name]
                if isinstance(profile, sp.QueueProfile):
                    queue_items.append((queue_name, profile))
        candidates: list[tuple[str, str]] = []
        candidate_errors: list[Exception] = []
        for queue_name, profile in queue_items:
            environment_map = getattr(profile, "environments", {}) or {}
            if resolved.environment is not None:
                environment_names = (
                    [resolved.environment]
                    if resolved.environment in environment_map
                    else []
                )
            else:
                environment_names = sorted(environment_map, key=str)
            for environment_name in environment_names:
                try:
                    _validate_preset_candidate(
                        base_snapshot,
                        alias=alias,
                        target_config=target_config,
                        target_policy=target_policy,
                        resolved=resolved,
                        queue_name=queue_name,
                        environment_name=environment_name,
                    )
                except ConfigError as exc:
                    candidate_errors.append(exc)
                else:
                    candidates.append((queue_name, environment_name))
        if not candidates:
            if candidate_errors:
                raise candidate_errors[0]
            raise ConfigError(
                f"presets.{alias}: no compatible runnable queue/environment "
                "candidate"
            )
        definition_candidates[alias] = tuple(sorted(set(candidates)))

    resolved_grants: dict[tuple[str, str], PresetGrant] = {}
    for key in sorted(grants, key=lambda item: (str(item[0]), str(item[1]))):
        grant = grants[key]
        if not isinstance(grant, PresetGrant):
            raise ConfigError(
                f"clients.{key[0]}.presets.{key[1]}: grant is not a PresetGrant"
            )
        if key != (grant.client_id, grant.alias):
            raise ConfigError(
                f"clients.{grant.client_id}.presets.{grant.alias}: grant map "
                "key does not match the grant identity"
            )
        client_id = grant.client_id
        alias = grant.alias
        where = f"clients.{client_id}.presets.{alias}"
        if alias not in resolved_defs:
            raise ConfigError(f"{where} references unknown preset alias")
        if config_clients is not None and client_id not in config_clients:
            raise ConfigError(f"{where} references unknown client")
        client_policy = clients_policy.get(client_id)
        if client_policy is None:
            raise ConfigError(f"{where} references unknown client policy")
        resolved = resolved_defs[alias]
        access_map = getattr(client_policy, "access", None)
        if not isinstance(access_map, Mapping) or resolved.target not in access_map:
            raise ConfigError(
                f"{where} requires an explicit physical budget anchor "
                f"[clients.{client_id}.access.{resolved.target}]"
            )
        access_entry = access_map[resolved.target]
        if access_entry is None:
            raise ConfigError(
                f"{where} requires an explicit physical budget anchor "
                f"[clients.{client_id}.access.{resolved.target}]"
            )
        ceiling = _access_ceiling(access_entry)
        if (
            isinstance(grant.max_jobs, bool)
            or not isinstance(grant.max_jobs, int)
            or grant.max_jobs <= 0
        ):
            raise ConfigError(f"{where}.max-jobs must be a positive integer")
        if ceiling <= 0 or grant.max_jobs > ceiling:
            raise ConfigError(
                f"{where}.max-jobs exceeds the client's effective target "
                "max-jobs budget"
            )
        alias_candidates = definition_candidates[alias]
        if resolved.is_fixed_pair:
            if _fixed_pair_direct_conflict(
                access_entry, resolved, target_ceiling=ceiling
            ):
                raise ConfigError(
                    f"{where}: fixed alias pair contradicts the explicit "
                    f"direct queue grant at clients.{client_id}.access."
                    f"{resolved.target}.queues.{resolved.queue}"
                )
            authorized = (
                (resolved.queue, resolved.environment)
                if (resolved.queue, resolved.environment) in alias_candidates
                else ()
            )
        else:
            authorized = _authorized_open_pairs(
                access_entry,
                alias_candidates,
                resolved,
                target_ceiling=ceiling,
            )
        if not authorized:
            raise ConfigError(
                f"{where}: no authorized compatible queue/environment "
                "candidate"
            )
        resolved_grants[(client_id, alias)] = grant

    return ResolvedPresetPolicy(
        definitions=resolved_defs,
        grants=MappingProxyType(resolved_grants),
        revision="",
        candidates=definition_candidates,
    )


def grants_from_config(config: Any) -> Mapping[tuple[str, str], PresetGrant]:
    """Materialize the ``(client_id, alias) -> PresetGrant`` map from a config."""
    from .config import ConfigError

    result: dict[tuple[str, str], PresetGrant] = {}
    clients = getattr(config, "clients", None) or {}
    for client_id, client in clients.items():
        client_grants = getattr(client, "preset_grants", None) or {}
        if not isinstance(client_grants, Mapping):
            raise ConfigError(
                f"clients.{client_id}.preset_grants must be a mapping"
            )
        for alias, grant in client_grants.items():
            if not isinstance(grant, PresetGrant):
                raise ConfigError(
                    f"clients.{client_id}.presets.{alias} is not a PresetGrant"
                )
            if grant.client_id != client_id or grant.alias != alias:
                raise ConfigError(
                    f"clients.{client_id}.presets.{alias}: grant identity "
                    "does not match its client preset table"
                )
            result[(client_id, alias)] = grant
    return MappingProxyType(
        {key: result[key] for key in sorted(result, key=lambda item: (str(item[0]), str(item[1])))}
    )


def request_overrides_from_locks(
    locks: Mapping[str, PresetScalar],
) -> Mapping[str, object]:
    """Return allocation override keys for the request locks in ``locks``.

    Walltime is intentionally excluded; use :func:`walltime_minutes_from_locks`
    for the managed walltime parameter.  Returns a fresh read-only mapping.
    """
    overrides: dict[str, object] = {}
    for path in (
        "allocation.nodes",
        "allocation.mode",
        "allocation.gpus-per-node",
        "allocation.cpus-per-node",
        "allocation.mem-per-node",
    ):
        if path in locks:
            override_key = override_key_for_lock_path(path)
            if override_key is not None:
                overrides[override_key] = locks[path]
    return MappingProxyType(
        {
            key: overrides[key]
            for key in (
                "nodes",
                "mode",
                "gpus-per-node",
                "cpus-per-node",
                "mem-per-node",
            )
            if key in overrides
        }
    )


def walltime_minutes_from_locks(
    locks: Mapping[str, PresetScalar],
) -> int | None:
    value = locks.get("slurm.sbatch.time")
    return int(value) if value is not None else None


__all__ = [
    "PRESET_SCHEMA_VERSION",
    "PRESET_MAX_INHERITANCE_DEPTH",
    "PRESET_LOCKED_CODE",
    "PRESET_QUOTA_CODE",
    "PresetLeafPath",
    "PresetLockPath",
    "PresetRequestLockPath",
    "PresetScalar",
    "LockMap",
    "PresetLeafSpec",
    "PRESET_LEAF_REGISTRY",
    "PRESET_LEAF_PATHS",
    "PRESET_LOCK_PATHS",
    "PRESET_REQUEST_LOCK_PATHS",
    "PRESET_OVERRIDE_KEY_TO_LOCK_PATH",
    "PresetLockConflict",
    "PresetDefinition",
    "PresetGrant",
    "ResolvedPreset",
    "PresetBinding",
    "ResolvedPresetPolicy",
    "PresetPolicy",
    "parse_preset_definitions_v2",
    "parse_client_preset_grants_v2",
    "resolve_preset_definitions",
    "resolve_preset_policy",
    "make_preset_binding",
    "canonical_binding_payload",
    "canonical_digest",
    "canonical_lock_payload",
    "lock_digest_for",
    "preset_definition_digest",
    "normalize_lock_value",
    "compare_lock_value",
    "canonical_path_for_override_key",
    "override_key_for_lock_path",
    "grants_from_config",
    "request_overrides_from_locks",
    "walltime_minutes_from_locks",
]
