# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Slurm allocation planning and argument rendering.

Implements the "Node description and allocation" and "Gateway-to-provisioner
interface" sections of the computeMCP Slurm design document:

- ``validate_conflicts`` refuses a stage whose enabled mapping collides with a
  conflicting manual option in the *same* stage, and re-checks the
  one-task-per-node precondition of ``cpus-per-node -> cpus-per-task`` from
  the stage's own manual options.
- ``compute_plan`` resolves a :class:`ResolvedPlan` from the node description,
  the allocation policy and connect-time ``--set`` overrides.  Overrides are
  resolved *before* mapping: they feed the mappings, never the other way
  around.
- ``render_args`` converts the manual options plus the mapped calculated values
  of each stage into two independent argv-style argument tuples for
  ``COMPUTEMCP_SBATCH_ARGS`` / ``COMPUTEMCP_SRUN_ARGS``.
- ``plan_summary`` exposes the whole resolution (intent, manual settings,
  per-stage rendered args, un-emitted calculated fields) as a plain dict for
  the ``--dry-run`` preview.  It must stay serializable.

Memory unit semantics (see :func:`parse_memory_mib` for the exact rules):
K/KiB = 1024 bytes, M/MiB = 1 MiB, G/GiB = 1024 MiB, T/TiB = 1024^2 MiB.
``i`` marks the binary interpretation of the magnitude; M is always MiB in
this context, so ``M`` and ``MiB`` are equivalent.  ``node.memory`` in TOML
accepts strings with one of these units (bare integers are rejected at load);
``--set mem-per-node`` also accepts a bare integer as MiB.  A quantity that
would resolve to fewer than one MiB is rejected.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from types import MappingProxyType
from typing import Any, Mapping

from .config import (
    ALLOCATION_MODES,
    ALLOCATION_SBATCH_OPTIONS,
    MAPPING_VOCABULARY,
    MAX_ALLOCATION_NODES,
    MAX_POLICY_COUNT,
    MAX_POLICY_MEMORY_MIB,
    MAX_POLICY_MINUTES,
    MULTI_NODE_MODES,
    SUPPORTED_SBATCH_OPTIONS,
    ConfigError,
    SlurmConfig,
    SlurmStageConfig,
    TargetConfig,
    effective_tasks_per_node,
    parse_duration_minutes_exact,
    parse_memory_mib_exact,
    validate_slurm_option_value,
    validate_target_name,
)

#: Option names that belong to the provisioning helper, not to resource
#: allocation.  ``render_args`` rejects them in manual options instead of
#: emitting them (the helper supplies its own ``sbatch --parsable`` etc.).
PROTOCOL_OPTIONS = ("parsable", "quiet", "wrap")

#: ``--set`` keys accepted by :func:`compute_plan`.
OVERRIDE_KEYS = ("nodes", "gpus-per-node", "cpus-per-node", "mem-per-node", "mode")

#: Default keys merged by :func:`merge_plan_defaults`.  Walltime is resolved
#: separately by the policy layer; a ``walltime`` entry in a defaults mapping
#: is validated and origin-tracked but never forwarded as a ``--set`` override.
MERGED_DEFAULT_KEYS = ("nodes", "gpus-per-node", "cpus-per-node", "mem-per-node")

#: Per-node quantities owned by the complete node shape in a multi-node
#: ``full``/``exclusive`` allocation.
_PARTIAL_PER_NODE_KEYS = ("gpus-per-node", "cpus-per-node", "mem-per-node")
_WALLTIME_DEFAULT_KEY = "walltime"
_DEFAULT_LAYER_KEYS = MERGED_DEFAULT_KEYS + (_WALLTIME_DEFAULT_KEY,)

#: Quantity override keys mapped to the calculated field they feed.  Used to
#: reject an override that a manual sbatch option would otherwise swallow.
_OVERRIDE_TO_FIELD = {
    "nodes": "nodes",
    "gpus-per-node": "gpus-per-node",
    "cpus-per-node": "cpus-per-node",
    "mem-per-node": "memory-per-node",
}

# Digit sequence followed by a unit: one of K/M/G/T (case-insensitive), with
# an optional 'i' (binary magnification) and optional trailing 'B'.  Slurm
# treats a bare letter equivalently to its binary form (M == MiB == 1 MiB,
# G == GiB == 1024 MiB, etc.), so 'i' is presentational; the unit table
# below gives the multiplier relative to MiB.
# Unit grammar (standard Slurm memory units, case-insensitive):
#   bare letter K/M/G/T               -> 1 KiB / 1 MiB / 1 GiB / 1 TiB
#   letter + i                        -> same as bare (e.g. K == Ki)
#   letter + i + B                    -> same as bare (e.g. KiB == K)
#   bare M + B (MB)                   -> 1 MiB (= M)
# The 'i' is a binary-interpretation marker; a bare letter is equivalent to
# its binary form in Slurm's memory units. The multiplier table below is
# indexed by the first character lower-cased; the unit never changes the
# magnitude, only the label.
_MEMORY_RE = re.compile(r"^([0-9]+(?:\.[0-9]+)?)([KkGgTt][iI]?(?:[Bb])?|[Mm][iI]?[Bb]?)$")
_MEMORY_MULT = {
    "k": 1 / 1024,
    "m": 1.0,
    "g": 1024.0,
    "t": 1024.0 * 1024.0,
}

#: Manual option names that conflict with an enabled ``gpus-per-node`` mapping
#: in the same stage: the total/other GPU request forms plus the per-node
#: spellings, which duplicate the same resource family.  (A mixed GRES value
#: such as ``gres=a:1,gpu:2`` is still a total GRES request and therefore
#: covers it.)
_GPU_CONFLICT_KEYS = ("gres", "gpus", "gpus-per-task", "gpus-per-node")

#: Manual option names conflicting with an enabled ``memory-per-node`` mapping
#: (the design's resource-family rule, including the alternative form).
_MEMORY_CONFLICT_KEYS = ("mem", "mem-per-cpu")

#: Manual option names conflicting with an enabled ``nodes`` mapping.
_NODES_CONFLICT_KEYS = ("nodes", "n")

#: Order in which the implicit sbatch defaults are emitted.  Explicit mapping
#: entries keep their configured order and come first; the defaults for every
#: field the mapping does not name follow in this canonical order.
_DEFAULT_ORDER = (
    "nodes",
    "gpus-per-node",
    "cpus-per-node",
    "memory-per-node",
    "exclusive",
)

#: Manual option keys that own a calculated resource family.  When one is
#: present in the sbatch stage it suppresses the implicit default for that
#: family (and is reported in the preview); an explicit mapping for the same
#: family remains a hard conflict (see :func:`validate_conflicts`).
_DEFAULT_OWNER_KEYS: dict[str, tuple[str, ...]] = {
    "nodes": _NODES_CONFLICT_KEYS,
    "gpus-per-node": _GPU_CONFLICT_KEYS,
    "cpus-per-node": ("cpus-per-task", "cpus-per-node", "cpus-per-gpu"),
    "memory-per-node": _MEMORY_CONFLICT_KEYS,
    "exclusive": ("exclusive",),
}


@dataclass(frozen=True)
class ResolvedPlan:
    """The calculated per-node resource request for one allocation.

    ``nodes`` is the number of nodes.  The remaining per-node quantities use
    ``None`` for "no capacity description / not available".  ``exclusive`` is
    the calculated exclusivity *intent* only: site Slurm remains authoritative
    and an enabled ``exclusive`` mapping decides what is actually emitted.
    ``defaults_used`` is true when any field was derived from the allocation
    defaults or node capacities rather than an explicit override.
    """

    nodes: int
    cpus_per_node: int | None = None
    gpus_per_node: int | None = None
    memory_per_node_mib: int | None = None
    exclusive: bool = False
    mode: str = ""
    defaults_used: bool = False
    overrides: Mapping[str, Any] = field(default_factory=dict)
    not_emitted: tuple[str, ...] = ()

    def calculated_fields(self) -> tuple[tuple[str, Any], ...]:
        """Calculated fields with a concrete value, in canonical order."""
        fields: list[tuple[str, Any]] = [("nodes", self.nodes)]
        for key in ("cpus_per_node", "gpus_per_node", "memory_per_node_mib"):
            value = getattr(self, key)
            if value is not None:
                fields.append((key, value))
        return tuple(fields)


def parse_memory_mib(value: str | int, *, where: str = "memory") -> int:
    """Parse a memory quantity into whole MiB.

    See the module docstring for the unit semantics.  ``int`` inputs are taken
    as plain MiB (TOML has no unit literals, so a bare integer is MiB by
    convention); strings require an explicit unit from K/M/G/T with optional
    ``i``.
    """
    if isinstance(value, bool) or not isinstance(value, (int, str)):
        raise ConfigError(
            f"{where} must be a memory quantity string (e.g. '378000M')"
        )
    if isinstance(value, int):
        if value <= 0:
            raise ConfigError(f"{where} must be a positive memory quantity")
        return value
    match = _MEMORY_RE.match(value.strip())
    if match is None:
        raise ConfigError(
            f"{where} must look like '<number><unit>' with unit K/M/G/T and "
            f"optional i, e.g. '100G', '378000M', '200GiB' (got {value!r})"
        )
    number, unit = match.groups()
    mult = _MEMORY_MULT[unit[0].lower()]
    # Exact integer arithmetic for whole numbers (Python ints are arbitrary
    # precision, so 378000 * 1024 ** 2 is exact for any practical value);
    # floats only for the optional fractional part.
    if "." in number:
        scaled = int(round(float(number) * mult))
    else:
        whole = int(number)
        if mult == 1.0:
            scaled = whole
        elif mult == 1024.0:
            scaled = whole * 1024
        elif mult == 1024.0 * 1024.0:
            scaled = whole * (1024 * 1024)
        else:  # 1/1024 (K)
            scaled = whole // 1024  # truncates: no fractional MiB below 1 MiB
    if scaled <= 0:
        raise ConfigError(
            f"{where} must resolve to at least 1 MiB (got {value!r} = {scaled} MiB)"
        )
    return scaled


def _positive_int(value: Any, where: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ConfigError(f"{where} must be a positive integer")
    return value


def _non_negative_int(value: Any, where: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ConfigError(f"{where} must be a non-negative integer")
    return value


def _target_is_managed_target(target: TargetConfig) -> bool:
    """Whether the target uses the managed gateway/helper submission path."""
    policy = getattr(target, "slurm_policy", None)
    if policy is not None and bool(
        getattr(policy, "resource_pool", None) is not None
        or getattr(policy, "default_queue", None) is not None
        or getattr(policy, "shared_queue", None) is not None
        or getattr(policy, "queues", None)
    ):
        return True
    slurm = target.slurm
    if slurm is None:
        return False
    return bool(
        slurm.resource_pool is not None
        or slurm.default_queue is not None
        or slurm.shared_queue is not None
        or slurm.queues
    )


def _manual_nodes_count(options: Mapping[str, Any]) -> int | None:
    """Positive integer manual ``nodes``/``n`` option value, if concrete."""
    for key in _NODES_CONFLICT_KEYS:
        if key not in options:
            continue
        raw = options[key]
        if isinstance(raw, (list, tuple)):
            raw = raw[0] if raw else None
        if isinstance(raw, bool):
            return None
        if isinstance(raw, int) and raw > 0:
            return raw
        if isinstance(raw, str):
            text = raw.strip()
            if text.isdigit() and int(text) > 0:
                return int(text)
        return None
    return None


def _configured_max_nodes(target: TargetConfig) -> int:
    """Largest configured node count for the target/queues.

    When neither ``allocation.max-nodes`` nor a queue profile supplies a bound,
    the absolute ``MAX_ALLOCATION_NODES`` ceiling applies.
    """
    candidates: list[int] = []
    allocation = target.allocation
    if (
        allocation is not None
        and isinstance(allocation.max_nodes, int)
        and not isinstance(allocation.max_nodes, bool)
        and allocation.max_nodes > 0
    ):
        candidates.append(allocation.max_nodes)
    policy = getattr(target, "slurm_policy", None)
    if policy is not None:
        queues = getattr(policy, "queues", None)
        if isinstance(queues, Mapping):
            for profile in queues.values():
                max_nodes = getattr(profile, "max_nodes", None)
                if (
                    isinstance(max_nodes, int)
                    and not isinstance(max_nodes, bool)
                    and max_nodes > 0
                ):
                    profile_alloc = getattr(profile, "allocation", None)
                    profile_max = (
                        getattr(profile_alloc, "max_nodes", None)
                        if profile_alloc is not None
                        else None
                    )
                    if (
                        isinstance(profile_max, int)
                        and not isinstance(profile_max, bool)
                        and profile_max > 0
                    ):
                        max_nodes = min(max_nodes, profile_max)
                    candidates.append(max_nodes)
    return max(candidates) if candidates else MAX_ALLOCATION_NODES


def _effective_stage_tasks_per_node(
    options: Mapping[str, Any], plan_nodes: int
) -> int:
    """Effective per-node task count using the actual rendered node count."""
    nodes = _manual_nodes_count(options)
    if nodes is None:
        nodes = plan_nodes
    return effective_tasks_per_node(options, nodes)


def _manual_owner(options: Mapping[str, Any], field: str) -> str | None:
    """Return the manual option key that owns ``field`` in this stage, if any."""
    for key in _DEFAULT_OWNER_KEYS[field]:
        if key in options:
            return key
    return None


def manual_resource_owners(options: Mapping[str, Any]) -> dict[str, str]:
    """Map each calculated resource field to its owning manual option key.

    A stage option in one of the calculated resource families (nodes, GPU,
    CPU, memory, exclusive) owns that field: it suppresses the implicit sbatch
    default and renders verbatim.  Managed policy targets reject it (see
    :func:`validate_managed_stages`) because the resolved plan is
    authoritative.
    """
    owners: dict[str, str] = {}
    for field in _DEFAULT_ORDER:
        owner = _manual_owner(options, field)
        if owner is not None:
            owners[field] = owner
    return owners


def validate_managed_stages(target: TargetConfig) -> None:
    """Reject manual stage options that would override a managed plan.

    Profiled/policy-enabled submissions charge and verify the resolved
    per-node resources; a stage-local ``nodes``/``gres``/``mem``/``exclusive``
    option would render a different request than the charged plan (and could
    leak GPU flags onto a CPU-only queue).  Managed queue declarations must
    express these values through the stage ``*-map`` tables (or let the
    implicit sbatch defaults render them).
    """
    slurm = target.slurm
    if slurm is None:
        return
    for stage_name, stage in (("sbatch", slurm.sbatch), ("srun", slurm.srun)):
        if stage is None:
            continue
        owners = manual_resource_owners(stage.options)
        if not owners:
            continue
        field, key = sorted(owners.items())[0]
        raise ConfigError(
            f"target {target.name!r}, stage {stage_name!r}: manual option "
            f"{key!r} is not permitted in a managed policy stage because it "
            f"overrides the calculated {field!r} value; use the stage mapping "
            "instead"
        )


def _default_present(field: str, plan: ResolvedPlan) -> bool:
    """True when the implicit default for ``field`` has a value to emit."""
    if field == "nodes":
        return plan.nodes > 0
    if field == "gpus-per-node":
        return plan.gpus_per_node is not None and plan.gpus_per_node > 0
    if field == "cpus-per-node":
        return plan.cpus_per_node is not None and plan.cpus_per_node >= 1
    if field == "memory-per-node":
        return (
            plan.memory_per_node_mib is not None
            and plan.memory_per_node_mib > 0
        )
    if field == "exclusive":
        return plan.exclusive
    raise AssertionError(f"no default predicate for field {field!r}")


def validate_conflicts(
    target: TargetConfig, *, nodes: int | None = None
) -> None:
    """Refuse enabled mappings that collide with manual options in the stage.

    An enabled mapping and a conflicting manual option is always an error,
    never a silent precedence rule: the error names the target, the calculated
    field and the manual key.  ``cpus-per-node -> cpus-per-task`` additionally
    requires exactly one task per node: ``ntasks-per-node`` is a per-node
    count, while a total ``ntasks`` is divided by the node count and must
    divide evenly and equal the node count.  When ``nodes`` is supplied (plan
    time) the exact layout is checked; without it (startup/config validation)
    a total ``ntasks`` is checked against the configured node-count range and
    exact validation is deferred to planning.  Stages are checked
    independently: only a manual option in the *same* stage conflicts, which is
    also why the two stages can map the same calculated value differently.
    """
    slurm = target.slurm
    if slurm is None:
        return
    for stage_name, stage in (("sbatch", slurm.sbatch), ("srun", slurm.srun)):
        if stage is None:
            continue
        _check_stage_conflicts(target, stage_name, stage, nodes=nodes)


def _check_stage_conflicts(
    target: TargetConfig,
    stage_name: str,
    stage: SlurmStageConfig,
    *,
    nodes: int | None = None,
) -> None:
    options = stage.options
    prefix = f"target {target.name!r}, stage {stage_name!r}"
    managed_target = _target_is_managed_target(target)

    if managed_target:
        allowed_options = (
            SUPPORTED_SBATCH_OPTIONS
            if stage_name == "sbatch"
            else ALLOCATION_SBATCH_OPTIONS
        )
        for key, value in options.items():
            key_text = str(key)
            if key_text not in allowed_options:
                raise ConfigError(
                    f"{prefix}: option {key_text!r} is not permitted: "
                    f"unsupported {stage_name} option (not supported by the "
                    "provisioning helper); supported options: "
                    f"{', '.join(sorted(allowed_options))}"
                )
            validate_slurm_option_value(
                value,
                key=key_text,
                where=prefix,
                allow_array=False,
            )

    families = (
        ("nodes", _NODES_CONFLICT_KEYS),
        ("gpus-per-node", _GPU_CONFLICT_KEYS),
        ("memory-per-node", _MEMORY_CONFLICT_KEYS),
        ("exclusive", ("exclusive",)),
    )
    for calculated, keys in families:
        if calculated not in stage.mapping:
            continue
        for key in keys:
            if key in options:
                raise _conflict(prefix, calculated, key)

    # cpus-per-task is a translation, not a free-form option name: it is only
    # safe with exactly one task per node.
    if "cpus-per-node" in stage.mapping:
        _check_cpus_task_layout(target, stage_name, options, prefix, nodes)


def _check_cpus_task_layout(
    target: TargetConfig,
    stage_name: str,
    options: Mapping[str, Any],
    prefix: str,
    nodes: int | None,
) -> None:
    def reject(found: str) -> None:
        raise ConfigError(
            f"{prefix}: mapping cpus-per-node -> cpus-per-task is only "
            "valid with exactly one task per node; set "
            f"ntasks-per-node = 1 (or ntasks = <node count>) in the "
            f"{stage_name!r} stage (found {found})"
        )

    manual_nodes = _manual_nodes_count(options)
    if nodes is not None or manual_nodes is not None:
        effective_nodes = manual_nodes if manual_nodes is not None else nodes
        assert effective_nodes is not None
        try:
            effective = effective_tasks_per_node(options, effective_nodes)
        except ConfigError as exc:
            raise ConfigError(
                f"{prefix}: {exc}; mapping cpus-per-node -> cpus-per-task "
                "requires exactly one task per node"
            ) from exc
        if effective != 1:
            reject(f"an effective task count of {effective}")
        return

    if "ntasks-per-node" in options:
        effective = effective_tasks_per_node(options, 1)
        if effective != 1:
            reject(f"an effective task count of {effective}")
        return
    if "ntasks" in options:
        total = effective_tasks_per_node(options, 1)
        max_nodes = _configured_max_nodes(target)
        if not (1 <= total <= max_nodes):
            reject(
                f"ntasks = {total}, which cannot equal a node count in "
                f"1..{max_nodes}"
            )
        return
    reject("an effective task count of 0")


def _conflict(prefix: str, calculated: str, key: str) -> ConfigError:
    return ConfigError(
        f"{prefix}: manual option {key!r} conflicts with the enabled mapping "
        f"for {calculated!r} (the mapping would emit a value for {calculated!r}); "
        "remove either the mapping or the manual option"
    )


def _parse_overrides(target: TargetConfig, overrides: Mapping[str, Any] | None) -> dict[str, Any]:
    """Validate and normalize ``--set`` overrides; unknown keys/bad values
    raise :class:`ConfigError` before the plan is built (overrides resolve
    BEFORE mapping)."""
    parsed: dict[str, Any] = {}
    for key, value in (overrides or {}).items():
        if key not in OVERRIDE_KEYS:
            raise ConfigError(
                f"unknown --set key {key!r}; valid keys: {', '.join(OVERRIDE_KEYS)}"
            )
        if key == "nodes":
            parsed[key] = _positive_int(value, "--set nodes")
        elif key == "gpus-per-node":
            parsed[key] = _non_negative_int(value, "--set gpus-per-node")
        elif key == "cpus-per-node":
            parsed[key] = _positive_int(value, "--set cpus-per-node")
        elif key == "mem-per-node":
            parse_memory_mib(value, where="--set mem-per-node")
            parsed[key] = value
        else:  # mode
            if not isinstance(value, str) or value not in ALLOCATION_MODES:
                raise ConfigError(
                    f"--set mode must be one of {', '.join(ALLOCATION_MODES)}"
                )
            parsed[key] = value
    return parsed


@dataclass(frozen=True)
class MergedPlanInputs:
    """Typed result of merging queue/environment defaults with request overrides.

    ``overrides`` is the effective ``--set`` mapping to hand to
    :func:`compute_plan` (normalized scalars only: later layers replace earlier
    ones, no deep merge).  ``origins`` maps each surviving resource field to
    the layer that supplied it (``queue``, ``environment`` or ``request``) and
    ``cleared`` lists inherited partial per-node defaults that were dropped
    because the effective request is a multi-node ``full``/``exclusive``
    allocation.
    """

    overrides: Mapping[str, Any]
    origins: Mapping[str, str]
    cleared: tuple[str, ...]


def _normalize_plan_value(
    key: str,
    value: Any,
    *,
    where: str,
    allow_zero_gpus: bool = False,
) -> Any:
    if key == "nodes":
        return _positive_int(value, f"{where} nodes")
    if key == "gpus-per-node":
        if allow_zero_gpus:
            return _non_negative_int(value, f"{where} gpus-per-node")
        return _positive_int(value, f"{where} gpus-per-node")
    if key == "cpus-per-node":
        return _positive_int(value, f"{where} cpus-per-node")
    if key == "mem-per-node":
        return parse_memory_mib_exact(value, where=f"{where} {key}")
    if key == "mode":
        if not isinstance(value, str) or value not in ALLOCATION_MODES:
            raise ConfigError(
                f"{where} mode must be one of {', '.join(ALLOCATION_MODES)}"
            )
        return value
    if key == _WALLTIME_DEFAULT_KEY:
        if isinstance(value, bool):
            raise ConfigError(
                f"{where} walltime must be a duration string or whole minutes"
            )
        if isinstance(value, int):
            if value <= 0:
                raise ConfigError(
                    f"{where} walltime must be a positive whole number of minutes"
                )
            if value > MAX_POLICY_MINUTES:
                raise ConfigError(f"{where} walltime is out of range")
            return value
        return parse_duration_minutes_exact(value, where=f"{where} walltime")
    raise AssertionError(f"no normalizer for plan field {key!r}")


def _normalize_plan_layer(
    layer: Mapping[str, Any] | None,
    *,
    layer_name: str,
    allowed_keys: tuple[str, ...],
    skip_none: bool = True,
    allow_zero_gpus: bool = False,
) -> dict[str, Any]:
    if layer is None:
        return {}
    if not isinstance(layer, Mapping):
        raise ConfigError(f"{layer_name} must be a mapping")
    normalized: dict[str, Any] = {}
    for key, value in layer.items():
        if not isinstance(key, str) or key not in allowed_keys:
            raise ConfigError(
                f"unknown {layer_name} key {key!r}; valid keys: "
                f"{', '.join(allowed_keys)}"
            )
        if value is None and skip_none:
            continue
        normalized[key] = _normalize_plan_value(
            key,
            value,
            where=layer_name,
            allow_zero_gpus=allow_zero_gpus,
        )
    return normalized


def _validate_default_layer(
    normalized: Mapping[str, Any], *, layer_name: str
) -> None:
    nodes = normalized.get("nodes")
    if nodes is None or nodes <= 1:
        return
    partial = [
        key for key in _PARTIAL_PER_NODE_KEYS if key in normalized
    ]
    if partial:
        raise ConfigError(
            f"{layer_name} set nodes = {nodes} together with partial per-node "
            f"defaults {', '.join(partial)}; multi-node full/exclusive "
            "allocation uses the complete node shape"
        )


def validate_environment_defaults(
    *,
    queue_defaults: Mapping[str, Any] | None,
    environment_defaults: Mapping[str, Any] | None,
) -> None:
    """Validate queue and local environment allocation defaults at load time.

    Each layer is normalized with the integer count rules and exact whole-MiB
    unit validation of the policy resolver.  A layer that itself requests multiple nodes
    (``nodes > 1``) must not also carry partial per-node defaults: a
    multi-node allocation is always ``full`` or ``exclusive`` and takes the
    complete node shape, so such nested defaults are inconsistent.
    """
    queue_layer = _normalize_plan_layer(
        queue_defaults,
        layer_name="queue defaults",
        allowed_keys=_DEFAULT_LAYER_KEYS,
    )
    environment_layer = _normalize_plan_layer(
        environment_defaults,
        layer_name="environment defaults",
        allowed_keys=_DEFAULT_LAYER_KEYS,
    )
    _validate_default_layer(queue_layer, layer_name="queue defaults")
    _validate_default_layer(
        environment_layer, layer_name="environment defaults"
    )


def merge_plan_defaults(
    *,
    queue_defaults: Mapping[str, Any] | None = None,
    environment_defaults: Mapping[str, Any] | None = None,
    explicit_overrides: Mapping[str, Any] | None = None,
    queue_mode: str | None = None,
    max_nodes: int | None = None,
) -> MergedPlanInputs:
    """Merge queue defaults < local environment defaults < explicit overrides.

    Values are typed and normalized (integer counts, memory converted to whole
    MiB) and later layers replace earlier ones per field.  The effective node
    count defaults to one.  When the effective request uses more than one node
    with a ``full`` or ``exclusive`` policy (the configured multi-node policy,
    default ``full``, or an explicit ``mode`` override), inherited per-node
    defaults originating from the queue or environment layers are cleared and
    reported in ``cleared``.  Partial per-node values supplied by the request
    itself are deliberately left in ``overrides`` so :func:`compute_plan` and
    the policy layer reject that contradictory request instead of silently
    charging a smaller allocation.  ``max_nodes`` (when given) bounds the
    effective node count.
    """
    queue_layer = _normalize_plan_layer(
        queue_defaults,
        layer_name="queue defaults",
        allowed_keys=_DEFAULT_LAYER_KEYS,
    )
    environment_layer = _normalize_plan_layer(
        environment_defaults,
        layer_name="environment defaults",
        allowed_keys=_DEFAULT_LAYER_KEYS,
    )
    request_layer = _normalize_plan_layer(
        explicit_overrides,
        layer_name="--set",
        allowed_keys=OVERRIDE_KEYS,
        skip_none=False,
        allow_zero_gpus=True,
    )
    _validate_default_layer(queue_layer, layer_name="queue defaults")
    _validate_default_layer(
        environment_layer, layer_name="environment defaults"
    )

    if max_nodes is not None:
        if (
            isinstance(max_nodes, bool)
            or not isinstance(max_nodes, int)
            or max_nodes <= 0
        ):
            raise ConfigError("max_nodes must be a positive integer")

    values: dict[str, Any] = {}
    origins: dict[str, str] = {}
    walltime_origin: str | None = None
    for origin_name, layer in (
        ("queue", queue_layer),
        ("environment", environment_layer),
    ):
        for key, value in layer.items():
            if key == _WALLTIME_DEFAULT_KEY:
                walltime_origin = origin_name
                continue
            values[key] = value
            origins[key] = origin_name

    mode: str | None = None
    for key, value in request_layer.items():
        if key == "mode":
            mode = value
            continue
        values[key] = value
        origins[key] = "request"

    nodes = values.get("nodes", 1)
    if max_nodes is not None and nodes > max_nodes:
        raise ConfigError(
            f"requested {nodes} nodes exceed max-nodes = {max_nodes}"
        )

    cleared: list[str] = []
    if nodes > 1:
        effective_mode = (
            mode
            if mode is not None
            else (queue_mode if queue_mode is not None else "full")
        )
        if effective_mode not in MULTI_NODE_MODES:
            raise ConfigError(
                f"requested multi-node mode {effective_mode!r} is not allowed "
                f"for multiple nodes; use one of {', '.join(MULTI_NODE_MODES)}"
            )
        for key in _PARTIAL_PER_NODE_KEYS:
            if key in values and origins.get(key) in ("queue", "environment"):
                cleared.append(key)
                del values[key]
                del origins[key]

    ordered_overrides: dict[str, Any] = {}
    ordered_origins: dict[str, str] = {}
    for key in MERGED_DEFAULT_KEYS:
        if key in values:
            ordered_overrides[key] = values[key]
            ordered_origins[key] = origins[key]
    if mode is not None:
        ordered_overrides["mode"] = mode
    if walltime_origin is not None:
        ordered_origins[_WALLTIME_DEFAULT_KEY] = walltime_origin
    return MergedPlanInputs(
        overrides=MappingProxyType(ordered_overrides),
        origins=MappingProxyType(ordered_origins),
        cleared=tuple(cleared),
    )


# ---------------------------------------------------------------------------
# Locked preset request lock injection and comparison
# ---------------------------------------------------------------------------


class PresetLockMismatch(ValueError):
    """Explicit request value differs from a locked preset request value.

    ``path`` is the canonical display path (for example
    ``allocation.gpus-per-node``); ``reason`` is ``value_conflict``,
    ``unsupported_precision`` or ``invalid_value``.  The message names only
    the canonical path: caller values and hidden policy are never included.
    """

    def __init__(self, path: str, reason: str = "value_conflict") -> None:
        self.path = path
        self.reason = reason
        super().__init__(
            f"request conflicts with a locked preset value at {path}"
        )


_REQUEST_LOCK_KEY_TO_PATH: Mapping[str, str] = MappingProxyType(
    {
        "nodes": "allocation.nodes",
        "mode": "allocation.mode",
        "gpus-per-node": "allocation.gpus-per-node",
        "cpus-per-node": "allocation.cpus-per-node",
        "mem-per-node": "allocation.mem-per-node",
        "walltime": "slurm.sbatch.time",
        "queue": "queue",
        "environment": "environment",
    }
)


def _canonical_lock_path_for_key(key: str) -> str:
    if key in _REQUEST_LOCK_KEY_TO_PATH:
        return _REQUEST_LOCK_KEY_TO_PATH[key]
    if key in (
        "allocation.nodes",
        "allocation.mode",
        "allocation.gpus-per-node",
        "allocation.cpus-per-node",
        "allocation.mem-per-node",
        "slurm.sbatch.time",
        "queue",
        "environment",
    ):
        return key
    raise ValueError(f"unknown preset lock key {key!r}")


def _zero_memory_string(value: str) -> bool:
    match = re.match(r"^([0-9]+(?:\.[0-9]+)?)", value.strip())
    if match is None:
        return False
    try:
        return Decimal(match.group(1)) == 0
    except InvalidOperation:  # pragma: no cover - regex guards syntax
        return False


def compare_request_value_to_lock(
    key: str, supplied: object, lock_value: object
) -> tuple[bool, object, str]:
    """Compare one explicitly supplied request value to a canonical lock.

    Returns ``(equal, normalized_value, reason)``.  ``reason`` is ``""`` on
    equality and otherwise ``value_conflict``, ``unsupported_precision`` or
    ``invalid_value``.  Precision is never rounded into equality: fractional
    or sub-minute/sub-MiB values, floats and booleans report
    ``unsupported_precision``; null/containers report ``invalid_value``.
    ``key`` accepts allocation override keys (``nodes``, ``mode``,
    ``gpus-per-node``, ``cpus-per-node``, ``mem-per-node``, ``walltime``) and
    canonical lock paths.  ``gpus-per-node = 0`` is a valid normalized value
    when the lock is zero.
    """
    canonical = _canonical_lock_path_for_key(str(key))
    if supplied is None or isinstance(
        supplied, (list, tuple, dict, set, frozenset)
    ):
        return (False, None, "invalid_value")
    if isinstance(supplied, bool) or isinstance(supplied, float):
        return (False, None, "unsupported_precision")

    normalized: object
    if canonical in (
        "allocation.nodes",
        "allocation.cpus-per-node",
        "allocation.gpus-per-node",
    ):
        if not isinstance(supplied, int):
            return (False, None, "invalid_value")
        if canonical == "allocation.gpus-per-node":
            if supplied < 0:
                return (False, None, "invalid_value")
            if supplied > MAX_POLICY_COUNT:
                return (False, supplied, "value_conflict")
            normalized = supplied
        else:
            if supplied <= 0:
                # Zero/smaller counts conflict with the locked value rather
                # than being rounded or ignored.
                return (False, supplied, "value_conflict")
            if supplied > MAX_POLICY_COUNT:
                return (False, supplied, "value_conflict")
            normalized = supplied
    elif canonical == "allocation.mem-per-node":
        if isinstance(supplied, int):
            if supplied <= 0:
                return (False, supplied, "value_conflict")
            if supplied > MAX_POLICY_MEMORY_MIB:
                return (False, supplied, "value_conflict")
            normalized = supplied
        elif isinstance(supplied, str):
            try:
                normalized = parse_memory_mib_exact(
                    supplied, where="locked mem-per-node"
                )
            except ConfigError as exc:
                message = str(exc).lower()
                if "without rounding" in message or "precision" in message:
                    return (False, None, "unsupported_precision")
                if "at least 1 mib" in message:
                    if _zero_memory_string(supplied):
                        return (False, supplied, "value_conflict")
                    return (False, None, "unsupported_precision")
                return (False, None, "invalid_value")
        else:
            return (False, None, "invalid_value")
    elif canonical == "allocation.mode":
        if not isinstance(supplied, str):
            return (False, None, "invalid_value")
        normalized = supplied
    elif canonical == "slurm.sbatch.time":
        if not isinstance(supplied, str):
            return (False, None, "invalid_value")
        try:
            normalized = parse_duration_minutes_exact(
                supplied, where="locked walltime"
            )
        except ConfigError as exc:
            message = str(exc).lower()
            if (
                "without rounding" in message
                or "whole minutes" in message
                or "precision" in message
            ):
                return (False, None, "unsupported_precision")
            if "positive bounded duration" in message:
                return (False, supplied, "value_conflict")
            return (False, None, "invalid_value")
    elif canonical in ("queue", "environment"):
        if not isinstance(supplied, str):
            return (False, None, "invalid_value")
        try:
            normalized = validate_target_name(supplied)
        except ConfigError:
            return (False, None, "invalid_value")
    else:  # pragma: no cover - guarded by _canonical_lock_path_for_key
        return (False, None, "invalid_value")

    if normalized == lock_value:
        return (True, normalized, "")
    return (False, normalized, "value_conflict")


def merge_preset_locks_into_request(
    explicit_overrides: Mapping[str, object],
    *,
    request_locks: Mapping[str, object],
) -> dict[str, object]:
    """Merge explicit preset request locks into explicit request overrides.

    Caller-supplied values are compared against the locks after native
    normalization without rounding; an explicitly supplied equal value is
    accepted once and a different/unsupported value raises
    :class:`PresetLockMismatch` with the canonical lock path.  Locks are then
    injected as the explicit request layer returned to the planner, before
    queue/environment defaults, resource derivation and full-node clearing.
    The inputs are never mutated and queue/environment defaults are untouched.

    A zero ``gpus-per-node`` lock is represented by the existing planner's
    CPU-only derivation path: an explicit equal zero is accepted but no
    zero override is forwarded to ``compute_plan`` (which preserves strict
    positivity), and the final plan is checked separately for zero GPUs.
    """
    if not isinstance(explicit_overrides, Mapping):
        raise ConfigError("explicit overrides must be a mapping")
    if not isinstance(request_locks, Mapping):
        raise ConfigError("preset request locks must be a mapping")

    normalized_locks: dict[str, object] = {}
    for key, value in request_locks.items():
        if not isinstance(key, str) or key not in OVERRIDE_KEYS:
            path = (
                _canonical_lock_path_for_key(key)
                if key in _REQUEST_LOCK_KEY_TO_PATH
                else str(key)
            )
            raise PresetLockMismatch(path, "invalid_value")
        canonical = _canonical_lock_path_for_key(key)
        # Validate the canonical lock value shape without coercing caller data.
        if value is None or isinstance(
            value, (bool, float, list, tuple, dict, set, frozenset)
        ):
            raise PresetLockMismatch(canonical, "invalid_value")
        normalized_locks[key] = value

    result: dict[str, object] = {}
    for key, value in explicit_overrides.items():
        if key not in OVERRIDE_KEYS:
            raise ConfigError(
                f"unknown --set key {key!r}; valid keys: {', '.join(OVERRIDE_KEYS)}"
            )
        if key in normalized_locks:
            lock_value = normalized_locks[key]
            equal, normalized, reason = compare_request_value_to_lock(
                key, value, lock_value
            )
            if not equal:
                raise PresetLockMismatch(
                    _canonical_lock_path_for_key(key),
                    reason or "value_conflict",
                )
            if key == "gpus-per-node" and int(lock_value) == 0:
                continue
            result[key] = normalized
        else:
            result[key] = _normalize_plan_value(
                key, value, where="--set", allow_zero_gpus=True
            )

    for key in OVERRIDE_KEYS:
        if key not in normalized_locks:
            continue
        lock_value = normalized_locks[key]
        if key == "gpus-per-node" and int(lock_value) == 0:
            continue
        result[key] = lock_value
    return result


def compute_plan(
    target: TargetConfig,
    overrides: Mapping[str, Any] | None = None,
) -> ResolvedPlan:
    """Resolve the allocation plan for a connect/preview.

    ``--set`` overrides are parsed and validated first (resolved before
    mapping); then the node count and policy; then the per-node quantities:

    - One node is the default; a GPU system defaults to one GPU, a CPU-only
      system can use ``default-cpus``.
    - Single node uses the ``single-node`` policy (``mode`` override allowed);
      multi-node uses the ``multi-node`` policy, restricted to ``full`` and
      ``exclusive`` (an explicit partial GPU/CPU override conflicts with it).
    - ``gpu-proportional``: an integer per-GPU CPU share and a whole-MiB
      per-GPU memory share are derived from node capacities first, then
      multiplied by the requested GPU count.
    - ``cpu-proportional``: the memory share scales with the requested CPU
      count (initially CPU-only targets).
    - ``full``/``exclusive``: the complete configured per-node capacities, with
      the exclusivity intent only for ``exclusive``.
    - ``max-nodes`` bounds the requested node count when configured; named
      queue profiles supply their effective bound through the derived target
      allocation.
    - ``MAX_ALLOCATION_NODES`` is the absolute ceiling for every target.
    """
    allocation = target.allocation
    node = target.node
    parsed = _parse_overrides(target, overrides)

    # An override that a manual sbatch option owns would be silently ignored
    # once the implicit default is suppressed (design §8).  An explicit mapping
    # for the field is different: the override feeds that mapping, so it is
    # still used.
    sbatch_stage = target.slurm.sbatch if target.slurm is not None else None
    if sbatch_stage is not None:
        for override_key, field in _OVERRIDE_TO_FIELD.items():
            if override_key not in parsed or field in sbatch_stage.mapping:
                continue
            owner = _manual_owner(sbatch_stage.options, field)
            if owner is not None:
                raise ConfigError(
                    f"target {target.name!r}: --set {override_key} would be "
                    f"ignored because the sbatch manual option {owner!r} owns "
                    f"{field!r}; remove the manual option or the override"
                )

    nodes: int | None
    if "nodes" in parsed:
        nodes = parsed["nodes"]
    else:
        nodes = 1  # one node is the default
    if nodes > MAX_ALLOCATION_NODES:
        raise ConfigError(
            f"target {target.name!r}: requested {nodes} nodes exceed "
            f"the supported maximum of {MAX_ALLOCATION_NODES}"
        )
    configured_max_nodes = (
        allocation.max_nodes if allocation is not None else None
    )
    if configured_max_nodes is not None and nodes > configured_max_nodes:
        raise ConfigError(
            f"target {target.name!r}: requested {nodes} nodes exceed "
            f"max-nodes = {configured_max_nodes}"
        )

    validate_conflicts(target, nodes=nodes)

    defaults_used = False
    if "nodes" not in parsed:
        defaults_used = True

    multi = nodes > 1
    if multi:
        # Explicit --set mode overrides the configured multi-node policy and
        # is honoured, but only one of the allowed multi-node modes; a shared
        # / proportional mode explicitly conflicts with the full-resource
        # multi-node contract and must be rejected, not silently replaced.
        if "mode" in parsed:
            policy = parsed["mode"]
            if policy not in MULTI_NODE_MODES:
                raise ConfigError(
                    f"target {target.name!r}: requested multi-node mode "
                    f"{policy!r} is not allowed for multiple nodes; use one "
                    f"of {', '.join(MULTI_NODE_MODES)}"
                )
            defaults_used = False
        else:
            policy = (
                allocation.multi_node
                if allocation is not None and allocation.multi_node
                else "full"
            )
            if policy not in MULTI_NODE_MODES:
                raise ConfigError(
                    f"target {target.name!r}: multi-node mode {policy!r} is not "
                    f"allowed; use one of {', '.join(MULTI_NODE_MODES)}"
                )
    else:
        policy = parsed.get("mode") or (
            allocation.single_node
            if allocation is not None and allocation.single_node
            else "gpu-proportional"
        )
        if policy not in ALLOCATION_MODES:
            raise ConfigError(
                f"target {target.name!r}: single-node mode {policy!r} is "
                f"not allowed; use one of {', '.join(ALLOCATION_MODES)}"
            )

    gpus: int | None = parsed.get("gpus-per-node")
    cpus: int | None = parsed.get("cpus-per-node")
    memory: int | None = (
        parse_memory_mib(parsed["mem-per-node"], where="--set mem-per-node")
        if "mem-per-node" in parsed
        else None
    )

    if policy in ("full", "exclusive") and multi and (
        gpus is not None or cpus is not None or memory is not None
    ):
        if gpus is not None:
            field_name, requested = "GPU", gpus
        elif cpus is not None:
            field_name, requested = "CPU", cpus
        else:
            field_name, requested = "memory", memory
        raise ConfigError(
            f"target {target.name!r}: a {field_name} override "
            f"({requested}) conflicts with the multi-node {policy!r} policy, "
            "which uses the complete configured per-node resources; remove "
            "the override"
        )

    capacity_gpus = node.gpus if node is not None else None
    capacity_cpus = node.cpus if node is not None else None
    capacity_mib: int | None = (
        parse_memory_mib(node.memory, where="node.memory")
        if node is not None and node.memory
        else None
    )
    if capacity_gpus is not None and capacity_gpus == 0:
        capacity_gpus = None
    if gpus == 0 and (
        node is None or (node.gpus is not None and node.gpus > 0)
    ):
        raise ConfigError(
            f"target {target.name!r}: requested 0 GPUs per node is only "
            "valid for a CPU-only allocation"
        )

    if policy == "gpu-proportional":
        # Resolve the requested GPU count per node (default: one GPU).
        if gpus is None:
            gpus = 1  # GPU systems default to one GPU
            defaults_used = True
        elif capacity_gpus is not None and gpus > capacity_gpus:
            raise ConfigError(
                f"target {target.name!r}: requested {gpus} GPUs per node "
                f"exceed the node capacity of {capacity_gpus}"
            )
        if cpus is None:
            if capacity_gpus is None or capacity_gpus <= 0 or capacity_cpus is None:
                cpus = capacity_cpus  # no usable per-GPU share: full per-node capacity
            else:
                per_gpu = capacity_cpus // capacity_gpus
                if per_gpu < 1:
                    raise ConfigError(
                        f"target {target.name!r}: GPU-proportional mode needs "
                        f"at least one CPU per GPU, but the node has only "
                        f"{capacity_cpus} CPUs for {capacity_gpus} GPUs"
                    )
                cpus = per_gpu * gpus
            defaults_used = True
        elif capacity_cpus is not None and cpus > capacity_cpus:
            raise ConfigError(
                f"target {target.name!r}: requested {cpus} CPUs per node "
                f"exceed the node capacity of {capacity_cpus}"
            )
        if memory is None:
            if capacity_mib is None or capacity_gpus is None or capacity_gpus <= 0:
                memory = capacity_mib
            else:
                per_gpu = capacity_mib // capacity_gpus
                if per_gpu < 1:
                    raise ConfigError(
                        f"target {target.name!r}: GPU-proportional mode needs "
                        f"at least 1 MiB per GPU, but the node has only "
                        f"{capacity_mib} MiB for {capacity_gpus} GPUs"
                    )
                memory = per_gpu * gpus
            defaults_used = True
        elif capacity_mib is not None and memory > capacity_mib:
            # An explicit --set mem-per-node is checked against the node
            # capacity (as the CPU ceiling above and cpu-proportional / full /
            # exclusive do); a computed per-GPU share never exceeds capacity and
            # is left untouched.
            raise ConfigError(
                f"target {target.name!r}: requested {memory} MiB per node "
                f"exceed the node capacity of {capacity_mib} MiB"
            )
    elif policy == "cpu-proportional":
        if cpus is None:
            if capacity_cpus is None:
                cpus = (
                    allocation.default_cpus
                    if allocation is not None and allocation.default_cpus
                    else 1
                )
            else:
                cpus = capacity_cpus
            defaults_used = True
        elif capacity_cpus is not None and cpus > capacity_cpus:
            raise ConfigError(
                f"target {target.name!r}: requested {cpus} CPUs per node "
                f"exceed the node capacity of {capacity_cpus}"
            )
        if gpus is None:
            gpus = capacity_gpus or 0
        if memory is None:
            if capacity_mib is None:
                memory = 0
            elif capacity_cpus is None or cpus is None:
                memory = capacity_mib
            else:
                memory = (capacity_mib * cpus) // capacity_cpus
                if memory < 1:
                    memory = 1  # a CPU allocation keeps at least one MiB
            defaults_used = True
        if memory is not None and capacity_mib is not None and memory > capacity_mib:
            raise ConfigError(
                f"target {target.name!r}: requested {memory} MiB per node "
                f"exceed the node capacity of {capacity_mib} MiB"
            )
    elif policy in ("full", "exclusive"):
        if gpus is None:
            gpus = capacity_gpus or 0
            defaults_used = True
        elif capacity_gpus is not None and gpus > capacity_gpus:
            raise ConfigError(
                f"target {target.name!r}: requested {gpus} GPUs per node "
                f"exceed the node capacity of {capacity_gpus}"
            )
        if cpus is None:
            cpus = capacity_cpus
            defaults_used = True
        elif capacity_cpus is not None and cpus > capacity_cpus:
            raise ConfigError(
                f"target {target.name!r}: requested {cpus} CPUs per node "
                f"exceed the node capacity of {capacity_cpus}"
            )
        if memory is None:
            memory = capacity_mib
            defaults_used = True
        elif capacity_mib is not None and memory > capacity_mib:
            raise ConfigError(
                f"target {target.name!r}: requested {memory} MiB per node "
                f"exceed the node capacity of {capacity_mib}"
            )
        if cpus is not None and cpus < 1:
            raise ConfigError(
                f"target {target.name!r}: allocation with fewer than one CPU "
                f"per node (cpus-per-node = {cpus}); raise the request or the "
                "node capacity"
            )

    exclusive = policy == "exclusive"
    return ResolvedPlan(
        nodes=nodes,
        cpus_per_node=cpus,
        gpus_per_node=gpus,
        memory_per_node_mib=memory,
        exclusive=exclusive,
        mode=policy,
        defaults_used=defaults_used,
        overrides=dict(parsed),
    )


def _ctx(target: TargetConfig | None, stage_name: str) -> str:
    name = target.name if target is not None else "?"
    return f"target {name!r}, stage {stage_name!r}"


def _validate_option_name(key: str, stage_name: str, target: TargetConfig | None) -> None:
    """Validate a manual option name: plain token, no leading ``--`` injection."""
    if not key or key != key.strip():
        raise ConfigError(f"{_ctx(target, stage_name)}: invalid option name {key!r}")
    if any(ch.isspace() or ord(ch) < 0x20 for ch in key):
        raise ConfigError(
            f"{_ctx(target, stage_name)}: option name {key!r} must not contain "
            "whitespace or control characters"
        )
    if key.startswith(("-", ",", "\\", '"', "'")):
        raise ConfigError(
            f"{_ctx(target, stage_name)}: option name {key!r} is not a "
            "plain option name"
        )


def _check_value_text(value: Any, key: str, stage_name: str, target: TargetConfig | None) -> str:
    """String form of an option value, rejecting \\n, \\r and NUL."""
    text = str(value)
    for marker in ("\n", "\r", "\x00"):
        if marker in text:
            raise ConfigError(
                f"{_ctx(target, stage_name)}: value for option {key!r} "
                "must not contain newlines, carriage returns or NUL"
            )
    return text


def _render_manual(
    target: TargetConfig, stage_name: str, options: Mapping[str, Any]
) -> list[str]:
    args: list[str] = []
    managed_target = _target_is_managed_target(target)
    allowed_options = (
        SUPPORTED_SBATCH_OPTIONS
        if stage_name == "sbatch"
        else ALLOCATION_SBATCH_OPTIONS
    )
    for key, value in options.items():
        _validate_option_name(key, stage_name, target)
        if key.lower() in PROTOCOL_OPTIONS:
            raise ConfigError(
                f"{_ctx(target, stage_name)}: option {key!r} is a launcher "
                f"protocol option owned by the provisioning helper; do not "
                f"set it under slurm.{stage_name}"
            )
        if managed_target and key not in allowed_options:
            raise ConfigError(
                f"{_ctx(target, stage_name)}: option {key!r} is not permitted: "
                f"unsupported {stage_name} option (not supported by the "
                "provisioning helper); supported options: "
                f"{', '.join(sorted(allowed_options))}"
            )
        if isinstance(value, bool):
            if value:
                args.append(f"--{key}")
            # bool False: omit
            continue
        validate_slurm_option_value(
            value,
            key=key,
            where=_ctx(target, stage_name),
            allow_array=not managed_target,
        )
        if isinstance(value, (list, tuple)):
            if value:  # repeated options (arrays); empty arrays are dropped
                for item in value:
                    text = _check_value_text(item, key, stage_name, target)
                    args.append(f"--{key}={text}" if text else f"--{key}")
            continue
        text = _check_value_text(value, key, stage_name, target)
        args.append(f"--{key}={text}" if text else f"--{key}")
    return args


def _render_mapped(
    target: TargetConfig,
    stage_name: str,
    stage: SlurmStageConfig | None,
    plan: ResolvedPlan,
) -> tuple[list[str], tuple[str, ...]]:
    """Render the stage's explicit calculated-value mappings.

    Returns ``(args, emitted)``.  A mapping for a field whose value is
    ``None`` (or 0 where 0 is "none") emits nothing and is not reported as
    emitted, but still owns that field (the sbatch implicit default is then
    not emitted).  The implicit defaults are added by :func:`_render_stage`.
    """
    emitted: list[str] = []
    values: list[str] = []
    if stage is None or not stage.mapping:
        return values, tuple(emitted)
    for key, representation in stage.mapping.items():
        allowed = MAPPING_VOCABULARY.get(key)
        if allowed is None or representation not in allowed:
            raise ConfigError(
                f"{_ctx(target, stage_name)}: unsupported mapping "
                f"{key!r} -> {representation!r}"
            )
        if key == "nodes":
            if plan.nodes is None or plan.nodes <= 0:
                continue
            values.append(f"--nodes={plan.nodes}")
        elif key == "gpus-per-node":
            if plan.gpus_per_node is None or plan.gpus_per_node <= 0:
                continue
            if representation == "gres":
                values.append(f"--gres=gpu:{plan.gpus_per_node}")
            else:  # gpus-per-node
                values.append(f"--gpus-per-node={plan.gpus_per_node}")
        elif key == "cpus-per-node":
            if plan.cpus_per_node is None or plan.cpus_per_node < 1:
                continue
            try:
                effective = _effective_stage_tasks_per_node(
                    stage.options, plan.nodes
                )
            except ConfigError as exc:
                raise ConfigError(
                    f"{_ctx(target, stage_name)}: {exc}; mapping "
                    "cpus-per-node -> cpus-per-task requires exactly one task "
                    "per node"
                ) from exc
            if effective != 1:
                raise ConfigError(
                    f"{_ctx(target, stage_name)}: mapping cpus-per-node -> "
                    "cpus-per-task is only valid with exactly one task per "
                    "node; set ntasks-per-node = 1 (or ntasks = <node count>) "
                    f"(found an effective task count of {effective})"
                )
            values.append(f"--cpus-per-task={plan.cpus_per_node}")
        elif key == "memory-per-node":
            if plan.memory_per_node_mib is None or plan.memory_per_node_mib <= 0:
                continue
            # Whole MiB with explicit M unit: the guaranteed-supported unit.
            values.append(f"--mem={plan.memory_per_node_mib}M")
        elif key == "exclusive":
            if not plan.exclusive:
                continue  # never implied: calculated false emits nothing
            values.append("--exclusive")
        else:
            raise AssertionError(
                f"unhandled mapping key {key!r} (guarded by the "
                "MAPPING_VOCABULARY validation at config load time)"
            )
        emitted.append(key)
    return values, tuple(emitted)


@dataclass(frozen=True)
class _StageRender:
    """One stage's rendered arguments plus how each field was represented."""

    args: tuple[str, ...]
    emitted: tuple[str, ...]
    mapped: tuple[str, ...]
    defaulted: tuple[str, ...]
    suppressed: Mapping[str, str]


def _default_args(
    target: TargetConfig,
    stage_name: str,
    field: str,
    plan: ResolvedPlan,
    options: Mapping[str, Any],
) -> list[str]:
    """Render the implicit default for one calculated field.

    Only the ``sbatch`` stage uses these; the ``srun`` step stays independent
    so a job step never inherits the whole allocation implicitly.  CPUs per
    node become ``--cpus-per-task`` only in a one-task-per-node layout: an
    unspecified layout is pinned with ``--ntasks-per-node=1``, while an
    explicitly multi-task layout is refused rather than mis-rendered.
    """
    if field == "nodes":
        return [f"--nodes={plan.nodes}"]
    if field == "gpus-per-node":
        return [f"--gpus-per-node={plan.gpus_per_node}"]
    if field == "cpus-per-node":
        try:
            effective = _effective_stage_tasks_per_node(options, plan.nodes)
        except ConfigError as exc:
            raise ConfigError(
                f"{_ctx(target, stage_name)}: {exc}"
            ) from exc
        if effective > 1:
            raise ConfigError(
                f"{_ctx(target, stage_name)}: the implicit --cpus-per-task "
                f"default is incompatible with a multi-task layout "
                f"(effective task count {effective}); set exactly one task per "
                "node (ntasks-per-node = 1 or ntasks = <node count>) or "
                "override/map the CPUs explicitly"
            )
        prefix = ["--ntasks-per-node=1"] if effective == 0 else []
        return prefix + [f"--cpus-per-task={plan.cpus_per_node}"]
    if field == "memory-per-node":
        # Whole MiB with explicit M unit: the guaranteed-supported unit.
        return [f"--mem={plan.memory_per_node_mib}M"]
    if field == "exclusive":
        return ["--exclusive"]
    raise AssertionError(f"no default renderer for field {field!r}")


def _render_stage(
    target: TargetConfig,
    stage_name: str,
    stage: SlurmStageConfig | None,
    plan: ResolvedPlan,
) -> _StageRender:
    if stage is None:
        return _StageRender((), (), (), (), {})
    # The scheduler account is a first-class stage field and always leads the
    # stage's arguments so ordering is deterministic and independent of the
    # manual-option order.  An empty/None account emits nothing.
    args: list[str] = []
    if stage.account:
        args.append(f"--account={stage.account}")
    args += _render_manual(target, stage_name, stage.options)
    mapped, mapped_fields = _render_mapped(target, stage_name, stage, plan)
    args += mapped

    # Implicit defaults apply to sbatch only.  An explicit mapping owns its
    # field even when it currently emits nothing; a manual option owns its
    # family and suppresses the default (reported in the preview).
    defaulted: list[str] = []
    suppressed: dict[str, str] = {}
    if stage_name == "sbatch":
        explicitly_mapped = set(stage.mapping)
        for field in _DEFAULT_ORDER:
            if field in explicitly_mapped or not _default_present(field, plan):
                continue
            owner = _manual_owner(stage.options, field)
            if owner is not None:
                suppressed[field] = owner
                continue
            args.extend(_default_args(target, stage_name, field, plan, stage.options))
            defaulted.append(field)

    combined = args
    # Verify no stage setting appears twice: a manual option and a mapped
    # value of the same family must have been caught by validate_conflicts,
    # and a default is skipped when a mapping or manual option owns its field,
    # so a duplicate is a bug, not something to silently dedupe.
    seen: set[str] = set()
    excess: list[str] = []
    for entry in combined:
        if entry in seen:
            excess.append(entry)
        else:
            seen.add(entry)
    if excess:
        raise AssertionError(
            f"{_ctx(target, stage_name)}: settings {sorted(set(excess))} "
            "appeared twice; a conflicting manual option and a mapping must "
            "not both emit"
        )
    return _StageRender(
        args=tuple(combined),
        emitted=tuple(mapped_fields) + tuple(defaulted),
        mapped=tuple(mapped_fields),
        defaulted=tuple(defaulted),
        suppressed=dict(suppressed),
    )


def render_args(
    target: TargetConfig, plan: ResolvedPlan
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Return ``(sbatch_args, srun_args)``: complete option strings per stage.

    The two stages are rendered independently from their own manual options
    and own mapping tables; nothing is copied between them.  Every element of
    a returned tuple is one complete argument (e.g. ``--nodes=2``,
    ``--gres=gpu:2``): joining them with newlines fills
    ``COMPUTEMCP_SBATCH_ARGS`` / ``COMPUTEMCP_SRUN_ARGS`` for the provisioning
    helper, which supplies its own protocol options.  Order is stable and
    deterministic: manual options in configuration order first, then the
    explicit mapping options in the stage's mapping order, then any implicit
    sbatch defaults in canonical order.

    This is the single renderer shared by ``--dry-run``/preview
    (:func:`plan_summary` calls it too) and actual submission, so the previewed
    and executed argument vectors are identical.
    """
    if target.slurm is None:
        return (), ()
    return (
        _render_stage(target, "sbatch", target.slurm.sbatch, plan).args,
        _render_stage(target, "srun", target.slurm.srun, plan).args,
    )


def plan_summary(target: TargetConfig, plan: ResolvedPlan) -> dict:
    """Serializable preview of the plan, per-stage args and field sources.

    ``args`` is the per-stage rendered argument list, produced by the same
    renderer that actually submits, so a dry-run cannot drift from the
    executed argv.  ``emitted`` names every calculated field a stage turned
    into an option (explicit mapping or implicit default); ``mapped`` and
    ``defaulted`` split those two sources; ``suppressed`` maps each sbatch
    field whose implicit default was suppressed by a manual option to the
    owning manual key.  ``not_emitted`` lists calculated fields no stage
    emitted and no manual option suppressed.  ``manual`` carries the verbatim
    manual options per stage; ``account`` carries the per-stage scheduler
    account (``None`` when unset, so ``--dry-run`` can show it).  The preview
    keeps the *calculated* intent, the *emitted* request and the
    possibly-different manual memory apart.
    """
    slurm = target.slurm
    emitted: dict[str, list[str]] = {"sbatch": [], "srun": []}
    mapped: dict[str, list[str]] = {"sbatch": [], "srun": []}
    defaulted: dict[str, list[str]] = {"sbatch": [], "srun": []}
    suppressed: dict[str, dict[str, str]] = {"sbatch": {}, "srun": {}}
    manual: dict[str, dict[str, Any]] = {"sbatch": {}, "srun": {}}
    account: dict[str, str | None] = {"sbatch": None, "srun": None}
    stage_args: dict[str, list[str]] = {"sbatch": [], "srun": []}
    if slurm is not None:
        for stage_name, stage in (("sbatch", slurm.sbatch), ("srun", slurm.srun)):
            if stage is None:
                continue
            info = _render_stage(target, stage_name, stage, plan)
            stage_args[stage_name] = list(info.args)
            emitted[stage_name] = list(info.emitted)
            mapped[stage_name] = list(info.mapped)
            defaulted[stage_name] = list(info.defaulted)
            suppressed[stage_name] = dict(info.suppressed)
            manual[stage_name] = {str(k): v for k, v in stage.options.items()}
            account[stage_name] = stage.account
    # Map each plan field to its canonical mapping key so that "emitted"
    # (named per mapping key, hyphens) and "not_emitted" compare like-for-like.
    field_to_mapping_key = {
        "nodes": "nodes",
        "cpus_per_node": "cpus-per-node",
        "gpus_per_node": "gpus-per-node",
        "memory_per_node_mib": "memory-per-node",
    }
    all_calculated = [
        (field, field_to_mapping_key[field])
        for field, value in plan.calculated_fields()
        if value is not None
    ]
    represented_keys = {f for fields in emitted.values() for f in fields}
    represented_keys |= {f for fields in suppressed.values() for f in fields}
    # Report each unrepresented field by its canonical mapping key (same
    # naming convention as "emitted") so the preview can cross-reference.
    not_emitted = [
        mk for field, mk in all_calculated if mk not in represented_keys
    ]
    return {
        "target": target.name,
        "plan": {
            "nodes": plan.nodes,
            "cpus_per_node": plan.cpus_per_node,
            "gpus_per_node": plan.gpus_per_node,
            "memory_per_node_mib": plan.memory_per_node_mib,
            "exclusive": plan.exclusive,
            "mode": plan.mode,
        },
        "defaults_used": plan.defaults_used,
        "overrides": dict(plan.overrides),
        "manual": manual,
        "account": account,
        "args": {"sbatch": stage_args["sbatch"], "srun": stage_args["srun"]},
        "emitted": emitted,
        "mapped": mapped,
        "defaulted": defaulted,
        "suppressed": suppressed,
        "not_emitted": not_emitted,
    }
