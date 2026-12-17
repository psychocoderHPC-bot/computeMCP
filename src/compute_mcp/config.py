# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Trusted gateway configuration loading and validation.

The gateway TOML is the single source of truth for which targets exist and how
they are reached.  Nothing that arrives over the gateway protocol may ever be
used as an SSH destination; only values loaded here are legal.
"""

from __future__ import annotations

import os
import re
import tempfile
import tomllib
from dataclasses import dataclass, field, replace
from decimal import Decimal, InvalidOperation
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Mapping

import tomlkit

if TYPE_CHECKING:
    from .slurm_policy import (
        ClientSlurmPolicy,
        DiscoveryPolicy,
        DraftDefaults,
        InspectionPolicy,
        PaginationPolicy,
        PolicySnapshot,
        QueueProfile,
        ResourcePoolPolicy,
        TargetSlurmPolicy,
        TestPolicy,
    )

TARGET_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
# Literal scheduler identifiers (partition, account, QoS, pool and cluster ids).
# These are single literal names: no whitespace, option syntax, lists, ranges,
# patterns or ``@all-visible`` sentinels.
LITERAL_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")

# Upper bounds used to reject huge values fail-closed instead of letting them
# reach platform-sized integer conversions.  Python integers do not wrap, but
# billing/resource arithmetic is still bounded to keep costs representable.
MAX_POLICY_COUNT = 2**31 - 1
MAX_POLICY_MEMORY_MIB = 2**63 - 1
MAX_POLICY_MINUTES = 2**31 - 1
MAX_CHARGED_RESOURCE = 2**63 - 1

ALL_VISIBLE_DISCOVERY = "@all-visible"
INSPECT_OPERATIONS = frozenset({"partitions", "jobs", "accounting", "diagnose"})
DISCOVERY_FIELDS = frozenset(
    {"partition-limits", "node-shapes", "gpu-types", "own-associations"}
)
QUEUE_RESERVED_STAGE_OPTIONS = frozenset({"partition", "qos", "time"})
POLICY_PROHIBITED_OPTION_NAMES = frozenset(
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
# Option family aliases that must not be specified twice in one stage/argv.
_OPTION_ALIAS_GROUPS: tuple[frozenset[str], ...] = (
    frozenset({"nodes", "n"}),
    frozenset({"partition", "p"}),
    frozenset({"account", "A"}),
    frozenset({"qos", "q"}),
    frozenset({"time", "t"}),
    frozenset({"gres", "gpus", "gpus-per-node", "gpus-per-task"}),
    frozenset({"cpus-per-task", "cpus-per-node", "cpus-per-gpu"}),
    frozenset({"mem", "mem-per-cpu"}),
)

NEW_SLURM_KEYS = frozenset(
    {
        "resource-pool",
        "default-queue",
        "shared-queue",
        "shared-create",
        "inspect",
        "discovery",
        "tests",
        "queues",
        "cluster-id",
        "cluster_id",
    }
)
NEW_TARGET_KEYS = frozenset({"cluster_id", "cluster-id"})
NEW_CLIENT_KEYS = frozenset(
    {
        "allowed_queues",
        "queue_limits",
        "slurm_discovery",
        "slurm_tests",
        "shared_create",
        "resource_limits",
    }
)
NEW_ROOT_TABLES = frozenset({"resource_pools", "drafts", "pagination"})

# The login account inside the container.  The helper bundle enforces the same
# shape (``computemcp-container.sh``): a lowercase shell identifier that is not
# ``root``.  ``root`` is a valid SSH login on many systems but the bundle refuses
# to create a root login, so accepting it here would only defer the failure.
CONTAINER_USER_RE = re.compile(r"^[a-z_][a-z0-9_-]*$")

VALID_STATES = ("disconnected", "connecting", "connected", "failed")

# Default location used when the operator does not point at a file explicitly.
# ``$XDG_CONFIG_HOME`` is honored, falling back to ``~/.config``.
DEFAULT_CONFIG_DIR = "computeMCP-gateway"
DEFAULT_CONFIG_NAME = "config.toml"
DEFAULT_TOKEN_NAME = "tokens.toml"
# Host-local plaintext operator token written by --bootstrap (mode 0600).  It is
# separate from tokens.toml, which holds hashes only, so the operator CLI can
# authenticate without the operator exporting anything.
OPERATOR_TOKEN_NAME = "operator.token"


class ConfigError(ValueError):
    """Raised when a configuration file is missing, malformed or unsafe."""


def _xdg_config_home() -> Path:
    return Path(os.environ.get("XDG_CONFIG_HOME") or (Path.home() / ".config"))


def default_config_path() -> Path:
    """Return the default ``config.toml`` path (used when --config is omitted)."""
    return _xdg_config_home() / DEFAULT_CONFIG_DIR / DEFAULT_CONFIG_NAME


def default_token_path() -> Path:
    """Return the default ``tokens.toml`` path (used when --token-file is omitted)."""
    return _xdg_config_home() / DEFAULT_CONFIG_DIR / DEFAULT_TOKEN_NAME


def default_operator_token_path() -> Path:
    """Return the default operator token path next to the default config."""
    return _xdg_config_home() / DEFAULT_CONFIG_DIR / OPERATOR_TOKEN_NAME


def validate_target_name(name: str) -> str:
    if not isinstance(name, str) or not TARGET_NAME_RE.match(name):
        raise ConfigError(f"invalid target name {name!r}")
    return name


def validate_literal_name(name: object, *, what: str = "name") -> str:
    """Validate a literal scheduler identifier (partition/account/QoS/id).

    Physical partition, account and QoS names are literal identifiers, never
    option fragments, combinations, ranges, patterns or sentinels.  The
    sentinel ``@all-visible`` is deliberately rejected here because it is only
    meaningful in the explicit discovery list field.
    """
    if not isinstance(name, str) or not LITERAL_NAME_RE.match(name):
        raise ConfigError(f"invalid {what} {name!r}")
    return name


def _validate_positive_int(value: object, where: str, *, allow_zero: bool = False) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"{where} must be an integer")
    if value < 0 or (value == 0 and not allow_zero):
        qualifier = "non-negative" if allow_zero else "positive"
        raise ConfigError(f"{where} must be a {qualifier} integer")
    if value > MAX_POLICY_COUNT:
        raise ConfigError(f"{where} is out of range")
    return value


_MEMORY_EXACT_RE = re.compile(
    r"^([0-9]+(?:\.[0-9]+)?)([KkMmGgTt])([iI])?([Bb])?$"
)
# Multipliers relative to MiB.  K/KB is 1/1024 MiB, M/MB is 1 MiB, etc.
_MEMORY_UNIT_FACTORS = {
    "k": Decimal(1) / Decimal(1024),
    "m": Decimal(1),
    "g": Decimal(1024),
    "t": Decimal(1024) * Decimal(1024),
}


def parse_memory_mib_exact(value: object, *, where: str = "memory") -> int:
    """Parse a memory quantity into exact whole MiB without rounding.

    Integers are plain MiB (the existing convention).  Strings require a unit
    from K/M/G/T with optional ``i``/``B``; a fractional or sub-MiB value that
    cannot be represented exactly as whole MiB is rejected as lossy.
    """
    if isinstance(value, bool):
        raise ConfigError(f"{where} must be a memory quantity")
    limit = MAX_POLICY_MEMORY_MIB
    if isinstance(value, int):
        if value <= 0:
            raise ConfigError(f"{where} must be a positive memory quantity")
        if value > limit:
            raise ConfigError(f"{where} is out of range")
        return value
    if not isinstance(value, str):
        raise ConfigError(
            f"{where} must be a memory quantity string (e.g. '378000M')"
        )
    text = value.strip()
    match = _MEMORY_EXACT_RE.match(text)
    if match is None:
        raise ConfigError(
            f"{where} must look like '<number><unit>' with unit K/M/G/T and "
            f"optional i/B (got {value!r})"
        )
    number_text, unit, _binary, _bytes = match.groups()
    try:
        number = Decimal(number_text)
    except InvalidOperation as exc:  # pragma: no cover - regex guards syntax
        raise ConfigError(f"{where} is not a valid memory quantity") from exc
    factor = _MEMORY_UNIT_FACTORS[unit.lower()]
    scaled = number * factor
    integral = scaled.to_integral_value()
    if scaled != integral:
        raise ConfigError(
            f"{where} must resolve to whole MiB without rounding (got {value!r})"
        )
    result = int(integral)
    if result <= 0:
        raise ConfigError(
            f"{where} must resolve to at least 1 MiB (got {value!r})"
        )
    if result > limit:
        raise ConfigError(f"{where} is out of range")
    return result


def parse_limit_memory_mib(value: object, *, where: str) -> int:
    """Parse a limit memory value where zero explicitly denies a dimension."""
    if isinstance(value, int) and not isinstance(value, bool) and value == 0:
        return 0
    if isinstance(value, str) and value.strip() == "0":
        return 0
    return parse_memory_mib_exact(value, where=where)


_TIME_PATTERNS = (
    ("minutes", re.compile(r"^([0-9]+)$")),
    ("m_s", re.compile(r"^([0-9]+):([0-9]{1,2})$")),
    ("h_m_s", re.compile(r"^([0-9]+):([0-9]{1,2}):([0-9]{1,2})$")),
    (
        "d_h_m_s",
        re.compile(r"^([0-9]+)-([0-9]{1,2}):([0-9]{1,2}):([0-9]{1,2})$"),
    ),
)


def parse_duration_minutes_exact(value: object, *, where: str = "time") -> int:
    """Parse a bounded duration into exact whole minutes without rounding."""
    if not isinstance(value, str):
        raise ConfigError(f"{where} must be a duration string (e.g. '01:00:00')")
    text = value.strip()
    if not text:
        raise ConfigError(f"{where} must be a bounded duration")
    if text.upper() in {"UNLIMITED", "INFINITE", "INF"}:
        raise ConfigError(f"{where} must be a bounded duration")
    kind = None
    match = None
    for candidate_kind, candidate in _TIME_PATTERNS:
        match = candidate.match(text)
        if match is not None:
            kind = candidate_kind
            break
    if kind is None or match is None:
        raise ConfigError(
            f"{where} must be a duration such as '00:30:00', 'MM:SS' or minutes"
        )
    groups = [int(g) for g in match.groups()]
    if kind == "minutes":
        minutes = groups[0]
    elif kind == "m_s":
        m, s = groups
        if s >= 60:
            raise ConfigError(f"{where} has an invalid seconds field")
        if s != 0:
            raise ConfigError(
                f"{where} must resolve to whole minutes without rounding"
            )
        minutes = m
    elif kind == "h_m_s":
        h, m, s = groups
        if m >= 60 or s >= 60:
            raise ConfigError(f"{where} has an invalid minutes/seconds field")
        if s != 0:
            raise ConfigError(
                f"{where} must resolve to whole minutes without rounding"
            )
        minutes = h * 60 + m
    else:
        d, h, m, s = groups
        if h >= 24 or m >= 60 or s >= 60:
            raise ConfigError(f"{where} has an invalid time field")
        if s != 0:
            raise ConfigError(
                f"{where} must resolve to whole minutes without rounding"
            )
        minutes = d * 24 * 60 + h * 60 + m
    if minutes <= 0:
        raise ConfigError(f"{where} must be a positive bounded duration")
    if minutes > MAX_POLICY_MINUTES:
        raise ConfigError(f"{where} is out of range")
    return minutes


def format_duration_minutes(minutes: int) -> str:
    """Render whole minutes in the canonical ``HH:MM:SS`` sbatch form."""
    if isinstance(minutes, bool) or not isinstance(minutes, int) or minutes <= 0:
        raise ConfigError("duration must be a positive whole number of minutes")
    hours, mins = divmod(minutes, 60)
    return f"{hours:02d}:{mins:02d}:00"


def container_login_user(target: "TargetConfig") -> str:
    """The account the gateway logs into INSIDE the container.

    ``container_user`` is the source of truth.  When it is unset the explicit
    ``COMPUTEMCP_SSH_USER`` environment override is honored (so an operator who
    already exports it keeps working), otherwise the helper default ``ubuntu``
    is used.  Both the container dial (``ssh_backend``) and the provision
    environment (``gateway``) resolve through this one function so they cannot
    drift: if the gateway dials one account but tells the helper another, the
    container sshd's ``AllowUsers`` rejects the login.
    """
    if target.container_user:
        return target.container_user
    override = os.environ.get("COMPUTEMCP_SSH_USER")
    if override:
        return override
    return "ubuntu"


@dataclass(frozen=True)
class TransportConfig:
    """How the gateway reaches the development-container SSH server.

    ``transport = "direct"`` connects straight to ``remote_host:remote_port``
    (used when the gateway already runs somewhere that can reach the container,
    or in tests).  ``transport = "tunnel"`` (default) starts a local SSH tunnel
    through the first working ``ssh_targets`` alias.
    """

    kind: str = "tunnel"
    remote_host: str = "127.0.0.1"
    remote_port: int = 2222
    ssh_targets: tuple[str, ...] = ()
    # Optional ProxyJump alias for the gateway -> login-node hop, e.g.
    # ``proxy_jump = "rosi5"`` dials ``rosi5`` first, then the route alias.
    proxy_jump: str | None = None

    def __post_init__(self) -> None:
        if self.kind not in ("tunnel", "direct"):
            raise ConfigError(f"invalid transport kind {self.kind!r}")
        if not (0 < self.remote_port < 65536):
            raise ConfigError(f"invalid remote_port {self.remote_port!r}")
        if self.kind == "tunnel" and not self.ssh_targets:
            raise ConfigError("tunnel transport requires at least one ssh_target")
        if self.proxy_jump is not None and self.kind != "tunnel":
            raise ConfigError("proxy_jump is only valid with tunnel transport")


# Allocation policy modes.  The single-node policy accepts any of them; the
# multi-node policy is intentionally restricted initially (see the design doc).
ALLOCATION_MODES = ("gpu-proportional", "cpu-proportional", "full", "exclusive")
MULTI_NODE_MODES = ("full", "exclusive")

# Supported mapping vocabulary: calculated value -> output representations.
# A missing mapping emits nothing; a present entry is validated against this
# bounded table before the plan/emit stages (T2/T3) are ever reached.
MAPPING_VOCABULARY: dict[str, frozenset[str]] = {
    "nodes": frozenset({"nodes"}),
    "gpus-per-node": frozenset({"gres", "gpus-per-node"}),
    "cpus-per-node": frozenset({"cpus-per-task"}),
    "memory-per-node": frozenset({"mem"}),
    "exclusive": frozenset({"exclusive"}),
}

# Root-mode contract for Slurm/Apptainer jobs.  ``fakeroot`` is the current
# behaviour and the default; ``clean`` derives a writable root from a known
# base image.  Non-Slurm Docker targets keep their own behaviour.
ROOT_MODES = ("fakeroot", "clean")

# Effective private-job limit for a client/target when the client has no
# ``job_limits`` entry for that target.  A configured ``0`` disables private
# submissions; shared jobs, PTYs, execs and file operations are never quota'd.
DEFAULT_JOB_LIMIT = 1

# Bundle identifiers shipped inside the ``compute_mcp.bundles`` package.  The
# gateway deploys the exact revision it was built from; a target names one of
# these instead of pointing provision_command at a hand-placed copy.
# ``computemcp-container`` is the canonical generic provisioner (builds and
# starts the container on the login node, with or without a Slurm scheduler);
# ``computemcp-slurm`` is the legacy alias and resolves to the same bundle.
KNOWN_BUNDLES = ("computemcp-container", "computemcp-slurm")


@dataclass(frozen=True)
class NodeConfig:
    """Allocatable resources of a single compute node.

    ``cpus`` are Slurm CPUs under the site/SMT policy (not necessarily physical
    cores); ``memory`` is allocatable host memory in any Slurm memory unit
    (e.g. "378000M"); ``gpus`` are the scheduler-visible GPU units.  All fields
    are optional descriptions: an unset field simply carries no capacity
    information and is not an error.
    """

    cpus: int | None = None
    gpus: int | None = None
    memory: str | None = None

    def __post_init__(self) -> None:
        for label, value in (("cpus", self.cpus), ("gpus", self.gpus)):
            if value is not None and (
                not isinstance(value, int) or isinstance(value, bool) or value <= 0
            ):
                raise ConfigError(f"node.{label} must be a positive integer")
        if self.memory is not None and (
            not isinstance(self.memory, str) or not self.memory.strip()
        ):
            raise ConfigError("node.memory must be a non-empty string (e.g. '378000M')")


@dataclass(frozen=True)
class AllocationConfig:
    """Defaults and allocation policies for Slurm allocations.

    ``single_node`` selects the mode used when one node is allocated (one node
    is the default).  ``multi_node`` is the mode used when several nodes are
    allocated; initially only ``full`` and ``exclusive`` are admitted there.
    ``max_nodes`` bounds the allocation and defaults to one node.
    """

    default_gpus: int | None = None
    default_cpus: int | None = None
    single_node: str | None = None
    multi_node: str | None = None
    max_nodes: int | None = None

    def __post_init__(self) -> None:
        prefix = "allocation."
        for label, value in (("default_gpus", self.default_gpus), ("default_cpus", self.default_cpus)):
            if value is not None and (
                not isinstance(value, int) or isinstance(value, bool) or value <= 0
            ):
                raise ConfigError(f"{prefix}{label} must be a positive integer")
        if self.single_node is not None and self.single_node not in ALLOCATION_MODES:
            raise ConfigError(
                f"{prefix}single_node must be one of {', '.join(ALLOCATION_MODES)}"
            )
        if self.multi_node is not None and self.multi_node not in MULTI_NODE_MODES:
            raise ConfigError(
                f"{prefix}multi_node must be one of {', '.join(MULTI_NODE_MODES)}"
            )
        if self.max_nodes is not None and (
            not isinstance(self.max_nodes, int)
            or isinstance(self.max_nodes, bool)
            or self.max_nodes <= 0
        ):
            raise ConfigError(f"{prefix}max_nodes must be a positive integer")


@dataclass(frozen=True)
class SlurmStageConfig:
    """One Slurm stage: manual options plus an optional value mapping.

    ``options`` are the free-form manual options, e.g.
    ``ntasks-per-node = 1`` -- key spelling is preserved exactly and each value
    is a scalar, bool, or array (arrays repeat the option).  ``mapping`` maps
    calculated values to output representations, e.g.
    ``gpus-per-node = "gres"``; only the ``MAPPING_VOCABULARY`` is accepted.

    ``account`` is the scheduler account passed as ``sbatch -A``/``--account``.
    It is a first-class field per stage so ``slurm.sbatch`` and ``slurm.srun``
    stay independent (nothing is copied between stages).  ``None`` and an empty
    string both mean "emit no ``--account``"; any other string is stored as-is.
    """

    options: dict[str, object] = field(default_factory=dict)
    mapping: dict[str, str] = field(default_factory=dict)
    account: str | None = None


@dataclass(frozen=True)
class SlurmConfig:
    """Slurm options for the two stages: ``sbatch`` (submission) and ``srun``
    (job step).  The stages are independent: nothing is copied between them.
    Each stage independently carries its manual options and its mapping.

    The policy fields below are additive: a legacy configuration leaves them
    at their defaults so nothing changes, while a policy opt-in populates them
    and switches the target to the strict managed schema.
    """

    sbatch: SlurmStageConfig
    srun: SlurmStageConfig
    resource_pool: str | None = None
    default_queue: str | None = None
    shared_queue: str | None = None
    shared_create_default: bool = False
    inspect: "InspectionPolicy | None" = None
    discovery: "DiscoveryPolicy | None" = None
    tests: Mapping[str, "TestPolicy"] = field(
        default_factory=lambda: MappingProxyType({})
    )
    queues: Mapping[str, "QueueProfile"] = field(
        default_factory=lambda: MappingProxyType({})
    )
    cluster_id: str | None = None


@dataclass(frozen=True)
class ContainerConfig:
    """Container runtime description for a target.

    ``runtime`` is required whenever the block is present.  ``gpus`` names the
    GPU vendors the container can expose and must be a subset of
    ``nvidia``/``amd``/``intel`` (empty means none).  ``storage_root`` and
    ``image`` are optional.  ``host_home`` and ``sandbox`` are optional
    overrides for values the gateway would otherwise derive; they stay optional
    and minimal on purpose.

    ``build_location`` selects where the Apptainer sandbox is built:
    ``"login"`` (the default) builds/configure it on the login/head node before
    submitting the allocation; ``"compute"`` skips the login-node build and
    builds it on the first allocated compute node.  The compute-node setting is
    required on an architecture-mismatched partition (e.g. an ARM partition
    whose login nodes are x86-64) and requires Slurm.  ``"compute-node"`` is an
    accepted alias and is normalized to ``"compute"``.

    ``cpus`` and ``memory_mib`` limit a Docker container; ``0`` means no limit
    and ``None`` leaves the helper's default.
    """

    runtime: str
    storage_root: str | None = None
    image: str | None = None
    gpus: tuple[str, ...] = ()
    host_home: str | None = None
    sandbox: bool = False
    build_location: str = "login"
    cpus: int | None = None
    memory_mib: int | None = None

    def __post_init__(self) -> None:
        if self.runtime not in ("apptainer", "docker"):
            raise ConfigError(
                f"container.runtime must be 'apptainer' or 'docker', "
                f"got {self.runtime!r}"
            )
        for label, value in (
            ("storage_root", self.storage_root),
            ("image", self.image),
            ("host_home", self.host_home),
        ):
            if value is not None and (not isinstance(value, str) or not value.strip()):
                raise ConfigError(f"container.{label} must be a non-empty string")
        if self.gpus:
            vendors = tuple(dict.fromkeys(self.gpus))
            if not all(isinstance(v, str) for v in vendors):
                raise ConfigError("container.gpus must be a list of vendor names")
            unknown = sorted(set(vendors) - {"nvidia", "amd", "intel"})
            if unknown:
                raise ConfigError(
                    f"container.gpus contains unknown vendor(s): {', '.join(unknown)}"
                )
            invalid = sorted({v for v in set(vendors) if not v or not v.strip()})
            if invalid:
                raise ConfigError("container.gpus entries must be non-empty strings")
            object.__setattr__(self, "gpus", vendors)
        if not isinstance(self.build_location, str):
            raise ConfigError(
                "container.build-location must be 'login' or 'compute', "
                f"got {self.build_location!r}"
            )
        normalized = self.build_location.strip().lower()
        if normalized == "compute-node":
            normalized = "compute"
        if normalized not in ("login", "compute"):
            raise ConfigError(
                "container.build-location must be 'login' or 'compute', "
                f"got {self.build_location!r}"
            )
        object.__setattr__(self, "build_location", normalized)


@dataclass(frozen=True)
class BundleConfig:
    """Deployable helper bundle for a target.

    ``source`` names a bundle shipped in the ``compute_mcp.bundles`` package.
    ``deploy_dir`` is the remote directory on storage visible to login and
    compute nodes; the gateway derives a default from the container
    ``storage_root`` when it is unset.  ``auto_deploy`` controls whether the
    gateway uploads the bundle when the remote hash marker differs; setting it
    to false pins whatever copy is already deployed.  ``provision_env`` holds
    shell lines that run on the remote before the container runtime is used;
    an empty tuple is a no-op.
    """

    source: str
    deploy_dir: str | None = None
    auto_deploy: bool = True
    provision_env: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.source not in KNOWN_BUNDLES:
            raise ConfigError(
                f"bundle.source must be one of {', '.join(KNOWN_BUNDLES)}, "
                f"got {self.source!r}"
            )
        for line in self.provision_env:
            if not isinstance(line, str) or not line.strip():
                raise ConfigError(
                    "bundle.provision-env entries must be non-empty strings"
                )
            if "\x00" in line or "\r" in line:
                raise ConfigError(
                    "bundle.provision-env entries must not contain a NUL byte "
                    "or carriage return"
                )
        if self.deploy_dir is not None:
            if not isinstance(self.deploy_dir, str) or not self.deploy_dir.strip():
                raise ConfigError("bundle.deploy_dir must be a non-empty string")
            # ``$HOME``/``~`` are expanded by the remote helper; anything else
            # must be absolute so a typo cannot resolve relative to the CWD.
            if not self.deploy_dir.startswith(("/", "$HOME", "~")):
                raise ConfigError(
                    "bundle.deploy_dir must be absolute or start with $HOME/~"
                )
        if not isinstance(self.auto_deploy, bool):
            raise ConfigError("bundle.auto_deploy must be true or false")


def _validate_slurm_mapping(
    mapping: dict,
    stage: str,
    options: dict,
    target: str,
    *,
    where_prefix: str | None = None,
) -> None:
    """Validate a stage mapping against the bounded vocabulary.

    ``cpus-per-node -> cpus-per-task`` additionally requires the stage's manual
    options to declare exactly one task per node (``ntasks-per-node = 1`` or
    ``ntasks = 1``); a mismatched task layout is an error, not a silent
    translation.
    """
    base = where_prefix or f"targets.{target}.slurm"
    where = f"{base}.{stage}-map"
    if not isinstance(mapping, dict):
        raise ConfigError(f"[{where}] must be a table")
    for key, value in mapping.items():
        allowed = MAPPING_VOCABULARY.get(key)
        if allowed is None:
            raise ConfigError(
                f"{where}: unknown mapping key {key!r}; valid keys: "
                f"{', '.join(sorted(MAPPING_VOCABULARY))}"
            )
        if not isinstance(value, str) or value not in allowed:
            raise ConfigError(
                f"{where}: mapping for {key!r} must be one of "
                f"{', '.join(sorted(allowed))}"
            )
        if key == "cpus-per-node":
            effective = _effective_tasks_per_node(options)
            if effective == 0 or effective > 1:
                raise ConfigError(
                    f"{where}: mapping cpus-per-node -> cpus-per-task is only "
                    "valid with exactly one task per node; set ntasks-per-node = 1 "
                    f"(or ntasks = 1) in [{base}.{stage}] "
                    f"(found an effective task count of {effective})"
                )


def _effective_tasks_per_node(options: dict) -> int:
    """Effective Slurm task count of a stage from its manual options.

    ``ntasks-per-node`` (or ``ntasks``), when present, wins; otherwise the
    options do not constrain the layout and zero is returned (the mapping
    precondition then fails with an actionable hint to set the option).
    """
    for key in ("ntasks-per-node", "ntasks"):
        if key in options:
            raw = options[key]
            if isinstance(raw, (list, tuple)):
                raw = raw[0] if raw else None
            if not isinstance(raw, int) or isinstance(raw, bool) or raw <= 0:
                raise ConfigError(
                    f"slurm {key} must be a positive integer when set"
                )
            return raw
    return 0


def _load_node_config(name: str, value: dict | None) -> NodeConfig | None:
    if value is None:
        return None
    key = f"[targets.{name}.node]"
    if not isinstance(value, dict):
        raise ConfigError(f"{key} must be a table")
    unknown = sorted(set(value) - {"cpus", "gpus", "memory"})
    if unknown:
        raise ConfigError(f"{key} has unknown key(s): {', '.join(unknown)}")
    return NodeConfig(
        cpus=value.get("cpus"),
        gpus=value.get("gpus"),
        memory=value.get("memory"),
    )


def _load_allocation_config(name: str, value: dict | None) -> AllocationConfig | None:
    if value is None:
        return None
    key = f"[targets.{name}.allocation]"
    if not isinstance(value, dict):
        raise ConfigError(f"{key} must be a table")
    unknown = sorted(
        set(value) - {"default-gpus", "default-cpus", "single-node", "multi-node", "max-nodes"}
    )
    if unknown:
        raise ConfigError(f"{key} has unknown key(s): {', '.join(unknown)}")
    return AllocationConfig(
        default_gpus=value.get("default-gpus"),
        default_cpus=value.get("default-cpus"),
        single_node=value.get("single-node"),
        multi_node=value.get("multi-node"),
        max_nodes=value.get("max-nodes"),
    )


def _parse_account(
    raw: object, name: str, stage: str, *, where_prefix: str | None = None
) -> str | None:
    """Validate the optional per-stage scheduler account.

    ``None`` and an empty/whitespace-only string mean "omit ``--account``" and
    normalize to ``None``.  A non-string (int, bool, list, ...) is an error, as
    is a string containing whitespace, a newline, a carriage return or a NUL;
    those would inject into the rendered argument list.  A valid string is
    returned verbatim.
    """
    base = where_prefix or f"targets.{name}.slurm"
    where = f"{base}.{stage}.account"
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise ConfigError(f"{where} must be a string")
    if not raw.strip():
        return None
    if any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in raw):
        raise ConfigError(
            f"{where} must not contain whitespace, newlines, carriage returns "
            "or NUL"
        )
    return raw


def _load_slurm_stage(
    name: str,
    stage: str,
    options: dict | None,
    mapping_raw: dict | None,
    *,
    where_prefix: str | None = None,
    queue_local: bool = False,
) -> SlurmStageConfig | None:
    """Load and validate one stage's manual options plus its mapping.

    ``options``/``mapping_raw`` are the parsed ``slurm.<stage>`` dict and the
    ``slurm.<stage>-map`` dict respectively; either may be ``None``.  When both
    are ``None`` the stage is absent and ``None`` is returned so T2/T3 emit
    nothing for it.  ``options`` keys are preserved verbatim (e.g.
    ``ntasks-per-node``); each value is a scalar, bool, or array of them.  The
    reserved ``account`` key is pulled out of ``options`` into the first-class
    ``account`` field and never appears in ``options``.

    ``mapping`` is accepted in **two spellings**: the legacy sibling table
    ``slurm.<stage>-map`` and the nested table ``slurm.<stage>.mapping``.  Both
    normalize to the same ``mapping`` dict.  The two are merged per key; the
    legacy table wins for a key it defines (existing configs keep their exact
    semantics).  A key defined by both with *different* values is an error, not
    a silent override.  ``mapping`` is a reserved word inside a stage and is
    never treated as a manual option.  The merged result is validated against
    ``MAPPING_VOCABULARY``.
    """
    base = where_prefix or f"targets.{name}.slurm"
    if options is None and mapping_raw is None:
        return None
    if options is not None and not isinstance(options, dict):
        raise ConfigError(f"[{base}.{stage}] must be a table")
    manual = dict(options or {})
    if queue_local:
        for reserved in ("account", *sorted(QUEUE_RESERVED_STAGE_OPTIONS)):
            if reserved in manual:
                raise ConfigError(
                    f"[{base}.{stage}]: queue-local stages must not set "
                    f"{reserved!r}; use the queue profile fields instead"
                )
    nested_raw = manual.pop("mapping", None)
    if nested_raw is not None and not isinstance(nested_raw, dict):
        raise ConfigError(f"[{base}.{stage}.mapping] must be a table")
    if mapping_raw is not None and not isinstance(mapping_raw, dict):
        raise ConfigError(f"[{base}.{stage}-map] must be a table")
    legacy = {str(k): v for k, v in (mapping_raw or {}).items()}
    nested = {str(k): v for k, v in (nested_raw or {}).items()}
    for key in sorted(set(legacy) & set(nested)):
        if legacy[key] != nested[key]:
            raise ConfigError(
                f"{base}.{stage}: mapping key {key!r} is defined "
                f"by both [{stage}-map] ({legacy[key]!r}) and [{stage}.mapping] "
                f"({nested[key]!r}) with different values"
            )
    # Legacy wins on identical keys; the nested table only fills gaps.
    mapping = {**nested, **legacy}
    account = _parse_account(
        manual.pop("account", None), name, stage, where_prefix=base
    )
    _validate_slurm_mapping(
        mapping, stage, manual, name, where_prefix=base
    )
    return SlurmStageConfig(
        options=manual,
        mapping=mapping,
        account=account,
    )


def _reject_unknown_keys(table: Mapping[str, Any], allowed: set[str] | frozenset[str], where: str) -> None:
    unknown = sorted(str(k) for k in set(table) - set(allowed))
    if unknown:
        raise ConfigError(f"[{where}] has unknown key(s): {', '.join(unknown)}")


def _check_duplicate_aliases(
    table: Mapping[str, Any], aliases: tuple[tuple[str, str], ...], where: str
) -> None:
    for first, second in aliases:
        if first in table and second in table:
            raise ConfigError(
                f"[{where}] sets both alias keys {first!r} and {second!r}"
            )


def _validate_policy_stage_controls(
    options: Mapping[str, Any], where: str, *, allow_reserved: bool
) -> None:
    """Validate policy-enabled stage option names/values before any RPC.

    Prohibited scheduler directives and duplicate option aliases fail closed at
    config load.  The reserved partition/qos/time values may appear on the base
    legacy stage (they are replaced as a unit by a queue profile), but not in a
    queue-local stage table.
    """
    names = [str(k) for k in options]
    for name in names:
        if not name or name != name.strip():
            raise ConfigError(f"{where}: invalid option name {name!r}")
        if any(ch.isspace() or ord(ch) < 0x20 for ch in name):
            raise ConfigError(
                f"{where}: option name {name!r} must not contain whitespace "
                "or control characters"
            )
        if name.startswith(("-", ",", "\\", '"', "'")):
            raise ConfigError(f"{where}: option name {name!r} is not a plain option name")
        lowered = name.lower()
        if lowered in POLICY_PROHIBITED_OPTION_NAMES:
            raise ConfigError(
                f"{where}: option {name!r} is not permitted in a managed policy stage"
            )
        if not allow_reserved and name in QUEUE_RESERVED_STAGE_OPTIONS:
            raise ConfigError(
                f"{where}: queue-local stages must not set the reserved option "
                f"{name!r}"
            )
    for group in _OPTION_ALIAS_GROUPS:
        present = [name for name in names if name in group]
        if len(present) > 1:
            raise ConfigError(
                f"{where}: duplicate option alias(es) {', '.join(sorted(present))} "
                "request the same scheduler setting"
            )
    # Validate the control options' value shapes.  Unknown manual options stay
    # the operator's fixed options, rendered and verified by the allocator.
    if "partition" in options:
        validate_literal_name(options["partition"], what="partition name")
    if "qos" in options:
        validate_literal_name(options["qos"], what="qos name")
    if "time" in options:
        parse_duration_minutes_exact(options["time"], where=f"{where}.time")


def _strip_reserved_stage(stage: SlurmStageConfig | None) -> SlurmStageConfig:
    if stage is None:
        return SlurmStageConfig()
    cleaned = {
        k: v
        for k, v in stage.options.items()
        if k not in QUEUE_RESERVED_STAGE_OPTIONS and k != "account"
    }
    return SlurmStageConfig(
        options=cleaned, mapping=dict(stage.mapping), account=None
    )


def _load_inspect_policy(name: str, raw: object) -> "InspectionPolicy":
    from .slurm_policy import InspectionPolicy

    where = f"targets.{name}.slurm.inspect"
    if not isinstance(raw, dict):
        raise ConfigError(f"[{where}] must be a table")
    _reject_unknown_keys(
        raw,
        {"operations", "timeout-seconds", "max-output-bytes", "cache-seconds"},
        where,
    )
    if "operations" not in raw:
        raise ConfigError(f"[{where}] requires 'operations'")
    ops_raw = raw["operations"]
    if not isinstance(ops_raw, (list, tuple)) or isinstance(ops_raw, str):
        raise ConfigError(f"{where}.operations must be an array of operation names")
    if not ops_raw:
        raise ConfigError(f"{where}.operations must not be empty")
    operations: list[str] = []
    for entry in ops_raw:
        if not isinstance(entry, str) or entry not in INSPECT_OPERATIONS:
            raise ConfigError(
                f"{where}.operations contains an unsupported operation {entry!r}"
            )
        if entry in operations:
            raise ConfigError(f"{where}.operations contains duplicate {entry!r}")
        operations.append(entry)
    timeout = _validate_positive_int(
        raw.get("timeout-seconds", 10), f"{where}.timeout-seconds"
    )
    max_output = _validate_positive_int(
        raw.get("max-output-bytes", 262144), f"{where}.max-output-bytes"
    )
    cache_raw = raw.get("cache-seconds", 30)
    cache = _validate_positive_int(
        cache_raw, f"{where}.cache-seconds", allow_zero=True
    )
    return InspectionPolicy(
        operations=frozenset(operations),
        timeout_seconds=timeout,
        max_output_bytes=max_output,
        cache_seconds=cache,
    )


def _load_discovery_policy(name: str, raw: object) -> "DiscoveryPolicy":
    from .slurm_policy import DiscoveryPolicy

    where = f"targets.{name}.slurm.discovery"
    if not isinstance(raw, dict):
        raise ConfigError(f"[{where}] must be a table")
    _reject_unknown_keys(raw, {"partitions", "fields"}, where)
    if "partitions" not in raw:
        raise ConfigError(f"[{where}] requires 'partitions'")
    if "fields" not in raw:
        raise ConfigError(f"[{where}] requires 'fields'")
    parts_raw = raw["partitions"]
    if not isinstance(parts_raw, (list, tuple)) or isinstance(parts_raw, str):
        raise ConfigError(f"{where}.partitions must be an array of partition names")
    if not parts_raw:
        raise ConfigError(
            f"{where}.partitions must not be empty; use "
            f"['{ALL_VISIBLE_DISCOVERY}'] for explicit all-visible discovery"
        )
    if any(not isinstance(p, str) for p in parts_raw):
        raise ConfigError(f"{where}.partitions must contain only partition names")
    if ALL_VISIBLE_DISCOVERY in parts_raw:
        if len(parts_raw) != 1:
            raise ConfigError(
                f"{where}.partitions: {ALL_VISIBLE_DISCOVERY!r} must be the sole list element"
            )
        partitions: frozenset[str] | None = None
        all_visible = True
    else:
        seen: set[str] = set()
        for part in parts_raw:
            validate_literal_name(part, what="partition name")
            if part in seen:
                raise ConfigError(f"{where}.partitions contains duplicate {part!r}")
            seen.add(part)
        partitions = frozenset(seen)
        all_visible = False
    fields_raw = raw["fields"]
    if not isinstance(fields_raw, (list, tuple)) or isinstance(fields_raw, str):
        raise ConfigError(f"{where}.fields must be an array of field names")
    if not fields_raw:
        raise ConfigError(f"{where}.fields must not be empty")
    fields: list[str] = []
    for field in fields_raw:
        if not isinstance(field, str) or field not in DISCOVERY_FIELDS:
            raise ConfigError(
                f"{where}.fields contains an unsupported field {field!r}"
            )
        if field in fields:
            raise ConfigError(f"{where}.fields contains duplicate {field!r}")
        fields.append(field)
    return DiscoveryPolicy(
        partitions=partitions,
        fields=frozenset(fields),
        all_visible=all_visible,
    )


def _parse_literal_list(
    value: object, where: str, *, what: str
) -> tuple[str, ...]:
    if not isinstance(value, (list, tuple)) or isinstance(value, str):
        raise ConfigError(f"{where} must be an array of {what}s")
    if not value:
        raise ConfigError(f"{where} must not be empty")
    seen: list[str] = []
    for entry in value:
        name = validate_literal_name(entry, what=what)
        if name in seen:
            raise ConfigError(f"{where} contains duplicate {name!r}")
        seen.append(name)
    return tuple(seen)


def _load_test_policies(name: str, raw: object) -> Mapping[str, "TestPolicy"]:
    from .slurm_policy import TestPolicy

    where = f"targets.{name}.slurm.tests"
    if not isinstance(raw, dict):
        raise ConfigError(f"[{where}] must be a table")
    if not raw:
        raise ConfigError(f"[{where}] must define at least one partition")
    allowed = {
        "pairs",
        "accounts",
        "qos",
        "max-nodes",
        "max-gpus-per-node",
        "max-cpus-per-node",
        "max-mem-per-node",
        "max-time",
        "max-attempts-per-draft",
        "min-interval-seconds",
    }
    result: dict[str, TestPolicy] = {}
    for partition_key, table in raw.items():
        partition = validate_literal_name(partition_key, what="partition name")
        sub_where = f"{where}.{partition}"
        if not isinstance(table, dict):
            raise ConfigError(f"[{sub_where}] must be a table")
        _reject_unknown_keys(table, allowed, sub_where)
        has_pairs = "pairs" in table
        has_accounts = "accounts" in table
        has_qos = "qos" in table
        if has_pairs and (has_accounts or has_qos):
            raise ConfigError(
                f"[{sub_where}] must use either 'pairs' or 'accounts' with "
                "'qos', never a mixed form"
            )
        accounts: tuple[str, ...] | None = None
        qos_values: tuple[str, ...] | None = None
        pairs: tuple[tuple[str, str], ...] | None = None
        if has_pairs:
            pairs_raw = table["pairs"]
            if not isinstance(pairs_raw, (list, tuple)) or isinstance(pairs_raw, str):
                raise ConfigError(f"{sub_where}.pairs must be an array of tables")
            if not pairs_raw:
                raise ConfigError(f"{sub_where}.pairs must not be empty")
            parsed_pairs: list[tuple[str, str]] = []
            for index, item in enumerate(pairs_raw):
                if not isinstance(item, dict):
                    raise ConfigError(
                        f"{sub_where}.pairs[{index}] must be a table with 'account' and 'qos'"
                    )
                _reject_unknown_keys(
                    item, {"account", "qos"}, f"{sub_where}.pairs[{index}]"
                )
                if "account" not in item or "qos" not in item:
                    raise ConfigError(
                        f"{sub_where}.pairs[{index}] requires 'account' and 'qos'"
                    )
                account = validate_literal_name(item["account"], what="account name")
                qos_name = validate_literal_name(item["qos"], what="qos name")
                if (account, qos_name) in parsed_pairs:
                    raise ConfigError(
                        f"{sub_where}.pairs contains duplicate ({account!r}, {qos_name!r})"
                    )
                parsed_pairs.append((account, qos_name))
            if len(parsed_pairs) != len(set(parsed_pairs)):
                raise ConfigError(f"{sub_where}.pairs contains duplicates")
            pairs = tuple(parsed_pairs)
        else:
            if not has_accounts or not has_qos:
                raise ConfigError(
                    f"[{sub_where}] requires either 'pairs' or both 'accounts' and 'qos'"
                )
            accounts = _parse_literal_list(
                table["accounts"], f"{sub_where}.accounts", what="account name"
            )
            qos_values = _parse_literal_list(
                table["qos"], f"{sub_where}.qos", what="qos name"
            )
        for required in (
            "max-nodes",
            "max-gpus-per-node",
            "max-cpus-per-node",
            "max-mem-per-node",
            "max-time",
        ):
            if required not in table:
                raise ConfigError(f"[{sub_where}] requires {required!r}")
        max_nodes = _validate_positive_int(
            table["max-nodes"], f"{sub_where}.max-nodes"
        )
        max_gpus = _validate_positive_int(
            table["max-gpus-per-node"],
            f"{sub_where}.max-gpus-per-node",
            allow_zero=True,
        )
        max_cpus = _validate_positive_int(
            table["max-cpus-per-node"], f"{sub_where}.max-cpus-per-node"
        )
        max_mem = parse_memory_mib_exact(
            table["max-mem-per-node"], where=f"{sub_where}.max-mem-per-node"
        )
        max_time = parse_duration_minutes_exact(
            table["max-time"], where=f"{sub_where}.max-time"
        )
        attempts = _validate_positive_int(
            table.get("max-attempts-per-draft", 5),
            f"{sub_where}.max-attempts-per-draft",
        )
        interval = _validate_positive_int(
            table.get("min-interval-seconds", 15),
            f"{sub_where}.min-interval-seconds",
            allow_zero=True,
        )
        result[partition] = TestPolicy(
            partition=partition,
            accounts=accounts,
            qos=qos_values,
            pairs=pairs,
            max_nodes=max_nodes,
            max_gpus_per_node=max_gpus,
            max_cpus_per_node=max_cpus,
            max_mem_mib_per_node=max_mem,
            max_time_minutes=max_time,
            max_attempts_per_draft=attempts,
            min_interval_seconds=interval,
        )
    return MappingProxyType(result)


def _load_queue_profiles(
    name: str,
    raw: object,
    *,
    node: NodeConfig | None,
    allocation: AllocationConfig | None,
    sbatch_stage: SlurmStageConfig | None,
    srun_stage: SlurmStageConfig | None,
    sbatch_present: bool,
    srun_present: bool,
) -> Mapping[str, "QueueProfile"]:
    from .slurm_policy import NodeShape, QueueProfile, Association

    where = f"targets.{name}.slurm.queues"
    if not isinstance(raw, dict):
        raise ConfigError(f"[{where}] must be a table")
    if not raw:
        raise ConfigError(f"[{where}] must define at least one named queue")
    if node is None or node.cpus is None or node.memory is None:
        raise ConfigError(
            f"target {name!r}: named queues require a base [targets.{name}.node] "
            "with cpus and memory"
        )
    base_cpus = node.cpus
    base_gpus = node.gpus if node.gpus is not None else 0
    if base_gpus < 0:
        raise ConfigError(f"target {name!r}: invalid base node GPU capacity")
    base_mem = parse_memory_mib_exact(node.memory, where=f"targets.{name}.node.memory")
    base_allocation = allocation if allocation is not None else AllocationConfig()
    base_safety_nodes = base_allocation.max_nodes
    queue_where_prefix = where
    allowed = {
        "partition",
        "account",
        "qos",
        "use-site-account",
        "use-site-qos",
        "node",
        "allocation",
        "stages",
        "max-nodes",
        "max-gpus-per-node",
        "max-cpus-per-node",
        "max-mem-per-node",
        "max-time",
        "default-time",
    }
    result: dict[str, QueueProfile] = {}
    for alias_key, table in raw.items():
        alias = validate_target_name(alias_key)
        sub_where = f"{where}.{alias}"
        if not isinstance(table, dict):
            raise ConfigError(f"[{sub_where}] must be a table")
        _reject_unknown_keys(table, allowed, sub_where)
        if "partition" not in table:
            raise ConfigError(f"[{sub_where}] requires 'partition'")
        partition = validate_literal_name(table["partition"], what="partition name")
        account = _load_queue_association_side(
            table, "account", "use-site-account", sub_where
        )
        qos = _load_queue_association_side(
            table, "qos", "use-site-qos", sub_where
        )
        association = Association(
            account=account[0],
            use_site_account=account[1],
            qos=qos[0],
            use_site_qos=qos[1],
        )
        # Node shape: either complete replacement or inherit the base node.
        if "node" in table:
            node_raw = table["node"]
            node_where = f"{sub_where}.node"
            if not isinstance(node_raw, dict):
                raise ConfigError(f"[{node_where}] must be a table")
            _reject_unknown_keys(node_raw, {"cpus", "gpus", "memory"}, node_where)
            for required in ("cpus", "gpus", "memory"):
                if required not in node_raw:
                    raise ConfigError(
                        f"[{node_where}] is a complete replacement and requires {required!r}"
                    )
            q_cpus = _validate_positive_int(node_raw["cpus"], f"{node_where}.cpus")
            q_gpus = _validate_positive_int(
                node_raw["gpus"], f"{node_where}.gpus", allow_zero=True
            )
            q_mem = parse_memory_mib_exact(
                node_raw["memory"], where=f"{node_where}.memory"
            )
            if q_cpus > base_cpus:
                raise ConfigError(
                    f"{node_where}.cpus must not exceed the base node capacity {base_cpus}"
                )
            if q_gpus > base_gpus:
                raise ConfigError(
                    f"{node_where}.gpus must not exceed the base node capacity {base_gpus}"
                )
            if q_mem > base_mem:
                raise ConfigError(
                    f"{node_where}.memory must not exceed the base node capacity "
                    f"{base_mem} MiB"
                )
            node_shape = NodeShape(cpus=q_cpus, gpus=q_gpus, memory_mib=q_mem)
        else:
            node_shape = NodeShape(
                cpus=base_cpus, gpus=base_gpus, memory_mib=base_mem
            )
        # Allocation: complete replacement or inherit base allocation.
        if "allocation" in table:
            alloc_raw = table["allocation"]
            alloc_where = f"{sub_where}.allocation"
            if not isinstance(alloc_raw, dict):
                raise ConfigError(f"[{alloc_where}] must be a table")
            _reject_unknown_keys(
                alloc_raw,
                {
                    "default-gpus",
                    "default-cpus",
                    "single-node",
                    "multi-node",
                    "max-nodes",
                },
                alloc_where,
            )
            try:
                profile_allocation = AllocationConfig(
                    default_gpus=alloc_raw.get("default-gpus"),
                    default_cpus=alloc_raw.get("default-cpus"),
                    single_node=alloc_raw.get("single-node"),
                    multi_node=alloc_raw.get("multi-node"),
                    max_nodes=alloc_raw.get("max-nodes"),
                )
            except ConfigError as exc:
                raise ConfigError(f"[{alloc_where}]: {exc}") from exc
            if (
                base_safety_nodes is not None
                and profile_allocation.max_nodes is not None
                and profile_allocation.max_nodes > base_safety_nodes
            ):
                raise ConfigError(
                    f"[{alloc_where}].max-nodes must not exceed the base "
                    f"allocation safety ceiling {base_safety_nodes}"
                )
        else:
            profile_allocation = base_allocation
        # Stages: complete replacement or inherit stripped base stages.
        stages_where = f"{sub_where}.stages"
        if "stages" in table:
            stages_raw = table["stages"]
            if not isinstance(stages_raw, dict):
                raise ConfigError(f"[{stages_where}] must be a table")
            _reject_unknown_keys(
                stages_raw, {"sbatch", "sbatch-map", "srun", "srun-map"}, stages_where
            )
            if "sbatch" not in stages_raw or "srun" not in stages_raw:
                raise ConfigError(
                    f"[{stages_where}] is a complete replacement and requires both "
                    "'sbatch' and 'srun' stages"
                )
            q_sbatch = _load_slurm_stage(
                name,
                "sbatch",
                stages_raw.get("sbatch"),
                stages_raw.get("sbatch-map"),
                where_prefix=stages_where,
                queue_local=True,
            )
            q_srun = _load_slurm_stage(
                name,
                "srun",
                stages_raw.get("srun"),
                stages_raw.get("srun-map"),
                where_prefix=stages_where,
                queue_local=True,
            )
            if q_sbatch is None or q_srun is None:
                raise ConfigError(f"[{stages_where}] requires both stages")
            _validate_policy_stage_controls(
                q_sbatch.options, f"{stages_where}.sbatch", allow_reserved=False
            )
            _validate_policy_stage_controls(
                q_srun.options, f"{stages_where}.srun", allow_reserved=False
            )
            profile_stages = MappingProxyType(
                {"sbatch": q_sbatch, "srun": q_srun}
            )
        else:
            if not (sbatch_present and srun_present):
                raise ConfigError(
                    f"[{sub_where}]: inheriting stages requires base "
                    f"[targets.{name}.slurm.sbatch] and "
                    f"[targets.{name}.slurm.srun]"
                )
            profile_stages = MappingProxyType(
                {
                    "sbatch": _strip_reserved_stage(sbatch_stage),
                    "srun": _strip_reserved_stage(srun_stage),
                }
            )
        # Caps and times.
        for required in (
            "max-nodes",
            "max-gpus-per-node",
            "max-cpus-per-node",
            "max-mem-per-node",
            "max-time",
            "default-time",
        ):
            if required not in table:
                raise ConfigError(f"[{sub_where}] requires {required!r}")
        max_nodes = _validate_positive_int(table["max-nodes"], f"{sub_where}.max-nodes")
        max_gpus = _validate_positive_int(
            table["max-gpus-per-node"],
            f"{sub_where}.max-gpus-per-node",
            allow_zero=True,
        )
        max_cpus = _validate_positive_int(
            table["max-cpus-per-node"], f"{sub_where}.max-cpus-per-node"
        )
        max_mem = parse_memory_mib_exact(
            table["max-mem-per-node"], where=f"{sub_where}.max-mem-per-node"
        )
        max_time = parse_duration_minutes_exact(
            table["max-time"], where=f"{sub_where}.max-time"
        )
        default_time = parse_duration_minutes_exact(
            table["default-time"], where=f"{sub_where}.default-time"
        )
        if default_time > max_time:
            raise ConfigError(
                f"[{sub_where}] default-time must not exceed max-time"
            )
        if base_safety_nodes is not None and max_nodes > base_safety_nodes:
            raise ConfigError(
                f"[{sub_where}] max-nodes must not exceed the base allocation "
                f"safety ceiling {base_safety_nodes}"
            )
        if max_gpus > node_shape.gpus:
            raise ConfigError(
                f"[{sub_where}] max-gpus-per-node must not exceed the node shape "
                f"capacity {node_shape.gpus}"
            )
        if max_cpus > node_shape.cpus:
            raise ConfigError(
                f"[{sub_where}] max-cpus-per-node must not exceed the node shape "
                f"capacity {node_shape.cpus}"
            )
        if max_mem > node_shape.memory_mib:
            raise ConfigError(
                f"[{sub_where}] max-mem-per-node must not exceed the node shape "
                f"capacity {node_shape.memory_mib} MiB"
            )
        result[alias] = QueueProfile(
            name=alias,
            partition=partition,
            association=association,
            node=node_shape,
            allocation=profile_allocation,
            stages=profile_stages,
            max_nodes=max_nodes,
            max_gpus_per_node=max_gpus,
            max_cpus_per_node=max_cpus,
            max_mem_mib_per_node=max_mem,
            max_time_minutes=max_time,
            default_time_minutes=default_time,
        )
    return MappingProxyType(result)


def _load_queue_association_side(
    table: Mapping[str, Any], value_key: str, site_key: str, where: str
) -> tuple[str | None, bool]:
    has_value = value_key in table
    has_site = site_key in table
    if has_value and has_site:
        raise ConfigError(
            f"[{where}] {value_key!r} and {site_key!r} are mutually exclusive"
        )
    if has_site:
        flag = table[site_key]
        if not isinstance(flag, bool):
            raise ConfigError(f"{where}.{site_key} must be true or false")
        if flag is not True:
            raise ConfigError(
                f"{where}.{site_key} must be true to select the site default; "
                f"otherwise set {value_key!r}"
            )
        return None, True
    if not has_value or table[value_key] is None:
        raise ConfigError(
            f"[{where}] requires {value_key!r} or {site_key} = true"
        )
    value = validate_literal_name(table[value_key], what=f"{value_key} name")
    return value, False


def _load_slurm_config(
    name: str,
    value: dict | None,
    *,
    node: NodeConfig | None = None,
    allocation: AllocationConfig | None = None,
    strict: bool = False,
) -> SlurmConfig | None:
    """Split the per-target ``[slurm]`` table into stages and policy."""
    if value is None:
        return None
    key = f"[targets.{name}.slurm]"
    if not isinstance(value, dict):
        raise ConfigError(f"{key} must be a table")
    legacy_known = {"sbatch", "sbatch-map", "srun", "srun-map"}
    present_new = set(value) & NEW_SLURM_KEYS
    known = legacy_known | (NEW_SLURM_KEYS if present_new else set())
    unknown = sorted(set(value) - known)
    if unknown:
        raise ConfigError(f"{key} has unknown key(s): {', '.join(unknown)}")
    for stage_key in ("sbatch", "sbatch-map", "srun", "srun-map"):
        if stage_key in value and not isinstance(value[stage_key], dict):
            raise ConfigError(f"[{key}.{stage_key}] must be a table")
    new_tables = {"inspect", "discovery", "tests", "queues"}
    for sub_name in sorted(present_new & new_tables):
        if not isinstance(value[sub_name], dict):
            raise ConfigError(f"[{key}.{sub_name}] must be a table")
    sbatch_present = "sbatch" in value or "sbatch-map" in value
    srun_present = "srun" in value or "srun-map" in value
    sbatch_stage = _load_slurm_stage(
        name, "sbatch", value.get("sbatch"), value.get("sbatch-map")
    )
    srun_stage = _load_slurm_stage(
        name, "srun", value.get("srun"), value.get("srun-map")
    )
    policy_enabled = bool(present_new)
    if (strict or policy_enabled) and (sbatch_stage or srun_stage):
        if sbatch_stage is not None:
            _validate_policy_stage_controls(
                sbatch_stage.options,
                f"targets.{name}.slurm.sbatch",
                allow_reserved=True,
            )
        if srun_stage is not None:
            _validate_policy_stage_controls(
                srun_stage.options,
                f"targets.{name}.slurm.srun",
                allow_reserved=True,
            )
    if sbatch_stage is None and srun_stage is None and not policy_enabled:
        # An empty `[slurm]` table is equivalent to no slurm block at all.
        return None
    slurm = SlurmConfig(
        sbatch=sbatch_stage or SlurmStageConfig(),
        srun=srun_stage or SlurmStageConfig(),
    )
    if not policy_enabled:
        return slurm
    # New policy fields.
    resource_pool = value.get("resource-pool")
    if resource_pool is not None:
        resource_pool = validate_literal_name(
            resource_pool, what="resource pool name"
        )
    default_queue = value.get("default-queue")
    if default_queue is not None:
        default_queue = validate_target_name(default_queue)
    shared_queue = value.get("shared-queue")
    if shared_queue is not None:
        shared_queue = validate_target_name(shared_queue)
    shared_create = value.get("shared-create", False)
    if not isinstance(shared_create, bool):
        raise ConfigError(f"{key}.shared-create must be true or false")
    slurm_cluster = None
    has_cluster_snake = "cluster_id" in value
    has_cluster_hyphen = "cluster-id" in value
    if has_cluster_snake and has_cluster_hyphen:
        raise ConfigError(
            f"{key} sets both alias keys 'cluster_id' and 'cluster-id'"
        )
    if has_cluster_snake or has_cluster_hyphen:
        raw_cluster = value.get("cluster_id", value.get("cluster-id"))
        slurm_cluster = validate_literal_name(raw_cluster, what="cluster id")
    inspect = (
        _load_inspect_policy(name, value["inspect"]) if "inspect" in value else None
    )
    discovery = (
        _load_discovery_policy(name, value["discovery"])
        if "discovery" in value
        else None
    )
    tests = (
        _load_test_policies(name, value["tests"]) if "tests" in value else MappingProxyType({})
    )
    queues = (
        _load_queue_profiles(
            name,
            value["queues"],
            node=node,
            allocation=allocation,
            sbatch_stage=sbatch_stage,
            srun_stage=srun_stage,
            sbatch_present=sbatch_present,
            srun_present=srun_present,
        )
        if "queues" in value
        else MappingProxyType({})
    )
    return SlurmConfig(
        sbatch=slurm.sbatch,
        srun=slurm.srun,
        resource_pool=resource_pool,
        default_queue=default_queue,
        shared_queue=shared_queue,
        shared_create_default=shared_create,
        inspect=inspect,
        discovery=discovery,
        tests=tests,
        queues=queues,
        cluster_id=slurm_cluster,
    )


def _load_container_config(name: str, value: dict | None) -> ContainerConfig | None:
    if value is None:
        return None
    key = f"[targets.{name}.container]"
    if not isinstance(value, dict):
        raise ConfigError(f"{key} must be a table")
    unknown = sorted(
        set(value)
        - {
            "runtime",
            "storage-root",
            "image",
            "gpus",
            "host-home",
            "sandbox",
            "build-location",
            "cpus",
            "memory",
        }
    )
    if unknown:
        raise ConfigError(f"{key} has unknown key(s): {', '.join(unknown)}")
    runtime = value.get("runtime")
    if runtime is None:
        raise ConfigError(f"{key} requires 'runtime'")
    return ContainerConfig(
        runtime=runtime,
        storage_root=value.get("storage-root"),
        image=value.get("image"),
        gpus=tuple(value.get("gpus", ())),
        host_home=value.get("host-home"),
        sandbox=bool(value.get("sandbox", False)),
        build_location=value.get("build-location", "login"),
        cpus=_container_cpus(key, runtime, value.get("cpus")),
        memory_mib=_container_memory(key, runtime, value.get("memory")),
    )


def _container_cpus(key: str, runtime: str, value: object) -> int | None:
    if value is None:
        return None
    if runtime != "docker":
        raise ConfigError(f"{key} cpus requires runtime = 'docker'")
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ConfigError(f"{key} cpus must be a number of cores, or 0 for no limit")
    return value


def _container_memory(key: str, runtime: str, value: object) -> int | None:
    from .allocation import parse_memory_mib  # allocation imports this module

    if value is None:
        return None
    if runtime != "docker":
        raise ConfigError(f"{key} memory requires runtime = 'docker'")
    if value == "0" or (value == 0 and not isinstance(value, bool)):
        return 0
    return parse_memory_mib(value, where=f"{key} memory")


def _load_bundle_config(name: str, value: dict | None) -> BundleConfig | None:
    if value is None:
        return None
    key = f"[targets.{name}.bundle]"
    if not isinstance(value, dict):
        raise ConfigError(f"{key} must be a table")
    unknown = sorted(
        set(value) - {"source", "deploy-dir", "auto-deploy", "provision-env"}
    )
    if unknown:
        raise ConfigError(f"{key} has unknown key(s): {', '.join(unknown)}")
    source = value.get("source")
    if source is None:
        raise ConfigError(f"{key} requires 'source'")
    raw_env = value.get("provision-env", ())
    if not isinstance(raw_env, (list, tuple)):
        raise ConfigError(f"{key}.provision-env must be an array of strings")
    return BundleConfig(
        source=source,
        deploy_dir=value.get("deploy-dir"),
        auto_deploy=value.get("auto-deploy", True),
        provision_env=tuple(raw_env),
    )


@dataclass(frozen=True)
class TargetConfig:
    name: str
    user: str
    transport: TransportConfig
    # Account the gateway logs into INSIDE the container.  ``user`` is the
    # LOGIN/ROUTE account (e.g. the site account used for the gateway -> login
    # hop); the container sshd only accepts this dedicated account, which the
    # provisioning helper creates (default ``ubuntu``).  An unset value resolves
    # to ``ubuntu`` at dial time, matching ``COMPUTEMCP_SSH_USER``.
    container_user: str | None = None
    client_key: str | None = None
    client_public_key: str | None = None
    # Omitted preserves legacy authentication; a socket or SSH_AUTH_SOCK opts in.
    agent_path: str | None = None
    known_hosts: str | None = None
    host_key_sha256: str | None = None
    # Optional SHA256 pin for the LOGIN/ROUTE host key, distinct from
    # ``host_key_sha256`` which pins the CONTAINER host.  Used by the route-first
    # connection (gateway -> login node) before any container exists.
    route_host_key_sha256: str | None = None
    host_key_algorithms: tuple[str, ...] = ()
    # Host-key verification policy.  "on" (default) requires host_key_sha256 or
    # known_hosts. "accept-new" saves a pin only when both are absent.
    # "off" disables verification without a pin; only safe when the forwarded endpoint
    # itself is trusted (never on a host shared with others).
    host_key_check: str = "on"
    connect_mode: str = "shared"
    # How per-job container SSH connections reach the job's relay endpoint:
    # "direct" (default) installs one direct-tcpip forward on the shared route
    # connection per active job and skips the helper; it needs a site whose
    # login node allows several forwarding channels per connection.  "mux"
    # tunnels every job stream through one persistent helper channel and is
    # required when the login node allows only one channel per connection
    # (e.g. Frontier).  "mux" requires tunnel transport; "direct" works for
    # either transport.
    job_transport: str = "direct"
    # Whether the underlying system is dedicated to this job or shared with
    # other users/jobs.  Relevant for benchmark trust; "unknown" when the
    # operator does not know.  Free-form but one of the three constants.
    sharing: str = "unknown"
    # Free-form, operator-authored hints about the underlying system (e.g.
    # ["GPU nvidia", "x86 CPU"]).  Unstructured: no fixed schema or meaning.
    # Optional; an unset value is treated as an empty list.  Exposed to agents
    # via computeMCP_targets()/computeMCP_status().
    node_info: tuple[str, ...] = ()
    # Optional ordered list of remote AI agents this target can delegate to,
    # stored as ``(agent, model)`` pairs.  The list order is the priority
    # order: the caller should try the entries in order and fall back to the
    # first working one.  Empty means no remote agent is configured.  Unrelated
    # to the SSH ``user = "agent"`` account name.  Exposed to agents via
    # computeMCP_targets()/computeMCP_status().
    agent: tuple[tuple[str, str], ...] = ()
    interactive_auth: bool = False
    # Optional trusted provisioning command (argv, no shell).  Run before the
    # tunnel is opened to discover a dynamic endpoint (e.g. a Slurm job's
    # compute node + port).  The first ``host:port`` token on stdout wins.
    provision_command: tuple[str, ...] = ()
    provision_timeout: float = 900.0
    # Optional trusted release command (argv, no shell) that runs ON THE REMOTE
    # machine over the live route connection to release the target (e.g.
    # ``scancel`` the Slurm job).  It runs on an explicit stop, gateway shutdown
    # and before a refresh, but NOT when a config reload removes a target.
    # Failure aborts refresh; explicit stop and shutdown remain best-effort.
    close_command: tuple[str, ...] = ()
    close_command_timeout: float = 120.0
    # Optional trusted recovery command (argv, no shell) that runs ON THE REMOTE
    # HOST (through the try-route ssh alias, plus proxy_jump) when the container
    # cannot be reached over the tunnel -- i.e. when ``probe`` of the forwarded
    # port fails.  Unlike provision_command it does not move the endpoint; it is
    # meant to bring the container back up (e.g. start a stopped Docker
    # container).  The gateway re-probes the tunnel after it exits.
    connect_command: tuple[str, ...] = ()
    connect_command_timeout: float = 120.0
    # "on_failure" (default) run connect_command only when the initial probe
    # fails (fast path: a healthy container never pays for it).  "always" run it
    # before every connect attempt, which requires the script to be a no-op when
    # the container already runs.
    connect_command_mode: str = "on_failure"
    auto_connect: bool = False
    connect_backoff_initial: float = 1.0
    connect_backoff_max: float = 60.0
    # Optional Slurm resource description and allocation policy (see the
    # design doc).  ``node`` is the allocatable capacity per node;
    # ``allocation`` are the defaults and the single/multi-node policies;
    # ``slurm`` holds the manual sbatch/srun options and their optional
    # calculated-value mappings; ``container`` describes the development
    # container runtime (apptainer/docker).  Each is optional: a target without
    # a Slurm allocation simply has no such block, as before.
    node: NodeConfig | None = None
    allocation: AllocationConfig | None = None
    slurm: SlurmConfig | None = None
    container: ContainerConfig | None = None
    bundle: BundleConfig | None = None
    # Root-mode contract and home selection for private container jobs.  These
    # are target-level defaults; a submission may override them.  ``root_mode``
    # is ``fakeroot`` (the current behaviour) or ``clean``.  ``home_base`` is
    # the host directory under which per-client homes live; ``clean_home`` is
    # the default relative path of a private job's clean home.  Unset fields
    # keep the current behaviour.  Only Slurm/Apptainer targets act on these;
    # non-Slurm/Docker targets ignore them.
    root_mode: str = "fakeroot"
    clean_home: str | None = None
    home_base: str | None = None
    # Name of the target whose SSH login this one uses together with its
    # siblings: set on every environment and on the target that declares them.
    # None means the target has a login of its own.
    login: str | None = None
    # Seconds without a command or session after which an environment's
    # container is stopped.  0 never stops it.
    idle_stop: float = 0.0
    # Parsed Slurm policy for a policy-enabled target; ``None`` preserves the
    # historical legacy target behavior byte for byte.
    slurm_policy: "TargetSlurmPolicy | None" = None

    @property
    def environment_of(self) -> str | None:
        """The target that declares this environment, None for a plain target."""
        return self.login if self.login != self.name else None

    def __post_init__(self) -> None:
        for name in ("client_public_key", "agent_path"):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, str) or not value.strip()):
                raise ConfigError(f"target {self.name!r} {name} must be a non-empty string")
        if self.provision_command and self.transport.kind != "tunnel":
            raise ConfigError(
                f"target {self.name!r} provision_command requires tunnel transport"
            )
        if self.close_command and self.transport.kind != "tunnel":
            raise ConfigError(
                f"target {self.name!r} close_command requires tunnel transport"
            )
        if self.connect_command and self.transport.kind != "tunnel":
            raise ConfigError(
                f"target {self.name!r} connect_command requires tunnel transport"
            )
        if self.bundle is not None and self.bundle.provision_env and (
            self.transport.kind != "tunnel"
        ):
            raise ConfigError(
                f"target {self.name!r} bundle.provision-env requires tunnel "
                "transport"
            )
        if self.bundle is not None and self.transport.kind != "tunnel":
            raise ConfigError(
                f"target {self.name!r} bundle requires tunnel transport"
            )
        if self.bundle is not None:
            if not self.bundle.deploy_dir:
                if self.container is None or not self.container.storage_root:
                    raise ConfigError(
                        f"target {self.name!r} bundle needs 'deploy-dir' or a "
                        "container 'storage-root' to derive it from"
                    )
            if not (self.client_key or self.client_public_key):
                raise ConfigError(
                    f"target {self.name!r} bundle requires 'client_key' or 'client_public_key'"
                )
        if self.connect_command_mode not in ("on_failure", "always"):
            raise ConfigError(
                f"target {self.name!r} connect_command_mode must be "
                "'on_failure' or 'always'"
            )
        if self.job_transport not in ("mux", "direct"):
            raise ConfigError(
                f"target {self.name!r} job_transport must be 'mux' or 'direct'"
            )
        if self.job_transport == "mux" and self.transport.kind != "tunnel":
            raise ConfigError(
                f"target {self.name!r} job_transport = 'mux' requires "
                "tunnel transport"
            )
        validate_target_name(self.name)
        # ``user`` may be empty: the SSH config alias or the local account then
        # supplies the login user.  Only a non-string is rejected.
        if not isinstance(self.user, str):
            raise ConfigError(f"target {self.name!r} user must be a string")
        # ``container_user`` is the account dialed INSIDE the container.  Unset
        # (None) is allowed and resolves to ``ubuntu`` at dial time.  When set it
        # must match the helper's own validation: a lowercase shell identifier
        # that is not ``root`` (the bundle refuses to create a root login).
        if self.container_user is not None:
            if (
                not isinstance(self.container_user, str)
                or not CONTAINER_USER_RE.match(self.container_user)
                or self.container_user == "root"
            ):
                raise ConfigError(
                    f"target {self.name!r} container_user must match "
                    "'^[a-z_][a-z0-9_-]*$' and must not be 'root'"
                )
        if self.idle_stop < 0:
            raise ConfigError(f"target {self.name!r} idle_stop must not be negative")
        if self.connect_mode not in ("shared", "dedicated"):
            raise ConfigError(
                f"target {self.name!r} connect_mode must be 'shared' or 'dedicated'"
            )
        if self.root_mode not in ROOT_MODES:
            raise ConfigError(
                f"target {self.name!r} root_mode must be one of "
                f"{', '.join(ROOT_MODES)}"
            )
        for label, value in (
            ("clean_home", self.clean_home),
            ("home_base", self.home_base),
        ):
            if value is not None and (
                not isinstance(value, str) or not value.strip()
            ):
                raise ConfigError(
                    f"target {self.name!r} {label} must be a non-empty string"
                )
        if self.sharing not in ("exclusive", "shared", "unknown"):
            raise ConfigError(
                f"target {self.name!r} sharing must be 'exclusive', 'shared' or 'unknown'"
            )
        if not isinstance(self.node_info, (tuple, list)):
            raise ConfigError(
                f"target {self.name!r} node_info must be a list of strings"
            )
        if not all(isinstance(entry, str) for entry in self.node_info):
            raise ConfigError(
                f"target {self.name!r} node_info must be a list of strings"
            )
        object.__setattr__(self, "node_info", tuple(self.node_info))
        if not isinstance(self.agent, (tuple, list)):
            raise ConfigError(
                f"target {self.name!r} agent must be a list of tables"
            )
        normalized_agent: list[tuple[str, str]] = []
        for entry in self.agent:
            if isinstance(entry, dict):
                if set(entry) != {"agent", "model"}:
                    raise ConfigError(
                        f"target {self.name!r} agent entries must have exactly "
                        "the keys 'agent' and 'model'"
                    )
                agent_name = entry["agent"]
                model = entry["model"]
            elif isinstance(entry, tuple) and len(entry) == 2:
                # An already-normalized ``(agent, model)`` pair, e.g. after a
                # ``dataclasses.replace`` on a loaded target.  TOML arrays are
                # lists, so a 2-element list is not a valid entry here.
                agent_name, model = entry
            else:
                raise ConfigError(
                    f"target {self.name!r} agent entries must be tables with "
                    "'agent' and 'model'"
                )
            if not isinstance(agent_name, str) or not agent_name:
                raise ConfigError(
                    f"target {self.name!r} agent entry 'agent' must be a "
                    "non-empty string"
                )
            if not isinstance(model, str) or not model:
                raise ConfigError(
                    f"target {self.name!r} agent entry 'model' must be a "
                    "non-empty string"
                )
            normalized_agent.append((agent_name, model))
        object.__setattr__(self, "agent", tuple(normalized_agent))
        if self.host_key_sha256 is not None:
            fp = self.host_key_sha256.strip()
            if not fp.startswith("SHA256:") or len(fp) < 12:
                raise ConfigError(
                    f"target {self.name!r} host_key_sha256 must look like 'SHA256:...'"
                )
            object.__setattr__(self, "host_key_sha256", fp)
        if self.route_host_key_sha256 is not None:
            fp = self.route_host_key_sha256.strip()
            if not fp.startswith("SHA256:") or len(fp) < 12:
                raise ConfigError(
                    f"target {self.name!r} route_host_key_sha256 must look like "
                    "'SHA256:...'"
                )
            object.__setattr__(self, "route_host_key_sha256", fp)
        if self.host_key_check not in ("on", "off", "accept-new"):
            raise ConfigError(
                f"target {self.name!r} host_key_check must be 'on', 'off' or 'accept-new'"
            )

    @property
    def needs_host_key(self) -> bool:
        """Only enroll a new host when there is no existing trust source."""
        return self.host_key_check == "accept-new" and not (self.host_key_sha256 or self.known_hosts)


@dataclass(frozen=True)
class ServerConfig:
    listen: str = "127.0.0.1"
    port: int = 2222
    request_timeout: float = 30.0
    exec_timeout: float = 900.0
    max_body_bytes: int = 256 * 1024 * 1024
    # Out-of-band client enrollment (see enrollment.py).  Approval is always an
    # explicit operator action; these only bound the unauthenticated surface.
    allow_enrollment: bool = False
    enroll_ttl: float = 600.0
    enroll_max_pending: int = 32


@dataclass(frozen=True)
class SSHConfig:
    connect_timeout: float = 10.0
    server_alive_interval: int = 30
    server_alive_count_max: int = 3
    internal_port_min: int = 31000
    internal_port_max: int = 31999
    config: str | None = None


@dataclass(frozen=True)
class SessionConfig:
    idle_timeout: float = 3600.0
    max_per_client: int = 16
    output_buffer_bytes: int = 4 * 1024 * 1024


def _default_client_slurm_policy() -> "ClientSlurmPolicy":
    # Imported lazily: slurm_policy imports the config types at module load.
    from .slurm_policy import empty_client_slurm_policy

    return empty_client_slurm_policy()


@dataclass(frozen=True)
class ClientConfig:
    client_id: str
    token_sha256: str
    targets: tuple[str, ...] = ()
    allow_all: bool = False
    label: str | None = None
    # Per-target private-job limits.  An absent key means
    # ``DEFAULT_JOB_LIMIT`` (one private Slurm job); ``0`` disables private
    # submissions for that target.  Shared jobs and PTY/exec/file operations
    # are never quota'd.  Only targets the client may access are accepted by
    # the loader.
    job_limits: dict[str, int] = field(default_factory=dict)
    # Frozen per-client Slurm grants/limits.  The default is the empty policy:
    # missing or empty grants deny all named queues, discovery and tests.
    slurm_policy: "ClientSlurmPolicy" = field(
        default_factory=_default_client_slurm_policy
    )

    def may_access(self, target: str) -> bool:
        return self.allow_all or target in self.targets

    def job_limit(self, target: str) -> int:
        """Effective private-job limit for ``target``.

        A configured value wins; an absent key resolves to
        :data:`DEFAULT_JOB_LIMIT` (1).  Quota code applies the target-kind rule
        (Slurm private jobs consume a slot; shared and non-Slurm/Docker jobs do
        not).  ``0`` disables private submissions.
        """
        return self.job_limits.get(target, DEFAULT_JOB_LIMIT)


@dataclass(frozen=True)
class GatewayConfig:
    server: ServerConfig
    ssh: SSHConfig
    sessions: SessionConfig
    targets: dict[str, TargetConfig]
    clients: dict[str, ClientConfig]
    token_file: str | None = None
    config_path: str | None = None
    # Absolute paths of the TOML files merged to produce this configuration,
    # in first-seen preorder (includes first, entry last).  Empty when the
    # entry file has no ``include`` key.  Useful for diagnostics.
    include_paths: tuple[str, ...] = ()
    raw: dict = field(default_factory=dict, repr=False)
    # Frozen policy snapshot built by the loader; a manually constructed
    # GatewayConfig can call ``load_policy_snapshot`` to derive one.
    policy_snapshot: "PolicySnapshot | None" = None
    resource_pools: Mapping[str, "ResourcePoolPolicy"] = field(
        default_factory=lambda: MappingProxyType({}), repr=False
    )
    draft_defaults: "DraftDefaults | None" = None
    pagination: "PaginationPolicy | None" = None


def _require_table(raw: dict, name: str) -> dict:
    value = raw.get(name, {})
    if not isinstance(value, dict):
        raise ConfigError(f"[{name}] must be a table")
    return value


def _int(value, key, default):
    try:
        return int(value) if value is not None else default
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"{key} must be an integer") from exc


def _float(value, key, default):
    try:
        return float(value) if value is not None else default
    except (TypeError, ValueError) as exc:
        raise ConfigError(f"{key} must be a number") from exc


_STRICT_TARGET_KEYS = frozenset(
    {
        "ssh_targets",
        "transport",
        "remote_host",
        "remote_port",
        "user",
        "container_user",
        "client_key",
        "client_public_key",
        "agent_path",
        "known_hosts",
        "host_key_sha256",
        "route_host_key_sha256",
        "host_key_algorithms",
        "host_key_check",
        "connect_mode",
        "job_transport",
        "sharing",
        "node_info",
        "agent",
        "interactive_auth",
        "provision_command",
        "provision_timeout",
        "close_command",
        "close_command_timeout",
        "connect_command",
        "connect_command_timeout",
        "connect_command_mode",
        "auto_connect",
        "connect_backoff_initial",
        "connect_backoff_max",
        "node",
        "allocation",
        "slurm",
        "container",
        "bundle",
        "root_mode",
        "root-mode",
        "clean_home",
        "clean-home",
        "home_base",
        "home-base",
        "environments",
        "login",
        "idle_stop",
        "cluster_id",
        "cluster-id",
    }
)


def _target_policy_from_config(
    target: TargetConfig,
    cluster_id: str | None,
    pools: Mapping[str, "ResourcePoolPolicy"] | None,
) -> "TargetSlurmPolicy | None":
    from .slurm_policy import TargetSlurmPolicy

    slurm = target.slurm
    has_new = slurm is not None and (
        slurm.resource_pool is not None
        or slurm.default_queue is not None
        or slurm.shared_queue is not None
        or slurm.shared_create_default
        or slurm.inspect is not None
        or slurm.discovery is not None
        or bool(slurm.tests)
        or bool(slurm.queues)
        or slurm.cluster_id is not None
    )
    if not has_new and cluster_id is None:
        return None
    resource_pool = slurm.resource_pool if slurm is not None else None
    default_queue = slurm.default_queue if slurm is not None else None
    shared_queue = slurm.shared_queue if slurm is not None else None
    shared_create_default = (
        slurm.shared_create_default if slurm is not None else False
    )
    inspect = slurm.inspect if slurm is not None else None
    discovery = slurm.discovery if slurm is not None else None
    tests = slurm.tests if slurm is not None else MappingProxyType({})
    queues = slurm.queues if slurm is not None else MappingProxyType({})
    if default_queue is not None:
        if not queues:
            raise ConfigError(
                f"target {target.name!r}: default-queue requires named queues"
            )
        if default_queue not in queues:
            raise ConfigError(
                f"target {target.name!r}: default-queue references an unknown queue"
            )
    if queues and default_queue is None:
        raise ConfigError(
            f"target {target.name!r}: named queues require an explicit default-queue"
        )
    if shared_queue is not None:
        if not queues:
            raise ConfigError(
                f"target {target.name!r}: shared-queue requires named queues"
            )
        if shared_queue not in queues:
            raise ConfigError(
                f"target {target.name!r}: shared-queue references an unknown queue"
            )
    if resource_pool is not None:
        if pools is None or resource_pool not in pools:
            raise ConfigError(
                f"target {target.name!r}: references unknown resource pool "
                f"{resource_pool!r}"
            )
    if queues and resource_pool is None:
        raise ConfigError(
            f"target {target.name!r}: named queues require a resource-pool"
        )
    if tests and resource_pool is None:
        raise ConfigError(
            f"target {target.name!r}: test policies require a resource-pool"
        )
    if (discovery is not None or tests or resource_pool is not None) and cluster_id is None:
        raise ConfigError(
            f"target {target.name!r}: discovery, test and pooled targets require cluster_id"
        )
    return TargetSlurmPolicy(
        cluster_id=cluster_id,
        resource_pool=resource_pool,
        default_queue=default_queue,
        shared_queue=shared_queue,
        shared_create_default=shared_create_default,
        inspect=inspect,
        queues=queues,
        discovery=discovery,
        tests=tests,
    )


def _load_target(
    name: str,
    value: dict,
    ssh: SSHConfig,
    *,
    strict: bool = False,
    pools: Mapping[str, "ResourcePoolPolicy"] | None = None,
) -> TargetConfig:
    validate_target_name(name)
    if not isinstance(value, dict):
        raise ConfigError(f"[targets.{name}] must be a table")
    if strict:
        _reject_unknown_keys(value, _STRICT_TARGET_KEYS, f"targets.{name}")
        _check_duplicate_aliases(
            value,
            (
                ("root_mode", "root-mode"),
                ("clean_home", "clean-home"),
                ("home_base", "home-base"),
                ("cluster_id", "cluster-id"),
            ),
            f"targets.{name}",
        )

    target_cluster_id = None
    if "cluster_id" in value or "cluster-id" in value:
        target_cluster_id = validate_literal_name(
            value.get("cluster_id", value.get("cluster-id")),
            what="cluster id",
        )

    if "node_info" in value and not isinstance(value.get("node_info"), list):
        raise ConfigError(f"target {name!r} node_info must be a list of strings")

    if "agent" in value and not isinstance(value.get("agent"), (list, tuple)):
        raise ConfigError(f"target {name!r} agent must be a list of tables")

    # Absent means "let the SSH config alias or local account decide"; an
    # explicit empty string is treated the same as absent.
    user = value.get("user", "")
    has_ssh_targets = "ssh_targets" in value
    ssh_targets = tuple(value.get("ssh_targets", ()))
    kind = value.get("transport")
    if kind is None:
        # An explicit ssh_targets key (even empty) selects tunnel transport and
        # is then validated to be non-empty; absence selects direct transport.
        kind = "tunnel" if has_ssh_targets else "direct"
    remote_host = value.get("remote_host", "127.0.0.1")
    remote_port = _int(value.get("remote_port"), f"targets.{name}.remote_port", 2222)

    transport = TransportConfig(
        kind=kind,
        remote_host=remote_host,
        remote_port=remote_port,
        ssh_targets=ssh_targets,
        proxy_jump=value.get("proxy_jump"),
    )
    node = _load_node_config(name, value.get("node"))
    allocation = _load_allocation_config(name, value.get("allocation"))
    slurm = _load_slurm_config(
        name,
        value.get("slurm"),
        node=node,
        allocation=allocation,
        strict=strict,
    )
    if slurm is not None and slurm.cluster_id is not None:
        if target_cluster_id is not None:
            raise ConfigError(
                f"[targets.{name}] sets cluster id in both the target and slurm tables"
            )
        target_cluster_id = slurm.cluster_id

    target = TargetConfig(
        name=name,
        user=user,
        transport=transport,
        container_user=value.get("container_user"),
        client_key=value.get("client_key"),
        client_public_key=value.get("client_public_key"),
        agent_path=value.get("agent_path"),
        known_hosts=value.get("known_hosts"),
        host_key_sha256=value.get("host_key_sha256"),
        route_host_key_sha256=value.get("route_host_key_sha256"),
        host_key_algorithms=tuple(value.get("host_key_algorithms", ())),
        host_key_check=value.get("host_key_check", "on"),
        connect_mode=value.get("connect_mode", "shared"),
        job_transport=value.get("job_transport", "direct"),
        sharing=value.get("sharing", "unknown"),
        node_info=tuple(value.get("node_info", ())),
        agent=value.get("agent", ()),
        interactive_auth=bool(value.get("interactive_auth", False)),
        provision_command=tuple(value.get("provision_command", ())),
        provision_timeout=_float(
            value.get("provision_timeout"), "provision_timeout", 900.0
        ),
        close_command=tuple(value.get("close_command", ())),
        close_command_timeout=_float(
            value.get("close_command_timeout"), "close_command_timeout", 120.0
        ),
        connect_command=tuple(value.get("connect_command", ())),
        connect_command_timeout=_float(
            value.get("connect_command_timeout"), "connect_command_timeout", 120.0
        ),
        connect_command_mode=value.get("connect_command_mode", "on_failure"),
        auto_connect=bool(value.get("auto_connect", False)),
        connect_backoff_initial=_float(
            value.get("connect_backoff_initial"), "connect_backoff_initial", 1.0
        ),
        connect_backoff_max=_float(
            value.get("connect_backoff_max"), "connect_backoff_max", 60.0
        ),
        node=node,
        allocation=allocation,
        slurm=slurm,
        container=_load_container_config(name, value.get("container")),
        bundle=_load_bundle_config(name, value.get("bundle")),
        root_mode=value.get("root_mode", value.get("root-mode", "fakeroot")),
        clean_home=value.get("clean_home", value.get("clean-home")),
        home_base=value.get("home_base", value.get("home-base")),
        idle_stop=_float(value.get("idle_stop"), f"targets.{name}.idle_stop", 0.0),
    )
    policy = _target_policy_from_config(target, target_cluster_id, pools)
    if policy is not None:
        target = replace(target, slurm_policy=policy)
        from .slurm_policy import validate_target_policy

        validate_target_policy(target)
    return target


# What an environment may set.  Everything else describes the machine or the
# login and therefore comes from the target.
_ENVIRONMENT_CONTAINER_KEYS = frozenset(
    {"image", "gpus", "host-home", "sandbox", "build-location", "cpus", "memory"}
)
_ENVIRONMENT_TARGET_KEYS = frozenset(
    {"auto_connect", "host_key_sha256", "idle_stop", "node_info"}
)
# What an environment must not inherit: the commands and the key pin belong to
# the target's own container, and a shared host home would join what the
# environments separate.
_NOT_INHERITED = frozenset(
    {
        "environments",
        "auto_connect",
        "close_command",
        "connect_command",
        "connect_command_mode",
        "host_key_sha256",
        "provision_command",
    }
)


def _environment_tables(target: str, value: object) -> dict[str, dict]:
    """Return ``full name -> table`` for the environments a target declares."""
    tables = value.get("environments", {}) if isinstance(value, dict) else {}
    if not isinstance(tables, dict):
        raise ConfigError(f"[targets.{target}.environments] must be a table")
    return {f"{target}.{name}": table for name, table in tables.items()}


def _configured_names(raw: dict) -> list[str]:
    """Every name a client can be given: targets and their environments."""
    names: list[str] = []
    for target, value in _require_table(raw, "targets").items():
        names += [target, *_environment_tables(target, value)]
    return names


def _load_environment(
    name: str,
    table: dict,
    base: TargetConfig,
    base_raw: dict,
    ssh: SSHConfig,
    *,
    strict: bool = False,
    pools: Mapping[str, "ResourcePoolPolicy"] | None = None,
) -> TargetConfig:
    """Build one environment: the target's settings with its own container."""
    where = f"environment {name!r}"
    if not isinstance(table, dict):
        raise ConfigError(f"{where} must be a table")
    unknown = set(table) - _ENVIRONMENT_CONTAINER_KEYS - _ENVIRONMENT_TARGET_KEYS
    if unknown:
        raise ConfigError(f"{where} has unknown key(s): {', '.join(sorted(unknown))}")
    raw = {k: v for k, v in base_raw.items() if k not in _NOT_INHERITED}
    raw.update({k: v for k, v in table.items() if k in _ENVIRONMENT_TARGET_KEYS})
    raw["container"] = {
        **{k: v for k, v in base_raw["container"].items() if k != "host-home"},
        **{k: v for k, v in table.items() if k in _ENVIRONMENT_CONTAINER_KEYS},
    }
    if base.home_base:
        raw.pop("home-base", None)
        raw["home_base"] = f"{base.home_base.rstrip('/')}/{name}"
    return replace(
        _load_target(name, raw, ssh, strict=strict, pools=pools),
        login=base.name,
        idle_stop=_float(raw.get("idle_stop"), f"{where} idle_stop", 0.0),
    )


def _validate_pool_memberships(targets: Mapping[str, TargetConfig]) -> None:
    by_cluster: dict[str, set[str | None]] = {}
    for target in targets.values():
        policy = target.slurm_policy
        if policy is None or policy.cluster_id is None:
            continue
        by_cluster.setdefault(policy.cluster_id, set()).add(policy.resource_pool)
    for cluster_id, pool_refs in sorted(by_cluster.items()):
        if len(pool_refs) > 1:
            raise ConfigError(
                f"targets sharing cluster_id {cluster_id!r} must reference the "
                "same resource-pool"
            )


def _load_targets(
    raw: dict,
    ssh: SSHConfig,
    *,
    strict: bool = False,
    pools: Mapping[str, "ResourcePoolPolicy"] | None = None,
) -> dict[str, TargetConfig]:
    """Load every target and, as targets of their own, its environments."""
    targets: dict[str, TargetConfig] = {}
    names = _configured_names(raw)
    for name in names:
        if names.count(name) > 1:
            raise ConfigError(
                f"{name!r} names more than one target or environment; "
                "each needs a unique name"
            )
    for name, value in _require_table(raw, "targets").items():
        target = _load_target(name, value, ssh, strict=strict, pools=pools)
        environments = _environment_tables(name, value)
        if environments and (target.bundle is None or target.container is None):
            raise ConfigError(
                f"target {name!r} environments require a [targets.{name}.container] "
                f"and a [targets.{name}.bundle] block"
            )
        targets[name] = replace(target, login=name) if environments else target
        for full_name, table in environments.items():
            targets[full_name] = _load_environment(
                full_name, table, target, value, ssh, strict=strict, pools=pools
            )
    _validate_pool_memberships(targets)
    return targets


def _coerce_job_limit(value: object, where: str) -> int:
    """Validate one ``job_limits`` value: a non-negative integer, not a bool."""
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ConfigError(f"{where} must be a non-negative integer")
    return value


def _load_job_limits(
    client_id: str,
    raw: object,
    targets: dict[str, TargetConfig],
    allow_all: bool,
    allowed: tuple[str, ...],
) -> dict[str, int]:
    """Parse and validate ``[clients.<id>.job_limits]``.

    Every key must be a configured target the client may access (``allow_all``
    lifts the second check).  Values are non-negative integers; booleans,
    floats and strings are rejected.  An empty/absent table yields ``{}`` so
    the default resolution in :meth:`ClientConfig.job_limit` applies.
    """
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise ConfigError(f"[clients.{client_id}].job_limits must be a table")
    limits: dict[str, int] = {}
    for key, value in raw.items():
        target = str(key)
        where = f"[clients.{client_id}].job_limits[{target!r}]"
        if target not in targets:
            raise ConfigError(f"{where} references unknown target {target!r}")
        if not allow_all and target not in allowed:
            raise ConfigError(
                f"{where} target {target!r} is not in the client's targets list"
            )
        limits[target] = _coerce_job_limit(value, where)
    return limits


def parse_job_limits(
    entries: list[str] | tuple[str, ...] | None,
) -> dict[str, int]:
    """Parse repeatable ``--job-limit TARGET=N`` approval entries.

    This validates syntax only (``TARGET`` name shape and a non-negative
    integer ``N``); target existence and client authorization are checked when
    the limits are written by :func:`append_client` and reloaded.  A repeated
    target keeps the last value.
    """
    limits: dict[str, int] = {}
    for entry in entries or ():
        if not isinstance(entry, str):
            raise ConfigError(f"invalid job limit {entry!r}; expected TARGET=N")
        target, sep, raw = entry.partition("=")
        target = target.strip()
        raw = raw.strip()
        if not sep or not target or not raw:
            raise ConfigError(f"invalid job limit {entry!r}; expected TARGET=N")
        try:
            value = int(raw, 10)
        except ValueError as exc:
            raise ConfigError(
                f"invalid job limit {entry!r}; N must be an integer"
            ) from exc
        if value < 0:
            raise ConfigError(f"invalid job limit {entry!r}; N must be >= 0")
        validate_target_name(target)
        limits[target] = value
    return limits


_STRICT_CLIENT_KEYS = frozenset(
    {
        "token",
        "token_hash",
        "targets",
        "label",
        "job_limits",
        "allowed_queues",
        "queue_limits",
        "slurm_discovery",
        "slurm_tests",
        "shared_create",
        "resource_limits",
    }
)

_RESOURCE_LIMIT_DIMS = {
    "max-active-jobs": "max_active_jobs",
    "max-total-nodes": "max_total_nodes",
    "max-total-gpus": "max_total_gpus",
    "max-total-cpus": "max_total_cpus",
    "max-total-memory": "max_total_memory_mib",
}


def _client_target_ref(
    where: str,
    target: object,
    targets: Mapping[str, TargetConfig],
    allow_all: bool,
    allowed: tuple[str, ...],
) -> str:
    if not isinstance(target, str):
        raise ConfigError(f"{where} must reference a target by name")
    target = validate_target_name(target)
    if target not in targets:
        raise ConfigError(f"{where} references unknown target {target!r}")
    if not allow_all and target not in allowed:
        raise ConfigError(
            f"{where} target {target!r} is not in the client's targets list"
        )
    return target


def _load_allowed_queues(
    client_id: str,
    raw: object,
    targets: Mapping[str, TargetConfig],
    allow_all: bool,
    allowed: tuple[str, ...],
) -> Mapping[str, frozenset[str]]:
    if raw is None:
        return MappingProxyType({})
    if not isinstance(raw, dict):
        raise ConfigError(f"[clients.{client_id}].allowed_queues must be a table")
    result: dict[str, frozenset[str]] = {}
    for target_key, value in raw.items():
        target = _client_target_ref(
            f"[clients.{client_id}].allowed_queues[{target_key!r}]",
            target_key,
            targets,
            allow_all,
            allowed,
        )
        where = f"[clients.{client_id}].allowed_queues[{target!r}]"
        if not isinstance(value, (list, tuple)) or isinstance(value, str):
            raise ConfigError(f"{where} must be an array of queue aliases")
        policy = targets[target].slurm_policy
        known_queues = set(policy.queues) if policy is not None else set()
        queues: list[str] = []
        for entry in value:
            alias = validate_target_name(entry)
            if alias in queues:
                raise ConfigError(f"{where} contains duplicate queue {alias!r}")
            if alias not in known_queues:
                raise ConfigError(f"{where} references unknown queue {alias!r}")
            queues.append(alias)
        result[target] = frozenset(queues)
    return MappingProxyType(result)


def _load_queue_limits(
    client_id: str,
    raw: object,
    targets: Mapping[str, TargetConfig],
    allow_all: bool,
    allowed: tuple[str, ...],
) -> Mapping[str, Mapping[str, int]]:
    if raw is None:
        return MappingProxyType({})
    if not isinstance(raw, dict):
        raise ConfigError(f"[clients.{client_id}].queue_limits must be a table")
    result: dict[str, Mapping[str, int]] = {}
    for target_key, value in raw.items():
        target = _client_target_ref(
            f"[clients.{client_id}].queue_limits[{target_key!r}]",
            target_key,
            targets,
            allow_all,
            allowed,
        )
        where = f"[clients.{client_id}].queue_limits[{target!r}]"
        if not isinstance(value, dict):
            raise ConfigError(f"{where} must be a table of queue -> limit")
        policy = targets[target].slurm_policy
        known_queues = set(policy.queues) if policy is not None else set()
        limits: dict[str, int] = {}
        for queue_key, limit in value.items():
            alias = validate_target_name(queue_key)
            if alias not in known_queues:
                raise ConfigError(
                    f"{where} references unknown queue {alias!r}"
                )
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
                raise ConfigError(
                    f"{where}[{alias!r}] must be a non-negative integer"
                )
            if limit > MAX_POLICY_COUNT:
                raise ConfigError(f"{where}[{alias!r}] is out of range")
            limits[alias] = limit
        result[target] = MappingProxyType(limits)
    return MappingProxyType(result)


def _load_partition_grants(
    client_id: str,
    key_name: str,
    raw: object,
    targets: Mapping[str, TargetConfig],
    allow_all: bool,
    allowed: tuple[str, ...],
    *,
    allow_all_visible: bool,
) -> Mapping[str, frozenset[str]]:
    if raw is None:
        return MappingProxyType({})
    if not isinstance(raw, dict):
        raise ConfigError(f"[clients.{client_id}].{key_name} must be a table")
    result: dict[str, frozenset[str]] = {}
    for target_key, value in raw.items():
        target = _client_target_ref(
            f"[clients.{client_id}].{key_name}[{target_key!r}]",
            target_key,
            targets,
            allow_all,
            allowed,
        )
        where = f"[clients.{client_id}].{key_name}[{target!r}]"
        if not isinstance(value, (list, tuple)) or isinstance(value, str):
            raise ConfigError(f"{where} must be an array of partition names")
        if any(not isinstance(entry, str) for entry in value):
            raise ConfigError(f"{where} must contain only partition names")
        if ALL_VISIBLE_DISCOVERY in value:
            if not allow_all_visible:
                raise ConfigError(
                    f"{where}: {ALL_VISIBLE_DISCOVERY!r} is not allowed for tests"
                )
            if len(value) != 1:
                raise ConfigError(
                    f"{where}: {ALL_VISIBLE_DISCOVERY!r} must be the sole list element"
                )
            result[target] = frozenset({ALL_VISIBLE_DISCOVERY})
            continue
        names: list[str] = []
        for entry in value:
            name = validate_literal_name(entry, what="partition name")
            if name in names:
                raise ConfigError(f"{where} contains duplicate {name!r}")
            names.append(name)
        result[target] = frozenset(names)
    return MappingProxyType(result)


def _load_shared_create_grants(
    client_id: str,
    raw: object,
    targets: Mapping[str, TargetConfig],
    allow_all: bool,
    allowed: tuple[str, ...],
) -> Mapping[str, bool]:
    if raw is None:
        return MappingProxyType({})
    if not isinstance(raw, dict):
        raise ConfigError(f"[clients.{client_id}].shared_create must be a table")
    result: dict[str, bool] = {}
    for target_key, value in raw.items():
        target = _client_target_ref(
            f"[clients.{client_id}].shared_create[{target_key!r}]",
            target_key,
            targets,
            allow_all,
            allowed,
        )
        if not isinstance(value, bool):
            raise ConfigError(
                f"[clients.{client_id}].shared_create[{target!r}] must be true or false"
            )
        result[target] = value
    return MappingProxyType(result)


def _load_client_resource_limits(
    client_id: str,
    raw: object,
    pools: Mapping[str, "ResourcePoolPolicy"],
) -> Mapping[str, Mapping[str, int]]:
    if raw is None:
        return MappingProxyType({})
    if not isinstance(raw, dict):
        raise ConfigError(f"[clients.{client_id}].resource_limits must be a table")
    result: dict[str, Mapping[str, int]] = {}
    for pool_key, value in raw.items():
        pool_name = validate_literal_name(pool_key, what="resource pool name")
        where = f"[clients.{client_id}].resource_limits[{pool_name!r}]"
        if pool_name not in pools:
            raise ConfigError(f"{where} references unknown resource pool {pool_name!r}")
        if not isinstance(value, dict):
            raise ConfigError(f"{where} must be a table")
        _reject_unknown_keys(value, set(_RESOURCE_LIMIT_DIMS), where)
        pool = pools[pool_name]
        limits: dict[str, int] = {}
        for key, raw_limit in value.items():
            if key == "max-total-memory":
                parsed = parse_limit_memory_mib(raw_limit, where=f"{where}.{key}")
            else:
                parsed = _validate_positive_int(
                    raw_limit, f"{where}.{key}", allow_zero=True
                )
            pool_max = getattr(pool, _RESOURCE_LIMIT_DIMS[key])
            if parsed > pool_max:
                raise ConfigError(
                    f"{where}.{key} must not exceed the pool maximum {pool_max}"
                )
            limits[key] = parsed
        result[pool_name] = MappingProxyType(limits)
    return MappingProxyType(result)


def _load_client_slurm_policy(
    client_id: str,
    value: Mapping[str, Any],
    targets: Mapping[str, TargetConfig],
    allow_all: bool,
    allowed: tuple[str, ...],
    pools: Mapping[str, "ResourcePoolPolicy"],
) -> "ClientSlurmPolicy":
    from .slurm_policy import ClientSlurmPolicy

    return ClientSlurmPolicy(
        allowed_queues=_load_allowed_queues(
            client_id, value.get("allowed_queues"), targets, allow_all, allowed
        ),
        queue_limits=_load_queue_limits(
            client_id, value.get("queue_limits"), targets, allow_all, allowed
        ),
        slurm_discovery=_load_partition_grants(
            client_id,
            "slurm_discovery",
            value.get("slurm_discovery"),
            targets,
            allow_all,
            allowed,
            allow_all_visible=True,
        ),
        slurm_tests=_load_partition_grants(
            client_id,
            "slurm_tests",
            value.get("slurm_tests"),
            targets,
            allow_all,
            allowed,
            allow_all_visible=False,
        ),
        shared_create=_load_shared_create_grants(
            client_id, value.get("shared_create"), targets, allow_all, allowed
        ),
        resource_limits=_load_client_resource_limits(
            client_id, value.get("resource_limits"), pools
        ),
    )


def _load_clients(
    raw: dict,
    targets: dict[str, TargetConfig],
    external_hashes: dict[str, str] | None = None,
    *,
    strict: bool = False,
    pools: Mapping[str, "ResourcePoolPolicy"] | None = None,
) -> dict[str, ClientConfig]:
    external_hashes = external_hashes or {}
    pools = pools or MappingProxyType({})
    clients: dict[str, ClientConfig] = {}
    # ``sha256:...`` -> first client id that claimed it.  Built incrementally so
    # insertion order (and therefore the pair named in an error) is deterministic.
    seen_hashes: dict[str, str] = {}
    table = _require_table(raw, "clients")
    for client_id, value in table.items():
        validate_target_name(client_id)
        if not isinstance(value, dict):
            raise ConfigError(f"[clients.{client_id}] must be a table")
        if strict:
            _reject_unknown_keys(value, _STRICT_CLIENT_KEYS, f"clients.{client_id}")
        token_hash = value.get("token_hash")
        token = value.get("token")
        if token_hash is None and token is None:
            # Fall back to a token supplied by the external tokens file.
            token_hash = external_hashes.get(client_id)
        if token_hash is None and token is not None:
            from .auth import hash_token

            token_hash = hash_token(token)
        if token_hash is None:
            raise ConfigError(
                f"[clients.{client_id}] needs token_hash, token, or an entry in the tokens file"
            )
        if not str(token_hash).startswith("sha256:"):
            raise ConfigError(
                f"[clients.{client_id}] token_hash must look like 'sha256:...'"
            )
        targets_raw = value.get("targets", ())
        if not isinstance(targets_raw, (list, tuple)) or isinstance(targets_raw, str):
            raise ConfigError(f"[clients.{client_id}] targets must be an array")
        allowed = tuple(targets_raw)
        for target in allowed:
            if target != "*" and target not in targets:
                raise ConfigError(
                    f"[clients.{client_id}] references unknown target {target!r}"
                )
        allow_all = "*" in allowed
        job_limits = _load_job_limits(
            client_id, value.get("job_limits"), targets, allow_all, allowed
        )
        slurm_policy = _load_client_slurm_policy(
            client_id, value, targets, allow_all, allowed, pools
        )
        label = value.get("label")
        previous = seen_hashes.get(token_hash)
        if previous is not None:
            raise ConfigError(
                f"clients {previous!r} and {client_id!r} share the same token; "
                "each client needs a unique token"
            )
        seen_hashes[token_hash] = client_id
        clients[client_id] = ClientConfig(
            client_id=client_id,
            token_sha256=token_hash,
            targets=tuple(t for t in allowed if t != "*"),
            allow_all=allow_all,
            label=str(label) if label is not None else None,
            job_limits=job_limits,
            slurm_policy=slurm_policy,
        )
    return clients


def _token_hashes_from_file_table(table: dict) -> dict[str, str]:
    """Normalize a tokens table into ``client_id -> sha256:hash``.

    Accepted shapes::

        [tokens]
        "alpaka" = "plaintext-token"          # key is the client id

        [tokens]
        "alpaka" = "sha256:<hex>"             # value already hashed

        [tokens]
        "sha256:<hex>" = "alpaka"             # legacy reverse form
    """
    from .auth import hash_token

    result: dict[str, str] = {}
    for key, value in table.items():
        key, value = str(key), str(value)
        if key.startswith("sha256:"):
            result[value] = key
        elif value.startswith("sha256:"):
            result[key] = value
        else:
            result[key] = hash_token(value)
    return result


def _is_environment_path(path: tuple[str, ...]) -> bool:
    return len(path) == 4 and path[0] == "targets" and path[2] == "environments"


def _flatten_table(
    body: dict, prefix: tuple[str, ...] = ()
) -> dict[tuple[str, ...], object]:
    """Flatten a nested table into ``('a', 'b', 'c') -> scalar`` leaf paths.

    Paths are tuples because a quoted key may contain a dot, as the name of an
    environment does.  Empty inner tables are omitted so a file that contributes
    nothing (e.g. only comments) never collides with another.  An environment is
    the exception: an empty one means "everything as in the target".
    """
    out: dict[tuple[str, ...], object] = {}
    for key, value in body.items():
        path = prefix + (str(key),)
        if isinstance(value, dict) and (value or not _is_environment_path(path)):
            out.update(_flatten_table(value, path))
        else:
            out[path] = value
    return out


def _set_leaf(root: dict, parts: tuple[str, ...], value: object) -> None:
    """Set the value at path ``parts`` in place, creating tables."""
    cur = root
    for part in parts[:-1]:
        nxt = cur.get(part)
        if not isinstance(nxt, dict):
            nxt = {}
            cur[part] = nxt
        cur = nxt
    leaf = parts[-1]
    if leaf in cur and cur[leaf] != value:
        raise ConfigError(
            f"duplicate configuration value {'.'.join(parts)!r} "
            "(internal merge conflict)"
        )
    cur[leaf] = value


def _load_toml_files(
    root_path: Path,
) -> tuple[dict, list[Path], dict[tuple[str, ...], Path]]:
    """Parse the TOML at ``root_path`` and every file its ``include`` chain
    references, and merge them into one raw table.

    Relative include paths resolve against the declaring file's directory
    (never the process CWD); absolute paths are used as-is.  Each file is
    visited exactly once; a cycle and a missing file are ``ConfigError``s.
    Two files that set the same leaf path are rejected with both file names
    in the message.  ``include`` keys themselves are stripped from the
    merged result, so the rest of ``parse_config`` sees a single ordinary
    gateway table.  The returned ordered list contains only the *included*
    files, in first-seen preorder (the entry file is excluded because it is
    reported separately via ``GatewayConfig.config_path``); for an
    include-free configuration it is empty. The source map identifies the
    file declaring each leaf, including a target split over several files.
    """
    merged: dict = {}
    sources: dict[tuple[str, ...], Path] = {}
    order: list[Path] = []
    visiting: list[Path] = []
    seen: set[Path] = set()

    def rec(p: Path) -> None:
        if p in seen:
            return
        if p in visiting:
            chain = " -> ".join([str(x) for x in visiting] + [str(p)])
            raise ConfigError(f"include cycle detected: {chain}")
        visiting.append(p)
        try:
            with p.open("rb") as handle:
                raw = tomllib.load(handle)
        except FileNotFoundError as exc:
            raise ConfigError(f"configuration file not found: {p}") from exc
        except tomllib.TOMLDecodeError as exc:
            raise ConfigError(f"malformed TOML in {p}: {exc}") from exc
        includes = raw.get("include", [])
        if not (
            isinstance(includes, list) and all(isinstance(e, str) for e in includes)
        ):
            raise ConfigError(
                f"in {p}: 'include' must be a list of file path strings"
            )
        for entry in includes:
            child = Path(entry)
            if not child.is_absolute():
                child = p.parent / entry
            child = child.resolve()
            rec(child)
        body = {k: v for k, v in raw.items() if k != "include"}
        for leaf, val in _flatten_table(body).items():
            if leaf in sources:
                prev = sources[leaf]
                raise ConfigError(
                    f"duplicate configuration value {'.'.join(leaf)!r}: "
                    f"defined in both {prev} and {p}"
                )
            sources[leaf] = p
            _set_leaf(merged, leaf, val)
        visiting.pop()
        seen.add(p)
        order.append(p)

    rec(root_path)
    # ``include_paths`` records only *included* files, not the entry (the
    # entry is already reported via ``GatewayConfig.config_path``).  An
    # include-free configuration yields an empty tuple, which also hands out
    # the back-compat guarantee that "nothing was included".
    if order and order[-1] == root_path:
        order.pop()
    return merged, order, sources


def load_config(
    path: str | Path | None = None, token_file: str | Path | None = None
) -> GatewayConfig:
    """Read a TOML gateway config (with optional ``include``) and validate it.

    When the entry file carries a top-level ``include = [...]`` list, each
    list entry is parsed independently (relative paths resolve against the
    declaring file's directory; absolute paths are used as-is), then the
    parsed tables are merged.  A naive ``dict.update`` would silently override,
    so duplicates are rejected instead: two files assigning the same leaf
    ``dotted.key`` raise a ``ConfigError`` that names both source files.
    A missing include file or a cycle in the include graph is also an error.
    Files are visited depth-first; an include listed more than once applies
    only once (first-seen wins), so a diamond include with no cycle is OK.

    ``GatewayConfig.include_paths`` records every *included* file in
    first-seen preorder; it is empty when the entry file has no ``include``
    key (back-compat with single-file configs).  ``GatewayConfig.config_path``
    is always the entry the operator named, not a base path for the graph.
    """
    path = Path(path) if path is not None else default_config_path()
    merged, ordered, _ = _load_toml_files(path)
    return parse_config(
        merged,
        config_path=str(path),
        token_file=str(token_file) if token_file else None,
        include_paths=tuple(str(p) for p in ordered),
    )


_STRICT_ROOT_KEYS = frozenset(
    {
        "server",
        "ssh",
        "sessions",
        "auth",
        "clients",
        "targets",
        "resource_pools",
        "drafts",
        "pagination",
        "include",
    }
)
_STRICT_SERVER_KEYS = frozenset(
    {
        "listen",
        "port",
        "request_timeout",
        "exec_timeout",
        "max_body_bytes",
        "allow_enrollment",
        "enroll_ttl",
        "enroll_max_pending",
    }
)
_STRICT_SSH_KEYS = frozenset(
    {
        "connect_timeout",
        "server_alive_interval",
        "server_alive_count_max",
        "internal_port_min",
        "internal_port_max",
        "config",
    }
)
_STRICT_SESSION_KEYS = frozenset(
    {"idle_timeout", "max_per_client", "output_buffer_bytes"}
)
_STRICT_AUTH_KEYS = frozenset({"token_file"})


def _has_new_policy(raw: Mapping[str, Any]) -> bool:
    if any(key in raw for key in NEW_ROOT_TABLES):
        return True
    targets = raw.get("targets")
    if isinstance(targets, dict):
        for value in targets.values():
            if not isinstance(value, dict):
                continue
            if any(key in value for key in NEW_TARGET_KEYS):
                return True
            slurm = value.get("slurm")
            if isinstance(slurm, dict) and any(
                key in slurm for key in NEW_SLURM_KEYS
            ):
                return True
    clients = raw.get("clients")
    if isinstance(clients, dict):
        for value in clients.values():
            if isinstance(value, dict) and any(
                key in value for key in NEW_CLIENT_KEYS
            ):
                return True
    return False


def _load_resource_pools(raw: object) -> Mapping[str, "ResourcePoolPolicy"]:
    from .slurm_policy import PoolLimits, ResourcePoolPolicy

    if raw is None:
        return MappingProxyType({})
    if not isinstance(raw, dict):
        raise ConfigError("[resource_pools] must be a table")
    root_allowed = {
        "max-active-jobs",
        "max-total-nodes",
        "max-total-gpus",
        "max-total-cpus",
        "max-total-memory",
        "max-submissions-per-minute",
        "max-inspections-per-minute",
        "max-tests-per-minute",
        "partitions",
    }
    root_required = root_allowed - {"partitions"}
    partition_allowed = {
        "max-active-jobs",
        "max-total-nodes",
        "max-total-gpus",
        "max-total-cpus",
        "max-total-memory",
    }
    pools: dict[str, ResourcePoolPolicy] = {}
    for pool_key, table in raw.items():
        pool_name = validate_literal_name(pool_key, what="resource pool name")
        where = f"resource_pools.{pool_name}"
        if not isinstance(table, dict):
            raise ConfigError(f"[{where}] must be a table")
        _reject_unknown_keys(table, root_allowed, where)
        for required in sorted(root_required):
            if required not in table:
                raise ConfigError(f"[{where}] requires {required!r}")
        active = _validate_positive_int(
            table["max-active-jobs"], f"{where}.max-active-jobs"
        )
        nodes = _validate_positive_int(
            table["max-total-nodes"], f"{where}.max-total-nodes"
        )
        gpus = _validate_positive_int(
            table["max-total-gpus"], f"{where}.max-total-gpus", allow_zero=True
        )
        cpus = _validate_positive_int(
            table["max-total-cpus"], f"{where}.max-total-cpus"
        )
        memory = parse_memory_mib_exact(
            table["max-total-memory"], where=f"{where}.max-total-memory"
        )
        submissions = _validate_positive_int(
            table["max-submissions-per-minute"],
            f"{where}.max-submissions-per-minute",
        )
        inspections = _validate_positive_int(
            table["max-inspections-per-minute"],
            f"{where}.max-inspections-per-minute",
        )
        tests = _validate_positive_int(
            table["max-tests-per-minute"], f"{where}.max-tests-per-minute"
        )
        root_values = {
            "max-active-jobs": active,
            "max-total-nodes": nodes,
            "max-total-gpus": gpus,
            "max-total-cpus": cpus,
            "max-total-memory": memory,
        }
        partitions_raw = table.get("partitions", {})
        if not isinstance(partitions_raw, dict):
            raise ConfigError(f"[{where}.partitions] must be a table")
        partitions: dict[str, PoolLimits] = {}
        for part_key, part_table in partitions_raw.items():
            partition = validate_literal_name(part_key, what="partition name")
            sub_where = f"{where}.partitions.{partition}"
            if not isinstance(part_table, dict):
                raise ConfigError(f"[{sub_where}] must be a table")
            _reject_unknown_keys(part_table, partition_allowed, sub_where)
            dims: dict[str, int | None] = {}
            for key in sorted(partition_allowed):
                if key not in part_table:
                    dims[key] = None
                    continue
                if key == "max-total-memory":
                    parsed = parse_limit_memory_mib(
                        part_table[key], where=f"{sub_where}.{key}"
                    )
                else:
                    parsed = _validate_positive_int(
                        part_table[key], f"{sub_where}.{key}", allow_zero=True
                    )
                if parsed > root_values[key]:
                    raise ConfigError(
                        f"{sub_where}.{key} must not exceed the pool maximum "
                        f"{root_values[key]}"
                    )
                dims[key] = parsed
            partitions[partition] = PoolLimits(
                max_active_jobs=dims["max-active-jobs"],
                max_total_nodes=dims["max-total-nodes"],
                max_total_gpus=dims["max-total-gpus"],
                max_total_cpus=dims["max-total-cpus"],
                max_total_memory_mib=dims["max-total-memory"],
            )
        pools[pool_name] = ResourcePoolPolicy(
            name=pool_name,
            max_active_jobs=active,
            max_total_nodes=nodes,
            max_total_gpus=gpus,
            max_total_cpus=cpus,
            max_total_memory_mib=memory,
            max_submissions_per_minute=submissions,
            max_inspections_per_minute=inspections,
            max_tests_per_minute=tests,
            partitions=MappingProxyType(partitions),
        )
    return MappingProxyType(pools)


_DRAFT_FIELD_KEYS = {
    "lifetime-minutes": ("lifetime_minutes", False, False),
    "max-live-per-principal-per-source": (
        "max_live_per_principal_per_source",
        False,
        False,
    ),
    "max-live-total-per-principal": (
        "max_live_total_per_principal",
        False,
        False,
    ),
    "max-revisions": ("max_revisions", False, False),
    "attempt-budget": ("attempt_budget", False, False),
    "min-interval-seconds": ("min_interval_seconds", False, True),
    "test-only-concurrency-per-route": (
        "test_only_concurrency_per_route",
        False,
        False,
    ),
    "process-kill-grace-seconds": ("process_kill_grace_seconds", False, True),
    "max-stale-display-seconds": ("max_stale_display_seconds", False, True),
    "response-max-bytes": ("response_max_bytes", False, False),
    "inspect-concurrency-per-route": (
        "inspect_concurrency_per_route",
        False,
        False,
    ),
    "inspect-concurrency-per-principal": (
        "inspect_concurrency_per_principal",
        False,
        False,
    ),
}


def _load_draft_defaults(raw: object) -> "DraftDefaults":
    from .slurm_policy import DraftDefaults

    defaults = DraftDefaults()
    if raw is None:
        return defaults
    if not isinstance(raw, dict):
        raise ConfigError("[drafts] must be a table")
    _reject_unknown_keys(raw, set(_DRAFT_FIELD_KEYS), "drafts")
    kwargs: dict[str, object] = {}
    for key, value in raw.items():
        field_name, _unused, allow_zero = _DRAFT_FIELD_KEYS[key]
        parsed = _validate_positive_int(
            value, f"drafts.{key}", allow_zero=allow_zero
        )
        kwargs[field_name] = parsed
    try:
        return replace(defaults, **kwargs)
    except TypeError as exc:
        raise ConfigError(f"[drafts]: {exc}") from exc


def _load_pagination(raw: object) -> "PaginationPolicy":
    from .slurm_policy import PaginationPolicy

    defaults = PaginationPolicy()
    if raw is None:
        return defaults
    if not isinstance(raw, dict):
        raise ConfigError("[pagination] must be a table")
    allowed = {"default", "max", "cursor-ttl-seconds", "cursor-max-offset"}
    _reject_unknown_keys(raw, allowed, "pagination")
    kwargs: dict[str, int] = {}
    if "default" in raw:
        kwargs["default"] = _validate_positive_int(raw["default"], "pagination.default")
    if "max" in raw:
        kwargs["max"] = _validate_positive_int(raw["max"], "pagination.max")
    if "cursor-ttl-seconds" in raw:
        kwargs["cursor_ttl_seconds"] = _validate_positive_int(
            raw["cursor-ttl-seconds"], "pagination.cursor-ttl-seconds"
        )
    if "cursor-max-offset" in raw:
        kwargs["cursor_max_offset"] = _validate_positive_int(
            raw["cursor-max-offset"],
            "pagination.cursor-max-offset",
            allow_zero=True,
        )
    policy = replace(defaults, **kwargs)
    if policy.max < policy.default:
        raise ConfigError("pagination.max must be >= pagination.default")
    return policy


def parse_config(
    raw: dict,
    config_path: str | None = None,
    token_file: str | None = None,
    include_paths: tuple[str, ...] = (),
) -> GatewayConfig:
    if not isinstance(raw, dict):
        raise ConfigError("configuration root must be a table")
    strict = _has_new_policy(raw)
    if strict:
        _reject_unknown_keys(raw, _STRICT_ROOT_KEYS, "root")

    server_raw = _require_table(raw, "server")
    if strict:
        _reject_unknown_keys(server_raw, _STRICT_SERVER_KEYS, "server")
    server = ServerConfig(
        listen=server_raw.get("listen", "127.0.0.1"),
        port=_int(server_raw.get("port"), "server.port", 2222),
        request_timeout=_float(server_raw.get("request_timeout"), "request_timeout", 30.0),
        exec_timeout=_float(server_raw.get("exec_timeout"), "exec_timeout", 900.0),
        max_body_bytes=_int(server_raw.get("max_body_bytes"), "max_body_bytes", 256 * 1024 * 1024),
        allow_enrollment=bool(server_raw.get("allow_enrollment", False)),
        enroll_ttl=_float(server_raw.get("enroll_ttl"), "server.enroll_ttl", 600.0),
        enroll_max_pending=_int(
            server_raw.get("enroll_max_pending"), "server.enroll_max_pending", 32
        ),
    )

    ssh_raw = _require_table(raw, "ssh")
    if strict:
        _reject_unknown_keys(ssh_raw, _STRICT_SSH_KEYS, "ssh")
    ssh = SSHConfig(
        connect_timeout=_float(ssh_raw.get("connect_timeout"), "connect_timeout", 10.0),
        server_alive_interval=_int(ssh_raw.get("server_alive_interval"), "server_alive_interval", 30),
        server_alive_count_max=_int(ssh_raw.get("server_alive_count_max"), "server_alive_count_max", 3),
        internal_port_min=_int(ssh_raw.get("internal_port_min"), "internal_port_min", 31000),
        internal_port_max=_int(ssh_raw.get("internal_port_max"), "internal_port_max", 31999),
        config=ssh_raw.get("config"),
    )
    if ssh.internal_port_min > ssh.internal_port_max:
        raise ConfigError("ssh.internal_port_min cannot exceed internal_port_max")

    session_raw = _require_table(raw, "sessions")
    if strict:
        _reject_unknown_keys(session_raw, _STRICT_SESSION_KEYS, "sessions")
    sessions = SessionConfig(
        idle_timeout=_float(session_raw.get("idle_timeout"), "sessions.idle_timeout", 3600.0),
        max_per_client=_int(session_raw.get("max_per_client"), "sessions.max_per_client", 16),
        output_buffer_bytes=_int(
            session_raw.get("output_buffer_bytes"), "sessions.output_buffer_bytes", 4 * 1024 * 1024
        ),
    )

    pools = _load_resource_pools(raw.get("resource_pools"))
    targets = _load_targets(raw, ssh, strict=strict, pools=pools)

    auth_raw = _require_table(raw, "auth")
    if strict:
        _reject_unknown_keys(auth_raw, _STRICT_AUTH_KEYS, "auth")
    # Resolution order: explicit --token-file, then [auth] token_file, then the
    # conventional tokens.toml next to the config when it exists.  A missing
    # default is not an error -- inline client tokens may still be in use.
    token_path = token_file or auth_raw.get("token_file")
    explicit_token = token_path is not None
    if token_path is None:
        candidate = (
            Path(config_path).parent / DEFAULT_TOKEN_NAME
            if config_path
            else default_token_path()
        )
        if candidate.exists():
            token_path = str(candidate)
    external_hashes: dict[str, str] = {}
    if token_path:
        try:
            external_hashes = _token_hashes_from_file_table(load_tokens(token_path))
        except FileNotFoundError:
            # Only an explicitly named token file must exist.
            if explicit_token:
                raise
            token_path = None
    clients = _load_clients(
        raw, targets, external_hashes, strict=strict, pools=pools
    )

    if not clients:
        raise ConfigError("no clients configured; at least one is required")
    if not targets and not any(c.allow_all for c in clients.values()):
        pass  # an empty target set is allowed (nothing to serve yet)

    draft_defaults = _load_draft_defaults(raw.get("drafts"))
    pagination = _load_pagination(raw.get("pagination"))
    config = GatewayConfig(
        server=server,
        ssh=ssh,
        sessions=sessions,
        targets=targets,
        clients=clients,
        token_file=token_path,
        config_path=config_path,
        include_paths=include_paths,
        raw=raw,
        policy_snapshot=None,
        resource_pools=pools,
        draft_defaults=draft_defaults,
        pagination=pagination,
    )
    from .slurm_policy import build_policy_snapshot

    snapshot = build_policy_snapshot(config)
    # Attach the snapshot without changing the frozen instance's identity, so
    # snapshot.config is the same GatewayConfig object the caller receives.
    object.__setattr__(config, "policy_snapshot", snapshot)
    return config


def load_tokens(path: str | Path) -> dict[str, str]:
    """Load project tokens -> project id.

    Two accepted shapes::

        [tokens]
        "alpaka" = "plaintext-token"

        [tokens]
        "sha256:<hex>" = "alpaka"
    """

    path = Path(path)
    with path.open("rb") as handle:
        raw = tomllib.load(handle)
    table = raw.get("tokens", raw)
    if not isinstance(table, dict):
        raise ConfigError("token file must contain a [tokens] table")
    return {str(k): str(v) for k, v in table.items()}


def _toml_quote(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def _atomic_write(path: Path, text: str, mode: int | None = None) -> None:
    """Write ``text`` to ``path`` via a temp file + rename (atomic on POSIX)."""
    path = Path(path)
    # The config can contain tokens. Keep the temporary copy private too.
    tmp = tempfile.NamedTemporaryFile(dir=path.parent, delete=False)
    try:
        with tmp:
            tmp.write(text.encode())
        if mode is not None:
            os.chmod(tmp.name, mode)
        os.replace(tmp.name, path)
    finally:
        Path(tmp.name).unlink(missing_ok=True)


def pin_host_key(config: GatewayConfig, target: TargetConfig, fingerprint: str) -> GatewayConfig:
    """Commit first trust to the file which opted in, never to a second key store."""
    if not config.config_path or not target.needs_host_key:
        raise ConfigError(f"target {target.name!r} needs a writable accept-new configuration")

    raw, _, sources = _load_toml_files(Path(config.config_path))
    if raw != config.raw or config.targets.get(target.name) != target:
        raise ConfigError("configuration changed during host key enrollment; reload and retry")
    keys, path = _host_key_section(target, sources)
    original = path.read_bytes()
    document = tomlkit.parse(original.decode())
    section = _table_at(document, keys)
    accepts = target.environment_of is not None or (
        section.get("host_key_check") == "accept-new"
    )
    if not accepts or "host_key_sha256" in section:
        raise ConfigError(f"target {target.name!r} no longer accepts a new key")

    changes = {"host_key_sha256": fingerprint}
    pinned = replace(target, **changes)
    section.update(changes)
    updated = document.as_string()
    expected = tomllib.loads(original.decode())
    _table_at(expected, keys).update(changes)
    if tomllib.loads(updated) != expected or path.read_bytes() != original:
        raise ConfigError(f"cannot safely update host key in {path}")
    _atomic_write(path, updated, mode=path.stat().st_mode & 0o777)

    _table_at(raw, keys).update(changes)
    updated_config = replace(
        config, raw=raw, targets={**config.targets, target.name: pinned}
    )
    if config.policy_snapshot is not None:
        from .slurm_policy import build_policy_snapshot

        snapshot = build_policy_snapshot(updated_config)
        object.__setattr__(updated_config, "policy_snapshot", snapshot)
    return updated_config


def _host_key_section(
    target: TargetConfig, sources: dict[tuple[str, ...], Path]
) -> tuple[tuple[str, ...], Path]:
    """The table that receives the pin of ``target`` and the file declaring it.

    A target's pin goes next to its ``host_key_check``.  An environment inherits
    the policy but has a container, and so a host key, of its own: its pin goes
    into its own table, which a single file must declare.
    """
    base = target.environment_of
    if base is None:
        keys = ("targets", target.name)
        return keys, sources[keys + ("host_key_check",)].resolve()
    keys = ("targets", base, "environments", target.name[len(base) + 1 :])
    files = {
        source.resolve()
        for leaf, source in sources.items()
        if leaf[: len(keys)] == keys
    }
    if len(files) != 1:
        raise ConfigError(
            f"environment {target.name!r} must be declared in exactly one file "
            "to save its first host key"
        )
    return keys, files.pop()


def _table_at(root: dict, keys: tuple[str, ...]) -> dict:
    """The table at path ``keys`` below ``root``."""
    for key in keys:
        root = root[key]
    return root


def append_include(config_path: str | Path, include_entry: str) -> None:
    """Add one path to the top-level ``include`` list, preserving the file.

    TOML has no incremental array append, and this must not disturb the
    operator's comments or formatting.  The function operates line-wise:

    - an ``include`` array spanning several lines gets the entry inserted on its
      own line before the closing ``]``;
    - a single-line ``include = [...]`` is rewritten into the multi-line form;
    - a file without ``include`` gets one inserted after the leading comment
      block and before the first table (where TOML allows a root key).

    An entry already present is a no-op, so callers can retry safely.  The file
    is re-validated after the edit and reverted on failure.
    """
    path = Path(config_path)
    original = path.read_text()
    with path.open("rb") as handle:
        raw = tomllib.load(handle)
    current = raw.get("include", [])
    if not isinstance(current, list) or not all(isinstance(e, str) for e in current):
        raise ConfigError(f"{path}: 'include' must be a list of file path strings")
    if include_entry in current:
        return

    lines = original.splitlines()
    quote = _toml_quote(include_entry)
    # Match only a root-level key (column 0), never a nested table's key that
    # happens to start with "include".
    start = next(
        (
            i
            for i, line in enumerate(lines)
            if line.startswith("include") and line[len("include") :].lstrip().startswith("=")
        ),
        None,
    )
    if start is None:
        insert_at = 0
        for i, line in enumerate(lines):
            stripped = line.strip()
            if stripped.startswith("#") or not stripped:
                insert_at = i + 1
                continue
            insert_at = i
            break
        lines[insert_at:insert_at] = ["", f"include = [{quote}]"]
    else:
        # Find the closing bracket, ignoring comment-only lines that contain ']'.
        end = start
        while True:
            stripped = lines[end].strip()
            if "]" in lines[end] and not stripped.startswith("#"):
                break
            end += 1
            if end >= len(lines):
                raise ConfigError(f"{path}: unterminated include array")
        indent = "    "
        if start == end:
            # Single-line form: rebuild from the parsed values, so a bracket in
            # a trailing comment cannot confuse the rewrite.
            rebuilt = ["include = ["]
            rebuilt += [indent + _toml_quote(entry) + "," for entry in current]
            rebuilt.append(indent + quote + ",")
            rebuilt.append("]")
            lines[start : start + 1] = rebuilt
        else:
            closing = lines[end]
            indent = closing[: len(closing) - len(closing.lstrip())] or indent
            lines.insert(end, indent + quote + ",")

    updated = "\n".join(lines).rstrip("\n") + "\n"
    _atomic_write(path, updated)
    try:
        load_config(path, token_file=None)
    except (ConfigError, tomllib.TOMLDecodeError):
        _atomic_write(path, original)
        raise


def _toml_inline(value: object) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    if isinstance(value, str):
        return _toml_quote(value)
    if isinstance(value, (list, tuple)):
        return "[" + ", ".join(_toml_inline(v) for v in value) + "]"
    if isinstance(value, Mapping):
        return (
            "{ "
            + ", ".join(
                f"{_toml_quote(str(k))} = {_toml_inline(v)}"
                for k, v in value.items()
            )
            + " }"
        )
    raise ConfigError(f"cannot render value of type {type(value).__name__} in TOML")


def _normalize_append_slurm_grants(
    client_id: str,
    *,
    allowed_queues: Mapping[str, object] | None,
    queue_limits: Mapping[str, object] | None,
    slurm_discovery: Mapping[str, object] | None,
    slurm_tests: Mapping[str, object] | None,
    shared_create: Mapping[str, object] | None,
    resource_limits: Mapping[str, object] | None,
) -> list[str]:
    lines: list[str] = []

    def _list_map(name: str, raw: Mapping[str, object] | None) -> Mapping[str, list[str]]:
        if raw is None:
            return {}
        if not isinstance(raw, Mapping):
            raise ConfigError(f"{name} must be a mapping of target -> list")
        result: dict[str, list[str]] = {}
        for target, value in raw.items():
            if not isinstance(target, str):
                raise ConfigError(f"{name} keys must be target names")
            if not isinstance(value, (list, tuple, set, frozenset)) or isinstance(value, str):
                raise ConfigError(f"{name}[{target!r}] must be a list of strings")
            items = [str(v) for v in value]
            if not all(isinstance(v, str) for v in value):
                raise ConfigError(f"{name}[{target!r}] must be a list of strings")
            result[target] = items
        return result

    aq = _list_map("allowed_queues", allowed_queues)
    if aq:
        rendered = ", ".join(
            f"{_toml_quote(t)} = {_toml_inline(v)}" for t, v in sorted(aq.items())
        )
        lines.append(f"allowed_queues = {{ {rendered} }}")

    if queue_limits is not None:
        if not isinstance(queue_limits, Mapping):
            raise ConfigError("queue_limits must be a mapping")
        normalized_ql: dict[str, dict[str, int]] = {}
        for target, value in queue_limits.items():
            if not isinstance(target, str) or not isinstance(value, Mapping):
                raise ConfigError("queue_limits must map target -> table")
            inner: dict[str, int] = {}
            for queue, limit in value.items():
                if not isinstance(queue, str):
                    raise ConfigError("queue_limits queue names must be strings")
                if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
                    raise ConfigError(
                        f"queue_limits[{target!r}][{queue!r}] must be a non-negative integer"
                    )
                inner[queue] = limit
            normalized_ql[target] = inner
        if normalized_ql:
            rendered = ", ".join(
                f"{_toml_quote(t)} = {_toml_inline(dict(sorted(v.items())))}"
                for t, v in sorted(normalized_ql.items())
            )
            lines.append(f"queue_limits = {{ {rendered} }}")

    sd = _list_map("slurm_discovery", slurm_discovery)
    if sd:
        rendered = ", ".join(
            f"{_toml_quote(t)} = {_toml_inline(v)}" for t, v in sorted(sd.items())
        )
        lines.append(f"slurm_discovery = {{ {rendered} }}")

    st = _list_map("slurm_tests", slurm_tests)
    if st:
        rendered = ", ".join(
            f"{_toml_quote(t)} = {_toml_inline(v)}" for t, v in sorted(st.items())
        )
        lines.append(f"slurm_tests = {{ {rendered} }}")

    if shared_create is not None:
        if not isinstance(shared_create, Mapping):
            raise ConfigError("shared_create must be a mapping")
        normalized_sc: dict[str, bool] = {}
        for target, flag in shared_create.items():
            if not isinstance(target, str) or not isinstance(flag, bool):
                raise ConfigError("shared_create values must be true or false")
            normalized_sc[target] = flag
        if normalized_sc:
            rendered = ", ".join(
                f"{_toml_quote(t)} = {_toml_inline(v)}"
                for t, v in sorted(normalized_sc.items())
            )
            lines.append(f"shared_create = {{ {rendered} }}")

    if resource_limits is not None:
        if not isinstance(resource_limits, Mapping):
            raise ConfigError("resource_limits must be a mapping")
        normalized_rl: dict[str, dict[str, int]] = {}
        for pool, value in resource_limits.items():
            if not isinstance(pool, str) or not isinstance(value, Mapping):
                raise ConfigError("resource_limits must map pool -> table")
            inner: dict[str, int] = {}
            for dim, limit in value.items():
                if not isinstance(dim, str):
                    raise ConfigError("resource_limits dimension names must be strings")
                if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
                    raise ConfigError(
                        f"resource_limits[{pool!r}][{dim!r}] must be a non-negative integer"
                    )
                inner[dim] = limit
            normalized_rl[pool] = inner
        if normalized_rl:
            rendered = ", ".join(
                f"{_toml_quote(p)} = {_toml_inline(dict(sorted(v.items())))}"
                for p, v in sorted(normalized_rl.items())
            )
            lines.append(f"resource_limits = {{ {rendered} }}")
    return lines


def append_client(
    config_path: str | Path,
    client_id: str,
    targets: tuple[str, ...],
    label: str | None = None,
    job_limits: dict[str, int] | None = None,
    *,
    allowed_queues: Mapping[str, object] | None = None,
    queue_limits: Mapping[str, object] | None = None,
    slurm_discovery: Mapping[str, object] | None = None,
    slurm_tests: Mapping[str, object] | None = None,
    shared_create: Mapping[str, object] | None = None,
    resource_limits: Mapping[str, object] | None = None,
) -> None:
    """Append a ``[clients.<id>]`` block to the config, then re-validate it.

    The block is only ever *appended*; existing content (including operator
    comments) is preserved.  The whole file (merged across its include chain)
    is re-parsed afterwards, and the caller should only rely on it once that
    validation passes.  A duplicate client id is refused.

    ``job_limits`` is the optional per-target private-job limit map set by an
    operator on approval.  Keys must be configured targets the new client may
    access (``targets`` contains ``"*"`` lifts the second check) and values are
    non-negative integers.  The limits are written as one inline table so a
    target name containing a dot stays a quoted key::

        job_limits = { "frontier" = 2, "juwels" = 0 }

    The optional keyword-only arguments persist the additive Slurm grants
    (allowed queues, queue limits, discovery/test partitions, shared creation
    and pool resource limits) without widening any already-written grant; the
    post-write reload validates every reference and rejects an invalid grant by
    restoring the original file.
    """
    validate_target_name(client_id)
    path = Path(config_path)
    merged, _, _ = _load_toml_files(path)
    if client_id in merged.get("clients", {}):
        raise ConfigError(f"client {client_id!r} already exists in {path}")

    known = set(_configured_names(merged))
    for target in targets:
        if target != "*" and target not in known:
            raise ConfigError(
                f"unknown target {target!r} for client {client_id!r}; "
                f"known targets: {', '.join(sorted(known)) or '(none)'}"
            )

    allow_all = "*" in targets
    if job_limits is not None and not isinstance(job_limits, dict):
        raise ConfigError("job_limits must be a mapping of target -> int")
    normalized_limits: dict[str, int] = {}
    for target, value in (job_limits or {}).items():
        target = str(target)
        if target not in known:
            raise ConfigError(
                f"unknown target {target!r} in job_limits for client "
                f"{client_id!r}; known targets: "
                f"{', '.join(sorted(known)) or '(none)'}"
            )
        if not allow_all and target not in targets:
            raise ConfigError(
                f"target {target!r} in job_limits is not in client "
                f"{client_id!r}'s targets list"
            )
        normalized_limits[target] = _coerce_job_limit(
            value, f"job_limits[{target!r}] for client {client_id!r}"
        )

    lines = [
        "",
        f"[clients.{client_id}]",
        f"targets = [{', '.join(_toml_quote(t) for t in targets)}]",
    ]
    if label:
        lines.append(f"label = {_toml_quote(label)}")
    if normalized_limits:
        rendered = ", ".join(
            f"{_toml_quote(target)} = {value}"
            for target, value in sorted(normalized_limits.items())
        )
        lines.append(f"job_limits = {{ {rendered} }}")
    lines.extend(
        _normalize_append_slurm_grants(
            client_id,
            allowed_queues=allowed_queues,
            queue_limits=queue_limits,
            slurm_discovery=slurm_discovery,
            slurm_tests=slurm_tests,
            shared_create=shared_create,
            resource_limits=resource_limits,
        )
    )
    block = "\n".join(lines) + "\n"

    existing = path.read_text()
    if existing and not existing.endswith("\n"):
        existing += "\n"
    _atomic_write(path, existing + block)

    # Validate what we just wrote; leave the file in place only if it is safe.
    try:
        load_config(path, token_file=None)
    except ConfigError:
        # Restore the previous content so a bad append cannot brick reloads.
        _atomic_write(path, existing)
        raise


def append_token_hash(
    token_path: str | Path, client_id: str, token: str, *, create: bool = True
) -> None:
    """Append ``client_id = sha256:<hash>`` under ``[tokens]`` atomically.

    If the file does not exist it is created (chmod 600).  An existing entry for
    the same client id is replaced in place so rotation is idempotent.
    """
    from .auth import hash_token

    validate_target_name(client_id)
    path = Path(token_path)
    entry = f"{_toml_quote(client_id)} = {_toml_quote(hash_token(token))}"

    if not path.exists():
        if not create:
            raise ConfigError(f"token file not found: {path}")
        path.parent.mkdir(parents=True, exist_ok=True)
        _atomic_write(path, f"[tokens]\n{entry}\n", mode=0o600)
        return

    lines = path.read_text().splitlines()
    out: list[str] = []
    replaced = False
    header_seen = False
    for line in lines:
        stripped = line.strip()
        if stripped.startswith("[tokens]"):
            header_seen = True
            out.append(line)
            continue
        if stripped.startswith(f"{_toml_quote(client_id)} =") or stripped.startswith(
            f"{client_id} ="
        ):
            out.append(entry)
            replaced = True
            continue
        out.append(line)
    if not header_seen:
        out.append("")
        out.append("[tokens]")
    if not replaced:
        out.append(entry)
    _atomic_write(path, "\n".join(out).rstrip("\n") + "\n", mode=0o600)


def load_policy_snapshot(config: GatewayConfig) -> "PolicySnapshot":
    """Return the frozen policy snapshot for ``config`` (lazy import wrapper)."""
    from .slurm_policy import load_policy_snapshot as _impl

    return _impl(config)


def reload_policy_atomic(
    path: str | Path, expected_revision: "PolicyRevision | str | None" = None
) -> "PolicySnapshot":
    """Validate and reload policy without mutating active state (lazy wrapper)."""
    from .slurm_policy import reload_policy_atomic as _impl

    return _impl(path, expected_revision)
