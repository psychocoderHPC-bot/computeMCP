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
    from .presets import PresetDefinition, PresetGrant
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
# Binding recovery's own-user sacct fallback is bounded.  Sites can widen the
# default one-day window (up to 30 days) when accounting retains older rows;
# rows outside the window fail closed as inconclusive/missing evidence.
DEFAULT_ACCOUNTING_LOOKBACK_SECONDS = 24 * 60 * 60
MAX_ACCOUNTING_LOOKBACK_SECONDS = 30 * 24 * 60 * 60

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

# Opt-in schema version.  ``config-version = 2`` in the entry file selects the
# queue-local environment schema; absent version keeps the historical parser
# unchanged.  The key is accepted only in the entry file, never in includes.
CONFIG_VERSION_KEY = "config-version"
CONFIG_VERSION_V2 = 2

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


def container_login_user(
    target: "TargetConfig",
    environment: object | None = None,
) -> str:
    """The account the gateway logs into INSIDE the container.

    Precedence is the queue-local/recipe environment value (``environment`` may
    be a resolved ``QueueEnvironment`` or an ``EnvironmentRecipe``), then the
    target's ``container_user``, then the explicit ``COMPUTEMCP_SSH_USER``
    environment override, then the helper default ``ubuntu``.  Both the
    container dial (``ssh_backend``) and the provision environment (``gateway``)
    resolve through this one function so they cannot drift: if the gateway dials
    one account but tells the helper another, the container sshd's
    ``AllowUsers`` rejects the login.
    """
    candidate = None
    if environment is not None:
        candidate = getattr(environment, "container_user", None)
    if candidate is None and target.container_user:
        candidate = target.container_user
    if candidate is None:
        override = os.environ.get("COMPUTEMCP_SSH_USER")
        if override:
            candidate = override
    if candidate is None:
        candidate = "ubuntu"
    if (
        not isinstance(candidate, str)
        or not CONTAINER_USER_RE.match(candidate)
        or candidate == "root"
    ):
        raise ConfigError(
            "effective container_user must match '^[a-z_][a-z0-9_-]*$' and "
            "must not be 'root'"
        )
    return candidate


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

# Validators shared by config v2 queue-local environments and target recipes.
_V2_IMAGE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/@+=-]{0,511}$")
_V2_ARCHITECTURE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_V2_IMAGE_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_V2_BUILD_REVISION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_V2_SAFE_PATH_RE = re.compile(r"^/[A-Za-z0-9._/@+=-]*$")
_V2_GPU_VENDORS = frozenset({"nvidia", "amd", "intel"})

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


def _validate_safe_absolute_path_text(value: object, *, what: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 1024:
        raise ConfigError(f"{what} must be an absolute safe path")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise ConfigError(f"{what} contains a control character")
    if value == "/":
        return value
    if not value.startswith("/") or not _V2_SAFE_PATH_RE.match(value):
        raise ConfigError(f"{what} must be an absolute safe path")
    if value.endswith("/") or "//" in value:
        raise ConfigError(f"{what} is not a canonical path")
    parts = value.split("/")[1:]
    if any(part in ("", ".", "..") for part in parts):
        raise ConfigError(f"{what} is not a canonical path")
    return value


def _validate_v2_image(value: object, *, what: str) -> str:
    if not isinstance(value, str) or not _V2_IMAGE_RE.match(value):
        raise ConfigError(
            f"{what} must be a safe single-token image reference"
        )
    return value


def _validate_v2_gpus(value: object, *, what: str) -> tuple[str, ...]:
    if isinstance(value, str) or not isinstance(value, (tuple, list)):
        raise ConfigError(f"{what} must be a list of vendor names")
    vendors: list[str] = []
    for vendor in value:
        if not isinstance(vendor, str) or vendor not in _V2_GPU_VENDORS:
            raise ConfigError(f"{what}: unknown GPU vendor {vendor!r}")
        if vendor not in vendors:
            vendors.append(vendor)
    return tuple(vendors)


def _validate_v2_build_location(value: object, *, what: str) -> str:
    if not isinstance(value, str):
        raise ConfigError(f"{what} must be 'login' or 'compute'")
    normalized = value.strip().lower()
    if normalized == "compute-node":
        normalized = "compute"
    if normalized not in ("login", "compute"):
        raise ConfigError(f"{what} must be 'login' or 'compute'")
    return normalized


def _validate_v2_build_revision(value: object, *, what: str) -> str:
    if (
        not isinstance(value, str)
        or not _V2_BUILD_REVISION_RE.fullmatch(value)
    ):
        raise ConfigError(
            f"{what} must be a safe non-empty token matching "
            "'[A-Za-z0-9][A-Za-z0-9._:-]{0,127}'"
        )
    return value


def _validate_v2_container_user(value: object, *, what: str) -> str:
    if (
        not isinstance(value, str)
        or not CONTAINER_USER_RE.match(value)
        or value == "root"
    ):
        raise ConfigError(
            f"{what} must match '^[a-z_][a-z0-9_-]*$' and must not be 'root'"
        )
    return value


@dataclass(frozen=True)
class EnvironmentRecipe:
    """Reusable target-level environment recipe for a canonical Slurm target.

    In config v2 ``targets.<T>.environments.<name>`` describes optional recipe
    defaults only; it is never an independently runnable target and does not
    grant access.  ``None`` means "not set here" while explicit ``gpus = []``
    (``gpus=()``) clears inherited GPU vendor integration.  Host pins,
    allocation defaults, host-home paths and scheduler authority are rejected.
    """

    image: str | None = None
    gpus: tuple[str, ...] | None = None
    sandbox: bool | None = None
    build_location: str | None = None
    architecture: str | None = None
    container_user: str | None = None
    root_mode: str | None = None
    clean_image: str | None = None
    image_digest: str | None = None
    build_revision: str | None = None

    def __post_init__(self) -> None:
        if self.image is not None:
            _validate_v2_image(self.image, what="environment recipe image")
        if self.gpus is not None:
            object.__setattr__(
                self,
                "gpus",
                _validate_v2_gpus(self.gpus, what="environment recipe gpus"),
            )
        if self.sandbox is not None and type(self.sandbox) is not bool:
            raise ConfigError("environment recipe sandbox must be true or false")
        if self.build_location is not None:
            object.__setattr__(
                self,
                "build_location",
                _validate_v2_build_location(
                    self.build_location, what="environment recipe build-location"
                ),
            )
        if self.architecture is not None:
            if not isinstance(self.architecture, str) or not _V2_ARCHITECTURE_RE.match(
                self.architecture
            ):
                raise ConfigError(
                    "environment recipe architecture is not a valid identifier"
                )
        if self.container_user is not None:
            _validate_v2_container_user(
                self.container_user, what="environment recipe container_user"
            )
        if self.root_mode is not None and self.root_mode not in ROOT_MODES:
            raise ConfigError(
                "environment recipe root_mode must be one of "
                f"{', '.join(ROOT_MODES)}"
            )
        if self.clean_image is not None:
            _validate_safe_absolute_path_text(
                self.clean_image, what="environment recipe clean-image"
            )
        if self.image_digest is not None:
            if not isinstance(self.image_digest, str) or not _V2_IMAGE_DIGEST_RE.match(
                self.image_digest
            ):
                raise ConfigError(
                    "environment recipe image-digest must look like 'sha256:<64 hex>'"
                )
        if self.build_revision is not None:
            _validate_v2_build_revision(
                self.build_revision,
                what="environment recipe build-revision",
            )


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


def _validate_accounting_lookback(value: object, where: str) -> int:
    parsed = _validate_positive_int(value, where)
    if parsed > MAX_ACCOUNTING_LOOKBACK_SECONDS:
        raise ConfigError(
            f"{where} must be <= {MAX_ACCOUNTING_LOOKBACK_SECONDS} seconds"
        )
    return parsed


def _load_inspect_policy(name: str, raw: object) -> "InspectionPolicy":
    from .slurm_policy import InspectionPolicy

    where = f"targets.{name}.slurm.inspect"
    if not isinstance(raw, dict):
        raise ConfigError(f"[{where}] must be a table")
    _reject_unknown_keys(
        raw,
        {
            "operations",
            "timeout-seconds",
            "max-output-bytes",
            "cache-seconds",
            "accounting-lookback-seconds",
        },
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
    lookback = _validate_accounting_lookback(
        raw.get(
            "accounting-lookback-seconds",
            DEFAULT_ACCOUNTING_LOOKBACK_SECONDS,
        ),
        f"{where}.accounting-lookback-seconds",
    )
    return InspectionPolicy(
        operations=frozenset(operations),
        timeout_seconds=timeout,
        max_output_bytes=max_output,
        cache_seconds=cache,
        accounting_lookback_seconds=lookback,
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


_TEST_POLICY_KEYS = frozenset(
    {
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
)


def _parse_test_policy_table(
    table: object, partition: str, sub_where: str
) -> "TestPolicy":
    from .slurm_policy import TestPolicy

    if not isinstance(table, dict):
        raise ConfigError(f"[{sub_where}] must be a table")
    _reject_unknown_keys(table, _TEST_POLICY_KEYS, sub_where)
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
    return TestPolicy(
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


def _load_test_policies(name: str, raw: object) -> Mapping[str, "TestPolicy"]:
    where = f"targets.{name}.slurm.tests"
    if not isinstance(raw, dict):
        raise ConfigError(f"[{where}] must be a table")
    if not raw:
        raise ConfigError(f"[{where}] must define at least one partition")
    result: dict[str, "TestPolicy"] = {}
    for partition_key, table in raw.items():
        partition = validate_literal_name(partition_key, what="partition name")
        sub_where = f"{where}.{partition}"
        result[partition] = _parse_test_policy_table(table, partition, sub_where)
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
    target_policy_enabled: bool = False,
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
    # Managed-stage restrictions belong to a target that itself opted into
    # policy configuration, never to a legacy target merely because another
    # target made the merged file strict.
    managed_stage = policy_enabled or target_policy_enabled
    if managed_stage and (sbatch_stage or srun_stage):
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
    # Explicit opt-in for containerless native host access.  Defaults to False:
    # config loading rejects a target with no container, bundle or
    # provision_command unless this is true.  Native access gives exec/PTY/SFTP
    # the account's full, unsandboxed host privileges.
    native_access: bool = False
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
    # Reusable v2 environment recipes declared under
    # ``targets.<name>.environments``.  Empty for legacy targets and for
    # non-Slurm targets whose environments remain legacy child targets.
    environment_recipes: Mapping[str, "EnvironmentRecipe"] = field(
        default_factory=lambda: MappingProxyType({})
    )

    @property
    def environment_of(self) -> str | None:
        """The target that declares this environment, None for a plain target."""
        return self.login if self.login != self.name else None

    def __hash__(self) -> int:
        # The trailing ``environment_recipes`` mapping (and parsed stage dicts)
        # are read-only mappings, which are not hashable themselves.  Keep the
        # historical hashable TargetConfig contract by hashing a frozen view.
        def _freeze(value: object) -> object:
            if isinstance(value, Mapping):
                return tuple(
                    sorted((str(k), _freeze(v)) for k, v in value.items())
                )
            if isinstance(value, (list, tuple)):
                return tuple(_freeze(v) for v in value)
            if isinstance(value, (set, frozenset)):
                return frozenset(_freeze(v) for v in value)
            if isinstance(value, dict):
                return tuple(
                    sorted((str(k), _freeze(v)) for k, v in value.items())
                )
            return value

        return hash(
            tuple(
                _freeze(getattr(self, field_name))
                for field_name in self.__dataclass_fields__
            )
        )

    def __post_init__(self) -> None:
        for name in ("client_public_key", "agent_path"):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, str) or not value.strip()):
                raise ConfigError(f"target {self.name!r} {name} must be a non-empty string")
        if type(self.native_access) is not bool:
            raise ConfigError(
                f"target {self.name!r} native_access must be true or false"
            )
        if self.native_access:
            conflicts = []
            if self.container is not None:
                conflicts.append("container")
            if self.bundle is not None:
                conflicts.append("bundle")
            if self.provision_command:
                conflicts.append("provision_command")
            if conflicts:
                raise ConfigError(
                    f"target {self.name!r} native_access = true requires no "
                    "container, bundle or provision_command "
                    f"(found: {', '.join(conflicts)})"
                )
            if (
                self.node is not None
                or self.allocation is not None
                or self.slurm is not None
                or self.slurm_policy is not None
            ):
                raise ConfigError(
                    f"target {self.name!r} native_access = true is not supported "
                    "for Slurm targets; managed Slurm requires a container/image "
                    "and raw host shell access is unsupported"
                )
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
    # Explicit gateway administrator identity (default false).  It authorizes
    # the administrator-only gateway routes (reload, enrollment approval, draft
    # export/installer, cross-client session/job views) but never implies
    # ``allow_all`` or any target/queue/environment grant; target rights still
    # come only from ``targets``/``allow_all`` or the config v2 access tree.
    # Wildcard ``targets = ["*"]`` is target access only and never grants
    # administration.  Enrollment/approval never writes this flag.
    admin: bool = False
    # Internal schema marker set by the config loaders (``1`` or ``2``).
    # ``None`` keeps the legacy shape inference for hand-built ClientConfig
    # values in tests; loaded configs always carry the exact version so an
    # admin-only v1 client is not mistaken for a v2 empty-access client.
    config_version: int | None = None
    # Explicit v2 preset grants keyed by preset alias.  Missing means deny;
    # the frozen policy snapshot is the single grant authority
    # (``presets.grants_from_config`` materializes the (client, alias) map).
    preset_grants: Mapping[str, "PresetGrant"] = field(
        default_factory=lambda: MappingProxyType({})
    )

    def __post_init__(self) -> None:
        if type(self.admin) is not bool:
            raise ConfigError(
                f"[clients.{self.client_id}] admin must be true or false"
            )
        if self.config_version is not None and (
            type(self.config_version) is not int
            or self.config_version not in (1, 2)
        ):
            raise ConfigError(
                f"[clients.{self.client_id}] config_version must be 1 or 2"
            )
        if not isinstance(self.preset_grants, Mapping):
            raise ConfigError(
                f"[clients.{self.client_id}] preset_grants must be a mapping"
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
    # Schema version selected by the entry file (1 when absent, 2 for the
    # opt-in queue-local environment schema).
    config_version: int = 1
    # Strict v2 preset definitions keyed by alias.  Empty for v1 and for v2
    # configurations without presets; resolved/validated into the policy
    # snapshot by ``build_policy_snapshot``.
    preset_definitions: Mapping[str, "PresetDefinition"] = field(
        default_factory=lambda: MappingProxyType({}), repr=False
    )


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
        "native_access",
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
        "proxy_jump",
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
    # Read-only keys (inspect/discovery/tests/cluster_id) still build a policy
    # snapshot for inspection authorization.  policy_enables_managed_submit()
    # keeps them on the legacy submit/shared path unless managed fields exist.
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


def _require_provisioning_mode(target: TargetConfig) -> None:
    """Reject implicit containerless targets; native access needs opt-in."""
    if (
        not target.native_access
        and target.container is None
        and target.bundle is None
        and not target.provision_command
    ):
        raise ConfigError(
            f"target {target.name!r} has no container, bundle or "
            "provision_command; containerless native host access is disabled "
            "by default. Set 'native_access = true' under "
            f"[targets.{target.name}] to explicitly opt in to unsandboxed "
            "host privileges, or configure a [targets.<name>.container] and "
            "a [targets.<name>.bundle] or provision_command."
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

    native_access = value.get("native_access", False)
    if type(native_access) is not bool:
        raise ConfigError(
            f"target {name!r} native_access must be true or false"
        )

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
        target_policy_enabled=any(key in value for key in NEW_TARGET_KEYS),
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
        native_access=native_access,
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
    _require_provisioning_mode(target)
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
        "native_access",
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
        targets[name] = (
            replace(target, login=name, idle_stop=0.0)
            if environments
            else target
        )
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
        "admin",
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
        admin = value.get("admin", False)
        if type(admin) is not bool:
            raise ConfigError(
                f"[clients.{client_id}] admin must be true or false"
            )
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
            admin=admin,
            config_version=1,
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


def _is_v2_empty_table_path(path: tuple[str, ...]) -> bool:
    """Whether an empty TOML table is semantically meaningful in config v2.

    Legacy empty tables are omitted so a comment-only block never collides, but
    a v2 discovery stub, an empty client queue grant, a queue-local environment
    table and an empty ``access.<target>`` table carry meaning (and their
    declaring file is needed for pin write-back).  They must survive flattening
    so the strict v2 loader can validate them instead of silently dropping them.
    """
    if len(path) >= 4 and path[0] == "targets" and path[2] == "queues":
        return True
    if len(path) >= 3 and path[0] == "clients" and path[2] == "access":
        return True
    # Preserve empty preset definition/grant tables (including the outer
    # ``[presets]`` / ``[clients.<id>.presets]`` tables and empty lock
    # subtables) so malformed empty definitions/grants reach the strict preset
    # validator instead of being silently dropped during include merging.
    if path and path[0] == "presets":
        return True
    if len(path) >= 3 and path[0] == "clients" and path[2] == "presets":
        return True
    return False


def _preset_alias_declarations(
    body: Mapping[str, object],
) -> dict[tuple[str | None, str], str]:
    """Return ``(client_id_or_None, alias) -> diagnostic path`` declarations.

    Alias tables must live in exactly one file of an include graph.  Tracking
    declarations before flattening ensures an empty table plus a non-empty
    definition (or disjoint leaves under one alias) is a collision rather than
    an additive merge.  Literal dotted aliases stay a single key because TOML
    parsing already preserved quoted dots in the table key.
    """
    declarations: dict[tuple[str | None, str], str] = {}
    presets = body.get("presets")
    if isinstance(presets, dict):
        for alias in presets:
            if isinstance(alias, str):
                declarations[(None, alias)] = f"presets.{alias}"
    clients = body.get("clients")
    if isinstance(clients, dict):
        for client_id, client in clients.items():
            if not isinstance(client_id, str) or not isinstance(client, dict):
                continue
            client_presets = client.get("presets")
            if not isinstance(client_presets, dict):
                continue
            for alias in client_presets:
                if isinstance(alias, str):
                    declarations[(client_id, alias)] = (
                        f"clients.{client_id}.presets.{alias}"
                    )
    return declarations


def _flatten_table(
    body: dict, prefix: tuple[str, ...] = ()
) -> dict[tuple[str, ...], object]:
    """Flatten a nested table into ``('a', 'b', 'c') -> scalar`` leaf paths.

    Paths are tuples because a quoted key may contain a dot, as the name of an
    environment does.  Empty inner tables are omitted so a file that contributes
    nothing (e.g. only comments) never collides with another.  An environment is
    the exception: an empty one means "everything as in the target".  Config v2
    queue stubs, queue-local environment tables, client access grants and
    preset definition/grant tables are also preserved so their semantics and
    declaring file survive the merge.
    """
    out: dict[tuple[str, ...], object] = {}
    for key, value in body.items():
        path = prefix + (str(key),)
        preserve_empty = _is_environment_path(path) or _is_v2_empty_table_path(path)
        if isinstance(value, dict) and (value or not preserve_empty):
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
    if leaf in cur:
        # An empty table declaration is additive: another file may contribute
        # keys to the same table without a leaf collision.
        if isinstance(value, dict) and not value:
            if isinstance(cur[leaf], dict):
                return
            raise ConfigError(
                f"duplicate configuration value {'.'.join(parts)!r} "
                "(internal merge conflict)"
            )
        if cur[leaf] != value:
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
    preset_alias_sources: dict[tuple[str | None, str], Path] = {}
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
        for declaration, label in _preset_alias_declarations(body).items():
            previous_file = preset_alias_sources.get(declaration)
            if previous_file is not None:
                raise ConfigError(
                    f"duplicate preset alias {label!r}: defined in both "
                    f"{previous_file} and {p}"
                )
            preset_alias_sources[declaration] = p
        for leaf, val in _flatten_table(body).items():
            if (
                leaf == (CONFIG_VERSION_KEY,)
                and p.resolve() != root_path.resolve()
            ):
                raise ConfigError(
                    f"in {p}: '{CONFIG_VERSION_KEY}' may only be declared in "
                    "the entry config file, not in an included file"
                )
            if leaf in sources:
                if isinstance(val, dict) and not val:
                    continue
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
    merged, ordered, sources = _load_toml_files(path)
    if (CONFIG_VERSION_KEY,) in sources:
        declaring = sources[(CONFIG_VERSION_KEY,)].resolve()
        if declaring != path.resolve():
            raise ConfigError(
                f"'{CONFIG_VERSION_KEY}' may only be declared in the entry "
                f"config file, found in {declaring}"
            )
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
# Preset tables are config v2 only; _STRICT_ROOT_KEYS stays unchanged so the
# legacy parser never accepts them.
_STRICT_ROOT_KEYS_V2 = frozenset(_STRICT_ROOT_KEYS | {"presets"})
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


# ---------------------------------------------------------------------------
# Config v2 (queue-local environments): strict closed-schema parser
# ---------------------------------------------------------------------------


def _reject_unknown_keys_hinted(
    table: Mapping[str, Any],
    allowed: set[str] | frozenset[str],
    where: str,
    hints: Mapping[str, str] | None = None,
) -> None:
    unknown = sorted(str(k) for k in set(table) - set(allowed))
    if not unknown:
        return
    hints = hints or {}
    rendered: list[str] = []
    for key in unknown:
        hint = hints.get(key)
        if hint is None and key.replace("_", "-") in allowed:
            hint = f"use {key.replace('_', '-')!r}"
        rendered.append(f"{key} ({hint})" if hint else key)
    raise ConfigError(
        f"[{where}] has unknown key(s): {', '.join(rendered)}"
    )


def _validate_v2_nonneg_int(value: object, where: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ConfigError(f"{where} must be a non-negative integer")
    if value > MAX_POLICY_COUNT:
        raise ConfigError(f"{where} is out of range")
    return value


def _validate_v2_bool(table: Mapping[str, Any], key: str, where: str) -> bool:
    if key not in table:
        return False
    value = table[key]
    if type(value) is not bool:
        raise ConfigError(f"{where}.{key} must be true or false")
    return value


_SLURM_V2_KEYS = frozenset(
    {
        "resource-pool",
        "default-queue",
        "shared-queue",
        "inspect",
        "sbatch",
        "sbatch-map",
        "srun",
        "srun-map",
        "cluster_id",
        "cluster-id",
    }
)
_SLURM_V2_HINTS = {
    "queues": "config v2 migration: move named queues to [targets.<target>.queues]",
    "discovery": "config v2 migration: put discovery fields under slurm.inspect.fields",
    "tests": "config v2 migration: configure test policy under queues.<alias>.test",
    "shared-create": "config v2 migration: grant shared-create under [clients.<id>.access.<target>]",
    "shared_create": "config v2 migration: grant shared-create under [clients.<id>.access.<target>]",
}


def _load_inspect_policy_v2(name: str, raw: object) -> "InspectionPolicy":
    from .slurm_policy import InspectionPolicy

    where = f"targets.{name}.slurm.inspect"
    if not isinstance(raw, dict):
        raise ConfigError(f"[{where}] must be a table")
    _reject_unknown_keys_hinted(
        raw,
        {
            "operations",
            "fields",
            "timeout-seconds",
            "max-output-bytes",
            "cache-seconds",
            "accounting-lookback-seconds",
        },
        where,
        {
            "partitions": "config v2 migration: use discovery stubs/queues instead of a physical partition list",
            "timeout_seconds": "use 'timeout-seconds'",
            "max_output_bytes": "use 'max-output-bytes'",
            "cache_seconds": "use 'cache-seconds'",
            "accounting_lookback_seconds": "use 'accounting-lookback-seconds'",
        },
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
    fields_raw = raw.get("fields", [])
    if not isinstance(fields_raw, (list, tuple)) or isinstance(fields_raw, str):
        raise ConfigError(f"{where}.fields must be an array of field names")
    fields: list[str] = []
    for field in fields_raw:
        if not isinstance(field, str) or field not in DISCOVERY_FIELDS:
            raise ConfigError(
                f"{where}.fields contains an unsupported field {field!r}"
            )
        if field in fields:
            raise ConfigError(f"{where}.fields contains duplicate {field!r}")
        fields.append(field)
    timeout = _validate_positive_int(
        raw.get("timeout-seconds", 10), f"{where}.timeout-seconds"
    )
    max_output = _validate_positive_int(
        raw.get("max-output-bytes", 262144), f"{where}.max-output-bytes"
    )
    cache = _validate_positive_int(
        raw.get("cache-seconds", 30), f"{where}.cache-seconds", allow_zero=True
    )
    lookback = _validate_accounting_lookback(
        raw.get(
            "accounting-lookback-seconds",
            DEFAULT_ACCOUNTING_LOOKBACK_SECONDS,
        ),
        f"{where}.accounting-lookback-seconds",
    )
    return InspectionPolicy(
        operations=frozenset(operations),
        timeout_seconds=timeout,
        max_output_bytes=max_output,
        cache_seconds=cache,
        fields=frozenset(fields),
        accounting_lookback_seconds=lookback,
    )


def _load_slurm_config_v2(
    name: str, value: object
) -> tuple[
    SlurmConfig | None,
    bool,
    bool,
]:
    """Load a v2 target ``slurm`` table.

    Returns ``(slurm, sbatch_present, srun_present)``.  Only scheduler defaults,
    inspection fields and launch stages are accepted; legacy queue/discovery/
    test/shared-create placement is rejected with migration hints.
    """
    if value is None:
        return None, False, False
    where = f"targets.{name}.slurm"
    if not isinstance(value, dict):
        raise ConfigError(f"[{where}] must be a table")
    _reject_unknown_keys_hinted(value, _SLURM_V2_KEYS, where, _SLURM_V2_HINTS)
    _check_duplicate_aliases(value, (("cluster_id", "cluster-id"),), where)
    for stage_key in ("sbatch", "sbatch-map", "srun", "srun-map", "inspect"):
        if stage_key in value and not isinstance(value[stage_key], dict):
            raise ConfigError(f"[{where}.{stage_key}] must be a table")
    sbatch_present = "sbatch" in value or "sbatch-map" in value
    srun_present = "srun" in value or "srun-map" in value
    sbatch_stage = _load_slurm_stage(
        name, "sbatch", value.get("sbatch"), value.get("sbatch-map")
    )
    srun_stage = _load_slurm_stage(
        name, "srun", value.get("srun"), value.get("srun-map")
    )
    if sbatch_stage is not None:
        _validate_policy_stage_controls(
            sbatch_stage.options, f"{where}.sbatch", allow_reserved=True
        )
    if srun_stage is not None:
        _validate_policy_stage_controls(
            srun_stage.options, f"{where}.srun", allow_reserved=True
        )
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
    cluster_id = None
    if "cluster_id" in value or "cluster-id" in value:
        cluster_id = validate_literal_name(
            value.get("cluster_id", value.get("cluster-id")),
            what="cluster id",
        )
    inspect = (
        _load_inspect_policy_v2(name, value["inspect"])
        if "inspect" in value
        else None
    )
    if not sbatch_present and not srun_present and not any(
        key in value
        for key in (
            "resource-pool",
            "default-queue",
            "shared-queue",
            "inspect",
            "cluster_id",
            "cluster-id",
        )
    ):
        # An empty (or comment-only) [slurm] table carries no policy.
        return None, False, False
    return (
        SlurmConfig(
            sbatch=sbatch_stage or SlurmStageConfig(),
            srun=srun_stage or SlurmStageConfig(),
            resource_pool=resource_pool,
            default_queue=default_queue,
            shared_queue=shared_queue,
            shared_create_default=False,
            inspect=inspect,
            discovery=None,
            tests=MappingProxyType({}),
            queues=MappingProxyType({}),
            cluster_id=cluster_id,
        ),
        sbatch_present,
        srun_present,
    )


_RECIPE_V2_KEYS = frozenset(
    {
        "image",
        "gpus",
        "sandbox",
        "build-location",
        "architecture",
        "container_user",
        "root_mode",
        "clean-image",
        "image-digest",
        "build-revision",
    }
)
_RECIPE_V2_HINTS = {
    "host_key_sha256": "host pins belong to the queue-local environment, not a target recipe",
    "host-home": "host-home is a target setting, not an environment recipe",
    "host_home": "host-home is a target setting, not an environment recipe",
    "auto_connect": "auto_connect is a target setting, not an environment recipe",
    "idle_stop": "idle_stop is a target setting, not an environment recipe",
    "node_info": "node_info is a target setting, not an environment recipe",
    "cpus": "legacy target-environment container limits are not supported in v2 recipes",
    "memory": "legacy target-environment container limits are not supported in v2 recipes",
    "limits": "queue limits belong to the queue, not an environment recipe",
    "nodes": "allocation defaults belong to the queue-local environment",
    "gpus-per-node": "allocation defaults belong to the queue-local environment",
    "cpus-per-node": "allocation defaults belong to the queue-local environment",
    "mem-per-node": "allocation defaults belong to the queue-local environment",
    "walltime": "allocation defaults belong to the queue-local environment",
    "build_location": "use 'build-location'",
    "clean_image": "use 'clean-image'",
    "image_digest": "use 'image-digest'",
    "build_revision": "use 'build-revision'",
    "container-user": "use 'container_user'",
    "root-mode": "use 'root_mode'",
}


def _load_environment_recipes_v2(
    name: str, raw: object
) -> Mapping[str, "EnvironmentRecipe"]:
    if raw is None:
        return MappingProxyType({})
    where = f"targets.{name}.environments"
    if not isinstance(raw, dict):
        raise ConfigError(f"[{where}] must be a table")
    result: dict[str, EnvironmentRecipe] = {}
    for env_name, table in raw.items():
        env_name = validate_target_name(env_name)
        sub_where = f"{where}.{env_name}"
        if not isinstance(table, dict):
            raise ConfigError(f"[{sub_where}] must be a table")
        _reject_unknown_keys_hinted(
            table, _RECIPE_V2_KEYS, sub_where, _RECIPE_V2_HINTS
        )
        kwargs: dict[str, object] = {}
        for key, target_key in (
            ("image", "image"),
            ("gpus", "gpus"),
            ("sandbox", "sandbox"),
            ("build-location", "build_location"),
            ("architecture", "architecture"),
            ("container_user", "container_user"),
            ("root_mode", "root_mode"),
            ("clean-image", "clean_image"),
            ("image-digest", "image_digest"),
            ("build-revision", "build_revision"),
        ):
            if key in table:
                kwargs[target_key] = table[key]
        try:
            result[env_name] = EnvironmentRecipe(**kwargs)
        except ConfigError as exc:
            raise ConfigError(f"[{sub_where}]: {exc}") from exc
    return MappingProxyType(result)


_V2_LOCAL_ENV_KEYS = frozenset(
    {
        "image",
        "gpus",
        "sandbox",
        "build-location",
        "architecture",
        "host_key_sha256",
        "container_user",
        "root_mode",
        "clean-image",
        "image-digest",
        "build-revision",
        "nodes",
        "gpus-per-node",
        "cpus-per-node",
        "mem-per-node",
        "walltime",
    }
)
_V2_LOCAL_ENV_HINTS = {
    "partition": "queue policy, not a queue-local environment setting",
    "account": "queue policy, not a queue-local environment setting",
    "qos": "queue policy, not a queue-local environment setting",
    "use-site-account": "queue policy, not a queue-local environment setting",
    "use-site-qos": "queue policy, not a queue-local environment setting",
    "max-nodes": "queue limit, not a queue-local environment setting",
    "max-gpus-per-node": "queue limit, not a queue-local environment setting",
    "max-cpus-per-node": "queue limit, not a queue-local environment setting",
    "max-mem-per-node": "queue limit, not a queue-local environment setting",
    "max-time": "queue limit, not a queue-local environment setting",
    "default-time": "queue default, not a queue-local environment setting",
    "limits": "queue limits belong under queues.<alias>.limits, not an environment",
    "stages": "stages are owned by the queue or target, not an environment",
    "provision-env": "host provisioning hooks are owned by the queue, not an environment",
    "provision_env": "host provisioning hooks are owned by the queue, not an environment",
    "runtime": "container runtime is owned by the target, not an environment",
    "route": "route settings are owned by the target, not an environment",
    "commands": "host commands are owned by the target, not an environment",
    "host-home": "host-home is owned by the target, not an environment",
    "host_home": "host-home is owned by the target, not an environment",
    "private_key": "keys are owned by the target/operator, not an environment",
    "client_key": "keys are owned by the target/operator, not an environment",
    "default-environment": "set default-environment on the queue, not an environment",
    "bindings": "config v2 migration: bindings are replaced by queue-local environments",
    "presets": "config v2 migration: presets are replaced by queue-local environments",
    "default-preset": "config v2 migration: use the queue default-environment",
    "build_location": "use 'build-location'",
    "clean_image": "use 'clean-image'",
    "image_digest": "use 'image-digest'",
    "build_revision": "use 'build-revision'",
    "container-user": "use 'container_user'",
    "root-mode": "use 'root_mode'",
    "host-key-sha256": "use 'host_key_sha256'",
}
_QUEUE_V2_HINTS = {
    "bindings": "config v2 migration: bindings are replaced by queue-local environments under queues.<alias>.environments",
    "presets": "config v2 migration: presets are replaced by queue-local environments",
    "default-preset": "config v2 migration: use default-environment on the queue",
    "tests": "config v2 migration: configure test policy under queues.<alias>.test",
    "discovery": "config v2 migration: discovery fields belong under slurm.inspect.fields",
    "shared-create": "config v2 migration: grant shared-create under clients.<id>.access.<target>",
    "default_environment": "use 'default-environment'",
    "provision_env": "use 'provision-env'",
}
_QUEUE_V2_ALLOWED = frozenset(
    {
        "partition",
        "account",
        "qos",
        "use-site-account",
        "use-site-qos",
        "default-environment",
        "default-time",
        "limits",
        "max-time",
        "max-nodes",
        "max-gpus-per-node",
        "max-cpus-per-node",
        "max-mem-per-node",
        "node",
        "allocation",
        "stages",
        "provision-env",
        "test",
        "environments",
    }
)
_QUEUE_V2_LIMITS_KEYS = frozenset(
    {
        "nodes",
        "time",
        "gpus-per-node",
        "cpus-per-node",
        "mem-per-node",
    }
)
_QUEUE_V2_LIMITS_HINTS = {
    "default-time": "default-time belongs on the queue table, not inside limits",
    "max-nodes": "use 'max-nodes' on the queue table or migrate to limits.nodes",
    "max-gpus-per-node": "use 'max-gpus-per-node' on the queue table or migrate to limits.gpus-per-node",
    "max-cpus-per-node": "use 'max-cpus-per-node' on the queue table or migrate to limits.cpus-per-node",
    "max-mem-per-node": "use 'max-mem-per-node' on the queue table or migrate to limits.mem-per-node",
    "max-time": "use 'max-time' on the queue table or migrate to limits.time",
}
_QUEUE_V2_FLAT_LIMIT_KEYS = (
    "max-nodes",
    "max-gpus-per-node",
    "max-cpus-per-node",
    "max-mem-per-node",
    "max-time",
)


def _load_queue_provision_env_v2(raw: object, where: str) -> "QueueProvisionEnv":
    from .slurm_policy import QueueProvisionEnv

    if not isinstance(raw, dict):
        raise ConfigError(f"[{where}] must be a table with 'login'/'compute' arrays")
    _reject_unknown_keys_hinted(
        raw,
        {"login", "compute"},
        where,
        {
            "login_provision_env": "use 'login'",
            "compute_provision_env": "use 'compute'",
        },
    )
    try:
        return QueueProvisionEnv(
            login=raw.get("login", ()),
            compute=raw.get("compute", ()),
        )
    except ConfigError as exc:
        raise ConfigError(f"[{where}]: {exc}") from exc


_LIMITS_FLAT_TO_NESTED = {
    "max-nodes": "nodes",
    "max-time": "time",
    "max-gpus-per-node": "gpus-per-node",
    "max-cpus-per-node": "cpus-per-node",
    "max-mem-per-node": "mem-per-node",
}


def _parse_queue_limits_v2(
    name: str,
    alias: str,
    table: Mapping[str, Any],
    sub_where: str,
    node_shape: object,
    base_safety_nodes: int | None,
) -> tuple[int, int, int, int, int, int, frozenset[str]]:
    """Parse v2 runnable queue caps in nested ``limits`` or complete flat form.

    The physical node shape is resolved before this call.  Optional per-node
    ceilings are derived independently from the resolved node only when the
    nested key is absent; membership (not truthiness) distinguishes an explicit
    zero or equal-valued pin from omission.  A complete legacy five-key flat
    form is accepted only when no ``limits`` table is present; mixed and
    partial legacy forms are rejected.
    """
    if "default-time" not in table:
        raise ConfigError(f"[{sub_where}] requires 'default-time'")
    default_time = parse_duration_minutes_exact(
        table["default-time"], where=f"{sub_where}.default-time"
    )

    flat_present = [
        key for key in _QUEUE_V2_FLAT_LIMIT_KEYS if key in table
    ]
    limits_present = "limits" in table
    if limits_present and flat_present:
        nested_names = ", ".join(
            _LIMITS_FLAT_TO_NESTED[key] for key in flat_present
        )
        raise ConfigError(
            f"[{sub_where}] mixes flat queue cap key(s) "
            f"{', '.join(flat_present)} with [{sub_where}.limits] "
            f"(nested key(s): {nested_names}); use the nested limits table only"
        )

    presence: set[str] = set()
    if limits_present:
        limits_where = f"{sub_where}.limits"
        limits_raw = table["limits"]
        if not isinstance(limits_raw, dict):
            raise ConfigError(
                f"[{limits_where}] must be a table with mandatory 'nodes' and 'time'"
            )
        _reject_unknown_keys_hinted(
            limits_raw,
            _QUEUE_V2_LIMITS_KEYS,
            limits_where,
            _QUEUE_V2_LIMITS_HINTS,
        )
        for required in ("nodes", "time"):
            if required not in limits_raw:
                raise ConfigError(
                    f"[{limits_where}] requires {required!r}"
                )
        max_nodes = _validate_positive_int(
            limits_raw["nodes"], f"{limits_where}.nodes"
        )
        max_time = parse_duration_minutes_exact(
            limits_raw["time"], where=f"{limits_where}.time"
        )
        presence.update({"nodes", "time"})
        if "gpus-per-node" in limits_raw:
            max_gpus = _validate_positive_int(
                limits_raw["gpus-per-node"],
                f"{limits_where}.gpus-per-node",
                allow_zero=True,
            )
            presence.add("gpus-per-node")
        else:
            max_gpus = node_shape.gpus  # type: ignore[attr-defined]
        if "cpus-per-node" in limits_raw:
            max_cpus = _validate_positive_int(
                limits_raw["cpus-per-node"],
                f"{limits_where}.cpus-per-node",
            )
            presence.add("cpus-per-node")
        else:
            max_cpus = node_shape.cpus  # type: ignore[attr-defined]
        if "mem-per-node" in limits_raw:
            max_mem = parse_memory_mib_exact(
                limits_raw["mem-per-node"],
                where=f"{limits_where}.mem-per-node",
            )
            presence.add("mem-per-node")
        else:
            # Inherited/derived memory is already MiB; never re-parse integer
            # memory through the string parser.
            max_mem = node_shape.memory_mib  # type: ignore[attr-defined]
        source = "limits"
    else:
        missing = [
            key for key in _QUEUE_V2_FLAT_LIMIT_KEYS if key not in table
        ]
        if missing:
            raise ConfigError(
                f"[{sub_where}] requires {missing[0]!r} (complete legacy flat "
                "queue caps, or replace all five flat keys with a nested "
                f"[{sub_where}.limits] table)"
            )
        max_nodes = _validate_positive_int(
            table["max-nodes"], f"{sub_where}.max-nodes"
        )
        max_time = parse_duration_minutes_exact(
            table["max-time"], where=f"{sub_where}.max-time"
        )
        max_gpus = _validate_positive_int(
            table["max-gpus-per-node"],
            f"{sub_where}.max-gpus-per-node",
            allow_zero=True,
        )
        max_cpus = _validate_positive_int(
            table["max-cpus-per-node"],
            f"{sub_where}.max-cpus-per-node",
        )
        max_mem = parse_memory_mib_exact(
            table["max-mem-per-node"], where=f"{sub_where}.max-mem-per-node"
        )
        presence.update(
            {"nodes", "time", "gpus-per-node", "cpus-per-node", "mem-per-node"}
        )
        source = "flat"

    if default_time > max_time:
        if source == "limits":
            raise ConfigError(
                f"[{sub_where}] default-time must not exceed "
                f"[{sub_where}.limits.time] ({default_time} > {max_time} minutes)"
            )
        raise ConfigError(
            f"[{sub_where}] default-time must not exceed max-time "
            f"({default_time} > {max_time} minutes)"
        )
    if base_safety_nodes is not None and max_nodes > base_safety_nodes:
        if source == "limits":
            raise ConfigError(
                f"[{sub_where}.limits.nodes] must not exceed the target "
                f"allocation.max-nodes safety ceiling {base_safety_nodes}"
            )
        raise ConfigError(
            f"[{sub_where}] max-nodes must not exceed the base allocation "
            f"safety ceiling {base_safety_nodes}"
        )
    if max_gpus > node_shape.gpus:  # type: ignore[attr-defined]
        if source == "limits":
            raise ConfigError(
                f"[{sub_where}.limits.gpus-per-node] must not exceed the "
                f"resolved node shape gpus {node_shape.gpus}"  # type: ignore[attr-defined]
            )
        raise ConfigError(
            f"[{sub_where}] max-gpus-per-node must not exceed the node shape "
            f"capacity {node_shape.gpus}"  # type: ignore[attr-defined]
        )
    if max_cpus > node_shape.cpus:  # type: ignore[attr-defined]
        if source == "limits":
            raise ConfigError(
                f"[{sub_where}.limits.cpus-per-node] must not exceed the "
                f"resolved node shape cpus {node_shape.cpus}"  # type: ignore[attr-defined]
            )
        raise ConfigError(
            f"[{sub_where}] max-cpus-per-node must not exceed the node shape "
            f"capacity {node_shape.cpus}"  # type: ignore[attr-defined]
        )
    if max_mem > node_shape.memory_mib:  # type: ignore[attr-defined]
        if source == "limits":
            raise ConfigError(
                f"[{sub_where}.limits.mem-per-node] must not exceed the "
                f"resolved node shape memory {node_shape.memory_mib} MiB"  # type: ignore[attr-defined]
            )
        raise ConfigError(
            f"[{sub_where}] max-mem-per-node must not exceed the node shape "
            f"capacity {node_shape.memory_mib} MiB"  # type: ignore[attr-defined]
        )
    return (
        max_nodes,
        max_gpus,
        max_cpus,
        max_mem,
        max_time,
        default_time,
        frozenset(presence),
    )


def _load_queues_v2(
    name: str,
    raw: object,
    *,
    node: NodeConfig | None,
    allocation: AllocationConfig | None,
    sbatch_stage: SlurmStageConfig | None,
    srun_stage: SlurmStageConfig | None,
    sbatch_present: bool,
    srun_present: bool,
    container: ContainerConfig | None,
    recipes: Mapping[str, EnvironmentRecipe],
    target_root_mode: str = "fakeroot",
) -> Mapping[str, "QueueProfile | StubQueue"]:
    from .slurm_policy import (
        Association,
        NodeShape,
        QueueProfile,
        QueueProvisionEnv,
        StubQueue,
        resolve_queue_environment,
    )

    where = f"targets.{name}.queues"
    if not isinstance(raw, dict):
        raise ConfigError(f"[{where}] must be a table")
    if not raw:
        raise ConfigError(f"[{where}] must define at least one named queue")
    base_allocation = allocation if allocation is not None else AllocationConfig()
    base_safety_nodes = allocation.max_nodes if allocation is not None else None
    result: dict[str, QueueProfile | StubQueue] = {}
    for alias_key, table in raw.items():
        alias = validate_target_name(alias_key)
        sub_where = f"{where}.{alias}"
        if not isinstance(table, dict):
            raise ConfigError(f"[{sub_where}] must be a table")
        keys = set(table)
        if keys <= {"partition", "test"}:
            partition = alias
            explicit_partition = False
            if "partition" in table:
                partition = validate_literal_name(
                    table["partition"], what="partition name"
                )
                explicit_partition = True
            test_policy = (
                _parse_test_policy_table(
                    table["test"], partition, f"{sub_where}.test"
                )
                if "test" in table
                else None
            )
            result[alias] = StubQueue(
                name=alias,
                partition=partition,
                explicit_partition=explicit_partition,
                test=test_policy,
            )
            continue
        _reject_unknown_keys_hinted(
            table, _QUEUE_V2_ALLOWED, sub_where, _QUEUE_V2_HINTS
        )
        if "partition" not in table:
            raise ConfigError(
                f"[{sub_where}] requires 'partition' (or an empty/discovery-only "
                "stub containing only partition and test)"
            )
        partition = validate_literal_name(table["partition"], what="partition name")
        account = _load_queue_association_side(
            table, "account", "use-site-account", sub_where
        )
        qos = _load_queue_association_side(table, "qos", "use-site-qos", sub_where)
        association = Association(
            account=account[0],
            use_site_account=account[1],
            qos=qos[0],
            use_site_qos=qos[1],
        )
        # Node shape: complete replacement or inherit the reviewed base node.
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
            if node is not None:
                if node.cpus is not None and q_cpus > node.cpus:
                    raise ConfigError(
                        f"{node_where}.cpus must not exceed the base node capacity {node.cpus}"
                    )
                base_gpus = node.gpus if node.gpus is not None else 0
                if q_gpus > base_gpus and node.gpus is not None:
                    raise ConfigError(
                        f"{node_where}.gpus must not exceed the base node capacity {base_gpus}"
                    )
                if node.memory is not None:
                    base_mem = parse_memory_mib_exact(
                        node.memory, where=f"targets.{name}.node.memory"
                    )
                    if q_mem > base_mem:
                        raise ConfigError(
                            f"{node_where}.memory must not exceed the base node "
                            f"capacity {base_mem} MiB"
                        )
            node_shape = NodeShape(cpus=q_cpus, gpus=q_gpus, memory_mib=q_mem)
        else:
            if node is None or node.cpus is None or node.memory is None:
                raise ConfigError(
                    f"target {name!r}: queue {alias!r} inherits the node shape and "
                    f"requires a base [targets.{name}.node] with cpus and memory"
                )
            base_gpus = node.gpus if node.gpus is not None else 0
            base_mem = parse_memory_mib_exact(
                node.memory, where=f"targets.{name}.node.memory"
            )
            node_shape = NodeShape(
                cpus=node.cpus, gpus=base_gpus, memory_mib=base_mem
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
                stages_raw,
                {"sbatch", "sbatch-map", "srun", "srun-map"},
                stages_where,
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
        (
            max_nodes,
            max_gpus,
            max_cpus,
            max_mem,
            max_time,
            default_time,
            limits_explicit,
        ) = _parse_queue_limits_v2(
            name, alias, table, sub_where, node_shape, base_safety_nodes
        )
        # Queue-local environments.
        envs_raw = table.get("environments", {})
        if not isinstance(envs_raw, dict):
            raise ConfigError(f"[{sub_where}.environments] must be a table")
        environments: dict[str, object] = {}
        queue_defaults: dict[str, object] = {}
        if profile_allocation.default_gpus is not None:
            queue_defaults["gpus-per-node"] = profile_allocation.default_gpus
        if profile_allocation.default_cpus is not None:
            queue_defaults["cpus-per-node"] = profile_allocation.default_cpus
        for env_key, env_table in envs_raw.items():
            env_name = validate_target_name(env_key)
            env_where = f"{sub_where}.environments.{env_name}"
            if not isinstance(env_table, dict):
                raise ConfigError(f"[{env_where}] must be a table")
            _reject_unknown_keys_hinted(
                env_table, _V2_LOCAL_ENV_KEYS, env_where, _V2_LOCAL_ENV_HINTS
            )
            try:
                if "build-revision" in env_table:
                    _validate_v2_build_revision(
                        env_table["build-revision"],
                        what="build-revision",
                    )
                env_obj = resolve_queue_environment(
                    env_name,
                    container=container,
                    recipe=recipes.get(env_name),
                    local=env_table,
                )
            except ConfigError as exc:
                raise ConfigError(f"[{env_where}]: {exc}") from exc
            if target_root_mode == "clean" and env_obj.root_mode == "fakeroot":
                raise ConfigError(
                    f"[{env_where}]: queue-local environment may not relax "
                    "target root_mode 'clean' to 'fakeroot'"
                )
            environments[env_name] = env_obj
            env_defaults: dict[str, object] = {}
            for key, attr in (
                ("nodes", "nodes"),
                ("gpus-per-node", "gpus_per_node"),
                ("cpus-per-node", "cpus_per_node"),
                ("mem-per-node", "mem_per_node_mib"),
            ):
                value = getattr(env_obj, attr)
                if value is not None:
                    env_defaults[key] = value
            try:
                from .allocation import validate_environment_defaults

                validate_environment_defaults(
                    queue_defaults=queue_defaults,
                    environment_defaults=env_defaults,
                )
            except ConfigError as exc:
                raise ConfigError(f"[{env_where}]: {exc}") from exc
        default_environment = table.get("default-environment")
        if default_environment is not None:
            if not isinstance(default_environment, str):
                raise ConfigError(
                    f"[{sub_where}].default-environment must be a string"
                )
            default_environment = validate_target_name(default_environment)
            if default_environment not in environments:
                raise ConfigError(
                    f"[{sub_where}] default-environment {default_environment!r} "
                    "is not a queue-local environment"
                )
        provision = (
            _load_queue_provision_env_v2(
                table["provision-env"], f"{sub_where}.provision-env"
            )
            if "provision-env" in table
            else QueueProvisionEnv()
        )
        test_policy = (
            _parse_test_policy_table(
                table["test"], partition, f"{sub_where}.test"
            )
            if "test" in table
            else None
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
            environments=MappingProxyType(environments),  # type: ignore[arg-type]
            default_environment=default_environment,
            provision_env=provision,
            test=test_policy,
            limits_explicit=limits_explicit,
        )
    return MappingProxyType(result)


_STRICT_V2_TARGET_KEYS = frozenset(set(_STRICT_TARGET_KEYS) | {"queues"})
_TARGET_V2_HINTS = {
    "presets": "config v2 migration: presets are replaced by queue-local environments",
    "default-preset": "config v2 migration: set default-environment on a queue",
    "bindings": "config v2 migration: bindings are replaced by queue-local environments",
}


def _load_target_v2_canonical(
    name: str,
    value: dict,
    ssh: SSHConfig,
    *,
    pools: Mapping[str, "ResourcePoolPolicy"] | None,
) -> TargetConfig:
    validate_target_name(name)
    if not isinstance(value, dict):
        raise ConfigError(f"[targets.{name}] must be a table")
    _reject_unknown_keys_hinted(
        value, _STRICT_V2_TARGET_KEYS, f"targets.{name}", _TARGET_V2_HINTS
    )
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

    native_access = value.get("native_access", False)
    if type(native_access) is not bool:
        raise ConfigError(
            f"target {name!r} native_access must be true or false"
        )

    user = value.get("user", "")
    has_ssh_targets = "ssh_targets" in value
    ssh_targets = tuple(value.get("ssh_targets", ()))
    kind = value.get("transport")
    if kind is None:
        kind = "tunnel" if has_ssh_targets else "direct"
    transport = TransportConfig(
        kind=kind,
        remote_host=value.get("remote_host", "127.0.0.1"),
        remote_port=_int(
            value.get("remote_port"), f"targets.{name}.remote_port", 2222
        ),
        ssh_targets=ssh_targets,
        proxy_jump=value.get("proxy_jump"),
    )
    node = _load_node_config(name, value.get("node"))
    allocation = _load_allocation_config(name, value.get("allocation"))
    slurm_raw = value.get("slurm")
    slurm_base, sbatch_present, srun_present = _load_slurm_config_v2(
        name, slurm_raw
    )
    if slurm_base is not None and slurm_base.cluster_id is not None:
        if target_cluster_id is not None:
            raise ConfigError(
                f"[targets.{name}] sets cluster id in both the target and slurm tables"
            )
        target_cluster_id = slurm_base.cluster_id
    container = _load_container_config(name, value.get("container"))
    bundle = _load_bundle_config(name, value.get("bundle"))
    recipes = _load_environment_recipes_v2(name, value.get("environments"))
    queues = _load_queues_v2(
        name,
        value.get("queues", {}),
        node=node,
        allocation=allocation,
        sbatch_stage=slurm_base.sbatch if slurm_base is not None else None,
        srun_stage=slurm_base.srun if slurm_base is not None else None,
        sbatch_present=sbatch_present,
        srun_present=srun_present,
        container=container,
        recipes=recipes,
        target_root_mode=value.get(
            "root_mode", value.get("root-mode", "fakeroot")
        ),
    )
    resource_pool = slurm_base.resource_pool if slurm_base is not None else None
    if resource_pool is None:
        raise ConfigError(
            f"target {name!r}: canonical Slurm queues require [targets.{name}.slurm] "
            "resource-pool"
        )
    if pools is None or resource_pool not in pools:
        raise ConfigError(
            f"target {name!r}: references unknown resource pool {resource_pool!r}"
        )
    slurm = replace(
        slurm_base,
        queues=queues,  # type: ignore[arg-type]
        default_queue=(
            slurm_base.default_queue if slurm_base is not None else None
        ),
        shared_queue=(
            slurm_base.shared_queue if slurm_base is not None else None
        ),
        inspect=slurm_base.inspect if slurm_base is not None else None,
        resource_pool=resource_pool,
        cluster_id=target_cluster_id,
    )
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
        container=container,
        bundle=bundle,
        native_access=native_access,
        root_mode=value.get("root_mode", value.get("root-mode", "fakeroot")),
        clean_home=value.get("clean_home", value.get("clean-home")),
        home_base=value.get("home_base", value.get("home-base")),
        idle_stop=_float(value.get("idle_stop"), f"targets.{name}.idle_stop", 0.0),
        environment_recipes=recipes,
    )
    from .slurm_policy import TargetSlurmPolicy, validate_target_policy

    policy = TargetSlurmPolicy(
        cluster_id=target_cluster_id,
        resource_pool=resource_pool,
        default_queue=slurm.default_queue,
        shared_queue=slurm.shared_queue,
        shared_create_default=False,
        inspect=slurm.inspect,
        queues=queues,
        discovery=None,
        tests=MappingProxyType({}),
    )
    target = replace(target, slurm_policy=policy)
    validate_target_policy(target)
    _require_provisioning_mode(target)
    return target


def _v2_has_unprofiled_slurm(value: Mapping[str, Any]) -> bool:
    if "node" in value or "allocation" in value:
        return True
    if "slurm" in value:
        slurm = value["slurm"]
        if not isinstance(slurm, dict):
            return True
        return bool(slurm)
    return False


def _v2_configured_names(raw: dict) -> list[str]:
    names: list[str] = []
    for target, value in _require_table(raw, "targets").items():
        names.append(target)
        if not isinstance(value, dict):
            continue
        if "queues" in value:
            continue
        if _v2_has_unprofiled_slurm(value):
            continue
        names += list(_environment_tables(target, value))
    return names


def _load_targets_v2(
    raw: dict,
    ssh: SSHConfig,
    *,
    pools: Mapping[str, "ResourcePoolPolicy"],
) -> dict[str, TargetConfig]:
    targets: dict[str, TargetConfig] = {}
    names = _v2_configured_names(raw)
    for name in names:
        if names.count(name) > 1:
            raise ConfigError(
                f"{name!r} names more than one target or environment; "
                "each needs a unique name"
            )
    for name, value in _require_table(raw, "targets").items():
        validate_target_name(name)
        if not isinstance(value, dict):
            raise ConfigError(f"[targets.{name}] must be a table")
        if "queues" in value:
            targets[name] = _load_target_v2_canonical(
                name, value, ssh, pools=pools
            )
            continue
        if _v2_has_unprofiled_slurm(value):
            raise ConfigError(
                f"[targets.{name}] legacy unprofiled Slurm target is not "
                "supported in config v2; keep it in a versionless config or "
                "migrate its queues to [targets."
                f"{name}.queues]"
            )
        # Non-Slurm targets keep the original runtime configuration and the
        # legacy dotted environment expansion; only exact access entries grant
        # rights in v2.
        target = _load_target(name, value, ssh, strict=True, pools=pools)
        environments = _environment_tables(name, value)
        if environments and (target.bundle is None or target.container is None):
            raise ConfigError(
                f"target {name!r} environments require a [targets.{name}.container] "
                f"and a [targets.{name}.bundle] block"
            )
        targets[name] = (
            replace(target, login=name, idle_stop=0.0)
            if environments
            else target
        )
        for full_name, table in environments.items():
            targets[full_name] = _load_environment(
                full_name, table, target, value, ssh, strict=True, pools=pools
            )
    _validate_pool_memberships(targets)
    return targets


_V2_CLIENT_KEYS = frozenset(
    {"token", "token_hash", "label", "access", "resource_limits", "admin"}
)
# Client preset grant tables are config v2 only; _V2_CLIENT_KEYS itself stays
# unchanged for legacy compatibility.
_V2_CLIENT_KEYS_V2 = frozenset(_V2_CLIENT_KEYS | {"presets"})
_V2_CLIENT_HINTS = {
    "targets": "config v2 migration: use [clients.<id>.access.<target>]",
    "job_limits": "config v2 migration: use clients.<id>.access.<target>.max-jobs",
    "allowed_queues": "config v2 migration: use [clients.<id>.access.<target>.queues.<alias>]",
    "queue_limits": "config v2 migration: use clients.<id>.access.<target>.queues.<alias>.max-jobs",
    "slurm_discovery": "config v2 migration: use an empty client queue entry plus slurm.inspect.fields",
    "slurm_tests": "config v2 migration: use clients.<id>.access.<target>.queues.<alias>.test and queue-local test",
    "shared_create": "config v2 migration: use clients.<id>.access.<target>.shared-create",
}
_ACCESS_TARGET_V2_KEYS = frozenset(
    {"max-jobs", "shared-create", "queues", "environment-limits"}
)
_ACCESS_TARGET_V2_HINTS = {
    "max_jobs": "use 'max-jobs'",
    "shared_create": "use 'shared-create'",
    "environment_limits": "use 'environment-limits'",
    "targets": "config v2 migration: access is keyed by target",
    "job_limits": "config v2 migration: use 'max-jobs'",
}
_ACCESS_QUEUE_V2_KEYS = frozenset(
    {"environments", "max-jobs", "test", "associations", "shared-use"}
)
_ACCESS_QUEUE_V2_HINTS = {
    "limits": "queue limits belong to the target queue, not a client access grant",
    "environment": "use 'environments' as an array of environment names",
    "max_jobs": "use 'max-jobs'",
    "shared_use": "use 'shared-use'",
    "shared-use": "shared-use requires a named environment grant",
    "shared-create": "shared-create belongs on the target access entry",
    "shared_create": "shared-create belongs on the target access entry",
}


def _load_client_access_v2(
    client_id: str,
    raw: object,
    targets: Mapping[str, TargetConfig],
) -> Mapping[str, "TargetAccess"]:
    from .slurm_policy import QueueAccess, StubQueue, TargetAccess

    if not isinstance(raw, dict):
        raise ConfigError(f"[clients.{client_id}].access must be a table")
    result: dict[str, TargetAccess] = {}
    for target_key, table in raw.items():
        if not isinstance(target_key, str) or "*" in target_key:
            raise ConfigError(
                f"[clients.{client_id}.access] contains a wildcard or invalid target {target_key!r}"
            )
        target_name = validate_target_name(target_key)
        where = f"clients.{client_id}.access.{target_name}"
        if target_name not in targets:
            raise ConfigError(f"[{where}] references unknown target {target_name!r}")
        if not isinstance(table, dict):
            raise ConfigError(f"[{where}] must be a table")
        _reject_unknown_keys_hinted(
            table, _ACCESS_TARGET_V2_KEYS, where, _ACCESS_TARGET_V2_HINTS
        )
        target_config = targets[target_name]
        policy = target_config.slurm_policy
        target_queues = policy.queues if policy is not None else MappingProxyType({})
        max_jobs = 1
        if "max-jobs" in table:
            max_jobs = _validate_v2_nonneg_int(
                table["max-jobs"], f"{where}.max-jobs"
            )
        shared_create = _validate_v2_bool(table, "shared-create", where)
        environment_limits: dict[str, int] = {}
        if "environment-limits" in table:
            limits_raw = table["environment-limits"]
            if not isinstance(limits_raw, dict):
                raise ConfigError(f"[{where}.environment-limits] must be a table")
            known_environments: set[str] = set(target_config.environment_recipes)
            if policy is not None:
                for queue_profile in policy.queues.values():
                    if not isinstance(queue_profile, StubQueue):
                        known_environments.update(queue_profile.environments)
            for env_key, limit in limits_raw.items():
                if not isinstance(env_key, str) or "*" in env_key:
                    raise ConfigError(
                        f"[{where}.environment-limits] contains a wildcard or invalid environment {env_key!r}"
                    )
                env_name = validate_target_name(env_key)
                if env_name not in known_environments:
                    raise ConfigError(
                        f"[{where}.environment-limits] references unknown environment {env_name!r}"
                    )
                environment_limits[env_name] = _validate_v2_nonneg_int(
                    limit, f"{where}.environment-limits.{env_name}"
                )
        queues: dict[str, QueueAccess] = {}
        if "queues" in table:
            queues_raw = table["queues"]
            if not isinstance(queues_raw, dict):
                raise ConfigError(f"[{where}.queues] must be a table")
            for queue_key, qtable in queues_raw.items():
                if not isinstance(queue_key, str) or "*" in queue_key:
                    raise ConfigError(
                        f"[{where}.queues] contains a wildcard or invalid queue {queue_key!r}"
                    )
                alias = validate_target_name(queue_key)
                qwhere = f"{where}.queues.{alias}"
                if alias not in target_queues:
                    raise ConfigError(
                        f"[{qwhere}] references unknown queue {alias!r}"
                    )
                if not isinstance(qtable, dict):
                    raise ConfigError(f"[{qwhere}] must be a table")
                _reject_unknown_keys_hinted(
                    qtable,
                    _ACCESS_QUEUE_V2_KEYS,
                    qwhere,
                    _ACCESS_QUEUE_V2_HINTS,
                )
                target_queue = target_queues[alias]
                is_stub = isinstance(target_queue, StubQueue)
                env_grant: list[str] = []
                if "environments" in qtable:
                    envs_raw = qtable["environments"]
                    if not isinstance(envs_raw, (list, tuple)) or isinstance(
                        envs_raw, str
                    ):
                        raise ConfigError(
                            f"{qwhere}.environments must be an array of environment names"
                        )
                    for env_entry in envs_raw:
                        if not isinstance(env_entry, str) or "*" in env_entry:
                            raise ConfigError(
                                f"{qwhere}.environments contains a wildcard or invalid environment {env_entry!r}"
                            )
                        env_name = validate_target_name(env_entry)
                        if env_name in env_grant:
                            raise ConfigError(
                                f"{qwhere}.environments contains duplicate {env_name!r}"
                            )
                        if is_stub:
                            raise ConfigError(
                                f"[{qwhere}].environments cannot name environments on a discovery-only stub queue"
                            )
                        if env_name not in target_queue.environments:  # type: ignore[union-attr]
                            raise ConfigError(
                                f"[{qwhere}].environments references unknown environment {env_name!r}"
                            )
                        env_grant.append(env_name)
                queue_max: int | None = None
                if "max-jobs" in qtable and qtable["max-jobs"] is not None:
                    queue_max = _validate_v2_nonneg_int(
                        qtable["max-jobs"], f"{qwhere}.max-jobs"
                    )
                if queue_max is not None and queue_max > 0:
                    if is_stub:
                        raise ConfigError(
                            f"[{qwhere}] cannot set a positive max-jobs on a discovery-only stub queue"
                        )
                    if not env_grant:
                        raise ConfigError(
                            f"[{qwhere}] cannot set a positive max-jobs without grant environments"
                        )
                test_flag = _validate_v2_bool(qtable, "test", qwhere)
                associations = _validate_v2_bool(qtable, "associations", qwhere)
                shared_use = _validate_v2_bool(qtable, "shared-use", qwhere)
                if test_flag:
                    if target_queue.test is None:  # type: ignore[union-attr]
                        raise ConfigError(
                            f"[{qwhere}] test=true requires a queue test policy on target queue {alias!r}"
                        )
                if associations:
                    if (
                        policy is None
                        or policy.inspect is None
                        or "own-associations" not in policy.inspect.fields
                    ):
                        raise ConfigError(
                            f"[{qwhere}] associations=true requires slurm.inspect.fields to include 'own-associations'"
                        )
                if shared_use:
                    if is_stub:
                        raise ConfigError(
                            f"[{qwhere}] shared-use cannot be granted on a discovery-only stub queue"
                        )
                    if not env_grant:
                        raise ConfigError(
                            f"[{qwhere}] shared-use requires a named environment grant"
                        )
                queues[alias] = QueueAccess(
                    environments=frozenset(env_grant),
                    max_jobs=queue_max,
                    test=test_flag,
                    associations=associations,
                    shared_use=shared_use,
                )
        result[target_name] = TargetAccess(
            max_jobs=max_jobs,
            shared_create=shared_create,
            queues=MappingProxyType(queues),
            environment_limits=MappingProxyType(environment_limits),
        )
    return MappingProxyType(result)


def _load_preset_definitions_v2(
    raw: Mapping[str, Any],
    *,
    real_target_names: frozenset[str],
) -> Mapping[str, "PresetDefinition"]:
    """Load v2 ``[presets.<alias>]`` definitions from the raw config table."""
    if "presets" not in raw:
        return MappingProxyType({})
    from .presets import parse_preset_definitions_v2

    return parse_preset_definitions_v2(
        raw.get("presets"), real_target_names=real_target_names
    )


def _load_client_preset_grants_v2(
    client_id: str,
    raw_presets: object,
    definitions: Mapping[str, "PresetDefinition"],
    *,
    target_access: Mapping[str, object],
    effective_target_max_jobs: Any,
) -> Mapping[str, "PresetGrant"]:
    """Load strict v2 ``[clients.<id>.presets.<alias>]`` grant tables."""
    if raw_presets is None:
        return MappingProxyType({})
    from .presets import parse_client_preset_grants_v2

    return parse_client_preset_grants_v2(
        client_id,
        raw_presets,
        definitions,
        target_access=target_access,
        effective_target_max_jobs=effective_target_max_jobs,
    )


def _load_clients_v2(
    raw: dict,
    targets: Mapping[str, TargetConfig],
    external_hashes: dict[str, str] | None,
    pools: Mapping[str, "ResourcePoolPolicy"],
    *,
    preset_definitions: Mapping[str, "PresetDefinition"] | None = None,
) -> dict[str, ClientConfig]:
    from .slurm_policy import ClientSlurmPolicy

    external_hashes = external_hashes or {}
    if preset_definitions is None:
        preset_definitions = MappingProxyType({})
    clients: dict[str, ClientConfig] = {}
    seen_hashes: dict[str, str] = {}
    table = _require_table(raw, "clients")
    for client_id, value in table.items():
        validate_target_name(client_id)
        if not isinstance(value, dict):
            raise ConfigError(f"[clients.{client_id}] must be a table")
        _reject_unknown_keys_hinted(
            value, _V2_CLIENT_KEYS_V2, f"clients.{client_id}", _V2_CLIENT_HINTS
        )
        token_hash = value.get("token_hash")
        token = value.get("token")
        if token_hash is None and token is None:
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
        if "access" not in value:
            raise ConfigError(
                f"[clients.{client_id}] config v2 requires an 'access' table "
                "listing target grants"
            )
        access = _load_client_access_v2(client_id, value.get("access"), targets)

        def _target_ceiling(target: str, _access: Mapping[str, object] = access) -> int:
            entry = _access.get(target)
            if entry is None:
                return 0
            value = getattr(entry, "max_jobs", 0)
            if isinstance(value, bool) or not isinstance(value, int):
                return 0
            return value

        preset_grants = _load_client_preset_grants_v2(
            client_id,
            value.get("presets"),
            preset_definitions,
            target_access=access,
            effective_target_max_jobs=_target_ceiling,
        )
        resource_limits = _load_client_resource_limits(
            client_id, value.get("resource_limits"), pools
        )
        admin = value.get("admin", False)
        if type(admin) is not bool:
            raise ConfigError(
                f"[clients.{client_id}] admin must be true or false"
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
            targets=tuple(access.keys()),
            allow_all=False,
            label=str(label) if label is not None else None,
            job_limits={},
            slurm_policy=ClientSlurmPolicy(
                resource_limits=resource_limits,
                access=access,
            ),
            admin=admin,
            config_version=CONFIG_VERSION_V2,
            preset_grants=preset_grants,
        )
    return clients


def _reject_v2_markers_in_legacy(raw: Mapping[str, Any]) -> None:
    if CONFIG_VERSION_KEY in raw:
        raise ConfigError(
            f"'{CONFIG_VERSION_KEY}' requires a supported integer config version"
        )
    if "presets" in raw:
        raise ConfigError(
            "[presets] requires config-version = 2; top-level preset "
            "definitions are supported only in config v2"
        )
    targets = raw.get("targets")
    if isinstance(targets, dict):
        for name, value in targets.items():
            if isinstance(value, dict) and "queues" in value:
                raise ConfigError(
                    f"[targets.{name}] uses config v2 key 'queues'; set "
                    f"'{CONFIG_VERSION_KEY} = 2' in the entry config file "
                    "(legacy v1 files cannot be mixed with v2)"
                )
    clients = raw.get("clients")
    if isinstance(clients, dict):
        for name, value in clients.items():
            if not isinstance(value, dict):
                continue
            if "presets" in value:
                raise ConfigError(
                    f"[clients.{name}.presets] requires config-version = 2; "
                    "client preset grants are supported only in config v2"
                )
            if "access" in value:
                raise ConfigError(
                    f"[clients.{name}] uses config v2 key 'access'; set "
                    f"'{CONFIG_VERSION_KEY} = 2' in the entry config file "
                    "(legacy v1 files cannot be mixed with v2)"
                )


def _validate_presets_with_snapshot(
    config: GatewayConfig, snapshot: "PolicySnapshot"
) -> None:
    """Validate preset references/candidates at initial config load.

    ``build_policy_snapshot`` owns freezing ``snapshot.presets`` and the
    preset-aware revision (Task C).  When that hook has not populated presets
    yet (or a custom snapshot builder predates it), perform the same pure
    structural/reference/candidate validation here so invalid preset
    references/grants abort the initial load.  Configs without presets skip
    this entirely and keep their exact existing snapshot/revision identity.
    """
    definitions = getattr(config, "preset_definitions", None) or {}
    clients = getattr(config, "clients", None) or {}
    has_grants = any(
        bool(getattr(client, "preset_grants", None))
        for client in clients.values()
    )
    if not definitions and not has_grants:
        return
    from . import presets as presets_module

    grants = presets_module.grants_from_config(config)
    existing = getattr(snapshot, "presets", None)
    if existing is not None and (
        getattr(existing, "definitions", None) or getattr(existing, "grants", None)
    ):
        return
    presets_module.resolve_preset_policy(snapshot, definitions, grants)


def _parse_config_v2(
    raw: dict,
    config_path: str | None = None,
    token_file: str | None = None,
    include_paths: tuple[str, ...] = (),
) -> GatewayConfig:
    if not isinstance(raw, dict):
        raise ConfigError("configuration root must be a table")
    if CONFIG_VERSION_KEY not in raw:
        raise ConfigError(
            f"config v2 requires '{CONFIG_VERSION_KEY} = 2' in the entry config file"
        )
    version = raw[CONFIG_VERSION_KEY]
    if isinstance(version, bool) or not isinstance(version, int):
        raise ConfigError(
            f"unsupported {CONFIG_VERSION_KEY} {version!r}; only integer 2 is supported"
        )
    if version != CONFIG_VERSION_V2:
        raise ConfigError(
            f"unsupported {CONFIG_VERSION_KEY} {version!r}; only 2 is supported"
        )
    _reject_unknown_keys_hinted(
        raw, _STRICT_ROOT_KEYS_V2 | {CONFIG_VERSION_KEY}, "root"
    )

    server_raw = _require_table(raw, "server")
    _reject_unknown_keys(server_raw, _STRICT_SERVER_KEYS, "server")
    server = ServerConfig(
        listen=server_raw.get("listen", "127.0.0.1"),
        port=_int(server_raw.get("port"), "server.port", 2222),
        request_timeout=_float(
            server_raw.get("request_timeout"), "request_timeout", 30.0
        ),
        exec_timeout=_float(
            server_raw.get("exec_timeout"), "exec_timeout", 900.0
        ),
        max_body_bytes=_int(
            server_raw.get("max_body_bytes"),
            "max_body_bytes",
            256 * 1024 * 1024,
        ),
        allow_enrollment=bool(server_raw.get("allow_enrollment", False)),
        enroll_ttl=_float(
            server_raw.get("enroll_ttl"), "server.enroll_ttl", 600.0
        ),
        enroll_max_pending=_int(
            server_raw.get("enroll_max_pending"),
            "server.enroll_max_pending",
            32,
        ),
    )
    ssh_raw = _require_table(raw, "ssh")
    _reject_unknown_keys(ssh_raw, _STRICT_SSH_KEYS, "ssh")
    ssh = SSHConfig(
        connect_timeout=_float(
            ssh_raw.get("connect_timeout"), "connect_timeout", 10.0
        ),
        server_alive_interval=_int(
            ssh_raw.get("server_alive_interval"), "server_alive_interval", 30
        ),
        server_alive_count_max=_int(
            ssh_raw.get("server_alive_count_max"),
            "server_alive_count_max",
            3,
        ),
        internal_port_min=_int(
            ssh_raw.get("internal_port_min"), "internal_port_min", 31000
        ),
        internal_port_max=_int(
            ssh_raw.get("internal_port_max"), "internal_port_max", 31999
        ),
        config=ssh_raw.get("config"),
    )
    if ssh.internal_port_min > ssh.internal_port_max:
        raise ConfigError("ssh.internal_port_min cannot exceed internal_port_max")
    session_raw = _require_table(raw, "sessions")
    _reject_unknown_keys(session_raw, _STRICT_SESSION_KEYS, "sessions")
    sessions = SessionConfig(
        idle_timeout=_float(
            session_raw.get("idle_timeout"), "sessions.idle_timeout", 3600.0
        ),
        max_per_client=_int(
            session_raw.get("max_per_client"), "sessions.max_per_client", 16
        ),
        output_buffer_bytes=_int(
            session_raw.get("output_buffer_bytes"),
            "sessions.output_buffer_bytes",
            4 * 1024 * 1024,
        ),
    )
    pools = _load_resource_pools(raw.get("resource_pools"))
    targets = _load_targets_v2(raw, ssh, pools=pools)
    real_target_names = (
        frozenset(_v2_configured_names(raw)) | frozenset(targets)
        if "presets" in raw
        else frozenset()
    )
    preset_definitions = _load_preset_definitions_v2(
        raw, real_target_names=real_target_names
    )

    auth_raw = _require_table(raw, "auth")
    _reject_unknown_keys(auth_raw, _STRICT_AUTH_KEYS, "auth")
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
            if explicit_token:
                raise
            token_path = None
    clients = _load_clients_v2(
        raw,
        targets,
        external_hashes,
        pools,
        preset_definitions=preset_definitions,
    )
    if not clients:
        raise ConfigError("no clients configured; at least one is required")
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
        config_version=CONFIG_VERSION_V2,
        preset_definitions=preset_definitions,
    )
    from .slurm_policy import build_policy_snapshot

    snapshot = build_policy_snapshot(config)
    _validate_presets_with_snapshot(config, snapshot)
    object.__setattr__(config, "policy_snapshot", snapshot)
    return config


def parse_config_v2(
    raw: dict,
    config_path: str | None = None,
    token_file: str | None = None,
    include_paths: tuple[str, ...] = (),
) -> GatewayConfig:
    """Parse a config v2 table (entry file only; includes already merged)."""
    return _parse_config_v2(
        raw,
        config_path=config_path,
        token_file=token_file,
        include_paths=include_paths,
    )


def parse_config(
    raw: dict,
    config_path: str | None = None,
    token_file: str | None = None,
    include_paths: tuple[str, ...] = (),
) -> GatewayConfig:
    if not isinstance(raw, dict):
        raise ConfigError("configuration root must be a table")
    if CONFIG_VERSION_KEY in raw:
        return _parse_config_v2(
            raw,
            config_path=config_path,
            token_file=token_file,
            include_paths=include_paths,
        )
    _reject_v2_markers_in_legacy(raw)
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


def _config_file_lock(path: Path):
    """Exclusive cross-process lock for a configuration file writer."""
    import contextlib
    import fcntl

    @contextlib.contextmanager
    def _locked():
        lock_path = path.with_name(path.name + ".lock")
        fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    return _locked()


def pin_queue_environment_host_key(
    config: GatewayConfig,
    target_name: str,
    queue: str,
    environment: str,
    fingerprint: str,
) -> GatewayConfig:
    """Commit first trust for a queue-local environment to its declaring file.

    The pin is written only to the exact ``targets.<T>.queues.<Q>.
    environments.<E>`` table in one file; target recipes are never edited and
    split declarations are rejected.  Existing pins, known_hosts entries and
    non-``accept-new`` policies are refused.
    """
    import copy

    from .slurm_policy import QueueProfile, StubQueue

    if config.config_version != CONFIG_VERSION_V2:
        raise ConfigError(
            "queue-local environment host pins require config-version = 2"
        )
    if not config.config_path:
        raise ConfigError(
            "configuration path is required to save a queue-local host key pin"
        )
    validate_target_name(target_name)
    validate_target_name(queue)
    validate_target_name(environment)
    if (
        not isinstance(fingerprint, str)
        or not fingerprint.strip().startswith("SHA256:")
        or len(fingerprint.strip()) < 12
    ):
        raise ConfigError("host key fingerprint must look like 'SHA256:...'")
    normalized = fingerprint.strip()
    target = config.targets.get(target_name)
    if target is None:
        raise ConfigError(f"unknown target {target_name!r}")
    if not target.needs_host_key:
        raise ConfigError(
            f"target {target_name!r} needs host_key_check = 'accept-new' with "
            "no existing host pin or known_hosts entry"
        )
    policy = target.slurm_policy
    profile = policy.queues.get(queue) if policy is not None else None
    if not isinstance(profile, QueueProfile) or isinstance(profile, StubQueue):
        raise ConfigError(
            f"target {target_name!r} has no runnable queue {queue!r}"
        )
    env_obj = profile.environments.get(environment)
    if env_obj is None:
        raise ConfigError(
            f"queue {queue!r} on target {target_name!r} declares no local "
            f"environment {environment!r}; host pins are never written to a "
            "target recipe"
        )
    if env_obj.host_key_sha256 is not None:
        raise ConfigError(
            f"queue {queue!r} environment {environment!r} already has a host key pin"
        )
    keys = (
        "targets",
        target_name,
        "queues",
        queue,
        "environments",
        environment,
    )
    entry_path = Path(config.config_path)
    with _config_file_lock(entry_path):
        raw, _, sources = _load_toml_files(entry_path)
        if raw != config.raw:
            raise ConfigError(
                "configuration changed during host key enrollment; reload and retry"
            )
        files = {
            source.resolve()
            for leaf, source in sources.items()
            if leaf[: len(keys)] == keys
        }
        if len(files) != 1:
            raise ConfigError(
                f"queue-local environment {environment!r} must be declared in "
                "exactly one file to save its first host key"
            )
        path = files.pop()
        original = path.read_bytes()
        document = tomlkit.parse(original.decode())
        try:
            section = _table_at(document, keys)
        except (KeyError, TypeError) as exc:
            raise ConfigError(
                f"queue-local environment {environment!r} must be declared as "
                "a TOML table to save its first host key"
            ) from exc
        if "host_key_sha256" in section:
            raise ConfigError(
                f"queue {queue!r} environment {environment!r} already has a host key pin"
            )
        changes = {"host_key_sha256": normalized}
        try:
            section.update(changes)
        except (TypeError, ValueError) as exc:
            raise ConfigError(
                f"cannot safely update queue-local environment table in {path}"
            ) from exc
        updated = document.as_string()
        expected = tomllib.loads(original.decode())
        _table_at(expected, keys).update(changes)
        if tomllib.loads(updated) != expected or path.read_bytes() != original:
            raise ConfigError(f"cannot safely update host key in {path}")
        candidate_raw = copy.deepcopy(raw)
        _table_at(candidate_raw, keys).update(changes)
        candidate = parse_config(
            candidate_raw,
            config_path=config.config_path,
            token_file=config.token_file,
            include_paths=config.include_paths,
        )
        _atomic_write(path, updated, mode=path.stat().st_mode & 0o777)
        return candidate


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


_TOML_BARE_KEY_RE = re.compile(r"^[A-Za-z0-9_-]+$")


def _toml_key_path(parts: tuple[str, ...]) -> str:
    return ".".join(
        part if _TOML_BARE_KEY_RE.match(part) else _toml_quote(part)
        for part in parts
    )


def _normalize_client_presets_parameter(
    client_id: str, presets: object
) -> dict[str, int]:
    """Validate an explicit ``client presets`` writer mapping.

    The input maps literal preset alias -> ``{"max-jobs": <positive int>}``.
    Only the closed grant key is accepted; alias existence, the physical
    budget anchor and the effective target ceiling are validated by the
    post-write reload.  Dotted aliases stay literal keys and are quoted by
    :func:`_toml_key_path` when rendered.
    """
    if presets is None:
        return {}
    if not isinstance(presets, Mapping):
        raise ConfigError(
            f"clients.{client_id}.presets must map preset alias -> "
            "{'max-jobs': <positive integer>}"
        )
    result: dict[str, int] = {}
    for raw_alias, raw_table in presets.items():
        if not isinstance(raw_alias, str) or not raw_alias:
            raise ConfigError(
                f"clients.{client_id}.presets alias keys must be non-empty strings"
            )
        try:
            alias = validate_target_name(raw_alias)
        except ConfigError as exc:
            raise ConfigError(
                f"clients.{client_id}.presets.{raw_alias}: invalid preset alias"
            ) from exc
        where = f"clients.{client_id}.presets.{alias}"
        if not isinstance(raw_table, Mapping):
            raise ConfigError(f"[{where}] must be a table with max-jobs")
        unknown = sorted(str(k) for k in set(raw_table) - {"max-jobs"})
        if unknown:
            raise ConfigError(
                f"[{where}] has unsupported grant key(s): {', '.join(unknown)}; "
                "only 'max-jobs' is allowed"
            )
        if "max-jobs" not in raw_table:
            raise ConfigError(f"{where}.max-jobs is required")
        max_jobs = raw_table["max-jobs"]
        if (
            isinstance(max_jobs, bool)
            or not isinstance(max_jobs, int)
            or max_jobs <= 0
        ):
            raise ConfigError(f"{where}.max-jobs must be a positive integer")
        if max_jobs > MAX_POLICY_COUNT:
            raise ConfigError(f"{where}.max-jobs is out of range")
        result[alias] = max_jobs
    return result


def _render_client_preset_blocks(
    client_id: str, presets: object
) -> list[str]:
    """Render strict ``[clients.<id>.presets.<alias>]`` TOML tables."""
    normalized = _normalize_client_presets_parameter(client_id, presets)
    lines: list[str] = []
    for alias in sorted(normalized):
        lines.append("")
        lines.append(
            f"[{_toml_key_path(('clients', client_id, 'presets', alias))}]"
        )
        lines.append(f"max-jobs = {normalized[alias]}")
    return lines


def _normalize_v2_access_parameter(
    access: object,
) -> dict[str, dict[str, object]]:
    if not isinstance(access, Mapping):
        raise ConfigError("append_client access must map target -> access table")
    target_allowed = {"max-jobs", "shared-create", "queues", "environment-limits"}
    queue_allowed = {"environments", "max-jobs", "test", "associations", "shared-use"}
    result: dict[str, dict[str, object]] = {}
    for raw_target, raw_table in access.items():
        if not isinstance(raw_target, str):
            raise ConfigError("access target keys must be strings")
        target_name = validate_target_name(raw_target)
        if not isinstance(raw_table, Mapping):
            raise ConfigError(
                f"access[{target_name!r}] must be a table of target grants"
            )
        tdata: dict[str, object] = {}
        for raw_key, value in raw_table.items():
            if not isinstance(raw_key, str):
                raise ConfigError("access target keys must be strings")
            key = raw_key.replace("_", "-")
            if key not in target_allowed:
                raise ConfigError(
                    f"access[{target_name!r}] has unsupported key {raw_key!r}; "
                    f"valid keys: {', '.join(sorted(target_allowed))}"
                )
            if key in tdata:
                raise ConfigError(
                    f"access[{target_name!r}] defines {key!r} more than once"
                )
            if key == "queues":
                if not isinstance(value, Mapping):
                    raise ConfigError(
                        f"access[{target_name!r}].queues must be a table"
                    )
                queues: dict[str, dict[str, object]] = {}
                for raw_queue, raw_qtable in value.items():
                    if not isinstance(raw_queue, str):
                        raise ConfigError("access queue keys must be strings")
                    alias = validate_target_name(raw_queue)
                    if not isinstance(raw_qtable, Mapping):
                        raise ConfigError(
                            f"access[{target_name!r}].queues[{alias!r}] must be a table"
                        )
                    qdata: dict[str, object] = {}
                    for raw_qkey, qvalue in raw_qtable.items():
                        if not isinstance(raw_qkey, str):
                            raise ConfigError("access queue keys must be strings")
                        qkey = raw_qkey.replace("_", "-")
                        if qkey not in queue_allowed:
                            raise ConfigError(
                                f"access[{target_name!r}].queues[{alias!r}] has "
                                f"unsupported key {raw_qkey!r}; valid keys: "
                                f"{', '.join(sorted(queue_allowed))}"
                            )
                        if qkey in qdata:
                            raise ConfigError(
                                f"access[{target_name!r}].queues[{alias!r}] "
                                f"defines {qkey!r} more than once"
                            )
                        if qkey == "environments":
                            if not isinstance(qvalue, (list, tuple)) or isinstance(
                                qvalue, str
                            ):
                                raise ConfigError(
                                    f"access[{target_name!r}].queues[{alias!r}].environments "
                                    "must be an array of environment names"
                                )
                            qdata[qkey] = list(qvalue)
                        else:
                            qdata[qkey] = qvalue
                    queues[alias] = qdata
                tdata["queues"] = queues
            elif key == "environment-limits":
                if not isinstance(value, Mapping):
                    raise ConfigError(
                        f"access[{target_name!r}].environment-limits must be a table"
                    )
                limits: dict[str, object] = {}
                for raw_env, limit in value.items():
                    if not isinstance(raw_env, str):
                        raise ConfigError("environment-limit keys must be strings")
                    env_name = validate_target_name(raw_env)
                    limits[env_name] = limit
                tdata[key] = limits
            else:
                tdata[key] = value
        result[target_name] = tdata
    return result


def _append_client_v2(
    path: Path,
    client_id: str,
    label: str | None,
    access: object,
    resource_limits: Mapping[str, object] | None,
    *,
    presets: Mapping[str, Mapping[str, object]] | None = None,
) -> None:
    normalized = _normalize_v2_access_parameter(access)
    preset_lines = _render_client_preset_blocks(client_id, presets)
    lines = ["", f"[{_toml_key_path(('clients', client_id))}]"]
    if label:
        lines.append(f"label = {_toml_quote(str(label))}")
    if resource_limits is not None:
        lines.extend(
            _normalize_append_slurm_grants(
                client_id,
                allowed_queues=None,
                queue_limits=None,
                slurm_discovery=None,
                slurm_tests=None,
                shared_create=None,
                resource_limits=resource_limits,
            )
        )
    if not normalized:
        lines.append("")
        lines.append(f"[{_toml_key_path(('clients', client_id, 'access'))}]")
    for target_name in sorted(normalized):
        tdata = normalized[target_name]
        target_path = ("clients", client_id, "access", target_name)
        lines.append("")
        lines.append(f"[{_toml_key_path(target_path)}]")
        if "max-jobs" in tdata:
            lines.append(f"max-jobs = {_toml_inline(tdata['max-jobs'])}")
        if "shared-create" in tdata:
            lines.append(
                f"shared-create = {_toml_inline(tdata['shared-create'])}"
            )
        if "environment-limits" in tdata:
            limits = tdata["environment-limits"]
            assert isinstance(limits, dict)
            rendered = ", ".join(
                f"{_toml_quote(name)} = {_toml_inline(limits[name])}"
                for name in sorted(limits)
            )
            lines.append(f"environment-limits = {{ {rendered} }}")
        queues = tdata.get("queues", {})
        assert isinstance(queues, dict)
        for alias in sorted(queues):
            qdata = queues[alias]
            assert isinstance(qdata, dict)
            lines.append("")
            lines.append(
                f"[{_toml_key_path(target_path + ('queues', alias))}]"
            )
            if "environments" in qdata:
                lines.append(
                    f"environments = {_toml_inline(qdata['environments'])}"
                )
            if "max-jobs" in qdata:
                lines.append(f"max-jobs = {_toml_inline(qdata['max-jobs'])}")
            for flag in ("test", "associations", "shared-use"):
                if flag in qdata:
                    lines.append(f"{flag} = {_toml_inline(qdata[flag])}")
    lines.extend(preset_lines)
    block = "\n".join(lines) + "\n"
    existing = path.read_text()
    if existing and not existing.endswith("\n"):
        existing += "\n"
    _atomic_write(path, existing + block)
    try:
        load_config(path, token_file=None)
    except ConfigError:
        _atomic_write(path, existing)
        raise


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
    access: Mapping[str, object] | None = None,
    config_version: int | None = None,
    presets: Mapping[str, Mapping[str, object]] | None = None,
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

    For config v2, ``presets`` optionally appends strict
    ``[clients.<id>.presets.<alias>]`` grant tables (only ``max-jobs``) after
    the access tables.  Alias existence, the physical budget anchor and the
    target ceiling are validated by the post-write reload; an omitted value
    never synthesizes or drops preset grants.  Config v1 rejects the keyword.

    Enrollment approval appends clients without an ``admin`` key; the appended
    client therefore loads with ``admin = false`` even for ``targets = ["*"]``.
    Only a reviewed local configuration edit can create an administrator.
    """
    validate_target_name(client_id)
    path = Path(config_path)
    merged, _, _ = _load_toml_files(path)
    if client_id in merged.get("clients", {}):
        raise ConfigError(f"client {client_id!r} already exists in {path}")
    detected_version = 1
    if CONFIG_VERSION_KEY in merged:
        raw_version = merged[CONFIG_VERSION_KEY]
        if (
            isinstance(raw_version, bool)
            or not isinstance(raw_version, int)
            or raw_version != CONFIG_VERSION_V2
        ):
            raise ConfigError(
                f"unsupported {CONFIG_VERSION_KEY} {raw_version!r}; only 2 is supported"
            )
        detected_version = CONFIG_VERSION_V2
    if config_version is not None:
        if (
            isinstance(config_version, bool)
            or not isinstance(config_version, int)
            or config_version not in (1, CONFIG_VERSION_V2)
        ):
            raise ConfigError(
                f"unsupported config_version {config_version!r}; only 1 or 2 is supported"
            )
        if config_version != detected_version:
            raise ConfigError(
                f"config_version {config_version} does not match the existing "
                f"configuration schema version {detected_version}"
            )
    if detected_version == CONFIG_VERSION_V2:
        if access is None:
            raise ConfigError(
                "config v2 append_client requires the 'access' grant tree"
            )
        legacy_kwargs = {
            name: value
            for name, value in (
                ("allowed_queues", allowed_queues),
                ("queue_limits", queue_limits),
                ("slurm_discovery", slurm_discovery),
                ("slurm_tests", slurm_tests),
                ("shared_create", shared_create),
            )
            if value is not None
        }
        if legacy_kwargs:
            raise ConfigError(
                "config v2 append_client rejects legacy grant keyword(s) "
                f"{', '.join(sorted(legacy_kwargs))}; use access"
            )
        if job_limits is not None:
            raise ConfigError(
                "config v2 append_client rejects legacy job_limits; use "
                "access.<target>.max-jobs"
            )
        if targets:
            raise ConfigError(
                "config v2 append_client rejects legacy targets; express "
                "grants in access"
            )
        _append_client_v2(
            path,
            client_id,
            label,
            access,
            resource_limits,
            presets=presets,
        )
        return
    if presets is not None:
        raise ConfigError(
            "append_client 'presets' requires 'config-version = 2' in the "
            "entry config file"
        )
    if access is not None:
        raise ConfigError(
            "append_client 'access' requires 'config-version = 2' in the entry "
            "config file"
        )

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
