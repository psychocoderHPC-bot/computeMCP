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

import math
import os
import re
import tempfile
import tomllib
from dataclasses import dataclass, field, replace
from fractions import Fraction
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Mapping

import tomlkit

from . import placement as placement_module

if TYPE_CHECKING:
    from .presets import PresetDefinition, PresetGrant
    from .slurm_policy import (
        ClientSlurmPolicy,
        DraftDefaults,
        PlacementPolicy,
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
#: Absolute node-count ceiling shared with allocation planning, the provisioning
#: helper environment (``COMPUTEMCP_MAX_NODES``) and typed Slurm submission.
MAX_ALLOCATION_NODES = 100000
MAX_POLICY_MEMORY_MIB = 2**63 - 1
MAX_POLICY_MINUTES = 2**31 - 1
MAX_CHARGED_RESOURCE = 2**63 - 1
# Binding recovery's own-user sacct fallback is bounded.  Sites can widen the
# default one-day window (up to 30 days) when accounting retains older rows;
# rows outside the window fail closed as inconclusive/missing evidence.
DEFAULT_ACCOUNTING_LOOKBACK_SECONDS = 24 * 60 * 60
MAX_ACCOUNTING_LOOKBACK_SECONDS = 30 * 24 * 60 * 60

ALL_VISIBLE_DISCOVERY = "@all-visible"
#: Explicit test-policy token authorizing the matching site-default dimension.
SITE_DEFAULT_SENTINEL = "@site-default"
# Upper bound for a PTY session's requested working directory, in UTF-8
# bytes.  Linux PATH_MAX is 4096 including the trailing NUL, and the bounded
# non-integrated session fallback encodes the cwd as base64 within the SSH
# exec command budget for every path up to this size.
SESSION_CWD_MAX_BYTES = 4096
MAX_INSPECTION_TIMEOUT_SECONDS = 120
MAX_INSPECTION_OUTPUT_BYTES = 1048576
MAX_PAGINATION_PAGE_SIZE = 500
# Canonical default inspect operations when an existing slurm.inspect table
# omits `operations`.  An explicit list omitting "nodes" opts out of the
# per-node inspection kind.
DEFAULT_INSPECT_OPERATIONS = (
    "partitions",
    "jobs",
    "accounting",
    "diagnose",
    "nodes",
)
INSPECT_OPERATIONS = frozenset(DEFAULT_INSPECT_OPERATIONS)
DISCOVERY_FIELDS = frozenset(
    {"partition-limits", "node-shapes", "gpu-types", "own-associations"}
)
QUEUE_RESERVED_STAGE_OPTIONS = frozenset({"partition", "qos", "time"})
POLICY_PROHIBITED_OPTION_NAMES = frozenset(
    {
        "wrap",
        "export",
        "export-file",
        "get-user-env",
        "array",
        "dependency",
        "dependencies",
        "dependency-after",
        "kill-on-invalid-dep",
        "reservation",
        "license",
        "licenses",
        "plugin",
        "plugins",
        "spank",
        "hetjob",
        "het-group",
        "requeue",
        "no-requeue",
        "mail-type",
        "mail-user",
        "clusters",
        "chdir",
        "begin",
        "uid",
        "gid",
        "container",
        "bb",
        "test-only",
        "parsable",
        "quiet",
    }
)
# Option family aliases that must not be specified twice in one stage/argv.
_OPTION_ALIAS_GROUPS: tuple[frozenset[str], ...] = (
    frozenset({"nodes", "N"}),
    frozenset({"ntasks", "n"}),
    frozenset({"partition", "p"}),
    frozenset({"account", "A"}),
    frozenset({"qos", "q"}),
    frozenset({"time", "t"}),
    frozenset({"gres", "gpus", "gpus-per-node", "gpus-per-task"}),
    frozenset({"cpus-per-task", "cpus-per-node", "cpus-per-gpu"}),
    frozenset({"mem", "mem-per-cpu", "mem-per-gpu"}),
)

# Required schema version.  ``config-version = 2`` must be declared in the
# entry file; versionless configs and every other version are rejected.  The
# key is accepted only in the entry file, never in includes.
CONFIG_VERSION_KEY = "config-version"
CONFIG_VERSION_V2 = 2

# Reserved client id used by internal operator cleanup paths.  A configured
# client may only use this id with explicit ``admin = true``; otherwise the
# name alone would satisfy operator-principal shortcuts.
RESERVED_OPERATOR_CLIENT_ID = "operator"

# The login account inside the container.  The helper bundle enforces the same
# shape (``computemcp-container.sh``): a lowercase shell identifier that is not
# ``root``.  ``root`` is a valid SSH login on many systems but the bundle refuses
# to create a root login, so accepting it here would only defer the failure.
CONTAINER_USER_RE = re.compile(r"^[a-z_][a-z0-9_-]*$")
CLIENT_KEY_SHA256_RE = re.compile(r"SHA256:[A-Za-z0-9+/]{43}")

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
    if not isinstance(name, str) or not TARGET_NAME_RE.fullmatch(name):
        raise ConfigError(f"invalid target name {name!r}")
    return name


def validate_client_identity(client_id: str, admin: object) -> None:
    """Reject a non-admin client configured with the reserved operator id."""
    if client_id == RESERVED_OPERATOR_CLIENT_ID and admin is not True:
        raise ConfigError(
            f"[clients.{client_id}] uses the reserved operator client id; "
            "only an explicitly configured admin = true client may use it"
        )


def validate_literal_name(name: object, *, what: str = "name") -> str:
    """Validate a literal scheduler identifier (partition/account/QoS/id).

    Physical partition, account and QoS names are literal identifiers, never
    option fragments, combinations, ranges, patterns or sentinels.  The
    sentinel ``@all-visible`` is deliberately rejected here because it is only
    meaningful in the explicit discovery list field.
    """
    if not isinstance(name, str) or not LITERAL_NAME_RE.fullmatch(name):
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
# Exact rational multipliers relative to MiB.  K/KB is 1/1024 MiB, M/MB is
# 1 MiB, etc.
_MEMORY_UNIT_FACTORS = {
    "k": (1, 1024),
    "m": (1, 1),
    "g": (1024, 1),
    "t": (1024 * 1024, 1),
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
    if len(text) > 128:
        raise ConfigError(f"{where} is out of range")
    match = _MEMORY_EXACT_RE.fullmatch(text)
    if match is None:
        raise ConfigError(
            f"{where} must look like '<number><unit>' with unit K/M/G/T and "
            f"optional i/B (got {value!r})"
        )
    number_text, unit, _binary, _bytes = match.groups()
    try:
        number = Fraction(number_text)
    except (ValueError, ZeroDivisionError) as exc:
        raise ConfigError(f"{where} is not a valid memory quantity") from exc
    factor_num, factor_den = _MEMORY_UNIT_FACTORS[unit.lower()]
    scaled = number * factor_num / factor_den
    if scaled.denominator != 1:
        raise ConfigError(
            f"{where} must resolve to whole MiB without rounding (got {value!r})"
        )
    result = scaled.numerator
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


def _parse_node_memory(value: object, *, where: str) -> int:
    """Parse a ``node.memory`` value from TOML (strict memory string only)."""
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"{where} must be a non-empty string (e.g. '378000M')")
    return parse_memory_mib_exact(value, where=where)


_TIME_PATTERNS = (
    ("minutes", re.compile(r"^([0-9]+)$")),
    ("m_s", re.compile(r"^([0-9]+):([0-9]{1,2})$")),
    ("h_m_s", re.compile(r"^([0-9]+):([0-9]{1,2}):([0-9]{1,2})$")),
    ("d_h", re.compile(r"^([0-9]+)-([0-9]{1,2})$")),
    (
        "d_h_m",
        re.compile(r"^([0-9]+)-([0-9]{1,2}):([0-9]{1,2})$"),
    ),
    (
        "d_h_m_s",
        re.compile(r"^([0-9]+)-([0-9]{1,2}):([0-9]{1,2}):([0-9]{1,2})$"),
    ),
)


def parse_duration_minutes_exact(value: object, *, where: str = "time") -> int:
    """Parse a bounded duration into exact whole minutes without rounding.

    Accepted forms include ``minutes``, ``MM:SS``, ``HH:MM:SS``,
    ``D-H``, ``D-H:M`` and ``D-H:M:S``.  Every form must resolve to a
    positive whole number of minutes.
    """
    if not isinstance(value, str):
        raise ConfigError(f"{where} must be a duration string (e.g. '01:00:00')")
    text = value.strip()
    if not text:
        raise ConfigError(f"{where} must be a bounded duration")
    if len(text) > 64:
        raise ConfigError(f"{where} is out of range")
    if text.upper() in {"UNLIMITED", "INFINITE", "INF"}:
        raise ConfigError(f"{where} must be a bounded duration")
    kind = None
    match = None
    for candidate_kind, candidate in _TIME_PATTERNS:
        match = candidate.fullmatch(text)
        if match is not None:
            kind = candidate_kind
            break
    if kind is None or match is None:
        raise ConfigError(
            f"{where} must be a duration such as '00:30:00', 'MM:SS' or minutes"
        )
    try:
        groups = [int(g) for g in match.groups()]
    except ValueError as exc:
        raise ConfigError(f"{where} is out of range") from exc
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
    elif kind == "d_h":
        d, h = groups
        if h >= 24:
            raise ConfigError(f"{where} has an invalid time field")
        minutes = d * 24 * 60 + h * 60
    elif kind == "d_h_m":
        d, h, m = groups
        if h >= 24 or m >= 60:
            raise ConfigError(f"{where} has an invalid time field")
        minutes = d * 24 * 60 + h * 60 + m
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
        or not CONTAINER_USER_RE.fullmatch(candidate)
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
        if not isinstance(self.kind, str) or self.kind not in ("tunnel", "direct"):
            raise ConfigError(f"invalid transport kind {self.kind!r}")
        if not isinstance(self.remote_host, str):
            raise ConfigError(f"invalid remote_host {self.remote_host!r}")
        if (
            isinstance(self.remote_port, bool)
            or not isinstance(self.remote_port, int)
            or not (0 < self.remote_port < 65536)
        ):
            raise ConfigError(f"invalid remote_port {self.remote_port!r}")
        if isinstance(self.ssh_targets, str) or not isinstance(
            self.ssh_targets, (tuple, list)
        ):
            raise ConfigError("transport.ssh_targets must be an array of strings")
        ssh_targets: list[str] = []
        for entry in self.ssh_targets:
            if not isinstance(entry, str):
                raise ConfigError("transport.ssh_targets must be an array of strings")
            ssh_targets.append(entry)
        object.__setattr__(self, "ssh_targets", tuple(ssh_targets))
        if self.proxy_jump is not None and not isinstance(self.proxy_jump, str):
            raise ConfigError(f"invalid proxy_jump {self.proxy_jump!r}")
        if self.kind == "tunnel" and not ssh_targets:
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

#: Manual ``slurm.sbatch`` allocation option allowlist.  This mirrors the
#: shipped provisioning helper's ``ALLOCATION_SBATCH_OPTIONS`` (the helper
#: rejects every other name in ``parse_sbatch_options``).  Managed plans are
#: validated against this set at config load, preview/plan time and render
#: verification so a valid-looking plan cannot pass preview and then fail with
#: the helper's ``forbidden_option``.
ALLOCATION_SBATCH_OPTIONS: frozenset[str] = frozenset(
    {
        "account",
        "partition",
        "qos",
        "time",
        "nodes",
        "ntasks",
        "ntasks-per-node",
        "cpus-per-task",
        "cpus-per-gpu",
        "gres",
        "gpus",
        "gpus-per-node",
        "gpus-per-task",
        "mem",
        "mem-per-cpu",
        "mem-per-gpu",
        "exclusive",
        "constraint",
        "threads-per-core",
        "ntasks-per-core",
        "cpu-bind",
        "mincpus",
        "temporary-disk",
        "tmp",
    }
)
#: Submission-only options owned by the managed binding renderer.  The helper
#: accepts them in ``SUBMIT`` mode, but managed config stages reject them:
#: ``bind_submit_rendering`` supplies the canonical job name and the test-only
#: renderer strips submission-only protocol flags.
SBATCH_SUBMISSION_OPTIONS: frozenset[str] = frozenset(
    {"job-name", "output", "error"}
)
#: Placement filter options accepted only on ``slurm.sbatch`` stages and as
#: queue-policy-gated agent overrides.  The managed ``slurm.srun`` allowlist
#: deliberately excludes them (the helper rejects srun placement).
PLACEMENT_SBATCH_OPTIONS: frozenset[str] = frozenset({"exclude", "nodelist"})
#: Option names a managed ``slurm.sbatch`` stage may configure.
MANAGED_SBATCH_OPTIONS: frozenset[str] = (
    ALLOCATION_SBATCH_OPTIONS | PLACEMENT_SBATCH_OPTIONS
)
#: Helper SUBMIT-mode allowlist mirror (including submission-only options).
SUPPORTED_SBATCH_OPTIONS: frozenset[str] = (
    MANAGED_SBATCH_OPTIONS | SBATCH_SUBMISSION_OPTIONS
)

# Root-mode contract for Slurm/Apptainer jobs.  ``fakeroot`` is the current
# behaviour and the default; ``clean`` derives a writable root from a known
# base image.  Non-Slurm Docker targets keep their own behaviour.
ROOT_MODES = ("fakeroot", "clean")

# Target-level route control policy.  ``client`` keeps the default behaviour:
# any client with target access may start, reopen, refresh or stop the route.
# ``operator`` limits route start/reopen/refresh/stop to an administrator
# (``admin = true``) or the internal gateway operator principal; clients keep
# access to an already-live route for exec, files, PTY sessions and jobs.
ROUTE_CONTROLS = ("client", "operator")

# Validators shared by config v2 queue-local environments and target recipes.
_V2_IMAGE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/@+=-]{0,511}$")
_V2_ARCHITECTURE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_V2_IMAGE_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_TOKEN_HASH_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_V2_BUILD_REVISION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_V2_SAFE_PATH_RE = re.compile(r"^/[A-Za-z0-9._/@+=-]*$")
_V2_GPU_VENDORS = frozenset({"nvidia", "amd", "intel"})

# Bundle identifiers shipped inside the ``compute_mcp.bundles`` package.  The
# gateway deploys the exact revision it was built from; a target names one of
# these instead of pointing provision_command at a hand-placed copy.
# ``computemcp-container`` is the canonical generic provisioner (builds and
# starts the container on the login node, with or without a Slurm scheduler).
KNOWN_BUNDLES = ("computemcp-container",)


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
        if self.memory is not None:
            _parse_node_memory(self.memory, where="node.memory")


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
        if self.max_nodes is not None and self.max_nodes > MAX_ALLOCATION_NODES:
            raise ConfigError(
                f"{prefix}max_nodes must not exceed {MAX_ALLOCATION_NODES}"
            )


def _freeze_stage_value(value: object) -> object:
    """Recursively convert mutable stage option containers to read-only forms."""
    if isinstance(value, Mapping):
        return MappingProxyType(
            {key: _freeze_stage_value(item) for key, item in value.items()}
        )
    if isinstance(value, (list, tuple)):
        return tuple(_freeze_stage_value(item) for item in value)
    if isinstance(value, (set, frozenset)):
        return frozenset(_freeze_stage_value(item) for item in value)
    return value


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

    def __post_init__(self) -> None:
        if not isinstance(self.options, Mapping):
            raise ConfigError("slurm stage options must be a mapping")
        if not isinstance(self.mapping, Mapping):
            raise ConfigError("slurm stage mapping must be a mapping")
        if not all(isinstance(key, str) for key in self.options):
            raise ConfigError("slurm stage option names must be strings")
        if not all(isinstance(key, str) for key in self.mapping):
            raise ConfigError("slurm stage mapping keys must be strings")
        if self.account is not None:
            if not isinstance(self.account, str):
                raise ConfigError("slurm stage account must be a string")
            if any(
                ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F
                for ch in self.account
            ):
                raise ConfigError(
                    "slurm stage account must not contain whitespace, "
                    "newlines, carriage returns or NUL"
                )
        options = MappingProxyType(
            {
                key: _freeze_stage_value(value)
                for key, value in self.options.items()
            }
        )
        mapping = MappingProxyType(
            {
                key: _freeze_stage_value(value)
                for key, value in self.mapping.items()
            }
        )
        object.__setattr__(self, "options", options)
        object.__setattr__(self, "mapping", mapping)


@dataclass(frozen=True)
class SlurmConfig:
    """Slurm options for the two stages: ``sbatch`` (submission) and ``srun``
    (job step).  The stages are independent: nothing is copied between them.
    Each stage independently carries its manual options and its mapping.

    The policy fields below are populated by the config v2 canonical loader.
    """

    sbatch: SlurmStageConfig
    srun: SlurmStageConfig
    resource_pool: str | None = None
    default_queue: str | None = None
    shared_queue: str | None = None
    inspect: "InspectionPolicy | None" = None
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
    whose login nodes are x86-64) and requires Slurm.

    ``cpus`` and ``memory_mib`` limit a Docker or Podman container; ``0`` means
    no limit and ``None`` leaves the helper's default.  ``memory_swap_mib``
    limits the total of memory and swap.  ``shm_size_mib`` is the size of
    ``/dev/shm`` in a new Docker or Podman container, and ``oom_score_adj`` the
    OOM score adjustment of a new Podman container.  ``None`` leaves the
    runtime's default.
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
    shm_size_mib: int | None = None
    memory_swap_mib: int | None = None
    oom_score_adj: int | None = None

    def __post_init__(self) -> None:
        if self.runtime not in ("apptainer", "docker", "podman"):
            raise ConfigError(
                f"container.runtime must be 'apptainer', 'docker' or 'podman', "
                f"got {self.runtime!r}"
            )
        for label, value in (
            ("storage_root", self.storage_root),
            ("image", self.image),
            ("host_home", self.host_home),
        ):
            if value is not None and (not isinstance(value, str) or not value.strip()):
                raise ConfigError(f"container.{label} must be a non-empty string")
        if type(self.sandbox) is not bool:
            raise ConfigError("container.sandbox must be true or false")
        if isinstance(self.gpus, str) or not isinstance(self.gpus, (tuple, list)):
            raise ConfigError("container.gpus must be a list of vendor names")
        vendors: list[str] = []
        unknown: list[str] = []
        for vendor in self.gpus:
            if not isinstance(vendor, str):
                raise ConfigError("container.gpus must be a list of vendor names")
            if vendor not in ("nvidia", "amd", "intel"):
                unknown.append(vendor)
            if vendor not in vendors:
                vendors.append(vendor)
        if unknown:
            raise ConfigError(
                f"container.gpus contains unknown vendor(s): "
                f"{', '.join(sorted(set(unknown)))}"
            )
        if self.runtime == "podman" and set(vendors) - {"nvidia"}:
            # AMD and Intel devices need the host's device groups, which a
            # rootless container cannot pass on to its login account.
            raise ConfigError(
                "container.gpus supports only 'nvidia' with runtime = 'podman'"
            )
        object.__setattr__(self, "gpus", tuple(vendors))
        if not isinstance(self.build_location, str):
            raise ConfigError(
                "container.build-location must be 'login' or 'compute', "
                f"got {self.build_location!r}"
            )
        normalized = self.build_location.strip().lower()
        if normalized not in ("login", "compute"):
            raise ConfigError(
                "container.build-location must be 'login' or 'compute', "
                f"got {self.build_location!r}"
            )
        object.__setattr__(self, "build_location", normalized)
        if self.cpus is not None:
            if self.runtime == "apptainer":
                raise ConfigError(
                    "container.cpus requires runtime = 'docker' or 'podman'"
                )
            if type(self.cpus) is not int or self.cpus < 0:
                raise ConfigError(
                    "container.cpus must be a number of cores, or 0 for no limit"
                )
            if self.cpus > MAX_POLICY_COUNT:
                raise ConfigError("container.cpus is out of range")
        if self.memory_mib is not None:
            if self.runtime == "apptainer":
                raise ConfigError(
                    "container.memory requires runtime = 'docker' or 'podman'"
                )
            if type(self.memory_mib) is not int or self.memory_mib < 0:
                raise ConfigError(
                    "container.memory must be a whole number of MiB (or 0 for no limit)"
                )
            if self.memory_mib > MAX_POLICY_MEMORY_MIB:
                raise ConfigError("container.memory is out of range")
        for key, size in (
            ("shm-size", self.shm_size_mib),
            ("memory-swap", self.memory_swap_mib),
        ):
            if size is None:
                continue
            if self.runtime == "apptainer":
                raise ConfigError(
                    f"container.{key} requires runtime = 'docker' or 'podman'"
                )
            if type(size) is not int or not 0 < size <= MAX_POLICY_MEMORY_MIB:
                raise ConfigError(
                    f"container.{key} must be a positive whole number of MiB"
                )
        if self.memory_swap_mib is not None and (
            not self.memory_mib or self.memory_swap_mib < self.memory_mib
        ):
            raise ConfigError(
                "container.memory-swap is the total of memory and swap; it "
                "requires a container.memory limit and must not be below it"
            )
        if self.oom_score_adj is not None:
            if self.runtime != "podman":
                raise ConfigError(
                    "container.oom-score-adj requires runtime = 'podman'"
                )
            _require_int(
                self.oom_score_adj, "container.oom-score-adj", minimum=0, maximum=1000
            )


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
        if isinstance(self.provision_env, str) or not isinstance(
            self.provision_env, (tuple, list)
        ):
            raise ConfigError(
                "bundle.provision_env must be an array of strings"
            )
        provision_env: list[str] = []
        for line in self.provision_env:
            if not isinstance(line, str) or not line.strip():
                raise ConfigError(
                    "bundle.provision-env entries must be non-empty strings"
                )
            if "\x00" in line or "\r" in line or "\n" in line:
                raise ConfigError(
                    "bundle.provision-env entries must not contain a NUL byte, "
                    "carriage return, or newline"
                )
            provision_env.append(line)
        object.__setattr__(self, "provision_env", tuple(provision_env))
        if self.deploy_dir is not None:
            if not isinstance(self.deploy_dir, str) or not self.deploy_dir.strip():
                raise ConfigError("bundle.deploy_dir must be a non-empty string")
            if any(
                ord(ch) < 0x20 or ord(ch) == 0x7F for ch in self.deploy_dir
            ):
                raise ConfigError(
                    "bundle.deploy_dir contains a control character"
                )
            # ``$HOME``/``~`` are expanded by the remote helper exactly as
            # ``resolve_remote_dir`` accepts them; anything else must be
            # absolute so a typo cannot resolve relative to the CWD.  Apply
            # the same canonical path rules as storage-root/home_base so
            # traversal, repeated slashes, dot components and non-canonical
            # trailing slashes are rejected at the config boundary and cannot
            # hide an overlap with the state directory.
            deploy_dir = _validate_canonical_host_home(
                self.deploy_dir, "bundle.deploy_dir"
            )
            if deploy_dir == "/":
                raise ConfigError(
                    "bundle.deploy_dir must not be the filesystem root"
                )
            object.__setattr__(self, "deploy_dir", deploy_dir)
        if type(self.auto_deploy) is not bool:
            raise ConfigError("bundle.auto_deploy must be true or false")


def _validate_safe_absolute_path_text(value: object, *, what: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 1024:
        raise ConfigError(f"{what} must be an absolute safe path")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise ConfigError(f"{what} contains a control character")
    if value == "/":
        return value
    if not value.startswith("/") or not _V2_SAFE_PATH_RE.fullmatch(value):
        raise ConfigError(f"{what} must be an absolute safe path")
    if value.endswith("/") or "//" in value:
        raise ConfigError(f"{what} is not a canonical path")
    parts = value.split("/")[1:]
    if any(part in ("", ".", "..") for part in parts):
        raise ConfigError(f"{what} is not a canonical path")
    return value


def _validate_v2_image(value: object, *, what: str) -> str:
    if not isinstance(value, str) or not _V2_IMAGE_RE.fullmatch(value):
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
        or not CONTAINER_USER_RE.fullmatch(value)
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
            if not isinstance(self.architecture, str) or not _V2_ARCHITECTURE_RE.fullmatch(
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
            if not isinstance(self.image_digest, str) or not _V2_IMAGE_DIGEST_RE.fullmatch(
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


def _task_option_positive_int(options: Mapping[str, Any], key: str) -> int:
    raw = options[key]
    if isinstance(raw, (list, tuple)):
        raw = raw[0] if raw else None
    if isinstance(raw, bool) or not isinstance(raw, int) or raw <= 0:
        raise ConfigError(f"slurm {key} must be a positive integer when set")
    return raw


def effective_tasks_per_node(
    options: Mapping[str, Any], nodes: int
) -> int:
    """Effective per-node task count from manual options and a node count.

    ``ntasks-per-node`` is already a per-node count.  ``ntasks`` is Slurm's
    total task count across all allocated nodes and is therefore divided by
    ``nodes``; a non-divisible total cannot describe a uniform per-node task
    layout and is rejected.  Returns 0 when neither option is set.
    """
    if isinstance(nodes, bool) or not isinstance(nodes, int) or nodes <= 0:
        raise ConfigError("node count must be a positive integer")
    if "ntasks-per-node" in options:
        return _task_option_positive_int(options, "ntasks-per-node")
    if "ntasks" in options:
        total = _task_option_positive_int(options, "ntasks")
        if total % nodes != 0:
            raise ConfigError(
                f"slurm ntasks = {total} is not divisible by the node count "
                f"{nodes}; cannot derive an integer per-node task count for "
                "--cpus-per-task"
            )
        return total // nodes
    return 0


def _manual_layout_nodes(options: Mapping[str, Any]) -> int | None:
    """Concrete positive manual ``nodes``/``n`` value, if present."""
    for key in ("nodes", "n"):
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
            if text.isdigit():
                if not text.isascii():
                    raise ConfigError(
                        f"slurm {key} must be a positive ASCII integer "
                        f"(got {raw!r})"
                    )
                if len(text) > 128:
                    raise ConfigError(f"slurm {key} is out of range")
                value = int(text)
                if value > 0:
                    return value
        return None
    return None


def _validate_cpus_mapping_task_layout(
    mapping: Mapping[str, Any],
    options: Mapping[str, Any],
    *,
    base: str,
    stage: str,
    where: str,
    nodes: int | None = None,
    max_nodes: int | None = None,
) -> None:
    """Validate the one-task-per-node precondition of a cpus mapping.

    At config load the actual requested node count may be unknown: a total
    ``ntasks`` is then checked against the permitted node-count range
    ``1..max_nodes`` when a bound is known, and exact plan-time validation is
    deferred to :func:`compute_plan`/``validate_conflicts``.  ``ntasks`` must
    be exactly the node count to yield one task per node.
    """
    if "cpus-per-node" not in mapping:
        return

    def reject(found: str) -> None:
        raise ConfigError(
            f"{where}: mapping cpus-per-node -> cpus-per-task is only "
            "valid with exactly one task per node; set ntasks-per-node = 1 "
            f"(or ntasks = <node count>) in [{base}.{stage}] "
            f"(found {found})"
        )

    if "ntasks-per-node" in options:
        effective = _task_option_positive_int(options, "ntasks-per-node")
        if effective != 1:
            reject(f"an effective task count of {effective}")
        return
    if "ntasks" in options:
        total = _task_option_positive_int(options, "ntasks")
        exact_nodes = nodes if nodes is not None else _manual_layout_nodes(options)
        if exact_nodes is not None:
            if (
                isinstance(exact_nodes, bool)
                or not isinstance(exact_nodes, int)
                or exact_nodes <= 0
            ):
                raise ConfigError(f"{where}: node count must be a positive integer")
            if total % exact_nodes != 0:
                raise ConfigError(
                    f"{where}: slurm ntasks = {total} is not divisible by the "
                    f"node count {exact_nodes}; mapping cpus-per-node -> "
                    "cpus-per-task requires exactly one task per node"
                )
            effective = total // exact_nodes
            if effective != 1:
                reject(f"an effective task count of {effective}")
            return
        if max_nodes is not None:
            if 1 <= total <= max_nodes:
                return
            reject(
                f"ntasks = {total}, which cannot equal a node count in "
                f"1..{max_nodes}"
            )
        # No node-count bound is known at this point; defer exact validation.
        return
    reject("an effective task count of 0")


def _validate_slurm_mapping(
    mapping: dict,
    stage: str,
    options: dict,
    target: str,
    *,
    where_prefix: str | None = None,
    max_nodes: int | None = None,
) -> None:
    """Validate a stage mapping against the bounded vocabulary.

    ``cpus-per-node -> cpus-per-task`` additionally requires the stage's manual
    options to declare exactly one task per node (``ntasks-per-node = 1`` or a
    total ``ntasks`` equal to the node count); a mismatched or indivisible task
    layout is an error, not a silent translation.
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
    _validate_cpus_mapping_task_layout(
        mapping, options, base=base, stage=stage, where=where, max_nodes=max_nodes
    )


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


def validate_slurm_option_value(
    value: object, *, key: str, where: str, allow_array: bool = True
) -> None:
    """Validate one manual Slurm option value.

    Accepted shapes match the allocator's renderer: a boolean flag, a plain
    string or integer (not bool), or an array of strings/integers.  TOML
    floats, tables, dates and other types are rejected at load and render time.
    Managed helper stages reject arrays because the helper refuses repeated
    scheduler options.
    """
    if isinstance(value, bool):
        return
    if isinstance(value, (list, tuple)):
        if not allow_array:
            raise ConfigError(
                f"{where}: option {key!r} must be a scalar; list values are "
                "not repeatable in managed stages"
            )
        for item in value:
            if isinstance(item, bool) or not isinstance(item, (str, int)):
                raise ConfigError(
                    f"{where}: option {key!r} must contain only strings or integers"
                )
        return
    if not isinstance(value, (str, int)):
        raise ConfigError(
            f"{where}: option {key!r} must be a string, an integer or an array, "
            f"not {type(value).__name__}"
        )


def validate_slurm_option_values(
    options: Mapping[str, Any], *, where: str, allow_array: bool = True
) -> None:
    for key, value in options.items():
        validate_slurm_option_value(
            value, key=str(key), where=where, allow_array=allow_array
        )


def _load_slurm_stage(
    name: str,
    stage: str,
    options: dict | None,
    *,
    where_prefix: str | None = None,
    queue_local: bool = False,
    managed: bool = False,
    max_nodes: int | None = None,
) -> SlurmStageConfig | None:
    """Load and validate one stage's manual options plus its mapping.

    ``options`` is the parsed ``slurm.<stage>`` dict.  When it is ``None`` the
    stage is absent and ``None`` is returned so T2/T3 emit nothing for it.
    ``options`` keys are preserved verbatim (e.g. ``ntasks-per-node``); each
    value is a scalar, bool, or array of them.  The reserved ``account`` key is
    pulled out of ``options`` into the first-class ``account`` field and never
    appears in ``options``.

    ``mapping`` is the nested ``mapping`` table inside the stage and is never
    treated as a manual option.  The result is validated against
    ``MAPPING_VOCABULARY``.
    """
    base = where_prefix or f"targets.{name}.slurm"
    if options is None:
        return None
    if not isinstance(options, dict):
        raise ConfigError(f"[{base}.{stage}] must be a table")
    manual = dict(options)
    if queue_local:
        for reserved in ("account", *sorted(QUEUE_RESERVED_STAGE_OPTIONS)):
            if reserved in manual:
                raise ConfigError(
                    f"[{base}.{stage}]: queue-local stages must not set reserved "
                    f"option {reserved!r}; use the queue profile fields instead"
                )
    nested_raw = manual.pop("mapping", None)
    if nested_raw is not None and not isinstance(nested_raw, dict):
        raise ConfigError(f"[{base}.{stage}.mapping] must be a table")
    mapping = {str(k): v for k, v in (nested_raw or {}).items()}
    account = _parse_account(
        manual.pop("account", None), name, stage, where_prefix=base
    )
    if managed:
        # Managed submission/test-only argv is validated by the provisioning
        # helper against the same allocation allowlist.  Reject any name the
        # helper would refuse here, at config load, rather than letting preview
        # succeed and dispatch fail.  Protocol/prohibited names are left to
        # ``_validate_policy_stage_controls`` for its dedicated error.
        for key in manual:
            key_text = str(key)
            if key_text.lower() in POLICY_PROHIBITED_OPTION_NAMES:
                continue
            if stage == "sbatch" and key_text in SBATCH_SUBMISSION_OPTIONS:
                raise ConfigError(
                    f"[{base}.{stage}]: option {key_text!r} is not permitted: "
                    "submission-only sbatch options are owned by the managed "
                    "renderer"
                )
            managed_allowed = (
                MANAGED_SBATCH_OPTIONS
                if stage == "sbatch"
                else ALLOCATION_SBATCH_OPTIONS
            )
            if key_text not in managed_allowed:
                raise ConfigError(
                    f"[{base}.{stage}]: option {key_text!r} is not permitted: "
                    f"unsupported {stage} option (not supported by the "
                    "provisioning helper); supported options: "
                    f"{', '.join(sorted(managed_allowed))}"
                )
    _validate_slurm_mapping(
        mapping,
        stage,
        manual,
        name,
        where_prefix=base,
        max_nodes=max_nodes,
    )
    validate_slurm_option_values(
        manual, where=f"[{base}.{stage}]", allow_array=not managed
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


def _validate_policy_stage_controls(
    options: Mapping[str, Any], where: str, *, allow_reserved: bool
) -> None:
    """Validate policy stage option names/values before any RPC.

    Prohibited scheduler directives and duplicate option aliases fail closed at
    config load.  Queue-owned partition/qos/time controls are rejected on both
    target and queue-local stage tables.
    """
    names = [str(k) for k in options]
    for name in names:
        if not name or name != name.strip():
            raise ConfigError(f"{where}: invalid option name {name!r}")
        if any(ch.isspace() or ord(ch) < 0x20 or ord(ch) == 0x7F for ch in name):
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
                f"{where}: stages must not set the reserved option "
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
    for placement_key in ("exclude", "nodelist"):
        if placement_key in options:
            value = options[placement_key]
            if not isinstance(value, str):
                raise ConfigError(
                    f"{where}: option {placement_key!r} must be a string"
                )
            try:
                placement_module.validate_rendered_hostlist(
                    value, field=f"{where}.{placement_key}"
                )
            except placement_module.PlacementError as exc:
                raise ConfigError(f"{where}: {exc}") from exc
    if "constraint" in options:
        value = options["constraint"]
        if not isinstance(value, str):
            raise ConfigError(
                f"{where}: option 'constraint' must be a string"
            )
        try:
            placement_module.validate_rendered_constraint(
                value, field=f"{where}.constraint"
            )
        except placement_module.PlacementError as exc:
            raise ConfigError(f"{where}: {exc}") from exc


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




def _validate_test_policy_name(
    entry: object, where: str, *, what: str, allow_site_default: bool
) -> str:
    if (
        allow_site_default
        and isinstance(entry, str)
        and entry == SITE_DEFAULT_SENTINEL
    ):
        return entry
    try:
        return validate_literal_name(entry, what=what)
    except ConfigError:
        if isinstance(entry, str) and entry == SITE_DEFAULT_SENTINEL:
            raise ConfigError(
                f"{where}: the site-default sentinel {SITE_DEFAULT_SENTINEL!r} "
                "is not valid for this test policy"
            ) from None
        raise


def _parse_literal_list(
    value: object,
    where: str,
    *,
    what: str,
    allow_site_default: bool = False,
) -> tuple[str, ...]:
    if not isinstance(value, (list, tuple)) or isinstance(value, str):
        raise ConfigError(f"{where} must be an array of {what}s")
    if not value:
        raise ConfigError(f"{where} must not be empty")
    seen: list[str] = []
    for entry in value:
        name = _validate_test_policy_name(
            entry,
            where,
            what=what,
            allow_site_default=allow_site_default,
        )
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
    table: object,
    partition: str,
    sub_where: str,
    *,
    default_max_attempts: int = 5,
    default_min_interval: int = 15,
    allow_site_default: bool = True,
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
            account = _validate_test_policy_name(
                item["account"],
                f"{sub_where}.pairs[{index}].account",
                what="account name",
                allow_site_default=allow_site_default,
            )
            qos_name = _validate_test_policy_name(
                item["qos"],
                f"{sub_where}.pairs[{index}].qos",
                what="qos name",
                allow_site_default=allow_site_default,
            )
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
            table["accounts"],
            f"{sub_where}.accounts",
            what="account name",
            allow_site_default=allow_site_default,
        )
        qos_values = _parse_literal_list(
            table["qos"],
            f"{sub_where}.qos",
            what="qos name",
            allow_site_default=allow_site_default,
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
        table.get("max-attempts-per-draft", default_max_attempts),
        f"{sub_where}.max-attempts-per-draft",
    )
    interval = _validate_positive_int(
        table.get("min-interval-seconds", default_min_interval),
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
        if type(flag) is not bool:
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


def _load_container_config(name: str, value: dict | None) -> ContainerConfig | None:
    if value is None:
        return None
    key = f"[targets.{name}.container]"
    where = f"targets.{name}.container"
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
            "shm-size",
            "memory-swap",
            "oom-score-adj",
        }
    )
    if unknown:
        raise ConfigError(f"{key} has unknown key(s): {', '.join(unknown)}")
    runtime = value.get("runtime")
    if runtime is None:
        raise ConfigError(f"{key} requires 'runtime'")
    if not isinstance(runtime, str):
        raise ConfigError(f"{where}.runtime must be a string")
    storage_root = _optional_field_string(
        value, "storage-root", where, non_empty=True
    )
    image = _optional_field_string(value, "image", where, non_empty=True)
    host_home = _optional_field_string(
        value, "host-home", where, non_empty=True
    )
    gpus = _field_string_list(value, "gpus", where)
    sandbox = _field_bool(value, "sandbox", where, default=False)
    build_location = value.get("build-location", "login")
    if not isinstance(build_location, str):
        raise ConfigError(
            f"{where}.build-location must be 'login' or 'compute'"
        )
    cpus = _container_cpus(where, runtime, value.get("cpus"))
    memory_mib = _container_memory(where, runtime, value.get("memory"))
    shm_size_mib = _container_size(where, "shm-size", runtime, value.get("shm-size"))
    memory_swap_mib = _container_size(
        where, "memory-swap", runtime, value.get("memory-swap")
    )
    return ContainerConfig(
        runtime=runtime,
        storage_root=storage_root,
        image=image,
        gpus=gpus,
        host_home=host_home,
        sandbox=sandbox,
        build_location=build_location,
        cpus=cpus,
        memory_mib=memory_mib,
        shm_size_mib=shm_size_mib,
        memory_swap_mib=memory_swap_mib,
        oom_score_adj=value.get("oom-score-adj"),
    )


def _container_cpus(where: str, runtime: str, value: object) -> int | None:
    if value is None:
        return None
    if runtime == "apptainer":
        raise ConfigError(f"{where}.cpus requires runtime = 'docker' or 'podman'")
    if type(value) is not int or value < 0:
        raise ConfigError(
            f"{where}.cpus must be a number of cores, or 0 for no limit"
        )
    if value > MAX_POLICY_COUNT:
        raise ConfigError(f"{where}.cpus is out of range")
    return value


def _container_memory(where: str, runtime: str, value: object) -> int | None:
    if value is None:
        return None
    if runtime == "apptainer":
        raise ConfigError(f"{where}.memory requires runtime = 'docker' or 'podman'")
    if type(value) is bool:
        raise ConfigError(f"{where}.memory must be a memory quantity")
    if value == "0" or (type(value) is int and value == 0):
        return 0
    return parse_memory_mib_exact(value, where=f"{where}.memory")


def _container_size(where: str, key: str, runtime: str, value: object) -> int | None:
    if value is None:
        return None
    if runtime == "apptainer":
        raise ConfigError(f"{where}.{key} requires runtime = 'docker' or 'podman'")
    return parse_memory_mib_exact(value, where=f"{where}.{key}")


def _load_bundle_config(name: str, value: dict | None) -> BundleConfig | None:
    if value is None:
        return None
    key = f"[targets.{name}.bundle]"
    where = f"targets.{name}.bundle"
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
    if not isinstance(source, str):
        raise ConfigError(f"{key}.source (bundle.source) must be a string")
    deploy_dir = _optional_field_string(
        value, "deploy-dir", where, non_empty=True
    )
    auto_deploy = value.get("auto-deploy", True)
    if type(auto_deploy) is not bool:
        raise ConfigError(
            f"{key}.auto-deploy (bundle.auto_deploy) must be true or false"
        )
    provision_env = _field_string_list(value, "provision-env", where)
    return BundleConfig(
        source=source,
        deploy_dir=deploy_dir,
        auto_deploy=auto_deploy,
        provision_env=provision_env,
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
    # Omitted uses the default SSH authentication; a socket or SSH_AUTH_SOCK opts in.
    agent_path: str | None = None
    # Fingerprint of the only agent identity this target may use.
    client_key_sha256: str | None = None
    known_hosts: str | None = None
    host_key_sha256: str | None = None
    # Optional SHA256 pin for the LOGIN/ROUTE host key, distinct from
    # ``host_key_sha256`` which pins the CONTAINER host.  Used by the route-first
    # connection (gateway -> login node) before any container exists.
    route_host_key_sha256: str | None = None
    host_key_algorithms: tuple[str, ...] = ()
    # Host-key verification policy.  "off" (default) disables verification
    # without a pin; "on" requires host_key_sha256 or known_hosts;
    # "accept-new" saves a pin only when both are absent.
    host_key_check: str = "off"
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
    # False suspends the target: the gateway neither dials it nor runs anything
    # on it, while grants, queues and running Slurm jobs stay as they are.
    enabled: bool = True
    # Who may start, reopen, refresh or stop this target's route: "client"
    # (default; any client with target access) or "operator" (administrator or
    # internal gateway operator only).  Non-admin clients keep target access on
    # an already-live route for exec, files, PTY sessions and job operations.
    route_control: str = "client"
    connect_backoff_initial: float = 1.0
    connect_backoff_max: float = 60.0
    # Optional Slurm resource description and allocation policy (see the
    # design doc).  ``node`` is the allocatable capacity per node;
    # ``allocation`` are the defaults and the single/multi-node policies;
    # ``slurm`` holds the manual sbatch/srun options and their optional
    # calculated-value mappings; ``container`` describes the development
    # container runtime (apptainer/docker/podman).  Each is optional: a target without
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
    # Parsed config v2 Slurm policy for a canonical queue target.
    slurm_policy: "TargetSlurmPolicy | None" = None
    # Reusable v2 environment recipes declared under
    # ``targets.<name>.environments``.  Empty for non-Slurm targets whose
    # environments are expanded as child targets.
    environment_recipes: Mapping[str, "EnvironmentRecipe"] = field(
        default_factory=lambda: MappingProxyType({})
    )

    @property
    def environment_of(self) -> str | None:
        """The target that declares this environment, None for a plain target."""
        return self.login if self.login != self.name else None

    @property
    def agent_only(self) -> bool:
        """Whether ``agent_path`` supplies every client identity of this target.

        No key file, SSH alias identity or ambient agent takes part.
        """
        return (
            (self.bundle is not None or self.client_key_sha256 is not None)
            and self.agent_path not in (None, "none")
            and not (self.client_key or self.client_public_key)
        )

    @property
    def cluster_id(self) -> str | None:
        """Canonical cluster identity from the validated policy record."""
        policy = self.slurm_policy
        return policy.cluster_id if policy is not None else None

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
        if self.client_key_sha256 is not None:
            if not CLIENT_KEY_SHA256_RE.fullmatch(self.client_key_sha256):
                raise ConfigError(
                    f"target {self.name!r} client_key_sha256 must be an OpenSSH "
                    "'SHA256:' fingerprint with 43 base64 characters"
                )
            if not self.agent_only:
                raise ConfigError(
                    f"target {self.name!r} client_key_sha256 requires an enabled "
                    "agent_path without client_key or client_public_key"
                )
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
            if not (self.client_key or self.client_public_key or self.agent_only):
                raise ConfigError(
                    f"target {self.name!r} bundle requires 'client_key', "
                    "'client_public_key' or an enabled 'agent_path'"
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
                or not CONTAINER_USER_RE.fullmatch(self.container_user)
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
        if self.route_control not in ROUTE_CONTROLS:
            raise ConfigError(
                f"target {self.name!r} route_control must be one of "
                f"{', '.join(ROUTE_CONTROLS)}"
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
    # Frozen per-client Slurm grants/limits.  The default is the empty policy:
    # missing or empty grants deny all named queues, discovery and tests.
    slurm_policy: "ClientSlurmPolicy" = field(
        default_factory=_default_client_slurm_policy
    )
    # Explicit gateway administrator identity (default false).  It authorizes
    # the administrator-only gateway routes (reload, enrollment approval, draft
    # export/installer, cross-client session/job views), grants target-level
    # access to all configured targets, and synthesizes full target/queue/
    # environment/private-job grants at load (clearing client resource-limit
    # ceilings; site/pool caps still apply).  It never implies ``allow_all``.
    # Wildcard target ACLs never grant administration, and enrollment/approval
    # never writes this flag.
    admin: bool = False
    # Config v2 schema marker; only version 2 is supported.
    config_version: int = CONFIG_VERSION_V2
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
        if type(self.config_version) is not int or self.config_version != CONFIG_VERSION_V2:
            raise ConfigError(
                f"[clients.{self.client_id}] config_version must be 2"
            )
        if not isinstance(self.preset_grants, Mapping):
            raise ConfigError(
                f"[clients.{self.client_id}] preset_grants must be a mapping"
            )

    def may_access(self, target: str) -> bool:
        return self.allow_all or self.admin or target in self.targets

    def job_limit(self, target: str) -> int:
        """Effective private-job limit from the v2 access tree."""
        from .slurm_policy import effective_target_max_jobs

        return effective_target_max_jobs(self.slurm_policy, target)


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
    # in first-seen preorder (includes only, entry excluded).  Empty when the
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
    # Schema version; only config v2 is supported.
    config_version: int = CONFIG_VERSION_V2
    # Strict v2 preset definitions keyed by alias.  Empty for configurations
    # without presets; resolved/validated into the policy snapshot by
    # ``build_policy_snapshot``.
    preset_definitions: Mapping[str, "PresetDefinition"] = field(
        default_factory=lambda: MappingProxyType({}), repr=False
    )

    def __post_init__(self) -> None:
        if type(self.config_version) is not int or self.config_version != CONFIG_VERSION_V2:
            raise ConfigError("GatewayConfig config_version must be 2")


def _require_table(raw: dict, name: str) -> dict:
    value = raw.get(name, {})
    if not isinstance(value, dict):
        raise ConfigError(f"[{name}] must be a table")
    return value


_MISSING = object()


def _require_string(
    value: object, where: str, *, non_empty: bool = False
) -> str:
    if not isinstance(value, str):
        suffix = "a non-empty string" if non_empty else "a string"
        raise ConfigError(f"{where} must be {suffix}")
    if non_empty and not value.strip():
        raise ConfigError(f"{where} must be a non-empty string")
    return value


def _field_string(
    table: Mapping[str, Any],
    key: str,
    where: str,
    *,
    default: object = _MISSING,
    non_empty: bool = False,
) -> str:
    if key not in table:
        if default is _MISSING:
            raise ConfigError(f"{where} requires {key!r}")
        return default  # type: ignore[return-value]
    return _require_string(table[key], f"{where}.{key}", non_empty=non_empty)


def _optional_field_string(
    table: Mapping[str, Any],
    key: str,
    where: str,
    *,
    non_empty: bool = False,
) -> str | None:
    if key not in table or table[key] is None:
        return None
    return _require_string(table[key], f"{where}.{key}", non_empty=non_empty)


def _require_bool(value: object, where: str) -> bool:
    if type(value) is not bool:
        raise ConfigError(f"{where} must be true or false")
    return value


def _field_bool(
    table: Mapping[str, Any],
    key: str,
    where: str,
    *,
    default: bool = False,
) -> bool:
    if key not in table:
        return default
    return _require_bool(table[key], f"{where}.{key}")


def strict_int(value: object) -> int | None:
    """Return *value* when it is an exact integer (never bool), else None."""
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _require_int(
    value: object,
    where: str,
    *,
    minimum: int | None = None,
    maximum: int | None = None,
) -> int:
    parsed = strict_int(value)
    if parsed is None:
        raise ConfigError(f"{where} must be an integer")
    if minimum is not None and maximum is not None:
        if not minimum <= parsed <= maximum:
            raise ConfigError(
                f"{where} must be an integer in {minimum}..{maximum}"
            )
    elif minimum is not None and parsed < minimum:
        raise ConfigError(f"{where} must be >= {minimum}")
    elif maximum is not None and parsed > maximum:
        raise ConfigError(f"{where} must be <= {maximum}")
    return parsed


def _field_int(
    table: Mapping[str, Any],
    key: str,
    where: str,
    *,
    default: int,
    minimum: int | None = None,
    maximum: int | None = None,
) -> int:
    if key not in table:
        return default
    return _require_int(
        table[key],
        f"{where}.{key}",
        minimum=minimum,
        maximum=maximum,
    )


def _require_number(
    value: object,
    where: str,
    *,
    minimum: float | None = None,
    maximum: float | None = None,
) -> float:
    if type(value) not in (int, float):
        raise ConfigError(f"{where} must be a number")
    result = float(value)
    if not math.isfinite(result):
        raise ConfigError(f"{where} must be a finite number")
    if minimum is not None and result < minimum:
        raise ConfigError(f"{where} must be >= {minimum:g}")
    if maximum is not None and result > maximum:
        raise ConfigError(f"{where} must be <= {maximum:g}")
    return result


def _field_number(
    table: Mapping[str, Any],
    key: str,
    where: str,
    *,
    default: float,
    minimum: float | None = None,
    maximum: float | None = None,
) -> float:
    if key not in table:
        return default
    return _require_number(
        table[key],
        f"{where}.{key}",
        minimum=minimum,
        maximum=maximum,
    )


def _require_string_list(value: object, where: str) -> tuple[str, ...]:
    if isinstance(value, str) or not isinstance(value, (list, tuple)):
        raise ConfigError(f"{where} must be an array of strings")
    result: list[str] = []
    for index, entry in enumerate(value):
        if not isinstance(entry, str):
            raise ConfigError(f"{where}[{index}] must be a string")
        result.append(entry)
    return tuple(result)


def _field_string_list(
    table: Mapping[str, Any],
    key: str,
    where: str,
    *,
    default: tuple[str, ...] = (),
) -> tuple[str, ...]:
    if key not in table:
        return default
    return _require_string_list(table[key], f"{where}.{key}")


def _require_list(value: object, where: str) -> tuple[Any, ...]:
    if isinstance(value, str) or not isinstance(value, (list, tuple)):
        raise ConfigError(f"{where} must be an array")
    return tuple(value)


def _field_list(
    table: Mapping[str, Any],
    key: str,
    where: str,
    *,
    default: tuple[Any, ...] = (),
) -> tuple[Any, ...]:
    if key not in table:
        return default
    return _require_list(table[key], f"{where}.{key}")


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
        "client_key_sha256",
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
        "enabled",
        "route_control",
        "connect_backoff_initial",
        "connect_backoff_max",
        "node",
        "allocation",
        "slurm",
        "container",
        "bundle",
        "native_access",
        "root_mode",
        "clean_home",
        "home_base",
        "environments",
        "idle_stop",
        "cluster_id",
        "proxy_jump",
    }
)



def _load_target_common_fields(name: str, value: Mapping[str, Any]) -> dict[str, Any]:
    """Strictly type-check and parse the target fields shared by all targets.

    TOML values must already have the schema type: booleans are exact bools
    (``type(v) is bool``), numeric fields never accept bool or numeric strings,
    and argv/list fields reject bare strings instead of splitting characters.
    """
    where = f"targets.{name}"
    native_access = _field_bool(value, "native_access", where, default=False)
    has_ssh_targets = "ssh_targets" in value
    ssh_targets = _field_string_list(value, "ssh_targets", where)
    if "transport" in value and value["transport"] is not None:
        kind = _require_string(value["transport"], f"{where}.transport")
    else:
        kind = "tunnel" if has_ssh_targets else "direct"
    remote_host = _field_string(
        value, "remote_host", where, default="127.0.0.1"
    )
    remote_port = _field_int(
        value,
        "remote_port",
        where,
        default=2222,
        minimum=1,
        maximum=65535,
    )
    proxy_jump = _optional_field_string(value, "proxy_jump", where)
    transport = TransportConfig(
        kind=kind,
        remote_host=remote_host,
        remote_port=remote_port,
        ssh_targets=ssh_targets,
        proxy_jump=proxy_jump,
    )
    node_info = _field_string_list(value, "node_info", where)
    agent = _field_list(value, "agent", where)
    user = (
        _require_string(value["user"], f"{where}.user")
        if "user" in value
        else ""
    )
    container_user = _optional_field_string(value, "container_user", where)
    client_key = _optional_field_string(value, "client_key", where)
    client_public_key = _optional_field_string(
        value, "client_public_key", where, non_empty=True
    )
    agent_path = _optional_field_string(
        value, "agent_path", where, non_empty=True
    )
    client_key_sha256 = _optional_field_string(value, "client_key_sha256", where)
    known_hosts = _optional_field_string(value, "known_hosts", where)
    host_key_sha256 = _optional_field_string(value, "host_key_sha256", where)
    route_host_key_sha256 = _optional_field_string(
        value, "route_host_key_sha256", where
    )
    host_key_algorithms = _field_string_list(
        value, "host_key_algorithms", where
    )
    host_key_check = _field_string(
        value, "host_key_check", where, default="off"
    )
    connect_mode = _field_string(
        value, "connect_mode", where, default="shared"
    )
    job_transport = _field_string(
        value, "job_transport", where, default="direct"
    )
    sharing = _field_string(value, "sharing", where, default="unknown")
    interactive_auth = _field_bool(
        value, "interactive_auth", where, default=False
    )
    provision_command = _field_string_list(
        value, "provision_command", where
    )
    provision_timeout = _field_number(
        value,
        "provision_timeout",
        where,
        default=900.0,
        minimum=0.0,
    )
    close_command = _field_string_list(value, "close_command", where)
    close_command_timeout = _field_number(
        value,
        "close_command_timeout",
        where,
        default=120.0,
        minimum=0.0,
    )
    connect_command = _field_string_list(value, "connect_command", where)
    connect_command_timeout = _field_number(
        value,
        "connect_command_timeout",
        where,
        default=120.0,
        minimum=0.0,
    )
    connect_command_mode = _field_string(
        value, "connect_command_mode", where, default="on_failure"
    )
    auto_connect = _field_bool(value, "auto_connect", where, default=False)
    enabled = _field_bool(value, "enabled", where, default=True)
    route_control = _field_string(
        value, "route_control", where, default="client"
    )
    if route_control not in ROUTE_CONTROLS:
        raise ConfigError(
            f"{where}.route_control must be one of "
            f"{', '.join(ROUTE_CONTROLS)}"
        )
    connect_backoff_initial = _field_number(
        value,
        "connect_backoff_initial",
        where,
        default=1.0,
        minimum=0.0,
    )
    connect_backoff_max = _field_number(
        value,
        "connect_backoff_max",
        where,
        default=60.0,
        minimum=0.0,
    )
    if connect_backoff_initial > connect_backoff_max:
        raise ConfigError(
            f"{where}.connect_backoff_initial must not exceed connect_backoff_max"
        )

    root_mode = (
        _require_string(value["root_mode"], f"{where}.root_mode", non_empty=True)
        if "root_mode" in value
        else "fakeroot"
    )
    clean_home = (
        _require_string(
            value["clean_home"], f"{where}.clean_home", non_empty=True
        )
        if value.get("clean_home") is not None
        else None
    )
    home_base = (
        _require_string(
            value["home_base"], f"{where}.home_base", non_empty=True
        )
        if value.get("home_base") is not None
        else None
    )
    idle_stop = _field_number(value, "idle_stop", where, default=0.0)
    if idle_stop < 0:
        raise ConfigError(f"{where}.idle_stop must not be negative")
    return {
        "user": user,
        "transport": transport,
        "container_user": container_user,
        "client_key": client_key,
        "client_public_key": client_public_key,
        "agent_path": agent_path,
        "client_key_sha256": client_key_sha256,
        "known_hosts": known_hosts,
        "host_key_sha256": host_key_sha256,
        "route_host_key_sha256": route_host_key_sha256,
        "host_key_algorithms": host_key_algorithms,
        "host_key_check": host_key_check,
        "connect_mode": connect_mode,
        "job_transport": job_transport,
        "sharing": sharing,
        "node_info": node_info,
        "agent": agent,
        "interactive_auth": interactive_auth,
        "provision_command": provision_command,
        "provision_timeout": provision_timeout,
        "close_command": close_command,
        "close_command_timeout": close_command_timeout,
        "connect_command": connect_command,
        "connect_command_timeout": connect_command_timeout,
        "connect_command_mode": connect_command_mode,
        "auto_connect": auto_connect,
        "enabled": enabled,
        "route_control": route_control,
        "connect_backoff_initial": connect_backoff_initial,
        "connect_backoff_max": connect_backoff_max,
        "container": _load_container_config(name, value.get("container")),
        "bundle": _load_bundle_config(name, value.get("bundle")),
        "native_access": native_access,
        "root_mode": root_mode,
        "clean_home": clean_home,
        "home_base": home_base,
        "idle_stop": idle_stop,
    }


def _validate_canonical_deployment_path(value: object, where: str) -> str:
    """Validate and normalize a canonical deployment path (storage-root/home_base).

    The value must be an absolute managed path with the same character policy
    used by deployment layout resolution: no control characters, traversal
    components, repeated slashes or dot components.  One trailing slash is
    normalized away; non-string and empty values fail with the config path.
    """
    if not isinstance(value, str) or not value:
        raise ConfigError(f"{where} must be an absolute safe path")
    if len(value) > 1024:
        raise ConfigError(f"{where} is too long")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise ConfigError(f"{where} contains a control character")
    if not value.startswith("/"):
        raise ConfigError(f"{where} must be an absolute safe path")
    normalized = value
    if normalized != "/":
        if normalized.endswith("//"):
            raise ConfigError(f"{where} is not a canonical path")
        if normalized.endswith("/"):
            normalized = normalized[:-1]
    if not normalized.startswith("/") or not _V2_SAFE_PATH_RE.fullmatch(normalized):
        raise ConfigError(f"{where} must be an absolute safe path")
    if normalized == "/":
        return normalized
    if normalized.endswith("/") or "//" in normalized:
        raise ConfigError(f"{where} is not a canonical path")
    parts = normalized.split("/")[1:]
    if any(part in ("", ".", "..") for part in parts):
        raise ConfigError(f"{where} is not a canonical path")
    return normalized


def _validate_canonical_host_home(value: object, where: str) -> str:
    """Validate a canonical v2 ``container.host_home`` path.

    Absolute values follow the same canonical safe-path policy as deployment
    roots.  The documented ``$HOME/...`` and ``~/...`` spellings remain valid
    (the setup templates emit them), with the same component and trailing-slash
    rules so equivalent spellings normalize to one deployment identity.
    """
    if isinstance(value, str):
        root: str | None = None
        if value == "$HOME" or value.startswith("$HOME/"):
            root = "$HOME"
        elif value == "~" or value.startswith("~/"):
            root = "~"
        if root is not None:
            if len(value) > 1024:
                raise ConfigError(f"{where} is too long")
            if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
                raise ConfigError(f"{where} contains a control character")
            suffix = value[len(root) :]
            if suffix:
                if suffix.endswith("//"):
                    raise ConfigError(f"{where} is not a canonical path")
                if suffix.endswith("/"):
                    suffix = suffix[:-1]
                    if not suffix:
                        return root
                if (
                    not suffix.startswith("/")
                    or not _V2_SAFE_PATH_RE.fullmatch(suffix)
                ):
                    raise ConfigError(f"{where} must be an absolute safe path")
                parts = suffix.split("/")[1:]
                if any(part in ("", ".", "..") for part in parts):
                    raise ConfigError(f"{where} is not a canonical path")
            return root + suffix
    return _validate_canonical_deployment_path(value, where)


def _normalize_canonical_clean_home(value: object, where: str) -> str | None:
    """Validate and normalize a canonical target ``clean_home`` sub-path.

    This mirrors the gateway ``_resolve_clean_home`` rules so the value loaded
    and hashed into the policy revision/deployment identity is already the
    canonical relative path the helper consumes: leading ``/`` is stripped,
    empty and ``.`` components are dropped, and ``..`` is rejected.
    """
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"{where} must name a directory")
    text = value.strip()
    if text.startswith("/"):
        text = text[1:]
    parts = [part for part in text.split("/") if part not in ("", ".")]
    if not parts:
        raise ConfigError(f"{where} must name a directory")
    if any(part == ".." for part in parts):
        raise ConfigError(f"{where} must not contain '..'")
    return "/".join(parts)


def _require_canonical_slurm_container(
    name: str, container: ContainerConfig | None
) -> None:
    """Require a container runtime and deployment storage root for v2 queues.

    Canonical config v2 Slurm targets deploy queue-local environments under
    ``container.storage-root`` and need ``container.runtime`` for the build and
    dial paths.  Both were previously checked only when a job ran, after load
    had accepted the configuration.  Non-Slurm targets keep their existing
    rules.
    """
    if container is None:
        raise ConfigError(
            f"[targets.{name}] canonical Slurm target requires a "
            f"[targets.{name}.container] block with runtime and storage-root"
        )
    if not container.storage_root:
        raise ConfigError(
            f"[targets.{name}.container] canonical Slurm target requires "
            "'storage-root'"
        )
    _validate_canonical_deployment_path(
        container.storage_root, f"targets.{name}.container storage-root"
    )


def _raw_queues_are_discovery_stubs(value: object) -> bool:
    """Return true when every raw queue table is a discovery-only stub.

    A stub is an empty table or a table containing only ``partition`` and
    ``test``.  An empty/malformed queue mapping is not stub-only so the normal
    validation errors stay in charge.
    """
    if not isinstance(value, Mapping) or not value:
        return False
    for table in value.values():
        if not isinstance(table, Mapping):
            return False
        if not set(table) <= {"partition", "test"}:
            return False
    return True


def _canonical_stub_bundle_allows_container_omission(
    *, stub_only: bool, bundle: BundleConfig | None
) -> bool:
    """Pure discovery-only targets need a helper deploy-dir, not a runtime.

    A canonical Slurm target may omit ``[container]`` only when every queue is
    a discovery-only stub and ``[bundle]`` names an explicit ``deploy-dir`` so
    the fixed inspection helper can still be deployed over the tunnel route.
    Runnable queues and every target without that explicit bundle stay strict.
    """
    return bool(stub_only and bundle is not None and bundle.deploy_dir)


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
) -> TargetConfig:
    """Load a non-Slurm target (including its optional dotted environments)."""
    validate_target_name(name)
    if not isinstance(value, dict):
        raise ConfigError(f"[targets.{name}] must be a table")
    _reject_unknown_keys(value, _STRICT_TARGET_KEYS, f"targets.{name}")
    target_cluster_id = None
    if "cluster_id" in value:
        target_cluster_id = validate_literal_name(
            value["cluster_id"], what="cluster id"
        )
    common = _load_target_common_fields(name, value)
    target = TargetConfig(name=name, **common)
    if target_cluster_id is not None:
        # Non-Slurm targets may carry the optional stable cluster id; keep it
        # on the parsed policy record for read-only diagnostics.
        from .slurm_policy import TargetSlurmPolicy, validate_target_policy

        target = replace(
            target,
            slurm_policy=TargetSlurmPolicy(cluster_id=target_cluster_id),
        )
        validate_target_policy(target)
    _require_provisioning_mode(target)
    return target


# What an environment may set.  Everything else describes the machine or the
# login and therefore comes from the target.
_ENVIRONMENT_CONTAINER_KEYS = frozenset(
    {
        "image",
        "gpus",
        "host-home",
        "sandbox",
        "build-location",
        "cpus",
        "memory",
        "shm-size",
        "memory-swap",
        "oom-score-adj",
    }
)
_ENVIRONMENT_TARGET_KEYS = frozenset(
    {"auto_connect", "enabled", "host_key_sha256", "idle_stop", "node_info"}
)
# What an environment must not inherit: the commands and the key pin belong to
# the target's own container, and a shared host home would join what the
# environments separate.  Each environment is suspended by its own switch.
_NOT_INHERITED = frozenset(
    {
        "environments",
        "auto_connect",
        "close_command",
        "connect_command",
        "connect_command_mode",
        "enabled",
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


def _load_environment(
    name: str,
    table: dict,
    base: TargetConfig,
    base_raw: dict,
    ssh: SSHConfig,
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
        raw.pop("home_base", None)
        raw["home_base"] = f"{base.home_base.rstrip('/')}/{name}"
    loaded = _load_target(name, raw, ssh)
    return replace(loaded, login=base.name)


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


def _validate_pool_partitions(
    targets: Mapping[str, TargetConfig],
    pools: Mapping[str, "ResourcePoolPolicy"],
) -> None:
    """Reject partition caps that no canonical queue on that pool can reach.

    ``effective_pool_limits`` matches partition caps by exact canonical queue
    partition name.  A typo would otherwise configure an unreachable cap and
    silently leave the pool root maximum in force.  Both runnable queue
    profiles and discovery/test stubs contribute their declared physical
    partition so legitimate stub partition budgets remain accepted.
    """
    used: dict[str, set[str]] = {}
    referenced: set[str] = set()
    for target in targets.values():
        policy = target.slurm_policy
        if policy is None or policy.resource_pool is None:
            continue
        referenced.add(policy.resource_pool)
        pool_used = used.setdefault(policy.resource_pool, set())
        for queue in policy.queues.values():
            pool_used.add(queue.partition)
    for pool_name, pool in pools.items():
        if not pool.partitions or pool_name not in referenced:
            continue
        known = used.get(pool_name, set())
        unknown = sorted(set(pool.partitions) - known)
        if unknown:
            available = ", ".join(sorted(known)) if known else "<none>"
            raise ConfigError(
                f"[resource_pools.{pool_name}.partitions] defines unused "
                f"partition cap(s): {', '.join(unknown)} "
                f"(canonical queue partitions on this pool: {available})"
            )


_RESOURCE_LIMIT_DIMS = {
    "max-active-jobs": "max_active_jobs",
    "max-total-nodes": "max_total_nodes",
    "max-total-gpus": "max_total_gpus",
    "max-total-cpus": "max_total_cpus",
    "max-total-memory": "max_total_memory_mib",
}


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



def _token_hashes_from_file_table(table: dict) -> dict[str, str]:
    """Normalize a tokens table into ``client_id -> sha256:hash``.

    Accepted shapes (keyed by client id)::

        [tokens]
        "alpaka" = "plaintext-token"

        [tokens]
        "alpaka" = "sha256:<hex>"
    """
    from .auth import hash_token

    result: dict[str, str] = {}
    for key, value in table.items():
        key, value = str(key), str(value)
        if key.startswith("sha256:"):
            raise ConfigError(
                "token table must be keyed by client id; hash-as-key form is "
                "not supported"
            )
        if value.lower().startswith("sha256:"):
            if not _TOKEN_HASH_RE.fullmatch(value):
                raise ConfigError(
                    f"token hash for {key!r} must be 'sha256:' followed by "
                    "64 lowercase hex characters"
                )
            result[key] = value
        else:
            result[key] = hash_token(value)
    return result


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
    environment does.  Empty tables are preserved as ``path -> {}`` leaves
    instead of being dropped: the strict loader must see unknown or removed
    legacy tables even when they are empty, matching direct ``parse_config``
    input.  Documented v2 empty tables (queue stubs, access/preset grants,
    environments, resource pools) therefore also reach their validators.
    Duplicate empty table declarations merge additively in ``_set_leaf``;
    comment-only files contain no keys and still contribute nothing.
    """
    out: dict[tuple[str, ...], object] = {}
    for key, value in body.items():
        path = prefix + (str(key),)
        if isinstance(value, dict) and value:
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
        # First-seen preorder: record a file when it is first visited, before
        # descending into its own includes.
        order.append(p)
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

    rec(root_path)
    # ``include_paths`` records only *included* files, not the entry (the
    # entry is already reported via ``GatewayConfig.config_path``).  With
    # preorder the entry is first in the visited list.  An include-free
    # configuration yields an empty tuple, which also hands out the
    # back-compat guarantee that "nothing was included".
    if order and order[0] == root_path:
        order.pop(0)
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
        "presets",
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


def _load_server_config(raw: dict) -> ServerConfig:
    server_raw = _require_table(raw, "server")
    _reject_unknown_keys(server_raw, _STRICT_SERVER_KEYS, "server")
    return ServerConfig(
        listen=_field_string(
            server_raw, "listen", "server", default="127.0.0.1"
        ),
        port=_field_int(
            server_raw, "port", "server", default=2222, minimum=1, maximum=65535
        ),
        request_timeout=_field_number(
            server_raw,
            "request_timeout",
            "server",
            default=30.0,
            minimum=0.0,
        ),
        exec_timeout=_field_number(
            server_raw,
            "exec_timeout",
            "server",
            default=900.0,
            minimum=0.0,
        ),
        max_body_bytes=_field_int(
            server_raw,
            "max_body_bytes",
            "server",
            default=256 * 1024 * 1024,
            minimum=1,
            maximum=MAX_POLICY_COUNT,
        ),
        allow_enrollment=_field_bool(
            server_raw, "allow_enrollment", "server", default=False
        ),
        enroll_ttl=_field_number(
            server_raw, "enroll_ttl", "server", default=600.0, minimum=0.0
        ),
        enroll_max_pending=_field_int(
            server_raw,
            "enroll_max_pending",
            "server",
            default=32,
            minimum=0,
            maximum=MAX_POLICY_COUNT,
        ),
    )


def _load_ssh_config(raw: dict) -> SSHConfig:
    ssh_raw = _require_table(raw, "ssh")
    _reject_unknown_keys(ssh_raw, _STRICT_SSH_KEYS, "ssh")
    ssh = SSHConfig(
        connect_timeout=_field_number(
            ssh_raw, "connect_timeout", "ssh", default=10.0, minimum=0.0
        ),
        server_alive_interval=_field_int(
            ssh_raw,
            "server_alive_interval",
            "ssh",
            default=30,
            minimum=0,
            maximum=MAX_POLICY_COUNT,
        ),
        server_alive_count_max=_field_int(
            ssh_raw,
            "server_alive_count_max",
            "ssh",
            default=3,
            minimum=0,
            maximum=MAX_POLICY_COUNT,
        ),
        internal_port_min=_field_int(
            ssh_raw,
            "internal_port_min",
            "ssh",
            default=31000,
            minimum=1,
            maximum=65535,
        ),
        internal_port_max=_field_int(
            ssh_raw,
            "internal_port_max",
            "ssh",
            default=31999,
            minimum=1,
            maximum=65535,
        ),
        config=_optional_field_string(ssh_raw, "config", "ssh"),
    )
    if ssh.internal_port_min > ssh.internal_port_max:
        raise ConfigError("ssh.internal_port_min cannot exceed internal_port_max")
    return ssh


def _load_sessions_config(raw: dict) -> SessionConfig:
    session_raw = _require_table(raw, "sessions")
    _reject_unknown_keys(session_raw, _STRICT_SESSION_KEYS, "sessions")
    return SessionConfig(
        idle_timeout=_field_number(
            session_raw, "idle_timeout", "sessions", default=3600.0, minimum=0.0
        ),
        max_per_client=_field_int(
            session_raw,
            "max_per_client",
            "sessions",
            default=16,
            minimum=0,
            maximum=MAX_POLICY_COUNT,
        ),
        output_buffer_bytes=_field_int(
            session_raw,
            "output_buffer_bytes",
            "sessions",
            default=4 * 1024 * 1024,
            minimum=1,
            maximum=MAX_POLICY_COUNT,
        ),
    )


def _load_auth_config(raw: dict) -> str | None:
    auth_raw = _require_table(raw, "auth")
    _reject_unknown_keys(auth_raw, _STRICT_AUTH_KEYS, "auth")
    return _optional_field_string(
        auth_raw, "token_file", "auth", non_empty=True
    )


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
        parsed_max = _validate_positive_int(raw["max"], "pagination.max")
        if parsed_max > MAX_PAGINATION_PAGE_SIZE:
            raise ConfigError(
                f"pagination.max must be <= {MAX_PAGINATION_PAGE_SIZE}"
            )
        kwargs["max"] = parsed_max
    if "cursor-ttl-seconds" in raw:
        kwargs["cursor_ttl_seconds"] = _validate_positive_int(
            raw["cursor-ttl-seconds"], "pagination.cursor-ttl-seconds"
        )
    if "cursor-max-offset" in raw:
        kwargs["cursor_max_offset"] = _validate_positive_int(
            raw["cursor-max-offset"],
            "pagination.cursor-max-offset",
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
        "srun",
        "cluster_id",
    }
)
_SLURM_V2_HINTS: dict[str, str] = {}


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
            "timeout_seconds": "use 'timeout-seconds'",
            "max_output_bytes": "use 'max-output-bytes'",
            "cache_seconds": "use 'cache-seconds'",
            "accounting_lookback_seconds": "use 'accounting-lookback-seconds'",
        },
    )
    if "operations" not in raw:
        operations = list(DEFAULT_INSPECT_OPERATIONS)
    else:
        ops_raw = raw["operations"]
        if not isinstance(ops_raw, (list, tuple)) or isinstance(ops_raw, str):
            raise ConfigError(
                f"{where}.operations must be an array of operation names"
            )
        if not ops_raw:
            raise ConfigError(f"{where}.operations must not be empty")
        operations = []
        for entry in ops_raw:
            if not isinstance(entry, str) or entry not in INSPECT_OPERATIONS:
                raise ConfigError(
                    f"{where}.operations contains an unsupported operation "
                    f"{entry!r}"
                )
            if entry in operations:
                raise ConfigError(
                    f"{where}.operations contains duplicate {entry!r}"
                )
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
    if timeout > MAX_INSPECTION_TIMEOUT_SECONDS:
        raise ConfigError(
            f"{where}.timeout-seconds must be <= {MAX_INSPECTION_TIMEOUT_SECONDS}"
        )
    max_output = _validate_positive_int(
        raw.get("max-output-bytes", 262144), f"{where}.max-output-bytes"
    )
    if max_output > MAX_INSPECTION_OUTPUT_BYTES:
        raise ConfigError(
            f"{where}.max-output-bytes must be <= {MAX_INSPECTION_OUTPUT_BYTES}"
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
    name: str, value: object, *, max_nodes: int | None = None
) -> tuple[
    SlurmConfig | None,
    bool,
    bool,
]:
    """Load a v2 target ``slurm`` table.

    Returns ``(slurm, sbatch_present, srun_present)``.  Only scheduler defaults,
    inspection fields and launch stages are accepted.
    """
    if value is None:
        return None, False, False
    where = f"targets.{name}.slurm"
    if not isinstance(value, dict):
        raise ConfigError(f"[{where}] must be a table")
    _reject_unknown_keys_hinted(value, _SLURM_V2_KEYS, where, _SLURM_V2_HINTS)
    for stage_key in ("sbatch", "srun", "inspect"):
        if stage_key in value and not isinstance(value[stage_key], dict):
            raise ConfigError(f"[{where}.{stage_key}] must be a table")
    sbatch_present = "sbatch" in value
    srun_present = "srun" in value
    sbatch_stage = _load_slurm_stage(
        name,
        "sbatch",
        value.get("sbatch"),
        managed=True,
        max_nodes=max_nodes,
    )
    srun_stage = _load_slurm_stage(
        name,
        "srun",
        value.get("srun"),
        managed=True,
        max_nodes=max_nodes,
    )
    for stage_label, stage_obj in (
        ("sbatch", sbatch_stage),
        ("srun", srun_stage),
    ):
        if stage_obj is None:
            continue
        if stage_obj.account is not None:
            raise ConfigError(
                f"[{where}.{stage_label}] account belongs on the queue profile, "
                "not a target stage"
            )
        _validate_policy_stage_controls(
            stage_obj.options, f"{where}.{stage_label}", allow_reserved=False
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
    if "cluster_id" in value:
        cluster_id = validate_literal_name(
            value["cluster_id"], what="cluster id"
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
            inspect=inspect,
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
    "enabled": "enabled is a target setting, not an environment recipe",
    "route_control": "route_control is a target setting, not an environment recipe",
    "idle_stop": "idle_stop is a target setting, not an environment recipe",
    "node_info": "node_info is a target setting, not an environment recipe",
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
    "build_location": "use 'build-location'",
    "clean_image": "use 'clean-image'",
    "image_digest": "use 'image-digest'",
    "build_revision": "use 'build-revision'",
    "container-user": "use 'container_user'",
    "root-mode": "use 'root_mode'",
    "host-key-sha256": "use 'host_key_sha256'",
}
_QUEUE_V2_HINTS = {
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
        "node",
        "allocation",
        "stages",
        "provision-env",
        "test",
        "environments",
        "placement",
    }
)
_QUEUE_V2_PLACEMENT_KEYS = frozenset(
    {
        "mode",
        "allowed-constraints",
        "nodelist-nodes",
        "excludable-nodes",
    }
)
_QUEUE_V2_PLACEMENT_HINTS = {
    "allowed_constraints": "use 'allowed-constraints'",
    "nodelist_nodes": "use 'nodelist-nodes'",
    "excludable_nodes": "use 'excludable-nodes'",
    "allowed-constraint": "use 'allowed-constraints'",
    "nodelist-node": "use 'nodelist-nodes'",
    "excludable-node": "use 'excludable-nodes'",
}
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
    "max-nodes": "use 'nodes'",
    "max-gpus-per-node": "use 'gpus-per-node'",
    "max-cpus-per-node": "use 'cpus-per-node'",
    "max-mem-per-node": "use 'mem-per-node'",
    "max-time": "use 'time'",
}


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


def _parse_queue_placement_v2(raw: object, where: str) -> "PlacementPolicy":
    """Parse the closed queue placement policy table.

    ``mode`` is a closed enum: ``allow`` (default when the table is absent)
    accepts grammar-valid overrides and an explicit empty list opts out per
    key; ``allowlist`` (default when the table is present without ``mode``)
    restricts each override to listed entries and absent/empty lists deny;
    ``deny`` rejects all three overrides and forbids non-empty lists.
    """
    from .slurm_policy import PlacementPolicy, PLACEMENT_POLICY_MODES

    if raw is None:
        return PlacementPolicy()
    if not isinstance(raw, dict):
        raise ConfigError(f"[{where}] must be a table")
    _reject_unknown_keys_hinted(
        raw, _QUEUE_V2_PLACEMENT_KEYS, where, _QUEUE_V2_PLACEMENT_HINTS
    )
    mode = raw.get("mode", "allowlist")
    if not isinstance(mode, str) or mode not in PLACEMENT_POLICY_MODES:
        raise ConfigError(
            f"[{where}.mode] must be one of "
            f"{', '.join(repr(item) for item in PLACEMENT_POLICY_MODES)}"
        )

    def _parse_items(key: str, validator) -> tuple[str, ...] | None:
        items_where = f"{where}.{key}"
        if key not in raw:
            return None
        items = raw[key]
        if not isinstance(items, (list, tuple)):
            raise ConfigError(f"[{items_where}] must be an array of strings")
        if len(items) > placement_module.MAX_PLACEMENT_POLICY_ITEMS:
            raise ConfigError(f"[{items_where}] has too many entries")
        normalized: list[str] = []
        seen: set[str] = set()
        for index, item in enumerate(items):
            try:
                value = validator(
                    item, field=f"{items_where}[{index}]"
                )
            except placement_module.PlacementError as exc:
                raise ConfigError(f"[{items_where}]: {exc}") from exc
            if value in seen:
                raise ConfigError(f"[{items_where}] contains duplicate entries")
            seen.add(value)
            normalized.append(value)
        return tuple(sorted(normalized))

    allowed_constraints = _parse_items(
        "allowed-constraints", placement_module.validate_placement_atom
    )
    nodelist_nodes = _parse_items(
        "nodelist-nodes", placement_module.validate_placement_node_name
    )
    excludable_nodes = _parse_items(
        "excludable-nodes", placement_module.validate_placement_node_name
    )
    try:
        return PlacementPolicy(
            mode=mode,
            allowed_constraints=allowed_constraints,
            nodelist_nodes=nodelist_nodes,
            excludable_nodes=excludable_nodes,
        )
    except ConfigError as exc:
        raise ConfigError(f"[{where}]: {exc}") from exc


def _parse_queue_limits_v2(
    name: str,
    alias: str,
    table: Mapping[str, Any],
    sub_where: str,
    node_shape: object,
    base_safety_nodes: int | None,
) -> tuple[int, int, int, int, int, int, frozenset[str]]:
    """Parse v2 runnable queue caps from the mandatory nested ``limits`` table.

    The physical node shape is resolved before this call.  Optional per-node
    ceilings are derived independently from the resolved node only when the
    nested key is absent; membership (not truthiness) distinguishes an explicit
    zero or equal-valued pin from omission.
    """
    if "default-time" not in table:
        raise ConfigError(f"[{sub_where}] requires 'default-time'")
    default_time = parse_duration_minutes_exact(
        table["default-time"], where=f"{sub_where}.default-time"
    )
    if "limits" not in table:
        raise ConfigError(f"[{sub_where}] requires a 'limits' table")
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
            raise ConfigError(f"[{limits_where}] requires {required!r}")
    max_nodes = _validate_positive_int(
        limits_raw["nodes"], f"{limits_where}.nodes"
    )
    max_time = parse_duration_minutes_exact(
        limits_raw["time"], where=f"{limits_where}.time"
    )
    presence = {"nodes", "time"}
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
    if default_time > max_time:
        raise ConfigError(
            f"[{sub_where}] default-time must not exceed "
            f"[{sub_where}.limits.time] ({default_time} > {max_time} minutes)"
        )
    if base_safety_nodes is not None and max_nodes > base_safety_nodes:
        raise ConfigError(
            f"[{sub_where}.limits.nodes] must not exceed the target "
            f"allocation.max-nodes safety ceiling {base_safety_nodes}"
        )
    if max_gpus > node_shape.gpus:  # type: ignore[attr-defined]
        raise ConfigError(
            f"[{sub_where}.limits.gpus-per-node] must not exceed the "
            f"resolved node shape gpus {node_shape.gpus}"  # type: ignore[attr-defined]
        )
    if max_cpus > node_shape.cpus:  # type: ignore[attr-defined]
        raise ConfigError(
            f"[{sub_where}.limits.cpus-per-node] must not exceed the "
            f"resolved node shape cpus {node_shape.cpus}"  # type: ignore[attr-defined]
        )
    if max_mem > node_shape.memory_mib:  # type: ignore[attr-defined]
        raise ConfigError(
            f"[{sub_where}.limits.mem-per-node] must not exceed the "
            f"resolved node shape memory {node_shape.memory_mib} MiB"  # type: ignore[attr-defined]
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
    draft_defaults: "DraftDefaults | None" = None,
) -> Mapping[str, "QueueProfile | StubQueue"]:
    from .slurm_policy import (
        Association,
        NodeShape,
        PlacementPolicy,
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
    default_test_attempts = (
        draft_defaults.attempt_budget if draft_defaults is not None else 5
    )
    default_test_interval = (
        draft_defaults.min_interval_seconds if draft_defaults is not None else 15
    )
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
                    table["test"],
                    partition,
                    f"{sub_where}.test",
                    default_max_attempts=default_test_attempts,
                    default_min_interval=default_test_interval,
                    allow_site_default=False,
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
            q_mem = _parse_node_memory(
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
                    base_mem = _parse_node_memory(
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
            base_mem = _parse_node_memory(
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
        if node is not None and (
            profile_allocation.single_node == "exclusive"
            or profile_allocation.multi_node == "exclusive"
        ):
            base_gpus = node.gpus if node.gpus is not None else 0
            base_mem = (
                _parse_node_memory(
                    node.memory, where=f"targets.{name}.node.memory"
                )
                if node.memory is not None
                else None
            )
            if (
                (node.cpus is not None and node_shape.cpus != node.cpus)
                or (node.gpus is not None and node_shape.gpus != base_gpus)
                or (base_mem is not None and node_shape.memory_mib != base_mem)
            ):
                raise ConfigError(
                    f"[{sub_where}] exclusive allocation requires the queue node "
                    "shape to match the base physical node shape; a queue-local "
                    "node must describe the physical nodes of its partition "
                    f"(queue {node_shape.cpus}/{node_shape.gpus}/"
                    f"{node_shape.memory_mib} vs base {node.cpus}/"
                    f"{node.gpus}/{node.memory})"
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
        queue_max_nodes = (
            min(max_nodes, profile_allocation.max_nodes)
            if profile_allocation.max_nodes is not None
            else max_nodes
        )
        # Stages: complete replacement or inherit stripped base stages.
        stages_where = f"{sub_where}.stages"
        if "stages" in table:
            stages_raw = table["stages"]
            if not isinstance(stages_raw, dict):
                raise ConfigError(f"[{stages_where}] must be a table")
            _reject_unknown_keys(
                stages_raw,
                {"sbatch", "srun"},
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
                where_prefix=stages_where,
                queue_local=True,
                managed=True,
                max_nodes=queue_max_nodes,
            )
            q_srun = _load_slurm_stage(
                name,
                "srun",
                stages_raw.get("srun"),
                where_prefix=stages_where,
                queue_local=True,
                managed=True,
                max_nodes=queue_max_nodes,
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
            for inherited_stage in ("sbatch", "srun"):
                stage_obj = profile_stages[inherited_stage]
                _validate_cpus_mapping_task_layout(
                    stage_obj.mapping,
                    stage_obj.options,
                    base=stages_where,
                    stage=inherited_stage,
                    where=f"{stages_where}.{inherited_stage}.mapping",
                    max_nodes=queue_max_nodes,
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
                table["test"],
                partition,
                f"{sub_where}.test",
                default_max_attempts=default_test_attempts,
                default_min_interval=default_test_interval,
            )
            if "test" in table
            else None
        )
        placement_policy = (
            _parse_queue_placement_v2(
                table["placement"], f"{sub_where}.placement"
            )
            if "placement" in table
            else PlacementPolicy()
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
            placement=placement_policy,
            limits_explicit=limits_explicit,
        )
    return MappingProxyType(result)


def _normalize_layout_compare_path(path: str) -> str:
    """Return one canonical comparison spelling for a layout path.

    Both deployment roots and configured home paths share the same path
    policy: absolute or ``$HOME``/``~`` rooted, no control characters, no
    traversal/dot components, no repeated slashes and at most one normalized
    trailing slash.  Rejecting non-canonical input here (in addition to the
    dataclass validation) makes overlap checks fail closed even for targets
    assembled programmatically.
    """
    normalized = _validate_canonical_host_home(path, "layout path")
    if normalized == "~":
        return "$HOME"
    if normalized.startswith("~/"):
        return "$HOME/" + normalized[2:]
    return normalized


def _layout_path_contains(ancestor: str, path: str) -> bool:
    """Whether *ancestor* is equal to or contains *path* canonically."""
    a = _normalize_layout_compare_path(ancestor)
    b = _normalize_layout_compare_path(path)
    if a == "/":
        return b.startswith("/")
    return b == a or b.startswith(a + "/")


def _layout_paths_overlap(first: str, second: str) -> bool:
    return _layout_path_contains(first, second) or _layout_path_contains(
        second, first
    )


def _symbolic_layout_parts_may_overlap(
    symbolic_parts: tuple[str, ...],
    absolute_parts: tuple[str, ...],
) -> bool:
    """Whether one unknown-HOME expansion could overlap an absolute path.

    A symbolic path resolves to ``<remote-home>/<symbolic_parts>`` and the
    remote home is only known after connecting.  Exact overlap therefore fails
    closed at runtime; at config time, reject mixed comparisons where the
    symbolic suffix matches a contiguous segment of the absolute path (the
    resolved path could equal or contain the absolute tree) or where a trailing
    suffix of the absolute path starts the symbolic suffix (the resolved path
    could extend into the absolute tree).
    """
    if not symbolic_parts:
        return True
    sym_len = len(symbolic_parts)
    abs_len = len(absolute_parts)
    for start in range(0, abs_len - sym_len + 1):
        if absolute_parts[start : start + sym_len] == symbolic_parts:
            return True
    for start in range(0, abs_len):
        suffix = absolute_parts[start:]
        if suffix and len(suffix) <= sym_len and symbolic_parts[: len(suffix)] == suffix:
            return True
    return False


def _layout_paths_overlap_fail_closed(first: str, second: str) -> bool:
    """Overlap check that fails closed on unresolved mixed symbolic paths.

    Two absolute or two symbolic paths can be compared lexically because they
    share the same (possibly unknown) expansion root.  When exactly one side
    starts with ``$HOME``/``~``, lexically disjoint paths are not proof of
    separation: the remote home may place the symbolic path inside an absolute
    protected path (or vice versa).  Treat potential segment overlap as
    overlap, and let the deployment path revalidate the resolved absolute path
    before any remote marker, mkdir or SFTP operation.
    """
    if _layout_paths_overlap(first, second):
        return True
    a = _normalize_layout_compare_path(first)
    b = _normalize_layout_compare_path(second)
    a_symbolic = a == "$HOME" or a.startswith("$HOME/")
    b_symbolic = b == "$HOME" or b.startswith("$HOME/")
    if a_symbolic == b_symbolic:
        return False
    symbolic, absolute = (a, b) if a_symbolic else (b, a)
    if absolute == "/":
        return True
    if symbolic == "$HOME":
        return True
    symbolic_parts = tuple(symbolic[len("$HOME/") :].split("/"))
    absolute_parts = tuple(absolute.split("/")[1:])
    return _symbolic_layout_parts_may_overlap(symbolic_parts, absolute_parts)


def _reject_bare_storage_root(value: str, where: str) -> None:
    """Reject a storage root that is the filesystem or user-home root.

    Canonical layout separation treats a storage root of ``/`` or a bare
    ``$HOME``/``~`` root as overlapping every explicit ``home_base`` and has no
    disjoint default to derive, so such a value can never produce a loadable
    container/bundle target.  Reject it at validation time instead of failing
    later with an impossible explicit-``home_base`` remedy.
    """
    normalized = _normalize_layout_compare_path(value)
    if normalized in ("/", "$HOME"):
        raise ConfigError(
            f"{where} must not be the filesystem root '/' or a bare "
            "$HOME/~ root; use a subdirectory below $HOME or a dedicated "
            "absolute directory"
        )


def _derived_default_home_base(storage_root: str, *, target: str) -> str:
    """Return the safe fallback home base used when ``home_base`` is unset.

    The historical fallback nested homes under ``container.storage-root``
    (``<environment-dir>/home``), which the container runtime mounts
    read-write and unconditionally rejects as overlapping the environment,
    image and writable trees.  Derive a sibling root instead so defaults stay
    disjoint from storage, environment, state, image and writable paths.
    """
    normalized_root = _normalize_layout_compare_path(storage_root)
    if normalized_root == "/":
        raise ConfigError(
            f"target {target!r}: cannot derive a default home_base from "
            "container.storage-root '/'; use a subdirectory below $HOME or a "
            "dedicated absolute directory"
        )
    if normalized_root == "$HOME":
        raise ConfigError(
            f"target {target!r}: cannot derive a default home_base from "
            "container.storage-root '$HOME'; use a subdirectory below $HOME "
            "or a dedicated absolute directory"
        )
    derived = normalized_root + "-homes"
    try:
        return _validate_canonical_host_home(
            derived, f"targets.{target}.home_base"
        )
    except ConfigError as exc:
        raise ConfigError(
            f"target {target!r}: cannot derive a safe default home_base from "
            f"container.storage-root {storage_root!r}: {exc}"
        ) from exc


def _validate_canonical_layout_separation(
    name: str,
    container: ContainerConfig | None,
    home_base: str | None,
    bundle: BundleConfig | None,
    queues: Mapping[str, object],
) -> None:
    """Reject configured layouts where mounted homes overlap protected trees.

    The container bind-mounts the resolved per-job home read-write, so homes
    must stay disjoint (equal, ancestor or descendant) from the target storage
    root, the queue-local environment tree (image and writable sandboxes
    included), the target state tree and the bundle deploy directory.  This
    applies to every v2 container/bundle target, Slurm or non-Slurm; the
    runtime helpers enforce the same rule.
    """
    storage_root = container.storage_root if container is not None else None
    root_prefix = "" if storage_root in (None, "/") else storage_root
    state_root = (
        f"{root_prefix}/{name}/state" if storage_root is not None else None
    )
    base_protected: list[tuple[str, str]] = []
    if state_root is not None:
        base_protected.append(("state", state_root))
    if bundle is not None:
        if bundle.deploy_dir:
            deploy_dir: str | None = bundle.deploy_dir
        elif storage_root is not None:
            deploy_dir = f"{root_prefix}/bundle"
        else:
            deploy_dir = None
        if deploy_dir is not None:
            try:
                canonical_deploy = _normalize_layout_compare_path(deploy_dir)
            except ConfigError as exc:
                raise ConfigError(f"target {name!r}: {exc}") from exc
            if canonical_deploy == "/":
                raise ConfigError(
                    f"target {name!r}: bundle deploy-dir must not be the filesystem root"
                )
            if state_root is not None and _layout_paths_overlap_fail_closed(
                state_root, deploy_dir
            ):
                raise ConfigError(
                    f"target {name!r}: deploy path {deploy_dir!r} overlaps the "
                    f"state path {state_root!r}; keep job state and the deploy "
                    "directory separate"
                )
            base_protected.append(("deploy", deploy_dir))
    if storage_root is not None:
        base_protected.append(("storage-root", storage_root))
    if not base_protected:
        return
    host_home = container.host_home if container is not None else None
    if host_home is not None:
        try:
            _normalize_layout_compare_path(host_home)
        except ConfigError as exc:
            raise ConfigError(f"target {name!r}: {exc}") from exc
    if host_home is not None:
        for label, protected_path in base_protected:
            if _layout_paths_overlap_fail_closed(host_home, protected_path):
                raise ConfigError(
                    f"target {name!r}: container.host_home {host_home!r} overlaps "
                    f"the {label} path {protected_path!r}; keep job state, the "
                    "storage root and the deploy directory outside mounted homes"
                )
    if home_base is not None:
        try:
            _normalize_layout_compare_path(home_base)
        except ConfigError as exc:
            raise ConfigError(f"target {name!r}: {exc}") from exc
    elif storage_root is not None:
        home_base = _derived_default_home_base(storage_root, target=name)
    if home_base is None:
        return
    from .slurm_policy import QueueProfile

    base_prefix = "" if home_base == "/" else home_base
    workspace_root = f"{base_prefix}/{name}/workspaces"
    for label, protected_path in base_protected:
        if _layout_paths_overlap_fail_closed(
            workspace_root, protected_path
        ):
            raise ConfigError(
                f"target {name!r}: workspace root {workspace_root!r} overlaps "
                f"the {label} path {protected_path!r}; keep job state, storage, "
                "the deploy directory and queue trees outside the workspace root"
            )
    if host_home is not None and _layout_paths_overlap_fail_closed(
        workspace_root, host_home
    ):
        raise ConfigError(
            f"target {name!r}: workspace root {workspace_root!r} overlaps "
            f"the host-home path {host_home!r}; keep mounted homes outside the "
            "workspace root"
        )
    for queue_name, queue in sorted(queues.items()):
        if not isinstance(queue, QueueProfile):
            continue
        for environment_name in sorted(queue.environments):
            env_home = (
                f"{base_prefix}/{name}/queues/{queue_name}/environments/"
                f"{environment_name}"
            )
            environment_dir = (
                f"{root_prefix}/{name}/queues/{queue_name}/environments/"
                f"{environment_name}"
            )
            protected = [
                *[
                    entry
                    for entry in base_protected
                    if entry[0] != "storage-root"
                ],
                ("environment", environment_dir),
                ("storage-root", storage_root),
            ]
            deploy_paths = [
                path for label, path in base_protected if label == "deploy"
            ]
            for deploy_path in deploy_paths:
                if _layout_paths_overlap_fail_closed(
                    environment_dir, deploy_path
                ):
                    raise ConfigError(
                        f"target {name!r}: deploy path {deploy_path!r} overlaps "
                        f"the environment path {environment_dir!r}; keep the "
                        "deploy directory and environment trees separate"
                    )
            if host_home is not None and _layout_paths_overlap_fail_closed(
                host_home, environment_dir
            ):
                raise ConfigError(
                    f"target {name!r}: container.host_home {host_home!r} overlaps "
                    f"the environment path {environment_dir!r}; keep mounted "
                    "homes and the environment tree separate"
                )
            for label, protected_path in protected:
                if _layout_paths_overlap_fail_closed(env_home, protected_path):
                    raise ConfigError(
                        f"target {name!r}: queue {queue_name!r} environment "
                        f"{environment_name!r} resolved home_base {env_home!r} "
                        f"overlaps the {label} path {protected_path!r}; keep job "
                        "state, the environment and the deploy directory "
                        "outside mounted homes"
                    )
    # Protect the configured/derived base home itself even when runnable
    # queue environments exist; otherwise a base ancestor of storage/deploy
    # passes config load but fails bundle runtime validation.
    for label, protected_path in base_protected:
        if _layout_paths_overlap_fail_closed(home_base, protected_path):
            raise ConfigError(
                f"target {name!r}: resolved home_base {home_base!r} overlaps "
                f"the {label} path {protected_path!r}; keep job state, the "
                "storage root and the deploy directory outside mounted homes"
            )


_STRICT_V2_TARGET_KEYS = frozenset(set(_STRICT_TARGET_KEYS) | {"queues"})
_TARGET_V2_HINTS: dict[str, str] = {}


def _load_target_v2_canonical(
    name: str,
    value: dict,
    ssh: SSHConfig,
    *,
    pools: Mapping[str, "ResourcePoolPolicy"] | None,
    draft_defaults: "DraftDefaults | None" = None,
) -> TargetConfig:
    validate_target_name(name)
    if not isinstance(value, dict):
        raise ConfigError(f"[targets.{name}] must be a table")
    _reject_unknown_keys_hinted(
        value, _STRICT_V2_TARGET_KEYS, f"targets.{name}", _TARGET_V2_HINTS
    )
    target_cluster_id = None
    if "cluster_id" in value:
        target_cluster_id = validate_literal_name(
            value["cluster_id"], what="cluster id"
        )
    common = _load_target_common_fields(name, value)
    if common["provision_command"]:
        raise ConfigError(
            f"[targets.{name}] provision_command is not permitted on a canonical "
            "Slurm target; provisioning uses the shipped bundle instead"
        )
    native_access = common["native_access"]
    container = common["container"]
    if container is not None:
        for key, unsupported in (
            ("shm-size", container.shm_size_mib is not None),
            ("memory-swap", container.memory_swap_mib is not None),
            ("oom-score-adj", container.oom_score_adj is not None),
        ):
            if unsupported:
                raise ConfigError(
                    f"targets.{name}.container.{key} is not supported on a Slurm target"
                )
    home_base = common["home_base"]
    node = _load_node_config(name, value.get("node"))
    allocation = _load_allocation_config(name, value.get("allocation"))
    slurm_raw = value.get("slurm")
    slurm_base, sbatch_present, srun_present = _load_slurm_config_v2(
        name,
        slurm_raw,
        max_nodes=(
            allocation.max_nodes
            if allocation is not None and allocation.max_nodes is not None
            else None
        ),
    )
    if slurm_base is not None and slurm_base.cluster_id is not None:
        if target_cluster_id is not None:
            raise ConfigError(
                f"[targets.{name}] sets cluster id in both the target and slurm tables"
            )
        target_cluster_id = slurm_base.cluster_id
    bundle = common["bundle"]
    if not native_access:
        # Validate and normalize canonical deployment roots before queues and
        # policy are built; preview later reuses the same safe-path policy.
        if container is not None:
            if container.storage_root is not None:
                normalized_root = _validate_canonical_deployment_path(
                    container.storage_root,
                    f"targets.{name}.container storage-root",
                )
                _reject_bare_storage_root(
                    normalized_root,
                    f"targets.{name}.container storage-root",
                )
                container = replace(container, storage_root=normalized_root)
            if container.host_home is not None:
                normalized_host_home = _validate_canonical_host_home(
                    container.host_home,
                    f"targets.{name}.container.host_home",
                )
                container = replace(container, host_home=normalized_host_home)
        if not (
            container is None
            and _canonical_stub_bundle_allows_container_omission(
                stub_only=_raw_queues_are_discovery_stubs(
                    value.get("queues", {})
                ),
                bundle=bundle,
            )
        ):
            _require_canonical_slurm_container(name, container)
        if home_base is not None:
            home_base = _validate_canonical_deployment_path(
                home_base, f"targets.{name}.home_base"
            )
            common["home_base"] = home_base
        clean_home = _normalize_canonical_clean_home(
            common.get("clean_home"), f"targets.{name}.clean_home"
        )
        common["clean_home"] = clean_home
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
        target_root_mode=common["root_mode"],
        draft_defaults=draft_defaults,
    )
    _validate_canonical_layout_separation(
        name, container, home_base, bundle, queues
    )
    from .slurm_policy import QueueProfile

    has_runnable_queue = any(
        isinstance(queue, QueueProfile) for queue in queues.values()
    )
    if not native_access and has_runnable_queue and bundle is None:
        raise ConfigError(
            f"[targets.{name}] runnable canonical Slurm target requires a "
            f"[targets.{name}.bundle] block so managed submit/attach/stop use "
            "the split route/job helper; add bundle.source or limit the "
            "target to discovery-only stub queues"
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
    target_common = dict(common)
    target_common["container"] = container
    target_common["bundle"] = bundle
    target = TargetConfig(
        name=name,
        **target_common,
        node=node,
        allocation=allocation,
        slurm=slurm,
        environment_recipes=recipes,
    )
    from .slurm_policy import TargetSlurmPolicy, validate_target_policy

    policy = TargetSlurmPolicy(
        cluster_id=target_cluster_id,
        resource_pool=resource_pool,
        default_queue=slurm.default_queue,
        shared_queue=slurm.shared_queue,
        inspect=slurm.inspect,
        queues=queues,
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


def _validate_v2_non_slurm_layout(name: str, target: TargetConfig) -> TargetConfig:
    """Validate v2 non-Slurm container/bundle layout separation without changing
    the legacy non-Slurm field spellings (environments keep their historical
    expansion semantics).  Return the target with canonicalized deployment
    paths so stored configs match the loader's accepted spelling."""
    container = target.container
    normalized_container = container
    if container is not None:
        storage_root = container.storage_root
        if storage_root is not None:
            storage_root = _validate_canonical_host_home(
                storage_root,
                f"targets.{name}.container storage-root",
            )
            _reject_bare_storage_root(
                storage_root,
                f"targets.{name}.container storage-root",
            )
        host_home = container.host_home
        if host_home is not None:
            host_home = _validate_canonical_host_home(
                host_home,
                f"targets.{name}.container.host_home",
            )
        if (
            storage_root != container.storage_root
            or host_home != container.host_home
        ):
            normalized_container = replace(
                container, storage_root=storage_root, host_home=host_home
            )
    home_base = target.home_base
    if home_base is not None:
        home_base = _validate_canonical_host_home(
            home_base, f"targets.{name}.home_base"
        )
    if (
        normalized_container is not container
        or home_base != target.home_base
    ):
        target = replace(
            target,
            container=normalized_container,
            home_base=home_base,
        )
    _validate_canonical_layout_separation(
        name,
        normalized_container,
        home_base,
        target.bundle,
        {},
    )
    return target


def _load_targets_v2(
    raw: dict,
    ssh: SSHConfig,
    *,
    pools: Mapping[str, "ResourcePoolPolicy"],
    draft_defaults: "DraftDefaults | None" = None,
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
                name,
                value,
                ssh,
                pools=pools,
                draft_defaults=draft_defaults,
            )
            continue
        if _v2_has_unprofiled_slurm(value):
            raise ConfigError(
                f"[targets.{name}] unprofiled Slurm target is not supported; "
                f"configure canonical queues under [targets.{name}.queues]"
            )
        # Non-Slurm targets keep their runtime configuration and dotted
        # environment expansion; only exact access entries grant rights.
        target = _load_target(name, value, ssh)
        environments = _environment_tables(name, value)
        if environments and (target.bundle is None or target.container is None):
            raise ConfigError(
                f"target {name!r} environments require a [targets.{name}.container] "
                f"and a [targets.{name}.bundle] block"
            )
        base_target = (
            replace(target, login=name, idle_stop=0.0)
            if environments
            else target
        )
        base_target = _validate_v2_non_slurm_layout(name, base_target)
        targets[name] = base_target
        for full_name, table in environments.items():
            env_target = _load_environment(
                full_name, table, base_target, value, ssh
            )
            env_target = _validate_v2_non_slurm_layout(full_name, env_target)
            targets[full_name] = env_target
    _validate_pool_memberships(targets)
    _validate_pool_partitions(targets, pools)
    return targets


_V2_CLIENT_KEYS = frozenset(
    {
        "token",
        "token_hash",
        "label",
        "access",
        "resource_limits",
        "admin",
        "presets",
    }
)
_V2_CLIENT_HINTS: dict[str, str] = {}
_ACCESS_TARGET_V2_KEYS = frozenset(
    {"max-jobs", "shared-create", "queues", "environment-limits"}
)
_ACCESS_TARGET_V2_HINTS = {
    "max_jobs": "use 'max-jobs'",
    "shared_create": "use 'shared-create'",
    "environment_limits": "use 'environment-limits'",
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


def _validate_shared_create_v2(
    client_id: str,
    target_name: str,
    target_config: TargetConfig,
    policy: object,
    *,
    max_jobs: int,
    shared_create: bool,
    queues: Mapping[str, object],
) -> None:
    """Reject shared-create=true combinations that can never be granted.

    Runtime ``shared_create_granted`` requires a canonical Slurm target with a
    pinned shared queue, a runnable shared queue with a default environment,
    positive target/queue grants, ``shared-use = true`` and a named grant for
    the shared default environment.  Failing at config load keeps capabilities
    and runtime authorization consistent instead of silently advertising an
    unusable flag.
    """
    if not shared_create:
        return
    from .slurm_policy import QueueProfile, _effective_default_environment

    where = f"clients.{client_id}.access.{target_name}"
    if policy is None or target_config.slurm_policy is None:
        raise ConfigError(
            f"[{where}] shared-create = true requires a canonical Slurm target "
            f"with [targets.{target_name}.slurm] shared-queue"
        )
    if max_jobs <= 0:
        raise ConfigError(
            f"[{where}] shared-create = true requires positive max-jobs"
        )
    shared_queue = getattr(policy, "shared_queue", None)
    if shared_queue is None:
        raise ConfigError(
            f"[{where}] shared-create = true requires "
            f"[targets.{target_name}.slurm] shared-queue"
        )
    profile = getattr(policy, "queues", {}).get(shared_queue)
    if not isinstance(profile, QueueProfile):
        raise ConfigError(
            f"[{where}] shared-create = true requires shared-queue "
            f"{shared_queue!r} to be a runnable queue"
        )
    default_environment = _effective_default_environment(profile)
    if default_environment is None:
        raise ConfigError(
            f"[{where}] shared-create = true requires shared-queue "
            f"{shared_queue!r} to have a default environment"
        )
    entry = queues.get(shared_queue)
    if entry is None:
        raise ConfigError(
            f"[{where}] shared-create = true requires a queue grant for "
            f"shared-queue {shared_queue!r}"
        )
    if not getattr(entry, "shared_use", False):
        raise ConfigError(
            f"[{where}.queues.{shared_queue}] shared-create = true requires "
            "shared-use = true on the shared queue"
        )
    queue_max = getattr(entry, "max_jobs", None)
    if queue_max is not None and queue_max <= 0:
        raise ConfigError(
            f"[{where}.queues.{shared_queue}] shared-create = true requires "
            "a positive queue max-jobs"
        )
    if default_environment not in getattr(entry, "environments", ()):
        raise ConfigError(
            f"[{where}.queues.{shared_queue}] shared-create = true requires "
            "a named environment grant for the shared default environment "
            f"{default_environment!r}"
        )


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
        _validate_shared_create_v2(
            client_id,
            target_name,
            target_config,
            policy,
            max_jobs=max_jobs,
            shared_create=shared_create,
            queues=queues,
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


def _effective_admin_access_v2(
    targets: Mapping[str, TargetConfig],
) -> Mapping[str, "TargetAccess"]:
    """Build the full target/queue access tree granted to an explicit admin.

    Admin identity grants every configured target, every runnable queue and
    all of its environments with permissive private-job slots. Test,
    association and shared-use grants are added only where the target policy
    supports them; shared-create is enabled only when the target's pinned
    shared queue/default environment can satisfy the normal invariants.
    Client-level environment ceilings are intentionally left empty so admin
    is not narrowed by explicit access entries. Site/pool caps still apply.
    """
    from .slurm_policy import (
        QueueAccess,
        QueueProfile,
        StubQueue,
        TargetAccess,
        _effective_default_environment,
    )

    result: dict[str, TargetAccess] = {}
    for target_name, target_config in targets.items():
        policy = target_config.slurm_policy
        queues: dict[str, QueueAccess] = {}
        inspect_associations = bool(
            policy is not None
            and policy.inspect is not None
            and "own-associations" in policy.inspect.fields
        )
        if policy is not None:
            for alias, profile in policy.queues.items():
                is_stub = isinstance(profile, StubQueue)
                environments = (
                    frozenset() if is_stub else frozenset(profile.environments)
                )
                queue_max = MAX_POLICY_COUNT if not is_stub else None
                shared_use = bool(not is_stub and environments)
                queues[alias] = QueueAccess(
                    environments=environments,
                    max_jobs=queue_max,
                    test=profile.test is not None,
                    associations=inspect_associations,
                    shared_use=shared_use,
                )
        shared_create = False
        if policy is not None and policy.shared_queue is not None:
            shared_alias = policy.shared_queue
            profile = policy.queues.get(shared_alias)
            entry = queues.get(shared_alias)
            if (
                isinstance(profile, QueueProfile)
                and entry is not None
                and entry.shared_use
                and entry.max_jobs is not None
                and entry.max_jobs > 0
            ):
                default_environment = _effective_default_environment(profile)
                if (
                    default_environment is not None
                    and default_environment in entry.environments
                ):
                    shared_create = True
        result[target_name] = TargetAccess(
            max_jobs=MAX_POLICY_COUNT,
            shared_create=shared_create,
            queues=MappingProxyType(queues),
            environment_limits=MappingProxyType({}),
        )
    return MappingProxyType(result)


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
            value, _V2_CLIENT_KEYS, f"clients.{client_id}", _V2_CLIENT_HINTS
        )
        token_hash = value.get("token_hash")
        token = value.get("token")
        if token_hash is not None and not isinstance(token_hash, str):
            raise ConfigError(
                f"clients.{client_id}.token_hash must be a string"
            )
        if token is not None and not isinstance(token, str):
            raise ConfigError(f"clients.{client_id}.token must be a string")
        if token_hash is None and token is None:
            token_hash = external_hashes.get(client_id)
        if token_hash is None and token is not None:
            from .auth import hash_token

            token_hash = hash_token(token)
        if token_hash is None:
            raise ConfigError(
                f"[clients.{client_id}] needs token_hash, token, or an entry in the tokens file"
            )
        if not isinstance(token_hash, str) or not _TOKEN_HASH_RE.fullmatch(
            token_hash
        ):
            raise ConfigError(
                f"[clients.{client_id}] token_hash must be 'sha256:' followed "
                "by 64 lowercase hex characters"
            )
        if "access" not in value:
            raise ConfigError(
                f"[clients.{client_id}] config v2 requires an 'access' table "
                "listing target grants"
            )
        access = _load_client_access_v2(client_id, value.get("access"), targets)
        resource_limits = _load_client_resource_limits(
            client_id, value.get("resource_limits"), pools
        )
        admin = value.get("admin", False)
        if type(admin) is not bool:
            raise ConfigError(
                f"[clients.{client_id}] admin must be true or false"
            )
        validate_client_identity(client_id, admin)
        # Explicit admin is a full-access policy: it ignores client-specific
        # access entries and resource ceilings, while preserving config
        # validation above and site/pool caps at runtime.
        effective_access = (
            _effective_admin_access_v2(targets) if admin else access
        )
        effective_resource_limits = (
            MappingProxyType({}) if admin else resource_limits
        )

        def _target_ceiling(
            target: str, _access: Mapping[str, object] = effective_access
        ) -> int:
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
            target_access=effective_access,
            effective_target_max_jobs=_target_ceiling,
        )
        label = value.get("label")
        if label is not None and not isinstance(label, str):
            raise ConfigError(f"clients.{client_id}.label must be a string")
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
            label=label,
            slurm_policy=ClientSlurmPolicy(
                resource_limits=effective_resource_limits,
                access=effective_access,
            ),
            admin=admin,
            config_version=CONFIG_VERSION_V2,
            preset_grants=preset_grants,
        )
    return clients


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
            f"'{CONFIG_VERSION_KEY} = 2' is required in the entry config file"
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
        raw, _STRICT_ROOT_KEYS | {CONFIG_VERSION_KEY}, "root"
    )

    server = _load_server_config(raw)
    ssh = _load_ssh_config(raw)
    sessions = _load_sessions_config(raw)
    pools = _load_resource_pools(raw.get("resource_pools"))
    draft_defaults = _load_draft_defaults(raw.get("drafts"))
    pagination = _load_pagination(raw.get("pagination"))
    targets = _load_targets_v2(
        raw, ssh, pools=pools, draft_defaults=draft_defaults
    )
    real_target_names = (
        frozenset(_v2_configured_names(raw)) | frozenset(targets)
        if "presets" in raw
        else frozenset()
    )
    preset_definitions = _load_preset_definitions_v2(
        raw, real_target_names=real_target_names
    )

    auth_token_file = _load_auth_config(raw)
    token_path = token_file or auth_token_file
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
        if explicit_token or Path(token_path).exists():
            external_hashes = _token_hashes_from_file_table(load_tokens(token_path))
        else:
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
    """Parse a gateway configuration table; ``config-version = 2`` is required."""
    if not isinstance(raw, dict):
        raise ConfigError("configuration root must be a table")
    return _parse_config_v2(
        raw,
        config_path=config_path,
        token_file=token_file,
        include_paths=include_paths,
    )

def load_tokens(path: str | Path) -> dict[str, str]:
    """Load the ``[tokens]`` table keyed by client id (plaintext or hash)."""

    path = Path(path)
    try:
        with path.open("rb") as handle:
            raw = tomllib.load(handle)
    except FileNotFoundError as exc:
        raise ConfigError(f"token file not found: {path}") from exc
    except OSError as exc:
        raise ConfigError(f"{path}: cannot read token file: {exc}") from exc
    except (tomllib.TOMLDecodeError, UnicodeDecodeError) as exc:
        raise ConfigError(f"{path}: malformed token file: {exc}") from exc
    wrapped = raw.get("tokens")
    table = wrapped if isinstance(wrapped, dict) else raw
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

    entry_path = Path(config.config_path)
    with _config_file_lock(entry_path):
        raw, _, sources = _load_toml_files(entry_path)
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


def write_target_enabled(config: GatewayConfig, name: str, enabled: bool) -> None:
    """Write the ``enabled`` key of a target or environment to its TOML file.

    The key replaces the one already set, or joins the settings of the target
    when a single file declares them.  Nothing is written unless the files still
    match ``config`` and the result is a valid configuration.
    """
    target = config.targets.get(name)
    if target is None:
        raise ConfigError(f"unknown target {name!r}")
    if not config.config_path:
        raise ConfigError("no config path recorded; cannot save the target state")
    base = target.environment_of
    keys: tuple[str, ...] = ("targets", name)
    if base is not None:
        keys = ("targets", base, "environments", name[len(base) + 1 :])
    entry_path = Path(config.config_path)
    with _config_file_lock(entry_path):
        raw, _, sources = _load_toml_files(entry_path)
        if raw != config.raw:
            raise ConfigError(
                "the configuration files changed since they were loaded; reload and retry"
            )
        switch = sources.get(keys + ("enabled",))
        files = {switch.resolve()} if switch is not None else {
            source.resolve()
            for leaf, source in sources.items()
            if leaf[: len(keys)] == keys and len(leaf) <= len(keys) + 1
        }
        if len(files) != 1:
            raise ConfigError(
                f"the settings of target {name!r} are not in one file; add "
                f"'enabled = {str(target.enabled).lower()}' to the file that "
                "should hold the switch, reload and retry"
            )
        path = files.pop()
        original = path.read_bytes()
        document = tomlkit.parse(original.decode())
        _table_at(document, keys)["enabled"] = enabled
        updated = document.as_string()
        expected = tomllib.loads(original.decode())
        _table_at(expected, keys)["enabled"] = enabled
        if tomllib.loads(updated) != expected or path.read_bytes() != original:
            raise ConfigError(f"cannot safely update target {name!r} in {path}")
        _table_at(raw, keys)["enabled"] = enabled
        parse_config(
            raw,
            config_path=config.config_path,
            token_file=config.token_file,
            include_paths=config.include_paths,
        )
        _atomic_write(path, updated, mode=path.stat().st_mode & 0o777)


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


_ROOT_INCLUDE_KEY_RE = re.compile(
    r'''^(\s*)(?:include|"include"|'include')\s*='''
)


def _quote_run_end(text: str, cursor: int, quote: str, limit: int | None = None) -> int:
    """Return the end index of a run of ``quote`` characters at ``cursor``."""
    bound = len(text) if limit is None else limit
    while cursor < bound and text[cursor] == quote:
        cursor += 1
    return cursor


def _find_root_include_line(lines: list[str]) -> int | None:
    """Locate a root-level ``include`` key before the first table header.

    Root keys may be indented and spelled as bare, basic-quoted or
    literal-quoted TOML keys.  Multiline string values are skipped so their
    contents cannot be mistaken for a key or table header.
    """
    multiline: str | None = None
    for index, line in enumerate(lines):
        if multiline is None:
            stripped = line.lstrip()
            if stripped and not stripped.startswith("#"):
                if stripped.startswith("["):
                    return None
                if _ROOT_INCLUDE_KEY_RE.match(line):
                    return index
        cursor = 0
        basic = literal = False
        while cursor < len(line):
            char = line[cursor]
            if multiline == "basic":
                if char == "\\":
                    cursor += 2
                    continue
                if char == '"':
                    run_end = _quote_run_end(line, cursor, '"')
                    if run_end - cursor >= 3:
                        multiline = None
                    cursor = run_end
                    continue
                cursor += 1
                continue
            if multiline == "literal":
                if char == "'":
                    run_end = _quote_run_end(line, cursor, "'")
                    if run_end - cursor >= 3:
                        multiline = None
                    cursor = run_end
                    continue
                cursor += 1
                continue
            if basic:
                if char == "\\":
                    cursor += 2
                    continue
                if char == '"':
                    basic = False
                cursor += 1
                continue
            if literal:
                if char == "'":
                    literal = False
                cursor += 1
                continue
            if char == "#":
                break
            if char == '"':
                if line.startswith('"""', cursor):
                    multiline = "basic"
                    cursor += 3
                    continue
                basic = True
                cursor += 1
                continue
            if char == "'":
                if line.startswith("'''", cursor):
                    multiline = "literal"
                    cursor += 3
                    continue
                literal = True
                cursor += 1
                continue
            cursor += 1
    return None


def _find_include_array_close(
    lines: list[str], start: int, path: Path
) -> tuple[int, int]:
    """Return the (line, column) of the closing ``]`` of the include array."""
    depth = 0
    seen_open = False
    basic = literal = False
    basic3 = literal3 = False
    for index in range(start, len(lines)):
        line = lines[index]
        cursor = line.find("=") + 1 if index == start else 0
        while cursor < len(line):
            char = line[cursor]
            if basic3:
                if char == "\\":
                    cursor += 2
                    continue
                if char == '"':
                    run_end = _quote_run_end(line, cursor, '"')
                    if run_end - cursor >= 3:
                        basic3 = False
                    cursor = run_end
                    continue
                cursor += 1
                continue
            if literal3:
                if char == "'":
                    run_end = _quote_run_end(line, cursor, "'")
                    if run_end - cursor >= 3:
                        literal3 = False
                    cursor = run_end
                    continue
                cursor += 1
                continue
            if basic:
                if char == "\\":
                    cursor += 2
                    continue
                if char == '"':
                    basic = False
                cursor += 1
                continue
            if literal:
                if char == "'":
                    literal = False
                cursor += 1
                continue
            if char == "#":
                break
            if line.startswith('"""', cursor):
                basic3 = True
                cursor += 3
                continue
            if line.startswith("'''", cursor):
                literal3 = True
                cursor += 3
                continue
            if char == '"':
                basic = True
            elif char == "'":
                literal = True
            elif char == "[":
                depth += 1
                seen_open = True
            elif char == "]":
                depth -= 1
                if seen_open and depth == 0:
                    return index, cursor
            cursor += 1
    raise ConfigError(f"{path}: unterminated include array")


def _ensure_include_trailing_comma(text: str, path: Path) -> str:
    """Return ``text`` with a comma after the last root include element.

    ``tomlkit`` appends after trailing standalone comment trivia without adding
    the separator required by TOML when the original last element had no
    trailing comma.  Inserting that comma into the source before parsing keeps
    comments in place and lets the TOML-aware edit produce a valid array.
    """
    lines = text.splitlines(keepends=True)
    start = _find_root_include_line(lines)
    if start is None:
        return text
    close_line, close_col = _find_include_array_close(lines, start, path)
    offsets: list[int] = []
    total = 0
    for line in lines:
        offsets.append(total)
        total += len(line)
    begin = offsets[start] + lines[start].find("=") + 1
    end = offsets[close_line] + close_col
    basic = literal = basic3 = literal3 = False
    last_index: int | None = None
    last_char: str | None = None
    cursor = begin
    while cursor < end:
        char = text[cursor]
        if basic3:
            if char == "\\":
                cursor += 2
                last_index, last_char = cursor - 1, text[cursor - 1]
                continue
            if char == '"':
                run_end = _quote_run_end(text, cursor, '"', end)
                if run_end - cursor >= 3:
                    basic3 = False
                last_index, last_char = run_end - 1, '"'
                cursor = run_end
                continue
            last_index, last_char = cursor, char
            cursor += 1
            continue
        if literal3:
            if char == "'":
                run_end = _quote_run_end(text, cursor, "'", end)
                if run_end - cursor >= 3:
                    literal3 = False
                last_index, last_char = run_end - 1, "'"
                cursor = run_end
                continue
            last_index, last_char = cursor, char
            cursor += 1
            continue
        if basic:
            if char == "\\":
                cursor += 2
                last_index, last_char = cursor - 1, text[cursor - 1]
                continue
            if char == '"':
                basic = False
            last_index, last_char = cursor, char
            cursor += 1
            continue
        if literal:
            if char == "'":
                literal = False
            last_index, last_char = cursor, char
            cursor += 1
            continue
        if char == "#":
            newline = text.find("\n", cursor, end)
            if newline == -1:
                break
            cursor = newline + 1
            continue
        if text.startswith('"""', cursor):
            basic3 = True
            last_index, last_char = cursor + 2, '"'
            cursor += 3
            continue
        if text.startswith("'''", cursor):
            literal3 = True
            last_index, last_char = cursor + 2, "'"
            cursor += 3
            continue
        if char == '"':
            basic = True
            last_index, last_char = cursor, char
            cursor += 1
            continue
        if char == "'":
            literal = True
            last_index, last_char = cursor, char
            cursor += 1
            continue
        if char in " \t\r\n":
            cursor += 1
            continue
        last_index, last_char = cursor, char
        cursor += 1
    if last_index is None or last_char == ",":
        return text
    if last_char not in ('"', "'"):
        return text
    return text[: last_index + 1] + "," + text[last_index + 1 :]


def append_include(config_path: str | Path, include_entry: str) -> None:
    """Add one path to the top-level ``include`` list, preserving the file.

    The edit uses ``tomlkit`` so valid non-canonical arrays (multiline arrays
    without a trailing comma, quoted keys, indented keys and trailing comments)
    are updated without producing duplicate keys or malformed TOML.  An entry
    already present is a no-op, so callers can retry safely.  The rewritten
    text is parsed and compared before publication, the file is re-validated
    after the write and reverted on failure.
    """
    path = Path(config_path)
    with _config_file_lock(path):
        original = path.read_text()
        try:
            with path.open("rb") as handle:
                raw = tomllib.load(handle)
        except tomllib.TOMLDecodeError as exc:
            raise ConfigError(f"{path}: malformed TOML: {exc}") from exc
        current = raw.get("include", [])
        if not isinstance(current, list) or not all(isinstance(e, str) for e in current):
            raise ConfigError(f"{path}: 'include' must be a list of file path strings")
        if include_entry in current:
            return

        prepared = original
        if current:
            prepared = _ensure_include_trailing_comma(original, path)
        try:
            document = tomlkit.parse(prepared)
        except Exception as exc:
            raise ConfigError(f"{path}: malformed TOML: {exc}") from exc
        try:
            if "include" in raw:
                document["include"].append(include_entry)
            else:
                document["include"] = [include_entry]
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise ConfigError(f"{path}: could not update root include array") from exc
        updated = document.as_string()

        expected = dict(raw)
        expected["include"] = [*current, include_entry]
        try:
            reparsed = tomllib.loads(updated)
        except tomllib.TOMLDecodeError as exc:
            raise ConfigError(f"{path}: cannot safely append include: {exc}") from exc
        if reparsed != expected:
            raise ConfigError(f"{path}: cannot safely append include")
        if path.read_text() != original:
            raise ConfigError(f"{path}: configuration changed while appending include")

        mode = path.stat().st_mode & 0o777
        _atomic_write(path, updated, mode=mode)
        try:
            load_config(path, token_file=None)
        except Exception:
            _atomic_write(path, original, mode=mode)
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


def _render_resource_limits_inline(limits: Mapping[str, int]) -> str:
    """Render one resource-limit table inline with zero memory quoted.

    Zero ``max-total-memory`` is an explicit deny dimension and is emitted as
    the quoted string ``"0"``; positive limits keep the integer MiB form used
    by the client-append writers.
    """
    rendered = {
        key: ("0" if key == "max-total-memory" and value == 0 else value)
        for key, value in sorted(limits.items())
    }
    return _toml_inline(rendered)


def _render_resource_limits_table(
    resource_limits: Mapping[str, object] | None,
) -> list[str]:
    """Render the optional client-pool ``resource_limits`` inline table."""
    if resource_limits is None:
        return []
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
            if dim not in _RESOURCE_LIMIT_DIMS:
                raise ConfigError(
                    f"resource_limits[{pool!r}] has unsupported dimension {dim!r}"
                )
            where = f"resource_limits[{pool!r}][{dim!r}]"
            if dim == "max-total-memory":
                inner[dim] = parse_limit_memory_mib(limit, where=where)
            else:
                inner[dim] = _validate_positive_int(
                    limit, where, allow_zero=True
                )
        normalized_rl[pool] = inner
    if not normalized_rl:
        return []
    rendered = ", ".join(
        f"{_toml_quote(p)} = {_render_resource_limits_inline(v)}"
        for p, v in sorted(normalized_rl.items())
    )
    return [f"resource_limits = {{ {rendered} }}"]


_TOML_BARE_KEY_RE = re.compile(r"^[A-Za-z0-9_-]+$")


def _toml_key_path(parts: tuple[str, ...]) -> str:
    return ".".join(
        part if _TOML_BARE_KEY_RE.fullmatch(part) else _toml_quote(part)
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
    token_file: str | Path | None = None,
    presets: Mapping[str, Mapping[str, object]] | None = None,
) -> None:
    normalized = _normalize_v2_access_parameter(access)
    preset_lines = _render_client_preset_blocks(client_id, presets)
    lines = ["", f"[{_toml_key_path(('clients', client_id))}]"]
    if label:
        lines.append(f"label = {_toml_quote(str(label))}")
    lines.extend(_render_resource_limits_table(resource_limits))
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
    mode = path.stat().st_mode & 0o777
    _atomic_write(path, existing + block, mode=mode)
    try:
        load_config(path, token_file=token_file)
    except Exception:
        # Restore on every validation failure (including malformed/missing
        # token files) so a bad append cannot leave a broken config behind.
        _atomic_write(path, existing, mode=mode)
        raise


def append_client(
    config_path: str | Path,
    client_id: str,
    *,
    access: Mapping[str, object],
    label: str | None = None,
    resource_limits: Mapping[str, object] | None = None,
    token_file: str | Path | None = None,
    presets: Mapping[str, Mapping[str, object]] | None = None,
) -> None:
    """Append a config v2 ``[clients.<id>]`` block, then re-validate it.

    The block is only ever *appended*; existing content (including operator
    comments) and the file mode are preserved.  The whole file (merged across
    its include chain) is re-parsed afterwards, and the caller should only rely
    on it once that validation passes.  A duplicate client id is refused.

    The caller writes the explicit ``access`` grant tree; optional pool
    ``resource_limits`` and strict ``[clients.<id>.presets.<alias>]`` grant
    tables (only ``max-jobs``) follow the client table.  The post-write reload
    validates every reference and restores the original file on error.
    ``token_file`` overrides the config's ``[auth] token_file`` and the
    default token file location during that validation.

    Enrollment approval appends clients without an ``admin`` key; the appended
    client therefore loads with ``admin = false`` even for broad access.  Only a
    reviewed local configuration edit can create an administrator.
    """
    validate_target_name(client_id)
    validate_client_identity(client_id, False)
    path = Path(config_path)
    with _config_file_lock(path):
        merged, _, _ = _load_toml_files(path)
        version = merged.get(CONFIG_VERSION_KEY)
        if type(version) is not int or version != CONFIG_VERSION_V2:
            raise ConfigError(
                f"append_client requires '{CONFIG_VERSION_KEY} = 2' in the entry "
                "config file"
            )
        if client_id in merged.get("clients", {}):
            raise ConfigError(f"client {client_id!r} already exists in {path}")
        _append_client_v2(
            path,
            client_id,
            label,
            access,
            resource_limits,
            token_file=token_file,
            presets=presets,
        )

def append_token_hash(
    token_path: str | Path, client_id: str, token: str, *, create: bool = True
) -> None:
    """Append ``client_id = sha256:<hash>`` under ``[tokens]`` atomically.

    If the file does not exist it is created (chmod 600); an existing file keeps
    its current mode.  An existing entry for the same client id is replaced in
    place so rotation is idempotent.  The token file is parsed TOML-aware, so
    non-canonical key/header quoting and whitespace are preserved and never
    duplicated.  The updated text is re-parsed and compared with the expected
    table before publication.
    """
    from .auth import hash_token

    validate_target_name(client_id)
    path = Path(token_path)
    digest = hash_token(token)
    entry = f"{_toml_quote(client_id)} = {_toml_quote(digest)}"

    if not path.exists() and not create:
        raise ConfigError(f"token file not found: {path}")
    if create and not path.exists():
        path.parent.mkdir(parents=True, exist_ok=True)
    with _config_file_lock(path):
        if not path.exists():
            if not create:
                raise ConfigError(f"token file not found: {path}")
            text = f"[tokens]\n{entry}\n"
            try:
                parsed_new = tomllib.loads(text)
            except tomllib.TOMLDecodeError as exc:
                raise ConfigError(f"{path}: cannot render token file: {exc}") from exc
            if parsed_new != {"tokens": {client_id: digest}}:
                raise ConfigError(f"{path}: cannot safely render token file")
            _atomic_write(path, text, mode=0o600)
            return

        try:
            original = path.read_text()
            raw = tomllib.loads(original)
        except (tomllib.TOMLDecodeError, UnicodeDecodeError) as exc:
            raise ConfigError(f"{path}: malformed token file: {exc}") from exc
        if isinstance(raw.get("tokens"), dict):
            has_tokens_table = True
            target_raw = raw["tokens"]
        else:
            has_tokens_table = False
            target_raw = raw

        try:
            document = tomlkit.parse(original)
        except Exception as exc:
            raise ConfigError(f"{path}: malformed token file: {exc}") from exc
        if has_tokens_table:
            table = document["tokens"]
        elif raw:
            table = document
        else:
            has_tokens_table = True
            table = tomlkit.table()
            document["tokens"] = table
        table[client_id] = digest
        updated = document.as_string()

        if has_tokens_table:
            expected = {**raw, "tokens": {**target_raw, client_id: digest}}
        else:
            expected = {**raw, client_id: digest}
        try:
            reparsed = tomllib.loads(updated)
        except tomllib.TOMLDecodeError as exc:
            raise ConfigError(
                f"{path}: cannot safely update token file: {exc}"
            ) from exc
        if reparsed != expected:
            raise ConfigError(f"{path}: cannot safely update token file")
        if path.read_text() != original:
            raise ConfigError(f"{path}: token file changed during update")
        mode = path.stat().st_mode & 0o777
        _atomic_write(path, updated, mode=mode)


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
