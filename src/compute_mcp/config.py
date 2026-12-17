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
from pathlib import Path

import tomlkit

TARGET_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")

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
    Each stage independently carries its manual options and its mapping."""

    sbatch: SlurmStageConfig
    srun: SlurmStageConfig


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
    and ``None`` leaves the helper's default.  ``docker_args`` are further
    ``docker create`` flags, checked by :mod:`compute_mcp.docker_args`.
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
    docker_args: tuple[str, ...] = ()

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


def _validate_slurm_mapping(mapping: dict, stage: str, options: dict, target: str) -> None:
    """Validate a stage mapping against the bounded vocabulary.

    ``cpus-per-node -> cpus-per-task`` additionally requires the stage's manual
    options to declare exactly one task per node (``ntasks-per-node = 1`` or
    ``ntasks = 1``); a mismatched task layout is an error, not a silent
    translation.
    """
    where = f"targets.{target}.slurm.{stage}-map"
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
                    f"(or ntasks = 1) in [targets.{target}.slurm.{stage}] "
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


def _parse_account(raw: object, name: str, stage: str) -> str | None:
    """Validate the optional per-stage scheduler account.

    ``None`` and an empty/whitespace-only string mean "omit ``--account``" and
    normalize to ``None``.  A non-string (int, bool, list, ...) is an error, as
    is a string containing whitespace, a newline, a carriage return or a NUL;
    those would inject into the rendered argument list.  A valid string is
    returned verbatim.
    """
    where = f"targets.{name}.slurm.{stage}.account"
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
    if options is None and mapping_raw is None:
        return None
    if options is not None and not isinstance(options, dict):
        raise ConfigError(f"[targets.{name}.slurm.{stage}] must be a table")
    manual = dict(options or {})
    nested_raw = manual.pop("mapping", None)
    if nested_raw is not None and not isinstance(nested_raw, dict):
        raise ConfigError(
            f"[targets.{name}.slurm.{stage}.mapping] must be a table"
        )
    if mapping_raw is not None and not isinstance(mapping_raw, dict):
        raise ConfigError(f"[targets.{name}.slurm.{stage}-map] must be a table")
    legacy = {str(k): v for k, v in (mapping_raw or {}).items()}
    nested = {str(k): v for k, v in (nested_raw or {}).items()}
    for key in sorted(set(legacy) & set(nested)):
        if legacy[key] != nested[key]:
            raise ConfigError(
                f"targets.{name}.slurm.{stage}: mapping key {key!r} is defined "
                f"by both [{stage}-map] ({legacy[key]!r}) and [{stage}.mapping] "
                f"({nested[key]!r}) with different values"
            )
    # Legacy wins on identical keys; the nested table only fills gaps.
    mapping = {**nested, **legacy}
    account = _parse_account(manual.pop("account", None), name, stage)
    _validate_slurm_mapping(mapping, stage, manual, name)
    return SlurmStageConfig(
        options=manual,
        mapping=mapping,
        account=account,
    )


def _load_slurm_config(name: str, value: dict | None) -> SlurmConfig | None:
    """Split the per-target ``[slurm]`` table into sbatch/srun stages.

    The accepted TOML uses nested tables::

        [targets.X.slurm.sbatch]          # manual submission options
        [targets.X.slurm.sbatch.mapping]  # nested calculated-value mapping
        [targets.X.slurm.sbatch-map]      # legacy mapping spelling (still valid)
        [targets.X.slurm.srun]            # manual job-step options
        [targets.X.slurm.srun.mapping]    # nested calculated-value mapping
        [targets.X.slurm.srun-map]        # legacy mapping spelling (still valid)

    After ``tomllib`` the parsed dict has exactly the keys ``sbatch``,
    ``sbatch-map``, ``srun``, ``srun-map`` (each a dict); the nested ``mapping``
    table lives *inside* ``sbatch``/``srun`` and is recognized as a reserved
    key.  Both mapping spellings normalize to the same ``SlurmStageConfig``.
    Each stage is independent: nothing is copied between them, so T2/T3 can
    decide per-stage whether to emit any resource arguments.
    """
    if value is None:
        return None
    key = f"[targets.{name}.slurm]"
    if not isinstance(value, dict):
        raise ConfigError(f"{key} must be a table")
    known = {"sbatch", "sbatch-map", "srun", "srun-map"}
    unknown = sorted(set(value) - known)
    if unknown:
        raise ConfigError(f"{key} has unknown key(s): {', '.join(unknown)}")
    for sub_name, sub in value.items():
        if not isinstance(sub, dict):
            raise ConfigError(f"[{key}.{sub_name}] must be a table")
    sbatch_stage = _load_slurm_stage(
        name, "sbatch", value.get("sbatch"), value.get("sbatch-map")
    )
    srun_stage = _load_slurm_stage(
        name, "srun", value.get("srun"), value.get("srun-map")
    )
    if sbatch_stage is None and srun_stage is None:
        # An empty `[slurm]` table is equivalent to no slurm block at all.
        return None
    return SlurmConfig(
        sbatch=sbatch_stage or SlurmStageConfig(),
        srun=srun_stage or SlurmStageConfig(),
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
            "docker-args",
        }
    )
    if unknown:
        raise ConfigError(f"{key} has unknown key(s): {', '.join(unknown)}")
    runtime = value.get("runtime")
    if runtime is None:
        raise ConfigError(f"{key} requires 'runtime'")
    from .docker_args import parse_docker_args  # docker_args imports this module

    memory_mib = _container_memory(key, runtime, value.get("memory"))
    return ContainerConfig(
        runtime=runtime,
        storage_root=value.get("storage-root"),
        image=value.get("image"),
        gpus=tuple(value.get("gpus", ())),
        host_home=value.get("host-home"),
        sandbox=bool(value.get("sandbox", False)),
        build_location=value.get("build-location", "login"),
        cpus=_container_cpus(key, runtime, value.get("cpus")),
        memory_mib=memory_mib,
        docker_args=parse_docker_args(key, runtime, value.get("docker-args"), memory_mib),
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
    # Named sets of further sbatch options a job may pick (``profile``): each
    # value is that profile's options, ``account`` included.  They are laid
    # over ``slurm.sbatch`` for that job only; see :func:`with_job_profile`.
    job_profiles: dict[str, dict[str, object]] = field(default_factory=dict, hash=False)

    @property
    def environment_of(self) -> str | None:
        """The target that declares this environment, None for a plain target."""
        return self.login if self.login != self.name else None

    def __post_init__(self) -> None:
        for name in ("client_public_key", "agent_path"):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, str) or not value.strip()):
                raise ConfigError(f"target {self.name!r} {name} must be a non-empty string")
        if self.container is not None and self.container.docker_args and self.slurm:
            raise ConfigError(
                f"target {self.name!r} container docker-args cannot be used with "
                "Slurm: like cpus and memory they apply only to a container outside "
                "Slurm, where no allocation decides the resources"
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


def _load_target(name: str, value: dict, ssh: SSHConfig) -> TargetConfig:
    validate_target_name(name)
    if not isinstance(value, dict):
        raise ConfigError(f"[targets.{name}] must be a table")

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
        node=_load_node_config(name, value.get("node")),
        allocation=_load_allocation_config(name, value.get("allocation")),
        slurm=_load_slurm_config(name, value.get("slurm")),
        container=_load_container_config(name, value.get("container")),
        bundle=_load_bundle_config(name, value.get("bundle")),
        root_mode=value.get("root_mode", value.get("root-mode", "fakeroot")),
        clean_home=value.get("clean_home", value.get("clean-home")),
        home_base=value.get("home_base", value.get("home-base")),
        job_profiles=_load_job_profiles(
            name, value.get("job-profiles"), value.get("slurm")
        ),
    )
    for profile in target.job_profiles:
        with_job_profile(target, profile)  # refuses what the job would refuse
    return target


def _load_job_profiles(
    name: str, value: object, slurm_raw: object
) -> dict[str, dict[str, object]]:
    """Parse ``[targets.<name>.job-profiles.<profile>]``.

    Each profile is a table of sbatch options in the spelling of
    ``[slurm.sbatch]`` (``account`` included).  A job that names the profile
    gets the target's sbatch options with these laid over them; the srun
    stage, the mapping, ``[node]`` and ``[allocation]`` stay the target's.  A
    profile needs a ``[slurm]`` block: it only changes Slurm jobs.
    """
    if value is None:
        return {}
    where = f"[targets.{name}.job-profiles]"
    if not isinstance(value, dict):
        raise ConfigError(f"{where} must be a table")
    if value and not slurm_raw:
        raise ConfigError(
            f"{where} needs a [targets.{name}.slurm] block: job profiles only "
            "change Slurm jobs"
        )
    profiles: dict[str, dict[str, object]] = {}
    for profile, options in value.items():
        if not isinstance(profile, str) or not TARGET_NAME_RE.match(profile):
            raise ConfigError(f"{where}: invalid profile name {profile!r}")
        if not isinstance(options, dict):
            raise ConfigError(f"[targets.{name}.job-profiles.{profile}] must be a table")
        for key, option in options.items():
            if key == "mapping" or isinstance(option, dict):
                raise ConfigError(
                    f"[targets.{name}.job-profiles.{profile}]: {key!r} must be an "
                    "sbatch option (a value or a list), not a table; mappings "
                    "stay in [slurm.sbatch.mapping]"
                )
        _parse_account(options.get("account"), name, f"job-profiles.{profile}")
        profiles[profile] = dict(options)
    return profiles


def with_job_profile(target: "TargetConfig", profile: str | None) -> "TargetConfig":
    """The target as a job that picks ``profile`` sees it.

    The profile's options are laid over ``slurm.sbatch``: a key it sets wins,
    every other option stays, and its ``account`` replaces the stage's.  No
    profile returns the target unchanged.  An unknown name raises
    :class:`ConfigError` naming the profiles there are.
    """
    if profile is None:
        return target
    options = target.job_profiles.get(profile) if isinstance(profile, str) else None
    if options is None or target.slurm is None:
        known = ", ".join(sorted(target.job_profiles)) or "none"
        raise ConfigError(
            f"target {target.name!r} has no job profile {profile!r} "
            f"(job profiles: {known})"
        )
    stage = target.slurm.sbatch
    manual = dict(options)
    account = _parse_account(manual.pop("account", None), target.name, "sbatch")
    merged = SlurmStageConfig(
        options={**stage.options, **manual},
        mapping=dict(stage.mapping),
        account=account if account is not None else stage.account,
    )
    _validate_slurm_mapping(
        merged.mapping, "sbatch", merged.options, f"{target.name} (job profile {profile!r})"
    )
    return replace(target, slurm=replace(target.slurm, sbatch=merged))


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
        "docker-args",
    }
)
_ENVIRONMENT_TARGET_KEYS = frozenset(
    {"auto_connect", "host_key_sha256", "idle_stop", "job-profiles", "node_info"}
)
# What an environment must not inherit: the commands and the key pin belong to
# the target's own container, and a shared host home would join what the
# environments separate.
_NOT_INHERITED = frozenset(
    {
        "environments",
        "job-profiles",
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
    name: str, table: dict, base: TargetConfig, base_raw: dict, ssh: SSHConfig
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
        _load_target(name, raw, ssh),
        login=base.name,
        idle_stop=_float(raw.get("idle_stop"), f"{where} idle_stop", 0.0),
    )


def _load_targets(raw: dict, ssh: SSHConfig) -> dict[str, TargetConfig]:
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
        target = _load_target(name, value, ssh)
        environments = _environment_tables(name, value)
        if environments and (target.bundle is None or target.container is None):
            raise ConfigError(
                f"target {name!r} environments require a [targets.{name}.container] "
                f"and a [targets.{name}.bundle] block"
            )
        targets[name] = replace(target, login=name) if environments else target
        for full_name, table in environments.items():
            targets[full_name] = _load_environment(
                full_name, table, target, value, ssh
            )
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


def _load_clients(
    raw: dict,
    targets: dict[str, TargetConfig],
    external_hashes: dict[str, str] | None = None,
) -> dict[str, ClientConfig]:
    external_hashes = external_hashes or {}
    clients: dict[str, ClientConfig] = {}
    # ``sha256:...`` -> first client id that claimed it.  Built incrementally so
    # insertion order (and therefore the pair named in an error) is deterministic.
    seen_hashes: dict[str, str] = {}
    table = _require_table(raw, "clients")
    for client_id, value in table.items():
        validate_target_name(client_id)
        if not isinstance(value, dict):
            raise ConfigError(f"[clients.{client_id}] must be a table")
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
        allowed = tuple(value.get("targets", ()))
        for target in allowed:
            if target != "*" and target not in targets:
                raise ConfigError(
                    f"[clients.{client_id}] references unknown target {target!r}"
                )
        allow_all = "*" in allowed
        job_limits = _load_job_limits(
            client_id, value.get("job_limits"), targets, allow_all, allowed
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


def parse_config(
    raw: dict,
    config_path: str | None = None,
    token_file: str | None = None,
    include_paths: tuple[str, ...] = (),
) -> GatewayConfig:
    if not isinstance(raw, dict):
        raise ConfigError("configuration root must be a table")

    server_raw = _require_table(raw, "server")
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
    sessions = SessionConfig(
        idle_timeout=_float(session_raw.get("idle_timeout"), "sessions.idle_timeout", 3600.0),
        max_per_client=_int(session_raw.get("max_per_client"), "sessions.max_per_client", 16),
        output_buffer_bytes=_int(
            session_raw.get("output_buffer_bytes"), "sessions.output_buffer_bytes", 4 * 1024 * 1024
        ),
    )

    targets = _load_targets(raw, ssh)

    auth_raw = _require_table(raw, "auth")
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
    clients = _load_clients(raw, targets, external_hashes)

    if not clients:
        raise ConfigError("no clients configured; at least one is required")
    if not targets and not any(c.allow_all for c in clients.values()):
        pass  # an empty target set is allowed (nothing to serve yet)

    return GatewayConfig(
        server=server,
        ssh=ssh,
        sessions=sessions,
        targets=targets,
        clients=clients,
        token_file=token_path,
        config_path=config_path,
        include_paths=include_paths,
        raw=raw,
    )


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
    return replace(config, raw=raw, targets={**config.targets, target.name: pinned})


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


def append_client(
    config_path: str | Path,
    client_id: str,
    targets: tuple[str, ...],
    label: str | None = None,
    job_limits: dict[str, int] | None = None,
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

    Duplicate and target checks consult the merged include graph, not only the
    entry file: after targets moved into included files, an entry file with
    ``include = [...]`` can reference a target while defining no
    ``[targets.*]`` table of its own.  Only the entry file is ever written.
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
