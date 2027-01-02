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

import base64
import hashlib
import importlib.resources
import json
import functools
import math
import os
import re
from dataclasses import dataclass, field, replace
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal, Mapping, NewType, cast

from . import allocation as allocation_module
from . import presets as presets_module
from .allocation import ResolvedPlan
from .presets import (
    PRESET_LOCKED_CODE,
    PRESET_QUOTA_CODE,
    PresetBinding,
    PresetDefinition,
    PresetGrant,
    PresetLockPath,
    PresetRequestLockPath,
    PresetScalar,
    ResolvedPreset,
    ResolvedPresetPolicy,
)
from . import placement as placement_module
from .config import (
    ALLOCATION_MODES,
    ALLOCATION_SBATCH_OPTIONS,
    CONTAINER_USER_RE,
    DEFAULT_ACCOUNTING_LOOKBACK_SECONDS,
    DISCOVERY_FIELDS,
    INSPECT_OPERATIONS,
    MAPPING_VOCABULARY,
    MAX_ACCOUNTING_LOOKBACK_SECONDS,
    MAX_CHARGED_RESOURCE,
    MAX_INSPECTION_OUTPUT_BYTES,
    MAX_INSPECTION_TIMEOUT_SECONDS,
    MAX_POLICY_COUNT,
    MAX_POLICY_MEMORY_MIB,
    MAX_POLICY_MINUTES,
    POLICY_PROHIBITED_OPTION_NAMES,
    SITE_DEFAULT_SENTINEL,
    NodeConfig,
    AllocationConfig,
    ConfigError,
    GatewayConfig,
    ROOT_MODES,
    SUPPORTED_SBATCH_OPTIONS,
    SlurmConfig,
    SlurmStageConfig,
    TargetConfig,
    TransportConfig,
    ClientConfig,
    _canonical_stub_bundle_allows_container_omission,
    _require_canonical_slurm_container,
    container_login_user,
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
RENDERER_REVISION = "computemcp-slurm-renderer-v3"
#: Helper protocol revision advertised by policy capabilities.
HELPER_PROTOCOL_VERSION = 1
#: Additive policy capability contract version (queue-local environments).
CAPABILITY_VERSION = 2
#: Fixed protocol flag added to a submission argv (removed for test-only).
SUBMISSION_PROTOCOL_FLAGS: tuple[str, ...] = ("--parsable",)
TEST_ONLY_FLAG = "--test-only"
#: Option families that only make sense for a real submission and are removed
#: when rendering the test-only variant.
SUBMISSION_ONLY_PROTOCOL_OPTIONS = frozenset(
    {"parsable", "job-name", "output", "error"}
)
#: Scheduler directives a managed plan must never render.
PROHIBITED_RENDER_OPTIONS = (
    POLICY_PROHIBITED_OPTION_NAMES - {"test-only", "parsable", "quiet"}
)
_PLACEMENT_OVERRIDE_KEYS = placement_module.PLACEMENT_OVERRIDE_KEYS
_ALLOWED_OVERRIDE_KEYS = (
    "nodes",
    "gpus-per-node",
    "cpus-per-node",
    "mem-per-node",
    "mode",
    *_PLACEMENT_OVERRIDE_KEYS,
)
RUN_MODES = ("interactive", "headless")
WORKSPACE_SCOPES = ("private", "shared")
WORKSPACE_MODES = ("ro", "rw")
WORKSPACE_MOUNT_PATH = "/computemcp/workspace"
_RUN_ENV_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")
_RUN_ENV_FORBIDDEN_KEYS = frozenset(
    {
        "BASH_ENV",
        "ENV",
        "BASHOPTS",
        "SHELLOPTS",
        "IFS",
        "CDPATH",
        "GLOBIGNORE",
        "PS4",
        "PROMPT_COMMAND",
        "LD_PRELOAD",
        "LD_AUDIT",
    }
)


def _run_env_absolute_path_valid(part: str) -> bool:
    """Validate one absolute normalized environment path."""
    if not part or not part.startswith("/") or part == "/" or part.endswith("/"):
        return False
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in part):
        return False
    if ":" in part or "//" in part:
        return False
    return not any(segment in (".", "..") for segment in part.split("/")[1:])


def _run_env_path_value_valid(value: str) -> bool:
    """Validate a module-derived PATH as absolute, normalized directories."""
    if not value:
        return False
    return all(_run_env_absolute_path_valid(part) for part in value.split(":"))


_RUN_CWD_RE = re.compile(r"^/[A-Za-z0-9._/@+=-]*$")
#: Base64-encoded RUN_PAYLOAD setting bound.  Keep it below the generic
#: 32 KiB single-setting limit so other managed settings fit the 48 KiB total.
MAX_RUN_PAYLOAD_B64_BYTES = 16384
#: Canonical managed submission binding.  The helper requires the derived
#: ``--job-name=computemcp-<20hex>`` token and a trusted script bound to the
#: protected per-job settings path; the bonded rendering is the only wire-valid
#: SUBMIT argv for managed targets.
_JOB_NAME_TOKEN_DOMAIN = b"computemcp-job-name-v1:"
_CANONICAL_MANAGED_JOB_NAME_RE = re.compile(r"^computemcp-[0-9a-f]{20}$")
_JOB_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")


def job_name_token(job_id: str) -> str:
    """Return the deterministic non-secret token embedded in the Slurm JobName."""
    if not isinstance(job_id, str) or not job_id:
        raise PlanInvalid("managed job id is invalid")
    return hashlib.sha256(
        _JOB_NAME_TOKEN_DOMAIN + job_id.encode("utf-8")
    ).hexdigest()[:20]


def managed_job_name(job_id: str) -> str:
    """Return the canonical ``computemcp-<20hex>`` Slurm job name."""
    return "computemcp-" + job_name_token(job_id)
_MANAGED_PATH_RE = re.compile(r"^/[A-Za-z0-9._/@+=-]*$")
_JOB_SCRIPT_MARKER = (
    'SETTINGS="${1:-${COMPUTEMCP_SRUN_SETTINGS_FILE:-}}"'
)
_SCRIPT_DIRECTIVES = ("#SBATCH", "#PBS", "#BSUB")
_SETTINGS_PATH_SUFFIX = ".settings"
#: Fields a queue-local environment (and the reusable recipe it may inherit)
#: may set.  Nothing that owns scheduler authority, host hooks or trust policy
#: is accepted here.
_LOCAL_ENVIRONMENT_KEYS = frozenset(
    {
        "image",
        "gpus",
        "sandbox",
        "build-location",
        "build-revision",
        "architecture",
        "host_key_sha256",
        "container_user",
        "root_mode",
        "clean-image",
        "image-digest",
        "nodes",
        "gpus-per-node",
        "cpus-per-node",
        "mem-per-node",
        "walltime",
    }
)
_RECIPE_ENVIRONMENT_KEYS = frozenset(
    {
        "image",
        "gpus",
        "sandbox",
        "build_location",
        "build_revision",
        "architecture",
        "container_user",
        "root_mode",
        "clean_image",
        "image_digest",
    }
)
_LOCAL_KEY_TO_FIELD = {
    "image": "image",
    "gpus": "gpus",
    "sandbox": "sandbox",
    "build-location": "build_location",
    "build-revision": "build_revision",
    "architecture": "architecture",
    "host_key_sha256": "host_key_sha256",
    "container_user": "container_user",
    "root_mode": "root_mode",
    "clean-image": "clean_image",
    "image-digest": "image_digest",
    "nodes": "nodes",
    "gpus-per-node": "gpus_per_node",
    "cpus-per-node": "cpus_per_node",
    "mem-per-node": "mem_per_node_mib",
    "walltime": "walltime_minutes",
}
_RECIPE_FORBIDDEN_HINTS = frozenset(
    {
        "host_key_sha256",
        "host-home",
        "host_home",
        "auto_connect",
        "idle_stop",
        "node_info",
        "nodes",
        "gpus-per-node",
        "cpus-per-node",
        "mem-per-node",
        "walltime",
        "partition",
        "account",
        "qos",
        "max-nodes",
        "max-gpus-per-node",
        "max-cpus-per-node",
        "max-mem-per-node",
        "max-time",
        "default-time",
        "limits",
        "stages",
        "provision-env",
        "runtime",
        "route",
        "commands",
        "private_key",
        "client_key",
    }
)
_IMAGE_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_DERIVED_SOURCE_REVISION_RE = re.compile(r"^sha256:[0-9a-f]{8,128}$")
_ARCHITECTURE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
_BUILD_REVISION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_IMAGE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/@+=-]{0,511}$")
_GPU_VENDORS = frozenset({"nvidia", "amd", "intel"})
_DEFAULT_ORIGINS = frozenset(
    {"container", "recipe", "target", "local", "queue", "request"}
)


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
class QueueProvisionEnv:
    """Trusted operator host setup lines owned by a queue (never by an env)."""

    login: tuple[str, ...] = ()
    compute: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        normalized: dict[str, tuple[str, ...]] = {}
        for label, value in (("login", self.login), ("compute", self.compute)):
            if not isinstance(value, (tuple, list)):
                raise ConfigError(
                    f"queue provision-env {label!r} must be an array of strings"
                )
            entries: list[str] = []
            for line in value:
                if not isinstance(line, str) or not line.strip():
                    raise ConfigError(
                        f"queue provision-env {label!r} entries must be non-empty strings"
                    )
                if "\x00" in line or "\r" in line or "\n" in line:
                    raise ConfigError(
                        f"queue provision-env {label!r} entries must not contain a NUL byte, carriage return, or newline"
                    )
                entries.append(line)
            normalized[label] = tuple(entries)
        object.__setattr__(self, "login", normalized["login"])
        object.__setattr__(self, "compute", normalized["compute"])


@dataclass(frozen=True)
class StubQueue:
    """Discovery-only physical partition entry with no runnable profile."""

    name: str
    partition: str
    explicit_partition: bool = False
    test: TestPolicy | None = None

    def __post_init__(self) -> None:
        try:
            validate_target_name(self.name)
            validate_literal_name(self.partition, what="partition name")
        except ConfigError:
            raise
        if not isinstance(self.explicit_partition, bool):
            raise ConfigError("stub queue explicit_partition must be a boolean")
        if self.test is not None and not isinstance(self.test, TestPolicy):
            raise ConfigError("stub queue test policy is not valid")


@dataclass(frozen=True)
class QueueEnvironment:
    """Resolved queue-local environment recipe and preferred resources.

    The recipe fields are already merged in the frozen precedence
    ``T.container`` -> same-named recipe -> local queue entry, and
    ``defaults_origin`` records which source supplied each field.  Target-level
    ``container_user``/``root_mode`` defaults are intentionally not folded in
    here so a request override remains possible when neither recipe nor local
    setting fixes the mode.  A request override that changes the effective
    ``root_mode`` (including request clean over explicit fakeroot) reports
    ``defaults_origin["root_mode"] = "request"``.
    """

    name: str
    image: str | None = None
    gpus: tuple[str, ...] = ()
    sandbox: bool = False
    build_location: str = "login"
    architecture: str | None = None
    host_key_sha256: str | None = None
    container_user: str | None = None
    root_mode: str | None = None
    clean_image: str | None = None
    image_digest: str | None = None
    build_revision: str = "0"
    nodes: int | None = None
    gpus_per_node: int | None = None
    cpus_per_node: int | None = None
    mem_per_node_mib: int | None = None
    walltime_minutes: int | None = None
    defaults_origin: Mapping[str, str] = field(default_factory=_empty_map)

    def __post_init__(self) -> None:
        try:
            validate_target_name(self.name)
        except ConfigError as exc:
            raise ConfigError(f"invalid environment name {self.name!r}") from exc
        if self.image is not None:
            if (
                not isinstance(self.image, str)
                or not self.image.strip()
                or not _IMAGE_RE.fullmatch(self.image)
            ):
                raise ConfigError(
                    f"environment {self.name!r}: image must be a safe single-token image reference"
                )
        if isinstance(self.gpus, str) or not isinstance(self.gpus, (tuple, list)):
            raise ConfigError(
                f"environment {self.name!r}: gpus must be a list of vendor names"
            )
        vendors: list[str] = []
        for vendor in self.gpus:
            if not isinstance(vendor, str) or vendor not in _GPU_VENDORS:
                raise ConfigError(
                    f"environment {self.name!r}: unknown GPU vendor {vendor!r}"
                )
            if vendor not in vendors:
                vendors.append(vendor)
        object.__setattr__(self, "gpus", tuple(vendors))
        if type(self.sandbox) is not bool:
            raise ConfigError(
                f"environment {self.name!r}: sandbox must be true or false"
            )
        if not isinstance(self.build_location, str):
            raise ConfigError(
                f"environment {self.name!r}: build-location must be 'login' or 'compute'"
            )
        build_location = self.build_location.strip().lower()
        if build_location not in ("login", "compute"):
            raise ConfigError(
                f"environment {self.name!r}: build-location must be 'login' or 'compute'"
            )
        object.__setattr__(self, "build_location", build_location)
        if self.architecture is not None:
            if not isinstance(self.architecture, str) or not _ARCHITECTURE_RE.fullmatch(
                self.architecture
            ):
                raise ConfigError(
                    f"environment {self.name!r}: architecture is not a valid identifier"
                )
        if self.host_key_sha256 is not None:
            if not isinstance(self.host_key_sha256, str):
                raise ConfigError(
                    f"environment {self.name!r}: host_key_sha256 must look like 'SHA256:...'"
                )
            fingerprint = self.host_key_sha256.strip()
            if not fingerprint.startswith("SHA256:") or len(fingerprint) < 12:
                raise ConfigError(
                    f"environment {self.name!r}: host_key_sha256 must look like 'SHA256:...'"
                )
            object.__setattr__(self, "host_key_sha256", fingerprint)
        if self.container_user is not None:
            if (
                not isinstance(self.container_user, str)
                or not CONTAINER_USER_RE.fullmatch(self.container_user)
                or self.container_user == "root"
            ):
                raise ConfigError(
                    f"environment {self.name!r}: container_user must match "
                    "'^[a-z_][a-z0-9_-]*$' and must not be 'root'"
                )
        if self.root_mode is not None and self.root_mode not in ROOT_MODES:
            raise ConfigError(
                f"environment {self.name!r}: root_mode must be one of "
                f"{', '.join(ROOT_MODES)}"
            )
        if self.clean_image is not None:
            if not isinstance(self.clean_image, str):
                raise ConfigError(
                    f"environment {self.name!r}: clean-image must be an absolute safe path"
                )
            _validate_safe_absolute_path(
                self.clean_image,
                what=f"environment {self.name!r} clean-image",
                error_cls=ConfigError,
            )
        if self.image_digest is not None:
            if not isinstance(self.image_digest, str) or not _IMAGE_DIGEST_RE.fullmatch(
                self.image_digest
            ):
                raise ConfigError(
                    f"environment {self.name!r}: image-digest must look like 'sha256:<64 hex>'"
                )
        if (
            not isinstance(self.build_revision, str)
            or not _BUILD_REVISION_RE.fullmatch(self.build_revision)
        ):
            raise ConfigError(
                f"environment {self.name!r}: build-revision must be a safe "
                "non-empty token matching [A-Za-z0-9][A-Za-z0-9._:-]{0,127}"
            )
        for label, value, minimum, maximum in (
            ("nodes", self.nodes, 1, MAX_POLICY_COUNT),
            ("gpus_per_node", self.gpus_per_node, 1, MAX_POLICY_COUNT),
            ("cpus_per_node", self.cpus_per_node, 1, MAX_POLICY_COUNT),
            ("mem_per_node_mib", self.mem_per_node_mib, 1, MAX_POLICY_MEMORY_MIB),
            ("walltime_minutes", self.walltime_minutes, 1, MAX_POLICY_MINUTES),
        ):
            if value is None:
                continue
            if (
                isinstance(value, bool)
                or not isinstance(value, int)
                or value < minimum
                or value > maximum
            ):
                raise ConfigError(
                    f"environment {self.name!r}: {label} is out of range"
                )
        if not isinstance(self.defaults_origin, Mapping):
            raise ConfigError(
                f"environment {self.name!r}: defaults_origin must be a mapping"
            )
        origins: dict[str, str] = {}
        for key, value in self.defaults_origin.items():
            if not isinstance(key, str) or not isinstance(value, str):
                raise ConfigError(
                    f"environment {self.name!r}: defaults_origin entries must be strings"
                )
            if value not in _DEFAULT_ORIGINS:
                raise ConfigError(
                    f"environment {self.name!r}: unknown defaults_origin {value!r}"
                )
            origins[key] = value
        object.__setattr__(
            self, "defaults_origin", MappingProxyType(origins)
        )
        if self.root_mode == "clean":
            # Explicit clean-image + image-digest is operator mode and may
            # name any image, independent of the fakeroot image; derived mode
            # applies only when both keys are absent.
            try:
                clean_source = clean_source_for(
                    self.root_mode, self.clean_image, self.image_digest
                )
            except ValueError as exc:
                raise ConfigError(
                    f"environment {self.name!r}: {exc}"
                ) from exc
            if origins.get("image") in ("local", "recipe") and self.image is not None:
                raise ConfigError(
                    f"environment {self.name!r}: clean root_mode conflicts with an "
                    "explicit image setting"
                )
            if origins.get("build_location") in ("local", "recipe"):
                raise ConfigError(
                    f"environment {self.name!r}: clean root_mode conflicts with an "
                    "explicit build-location setting"
                )
            if clean_source == "derived":
                # Derived clean mode snapshots the fakeroot sandbox, so it must
                # inherit image/build-location provenance and cannot carry a
                # host-key pin (a pin is never exported to the helper).
                if not self.image:
                    raise ConfigError(
                        f"environment {self.name!r}: derived clean root_mode "
                        "requires an inherited image"
                    )
                if origins.get("image") not in ("container", "target"):
                    raise ConfigError(
                        f"environment {self.name!r}: derived clean root_mode "
                        "requires inherited image provenance"
                    )
                if origins.get("build_location") not in ("container", "target"):
                    raise ConfigError(
                        f"environment {self.name!r}: derived clean root_mode "
                        "requires inherited build-location provenance"
                    )
                if self.host_key_sha256 is not None:
                    raise ConfigError(
                        f"environment {self.name!r}: derived clean root_mode "
                        "conflicts with an explicit host_key_sha256 pin"
                    )
        elif self.root_mode == "fakeroot" and (
            self.clean_image is not None or self.image_digest is not None
        ):
            raise ConfigError(
                f"environment {self.name!r}: clean-image/image-digest require root_mode 'clean'"
            )


PLACEMENT_POLICY_MODES = ("allow", "allowlist", "deny")


@dataclass(frozen=True)
class PlacementPolicy:
    """Closed queue placement policy for agent filter overrides.

    ``mode`` is ``allow`` (unrestricted overrides; an explicit empty tuple
    denies that key), ``allowlist`` (only listed entries are accepted and
    absent or empty tuples deny) or ``deny`` (all three overrides rejected).
    ``None`` marks an omitted key; entries are canonical sorted tuples of
    validated literal atoms/nodes.
    """

    mode: str = "allow"
    allowed_constraints: tuple[str, ...] | None = None
    nodelist_nodes: tuple[str, ...] | None = None
    excludable_nodes: tuple[str, ...] | None = None

    def __post_init__(self) -> None:
        if (
            not isinstance(self.mode, str)
            or self.mode not in PLACEMENT_POLICY_MODES
        ):
            raise ConfigError(
                "placement policy mode must be one of "
                + ", ".join(repr(item) for item in PLACEMENT_POLICY_MODES)
            )
        for field_name, validator in (
            ("allowed_constraints", placement_module.validate_placement_atom),
            ("nodelist_nodes", placement_module.validate_placement_node_name),
            ("excludable_nodes", placement_module.validate_placement_node_name),
        ):
            value = getattr(self, field_name)
            if value is None:
                continue
            if isinstance(value, (str, bytes)) or not isinstance(
                value, (tuple, list, set, frozenset)
            ):
                raise ConfigError(
                    f"placement policy {field_name} must be a collection"
                )
            normalized: list[str] = []
            seen: set[str] = set()
            for item in value:
                try:
                    checked = validator(item, field=field_name)
                except placement_module.PlacementError as exc:
                    raise ConfigError(
                        f"placement policy {field_name}: {exc}"
                    ) from exc
                if checked in seen:
                    raise ConfigError(
                        f"placement policy {field_name} contains duplicates"
                    )
                seen.add(checked)
                normalized.append(checked)
            if len(normalized) > placement_module.MAX_PLACEMENT_POLICY_ITEMS:
                raise ConfigError(
                    f"placement policy {field_name} has too many entries"
                )
            if normalized and self.mode != "allowlist":
                if self.mode == "allow":
                    raise ConfigError(
                        "placement policy mode 'allow' does not accept "
                        f"non-empty {field_name}; use mode 'allowlist'"
                    )
                raise ConfigError(
                    "placement policy mode 'deny' does not accept "
                    f"non-empty {field_name}"
                )
            object.__setattr__(self, field_name, tuple(sorted(normalized)))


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
    environments: Mapping[str, QueueEnvironment] = field(default_factory=_empty_map)
    default_environment: str | None = None
    provision_env: QueueProvisionEnv = field(default_factory=QueueProvisionEnv)
    test: TestPolicy | None = None
    # Raw config-presence metadata for the optional per-node v2 limits
    # ("gpus-per-node", "cpus-per-node", "mem-per-node", and the mandatory
    # "nodes"/"time" when written).  An omitted optional limit tracks the
    # resolved node hardware on reload; an explicit value (even one equal to
    # today's hardware) is a pin.  This metadata is deliberately excluded from
    # canonical policy serialization and plan digests so equal concrete
    # policies stay semantically identical.
    limits_explicit: frozenset[str] = field(default_factory=frozenset)
    placement: PlacementPolicy = field(default_factory=PlacementPolicy)


@dataclass(frozen=True)
class InspectionPolicy:
    operations: frozenset[str]
    timeout_seconds: int
    max_output_bytes: int
    cache_seconds: int
    fields: frozenset[str] = frozenset()
    # Own-user sacct binding-recovery lookback window (seconds).  The default
    # preserves the historical one-day query; the binding is proven by the
    # durable canonical JobName and operators should confirm TZ=UTC matches
    # local zone-less sacct timestamps via canary.
    accounting_lookback_seconds: int = DEFAULT_ACCOUNTING_LOOKBACK_SECONDS

    def __post_init__(self) -> None:
        operations = _normalize_inspection_names(
            self.operations,
            field_name="operations",
            allowed=INSPECT_OPERATIONS,
        )
        fields = _normalize_inspection_names(
            self.fields,
            field_name="fields",
            allowed=DISCOVERY_FIELDS,
        )
        object.__setattr__(self, "operations", operations)
        object.__setattr__(self, "fields", fields)
        if (
            isinstance(self.timeout_seconds, bool)
            or not isinstance(self.timeout_seconds, int)
            or not 1 <= self.timeout_seconds <= MAX_INSPECTION_TIMEOUT_SECONDS
        ):
            raise ConfigError(
                "inspection timeout_seconds must be an integer in "
                f"1..{MAX_INSPECTION_TIMEOUT_SECONDS} seconds"
            )
        if (
            isinstance(self.max_output_bytes, bool)
            or not isinstance(self.max_output_bytes, int)
            or not 1
            <= self.max_output_bytes
            <= MAX_INSPECTION_OUTPUT_BYTES
        ):
            raise ConfigError(
                "inspection max_output_bytes must be an integer in "
                f"1..{MAX_INSPECTION_OUTPUT_BYTES} bytes"
            )
        if (
            isinstance(self.cache_seconds, bool)
            or not isinstance(self.cache_seconds, int)
            or not 0 <= self.cache_seconds <= MAX_POLICY_COUNT
        ):
            raise ConfigError(
                "inspection cache_seconds must be a non-negative integer in "
                f"0..{MAX_POLICY_COUNT} seconds"
            )
        if (
            isinstance(self.accounting_lookback_seconds, bool)
            or not isinstance(self.accounting_lookback_seconds, int)
            or not 1
            <= self.accounting_lookback_seconds
            <= MAX_ACCOUNTING_LOOKBACK_SECONDS
        ):
            raise ConfigError(
                "inspection accounting lookback must be an integer in "
                f"1..{MAX_ACCOUNTING_LOOKBACK_SECONDS} seconds"
            )


def _normalize_inspection_names(
    value: object, *, field_name: str, allowed: frozenset[str]
) -> frozenset[str]:
    if isinstance(value, (str, bytes)) or not isinstance(
        value, (list, tuple, set, frozenset)
    ):
        raise ConfigError(
            f"inspection {field_name} must be a collection of names"
        )
    normalized: set[str] = set()
    for entry in value:
        if not isinstance(entry, str) or entry not in allowed:
            raise ConfigError(
                f"inspection {field_name} contains unsupported entry {entry!r}"
            )
        normalized.add(entry)
    return frozenset(normalized)


_TEST_POLICY_ACCEPTED_TOKENS = frozenset({SITE_DEFAULT_SENTINEL})


def _validate_test_policy_name(value: object, *, what: str) -> str:
    if isinstance(value, str) and value in _TEST_POLICY_ACCEPTED_TOKENS:
        return value
    return validate_literal_name(value, what=what)


def _validate_test_policy_int(
    value: object, *, field_name: str, allow_zero: bool = False
) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"test policy {field_name} must be an integer")
    minimum = 0 if allow_zero else 1
    if value < minimum:
        qualifier = "non-negative" if allow_zero else "positive"
        raise ConfigError(
            f"test policy {field_name} must be a {qualifier} integer"
        )
    if value > MAX_POLICY_COUNT:
        raise ConfigError(f"test policy {field_name} is out of range")
    return value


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
    max_attempts_per_draft: int | None
    min_interval_seconds: int | None

    def __post_init__(self) -> None:
        validate_literal_name(self.partition, what="partition name")
        accounts = self._normalize_names(self.accounts, field_name="accounts", what="account name")
        qos = self._normalize_names(self.qos, field_name="qos", what="qos name")
        pairs = self._normalize_pairs(self.pairs)
        if pairs is not None:
            if not pairs:
                raise ConfigError("test policy pairs must not be empty")
            if accounts is not None or qos is not None:
                raise ConfigError(
                    "test policy must use either pairs or accounts with qos, "
                    "never a mixed form"
                )
        elif not accounts or not qos:
            raise ConfigError(
                "test policy requires non-empty pairs or both non-empty "
                "accounts and qos"
            )
        object.__setattr__(self, "accounts", accounts)
        object.__setattr__(self, "qos", qos)
        object.__setattr__(self, "pairs", pairs)
        object.__setattr__(
            self,
            "max_nodes",
            _validate_test_policy_int(self.max_nodes, field_name="max_nodes"),
        )
        object.__setattr__(
            self,
            "max_gpus_per_node",
            _validate_test_policy_int(
                self.max_gpus_per_node,
                field_name="max_gpus_per_node",
                allow_zero=True,
            ),
        )
        object.__setattr__(
            self,
            "max_cpus_per_node",
            _validate_test_policy_int(
                self.max_cpus_per_node, field_name="max_cpus_per_node"
            ),
        )
        if (
            isinstance(self.max_mem_mib_per_node, bool)
            or not isinstance(self.max_mem_mib_per_node, int)
            or not 1 <= self.max_mem_mib_per_node <= MAX_POLICY_MEMORY_MIB
        ):
            raise ConfigError(
                "test policy max_mem_mib_per_node must be an integer in "
                f"1..{MAX_POLICY_MEMORY_MIB} MiB"
            )
        if (
            isinstance(self.max_time_minutes, bool)
            or not isinstance(self.max_time_minutes, int)
            or not 1 <= self.max_time_minutes <= MAX_POLICY_MINUTES
        ):
            raise ConfigError(
                "test policy max_time_minutes must be an integer in "
                f"1..{MAX_POLICY_MINUTES} minutes"
            )
        if self.max_attempts_per_draft is not None:
            object.__setattr__(
                self,
                "max_attempts_per_draft",
                _validate_test_policy_int(
                    self.max_attempts_per_draft,
                    field_name="max_attempts_per_draft",
                ),
            )
        if self.min_interval_seconds is not None:
            object.__setattr__(
                self,
                "min_interval_seconds",
                _validate_test_policy_int(
                    self.min_interval_seconds,
                    field_name="min_interval_seconds",
                    allow_zero=True,
                ),
            )

    @staticmethod
    def _normalize_names(
        value: object, *, field_name: str, what: str
    ) -> tuple[str, ...] | None:
        if value is None:
            return None
        if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)):
            raise ConfigError(
                f"test policy {field_name} must be an array of {what}s"
            )
        normalized: list[str] = []
        for entry in value:
            name = _validate_test_policy_name(entry, what=what)
            if name in normalized:
                raise ConfigError(
                    f"test policy {field_name} contains duplicate {name!r}"
                )
            normalized.append(name)
        return tuple(normalized)

    @staticmethod
    def _normalize_pairs(
        value: object,
    ) -> tuple[tuple[str, str], ...] | None:
        if value is None:
            return None
        if isinstance(value, (str, bytes)) or not isinstance(value, (list, tuple)):
            raise ConfigError("test policy pairs must be an array of account/qos pairs")
        normalized: list[tuple[str, str]] = []
        for index, pair in enumerate(value):
            if (
                isinstance(pair, (str, bytes))
                or not isinstance(pair, (list, tuple))
                or len(pair) != 2
            ):
                raise ConfigError(
                    f"test policy pairs[{index}] must contain account and qos"
                )
            account = _validate_test_policy_name(pair[0], what="account name")
            qos = _validate_test_policy_name(pair[1], what="qos name")
            item = (account, qos)
            if item in normalized:
                raise ConfigError(
                    f"test policy pairs contains duplicate ({account!r}, {qos!r})"
                )
            normalized.append(item)
        return tuple(normalized)


@dataclass(frozen=True)
class QueueAccess:
    environments: frozenset[str] = frozenset()
    max_jobs: int | None = None
    test: bool = False
    associations: bool = False
    shared_use: bool = False

    def __post_init__(self) -> None:
        if isinstance(self.environments, str) or not isinstance(
            self.environments, (frozenset, set, tuple, list)
        ):
            raise ConfigError("queue access environments must be a set of names")
        environments: list[str] = []
        for name in self.environments:
            try:
                validate_target_name(name)
            except ConfigError as exc:
                raise ConfigError(f"invalid environment grant {name!r}") from exc
            if name not in environments:
                environments.append(name)
        object.__setattr__(self, "environments", frozenset(environments))
        if self.max_jobs is not None:
            if (
                isinstance(self.max_jobs, bool)
                or not isinstance(self.max_jobs, int)
                or self.max_jobs < 0
                or self.max_jobs > MAX_POLICY_COUNT
            ):
                raise ConfigError(
                    "queue access max-jobs must be a non-negative integer"
                )
        for label, value in (
            ("test", self.test),
            ("associations", self.associations),
            ("shared-use", self.shared_use),
        ):
            if type(value) is not bool:
                raise ConfigError(f"queue access {label} must be true or false")


@dataclass(frozen=True)
class TargetAccess:
    max_jobs: int = 1
    shared_create: bool = False
    queues: Mapping[str, QueueAccess] = field(default_factory=_empty_map)
    environment_limits: Mapping[str, int] = field(default_factory=_empty_map)

    def __post_init__(self) -> None:
        if (
            isinstance(self.max_jobs, bool)
            or not isinstance(self.max_jobs, int)
            or self.max_jobs < 0
            or self.max_jobs > MAX_POLICY_COUNT
        ):
            raise ConfigError(
                "target access max-jobs must be a non-negative integer"
            )
        if type(self.shared_create) is not bool:
            raise ConfigError("target access shared-create must be true or false")
        if not isinstance(self.queues, Mapping):
            raise ConfigError("target access queues must be a mapping")
        queues: dict[str, QueueAccess] = {}
        for alias, entry in self.queues.items():
            try:
                validate_target_name(alias)
            except ConfigError as exc:
                raise ConfigError(f"invalid queue grant {alias!r}") from exc
            if not isinstance(entry, QueueAccess):
                raise ConfigError(
                    f"queue access for {alias!r} must be a QueueAccess"
                )
            queues[alias] = entry
        object.__setattr__(self, "queues", MappingProxyType(queues))
        if not isinstance(self.environment_limits, Mapping):
            raise ConfigError("target environment-limits must be a mapping")
        limits: dict[str, int] = {}
        for name, value in self.environment_limits.items():
            try:
                validate_target_name(name)
            except ConfigError as exc:
                raise ConfigError(f"invalid environment limit name {name!r}") from exc
            if (
                isinstance(value, bool)
                or not isinstance(value, int)
                or value < 0
                or value > MAX_POLICY_COUNT
            ):
                raise ConfigError(
                    "target environment-limits values must be non-negative integers"
                )
            limits[name] = value
        object.__setattr__(
            self, "environment_limits", MappingProxyType(limits)
        )


@dataclass(frozen=True)
class TargetSlurmPolicy:
    cluster_id: str | None = None
    resource_pool: str | None = None
    default_queue: str | None = None
    shared_queue: str | None = None
    inspect: InspectionPolicy | None = None
    queues: Mapping[str, QueueProfile | StubQueue] = field(default_factory=_empty_map)


@dataclass(frozen=True)
class ClientSlurmPolicy:
    resource_limits: Mapping[str, Mapping[str, int]] = field(default_factory=_empty_map)
    access: Mapping[str, TargetAccess] = field(default_factory=_empty_map)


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


class PresetLocked(PolicyError):
    """A request conflicts with a locked preset value.

    ``path`` is the canonical lock path and ``reason`` is ``value_conflict``,
    ``unsupported_precision``, ``invalid_value`` or ``planner_mismatch``.  The
    safe message names only the canonical path and never includes caller
    values, hidden policy or other clients' bindings.
    """

    def __init__(
        self,
        path: str,
        reason: str = "value_conflict",
        *extra: object,
        retry_after: int | None = None,
    ) -> None:
        # Tolerate both PresetLocked(path, reason) and the descriptive
        # PresetLocked("preset_locked", path, reason) form.
        if path == PRESET_LOCKED_CODE and extra:
            if len(extra) != 1:
                raise TypeError("PresetLocked expects a path and reason")
            path, reason = str(reason), str(extra[0])
        self.path = str(path) if path else "preset"
        self.reason = str(reason) if reason else "value_conflict"
        super().__init__(
            PRESET_LOCKED_CODE,
            f"request conflicts with a locked preset value at {self.path}",
            retry_after,
        )

    def to_dict(self) -> dict[str, object]:
        data = super().to_dict()
        data["path"] = self.path
        data["reason"] = self.reason
        return data


def _invalid_request(message: str) -> PolicyError:
    return PolicyError("invalid_request", message)


def _not_found() -> PolicyError:
    return PolicyError("not_found", "the requested object is not available")


def empty_client_slurm_policy() -> ClientSlurmPolicy:
    return ClientSlurmPolicy(
        resource_limits=MappingProxyType({}),
        access=MappingProxyType({}),
    )


# ---------------------------------------------------------------------------
# Frozen snapshot, canonical revision and capabilities
# ---------------------------------------------------------------------------

def _freeze_queue_environment(environment: QueueEnvironment) -> QueueEnvironment:
    return replace(
        environment,
        gpus=tuple(environment.gpus),
        defaults_origin=MappingProxyType(dict(environment.defaults_origin)),
    )


def _freeze_test_policy(test: TestPolicy | None) -> TestPolicy | None:
    if test is None:
        return None
    return replace(
        test,
        accounts=tuple(test.accounts) if test.accounts is not None else None,
        qos=tuple(test.qos) if test.qos is not None else None,
        pairs=(
            tuple(tuple(pair) for pair in test.pairs)
            if test.pairs is not None
            else None
        ),
    )


def _freeze_inspection_policy(policy: InspectionPolicy) -> InspectionPolicy:
    return replace(
        policy,
        operations=frozenset(policy.operations),
        fields=frozenset(policy.fields),
    )


def _freeze_value(value: Any) -> Any:
    if isinstance(value, Mapping):
        return MappingProxyType(
            {key: _freeze_value(item) for key, item in value.items()}
        )
    if isinstance(value, (list, tuple)):
        return tuple(_freeze_value(item) for item in value)
    if isinstance(value, (set, frozenset)):
        return frozenset(_freeze_value(item) for item in value)
    return value


def _freeze_stage(stage: SlurmStageConfig) -> SlurmStageConfig:
    if not isinstance(stage, SlurmStageConfig):
        return stage
    return replace(
        stage,
        options=_freeze_value(stage.options),
        mapping=_freeze_value(stage.mapping),
    )


def _freeze_queue(value: QueueProfile | StubQueue) -> QueueProfile | StubQueue:
    if isinstance(value, StubQueue):
        return replace(value, test=_freeze_test_policy(value.test))
    if not isinstance(value, QueueProfile):
        return value
    environments = MappingProxyType(
        {
            name: _freeze_queue_environment(environment)
            for name, environment in value.environments.items()
        }
    )
    stages = MappingProxyType(
        {name: _freeze_stage(stage) for name, stage in value.stages.items()}
    )
    provision_env = value.provision_env
    if not isinstance(provision_env, QueueProvisionEnv):
        provision_env = QueueProvisionEnv()
    return replace(
        value,
        stages=stages,
        environments=environments,
        provision_env=provision_env,
        test=_freeze_test_policy(value.test),
    )


def _freeze_target_policy(policy: TargetSlurmPolicy) -> TargetSlurmPolicy:
    queues = MappingProxyType(
        {name: _freeze_queue(queue) for name, queue in policy.queues.items()}
    )
    inspect = policy.inspect
    if inspect is not None:
        inspect = _freeze_inspection_policy(inspect)
    return replace(policy, queues=queues, inspect=inspect)


def _freeze_target_access(access: TargetAccess) -> TargetAccess:
    return TargetAccess(
        max_jobs=access.max_jobs,
        shared_create=access.shared_create,
        queues=MappingProxyType(
            {
                name: QueueAccess(
                    environments=frozenset(entry.environments),
                    max_jobs=entry.max_jobs,
                    test=entry.test,
                    associations=entry.associations,
                    shared_use=entry.shared_use,
                )
                for name, entry in access.queues.items()
            }
        ),
        environment_limits=MappingProxyType(dict(access.environment_limits)),
    )


def _freeze_client_policy(policy: ClientSlurmPolicy) -> ClientSlurmPolicy:
    return ClientSlurmPolicy(
        resource_limits=MappingProxyType(
            {
                t: MappingProxyType(dict(v))
                for t, v in policy.resource_limits.items()
            }
        ),
        access=MappingProxyType(
            {
                target: _freeze_target_access(access)
                for target, access in policy.access.items()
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


def _ordered_stage(stage: SlurmStageConfig) -> dict[str, Any]:
    """Order-sensitive stage form for the plan digest (matches rendered argv)."""
    return {
        "account": stage.account,
        "mapping": [
            [str(key), _jsonable(stage.mapping[key])] for key in stage.mapping
        ],
        "options": [
            [str(key), _jsonable(stage.options[key])] for key in stage.options
        ],
    }


def _ordered_stages(stages: Mapping[str, SlurmStageConfig]) -> dict[str, Any]:
    return {name: _ordered_stage(stage) for name, stage in sorted(stages.items())}


def _canonical_stages(stages: Mapping[str, SlurmStageConfig]) -> dict[str, Any]:
    return {name: _canonical_stage(stage) for name, stage in sorted(stages.items())}


def _canonical_recipe(recipe: Any) -> dict[str, Any] | None:
    if recipe is None:
        return None
    values: dict[str, Any] = {}
    mapping = recipe if isinstance(recipe, Mapping) else None
    for field_name, attr_name in (
        ("image", "image"),
        ("gpus", "gpus"),
        ("sandbox", "sandbox"),
        ("build_location", "build_location"),
        ("architecture", "architecture"),
        ("container_user", "container_user"),
        ("root_mode", "root_mode"),
        ("clean_image", "clean_image"),
        ("image_digest", "image_digest"),
        ("build_revision", "build_revision"),
    ):
        if mapping is not None:
            value = mapping.get(attr_name, mapping.get(field_name))
        else:
            value = getattr(recipe, attr_name, None)
        if isinstance(value, (tuple, list, set, frozenset)):
            value = list(value)
        values[field_name] = value
    return values


def _canonical_queue_environment(environment: QueueEnvironment) -> dict[str, Any]:
    return {
        "name": environment.name,
        "image": environment.image,
        "gpus": list(environment.gpus),
        "sandbox": environment.sandbox,
        "build_location": environment.build_location,
        "architecture": environment.architecture,
        "host_key_sha256": environment.host_key_sha256,
        "container_user": environment.container_user,
        "root_mode": environment.root_mode,
        "clean_image": environment.clean_image,
        "image_digest": environment.image_digest,
        "build_revision": environment.build_revision,
        "nodes": environment.nodes,
        "gpus_per_node": environment.gpus_per_node,
        "cpus_per_node": environment.cpus_per_node,
        "mem_per_node_mib": environment.mem_per_node_mib,
        "walltime_minutes": environment.walltime_minutes,
        "defaults_origin": dict(environment.defaults_origin),
    }


def _canonical_test(test: TestPolicy | None) -> dict[str, Any] | None:
    if test is None:
        return None
    return {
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


def _canonical_target_base(target: TargetConfig) -> dict[str, Any]:
    node = target.node
    allocation = target.allocation
    slurm = target.slurm
    container = target.container
    recipes = getattr(target, "environment_recipes", None) or {}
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
        "container": (
            {
                "runtime": container.runtime,
                "storage_root": container.storage_root,
                "image": container.image,
                "gpus": list(container.gpus),
                "host_home": container.host_home,
                "sandbox": container.sandbox,
                "build_location": container.build_location,
            }
            if container is not None
            else None
        ),
        "container_user": target.container_user,
        "home_base": target.home_base,
        "clean_home": target.clean_home,
        "root_mode": target.root_mode,
        "environment_recipes": {
            name: _canonical_recipe(recipe)
            for name, recipe in sorted(
                recipes.items(), key=lambda kv: str(kv[0])
            )
        },
    }


def _canonical_target_policy(policy: TargetSlurmPolicy) -> dict[str, Any]:
    queues: dict[str, Any] = {}
    for name in sorted(policy.queues):
        queue = policy.queues[name]
        if isinstance(queue, StubQueue):
            queues[name] = {
                "kind": "stub",
                "name": queue.name,
                "partition": queue.partition,
                "explicit_partition": queue.explicit_partition,
                "test": _canonical_test(queue.test),
            }
            continue
        queue_canonical: dict[str, Any] = {
            "kind": "queue",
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
            "environments": {
                env_name: _canonical_queue_environment(env)
                for env_name, env in sorted(queue.environments.items())
            },
            "default_environment": queue.default_environment,
            "provision_env": {
                "login": list(queue.provision_env.login),
                "compute": list(queue.provision_env.compute),
            },
            "test": _canonical_test(queue.test),
        }
        placement_policy = getattr(queue, "placement", None)
        placement_mode = getattr(placement_policy, "mode", "allow")
        placement_fields = {
            "allowed_constraints": getattr(
                placement_policy, "allowed_constraints", None
            ),
            "nodelist_nodes": getattr(placement_policy, "nodelist_nodes", None),
            "excludable_nodes": getattr(
                placement_policy, "excludable_nodes", None
            ),
        }
        # Omit a default unrestricted policy so configs without placement
        # configuration keep their prior policy revision. Any other mode or
        # configured key (including an explicit empty list) serializes the
        # effective mode and rotates the revision.
        if placement_mode != "allow" or any(
            value is not None for value in placement_fields.values()
        ):
            queue_canonical["placement"] = {
                "mode": placement_mode,
                **{
                    key: None if value is None else list(value)
                    for key, value in placement_fields.items()
                },
            }
        queues[name] = queue_canonical
    inspect = None
    if policy.inspect is not None:
        inspect = {
            "operations": sorted(policy.inspect.operations),
            "timeout_seconds": policy.inspect.timeout_seconds,
            "max_output_bytes": policy.inspect.max_output_bytes,
            "cache_seconds": policy.inspect.cache_seconds,
            "fields": sorted(policy.inspect.fields),
            "accounting_lookback_seconds": (
                policy.inspect.accounting_lookback_seconds
            ),
        }
    return {
        "cluster_id": policy.cluster_id,
        "resource_pool": policy.resource_pool,
        "default_queue": policy.default_queue,
        "shared_queue": policy.shared_queue,
        "inspect": inspect,
        "queues": queues,
    }


def _canonical_client_policy(policy: ClientSlurmPolicy) -> dict[str, Any]:
    return {
        "resource_limits": {
            p: dict(sorted(v.items()))
            for p, v in sorted(policy.resource_limits.items())
        },
        "access": {
            target: {
                "max_jobs": access.max_jobs,
                "shared_create": access.shared_create,
                "queues": {
                    queue: {
                        "environments": sorted(entry.environments),
                        "max_jobs": entry.max_jobs,
                        "test": entry.test,
                        "associations": entry.associations,
                        "shared_use": entry.shared_use,
                    }
                    for queue, entry in sorted(access.queues.items())
                },
                "environment_limits": dict(
                    sorted(access.environment_limits.items())
                ),
            }
            for target, access in sorted(policy.access.items())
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
    config_version: int = 2,
    presets: ResolvedPresetPolicy | None = None,
) -> PolicyRevision:
    canonical = {
        "config_version": config_version,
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
    if presets is not None and (presets.definitions or presets.grants):
        canonical["presets"] = presets.canonical_payload()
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
    capability_version: int = CAPABILITY_VERSION
    queue_environments: bool = False
    config_versions: tuple[int, ...] = (2,)
    environment_support: bool = False
    presets: Mapping[str, object] = field(default_factory=_empty_map)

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
            "capability_version": self.capability_version,
            "queue_environments": self.queue_environments,
            "config_versions": list(self.config_versions),
            "environment_support": self.environment_support,
            "presets": _jsonable(self.presets),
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
    config_version: int = 2
    presets: ResolvedPresetPolicy = field(
        default_factory=ResolvedPresetPolicy.empty
    )

    def __post_init__(self) -> None:
        if type(self.config_version) is not int or self.config_version != 2:
            raise ConfigError("PolicySnapshot config_version must be 2")

    def capabilities(
        self,
        principal: str,
        target: str,
        *,
        environment_support: bool = False,
    ) -> CapabilitySet:
        return _capabilities(
            self,
            principal,
            target,
            environment_support=environment_support,
        )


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
    config_version = getattr(config, "config_version", 2)
    if isinstance(config_version, bool) or not isinstance(config_version, int):
        raise ConfigError("config_version must be an integer")
    if config_version != 2:
        raise ConfigError(f"unsupported config_version {config_version!r}; only 2 is supported")
    base_revision = _compute_policy_revision(
        config,
        targets,
        clients,
        pools,
        draft_defaults,
        pagination,
        config_version,
    )
    base = PolicySnapshot(
        revision=base_revision,
        config=config,
        targets=_readonly(targets),
        clients=_readonly(clients),
        pools=_readonly(pools),
        draft_defaults=draft_defaults,
        pagination=pagination,
        config_version=config_version,
        presets=ResolvedPresetPolicy.empty(),
    )
    raw_definitions = getattr(config, "preset_definitions", None)
    if raw_definitions is None:
        preset_definitions: Mapping[str, PresetDefinition] = MappingProxyType({})
    elif isinstance(raw_definitions, Mapping):
        preset_definitions = raw_definitions
    else:
        raise ConfigError("config preset_definitions must be a mapping")
    preset_grants = presets_module.grants_from_config(config)
    if not preset_definitions and not preset_grants:
        return base
    resolved_presets = presets_module.resolve_preset_policy(
        base, preset_definitions, preset_grants
    )
    revision = _compute_policy_revision(
        config,
        targets,
        clients,
        pools,
        draft_defaults,
        pagination,
        config_version,
        presets=resolved_presets,
    )
    return PolicySnapshot(
        revision=revision,
        config=config,
        targets=base.targets,
        clients=base.clients,
        pools=base.pools,
        draft_defaults=draft_defaults,
        pagination=pagination,
        config_version=config_version,
        presets=resolved_presets,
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
    environment: str | None = None
    # Canonical names of explicitly supplied wire fields ("queue",
    # "environment", "walltime", "overrides.nodes", ...).  Empty means
    # programmatic callers; presence is then inferred from non-None fields and
    # override keys.  An authoritative non-empty set keeps explicit nulls from
    # being silently treated as omitted.
    supplied: frozenset[str] = field(default_factory=frozenset)
    # Optional raw supplied values for locked-path diagnostics.  Values may be
    # None to represent an explicit JSON null; they are never hashed into plan
    # identity except through the normalized accepted value.
    raw_supplied: Mapping[str, object] = field(default_factory=dict)
    # Additive headless/workspace request fields.  The gateway normalizes
    # command/env into tuples; validation also accepts lists/mappings for
    # programmatic callers.
    run_mode: str | None = None
    run_command: object = None
    run_env: object = None
    run_cwd: str | None = None
    workspace_scope: str | None = None
    workspace_mode: str | None = None
    # Additive explicit data-mount selection (independent of presets/--set).
    # ``data_handles`` is the caller's normalized/sorted handle list; the
    # optional ``data_plan`` carries the already-authorized DataMountPlan from
    # the data-access service (mounts, effective mode, audience, digest).
    data_handles: object = None
    data_plan: object = None
    # Additive per-job reader flag: reuse the prepared Apptainer fakeroot
    # writable sandbox read-only with a per-job tmpfs overlay instead of
    # starting it writable under the sandbox lock.  Absent/false keeps every
    # existing plan and digest unchanged.
    prepared_sandbox: bool = False


@dataclass(frozen=True)
class SelectorResolution:
    """Result of resolving a requested selector against one frozen snapshot."""

    selector: str
    physical_target: str
    preset_alias: str | None
    binding: PresetBinding | None
    grant: PresetGrant | None
    fixed_pair: bool
    resolved_preset: ResolvedPreset | None
    candidates: tuple[tuple[str, str], ...] | None = None


@dataclass(frozen=True)
class PlanScope:
    """Server-created authorization scope threaded through internal checks."""

    principal: str
    requested_selector: str
    physical_target: str
    preset_alias: str | None
    preset_binding: PresetBinding | None
    authorized_pair: tuple[str | None, str | None] | None
    fixed_pair: bool
    preset_candidates: tuple[tuple[str, str], ...] | None = None


@dataclass(frozen=True)
class SubmitBinding:
    """Per-job identity bound into a canonical managed SUBMIT rendering."""

    managed_job_id: str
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
    # Additive per-job binding fields.  ``None`` for a plan template or a
    # test-only rendering; all three are set on a canonical managed submission.
    managed_job_id: str | None = None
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
    environment: str | None = None
    deployment_id: str | None = None
    deployment_digest: str | None = None
    recipe_build_revision: str | None = None
    container_user: str | None = None
    root_mode: str | None = None
    clean_image: str | None = None
    image_digest: str | None = None
    clean_source: str | None = None
    derived_source_revision: str | None = None
    available_root_modes: Mapping[str, str] = field(default_factory=_empty_map)
    home_base: str | None = None
    defaults_origin: Mapping[str, str] = field(default_factory=_empty_map)
    requested_selectors: Mapping[str, object] = field(default_factory=_empty_map)
    # Frozen concrete queue ceilings for authorized canonical v2 runnable
    # previews.  None for stubs and synthetic test probes.
    # Not an input to any signed plan digest or rendered argv.
    queue_limits: Mapping[str, object] | None = field(
        default=None, repr=False, compare=False
    )
    # Additive locked-preset identity.  All fields stay None/empty for direct
    # requests; alias requests carry the requested selector (alias), the
    # resolved alias, canonical explicit locks and frozen digests.
    selector: str | None = None
    preset_alias: str | None = None
    preset_locks: Mapping[str, object] = field(default_factory=_empty_map)
    preset_binding_digest: str | None = None
    preset_lock_digest: str | None = None
    preset_parent_chain: tuple[str, ...] = ()
    # Additive headless/workspace execution attributes.  They stay empty/None
    # for legacy interactive jobs so existing plan/intent digests do not rotate.
    run_mode: str | None = None
    run_command: tuple[str, ...] = ()
    run_env: tuple[tuple[str, str], ...] = ()
    run_cwd: str | None = None
    workspace_scope: str | None = None
    workspace_mode: str | None = None
    workspace_dir: str | None = None
    # Additive explicit data-mount selection.  Empty/None defaults preserve
    # existing plan/intent digests for requests without data handles.
    data_handles: tuple[str, ...] = ()
    data_mounts: tuple[Mapping[str, object], ...] = ()
    data_audience: tuple[str, ...] = ()
    data_plan_digest: str | None = None
    # Canonical agent placement overrides (constraint/exclude/nodelist) that
    # were applied to the effective sbatch stage.  Empty for plans without
    # placement overrides.  The effective stage options and digests carry the
    # rendered values; this preserves the raw normalized override view.
    placement_overrides: Mapping[str, str] = field(
        default_factory=_empty_map, repr=False, compare=False
    )
    # Additive per-job reader flag.  False for every ordinary writer plan so
    # existing plan/intent digests do not rotate.
    prepared_sandbox: bool = False


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

_DATA_MOUNT_FIELDS = (
    "handle",
    "grant_id",
    "native_path",
    "mount_path",
    "access",
    "resource_revision",
    "grant_revision",
)
_DATA_PLAN_DIGEST_RE = re.compile(r"^(?:sha256:)?[0-9a-f]{64}$")
_DATA_GRANT_ID_RE = re.compile(r"^dgrant_[A-Za-z0-9_-]{16,64}$")


def normalize_data_handles(value: object) -> tuple[str, ...]:
    """Validate/normalize the explicit data-handle selection contract-wise."""
    if value is None:
        return ()
    try:
        from .schemas.data import normalize_handles
    except ImportError as exc:  # pragma: no cover
        raise _invalid_request("data_handles are not supported") from exc
    try:
        normalized = normalize_handles(value)
    except (ValueError, TypeError) as exc:
        raise _invalid_request("invalid data_handles") from exc
    if not isinstance(normalized, tuple) or any(
        not isinstance(item, str) or not item for item in normalized
    ):
        raise _invalid_request("invalid data_handles")
    return normalized


def _mount_field(spec: object, name: str, default: object = None) -> object:
    if isinstance(spec, Mapping):
        return spec.get(name, default)
    return getattr(spec, name, default)


def _plan_mount_payload(spec: object) -> dict[str, object]:
    payload: dict[str, object] = {}
    for name in _DATA_MOUNT_FIELDS:
        value = _mount_field(spec, name)
        if name in ("native_path", "mount_path"):
            if (
                not isinstance(value, str)
                or not value.startswith("/")
                or ".." in value.split("/")
                or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value)
            ):
                raise _invalid_request("data_plan mount path is invalid")
        elif name == "access":
            if value not in ("ro", "rw"):
                raise _invalid_request("data_plan mount access is invalid")
        elif name in ("resource_revision", "grant_revision"):
            if (
                isinstance(value, bool)
                or not isinstance(value, int)
                or value < 1
            ):
                raise _invalid_request("data_plan mount revision is invalid")
        elif name == "handle":
            if not isinstance(value, str) or not value:
                raise _invalid_request("data_plan mount handle is invalid")
        elif name == "grant_id":
            if not isinstance(value, str) or not _DATA_GRANT_ID_RE.match(value):
                raise _invalid_request("data_plan mount grant_id is invalid")
        payload[name] = value
    availability = _mount_field(spec, "availability", "unchecked")
    if availability not in ("unchecked", "verified_on_route", "verified_at_start"):
        raise _invalid_request("data_plan mount availability is invalid")
    payload["availability"] = availability
    label = _mount_field(spec, "label", None)
    if label is not None:
        if not isinstance(label, str):
            raise _invalid_request("data_plan mount label is invalid")
        payload["label"] = label
    return payload


def _normalize_data_plan_selection(
    raw_plan: object, handles: tuple[str, ...]
) -> dict[str, object]:
    if raw_plan is None:
        return {
            "data_mounts": (),
            "data_audience": (),
            "data_plan_digest": None,
        }
    try:
        from .schemas.data import DataMountPlan
    except ImportError as exc:  # pragma: no cover
        raise _invalid_request("data plan validation is unavailable") from exc
    if not isinstance(raw_plan, DataMountPlan) and not (
        hasattr(raw_plan, "handles") and hasattr(raw_plan, "mounts")
    ):
        raise _invalid_request("data_plan must be a DataMountPlan")
    plan_handles_raw = getattr(raw_plan, "handles", ())
    plan_handles = tuple(plan_handles_raw or ())
    if plan_handles != handles:
        raise _invalid_request("data_plan handles do not match data_handles")
    if not handles:
        return {
            "data_mounts": (),
            "data_audience": (),
            "data_plan_digest": None,
        }
    raw_mounts = tuple(getattr(raw_plan, "mounts", ()) or ())
    mounts = tuple(_plan_mount_payload(spec) for spec in raw_mounts)
    if tuple(str(item["handle"]) for item in mounts) != handles:
        raise _invalid_request("data_plan mounts do not match data_handles")
    raw_audience = tuple(getattr(raw_plan, "audience", ()) or ())
    if any(not isinstance(item, str) or not item for item in raw_audience):
        raise _invalid_request("data_plan audience is invalid")
    audience = tuple(sorted(set(raw_audience)))
    digest = getattr(raw_plan, "digest", None)
    if digest is not None:
        if not isinstance(digest, str) or not _DATA_PLAN_DIGEST_RE.match(digest):
            raise _invalid_request("data_plan digest is invalid")
    return {
        "data_mounts": tuple(
            MappingProxyType(dict(item)) for item in mounts
        ),
        "data_audience": audience,
        "data_plan_digest": digest,
    }


def _normalize_data_selection(request: PlanInput) -> dict[str, object]:
    handles = normalize_data_handles(request.data_handles)
    if not handles:
        if request.data_plan is not None:
            plan_handles = tuple(
                getattr(request.data_plan, "handles", ()) or ()
            )
            plan_mounts = tuple(
                getattr(request.data_plan, "mounts", ()) or ()
            )
            if plan_handles or plan_mounts:
                raise _invalid_request(
                    "data_plan must be empty when data_handles is empty"
                )
        return {
            "data_handles": (),
            "data_mounts": (),
            "data_audience": (),
            "data_plan_digest": None,
        }
    plan_fields = _normalize_data_plan_selection(
        request.data_plan, handles
    )
    return {"data_handles": handles, **plan_fields}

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
    if not value.startswith("/") or not _MANAGED_PATH_RE.fullmatch(value):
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
            or not ident.fullmatch(value)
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
        or not re.fullmatch(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$", job_id)
        or job_id in (".", "..")
    ):
        raise PlanInvalid("managed job id is invalid")
    settings_path = validate_managed_settings_path(binding.settings_path)
    canonical_job_name = managed_job_name(job_id)
    job_name = (
        binding.job_name
        if binding.job_name is not None
        else canonical_job_name
    )
    if (
        not isinstance(job_name, str)
        or not _JOB_NAME_RE.fullmatch(job_name)
        or not _CANONICAL_MANAGED_JOB_NAME_RE.fullmatch(job_name)
        or job_name != canonical_job_name
    ):
        raise PlanInvalid("job name is not the canonical managed job name")
    normalized = SubmitBinding(
        managed_job_id=job_id,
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


def request_supplied_fields(request: PlanInput) -> frozenset[str]:
    """Return the authoritative set of explicitly supplied request fields.

    A non-empty ``PlanInput.supplied`` is authoritative.  An empty/frozenset
    (programmatic callers) infers presence from non-None fields and override
    keys.  Canonical wire names are ``queue``, ``environment``, ``walltime``
    and ``overrides.<key>``; bare override keys are tolerated on input.
    """
    if not isinstance(request, PlanInput):
        raise _invalid_request("request must be a PlanInput object")
    raw = getattr(request, "supplied", frozenset())
    if raw is None:
        raw = frozenset()
    if isinstance(raw, str) or not isinstance(
        raw, (frozenset, set, tuple, list)
    ):
        raise _invalid_request("supplied fields must be a set of field names")
    names: set[str] = set()
    for name in raw:
        if not isinstance(name, str) or not name:
            raise _invalid_request("supplied fields must be non-empty strings")
        names.add(name)
    if names:
        return frozenset(names)
    inferred: set[str] = set()
    if request.queue is not None:
        inferred.add("queue")
    if request.environment is not None:
        inferred.add("environment")
    if request.walltime is not None:
        inferred.add("walltime")
    if getattr(request, "data_handles", None) is not None:
        inferred.add("data_handles")
    if isinstance(request.overrides, Mapping):
        for key in request.overrides:
            if isinstance(key, str):
                inferred.add(f"overrides.{key}")
    return frozenset(inferred)


_ALLOWED_SUPPLIED_NAMES = frozenset(
    {"queue", "environment", "walltime", "data_handles"}
    | {f"overrides.{key}" for key in _ALLOWED_OVERRIDE_KEYS}
    | set(_ALLOWED_OVERRIDE_KEYS)
)


def _validate_supplied_metadata(request: PlanInput, supplied: frozenset[str]) -> None:
    unknown = sorted(name for name in supplied if name not in _ALLOWED_SUPPLIED_NAMES)
    if unknown:
        raise _invalid_request(f"unsupported supplied field {unknown[0]!r}")
    raw_supplied = getattr(request, "raw_supplied", None)
    if raw_supplied is not None and not isinstance(raw_supplied, Mapping):
        raise _invalid_request("raw_supplied must be an object")


def _supplied_has(supplied: frozenset[str], field: str) -> bool:
    if field in supplied:
        return True
    if field in _ALLOWED_OVERRIDE_KEYS and f"overrides.{field}" in supplied:
        return True
    return False


def _raw_supplied_lookup(
    raw_supplied: Mapping[str, object], *names: str
) -> tuple[bool, object]:
    for name in names:
        if name in raw_supplied:
            return True, raw_supplied[name]
    return False, None


def selector_state(
    name_or_none: str | None, supplied: bool
) -> Mapping[str, object]:
    """Preserve selector omission vs naming and reject explicit null/wrong types."""
    if supplied:
        if name_or_none is None:
            raise _invalid_request(
                "an explicitly supplied selector must be a non-null string"
            )
        if not isinstance(name_or_none, str):
            raise _invalid_request("selector must be a string")
        return {"named": name_or_none}
    if name_or_none is None:
        return {"omitted": True}
    if not isinstance(name_or_none, str):
        raise _invalid_request("selector must be a string")
    return {"named": name_or_none}


def _authorize_target(
    snapshot: PolicySnapshot,
    principal: str,
    target: str,
    *,
    scope: PlanScope | None = None,
) -> tuple[ClientConfig, TargetConfig]:
    if (
        scope is not None
        and scope.preset_alias is not None
        and scope.physical_target != target
    ):
        raise _not_found()
    target_config = snapshot.config.targets.get(target)
    if target_config is None:
        raise _not_found()
    client_config = snapshot.config.clients.get(principal)
    if client_config is None:
        raise PolicyDenied("target access denied")
    allowed = client_config.may_access(target)
    if not allowed:
        client_policy = snapshot.clients.get(principal)
        if client_policy is not None and target in client_policy.access:
            allowed = True
    if not allowed:
        raise PolicyDenied("target access denied")
    return client_config, target_config


def _preset_anchor_for(
    snapshot: PolicySnapshot, principal: str, target: str
) -> tuple[object | None, int]:
    client_policy = snapshot.clients.get(principal)
    if client_policy is None:
        return None, 0
    access_map = getattr(client_policy, "access", None)
    if not isinstance(access_map, Mapping):
        return None, 0
    entry = access_map.get(target)
    if entry is None:
        return None, 0
    raw_max = getattr(entry, "max_jobs", 1)
    if raw_max is None:
        raw_max = 1
    if (
        isinstance(raw_max, bool)
        or not isinstance(raw_max, int)
        or raw_max < 0
        or raw_max > MAX_POLICY_COUNT
    ):
        return entry, 0
    return entry, raw_max


def _preset_grant_anchor_ok(
    snapshot: PolicySnapshot,
    principal: str,
    resolved: ResolvedPreset,
    grant: PresetGrant | None,
) -> bool:
    if grant is None or grant.client_id != principal or grant.alias != resolved.alias:
        return False
    if (
        isinstance(grant.max_jobs, bool)
        or not isinstance(grant.max_jobs, int)
        or grant.max_jobs <= 0
    ):
        return False
    if snapshot.config.clients.get(principal) is None:
        return False
    if resolved.target not in snapshot.config.targets:
        return False
    if resolved.target not in snapshot.targets:
        return False
    entry, ceiling = _preset_anchor_for(snapshot, principal, resolved.target)
    if entry is None or ceiling <= 0 or grant.max_jobs > ceiling:
        return False
    return True


def _preset_fixed_pair_authorized(
    snapshot: PolicySnapshot,
    principal: str,
    resolved: ResolvedPreset,
    grant: PresetGrant | None,
    *,
    candidates: tuple[tuple[str, str], ...] | None = None,
) -> bool:
    if not resolved.is_fixed_pair:
        return False
    if not _preset_grant_anchor_ok(snapshot, principal, resolved, grant):
        return False
    if candidates is not None and (
        resolved.queue,
        resolved.environment,
    ) not in set(candidates):
        return False
    target_policy = snapshot.targets.get(resolved.target)
    if target_policy is None:
        return False
    queues = getattr(target_policy, "queues", None) or {}
    profile = queues.get(resolved.queue) if resolved.queue is not None else None
    if not isinstance(profile, QueueProfile):
        return False
    environments = getattr(profile, "environments", None) or {}
    if resolved.environment not in environments:
        return False
    client_policy = snapshot.clients.get(principal)
    access_map = getattr(client_policy, "access", None)
    if not isinstance(access_map, Mapping):
        return False
    access = access_map.get(resolved.target)
    if access is None:
        return False
    _entry, ceiling = _preset_anchor_for(snapshot, principal, resolved.target)
    direct_queues = getattr(access, "queues", None)
    if isinstance(direct_queues, Mapping) and resolved.queue in direct_queues:
        queue_entry = direct_queues[resolved.queue]
        if queue_entry is None:
            return False
        envs = getattr(queue_entry, "environments", ()) or ()
        if isinstance(envs, str) or resolved.environment not in envs:
            return False
        raw_max = getattr(queue_entry, "max_jobs", None)
        if raw_max is None:
            effective_queue_max = ceiling
        elif (
            isinstance(raw_max, bool)
            or not isinstance(raw_max, int)
            or raw_max < 0
        ):
            return False
        else:
            effective_queue_max = min(raw_max, ceiling)
        if effective_queue_max <= 0:
            return False
    return True


def _preset_open_authorized_pairs(
    snapshot: PolicySnapshot,
    principal: str,
    resolved: ResolvedPreset,
    grant: PresetGrant | None,
    *,
    candidates: tuple[tuple[str, str], ...] | None = None,
) -> tuple[tuple[str, str], ...]:
    if not _preset_grant_anchor_ok(snapshot, principal, resolved, grant):
        return ()
    candidate_set = set(candidates) if candidates is not None else None
    target_policy = snapshot.targets.get(resolved.target)
    if target_policy is None:
        return ()
    queues = getattr(target_policy, "queues", None) or {}
    client_policy = snapshot.clients.get(principal)
    access_map = getattr(client_policy, "access", None)
    if not isinstance(access_map, Mapping):
        return ()
    access = access_map.get(resolved.target)
    if access is None:
        return ()
    _entry, ceiling = _preset_anchor_for(snapshot, principal, resolved.target)
    direct_queues = getattr(access, "queues", None)
    if not isinstance(direct_queues, Mapping):
        return ()
    pairs: list[tuple[str, str]] = []
    for queue_name in sorted(direct_queues, key=str):
        if resolved.queue is not None and queue_name != resolved.queue:
            continue
        profile = queues.get(queue_name)
        if not isinstance(profile, QueueProfile):
            continue
        queue_entry = direct_queues[queue_name]
        if queue_entry is None:
            continue
        raw_max = getattr(queue_entry, "max_jobs", None)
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
        envs = getattr(queue_entry, "environments", ()) or ()
        if isinstance(envs, str):
            continue
        profile_envs = getattr(profile, "environments", None) or {}
        for environment_name in sorted(envs, key=str):
            if (
                resolved.environment is not None
                and environment_name != resolved.environment
            ):
                continue
            if environment_name not in profile_envs:
                continue
            pair = (queue_name, environment_name)
            if candidate_set is not None and pair not in candidate_set:
                continue
            if pair not in pairs:
                pairs.append(pair)
    return tuple(sorted(pairs))


def preset_pair_authorized(
    scope: PlanScope,
    client_policy: ClientSlurmPolicy,
    target_policy: TargetSlurmPolicy,
    queue: str,
    environment: str,
) -> bool:
    """Whether one concrete (queue, environment) pair is authorized for an alias.

    Fixed-pair aliases need the grant/anchor represented by the server-created
    scope plus an optional direct queue-entry constraint when the client has an
    explicit direct entry for that same queue.  Open aliases require the full
    direct pair authorization (queue entry, environment grant, positive
    effective queue budget) intersected with the alias locks.  This helper is
    deliberately separate from budget lookup and never treats an absent direct
    queue entry as denial of a fixed pair.
    """
    if not isinstance(scope, PlanScope) or scope.preset_alias is None:
        return False
    if not isinstance(queue, str) or not isinstance(environment, str):
        return False
    binding = scope.preset_binding
    if binding is None:
        return False
    if scope.preset_candidates is not None and (
        queue,
        environment,
    ) not in set(scope.preset_candidates):
        return False
    locked_queue = binding.queue
    locked_environment = binding.environment
    access_map = getattr(client_policy, "access", None)
    if not isinstance(access_map, Mapping):
        return False
    access = access_map.get(scope.physical_target)
    if access is None:
        return False
    raw_ceiling = getattr(access, "max_jobs", 1)
    if raw_ceiling is None:
        raw_ceiling = 1
    if (
        isinstance(raw_ceiling, bool)
        or not isinstance(raw_ceiling, int)
        or raw_ceiling <= 0
    ):
        return False
    ceiling = raw_ceiling
    policy_queues = getattr(target_policy, "queues", None) or {}
    direct_queues = getattr(access, "queues", None)
    if scope.fixed_pair:
        if locked_queue is None or locked_environment is None:
            return False
        if queue != locked_queue or environment != locked_environment:
            return False
        profile = policy_queues.get(queue)
        if not isinstance(profile, QueueProfile):
            return False
        env_map = getattr(profile, "environments", None) or {}
        if environment not in env_map:
            return False
        if isinstance(direct_queues, Mapping) and queue in direct_queues:
            entry = direct_queues[queue]
            if entry is None:
                return False
            envs = getattr(entry, "environments", ()) or ()
            if isinstance(envs, str) or environment not in envs:
                return False
            raw_max = getattr(entry, "max_jobs", None)
            if raw_max is None:
                effective_queue_max = ceiling
            elif (
                isinstance(raw_max, bool)
                or not isinstance(raw_max, int)
                or raw_max < 0
            ):
                return False
            else:
                effective_queue_max = min(raw_max, ceiling)
            if effective_queue_max <= 0:
                return False
        return True
    # Open pair: direct queue visibility and environment grant plus lock
    # intersection.
    if locked_queue is not None and queue != locked_queue:
        return False
    if locked_environment is not None and environment != locked_environment:
        return False
    if not isinstance(direct_queues, Mapping):
        return False
    entry = direct_queues.get(queue)
    if entry is None:
        return False
    envs = getattr(entry, "environments", ()) or ()
    if isinstance(envs, str) or environment not in envs:
        return False
    raw_max = getattr(entry, "max_jobs", None)
    if raw_max is None:
        effective_queue_max = ceiling
    elif (
        isinstance(raw_max, bool)
        or not isinstance(raw_max, int)
        or raw_max < 0
    ):
        return False
    else:
        effective_queue_max = min(raw_max, ceiling)
    if effective_queue_max <= 0:
        return False
    profile = policy_queues.get(queue)
    if not isinstance(profile, QueueProfile):
        return False
    env_map = getattr(profile, "environments", None) or {}
    if environment not in env_map:
        return False
    return True


def resolve_selector(
    snapshot: PolicySnapshot,
    principal: str,
    selector: str,
    *,
    kind: str = "private",
    mode: str = "preview",
    operation: str = "preview",
) -> SelectorResolution:
    """Resolve one requested selector against a single frozen snapshot.

    Physical selectors use the unchanged direct authorization.  Known preset
    aliases require a grant, physical anchor and fixed/open pair authorization;
    alias use is limited to private preview/submit, denied surfaces return
    ``operation_denied`` for an authorized alias and non-enumerating
    ``not_found`` otherwise.  Alias failure never falls back to direct access.
    """
    if not isinstance(snapshot, PolicySnapshot):
        raise _invalid_request("snapshot must be a PolicySnapshot")
    if not isinstance(principal, str) or not principal.strip():
        raise _invalid_request("principal must be a non-empty string")
    if not isinstance(selector, str):
        raise _invalid_request("target must be a string")
    presets_policy = getattr(snapshot, "presets", None)
    definitions = (
        getattr(presets_policy, "definitions", None)
        if presets_policy is not None
        else None
    )
    if not isinstance(definitions, Mapping):
        definitions = {}
    if selector not in definitions:
        _authorize_target(snapshot, principal, selector)
        return SelectorResolution(
            selector=selector,
            physical_target=selector,
            preset_alias=None,
            binding=None,
            grant=None,
            fixed_pair=False,
            resolved_preset=None,
        )
    resolved = definitions[selector]
    binding = presets_module.make_preset_binding(resolved)
    candidates_for = getattr(presets_policy, "candidates_for", None)
    candidates = (
        candidates_for(selector) if callable(candidates_for) else None
    )
    grant = (
        presets_policy.get_grant(principal, selector)
        if presets_policy is not None
        else None
    )
    authorized_grant_anchor = _preset_grant_anchor_ok(
        snapshot, principal, resolved, grant
    )
    surface_allowed = (
        kind == "private"
        and mode in ("preview", "submit")
        and operation in ("preview", "submit")
    )
    if not surface_allowed:
        if authorized_grant_anchor:
            raise PolicyDenied("operation denied")
        raise _not_found()
    if not authorized_grant_anchor:
        raise _not_found()
    target_policy = snapshot.targets.get(resolved.target)
    if target_policy is None:
        raise _not_found()
    if resolved.is_fixed_pair:
        if not _preset_fixed_pair_authorized(
            snapshot,
            principal,
            resolved,
            grant,
            candidates=candidates,
        ):
            raise _not_found()
        fixed_pair = True
    else:
        if not _preset_open_authorized_pairs(
            snapshot,
            principal,
            resolved,
            grant,
            candidates=candidates,
        ):
            raise _not_found()
        fixed_pair = False
    return SelectorResolution(
        selector=selector,
        physical_target=resolved.target,
        preset_alias=selector,
        binding=binding,
        grant=grant,
        fixed_pair=fixed_pair,
        resolved_preset=resolved,
        candidates=candidates,
    )


def policy_enables_managed_submit(
    policy: TargetSlurmPolicy | None,
) -> bool:
    """Whether a target policy selects managed submission/shared semantics.

    A config v2 canonical target has queues (and usually a resource pool or
    fixed queues).
    """
    if policy is None:
        return False
    return bool(
        policy.resource_pool is not None
        or policy.default_queue is not None
        or policy.shared_queue is not None
        or policy.queues
    )


def slurm_config_enables_managed_submit(slurm: SlurmConfig | None) -> bool:
    """Fallback managed-submit check for targets built without a policy."""
    if slurm is None:
        return False
    return bool(
        slurm.resource_pool is not None
        or slurm.default_queue is not None
        or slurm.shared_queue is not None
        or slurm.queues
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
    supplied = request_supplied_fields(request)
    _validate_supplied_metadata(request, supplied)
    if request.queue is not None:
        if not isinstance(request.queue, str):
            raise _invalid_request("queue must be a string or omitted")
        try:
            validate_target_name(request.queue)
        except ConfigError as exc:
            raise _invalid_request("invalid queue alias") from exc
    elif _supplied_has(supplied, "queue"):
        raise _invalid_request("queue must be a string or omitted")
    if request.environment is not None:
        if not isinstance(request.environment, str):
            raise _invalid_request("environment must be a string or omitted")
        try:
            validate_target_name(request.environment)
        except ConfigError as exc:
            raise _invalid_request("invalid environment name") from exc
    elif _supplied_has(supplied, "environment"):
        raise _invalid_request("environment must be a string or omitted")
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
    elif _supplied_has(supplied, "walltime"):
        raise _invalid_request("walltime must be a duration string or omitted")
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
            if key == "gpus-per-node":
                if value < 0:
                    raise PlanInvalid(
                        "override 'gpus-per-node' must be a non-negative integer"
                    )
            elif value <= 0:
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
        elif key in _PLACEMENT_OVERRIDE_KEYS:
            if not isinstance(value, str):
                raise _invalid_request(f"override {key!r} must be a string")
            try:
                if key == "constraint":
                    normalized = placement_module.validate_constraint_expression(
                        value, None, field="override constraint"
                    )
                else:
                    normalized = placement_module.canonical_hostlist(
                        value, field=f"override {key}"
                    )
            except placement_module.PlacementError as exc:
                raise _invalid_request(
                    f"override {key!r} is not a valid placement filter"
                ) from exc
            normalized_overrides[key] = normalized
        else:  # mode
            if not isinstance(value, str) or value not in ALLOCATION_MODES:
                raise _invalid_request("override 'mode' is not a valid allocation mode")
            normalized_overrides[key] = value
    for key in _ALLOWED_OVERRIDE_KEYS:
        if key in request.overrides:
            continue
        if _supplied_has(supplied, key):
            if key in ("nodes", "gpus-per-node", "cpus-per-node"):
                raise _invalid_request(f"override {key!r} must be an integer")
            if key == "mem-per-node":
                raise _invalid_request("override 'mem-per-node' must be a memory quantity")
            if key in _PLACEMENT_OVERRIDE_KEYS:
                raise _invalid_request(f"override {key!r} must be a string")
            raise _invalid_request("override 'mode' is not a valid allocation mode")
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
    run_features = _validate_run_features(request)
    return {
        "walltime_minutes": walltime_minutes,
        "overrides": normalized_overrides,
        **run_features,
    }


def _validate_alias_envelope(request: PlanInput) -> frozenset[str]:
    """Validate identity/envelope fields before alias authorization.

    Queue/environment/walltime/override *values* are validated later with
    lock-aware normalization so an unsupported precision or explicit null on a
    locked path becomes ``PresetLocked`` rather than a generic schema error.
    """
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
    if not isinstance(request.overrides, Mapping):
        raise _invalid_request("overrides must be an object")
    for key in request.overrides:
        if not isinstance(key, str):
            raise _invalid_request("override keys must be strings")
        if key not in _ALLOWED_OVERRIDE_KEYS:
            raise _invalid_request(f"unsupported override field {key!r}")
        if key in _PLACEMENT_OVERRIDE_KEYS:
            raise _invalid_request(
                "placement overrides are not permitted for preset aliases"
            )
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
    supplied = request_supplied_fields(request)
    _validate_supplied_metadata(request, supplied)
    for supplied_name in supplied:
        base_name = (
            supplied_name[len("overrides.") :]
            if supplied_name.startswith("overrides.")
            else supplied_name
        )
        if base_name in _PLACEMENT_OVERRIDE_KEYS:
            raise _invalid_request(
                "placement overrides are not permitted for preset aliases"
            )
    return supplied


def _prepare_alias_request_inputs(
    request: PlanInput,
    resolution: SelectorResolution,
    supplied: frozenset[str],
) -> tuple[PlanScope, PlanInput, dict[str, object]]:
    resolved = resolution.resolved_preset
    binding = resolution.binding
    if resolved is None or binding is None:
        raise _not_found()
    raw_supplied = getattr(request, "raw_supplied", None)
    if raw_supplied is None:
        raw_supplied = {}
    if not isinstance(raw_supplied, Mapping):
        raise _invalid_request("raw_supplied must be an object")
    locks = resolved.locks
    request_locks = resolved.request_locks

    def _selector_field(
        field: str,
        current: object,
        lock_value: object | None,
        invalid_message: str,
    ) -> str | None:
        supplied_flag = (
            _supplied_has(supplied, field)
            or current is not None
            or field in raw_supplied
        )
        has_raw, raw_val = _raw_supplied_lookup(raw_supplied, field)
        if current is not None and has_raw and raw_val != current and lock_value is None:
            raise _invalid_request(f"conflicting {field} values")
        value = raw_val if has_raw else current
        if lock_value is not None:
            if not supplied_flag:
                return str(lock_value)
            equal, _normalized, reason = allocation_module.compare_request_value_to_lock(
                field, value, lock_value
            )
            if not equal:
                raise PresetLocked(field, reason or "value_conflict")
            if current is not None:
                equal_current, _normalized2, reason2 = (
                    allocation_module.compare_request_value_to_lock(
                        field, current, lock_value
                    )
                )
                if not equal_current:
                    raise PresetLocked(field, reason2 or "value_conflict")
            return str(lock_value)
        if not supplied_flag:
            return None
        if value is None:
            raise _invalid_request(invalid_message)
        if not isinstance(value, str):
            raise _invalid_request(invalid_message)
        try:
            validate_target_name(value)
        except ConfigError as exc:
            raise _invalid_request(invalid_message) from exc
        return value

    effective_queue = _selector_field(
        "queue", request.queue, resolved.queue, "queue must be a string or omitted"
    )
    effective_environment = _selector_field(
        "environment",
        request.environment,
        resolved.environment,
        "environment must be a string or omitted",
    )

    walltime_lock = locks.get("slurm.sbatch.time")
    walltime_supplied = (
        _supplied_has(supplied, "walltime")
        or request.walltime is not None
        or "walltime" in raw_supplied
    )
    has_raw_walltime, raw_walltime = _raw_supplied_lookup(raw_supplied, "walltime")
    walltime_value = raw_walltime if has_raw_walltime else request.walltime
    if (
        request.walltime is not None
        and has_raw_walltime
        and raw_walltime != request.walltime
        and walltime_lock is None
    ):
        raise _invalid_request("conflicting walltime values")
    walltime_minutes: int | None
    if walltime_lock is not None:
        if not walltime_supplied:
            walltime_minutes = int(walltime_lock)
        else:
            equal, _normalized, reason = allocation_module.compare_request_value_to_lock(
                "walltime", walltime_value, walltime_lock
            )
            if not equal:
                raise PresetLocked("slurm.sbatch.time", reason or "value_conflict")
            if request.walltime is not None:
                equal_current, _n2, reason2 = (
                    allocation_module.compare_request_value_to_lock(
                        "walltime", request.walltime, walltime_lock
                    )
                )
                if not equal_current:
                    raise PresetLocked(
                        "slurm.sbatch.time", reason2 or "value_conflict"
                    )
            walltime_minutes = int(walltime_lock)
    elif not walltime_supplied:
        walltime_minutes = None
    else:
        if walltime_value is None or not isinstance(walltime_value, str):
            raise _invalid_request(
                "walltime must be a duration string or omitted"
            )
        try:
            walltime_minutes = parse_duration_minutes_exact(
                walltime_value, where="walltime"
            )
        except ConfigError as exc:
            raise _invalid_request("invalid walltime") from exc

    explicit_normalized: dict[str, object] = {}
    override_keys = sorted(
        key
        for key in _ALLOWED_OVERRIDE_KEYS
        if key in request.overrides
        or _supplied_has(supplied, key)
        or f"overrides.{key}" in raw_supplied
        or key in raw_supplied
    )
    for key in override_keys:
        has_raw, raw_val = _raw_supplied_lookup(
            raw_supplied, f"overrides.{key}", key
        )
        current_present = key in request.overrides
        current_val = request.overrides.get(key) if current_present else None
        primary = current_val if current_present else (raw_val if has_raw else None)
        lock_path = presets_module.PRESET_OVERRIDE_KEY_TO_LOCK_PATH.get(key)
        lock_value = (
            request_locks.get(lock_path)
            if lock_path is not None and lock_path in request_locks
            else None
        )
        if lock_path is not None and lock_path in request_locks:
            equal, normalized, reason = allocation_module.compare_request_value_to_lock(
                key, primary, lock_value
            )
            if not equal:
                raise PresetLocked(lock_path, reason or "value_conflict")
            if current_present and has_raw:
                equal_raw, _n2, reason_raw = (
                    allocation_module.compare_request_value_to_lock(
                        key, raw_val, lock_value
                    )
                )
                if not equal_raw:
                    raise PresetLocked(
                        lock_path, reason_raw or "value_conflict"
                    )
            explicit_normalized[key] = normalized
        else:
            if current_present and has_raw and raw_val != current_val:
                raise _invalid_request(
                    f"conflicting override {key!r} values"
                )
            if key in ("nodes", "gpus-per-node", "cpus-per-node"):
                if isinstance(primary, bool) or not isinstance(primary, int):
                    raise _invalid_request(f"override {key!r} must be an integer")
                if key == "gpus-per-node":
                    if primary < 0:
                        raise PlanInvalid(
                            "override 'gpus-per-node' must be a non-negative integer"
                        )
                elif primary <= 0:
                    raise PlanInvalid(f"override {key!r} must be positive")
                if primary > MAX_POLICY_COUNT:
                    raise PlanInvalid(f"override {key!r} is out of range")
                explicit_normalized[key] = primary
            elif key == "mem-per-node":
                if isinstance(primary, bool) or not isinstance(primary, (int, str)):
                    raise _invalid_request(
                        "override 'mem-per-node' must be a memory quantity"
                    )
                try:
                    parsed = parse_memory_mib_exact(
                        primary, where="override mem-per-node"
                    )
                except ConfigError as exc:
                    raise PlanInvalid(
                        "override 'mem-per-node' is not a valid whole-MiB quantity"
                    ) from exc
                if parsed > MAX_POLICY_MEMORY_MIB:
                    raise PlanInvalid("override 'mem-per-node' is out of range")
                explicit_normalized[key] = parsed
            else:  # mode
                if not isinstance(primary, str) or primary not in ALLOCATION_MODES:
                    raise _invalid_request(
                        "override 'mode' is not a valid allocation mode"
                    )
                explicit_normalized[key] = primary

    allocation_request_locks = dict(
        presets_module.request_overrides_from_locks(request_locks)
    )
    try:
        merged_overrides = allocation_module.merge_preset_locks_into_request(
            explicit_normalized,
            request_locks=allocation_request_locks,
        )
    except allocation_module.PresetLockMismatch as exc:
        path = presets_module.canonical_path_for_override_key(exc.path) or exc.path
        raise PresetLocked(path, exc.reason or "value_conflict") from exc
    except ConfigError as exc:
        raise PlanInvalid(str(exc)) from exc

    effective_request = replace(
        request,
        target=resolution.physical_target,
        queue=effective_queue,
        environment=effective_environment,
        overrides=MappingProxyType(dict(merged_overrides)),
    )
    scope = PlanScope(
        principal=request.principal,
        requested_selector=resolution.selector,
        physical_target=resolution.physical_target,
        preset_alias=resolution.preset_alias,
        preset_binding=binding,
        authorized_pair=(resolved.queue, resolved.environment),
        fixed_pair=resolution.fixed_pair,
        preset_candidates=resolution.candidates,
    )
    normalized = {
        "walltime_minutes": walltime_minutes,
        "overrides": dict(merged_overrides),
        **_validate_run_features(request),
    }
    return scope, effective_request, normalized


def _selector_for(name: str | None) -> Mapping[str, object]:
    return {"omitted": True} if name is None else {"named": name}


def _requested_selectors_for(
    request: PlanInput,
) -> Mapping[str, object]:
    supplied = request_supplied_fields(request)
    queue_supplied = _supplied_has(supplied, "queue") or request.queue is not None
    environment_supplied = (
        _supplied_has(supplied, "environment")
        or request.environment is not None
    )
    return MappingProxyType(
        {
            "queue": selector_state(request.queue, queue_supplied),
            "environment": selector_state(
                request.environment, environment_supplied
            ),
        }
    )


def _run_features_payload(request: PlanInput) -> dict[str, object] | None:
    command = (
        tuple(request.run_command)
        if isinstance(request.run_command, (tuple, list))
        else ()
    )
    raw_env = request.run_env
    if isinstance(raw_env, Mapping):
        env_items = sorted((str(k), str(v)) for k, v in raw_env.items())
    elif isinstance(raw_env, (tuple, list)) and all(
        isinstance(item, (tuple, list)) and len(item) == 2
        for item in raw_env
    ):
        env_items = sorted((str(item[0]), str(item[1])) for item in raw_env)
    else:
        env_items = []
    if not (
        request.run_mode
        or command
        or env_items
        or request.run_cwd is not None
        or request.workspace_scope is not None
        or request.workspace_mode is not None
    ):
        return None
    return {
        "run_mode": request.run_mode,
        "command": list(command),
        "env": [[key, value] for key, value in env_items],
        "cwd": request.run_cwd,
        "workspace_scope": request.workspace_scope,
        "workspace_mode": request.workspace_mode,
    }


def _intent_digest_for(
    request: PlanInput,
    normalized: Mapping[str, object],
    *,
    include_environment: bool = False,
    selector: str | None = None,
    preset_alias: str | None = None,
    preset_binding_digest: str | None = None,
    preset_lock_digest: str | None = None,
    preset_parent_chain: tuple[str, ...] = (),
) -> str:
    payload = {
        "principal": request.principal,
        "target": request.target,
        "kind": request.kind,
        "queue": _selector_for(request.queue),
        "walltime_minutes": normalized["walltime_minutes"],
        "overrides": normalized["overrides"],
        "root_mode": request.root_mode,
        "home": request.home,
    }
    execution = _run_features_payload(request)
    if execution is not None:
        payload["execution"] = execution
    data_handles = tuple(getattr(request, "data_handles", ()) or ())
    if data_handles:
        payload["data_handles"] = list(data_handles)
    if request.prepared_sandbox:
        payload["prepared_sandbox"] = True
    if include_environment:
        payload["environment"] = _selector_for(request.environment)
    if preset_alias is not None:
        payload["selector"] = selector
        payload["preset_alias"] = preset_alias
        payload["preset_binding_digest"] = preset_binding_digest
        payload["preset_lock_digest"] = preset_lock_digest
        payload["preset_parent_chain"] = list(preset_parent_chain)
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
    environment: str | None = None,
    deployment_id: str | None = None,
    deployment_digest: str | None = None,
    recipe_build_revision: str | None = None,
    container_user: str | None = None,
    root_mode: str | None = None,
    clean_image: str | None = None,
    image_digest: str | None = None,
    clean_source: str | None = None,
    derived_source_revision: str | None = None,
    selector: str | None = None,
    preset_alias: str | None = None,
    preset_binding_digest: str | None = None,
    preset_lock_digest: str | None = None,
    preset_parent_chain: tuple[str, ...] = (),
    run_mode: str | None = None,
    run_command: tuple[str, ...] = (),
    run_env: tuple[tuple[str, str], ...] = (),
    run_cwd: str | None = None,
    workspace_scope: str | None = None,
    workspace_mode: str | None = None,
    workspace_dir: str | None = None,
    data_handles: tuple[str, ...] = (),
    data_plan_digest: str | None = None,
    prepared_sandbox: bool = False,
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
        "stages": _ordered_stages(stages),
        "walltime_minutes": walltime_minutes,
        "runtime": runtime,
        "bundle_revision": bundle_revision,
        "renderer_revision": RENDERER_REVISION,
        "shared": shared,
    }
    if deployment_id is not None or environment is not None:
        environment_identity: dict[str, object] = {
            "environment": environment,
            "deployment_id": deployment_id,
            "deployment_digest": deployment_digest,
            "recipe_build_revision": recipe_build_revision,
            "container_user": container_user,
            "root_mode": root_mode,
            "clean_image": clean_image,
            "image_digest": image_digest,
        }
        # Additive only for derived clean plans: an explicit operator clean
        # image keeps its previous environment identity and plan digest
        # byte-for-byte, while derived clean plans cannot collide with it.
        if clean_source == "derived":
            environment_identity["clean_source"] = "derived"
            environment_identity["derived_source_revision"] = (
                derived_source_revision
            )
        payload["environment_identity"] = environment_identity
    if preset_alias is not None:
        payload["selector"] = selector
        payload["preset_alias"] = preset_alias
        payload["preset_binding_digest"] = preset_binding_digest
        payload["preset_lock_digest"] = preset_lock_digest
        payload["preset_parent_chain"] = list(preset_parent_chain)
    if (
        run_mode
        or run_command
        or run_env
        or run_cwd is not None
        or workspace_scope is not None
    ):
        payload["execution"] = {
            "run_mode": run_mode,
            "command": list(run_command),
            "env": [[key, value] for key, value in run_env],
            "cwd": run_cwd,
            "workspace_scope": workspace_scope,
            "workspace_mode": workspace_mode,
            "workspace_dir": workspace_dir,
        }
    if data_handles or data_plan_digest is not None:
        payload["data_selection"] = {
            "handles": list(data_handles),
            "plan_digest": data_plan_digest,
        }
    if prepared_sandbox:
        payload["prepared_sandbox"] = True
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
    if profile.max_cpus_per_node > node.cpus:
        raise PlanInvalid(
            "queue policy bounds exceed the node shape: "
            f"cpus-per-node {profile.max_cpus_per_node} > node.cpus {node.cpus}"
        )
    if profile.max_gpus_per_node > node.gpus:
        raise PlanInvalid(
            "queue policy bounds exceed the node shape: "
            f"gpus-per-node {profile.max_gpus_per_node} > node.gpus {node.gpus}"
        )
    if profile.max_mem_mib_per_node > node.memory_mib:
        raise PlanInvalid(
            "queue policy bounds exceed the node shape: "
            f"mem-per-node {profile.max_mem_mib_per_node} MiB > "
            f"node.memory_mib {node.memory_mib} MiB"
        )


# ---------------------------------------------------------------------------
# Queue-local environment recipes, deployment identity and access helpers
# ---------------------------------------------------------------------------


def _validate_safe_absolute_path(
    value: object, *, what: str, error_cls: type[Exception] = PlanInvalid
) -> str:
    if not isinstance(value, str) or not value or len(value) > 1024:
        raise error_cls(f"{what} must be an absolute safe path")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise error_cls(f"{what} contains a control character")
    if value == "/":
        return "/"
    if not value.startswith("/") or not _MANAGED_PATH_RE.fullmatch(value):
        raise error_cls(f"{what} must be an absolute safe path")
    if value.endswith("/") or "//" in value:
        raise error_cls(f"{what} is not a canonical path")
    parts = value.split("/")[1:]
    if any(part in ("", ".", "..") for part in parts):
        raise error_cls(f"{what} is not a canonical path")
    return value


def _recipe_field_values(recipe: object) -> dict[str, object]:
    if recipe is None:
        return {}
    if isinstance(recipe, Mapping):
        values: dict[str, object] = {}
        for key, value in recipe.items():
            if not isinstance(key, str):
                raise ConfigError("environment recipe keys must be strings")
            normalized = key.replace("-", "_")
            if normalized not in _RECIPE_ENVIRONMENT_KEYS:
                raise ConfigError(
                    f"environment recipe may not set {key!r}; editable recipe "
                    "fields are image, gpus, sandbox, build-location, "
                    "architecture, container_user, root_mode, clean-image and "
                    "image-digest"
                )
            if value is not None:
                values[normalized] = value
        return values
    if getattr(recipe, "host_key_sha256", None) is not None:
        raise ConfigError(
            "environment recipe may not set host_key_sha256; only the "
            "queue-local environment owns its host pin"
        )
    for forbidden in (
        "nodes",
        "gpus_per_node",
        "cpus_per_node",
        "mem_per_node_mib",
        "walltime_minutes",
    ):
        if getattr(recipe, forbidden, None) is not None:
            raise ConfigError(
                f"environment recipe may not set {forbidden!r}; allocation "
                "defaults are local queue-environment settings"
            )
    values = {}
    for attr in _RECIPE_ENVIRONMENT_KEYS:
        value = getattr(recipe, attr, None)
        if value is not None:
            values[attr] = value
    return values


def _normalize_recipe_value(
    name: str, field: str, value: object
) -> object:
    if field == "gpus":
        if isinstance(value, str) or not isinstance(value, (tuple, list)):
            raise ConfigError(
                f"environment {name!r}: gpus must be a list of vendor names"
            )
        return tuple(value)
    if field == "sandbox":
        if type(value) is not bool:
            raise ConfigError(
                f"environment {name!r}: sandbox must be true or false"
            )
        return value
    return value


def _normalize_local_environment_value(
    name: str, key: str, value: object
) -> tuple[str, object]:
    if value is None:
        raise ConfigError(
            f"environment {name!r}: {key!r} must not be null"
        )
    field = _LOCAL_KEY_TO_FIELD[key]
    if key == "gpus":
        if isinstance(value, str) or not isinstance(value, (tuple, list)):
            raise ConfigError(
                f"environment {name!r}: gpus must be a list of vendor names"
            )
        return field, tuple(value)
    if key == "sandbox":
        if type(value) is not bool:
            raise ConfigError(
                f"environment {name!r}: sandbox must be true or false"
            )
        return field, value
    if key == "mem-per-node":
        try:
            return field, parse_memory_mib_exact(
                value, where=f"environment {name!r} mem-per-node"
            )
        except ConfigError:
            raise
    if key == "walltime":
        if isinstance(value, int) and not isinstance(value, bool):
            minutes = value
        else:
            minutes = parse_duration_minutes_exact(
                value, where=f"environment {name!r} walltime"
            )
        return field, minutes
    return field, value


def resolve_queue_environment(
    name: str,
    *,
    container: Any | None = None,
    recipe: Any | None = None,
    local: Mapping[str, object] | None = None,
) -> QueueEnvironment:
    """Merge a queue-local environment recipe in the frozen precedence.

    Precedence is ``T.container`` defaults, then the same-named reusable
    ``T.environments`` recipe, then the local queue entry.  Scalars and arrays
    replace (an empty ``gpus`` list clears inherited GPU integration); there
    is no deep merge and no inheritance chain.  Host pins, private keys and
    host-home paths are never inherited from a recipe or target.
    """
    try:
        validate_target_name(name)
    except ConfigError as exc:
        raise ConfigError(f"invalid environment name {name!r}") from exc
    if local is None:
        local_map: dict[str, object] = {}
    elif isinstance(local, Mapping):
        local_map = dict(local)
    else:
        raise ConfigError(f"environment {name!r} local entry must be a table")
    unknown = sorted(set(local_map) - _LOCAL_ENVIRONMENT_KEYS)
    if unknown:
        raise ConfigError(
            f"environment {name!r} has unsupported key(s): {', '.join(unknown)}; "
            "queue-local environments may not own scheduler authority, limits, "
            "stages, host hooks, runtime, route or trust policy"
        )

    values: dict[str, object] = {
        "image": None,
        "gpus": (),
        "sandbox": False,
        "build_location": "login",
        "architecture": None,
        "host_key_sha256": None,
        "container_user": None,
        "root_mode": None,
        "clean_image": None,
        "image_digest": None,
        "build_revision": "0",
        "nodes": None,
        "gpus_per_node": None,
        "cpus_per_node": None,
        "mem_per_node_mib": None,
        "walltime_minutes": None,
    }
    origins: dict[str, str] = {}
    if container is not None:
        if container.image is not None:
            values["image"] = container.image
            origins["image"] = "container"
        values["gpus"] = tuple(getattr(container, "gpus", ()) or ())
        values["sandbox"] = bool(getattr(container, "sandbox", False))
        values["build_location"] = getattr(container, "build_location", "login")
        origins["gpus"] = "container"
        origins["sandbox"] = "container"
        origins["build_location"] = "container"
    else:
        origins["gpus"] = "target"
        origins["sandbox"] = "target"
        origins["build_location"] = "target"

    recipe_values = _recipe_field_values(recipe)
    for field, raw in recipe_values.items():
        normalized = _normalize_recipe_value(name, field, raw)
        values[field] = normalized
        origins[field] = "recipe"

    for key, raw in sorted(local_map.items()):
        field, normalized = _normalize_local_environment_value(name, key, raw)
        values[field] = normalized
        origins[field] = "local"

    return QueueEnvironment(
        name=name,
        **values,
        defaults_origin=origins,
    )


def _validate_container_user_value(
    value: object, *, error_cls: type[Exception]
) -> str:
    if (
        not isinstance(value, str)
        or not CONTAINER_USER_RE.fullmatch(value)
        or value == "root"
    ):
        raise error_cls(
            "effective container_user must match '^[a-z_][a-z0-9_-]*$' and "
            "must not be 'root'"
        )
    return value


def _effective_container_user_for(
    target: TargetConfig,
    environment: QueueEnvironment | None,
    *,
    error_cls: type[Exception] = PlanInvalid,
) -> str:
    candidate: object | None = None
    if environment is not None and environment.container_user is not None:
        candidate = environment.container_user
    elif target.container_user is not None:
        candidate = target.container_user
    else:
        try:
            if environment is not None:
                try:
                    candidate = container_login_user(target, environment)  # type: ignore[call-arg]
                except TypeError:
                    candidate = container_login_user(target)
            else:
                candidate = container_login_user(target)
        except ConfigError as exc:
            raise error_cls(str(exc)) from exc
    return _validate_container_user_value(candidate, error_cls=error_cls)


def _validate_environment_effective(
    target: TargetConfig,
    environment: QueueEnvironment,
    *,
    requested_root_mode: str | None = None,
    error_cls: type[Exception] = PlanInvalid,
) -> tuple[str, str]:
    origins = environment.defaults_origin
    if target.container is not None and target.container.runtime != "apptainer":
        if (
            environment.root_mode is not None
            or environment.clean_image is not None
            or environment.image_digest is not None
            or (
                origins.get("build_location") in ("local", "recipe")
                and environment.build_location != "login"
            )
            or environment.sandbox
        ):
            raise error_cls(
                "queue-local environment settings require container runtime "
                "'apptainer'"
            )
    fixed = environment.root_mode
    if requested_root_mode is not None:
        if fixed is not None and requested_root_mode != fixed:
            # A request may select clean on an explicit fakeroot environment
            # only when it resolves to a valid derived clean snapshot; the
            # derived checks below reject pinned host keys, explicit image or
            # build-location provenance and non-Apptainer runtimes.
            if not (
                requested_root_mode == "clean" and fixed == "fakeroot"
            ):
                raise error_cls(
                    "root_mode override conflicts with the configured environment"
                )
        if (
            fixed is None
            and target.root_mode == "clean"
            and requested_root_mode == "fakeroot"
        ):
            raise error_cls(
                "root_mode override may not relax the target policy"
            )
    effective_root = (
        requested_root_mode
        if requested_root_mode is not None
        else (fixed if fixed is not None else target.root_mode)
    )
    if effective_root not in ROOT_MODES:
        raise error_cls("root_mode is not valid")
    if effective_root == "clean":
        try:
            clean_source = clean_source_for(
                "clean", environment.clean_image, environment.image_digest
            )
        except ValueError as exc:
            raise error_cls(str(exc)) from exc
        image_origin = origins.get("image")
        if environment.image is not None:
            if image_origin in ("local", "recipe"):
                raise error_cls(
                    "clean root_mode conflicts with an explicit image setting"
                )
            if image_origin not in ("container", "target"):
                raise error_cls(
                    "clean root_mode requires inherited container image provenance"
                )
        build_origin = origins.get("build_location")
        if build_origin in ("local", "recipe"):
            raise error_cls(
                "clean root_mode conflicts with an explicit build-location setting"
            )
        if build_origin not in ("container", "target"):
            raise error_cls(
                "clean root_mode requires inherited build-location provenance"
            )
        if clean_source == "operator":
            _validate_safe_absolute_path(
                environment.clean_image,
                what="clean-image",
                error_cls=error_cls,
            )
            if not _IMAGE_DIGEST_RE.fullmatch(environment.image_digest):
                raise error_cls("image-digest is not a valid sha256 digest")
        else:
            container = target.container
            if container is None or container.runtime != "apptainer":
                raise error_cls(
                    "derived clean root_mode requires container runtime "
                    "'apptainer'"
                )
            if environment.image is None:
                raise error_cls(
                    "derived clean root_mode requires an inherited image"
                )
            if image_origin not in ("container", "target"):
                raise error_cls(
                    "derived clean root_mode requires inherited image provenance"
                )
            if environment.host_key_sha256 is not None:
                raise error_cls(
                    "derived clean root_mode conflicts with an explicit "
                    "host_key_sha256 pin"
                )
    else:
        if (
            environment.clean_image is not None
            or environment.image_digest is not None
        ):
            raise error_cls(
                "clean-image/image-digest require root_mode 'clean'"
            )
        if environment.image is None:
            raise error_cls("environment image is not configured")
    container_user = _effective_container_user_for(
        target, environment, error_cls=error_cls
    )
    return effective_root, container_user


def available_root_modes_for(
    target_config: TargetConfig,
    environment: QueueEnvironment,
) -> Mapping[str, str]:
    """Selectable root modes and their origin/source for one environment.

    Returns an ordered mapping of ``root_mode`` -> origin/source.  Configured
    ``fakeroot`` reports its provenance (``local``/``recipe``) or ``target``
    when inherited; ``clean`` reports ``operator`` (explicit clean SIF/digest)
    or ``derived`` (snapshot of the same environment's fakeroot generation).
    Candidate modes are accepted only when the effective-environment
    validation for that request mode succeeds, so non-Apptainer runtimes,
    pinned host keys and explicit image/build-location provenance naturally
    exclude derived clean while operator clean stays available where
    configured.  The result is descriptive only and never enters plan or
    deployment digests.
    """
    available: dict[str, str] = {}
    for mode in ROOT_MODES:
        try:
            _validate_environment_effective(
                target_config,
                environment,
                requested_root_mode=mode,
                error_cls=PlanInvalid,
            )
        except PlanInvalid:
            continue
        if mode == "fakeroot":
            if environment.root_mode == "fakeroot":
                source = environment.defaults_origin.get("root_mode", "local")
            else:
                source = "target"
        else:
            try:
                clean_source = clean_source_for(
                    "clean",
                    environment.clean_image,
                    environment.image_digest,
                )
            except ValueError:
                continue
            if clean_source not in ("operator", "derived"):
                continue
            source = clean_source
        available[mode] = source
    return MappingProxyType(available)


def deployment_id_for(target: str, queue: str, environment: str) -> str:
    """Canonical deployment identity path component tuple rendered as text."""
    for value, what in (
        (target, "target"),
        (queue, "queue"),
        (environment, "environment"),
    ):
        if not isinstance(value, str):
            raise _invalid_request(f"{what} must be a string")
        try:
            validate_target_name(value)
        except ConfigError as exc:
            raise PlanInvalid(f"invalid {what} name") from exc
    return f"{target}/queues/{queue}/environments/{environment}"


def _coerce_environment(
    profile: QueueProfile | StubQueue, environment: object
) -> QueueEnvironment:
    if not isinstance(profile, QueueProfile):
        raise PlanInvalid("stub queues do not provide environments")
    if isinstance(environment, QueueEnvironment):
        looked_up = profile.environments.get(environment.name)
        if looked_up is None:
            raise PlanInvalid("environment is not configured for this queue")
        return looked_up
    if isinstance(environment, str):
        env = profile.environments.get(environment)
        if env is None:
            raise PlanInvalid("environment is not configured for this queue")
        return env
    raise _invalid_request("environment must be a name or QueueEnvironment")


def _resolve_home_base(
    target_config: TargetConfig, queue: str, environment: str
) -> str:
    try:
        from . import bundle as bundle_module

        resolver = getattr(bundle_module, "resolved_home_base", None)
        layout_error = getattr(bundle_module, "DeploymentLayoutError", None)
    except Exception:  # pragma: no cover - bundle import is expected to work
        resolver = None
        layout_error = None
    if resolver is not None:
        try:
            result = resolver(target_config, queue, environment)
        except Exception as exc:
            if layout_error is not None and isinstance(exc, layout_error):
                raise PlanInvalid(str(exc)) from exc
            raise
        return _validate_safe_absolute_path(
            result, what="environment home base", error_cls=PlanInvalid
        )
    storage_root = (
        target_config.container.storage_root
        if target_config.container is not None
        else None
    )
    if target_config.home_base is not None:
        base = target_config.home_base.rstrip("/")
        if base == "":
            base = "/"
        _validate_safe_absolute_path(
            base, what="home_base", error_cls=PlanInvalid
        )
        prefix = "" if base == "/" else base
        result = (
            f"{prefix}/{target_config.name}/queues/{queue}/environments/"
            f"{environment}"
        )
    else:
        if storage_root is None:
            raise PlanInvalid(
                "environment home_base requires a container storage-root or "
                "target home_base"
            )
        root = storage_root.rstrip("/")
        if root == "":
            root = "/"
        _validate_safe_absolute_path(
            root, what="container storage-root", error_cls=PlanInvalid
        )
        if root == "/":
            raise PlanInvalid(
                "environment home_base requires an explicit home_base when "
                "container storage-root is /"
            )
        try:
            fallback_base = _validate_safe_absolute_path(
                root + "-homes",
                what="derived home_base",
                error_cls=PlanInvalid,
            )
        except PlanInvalid as exc:
            raise PlanInvalid(
                "environment home_base cannot be derived from container "
                f"storage-root {root!r}: {exc}"
            ) from exc
        prefix = "" if fallback_base == "/" else fallback_base
        result = (
            f"{prefix}/{target_config.name}/queues/{queue}/environments/"
            f"{environment}"
        )
    return _validate_safe_absolute_path(
        result, what="environment home base", error_cls=PlanInvalid
    )


def _validate_run_features(request: PlanInput) -> dict[str, object]:
    """Validate and normalize additive headless/workspace request fields."""
    raw_mode = request.run_mode
    raw_prepared_sandbox = request.prepared_sandbox
    if not isinstance(raw_prepared_sandbox, bool):
        raise _invalid_request("prepared_sandbox must be a boolean")
    if request.kind == "shared" and (
        raw_mode is not None
        or request.run_command is not None
        or request.run_env is not None
        or request.run_cwd is not None
        or request.workspace_scope is not None
        or request.workspace_mode is not None
    ):
        raise _invalid_request(
            "run_mode, command, env, cwd and workspace are only permitted "
            "for private jobs"
        )
    if raw_prepared_sandbox and request.kind == "shared":
        raise _invalid_request(
            "prepared_sandbox is only permitted for private jobs"
        )
    if raw_mode is None or raw_mode == "interactive":
        run_mode = None
    elif raw_mode in RUN_MODES:
        run_mode = raw_mode
    else:
        raise _invalid_request("run_mode must be 'interactive' or 'headless'")

    raw_command = request.run_command
    command_supplied = raw_command is not None
    if isinstance(raw_command, str):
        raw_command = ("/bin/bash", "--noprofile", "--norc", "-c", raw_command)
    if raw_command is None:
        raw_command = ()
    if not isinstance(raw_command, (tuple, list)):
        raise _invalid_request("command must be a string or argv list")
    command: list[str] = []
    total_command = 0
    for item in raw_command:
        if (
            not isinstance(item, str)
            or not item
            or "\x00" in item
            or "\r" in item
        ):
            raise _invalid_request("command arguments must be non-empty safe strings")
        total_command += len(item)
        if len(item) > 8192 or total_command > 32768:
            raise _invalid_request("command is too large")
        command.append(item)

    raw_env = request.run_env
    env_supplied = raw_env is not None
    if raw_env is None:
        raw_env = {}
    if not isinstance(raw_env, Mapping):
        raise _invalid_request("env must be an object of strings")
    if len(raw_env) > 64:
        raise _invalid_request("env has too many entries")
    env_items: list[tuple[str, str]] = []
    total_env = 0
    for key in sorted(raw_env):
        value = raw_env[key]
        if (
            not isinstance(key, str)
            or not _RUN_ENV_KEY_RE.fullmatch(key)
            or key.startswith("COMPUTEMCP_")
            or key in _RUN_ENV_FORBIDDEN_KEYS
        ):
            raise _invalid_request("invalid env variable name")
        if not isinstance(value, str) or "\x00" in value or "\r" in value:
            raise _invalid_request("env values must be safe strings")
        if key == "PATH" and not _run_env_path_value_valid(value):
            raise _invalid_request(
                "PATH must be a colon-separated list of absolute directories"
            )
        if key == "ONEAPI_ROOT" and not _run_env_absolute_path_valid(value):
            raise _invalid_request(
                "ONEAPI_ROOT must be an absolute normalized path"
            )
        total_env += len(key) + len(value)
        if len(value) > 2048 or total_env > 8192:
            raise _invalid_request("env is too large")
        env_items.append((key, value))
    run_env = tuple(env_items)

    run_cwd = request.run_cwd
    if run_cwd is not None:
        if (
            not isinstance(run_cwd, str)
            or not run_cwd
            or len(run_cwd) > 1024
            or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in run_cwd)
            or not run_cwd.startswith("/")
            or not _RUN_CWD_RE.fullmatch(run_cwd)
            or run_cwd.endswith("/")
            or "//" in run_cwd
            or any(
                part in ("", ".", "..")
                for part in run_cwd.split("/")[1:]
            )
        ):
            raise _invalid_request("invalid cwd")

    if run_mode == "headless":
        if request.kind != "private":
            raise _invalid_request("headless jobs must be private")
        if not command:
            raise _invalid_request("headless jobs require command")
        raw_payload = json.dumps(
            {
                "version": 1,
                "argv": command,
                "env": {key: value for key, value in env_items},
                "cwd": run_cwd,
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
        if len(base64.b64encode(raw_payload)) > MAX_RUN_PAYLOAD_B64_BYTES:
            raise _invalid_request("run payload is too large")
    else:
        if (
            command
            or command_supplied
            or run_env
            or env_supplied
            or run_cwd is not None
        ):
            raise _invalid_request(
                "command, env and cwd require run_mode='headless'"
            )

    scope = request.workspace_scope
    mode = request.workspace_mode
    if (scope is None) != (mode is None):
        raise _invalid_request("workspace scope and mode must be set together")
    if scope is not None:
        if request.kind != "private":
            raise _invalid_request("workspace is only permitted for private jobs")
        if scope not in WORKSPACE_SCOPES:
            raise _invalid_request("invalid workspace scope")
        if mode not in WORKSPACE_MODES:
            raise _invalid_request("invalid workspace mode")

    return {
        "run_mode": run_mode,
        "run_command": tuple(command),
        "run_env": run_env,
        "run_cwd": run_cwd,
        "workspace_scope": scope,
        "workspace_mode": mode,
        "prepared_sandbox": raw_prepared_sandbox,
    }


def _resolve_target_workspace_root(target_config: TargetConfig) -> str:
    """Resolve R/workspaces (target-scoped, sibling of the queue tree)."""
    validate_target_name(target_config.name)
    if target_config.home_base is not None:
        base = _validate_safe_absolute_path(
            target_config.home_base.rstrip("/") or "/",
            what="home_base",
        )
        root = (
            "/" + target_config.name
            if base == "/"
            else base + "/" + target_config.name
        )
    else:
        storage_root = (
            target_config.container.storage_root
            if target_config.container is not None
            else None
        )
        if storage_root is None:
            raise PlanInvalid(
                "target workspace requires a container storage-root or home_base"
            )
        root_value = _validate_safe_absolute_path(
            storage_root.rstrip("/") or "/",
            what="container storage-root",
        )
        if root_value == "/":
            raise PlanInvalid(
                "target workspace requires an explicit home_base when "
                "container storage-root is /"
            )
        try:
            homes = _validate_safe_absolute_path(
                root_value + "-homes",
                what="derived home root",
            )
        except PlanInvalid as exc:
            raise PlanInvalid(
                "target workspace cannot be derived from container "
                f"storage-root {root_value!r}: {exc}"
            ) from exc
        root = (
            "/" + target_config.name
            if homes == "/"
            else homes + "/" + target_config.name
        )
    return _validate_safe_absolute_path(
        root + "/workspaces",
        what="target workspace root",
    )


def _workspace_dir_for_principal(
    target_config: TargetConfig, principal: str, scope: str
) -> str:
    from .bundle import DeploymentLayoutError, validate_path_component

    try:
        validate_path_component(principal, "client")
    except DeploymentLayoutError as exc:
        raise PlanInvalid(str(exc)) from exc
    workspace_root = _resolve_target_workspace_root(target_config)
    if scope == "private":
        suffix = "agents/" + principal
    elif scope == "shared":
        suffix = "shared"
    else:
        raise _invalid_request("invalid workspace scope")
    return _validate_safe_absolute_path(
        workspace_root + "/" + suffix,
        what="workspace directory",
    )


def workspace_dir_for_principal(
    target_config: TargetConfig, principal: str, scope: str
) -> str:
    """Public wrapper for server-computed target workspace directories."""
    return _workspace_dir_for_principal(target_config, principal, scope)


def _validate_workspace_layout(
    target_config: TargetConfig,
    *,
    queue: str,
    environment: str,
    workspace_dir: str,
) -> None:
    """Reject workspace roots overlapping protected trees or control paths."""
    from .config import _layout_paths_overlap_fail_closed

    workspace_root = _resolve_target_workspace_root(target_config)
    if not (
        workspace_dir == workspace_root
        or workspace_dir.startswith(workspace_root + "/")
    ):
        raise PlanInvalid("workspace path escapes the target workspace root")
    target_root = workspace_root.rsplit("/workspaces", 1)[0]
    forbidden: list[tuple[str, str]] = [
        ("queue tree", target_root + "/queues"),
    ]
    container = target_config.container
    if container is not None:
        if container.storage_root:
            storage = container.storage_root.rstrip("/") or "/"
            forbidden.append(("storage-root", storage))
            if storage != "/":
                forbidden.extend(
                    [
                        ("state", f"{storage}/{target_config.name}/state"),
                        ("deploy", f"{storage}/bundle"),
                    ]
                )
        if container.host_home:
            forbidden.append(("host-home", container.host_home))
    bundle_cfg = getattr(target_config, "bundle", None)
    deploy_dir = getattr(bundle_cfg, "deploy_dir", None) if bundle_cfg else None
    if deploy_dir:
        forbidden.append(("deploy", str(deploy_dir)))
    for label, path in forbidden:
        if _layout_paths_overlap_fail_closed(workspace_root, path):
            raise PlanInvalid(f"workspace root overlaps the {label} path")


def _shared_use_capability_allowed(
    snapshot: PolicySnapshot,
    principal: str,
    target_name: str,
    target_policy: TargetSlurmPolicy,
    client_policy: ClientSlurmPolicy,
) -> bool:
    shared_queue = target_policy.shared_queue
    if shared_queue is None:
        return False
    profile = target_policy.queues.get(shared_queue)
    if not isinstance(profile, QueueProfile):
        return False
    if not queue_visible(snapshot, principal, target_name, shared_queue):
        return False
    entry = queue_access(client_policy, target_name, shared_queue)
    default_env = _effective_default_environment(profile)
    return bool(
        entry is not None
        and entry.shared_use
        and default_env is not None
        and default_env in entry.environments
    )


#: Versioned build manifest identity contract shared by the policy/bundle and
#: the container script/helper.  ``format_version`` 2 manifests record the
#: effective selected build-stage setup digest, actual build helper revision,
#: operator build-revision token and canonical immutable source identity.
BUILD_MANIFEST_VERSION = 2
_BUILD_HELPER_SCRIPTS = (
    "computemcp-container.sh",
    "computemcp-provision.sh",
    "computemcp-job.sh",
)
_OCI_DIGEST_REF_RE = re.compile(r"@sha256:([0-9a-f]{64})$")


def build_setup_digest_from_hooks(stage: str, hooks: Any) -> str:
    """Canonical digest of the effective hook lines for build stage ``stage``."""
    if stage not in ("login", "compute"):
        raise PlanInvalid("build setup stage must be login or compute")
    if hooks is None:
        hooks = ()
    if isinstance(hooks, str) or not isinstance(hooks, (tuple, list)):
        raise PlanInvalid("build setup hooks must be a sequence of strings")
    normalized: list[str] = []
    for line in hooks:
        if not isinstance(line, str) or not line:
            raise PlanInvalid("build setup hook lines must be non-empty strings")
        if "\x00" in line or "\r" in line or "\n" in line:
            raise PlanInvalid(
                "build setup hook lines must not contain NUL, CR, or LF; "
                "configure each hook as a separate entry"
            )
        normalized.append(line)
    return _digest({"stage": stage, "hooks": normalized})


def resolved_provision_env_hooks(
    profile: QueueProfile | StubQueue | None,
    *,
    bundle_provision_env: Any = (),
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Effective ``(login, compute)`` provision-env hooks for one queue.

    Queue ``provision-env`` login and compute lists resolve independently per
    stage.  An absent queue table (or an empty stage list) falls back to the
    target bundle ``provision-env`` lines, so a target-level pre-provision
    setup still applies to both the login and compute runtime paths.
    """
    bundle_hooks = tuple(bundle_provision_env or ())
    login_hooks: tuple[str, ...] = ()
    compute_hooks: tuple[str, ...] = ()
    provision_env = (
        getattr(profile, "provision_env", None) if profile is not None else None
    )
    if provision_env is not None:
        login_hooks = tuple(getattr(provision_env, "login", ()) or ())
        compute_hooks = tuple(getattr(provision_env, "compute", ()) or ())
    return (
        login_hooks or bundle_hooks,
        compute_hooks or bundle_hooks,
    )


def build_setup_digest_for(
    profile: QueueProfile | StubQueue | None,
    *,
    build_location: str,
    bundle_provision_env: Any = (),
) -> str:
    """Effective selected build-stage module setup digest.

    Only the hook set that actually runs for the selected build stage is
    included: the queue ``compute`` hooks for a compute-node build and the
    queue ``login`` hooks for a login build.  Non-selected hooks (runtime-only
    for that build location) are deliberately excluded so editing them does not
    force an image rebuild.  A queue stage without hooks uses the target
    bundle ``provision-env`` lines for that stage.
    """
    stage = build_location
    if stage not in ("login", "compute"):
        raise PlanInvalid("build_location must be login or compute")
    login_hooks, compute_hooks = resolved_provision_env_hooks(
        profile, bundle_provision_env=bundle_provision_env
    )
    hooks = login_hooks if stage == "login" else compute_hooks
    return build_setup_digest_from_hooks(stage, hooks)


def clean_source_for(
    root_mode: object,
    clean_image: object = None,
    image_digest: object = None,
) -> str | None:
    """Decide the clean image source from configuration fields only.

    An explicit operator clean image (``clean-image`` and ``image-digest``
    both set) always takes precedence and may point at a completely different
    image than the fakeroot image; it is never required to match the fakeroot
    image.  ``derived`` applies only when BOTH keys are absent and snapshots
    the fakeroot image instead.  Mixed one-key settings raise ``ValueError``.
    Non-clean root modes return ``None`` and reject stray clean artifact
    fields.
    """
    has_image = bool(clean_image)
    has_digest = bool(image_digest)
    if root_mode != "clean":
        if has_image or has_digest:
            raise ValueError(
                "clean-image/image-digest require root_mode 'clean'"
            )
        return None
    if has_image and has_digest:
        return "operator"
    if has_image or has_digest:
        raise ValueError(
            "clean root_mode requires both clean-image and image-digest, "
            "or neither"
        )
    return "derived"


def derived_source_revision_for(
    target_config: TargetConfig,
    profile: QueueProfile | StubQueue,
    environment: str | QueueEnvironment,
    *,
    container_user: str | None = None,
) -> str:
    """Fakeroot recipe revision that owns the derived clean source sandbox.

    Pure configuration computation (no filesystem access): the derived clean
    image snapshots the shared sandbox or template of the same environment's
    fakeroot generation.
    """
    if not isinstance(profile, QueueProfile):
        raise PlanInvalid("stub queues do not provide environment builds")
    env = _coerce_environment(profile, environment)
    if container_user is None:
        container_user = _effective_container_user_for(target_config, env)
    return recipe_build_revision_for(
        target_config,
        profile,
        env,
        root_mode="fakeroot",
        container_user=container_user,
    )


def source_identity_for(
    root_mode: str,
    *,
    image: object = None,
    clean_image: object = None,
    image_digest: object = None,
    clean_source: str | None = None,
    derived_source_revision: object = None,
) -> dict[str, object]:
    """Canonical immutable-source identity for one build manifest.

    A clean SIF or an OCI reference pinned with ``@sha256:`` is verified by
    digest.  A mutable tag is explicitly marked ``verified: false``; the
    manifest never claims content verification for it and the operator's
    ``build-revision`` token provides the rebuild/rotation control.  A derived
    clean image carries no source digest; its content is verified against the
    manifest ``sif_digest`` instead.
    """
    if root_mode == "clean":
        if clean_source is None:
            if not clean_image and not image_digest:
                clean_source = "derived"
            else:
                clean_source = "operator"
        if clean_source == "derived":
            return {
                "kind": "derived-sandbox",
                "ref": (
                    derived_source_revision
                    if isinstance(derived_source_revision, str)
                    else ""
                ),
                "digest": None,
                "verified": False,
            }
        ref = clean_image if isinstance(clean_image, str) else ""
        digest = image_digest if isinstance(image_digest, str) else None
        verified = bool(digest and _IMAGE_DIGEST_RE.fullmatch(digest))
        return {
            "kind": "clean-sif",
            "ref": ref,
            "digest": digest if verified else None,
            "verified": verified,
        }
    ref = image if isinstance(image, str) else ""
    match = _OCI_DIGEST_REF_RE.search(ref)
    if match:
        return {
            "kind": "oci-digest",
            "ref": ref,
            "digest": "sha256:" + match.group(1),
            "verified": True,
        }
    return {
        "kind": "mutable-tag",
        "ref": ref,
        "digest": None,
        "verified": False,
    }



@functools.lru_cache(maxsize=1)
def _build_helper_revision_cached() -> str:
    try:
        root = importlib.resources.files("compute_mcp.bundles").joinpath(
            "computemcp-slurm"
        )
        names = sorted(
            entry.name for entry in root.iterdir() if entry.is_file()
        )
        bundle_digest = hashlib.sha256()
        for name in names:
            data = (root / name).read_bytes()
            bundle_digest.update(name.encode("utf-8"))
            bundle_digest.update(b"\0")
            bundle_digest.update(str(len(data)).encode("ascii"))
            bundle_digest.update(b"\0")
            bundle_digest.update(data)
        manifest = json.loads(
            (root / "bundle-manifest.json").read_bytes().decode("utf-8")
        )
        bundle_revision = (
            manifest.get("bundle_revision")
            if isinstance(manifest, dict)
            else None
        )
        scripts = {}
        for name in _BUILD_HELPER_SCRIPTS:
            data = (root / name).read_bytes()
            scripts[name] = "sha256:" + hashlib.sha256(data).hexdigest()
        payload: dict[str, object] = {
            "build_helper_revision_version": 1,
            "bundle": "computemcp-slurm",
            "bundle_revision": bundle_revision,
            "bundle_digest": "sha256:" + bundle_digest.hexdigest(),
            "scripts": scripts,
        }
    except Exception:
        payload = {
            "build_helper_revision_version": 1,
            "bundle": "computemcp-slurm",
            "bundle_revision": None,
            "bundle_digest": None,
            "scripts": {},
        }
    return _digest(payload)


def build_helper_revision() -> str:
    """Actual deployed build helper revision (bundle + build scripts digest)."""
    return _build_helper_revision_cached()


def _effective_build_location(root_mode: str, configured: str) -> str:
    """Only fakeroot builds may use compute nodes; other modes build on login."""
    return configured if root_mode == "fakeroot" else "login"


def build_manifest_inputs_for(
    target_config: TargetConfig,
    profile: QueueProfile | StubQueue,
    environment: str | QueueEnvironment,
    *,
    root_mode: str | None = None,
    container_user: str | None = None,
) -> Mapping[str, object]:
    """Versioned canonical build-manifest input mapping for one environment."""
    if not isinstance(profile, QueueProfile):
        raise PlanInvalid("stub queues do not provide environment builds")
    env = _coerce_environment(profile, environment)
    if root_mode is None or container_user is None:
        eff_root, eff_user = _validate_environment_effective(
            target_config,
            env,
            requested_root_mode=root_mode,
            error_cls=PlanInvalid,
        )
    else:
        eff_root = root_mode
        eff_user = _validate_container_user_value(
            container_user, error_cls=PlanInvalid
        )
    if eff_root not in ROOT_MODES:
        raise PlanInvalid("root_mode is not valid")
    clean_source: str | None = None
    derived_source_revision: str | None = None
    if eff_root == "clean":
        try:
            clean_source = clean_source_for(
                "clean", env.clean_image, env.image_digest
            )
        except ValueError as exc:
            raise PlanInvalid(str(exc)) from exc
        if clean_source == "derived":
            derived_source_revision = derived_source_revision_for(
                target_config,
                profile,
                env,
                container_user=eff_user,
            )
    runtime = (
        target_config.container.runtime
        if target_config.container is not None
        else None
    )
    bundle_cfg = getattr(target_config, "bundle", None)
    bundle_hooks = (
        tuple(getattr(bundle_cfg, "provision_env", ()) or ())
        if bundle_cfg is not None
        else ()
    )
    build_location = _effective_build_location(eff_root, env.build_location)
    setup_digest = build_setup_digest_for(
        profile,
        build_location=build_location,
        bundle_provision_env=bundle_hooks,
    )
    source_identity = source_identity_for(
        eff_root,
        image=env.image,
        clean_image=env.clean_image,
        image_digest=env.image_digest,
        clean_source=clean_source,
        derived_source_revision=derived_source_revision,
    )
    payload: dict[str, object] = {
        "build_manifest_version": BUILD_MANIFEST_VERSION,
        "target": target_config.name,
        "queue": profile.name,
        "environment": env.name,
        "image": env.image,
        "gpus": list(env.gpus),
        "sandbox": env.sandbox,
        "build_location": build_location,
        "architecture": env.architecture,
        "clean_image": env.clean_image,
        "image_digest": env.image_digest,
        "root_mode": eff_root,
        "container_user": eff_user,
        "runtime": runtime,
        "source_identity": source_identity,
        "source_identity_verified": bool(source_identity["verified"]),
        "build_setup_digest": setup_digest,
        "build_helper_revision": build_helper_revision(),
        "build_revision": env.build_revision,
    }
    if clean_source == "derived":
        payload["clean_source"] = "derived"
        payload["derived_source_revision"] = derived_source_revision
    return MappingProxyType(payload)


def recipe_build_revision_for(
    target_config: TargetConfig,
    profile: QueueProfile | StubQueue,
    environment: str | QueueEnvironment,
    *,
    root_mode: str | None = None,
    container_user: str | None = None,
) -> str:
    """Deterministic digest of the versioned build manifest inputs."""
    return _digest(
        dict(
            build_manifest_inputs_for(
                target_config,
                profile,
                environment,
                root_mode=root_mode,
                container_user=container_user,
            )
        )
    )


def deployment_identity_for(
    target_config: TargetConfig,
    profile: QueueProfile | StubQueue,
    environment: str | QueueEnvironment,
    *,
    root_mode: str | None = None,
    container_user: str | None = None,
    home_base: str | None = None,
    data_handles: tuple[str, ...] = (),
    data_plan_digest: str | None = None,
) -> Mapping[str, object]:
    """Frozen, sanitized deployment identity for one queue environment."""
    if not isinstance(profile, QueueProfile):
        raise PlanInvalid("stub queues do not provide deployment identities")
    env = _coerce_environment(profile, environment)
    if root_mode is None or container_user is None:
        eff_root, eff_user = _validate_environment_effective(
            target_config,
            env,
            requested_root_mode=root_mode,
            error_cls=PlanInvalid,
        )
    else:
        eff_root = root_mode
        eff_user = _validate_container_user_value(
            container_user, error_cls=PlanInvalid
        )
    resolved_home = (
        home_base
        if home_base is not None
        else _resolve_home_base(target_config, profile.name, env.name)
    )
    _validate_safe_absolute_path(
        resolved_home, what="environment home base", error_cls=PlanInvalid
    )
    revision = recipe_build_revision_for(
        target_config,
        profile,
        env,
        root_mode=eff_root,
        container_user=eff_user,
    )
    clean_source: str | None = None
    derived_source_revision: str | None = None
    if eff_root == "clean":
        try:
            clean_source = clean_source_for(
                "clean", env.clean_image, env.image_digest
            )
        except ValueError as exc:
            raise PlanInvalid(str(exc)) from exc
        if clean_source == "derived":
            derived_source_revision = derived_source_revision_for(
                target_config,
                profile,
                env,
                container_user=eff_user,
            )
    container = target_config.container
    runtime = container.runtime if container is not None else None
    storage_root = container.storage_root if container is not None else None
    host_home = container.host_home if container is not None else None
    build_location = _effective_build_location(eff_root, env.build_location)
    identity = {
        "target": target_config.name,
        "queue": profile.name,
        "environment": env.name,
        "partition": profile.partition,
        "deployment_id": deployment_id_for(
            target_config.name, profile.name, env.name
        ),
        "architecture": env.architecture,
        "image": env.image,
        "gpus": list(env.gpus),
        "sandbox": env.sandbox,
        "build_location": build_location,
        "container_user": eff_user,
        "root_mode": eff_root,
        "clean_image": env.clean_image,
        "image_digest": env.image_digest,
        "build_revision": env.build_revision,
        "build_manifest_version": BUILD_MANIFEST_VERSION,
        "host_key_sha256": env.host_key_sha256,
        "runtime": runtime,
        "storage_root": storage_root,
        "host_home": host_home,
        "clean_home": target_config.clean_home,
        "home_base": resolved_home,
        "recipe_build_revision": revision,
    }
    if derived_source_revision is not None:
        identity["clean_source"] = "derived"
        identity["derived_source_revision"] = derived_source_revision
    # Freeze a target-level host-key verification opt-out so an admitted
    # pinless job stays dialable without falling back to a later target policy
    # change.  Explicit "on"/"accept-new" identities keep their existing shape
    # and remain fail-closed when the queue-local environment has no pin.
    if target_config.host_key_check == "off":
        identity["host_key_check"] = "off"
    normalized_handles = tuple(data_handles or ())
    if normalized_handles or data_plan_digest is not None:
        identity["data_handles"] = list(normalized_handles)
        identity["data_plan_digest"] = data_plan_digest
    return MappingProxyType(identity)


def deployment_identity_digest(identity: Mapping[str, object]) -> str:
    """Canonical digest of a frozen deployment identity mapping.

    Shared by the gateway/operator pending-trust binding and ``jobs`` so the
    durable ``deployment_binding_digest`` is computed byte-for-byte the same
    way on both sides.  Keys are sorted, separators are compact, and
    non-finite values are rejected by the canonical JSON encoder.
    """
    if not isinstance(identity, Mapping):
        raise PlanInvalid("deployment identity must be a mapping")
    return _digest(dict(identity))


def deployment_digest_for(
    target_config: TargetConfig,
    profile: QueueProfile | StubQueue,
    environment: str | QueueEnvironment,
    *,
    root_mode: str | None = None,
    container_user: str | None = None,
    home_base: str | None = None,
    data_handles: tuple[str, ...] = (),
    data_plan_digest: str | None = None,
) -> str:
    identity = deployment_identity_for(
        target_config,
        profile,
        environment,
        root_mode=root_mode,
        container_user=container_user,
        home_base=home_base,
        data_handles=data_handles,
        data_plan_digest=data_plan_digest,
    )
    return _digest(dict(identity))


def _queue_allocation_defaults(profile: QueueProfile) -> dict[str, object]:
    defaults: dict[str, object] = {}
    allocation = profile.allocation
    if allocation.default_gpus is not None:
        defaults["gpus-per-node"] = allocation.default_gpus
    if allocation.default_cpus is not None:
        defaults["cpus-per-node"] = allocation.default_cpus
    return defaults


def _environment_allocation_defaults(
    environment: QueueEnvironment,
) -> dict[str, object]:
    defaults: dict[str, object] = {}
    for key, attr in (
        ("nodes", "nodes"),
        ("gpus-per-node", "gpus_per_node"),
        ("cpus-per-node", "cpus_per_node"),
        ("mem-per-node", "mem_per_node_mib"),
    ):
        value = getattr(environment, attr)
        if value is not None:
            defaults[key] = value
    return defaults


def _validate_environment_defaults_for(
    profile: QueueProfile, environment: QueueEnvironment
) -> None:
    allocation_module.validate_environment_defaults(
        queue_defaults=_queue_allocation_defaults(profile),
        environment_defaults=_environment_allocation_defaults(environment),
    )


def _merge_plan_defaults_for(
    profile: QueueProfile,
    environment: QueueEnvironment,
    explicit_overrides: Mapping[str, object],
) -> Any:
    queue_defaults = _queue_allocation_defaults(profile)
    env_defaults = _environment_allocation_defaults(environment)
    explicit = dict(explicit_overrides)
    tentative_nodes = explicit.get("nodes", env_defaults.get("nodes", 1))
    if isinstance(tentative_nodes, int) and not isinstance(tentative_nodes, bool) and tentative_nodes > 1:
        configured_mode = profile.allocation.multi_node or "full"
    else:
        configured_mode = profile.allocation.single_node or "gpu-proportional"
    explicit_mode = explicit.get("mode")
    queue_mode = (
        explicit_mode
        if isinstance(explicit_mode, str)
        else configured_mode
    )
    result = allocation_module.merge_plan_defaults(
        queue_defaults=queue_defaults,
        environment_defaults=env_defaults,
        explicit_overrides=explicit,
        queue_mode=queue_mode,
        max_nodes=_effective_max_nodes(profile),
    )
    if not isinstance(result.overrides, Mapping) or not isinstance(
        result.origins, Mapping
    ):
        raise PlanInvalid("merged plan defaults are not valid")
    return result


# -- unified access helpers ------------------------------------------------


def target_access(
    policy: ClientSlurmPolicy, target: str
) -> TargetAccess | None:
    """Return the explicit config v2 target access tree entry."""
    return policy.access.get(target)


def queue_access(
    policy: ClientSlurmPolicy, target: str, queue: str
) -> QueueAccess | None:
    access = policy.access.get(target)
    if access is None:
        return None
    return access.queues.get(queue)


def effective_target_max_jobs(
    policy: ClientSlurmPolicy,
    target: str,
) -> int:
    access = policy.access.get(target)
    return access.max_jobs if access is not None else 0


def effective_queue_max_jobs(
    policy: ClientSlurmPolicy, target: str, queue: str
) -> int:
    access = policy.access.get(target)
    if access is None:
        return 0
    entry = access.queues.get(queue)
    if entry is None:
        return 0
    parent = access.max_jobs
    if entry.max_jobs is None:
        return parent
    return min(entry.max_jobs, parent)


def _effective_runtime_and_root_mode(
    snapshot: "PolicySnapshot | None",
    target: str,
    queue: str | None,
    environment: str | None,
) -> tuple[str | None, str | None]:
    if snapshot is None:
        return None, None
    target_cfg = getattr(getattr(snapshot, "config", None), "targets", {}).get(target)
    runtime = None
    root_mode = None
    if target_cfg is not None:
        container = getattr(target_cfg, "container", None)
        runtime = getattr(container, "runtime", None) if container is not None else None
        root_mode = getattr(target_cfg, "root_mode", None)
    target_policy = getattr(snapshot, "targets", {}).get(target)
    profile = (
        getattr(target_policy, "queues", {}).get(queue)
        if target_policy is not None and queue
        else None
    )
    if isinstance(profile, QueueProfile) and environment:
        env = profile.environments.get(environment)
        if env is not None and env.root_mode is not None:
            root_mode = env.root_mode
    return runtime, root_mode


def writable_concurrency_for(
    snapshot: "PolicySnapshot | None",
    target: str,
    queue: str | None,
    environment: str | None,
    *,
    kind: str = "private",
    runtime: str | None = None,
    root_mode: str | None = None,
    prepared_sandbox: bool = False,
) -> int | None:
    """Effective persistent-writable-sandbox concurrency for one selection.

    Apptainer ``fakeroot`` private clients serialize one writer per
    client/environment/generation sandbox (shared jobs serialize on the one
    shared sandbox); clean root mode and non-Apptainer runtimes have no
    persistent writable sandbox and return ``None`` (unlimited for this
    capacity).  ``kind`` is accepted so callers can query both private and
    shared sandboxes; both report one writer slot per sandbox key.  A
    ``prepared_sandbox`` reader never acquires a writer slot: it reads the
    prepared sandbox read-only behind a per-job tmpfs overlay and reports
    ``None`` (concurrent readers, ``queue_behavior: parallel``).
    """
    if prepared_sandbox:
        return None
    del kind
    resolved_runtime, resolved_root = _effective_runtime_and_root_mode(
        snapshot, target, queue, environment
    )
    if runtime is None:
        runtime = resolved_runtime
    if root_mode is None:
        root_mode = resolved_root
    if runtime == "apptainer" and root_mode == "fakeroot":
        return 1
    return None


def writable_concurrency_for_plan(
    snapshot: "PolicySnapshot | None", plan: object
) -> int | None:
    prepared_sandbox = bool(getattr(plan, "prepared_sandbox", False))
    if prepared_sandbox:
        return None
    return writable_concurrency_for(
        snapshot,
        getattr(plan, "target", ""),
        getattr(plan, "queue", None),
        getattr(plan, "environment", None),
        kind=getattr(plan, "kind", "private") or "private",
        runtime=getattr(plan, "runtime", None),
        root_mode=getattr(plan, "root_mode", None),
    )


def queue_environments_granted(
    policy: ClientSlurmPolicy, target: str, queue: str
) -> frozenset[str]:
    entry = queue_access(policy, target, queue)
    if entry is None:
        return frozenset()
    return frozenset(entry.environments)


def environment_granted(
    policy: ClientSlurmPolicy, target: str, queue: str, environment: str
) -> bool:
    return environment in queue_environments_granted(policy, target, queue)


def environment_limit(
    policy: ClientSlurmPolicy, target: str, environment: str
) -> int | None:
    access = policy.access.get(target)
    if access is None:
        return None
    return access.environment_limits.get(environment)


def shared_use_granted(
    policy: ClientSlurmPolicy, target: str, queue: str
) -> bool:
    entry = queue_access(policy, target, queue)
    return bool(entry is not None and entry.shared_use)


def shared_data_audience(
    snapshot_or_config: object,
    target: str,
    queue: str,
    environment: str,
) -> tuple[str, ...]:
    """Sorted eligible non-admin shared-use clients for one pinned queue/env.

    Accepts a frozen :class:`PolicySnapshot` or a :class:`GatewayConfig`.
    Administrators are excluded because their personal grants must never
    expose data to ordinary shared-job users.  Only clients with an explicit
    ``shared-use`` queue grant covering the pinned environment are returned.
    """
    snapshot: PolicySnapshot
    if isinstance(snapshot_or_config, PolicySnapshot):
        snapshot = snapshot_or_config
    else:
        from .config import GatewayConfig

        if not isinstance(snapshot_or_config, GatewayConfig):
            raise _invalid_request(
                "shared_data_audience requires a PolicySnapshot or GatewayConfig"
            )
        snapshot = load_policy_snapshot(snapshot_or_config)
    if (
        not isinstance(target, str)
        or not target
        or not isinstance(queue, str)
        or not queue
        or not isinstance(environment, str)
        or not environment
    ):
        return ()
    target_policy = snapshot.targets.get(target)
    if target_policy is None or queue not in target_policy.queues:
        return ()
    audience: list[str] = []
    for client_id in sorted(snapshot.config.clients):
        client_cfg = snapshot.config.clients[client_id]
        if getattr(client_cfg, "admin", False) is True:
            continue
        client_policy = snapshot.clients.get(client_id)
        if client_policy is None:
            continue
        if target not in client_policy.access:
            continue
        if not shared_use_granted(client_policy, target, queue):
            continue
        if not environment_granted(client_policy, target, queue, environment):
            continue
        audience.append(client_id)
    return tuple(sorted(audience))


def shared_create_granted(
    policy: ClientSlurmPolicy,
    target: str,
    queue: str,
    client_cfg: ClientConfig,
) -> bool:
    del client_cfg  # kept in the signature for existing callers
    access = policy.access.get(target)
    if access is None:
        return False
    if not access.shared_create:
        return False
    if access.max_jobs <= 0:
        return False
    entry = access.queues.get(queue)
    if entry is None or not entry.shared_use:
        return False
    if entry.max_jobs is not None and entry.max_jobs <= 0:
        return False
    return effective_queue_max_jobs(policy, target, queue) > 0

def resolve_partition_selector(
    target_policy: TargetSlurmPolicy,
    selector: str,
    *,
    permitted_queues: frozenset[str] | None = None,
) -> str:
    """Resolve a logical queue alias or a unique physical partition selector.

    A physical partition mapped to more than one logical alias is ambiguous and
    must be rejected; callers must use a logical queue alias rather than
    unioning grants across aliases.
    """
    if not isinstance(selector, str) or not selector:
        raise _invalid_request("partition selector must be a non-empty string")
    if selector in target_policy.queues:
        if permitted_queues is not None and selector not in permitted_queues:
            raise _not_found()
        return selector
    aliases = tuple(
        sorted(
            name
            for name, queue in target_policy.queues.items()
            if queue.partition == selector
            and (permitted_queues is None or name in permitted_queues)
        )
    )
    if not aliases:
        raise _not_found()
    if len(aliases) > 1:
        raise PlanInvalid(
            "physical partition selector is ambiguous; use a logical queue alias"
        )
    return aliases[0]


def _effective_default_environment(
    profile: QueueProfile | StubQueue,
) -> str | None:
    if not isinstance(profile, QueueProfile):
        return None
    if profile.default_environment is not None:
        return profile.default_environment
    if len(profile.environments) == 1:
        return next(iter(profile.environments))
    return None


def queue_visible(
    snapshot: PolicySnapshot,
    principal: str,
    target: str,
    queue: str,
) -> bool:
    if target not in snapshot.config.targets:
        return False
    client = snapshot.config.clients.get(principal)
    if client is None:
        return False
    policy = snapshot.clients.get(principal) or _empty_client_policy()
    access = policy.access.get(target)
    return bool(access is not None and queue in access.queues)


def queue_runnable_reasons(
    target_policy: TargetSlurmPolicy,
    client_policy: ClientSlurmPolicy,
    target: str,
    queue: str,
    client_cfg: ClientConfig | None = None,
) -> tuple[str, ...]:
    """Sanitized reasons a queue is not runnable for the client.

    Hidden queue names are never named here; the caller must only invoke this
    for queues it is allowed to display.
    """
    if queue not in target_policy.queues:
        return ("missing_queue_grant",)
    entry = queue_access(client_policy, target, queue)
    if entry is None:
        return ("missing_queue_grant",)
    profile = target_policy.queues[queue]
    reasons: list[str] = []
    if isinstance(profile, StubQueue):
        reasons.append("stub_not_runnable")
        if effective_queue_max_jobs(client_policy, target, queue) <= 0:
            reasons.append("max_jobs_zero")
        return tuple(reasons)
    if effective_queue_max_jobs(client_policy, target, queue) <= 0:
        reasons.append("max_jobs_zero")
    local_envs = set(profile.environments)
    granted = set(entry.environments)
    unknown = granted - local_envs
    if unknown:
        reasons.append("unknown_environment")
    usable = granted & local_envs
    if not usable:
        reasons.append("no_environments_granted")
    default_env = _effective_default_environment(profile)
    if default_env is None or default_env not in usable:
        reasons.append("default_environment_not_granted")
    if target_policy.shared_queue == queue and not entry.shared_use:
        reasons.append("shared_use_disabled")
    return tuple(reasons)

def _preset_discovery_view(
    snapshot: PolicySnapshot, principal: str, target: str
) -> Mapping[str, object]:
    presets_policy = getattr(snapshot, "presets", None)
    if presets_policy is None:
        return {}
    try:
        view = presets_policy.discovery_for(snapshot, principal, target)
    except Exception:
        return {}
    return _jsonable(view)


def effective_access_summary(
    snapshot: PolicySnapshot, principal: str
) -> Mapping[str, object]:
    """Sanitized effective rights for one principal (no hidden names)."""
    if not isinstance(snapshot, PolicySnapshot):
        raise _invalid_request("snapshot must be a PolicySnapshot")
    client_cfg = snapshot.config.clients.get(principal)
    if client_cfg is None:
        return MappingProxyType({})
    client_policy = snapshot.clients.get(principal) or _empty_client_policy()
    targets: dict[str, object] = {}
    for target_name in sorted(snapshot.config.targets):
        target_policy = _target_policy_for(snapshot, target_name)
        access_obj = client_policy.access.get(target_name)
        if access_obj is None:
            continue
        visible_queues = [
            name
            for name in target_policy.queues
            if name in access_obj.queues
        ]
        queue_summary: dict[str, object] = {}
        for queue_name in visible_queues:
            profile = target_policy.queues[queue_name]
            entry = queue_access(client_policy, target_name, queue_name)
            reasons = queue_runnable_reasons(
                target_policy,
                client_policy,
                target_name,
                queue_name,
                client_cfg,
            )
            usable_envs: list[str] = []
            default_env: str | None = None
            if isinstance(profile, QueueProfile) and entry is not None:
                allowed_names = set(entry.environments) & set(
                    profile.environments
                )
                usable_envs = sorted(allowed_names)
                candidate_default = _effective_default_environment(profile)
                if candidate_default in allowed_names:
                    default_env = candidate_default
            blocking = {
                "missing_queue_grant",
                "no_environments_granted",
                "stub_not_runnable",
                "max_jobs_zero",
            }
            runnable = not any(reason in blocking for reason in reasons)
            allowed_max = entry.max_jobs if entry is not None else None
            queue_summary[queue_name] = {
                "max_jobs": allowed_max,
                "effective_max_jobs": effective_queue_max_jobs(
                    client_policy, target_name, queue_name
                ),
                "environments": usable_envs,
                "default_environment": default_env,
                "runnable": runnable,
                "can_submit": runnable
                and effective_queue_max_jobs(
                    client_policy, target_name, queue_name
                )
                > 0,
                "can_test": bool(
                    entry is not None
                    and entry.test
                    and (
                        (
                            isinstance(profile, StubQueue)
                            and profile.test is not None
                        )
                        or (
                            isinstance(profile, QueueProfile)
                            and profile.test is not None
                            and bool(usable_envs)
                        )
                    )
                ),
                "can_associate": bool(
                    entry is not None
                    and entry.associations
                    and target_policy.inspect is not None
                    and "own-associations"
                    in target_policy.inspect.fields
                ),
                "shared_use": bool(entry is not None and entry.shared_use),
                "reasons": list(reasons),
            }
        targets[target_name] = {
            "max_jobs": access_obj.max_jobs,
            "effective_max_jobs": effective_target_max_jobs(
                client_policy, target_name
            ),
            "shared_create": (
                shared_create_granted(
                    client_policy,
                    target_name,
                    target_policy.shared_queue or "",
                    client_cfg,
                )
                if target_policy.shared_queue
                else False
            ),
            "environment_limits": dict(access_obj.environment_limits),
            "queues": queue_summary,
            "presets": _preset_discovery_view(
                snapshot, principal, target_name
            ),
        }
    return targets

def _placement_effective_stages(
    profile: QueueProfile,
    stages: Mapping[str, SlurmStageConfig],
    effective_nodes: int,
    placement_overrides: Mapping[str, object],
) -> tuple[Mapping[str, SlurmStageConfig], dict[str, str]]:
    """Validate placement overrides against queue policy and inject sbatch options.

    Placement filters are additive sbatch-only filters: they never enter the
    srun stage and never change partition/account/QoS/time/resources.  An
    existing operator sbatch ``constraint`` is AND-combined with the agent
    expression; same-option operator ``exclude``/``nodelist`` values conflict.
    """
    for key in placement_overrides:
        if key not in _PLACEMENT_OVERRIDE_KEYS:
            raise PlanInvalid("unsupported placement override field")
    sbatch_template = stages.get("sbatch", SlurmStageConfig())
    sbatch_options = dict(sbatch_template.options)
    canonical: dict[str, str] = {}
    policy = getattr(profile, "placement", None)
    if not isinstance(policy, PlacementPolicy):
        raise PlanInvalid("queue placement policy is not valid")
    if "exclude" in placement_overrides and "nodelist" in placement_overrides:
        raise PlanInvalid(
            "placement overrides 'exclude' and 'nodelist' cannot be combined"
        )
    if "constraint" in placement_overrides:
        value = placement_overrides["constraint"]
        if not isinstance(value, str) or not value:
            raise PlanInvalid("override 'constraint' must be a string")
        if (
            policy.mode == "deny"
            or (
                policy.mode == "allowlist"
                and not policy.allowed_constraints
            )
            or (
                policy.mode == "allow"
                and policy.allowed_constraints == ()
            )
        ):
            raise PlanInvalid(
                "constraint placement overrides are not enabled for this queue"
            )
        allowed_atoms = (
            None
            if policy.mode == "allow" and policy.allowed_constraints is None
            else frozenset(policy.allowed_constraints or ())
        )
        try:
            expression = placement_module.validate_constraint_expression(
                value,
                allowed_atoms,
                field="override constraint",
            )
        except placement_module.PlacementError as exc:
            raise PlanInvalid(str(exc)) from exc
        if "constraint" in sbatch_options:
            try:
                combined = placement_module.compose_constraint_with_operator(
                    sbatch_options["constraint"], expression
                )
            except placement_module.PlacementError as exc:
                raise PlanInvalid(
                    "override 'constraint' cannot be combined with the "
                    f"configured operator constraint: {exc}"
                ) from exc
            sbatch_options["constraint"] = combined
        else:
            sbatch_options["constraint"] = expression
        canonical["constraint"] = expression
    for key in ("exclude", "nodelist"):
        if key not in placement_overrides:
            continue
        value = placement_overrides[key]
        if not isinstance(value, str) or not value:
            raise PlanInvalid(f"override {key!r} must be a string")
        approved_items = (
            policy.excludable_nodes if key == "exclude" else policy.nodelist_nodes
        )
        if (
            policy.mode == "deny"
            or (
                policy.mode == "allowlist"
                and not approved_items
            )
            or (
                policy.mode == "allow"
                and approved_items == ()
            )
        ):
            raise PlanInvalid(
                f"{key} placement overrides are not enabled for this queue"
            )
        if key in sbatch_options:
            raise PlanInvalid(
                f"placement override {key!r} conflicts with the configured "
                "sbatch option"
            )
        try:
            nodes = placement_module.expand_hostlist(
                value, field=f"override {key}"
            )
            canonical_value = placement_module.canonical_hostlist(
                value, field=f"override {key}"
            )
        except placement_module.PlacementError as exc:
            raise PlanInvalid(str(exc)) from exc
        if approved_items is not None:
            approved = set(approved_items)
            if any(node not in approved for node in nodes):
                raise PlanInvalid(
                    f"override {key!r} contains a node that is not approved by "
                    "the queue placement policy"
                )
        if key == "nodelist" and len(nodes) != effective_nodes:
            raise PlanInvalid(
                "override 'nodelist' must expand to exactly the effective "
                "node count"
            )
        sbatch_options[key] = canonical_value
        canonical[key] = canonical_value
    sbatch_stage = SlurmStageConfig(
        options=sbatch_options,
        mapping=dict(sbatch_template.mapping),
        account=sbatch_template.account,
    )
    updated = dict(stages)
    updated["sbatch"] = sbatch_stage
    return MappingProxyType(updated), canonical


def _compute_profile_values(
    target: TargetConfig,
    profile: QueueProfile,
    normalized_overrides: Mapping[str, object],
    walltime_minutes: int,
    *,
    plan_context: str | None = None,
    placement_overrides: Mapping[str, object] | None = None,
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
    placement_canonical: dict[str, str] = {}
    if placement_overrides:
        stages, placement_canonical = _placement_effective_stages(
            profile, stages, resolved.nodes, placement_overrides
        )
        derived = _derived_target(target, profile.node, allocation, stages)
        try:
            allocation_module.validate_managed_stages(derived)
            allocation_module.validate_conflicts(derived, nodes=resolved.nodes)
            resolved = allocation_module.compute_plan(
                derived, dict(normalized_overrides)
            )
            allocation_module.render_args(derived, resolved)
        except ConfigError as exc:
            raise PlanInvalid(str(exc)) from exc
        except AssertionError as exc:
            raise PlanInvalid(
                "the effective plan does not render to valid flags"
            ) from exc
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
    prefix = f"{plan_context}: " if plan_context else ""
    if gpus_per > profile.node.gpus:
        raise PlanInvalid(
            f"{prefix}requested resources exceed the node shape: "
            f"gpus-per-node {gpus_per} > node.gpus {profile.node.gpus}"
        )
    if cpus_per > profile.node.cpus:
        raise PlanInvalid(
            f"{prefix}requested resources exceed the node shape: "
            f"cpus-per-node {cpus_per} > node.cpus {profile.node.cpus}"
        )
    if mem_per > profile.node.memory_mib:
        raise PlanInvalid(
            f"{prefix}requested resources exceed the node shape: "
            f"mem-per-node {mem_per} MiB > node.memory_mib {profile.node.memory_mib} MiB"
        )
    if nodes > profile.max_nodes:
        raise PlanInvalid(
            f"{prefix}requested resources exceed the permitted queue bounds: "
            f"nodes {nodes} > max-nodes {profile.max_nodes}"
        )
    if gpus_per > profile.max_gpus_per_node:
        raise PlanInvalid(
            f"{prefix}requested resources exceed the permitted queue bounds: "
            f"gpus-per-node {gpus_per} > max-gpus-per-node {profile.max_gpus_per_node}"
        )
    if cpus_per > profile.max_cpus_per_node:
        raise PlanInvalid(
            f"{prefix}requested resources exceed the permitted queue bounds: "
            f"cpus-per-node {cpus_per} > max-cpus-per-node {profile.max_cpus_per_node}"
        )
    if mem_per > profile.max_mem_mib_per_node:
        raise PlanInvalid(
            f"{prefix}requested resources exceed the permitted queue bounds: "
            f"mem-per-node {mem_per} MiB > max-mem-per-node "
            f"{profile.max_mem_mib_per_node} MiB"
        )
    if (
        walltime_minutes <= 0
        or walltime_minutes > profile.max_time_minutes
        or walltime_minutes > MAX_POLICY_MINUTES
    ):
        detail = (
            f"walltime {walltime_minutes} minutes > max-time "
            f"{profile.max_time_minutes} minutes"
        )
        if walltime_minutes > MAX_POLICY_MINUTES:
            detail = (
                f"walltime {walltime_minutes} minutes > supported maximum "
                f"{MAX_POLICY_MINUTES} minutes"
            )
        raise PlanInvalid(
            f"{prefix}requested duration exceeds the permitted queue bounds: {detail}"
        )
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
        "placement_overrides": placement_canonical,
    }


def _validate_canonical_environment_config(
    target: TargetConfig,
    profile: QueueProfile,
    environment: QueueEnvironment,
) -> None:
    try:
        _validate_environment_effective(
            target, environment, error_cls=ConfigError
        )
        if (
            environment.walltime_minutes is not None
            and environment.walltime_minutes > profile.max_time_minutes
        ):
            raise ConfigError(
                f"environment {environment.name!r} walltime exceeds the "
                "queue max-time cap: "
                f"{environment.walltime_minutes} minutes > "
                f"{profile.max_time_minutes} minutes"
            )
        _validate_environment_defaults_for(profile, environment)
        merged = _merge_plan_defaults_for(profile, environment, {})
        walltime = (
            environment.walltime_minutes
            if environment.walltime_minutes is not None
            else profile.default_time_minutes
        )
        _compute_profile_values(
            target,
            profile,
            dict(merged.overrides),
            walltime,
            plan_context="default plan",
        )
        if _effective_max_nodes(profile) >= 2:
            merged_multi = _merge_plan_defaults_for(
                profile, environment, {"nodes": 2}
            )
            _compute_profile_values(
                target,
                profile,
                dict(merged_multi.overrides),
                walltime,
                plan_context="two-node plan",
            )
    except PolicyError as exc:
        raise ConfigError(
            f"target {target.name!r}: queue {profile.name!r} environment "
            f"{environment.name!r} is not a valid plan: {exc.safe_message}"
        ) from exc
    except ConfigError as exc:
        raise ConfigError(
            f"target {target.name!r}: queue {profile.name!r} environment "
            f"{environment.name!r} is not a valid plan: {exc}"
        ) from exc


def _validate_v2_target_policy(target: TargetConfig, policy: TargetSlurmPolicy) -> None:
    if policy.queues:
        # Canonical queue targets deploy under container.storage-root and need
        # the runtime for build/dial; fail at load instead of at job runtime.
        # Pure discovery-only stub targets may omit the container only when an
        # explicit bundle deploy-dir keeps route-helper inspection available.
        stub_only = all(
            isinstance(queue, StubQueue) for queue in policy.queues.values()
        )
        if not (
            target.container is None
            and _canonical_stub_bundle_allows_container_omission(
                stub_only=stub_only, bundle=target.bundle
            )
        ):
            _require_canonical_slurm_container(target.name, target.container)
    if policy.inspect is not None:
        unknown_fields = sorted(
            set(policy.inspect.fields) - set(DISCOVERY_FIELDS)
        )
        if unknown_fields:
            raise ConfigError(
                f"target {target.name!r}: inspect.fields contains unknown "
                f"field(s): {', '.join(unknown_fields)}"
            )
    full_queues: list[str] = []
    for name, queue in policy.queues.items():
        if isinstance(queue, StubQueue):
            if queue.name != name:
                raise ConfigError(
                    f"target {target.name!r}: queue mapping key {name!r} does "
                    f"not match stub name {queue.name!r}"
                )
            if queue.test is not None:
                if queue.test.partition != queue.partition:
                    raise ConfigError(
                        f"target {target.name!r}: stub queue {name!r} test "
                        "partition does not match named partition"
                    )
            continue
        if not isinstance(queue, QueueProfile):
            raise ConfigError(
                f"target {target.name!r}: queue {name!r} has an unsupported type"
            )
        if queue.name != name:
            raise ConfigError(
                f"target {target.name!r}: queue mapping key {name!r} does not "
                f"match profile name {queue.name!r}"
            )
        full_queues.append(name)
        if not queue.environments:
            raise ConfigError(
                f"target {target.name!r}: queue {name!r} must declare at least "
                "one queue-local environment"
            )
        if queue.default_environment is None:
            if len(queue.environments) > 1:
                raise ConfigError(
                    f"target {target.name!r}: queue {name!r} with multiple "
                    "environments requires default-environment"
                )
        elif queue.default_environment not in queue.environments:
            raise ConfigError(
                f"target {target.name!r}: queue {name!r} default-environment "
                f"{queue.default_environment!r} is not a local environment"
            )
        try:
            _validate_profile_bounds(queue)
            _validate_association(queue.association)
        except PolicyError as exc:
            raise ConfigError(
                f"target {target.name!r}: queue {name!r} is not valid: "
                f"{exc.safe_message}"
            ) from exc
        for env_name, environment in queue.environments.items():
            if not isinstance(environment, QueueEnvironment):
                raise ConfigError(
                    f"target {target.name!r}: queue {name!r} environment "
                    f"{env_name!r} has an unsupported type"
                )
            if environment.name != env_name:
                raise ConfigError(
                    f"target {target.name!r}: queue {name!r} environment key "
                    f"{env_name!r} does not match name {environment.name!r}"
                )
            _validate_canonical_environment_config(target, queue, environment)
        if queue.test is not None and queue.test.partition not in (
            queue.partition,
            name,
        ):
            raise ConfigError(
                f"target {target.name!r}: queue {name!r} test partition does "
                "not match the queue partition or alias"
            )
    if policy.default_queue is None:
        if full_queues:
            raise ConfigError(
                f"target {target.name!r}: a target with runnable queues "
                "requires default-queue"
            )
    else:
        default_queue = policy.queues.get(policy.default_queue)
        if not isinstance(default_queue, QueueProfile):
            raise ConfigError(
                f"target {target.name!r}: default-queue must name a full queue"
            )
    if policy.shared_queue is not None:
        shared_queue = policy.queues.get(policy.shared_queue)
        if not isinstance(shared_queue, QueueProfile):
            raise ConfigError(
                f"target {target.name!r}: shared-queue must name a full queue"
            )
        if _effective_default_environment(shared_queue) is None:
            raise ConfigError(
                f"target {target.name!r}: shared-queue requires a default "
                "environment"
            )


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
    _validate_v2_target_policy(target, policy)


def _environment_resolved_defaults(
    target_config: TargetConfig,
    profile: QueueProfile,
    environment: QueueEnvironment,
) -> dict[str, object]:
    try:
        merged = _merge_plan_defaults_for(profile, environment, {})
    except ConfigError as exc:
        raise PlanInvalid(str(exc)) from exc
    walltime = (
        environment.walltime_minutes
        if environment.walltime_minutes is not None
        else profile.default_time_minutes
    )
    values = _compute_profile_values(
        target_config, profile, dict(merged.overrides), walltime
    )
    resolved = values["resolved"]
    return {
        "nodes": resolved.nodes,
        "gpus_per_node": resolved.gpus_per_node or 0,
        "cpus_per_node": resolved.cpus_per_node or 0,
        "mem_per_node_mib": resolved.memory_per_node_mib or 0,
        "walltime_minutes": walltime,
        "architecture": environment.architecture,
    }


def _capabilities_v2(
    snapshot: PolicySnapshot,
    principal: str,
    target: str,
    target_config: TargetConfig,
    client_config: ClientConfig,
    policy: TargetSlurmPolicy,
    client_policy: ClientSlurmPolicy,
    *,
    environment_support: bool,
) -> CapabilitySet:
    inspect_policy = policy.inspect
    visible_queues = [
        name
        for name in policy.queues
        if queue_visible(snapshot, principal, target, name)
    ]
    # Inspection, drafts and discovery fields require at least one visible
    # queue: a bare target anchor or alias-only grant cannot authorize them,
    # and inspection operations without a visible queue fail closed.
    inspect_enabled = bool(inspect_policy is not None and visible_queues)
    inspect_operations = (
        frozenset(inspect_policy.operations)
        if inspect_enabled and inspect_policy is not None
        else frozenset()
    )
    inspect_fields = (
        frozenset(inspect_policy.fields)
        if inspect_enabled and inspect_policy is not None
        else frozenset()
    )
    queue_profiles: dict[str, Mapping[str, object]] = {}
    any_runnable = False
    any_can_submit = False
    any_can_test = False
    any_associations = False
    for name in visible_queues:
        queue = policy.queues[name]
        entry = queue_access(client_policy, target, name)
        if entry is None:
            continue
        reasons = queue_runnable_reasons(
            policy, client_policy, target, name, client_config
        )
        if isinstance(queue, StubQueue):
            effective_max = effective_queue_max_jobs(
                client_policy, target, name
            )
            can_test = bool(entry.test and queue.test is not None)
            can_associate = bool(
                entry.associations
                and inspect_enabled
                and "own-associations" in inspect_fields
            )
            if can_test:
                any_can_test = True
            if can_associate:
                any_associations = True
            queue_profiles[name] = MappingProxyType(
                {
                    "partition": queue.partition,
                    "account": None,
                    "use_site_account": False,
                    "qos": None,
                    "use_site_qos": False,
                    "max_nodes": None,
                    "max_gpus_per_node": None,
                    "max_cpus_per_node": None,
                    "max_mem_per_node_mib": None,
                    "max_time_minutes": None,
                    "default_time_minutes": None,
                    "environments": MappingProxyType({}),
                    "default_environment": None,
                    "max_jobs": entry.max_jobs,
                    "effective_max_jobs": effective_max,
                    "can_submit": False,
                    "can_test": can_test,
                    "can_associate": can_associate,
                    "discovery_only": True,
                    "runnable": False,
                    "stub": True,
                    "reasons": list(reasons),
                }
            )
            continue
        local_names = set(queue.environments)
        usable_names = sorted(set(entry.environments) & local_names)
        environments: dict[str, object] = {}
        for env_name in usable_names:
            environment = queue.environments[env_name]
            environments[env_name] = MappingProxyType(
                _environment_resolved_defaults(
                    target_config, queue, environment
                )
            )
        default_candidate = _effective_default_environment(queue)
        default_environment = (
            default_candidate
            if default_candidate in set(usable_names)
            else None
        )
        effective_max = effective_queue_max_jobs(
            client_policy, target, name
        )
        runnable = bool(usable_names)
        can_submit = bool(runnable and effective_max > 0)
        can_test = bool(
            entry.test
            and queue.test is not None
            and bool(usable_names)
        )
        can_associate = bool(
            entry.associations
            and inspect_enabled
            and "own-associations" in inspect_fields
        )
        if runnable:
            any_runnable = True
        if can_submit:
            any_can_submit = True
        if can_test:
            any_can_test = True
        if can_associate:
            any_associations = True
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
                "environments": MappingProxyType(environments),
                "default_environment": default_environment,
                "max_jobs": entry.max_jobs,
                "effective_max_jobs": effective_max,
                "can_submit": can_submit,
                "can_test": can_test,
                "can_associate": can_associate,
                "discovery_only": not runnable,
                "runnable": runnable,
                "stub": False,
                "reasons": list(reasons),
            }
        )
    drafts = inspect_enabled
    discovery_visible = bool(inspect_enabled and inspect_fields)
    own_associations = bool(
        discovery_visible
        and "own-associations" in inspect_fields
        and any_associations
    )
    shared_use_allowed = False
    shared_queue_visible: str | None = None
    shared_create_allowed = False
    shared_queue = policy.shared_queue
    if shared_queue is not None:
        shared_profile = policy.queues.get(shared_queue)
        if (
            isinstance(shared_profile, QueueProfile)
            and queue_visible(snapshot, principal, target, shared_queue)
        ):
            shared_entry = queue_access(
                client_policy, target, shared_queue
            )
            shared_default = _effective_default_environment(shared_profile)
            env_ok = bool(
                shared_default is not None
                and shared_entry is not None
                and shared_default in shared_entry.environments
            )
            if (
                shared_entry is not None
                and shared_entry.shared_use
                and env_ok
            ):
                shared_use_allowed = True
                shared_queue_visible = shared_queue
                shared_create_allowed = shared_create_granted(
                    client_policy,
                    target,
                    shared_queue,
                    client_config,
                )
    presets_view = _preset_discovery_view(snapshot, principal, target)
    preset_runnable = any(
        isinstance(entry, Mapping) and bool(entry.get("runnable"))
        for entry in presets_view.values()
    )
    preset_can_submit = any(
        isinstance(entry, Mapping) and bool(entry.get("can_submit"))
        for entry in presets_view.values()
    )
    operations: set[str] = set()
    if any_runnable or preset_runnable:
        operations.add("preview")
    if any_can_submit or preset_can_submit:
        operations.add("submit")
    if inspect_operations:
        operations.add("inspect")
    if discovery_visible:
        operations.add("discover_partitions")
    if own_associations:
        operations.add("own_associations")
    if any_can_test:
        operations.add("test")
    if shared_use_allowed:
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
        scheduler_test=any_can_test,
        shared_create=shared_create_allowed,
        shared_queue=shared_queue_visible,
        helper_protocol=HELPER_PROTOCOL_VERSION,
        capability_version=CAPABILITY_VERSION,
        queue_environments=True,
        config_versions=(2,),
        environment_support=environment_support,
        presets=presets_view,
    )


def _capabilities(
    snapshot: PolicySnapshot,
    principal: str,
    target: str,
    *,
    environment_support: bool = False,
) -> CapabilitySet:
    target_config = snapshot.config.targets.get(target)
    if target_config is None:
        raise _not_found()
    client_config = snapshot.config.clients.get(principal)
    client_policy = _client_policy_for(snapshot, principal)
    if client_config is None or not (
        client_config.may_access(target) or target in client_policy.access
    ):
        raise PolicyDenied("target access denied")
    policy = _target_policy_for(snapshot, target)
    return _capabilities_v2(
        snapshot,
        principal,
        target,
        target_config,
        client_config,
        policy,
        client_policy,
        environment_support=environment_support,
    )

def association_matches_test_policy(
    test_policy: TestPolicy, association: Association
) -> bool:
    """Return whether *association* explicitly matches the test policy.

    A site-default dimension must be named with ``SITE_DEFAULT_SENTINEL`` in
    ``pairs``/``accounts``/``qos``; a concrete name never authorizes an
    inferred scheduler default.
    """
    account, qos = _validate_association(association)
    required_account = (
        SITE_DEFAULT_SENTINEL if association.use_site_account else account
    )
    required_qos = (
        SITE_DEFAULT_SENTINEL if association.use_site_qos else qos
    )
    if test_policy.pairs is not None:
        return (required_account, required_qos) in set(test_policy.pairs)
    allowed_accounts = test_policy.accounts or ()
    allowed_qos = test_policy.qos or ()
    if not allowed_accounts or not allowed_qos:
        return False
    return required_account in allowed_accounts and required_qos in allowed_qos


def _check_test_policy_common(
    test_policy: TestPolicy,
    *,
    association: Association,
    resources: ResourceVector,
    walltime_minutes: int,
    site_default_authorized: bool,
) -> None:
    _validate_association(association)
    if (
        association.use_site_account or association.use_site_qos
    ) and not site_default_authorized:
        # Only an explicit queue-profile site-default selection authorizes the
        # scheduler default for tests; inferred omissions stay denied.
        raise PolicyDenied("scheduler testing is not permitted for this association")
    if not association_matches_test_policy(test_policy, association):
        raise PolicyDenied("scheduler testing is not permitted for this association")
    if (
        resources.nodes > test_policy.max_nodes
        or resources.gpus > test_policy.max_nodes * test_policy.max_gpus_per_node
        or resources.cpus > test_policy.max_nodes * test_policy.max_cpus_per_node
        or resources.memory_mib > test_policy.max_nodes * test_policy.max_mem_mib_per_node
        or walltime_minutes > test_policy.max_time_minutes
    ):
        raise PlanInvalid("test request exceeds permitted bounds")
    nodes = resources.nodes
    if (
        nodes <= 0
        or resources.gpus // nodes > test_policy.max_gpus_per_node
        or resources.cpus // nodes > test_policy.max_cpus_per_node
        or resources.memory_mib // nodes > test_policy.max_mem_mib_per_node
    ):
        raise PlanInvalid("test request exceeds permitted bounds")


def _target_node_shape(target_config: TargetConfig, *, strict: bool) -> NodeShape:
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


# ---------------------------------------------------------------------------
# Public resolver
# ---------------------------------------------------------------------------

def _canonical_test_association(test_policy: TestPolicy) -> Association:
    if test_policy.pairs is not None:
        for account, qos in test_policy.pairs:
            if account == SITE_DEFAULT_SENTINEL or qos == SITE_DEFAULT_SENTINEL:
                continue
            return Association(
                account=account,
                use_site_account=False,
                qos=qos,
                use_site_qos=False,
            )
        raise PolicyDenied(
            "scheduler testing is not permitted for this association"
        )
    accounts = [
        entry
        for entry in (test_policy.accounts or ())
        if entry != SITE_DEFAULT_SENTINEL
    ]
    qos_values = [
        entry
        for entry in (test_policy.qos or ())
        if entry != SITE_DEFAULT_SENTINEL
    ]
    if not accounts or not qos_values:
        raise PolicyDenied(
            "scheduler testing is not permitted for this association"
        )
    return Association(
        account=accounts[0],
        use_site_account=False,
        qos=qos_values[0],
        use_site_qos=False,
    )


def _stub_test_probe_fields(
    target_config: TargetConfig,
    stub: StubQueue,
    explicit_overrides: Mapping[str, object],
    requested_minutes: int | None,
) -> dict[str, object]:
    if any(key in explicit_overrides for key in _PLACEMENT_OVERRIDE_KEYS):
        raise _invalid_request(
            "placement overrides are not permitted for scheduler tests"
        )
    test_policy = stub.test
    if test_policy is None:
        raise PolicyDenied("scheduler testing is not enabled")
    association = _canonical_test_association(test_policy)
    node_shape = NodeShape(
        cpus=test_policy.max_cpus_per_node,
        gpus=test_policy.max_gpus_per_node,
        memory_mib=test_policy.max_mem_mib_per_node,
    )
    # cpu-proportional pins the maxima when no per-node override is given (all
    # capacities become defaults), while permitting valid below-maximum
    # overrides that full/exclusive mode would reject as partial shapes.
    allocation = AllocationConfig(
        single_node="cpu-proportional",
        multi_node="full",
        max_nodes=test_policy.max_nodes,
    )
    mapping = {
        "nodes": "nodes",
        "cpus-per-node": "cpus-per-task",
        "memory-per-node": "mem",
    }
    if test_policy.max_gpus_per_node > 0:
        mapping["gpus-per-node"] = "gres"
    stages = MappingProxyType(
        {
            "sbatch": SlurmStageConfig(
                options={"ntasks-per-node": 1},
                mapping=mapping,
            ),
            "srun": SlurmStageConfig(
                options={"ntasks-per-node": 1, "cpu-bind": "none"},
                mapping={
                    "nodes": "nodes",
                    "cpus-per-node": "cpus-per-task",
                },
            ),
        }
    )
    profile = QueueProfile(
        name=stub.name,
        partition=stub.partition,
        association=association,
        node=node_shape,
        allocation=allocation,
        stages=stages,
        max_nodes=test_policy.max_nodes,
        max_gpus_per_node=test_policy.max_gpus_per_node,
        max_cpus_per_node=test_policy.max_cpus_per_node,
        max_mem_mib_per_node=test_policy.max_mem_mib_per_node,
        max_time_minutes=test_policy.max_time_minutes,
        default_time_minutes=test_policy.max_time_minutes,
    )
    walltime = (
        requested_minutes
        if requested_minutes is not None
        else test_policy.max_time_minutes
    )
    if walltime > test_policy.max_time_minutes:
        raise PlanInvalid(
            "requested duration exceeds the permitted queue bounds"
        )
    values = _compute_profile_values(
        target_config, profile, dict(explicit_overrides), walltime
    )
    _check_test_policy_common(
        test_policy,
        association=association,
        resources=values["resources"],
        walltime_minutes=walltime,
        site_default_authorized=False,
    )
    origins: dict[str, str] = {
        key: "request" for key in explicit_overrides
    }
    origins["walltime_minutes"] = (
        "request" if requested_minutes is not None else "target"
    )
    return {
        "queue": stub.name,
        "profile": profile,
        "environment": None,
        "partition": values["partition"],
        "association": values["association"],
        "node_shape": values["node_shape"],
        "resources": values["resources"],
        "allocation_mode": values["allocation_mode"],
        "stages": values["stages"],
        "resolved": values["resolved"],
        "derived": values["derived"],
        "walltime_minutes": walltime,
        "defaults_origin": MappingProxyType(origins),
        "deployment_id": None,
        "deployment_digest": None,
        "recipe_build_revision": None,
        "container_user": None,
        "root_mode": None,
        "clean_image": None,
        "image_digest": None,
        "clean_source": None,
        "derived_source_revision": None,
        "available_root_modes": MappingProxyType({}),
        "home_base": None,
        "queue_limits": None,
    }


def _queue_limits_summary(profile: QueueProfile) -> Mapping[str, object]:
    """Frozen concrete per-job ceilings from a resolved QueueProfile.

    The node ceiling distinguishes the queue's configured ``limits.nodes``
    from the effective planning ceiling ``min(limits.nodes,
    allocation.max-nodes)``.  All values are concrete; presence/pin metadata
    is intentionally not exposed here or included in any plan digest.
    """
    return MappingProxyType(
        {
            "max_nodes": profile.max_nodes,
            "effective_max_nodes": _effective_max_nodes(profile),
            "max_gpus_per_node": profile.max_gpus_per_node,
            "max_cpus_per_node": profile.max_cpus_per_node,
            "max_mem_per_node_mib": profile.max_mem_mib_per_node,
            "max_time_minutes": profile.max_time_minutes,
        }
    )


def _canonical_environment_fields(
    target_config: TargetConfig,
    profile: QueueProfile,
    environment: QueueEnvironment,
    *,
    explicit_overrides: Mapping[str, object],
    requested_minutes: int | None,
    request_root_mode: str | None,
    data_handles: tuple[str, ...] = (),
    data_plan_digest: str | None = None,
) -> dict[str, object]:
    try:
        _validate_environment_defaults_for(profile, environment)
    except ConfigError as exc:
        raise PlanInvalid(str(exc)) from exc
    effective_root, container_user = _validate_environment_effective(
        target_config,
        environment,
        requested_root_mode=request_root_mode,
        error_cls=PlanInvalid,
    )
    resource_overrides: dict[str, object] = {}
    placement_input: dict[str, object] = {}
    for override_key, override_value in explicit_overrides.items():
        if override_key in _PLACEMENT_OVERRIDE_KEYS:
            placement_input[str(override_key)] = override_value
        else:
            resource_overrides[override_key] = override_value
    if "mode" in resource_overrides:
        nodes_requested = resource_overrides.get(
            "nodes", environment.nodes or 1
        )
        if isinstance(nodes_requested, bool) or not isinstance(
            nodes_requested, int
        ) or nodes_requested < 1:
            raise PlanInvalid("requested node count is not valid")
        configured = (
            (profile.allocation.single_node or "gpu-proportional")
            if nodes_requested == 1
            else (profile.allocation.multi_node or "full")
        )
        if resource_overrides["mode"] != configured:
            raise _invalid_request(
                "mode changes are not permitted on named queues"
            )
    try:
        merged = _merge_plan_defaults_for(
            profile, environment, resource_overrides
        )
    except ConfigError as exc:
        raise PlanInvalid(str(exc)) from exc
    walltime = (
        requested_minutes
        if requested_minutes is not None
        else (
            environment.walltime_minutes
            if environment.walltime_minutes is not None
            else profile.default_time_minutes
        )
    )
    if walltime > profile.max_time_minutes:
        raise PlanInvalid(
            "requested duration exceeds the permitted queue bounds: "
            f"environment {environment.name!r} walltime {walltime} minutes > "
            f"max-time {profile.max_time_minutes} minutes"
        )
    values = _compute_profile_values(
        target_config,
        profile,
        dict(merged.overrides),
        walltime,
        plan_context=f"environment {environment.name!r}",
        placement_overrides=placement_input or None,
    )
    origins: dict[str, str] = {}
    origins.update(dict(environment.defaults_origin))
    for key, value in merged.origins.items():
        origins[str(key)] = str(value)
    origins["walltime_minutes"] = (
        "request"
        if requested_minutes is not None
        else (
            "environment"
            if environment.walltime_minutes is not None
            else "queue"
        )
    )
    if (
        request_root_mode is not None
        and environment.root_mode != request_root_mode
    ):
        origins["root_mode"] = "request"
    elif environment.root_mode is not None:
        origins["root_mode"] = environment.defaults_origin.get(
            "root_mode", "local"
        )
    else:
        origins["root_mode"] = "target"
    if environment.container_user is not None:
        origins["container_user"] = environment.defaults_origin.get(
            "container_user", "local"
        )
    else:
        origins["container_user"] = "target"
    home_base = _resolve_home_base(
        target_config, profile.name, environment.name
    )
    deployment_id = deployment_id_for(
        target_config.name, profile.name, environment.name
    )
    recipe_revision = recipe_build_revision_for(
        target_config,
        profile,
        environment,
        root_mode=effective_root,
        container_user=container_user,
    )
    clean_source: str | None = None
    derived_source_revision: str | None = None
    if effective_root == "clean":
        try:
            clean_source = clean_source_for(
                "clean", environment.clean_image, environment.image_digest
            )
        except ValueError as exc:
            raise PlanInvalid(str(exc)) from exc
        if clean_source == "derived":
            derived_source_revision = derived_source_revision_for(
                target_config,
                profile,
                environment,
                container_user=container_user,
            )
    available_root_modes = available_root_modes_for(
        target_config, environment
    )
    deployment_digest = deployment_digest_for(
        target_config,
        profile,
        environment,
        root_mode=effective_root,
        container_user=container_user,
        home_base=home_base,
        data_handles=data_handles,
        data_plan_digest=data_plan_digest,
    )
    return {
        "queue": profile.name,
        "profile": profile,
        "environment": environment.name,
        "partition": values["partition"],
        "association": values["association"],
        "node_shape": values["node_shape"],
        "resources": values["resources"],
        "allocation_mode": values["allocation_mode"],
        "stages": values["stages"],
        "resolved": values["resolved"],
        "derived": values["derived"],
        "walltime_minutes": walltime,
        "defaults_origin": MappingProxyType(origins),
        "deployment_id": deployment_id,
        "deployment_digest": deployment_digest,
        "recipe_build_revision": recipe_revision,
        "container_user": container_user,
        "root_mode": effective_root,
        "clean_image": environment.clean_image,
        "image_digest": environment.image_digest,
        "clean_source": clean_source,
        "derived_source_revision": derived_source_revision,
        "available_root_modes": available_root_modes,
        "home_base": home_base,
        "queue_limits": _queue_limits_summary(profile),
        "placement_overrides": dict(values.get("placement_overrides", {})),
    }


def _resolve_canonical_plan(
    snapshot: PolicySnapshot,
    request: PlanInput,
    mode: PlanMode,
    normalized: Mapping[str, object],
    target_config: TargetConfig,
    target_policy: TargetSlurmPolicy,
    client_policy: ClientSlurmPolicy,
    client_config: ClientConfig,
    *,
    scope: PlanScope | None = None,
) -> tuple[dict[str, object], bool]:
    target_name = request.target
    principal = request.principal
    overrides = dict(normalized["overrides"])
    requested_minutes = normalized["walltime_minutes"]
    data_handles = tuple(normalized.get("data_handles", ()) or ())
    data_plan_digest = normalized.get("data_plan_digest")
    if mode == "test" and data_handles:
        raise _invalid_request(
            "data_handles are not supported for scheduler tests"
        )
    is_alias_scope = scope is not None and scope.preset_alias is not None
    if is_alias_scope and any(
        key in overrides for key in _PLACEMENT_OVERRIDE_KEYS
    ):
        raise _invalid_request(
            "placement overrides are not permitted for preset aliases"
        )
    if is_alias_scope and (
        request.kind != "private" or mode not in ("preview", "submit")
    ):
        raise PolicyDenied("operation denied")
    if is_alias_scope and scope.fixed_pair:
        binding = scope.preset_binding
        if binding is None or binding.queue is None or binding.environment is None:
            raise _not_found()
        queue_name = binding.queue
        environment_name = binding.environment
        if request.queue is not None and request.queue != queue_name:
            raise _not_found()
        if (
            request.environment is not None
            and request.environment != environment_name
        ):
            raise _not_found()
        if not preset_pair_authorized(
            scope,
            client_policy,
            target_policy,
            queue_name,
            environment_name,
        ):
            raise _not_found()
        profile = target_policy.queues.get(queue_name)
        if not isinstance(profile, QueueProfile):
            raise _not_found()
        environment = profile.environments.get(environment_name)
        if environment is None:
            raise _not_found()
        fields = _canonical_environment_fields(
            target_config,
            profile,
            environment,
            explicit_overrides=overrides,
            requested_minutes=requested_minutes,
            request_root_mode=request.root_mode,
            data_handles=data_handles,
            data_plan_digest=data_plan_digest,
        )
        return fields, False
    if request.kind == "shared":
        if mode == "test":
            raise _invalid_request("shared plans cannot be scheduler-tested")
        shared_queue = target_policy.shared_queue
        if shared_queue is None:
            raise PolicyDenied("shared queue is not permitted")
        if request.queue is not None:
            if (
                request.queue not in target_policy.queues
                or not queue_visible(
                    snapshot, principal, target_name, request.queue
                )
            ):
                raise _not_found()
            if request.queue != shared_queue:
                raise PolicyDenied("shared jobs use the fixed shared queue")
        else:
            if (
                shared_queue not in target_policy.queues
                or not queue_visible(
                    snapshot, principal, target_name, shared_queue
                )
            ):
                raise PolicyDenied("shared queue is not permitted")
        queue_name = shared_queue
        profile = target_policy.queues.get(queue_name)
        if not isinstance(profile, QueueProfile):
            raise PolicyDenied("shared queue is not permitted")
        entry = queue_access(client_policy, target_name, queue_name)
        if entry is None:
            raise PolicyDenied("shared queue is not permitted")
        if not shared_use_granted(client_policy, target_name, queue_name):
            raise PolicyDenied("shared access is not permitted")
        default_env = _effective_default_environment(profile)
        if (
            default_env is None
            or default_env not in profile.environments
        ):
            raise PolicyDenied("default environment is not available")
        if (
            request.environment is not None
            and request.environment != default_env
        ):
            raise PolicyDenied("shared jobs use the pinned environment")
        if not environment_granted(
            client_policy, target_name, queue_name, default_env
        ):
            raise PolicyDenied("default environment is not permitted")
        environment = profile.environments[default_env]
        if overrides:
            raise _invalid_request(
                "overrides are not permitted for shared jobs"
            )
        if request.root_mode is not None or request.home is not None:
            raise _invalid_request(
                "root/home overrides are not permitted for shared jobs"
            )
        if mode in ("shared_create", "submit"):
            if not shared_create_granted(
                client_policy, target_name, queue_name, client_config
            ):
                raise PolicyDenied("shared creation is not permitted")
        pinned_walltime = (
            environment.walltime_minutes
            if environment.walltime_minutes is not None
            else profile.default_time_minutes
        )
        if (
            requested_minutes is not None
            and requested_minutes != pinned_walltime
        ):
            raise PolicyDenied("shared jobs use the pinned plan")
        fields = _canonical_environment_fields(
            target_config,
            profile,
            environment,
            explicit_overrides={},
            requested_minutes=None,
            request_root_mode=None,
            data_handles=data_handles,
            data_plan_digest=data_plan_digest,
        )
        return fields, True

    # Private canonical plan.
    if request.queue is not None:
        if (
            request.queue not in target_policy.queues
            or not queue_visible(
                snapshot, principal, target_name, request.queue
            )
        ):
            raise _not_found()
        queue_name = request.queue
        queue_omitted = False
    else:
        default_queue = target_policy.default_queue
        if (
            default_queue is None
            or default_queue not in target_policy.queues
            or not queue_visible(
                snapshot, principal, target_name, default_queue
            )
        ):
            raise PolicyDenied("default queue is not permitted")
        queue_name = default_queue
        queue_omitted = True
    queue = target_policy.queues[queue_name]
    if isinstance(queue, StubQueue):
        if queue_omitted:
            raise PolicyDenied("default queue is not permitted")
        if mode != "test":
            raise PolicyDenied("queue is not runnable")
        if request.environment is not None:
            raise PlanInvalid("queue does not provide environments")
        entry = queue_access(client_policy, target_name, queue_name)
        if entry is None or not entry.test:
            raise PolicyDenied("scheduler testing is not permitted")
        if queue.test is None:
            raise PolicyDenied("scheduler testing is not enabled")
        if data_handles:
            raise _invalid_request(
                "data_handles are not supported for scheduler tests"
            )
        fields = _stub_test_probe_fields(
            target_config, queue, overrides, requested_minutes
        )
        return fields, False
    if not isinstance(queue, QueueProfile):
        raise PolicyDenied("queue is not runnable")
    entry = queue_access(client_policy, target_name, queue_name)
    if entry is None:
        raise _not_found()
    if request.environment is not None:
        environment = queue.environments.get(request.environment)
        if environment is None:
            raise _not_found()
        if not environment_granted(
            client_policy, target_name, queue_name, request.environment
        ):
            raise _not_found()
        environment_name = request.environment
    else:
        default_env = _effective_default_environment(queue)
        if default_env is None or default_env not in queue.environments:
            raise PolicyDenied("default environment is not available")
        if not environment_granted(
            client_policy, target_name, queue_name, default_env
        ):
            raise PolicyDenied("default environment is not permitted")
        environment_name = default_env
        environment = queue.environments[default_env]
    if is_alias_scope:
        if not preset_pair_authorized(
            scope,
            client_policy,
            target_policy,
            queue_name,
            environment_name,
        ):
            raise _not_found()
    if mode == "test":
        if not entry.test:
            raise PolicyDenied("scheduler testing is not permitted")
        if queue.test is None:
            raise PolicyDenied("scheduler testing is not enabled")
    fields = _canonical_environment_fields(
        target_config,
        queue,
        environment,
        explicit_overrides=overrides,
        requested_minutes=requested_minutes,
        request_root_mode=request.root_mode,
        data_handles=data_handles,
        data_plan_digest=data_plan_digest,
    )
    if mode == "test":
        _check_test_policy_common(
            queue.test,
            association=fields["association"],
            resources=fields["resources"],
            walltime_minutes=fields["walltime_minutes"],
            site_default_authorized=True,
        )
    return fields, False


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
    presets_policy = getattr(snapshot, "presets", None)
    definitions = (
        getattr(presets_policy, "definitions", None)
        if presets_policy is not None
        else None
    )
    if not isinstance(definitions, Mapping):
        definitions = {}
    is_alias = (
        isinstance(request.target, str) and request.target in definitions
    )
    operation = (
        "preview"
        if mode == "preview"
        else ("submit" if mode == "submit" else str(mode))
    )
    if is_alias:
        supplied = _validate_alias_envelope(request)
        resolution = resolve_selector(
            snapshot,
            request.principal,
            request.target,
            kind=request.kind,
            mode=mode,
            operation=operation,
        )
        scope, effective_request, normalized = _prepare_alias_request_inputs(
            request, resolution, supplied
        )
    else:
        normalized = _validate_request_schema(request)
        if mode == "shared_create" and request.kind != "shared":
            raise _invalid_request("shared_create requires kind='shared'")
        if mode == "test" and request.kind == "shared":
            raise _invalid_request("shared plans cannot be scheduler-tested")
        resolution = resolve_selector(
            snapshot,
            request.principal,
            request.target,
            kind=request.kind,
            mode=mode,
            operation=operation,
        )
        scope = None
        effective_request = request

    data_selection = _normalize_data_selection(effective_request)
    normalized = {**normalized, **data_selection}
    prepared_sandbox_value = bool(
        normalized.get("prepared_sandbox", effective_request.prepared_sandbox)
    )
    effective_request = replace(
        effective_request,
        run_mode=normalized.get("run_mode"),
        run_command=tuple(normalized.get("run_command", ())),
        run_env=tuple(normalized.get("run_env", ())),
        run_cwd=normalized.get("run_cwd"),
        workspace_scope=normalized.get("workspace_scope"),
        workspace_mode=normalized.get("workspace_mode"),
        data_handles=data_selection["data_handles"],
        data_plan=None,
        prepared_sandbox=prepared_sandbox_value,
    )

    # Authorize the resolved physical target before any resolution/default.
    client_config, target_config = _authorize_target(
        snapshot,
        request.principal,
        resolution.physical_target,
        scope=scope,
    )
    target_policy = _target_policy_for(snapshot, resolution.physical_target)
    client_policy = _client_policy_for(snapshot, request.principal)
    profiled = bool(target_policy.queues)
    if not profiled:
        raise UnsupportedFeature(
            "managed Slurm plans require a config v2 canonical queue target"
        )
    if is_alias:
        resolved_preset = resolution.resolved_preset
        binding = resolution.binding
        if resolved_preset is None or binding is None:
            raise _not_found()
        selector_value: str | None = resolution.selector
        preset_alias_value: str | None = resolution.preset_alias
        preset_locks_value: Mapping[str, object] = MappingProxyType(
            dict(resolved_preset.locks)
        )
        preset_binding_digest_value: str | None = binding.binding_digest
        preset_lock_digest_value: str | None = binding.lock_digest
        preset_parent_chain_value: tuple[str, ...] = tuple(
            resolved_preset.parent_chain
        )
    else:
        selector_value = None
        preset_alias_value = None
        preset_locks_value = _empty_map()
        preset_binding_digest_value = None
        preset_lock_digest_value = None
        preset_parent_chain_value = ()
    overrides = dict(normalized["overrides"])
    requested_minutes = normalized["walltime_minutes"]
    intent_digest = _intent_digest_for(
        effective_request,
        normalized,
        include_environment=True,
        selector=selector_value,
        preset_alias=preset_alias_value,
        preset_binding_digest=preset_binding_digest_value,
        preset_lock_digest=preset_lock_digest_value,
        preset_parent_chain=preset_parent_chain_value,
    )

    fields, shared = _resolve_canonical_plan(
        snapshot,
        effective_request,
        mode,
        normalized,
        target_config,
        target_policy,
        client_policy,
        client_config,
        scope=scope,
    )
    queue_value = fields["queue"]
    partition = fields["partition"]
    association = fields["association"]
    node_shape = fields["node_shape"]
    resources = fields["resources"]
    allocation_mode = fields["allocation_mode"]
    stages = fields["stages"]
    resolved = fields["resolved"]
    derived = fields["derived"]
    walltime_minutes = fields["walltime_minutes"]
    environment_value = fields["environment"]
    deployment_id = fields["deployment_id"]
    deployment_digest = fields["deployment_digest"]
    recipe_build_revision = fields["recipe_build_revision"]
    container_user = fields["container_user"]
    root_mode_value = fields["root_mode"]
    clean_image = fields["clean_image"]
    image_digest = fields["image_digest"]
    clean_source = fields.get("clean_source")
    if not isinstance(clean_source, str):
        clean_source = None
    derived_source_revision = fields.get("derived_source_revision")
    if not isinstance(derived_source_revision, str):
        derived_source_revision = None
    available_root_modes_raw = fields.get("available_root_modes")
    available_root_modes: Mapping[str, str]
    if isinstance(available_root_modes_raw, Mapping):
        available_root_modes = MappingProxyType(
            dict(cast(Mapping[str, str], available_root_modes_raw))
        )
    else:
        available_root_modes = MappingProxyType({})
    home_base = fields["home_base"]
    defaults_origin = fields["defaults_origin"]
    requested_selectors = _requested_selectors_for(effective_request)
    queue_limits_value = fields.get("queue_limits")
    placement_overrides_value = fields.get("placement_overrides") or {}

    if effective_request.run_mode == "headless" and resources.nodes != 1:
        raise PlanInvalid("headless jobs are single-node")
    workspace_dir_value: str | None = None
    workspace_scope_value = effective_request.workspace_scope
    workspace_mode_value = effective_request.workspace_mode
    if effective_request.kind == "shared":
        shared_workspace_dir = _workspace_dir_for_principal(
            target_config, effective_request.principal, "shared"
        )
        _validate_workspace_layout(
            target_config,
            queue=queue_value,
            environment=environment_value,
            workspace_dir=shared_workspace_dir,
        )
    if workspace_scope_value is not None:
        if effective_request.kind != "private":
            raise _invalid_request("workspace is only permitted for private jobs")
        if workspace_scope_value == "shared" and not _shared_use_capability_allowed(
            snapshot,
            effective_request.principal,
            resolution.physical_target,
            target_policy,
            client_policy,
        ):
            raise PolicyDenied("shared access is not permitted")
        workspace_dir_value = _workspace_dir_for_principal(
            target_config, effective_request.principal, workspace_scope_value
        )
        _validate_workspace_layout(
            target_config,
            queue=queue_value,
            environment=environment_value,
            workspace_dir=workspace_dir_value,
        )
    if effective_request.run_cwd is not None:
        container_user_value = fields["container_user"]
        allowed = ["/home/" + str(container_user_value)]
        if workspace_scope_value is not None:
            allowed.append(WORKSPACE_MOUNT_PATH)
        for mount_spec in normalized.get("data_mounts", ()) or ():
            mount_path = mount_spec.get("mount_path") if isinstance(mount_spec, Mapping) else None
            if isinstance(mount_path, str) and mount_path:
                allowed.append(mount_path)
        cwd = effective_request.run_cwd
        if not any(cwd == prefix or cwd.startswith(prefix + "/") for prefix in allowed):
            raise _invalid_request("cwd must be inside the home or mounted workspace")

    runtime = (
        target_config.container.runtime
        if target_config.container is not None
        else None
    )
    if prepared_sandbox_value and (
        runtime != "apptainer" or (root_mode_value or "fakeroot") != "fakeroot"
    ):
        raise PlanInvalid("prepared_sandbox requires Apptainer fakeroot root mode")
    bundle_revision = _bundle_revision(target_config)
    plan_digest = _plan_digest_for(
        intent_digest=intent_digest,
        policy_revision=snapshot.revision,
        target=effective_request.target,
        kind=effective_request.kind,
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
        environment=environment_value,
        deployment_id=deployment_id,
        deployment_digest=deployment_digest,
        recipe_build_revision=recipe_build_revision,
        container_user=container_user,
        root_mode=root_mode_value,
        clean_image=clean_image,
        image_digest=image_digest,
        clean_source=clean_source,
        derived_source_revision=derived_source_revision,
        selector=selector_value,
        preset_alias=preset_alias_value,
        preset_binding_digest=preset_binding_digest_value,
        preset_lock_digest=preset_lock_digest_value,
        preset_parent_chain=preset_parent_chain_value,
        run_mode=effective_request.run_mode,
        run_command=tuple(effective_request.run_command),
        run_env=tuple(effective_request.run_env),
        run_cwd=effective_request.run_cwd,
        workspace_scope=workspace_scope_value,
        workspace_mode=workspace_mode_value,
        workspace_dir=workspace_dir_value,
        data_handles=tuple(normalized.get("data_handles", ()) or ()),
        data_plan_digest=normalized.get("data_plan_digest"),
        prepared_sandbox=prepared_sandbox_value,
    )
    effective = EffectivePlan(
        principal=request.principal,
        target=effective_request.target,
        kind=effective_request.kind,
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
        _managed=bool(profiled),
        environment=environment_value,
        deployment_id=deployment_id,
        deployment_digest=deployment_digest,
        recipe_build_revision=recipe_build_revision,
        container_user=container_user,
        root_mode=root_mode_value,
        clean_image=clean_image,
        image_digest=image_digest,
        clean_source=clean_source,
        derived_source_revision=derived_source_revision,
        available_root_modes=available_root_modes,
        home_base=home_base,
        defaults_origin=defaults_origin,
        requested_selectors=requested_selectors,
        queue_limits=queue_limits_value,
        selector=selector_value,
        preset_alias=preset_alias_value,
        preset_locks=preset_locks_value,
        preset_binding_digest=preset_binding_digest_value,
        preset_lock_digest=preset_lock_digest_value,
        preset_parent_chain=preset_parent_chain_value,
        run_mode=effective_request.run_mode,
        run_command=tuple(effective_request.run_command),
        run_env=tuple(effective_request.run_env),
        run_cwd=effective_request.run_cwd,
        workspace_scope=workspace_scope_value,
        workspace_mode=workspace_mode_value,
        workspace_dir=workspace_dir_value,
        data_handles=tuple(normalized.get("data_handles", ()) or ()),
        data_mounts=tuple(normalized.get("data_mounts", ()) or ()),
        data_audience=tuple(normalized.get("data_audience", ()) or ()),
        data_plan_digest=normalized.get("data_plan_digest"),
        placement_overrides=MappingProxyType(
            {
                str(key): str(value)
                for key, value in dict(placement_overrides_value).items()
            }
        ),
        prepared_sandbox=prepared_sandbox_value,
    )
    render_mode: RenderMode = "test_only" if mode == "test" else "submit"
    rendered = _render_plan_impl(effective, render_mode)
    effective = replace(effective, rendered=rendered)
    verify_rendered_plan(effective, rendered)
    if is_alias:
        verify_preset_locks(effective, rendered, resolution)
    return effective


# ---------------------------------------------------------------------------
# Rendering and verification
# ---------------------------------------------------------------------------

def _is_sha256_digest(value: object) -> bool:
    return (
        isinstance(value, str)
        and value.startswith("sha256:")
        and len(value) == 71
        and all(ch in "0123456789abcdef" for ch in value[7:])
    )


def _validate_effective_plan_preset_fields(plan: EffectivePlan) -> None:
    """Validate additive preset identity fields and frozen lock digest.

    Direct plans must keep all preset fields at their empty defaults.  Alias
    plans must carry a complete selector/alias/binding identity, a canonical
    explicit lock map whose digest recomputes exactly and a parent chain ending
    in the selected alias.  Tampering fails closed before rendering/summary.
    """
    if plan.preset_alias is None:
        if (
            plan.selector is not None
            or plan.preset_binding_digest is not None
            or plan.preset_lock_digest is not None
            or bool(plan.preset_parent_chain)
            or (isinstance(plan.preset_locks, Mapping) and bool(plan.preset_locks))
            or not isinstance(plan.preset_locks, Mapping)
        ):
            raise PlanInvalid("effective plan preset fields are inconsistent")
        return
    if not isinstance(plan.preset_alias, str) or not plan.preset_alias:
        raise PlanInvalid("effective plan preset alias is not valid")
    if plan.selector != plan.preset_alias:
        raise PlanInvalid("effective plan selector does not match its preset alias")
    if not _is_sha256_digest(plan.preset_binding_digest):
        raise PlanInvalid("effective plan preset binding digest is not valid")
    if not _is_sha256_digest(plan.preset_lock_digest):
        raise PlanInvalid("effective plan preset lock digest is not valid")
    if not isinstance(plan.preset_locks, Mapping):
        raise PlanInvalid("effective plan preset locks are not valid")
    clean_locks: dict[str, object] = {}
    for key, value in plan.preset_locks.items():
        if not isinstance(key, str) or key not in presets_module.PRESET_LOCK_PATHS:
            raise PlanInvalid("effective plan preset lock path is not valid")
        if key in ("queue", "environment"):
            if not isinstance(value, str) or not value:
                raise PlanInvalid("effective plan preset lock value is not valid")
        elif key == "allocation.mode":
            if not isinstance(value, str) or value not in ALLOCATION_MODES:
                raise PlanInvalid("effective plan preset lock value is not valid")
        else:
            if isinstance(value, bool) or not isinstance(value, int):
                raise PlanInvalid("effective plan preset lock value is not valid")
            if key == "allocation.gpus-per-node":
                if value < 0 or value > MAX_POLICY_COUNT:
                    raise PlanInvalid(
                        "effective plan preset lock value is not valid"
                    )
            elif key == "slurm.sbatch.time":
                if value < 1 or value > MAX_POLICY_MINUTES:
                    raise PlanInvalid(
                        "effective plan preset lock value is not valid"
                    )
            elif key == "allocation.mem-per-node":
                if value < 1 or value > MAX_POLICY_MEMORY_MIB:
                    raise PlanInvalid(
                        "effective plan preset lock value is not valid"
                    )
            else:
                if value < 1 or value > MAX_POLICY_COUNT:
                    raise PlanInvalid(
                        "effective plan preset lock value is not valid"
                    )
        clean_locks[key] = value
    if presets_module.lock_digest_for(clean_locks) != plan.preset_lock_digest:
        raise PlanInvalid(
            "effective plan preset lock digest does not match its locks"
        )
    chain = tuple(plan.preset_parent_chain or ())
    if (
        not chain
        or not all(isinstance(entry, str) and entry for entry in chain)
        or chain[-1] != plan.preset_alias
    ):
        raise PlanInvalid("effective plan preset provenance is not valid")


def _reconstruct_target_and_resolved(
    plan: EffectivePlan,
) -> tuple[TargetConfig, ResolvedPlan]:
    _validate_effective_plan_preset_fields(plan)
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
        if len(body) >= 2 and body[0] in _SHORT_NAMES_WITH_VALUE:
            return body[0], body[1:]
        return body, None
    return "", None


_CANONICAL_OPTION_NAMES = {
    "A": "account",
    "p": "partition",
    "q": "qos",
    "t": "time",
    "N": "nodes",
    "n": "ntasks",
    "J": "job-name",
    "o": "output",
    "e": "error",
    "a": "array",
    "d": "dependency",
    "G": "gpus",
    "c": "cpus-per-task",
    "D": "chdir",
    "M": "clusters",
}
_SHORT_NAMES_WITH_VALUE = frozenset(_CANONICAL_OPTION_NAMES)

_HELPER_FLAG_OPTIONS = frozenset({"exclusive", "parsable", "test-only"})
_HELPER_IDENTIFIER_OPTIONS = frozenset({"account", "partition", "qos"})
_HELPER_OPTION_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,63}$")
_HELPER_OPTION_VALUE_RE = re.compile(r"^[A-Za-z0-9_./:@+,=%+-]{1,512}$")
_HELPER_IDENTIFIER_VALUE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")


def _canonical_opt_name(name: str) -> str:
    return _CANONICAL_OPTION_NAMES.get(name, name)


def _validate_argv(
    argv: tuple[str, ...],
    *,
    stage: str,
    mode: RenderMode,
    managed: bool = False,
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
        if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in arg):
            raise PlanInvalid(f"{stage} argv contains a control character")
        is_long = arg.startswith("--")
        if not is_long and managed:
            raise PlanInvalid(
                f"{stage} argv contains an unsupported short option"
            )
        name, value = _option_name(arg)
        if not name:
            raise PlanInvalid(f"{stage} argv contains an unexpected positional argument")
        if not is_long and name not in _SHORT_NAMES_WITH_VALUE:
            raise PlanInvalid(
                f"{stage} argv contains an unsupported short option"
            )
        canonical = _canonical_opt_name(name)
        helper_name = name if is_long else canonical
        if not _HELPER_OPTION_NAME_RE.match(helper_name):
            raise PlanInvalid(f"{stage} argv contains an invalid option name")
        if canonical in PROHIBITED_RENDER_OPTIONS:
            raise PlanInvalid(
                f"{stage} argv contains a prohibited scheduler option {canonical!r}"
            )
        if "plugin" in canonical or canonical.startswith("spank"):
            raise PlanInvalid(
                f"{stage} argv contains a prohibited scheduler option {canonical!r}"
            )
        if canonical in _HELPER_FLAG_OPTIONS:
            if value is not None:
                raise PlanInvalid(
                    f"{stage} argv option {canonical!r} does not accept a value"
                )
        else:
            if value is None:
                raise PlanInvalid(
                    f"{stage} argv option {canonical!r} requires a value"
                )
            if canonical == "constraint":
                try:
                    placement_module.validate_rendered_constraint(
                        value, field=f"{stage} {canonical}"
                    )
                    valid_value = True
                except placement_module.PlacementError:
                    valid_value = None
            elif canonical in ("exclude", "nodelist"):
                try:
                    placement_module.validate_rendered_hostlist(
                        value, field=f"{stage} {canonical}"
                    )
                    valid_value = True
                except placement_module.PlacementError:
                    valid_value = None
            else:
                valid_value = _HELPER_OPTION_VALUE_RE.match(value)
            if not valid_value:
                raise PlanInvalid(
                    f"{stage} argv option {canonical!r} has an invalid value"
                )
            if (
                canonical in _HELPER_IDENTIFIER_OPTIONS
                and not _HELPER_IDENTIFIER_VALUE_RE.match(value)
            ):
                raise PlanInvalid(
                    f"{stage} argv option {canonical!r} has an invalid value"
                )
        if managed and stage == "sbatch" and (
            canonical not in SUPPORTED_SBATCH_OPTIONS
            and canonical not in ("parsable", "test-only", "output", "error")
        ):
            raise PlanInvalid(
                f"sbatch argv contains an option {canonical!r} that is not "
                "permitted: unsupported sbatch option (not supported by the "
                "provisioning helper); the helper accepts only the supported "
                "allocation option allowlist"
            )
        if managed and stage == "srun" and canonical not in ALLOCATION_SBATCH_OPTIONS:
            raise PlanInvalid(
                f"srun argv contains an option {canonical!r} that is not "
                "permitted: unsupported srun option; managed srun accepts only "
                "the supported allocation option allowlist"
            )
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
            "mem-per-gpu",
            "exclusive",
            "test-only",
            "parsable",
            "job-name",
            "output",
            "error",
            "constraint",
            "exclude",
            "nodelist",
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
        family_counts.get(k, 0)
        for k in ("mem", "mem-per-cpu", "mem-per-gpu")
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
        "job-name",
        "output",
        "error",
        "constraint",
        "exclude",
        "nodelist",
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
        upper = stripped[:8].upper()
        if upper.startswith(_SCRIPT_DIRECTIVES):
            raise PlanInvalid(
                "sbatch script must not contain scheduler directives "
                "(#SBATCH/#PBS/#BSUB)"
            )


def _target_is_managed(target: TargetConfig) -> bool:
    return policy_enables_managed_submit(
        getattr(target, "slurm_policy", None)
    ) or slurm_config_enables_managed_submit(getattr(target, "slurm", None))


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
    shape = _target_node_shape(target, strict=managed)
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
    _validate_effective_plan_preset_fields(plan)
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
        environment=plan.environment,
        deployment_id=plan.deployment_id,
        deployment_digest=plan.deployment_digest,
        recipe_build_revision=plan.recipe_build_revision,
        container_user=plan.container_user,
        root_mode=plan.root_mode,
        clean_image=plan.clean_image,
        image_digest=plan.image_digest,
        clean_source=plan.clean_source,
        derived_source_revision=plan.derived_source_revision,
        selector=plan.selector,
        preset_alias=plan.preset_alias,
        preset_binding_digest=plan.preset_binding_digest,
        preset_lock_digest=plan.preset_lock_digest,
        preset_parent_chain=plan.preset_parent_chain,
        run_mode=plan.run_mode,
        run_command=tuple(plan.run_command or ()),
        run_env=tuple(plan.run_env or ()),
        run_cwd=plan.run_cwd,
        workspace_scope=plan.workspace_scope,
        workspace_mode=plan.workspace_mode,
        workspace_dir=plan.workspace_dir,
        data_handles=tuple(plan.data_handles or ()),
        data_plan_digest=plan.data_plan_digest,
        prepared_sandbox=bool(plan.prepared_sandbox),
    )
    if expected_digest != plan.plan_digest:
        raise PlanInvalid("effective plan digest does not match the plan fields")
    managed = bool(plan._managed) or plan.queue is not None
    target, resolved = _reconstruct_target_and_resolved(plan)
    managed = managed or _target_is_managed(target)
    _check_plan_consistency(plan, target, resolved, managed)
    if managed:
        for stage_label, allowed_options in (
            ("sbatch", SUPPORTED_SBATCH_OPTIONS),
            ("srun", ALLOCATION_SBATCH_OPTIONS),
        ):
            stage_obj = plan.stages.get(stage_label)
            if not isinstance(stage_obj, SlurmStageConfig):
                continue
            for key, value in stage_obj.options.items():
                key_text = str(key)
                if isinstance(value, (list, tuple)):
                    raise PlanInvalid(
                        f"{stage_label} stage option {key_text!r} is not "
                        "permitted: managed stages accept scalar values only"
                    )
                if stage_label == "sbatch" and key_text in SUBMISSION_ONLY_PROTOCOL_OPTIONS:
                    raise PlanInvalid(
                        f"sbatch stage option {key_text!r} is not permitted: "
                        "submission-only sbatch options are owned by the "
                        "managed renderer"
                    )
                if key_text not in allowed_options:
                    raise PlanInvalid(
                        f"{stage_label} stage contains an option {key_text!r} "
                        f"that is not permitted: unsupported {stage_label} "
                        "option (not supported by the provisioning helper); "
                        "managed stages accept only the supported allocation "
                        "option allowlist"
                    )
    try:
        if managed:
            allocation_module.validate_managed_stages(target)
        allocation_module.validate_conflicts(target, nodes=resolved.nodes)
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


def _effective_stage_cpus(
    items: list[tuple[str, str, str | None]],
    *,
    cpu_canon: str,
    cpu_value: int,
    nodes: int,
    gpus_per_node: int,
) -> int:
    """Return effective per-node CPUs implied by a stage's resource options.

    Mirrors the provisioning helper: task layouts multiply ``--cpus-per-task``,
    ``--cpus-per-gpu`` multiplies by the requested GPUs per node, and
    ``--mincpus`` raises the request to a floor.
    """
    tpn_matches = _matches(items, "ntasks-per-node")
    ntasks_matches = _matches(items, "ntasks")
    if len(tpn_matches) > 1 or len(ntasks_matches) > 1:
        raise PlanInvalid("stage argv repeats a task layout option")
    tpn = (
        _parse_int_option(tpn_matches[0][1], what="ntasks-per-node")
        if tpn_matches
        else None
    )
    ntasks = (
        _parse_int_option(ntasks_matches[0][1], what="ntasks")
        if ntasks_matches
        else None
    )
    if tpn is not None and ntasks is not None:
        if ntasks != tpn * nodes:
            raise PlanInvalid("stage argv task layout does not match nodes")
        tasks_per_node = tpn
    elif tpn is not None:
        tasks_per_node = tpn
    elif ntasks is not None:
        if ntasks % nodes != 0:
            raise PlanInvalid("stage argv task layout does not match nodes")
        tasks_per_node = ntasks // nodes
    else:
        tasks_per_node = 1
    if tasks_per_node < 1:
        raise PlanInvalid("stage argv task layout must be positive")
    if cpu_canon == "cpus-per-task":
        effective = cpu_value * tasks_per_node
    elif cpu_canon == "cpus-per-node":
        effective = cpu_value
    elif cpu_canon == "cpus-per-gpu":
        if gpus_per_node < 1:
            raise PlanInvalid(
                "stage argv requests CPUs per GPU for a zero-GPU plan"
            )
        effective = cpu_value * gpus_per_node
    else:
        raise PlanInvalid("stage argv has an unsupported CPU option")
    mincpus_matches = _matches(items, "mincpus")
    if len(mincpus_matches) > 1:
        raise PlanInvalid("stage argv repeats the mincpus option")
    if mincpus_matches:
        mincpus = _parse_int_option(mincpus_matches[0][1], what="mincpus")
        effective = max(effective, mincpus)
    return effective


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


_SCRIPT_OPTION_TO_LOCK_PATH = {
    "nodes": "allocation.nodes",
    "time": "slurm.sbatch.time",
    "gres": "allocation.gpus-per-node",
    "gpus": "allocation.gpus-per-node",
    "gpus-per-node": "allocation.gpus-per-node",
    "gpus-per-task": "allocation.gpus-per-node",
    "cpus-per-task": "allocation.cpus-per-node",
    "cpus-per-node": "allocation.cpus-per-node",
    "cpus-per-gpu": "allocation.cpus-per-node",
    "mincpus": "allocation.cpus-per-node",
    "mem": "allocation.mem-per-node",
    "mem-per-cpu": "allocation.mem-per-node",
    "mem-per-gpu": "allocation.mem-per-node",
    "exclusive": "allocation.mode",
    "partition": "queue",
    "account": "queue",
    "qos": "queue",
}


def _script_lock_path(tokens: list[str], locks: Mapping[str, object]) -> str:
    first_known: str | None = None
    for token in tokens:
        name, _value = _option_name(token)
        if not name:
            continue
        canonical = _canonical_opt_name(name)
        path = _SCRIPT_OPTION_TO_LOCK_PATH.get(canonical)
        if path is None:
            continue
        if path in locks:
            return path
        if first_known is None:
            first_known = path
    return first_known if first_known is not None else "target"


def verify_preset_locks(
    plan: EffectivePlan, rendered: RenderedPlan, resolved: object
) -> None:
    """Prove a final alias plan and structured argv satisfy every preset lock.

    Compares the final plan fields and per-node resource shape against the
    resolved lock map and verifies the structured sbatch/srun option vectors
    (canonical options, no alternate GRES/CPU/memory spellings, exclusivity,
    partition/account/qos, no test-only/script directives).  Any unprovable
    equality fails closed with ``PresetLocked(path, "planner_mismatch")``.
    """
    if not isinstance(plan, EffectivePlan):
        raise _invalid_request("plan must be an EffectivePlan")
    if not isinstance(rendered, RenderedPlan):
        raise _invalid_request("rendered must be a RenderedPlan")

    source: object = resolved
    if isinstance(source, SelectorResolution):
        if source.resolved_preset is None or source.binding is None:
            raise PresetLocked("target", "planner_mismatch")
        source = source.binding
    elif isinstance(source, PlanScope):
        if source.preset_alias is None or source.preset_binding is None:
            raise PresetLocked("target", "planner_mismatch")
        source = source.preset_binding
    else:
        candidate = getattr(source, "binding", None)
        if candidate is not None and isinstance(
            getattr(candidate, "locks", None), Mapping
        ):
            source = candidate
        else:
            candidate = getattr(source, "preset_binding", None)
            if candidate is not None and isinstance(
                getattr(candidate, "locks", None), Mapping
            ):
                source = candidate

    if isinstance(source, EffectivePlan):
        alias = source.preset_alias
        target = source.target
        locks_value = source.preset_locks
        binding_digest = source.preset_binding_digest
        lock_digest = source.preset_lock_digest
        parent_chain = source.preset_parent_chain
        source_queue = None
        source_environment = None
    else:
        alias = getattr(source, "alias", None)
        target = getattr(source, "target", None)
        locks_value = getattr(source, "locks", None)
        binding_digest = getattr(source, "binding_digest", None)
        lock_digest = getattr(source, "lock_digest", None)
        parent_chain = getattr(source, "parent_chain", ())
        source_queue = getattr(source, "queue", None)
        source_environment = getattr(source, "environment", None)
    if (
        not isinstance(alias, str)
        or not alias
        or not isinstance(target, str)
        or not target
        or not isinstance(locks_value, Mapping)
    ):
        raise PresetLocked("target", "planner_mismatch")
    locks = {str(key): value for key, value in locks_value.items()}

    def mismatch(path: str) -> None:
        raise PresetLocked(path, "planner_mismatch")

    if plan.preset_alias != alias or plan.selector != alias:
        mismatch("target")
    if plan.target != target:
        mismatch("target")
    if binding_digest is not None and plan.preset_binding_digest != binding_digest:
        mismatch("target")
    if lock_digest is not None and plan.preset_lock_digest != lock_digest:
        mismatch("target")
    if parent_chain and tuple(plan.preset_parent_chain) != tuple(parent_chain):
        mismatch("target")
    if not isinstance(plan.preset_locks, Mapping) or dict(plan.preset_locks) != locks:
        mismatch("target")
    if getattr(rendered, "plan_digest", None) != plan.plan_digest:
        mismatch("target")
    if getattr(rendered, "mode", None) not in (None, "submit"):
        mismatch("target")

    queue_lock = locks.get("queue", source_queue)
    if queue_lock is None:
        queue_lock = source_queue
    environment_lock = locks.get("environment", source_environment)
    if environment_lock is None:
        environment_lock = source_environment
    if queue_lock is not None and plan.queue != str(queue_lock):
        mismatch("queue")
    if environment_lock is not None and plan.environment != str(environment_lock):
        mismatch("environment")

    nodes_lock = locks.get("allocation.nodes")
    mode_lock = locks.get("allocation.mode")
    gpus_lock = locks.get("allocation.gpus-per-node")
    cpus_lock = locks.get("allocation.cpus-per-node")
    mem_lock = locks.get("allocation.mem-per-node")
    time_lock = locks.get("slurm.sbatch.time")

    nodes = plan.resources.nodes
    if isinstance(nodes, bool) or not isinstance(nodes, int) or nodes <= 0:
        mismatch("allocation.nodes")
    if time_lock is not None and plan.walltime_minutes != int(time_lock):
        mismatch("slurm.sbatch.time")
    if mode_lock is not None and plan.allocation_mode != str(mode_lock):
        mismatch("allocation.mode")
    if nodes_lock is not None and nodes != int(nodes_lock):
        mismatch("allocation.nodes")
    if plan.resources.gpus % nodes != 0:
        mismatch("allocation.gpus-per-node")
    if plan.resources.cpus % nodes != 0:
        mismatch("allocation.cpus-per-node")
    if plan.resources.memory_mib % nodes != 0:
        mismatch("allocation.mem-per-node")
    per_gpus = plan.resources.gpus // nodes
    per_cpus = plan.resources.cpus // nodes
    per_mem = plan.resources.memory_mib // nodes
    if gpus_lock is not None and per_gpus != int(gpus_lock):
        mismatch("allocation.gpus-per-node")
    if cpus_lock is not None and per_cpus != int(cpus_lock):
        mismatch("allocation.cpus-per-node")
    if mem_lock is not None and per_mem != int(mem_lock):
        mismatch("allocation.mem-per-node")
    if gpus_lock is not None and int(gpus_lock) == 0 and plan.resources.gpus != 0:
        mismatch("allocation.gpus-per-node")

    try:
        sbatch_items = _argv_items(tuple(rendered.sbatch_argv))
        srun_items = _argv_items(tuple(rendered.srun_argv))
    except Exception as exc:
        raise PresetLocked("target", "planner_mismatch") from exc
    for items in (sbatch_items, srun_items):
        for name, canon, _value in items:
            if not name:
                mismatch("target")
            if canon in PROHIBITED_RENDER_OPTIONS:
                mismatch("target")

    def parse_int(value: str | None, what: str, path: str) -> int:
        try:
            return _parse_int_option(value, what=what)
        except (PolicyError, ValueError) as exc:
            raise PresetLocked(path, "planner_mismatch") from exc

    def parse_gpu(canon: str, value: str | None, path: str) -> int:
        try:
            return _parse_gpu_option(canon, value)
        except (PolicyError, ValueError) as exc:
            raise PresetLocked(path, "planner_mismatch") from exc

    def parse_mem(value: str | None, path: str) -> int:
        try:
            return _parse_memory_option(value)
        except (PolicyError, ValueError, ConfigError) as exc:
            raise PresetLocked(path, "planner_mismatch") from exc

    def parse_time(value: str | None, path: str) -> int:
        if value is None:
            raise PresetLocked(path, "planner_mismatch")
        try:
            return parse_duration_minutes_exact(value, where="rendered time")
        except ConfigError as exc:
            raise PresetLocked(path, "planner_mismatch") from exc

    # Nodes (managed rendering always emits a concrete node count).
    node_matches = _matches(sbatch_items, "nodes")
    if len(node_matches) != 1:
        mismatch("allocation.nodes")
    parsed_nodes = parse_int(node_matches[0][1], "nodes", "allocation.nodes")
    if parsed_nodes != nodes or (
        nodes_lock is not None and parsed_nodes != int(nodes_lock)
    ):
        mismatch("allocation.nodes")
    srun_nodes = _matches(srun_items, "nodes")
    if srun_nodes:
        if len(srun_nodes) != 1:
            mismatch("allocation.nodes")
        srun_parsed_nodes = parse_int(
            srun_nodes[0][1], "nodes", "allocation.nodes"
        )
        if srun_parsed_nodes != nodes or (
            nodes_lock is not None and srun_parsed_nodes != int(nodes_lock)
        ):
            mismatch("allocation.nodes")

    # Walltime.
    time_matches = _matches(sbatch_items, "time")
    if time_lock is not None:
        if len(time_matches) != 1:
            mismatch("slurm.sbatch.time")
        parsed_time = parse_time(time_matches[0][1], "slurm.sbatch.time")
        if parsed_time != int(time_lock) or parsed_time != plan.walltime_minutes:
            mismatch("slurm.sbatch.time")
    else:
        if len(time_matches) > 1:
            mismatch("slurm.sbatch.time")
        if time_matches:
            parsed_time = parse_time(time_matches[0][1], "slurm.sbatch.time")
            if parsed_time != plan.walltime_minutes:
                mismatch("slurm.sbatch.time")
        elif plan.walltime_minutes > 0:
            mismatch("slurm.sbatch.time")
    if _matches(srun_items, "time"):
        mismatch("slurm.sbatch.time")

    # GPU per-node (canonical gres/gpus-per-node; reject alternate spellings).
    gpu_names = ("gres", "gpus", "gpus-per-node", "gpus-per-task")
    sbatch_gpus = [
        (canon, value)
        for _name, canon, value in sbatch_items
        if canon in gpu_names
    ]
    srun_gpus = [
        (canon, value)
        for _name, canon, value in srun_items
        if canon in gpu_names
    ]
    allowed_gpu = ("gres", "gpus-per-node")
    if gpus_lock is not None and int(gpus_lock) == 0:
        if sbatch_gpus or srun_gpus:
            mismatch("allocation.gpus-per-node")
        if plan.resources.gpus != 0:
            mismatch("allocation.gpus-per-node")
    elif gpus_lock is not None:
        if len(sbatch_gpus) != 1:
            mismatch("allocation.gpus-per-node")
        canon, value = sbatch_gpus[0]
        if canon not in allowed_gpu:
            mismatch("allocation.gpus-per-node")
        parsed_gpu = parse_gpu(canon, value, "allocation.gpus-per-node")
        if parsed_gpu != int(gpus_lock) or parsed_gpu != per_gpus:
            mismatch("allocation.gpus-per-node")
        if srun_gpus:
            if len(srun_gpus) != 1:
                mismatch("allocation.gpus-per-node")
            srun_canon, srun_value = srun_gpus[0]
            if srun_canon not in allowed_gpu:
                mismatch("allocation.gpus-per-node")
            srun_parsed_gpu = parse_gpu(
                srun_canon, srun_value, "allocation.gpus-per-node"
            )
            if srun_parsed_gpu != int(gpus_lock) or srun_parsed_gpu != per_gpus:
                mismatch("allocation.gpus-per-node")
    else:
        if per_gpus == 0:
            if sbatch_gpus or srun_gpus:
                mismatch("allocation.gpus-per-node")
        else:
            if len(sbatch_gpus) != 1:
                mismatch("allocation.gpus-per-node")
            canon, value = sbatch_gpus[0]
            if canon not in allowed_gpu:
                mismatch("allocation.gpus-per-node")
            parsed_gpu = parse_gpu(canon, value, "allocation.gpus-per-node")
            if parsed_gpu != per_gpus:
                mismatch("allocation.gpus-per-node")
            if srun_gpus:
                if len(srun_gpus) != 1:
                    mismatch("allocation.gpus-per-node")
                srun_canon, srun_value = srun_gpus[0]
                if srun_canon not in allowed_gpu:
                    mismatch("allocation.gpus-per-node")
                srun_parsed_gpu = parse_gpu(
                    srun_canon, srun_value, "allocation.gpus-per-node"
                )
                if srun_parsed_gpu != per_gpus:
                    mismatch("allocation.gpus-per-node")

    # CPU per-node.
    cpu_names = ("cpus-per-task", "cpus-per-node", "cpus-per-gpu")
    sbatch_cpus = [
        (canon, value)
        for _name, canon, value in sbatch_items
        if canon in cpu_names
    ]
    srun_cpus = [
        (canon, value)
        for _name, canon, value in srun_items
        if canon in cpu_names
    ]

    def preset_stage_cpus(
        items: list[tuple[str, str, str | None]],
        cpu_canon: str,
        cpu_value: int,
    ) -> int:
        try:
            return _effective_stage_cpus(
                items,
                cpu_canon=cpu_canon,
                cpu_value=cpu_value,
                nodes=nodes,
                gpus_per_node=per_gpus,
            )
        except PlanInvalid as exc:
            raise PresetLocked(
                "allocation.cpus-per-node", "planner_mismatch"
            ) from exc

    if cpus_lock is not None or per_cpus > 0:
        if len(sbatch_cpus) != 1:
            mismatch("allocation.cpus-per-node")
        canon, value = sbatch_cpus[0]
        if canon != "cpus-per-task":
            mismatch("allocation.cpus-per-node")
        parsed_cpu = parse_int(value, "CPU", "allocation.cpus-per-node")
        sbatch_effective = preset_stage_cpus(sbatch_items, canon, parsed_cpu)
        if sbatch_effective != per_cpus or (
            cpus_lock is not None and sbatch_effective != int(cpus_lock)
        ):
            mismatch("allocation.cpus-per-node")
        if srun_cpus:
            if len(srun_cpus) != 1:
                mismatch("allocation.cpus-per-node")
            srun_canon, srun_value = srun_cpus[0]
            if srun_canon != "cpus-per-task":
                mismatch("allocation.cpus-per-node")
            srun_parsed_cpu = parse_int(
                srun_value, "CPU", "allocation.cpus-per-node"
            )
            srun_effective = preset_stage_cpus(
                srun_items, srun_canon, srun_parsed_cpu
            )
            if srun_effective != per_cpus or (
                cpus_lock is not None and srun_effective != int(cpus_lock)
            ):
                mismatch("allocation.cpus-per-node")
        else:
            srun_mincpus = _matches(srun_items, "mincpus")
            if srun_mincpus and (
                len(srun_mincpus) != 1
                or parse_int(
                    srun_mincpus[0][1],
                    "mincpus",
                    "allocation.cpus-per-node",
                )
                > per_cpus
            ):
                mismatch("allocation.cpus-per-node")
    elif (
        sbatch_cpus
        or srun_cpus
        or _matches(sbatch_items, "mincpus")
        or _matches(srun_items, "mincpus")
    ):
        mismatch("allocation.cpus-per-node")

    # Memory per-node.
    mem_names = ("mem", "mem-per-cpu", "mem-per-gpu")
    sbatch_mem = [
        (canon, value)
        for _name, canon, value in sbatch_items
        if canon in mem_names
    ]
    srun_mem = [
        (canon, value)
        for _name, canon, value in srun_items
        if canon in mem_names
    ]
    if mem_lock is not None or per_mem > 0:
        if len(sbatch_mem) != 1:
            mismatch("allocation.mem-per-node")
        canon, value = sbatch_mem[0]
        if canon != "mem":
            mismatch("allocation.mem-per-node")
        parsed_mem = parse_mem(value, "allocation.mem-per-node")
        if parsed_mem != per_mem or (
            mem_lock is not None and parsed_mem != int(mem_lock)
        ):
            mismatch("allocation.mem-per-node")
        if srun_mem:
            if len(srun_mem) != 1:
                mismatch("allocation.mem-per-node")
            srun_canon, srun_value = srun_mem[0]
            if srun_canon != "mem":
                mismatch("allocation.mem-per-node")
            srun_parsed_mem = parse_mem(
                srun_value, "allocation.mem-per-node"
            )
            if srun_parsed_mem != per_mem or (
                mem_lock is not None and srun_parsed_mem != int(mem_lock)
            ):
                mismatch("allocation.mem-per-node")
    elif sbatch_mem or srun_mem:
        mismatch("allocation.mem-per-node")

    # Allocation mode exclusivity.
    expected_exclusive = (
        plan.allocation_mode == "exclusive"
        if mode_lock is None
        else str(mode_lock) == "exclusive"
    )
    sbatch_exclusive = _matches(sbatch_items, "exclusive")
    srun_exclusive = _matches(srun_items, "exclusive")
    if expected_exclusive:
        if (
            len(sbatch_exclusive) != 1
            or sbatch_exclusive[0][1] is not None
        ):
            mismatch("allocation.mode")
        if srun_exclusive and (
            len(srun_exclusive) != 1 or srun_exclusive[0][1] is not None
        ):
            mismatch("allocation.mode")
    elif sbatch_exclusive or srun_exclusive:
        mismatch("allocation.mode")

    # Queue/partition/account/qos against locked/final values.
    queue_path = "queue" if queue_lock is not None else "target"
    partition_expected = plan.partition or None
    partition_matches = _matches(sbatch_items, "partition")
    if partition_expected is None:
        if partition_matches:
            mismatch(queue_path)
    elif (
        len(partition_matches) != 1
        or partition_matches[0][1] != partition_expected
    ):
        mismatch(queue_path)
    expected_account = (
        None
        if plan.association.use_site_account
        else (plan.association.account or None)
    )
    account_matches = _matches(sbatch_items, "account")
    if expected_account is None:
        if account_matches:
            mismatch(queue_path)
    elif (
        len(account_matches) != 1
        or account_matches[0][1] != expected_account
    ):
        mismatch(queue_path)
    expected_qos = (
        None
        if plan.association.use_site_qos
        else (plan.association.qos or None)
    )
    qos_matches = _matches(sbatch_items, "qos")
    if expected_qos is None:
        if qos_matches:
            mismatch(queue_path)
    elif len(qos_matches) != 1 or qos_matches[0][1] != expected_qos:
        mismatch(queue_path)
    if _matches(srun_items, "partition"):
        mismatch("queue" if queue_lock is not None else "target")
    if _matches(srun_items, "qos"):
        mismatch(queue_path)
    srun_account_matches = _matches(srun_items, "account")
    if srun_account_matches:
        if (
            expected_account is None
            or len(srun_account_matches) != 1
            or srun_account_matches[0][1] != expected_account
        ):
            mismatch(queue_path)

    if _matches(sbatch_items, "test-only") or _matches(srun_items, "test-only"):
        mismatch("target")

    # Generated script directives must not restate or change a locked option.
    if rendered.sbatch_script is not None:
        if not isinstance(rendered.sbatch_script, (bytes, bytearray)):
            mismatch("target")
        try:
            script_text = bytes(rendered.sbatch_script).decode("utf-8")
        except UnicodeDecodeError as exc:
            raise PresetLocked("target", "planner_mismatch") from exc
        for line in script_text.splitlines():
            stripped = line.lstrip()
            upper = stripped[:8].upper()
            for directive in _SCRIPT_DIRECTIVES:
                if upper.startswith(directive):
                    tokens = stripped[len(directive):].split()
                    raise PresetLocked(
                        _script_lock_path(tokens, locks), "planner_mismatch"
                    )
    return None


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

    # Fixed resource requests must match the resolved per-node values
    # (manual-owner suppression is allowed only for unmanaged plans).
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
            if cpu_matches or _matches(sbatch_items, "mincpus"):
                raise PlanInvalid(
                    "sbatch argv contains a CPU option for a zero-CPU plan"
                )
        else:
            if len(cpu_matches) != 1:
                raise PlanInvalid(
                    "sbatch argv is missing or repeats CPU options"
                )
            canon, value = cpu_matches[0]
            parsed_cpu = _parse_int_option(value, what="CPU")
            try:
                effective_cpus = _effective_stage_cpus(
                    sbatch_items,
                    cpu_canon=canon,
                    cpu_value=parsed_cpu,
                    nodes=nodes,
                    gpus_per_node=per_gpus,
                )
            except PlanInvalid as exc:
                raise PlanInvalid(
                    "sbatch argv CPU request does not match the effective plan"
                ) from exc
            if effective_cpus != per_cpus:
                raise PlanInvalid(
                    "sbatch argv CPU request does not match the effective plan"
                )
    mem_names = ("mem", "mem-per-cpu", "mem-per-gpu")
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
            if cpu_matches or _matches(srun_items, "mincpus"):
                raise PlanInvalid(
                    "srun argv contains a CPU option for a zero-CPU plan"
                )
        elif cpu_matches:
            if len(cpu_matches) != 1:
                raise PlanInvalid("srun argv repeats CPU options")
            canon, value = cpu_matches[0]
            parsed_cpu = _parse_int_option(value, what="CPU")
            try:
                effective_cpus = _effective_stage_cpus(
                    srun_items,
                    cpu_canon=canon,
                    cpu_value=parsed_cpu,
                    nodes=nodes,
                    gpus_per_node=per_gpus,
                )
            except PlanInvalid as exc:
                raise PlanInvalid(
                    "srun argv CPU request does not match the effective plan"
                ) from exc
            if effective_cpus != per_cpus:
                raise PlanInvalid(
                    "srun argv CPU request does not match the effective plan"
                )
        else:
            srun_mincpus = _matches(srun_items, "mincpus")
            if srun_mincpus:
                if len(srun_mincpus) != 1:
                    raise PlanInvalid("srun argv repeats CPU options")
                try:
                    mincpus = _parse_int_option(
                        srun_mincpus[0][1], what="mincpus"
                    )
                except PlanInvalid as exc:
                    raise PlanInvalid(
                        "srun argv CPU request does not match the effective plan"
                    ) from exc
                if mincpus > per_cpus:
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
                "--parsable",
            )
        )
        if getattr(plan, "run_mode", None) == "headless":
            state_dir = binding.settings_path.rsplit("/", 1)[0]
            sbatch_list.extend(
                (
                    f"--output={state_dir}/slurm-%j.out",
                    f"--error={state_dir}/slurm-%j.err",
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
    :func:`bind_submit_rendering`, which adds the canonical
    ``--job-name=computemcp-<20hex>`` token and binds the trusted script to the
    protected settings path.
    """
    if mode not in ("submit", "test_only"):
        raise _invalid_request("invalid render mode")
    rendered = _render_plan_impl(plan, mode)
    verify_rendered_plan(plan, rendered)
    if plan.preset_alias is not None:
        verify_preset_locks(plan, rendered, plan)
    return rendered


def bind_submit_rendering(
    plan: EffectivePlan,
    *,
    managed_job_id: str,
    settings_path: str,
    job_name: str | None = None,
) -> RenderedPlan:
    """Return the canonical per-job SUBMIT rendering for a managed plan."""
    binding = SubmitBinding(
        managed_job_id=managed_job_id,
        settings_path=settings_path,
        job_name=job_name,
    )
    _validated_binding(binding)
    rendered = _render_plan_impl(plan, "submit", binding=binding)
    verify_rendered_plan(plan, rendered)
    if plan.preset_alias is not None:
        verify_preset_locks(plan, rendered, plan)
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
    target, _resolved, managed = _validated_plan_render_inputs(plan)
    _validate_argv(
        rendered.sbatch_argv, stage="sbatch", mode=mode, managed=managed
    )
    _validate_argv(
        rendered.srun_argv, stage="srun", mode="submit", managed=managed
    )
    _validate_script(rendered.sbatch_script)
    has_binding = (
        rendered.managed_job_id is not None
        or rendered.settings_path is not None
    )
    if has_binding:
        if mode != "submit":
            raise PlanInvalid("only submission rendering may carry a binding")
        if (
            rendered.managed_job_id is None
            or rendered.settings_path is None
        ):
            raise PlanInvalid("rendered plan has an incomplete submission binding")
        binding = SubmitBinding(
            managed_job_id=rendered.managed_job_id,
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

def plan_placement_constraints(plan: object) -> dict[str, str | None]:
    """Return effective sbatch placement and operator srun constraint fields.

    ``constraint``/``exclude``/``nodelist`` bind the effective sbatch stage;
    ``srun_constraint`` binds the operator-configured srun constraint (agent
    placement overrides never render to srun) so the helper can verify srun
    settings without confusing an identical operator constraint for a leak.
    """
    stages = getattr(plan, "stages", None)
    sbatch = (
        stages.get("sbatch")
        if isinstance(stages, Mapping)
        else None
    )
    srun = (
        stages.get("srun")
        if isinstance(stages, Mapping)
        else None
    )
    options = getattr(sbatch, "options", None)
    if not isinstance(options, Mapping):
        options = {}
    srun_options = getattr(srun, "options", None)
    if not isinstance(srun_options, Mapping):
        srun_options = {}
    def _renderer_option_text(value: object) -> str | None:
        # Match allocation._render_manual: False booleans are omitted and
        # True booleans render a bare flag (rejected during argv validation);
        # scalar values render through str(value).  Lists/tuples render as
        # repeated options and are rejected by managed argv validation, so no
        # single constraint text exists for them.
        if value is None or isinstance(value, bool):
            return None
        if isinstance(value, str):
            return value if value else None
        if isinstance(value, (list, tuple, Mapping)):
            return None
        return str(value) or None

    result: dict[str, str | None] = {}
    for key in _PLACEMENT_OVERRIDE_KEYS:
        result[key] = _renderer_option_text(options.get(key))
    result["srun_constraint"] = _renderer_option_text(
        srun_options.get("constraint")
    )
    return result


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
    if plan.run_mode == "headless":
        summary["run_mode"] = "headless"
    if plan.workspace_scope is not None:
        summary["workspace"] = {
            "scope": plan.workspace_scope,
            "mode": plan.workspace_mode,
            "mount_path": WORKSPACE_MOUNT_PATH,
        }
    if plan.data_handles:
        summary["data_handles"] = list(plan.data_handles)
    if plan.data_mounts:
        summary["data_mounts"] = [
            dict(_jsonable(item)) for item in plan.data_mounts
        ]
    if plan.data_audience:
        summary["data_audience"] = list(plan.data_audience)
    if plan.data_plan_digest is not None:
        summary["data_plan_digest"] = plan.data_plan_digest
    if plan.queue_limits is not None:
        summary["queue_limits"] = dict(_jsonable(plan.queue_limits))
    if plan.placement_overrides:
        summary["placement_overrides"] = dict(plan.placement_overrides)
    if plan.preset_alias is not None:
        summary.update(
            {
                "selector": plan.selector,
                "physical_target": plan.target,
                "preset": plan.preset_alias,
                "preset_locks": dict(_jsonable(plan.preset_locks)),
                "preset_binding_digest": plan.preset_binding_digest,
                "preset_lock_digest": plan.preset_lock_digest,
            }
        )
    if plan.environment is not None or plan.deployment_id is not None:
        summary.update(
            {
                "environment": plan.environment,
                "deployment_id": plan.deployment_id,
                "deployment_digest": plan.deployment_digest,
                "recipe_build_revision": plan.recipe_build_revision,
                "container_user": plan.container_user,
                "root_mode": plan.root_mode,
                "available_root_modes": dict(plan.available_root_modes),
                "image_digest": plan.image_digest,
                "defaults_origin": dict(plan.defaults_origin),
                "requested_selectors": _jsonable(
                    plan.requested_selectors
                ),
            }
        )
        if plan.clean_source is not None:
            summary["clean_source"] = plan.clean_source
        if plan.derived_source_revision is not None:
            summary["derived_source_revision"] = plan.derived_source_revision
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
                    values[field_name] = min(values[field_name], value)
    client_limits = client_policy.resource_limits.get(pool.name, {})
    for key, value in client_limits.items():
        mapped = key_map.get(key)
        if mapped is not None and isinstance(value, int) and not isinstance(value, bool):
            values[mapped] = min(values[mapped], value)
    return PoolLimits(
        max_active_jobs=values["max_active_jobs"],
        max_total_nodes=values["max_total_nodes"],
        max_total_gpus=values["max_total_gpus"],
        max_total_cpus=values["max_total_cpus"],
        max_total_memory_mib=values["max_total_memory_mib"],
    )
