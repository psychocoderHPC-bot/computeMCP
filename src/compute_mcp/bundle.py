# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Deploy versioned helper bundles to a login node over the route connection.

The gateway ships the Slurm provisioning bundle as package data.  On connect it
uploads the exact revision it was built from into a configurable remote
directory when the remote content marker differs, then runs the helper from
there.  Nothing is uploaded when the marker already matches, and
``bundle.auto-deploy = false`` pins whatever copy is already deployed.

All transfer happens over the already-open authenticated route connection: the
SFTP subsystem when available, otherwise a base64 stream over ``conn.run``.
"""

from __future__ import annotations

from . import placement as placement_module

import asyncio
import base64
import binascii
import contextlib
import hashlib
import importlib.resources
import inspect as inspectlib
import json
import logging
import math
import os
import posixpath
import re
import secrets
import shlex
import stat as stat_module
import subprocess
import types
import unicodedata
import weakref
from dataclasses import dataclass, field
from typing import Any, Mapping, Sequence, cast

import asyncssh

from .config import TargetConfig, strict_int
from .ssh_backend import (
    HELPER_DEFAULT_MAX_OUTPUT,
    HelperTimeout,
    HelperTruncated,
    HelperUnavailable,
    helper_environment,
    run_helper,
    with_channel_open_retry,
)

log = logging.getLogger(__name__)


@contextlib.asynccontextmanager
async def _sftp_client(conn):
    """Open and close the route connection's SFTP subsystem.

    Bundle deployment runs once per connect on the route connection, so it
    does not share the gateway's per-container channel budget machinery.
    """
    client = None
    try:
        client = await conn.start_sftp_client()
        yield client
    finally:
        if client is not None:
            with contextlib.suppress(Exception):
                client.exit()
            # Wait for the server to drop the channel.  A login node may allow
            # only one session channel per connection (OpenSSH MaxSessions), so
            # the next command must not race a still-open SFTP channel.
            with contextlib.suppress(Exception):
                await client.wait_closed()


MARKER_PREFIX = ".computemcp-bundle-"
PROVISION_SCRIPT = "computemcp-provision.sh"
MANIFEST_NAME = "bundle-manifest.json"
SLURM_OPS_HELPER = "computemcp-slurm-ops.py"
REQUIRED_BUNDLE_FILES = (
    "computemcp-provision.sh",
    "computemcp-container.sh",
    "computemcp-job.sh",
    "computemcp-relay.py",
    "computemcp-mux.py",
    "computemcp-sudo.sh",
)
TYPED_HELPER_OPERATIONS = (
    "INSPECT",
    "TEST_ONLY",
    "SUBMIT",
    "OBSERVE",
    "CANCEL",
    "ATTACH",
    "DETACH",
    "DATA_PROBE",
    "DATA_ACTIVATE",
    "DATA_CREATE_SOURCE",
)
#: Additive manifest/helper capability flag for structured data-directory mounts.
DATA_MOUNTS_CAPABILITY = "data_mounts_v1"
#: Additive manifest/helper capability flag for read-only headless job
#: artifact retrieval and log paging over OBSERVE.
JOB_ARTIFACTS_CAPABILITY = "job_artifacts_v1"
#: Additive manifest/helper capability flag for single-level source directory
#: creation on an approved pending data request.
DATA_SOURCE_CREATE_CAPABILITY = "data_source_create_v1"
#: Additive manifest/helper capability flag for queue-gated placement filters.
PLACEMENT_OVERRIDES_CAPABILITY = "placement_overrides_v1"
#: Additive manifest/helper capability flag for TEST_ONLY placement and srun
#: verification parity with submit.
TEST_ONLY_PLACEMENT_VERIFY_CAPABILITY = "test_only_placement_verify_v1"
#: Additive manifest/helper capability flag for read-only reuse of the
#: prepared Apptainer fakeroot writable sandbox with a per-job tmpfs overlay.
PREPARED_SANDBOX_CAPABILITY = "prepared_sandbox_v1"
#: Additive manifest/helper capability flag for derived clean images.
DERIVED_CLEAN_CAPABILITY = "derived_clean_v1"
#: Per-job settings key selecting the read-only prepared-sandbox reader path.
PREPARED_SANDBOX_SETTINGS_KEY = "COMPUTEMCP_PREPARED_SANDBOX"
ARTIFACT_MOUNT_RE = re.compile(r"^(workspace|data_[A-Za-z0-9_-]{16,64})$")
_ARTIFACT_PATH_MAX_BYTES = 1024
_ARTIFACT_PATH_COMPONENT_MAX_BYTES = 255
_ARTIFACT_CURSOR_MAX_CHARS = 4096
_ARTIFACT_ENTRY_LIMIT_MIN = 1
_ARTIFACT_ENTRY_LIMIT_MAX = 100
_ARTIFACT_BYTE_LIMIT_MIN = 1
_ARTIFACT_BYTE_LIMIT_MAX = 65536
_LOG_PAGING_MIN_LIMIT = 4
_LOG_PAGING_MAX_LIMIT = 32768
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_BASE64URL_RE = re.compile(r"^[A-Za-z0-9_-]+$")
HELPER_PROTOCOL_VERSION = 1
#: Hard bounds applied before buffering/sending one helper JSON frame.
MAX_HELPER_REQUEST_BYTES = 65536
MAX_HELPER_RESPONSE_BYTES = 256 * 1024
#: Read one byte past the manifest bound so an oversized file is detectable
#: without transferring the whole remote file.
_DEPLOYED_MANIFEST_READ_BYTES = MAX_HELPER_RESPONSE_BYTES + 1
MAX_SCRIPT_BYTES = 65536
DEFAULT_INSPECT_TIMEOUT_S = 10
DEFAULT_MAX_OUTPUT_BYTES = 262144
# The shipped bundle is the generic container provisioner: it builds and starts
# the container on the login node and, when the target has a scheduler, also
# submits the Slurm allocation.  Only the canonical name is accepted; the
# historical ``computemcp-slurm`` alias is rejected.
CANONICAL_BUNDLE = "computemcp-container"
# The package directory keeps its historical layout name.
_BUNDLE_DIR = "computemcp-slurm"
_EXECUTABLE = {
    "computemcp-container.sh",
    "computemcp-job.sh",
    "computemcp-provision.sh",
    "computemcp-slurm-ops.py",
    "computemcp-sudo.sh",
}


class BundleError(Exception):
    """A bundle could not be loaded or deployed."""


class DeploymentLayoutError(BundleError, ValueError):
    """A queue-local environment deployment layout or setting is invalid."""


# ---------------------------------------------------------------------------
# Queue-local environment deployment layout (config v2)
# ---------------------------------------------------------------------------

#: Additive manifest flag advertising queue-local environment support.
ENVIRONMENT_SUPPORT_KEY = "environment_support"
#: Additive helper/settings keys carrying the frozen deployment identity.
ENVIRONMENT_SETTINGS_KEYS = frozenset(
    {
        "COMPUTEMCP_QUEUE",
        "COMPUTEMCP_ENVIRONMENT",
        "COMPUTEMCP_DEPLOYMENT_ID",
        "COMPUTEMCP_RECIPE_BUILD_REVISION",
        "COMPUTEMCP_ENVIRONMENT_DIR",
        "COMPUTEMCP_IMAGE_DIR",
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR",
        "COMPUTEMCP_IMAGE_DIGEST",
        "COMPUTEMCP_CLEAN_SOURCE",
        "COMPUTEMCP_DERIVED_SOURCE_REVISION",
        "COMPUTEMCP_ARCHITECTURE",
        "COMPUTEMCP_COMPUTE_PROVISION_ENV",
        "COMPUTEMCP_BUILD_REVISION",
        "COMPUTEMCP_BUILD_SETUP_DIGEST",
        "COMPUTEMCP_BUILD_HELPER_REVISION",
    }
)
#: Base helper settings allowlist, kept byte-compatible with the helper.
BASE_SETTINGS_KEYS = frozenset(
    {
        "COMPUTEMCP_SYSTEM",
        "COMPUTEMCP_STORAGE_ROOT",
        "COMPUTEMCP_STATE_DIR",
        "COMPUTEMCP_JOB_ID",
        "COMPUTEMCP_CONTAINER_NAME",
        "COMPUTEMCP_BUNDLE_DIR",
        "COMPUTEMCP_SANDBOX_DIR",
        "COMPUTEMCP_HOST_HOME",
        "COMPUTEMCP_CONTAINER_RUNTIME",
        "COMPUTEMCP_ROOT_MODE",
        "COMPUTEMCP_CLEAN_IMAGE",
        "COMPUTEMCP_JOB_KIND",
        "COMPUTEMCP_CLIENT_ID",
        "COMPUTEMCP_CLEAN_HOME",
        "COMPUTEMCP_IMAGE",
        "COMPUTEMCP_GPU_VENDORS",
        "COMPUTEMCP_BUILD_LOCATION",
        "COMPUTEMCP_CPUS_PER_NODE",
        "COMPUTEMCP_GPUS_PER_NODE",
        "COMPUTEMCP_MEMORY_PER_NODE_MIB",
        "COMPUTEMCP_CONTAINER_PORT",
        "COMPUTEMCP_SSH_WAIT_SECONDS",
        "COMPUTEMCP_SSH_USER",
        "COMPUTEMCP_SSH_PUBLIC_KEY",
        "COMPUTEMCP_CPU_BIND",
        "COMPUTEMCP_SRUN_ARGS",
        "COMPUTEMCP_PROVISION_ENV",
        "COMPUTEMCP_HOME_BASE",
        "COMPUTEMCP_SBATCH_ARGS",
        "COMPUTEMCP_NODES",
        "COMPUTEMCP_MAX_NODES",
        "COMPUTEMCP_EXCLUSIVE",
        "COMPUTEMCP_MODE",
        "COMPUTEMCP_CONTAINER_CPUS",
        "COMPUTEMCP_CONTAINER_MEMORY_MIB",
        "COMPUTEMCP_SANDBOX",
        "COMPUTEMCP_WAIT_SECONDS",
    }
)
FEATURE_SETTINGS_KEYS = frozenset(
    {
        "COMPUTEMCP_WORKSPACE_DIR",
        "COMPUTEMCP_WORKSPACE_MODE",
        "COMPUTEMCP_WORKSPACE_SCOPE",
        "COMPUTEMCP_RUN_MODE",
        "COMPUTEMCP_RUN_PAYLOAD",
        "COMPUTEMCP_DEPLOYMENT_GENERATION",
        "COMPUTEMCP_DATA_ACTIVATION_TIMEOUT",
        "COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS",
        "COMPUTEMCP_PREPARED_SANDBOX",
    }
)
MANAGED_SETTINGS_ALLOWED_KEYS = (
    BASE_SETTINGS_KEYS | ENVIRONMENT_SETTINGS_KEYS | FEATURE_SETTINGS_KEYS
)
_V2_IDENTITY_KEYS = (
    "COMPUTEMCP_QUEUE",
    "COMPUTEMCP_ENVIRONMENT",
    "COMPUTEMCP_DEPLOYMENT_ID",
    "COMPUTEMCP_RECIPE_BUILD_REVISION",
    "COMPUTEMCP_ENVIRONMENT_DIR",
    "COMPUTEMCP_IMAGE_DIR",
)
_V2_OPTIONAL_KEYS = (
    "COMPUTEMCP_WRITABLE_SANDBOX_DIR",
    "COMPUTEMCP_IMAGE_DIGEST",
    "COMPUTEMCP_CLEAN_SOURCE",
    "COMPUTEMCP_DERIVED_SOURCE_REVISION",
    "COMPUTEMCP_ARCHITECTURE",
    "COMPUTEMCP_COMPUTE_PROVISION_ENV",
    "COMPUTEMCP_BUILD_REVISION",
    "COMPUTEMCP_BUILD_SETUP_DIGEST",
    "COMPUTEMCP_BUILD_HELPER_REVISION",
)
_COMPONENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_CONTAINER_USER_RE = re.compile(r"^[a-z_][a-z0-9_-]*$")
_ARCHITECTURE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,31}$")
_RECIPE_REVISION_RE = re.compile(r"^sha256:[0-9a-f]{8,128}$")
_IMAGE_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_BUILD_REVISION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_ROOT_MODES = ("fakeroot", "clean")


@dataclass(frozen=True)
class DeploymentLayout:
    """Validated cluster-side paths for one queue-local environment deployment."""

    target: str
    queue: str
    environment: str
    storage_root: str
    environment_dir: str
    generation: str
    image_dir: str
    sandbox_template: str
    clean_image_target: str
    manifest_path: str
    writable_root: str
    private_sandbox: str | None
    shared_sandbox: str
    home_base: str
    private_home: str | None
    shared_home: str
    source_image_dir: str | None = None
    source_shared_sandbox: str | None = None
    source_stamp: str | None = None


def validate_path_component(value: str, what: str) -> str:
    """Validate one literal path component (target/queue/environment/client/gen)."""
    if (
        not isinstance(value, str)
        or not value
        or value in (".", "..")
        or not _COMPONENT_RE.match(value)
    ):
        raise DeploymentLayoutError(f"invalid {what} path component {value!r}")
    return value


def _validate_safe_absolute_path(value: object, what: str) -> str:
    if (
        not isinstance(value, str)
        or not value
        or len(value) > 1024
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value)
        or not value.startswith("/")
        or not _MANAGED_PATH_RE.match(value)
    ):
        raise DeploymentLayoutError(f"{what} must be an absolute safe path")
    if value == "/":
        return value
    if value.endswith("/") or "//" in value:
        raise DeploymentLayoutError(f"{what} must be an absolute safe path")
    if any(part in ("", ".", "..") for part in value.split("/")[1:]):
        raise DeploymentLayoutError(f"{what} must not contain traversal components")
    return value


def _join_safe(base: str, *parts: str) -> str:
    base = _validate_safe_absolute_path(base, "base path")
    return "/".join([base.rstrip("/")] + list(parts))


def _recipe_field(recipe: object, name: str, fallback: object) -> object:
    """Read a recipe field from a QueueEnvironment, Mapping or None."""
    aliases = {
        "build_location": ("build_location", "build-location"),
        "clean_image": ("clean_image", "clean-image"),
        "image_digest": ("image_digest", "image-digest"),
        "container_user": ("container_user", "container-user"),
        "root_mode": ("root_mode", "root-mode"),
        "build_revision": ("build_revision", "build-revision"),
    }.get(name, (name,))
    if recipe is None:
        return fallback
    if isinstance(recipe, Mapping):
        for key in aliases:
            if key in recipe:
                value = recipe[key]
                return fallback if value is None and name not in (
                    "image", "clean_image", "image_digest", "architecture"
                ) else value
        return fallback
    if any(hasattr(recipe, key) for key in aliases):
        for key in aliases:
            if hasattr(recipe, key):
                value = getattr(recipe, key)
                return value
    return fallback


def _profile_for(target: TargetConfig, queue: str):
    policy = getattr(target, "slurm_policy", None)
    queues = getattr(policy, "queues", None) if policy is not None else None
    if not isinstance(queues, Mapping):
        return None, None
    profile = queues.get(queue)
    if profile is None or not hasattr(profile, "environments"):
        return None, profile
    return profile, profile


def _effective_recipe_values(
    target: TargetConfig,
    queue: str,
    environment: str,
    recipe: object | None,
    *,
    requested_root_mode: str | None = None,
) -> dict[str, object]:
    container = target.container
    profile, _ = _profile_for(target, queue)
    profile_env = None
    if recipe is None and profile is not None:
        profile_env = getattr(profile, "environments", {}).get(environment)
    source = recipe if recipe is not None else profile_env
    defaults: dict[str, object] = {
        "image": container.image if container is not None else None,
        "gpus": tuple(container.gpus) if container is not None else (),
        "sandbox": bool(container.sandbox) if container is not None else False,
        "build_location": (
            container.build_location if container is not None else "login"
        ),
        "architecture": None,
        "clean_image": None,
        "image_digest": None,
        "container_user": None,
        "root_mode": None,
        "build_revision": "0",
        "host_key_sha256": None,
    }
    values: dict[str, object] = {}
    for key, default in defaults.items():
        value = _recipe_field(source, key, default)
        values[key] = value
    gpus = values["gpus"]
    if gpus is None:
        gpus = ()
    if isinstance(gpus, str):
        gpus = tuple(g for g in gpus.split(",") if g)
    else:
        gpus = tuple(gpus)
    values["gpus"] = gpus
    values["sandbox"] = bool(values["sandbox"])
    build_location = values["build_location"]
    if not isinstance(build_location, str):
        raise DeploymentLayoutError("environment build_location must be a string")
    build_location = build_location.strip().lower()
    if build_location not in ("login", "compute"):
        raise DeploymentLayoutError(
            f"invalid environment build_location {build_location!r}"
        )
    values["build_location"] = build_location
    configured_root_mode = values["root_mode"]
    root_mode = configured_root_mode
    if root_mode is None:
        root_mode = target.root_mode
    if requested_root_mode is not None:
        if requested_root_mode not in _ROOT_MODES:
            raise DeploymentLayoutError(
                f"invalid root_mode {requested_root_mode!r}"
            )
        if (
            configured_root_mode is not None
            and requested_root_mode != configured_root_mode
            and not (
                requested_root_mode == "clean"
                and configured_root_mode == "fakeroot"
            )
        ):
            raise DeploymentLayoutError(
                "root_mode override conflicts with the configured environment"
            )
        if (
            configured_root_mode is None
            and target.root_mode == "clean"
            and requested_root_mode == "fakeroot"
        ):
            raise DeploymentLayoutError(
                "root_mode override may not relax the target policy"
            )
        root_mode = requested_root_mode
    if root_mode not in _ROOT_MODES:
        raise DeploymentLayoutError(f"invalid root_mode {root_mode!r}")
    values["root_mode"] = root_mode
    user_candidate = values["container_user"]
    if user_candidate is None:
        user_candidate = target.container_user
    if user_candidate is None:
        user_candidate = os.environ.get("COMPUTEMCP_SSH_USER") or "ubuntu"
    if (
        not isinstance(user_candidate, str)
        or not _CONTAINER_USER_RE.match(user_candidate)
        or user_candidate == "root"
    ):
        raise DeploymentLayoutError(
            "effective container_user must match '^[a-z_][a-z0-9_-]*$' "
            "and must not be 'root'"
        )
    values["container_user"] = user_candidate
    if values["clean_image"] is not None:
        values["clean_image"] = _validate_safe_absolute_path(
            values["clean_image"], "clean-image"
        )
    if values["image_digest"] is not None:
        if not isinstance(values["image_digest"], str) or not _IMAGE_DIGEST_RE.match(
            values["image_digest"]
        ):
            raise DeploymentLayoutError("image-digest is not a valid sha256 digest")
    if values["architecture"] is not None:
        if not isinstance(values["architecture"], str) or not _ARCHITECTURE_RE.match(
            values["architecture"]
        ):
            raise DeploymentLayoutError("invalid environment architecture")
    build_revision = values["build_revision"]
    if (
        not isinstance(build_revision, str)
        or not _BUILD_REVISION_RE.match(build_revision)
    ):
        raise DeploymentLayoutError(
            "build-revision must be a safe non-empty token matching "
            "[A-Za-z0-9][A-Za-z0-9._:-]{0,127}"
        )
    from .slurm_policy import clean_source_for

    if root_mode == "clean":
        # An explicit operator clean image (clean-image + image-digest) may
        # name any image, independent of the fakeroot image; derived applies
        # only when both keys are absent.
        try:
            clean_source = clean_source_for(
                root_mode, values["clean_image"], values["image_digest"]
            )
        except ValueError as exc:
            raise DeploymentLayoutError(str(exc)) from exc
    elif values["clean_image"] is not None or values["image_digest"] is not None:
        raise DeploymentLayoutError(
            "clean-image/image-digest require root_mode 'clean'"
        )
    else:
        clean_source = None
    values["clean_source"] = clean_source
    values["derived_source_revision"] = None
    if (
        clean_source == "operator"
        and requested_root_mode == "clean"
        and configured_root_mode == "fakeroot"
    ):
        raise DeploymentLayoutError(
            "root_mode override conflicts with the configured environment"
        )
    if values["host_key_sha256"] is None and profile is not None and profile_env is not None:
        values["host_key_sha256"] = getattr(profile_env, "host_key_sha256", None)
    host_pin = values["host_key_sha256"]
    if host_pin is not None and (
        not isinstance(host_pin, str)
        or not host_pin.startswith("SHA256:")
        or len(host_pin) < 12
    ):
        raise DeploymentLayoutError("host_key_sha256 is not a valid fingerprint")
    if clean_source is not None:
        values["derived_source_revision"] = _validate_clean_source_values(
            target, queue, environment, recipe, source, values, clean_source
        )
    return values


def _validate_clean_source_values(
    target: TargetConfig,
    queue: str,
    environment: str,
    recipe: object | None,
    source: object | None,
    values: dict[str, object],
    clean_source: str,
) -> str | None:
    """Validate clean provenance and return the derived source revision (if any)."""
    container = target.container
    runtime = container.runtime if container is not None else None
    origins = getattr(source, "defaults_origin", None)
    origins = origins if isinstance(origins, Mapping) else None
    image_origin: str | None
    build_origin: str | None
    if origins is not None:
        image_origin = origins.get("image")
        build_origin = origins.get("build_location")
    else:
        image_origin = None
        build_origin = None
        if isinstance(source, Mapping):
            if "image" in source:
                image_origin = "recipe"
            if "build_location" in source or "build-location" in source:
                build_origin = "recipe"
        elif source is not None:
            if getattr(source, "image", None) is not None:
                image_origin = "recipe"
            if getattr(source, "build_location", None) is not None:
                build_origin = "recipe"
    if image_origin is None:
        image_origin = (
            "container"
            if container is not None and container.image is not None
            else "target"
        )
    if build_origin is None:
        build_origin = "container" if container is not None else "target"
    if image_origin in ("local", "recipe"):
        raise DeploymentLayoutError(
            "clean root_mode conflicts with an explicit image setting"
        )
    if build_origin in ("local", "recipe"):
        raise DeploymentLayoutError(
            "clean root_mode conflicts with an explicit build-location setting"
        )
    if clean_source == "operator":
        return None
    if runtime != "apptainer":
        raise DeploymentLayoutError(
            "derived clean root_mode requires container runtime 'apptainer'"
        )
    if not values["image"] or image_origin not in ("container", "target"):
        raise DeploymentLayoutError(
            "derived clean root_mode requires an inherited image"
        )
    if build_origin not in ("container", "target"):
        raise DeploymentLayoutError(
            "derived clean root_mode requires inherited build-location provenance"
        )
    if values["host_key_sha256"] is not None:
        raise DeploymentLayoutError(
            "derived clean root_mode conflicts with an explicit host_key_sha256 pin"
        )
    return _derived_source_revision_for(
        target, queue, environment, recipe, values
    )


def _derived_source_revision_for(
    target: TargetConfig,
    queue: str,
    environment: str,
    recipe: object | None,
    values: Mapping[str, object],
) -> str:
    """Fakeroot recipe revision that owns the derived clean source sandbox."""
    profile, _ = _profile_for(target, queue)
    profile_env = None
    if profile is not None:
        profile_env = getattr(profile, "environments", {}).get(environment)
    if (
        profile is not None
        and profile_env is not None
        and (recipe is None or recipe is profile_env)
    ):
        try:
            from .slurm_policy import QueueProfile, derived_source_revision_for

            if isinstance(profile, QueueProfile):
                return derived_source_revision_for(
                    target,
                    profile,
                    environment,
                    container_user=str(values["container_user"]),
                )
        except Exception:  # noqa: BLE001 - fall back to local digest
            pass
    runtime = target.container.runtime if target.container is not None else None
    try:
        from .slurm_policy import (
            BUILD_MANIFEST_VERSION,
            build_helper_revision,
            build_setup_digest_for,
            source_identity_for,
        )

        source_identity = source_identity_for(
            "fakeroot",
            image=values["image"],
            clean_image=None,
            image_digest=None,
        )
        bundle_cfg = getattr(target, "bundle", None)
        bundle_hooks = (
            tuple(getattr(bundle_cfg, "provision_env", ()) or ())
            if bundle_cfg is not None
            else ()
        )
        setup_digest = build_setup_digest_for(
            profile,
            build_location=str(values["build_location"]),
            bundle_provision_env=bundle_hooks,
        )
        helper_revision = build_helper_revision()
        manifest_version = BUILD_MANIFEST_VERSION
    except Exception:  # noqa: BLE001 - deterministic fallback
        source_identity = {
            "kind": "mutable-tag",
            "ref": str(values["image"] or ""),
            "digest": None,
            "verified": False,
        }
        setup_digest = "sha256:" + ("0" * 64)
        helper_revision = "sha256:" + ("0" * 64)
        manifest_version = 2
    payload = {
        "build_manifest_version": manifest_version,
        "target": target.name,
        "queue": queue,
        "environment": environment,
        "image": values["image"],
        "gpus": list(values["gpus"]),
        "sandbox": values["sandbox"],
        "build_location": values["build_location"],
        "architecture": values["architecture"],
        "clean_image": None,
        "image_digest": None,
        "root_mode": "fakeroot",
        "container_user": values["container_user"],
        "runtime": runtime,
        "source_identity": dict(source_identity),
        "source_identity_verified": bool(source_identity.get("verified")),
        "build_setup_digest": setup_digest,
        "build_helper_revision": helper_revision,
        "build_revision": values["build_revision"],
    }
    canonical = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")
    return "sha256:" + hashlib.sha256(canonical).hexdigest()


def _recipe_revision(
    target: TargetConfig,
    queue: str,
    environment: str,
    recipe: object | None,
    values: Mapping[str, object],
) -> str:
    profile, _ = _profile_for(target, queue)
    profile_env = None
    if profile is not None:
        profile_env = getattr(profile, "environments", {}).get(environment)
    if (
        profile is not None
        and profile_env is not None
        and (recipe is None or recipe is profile_env)
    ):
        try:
            from .slurm_policy import recipe_build_revision_for

            return recipe_build_revision_for(
                target,
                profile,
                environment,
                root_mode=str(values["root_mode"]),
                container_user=str(values["container_user"]),
            )
        except Exception:  # noqa: BLE001 - fall back to local digest
            pass
    runtime = target.container.runtime if target.container is not None else None
    try:
        from .slurm_policy import (
            BUILD_MANIFEST_VERSION,
            build_helper_revision,
            build_setup_digest_for,
            source_identity_for,
        )

        clean_source_value = values.get("clean_source")
        derived_revision_value = values.get("derived_source_revision")
        source_identity = source_identity_for(
            str(values["root_mode"]),
            image=values["image"],
            clean_image=values["clean_image"],
            image_digest=values["image_digest"],
            clean_source=(
                clean_source_value
                if isinstance(clean_source_value, str)
                else None
            ),
            derived_source_revision=(
                derived_revision_value
                if isinstance(derived_revision_value, str)
                else None
            ),
        )
        bundle_cfg = getattr(target, "bundle", None)
        bundle_hooks = (
            tuple(getattr(bundle_cfg, "provision_env", ()) or ())
            if bundle_cfg is not None
            else ()
        )
        setup_digest = build_setup_digest_for(
            profile,
            build_location=str(values["build_location"]),
            bundle_provision_env=bundle_hooks,
        )
        helper_revision = build_helper_revision()
        manifest_version = BUILD_MANIFEST_VERSION
    except Exception:  # noqa: BLE001 - deterministic fallback
        source_identity = {
            "kind": "mutable-tag",
            "ref": str(values["image"] or ""),
            "digest": None,
            "verified": False,
        }
        setup_digest = "sha256:" + ("0" * 64)
        helper_revision = "sha256:" + ("0" * 64)
        manifest_version = 2
    payload = {
        "build_manifest_version": manifest_version,
        "target": target.name,
        "queue": queue,
        "environment": environment,
        "image": values["image"],
        "gpus": list(values["gpus"]),
        "sandbox": values["sandbox"],
        "build_location": values["build_location"],
        "architecture": values["architecture"],
        "clean_image": values["clean_image"],
        "image_digest": values["image_digest"],
        "root_mode": values["root_mode"],
        "container_user": values["container_user"],
        "runtime": runtime,
        "source_identity": dict(source_identity),
        "source_identity_verified": bool(source_identity.get("verified")),
        "build_setup_digest": setup_digest,
        "build_helper_revision": helper_revision,
        "build_revision": values["build_revision"],
    }
    if values.get("clean_source") == "derived":
        payload["clean_source"] = "derived"
        payload["derived_source_revision"] = values.get(
            "derived_source_revision"
        )
    canonical = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")
    return "sha256:" + hashlib.sha256(canonical).hexdigest()


def _generation_from_revision(recipe_build_revision: str) -> str:
    if not isinstance(recipe_build_revision, str) or not _RECIPE_REVISION_RE.match(
        recipe_build_revision
    ):
        raise DeploymentLayoutError(
            "recipe_build_revision must look like 'sha256:<hex>'"
        )
    return recipe_build_revision.split(":", 1)[1]


def generation_from_recipe_revision(recipe_build_revision: str | None) -> str:
    """Return the safe image/writable generation component for a build revision."""
    if recipe_build_revision is None:
        raise DeploymentLayoutError("recipe build revision is required")
    return _generation_from_revision(recipe_build_revision)


def resolved_home_base(
    target: TargetConfig,
    queue: str,
    environment: str,
    layout: DeploymentLayout | None = None,
) -> str:
    """Resolve the environment home base once (no legacy dotted suffix)."""
    if layout is not None:
        return _validate_safe_absolute_path(layout.home_base, "home base")
    validate_path_component(target.name, "target")
    validate_path_component(queue, "queue")
    validate_path_component(environment, "environment")
    if target.home_base is not None:
        base = _validate_safe_absolute_path(target.home_base, "home_base")
        return _join_safe(
            base, target.name, "queues", queue, "environments", environment
        )
    storage_root = (
        target.container.storage_root if target.container is not None else None
    )
    if storage_root is None:
        raise DeploymentLayoutError(
            "environment home_base requires a container storage-root or "
            "target home_base"
        )
    root = _validate_safe_absolute_path(storage_root, "container storage-root")
    if root == "/":
        raise DeploymentLayoutError(
            "environment home_base requires an explicit home_base when "
            "container storage-root is /"
        )
    # The historical fallback nested homes under <environment-dir>/home,
    # which overlaps the environment tree the container mounts read-write and
    # is rejected by the runtime layout check.  Use a sibling root that the
    # overlap validation below proves disjoint from storage and deploy paths.
    try:
        fallback_base = _validate_safe_absolute_path(
            root + "-homes", "derived home_base"
        )
    except DeploymentLayoutError as exc:
        raise DeploymentLayoutError(
            "environment home_base cannot be derived from container "
            f"storage-root {root!r}: {exc}"
        ) from exc
    return _join_safe(
        fallback_base,
        target.name,
        "queues",
        queue,
        "environments",
        environment,
    )


def environment_deployment_layout(
    target: TargetConfig,
    queue: str,
    environment: str,
    *,
    recipe: Mapping[str, object] | object | None = None,
    principal: str | None = None,
    kind: str = "private",
    generation: str | None = None,
    requested_root_mode: str | None = None,
) -> DeploymentLayout:
    """Compute the validated deployment layout for one queue environment."""
    validate_path_component(target.name, "target")
    validate_path_component(queue, "queue")
    validate_path_component(environment, "environment")
    if kind not in ("private", "shared"):
        raise DeploymentLayoutError(f"invalid job kind {kind!r}")
    if principal is not None:
        validate_path_component(principal, "client")
    if kind == "shared" and principal is not None:
        # A shared job ignores a client identity, but it is still validated.
        principal = principal
    storage_root = (
        target.container.storage_root if target.container is not None else None
    )
    if storage_root is None:
        raise DeploymentLayoutError(
            "queue-local environment deployment requires container.storage-root"
        )
    storage_root = _validate_safe_absolute_path(
        storage_root, "container storage-root"
    )
    values = _effective_recipe_values(
        target,
        queue,
        environment,
        recipe,
        requested_root_mode=requested_root_mode,
    )
    revision = _recipe_revision(target, queue, environment, recipe, values)
    if generation is None:
        generation = _generation_from_revision(revision)
    else:
        if isinstance(generation, str) and generation.startswith("sha256:"):
            generation = _generation_from_revision(generation)
        generation = validate_path_component(generation, "generation")
    environment_dir = _join_safe(
        storage_root,
        target.name,
        "queues",
        queue,
        "environments",
        environment,
    )
    image_dir = _join_safe(environment_dir, "images", generation)
    sandbox_template = _join_safe(image_dir, "sandbox")
    clean_image_target = _join_safe(image_dir, "base.sif")
    manifest_path = _join_safe(image_dir, "manifest.json")
    writable_root = _join_safe(environment_dir, "writable", generation)
    shared_sandbox = _join_safe(writable_root, "shared", "sandbox")
    private_sandbox = (
        _join_safe(writable_root, "agents", principal, "sandbox")
        if kind == "private" and principal is not None
        else None
    )
    source_image_dir: str | None = None
    source_shared_sandbox: str | None = None
    source_stamp: str | None = None
    if values.get("clean_source") == "derived":
        source_revision = values.get("derived_source_revision")
        if not isinstance(source_revision, str):
            source_revision = _derived_source_revision_for(
                target, queue, environment, recipe, values
            )
        source_generation = _generation_from_revision(source_revision)
        # Derived source paths are layout-derived from the fakeroot generation
        # only; never scan the filesystem for an available source sandbox.
        source_image_dir = _join_safe(
            environment_dir, "images", source_generation
        )
        source_shared_sandbox = _join_safe(
            environment_dir,
            "writable",
            source_generation,
            "shared",
            "sandbox",
        )
        source_stamp = source_shared_sandbox + ".stamp"
    home_base = resolved_home_base(target, queue, environment)
    configured_home_base = target.home_base
    from .config import (
        ConfigError,
        _layout_paths_overlap,
        _layout_paths_overlap_fail_closed,
        _validate_canonical_deployment_path,
        _validate_canonical_host_home,
    )

    state_path = _join_safe(storage_root, target.name, "state")
    protected_paths: list[tuple[str, str]] = [("state", state_path)]
    bundle_cfg = getattr(target, "bundle", None)
    if bundle_cfg is not None:
        raw_deploy_dir = bundle_cfg.deploy_dir or _join_safe(
            storage_root, "bundle"
        )
        try:
            deploy_dir = _validate_canonical_host_home(
                raw_deploy_dir, "bundle.deploy_dir"
            )
        except ConfigError as exc:
            raise DeploymentLayoutError(str(exc)) from exc
        if deploy_dir == "/":
            raise DeploymentLayoutError(
                "bundle.deploy_dir must not be the filesystem root"
            )
        if _layout_paths_overlap_fail_closed(state_path, deploy_dir):
            raise DeploymentLayoutError(
                f"deploy path {deploy_dir!r} overlaps the state path "
                f"{state_path!r}"
            )
        protected_paths.append(("deploy", deploy_dir))
    protected_paths.extend(
        [
            ("environment", environment_dir),
            ("image", image_dir),
            ("writable", writable_root),
            ("storage-root", storage_root),
        ]
    )
    if bundle_cfg is not None:
        for label, protected_path in (
            ("environment", environment_dir),
            ("image", image_dir),
            ("writable", writable_root),
        ):
            if _layout_paths_overlap_fail_closed(protected_path, deploy_dir):
                raise DeploymentLayoutError(
                    f"deploy path {deploy_dir!r} overlaps the {label} path "
                    f"{protected_path!r}"
                )
    host_home = (
        target.container.host_home
        if target.container is not None
        else None
    )
    if host_home is not None:
        try:
            host_home = _validate_canonical_host_home(
                host_home, "container.host_home"
            )
        except ConfigError as exc:
            raise DeploymentLayoutError(str(exc)) from exc
    if configured_home_base is not None:
        try:
            configured_home_base = _validate_canonical_deployment_path(
                configured_home_base, "target home_base"
            )
        except ConfigError as exc:
            raise DeploymentLayoutError(str(exc)) from exc
    for label, protected_path in protected_paths:
        if _layout_paths_overlap_fail_closed(home_base, protected_path):
            raise DeploymentLayoutError(
                f"resolved home_base {home_base!r} overlaps the {label} "
                f"path {protected_path!r}"
            )
        if host_home is not None and _layout_paths_overlap_fail_closed(
            host_home, protected_path
        ):
            raise DeploymentLayoutError(
                f"container host-home {host_home!r} overlaps the {label} "
                f"path {protected_path!r}"
            )
    if configured_home_base is not None:
        for label, protected_path in protected_paths:
            if _layout_paths_overlap_fail_closed(
                configured_home_base, protected_path
            ):
                raise DeploymentLayoutError(
                    f"configured home_base {configured_home_base!r} overlaps "
                    f"the {label} path {protected_path!r}"
                )
    shared_home = _join_safe(home_base, "shared")
    private_home = (
        _join_safe(home_base, "agents", principal)
        if kind == "private" and principal is not None
        else None
    )
    return DeploymentLayout(
        target=target.name,
        queue=queue,
        environment=environment,
        storage_root=storage_root,
        environment_dir=environment_dir,
        generation=generation,
        image_dir=image_dir,
        sandbox_template=sandbox_template,
        clean_image_target=clean_image_target,
        manifest_path=manifest_path,
        writable_root=writable_root,
        private_sandbox=private_sandbox,
        shared_sandbox=shared_sandbox,
        home_base=home_base,
        private_home=private_home,
        shared_home=shared_home,
        source_image_dir=source_image_dir,
        source_shared_sandbox=source_shared_sandbox,
        source_stamp=source_stamp,
    )


def environment_container_key(deployment_id: str) -> str:
    """Deterministic 12-hex runtime container discriminator for a deployment."""
    if not isinstance(deployment_id, str) or not deployment_id:
        raise DeploymentLayoutError("deployment_id must be a non-empty string")
    return hashlib.sha256(deployment_id.encode("utf-8")).hexdigest()[:12]


def deployment_id_text(target: str, queue: str, environment: str) -> str:
    validate_path_component(target, "target")
    validate_path_component(queue, "queue")
    validate_path_component(environment, "environment")
    return f"{target}/queues/{queue}/environments/{environment}"


def environment_deployment_identity(
    target: TargetConfig,
    queue: str,
    environment: str,
    *,
    recipe: Mapping[str, object] | object | None = None,
    principal: str | None = None,
    kind: str = "private",
    generation: str | None = None,
    requested_root_mode: str | None = None,
) -> Mapping[str, object]:
    """Frozen deployment identity including paths, generation and local pin."""
    layout = environment_deployment_layout(
        target,
        queue,
        environment,
        recipe=recipe,
        principal=principal,
        kind=kind,
        generation=generation,
        requested_root_mode=requested_root_mode,
    )
    values = _effective_recipe_values(
        target,
        queue,
        environment,
        recipe,
        requested_root_mode=requested_root_mode,
    )
    profile, _ = _profile_for(target, queue)
    revision = _recipe_revision(target, queue, environment, recipe, values)
    deployment_id = deployment_id_text(target.name, queue, environment)
    runtime = target.container.runtime if target.container is not None else None
    partition = getattr(profile, "partition", None) if profile is not None else None
    writable_sandbox = (
        layout.private_sandbox
        if kind == "private" and layout.private_sandbox is not None
        else layout.shared_sandbox
    )
    identity = {
        "target": target.name,
        "queue": queue,
        "environment": environment,
        "partition": partition,
        "deployment_id": deployment_id,
        "generation": layout.generation,
        "architecture": values["architecture"],
        "image": values["image"],
        "gpus": list(values["gpus"]),
        "sandbox": values["sandbox"],
        "build_location": (
            str(values["build_location"])
            if values["root_mode"] == "fakeroot"
            else "login"
        ),
        "container_user": values["container_user"],
        "root_mode": values["root_mode"],
        "clean_image": values["clean_image"],
        "image_digest": values["image_digest"],
        "host_key_sha256": values["host_key_sha256"],
        "runtime": runtime,
        "storage_root": layout.storage_root,
        "recipe_build_revision": revision,
        "environment_dir": layout.environment_dir,
        "image_dir": layout.image_dir,
        "sandbox_template": layout.sandbox_template,
        "clean_image_target": layout.clean_image_target,
        "manifest_path": layout.manifest_path,
        "writable_root": layout.writable_root,
        "writable_sandbox": writable_sandbox,
        "home_base": layout.home_base,
        "private_home": layout.private_home,
        "shared_home": layout.shared_home,
        "container_key": environment_container_key(deployment_id),
    }
    # Clean modes normalize build_location to login in settings, deployment
    # identity and manifests (slurm_policy._effective_build_location); bundle
    # and policy identities therefore agree for operator and derived clean even
    # when container.build_location is compute.  Derived clean additionally
    # adds the source identity fields below.
    if values.get("clean_source") == "derived":
        identity["clean_source"] = "derived"
        identity["derived_source_revision"] = values.get(
            "derived_source_revision"
        )
        identity["source_image_dir"] = layout.source_image_dir
        identity["source_shared_sandbox"] = layout.source_shared_sandbox
        identity["source_stamp"] = layout.source_stamp
    if target.host_key_check == "off":
        identity["host_key_check"] = "off"
    return types.MappingProxyType(identity)


def environment_deployment_digest(
    target: TargetConfig,
    queue: str,
    environment: str,
    **kwargs: Any,
) -> str:
    identity = environment_deployment_identity(
        target, queue, environment, **kwargs
    )
    canonical = json.dumps(
        dict(identity),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")
    return "sha256:" + hashlib.sha256(canonical).hexdigest()


def deployment_manifest_payload(
    layout: DeploymentLayout,
    *,
    recipe_build_revision: str,
    root_mode: str,
    container_user: str,
    runtime: str | None = None,
    image: str | None = None,
    gpus: Any = (),
    build_location: str | None = None,
    architecture: str | None = None,
    clean_image: str | None = None,
    image_digest: str | None = None,
    build_manifest_version: int = 2,
    build_setup_digest: str | None = None,
    build_helper_revision: str | None = None,
    build_revision: str = "0",
    source_identity: Mapping[str, object] | None = None,
    clean_source: str | None = None,
    derived_source_revision: str | None = None,
    derived_source: Mapping[str, object] | None = None,
    sif_digest: str | None = None,
) -> dict[str, object]:
    """Deterministic provenance payload written to ``<image-dir>/manifest.json``."""
    validate_path_component(layout.target, "target")
    if not _RECIPE_REVISION_RE.match(recipe_build_revision):
        raise DeploymentLayoutError("invalid recipe_build_revision")
    if root_mode not in _ROOT_MODES:
        raise DeploymentLayoutError("invalid root_mode")
    if (
        not isinstance(container_user, str)
        or not _CONTAINER_USER_RE.match(container_user)
        or container_user == "root"
    ):
        raise DeploymentLayoutError("invalid container_user")
    if build_manifest_version != 2:
        raise DeploymentLayoutError("invalid build_manifest_version")
    if (
        not isinstance(build_revision, str)
        or not _BUILD_REVISION_RE.match(build_revision)
    ):
        raise DeploymentLayoutError("invalid build_revision")
    from .slurm_policy import (
        build_helper_revision as _current_build_helper_revision,
        build_setup_digest_from_hooks,
        clean_source_for,
        source_identity_for,
    )

    resolved_clean_source: str | None = None
    if root_mode == "clean":
        try:
            resolved_clean_source = clean_source_for(
                root_mode, clean_image, image_digest
            )
        except ValueError as exc:
            raise DeploymentLayoutError(str(exc)) from exc
        if clean_source not in (None, "", resolved_clean_source):
            raise DeploymentLayoutError(
                "clean_source does not match clean-image/image-digest"
            )
    elif clean_source not in (None, ""):
        raise DeploymentLayoutError("clean_source requires root_mode 'clean'")
    is_derived = resolved_clean_source == "derived"
    normalized_derived_source: dict[str, object] | None = None
    if is_derived:
        if not isinstance(
            derived_source_revision, str
        ) or not _RECIPE_REVISION_RE.match(derived_source_revision):
            raise DeploymentLayoutError("invalid derived_source_revision")
        if not isinstance(derived_source, Mapping):
            raise DeploymentLayoutError("invalid derived_source")
        ds_kind = derived_source.get("kind")
        ds_generation = derived_source.get("generation")
        ds_stamp = derived_source.get("stamp")
        if ds_kind not in ("shared-sandbox", "template"):
            raise DeploymentLayoutError("invalid derived_source kind")
        if not isinstance(ds_generation, str) or not ds_generation:
            raise DeploymentLayoutError("invalid derived_source generation")
        validate_path_component(ds_generation, "generation")
        if ds_kind == "shared-sandbox":
            if not isinstance(ds_stamp, str) or not re.fullmatch(
                r"[0-9a-f]{32}", ds_stamp
            ):
                raise DeploymentLayoutError("invalid derived_source stamp")
        elif ds_stamp != "template":
            raise DeploymentLayoutError("invalid derived_source stamp")
        if not isinstance(sif_digest, str) or not _IMAGE_DIGEST_RE.match(
            sif_digest
        ):
            raise DeploymentLayoutError("invalid sif_digest")
        normalized_derived_source = {
            "kind": ds_kind,
            "generation": ds_generation,
            "stamp": ds_stamp,
        }
    elif (
        derived_source_revision not in (None, "")
        or derived_source is not None
        or sif_digest not in (None, "")
    ):
        raise DeploymentLayoutError(
            "derived fields require a derived clean source"
        )

    effective_location = (
        (build_location or "login") if root_mode == "fakeroot" else "login"
    )
    if build_setup_digest is None:
        build_setup_digest = build_setup_digest_from_hooks(
            "compute" if effective_location == "compute" else "login", ()
        )
    if not isinstance(build_setup_digest, str) or not _RECIPE_REVISION_RE.match(
        build_setup_digest
    ):
        raise DeploymentLayoutError("invalid build_setup_digest")
    if build_helper_revision is None:
        build_helper_revision = _current_build_helper_revision()
    if (
        not isinstance(build_helper_revision, str)
        or not _RECIPE_REVISION_RE.match(build_helper_revision)
    ):
        raise DeploymentLayoutError("invalid build_helper_revision")
    if source_identity is None:
        source_identity = source_identity_for(
            root_mode,
            image=image,
            clean_image=clean_image,
            image_digest=image_digest,
            clean_source=resolved_clean_source,
            derived_source_revision=derived_source_revision,
        )
    if not isinstance(source_identity, Mapping):
        raise DeploymentLayoutError("invalid source_identity")
    normalized_source = {
        "kind": str(source_identity.get("kind") or ""),
        "ref": str(source_identity.get("ref") or ""),
        "digest": source_identity.get("digest"),
        "verified": bool(source_identity.get("verified")),
    }
    if normalized_source["kind"] not in (
        "clean-sif",
        "oci-digest",
        "mutable-tag",
        "derived-sandbox",
    ):
        raise DeploymentLayoutError("invalid source_identity kind")
    if normalized_source["kind"] == "mutable-tag" and normalized_source["verified"]:
        raise DeploymentLayoutError(
            "a mutable OCI tag cannot claim verified source identity"
        )
    if normalized_source["kind"] == "derived-sandbox":
        if normalized_source["verified"]:
            raise DeploymentLayoutError(
                "a derived sandbox source cannot claim verified source identity"
            )
        if normalized_source["digest"] not in (None, ""):
            raise DeploymentLayoutError(
                "a derived sandbox source has no source digest"
            )
        if is_derived and (
            normalized_source["ref"] != derived_source_revision
        ):
            raise DeploymentLayoutError(
                "derived source_identity ref must match derived_source_revision"
            )
    if is_derived and normalized_source["kind"] != "derived-sandbox":
        raise DeploymentLayoutError(
            "derived clean manifest requires a derived-sandbox source identity"
        )
    if isinstance(gpus, str):
        gpus_list = [g for g in gpus.split(",") if g]
    else:
        gpus_list = list(gpus or ())
    deployment_id = deployment_id_text(
        layout.target, layout.queue, layout.environment
    )
    payload: dict[str, object] = {
        "format_version": 2,
        "build_manifest_version": build_manifest_version,
        "target": layout.target,
        "queue": layout.queue,
        "environment": layout.environment,
        "deployment_id": deployment_id,
        "generation": layout.generation,
        "recipe_build_revision": recipe_build_revision,
        "root_mode": root_mode,
        "container_user": container_user,
        "runtime": runtime or "",
        "image": (image or "") if root_mode == "fakeroot" else "",
        "gpus": gpus_list,
        "build_location": effective_location,
        "architecture": architecture or "",
        "clean_image": (clean_image or "") if root_mode == "clean" else "",
        "image_digest": (image_digest or "") if root_mode == "clean" else "",
        "source_identity": normalized_source,
        "source_identity_verified": normalized_source["verified"],
        "build_setup_digest": build_setup_digest,
        "build_helper_revision": build_helper_revision,
        "build_revision": build_revision,
    }
    if is_derived:
        # Operator clean manifests stay byte-identical; only a derived clean
        # image records its fakeroot source, stamp/template and SIF digest.
        payload["clean_source"] = "derived"
        payload["derived_source_revision"] = derived_source_revision
        payload["derived_source"] = normalized_derived_source
        payload["sif_digest"] = sif_digest
    return payload


def environment_host_key_pin(
    target: TargetConfig,
    queue: str,
    environment: str,
) -> str | None:
    """Return only the declaring queue-local environment host pin (never recipes)."""
    profile, _ = _profile_for(target, queue)
    if profile is None:
        return None
    env_obj = getattr(profile, "environments", {}).get(environment)
    if env_obj is None:
        return None
    pin = getattr(env_obj, "host_key_sha256", None)
    if pin is None:
        return None
    if not isinstance(pin, str) or not pin.startswith("SHA256:") or len(pin) < 12:
        raise DeploymentLayoutError("invalid queue-local host key pin")
    return pin


def pin_environment_host_key(
    config,
    target_name: str,
    queue: str,
    environment: str,
    fingerprint: str,
):
    """Commit a first host pin to the queue-local environment table only."""
    from .config import pin_queue_environment_host_key

    return pin_queue_environment_host_key(
        config, target_name, queue, environment, fingerprint
    )


def sanitize_environment_settings(
    settings: Mapping[str, str], *, keep_hooks: bool = False
) -> dict[str, str]:
    """Remove protected v2 paths and operator hooks from preview settings."""
    result = {str(key): str(value) for key, value in settings.items()}
    protected = (
        "COMPUTEMCP_ENVIRONMENT_DIR",
        "COMPUTEMCP_IMAGE_DIR",
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR",
        "COMPUTEMCP_SANDBOX_DIR",
        "COMPUTEMCP_HOME_BASE",
        "COMPUTEMCP_CLEAN_IMAGE",
        "COMPUTEMCP_WORKSPACE_DIR",
        "COMPUTEMCP_WORKSPACE_SCOPE",
        "COMPUTEMCP_RUN_PAYLOAD",
    )
    for key in protected:
        if key in result:
            result[key] = ""
    if not keep_hooks:
        for key in ("COMPUTEMCP_PROVISION_ENV", "COMPUTEMCP_COMPUTE_PROVISION_ENV"):
            if key in result:
                result[key] = ""
    return result


def environment_settings_for_plan(
    target: TargetConfig,
    plan: object,
    *,
    principal: str | None = None,
    kind: str | None = None,
    generation: str | None = None,
) -> dict[str, str]:
    """Build the v2 environment portion of provision env / managed settings.

    Pure: performs no filesystem, hook, build or pin operation.  Requires the
    canonical queue-local environment.  Raises :class:`DeploymentLayoutError`
    when the resolved plan conflicts with the configured environment (never
    downgrades clean mode or switches account).
    """
    environment = getattr(plan, "environment", None)
    queue = getattr(plan, "queue", None)
    if not environment or not queue:
        raise DeploymentLayoutError(
            "queue-local environment is required for managed settings"
        )
    validate_path_component(queue, "queue")
    validate_path_component(environment, "environment")
    if principal is None:
        principal = getattr(plan, "principal", None)
    if kind is None:
        kind = getattr(plan, "kind", None)
    if kind not in ("private", "shared"):
        kind = "shared" if getattr(plan, "shared", False) else "private"
    profile, _ = _profile_for(target, queue)
    profile_env = None
    if profile is not None:
        profile_env = getattr(profile, "environments", {}).get(environment)
    recipe = profile_env
    plan_root = getattr(plan, "root_mode", None)
    values = _effective_recipe_values(
        target,
        queue,
        environment,
        recipe,
        requested_root_mode=plan_root,
    )
    deployment_id = deployment_id_text(target.name, queue, environment)
    plan_deployment = getattr(plan, "deployment_id", None)
    if plan_deployment is not None and plan_deployment != deployment_id:
        raise DeploymentLayoutError(
            "resolved plan deployment_id does not match the environment"
        )
    # _effective_recipe_values already applied the plan root override or
    # rejected an incompatible mode, so values["root_mode"] is the effective
    # root mode.
    eff_root = values["root_mode"]
    plan_user = getattr(plan, "container_user", None)
    if plan_user is not None and plan_user != values["container_user"]:
        raise DeploymentLayoutError(
            "resolved container_user conflicts with the configured environment"
        )
    eff_user = plan_user or values["container_user"]
    plan_clean = getattr(plan, "clean_image", None)
    plan_digest = getattr(plan, "image_digest", None)
    if plan_clean is not None and plan_clean != values["clean_image"]:
        raise DeploymentLayoutError(
            "resolved clean_image conflicts with the configured environment"
        )
    if plan_digest is not None and plan_digest != values["image_digest"]:
        raise DeploymentLayoutError(
            "resolved image_digest conflicts with the configured environment"
        )
    plan_clean_source = getattr(plan, "clean_source", None)
    plan_derived_revision = getattr(plan, "derived_source_revision", None)
    clean_source = ""
    derived_source_revision = ""
    if eff_root == "clean":
        configured_source = values.get("clean_source")
        clean_source = (
            configured_source if isinstance(configured_source, str) else ""
        )
        if clean_source not in ("operator", "derived"):
            from .slurm_policy import clean_source_for

            try:
                clean_source = (
                    clean_source_for(
                        "clean",
                        values["clean_image"],
                        values["image_digest"],
                    )
                    or ""
                )
            except ValueError as exc:
                raise DeploymentLayoutError(str(exc)) from exc
        if plan_clean_source is not None and plan_clean_source != clean_source:
            raise DeploymentLayoutError(
                "resolved clean_source conflicts with the configured environment"
            )
        if clean_source == "operator":
            clean_image = plan_clean or values["clean_image"]
            image_digest = plan_digest or values["image_digest"]
            if not clean_image or not image_digest:
                raise DeploymentLayoutError(
                    "clean root_mode requires clean-image and image-digest"
                )
            _validate_safe_absolute_path(clean_image, "clean-image")
            if not _IMAGE_DIGEST_RE.match(image_digest):
                raise DeploymentLayoutError("invalid image-digest")
            if plan_derived_revision not in (None, ""):
                raise DeploymentLayoutError(
                    "resolved derived_source_revision conflicts with the "
                    "configured environment"
                )
            derived_source_revision = ""
        else:
            if (
                plan_clean
                or plan_digest
                or values["clean_image"]
                or values["image_digest"]
            ):
                raise DeploymentLayoutError(
                    "derived clean root_mode requires empty clean-image and "
                    "image-digest"
                )
            if values["host_key_sha256"] is not None:
                raise DeploymentLayoutError(
                    "derived clean root_mode conflicts with an explicit "
                    "host_key_sha256 pin"
                )
            clean_image = ""
            image_digest = ""
            expected_derived = values.get("derived_source_revision")
            if not isinstance(expected_derived, str):
                expected_derived = _derived_source_revision_for(
                    target, queue, environment, recipe, values
                )
            if (
                plan_derived_revision is not None
                and plan_derived_revision != expected_derived
            ):
                raise DeploymentLayoutError(
                    "resolved derived_source_revision conflicts with the "
                    "configured environment"
                )
            derived_source_revision = expected_derived
    else:
        if (
            plan_clean
            or plan_digest
            or plan_clean_source is not None
            or plan_derived_revision is not None
            or values["clean_image"]
            or values["image_digest"]
        ):
            raise DeploymentLayoutError(
                "clean-image/image-digest require root_mode 'clean'"
            )
        clean_image = ""
        image_digest = ""
        derived_source_revision = ""
    revision = getattr(plan, "recipe_build_revision", None)
    expected_revision = _recipe_revision(
        target, queue, environment, recipe, values
    )
    if revision is None:
        revision = expected_revision
    elif revision != expected_revision:
        raise DeploymentLayoutError(
            "resolved recipe_build_revision does not match the environment"
        )
    if generation is None:
        generation = _generation_from_revision(revision)
    layout = environment_deployment_layout(
        target,
        queue,
        environment,
        recipe=recipe,
        principal=principal,
        kind=kind,
        generation=generation,
        requested_root_mode=plan_root,
    )
    plan_home = getattr(plan, "home_base", None)
    if plan_home is not None and plan_home != layout.home_base:
        raise DeploymentLayoutError(
            "resolved home_base conflicts with the environment layout"
        )
    writable_sandbox = (
        layout.private_sandbox if kind == "private" else layout.shared_sandbox
    )
    if not writable_sandbox:
        raise DeploymentLayoutError(
            "private environment settings require a client identity"
        )
    runtime = target.container.runtime if target.container is not None else ""
    image = str(values["image"]) if eff_root == "fakeroot" and values["image"] else ""
    build_location = (
        str(values["build_location"]) if eff_root == "fakeroot" else "login"
    )
    from .slurm_policy import (
        build_helper_revision,
        build_setup_digest_for,
        resolved_provision_env_hooks,
    )

    bundle_cfg = getattr(target, "bundle", None)
    bundle_hooks = (
        tuple(getattr(bundle_cfg, "provision_env", ()) or ())
        if bundle_cfg is not None
        else ()
    )
    login_hooks, compute_hooks = resolved_provision_env_hooks(
        profile, bundle_provision_env=bundle_hooks
    )
    build_setup_digest = build_setup_digest_for(
        profile,
        build_location=build_location,
        bundle_provision_env=bundle_hooks,
    )
    settings = {
        "COMPUTEMCP_SYSTEM": target.name,
        "COMPUTEMCP_STORAGE_ROOT": layout.storage_root,
        "COMPUTEMCP_CONTAINER_RUNTIME": runtime or "",
        "COMPUTEMCP_IMAGE": image,
        "COMPUTEMCP_GPU_VENDORS": ",".join(str(v) for v in values["gpus"]),
        "COMPUTEMCP_BUILD_LOCATION": build_location,
        "COMPUTEMCP_QUEUE": queue,
        "COMPUTEMCP_ENVIRONMENT": environment,
        "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
        "COMPUTEMCP_RECIPE_BUILD_REVISION": str(revision),
        "COMPUTEMCP_ENVIRONMENT_DIR": layout.environment_dir,
        "COMPUTEMCP_IMAGE_DIR": layout.image_dir,
        "COMPUTEMCP_SANDBOX_DIR": layout.sandbox_template,
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR": writable_sandbox,
        "COMPUTEMCP_HOME_BASE": layout.home_base,
        "COMPUTEMCP_SSH_USER": eff_user,
        "COMPUTEMCP_ROOT_MODE": eff_root,
        "COMPUTEMCP_CLEAN_IMAGE": clean_image,
        "COMPUTEMCP_IMAGE_DIGEST": image_digest,
        "COMPUTEMCP_ARCHITECTURE": str(values["architecture"] or ""),
        "COMPUTEMCP_PROVISION_ENV": "\n".join(login_hooks),
        "COMPUTEMCP_COMPUTE_PROVISION_ENV": "\n".join(compute_hooks),
        "COMPUTEMCP_BUILD_REVISION": str(values["build_revision"]),
        "COMPUTEMCP_BUILD_SETUP_DIGEST": build_setup_digest,
        "COMPUTEMCP_BUILD_HELPER_REVISION": build_helper_revision(),
    }
    if eff_root == "clean":
        settings["COMPUTEMCP_CLEAN_SOURCE"] = clean_source
        settings["COMPUTEMCP_DERIVED_SOURCE_REVISION"] = derived_source_revision
    return settings


def _validate_v2_settings_dict(settings: Mapping[str, str]) -> None:
    """Validate the complete v2 deployment identity carried by settings."""
    for key in _V2_IDENTITY_KEYS:
        if key not in settings or not settings.get(key):
            raise _RequestRejected("invalid_settings")
    system = settings.get("COMPUTEMCP_SYSTEM", "")
    queue = settings.get("COMPUTEMCP_QUEUE", "")
    environment = settings.get("COMPUTEMCP_ENVIRONMENT", "")
    try:
        target_c = validate_path_component(system, "target")
        queue_c = validate_path_component(queue, "queue")
        env_c = validate_path_component(environment, "environment")
    except DeploymentLayoutError:
        raise _RequestRejected("invalid_settings") from None
    deployment_id = deployment_id_text(target_c, queue_c, env_c)
    if settings.get("COMPUTEMCP_DEPLOYMENT_ID") != deployment_id:
        raise _RequestRejected("invalid_settings")
    storage_root = _validate_managed_path_bundle(
        settings.get("COMPUTEMCP_STORAGE_ROOT"), "invalid_settings"
    )
    environment_dir = _validate_managed_path_bundle(
        settings.get("COMPUTEMCP_ENVIRONMENT_DIR"), "invalid_settings"
    )
    if environment_dir != f"{storage_root}/{deployment_id}":
        raise _RequestRejected("invalid_settings")
    image_dir = _validate_managed_path_bundle(
        settings.get("COMPUTEMCP_IMAGE_DIR"), "invalid_settings"
    )
    prefix = f"{environment_dir}/images/"
    if not image_dir.startswith(prefix):
        raise _RequestRejected("invalid_settings")
    generation = image_dir[len(prefix) :]
    try:
        validate_path_component(generation, "generation")
    except DeploymentLayoutError:
        raise _RequestRejected("invalid_settings") from None
    if "/" in generation:
        raise _RequestRejected("invalid_settings")
    sandbox_dir = _validate_managed_path_bundle(
        settings.get("COMPUTEMCP_SANDBOX_DIR"), "invalid_settings"
    )
    if sandbox_dir != f"{image_dir}/sandbox":
        raise _RequestRejected("invalid_settings")
    writable = _validate_managed_path_bundle(
        settings.get("COMPUTEMCP_WRITABLE_SANDBOX_DIR"), "invalid_settings"
    )
    kind = settings.get("COMPUTEMCP_JOB_KIND", "")
    if kind == "private":
        client_id = settings.get("COMPUTEMCP_CLIENT_ID", "")
        try:
            validate_path_component(client_id, "client")
        except DeploymentLayoutError:
            raise _RequestRejected("invalid_settings") from None
        expected_writable = (
            f"{environment_dir}/writable/{generation}/agents/{client_id}/sandbox"
        )
    elif kind == "shared":
        expected_writable = (
            f"{environment_dir}/writable/{generation}/shared/sandbox"
        )
    else:
        raise _RequestRejected("invalid_settings")
    if writable != expected_writable:
        raise _RequestRejected("invalid_settings")
    recipe_revision = settings.get("COMPUTEMCP_RECIPE_BUILD_REVISION", "")
    if not _RECIPE_REVISION_RE.match(recipe_revision):
        raise _RequestRejected("invalid_settings")
    if recipe_revision.split(":", 1)[-1] != generation:
        raise _RequestRejected("invalid_settings")
    root_mode = settings.get("COMPUTEMCP_ROOT_MODE")
    if root_mode not in _ROOT_MODES:
        raise _RequestRejected("invalid_settings")
    container_user = settings.get("COMPUTEMCP_SSH_USER")
    if (
        not isinstance(container_user, str)
        or not _CONTAINER_USER_RE.match(container_user)
        or container_user == "root"
    ):
        raise _RequestRejected("invalid_settings")
    architecture = settings.get("COMPUTEMCP_ARCHITECTURE", "")
    if architecture and not _ARCHITECTURE_RE.match(architecture):
        raise _RequestRejected("invalid_settings")
    clean_image = settings.get("COMPUTEMCP_CLEAN_IMAGE", "")
    image_digest = settings.get("COMPUTEMCP_IMAGE_DIGEST", "")
    clean_source = settings.get("COMPUTEMCP_CLEAN_SOURCE")
    derived_revision = settings.get("COMPUTEMCP_DERIVED_SOURCE_REVISION")
    if root_mode == "clean":
        if clean_source is None:
            # Legacy clean settings without CLEAN_SOURCE infer operator mode
            # when the explicit clean-image + image-digest pair is present.
            clean_source = "operator" if clean_image and image_digest else None
        if clean_source == "operator":
            if not clean_image or not image_digest:
                raise _RequestRejected("invalid_settings")
            try:
                _validate_managed_path_bundle(clean_image, "invalid_settings")
            except _RequestRejected:
                raise _RequestRejected("invalid_settings") from None
            if not _IMAGE_DIGEST_RE.match(image_digest):
                raise _RequestRejected("invalid_settings")
            if derived_revision not in (None, ""):
                raise _RequestRejected("invalid_settings")
        elif clean_source == "derived":
            if clean_image or image_digest:
                raise _RequestRejected("invalid_settings")
            if not isinstance(
                derived_revision, str
            ) or not _RECIPE_REVISION_RE.match(derived_revision):
                raise _RequestRejected("invalid_settings")
        else:
            raise _RequestRejected("invalid_settings")
    else:
        if clean_image or image_digest:
            raise _RequestRejected("invalid_settings")
        if clean_source not in (None, ""):
            raise _RequestRejected("invalid_settings")
        if derived_revision not in (None, ""):
            raise _RequestRejected("invalid_settings")
        if not settings.get("COMPUTEMCP_IMAGE"):
            raise _RequestRejected("invalid_settings")
    home_base = settings.get("COMPUTEMCP_HOME_BASE", "")
    if not home_base:
        raise _RequestRejected("invalid_settings")
    home_base = _validate_managed_path_bundle(home_base, "invalid_settings")
    from .config import (
        ConfigError,
        _layout_path_contains,
        _layout_paths_overlap,
        _layout_paths_overlap_fail_closed,
        _validate_canonical_host_home,
    )

    default_state_dir = f"{storage_root}/{system}/state"
    default_deploy_dir = f"{storage_root}/bundle"
    for forbidden in (
        storage_root,
        environment_dir,
        image_dir,
        f"{environment_dir}/writable/{generation}",
        default_deploy_dir,
        default_state_dir,
    ):
        if _layout_paths_overlap_fail_closed(home_base, forbidden):
            raise _RequestRejected("invalid_settings")
    state_dir = settings.get("COMPUTEMCP_STATE_DIR", "")
    if state_dir:
        state_dir = _validate_managed_path_bundle(state_dir, "invalid_settings")
        if _layout_paths_overlap_fail_closed(
            home_base, state_dir
        ) or _layout_paths_overlap_fail_closed(home_base, default_state_dir):
            raise _RequestRejected("invalid_settings")
        for forbidden in (
            environment_dir,
            image_dir,
            f"{environment_dir}/writable/{generation}",
            default_deploy_dir,
        ):
            if _layout_paths_overlap_fail_closed(state_dir, forbidden):
                raise _RequestRejected("invalid_settings")
        # An explicit state directory may live under storage-root (the default
        # layout), but it must not contain the storage root itself.
        if _layout_path_contains(state_dir, storage_root):
            raise _RequestRejected("invalid_settings")
    host_home = settings.get("COMPUTEMCP_HOST_HOME", "")
    if host_home:
        try:
            host_home = _validate_canonical_host_home(
                host_home, "COMPUTEMCP_HOST_HOME"
            )
        except ConfigError:
            raise _RequestRejected("invalid_settings") from None
        for forbidden in (
            storage_root,
            environment_dir,
            image_dir,
            f"{environment_dir}/writable/{generation}",
            default_deploy_dir,
            default_state_dir,
        ):
            if _layout_paths_overlap_fail_closed(host_home, forbidden):
                raise _RequestRejected("invalid_settings")
        if state_dir and _layout_paths_overlap_fail_closed(host_home, state_dir):
            raise _RequestRejected("invalid_settings")
        if _layout_paths_overlap_fail_closed(host_home, default_state_dir):
            raise _RequestRejected("invalid_settings")
    build_location = settings.get("COMPUTEMCP_BUILD_LOCATION", "login")
    if build_location not in ("login", "compute"):
        raise _RequestRejected("invalid_settings")
    build_keys = (
        "COMPUTEMCP_BUILD_REVISION",
        "COMPUTEMCP_BUILD_SETUP_DIGEST",
        "COMPUTEMCP_BUILD_HELPER_REVISION",
    )
    present = [key for key in build_keys if key in settings]
    if present:
        if len(present) != len(build_keys) or not all(
            settings.get(key) for key in build_keys
        ):
            raise _RequestRejected("invalid_settings")
        if not _BUILD_REVISION_RE.match(settings["COMPUTEMCP_BUILD_REVISION"]):
            raise _RequestRejected("invalid_settings")
        for key in (
            "COMPUTEMCP_BUILD_SETUP_DIGEST",
            "COMPUTEMCP_BUILD_HELPER_REVISION",
        ):
            if not _RECIPE_REVISION_RE.match(settings[key]):
                raise _RequestRejected("invalid_settings")
        from .slurm_policy import build_setup_digest_from_hooks

        stage = "compute" if build_location == "compute" else "login"
        hook_value = (
            settings.get("COMPUTEMCP_COMPUTE_PROVISION_ENV", "")
            if stage == "compute"
            else settings.get("COMPUTEMCP_PROVISION_ENV", "")
        )
        hooks = [line for line in hook_value.split("\n") if line]
        if build_setup_digest_from_hooks(stage, hooks) != settings[
            "COMPUTEMCP_BUILD_SETUP_DIGEST"
        ]:
            raise _RequestRejected("invalid_settings")


def _bundle_dir(source: str) -> str:
    """Validate the canonical bundle source and return its package directory."""
    if source != CANONICAL_BUNDLE:
        raise BundleError(
            f"bundle {source!r} is not available; only {CANONICAL_BUNDLE!r} "
            "is supported"
        )
    return _BUNDLE_DIR


@dataclass(frozen=True)
class BundleManifest:
    """Validated ``bundle-manifest.json`` for a shipped bundle."""

    bundle: str
    bundle_revision: int | str
    helper: str
    helper_protocol: int
    min_helper_protocol: int
    renderer_revision: str
    parser_version: str
    operations: tuple[str, ...]
    inspect_kinds: tuple[str, ...]
    files: tuple[str, ...]
    fixed_tools: tuple[str, ...] = ()
    remote_costs: Mapping[str, int] = field(default_factory=dict)
    environment_support: bool = False
    job_name_binding_v1: bool = False
    stdout_stderr_separated: bool = False
    test_only_estimate: bool = False
    build_manifest_v2: bool = False
    headless_jobs_v1: bool = False
    target_workspace_v1: bool = False
    data_mounts_v1: bool = False
    job_artifacts_v1: bool = False
    data_source_create_v1: bool = False
    placement_overrides_v1: bool = False
    test_only_placement_verify_v1: bool = False
    prepared_sandbox_v1: bool = False
    derived_clean_v1: bool = False
    parser_versions: Mapping[str, str] = field(default_factory=dict)


def _read_bundle_files(source: str) -> tuple[list[str], dict[str, bytes]]:
    root = importlib.resources.files("compute_mcp.bundles").joinpath(
        _bundle_dir(source)
    )
    try:
        names = sorted(
            entry.name for entry in root.iterdir() if entry.is_file()
        )
    except (FileNotFoundError, NotADirectoryError, OSError) as exc:
        raise BundleError(f"bundle {source!r} is not available: {exc}") from exc
    if PROVISION_SCRIPT not in names:
        raise BundleError(
            f"bundle {source!r} is missing {PROVISION_SCRIPT}"
        )
    data_by_name: dict[str, bytes] = {}
    for name in names:
        try:
            data_by_name[name] = (root / name).read_bytes()
        except OSError as exc:
            raise BundleError(
                f"bundle {source!r} could not read {name!r}: {exc}"
            ) from exc
    return names, data_by_name


def _decode_manifest_json(source: str, raw_bytes: bytes) -> dict[str, Any]:
    def _reject_duplicates(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise BundleError(
                    f"bundle {source!r} manifest has duplicate key {key!r}"
                )
            result[key] = value
        return result

    def _reject_nan(text):
        raise BundleError(f"bundle {source!r} manifest has a non-finite number")

    try:
        raw = json.loads(
            raw_bytes.decode("utf-8"),
            object_pairs_hook=_reject_duplicates,
            parse_constant=_reject_nan,
        )
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BundleError(f"bundle {source!r} manifest is invalid: {exc}") from exc
    if not isinstance(raw, dict):
        raise BundleError(f"bundle {source!r} manifest is not a JSON object")
    return raw


def _parse_manifest_mapping(
    source: str,
    raw: dict[str, Any],
    *,
    names: list[str] | None = None,
) -> BundleManifest:
    required = (
        "bundle",
        "bundle_revision",
        "helper",
        "helper_protocol",
        "min_helper_protocol",
        "renderer_revision",
        "parser_version",
        "operations",
        "inspect_kinds",
        "files",
    )
    missing = [key for key in required if key not in raw]
    if missing:
        raise BundleError(
            f"bundle {source!r} manifest is missing fields: {missing}"
        )

    def _string(key: str) -> str:
        value = raw[key]
        if not isinstance(value, str) or not value:
            raise BundleError(
                f"bundle {source!r} manifest field {key!r} must be a non-empty string"
            )
        return value

    def _positive_int(key: str) -> int:
        value = raw[key]
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise BundleError(
                f"bundle {source!r} manifest field {key!r} must be a positive integer"
            )
        return value

    def _string_tuple(key: str) -> tuple[str, ...]:
        value = raw[key]
        if not isinstance(value, list) or not all(
            isinstance(item, str) and item for item in value
        ):
            raise BundleError(
                f"bundle {source!r} manifest field {key!r} must be a string list"
            )
        return tuple(value)

    bundle = _string("bundle")
    revision = raw["bundle_revision"]
    if isinstance(revision, bool) or not (
        (isinstance(revision, int) and revision >= 1)
        or (isinstance(revision, str) and bool(revision))
    ):
        raise BundleError(
            f"bundle {source!r} manifest field 'bundle_revision' is invalid"
        )
    helper = _string("helper")
    if helper != SLURM_OPS_HELPER:
        raise BundleError(
            f"bundle {source!r} manifest helper {helper!r} is not "
            f"{SLURM_OPS_HELPER!r}"
        )
    if names is not None and helper not in names:
        raise BundleError(
            f"bundle {source!r} declares helper {helper!r} but does not ship it"
        )
    if bundle != CANONICAL_BUNDLE:
        raise BundleError(
            f"bundle {source!r} manifest bundle {bundle!r} is not the current "
            f"typed bundle {CANONICAL_BUNDLE!r}"
        )
    helper_protocol = _positive_int("helper_protocol")
    min_protocol = _positive_int("min_helper_protocol")
    if helper_protocol != HELPER_PROTOCOL_VERSION:
        raise BundleError(
            f"bundle {source!r} helper protocol {helper_protocol} is unsupported"
        )
    if min_protocol != HELPER_PROTOCOL_VERSION:
        raise BundleError(
            f"bundle {source!r} manifest requires an outdated minimum helper "
            f"protocol {min_protocol}"
        )
    renderer_revision = _string("renderer_revision")
    parser_version = _string("parser_version")
    operations = _string_tuple("operations")
    if len(set(operations)) != len(operations):
        raise BundleError(
            f"bundle {source!r} manifest operations contain duplicates"
        )
    if names is not None:
        if frozenset(operations) != frozenset(TYPED_HELPER_OPERATIONS):
            raise BundleError(
                f"bundle {source!r} manifest operations do not match the typed helper"
            )
    elif not frozenset(operations) <= frozenset(TYPED_HELPER_OPERATIONS):
        raise BundleError(
            f"bundle {source!r} manifest operations contain unsupported entries"
        )
    inspect_kinds = _string_tuple("inspect_kinds")
    if len(set(inspect_kinds)) != len(inspect_kinds):
        raise BundleError(
            f"bundle {source!r} manifest inspect_kinds contain duplicates"
        )
    declared_files = _string_tuple("files")
    if len(set(declared_files)) != len(declared_files):
        raise BundleError(
            f"bundle {source!r} manifest files contain duplicates"
        )
    if names is not None:
        if set(declared_files) != set(names):
            raise BundleError(
                f"bundle {source!r} manifest files do not match the shipped bundle: "
                f"declared={sorted(declared_files)!r} actual={sorted(names)!r}"
            )
        for helper_file in REQUIRED_BUNDLE_FILES:
            if helper_file not in names:
                raise BundleError(
                    f"bundle {source!r} is missing required helper "
                    f"{helper_file!r}"
                )
        if MANIFEST_NAME not in names:
            raise BundleError(f"bundle {source!r} is missing {MANIFEST_NAME}")
    fixed_tools = (
        _string_tuple("fixed_tools") if "fixed_tools" in raw else ()
    )
    costs_raw = raw.get("remote_costs", {})
    if not isinstance(costs_raw, dict):
        raise BundleError(
            f"bundle {source!r} manifest field 'remote_costs' must be an object"
        )
    remote_costs: dict[str, int] = {}
    for key, value in costs_raw.items():
        if (
            not isinstance(key, str)
            or not key
            or isinstance(value, bool)
            or not isinstance(value, int)
            or value < 0
        ):
            raise BundleError(
                f"bundle {source!r} manifest remote_costs is invalid"
            )
        remote_costs[key] = value
    def _required_current_bool(key: str) -> bool:
        value = raw.get(key)
        if type(value) is not bool or value is not True:
            raise BundleError(
                f"bundle {source!r} manifest requires current capability "
                f"{key!r}=true"
            )
        return value

    environment_support = _required_current_bool(ENVIRONMENT_SUPPORT_KEY)
    job_name_binding_v1 = _required_current_bool("job_name_binding_v1")
    stdout_stderr_separated = _required_current_bool(
        "stdout_stderr_separated"
    )
    test_only_estimate = _required_current_bool("test_only_estimate")
    build_manifest_v2 = _required_current_bool("build_manifest_v2")
    def _optional_deployed_bool(key: str) -> bool:
        if names is not None:
            return _required_current_bool(key)
        if key not in raw:
            return False
        value = raw.get(key)
        if type(value) is not bool:
            raise BundleError(
                f"bundle {source!r} manifest capability {key!r} must be a boolean"
            )
        return value

    headless_jobs_v1 = _optional_deployed_bool("headless_jobs_v1")
    target_workspace_v1 = _optional_deployed_bool("target_workspace_v1")
    data_mounts_v1 = _optional_deployed_bool(DATA_MOUNTS_CAPABILITY)
    job_artifacts_v1 = _optional_deployed_bool(JOB_ARTIFACTS_CAPABILITY)
    data_source_create_v1 = _optional_deployed_bool(
        DATA_SOURCE_CREATE_CAPABILITY
    )
    placement_overrides_v1 = _optional_deployed_bool(
        PLACEMENT_OVERRIDES_CAPABILITY
    )
    test_only_placement_verify_v1 = _optional_deployed_bool(
        TEST_ONLY_PLACEMENT_VERIFY_CAPABILITY
    )
    prepared_sandbox_v1 = _optional_deployed_bool(
        PREPARED_SANDBOX_CAPABILITY
    )
    derived_clean_v1 = _optional_deployed_bool(
        DERIVED_CLEAN_CAPABILITY
    )
    if "parser_versions" not in raw:
        raise BundleError(
            f"bundle {source!r} manifest is missing 'parser_versions'"
        )
    parser_versions_raw = raw.get("parser_versions")
    if not isinstance(parser_versions_raw, dict):
        raise BundleError(
            f"bundle {source!r} manifest field 'parser_versions' must be an object"
        )
    parser_versions: dict[str, str] = {}
    for key, value in parser_versions_raw.items():
        if (
            not isinstance(key, str)
            or not key
            or not isinstance(value, str)
            or not value
        ):
            raise BundleError(
                f"bundle {source!r} manifest parser_versions is invalid"
            )
        parser_versions[key] = value
    known_manifest_keys = {
        "bundle",
        "bundle_revision",
        "helper",
        "helper_protocol",
        "min_helper_protocol",
        "renderer_revision",
        "parser_version",
        "operations",
        "inspect_kinds",
        "files",
        "fixed_tools",
        "remote_costs",
        ENVIRONMENT_SUPPORT_KEY,
        "job_name_binding_v1",
        "stdout_stderr_separated",
        "test_only_estimate",
        "build_manifest_v2",
        "headless_jobs_v1",
        "target_workspace_v1",
        DATA_MOUNTS_CAPABILITY,
        JOB_ARTIFACTS_CAPABILITY,
        DATA_SOURCE_CREATE_CAPABILITY,
        PLACEMENT_OVERRIDES_CAPABILITY,
        TEST_ONLY_PLACEMENT_VERIFY_CAPABILITY,
        PREPARED_SANDBOX_CAPABILITY,
        DERIVED_CLEAN_CAPABILITY,
        "parser_versions",
    }
    unknown_manifest_keys = sorted(set(raw) - known_manifest_keys)
    if unknown_manifest_keys:
        raise BundleError(
            f"bundle {source!r} manifest has unsupported fields: "
            f"{unknown_manifest_keys}"
        )
    return BundleManifest(
        bundle=bundle,
        bundle_revision=revision,
        helper=helper,
        helper_protocol=helper_protocol,
        min_helper_protocol=min_protocol,
        renderer_revision=renderer_revision,
        parser_version=parser_version,
        operations=operations,
        inspect_kinds=inspect_kinds,
        files=declared_files,
        fixed_tools=fixed_tools,
        remote_costs=remote_costs,
        environment_support=environment_support,
        job_name_binding_v1=job_name_binding_v1,
        stdout_stderr_separated=stdout_stderr_separated,
        test_only_estimate=test_only_estimate,
        build_manifest_v2=build_manifest_v2,
        headless_jobs_v1=headless_jobs_v1,
        target_workspace_v1=target_workspace_v1,
        data_mounts_v1=data_mounts_v1,
        job_artifacts_v1=job_artifacts_v1,
        data_source_create_v1=data_source_create_v1,
        placement_overrides_v1=placement_overrides_v1,
        test_only_placement_verify_v1=test_only_placement_verify_v1,
        prepared_sandbox_v1=prepared_sandbox_v1,
        derived_clean_v1=derived_clean_v1,
        parser_versions=parser_versions,
    )


def _parse_manifest(
    source: str, names: list[str], data_by_name: dict[str, bytes]
) -> BundleManifest:
    raw_bytes = data_by_name.get(MANIFEST_NAME)
    if raw_bytes is None:
        raise BundleError(f"bundle {source!r} is missing {MANIFEST_NAME}")
    raw = _decode_manifest_json(source, raw_bytes)
    return _parse_manifest_mapping(source, raw, names=names)


def _parse_deployed_manifest(source: str, raw_bytes: bytes) -> BundleManifest:
    """Validate a deployed ``bundle-manifest.json`` without package pairing."""
    raw = _decode_manifest_json(source, raw_bytes)
    return _parse_manifest_mapping(source, raw)


async def read_deployed_manifest(
    conn,
    deploy_dir: str,
    *,
    run=None,
    source: str = "computemcp-deployed",
) -> BundleManifest:
    """Read and validate ``bundle-manifest.json`` from a deployed bundle.

    Uses the same fixed route connection as bundle deployment (one bounded
    ``head -c`` read of the validated manifest path, limited to one byte past
    :data:`MAX_HELPER_RESPONSE_BYTES`).  A missing, malformed or
    oversized manifest raises :class:`BundleError`; callers fail closed for
    required helper capabilities.
    """
    if (
        not isinstance(deploy_dir, str)
        or not deploy_dir
        or not deploy_dir.startswith("/")
        or any(ch in deploy_dir for ch in ("\x00", "\n", "\r"))
    ):
        raise BundleError(
            f"helper deploy directory must be absolute: {deploy_dir!r}"
        )
    path = posixpath.join(deploy_dir, MANIFEST_NAME)
    runner = run or _run
    command = (
        f"head -c {_DEPLOYED_MANIFEST_READ_BYTES} -- {shlex.quote(path)}"
    )
    try:
        result = await runner(conn, command)
    except BundleError:
        raise
    except Exception as exc:  # noqa: BLE001 - transport failure
        raise BundleError(
            f"could not read deployed manifest {path!r}: {exc}"
        ) from exc
    exit_status = getattr(result, "exit_status", 1)
    if exit_status != 0:
        raise BundleError(
            f"deployed manifest {path!r} is unavailable "
            f"(exit status {exit_status})"
        )
    data = getattr(result, "stdout", b"") or b""
    if isinstance(data, str):
        data = data.encode("utf-8")
    else:
        data = bytes(data)
    if not data or len(data) > MAX_HELPER_RESPONSE_BYTES:
        raise BundleError(
            f"deployed manifest {path!r} is empty or oversized"
        )
    return _parse_deployed_manifest(source, data)


def load_bundle(source: str) -> "BundleContents":
    """Read a shipped bundle, validate its manifest and compute its digest."""
    names, data_by_name = _read_bundle_files(source)
    manifest = _parse_manifest(source, names, data_by_name)
    files_ = [(name, data_by_name[name]) for name in names]
    return BundleContents(tuple(files_), _digest(files_), manifest)


def load_bundle_manifest(source: str = CANONICAL_BUNDLE) -> BundleManifest:
    """Return the validated manifest for a shipped bundle."""
    return load_bundle(source).manifest


def slurm_ops_helper_argv(
    deploy_dir: str,
    *,
    python: str = "python3",
) -> tuple[str, ...]:
    """Return the fixed argv that launches the typed Slurm helper.

    The repository launches shipped Python helpers through ``python3`` from the
    resolved deploy directory (same pattern as the mux helper); no shell or
    request-derived path is ever involved.
    """
    if not isinstance(deploy_dir, str) or not deploy_dir:
        raise BundleError("helper deploy directory must be a non-empty string")
    if any(ch in deploy_dir for ch in ("\x00", "\n", "\r")):
        raise BundleError("helper deploy directory contains a control character")
    if not deploy_dir.startswith("/"):
        raise BundleError(
            f"helper deploy directory must be absolute: {deploy_dir!r}"
        )
    if not isinstance(python, str) or not python or not re.match(
        r"^[A-Za-z0-9_./-]+$", python
    ):
        raise BundleError(f"invalid helper interpreter: {python!r}")
    return (python, posixpath.join(deploy_dir, SLURM_OPS_HELPER))


def _digest(files_: list[tuple[str, bytes]]) -> str:
    digest = hashlib.sha256()
    for name, data in sorted(files_):
        digest.update(name.encode("utf-8"))
        digest.update(b"\0")
        digest.update(str(len(data)).encode("ascii"))
        digest.update(b"\0")
        digest.update(data)
    return digest.hexdigest()


class BundleContents:
    """Immutable bundle payload, its content digest and validated manifest."""

    __slots__ = ("files", "digest", "manifest")

    def __init__(
        self,
        files_: tuple[tuple[str, bytes], ...],
        digest: str,
        manifest: BundleManifest | None = None,
    ) -> None:
        self.files = files_
        self.digest = digest
        self.manifest = manifest


def marker_name(digest: str) -> str:
    return f"{MARKER_PREFIX}{digest}"


def _validate_target_deploy_layout(target: TargetConfig) -> None:
    """Fail closed on a deploy path overlapping target state or mounted homes.

    Config loading validates v2 targets, but bundle resolution is also used on
    programmatically assembled targets (and non-Slurm targets share this
    path).  Re-run the shared layout separation here so a custom deploy-dir
    inside the state tree or over a host-home can never reach remote deploy.
    """
    from .config import ConfigError, _validate_canonical_layout_separation

    policy = getattr(target, "slurm_policy", None)
    queues = getattr(policy, "queues", None) or {}
    try:
        _validate_canonical_layout_separation(
            target.name,
            target.container,
            target.home_base,
            target.bundle,
            queues,
        )
    except ConfigError as exc:
        raise DeploymentLayoutError(str(exc)) from exc


def resolve_deploy_dir(target: TargetConfig) -> str:
    """Absolute remote directory for the target's bundle.

    An explicit ``bundle.deploy-dir`` wins; otherwise the container
    ``storage-root`` with ``/bundle`` appended.  Load-time validation guarantees
    one of the two is present and the deploy path stays disjoint from state and
    mounted homes; the same rule is rechecked here fail-closed.
    """
    bundle = target.bundle
    if bundle is None:
        raise BundleError(f"target {target.name!r} has no bundle configured")
    _validate_target_deploy_layout(target)
    if bundle.deploy_dir:
        return bundle.deploy_dir
    root = target.container.storage_root if target.container else None
    if not root:
        raise BundleError(
            f"target {target.name!r} needs bundle.deploy-dir or "
            "container.storage-root"
        )
    return posixpath.join(root, "bundle")


def public_key_for(target: TargetConfig) -> str | None:
    """Derive the container's authorized public key from the target key.

    Uses ``client_public_key`` when set; otherwise prefers ``<client_key>.pub``
    and falls back to ``ssh-keygen -y -f``.  The
    result is the public half only; the private key never leaves the gateway
    host.  Returns ``None`` when there is no client key to derive from.
    """
    if target.client_public_key:
        try:
            key = asyncssh.read_public_key(os.path.expanduser(target.client_public_key))
        except (OSError, asyncssh.KeyImportError) as exc:
            raise BundleError(f"target {target.name!r}: cannot read public key: {exc}") from exc
        return key.export_public_key().decode().strip()
    key_path = os.path.expanduser(target.client_key) if target.client_key else None
    if not key_path:
        return None
    pub_path = key_path + ".pub"
    if os.path.isfile(pub_path):
        with contextlib.suppress(OSError):
            with open(pub_path, encoding="utf-8") as handle:
                first = handle.readline().strip()
            if first:
                return first
    if not os.path.isfile(key_path):
        return None
    try:
        result = subprocess.run(
            ["ssh-keygen", "-y", "-f", key_path],
            capture_output=True,
            text=True,
            timeout=30,
            check=False,
        )
    except (OSError, subprocess.SubprocessError) as exc:
        raise BundleError(
            f"target {target.name!r}: cannot derive public key from "
            f"{key_path!r}: {exc}"
        ) from exc
    if result.returncode != 0:
        raise BundleError(
            f"target {target.name!r}: ssh-keygen failed for {key_path!r}: "
            f"{result.stderr.strip() or 'no stderr'}"
        )
    return result.stdout.strip() or None


def provision_argv(
    target: TargetConfig, action: str, *, deploy_dir: str | None = None
) -> tuple[str, ...]:
    """Provisioning argv for ``action`` ('provision'/'stop').

    An explicit ``provision_command``/``close_command`` always wins; a bundle
    target without one uses the deployed helper's current stages.  ``provision``
    maps to the direct ``submit`` stage; the legacy synchronous provision action
    no longer exists.  ``deploy_dir`` is the already resolved remote directory
    (``$HOME`` expanded); without it the configured value is used verbatim,
    which the caller must not shell-quote-escape.
    """
    if action == "provision" and target.provision_command:
        return target.provision_command
    if action == "stop" and target.close_command:
        return target.close_command
    if target.bundle is None:
        return ()
    directory = deploy_dir or resolve_deploy_dir(target)
    script = posixpath.join(directory, PROVISION_SCRIPT)
    if action == "provision":
        return ("bash", script, "submit")
    if action == "stop":
        return ("bash", script, "stop")
    raise BundleError(f"unsupported provision action: {action!r}")


# Prints the remote home without symlinked components.
HOME_COMMAND = 'cd -P -- "$HOME" && pwd -P'


def _is_home_rooted_remote_path(path: str) -> bool:
    return (
        path == "$HOME"
        or path.startswith("$HOME/")
        or path == "~"
        or path.startswith("~/")
    )


def _expand_remote_home_path(path: str, home: str) -> str:
    if not path.startswith("/") and not _is_home_rooted_remote_path(path):
        raise BundleError(
            f"deploy directory must be absolute or start with $HOME/~: {path!r}"
        )
    if path.startswith("/"):
        return path
    if not isinstance(home, str) or not home.startswith("/"):
        raise BundleError(f"remote home directory is not absolute: {home!r}")
    remainder = (
        path[1:]
        if path == "~"
        else path[len("$HOME") :]
        if path.startswith("$HOME")
        else path[1:]
    )
    return home + (remainder or "")


async def _read_remote_home(conn, run) -> str:
    result = await run(conn, HOME_COMMAND)
    if getattr(result, "exit_status", 1) != 0:
        raise BundleError("could not resolve the remote home directory")
    home = (getattr(result, "stdout", b"") or b"").decode(errors="replace").strip()
    if not home.startswith("/"):
        raise BundleError(f"remote home directory is not absolute: {home!r}")
    return home


async def resolve_remote_dir(conn, path: str, run=None) -> str:
    """Expand a leading ``$HOME``/``~`` in ``path`` using the remote account.

    The gateway does not know the remote home directory, so it asks the login
    node once and substitutes its physical path: deployment paths refuse
    symlinked components and sites often reach homes through one.  An absolute
    path is returned unchanged.
    """
    if path.startswith("/"):
        return path
    if not _is_home_rooted_remote_path(path):
        raise BundleError(f"deploy directory must be absolute or start with $HOME/~: {path!r}")
    run = run or _run
    home = await _read_remote_home(conn, run)
    return _expand_remote_home_path(path, home)


def _validate_resolved_deploy_layout(
    target: TargetConfig,
    deploy_dir: str,
    *,
    resolved_host_home: str | None = None,
    resolved_storage_root: str | None = None,
    resolved_home_base: str | None = None,
) -> None:
    """Fail closed on a resolved deploy dir overlapping runtime protected paths.

    ``bundle.deploy-dir`` and direct/non-Slurm ``storage-root``,
    ``home_base`` and ``host_home`` may use ``$HOME``/``~`` and the remote
    home is only known after connecting.  The lexical config check cannot
    prove separation from absolute trees, so revalidate the resolved roots
    against each other and those runtime paths before any marker probe,
    remote mkdir or SFTP transfer.  Unresolved symbolic values still compare
    fail closed.
    """
    from .config import (
        ConfigError,
        _derived_default_home_base,
        _layout_paths_overlap_fail_closed,
        _validate_canonical_host_home,
    )

    try:
        deploy_dir = _validate_canonical_host_home(
            deploy_dir, "resolved bundle deploy-dir"
        )
    except ConfigError as exc:
        raise DeploymentLayoutError(str(exc)) from exc
    if deploy_dir == "/":
        raise DeploymentLayoutError(
            "resolved bundle deploy-dir must not be the filesystem root"
        )

    container = target.container
    storage_root = resolved_storage_root
    if storage_root is None and container is not None:
        storage_root = container.storage_root
    state_path: str | None = None
    if storage_root is not None:
        try:
            storage_root = _validate_canonical_host_home(
                storage_root, "resolved container storage-root"
            )
        except ConfigError as exc:
            raise DeploymentLayoutError(str(exc)) from exc
        root_prefix = "" if storage_root == "/" else storage_root
        state_path = f"{root_prefix}/{target.name}/state"
        if _layout_paths_overlap_fail_closed(deploy_dir, state_path):
            raise DeploymentLayoutError(
                f"resolved deploy path {deploy_dir!r} overlaps the state path "
                f"{state_path!r}; keep job state and the deploy directory separate"
            )

    raw_host_home = container.host_home if container is not None else None
    if raw_host_home is not None:
        if resolved_host_home is None:
            if not raw_host_home.startswith("/"):
                raise DeploymentLayoutError(
                    "cannot validate unresolved symbolic container host_home "
                    f"{raw_host_home!r}"
                )
            resolved_host_home = raw_host_home
        try:
            resolved_host_home = _validate_canonical_host_home(
                resolved_host_home, "resolved container host_home"
            )
        except ConfigError as exc:
            raise DeploymentLayoutError(str(exc)) from exc
        if _layout_paths_overlap_fail_closed(deploy_dir, resolved_host_home):
            raise DeploymentLayoutError(
                f"resolved deploy path {deploy_dir!r} overlaps the container "
                f"host_home path {resolved_host_home!r}"
            )
        if state_path is not None and _layout_paths_overlap_fail_closed(
            resolved_host_home, state_path
        ):
            raise DeploymentLayoutError(
                f"resolved container host_home {resolved_host_home!r} overlaps "
                f"the state path {state_path!r}"
            )
        if storage_root is not None and _layout_paths_overlap_fail_closed(
            resolved_host_home, storage_root
        ):
            raise DeploymentLayoutError(
                f"resolved container host_home {resolved_host_home!r} overlaps "
                f"the storage-root path {storage_root!r}"
            )

    home_base = resolved_home_base
    if home_base is None:
        home_base = target.home_base
    if home_base is not None:
        try:
            home_base = _validate_canonical_host_home(
                home_base, "resolved target home_base"
            )
        except ConfigError as exc:
            raise DeploymentLayoutError(str(exc)) from exc
    elif storage_root is not None and storage_root != "/":
        try:
            home_base = _derived_default_home_base(
                storage_root, target=target.name
            )
        except ConfigError:
            home_base = None
    if home_base is not None and _layout_paths_overlap_fail_closed(
        deploy_dir, home_base
    ):
        raise DeploymentLayoutError(
            f"resolved deploy path {deploy_dir!r} overlaps the home_base path "
            f"{home_base!r}"
        )

    base_protected: list[tuple[str, str]] = []
    if state_path is not None:
        base_protected.append(("state", state_path))
    base_protected.append(("deploy", deploy_dir))
    if storage_root is not None:
        base_protected.append(("storage-root", storage_root))
    workspace_root: str | None = None
    if home_base is not None:
        for label, protected_path in base_protected:
            if label == "deploy":
                continue
            if _layout_paths_overlap_fail_closed(home_base, protected_path):
                raise DeploymentLayoutError(
                    f"resolved home_base {home_base!r} overlaps the {label} path "
                    f"{protected_path!r}; keep job state, the storage root and "
                    "the deploy directory outside mounted homes"
                )
        base_prefix = "" if home_base == "/" else home_base
        workspace_root = f"{base_prefix}/{target.name}/workspaces"
        for label, protected_path in base_protected:
            if _layout_paths_overlap_fail_closed(
                workspace_root, protected_path
            ):
                raise DeploymentLayoutError(
                    f"resolved workspace root {workspace_root!r} overlaps the "
                    f"{label} path {protected_path!r}; keep job state, storage, "
                    "the deploy directory and queue trees outside the workspace root"
                )
        if resolved_host_home is not None and _layout_paths_overlap_fail_closed(
            resolved_host_home, workspace_root
        ):
            raise DeploymentLayoutError(
                f"resolved container host_home {resolved_host_home!r} overlaps "
                f"the workspace root {workspace_root!r}; keep mounted homes "
                "outside the workspace root"
            )

    policy = getattr(target, "slurm_policy", None)
    queues = getattr(policy, "queues", None) or {}
    from .slurm_policy import QueueProfile

    for queue_name, queue in sorted(queues.items()):
        if not isinstance(queue, QueueProfile):
            continue
        for environment_name in sorted(queue.environments):
            environment_dir: str | None = None
            if storage_root is not None:
                environment_dir = _join_safe(
                    storage_root,
                    target.name,
                    "queues",
                    queue_name,
                    "environments",
                    environment_name,
                )
                if _layout_paths_overlap_fail_closed(deploy_dir, environment_dir):
                    raise DeploymentLayoutError(
                        f"resolved deploy path {deploy_dir!r} overlaps the "
                        f"environment path {environment_dir!r}"
                    )
                if (
                    resolved_host_home is not None
                    and _layout_paths_overlap_fail_closed(
                        resolved_host_home, environment_dir
                    )
                ):
                    raise DeploymentLayoutError(
                        f"resolved container host_home {resolved_host_home!r} "
                        f"overlaps the environment path {environment_dir!r}; "
                        "keep mounted homes and the environment tree separate"
                    )
            if home_base is not None:
                environment_home = _join_safe(
                    home_base,
                    target.name,
                    "queues",
                    queue_name,
                    "environments",
                    environment_name,
                )
                if _layout_paths_overlap_fail_closed(deploy_dir, environment_home):
                    raise DeploymentLayoutError(
                        f"resolved deploy path {deploy_dir!r} overlaps the "
                        f"environment home path {environment_home!r}"
                    )
                environment_protected: list[tuple[str, str]] = []
                if state_path is not None:
                    environment_protected.append(("state", state_path))
                if environment_dir is not None:
                    environment_protected.append(
                        ("environment", environment_dir)
                    )
                if storage_root is not None:
                    environment_protected.append(
                        ("storage-root", storage_root)
                    )
                for label, protected_path in environment_protected:
                    if _layout_paths_overlap_fail_closed(
                        environment_home, protected_path
                    ):
                        raise DeploymentLayoutError(
                            f"resolved queue {queue_name!r} environment "
                            f"{environment_name!r} home_base "
                            f"{environment_home!r} overlaps the {label} path "
                            f"{protected_path!r}; keep job state, the "
                            "environment and the storage root outside mounted homes"
                        )


async def ensure_deployed(
    conn,
    target: TargetConfig,
    *,
    sftp_factory=None,
    run=None,
    remote_home: str | None = None,
) -> str:
    """Deploy the bundle when needed; return the resolved remote directory.

    ``conn`` is the live route connection.  The SFTP subsystem is the fast path;
    a base64 stream over ``run`` is the fallback.  Marker presence is checked
    first so a repeat connect transfers nothing.

    ``remote_home`` optionally supplies the already-resolved physical remote
    account home so deployment does not run a second HOME probe on the same
    connection (which matters on ``MaxSessions=1`` login routes).
    """
    bundle_cfg = target.bundle
    if bundle_cfg is None:
        return ""
    contents = load_bundle(bundle_cfg.source)
    run = run or _run
    configured_deploy = resolve_deploy_dir(target)

    async def _resolve_root(value: str | None, label: str) -> str | None:
        nonlocal remote_home
        if value is None:
            return None
        if value.startswith("/"):
            return value
        if not _is_home_rooted_remote_path(value):
            raise BundleError(
                f"{label} must be absolute or start with $HOME/~: {value!r}"
            )
        if remote_home is None:
            remote_home = await _read_remote_home(conn, run)
        return _expand_remote_home_path(value, remote_home)

    deploy_dir = await _resolve_root(configured_deploy, "deploy directory")
    container = target.container
    resolved_host_home = await _resolve_root(
        container.host_home if container is not None else None,
        "container host_home",
    )
    resolved_storage_root = await _resolve_root(
        container.storage_root if container is not None else None,
        "container storage-root",
    )
    resolved_home_base = await _resolve_root(
        target.home_base, "target home_base"
    )
    _validate_resolved_deploy_layout(
        target,
        deploy_dir,
        resolved_host_home=resolved_host_home,
        resolved_storage_root=resolved_storage_root,
        resolved_home_base=resolved_home_base,
    )
    marker = marker_name(contents.digest)

    if await _marker_present(conn, deploy_dir, marker, run):
        return deploy_dir
    if not bundle_cfg.auto_deploy:
        log.warning(
            "target %s: bundle auto-deploy disabled and marker absent in %s; "
            "using the existing copy",
            target.name,
            deploy_dir,
        )
        return deploy_dir

    # Create the directory over the exec channel first.  sftp.makedirs() reports
    # a bare "No such file" when it cannot create a component, and asyncssh
    # hides a permission denial on an intermediate component.  mkdir -p gives
    # the real error and makes the SFTP path a no-op when everything exists.
    result = await run(conn, f"mkdir -p {shlex.quote(deploy_dir)}")
    if getattr(result, "exit_status", 1) != 0:
        stderr = (getattr(result, "stderr", b"") or b"").decode(
            errors="replace"
        ).strip()
        raise BundleError(
            f"cannot create deploy dir {deploy_dir!r}: {stderr or 'no stderr'}"
        )

    factory = sftp_factory or _sftp_client
    try:
        await _deploy_sftp(factory, conn, deploy_dir, contents, marker)
    except (asyncssh.Error, OSError, BundleError) as sftp_exc:
        log.warning(
            "target %s: SFTP deploy to %s failed (%s); falling back to base64",
            target.name,
            deploy_dir,
            sftp_exc,
        )
        try:
            await _deploy_shell(conn, deploy_dir, contents, marker, run)
        except (asyncssh.Error, OSError, BundleError) as shell_exc:
            # Keep both causes: the fallback error alone hid the real deploy
            # failure behind a secondary "open failed" on a busy route channel.
            raise BundleError(
                f"bundle deploy to {deploy_dir!r} failed: "
                f"SFTP: {sftp_exc}; base64 fallback: {shell_exc}"
            ) from shell_exc
    log.info("target %s: deployed bundle %s to %s", target.name, bundle_cfg.source, deploy_dir)
    return deploy_dir


async def _run(
    conn,
    command: str,
    timeout: float = 120.0,
    stdin: bytes | None = None,
):
    async def _open():
        kwargs = {"check": False, "encoding": None, "timeout": timeout}
        if stdin is not None:
            kwargs["input"] = stdin
        return await conn.run(command, **kwargs)

    return await with_channel_open_retry(_open)


async def _marker_present(conn, deploy_dir: str, marker: str, run) -> bool:
    path = posixpath.join(deploy_dir, marker)
    result = await run(conn, f"test -f {shlex.quote(path)}")
    return getattr(result, "exit_status", 1) == 0


async def _sftp_lstat_or_none(sftp, path: str):
    try:
        return await sftp.lstat(path)
    except (
        FileNotFoundError,
        asyncssh.SFTPNoSuchFile,
        asyncssh.SFTPNoSuchPath,
    ):
        return None


def _reject_unsafe_sftp_target(path: str, info) -> None:
    if info is None:
        return
    permissions = info.permissions or 0
    if stat_module.S_ISLNK(permissions):
        raise BundleError(f"refusing to deploy through symlink: {path}")
    if stat_module.S_ISDIR(permissions):
        raise BundleError(f"refusing to deploy over directory: {path}")


async def _sftp_rename(sftp, oldpath: str, newpath: str) -> None:
    posix_rename = getattr(sftp, "posix_rename", None)
    if posix_rename is not None:
        try:
            await posix_rename(oldpath, newpath)
            return
        except asyncssh.SFTPOpUnsupported:
            pass
    await sftp.rename(oldpath, newpath)


async def _deploy_sftp(factory, conn, deploy_dir, contents: BundleContents, marker: str) -> None:
    async with factory(conn) as sftp:
        await sftp.makedirs(deploy_dir, exist_ok=True)
        # Invalidate stale markers before replacing any live file so an
        # interrupted deploy cannot leave a marker claiming the mixed files
        # still match an old digest.
        for entry in await sftp.readdir(deploy_dir):
            stale_name = posixpath.basename(entry.filename)
            if stale_name.startswith(MARKER_PREFIX) and stale_name != marker:
                await sftp.remove(posixpath.join(deploy_dir, stale_name))
        for name, data in contents.files:
            path = posixpath.join(deploy_dir, name)
            _reject_unsafe_sftp_target(path, await _sftp_lstat_or_none(sftp, path))
            tmp_path = posixpath.join(
                deploy_dir, f".computemcp-tmp.{secrets.token_hex(8)}"
            )
            try:
                async with sftp.open(tmp_path, "wb") as handle:
                    await handle.write(data)
                await sftp.chmod(tmp_path, 0o700 if name in _EXECUTABLE else 0o600)
                await _sftp_rename(sftp, tmp_path, path)
            except Exception:
                with contextlib.suppress(Exception):
                    await sftp.remove(tmp_path)
                raise
        marker_path = posixpath.join(deploy_dir, marker)
        _reject_unsafe_sftp_target(
            marker_path, await _sftp_lstat_or_none(sftp, marker_path)
        )
        tmp_path = posixpath.join(
            deploy_dir, f".computemcp-tmp.{secrets.token_hex(8)}"
        )
        try:
            async with sftp.open(tmp_path, "wb") as handle:
                await handle.write(contents.digest.encode("ascii"))
            await sftp.chmod(tmp_path, 0o600)
            await _sftp_rename(sftp, tmp_path, marker_path)
        except Exception:
            with contextlib.suppress(Exception):
                await sftp.remove(tmp_path)
            raise


def _result_stderr_text(result, *, limit: int = 512) -> str:
    stderr = getattr(result, "stderr", b"") or b""
    if isinstance(stderr, bytes):
        stderr = stderr.decode("utf-8", errors="replace")
    stderr = stderr.strip()
    if len(stderr) > limit:
        stderr = stderr[:limit] + "..."
    return stderr


def _shell_safe_write_command(target: str, mode: str, body: str) -> str:
    """Build a shell command that writes ``target`` via temp file and rename.

    The target must not be a symlink or directory: a redirect or an ``mv -f``
    onto a directory would otherwise follow the link or move the temp file
    inside the directory and still exit zero.
    """
    path = shlex.quote(target)
    tmp_template = shlex.quote(
        posixpath.join(posixpath.dirname(target), ".computemcp-tmp.XXXXXX")
    )
    reject = (
        f'if [ -L {path} ] || [ -d {path} ]; then '
        f'echo "refusing symlink or directory: " {path} >&2; exit 1; fi'
    )
    return (
        f"{reject}; "
        f"tmp=$(mktemp {tmp_template}) || exit 1; "
        f'trap \'rm -f "$tmp"\' 0 1 2 15; '
        f"{body} || exit 1; "
        f'chmod {mode} "$tmp" || exit 1; '
        f'mv -f "$tmp" {path} || exit 1; '
        f'if [ -L {path} ] || [ -d {path} ] || [ ! -f {path} ]; then '
        f'echo "refusing symlink or directory: " {path} >&2; '
        f'rm -f "$tmp"; exit 1; fi; '
        f"trap - 0 1 2 15"
    )


def _stale_marker_cleanup_command(deploy_dir: str, marker: str) -> str:
    quoted_dir = shlex.quote(deploy_dir)
    marker_path = shlex.quote(posixpath.join(deploy_dir, marker))
    return (
        f"for f in {quoted_dir}/{MARKER_PREFIX}*; do "
        f'if [ -e "$f" ] && [ "$f" != {marker_path} ]; then '
        f'rm -f "$f" || exit 1; fi; done'
    )


async def _deploy_shell(conn, deploy_dir: str, contents: BundleContents, marker: str, run) -> None:
    quoted_dir = shlex.quote(deploy_dir)
    result = await run(conn, f"mkdir -p {quoted_dir}")
    if getattr(result, "exit_status", 1) != 0:
        raise BundleError(f"could not create deploy dir {deploy_dir}")
    # Invalidate stale markers before replacing any live file so an
    # interrupted deploy cannot leave a marker claiming the mixed files
    # still match an old digest.
    result = await run(conn, _stale_marker_cleanup_command(deploy_dir, marker))
    if getattr(result, "exit_status", 1) != 0:
        detail = _result_stderr_text(result)
        message = f"could not remove stale bundle markers in {deploy_dir}"
        if detail:
            message += f": {detail}"
        raise BundleError(message)
    for name, data in contents.files:
        # Stream the base64 payload over stdin instead of embedding it in the
        # command line: a shipped helper exceeds Linux MAX_ARG_STRLEN
        # (131072 bytes) once base64-encoded.  Decode into a same-directory
        # temp file and publish with an atomic rename; the trap removes the
        # temp file if any step fails or is interrupted.
        payload = base64.b64encode(data) + b"\n"
        target = posixpath.join(deploy_dir, name)
        mode = "700" if name in _EXECUTABLE else "600"
        command = _shell_safe_write_command(
            target, mode, 'base64 -d > "$tmp"'
        )
        result = await run(conn, command, stdin=payload)
        if getattr(result, "exit_status", 1) != 0:
            detail = _result_stderr_text(result)
            message = f"could not write {name} to {deploy_dir}"
            if detail:
                message += f": {detail}"
            raise BundleError(message)
    marker_target = posixpath.join(deploy_dir, marker)
    marker_command = _shell_safe_write_command(
        marker_target,
        "600",
        f"printf %s {shlex.quote(contents.digest)} > \"$tmp\"",
    )
    result = await run(conn, marker_command)
    if getattr(result, "exit_status", 1) != 0:
        detail = _result_stderr_text(result)
        message = f"could not write bundle marker in {deploy_dir}"
        if detail:
            message += f": {detail}"
        raise BundleError(message)


# ---------------------------------------------------------------------------
# Frozen typed transport contract (helper protocol 1)
# ---------------------------------------------------------------------------

_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
_IDENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")
_JOB_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
_USER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.+-]{0,63}\Z")
_SCHEDULER_ID_RE = re.compile(r"^[0-9]{1,20}\Z")
_PLAN_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{8,128}\Z")
_DATA_ID_RE = re.compile(r"^data_[A-Za-z0-9_-]{16,64}\Z")
_DATA_GRANT_ID_RE = re.compile(r"^dgrant_[A-Za-z0-9_-]{16,64}\Z")
_DATA_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}\Z")
_DATA_MAX_HANDLES = 32
_DATA_MAX_REVISION = 2**31 - 1
_DATA_NONCE_MAX = 256
_DATA_TARGET_MAX = 256
_DATA_REASON_MAX = 128
_DATA_PATH_MAX_BYTES = 1024
INSPECT_KINDS = frozenset(
    {
        "partitions",
        "jobs",
        "accounting",
        "diagnose",
        "discover_partitions",
        "own_associations",
        "nodes",
    }
)
INSPECT_OPERATIONS = frozenset(TYPED_HELPER_OPERATIONS)
RESPONSE_STATUSES = frozenset(
    {
        "ok",
        "rejected",
        "inconclusive",
        "unsupported",
        "timeout",
        "truncated",
        "unavailable",
    }
)
#: Additive keys the shared F1 fake helper echoes; the shipped helper returns
#: only the RemoteResult fields plus ``sacct_field_variant`` on accounting ok.
_TOLERATED_RESPONSE_EXTRAS = frozenset({"protocol", "request_id", "op"})


@dataclass(frozen=True)
class InspectFilters:
    partition: str | None = None
    queue: str | None = None
    managed_job_id: str | None = None
    scheduler_id: str | None = None
    # Additive protocol-1 filter: scope federated accounting to one cluster
    # (helper omits --local when set).  None keeps the local/default scope.
    cluster: str | None = None


@dataclass(frozen=True)
class InspectRequest:
    request_id: str
    op: str = "INSPECT"
    kind: str = "partitions"
    filters: InspectFilters = field(default_factory=InspectFilters)
    timeout_s: int = DEFAULT_INSPECT_TIMEOUT_S
    max_output_bytes: int = DEFAULT_MAX_OUTPUT_BYTES


@dataclass(frozen=True)
class TestConstraints:
    __test__ = False
    account: str | None
    partition: str
    qos: str | None
    time_minutes: int
    nodes: int
    gpus_per_node: int
    cpus_per_node: int
    mem_mib_per_node: int
    # Additive protocol-1 site-default authorization bits.  When True the
    # corresponding named field must be None and the rendered sbatch argv must
    # omit --account/--qos; the helper never fabricates or adds a value.
    use_site_account: bool = False
    use_site_qos: bool = False
    constraint: str | None = None
    exclude: str | None = None
    nodelist: str | None = None
    srun_constraint: str | None = None


@dataclass(frozen=True)
class TestOnlyRequest:
    __test__ = False
    request_id: str
    op: str = "TEST_ONLY"
    plan_digest: str = ""
    renderer_revision: str = ""
    sbatch_argv: tuple[str, ...] = ()
    sbatch_script: bytes | str = b""
    constraints: TestConstraints | Mapping[str, object] | None = None
    # Bounded submit-carrier subset carrying only COMPUTEMCP_SRUN_ARGS so the
    # helper can verify operator srun placement against the same constraints.
    settings: Mapping[str, str] | None = None


@dataclass(frozen=True)
class LifecycleRequest:
    request_id: str
    op: str
    plan_digest: str | None = None
    managed_job_id: str | None = None
    scheduler_id: str | None = None
    rounded_walltime_minutes: int | None = None
    # Additive SUBMIT fields (helper protocol 1 schema).  The optional
    # renderer_revision/constraints fields let callers carry the rendered plan
    # context for local validation; the v1 helper rejects them as unknown
    # fields on the wire, so the client validates them locally and transmits
    # only the helper-accepted keys.
    sbatch_argv: tuple[str, ...] | list[str] | None = None
    sbatch_script: bytes | str | None = None
    renderer_revision: str | None = None
    constraints: TestConstraints | Mapping[str, object] | None = None
    # Additive managed lifecycle fields.
    settings: Mapping[str, str] | None = None
    settings_path: str | None = None
    timeout_s: int | None = None
    # Additive capability-gated known-ID binding fields (OBSERVE/CANCEL).
    partition: str | None = None
    cluster: str | None = None
    site_user: str | None = None
    # Additive OBSERVE binding-recovery lookback (seconds); omitted when the
    # operator keeps the historical one-day default.
    accounting_lookback_seconds: int | None = None
    # Additive headless log read request on OBSERVE (bounded tail of Slurm
    # stdout/stderr and result.json from the protected job state directory).
    include_logs: bool = False
    # Additive OBSERVE request to project a pending data-activation request
    # from the protected job state directory (requires settings_path).
    include_data_activation: bool = False
    # Additive SUBMIT structured data-mount plan (only with data_mounts_v1).
    data_mounts: Mapping[str, object] | None = None
    # Additive read-only retrieval request fields on OBSERVE (job_artifacts_v1):
    # log paging, artifact list/read, and the record data-plan digest binding.
    log_offset: int | None = None
    log_limit: int | None = None
    artifact_op: str | None = None
    artifact_mount: str | None = None
    artifact_path: str | None = None
    artifact_recursive: bool | None = None
    artifact_cursor: str | None = None
    artifact_entry_limit: int | None = None
    artifact_offset: int | None = None
    artifact_byte_limit: int | None = None
    artifact_version: str | None = None
    expected_data_plan_digest: str | None = None


@dataclass(frozen=True)
class DataProbeRequest:
    """Typed DATA_PROBE request (route/login-node directory probe)."""

    request_id: str
    target_path: str = ""
    op: str = "DATA_PROBE"


@dataclass(frozen=True)
class DataCreateSourceRequest:
    """Typed DATA_CREATE_SOURCE request (single-level source directory)."""

    request_id: str
    target_path: str = ""
    expected_parent: str = ""
    op: str = "DATA_CREATE_SOURCE"


@dataclass(frozen=True)
class DataActivateRequest:
    """Typed DATA_ACTIVATE request (one-use startup activation decision)."""

    request_id: str
    job_id: str = ""
    deployment_generation: int = 0
    nonce: str = ""
    plan_digest: str = ""
    allowed: bool = False
    reason_code: str | None = None
    issued_at: float = 0.0
    expires_at: float = 0.0
    settings_path: str = ""
    op: str = "DATA_ACTIVATE"


@dataclass(frozen=True)
class RemoteResult:
    status: str
    code: str = ""
    records: tuple[Mapping[str, object], ...] = ()
    observed_at: str | None = None
    parser_version: str = ""
    remote_cost: int = 0
    warnings: tuple[str, ...] = ()
    sacct_field_variant: str | None = None

    def to_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "status": self.status,
            "code": self.code,
            "records": [dict(record) for record in self.records],
            "observed_at": self.observed_at,
            "parser_version": self.parser_version,
            "remote_cost": int(self.remote_cost),
        }
        if self.warnings:
            payload["warnings"] = list(self.warnings)
        if self.sacct_field_variant is not None:
            payload["sacct_field_variant"] = self.sacct_field_variant
        return payload


@dataclass(frozen=True)
class CapabilitySet:
    """Transport/helper capabilities for one target (no policy visibility)."""

    target: str = ""
    operations: frozenset[str] = field(default_factory=frozenset)
    inspect_kinds: frozenset[str] = field(default_factory=frozenset)
    helper_protocol: int = HELPER_PROTOCOL_VERSION
    min_helper_protocol: int = HELPER_PROTOCOL_VERSION
    renderer_revision: str = ""
    parser_version: str = ""
    bundle_revision: int | str = ""
    bundle_digest: str | None = None
    available: bool = True
    reason: str | None = None
    protocol: int = HELPER_PROTOCOL_VERSION
    mux_protocol: int | None = None
    helper: str = SLURM_OPS_HELPER
    environment_support: bool = False
    job_name_binding_v1: bool = False
    stdout_stderr_separated: bool = False
    test_only_estimate: bool = False
    build_manifest_v2: bool = False
    headless_jobs_v1: bool = False
    target_workspace_v1: bool = False
    data_mounts_v1: bool = False
    job_artifacts_v1: bool = False
    data_source_create_v1: bool = False
    placement_overrides_v1: bool = False
    test_only_placement_verify_v1: bool = False
    derived_clean_v1: bool = False
    parser_versions: Mapping[str, str] = field(default_factory=dict)

    @property
    def inspect_operations(self) -> frozenset[str]:
        return self.inspect_kinds

    @property
    def capabilities(self) -> frozenset[str]:
        return self.operations

    @property
    def supported(self) -> bool:
        return bool(self.available and self.operations)

    def to_dict(self) -> dict[str, object]:
        return {
            "target": self.target,
            "operations": sorted(self.operations),
            "inspect_kinds": sorted(self.inspect_kinds),
            "helper_protocol": self.helper_protocol,
            "min_helper_protocol": self.min_helper_protocol,
            "renderer_revision": self.renderer_revision,
            "parser_version": self.parser_version,
            "bundle_revision": self.bundle_revision,
            "bundle_digest": self.bundle_digest,
            "available": self.available,
            "reason": self.reason,
            "protocol": self.protocol,
            "mux_protocol": self.mux_protocol,
            "helper": self.helper,
            "environment_support": self.environment_support,
            "job_name_binding_v1": self.job_name_binding_v1,
            "stdout_stderr_separated": self.stdout_stderr_separated,
            "test_only_estimate": self.test_only_estimate,
            "build_manifest_v2": self.build_manifest_v2,
            "headless_jobs_v1": self.headless_jobs_v1,
            "target_workspace_v1": self.target_workspace_v1,
            "data_mounts_v1": self.data_mounts_v1,
            "job_artifacts_v1": self.job_artifacts_v1,
            "data_source_create_v1": self.data_source_create_v1,
            "placement_overrides_v1": self.placement_overrides_v1,
            "test_only_placement_verify_v1": self.test_only_placement_verify_v1,
            "derived_clean_v1": self.derived_clean_v1,
            "parser_versions": {
                str(key): str(value)
                for key, value in sorted(self.parser_versions.items())
            },
        }

    def __await__(self):
        # Convenience: ``await client.capabilities(target)`` and a synchronous
        # read both work; the view does no network I/O.
        if False:  # pragma: no cover - generator marker
            yield None
        return self


class _RequestRejected(Exception):
    def __init__(self, code: str, status: str = "rejected") -> None:
        super().__init__(code)
        self.code = code
        self.status = status


def _reject(code: str, *, status: str = "rejected") -> RemoteResult:
    return RemoteResult(
        status=status,
        code=code,
        records=(),
        observed_at=None,
        parser_version="transport",
        remote_cost=0,
    )


def _validate_optional_ident(
    value: object, pattern: re.Pattern[str], code: str
) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not pattern.match(value):
        raise _RequestRejected(code)
    return value


def _script_bytes_from_value(value: object, *, strict_base64_str: bool) -> bytes:
    if isinstance(value, (bytes, bytearray, memoryview)):
        raw = bytes(value)
    elif isinstance(value, str):
        if strict_base64_str:
            if len(value) > MAX_SCRIPT_BYTES * 2:
                raise _RequestRejected("invalid_sbatch_script")
            try:
                raw = base64.b64decode(
                    value.encode("ascii"), validate=True
                )
            except (UnicodeEncodeError, ValueError, binascii.Error):
                raise _RequestRejected("invalid_sbatch_script") from None
        else:
            raw = value.encode("utf-8")
    else:
        raise _RequestRejected("invalid_sbatch_script")
    if not raw or len(raw) > MAX_SCRIPT_BYTES or b"\x00" in raw:
        raise _RequestRejected("invalid_sbatch_script")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        raise _RequestRejected("invalid_sbatch_script") from None
    for line in text.splitlines():
        stripped = line.lstrip(" \t").upper()
        if (
            stripped.startswith("#SBATCH")
            or stripped.startswith("#PBS")
            or stripped.startswith("#BSUB")
        ):
            raise _RequestRejected("prohibited_script_directive")
    return raw


def _encode_script(value: object, *, strict_base64_str: bool = False) -> str:
    raw = _script_bytes_from_value(value, strict_base64_str=strict_base64_str)
    return base64.b64encode(raw).decode("ascii")


def _argv_list(value: object) -> list[str]:
    if isinstance(value, (tuple, list)):
        argv = list(value)
    else:
        raise _RequestRejected("invalid_sbatch_argv")
    if not argv:
        raise _RequestRejected("invalid_sbatch_argv")
    for arg in argv:
        if not isinstance(arg, str) or not arg:
            raise _RequestRejected("invalid_sbatch_argv")
        if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in arg):
            raise _RequestRejected("invalid_sbatch_argv")
        if not arg.startswith("--") or len(arg) <= 2:
            raise _RequestRejected("forbidden_option")
    return argv


def _constraints_dict(value: object) -> dict[str, object]:
    if isinstance(value, TestConstraints):
        raw = {
            "account": value.account,
            "partition": value.partition,
            "qos": value.qos,
            "time_minutes": value.time_minutes,
            "nodes": value.nodes,
            "gpus_per_node": value.gpus_per_node,
            "cpus_per_node": value.cpus_per_node,
            "mem_mib_per_node": value.mem_mib_per_node,
            "use_site_account": value.use_site_account,
            "use_site_qos": value.use_site_qos,
            "constraint": value.constraint,
            "exclude": value.exclude,
            "nodelist": value.nodelist,
            "srun_constraint": value.srun_constraint,
        }
    elif isinstance(value, Mapping):
        raw = dict(value)
    else:
        raise _RequestRejected("invalid_constraints")
    required = {
        "account",
        "partition",
        "qos",
        "time_minutes",
        "nodes",
        "gpus_per_node",
        "cpus_per_node",
        "mem_mib_per_node",
    }
    optional = {
        "use_site_account",
        "use_site_qos",
        "constraint",
        "exclude",
        "nodelist",
        "srun_constraint",
    }
    keys = set(raw)
    if not required.issubset(keys) or not keys.issubset(required | optional):
        raise _RequestRejected("invalid_constraints")
    use_site_account = raw.get("use_site_account", False)
    use_site_qos = raw.get("use_site_qos", False)
    if not isinstance(use_site_account, bool) or not isinstance(
        use_site_qos, bool
    ):
        raise _RequestRejected("invalid_constraints")
    account = raw["account"]
    partition = raw["partition"]
    if use_site_account:
        if account is not None:
            raise _RequestRejected("invalid_constraints")
    elif not isinstance(account, str) or not _IDENT_RE.match(account):
        raise _RequestRejected("invalid_constraints")
    if not isinstance(partition, str) or not _IDENT_RE.match(partition):
        raise _RequestRejected("invalid_constraints")
    qos = raw["qos"]
    if use_site_qos:
        if qos is not None:
            raise _RequestRejected("invalid_constraints")
    elif qos is not None and (
        not isinstance(qos, str) or not _IDENT_RE.match(qos)
    ):
        # qos=null remains the frozen "no --qos option" encoding.
        raise _RequestRejected("invalid_constraints")
    bounds = {
        "time_minutes": (1, 525600),
        "nodes": (1, 100000),
        "gpus_per_node": (0, 100000),
        "cpus_per_node": (1, 1000000),
        "mem_mib_per_node": (1, 1000000000000),
    }
    placement_values: dict[str, str | None] = {}
    placement_fields = placement_module.PLACEMENT_OVERRIDE_KEYS + (
        "srun_constraint",
    )
    for placement_key in placement_fields:
        placement_value = raw.get(placement_key)
        if placement_value is not None:
            if not isinstance(placement_value, str):
                raise _RequestRejected("invalid_constraints")
            try:
                if placement_key in ("constraint", "srun_constraint"):
                    placement_module.validate_rendered_constraint(
                        placement_value, field=placement_key
                    )
                else:
                    placement_module.validate_rendered_hostlist(
                        placement_value, field=placement_key
                    )
            except placement_module.PlacementError:
                raise _RequestRejected("invalid_constraints") from None
        placement_values[placement_key] = placement_value
    result: dict[str, object] = {
        "account": account,
        "partition": partition,
        "qos": qos,
        "use_site_account": use_site_account,
        "use_site_qos": use_site_qos,
    }
    for placement_key in placement_fields:
        value = placement_values[placement_key]
        if value is not None:
            result[placement_key] = value
    for key, (minimum, maximum) in bounds.items():
        number = raw[key]
        if (
            isinstance(number, bool)
            or not isinstance(number, int)
            or not minimum <= number <= maximum
        ):
            raise _RequestRejected("invalid_constraints")
        result[key] = number
    return result


def _validate_plan_digest(value: object, *, required: bool) -> str | None:
    if value is None:
        if required:
            raise _RequestRejected("missing_plan_digest")
        return None
    if not isinstance(value, str) or not _PLAN_DIGEST_RE.match(value):
        raise _RequestRejected("invalid_plan_digest")
    return value


def _build_inspect_payload(
    request: "InspectRequest", manifest: BundleManifest
) -> dict[str, object]:
    if not isinstance(request.request_id, str) or not _REQUEST_ID_RE.match(
        request.request_id
    ):
        raise _RequestRejected("invalid_request_id")
    if request.op != "INSPECT":
        raise _RequestRejected("unsupported_operation", status="unsupported")
    allowed_kinds = frozenset(manifest.inspect_kinds)
    if not allowed_kinds:
        # An explicitly empty advertised list fails closed rather than
        # falling back to the generic parser vocabulary.
        raise _RequestRejected("unsupported_capability", status="unavailable")
    if not isinstance(request.kind, str) or request.kind not in allowed_kinds:
        raise _RequestRejected("unsupported_kind", status="unsupported")
    filters = request.filters
    if isinstance(filters, Mapping):
        filters = InspectFilters(
            partition=filters.get("partition"),
            queue=filters.get("queue"),
            managed_job_id=filters.get("managed_job_id"),
            scheduler_id=filters.get("scheduler_id"),
            cluster=filters.get("cluster"),
        )
    if not isinstance(filters, InspectFilters):
        raise _RequestRejected("invalid_filters")
    partition = _validate_optional_ident(
        filters.partition, _IDENT_RE, "invalid_partition"
    )
    queue = _validate_optional_ident(
        filters.queue, _IDENT_RE, "invalid_queue"
    )
    managed_job_id = _validate_optional_ident(
        filters.managed_job_id, _JOB_ID_RE, "invalid_managed_job_id"
    )
    scheduler_id = _validate_optional_ident(
        filters.scheduler_id, _SCHEDULER_ID_RE, "invalid_scheduler_id"
    )
    cluster = _validate_optional_ident(
        filters.cluster, _IDENT_RE, "invalid_cluster"
    )
    if queue is not None and partition is None:
        raise _RequestRejected("partition_required")
    if (
        isinstance(request.timeout_s, bool)
        or not isinstance(request.timeout_s, int)
        or not 1 <= request.timeout_s <= 120
    ):
        raise _RequestRejected("invalid_timeout")
    if (
        isinstance(request.max_output_bytes, bool)
        or not isinstance(request.max_output_bytes, int)
        or not 1 <= request.max_output_bytes <= 1048576
    ):
        raise _RequestRejected("invalid_max_output_bytes")
    if request.kind == "accounting" and (
        managed_job_id is None or scheduler_id is None
    ):
        raise _RequestRejected("missing_required_filter")
    if request.kind == "diagnose" and scheduler_id is None:
        raise _RequestRejected("missing_required_filter")
    wire_filters: dict[str, object] = {
        "partition": partition,
        "queue": queue,
        "managed_job_id": managed_job_id,
        "scheduler_id": scheduler_id,
        "cluster": cluster,
    }
    return {
        "protocol_version": HELPER_PROTOCOL_VERSION,
        "request_id": request.request_id,
        "op": "INSPECT",
        "kind": request.kind,
        "filters": wire_filters,
        "timeout_s": request.timeout_s,
        "max_output_bytes": request.max_output_bytes,
    }


def _test_only_srun_settings(value: object) -> dict[str, str]:
    """Validate the bounded TEST_ONLY srun-args carrier.

    Reuses the submit managed-settings bounds and format, but accepts only
    the single ``COMPUTEMCP_SRUN_ARGS`` key.
    """
    parsed = _managed_settings_dict_bundle(value)
    if set(parsed) != {"COMPUTEMCP_SRUN_ARGS"}:
        raise _RequestRejected("invalid_settings")
    return parsed


def _build_test_only_payload(
    request: "TestOnlyRequest", manifest: BundleManifest
) -> dict[str, object]:
    if not isinstance(request.request_id, str) or not _REQUEST_ID_RE.match(
        request.request_id
    ):
        raise _RequestRejected("invalid_request_id")
    if request.op != "TEST_ONLY":
        raise _RequestRejected("unsupported_operation", status="unsupported")
    if not manifest.test_only_placement_verify_v1:
        raise _RequestRejected("unsupported_capability", status="unsupported")
    plan_digest = _validate_plan_digest(request.plan_digest, required=True)
    renderer_revision = request.renderer_revision
    if not isinstance(renderer_revision, str) or not renderer_revision:
        raise _RequestRejected("invalid_renderer_revision")
    if renderer_revision != manifest.renderer_revision:
        raise _RequestRejected("renderer_revision_mismatch")
    constraints = _constraints_dict(request.constraints)
    if any(
        constraints.get(key) is not None
        for key in placement_module.PLACEMENT_OVERRIDE_KEYS
        + ("srun_constraint",)
    ) and not manifest.placement_overrides_v1:
        raise _RequestRejected("unsupported_capability", status="unsupported")
    settings = _test_only_srun_settings(request.settings)
    argv = _argv_list(request.sbatch_argv)
    # Mandatory test-only token is checked before any remote call; a missing
    # flag is never upgraded to a submit.
    if "--test-only" not in argv:
        raise _RequestRejected("test_only_required")
    script = _encode_script(request.sbatch_script, strict_base64_str=False)
    return {
        "protocol_version": HELPER_PROTOCOL_VERSION,
        "request_id": request.request_id,
        "op": "TEST_ONLY",
        "plan_digest": plan_digest,
        "renderer_revision": renderer_revision,
        "sbatch_argv": argv,
        "sbatch_script": script,
        "constraints": constraints,
        "settings": settings,
    }


_MANAGED_SETTINGS_KEY_RE = re.compile(r"^COMPUTEMCP_[A-Z0-9_]{1,64}$")
_MANAGED_SETTINGS_MULTILINE = frozenset(
    {
        "COMPUTEMCP_SBATCH_ARGS",
        "COMPUTEMCP_SRUN_ARGS",
        "COMPUTEMCP_PROVISION_ENV",
        "COMPUTEMCP_COMPUTE_PROVISION_ENV",
    }
)
_MANAGED_PATH_RE = re.compile(r"^/[A-Za-z0-9._/@+=-]*$")
_LIFECYCLE_MAX_TIMEOUT = 7200
_ACCOUNTING_LOOKBACK_MAX = 30 * 24 * 60 * 60


def _validate_managed_path_bundle(value: object, code: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 1024:
        raise _RequestRejected(code)
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise _RequestRejected(code)
    if not value.startswith("/") or not _MANAGED_PATH_RE.match(value):
        raise _RequestRejected(code)
    if value.endswith("/") or "//" in value:
        raise _RequestRejected(code)
    if any(part in ("", ".", "..") for part in value.split("/")[1:]):
        raise _RequestRejected(code)
    return value


def _managed_settings_dict_bundle(value: object) -> dict[str, str]:
    if not isinstance(value, Mapping) or not value:
        raise _RequestRejected("invalid_settings")
    result: dict[str, str] = {}
    total = 0
    for key, item in value.items():
        if (
            not isinstance(key, str)
            or not _MANAGED_SETTINGS_KEY_RE.match(key)
            or key not in MANAGED_SETTINGS_ALLOWED_KEYS
        ):
            raise _RequestRejected("invalid_settings")
        if not isinstance(item, str):
            raise _RequestRejected("invalid_settings")
        if "\x00" in item or "\r" in item:
            raise _RequestRejected("invalid_settings")
        if "\n" in item and key not in _MANAGED_SETTINGS_MULTILINE:
            raise _RequestRejected("invalid_settings")
        if len(item) > 32768:
            raise _RequestRejected("request_too_large")
        total += len(key) + len(item)
        result[key] = item
    if total > 48000:
        raise _RequestRejected("request_too_large")
    return result


def _validate_managed_binding_fields(
    *,
    settings: object,
    settings_path: object,
    managed_job_id: str | None,
) -> tuple[dict[str, str], str]:
    parsed = _managed_settings_dict_bundle(settings)
    path = _validate_managed_path_bundle(
        settings_path, "invalid_settings_path"
    )
    if managed_job_id is None:
        raise _RequestRejected("missing_managed_job_id")
    if parsed.get("COMPUTEMCP_JOB_ID") != managed_job_id:
        raise _RequestRejected("settings_path_mismatch")
    state_dir = parsed.get("COMPUTEMCP_STATE_DIR")
    system = parsed.get("COMPUTEMCP_SYSTEM")
    if state_dir is None or system is None:
        raise _RequestRejected("invalid_settings")
    _validate_managed_path_bundle(state_dir, "invalid_settings")
    if not re.match(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$", system) or system in (
        ".",
        "..",
    ):
        raise _RequestRejected("invalid_settings")
    expected = f"{state_dir}/srun-{system}.settings"
    if path != expected:
        raise _RequestRejected("settings_path_mismatch")
    storage_root = parsed.get("COMPUTEMCP_STORAGE_ROOT")
    if storage_root is not None:
        _validate_managed_path_bundle(storage_root, "invalid_settings")
        if state_dir != f"{storage_root}/{system}/state/jobs/{managed_job_id}":
            raise _RequestRejected("settings_path_mismatch")
    generation = parsed.get("COMPUTEMCP_DEPLOYMENT_GENERATION")
    if generation is not None and not re.match(r"^[0-9]{1,12}\Z", generation):
        raise _RequestRejected("invalid_settings")
    activation_timeout = parsed.get("COMPUTEMCP_DATA_ACTIVATION_TIMEOUT")
    if activation_timeout is not None:
        if not re.match(r"^[0-9]{1,5}\Z", activation_timeout):
            raise _RequestRejected("invalid_settings")
        if not 1 <= int(activation_timeout) <= 3600:
            raise _RequestRejected("invalid_settings")
    writable_wait = parsed.get("COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS")
    if writable_wait is not None:
        if not re.match(r"^[0-9]+(?:\.[0-9]+)?\Z", writable_wait):
            raise _RequestRejected("invalid_settings")
        try:
            wait_seconds = float(writable_wait)
        except ValueError:
            raise _RequestRejected("invalid_settings")
        if wait_seconds < 0 or wait_seconds > 86400:
            raise _RequestRejected("invalid_settings")
    prepared_sandbox = parsed.get(PREPARED_SANDBOX_SETTINGS_KEY)
    if prepared_sandbox is not None and prepared_sandbox not in ("0", "1"):
        raise _RequestRejected("invalid_settings")
    _validate_v2_settings_dict(parsed)
    return parsed, path


def _validate_lifecycle_timeout(value: object) -> int | None:
    if value is None:
        return None
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or not 1 <= value <= _LIFECYCLE_MAX_TIMEOUT
    ):
        raise _RequestRejected("invalid_timeout")
    return value


def _validate_accounting_lookback(value: object) -> int | None:
    if value is None:
        return None
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or not 1 <= value <= _ACCOUNTING_LOOKBACK_MAX
    ):
        raise _RequestRejected("invalid_accounting_lookback")
    return value


def _argv_option_values(argv: list[str], name: str) -> list[str | None]:
    found: list[str | None] = []
    for arg in argv:
        body = arg[2:] if arg.startswith("--") else ""
        if not body:
            continue
        if "=" in body:
            opt, value = body.split("=", 1)
            if opt == name:
                found.append(value)
        elif body == name:
            found.append(None)
    return found


def _data_text_control_free(value: object, max_length: int) -> bool:
    if not isinstance(value, str) or not value or len(value) > max_length:
        return False
    for ch in value:
        if ord(ch) < 0x20 or ord(ch) == 0x7F:
            return False
        if unicodedata.category(ch) == "Cc":
            return False
    return True


def _validate_data_path_bundle(value: object, code: str) -> str:
    if not isinstance(value, str) or not value:
        raise _RequestRejected(code)
    if value[0] == "-" or value[0].isspace():
        raise _RequestRejected(code)
    if len(value) > _DATA_PATH_MAX_BYTES * 4:
        raise _RequestRejected(code)
    for ch in value:
        if ord(ch) < 0x20 or ord(ch) == 0x7F or unicodedata.category(ch) == "Cc":
            raise _RequestRejected(code)
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError:
        raise _RequestRejected(code) from None
    if len(encoded) > _DATA_PATH_MAX_BYTES:
        raise _RequestRejected(code)
    if not value.startswith("/"):
        raise _RequestRejected(code)
    if "//" in value:
        raise _RequestRejected(code)
    if "," in value or ":" in value:
        raise _RequestRejected(code)
    if value == "/":
        raise _RequestRejected(code)
    if value.endswith("/"):
        value = value[:-1]
    if "//" in value:
        raise _RequestRejected(code)
    components = value[1:].split("/")
    if any(part in ("", ".", "..") for part in components):
        raise _RequestRejected(code)
    return value


def _validate_data_identifier_bundle(
    value: object, pattern: re.Pattern[str], code: str
) -> str:
    if not isinstance(value, str) or not pattern.match(value):
        raise _RequestRejected(code)
    return value


def _data_plan_digest_bundle(
    *,
    handles: Sequence[str],
    mounts: Sequence[Mapping[str, object]],
    shared: bool,
    audience: Sequence[str],
) -> str:
    """Canonical mount-plan digest matching schemas.data/helper formula."""
    mount_payloads: list[dict[str, object]] = []
    for mount in mounts:
        if shared:
            entry = {
                "handle": mount["handle"],
                "native_path": mount["native_path"],
                "mount_path": mount["mount_path"],
                "access": mount["access"],
                "resource_revision": mount["resource_revision"],
            }
        else:
            entry = {
                "handle": mount["handle"],
                "grant_id": mount["grant_id"],
                "native_path": mount["native_path"],
                "mount_path": mount["mount_path"],
                "access": mount["access"],
                "resource_revision": mount["resource_revision"],
                "grant_revision": mount["grant_revision"],
            }
        mount_payloads.append(entry)
    payload = {
        "handles": list(handles),
        "mounts": mount_payloads,
        "shared": bool(shared),
        "audience": list(audience),
    }
    canonical = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")
    return "sha256:" + hashlib.sha256(canonical).hexdigest()


def _validate_data_mounts_bundle(value: object) -> dict[str, object]:
    """Validate the bounded structured SUBMIT ``data_mounts`` object.

    Canonical SUBMIT payloads carry ``handles`` and ``audience`` alongside the
    helper's core fields.  Legacy 3-field private payloads remain accepted and
    are normalized to the canonical 5-field form before serialization.
    """
    if not isinstance(value, Mapping):
        raise _RequestRejected("invalid_data_mounts")
    keys = set(value)
    allowed = {"plan_digest", "shared", "mounts", "handles", "audience"}
    if keys - allowed:
        raise _RequestRejected("unknown_field")
    if not {"plan_digest", "shared", "mounts"} <= keys:
        raise _RequestRejected("invalid_data_mounts")
    plan_digest = value.get("plan_digest")
    if not isinstance(plan_digest, str) or not _DATA_DIGEST_RE.match(
        plan_digest
    ):
        raise _RequestRejected("invalid_data_mounts")
    shared = value.get("shared")
    if type(shared) is not bool:
        raise _RequestRejected("invalid_data_mounts")
    raw_mounts = value.get("mounts")
    if not isinstance(raw_mounts, (list, tuple)):
        raise _RequestRejected("invalid_data_mounts")
    if not 1 <= len(raw_mounts) <= _DATA_MAX_HANDLES:
        raise _RequestRejected("invalid_data_mounts")
    mounts: list[dict[str, object]] = []
    previous_handle: str | None = None
    destinations: list[str] = []
    mount_keys = {
        "handle",
        "grant_id",
        "native_path",
        "mount_path",
        "access",
        "resource_revision",
        "grant_revision",
    }
    for item in raw_mounts:
        if not isinstance(item, Mapping):
            raise _RequestRejected("invalid_data_mounts")
        item_keys = set(item)
        if item_keys - mount_keys:
            raise _RequestRejected("unknown_field")
        if item_keys != mount_keys:
            raise _RequestRejected("invalid_data_mounts")
        handle = _validate_data_identifier_bundle(
            item.get("handle"), _DATA_ID_RE, "invalid_data_mounts"
        )
        grant_id = _validate_data_identifier_bundle(
            item.get("grant_id"), _DATA_GRANT_ID_RE, "invalid_data_mounts"
        )
        if previous_handle is not None and handle <= previous_handle:
            raise _RequestRejected("invalid_data_mounts")
        previous_handle = handle
        native_path = _validate_data_path_bundle(
            item.get("native_path"), "invalid_data_mounts"
        )
        mount_path = _validate_data_path_bundle(
            item.get("mount_path"), "invalid_data_mounts"
        )
        for existing in destinations:
            if (
                mount_path == existing
                or mount_path.startswith(existing + "/")
                or existing.startswith(mount_path + "/")
            ):
                raise _RequestRejected("invalid_data_mounts")
        destinations.append(mount_path)
        access = item.get("access")
        if access not in ("ro", "rw"):
            raise _RequestRejected("invalid_data_mounts")
        resource_revision = item.get("resource_revision")
        grant_revision = item.get("grant_revision")
        for revision in (resource_revision, grant_revision):
            if (
                isinstance(revision, bool)
                or not isinstance(revision, int)
                or not 1 <= revision <= _DATA_MAX_REVISION
            ):
                raise _RequestRejected("invalid_data_mounts")
        mounts.append(
            {
                "handle": handle,
                "grant_id": grant_id,
                "native_path": native_path,
                "mount_path": mount_path,
                "access": access,
                "resource_revision": resource_revision,
                "grant_revision": grant_revision,
            }
        )
    derived_handles = [str(item["handle"]) for item in mounts]
    if "handles" in value:
        declared_handles = value.get("handles")
        if (
            not isinstance(declared_handles, list)
            or any(not isinstance(item, str) for item in declared_handles)
            or declared_handles != derived_handles
        ):
            raise _RequestRejected("invalid_data_mounts")
        handles = declared_handles
    else:
        handles = derived_handles
    if "audience" in value:
        raw_audience = value.get("audience")
        if (
            not isinstance(raw_audience, list)
            or any(
                not isinstance(item, str) or not item or len(item) > 256
                for item in raw_audience
            )
            or raw_audience != sorted(raw_audience)
            or len(set(raw_audience)) != len(raw_audience)
        ):
            raise _RequestRejected("invalid_data_mounts")
        audience = raw_audience
    else:
        audience = []
    if not shared and audience:
        raise _RequestRejected("invalid_data_mounts")
    expected_digest = _data_plan_digest_bundle(
        handles=handles,
        mounts=mounts,
        shared=shared,
        audience=audience,
    )
    if plan_digest != expected_digest:
        raise _RequestRejected("invalid_data_mounts")
    return {
        "plan_digest": plan_digest,
        "shared": shared,
        "handles": list(handles),
        "audience": list(audience),
        "mounts": mounts,
    }


def _validate_job_state_settings_path_bundle(
    value: object, job_id: object
) -> str:
    path = _validate_managed_path_bundle(value, "invalid_settings_path")
    if not isinstance(job_id, str) or not _JOB_ID_RE.match(job_id):
        raise _RequestRejected("invalid_managed_job_id")
    parts = path.split("/")
    if (
        len(parts) < 5
        or parts[-2] != job_id
        or parts[-3] != "jobs"
        or parts[-4] != "state"
        or not re.match(
            r"^srun-[A-Za-z0-9][A-Za-z0-9._-]{0,127}\.settings\Z",
            parts[-1],
        )
    ):
        raise _RequestRejected("invalid_settings_path")
    return path


def _validate_data_nonce_bundle(value: object) -> str:
    if not _data_text_control_free(value, _DATA_NONCE_MAX):
        raise _RequestRejected("invalid_data_activation")
    return value  # type: ignore[return-value]


def _validate_data_reason_code_bundle(value: object) -> str | None:
    if value is None:
        return None
    if not _data_text_control_free(value, _DATA_REASON_MAX):
        raise _RequestRejected("invalid_data_activation")
    return value  # type: ignore[return-value]


def _build_data_probe_payload(
    request: DataProbeRequest, manifest: BundleManifest
) -> dict[str, object]:
    if not isinstance(request.request_id, str) or not _REQUEST_ID_RE.match(
        request.request_id
    ):
        raise _RequestRejected("invalid_request_id")
    if request.op != "DATA_PROBE":
        raise _RequestRejected("unsupported_operation", status="unsupported")
    if not manifest.data_mounts_v1:
        raise _RequestRejected("data_capability_missing", status="unsupported")
    target_path = _validate_data_path_bundle(
        request.target_path, "invalid_target_path"
    )
    return {
        "protocol_version": HELPER_PROTOCOL_VERSION,
        "request_id": request.request_id,
        "op": "DATA_PROBE",
        "target_path": target_path,
    }


def _build_data_create_source_payload(
    request: DataCreateSourceRequest, manifest: BundleManifest
) -> dict[str, object]:
    if not isinstance(request.request_id, str) or not _REQUEST_ID_RE.match(
        request.request_id
    ):
        raise _RequestRejected("invalid_request_id")
    if request.op != "DATA_CREATE_SOURCE":
        raise _RequestRejected("unsupported_operation", status="unsupported")
    if (
        not manifest.data_source_create_v1
        or "DATA_CREATE_SOURCE" not in manifest.operations
    ):
        raise _RequestRejected("data_capability_missing", status="unsupported")
    target_path = _validate_data_path_bundle(
        request.target_path, "invalid_target_path"
    )
    expected_parent = request.expected_parent
    if expected_parent != "/":
        expected_parent = _validate_data_path_bundle(
            expected_parent, "invalid_target_path"
        )
    return {
        "protocol_version": HELPER_PROTOCOL_VERSION,
        "request_id": request.request_id,
        "op": "DATA_CREATE_SOURCE",
        "target_path": target_path,
        "expected_parent": expected_parent,
    }


def _build_data_activate_payload(
    request: DataActivateRequest, manifest: BundleManifest
) -> dict[str, object]:
    if not isinstance(request.request_id, str) or not _REQUEST_ID_RE.match(
        request.request_id
    ):
        raise _RequestRejected("invalid_request_id")
    if request.op != "DATA_ACTIVATE":
        raise _RequestRejected("unsupported_operation", status="unsupported")
    if not manifest.data_mounts_v1:
        raise _RequestRejected("data_capability_missing", status="unsupported")
    job_id = request.job_id
    if not isinstance(job_id, str) or not _JOB_ID_RE.match(job_id):
        raise _RequestRejected("invalid_managed_job_id")
    generation = request.deployment_generation
    if (
        isinstance(generation, bool)
        or not isinstance(generation, int)
        or not 0 <= generation <= _DATA_MAX_REVISION
    ):
        raise _RequestRejected("invalid_data_activation")
    nonce = _validate_data_nonce_bundle(request.nonce)
    plan_digest = request.plan_digest
    if not isinstance(plan_digest, str) or not _DATA_DIGEST_RE.match(
        plan_digest
    ):
        raise _RequestRejected("invalid_data_activation")
    allowed = request.allowed
    if type(allowed) is not bool:
        raise _RequestRejected("invalid_data_activation")
    reason_code = _validate_data_reason_code_bundle(request.reason_code)
    if allowed and reason_code is not None:
        raise _RequestRejected("invalid_data_activation")
    issued_at = request.issued_at
    expires_at = request.expires_at
    for timestamp in (issued_at, expires_at):
        if (
            isinstance(timestamp, bool)
            or not isinstance(timestamp, (int, float))
            or not math.isfinite(float(timestamp))
            or timestamp < 0
        ):
            raise _RequestRejected("invalid_data_activation")
    if expires_at < issued_at:
        raise _RequestRejected("invalid_data_activation")
    settings_path = _validate_job_state_settings_path_bundle(
        request.settings_path, job_id
    )
    return {
        "protocol_version": HELPER_PROTOCOL_VERSION,
        "request_id": request.request_id,
        "op": "DATA_ACTIVATE",
        "job_id": job_id,
        "deployment_generation": generation,
        "nonce": nonce,
        "plan_digest": plan_digest,
        "allowed": allowed,
        "reason_code": reason_code,
        "issued_at": float(issued_at),
        "expires_at": float(expires_at),
        "settings_path": settings_path,
    }


def _validate_artifact_relative_path_bundle(
    value: object, *, allow_empty: bool
) -> str:
    if not isinstance(value, str):
        raise _RequestRejected("invalid_path")
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError:
        raise _RequestRejected("invalid_path") from None
    if len(encoded) > _ARTIFACT_PATH_MAX_BYTES:
        raise _RequestRejected("invalid_path")
    for ch in value:
        code = ord(ch)
        if code == 0x5C or code < 0x20 or code == 0x7F:
            raise _RequestRejected("invalid_path")
        if unicodedata.category(ch) in ("Cs", "Cc", "Cf"):
            raise _RequestRejected("invalid_path")
    if value == "":
        if allow_empty:
            return value
        raise _RequestRejected("invalid_path")
    if value.startswith("/") or value.endswith("/") or "//" in value:
        raise _RequestRejected("invalid_path")
    for part in value.split("/"):
        if part in ("", ".", ".."):
            raise _RequestRejected("invalid_path")
        if len(part.encode("utf-8")) > _ARTIFACT_PATH_COMPONENT_MAX_BYTES:
            raise _RequestRejected("invalid_path")
    return value


def _validate_artifact_cursor_bundle(value: object) -> str:
    if (
        not isinstance(value, str)
        or not value
        or len(value) > _ARTIFACT_CURSOR_MAX_CHARS
        or _BASE64URL_RE.fullmatch(value) is None
    ):
        raise _RequestRejected("invalid_cursor")
    padded = value + "=" * ((4 - len(value) % 4) % 4)
    try:
        raw = base64.urlsafe_b64decode(padded.encode("ascii"))
        doc = json.loads(raw.decode("utf-8"))
    except (ValueError, binascii.Error, UnicodeError):
        raise _RequestRejected("invalid_cursor") from None
    if not isinstance(doc, dict) or set(doc) != {"v", "after"}:
        raise _RequestRejected("invalid_cursor")
    if type(doc.get("v")) is not int or doc.get("v") != 1:
        raise _RequestRejected("invalid_cursor")
    after = doc.get("after")
    try:
        _validate_artifact_relative_path_bundle(after, allow_empty=False)
    except _RequestRejected:
        raise _RequestRejected("invalid_cursor") from None
    canonical = json.dumps(
        doc,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    reencoded = base64.urlsafe_b64encode(canonical).decode("ascii").rstrip("=")
    if reencoded != value:
        raise _RequestRejected("invalid_cursor")
    return value


def _validate_int_range_bundle(
    value: object,
    *,
    minimum: int,
    maximum: int | None = None,
) -> int:
    if (
        type(value) is not int
        or value < minimum
        or (maximum is not None and value > maximum)
    ):
        raise _RequestRejected("invalid_request")
    return value


def _validate_optional_hex64_bundle(value: object) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or _HEX64_RE.fullmatch(value) is None:
        raise _RequestRejected("invalid_request")
    return value


def _build_lifecycle_payload(
    request: "LifecycleRequest", manifest: BundleManifest
) -> dict[str, object]:
    if not isinstance(request.request_id, str) or not _REQUEST_ID_RE.match(
        request.request_id
    ):
        raise _RequestRejected("invalid_request_id")
    op = request.op
    if op not in ("SUBMIT", "OBSERVE", "CANCEL", "ATTACH", "DETACH"):
        raise _RequestRejected("unsupported_operation", status="unsupported")
    plan_digest = _validate_plan_digest(
        request.plan_digest, required=False
    )
    managed_job_id = _validate_optional_ident(
        request.managed_job_id, _JOB_ID_RE, "invalid_managed_job_id"
    )
    scheduler_id = _validate_optional_ident(
        request.scheduler_id, _SCHEDULER_ID_RE, "invalid_scheduler_id"
    )
    rounded = request.rounded_walltime_minutes
    if rounded is not None and (
        isinstance(rounded, bool)
        or not isinstance(rounded, int)
        or not 1 <= rounded <= 525600
    ):
        raise _RequestRejected("invalid_rounded_walltime")
    partition_extra = _validate_optional_ident(
        request.partition, _IDENT_RE, "invalid_partition"
    )
    cluster_extra = _validate_optional_ident(
        request.cluster, _IDENT_RE, "invalid_cluster"
    )
    site_user_extra = _validate_optional_ident(
        request.site_user, _USER_RE, "invalid_site_user"
    )
    accounting_lookback_seconds = _validate_accounting_lookback(
        request.accounting_lookback_seconds
    )
    include_logs = request.include_logs
    if type(include_logs) is not bool:
        raise _RequestRejected("invalid_request")
    include_data_activation = request.include_data_activation
    if type(include_data_activation) is not bool:
        raise _RequestRejected("invalid_request")
    if request.data_mounts is not None and op != "SUBMIT":
        raise _RequestRejected("unknown_field")
    if include_data_activation and op != "OBSERVE":
        raise _RequestRejected("unknown_field")
    artifact_op = request.artifact_op
    artifact_op_present = artifact_op is not None
    artifact_subfields_present = any(
        value is not None
        for value in (
            request.artifact_mount,
            request.artifact_path,
            request.artifact_recursive,
            request.artifact_cursor,
            request.artifact_entry_limit,
            request.artifact_offset,
            request.artifact_byte_limit,
            request.artifact_version,
        )
    )
    log_offset = request.log_offset
    log_limit = request.log_limit
    expected_data_plan_digest = request.expected_data_plan_digest
    retrieval_fields_present = (
        artifact_op_present
        or artifact_subfields_present
        or log_offset is not None
        or log_limit is not None
        or expected_data_plan_digest is not None
    )
    if op != "OBSERVE" and retrieval_fields_present:
        raise _RequestRejected("unknown_field")
    if op == "OBSERVE" and artifact_op_present and (
        not isinstance(artifact_op, str)
        or artifact_op not in ("list", "read")
    ):
        raise _RequestRejected("invalid_request")
    timeout_s = _validate_lifecycle_timeout(request.timeout_s)
    if op in ("OBSERVE", "CANCEL"):
        if (
            request.sbatch_argv is not None
            or request.sbatch_script is not None
            or request.settings is not None
            or timeout_s is not None
        ):
            raise _RequestRejected("unknown_field")
        if not artifact_op_present and artifact_subfields_present:
            raise _RequestRejected("unknown_field")
        if artifact_op_present and (include_logs or include_data_activation):
            raise _RequestRejected("invalid_request")
        if include_logs or include_data_activation or artifact_op_present:
            if op != "OBSERVE":
                raise _RequestRejected("unknown_field")
            if request.settings_path is None or managed_job_id is None:
                raise _RequestRejected("missing_required_filter")
            if include_logs and scheduler_id is None:
                raise _RequestRejected("missing_required_filter")
        elif request.settings_path is not None:
            raise _RequestRejected("unknown_field")
        if op != "OBSERVE" and accounting_lookback_seconds is not None:
            raise _RequestRejected("unknown_field")
        if op == "OBSERVE":
            if scheduler_id is None and managed_job_id is None:
                # Additive protocol-1 binding recovery: OBSERVE may omit the
                # scheduler id only when the managed job id (which derives the
                # canonical job-name token) is supplied.
                raise _RequestRejected("missing_required_filter")
            if log_offset is not None or log_limit is not None:
                if not include_logs:
                    raise _RequestRejected("unknown_field")
                if log_offset is not None:
                    log_offset = _validate_int_range_bundle(
                        log_offset, minimum=0
                    )
                if log_limit is not None:
                    log_limit = _validate_int_range_bundle(
                        log_limit,
                        minimum=_LOG_PAGING_MIN_LIMIT,
                        maximum=_LOG_PAGING_MAX_LIMIT,
                    )
                    if log_offset is None:
                        raise _RequestRejected("invalid_request")
            artifact_mount: str | None = None
            artifact_path: str | None = None
            artifact_recursive: bool | None = None
            artifact_cursor: str | None = None
            artifact_entry_limit: int | None = None
            artifact_offset: int | None = None
            artifact_byte_limit: int | None = None
            artifact_version: str | None = None
            if artifact_op_present:
                if not isinstance(artifact_op, str) or artifact_op not in (
                    "list",
                    "read",
                ):
                    raise _RequestRejected("invalid_request")
                if request.artifact_mount is None or request.artifact_path is None:
                    raise _RequestRejected("missing_required_filter")
                if not isinstance(request.artifact_mount, str) or (
                    ARTIFACT_MOUNT_RE.fullmatch(request.artifact_mount) is None
                ):
                    raise _RequestRejected("invalid_data_mounts")
                artifact_mount = request.artifact_mount
                artifact_path = _validate_artifact_relative_path_bundle(
                    request.artifact_path,
                    allow_empty=artifact_op == "list",
                )
                if artifact_op == "list":
                    if (
                        request.artifact_offset is not None
                        or request.artifact_byte_limit is not None
                        or request.artifact_version is not None
                    ):
                        raise _RequestRejected("unknown_field")
                    if request.artifact_recursive is not None:
                        if type(request.artifact_recursive) is not bool:
                            raise _RequestRejected("invalid_request")
                        artifact_recursive = request.artifact_recursive
                    if request.artifact_cursor is not None:
                        artifact_cursor = _validate_artifact_cursor_bundle(
                            request.artifact_cursor
                        )
                    if request.artifact_entry_limit is not None:
                        artifact_entry_limit = _validate_int_range_bundle(
                            request.artifact_entry_limit,
                            minimum=_ARTIFACT_ENTRY_LIMIT_MIN,
                            maximum=_ARTIFACT_ENTRY_LIMIT_MAX,
                        )
                else:
                    if (
                        request.artifact_recursive is not None
                        or request.artifact_cursor is not None
                        or request.artifact_entry_limit is not None
                    ):
                        raise _RequestRejected("unknown_field")
                    if request.artifact_offset is not None:
                        artifact_offset = _validate_int_range_bundle(
                            request.artifact_offset, minimum=0
                        )
                    if request.artifact_byte_limit is not None:
                        artifact_byte_limit = _validate_int_range_bundle(
                            request.artifact_byte_limit,
                            minimum=_ARTIFACT_BYTE_LIMIT_MIN,
                            maximum=_ARTIFACT_BYTE_LIMIT_MAX,
                        )
                    if request.artifact_version is not None:
                        artifact_version = _validate_optional_hex64_bundle(
                            request.artifact_version
                        )
            if expected_data_plan_digest is not None:
                if not artifact_op_present and not (
                    include_logs and log_offset is not None
                ):
                    raise _RequestRejected("unknown_field")
                expected_data_plan_digest = _validate_optional_hex64_bundle(
                    expected_data_plan_digest
                )
        elif scheduler_id is None:
            raise _RequestRejected("missing_required_filter")
        payload = {
            "protocol_version": HELPER_PROTOCOL_VERSION,
            "request_id": request.request_id,
            "op": op,
            "plan_digest": plan_digest,
            "managed_job_id": managed_job_id,
            "scheduler_id": scheduler_id,
            "rounded_walltime_minutes": rounded,
            "partition": partition_extra,
            "cluster": cluster_extra,
            "site_user": site_user_extra,
            "accounting_lookback_seconds": accounting_lookback_seconds,
        }
        if include_logs or include_data_activation or artifact_op_present:
            settings_path = _validate_managed_path_bundle(
                request.settings_path, "invalid_settings_path"
            )
            payload["settings_path"] = settings_path
        if include_logs:
            payload["include_logs"] = True
        if include_data_activation:
            payload["include_data_activation"] = True
        if op == "OBSERVE":
            if log_offset is not None:
                payload["log_offset"] = log_offset
            if log_limit is not None:
                payload["log_limit"] = log_limit
            if artifact_op_present:
                assert isinstance(artifact_op, str)
                assert artifact_mount is not None and artifact_path is not None
                payload["artifact_op"] = artifact_op
                payload["artifact_mount"] = artifact_mount
                payload["artifact_path"] = artifact_path
                if artifact_op == "list":
                    if artifact_recursive is not None:
                        payload["artifact_recursive"] = artifact_recursive
                    if artifact_cursor is not None:
                        payload["artifact_cursor"] = artifact_cursor
                    if artifact_entry_limit is not None:
                        payload["artifact_entry_limit"] = artifact_entry_limit
                else:
                    if artifact_offset is not None:
                        payload["artifact_offset"] = artifact_offset
                    if artifact_byte_limit is not None:
                        payload["artifact_byte_limit"] = artifact_byte_limit
                    if artifact_version is not None:
                        payload["artifact_version"] = artifact_version
            if expected_data_plan_digest is not None:
                payload["expected_data_plan_digest"] = (
                    expected_data_plan_digest
                )
        return payload
    if request.sbatch_argv is not None or request.sbatch_script is not None:
        if op != "SUBMIT":
            raise _RequestRejected("unknown_field")
    if op == "SUBMIT":
        if request.sbatch_argv is None or request.sbatch_script is None:
            raise _RequestRejected(
                "submit_argv_required", status="unsupported"
            )
        if plan_digest is None:
            raise _RequestRejected("missing_plan_digest")
        if managed_job_id is None:
            raise _RequestRejected("missing_managed_job_id")
        if rounded is None:
            raise _RequestRejected("missing_rounded_walltime")
        if request.scheduler_id is not None:
            raise _RequestRejected("invalid_scheduler_id")
        renderer_revision = request.renderer_revision
        if not isinstance(renderer_revision, str) or not renderer_revision:
            raise _RequestRejected("invalid_renderer_revision")
        if renderer_revision != manifest.renderer_revision:
            raise _RequestRejected("renderer_revision_mismatch")
        if request.constraints is None:
            raise _RequestRejected("missing_constraints")
        if partition_extra is None:
            raise _RequestRejected("partition_required")
        constraints = _constraints_dict(request.constraints)
        if any(
            constraints.get(key) is not None
            for key in placement_module.PLACEMENT_OVERRIDE_KEYS
            + ("srun_constraint",)
        ) and not manifest.placement_overrides_v1:
            raise _RequestRejected(
                "unsupported_capability", status="unsupported"
            )
        constraints_payload = dict(constraints)
        use_site_account = bool(constraints["use_site_account"])
        use_site_qos = bool(constraints["use_site_qos"])
        argv = _argv_list(request.sbatch_argv)
        if any(arg.split("=", 1)[0] == "--test-only" for arg in argv):
            raise _RequestRejected("test_only_not_allowed")
        _validate_binding_argv(tuple(argv), managed_job_id)
        settings, settings_path = _validate_managed_binding_fields(
            settings=request.settings,
            settings_path=request.settings_path,
            managed_job_id=managed_job_id,
        )
        script = _encode_script(
            request.sbatch_script, strict_base64_str=True
        )
        payload: dict[str, object] = {
            "protocol_version": HELPER_PROTOCOL_VERSION,
            "request_id": request.request_id,
            "op": "SUBMIT",
            "plan_digest": plan_digest,
            "managed_job_id": managed_job_id,
            "scheduler_id": None,
            "rounded_walltime_minutes": rounded,
            "renderer_revision": renderer_revision,
            "sbatch_argv": argv,
            "sbatch_script": script,
            "settings": settings,
            "settings_path": settings_path,
        }
        payload["timeout_s"] = timeout_s
        payload["partition"] = partition_extra
        payload["cluster"] = cluster_extra
        payload["site_user"] = site_user_extra
        payload["accounting_lookback_seconds"] = accounting_lookback_seconds
        payload["constraints"] = constraints_payload
        payload["use_site_account"] = use_site_account
        payload["use_site_qos"] = use_site_qos
        if request.data_mounts is not None:
            if not manifest.data_mounts_v1:
                raise _RequestRejected(
                    "data_capability_missing", status="unsupported"
                )
            payload["data_mounts"] = _validate_data_mounts_bundle(
                request.data_mounts
            )
        return payload
    # ATTACH / DETACH
    if plan_digest is None:
        raise _RequestRejected("missing_plan_digest")
    if managed_job_id is None:
        raise _RequestRejected("missing_managed_job_id")
    settings, settings_path = _validate_managed_binding_fields(
        settings=request.settings,
        settings_path=request.settings_path,
        managed_job_id=managed_job_id,
    )
    if op == "ATTACH" and scheduler_id is None:
        raise _RequestRejected("missing_required_filter")
    return {
        "protocol_version": HELPER_PROTOCOL_VERSION,
        "request_id": request.request_id,
        "op": op,
        "plan_digest": plan_digest,
        "managed_job_id": managed_job_id,
        "scheduler_id": scheduler_id,
        "rounded_walltime_minutes": rounded,
        "partition": partition_extra,
        "cluster": cluster_extra,
        "site_user": site_user_extra,
        "accounting_lookback_seconds": accounting_lookback_seconds,
        "settings": settings,
        "settings_path": settings_path,
        "timeout_s": timeout_s,
    }


def _reject_json_constant(text: str):
    raise ValueError(f"non-finite JSON constant {text}")


def _reject_duplicate_json_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate JSON key {key!r}")
        result[key] = value
    return result


def _parse_remote_mapping(
    body: object,
    *,
    exit_status: int | None = None,
    expected_request_id: str | None = None,
) -> RemoteResult:
    if not isinstance(body, Mapping):
        return RemoteResult(
            status="inconclusive",
            code="malformed_response",
            parser_version="transport",
        )
    allowed = {
        "status",
        "code",
        "records",
        "observed_at",
        "parser_version",
        "remote_cost",
    }
    optional = {"warnings", "sacct_field_variant"}
    keys = set(body)
    unknown = keys - allowed - optional - _TOLERATED_RESPONSE_EXTRAS
    if unknown or not allowed.issubset(keys):
        return RemoteResult(
            status="inconclusive",
            code="malformed_response",
            parser_version="transport",
        )
    warnings: list[str] = []
    if "warnings" in body:
        warnings_raw = body.get("warnings")
        if not isinstance(warnings_raw, list) or len(warnings_raw) > 10:
            return RemoteResult(
                status="inconclusive",
                code="malformed_response",
                parser_version="transport",
            )
        for item in warnings_raw:
            if (
                not isinstance(item, str)
                or len(item) > 64
                or not re.match(r"^[A-Za-z0-9_.:-]{1,64}$", item)
            ):
                return RemoteResult(
                    status="inconclusive",
                    code="malformed_response",
                    parser_version="transport",
                )
            warnings.append(item)
    sacct_field_variant = body.get("sacct_field_variant")
    if sacct_field_variant is not None and not isinstance(
        sacct_field_variant, str
    ):
        return RemoteResult(
            status="inconclusive",
            code="malformed_response",
            parser_version="transport",
        )
    if "request_id" in body and expected_request_id is not None:
        echoed = body.get("request_id")
        if echoed != expected_request_id:
            return RemoteResult(
                status="inconclusive",
                code="malformed_response",
                parser_version="transport",
            )
    status = body.get("status")
    code = body.get("code")
    records = body.get("records")
    observed_at = body.get("observed_at")
    parser_version = body.get("parser_version")
    remote_cost = body.get("remote_cost")
    if not isinstance(status, str) or status not in RESPONSE_STATUSES:
        return RemoteResult(
            status="inconclusive",
            code="malformed_response",
            parser_version="transport",
        )
    if not isinstance(code, str):
        return RemoteResult(
            status="inconclusive",
            code="malformed_response",
            parser_version="transport",
        )
    if not isinstance(records, list):
        return RemoteResult(
            status="inconclusive",
            code="malformed_response",
            parser_version="transport",
        )
    frozen_records: list[dict[str, object]] = []
    for item in records:
        if not isinstance(item, Mapping):
            return RemoteResult(
                status="inconclusive",
                code="malformed_response",
                parser_version="transport",
            )
        try:
            frozen_records.append(json.loads(json.dumps(dict(item), allow_nan=False)))
        except (TypeError, ValueError):
            return RemoteResult(
                status="inconclusive",
                code="malformed_response",
                parser_version="transport",
            )
    if observed_at is not None and not isinstance(observed_at, str):
        return RemoteResult(
            status="inconclusive",
            code="malformed_response",
            parser_version="transport",
        )
    if not isinstance(parser_version, str):
        return RemoteResult(
            status="inconclusive",
            code="malformed_response",
            parser_version="transport",
        )
    if (
        isinstance(remote_cost, bool)
        or not isinstance(remote_cost, int)
        or remote_cost < 0
    ):
        return RemoteResult(
            status="inconclusive",
            code="malformed_response",
            parser_version="transport",
        )
    if exit_status not in (None, 0) and status == "ok":
        return RemoteResult(
            status="unavailable",
            code="helper_failed",
            parser_version="transport",
        )
    return RemoteResult(
        status=status,
        code=code,
        records=tuple(frozen_records),
        observed_at=observed_at,
        parser_version=parser_version,
        remote_cost=remote_cost,
        warnings=tuple(warnings),
        sacct_field_variant=sacct_field_variant,
    )


def _reject_json_float(text: str):
    value = float(text)
    if not math.isfinite(value):
        raise ValueError(f"non-finite JSON number {text}")
    return value


def _remote_json_body(text: str) -> object:
    """Decode one helper JSON response, tolerating leading shell start-up lines.

    Direct helper invocation goes through the account's remote shell, so a
    site start-up file can print a banner before the helper's JSON.  Strict
    full-buffer JSON stays the primary path; when it fails, decode the last
    complete JSON object that reaches the end of the output.  Leading lines are
    never interpreted as part of the response, and trailing content is
    rejected, so malformed or truncated output still fails closed.
    """
    def _loads(candidate: str) -> object:
        return json.loads(
            candidate,
            object_pairs_hook=_reject_duplicate_json_keys,
            parse_constant=_reject_json_constant,
            parse_float=_reject_json_float,
        )

    stripped = text.strip()
    if not stripped:
        raise ValueError("empty helper response")
    try:
        return _loads(stripped)
    except (ValueError, json.JSONDecodeError):
        pass

    # Candidate JSON starts are line beginnings that open an object (plus the
    # both compact single-line and pretty-printed shapes).  We try the latest
    # starts first so startup output preceding the helper response is ignored.
    starts: list[int] = []
    offset = 0
    for line in text.splitlines(keepends=True):
        stripped_line = line.lstrip()
        if stripped_line.startswith("{"):
            starts.append(offset + (len(line) - len(stripped_line)))
        else:
            brace = line.find("{")
            if brace >= 0:
                starts.append(offset + brace)
        offset += len(line)
    if text.startswith("{") and 0 not in starts:
        starts.append(0)
    end = len(text.rstrip())
    decoder = json.JSONDecoder(
        object_pairs_hook=_reject_duplicate_json_keys,
        parse_constant=_reject_json_constant,
        parse_float=_reject_json_float,
    )
    for pos in reversed(starts[-512:]):
        if pos >= end:
            continue
        candidate = text[pos:end]
        if any(
            ord(ch) < 0x20 and ch not in ("\t", "\n", "\r")
            or ord(ch) == 0x7F
            for ch in candidate
        ):
            continue
        try:
            body, consumed = decoder.raw_decode(candidate)
        except (ValueError, json.JSONDecodeError):
            continue
        if consumed != len(candidate):
            continue
        if isinstance(body, Mapping):
            return body
    raise ValueError("no complete helper JSON response at end of output")


def _parse_remote_response(
    data: bytes | str,
    *,
    exit_status: int | None = None,
    expected_request_id: str | None = None,
    max_bytes: int = MAX_HELPER_RESPONSE_BYTES,
) -> RemoteResult:
    if isinstance(data, str):
        raw = data.encode("utf-8")
    else:
        raw = bytes(data or b"")
    if len(raw) > max_bytes:
        return RemoteResult(
            status="truncated",
            code="output_truncated",
            parser_version="transport",
        )
    try:
        text = raw.decode("utf-8")
        body = _remote_json_body(text)
    except (UnicodeDecodeError, ValueError, json.JSONDecodeError):
        return RemoteResult(
            status="inconclusive",
            code="malformed_response",
            parser_version="transport",
        )
    return _parse_remote_mapping(
        body,
        exit_status=exit_status,
        expected_request_id=expected_request_id,
    )


def _session_capability_state(session) -> tuple[int | None, frozenset[str] | None, str | None]:
    """Return (agreement version, advertised ops, refusal reason)."""
    transport = getattr(session, "transport", None)
    negotiated = getattr(session, "negotiated_protocol", None)
    caps = getattr(session, "capabilities", None)
    harness = getattr(session, "harness", None)
    helper = getattr(harness, "helper", None)
    helper_protocol = getattr(helper, "protocol", None)
    helper_caps = getattr(helper, "capabilities", None)
    if transport == "mux":
        if isinstance(negotiated, int):
            if negotiated < 3:
                return negotiated, frozenset(), "unsupported_protocol"
            if caps is not None:
                return negotiated, frozenset(caps), None
            return negotiated, frozenset(TYPED_HELPER_OPERATIONS), None
        return None, frozenset(), "route_not_connected"
    if transport == "direct":
        if isinstance(helper_protocol, int) and helper_protocol < 3:
            return None, frozenset(), "unsupported_capability"
        if helper_caps is not None:
            return helper_protocol, frozenset(helper_caps), None
        if isinstance(helper_protocol, int):
            return helper_protocol, frozenset(TYPED_HELPER_OPERATIONS), None
        return None, None, None
    # Unknown/injected session object: honor explicit protocol attributes when
    # present, otherwise trust its request() contract.
    if isinstance(negotiated, int) and negotiated < 3:
        return negotiated, frozenset(), "unsupported_protocol"
    if isinstance(helper_protocol, int) and helper_protocol < 3:
        return None, frozenset(), "unsupported_capability"
    if caps is not None:
        return negotiated, frozenset(caps), None
    return negotiated, None, None


class TransportClient:
    """Frozen typed transport client for helper protocol 1.

    Supports three transports behind one API:

    * an injected shared session object (the F1 ``MuxSession``/``DirectSession``
      test harness or adopter),
    * a v3 mux (:class:`RouteMuxTransport` or :class:`~compute_mcp.mux.Multiplexer`)
      over the existing outer route channel,
    * direct invocation of the fixed helper over an already-open route
      connection (``SSHBackend.run_helper``).

    No mode dials a new SSH connection, opens an extra login or builds a shell
    command from request data.  Results are never cached.
    """

    def __init__(
        self,
        target: TargetConfig | str | None = None,
        *,
        backend=None,
        connection=None,
        connection_provider=None,
        mux=None,
        mux_provider=None,
        session=None,
        session_provider=None,
        deploy_dir=None,
        helper_runner=None,
        helper_env: Mapping[str, str] | None = None,
        tools_dir: str | None = None,
        python: str = "python3",
        timeout: float | None = None,
        max_response_bytes: int = MAX_HELPER_RESPONSE_BYTES,
        max_output_bytes: int = HELPER_DEFAULT_MAX_OUTPUT,
        manifest: BundleManifest | None = None,
        deployed_manifest=None,
        deployed_manifest_provider=None,
        deployed_manifest_reader=None,
        request_id_factory=None,
    ) -> None:
        self._target = target
        self._backend = backend
        self._connection = connection
        self._connection_provider = connection_provider
        self._mux = mux
        self._mux_provider = mux_provider
        self._session = session
        self._session_provider = session_provider
        self._deploy_dir = deploy_dir
        self._deployed_manifest = deployed_manifest
        self._deployed_manifest_provider = deployed_manifest_provider
        self._deployed_manifest_reader = deployed_manifest_reader
        # Keyed by id(connection) with a weak reference guard so a recycled
        # address after GC can never alias an old connection's cached manifest
        # or failure.  Unweakrefable connection doubles skip caching.
        self._deployed_manifest_cache: dict[
            int,
            tuple[
                weakref.ReferenceType,
                dict[tuple[str, str], object],
            ],
        ] = {}
        self._helper_runner = helper_runner
        self._helper_env = dict(helper_env) if helper_env else None
        self._tools_dir = tools_dir
        self._python = python
        self._timeout = timeout
        self._max_response_bytes = int(max_response_bytes)
        self._max_output_bytes = int(max_output_bytes)
        self._manifest = manifest
        self._request_id_factory = request_id_factory
        self._inspect_sems: dict[object, asyncio.Semaphore] = {}
        self._test_sems: dict[object, asyncio.Semaphore] = {}
        self._lifecycle_sems: dict[object, asyncio.Semaphore] = {}
        self._active_streams: dict[str, object] = {}
        self._active_tasks: dict[str, asyncio.Task] = {}
        self._cancelled_requests: set[str] = set()
        self._request_counter = 0

    # -- dependency resolution -------------------------------------------

    def _resolve_target(self, target) -> TargetConfig | str | None:
        return target if target is not None else self._target

    def _target_name(self, target) -> str:
        if target is None:
            return ""
        return str(getattr(target, "name", target))

    def _bundle_source(self, target) -> str:
        bundle_cfg = getattr(target, "bundle", None)
        source = getattr(bundle_cfg, "source", None)
        return source or CANONICAL_BUNDLE

    def _get_manifest(self, target) -> BundleManifest:
        if self._manifest is not None:
            return self._manifest
        return load_bundle_manifest(self._bundle_source(target))

    def _resolve_session(self, target):
        if self._session is not None:
            return self._session
        provider = self._session_provider
        if provider is None:
            return None
        try:
            return provider(target)
        except Exception:  # noqa: BLE001 - missing session is unavailable
            return None

    def _resolve_mux(self, target):
        if self._mux is not None:
            return self._mux
        provider = self._mux_provider
        if provider is None:
            return None
        try:
            return provider(target)
        except Exception:  # noqa: BLE001 - missing mux is unavailable
            return None

    def _resolve_connection(self, target):
        if self._connection is not None:
            if isinstance(self._connection, Mapping):
                return self._connection.get(self._target_name(target))
            if callable(self._connection) and not hasattr(
                self._connection, "create_process"
            ):
                return self._connection(target)
            return self._connection
        provider = self._connection_provider
        if provider is None:
            return None
        try:
            return provider(target)
        except Exception:  # noqa: BLE001 - missing route is unavailable
            return None

    def _resolve_deploy_dir(self, target) -> str | None:
        value = self._deploy_dir
        if callable(value) and not isinstance(value, str):
            try:
                value = value(target)
            except Exception:  # noqa: BLE001
                value = None
        elif isinstance(value, Mapping):
            value = value.get(self._target_name(target))
        if value:
            return str(value)
        bundle_cfg = getattr(target, "bundle", None)
        if bundle_cfg is None:
            return None
        try:
            return resolve_deploy_dir(target)
        except BundleError:
            return None

    @staticmethod
    def _mux_multiplexer(mux):
        return getattr(mux, "mux", mux)

    @classmethod
    def _mux_transport_closed(cls, mux) -> bool:
        if mux is None:
            return True
        transport_ok = getattr(mux, "is_alive", None)
        if callable(transport_ok) and not transport_ok():
            return True
        multiplexer = cls._mux_multiplexer(mux)
        for candidate in (mux, multiplexer):
            if candidate is None:
                continue
            closed = getattr(candidate, "closed", None)
            if callable(closed):
                closed = closed()
            if closed is True:
                return True
        return False

    @staticmethod
    def _connection_is_closed(connection) -> bool:
        if connection is None:
            return False
        is_closed = getattr(connection, "is_closed", None)
        if callable(is_closed) and is_closed():
            return True
        closed = getattr(connection, "closed", None)
        if callable(closed):
            closed = closed()
        return closed is True

    def _mux_state(self, target):
        mux = self._resolve_mux(target)
        if mux is None or self._mux_transport_closed(mux):
            return None, None, "route_not_connected"
        multiplexer = self._mux_multiplexer(mux)
        negotiated = getattr(multiplexer, "negotiated_version", None)
        if negotiated is None:
            return None, None, "route_not_connected"
        return mux, multiplexer, None

    # -- capabilities ----------------------------------------------------

    def _capability_set(
        self,
        target,
        name: str,
        manifest: BundleManifest,
        *,
        digest: str | None,
    ) -> CapabilitySet:
        manifest_source_create = (
            manifest.data_source_create_v1
            and "DATA_CREATE_SOURCE" in manifest.operations
        )
        base = dict(
            target=name,
            inspect_kinds=frozenset(manifest.inspect_kinds),
            helper_protocol=manifest.helper_protocol,
            min_helper_protocol=manifest.min_helper_protocol,
            renderer_revision=manifest.renderer_revision,
            parser_version=manifest.parser_version,
            bundle_revision=manifest.bundle_revision,
            bundle_digest=digest,
            helper=manifest.helper,
            environment_support=manifest.environment_support,
            job_name_binding_v1=manifest.job_name_binding_v1,
            stdout_stderr_separated=manifest.stdout_stderr_separated,
            test_only_estimate=manifest.test_only_estimate,
            build_manifest_v2=manifest.build_manifest_v2,
            headless_jobs_v1=manifest.headless_jobs_v1,
            target_workspace_v1=manifest.target_workspace_v1,
            data_mounts_v1=manifest.data_mounts_v1,
            job_artifacts_v1=manifest.job_artifacts_v1,
            data_source_create_v1=manifest_source_create,
            placement_overrides_v1=manifest.placement_overrides_v1,
            test_only_placement_verify_v1=(
                manifest.test_only_placement_verify_v1
            ),
            derived_clean_v1=manifest.derived_clean_v1,
            parser_versions=dict(manifest.parser_versions),
        )
        session = self._resolve_session(target)
        if session is not None:
            negotiated, caps, refusal = _session_capability_state(session)
            data_source_create_supported = manifest_source_create and (
                caps is None or "DATA_CREATE_SOURCE" in caps
            )
            if refusal is not None:
                return CapabilitySet(
                    **{
                        **base,
                        "data_source_create_v1": data_source_create_supported,
                    },
                    operations=frozenset(),
                    available=False,
                    reason=refusal,
                    protocol=negotiated or 0,
                    mux_protocol=negotiated,
                )
            if caps is None:
                operations = frozenset(manifest.operations)
            else:
                operations = frozenset(manifest.operations) & caps
            data_mounts_supported = manifest.data_mounts_v1 and (
                caps is None
                or {"DATA_PROBE", "DATA_ACTIVATE"} <= caps
            )
            if not operations:
                return CapabilitySet(
                    **{
                        **base,
                        "data_mounts_v1": data_mounts_supported,
                        "data_source_create_v1": data_source_create_supported,
                    },
                    operations=frozenset(),
                    available=False,
                    reason="unsupported_capability",
                    protocol=negotiated or manifest.helper_protocol,
                    mux_protocol=negotiated,
                )
            return CapabilitySet(
                **{
                    **base,
                    "data_mounts_v1": data_mounts_supported,
                    "data_source_create_v1": data_source_create_supported,
                },
                operations=operations,
                available=True,
                protocol=negotiated or manifest.helper_protocol,
                mux_protocol=negotiated,
            )
        mux = self._resolve_mux(target)
        if mux is not None:
            if self._mux_transport_closed(mux):
                return CapabilitySet(
                    **base,
                    operations=frozenset(),
                    available=False,
                    reason="route_not_connected",
                )
            multiplexer = self._mux_multiplexer(mux)
            negotiated = getattr(multiplexer, "negotiated_version", None)
            if negotiated is None:
                return CapabilitySet(
                    **base,
                    operations=frozenset(),
                    available=False,
                    reason="route_not_connected",
                )
            if negotiated < 3:
                return CapabilitySet(
                    **{**base, "data_source_create_v1": False},
                    operations=frozenset(),
                    available=False,
                    reason="unsupported_protocol",
                    protocol=negotiated,
                    mux_protocol=negotiated,
                )
            negotiated_caps = getattr(
                multiplexer, "negotiated_capabilities", None
            )
            if negotiated_caps is None:
                negotiated_caps = manifest.operations
            negotiated_caps_set = frozenset(negotiated_caps)
            operations = frozenset(manifest.operations) & negotiated_caps_set
            data_mounts_supported = (
                manifest.data_mounts_v1
                and {"DATA_PROBE", "DATA_ACTIVATE"} <= negotiated_caps_set
            )
            data_source_create_supported = (
                manifest_source_create
                and "DATA_CREATE_SOURCE" in negotiated_caps_set
            )
            if not operations:
                return CapabilitySet(
                    **{
                        **base,
                        "data_mounts_v1": data_mounts_supported,
                        "data_source_create_v1": data_source_create_supported,
                    },
                    operations=frozenset(),
                    available=False,
                    reason="unsupported_capability",
                    protocol=negotiated,
                    mux_protocol=negotiated,
                )
            return CapabilitySet(
                **{
                    **base,
                    "data_mounts_v1": data_mounts_supported,
                    "data_source_create_v1": data_source_create_supported,
                },
                operations=operations,
                available=True,
                protocol=negotiated,
                mux_protocol=negotiated,
            )
        # Direct transport requires an injected connection/runner and a
        # resolved absolute bundle directory; capabilities reports it locally.
        connection = self._resolve_connection(target)
        deploy_dir = self._resolve_deploy_dir(target)
        runner_ok = (
            self._helper_runner is not None
            or connection is not None
        )
        deploy_ok = bool(deploy_dir) and str(deploy_dir).startswith("/")
        if not runner_ok or not deploy_ok:
            return CapabilitySet(
                **base,
                operations=frozenset(),
                available=False,
                reason="operator_action_required",
            )
        return CapabilitySet(
            **base,
            operations=frozenset(manifest.operations),
            available=True,
        )

    def capabilities(self, target=None) -> CapabilitySet:
        """Return the transport/helper capability view for *target*.

        This is a local view (shipped manifest + negotiated mux/session state);
        it performs no remote command and opens no session.  The returned
        object is also awaitable for async callers.  Gateways that require
        deployed-helper verification use :meth:`deployed_capabilities`.
        """
        target = self._resolve_target(target)
        name = self._target_name(target)
        try:
            manifest = self._get_manifest(target)
        except BundleError:
            return CapabilitySet(
                target=name,
                available=False,
                reason="operator_action_required",
            )
        try:
            contents = load_bundle(self._bundle_source(target))
            digest = contents.digest
        except BundleError:
            digest = None
        return self._capability_set(target, name, manifest, digest=digest)

    @staticmethod
    def _coerce_manifest_value(value, source: str) -> BundleManifest | None:
        if value is None:
            return None
        if isinstance(value, BundleManifest):
            return value
        if isinstance(value, Mapping):
            return _parse_manifest_mapping(source, dict(value))
        if isinstance(value, str):
            value = value.encode("utf-8")
        if isinstance(value, (bytes, bytearray, memoryview)):
            return _parse_deployed_manifest(source, bytes(value))
        raise BundleError(f"unsupported deployed manifest value for {source!r}")

    def _injected_adapter(self) -> bool:
        # In-process/test adapters own the helper directly (session/mux double
        # or injected runner) and may not have a remote connection abstraction.
        return (
            self._helper_runner is not None
            or self._session is not None
            or self._session_provider is not None
            or self._mux is not None
        )

    async def _resolve_deployed_manifest(
        self, target, deploy_dir: str
    ) -> tuple[BundleManifest | None, bool]:
        """Return (manifest, authoritative).

        ``authoritative`` is True when a deployed manifest was actually read
        (or its absence was a real read failure); False means an injected
        adapter without any readable deployed bundle defers to the local view.
        """
        source = "computemcp-deployed"
        if self._deployed_manifest is not None:
            value = self._deployed_manifest
            if callable(value) and not isinstance(value, (BundleManifest, Mapping, bytes, str)):
                value = value(target)
                if inspectlib.isawaitable(value):
                    value = await value
            return self._coerce_manifest_value(value, source), True
        provider = self._deployed_manifest_provider
        if callable(provider):
            try:
                value = provider(target)
                if inspectlib.isawaitable(value):
                    value = await value
            except Exception:  # noqa: BLE001
                value = None
            if value is not None:
                return self._coerce_manifest_value(value, source), True
        reader = self._deployed_manifest_reader
        if callable(reader):
            try:
                value = reader(target, deploy_dir)
            except TypeError:
                value = reader(deploy_dir)
            if inspectlib.isawaitable(value):
                value = await value
            if value is not None:
                return self._coerce_manifest_value(value, source), True
        connection = self._resolve_connection(target)
        # An injected in-process runner/session may use a local deploy dir as
        # its helper root; never use a local filesystem fallback for the
        # default remote transport (helper_runner is unset there).
        if self._injected_adapter():
            manifest_path = posixpath.join(deploy_dir, MANIFEST_NAME)
            try:
                with open(manifest_path, "rb") as handle:
                    data = handle.read(_DEPLOYED_MANIFEST_READ_BYTES)
            except OSError:
                data = None
            if data is not None:
                if len(data) > MAX_HELPER_RESPONSE_BYTES:
                    raise BundleError(
                        f"deployed manifest {manifest_path!r} is oversized"
                    )
                return _parse_deployed_manifest(source, data), True
            if os.path.isdir(deploy_dir):
                raise BundleError(
                    f"deployed manifest {manifest_path!r} is missing"
                )
            if connection is not None:
                return await self._read_remote_manifest(
                    target, connection, deploy_dir
                ), True
            return None, False
        if connection is None:
            raise BundleError("no live route connection to read deployed manifest")
        return await self._read_remote_manifest(
            target, connection, deploy_dir
        ), True

    def _deployed_manifest_bucket(
        self, connection
    ) -> dict[tuple[str, str], object] | None:
        """Return the cache bucket owned by this exact connection object."""
        conn_id = id(connection)
        cache = self._deployed_manifest_cache
        entry = cache.get(conn_id)
        if entry is not None:
            conn_ref, bucket = entry
            if conn_ref() is connection:
                return bucket

        def _evict(ref, *, conn_id=conn_id, cache=cache):
            current = cache.get(conn_id)
            if current is not None and current[0] is ref:
                cache.pop(conn_id, None)

        try:
            conn_ref = weakref.ref(connection, _evict)
        except TypeError:
            # Without weakref support a connection address cannot be safely
            # distinguished after GC; skip caching rather than risk staleness.
            return None
        bucket: dict[tuple[str, str], object] = {}
        cache[conn_id] = (conn_ref, bucket)
        return bucket

    async def _read_remote_manifest(
        self, target, connection, deploy_dir: str
    ) -> BundleManifest:
        name = self._target_name(target)
        key = (name, deploy_dir)
        bucket = self._deployed_manifest_bucket(connection)
        cached = bucket.get(key) if bucket is not None else None
        if isinstance(cached, BundleManifest):
            return cached
        if isinstance(cached, Exception):
            raise cached
        try:
            manifest = await read_deployed_manifest(connection, deploy_dir)
        except Exception as exc:  # noqa: BLE001 - cached read failure
            if bucket is not None:
                bucket[key] = (
                    exc
                    if isinstance(exc, BundleError)
                    else BundleError(str(exc))
                )
            raise
        if bucket is not None:
            bucket[key] = manifest
        return manifest

    async def deployed_capabilities(self, target=None) -> CapabilitySet:
        """Capability view verified from the deployed bundle manifest.

        Unlike :meth:`capabilities` (local shipped manifest only), this reads
        ``bundle-manifest.json`` from the resolved deploy directory through the
        live route connection (or an explicitly injected provider/reader) and
        rejects a deployed parser/protocol contract that differs from the
        gateway's shipped contract.  Injected in-process adapters without a
        readable deployed bundle defer to the local capability view.
        """
        target = self._resolve_target(target)
        name = self._target_name(target)
        deploy_dir_raw = self._resolve_deploy_dir(target)
        if not deploy_dir_raw or not str(deploy_dir_raw).startswith("/"):
            if self._injected_adapter():
                return self.capabilities(target)
            return CapabilitySet(
                target=name,
                available=False,
                reason="unsupported_capability",
                operations=frozenset(),
            )
        deploy_dir = str(deploy_dir_raw)
        try:
            manifest, authoritative = await self._resolve_deployed_manifest(
                target, deploy_dir
            )
        except Exception:  # noqa: BLE001 - fail closed unverified helper
            return CapabilitySet(
                target=name,
                available=False,
                reason="unsupported_capability",
                operations=frozenset(),
            )
        if manifest is None:
            if not authoritative and self._injected_adapter():
                return self.capabilities(target)
            return CapabilitySet(
                target=name,
                available=False,
                reason="unsupported_capability",
                operations=frozenset(),
            )
        try:
            local_manifest = self._get_manifest(target)
        except BundleError:
            return CapabilitySet(
                target=name,
                available=False,
                reason="unsupported_capability",
                operations=frozenset(),
            )
        contract_mismatch = (
            manifest.parser_version != local_manifest.parser_version
            or dict(manifest.parser_versions)
            != dict(local_manifest.parser_versions)
            or manifest.renderer_revision != local_manifest.renderer_revision
            or frozenset(manifest.inspect_kinds)
            != frozenset(local_manifest.inspect_kinds)
        )
        view = self._capability_set(target, name, manifest, digest=None)
        if contract_mismatch:
            return CapabilitySet(
                target=view.target,
                operations=frozenset(),
                inspect_kinds=view.inspect_kinds,
                helper_protocol=view.helper_protocol,
                min_helper_protocol=view.min_helper_protocol,
                renderer_revision=view.renderer_revision,
                parser_version=view.parser_version,
                bundle_revision=view.bundle_revision,
                bundle_digest=view.bundle_digest,
                available=False,
                reason="unsupported_capability",
                protocol=view.protocol,
                mux_protocol=view.mux_protocol,
                helper=view.helper,
                environment_support=view.environment_support,
                job_name_binding_v1=view.job_name_binding_v1,
                stdout_stderr_separated=view.stdout_stderr_separated,
                test_only_estimate=view.test_only_estimate,
                build_manifest_v2=view.build_manifest_v2,
                headless_jobs_v1=view.headless_jobs_v1,
                target_workspace_v1=view.target_workspace_v1,
                data_mounts_v1=view.data_mounts_v1,
                job_artifacts_v1=view.job_artifacts_v1,
                data_source_create_v1=view.data_source_create_v1,
                placement_overrides_v1=view.placement_overrides_v1,
                test_only_placement_verify_v1=(
                    view.test_only_placement_verify_v1
                ),
                derived_clean_v1=view.derived_clean_v1,
                parser_versions=dict(view.parser_versions),
            )
        return view

    # -- public operations ----------------------------------------------

    async def inspect(self, target, request: InspectRequest, *, timeout=None):
        target = self._resolve_target(target)
        if isinstance(request, Mapping):
            filters = request.get("filters")
            if isinstance(filters, Mapping):
                filters = InspectFilters(
                    partition=filters.get("partition"),
                    queue=filters.get("queue"),
                    managed_job_id=filters.get("managed_job_id"),
                    scheduler_id=filters.get("scheduler_id"),
                    cluster=filters.get("cluster"),
                )
            request = InspectRequest(
                request_id=str(request.get("request_id", "")),
                op=str(request.get("op", "INSPECT")),
                kind=str(request.get("kind", "partitions")),
                filters=filters if isinstance(filters, InspectFilters) else InspectFilters(),
                timeout_s=request.get(
                    "timeout_s", DEFAULT_INSPECT_TIMEOUT_S
                ),
                max_output_bytes=request.get(
                    "max_output_bytes", DEFAULT_MAX_OUTPUT_BYTES
                ),
            )
        if not isinstance(request, InspectRequest):
            raise TypeError("inspect() requires an InspectRequest")
        try:
            manifest = self._get_manifest(target)
            payload = _build_inspect_payload(request, manifest)
        except BundleError:
            return _reject("operator_action_required", status="unavailable")
        except _RequestRejected as exc:
            return _reject(exc.code, status=exc.status)
        deadline = (
            timeout
            if timeout is not None
            else self._timeout
            if self._timeout is not None
            else float(request.timeout_s) + 5.0
        )
        return await self._dispatch(
            target,
            "INSPECT",
            request.request_id,
            payload,
            timeout=deadline,
            bucket="inspect",
        )

    async def test_only(self, target, request: TestOnlyRequest, *, timeout=None):
        target = self._resolve_target(target)
        if isinstance(request, Mapping):
            constraints = request.get("constraints")
            if isinstance(constraints, Mapping):
                constraints = dict(constraints)
            request = TestOnlyRequest(
                request_id=str(request.get("request_id", "")),
                op=str(request.get("op", "TEST_ONLY")),
                plan_digest=str(request.get("plan_digest", "")),
                renderer_revision=str(request.get("renderer_revision", "")),
                sbatch_argv=tuple(request.get("sbatch_argv", ()) or ()),
                sbatch_script=request.get("sbatch_script", b""),
                constraints=constraints,
                settings=request.get("settings"),
            )
        if not isinstance(request, TestOnlyRequest):
            raise TypeError("test_only() requires a TestOnlyRequest")
        try:
            manifest = self._get_manifest(target)
            payload = _build_test_only_payload(request, manifest)
        except BundleError:
            return _reject("operator_action_required", status="unavailable")
        except _RequestRejected as exc:
            return _reject(exc.code, status=exc.status)
        deadline = (
            timeout
            if timeout is not None
            else self._timeout
            if self._timeout is not None
            else 15.0
        )
        return await self._dispatch(
            target,
            "TEST_ONLY",
            request.request_id,
            payload,
            timeout=deadline,
            bucket="test_only",
        )

    def _data_capability_available(
        self, target, manifest: BundleManifest, op: str | None = None
    ) -> bool:
        """Return whether the helper advertises the requested data contract."""
        if op == "DATA_CREATE_SOURCE":
            if not manifest.data_source_create_v1:
                return False
            required = {op}
        else:
            if not manifest.data_mounts_v1:
                return False
            required = (
                {op}
                if op is not None
                else {"DATA_PROBE", "DATA_ACTIVATE"}
            )
        if not required <= set(manifest.operations):
            return False
        session = self._resolve_session(target)
        if session is not None:
            _negotiated, caps, refusal = _session_capability_state(session)
            if refusal is not None:
                return False
            if caps is not None and not required <= caps:
                return False
            return True
        mux = self._resolve_mux(target)
        if mux is not None and not self._mux_transport_closed(mux):
            multiplexer = self._mux_multiplexer(mux)
            negotiated = getattr(multiplexer, "negotiated_version", None)
            if isinstance(negotiated, int) and negotiated >= 3:
                caps = getattr(multiplexer, "negotiated_capabilities", None)
                if caps is not None and not required <= frozenset(caps):
                    return False
        return True

    def _data_timeout(self, timeout):
        if timeout is not None:
            return timeout
        if self._timeout is not None:
            return self._timeout
        return 15.0

    async def data_probe(
        self,
        target,
        request: DataProbeRequest | Mapping[str, object] | None = None,
        *,
        timeout=None,
        request_id: str | None = None,
        target_path: str | None = None,
    ):
        target = self._resolve_target(target)
        if request is None:
            request = DataProbeRequest(
                request_id=str(request_id or ""),
                target_path="" if target_path is None else str(target_path),
            )
        elif isinstance(request, Mapping):
            allowed = {"request_id", "op", "target_path"}
            if set(request) - allowed:
                return _reject("unknown_field")
            raw_path = request.get("target_path")
            raw_id = request.get("request_id")
            request = DataProbeRequest(
                request_id=raw_id if isinstance(raw_id, str) else "",
                target_path=raw_path if isinstance(raw_path, str) else "",
                op=(
                    request.get("op")
                    if isinstance(request.get("op"), str)
                    else "DATA_PROBE"
                ),
            )
        if not isinstance(request, DataProbeRequest):
            raise TypeError("data_probe() requires a DataProbeRequest")
        try:
            manifest = self._get_manifest(target)
            if not self._data_capability_available(
                target, manifest, "DATA_PROBE"
            ):
                raise _RequestRejected(
                    "data_capability_missing", status="unsupported"
                )
            payload = _build_data_probe_payload(request, manifest)
        except BundleError:
            return _reject("operator_action_required", status="unavailable")
        except _RequestRejected as exc:
            return _reject(exc.code, status=exc.status)
        return await self._dispatch(
            target,
            "DATA_PROBE",
            request.request_id,
            payload,
            timeout=self._data_timeout(timeout),
            bucket="lifecycle",
        )

    async def data_create_source(
        self,
        target,
        request: DataCreateSourceRequest | Mapping[str, object] | None = None,
        *,
        timeout=None,
        request_id: str | None = None,
        target_path: str | None = None,
        expected_parent: str | None = None,
    ):
        target = self._resolve_target(target)
        if request is None:
            request = DataCreateSourceRequest(
                request_id=str(request_id or ""),
                target_path="" if target_path is None else str(target_path),
                expected_parent=(
                    "" if expected_parent is None else str(expected_parent)
                ),
            )
        elif isinstance(request, Mapping):
            allowed = {
                "request_id",
                "op",
                "target_path",
                "expected_parent",
            }
            if set(request) - allowed:
                return _reject("unknown_field")
            raw_id = request.get("request_id")
            raw_path = request.get("target_path")
            raw_parent = request.get("expected_parent")
            raw_op = request.get("op")
            request = DataCreateSourceRequest(
                request_id=raw_id if isinstance(raw_id, str) else "",
                target_path=raw_path if isinstance(raw_path, str) else "",
                expected_parent=(
                    raw_parent if isinstance(raw_parent, str) else ""
                ),
                op=(
                    raw_op
                    if isinstance(raw_op, str)
                    else "DATA_CREATE_SOURCE"
                ),
            )
        if not isinstance(request, DataCreateSourceRequest):
            raise TypeError(
                "data_create_source() requires a DataCreateSourceRequest"
            )
        try:
            manifest = self._get_manifest(target)
            if not self._data_capability_available(
                target, manifest, "DATA_CREATE_SOURCE"
            ):
                raise _RequestRejected(
                    "data_capability_missing", status="unsupported"
                )
            payload = _build_data_create_source_payload(request, manifest)
        except BundleError:
            return _reject("operator_action_required", status="unavailable")
        except _RequestRejected as exc:
            return _reject(exc.code, status=exc.status)
        return await self._dispatch(
            target,
            "DATA_CREATE_SOURCE",
            request.request_id,
            payload,
            timeout=self._data_timeout(timeout),
            bucket="lifecycle",
        )

    async def data_activate(
        self,
        target,
        request: DataActivateRequest | Mapping[str, object] | None = None,
        *,
        timeout=None,
    ):
        target = self._resolve_target(target)
        if isinstance(request, Mapping):
            allowed = {
                "request_id",
                "op",
                "job_id",
                "deployment_generation",
                "nonce",
                "plan_digest",
                "allowed",
                "reason_code",
                "issued_at",
                "expires_at",
                "settings_path",
            }
            if set(request) - allowed:
                return _reject("unknown_field")
            raw_id = request.get("request_id")
            raw_job = request.get("job_id")
            raw_nonce = request.get("nonce")
            raw_digest = request.get("plan_digest")
            raw_reason = request.get("reason_code")
            raw_settings_path = request.get("settings_path")
            raw_op = request.get("op")
            request = DataActivateRequest(
                request_id=raw_id if isinstance(raw_id, str) else "",
                op=raw_op if isinstance(raw_op, str) else "DATA_ACTIVATE",
                job_id=raw_job if isinstance(raw_job, str) else "",
                deployment_generation=cast(
                    Any, request.get("deployment_generation")
                ),
                nonce=raw_nonce if isinstance(raw_nonce, str) else "",
                plan_digest=raw_digest if isinstance(raw_digest, str) else "",
                allowed=cast(Any, request.get("allowed")),
                reason_code=cast(Any, raw_reason),
                issued_at=cast(Any, request.get("issued_at")),
                expires_at=cast(Any, request.get("expires_at")),
                settings_path=(
                    raw_settings_path
                    if isinstance(raw_settings_path, str)
                    else ""
                ),
            )
        if not isinstance(request, DataActivateRequest):
            raise TypeError("data_activate() requires a DataActivateRequest")
        try:
            manifest = self._get_manifest(target)
            if not self._data_capability_available(
                target, manifest, "DATA_ACTIVATE"
            ):
                raise _RequestRejected(
                    "data_capability_missing", status="unsupported"
                )
            payload = _build_data_activate_payload(request, manifest)
        except BundleError:
            return _reject("operator_action_required", status="unavailable")
        except _RequestRejected as exc:
            return _reject(exc.code, status=exc.status)
        return await self._dispatch(
            target,
            "DATA_ACTIVATE",
            request.request_id,
            payload,
            timeout=self._data_timeout(timeout),
            bucket="lifecycle",
        )

    async def lifecycle(self, target, request: LifecycleRequest, *, timeout=None):
        target = self._resolve_target(target)
        if isinstance(request, Mapping):
            allowed_lifecycle_fields = {
                "request_id",
                "op",
                "plan_digest",
                "managed_job_id",
                "scheduler_id",
                "rounded_walltime_minutes",
                "sbatch_argv",
                "sbatch_script",
                "renderer_revision",
                "constraints",
                "settings",
                "settings_path",
                "timeout_s",
                "partition",
                "cluster",
                "site_user",
                "accounting_lookback_seconds",
                "include_logs",
                "include_data_activation",
                "data_mounts",
                "log_offset",
                "log_limit",
                "artifact_op",
                "artifact_mount",
                "artifact_path",
                "artifact_recursive",
                "artifact_cursor",
                "artifact_entry_limit",
                "artifact_offset",
                "artifact_byte_limit",
                "artifact_version",
                "expected_data_plan_digest",
            }
            unknown_fields = sorted(
                str(key)
                for key in request
                if key not in allowed_lifecycle_fields
            )
            if unknown_fields:
                return _reject("unknown_field")
            request = LifecycleRequest(
                request_id=str(request.get("request_id", "")),
                op=str(request.get("op", "")),
                plan_digest=request.get("plan_digest"),
                managed_job_id=request.get("managed_job_id"),
                scheduler_id=request.get("scheduler_id"),
                rounded_walltime_minutes=request.get("rounded_walltime_minutes"),
                sbatch_argv=request.get("sbatch_argv"),
                sbatch_script=request.get("sbatch_script"),
                renderer_revision=request.get("renderer_revision"),
                constraints=request.get("constraints"),
                settings=request.get("settings"),
                settings_path=request.get("settings_path"),
                timeout_s=request.get("timeout_s"),
                partition=request.get("partition"),
                cluster=request.get("cluster"),
                site_user=request.get("site_user"),
                accounting_lookback_seconds=request.get(
                    "accounting_lookback_seconds"
                ),
                include_logs=request.get("include_logs", False),
                include_data_activation=request.get(
                    "include_data_activation", False
                ),
                data_mounts=request.get("data_mounts"),
                log_offset=request.get("log_offset"),
                log_limit=request.get("log_limit"),
                artifact_op=request.get("artifact_op"),
                artifact_mount=request.get("artifact_mount"),
                artifact_path=request.get("artifact_path"),
                artifact_recursive=request.get("artifact_recursive"),
                artifact_cursor=request.get("artifact_cursor"),
                artifact_entry_limit=request.get("artifact_entry_limit"),
                artifact_offset=request.get("artifact_offset"),
                artifact_byte_limit=request.get("artifact_byte_limit"),
                artifact_version=request.get("artifact_version"),
                expected_data_plan_digest=request.get(
                    "expected_data_plan_digest"
                ),
            )
        if not isinstance(request, LifecycleRequest):
            raise TypeError("lifecycle() requires a LifecycleRequest")
        try:
            manifest = self._get_manifest(target)
            if (
                request.data_mounts is not None
                and not self._data_capability_available(target, manifest)
            ):
                raise _RequestRejected(
                    "data_capability_missing", status="unsupported"
                )
            payload = _build_lifecycle_payload(request, manifest)
        except BundleError:
            return _reject("operator_action_required", status="unavailable")
        except _RequestRejected as exc:
            return _reject(exc.code, status=exc.status)
        if timeout is not None:
            deadline = timeout
        elif self._timeout is not None:
            deadline = self._timeout
        else:
            # Match the mux/helper lifecycle contract instead of the old 15 s
            # generic transport default: a valid timeout_s gets its 5 s grace,
            # and an absent timeout falls back to the 900 s lifecycle budget
            # plus grace (905 s).
            request_timeout_s = request.timeout_s
            if (
                type(request_timeout_s) is int
                and 1 <= request_timeout_s <= 7200
            ):
                deadline = min(7205.0, float(request_timeout_s) + 5.0)
            else:
                deadline = 905.0
        return await self._dispatch(
            target,
            request.op,
            request.request_id,
            payload,
            timeout=deadline,
            bucket="lifecycle",
        )

    # -- cancellation ----------------------------------------------------

    async def cancel_operation(self, request_id: str) -> bool:
        """Cancel an in-flight typed operation by request id, if still active."""
        cancelled = False
        stream = self._active_streams.get(request_id)
        if stream is not None:
            self._cancelled_requests.add(request_id)
            with contextlib.suppress(Exception):
                await stream.reset("cancelled by caller")
            cancelled = True
        task = self._active_tasks.get(request_id)
        if task is not None and not task.done():
            self._cancelled_requests.add(request_id)
            task.cancel()
            cancelled = True
        return cancelled

    # -- dispatch --------------------------------------------------------

    def _semaphores(self, key: object, bucket: str) -> asyncio.Semaphore:
        if bucket == "inspect":
            table = self._inspect_sems
            limit = 4
        elif bucket == "test_only":
            table = self._test_sems
            limit = 1
        else:
            table = self._lifecycle_sems
            limit = 4
        if key not in table:
            table[key] = asyncio.Semaphore(limit)
        return table[key]

    async def _dispatch(
        self,
        target,
        op: str,
        request_id: str,
        payload: Mapping[str, object],
        *,
        timeout: float | None,
        bucket: str,
    ) -> RemoteResult:
        try:
            request_bytes = json.dumps(
                payload,
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            ).encode("utf-8")
        except (TypeError, ValueError):
            return _reject("invalid_request")
        if len(request_bytes) > MAX_HELPER_REQUEST_BYTES:
            return _reject("request_too_large")
        if request_id in self._active_streams or request_id in self._active_tasks:
            return _reject("duplicate_request_id")

        session = self._resolve_session(target)
        if session is not None:
            return await self._dispatch_session(
                session,
                op,
                request_id,
                payload,
                request_bytes,
                timeout=timeout,
                bucket=bucket,
            )
        mux = self._resolve_mux(target)
        if mux is not None:
            return await self._dispatch_mux(
                target,
                mux,
                op,
                request_id,
                request_bytes,
                timeout=timeout,
                bucket=bucket,
            )
        return await self._dispatch_direct(
            target,
            op,
            request_id,
            request_bytes,
            timeout=timeout,
            bucket=bucket,
        )

    async def _dispatch_session(
        self,
        session,
        op: str,
        request_id: str,
        payload: Mapping[str, object],
        request_bytes: bytes,
        *,
        timeout: float | None,
        bucket: str = "lifecycle",
    ) -> RemoteResult:
        negotiated, caps, refusal = _session_capability_state(session)
        if refusal is not None:
            return _reject(
                refusal,
                status=(
                    "unavailable"
                    if refusal == "route_not_connected"
                    else "unsupported"
                ),
            )
        if caps is not None and op not in caps:
            return _reject("unsupported_capability", status="unsupported")

        sem = self._semaphores(("session", id(session)), bucket)

        async def _invoke():
            request = getattr(session, "request", None)
            if not callable(request):
                raise AttributeError("session has no request() method")
            if sem is not None:
                await sem.acquire()
            try:
                return await request(
                    op,
                    dict(payload),
                    request_id=request_id,
                    timeout=timeout,
                )
            finally:
                if sem is not None:
                    sem.release()

        task = asyncio.create_task(_invoke())
        self._active_tasks[request_id] = task
        try:
            try:
                response = await task
            except asyncio.CancelledError:
                if not task.done():
                    task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
                if request_id in self._cancelled_requests:
                    self._cancelled_requests.discard(request_id)
                    return _reject("cancelled", status="inconclusive")
                raise
            except asyncio.TimeoutError:
                return _reject("timeout", status="timeout")
            except Exception as exc:  # noqa: BLE001 - mapped by contract codes
                name = exc.__class__.__name__
                if name in ("HarnessTimeoutError", "TimeoutError"):
                    return _reject("timeout", status="timeout")
                if name == "DuplicateFrameError":
                    return _reject("duplicate_frame", status="inconclusive")
                if name == "UnsupportedProtocolError":
                    return _reject("unsupported_protocol", status="unsupported")
                if name in (
                    "ConnectionClosedError",
                    "RouteNotOpenError",
                    "ConnectionClosed",
                ):
                    return _reject(
                        "route_not_connected", status="unavailable"
                    )
                if isinstance(exc, (json.JSONDecodeError, ValueError, TypeError)):
                    return _reject("malformed_response", status="inconclusive")
                return _reject("transport_error", status="unavailable")
            if isinstance(response, (bytes, bytearray, str)):
                return _parse_remote_response(
                    response,
                    expected_request_id=request_id,
                    max_bytes=self._max_response_bytes,
                )
            if isinstance(response, Mapping):
                try:
                    encoded_response = json.dumps(
                        dict(response),
                        sort_keys=True,
                        separators=(",", ":"),
                        allow_nan=False,
                    ).encode("utf-8")
                except (TypeError, ValueError):
                    return _reject("malformed_response", status="inconclusive")
                return _parse_remote_response(
                    encoded_response,
                    expected_request_id=request_id,
                    max_bytes=self._max_response_bytes,
                )
            return _parse_remote_mapping(
                response, expected_request_id=request_id
            )
        finally:
            self._active_tasks.pop(request_id, None)

    async def _dispatch_mux(
        self,
        target,
        mux,
        op: str,
        request_id: str,
        request_bytes: bytes,
        *,
        timeout: float | None,
        bucket: str,
    ) -> RemoteResult:
        if self._mux_transport_closed(mux):
            return _reject("route_not_connected", status="unavailable")
        multiplexer = self._mux_multiplexer(mux)
        negotiated = getattr(multiplexer, "negotiated_version", None)
        if negotiated is None:
            return _reject("route_not_connected", status="unavailable")
        if negotiated < 3:
            return _reject("unsupported_protocol", status="unsupported")
        caps = getattr(multiplexer, "negotiated_capabilities", None)
        if caps is None:
            try:
                caps = self._get_manifest(target).operations
            except BundleError:
                caps = frozenset()
        if op not in frozenset(caps):
            return _reject("unsupported_capability", status="unsupported")
        sem = self._semaphores(id(multiplexer), bucket)

        async def _perform() -> bytes:
            if sem is not None:
                await sem.acquire()
            try:
                return await multiplexer.typed_request(
                    op,
                    request_id,
                    request_bytes,
                    timeout=timeout,
                    max_response_bytes=self._max_response_bytes,
                    on_stream=lambda stream: self._track_stream(
                        request_id, stream
                    ),
                )
            finally:
                if sem is not None:
                    sem.release()

        task = asyncio.create_task(_perform())
        self._active_tasks[request_id] = task
        try:
            try:
                raw = await task
            except asyncio.CancelledError:
                if not task.done():
                    task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
                if request_id in self._cancelled_requests:
                    self._cancelled_requests.discard(request_id)
                    return _reject("cancelled", status="inconclusive")
                raise
            except asyncio.TimeoutError:
                return _reject("timeout", status="timeout")
            except Exception as exc:  # noqa: BLE001
                from .mux import (
                    ConnectionClosed,
                    MuxError,
                    ResponseTooLarge,
                    StreamReset,
                    UnsupportedOperation,
                )

                if isinstance(exc, UnsupportedOperation):
                    return _reject(exc.code, status="unsupported")
                if isinstance(exc, ResponseTooLarge):
                    return _reject("output_truncated", status="truncated")
                if isinstance(exc, StreamReset):
                    if request_id in self._cancelled_requests:
                        self._cancelled_requests.discard(request_id)
                        return _reject("cancelled", status="inconclusive")
                    return _reject("stream_reset", status="unavailable")
                if isinstance(exc, (ConnectionClosed, MuxError)):
                    return _reject("transport_error", status="unavailable")
                return _reject("transport_error", status="unavailable")
            return _parse_remote_response(
                raw,
                expected_request_id=request_id,
                max_bytes=self._max_response_bytes,
            )
        finally:
            self._active_tasks.pop(request_id, None)
            self._active_streams.pop(request_id, None)

    def _track_stream(self, request_id: str, stream) -> None:
        if stream is None:
            self._active_streams.pop(request_id, None)
        else:
            self._active_streams[request_id] = stream

    @staticmethod
    def _coerce_helper_result(result) -> tuple[int | None, bytes, bytes]:
        if result is None:
            return None, b"", b""
        if isinstance(result, (bytes, bytearray, str)):
            raw = result.encode("utf-8") if isinstance(result, str) else bytes(result)
            return None, raw, b""
        if isinstance(result, Mapping):
            return (
                None,
                json.dumps(
                    dict(result),
                    sort_keys=True,
                    separators=(",", ":"),
                    allow_nan=False,
                ).encode("utf-8"),
                b"",
            )
        if hasattr(result, "stdout") or hasattr(result, "exit_status"):
            stdout = getattr(result, "stdout", b"") or b""
            stderr = getattr(result, "stderr", b"") or b""
            if isinstance(stdout, str):
                stdout = stdout.encode("utf-8")
            if isinstance(stderr, str):
                stderr = stderr.encode("utf-8")
            exit_status = getattr(result, "exit_status", None)
            if isinstance(exit_status, bool) or not isinstance(exit_status, int):
                exit_status = None
            return exit_status, bytes(stdout), bytes(stderr)
        if isinstance(result, tuple) and len(result) >= 3:
            exit_status, stdout, stderr = result[0], result[1], result[2]
            if isinstance(stdout, str):
                stdout = stdout.encode("utf-8")
            if isinstance(stderr, str):
                stderr = stderr.encode("utf-8")
            return (
                exit_status if isinstance(exit_status, int) and not isinstance(exit_status, bool) else None,
                bytes(stdout or b""),
                bytes(stderr or b""),
            )
        raise TypeError("unsupported helper runner result")

    async def _dispatch_direct(
        self,
        target,
        op: str,
        request_id: str,
        request_bytes: bytes,
        *,
        timeout: float | None,
        bucket: str = "lifecycle",
    ) -> RemoteResult:
        connection = self._resolve_connection(target)
        if connection is None and self._helper_runner is None:
            return _reject("route_not_connected", status="unavailable")
        if self._connection_is_closed(connection):
            return _reject("route_not_connected", status="unavailable")
        deploy_dir = self._resolve_deploy_dir(target)
        if not deploy_dir or not str(deploy_dir).startswith("/") or any(
            ch in str(deploy_dir) for ch in ("\x00", "\n", "\r")
        ):
            return _reject("operator_action_required", status="unavailable")
        try:
            helper_argv = slurm_ops_helper_argv(
                deploy_dir, python=self._python
            )
            env = helper_environment(
                tools_dir=self._tools_dir, extra=self._helper_env
            )
        except (BundleError, HelperUnavailable):
            return _reject("operator_action_required", status="unavailable")
        effective_timeout = (
            timeout
            if timeout is not None
            else self._timeout
            if self._timeout is not None
            else 15.0
        )
        runner = self._helper_runner
        if runner is None:
            backend = self._backend
            if backend is not None and hasattr(backend, "run_helper"):
                runner = backend.run_helper
            else:
                runner = run_helper

        sem = self._semaphores(("connection", id(connection)), bucket)

        async def _invoke():
            if sem is not None:
                await sem.acquire()
            try:
                return await runner(
                    connection,
                    helper_argv,
                    stdin=request_bytes,
                    timeout=effective_timeout,
                    env=env,
                    max_output_bytes=self._max_output_bytes,
                )
            finally:
                if sem is not None:
                    sem.release()

        task = asyncio.create_task(_invoke())
        self._active_tasks[request_id] = task
        try:
            try:
                result = await task
            except asyncio.CancelledError:
                if not task.done():
                    task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task
                if request_id in self._cancelled_requests:
                    self._cancelled_requests.discard(request_id)
                    return _reject("cancelled", status="inconclusive")
                raise
            except asyncio.TimeoutError:
                return _reject("timeout", status="timeout")
            except HelperTimeout:
                return _reject("timeout", status="timeout")
            except HelperTruncated:
                return _reject("output_truncated", status="truncated")
            except HelperUnavailable:
                return _reject("operator_action_required", status="unavailable")
            except Exception as exc:  # noqa: BLE001
                name = exc.__class__.__name__
                if name in ("HelperTimeout", "TimeoutError"):
                    return _reject("timeout", status="timeout")
                if name == "HelperTruncated":
                    return _reject("output_truncated", status="truncated")
                if name == "HelperUnavailable":
                    return _reject(
                        "operator_action_required", status="unavailable"
                    )
                return _reject("transport_error", status="unavailable")
            try:
                exit_status, stdout, stderr = self._coerce_helper_result(result)
            except (TypeError, ValueError, UnicodeError):
                return _reject("malformed_response", status="inconclusive")
            except Exception:  # noqa: BLE001 - runner result contract failure
                return _reject("transport_error", status="unavailable")
            if exit_status not in (None, 0):
                detail = stderr.decode("utf-8", errors="replace")
                if (
                    "No such file" in detail
                    or "can't open file" in detail
                    or "not found" in detail
                ):
                    return _reject(
                        "operator_action_required", status="unavailable"
                    )
                if not stdout:
                    return _reject("helper_failed", status="unavailable")
            if not stdout:
                return _reject("malformed_response", status="inconclusive")
            parsed = _parse_remote_response(
                stdout,
                exit_status=exit_status,
                expected_request_id=request_id,
                max_bytes=self._max_response_bytes,
            )
            return parsed
        finally:
            self._active_tasks.pop(request_id, None)


def _validate_binding_argv(
    argv: object, managed_job_id: str
) -> tuple[str, ...]:
    if not isinstance(managed_job_id, str) or not _JOB_ID_RE.fullmatch(
        managed_job_id
    ):
        raise _RequestRejected("invalid_managed_job_id")
    argv_list = _argv_list(argv)
    if not _argv_option_values(argv_list, "parsable"):
        raise _RequestRejected("parsable_required")
    if _argv_option_values(argv_list, "comment"):
        raise _RequestRejected("constraint_mismatch")
    from .slurm_policy import managed_job_name

    expected = managed_job_name(managed_job_id)
    names = _argv_option_values(argv_list, "job-name")
    if len(names) != 1 or names[0] != expected:
        raise _RequestRejected("constraint_mismatch")
    return tuple(argv_list)


class SlurmOpsTransport(TransportClient):
    """Typed transport plus managed-plan helpers for S4b/L2.

    The managed helpers accept frozen :class:`EffectivePlan` /
    :class:`RenderedPlan` objects and never read legacy ``parameters`` such as
    ``sbatch_script`` or ``wrap``.  ``test_plan`` always uses the dedicated
    TEST_ONLY operation; ``submit_plan`` exclusively uses SUBMIT.
    """

    @staticmethod
    def _constraints_from_plan(plan) -> TestConstraints:
        association = getattr(plan, "association", None)
        node = getattr(plan, "node_shape", None)
        account = getattr(association, "account", None)
        qos = getattr(association, "qos", None)
        use_site_account = getattr(association, "use_site_account", False)
        use_site_qos = getattr(association, "use_site_qos", False)
        partition = getattr(plan, "partition", None)
        if not isinstance(use_site_account, bool) or not isinstance(
            use_site_qos, bool
        ):
            raise _RequestRejected("invalid_constraints")
        if use_site_account:
            if account is not None:
                raise _RequestRejected("invalid_constraints")
        elif not isinstance(account, str) or not account:
            # A missing concrete account is only valid when the plan's
            # association explicitly authorizes the site default.
            raise _RequestRejected("site_account_unresolved")
        if use_site_qos:
            if qos is not None:
                raise _RequestRejected("invalid_constraints")
        elif qos is not None and (not isinstance(qos, str) or not qos):
            raise _RequestRejected("invalid_constraints")
        if not isinstance(partition, str) or not partition:
            raise _RequestRejected("invalid_partition")
        resources = getattr(plan, "resources", None)
        nodes = strict_int(getattr(resources, "nodes", None))
        if nodes is None or nodes <= 0:
            raise _RequestRejected("invalid_constraints")

        def _per_node(attr: str, shape_attr: str) -> int:
            total = getattr(resources, attr, None)
            if total is None:
                # node_shape is already a per-node resource vector.
                per_node = strict_int(getattr(node, shape_attr, None))
                if per_node is None or per_node < 0:
                    raise _RequestRejected("invalid_constraints")
                return per_node
            value = strict_int(total)
            if value is None or value < 0:
                raise _RequestRejected("invalid_constraints")
            if attr != "nodes" and value % nodes != 0:
                raise _RequestRejected("invalid_constraints")
            return value if attr == "nodes" else value // nodes

        time_minutes = strict_int(getattr(plan, "walltime_minutes", None))
        if time_minutes is None:
            raise _RequestRejected("invalid_constraints")
        from .slurm_policy import plan_placement_constraints

        placement = plan_placement_constraints(plan)
        return TestConstraints(
            account=account,
            partition=partition,
            qos=qos,
            time_minutes=time_minutes,
            nodes=nodes,
            gpus_per_node=_per_node("gpus", "gpus"),
            cpus_per_node=_per_node("cpus", "cpus"),
            mem_mib_per_node=_per_node("memory_mib", "memory_mib"),
            use_site_account=use_site_account,
            use_site_qos=use_site_qos,
            constraint=placement["constraint"],
            exclude=placement["exclude"],
            nodelist=placement["nodelist"],
            srun_constraint=placement["srun_constraint"],
        )

    @staticmethod
    def _rendered_for_mode(plan, rendered, mode: str):
        candidate = rendered if rendered is not None else getattr(plan, "rendered", None)
        if candidate is None:
            raise _RequestRejected("missing_rendered_plan")
        candidate_argv = _argv_list(
            getattr(candidate, "sbatch_argv", None)
        )
        if mode == "test_only":
            if "--test-only" not in candidate_argv:
                try:
                    from .slurm_policy import render_plan as _render_plan
                except Exception:  # noqa: BLE001
                    raise _RequestRejected("renderer_unavailable") from None
                try:
                    candidate = _render_plan(plan, mode="test_only")
                except Exception:  # noqa: BLE001
                    raise _RequestRejected("invalid_rendered_plan") from None
                candidate_argv = _argv_list(
                    getattr(candidate, "sbatch_argv", None)
                )
        else:
            if getattr(candidate, "mode", None) == "test_only" or "--test-only" in candidate_argv:
                raise _RequestRejected("test_only_not_allowed")
        plan_digest = getattr(plan, "plan_digest", None)
        rendered_digest = getattr(candidate, "plan_digest", None)
        if (
            not isinstance(plan_digest, str)
            or not isinstance(rendered_digest, str)
            or rendered_digest != plan_digest
        ):
            raise _RequestRejected("invalid_rendered_plan")
        renderer_revision = getattr(candidate, "renderer_revision", None)
        if not isinstance(renderer_revision, str) or not renderer_revision:
            raise _RequestRejected("invalid_renderer_revision")
        return candidate

    async def test_plan(
        self,
        target,
        plan,
        *,
        request_id: str,
        rendered=None,
        timeout=None,
    ) -> RemoteResult:
        try:
            candidate = self._rendered_for_mode(plan, rendered, "test_only")
            constraints = self._constraints_from_plan(plan)
            script = getattr(candidate, "sbatch_script", None)
            if not script:
                raise _RequestRejected("invalid_sbatch_script")
            argv = tuple(
                _argv_list(getattr(candidate, "sbatch_argv", None))
            )
            srun_argv = tuple(
                str(item)
                for item in (getattr(candidate, "srun_argv", ()) or ())
            )
            request = TestOnlyRequest(
                request_id=request_id,
                plan_digest=str(getattr(plan, "plan_digest")),
                renderer_revision=str(
                    getattr(candidate, "renderer_revision")
                ),
                sbatch_argv=argv,
                sbatch_script=script,
                constraints=constraints,
                settings={
                    "COMPUTEMCP_SRUN_ARGS": "\n".join(srun_argv)
                },
            )
        except _RequestRejected as exc:
            return _reject(exc.code, status=exc.status)
        return await self.test_only(target, request, timeout=timeout)

    async def submit_plan(
        self,
        target,
        plan,
        *,
        managed_job_id: str,
        request_id: str,
        rendered=None,
        settings: Mapping[str, str] | None = None,
        settings_path: str | None = None,
        timeout_s: int | None = None,
        cluster: str | None = None,
        data_mounts: Mapping[str, object] | None = None,
        timeout=None,
    ) -> RemoteResult:
        try:
            candidate = self._rendered_for_mode(plan, rendered, "submit")
            script = getattr(candidate, "sbatch_script", None)
            if not script:
                raise _RequestRejected("invalid_sbatch_script")
            if not settings or not settings_path:
                raise _RequestRejected("managed_settings_required")
            argv = _validate_binding_argv(
                getattr(candidate, "sbatch_argv", None), managed_job_id
            )
            constraints = self._constraints_from_plan(plan)
            request = LifecycleRequest(
                request_id=request_id,
                op="SUBMIT",
                plan_digest=str(getattr(plan, "plan_digest")),
                managed_job_id=managed_job_id,
                scheduler_id=None,
                rounded_walltime_minutes=int(
                    getattr(plan, "walltime_minutes")
                ),
                sbatch_argv=argv,
                sbatch_script=script,
                renderer_revision=str(
                    getattr(candidate, "renderer_revision")
                ),
                constraints=constraints,
                settings=settings,
                settings_path=settings_path,
                timeout_s=timeout_s,
                partition=constraints.partition,
                cluster=cluster,
                data_mounts=data_mounts,
            )
        except _RequestRejected as exc:
            return _reject(exc.code, status=exc.status)
        return await self.lifecycle(target, request, timeout=timeout)

    async def attach_job(
        self,
        target,
        *,
        request_id: str,
        managed_job_id: str,
        scheduler_id: str,
        plan_digest: str,
        settings: Mapping[str, str] | None,
        settings_path: str | None,
        timeout_s: int | None = None,
        timeout=None,
    ) -> RemoteResult:
        try:
            if not settings or not settings_path:
                raise _RequestRejected("managed_settings_required")
            request = LifecycleRequest(
                request_id=request_id,
                op="ATTACH",
                plan_digest=plan_digest,
                managed_job_id=managed_job_id,
                scheduler_id=scheduler_id,
                settings=settings,
                settings_path=settings_path,
                timeout_s=timeout_s,
            )
        except _RequestRejected as exc:
            return _reject(exc.code, status=exc.status)
        return await self.lifecycle(target, request, timeout=timeout)

    async def detach_job(
        self,
        target,
        *,
        request_id: str,
        managed_job_id: str,
        plan_digest: str | None = None,
        scheduler_id: str | None = None,
        settings: Mapping[str, str] | None,
        settings_path: str | None,
        timeout_s: int | None = None,
        timeout=None,
    ) -> RemoteResult:
        try:
            if not settings or not settings_path:
                raise _RequestRejected("managed_settings_required")
            request = LifecycleRequest(
                request_id=request_id,
                op="DETACH",
                plan_digest=plan_digest,
                managed_job_id=managed_job_id,
                scheduler_id=scheduler_id,
                settings=settings,
                settings_path=settings_path,
                timeout_s=timeout_s,
            )
        except _RequestRejected as exc:
            return _reject(exc.code, status=exc.status)
        return await self.lifecycle(target, request, timeout=timeout)

    async def observe_job(
        self,
        target,
        *,
        request_id: str,
        managed_job_id: str | None = None,
        scheduler_id: str | None = None,
        plan_digest: str | None = None,
        partition: str | None = None,
        cluster: str | None = None,
        site_user: str | None = None,
        accounting_lookback_seconds: int | None = None,
        settings_path: str | None = None,
        include_data_activation: bool = False,
        timeout=None,
    ) -> RemoteResult:
        request = LifecycleRequest(
            request_id=request_id,
            op="OBSERVE",
            plan_digest=plan_digest,
            managed_job_id=managed_job_id,
            scheduler_id=scheduler_id,
            partition=partition,
            cluster=cluster,
            site_user=site_user,
            accounting_lookback_seconds=accounting_lookback_seconds,
            settings_path=settings_path,
            include_data_activation=include_data_activation,
        )
        return await self.lifecycle(target, request, timeout=timeout)

    async def observe_binding(
        self,
        target,
        *,
        request_id: str,
        managed_job_id: str,
        plan_digest: str | None = None,
        partition: str | None = None,
        cluster: str | None = None,
        site_user: str | None = None,
        accounting_lookback_seconds: int | None = None,
        settings_path: str | None = None,
        include_data_activation: bool = False,
        timeout=None,
    ) -> RemoteResult:
        """OBSERVE a managed job by its stable binding when the id is unknown."""
        return await self.observe_job(
            target,
            request_id=request_id,
            managed_job_id=managed_job_id,
            scheduler_id=None,
            plan_digest=plan_digest,
            partition=partition,
            cluster=cluster,
            site_user=site_user,
            accounting_lookback_seconds=accounting_lookback_seconds,
            settings_path=settings_path,
            include_data_activation=include_data_activation,
            timeout=timeout,
        )

    async def cancel_job(
        self,
        target,
        *,
        request_id: str,
        managed_job_id: str | None = None,
        scheduler_id: str | None = None,
        plan_digest: str | None = None,
        partition: str | None = None,
        cluster: str | None = None,
        site_user: str | None = None,
        timeout=None,
    ) -> RemoteResult:
        request = LifecycleRequest(
            request_id=request_id,
            op="CANCEL",
            plan_digest=plan_digest,
            managed_job_id=managed_job_id,
            scheduler_id=scheduler_id,
            partition=partition,
            cluster=cluster,
            site_user=site_user,
        )
        return await self.lifecycle(target, request, timeout=timeout)


# ---------------------------------------------------------------------------
# Module-level convenience entry points (thin wrappers over TransportClient)
# ---------------------------------------------------------------------------


def capabilities(target, **client_kwargs) -> CapabilitySet:
    """Return the transport capability view for *target* (awaitable result)."""
    return TransportClient(target, **client_kwargs).capabilities(target)


async def inspect(
    target, request: InspectRequest, **client_kwargs
) -> RemoteResult:
    return await TransportClient(target, **client_kwargs).inspect(
        target, request
    )


async def test_only(
    target, request: TestOnlyRequest, **client_kwargs
) -> RemoteResult:
    return await TransportClient(target, **client_kwargs).test_only(
        target, request
    )


async def lifecycle(
    target, request: LifecycleRequest, **client_kwargs
) -> RemoteResult:
    return await TransportClient(target, **client_kwargs).lifecycle(
        target, request
    )


async def data_probe(
    target, request: DataProbeRequest | Mapping[str, object], **client_kwargs
) -> RemoteResult:
    return await TransportClient(target, **client_kwargs).data_probe(
        target, request
    )


async def data_create_source(
    target,
    request: DataCreateSourceRequest | Mapping[str, object],
    **client_kwargs,
) -> RemoteResult:
    return await TransportClient(target, **client_kwargs).data_create_source(
        target, request
    )


async def data_activate(
    target, request: DataActivateRequest | Mapping[str, object], **client_kwargs
) -> RemoteResult:
    return await TransportClient(target, **client_kwargs).data_activate(
        target, request
    )
