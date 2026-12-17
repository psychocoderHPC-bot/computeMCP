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

import asyncio
import base64
import binascii
import contextlib
import hashlib
import importlib.resources
import json
import logging
import os
import posixpath
import re
import shlex
import stat as stat_module
import subprocess
from dataclasses import dataclass, field
from typing import Any, Mapping

import asyncssh

from .config import TargetConfig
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
LEGACY_BUNDLE_FILES = (
    "computemcp-provision.sh",
    "computemcp-container.sh",
    "computemcp-job.sh",
    "computemcp-relay.py",
    "computemcp-mux.py",
)
TYPED_HELPER_OPERATIONS = (
    "INSPECT",
    "TEST_ONLY",
    "SUBMIT",
    "OBSERVE",
    "CANCEL",
    "ATTACH",
    "DETACH",
)
HELPER_PROTOCOL_VERSION = 1
#: Hard bounds applied before buffering/sending one helper JSON frame.
MAX_HELPER_REQUEST_BYTES = 65536
MAX_HELPER_RESPONSE_BYTES = 256 * 1024
MAX_SCRIPT_BYTES = 65536
DEFAULT_INSPECT_TIMEOUT_S = 10
DEFAULT_MAX_OUTPUT_BYTES = 262144
# The shipped bundle is the generic container provisioner: it builds and starts
# the container on the login node and, when the target has a scheduler, also
# submits the Slurm allocation.  ``computemcp-container`` is the canonical name;
# ``computemcp-slurm`` is the legacy alias kept for existing configurations.
# Both resolve to the same directory in the ``compute_mcp.bundles`` package, so
# they yield the same content digest.
CANONICAL_BUNDLE = "computemcp-container"
# The shipped directory keeps its historical name, so both source names resolve
# to it and yield the same content digest.
_BUNDLE_DIRS: dict[str, str] = {CANONICAL_BUNDLE: "computemcp-slurm"}
_EXECUTABLE = {
    "computemcp-container.sh",
    "computemcp-job.sh",
    "computemcp-provision.sh",
    "computemcp-slurm-ops.py",
}


class BundleError(Exception):
    """A bundle could not be loaded or deployed."""


def _bundle_dir(source: str) -> str:
    """Map a source name (canonical or legacy alias) to its shipped directory."""
    return _BUNDLE_DIRS.get(source, source)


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
    legacy_actions: tuple[str, ...] = ()
    fixed_tools: tuple[str, ...] = ()
    remote_costs: Mapping[str, int] = field(default_factory=dict)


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


def _parse_manifest(source: str, names: list[str], data_by_name: dict[str, bytes]) -> BundleManifest:
    raw_bytes = data_by_name.get(MANIFEST_NAME)
    if raw_bytes is None:
        raise BundleError(f"bundle {source!r} is missing {MANIFEST_NAME}")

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
    if helper not in names:
        raise BundleError(
            f"bundle {source!r} declares helper {helper!r} but does not ship it"
        )
    helper_protocol = _positive_int("helper_protocol")
    min_protocol = _positive_int("min_helper_protocol")
    if min_protocol > helper_protocol:
        raise BundleError(
            f"bundle {source!r} manifest min_helper_protocol exceeds helper_protocol"
        )
    if helper_protocol != HELPER_PROTOCOL_VERSION:
        raise BundleError(
            f"bundle {source!r} helper protocol {helper_protocol} is unsupported"
        )
    renderer_revision = _string("renderer_revision")
    parser_version = _string("parser_version")
    operations = _string_tuple("operations")
    if frozenset(operations) != frozenset(TYPED_HELPER_OPERATIONS):
        raise BundleError(
            f"bundle {source!r} manifest operations do not match the typed helper"
        )
    if len(set(operations)) != len(operations):
        raise BundleError(
            f"bundle {source!r} manifest operations contain duplicates"
        )
    inspect_kinds = _string_tuple("inspect_kinds")
    if len(set(inspect_kinds)) != len(inspect_kinds):
        raise BundleError(
            f"bundle {source!r} manifest inspect_kinds contain duplicates"
        )
    declared_files = _string_tuple("files")
    if set(declared_files) != set(names):
        raise BundleError(
            f"bundle {source!r} manifest files do not match the shipped bundle: "
            f"declared={sorted(declared_files)!r} actual={sorted(names)!r}"
        )
    for legacy in LEGACY_BUNDLE_FILES:
        if legacy not in names:
            raise BundleError(
                f"bundle {source!r} is missing legacy helper {legacy!r}"
            )
    if MANIFEST_NAME not in names:
        raise BundleError(f"bundle {source!r} is missing {MANIFEST_NAME}")
    legacy_actions = (
        _string_tuple("legacy_actions") if "legacy_actions" in raw else ()
    )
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
        legacy_actions=legacy_actions,
        fixed_tools=fixed_tools,
        remote_costs=remote_costs,
    )


def load_bundle(source: str) -> "BundleContents":
    """Read a shipped bundle, validate its manifest and compute its digest."""
    names, data_by_name = _read_bundle_files(source)
    manifest = _parse_manifest(source, names, data_by_name)
    files_ = [(name, data_by_name[name]) for name in names]
    return BundleContents(tuple(files_), _digest(files_), manifest)


def load_bundle_manifest(source: str = "computemcp-slurm") -> BundleManifest:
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


def resolve_deploy_dir(target: TargetConfig) -> str:
    """Absolute remote directory for the target's bundle.

    An explicit ``bundle.deploy-dir`` wins; otherwise the container
    ``storage-root`` with ``/bundle`` appended.  Load-time validation guarantees
    one of the two is present.
    """
    bundle = target.bundle
    if bundle is None:
        raise BundleError(f"target {target.name!r} has no bundle configured")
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
    target without one uses the deployed helper.  ``deploy_dir`` is the already
    resolved remote directory (``$HOME`` expanded); without it the configured
    value is used verbatim, which the caller must not shell-quote-escape.
    """
    if action == "provision" and target.provision_command:
        return target.provision_command
    if action == "stop" and target.close_command:
        return target.close_command
    if target.bundle is None:
        return ()
    directory = deploy_dir or resolve_deploy_dir(target)
    script = posixpath.join(directory, PROVISION_SCRIPT)
    return ("bash", script, "provision" if action == "provision" else "stop")


async def resolve_remote_dir(conn, path: str, run=None) -> str:
    """Expand a leading ``$HOME``/``~`` in ``path`` using the remote account.

    The gateway does not know the remote home directory, so it asks the login
    node once and substitutes.  An absolute path is returned unchanged.
    """
    if path.startswith("/"):
        return path
    if not (path == "$HOME" or path.startswith("$HOME/") or path == "~" or path.startswith("~/")):
        raise BundleError(f"deploy directory must be absolute or start with $HOME/~: {path!r}")
    run = run or _run
    result = await run(conn, 'printf %s "$HOME"')
    if getattr(result, "exit_status", 1) != 0:
        raise BundleError("could not resolve the remote home directory")
    home = (getattr(result, "stdout", b"") or b"").decode(errors="replace").strip()
    if not home.startswith("/"):
        raise BundleError(f"remote home directory is not absolute: {home!r}")
    remainder = path[1:] if path == "~" else path[len("$HOME") :] if path.startswith("$HOME") else path[1:]
    return home + (remainder or "")


async def ensure_deployed(
    conn,
    target: TargetConfig,
    *,
    sftp_factory=None,
    run=None,
) -> str:
    """Deploy the bundle when needed; return the resolved remote directory.

    ``conn`` is the live route connection.  The SFTP subsystem is the fast path;
    a base64 stream over ``run`` is the fallback.  Marker presence is checked
    first so a repeat connect transfers nothing.
    """
    bundle_cfg = target.bundle
    if bundle_cfg is None:
        return ""
    contents = load_bundle(bundle_cfg.source)
    run = run or _run
    deploy_dir = await resolve_remote_dir(conn, resolve_deploy_dir(target), run)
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


async def _run(conn, command: str, timeout: float = 120.0):
    return await with_channel_open_retry(
        lambda: conn.run(command, check=False, encoding=None, timeout=timeout)
    )


async def _marker_present(conn, deploy_dir: str, marker: str, run) -> bool:
    path = posixpath.join(deploy_dir, marker)
    result = await run(conn, f"test -f {shlex.quote(path)}")
    return getattr(result, "exit_status", 1) == 0


async def _deploy_sftp(factory, conn, deploy_dir, contents: BundleContents, marker: str) -> None:
    async with factory(conn) as sftp:
        await sftp.makedirs(deploy_dir, exist_ok=True)
        for name, data in contents.files:
            path = posixpath.join(deploy_dir, name)
            try:
                info = await sftp.lstat(path)
            except (FileNotFoundError, OSError):
                info = None
            if info is not None and stat_module.S_ISLNK(info.permissions or 0):
                raise BundleError(f"refusing to deploy through symlink: {path}")
            async with sftp.open(path, "wb") as handle:
                await handle.write(data)
            await sftp.chmod(path, 0o700 if name in _EXECUTABLE else 0o600)
        # Remove stale markers only after the new files and marker are in place.
        for entry in await sftp.readdir(deploy_dir):
            name = entry.filename
            if name.startswith(MARKER_PREFIX) and name != marker:
                with contextlib.suppress(Exception):
                    await sftp.remove(posixpath.join(deploy_dir, name))
        async with sftp.open(posixpath.join(deploy_dir, marker), "wb") as handle:
            await handle.write(contents.digest.encode("ascii"))
        await sftp.chmod(posixpath.join(deploy_dir, marker), 0o600)


async def _deploy_shell(conn, deploy_dir: str, contents: BundleContents, marker: str, run) -> None:
    quoted_dir = shlex.quote(deploy_dir)
    result = await run(conn, f"mkdir -p {quoted_dir}")
    if getattr(result, "exit_status", 1) != 0:
        raise BundleError(f"could not create deploy dir {deploy_dir}")
    for name, data in contents.files:
        payload = base64.b64encode(data).decode("ascii")
        path = shlex.quote(posixpath.join(deploy_dir, name))
        mode = "700" if name in _EXECUTABLE else "600"
        # Refuse a planted symlink before writing, matching the SFTP path.
        # `> path` would otherwise follow it outside the deploy directory.
        command = (
            f'[ -L {path} ] && {{ echo "refusing symlink: " {path} >&2; exit 1; }}; '
            f"printf %s {shlex.quote(payload)} | base64 -d > {path} && "
            f"chmod {mode} {path}"
        )
        result = await run(conn, command)
        if getattr(result, "exit_status", 1) != 0:
            raise BundleError(f"could not write {name} to {deploy_dir}")
    marker_path = shlex.quote(posixpath.join(deploy_dir, marker))
    cleanup = (
        f"for f in {quoted_dir}/{MARKER_PREFIX}*; do "
        f'[ -e "$f" ] && [ "$f" != {marker_path} ] && rm -f "$f"; done; true'
    )
    await run(conn, cleanup)
    result = await run(
        conn,
        f"printf %s {shlex.quote(contents.digest)} > {marker_path} && "
        f"chmod 600 {marker_path}",
    )
    if getattr(result, "exit_status", 1) != 0:
        raise BundleError(f"could not write bundle marker in {deploy_dir}")


# ---------------------------------------------------------------------------
# Frozen typed transport contract (helper protocol 1)
# ---------------------------------------------------------------------------

_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_IDENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_JOB_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SCHEDULER_ID_RE = re.compile(r"^[0-9]{1,20}$")
_PLAN_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{8,128}$")
INSPECT_KINDS = frozenset(
    {
        "partitions",
        "jobs",
        "accounting",
        "diagnose",
        "discover_partitions",
        "own_associations",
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
#: exactly the six RemoteResult fields.
_TOLERATED_RESPONSE_EXTRAS = frozenset({"protocol", "request_id", "op"})


@dataclass(frozen=True)
class InspectFilters:
    partition: str | None = None
    queue: str | None = None
    managed_job_id: str | None = None
    scheduler_id: str | None = None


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


@dataclass(frozen=True)
class LifecycleRequest:
    request_id: str
    op: str
    plan_digest: str | None = None
    managed_job_id: str | None = None
    scheduler_id: str | None = None
    correlation_token: str | None = None
    rounded_walltime_minutes: int | None = None
    # CR1 additive SUBMIT fields (helper protocol 1 schema).  The optional
    # renderer_revision/constraints fields let callers carry the rendered plan
    # context for local validation; the v1 helper rejects them as unknown
    # fields on the wire, so the client validates them locally and transmits
    # only the helper-accepted keys.
    sbatch_argv: tuple[str, ...] | list[str] | None = None
    sbatch_script: bytes | str | None = None
    renderer_revision: str | None = None
    constraints: TestConstraints | Mapping[str, object] | None = None
    # CR2 additive managed lifecycle fields.
    settings: Mapping[str, str] | None = None
    settings_path: str | None = None
    timeout_s: int | None = None


@dataclass(frozen=True)
class RemoteResult:
    status: str
    code: str = ""
    records: tuple[Mapping[str, object], ...] = ()
    observed_at: str | None = None
    parser_version: str = ""
    remote_cost: int = 0

    def to_dict(self) -> dict[str, object]:
        return {
            "status": self.status,
            "code": self.code,
            "records": [dict(record) for record in self.records],
            "observed_at": self.observed_at,
            "parser_version": self.parser_version,
            "remote_cost": int(self.remote_cost),
        }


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
        stripped = line.lstrip(" \t")
        if stripped[:7].upper() == "#SBATCH":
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
    optional = {"use_site_account", "use_site_qos"}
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
    result: dict[str, object] = {
        "account": account,
        "partition": partition,
        "qos": qos,
        "use_site_account": use_site_account,
        "use_site_qos": use_site_qos,
    }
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
    allowed_kinds = (
        set(manifest.inspect_kinds) | set(INSPECT_KINDS)
    )
    if not isinstance(request.kind, str) or request.kind not in allowed_kinds:
        raise _RequestRejected("unsupported_kind", status="unsupported")
    filters = request.filters
    if isinstance(filters, Mapping):
        filters = InspectFilters(
            partition=filters.get("partition"),
            queue=filters.get("queue"),
            managed_job_id=filters.get("managed_job_id"),
            scheduler_id=filters.get("scheduler_id"),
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
    return {
        "protocol_version": HELPER_PROTOCOL_VERSION,
        "request_id": request.request_id,
        "op": "INSPECT",
        "kind": request.kind,
        "filters": {
            "partition": partition,
            "queue": queue,
            "managed_job_id": managed_job_id,
            "scheduler_id": scheduler_id,
        },
        "timeout_s": request.timeout_s,
        "max_output_bytes": request.max_output_bytes,
    }


def _build_test_only_payload(
    request: "TestOnlyRequest", manifest: BundleManifest
) -> dict[str, object]:
    if not isinstance(request.request_id, str) or not _REQUEST_ID_RE.match(
        request.request_id
    ):
        raise _RequestRejected("invalid_request_id")
    if request.op != "TEST_ONLY":
        raise _RequestRejected("unsupported_operation", status="unsupported")
    plan_digest = _validate_plan_digest(request.plan_digest, required=True)
    renderer_revision = request.renderer_revision
    if not isinstance(renderer_revision, str) or not renderer_revision:
        raise _RequestRejected("invalid_renderer_revision")
    if renderer_revision != manifest.renderer_revision:
        raise _RequestRejected("renderer_revision_mismatch")
    constraints = _constraints_dict(request.constraints)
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
    }


_MANAGED_SETTINGS_KEY_RE = re.compile(r"^COMPUTEMCP_[A-Z0-9_]{1,64}$")
_MANAGED_SETTINGS_MULTILINE = frozenset(
    {
        "COMPUTEMCP_SBATCH_ARGS",
        "COMPUTEMCP_SRUN_ARGS",
        "COMPUTEMCP_PROVISION_ENV",
    }
)
_MANAGED_PATH_RE = re.compile(r"^/[A-Za-z0-9._/@+=-]*$")
_LIFECYCLE_MAX_TIMEOUT = 7200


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
        if not isinstance(key, str) or not _MANAGED_SETTINGS_KEY_RE.match(key):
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
    correlation_token = _validate_optional_ident(
        request.correlation_token,
        re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$"),
        "invalid_correlation_token",
    )
    rounded = request.rounded_walltime_minutes
    if rounded is not None and (
        isinstance(rounded, bool)
        or not isinstance(rounded, int)
        or not 1 <= rounded <= 525600
    ):
        raise _RequestRejected("invalid_rounded_walltime")
    timeout_s = _validate_lifecycle_timeout(request.timeout_s)
    if op in ("OBSERVE", "CANCEL"):
        if (
            request.sbatch_argv is not None
            or request.sbatch_script is not None
            or request.settings is not None
            or request.settings_path is not None
            or timeout_s is not None
        ):
            raise _RequestRejected("unknown_field")
        if op == "OBSERVE":
            if scheduler_id is None and (
                managed_job_id is None or correlation_token is None
            ):
                # Additive protocol-1 binding recovery: OBSERVE may omit the
                # scheduler id only when the gateway-generated managed binding
                # (managed job id + correlation token) is supplied.
                raise _RequestRejected("missing_required_filter")
        elif scheduler_id is None:
            raise _RequestRejected("missing_required_filter")
        return {
            "protocol_version": HELPER_PROTOCOL_VERSION,
            "request_id": request.request_id,
            "op": op,
            "plan_digest": plan_digest,
            "managed_job_id": managed_job_id,
            "scheduler_id": scheduler_id,
            "correlation_token": correlation_token,
            "rounded_walltime_minutes": rounded,
        }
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
        if correlation_token is None:
            raise _RequestRejected("missing_correlation_token")
        if rounded is None:
            raise _RequestRejected("missing_rounded_walltime")
        if request.scheduler_id is not None:
            raise _RequestRejected("invalid_scheduler_id")
        renderer_revision = request.renderer_revision
        if not isinstance(renderer_revision, str) or not renderer_revision:
            raise _RequestRejected("invalid_renderer_revision")
        if renderer_revision != manifest.renderer_revision:
            raise _RequestRejected("renderer_revision_mismatch")
        use_site_account = False
        use_site_qos = False
        constraints_given = request.constraints is not None
        if constraints_given:
            constraints = _constraints_dict(request.constraints)
            use_site_account = bool(constraints["use_site_account"])
            use_site_qos = bool(constraints["use_site_qos"])
        argv = _argv_list(request.sbatch_argv)
        if any(arg.split("=", 1)[0] == "--test-only" for arg in argv):
            raise _RequestRejected("test_only_not_allowed")
        if not _argv_option_values(argv, "parsable"):
            raise _RequestRejected("parsable_required")
        comments = _argv_option_values(argv, "comment")
        if len(comments) != 1 or comments[0] != correlation_token:
            raise _RequestRejected("correlation_mismatch")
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
            "correlation_token": correlation_token,
            "rounded_walltime_minutes": rounded,
            "renderer_revision": renderer_revision,
            "sbatch_argv": argv,
            "sbatch_script": script,
            "settings": settings,
            "settings_path": settings_path,
        }
        if timeout_s is not None:
            payload["timeout_s"] = timeout_s
        if constraints_given:
            payload["use_site_account"] = use_site_account
            payload["use_site_qos"] = use_site_qos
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
    payload = {
        "protocol_version": HELPER_PROTOCOL_VERSION,
        "request_id": request.request_id,
        "op": op,
        "plan_digest": plan_digest,
        "managed_job_id": managed_job_id,
        "scheduler_id": scheduler_id,
        "correlation_token": correlation_token,
        "rounded_walltime_minutes": rounded,
        "settings": settings,
        "settings_path": settings_path,
    }
    if timeout_s is not None:
        payload["timeout_s"] = timeout_s
    return payload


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
    keys = set(body)
    unknown = keys - allowed - _TOLERATED_RESPONSE_EXTRAS
    if unknown or not allowed.issubset(keys):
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
    )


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
    if any(byte < 0x09 or (0x0D < byte < 0x20) for byte in raw):
        return RemoteResult(
            status="inconclusive",
            code="malformed_response",
            parser_version="transport",
        )
    try:
        text = raw.decode("utf-8")
        body = json.loads(
            text,
            object_pairs_hook=_reject_duplicate_json_keys,
            parse_constant=_reject_json_constant,
        )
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
        return None, frozenset(), "operator_action_required"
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
        return source or "computemcp-slurm"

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

    def _mux_state(self, target):
        mux = self._resolve_mux(target)
        if mux is None:
            return None, None, "operator_action_required"
        transport = getattr(mux, "is_alive", None)
        if callable(transport) and not transport():
            return None, None, "operator_action_required"
        multiplexer = self._mux_multiplexer(mux)
        negotiated = getattr(multiplexer, "negotiated_version", None)
        if negotiated is None:
            return None, None, "operator_action_required"
        return mux, multiplexer, None

    # -- capabilities ----------------------------------------------------

    def capabilities(self, target=None) -> CapabilitySet:
        """Return the transport/helper capability view for *target*.

        This is a local view (shipped manifest + negotiated mux/session state);
        it performs no remote command and opens no session.  The returned
        object is also awaitable for async callers.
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
        )
        session = self._resolve_session(target)
        if session is not None:
            negotiated, caps, refusal = _session_capability_state(session)
            if refusal is not None:
                return CapabilitySet(
                    **base,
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
            if not operations:
                return CapabilitySet(
                    **base,
                    operations=frozenset(),
                    available=False,
                    reason="unsupported_capability",
                    protocol=negotiated or manifest.helper_protocol,
                    mux_protocol=negotiated,
                )
            return CapabilitySet(
                **base,
                operations=operations,
                available=True,
                protocol=negotiated or manifest.helper_protocol,
                mux_protocol=negotiated,
            )
        mux = self._resolve_mux(target)
        if mux is not None:
            transport_ok = getattr(mux, "is_alive", None)
            if callable(transport_ok) and not transport_ok():
                return CapabilitySet(
                    **base,
                    operations=frozenset(),
                    available=False,
                    reason="operator_action_required",
                )
            multiplexer = self._mux_multiplexer(mux)
            negotiated = getattr(multiplexer, "negotiated_version", None)
            if negotiated is None:
                return CapabilitySet(
                    **base,
                    operations=frozenset(),
                    available=False,
                    reason="operator_action_required",
                )
            if negotiated < 3:
                return CapabilitySet(
                    **base,
                    operations=frozenset(),
                    available=False,
                    reason="unsupported_protocol",
                    protocol=negotiated,
                    mux_protocol=negotiated,
                )
            negotiated_caps = getattr(
                multiplexer,
                "negotiated_capabilities",
                frozenset(manifest.operations),
            )
            operations = frozenset(manifest.operations) & frozenset(
                negotiated_caps
            )
            if not operations:
                return CapabilitySet(
                    **base,
                    operations=frozenset(),
                    available=False,
                    reason="unsupported_capability",
                    protocol=negotiated,
                    mux_protocol=negotiated,
                )
            return CapabilitySet(
                **base,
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

    async def lifecycle(self, target, request: LifecycleRequest, *, timeout=None):
        target = self._resolve_target(target)
        if isinstance(request, Mapping):
            request = LifecycleRequest(
                request_id=str(request.get("request_id", "")),
                op=str(request.get("op", "")),
                plan_digest=request.get("plan_digest"),
                managed_job_id=request.get("managed_job_id"),
                scheduler_id=request.get("scheduler_id"),
                correlation_token=request.get("correlation_token"),
                rounded_walltime_minutes=request.get("rounded_walltime_minutes"),
                sbatch_argv=request.get("sbatch_argv"),
                sbatch_script=request.get("sbatch_script"),
                renderer_revision=request.get("renderer_revision"),
                constraints=request.get("constraints"),
                settings=request.get("settings"),
                settings_path=request.get("settings_path"),
                timeout_s=request.get("timeout_s"),
            )
        if not isinstance(request, LifecycleRequest):
            raise TypeError("lifecycle() requires a LifecycleRequest")
        try:
            manifest = self._get_manifest(target)
            payload = _build_lifecycle_payload(request, manifest)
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
        table = self._inspect_sems if bucket == "inspect" else self._test_sems
        if key not in table:
            table[key] = asyncio.Semaphore(4 if bucket == "inspect" else 1)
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
            return _reject(refusal, status="unsupported")
        if caps is not None and op not in caps:
            return _reject("unsupported_capability", status="unsupported")

        sem = (
            self._semaphores(("session", id(session)), bucket)
            if bucket in ("inspect", "test_only")
            else None
        )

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
                        "operator_action_required", status="unavailable"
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
            return _parse_remote_mapping(
                response, expected_request_id=request_id
            )
        finally:
            self._active_tasks.pop(request_id, None)

    async def _dispatch_mux(
        self,
        mux,
        op: str,
        request_id: str,
        request_bytes: bytes,
        *,
        timeout: float | None,
        bucket: str,
    ) -> RemoteResult:
        transport_ok = getattr(mux, "is_alive", None)
        if callable(transport_ok) and not transport_ok():
            return _reject("operator_action_required", status="unavailable")
        multiplexer = self._mux_multiplexer(mux)
        negotiated = getattr(multiplexer, "negotiated_version", None)
        if negotiated is None:
            return _reject("operator_action_required", status="unavailable")
        if negotiated < 3:
            return _reject("unsupported_protocol", status="unsupported")
        caps = getattr(
            multiplexer, "negotiated_capabilities", frozenset()
        )
        if op not in frozenset(caps):
            return _reject("unsupported_capability", status="unsupported")
        sem = (
            self._semaphores(id(multiplexer), bucket)
            if bucket in ("inspect", "test_only")
            else None
        )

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
            return _reject("operator_action_required", status="unavailable")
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

        sem = (
            self._semaphores(("connection", id(connection)), bucket)
            if bucket in ("inspect", "test_only")
            else None
        )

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
            exit_status, stdout, stderr = self._coerce_helper_result(result)
            if not stdout:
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
                    return _reject("helper_failed", status="unavailable")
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
    argv: tuple[str, ...], correlation_token: str
) -> None:
    if not isinstance(correlation_token, str) or not re.match(
        r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$", correlation_token
    ):
        raise _RequestRejected("invalid_correlation_token")
    if not argv:
        raise _RequestRejected("invalid_sbatch_argv")
    if not _argv_option_values(list(argv), "parsable"):
        raise _RequestRejected("parsable_required")
    comments = _argv_option_values(list(argv), "comment")
    if len(comments) != 1 or comments[0] != correlation_token:
        raise _RequestRejected("correlation_mismatch")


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
        nodes = int(getattr(resources, "nodes", 0) or 0)
        if nodes <= 0:
            raise _RequestRejected("invalid_constraints")

        def _per_node(attr: str, shape_attr: str) -> int:
            total = getattr(resources, attr, None)
            if total is None:
                total = getattr(node, shape_attr, None)
            if total is None:
                raise _RequestRejected("invalid_constraints")
            value = int(total)
            if attr != "nodes" and value % nodes != 0:
                raise _RequestRejected("invalid_constraints")
            return value if attr == "nodes" else value // nodes

        return TestConstraints(
            account=account,
            partition=partition,
            qos=qos,
            time_minutes=int(getattr(plan, "walltime_minutes")),
            nodes=nodes,
            gpus_per_node=_per_node("gpus", "gpus"),
            cpus_per_node=_per_node("cpus", "cpus"),
            mem_mib_per_node=_per_node("memory_mib", "memory_mib"),
            use_site_account=use_site_account,
            use_site_qos=use_site_qos,
        )

    @staticmethod
    def _rendered_for_mode(plan, rendered, mode: str):
        candidate = rendered if rendered is not None else getattr(plan, "rendered", None)
        if candidate is None:
            raise _RequestRejected("missing_rendered_plan")
        if mode == "test_only":
            has_flag = "--test-only" in tuple(
                getattr(candidate, "sbatch_argv", ())
            )
            if not has_flag:
                try:
                    from .slurm_policy import render_plan as _render_plan
                except Exception:  # noqa: BLE001
                    raise _RequestRejected("renderer_unavailable") from None
                candidate = _render_plan(plan, mode="test_only")
        else:
            if getattr(candidate, "mode", None) == "test_only" or "--test-only" in tuple(
                getattr(candidate, "sbatch_argv", ())
            ):
                raise _RequestRejected("test_only_not_allowed")
        plan_digest = getattr(plan, "plan_digest", None)
        rendered_digest = getattr(candidate, "plan_digest", None)
        if (
            isinstance(plan_digest, str)
            and isinstance(rendered_digest, str)
            and rendered_digest != plan_digest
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
            request = TestOnlyRequest(
                request_id=request_id,
                plan_digest=str(getattr(plan, "plan_digest")),
                renderer_revision=str(
                    getattr(candidate, "renderer_revision")
                ),
                sbatch_argv=tuple(getattr(candidate, "sbatch_argv")),
                sbatch_script=script,
                constraints=constraints,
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
        correlation_token: str,
        request_id: str,
        rendered=None,
        settings: Mapping[str, str] | None = None,
        settings_path: str | None = None,
        timeout_s: int | None = None,
        timeout=None,
    ) -> RemoteResult:
        try:
            candidate = self._rendered_for_mode(plan, rendered, "submit")
            script = getattr(candidate, "sbatch_script", None)
            if not script:
                raise _RequestRejected("invalid_sbatch_script")
            if not settings or not settings_path:
                raise _RequestRejected("managed_settings_required")
            argv = tuple(getattr(candidate, "sbatch_argv"))
            _validate_binding_argv(argv, correlation_token)
            constraints = self._constraints_from_plan(plan)
            request = LifecycleRequest(
                request_id=request_id,
                op="SUBMIT",
                plan_digest=str(getattr(plan, "plan_digest")),
                managed_job_id=managed_job_id,
                scheduler_id=None,
                correlation_token=correlation_token,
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
        correlation_token: str | None = None,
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
                correlation_token=correlation_token,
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
        correlation_token: str | None = None,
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
                correlation_token=correlation_token,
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
        correlation_token: str | None = None,
        timeout=None,
    ) -> RemoteResult:
        request = LifecycleRequest(
            request_id=request_id,
            op="OBSERVE",
            plan_digest=plan_digest,
            managed_job_id=managed_job_id,
            scheduler_id=scheduler_id,
            correlation_token=correlation_token,
        )
        return await self.lifecycle(target, request, timeout=timeout)

    async def observe_binding(
        self,
        target,
        *,
        request_id: str,
        managed_job_id: str,
        correlation_token: str,
        plan_digest: str | None = None,
        timeout=None,
    ) -> RemoteResult:
        """OBSERVE a managed job by its stable binding when the id is unknown."""
        return await self.observe_job(
            target,
            request_id=request_id,
            managed_job_id=managed_job_id,
            scheduler_id=None,
            plan_digest=plan_digest,
            correlation_token=correlation_token,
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
        timeout=None,
    ) -> RemoteResult:
        request = LifecycleRequest(
            request_id=request_id,
            op="CANCEL",
            plan_digest=plan_digest,
            managed_job_id=managed_job_id,
            scheduler_id=scheduler_id,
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
