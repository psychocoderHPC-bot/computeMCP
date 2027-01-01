# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Read-only ``computeMCP-slurm`` shim and shared Slurm interface helpers.

The shim is a thin convenience wrapper around the same authenticated gateway
HTTP contract used by ``computeMCP-gatewayctl`` and the MCP bridge.  It parses
only the documented flags locally, never invokes a shell or a native Slurm
binary, and never forwards its bearer token to a remote job.  All authority,
filtering, sanitization and scheduler access remain in the gateway.
"""

from __future__ import annotations

import argparse
import ast
import asyncio
import json
import os
import re
import sys
import urllib.parse
from collections.abc import Mapping, Sequence
from typing import Any

import aiohttp

from . import placement as placement_module
from .config import ConfigError, validate_target_name

#: Closed set of inspection operations accepted by ``POST /v1/targets/T/slurm``.
INSPECTION_OPERATIONS: tuple[str, ...] = (
    "partitions",
    "jobs",
    "accounting",
    "diagnose",
    "discover_partitions",
    "own_associations",
    "nodes",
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
_ALLOWED_OVERRIDE_MODES = (
    "gpu-proportional",
    "cpu-proportional",
    "full",
    "exclusive",
)
_ALLOWED_ASSOCIATION_KEYS = frozenset(
    {"account", "qos", "use-site-account", "use-site-qos"}
)
_FORBIDDEN_COMMANDS = {
    "sbatch": (
        "sbatch is not available through computeMCP-slurm. Use the managed "
        "operator command 'computeMCP-gatewayctl target-sbatch TARGET "
        "[--queue QUEUE] [--environment ENVIRONMENT] [--dry-run]' or the "
        "managed MCP tools "
        "(computeMCP_job_preview / computeMCP_job_start / "
        "computeMCP_job_test); this shim never calls a native sbatch."
    ),
    "srun": (
        "srun is not available through computeMCP-slurm. Start a managed "
        "allocation with 'computeMCP-gatewayctl target-sbatch' or "
        "computeMCP_job_start, then run commands through managed exec/session "
        "tools; no native srun fallback exists."
    ),
    "salloc": (
        "salloc interactive allocations are not available through "
        "computeMCP-slurm. Use a managed private job plus managed sessions; "
        "no native salloc fallback exists."
    ),
    "scancel": (
        "scancel is not available through computeMCP-slurm. Use the "
        "computeMCP_job_stop(job_id) MCP tool (managed computeMCP IDs only); "
        "no native scancel fallback exists."
    ),
    "scontrol": (
        "scontrol is not available through computeMCP-slurm. Use "
        "'computeMCP-gatewayctl slurm-inspect' / computeMCP_slurm for the "
        "restricted views; no native scontrol fallback exists."
    ),
    "sacctmgr": (
        "sacctmgr is not available through computeMCP-slurm. Association "
        "discovery uses computeMCP_slurm operation own_associations when "
        "granted; no native sacctmgr fallback exists."
    ),
}

_QUEUE_HEADER = (
    "PARTITION",
    "QUEUES",
    "STATE",
    "NODES",
    "IDLE",
    "MIXED",
    "ALLOC",
    "UNAVAIL",
    "UNKNOWN",
    "CPUS",
    "GPUS",
    "MEM_MIB",
    "TIME_LIMIT",
)
_JOBS_HEADER = (
    "MANAGED_JOB_ID",
    "SCHEDULER_ID",
    "STATE",
    "PARTITION",
    "QUEUE",
    "JOB_NAME",
    "NODES",
    "CPUS",
    "TIME",
    "NODELIST",
    "REASON",
    "ESTIMATED_START",
)
_ACCOUNTING_HEADER = (
    "MANAGED_JOB_ID",
    "SCHEDULER_ID",
    "STATE",
    "PARTITION",
    "ACCOUNT",
    "ELAPSED",
    "EXIT_CODE",
    "START",
    "END",
    "NODE_LIST",
    "TIMED_OUT",
    "DERIVED_EXIT_CODE",
    "REASON",
)
_ASSOCIATIONS_HEADER = (
    "ACCOUNT",
    "PARTITION",
    "QOS",
    "DEFAULT_QOS",
    "MAX_NODES",
)
_DIAGNOSE_HEADER = (
    "JOB_ID",
    "STATE",
    "REASON",
    "ESTIMATED_START",
    "OBSERVED_AT",
    "UNAVAILABLE",
    "STALE",
    "SUGGESTION",
)
_NODES_HEADER = (
    "NODE",
    "PARTITION",
    "QUEUES",
    "STATE",
    "STATE_FLAGS",
    "UNAVAILABLE",
    "PARTITION_STATE",
    "REASON",
    "CPUS",
    "MEMORY_MIB",
    "GRES",
    "GPUS",
    "GPU_COUNT",
    "FEATURES",
)


MULTI_NODE_SCOPE_FIELD = "multi_node_scope"


def multi_node_scope_notice(nodes: object) -> str | None:
    """Describe multi-node admission versus first-node container launch."""
    if isinstance(nodes, bool) or not isinstance(nodes, int) or nodes <= 1:
        return None
    return (
        f"Allocation reserves {nodes} nodes; the computeMCP container and "
        "relay launch on the first allocated node only (per-node container "
        "steps and system MPI are deferred)."
    )


def attach_multi_node_scope(result: object, nodes: object) -> object:
    """Add additive multi-node scope wording to a result mapping."""
    notice = multi_node_scope_notice(nodes)
    if notice is None or not isinstance(result, dict):
        return result
    out = dict(result)
    out.setdefault(MULTI_NODE_SCOPE_FIELD, notice)
    return out


_SHAPE_NODES_RE = re.compile(r"^nodes=([0-9]+)(?:,|$)")
_REPORT_OVERRIDES_RE = re.compile(r"\boverrides=(\{[^{}\n]*\})")


def _nodes_from_tested_shapes(shapes: object) -> int | None:
    """Read nodes from the documented ``tested_shapes`` schema labels."""
    if not isinstance(shapes, (list, tuple)) or not shapes:
        return None
    found: set[int] = set()
    for item in shapes:
        if not isinstance(item, str):
            return None
        match = _SHAPE_NODES_RE.match(item)
        if match is None:
            return None
        nodes = int(match.group(1))
        if nodes <= 0:
            return None
        found.add(nodes)
    if len(found) != 1:
        return None
    return next(iter(found))


def _nodes_from_report_overrides(artifacts: object) -> int | None:
    """Read the requested node override from the documented report lines."""
    if not isinstance(artifacts, Mapping):
        return None
    report = artifacts.get("report")
    if not isinstance(report, str) or not report:
        return None
    found: set[int] = set()
    for match in _REPORT_OVERRIDES_RE.findall(report):
        try:
            parsed = ast.literal_eval(match)
        except (ValueError, SyntaxError):
            continue
        if not isinstance(parsed, Mapping) or "nodes" not in parsed:
            continue
        nodes = parsed.get("nodes")
        if isinstance(nodes, bool) or not isinstance(nodes, int) or nodes <= 0:
            return None
        found.add(nodes)
    if len(found) != 1:
        return None
    return next(iter(found))


def _draft_revision_nodes(body: Mapping[str, object], artifacts: object) -> int | None:
    """Derive the allocation node count from the DraftRevision schema only.

    ``DraftRevision.to_dict()`` has no top-level ``nodes`` field.  The real
    payload exposes the tested shape labels and an artifact report that records
    the requested overrides; unknown/legacy keys are deliberately ignored so
    unsupported payloads never produce a false multi-node notice.
    """
    tested = _nodes_from_tested_shapes(body.get("tested_shapes"))
    reported = _nodes_from_report_overrides(artifacts)
    if tested is not None and reported is not None and tested != reported:
        return None
    return tested if tested is not None else reported


class InterfaceError(ValueError):
    """Stable local validation error for a new Slurm interface request."""

    def __init__(
        self, code: str, message: str, retry_after: int | None = None
    ) -> None:
        self.code = code
        self.message = message
        self.retry_after = retry_after
        super().__init__(message)

    def to_dict(self) -> dict[str, object]:
        payload: dict[str, object] = {
            "code": self.code,
            "message": self.message,
        }
        if self.retry_after is not None:
            payload["retry_after"] = self.retry_after
        return payload


class GatewayHTTPError(RuntimeError):
    """A gateway HTTP error carrying a sanitized structured payload."""

    def __init__(self, status: int, payload: Mapping[str, object]) -> None:
        self.status = status
        self.payload = dict(payload)
        super().__init__(json.dumps(self.payload, sort_keys=True))


def _invalid(message: str) -> InterfaceError:
    return InterfaceError("invalid_request", message)


def _nonempty_str(value: object, field: str) -> str:
    if not isinstance(value, str) or not value:
        raise _invalid(f"{field} must be a non-empty string")
    return value


def validate_environment_name(value: object) -> str | None:
    """Validate an optional queue-local environment selector.

    Uses the same literal name grammar as target names and rejects wildcards
    so a malformed selector can never reach the gateway or be dropped.
    """
    if value is None:
        return None
    if not isinstance(value, str) or not value or "*" in value:
        raise _invalid("'environment' must be a valid environment name")
    try:
        return validate_target_name(value)
    except ConfigError as exc:
        raise _invalid("'environment' must be a valid environment name") from exc


def validate_target_selector(value: object, field: str = "target") -> str:
    """Validate a target or preset-alias selector before any HTTP request.

    Physical target names and preset aliases share the target identifier
    grammar (literal dots are allowed via quoted TOML components).  This only
    checks syntax; authorization and alias resolution stay in the gateway.
    """
    if not isinstance(value, str) or not value:
        raise _invalid(f"'{field}' must be a valid target or alias name")
    try:
        return validate_target_name(value)
    except ConfigError as exc:
        raise _invalid(f"'{field}' must be a valid target or alias name") from exc


def validate_data_handles(value: object) -> tuple[str, ...]:
    """Validate and normalize an explicit data-handle selection.

    ``None``/empty normalizes to an empty selection.  Invalid identifiers,
    wrong containers/types, duplicates and selections above the contract limit
    raise ``InterfaceError("invalid_request", ...)`` like every other local
    interface field.
    """
    if value is None:
        return ()
    try:
        from .schemas.data import normalize_handles
    except ImportError as exc:  # pragma: no cover - contract module ships with gateway
        raise _invalid("data_handles are not supported by this installation") from exc
    try:
        normalized = normalize_handles(value)
    except (ValueError, TypeError) as exc:
        message = str(exc).strip().splitlines()[0] if str(exc).strip() else ""
        if message:
            raise _invalid(f"invalid data_handles: {message}") from exc
        raise _invalid("invalid data_handles") from exc
    if not isinstance(normalized, tuple) or any(
        not isinstance(item, str) or not item for item in normalized
    ):
        raise _invalid("invalid data_handles")
    return normalized


def validate_overrides(
    overrides: object,
    *,
    preserve_values: bool = False,
    allow_placement: bool = True,
) -> dict[str, object] | None:
    """Strict structural validation of typed allocation overrides.

    The gateway remains the authority for ranges, memory units and policy
    bounds; this helper prevents raw/unknown keys and nested values from being
    sent through any interface.  When ``preserve_values`` is true, known keys
    keep their original JSON value and type (including explicit null, boolean,
    float and container values) so the gateway can perform lock-aware
    validation and return ``preset_locked`` with its safe ``path``/``reason``
    (or its normal validation error) instead of a local rejection.
    """
    if overrides is None:
        return None
    if not isinstance(overrides, Mapping):
        raise _invalid("overrides must be an object")
    for key in overrides:
        if not isinstance(key, str) or key not in _ALLOWED_OVERRIDE_KEYS:
            raise _invalid("unsupported override field")
        if not allow_placement and key in _PLACEMENT_OVERRIDE_KEYS:
            raise _invalid("unsupported override field")
    normalized: dict[str, object] = {}
    if preserve_values:
        for key in sorted(overrides):
            normalized[key] = overrides[key]
        return normalized
    for key in sorted(overrides):
        value = overrides[key]
        if value is None:
            raise _invalid(f"override {key!r} must not be null")
        if key in ("nodes", "gpus-per-node", "cpus-per-node"):
            if isinstance(value, bool) or not isinstance(value, int):
                raise _invalid(f"override {key!r} must be an integer")
            if key == "gpus-per-node":
                # Zero is structurally valid (CPU-only presets lock it); the
                # preset-aware gateway decides lock equality and range bounds.
                if value < 0:
                    raise _invalid(
                        "override 'gpus-per-node' must be a non-negative integer"
                    )
            elif value <= 0:
                raise _invalid(f"override {key!r} must be a positive integer")
        elif key == "mem-per-node":
            if isinstance(value, bool) or not isinstance(value, (int, str)):
                raise _invalid("override 'mem-per-node' must be a memory quantity")
            if isinstance(value, int) and value <= 0:
                raise _invalid("override 'mem-per-node' must be positive")
            if isinstance(value, str) and not value:
                raise _invalid("override 'mem-per-node' must be a memory quantity")
        elif key in _PLACEMENT_OVERRIDE_KEYS:
            if not isinstance(value, str):
                raise _invalid(f"override {key!r} must be a string")
            try:
                if key == "constraint":
                    placement_module.validate_constraint_expression(
                        value, None, field=f"override {key}"
                    )
                else:
                    placement_module.canonical_hostlist(
                        value, field=f"override {key}"
                    )
            except placement_module.PlacementError as exc:
                raise _invalid(
                    f"override {key!r} is not a valid placement filter"
                ) from exc
        else:
            if not isinstance(value, str) or value not in _ALLOWED_OVERRIDE_MODES:
                raise _invalid("override 'mode' is not a valid allocation mode")
        normalized[key] = value
    return normalized


def validate_association(association: object) -> dict[str, object] | None:
    """Validate a closed association selector object for drafts."""
    if association is None:
        return None
    if not isinstance(association, Mapping):
        raise _invalid("association must be an object")
    unknown = sorted(str(k) for k in set(association) - _ALLOWED_ASSOCIATION_KEYS)
    if unknown:
        raise _invalid("association has unsupported fields")
    normalized: dict[str, object] = {}

    def side(value_key: str, site_key: str) -> None:
        has_value = value_key in association and association[value_key] is not None
        has_site = site_key in association
        if has_value and has_site:
            raise _invalid(f"association sets both {value_key!r} and {site_key!r}")
        if has_site:
            if association[site_key] is not True:
                raise _invalid(f"association {site_key!r} must be true")
            normalized[site_key] = True
            return
        if not has_value:
            raise _invalid(
                f"association requires {value_key!r} or {site_key} = true"
            )
        value = association[value_key]
        if not isinstance(value, str) or not value:
            raise _invalid(f"association {value_key!r} must be a string")
        normalized[value_key] = value

    side("account", "use-site-account")
    side("qos", "use-site-qos")
    return normalized


def _validate_previous(previous: object) -> object:
    if previous is None:
        return None
    if isinstance(previous, str):
        if not previous:
            raise _invalid("previous draft_id must be a non-empty string")
        return previous
    if not isinstance(previous, Mapping):
        raise _invalid("previous must be a draft id or reference object")
    unknown = sorted(str(k) for k in set(previous) - {"draft_id", "revision"})
    if unknown:
        raise _invalid("previous reference has unsupported fields")
    draft_id = previous.get("draft_id")
    if not isinstance(draft_id, str) or not draft_id:
        raise _invalid("previous draft_id must be a string")
    revision = previous.get("revision")
    if revision is not None and (
        isinstance(revision, bool) or not isinstance(revision, int) or revision < 1
    ):
        raise _invalid("previous revision must be a positive integer")
    out: dict[str, object] = {"draft_id": draft_id}
    if revision is not None:
        out["revision"] = revision
    return out


def build_inspection_body(
    operation: str,
    *,
    queue: str | None = None,
    environment: str | None = None,
    job_id: str | None = None,
    partition: str | None = None,
    cursor: str | None = None,
) -> dict[str, object]:
    """Build the closed operation-specific body for ``POST .../slurm``."""
    if not isinstance(operation, str) or operation not in INSPECTION_OPERATIONS:
        raise _invalid("unknown inspection operation")
    if queue is not None:
        _nonempty_str(queue, "queue")
    environment_v = validate_environment_name(environment)
    if job_id is not None:
        _nonempty_str(job_id, "job_id")
    if partition is not None:
        _nonempty_str(partition, "partition")
    if cursor is not None:
        _nonempty_str(cursor, "cursor")
    if operation in ("partitions", "jobs", "nodes"):
        if partition is not None:
            raise _invalid("partition filter is not allowed for this operation")
        if job_id is not None:
            raise _invalid("job_id filter is not allowed for this operation")
        if operation == "nodes" and queue is None:
            raise _invalid("queue is required for nodes")
    elif operation in ("accounting", "diagnose"):
        if queue is not None or partition is not None:
            raise _invalid(
                "queue/partition filters are not allowed for this operation"
            )
        if job_id is None:
            raise _invalid("job_id is required")
    elif operation in ("discover_partitions", "own_associations"):
        if queue is not None or job_id is not None:
            raise _invalid("queue/job_id filters are not allowed for this operation")
    body: dict[str, object] = {"operation": operation}
    if queue is not None:
        body["queue"] = queue
    if environment_v is not None:
        body["environment"] = environment_v
    if job_id is not None:
        body["job_id"] = job_id
    if partition is not None:
        body["partition"] = partition
    if cursor is not None:
        body["cursor"] = cursor
    return body


def build_diagnose_body(
    *,
    environment: str | None = None,
) -> dict[str, object] | None:
    """Build the optional closed diagnose body (environment filter only)."""
    environment_v = validate_environment_name(environment)
    if environment_v is None:
        return None
    return {"environment": environment_v}


def build_plan_body(
    *,
    overrides: object = None,
    root_mode: str | None = None,
    prepared_sandbox: bool | None = None,
    clean_home: str | None = None,
    queue: str | None = None,
    environment: str | None = None,
    walltime: str | None = None,
    request_id: str | None = None,
    kind: str | None = None,
    run_mode: str | None = None,
    command: object = None,
    env: object = None,
    cwd: str | None = None,
    workspace: object = None,
    data_handles: object = None,
    supplied: object = None,
    preserve_overrides: bool = False,
) -> dict[str, object] | None:
    """Build the preview/sbatch/shared body with the managed selectors added.

    The override key stays ``set`` so gateway payloads keep the closed set
    field when overrides are present.  ``queue``, ``environment`` and
    ``walltime`` select a managed config v2 queue and environment on the
    target.  ``gpus-per-node = 0`` is preserved as a structurally valid
    CPU-only request; the gateway performs preset lock and range checks.

    ``supplied`` carries the caller's authoritative set of explicitly supplied
    field names (for example from MCP presence-aware argument models).  A
    supplied field with ``None`` is serialized as explicit JSON null rather
    than silently omitted, so a gateway lock check can reject null instead of
    treating it as absent.  Callers that omit ``supplied`` keep the
    omit-when-None behavior.  ``preserve_overrides`` forwards known override
    values and their types unchanged (including an explicit null
    ``overrides``) so the gateway performs lock-aware validation.
    """
    supplied_names = frozenset(supplied) if supplied is not None else frozenset()

    def was_supplied(name: str) -> bool:
        return name in supplied_names or (
            name == "overrides" and "set" in supplied_names
        )

    body: dict[str, object] = {}
    if overrides is not None:
        validated = validate_overrides(
            overrides, preserve_values=preserve_overrides
        )
        if validated is not None and (validated or was_supplied("overrides")):
            body["set"] = validated
    elif was_supplied("overrides"):
        if preserve_overrides:
            body["set"] = None
        else:
            raise _invalid("overrides must not be null")
    if root_mode is not None:
        if not isinstance(root_mode, str) or root_mode not in ("fakeroot", "clean"):
            raise _invalid("root_mode must be 'fakeroot' or 'clean'")
        body["root_mode"] = root_mode
    elif was_supplied("root_mode"):
        body["root_mode"] = None
    if prepared_sandbox is not None:
        if not isinstance(prepared_sandbox, bool):
            raise _invalid("prepared_sandbox must be a boolean")
        body["prepared_sandbox"] = prepared_sandbox
    if clean_home is not None:
        _nonempty_str(clean_home, "clean_home")
        body["clean_home"] = clean_home
    elif was_supplied("clean_home"):
        body["clean_home"] = None
    if queue is not None:
        _nonempty_str(queue, "queue")
        body["queue"] = queue
    elif was_supplied("queue"):
        body["queue"] = None
    if environment is not None:
        environment_v = validate_environment_name(environment)
        if environment_v is not None:
            body["environment"] = environment_v
    elif was_supplied("environment"):
        body["environment"] = None
    if walltime is not None:
        _nonempty_str(walltime, "walltime")
        body["walltime"] = walltime
    elif was_supplied("walltime"):
        body["walltime"] = None
    if request_id is not None:
        _nonempty_str(request_id, "request_id")
        body["request_id"] = request_id
    elif was_supplied("request_id"):
        body["request_id"] = None
    if kind is not None and kind != "private":
        if kind not in ("private", "shared"):
            raise _invalid("kind must be 'private' or 'shared'")
        body["kind"] = kind
    elif kind is None and was_supplied("kind"):
        body["kind"] = None
    if run_mode is not None:
        if run_mode not in ("interactive", "headless"):
            raise _invalid("run_mode must be 'interactive' or 'headless'")
        body["run_mode"] = run_mode
    elif was_supplied("run_mode"):
        body["run_mode"] = None
    if command is not None:
        if isinstance(command, str):
            cmd: object = command
        elif isinstance(command, (list, tuple)):
            if any(not isinstance(item, str) for item in command):
                raise _invalid("command argv must contain strings")
            cmd = list(command)
        else:
            raise _invalid("command must be a string or argv list")
        body["command"] = cmd
    elif was_supplied("command"):
        body["command"] = None
    if env is not None:
        if not isinstance(env, Mapping) or any(
            not isinstance(key, str) or not isinstance(value, str)
            for key, value in env.items()
        ):
            raise _invalid("env must map strings to strings")
        body["env"] = dict(env)
    elif was_supplied("env"):
        body["env"] = None
    if cwd is not None:
        _nonempty_str(cwd, "cwd")
        body["cwd"] = cwd
    elif was_supplied("cwd"):
        body["cwd"] = None
    if workspace is not None:
        if not isinstance(workspace, Mapping):
            raise _invalid("workspace must be an object with scope and mode")
        if set(workspace) != {"scope", "mode"}:
            raise _invalid("workspace accepts only scope and mode")
        scope = workspace.get("scope")
        mode = workspace.get("mode")
        if (
            not isinstance(scope, str)
            or not isinstance(mode, str)
            or scope not in ("private", "shared")
            or mode not in ("ro", "rw")
        ):
            raise _invalid(
                "workspace requires scope private/shared and mode ro/rw"
            )
        body["workspace"] = {"scope": scope, "mode": mode}
    elif was_supplied("workspace"):
        body["workspace"] = None
    if data_handles is not None:
        normalized_handles = validate_data_handles(data_handles)
        body["data_handles"] = list(normalized_handles)
    elif was_supplied("data_handles"):
        body["data_handles"] = None
    return body or None


def build_draft_body(
    partition: object,
    name: object,
    *,
    overrides: object = None,
    environment: str | None = None,
    walltime: object = None,
    association: object = None,
    previous: object = None,
) -> dict[str, object]:
    """Validate and build the closed ``POST /v1/targets/{source}/drafts`` body."""
    partition_v = _nonempty_str(partition, "partition")
    name_v = _nonempty_str(name, "name")
    body: dict[str, object] = {"partition": partition_v, "name": name_v}
    environment_v = validate_environment_name(environment)
    if environment_v is not None:
        body["environment"] = environment_v
    validated_overrides = validate_overrides(overrides, allow_placement=False)
    if validated_overrides:
        body["overrides"] = validated_overrides
    if walltime is not None:
        body["walltime"] = _nonempty_str(walltime, "walltime")
    association_v = validate_association(association)
    if association_v is not None:
        body["association"] = association_v
    previous_v = _validate_previous(previous)
    if previous_v is not None:
        body["previous"] = previous_v
    return body


def build_sbatch_test_body(
    *,
    draft_id: object = None,
    revision: object = None,
    queue: object = None,
    environment: str | None = None,
    walltime: object = None,
    overrides: object = None,
    supplied: object = None,
) -> dict[str, object]:
    """Validate the closed ``sbatch-test`` selector with the S4b validator.

    Exactly one of the draft revision selector or configured queue selector is
    accepted.  Mixed payloads, unknown fields and invalid values raise
    ``PolicyError("invalid_request")`` from ``validate_sbatch_test_request``
    before any gateway request is made.  ``supplied`` carries explicit caller
    field names so an explicitly supplied null selector stays present and is
    validated the same way as the raw HTTP body instead of being dropped.
    """
    supplied_names = frozenset(supplied) if supplied is not None else frozenset()

    raw: dict[str, object] = {}
    if draft_id is not None:
        raw["draft_id"] = draft_id
    elif "draft_id" in supplied_names:
        raw["draft_id"] = None
    if revision is not None:
        raw["revision"] = revision
    elif "revision" in supplied_names:
        raw["revision"] = None
    if queue is not None:
        raw["queue"] = queue
    elif "queue" in supplied_names:
        raw["queue"] = None
    environment_v = validate_environment_name(environment)
    if environment_v is not None:
        raw["environment"] = environment_v
    elif "environment" in supplied_names:
        raw["environment"] = None
    if walltime is not None:
        raw["walltime"] = walltime
    elif "walltime" in supplied_names:
        raw["walltime"] = None
    if overrides is not None:
        raw["overrides"] = overrides
    elif "overrides" in supplied_names:
        raw["overrides"] = None
    from .slurm_draft import validate_sbatch_test_request

    parsed = validate_sbatch_test_request(raw)
    if parsed["mode"] == "draft":
        return {
            "draft_id": parsed["draft_id"],
            "revision": parsed["revision"],
        }
    body: dict[str, object] = {"queue": parsed["queue"]}
    if parsed.get("environment") is not None:
        body["environment"] = parsed["environment"]
    if parsed.get("walltime") is not None:
        body["walltime"] = parsed["walltime"]
    if parsed.get("overrides"):
        body["overrides"] = parsed["overrides"]
    return body


def parse_gateway_error_payload(status: int, text: str) -> dict[str, object]:
    """Extract a stable, bounded error payload from a gateway HTTP response."""
    code = f"http_{int(status)}"
    message = ""
    retry_after: int | None = None
    try:
        raw = json.loads(text) if text else None
    except (ValueError, TypeError):
        raw = None
    candidate: Mapping[str, object] = raw if isinstance(raw, Mapping) else {}
    if isinstance(raw, Mapping):
        nested = raw.get("error")
        if isinstance(nested, Mapping):
            candidate = nested
        raw_code = candidate.get("code")
        raw_message = candidate.get("message")
        if isinstance(raw_code, str) and raw_code:
            code = raw_code[:500]
        if isinstance(raw_message, str) and raw_message:
            message = raw_message[:500]
        raw_retry = candidate.get("retry_after")
        if (
            not isinstance(raw_retry, bool)
            and isinstance(raw_retry, int)
            and raw_retry >= 0
        ):
            retry_after = raw_retry
    if not message:
        cleaned = " ".join((text or "").split())
        message = cleaned[:500] if cleaned else f"gateway error {status}"
    payload: dict[str, object] = {"code": code, "message": message}
    if retry_after is not None:
        payload["retry_after"] = retry_after
    # Additive safe structured fields (preset lock path/reason, correlation).
    for additive in ("path", "reason", "correlation_id"):
        value = candidate.get(additive)
        if isinstance(value, str) and value:
            payload[additive] = value[:500]
    return payload


def _sanitize_cell(value: object) -> str:
    if value is None:
        return "-"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (list, tuple)):
        return ",".join(_sanitize_cell(item) for item in value)
    if isinstance(value, Mapping):
        return json.dumps(value, sort_keys=True)
    text = str(value)
    # Never render scheduler control characters or terminal escapes locally.
    return "".join(
        ch if 32 <= ord(ch) < 127 else " " for ch in text
    ).strip() or "-"


def _render_table(headers: Sequence[str], rows: Sequence[Sequence[object]]) -> str:
    rendered = [[_sanitize_cell(cell) for cell in row] for row in rows]
    widths = [len(header) for header in headers]
    for row in rendered:
        for index, cell in enumerate(row):
            if index < len(widths):
                widths[index] = max(widths[index], len(cell))
    lines = [
        "  ".join(header.ljust(widths[index]) for index, header in enumerate(headers))
        .rstrip()
    ]
    for row in rendered:
        cells = [
            (row[index] if index < len(row) else "-").ljust(widths[index])
            for index in range(len(headers))
        ]
        lines.append("  ".join(cells).rstrip())
    return "\n".join(lines)


def _queue_row(row: Mapping[str, object]) -> list[object]:
    time_limit: object = row.get("time_limit_minutes")
    if row.get("time_limit_unlimited") is True:
        time_limit = "unlimited"
    return [
        row.get("partition"),
        row.get("queues"),
        row.get("partition_state"),
        row.get("total_nodes"),
        row.get("idle_nodes"),
        row.get("mixed_nodes"),
        row.get("allocated_nodes"),
        row.get("unavailable_nodes"),
        row.get("unknown_nodes"),
        row.get("total_cpus"),
        row.get("total_gpus"),
        row.get("total_memory_mib"),
        time_limit,
    ]


def _row_cells(row: Mapping[str, object], keys: Sequence[str]) -> list[object]:
    return [row.get(key) for key in keys]


def _association_row(row: Mapping[str, object]) -> list[object]:
    max_nodes: object = row.get("max_nodes")
    if row.get("max_nodes_unlimited") is True:
        max_nodes = "unlimited"
    return [
        row.get("account"),
        row.get("partition"),
        row.get("qos"),
        row.get("default_qos"),
        max_nodes,
    ]


def render_inspection_page(operation: str, page: Mapping[str, object]) -> str:
    """Format one sanitized ``InspectionPage`` JSON object locally."""
    raw_rows = page.get("rows")
    rows = [row for row in raw_rows if isinstance(row, Mapping)] if isinstance(raw_rows, list) else []
    if operation in ("partitions", "discover_partitions"):
        header = _QUEUE_HEADER
        rendered = [_queue_row(row) for row in rows]
    elif operation == "jobs":
        header = _JOBS_HEADER
        rendered = [_row_cells(row, _JOBS_HEADER_LOWER) for row in rows]
    elif operation == "accounting":
        header = _ACCOUNTING_HEADER
        rendered = [_row_cells(row, _ACCOUNTING_LOWER) for row in rows]
    elif operation == "own_associations":
        header = _ASSOCIATIONS_HEADER
        rendered = [_association_row(row) for row in rows]
    elif operation == "diagnose":
        header = _DIAGNOSE_HEADER
        rendered = [_row_cells(row, _DIAGNOSE_LOWER) for row in rows]
    elif operation == "nodes":
        header = _NODES_HEADER
        rendered = [_row_cells(row, _NODES_LOWER) for row in rows]
    else:
        header = ("ROW",)
        rendered = [[json.dumps(row, sort_keys=True)] for row in rows]
    table = _render_table(header, rendered)
    meta = [
        f"observed_at: {_sanitize_cell(page.get('observed_at'))}",
        f"stale: {_sanitize_cell(bool(page.get('stale')))}",
        f"unavailable: {_sanitize_cell(bool(page.get('unavailable')))}",
        f"zero_capacity: {_sanitize_cell(bool(page.get('zero_capacity')))}",
        f"incomplete: {_sanitize_cell(bool(page.get('incomplete')))}",
    ]
    if page.get("code") is not None:
        meta.append(f"code: {_sanitize_cell(page.get('code'))}")
    if page.get("next_cursor") is not None:
        meta.append(f"next_cursor: {_sanitize_cell(page.get('next_cursor'))}")
    elif page.get("incomplete"):
        meta.append("next_cursor: null")
    return "\n".join([table, "", *meta])


_JOBS_HEADER_LOWER = tuple(header.lower() for header in _JOBS_HEADER)
_ACCOUNTING_LOWER = tuple(header.lower() for header in _ACCOUNTING_HEADER)
_ASSOCIATIONS_LOWER = tuple(header.lower() for header in _ASSOCIATIONS_HEADER)
_DIAGNOSE_LOWER = tuple(header.lower() for header in _DIAGNOSE_HEADER)
_NODES_LOWER = tuple(header.lower() for header in _NODES_HEADER)


def render_diagnosis(body: Mapping[str, object]) -> str:
    """Format the ``POST /v1/jobs/{job_id}/diagnose`` mapping."""
    labels = (
        ("job_id", "job_id"),
        ("state", "state"),
        ("reason", "reason"),
        ("estimated_start", "estimated_start"),
        ("observed_at", "observed_at"),
        ("unavailable", "unavailable"),
        ("stale", "stale"),
        ("suggestion", "suggestion"),
    )
    lines = [
        f"{label}: {_sanitize_cell(body.get(key))}" for label, key in labels
    ]
    if body.get("code") is not None:
        lines.append(f"code: {_sanitize_cell(body.get('code'))}")
    return "\n".join(lines)


def render_test_result(body: Mapping[str, object]) -> str:
    """Human-readable summary of a scheduler test result."""
    lines = [
        f"status: {_sanitize_cell(body.get('status'))}",
        f"policy_valid: {_sanitize_cell(body.get('policy_valid'))}",
        f"tested_at: {_sanitize_cell(body.get('tested_at'))}",
        f"plan_digest: {_sanitize_cell(body.get('plan_digest'))}",
        f"estimated_start: {_sanitize_cell(body.get('estimated_start'))}",
        f"estimate_status: {_sanitize_cell(body.get('estimate_status'))}",
        f"submitted: {_sanitize_cell(body.get('submitted'))}",
        f"resources_allocated: {_sanitize_cell(body.get('resources_allocated'))}",
    ]
    # SchedulerTestResult.to_dict() carries no node-count field.  Do not infer
    # a notice from unknown/legacy keys (nodes/resources): unsupported payload
    # shapes stay silent instead of rendering a false multi-node notice.
    diagnostics = body.get("diagnostics")
    if isinstance(diagnostics, list) and diagnostics:
        for entry in diagnostics:
            if isinstance(entry, Mapping):
                exit_status = entry.get("exit_status")
                code = _sanitize_cell(entry.get("code"))
                message = entry.get("message")
                if exit_status is not None:
                    line = f"diagnostic: exit_status: {_sanitize_cell(exit_status)}"
                    if entry.get("code") is not None:
                        line += f": {code}"
                    if message is not None:
                        line += f": {_sanitize_cell(message)}"
                    lines.append(line)
                elif message is not None:
                    lines.append(f"diagnostic: {code}: {_sanitize_cell(message)}")
                else:
                    lines.append(f"diagnostic: {code}")
    return "\n".join(lines)


def _sanitize_text_block(value: object) -> str:
    """Sanitize multiline artifact text while preserving lines and tabs."""
    text = str(value).replace("\r\n", "\n").replace("\r", "\n")
    return "".join(
        ch if ch in "\n\t" or 32 <= ord(ch) < 127 else " " for ch in text
    )


def render_artifacts(body: Mapping[str, object], *, artifacts: Mapping[str, object] | None = None) -> str:
    """Human-readable summary of a draft revision and its artifacts."""
    arts = artifacts if artifacts is not None else body.get("artifacts")
    nodes = _draft_revision_nodes(body, arts)
    notice = multi_node_scope_notice(nodes)
    lines = [
        f"draft_id: {_sanitize_cell(body.get('draft_id'))}",
        f"revision: {_sanitize_cell(body.get('revision'))}",
        f"status: {_sanitize_cell(body.get('status'))}",
        f"source_target: {_sanitize_cell(body.get('source_target'))}",
        f"partition: {_sanitize_cell(body.get('partition'))}",
        f"name: {_sanitize_cell(body.get('name'))}",
        f"expires_at: {_sanitize_cell(body.get('expires_at'))}",
        f"observed_at: {_sanitize_cell(body.get('observed_at'))}",
        f"source_revision: {_sanitize_cell(body.get('source_revision'))}",
        f"policy_revision: {_sanitize_cell(body.get('policy_revision'))}",
        f"digest: {_sanitize_cell(body.get('digest'))}",
        f"tested_shapes: {_sanitize_cell(body.get('tested_shapes'))}",
        f"unresolved: {_sanitize_cell(body.get('unresolved'))}",
    ]
    if notice is not None:
        lines.append(f"{MULTI_NODE_SCOPE_FIELD}: {notice}")
    if isinstance(arts, Mapping):
        markers = arts.get("redaction_markers")
        if markers:
            lines.append(f"redaction_markers: {_sanitize_cell(markers)}")
        for key in ("toml_filename", "installer_filename"):
            if arts.get(key):
                lines.append(f"{key}: {_sanitize_cell(arts.get(key))}")
        for key in ("toml_fragment", "acl_patch", "report", "queue_profile_fragment", "installer"):
            value = arts.get(key)
            if isinstance(value, str) and value:
                lines.append(f"--- {key} ---")
                lines.append(_sanitize_text_block(value))
    return "\n".join(lines)


def _gateway_endpoint_from_env() -> tuple[str, str]:
    base = os.environ.get("COMPUTEMCP_GATEWAY")
    token = os.environ.get("COMPUTEMCP_TOKEN")
    if not base:
        raise InterfaceError(
            "configuration_missing", "COMPUTEMCP_GATEWAY is not set"
        )
    if not token:
        raise InterfaceError(
            "configuration_missing", "COMPUTEMCP_TOKEN is not set"
        )
    return base.rstrip("/"), token


async def _post_gateway(
    base: str,
    token: str,
    path: str,
    body: Mapping[str, object] | None,
    *,
    timeout: float = 60.0,
) -> dict[str, object]:
    headers = {"Authorization": f"Bearer {token}"}
    async with aiohttp.ClientSession(headers=headers) as session:
        async with session.post(
            f"{base}{path}",
            json=dict(body) if body is not None else None,
            timeout=aiohttp.ClientTimeout(total=timeout),
        ) as response:
            text = await response.text()
            if response.status >= 400:
                raise GatewayHTTPError(
                    response.status,
                    parse_gateway_error_payload(response.status, text),
                )
            if not text:
                return {}
            try:
                parsed = json.loads(text)
            except (ValueError, TypeError):
                raise GatewayHTTPError(
                    response.status,
                    {"code": "invalid_response", "message": "gateway returned invalid JSON"},
                ) from None
            if not isinstance(parsed, dict):
                raise GatewayHTTPError(
                    response.status,
                    {"code": "invalid_response", "message": "gateway returned a non-object response"},
                )
            return parsed


_VALUE_OPTIONS = frozenset(
    {"--target", "--cursor", "--queue", "--environment", "--job-id", "-j"}
)
_LONG_OPTIONS = (
    "--target",
    "--cursor",
    "--queue",
    "--environment",
    "--job-id",
    "--json",
    "--help",
)


def _is_value_option(token: str) -> bool:
    """Match a value-taking option name or its unambiguous argparse prefix."""
    if token in _VALUE_OPTIONS:
        return True
    if not token.startswith("--") or "=" in token:
        return False
    matches = [option for option in _LONG_OPTIONS if option.startswith(token)]
    return len(matches) == 1 and matches[0] in _VALUE_OPTIONS


def _forbidden_command(argv: Sequence[str]) -> str | None:
    """Find a forbidden native command token without parsing its flags."""
    skip_next = False
    for token in argv:
        if skip_next:
            skip_next = False
            continue
        if _is_value_option(token):
            skip_next = True
            continue
        if token.startswith("-"):
            continue
        base = os.path.basename(token)
        if base in _FORBIDDEN_COMMANDS:
            return base
        return None
    return None


def build_shim_parser() -> argparse.ArgumentParser:
    """Build the documented ``computeMCP-slurm`` parser."""
    parser = argparse.ArgumentParser(
        prog="computeMCP-slurm",
        description=(
            "Read-only managed Slurm views through the computeMCP gateway. "
            "Only sinfo, squeue and sacct are supported; native sbatch, srun "
            "and salloc are rejected. This shim never runs a shell or a "
            "native Slurm binary."
        ),
        epilog=(
            "Examples: computeMCP-slurm --target rosi sinfo; "
            "computeMCP-slurm --target rosi squeue --queue short; "
            "computeMCP-slurm --target rosi sinfo --environment development; "
            "computeMCP-slurm --target rosi sacct --job-id job-..."
        ),
    )
    parser.add_argument("--target", metavar="TARGET", default=None)
    parser.add_argument("--cursor", metavar="CURSOR", default=None)
    parser.add_argument("--json", action="store_true", default=False)
    sub = parser.add_subparsers(dest="view", required=True)

    def add_common(child: argparse.ArgumentParser) -> None:
        child.add_argument(
            "--target",
            metavar="TARGET",
            default=argparse.SUPPRESS,
            help="configured target name (required; may also precede the view)",
        )
        child.add_argument(
            "--cursor",
            metavar="CURSOR",
            default=argparse.SUPPRESS,
            help="opaque pagination cursor from a previous page",
        )
        child.add_argument(
            "--environment",
            metavar="ENVIRONMENT",
            default=argparse.SUPPRESS,
            help="queue-local environment filter for partitions/jobs/accounting",
        )
        child.add_argument(
            "--json",
            action="store_true",
            default=argparse.SUPPRESS,
            help="emit the sanitized inspection page as JSON",
        )

    sinfo = sub.add_parser(
        "sinfo",
        help="show configured queue partitions, node states and effective caps",
    )
    add_common(sinfo)
    sinfo.add_argument(
        "--queue",
        metavar="QUEUE",
        default=None,
        help="configured queue alias filter",
    )

    squeue = sub.add_parser(
        "squeue",
        help="show caller-visible managed jobs enriched with scheduler state",
    )
    add_common(squeue)
    squeue.add_argument(
        "--queue",
        metavar="QUEUE",
        default=None,
        help="configured queue alias filter",
    )

    sacct = sub.add_parser(
        "sacct",
        help="show accounting for one owned computeMCP job",
    )
    add_common(sacct)
    sacct.add_argument(
        "-j",
        "--job-id",
        dest="job_id",
        metavar="JOB_ID",
        required=True,
        help="owned computeMCP job id",
    )
    return parser


def _view_operation(args: argparse.Namespace) -> tuple[str, dict[str, object]]:
    environment = getattr(args, "environment", None)
    if args.view == "sinfo":
        operation = "partitions"
        body = build_inspection_body(
            operation,
            queue=args.queue,
            environment=environment,
            cursor=args.cursor,
        )
    elif args.view == "squeue":
        operation = "jobs"
        body = build_inspection_body(
            operation,
            queue=args.queue,
            environment=environment,
            cursor=args.cursor,
        )
    elif args.view == "sacct":
        operation = "accounting"
        body = build_inspection_body(
            operation,
            job_id=args.job_id,
            environment=environment,
            cursor=args.cursor,
        )
    else:  # pragma: no cover - argparse subparser choices enforce this
        raise _invalid("unsupported view")
    return operation, body


async def _execute_view(
    args: argparse.Namespace,
    *,
    base: str | None = None,
    token: str | None = None,
) -> int:
    try:
        operation, body = _view_operation(args)
        selector = validate_target_selector(args.target)
    except InterfaceError as exc:
        print(json.dumps(exc.to_dict(), sort_keys=True), file=sys.stderr)
        return 2
    try:
        if base is None or token is None:
            resolved_base, resolved_token = _gateway_endpoint_from_env()
            base = base or resolved_base
            token = token or resolved_token
    except InterfaceError as exc:
        print(json.dumps(exc.to_dict(), sort_keys=True), file=sys.stderr)
        return 1
    try:
        page = await _post_gateway(
            base,
            token,
            f"/v1/targets/{urllib.parse.quote(selector, safe='')}/slurm",
            body,
        )
    except GatewayHTTPError as exc:
        print(json.dumps(exc.payload, sort_keys=True), file=sys.stderr)
        return 1
    except Exception:
        print(
            json.dumps(
                {
                    "code": "gateway_unavailable",
                    "message": "gateway request failed",
                },
                sort_keys=True,
            ),
            file=sys.stderr,
        )
        return 1
    if getattr(args, "json", False):
        print(json.dumps(page, sort_keys=True, indent=2))
    else:
        print(render_inspection_page(operation, page))
    return 0


_SHIM_VIEWS = frozenset({"sinfo", "squeue", "sacct"})


def main(argv: Sequence[str] | None = None) -> int:
    invoked_as: str | None = None
    if argv is None:
        invoked_as = os.path.basename(sys.argv[0] or "")
        argv_list = list(sys.argv[1:])
    else:
        argv_list = list(argv)
    # Optional operator-created symlinks (sinfo/squeue/sacct) infer the view
    # from argv[0]; native Slurm command names are rejected with the managed
    # alternative before parsing or any gateway request.
    if invoked_as in _FORBIDDEN_COMMANDS:
        print(_FORBIDDEN_COMMANDS[invoked_as], file=sys.stderr)
        return 2
    forbidden = _forbidden_command(argv_list)
    if forbidden is not None:
        print(_FORBIDDEN_COMMANDS[forbidden], file=sys.stderr)
        return 2
    if invoked_as in _SHIM_VIEWS:
        argv_list.insert(0, invoked_as)
    parser = build_shim_parser()
    try:
        args = parser.parse_args(argv_list)
    except SystemExit as exc:
        code = exc.code
        return int(code) if isinstance(code, int) else 2
    if not getattr(args, "target", None):
        print(
            json.dumps(
                {
                    "code": "invalid_request",
                    "message": "--target is required",
                },
                sort_keys=True,
            ),
            file=sys.stderr,
        )
        return 2
    try:
        return asyncio.run(_execute_view(args))
    except KeyboardInterrupt:  # pragma: no cover - interactive only
        return 130


if __name__ == "__main__":  # pragma: no cover - console entry point
    raise SystemExit(main())
