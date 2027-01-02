# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Gateway daemon: target state machine, HTTP API and interactive console."""

from __future__ import annotations

import argparse
import asyncio
import base64
import binascii
import contextlib
import contextvars
import dataclasses
import getpass
import hashlib
import inspect
import json
import logging
import math
import os
import posixpath
import re
import shlex
import signal
import sys
import threading
import time
import unicodedata
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Mapping, Sequence

import asyncssh
from aiohttp import web

from . import __version__
from . import gateway_data as gd
from . import jobs as jobcore
from .auth import AuthError, Authenticator, Client, ForbiddenTarget
from .data_access import DataAccessError, DataAccessService
from .data_activation import DataActivationCoordinator
from .allocation import (
    compute_plan,
    plan_summary,
    render_args,
    validate_conflicts,
)
from .bundle import (
    BundleError,
    DeploymentLayoutError,
    SlurmOpsTransport,
    environment_settings_for_plan,
    public_key_for,
    resolve_deploy_dir,
    sanitize_environment_settings,
)
from .config import (
    ALLOCATION_MODES,
    DEFAULT_ACCOUNTING_LOOKBACK_SECONDS,
    ClientConfig,
    ConfigError,
    GatewayConfig,
    TargetConfig,
    append_client,
    append_token_hash,
    container_login_user,
    default_config_path,
    default_token_path,
    format_duration_minutes,
    load_config,
    parse_config,
    pin_host_key,
    pin_queue_environment_host_key as _pin_queue_environment_host_key,
    strict_int,
    validate_target_name,
    write_target_enabled,
    _load_toml_files,
)
from .enrollment import (
    APPROVED,
    PENDING,
    EnrollmentBusy,
    EnrollmentError,
    EnrollmentManager,
    EnrollmentQueueFull,
    PendingEnrollment,
    normalize_enrollment_grants,
)
from .factor import (
    FactorPromptCancellation,
    FactorPromptError,
    prompt_cancellation,
    prompt_factor,
)
from .files import (
    JOB_ACCESS_DENIED_MESSAGE,
    REMOTE_PATH_NOT_FOUND_MESSAGE,
    FileService,
    JobAccessError,
    RemotePathNotFound,
    UploadTooLarge,
)
from .files import chmod as files_chmod
from .files import list_dir as files_list
from .files import mkdir as files_mkdir
from .files import parse_mode as files_parse_mode
from .files import read as files_read
from .files import remove as files_remove
from .files import rename as files_rename
from .files import stat as files_stat
from .files import upload as files_upload
from .files import write as files_write
from .mux import MuxError
from .tar_stream import (
    TarRemoteError,
    TarStreamError,
    TarUploadTooLarge,
    build_extract_command,
    stream_tar_to_process,
)
from .sessions import (
    SessionError,
    SessionForbidden,
    SessionLimitError,
    SessionManager,
    SessionNotFound,
    _running_view,
)
from .slurm_draft import (
    InstallerError,
    SlurmDraftService,
    installer_apply,
    installer_preview,
    validate_sbatch_test_request,
)
from .slurm_inspect import SlurmInspectionService
from .schemas.base import BoundaryError
from .schemas.data import (
    MAX_DATA_HANDLES,
    DataApproveRequest,
    DataDenyRequest,
    DataGrantCreateRequest,
    DataGrantListRequest,
    DataListRequest,
    DataRequestCancelRequest,
    DataRequestCreateRequest,
    DataRequestStatusRequest,
    DataRequestsListRequest,
    DataResolveRequest,
    DataRevokeRequest,
    normalize_handles,
)
from .schemas.gateway import (
    ClientRevokeRequest,
    DraftConfirmRequest,
    DraftRevokeRequest,
    ExecRequest,
    FileChmodRequest,
    FileMkdirRequest,
    FileRemoveRequest,
    FileRenameRequest,
    FileWriteRequest,
    GatewaySlurmRequest,
    JobDiagnoseRequest,
    JobReleaseRequest,
    SessionCreateRequest,
    SessionReadRequest,
    SessionResizeRequest,
    SessionWriteRequest,
    TargetsListQuery,
)
from . import placement as placement_module
from .validation import boundary_to_policy_error, parse_gateway_request
from .slurm_policy import (
    PlanInput,
    PolicyDenied,
    PolicyError,
    QueueProfile,
    StalePolicy,
    StubQueue,
    bind_submit_rendering as slurm_bind_submit_rendering,
    build_policy_snapshot,
    deployment_identity_for,
    effective_access_summary,
    effective_pool_limits,
    effective_queue_max_jobs,
    effective_target_max_jobs,
    empty_client_slurm_policy,
    environment_granted,
    environment_limit,
    load_policy_snapshot,
    managed_settings_path as slurm_managed_settings_path,
    plan_placement_constraints,
    plan_summary as slurm_plan_summary,
    workspace_dir_for_principal,
    policy_enables_managed_submit,
    queue_visible,
    resolve_effective_plan,
    shared_data_audience,
    shared_use_granted,
    slurm_config_enables_managed_submit,
    verify_rendered_plan as slurm_verify_rendered_plan,
    writable_concurrency_for_plan,
)
from .ssh_backend import (
    FactorPrompter,
    HostKeyError,
    SSHError,
    SSHBackend,
    StaleConnectionError,
    helper_environment,
    make_factor_prompter,
    slurm_transport_env,
)
from .tunnel import (
    ForwardError,
    RouteTunnel,
    Tunnel,
    TunnelError,
    TunnelManager,
    answers_ssh,
    route_agent_key,
)

log = logging.getLogger("compute_mcp.gateway")

# Frozen new-interface limits (signoff.yaml).
CORRELATION_HEADER = "X-Correlation-ID"
NEW_JSON_BODY_MAX_BYTES = 65536
NEW_RESPONSE_MAX_BYTES = 262144
DRAFT_RESPONSE_MAX_BYTES = 1048576
# Upper bound for a single job-wait request.  Unbounded/non-finite wait values
# would pin a gateway connection indefinitely (request DoS).
JOB_WAIT_MAX_TIMEOUT = 86400.0
# Headless job artifact retrieval and log paging bounds (issue #175).
_ARTIFACT_MOUNT_RE = re.compile(r"^(workspace|data_[A-Za-z0-9_-]{16,64})$")
_ARTIFACT_PATH_MAX_BYTES = 1024
_ARTIFACT_PATH_COMPONENT_MAX_BYTES = 255
_ARTIFACT_CURSOR_MAX_CHARS = 4096
_ARTIFACT_BASE64URL_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_ARTIFACT_LIST_DEFAULT_LIMIT = 50
_ARTIFACT_LIST_MIN_LIMIT = 1
_ARTIFACT_LIST_MAX_LIMIT = 100
_ARTIFACT_READ_DEFAULT_LIMIT = 65536
_ARTIFACT_READ_MIN_LIMIT = 1
_ARTIFACT_READ_MAX_LIMIT = 65536
_JOB_LOG_PAGING_DEFAULT_LIMIT = 32768
_JOB_LOG_PAGING_MIN_LIMIT = 4
_JOB_LOG_PAGING_MAX_LIMIT = 32768
_LOG_ANSI_CSI_MAX_BYTES = 1024
_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_DATA_PLAN_DIGEST_RE = re.compile(r"^sha256:([0-9a-f]{64})$")
_ARTIFACT_LIST_PARSER = "computemcp-slurm-artifact-list-v1"
_ARTIFACT_READ_PARSER = "computemcp-slurm-artifact-read-v1"
_LOGS_PARSER = "computemcp-slurm-logs-v1"
_MAX_QUERY_OFFSET = (1 << 63) - 1
_DATA_RETRIEVAL_REASON_CODES = {
    "data_grant_revoked": "data_grant_revoked",
    "data_not_found": "data_not_found",
    "data_access_denied": "data_access_denied",
    "data_source_changed": "data_source_changed",
    "shared_data_access_conflict": "shared_data_access_conflict",
}
_ARTIFACT_ERROR_MESSAGES = {
    "unsupported_capability": "target helper does not support job artifacts",
    "job_expired": "job state is no longer available",
    "mount_not_selected": "recorded mount is not selected",
    "artifact_not_found": "artifact not found",
    "artifact_changed": "artifact changed during retrieval",
    "invalid_cursor": "cursor is invalid",
    "symlink_rejected": "path contains a symbolic link",
    "invalid_request": "artifact path is invalid",
    "job_unavailable": "job artifacts are unavailable",
}
_CORRELATION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$")
_AUDITED_SUFFIXES = (
    "/slurm-capabilities",
    "/slurm",
    "/preview",
    "/drafts",
    "/sbatch-test",
    "/sbatch",
    "/diagnose",
    "/cancel",
    "/detach",
    "/shared",
    "/open",
    "/connect",
    "/refresh",
    "/enable",
    "/disable",
)
_AUDIT_RESOURCE_KEYS = ("nodes", "gpus", "cpus", "memory_mib")
_POLICY_BODY_KEYS = (
    "queue",
    "environment",
    "walltime",
    "kind",
    "preset",
    "presets",
    "default-preset",
    "default_preset",
    "bindings",
    "run_mode",
    "prepared_sandbox",
    "command",
    "env",
    "cwd",
    "workspace",
)

_SLURM_REMOTE_AUDIT: contextvars.ContextVar[dict[str, Any] | None] = (
    contextvars.ContextVar("compute_mcp_slurm_remote_audit", default=None)
)


class _ObservingSlurmTransport:
    """Record the last remote status/code for audit without changing results.

    The wrapped transport keeps its original surface: methods that the inner
    transport does not provide stay absent so capability/feature checks see the
    same interface, and no request/response bytes are logged.
    """

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def _record(self, result: Any) -> None:
        context = _SLURM_REMOTE_AUDIT.get()
        if context is None or result is None:
            return
        status = getattr(result, "status", None)
        code = getattr(result, "code", None)
        if isinstance(status, str):
            context["remote_status"] = status
        if isinstance(code, str):
            context["code"] = code

    def __getattr__(self, name: str):
        attr = getattr(self._inner, name)
        if not callable(attr) or name == "capabilities":
            return attr

        async def _wrapped(*args: Any, **kwargs: Any) -> Any:
            outcome = attr(*args, **kwargs)
            if inspect.isawaitable(outcome):
                outcome = await outcome
            self._record(outcome)
            return outcome

        return _wrapped


def _remote_error_audit(request: Any) -> tuple[str | None, str | None]:
    remote = _request_get(request, "remote_audit")
    if not isinstance(remote, Mapping):
        return None, None
    status = str(remote.get("remote_status", "") or "")
    code = str(remote.get("code", "") or "")
    lowered = code.lower()
    if status == "timeout" or "timeout" in lowered:
        return "timeout", code or "timeout"
    if "malformed" in lowered or "parser" in lowered or status == "inconclusive":
        return "malformed", code or "malformed_response"
    if status == "rejected":
        return "rejected", code or "rejected"
    if status in ("unavailable", "truncated"):
        return "unavailable", code or status
    if status == "unsupported":
        return "unavailable", code or "unsupported"
    return None, None


RETRYABLE_POLICY_CODES = frozenset({"rate_limited"})
POLICY_STATUS_CODES = {
    "invalid_request": 400,
    "request_too_large": 413,
    "operation_denied": 403,
    "not_found": 404,
    "plan_invalid": 422,
    "preset_locked": 422,
    "managed_settings_invalid": 422,
    "managed_plan_invalid": 422,
    "managed_binding_missing": 409,
    "managed_binding_mismatch": 409,
    "conflict": 409,
    "headless_no_endpoint": 409,
    "sandbox_busy": 409,
    "stale_policy": 409,
    "stale_draft": 409,
    "draft_expired": 409,
    "draft_revoked": 409,
    "draft_invalidated": 409,
    "draft_incomplete": 409,
    "draft_limit_exceeded": 409,
    "draft_revision_limit": 409,
    "test_attempts_exhausted": 409,
    "rate_limited": 429,
    "rate_limit_unavailable": 503,
    "unavailable": 503,
    "timeout": 503,
    "response_too_large": 503,
    "unsupported": 409,
    "raw_parameters_denied": 400,
    "shared_create_denied": 403,
    "request_id_conflict": 409,
    "intent_mismatch": 409,
    "plan_mismatch": 409,
    "already_dispatched": 409,
    "invalid_dispatch_token": 409,
    "job_terminal": 409,
    "job_not_found": 404,
    "job_limit_exceeded": 409,
    "queue_quota_exceeded": 409,
    "preset_quota_exceeded": 409,
    "environment_quota_exceeded": 409,
    "unsupported_history": 409,
    "pool_quota_exceeded": 409,
    "partition_quota_exceeded": 409,
    "client_quota_exceeded": 409,
    "state_corrupt": 503,
    "state_inconsistent": 503,
    "state_write_failed": 503,
    "pool_state_unpriced": 503,
    "pool_missing": 503,
    "rate_state_unavailable": 503,
    "invalid_resources": 422,
    "route_closed": 409,
    "route_not_connected": 409,
    "target_suspended": 409,
    "unresolved_artifact": 409,
    "digest_mismatch": 409,
    "stale_revision": 409,
    "duplicate_target": 409,
    "duplicate_include": 409,
    "confirmation_required": 400,
    "invalid_fragment": 400,
    "acl_not_in_fragment": 400,
    "invalid_config": 400,
    "invalid_target": 400,
    "invalid_include_path": 400,
    "symlink_rejected": 400,
    "unsafe_permissions": 403,
    "lock_busy": 409,
    "validation_failed": 422,
    "config_not_found": 404,
    "expected_revision_required": 400,
    "apply_failed": 500,
    "shared_profile_conflict": 409,
    "cluster_mismatch": 409,
    "data_not_found": 404,
    "data_access_denied": 403,
    "data_grant_revoked": 409,
    "data_source_missing": 422,
    "data_source_not_directory": 422,
    "data_source_changed": 422,
    "data_source_unavailable": 422,
    "data_source_protected": 422,
    "data_source_invalid": 422,
    "mount_path_conflict": 409,
    "shared_data_access_conflict": 409,
    "data_activation_timeout": 504,
    "data_capability_missing": 409,
    "request_state_conflict": 409,
    "route_required": 409,
    "invalid_regex": 400,
    "invalid_cursor": 400,
    "job_not_started": 409,
    "job_expired": 409,
    "job_unavailable": 503,
    "mount_not_selected": 409,
    "artifact_not_found": 404,
    "artifact_changed": 409,
    "incomplete_binding": 409,
    "target_mismatch": 409,
    "unsupported_capability": 409,
}


class _RetrievalMalformed(Exception):
    """A helper retrieval record violated the bounded wire contract."""


class _ArtifactChanged(Exception):
    """The artifact version returned by the helper no longer matches."""


def _normalize_artifact_relative_path(
    value: object, *, allow_empty: bool
) -> str | None:
    if not isinstance(value, str):
        return None
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError:
        return None
    if len(encoded) > _ARTIFACT_PATH_MAX_BYTES:
        return None
    for ch in value:
        code = ord(ch)
        if code == 0x5C or code < 0x20 or code == 0x7F:
            return None
        if unicodedata.category(ch) in ("Cs", "Cc", "Cf"):
            return None
    if value == "":
        return value if allow_empty else None
    if value.startswith("/") or value.endswith("/") or "//" in value:
        return None
    for part in value.split("/"):
        if part in ("", ".", ".."):
            return None
        if len(part.encode("utf-8")) > _ARTIFACT_PATH_COMPONENT_MAX_BYTES:
            return None
    return value


def _decode_artifact_cursor(value: object) -> str | None:
    """Return the validated ``after`` path for a canonical cursor, or None."""
    if (
        not isinstance(value, str)
        or not value
        or len(value) > _ARTIFACT_CURSOR_MAX_CHARS
        or _ARTIFACT_BASE64URL_RE.fullmatch(value) is None
    ):
        return None
    padded = value + "=" * ((4 - len(value) % 4) % 4)
    try:
        raw = base64.urlsafe_b64decode(padded.encode("ascii"))
        doc = json.loads(raw.decode("utf-8"))
    except (ValueError, binascii.Error, UnicodeError):
        return None
    if not isinstance(doc, dict) or set(doc) != {"v", "after"}:
        return None
    if type(doc.get("v")) is not int or doc.get("v") != 1:
        return None
    after = _normalize_artifact_relative_path(
        doc.get("after"), allow_empty=False
    )
    if after is None:
        return None
    try:
        canonical = json.dumps(
            doc,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        ).encode("utf-8")
        reencoded = (
            base64.urlsafe_b64encode(canonical).decode("ascii").rstrip("=")
        )
    except (TypeError, ValueError, UnicodeError):
        return None
    if reencoded != value:
        return None
    return after


def _query_value_single(
    request: web.Request, name: str, *, allow_empty: bool = False
) -> str | None:
    query = request.query
    getall = getattr(query, "getall", None)
    if callable(getall):
        values = list(getall(name, []))
    elif name in query:
        values = [query.get(name)]
    else:
        values = []
    if not values:
        return None
    if len(values) != 1:
        raise PolicyError(
            "invalid_request", f"'{name}' query parameter must occur once"
        )
    value = values[0]
    if not isinstance(value, str) or (value == "" and not allow_empty):
        raise PolicyError(
            "invalid_request", f"'{name}' query parameter is invalid"
        )
    return value


def _query_decimal_int(
    request: web.Request,
    name: str,
    *,
    default: int | None,
    minimum: int,
    maximum: int,
) -> int | None:
    raw = _query_value_single(request, name)
    if raw is None:
        return default
    if re.fullmatch(r"[0-9]{1,19}", raw) is None:
        raise PolicyError(
            "invalid_request", f"'{name}' must be a non-negative integer"
        )
    value = int(raw)
    if value < minimum or value > maximum:
        raise PolicyError(
            "invalid_request", f"'{name}' is out of range"
        )
    return value


def _query_strict_bool(
    request: web.Request, name: str, *, default: bool
) -> bool:
    raw = _query_value_single(request, name)
    if raw is None:
        return default
    if raw == "true":
        return True
    if raw == "false":
        return False
    raise PolicyError("invalid_request", f"'{name}' must be 'true' or 'false'")


def _reject_unknown_query_keys(
    request: web.Request, allowed: frozenset[str]
) -> None:
    unknown = set(request.query.keys()) - allowed
    if unknown:
        raise PolicyError("invalid_request", "request has unknown query fields")
    getall = getattr(request.query, "getall", None)
    if callable(getall):
        for key in allowed:
            if len(list(getall(key, []))) > 1:
                raise PolicyError(
                    "invalid_request",
                    "query parameters must be supplied once",
                )


def _parse_job_artifacts_query(request: web.Request) -> dict[str, Any]:
    _reject_unknown_query_keys(
        request,
        frozenset({"mount", "path", "recursive", "cursor", "limit"}),
    )
    mount = _query_value_single(request, "mount")
    if mount is None or _ARTIFACT_MOUNT_RE.fullmatch(mount) is None:
        raise PolicyError("invalid_request", "mount is invalid")
    raw_path = request.query.get("path", "")
    if not isinstance(raw_path, str):
        raise PolicyError("invalid_request", "path is invalid")
    path = _normalize_artifact_relative_path(raw_path, allow_empty=True)
    if path is None:
        raise PolicyError("invalid_request", "path is invalid")
    recursive = _query_strict_bool(request, "recursive", default=False)
    cursor = _query_value_single(request, "cursor", allow_empty=True)
    if cursor is not None and _decode_artifact_cursor(cursor) is None:
        raise PolicyError("invalid_cursor", "cursor is invalid")
    limit = _query_decimal_int(
        request,
        "limit",
        default=_ARTIFACT_LIST_DEFAULT_LIMIT,
        minimum=_ARTIFACT_LIST_MIN_LIMIT,
        maximum=_ARTIFACT_LIST_MAX_LIMIT,
    )
    assert limit is not None
    return {
        "mount": mount,
        "path": path,
        "recursive": recursive,
        "cursor": cursor,
        "limit": limit,
    }


def _parse_job_artifact_read_query(request: web.Request) -> dict[str, Any]:
    _reject_unknown_query_keys(
        request,
        frozenset({"mount", "path", "offset", "limit", "version"}),
    )
    mount = _query_value_single(request, "mount")
    if mount is None or _ARTIFACT_MOUNT_RE.fullmatch(mount) is None:
        raise PolicyError("invalid_request", "mount is invalid")
    raw_path = _query_value_single(request, "path")
    if raw_path is None:
        raise PolicyError("invalid_request", "path is required")
    path = _normalize_artifact_relative_path(raw_path, allow_empty=False)
    if path is None:
        raise PolicyError("invalid_request", "path is invalid")
    offset = _query_decimal_int(
        request,
        "offset",
        default=0,
        minimum=0,
        maximum=_MAX_QUERY_OFFSET,
    )
    limit = _query_decimal_int(
        request,
        "limit",
        default=_ARTIFACT_READ_DEFAULT_LIMIT,
        minimum=_ARTIFACT_READ_MIN_LIMIT,
        maximum=_ARTIFACT_READ_MAX_LIMIT,
    )
    version = _query_value_single(request, "version")
    if version is not None and _HEX64_RE.fullmatch(version) is None:
        raise PolicyError("invalid_request", "version is invalid")
    assert offset is not None and limit is not None
    return {
        "mount": mount,
        "path": path,
        "offset": offset,
        "limit": limit,
        "version": version,
    }


def _parse_job_logs_paging_query(
    request: web.Request,
) -> tuple[int | None, int | None]:
    offset = _query_decimal_int(
        request,
        "offset",
        default=None,
        minimum=0,
        maximum=_MAX_QUERY_OFFSET,
    )
    limit = _query_decimal_int(
        request,
        "limit",
        default=None,
        minimum=_JOB_LOG_PAGING_MIN_LIMIT,
        maximum=_JOB_LOG_PAGING_MAX_LIMIT,
    )
    if limit is not None and offset is None:
        raise PolicyError("invalid_request", "'limit' requires 'offset'")
    return offset, limit


def _clean_retrieval_result(
    raw_result: object, record: "jobcore.JobRecord"
) -> dict[str, Any] | None:
    if not isinstance(raw_result, Mapping):
        return None
    if raw_result.get("job_id") != record.job_id:
        return None
    expected_scheduler = record.slurm_job_id
    raw_scheduler = raw_result.get("slurm_job_id")
    if expected_scheduler is None:
        if raw_scheduler is not None:
            return None
    elif raw_scheduler != expected_scheduler:
        return None
    clean: dict[str, Any] = {}
    for key in (
        "version",
        "job_id",
        "slurm_job_id",
        "exit_code",
        "state",
        "finished_at",
    ):
        if key not in raw_result:
            continue
        value = raw_result.get(key)
        if key in ("version", "exit_code"):
            if type(value) is not int:
                return None
            clean[key] = value
        elif key == "finished_at":
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                return None
            if isinstance(value, float) and not math.isfinite(value):
                return None
            clean[key] = value
        else:
            if not isinstance(value, str):
                return None
            if len(value) > 256:
                continue
            try:
                value.encode("utf-8")
            except UnicodeEncodeError:
                return None
            clean[key] = value
    return clean or None


def _map_artifact_helper_failure(status: str, code: str) -> str:
    if status == "unsupported" or code in (
        "unknown_field",
        "unsupported_operation",
        "unsupported_capability",
    ):
        return "unsupported_capability"
    if code in ("job_state_missing", "settings_missing", "data_plan_missing"):
        return "job_expired"
    if code == "mount_not_selected":
        return "mount_not_selected"
    if code == "artifact_not_found":
        return "artifact_not_found"
    if code == "artifact_changed":
        return "artifact_changed"
    if code == "invalid_cursor":
        return "invalid_cursor"
    if code == "symlink_rejected":
        return "symlink_rejected"
    if code in ("path_invalid", "invalid_request"):
        return "invalid_request"
    return "job_unavailable"


def _map_paging_log_helper_failure(
    record: "jobcore.JobRecord", status: str, code: str
) -> str:
    if status == "unsupported" or code in (
        "unknown_field",
        "unsupported_operation",
        "unsupported_capability",
    ):
        return "unsupported_capability"
    if code in ("job_state_missing", "settings_missing", "data_plan_missing"):
        return "job_expired" if record.state == jobcore.TERMINAL else "logs_unavailable"
    return "job_unavailable"


def _validate_artifact_list_record(
    record: "jobcore.JobRecord",
    raw: Mapping[str, object],
    *,
    mount: str,
    path: str,
    recursive: bool,
    limit: int,
) -> dict[str, Any]:
    if (
        raw.get("managed_job_id") != record.job_id
        or raw.get("artifact_op") != "list"
        or raw.get("mount") != mount
        or raw.get("path") != path
        or raw.get("recursive") is not recursive
    ):
        raise _RetrievalMalformed()
    entries_raw = raw.get("entries")
    if not isinstance(entries_raw, list) or len(entries_raw) > limit:
        raise _RetrievalMalformed()
    entries: list[dict[str, Any]] = []
    for item in entries_raw:
        if not isinstance(item, Mapping):
            raise _RetrievalMalformed()
        entry_path = _normalize_artifact_relative_path(
            item.get("path"), allow_empty=False
        )
        entry_type = item.get("type")
        if entry_path is None or not isinstance(entry_type, str) or entry_type not in (
            "file",
            "directory",
        ):
            raise _RetrievalMalformed()
        size = item.get("size")
        if entry_type == "file":
            if type(size) is not int or size < 0:
                raise _RetrievalMalformed()
        elif size is not None:
            raise _RetrievalMalformed()
        entries.append(
            {"path": entry_path, "type": entry_type, "size": size}
        )
    next_cursor = raw.get("next_cursor")
    if next_cursor is not None:
        if _decode_artifact_cursor(next_cursor) is None:
            raise _RetrievalMalformed()
    truncated = raw.get("truncated")
    complete = raw.get("complete")
    if type(truncated) is not bool or type(complete) is not bool:
        raise _RetrievalMalformed()
    if truncated and next_cursor is not None:
        raise _RetrievalMalformed()
    if complete is not (next_cursor is None and not truncated):
        raise _RetrievalMalformed()
    result = _clean_retrieval_result(raw.get("result"), record)
    return {
        "job_id": record.job_id,
        "target": record.target,
        "run_mode": "headless",
        "mount": mount,
        "path": path,
        "recursive": recursive,
        "entries": entries,
        "next_cursor": next_cursor,
        "truncated": truncated,
        "complete": complete,
        "result": result,
    }


def _validate_artifact_read_record(
    record: "jobcore.JobRecord",
    raw: Mapping[str, object],
    *,
    mount: str,
    path: str,
    offset: int,
    limit: int,
    version: str | None,
) -> dict[str, Any]:
    if (
        raw.get("managed_job_id") != record.job_id
        or raw.get("artifact_op") != "read"
        or raw.get("mount") != mount
        or raw.get("path") != path
    ):
        raise _RetrievalMalformed()
    size = raw.get("size")
    rec_offset = raw.get("offset")
    next_offset = raw.get("next_offset")
    bytes_read = raw.get("bytes_read")
    if (
        type(size) is not int
        or size < 0
        or type(rec_offset) is not int
        or rec_offset != offset
        or type(next_offset) is not int
        or next_offset < 0
        or type(bytes_read) is not int
        or bytes_read < 0
        or bytes_read > limit
    ):
        raise _RetrievalMalformed()
    eof = raw.get("eof")
    complete = raw.get("complete")
    truncated = raw.get("truncated")
    if (
        type(eof) is not bool
        or type(complete) is not bool
        or type(truncated) is not bool
    ):
        raise _RetrievalMalformed()
    if offset <= size:
        if next_offset != offset + bytes_read:
            raise _RetrievalMalformed()
        if offset < size and bytes_read == 0:
            raise _RetrievalMalformed()
    if next_offset > size:
        raise _RetrievalMalformed()
    if offset >= size:
        if bytes_read != 0 or next_offset != size:
            raise _RetrievalMalformed()
    if eof is not (next_offset >= size):
        raise _RetrievalMalformed()
    if complete is not eof:
        raise _RetrievalMalformed()
    if truncated is not (next_offset < size):
        raise _RetrievalMalformed()
    sha256 = raw.get("sha256")
    artifact_version = raw.get("artifact_version")
    if (
        not isinstance(sha256, str)
        or _HEX64_RE.fullmatch(sha256) is None
        or not isinstance(artifact_version, str)
        or _HEX64_RE.fullmatch(artifact_version) is None
    ):
        raise _RetrievalMalformed()
    data_b64 = raw.get("data_b64")
    if not isinstance(data_b64, str):
        raise _RetrievalMalformed()
    try:
        decoded = base64.b64decode(data_b64.encode("ascii"), validate=True)
    except (ValueError, UnicodeEncodeError, binascii.Error):
        raise _RetrievalMalformed() from None
    if base64.b64encode(decoded).decode("ascii") != data_b64:
        raise _RetrievalMalformed()
    if len(decoded) != bytes_read:
        raise _RetrievalMalformed()
    if hashlib.sha256(decoded).hexdigest() != sha256:
        raise _RetrievalMalformed()
    if version is not None and artifact_version != version:
        raise _ArtifactChanged()
    result = _clean_retrieval_result(raw.get("result"), record)
    return {
        "job_id": record.job_id,
        "target": record.target,
        "run_mode": "headless",
        "mount": mount,
        "path": path,
        "size": size,
        "offset": offset,
        "next_offset": next_offset,
        "eof": eof,
        "complete": complete,
        "truncated": truncated,
        "bytes_read": bytes_read,
        "sha256": sha256,
        "data_base64": data_b64,
        "artifact_version": artifact_version,
        "result": result,
    }


def _job_logs_paging_base(
    record: "jobcore.JobRecord",
    stream: str,
    offset: int,
    limit: int,
) -> dict[str, Any]:
    payload: dict[str, Any] = {
        "job_id": record.job_id,
        "target": record.target,
        "run_mode": "headless",
        "state": record.state,
        "scheduler_state": record.scheduler_state,
        "terminal_reason": record.terminal_reason,
        "slurm_job_id": record.slurm_job_id,
        "available": False,
        "code": "",
        "result": None,
        "paging": True,
        "offset": offset,
        "limit": limit,
    }
    streams = ("stdout", "stderr") if stream == "both" else (stream,)
    for name in streams:
        payload[name] = ""
        payload[f"{name}_present"] = False
        payload[f"{name}_offset"] = offset
        payload[f"{name}_next_offset"] = offset
        payload[f"{name}_size"] = None
        payload[f"{name}_eof"] = True
        payload[f"{name}_complete"] = True
        payload[f"{name}_truncated"] = False
    return payload


def _validate_logs_page_record(
    record: "jobcore.JobRecord",
    raw: Mapping[str, object],
    *,
    stream: str,
    offset: int,
    limit: int,
) -> dict[str, Any]:
    log_offset = raw.get("log_offset")
    log_limit = raw.get("log_limit")
    if (
        raw.get("paging") is not True
        or type(log_offset) is not int
        or log_offset != offset
        or type(log_limit) is not int
        or log_limit != limit
    ):
        raise _RetrievalMalformed()
    managed_job_id = raw.get("managed_job_id")
    if managed_job_id is not None and managed_job_id != record.job_id:
        raise _RetrievalMalformed()
    scheduler_id = raw.get("scheduler_id")
    if (
        scheduler_id is not None
        and record.slurm_job_id is not None
        and scheduler_id != record.slurm_job_id
    ):
        raise _RetrievalMalformed()
    result = _clean_retrieval_result(raw.get("result"), record)
    payload = _job_logs_paging_base(record, stream, offset, limit)
    payload["result"] = result
    streams = ("stdout", "stderr") if stream == "both" else (stream,)
    for name in streams:
        text = raw.get(name)
        if not isinstance(text, str) or len(text) > 65536:
            raise _RetrievalMalformed()
        present = raw.get(f"{name}_present")
        if type(present) is not bool:
            raise _RetrievalMalformed()
        stream_offset = raw.get(f"{name}_offset")
        if type(stream_offset) is not int or stream_offset != offset:
            raise _RetrievalMalformed()
        next_offset = raw.get(f"{name}_next_offset")
        if type(next_offset) is not int or next_offset < 0:
            raise _RetrievalMalformed()
        size = raw.get(f"{name}_size")
        if size is not None and (type(size) is not int or size < 0):
            raise _RetrievalMalformed()
        eof = raw.get(f"{name}_eof")
        complete = raw.get(f"{name}_complete")
        truncated = raw.get(f"{name}_truncated")
        if (
            type(eof) is not bool
            or type(complete) is not bool
            or type(truncated) is not bool
        ):
            raise _RetrievalMalformed()
        if not present:
            if (
                size is not None
                or next_offset != offset
                or eof is not True
                or complete is not True
                or truncated is not False
                or text != ""
            ):
                raise _RetrievalMalformed()
        else:
            if size is None:
                raise _RetrievalMalformed()
            if offset >= size:
                if (
                    next_offset != size
                    or eof is not True
                    or complete is not True
                    or truncated is not False
                    or text != ""
                ):
                    raise _RetrievalMalformed()
            else:
                if next_offset <= offset:
                    raise _RetrievalMalformed()
                if next_offset - offset > limit + _LOG_ANSI_CSI_MAX_BYTES:
                    raise _RetrievalMalformed()
                if next_offset > size:
                    raise _RetrievalMalformed()
                if eof is not (next_offset >= size):
                    raise _RetrievalMalformed()
                if complete is not eof:
                    raise _RetrievalMalformed()
                if truncated is not (next_offset < size):
                    raise _RetrievalMalformed()
        payload[name] = text
        payload[f"{name}_present"] = present
        payload[f"{name}_offset"] = stream_offset
        payload[f"{name}_next_offset"] = next_offset
        payload[f"{name}_size"] = size
        payload[f"{name}_eof"] = eof
        payload[f"{name}_complete"] = complete
        payload[f"{name}_truncated"] = truncated
    stdout_present = raw.get("stdout_present") is True
    stderr_present = raw.get("stderr_present") is True
    if stream == "stdout":
        available = stdout_present
    elif stream == "stderr":
        available = stderr_present
    else:
        available = bool(
            stdout_present or stderr_present or result is not None
        )
    payload["available"] = available
    if not available:
        payload["code"] = "logs_not_created"
    return payload


def _correlation_for(request: web.Request) -> str:
    try:
        supplied = request.headers.get(CORRELATION_HEADER)
    except Exception:  # noqa: BLE001 - synthetic request in unit tests
        supplied = None
    if isinstance(supplied, str) and _CORRELATION_RE.match(supplied.strip()):
        return supplied.strip()
    return "corr-" + uuid.uuid4().hex


def _operation_from_path(path: str) -> str | None:
    if path.startswith("/v1/data/"):
        parts = path.strip("/").split("/")
        if len(parts) >= 3:
            suffix = parts[2]
            if suffix in ("requests", "resources", "resolve", "grants"):
                if len(parts) >= 5:
                    action = parts[4]
                    if action in ("cancel", "approve", "deny", "revoke"):
                        return f"data-{action}"
                return f"data-{suffix}"
    if path.startswith("/v1/jobs/"):
        parts = path.strip("/").split("/")
        if len(parts) == 4 and parts[3] == "artifacts":
            return "job_artifacts"
        if len(parts) == 4 and parts[3] == "logs":
            return "job_logs"
        if (
            len(parts) == 5
            and parts[3] == "artifacts"
            and parts[4] == "read"
        ):
            return "job_artifact_read"
    if path == "/v1/exec":
        return "exec"
    if path == "/v1/reload":
        return "reload"
    if path.startswith("/v1/clients/") and path.endswith("/revoke"):
        return "client-revoke"
    if path.startswith("/v1/sessions"):
        return "sessions"
    if path.startswith("/v1/files"):
        return "files"
    for suffix in _AUDITED_SUFFIXES:
        if path.endswith(suffix):
            return suffix.lstrip("/")
    if "/drafts/" in path:
        return "drafts"
    return None


def _request_get(request: Any, key: str, default: Any = None) -> Any:
    getter = getattr(request, "get", None)
    if not callable(getter):
        return default
    try:
        return getter(key, default)
    except Exception:  # noqa: BLE001
        return default


def _seed_audit_context(request: web.Request) -> None:
    if _request_get(request, "audit_context") is not None:
        return
    path = getattr(request, "path", None)
    if not isinstance(path, str):
        return
    operation = _operation_from_path(path)
    if operation is None:
        return
    try:
        target = request.match_info.get("target")
    except Exception:  # noqa: BLE001
        target = None
    try:
        request["audit_context"] = {
            "principal": None,
            "target": target,
            "operation": operation,
            "outcome": "unknown",
            "started_monotonic": time.monotonic(),
        }
    except Exception:  # noqa: BLE001 - synthetic request in unit tests
        return


_AUDIT_SCHEDULER_EVIDENCE_MAX_CHARS = 512


def _sanitize_audit_scheduler_evidence(value: object) -> str | None:
    """Flatten and bound operator scheduler evidence for structured audit."""
    if not isinstance(value, str):
        return None
    cleaned = "".join(ch if ch.isprintable() else " " for ch in value)
    cleaned = " ".join(cleaned.split())
    if not cleaned:
        return None
    if len(cleaned) > _AUDIT_SCHEDULER_EVIDENCE_MAX_CHARS:
        cleaned = (
            cleaned[: _AUDIT_SCHEDULER_EVIDENCE_MAX_CHARS - 3].rstrip()
            + "..."
        )
    return cleaned


_LOG_EXCEPTION_DETAIL_MAX_CHARS = 256
_BEARER_HEADER_RE = re.compile(r"(?i)\bbearer\s+\S+")
_CORRELATION_TOKEN_RE = re.compile(r"\bcmcp-[A-Za-z0-9._:-]+")


def _bounded_exception_detail(
    exc: BaseException, *, secrets: tuple[str, ...] = ()
) -> str:
    """Flatten and bound exception text, removing known tokens before logging."""
    text = str(exc)
    for secret in secrets:
        if secret:
            text = text.replace(secret, "[redacted]")
    text = _BEARER_HEADER_RE.sub("Bearer [redacted]", text)
    text = _CORRELATION_TOKEN_RE.sub("[redacted-token]", text)
    cleaned = "".join(ch if ch.isprintable() else " " for ch in text)
    cleaned = " ".join(cleaned.split())
    if not cleaned:
        return ""
    if len(cleaned) > _LOG_EXCEPTION_DETAIL_MAX_CHARS:
        cleaned = (
            cleaned[: _LOG_EXCEPTION_DETAIL_MAX_CHARS - 3].rstrip() + "..."
        )
    return cleaned


def _audit_resources(value: object) -> dict[str, int] | None:
    if not isinstance(value, Mapping):
        return None
    resources: dict[str, int] = {}
    for key in _AUDIT_RESOURCE_KEYS:
        item = value.get(key)
        if isinstance(item, bool) or not isinstance(item, int):
            continue
        resources[key] = item
    return resources or None


def _set_audit_context(request: Any, **values: Any) -> None:
    context = _request_get(request, "audit_context")
    if not isinstance(context, dict):
        return
    for key, value in values.items():
        if value is not None and value != "":
            context[key] = value


def _audit_request(
    request: web.Request,
    *,
    outcome: str,
    code: str | None = None,
    http_status: int | None = None,
    **extra: Any,
) -> None:
    context = _request_get(request, "audit_context")
    if not isinstance(context, dict):
        return
    payload: dict[str, Any] = {
        "event": "slurm_audit",
        "correlation_id": _request_get(request, "correlation_id"),
        "principal": context.get("principal"),
        "target": context.get("target"),
        "operation": context.get("operation"),
        "outcome": outcome,
        "code": code or "",
    }
    if http_status is not None:
        payload["http_status"] = int(http_status)
    for key in (
        "queue",
        "environment",
        "deployment_id",
        "plan_digest",
        "run_mode",
        "workspace",
        "policy_revision",
        "job_id",
        "retry_after",
        "reason",
        "operator",
        "scheduler_evidence",
        "confirm_absent",
        "unsent_before_dispatch",
        "unsent",
        "request_id",
        "grant_id",
        "resource_id",
        "handle",
        "revision",
        "resource_revision",
        "grant_revision",
        "requested_access",
        "approved_access",
        "access",
        "elevation",
        "decision",
        "matched_field",
        "data_handles",
        "data_mounts",
        "data_audience",
        "data_activation",
        "allowed",
        "nonce",
        "sent",
        "send_code",
        "closed_shared_sessions",
    ):
        value = extra.get(key)
        if value is None:
            value = context.get(key)
        if key == "scheduler_evidence":
            value = _sanitize_audit_scheduler_evidence(value)
        if value is not None and value != "":
            payload[key] = value
    affected_value = extra.get("affected")
    if affected_value is None:
        affected_value = context.get("affected")
    if isinstance(affected_value, Mapping):
        payload["affected"] = {
            str(key): list(value)
            for key, value in affected_value.items()
            if isinstance(value, (list, tuple))
        }
    resources = _audit_resources(
        extra.get("resources")
        if extra.get("resources") is not None
        else context.get("resources")
    )
    if resources is not None:
        payload["resources"] = resources
    started = context.get("started_monotonic")
    if not isinstance(started, (int, float)):
        started = _request_get(request, "_audit_started_at")
    if isinstance(started, (int, float)):
        payload["duration_ms"] = max(
            0, int(round((time.monotonic() - float(started)) * 1000))
        )
    elif isinstance(context.get("duration_ms"), (int, float)):
        payload["duration_ms"] = max(0, int(round(context["duration_ms"])))
    request["_audited"] = True
    log.info(
        "slurm_audit %s",
        json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str),
    )


def _validated_job_wait_timeout(value: object) -> float:
    """Validate a job-wait timeout: finite, non-negative and bounded."""
    try:
        timeout = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        raise ValueError("timeout must be a number") from None
    if not math.isfinite(timeout):
        raise ValueError("timeout must be finite")
    if timeout < 0 or timeout > JOB_WAIT_MAX_TIMEOUT:
        raise ValueError(
            f"timeout must be between 0 and {JOB_WAIT_MAX_TIMEOUT:g} seconds"
        )
    return timeout


def _snapshot_file(path: Path) -> tuple[bool, str, int | None]:
    """Capture exact content, existence and mode for compensating rollback.

    Reading bytes (then decoding UTF-8) preserves CRLF and trailing-newline
    details that ``Path.read_text`` universal-newline handling would rewrite.
    """
    try:
        mode = path.stat().st_mode & 0o777
        return True, path.read_bytes().decode("utf-8"), mode
    except FileNotFoundError:
        return False, "", None


def _restore_file_snapshot(path: Path, snapshot: tuple[bool, str, int | None]) -> None:
    """Restore a file snapshot exactly (including removing a created file)."""
    from .config import _atomic_write, _config_file_lock

    existed, text, mode = snapshot
    with _config_file_lock(path):
        if existed:
            _atomic_write(path, text, mode=mode)
            return
        try:
            path.unlink()
        except FileNotFoundError:
            pass


def _normalized_empty_table(data: dict, key: str) -> dict:
    """Normalize an emptied parent table for semantic TOML comparison.

    An appended block creates an implicit super-table when the operator had no
    table header; deleting its last entry makes tomlkit render no table at
    all.  An explicit operator header (for example an empty ``[clients]`` or
    ``[tokens]`` header) remains in place and reparses as ``{key: {}}``.  Both
    forms are semantically identical, so accept either while still comparing
    every other value exactly.
    """
    normalized = dict(data)
    value = normalized.get(key)
    if isinstance(value, dict) and not value:
        normalized.pop(key, None)
    return normalized


def _remove_appended_client(path: Path, client_id: str) -> bool:
    """Remove one appended ``[clients.<id>]`` table from the entry config."""
    import tomllib

    import tomlkit

    from .config import _atomic_write, _config_file_lock

    with _config_file_lock(path):
        original = path.read_text(encoding="utf-8")
        try:
            raw = tomllib.loads(original)
            document = tomlkit.parse(original)
        except Exception as exc:
            raise ConfigError(str(exc)) from exc
        changed = False
        if "clients" in document:
            clients = document["clients"]
            try:
                present = client_id in clients
            except TypeError:
                present = False
            if present:
                del clients[client_id]
                changed = True
        if not changed:
            return False
        updated = document.as_string()
        try:
            reparsed = tomllib.loads(updated)
        except Exception as exc:
            raise ConfigError(str(exc)) from exc
        expected = dict(raw)
        expected_clients = dict(raw.get("clients") or {})
        expected_clients.pop(client_id, None)
        if expected_clients:
            expected["clients"] = expected_clients
        else:
            expected.pop("clients", None)
        if _normalized_empty_table(reparsed, "clients") != _normalized_empty_table(
            expected, "clients"
        ):
            raise ConfigError(
                "cannot safely remove the appended enrollment client block"
            )
        if path.read_text(encoding="utf-8") != original:
            raise ConfigError(
                "configuration changed while removing the enrollment client"
            )
        mode = path.stat().st_mode & 0o777
        _atomic_write(path, updated, mode=mode)
        return True


def _remove_token_entry(path: Path, client_id: str) -> bool:
    """Remove one ``client_id`` token hash from a TOML token file."""
    if not path.exists():
        return False
    import tomllib

    import tomlkit

    from .config import _atomic_write, _config_file_lock

    with _config_file_lock(path):
        if not path.exists():
            return False
        original = path.read_text(encoding="utf-8")
        try:
            raw = tomllib.loads(original)
            document = tomlkit.parse(original)
        except Exception as exc:
            raise ConfigError(str(exc)) from exc
        if "tokens" in raw:
            table_raw = raw["tokens"]
            if not isinstance(table_raw, dict):
                raise ConfigError(f"{path}: token file must contain a [tokens] table")
            if client_id not in table_raw:
                return False
            table = document["tokens"]
            if client_id not in table:
                return False
            del table[client_id]
            expected = dict(raw)
            expected_tokens = dict(table_raw)
            expected_tokens.pop(client_id, None)
            expected["tokens"] = expected_tokens
        else:
            if not isinstance(raw, dict) or client_id not in raw:
                return False
            if client_id not in document:
                return False
            del document[client_id]
            expected = dict(raw)
            expected.pop(client_id, None)
        updated = document.as_string()
        try:
            reparsed = tomllib.loads(updated)
        except Exception as exc:
            raise ConfigError(str(exc)) from exc
        if _normalized_empty_table(reparsed, "tokens") != _normalized_empty_table(
            expected, "tokens"
        ):
            raise ConfigError(
                "cannot safely remove the enrollment token entry"
            )
        if path.read_text(encoding="utf-8") != original:
            raise ConfigError(
                "token file changed while removing the enrollment token"
            )
        mode = path.stat().st_mode & 0o777
        _atomic_write(path, updated, mode=mode)
        return True


def _token_fingerprint(client: ClientConfig) -> str:
    """Short hash prefix that identifies a token without revealing it."""
    return "sha256:" + client.token_sha256.split(":", 1)[-1][:12]


def _revocation_obstacle(
    config: GatewayConfig, name: str, sources: Mapping[tuple[str, ...], Path]
) -> PolicyError | None:
    """Why client ``name`` cannot be revoked, or ``None`` if it can.

    A revocation edits what an enrollment writes: the client block in the entry
    file and the hash in the token file.
    """
    if config.clients[name].admin:
        return PolicyError(
            "operation_denied",
            f"client {name!r} is an administrator; remove it from the "
            "configuration by hand",
        )
    entry = Path(config.config_path or "").resolve()
    if {"token", "token_hash"} & config.raw["clients"][name].keys() or any(
        source.resolve() != entry
        for leaf, source in sources.items()
        if leaf[:2] == ("clients", name)
    ):
        return PolicyError(
            "unsupported",
            f"client {name!r} has an inline token or settings in an included "
            "file; remove it from the configuration by hand",
        )
    return None


def _require_revocable(config: GatewayConfig, name: str) -> Path:
    """Check a revocation against the files; return the entry file to edit.

    A configuration that the reload would refuse keeps the client active, so
    the result is validated before anything is written.
    """
    if not config.config_path:
        raise ConfigError("no config path recorded; cannot revoke a client")
    entry = Path(config.config_path)
    raw, _, sources = _load_toml_files(entry)
    if raw != config.raw:
        raise ConfigError(
            "the configuration files changed since they were loaded; reload and retry"
        )
    obstacle = _revocation_obstacle(config, name, sources)
    if obstacle is not None:
        raise obstacle
    del raw["clients"][name]
    parse_config(
        raw,
        config_path=config.config_path,
        token_file=config.token_file,
        include_paths=config.include_paths,
    )
    return entry


def _policy_status(code: str | None) -> int:
    if not code:
        return 401
    return int(POLICY_STATUS_CODES.get(str(code), 409))


def _outcome_for_code(code: str | None, status: int) -> str:
    text = str(code or "").lower()
    if status == 429 or code in RETRYABLE_POLICY_CODES:
        return "rate_limited"
    if "timeout" in text:
        return "timeout"
    if "malformed" in text or status == 400 or status == 413:
        return "malformed"
    if status == 403 or status == 401:
        return "rejected"
    if status == 404:
        return "rejected"
    if status == 409 or status == 422:
        return "rejected"
    if "unavailable" in text or "unsupported" in text:
        return "unavailable"
    return "rejected"


_PRESET_ERROR_PATH_RE = re.compile(
    r"^(?:target|queue|environment|allocation\.[a-z-]+|slurm\.sbatch\.time)$"
)
_PRESET_ERROR_REASON_RE = re.compile(r"^[a-z][a-z0-9_]{0,63}$")


def _safe_preset_error_path(value: object) -> str | None:
    if not isinstance(value, str) or not value:
        return None
    if not _PRESET_ERROR_PATH_RE.match(value):
        return None
    return value


def _safe_preset_error_reason(value: object) -> str | None:
    if not isinstance(value, str) or not value:
        return None
    if not _PRESET_ERROR_REASON_RE.match(value):
        return None
    return value


def _structured_error(
    *,
    code: str,
    message: str,
    status: int,
    correlation_id: str,
    retry_after: int | None = None,
    path: str | None = None,
    reason: str | None = None,
    include_correlation_id: bool = True,
) -> web.Response:
    body: dict[str, Any] = {
        "code": code,
        "message": message,
    }
    if include_correlation_id:
        body["correlation_id"] = correlation_id
    headers = {CORRELATION_HEADER: correlation_id}
    safe_path = _safe_preset_error_path(path)
    if safe_path is not None:
        body["path"] = safe_path
    safe_reason = _safe_preset_error_reason(reason)
    if safe_reason is not None:
        body["reason"] = safe_reason
    if status == 429:
        value = retry_after if isinstance(retry_after, int) and not isinstance(retry_after, bool) else 60
        value = max(1, min(60, value))
        body["retry_after"] = value
        headers["Retry-After"] = str(value)
    return web.json_response(body, status=status, headers=headers)


def _reject_duplicate_keys(pairs):
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _reject_json_constant(token: str):
    raise ValueError(f"non-finite JSON number {token}")


def _reject_json_float(token: str):
    value = float(token)
    if not math.isfinite(value):
        raise ValueError(f"non-finite JSON number {token}")
    return value


def _decode_closed_json(raw: bytes) -> dict[str, Any]:
    if not raw.strip():
        return {}
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise PolicyError("invalid_request", "body must be UTF-8 JSON") from exc
    try:
        parsed = json.loads(
            text,
            object_pairs_hook=_reject_duplicate_keys,
            parse_constant=_reject_json_constant,
            parse_float=_reject_json_float,
        )
    except Exception as exc:
        raise PolicyError(
            "invalid_request",
            "body must be valid JSON without duplicate keys or non-finite numbers",
        ) from exc
    if not isinstance(parsed, dict):
        raise PolicyError("invalid_request", "body must be a JSON object")
    return parsed


async def _read_closed_json(
    request: web.Request, *, max_bytes: int = NEW_JSON_BODY_MAX_BYTES
) -> dict[str, Any]:
    if not request.can_read_body:
        return {}
    length = request.content_length
    if length is not None and length > max_bytes:
        raise PolicyError(
            "request_too_large", "request body exceeds the permitted size"
        )
    chunks: list[bytes] = []
    total = 0
    while True:
        try:
            chunk = await request.content.read(65536)
        except Exception as exc:  # aiohttp may raise its own 413
            status = getattr(exc, "status", None)
            if status == 413:
                raise PolicyError(
                    "request_too_large",
                    "request body exceeds the permitted size",
                ) from exc
            raise PolicyError("invalid_request", "body could not be read") from exc
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            raise PolicyError(
                "request_too_large", "request body exceeds the permitted size"
            )
        chunks.append(chunk)
    return _decode_closed_json(b"".join(chunks))


def _require_allowed_fields(body: Mapping[str, Any], allowed: set[str]) -> None:
    unknown = set(body) - set(allowed)
    if unknown:
        raise PolicyError("invalid_request", "request has unknown fields")


def _parse_gateway_body(model, body, boundary):
    """Validate a decoded body with a boundary model before any side effect."""
    try:
        return parse_gateway_request(model, body, boundary)
    except BoundaryError as exc:
        raise boundary_to_policy_error(exc) from None


def _minimal_target_row(status: Mapping[str, Any]) -> dict[str, Any]:
    """Project one full target status row to the minimal discovery shape."""
    raw_state = status.get("state")
    state = raw_state if isinstance(raw_state, str) else ""
    if status.get("enabled") is False:
        state = "suspended"
    raw_sharing = status.get("sharing")
    sharing = raw_sharing if isinstance(raw_sharing, str) else None
    remaining_jobs: int | None = None
    usage = status.get("usage")
    if isinstance(usage, Mapping):
        target_usage = usage.get("target")
        if isinstance(target_usage, Mapping):
            remaining = target_usage.get("remaining")
            if isinstance(remaining, int) and not isinstance(remaining, bool):
                remaining_jobs = remaining
    raw_name = status.get("name")
    name = raw_name if isinstance(raw_name, str) else ""
    return {
        "name": name,
        "state": state,
        "sharing": sharing,
        "remaining_jobs": remaining_jobs,
        "connected": state == "connected",
    }


def _query_required_string(request: web.Request, name: str) -> str:
    value = request.query.get(name)
    if not isinstance(value, str) or not value:
        raise PolicyError(
            "invalid_request", f"'{name}' query parameter is required"
        )
    return value


def _body_required_string(body: Mapping[str, Any], name: str) -> str:
    value = body.get(name)
    if not isinstance(value, str) or not value:
        raise PolicyError(
            "invalid_request", f"'{name}' must be a non-empty string"
        )
    return value


def _body_optional_string(
    body: Mapping[str, Any], name: str, default: str | None = None
) -> str | None:
    if name not in body:
        return default
    value = body.get(name)
    if value is None:
        return default
    if not isinstance(value, str):
        raise PolicyError("invalid_request", f"'{name}' must be a string")
    return value


def _body_int(
    body: Mapping[str, Any],
    name: str,
    *,
    default: int | None = None,
    required: bool = False,
) -> int | None:
    if name not in body:
        if required:
            raise PolicyError("invalid_request", f"'{name}' is required")
        return default
    value = body.get(name)
    if isinstance(value, bool) or not isinstance(value, int):
        raise PolicyError("invalid_request", f"'{name}' must be an integer")
    return value


def _body_number(
    body: Mapping[str, Any], name: str, *, default: float = 0.0
) -> float:
    if name not in body or body.get(name) in (None, ""):
        return default
    value = body.get(name)
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(float(value))
    ):
        raise PolicyError("invalid_request", f"'{name}' must be a number")
    return float(value)


def _bounded_json_response(
    payload: Any,
    *,
    max_bytes: int = NEW_RESPONSE_MAX_BYTES,
    status: int = 200,
    correlation_id: str | None = None,
    ensure_ascii: bool = True,
) -> web.Response:
    try:
        encoded = json.dumps(
            payload,
            separators=(",", ":"),
            allow_nan=False,
            default=str,
            ensure_ascii=ensure_ascii,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise PolicyError(
            "unavailable", "response could not be serialized safely"
        ) from exc
    if len(encoded) > max_bytes:
        raise PolicyError(
            "response_too_large", "response exceeds the permitted size"
        )
    headers = {}
    if correlation_id:
        headers[CORRELATION_HEADER] = correlation_id
    return web.Response(
        body=encoded, status=status, content_type="application/json", headers=headers
    )


RECOVERY_POLL_SECONDS = 5.0

# Job monitoring is adaptive: a job that is still being submitted, queued,
# started or stopped needs quick polls until it settles; a running job only
# needs a slow liveness poll.  A job with no last poll is due immediately.
DEFAULT_JOB_POLL_INTERVAL = 30.0
DEFAULT_JOB_POLL_STEADY_INTERVAL = 120.0
_JOB_FAST_POLL_STATES = frozenset(
    {
        jobcore.SUBMITTING,
        jobcore.SUBMISSION_UNKNOWN,
        jobcore.PENDING,
        jobcore.STARTING,
        jobcore.STOPPING,
    }
)

# How often the containers of a shared login are checked, and how long one may
# stay silent before it is stopped and gives up its share of the login.  The
# container runtime restarts a crashed container by itself, so most are back
# well within the grace period.
ENVIRONMENT_POLL_SECONDS = 30.0
CRASH_GRACE_SECONDS = 300.0

# A close command may need a short-lived route connection when the live tunnel
# is already gone (gateway shutdown after a lost route).  Bound the dial so
# shutdown cannot hang on an unreachable login node.
_CLOSE_ROUTE_TIMEOUT = 15.0

# Before that fresh dial, give session channels on a stale outer connection a
# bounded chance to drain.  This matches the mux bootstrap rule
# (``ssh_backend._wait_for_no_session_channels``): opening a second
# authenticated route while the old one still carries a live session channel
# can be refused by ``MaxSessions=1`` or trip fail2ban/account lockout.
_CLOSE_CHANNEL_DRAIN_TIMEOUT = 2.0


async def _wait_for_no_close_channels(
    connection: Any, timeout: float | None = None
) -> bool:
    """Wait briefly until *connection* has no live session channels.

    Mirrors ``ssh_backend._wait_for_no_session_channels`` but reports the
    outcome instead of proceeding anyway.  The channel table is private
    asyncssh state; when it is absent nothing can be inspected, so the drain is
    treated as complete.  Returns ``False`` only when channels remain at the
    deadline.
    """
    if timeout is None:
        timeout = _CLOSE_CHANNEL_DRAIN_TIMEOUT
    loop = asyncio.get_running_loop()
    deadline = loop.time() + max(0.0, timeout)
    while True:
        channels = getattr(connection, "_channels", None)
        if not isinstance(channels, dict):
            return True
        if not channels:
            return True
        if loop.time() >= deadline:
            return False
        await asyncio.sleep(0.01)


def _connection_closed(connection: Any) -> bool:
    """Best-effort ``asyncssh`` connection-closed probe."""
    checker = getattr(connection, "is_closed", None)
    if callable(checker):
        with contextlib.suppress(Exception):
            return bool(checker())
    return False


def _tunnel_alive(tunnel: Any) -> bool:
    """Best-effort liveness probe for a tunnel-like object."""
    checker = getattr(tunnel, "is_alive", None)
    if callable(checker):
        with contextlib.suppress(Exception):
            return bool(checker())
    return True


def _configured_state_root(config: GatewayConfig) -> Path:
    """Durable gateway job state root, derived from the environment/config.

    A temp directory is deliberately not a fallback: job records and lock
    files must survive a gateway restart.  The root is local to the gateway;
    the cluster keeps its own job state under the target's storage root.  Production
    callers pass an explicit ``--state-dir`` or ``COMPUTEMCP_STATE_DIR``; a
    config file places the state next to itself.  Tests pass a ``tmp_path``
    explicitly through ``Gateway(state_root=...)``.
    """
    env = os.environ.get("COMPUTEMCP_STATE_DIR")
    if env:
        return Path(env)
    if config.config_path:
        return Path(config.config_path).resolve().parent / "state"
    raise ConfigError(
        "no durable job state root: pass --state-dir, set "
        "COMPUTEMCP_STATE_DIR, or configure a gateway config file"
    )


def _container_env_fields(target: TargetConfig) -> dict[str, str]:
    """The container-description fields of the gateway->provisioner contract.

    Shared by :func:`build_provision_env` (plan/argv path) and
    ``Gateway._target_provision_env`` (best-effort path) so the two cannot
    drift.  ``COMPUTEMCP_SSH_USER`` is emitted only when a container or bundle
    block is present, matching the dialable-account rule.
    """
    container = target.container
    fields = {
        "COMPUTEMCP_CONTAINER_RUNTIME": container.runtime if container else "",
        "COMPUTEMCP_STORAGE_ROOT": (container.storage_root or "") if container else "",
        "COMPUTEMCP_IMAGE": (container.image or "") if container else "",
        "COMPUTEMCP_GPU_VENDORS": ",".join(container.gpus) if container else "",
        "COMPUTEMCP_HOST_HOME": (container.host_home or "") if container else "",
        "COMPUTEMCP_SANDBOX": (
            "true" if container is not None and container.sandbox else "false"
        ),
        # Where the provisioning helper builds the sandbox: "login" (default)
        # builds on the login/head node; "compute" lets the batch job build it
        # on the compute node (required on an architecture-mismatched partition).
        # Kept in this shared helper so the dial and provision paths cannot drift.
        "COMPUTEMCP_BUILD_LOCATION": (
            container.build_location if container is not None else "login"
        ),
        # Limits of a Docker or Podman container.  In a Slurm job the allocation decides.
        "COMPUTEMCP_CONTAINER_CPUS": "",
        "COMPUTEMCP_CONTAINER_MEMORY_MIB": "",
    }
    if target.home_base:
        fields["COMPUTEMCP_HOME_BASE"] = target.home_base
    if container is not None and target.slurm is None:
        if container.cpus is not None:
            fields["COMPUTEMCP_CONTAINER_CPUS"] = str(container.cpus)
        if container.memory_mib is not None:
            fields["COMPUTEMCP_CONTAINER_MEMORY_MIB"] = str(container.memory_mib)
        if container.shm_size_mib is not None:
            fields["COMPUTEMCP_CONTAINER_SHM_SIZE_MIB"] = str(container.shm_size_mib)
        if container.memory_swap_mib is not None:
            fields["COMPUTEMCP_CONTAINER_MEMORY_SWAP_MIB"] = str(
                container.memory_swap_mib
            )
        if container.oom_score_adj is not None:
            fields["COMPUTEMCP_CONTAINER_OOM_SCORE_ADJ"] = str(container.oom_score_adj)
    if target.container is not None or target.bundle is not None:
        # The container sshd allows only its own login account (default
        # ``ubuntu``); the helper creates it and AllowUsers it.  The gateway
        # dials the container as the same account, resolved through the single
        # ``container_login_user`` source of truth so the two cannot drift.
        fields["COMPUTEMCP_SSH_USER"] = container_login_user(target)
    return fields


def build_provision_env(target: TargetConfig, plan, sbatch_args, srun_args) -> dict[str, str]:
    """Build the gateway -> provisioner environment contract.

    The gateway converts the resolved plan, the rendered per-stage arguments
    and the container description into ``COMPUTEMCP_*`` variables that the
    trusted provisioning command consumes (see the design doc,
    "Gateway-to-provisioner interface").  Only the two ARGS variables and the
    plan/container variables are emitted: nothing here can collide with a user
    environment variable.

    ``COMPUTEMCP_SBATCH_ARGS`` / ``COMPUTEMCP_SRUN_ARGS`` carry one complete
    argument per newline with no trailing newline; an empty string means an
    empty argument list.  The two stages are rendered independently and never
    copied between each other.  Numeric per-node fields become an empty string
    when the plan has no value; ``COMPUTEMCP_NODES``, ``COMPUTEMCP_MAX_NODES``,
    ``COMPUTEMCP_EXCLUSIVE`` and ``COMPUTEMCP_MODE`` are always concrete.
    ``COMPUTEMCP_MAX_NODES`` carries the target's configured node ceiling and
    defaults to the single-node ceiling of 1.
    """
    def _num(value) -> str:
        return "" if value is None else str(value)

    allocation = getattr(target, "allocation", None)
    configured_max_nodes = (
        allocation.max_nodes if allocation is not None else None
    )
    max_nodes = (
        configured_max_nodes if configured_max_nodes is not None else 1
    )
    env = {
        "COMPUTEMCP_SBATCH_ARGS": "\n".join(sbatch_args),
        "COMPUTEMCP_SRUN_ARGS": "\n".join(srun_args),
        "COMPUTEMCP_NODES": str(plan.nodes),
        "COMPUTEMCP_MAX_NODES": str(max_nodes),
        "COMPUTEMCP_CPUS_PER_NODE": _num(plan.cpus_per_node),
        "COMPUTEMCP_GPUS_PER_NODE": _num(plan.gpus_per_node),
        "COMPUTEMCP_MEMORY_PER_NODE_MIB": _num(plan.memory_per_node_mib),
        "COMPUTEMCP_EXCLUSIVE": "true" if plan.exclusive else "false",
        "COMPUTEMCP_MODE": plan.mode,
        "COMPUTEMCP_SYSTEM": target.name,
    }
    env.update(_container_env_fields(target))
    # A deployed bundle target gets the container's authorized public key derived
    # from the target's SSH client key, so no per-site key placement is needed.
    # An explicit provision_command target keeps the previous environment.
    if target.bundle is not None:
        try:
            public_key = public_key_for(target)
        except BundleError as exc:
            raise ConfigError(str(exc)) from exc
        if public_key:
            env["COMPUTEMCP_SSH_PUBLIC_KEY"] = public_key
        # Pre-provision hooks run on the remote before the container runtime is
        # used.  The joined lines carry no trailing newline; an empty tuple
        # yields an empty string, which the helper treats as a no-op.
        env["COMPUTEMCP_PROVISION_ENV"] = "\n".join(target.bundle.provision_env)
    # A shell string cannot carry NUL or carriage return; refuse both here
    # (HTTP 400 at the edge) rather than let them reach the trusted provision
    # command (a CR in a value could smuggle an extra shell line).  LF stays
    # allowed: it is the intentional delimiter of the two ARGS variables, whose
    # individual arguments are already validated (allocation.py).
    for name, value in env.items():
        if "\x00" in value or "\r" in value:
            raise ConfigError(
                f"provisioning environment {name!r} contains a NUL byte or "
                f"carriage return"
            )
        if "\x00" in name or "\r" in name:
            raise ConfigError(
                f"provisioning environment name {name!r} contains a NUL byte "
                f"or carriage return"
            )
    return env


def plan_signature(summary: dict | None) -> tuple | None:
    """Effective per-node request of a stored plan summary, for mismatch checks.

    Two override sets that resolve to the same concrete request are a no-op;
    only a value difference requires a refresh.
    """
    if not summary:
        return None
    plan = summary.get("plan") or {}
    return (
        plan.get("nodes"),
        plan.get("cpus_per_node"),
        plan.get("gpus_per_node"),
        plan.get("memory_per_node_mib"),
        plan.get("exclusive"),
        plan.get("mode"),
    )


class InteractiveAuthRequired(RuntimeError):
    """A target needs a second factor and no factor was supplied for the request."""

    def __init__(self, target: str, detail: str | None = None) -> None:
        message = (
            f"target {target!r} requires interactive authentication (second "
            f"factor); run target-connect --2fa {target}"
        )
        # The actionable sentence stays the prefix so existing substring
        # assertions keep matching; the dial detail follows when known so the
        # operator can see why the container hop failed in the awaiting case.
        if detail:
            message = f"{message} (container hop failed: {detail})"
        super().__init__(message)
        self.target = target
        self.detail = detail


class TargetSuspended(PolicyError):
    """An operation needs a target that an administrator suspended."""

    def __init__(self, target: str) -> None:
        super().__init__(
            "target_suspended",
            f"target {target!r} is suspended; an administrator can resume it with "
            f"'computeMCP-gatewayctl target-enable {target}'",
        )


class _ConfigSuperseded(ConfigError):
    """Another configuration was published while this one waited for a lock."""


class _RouteChangedDuringDial(SSHError):
    """A container dial raced a refresh and could not be re-based on the route."""


@dataclass
class TargetRuntime:
    name: str
    state: str = "disconnected"
    active_route: str | None = None
    local_port: int | None = None
    tunnel: Tunnel | None = None
    # Remote route account home learned from a DATA_PROBE or the route-open
    # HOME probe.  Cleared whenever the route is invalidated so a failed new
    # probe cannot fall back to a stale home.
    account_home: str | None = None
    last_error: str | None = None
    connected_since: datetime | None = None
    needs_refresh: bool = False
    # True only while this runtime has an established connection that may be
    # auto-recovered.  A never-connected target, an explicitly stopped target
    # and an idle-stopped environment stay False so reload never provisions
    # them just because their configuration changed.
    recoverable: bool = False
    backoff: float = 0.0
    provisioned_endpoint: str | None = None
    # True while an interactive (2FA) target still needs a factor before it can
    # be used.  Never carries a secret; only tells operators why a connect was
    # refused/failed so a real tunnel error is not masked as "needs 2FA".
    awaiting_factor: bool = False
    # Resolved allocation retained across a connect/refresh so recovery and a
    # later refresh reuse it instead of silently reverting to defaults.  Empty
    # for a target with no allocation block.
    resolved_plan: dict | None = None
    resolved_overrides: dict[str, Any] = field(default_factory=dict)
    recovery_task: asyncio.Task | None = field(default=None, repr=False)
    # Monotonic guard for concurrent container dials.  A dial that passed
    # ``ensure_connected`` remembers this value; a refresh advances it before
    # disturbing the route and again after adopting the new one, so the dial
    # cannot hand out a connection on the old forward or stale endpoint.
    route_epoch: int = 0
    # Set when an interactive login shared by several environments was lost:
    # this one reconnects as soon as any of them supplied a new factor.
    restore: bool = False
    # Event-loop times used to release an environment nobody needs any more.
    silent_since: float | None = None
    last_used: float = 0.0
    active_requests: int = 0
    # Requests running a command or transfer; suspending the target ends them.
    operations: set[asyncio.Task] = field(default_factory=set, repr=False)
    # Target configuration the live route/cached connection was established
    # with.  Reload compares this against the new target so credential,
    # account and endpoint edits are detected even for direct targets.
    applied_target: TargetConfig | None = field(default=None, repr=False)
    # Set when a config reload changed this target's connection settings and
    # the old route/connections were dropped.  A route-only refresh may dial a
    # replacement route only when this flag is set; ordinary refresh refuses
    # to create a new login.
    route_invalidated_by_reload: bool = False

    def public(self, clients: int = 0) -> dict:
        return {
            "name": self.name,
            "state": self.state,
            "active_route": self.active_route,
            "local_port": self.local_port,
            "last_error": self.last_error,
            "connected_since": self.connected_since.isoformat()
            if self.connected_since
            else None,
            "clients": clients,
            "needs_refresh": self.needs_refresh,
            "provisioned_endpoint": self.provisioned_endpoint,
            "awaiting_factor": self.awaiting_factor,
            # Additive: a target without a Slurm allocation reports None so the
            # existing keys/format stay unchanged for existing callers.
            "resolved_plan": self.resolved_plan,
            "resolved_overrides": dict(self.resolved_overrides),
        }


class _ReentrantTargetLock(asyncio.Lock):
    """Per-target lock that tolerates same-task re-entry.

    Host-key pin write-back calls ``apply_config`` while already holding the
    target lock; reload cleanup also needs the lock to block concurrent target
    operations during teardown/publication.  Re-entry is scoped to the exact
    owning task so other tasks still serialize normally.
    """

    def __init__(self) -> None:
        super().__init__()
        self._owner: asyncio.Task | None = None
        self._depth = 0

    async def acquire(self) -> bool:
        task = asyncio.current_task()
        if task is not None and self._owner is task:
            self._depth += 1
            return True
        await super().acquire()
        self._owner = task
        self._depth = 1
        return True

    def release(self) -> None:
        if self._depth > 1:
            self._depth -= 1
            return
        self._owner = None
        self._depth = 0
        super().release()


# ---------------------------------------------------------------------------
# Job provisioning boundary (route state stays in TargetRuntime)
# ---------------------------------------------------------------------------
#
# One public error for "unknown job" and "someone else's job": a caller must
# not be able to probe another client's job ids.
JOB_NOT_FOUND_TEXT = "job not found"

#: Owner stored on a shared job record.  Shared jobs belong to the target, not
#: to the client that happened to start it, so visibility never depends on the
#: creator.
SHARED_OWNER = "@shared"


class JobNotReady(RuntimeError):
    """A job has no usable endpoint yet (queued, starting or terminal).

    Kept distinct from :class:`JobAccessError` so an authorized caller learns
    that their own job is not ready instead of the indistinguishable
    not-found/forbidden answer reserved for an unknown or foreign id.
    """

    def __init__(self, job_id: str, state: str | None = None) -> None:
        detail = f" (state {state})" if state else ""
        super().__init__(f"job {job_id!r} is not ready{detail}")
        self.job_id = job_id
        self.state = state


def _callable_accepts_keyword(func: Any, name: str) -> bool:
    """Whether ``func`` accepts keyword ``name`` (explicitly or via **kwargs)."""
    try:
        parameters = inspect.signature(func).parameters.values()
    except (TypeError, ValueError):
        return False
    return any(
        param.name == name or param.kind is inspect.Parameter.VAR_KEYWORD
        for param in parameters
    )


async def _maybe_await(value: Any) -> Any:
    """Await ``value`` when it is awaitable, otherwise return it unchanged."""
    if inspect.isawaitable(value):
        return await value
    return value


_NON_MANAGED_RECORD_ERROR = (
    "non-managed legacy job records are not supported; "
    "managed Slurm binding is required"
)


class _RouteOnlyTunnel:
    """A dialed login route with no provisioning and no local forwarding.

    The durable multi-job path opens the route (and, once T8 lands, the mux
    helper) separately from any job.  This wrapper gives the runtime the small
    surface it needs (``is_alive``/``stop``/``connection``) without starting a
    container.
    """

    def __init__(self, target: TargetConfig, route: str | None, connection: Any):
        self.target = target
        self.route = route
        self.connection = connection
        self.local_port: int | None = None
        self.provisioned_endpoint: tuple[str, int] | None = None

    def is_alive(self) -> bool:
        conn = self.connection
        if conn is None:
            return False
        checker = getattr(conn, "is_closed", None)
        return not (callable(checker) and checker())

    async def stop(self, *, close_connection: bool = True) -> None:
        conn = self.connection
        self.connection = None
        if conn is not None and close_connection:
            with contextlib.suppress(Exception):
                conn.close()
            with contextlib.suppress(Exception):
                await conn.wait_closed()


class _GatewayScheduler:
    """Adapt the managed Slurm lifecycle to ``jobs.Scheduler``.

    ``jobs.JobManager`` takes one scheduler object.  Every current v2 job
    record carries a frozen managed plan and binding; records without one are
    rejected instead of falling back to the removed legacy provisioner.
    Managed jobs are resolved by the exact durable record identity (never by a
    global numeric scan); a legacy numeric string is accepted only
    target-scoped and refuses ambiguity.
    """

    accepts_record_identity = True

    def __init__(self, gateway: "Gateway") -> None:
        self._gateway = gateway

    async def submit(self, record: "jobcore.JobRecord") -> Any:
        if self._gateway._find_managed_plan(record) is not None or (
            getattr(record, "plan_digest", None) is not None
            and getattr(record, "policy_revision", None) is not None
        ):
            return await self._gateway._managed_submit_dispatch(record)
        raise jobcore.JobError(_NON_MANAGED_RECORD_ERROR)

    def _resolve_record(
        self, job: "jobcore.JobRecord | str"
    ) -> "jobcore.JobRecord | None":
        return self._gateway._resolve_scheduler_record(job)

    async def query(
        self, record: "jobcore.JobRecord | str"
    ) -> "jobcore.SchedulerObservation | str | None":
        resolved = self._resolve_record(record)
        if resolved is None:
            return None
        if self._gateway._record_is_managed(resolved):
            return await self._gateway._managed_observe_dispatch(resolved)
        raise jobcore.JobError(_NON_MANAGED_RECORD_ERROR)

    async def cancel(self, record: "jobcore.JobRecord | str") -> None:
        resolved = self._resolve_record(record)
        if resolved is None:
            return
        if self._gateway._record_is_managed(resolved):
            await self._gateway._managed_cancel_dispatch(resolved)
            return
        raise jobcore.JobError(_NON_MANAGED_RECORD_ERROR)

    async def find_by_token(self, token: str) -> str | None:
        token = (token or "").strip()
        if not token:
            return None
        managed = self._gateway._managed_records_for_token(token)
        if managed is None:
            # Unreadable durable state: retain uncertainty, never guess.
            return None
        if not managed:
            return None
        if len(managed) != 1:
            # Conflicting local bindings share one token: fail closed.
            return None
        return await self._gateway._managed_recover_binding(managed[0])


def _settings_signature(
    parameters: Mapping[str, Any] | None,
    root_mode: str | None,
    home: str | None,
) -> str:
    return json.dumps(
        {
            "parameters": dict(parameters or {}),
            "root_mode": root_mode,
            "home": home,
        },
        sort_keys=True,
        separators=(",", ":"),
        default=str,
    )


def _public_job(
    record: "jobcore.JobRecord",
    *,
    include_owner: bool = False,
    detached: bool = False,
    failure_diagnostics: Sequence[str] | None = None,
) -> dict[str, Any]:
    """The caller-facing view of a job; relay ports stay gateway-internal."""
    readiness = jobcore.job_readiness(record)
    data = {
        "job_id": record.job_id,
        "target": record.target,
        "kind": "shared" if record.kind == "shared" else "own",
        "state": record.state,
        "slurm_job_id": record.slurm_job_id,
        "cluster": record.cluster,
        "scheduler_state": record.scheduler_state,
        "root_mode": record.root_mode,
        "base_digest": record.base_digest,
        "home": record.home,
        "node": record.node,
        "container_endpoint": record.container_endpoint,
        "generation": record.generation,
        "terminal_reason": record.terminal_reason,
        "parameters": dict(record.parameters),
        "created_at": record.created_at,
        "updated_at": record.updated_at,
        "ready_at": record.ready_at,
        "terminal_at": record.terminal_at,
        "scheduler_running": readiness.scheduler_running,
        "endpoint_published": readiness.endpoint_published,
        "authenticated_ready": readiness.authenticated_ready,
        "detached": bool(detached),
        "readiness": {
            "scheduler_running": readiness.scheduler_running,
            "endpoint_published": readiness.endpoint_published,
            "authenticated_ready": readiness.authenticated_ready,
            "detached": bool(detached),
            "state": readiness.state,
        },
    }
    if (
        getattr(record, "plan_digest", None) is not None
        or getattr(record, "policy_revision", None) is not None
        or getattr(record, "queue", None) is not None
    ):
        data.update(
            {
                "queue": getattr(record, "queue", None),
                "partition": getattr(record, "partition", None),
                "walltime_minutes": getattr(record, "walltime_minutes", 0),
                "plan_digest": getattr(record, "plan_digest", None),
                "policy_revision": getattr(record, "policy_revision", None),
                "resources": (
                    {
                        "nodes": getattr(record.resources, "nodes", None),
                        "gpus": getattr(record.resources, "gpus", None),
                        "cpus": getattr(record.resources, "cpus", None),
                        "memory_mib": getattr(record.resources, "memory_mib", None),
                    }
                    if getattr(record, "resources", None) is not None
                    else None
                ),
            }
        )
    if (
        getattr(record, "schema_version", 1) >= 3
        or getattr(record, "environment", None) is not None
    ):
        data.update(
            {
                "environment": getattr(record, "environment", None),
                "deployment_id": getattr(record, "deployment_id", None),
                "recipe_build_revision": getattr(
                    record, "recipe_build_revision", None
                ),
                "requested_selectors": dict(
                    getattr(record, "requested_selectors", {}) or {}
                ),
            }
        )
    preset_alias = getattr(record, "preset_alias", None)
    if isinstance(preset_alias, str) and preset_alias:
        stored_selector = getattr(record, "selector", None)
        data["selector"] = (
            stored_selector if isinstance(stored_selector, str) and stored_selector else preset_alias
        )
        data["preset"] = preset_alias
    run_mode = getattr(record, "run_mode", None)
    if run_mode == "headless":
        data["run_mode"] = "headless"
    if getattr(record, "prepared_sandbox", False):
        data["prepared_sandbox"] = True
    if getattr(record, "workspace_scope", None) is not None:
        data["workspace"] = {
            "scope": getattr(record, "workspace_scope", None),
            "mode": getattr(record, "workspace_mode", None),
            "mount_path": "/computemcp/workspace",
        }
    elif getattr(record, "kind", None) == "shared":
        settings = getattr(record, "settings", None)
        if isinstance(settings, Mapping) and settings.get("COMPUTEMCP_WORKSPACE_DIR"):
            data["workspace"] = {
                "scope": "shared",
                "mode": "rw",
                "mount_path": "/computemcp/workspace",
            }
    if failure_diagnostics:
        data["failure_diagnostics"] = list(failure_diagnostics)
    if include_owner:
        data["owner"] = record.owner_client_id
    return data


def validate_config_allocations(config: GatewayConfig) -> None:
    """Cross-check every target's enabled mappings against its manual options.

    This runs at gateway startup and before a reload is applied, so
    ``computeMCP-gatewayctl reload`` refuses a bad configuration (and keeps the
    previous one) instead of discovering the conflict at connect time.
    ``validate_conflicts`` is imported lazily to avoid a circular import
    (allocation imports config); it is pure and side-effect free.
    """
    for target in config.targets.values():
        validate_conflicts(target)


class Gateway:
    def __init__(
        self,
        config: GatewayConfig,
        transport_override: str | None = None,
        *,
        state_root: str | os.PathLike[str] | None = None,
        token_file_override: str | None = None,
        job_poll_interval: float = DEFAULT_JOB_POLL_INTERVAL,
        job_poll_steady_interval: float = DEFAULT_JOB_POLL_STEADY_INTERVAL,
        slurm_transport: Any = None,
        data_activation_interval: float = 2.0,
    ):
        validate_config_allocations(config)
        self.config = config
        # Only a user-supplied CLI --token-file overrides reload resolution;
        # config.token_file may be [auth]- or auto-detected and must be
        # re-evaluated from the reloaded config.
        self.token_file_override = token_file_override
        self.transport_override = transport_override
        self._apply_transport_override()
        self.policy_snapshot = self._snapshot_for(self.config)
        # Injected typed Slurm transport (tests/fakes or a site adapter).  When
        # absent a single SlurmOpsTransport is built over the gateway's existing
        # route connection/mux/deploy_dir providers (never a second login).
        self.slurm_transport = slurm_transport
        self.rate_limiter: jobcore.RateLimiter | None = None
        self.inspection_service: SlurmInspectionService | None = None
        self.draft_service: SlurmDraftService | None = None
        self._managed_plans: dict[tuple[str, ...], Any] = {}
        self.auth = Authenticator(config.clients)
        # Monotonic per-client revocation counters.  A session create/operation
        # recheck captures the counter when the request starts and rejects the
        # operation if a reload revoked that client meanwhile (even if a later
        # reload re-added the same client id before the backend await resumed).
        self._client_grant_epochs: dict[str, int] = {}
        # Requests running a command or transfer; removing the client ends them.
        self._client_operations: list[tuple[str, asyncio.Task]] = []
        self.backend = SSHBackend()
        self.tunnels = TunnelManager(
            config.ssh,
            helper_env_provider=self._slurm_tunnel_helper_env,
        )
        # Request-scoped caller identity for the job-scoped services.  The
        # FileService/SessionManager callbacks only receive a job id, so the
        # authenticated client is bound per request and consulted before any
        # connection or network work.  A context variable is correct under
        # concurrency: two clients operating on different jobs never share it.
        self._file_client: contextvars.ContextVar[Client | None] = (
            contextvars.ContextVar("compute_mcp_file_client", default=None)
        )
        self._session_client: contextvars.ContextVar[Client | None] = (
            contextvars.ContextVar("compute_mcp_session_client", default=None)
        )
        # Request-scoped authenticated client for implicit route dials that do
        # not flow through the job-specific file/session context vars (exec,
        # lazy job route attaches and other HTTP operations).  Middleware resets
        # it at every request boundary; internal gateway paths leave it unset.
        self._operation_client: contextvars.ContextVar[Client | None] = (
            contextvars.ContextVar("compute_mcp_operation_client", default=None)
        )
        self.sessions = SessionManager(
            self.backend,
            self._connection_provider,
            config.sessions,
            dedicated_provider=self._dedicated_connection_provider,
            job_provider=self._job_connection_provider,
            job_authorizer=self._session_job_authorizer,
        )
        # Job-scoped SFTP: every operation carries an explicit job id, resolves
        # through the job connection cache (never the target-keyed legacy cache)
        # and shares the backend's channel budgeting/retry behaviour.
        self.files = FileService(
            self._file_resolve_job,
            self._file_authorize_job,
            sftp_session=self.backend.sftp_client,
            exec_session=lambda conn, command: self.backend.process_session(
                conn, command
            ),
        )
        self.runtimes: dict[str, TargetRuntime] = {
            name: TargetRuntime(name=name, applied_target=target)
            for name, target in config.targets.items()
        }
        self._locks: dict[str, asyncio.Lock] = {}
        self._watch_task: asyncio.Task | None = None
        self._environment_task: asyncio.Task | None = None
        self._stopping = False
        # Interactive-authentication plumbing for the console.
        self._interactive = False
        self._prompt_lock = asyncio.Lock()
        # Out-of-band enrollment queue (bounded + expiring).
        self.enrollments = EnrollmentManager(
            ttl=config.server.enroll_ttl,
            max_pending=config.server.enroll_max_pending,
        )
        # Serialize enrollment file mutation + reload across requests.
        self._enrollment_lock = asyncio.Lock()
        # Per-job state lives outside TargetRuntime (which stays route state).
        # The store/quota/manager are created lazily so a deployment that never
        # uses jobs, and the existing single-container tests, touch no disk.
        self.state_root = Path(state_root) if state_root is not None else None
        self.job_store: jobcore.JobStore | None = None
        self.quota: jobcore.QuotaManager | None = None
        self.jobs: jobcore.JobManager | None = None
        self.route_opener: Callable[..., Any] | None = None
        self.job_poll_interval = float(job_poll_interval)
        self.job_poll_steady_interval = float(job_poll_steady_interval)
        self._job_clock: Callable[[], float] = time.monotonic
        self._job_last_polled: dict[str, float] = {}
        self._job_last_cycle: float | None = None
        self._job_poll_locks: dict[str, asyncio.Lock] = {}
        self._job_poll_wake = asyncio.Event()
        self._job_monitor_task: asyncio.Task | None = None
        self._shared_locks: dict[str, asyncio.Lock] = {}
        # Per-request serialization for data request state decisions.
        self._data_request_decision_locks: dict[str, list[Any]] = {}
        self._detached_jobs: dict[str, int] = {}
        # Durable directory-grant service and startup activation coordinator.
        self._data_service: DataAccessService | None = None
        self._data_synced_clients: tuple[str, ...] | None = None
        self._data_evidence_by_digest: dict[
            str, tuple[dict[str, Any], ...]
        ] = {}
        self.data_activation_interval = max(0.05, float(data_activation_interval))
        self._data_activation: DataActivationCoordinator | None = None

    # Shutdown / target-stop detaches run concurrently under one short bound;
    # the shared-profile file lease is renewed while remote I/O holds it.
    SHUTDOWN_DETACH_TIMEOUT_S = 5.0
    SHARED_LOCK_LEASE_SECONDS = 60.0
    SHARED_LOCK_RENEW_INTERVAL_S = 20.0

    # -- helpers -----------------------------------------------------------
    def _config_with_transport_override(
        self, config: GatewayConfig
    ) -> GatewayConfig:
        if not self.transport_override:
            return config
        kind = self.transport_override
        new_targets: dict[str, TargetConfig] = {}
        for name, target in config.targets.items():
            transport = target.transport
            if kind == "tunnel":
                ssh_targets = transport.ssh_targets or (name,)
                proxy_jump = transport.proxy_jump
            else:
                ssh_targets = transport.ssh_targets
                proxy_jump = None
            transport = dataclasses.replace(
                transport,
                kind=kind,
                ssh_targets=ssh_targets,
                proxy_jump=proxy_jump,
            )
            new_targets[name] = dataclasses.replace(target, transport=transport)
        return dataclasses.replace(config, targets=new_targets)

    def _data_state_root_available(self) -> bool:
        if self.state_root is not None:
            return True
        try:
            self._default_state_root()
            return True
        except ConfigError:
            return False

    def _data_access(self) -> DataAccessService:
        """Lazily create the durable data-access service under state_root."""
        if self._data_service is None:
            root = self.state_root or self._default_state_root()
            self.state_root = Path(root)
            self._data_service = DataAccessService(self.state_root)
        if self._data_synced_clients != tuple(
            sorted(self.config.clients)
        ):
            self._sync_data_clients()
        return self._data_service

    def _sync_data_clients(self) -> None:
        """Synchronize client identity generations; removal revokes grants."""
        if self._data_service is None:
            if not self._data_state_root_available():
                return
            root = self.state_root or self._default_state_root()
            self.state_root = Path(root)
            self._data_service = DataAccessService(self.state_root)
        names = tuple(sorted(str(name) for name in self.config.clients))
        self._data_service.sync_clients(names)
        self._data_synced_clients = names

    async def process_data_activations_once(self) -> list[dict[str, Any]]:
        """Run one deterministic activation-coordinator pass (tests/ops)."""
        if self._data_activation is None:
            self._data_activation = DataActivationCoordinator(
                self, interval=self.data_activation_interval
            )
        return await self._data_activation.process_data_activations_once()

    def _apply_transport_override(self) -> None:
        self.config = self._config_with_transport_override(self.config)

    # -- Slurm policy / managed services ---------------------------------
    @staticmethod
    def _snapshot_for(config: GatewayConfig):
        snapshot = load_policy_snapshot(config)
        if snapshot is not None and getattr(snapshot, "config", None) is config:
            return snapshot
        return build_policy_snapshot(config)

    def _policy_snapshot(self):
        snapshot = getattr(self, "policy_snapshot", None)
        if snapshot is None:
            snapshot = self._snapshot_for(self.config)
            self.policy_snapshot = snapshot
        return snapshot

    def _policy_enabled_target(self, name: str) -> bool:
        """Whether this target uses managed submission/shared semantics."""
        target = self.config.targets.get(name)
        if target is None:
            return False
        policy = self._policy_snapshot().targets.get(name)
        if policy_enables_managed_submit(policy):
            return True
        return slurm_config_enables_managed_submit(
            getattr(target, "slurm", None)
        )

    def _route_only_slurm_target(self, target: TargetConfig) -> bool:
        if self._is_multijob(target):
            return True
        if not self._policy_enabled_target(target.name):
            return False
        policy = self._policy_snapshot().targets.get(target.name)
        if policy is not None and (
            policy.queues or policy.resource_pool is not None
        ):
            return True
        slurm = target.slurm
        return bool(
            slurm is not None and (slurm.queues or slurm.resource_pool is not None)
        )

    def _operator_only_route_target(
        self, target: TargetConfig | None
    ) -> bool:
        """Whether stopping/refreshing this target's route is operator-only.

        This unifies the explicit ``route_control = "operator"`` policy with
        the existing route-only managed Slurm stop/refresh restriction.
        """
        return bool(
            target is not None
            and (
                getattr(target, "route_control", "client") == "operator"
                or self._route_only_slurm_target(target)
            )
        )

    @staticmethod
    def _is_operator_route_client(client: Client | None) -> bool:
        """Whether *client* may control any target route.

        ``None`` is the internal gateway/operator path (startup auto-connect,
        recovery and teardown).  Explicit administrators and the reserved
        internal operator principal are allowed; ordinary clients are not.
        """
        if client is None:
            return True
        return bool(
            getattr(client, "is_admin", False)
            or getattr(client, "client_id", None)
            == jobcore.OPERATOR_PRINCIPAL
        )

    @staticmethod
    def _route_control_error(target_name: str) -> PolicyError:
        return PolicyError(
            "operation_denied",
            f"target {target_name!r}: route is operator-managed; ask an "
            f"administrator to run target-connect {target_name}",
        )

    def _route_control_route_live(
        self, target: TargetConfig, runtime: TargetRuntime | None
    ) -> bool:
        """Whether *target* has an already-live route for route-control reuse.

        A tunnel must also still match the target's route definition; a stale
        tunnel would be torn down and redialed by open/connect, which is a
        route start and therefore needs operator control.
        """
        if runtime is None or not self._target_connected_live(target, runtime):
            return False
        if target.transport.kind == "tunnel":
            if runtime.tunnel is None:
                return False
            if not self._tunnel_matches_target(runtime.tunnel, target):
                return False
        return True

    def _check_route_control(
        self,
        target: TargetConfig | None,
        client: Client | None,
        operation: str,
        *,
        route_live: bool = False,
    ) -> None:
        """Enforce target-level route control for one route operation.

        ``refresh`` and ``stop`` are operator-only whenever the target is
        operator-managed (explicit ``route_control = "operator"`` or the
        existing route-only managed Slurm restriction).  Starting or reopening
        a route (``connect``/``open`` and implicit lazy dials) is operator-only
        only when the route is not already live, so non-admin target clients
        keep working against an established route.
        """
        if target is None or self._is_operator_route_client(client):
            return
        if operation in ("refresh", "stop"):
            if self._operator_only_route_target(target):
                raise self._route_control_error(target.name)
            return
        if (
            getattr(target, "route_control", "client") == "operator"
            and not route_live
        ):
            raise self._route_control_error(target.name)

    def _principal_for_managed(self, client: Client | None) -> str:
        if client is not None:
            return client.client_id
        for client_id, cfg in sorted(self.config.clients.items()):
            if cfg.admin:
                return client_id
        raise PolicyError(
            "operation_denied", "an authenticated principal is required"
        )

    def _is_canonical_v2_target(self, name: str) -> bool:
        snapshot = self._policy_snapshot()
        if self._preset_resolved(snapshot, name) is not None:
            return True
        policy = snapshot.targets.get(name)
        return bool(policy is not None and getattr(policy, "queues", None))

    # -- locked preset selector helpers -----------------------------------
    def _preset_policy_for(self, snapshot):
        policy = getattr(snapshot, "presets", None)
        if policy is None:
            return None
        if not hasattr(policy, "definitions") or not hasattr(policy, "grants"):
            return None
        return policy

    def _preset_policy_nonempty(self, snapshot) -> bool:
        policy = self._preset_policy_for(snapshot)
        if policy is None:
            return False
        return bool(
            getattr(policy, "definitions", None)
            or getattr(policy, "grants", None)
        )

    def _preset_resolved(self, snapshot, name: str):
        if not isinstance(name, str) or not name:
            return None
        policy = self._preset_policy_for(snapshot)
        if policy is None:
            return None
        definitions = getattr(policy, "definitions", None)
        if not isinstance(definitions, Mapping):
            return None
        if name in self.config.targets:
            return None
        return definitions.get(name)

    def _selector_is_alias(self, snapshot, name: str) -> bool:
        return self._preset_resolved(snapshot, name) is not None

    def _preset_grant(self, snapshot, principal: str, alias: str):
        policy = self._preset_policy_for(snapshot)
        if policy is None:
            return None
        return policy.get_grant(principal, alias)

    def _preset_anchor_authorized(
        self, snapshot, principal: str, physical_target: str, grant: object
    ) -> bool:
        if grant is None:
            return False
        max_jobs = getattr(grant, "max_jobs", 0)
        if (
            isinstance(max_jobs, bool)
            or not isinstance(max_jobs, int)
            or max_jobs <= 0
        ):
            return False
        clients = getattr(snapshot, "clients", None)
        if not isinstance(clients, Mapping):
            return False
        client_policy = clients.get(principal)
        if client_policy is None:
            return False
        try:
            return int(effective_target_max_jobs(client_policy, physical_target)) > 0
        except Exception:  # noqa: BLE001 - fail closed
            return False

    def _preset_selector_authorization(self, snapshot, client, alias: str):
        resolved = self._preset_resolved(snapshot, alias)
        if resolved is None:
            return None, None, False
        principal = ""
        if client is not None:
            principal = client.client_id
        if not principal:
            return resolved, None, False
        grant = self._preset_grant(snapshot, principal, alias)
        authorized = self._preset_anchor_authorized(
            snapshot, principal, resolved.target, grant
        )
        return resolved, grant, authorized

    def _preset_discovery_map(
        self, snapshot, principal: str, physical_target: str
    ) -> dict[str, object]:
        policy = self._preset_policy_for(snapshot)
        if policy is None:
            return {}
        try:
            result = policy.discovery_for(snapshot, principal, physical_target)
        except Exception:  # noqa: BLE001 - discovery is non-enumerating
            return {}
        return {
            str(alias): dict(item) if isinstance(item, Mapping) else item
            for alias, item in (result or {}).items()
        }

    def _effective_rights_with_presets(self, snapshot, principal: str):
        rights = effective_access_summary(snapshot, principal)
        if not self._preset_policy_nonempty(snapshot) or not isinstance(
            rights, Mapping
        ):
            return rights
        augmented: dict[str, object] = {}
        for target_name, entry in rights.items():
            item = dict(entry) if isinstance(entry, Mapping) else entry
            if isinstance(item, dict):
                presets = self._preset_discovery_map(
                    snapshot, principal, str(target_name)
                )
                if presets or "presets" in item:
                    item["presets"] = presets
            augmented[target_name] = item
        return augmented

    def _deny_alias_surface(
        self, name: str, client: Client | None, operation: str
    ) -> None:
        snapshot = self._policy_snapshot()
        if self._preset_resolved(snapshot, name) is None:
            return
        auth_client = client
        if auth_client is None:
            try:
                auth_client = self._operator_client()
            except Exception:  # noqa: BLE001 - unknown operator identity
                auth_client = None
        principal = auth_client.client_id if auth_client is not None else ""
        if not principal:
            raise PolicyError("not_found", "the requested object is not available")
        from .slurm_policy import resolve_selector

        resolve_selector(
            snapshot,
            principal,
            name,
            kind="private",
            mode="inspect",
            operation=operation,
        )
        # A known alias is never an allowed surface; resolve_selector raises
        # either operation_denied or not_found above.
        raise PolicyError("not_found", "the requested object is not available")

    def _deny_alias_operation(
        self, name: str, client: Client | None, operation: str
    ) -> None:
        self._deny_alias_surface(name, client, operation)

    def _resolve_alias_selector(
        self,
        snapshot,
        client: Client | None,
        selector: str,
        *,
        kind: str = "private",
        mode: str = "preview",
        operation: str = "preview",
        principal: str | None = None,
    ):
        from .slurm_policy import resolve_selector

        principal_v = (
            principal
            if isinstance(principal, str) and principal
            else self._principal_for_managed(client)
        )
        return resolve_selector(
            snapshot,
            principal_v,
            selector,
            kind=kind,
            mode=mode,
            operation=operation,
        )

    @staticmethod
    def _preset_locked_error(path: str, reason: str = "value_conflict") -> PolicyError:
        exc = PolicyError(
            "preset_locked",
            f"request conflicts with a locked preset value at {path}",
        )
        exc.path = path
        exc.reason = reason
        return exc

    def _preset_plan_extra_kwargs(
        self,
        supplied_fields: frozenset[str] | None,
        raw_supplied: Mapping[str, object] | None,
    ) -> dict[str, object]:
        fields = getattr(PlanInput, "__dataclass_fields__", {})
        extra: dict[str, object] = {}
        if "supplied" in fields and supplied_fields is not None:
            extra["supplied"] = frozenset(supplied_fields)
        if "raw_supplied" in fields and raw_supplied is not None:
            extra["raw_supplied"] = dict(raw_supplied)
        return extra

    @staticmethod
    def _preset_digest_valid(value: object) -> bool:
        return (
            isinstance(value, str)
            and value.startswith("sha256:")
            and len(value) == 71
            and all(ch in "0123456789abcdef" for ch in value[7:])
        )

    @staticmethod
    def _resolution_has_preset_fields(resolution) -> bool:
        return any(
            getattr(resolution, attr, None) is not None
            for attr in ("preset_alias", "resolved_preset", "binding")
        )

    def _locked_preset_resolution_problem(
        self, snapshot, resolution, selector: str | None = None
    ) -> str | None:
        """Return why *resolution* lacks a frozen locked preset binding."""
        if resolution is None:
            return "missing"
        res_selector = getattr(resolution, "selector", None)
        alias = getattr(resolution, "preset_alias", None)
        physical_target = getattr(resolution, "physical_target", None)
        resolved = getattr(resolution, "resolved_preset", None)
        binding = getattr(resolution, "binding", None)
        if not all(
            isinstance(value, str) and value
            for value in (res_selector, alias, physical_target)
        ):
            return "invalid"
        if selector is not None and res_selector != selector:
            return "mismatch"
        if alias != res_selector or alias == physical_target:
            return "mismatch"
        if resolved is None or binding is None:
            return "missing"
        snapshot_resolved = self._preset_resolved(snapshot, alias)
        if snapshot_resolved is None:
            return "missing"
        if getattr(snapshot_resolved, "target", None) != physical_target:
            return "mismatch"
        if getattr(resolved, "alias", None) != alias:
            return "mismatch"
        if getattr(resolved, "target", None) != physical_target:
            return "mismatch"
        if resolved != snapshot_resolved:
            return "mismatch"
        from .presets import make_preset_binding

        try:
            expected_binding = make_preset_binding(snapshot_resolved)
        except Exception:  # noqa: BLE001 - fail closed on malformed preset
            return "invalid"
        if binding != expected_binding:
            return "mismatch"
        if not self._preset_digest_valid(
            getattr(binding, "binding_digest", None)
        ) or not self._preset_digest_valid(
            getattr(binding, "lock_digest", None)
        ):
            return "invalid"
        chain = tuple(getattr(binding, "parent_chain", ()) or ())
        if (
            not chain
            or chain[-1] != alias
            or len(set(chain)) != len(chain)
            or any(not isinstance(item, str) or not item for item in chain)
        ):
            return "invalid"
        locks = getattr(binding, "locks", None)
        if not isinstance(locks, Mapping):
            return "invalid"
        return None

    def _require_locked_preset_resolution(
        self, snapshot, resolution, selector: str | None = None
    ) -> str:
        """Fail closed unless *resolution* proves a frozen locked preset."""
        problem = self._locked_preset_resolution_problem(
            snapshot, resolution, selector
        )
        if problem is None:
            return str(resolution.preset_alias)
        if problem in ("missing", "mismatch"):
            raise PolicyError(
                "not_found", "the requested object is not available"
            )
        raise PolicyError(
            "plan_invalid",
            "managed alias selector did not resolve to a locked preset",
        )

    def _require_locked_preset_plan(
        self, snapshot, plan, resolution, alias: str
    ) -> None:
        """Require the resolved plan to carry *resolution*'s frozen binding."""
        binding = getattr(resolution, "binding", None)
        chain = tuple(getattr(binding, "parent_chain", ()) or ())
        locks = getattr(binding, "locks", None)
        plan_chain = tuple(getattr(plan, "preset_parent_chain", ()) or ())
        plan_locks = getattr(plan, "preset_locks", None)
        if (
            getattr(plan, "target", None)
            != getattr(resolution, "physical_target", None)
            or getattr(plan, "selector", None) != alias
            or getattr(plan, "preset_alias", None) != alias
            or getattr(plan, "preset_binding_digest", None)
            != getattr(binding, "binding_digest", None)
            or getattr(plan, "preset_lock_digest", None)
            != getattr(binding, "lock_digest", None)
            or plan_chain != chain
            or not self._preset_digest_valid(
                getattr(plan, "preset_binding_digest", None)
            )
            or not self._preset_digest_valid(
                getattr(plan, "preset_lock_digest", None)
            )
            or not isinstance(plan_locks, Mapping)
            or not isinstance(locks, Mapping)
            or dict(plan_locks) != dict(locks)
        ):
            raise PolicyError(
                "plan_invalid",
                "managed alias plan lacks a frozen preset lock binding",
            )

    def _resolve_plan_for_selector(
        self,
        snapshot,
        request: PlanInput,
        mode: str,
        resolution,
        *,
        supplied_fields: frozenset[str] | None = None,
        raw_supplied: Mapping[str, object] | None = None,
    ):
        # The integrated policy resolver owns alias selector resolution, lock
        # injection and lock verification for both physical and alias targets.
        # Managed admission must nevertheless prove that an alias selector
        # agrees with a frozen locked preset resolution; a lookup miss must
        # never fall back to treating the selector as a raw physical target.
        requested_alias: str | None = None
        if (
            isinstance(getattr(request, "target", None), str)
            and self._selector_is_alias(snapshot, request.target)
        ):
            requested_alias = request.target
        if resolution is not None:
            if requested_alias is None and self._resolution_has_preset_fields(
                resolution
            ):
                raise PolicyError(
                    "not_found", "the requested object is not available"
                )
            if requested_alias is not None and self._resolution_has_preset_fields(
                resolution
            ):
                alias = self._require_locked_preset_resolution(
                    snapshot, resolution, requested_alias
                )
                if alias != requested_alias:
                    raise PolicyError(
                        "not_found", "the requested object is not available"
                    )
            elif requested_alias is not None:
                raise PolicyError(
                    "not_found", "the requested object is not available"
                )
            else:
                res_selector = getattr(resolution, "selector", None)
                res_physical = getattr(resolution, "physical_target", None)
                if (
                    res_selector != request.target
                    or res_physical != request.target
                ):
                    raise PolicyError(
                        "invalid_request", "selector resolution mismatch"
                    )
        elif requested_alias is not None:
            operation = (
                "submit" if mode in ("submit", "shared_create") else "preview"
            )
            resolution = self._resolve_alias_selector(
                snapshot,
                None,
                requested_alias,
                kind=request.kind,
                mode=mode,
                operation=operation,
                principal=request.principal,
            )
            self._require_locked_preset_resolution(
                snapshot, resolution, requested_alias
            )
        plan = resolve_effective_plan(snapshot, request, mode=mode)
        if requested_alias is not None:
            if resolution is not None and self._resolution_has_preset_fields(
                resolution
            ):
                self._require_locked_preset_plan(
                    snapshot, plan, resolution, requested_alias
                )
            elif getattr(plan, "preset_alias", None) is not None:
                raise PolicyError(
                    "plan_invalid",
                    "managed alias plan lacks a frozen preset lock binding",
                )
            else:
                raise PolicyError(
                    "not_found", "the requested object is not available"
                )
        elif (
            getattr(plan, "selector", None) is not None
            or getattr(plan, "preset_alias", None) is not None
            or getattr(plan, "preset_binding_digest", None) is not None
            or getattr(plan, "preset_lock_digest", None) is not None
            or tuple(getattr(plan, "preset_parent_chain", ()) or ())
        ):
            raise PolicyError(
                "plan_invalid",
                "direct managed plan unexpectedly carries preset identity",
            )
        return plan, request

    def _client_may_access_target(self, client: Client | None, name: str) -> bool:
        """Target-level authorization; admins may access all targets."""
        if client is None:
            return False
        if client.may_access(name):
            return True
        access = getattr(getattr(client, "slurm_policy", None), "access", None)
        return bool(access is not None and name in access)

    def _require_policy_target_access(
        self, client: Client | None, name: str
    ) -> None:
        if client is not None and not self._client_may_access_target(client, name):
            # A forbidden target is indistinguishable from an absent one.
            raise PolicyError(
                "not_found", "the requested object is not available"
            )

    def _require_http_target_access(self, client: Client, name: str) -> None:
        """Authorize a target on an HTTP route (hidden == absent 404)."""
        target = self.config.targets.get(name)
        if target is None or not self._client_may_access_target(client, name):
            raise PolicyError(
                "not_found", "the requested object is not available"
            )

    def _reject_unsupported_policy_body(self, body: Mapping[str, Any]) -> None:
        """Reject Slurm policy keys on a non-Slurm target."""
        for key in _POLICY_BODY_KEYS:
            if key in body and body[key] is not None:
                raise PolicyError(
                    "invalid_request",
                    f"'{key}' requires a managed Slurm target",
                )

    def _require_managed_slurm_target(self, name: str, feature: str) -> None:
        """Reject policy-only Slurm routes on a non-canonical target."""
        if self._is_canonical_v2_target(name):
            return
        raise PolicyError(
            "unsupported",
            f"{feature} requires a canonical Slurm target",
        )

    @staticmethod
    def _body_environment(body: Mapping[str, Any]) -> str | None:
        value = body.get("environment")
        if value is None:
            return None
        if not isinstance(value, str) or not value or "*" in value:
            raise PolicyError(
                "invalid_request", "'environment' must be a valid environment name"
            )
        try:
            return validate_target_name(value)
        except ConfigError as exc:
            raise PolicyError(
                "invalid_request", "'environment' must be a valid environment name"
            ) from exc

    def _active_target(self, name: str) -> TargetConfig | None:
        """The configured target, or ``None``; a suspended one is refused."""
        target = self.config.targets.get(name)
        if target is not None and not target.enabled:
            raise TargetSuspended(name)
        return target

    def _require_known_target(self, name: str) -> TargetConfig:
        target = self._active_target(name)
        if target is None:
            raise PolicyError("not_found", "the requested object is not available")
        return target

    def _slurm_transport_options(self):
        """Trusted gateway operator settings for helper/scheduler children."""
        tools_dir, extra = slurm_transport_env()
        return tools_dir, dict(extra) if extra else None

    def _slurm_tunnel_helper_env(self):
        """Clean environment for the persistent mux helper when configured.

        Returns ``None`` when no trusted Slurm helper settings were supplied so
        the mux helper keeps its previous inherited-environment startup.
        """
        tools_dir, extra = self._slurm_transport_options()
        if tools_dir is None and not extra:
            return None
        return helper_environment(tools_dir=tools_dir, extra=extra)

    def _slurm_transport(self):
        if self.slurm_transport is not None:
            return self.slurm_transport
        transport = getattr(self, "_default_slurm_transport", None)
        if transport is None:
            tools_dir, helper_env = self._slurm_transport_options()
            transport = SlurmOpsTransport(
                connection_provider=self._slurm_route_connection,
                mux_provider=self._slurm_route_mux,
                deploy_dir=self._slurm_deploy_dir,
                deployed_manifest_provider=self._slurm_deployed_manifest,
                tools_dir=tools_dir,
                helper_env=helper_env,
            )
            self._default_slurm_transport = transport
        return transport

    @staticmethod
    def _target_name_of(target: Any) -> str:
        if isinstance(target, str):
            return target
        return str(getattr(target, "name", target))

    def _live_tunnel_for_target(self, name: str) -> Any | None:
        target = self.config.targets.get(name)
        runtime = self.runtimes.get(name)
        if target is None or runtime is None or runtime.state != "connected":
            return None
        if target.transport.kind == "direct":
            return None
        tunnel = runtime.tunnel
        if tunnel is None or not _tunnel_alive(tunnel):
            return None
        return tunnel

    def _slurm_route_connection(self, target: Any) -> Any | None:
        name = self._target_name_of(target)
        tunnel = self._live_tunnel_for_target(name)
        return getattr(tunnel, "connection", None) if tunnel is not None else None

    def _slurm_route_mux(self, target: Any) -> Any | None:
        name = self._target_name_of(target)
        tunnel = self._live_tunnel_for_target(name)
        return getattr(tunnel, "mux", None) if tunnel is not None else None

    def _slurm_deploy_dir(self, target: Any) -> str | None:
        name = self._target_name_of(target)
        target_cfg = self.config.targets.get(name)
        tunnel = self._live_tunnel_for_target(name)
        value = getattr(tunnel, "deploy_dir", None) if tunnel is not None else None
        if value:
            return str(value)
        if target_cfg is not None:
            try:
                return resolve_deploy_dir(target_cfg)
            except BundleError:
                return None
        return None

    def _slurm_deployed_manifest(self, target: Any) -> Any | None:
        name = self._target_name_of(target)
        tunnel = self._live_tunnel_for_target(name)
        if tunnel is None:
            return None
        return getattr(tunnel, "deployed_manifest", None)

    def _ensure_slurm_services(self):
        self._ensure_jobs()
        if self.inspection_service is None:
            transport = _ObservingSlurmTransport(self._slurm_transport())
            self.inspection_service = SlurmInspectionService(
                transport=transport,
                job_store=self.job_store,
                rate_limiter=self.rate_limiter,
                state_root=self.state_root,
            )
            self.draft_service = SlurmDraftService(
                transport=transport,
                inspection=self.inspection_service,
                job_store=self.job_store,
                rate_limiter=self.rate_limiter,
                state_root=self.state_root,
            )
        return self.inspection_service, self.draft_service

    def _managed_plan_input(
        self,
        name: str,
        client: Client | None,
        *,
        kind: str = "private",
        queue: str | None = None,
        environment: str | None = None,
        walltime: str | None = None,
        overrides: Mapping[str, Any] | None = None,
        root_mode: str | None = None,
        clean_home: str | None = None,
        request_id: str | None = None,
        snapshot=None,
        resolution=None,
        supplied_fields: frozenset[str] | None = None,
        raw_supplied: Mapping[str, object] | None = None,
        run_mode: str | None = None,
        prepared_sandbox: bool | None = None,
        command: object = None,
        env: Mapping[str, str] | None = None,
        cwd: str | None = None,
        workspace_scope: str | None = None,
        workspace_mode: str | None = None,
        data_handles: object = None,
        data_plan: object = None,
    ) -> PlanInput:
        snapshot = snapshot or self._policy_snapshot()
        if resolution is None and self._selector_is_alias(snapshot, name):
            resolution = self._resolve_alias_selector(
                snapshot,
                client,
                name,
                kind=kind,
                mode="preview" if kind == "private" else "shared_create",
                operation="preview" if kind == "private" else "shared",
            )
        if resolution is not None:
            if getattr(resolution, "selector", None) != name:
                raise PolicyError(
                    "not_found", "the requested object is not available"
                )
            if self._resolution_has_preset_fields(resolution):
                self._require_locked_preset_resolution(
                    snapshot, resolution, name
                )
            elif getattr(resolution, "physical_target", None) != name:
                raise PolicyError(
                    "invalid_request", "selector resolution mismatch"
                )
            physical_name = resolution.physical_target
            target = self._require_known_target(physical_name)
        else:
            physical_name = name
            self._require_policy_target_access(client, name)
            target = self._require_known_target(name)
        principal = self._principal_for_managed(client)
        if isinstance(overrides, Mapping):
            override_map = dict(overrides)
        elif overrides is None:
            override_map = {}
        else:
            raise PolicyError("invalid_request", "overrides must be an object")
        # The canonical v2 resolver owns the effective root mode, account and
        # deployment home layout.  Never inject target defaults as request
        # overrides (a local/recipe fixed root mode would conflict) and
        # validate a clean_home selection as a relative private subpath.
        if kind == "shared":
            plan_root = root_mode
            plan_home = (
                self._resolve_clean_home(
                    clean_home, target=target, client_id=principal
                )
                if clean_home is not None
                else None
            )
        else:
            plan_root = root_mode
            source_home = (
                clean_home if clean_home is not None else target.clean_home
            )
            plan_home = (
                self._resolve_clean_home(
                    source_home, target=target, client_id=principal
                )
                if source_home is not None
                else None
            )
        extra = self._preset_plan_extra_kwargs(supplied_fields, raw_supplied)
        if prepared_sandbox is None or prepared_sandbox is False:
            # Absent/null/false all mean a plain writer; omit the field so
            # PlanInput keeps its boolean default instead of receiving None.
            pass
        elif prepared_sandbox is True:
            plan_fields = getattr(PlanInput, "__dataclass_fields__", {})
            if "prepared_sandbox" not in plan_fields:
                raise PolicyError(
                    "plan_invalid",
                    "prepared_sandbox is not supported by the policy engine",
                )
            extra = {**extra, "prepared_sandbox": True}
        else:
            raise PolicyError(
                "invalid_request", "prepared_sandbox must be a boolean"
            )
        return PlanInput(
            principal=principal,
            target=name,
            kind=kind,
            queue=queue,
            environment=environment,
            walltime=walltime,
            overrides=override_map,
            root_mode=plan_root,
            home=plan_home,
            request_id=request_id,
            run_mode=run_mode,
            run_command=command,
            run_env=None if env is None else dict(env),
            run_cwd=cwd,
            workspace_scope=workspace_scope,
            workspace_mode=workspace_mode,
            data_handles=data_handles,
            data_plan=data_plan,
            **extra,
        )

    def _normalize_plan_data_handles(self, value: object) -> list[str] | None:
        if value is None:
            return None
        try:
            normalized = normalize_handles(value)
        except (TypeError, ValueError) as exc:
            raise PolicyError(
                "invalid_request", f"invalid data_handles: {exc}"
            ) from None
        return list(normalized) if normalized else None

    def _managed_plan_resolved(
        self,
        name: str,
        client: Client | None,
        *,
        kind: str = "private",
        queue: str | None = None,
        environment: str | None = None,
        walltime: str | None = None,
        overrides: Mapping[str, Any] | None = None,
        root_mode: str | None = None,
        clean_home: str | None = None,
        mode: str = "preview",
        request_id: str | None = None,
        snapshot=None,
        resolution=None,
        supplied_fields: frozenset[str] | None = None,
        raw_supplied: Mapping[str, object] | None = None,
        run_mode: str | None = None,
        prepared_sandbox: bool | None = None,
        command: object = None,
        env: Mapping[str, str] | None = None,
        cwd: str | None = None,
        workspace_scope: str | None = None,
        workspace_mode: str | None = None,
        data_handles: object = None,
    ):
        snapshot = snapshot or self._policy_snapshot()
        normalized_handles = self._normalize_plan_data_handles(data_handles)
        operation = "submit" if mode in ("submit", "shared_create") else "preview"
        if resolution is None and self._selector_is_alias(snapshot, name):
            resolution = self._resolve_alias_selector(
                snapshot,
                client,
                name,
                kind=kind,
                mode=mode,
                operation=operation,
            )
        request = self._managed_plan_input(
            name,
            client,
            kind=kind,
            queue=queue,
            environment=environment,
            walltime=walltime,
            overrides=overrides,
            root_mode=root_mode,
            clean_home=clean_home,
            request_id=request_id,
            snapshot=snapshot,
            resolution=resolution,
            supplied_fields=supplied_fields,
            raw_supplied=raw_supplied,
            run_mode=run_mode,
            prepared_sandbox=prepared_sandbox,
            command=command,
            env=env,
            cwd=cwd,
            workspace_scope=workspace_scope,
            workspace_mode=workspace_mode,
            data_handles=normalized_handles,
        )
        probe_request = (
            dataclasses.replace(request, run_cwd=None)
            if normalized_handles and getattr(request, "run_cwd", None) is not None
            else request
        )
        plan, effective_request = self._resolve_plan_for_selector(
            snapshot,
            probe_request,
            mode,
            resolution,
            supplied_fields=supplied_fields,
            raw_supplied=raw_supplied,
        )
        if normalized_handles:
            physical_target = plan.target
            target_cfg = self._require_known_target(physical_target)
            gd.require_data_capable_target(self, target_cfg)
            queue_value = getattr(plan, "queue", None)
            environment_value = getattr(plan, "environment", None)
            if not isinstance(queue_value, str) or not isinstance(
                environment_value, str
            ):
                raise DataAccessError(
                    "data_capability_missing",
                    "data mounts require a managed queue-local environment",
                    409,
                )
            shared_plan = kind == "shared"
            audience = (
                shared_data_audience(
                    snapshot,
                    physical_target,
                    queue_value,
                    environment_value,
                )
                if shared_plan
                else ()
            )
            other_binds = gd.other_binds_for_plan(self, target_cfg, plan)
            authorized = self._data_access().authorize_job_selection(
                client=plan.principal,
                target=physical_target,
                handles=normalized_handles,
                shared=shared_plan,
                audience=audience,
                other_binds=other_binds,
            )
            request_with_plan = dataclasses.replace(
                request,
                data_handles=list(authorized.handles),
                data_plan=authorized,
            )
            plan, effective_request = self._resolve_plan_for_selector(
                snapshot,
                request_with_plan,
                mode,
                resolution,
                supplied_fields=supplied_fields,
                raw_supplied=raw_supplied,
            )
            if (
                getattr(plan, "data_plan_digest", None) != authorized.digest
                or tuple(getattr(plan, "data_handles", ()) or ())
                != authorized.handles
            ):
                raise PolicyError(
                    "plan_invalid", "resolved data plan does not match authorization"
                )
            if authorized.audience_grants:
                self._data_evidence_by_digest[authorized.digest] = tuple(
                    item.model_dump(mode="json")
                    for item in authorized.audience_grants
                )
            request = request_with_plan
        return plan, request, effective_request, snapshot, resolution

    def _managed_plan(
        self,
        name: str,
        client: Client | None,
        *,
        kind: str = "private",
        queue: str | None = None,
        environment: str | None = None,
        walltime: str | None = None,
        overrides: Mapping[str, Any] | None = None,
        root_mode: str | None = None,
        clean_home: str | None = None,
        mode: str = "preview",
        request_id: str | None = None,
        snapshot=None,
        resolution=None,
        supplied_fields: frozenset[str] | None = None,
        raw_supplied: Mapping[str, object] | None = None,
        run_mode: str | None = None,
        prepared_sandbox: bool | None = None,
        command: object = None,
        env: Mapping[str, str] | None = None,
        cwd: str | None = None,
        workspace_scope: str | None = None,
        workspace_mode: str | None = None,
        data_handles: object = None,
    ):
        plan, _request, _effective, _snapshot, _resolution = (
            self._managed_plan_resolved(
                name,
                client,
                kind=kind,
                queue=queue,
                environment=environment,
                walltime=walltime,
                overrides=overrides,
                root_mode=root_mode,
                clean_home=clean_home,
                mode=mode,
                request_id=request_id,
                snapshot=snapshot,
                resolution=resolution,
                supplied_fields=supplied_fields,
                raw_supplied=raw_supplied,
                run_mode=run_mode,
                prepared_sandbox=prepared_sandbox,
                command=command,
                env=env,
                cwd=cwd,
                workspace_scope=workspace_scope,
                workspace_mode=workspace_mode,
                data_handles=data_handles,
            )
        )
        return plan

    @staticmethod
    def _record_is_managed(record: "jobcore.JobRecord") -> bool:
        return (
            getattr(record, "plan_digest", None) is not None
            and getattr(record, "policy_revision", None) is not None
        )

    def _record_needs_binding_reconcile(
        self, record: "jobcore.JobRecord"
    ) -> bool:
        return (
            not record.slurm_job_id
            and record.state in (
                jobcore.SUBMITTING,
                jobcore.SUBMISSION_UNKNOWN,
            )
            and self._record_is_managed(record)
        )

    def _record_target_is_managed(self, name: str) -> bool:
        try:
            return self._policy_enabled_target(name)
        except Exception:  # noqa: BLE001 - unknown target fails closed here
            return True

    def _shared_use_allowed(self, client: Client, name: str) -> bool:
        target = self.config.targets.get(name)
        if target is None:
            return False
        # Wildcard target access never widens queue/shared-use grants; an
        # explicit admin gets them only through the synthesized full policy.
        if not self._policy_enabled_target(name):
            return True
        return self._shared_use_allowed_for_principal(client.client_id, name)

    def _shared_use_allowed_for_principal(self, principal: str, name: str) -> bool:
        if not self._policy_enabled_target(name):
            return True
        try:
            caps = self._policy_snapshot().capabilities(principal, name)
        except Exception:  # noqa: BLE001 - fail closed on any policy error
            return False
        return "shared_use" in caps.operations

    @staticmethod
    def _record_stored_preset_alias(record: "jobcore.JobRecord") -> str | None:
        alias = getattr(record, "preset_alias", None)
        if not isinstance(alias, str) or not alias:
            return None
        selector = getattr(record, "selector", None)
        if selector is not None and selector != alias:
            return None
        if getattr(record, "schema_version", 0) >= 4 and not (
            isinstance(selector, str) and selector
        ):
            return None
        return alias

    def _stored_alias_records_exist(self, selector: str) -> bool:
        if self.job_store is None:
            return False
        try:
            records = self.job_store.scan()
        except Exception:  # noqa: BLE001 - fail closed as unknown selector
            return False
        return any(
            Gateway._record_stored_preset_alias(record) == selector
            for record in records
        )

    @classmethod
    def _record_has_preset_identity(cls, record: "jobcore.JobRecord") -> bool:
        if getattr(record, "preset_alias", None) is not None:
            return True
        if getattr(record, "selector", None) is not None:
            return True
        if any(
            getattr(record, name, None) is not None
            for name in (
                "preset_binding_digest",
                "preset_lock_digest",
            )
        ) or bool(getattr(record, "preset_parent_chain", ())):
            return True
        try:
            return int(getattr(record, "schema_version", 0)) == 4
        except Exception:  # noqa: BLE001 - malformed schema fails closed
            return True

    def _preset_job_record_authorized(
        self,
        snapshot,
        record: "jobcore.JobRecord",
        client: Client | None,
        *,
        admin_control: bool = False,
        operation: str = "use",
    ) -> bool:
        if client is None or snapshot is None:
            return False
        try:
            return bool(
                jobcore.preset_job_record_authorized(
                    snapshot,
                    record,
                    principal=client.client_id,
                    admin_control=admin_control,
                    operation=operation,
                )
            )
        except Exception:  # noqa: BLE001 - fail closed
            return False

    def _private_job_visible(
        self,
        client: Client,
        record: "jobcore.JobRecord",
        *,
        admin_control: bool = False,
        operation: str = "use",
    ) -> bool:
        if self._record_has_preset_identity(record):
            return self._preset_job_record_authorized(
                self._policy_snapshot(),
                record,
                client,
                admin_control=admin_control,
                operation=operation,
            )
        if not self._policy_enabled_target(record.target):
            return True
        snapshot = self._policy_snapshot()
        policy = snapshot.targets.get(record.target)
        client_policy = snapshot.clients.get(
            client.client_id if client is not None else ""
        )
        if client_policy is None:
            return False
        if record.target not in getattr(client_policy, "access", {}):
            return False
        if policy is None or not policy.queues:
            return True
        environment = getattr(record, "environment", None)
        if record.queue is not None:
            if not queue_visible(
                snapshot, client.client_id, record.target, record.queue
            ):
                return False
            if environment is not None and not environment_granted(
                client_policy, record.target, record.queue, environment
            ):
                return False
            return True
        if record.partition is not None:
            aliases = [
                alias
                for alias in policy.queues
                if queue_visible(
                    snapshot, client.client_id, record.target, alias
                )
                and policy.queues[alias].partition == record.partition
            ]
            if not aliases:
                return False
            if environment is not None:
                return any(
                    environment_granted(
                        client_policy, record.target, alias, environment
                    )
                    for alias in aliases
                )
            return True
        return False

    def _job_record_visible(self, client: Client, record: "jobcore.JobRecord") -> bool:
        if record.kind == "shared":
            if self._record_has_preset_identity(record):
                return False
            if not self._policy_enabled_target(record.target):
                return True
            if not self._shared_use_allowed(client, record.target):
                return False
            snapshot = self._policy_snapshot()
            policy = snapshot.targets.get(record.target)
            client_policy = snapshot.clients.get(
                client.client_id if client is not None else ""
            )
            if client_policy is None:
                return False
            if policy is None or not policy.queues:
                return True
            if policy.shared_queue is None:
                return False
            if record.queue != policy.shared_queue:
                return False
            if not shared_use_granted(
                client_policy, record.target, policy.shared_queue
            ):
                return False
            environment = getattr(record, "environment", None)
            if environment is not None and not environment_granted(
                client_policy, record.target, policy.shared_queue, environment
            ):
                return False
            return True
        return self._private_job_visible(client, record)

    def _shared_record_matches_plan(
        self,
        record: "jobcore.JobRecord",
        plan,
        *,
        workspace_capable: bool | None = True,
    ) -> bool:
        if not self._record_is_managed(record):
            return False
        record_data_handles = tuple(
            getattr(record, "data_handles", ()) or ()
        )
        plan_data_handles = tuple(
            getattr(plan, "data_handles", ()) or ()
        )
        if record_data_handles != plan_data_handles:
            return False
        if record_data_handles:
            record_mounts = tuple(
                getattr(record, "data_mounts", ()) or ()
            )
            plan_mounts = tuple(
                getattr(plan, "data_mounts", ()) or ()
            )
            if len(record_mounts) != len(plan_mounts):
                return False
            for record_mount, plan_mount in zip(
                record_mounts, plan_mounts
            ):
                getter = (
                    plan_mount.get
                    if isinstance(plan_mount, Mapping)
                    else lambda key, _item=plan_mount: getattr(
                        _item, key, None
                    )
                )
                for field_name in (
                    "handle",
                    "native_path",
                    "mount_path",
                    "access",
                    "resource_revision",
                ):
                    if not isinstance(record_mount, Mapping) or (
                        record_mount.get(field_name)
                        != getter(field_name)
                    ):
                        return False
            if (
                getattr(record, "data_plan_digest", None)
                != getattr(plan, "data_plan_digest", None)
            ):
                return False
        elif not jobcore.shared_data_selection_matches(
            record, (), None
        ):
            return False
        if record.queue != plan.queue:
            return False
        if getattr(record, "environment", None) != getattr(plan, "environment", None):
            return False
        if getattr(record, "deployment_id", None) != getattr(plan, "deployment_id", None):
            return False
        if getattr(record, "recipe_build_revision", None) != getattr(
            plan, "recipe_build_revision", None
        ):
            return False
        # Deployment identity drives home_base, storage_root, host-key pin and
        # image/build inputs.  Compare the frozen identity (and durable binding
        # digest when present) against the plan digest so pin/home/storage
        # rotations never reuse a job bound to a different deployment.
        identity = getattr(record, "deployment_identity", None)
        if not isinstance(identity, Mapping) or not identity:
            return False
        try:
            identity_digest = jobcore.deployment_identity_binding_digest(
                identity
            )
        except Exception:  # noqa: BLE001 - fail closed on malformed identity
            return False
        stored_digest = getattr(record, "deployment_binding_digest", None)
        if stored_digest is not None and stored_digest != identity_digest:
            return False
        plan_digest = getattr(plan, "deployment_digest", None)
        if not isinstance(plan_digest, str) or not plan_digest:
            return False
        if identity_digest != plan_digest:
            return False
        if record.partition != plan.partition:
            return False
        if int(record.walltime_minutes or 0) != int(plan.walltime_minutes):
            return False
        resources = record.resources
        if resources is None:
            return False
        values = tuple(
            getattr(resources, dim, None)
            for dim in ("nodes", "gpus", "cpus", "memory_mib")
        )
        wanted = (
            plan.resources.nodes,
            plan.resources.gpus,
            plan.resources.cpus,
            plan.resources.memory_mib,
        )
        if values != wanted:
            return False
        # Shareable profile fingerprint: the persisted settings carry the
        # rendered stage argv template (association, manual stage options and
        # mapped values) generated for this shared record.  A changed queue
        # account/QoS or stage option after reload changes those argv even when
        # the resource vector stays identical; never silently reuse the old
        # job for a different profile.  The policy revision is deliberately not
        # compared here (the fingerprint is shareable-profile data).
        settings = getattr(record, "settings", None)
        if not isinstance(settings, Mapping):
            return False
        target = self.config.targets.get(record.target)
        if target is None:
            return False
        stored_workspace = settings.get("COMPUTEMCP_WORKSPACE_DIR")
        if stored_workspace:
            if workspace_capable is not True:
                return False
            try:
                expected_workspace = workspace_dir_for_principal(
                    target, record.owner_client_id, "shared"
                )
            except Exception:  # noqa: BLE001 - fail closed on invalid workspace
                return False
            if (
                stored_workspace != expected_workspace
                or settings.get("COMPUTEMCP_WORKSPACE_MODE") != "rw"
                or settings.get("COMPUTEMCP_WORKSPACE_SCOPE") != "shared"
            ):
                return False
        elif workspace_capable is not False:
            # New shared jobs mount the shared workspace; a legacy record
            # without that mount is only reusable when the helper is verified
            # to lack the workspace capability (unknown fails closed).
            return False
        stored_sbatch = settings.get("COMPUTEMCP_SBATCH_ARGS")
        stored_srun = settings.get("COMPUTEMCP_SRUN_ARGS")
        if not isinstance(stored_sbatch, str) or not isinstance(
            stored_srun, str
        ):
            return False
        try:
            summary = slurm_plan_summary(plan)
            args = summary.get("args")
            if not isinstance(args, Mapping):
                return False
            plan_sbatch = args.get("sbatch")
            plan_srun = args.get("srun")
            if not isinstance(plan_sbatch, (list, tuple)) or not isinstance(
                plan_srun, (list, tuple)
            ):
                return False
            plan_sbatch_text = "\n".join(str(item) for item in plan_sbatch)
            plan_srun_text = "\n".join(str(item) for item in plan_srun)
        except Exception:  # noqa: BLE001 - fail closed on unrenderable profile
            return False
        if (
            stored_sbatch != plan_sbatch_text
            or stored_srun != plan_srun_text
        ):
            return False
        association = getattr(plan, "association", None)
        if association is None:
            return False
        stored_renderer = getattr(record, "rendered_renderer_revision", None)
        plan_rendered = getattr(plan, "rendered", None)
        plan_renderer = getattr(plan_rendered, "renderer_revision", None)
        if (
            isinstance(stored_renderer, str)
            and stored_renderer
            and isinstance(plan_renderer, str)
            and plan_renderer
            and stored_renderer != plan_renderer
        ):
            return False
        # Operator provision-env hooks and the authorized container SSH
        # public key are part of the shareable profile even when they do not
        # affect the rendered sbatch/srun argv.  Recompute the exact persisted
        # values for the current plan/config so reload changes to
        # COMPUTEMCP_PROVISION_ENV (login), COMPUTEMCP_COMPUTE_PROVISION_ENV
        # (compute, including login hooks when building on compute) or
        # COMPUTEMCP_SSH_PUBLIC_KEY (container client-key rotation) force a
        # shared_profile_conflict instead of silently reusing a job rendered
        # with the old hooks or an unattachable container key.
        target = self.config.targets.get(record.target)
        if target is None:
            return False
        try:
            expected_env = self._provision_env_from_plan(
                target,
                plan,
                principal=record.owner_client_id,
                kind=record.kind,
            )
        except Exception:  # noqa: BLE001 - fail closed on unrenderable hooks
            return False
        if target.agent_only:
            # A plan does not know the agent key.  The dial selects the key that
            # the job authorizes, so any key that it may select is a match.
            try:
                self._select_frozen_agent_key(record, target)
            except JobNotReady:
                return False
            expected_env = expected_env | {
                "COMPUTEMCP_SSH_PUBLIC_KEY": settings["COMPUTEMCP_SSH_PUBLIC_KEY"]
            }
        for setting_key in (
            "COMPUTEMCP_PROVISION_ENV",
            "COMPUTEMCP_COMPUTE_PROVISION_ENV",
            "COMPUTEMCP_SSH_PUBLIC_KEY",
        ):
            stored_value = settings.get(setting_key, "")
            expected_value = expected_env.get(setting_key, "")
            if not isinstance(stored_value, str) or not isinstance(
                expected_value, str
            ):
                return False
            if stored_value != expected_value:
                return False
        return True

    def _quota_remaining(
        self, snapshot, principal: str, plan, *, records: Any = None
    ) -> dict[str, Any]:
        if records is None:
            records_list: list[Any]
            if self.job_store is not None:
                try:
                    store_snapshot = self.job_store.snapshot()
                except Exception:  # noqa: BLE001 - fail closed as unavailable
                    return {"unavailable": True, "code": "state_corrupt"}
                if not store_snapshot.complete:
                    return {"unavailable": True, "code": "state_corrupt"}
                records_list = list(store_snapshot.records)
            else:
                records_list = []
        elif isinstance(records, jobcore.JobStoreSnapshot):
            if not records.complete:
                return {"unavailable": True, "code": "state_corrupt"}
            records_list = list(records.records)
        else:
            records_list = list(records)
        records = records_list
        active: list[Any] = []
        for record in records:
            if record.state == jobcore.TERMINAL:
                if jobcore.terminal_activation_cancel_pending(record):
                    active.append(record)
                continue
            if not getattr(record, "charged", True):
                # Mirror admission: an active-but-uncharged record is state
                # corruption and must fail closed instead of looking free.
                return {"unavailable": True, "code": "state_inconsistent"}
            active.append(record)
        result: dict[str, Any] = {}
        from .slurm_policy import queue_access

        client_policy = snapshot.clients.get(principal)
        preset_alias = getattr(plan, "preset_alias", None)
        if not isinstance(preset_alias, str) or not preset_alias:
            preset_alias = None
        limit = (
            effective_target_max_jobs(client_policy, plan.target)
            if client_policy is not None
            else 0
        )
        used = sum(
            1
            for record in active
            if record.kind == "private"
            and record.owner_client_id == principal
            and record.target == plan.target
        )
        result["job_slots"] = max(0, int(limit) - int(used))
        if preset_alias is not None:
            grant = self._preset_grant(snapshot, principal, preset_alias)
            if grant is not None:
                alias_used = sum(
                    1
                    for record in active
                    if record.kind == "private"
                    and record.owner_client_id == principal
                    and record.target == plan.target
                    and getattr(record, "schema_version", 0) in (4, 5, 6, 7)
                    and getattr(record, "preset_alias", None)
                    == preset_alias
                )
                max_jobs = int(getattr(grant, "max_jobs", 0))
                result["preset_slots"] = {
                    "alias": preset_alias,
                    "max_jobs": max_jobs,
                    "used": int(alias_used),
                    "remaining": max(0, max_jobs - int(alias_used)),
                }
        if plan.queue is not None and client_policy is not None:
            direct_queue_entry = (
                queue_access(client_policy, plan.target, plan.queue)
                if preset_alias is not None
                else True
            )
            if preset_alias is None or direct_queue_entry is not None:
                qlimit = effective_queue_max_jobs(
                    client_policy, plan.target, plan.queue
                )
                used_q = sum(
                    1
                    for record in active
                    if record.kind == "private"
                    and record.owner_client_id == principal
                    and record.target == plan.target
                    and record.queue == plan.queue
                )
                result["queue_slots"] = max(0, int(qlimit) - int(used_q))
            elimit = environment_limit(
                client_policy, plan.target, plan.environment
            )
            if elimit is not None:
                used_e = sum(
                    1
                    for record in active
                    if record.kind == "private"
                    and record.owner_client_id == principal
                    and record.target == plan.target
                    and getattr(record, "environment", None)
                    == plan.environment
                )
                result["environment_slots"] = max(
                    0, int(elimit) - int(used_e)
                )
        policy = snapshot.targets.get(plan.target)
        pool_id = policy.resource_pool if policy is not None else None
        if pool_id:
            pool_policy = snapshot.pools.get(pool_id)
            if pool_policy is None:
                result["pool"] = {
                    "name": pool_id,
                    "partition": plan.partition,
                    "remaining": None,
                    "unavailable": True,
                }
            else:
                members = {
                    name
                    for name, item in snapshot.targets.items()
                    if getattr(item, "resource_pool", None) == pool_id
                }
                pool_records: list[Any] = []
                unpriced = False
                for record in active:
                    if record.target in members or getattr(record, "pool_id", None) == pool_id:
                        if getattr(record, "resources", None) is None:
                            unpriced = True
                            break
                        if (
                            record.target in members
                            and getattr(record, "pool_id", None) != pool_id
                        ):
                            # A pool member whose record points at another
                            # pool is inconsistent state; admission blocks it.
                            unpriced = True
                            break
                        if getattr(record, "environment", None) is None:
                            # Canonical pools block admissions while an active
                            # record lacks its environment identity.
                            unpriced = True
                            break
                        pool_records.append(record)
                if unpriced:
                    result["pool"] = {
                        "name": pool_id,
                        "partition": plan.partition,
                        "remaining": None,
                        "unavailable": True,
                    }
                else:
                    empty = empty_client_slurm_policy()
                    cp = client_policy or empty

                    def _usage(items):
                        usage = {
                            "active_jobs": 0,
                            "nodes": 0,
                            "gpus": 0,
                            "cpus": 0,
                            "memory_mib": 0,
                        }
                        for item in items:
                            usage["active_jobs"] += 1
                            res = item.resources
                            for dim in ("nodes", "gpus", "cpus", "memory_mib"):
                                value = getattr(res, dim, 0) or 0
                                if isinstance(value, int) and not isinstance(value, bool):
                                    usage[dim] += value
                        return usage

                    root_limits = effective_pool_limits(pool_policy, empty, None)
                    part_limits = effective_pool_limits(
                        pool_policy, empty, plan.partition
                    )
                    client_limits = effective_pool_limits(pool_policy, cp, None)
                    root_usage = _usage(pool_records)
                    part_usage = _usage(
                        record
                        for record in pool_records
                        if record.partition == plan.partition
                    )
                    owner_bucket = principal
                    client_usage = _usage(
                        record
                        for record in pool_records
                        if (record.owner_bucket or record.owner_client_id)
                        == owner_bucket
                    )
                    remaining = {}
                    for dim, limit_attr in (
                        ("active_jobs", "max_active_jobs"),
                        ("nodes", "max_total_nodes"),
                        ("gpus", "max_total_gpus"),
                        ("cpus", "max_total_cpus"),
                        ("memory_mib", "max_total_memory_mib"),
                    ):
                        limits_for_dim = [
                            getattr(root_limits, limit_attr),
                            getattr(part_limits, limit_attr),
                            getattr(client_limits, limit_attr),
                        ]
                        usages_for_dim = [
                            root_usage[dim],
                            part_usage[dim],
                            client_usage[dim],
                        ]
                        available = min(
                            int(limit) - int(usage)
                            for limit, usage in zip(
                                limits_for_dim, usages_for_dim
                            )
                        )
                        remaining[dim] = max(0, available)
                    result["pool"] = {
                        "name": pool_id,
                        "partition": plan.partition,
                        "remaining": remaining,
                    }
        return result

    @staticmethod
    def _quota_fits(plan, remaining: Mapping[str, Any]) -> bool:
        if remaining.get("unavailable"):
            return False
        if plan.kind == "private":
            if "job_slots" in remaining and int(remaining["job_slots"]) <= 0:
                return False
            if "queue_slots" in remaining and int(remaining["queue_slots"]) <= 0:
                return False
            preset_slots = remaining.get("preset_slots")
            if isinstance(preset_slots, Mapping):
                if int(preset_slots.get("remaining", 0)) <= 0:
                    return False
            elif isinstance(preset_slots, int) and not isinstance(
                preset_slots, bool
            ):
                if preset_slots <= 0:
                    return False
            if (
                "environment_slots" in remaining
                and int(remaining["environment_slots"]) <= 0
            ):
                return False
        pool = remaining.get("pool")
        if isinstance(pool, Mapping):
            rem = pool.get("remaining")
            if not isinstance(rem, Mapping):
                return False
            if int(rem.get("active_jobs", 0)) < 1:
                return False
            for dim in ("nodes", "gpus", "cpus", "memory_mib"):
                if int(rem.get(dim, 0)) < int(getattr(plan.resources, dim)):
                    return False
        return True

    def _environment_settings_for_plan(
        self, target: TargetConfig, plan, *, principal=None, kind=None
    ) -> dict[str, str]:
        try:
            return environment_settings_for_plan(
                target, plan, principal=principal, kind=kind
            )
        except DeploymentLayoutError as exc:
            raise PolicyError("managed_settings_invalid", str(exc)) from exc

    def _provision_env_from_plan(
        self,
        target: TargetConfig,
        plan,
        *,
        principal: str | None = None,
        kind: str | None = None,
    ) -> dict[str, str]:
        derived = getattr(plan, "_target_config", None) or target
        resolved = getattr(plan, "_resolved_plan", None)
        summary = slurm_plan_summary(plan)
        args = summary.get("args") or {}
        sbatch = list(args.get("sbatch") or [])
        srun = list(args.get("srun") or [])
        env: dict[str, str]
        if resolved is not None:
            try:
                env = build_provision_env(derived, resolved, sbatch, srun)
            except (ConfigError, ValueError, AttributeError):
                env = {"COMPUTEMCP_SYSTEM": target.name}
                env.update(_container_env_fields(target))
        else:
            env = {"COMPUTEMCP_SYSTEM": target.name}
            env.update(_container_env_fields(target))
        extra = self._environment_settings_for_plan(
            derived,
            plan,
            principal=(
                principal
                if principal is not None
                else getattr(plan, "principal", None)
            ),
            kind=kind if kind is not None else getattr(plan, "kind", None),
        )
        env.update(extra)
        return env

    def _sanitized_preview_env(
        self, target: TargetConfig, plan
    ) -> dict[str, str]:
        env = dict(
            self._provision_env_from_plan(
                target,
                plan,
                principal=getattr(plan, "principal", None),
                kind=getattr(plan, "kind", None),
            )
        )
        # Protected v2 layout paths, operator hooks and raw storage/home
        # roots never reach agents through previews.
        env = sanitize_environment_settings(env, keep_hooks=False)
        for key in ("COMPUTEMCP_STORAGE_ROOT", "COMPUTEMCP_HOST_HOME"):
            if key in env:
                env[key] = ""
        return env

    def _register_managed_plan(
        self,
        record_key: tuple[str, ...],
        plan,
    ) -> None:
        self._managed_plans[record_key] = plan

    def _unregister_managed_plan(
        self, record_key: tuple[str, ...]
    ) -> None:
        self._managed_plans.pop(record_key, None)

    def _managed_plan_key(
        self,
        *,
        target: str,
        principal: str,
        request_id: str,
        intent_digest: str | None,
        physical_target: str | None = None,
        selector: str | None = None,
        binding_digest: str | None = None,
    ) -> tuple[str, ...]:
        selector_v = selector if selector is not None else target
        physical_v = physical_target if physical_target is not None else target
        return (
            str(selector_v),
            str(physical_v),
            principal,
            request_id,
            str(intent_digest or ""),
            str(binding_digest or ""),
        )

    def _find_managed_plan(self, record: "jobcore.JobRecord"):
        stored_selector = getattr(record, "selector", None)
        if not isinstance(stored_selector, str) or not stored_selector:
            stored_selector = getattr(record, "preset_alias", None)
        if not isinstance(stored_selector, str) or not stored_selector:
            stored_selector = record.target
        key = self._managed_plan_key(
            target=stored_selector,
            selector=stored_selector,
            physical_target=record.target,
            principal=record.owner_client_id,
            request_id=record.request_id,
            intent_digest=getattr(record, "intent_digest", None),
            binding_digest=getattr(record, "preset_binding_digest", None),
        )
        plan = self._managed_plans.get(key)
        if plan is not None:
            return plan
        for candidate in self._managed_plans.values():
            if getattr(candidate, "plan_digest", None) == getattr(
                record, "plan_digest", None
            ):
                return candidate
        return None

    @staticmethod
    def _managed_record_complete(record: "jobcore.JobRecord") -> bool:
        if not Gateway._record_is_managed(record):
            return False
        if not getattr(record, "has_managed_binding", False):
            return False
        token = record.correlation_token
        if not token or record.scheduler_binding not in (None, token):
            return False
        argv = tuple(record.rendered_sbatch_argv or ())
        if not argv:
            return False
        expected_job_name = jobcore.managed_job_name(record.job_id)
        job_name_args = [
            arg
            for arg in argv
            if arg.split("=", 1)[0] == "--job-name"
        ]
        if job_name_args != ["--job-name=" + expected_job_name]:
            return False
        if any(arg.split("=", 1)[0] == "--comment" for arg in argv):
            return False
        if "--parsable" not in argv:
            return False
        if any(arg.split("=", 1)[0] == "--test-only" for arg in argv):
            return False
        try:
            expected_path = slurm_managed_settings_path(record.settings)
        except Exception:  # noqa: BLE001 - fail closed on any setting defect
            return False
        if expected_path != record.settings_path:
            return False
        return True

    @staticmethod
    def _managed_timeout_seconds(target: TargetConfig) -> int:
        try:
            value = float(target.provision_timeout)
        except (TypeError, ValueError):
            value = 900.0
        if value != value or value <= 0:
            value = 900.0
        return max(1, min(7200, int(value)))

    LIFECYCLE_DEFAULT_TIMEOUT_S = 900
    LIFECYCLE_TIMEOUT_GRACE_S = 5.0

    @classmethod
    def _managed_lifecycle_timeouts(
        cls, target: TargetConfig | None = None
    ) -> tuple[int, float]:
        """Return (helper budget, client deadline) for OBSERVE/CANCEL.

        The OBSERVE/CANCEL protocol does not carry an explicit ``timeout_s``
        field, so the helper always applies its 900 s lifecycle default and
        the mux grants a 5 s grace.  Gateway callers must use the resulting
        905 s deadline instead of the old 15 s transport default.
        """
        timeout_s = int(cls.LIFECYCLE_DEFAULT_TIMEOUT_S)
        deadline = float(timeout_s) + float(cls.LIFECYCLE_TIMEOUT_GRACE_S)
        return timeout_s, deadline

    def _managed_settings_factory(self, record, plan):
        try:
            target = self.config.targets.get(record.target)
            if target is None:
                raise PolicyError("not_found", "target is not configured")
            return self._build_managed_settings(target, record, plan)
        except PolicyError as exc:
            # Admission answers only with a code; keep the safe reason for the
            # operator.
            log.warning(
                "target %s: managed job settings rejected for job %s: %s",
                record.target,
                record.job_id,
                exc.safe_message,
            )
            raise

    def _build_managed_settings(
        self, target: TargetConfig, record, plan
    ) -> dict[str, str]:
        if target.container is None or not target.container.storage_root:
            raise PolicyError(
                "plan_invalid",
                "managed target requires container.storage-root",
            )
        storage_root = str(target.container.storage_root)
        if (
            not storage_root.startswith("/")
            or storage_root.endswith("/")
            or "//" in storage_root
            or any(
                part in ("", ".", "..")
                for part in storage_root.split("/")[1:]
            )
            or not re.match(r"^/[A-Za-z0-9._/@+=-]*$", storage_root)
        ):
            raise PolicyError(
                "plan_invalid",
                "managed target storage-root must be an absolute safe path",
            )
        env = self._provision_env_from_plan(
            target, plan, principal=record.owner_client_id, kind=record.kind
        )
        required = (
            "COMPUTEMCP_SBATCH_ARGS",
            "COMPUTEMCP_SRUN_ARGS",
            "COMPUTEMCP_NODES",
            "COMPUTEMCP_CPUS_PER_NODE",
            "COMPUTEMCP_GPUS_PER_NODE",
            "COMPUTEMCP_MEMORY_PER_NODE_MIB",
            "COMPUTEMCP_CONTAINER_RUNTIME",
            "COMPUTEMCP_STORAGE_ROOT",
            "COMPUTEMCP_SYSTEM",
        )
        if any(key not in env for key in required):
            raise PolicyError(
                "plan_invalid",
                "managed provisioning environment is incomplete",
            )
        required_v2 = (
            "COMPUTEMCP_QUEUE",
            "COMPUTEMCP_ENVIRONMENT",
            "COMPUTEMCP_DEPLOYMENT_ID",
            "COMPUTEMCP_RECIPE_BUILD_REVISION",
            "COMPUTEMCP_ENVIRONMENT_DIR",
            "COMPUTEMCP_IMAGE_DIR",
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR",
            "COMPUTEMCP_HOME_BASE",
            "COMPUTEMCP_SSH_USER",
            "COMPUTEMCP_ROOT_MODE",
        )
        if any(key not in env for key in required_v2):
            raise PolicyError(
                "managed_settings_invalid",
                "environment provisioning settings are incomplete",
            )
        settings = {str(key): str(value) for key, value in env.items()}
        system = target.name
        state_dir = f"{storage_root}/{system}/state/jobs/{record.job_id}"
        settings.update(
            {
                "COMPUTEMCP_JOB_ID": record.job_id,
                "COMPUTEMCP_JOB_KIND": record.kind,
                "COMPUTEMCP_CLIENT_ID": (
                    record.owner_client_id if record.kind == "private" else ""
                ),
                "COMPUTEMCP_ROOT_MODE": (
                    record.root_mode or target.root_mode or "fakeroot"
                ),
                "COMPUTEMCP_CLEAN_HOME": (
                    (record.home or "") if record.kind == "private" else ""
                ),
                "COMPUTEMCP_HOME_BASE": target.home_base or "",
                "COMPUTEMCP_STATE_DIR": state_dir,
                "COMPUTEMCP_SYSTEM": system,
            }
        )
        # The resolved queue-local deployment settings win over the base
        # target defaults above (account, root mode, clean image, paths).
        settings.update(
            self._environment_settings_for_plan(
                target,
                plan,
                principal=record.owner_client_id,
                kind=record.kind,
            )
        )
        if target.agent_only:
            tunnel = self.runtimes[record.target].tunnel
            try:
                key = route_agent_key(target, tunnel and tunnel.connection)
            except TunnelError as exc:
                raise PolicyError("route_closed", str(exc)) from exc
            settings["COMPUTEMCP_SSH_PUBLIC_KEY"] = (
                key.export_public_key().decode().strip()
            )
        workspace_dir = getattr(plan, "workspace_dir", None)
        workspace_mode = getattr(plan, "workspace_mode", None)
        if workspace_dir is None and record.kind == "shared":
            try:
                workspace_dir = workspace_dir_for_principal(
                    target, record.owner_client_id, "shared"
                )
            except Exception as exc:  # noqa: BLE001 - fail closed
                raise PolicyError(
                    "plan_invalid", "shared target workspace is invalid"
                ) from exc
            workspace_mode = "rw"
        if workspace_dir:
            workspace_scope = getattr(plan, "workspace_scope", None)
            if workspace_scope is None:
                workspace_scope = "shared" if record.kind == "shared" else "private"
            settings["COMPUTEMCP_WORKSPACE_DIR"] = str(workspace_dir)
            settings["COMPUTEMCP_WORKSPACE_MODE"] = str(workspace_mode or "rw")
            settings["COMPUTEMCP_WORKSPACE_SCOPE"] = str(workspace_scope)
        plan_data_handles = tuple(
            getattr(plan, "data_handles", ()) or ()
        )
        if plan_data_handles:
            settings["COMPUTEMCP_DEPLOYMENT_GENERATION"] = str(
                int(getattr(record, "generation", 0) or 0)
            )
            settings["COMPUTEMCP_DATA_ACTIVATION_TIMEOUT"] = str(
                gd.DEFAULT_DATA_ACTIVATION_TIMEOUT
            )
        run_mode = getattr(plan, "run_mode", None) or getattr(
            record, "run_mode", None
        )
        if run_mode == "headless":
            command = tuple(
                getattr(plan, "run_command", ())
                or getattr(record, "run_command", ())
                or ()
            )
            raw_env = (
                getattr(plan, "run_env", ())
                or getattr(record, "run_env", ())
                or ()
            )
            if isinstance(raw_env, Mapping):
                env_map = {str(k): str(v) for k, v in raw_env.items()}
            else:
                env_map = {str(k): str(v) for k, v in raw_env}
            payload = {
                "version": 1,
                "argv": list(command),
                "env": env_map,
                "cwd": getattr(plan, "run_cwd", None)
                or getattr(record, "run_cwd", None),
            }
            encoded = json.dumps(
                payload, sort_keys=True, separators=(",", ":")
            ).encode("utf-8")
            settings["COMPUTEMCP_RUN_MODE"] = "headless"
            settings["COMPUTEMCP_RUN_PAYLOAD"] = base64.b64encode(
                encoded
            ).decode("ascii")
        if getattr(plan, "prepared_sandbox", False) or getattr(
            record, "prepared_sandbox", False
        ):
            settings["COMPUTEMCP_PREPARED_SANDBOX"] = "1"
        for key, value in settings.items():
            if "\x00" in key or "\x00" in value or "\r" in value:
                raise PolicyError(
                    "plan_invalid",
                    "managed settings contain a forbidden character",
                )
        try:
            slurm_managed_settings_path(settings)
        except Exception as exc:  # noqa: BLE001 - fail closed
            raise PolicyError(
                "plan_invalid",
                "managed per-job settings path is invalid",
            ) from exc
        return settings

    @staticmethod
    def _managed_dispatch_in_flight(record: "jobcore.JobRecord") -> bool:
        """Whether an existing record still awaits its single dispatch outcome.

        A record in this state already holds its charge and may have reached
        the scheduler before an acknowledgment was lost.  Any validation
        failure while dispatching it must therefore keep it uncertain instead
        of recording a definitive rejection that would release the charge.
        """
        return (
            not record.slurm_job_id
            and record.state
            in (jobcore.SUBMITTING, jobcore.SUBMISSION_UNKNOWN)
        )

    def _reconstruct_managed_plan_from_record(
        self, record: "jobcore.JobRecord"
    ):
        """Rebuild and re-validate the frozen plan from a durable record.

        ``_managed_plans`` is only an in-memory shortcut for the original
        request.  After a gateway restart a still-valid durable intent has the
        full rendered binding but no in-memory plan object.  Re-resolve the
        plan under the current (same-revision) snapshot from the persisted
        target/kind/queue/resources/walltime fields, rebase it onto the
        persisted intent/plan digests and require the canonical bound rendering
        (argv, script digest, renderer revision) to equal the durable record.
        Any changed policy, grant, resource, option or tampered binding returns
        ``None`` so the caller fails closed without submitting.
        """
        snapshot = self._policy_snapshot()
        if not isinstance(record.intent_digest, str) or not record.intent_digest:
            return None
        if not isinstance(record.plan_digest, str) or not record.plan_digest:
            return None
        if str(record.policy_revision) != str(snapshot.revision):
            return None
        is_preset_record = self._record_has_preset_identity(record)
        stored_alias = None
        stored_binding_digest = None
        stored_lock_digest = None
        stored_parent_chain: tuple[str, ...] = ()
        if is_preset_record:
            stored_alias = self._record_stored_preset_alias(record)
            stored_selector = getattr(record, "selector", None)
            if (
                not isinstance(stored_alias, str)
                or not stored_alias
                or not isinstance(stored_selector, str)
                or not stored_selector
                or stored_selector != stored_alias
            ):
                return None
            stored_binding_digest = getattr(record, "preset_binding_digest", None)
            stored_lock_digest = getattr(record, "preset_lock_digest", None)
            stored_parent_chain = tuple(
                getattr(record, "preset_parent_chain", ()) or ()
            )
            if not (
                isinstance(stored_binding_digest, str)
                and stored_binding_digest.startswith("sha256:")
                and isinstance(stored_lock_digest, str)
                and stored_lock_digest.startswith("sha256:")
                and stored_parent_chain
                and all(
                    isinstance(item, str) and item
                    for item in stored_parent_chain
                )
            ):
                return None
        record_placement_raw = getattr(record, "placement_overrides", {}) or {}
        if not isinstance(record_placement_raw, Mapping):
            return None
        record_placement: dict[str, str] = {}
        for placement_key, placement_value in record_placement_raw.items():
            if (
                not isinstance(placement_key, str)
                or placement_key not in placement_module.PLACEMENT_OVERRIDE_KEYS
                or not isinstance(placement_value, str)
                or not placement_value
            ):
                return None
            try:
                if placement_key == "constraint":
                    placement_module.validate_constraint_expression(
                        placement_value, None
                    )
                else:
                    placement_module.canonical_hostlist(
                        placement_value, field=placement_key
                    )
            except placement_module.PlacementError:
                return None
            record_placement[placement_key] = placement_value
        if record_placement and (record.kind == "shared" or is_preset_record):
            return None
        resources = record.resources
        if resources is None:
            return None
        totals: dict[str, int] = {}
        for name in ("nodes", "gpus", "cpus", "memory_mib"):
            value = getattr(resources, name, None)
            if (
                isinstance(value, bool)
                or not isinstance(value, int)
                or value < 0
            ):
                return None
            totals[name] = value
        nodes = totals["nodes"]
        if nodes < 1:
            return None
        if any(totals[name] % nodes != 0 for name in ("gpus", "cpus", "memory_mib")):
            return None
        per_gpus = totals["gpus"] // nodes
        per_cpus = totals["cpus"] // nodes
        per_mem = totals["memory_mib"] // nodes
        if per_cpus < 1 or per_mem < 1 or per_gpus < 0:
            return None
        base_overrides: dict[str, object]
        if nodes > 1:
            # Multi-node full/exclusive policies derive the complete per-node
            # shape and reject explicit CPU/GPU/memory overrides; only the
            # node count can be replayed from the durable record.
            base_overrides = {"nodes": nodes}
        else:
            base_overrides = {
                "nodes": nodes,
                "cpus-per-node": per_cpus,
                "mem-per-node": per_mem,
            }
            if per_gpus > 0:
                base_overrides["gpus-per-node"] = per_gpus
        if record.kind == "shared":
            override_variants: list[dict[str, object]] = [{}]
            mode = "shared_create"
        elif record.kind == "private":
            # The durable record stores the final per-node totals, not whether
            # an explicit allocation mode was requested.  Try the implicit
            # resolution first, then each legal mode; only an exact plan-digest
            # and rendered-argv match is accepted.
            override_variants = [dict(base_overrides)]
            for allocation_mode in ALLOCATION_MODES:
                variant = dict(base_overrides)
                variant["mode"] = allocation_mode
                override_variants.append(variant)
            if record_placement:
                for variant in override_variants:
                    variant.update(record_placement)
            mode = "submit"
        else:
            return None
        walltime: str | None = None
        if record.walltime_minutes:
            if (
                isinstance(record.walltime_minutes, bool)
                or not isinstance(record.walltime_minutes, int)
                or record.walltime_minutes < 0
            ):
                return None
            try:
                walltime = format_duration_minutes(record.walltime_minutes)
            except ConfigError:
                return None
        resolution = None
        request_target = record.target
        if is_preset_record:
            request_target = stored_alias  # type: ignore[assignment]
            try:
                resolution = self._resolve_alias_selector(
                    snapshot,
                    None,
                    stored_alias,  # type: ignore[arg-type]
                    kind=record.kind,
                    mode=mode,
                    operation="submit",
                    principal=record.owner_client_id,
                )
            except Exception:  # noqa: BLE001 - revoked/rebound fails closed
                return None
        raw_run_env = getattr(record, "run_env", ()) or ()
        if isinstance(raw_run_env, Mapping):
            run_env_input = {str(key): str(value) for key, value in raw_run_env.items()}
        elif isinstance(raw_run_env, (tuple, list)) and all(
            isinstance(item, (tuple, list)) and len(item) == 2
            for item in raw_run_env
        ):
            run_env_input = {
                str(item[0]): str(item[1]) for item in raw_run_env
            }
        else:
            run_env_input = {}
        record_data_handles = tuple(
            getattr(record, "data_handles", ()) or ()
        )
        try:
            record_data_plan = (
                jobcore.data_plan_from_record(record)
                if record_data_handles
                else None
            )
        except Exception:  # noqa: BLE001 - corrupt frozen plan fails closed
            return None
        if record_data_handles and record_data_plan is None:
            return None
        record_prepared_sandbox = bool(
            getattr(record, "prepared_sandbox", False)
        )
        reconstruct_extra: dict[str, object] = {}
        if record_prepared_sandbox:
            plan_fields = getattr(PlanInput, "__dataclass_fields__", {})
            if "prepared_sandbox" not in plan_fields:
                return None
            reconstruct_extra["prepared_sandbox"] = True
        for overrides in override_variants:
            request = PlanInput(
                principal=record.owner_client_id,
                target=request_target,
                kind=record.kind,
                queue=record.queue,
                environment=getattr(record, "environment", None),
                walltime=walltime,
                overrides=overrides,
                root_mode=record.root_mode,
                home=record.home,
                request_id=record.request_id,
                run_mode=getattr(record, "run_mode", None),
                run_command=(
                    tuple(getattr(record, "run_command", ()) or ())
                    if getattr(record, "run_mode", None) == "headless"
                    else None
                ),
                run_env=(
                    run_env_input
                    if getattr(record, "run_mode", None) == "headless"
                    else None
                ),
                run_cwd=getattr(record, "run_cwd", None),
                workspace_scope=getattr(record, "workspace_scope", None),
                workspace_mode=getattr(record, "workspace_mode", None),
                data_handles=(
                    list(record_data_handles) if record_data_handles else None
                ),
                data_plan=record_data_plan,
                **reconstruct_extra,
            )
            try:
                candidate, _effective_request = self._resolve_plan_for_selector(
                    snapshot, request, mode, resolution
                )
            except Exception:  # noqa: BLE001 - try the next bounded variant
                continue
            if (
                str(candidate.policy_revision) != str(record.policy_revision)
                or candidate.principal != record.owner_client_id
                or candidate.target != record.target
                or candidate.kind != record.kind
                or candidate.queue != record.queue
                or candidate.partition != record.partition
                or candidate.resources != resources
                or candidate.walltime_minutes != record.walltime_minutes
                or candidate.shared != record.shared
                or getattr(candidate, "environment", None)
                != getattr(record, "environment", None)
                or getattr(candidate, "deployment_id", None)
                != getattr(record, "deployment_id", None)
                or getattr(candidate, "recipe_build_revision", None)
                != getattr(record, "recipe_build_revision", None)
                or getattr(candidate, "run_mode", None)
                != getattr(record, "run_mode", None)
                or tuple(getattr(candidate, "run_command", ()) or ())
                != tuple(getattr(record, "run_command", ()) or ())
                or tuple(getattr(candidate, "run_env", ()) or ())
                != tuple(getattr(record, "run_env", ()) or ())
                or getattr(candidate, "run_cwd", None)
                != getattr(record, "run_cwd", None)
                or getattr(candidate, "workspace_scope", None)
                != getattr(record, "workspace_scope", None)
                or getattr(candidate, "workspace_mode", None)
                != getattr(record, "workspace_mode", None)
                or bool(getattr(candidate, "prepared_sandbox", False))
                != bool(getattr(record, "prepared_sandbox", False))
                or getattr(candidate, "workspace_dir", None)
                != getattr(record, "workspace_dir", None)
                or tuple(getattr(candidate, "data_handles", ()) or ())
                != record_data_handles
                or getattr(candidate, "data_plan_digest", None)
                != getattr(record, "data_plan_digest", None)
                or tuple(getattr(candidate, "data_audience", ()) or ())
                != tuple(getattr(record, "data_audience", ()) or ())
                or [
                    dict(item)
                    for item in (getattr(candidate, "data_mounts", ()) or ())
                ]
                != [
                    dict(item)
                    for item in (getattr(record, "data_mounts", ()) or ())
                ]
                or dict(getattr(candidate, "placement_overrides", {}) or {})
                != record_placement
            ):
                continue
            if is_preset_record and (
                getattr(candidate, "selector", None) != stored_alias
                or getattr(candidate, "preset_alias", None) != stored_alias
                or getattr(candidate, "preset_binding_digest", None)
                != stored_binding_digest
                or getattr(candidate, "preset_lock_digest", None)
                != stored_lock_digest
                or tuple(getattr(candidate, "preset_parent_chain", ()) or ())
                != stored_parent_chain
            ):
                continue
            if getattr(record, "environment", None) is not None:
                stored_identity = getattr(record, "deployment_identity", None)
                if isinstance(stored_identity, Mapping) and stored_identity:
                    target_cfg = snapshot.config.targets.get(record.target)
                    target_policy = snapshot.targets.get(record.target)
                    profile = (
                        target_policy.queues.get(candidate.queue)
                        if target_policy is not None
                        and candidate.queue in target_policy.queues
                        else None
                    )
                    if target_cfg is None or profile is None:
                        continue
                    try:
                        current_identity = dict(
                            deployment_identity_for(
                                target_cfg,
                                profile,
                                candidate.environment,
                                root_mode=candidate.root_mode,
                                container_user=candidate.container_user,
                                home_base=candidate.home_base,
                                data_handles=record_data_handles,
                                data_plan_digest=getattr(
                                    record, "data_plan_digest", None
                                ),
                            )
                        )
                    except Exception:  # noqa: BLE001 - fail closed
                        continue
                    if dict(stored_identity) != current_identity:
                        continue
            rebased = dataclasses.replace(
                candidate,
                intent_digest=record.intent_digest,
                plan_digest=record.plan_digest,
            )
            try:
                rendered = slurm_bind_submit_rendering(
                    rebased,
                    managed_job_id=record.job_id,
                    settings_path=record.settings_path,
                )
                slurm_verify_rendered_plan(rebased, rendered)
            except Exception:  # noqa: BLE001 - fail closed, no dispatch
                continue
            expected_digest = (
                "sha256:"
                + hashlib.sha256(rendered.sbatch_script or b"").hexdigest()
            )
            if (
                tuple(record.rendered_sbatch_argv) != rendered.sbatch_argv
                or tuple(record.rendered_srun_argv) != rendered.srun_argv
                or record.rendered_sbatch_script_digest != expected_digest
                or record.rendered_renderer_revision
                != rendered.renderer_revision
            ):
                continue
            return rebased
        return None

    async def _managed_submit_dispatch(self, record: "jobcore.JobRecord") -> str:
        plan = self._find_managed_plan(record)
        if plan is None:
            in_flight = self._managed_dispatch_in_flight(record)
            if not self._managed_record_complete(record):
                if in_flight:
                    raise jobcore.JobError("managed_binding_missing")
                raise jobcore.SchedulerRejected("managed_binding_missing")
            plan = self._reconstruct_managed_plan_from_record(record)
            if plan is None:
                if in_flight:
                    raise jobcore.JobError("managed_plan_unavailable")
                raise jobcore.SchedulerRejected("managed_plan_unavailable")
        return await self._dispatch_managed_submit_plan(record, plan)

    def _managed_dispatch_target_locked(
        self, record: "jobcore.JobRecord", plan
    ) -> TargetConfig:
        """Re-validate the snapshot and frozen binding before dispatch.

        Capability reads are awaitable, so a concurrent ``apply_config`` can
        publish a new snapshot while this dispatch is waiting.  Re-resolve the
        frozen preset identity against the current snapshot and return the
        current target config; callers must invoke the transport immediately
        afterwards without any intervening await.
        """
        snapshot = self._policy_snapshot()
        revision = str(snapshot.revision)
        if (
            str(getattr(plan, "policy_revision", "")) != revision
            or str(getattr(record, "policy_revision", "")) != revision
            or getattr(plan, "target", None) != record.target
            or getattr(plan, "principal", None) != record.owner_client_id
            or getattr(plan, "kind", None) != record.kind
        ):
            raise jobcore.SchedulerRejected("stale_policy")
        target_cfg = self.config.targets.get(record.target)
        if target_cfg is None:
            raise jobcore.SchedulerRejected("not_found")
        if not target_cfg.enabled:
            raise jobcore.SchedulerRejected("target_suspended")
        if self._record_has_preset_identity(record):
            stored_alias = self._record_stored_preset_alias(record)
            if not stored_alias:
                raise jobcore.SchedulerRejected("stale_policy")
            try:
                resolution = self._resolve_alias_selector(
                    snapshot,
                    None,
                    stored_alias,
                    kind=record.kind,
                    mode="submit",
                    operation="submit",
                    principal=record.owner_client_id,
                )
            except Exception as exc:  # noqa: BLE001 - revoked/rebound fails closed
                raise jobcore.SchedulerRejected("stale_policy") from exc
            binding = getattr(resolution, "binding", None)
            expected_binding = getattr(plan, "preset_binding_digest", None)
            expected_lock = getattr(plan, "preset_lock_digest", None)
            expected_chain = tuple(
                getattr(plan, "preset_parent_chain", ()) or ()
            )
            record_chain = tuple(
                getattr(record, "preset_parent_chain", ()) or ()
            )
            if (
                getattr(resolution, "physical_target", None) != record.target
                or binding is None
                or expected_binding
                != getattr(record, "preset_binding_digest", None)
                or expected_lock != getattr(record, "preset_lock_digest", None)
                or expected_chain != record_chain
                or binding.binding_digest != expected_binding
                or binding.lock_digest != expected_lock
                or tuple(binding.parent_chain) != expected_chain
            ):
                raise jobcore.SchedulerRejected("stale_policy")
        elif (
            getattr(plan, "selector", None) is not None
            or getattr(plan, "preset_alias", None) is not None
            or getattr(plan, "preset_binding_digest", None) is not None
        ):
            raise jobcore.SchedulerRejected("stale_policy")
        return target_cfg

    @staticmethod
    def _managed_submit_constraints(plan) -> Mapping[str, Any] | None:
        """Build the helper-compatible constraint payload from an effective plan.

        Mirrors the real helper's constraint contract (account/qos, partition,
        per-node resources and explicit site-default bits) so live helper
        partition/constraint validation runs on every managed submission.
        """
        association = getattr(plan, "association", None)
        resources = getattr(plan, "resources", None)
        node_shape = getattr(plan, "node_shape", None)
        if association is None or resources is None:
            return None
        nodes = strict_int(getattr(resources, "nodes", None))
        if nodes is None or nodes <= 0:
            return None

        def _per_node(attr: str, shape_attr: str) -> int | None:
            total = getattr(resources, attr, None)
            if total is None:
                # node_shape is already a per-node resource vector.
                per_node = getattr(node_shape, shape_attr, None)
                value = strict_int(per_node)
                if value is None or value < 0:
                    return None
                return value
            value = strict_int(total)
            if value is None or value < 0 or value % nodes != 0:
                return None
            return value // nodes

        gpus_per_node = _per_node("gpus", "gpus")
        cpus_per_node = _per_node("cpus", "cpus")
        mem_mib_per_node = _per_node("memory_mib", "memory_mib")
        if (
            gpus_per_node is None
            or cpus_per_node is None
            or mem_mib_per_node is None
        ):
            return None
        use_site_account = getattr(association, "use_site_account", False)
        use_site_qos = getattr(association, "use_site_qos", False)
        if not isinstance(use_site_account, bool) or not isinstance(
            use_site_qos, bool
        ):
            return None
        partition = getattr(plan, "partition", None)
        if not isinstance(partition, str) or not partition:
            return None
        account = None if use_site_account else getattr(association, "account", None)
        qos = None if use_site_qos else getattr(association, "qos", None)
        time_minutes = strict_int(getattr(plan, "walltime_minutes", None))
        if time_minutes is None:
            return None
        placement = plan_placement_constraints(plan)
        return {
            "account": account,
            "partition": partition,
            "qos": qos,
            "time_minutes": time_minutes,
            "nodes": nodes,
            "gpus_per_node": gpus_per_node,
            "cpus_per_node": cpus_per_node,
            "mem_mib_per_node": mem_mib_per_node,
            "use_site_account": use_site_account,
            "use_site_qos": use_site_qos,
            "constraint": placement["constraint"],
            "exclude": placement["exclude"],
            "nodelist": placement["nodelist"],
            "srun_constraint": placement["srun_constraint"],
        }

    @staticmethod
    def _bind_transport_call(
        func: Any,
        args: tuple[Any, ...],
        candidate_kwargs: tuple[Mapping[str, Any], ...],
    ) -> dict[str, Any] | None:
        """Select the first keyword candidate that binds without invoking it."""
        try:
            signature = inspect.signature(func)
        except (TypeError, ValueError):
            return None
        for kwargs in candidate_kwargs:
            try:
                signature.bind(*args, **kwargs)
            except TypeError:
                continue
            return dict(kwargs)
        return None

    async def _dispatch_managed_submit_plan(
        self, record: "jobcore.JobRecord", plan
    ) -> str:
        if not self._managed_record_complete(record):
            raise jobcore.SchedulerRejected("managed_binding_missing")
        if str(getattr(plan, "policy_revision", "")) != str(
            self._policy_snapshot().revision
        ):
            raise jobcore.SchedulerRejected("stale_policy")
        try:
            await self._require_environment_support(record.target, plan)
            await self._require_placement_capability(record.target, plan)
            if self._settings_require_build_manifest_v2(record.settings):
                await self._require_build_manifest_support(
                    record.target, plan
                )
            await self._require_derived_clean_capability(record.target, plan)
            if tuple(getattr(plan, "data_handles", ()) or ()) or tuple(
                getattr(record, "data_handles", ()) or ()
            ):
                try:
                    await self._require_data_mount_capability(record.target)
                except DataAccessError as exc:
                    raise jobcore.SchedulerRejected(exc.code) from exc
        except PolicyError as exc:
            raise jobcore.SchedulerRejected("operator_action_required") from exc
        try:
            await self._require_stdout_stderr_capability(record.target)
            if (
                getattr(record, "run_mode", None) == "headless"
                or getattr(record, "workspace_scope", None) is not None
                or "COMPUTEMCP_WORKSPACE_DIR" in (record.settings or {})
            ):
                await self._require_headless_workspace_capability(record.target)
        except PolicyError as exc:
            raise jobcore.SchedulerRejected("operator_action_required") from exc
        # Re-check after every awaitable capability read and keep the path to
        # the transport call synchronous so a reload cannot interleave here.
        target_cfg = self._managed_dispatch_target_locked(record, plan)
        try:
            rendered = slurm_bind_submit_rendering(
                plan,
                managed_job_id=record.job_id,
                settings_path=record.settings_path,
            )
            slurm_verify_rendered_plan(plan, rendered)
        except Exception as exc:  # noqa: BLE001 - fail closed
            raise jobcore.SchedulerRejected("managed_plan_unavailable") from exc
        expected_digest = (
            "sha256:"
            + hashlib.sha256(rendered.sbatch_script or b"").hexdigest()
        )
        if (
            tuple(record.rendered_sbatch_argv) != rendered.sbatch_argv
            or tuple(record.rendered_srun_argv) != rendered.srun_argv
            or record.rendered_sbatch_script_digest != expected_digest
            or record.rendered_renderer_revision != rendered.renderer_revision
        ):
            raise jobcore.SchedulerRejected("managed_binding_mismatch")
        timeout_s = self._managed_timeout_seconds(target_cfg)
        expected_cluster = jobcore.target_config_cluster_id(target_cfg)
        if isinstance(expected_cluster, str):
            expected_cluster = expected_cluster.strip() or None
        else:
            expected_cluster = None
        transport = self._slurm_transport()
        request_id = "submit-" + uuid.uuid4().hex
        try:
            submit_plan = getattr(transport, "submit_plan", None)
            data_mounts_payload = gd.submit_data_mounts_payload(plan, record)
            if callable(submit_plan):
                common = {
                    "managed_job_id": record.job_id,
                    "request_id": request_id,
                }
                candidates: list[dict[str, Any]] = []
                if data_mounts_payload is not None:
                    candidates.extend(
                        [
                            {
                                **common,
                                "rendered": rendered,
                                "settings": record.settings,
                                "settings_path": record.settings_path,
                                "timeout_s": timeout_s,
                                "cluster": expected_cluster,
                                "data_mounts": data_mounts_payload,
                                "timeout": float(timeout_s) + 10.0,
                            },
                            {
                                **common,
                                "rendered": rendered,
                                "settings": record.settings,
                                "settings_path": record.settings_path,
                                "timeout_s": timeout_s,
                                "data_mounts": data_mounts_payload,
                                "timeout": float(timeout_s) + 10.0,
                            },
                        ]
                    )
                candidates.extend(
                    [
                        {
                            **common,
                            "rendered": rendered,
                            "settings": record.settings,
                            "settings_path": record.settings_path,
                            "timeout_s": timeout_s,
                            "cluster": expected_cluster,
                            "timeout": float(timeout_s) + 10.0,
                        },
                        {
                            **common,
                            "rendered": rendered,
                            "settings": record.settings,
                            "settings_path": record.settings_path,
                            "timeout_s": timeout_s,
                            "timeout": float(timeout_s) + 10.0,
                        },
                        common,
                    ]
                )
                call_kwargs = self._bind_transport_call(
                    submit_plan,
                    (target_cfg, plan),
                    tuple(candidates),
                )
                if call_kwargs is None:
                    raise jobcore.SchedulerRejected("unsupported")
                if (
                    data_mounts_payload is not None
                    and "data_mounts" not in call_kwargs
                ):
                    raise jobcore.SchedulerRejected("data_capability_missing")
                outcome = submit_plan(
                    target_cfg, plan, **call_kwargs
                )
            else:
                lifecycle = getattr(transport, "lifecycle", None)
                if not callable(lifecycle):
                    raise jobcore.SchedulerRejected("unsupported")
                from .bundle import LifecycleRequest

                outcome = lifecycle(
                    target_cfg,
                    LifecycleRequest(
                        request_id=request_id,
                        op="SUBMIT",
                        plan_digest=plan.plan_digest,
                        managed_job_id=record.job_id,
                        scheduler_id=None,
                        rounded_walltime_minutes=int(plan.walltime_minutes),
                        sbatch_argv=tuple(rendered.sbatch_argv),
                        sbatch_script=rendered.sbatch_script or b"",
                        renderer_revision=rendered.renderer_revision,
                        constraints=self._managed_submit_constraints(plan),
                        settings=record.settings,
                        settings_path=record.settings_path,
                        timeout_s=timeout_s,
                        partition=getattr(plan, "partition", None),
                        cluster=expected_cluster,
                        data_mounts=data_mounts_payload,
                    ),
                    timeout=float(timeout_s) + 10.0,
                )
            if inspect.isawaitable(outcome):
                outcome = await outcome
        except jobcore.SchedulerRejected:
            raise
        except Exception as exc:  # noqa: BLE001 - classify as ambiguous outcome
            raise RuntimeError(
                f"managed submit transport error: {type(exc).__name__}"
            ) from exc
        status = str(getattr(outcome, "status", "") or "")
        code = str(getattr(outcome, "code", "") or "")
        failure_diagnostics = self._outcome_failure_diagnostics(outcome)
        if status == "ok":
            sid, returned_cluster = self._submit_allocation_from_outcome(
                outcome
            )
            if sid is not None:
                expected_cluster = jobcore.target_config_cluster_id(target_cfg)
                if (
                    isinstance(expected_cluster, str)
                    and expected_cluster.strip()
                    and returned_cluster is not None
                    and returned_cluster != expected_cluster.strip()
                ):
                    # The scheduler accepted the job on a cluster that the
                    # configured binding cannot address later.  Cancel only
                    # when the helper proves it succeeded; otherwise persist
                    # the accepted binding as an uncertain charged record so
                    # reconciliation never loses a live job.
                    cancel_ok = await self._cancel_mismatched_submission(
                        target_cfg,
                        record,
                        sid,
                        returned_cluster,
                    )
                    if cancel_ok:
                        raise jobcore.SchedulerRejected(
                            "cluster_mismatch",
                            failure_diagnostics=failure_diagnostics,
                        )
                    return f"{sid};{returned_cluster}"
                if returned_cluster is not None:
                    return f"{sid};{returned_cluster}"
                return sid
            raise RuntimeError("managed submit acknowledgment malformed")
        if status == "inconclusive" and code == "cluster_mismatch":
            # Real helpers report a mismatched sbatch ack as inconclusive with
            # the parsed allocation id/cluster (and optionally the outcome of
            # their own safe cancel attempt).  Use every returned binding to
            # either prove cancellation and reject, or retain the accepted job
            # as an uncertain charged record for reconciliation.
            sid, returned_cluster = self._submit_allocation_from_outcome(
                outcome
            )
            if sid is not None and returned_cluster is not None:
                cancel_proven = self._submit_outcome_cancel_proven(outcome, sid)
                if not cancel_proven:
                    cancel_proven = await self._cancel_mismatched_submission(
                        target_cfg,
                        record,
                        sid,
                        returned_cluster,
                    )
                if cancel_proven:
                    raise jobcore.SchedulerRejected(
                        "cluster_mismatch",
                        failure_diagnostics=failure_diagnostics,
                    )
                return f"{sid};{returned_cluster}"
            raise jobcore.SchedulerUncertain(
                "cluster_mismatch",
                "helper reported cluster_mismatch without a usable allocation binding",
            )
        if status in ("rejected", "unsupported"):
            raise jobcore.SchedulerRejected(
                code or status,
                failure_diagnostics=failure_diagnostics,
            )
        raise RuntimeError(
            f"managed submit {status}: {code}".strip()
        )

    @staticmethod
    def _outcome_failure_diagnostics(outcome: object) -> tuple[str, ...]:
        """Bounded raw helper diagnostics carried by a rejected submit outcome."""
        records = getattr(outcome, "records", ()) or ()
        lines: list[str] = []
        for item in records:
            if not isinstance(item, Mapping):
                continue
            diagnostics = item.get("diagnostics")
            if not isinstance(diagnostics, (list, tuple)):
                continue
            for line in diagnostics:
                if not isinstance(line, str):
                    continue
                lines.append(line)
                if len(lines) >= jobcore.FAILURE_DIAGNOSTICS_MAX_LINES:
                    return tuple(lines)
        return tuple(lines)

    @staticmethod
    def _submit_allocation_from_outcome(
        outcome: object,
    ) -> tuple[str | None, str | None]:
        """Extract a validated numeric scheduler id and cluster from a response."""
        def _parse(record: Mapping[str, Any]) -> tuple[str, str | None] | None:
            sid_raw = record.get("scheduler_id")
            if sid_raw is None:
                sid_raw = record.get("slurm_job_id")
            if sid_raw is None:
                sid_raw = record.get("allocation_id")
            if sid_raw is None:
                sid_raw = record.get("job_id")
            if isinstance(sid_raw, bool):
                return None
            if isinstance(sid_raw, int):
                sid = str(sid_raw)
            elif isinstance(sid_raw, str):
                sid = sid_raw.strip()
            else:
                return None
            if not sid.isdigit():
                return None
            cluster_raw = record.get("cluster")
            if cluster_raw is None:
                cluster_raw = record.get("cluster_id")
            cluster = (
                cluster_raw.strip()
                if isinstance(cluster_raw, str) and cluster_raw.strip()
                else None
            )
            return sid, cluster

        records = getattr(outcome, "records", ()) or ()
        fallback: tuple[str | None, str | None] = (None, None)
        for record in records:
            if not isinstance(record, Mapping):
                continue
            parsed = _parse(record)
            if parsed is None:
                continue
            sid, cluster = parsed
            if cluster is not None:
                return sid, cluster
            if fallback[0] is None:
                fallback = (sid, None)
        if fallback[0] is not None:
            return fallback
        # Some injected transports place the fields directly on the outcome.
        top = getattr(outcome, "scheduler_id", None)
        if top is None:
            top = getattr(outcome, "slurm_job_id", None)
        if isinstance(top, bool):
            top = None
        if isinstance(top, int):
            sid = str(top)
        elif isinstance(top, str):
            sid = top.strip()
        else:
            sid = ""
        cluster_raw = getattr(outcome, "cluster", None)
        if cluster_raw is None:
            cluster_raw = getattr(outcome, "cluster_id", None)
        cluster = (
            cluster_raw.strip()
            if isinstance(cluster_raw, str) and cluster_raw.strip()
            else None
        )
        if sid.isdigit():
            return sid, cluster
        return None, None

    @staticmethod
    def _submit_outcome_cancel_proven(
        outcome: object, scheduler_id: str | None = None
    ) -> bool:
        """Whether a response explicitly proves a safe authoritative cancel.

        Generic ``status=ok`` / ``code=cancel_requested`` / a helper CANCEL
        row with ``cancel_requested=True`` only means scancel was accepted; it
        is not terminal proof and never releases the charge.  An explicit
        ``cancel_unproven is False`` together with proof fields bound to the
        accepted scheduler id is required.
        """
        if not isinstance(scheduler_id, str) or not scheduler_id.strip():
            return False
        for warning in getattr(outcome, "warnings", ()) or ():
            lowered_warning = str(warning).lower()
            if "cancel" in lowered_warning and any(
                marker in lowered_warning
                for marker in ("unavailable", "fail", "reject", "timeout", "unproven")
            ):
                return False
        allowed_proof = ("ok", "success", "cancel_requested", "cancelled", "already_terminal")
        proven = False
        for record in getattr(outcome, "records", ()) or ():
            if not isinstance(record, Mapping):
                continue
            if (
                record.get("cancel_ok") is False
                or record.get("cancel_proven") is False
                or record.get("cancel_unproven") is True
                or record.get("cancel_unavailable") is True
                or record.get("cancel_rejected") is True
            ):
                return False
            # Explicit authoritative proof only; missing or generic fields
            # (including the real helper CANCEL response) stay unproven.
            if record.get("cancel_unproven") is not False:
                continue
            if record.get("cancel_requested") is False:
                return False
            record_sid = record.get("scheduler_id")
            if record_sid is None:
                record_sid = record.get("slurm_job_id")
            if (
                record_sid is None
                or isinstance(record_sid, bool)
                or str(record_sid).strip() != scheduler_id.strip()
            ):
                continue
            status = record.get("cancel_status")
            code = record.get("cancel_code")
            status_ok = False
            code_ok = False
            if isinstance(status, str) and status.strip():
                lowered = status.strip().lower()
                if lowered not in allowed_proof:
                    return False
                status_ok = True
            if isinstance(code, str) and code.strip():
                lowered_code = code.strip().lower()
                if lowered_code not in allowed_proof:
                    return False
                code_ok = True
            if (
                record.get("cancel_requested") is True
                or status_ok
                or code_ok
            ):
                proven = True
        return proven

    async def _cancel_mismatched_submission(
        self,
        target_cfg: TargetConfig,
        record: "jobcore.JobRecord",
        scheduler_id: str,
        cluster: str,
    ) -> bool:
        """Attempt cleanup when sbatch returned an unexpected cluster.

        Returns True only when the scheduler cancellation is proven successful.
        Any unavailable, rejected, timed-out or ambiguous result returns False
        so the caller retains the accepted scheduler binding and charge.
        """
        transport = self._slurm_transport()
        request_id = "cancel-mismatch-" + uuid.uuid4().hex
        _cancel_timeout_s, cancel_deadline = self._managed_lifecycle_timeouts(
            target_cfg
        )
        kwargs: dict[str, Any] = {
            "request_id": request_id,
            "managed_job_id": record.job_id,
            "scheduler_id": scheduler_id,
            "plan_digest": record.plan_digest,
            "partition": record.partition,
            "cluster": cluster,
            "site_user": (
                target_cfg.user if isinstance(target_cfg.user, str) else None
            ),
            "timeout": cancel_deadline,
        }
        try:
            cancel = getattr(transport, "cancel_job", None)
            if callable(cancel):
                try:
                    outcome = cancel(target_cfg, **kwargs)
                except TypeError:
                    fallback = {
                        key: value
                        for key, value in kwargs.items()
                        if value is not None
                    }
                    outcome = cancel(target_cfg, **fallback)
            else:
                lifecycle = getattr(transport, "lifecycle", None)
                if not callable(lifecycle):
                    return False
                from .bundle import LifecycleRequest

                outcome = lifecycle(
                    target_cfg,
                    LifecycleRequest(
                        request_id=request_id,
                        op="CANCEL",
                        managed_job_id=record.job_id,
                        scheduler_id=scheduler_id,
                        plan_digest=record.plan_digest,
                        partition=record.partition,
                        cluster=cluster,
                        site_user=kwargs["site_user"],
                    ),
                    timeout=kwargs["timeout"],
                )
            if inspect.isawaitable(outcome):
                outcome = await outcome
            status = str(getattr(outcome, "status", "") or "")
            code = str(getattr(outcome, "code", "") or "")
            if status != "ok" or not self._submit_outcome_cancel_proven(
                outcome, scheduler_id
            ):
                log.warning(
                    "job %s: mismatch cleanup cancel unproven status=%s code=%s",
                    record.job_id,
                    status,
                    code,
                )
                return False
            return True
        except Exception as exc:  # noqa: BLE001 - unproven cancel keeps charge
            log.warning(
                "job %s: mismatch cleanup cancel failed: %s",
                record.job_id,
                type(exc).__name__,
            )
            return False

    async def _managed_attach_dispatch(
        self, record: "jobcore.JobRecord"
    ) -> Mapping[str, Any] | None:
        if getattr(record, "run_mode", None) == "headless":
            return None
        if not self._managed_record_complete(record):
            log.debug(
                "job %s: refusing managed attach without a complete binding",
                record.job_id,
            )
            return None
        target_cfg = self.config.targets.get(record.target)
        if target_cfg is None or not record.slurm_job_id:
            return None
        if self._route_cluster_mismatch(record, target_cfg):
            log.debug(
                "job %s: refusing managed attach: cluster_mismatch",
                record.job_id,
            )
            return None
        try:
            await self._require_stdout_stderr_capability(record.target)
        except PolicyError:
            return None
        transport = self._slurm_transport()
        timeout_s = self._managed_timeout_seconds(target_cfg)
        request_id = "attach-" + uuid.uuid4().hex
        try:
            attach = getattr(transport, "attach_job", None)
            if callable(attach):
                try:
                    outcome = attach(
                        target_cfg,
                        request_id=request_id,
                        managed_job_id=record.job_id,
                        scheduler_id=record.slurm_job_id,
                        plan_digest=record.plan_digest,
                        settings=record.settings,
                        settings_path=record.settings_path,
                        timeout_s=timeout_s,
                        timeout=float(timeout_s) + 10.0,
                    )
                except TypeError:
                    outcome = attach(
                        target_cfg,
                        request_id=request_id,
                        managed_job_id=record.job_id,
                        scheduler_id=record.slurm_job_id,
                        plan_digest=record.plan_digest,
                        settings=record.settings,
                        settings_path=record.settings_path,
                    )
            else:
                lifecycle = getattr(transport, "lifecycle", None)
                if not callable(lifecycle):
                    return None
                from .bundle import LifecycleRequest

                outcome = lifecycle(
                    target_cfg,
                    LifecycleRequest(
                        request_id=request_id,
                        op="ATTACH",
                        plan_digest=record.plan_digest,
                        managed_job_id=record.job_id,
                        scheduler_id=record.slurm_job_id,
                        settings=record.settings,
                        settings_path=record.settings_path,
                        timeout_s=timeout_s,
                    ),
                    timeout=float(timeout_s) + 10.0,
                )
            if inspect.isawaitable(outcome):
                outcome = await outcome
        except Exception as exc:  # noqa: BLE001 - fail closed, keep state/charge
            log.debug(
                "job %s: managed attach transport failed: %s",
                record.job_id,
                type(exc).__name__,
            )
            return None
        if str(getattr(outcome, "status", "")) != "ok":
            log.debug(
                "job %s: managed attach unavailable: %s",
                record.job_id,
                getattr(outcome, "code", ""),
            )
            return None
        records = getattr(outcome, "records", ()) or ()
        first = records[0] if records else None
        if not isinstance(first, Mapping):
            return None
        endpoint = first.get("relay_endpoint")
        if not isinstance(endpoint, str) or not re.match(
            r"^127\.0\.0\.1:[0-9]{1,5}$", endpoint
        ):
            return None
        port = int(endpoint.rsplit(":", 1)[1])
        if not 1 <= port <= 65535:
            return None
        node = first.get("node")
        if not isinstance(node, str) or not re.match(
            r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$", node
        ):
            return None
        payload: dict[str, Any] = {
            "node": node,
            "relay_endpoint": endpoint,
            "generation": record.generation + 1,
            "slurm_job_id": record.slurm_job_id,
        }
        container_endpoint = first.get("container_endpoint")
        if isinstance(container_endpoint, str) and re.match(
            r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}:[0-9]{1,5}$",
            container_endpoint,
        ):
            payload["container_endpoint"] = container_endpoint
        return payload

    async def _managed_detach_dispatch(
        self, record: "jobcore.JobRecord"
    ) -> bool:
        if getattr(record, "run_mode", None) == "headless":
            return True
        if not self._managed_record_complete(record):
            return False
        target_cfg = self.config.targets.get(record.target)
        if target_cfg is None:
            return False
        transport = self._slurm_transport()
        timeout_s = self._managed_timeout_seconds(target_cfg)
        request_id = "detach-" + uuid.uuid4().hex
        try:
            detach = getattr(transport, "detach_job", None)
            if callable(detach):
                try:
                    outcome = detach(
                        target_cfg,
                        request_id=request_id,
                        managed_job_id=record.job_id,
                        plan_digest=record.plan_digest,
                        scheduler_id=record.slurm_job_id,
                        settings=record.settings,
                        settings_path=record.settings_path,
                        timeout_s=timeout_s,
                        timeout=float(timeout_s) + 10.0,
                    )
                except TypeError:
                    outcome = detach(
                        target_cfg,
                        request_id=request_id,
                        managed_job_id=record.job_id,
                        plan_digest=record.plan_digest,
                        scheduler_id=record.slurm_job_id,
                        settings=record.settings,
                        settings_path=record.settings_path,
                    )
            else:
                lifecycle = getattr(transport, "lifecycle", None)
                if not callable(lifecycle):
                    return False
                from .bundle import LifecycleRequest

                outcome = lifecycle(
                    target_cfg,
                    LifecycleRequest(
                        request_id=request_id,
                        op="DETACH",
                        plan_digest=record.plan_digest,
                        managed_job_id=record.job_id,
                        scheduler_id=record.slurm_job_id,
                        settings=record.settings,
                        settings_path=record.settings_path,
                        timeout_s=timeout_s,
                    ),
                    timeout=float(timeout_s) + 10.0,
                )
            if inspect.isawaitable(outcome):
                outcome = await outcome
        except Exception as exc:  # noqa: BLE001 - surface real helper error
            raise jobcore.JobError(
                f"managed detach transport failed: {type(exc).__name__}"
            ) from exc
        if str(getattr(outcome, "status", "")) != "ok":
            raise self._managed_outcome_error(
                "detach", record.target, outcome
            )
        return True

    @staticmethod
    def _helper_supports(helper: Mapping[str, Any], key: str) -> bool:
        """Require an available helper explicitly advertising *key* as True."""
        return helper.get("available") is True and helper.get(key) is True

    @classmethod
    def _managed_binding_helper_supported(
        cls, helper: Mapping[str, Any]
    ) -> bool:
        """Whether a helper snapshot advertises the binding scheme and parsers."""
        return cls._helper_supports(helper, "job_name_binding_v1") and bool(
            cls._binding_parser_versions(helper)
        )

    async def _managed_binding_capability(self, target_cfg: TargetConfig) -> bool:
        """Whether the deployed helper advertises the job-name binding scheme."""
        helper = await self._transport_capability_dict(target_cfg)
        return self._managed_binding_helper_supported(helper)

    @staticmethod
    def _binding_parser_versions(helper: Mapping[str, Any]) -> frozenset[str]:
        """Advertised binding parser versions; malformed/missing yields empty."""
        parser_versions = helper.get("parser_versions")
        if not isinstance(parser_versions, Mapping) or not parser_versions:
            return frozenset()
        versions: list[str] = []
        for key in ("squeue_binding", "sacct_binding"):
            value = parser_versions.get(key)
            if not isinstance(value, str) or not value.strip():
                return frozenset()
            versions.append(value)
        return frozenset(versions)

    def _managed_expectation(
        self,
        record: "jobcore.JobRecord",
        target_cfg: TargetConfig | None = None,
    ) -> jobcore.ManagedBindingExpectation:
        if target_cfg is None:
            target_cfg = self.config.targets.get(record.target)
        if target_cfg is None:
            raise jobcore.ManagedBindingError(
                "target_mismatch", "record target is not configured"
            )
        route_cluster = jobcore.target_config_cluster_id(target_cfg)
        # The route's policy cluster is bound separately from TargetConfig;
        # expose it to the shared expectation so a frozen record cluster that
        # disagrees with the route fails closed (and crash recovery learns the
        # route cluster when the record has none yet).
        scope = type(
            "_BindingTargetScope",
            (),
            {
                "name": target_cfg.name,
                "cluster_id": route_cluster,
                "user": getattr(target_cfg, "user", None),
            },
        )()
        return jobcore.managed_binding_expectation(
            record, target_config=scope
        )

    def _verify_binding_evidence(
        self,
        record: "jobcore.JobRecord",
        records: Any,
        *,
        target_cfg: TargetConfig | None = None,
    ) -> jobcore.ManagedBindingEvidence | None:
        """Verify helper rows with the shared jobs.py binding verifier."""
        try:
            expectation = self._managed_expectation(record, target_cfg)
        except jobcore.ManagedBindingError:
            return None
        return jobcore.verify_managed_binding_records(
            expectation, list(records or ())
        )

    def _verify_managed_observe_rows(
        self,
        record: "jobcore.JobRecord",
        expectation: jobcore.ManagedBindingExpectation,
        records: Any,
        *,
        require_terminal_accounting: bool = True,
    ) -> tuple[jobcore.ManagedBindingEvidence | None, str | None]:
        """Shared verifier plus terminal accounting-evidence bounds.

        Returns ``(evidence, None)`` or ``(None, failure_code)``.  For any
        definitive terminal row the evidence must be sacct-sourced and the
        submit/order/interval accounting evidence must also match the durable
        record (stale, recycled or squeue-only terminal rows stay unknown and
        retain the charge).
        """
        row_list = list(records or ())
        evidence = jobcore.verify_managed_binding_records(
            expectation, row_list
        )
        if evidence is None:
            return None, ("binding_mismatch" if row_list else "binding_not_found")
        if (
            require_terminal_accounting
            and jobcore.scheduler_state_is_terminal(evidence.normalized_state)
        ):
            matching = [
                row
                for row in row_list
                if isinstance(row, Mapping)
                and jobcore.verify_managed_binding_row(expectation, row)
                == evidence
            ]
            if len(matching) != 1 or not jobcore.accounting_evidence_matches(
                record,
                evidence,
                matching[0],
                expected=expectation,
            ):
                return None, "accounting_unavailable"
        return evidence, None

    @staticmethod
    def _lifecycle_binding_fields(
        expectation: jobcore.ManagedBindingExpectation,
    ) -> dict[str, Any]:
        fields: dict[str, Any] = {
            "managed_job_id": expectation.managed_job_id,
            "partition": expectation.partition,
            "site_user": expectation.site_user,
        }
        if expectation.cluster is not None:
            fields["cluster"] = expectation.cluster
        return fields

    @staticmethod
    def _accounting_lookback_fields(
        target_cfg: TargetConfig,
    ) -> dict[str, Any]:
        """Return the additive binding-recovery lookback field when widened.

        The default one-day query is omitted from the wire payload so the
        protocol-1 observe shape stays unchanged.  A widened window requires
        the deployed helper's matching schema; the durable canonical JobName
        token needs no special accounting-store flag.
        """
        slurm = getattr(target_cfg, "slurm", None)
        inspect_policy = getattr(slurm, "inspect", None)
        value = getattr(
            inspect_policy,
            "accounting_lookback_seconds",
            DEFAULT_ACCOUNTING_LOOKBACK_SECONDS,
        )
        if (
            isinstance(value, bool)
            or not isinstance(value, int)
            or value == DEFAULT_ACCOUNTING_LOOKBACK_SECONDS
        ):
            return {}
        return {"accounting_lookback_seconds": value}

    async def _managed_recover_binding(
        self, record: "jobcore.JobRecord"
    ) -> str | None:
        """Recover a lost scheduler id by the persisted managed binding.

        Uses the typed helper's user-scoped squeue/sacct binding templates over
        the existing route/mux session (no second login).  The full charge is
        retained by the caller when this returns ``None``; ambiguity or missing
        evidence never guesses and never triggers a submission.
        """
        if not self._managed_record_complete(record):
            return None
        if record.slurm_job_id or record.state == jobcore.TERMINAL:
            return None
        if not isinstance(record.partition, str) or not record.partition:
            return None
        if record.queue is not None and (
            not isinstance(record.queue, str) or not record.queue
        ):
            return None
        if record.settings.get("COMPUTEMCP_JOB_ID") != record.job_id:
            return None
        if record.settings.get("COMPUTEMCP_SYSTEM") != record.target:
            return None
        target_cfg = self.config.targets.get(record.target)
        if target_cfg is None or not self._is_multijob(target_cfg):
            return None
        try:
            expectation = self._managed_expectation(record, target_cfg)
        except jobcore.ManagedBindingError:
            return None
        helper = await self._transport_capability_dict(target_cfg)
        if not self._managed_binding_helper_supported(helper):
            return None
        expected_parsers = self._binding_parser_versions(helper)
        transport = self._slurm_transport()
        request_id = "observe-binding-" + uuid.uuid4().hex
        fields = self._lifecycle_binding_fields(expectation)
        fields.update(self._accounting_lookback_fields(target_cfg))
        _observe_timeout_s, observe_deadline = self._managed_lifecycle_timeouts(
            target_cfg
        )
        try:
            observe = getattr(transport, "observe_job", None)
            if callable(observe):
                try:
                    outcome = observe(
                        target_cfg,
                        request_id=request_id,
                        scheduler_id=None,
                        plan_digest=record.plan_digest,
                        timeout=observe_deadline,
                        **fields,
                    )
                except TypeError:
                    try:
                        outcome = observe(
                            target_cfg,
                            request_id=request_id,
                            scheduler_id=None,
                            plan_digest=record.plan_digest,
                            **fields,
                        )
                    except TypeError:
                        return None
            else:
                lifecycle = getattr(transport, "lifecycle", None)
                if not callable(lifecycle):
                    return None
                from .bundle import LifecycleRequest

                outcome = lifecycle(
                    target_cfg,
                    LifecycleRequest(
                        request_id=request_id,
                        op="OBSERVE",
                        plan_digest=record.plan_digest,
                        scheduler_id=None,
                        **fields,
                    ),
                    timeout=observe_deadline,
                )
            if inspect.isawaitable(outcome):
                outcome = await outcome
        except Exception:  # noqa: BLE001 - fail closed, keep charge
            return None
        if str(getattr(outcome, "status", "")) != "ok":
            return None
        parser_version = str(
            getattr(outcome, "parser_version", "") or ""
        )
        if parser_version not in expected_parsers:
            return None
        if not record.slurm_job_id:
            # Recovery binds a previously unknown scheduler id; accounting
            # bounds still apply to a terminal sacct row.
            pass
        evidence, _failure = self._verify_managed_observe_rows(
            record,
            expectation,
            getattr(outcome, "records", ()) or (),
        )
        return evidence.scheduler_id if evidence is not None else None

    async def _managed_observe_dispatch(
        self, record: "jobcore.JobRecord"
    ) -> jobcore.SchedulerObservation:
        target_cfg = self.config.targets.get(record.target)
        if target_cfg is None:
            return jobcore.SchedulerObservation(
                status="unavailable", code="target_mismatch"
            )
        try:
            expectation = self._managed_expectation(record, target_cfg)
        except jobcore.ManagedBindingError as exc:
            return jobcore.SchedulerObservation(
                status="inconclusive", code=exc.code or "binding_mismatch"
            )
        if (
            expectation.scheduler_id is None
            or not isinstance(record.slurm_job_id, str)
            or not record.slurm_job_id
        ):
            return jobcore.SchedulerObservation(
                status="inconclusive", code="invalid_scheduler_id"
            )
        if self.slurm_transport is None and self._route_only_slurm_target(
            target_cfg
        ):
            runtime = self.runtimes.get(record.target)
            if runtime is None or not self._target_connected_live(
                target_cfg, runtime
            ):
                return jobcore.SchedulerObservation(
                    status="unavailable", code="route_not_connected"
                )
        helper = await self._transport_capability_dict(target_cfg)
        if not self._managed_binding_helper_supported(helper):
            return jobcore.SchedulerObservation(
                status="unavailable", code="unsupported_capability"
            )
        if not self._managed_record_complete(record):
            return jobcore.SchedulerObservation(
                state=None, status="inconclusive", code="incomplete_binding"
            )
        expected_parsers = self._binding_parser_versions(helper)
        transport = self._slurm_transport()
        request_id = "observe-" + uuid.uuid4().hex
        fields = self._lifecycle_binding_fields(expectation)
        _observe_timeout_s, observe_deadline = self._managed_lifecycle_timeouts(
            target_cfg
        )
        try:
            observe = getattr(transport, "observe_job", None)
            if callable(observe):
                try:
                    outcome = observe(
                        target_cfg,
                        request_id=request_id,
                        scheduler_id=record.slurm_job_id,
                        plan_digest=record.plan_digest,
                        timeout=observe_deadline,
                        **fields,
                    )
                except TypeError:
                    try:
                        outcome = observe(
                            target_cfg,
                            request_id=request_id,
                            scheduler_id=record.slurm_job_id,
                            plan_digest=record.plan_digest,
                            **fields,
                        )
                    except TypeError:
                        return jobcore.SchedulerObservation(
                            status="unavailable",
                            code="unsupported_capability",
                        )
            else:
                lifecycle = getattr(transport, "lifecycle", None)
                if not callable(lifecycle):
                    return jobcore.SchedulerObservation(
                        status="unavailable", code="transport_unavailable"
                    )
                from .bundle import LifecycleRequest

                outcome = lifecycle(
                    target_cfg,
                    LifecycleRequest(
                        request_id=request_id,
                        op="OBSERVE",
                        plan_digest=record.plan_digest,
                        scheduler_id=record.slurm_job_id,
                        **fields,
                    ),
                    timeout=observe_deadline,
                )
            if inspect.isawaitable(outcome):
                outcome = await outcome
        except Exception as exc:  # noqa: BLE001 - fail closed, keep charge
            detail = _bounded_exception_detail(
                exc,
                secrets=(
                    record.correlation_token or "",
                    record.scheduler_binding or "",
                ),
            )
            log.warning(
                "job %s: scheduler observation failed: %s%s",
                record.job_id,
                type(exc).__name__,
                f": {detail}" if detail else "",
            )
            return jobcore.SchedulerObservation(
                status="unavailable", code="scheduler_unavailable"
            )
        status = str(getattr(outcome, "status", "") or "")
        code = str(getattr(outcome, "code", "") or "")
        if status != "ok":
            return jobcore.SchedulerObservation(
                state=None,
                status=status or "unavailable",
                code=code or status or "unavailable",
            )
        parser_version = str(
            getattr(outcome, "parser_version", "") or ""
        )
        if parser_version not in expected_parsers:
            return jobcore.SchedulerObservation(
                state=None,
                status="unavailable",
                code="unsupported_capability",
            )
        records = getattr(outcome, "records", ()) or ()
        evidence, failure_code = self._verify_managed_observe_rows(
            record, expectation, records
        )
        if evidence is None:
            status = (
                "unavailable"
                if failure_code == "accounting_unavailable"
                else "inconclusive"
            )
            return jobcore.SchedulerObservation(
                state=None,
                status=status,
                code=failure_code or "binding_mismatch",
            )
        state = evidence.normalized_state
        if not state:
            return jobcore.SchedulerObservation(
                state=None, status="inconclusive", code="invalid_state"
            )
        return jobcore.SchedulerObservation(state=state, status="ok")

    async def _managed_cancel_dispatch(self, record: "jobcore.JobRecord") -> None:
        transport = self._slurm_transport()
        target_cfg = self.config.targets.get(record.target)
        if target_cfg is None:
            raise jobcore.JobError("cancel target is not configured")
        try:
            expectation = self._managed_expectation(record, target_cfg)
        except jobcore.ManagedBindingError as exc:
            raise jobcore.JobError(
                f"cancel refused: {exc.code or 'binding_mismatch'}"
            ) from exc
        if (
            expectation.scheduler_id is None
            or not isinstance(record.slurm_job_id, str)
            or not record.slurm_job_id
        ):
            raise jobcore.JobError("cancel refused: invalid_scheduler_id")
        if self.slurm_transport is None and self._route_only_slurm_target(
            target_cfg
        ):
            runtime = self.runtimes.get(record.target)
            if runtime is None or not self._target_connected_live(
                target_cfg, runtime
            ):
                raise PolicyError(
                    "route_not_connected",
                    f"target {record.target!r}: route is not connected; run "
                    f"'target-open {record.target}' first",
                )
        if not await self._managed_binding_capability(target_cfg):
            raise jobcore.JobError(
                "cancel unavailable: unsupported_capability"
            )
        request_id = "cancel-" + uuid.uuid4().hex
        fields = self._lifecycle_binding_fields(expectation)
        _cancel_timeout_s, cancel_deadline = self._managed_lifecycle_timeouts(
            target_cfg
        )
        try:
            cancel = getattr(transport, "cancel_job", None)
            if callable(cancel):
                try:
                    outcome = cancel(
                        target_cfg,
                        request_id=request_id,
                        scheduler_id=record.slurm_job_id,
                        plan_digest=record.plan_digest,
                        timeout=cancel_deadline,
                        **fields,
                    )
                except TypeError:
                    try:
                        outcome = cancel(
                            target_cfg,
                            request_id=request_id,
                            scheduler_id=record.slurm_job_id,
                            plan_digest=record.plan_digest,
                            **fields,
                        )
                    except TypeError:
                        raise jobcore.JobError(
                            "cancel unavailable: unsupported_capability"
                        ) from None
            else:
                lifecycle = getattr(transport, "lifecycle", None)
                if not callable(lifecycle):
                    raise jobcore.JobError("cancel transport is unavailable")
                from .bundle import LifecycleRequest

                outcome = lifecycle(
                    target_cfg,
                    LifecycleRequest(
                        request_id=request_id,
                        op="CANCEL",
                        plan_digest=record.plan_digest,
                        scheduler_id=record.slurm_job_id,
                        **fields,
                    ),
                    timeout=cancel_deadline,
                )
            if inspect.isawaitable(outcome):
                outcome = await outcome
        except jobcore.JobError:
            raise
        except Exception as exc:  # noqa: BLE001 - never leak raw output
            raise jobcore.JobError(
                f"cancel transport failed: {type(exc).__name__}"
            ) from exc
        status = str(getattr(outcome, "status", "") or "")
        code = str(getattr(outcome, "code", "") or "")
        if status == "ok":
            return
        if code == "route_not_connected":
            raise PolicyError(
                "route_not_connected",
                f"target {record.target!r}: route is not connected; run "
                f"'target-open {record.target}' first",
            )
        raise jobcore.JobError(f"cancel {status or 'failed'}: {code}".strip())

    def _target(self, name: str) -> TargetConfig:
        target = self._active_target(name)
        if target is None:
            raise ForbiddenTarget(name)
        return target

    def _lock(self, name: str) -> asyncio.Lock:
        return self._locks.setdefault(name, _ReentrantTargetLock())

    def _shared_lock(self, name: str) -> asyncio.Lock:
        return self._shared_locks.setdefault(name, asyncio.Lock())

    @contextlib.asynccontextmanager
    async def _data_request_decision_lock(self, request_id: str):
        entry = self._data_request_decision_locks.get(request_id)
        if entry is None:
            entry = [asyncio.Lock(), 0]
            self._data_request_decision_locks[request_id] = entry
        entry[1] += 1
        try:
            async with entry[0]:
                yield
        finally:
            entry[1] -= 1
            if (
                entry[1] == 0
                and self._data_request_decision_locks.get(request_id) is entry
            ):
                del self._data_request_decision_locks[request_id]

    def _job_is_detached(self, record: "jobcore.JobRecord") -> bool:
        generation = self._detached_jobs.get(record.job_id)
        if generation is None:
            return False
        if (
            generation != record.generation
            or record.state != jobcore.READY
        ):
            self._detached_jobs.pop(record.job_id, None)
            return False
        return True

    def _record_failure_diagnostics(
        self,
        record: "jobcore.JobRecord",
        *,
        client: Client | None = None,
    ) -> list[str]:
        if not jobcore.record_may_have_failure_diagnostics(record):
            return []
        if client is None:
            return []
        if (
            not client.is_admin
            and record.owner_client_id != client.client_id
        ):
            return []
        store = self.job_store
        if store is None:
            return []
        try:
            return store.load_failure_diagnostics(
                record.job_id, record=record
            )
        except Exception:
            return []

    def _job_public(
        self,
        record: "jobcore.JobRecord",
        *,
        include_owner: bool = False,
        client: Client | None = None,
        admin_diagnostic: bool = False,
    ) -> dict[str, Any]:
        view = _public_job(
            record,
            include_owner=include_owner,
            detached=self._job_is_detached(record),
            failure_diagnostics=self._record_failure_diagnostics(
                record, client=client
            ),
        )
        data_fields = gd.job_data_fields(
            self,
            record,
            client,
            admin_diagnostic=admin_diagnostic and (
                client is None or client.is_admin or include_owner
            ),
        )
        if data_fields is not None:
            view.update(data_fields)
        return view

    # -- job state helpers -------------------------------------------------
    @staticmethod
    def _is_multijob(target: TargetConfig) -> bool:
        """Whether the durable multi-job Slurm path owns this target.

        The split route/job path needs the deployable bundle that carries the
        T8 stage functions; a target with only a bare ``slurm`` block keeps the
        legacy single-allocation connect path (and its tests).
        """
        return target.slurm is not None and target.bundle is not None

    def _default_state_root(self) -> Path:
        return _configured_state_root(self.config)

    def _ensure_jobs(self) -> jobcore.JobManager:
        """Create the durable job registry on first use (idempotent)."""
        if self.jobs is not None:
            return self.jobs
        root = self.state_root or self._default_state_root()
        self.state_root = Path(root)
        snapshot = self._policy_snapshot()
        if self.rate_limiter is None:
            self.rate_limiter = jobcore.RateLimiter(self.state_root, snapshot)
        else:
            self.rate_limiter.set_snapshot(snapshot)
        store = jobcore.JobStore(self.state_root, rate_limiter=self.rate_limiter)
        quota = jobcore.QuotaManager(
            {},
            default_limit=jobcore.DEFAULT_JOB_LIMIT,
            snapshot=store.scan,
            guard=store.quota_lock,
        )
        self.job_store = store
        self.quota = quota
        self.jobs = jobcore.JobManager(store, _GatewayScheduler(self), quota)
        return self.jobs

    def _resolve_scheduler_record(
        self, job: "jobcore.JobRecord | str"
    ) -> "jobcore.JobRecord | None":
        """Resolve a scheduler query/cancel argument without numeric guessing.

        A ``JobRecord`` is returned as-is (its route/cluster identity is then
        validated by the managed binding expectation).  A managed job id
        resolves through the durable store; a legacy numeric scheduler id is
        strictly target-scoped (the sole configured target) and refuses
        ambiguity across targets or terminal history.
        """
        if isinstance(job, jobcore.JobRecord):
            return job
        if not isinstance(job, str) or not job.strip():
            raise jobcore.InvalidJobId(job)
        store = self.job_store
        if store is None:
            return None
        text = job.strip()
        scope: str | None = None
        cluster_scope: str | None = None
        targets = getattr(getattr(self, "config", None), "targets", {}) or {}
        if len(targets) == 1:
            scope, target_cfg = next(iter(targets.items()))
            cluster_scope = jobcore.target_config_cluster_id(target_cfg)
        if re.match(r"^job-[0-9a-f]{32}$", text):
            try:
                return store.resolve_job_reference(
                    text, target=scope, cluster=cluster_scope
                )
            except jobcore.JobNotFound:
                return None
        if not re.match(r"^[0-9]{1,20}$", text):
            raise jobcore.AmbiguousJobMatch(job, scope)
        if scope is not None and hasattr(store, "find_by_scheduler_id"):
            return store.find_by_scheduler_id(
                text, target=scope, cluster=cluster_scope
            )
        snapshot = (
            store.snapshot()
            if hasattr(store, "snapshot")
            else None
        )
        if snapshot is not None:
            snapshot.require_complete()
            records = list(snapshot.records)
        else:
            records = list(store.scan())
        matches = [
            record
            for record in records
            if record.slurm_job_id == text
            and (scope is None or record.target == scope)
            and (cluster_scope is None or record.cluster == cluster_scope)
        ]
        if not matches:
            return None
        if len(matches) != 1:
            raise jobcore.AmbiguousJobMatch(text, None)
        return matches[0]

    def _managed_records_for_token(
        self, token: str
    ) -> list["jobcore.JobRecord"] | None:
        """Managed records whose derived job-name token is ``token``.

        ``None`` means the durable store could not be scanned (fail closed);
        an empty list means no managed record claims the token.  Legacy
        schema-3/4 record tokens still load for compatibility but are not
        scheduler-recovery identities: the canonical job-name token derived
        from ``job_id`` is the single recovery binding.
        """
        if self.job_store is None:
            return []
        wanted = str(token)
        if not wanted:
            return []
        try:
            records = list(self.job_store.scan())
        except Exception:  # noqa: BLE001 - unreadable state fails closed
            return None
        matches = []
        for record in records:
            if not self._record_is_managed(record):
                continue
            try:
                derived = jobcore.job_name_token(record.job_id)
            except Exception:  # noqa: BLE001 - fail closed on corrupt id
                continue
            if derived == wanted:
                matches.append(record)
        return matches

    def _active_shared_records(
        self,
        name: str,
        *,
        records: Any = None,
    ) -> list["jobcore.JobRecord"]:
        if records is None:
            if self.job_store is None:
                return []
            records = self.job_store.scan()
        active = [
            record
            for record in records
            if record.target == name
            and record.kind == "shared"
            and (
                record.state != jobcore.TERMINAL
                or jobcore.terminal_activation_cancel_pending(record)
            )
        ]
        active.sort(key=lambda record: record.created_at)
        return active

    def _active_shared_record(
        self,
        name: str,
        *,
        records: Any = None,
    ) -> "jobcore.JobRecord | None":
        active = self._active_shared_records(name, records=records)
        if not active:
            return None
        return active[-1]

    def _operator_client(self) -> Client:
        # The local operator console acts as a configured administrator when one
        # exists, carrying that client's configured job limits and Slurm grants
        # (no implicit widening).  Without a configured administrator it falls
        # back to the reserved operator identity, which keeps cleanup paths
        # working and maps reserved operator-started shared work to the operator
        # bucket.  A configured administrator client keeps its own principal
        # bucket so shared jobs stay within that client's resource limits.
        for _name, cfg in sorted(self.config.clients.items()):
            if cfg.admin:
                return Client(
                    client_id=cfg.client_id,
                    allow_all=bool(cfg.allow_all),
                    targets=frozenset(cfg.targets),
                    label=cfg.label,
                    slurm_policy=cfg.slurm_policy,
                    admin=True,
                )
        return Client(
            client_id=jobcore.OPERATOR_PRINCIPAL,
            allow_all=True,
            targets=frozenset(self.config.targets),
            admin=True,
        )

    def _authorized_job(
        self, client: Client, job_id: str, *, admin_control: bool = False
    ) -> "jobcore.JobRecord":
        """Resolve a job for ``client``; foreign and unknown ids look identical.

        ``admin_control`` is limited to operator job control (cancel/detach):
        an explicit administrator has target-level access to every configured
        target and may reach a record even without the owner's queue grants,
        while job execution visibility and shared-use still follow the
        configured access tree.
        """
        self._ensure_jobs()
        record = self.job_store.try_load_record(str(job_id))  # type: ignore[union-attr]
        if record is None:
            raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
        if self._record_has_preset_identity(record):
            visible = self._preset_job_record_authorized(
                self._policy_snapshot(),
                record,
                client,
                admin_control=admin_control,
                operation="control" if admin_control else "use",
            )
            if not visible:
                raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
            return record
        if not self._client_may_access_target(client, record.target):
            raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
        if not (admin_control and client.is_admin) and not self._job_record_visible(
            client, record
        ):
            raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
        if record.kind == "shared":
            gd.check_shared_data_access(
                self,
                client,
                record,
                explicit_job_id=True,
                attach=True,
            )
            return record
        if not client.is_admin and record.owner_client_id != client.client_id:
            raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
        return record

    def _authorized_owned_headless_job(
        self,
        client: Client,
        job_id: str,
        *,
        require_terminal: bool,
    ) -> "jobcore.JobRecord":
        """Resolve an owner-private headless job with no admin bypass.

        Unknown, foreign, admin non-owner, hidden-target and hidden-preset
        requests all collapse to the same 404 so job existence is not leaked.
        """
        self._ensure_jobs()
        record = self.job_store.try_load_record(str(job_id))  # type: ignore[union-attr]
        if record is None:
            raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
        if record.owner_client_id != client.client_id:
            raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
        if self._active_target(record.target) is None:
            raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
        if not self._client_may_access_target(client, record.target):
            raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
        if (
            record.kind != "private"
            or getattr(record, "run_mode", None) != "headless"
        ):
            raise PolicyError(
                "invalid_request",
                "job artifacts are available for managed private headless jobs only",
            )
        if not self._record_is_managed(record) or not self._managed_record_complete(
            record
        ):
            raise PolicyError(
                "incomplete_binding", "managed job binding is incomplete"
            )
        if not self._job_record_visible(client, record):
            raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
        if require_terminal and record.state != jobcore.TERMINAL:
            raise PolicyError(
                "job_not_started", "job has not reached terminal state"
            )
        return record

    def _authorized_log_job(
        self, client: Client, job_id: str
    ) -> "jobcore.JobRecord":
        """Resolve a logs job: headless is owner-only; non-headless is legacy."""
        self._ensure_jobs()
        record = self.job_store.try_load_record(str(job_id))  # type: ignore[union-attr]
        if record is None:
            raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
        if getattr(record, "run_mode", None) == "headless":
            if record.owner_client_id != client.client_id:
                raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
            if not self._client_may_access_target(client, record.target):
                raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
            if record.kind != "private":
                raise PolicyError(
                    "invalid_request",
                    "job logs are available for headless jobs only",
                )
            if not self._job_record_visible(client, record):
                raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
            return record
        return self._authorized_job(client, job_id)

    def _authorized_admin_control_record(
        self, client: Client, job_id: str
    ) -> "jobcore.JobRecord":
        """Resolve a job for an administrator control route.

        Administrators have target-level access to every configured target.
        A record whose target was removed from the live config stays releasable
        when target access still covers it, preserving cleanup of historical
        records.
        """
        self._ensure_jobs()
        record = self.job_store.try_load_record(str(job_id))  # type: ignore[union-attr]
        if record is None:
            raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
        if not client.is_admin:
            raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
        if self._record_has_preset_identity(record):
            authorized = self._preset_job_record_authorized(
                self._policy_snapshot(),
                record,
                client,
                admin_control=True,
                operation="control",
            )
            if (
                not authorized
                and record.target not in self.config.targets
                and self._client_may_access_target(client, record.target)
            ):
                validator = getattr(
                    jobcore, "_preset_record_stored_target_identity_valid", None
                )
                if not callable(validator):
                    validator = getattr(
                        jobcore, "_preset_record_identity_valid", None
                    )
                try:
                    authorized = bool(
                        validator(record) if callable(validator) else False
                    )
                except Exception:  # noqa: BLE001 - fail closed
                    authorized = False
            if not authorized:
                raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
            return record
        if not self._client_may_access_target(client, record.target):
            raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
        return record

    def _authorized_alias_job(
        self,
        client: Client,
        selector: str,
        job_id: str | None,
        *,
        require_explicit: bool = True,
    ) -> "jobcore.JobRecord | None":
        """Resolve an alias selector to the caller's own stored preset job.

        Returns ``None`` only when *selector* is not a known preset alias (the
        caller keeps the direct physical-target path).  An authorized alias
        without a matching explicit job id is denied; ungranted/unknown alias
        identities collapse to 404.
        """
        snapshot = self._policy_snapshot()
        is_known_alias = self._selector_is_alias(snapshot, selector)
        raw_job_id = job_id if isinstance(job_id, str) and job_id else None
        if raw_job_id and (is_known_alias or self.job_store is not None):
            if self.job_store is None:
                self._ensure_jobs()
            candidate = self.job_store.try_load_record(raw_job_id)  # type: ignore[union-attr]
            if candidate is not None and self._record_has_preset_identity(
                candidate
            ):
                stored_alias = self._record_stored_preset_alias(candidate)
                if stored_alias == selector and self._preset_job_record_authorized(
                    snapshot, candidate, client
                ):
                    return candidate
        if not is_known_alias:
            return None
        _resolved, _grant, authorized = self._preset_selector_authorization(
            snapshot, client, selector
        )
        if not authorized:
            raise PolicyError(
                "not_found", "the requested object is not available"
            )
        if require_explicit and not raw_job_id:
            raise PolicyDenied(
                "preset alias requires an explicit job_id",
                code="operation_denied",
            )
        raise web.HTTPNotFound(text=JOB_ACCESS_DENIED_MESSAGE)

    def resolve_job(
        self, client: Client, target: str, job_id: str | None = None
    ) -> "jobcore.JobRecord":
        """Select the caller's job for a target.

        An omitted ``job_id`` selects the target's shared job only; it never
        falls back to a caller's private job.  An explicit stale shared id
        resolves to that (terminal) record, never to its replacement.
        """
        snapshot = self._policy_snapshot()
        alias_record = None
        if self._selector_is_alias(snapshot, target) or job_id:
            alias_record = self._authorized_alias_job(client, target, job_id)
            if alias_record is not None:
                return alias_record
        target_cfg = self.config.targets.get(target)
        if target_cfg is None or not self._client_may_access_target(
            client, target
        ):
            raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
        if job_id:
            record = self._authorized_job(client, job_id)
            if record.target != target:
                raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)
            return record
        self._ensure_jobs()
        for shared in reversed(self._active_shared_records(target)):
            if self._job_record_visible(client, shared):
                gd.check_shared_data_access(
                    self,
                    client,
                    shared,
                    explicit_job_id=False,
                    require_attach=True,
                )
                return shared
        raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)

    # -- job-scoped transport wiring --------------------------------------
    @staticmethod
    def _split_endpoint(endpoint: str) -> tuple[str, int]:
        host, sep, port = endpoint.rpartition(":")
        if not sep or not host:
            raise SSHError(f"malformed job endpoint: {endpoint!r}")
        try:
            return host, int(port)
        except ValueError as exc:
            raise SSHError(f"malformed job endpoint: {endpoint!r}") from exc

    def _job_endpoint(
        self, record: "jobcore.JobRecord", *, over_mux: bool
    ) -> tuple[str, int]:
        """The address a job connection is keyed/dialed on.

        With a route-side job transport (mux or direct forwarding on the outer
        route) the relay loopback endpoint is authoritative; on a gateway-side
        direct per-job endpoint the container endpoint is.  Either way the
        value is stable per generation, which is what the backend cache uses to
        fence a stale endpoint.
        """
        if over_mux:
            endpoint = record.relay_endpoint or record.container_endpoint
        else:
            endpoint = record.container_endpoint or record.relay_endpoint
        if not endpoint:
            raise JobNotReady(record.job_id, record.state)
        return self._split_endpoint(endpoint)

    def _has_existing_request_job(
        self, client: Client, request_id: str | None, physical_target: str
    ) -> bool:
        """Whether this owner/target already has a durable job for request_id.

        Used only to avoid requiring a live helper capability probe before
        admission can replay an existing frozen job (or report an intent
        conflict) after a gateway restart. New submissions still pass every
        capability gate.
        """
        if not isinstance(request_id, str) or not request_id:
            return False
        if self.job_store is None:
            try:
                self._ensure_jobs()
            except Exception:  # noqa: BLE001 - no state root, no replay
                return False
        try:
            return any(
                record.request_id == request_id
                and record.owner_client_id == client.client_id
                and record.target == physical_target
                for record in self.job_store.scan()  # type: ignore[union-attr]
            )
        except Exception:  # noqa: BLE001 - fail closed to normal checks
            return False

    async def _ensure_managed_route_connected(
        self, target_name: str, client: Client | None, action: str
    ) -> None:
        """Reconnect a managed route before an explicit helper dispatch.

        Detach/cancel are explicit operator/client actions on durable jobs and
        must work after a gateway restart with auto-connect disabled. Opening
        the route performs no submission, container start or mount change.
        Background observation deliberately does not call this helper; it
        reports ``route_not_connected`` and waits for a route action/reconnect.
        """
        target = self.config.targets.get(target_name)
        if target is None or not self._route_only_slurm_target(target):
            return
        runtime = self.runtimes.get(target_name)
        if runtime is not None and self._target_connected_live(target, runtime):
            return
        token = None
        if client is not None:
            token = self._operation_client.set(client)
        try:
            try:
                await self.open_target(target_name, client=client)
            except InteractiveAuthRequired as exc:
                factor = " --2fa" if getattr(target, "interactive_auth", False) else ""
                raise PolicyError(
                    "route_not_connected",
                    f"target {target_name!r}: {action} requires a connected "
                    f"route; run 'target-open {target_name}{factor}' first",
                ) from exc
            except (TunnelError, SSHError, HostKeyError) as exc:
                factor = " --2fa" if getattr(target, "interactive_auth", False) else ""
                raise PolicyError(
                    "route_not_connected",
                    f"target {target_name!r}: route reconnect failed for "
                    f"{action} ({type(exc).__name__}); run 'target-open "
                    f"{target_name}{factor}' first",
                ) from exc
        finally:
            if token is not None:
                self._operation_client.reset(token)
        runtime = self.runtimes.get(target_name)
        if runtime is None or not self._target_connected_live(target, runtime):
            raise PolicyError(
                "route_not_connected",
                f"target {target_name!r}: route is not connected; run "
                f"'target-open {target_name}' first",
            )

    @staticmethod
    def _managed_outcome_error(
        operation: str,
        target_name: str,
        outcome: Any,
    ) -> Exception:
        status = str(getattr(outcome, "status", "") or "")
        code = str(getattr(outcome, "code", "") or "")
        if code == "route_not_connected":
            return PolicyError(
                "route_not_connected",
                f"target {target_name!r}: route is not connected; run "
                f"'target-open {target_name}' first",
            )
        if code == "unsupported_capability" or status == "unsupported":
            return PolicyError(
                "unsupported",
                f"managed {operation} is not supported by the target helper "
                f"({code or status})",
            )
        return jobcore.JobError(
            f"managed {operation} failed: {status or 'failed'}: "
            f"{code or 'unknown'}"
        )

    async def _job_route_tunnel(self, target_name: str):
        """Ensure the route is open and return its job-route tunnel, if any.

        ``None`` means the target has no outer route (a direct transport or a
        test-injected route opener without one); the caller then dials the job
        endpoint directly.
        """
        target = self._target(target_name)
        runtime = self.runtimes.get(target_name)
        if runtime is None or not self._target_connected_live(target, runtime):
            client = (
                self._operation_client.get()
                or self._session_client.get()
                or self._file_client.get()
            )
            await self.open_target(target_name, client=client)
            runtime = self.runtimes.get(target_name)
        if runtime is None:
            raise JobNotReady(target_name)
        tunnel = runtime.tunnel
        if tunnel is None:
            return None
        if target.transport.kind != "direct" and not tunnel.is_alive():
            raise TunnelError(f"target {target_name!r} route is not alive")
        return tunnel

    async def _job_mux(self, target_name: str):
        """Ensure the route is open and return its mux transport.

        ``None`` means the target has no mux transport (a direct job transport,
        a gateway-side direct target or a test-injected route opener).
        """
        tunnel = await self._job_route_tunnel(target_name)
        if tunnel is None:
            return None
        return getattr(tunnel, "mux", None)

    @staticmethod
    def _frozen_identity_mismatch(
        record: "jobcore.JobRecord", identity: Mapping[str, Any]
    ) -> bool:
        """True when frozen identity, record fields and protected settings disagree."""
        settings = record.settings if isinstance(record.settings, Mapping) else {}
        if not settings:
            return True
        user = identity.get("container_user")
        root_mode = identity.get("root_mode")
        settings_clean_source = settings.get("COMPUTEMCP_CLEAN_SOURCE")
        if settings_clean_source is None:
            # Legacy clean settings predate COMPUTEMCP_CLEAN_SOURCE; infer
            # operator mode only when the explicit artifact pair is present.
            if (
                settings.get("COMPUTEMCP_CLEAN_IMAGE")
                and settings.get("COMPUTEMCP_IMAGE_DIGEST")
            ):
                settings_clean_source = "operator"
        if not settings_clean_source:
            settings_clean_source = None
        # Operator clean identities intentionally omit the derived-only fields
        # so their deployment/plan digests stay unchanged.  Normalise that
        # omission to the emitted settings value "operator" for clean jobs;
        # derived identities always carry "derived" plus a source revision.
        identity_clean_source = identity.get("clean_source")
        if root_mode == "clean" and identity_clean_source is None:
            identity_clean_source = "operator"
        identity_derived_revision = identity.get("derived_source_revision")
        if identity_derived_revision in (None, ""):
            identity_derived_revision = None
        checks: list[tuple[Any, Any]] = [
            (identity.get("target"), record.target),
            (identity.get("queue"), record.queue),
            (identity.get("environment"), record.environment),
            (identity.get("partition"), record.partition),
            (identity.get("deployment_id"), record.deployment_id),
            (
                identity.get("recipe_build_revision"),
                record.recipe_build_revision,
            ),
            (settings.get("COMPUTEMCP_SYSTEM"), record.target),
            (settings.get("COMPUTEMCP_QUEUE"), record.queue),
            (settings.get("COMPUTEMCP_ENVIRONMENT"), record.environment),
            (
                settings.get("COMPUTEMCP_DEPLOYMENT_ID"),
                identity.get("deployment_id"),
            ),
            (
                settings.get("COMPUTEMCP_RECIPE_BUILD_REVISION"),
                identity.get("recipe_build_revision"),
            ),
            (settings.get("COMPUTEMCP_SSH_USER"), user),
            (settings.get("COMPUTEMCP_ROOT_MODE"), root_mode),
            (settings.get("COMPUTEMCP_HOME_BASE"), identity.get("home_base")),
            (settings.get("COMPUTEMCP_STORAGE_ROOT"), identity.get("storage_root")),
            (
                settings.get("COMPUTEMCP_CONTAINER_RUNTIME"),
                identity.get("runtime"),
            ),
            (
                settings.get("COMPUTEMCP_ARCHITECTURE"),
                identity.get("architecture"),
            ),
            (
                ",".join(str(item) for item in (identity.get("gpus") or ())),
                ",".join(
                    str(item)
                    for item in str(
                        settings.get("COMPUTEMCP_GPU_VENDORS", "")
                    ).split(",")
                    if item
                ),
            ),
            (
                settings.get("COMPUTEMCP_CLEAN_IMAGE") or None,
                identity.get("clean_image"),
            ),
            (
                settings.get("COMPUTEMCP_IMAGE_DIGEST") or None,
                identity.get("image_digest"),
            ),
            (settings_clean_source, identity_clean_source),
            (
                settings.get("COMPUTEMCP_DERIVED_SOURCE_REVISION") or None,
                identity_derived_revision,
            ),
            (settings.get("COMPUTEMCP_JOB_ID"), record.job_id),
        ]
        for actual, expected in checks:
            if expected is None and actual in (None, ""):
                continue
            if actual != expected:
                return True
        if record.root_mode is not None and root_mode != record.root_mode:
            return True
        if root_mode == "fakeroot":
            build_location = settings.get("COMPUTEMCP_BUILD_LOCATION")
            if build_location != identity.get("build_location"):
                return True
            stored_image = settings.get("COMPUTEMCP_IMAGE") or None
            expected_image = identity.get("image")
            if expected_image is None:
                if stored_image not in (None, ""):
                    return True
            elif stored_image != expected_image:
                return True
        return False

    @staticmethod
    def _route_cluster_mismatch(
        record: "jobcore.JobRecord", target_cfg: TargetConfig | None
    ) -> bool:
        """True when a configured route policy cluster conflicts with the record."""
        route_cluster = jobcore.target_config_cluster_id(target_cfg)
        if route_cluster is None or record.cluster is None:
            return False
        if not isinstance(route_cluster, str) or not route_cluster.strip():
            return True
        return record.cluster != route_cluster.strip()

    @staticmethod
    def _select_frozen_agent_key(
        record: "jobcore.JobRecord", target: TargetConfig
    ) -> TargetConfig:
        """Select the agent key that the job's container authorizes.

        The current login can have accepted another key than the one at
        submission.  A configured fingerprint that excludes the job's key fails
        closed.
        """
        if not target.agent_only:
            return target
        try:
            fingerprint = asyncssh.import_public_key(
                record.settings["COMPUTEMCP_SSH_PUBLIC_KEY"]
            ).get_fingerprint()
        except (KeyError, asyncssh.KeyImportError):
            raise JobNotReady(record.job_id, "identity_mismatch") from None
        if target.client_key_sha256 not in (None, fingerprint):
            raise JobNotReady(record.job_id, "identity_mismatch")
        return dataclasses.replace(target, client_key_sha256=fingerprint)

    async def _job_dial_target(self, record: "jobcore.JobRecord") -> TargetConfig:
        """Build the per-job container dial target from the frozen identity.

        The route target is never mutated: ``user`` (the login account),
        ``route_host_key_sha256`` and every route field stay untouched.  Only
        the container account and container host-key trust come from this
        job's verified frozen deployment identity.  A frozen
        ``host_key_check = "off"`` with no environment pin disables container
        host-key verification for that job; an explicit frozen pin still wins
        and forces verification on.  A pending-trust job (no frozen pin and no
        frozen opt-out) fails closed with ``pending_trust``; a record cluster
        that conflicts with a configured route policy cluster fails closed with
        ``cluster_mismatch``.  It never falls back to a target-level current
        pin, ``known_hosts``, or a later ``host_key_check='off'`` change, or to
        another job's credentials.
        """
        base = self._target(record.target)
        if not self._is_canonical_v2_target(record.target):
            if self._route_cluster_mismatch(record, base):
                raise JobNotReady(record.job_id, "cluster_mismatch")
            return self._select_frozen_agent_key(record, base)
        if not self._managed_record_complete(record):
            raise JobNotReady(record.job_id, "incomplete_binding")
        identity = record.deployment_identity
        if not isinstance(identity, Mapping) or not identity:
            raise JobNotReady(record.job_id, "incomplete_binding")
        if self._route_cluster_mismatch(record, base):
            raise JobNotReady(record.job_id, "cluster_mismatch")
        if self._frozen_identity_mismatch(record, identity):
            raise JobNotReady(record.job_id, "identity_mismatch")
        base = self._select_frozen_agent_key(record, base)
        container_user = identity.get("container_user")
        if (
            not isinstance(container_user, str)
            or not re.match(r"^[a-z_][a-z0-9_-]*$", container_user)
            or container_user == "root"
        ):
            raise JobNotReady(record.job_id, "identity_mismatch")
        policy = identity.get("host_key_check", "on")
        if policy not in ("on", "off", "accept-new"):
            raise JobNotReady(record.job_id, "identity_mismatch")
        pin = identity.get("host_key_sha256")
        if pin is None or pin == "":
            if policy == "off":
                return dataclasses.replace(
                    base,
                    container_user=container_user,
                    host_key_sha256=None,
                    host_key_check="off",
                    known_hosts=None,
                )
            raise JobNotReady(record.job_id, "pending_trust")
        if not isinstance(pin, str) or not re.match(
            r"^SHA256:[A-Za-z0-9+/=_-]{8,}$", pin
        ):
            raise JobNotReady(record.job_id, "identity_mismatch")
        return dataclasses.replace(
            base,
            container_user=container_user,
            host_key_sha256=pin,
            host_key_check="on",
            known_hosts=None,
        )

    async def _job_connection(self, record: "jobcore.JobRecord"):
        """Return the connection for exactly this job/generation.

        Slurm jobs are never served from the target-keyed legacy cache: the
        backend cache key is ``(job_id, generation)`` so a redial or stop of one
        job cannot invalidate another.  With a mux route the container SSH bytes
        travel over the job's stream on the one outer channel.  With direct job
        transport the same route connection carries one direct-tcpip forward per
        active job and the backend dials its local loopback endpoint.
        """
        if getattr(record, "run_mode", None) == "headless":
            raise PolicyError(
                "headless_no_endpoint",
                f"job {record.job_id!r} is headless and has no container endpoint",
            )
        if record.state != jobcore.READY:
            # Only a job with a published, verified endpoint has a container to
            # dial; a queued or stopping job must not fall through to a stale
            # endpoint.
            raise JobNotReady(record.job_id, record.state)
        if self._record_is_managed(record) and not self._managed_record_complete(
            record
        ):
            # Fail closed: never dial a managed endpoint whose frozen
            # settings/binding is missing or incomplete.
            raise JobNotReady(record.job_id, "incomplete_binding")
        if self._job_is_detached(record):
            record = await self._reattach_detached_job(record)
        last_stale: StaleConnectionError | None = None
        for attempt_no in range(2):
            async with self._lock(record.target):
                target = await self._job_dial_target(record)
                backend_epoch = self.backend.target_generation(record.target)
                tunnel = await self._job_route_tunnel(record.target)
                if self.job_store is not None:
                    fresh = self.job_store.try_load_record(record.job_id)
                    if fresh is not None and (
                        fresh.generation != record.generation
                        or fresh.relay_endpoint != record.relay_endpoint
                        or fresh.container_endpoint != record.container_endpoint
                    ):
                        # The lazy route open may have reattached the job on a
                        # new generation and relay endpoint; never dial the
                        # pre-open snapshot.
                        if fresh.state != jobcore.READY:
                            raise JobNotReady(fresh.job_id, fresh.state)
                        record = fresh
                        target = await self._job_dial_target(record)
                        backend_epoch = self.backend.target_generation(record.target)
                mux = getattr(tunnel, "mux", None) if tunnel is not None else None
                if mux is not None:
                    host, port = self._job_endpoint(record, over_mux=True)
                    transport = mux
                elif tunnel is not None and hasattr(tunnel, "forward_job"):
                    # A direct-mode route tunnel is authoritative for its own
                    # mode, even if a config reload changed job_transport; the
                    # reload invalidates this generation and the retry reuses
                    # the fresh tunnel config.
                    host, port = self._job_endpoint(record, over_mux=True)
                    host, port = await tunnel.forward_job(
                        record.job_id,
                        host,
                        port,
                        generation=record.generation,
                    )
                    transport = None
                else:
                    host, port = self._job_endpoint(record, over_mux=False)
                    transport = None
                try:
                    conn = await self.backend.job_connection(
                        target,
                        record.job_id,
                        host,
                        port,
                        generation=record.generation,
                        transport=transport,
                    )
                except StaleConnectionError as exc:
                    last_stale = exc
                    conn = None
                if conn is not None and (
                    self.backend.target_generation(record.target) != backend_epoch
                ):
                    await self.backend.discard_connection(conn)
                    await self.backend.close_connection(conn)
                    conn = None
                    last_stale = StaleConnectionError(
                        f"target {record.target!r}: config changed during job dial"
                    )
                if conn is not None:
                    if self._record_is_managed(record):
                        # A successful verified dial is the authenticated-ready
                        # phase; the CAS rejects marking a stopped/terminal/
                        # stale-generation record.  A rejected CAS is a failed
                        # dial and must not hand back a stale/terminal conn.
                        try:
                            await self._ensure_jobs().mark_authenticated(
                                record.job_id, generation=record.generation
                            )
                        except jobcore.JobError as exc:
                            await self.backend.discard_connection(conn)
                            await self.backend.close_connection(conn)
                            conn = None
                            if str(exc) == "stale_generation":
                                last_stale = StaleConnectionError(
                                    f"job {record.job_id!r}: generation "
                                    f"{record.generation} is stale"
                                )
                            else:
                                raise JobNotReady(
                                    record.job_id, "endpoint_not_ready"
                                ) from exc
                    if conn is not None:
                        return conn
            if attempt_no == 0:
                continue
        if last_stale is not None:
            raise last_stale
        raise StaleConnectionError(
            f"target {record.target!r}: config changed during job connection"
        )

    async def _reattach_detached_job(
        self, record: "jobcore.JobRecord"
    ) -> "jobcore.JobRecord":
        """Re-attach a detached ready job before the next exec/file/PTY use."""
        manager = self._ensure_jobs()
        previous = record
        await self._job_route_tunnel(record.target)
        async with self._job_poll_lock(record.job_id):
            try:
                current = manager.store.load_record(record.job_id)
            except Exception:  # noqa: BLE001 - record vanished or corrupted
                self._detached_jobs.pop(record.job_id, None)
                raise JobNotReady(record.job_id, "relay_detached") from None
            if (
                current.state != jobcore.READY
                or not self._record_is_managed(current)
                or not self._managed_record_complete(current)
            ):
                self._detached_jobs.pop(record.job_id, None)
                raise JobNotReady(current.job_id, "relay_detached")
            payload = await self._managed_attach_dispatch(current)
            if not payload or not payload.get("relay_endpoint"):
                raise JobNotReady(current.job_id, "relay_detached")
            superseded_generation = current.generation
            # Sessions and SFTP state are keyed only by job id: retire them
            # before publishing generation+1 so a concurrent request on the
            # new generation cannot be caught by this cleanup.
            with contextlib.suppress(Exception):
                await self.sessions.close_for_job(
                    current.job_id, reason="job reattached"
                )
            with contextlib.suppress(Exception):
                await self.files.close_job(current.job_id)
            try:
                updated = await manager.reattach_ready(
                    current.job_id,
                    node=payload.get("node"),
                    container_endpoint=payload.get("container_endpoint"),
                    relay_endpoint=payload.get("relay_endpoint"),
                    relay_pid=payload.get("relay_pid"),
                    generation=payload.get("generation"),
                    slurm_job_id=payload.get("slurm_job_id"),
                )
            except Exception as exc:  # noqa: BLE001
                log.warning(
                    "job %s: could not publish detached reattach endpoint: %s",
                    current.job_id,
                    exc,
                )
                raise JobNotReady(current.job_id, "relay_detached") from None
            self._detached_jobs.pop(updated.job_id, None)
            self._detached_jobs.pop(previous.job_id, None)
            cleanup_generation = (
                superseded_generation
                if superseded_generation < updated.generation
                else None
            )
            with contextlib.suppress(Exception):
                await self._close_job_forward(
                    updated.job_id, generation=cleanup_generation
                )
            with contextlib.suppress(Exception):
                await self.backend.disconnect_job(
                    updated.job_id, generation=cleanup_generation
                )
            log.info(
                "job %s: reattached after detach on route %s at %s "
                "(generation %d)",
                updated.job_id,
                updated.target,
                updated.relay_endpoint,
                updated.generation,
            )
            return updated

    async def _reattach_ready_jobs(self, name: str) -> None:
        """Recover active jobs after their route connection was re-established.

        A running job's login-node relay may have died with the old route or
        moved its loopback port.  The attach stage restarts or reuses the relay
        and reports the current endpoint; publish that endpoint and increment
        the generation on the existing record so ownership and quota stay
        untouched while stale job connections are fenced.
        """
        if self.job_store is None:
            return
        manager = self._ensure_jobs()
        try:
            records = [
                record
                for record in manager.store.scan()
                if record.target == name and record.state == jobcore.READY
            ]
        except Exception:  # noqa: BLE001 - recovery must not block the route
            return
        for record in records:
            async with self._job_poll_lock(record.job_id):
                try:
                    current = manager.store.load_record(record.job_id)
                except Exception:  # noqa: BLE001 - record vanished or corrupted
                    continue
                if current.target != name or current.state != jobcore.READY:
                    continue
                if not self._record_is_managed(current):
                    log.debug(
                        "job %s: skipping unsupported non-managed legacy record "
                        "during reattach",
                        current.job_id,
                    )
                    continue
                payload = await self._managed_attach_dispatch(current)
                if payload is None:
                    continue
                if not payload or not payload.get("relay_endpoint"):
                    continue
                superseded_generation = current.generation
                # Sessions and SFTP state are keyed only by job id: retire them
                # before publishing generation+1 so a concurrent request on the
                # new generation cannot be caught by this cleanup.
                with contextlib.suppress(Exception):
                    await self.sessions.close_for_job(
                        current.job_id, reason="job reattached"
                    )
                with contextlib.suppress(Exception):
                    await self.files.close_job(current.job_id)
                try:
                    updated = await manager.reattach_ready(
                        current.job_id,
                        node=payload.get("node"),
                        container_endpoint=payload.get("container_endpoint"),
                        relay_endpoint=payload.get("relay_endpoint"),
                        relay_pid=payload.get("relay_pid"),
                        generation=payload.get("generation"),
                        slurm_job_id=payload.get("slurm_job_id"),
                    )
                except Exception as exc:  # noqa: BLE001 - keep other jobs going
                    log.warning(
                        "job %s: could not publish reattached endpoint: %s",
                        current.job_id,
                        exc,
                    )
                    continue
                self._detached_jobs.pop(updated.job_id, None)
                cleanup_generation = (
                    superseded_generation
                    if superseded_generation < updated.generation
                    else None
                )
                log.info(
                    "job %s: reattached on route %s at %s (generation %d)",
                    updated.job_id,
                    name,
                    updated.relay_endpoint,
                    updated.generation,
                )
                # Forward and connection cleanup is generation scoped so a
                # concurrent request that already dialed generation+1 keeps its
                # transports; only superseded generation resources are dropped.
                with contextlib.suppress(Exception):
                    await self._close_job_forward(
                        updated.job_id, generation=cleanup_generation
                    )
                with contextlib.suppress(Exception):
                    await self.backend.disconnect_job(
                        updated.job_id, generation=cleanup_generation
                    )

    def _job_record(self, target_name: str, job_id: str) -> "jobcore.JobRecord":
        self._ensure_jobs()
        record = self.job_store.try_load_record(str(job_id))  # type: ignore[union-attr]
        if record is None or record.target != target_name:
            raise JobAccessError()
        return record

    async def _job_connection_provider(self, name: str, job_id: str):
        """SessionManager job provider: (job dial target, job connection)."""
        record = self._job_record(name, job_id)
        if getattr(record, "run_mode", None) == "headless":
            raise PolicyError(
                "headless_no_endpoint",
                f"job {record.job_id!r} is headless and has no container endpoint",
            )
        target = await self._job_dial_target(record)
        return target, await self._job_connection(record)

    async def _session_job_authorizer(self, target: str, job_id: str) -> bool:
        client = self._session_client.get()
        if client is None:
            return False
        try:
            record = self._authorized_job(client, job_id)
        except web.HTTPNotFound:
            return False
        return record.target == target

    async def _file_authorize_job(self, job_id: str) -> bool:
        client = self._file_client.get()
        if client is None:
            return False
        try:
            self._authorized_job(client, job_id)
        except web.HTTPNotFound:
            return False
        return True

    async def _file_resolve_job(self, job_id: str):
        client = self._file_client.get()
        if client is None:
            raise JobAccessError()
        record = self._authorized_job(client, job_id)
        return await self._job_connection(record)

    @staticmethod
    def _job_id_from_body(body: Mapping[str, Any] | None) -> str | None:
        if not body:
            return None
        value = body.get("job_id")
        if value is None:
            return None
        if not isinstance(value, str) or not value:
            raise PolicyError(
                "invalid_request", "'job_id' must be a non-empty string"
            )
        return value

    @staticmethod
    def _query_job_id(request: web.Request) -> str | None:
        if "job_id" not in request.query:
            return None
        value = request.query.get("job_id")
        if not isinstance(value, str) or not value:
            raise PolicyError(
                "invalid_request", "'job_id' must be a non-empty string"
            )
        return value

    def _request_job_id(
        self, request: web.Request, body: Mapping[str, Any] | None = None
    ) -> str | None:
        value = self._job_id_from_body(body)
        if value is None:
            value = self._query_job_id(request)
        return value

    @staticmethod
    def _validate_session_job_id(session: Any, job_id: str | None) -> None:
        """Reject a session request whose job_id does not match the session."""
        if job_id is None:
            return
        if session.job_id is None:
            raise web.HTTPBadRequest(
                text="'job_id' is only valid on a Slurm job target"
            )
        if session.job_id != job_id:
            raise web.HTTPBadRequest(
                text="'job_id' does not match this session's job"
            )

    def _current_session_client(self, client_id: str) -> Client | None:
        """Resolve the live principal for *client_id* from the active config.

        Session rechecks must never rely on the frozen ``Client`` captured when
        the request authenticated: a config reload can remove the client or
        narrow its target/queue grants while a backend PTY creation awaits.
        Token rotation alone keeps the principal and its current grants.
        """
        cfg = self.config.clients.get(client_id)
        if cfg is None:
            return None
        return Client(
            client_id=cfg.client_id,
            allow_all=bool(cfg.allow_all),
            targets=frozenset(cfg.targets),
            label=cfg.label,
            slurm_policy=cfg.slurm_policy,
            config_version=getattr(cfg, "config_version", 2),
            admin=bool(getattr(cfg, "admin", False)),
        )

    def _session_access_recheck(
        self,
        client: Client,
        target: str,
        job_id: str | None,
        *,
        admin: bool = False,
    ):
        expected_epoch = self._client_grant_epochs.get(client.client_id, 0)

        async def check() -> None:
            if (
                self._client_grant_epochs.get(client.client_id, 0)
                != expected_epoch
            ):
                raise JobAccessError()
            live_client = self._current_session_client(client.client_id)
            if live_client is None:
                raise JobAccessError()
            if (
                self._active_target(target) is None
                or not self._client_may_access_target(live_client, target)
            ):
                raise JobAccessError()
            if job_id is not None and not (admin and live_client.is_admin):
                try:
                    record = self._authorized_job(live_client, job_id)
                except web.HTTPNotFound as exc:
                    raise JobAccessError() from exc
                if record.target != target:
                    raise JobAccessError()

        return check

    async def _session_for_job_check(
        self,
        client: Client,
        request: web.Request,
        body: Mapping[str, Any] | None = None,
        *,
        admin: bool = False,
    ):
        session = self.sessions.get_public(
            request.match_info["session"], client.client_id, admin=admin
        )
        # Recheck current grants on every PTY operation; a reload may have
        # narrowed this client's target/queue access while a teardown awaited.
        if (
            self._active_target(session.target) is None
            or not self._client_may_access_target(client, session.target)
        ):
            raise SessionNotFound(request.match_info["session"])
        self._validate_session_job_id(session, self._request_job_id(request, body))
        if session.job_id is not None and not (admin and client.is_admin):
            try:
                record = self._authorized_job(client, session.job_id)
            except web.HTTPNotFound:
                raise SessionNotFound(
                    request.match_info["session"]
                ) from None
            if record.target != session.target:
                raise SessionNotFound(request.match_info["session"])
        return session

    def _file_is_job_scoped(self, target_name: str | None) -> bool:
        target = self._active_target(target_name) if target_name else None
        return target is not None and self._is_multijob(target)

    def _resolve_file_job_id(
        self, client: Client, target_name: str, raw_job_id: str | None
    ) -> str:
        """Resolve the id before the FileService sees it.

        An omitted id selects the target's shared job only.  Unknown and foreign
        ids collapse to one public answer; the FileService repeats the same
        check and this message, so no handler path can leak a difference.
        """
        try:
            record = self.resolve_job(client, target_name, raw_job_id or None)
        except web.HTTPNotFound:
            raise web.HTTPNotFound(text=JOB_ACCESS_DENIED_MESSAGE) from None
        return record.job_id

    async def _run_file_op(self, client: Client, job_id: str, op):
        async with self._file_client_context(client):
            try:
                return await op(job_id)
            except JobAccessError:
                raise web.HTTPNotFound(text=JOB_ACCESS_DENIED_MESSAGE) from None

    @contextlib.asynccontextmanager
    async def _file_client_context(self, client: Client):
        token = self._file_client.set(client)
        try:
            with self._ended_by_revocation(client):
                yield
        finally:
            self._file_client.reset(token)

    @contextlib.contextmanager
    def _ended_by_revocation(self, client: Client | None):
        """Cancel the current request when a reload removes ``client``."""
        if client is None:
            yield
            return
        if client.client_id not in self.config.clients:
            raise web.HTTPUnauthorized(text="the client was revoked")
        task = asyncio.current_task()
        assert task is not None
        operation = (client.client_id, task)
        self._client_operations.append(operation)
        try:
            yield
        finally:
            self._client_operations.remove(operation)

    def _file_job_id(self, client: Client, request: web.Request, body=None) -> str | None:
        """Resolve the per-request job id, or ``None`` for a legacy target.

        A legacy (non-multijob) target has no jobs, so an explicit ``job_id``
        is rejected instead of silently running against the target container.
        """
        target_name = _query_required_string(request, "target")
        _set_audit_context(request, target=target_name)
        raw_job_id = self._request_job_id(request, body)
        snapshot = self._policy_snapshot()
        alias_record = None
        if self._selector_is_alias(snapshot, target_name) or raw_job_id:
            alias_record = self._authorized_alias_job(
                client, target_name, raw_job_id
            )
        if alias_record is not None:
            target_cfg = self._active_target(alias_record.target)
            if target_cfg is None or not self._is_multijob(target_cfg):
                raise web.HTTPBadRequest(
                    text="'job_id' is only valid on a Slurm job target"
                )
            _set_audit_context(request, job_id=alias_record.job_id)
            return alias_record.job_id
        client.require_target(target_name)
        if not self._file_is_job_scoped(target_name):
            if raw_job_id:
                raise web.HTTPBadRequest(
                    text="'job_id' is only valid on a Slurm job target"
                )
            return None
        job_id = self._resolve_file_job_id(client, target_name, raw_job_id)
        _set_audit_context(request, job_id=job_id)
        return job_id

    def _resolve_clean_home(
        self,
        clean_home: str | None,
        *,
        target: TargetConfig | None = None,
        client_id: str | None = None,
    ) -> str | None:
        """Validate and normalise a private-job clean home.

        The returned value is the path relative to the client's private home
        (``<home-base>/agents/<client>/``), which is what the bundle helper
        consumes as ``COMPUTEMCP_CLEAN_HOME``.  When a local, absolute
        ``home_base`` is configured the components are checked for symlink
        escapes with the same public errors the bundle raises; the remote
        helper repeats the check on the real host.
        """
        if clean_home is None:
            return None
        if not isinstance(clean_home, str) or not clean_home.strip():
            raise ConfigError("COMPUTEMCP_CLEAN_HOME must name a directory")
        value = clean_home.strip()
        if value.startswith("/"):
            value = value[1:]
        parts = [part for part in value.split("/") if part not in ("", ".")]
        if not parts:
            raise ConfigError("COMPUTEMCP_CLEAN_HOME must name a directory")
        if any(part == ".." for part in parts):
            raise ConfigError("COMPUTEMCP_CLEAN_HOME must not contain '..'")
        relative = "/".join(parts)
        base = target.home_base if target is not None else None
        if base and os.path.isabs(base):
            base_real = Path(os.path.realpath(base))
            current = base_real
            components: list[str] = []
            if client_id:
                components.extend(("agents", client_id))
            components.extend(parts)
            for part in components:
                current = current / part
                if current.is_symlink():
                    raise ConfigError(
                        f"refusing a symlink in the home path: {current}"
                    )
            resolved = Path(os.path.realpath(current))
            private = base_real / "agents" / client_id if client_id else base_real
            private_real = Path(os.path.realpath(private))
            try:
                resolved.relative_to(private_real)
            except ValueError:
                raise ConfigError("resolved home escapes the home base") from None
        return relative

    def _endpoint(self, runtime: TargetRuntime) -> tuple[str, int]:
        target = self.config.targets[runtime.name]
        if target.transport.kind == "direct":
            # The gateway dials ``remote_host:remote_port`` itself.  A loopback
            # remote_host here therefore points at the gateway's OWN loopback,
            # which can only work when the container really runs next to the
            # gateway.  For a tunnel target the same loopback value is valid and
            # is intentionally NOT rejected: the forward target host:port is
            # resolved REMOTELY at the route host, so ``127.0.0.1`` means the
            # container on that remote host.  Runtime behavior is unchanged; the
            # distinction is documented here so the two cases are not confused.
            return target.transport.remote_host, target.transport.remote_port
        if runtime.local_port is None:
            raise TunnelError(f"target {runtime.name!r} has no active tunnel")
        return "127.0.0.1", runtime.local_port

    # -- lifecycle ---------------------------------------------------------
    async def start(self) -> None:
        self.sessions.start()
        with contextlib.suppress(Exception):
            self._sync_data_clients()
        self._watch_task = asyncio.create_task(self._watch_tunnels())
        self._environment_task = asyncio.create_task(self._watch_environments())
        if any(self._is_multijob(target) for target in self.config.targets.values()):
            self._ensure_jobs()
            self._start_job_monitor()
        if self._data_state_root_available():
            if self._data_activation is None:
                self._data_activation = DataActivationCoordinator(
                    self, interval=self.data_activation_interval
                )
            self._data_activation.start()
        for name, target in self.config.targets.items():
            if target.auto_connect and not target.interactive_auth:
                asyncio.create_task(self._safe_connect(name))
            elif target.auto_connect:
                log.info(
                    "target %s: skipping auto-connect (interactive_auth requires "
                    "a second factor)",
                    name,
                )

    async def stop(self) -> None:
        self._stopping = True
        self._wake_job_monitor()
        if self._data_activation is not None:
            with contextlib.suppress(Exception):
                await self._data_activation.stop()
            self._data_activation = None
        if self._watch_task is not None:
            self._watch_task.cancel()
            try:
                await self._watch_task
            except asyncio.CancelledError:
                pass
            except Exception as exc:
                log.warning("tunnel watcher stopped with error: %s", exc)
            self._watch_task = None
        if self._environment_task is not None:
            self._environment_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._environment_task
            self._environment_task = None
        if self._job_monitor_task is not None:
            self._job_monitor_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._job_monitor_task
            self._job_monitor_task = None
        self.tunnels.keep_logins()
        multijob_names = [
            name
            for name in list(self.runtimes)
            if (target := self.config.targets.get(name)) is not None
            and self._is_multijob(target)
        ]
        if multijob_names:
            with contextlib.suppress(Exception):
                await self._detach_managed_jobs(multijob_names)
        for name in list(self.runtimes):
            target = self.config.targets.get(name)
            if target is not None and self._is_multijob(target):
                # Slurm teardown detaches: no close_command and no scancel.
                with contextlib.suppress(Exception):
                    await self._detach_slurm_target(name, detach_jobs=False)
            else:
                with contextlib.suppress(Exception):
                    await self.stop_target(name)
        await self.tunnels.release_logins()
        if self.jobs is not None:
            with contextlib.suppress(Exception):
                await self.jobs.detach_all()
        with contextlib.suppress(Exception):
            await self.files.close_all()
        await self.sessions.stop()
        await self.backend.close_all()

    async def _safe_connect(self, name: str) -> None:
        target = self.config.targets.get(name)
        with contextlib.suppress(
            TunnelError, SSHError, HostKeyError, jobcore.JobError, TargetSuspended
        ):
            if target is not None and self._is_multijob(target):
                # auto_connect opens the route only: no submission, no container.
                await self.open_target(name)
            else:
                await self.ensure_connected(name)

    async def _detach_managed_jobs(
        self,
        names: Sequence[str] | set[str] | tuple[str, ...],
        *,
        timeout: float | None = None,
    ) -> None:
        """Detach managed jobs for *names* concurrently under one overall bound."""
        if self.job_store is None:
            return
        wanted = set(names)
        if not wanted:
            return
        try:
            records = [
                record
                for record in self.job_store.scan()
                if record.target in wanted
                and self._record_is_managed(record)
                and record.state in (jobcore.STARTING, jobcore.READY)
            ]
        except Exception:  # noqa: BLE001 - teardown must not be blocked by disk
            return
        if not records:
            return

        async def _detach_one(record: "jobcore.JobRecord") -> None:
            try:
                detached = await self._managed_detach_dispatch(record)
            except Exception:  # noqa: BLE001 - best effort shutdown detach
                return
            if detached:
                self._detached_jobs[record.job_id] = record.generation

        tasks = [asyncio.create_task(_detach_one(record)) for record in records]
        bound = (
            float(timeout)
            if timeout is not None
            else float(self.SHUTDOWN_DETACH_TIMEOUT_S)
        )
        try:
            await asyncio.wait_for(
                asyncio.gather(*tasks, return_exceptions=True),
                timeout=max(0.0, bound),
            )
        except asyncio.TimeoutError:
            for task in tasks:
                if not task.done():
                    task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await asyncio.gather(*tasks, return_exceptions=True)

    async def _detach_managed_jobs_for_target(
        self, name: str, *, timeout: float | None = None
    ) -> None:
        await self._detach_managed_jobs(
            (name,), timeout=timeout
        )

    async def _detach_slurm_target(
        self, name: str, *, detach_jobs: bool = True
    ) -> None:
        """Close the route for a Slurm target without signalling the scheduler."""
        if detach_jobs:
            await self._detach_managed_jobs_for_target(name)
        async with self._lock(name):
            await self._stop_locked(name)
        await self.backend.disconnect(name)
        await self._disconnect_jobs_for_target(name)
        await self.sessions.close_for_target(name, reason="detached")

    async def _disconnect_jobs_for_target(
        self, name: str, *, reason: str = "target changed"
    ) -> None:
        """Drop job-scoped SSH/SFTP/PTY/forward state for one target only."""
        if self.job_store is None:
            return
        try:
            records = list(self.job_store.scan())
        except Exception:  # noqa: BLE001 - teardown must not be blocked by disk
            return
        for record in records:
            if record.target != name:
                continue
            job_id = record.job_id
            with contextlib.suppress(Exception):
                await self._close_job_forward(job_id)
            with contextlib.suppress(Exception):
                await self.backend.disconnect_job(job_id)
            with contextlib.suppress(Exception):
                await self.sessions.close_for_job(job_id, reason=reason)
            with contextlib.suppress(Exception):
                await self.files.close_job(job_id)

    @staticmethod
    def _clear_runtime_route(runtime: TargetRuntime) -> None:
        """Clear route-specific runtime fields without awaiting."""
        runtime.tunnel = None
        runtime.account_home = None
        runtime.active_route = None
        runtime.local_port = None
        runtime.provisioned_endpoint = None
        runtime.connected_since = None
        runtime.awaiting_factor = False
        runtime.restore = False
        runtime.silent_since = None

    async def _teardown_target_connection(
        self,
        name: str,
        runtime: TargetRuntime,
        old_tunnel: Any | None,
        *,
        reason: str,
    ) -> None:
        """Close an old route/container/job generation under the target lock.

        Sync invalidation has already detached ``runtime`` and advanced its
        epoch/backend generation.  This method only performs the awaited
        teardown, so no new target operation can publish into the old state.
        """
        task = runtime.recovery_task
        runtime.recovery_task = None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task
        if old_tunnel is not None:
            with contextlib.suppress(Exception):
                await old_tunnel.stop()
            with contextlib.suppress(Exception):
                self._release_tunnel(old_tunnel)
        # Closes both the legacy target cache and target-owned job connections
        # (including their SFTP state); gateway cleanup below also retires
        # pinned job forwards/PTYs/files.
        with contextlib.suppress(Exception):
            await self.backend.disconnect(name)
        await self._disconnect_jobs_for_target(name, reason=reason)
        with contextlib.suppress(Exception):
            await self.sessions.close_for_target(name, reason=reason)

    # -- background job monitor -------------------------------------------
    def _wake_job_monitor(self) -> None:
        self._job_poll_wake.set()

    def _job_poll_lock(self, job_id: str) -> asyncio.Lock:
        return self._job_poll_locks.setdefault(job_id, asyncio.Lock())

    def _job_poll_interval(self) -> float | None:
        if self.job_store is None:
            return None
        has_active = False
        for record in self.job_store.scan():
            if record.state == jobcore.TERMINAL:
                continue
            if not record.slurm_job_id:
                # A lone managed record whose submission outcome is still
                # unknown must keep the monitor scheduled.  Use the steady
                # interval so binding retries never busy-loop or bypass the
                # rate limiter while still reconciling without another job.
                if self._record_needs_binding_reconcile(record):
                    has_active = True
                continue
            has_active = True
            if record.state in _JOB_FAST_POLL_STATES:
                return self.job_poll_interval
        if not has_active:
            return None
        return self.job_poll_steady_interval

    def _next_job_poll_delay(self) -> float | None:
        interval = self._job_poll_interval()
        if interval is None:
            return None
        if self._job_last_cycle is None:
            return 0.0
        return max(0.0, self._job_last_cycle + interval - self._job_clock())

    def _start_job_monitor(self) -> None:
        if self._job_monitor_task is not None and not self._job_monitor_task.done():
            return
        self._job_monitor_task = asyncio.create_task(self._job_monitor_loop())

    async def _job_monitor_loop(self) -> None:
        try:
            while not self._stopping:
                self._job_poll_wake.clear()
                delay = self._next_job_poll_delay()
                if delay is None:
                    self._job_last_cycle = None
                    await self._job_poll_wake.wait()
                    continue
                if delay > 0:
                    try:
                        await asyncio.wait_for(
                            self._job_poll_wake.wait(), timeout=delay
                        )
                    except asyncio.TimeoutError:
                        pass
                    else:
                        continue
                with contextlib.suppress(Exception):
                    await self.poll_jobs_due()
                await asyncio.sleep(0)
        except asyncio.CancelledError:
            raise

    async def poll_jobs_due(self) -> None:
        """Poll the active jobs when the adaptive monitor interval elapsed."""
        delay = self._next_job_poll_delay()
        if delay is not None and delay > 0:
            return
        try:
            await self.poll_jobs_once()
        finally:
            self._job_last_cycle = self._job_clock()

    async def poll_jobs_once(self) -> None:
        """One non-blocking scheduler pass over every non-terminal job.

        This explicit pass always polls every active job; the background
        monitor uses :meth:`poll_jobs_due` and the adaptive schedule instead.
        Managed records still awaiting a lost scheduler id retry stable-binding
        reconciliation here so uncertainty stays retryable without resubmit.
        """
        manager = self._ensure_jobs()
        for record in manager.store.scan():
            if record.state == jobcore.TERMINAL:
                continue
            if not record.slurm_job_id:
                if self._record_needs_binding_reconcile(record):
                    with contextlib.suppress(Exception):
                        await manager.reconcile_job(record.job_id)
                continue
            await self._poll_one(record.job_id)

    async def _poll_one(self, job_id: str) -> "jobcore.JobRecord":
        async with self._job_poll_lock(job_id):
            return await self._poll_one_locked(job_id)

    async def _poll_one_locked(self, job_id: str) -> "jobcore.JobRecord":
        manager = self._ensure_jobs()
        updated: "jobcore.JobRecord | None" = None
        try:
            updated = await manager.poll(job_id)
            # Re-read the durable record before any attach RPC: a concurrent
            # stop/terminal transition may have won after the scheduler reply
            # was applied (or during a CAS conflict).  Attach and readiness
            # publication must never act on a stale STARTING snapshot.
            current = manager.store.try_load_record(job_id) or updated
            if current.state == jobcore.STARTING:
                updated = current
                payload = None
                if self._record_is_managed(updated):
                    # Plan-bound typed attach only; never the legacy stage.
                    payload = await self._managed_attach_dispatch(updated)
                else:
                    log.debug(
                        "job %s: skipping unsupported non-managed legacy record "
                        "during attach",
                        updated.job_id,
                    )
                if payload:
                    try:
                        updated = await manager.mark_ready(
                            job_id,
                            node=str(payload.get("node") or "unknown"),
                            container_endpoint=payload.get("container_endpoint"),
                            relay_endpoint=payload.get("relay_endpoint"),
                            relay_pid=payload.get("relay_pid"),
                            generation=payload.get("generation"),
                            slurm_job_id=payload.get("slurm_job_id"),
                        )
                    except jobcore.JobError as exc:
                        log.debug(
                            "job %s: readiness was not applied: %s", job_id, exc
                        )
                        updated = manager.store.try_load_record(job_id) or updated
                else:
                    updated = manager.store.try_load_record(job_id) or updated
            else:
                updated = current
            if updated.state == jobcore.TERMINAL:
                await self._cleanup_job_resources(job_id, reason="job terminal")
            return updated
        finally:
            if updated is not None and updated.state == jobcore.TERMINAL:
                self._job_last_polled.pop(job_id, None)
            else:
                self._job_last_polled[job_id] = self._job_clock()

    async def refresh_job_if_stale(self, job_id: str) -> "jobcore.JobRecord":
        """Refresh one job on demand when its observation is stale."""
        async with self._job_poll_lock(job_id):
            manager = self._ensure_jobs()
            record = manager.store.load_record(job_id)
            if record.state == jobcore.TERMINAL or not record.slurm_job_id:
                return record
            last = self._job_last_polled.get(job_id)
            if (
                last is not None
                and self._job_clock() - last < self.job_poll_interval
            ):
                return record
            return await self._poll_one_locked(job_id)

    async def refresh_jobs_if_stale(
        self, client: Client, target: str | None = None
    ) -> None:
        """Refresh every visible active job on an explicit status request."""
        self._ensure_jobs()
        filter_selector: str | None = None
        physical_target = target
        require_visible_record = False
        if target is not None:
            snapshot = self._policy_snapshot()
            if self._selector_is_alias(snapshot, target):
                resolved, _grant, authorized = (
                    self._preset_selector_authorization(
                        snapshot, client, target
                    )
                )
                if resolved is None:
                    raise PolicyError(
                        "not_found",
                        "the requested object is not available",
                    )
                # Stored schema-4 identity, not the current alias definition,
                # selects the retargeted record's physical target.
                physical_target = None
                filter_selector = target
                require_visible_record = not authorized
            elif (
                target not in self.config.targets
                and self._stored_alias_records_exist(target)
            ):
                physical_target = None
                filter_selector = target
                require_visible_record = True
            else:
                target_cfg = self.config.targets.get(target)
                if target_cfg is None or not self._client_may_access_target(
                    client, target
                ):
                    raise PolicyError(
                        "not_found",
                        "the requested object is not available",
                    )
        refreshed_any = False
        for record in self.job_store.scan():  # type: ignore[union-attr]
            if physical_target is not None and record.target != physical_target:
                continue
            if filter_selector is not None and (
                self._record_stored_preset_alias(record) != filter_selector
            ):
                continue
            if not self._record_has_preset_identity(record) and not client.may_access(
                record.target
            ):
                continue
            if not self._job_record_visible(client, record):
                continue
            if record.kind == "shared":
                refreshed_any = True
                await self.refresh_job_if_stale(record.job_id)
            elif client.is_admin or record.owner_client_id == client.client_id:
                refreshed_any = True
                await self.refresh_job_if_stale(record.job_id)
        if filter_selector is not None and require_visible_record and not refreshed_any:
            raise PolicyError(
                "not_found", "the requested object is not available"
            )

    # -- allocation resolution --------------------------------------------
    @staticmethod
    def _allocation_configured(target: TargetConfig) -> bool:
        return (
            target.node is not None
            or target.allocation is not None
            or target.slurm is not None
        )

    @staticmethod
    def _env_configured(target: TargetConfig) -> bool:
        return (
            target.node is not None
            or target.allocation is not None
            or target.slurm is not None
            or target.container is not None
            or target.bundle is not None
        )

    def _resolve_allocation(
        self, target: TargetConfig, overrides: dict[str, Any] | None
    ) -> tuple[Any, dict[str, str]]:
        """Resolve plan, per-stage args and the provision environment.

        Overrides resolve before mapping: they are validated by
        :func:`compute_plan`, which also re-checks mapping/manual conflicts.
        An override on a target with no ``node``/``allocation``/``slurm`` block
        is refused, so a missing mapping can never be mistaken for successful
        enforcement.  Raises :class:`ConfigError` (HTTP 400 at the edge).
        """
        if overrides and not self._allocation_configured(target):
            raise ConfigError(
                f"target {target.name!r} has no Slurm allocation configuration; "
                "--set overrides cannot be applied (configure [node], "
                "[allocation] or [slurm] first)"
            )
        validate_conflicts(target)
        plan = compute_plan(target, overrides)
        sbatch, srun = render_args(target, plan)
        provision_env = build_provision_env(target, plan, sbatch, srun)
        return plan, provision_env

    def _target_provision_env(self, target: TargetConfig) -> dict[str, str]:
        """The ``COMPUTEMCP_*`` contract for a target, best-effort.

        Shared by the connect and close paths so a bundle target gets the same
        environment in both and cannot drift.  For a target whose allocation
        cannot be resolved (for example a bundle with no node/allocation block,
        or a plan error) a minimal dict with the system and container fields is
        returned rather than raising: close/connect are advisory and must not
        crash teardown.
        """
        try:
            _, provision_env = self._resolve_allocation(target, None)
            return provision_env
        except (ConfigError, ValueError):
            pass
        env: dict[str, str] = {"COMPUTEMCP_SYSTEM": target.name}
        env.update(_container_env_fields(target))
        return env

    # -- state machine -----------------------------------------------------
    async def ensure_connected(
        self, name: str, *, client: Client | None = None
    ) -> TargetRuntime:
        if client is None:
            client = (
                self._session_client.get()
                or self._file_client.get()
                or self._operation_client.get()
            )
        route_only = False
        reopened = False
        async with self._lock(name):
            target = self._target(name)
            runtime = self.runtimes[name]
            self._check_route_control(
                target,
                client,
                "connect",
                route_live=self._route_control_route_live(target, runtime),
            )
            # Any canonical/policy-enabled Slurm target (including a bundle-less
            # route-only stub) is route-open only here.  It must never fall
            # through to the legacy provision path: provision_command could
            # allocate or start a container outside queue/pool admission and
            # the durable job registry.
            policy_target = self._policy_enabled_target(name)
            if self._is_multijob(target) or self._route_only_slurm_target(
                target
            ) or policy_target:
                route_only = True
                was_live = self._target_connected_live(target, runtime)
                await self._open_slurm_route_locked(target, runtime, None)
                reopened = not was_live and self._target_connected_live(
                    target, runtime
                )
            else:
                if runtime.state == "connected":
                    # A live target is by definition no longer awaiting a
                    # factor, so clear a flag left over from a failed
                    # interactive attempt or a previous loss.  Otherwise the
                    # stale flag could mask a real dial failure.
                    if target.transport.kind == "direct":
                        runtime.awaiting_factor = False
                        return runtime
                    if runtime.tunnel and runtime.tunnel.is_alive():
                        runtime.awaiting_factor = False
                        return runtime
                    self._mark_lost(runtime, "tunnel connection closed")
                # Recovery/automatic reconnect must retain the resolved settings
                # instead of silently reverting to the configured defaults.
                return await self._connect_locked(
                    target,
                    runtime,
                    overrides=(runtime.resolved_overrides or None),
                )
        if route_only:
            self._ensure_jobs()
            if reopened:
                await self._reattach_ready_jobs(name)
            return runtime
        raise AssertionError("unreachable")

    async def _connect_locked(
        self,
        target: TargetConfig,
        runtime: TargetRuntime,
        factor: str | None = None,
        *,
        overrides: dict[str, Any] | None = None,
    ) -> TargetRuntime:
        if self._policy_enabled_target(target.name) or self._route_only_slurm_target(
            target
        ):
            # Defense in depth: legacy provisioning must never run for a managed
            # Slurm target, even if a caller reaches _connect_locked directly.
            raise PolicyError(
                "unsupported",
                "legacy provisioning is disabled for managed Slurm targets",
            )
        if self._needs_factor(target, factor):
            # Fail closed before dialing.  Without a factor the route login is
            # guaranteed to fail, and every such attempt counts as a failed
            # authentication at the site.  Only connect/open paths may supply
            # the per-request factor.
            runtime.awaiting_factor = True
            runtime.last_error = (
                "interactive authentication required; run "
                f"'target-connect --2fa {target.name}'"
            )
            raise InteractiveAuthRequired(target.name)
        # Invalidate any container dial that already passed ensure_connected.
        runtime.route_epoch += 1
        epoch = runtime.route_epoch
        runtime.state = "connecting"
        runtime.last_error = None
        provision_env: dict[str, str] | None = None
        plan = None
        if self._env_configured(target) or overrides:
            try:
                plan, provision_env = self._resolve_allocation(target, overrides)
            except (ConfigError, ValueError) as exc:
                # A bad override must not wedge the runtime in "connecting":
                # record the failure and re-raise (the HTTP layer maps it to 400).
                runtime.state = "failed"
                runtime.last_error = str(exc)
                raise
        connect_kwargs: dict[str, Any] = {"factor": factor}
        if provision_env is not None:
            # Only allocation/container targets carry the environment contract;
            # every other target keeps the exact previous call shape.
            connect_kwargs["provision_env"] = provision_env
        try:
            tunnel = await self.tunnels.connect(
                target,
                on_route=lambda route, exc: log.debug("route %s failed: %s", route, exc),
                **connect_kwargs,
            )
        except TunnelError as exc:
            runtime.state = "failed"
            runtime.last_error = str(exc)
            runtime.active_route = None
            runtime.local_port = None
            raise
        if (
            runtime.route_epoch != epoch
            or self.runtimes.get(target.name) is not runtime
        ):
            with contextlib.suppress(Exception):
                await tunnel.stop()
            raise _RouteChangedDuringDial(
                f"target {target.name!r} config changed during connect"
            )
        replaced = runtime.tunnel
        runtime.tunnel = tunnel
        if replaced is not None:
            # A silent container was provisioned again; see _check_environment.
            await replaced.stop()
            self._release_tunnel(replaced)
        runtime.active_route = tunnel.route
        runtime.local_port = tunnel.local_port
        # Endpoint lifecycle: after a successful provision (or a static direct
        # transport) the freshly resolved endpoint is authoritative for this
        # connect.  A re-provision on refresh/recovery re-resolves it here, so
        # ``runtime.provisioned_endpoint`` always mirrors the latest successful
        # provision rather than a stale port from a previous allocation.  The
        # cached container connection is keyed to the endpoint and dropped by
        # the backend when the port changes (see SSHBackend.connection).
        if tunnel.provisioned_endpoint is not None:
            host, port = tunnel.provisioned_endpoint
            runtime.provisioned_endpoint = f"{host}:{port}"
        else:
            runtime.provisioned_endpoint = None
        if plan is not None:
            runtime.resolved_plan = plan_summary(target, plan)
            runtime.resolved_overrides = dict(plan.overrides)
        else:
            runtime.resolved_plan = None
            runtime.resolved_overrides = {}
        runtime.connected_since = datetime.now(timezone.utc)
        runtime.needs_refresh = False
        runtime.backoff = 0.0
        if target.native_access:
            log.warning(
                "target %s: native_access enabled; exec/PTY/SFTP run with "
                "unsandboxed host privileges on the target account",
                target.name,
            )
        runtime.state = "connected"
        runtime.recoverable = True
        runtime.applied_target = target
        runtime.route_invalidated_by_reload = False
        # A successful connect resolves any outstanding factor: the invariant
        # after this point is ``state == "connected"`` and
        # ``awaiting_factor is False`` together.
        runtime.awaiting_factor = False
        runtime.silent_since = None
        runtime.last_used = asyncio.get_running_loop().time()
        self._restore_siblings(target)
        return runtime

    def _restore_siblings(self, target: TargetConfig) -> None:
        """Reconnect the environments that lost the login ``target`` renewed."""
        self.runtimes[target.name].restore = False
        if target.login is None:
            return
        for name, runtime in self.runtimes.items():
            sibling = self.config.targets.get(name)
            if runtime.restore and sibling and sibling.login == target.login:
                runtime.restore = False
                asyncio.create_task(self._safe_connect(name))

    def _release_tunnel(self, tunnel: Any) -> None:
        """Release a reserved loopback port for a legacy forwarding tunnel.

        A :class:`~compute_mcp.tunnel.JobRouteTunnel` owns its per-job forward
        ports itself and releases them in ``stop``/``close_job_forward``; only a
        ``RouteTunnel`` has one ``local_port`` tracked by the manager.
        """
        if hasattr(tunnel, "local_port"):
            self.tunnels.release(tunnel)

    def _mark_lost(self, runtime: TargetRuntime, reason: str) -> None:
        # Invalidate any container dial that captured the lost route.
        runtime.route_epoch += 1
        tunnel = runtime.tunnel
        if tunnel is not None:
            runtime.tunnel = None
            self._release_tunnel(tunnel)
            # Close the lost tunnel (or give up its login lease) even when the
            # target has no shared login.  Direct job transport owns per-job
            # forwarding listeners and ports on this object; dropping the
            # reference without stopping it would leak them across reconnects.
            asyncio.create_task(tunnel.stop())
        runtime.state = "disconnected"
        runtime.account_home = None
        runtime.active_route = None
        runtime.local_port = None
        # Drop the endpoint so a recovery that skips re-provision (static
        # transport) does not dial a no-longer-published port; a re-provision
        # re-resolves it in ``_connect_locked``.
        runtime.provisioned_endpoint = None
        runtime.last_error = reason
        runtime.connected_since = None

    async def connect_target(
        self,
        name: str,
        factor: str | None = None,
        *,
        overrides: dict[str, Any] | None = None,
        client: Client | None = None,
    ) -> dict:
        """Connect a target, preserving the legacy non-Slurm behaviour.

        For a managed multi-job Slurm target ``target-connect`` is route-only
        like ``target-open``: it opens or recovers the route and reconciles
        jobs, never creates or starts the shared job, and never returns the
        shared-job ``pending`` state.  Use ``target-shared`` to create or reuse
        the shared job.  Legacy non-Slurm targets keep the full connect path.
        """
        self._deny_alias_operation(name, client, "connect")
        target = self._target(name)
        self._check_route_control(
            target,
            client,
            "connect",
            route_live=self._route_control_route_live(
                target, self.runtimes.get(name)
            ),
        )
        if self._route_only_slurm_target(target):
            if overrides:
                raise PolicyError(
                    "invalid_request",
                    "overrides are not permitted on target-connect for a managed target",
                )
            result = await self.open_target(name, factor=factor, client=client)
            result["state"] = self.runtimes[name].state
            result["route_state"] = result["state"]
            return result
        if self._policy_enabled_target(name) and overrides:
            self._managed_plan(
                name,
                client,
                overrides=overrides,
                mode="preview",
            )
        async with self._lock(name):
            # Re-read under the lock so a concurrent config publication cannot
            # leave this request dialing the previous target definition.
            target = self._target(name)
            runtime = self.runtimes[name]
            self._check_route_control(
                target,
                client,
                "connect",
                route_live=self._route_control_route_live(target, runtime),
            )
            if runtime.state == "connected":
                if overrides:
                    # A connect with overrides on a live target must not
                    # silently tear down or silently accept a different
                    # allocation: compare the effective settings and require an
                    # explicit refresh when they differ.
                    plan, _ = self._resolve_allocation(target, overrides)
                    new_sig = plan_signature(plan_summary(target, plan))
                    if new_sig != plan_signature(runtime.resolved_plan):
                        result = runtime.public(
                            self.sessions.count_for_target(name)
                        )
                        result["needs_refresh"] = True
                        result["warning"] = (
                            "requested allocation settings differ from the "
                            f"active allocation for target {name!r}; run "
                            f"'target-refresh {name} --set ...' to apply them"
                        )
                        return result
                    # Effective settings are equal: no-op, allocation preserved.
                return runtime.public(self.sessions.count_for_target(name))
            warning = self._factor_warning(target, factor)
            if self._needs_factor(target, factor):
                return self._interactive_skip(runtime)
            if warning is not None:
                factor = None  # key-only downstream
            await self._connect_locked(
                target, runtime, factor=factor, overrides=overrides
            )
            result = runtime.public(self.sessions.count_for_target(name))
        if warning:
            result["warning"] = warning
        return result

    def _require_live_route(self, name: str, action: str) -> TargetRuntime:
        """Return the target runtime or refuse a command needing a login.

        Opening the route is a separate operator action (``target-open`` for a
        multi-job Slurm target, ``target-connect`` for a legacy target).  The
        commands that run on an existing route never dial a new connection.
        """
        target = self._target(name)
        runtime = self.runtimes.get(name)
        if runtime is None or not self._target_connected_live(target, runtime):
            factor = " --2fa" if target.interactive_auth else ""
            raise TunnelError(
                f"target {name!r}: {action} requires a live route connection; "
                f"run 'target-open {name}{factor}' first"
            )
        return runtime

    async def refresh_target(
        self,
        name: str,
        *,
        overrides: dict[str, Any] | None = None,
        client: Client | None = None,
    ) -> dict:
        """Refresh a target over its existing live connection.

        Refresh never creates a new login or prompts for a second factor.  If
        the connection is gone, use ``target-open`` (multi-job Slurm route) or
        ``target-connect`` (legacy target) to establish a fresh one.
        """
        self._deny_alias_operation(name, client, "refresh")
        async with self._lock(name):
            # Re-read the target and re-check the operator-only route gate
            # under the target lock so a concurrent apply_config that turns it
            # into a route-only target cannot slip past the HTTP pre-check.
            target = self._target(name)
            self._check_route_control(target, client, "refresh")
            if self._route_only_slurm_target(target):
                if overrides and self._policy_enabled_target(name):
                    raise PolicyError(
                        "invalid_request",
                        "overrides are not permitted on refresh for a managed target",
                    )
                # Route-only refresh: keep the existing authenticated route and
                # reattach ready jobs.  It never scancels, so private and shared
                # jobs survive.  Replacing a shared job is a separate explicit
                # operator action.  A route/config change closes the stale
                # tunnel and redials the new target instead of reusing it.
                if self._is_multijob(target):
                    self._ensure_jobs()
                runtime = self.runtimes[name]
                stale_tunnel = (
                    runtime.tunnel
                    if runtime.tunnel is not None
                    and not self._tunnel_matches_target(runtime.tunnel, target)
                    else None
                )
                if stale_tunnel is not None:
                    runtime.route_epoch += 1
                    self.backend.invalidate_target(name)
                    self._clear_runtime_route(runtime)
                    runtime.state = "disconnected"
                    runtime.route_invalidated_by_reload = True
                    await self._teardown_target_connection(
                        name,
                        runtime,
                        stale_tunnel,
                        reason="target config changed",
                    )
                needs_redial = stale_tunnel is not None or (
                    runtime.route_invalidated_by_reload
                    and not self._target_connected_live(target, runtime)
                )
                if needs_redial and not self._needs_factor(target, None):
                    await self._open_slurm_route_locked(target, runtime, None)
                else:
                    try:
                        self._require_live_route(name, "refresh")
                    except TunnelError as exc:
                        if self._policy_enabled_target(name):
                            raise PolicyError("route_closed", str(exc)) from exc
                        raise
                if self._is_multijob(target):
                    await self._reattach_ready_jobs(name)
                result = self.public_status(name, client=client)
                if self._is_multijob(target):
                    shared = self._active_shared_record(name)
                    if shared is not None:
                        visible = (
                            client is None
                            or not self._policy_enabled_target(name)
                            or self._job_record_visible(client, shared)
                        )
                        result["shared_job_id"] = shared.job_id if visible else None
                    else:
                        result["shared_job_id"] = None
                return result
            if self._policy_enabled_target(name) and overrides:
                self._managed_plan(
                    name,
                    client,
                    overrides=overrides,
                    mode="preview",
                )
            runtime = self.runtimes[name]
            # Validate/resolve first.  A bad override must raise for a healthy
            # target without touching the tunnel, state or allocation.
            effective = (
                overrides
                if overrides is not None
                else (runtime.resolved_overrides or None)
            )
            plan = None
            provision_env: dict[str, str] | None = None
            if effective or self._env_configured(target):
                plan, provision_env = self._resolve_allocation(target, effective)

            direct = target.transport.kind == "direct"
            live = self._target_connected_live(target, runtime)
            stale_tunnel = (
                runtime.tunnel
                if live
                and not direct
                and runtime.tunnel is not None
                and not self._tunnel_matches_target(runtime.tunnel, target)
                else None
            )
            if stale_tunnel is not None:
                runtime.route_epoch += 1
                self.backend.invalidate_target(name)
                self._clear_runtime_route(runtime)
                runtime.state = "disconnected"
                runtime.route_invalidated_by_reload = True
                await self._teardown_target_connection(
                    name,
                    runtime,
                    stale_tunnel,
                    reason="target config changed",
                )
                live = False
            retained = (
                live
                and not direct
                and runtime.tunnel is not None
                and runtime.tunnel.connection is not None
            )

            if retained:
                # A usable authenticated login connection is reused.
                await self._refresh_live_tunnel(
                    name, target, runtime, plan, effective, provision_env
                )
            elif direct and live:
                # Direct-transport targets have no route login to preserve;
                # refresh may reconnect the container directly while the
                # target is already connected.
                runtime.route_epoch += 1
                try:
                    await self._run_close_command(name)
                except TunnelError as exc:
                    runtime.last_error = str(exc)
                    raise
                await self._stop_locked(name)
                await self.backend.disconnect(name)
                await self.sessions.close_for_target(name, reason="refresh")
                await self._connect_locked(
                    target, runtime, factor=None, overrides=effective
                )
            elif (
                not direct
                and runtime.route_invalidated_by_reload
                and not self._needs_factor(target, None)
            ):
                # The reload dropped the old route; explicit refresh may
                # re-establish it with the new target config.
                runtime.route_epoch += 1
                self._clear_runtime_route(runtime)
                await self._connect_locked(
                    target, runtime, factor=None, overrides=effective
                )
            else:
                factor = " --2fa" if target.interactive_auth else ""
                raise TunnelError(
                    f"target {name!r}: refresh requires an existing live "
                    f"connection; run 'target-connect {name}{factor}' to "
                    "establish one"
                )
            result = runtime.public(self.sessions.count_for_target(name))
        return result

    async def _refresh_live_tunnel(
        self,
        name: str,
        target: TargetConfig,
        runtime: TargetRuntime,
        plan,
        effective: dict[str, Any] | None,
        provision_env: dict[str, str] | None,
    ) -> None:
        """Re-provision over the retained login connection and adopt it.

        The old forward is fenced and every accepted direct-tcpip channel is
        closed and awaited before the close/provision session is opened, so a
        login node with ``MaxSessions=1`` cannot reject the refresh.  No factor
        is consumed and no second allocation is started.
        """
        old_tunnel = runtime.tunnel
        assert old_tunnel is not None
        route = runtime.active_route or old_tunnel.route
        if route is None:
            raise TunnelError(
                f"target {name!r}: no active route to refresh"
            )
        # The retained listener is bound to the old tunnel's port.  Fence it
        # before rebinding; reusing that exact port keeps clients and the
        # reservation consistent.
        local_port = self.tunnels.reserve_local_port(old_tunnel.local_port)
        runtime.state = "refreshing"
        runtime.route_epoch += 1
        epoch = runtime.route_epoch
        stage = "fence"
        new_tunnel: RouteTunnel | None = None
        try:
            await old_tunnel.fence_forward()
            stage = "sessions"
            await self.sessions.close_for_target(name, reason="refresh")
            await self.backend.disconnect(name)
            stage = "drain"
            await old_tunnel.drain_forwarded_channels()
            stage = "close"
            await self._run_close_command(name)
            stage = "provision"
            try:
                new_tunnel = await self.tunnels.reprovision_on_route(
                    target,
                    route,
                    local_port,
                    target.transport,
                    old_tunnel.connection,
                    provision_env,
                )
            except ForwardError:
                stage = "forward"
                raise
            if runtime.route_epoch != epoch:
                raise TunnelError("target config changed during refresh")
            stage = "adopt"
            runtime.tunnel = new_tunnel
            runtime.active_route = new_tunnel.route
            runtime.local_port = new_tunnel.local_port
            if new_tunnel.provisioned_endpoint is not None:
                host, port = new_tunnel.provisioned_endpoint
                runtime.provisioned_endpoint = f"{host}:{port}"
            else:
                runtime.provisioned_endpoint = None
            if plan is not None:
                runtime.resolved_plan = plan_summary(target, plan)
                runtime.resolved_overrides = dict(plan.overrides)
            else:
                runtime.resolved_plan = None
                runtime.resolved_overrides = (
                    dict(effective) if effective is not None else {}
                )
            runtime.connected_since = datetime.now(timezone.utc)
            runtime.needs_refresh = False
            runtime.backoff = 0.0
            runtime.last_error = None
            runtime.state = "connected"
            runtime.recoverable = True
            runtime.applied_target = target
            runtime.route_invalidated_by_reload = False
            runtime.awaiting_factor = False
            runtime.route_epoch += 1
        except Exception as exc:  # noqa: BLE001 - classified and re-raised below
            message = f"refresh {stage} stage failed: {exc}"
            await self._fail_live_refresh(
                name, target, runtime, old_tunnel, new_tunnel, local_port, message
            )
            raise TunnelError(message) from exc

    async def _fail_live_refresh(
        self,
        name: str,
        target: TargetConfig,
        runtime: TargetRuntime,
        old_tunnel: RouteTunnel,
        new_tunnel: RouteTunnel | None,
        local_port: int,
        message: str,
    ) -> None:
        """Leave an accurate, recoverable failed state after a live refresh."""
        log.warning("target %s: %s", name, message)
        runtime.state = "failed"
        runtime.last_error = message
        runtime.account_home = None
        runtime.active_route = None
        runtime.local_port = None
        runtime.provisioned_endpoint = None
        runtime.connected_since = None
        runtime.awaiting_factor = target.interactive_auth
        # The retained connection may already be dead.  Close only what this
        # refresh still owns, then release the port.  A later explicit
        # target-open/connect (with --2fa when required) may retry.
        if new_tunnel is not None and new_tunnel is not old_tunnel:
            with contextlib.suppress(Exception):
                await new_tunnel.stop()
        with contextlib.suppress(Exception):
            await old_tunnel.stop()
        runtime.tunnel = None
        self.tunnels.release_local_port(local_port)

    def _preview_budgets(
        self,
        remaining: Mapping[str, Any],
        preset_entry: Any,
        writable_concurrency: int | None = None,
    ) -> dict[str, Any]:
        return {
            "target": remaining.get("job_slots"),
            "queue": remaining.get("queue_slots"),
            "environment": remaining.get("environment_slots"),
            "preset": preset_entry,
            "preset_slots": preset_entry,
            "pool": remaining.get("pool"),
            "writable_concurrency": writable_concurrency,
            "queue_behavior": (
                "serialized" if writable_concurrency == 1 else "parallel"
            ),
        }

    def _preview_managed_target(
        self,
        name: str,
        *,
        overrides: Mapping[str, Any] | None,
        root_mode: str | None,
        clean_home: str | None,
        client: Client | None,
        queue: str | None,
        walltime: str | None,
        kind: str,
        environment: str | None = None,
        supplied_fields: frozenset[str] | None = None,
        raw_supplied: Mapping[str, object] | None = None,
        run_mode: str | None = None,
        prepared_sandbox: bool | None = None,
        command: object = None,
        env: Mapping[str, str] | None = None,
        cwd: str | None = None,
        workspace_scope: str | None = None,
        workspace_mode: str | None = None,
        workspace_capable: bool | None = True,
        data_handles: object = None,
    ) -> dict:
        if kind not in ("private", "shared"):
            raise PolicyError("invalid_request", "kind must be 'private' or 'shared'")
        snapshot = self._policy_snapshot()
        resolution = None
        if self._selector_is_alias(snapshot, name):
            resolution = self._resolve_alias_selector(
                snapshot,
                client,
                name,
                kind=kind,
                mode="preview",
                operation="preview",
            )
        physical_name = (
            resolution.physical_target if resolution is not None else name
        )
        target = self._require_known_target(physical_name)
        plan, _request, _effective, snapshot, resolution = (
            self._managed_plan_resolved(
                name,
                client,
                kind=kind,
                queue=queue,
                environment=environment,
                walltime=walltime,
                overrides=overrides,
                root_mode=root_mode,
                clean_home=clean_home,
                mode="preview",
                snapshot=snapshot,
                resolution=resolution,
                supplied_fields=supplied_fields,
                raw_supplied=raw_supplied,
                run_mode=run_mode,
                prepared_sandbox=prepared_sandbox,
                command=command,
                env=env,
                cwd=cwd,
                workspace_scope=workspace_scope,
                workspace_mode=workspace_mode,
                data_handles=data_handles,
            )
        )
        if kind == "shared" and not self._shared_use_allowed_for_principal(
            plan.principal, physical_name
        ):
            raise PolicyError("operation_denied", "shared access is not permitted")
        runtime = self.runtimes[physical_name]
        summary = dict(slurm_plan_summary(plan))
        preview_data_mounts: list[dict[str, Any]] = []
        if getattr(plan, "data_handles", ()):
            evidence = self._data_evidence_by_digest.get(
                getattr(plan, "data_plan_digest", None) or "", ()
            )
            preview_data_mounts = gd.project_preview_data_mounts(
                self, plan, client, evidence
            )
            if "data_mounts" in summary:
                summary["data_mounts"] = [
                    dict(item) for item in preview_data_mounts
                ]
        preset_alias = (
            getattr(resolution, "preset_alias", None)
            if resolution is not None
            else getattr(plan, "preset_alias", None)
        )
        binding = getattr(resolution, "binding", None) if resolution is not None else None
        preset_locks = dict(
            getattr(binding, "locks", None)
            or getattr(plan, "preset_locks", {})
            or {}
        )
        preset_binding_digest = (
            getattr(binding, "binding_digest", None)
            if binding is not None
            else getattr(plan, "preset_binding_digest", None)
        )
        preset_lock_digest = (
            getattr(binding, "lock_digest", None)
            if binding is not None
            else getattr(plan, "preset_lock_digest", None)
        )
        if resolution is not None or preset_alias is not None:
            summary.update(
                {
                    "selector": name,
                    "preset": preset_alias,
                    "preset_locks": dict(preset_locks),
                    "preset_binding_digest": preset_binding_digest,
                    "preset_lock_digest": preset_lock_digest,
                }
            )
        effective_root = plan.root_mode or target.root_mode
        preview_writable_concurrency: int | None
        if getattr(plan, "prepared_sandbox", False):
            preview_writable_concurrency = None
        else:
            preview_writable_concurrency = writable_concurrency_for_plan(
                snapshot, plan
            )
        if kind == "shared":
            home = None
        else:
            source_home = (
                clean_home if clean_home is not None else target.clean_home
            )
            home = (
                self._resolve_clean_home(
                    source_home,
                    target=target,
                    client_id=plan.principal,
                )
                if source_home is not None
                else None
            )
        store_snapshot: jobcore.JobStoreSnapshot | None = None
        state_unavailable = False
        if self.job_store is not None:
            try:
                store_snapshot = self.job_store.snapshot()
            except Exception:  # noqa: BLE001 - fail closed on unreadable state
                store_snapshot = None
            state_unavailable = (
                store_snapshot is None or not store_snapshot.complete
            )
        record_list: list[Any] = (
            list(store_snapshot.records)
            if store_snapshot is not None and store_snapshot.complete
            else []
        )
        shared_reuse: Any = False
        conflict = False
        active_shared = (
            []
            if state_unavailable
            else self._active_shared_records(
                physical_name, records=record_list
            )
        )
        if active_shared and self._shared_use_allowed_for_principal(
            plan.principal, physical_name
        ):
            active = active_shared[-1]
            matches = self._shared_record_matches_plan(
                active, plan, workspace_capable=workspace_capable
            )
            shared_reuse = active.job_id if matches else False
            conflict = not matches
        if state_unavailable:
            remaining: dict[str, Any] = {
                "unavailable": True,
                "code": "state_corrupt",
            }
            quota_available = False
        else:
            remaining = self._quota_remaining(
                snapshot,
                plan.principal,
                plan,
                records=record_list,
            )
            quota_available = self._quota_fits(plan, remaining)
        preset_entry = (
            remaining.get("preset_slots")
            if isinstance(remaining.get("preset_slots"), Mapping)
            else None
        )
        if state_unavailable:
            usage = jobcore.unavailable_usage_report()
        elif store_snapshot is not None:
            usage_records = (
                store_snapshot
                if isinstance(store_snapshot, jobcore.JobStoreSnapshot)
                else record_list
            )
            usage = jobcore.usage_report(
                snapshot,
                usage_records,
                plan.principal,
                physical_name,
            )
        else:
            usage = jobcore.usage_report(
                snapshot, [], plan.principal, physical_name
            )
        rendered = plan.rendered
        script = rendered.sbatch_script or b""
        allocation_args = summary.get("args") or {}
        sbatch_args = list(allocation_args.get("sbatch") or [])
        srun_args = list(allocation_args.get("srun") or [])
        result = {
            "target": physical_name,
            "selector": name,
            "physical_target": physical_name,
            "preset": preset_alias,
            "preset_locks": dict(preset_locks),
            "preset_binding_digest": preset_binding_digest,
            "preset_lock_digest": preset_lock_digest,
            "connected": runtime.state == "connected",
            "planned": summary,
            "effective_plan": summary,
            "kind": plan.kind,
            "queue": plan.queue,
            "partition": plan.partition,
            "resources": summary.get("resources"),
            "node_shape": summary.get("node_shape"),
            "association": summary.get("association"),
            "walltime_minutes": plan.walltime_minutes,
            "plan_digest": plan.plan_digest,
            "policy_revision": plan.policy_revision,
            "rendered": {
                "sbatch_argv": list(rendered.sbatch_argv),
                "srun_argv": list(rendered.srun_argv),
                "renderer_revision": rendered.renderer_revision,
                "plan_digest": rendered.plan_digest,
                "mode": "submit",
                "sbatch_script_sha256": (
                    "sha256:" + hashlib.sha256(script).hexdigest()
                    if script
                    else None
                ),
            },
            "sbatch_args": sbatch_args,
            "srun_args": srun_args,
            "provision_env": self._sanitized_preview_env(target, plan),
            "root_mode": effective_root,
            "home": home,
            "clean_home": home,
            "shared_reuse": shared_reuse,
            "settings_conflict": conflict,
            "quota_available": quota_available,
            "quota_remaining": remaining,
            "budgets": self._preview_budgets(
                remaining, preset_entry, preview_writable_concurrency
            ),
            "writable_concurrency": preview_writable_concurrency,
            "queue_behavior": (
                "serialized"
                if preview_writable_concurrency == 1
                else "parallel"
            ),
            "would_emit": {
                "sbatch": sbatch_args,
                "srun": srun_args,
                "not_emitted": list(summary.get("not_emitted", []) or []),
            },
        }
        if "queue_limits" in summary:
            result["queue_limits"] = summary["queue_limits"]
        if getattr(plan, "run_mode", None) == "headless":
            result["run_mode"] = "headless"
        if getattr(plan, "workspace_scope", None) is not None:
            result["workspace"] = {
                "scope": plan.workspace_scope,
                "mode": plan.workspace_mode,
                "mount_path": "/computemcp/workspace",
            }
        elif getattr(plan, "kind", None) == "shared" and workspace_capable is True:
            result["workspace"] = {
                "scope": "shared",
                "mode": "rw",
                "mount_path": "/computemcp/workspace",
            }
        if getattr(plan, "prepared_sandbox", False):
            result["prepared_sandbox"] = True
        result.update(
            {
                "environment": plan.environment,
                "deployment_id": plan.deployment_id,
                "deployment_digest": plan.deployment_digest,
                "recipe_build_revision": plan.recipe_build_revision,
                "available_root_modes": dict(
                    getattr(plan, "available_root_modes", {}) or {}
                ),
                "defaults_origin": dict(plan.defaults_origin),
                "requested_selectors": summary.get(
                    "requested_selectors", {}
                ),
                "usage": usage,
            }
        )
        if getattr(plan, "data_handles", ()):
            result["data_handles"] = list(plan.data_handles)
            result["data_mounts"] = [
                dict(item) for item in preview_data_mounts
            ]
        return result

    def preview_target(
        self,
        name: str,
        overrides: dict[str, Any] | None = None,
        *,
        root_mode: str | None = None,
        clean_home: str | None = None,
        client: Client | None = None,
        queue: str | None = None,
        environment: str | None = None,
        walltime: str | None = None,
        kind: str = "private",
        supplied_fields: frozenset[str] | None = None,
        raw_supplied: Mapping[str, object] | None = None,
        run_mode: str | None = None,
        prepared_sandbox: bool | None = None,
        command: object = None,
        env: Mapping[str, str] | None = None,
        cwd: str | None = None,
        workspace_scope: str | None = None,
        workspace_mode: str | None = None,
        workspace_capable: bool | None = True,
        data_handles: object = None,
    ) -> dict:
        """Pure allocation preview: no connection, no allocation, no state change.

        Returns the resolved plan summary, the per-stage rendered args, the
        provision environment contract and the job-selection fields the CLI
        renders: root mode, the resolved private home, shared-job reuse and
        conflict status, and remaining private quota.  For a connected target, a
        preview whose effective settings differ from the retained ones reports
        ``needs_refresh``; a plain connect and a preview never disturb the live
        allocation.
        """
        snapshot = self._policy_snapshot()
        if self._selector_is_alias(snapshot, name):
            return self._preview_managed_target(
                name,
                overrides=overrides,
                root_mode=root_mode,
                clean_home=clean_home,
                client=client,
                queue=queue,
                environment=environment,
                walltime=walltime,
                kind=kind,
                supplied_fields=supplied_fields,
                raw_supplied=raw_supplied,
                run_mode=run_mode,
                prepared_sandbox=prepared_sandbox,
                command=command,
                env=env,
                cwd=cwd,
                workspace_scope=workspace_scope,
                workspace_mode=workspace_mode,
                workspace_capable=workspace_capable,
                data_handles=data_handles,
            )
        target = self._target(name)
        runtime = self.runtimes[name]
        if self._policy_enabled_target(name):
            return self._preview_managed_target(
                name,
                overrides=overrides,
                root_mode=root_mode,
                clean_home=clean_home,
                client=client,
                queue=queue,
                environment=environment,
                walltime=walltime,
                kind=kind,
                supplied_fields=supplied_fields,
                raw_supplied=raw_supplied,
                run_mode=run_mode,
                prepared_sandbox=prepared_sandbox,
                command=command,
                env=env,
                cwd=cwd,
                workspace_scope=workspace_scope,
                workspace_mode=workspace_mode,
                workspace_capable=workspace_capable,
                data_handles=data_handles,
            )
        normalized_data_handles = self._normalize_plan_data_handles(data_handles)
        if normalized_data_handles:
            raise DataAccessError(
                "data_capability_missing",
                "data_handles require a managed Slurm container target",
                409,
            )
        for key, value in (
            ("queue", queue),
            ("environment", environment),
            ("walltime", walltime),
            ("run_mode", run_mode),
            ("prepared_sandbox", prepared_sandbox),
            ("command", command),
            ("env", env),
            ("cwd", cwd),
            ("workspace", workspace_scope),
        ):
            if value is not None:
                raise PolicyError(
                    "invalid_request",
                    f"'{key}' requires a managed Slurm target",
                )
        plan, provision_env = self._resolve_allocation(target, overrides)
        sbatch, srun = render_args(target, plan)
        summary = plan_summary(target, plan)
        effective_root = root_mode or target.root_mode
        home = self._resolve_clean_home(
            clean_home if clean_home is not None else target.clean_home,
            target=target,
            client_id=client.client_id if client is not None else None,
        )
        multijob = self._is_multijob(target)
        shared = self._active_shared_record(name) if multijob else None
        params = {"set": dict(overrides)} if overrides else {}
        conflict = bool(
            shared is not None
            and _settings_signature(
                shared.parameters, shared.root_mode, shared.home
            )
            != _settings_signature(params, effective_root, home)
        )
        quota_available: bool | None = None
        if multijob and client is not None and self.quota is not None:
            quota_available = self.quota.available(client.client_id, name) > 0
        result = {
            "target": name,
            "connected": runtime.state == "connected",
            "planned": summary,
            "sbatch_args": list(sbatch),
            "srun_args": list(srun),
            "provision_env": provision_env,
            "root_mode": effective_root,
            "home": home,
            "clean_home": home,
            "shared_reuse": shared.job_id if shared is not None else False,
            "settings_conflict": conflict,
            "quota_available": quota_available,
            "would_emit": {
                "sbatch": list(sbatch),
                "srun": list(srun),
                "not_emitted": list(summary.get("not_emitted", [])),
            },
        }
        if runtime.state == "connected":
            new_sig = plan_signature(summary)
            if new_sig != plan_signature(runtime.resolved_plan):
                result["needs_refresh"] = True
                result["warning"] = (
                    "previewed allocation settings differ from the active "
                    f"allocation for target {name!r}; run 'target-refresh "
                    f"{name} --set ...' to apply them"
                )
        return result

    def _needs_factor(self, target: TargetConfig, factor: str | None) -> bool:
        """Whether connecting needs a second factor that was not supplied.

        An environment whose sibling already logged in needs none.
        """
        return (
            target.interactive_auth
            and factor is None
            and not self.tunnels.has_login(target)
        )

    def _factor_warning(self, target: TargetConfig, factor: str | None) -> str | None:
        """Return a user-facing warning for a mismatched factor, never the secret."""
        if not target.interactive_auth and factor is not None:
            message = (
                "second factor provided but target does not use "
                "interactive_auth; ignoring"
            )
            log.warning("target %s: %s", target.name, message)
            return message
        return None

    def _interactive_skip(self, runtime: TargetRuntime) -> dict:
        """Refuse a connect needing a factor without tearing anything down."""
        message = (
            "target requires interactive authentication; run "
            f"target-connect --2fa {runtime.name}"
        )
        log.warning("target %s: %s", runtime.name, message)
        runtime.awaiting_factor = True
        result = runtime.public(self.sessions.count_for_target(runtime.name))
        result["warning"] = message
        return result

    async def stop_target(
        self, name: str, *, client: Client | None = None
    ) -> dict:
        self._deny_alias_operation(name, client, "stop")
        async with self._lock(name):
            # Re-read config and re-check the operator-only route gate before
            # any teardown mutation; a concurrent apply_config reload cannot
            # promote the target to route-only after the HTTP pre-check.
            target = self._target(name)
            self._check_route_control(target, client, "stop")
            multijob = self._is_multijob(target)
            if multijob:
                # Slurm teardown detaches the route; cancellation is a job
                # operation.
                await self._detach_managed_jobs_for_target(name)
                await self._stop_locked(name)
            else:
                # Explicit stop and shutdown must still tear down local state
                # if the remote allocation cannot be released.
                try:
                    await self._run_close_command(name)
                except Exception as exc:  # noqa: BLE001 - best-effort stop boundary
                    log.warning("target %s: close_command failed: %s", name, exc)
                await self._stop_locked(name)
        await self.backend.disconnect(name)
        if multijob:
            await self._disconnect_jobs_for_target(name)
            await self.sessions.close_for_target(name, reason="target stopped")
            return self.public_status(name)
        await self.sessions.close_for_target(name, reason="target stopped")
        return self.runtimes[name].public(self.sessions.count_for_target(name))

    async def _run_close_command(self, name: str) -> None:
        """Run the target's trusted ``close_command`` on the live route.

        Failures propagate; only the explicit stop/shutdown caller may treat
        them as best-effort. Config-reload removal uses ``_stop_locked`` instead
        and must not release the allocation.
        """
        target = self.config.targets.get(name)
        if target is None:
            return
        # A bundle target without an explicit close_command releases the
        # allocation through the deployed helper's `stop` action, so do not
        # skip it merely because close_command is empty.
        if not target.close_command and target.bundle is None:
            return
        runtime = self.runtimes[name]
        tunnel = runtime.tunnel
        connection = tunnel.connection if tunnel is not None else None
        tunnel_alive = tunnel is not None and _tunnel_alive(tunnel)
        route = runtime.active_route or (
            target.transport.ssh_targets[0] if target.transport.ssh_targets else "direct"
        )
        # The derived bundle stop needs the provision path's COMPUTEMCP_* contract.
        provision_env = (
            self._target_provision_env(target) if target.bundle is not None else None
        )
        close_kwargs: dict[str, Any] = {}
        if provision_env is not None:
            close_kwargs["provision_env"] = provision_env

        if connection is not None and tunnel_alive:
            await self._run_close_on_connection(
                name, target, route, connection, close_kwargs
            )
            return

        # No live tunnel connection.  A tunnel object can outlive its liveness
        # (for example while the mux helper channel is closing), and its outer
        # connection may still carry a live session channel.  Wait a bounded
        # time for those channels to drain, matching the mux bootstrap rule
        # (``ssh_backend._wait_for_no_session_channels``).  While a channel
        # remains live, skip the advisory close instead of opening a second
        # authenticated dial that a ``MaxSessions=1`` login node could refuse
        # or fail2ban could punish.  Once drained we reuse the still-open stale
        # connection rather than dialing at all.
        if connection is not None:
            channels = getattr(connection, "_channels", None)
            if not await _wait_for_no_close_channels(connection):
                log.warning(
                    "target %s: close_command skipped, %d session channel(s) "
                    "still live on the stale route",
                    name,
                    len(channels) if isinstance(channels, dict) else 0,
                )
                return
            if not _connection_closed(connection):
                await self._run_close_on_connection(
                    name, target, route, connection, close_kwargs
                )
                return

        # A non-interactive lost route can be reopened for cleanup. Never
        # attempt a factor-less dial or a new allocation to recover a 2FA route.
        if target.transport.kind == "direct":
            raise TunnelError(f"target {name}: close_command has no live route connection")
        if self._needs_factor(target, None):
            raise TunnelError(
                f"target {name}: close_command needs a live authenticated route; "
                "manual cleanup required. Inspect and stop any existing remote allocation "
                "before reconnecting; a new connection may provision another allocation"
            )
        try:
            short_route = await self.tunnels.open_route_connection(
                target, route, connection_timeout=_CLOSE_ROUTE_TIMEOUT
            )
        except Exception as exc:  # noqa: BLE001 - preserve operation context
            raise TunnelError(f"target {name}: close_command route failed: {exc}") from exc
        try:
            await self._run_close_on_connection(
                name, target, route, short_route, close_kwargs
            )
        finally:
            await self._close_route_connection(short_route)

    async def _run_close_on_connection(
        self,
        name: str,
        target: TargetConfig,
        route: str,
        connection: Any,
        close_kwargs: dict[str, Any],
    ) -> None:
        """Run the close command, preserving operation context on failure."""
        try:
            await self.tunnels.run_close_command(
                target, route, connection=connection, **close_kwargs
            )
        except TunnelError:
            raise
        except Exception as exc:  # noqa: BLE001 - preserve operation context
            raise TunnelError(f"target {name}: close_command failed: {exc}") from exc

    async def _close_route_connection(self, connection: Any) -> None:
        """Close a short-lived route connection; failures are swallowed."""
        with contextlib.suppress(Exception):
            connection.close()
        with contextlib.suppress(Exception):
            await connection.wait_closed()

    async def _stop_locked(self, name: str) -> None:
        runtime = self.runtimes[name]
        runtime.route_epoch += 1
        if runtime.recovery_task is not None:
            runtime.recovery_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await runtime.recovery_task
            runtime.recovery_task = None
        await self._close_target_job_forwards(name)
        if runtime.tunnel is not None:
            await runtime.tunnel.stop()
            self._release_tunnel(runtime.tunnel)
        runtime.tunnel = None
        runtime.state = "disconnected"
        runtime.account_home = None
        runtime.active_route = None
        runtime.local_port = None
        # The allocation is gone, so the endpoint provisioned for it is stale.
        # Clear it here (the one place every teardown/refresh/removal passes
        # through); a reconnect re-resolves it from a fresh provision in
        # ``_connect_locked``.  This is what keeps a refresh from dialing the
        # previous container port.
        runtime.provisioned_endpoint = None
        runtime.connected_since = None
        runtime.awaiting_factor = False
        runtime.restore = False
        runtime.silent_since = None
        runtime.route_invalidated_by_reload = False
        # Stop is authoritative: neither an explicit stop nor idle_stop may be
        # undone by a stale reload marker or by the recovery watcher.
        runtime.needs_refresh = False
        runtime.recoverable = False

    # -- environments ------------------------------------------------------
    @contextlib.contextmanager
    def _using(self, name: str):
        """Mark a target as in use while a command or transfer runs."""
        runtime = self.runtimes[name]
        runtime.active_requests += 1
        task = asyncio.current_task()
        assert task is not None
        runtime.operations.add(task)
        try:
            with self._ended_by_revocation(self._operation_client.get()):
                yield
        finally:
            runtime.operations.discard(task)
            runtime.active_requests -= 1
            runtime.last_used = asyncio.get_running_loop().time()

    @contextlib.asynccontextmanager
    async def _used_sftp(self, name: str, conn: Any):
        with self._using(name):
            async with self.backend.sftp_client(conn) as sftp:
                yield sftp

    def _watched_environment_names(self) -> list[str]:
        """Environments behind a shared login watched for crash/idle release."""
        return [
            name
            for name, target in self.config.targets.items()
            if target.environment_of is not None
            and target.transport.kind != "direct"
            and not self._is_multijob(target)
        ]

    async def _watch_environments(self) -> None:
        """Release environments that crashed or that nobody uses.

        Only environment containers are watched: the declaring target's
        default container keeps its container and login until it is stopped.
        Slurm ends its jobs itself.
        """
        while not self._stopping:
            await asyncio.sleep(ENVIRONMENT_POLL_SECONDS)
            names = self._watched_environment_names()
            results = await asyncio.gather(
                *(self._check_environment(name) for name in names),
                return_exceptions=True,
            )
            for name, result in zip(names, results):
                if isinstance(result, Exception):
                    log.warning("environment %s: check failed: %s", name, result)

    async def _check_environment(self, name: str) -> None:
        target = self.config.targets[name]
        runtime = self.runtimes[name]
        tunnel = runtime.tunnel
        if tunnel is None or not tunnel.is_alive():
            return  # Not in use, or the route was lost; that is recovery's job.
        now = asyncio.get_running_loop().time()
        if runtime.state == "connected" and (
            self.backend.has_connection(name) or await answers_ssh(tunnel.local_port)
        ):
            runtime.silent_since = None
            if runtime.active_requests or self.sessions.count_for_target(name):
                runtime.last_used = now
            elif (
                target.environment_of is not None
                and target.idle_stop
                and now - runtime.last_used >= target.idle_stop
            ):
                log.info("environment %s: unused, stopping its container", name)
                await self.stop_target(name)
            return
        if runtime.tunnel is not tunnel or self._lock(name).locked():
            return  # Connected, refreshed or stopped while the check ran.
        if runtime.silent_since is None:
            runtime.silent_since = now
            return
        silent = now - runtime.silent_since
        if silent >= CRASH_GRACE_SECONDS:
            reason = f"the container did not answer for {silent:.0f} s; stopped"
            log.warning("environment %s: %s", name, reason)
            await self.stop_target(name)
            runtime.last_error = reason
            return
        # Provisioning starts a stopped container and reports the port of a
        # restarted one, which may have changed.
        async with self._lock(name):
            if runtime.tunnel is not tunnel:
                return
            try:
                await self._connect_locked(
                    target, runtime, overrides=(runtime.resolved_overrides or None)
                )
            except TunnelError as exc:
                log.warning("environment %s: still not answering: %s", name, exc)

    # -- recovery ----------------------------------------------------------
    def _schedule_recovery(self, name: str, runtime: TargetRuntime) -> None:
        """Start the reconnect loop once, storing the handle for cancellation."""
        existing = runtime.recovery_task
        if existing is not None and not existing.done():
            return
        task = asyncio.create_task(self._reconnect_with_backoff(name))
        runtime.recovery_task = task

        def _clear(_task: asyncio.Task, rt: TargetRuntime = runtime) -> None:
            # Only clear our own handle; a newer loop may have replaced it.
            if rt.recovery_task is _task:
                rt.recovery_task = None

        task.add_done_callback(_clear)

    async def _watch_tunnels(self) -> None:
        try:
            while not self._stopping:
                await asyncio.sleep(RECOVERY_POLL_SECONDS)
                try:
                    await self._recover_tunnels_once()
                except Exception as exc:
                    log.warning("tunnel recovery scan failed: %s", exc)
        except asyncio.CancelledError:
            raise

    async def _recover_tunnels_once(self) -> None:
        """Run one tunnel-recovery scan (separated for deterministic tests)."""
        for name, runtime in list(self.runtimes.items()):
            target = self.config.targets.get(name)
            if target is None or target.transport.kind == "direct":
                continue
            if runtime.state == "connected" and runtime.tunnel is not None:
                if not runtime.tunnel.is_alive():
                    await self._handle_loss(name, "tunnel connection closed")
            elif (
                runtime.state in ("disconnected", "failed")
                and runtime.needs_refresh
                and runtime.recoverable
                and not target.interactive_auth
            ):
                self._schedule_recovery(name, runtime)

    async def _handle_loss(self, name: str, reason: str) -> None:
        async with self._lock(name):
            runtime = self.runtimes.get(name)
            if runtime is None or runtime.state != "connected":
                return
            target = self.config.targets.get(name)
            log.warning("target %s lost: %s", name, reason)
            self._mark_lost(runtime, reason)
            runtime.recoverable = True
            if target is not None and target.interactive_auth:
                # Fail closed: reconnecting needs a second factor that only a
                # new target-connect request can supply.  Do not auto-reconnect.
                runtime.awaiting_factor = True
                runtime.restore = target.login is not None
                runtime.last_error = (
                    "connection lost; reconnect requires a second factor, run "
                    "target-connect --2fa"
                )
                runtime.needs_refresh = False
                reconnect = False
            else:
                runtime.needs_refresh = True
                reconnect = True
        await self.backend.disconnect(name)
        target = self.config.targets.get(name)
        if target is not None and self._is_multijob(target):
            await self._disconnect_jobs_for_target(name)
        await self.sessions.close_for_target(name, reason="tunnel lost")
        if reconnect:
            # Stop/removal may have run while the awaits above were in flight.
            # Re-check under the target lock so a stale loss cannot revive a
            # target the operator stopped (or a runtime that was replaced).
            async with self._lock(name):
                target = self.config.targets.get(name)
                if (
                    self.runtimes.get(name) is not runtime
                    or target is None
                    or target.interactive_auth
                    or runtime.state not in ("disconnected", "failed")
                    or not runtime.needs_refresh
                    or not runtime.recoverable
                ):
                    return
                self._schedule_recovery(name, runtime)

    async def _reconnect_with_backoff(self, name: str) -> None:
        target = self.config.targets.get(name)
        runtime = self.runtimes.get(name)
        if target is None or runtime is None:
            return
        runtime.backoff = max(runtime.backoff, target.connect_backoff_initial)
        try:
            while not self._stopping:
                await asyncio.sleep(runtime.backoff)
                # The target may have been stopped/removed or replaced while we
                # slept; never dial for an obsolete runtime or a stopping gateway.
                if self._stopping or self.runtimes.get(name) is not runtime:
                    return
                target = self.config.targets.get(name)
                if target is None:
                    return
                if runtime.state == "connected":
                    return
                try:
                    await self.ensure_connected(name)
                    return
                except (TunnelError, SSHError, HostKeyError) as exc:
                    runtime.last_error = str(exc)
                    runtime.backoff = min(runtime.backoff * 2, target.connect_backoff_max)
        except asyncio.CancelledError:
            raise

    # -- dynamic provisioning moved into tunnel.connect -------------------
    # -- interactive authentication --------------------------------------
    async def _prompt_line(self, prompt: str, echo: bool) -> str | None:
        """Read a line from the console, off the event loop.

        A hidden prompt (``echo=False``) is used for passwords/OTP so they are
        not shown on screen.  An empty answer cancels the attempt.
        """
        loop = asyncio.get_running_loop()
        try:
            if echo:
                answer = await loop.run_in_executor(None, input, prompt)
            else:
                answer = await loop.run_in_executor(None, getpass.getpass, prompt)
        except (EOFError, KeyboardInterrupt):
            return None
        answer = (answer or "").strip()
        return answer or None

    async def _prompter(self, target_name: str, prompt: str, echo: bool):
        """Collect an authentication secret from the operator console.

        Returns ``None`` (so AsyncSSH tries another method) when the gateway is
        not running an interactive console.  Serialized so two targets never
        interleave prompts.
        """
        if not self._interactive:
            log.warning(
                "target %s requested interactive authentication while the "
                "gateway is not interactive; authentication cannot proceed",
                target_name,
            )
            return None
        label = prompt if prompt.endswith(" ") else prompt + " "
        async with self._prompt_lock:
            return await self._prompt_line(f"[{target_name}] {label}", echo)

    MAX_AUTH_PROMPTS = 3

    def _make_prompter(self, target_name: str):
        attempts = 0

        async def prompter(prompt: str, echo: bool):
            nonlocal attempts
            attempts += 1
            if attempts > self.MAX_AUTH_PROMPTS:
                log.warning(
                    "target %s: giving up after %d interactive auth attempt(s)",
                    target_name,
                    attempts - 1,
                )
                return None
            return await self._prompter(target_name, prompt, echo)

        return prompter

    # -- connection providers for exec/sessions --------------------------
    def _target_connected_live(
        self, target: TargetConfig, runtime: TargetRuntime
    ) -> bool:
        """Whether the target is successfully connected with a usable route.

        Mirrors the early-return liveness test in ``ensure_connected``: a direct
        transport is live as soon as it is connected; a tunnel target also needs
        an alive tunnel.
        """
        if runtime.state != "connected":
            return False
        if target.transport.kind == "direct":
            return True
        return runtime.tunnel is not None and runtime.tunnel.is_alive()

    def _factor_outstanding(
        self, target: TargetConfig, runtime: TargetRuntime
    ) -> bool:
        """Whether a second factor is genuinely still outstanding.

        ``awaiting_factor`` is authoritative only while the target is not
        successfully connected with a usable route.  A live target is treated as
        resolved even if a stale flag remains, so a real container-dial failure
        surfaces as-is instead of being masked as a 2FA-required 503.
        """
        return (
            target.interactive_auth
            and runtime.awaiting_factor
            and not self._target_connected_live(target, runtime)
        )

    async def _probe_host_key(
        self,
        name: str,
        target: TargetConfig,
        host: str,
        port: int,
        *,
        sock: Any = None,
    ) -> str:
        """Perform key exchange only and return the presented SHA256 fingerprint."""
        try:
            # Key exchange only. Never send credentials until the new pin is
            # durable and a normal, verified connection can use it.
            async with asyncio.timeout(self.config.ssh.connect_timeout):
                key = await asyncssh.get_server_host_key(
                    host,
                    port,
                    config=None,
                    sock=sock,
                    server_host_key_algs=target.host_key_algorithms or (),
                )
        except (asyncssh.Error, OSError, ValueError) as exc:
            raise HostKeyError(
                f"target {name!r}: cannot pin first host key: {exc}"
            ) from exc
        if key is None:
            raise HostKeyError(f"target {name!r} presented no SSH host key")
        return key.get_fingerprint("sha256")

    def _environment_host_trust_context(
        self,
        name: str,
        queue: str | None,
        environment: str | None,
        client: Client | None,
    ) -> tuple[QueueProfile, object]:
        """Resolve an unambiguous, authorized queue-local environment context.

        Canonical config v2 pins live only in one declaring
        ``targets.<T>.queues.<Q>.environments.<E>`` table.  A missing or
        ambiguous selector fails closed instead of falling back to a target
        pin, target recipe or sibling queue.
        """
        snapshot = self._policy_snapshot()
        policy = snapshot.targets.get(name)
        if policy is None:
            raise HostKeyError(f"target {name!r}: unknown target")
        if not queue or not environment:
            raise HostKeyError(
                f"target {name!r}: canonical v2 host trust belongs to a "
                "queue-local environment; refusing to save a target-level pin. "
                "Select an explicit queue and environment or pin the local "
                "environment table"
            )
        if not isinstance(queue, str) or not isinstance(environment, str):
            raise HostKeyError(
                f"target {name!r}: queue and environment must be strings"
            )
        try:
            validate_target_name(queue)
            validate_target_name(environment)
        except ConfigError as exc:
            raise HostKeyError(f"target {name!r}: {exc}") from exc
        profile = policy.queues.get(queue)
        if not isinstance(profile, QueueProfile) or isinstance(profile, StubQueue):
            raise HostKeyError(
                f"target {name!r}: queue {queue!r} is not a runnable queue with "
                "queue-local environments"
            )
        env_obj = profile.environments.get(environment)
        if env_obj is None:
            raise HostKeyError(
                f"target {name!r}: queue {queue!r} declares no local "
                f"environment {environment!r}; host pins are never written to "
                "target recipes or another queue"
            )
        if client is not None:
            # The documented operator trust path admits an explicit
            # administrator (never wildcard target access alone) without a
            # per-client environment grant; ordinary clients still need the
            # environment grant below.  Admin target-level access comes from
            # the admin identity, while queue/environment grants come from the
            # effective policy (including the synthesized admin policy).
            authorized = bool(client.is_admin)
            if not authorized and self._client_may_access_target(client, name):
                client_policy = snapshot.clients.get(client.client_id)
                authorized = bool(
                    client_policy is not None
                    and environment_granted(
                        client_policy, name, queue, environment
                    )
                )
            if not authorized:
                raise HostKeyError(
                    f"target {name!r}: client is not authorized to enroll the "
                    f"host key for queue {queue!r} environment {environment!r}"
                )
        return profile, env_obj

    async def _commit_environment_host_pin_locked(
        self,
        name: str,
        queue: str,
        environment: str,
        fingerprint: str,
    ) -> TargetConfig:
        """Write one accepted pin to the local queue environment table only."""
        try:
            updated = _pin_queue_environment_host_key(
                self.config, name, queue, environment, fingerprint
            )
            await self.apply_config(updated)
        except (ConfigError, ValueError, OSError) as exc:
            raise HostKeyError(
                f"target {name!r}: cannot pin queue-local host key: {exc}"
            ) from exc
        log.info(
            "target %s: saved first SSH host key %s for queue %s environment %s",
            name,
            fingerprint,
            queue,
            environment,
        )
        # Never reuse a connection cached under a previous trust policy.
        await self.backend.disconnect(name)
        return dataclasses.replace(
            self._target(name), host_key_sha256=fingerprint
        )

    async def enroll_environment_host_key(
        self,
        name: str,
        queue: str,
        environment: str,
        fingerprint: str,
        *,
        client: Client | None = None,
    ) -> TargetConfig:
        """Operator trust path: pin an explicit canonical queue environment."""
        self._deny_alias_operation(name, client, "enroll")
        async with self._lock(name):
            target = self._target(name)
            if not self._is_canonical_v2_target(name):
                raise HostKeyError(
                    f"target {name!r} is not a config v2 canonical queue target"
                )
            _profile, env_obj = self._environment_host_trust_context(
                name, queue, environment, client
            )
            if getattr(env_obj, "host_key_sha256", None) is not None:
                raise HostKeyError(
                    f"target {name!r}: queue {queue!r} environment "
                    f"{environment!r} already has a host key pin"
                )
            if not (
                target.host_key_check == "accept-new"
                and not (target.host_key_sha256 or target.known_hosts)
            ):
                raise HostKeyError(
                    f"target {name!r}: queue {queue!r} environment "
                    f"{environment!r} requires host_key_check = 'accept-new' "
                    "with no target pin or known_hosts for first pin enrollment"
                )
            if not isinstance(fingerprint, str) or not fingerprint.strip():
                raise HostKeyError(
                    f"target {name!r}: host key fingerprint is required"
                )
            return await self._commit_environment_host_pin_locked(
                name, queue, environment, fingerprint.strip()
            )

    def _queue_environment_pin_file(
        self, name: str, queue: str, environment: str
    ) -> Path | None:
        """Resolve the single TOML file declaring one queue-local environment."""
        config_path = self.config.config_path
        if not config_path:
            return None
        try:
            from .config import _load_toml_files

            _raw, _order, sources = _load_toml_files(Path(config_path))
        except Exception:  # noqa: BLE001 - the pin writer fails closed first
            return None
        keys = ("targets", name, "queues", queue, "environments", environment)
        files = {
            source.resolve()
            for leaf, source in sources.items()
            if leaf[: len(keys)] == keys
        }
        if len(files) != 1:
            return None
        return files.pop()

    @staticmethod
    def _restore_queue_environment_pin_file(
        pin_file: Path | None,
        keys: tuple[str, ...],
        fingerprint: str,
        original_bytes: bytes | None,
        post_bytes: bytes | None,
        *,
        config_path: Path | None = None,
    ) -> None:
        """Remove a just-committed first pin without clobbering other edits."""
        if pin_file is None or original_bytes is None:
            return
        from .config import _atomic_write, _config_file_lock

        with _config_file_lock(config_path or pin_file):
            current = pin_file.read_bytes()
            if current == original_bytes:
                return
            if post_bytes is not None and current == post_bytes:
                _atomic_write(
                    pin_file,
                    original_bytes.decode("utf-8"),
                    mode=pin_file.stat().st_mode & 0o777,
                )
                return
            # A concurrent edit changed the file beyond our pin.  Remove only
            # the exact key we added so other configuration is preserved.
            import tomllib

            import tomlkit

            document = tomlkit.parse(current.decode("utf-8"))
            section: object = document
            for key in keys:
                if not isinstance(section, dict) and not hasattr(
                    section, "__getitem__"
                ):
                    raise ValueError("environment table missing")
                section = section[key]  # type: ignore[index]
            if getattr(section, "get", lambda _k: None)(
                "host_key_sha256"
            ) == fingerprint:
                del section["host_key_sha256"]  # type: ignore[index]
            updated = document.as_string()
            tomllib.loads(updated)
            _atomic_write(
                pin_file,
                updated,
                mode=pin_file.stat().st_mode & 0o777,
            )

    async def _restore_host_key_rollback_config(
        self, name: str, previous_config: GatewayConfig
    ) -> None:
        """Publish the restored files after a failed record bind.

        ``previous_config`` itself may be older than a suspension or revocation
        made meanwhile, so it is never published again.  If the files do not
        load, the running configuration stays.
        """
        if self.config is previous_config:
            return
        try:
            await self.reload()
        except Exception:  # noqa: BLE001
            log.exception(
                "target %s: failed to reload configuration after host-key rollback",
                name,
            )

    async def adopt_pending_job_host_key(
        self,
        name: str,
        queue: str,
        environment: str,
        job_id: str,
        fingerprint: str,
        *,
        client: Client | None = None,
    ) -> "jobcore.JobRecord":
        """Operator-only one-time host-key binding for a pending-trust job.

        A job admitted while the queue-local environment had no pin froze
        ``host_key_sha256: null`` in its deployment identity and can therefore
        never dial.  This explicit operator/admin path binds one verified
        fingerprint to *that exact* pending deployment/generation, commits the
        pin to the selected queue-local environment table, and invalidates the
        job's cached connection/sessions/files without cancelling the
        allocation or touching any other job or the route pin.  It is never
        exposed on an agent HTTP route.

        The call is idempotent only when the config pin, frozen identity pin
        and one-time adoption marker all already carry the same fingerprint;
        stale/conflicting generations, terminal/stopping jobs and jobs without
        a scheduler id are refused without changing configuration.
        """
        self._deny_alias_operation(name, client, "adopt-host-key")
        if not self._is_canonical_v2_target(name):
            raise HostKeyError(
                f"target {name!r} is not a config v2 canonical queue target"
            )
        if client is not None and not getattr(client, "is_admin", False):
            raise HostKeyError(
                f"target {name!r}: pending host-key binding requires an "
                "operator/admin client"
            )
        if not isinstance(fingerprint, str):
            raise jobcore.ManagedBindingError(
                "invalid_fingerprint", "fingerprint is required"
            )
        normalized = fingerprint.strip()
        if not re.match(r"^SHA256:[A-Za-z0-9+/=_-]{8,}$", normalized):
            raise jobcore.ManagedBindingError(
                "invalid_fingerprint",
                "fingerprint must look like 'SHA256:...'",
            )
        async with self._lock(name):
            target = self._target(name)
            route_cluster = jobcore.target_config_cluster_id(target)
            _profile, _env_obj = self._environment_host_trust_context(
                name, queue, environment, None
            )
            if not (
                target.host_key_check == "accept-new"
                and not (target.host_key_sha256 or target.known_hosts)
            ):
                raise HostKeyError(
                    f"target {name!r}: pending host-key binding requires "
                    "host_key_check = 'accept-new' with no target pin or "
                    "known_hosts"
                )
            snapshot = self._policy_snapshot()
            policy = snapshot.targets.get(name)
            profile = policy.queues.get(queue) if policy is not None else None
            env_obj = (
                profile.environments.get(environment)
                if isinstance(profile, QueueProfile)
                else None
            )
            if profile is None or env_obj is None:
                raise HostKeyError(
                    f"target {name!r}: unknown queue/local environment"
                )
            config_pin = getattr(env_obj, "host_key_sha256", None)
            if config_pin is not None:
                config_pin = str(config_pin).strip()
                if config_pin != normalized:
                    raise jobcore.ManagedBindingError(
                        "binding_conflict",
                        "configured environment pin differs from fingerprint",
                    )
            manager = self._ensure_jobs()
            record = manager.store.load_record(job_id)
            expected_identity = deployment_identity_for(
                target,
                profile,
                environment,
                root_mode=getattr(record, "root_mode", None),
                data_handles=tuple(
                    getattr(record, "data_handles", ()) or ()
                ),
                data_plan_digest=getattr(record, "data_plan_digest", None),
            )
            if (
                record.target != name
                or record.queue != queue
                or record.environment != environment
            ):
                raise jobcore.ManagedBindingError(
                    "binding_mismatch",
                    "job deployment does not match the selected environment",
                )
            # Validate the exact frozen deployment identity (excluding only the
            # pin), route cluster and active/pending state before touching
            # configuration.
            jobcore.bind_pending_host_key(
                record,
                fingerprint=normalized,
                expected_identity=expected_identity,
                expected_cluster=route_cluster,
            )
            # Commit the config pin and the record CAS bind as one guarded
            # transition.  The prechecks above already validated the frozen
            # identity/state; if the CAS bind still fails (for example a
            # concurrent poll moved the record terminal/stopping), restore the
            # queue-local pin and the active configuration before raising so no
            # pin outlives a failed binding.  No await occurs between publishing
            # the pin and the record CAS, so an in-process reload cannot
            # interleave; the file rollback also handles external failures.
            previous_config = self.config
            pin_file: Path | None = None
            original_pin_bytes: bytes | None = None
            post_pin_bytes: bytes | None = None
            pin_keys = (
                "targets",
                name,
                "queues",
                queue,
                "environments",
                environment,
            )
            if config_pin is None:
                pin_file = self._queue_environment_pin_file(
                    name, queue, environment
                )
                if pin_file is not None:
                    original_pin_bytes = pin_file.read_bytes()
                try:
                    pinned_config = _pin_queue_environment_host_key(
                        self.config, name, queue, environment, normalized
                    )
                except (ConfigError, ValueError, OSError) as exc:
                    if pin_file is not None:
                        with contextlib.suppress(Exception):
                            # The pin writer failed before committing (or while
                            # validating) and holds no post-write snapshot.
                            # Passing None makes restore preserve concurrent
                            # edits instead of reverting to stale bytes.
                            self._restore_queue_environment_pin_file(
                                pin_file,
                                pin_keys,
                                normalized,
                                original_pin_bytes,
                                None,
                                config_path=(
                                    Path(self.config.config_path)
                                    if self.config.config_path
                                    else None
                                ),
                            )
                    raise HostKeyError(
                        f"target {name!r}: cannot pin queue-local host key: {exc}"
                    ) from exc
                if pin_file is not None:
                    post_pin_bytes = pin_file.read_bytes()
                try:
                    await self.apply_config(pinned_config)
                except Exception as exc:
                    if pin_file is not None:
                        with contextlib.suppress(Exception):
                            self._restore_queue_environment_pin_file(
                                pin_file,
                                pin_keys,
                                normalized,
                                original_pin_bytes,
                                post_pin_bytes,
                                config_path=(
                                    Path(self.config.config_path)
                                    if self.config.config_path
                                    else None
                                ),
                            )
                    await self._restore_host_key_rollback_config(
                        name, previous_config
                    )
                    raise HostKeyError(
                        f"target {name!r}: cannot pin queue-local host key: {exc}"
                    ) from exc
            try:
                updated = await manager.bind_pending_host_key(
                    job_id,
                    fingerprint=normalized,
                    expected_identity=expected_identity,
                    expected_cluster=route_cluster,
                )
            except BaseException:
                if config_pin is None:
                    if pin_file is not None:
                        with contextlib.suppress(Exception):
                            self._restore_queue_environment_pin_file(
                                pin_file,
                                pin_keys,
                                normalized,
                                original_pin_bytes,
                                post_pin_bytes,
                                config_path=(
                                    Path(self.config.config_path)
                                    if self.config.config_path
                                    else None
                                ),
                            )
                    await self._restore_host_key_rollback_config(
                        name, previous_config
                    )
                raise
            if config_pin is None:
                log.info(
                    "target %s: saved first SSH host key %s for queue %s "
                    "environment %s",
                    name,
                    normalized,
                    queue,
                    environment,
                )
                # Never reuse a legacy target-keyed connection cached under a
                # previous trust policy after the new pin and durable binding
                # are both committed.  Do not bump the target generation: other
                # jobs on this target keep their job-keyed connections.
                await self.backend.drop_legacy_target_connection(name)
            # Drop only this job's cached connection/forwards/sessions/files;
            # never touch another job, the route pin, or the scheduler.
            with contextlib.suppress(Exception):
                await self._close_job_forward(job_id)
            with contextlib.suppress(Exception):
                await self.backend.disconnect_job(job_id)
            with contextlib.suppress(Exception):
                await self.sessions.close_for_job(
                    job_id, reason="host key bound"
                )
            with contextlib.suppress(Exception):
                await self.files.close_job(job_id)
            log.info(
                "target %s: bound verified SSH host key to pending job %s "
                "(queue %s environment %s)",
                name,
                job_id,
                queue,
                environment,
            )
            return updated

    async def _accept_new_host_key(
        self,
        name: str,
        *,
        queue: str | None = None,
        environment: str | None = None,
        client: Client | None = None,
    ) -> TargetConfig:
        """Serialize first contact with route changes and concurrent dedicated dials.

        Legacy non-policy targets write the target-table pin exactly as
        before.  For config v2 canonical targets the pin is written only to the
        explicitly selected queue-local environment table through the C1F
        write-back API;
        missing or ambiguous context fails closed and never falls back to a
        target/recipe pin.
        """
        async with self._lock(name):
            target = self._target(name)
            if self._is_canonical_v2_target(name):
                _profile, env_obj = self._environment_host_trust_context(
                    name, queue, environment, client
                )
                existing_pin = getattr(env_obj, "host_key_sha256", None)
                if existing_pin is not None:
                    return dataclasses.replace(
                        target, host_key_sha256=existing_pin
                    )
                if not (
                    target.host_key_check == "accept-new"
                    and not (target.host_key_sha256 or target.known_hosts)
                ):
                    raise HostKeyError(
                        f"target {name!r}: queue {queue!r} environment "
                        f"{environment!r} has no host key pin; configure "
                        "host_key_sha256 on that local environment or "
                        "host_key_check = 'accept-new' with no target pin/known_hosts"
                    )
                host, port = self._endpoint(self.runtimes[name])
                fingerprint = await self._probe_host_key(
                    name, target, host, port
                )
                assert queue is not None and environment is not None
                return await self._commit_environment_host_pin_locked(
                    name, queue, environment, fingerprint
                )
            if not target.needs_host_key:
                return target  # Another dial already saved the pin.
            host, port = self._endpoint(self.runtimes[name])
            fingerprint = await self._probe_host_key(name, target, host, port)
            try:
                updated = pin_host_key(self.config, target, fingerprint)
            except (ConfigError, ValueError, OSError) as exc:
                raise HostKeyError(
                    f"target {name!r}: cannot pin first host key: {exc}"
                ) from exc
            self.config = updated
            self.policy_snapshot = self._snapshot_for(updated)
            pinned_target = updated.targets[name]
            runtime = self.runtimes.get(name)
            if runtime is not None:
                runtime.applied_target = pinned_target
                tunnel = runtime.tunnel
                if isinstance(tunnel, RouteTunnel) and (
                    self._target_route_signature(tunnel.target)
                    == self._target_route_signature(target)
                ):
                    tunnel.target = pinned_target
            log.info("target %s: saved first SSH host key %s", name, fingerprint)
            # Never reuse a connection cached under a previous trust policy.
            await self.backend.disconnect(name)
            return self._target(name)

    async def _open_container_conn(
        self,
        name: str,
        force_dedicated: bool = False,
        *,
        queue: str | None = None,
        environment: str | None = None,
        client: Client | None = None,
    ):
        """Open the container SSH connection for a target.

        The container hop is key-only: an interactive (2FA) target must already
        have been connected by an explicit ``--2fa`` request.  Otherwise this
        raises :class:`InteractiveAuthRequired` with the actionable command.
        For a config v2 canonical target an explicit queue/environment context
        selects the local environment whose host key is verified or enrolled.
        """
        if client is None:
            client = (
                self._session_client.get()
                or self._file_client.get()
                or self._operation_client.get()
            )
        target = self._target(name)
        self.runtimes[name].last_used = asyncio.get_running_loop().time()
        try:
            await self.ensure_connected(name)
        except (TunnelError, SSHError, HostKeyError):
            # A real tunnel/host-key/dial failure on an interactive target must
            # surface as-is (502).  Map to 503 only when this target is known to
            # still be awaiting a factor.
            if self._factor_outstanding(target, self.runtimes[name]):
                raise InteractiveAuthRequired(name) from None
            raise
        # Re-read after ensure_connected released the target lock: a reload
        # may have published a new target/config while this request waited.
        target = self._target(name)
        runtime = self.runtimes[name]
        # Pre-dial gate: while the target is not connected at all a factor is
        # genuinely outstanding, so refuse before dialing.  A target that claims
        # to be connected is dialed, and any failure is classified by the final
        # gate below (which also carries the dial detail).
        if (
            target.interactive_auth
            and runtime.awaiting_factor
            and runtime.state != "connected"
        ):
            raise InteractiveAuthRequired(name)
        dedicated = force_dedicated or target.connect_mode == "dedicated"

        # A bundle-backed recovery command needs the COMPUTEMCP_* contract too,
        # so a stopped container can be brought back up.  Best-effort: never
        # fail the connect path building the advisory environment.
        connect_kwargs: dict[str, Any] = {}
        if target.bundle is not None:
            connect_kwargs["provision_env"] = self._target_provision_env(target)

        async def attempt(dial_target, host: str, port: int):
            if dial_target.bundle is not None and dial_target.agent_only:
                # The container authorizes only the key its login accepted.
                tunnel = self.runtimes[name].tunnel
                key = route_agent_key(dial_target, tunnel and tunnel.connection)
                dial_target = dataclasses.replace(
                    dial_target, client_key_sha256=key.get_fingerprint()
                )
            if dedicated:
                return await self.backend.open_connection(
                    dial_target, host, port
                )
            return await self.backend.connection(dial_target, host, port)

        async def resolve_target():
            nonlocal target
            current = self._target(name)
            if self._is_canonical_v2_target(name):
                current = await self._accept_new_host_key(
                    name,
                    queue=queue,
                    environment=environment,
                    client=client,
                )
            elif current.needs_host_key:
                current = await self._accept_new_host_key(name)
            target = current
            return current

        async def dial():
            return await self._dial_container_guarded(
                name, dedicated, attempt, resolve_target
            )

        # "always": run the trusted recovery command before every open.  It must
        # be a no-op when the container already runs.
        if target.connect_command and target.connect_command_mode == "always":
            await self._run_connect_command_locked(
                name, target, runtime, connect_kwargs
            )

        try:
            conn = await dial()
            return target, conn
        except _RouteChangedDuringDial:
            raise
        except SSHError as first:
            # The tunnel is up but the container is unreachable (e.g. it is
            # stopped).  In "on_failure" mode run the recovery command on the
            # remote host and retry once.
            if target.connect_command and target.connect_command_mode == "on_failure":
                log.info(
                    "target %s unreachable (%s); running connect_command",
                    name, first,
                )
                await self._run_connect_command_locked(
                    name, target, runtime, connect_kwargs
                )
                # Drop any cached (dead) connection before retrying.
                await self.backend.disconnect(name)
                try:
                    conn = await dial()
                    return target, conn
                except _RouteChangedDuringDial:
                    raise
                except SSHError:
                    pass
            # Only map to 503 while a factor is genuinely outstanding.  A real
            # container-dial failure (stopped container, refused port, ...) on
            # an interactive target must surface as-is (502) with its message.
            if self._factor_outstanding(target, runtime):
                raise InteractiveAuthRequired(name, detail=str(first)) from None
            raise first

    def _route_current(
        self,
        runtime: TargetRuntime,
        epoch: int,
        host: str,
        port: int,
    ) -> bool:
        """Whether a dial's captured route is still the live one."""
        if runtime.route_epoch != epoch or runtime.state == "refreshing":
            return False
        try:
            return self._endpoint(runtime) == (host, port)
        except TunnelError:
            return False

    async def _discard_dialed_conn(
        self, name: str, conn, dedicated: bool
    ) -> None:
        """Drop/close a connection dialed against a route a refresh replaced."""
        if not dedicated:
            # Only removes it from the cache when this exact connection is
            # cached; a dedicated connection is not tracked there.
            await self.backend.discard_connection(conn)
        await self.backend.close_connection(conn)

    async def _dial_container_guarded(
        self,
        name: str,
        dedicated: bool,
        attempt,
        resolve_target,
    ):
        """Dial once, then re-check route/config generations.

        A request can pass ``ensure_connected`` while a refresh/reload is about
        to fence the old forward or replace the target config.  The route
        epoch, backend generation and resolved target are captured together
        (no await between reads); a connection opened on an old forward/config
        is discarded and one retry re-resolves the current target after the
        target lock settles.
        """
        async def snapshot():
            target = await resolve_target()
            runtime = self.runtimes[name]
            epoch = runtime.route_epoch
            backend_epoch = self.backend.target_generation(name)
            host, port = self._endpoint(runtime)
            return target, runtime, epoch, backend_epoch, host, port

        def current(runtime, epoch, backend_epoch, host, port) -> bool:
            return (
                self.runtimes.get(name) is runtime
                and self._route_current(runtime, epoch, host, port)
                and self.backend.target_generation(name) == backend_epoch
            )

        target, runtime, epoch, backend_epoch, host, port = await snapshot()
        try:
            conn = await attempt(target, host, port)
        except StaleConnectionError:
            conn = None
        if conn is not None:
            if current(runtime, epoch, backend_epoch, host, port):
                return conn
            await self._discard_dialed_conn(name, conn, dedicated)

        async with self._lock(name):
            current_target = self._target(name)
            current_runtime = self.runtimes.get(name)
            if current_runtime is None or not self._target_connected_live(
                current_target, current_runtime
            ):
                raise _RouteChangedDuringDial(
                    f"target {name!r} route changed during container "
                    "connection attempt"
                )
            target, runtime, epoch, backend_epoch, host, port = await snapshot()
        try:
            conn = await attempt(target, host, port)
        except StaleConnectionError as exc:
            raise _RouteChangedDuringDial(
                f"target {name!r} config changed during container "
                "connection attempt"
            ) from exc
        if current(runtime, epoch, backend_epoch, host, port):
            return conn
        await self._discard_dialed_conn(name, conn, dedicated)
        raise _RouteChangedDuringDial(
            f"target {name!r} route changed during container connection attempt"
        )

    async def _run_connect_command_locked(
        self,
        name: str,
        target: TargetConfig,
        runtime: TargetRuntime,
        connect_kwargs: dict[str, Any],
    ) -> None:
        """Run ``connect_command`` on the route with the target lock held.

        The command uses a session channel on the route connection, and a login
        node can allow only one session channel per connection.  Serializing on
        the target prevents two concurrent container dials from opening two
        route sessions at once.
        """
        route = runtime.active_route or (
            target.transport.ssh_targets[0]
            if target.transport.ssh_targets
            else "direct"
        )
        async with self._lock(name):
            # Without a tunnel the command opens a route of its own.
            self._target(name)
            connection = runtime.tunnel.connection if runtime.tunnel else None
            await self.tunnels.run_connect_command(
                target, route, connection=connection, **connect_kwargs
            )

    async def _connection_provider(self, name: str):
        return await self._open_container_conn(name)

    async def _dedicated_connection_provider(self, name: str):
        return await self._open_container_conn(name, force_dedicated=True)

    # -- status ------------------------------------------------------------
    def public_status(self, name: str, *, client: Client | None = None) -> dict:
        status = self.runtimes[name].public(self.sessions.count_for_target(name))
        target = self.config.targets.get(name)
        store_snapshot: jobcore.JobStoreSnapshot | None = None
        state_unavailable = False
        if self.job_store is not None:
            try:
                store_snapshot = self.job_store.snapshot()
            except Exception:  # noqa: BLE001 - fail closed on unreadable state
                store_snapshot = None
            state_unavailable = (
                store_snapshot is None or not store_snapshot.complete
            )
        if target is not None:
            status["enabled"] = target.enabled
            status["environment_of"] = target.environment_of
            status["container_limits"] = (
                {
                    "cpus": target.container.cpus,
                    "memory_mib": target.container.memory_mib,
                }
                if target.container is not None
                else None
            )
            status["sharing"] = target.sharing
            data_supported = bool(
                self._is_multijob(target)
                and self._policy_enabled_target(target.name)
            )
            status["data"] = {
                "supported": data_supported,
                "request": data_supported,
                "mounts": data_supported,
                "job_kinds": ["private", "shared"] if data_supported else [],
                "max_handles": MAX_DATA_HANDLES if data_supported else 0,
                "capability": "data_mounts_v1",
            }
            status["node_info"] = list(target.node_info)
            status["agent"] = [
                {"agent": agent, "model": model} for agent, model in target.agent
            ]
            if self._is_multijob(target):
                status["job_transport"] = target.job_transport
                if state_unavailable:
                    shared = None
                else:
                    shared = self._active_shared_record(
                        name,
                        records=(
                            list(store_snapshot.records)
                            if store_snapshot is not None
                            else None
                        ),
                    )
                if (
                    shared is not None
                    and client is not None
                    and (
                        not self._job_record_visible(client, shared)
                        or not gd.check_shared_visibility(
                            self, client, shared
                        )
                    )
                ):
                    shared = None
                status["shared_job_id"] = shared.job_id if shared else None
            if client is not None:
                snapshot = self._policy_snapshot()
                if state_unavailable:
                    status["usage"] = jobcore.unavailable_usage_report()
                elif store_snapshot is not None:
                    status["usage"] = jobcore.usage_report(
                        snapshot, store_snapshot, client.client_id, name
                    )
                else:
                    status["usage"] = jobcore.usage_report(
                        snapshot, [], client.client_id, name
                    )
                try:
                    rights = self._effective_rights_with_presets(
                        snapshot, client.client_id
                    )
                    status["effective_rights"] = (
                        dict(rights.get(name, {}))
                        if isinstance(rights, Mapping)
                        else {}
                    )
                except Exception:  # noqa: BLE001 - status keeps core fields
                    status["effective_rights"] = {}
        else:
            status["node_info"] = []
            status["agent"] = []
        return status

    def list_targets(self, client: Client) -> list[dict]:
        return [
            self.public_status(name, client=client)
            for name in self.config.targets
            if self._client_may_access_target(client, name)
        ]

    # -- reload ------------------------------------------------------------
    async def reload(self) -> dict:
        path = self.config.config_path
        if not path:
            raise ConfigError("no config path recorded; cannot reload")
        while True:
            new_config = load_config(path, token_file=self.token_file_override)
            try:
                return await self.apply_config(new_config)
            except _ConfigSuperseded:
                log.info("configuration changed during a reload; loading it again")

    async def _reload_saved_change(self, change: str) -> None:
        """Publish a change this gateway just wrote to its configuration files."""
        try:
            await self.reload()
        except (ConfigError, OSError) as exc:
            raise PolicyError(
                "apply_failed",
                f"{change} is saved, but the running gateway refused the reload "
                f"and keeps its old configuration: {exc}",
            ) from exc

    def _require_live_admin(self, client: Client | None) -> None:
        """Check the role again after a wait; ``None`` is the gateway operator."""
        if client is None:
            return
        live = self._current_session_client(client.client_id)
        if live is None:
            raise ForbiddenTarget("*")
        live.require_admin()

    async def set_target_enabled(
        self, name: str, enabled: bool, *, client: Client | None = None
    ) -> dict:
        """Suspend or resume a target and save the state in its TOML file.

        Suspending closes the connections and sessions of the target.  It does
        not cancel Slurm jobs or run ``close_command``, and resuming does not
        dial.  Both locks are held before the file is written, so no operation
        on the target runs between the write and the reload.
        """
        async with self._enrollment_lock, self._lock(name):
            self._require_live_admin(client)
            target = self.config.targets.get(name)
            if target is None:
                raise PolicyError("not_found", "the requested object is not available")
            if target.enabled != enabled:
                try:
                    write_target_enabled(self.config, name, enabled)
                except OSError as exc:
                    raise PolicyError(
                        "state_write_failed",
                        f"cannot write the configuration: {exc.strerror}",
                    ) from exc
                await self._reload_saved_change(f"the state of target {name!r}")
                log.info("target %s: %s", name, "resumed" if enabled else "suspended")
            return self.public_status(name, client=client)

    async def revoke_client(
        self, name: str, fingerprint: str, *, client: Client | None = None
    ) -> int:
        """Undo the approval of a client; return the number of sessions closed.

        The client block goes first: a token hash without it grants nothing, so
        a failure in between leaves no usable credential.  The reload closes
        the sessions of the client and ends its commands and transfers.
        """
        async with self._enrollment_lock:
            self._require_live_admin(client)
            revoked = self.config.clients.get(name)
            if revoked is None:
                raise PolicyError("not_found", "the requested object is not available")
            if fingerprint != _token_fingerprint(revoked):
                raise PolicyError(
                    "conflict",
                    f"client {name!r} has another token than the reviewed one; "
                    "list the clients again",
                )
            entry = _require_revocable(self.config, name)
            token_path = Path(self.config.token_file or entry.parent / "tokens.toml")
            closed = self.sessions.count_for_client(name)
            try:
                _remove_appended_client(entry, name)
            except ConfigError as exc:
                raise PolicyError(
                    "unsupported",
                    f"cannot remove client {name!r} from the configuration: {exc}",
                ) from exc
            except OSError as exc:
                raise PolicyError(
                    "state_write_failed",
                    f"cannot write the configuration: {exc.strerror}",
                ) from exc
            token_error: Exception | None = None
            try:
                _remove_token_entry(token_path, name)
            except (ConfigError, OSError) as exc:
                token_error = exc
            await self._reload_saved_change(f"the revocation of client {name!r}")
            for pending in self.enrollments.list_pending():
                if pending.client_id == name and pending.status == APPROVED:
                    # Nobody collected its token, which is void now.
                    with contextlib.suppress(EnrollmentBusy):
                        self.enrollments.deny(pending.request_id)
            log.info("revoked client %r", name)
            if token_error is not None:
                raise PolicyError(
                    "apply_failed",
                    f"client {name!r} is revoked, but its unused token hash is "
                    "still in the token file; remove it by hand",
                ) from token_error
            return closed

    async def apply_config(self, new_config: GatewayConfig) -> dict:
        """Atomically swap in a validated configuration.

        The new configuration is fully parsed and validated by the caller
        before this runs, so a malformed file never reaches here.  Unchanged
        targets keep their tunnels/connections and PTYs.  Removed and changed
        targets are invalidated before publication and their old route/job
        connections, SFTP/PTY state and forwards are closed under the target
        locks; their next request redials with the published configuration.
        Allocation conflicts are re-checked before any state changes so a
        rejected reload leaves the active configuration untouched.  So does a
        configuration that waited for a target lock while another one was
        published: it is older and could undo a suspension or revocation.
        """
        validate_config_allocations(new_config)
        if not new_config.clients:
            raise ConfigError("authenticator requires at least one client")
        # Re-apply the test/debug transport override to the new config.
        prepared = self._config_with_transport_override(new_config)
        snapshot = self._snapshot_for(prepared)
        previous_config = self.config
        previous_targets = dict(self.config.targets)
        previous_clients = dict(self.config.clients)
        revoked_clients: list[str] = []
        for client_id, old_client in previous_clients.items():
            new_client = prepared.clients.get(client_id)
            if new_client is None:
                revoked_clients.append(client_id)
                continue
            old_grants = (
                old_client.allow_all,
                old_client.targets,
                old_client.admin,
                old_client.slurm_policy,
                old_client.preset_grants,
            )
            new_grants = (
                new_client.allow_all,
                new_client.targets,
                new_client.admin,
                new_client.slurm_policy,
                new_client.preset_grants,
            )
            if old_grants != new_grants:
                revoked_clients.append(client_id)
        preliminary_removed = [
            name for name in self.runtimes if name not in prepared.targets
        ]
        # Lock every target whose config may need cleanup regardless of its
        # current live state: an idle inherited environment can become
        # connected while lock acquisition awaits, and the post-lock
        # reclassification must already hold its lock before teardown.
        preliminary_changed = [
            name
            for name, target in prepared.targets.items()
            if name in self.runtimes
            and (
                self._target_config_changed(
                    self.runtimes[name],
                    target,
                    previous_targets.get(name),
                )
                or (
                    name in previous_targets
                    and self._target_connection_signature(
                        previous_targets[name]
                    )
                    != self._target_connection_signature(target)
                )
            )
        ]
        locks_needed = sorted(
            set(preliminary_removed) | set(preliminary_changed)
        )
        report = {"added": [], "removed": [], "changed": [], "unchanged": []}

        async with contextlib.AsyncExitStack() as stack:
            for name in locks_needed:
                await stack.enter_async_context(self._lock(name))
            if self.config is not previous_config:
                raise _ConfigSuperseded(
                    "another configuration was applied first; reload and retry"
                )

            removed_names = [
                name for name in list(self.runtimes) if name not in prepared.targets
            ]
            added_names = [
                name for name in prepared.targets if name not in self.runtimes
            ]
            changed_names: list[str] = []
            unchanged_names: list[str] = []
            for name, target in prepared.targets.items():
                if name not in self.runtimes:
                    continue
                kind, _inherited = self._reload_change_kind(
                    name,
                    target,
                    previous_config,
                    prepared,
                    self.runtimes[name],
                )
                if kind == "changed":
                    changed_names.append(name)
                else:
                    unchanged_names.append(name)

            cleanup: list[tuple[str, TargetRuntime, Any | None, str]] = []
            removed_runtimes: dict[str, TargetRuntime] = {}
            rearm_needs_refresh: dict[str, bool] = {}

            # Publish the validated config, snapshot, credential/grant table,
            # runtime invalidation and backend generations in ONE synchronous
            # block: no request can observe new config with an old live route,
            # and no in-flight dial can publish after the generation bump.
            self.config = prepared
            self.sessions.set_config(prepared.sessions)
            self.policy_snapshot = snapshot
            self.auth.replace_clients(self.config.clients)
            with contextlib.suppress(Exception):
                self._sync_data_clients()
            for revoked_client in revoked_clients:
                self._client_grant_epochs[revoked_client] = (
                    self._client_grant_epochs.get(revoked_client, 0) + 1
                )
            # Detach every session of a revoked/changed client synchronously
            # before any await: a sequential teardown must not leave another
            # revoked client able to read/write its still-mapped PTY.
            revoked_detached = self.sessions.detach_clients(revoked_clients)
            for client_id, operation in self._client_operations:
                if client_id not in prepared.clients:
                    operation.cancel()
            if self.rate_limiter is not None:
                self.rate_limiter.set_snapshot(snapshot)
            elif self.job_store is not None:
                self.job_store.rate_limiter.set_snapshot(snapshot)
            if self.inspection_service is not None:
                self.inspection_service.invalidate(None)
            if self.draft_service is not None:
                draft_invalidate = getattr(self.draft_service, "invalidate", None)
                if callable(draft_invalidate):
                    draft_invalidate()
            if self.quota is not None:
                # Lowering a limit preserves existing jobs (the counts come
                # from durable records) and blocks only new submissions above
                # the limit.
                self.quota.set_limits({})

            for name in removed_names:
                runtime = self.runtimes.pop(name)
                removed_runtimes[name] = runtime
                runtime.route_epoch += 1
                self.backend.invalidate_target(name)
                old_tunnel = runtime.tunnel
                self._clear_runtime_route(runtime)
                runtime.state = "disconnected"
                runtime.needs_refresh = False
                runtime.recoverable = False
                runtime.route_invalidated_by_reload = False
                cleanup.append((name, runtime, old_tunnel, "target removed"))
                report["removed"].append(name)

            for name in changed_names:
                runtime = self.runtimes[name]
                target = prepared.targets[name]
                inherited_deployment = (
                    self._reload_change_is_inherited_deployment_only(
                        name, previous_config, prepared, runtime
                    )
                )
                was_connected = runtime.state == "connected"
                was_recovering = runtime.needs_refresh
                if was_connected:
                    runtime.recoverable = True
                previous = runtime.applied_target or previous_targets.get(name)
                route_changed = (
                    previous is None
                    or self._target_route_signature(previous)
                    != self._target_route_signature(target)
                )
                runtime.route_epoch += 1
                self.backend.invalidate_target(name)
                old_tunnel = runtime.tunnel
                tunnel_to_close = old_tunnel
                route_disconnected = False
                if not target.enabled:
                    # A command on a connection of its own would outlive the
                    # teardown of the shared one.
                    for operation in runtime.operations:
                        operation.cancel()
                if target.transport.kind == "direct" and target.enabled:
                    # Direct targets have no route login to re-provision: drop
                    # the old container cache/jobs/SFTP/PTY state and keep a
                    # connected runtime connected so the next request redials.
                    if old_tunnel is not None:
                        self._clear_runtime_route(runtime)
                    tunnel_to_close = old_tunnel
                elif route_changed:
                    self._clear_runtime_route(runtime)
                    runtime.state = "disconnected"
                    runtime.route_invalidated_by_reload = target.enabled
                    route_disconnected = True
                else:
                    # Only container/deployment settings changed: the login
                    # route remains valid, while cached container/job state is
                    # invalidated below.
                    tunnel_to_close = None
                    runtime.route_invalidated_by_reload = False
                if inherited_deployment:
                    # A container-only change inherited from the declaring
                    # target reconciles an active environment but must not arm
                    # recovery/refresh for it.  Only an already pending
                    # reconnect keeps its marker, unless this deployment change
                    # altered the route signature and disconnected a live
                    # environment, in which case recovery is required.
                    arm_recovery = was_recovering or (
                        was_connected and route_disconnected
                    )
                else:
                    # Never arm recovery for a target that was never connected;
                    # lazy targets, stopped targets and idle-stopped
                    # environments stay stopped until an explicit request.
                    arm_recovery = was_connected or was_recovering
                # A suspended target stays down, and resuming it does not dial.
                arm_recovery = arm_recovery and target.enabled
                runtime.needs_refresh = arm_recovery
                rearm_needs_refresh[name] = arm_recovery
                cleanup.append(
                    (name, runtime, tunnel_to_close, "target config changed")
                )
                report["changed"].append(name)

            for name in added_names:
                target = prepared.targets[name]
                self.runtimes[name] = TargetRuntime(
                    name=name, applied_target=target
                )
                report["added"].append(name)

            for name in unchanged_names:
                # Preserve the live tunnel, cached container/job connections,
                # SFTP state and PTYs; only refresh the applied target marker.
                self.runtimes[name].applied_target = prepared.targets[name]
                report["unchanged"].append(name)

            if any(
                self._is_multijob(target) for target in self.config.targets.values()
            ):
                self._ensure_jobs()
                self._start_job_monitor()

            for name in added_names:
                target = prepared.targets[name]
                if target.auto_connect and not target.interactive_auth:
                    asyncio.create_task(self._safe_connect(name))
                elif target.auto_connect:
                    log.info(
                        "target %s: skipping auto-connect (interactive_auth "
                        "requires a second factor)",
                        name,
                    )

            # Teardown runs under the affected target locks, so no new
            # connection for the published config can be created and then
            # destroyed by this cleanup.  Old in-flight dials are rejected by
            # the epoch/generation bump above.
            for name, runtime, old_tunnel, reason in cleanup:
                await self._teardown_target_connection(
                    name, runtime, old_tunnel, reason=reason
                )
                if name in removed_runtimes:
                    self._locks.pop(name, None)
                else:
                    runtime.applied_target = prepared.targets[name]
                    runtime.needs_refresh = rearm_needs_refresh.get(name, False)
            # Grant removal / client removal terminates already-open PTY
            # sessions for that principal; their next write/read sees a closed
            # session, and every new request re-authenticates against the new
            # access tree.  Token-only rotation keeps existing sessions.
            if revoked_detached:
                await self.sessions.finish_detached(
                    revoked_detached, reason="access changed"
                )
        return report

    @staticmethod
    def _target_connection_signature(target: TargetConfig) -> tuple:
        """Fields that determine the endpoint, account or credentials dialed."""
        return (
            target.enabled,
            target.user,
            target.transport.kind,
            target.transport.remote_host,
            target.transport.remote_port,
            target.transport.ssh_targets,
            target.transport.proxy_jump,
            target.container_user,
            target.client_key,
            target.client_public_key,
            target.agent_path,
            target.client_key_sha256,
            target.known_hosts,
            target.host_key_sha256,
            target.route_host_key_sha256,
            target.host_key_algorithms,
            target.host_key_check,
            target.connect_mode,
            target.job_transport,
            target.interactive_auth,
            target.login,
            target.native_access,
            target.provision_command,
            target.connect_command,
            target.connect_command_mode,
            target.close_command,
            target.container,
            target.bundle,
        )

    @staticmethod
    def _target_route_signature(target: TargetConfig) -> tuple:
        """Fields that determine the login/route connection and job transport.

        Container-only/deployment settings (storage root, image, home base)
        invalidate cached job/container state but do not require dropping an
        otherwise healthy login route.
        """
        return (
            target.enabled,
            target.user,
            target.transport.kind,
            target.transport.remote_host,
            target.transport.remote_port,
            target.transport.ssh_targets,
            target.transport.proxy_jump,
            target.client_key,
            target.client_public_key,
            target.agent_path,
            target.client_key_sha256,
            target.known_hosts,
            target.host_key_sha256,
            target.route_host_key_sha256,
            target.host_key_algorithms,
            target.host_key_check,
            target.job_transport,
            target.interactive_auth,
            target.login,
            repr(target.bundle),
        )

    def _target_config_changed(
        self,
        runtime: TargetRuntime,
        target: TargetConfig,
        previous_target: TargetConfig | None = None,
    ) -> bool:
        """Whether the configured connection/account/endpoint fields changed.

        Reload uses this pure config comparison; live tunnel/mode mismatch is
        handled separately by ``_target_changed`` and route freshness checks so
        a policy-only reload cannot tear down a healthy route.
        """
        previous = runtime.applied_target or previous_target
        return previous is not None and self._target_connection_signature(
            previous
        ) != self._target_connection_signature(target)

    @classmethod
    def _flatten_target_fields(cls, value: object) -> dict[str, object]:
        """Flatten nested dataclass fields for inherited-change comparison."""
        if dataclasses.is_dataclass(value) and not isinstance(value, type):
            flattened: dict[str, object] = {}
            for field_info in dataclasses.fields(value):
                prefix = f"{field_info.name}."
                nested = cls._flatten_target_fields(
                    getattr(value, field_info.name)
                )
                flattened.update(
                    {
                        (prefix + key if key else field_info.name): item
                        for key, item in nested.items()
                    }
                )
            return flattened
        return {"": value}

    @staticmethod
    def _target_deployment_only_change(
        previous: TargetConfig, target: TargetConfig
    ) -> bool:
        """Whether the connection signature changed only in container/bundle."""
        if previous.container == target.container and previous.bundle == target.bundle:
            return False
        adjusted = dataclasses.replace(
            previous, container=target.container, bundle=target.bundle
        )
        return Gateway._target_connection_signature(
            adjusted
        ) == Gateway._target_connection_signature(target)

    def _reload_change_is_inherited_deployment_only(
        self,
        name: str,
        previous_config: GatewayConfig,
        new_config: GatewayConfig,
        runtime: TargetRuntime,
    ) -> bool:
        """Whether an environment changed only through its declaring target's
        container/deployment policy, not through its own recipe table."""
        target = new_config.targets.get(name)
        if target is None or target.environment_of is None:
            return False
        base_name = target.environment_of
        previous_base = previous_config.targets.get(base_name)
        new_base = new_config.targets.get(base_name)
        if previous_base is None or new_base is None:
            return False
        previous = runtime.applied_target or previous_config.targets.get(name)
        if previous is None or not self._target_deployment_only_change(
            previous, target
        ):
            return False
        old_env_fields = self._flatten_target_fields(previous)
        new_env_fields = self._flatten_target_fields(target)
        old_base_fields = self._flatten_target_fields(previous_base)
        new_base_fields = self._flatten_target_fields(new_base)
        for key, old_env_value in old_env_fields.items():
            new_env_value = new_env_fields.get(key)
            if old_env_value == new_env_value:
                continue
            # Every effective env change must be exactly the same old -> new
            # transition inherited from the declaring target.  An explicit env
            # override edit (or simultaneous mixed edit) has no matching base
            # transition and stays a normal reconciliation.
            if key not in old_base_fields or key not in new_base_fields:
                return False
            if old_base_fields[key] == new_base_fields[key]:
                return False
            if (
                old_base_fields[key] != old_env_value
                or new_base_fields[key] != new_env_value
            ):
                return False
        return True

    def _runtime_has_reload_state(self, name: str, runtime: TargetRuntime) -> bool:
        """Whether an environment has live/active state worth reconciling."""
        return (
            runtime.state != "disconnected"
            or runtime.tunnel is not None
            or runtime.needs_refresh
            or runtime.recoverable
            or runtime.active_requests > 0
            or self.sessions.count_for_target(name) > 0
            or self.backend.has_connection(name)
        )

    def _reload_change_kind(
        self,
        name: str,
        target: TargetConfig,
        previous_config: GatewayConfig,
        new_config: GatewayConfig,
        runtime: TargetRuntime,
    ) -> tuple[str, bool]:
        """Classify one reload target for locking and reconciliation."""
        if not self._target_config_changed(
            runtime, target, previous_config.targets.get(name)
        ):
            return "unchanged", False
        inherited_deployment = self._reload_change_is_inherited_deployment_only(
            name, previous_config, new_config, runtime
        )
        if inherited_deployment and not self._runtime_has_reload_state(
            name, runtime
        ):
            # A never-connected or stopped environment inherits the new target
            # container config through its applied target marker; it must not
            # be invalidated, marked or auto-provisioned by the reload.
            return "unchanged", inherited_deployment
        return "changed", inherited_deployment

    def _target_changed(
        self,
        runtime: TargetRuntime,
        target: TargetConfig,
        previous_target: TargetConfig | None = None,
    ) -> bool:
        previous = runtime.applied_target or previous_target
        if previous is not None and self._target_connection_signature(
            previous
        ) != self._target_connection_signature(target):
            return True
        if target.transport.kind == "tunnel":
            tunnel = runtime.tunnel
            if tunnel is not None:
                mux = getattr(tunnel, "mux", None)
                if target.job_transport == "mux" and mux is None:
                    return True
                if target.job_transport == "direct" and mux is not None:
                    return True
                route = getattr(tunnel, "route", runtime.active_route)
                if route is not None and route not in target.transport.ssh_targets:
                    return True
            elif runtime.state == "connected":
                return runtime.active_route not in target.transport.ssh_targets
        return False

    def _tunnel_matches_target(
        self, tunnel: Any | None, target: TargetConfig
    ) -> bool:
        if tunnel is None:
            return False
        tunnel_target = getattr(tunnel, "target", None)
        if tunnel_target is None:
            return True
        return self._target_route_signature(
            tunnel_target
        ) == self._target_route_signature(target)

    async def _safe_refresh(self, name: str) -> None:
        target = self.config.targets.get(name)
        if target is not None and target.interactive_auth:
            log.info(
                "target %s: skipping automatic refresh (interactive_auth requires "
                "a second factor)",
                name,
            )
            return
        with contextlib.suppress(TunnelError, SSHError, HostKeyError):
            await self.refresh_target(name)

    # -- route/job service (shared by CLI, HTTP and MCP) -------------------
    async def _open_route_transport(
        self,
        target: TargetConfig,
        route: str,
        factor: str | None,
        generation: int = 0,
        prompter: FactorPrompter | None = None,
    ) -> Any:
        """Open the route for Slurm jobs; environments share a single one."""

        async def opener() -> Any:
            return await self._dial_route_transport(
                target, route, factor, generation, prompter=prompter
            )

        if target.login:
            return await self.tunnels.lease_job_route(target, opener)
        return await opener()

    async def _dial_route_transport(
        self,
        target: TargetConfig,
        route: str,
        factor: str | None,
        generation: int,
        prompter: FactorPrompter | None = None,
    ) -> Any:
        if self.route_opener is not None:
            if prompter is not None and _callable_accepts_keyword(
                self.route_opener, "prompter"
            ):
                return await _maybe_await(
                    self.route_opener(
                        target, route, factor, prompter=prompter
                    )
                )
            return await _maybe_await(self.route_opener(target, route, factor))
        # The durable multi-job path keeps one authenticated route connection.
        # The target's job_transport selects mux (one persistent helper channel)
        # or direct (one direct-tcpip forward per active job on that same
        # connection).  Provisioning stays off the route here, so route opening
        # never submits a job or starts a container.  The tunnel deploys the
        # bundle and starts the helper only in mux mode.
        return await self.tunnels.open_job_route(
            target,
            route,
            generation=generation,
            provision=False,
            factor=factor,
            prompter=prompter,
        )

    async def _open_slurm_route_locked(
        self,
        target: TargetConfig,
        runtime: TargetRuntime,
        factor: str | None,
    ) -> None:
        if runtime.state == "connected" and runtime.tunnel is not None:
            if runtime.tunnel.is_alive() and self._tunnel_matches_target(
                runtime.tunnel, target
            ):
                return
            stale_tunnel = runtime.tunnel
            reason = (
                "route connection closed"
                if not stale_tunnel.is_alive()
                else "target config changed"
            )
            runtime.route_epoch += 1
            self.backend.invalidate_target(target.name)
            self._clear_runtime_route(runtime)
            runtime.state = "disconnected"
            await self._teardown_target_connection(
                target.name, runtime, stale_tunnel, reason=reason
            )
        if self._needs_factor(target, factor):
            # Fail closed before dialing: a factorless login is a guaranteed
            # site-side authentication failure.
            runtime.awaiting_factor = True
            runtime.last_error = (
                "interactive authentication required; run "
                f"'target-connect --2fa {target.name}'"
            )
            raise InteractiveAuthRequired(target.name)
        if target.transport.kind == "direct":
            # A direct target has no separate login hop; the route is available
            # before any container exists.
            runtime.state = "connected"
            runtime.recoverable = True
            runtime.applied_target = target
            runtime.route_invalidated_by_reload = False
            runtime.last_error = None
            runtime.awaiting_factor = False
            runtime.connected_since = datetime.now(timezone.utc)
            return
        routes = list(target.transport.ssh_targets) or [target.name]
        prompter = make_factor_prompter(factor) if factor is not None else None
        runtime.state = "connecting"
        runtime.last_error = None
        runtime.route_epoch += 1
        epoch = runtime.route_epoch
        last_error: Exception | None = None
        tunnel: Any = None
        chosen_route: str | None = None
        try:
            for route in routes:
                try:
                    tunnel = await self._open_route_transport(
                        target,
                        route,
                        factor,
                        generation=epoch,
                        prompter=prompter,
                    )
                except Exception as exc:
                    last_error = exc
                    log.warning(
                        "target %s route %s failed: %s", target.name, route, exc
                    )
                    if prompter is not None and prompter.used:
                        prompter.clear()
                        raise TunnelError(
                            f"2FA factor was already used on route {route!r}; "
                            f"refusing to replay it on another route. Supply a "
                            f"fresh factor with 'target-open --2fa "
                            f"{target.name}' (you will be prompted)."
                        ) from exc
                    continue
                chosen_route = route
                if prompter is not None:
                    prompter.clear()
                break
            if tunnel is None:
                if prompter is not None:
                    prompter.clear()
                raise TunnelError(
                    f"no working route for target {target.name!r}: {last_error}"
                )
        except Exception as exc:
            runtime.state = "failed"
            runtime.last_error = str(exc)
            raise
        current_target = self.config.targets.get(target.name)
        if (
            runtime.route_epoch != epoch
            or self.runtimes.get(target.name) is not runtime
            or current_target is None
            or self._target_route_signature(current_target)
            != self._target_route_signature(target)
        ):
            with contextlib.suppress(Exception):
                await tunnel.stop()
            raise _RouteChangedDuringDial(
                f"target {target.name!r} config changed during route open"
            )
        runtime.account_home = None
        runtime.tunnel = tunnel
        runtime.active_route = getattr(tunnel, "route", chosen_route)
        runtime.local_port = getattr(tunnel, "local_port", None)
        runtime.provisioned_endpoint = getattr(tunnel, "provisioned_endpoint", None)
        runtime.connected_since = datetime.now(timezone.utc)
        runtime.needs_refresh = False
        runtime.backoff = 0.0
        runtime.state = "connected"
        runtime.recoverable = True
        runtime.applied_target = target
        runtime.route_invalidated_by_reload = False
        runtime.last_error = None
        runtime.awaiting_factor = False
        self._restore_siblings(target)

    async def open_target(
        self,
        name: str,
        factor: str | None = None,
        *,
        overrides: dict[str, Any] | None = None,
        client: Client | None = None,
    ) -> dict:
        """Open or reuse the login route and reconcile jobs; never submits.

        For a durable multi-job Slurm target this dials the route only (no
        ``sbatch``, no container start, no job record).  Re-running it is
        idempotent and also refreshes the shared-job view from disk.
        """
        self._deny_alias_operation(name, client, "open")
        target = self._target(name)
        self._check_route_control(
            target,
            client,
            "open",
            route_live=self._route_control_route_live(
                target, self.runtimes.get(name)
            ),
        )
        if overrides and self._policy_enabled_target(name):
            raise PolicyError(
                "invalid_request",
                "overrides are not permitted on target-open for a managed target",
            )
        if self._route_only_slurm_target(target):
            runtime = self.runtimes[name]
            reopened = False
            async with self._lock(name):
                target = self._target(name)
                runtime = self.runtimes[name]
                if self._route_only_slurm_target(target):
                    was_live = self._route_control_route_live(target, runtime)
                    self._check_route_control(
                        target,
                        client,
                        "open",
                        route_live=was_live,
                    )
                    await self._open_slurm_route_locked(target, runtime, factor)
                    reopened = not was_live and self._target_connected_live(
                        target, runtime
                    )
            if not self._route_only_slurm_target(target):
                return self.public_status(name, client=client)
            self._ensure_jobs()
            with contextlib.suppress(Exception):
                await self.jobs.ensure_reconciled()  # type: ignore[union-attr]
            if reopened:
                await self._reattach_ready_jobs(name)
            self._wake_job_monitor()
        return self.public_status(name, client=client)

    @staticmethod
    def _managed_overrides_from_parameters(
        *,
        parameters: Mapping[str, Any] | None,
        overrides: Mapping[str, Any] | None,
        set_overrides: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Validate the single closed typed-override source for managed paths.

        Raw/nested ``parameters`` (anything other than ``{"set": {...}}``),
        multiple override sources and non-object values fail closed before any
        policy resolution or RPC.
        """
        sources: list[tuple[str, Mapping[str, Any]]] = []
        if parameters is not None:
            if not isinstance(parameters, Mapping):
                raise PolicyError("invalid_request", "'parameters' must be an object")
            if set(parameters) != {"set"} or not isinstance(
                parameters.get("set"), Mapping
            ):
                raise PolicyError(
                    "invalid_request",
                    "raw parameters are not permitted on managed targets",
                )
            sources.append(("parameters", parameters["set"]))  # type: ignore[arg-type]
        if overrides is not None:
            if not isinstance(overrides, Mapping):
                raise PolicyError("invalid_request", "'overrides' must be an object")
            sources.append(("overrides", overrides))
        if set_overrides is not None:
            if not isinstance(set_overrides, Mapping):
                raise PolicyError("invalid_request", "'set' must be an object")
            sources.append(("set", set_overrides))
        if len(sources) > 1:
            raise PolicyError(
                "invalid_request", "conflicting override sources are not permitted"
            )
        if not sources:
            return {}
        values = dict(sources[0][1])
        allowed_keys = {
            "nodes",
            "gpus-per-node",
            "cpus-per-node",
            "mem-per-node",
            "mode",
            "constraint",
            "exclude",
            "nodelist",
        }
        for key, value in values.items():
            if not isinstance(key, str) or key not in allowed_keys:
                raise PolicyError(
                    "invalid_request", "unsupported override field"
                )
            if isinstance(value, Mapping) or isinstance(value, (list, tuple)):
                raise PolicyError(
                    "invalid_request", "override values must be scalar"
                )
        return values

    async def _target_shared_managed(
        self,
        name: str,
        client: Client,
        *,
        overrides: Mapping[str, Any] | None,
        parameters: Mapping[str, Any] | None,
        root_mode: str | None,
        clean_home: str | None,
        queue: str | None,
        environment: str | None = None,
        set_overrides: Mapping[str, Any] | None = None,
        data_handles: object = None,
    ) -> dict:
        self._deny_alias_operation(name, client, "shared")
        target = self._require_known_target(name)
        if not self._is_multijob(target):
            raise web.HTTPBadRequest(text="target does not use Slurm jobs")
        normalized_data_handles = self._normalize_plan_data_handles(data_handles)
        if not normalized_data_handles:
            normalized_data_handles = None
        override_map = self._managed_overrides_from_parameters(
            parameters=parameters,
            overrides=overrides,
            set_overrides=set_overrides,
        )
        if override_map:
            raise PolicyError(
                "invalid_request",
                "overrides are not permitted for shared jobs",
            )
        if root_mode is not None or clean_home is not None:
            raise PolicyError(
                "invalid_request",
                "root_mode/clean_home overrides are not permitted for shared jobs",
            )
        try:
            preview_plan = self._managed_plan(
                name,
                client,
                kind="shared",
                queue=queue,
                environment=environment,
                overrides={},
                root_mode=None,
                clean_home=None,
                mode="preview",
                data_handles=normalized_data_handles,
            )
        except DataAccessError as exc:
            has_active_shared = False
            if self.job_store is not None:
                with contextlib.suppress(Exception):
                    has_active_shared = bool(
                        self._active_shared_records(name)
                    )
            if (
                exc.code == "shared_data_access_conflict"
                and has_active_shared
            ):
                conflict = PolicyError(
                    "shared_profile_conflict",
                    "shared job data selection or audience conflicts with the "
                    "active shared job; only an operator may replace it",
                )
                conflict.reason = "data_access_conflict"
                raise conflict from None
            raise
        if not self._shared_use_allowed(client, name):
            raise PolicyError("operation_denied", "shared access is not permitted")
        manager = self._ensure_jobs()
        async with self._shared_lock(name):
            acquire_task = asyncio.create_task(
                asyncio.to_thread(
                    manager.store.shared_lock,
                    name,
                    client.client_id,
                    lease_seconds=self.SHARED_LOCK_LEASE_SECONDS,
                    auto_renew=False,
                )
            )
            try:
                file_lock = await asyncio.shield(acquire_task)
            except asyncio.CancelledError:
                def _release_late_lock(task: asyncio.Task) -> None:
                    if task.cancelled():
                        return
                    try:
                        late_lock = task.result()
                    except BaseException:
                        return
                    with contextlib.suppress(Exception):
                        late_lock.release()

                acquire_task.add_done_callback(_release_late_lock)
                raise
            except BaseException:
                if acquire_task.done() and not acquire_task.cancelled():
                    with contextlib.suppress(BaseException):
                        late_lock = acquire_task.result()
                        late_lock.release()
                raise
            renew_stop = asyncio.Event()

            async def _renew_shared_lock() -> None:
                try:
                    while True:
                        try:
                            await asyncio.wait_for(
                                renew_stop.wait(),
                                timeout=self.SHARED_LOCK_RENEW_INTERVAL_S,
                            )
                        except asyncio.TimeoutError:
                            pass
                        else:
                            return
                        try:
                            await asyncio.to_thread(
                                file_lock.renew,
                                self.SHARED_LOCK_LEASE_SECONDS,
                            )
                        except asyncio.CancelledError:
                            raise
                        except Exception as exc:  # noqa: BLE001
                            log.warning(
                                "shared lock renewal lost for target %s: %s",
                                name,
                                type(exc).__name__,
                            )
                            return
                except asyncio.CancelledError:
                    raise

            renew_task = asyncio.create_task(_renew_shared_lock())
            try:
                workspace_capable = await self._shared_workspace_capability(
                    name
                )
                existing = None
                mismatched = None
                for candidate in reversed(self._active_shared_records(name)):
                    current = await self.refresh_job_if_stale(candidate.job_id)
                    if current.state == jobcore.TERMINAL:
                        continue
                    if self._shared_record_matches_plan(
                        current,
                        preview_plan,
                        workspace_capable=workspace_capable,
                    ):
                        existing = current
                        break
                    if mismatched is None:
                        mismatched = current
                if existing is not None:
                    gd.check_shared_reuse_data(self, client, existing)
                    if (
                        getattr(existing, "data_handles", ())
                        or normalized_data_handles
                    ):
                        refreshed = gd.record_shared_attach(
                            self, existing.job_id, client.client_id
                        )
                        if isinstance(refreshed, jobcore.JobRecord):
                            existing = refreshed
                    result = self.public_status(name, client=client)
                    result["job"] = self._job_public(existing, client=client)
                    result["job_id"] = existing.job_id
                    return result
                if mismatched is not None:
                    conflict = PolicyError(
                        "shared_profile_conflict",
                        "shared job settings differ from the active shared job; "
                        "it is not replaced automatically",
                    )
                    plan_handles = tuple(
                        getattr(preview_plan, "data_handles", ()) or ()
                    )
                    if (
                        tuple(getattr(mismatched, "data_handles", ()) or ())
                        != plan_handles
                    ):
                        conflict.reason = "data_selection_mismatch"
                    raise conflict
                if normalized_data_handles:
                    await self._require_data_mount_capability(name)
                try:
                    self._require_live_route(name, "target-shared")
                except TunnelError as exc:
                    raise PolicyError("route_closed", str(exc)) from exc
                request_id = f"shared:{name}:{uuid.uuid4().hex}"
                plan, plan_input, effective_request, snapshot, _resolution = (
                    self._managed_plan_resolved(
                        name,
                        client,
                        kind="shared",
                        queue=queue,
                        environment=environment,
                        overrides={},
                        root_mode=None,
                        clean_home=None,
                        mode="shared_create",
                        request_id=request_id,
                        data_handles=normalized_data_handles,
                    )
                )
                await self._require_environment_support(name, plan)
                await self._require_build_manifest_support(name, plan)
                await self._require_derived_clean_capability(name, plan)
                await self._require_stdout_stderr_capability(name)
                await self._require_headless_workspace_capability(name)
                if tuple(getattr(plan, "data_handles", ()) or ()):
                    await gd.prepare_job_source_mounts(
                        self,
                        name,
                        plan,
                        actor=client.client_id,
                    )
                key = self._managed_plan_key(
                    target=name,
                    principal=client.client_id,
                    request_id=request_id,
                    intent_digest=plan.intent_digest,
                )
                self._register_managed_plan(key, plan)
                try:
                    evidence = self._data_evidence_by_digest.get(
                        getattr(plan, "data_plan_digest", None) or ""
                    )
                    record = await manager.submit_managed(
                        plan,
                        effective_request,
                        snapshot,
                        settings_factory=self._managed_settings_factory,
                        data_audience_grants=evidence,
                    )
                except jobcore.RequestIdConflict as exc:
                    raise PolicyError(
                        "request_id_conflict",
                        "request id was reused with different parameters",
                    ) from exc
                except jobcore.SubmissionUncertain:
                    self._wake_job_monitor()
                    raise
                except jobcore.SubmissionRejected as exc:
                    cause = exc.cause
                    if isinstance(cause, jobcore.SchedulerRejected):
                        msg = str(cause)
                        if msg == "stale_policy":
                            raise PolicyError(
                                "stale_policy",
                                "policy revision changed before dispatch",
                            ) from exc
                        if msg == "cluster_mismatch":
                            raise PolicyError(
                                "cluster_mismatch",
                                "scheduler cluster returned by sbatch does not "
                                "match the configured cluster_id",
                            ) from exc
                        if msg.startswith("unsupported") or msg in (
                            "operator_action_required",
                            "managed_plan_unavailable",
                        ):
                            raise PolicyError(
                                "unsupported",
                                "managed submission is not supported",
                            ) from exc
                    raise
                finally:
                    self._unregister_managed_plan(key)
                self._wake_job_monitor()
                if getattr(record, "data_handles", ()):
                    refreshed = gd.record_shared_attach(
                        self, record.job_id, client.client_id
                    )
                    if isinstance(refreshed, jobcore.JobRecord):
                        record = refreshed
                result = self.public_status(name, client=client)
                result["job"] = self._job_public(record, client=client)
                result["job_id"] = record.job_id
                return result
            finally:
                renew_stop.set()
                renew_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await renew_task
                # Release synchronously so a cancellation delivered while the
                # request unwinds cannot abandon a held lock.
                with contextlib.suppress(Exception):
                    file_lock.release()

    async def target_shared(
        self,
        name: str,
        client: Client,
        *,
        overrides: dict[str, Any] | None = None,
        parameters: Mapping[str, Any] | None = None,
        root_mode: str | None = None,
        clean_home: str | None = None,
        queue: str | None = None,
        environment: str | None = None,
        set_overrides: Mapping[str, Any] | None = None,
        data_handles: object = None,
    ) -> dict:
        """Get-or-create the target's single shared job (no quota cost).

        Requires an already open route; run ``target-open`` first (with
        ``--2fa`` when the target requires it).
        """
        self._deny_alias_operation(name, client, "shared")
        target = self._target(name)
        if not self._is_multijob(target):
            raise web.HTTPBadRequest(text="target does not use Slurm jobs")
        return await self._target_shared_managed(
            name,
            client,
            overrides=overrides,
            parameters=parameters,
            root_mode=root_mode,
            clean_home=clean_home,
            queue=queue,
            environment=environment,
            set_overrides=set_overrides,
            data_handles=data_handles,
        )

    async def _target_sbatch_managed(
        self,
        name: str,
        client: Client,
        *,
        request_id: str | None,
        overrides: Mapping[str, Any] | None,
        parameters: Mapping[str, Any] | None,
        root_mode: str | None,
        clean_home: str | None,
        queue: str | None,
        walltime: str | None,
        set_overrides: Mapping[str, Any] | None = None,
        environment: str | None = None,
        supplied_fields: frozenset[str] | None = None,
        raw_supplied: Mapping[str, object] | None = None,
        run_mode: str | None = None,
        prepared_sandbox: bool | None = None,
        command: object = None,
        env: Mapping[str, str] | None = None,
        cwd: str | None = None,
        workspace_scope: str | None = None,
        workspace_mode: str | None = None,
        data_handles: object = None,
    ) -> dict:
        snapshot = self._policy_snapshot()
        resolution = None
        if self._selector_is_alias(snapshot, name):
            resolution = self._resolve_alias_selector(
                snapshot,
                client,
                name,
                kind="private",
                mode="submit",
                operation="submit",
            )
        physical_name = (
            resolution.physical_target if resolution is not None else name
        )
        target = self._require_known_target(physical_name)
        if not self._is_multijob(target):
            raise web.HTTPBadRequest(
                text="private Slurm jobs are not available on this target"
            )
        normalized_data_handles = self._normalize_plan_data_handles(data_handles)
        if not normalized_data_handles:
            normalized_data_handles = None
        request_id_v = request_id or uuid.uuid4().hex
        replay_candidate = self._has_existing_request_job(
            client,
            request_id if isinstance(request_id, str) and request_id else None,
            physical_name,
        )
        if normalized_data_handles and not replay_candidate:
            await self._require_data_mount_capability(physical_name)
        if not replay_candidate:
            try:
                self._require_live_route(physical_name, "target-sbatch")
            except TunnelError as exc:
                raise PolicyError("route_closed", str(exc)) from exc
        override_map = self._managed_overrides_from_parameters(
            parameters=parameters,
            overrides=overrides,
            set_overrides=set_overrides,
        )
        plan, plan_input, effective_request, snapshot, resolution = (
            self._managed_plan_resolved(
                name,
                client,
                kind="private",
                queue=queue,
                environment=environment,
                walltime=walltime,
                overrides=override_map,
                root_mode=root_mode,
                clean_home=clean_home,
                mode="submit",
                request_id=request_id_v,
                snapshot=snapshot,
                resolution=resolution,
                supplied_fields=supplied_fields,
                raw_supplied=raw_supplied,
                run_mode=run_mode,
                prepared_sandbox=prepared_sandbox,
                command=command,
                env=env,
                cwd=cwd,
                workspace_scope=workspace_scope,
                workspace_mode=workspace_mode,
                data_handles=normalized_data_handles,
            )
        )
        if not replay_candidate:
            await self._require_environment_support(physical_name, plan)
            await self._require_placement_capability(physical_name, plan)
            await self._require_build_manifest_support(physical_name, plan)
            await self._require_derived_clean_capability(physical_name, plan)
            await self._require_stdout_stderr_capability(physical_name)
            if (
                getattr(plan, "run_mode", None) == "headless"
                or getattr(plan, "workspace_scope", None) is not None
            ):
                await self._require_headless_workspace_capability(physical_name)
            if tuple(getattr(plan, "data_handles", ()) or ()):
                await gd.prepare_job_source_mounts(
                    self,
                    physical_name,
                    plan,
                    actor=client.client_id,
                )
        manager = self._ensure_jobs()
        key = self._managed_plan_key(
            target=name,
            selector=name,
            physical_target=physical_name,
            principal=client.client_id,
            request_id=request_id_v,
            intent_digest=plan.intent_digest,
            binding_digest=getattr(plan, "preset_binding_digest", None),
        )
        self._register_managed_plan(key, plan)
        try:
            evidence = self._data_evidence_by_digest.get(
                getattr(plan, "data_plan_digest", None) or ""
            )
            record = await manager.submit_managed(
                plan,
                effective_request,
                snapshot,
                settings_factory=self._managed_settings_factory,
                data_audience_grants=evidence,
            )
        except jobcore.RequestIdConflict as exc:
            raise PolicyError(
                "request_id_conflict",
                "request id was reused with different parameters",
            ) from exc
        except jobcore.SubmissionUncertain:
            self._wake_job_monitor()
            raise
        except jobcore.SubmissionRejected as exc:
            cause = exc.cause
            if isinstance(cause, jobcore.SchedulerRejected):
                msg = str(cause)
                if msg == "stale_policy":
                    raise PolicyError(
                        "stale_policy",
                        "policy revision changed before dispatch",
                    ) from exc
                if msg == "cluster_mismatch":
                    raise PolicyError(
                        "cluster_mismatch",
                        "scheduler cluster returned by sbatch does not match "
                        "the configured cluster_id",
                    ) from exc
                if msg == "data_capability_missing":
                    raise DataAccessError(
                        "data_capability_missing",
                        "target helper does not support structured data mounts; "
                        "update the installed helper first",
                        409,
                    ) from exc
                if msg.startswith("unsupported") or msg in (
                    "operator_action_required",
                    "managed_plan_unavailable",
                ):
                    raise PolicyError(
                        "unsupported",
                        "managed submission is not supported",
                    ) from exc
                if msg == "not_found":
                    raise PolicyError(
                        "not_found",
                        "the requested object is not available",
                    ) from exc
            raise
        finally:
            self._unregister_managed_plan(key)
        self._wake_job_monitor()
        return self._job_public(record, client=client)

    async def target_sbatch(
        self,
        name: str,
        client: Client,
        *,
        request_id: str | None = None,
        parameters: Mapping[str, Any] | None = None,
        overrides: dict[str, Any] | None = None,
        root_mode: str | None = None,
        clean_home: str | None = None,
        queue: str | None = None,
        environment: str | None = None,
        walltime: str | None = None,
        set_overrides: Mapping[str, Any] | None = None,
        supplied_fields: frozenset[str] | None = None,
        raw_supplied: Mapping[str, object] | None = None,
        run_mode: str | None = None,
        prepared_sandbox: bool | None = None,
        command: object = None,
        env: Mapping[str, str] | None = None,
        cwd: str | None = None,
        workspace_scope: str | None = None,
        workspace_mode: str | None = None,
        data_handles: object = None,
    ) -> dict:
        """Reserve a quota slot, submit one private job, return it as pending.

        Requires an already open route; run ``target-open`` first (with
        ``--2fa`` when the target requires it).
        """
        snapshot = self._policy_snapshot()
        if self._selector_is_alias(snapshot, name):
            return await self._target_sbatch_managed(
                name,
                client,
                request_id=request_id,
                overrides=overrides,
                parameters=parameters,
                root_mode=root_mode,
                clean_home=clean_home,
                queue=queue,
                walltime=walltime,
                set_overrides=set_overrides,
                environment=environment,
                supplied_fields=supplied_fields,
                raw_supplied=raw_supplied,
                run_mode=run_mode,
                prepared_sandbox=prepared_sandbox,
                command=command,
                env=env,
                cwd=cwd,
                workspace_scope=workspace_scope,
                workspace_mode=workspace_mode,
                data_handles=data_handles,
            )
        target = self._target(name)
        if not self._is_multijob(target):
            if self._normalize_plan_data_handles(data_handles):
                raise DataAccessError(
                    "data_capability_missing",
                    "data_handles require a managed Slurm container target",
                    409,
                )
            raise web.HTTPBadRequest(
                text="private Slurm jobs are not available on this target"
            )
        return await self._target_sbatch_managed(
            name,
            client,
            request_id=request_id,
            overrides=overrides,
            parameters=parameters,
            root_mode=root_mode,
            clean_home=clean_home,
            queue=queue,
            walltime=walltime,
            set_overrides=set_overrides,
            environment=environment,
            supplied_fields=supplied_fields,
            raw_supplied=raw_supplied,
            run_mode=run_mode,
            prepared_sandbox=prepared_sandbox,
            command=command,
            env=env,
            cwd=cwd,
            workspace_scope=workspace_scope,
            workspace_mode=workspace_mode,
            data_handles=data_handles,
        )

    def list_jobs(
        self, client: Client, target: str | None = None
    ) -> list[dict[str, Any]]:
        self._ensure_jobs()
        filter_selector: str | None = None
        physical_target = target
        require_visible_record = False
        if target is not None:
            snapshot = self._policy_snapshot()
            if self._selector_is_alias(snapshot, target):
                resolved, _grant, authorized = (
                    self._preset_selector_authorization(
                        snapshot, client, target
                    )
                )
                if resolved is None:
                    raise PolicyError(
                        "not_found",
                        "the requested object is not available",
                    )
                # Use the stored schema-4 alias identity; a retargeted alias
                # definition never changes the durable record's physical target.
                physical_target = None
                filter_selector = target
                require_visible_record = not authorized
            elif (
                target not in self.config.targets
                and self._stored_alias_records_exist(target)
            ):
                physical_target = None
                filter_selector = target
                require_visible_record = True
            else:
                target_cfg = self.config.targets.get(target)
                if target_cfg is None or not self._client_may_access_target(
                    client, target
                ):
                    raise PolicyError(
                        "not_found",
                        "the requested object is not available",
                    )
        visible: list[dict[str, Any]] = []
        for record in self.job_store.scan():  # type: ignore[union-attr]
            if physical_target is not None and record.target != physical_target:
                continue
            if filter_selector is not None and (
                self._record_stored_preset_alias(record) != filter_selector
            ):
                continue
            if self._record_has_preset_identity(record):
                if not self._job_record_visible(client, record):
                    continue
            else:
                if not self._client_may_access_target(client, record.target):
                    continue
                if not self._job_record_visible(client, record):
                    continue
            if record.kind == "shared":
                if not gd.check_shared_visibility(self, client, record):
                    continue
                visible.append(self._job_public(record, client=client))
            elif client.is_admin or record.owner_client_id == client.client_id:
                visible.append(
                    self._job_public(
                        record,
                        include_owner=client.is_admin,
                        client=client,
                    )
                )
        visible.sort(key=lambda item: item["created_at"])
        if filter_selector is not None and require_visible_record and not visible:
            raise PolicyError(
                "not_found", "the requested object is not available"
            )
        return visible

    async def wait_job(
        self, job_id: str, *, timeout: float = 30.0
    ) -> "jobcore.JobRecord":
        wait_seconds = _validated_job_wait_timeout(timeout)
        manager = self._ensure_jobs()
        record = manager.store.load_record(job_id)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + wait_seconds

        def _wait_done(rec: "jobcore.JobRecord") -> bool:
            if rec.state == jobcore.TERMINAL:
                return True
            return (
                getattr(rec, "run_mode", None) != "headless"
                and rec.state == jobcore.READY
            )

        while not _wait_done(record):
            remaining = deadline - loop.time()
            if remaining <= 0:
                break
            record = await self.refresh_job_if_stale(job_id)
            if _wait_done(record):
                break
            remaining = deadline - loop.time()
            if remaining <= 0:
                break
            await asyncio.sleep(min(self.job_poll_interval, remaining))
        return record

    async def _job_logs_legacy(
        self,
        record: "jobcore.JobRecord",
        stream: str,
        *,
        client: Client | None = None,
    ) -> dict[str, Any]:
        """Legacy bounded tail log read (byte-for-byte unchanged contract)."""
        result: dict[str, Any] = {
            "job_id": record.job_id,
            "target": record.target,
            "run_mode": "headless",
            "state": record.state,
            "scheduler_state": record.scheduler_state,
            "terminal_reason": record.terminal_reason,
            "slurm_job_id": record.slurm_job_id,
            "available": False,
            "code": "",
            "stdout": "",
            "stderr": "",
            "stdout_present": False,
            "stderr_present": False,
            "stdout_truncated": False,
            "stderr_truncated": False,
            "result": None,
        }
        if stream == "stdout":
            result.pop("stderr")
            result.pop("stderr_present")
            result.pop("stderr_truncated")
        elif stream == "stderr":
            result.pop("stdout")
            result.pop("stdout_present")
            result.pop("stdout_truncated")
        if not isinstance(record.slurm_job_id, str) or not record.slurm_job_id:
            result["code"] = "job_not_started"
            diagnostics = self._record_failure_diagnostics(
                record, client=client
            )
            if diagnostics:
                result["failure_diagnostics"] = diagnostics
            return result
        if not self._record_is_managed(record) or not self._managed_record_complete(record):
            result["code"] = "incomplete_binding"
            return result
        target_cfg = self._active_target(record.target)
        if target_cfg is None:
            result["code"] = "target_mismatch"
            return result
        try:
            helper = await self._transport_capability_dict(target_cfg)
        except Exception:
            result["code"] = "logs_unavailable"
            return result
        if not (
            self._helper_supports(helper, "headless_jobs_v1")
            and self._helper_supports(helper, "target_workspace_v1")
        ):
            raise PolicyError(
                "unsupported_capability",
                "target helper does not support headless job logs",
            )
        transport = self._slurm_transport()
        lifecycle = getattr(transport, "lifecycle", None)
        if not callable(lifecycle):
            result["code"] = "logs_unavailable"
            return result
        from .bundle import LifecycleRequest

        request_id = "logs-" + uuid.uuid4().hex
        try:
            outcome = lifecycle(
                target_cfg,
                LifecycleRequest(
                    request_id=request_id,
                    op="OBSERVE",
                    plan_digest=record.plan_digest,
                    managed_job_id=record.job_id,
                    scheduler_id=record.slurm_job_id,
                    partition=record.partition,
                    cluster=record.cluster,
                    site_user=(
                        target_cfg.user
                        if isinstance(target_cfg.user, str)
                        else None
                    ),
                    settings_path=record.settings_path,
                    include_logs=True,
                ),
                timeout=30.0,
            )
            if inspect.isawaitable(outcome):
                outcome = await outcome
        except Exception as exc:  # noqa: BLE001 - fail closed, no raw output
            log.warning(
                "job %s: log read failed: %s",
                record.job_id,
                type(exc).__name__,
            )
            result["code"] = "logs_unavailable"
            return result
        status = str(getattr(outcome, "status", "") or "")
        code = str(getattr(outcome, "code", "") or "")
        if status != "ok":
            result["code"] = code or status or "logs_unavailable"
            return result
        records = getattr(outcome, "records", ()) or ()
        if len(records) != 1 or not isinstance(records[0], Mapping):
            result["code"] = "malformed_logs_response"
            return result
        raw = records[0]

        def _text(name: str) -> str:
            value = raw.get(name, "")
            if not isinstance(value, str) or len(value) > 65536:
                return ""
            return value

        stdout_text = _text("stdout")
        stderr_text = _text("stderr")
        raw_result = raw.get("result")
        clean_result = None
        if isinstance(raw_result, Mapping):
            clean_result = {}
            for key in (
                "version",
                "job_id",
                "slurm_job_id",
                "exit_code",
                "state",
                "finished_at",
            ):
                value = raw_result.get(key)
                if isinstance(value, (str, int, float)) and not isinstance(value, bool):
                    if isinstance(value, str) and len(value) > 256:
                        continue
                    clean_result[key] = value
            if not clean_result:
                clean_result = None
        stdout_present = raw.get("stdout_present") is True
        stderr_present = raw.get("stderr_present") is True
        if stream == "stdout":
            selected_available = stdout_present
        elif stream == "stderr":
            selected_available = stderr_present
        else:
            selected_available = bool(
                stdout_present or stderr_present or clean_result is not None
            )
        result.update(
            {
                "available": selected_available,
                "stdout": stdout_text,
                "stderr": stderr_text,
                "stdout_present": stdout_present,
                "stderr_present": stderr_present,
                "stdout_truncated": raw.get("stdout_truncated") is True,
                "stderr_truncated": raw.get("stderr_truncated") is True,
                "result": clean_result,
            }
        )
        if stream == "stdout":
            result.pop("stderr", None)
            result.pop("stderr_present", None)
            result.pop("stderr_truncated", None)
        elif stream == "stderr":
            result.pop("stdout", None)
            result.pop("stdout_present", None)
            result.pop("stdout_truncated", None)
        if not result["available"]:
            result["code"] = "logs_not_created"
        return result

    async def job_logs(
        self,
        client: Client,
        job_id: str,
        *,
        stream: str = "both",
        offset: int | None = None,
        limit: int | None = None,
    ) -> dict[str, Any]:
        """Return a bounded tail or offset page of a headless job's Slurm logs.

        Legacy mode (offset and limit omitted) keeps the exact bounded 32 KiB
        tail contract.  Paging mode (offset supplied) returns one sanitized
        page per selected stream with raw offset/size/eof metadata.  Headless
        log reads are owner-only with no administrator bypass.
        """
        if stream not in ("both", "stdout", "stderr"):
            raise PolicyError(
                "invalid_request", "stream must be 'both', 'stdout' or 'stderr'"
            )
        if offset is None and limit is not None:
            raise PolicyError("invalid_request", "limit requires offset")
        if offset is not None and (
            type(offset) is not int
            or offset < 0
            or offset > _MAX_QUERY_OFFSET
        ):
            raise PolicyError(
                "invalid_request", "offset must be a non-negative integer"
            )
        if limit is not None and (
            type(limit) is not int
            or not _JOB_LOG_PAGING_MIN_LIMIT
            <= limit
            <= _JOB_LOG_PAGING_MAX_LIMIT
        ):
            raise PolicyError(
                "invalid_request", "limit must be between 4 and 32768"
            )
        if offset is None and limit is None:
            record = self._authorized_log_job(client, job_id)
            if getattr(record, "run_mode", None) != "headless":
                raise PolicyError(
                    "invalid_request",
                    "job logs are available for headless jobs only",
                )
            return await self._job_logs_legacy(record, stream, client=client)
        with self._ended_by_revocation(client):
            return await self._job_logs_paged(
                client, job_id, stream, offset, limit
            )

    async def _job_logs_paged(
        self,
        client: Client,
        job_id: str,
        stream: str,
        offset: int | None,
        limit: int | None,
    ) -> dict[str, Any]:
        record = self._authorized_log_job(client, job_id)
        if getattr(record, "run_mode", None) != "headless":
            raise PolicyError(
                "invalid_request", "job logs are available for headless jobs only"
            )
        limit_value = (
            _JOB_LOG_PAGING_DEFAULT_LIMIT if limit is None else limit
        )
        offset_value = int(offset) if offset is not None else 0
        base = _job_logs_paging_base(
            record, stream, offset_value, limit_value
        )
        if not isinstance(record.slurm_job_id, str) or not record.slurm_job_id:
            base["code"] = "job_not_started"
            diagnostics = self._record_failure_diagnostics(
                record, client=client
            )
            if diagnostics:
                base["failure_diagnostics"] = diagnostics
            return base
        if not self._record_is_managed(record) or not self._managed_record_complete(
            record
        ):
            base["code"] = "incomplete_binding"
            return base
        target_cfg = self._active_target(record.target)
        if target_cfg is None:
            base["code"] = "target_mismatch"
            return base
        post_check, expected_digest = self._authorize_paged_log_retrieval(
            record, target_cfg
        )
        await self._require_job_retrieval_capability(
            target_cfg,
            requires_data_mount=bool(
                getattr(record, "data_handles", ()) or ()
            ),
            mode="logs_paging",
        )
        transport = self._slurm_transport()
        lifecycle = getattr(transport, "lifecycle", None)
        if not callable(lifecycle):
            raise PolicyError(
                "job_unavailable", "job log paging is unavailable"
            )
        from .bundle import LifecycleRequest

        request_id = "logs-" + uuid.uuid4().hex
        try:
            outcome = lifecycle(
                target_cfg,
                LifecycleRequest(
                    request_id=request_id,
                    op="OBSERVE",
                    plan_digest=record.plan_digest,
                    managed_job_id=record.job_id,
                    scheduler_id=record.slurm_job_id,
                    partition=record.partition,
                    cluster=record.cluster,
                    site_user=(
                        target_cfg.user
                        if isinstance(target_cfg.user, str)
                        else None
                    ),
                    settings_path=record.settings_path,
                    include_logs=True,
                    log_offset=offset_value,
                    log_limit=limit_value,
                    expected_data_plan_digest=expected_digest,
                ),
                timeout=30.0,
            )
            if inspect.isawaitable(outcome):
                outcome = await outcome
        except Exception as exc:  # noqa: BLE001 - fail closed, no raw output
            log.warning(
                "job %s: paged log read failed: %s",
                record.job_id,
                type(exc).__name__,
            )
            self._recheck_active_target(record.target)
            post_check()
            base["code"] = "job_unavailable"
            return base
        self._recheck_active_target(record.target)
        post_check()
        status = str(getattr(outcome, "status", "") or "")
        code = str(getattr(outcome, "code", "") or "")
        if status != "ok":
            base["code"] = _map_paging_log_helper_failure(
                record, status, code
            )
            return base
        parser_version = str(getattr(outcome, "parser_version", "") or "")
        if parser_version != _LOGS_PARSER:
            base["code"] = "job_unavailable"
            return base
        records = getattr(outcome, "records", ()) or ()
        if len(records) != 1 or not isinstance(records[0], Mapping):
            base["code"] = "job_unavailable"
            return base
        try:
            return _validate_logs_page_record(
                record,
                records[0],
                stream=stream,
                offset=offset_value,
                limit=limit_value,
            )
        except _RetrievalMalformed:
            base["code"] = "job_unavailable"
            return base

    async def _dispatch_artifact_observe(
        self,
        record: "jobcore.JobRecord",
        target_cfg: TargetConfig,
        *,
        expected_data_plan_digest: str | None,
        artifact_op: str,
        mount: str,
        path: str,
        recursive: bool | None = None,
        cursor: str | None = None,
        entry_limit: int | None = None,
        offset: int | None = None,
        byte_limit: int | None = None,
        version: str | None = None,
    ):
        transport = self._slurm_transport()
        lifecycle = getattr(transport, "lifecycle", None)
        if not callable(lifecycle):
            raise PolicyError(
                "job_unavailable", "job artifacts are unavailable"
            )
        from .bundle import LifecycleRequest

        request_id = "artifacts-" + uuid.uuid4().hex
        try:
            outcome = lifecycle(
                target_cfg,
                LifecycleRequest(
                    request_id=request_id,
                    op="OBSERVE",
                    plan_digest=record.plan_digest,
                    managed_job_id=record.job_id,
                    scheduler_id=record.slurm_job_id,
                    partition=record.partition,
                    cluster=record.cluster,
                    site_user=(
                        target_cfg.user
                        if isinstance(target_cfg.user, str)
                        else None
                    ),
                    settings_path=record.settings_path,
                    expected_data_plan_digest=expected_data_plan_digest,
                    artifact_op=artifact_op,
                    artifact_mount=mount,
                    artifact_path=path,
                    artifact_recursive=recursive,
                    artifact_cursor=cursor,
                    artifact_entry_limit=entry_limit,
                    artifact_offset=offset,
                    artifact_byte_limit=byte_limit,
                    artifact_version=version,
                ),
                timeout=30.0,
            )
            if inspect.isawaitable(outcome):
                outcome = await outcome
        except Exception as exc:  # noqa: BLE001 - fail closed, no raw output
            log.warning(
                "job %s: artifact %s failed: %s",
                record.job_id,
                artifact_op,
                type(exc).__name__,
            )
            self._recheck_active_target(record.target)
            raise PolicyError(
                "job_unavailable", "job artifacts are unavailable"
            ) from None
        status = str(getattr(outcome, "status", "") or "")
        code = str(getattr(outcome, "code", "") or "")
        if status != "ok":
            mapped = _map_artifact_helper_failure(status, code)
            raise PolicyError(
                mapped,
                _ARTIFACT_ERROR_MESSAGES.get(
                    mapped, "job artifacts are unavailable"
                ),
            )
        return outcome

    async def job_artifact_list(
        self,
        client: Client,
        job_id: str,
        *,
        mount: str,
        path: str = "",
        recursive: bool = False,
        cursor: str | None = None,
        limit: int = _ARTIFACT_LIST_DEFAULT_LIMIT,
    ) -> dict[str, Any]:
        """List current directories/files under one recorded headless mount."""
        with self._ended_by_revocation(client):
            return await self._job_artifact_list(
                client,
                job_id,
                mount=mount,
                path=path,
                recursive=recursive,
                cursor=cursor,
                limit=limit,
            )

    async def _job_artifact_list(
        self,
        client: Client,
        job_id: str,
        *,
        mount: str,
        path: str = "",
        recursive: bool = False,
        cursor: str | None = None,
        limit: int = _ARTIFACT_LIST_DEFAULT_LIMIT,
    ) -> dict[str, Any]:
        record = self._authorized_owned_headless_job(
            client, job_id, require_terminal=True
        )
        target_cfg = self._active_target(record.target)
        if target_cfg is None:
            raise PolicyError(
                "target_mismatch", "recorded target is not configured"
            )
        post_check, expected_digest = self._authorize_artifact_mount(
            record, target_cfg, mount
        )
        await self._require_job_retrieval_capability(
            target_cfg,
            requires_data_mount=mount != "workspace",
            mode="artifact",
        )
        outcome = await self._dispatch_artifact_observe(
            record,
            target_cfg,
            expected_data_plan_digest=expected_digest,
            artifact_op="list",
            mount=mount,
            path=path,
            recursive=recursive,
            cursor=cursor,
            entry_limit=limit,
        )
        self._recheck_active_target(record.target)
        if (
            str(getattr(outcome, "parser_version", "") or "")
            != _ARTIFACT_LIST_PARSER
        ):
            raise PolicyError(
                "job_unavailable", "job artifacts are unavailable"
            )
        records = getattr(outcome, "records", ()) or ()
        if len(records) != 1 or not isinstance(records[0], Mapping):
            raise PolicyError(
                "job_unavailable", "job artifacts are unavailable"
            )
        try:
            result = _validate_artifact_list_record(
                record,
                records[0],
                mount=mount,
                path=path,
                recursive=recursive,
                limit=limit,
            )
        except _RetrievalMalformed:
            raise PolicyError(
                "job_unavailable", "job artifacts are unavailable"
            ) from None
        post_check()
        return result

    async def job_artifact_read(
        self,
        client: Client,
        job_id: str,
        *,
        mount: str,
        path: str,
        offset: int = 0,
        limit: int = _ARTIFACT_READ_DEFAULT_LIMIT,
        version: str | None = None,
    ) -> dict[str, Any]:
        """Read one bounded page of current artifact bytes from a headless job."""
        with self._ended_by_revocation(client):
            return await self._job_artifact_read(
                client,
                job_id,
                mount=mount,
                path=path,
                offset=offset,
                limit=limit,
                version=version,
            )

    async def _job_artifact_read(
        self,
        client: Client,
        job_id: str,
        *,
        mount: str,
        path: str,
        offset: int = 0,
        limit: int = _ARTIFACT_READ_DEFAULT_LIMIT,
        version: str | None = None,
    ) -> dict[str, Any]:
        record = self._authorized_owned_headless_job(
            client, job_id, require_terminal=True
        )
        target_cfg = self._active_target(record.target)
        if target_cfg is None:
            raise PolicyError(
                "target_mismatch", "recorded target is not configured"
            )
        post_check, expected_digest = self._authorize_artifact_mount(
            record, target_cfg, mount
        )
        await self._require_job_retrieval_capability(
            target_cfg,
            requires_data_mount=mount != "workspace",
            mode="artifact",
        )
        outcome = await self._dispatch_artifact_observe(
            record,
            target_cfg,
            expected_data_plan_digest=expected_digest,
            artifact_op="read",
            mount=mount,
            path=path,
            offset=offset,
            byte_limit=limit,
            version=version,
        )
        self._recheck_active_target(record.target)
        if (
            str(getattr(outcome, "parser_version", "") or "")
            != _ARTIFACT_READ_PARSER
        ):
            raise PolicyError(
                "job_unavailable", "job artifacts are unavailable"
            )
        records = getattr(outcome, "records", ()) or ()
        if len(records) != 1 or not isinstance(records[0], Mapping):
            raise PolicyError(
                "job_unavailable", "job artifacts are unavailable"
            )
        try:
            result = _validate_artifact_read_record(
                record,
                records[0],
                mount=mount,
                path=path,
                offset=offset,
                limit=limit,
                version=version,
            )
        except _RetrievalMalformed:
            raise PolicyError(
                "job_unavailable", "job artifacts are unavailable"
            ) from None
        except _ArtifactChanged:
            raise PolicyError(
                "artifact_changed", "artifact changed during retrieval"
            ) from None
        post_check()
        return result

    async def _cleanup_job_resources(
        self, job_id: str, reason: str, *, detach: bool = True
    ) -> None:
        """Close only one job's PTY/SFTP/SSH resources.

        A stop or terminal transition of job B must never invalidate job A:
        sessions are filtered by ``job_id``, the file service retires only that
        job's state and the backend drops only that job's cached generation.
        A managed job's login-side relay is stopped through the typed DETACH
        operation before local resources are dropped (best effort; never
        scancels the Slurm allocation).
        """
        if detach:
            record = None
            if self.job_store is not None:
                with contextlib.suppress(Exception):
                    record = self.job_store.try_load_record(job_id)
            if (
                record is not None
                and self._record_is_managed(record)
                and getattr(record, "run_mode", None) != "headless"
            ):
                with contextlib.suppress(Exception):
                    await self._managed_detach_dispatch(record)
        with contextlib.suppress(Exception):
            await self.sessions.close_for_job(job_id, reason=reason)
        with contextlib.suppress(Exception):
            await self.files.close_job(job_id)
        with contextlib.suppress(Exception):
            await self._close_job_forward(job_id)
        with contextlib.suppress(Exception):
            await self.backend.disconnect_job(job_id)

    async def _close_job_forward(
        self, job_id: str, *, generation: int | None = None
    ) -> None:
        """Release a direct job transport forward on whichever route owns it."""
        for runtime in list(self.runtimes.values()):
            tunnel = runtime.tunnel
            if tunnel is None:
                continue
            closer = getattr(tunnel, "close_job_forward", None)
            if closer is None:
                continue
            with contextlib.suppress(Exception):
                if generation is None:
                    await closer(job_id)
                else:
                    await closer(job_id, generation=generation)

    async def _close_target_job_forwards(self, name: str) -> None:
        """Release direct job forwards for one target before its route stops."""
        if self.job_store is None:
            return
        try:
            records = list(self.job_store.scan())
        except Exception:  # noqa: BLE001 - teardown must not be blocked by disk
            return
        for record in records:
            if record.target == name:
                with contextlib.suppress(Exception):
                    await self._close_job_forward(record.job_id)

    async def detach_job(self, client: Client, job_id: str) -> dict[str, Any]:
        """Stop the login relay without cancelling the Slurm allocation."""
        record = self._authorized_job(client, job_id, admin_control=True)
        if record.kind == "shared" and not client.is_admin:
            raise web.HTTPForbidden(text="forbidden")
        if getattr(record, "run_mode", None) == "headless":
            raise PolicyError(
                "headless_no_endpoint",
                f"job {job_id!r} is headless and has no relay to detach",
            )
        if record.state != jobcore.READY:
            raise web.HTTPConflict(
                text=f"job {job_id!r} is not ready (state {record.state})"
            )
        if self._record_is_managed(record):
            await self._ensure_managed_route_connected(
                record.target, client, "detach"
            )
            if not await self._managed_detach_dispatch(record):
                raise jobcore.JobError("managed detach is unavailable")
        else:
            raise jobcore.JobError(_NON_MANAGED_RECORD_ERROR)
        await self._cleanup_job_resources(
            record.job_id, reason="job detached", detach=False
        )
        current = self.job_store.load_record(record.job_id)
        self._detached_jobs[current.job_id] = current.generation
        return self._job_public(current, client=client)

    async def cancel_job(self, client: Client, job_id: str) -> dict[str, Any]:
        record = self._authorized_job(client, job_id, admin_control=True)
        if record.kind == "shared" and not client.is_admin:
            raise web.HTTPForbidden(text="forbidden")
        if (
            self._record_is_managed(record)
            and isinstance(record.slurm_job_id, str)
            and record.slurm_job_id
        ):
            await self._ensure_managed_route_connected(
                record.target, client, "cancel"
            )
        manager = self._ensure_jobs()
        try:
            updated = await manager.stop(record.job_id)
        except jobcore.IllegalTransition as exc:
            raise web.HTTPConflict(text=str(exc)) from exc
        # The cancellation is authoritative: this job's sessions, SFTP state
        # and cached connection go away; other jobs are untouched.
        await self._cleanup_job_resources(updated.job_id, reason="job stopped")
        self._detached_jobs.pop(updated.job_id, None)
        self._wake_job_monitor()
        return self._job_public(updated, client=client)

    # -- HTTP handlers -----------------------------------------------------
    @staticmethod
    def _begin_audit(
        request: web.Request,
        client: Client | None,
        target: str | None,
        operation: str,
    ) -> None:
        request["audit_context"] = {
            "principal": client.client_id if client is not None else None,
            "target": target,
            "operation": operation,
            "outcome": "unknown",
        }

    @staticmethod
    def _audit_success(
        request: web.Request,
        *,
        outcome: str = "success",
        code: str = "",
        **extra: Any,
    ) -> None:
        if outcome in ("unavailable", "inconclusive", "malformed") or not code:
            remote_outcome, remote_code = _remote_error_audit(request)
            if remote_outcome is not None and outcome != "success":
                outcome = remote_outcome
                code = remote_code or code
            elif remote_outcome is not None and outcome == "success":
                outcome = remote_outcome
                code = remote_code or code
        _audit_request(
            request, outcome=outcome, code=code, http_status=200, **extra
        )

    @staticmethod
    def _parse_managed_overrides(
        body: Mapping[str, Any], *, allow_parameters: bool = True
    ) -> dict[str, Any]:
        present = [
            key for key in ("parameters", "overrides", "set") if key in body
        ]
        if len(present) > 1:
            raise PolicyError(
                "invalid_request", "conflicting override sources are not permitted"
            )
        if not present:
            return {}
        key = present[0]
        value = body.get(key)
        if key == "parameters":
            if not allow_parameters:
                raise PolicyError(
                    "invalid_request",
                    "raw parameters are not permitted on managed targets",
                )
            if (
                not isinstance(value, Mapping)
                or set(value) != {"set"}
                or not isinstance(value.get("set"), Mapping)
            ):
                raise PolicyError(
                    "invalid_request",
                    "raw parameters are not permitted on managed targets",
                )
            raw = value["set"]
        else:
            if not isinstance(value, Mapping):
                raise PolicyError(
                    "invalid_request", f"'{key}' must be an object of override values"
                )
            raw = value
        allowed_keys = {
            "nodes",
            "gpus-per-node",
            "cpus-per-node",
            "mem-per-node",
            "mode",
            "constraint",
            "exclude",
            "nodelist",
        }
        for override_key, override_value in raw.items():
            if not isinstance(override_key, str) or override_key not in allowed_keys:
                raise PolicyError(
                    "invalid_request", "unsupported override field"
                )
            if isinstance(override_value, Mapping) or isinstance(
                override_value, (list, tuple)
            ):
                raise PolicyError(
                    "invalid_request", "override values must be scalar"
                )
        return dict(raw)

    def _managed_request_presence(
        self, body: Mapping[str, Any]
    ) -> tuple[frozenset[str], dict[str, object]]:
        supplied: set[str] = set()
        raw_supplied: dict[str, object] = {}
        for key in ("queue", "environment", "walltime"):
            if key in body:
                supplied.add(key)
                raw_supplied[key] = body.get(key)
        present = [key for key in ("parameters", "overrides", "set") if key in body]
        if len(present) == 1:
            source = body.get(present[0])
            raw_map: Mapping[str, Any] = {}
            if present[0] == "parameters":
                if isinstance(source, Mapping) and isinstance(
                    source.get("set"), Mapping
                ):
                    raw_map = source["set"]  # type: ignore[assignment]
            elif isinstance(source, Mapping):
                raw_map = source
            for key, value in raw_map.items():
                if isinstance(key, str):
                    supplied.add(f"overrides.{key}")
                    raw_supplied[f"overrides.{key}"] = value
        return frozenset(supplied), raw_supplied

    async def _transport_capability_dict(self, target: TargetConfig) -> dict[str, Any]:
        fallback = {
            "available": False,
            "reason": "operator_action_required",
            "operations": [],
            "inspect_kinds": [],
            "protocol": None,
            "helper_protocol": 1,
            "min_helper_protocol": 1,
            "mux_protocol": None,
            "environment_support": False,
            "job_name_binding_v1": False,
            "stdout_stderr_separated": False,
            "test_only_estimate": False,
            "build_manifest_v2": False,
            "headless_jobs_v1": False,
            "target_workspace_v1": False,
            "data_mounts_v1": False,
            "job_artifacts_v1": False,
            "data_source_create_v1": False,
            "placement_overrides_v1": False,
            "test_only_placement_verify_v1": False,
            "derived_clean_v1": False,
            "parser_version": "",
            "parser_versions": {},
        }
        try:
            transport = self._slurm_transport()
            fn = getattr(transport, "deployed_capabilities", None)
            if not callable(fn):
                fn = getattr(transport, "capabilities", None)
            if not callable(fn):
                return fallback
            caps = fn(target)
            if inspect.isawaitable(caps):
                caps = await caps
        except Exception:  # noqa: BLE001 - fail closed capability view
            return fallback
        if hasattr(caps, "to_dict"):
            try:
                raw = dict(caps.to_dict())
            except Exception:  # noqa: BLE001
                return fallback
        elif isinstance(caps, Mapping):
            raw = dict(caps)
        else:
            raw = {
                "available": bool(getattr(caps, "available", False)),
                "reason": getattr(caps, "reason", None),
                "operations": sorted(
                    str(op)
                    for op in (
                        getattr(caps, "operations", ())
                        or getattr(caps, "capabilities", ())
                    )
                ),
                "inspect_kinds": sorted(
                    str(op)
                    for op in (
                        getattr(caps, "inspect_kinds", ())
                        or getattr(caps, "inspect_operations", ())
                    )
                ),
                "protocol": getattr(caps, "protocol", None),
                "helper_protocol": getattr(caps, "helper_protocol", 1),
                "min_helper_protocol": getattr(caps, "min_helper_protocol", 1),
                "mux_protocol": getattr(caps, "mux_protocol", None),
                "environment_support": bool(
                    getattr(caps, "environment_support", False)
                ),
                "job_name_binding_v1": getattr(caps, "job_name_binding_v1", False)
                is True,
                "stdout_stderr_separated": getattr(
                    caps, "stdout_stderr_separated", False
                )
                is True,
                "test_only_estimate": getattr(caps, "test_only_estimate", False)
                is True,
                "build_manifest_v2": getattr(caps, "build_manifest_v2", False)
                is True,
                "headless_jobs_v1": getattr(caps, "headless_jobs_v1", False)
                is True,
                "target_workspace_v1": getattr(
                    caps, "target_workspace_v1", False
                )
                is True,
                "data_mounts_v1": getattr(caps, "data_mounts_v1", False)
                is True,
                "job_artifacts_v1": getattr(caps, "job_artifacts_v1", False)
                is True,
                "data_source_create_v1": getattr(
                    caps, "data_source_create_v1", False
                )
                is True,
                "placement_overrides_v1": getattr(
                    caps, "placement_overrides_v1", False
                )
                is True,
                "test_only_placement_verify_v1": getattr(
                    caps, "test_only_placement_verify_v1", False
                )
                is True,
                "derived_clean_v1": getattr(caps, "derived_clean_v1", False)
                is True,
                "parser_version": getattr(caps, "parser_version", ""),
                "renderer_revision": getattr(caps, "renderer_revision", ""),
                "bundle_revision": getattr(caps, "bundle_revision", ""),
                "parser_versions": dict(
                    getattr(caps, "parser_versions", {}) or {}
                ),
            }
        ops = raw.get("operations") or raw.get("capabilities") or ()
        if isinstance(ops, str):
            ops = [ops]
        try:
            raw["operations"] = sorted(str(op) for op in ops)
        except TypeError:
            raw["operations"] = []
        kinds = raw.get("inspect_kinds") or raw.get("inspect_operations") or ()
        if isinstance(kinds, str):
            kinds = [kinds]
        try:
            raw["inspect_kinds"] = sorted(str(item) for item in kinds)
        except TypeError:
            raw["inspect_kinds"] = []
        if "available" not in raw:
            raw["available"] = bool(getattr(caps, "available", False))
        if "reason" not in raw:
            raw["reason"] = getattr(caps, "reason", None)
        if "environment_support" not in raw:
            raw["environment_support"] = bool(
                getattr(caps, "environment_support", False)
            )
        for capability_key in (
            "headless_jobs_v1",
            "target_workspace_v1",
            "data_mounts_v1",
            "job_artifacts_v1",
            "data_source_create_v1",
            "placement_overrides_v1",
            "test_only_placement_verify_v1",
            "derived_clean_v1",
        ):
            if capability_key not in raw:
                raw[capability_key] = (
                    getattr(caps, capability_key, False) is True
                )
        parser_versions = raw.get("parser_versions")
        raw["parser_versions"] = (
            dict(parser_versions)
            if isinstance(parser_versions, Mapping)
            else {}
        )
        return raw

    async def _require_placement_capability(
        self, name: str, plan: Any
    ) -> None:
        """Reject placement overrides when the deployed helper lacks them."""
        placement_overrides = getattr(plan, "placement_overrides", None)
        if not placement_overrides:
            return
        target = self.config.targets.get(name)
        if target is None:
            raise PolicyError(
                "stale_policy",
                "target is no longer configured; reload and retry",
            )
        helper = await self._transport_capability_dict(target)
        if not self._helper_supports(helper, "placement_overrides_v1"):
            raise PolicyError(
                "unsupported_capability",
                "target helper does not support placement overrides; "
                "update the installed helper before submitting placement jobs",
            )

    async def _require_environment_support(
        self, name: str, plan: Any
    ) -> None:
        """Reject a canonical queue-local environment flow on an old helper."""
        target = self.config.targets.get(name)
        if target is None:
            raise PolicyError(
                "stale_policy",
                "target is no longer configured; reload and retry",
            )
        helper = await self._transport_capability_dict(target)
        if not self._helper_supports(helper, "environment_support"):
            raise PolicyError(
                "unsupported",
                "target helper does not support queue-local environments; "
                "update the installed helper before starting environment jobs",
            )

    async def _require_build_manifest_support(
        self, name: str, plan: Any
    ) -> None:
        """Reject a new canonical build when the helper lacks manifest v2."""
        target = self.config.targets.get(name)
        if target is None:
            raise PolicyError(
                "stale_policy",
                "target is no longer configured; reload and retry",
            )
        helper = await self._transport_capability_dict(target)
        if not self._helper_supports(helper, "build_manifest_v2"):
            raise PolicyError(
                "unsupported_capability",
                "target helper does not support build manifest v2; "
                "update the installed helper before starting new builds",
            )

    async def _require_derived_clean_capability(
        self, name: str, plan: Any
    ) -> None:
        """Reject derived clean when the deployed helper lacks the capability."""
        if getattr(plan, "clean_source", None) != "derived":
            return
        target = self.config.targets.get(name)
        if target is None:
            raise PolicyError(
                "stale_policy",
                "target is no longer configured; reload and retry",
            )
        helper = await self._transport_capability_dict(target)
        if not self._helper_supports(helper, "derived_clean_v1"):
            raise PolicyError(
                "unsupported_capability",
                "target helper does not support derived clean; "
                "update the installed helper before starting derived clean jobs",
            )

    async def _require_stdout_stderr_capability(self, name: str) -> None:
        """Require explicit stdout/stderr separation for typed outcomes."""
        target = self.config.targets.get(name)
        if target is None:
            raise PolicyError(
                "stale_policy",
                "target is no longer configured; reload and retry",
            )
        helper = await self._transport_capability_dict(target)
        if not self._helper_supports(helper, "stdout_stderr_separated"):
            raise PolicyError(
                "unsupported_capability",
                "target helper does not support stdout/stderr separation; "
                "update the installed helper before managed results",
            )

    async def _require_headless_workspace_capability(self, name: str) -> None:
        """Require a helper that understands headless jobs and workspaces."""
        target = self.config.targets.get(name)
        if target is None:
            raise PolicyError(
                "stale_policy",
                "target is no longer configured; reload and retry",
            )
        helper = await self._transport_capability_dict(target)
        if not (
            self._helper_supports(helper, "headless_jobs_v1")
            and self._helper_supports(helper, "target_workspace_v1")
        ):
            raise PolicyError(
                "unsupported_capability",
                "target helper does not support headless jobs or target "
                "workspaces; update the installed helper first",
            )

    async def _require_data_mount_capability(self, name: str) -> None:
        """Require the deployed helper to advertise ``data_mounts_v1``."""
        target = self.config.targets.get(name)
        if target is None:
            raise DataAccessError(
                "data_capability_missing",
                "target is no longer configured",
                409,
            )
        helper = await self._transport_capability_dict(target)
        if not self._helper_supports(helper, "data_mounts_v1"):
            raise DataAccessError(
                "data_capability_missing",
                "target helper does not support structured data mounts; "
                "update the installed helper first",
                409,
            )

    def _record_expected_data_plan_digest(
        self, record: "jobcore.JobRecord"
    ) -> str | None:
        handles = tuple(getattr(record, "data_handles", ()) or ())
        if not handles:
            return None
        digest = getattr(record, "data_plan_digest", None)
        if not isinstance(digest, str):
            raise PolicyError(
                "job_unavailable", "recorded data plan is unavailable"
            )
        matched = _DATA_PLAN_DIGEST_RE.fullmatch(digest)
        if matched is None:
            raise PolicyError(
                "job_unavailable", "recorded data plan is unavailable"
            )
        return matched.group(1)

    async def _require_job_retrieval_capability(
        self,
        target_cfg: TargetConfig,
        *,
        requires_data_mount: bool,
        mode: str,
    ) -> None:
        name = self._target_name_of(target_cfg)
        if (
            self.slurm_transport is None
            and self._live_tunnel_for_target(name) is None
        ):
            raise PolicyError(
                "job_unavailable", "target route is not connected"
            )
        helper = await self._transport_capability_dict(target_cfg)
        if helper.get("available") is not True:
            message = (
                "job artifacts are unavailable"
                if mode == "artifact"
                else "job log paging is unavailable"
            )
            raise PolicyError("job_unavailable", message)
        required = (
            "headless_jobs_v1",
            "target_workspace_v1",
            "job_artifacts_v1",
        )
        for key in required:
            if not self._helper_supports(helper, key):
                raise PolicyError(
                    "unsupported_capability",
                    "target helper does not support headless job retrieval",
                )
        if requires_data_mount and not self._helper_supports(
            helper, "data_mounts_v1"
        ):
            raise PolicyError(
                "unsupported_capability",
                "target helper does not support headless job retrieval",
            )

    def _recheck_active_target(self, name: str) -> TargetConfig:
        target = self._active_target(name)
        if target is None:
            raise PolicyError(
                "target_mismatch", "recorded target is not configured"
            )
        return target

    def _record_data_grant_recheck(self, record: "jobcore.JobRecord"):
        plan = gd.reconstruct_record_plan(record)

        def _data_post_check() -> None:
            ok, reason = self._data_access().recheck_plan_for_activation(
                plan=plan,
                client=record.owner_client_id,
                target=record.target,
                shared=False,
                audience=(),
            )
            if not ok:
                code = _DATA_RETRIEVAL_REASON_CODES.get(
                    reason or "", "data_access_denied"
                )
                raise PolicyError(
                    code, "data grant or source is no longer available"
                )

        return _data_post_check

    def _authorize_paged_log_retrieval(
        self,
        record: "jobcore.JobRecord",
        target_cfg: TargetConfig,
    ):
        handles = tuple(getattr(record, "data_handles", ()) or ())
        mounts = tuple(getattr(record, "data_mounts", ()) or ())
        workspace_scope = getattr(record, "workspace_scope", None)
        checks = []
        expected_digest = None
        if workspace_scope is not None:
            workspace_post, expected_digest = self._authorize_artifact_mount(
                record, target_cfg, "workspace"
            )
            checks.append(workspace_post)
        elif (
            getattr(record, "workspace_mode", None) is not None
            or getattr(record, "workspace_dir", None) is not None
        ):
            raise PolicyError(
                "job_unavailable", "recorded workspace is no longer available"
            )
        if handles or mounts:
            if not handles:
                raise PolicyError(
                    "job_unavailable", "recorded data plan is unavailable"
                )
            expected_digest = self._record_expected_data_plan_digest(record)
            if expected_digest is None:
                raise PolicyError(
                    "job_unavailable", "recorded data plan is unavailable"
                )
            data_post = self._record_data_grant_recheck(record)
            data_post()
            checks.append(data_post)
        if not checks:
            return (lambda: None), expected_digest
        if len(checks) == 1:
            return checks[0], expected_digest

        def _post_check() -> None:
            for check in checks:
                check()

        return _post_check, expected_digest

    def _authorize_artifact_mount(
        self,
        record: "jobcore.JobRecord",
        target_cfg: TargetConfig,
        mount: str,
    ):
        if mount == "workspace":
            scope = getattr(record, "workspace_scope", None)
            mode = getattr(record, "workspace_mode", None)
            workspace_dir = getattr(record, "workspace_dir", None)
            if (
                scope not in ("private", "shared")
                or mode not in ("ro", "rw")
                or not isinstance(workspace_dir, str)
                or not workspace_dir
            ):
                raise PolicyError(
                    "mount_not_selected", "recorded workspace is not selected"
                )
            try:
                expected_dir = workspace_dir_for_principal(
                    target_cfg, record.owner_client_id, scope
                )
            except Exception:  # noqa: BLE001 - fail closed on layout defect
                raise PolicyError(
                    "job_unavailable",
                    "recorded workspace is no longer available",
                ) from None
            if expected_dir != workspace_dir:
                raise PolicyError(
                    "job_unavailable",
                    "recorded workspace is no longer available",
                )
            if scope == "shared":
                if not self._shared_use_allowed_for_principal(
                    record.owner_client_id, record.target
                ):
                    raise PolicyError(
                        "data_access_denied",
                        "shared workspace access is no longer permitted",
                    )

                def _post_check() -> None:
                    if not self._shared_use_allowed_for_principal(
                        record.owner_client_id, record.target
                    ):
                        raise PolicyError(
                            "data_access_denied",
                            "shared workspace access is no longer permitted",
                        )
            else:

                def _post_check() -> None:
                    return None
            expected_digest = self._record_expected_data_plan_digest(record)
            return _post_check, expected_digest
        handles = tuple(getattr(record, "data_handles", ()) or ())
        if mount not in handles:
            raise PolicyError(
                "mount_not_selected", "recorded data mount is not selected"
            )
        mounts = getattr(record, "data_mounts", ()) or ()
        if not any(
            isinstance(item, Mapping) and item.get("handle") == mount
            for item in mounts
        ):
            raise PolicyError(
                "mount_not_selected", "recorded data mount is not selected"
            )
        expected_digest = self._record_expected_data_plan_digest(record)
        if expected_digest is None:
            raise PolicyError(
                "job_unavailable", "recorded data plan is unavailable"
            )
        _data_post_check = self._record_data_grant_recheck(record)
        _data_post_check()
        return _data_post_check, expected_digest

    @staticmethod
    def _settings_require_build_manifest_v2(
        settings: Mapping[str, Any] | None,
    ) -> bool:
        if not isinstance(settings, Mapping):
            return False
        keys = (
            "COMPUTEMCP_BUILD_REVISION",
            "COMPUTEMCP_BUILD_SETUP_DIGEST",
            "COMPUTEMCP_BUILD_HELPER_REVISION",
        )
        return all(
            isinstance(settings.get(key), str) and bool(settings.get(key))
            for key in keys
        )

    async def _capabilities_payload(
        self, client: Client, name: str
    ) -> dict[str, Any]:
        self._require_policy_target_access(client, name)
        # Not _require_known_target(): the status of a suspended target stays
        # readable, and reading it never dials.
        target = self.config.targets.get(name)
        if target is None:
            raise PolicyError("not_found", "the requested object is not available")
        helper = await self._transport_capability_dict(target)
        snapshot = self._policy_snapshot()
        try:
            payload = dict(
                snapshot.capabilities(
                    client.client_id,
                    name,
                    environment_support=bool(helper.get("environment_support")),
                ).to_dict()
            )
        except PolicyError:
            raise
        if self._preset_policy_nonempty(snapshot):
            payload["presets"] = self._preset_discovery_map(
                snapshot, client.client_id, name
            )
        payload["version"] = 1
        payload["helper"] = helper
        payload["helper_available"] = bool(helper.get("available"))
        payload["helper_operations"] = list(helper.get("operations") or [])
        payload["helper_protocol_capabilities"] = {
            "protocol": helper.get("protocol"),
            "helper_protocol": helper.get("helper_protocol"),
            "min_helper_protocol": helper.get("min_helper_protocol"),
            "mux_protocol": helper.get("mux_protocol"),
            "inspect_kinds": list(helper.get("inspect_kinds") or []),
            "available": bool(helper.get("available")),
            "reason": helper.get("reason"),
            "environment_support": bool(helper.get("environment_support")),
            "headless_jobs_v1": bool(helper.get("headless_jobs_v1")),
            "target_workspace_v1": bool(helper.get("target_workspace_v1")),
            "data_mounts_v1": bool(helper.get("data_mounts_v1")),
            "job_artifacts_v1": bool(helper.get("job_artifacts_v1")),
            "data_source_create_v1": bool(
                helper.get("data_source_create_v1")
            ),
            "placement_overrides_v1": bool(
                helper.get("placement_overrides_v1")
            ),
            "test_only_placement_verify_v1": bool(
                helper.get("test_only_placement_verify_v1")
            ),
            "derived_clean_v1": bool(helper.get("derived_clean_v1")),
        }
        payload["data"] = {
            "supported": bool(
                self._is_multijob(self.config.targets[name])
                and self._policy_enabled_target(name)
            ),
            "request": bool(
                self._is_multijob(self.config.targets[name])
                and self._policy_enabled_target(name)
            ),
            "mounts": bool(helper.get("data_mounts_v1")),
            "job_kinds": ["private", "shared"],
            "max_handles": MAX_DATA_HANDLES,
            "capability": "data_mounts_v1",
        }
        return payload

    def _ensure_snapshot_current(self, snapshot) -> None:
        current = self._policy_snapshot()
        if str(current.revision) != str(snapshot.revision):
            raise StalePolicy(
                "policy revision changed during the operation"
            )

    async def _with_remote_audit(self, request: web.Request, fn):
        context: dict[str, Any] = {}
        try:
            request["remote_audit"] = context
        except Exception:  # noqa: BLE001
            pass
        token = _SLURM_REMOTE_AUDIT.set(context)
        try:
            return await fn()
        finally:
            _SLURM_REMOTE_AUDIT.reset(token)

    def _auth(self, request: web.Request) -> Client:
        try:
            client = self.auth.authenticate_bearer(
                request.headers.get("Authorization")
            )
        except AuthError as exc:
            raise web.HTTPUnauthorized(
                text=str(exc),
                headers={"WWW-Authenticate": "Bearer"},
            ) from exc
        _set_audit_context(request, principal=client.client_id)
        self._operation_client.set(client)
        return client

    async def h_list_targets(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        raw = (
            {"detail": request.query["detail"]}
            if "detail" in request.query
            else {}
        )
        parsed = _parse_gateway_body(TargetsListQuery, raw, "targets")
        if parsed.detail == "minimal":
            rows = [
                _minimal_target_row(row) for row in self.list_targets(client)
            ]
            return web.json_response({"targets": rows})
        return web.json_response({"targets": self.list_targets(client)})

    async def h_get_target(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        name = request.match_info["target"]
        self._deny_alias_operation(name, client, "inspect")
        self._require_http_target_access(client, name)
        status = self.public_status(name, client=client)
        try:
            status["slurm_capabilities"] = await self._capabilities_payload(
                client, name
            )
        except PolicyError:
            raise
        except Exception:  # noqa: BLE001 - status keeps core fields
            pass
        return web.json_response(status)

    async def _request_json(self, request: web.Request) -> dict:
        """Read and validate the optional JSON object body once.

        The request body can only be read once; callers must derive both the
        2FA factor and the allocation overrides from this single result.  An
        absent or empty body is an empty object; malformed JSON or a non-object
        body is a 400.
        """
        if not request.can_read_body:
            return {}
        try:
            body = await request.json()
        except Exception as exc:  # noqa: BLE001 - bad client body
            raise web.HTTPBadRequest(text="body must be JSON") from exc
        if body in (None, {}):
            return {}
        if not isinstance(body, dict):
            raise web.HTTPBadRequest(text="body must be a JSON object")
        return body

    @staticmethod
    def _body_factor(body: dict) -> str | None:
        factor = body.get("factor")
        if factor is None:
            return None
        if not isinstance(factor, str):
            raise web.HTTPBadRequest(text="'factor' must be a string")
        return factor or None

    @staticmethod
    def _body_overrides(body: dict) -> dict[str, Any] | None:
        overrides = body.get("set")
        if overrides is None:
            return None
        if not isinstance(overrides, dict):
            raise web.HTTPBadRequest(text="'set' must be an object of override values")
        return {str(k): v for k, v in overrides.items()}

    @staticmethod
    def _body_parameters(body: dict) -> dict[str, Any] | None:
        parameters = body.get("parameters")
        if parameters is None:
            return None
        if not isinstance(parameters, dict):
            raise web.HTTPBadRequest(text="'parameters' must be an object")
        return {str(k): v for k, v in parameters.items()}

    @staticmethod
    def _body_request_id(body: dict) -> str | None:
        value = body.get("request_id")
        if value is None:
            return None
        if not isinstance(value, str) or not value:
            raise web.HTTPBadRequest(text="'request_id' must be a non-empty string")
        return value

    @staticmethod
    def _body_root_mode(body: dict) -> str | None:
        value = body.get("root_mode")
        if value is None:
            return None
        if not isinstance(value, str) or value not in ("fakeroot", "clean"):
            raise web.HTTPBadRequest(
                text="'root_mode' must be 'fakeroot' or 'clean'"
            )
        return value

    @staticmethod
    def _body_clean_home(body: dict) -> str | None:
        value = body.get("clean_home")
        if value is None:
            return None
        if not isinstance(value, str):
            raise web.HTTPBadRequest(text="'clean_home' must be a string")
        return value

    @staticmethod
    def _parse_run_body(
        body: Mapping[str, Any], *, kind: str = "private"
    ) -> dict[str, Any]:
        """Validate the additive headless/workspace wire fields.

        Policy still performs canonical validation and authorization; this
        layer only rejects wrong JSON shapes and unknown workspace keys early.
        """
        result: dict[str, Any] = {
            "run_mode": None,
            "prepared_sandbox": None,
            "command": None,
            "env": None,
            "cwd": None,
            "workspace_scope": None,
            "workspace_mode": None,
        }
        if "run_mode" in body:
            value = body.get("run_mode")
            if value is not None and (
                not isinstance(value, str)
                or value not in ("interactive", "headless")
            ):
                raise PolicyError(
                    "invalid_request",
                    "run_mode must be 'interactive' or 'headless'",
                )
            result["run_mode"] = value
        if "prepared_sandbox" in body:
            value = body.get("prepared_sandbox")
            if value is not None and not isinstance(value, bool):
                raise PolicyError(
                    "invalid_request", "prepared_sandbox must be a boolean"
                )
            if value is True and kind == "shared":
                raise PolicyError(
                    "invalid_request",
                    "prepared_sandbox is only permitted for private jobs",
                )
            result["prepared_sandbox"] = value
        if "command" in body:
            value = body.get("command")
            if value is not None and not isinstance(value, (str, list)):
                raise PolicyError(
                    "invalid_request",
                    "command must be a string or argv list",
                )
            if isinstance(value, list) and any(
                not isinstance(item, str) for item in value
            ):
                raise PolicyError(
                    "invalid_request", "command argv must contain strings"
                )
            result["command"] = value
        if "env" in body:
            value = body.get("env")
            if value is not None and not isinstance(value, Mapping):
                raise PolicyError(
                    "invalid_request", "env must be an object of strings"
                )
            if isinstance(value, Mapping) and any(
                not isinstance(k, str) or not isinstance(v, str)
                for k, v in value.items()
            ):
                raise PolicyError(
                    "invalid_request", "env must map strings to strings"
                )
            result["env"] = dict(value) if isinstance(value, Mapping) else None
        if "cwd" in body:
            value = body.get("cwd")
            if value is not None and not isinstance(value, str):
                raise PolicyError("invalid_request", "cwd must be a string")
            result["cwd"] = value
        if "workspace" in body:
            value = body.get("workspace")
            if value is None:
                pass
            elif not isinstance(value, Mapping):
                raise PolicyError(
                    "invalid_request", "workspace must be an object"
                )
            else:
                unknown = set(value) - {"scope", "mode"}
                if unknown:
                    raise PolicyError(
                        "invalid_request",
                        "workspace accepts only scope and mode",
                    )
                scope = value.get("scope")
                mode = value.get("mode")
                if (
                    not isinstance(scope, str)
                    or not isinstance(mode, str)
                    or scope not in ("private", "shared")
                    or mode not in ("ro", "rw")
                ):
                    raise PolicyError(
                        "invalid_request",
                        "workspace requires scope private/shared and mode ro/rw",
                    )
                result["workspace_scope"] = scope
                result["workspace_mode"] = mode
        return result

    async def h_connect(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        name = request.match_info["target"]
        self._deny_alias_operation(name, client, "connect")
        self._require_http_target_access(client, name)
        if name in self.config.targets and self._policy_enabled_target(name):
            self._begin_audit(request, client, name, "connect")
            body = await _read_closed_json(request)
            _require_allowed_fields(body, {"factor"})
            factor = body.get("factor")
            if factor is not None and not isinstance(factor, str):
                raise PolicyError("invalid_request", "'factor' must be a string")
            factor = factor or None
            result = await self.connect_target(
                name, factor=factor, overrides=None, client=client
            )
            self._audit_success(request)
            return _bounded_json_response(
                result, correlation_id=request.get("correlation_id")
            )
        body = await self._request_json(request)
        self._reject_unsupported_policy_body(body)
        factor = self._body_factor(body)
        overrides = self._body_overrides(body)
        return web.json_response(
            await self.connect_target(
                name, factor=factor, overrides=overrides, client=client
            )
        )

    async def h_refresh(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        name = request.match_info["target"]
        self._deny_alias_operation(name, client, "refresh")
        self._require_http_target_access(client, name)
        target_cfg = self.config.targets.get(name)
        self._check_route_control(target_cfg, client, "refresh")
        managed = target_cfg is not None and self._policy_enabled_target(name)
        if managed:
            self._begin_audit(request, client, name, "refresh")
            body = await _read_closed_json(request)
            if "factor" in body:
                raise PolicyError(
                    "invalid_request",
                    "'factor' is not accepted on refresh; use target-open or "
                    "target-connect to establish a connection",
                )
            _require_allowed_fields(body, set())
            result = await self.refresh_target(
                name, overrides=None, client=client
            )
            self._audit_success(request)
            return _bounded_json_response(
                result, correlation_id=request.get("correlation_id")
            )
        body = await self._request_json(request)
        self._reject_unsupported_policy_body(body)
        if "factor" in body:
            raise web.HTTPBadRequest(
                text="'factor' is not accepted on refresh; use target-open or "
                "target-connect to establish a connection"
            )
        overrides = self._body_overrides(body)
        return web.json_response(
            await self.refresh_target(name, overrides=overrides, client=client)
        )

    async def _workspace_capability_for_target(
        self, name: str
    ) -> bool | None:
        target = self.config.targets.get(name)
        if target is None:
            return None
        try:
            helper = await self._transport_capability_dict(target)
        except Exception:  # noqa: BLE001 - unknown capability fails closed
            return None
        if helper.get("available") is not True:
            return None
        return self._helper_supports(
            helper, "headless_jobs_v1"
        ) and self._helper_supports(helper, "target_workspace_v1")

    async def _shared_workspace_capability(self, name: str) -> bool | None:
        target = self.config.targets.get(name)
        runtime = self.runtimes.get(name)
        route_live = (
            target is not None
            and runtime is not None
            and self._target_connected_live(target, runtime)
        )
        if not route_live:
            return True
        return await self._workspace_capability_for_target(name)

    async def h_preview(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        name = request.match_info["target"]
        snapshot = self._policy_snapshot()
        is_alias = self._selector_is_alias(snapshot, name)
        resolved_preview = None
        if not is_alias:
            self._require_http_target_access(client, name)
        else:
            # Authorize the alias selector before parsing the body so an
            # ungranted alias returns the same non-enumerating 404 as an
            # unknown target, even when the body itself is malformed.
            resolved_preview = self._resolve_alias_selector(
                snapshot,
                client,
                name,
                kind="private",
                mode="preview",
                operation="preview",
            )
        if is_alias or (
            name in self.config.targets and self._policy_enabled_target(name)
        ):
            self._begin_audit(request, client, name, "preview")
            body = await _read_closed_json(request)
            _require_allowed_fields(
                body,
                {
                    "set",
                    "overrides",
                    "parameters",
                    "queue",
                    "environment",
                    "walltime",
                    "root_mode",
                    "clean_home",
                    "kind",
                    "run_mode",
                    "prepared_sandbox",
                    "command",
                    "env",
                    "cwd",
                    "workspace",
                    "data_handles",
                },
            )
            data_handles = gd.parse_data_handles_field(body)
            if data_handles:
                snapshot_name = (
                    resolved_preview.physical_target
                    if resolved_preview is not None
                    else name
                )
                target_preview = self.config.targets.get(snapshot_name)
                if target_preview is None:
                    raise PolicyError(
                        "not_found", "the requested object is not available"
                    )
                gd.require_data_capable_target(self, target_preview)
            overrides = self._parse_managed_overrides(body)
            supplied_fields, raw_supplied = self._managed_request_presence(body)
            queue = body.get("queue")
            if queue is not None and not isinstance(queue, str):
                raise PolicyError("invalid_request", "'queue' must be a string")
            environment = self._body_environment(body)
            walltime = body.get("walltime")
            if walltime is not None and not isinstance(walltime, str):
                raise PolicyError("invalid_request", "'walltime' must be a string")
            root_mode = body.get("root_mode")
            if root_mode is not None and (
                not isinstance(root_mode, str)
                or root_mode not in ("fakeroot", "clean")
            ):
                raise PolicyError(
                    "invalid_request",
                    "'root_mode' must be 'fakeroot' or 'clean'",
                )
            clean_home = body.get("clean_home")
            if clean_home is not None and not isinstance(clean_home, str):
                raise PolicyError(
                    "invalid_request", "'clean_home' must be a string"
                )
            kind = body.get("kind", "private")
            if not isinstance(kind, str) or kind not in ("private", "shared"):
                raise PolicyError(
                    "invalid_request", "kind must be 'private' or 'shared'"
                )
            if kind == "shared" and "prepared_sandbox" in body:
                raise PolicyError(
                    "invalid_request",
                    "prepared_sandbox is only permitted for private jobs",
                )
            if kind == "shared" and any(
                key in body
                for key in ("run_mode", "command", "env", "cwd", "workspace")
            ):
                raise PolicyError(
                    "invalid_request",
                    "run/workspace fields are not permitted for shared jobs",
                )
            run_fields = self._parse_run_body(body, kind=kind)
            workspace_capable: bool | None = True
            if kind == "shared":
                physical_name = (
                    resolved_preview.physical_target
                    if resolved_preview is not None
                    else name
                )
                workspace_capable = await self._shared_workspace_capability(
                    physical_name
                )
            result = self.preview_target(
                name,
                overrides=overrides or None,
                root_mode=root_mode,
                clean_home=clean_home,
                client=client,
                queue=queue,
                environment=environment,
                walltime=walltime,
                kind=kind,
                supplied_fields=supplied_fields,
                raw_supplied=raw_supplied,
                workspace_capable=workspace_capable,
                data_handles=data_handles,
                **run_fields,
            )
            audit_run_mode = result.get("run_mode")
            if audit_run_mode not in ("interactive", "headless"):
                audit_run_mode = run_fields.get("run_mode")
            if audit_run_mode not in ("interactive", "headless"):
                audit_run_mode = None
            audit_workspace = None
            raw_ws = result.get("workspace")
            if isinstance(raw_ws, Mapping):
                ws_scope = raw_ws.get("scope")
                ws_mode = raw_ws.get("mode")
                if ws_scope in ("private", "shared") and ws_mode in ("ro", "rw"):
                    audit_workspace = {"scope": ws_scope, "mode": ws_mode}
            self._audit_success(
                request,
                queue=result.get("queue"),
                environment=result.get("environment"),
                deployment_id=result.get("deployment_id"),
                plan_digest=result.get("plan_digest"),
                policy_revision=result.get("policy_revision"),
                resources=result.get("resources"),
                run_mode=audit_run_mode,
                workspace=audit_workspace,
                data_handles=result.get("data_handles"),
                data_mounts=result.get("data_mounts"),
            )
            return _bounded_json_response(
                result, correlation_id=request.get("correlation_id")
            )
        body = await self._request_json(request)
        self._reject_unsupported_policy_body(body)
        legacy_handles = gd.parse_data_handles_field(body)
        if legacy_handles:
            raise DataAccessError(
                "data_capability_missing",
                "data_handles require a managed Slurm container target",
                409,
            )
        overrides = self._body_overrides(body)
        return web.json_response(
            self.preview_target(
                name,
                overrides=overrides,
                root_mode=self._body_root_mode(body),
                clean_home=self._body_clean_home(body),
                client=client,
            )
        )

    async def h_stop(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        name = request.match_info["target"]
        self._deny_alias_operation(name, client, "stop")
        self._require_http_target_access(client, name)
        target_cfg = self.config.targets.get(name)
        self._check_route_control(target_cfg, client, "stop")
        return web.json_response(await self.stop_target(name, client=client))

    async def h_enable(self, request: web.Request) -> web.Response:
        return await self._set_enabled_response(request, True)

    async def h_disable(self, request: web.Request) -> web.Response:
        return await self._set_enabled_response(request, False)

    async def _set_enabled_response(
        self, request: web.Request, enabled: bool
    ) -> web.Response:
        client = self._auth(request)
        client.require_admin()
        name = request.match_info["target"]
        self._deny_alias_operation(name, client, "enable" if enabled else "disable")
        return web.json_response(
            await self.set_target_enabled(name, enabled, client=client)
        )

    # -- route/job HTTP endpoints -----------------------------------------
    async def h_target_open(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        name = request.match_info["target"]
        self._deny_alias_operation(name, client, "open")
        self._require_http_target_access(client, name)
        if self._policy_enabled_target(name):
            self._begin_audit(request, client, name, "open")
            body = await _read_closed_json(request)
            _require_allowed_fields(body, {"factor"})
            factor = body.get("factor")
            if factor is not None and not isinstance(factor, str):
                raise PolicyError("invalid_request", "'factor' must be a string")
            factor = factor or None
            result = await self.open_target(
                name, factor=factor, overrides=None, client=client
            )
            self._audit_success(request)
            return _bounded_json_response(
                result, correlation_id=request.get("correlation_id")
            )
        body = await self._request_json(request)
        self._reject_unsupported_policy_body(body)
        factor = self._body_factor(body)
        overrides = self._body_overrides(body)
        return web.json_response(
            await self.open_target(
                name, factor=factor, overrides=overrides, client=client
            )
        )

    async def h_target_shared(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        name = request.match_info["target"]
        self._deny_alias_operation(name, client, "shared")
        self._require_http_target_access(client, name)
        if self._policy_enabled_target(name):
            self._begin_audit(request, client, name, "shared")
            body = await _read_closed_json(request)
            if "factor" in body:
                raise PolicyError(
                    "invalid_request",
                    "'factor' is not accepted on target-shared; run "
                    "target-open first to establish a connection",
                )
            if "prepared_sandbox" in body:
                raise PolicyError(
                    "invalid_request",
                    "prepared_sandbox is only permitted for private jobs",
                )
            _require_allowed_fields(
                body,
                {
                    "set",
                    "overrides",
                    "parameters",
                    "environment",
                    "root_mode",
                    "clean_home",
                    "data_handles",
                },
            )
            data_handles = gd.parse_data_handles_field(body)
            overrides = self._parse_managed_overrides(body)
            environment = self._body_environment(body)
            root_mode = body.get("root_mode")
            if root_mode is not None and (
                not isinstance(root_mode, str)
                or root_mode not in ("fakeroot", "clean")
            ):
                raise PolicyError(
                    "invalid_request",
                    "'root_mode' must be 'fakeroot' or 'clean'",
                )
            clean_home = body.get("clean_home")
            if clean_home is not None and not isinstance(clean_home, str):
                raise PolicyError(
                    "invalid_request", "'clean_home' must be a string"
                )
            result = await self.target_shared(
                name,
                client,
                overrides=overrides or None,
                parameters=None,
                root_mode=root_mode,
                clean_home=clean_home,
                queue=None,
                environment=environment,
                data_handles=data_handles,
            )
            job = result.get("job") if isinstance(result.get("job"), Mapping) else {}
            audit_workspace = None
            raw_ws = (job or {}).get("workspace")
            if isinstance(raw_ws, Mapping):
                ws_scope = raw_ws.get("scope")
                ws_mode = raw_ws.get("mode")
                if ws_scope in ("private", "shared") and ws_mode in ("ro", "rw"):
                    audit_workspace = {"scope": ws_scope, "mode": ws_mode}
            self._audit_success(
                request,
                queue=(job or {}).get("queue"),
                environment=(job or {}).get("environment"),
                deployment_id=(job or {}).get("deployment_id"),
                policy_revision=(job or {}).get("policy_revision"),
                resources=(job or {}).get("resources"),
                job_id=result.get("job_id"),
                workspace=audit_workspace,
            )
            return _bounded_json_response(
                result, correlation_id=request.get("correlation_id")
            )
        body = await self._request_json(request)
        self._reject_unsupported_policy_body(body)
        if "factor" in body:
            raise web.HTTPBadRequest(
                text="'factor' is not accepted on target-shared; run "
                "target-open first to establish a connection"
            )
        legacy_handles = gd.parse_data_handles_field(body)
        if legacy_handles:
            raise DataAccessError(
                "data_capability_missing",
                "data_handles require a managed Slurm container target",
                409,
            )
        overrides = self._body_overrides(body)
        return web.json_response(
            await self.target_shared(
                name,
                client,
                overrides=overrides,
                parameters=self._body_parameters(body),
                root_mode=self._body_root_mode(body),
                clean_home=self._body_clean_home(body),
            )
        )

    async def h_target_sbatch(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        name = request.match_info["target"]
        snapshot = self._policy_snapshot()
        is_alias = self._selector_is_alias(snapshot, name)
        if not is_alias:
            self._require_http_target_access(client, name)
        else:
            # Authorize the alias selector before body validation so an
            # ungranted alias is not distinguishable from an unknown target.
            self._resolve_alias_selector(
                snapshot,
                client,
                name,
                kind="private",
                mode="submit",
                operation="submit",
            )
        if is_alias or (
            name in self.config.targets and self._policy_enabled_target(name)
        ):
            self._begin_audit(request, client, name, "sbatch")
            body = await _read_closed_json(request)
            if "factor" in body:
                raise PolicyError(
                    "invalid_request",
                    "'factor' is not accepted on target-sbatch; run "
                    "target-open first to establish a connection",
                )
            _require_allowed_fields(
                body,
                {
                    "set",
                    "overrides",
                    "parameters",
                    "queue",
                    "environment",
                    "walltime",
                    "root_mode",
                    "clean_home",
                    "request_id",
                    "run_mode",
                    "prepared_sandbox",
                    "command",
                    "env",
                    "cwd",
                    "workspace",
                    "data_handles",
                },
            )
            data_handles = gd.parse_data_handles_field(body)
            overrides = self._parse_managed_overrides(body)
            supplied_fields, raw_supplied = self._managed_request_presence(body)
            queue = body.get("queue")
            if queue is not None and not isinstance(queue, str):
                raise PolicyError("invalid_request", "'queue' must be a string")
            environment = self._body_environment(body)
            walltime = body.get("walltime")
            if walltime is not None and not isinstance(walltime, str):
                raise PolicyError("invalid_request", "'walltime' must be a string")
            root_mode = body.get("root_mode")
            if root_mode is not None and (
                not isinstance(root_mode, str)
                or root_mode not in ("fakeroot", "clean")
            ):
                raise PolicyError(
                    "invalid_request",
                    "'root_mode' must be 'fakeroot' or 'clean'",
                )
            clean_home = body.get("clean_home")
            if clean_home is not None and not isinstance(clean_home, str):
                raise PolicyError(
                    "invalid_request", "'clean_home' must be a string"
                )
            request_id = body.get("request_id")
            if request_id is not None and (
                not isinstance(request_id, str) or not request_id
            ):
                raise PolicyError(
                    "invalid_request", "'request_id' must be a non-empty string"
                )
            run_fields = self._parse_run_body(body)
            result = await self.target_sbatch(
                name,
                client,
                request_id=request_id,
                parameters=None,
                overrides=overrides or None,
                root_mode=root_mode,
                clean_home=clean_home,
                queue=queue,
                walltime=walltime,
                environment=environment,
                supplied_fields=supplied_fields,
                raw_supplied=raw_supplied,
                data_handles=data_handles,
                **run_fields,
            )
            audit_run_mode = result.get("run_mode")
            if audit_run_mode not in ("interactive", "headless"):
                audit_run_mode = run_fields.get("run_mode")
            if audit_run_mode not in ("interactive", "headless"):
                audit_run_mode = None
            audit_workspace = None
            raw_ws = result.get("workspace")
            if isinstance(raw_ws, Mapping):
                ws_scope = raw_ws.get("scope")
                ws_mode = raw_ws.get("mode")
                if ws_scope in ("private", "shared") and ws_mode in ("ro", "rw"):
                    audit_workspace = {"scope": ws_scope, "mode": ws_mode}
            elif result.get("kind") == "shared":
                audit_workspace = {"scope": "shared", "mode": "rw"}
            self._audit_success(
                request,
                queue=result.get("queue"),
                environment=result.get("environment"),
                deployment_id=result.get("deployment_id"),
                plan_digest=result.get("plan_digest"),
                policy_revision=result.get("policy_revision"),
                resources=result.get("resources"),
                job_id=result.get("job_id"),
                run_mode=audit_run_mode,
                workspace=audit_workspace,
                data_handles=result.get("data_handles"),
                data_mounts=result.get("data_mounts"),
            )
            return _bounded_json_response(
                result, correlation_id=request.get("correlation_id")
            )
        body = await self._request_json(request)
        self._reject_unsupported_policy_body(body)
        if "factor" in body:
            raise web.HTTPBadRequest(
                text="'factor' is not accepted on target-sbatch; run "
                "target-open first to establish a connection"
            )
        legacy_handles = gd.parse_data_handles_field(body)
        if legacy_handles:
            raise DataAccessError(
                "data_capability_missing",
                "data_handles require a managed Slurm container target",
                409,
            )
        return web.json_response(
            await self.target_sbatch(
                name,
                client,
                request_id=self._body_request_id(body),
                parameters=self._body_parameters(body),
                overrides=self._body_overrides(body),
                root_mode=self._body_root_mode(body),
                clean_home=self._body_clean_home(body),
            )
        )

    # -- managed Slurm HTTP endpoints -------------------------------------
    @staticmethod
    def _query_revision(request: web.Request) -> int | None:
        raw = request.query.get("revision")
        if raw is None:
            return None
        if not raw.isdigit() or int(raw) < 1:
            raise PolicyError("invalid_request", "invalid draft revision")
        return int(raw)

    async def h_slurm_capabilities(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        name = request.match_info["target"]
        self._deny_alias_operation(name, client, "slurm-capabilities")
        self._begin_audit(request, client, name, "slurm-capabilities")
        payload = await self._capabilities_payload(client, name)
        self._audit_success(
            request, policy_revision=payload.get("policy_revision")
        )
        return _bounded_json_response(
            payload, correlation_id=request.get("correlation_id")
        )

    async def h_slurm(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        name = request.match_info["target"]
        self._deny_alias_operation(name, client, "slurm")
        self._begin_audit(request, client, name, "slurm")
        self._require_policy_target_access(client, name)
        self._require_known_target(name)
        self._require_managed_slurm_target(name, "Slurm inspection and accounting")
        body = await _read_closed_json(request)
        parsed = _parse_gateway_body(GatewaySlurmRequest, body, "slurm")
        operation = parsed.operation
        queue_filter = parsed.queue
        job_id_filter = parsed.job_id
        partition_filter = parsed.partition
        environment = parsed.environment
        cursor = parsed.cursor
        inspection, _draft = self._ensure_slurm_services()
        snapshot = self._policy_snapshot()
        page = await self._with_remote_audit(
            request,
            lambda: inspection.inspect(
                snapshot,
                client.client_id,
                name,
                operation,
                queue=queue_filter,
                job_id=job_id_filter,
                partition=partition_filter,
                environment=environment,
                cursor=cursor,
            ),
        )
        self._ensure_snapshot_current(snapshot)
        payload = page.to_dict()
        if page.unavailable:
            target_cfg = self.config.targets.get(name)
            runtime = self.runtimes.get(name)
            if (
                target_cfg is not None
                and runtime is not None
                and not self._target_connected_live(target_cfg, runtime)
            ):
                payload["code"] = "route_not_connected"
            outcome, code = "unavailable", payload.get("code", "unavailable")
        elif page.stale:
            outcome, code = "stale", "stale"
        else:
            outcome, code = "success", ""
        selection = payload.get("selection")
        audit_environment = environment
        if audit_environment is None and isinstance(selection, Mapping):
            audit_environment = selection.get("environment")
        self._audit_success(
            request,
            outcome=outcome,
            code=code,
            environment=audit_environment,
            policy_revision=page.policy_revision,
        )
        return _bounded_json_response(
            payload, correlation_id=request.get("correlation_id")
        )

    async def h_sbatch_test(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        name = request.match_info["target"]
        self._deny_alias_operation(name, client, "sbatch-test")
        self._begin_audit(request, client, name, "sbatch-test")
        self._require_policy_target_access(client, name)
        self._require_known_target(name)
        self._require_managed_slurm_target(name, "scheduler test")
        body = await _read_closed_json(request)
        validated = validate_sbatch_test_request(body)
        _inspection, draft = self._ensure_slurm_services()
        snapshot = self._policy_snapshot()
        if validated["mode"] == "draft":
            result = await self._with_remote_audit(
                request,
                lambda: draft.test_draft(
                    snapshot,
                    client.client_id,
                    name,
                    validated["draft_id"],
                    validated["revision"],
                ),
            )
        else:
            result = await self._with_remote_audit(
                request,
                lambda: draft.test_queue(
                    snapshot,
                    client.client_id,
                    name,
                    validated["queue"],
                    environment=validated.get("environment"),
                    walltime=validated["walltime"],
                    overrides=validated["overrides"],
                ),
            )
        self._ensure_snapshot_current(snapshot)
        payload = result.to_dict()
        code = ""
        diagnostics = payload.get("diagnostics") or []
        if diagnostics and isinstance(diagnostics[0], Mapping):
            code = str(diagnostics[0].get("code", "") or "")
        if result.status == "passed":
            outcome = "success"
        elif result.status == "rejected":
            outcome = "rejected"
            code = code or "rejected"
        elif result.status == "unsupported":
            outcome = "unavailable"
            code = code or "unsupported"
        elif "timeout" in code or "malformed" in code:
            outcome = "timeout" if "timeout" in code else "malformed"
            code = code or result.status
        else:
            outcome = "inconclusive"
            code = code or result.status
        self._audit_success(
            request,
            outcome=outcome,
            code=code,
            environment=validated.get("environment"),
            plan_digest=result.plan_digest,
        )
        return _bounded_json_response(
            payload, correlation_id=request.get("correlation_id")
        )

    async def h_draft_create(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        name = request.match_info["target"]
        self._deny_alias_operation(name, client, "drafts")
        self._begin_audit(request, client, name, "drafts")
        self._require_policy_target_access(client, name)
        self._require_known_target(name)
        self._require_managed_slurm_target(name, "draft creation")
        body = await _read_closed_json(request)
        _require_allowed_fields(
            body,
            {
                "partition",
                "name",
                "environment",
                "overrides",
                "walltime",
                "association",
                "association_confirmed",
                "previous",
            },
        )
        association_confirmed = body.get("association_confirmed", False)
        if type(association_confirmed) is not bool:
            raise PolicyError(
                "invalid_request",
                "'association_confirmed' must be a boolean",
            )
        if association_confirmed and not client.is_admin:
            raise PolicyError(
                "operation_denied",
                "only an administrator may confirm a proposed association",
            )
        environment = self._body_environment(body)
        _inspection, draft = self._ensure_slurm_services()
        snapshot = self._policy_snapshot()
        revision = await self._with_remote_audit(
            request,
            lambda: draft.create(
                snapshot,
                client.client_id,
                name,
                body.get("partition"),
                body.get("name"),
                overrides=body.get("overrides"),
                walltime=body.get("walltime"),
                association=body.get("association"),
                association_confirmed=association_confirmed,
                previous=body.get("previous"),
                environment=environment,
            ),
        )
        self._ensure_snapshot_current(snapshot)
        payload = revision.to_dict()
        self._audit_success(
            request,
            outcome="success" if revision.status == "complete" else "incomplete",
            code=revision.status,
            environment=(
                payload.get("environment")
                if isinstance(payload.get("environment"), str)
                else environment
            ),
            policy_revision=revision.policy_revision,
        )
        return _bounded_json_response(
            payload,
            max_bytes=DRAFT_RESPONSE_MAX_BYTES,
            correlation_id=request.get("correlation_id"),
        )

    async def h_draft_get(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        name = request.match_info["target"]
        draft_id = request.match_info["draft_id"]
        self._deny_alias_operation(name, client, "drafts")
        self._begin_audit(request, client, name, "drafts")
        self._require_policy_target_access(client, name)
        self._require_known_target(name)
        self._require_managed_slurm_target(name, "draft lookup")
        revision = self._query_revision(request)
        _inspection, draft = self._ensure_slurm_services()
        snapshot = self._policy_snapshot()
        revision_obj = draft.get(
            client.client_id, draft_id, revision, snapshot=snapshot
        )
        if revision_obj.source_target != name:
            raise PolicyError("not_found", "draft not found")
        payload = revision_obj.to_dict()
        self._audit_success(
            request,
            outcome=(
                "success" if revision_obj.status == "complete" else revision_obj.status
            ),
            code=revision_obj.status,
            policy_revision=revision_obj.policy_revision,
        )
        return _bounded_json_response(
            payload,
            max_bytes=DRAFT_RESPONSE_MAX_BYTES,
            correlation_id=request.get("correlation_id"),
        )

    async def h_draft_revoke(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        name = request.match_info["target"]
        draft_id = request.match_info["draft_id"]
        self._deny_alias_operation(name, client, "drafts")
        self._begin_audit(request, client, name, "drafts")
        self._require_policy_target_access(client, name)
        self._require_known_target(name)
        self._require_managed_slurm_target(name, "draft revocation")
        body = await _read_closed_json(request)
        _parse_gateway_body(DraftRevokeRequest, body, "draft.revoke")
        _inspection, draft = self._ensure_slurm_services()
        snapshot = self._policy_snapshot()
        current = draft.get(client.client_id, draft_id, snapshot=snapshot)
        if current.source_target != name:
            raise PolicyError("not_found", "draft not found")
        revision_obj = draft.revoke(client.client_id, draft_id)
        payload = revision_obj.to_dict()
        self._audit_success(
            request,
            outcome="revoked",
            code=revision_obj.status,
            policy_revision=revision_obj.policy_revision,
        )
        return _bounded_json_response(
            payload,
            max_bytes=DRAFT_RESPONSE_MAX_BYTES,
            correlation_id=request.get("correlation_id"),
        )

    async def h_draft_export(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        name = request.match_info["target"]
        draft_id = request.match_info["draft_id"]
        self._deny_alias_operation(name, client, "drafts")
        self._begin_audit(request, client, name, "drafts")
        client.require_admin()
        self._require_policy_target_access(client, name)
        self._require_known_target(name)
        self._require_managed_slurm_target(name, "draft export")
        body = await _read_closed_json(request)
        _require_allowed_fields(body, {"revision"})
        revision = body.get("revision")
        if revision is not None and (
            isinstance(revision, bool)
            or not isinstance(revision, int)
            or revision < 1
        ):
            raise PolicyError("invalid_request", "invalid draft revision")
        _inspection, draft = self._ensure_slurm_services()
        snapshot = self._policy_snapshot()
        revision_obj, artifacts = draft.export_artifacts(
            draft_id,
            revision=revision,
            source_target=name,
            snapshot=snapshot,
        )
        if "association_operator_confirmation_required" in artifacts.unresolved:
            raise PolicyError(
                "unresolved_artifact",
                "client-proposed association requires operator confirmation",
            )
        payload = {
            "draft_id": revision_obj.draft_id,
            "revision": revision_obj.revision,
            "name": revision_obj.name,
            "source_target": revision_obj.source_target,
            "partition": revision_obj.partition,
            **artifacts.to_dict(),
        }
        self._audit_success(
            request,
            outcome="success",
            policy_revision=revision_obj.policy_revision,
        )
        return _bounded_json_response(
            payload,
            max_bytes=DRAFT_RESPONSE_MAX_BYTES,
            correlation_id=request.get("correlation_id"),
        )

    async def h_draft_confirm(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        name = request.match_info["target"]
        draft_id = request.match_info["draft_id"]
        self._deny_alias_operation(name, client, "draft-confirm")
        self._begin_audit(request, client, name, "draft-confirm")
        client.require_admin()
        self._require_policy_target_access(client, name)
        self._require_known_target(name)
        self._require_managed_slurm_target(name, "draft association confirmation")
        body = await _read_closed_json(request)
        parsed = _parse_gateway_body(
            DraftConfirmRequest, body, "draft.confirm"
        )
        revision = parsed.revision
        _inspection, draft = self._ensure_slurm_services()
        snapshot = self._policy_snapshot()
        revision_obj = draft.confirm_association(
            draft_id,
            revision=revision,
            source_target=name,
            snapshot=snapshot,
        )
        self._ensure_snapshot_current(snapshot)
        payload = revision_obj.to_dict()
        self._audit_success(
            request,
            outcome=(
                "success"
                if revision_obj.status == "complete"
                else revision_obj.status
            ),
            code=revision_obj.status,
            policy_revision=revision_obj.policy_revision,
        )
        return _bounded_json_response(
            payload,
            max_bytes=DRAFT_RESPONSE_MAX_BYTES,
            correlation_id=request.get("correlation_id"),
        )

    async def _draft_installer_action(
        self, request: web.Request, *, apply: bool
    ) -> web.Response:
        client = self._auth(request)
        name = request.match_info["target"]
        draft_id = request.match_info["draft_id"]
        self._deny_alias_operation(name, client, "draft-installer")
        self._begin_audit(
            request, client, name, "draft-installer-apply" if apply else "draft-installer-preview"
        )
        client.require_admin()
        self._require_policy_target_access(client, name)
        self._require_known_target(name)
        self._require_managed_slurm_target(name, "draft installer")
        body = await _read_closed_json(request)
        if apply:
            _require_allowed_fields(
                body,
                {
                    "revision",
                    "include_entry",
                    "confirm_digest",
                    "expected_revision",
                },
            )
        else:
            _require_allowed_fields(body, {"revision", "include_entry"})
        revision = body.get("revision")
        if revision is not None and (
            isinstance(revision, bool)
            or not isinstance(revision, int)
            or revision < 1
        ):
            raise PolicyError("invalid_request", "invalid draft revision")
        include_entry = body.get("include_entry")
        if include_entry is not None and not isinstance(include_entry, str):
            raise PolicyError(
                "invalid_request", "'include_entry' must be a string"
            )
        if apply:
            expected_revision = body.get("expected_revision")
            if expected_revision is None:
                raise PolicyError(
                    "expected_revision_required",
                    "installer apply requires an explicit expected_revision",
                )
            if not isinstance(expected_revision, str) or not expected_revision:
                raise PolicyError(
                    "invalid_request",
                    "'expected_revision' must be a non-empty string",
                )
            confirm_digest = body.get("confirm_digest")
            if confirm_digest is not None and not isinstance(
                confirm_digest, str
            ):
                raise PolicyError(
                    "invalid_request",
                    "'confirm_digest' must be a string",
                )
        _inspection, draft = self._ensure_slurm_services()
        snapshot = self._policy_snapshot()
        revision_obj, artifacts = draft.export_artifacts(
            draft_id,
            revision=revision,
            source_target=name,
            snapshot=snapshot,
        )
        if artifacts.unresolved:
            # An unresolved/blocking draft decision (including a provenance
            # block for a client-proposed association) cannot be installed or
            # previewed as a finished operator artifact, even with a matching
            # digest supplied by hand.
            raise PolicyError(
                "unresolved_artifact",
                "redacted or unresolved draft artifacts cannot be installed",
            )
        if not self.config.config_path:
            raise PolicyError(
                "config_not_found", "no config path is recorded"
            )
        try:
            if apply:
                result = installer_apply(
                    self.config.config_path,
                    artifacts.toml_fragment,
                    target_name=revision_obj.name,
                    include_entry=include_entry,
                    expected_revision=expected_revision,
                    confirm_digest=confirm_digest,
                    redacted=False,
                )
            else:
                result = installer_preview(
                    self.config.config_path,
                    artifacts.toml_fragment,
                    target_name=revision_obj.name,
                    include_entry=include_entry,
                    redacted=False,
                )
        except InstallerError as exc:
            raise PolicyError(exc.code, exc.safe_message) from exc
        payload = result.to_dict()
        self._audit_success(
            request,
            outcome="success",
            code=str(payload.get("status", "")),
            policy_revision=revision_obj.policy_revision,
        )
        return _bounded_json_response(
            payload,
            max_bytes=DRAFT_RESPONSE_MAX_BYTES,
            correlation_id=request.get("correlation_id"),
        )

    async def h_draft_installer_preview(
        self, request: web.Request
    ) -> web.Response:
        return await self._draft_installer_action(request, apply=False)

    async def h_draft_installer_apply(
        self, request: web.Request
    ) -> web.Response:
        return await self._draft_installer_action(request, apply=True)

    async def h_diagnose(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        job_id = request.match_info["job_id"]
        self._begin_audit(request, client, None, "diagnose")
        body = await _read_closed_json(request)
        parsed = _parse_gateway_body(
            JobDiagnoseRequest, body, "job.diagnose"
        )
        environment = parsed.environment
        try:
            record = self._authorized_job(client, job_id, admin_control=True)
        except web.HTTPNotFound:
            raise
        self._active_target(record.target)
        self._require_managed_slurm_target(record.target, "job diagnosis")
        if environment is not None:
            record_environment = getattr(record, "environment", None)
            if record_environment is None:
                raise PolicyError(
                    "invalid_request",
                    "environment selection is not supported for this job",
                )
            if record_environment != environment:
                raise PolicyError(
                    "not_found", "the requested object is not available"
                )
        request["audit_context"]["target"] = record.target
        request["audit_context"]["job_id"] = record.job_id
        inspection, _draft = self._ensure_slurm_services()
        snapshot = self._policy_snapshot()
        try:
            mapping = await self._with_remote_audit(
                request,
                lambda: inspection.diagnose(
                    snapshot,
                    record,
                    principal=client.client_id,
                    admin=client.is_admin,
                ),
            )
        except PolicyError as exc:
            if exc.code == "not_found":
                # A revoked/no-longer-authorized owner must get the identical
                # hidden-job answer as an unknown/foreign job id.
                raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT) from None
            raise
        self._ensure_snapshot_current(snapshot)
        if mapping.get("unavailable"):
            target_cfg = self.config.targets.get(record.target)
            runtime = self.runtimes.get(record.target)
            if (
                target_cfg is not None
                and runtime is not None
                and not self._target_connected_live(target_cfg, runtime)
            ):
                mapping["code"] = "route_not_connected"
            outcome, code = "unavailable", mapping.get("code", "unavailable")
        else:
            outcome, code = "success", ""
        self._audit_success(
            request,
            outcome=outcome,
            code=code,
            environment=getattr(record, "environment", None),
            deployment_id=getattr(record, "deployment_id", None),
            job_id=record.job_id,
        )
        diagnostic = dict(mapping)
        data_fields = gd.job_data_fields(
            self,
            record,
            client,
            admin_diagnostic=bool(client.is_admin),
        )
        if data_fields is not None:
            diagnostic.update(data_fields)
        return _bounded_json_response(
            diagnostic, correlation_id=request.get("correlation_id")
        )

    async def h_list_jobs(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        target = request.query.get("target")
        await self.refresh_jobs_if_stale(client, target)
        return web.json_response({"jobs": self.list_jobs(client, target)})

    async def h_job_logs(self, request: web.Request) -> web.Response:
        self._begin_audit(request, None, None, "job_logs")
        client = self._auth(request)
        request["audit_context"]["principal"] = client.client_id
        job_id = request.match_info["job_id"]
        stream = request.query.get("stream", "both")
        try:
            record = self._authorized_log_job(client, job_id)
            request["audit_context"]["target"] = record.target
            request["audit_context"]["job_id"] = record.job_id
            offset, limit = _parse_job_logs_paging_query(request)
            result = await self.job_logs(
                client,
                record.job_id,
                stream=stream,
                offset=offset,
                limit=limit,
            )
        except PolicyError as exc:
            if exc.code == "not_found":
                raise web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT) from None
            raise
        self._audit_success(
            request,
            outcome="unavailable" if not result.get("available") else "success",
            code=str(result.get("code") or ""),
            job_id=record.job_id,
        )
        return _bounded_json_response(
            result,
            correlation_id=request.get("correlation_id"),
            ensure_ascii=False,
        )

    async def h_job_artifacts(self, request: web.Request) -> web.Response:
        self._begin_audit(request, None, None, "job_artifacts")
        client = self._auth(request)
        request["audit_context"]["principal"] = client.client_id
        job_id = request.match_info["job_id"]
        record = self._authorized_owned_headless_job(
            client, job_id, require_terminal=True
        )
        request["audit_context"]["target"] = record.target
        request["audit_context"]["job_id"] = record.job_id
        params = _parse_job_artifacts_query(request)
        result = await self.job_artifact_list(
            client, record.job_id, **params
        )
        response = _bounded_json_response(
            result,
            correlation_id=request.get("correlation_id"),
            ensure_ascii=False,
        )
        self._audit_success(request)
        return response

    async def h_job_artifact_read(self, request: web.Request) -> web.Response:
        self._begin_audit(request, None, None, "job_artifact_read")
        client = self._auth(request)
        request["audit_context"]["principal"] = client.client_id
        job_id = request.match_info["job_id"]
        record = self._authorized_owned_headless_job(
            client, job_id, require_terminal=True
        )
        request["audit_context"]["target"] = record.target
        request["audit_context"]["job_id"] = record.job_id
        params = _parse_job_artifact_read_query(request)
        result = await self.job_artifact_read(
            client, record.job_id, **params
        )
        response = _bounded_json_response(
            result,
            correlation_id=request.get("correlation_id"),
            ensure_ascii=False,
        )
        self._audit_success(request)
        return response

    async def h_get_job(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        job_id = request.match_info["job_id"]
        record = self._authorized_job(client, job_id)
        if self._query_bool(request, "wait"):
            try:
                timeout = _validated_job_wait_timeout(
                    request.query.get("timeout", "30")
                )
            except ValueError as exc:
                raise web.HTTPBadRequest(text=f"'timeout' {exc}") from None
            record = await self.wait_job(record.job_id, timeout=timeout)
        else:
            record = await self.refresh_job_if_stale(record.job_id)
        return web.json_response(
            self._job_public(
                record, client=client, admin_diagnostic=client.is_admin
            )
        )

    async def h_cancel_job(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        job_id = request.match_info["job_id"]
        result = await self.cancel_job(client, job_id)
        _set_audit_context(
            request,
            target=result.get("target"),
            job_id=result.get("job_id"),
            policy_revision=result.get("policy_revision"),
            resources=result.get("resources"),
        )
        return web.json_response(result)

    async def h_detach_job(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        job_id = request.match_info["job_id"]
        result = await self.detach_job(client, job_id)
        _set_audit_context(
            request,
            target=result.get("target"),
            job_id=result.get("job_id"),
            policy_revision=result.get("policy_revision"),
            resources=result.get("resources"),
        )
        return web.json_response(result)

    async def h_release_job(self, request: web.Request) -> web.Response:
        """Operator-only release of a proven-unsent or confirmed-absent job.

        Refuses any record with a scheduler id, runs a fresh binding check for
        submission-unknown records, requires explicit operator confirmation and
        scheduler evidence, and records the reason/operator/evidence in both
        the terminal payload and the structured audit log.
        """
        client = self._auth(request)
        client.require_admin()
        job_id = request.match_info["job_id"]
        self._begin_audit(request, client, None, "job-release")
        manager = self._ensure_jobs()
        store = manager.store
        # Enforce administrator target access before body validation or any
        # mutation; foreign and unknown job ids collapse to the same 404.
        record = self._authorized_admin_control_record(client, job_id)
        request["audit_context"]["target"] = record.target
        request["audit_context"]["job_id"] = record.job_id
        body = await _read_closed_json(request)
        parsed = _parse_gateway_body(
            JobReleaseRequest, body, "job.release"
        )
        reason = parsed.reason
        evidence = parsed.scheduler_evidence
        confirm_absent = parsed.confirm_absent
        if record.state == jobcore.TERMINAL:
            if not jobcore.terminal_activation_cancel_pending(record):
                return web.json_response(
                    self._job_public(record, client=client)
                )
            # Retained terminal charge: prove scheduler absence or accept the
            # explicit operator absence confirmation with evidence.
            scheduler_absent = False
            observed_terminal_state: str | None = None
            observation_unavailable = True
            if self._record_is_managed(record) and record.slurm_job_id:
                try:
                    observation = await self._managed_observe_dispatch(
                        record
                    )
                    state = jobcore.scheduler_observation_state(observation)
                except Exception:  # noqa: BLE001 - unavailable/inconclusive
                    state = None
                if state is None:
                    observation_unavailable = True
                elif jobcore.scheduler_state_is_terminal(state):
                    scheduler_absent = True
                    observation_unavailable = False
                    observed_terminal_state = str(state)
                else:
                    raise PolicyError(
                        "conflict",
                        "scheduler reports the job still active "
                        f"({state}); cancel or reconcile instead",
                    )
            else:
                observation_unavailable = True
            if not scheduler_absent:
                if not observation_unavailable:
                    raise PolicyError(
                        "conflict",
                        "scheduler observation did not prove job absence",
                    )
                if not confirm_absent:
                    raise PolicyError(
                        "invalid_request",
                        "operator release of a pending-cancel terminal job "
                        "without a terminal scheduler observation requires "
                        "confirm_absent=true",
                    )
                if not isinstance(evidence, str) or not evidence.strip():
                    raise PolicyError(
                        "invalid_request",
                        "operator release of a pending-cancel terminal job "
                        "without a terminal scheduler observation requires "
                        "scheduler_evidence",
                    )
            cancel_outcome = (
                f"scheduler_{observed_terminal_state.lower()}"
                if observed_terminal_state is not None
                else "scheduler_absent_confirmed"
            )
            released = store.confirm_terminal_cancellation(
                record.job_id,
                cancel_outcome=cancel_outcome,
                operator=client.client_id,
                release_reason=reason,
                scheduler_evidence=evidence,
                confirmed_absent=bool(confirm_absent),
                scheduler_absent=bool(scheduler_absent),
            )
            if (
                released.state != jobcore.TERMINAL
                or released.charged
                or jobcore.terminal_activation_cancel_pending(released)
            ):
                raise PolicyError(
                    "conflict",
                    "job record changed while releasing; reconcile instead",
                )
            released_quota = await manager.release_confirmed_terminal_quota(
                record.job_id
            )
            if not released_quota:
                raise PolicyError(
                    "conflict",
                    "job record changed while releasing; reconcile instead",
                )
            self._wake_job_monitor()
            self._audit_success(
                request,
                outcome="success",
                code="released",
                job_id=released.job_id,
                reason=reason.strip(),
                operator=client.client_id,
                scheduler_evidence=evidence,
                confirm_absent=bool(confirm_absent),
                scheduler_absent=bool(scheduler_absent),
                cancel_pending_resolved=True,
                cancel_outcome=cancel_outcome,
            )
            return web.json_response(self._job_public(released, client=client))
        if record.slurm_job_id:
            raise PolicyError(
                "conflict",
                "job has a scheduler id; reconcile or cancel instead",
            )
        persisted = store.load_scheduler(record.job_id)
        if persisted is not None and jobcore._valid_slurm_id(
            persisted.get("slurm_job_id")
        ):
            raise PolicyError(
                "conflict",
                "job has a persisted scheduler id; reconcile instead",
            )
        submission = store.load_submission(record.job_id)
        if not jobcore._submission_is_unsent(submission):
            if not confirm_absent:
                raise PolicyError(
                    "invalid_request",
                    "operator release requires confirm_absent=true",
                )
            if not isinstance(evidence, str) or not evidence.strip():
                raise PolicyError(
                    "invalid_request",
                    "operator release requires scheduler_evidence",
                )
            # Fresh binding check: never release a record that can be bound.
            await manager.reconcile_job(record.job_id)
            record = store.load_record(record.job_id)
            if record.state == jobcore.TERMINAL:
                self._wake_job_monitor()
                return web.json_response(
                    self._job_public(record, client=client)
                )
            if record.slurm_job_id:
                raise PolicyError(
                    "conflict",
                    "scheduler binding found; reconcile instead of releasing",
                )
            persisted = store.load_scheduler(record.job_id)
            if persisted is not None and jobcore._valid_slurm_id(
                persisted.get("slurm_job_id")
            ):
                raise PolicyError(
                    "conflict",
                    "scheduler binding found; reconcile instead of releasing",
                )
            if record.state not in (
                jobcore.SUBMITTING,
                jobcore.SUBMISSION_UNKNOWN,
            ):
                raise PolicyError(
                    "conflict",
                    "record is not an unsent or uncertain submission",
                )
        released = await manager.operator_release(
            record.job_id,
            reason=reason,
            operator=client.client_id,
            scheduler_evidence=evidence,
            confirmed_absent=confirm_absent,
        )
        self._wake_job_monitor()
        released_state = store.load_submission(released.job_id)
        if not isinstance(released_state, Mapping):
            released_state = store.load_terminal(released.job_id)
        unsent_before_dispatch = bool(
            isinstance(released_state, Mapping)
            and released_state.get("unsent_before_dispatch") is True
        )
        self._audit_success(
            request,
            outcome="success",
            code="released",
            job_id=released.job_id,
            reason=reason.strip(),
            operator=client.client_id,
            scheduler_evidence=evidence,
            confirm_absent=bool(confirm_absent),
            unsent_before_dispatch=unsent_before_dispatch,
            unsent=unsent_before_dispatch,
        )
        return web.json_response(self._job_public(released, client=client))

    async def h_exec(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        body = await _read_closed_json(request)
        # Base precedence: validate the selector fields, then answer
        # target/job authorization (403/404) before parsing the remaining body
        # fields.  Full validation still completes before any connection or
        # side effect is opened.
        name = _body_required_string(body, "target")
        command = body.get("command")
        if not isinstance(command, str):
            raise PolicyError(
                "invalid_request", "'target' and 'command' are required"
            )
        _set_audit_context(request, target=name)
        raw_job_id = self._request_job_id(request, body)
        snapshot = self._policy_snapshot()
        route_name = name
        alias_record = None
        emitted_job_id = None
        job_connection_id: str | None = None
        if self._selector_is_alias(snapshot, name) or raw_job_id:
            alias_record = self._authorized_alias_job(
                client, name, raw_job_id
            )
        if alias_record is not None:
            route_name = alias_record.target
            emitted_job_id = alias_record.job_id
            target = self.config.targets.get(route_name)
            if target is None or not self._is_multijob(target):
                raise web.HTTPBadRequest(
                    text="'job_id' is only valid on a Slurm job target"
                )
            job_connection_id = alias_record.job_id
        else:
            client.require_target(name)
            target = self.config.targets.get(name)
            if target is not None and self._is_multijob(target):
                # Slurm jobs are addressed explicitly (or the target's shared job
                # when omitted); exec never falls back to the target-keyed legacy
                # container cache.
                try:
                    record = self.resolve_job(client, name, raw_job_id)
                except web.HTTPNotFound:
                    raise web.HTTPNotFound(
                        text=JOB_ACCESS_DENIED_MESSAGE
                    ) from None
                emitted_job_id = record.job_id
                job_connection_id = record.job_id
            else:
                if raw_job_id:
                    raise web.HTTPBadRequest(
                        text="'job_id' is only valid on a Slurm job target"
                    )
        # Full boundary validation follows authorization and precedes every
        # connection lookup or side effect.
        parsed = _parse_gateway_body(ExecRequest, body, "exec")
        if job_connection_id is not None:
            try:
                target, conn = await self._job_connection_provider(
                    route_name, job_connection_id
                )
            except JobAccessError:
                raise web.HTTPNotFound(
                    text=JOB_ACCESS_DENIED_MESSAGE
                ) from None
            except JobNotReady as exc:
                raise web.HTTPConflict(text=str(exc)) from exc
        else:
            target, conn = await self._connection_provider(route_name)
        _set_audit_context(
            request, target=route_name, job_id=emitted_job_id
        )
        timeout = (
            parsed.timeout
            if parsed.timeout is not None
            else float(self.config.server.exec_timeout)
        )
        cwd = parsed.cwd
        stdin = parsed.stdin
        env = parsed.env or None
        try:
            with self._using(route_name):
                result = await self.backend.run(
                    conn,
                    command,
                    cwd=cwd,
                    timeout=timeout,
                    env=env,
                    stdin=stdin,
                )
        finally:
            # A job connection is cached per (job, generation) and shared by
            # that job's exec/SFTP/PTY; only the legacy dedicated mode is
            # one-shot.
            if job_connection_id is None and target.connect_mode == "dedicated":
                await self.backend.close_connection(conn)
        return web.json_response(
            {
                "target": name,
                "exit_status": result.exit_status,
                "stdout": _decode(result.stdout),
                "stderr": _decode(result.stderr),
            }
        )

    # sessions
    async def h_session_create(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        body = await _read_closed_json(request)
        # Base precedence: selector gate on target, then alias/job/target
        # authorization, then full body validation before any PTY work.
        name = _body_required_string(body, "target")
        raw_job_id = self._request_job_id(request, body)
        snapshot = self._policy_snapshot()
        alias_record = None
        if self._selector_is_alias(snapshot, name) or raw_job_id:
            alias_record = self._authorized_alias_job(
                client, name, raw_job_id
            )
        bind_session_client = False
        if alias_record is not None:
            physical = alias_record.target
            target = self._target(physical)
            if not self._is_multijob(target):
                raise web.HTTPBadRequest(
                    text="'job_id' is only valid on a Slurm job target"
                )
            job_id: str | None = alias_record.job_id
            bind_session_client = True
        else:
            client.require_target(name)
            target = self._target(name)
            if self._is_multijob(target):
                # An omitted id selects the shared job only; an explicit id is
                # resolved (and authorized) before any PTY work starts.
                try:
                    record = self.resolve_job(client, name, raw_job_id or None)
                except web.HTTPNotFound:
                    raise web.HTTPNotFound(
                        text=JOB_ACCESS_DENIED_MESSAGE
                    ) from None
                job_id = record.job_id
                bind_session_client = True
            else:
                if raw_job_id:
                    raise web.HTTPBadRequest(
                        text="'job_id' is only valid on a Slurm job target"
                    )
                job_id = None
        # Full boundary validation follows authorization and precedes every
        # PTY/session side effect.
        parsed = _parse_gateway_body(
            SessionCreateRequest, body, "session.create"
        )
        token = (
            self._session_client.set(client)
            if bind_session_client
            else None
        )
        try:
            session = await self.sessions.create(
                client.client_id,
                target,
                cwd=parsed.cwd,
                columns=parsed.columns,
                rows=parsed.rows,
                job_id=job_id,
                recheck=self._session_access_recheck(
                    client, target.name, job_id
                ),
            )
        except JobAccessError:
            raise web.HTTPNotFound(text=JOB_ACCESS_DENIED_MESSAGE) from None
        except JobNotReady as exc:
            raise web.HTTPConflict(text=str(exc)) from exc
        finally:
            if token is not None:
                self._session_client.reset(token)
        _set_audit_context(
            request, target=session.target, job_id=session.job_id
        )
        return web.json_response(
            {
                "session_id": session.id,
                "target": session.target,
                "job_id": session.job_id,
                "created": True,
            }
        )

    async def h_session_list(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        target = request.query.get("target")
        job_id = self._query_job_id(request)
        if target is not None:
            snapshot = self._policy_snapshot()
            alias_resolved = False
            if self._selector_is_alias(snapshot, target) or job_id:
                alias_record = self._authorized_alias_job(
                    client, target, job_id
                )
                if alias_record is not None:
                    target = alias_record.target
                    job_id = alias_record.job_id
                    alias_resolved = True
            if target is not None:
                if not alias_resolved:
                    client.require_target(target)
                cfg = self.config.targets.get(target)
                if job_id is not None and cfg is not None and not self._is_multijob(cfg):
                    raise web.HTTPBadRequest(
                        text="'job_id' is only valid on a Slurm job target"
                    )
        all_clients = self._query_bool(request, "all")
        client_filter = request.query.get("client")
        if all_clients or client_filter is not None:
            # Cross-client view is admin-only.
            client.require_admin()
            return web.json_response(
                {"sessions": self.sessions.list_all(
                    target, client_filter, job_id=job_id
                )}
            )
        visible = []
        for item in self.sessions.list(
            client.client_id, target, job_id=job_id
        ):
            session_target = item.get("target")
            session_job = item.get("job_id")
            if (
                not isinstance(session_target, str)
                or session_target not in self.config.targets
                or not self._client_may_access_target(client, session_target)
            ):
                continue
            if session_job is not None:
                try:
                    record = self._authorized_job(client, session_job)
                except (web.HTTPNotFound, DataAccessError):
                    continue
                if record.target != session_target:
                    continue
            visible.append(item)
        return web.json_response({"sessions": visible})

    async def h_session_get(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        session = await self._session_for_job_check(
            client, request, admin=client.is_admin
        )
        return web.json_response(
            {
                "session_id": session.id,
                "client": session.client_id,
                "target": session.target,
                "job_id": session.job_id,
                "closed": session.closed,
                "exit_status": session.exit_status,
                "buffered_bytes": len(session.output_buffer),
                "running": _running_view(session),
                "command_exit_status": session.command_exit_status,
                "shell_integration": session.shell_integration,
            }
        )

    async def h_session_write(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        body = await _read_closed_json(request)
        parsed = _parse_gateway_body(
            SessionWriteRequest, body, "session.write"
        )
        session = await self._session_for_job_check(
            client, request, {"job_id": parsed.job_id}
        )
        written = await self.sessions.write(
            request.match_info["session"],
            client.client_id,
            parsed.data,
            recheck=self._session_access_recheck(
                client, session.target, session.job_id
            ),
        )
        return web.json_response({"written": written})

    async def h_session_read(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        body = await _read_closed_json(request)
        parsed = _parse_gateway_body(
            SessionReadRequest, body, "session.read"
        )
        session = await self._session_for_job_check(
            client, request, {"job_id": parsed.job_id}
        )
        result = await self.sessions.read(
            request.match_info["session"],
            client.client_id,
            parsed.max_bytes,
            wait=parsed.wait,
            clean=parsed.clean,
            recheck=self._session_access_recheck(
                client, session.target, session.job_id
            ),
        )
        return web.json_response(result)

    async def h_session_resize(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        body = await _read_closed_json(request)
        parsed = _parse_gateway_body(
            SessionResizeRequest, body, "session.resize"
        )
        session = await self._session_for_job_check(
            client, request, {"job_id": parsed.job_id}
        )
        await self.sessions.resize(
            request.match_info["session"],
            client.client_id,
            parsed.columns,
            parsed.rows,
            recheck=self._session_access_recheck(
                client, session.target, session.job_id
            ),
        )
        return web.json_response({"resized": True})

    async def h_session_delete(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        session = await self._session_for_job_check(
            client, request, admin=client.is_admin
        )
        owner = None if client.is_admin else client.client_id
        recheck = (
            None
            if client.is_admin
            else self._session_access_recheck(
                client, session.target, session.job_id
            )
        )
        await self.sessions.close(
            request.match_info["session"], owner=owner, recheck=recheck
        )
        return web.json_response({"closed": True})

    # -- operator / admin endpoints ---------------------------------------
    def _query_bool(self, request: web.Request, name: str) -> bool:
        return request.query.get(name, "").lower() in ("1", "true", "yes")

    def _client_public(self, cfg) -> dict:
        payload = {
            "name": cfg.client_id,
            "label": cfg.label,
            "allow_all": cfg.allow_all,
            "admin": bool(cfg.admin),
            "targets": (
                sorted(self.config.targets)
                if cfg.allow_all or cfg.admin
                else list(cfg.targets)
            ),
            "session_count": self.sessions.count_for_client(cfg.client_id),
            "config_version": 2,
        }
        try:
            payload["effective_rights"] = dict(
                self._effective_rights_with_presets(
                    self._policy_snapshot(), cfg.client_id
                )
            )
        except Exception:  # noqa: BLE001 - keep core client fields
            payload["effective_rights"] = {}
        return payload

    async def h_list_clients(self, request: web.Request) -> web.Response:
        """List every configured client/token with its ACL and live sessions.

        Admin-only.  Never returns token values, only a short hash prefix used
        as a stable fingerprint.
        """
        client = self._auth(request)
        client.require_admin()
        sources = self._config_sources()
        clients = [
            self._client_details(cfg, sources) for cfg in self.config.clients.values()
        ]
        return web.json_response({"clients": clients})

    def _config_sources(self) -> dict[tuple[str, ...], Path] | None:
        """The file declaring each setting, or ``None`` if they are unreadable."""
        if not self.config.config_path:
            return None
        try:
            return _load_toml_files(Path(self.config.config_path))[2]
        except (ConfigError, OSError):
            return None

    def _client_details(
        self, cfg: ClientConfig, sources: Mapping[tuple[str, ...], Path] | None
    ) -> dict:
        item = self._client_public(cfg)
        item["token_fingerprint"] = _token_fingerprint(cfg)
        item["can_revoke"] = (
            sources is not None
            and _revocation_obstacle(self.config, cfg.client_id, sources) is None
        )
        item["sessions"] = self.sessions.list(client_id=cfg.client_id)
        return item

    async def h_get_client(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        client.require_admin()
        name = request.match_info["client"]
        cfg = self.config.clients.get(name)
        if cfg is None:
            raise web.HTTPNotFound(text="unknown client")
        return web.json_response(self._client_details(cfg, self._config_sources()))

    async def h_client_sessions(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        client.require_admin()
        name = request.match_info["client"]
        cfg = self.config.clients.get(name)
        if cfg is None:
            raise web.HTTPNotFound(text="unknown client")
        return web.json_response({"sessions": self.sessions.list(client_id=name)})

    async def h_client_sessions_close(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        client.require_admin()
        name = request.match_info["client"]
        if name not in self.config.clients:
            raise web.HTTPNotFound(text="unknown client")
        closed = await self.sessions.close_all_for_client(name, reason="admin closed")
        return web.json_response({"client": name, "closed": closed})

    async def h_client_revoke(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        client.require_admin()
        name = request.match_info["client"]
        body = _parse_gateway_body(
            ClientRevokeRequest, await _read_closed_json(request), "client.revoke"
        )
        closed = await self.revoke_client(name, body.token_fingerprint, client=client)
        return web.json_response({"client": name, "revoked": True, "closed": closed})

    async def h_reload(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        client.require_admin()
        report = await self.reload()
        return web.json_response({"reloaded": True, "report": report})

    # -- enrollment --------------------------------------------------------
    def _enrollment_enabled(self) -> None:
        if not self.config.server.allow_enrollment:
            raise web.HTTPForbidden(text="enrollment is disabled")

    def _check_enroll_targets(self, targets: tuple[str, ...]) -> None:
        known = set(self.config.targets)
        for target in targets:
            if target != "*" and target not in known:
                # The enrollment endpoint is unauthenticated: reject an
                # unknown/unavailable target with one uniform response that
                # never echoes the caller's selector or enumerates configured
                # target names.
                raise web.HTTPBadRequest(text="unknown target")

    async def h_enroll_create(self, request: web.Request) -> web.Response:
        """Unauthenticated: queue an enrollment request for operator approval."""
        self._enrollment_enabled()
        try:
            body = await request.json()
        except Exception as exc:  # noqa: BLE001
            raise web.HTTPBadRequest(text="body must be JSON") from exc
        if not isinstance(body, dict):
            raise web.HTTPBadRequest(text="body must be a JSON object")
        if "admin" in body:
            raise web.HTTPBadRequest(
                text="'admin' cannot be requested or granted through enrollment"
            )
        client_id = body.get("client_id")
        if not isinstance(client_id, str) or not client_id:
            raise web.HTTPBadRequest(text="'client_id' is required")
        try:
            validate_target_name(client_id)
        except ConfigError as exc:
            raise web.HTTPBadRequest(text=str(exc)) from exc
        if client_id in self.config.clients:
            raise web.HTTPConflict(text=f"client {client_id!r} already exists")
        raw_targets = body.get("targets", [])
        if not isinstance(raw_targets, list) or not all(
            isinstance(t, str) for t in raw_targets
        ):
            raise web.HTTPBadRequest(text="'targets' must be a list of strings")
        targets = tuple(dict.fromkeys(raw_targets))  # de-dup, keep order
        self._check_enroll_targets(targets)
        label = body.get("label")
        if label is not None and not isinstance(label, str):
            raise web.HTTPBadRequest(text="'label' must be a string")

        source = request.remote
        try:
            pending, secret = self.enrollments.create(client_id, targets, label, source)
        except EnrollmentQueueFull as exc:
            raise web.HTTPTooManyRequests(text=str(exc)) from exc
        except EnrollmentError as exc:
            raise web.HTTPConflict(text=str(exc)) from exc

        log.info(
            "enrollment request %s from %s for client %r (targets: %s) - "
            "awaiting operator approval",
            pending.request_id,
            source,
            client_id,
            ", ".join(targets) or "(none)",
        )
        return web.json_response(
            {
                "request_id": pending.request_id,
                "poll_secret": secret,
                "expires_at": pending.expires_at,
                "status": pending.status,
            }
        )

    async def h_enroll_poll(self, request: web.Request) -> web.Response:
        """Poll a request with its poll secret; deliver the token once approved."""
        self._enrollment_enabled()
        request_id = request.match_info["request"]
        secret = request.headers.get("X-Enroll-Secret", "")
        async with self._enrollment_lock:
            try:
                pending = self.enrollments.get(request_id, secret)
            except EnrollmentError as exc:
                raise web.HTTPNotFound(text=str(exc)) from exc
            if pending.status == PENDING:
                return web.json_response({"status": PENDING})
            if pending.status == APPROVED:
                token = self.enrollments.consume(pending)
                if token is None:
                    raise web.HTTPConflict(
                        text="enrollment request is being processed"
                    )
                return web.json_response(
                    {
                        "status": APPROVED,
                        "client_id": pending.client_id,
                        "token": token,
                    }
                )
            # DENIED / CONSUMED / EXPIRED are all terminal for the requester.
            return web.json_response({"status": pending.status})

    @staticmethod
    def _body_enroll_grants(body: dict) -> dict[str, object]:
        return normalize_enrollment_grants(
            access=body.get("access"),
            resource_limits=body.get("resource_limits"),
        )

    async def approve_enrollment(
        self,
        request_id: str,
        *,
        resource_limits: object = None,
        access: object = None,
    ) -> PendingEnrollment:
        """Operator action: mint a token, append the client, reload, approve.

        Approval requires the validated ``access`` tree (with optional pool
        ``resource_limits``) and appends the client with that access tree.
        """
        path = self.config.config_path
        if not path:
            raise ConfigError("no config path recorded; cannot enroll")
        if resource_limits is not None and access is None:
            raise EnrollmentError(
                "enrollment approval requires an access tree for resource_limits"
            )
        if access is None:
            raise EnrollmentError(
                "enrollment approval requires an access tree"
            )
        if isinstance(access, Mapping):
            policy = self._preset_policy_for(self._policy_snapshot())
            definitions = (
                getattr(policy, "definitions", None)
                if policy is not None
                else None
            )
            if isinstance(definitions, Mapping):
                for target_name in access:
                    if (
                        isinstance(target_name, str)
                        and target_name in definitions
                        and target_name not in self.config.targets
                    ):
                        raise ConfigError(
                            "preset aliases cannot be granted through enrollment"
                        )
        grants = normalize_enrollment_grants(
            access=access,
            resource_limits=resource_limits,
        )
        pending = self.enrollments.get_by_id(request_id)
        if pending.status != PENDING:
            raise EnrollmentError(f"request is {pending.status}, not pending")
        if pending.client_id in self.config.clients:
            self.enrollments.deny(request_id)
            raise ConfigError(f"client {pending.client_id!r} already exists")
        # Claim the request before any file mutation or await so a concurrent
        # approve/deny cannot race the writes or flip the request underneath us.
        pending = self.enrollments.claim(request_id)
        # Mint the token with the same generator the CLI uses, so the hash is
        # consistent; the plaintext is written nowhere but returned later.
        from .auth import new_token

        token = new_token()
        token_path = self.config.token_file or str(Path(path).parent / "tokens.toml")
        config_path = Path(path)
        token_file = Path(token_path)
        reloaded = False
        try:
            async with self._enrollment_lock:
                # Snapshot inside the serialization lock: two approvals must
                # not both capture pre-approval files and let the second
                # rollback resurrect a stale snapshot over the first one.
                config_snapshot = _snapshot_file(config_path)
                token_snapshot = _snapshot_file(token_file)
                try:
                    # Write the hash first: append_client re-validates the
                    # whole config, and a client with neither an inline token
                    # nor a token-file entry would be rejected.  Snapshot both
                    # files so any failure restores their exact prior
                    # bytes/mode.
                    append_token_hash(token_path, pending.client_id, token)
                    append_client(
                        path,
                        pending.client_id,
                        label=pending.label,
                        access=grants["access"],
                        resource_limits=grants.get("resource_limits"),
                        token_file=self.config.token_file,
                    )
                    await self.reload()
                    reloaded = True
                    self.enrollments.approve(
                        request_id,
                        access=grants["access"],
                        resource_limits=grants.get("resource_limits"),
                    )
                except Exception:
                    # Compensating rollback under the same lock: restore the
                    # exact token file and config snapshot.  Restoring config
                    # first and token second is safe: both writes use atomic
                    # replace and any reload failure left the active config
                    # untouched.  If reload succeeded but a later step failed,
                    # best-effort reload the restored files back into active
                    # state before another approval can observe them.
                    try:
                        _restore_file_snapshot(config_path, config_snapshot)
                    except Exception:  # noqa: BLE001
                        log.exception(
                            "rollback of config for enrollment %s failed",
                            request_id,
                        )
                    try:
                        _restore_file_snapshot(token_file, token_snapshot)
                    except Exception:  # noqa: BLE001
                        log.exception(
                            "rollback of token for enrollment %s failed",
                            request_id,
                        )
                    if reloaded or pending.client_id in self.config.clients:
                        # The active config was published (or the reload
                        # wrapper failed after publishing); reload the restored
                        # files back while still serialized.
                        with contextlib.suppress(Exception):
                            await self.reload()
                    raise
        finally:
            # On success approve() cleared the claim; on failure release it so
            # the request returns to a clean pending state.
            self.enrollments.release_claim(request_id)
        pending.token = token
        with contextlib.suppress(Exception):
            self._sync_data_clients()
        log.info(
            "approved enrollment %s: client %r -> targets %s",
            request_id,
            pending.client_id,
            ", ".join(pending.targets) or "(none)",
        )
        return pending

    async def deny_enrollment(self, request_id: str) -> PendingEnrollment:
        """Deny an enrollment request and atomically undo an approved grant.

        A pending request is denied in memory.  An approved-but-uncollected
        request already appended ``[clients.<id>]`` and a token hash to the
        configuration files; denial removes both under the enrollment lock and
        reloads the active configuration before marking the request denied, so
        a pre-approved token cannot authenticate afterwards.  A consumed
        request already received its token and is left consumed.
        """
        pending = self.enrollments.begin_deny(request_id)
        try:
            if pending.status != APPROVED:
                return self.enrollments.finish_deny(request_id)
            path = self.config.config_path
            if not path:
                return self.enrollments.finish_deny(request_id)
            config_path = Path(path)
            token_path = Path(
                self.config.token_file
                or str(config_path.parent / "tokens.toml")
            )
            async with self._enrollment_lock:
                config_snapshot = _snapshot_file(config_path)
                token_snapshot = _snapshot_file(token_path)
                reloaded = False
                try:
                    _remove_appended_client(config_path, pending.client_id)
                    _remove_token_entry(token_path, pending.client_id)
                    await self.reload()
                    reloaded = True
                except Exception:
                    try:
                        _restore_file_snapshot(config_path, config_snapshot)
                    except Exception:  # noqa: BLE001
                        log.exception(
                            "rollback of config for enrollment deny %s failed",
                            request_id,
                        )
                    try:
                        _restore_file_snapshot(token_path, token_snapshot)
                    except Exception:  # noqa: BLE001
                        log.exception(
                            "rollback of token for enrollment deny %s failed",
                            request_id,
                        )
                    if reloaded or pending.client_id in self.config.clients:
                        with contextlib.suppress(Exception):
                            await self.reload()
                    raise
            return self.enrollments.finish_deny(request_id)
        except BaseException:
            self.enrollments.abort_deny(request_id)
            raise

    async def h_enroll_list(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        client.require_admin()
        pending = []
        for r in self.enrollments.list_pending():
            entry: dict[str, object] = {
                "request_id": r.request_id,
                "client_id": r.client_id,
                "targets": list(r.targets),
                "label": r.label,
                "source": r.source,
                "status": r.status,
                "created_at": r.created_at,
                "expires_at": r.expires_at,
            }
            if r.access is not None:
                entry.update(r.client_grant_kwargs())
            pending.append(entry)
        return web.json_response({"pending": pending})

    async def h_enroll_approve(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        client.require_admin()
        body = await self._request_json(request)
        if "admin" in body:
            raise web.HTTPBadRequest(
                text="'admin' cannot be granted or elevated through enrollment approval"
            )
        unsupported_fields = (
            "allowed_queues",
            "queue_limits",
            "slurm_discovery",
            "slurm_tests",
            "shared_create",
            "job_limits",
        )
        present = [
            key for key in unsupported_fields if body.get(key) is not None
        ]
        if present:
            raise web.HTTPBadRequest(
                text=(
                    "unsupported enrollment approval field(s) "
                    + ", ".join(sorted(present))
                    + "; use access grants instead"
                )
            )
        if body.get("access") is None:
            raise web.HTTPBadRequest(
                text="enrollment approval requires an access tree"
            )
        try:
            grants = self._body_enroll_grants(body)
        except EnrollmentError as exc:
            raise web.HTTPBadRequest(text=str(exc)) from exc
        try:
            pending = await self.approve_enrollment(
                request.match_info["request"],
                access=grants["access"],
                resource_limits=grants.get("resource_limits"),
            )
        except EnrollmentBusy as exc:
            raise web.HTTPConflict(text=str(exc)) from exc
        except EnrollmentError as exc:
            # An unknown or expired id, and a request already consumed, all
            # share one message after _expire(), so 404 is the honest status
            # here, mirroring h_enroll_deny.
            raise web.HTTPNotFound(text=str(exc)) from exc
        payload: dict[str, object] = {
            "request_id": pending.request_id,
            "client_id": pending.client_id,
            "targets": list(pending.targets),
            "status": pending.status,
        }
        if pending.access is not None:
            payload.update(pending.client_grant_kwargs())
        return web.json_response(payload)

    async def h_enroll_deny(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        client.require_admin()
        try:
            pending = await self.deny_enrollment(
                request.match_info["request"]
            )
        except EnrollmentBusy as exc:
            raise web.HTTPConflict(text=str(exc)) from exc
        except EnrollmentError as exc:
            raise web.HTTPNotFound(text=str(exc)) from exc
        return web.json_response(
            {"request_id": pending.request_id, "status": pending.status}
        )

    # files
    @contextlib.asynccontextmanager
    async def _sftp_session(self, client: Client, request: web.Request):
        """Yield an SFTP client, closing per-operation connections afterward.

        For ``connect_mode = "dedicated"`` targets each file operation gets its
        own transport, which is closed on exit.  Shared targets reuse the
        cached connection.
        """
        target_name = _query_required_string(request, "target")
        client.require_target(target_name)
        _set_audit_context(request, target=target_name)
        target, conn = await self._connection_provider(target_name)
        owned = target.connect_mode == "dedicated"
        try:
            async with self._used_sftp(target_name, conn) as sftp:
                yield sftp
        finally:
            if owned:
                await self.backend.close_connection(conn)

    async def h_file_stat(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        path = _query_required_string(request, "path")
        job_id = self._file_job_id(client, request)
        if job_id is not None:
            return web.json_response(
                await self._run_file_op(
                    client, job_id, lambda j: self.files.stat(j, path)
                )
            )
        async with self._sftp_session(client, request) as sftp:
            return web.json_response(await files_stat(sftp, path))

    async def h_file_list(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        path = _query_required_string(request, "path")
        job_id = self._file_job_id(client, request)
        if job_id is not None:
            entries = await self._run_file_op(
                client, job_id, lambda j: self.files.list_dir(j, path)
            )
            return web.json_response({"path": path, "entries": entries})
        async with self._sftp_session(client, request) as sftp:
            return web.json_response({"path": path, "entries": await files_list(sftp, path)})

    async def h_file_read(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        path = _query_required_string(request, "path")
        encoding = request.query.get("encoding")
        target_name = request.query.get("target")
        job_id = self._file_job_id(client, request)
        if encoding == "stream":
            # Stream raw bytes without buffering or round-tripping through JSON.
            if job_id is not None:
                return await self._stream_job_file(client, request, job_id, path)
            client.require_target(target_name)
            target, conn = await self._connection_provider(target_name)
            owned = target.connect_mode == "dedicated"
            try:
                async with self._used_sftp(target_name, conn) as sftp:
                    info = await files_stat(sftp, path)
                    if info["type"] != "file":
                        raise web.HTTPBadRequest(text="not a regular file")
                    resp = web.StreamResponse(
                        headers={
                            "Content-Type": "application/octet-stream",
                            "Content-Disposition": f'attachment; filename="{posixpath.basename(path)}"',
                        }
                    )
                    if info.get("size") is not None:
                        resp.content_length = info["size"]
                    try:
                        await resp.prepare(request)
                        async with sftp.open(path, "rb") as handle:
                            while True:
                                chunk = await handle.read(262144)
                                if not chunk:
                                    break
                                await resp.write(chunk)
                        await resp.write_eof()
                    except (ConnectionResetError, BrokenPipeError) as exc:
                        # A client that aborts a download closes the transport
                        # under us (TCP RST or EPIPE). aiohttp's
                        # ClientConnectionResetError subclasses the stdlib
                        # ConnectionResetError, so this covers both; the bare
                        # stdlib errors cover older aiohttp versions. This is
                        # ordinary client behaviour, not a server fault.
                        log.debug(
                            "file read aborted: client disconnected mid-stream "
                            "target=%s path=%s (%s)",
                            target_name,
                            path,
                            type(exc).__name__,
                        )
                        return resp
                    return resp
            finally:
                if owned:
                    await self.backend.close_connection(conn)
        if job_id is not None:
            data, info = await self._run_file_op(
                client, job_id, lambda j: self.files.read(j, path)
            )
        else:
            async with self._sftp_session(client, request) as sftp:
                data, info = await files_read(sftp, path)
        if encoding == "base64":
            import base64

            return web.json_response(
                {"path": path, "encoding": "base64",
                 "content": base64.b64encode(data).decode("ascii"), "stat": info}
            )
        return web.json_response(
            {"path": path, "encoding": "utf-8-replace",
             "content": data.decode("utf-8", errors="replace"), "stat": info}
        )

    async def _stream_job_file(
        self, client: Client, request: web.Request, job_id: str, path: str
    ) -> web.Response:
        async with self._file_client_context(client):
            try:
                info = await self.files.stat(job_id, path)
                if info["type"] != "file":
                    raise web.HTTPBadRequest(text="not a regular file")
                resp = web.StreamResponse(
                    headers={
                        "Content-Type": "application/octet-stream",
                        "Content-Disposition": f'attachment; filename="{posixpath.basename(path)}"',
                    }
                )
                if info.get("size") is not None:
                    resp.content_length = info["size"]
                try:
                    await resp.prepare(request)
                    async for chunk in self.files.download(job_id, path):
                        await resp.write(chunk)
                    await resp.write_eof()
                except (ConnectionResetError, BrokenPipeError) as exc:
                    log.debug(
                        "file read aborted: client disconnected mid-stream "
                        "target=%s job=%s path=%s (%s)",
                        request.query.get("target"),
                        job_id,
                        path,
                        type(exc).__name__,
                    )
                return resp
            except JobAccessError:
                raise web.HTTPNotFound(text=JOB_ACCESS_DENIED_MESSAGE) from None

    async def h_file_write(self, request: web.Request) -> web.Response:
        import base64

        client = self._auth(request)
        body = await _read_closed_json(request)
        parsed = _parse_gateway_body(FileWriteRequest, body, "file.write")
        path = parsed.path
        encoding = parsed.encoding
        raw_content = parsed.content
        if encoding == "base64":
            try:
                content = base64.b64decode(raw_content, validate=True)
            except Exception as exc:  # noqa: BLE001 - malformed client input
                raise PolicyError(
                    "invalid_request", "'content' is not valid base64"
                ) from exc
        elif encoding in (None, "utf-8", "utf8"):
            content = raw_content.encode("utf-8")
        else:
            raise PolicyError(
                "invalid_request", "'encoding' must be base64 or utf-8"
            )
        job_id = self._file_job_id(
            client, request, {"job_id": parsed.job_id}
        )
        if job_id is not None:
            return web.json_response(
                await self._run_file_op(
                    client, job_id, lambda j: self.files.write(j, path, content)
                )
            )
        async with self._sftp_session(client, request) as sftp:
            return web.json_response(await files_write(sftp, path, content))

    async def h_file_upload(self, request: web.Request) -> web.Response:
        """Stream a request body into a remote file without buffering it all.

        The body is written chunk-by-chunk to SFTP; nothing is held in memory
        beyond one chunk and no bytes are returned to the caller.  The streamed
        body is bounded by ``server.max_body_bytes``.
        """
        client = self._auth(request)
        path = _query_required_string(request, "path")
        append = request.query.get("append", "false").lower() in ("1", "true", "yes")
        parents = request.query.get("parents", "false").lower() in ("1", "true", "yes")
        content_length = request.content_length
        job_id = self._file_job_id(client, request)
        max_bytes = self.config.server.max_body_bytes
        if content_length is not None and content_length > max_bytes:
            raise PolicyError(
                "request_too_large", "request body exceeds the permitted size"
            )
        try:
            if job_id is not None:
                result = await self._run_file_op(
                    client,
                    job_id,
                    lambda j: self.files.upload(
                        j,
                        path,
                        request.content,
                        append=append,
                        parents=parents,
                        max_bytes=max_bytes,
                        content_length=content_length,
                    ),
                )
            else:
                async with self._sftp_session(client, request) as sftp:
                    result = await files_upload(
                        sftp,
                        path,
                        request.content,
                        append=append,
                        parents=parents,
                        max_bytes=max_bytes,
                        content_length=content_length,
                    )
        except UploadTooLarge:
            raise PolicyError(
                "request_too_large", "request body exceeds the permitted size"
            ) from None
        written = result["written"]
        return web.json_response(
            {
                "path": path,
                "written": written,
                "content_length": content_length,
                "complete": content_length is None or written == content_length,
                "stat": result["stat"],
            }
        )

    async def h_file_upload_tar(self, request: web.Request) -> web.Response:
        """Stream a plain tar body into one remote tar extraction channel.

        The body is validated incrementally and written directly to the exec
        channel's stdin with backpressure; no temporary archive file, SFTP
        channel or whole-body buffer is used.  The streamed body is bounded by
        ``server.max_body_bytes``.
        """
        client = self._auth(request)
        path = _query_required_string(request, "path")
        raw_parents = request.query.get("parents", "true")
        parents = str(raw_parents).lower() in ("1", "true", "yes")
        content_length = request.content_length
        job_id = self._file_job_id(client, request)
        max_bytes = self.config.server.max_body_bytes
        if content_length is not None and content_length > max_bytes:
            raise PolicyError(
                "request_too_large", "request body exceeds the permitted size"
            )
        try:
            command = build_extract_command(path, parents=parents)
            if job_id is not None:
                result = await self._run_file_op(
                    client,
                    job_id,
                    lambda j: self.files.upload_tar(
                        j,
                        path,
                        request.content,
                        parents=parents,
                        max_bytes=max_bytes,
                        content_length=content_length,
                    ),
                )
            else:
                target_name = _query_required_string(request, "target")
                target, conn = await self._connection_provider(target_name)
                owned = target.connect_mode == "dedicated"
                try:
                    with self._using(target_name):
                        async with self.backend.process_session(
                            conn, command
                        ) as process:
                            result = await stream_tar_to_process(
                                process,
                                request.content,
                                max_bytes=max_bytes,
                                content_length=content_length,
                            )
                finally:
                    if owned:
                        await self.backend.close_connection(conn)
        except (TarUploadTooLarge, UploadTooLarge):
            raise PolicyError(
                "request_too_large", "request body exceeds the permitted size"
            ) from None
        except TarRemoteError as exc:
            raise SSHError(str(exc)) from None
        except TarStreamError as exc:
            raise PolicyError("invalid_request", str(exc)) from None
        return web.json_response(
            {
                "path": path,
                "bytes": result.bytes,
                "members": result.members,
                "complete": content_length is None
                or result.bytes == content_length,
            }
        )

    async def h_file_mkdir(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        body = await _read_closed_json(request)
        parsed = _parse_gateway_body(FileMkdirRequest, body, "file.mkdir")
        path = parsed.path
        job_id = self._file_job_id(
            client, request, {"job_id": parsed.job_id}
        )
        if job_id is not None:
            return web.json_response(
                await self._run_file_op(
                    client, job_id, lambda j: self.files.mkdir(j, path)
                )
            )
        async with self._sftp_session(client, request) as sftp:
            return web.json_response(await files_mkdir(sftp, path))

    async def h_file_remove(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        body = await _read_closed_json(request)
        parsed = _parse_gateway_body(FileRemoveRequest, body, "file.remove")
        path = parsed.path
        job_id = self._file_job_id(
            client, request, {"job_id": parsed.job_id}
        )
        if job_id is not None:
            return web.json_response(
                await self._run_file_op(
                    client, job_id, lambda j: self.files.remove(j, path)
                )
            )
        async with self._sftp_session(client, request) as sftp:
            return web.json_response(await files_remove(sftp, path))

    async def h_file_rename(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        body = await _read_closed_json(request)
        parsed = _parse_gateway_body(FileRenameRequest, body, "file.rename")
        source = parsed.source
        destination = parsed.destination
        job_id = self._file_job_id(
            client, request, {"job_id": parsed.job_id}
        )
        if job_id is not None:
            return web.json_response(
                await self._run_file_op(
                    client,
                    job_id,
                    lambda j: self.files.rename(j, source, destination),
                )
            )
        async with self._sftp_session(client, request) as sftp:
            return web.json_response(
                await files_rename(sftp, source, destination)
            )

    async def h_file_chmod(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        body = await _read_closed_json(request)
        parsed = _parse_gateway_body(FileChmodRequest, body, "file.chmod")
        path = parsed.path
        mode = files_parse_mode(parsed.mode)
        job_id = self._file_job_id(
            client, request, {"job_id": parsed.job_id}
        )
        if job_id is not None:
            return web.json_response(
                await self._run_file_op(
                    client, job_id, lambda j: self.files.chmod(j, path, mode)
                )
            )
        async with self._sftp_session(client, request) as sftp:
            return web.json_response(await files_chmod(sftp, path, mode))

    # -- data directory grant endpoints -----------------------------------
    def _project_data_item_target(
        self,
        client: Client,
        item: dict[str, Any],
        *,
        selector_hint: str | None = None,
    ) -> dict[str, Any]:
        hint = selector_hint
        if hint is None and isinstance(item.get("requested_selector"), str):
            hint = item.get("requested_selector")
        physical = item.get("target")
        if isinstance(physical, str) and physical:
            projected = gd.project_target_selector(
                self,
                client,
                physical,
                selector_hint=hint,
                admin=client.is_admin,
            )
            item["target"] = projected
            if client.is_admin:
                item["physical_target"] = physical
            else:
                item.pop("physical_target", None)
        nested = item.get("grant")
        if isinstance(nested, dict):
            item["grant"] = gd.project_grant_view(
                self,
                client,
                nested,
                None,
                selector_hint=hint,
                admin=client.is_admin,
            )
        return item

    @staticmethod
    def _require_data_list_scope(
        client: Client, parsed: Any
    ) -> None:
        if client.is_admin:
            return
        if parsed.for_client not in (None, client.client_id):
            raise DataAccessError(
                "data_access_denied",
                "cannot filter other clients' data records",
                403,
            )
        if parsed.client_regex is not None or parsed.approved_by is not None:
            raise DataAccessError(
                "data_access_denied",
                "administrator privileges are required for this filter",
                403,
            )

    async def h_data_request_create(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        self._begin_audit(request, client, None, "data-request")
        body = await _read_closed_json(request)
        parsed = _parse_gateway_body(
            DataRequestCreateRequest, body, "data.request"
        )
        physical, _target = gd.resolve_target_selector(
            self, client, parsed.target, admin=client.is_admin
        )
        _set_audit_context(request, target=physical)
        service = self._data_access()
        record = service.create_request(
            client=client.client_id,
            target=physical,
            path=parsed.path,
            access=parsed.access,
            reason=parsed.reason,
            label=parsed.label,
            request_id=parsed.request_id,
            requested_selector=parsed.target,
        )
        projection = service.request_projection(record)
        projection = gd.project_request_view(
            self,
            client,
            projection,
            record,
            admin=client.is_admin,
        )
        _set_audit_context(
            request,
            request_id=record.request_id,
            handle=record.resource_id,
            grant_id=record.grant_id,
            requested_access=record.requested_access,
            decision=record.state,
        )
        self._audit_success(request)
        return _bounded_json_response(
            projection, correlation_id=request.get("correlation_id")
        )

    async def h_data_requests_list(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        self._begin_audit(request, client, None, "data-requests")
        parsed = gd.parse_query_model(
            request,
            DataRequestsListRequest,
            {
                "status",
                "target",
                "for_client",
                "client_regex",
                "path",
                "path_regex",
                "approved_by",
                "cursor",
                "limit",
            },
            "data.requests",
        )
        self._require_data_list_scope(client, parsed)
        target_filter = None
        selector_hint = None
        if parsed.target is not None:
            physical, _target = gd.resolve_target_selector(
                self, client, parsed.target, admin=client.is_admin
            )
            target_filter = physical
            if parsed.target != physical:
                selector_hint = parsed.target
        result = self._data_access().list_requests(
            caller=client.client_id,
            admin=client.is_admin,
            status=parsed.status,
            target=target_filter,
            for_client=parsed.for_client,
            client_regex=parsed.client_regex,
            path=parsed.path,
            path_regex=parsed.path_regex,
            approved_by=parsed.approved_by,
            cursor=parsed.cursor,
            limit=parsed.limit,
        )
        items = []
        for item in result.get("items", ()):
            if not isinstance(item, dict):
                continue
            projected = self._project_data_item_target(
                client,
                dict(item),
                selector_hint=selector_hint or item.get("requested_selector"),
            )
            if client.is_admin and isinstance(item.get("target"), str):
                projected["physical_target"] = item.get("target")
            items.append(projected)
        self._audit_success(request)
        return _bounded_json_response(
            {"items": items, "next_cursor": result.get("next_cursor")},
            correlation_id=request.get("correlation_id"),
        )

    async def h_data_request_get(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        request_id = request.match_info["id"]
        self._begin_audit(request, client, None, "data-request-detail")
        service = self._data_access()
        record = service.get_request(
            request_id, caller=client.client_id, admin=client.is_admin
        )
        projection = service.request_projection(record)
        projection = gd.project_request_view(
            self, client, projection, record, admin=client.is_admin
        )
        _set_audit_context(
            request,
            request_id=record.request_id,
            grant_id=record.grant_id,
            handle=record.resource_id,
            decision=record.state,
        )
        self._audit_success(request)
        return _bounded_json_response(
            projection, correlation_id=request.get("correlation_id")
        )

    async def h_data_request_cancel(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        request_id = request.match_info["id"]
        self._begin_audit(request, client, None, "data-request-cancel")
        body = await _read_closed_json(request)
        parsed = _parse_gateway_body(
            DataDenyRequest, body, "data.request.cancel"
        )
        service = self._data_access()
        async with self._data_request_decision_lock(request_id):
            record = service.cancel_request(
                request_id,
                caller=client.client_id,
                admin=client.is_admin,
                reason=parsed.reason,
            )
        projection = service.request_projection(record)
        projection = gd.project_request_view(
            self, client, projection, record, admin=client.is_admin
        )
        _set_audit_context(
            request,
            request_id=record.request_id,
            decision=record.state,
            reason=parsed.reason,
        )
        self._audit_success(request)
        return _bounded_json_response(
            projection, correlation_id=request.get("correlation_id")
        )

    async def h_data_request_approve(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        gd.require_data_admin(client)
        request_id = request.match_info["id"]
        self._begin_audit(request, client, None, "data-approve")
        body = await _read_closed_json(request)
        parsed = _parse_gateway_body(
            DataApproveRequest, body, "data.request.approve"
        )
        service = self._data_access()
        async with self._data_request_decision_lock(request_id):
            record = service.get_request(
                request_id, caller=client.client_id, admin=True
            )
            target_name = record.target
            _set_audit_context(request, target=target_name)
            target = self.config.targets.get(target_name)
            if target is None:
                raise DataAccessError(
                    "data_capability_missing",
                    "target is no longer configured",
                    409,
                )
            gd.require_data_capable_target(self, target)
            if record.state != "pending":
                retry_path = parsed.path
                if (
                    record.state == "approved"
                    and retry_path is not None
                    and retry_path != record.approved_path
                ):
                    # Resolve an explicit retry override over the route exactly
                    # like a pending approval so a symlink alias of the approved
                    # directory compares equal while a different target conflicts.
                    retry_path, _ = await gd.probe_source_directory(
                        self, target_name, retry_path
                    )
                approved = service.approve_request(
                    record.request_id,
                    actor=client.client_id,
                    access=parsed.access,
                    path=retry_path,
                    mount_at=parsed.mount_at,
                    label=parsed.label,
                    reason=parsed.reason,
                )
                projection = service.request_projection(approved)
                projection = gd.project_request_view(
                    self, client, projection, approved, admin=True
                )
                self._audit_success(request)
                return _bounded_json_response(
                    projection, correlation_id=request.get("correlation_id")
                )
            raw_source = (
                parsed.path if parsed.path is not None else record.requested_path
            )
            effective_access = (
                parsed.access
                if parsed.access is not None
                else record.requested_access
            )

            def _pre_create(candidate: str, account_home: str | None) -> None:
                destination_candidate = (
                    parsed.mount_at if parsed.mount_at is not None else candidate
                )
                gd.validate_destination_for_target(
                    self, target, destination_candidate, source=candidate
                )
                service.preflight_approve_request(
                    record.request_id,
                    access=parsed.access,
                    path=candidate,
                    mount_at=parsed.mount_at,
                    label=parsed.label,
                    reason=parsed.reason,
                    protected_paths=gd.target_protected_source_paths(
                        self, target
                    ),
                    other_binds=gd.other_binds_for_target_approval(
                        self, target, account_home=account_home
                    ),
                )

            canonical, metadata = await gd.probe_source_directory(
                self,
                target_name,
                raw_source,
                access=effective_access,
                create_missing=True,
                pre_create=_pre_create,
            )
            destination_candidate = (
                parsed.mount_at if parsed.mount_at is not None else canonical
            )
            gd.validate_destination_for_target(
                self, target, destination_candidate, source=canonical
            )
            try:
                approved = service.approve_request(
                    record.request_id,
                    actor=client.client_id,
                    access=parsed.access,
                    path=canonical,
                    mount_at=parsed.mount_at,
                    label=parsed.label,
                    reason=parsed.reason,
                    source_metadata=metadata,
                    protected_paths=gd.target_protected_source_paths(
                        self, target
                    ),
                    other_binds=gd.other_binds_for_target_approval(
                        self,
                        target,
                        account_home=metadata.get("route_account_home"),
                    ),
                )
            except DataAccessError as exc:
                raise gd.suggest_mount_conflict(exc, destination_candidate) from None
            projection = service.request_projection(approved)
            projection = gd.project_request_view(
                self, client, projection, approved, admin=True
            )
            elevated = (
                approved.requested_access == "ro"
                and approved.approved_access == "rw"
            )
            _set_audit_context(
                request,
                request_id=approved.request_id,
                handle=approved.resource_id,
                grant_id=approved.grant_id,
                requested_access=approved.requested_access,
                approved_access=approved.approved_access,
                decision=approved.state,
                reason=parsed.reason,
            )
            if elevated:
                _set_audit_context(request, elevation=True)
            self._audit_success(
                request,
                request_id=approved.request_id,
                grant_id=approved.grant_id,
                resource_id=approved.resource_id,
                requested_access=approved.requested_access,
                approved_access=approved.approved_access,
                decision="approved",
                elevation=elevated,
            )
            return _bounded_json_response(
                projection, correlation_id=request.get("correlation_id")
            )

    async def h_data_request_deny(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        gd.require_data_admin(client)
        request_id = request.match_info["id"]
        self._begin_audit(request, client, None, "data-deny")
        body = await _read_closed_json(request)
        parsed = _parse_gateway_body(DataDenyRequest, body, "data.request.deny")
        service = self._data_access()
        async with self._data_request_decision_lock(request_id):
            record = service.deny_request(
                request_id,
                actor=client.client_id,
                reason=parsed.reason,
                caller=client.client_id,
                admin=client.is_admin,
            )
        projection = service.request_projection(record)
        projection = gd.project_request_view(
            self, client, projection, record, admin=True
        )
        _set_audit_context(
            request,
            request_id=record.request_id,
            decision=record.state,
            reason=parsed.reason,
        )
        self._audit_success(request)
        return _bounded_json_response(
            projection, correlation_id=request.get("correlation_id")
        )

    async def h_data_resources_list(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        self._begin_audit(request, client, None, "data-resources")
        parsed = gd.parse_query_model(
            request,
            DataListRequest,
            {"target", "path", "cursor", "limit"},
            "data.resources",
        )
        physical, _target = gd.resolve_target_selector(
            self, client, parsed.target, admin=client.is_admin
        )
        selector_hint = parsed.target if parsed.target != physical else None
        result = self._data_access().list_resources(
            client=client.client_id,
            target=physical,
            path=parsed.path,
            cursor=parsed.cursor,
            limit=parsed.limit,
        )
        raw_items = [
            item
            for item in result.get("items", ())
            if isinstance(item, dict)
        ]
        probe_requests: list[dict[str, Any]] = []
        for item in raw_items:
            item_target = item.get("target")
            native_path = item.get("native_path")
            handle = item.get("handle")
            access = item.get("access")
            if (
                isinstance(item_target, str)
                and isinstance(native_path, str)
                and isinstance(handle, str)
            ):
                probe_requests.append(
                    {
                        "key": handle,
                        "handle": handle,
                        "native_path": native_path,
                        "access": access if access in ("ro", "rw") else "ro",
                    }
                )
        probe_target = (
            raw_items[0].get("target")
            if raw_items and isinstance(raw_items[0].get("target"), str)
            else physical
        )
        outcomes = await gd.probe_grant_sources_for_response(
            self,
            probe_target,
            probe_requests,
            actor=client.client_id,
            budget_seconds=gd.DATA_REQUEST_PROBE_BUDGET_SECONDS,
        )
        items = []
        for item in raw_items:
            projected = dict(item)
            handle = item.get("handle")
            outcome = outcomes.get(handle) if isinstance(handle, str) else None
            if outcome is not None:
                projected["availability"] = outcome["availability"]
                metadata = outcome.get("metadata")
                if isinstance(metadata, dict):
                    if metadata.get("verified_at") is not None:
                        projected["verified_at"] = metadata.get("verified_at")
                    if metadata.get("auto_created_at") is not None:
                        projected["auto_created"] = True
                        projected["auto_created_at"] = metadata.get(
                            "auto_created_at"
                        )
                if outcome.get("availability_code"):
                    projected["availability_code"] = outcome[
                        "availability_code"
                    ]
            projected = self._project_data_item_target(
                client, projected, selector_hint=selector_hint
            )
            if client.is_admin and isinstance(item.get("target"), str):
                projected["physical_target"] = item.get("target")
            items.append(projected)
        self._audit_success(request)
        return _bounded_json_response(
            {"items": items, "next_cursor": result.get("next_cursor")},
            correlation_id=request.get("correlation_id"),
        )

    async def h_data_resolve(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        self._begin_audit(request, client, None, "data-resolve")
        body = await _read_closed_json(request)
        parsed = _parse_gateway_body(DataResolveRequest, body, "data.resolve")
        physical, _target = gd.resolve_target_selector(
            self, client, parsed.target, admin=client.is_admin
        )
        result = dict(
            self._data_access().resolve(
                client=client.client_id,
                target=physical,
                path=parsed.path,
                access=parsed.access,
            )
        )
        if result.get("matched") is True:
            handle = result.get("handle")
            native_path = result.get("native_path")
            access = result.get("access")
            if isinstance(handle, str) and isinstance(native_path, str):
                resolved_access = (
                    access if access in ("ro", "rw") else parsed.access
                )
                outcomes = await gd.probe_grant_sources_for_response(
                    self,
                    physical,
                    [
                        {
                            "key": handle,
                            "handle": handle,
                            "native_path": native_path,
                            "access": resolved_access,
                        }
                    ],
                    actor=client.client_id,
                    budget_seconds=gd.DATA_REQUEST_PROBE_BUDGET_SECONDS,
                )
                outcome = outcomes.get(handle)
                if outcome is not None:
                    result["availability"] = outcome["availability"]
                    metadata = outcome.get("metadata")
                    if isinstance(metadata, dict):
                        if metadata.get("verified_at") is not None:
                            result["verified_at"] = metadata.get(
                                "verified_at"
                            )
                        if metadata.get("auto_created_at") is not None:
                            result["auto_created"] = True
                            result["auto_created_at"] = metadata.get(
                                "auto_created_at"
                            )
                    if outcome.get("availability_code"):
                        result["availability_code"] = outcome[
                            "availability_code"
                        ]
        result["target"] = gd.project_target_selector(
            self, client, physical, admin=client.is_admin
        )
        if client.is_admin:
            result["physical_target"] = physical
        self._audit_success(request)
        return _bounded_json_response(
            result, correlation_id=request.get("correlation_id")
        )

    async def h_data_grants_list(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        self._begin_audit(request, client, None, "data-grants")
        parsed = gd.parse_query_model(
            request,
            DataGrantListRequest,
            {
                "status",
                "target",
                "for_client",
                "client_regex",
                "path",
                "path_regex",
                "approved_by",
                "cursor",
                "limit",
            },
            "data.grants",
        )
        self._require_data_list_scope(client, parsed)
        target_filter = None
        selector_hint = None
        if parsed.target is not None:
            physical, _target = gd.resolve_target_selector(
                self, client, parsed.target, admin=client.is_admin
            )
            target_filter = physical
            if parsed.target != physical:
                selector_hint = parsed.target
        result = self._data_access().list_grants(
            caller=client.client_id,
            admin=client.is_admin,
            status=parsed.status,
            target=target_filter,
            for_client=parsed.for_client,
            client_regex=parsed.client_regex,
            path=parsed.path,
            path_regex=parsed.path_regex,
            approved_by=parsed.approved_by,
            cursor=parsed.cursor,
            limit=parsed.limit,
        )
        items = []
        for item in result.get("items", ()):
            if not isinstance(item, dict):
                continue
            projected = self._project_data_item_target(
                client, dict(item), selector_hint=selector_hint
            )
            if client.is_admin and isinstance(item.get("target"), str):
                projected["physical_target"] = item.get("target")
            items.append(projected)
        self._audit_success(request)
        return _bounded_json_response(
            {"items": items, "next_cursor": result.get("next_cursor")},
            correlation_id=request.get("correlation_id"),
        )

    async def h_data_grants_create(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        gd.require_data_admin(client)
        self._begin_audit(request, client, None, "data-grant")
        body = await _read_closed_json(request)
        parsed = _parse_gateway_body(
            DataGrantCreateRequest, body, "data.grant.create"
        )
        physical, target = gd.resolve_target_selector(
            self, client, parsed.target, admin=True
        )
        _set_audit_context(request, target=physical)
        canonical, metadata = await gd.probe_source_directory(
            self, physical, parsed.path, access=parsed.access
        )
        destination_candidate = (
            parsed.mount_at if parsed.mount_at is not None else canonical
        )
        gd.validate_destination_for_target(
            self, target, destination_candidate, source=canonical
        )
        service = self._data_access()
        try:
            grant = service.create_grant(
                actor=client.client_id,
                target=physical,
                path=canonical,
                client=parsed.for_client,
                access=parsed.access,
                mount_at=parsed.mount_at,
                label=parsed.label,
                reason=parsed.reason,
                source_metadata=metadata,
                protected_paths=gd.target_protected_source_paths(
                    self, target
                ),
                other_binds=gd.other_binds_for_target_approval(
                    self,
                    target,
                    account_home=metadata.get("route_account_home"),
                ),
            )
        except DataAccessError as exc:
            raise gd.suggest_mount_conflict(exc, destination_candidate) from None
        projection = service.grant_projection(grant)
        projection = self._project_data_item_target(
            client, projection, selector_hint=parsed.target
        )
        _set_audit_context(
            request,
            grant_id=grant.grant_id,
            handle=grant.resource_id,
            revision=grant.revision,
            resource_revision=grant.resource_revision,
            approved_access=grant.access,
            decision="granted",
            reason=parsed.reason,
        )
        self._audit_success(
            request,
            grant_id=grant.grant_id,
            resource_id=grant.resource_id,
            revision=grant.revision,
            resource_revision=grant.resource_revision,
            access=grant.access,
            decision="granted",
        )
        return _bounded_json_response(
            projection, correlation_id=request.get("correlation_id")
        )

    async def h_data_grant_revoke(self, request: web.Request) -> web.Response:
        client = self._auth(request)
        grant_id = request.match_info["id"]
        self._begin_audit(request, client, None, "data-revoke")
        body = await _read_closed_json(request)
        parsed = _parse_gateway_body(
            DataRevokeRequest, body, "data.grant.revoke"
        )
        service = self._data_access()
        grant = service.revoke_grant(
            grant_id,
            actor=client.client_id,
            caller=client.client_id,
            admin=client.is_admin,
            reason=parsed.reason,
        )
        projection = service.grant_projection(grant)
        projection = self._project_data_item_target(client, projection)
        affected, shared_jobs = gd.revoked_job_effects(self, grant)
        closed_sessions = 0
        if shared_jobs:
            closed_sessions = await gd.close_revoked_shared_sessions(
                self, grant.client, shared_jobs
            )
        notice = (
            "Revocation blocks new submissions and pre-activation startup; "
            "already-mounted private jobs keep their mounts until they end or "
            "are cancelled, and running processes in a shared container may "
            "retain access until the shared container stops."
        )
        response = {
            "grant": projection,
            "affected": affected,
            "notice": notice,
            "closed_shared_sessions": closed_sessions,
        }
        _set_audit_context(
            request,
            target=grant.target if hasattr(grant, "target") else None,
            grant_id=grant.grant_id,
            handle=grant.resource_id,
            revision=grant.revision,
            resource_revision=grant.resource_revision,
            decision="revoked",
            reason=parsed.reason,
        )
        self._audit_success(
            request,
            grant_id=grant.grant_id,
            resource_id=grant.resource_id,
            revision=grant.revision,
            resource_revision=grant.resource_revision,
            decision="revoked",
            affected=affected,
            closed_shared_sessions=closed_sessions,
        )
        return _bounded_json_response(
            response, correlation_id=request.get("correlation_id")
        )

    async def h_health(self, request: web.Request) -> web.Response:
        return web.json_response({"status": "ok", "version": __version__})

    # -- aiohttp app -------------------------------------------------------
    def create_app(self) -> web.Application:
        app = web.Application(client_max_size=self.config.server.max_body_bytes)
        app.middlewares.append(_error_middleware)

        @web.middleware
        async def _operation_client_middleware(request, handler):
            token = self._operation_client.set(None)
            try:
                return await handler(request)
            finally:
                self._operation_client.reset(token)

        app.middlewares.append(_operation_client_middleware)
        router = app.router
        router.add_get("/v1/health", self.h_health)
        router.add_get("/v1/targets", self.h_list_targets)
        router.add_get("/v1/targets/{target}", self.h_get_target)
        router.add_post("/v1/targets/{target}/open", self.h_target_open)
        router.add_post("/v1/targets/{target}/shared", self.h_target_shared)
        router.add_post("/v1/targets/{target}/sbatch", self.h_target_sbatch)
        router.add_post("/v1/targets/{target}/connect", self.h_connect)
        router.add_post("/v1/targets/{target}/refresh", self.h_refresh)
        router.add_post("/v1/targets/{target}/preview", self.h_preview)
        router.add_post("/v1/targets/{target}/stop", self.h_stop)
        router.add_post("/v1/targets/{target}/enable", self.h_enable)
        router.add_post("/v1/targets/{target}/disable", self.h_disable)
        router.add_get(
            "/v1/targets/{target}/slurm-capabilities",
            self.h_slurm_capabilities,
        )
        router.add_post("/v1/targets/{target}/slurm", self.h_slurm)
        router.add_post(
            "/v1/targets/{target}/sbatch-test", self.h_sbatch_test
        )
        router.add_post("/v1/targets/{target}/drafts", self.h_draft_create)
        router.add_get(
            "/v1/targets/{target}/drafts/{draft_id}", self.h_draft_get
        )
        router.add_post(
            "/v1/targets/{target}/drafts/{draft_id}/revoke",
            self.h_draft_revoke,
        )
        router.add_post(
            "/v1/targets/{target}/drafts/{draft_id}/confirm",
            self.h_draft_confirm,
        )
        router.add_post(
            "/v1/targets/{target}/drafts/{draft_id}/export",
            self.h_draft_export,
        )
        router.add_post(
            "/v1/targets/{target}/drafts/{draft_id}/installer-preview",
            self.h_draft_installer_preview,
        )
        router.add_post(
            "/v1/targets/{target}/drafts/{draft_id}/installer-apply",
            self.h_draft_installer_apply,
        )
        router.add_get("/v1/jobs", self.h_list_jobs)
        router.add_get("/v1/jobs/{job_id}", self.h_get_job)
        router.add_post("/v1/jobs/{job_id}/cancel", self.h_cancel_job)
        router.add_post("/v1/jobs/{job_id}/detach", self.h_detach_job)
        router.add_post("/v1/jobs/{job_id}/release", self.h_release_job)
        router.add_post("/v1/jobs/{job_id}/diagnose", self.h_diagnose)
        router.add_get("/v1/jobs/{job_id}/logs", self.h_job_logs)
        router.add_get("/v1/jobs/{job_id}/artifacts", self.h_job_artifacts)
        router.add_get(
            "/v1/jobs/{job_id}/artifacts/read",
            self.h_job_artifact_read,
        )
        router.add_post("/v1/data/requests", self.h_data_request_create)
        router.add_get("/v1/data/requests", self.h_data_requests_list)
        router.add_get(
            "/v1/data/requests/{id}", self.h_data_request_get
        )
        router.add_post(
            "/v1/data/requests/{id}/cancel", self.h_data_request_cancel
        )
        router.add_post(
            "/v1/data/requests/{id}/approve", self.h_data_request_approve
        )
        router.add_post(
            "/v1/data/requests/{id}/deny", self.h_data_request_deny
        )
        router.add_get("/v1/data/resources", self.h_data_resources_list)
        router.add_post("/v1/data/resolve", self.h_data_resolve)
        router.add_get("/v1/data/grants", self.h_data_grants_list)
        router.add_post("/v1/data/grants", self.h_data_grants_create)
        router.add_post(
            "/v1/data/grants/{id}/revoke", self.h_data_grant_revoke
        )
        router.add_post("/v1/exec", self.h_exec)
        router.add_post("/v1/sessions", self.h_session_create)
        router.add_get("/v1/sessions", self.h_session_list)
        router.add_get("/v1/sessions/{session}", self.h_session_get)
        router.add_delete("/v1/sessions/{session}", self.h_session_delete)
        router.add_post("/v1/sessions/{session}/write", self.h_session_write)
        router.add_post("/v1/sessions/{session}/read", self.h_session_read)
        router.add_post("/v1/sessions/{session}/resize", self.h_session_resize)
        router.add_post("/v1/reload", self.h_reload)
        router.add_get("/v1/clients", self.h_list_clients)
        router.add_get("/v1/clients/{client}", self.h_get_client)
        router.add_get("/v1/clients/{client}/sessions", self.h_client_sessions)
        router.add_delete("/v1/clients/{client}/sessions", self.h_client_sessions_close)
        router.add_post("/v1/clients/{client}/revoke", self.h_client_revoke)
        router.add_post("/v1/enroll", self.h_enroll_create)
        router.add_get("/v1/enroll/{request}", self.h_enroll_poll)
        router.add_get("/v1/enroll-requests", self.h_enroll_list)
        router.add_post("/v1/enroll-requests/{request}/approve", self.h_enroll_approve)
        router.add_post("/v1/enroll-requests/{request}/deny", self.h_enroll_deny)
        router.add_get("/v1/files/stat", self.h_file_stat)
        router.add_get("/v1/files/list", self.h_file_list)
        router.add_get("/v1/files/read", self.h_file_read)
        router.add_put("/v1/files/write", self.h_file_write)
        router.add_put("/v1/files/upload", self.h_file_upload)
        router.add_put("/v1/files/upload-tar", self.h_file_upload_tar)
        router.add_post("/v1/files/mkdir", self.h_file_mkdir)
        router.add_post("/v1/files/remove", self.h_file_remove)
        router.add_post("/v1/files/rename", self.h_file_rename)
        router.add_post("/v1/files/chmod", self.h_file_chmod)
        app.on_startup.append(self._on_startup)
        app.on_cleanup.append(self._on_cleanup)
        return app

    async def _on_startup(self, app: web.Application) -> None:
        await self.start()

    async def _on_cleanup(self, app: web.Application) -> None:
        await self.stop()

    # -- interactive console ----------------------------------------------
    async def run_console(self) -> None:
        self._interactive = True
        banner = (
            "computeMCP-gateway console. Type 'help' for commands.\n"
            "Targets with interactive_auth will prompt for password/OTP here."
        )
        if self.config.server.allow_enrollment:
            banner += (
                "\nEnrollment is enabled: list requests with 'enrollments' and "
                "approve them with 'computeMCP-gatewayctl approve <id> "
                "--access-target <target>'."
            )
        print(banner)
        try:
            while True:
                try:
                    line = await self._read_console_line()
                except (EOFError, KeyboardInterrupt):
                    print()
                    break
                line = line.strip()
                if not line:
                    continue
                try:
                    if not await self._console_command(line):
                        break
                except Exception as exc:  # noqa: BLE001
                    print(f"error: {exc}")
        finally:
            self._interactive = False

    async def _console_blocking(
        self,
        func: Callable[..., Any],
        *args: Any,
        thread_name: str,
        cancel: Callable[[], None] | None = None,
    ) -> Any:
        """Run a blocking callable on an abandonable daemon worker thread.

        A blocked call in a default-executor worker keeps ``asyncio.run``'s
        executor shutdown waiting until the call returns.  A daemon worker
        thread hands its result back to the event loop and can be abandoned
        when the awaiting task is cancelled.  Callers whose worker owns external
        resources pass ``cancel`` so the resource is released before
        cancellation propagates and the process can exit.
        """
        loop = asyncio.get_running_loop()
        future: asyncio.Future[Any] = loop.create_future()

        def _deliver(result: Any, error: BaseException | None) -> None:
            if future.done():
                return
            if error is not None:
                future.set_exception(error)
            else:
                future.set_result(result)

        def _worker() -> None:
            try:
                value = func(*args)
            except BaseException as exc:  # noqa: BLE001
                result, error = None, exc
            else:
                result, error = value, None
            with contextlib.suppress(RuntimeError):
                loop.call_soon_threadsafe(_deliver, result, error)

        threading.Thread(
            target=_worker,
            name=thread_name,
            daemon=True,
        ).start()
        try:
            return await future
        except asyncio.CancelledError:
            if cancel is not None:
                cancel()
            raise

    async def _console_factor_prompt(self) -> str:
        cancellation = FactorPromptCancellation()

        def _prompt() -> str:
            with prompt_cancellation(cancellation):
                return prompt_factor()

        return await self._console_blocking(
            _prompt,
            thread_name="computeMCP-console-2fa",
            cancel=cancellation.cancel,
        )

    async def _read_console_line(self) -> str:
        """Read one console line without occupying the default executor."""
        return await self._console_blocking(
            input, "gateway> ", thread_name="computeMCP-console-input"
        )

    @staticmethod
    def _parse_2fa_flag(args: list[str]) -> tuple[bool, list[str]]:
        """Split a value-less ``--2fa`` flag out of console args."""
        use_2fa = False
        rest: list[str] = []
        for token in args:
            if token == "--2fa":
                use_2fa = True
            else:
                rest.append(token)
        return use_2fa, rest

    async def _console_command(self, line: str) -> bool:
        parts = line.split()
        cmd, args = parts[0], parts[1:]
        if cmd in ("quit", "exit"):
            return False
        if cmd == "help":
            print(
                "targets | status [target] | connect [--2fa] <t> | "
                "open [--2fa] <t> | refresh <t> | shared <t> | sbatch <t> | "
                "reconnect <t> | stop <t> | "
                "connect-all | stop-all | reload |\n"
                "clients | client <name> | client-refresh <name> | "
                "client-connect <name> | client-stop <name> | client-kill <name> |\n"
                "sessions [target] | close-session <id> |\n"
                "enrollments | approve [<id>] | deny <id> | quit"
            )
        elif cmd == "targets":
            for name in self.config.targets:
                print(name)
        elif cmd == "status":
            if args:
                print(self.public_status(args[0]))
            else:
                self._print_status_table()
        elif cmd == "connect":
            use_2fa, rest = self._parse_2fa_flag(list(args))
            if len(rest) != 1:
                print("usage: connect <target> [--2fa]")
                return True
            factor = None
            if use_2fa:
                try:
                    factor = await self._console_factor_prompt()
                except FactorPromptError as exc:
                    print(f"error: {exc}")
                    return True
            print(await self.connect_target(rest[0], factor=factor))
        elif cmd == "refresh":
            if len(args) != 1 or args[0].startswith("--"):
                print("usage: refresh <target>")
                return True
            print(await self.refresh_target(args[0]))
        elif cmd == "open":
            use_2fa, rest = self._parse_2fa_flag(list(args))
            if len(rest) != 1:
                print("usage: open <target> [--2fa]")
                return True
            factor = None
            if use_2fa:
                try:
                    factor = await self._console_factor_prompt()
                except FactorPromptError as exc:
                    print(f"error: {exc}")
                    return True
            print(await self.open_target(rest[0], factor=factor))
        elif cmd == "shared":
            if len(args) != 1 or args[0].startswith("--"):
                print("usage: shared <target>")
                return True
            print(await self.target_shared(args[0], self._operator_client()))
        elif cmd == "sbatch":
            if len(args) != 1 or args[0].startswith("--"):
                print("usage: sbatch <target>")
                return True
            print(await self.target_sbatch(args[0], self._operator_client()))
        elif cmd == "jobs":
            target = args[0] if args else None
            for job in self.list_jobs(self._operator_client(), target):
                print(
                    f"{job['job_id']}  {job['kind']}  {job['target']}  "
                    f"{job['state']}  slurm={job['slurm_job_id'] or '-'}"
                )
        elif cmd in ("job", "job-cancel"):
            if len(args) != 1:
                print(f"usage: {cmd} <job-id>")
                return True
            if cmd == "job":
                operator = self._operator_client()
                print(
                    self._job_public(
                        self._authorized_job(operator, args[0]),
                        client=operator,
                    )
                )
            else:
                print(await self.cancel_job(self._operator_client(), args[0]))
        elif cmd in ("reconnect", "stop"):
            if len(args) != 1:
                print(f"usage: {cmd} <target>")
                return True
            if cmd == "reconnect":
                # Refresh only the existing live connection; no new login.
                print(await self.refresh_target(args[0]))
            else:
                print(await self.stop_target(args[0]))
        elif cmd == "connect-all":
            for name in self.config.targets:
                with contextlib.suppress(Exception):
                    print(name, (await self.connect_target(name))["state"])
        elif cmd == "stop-all":
            for name in list(self.runtimes):
                with contextlib.suppress(Exception):
                    await self.stop_target(name)
            print("all stopped")
        elif cmd == "reload":
            print(await self.reload())
        elif cmd == "clients":
            self._print_clients_table()
        elif cmd == "client":
            if not args:
                print("usage: client <name>")
                return True
            self._print_client(args[0])
        elif cmd in ("client-refresh", "client-connect", "client-stop"):
            await self._client_target_action(cmd, args)
        elif cmd == "enrollments":
            self._print_enrollments()
        elif cmd == "approve":
            from .control import _suggested_approve_commands

            request_id = args[0] if args else "<request-id>"
            targets: tuple[str, ...] | None = None
            if args:
                try:
                    pending = self.enrollments.get_by_id(args[0])
                except EnrollmentError:
                    pending = None
                if pending is not None:
                    targets = pending.targets
            shorthand, explicit = _suggested_approve_commands(
                request_id, targets
            )
            print(
                "approval requires an access tree; run "
                f"{shorthand} "
                "(the console does not grant access itself)"
            )
            print(
                "  or with explicit default limits: " + explicit
            )
        elif cmd == "deny":
            if not args:
                print(f"usage: {cmd} <request-id>")
                return True
            await self._console_enrollment(cmd, args[0])
        elif cmd == "client-kill":
            if not args:
                print("usage: client-kill <client>")
                return True
            closed = await self.sessions.close_all_for_client(args[0], reason="console")
            print(f"closed {closed} session(s) for client {args[0]}")
        elif cmd == "sessions":
            target = args[0] if args else None
            for s in self.sessions.list_all(target):
                print(
                    f"{s['session_id']}  client={s['client']}  target={s['target']}  "
                    f"age={s['age']}  idle={s['idle']}  {s['connection']}"
                )
        elif cmd == "close-session":
            if not args:
                print("usage: close-session <session-id>")
                return True
            await self.sessions.close(args[0], owner=None, reason="console")
            print(f"closed {args[0]}")
        else:
            print(f"unknown command: {cmd}")
        return True

    def _client_targets(self, cfg) -> list[str]:
        if cfg.allow_all or cfg.admin:
            return list(self.config.targets)
        return list(cfg.targets)

    def _print_clients_table(self) -> None:
        print(f"{'CLIENT':<18}{'LABEL':<22}{'TARGETS':<40}{'SESSIONS'}")
        for cfg in self.config.clients.values():
            targets = "*" if cfg.allow_all else ",".join(self._client_targets(cfg))
            print(
                f"{cfg.client_id:<18}{(cfg.label or '-'):<22}{targets:<40}"
                f"{self.sessions.count_for_client(cfg.client_id)}"
            )

    def _print_client(self, name: str) -> None:
        cfg = self.config.clients.get(name)
        if cfg is None:
            print(f"unknown client: {name}")
            return
        digest = cfg.token_sha256.split(":", 1)[-1]
        print(f"client:      {cfg.client_id}")
        print(f"label:       {cfg.label or '-'}")
        print(f"token fp:    sha256:{digest[:12]}")
        print(f"allow_all:   {cfg.allow_all}")
        print(f"admin:       {bool(cfg.admin)}")
        print(f"targets:     {', '.join(self._client_targets(cfg)) or '-'}")
        print(f"sessions:    {self.sessions.count_for_client(name)}")
        for s in self.sessions.list(client_id=name):
            print(
                f"  {s['session_id']}  target={s['target']}  idle={s['idle']}  "
                f"{s['connection']}"
            )

    def _print_enrollments(self) -> None:
        from .control import _suggested_approve_commands

        pending = self.enrollments.list_pending()
        if not pending:
            print("no pending enrollment requests")
            return
        print(f"{'REQUEST':<14}{'STATUS':<10}{'CLIENT':<22}{'TARGETS':<28}SOURCE")
        for r in pending:
            print(
                f"{r.request_id:<14}{r.status:<10}{r.client_id:<22}"
                f"{','.join(r.targets) or '-':<28}{r.source or '-'}"
            )
        for r in pending:
            if r.status == PENDING:
                for command in _suggested_approve_commands(
                    r.request_id, r.targets
                ):
                    print("approve: " + command)

    async def _console_enrollment(self, action: str, request_id: str) -> None:
        try:
            if action != "deny":
                print("only deny is available in the console")
                return
            pending = await self.deny_enrollment(request_id)
            print(f"denied {pending.request_id}")
        except (ConfigError, EnrollmentError) as exc:
            print(f"error: {exc}")

    async def _client_target_action(self, cmd: str, args: list[str]) -> None:
        if not args:
            print(f"usage: {cmd} <client> [target]")
            return
        action, name = cmd[len("client-"):], args[0]
        cfg = self.config.clients.get(name)
        if cfg is None:
            print(f"unknown client: {name}")
            return
        allowed = set(self._client_targets(cfg))
        targets = [args[1]] if len(args) > 1 else sorted(allowed)
        for target in targets:
            if target not in allowed:
                print(f"client {name} has no access to {target}")
                continue
            if target not in self.config.targets:
                print(f"unknown target: {target}")
                continue
            try:
                if action == "refresh":
                    result = await self.refresh_target(target)
                elif action == "connect":
                    result = await self.connect_target(target)
                else:
                    result = await self.stop_target(target)
                print(f"{name}: {target} -> {result['state']}")
            except Exception as exc:  # noqa: BLE001
                print(f"{name}: {target} -> error: {exc}")

    def _print_status_table(self) -> None:
        print(
            f"{'TARGET':<15} {'STATE':<13} {'ROUTE':<13} {'LOCAL':<7} "
            f"{'SHARING':<10} {'NODE_INFO':<41} {'AGENT':<29} {'CLIENTS':<7} UPTIME"
        )
        now = datetime.now(timezone.utc)
        for name in self.config.targets:
            runtime = self.runtimes[name]
            uptime = "-"
            if runtime.connected_since:
                delta = now - runtime.connected_since
                uptime = str(delta).split(".")[0]
            node_info = "; ".join(self.config.targets[name].node_info or [])
            if len(node_info) > 40:
                node_info = node_info[:39] + "\u2026"
            agent = ", ".join(
                f"{a}@{m}" for a, m in self.config.targets[name].agent
            )
            if len(agent) > 28:
                agent = agent[:27] + "\u2026"
            state = runtime.state if self.config.targets[name].enabled else "suspended"
            print(
                f"{name:<15} {state:<13} "
                f"{runtime.active_route or '-':<13} "
                f"{runtime.local_port if runtime.local_port else '-':<7} "
                f"{self.config.targets[name].sharing:<10} "
                f"{node_info or '-':<41} "
                f"{agent or '-':<29} "
                f"{self.sessions.count_for_target(name):<7} {uptime}"
            )


def _decode(value) -> str:
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)


def _http_code_for(exc: web.HTTPException) -> str:
    status = int(exc.status or 500)
    if status == 400:
        return "invalid_request"
    if status == 401:
        return "unauthorized"
    if status == 403:
        return "operation_denied"
    if status == 404:
        return "not_found"
    if status == 409:
        return "conflict"
    if status == 413:
        return "request_too_large"
    if status == 429:
        return "rate_limited"
    if status == 503:
        return "unavailable"
    if status == 502:
        return "transport_error"
    return "error"


def _is_new_structured_route(request: web.Request) -> bool:
    """Whether *request* targets a new managed route with JSON error contract."""
    path = getattr(request, "path", "") or ""
    if not isinstance(path, str):
        return False
    if path.startswith("/v1/data/"):
        return True
    if path.startswith("/v1/clients/") and path.endswith("/revoke"):
        return True
    if path.startswith("/v1/targets/"):
        parts = path.strip("/").split("/")
        if len(parts) >= 4:
            suffix = parts[3]
            if suffix in (
                "preview",
                "sbatch",
                "shared",
                "open",
                "slurm",
                "slurm-capabilities",
                "sbatch-test",
                "drafts",
                "enable",
                "disable",
            ):
                return True
        # Explicit GET for a draft revision is a new route too.
        if len(parts) >= 5 and parts[3] == "drafts":
            return True
        return False
    if path.startswith("/v1/jobs/"):
        parts = path.strip("/").split("/")
        if len(parts) >= 4 and parts[3] in (
            "diagnose",
            "cancel",
            "detach",
            "release",
            "logs",
            "artifacts",
        ):
            return True
        if path.endswith("/artifacts/read"):
            return True
        try:
            wait = request.query.get("wait")
        except Exception:  # noqa: BLE001 - synthetic request
            wait = None
        return len(parts) >= 3 and wait is not None
    return False


@web.middleware
async def _error_middleware(request: web.Request, handler):
    correlation_id = _correlation_for(request)
    try:
        request["correlation_id"] = correlation_id
        request["_audited"] = False
        request["_audit_started_at"] = time.monotonic()
    except Exception:  # noqa: BLE001 - synthetic request in unit tests
        pass
    _seed_audit_context(request)

    def _audit_error(code: str, status: int, outcome: str | None = None) -> None:
        if _request_get(request, "_audited"):
            return
        resolved_outcome = outcome or _outcome_for_code(code, status)
        resolved_code = code
        if code not in ("rate_limited", "request_too_large"):
            remote_outcome, remote_code = _remote_error_audit(request)
            if remote_outcome is not None:
                resolved_outcome = remote_outcome
                resolved_code = remote_code or code
        _audit_request(
            request,
            outcome=resolved_outcome,
            code=resolved_code,
            http_status=status,
        )

    def _with_header(exc: web.HTTPException) -> web.HTTPException:
        try:
            exc.headers.setdefault(CORRELATION_HEADER, correlation_id)
        except Exception:  # noqa: BLE001 - header is best-effort
            pass
        return exc

    def _structured_http_error(exc: web.HTTPException) -> web.Response:
        status = int(exc.status or 500)
        code = _http_code_for(exc)
        if status == 401:
            code = "unauthorized"
        message = getattr(exc, "text", None) or getattr(exc, "reason", None) or code
        response = _structured_error(
            code=code,
            message=str(message),
            status=status,
            correlation_id=correlation_id,
            include_correlation_id=False,
        )
        try:
            for header, value in exc.headers.items():
                if header.lower() in ("content-type", "content-length"):
                    continue
                response.headers.setdefault(header, value)
        except Exception:  # noqa: BLE001 - header copy is best-effort
            pass
        response.headers.setdefault(CORRELATION_HEADER, correlation_id)
        _audit_error(code, status)
        return response

    try:
        response = await handler(request)
        if isinstance(response, web.StreamResponse):
            response.headers.setdefault(CORRELATION_HEADER, correlation_id)
        if not _request_get(request, "_audited") and isinstance(
            _request_get(request, "audit_context"), dict
        ):
            _audit_request(
                request,
                outcome="success",
                code="",
                http_status=getattr(response, "status", 200),
            )
        return response
    except DataAccessError as exc:
        response = _structured_error(
            code=exc.code,
            message=exc.message,
            status=int(exc.status),
            correlation_id=correlation_id,
        )
        _audit_error(exc.code, int(exc.status))
        return response
    except PolicyError as exc:
        status = _policy_status(exc.code)
        response = _structured_error(
            code=exc.code,
            message=exc.safe_message,
            status=status,
            correlation_id=correlation_id,
            retry_after=exc.retry_after,
            path=getattr(exc, "path", None),
            reason=getattr(exc, "reason", None),
        )
        _audit_error(exc.code, status)
        return response
    except jobcore.AdmissionDenied as exc:
        code = exc.code or "admission_denied"
        status = _policy_status(code)
        message = getattr(exc, "safe_message", None) or str(exc)
        response = _structured_error(
            code=code,
            message=message,
            status=status,
            correlation_id=correlation_id,
            retry_after=exc.retry_after,
        )
        _audit_error(code, status)
        return response
    except web.HTTPException as exc:
        if _is_new_structured_route(request):
            if _request_get(request, "_audited"):
                # A handler audited the attempt; still return the structured
                # error body instead of aiohttp's plain-text default.
                status = int(exc.status or 500)
                code = "unauthorized" if status == 401 else _http_code_for(exc)
                message = (
                    getattr(exc, "text", None)
                    or getattr(exc, "reason", None)
                    or code
                )
                response = _structured_error(
                    code=code,
                    message=str(message),
                    status=status,
                    correlation_id=correlation_id,
                    include_correlation_id=False,
                )
                try:
                    for header, value in exc.headers.items():
                        if header.lower() in ("content-type", "content-length"):
                            continue
                        response.headers.setdefault(header, value)
                except Exception:  # noqa: BLE001
                    pass
                response.headers.setdefault(CORRELATION_HEADER, correlation_id)
                return response
            return _structured_http_error(exc)
        if not _request_get(request, "_audited"):
            _audit_error(_http_code_for(exc), int(exc.status or 500))
        raise _with_header(exc)
    except AuthError as exc:
        if _is_new_structured_route(request):
            _audit_error("unauthorized", 401)
            response = _structured_error(
                code="unauthorized",
                message=str(exc),
                status=401,
                correlation_id=correlation_id,
                include_correlation_id=False,
            )
            response.headers.setdefault("WWW-Authenticate", "Bearer")
            return response
        _audit_error("unauthorized", 401)
        raise _with_header(web.HTTPUnauthorized(text=str(exc))) from exc
    except ForbiddenTarget:
        # Do not leak whether an unauthorized target exists.  Administrator
        # and target-access denials use the same structured new-interface error
        # body (`operation_denied`, 403) as every other policy denial.
        response = _structured_error(
            code="operation_denied",
            message="forbidden",
            status=403,
            correlation_id=correlation_id,
        )
        _audit_error("operation_denied", 403)
        return response
    except InteractiveAuthRequired as exc:
        _audit_error("unavailable", 503)
        raise _with_header(web.HTTPServiceUnavailable(text=str(exc))) from exc
    except (
        RemotePathNotFound,
        asyncssh.SFTPNoSuchFile,
        asyncssh.SFTPNoSuchPath,
    ):
        # A missing user-requested remote path is a bounded client error, not
        # an upstream transport failure; never echo the path or raw SFTP text.
        response = _structured_error(
            code="not_found",
            message=REMOTE_PATH_NOT_FOUND_MESSAGE,
            status=404,
            correlation_id=correlation_id,
        )
        _audit_error("not_found", 404)
        return response
    except (HostKeyError, SSHError, TunnelError) as exc:
        _audit_error("transport_error", 502)
        raise _with_header(web.HTTPBadGateway(text=str(exc))) from exc
    except MuxError as exc:
        # The helper rejected OPEN (for example a relay that does not answer).
        # Surface its text as an upstream failure instead of a generic 500.
        _audit_error("transport_error", 502)
        raise _with_header(web.HTTPBadGateway(text=str(exc))) from exc
    except asyncssh.Error as exc:
        # Defense in depth: an SSH failure that escapes a handler-specific
        # mapping must be an upstream failure (502), never a raw 500.
        _audit_error("transport_error", 502)
        raise _with_header(web.HTTPBadGateway(text=str(exc))) from exc
    except SessionNotFound:
        _audit_error("not_found", 404)
        raise _with_header(web.HTTPNotFound(text="unknown session")) from None
    except SessionLimitError as exc:
        _audit_error("rate_limited", 429)
        raise _with_header(web.HTTPTooManyRequests(text=str(exc))) from exc
    except SessionForbidden:
        _audit_error("operation_denied", 403)
        raise _with_header(web.HTTPForbidden(text="forbidden")) from None
    except SessionError as exc:
        _audit_error("invalid_request", 400)
        raise _with_header(web.HTTPBadRequest(text=str(exc))) from exc
    except JobAccessError:
        # One public answer for an unknown or foreign job id on any job-scoped
        # file/exec path; never distinguish the two.
        _audit_error("not_found", 404)
        raise _with_header(
            web.HTTPNotFound(text=JOB_ACCESS_DENIED_MESSAGE)
        ) from None
    except JobNotReady as exc:
        _audit_error("conflict", 409)
        raise _with_header(web.HTTPConflict(text=str(exc))) from exc
    except jobcore.QuotaExceeded as exc:
        _audit_error("quota_exceeded", 429)
        raise _with_header(web.HTTPTooManyRequests(text=str(exc))) from exc
    except (jobcore.JobNotFound, jobcore.InvalidJobId):
        # Foreign and unknown ids already collapse to the same 404 in the
        # handler; this is the defence-in-depth mapping.
        _audit_error("not_found", 404)
        raise _with_header(web.HTTPNotFound(text=JOB_NOT_FOUND_TEXT)) from None
    except jobcore.RequestIdConflict as exc:
        _audit_error("request_id_conflict", 409)
        raise _with_header(web.HTTPConflict(text=str(exc))) from exc
    except jobcore.SubmissionRejected as exc:
        _audit_error("submission_rejected", 502)
        raise _with_header(web.HTTPBadGateway(text=str(exc))) from exc
    except (jobcore.SubmissionUncertain, StalePolicy) as exc:
        status = 409 if isinstance(exc, StalePolicy) else 503
        code = exc.code if isinstance(exc, PolicyError) else "submission_uncertain"
        if isinstance(exc, PolicyError):
            response = _structured_error(
                code=code,
                message=exc.safe_message,
                status=status,
                correlation_id=correlation_id,
                retry_after=exc.retry_after,
            )
            _audit_error(code, status)
            return response
        if _is_new_structured_route(request):
            response = _structured_error(
                code=code,
                message=str(exc),
                status=503,
                correlation_id=correlation_id,
                include_correlation_id=False,
            )
            _audit_error(code, 503)
            return response
        _audit_error(code, 503)
        raise _with_header(web.HTTPServiceUnavailable(text=str(exc))) from exc
    except jobcore.JobError as exc:
        if _is_new_structured_route(request):
            response = _structured_error(
                code="invalid_request",
                message=str(exc),
                status=400,
                correlation_id=correlation_id,
                include_correlation_id=False,
            )
            _audit_error("invalid_request", 400)
            return response
        _audit_error("invalid_request", 400)
        raise _with_header(web.HTTPBadRequest(text=str(exc))) from exc
    except ConfigError as exc:
        if _is_new_structured_route(request):
            response = _structured_error(
                code="invalid_request",
                message=str(exc),
                status=400,
                correlation_id=correlation_id,
                include_correlation_id=False,
            )
            _audit_error("invalid_request", 400)
            return response
        _audit_error("invalid_request", 400)
        raise _with_header(web.HTTPBadRequest(text=str(exc))) from exc


# ---------------------------------------------------------------------------
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="computeMCP-gateway")
    parser.add_argument(
        "--config",
        type=Path,
        default=default_config_path(),
        help="gateway config.toml (default: "
        "~/.config/computeMCP-gateway/config.toml)",
    )
    parser.add_argument("--version", action="version", version=__version__)
    parser.add_argument(
        "--state-dir",
        type=Path,
        help="durable job state root (default: COMPUTEMCP_STATE_DIR or the "
        "gateway config directory's state/ subdirectory)",
    )
    parser.add_argument("--listen", help="override server.listen")
    parser.add_argument("--port", type=int, help="override server.port")
    parser.add_argument(
        "--transport",
        choices=["tunnel", "direct"],
        help="force a transport for all targets (development/testing only)",
    )
    parser.add_argument(
        "--no-console",
        action="store_true",
        help="run headless (required under systemd)",
    )
    parser.add_argument(
        "--token-file",
        help="path to a tokens.toml with per-client token hashes "
        "(overrides [auth] token_file)",
    )
    parser.add_argument(
        "--generate-tokens",
        nargs="?",
        const=str(default_token_path()),
        metavar="OUT",
        help="generate a fresh high-entropy token for every configured client, "
        "write token hashes to OUT (default: "
        "~/.config/computeMCP-gateway/tokens.toml), print the plaintext "
        "tokens once, and exit",
    )
    parser.add_argument(
        "--bootstrap",
        action="store_true",
        help="interactively create the initial gateway configuration (server, "
        "auth, a hashed client token and optionally a target) and exit",
    )
    parser.add_argument(
        "--config-version",
        type=int,
        choices=(2,),
        default=2,
        help="with --bootstrap, write this config schema version (only 2 is "
        "supported; managed Slurm queues, environments, presets and resource "
        "pools)",
    )
    parser.add_argument(
        "--config-dir",
        metavar="DIR",
        help="directory for --bootstrap (default: the directory of --config)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="with --bootstrap, overwrite an existing configuration file",
    )
    parser.add_argument(
        "--non-interactive",
        action="store_true",
        help="refuse interactive prompts (for scripts); --bootstrap then fails "
        "instead of waiting for input",
    )
    parser.add_argument("--log-level", default="INFO")
    return parser


def generate_tokens(config_path: str, out_path: str, token_file: str | None) -> int:
    """Mint one token per configured client; store only hashes on the gateway.

    The plaintext is printed once for the operator to inject into the matching
    Terok project's credential store.  The gateway TOML keeps only hashes, so a
    leaked config file does not reveal usable tokens.  Configuration is
    validated through the config-v2 loader (including entries from ``include``)
    before any token is minted; versionless/v1 files are rejected.
    """
    import tempfile

    from .auth import hash_token, new_token
    from .config import (
        ConfigError,
        _atomic_write,
        _config_file_lock,
        _load_toml_files,
    )

    try:
        # Discover client ids across the include graph so the temporary
        # validation token file satisfies every client; load_config below then
        # performs the real v2 schema/include validation.
        merged, _ordered, _sources = _load_toml_files(Path(config_path))
        raw_clients = merged.get("clients", {})
        client_names = (
            list(raw_clients.keys()) if isinstance(raw_clients, Mapping) else []
        )
        if not client_names:
            raise ConfigError(
                "no [clients.*] configured; nothing to generate"
            )
        with tempfile.TemporaryDirectory(prefix="computemcp-token-validate-") as td:
            placeholder = Path(td) / "tokens.toml"
            placeholder_lines = ["[tokens]"]
            for client_id in sorted(str(name) for name in client_names):
                placeholder_lines.append(
                    f"{json.dumps(client_id)} = "
                    f'"{hash_token(new_token())}"'
                )
            placeholder.write_text("\n".join(placeholder_lines) + "\n")
            validated = load_config(config_path, token_file=str(placeholder))
    except FileNotFoundError as exc:
        raise ConfigError(f"configuration file not found: {config_path}") from exc
    except ConfigError:
        raise
    except Exception as exc:
        if isinstance(exc, OSError):
            raise ConfigError(f"could not read configuration {config_path}: {exc}") from exc
        raise

    client_ids = sorted(validated.clients)
    if not client_ids:
        raise ConfigError("no [clients.*] configured; nothing to generate")

    # Inline token/token_hash take precedence over the tokens file, so a
    # generated entry for such a client would never authenticate.  Skip them
    # instead of minting and printing an unusable plaintext token.
    inline_clients: list[str] = []
    generate_clients: list[str] = []
    for client_id in client_ids:
        raw = (
            raw_clients.get(client_id)
            if isinstance(raw_clients, Mapping)
            else None
        )
        if isinstance(raw, Mapping) and (
            raw.get("token_hash") is not None or raw.get("token") is not None
        ):
            inline_clients.append(client_id)
        else:
            generate_clients.append(client_id)
    if not generate_clients:
        joined = ", ".join(inline_clients)
        raise ConfigError(
            "all configured clients use inline token/token_hash "
            f"({joined}); nothing to generate"
        )

    token_path = Path(out_path)
    token_path.parent.mkdir(parents=True, exist_ok=True)
    lines = [
        "# Generated by computeMCP-gateway --generate-tokens.",
        "# Contains sha256 hashes only; keep plaintext tokens out of this file.",
        "",
        "[tokens]",
    ]
    printed = []
    for client_id in generate_clients:
        token = new_token()
        lines.append(f'"{client_id}" = "{hash_token(token)}"')
        printed.append((client_id, token))
    with _config_file_lock(token_path):
        if token_path.exists():
            mode = token_path.stat().st_mode & 0o777
        else:
            mode = 0o600
        _atomic_write(token_path, "\n".join(lines) + "\n", mode=mode)
    print(f"Wrote hashed tokens for {len(printed)} client(s) to {token_path}")
    if inline_clients:
        print(
            f"Skipped {len(inline_clients)} client(s) with inline "
            "token/token_hash (inline credentials take precedence over the "
            "tokens file):"
        )
        for client_id in inline_clients:
            print(f"  {client_id}")
        print()
    print("Inject these plaintext tokens into the matching Terok projects:")
    for client_id, token in printed:
        print(f"  {client_id}: {token}")
    print(
        "\nSet [auth] token_file (or pass --token-file), then set in each Terok "
        "container:\n  COMPUTEMCP_GATEWAY=<gateway url>\n  COMPUTEMCP_TOKEN=<its token>"
    )
    print(
        "\nAlternatively, a container can request its own token interactively with\n"
        "  computeMCP-handshake <client-id> --port <gateway port> [--system hal,fwk394]\n"
        "and approve it with "
        "'computeMCP-gatewayctl approve <id> --access-target <target>'."
    )
    return 0


def _print_route_summary(runtime: TargetRuntime) -> str:
    if runtime.state == "connected":
        return f"connected via {runtime.active_route or 'direct'}"
    return f"{runtime.state}" + (f" ({runtime.last_error})" if runtime.last_error else "")


def _production_route_opener(gateway: Gateway) -> Callable[..., Any]:
    """Open the route used by the durable job path.

    The route always keeps one authenticated outer connection.  The target's
    ``job_transport`` selects direct per-job forwarding (the default) or the
    persistent ``computemcp-mux.py`` helper that carries every job stream.  It
    never provisions and never submits.
    """

    async def opener(
        target: TargetConfig,
        route: str,
        factor: str | None,
        *,
        prompter: FactorPrompter | None = None,
    ):
        runtime = gateway.runtimes.get(target.name)
        generation = runtime.route_epoch if runtime is not None else 0
        return await gateway.tunnels.open_job_route(
            target,
            route,
            generation=generation,
            provision=False,
            factor=factor,
            prompter=prompter,
        )

    return opener


def build_production_gateway(
    config: GatewayConfig,
    *,
    transport_override: str | None = None,
    state_root: str | os.PathLike[str] | None = None,
    token_file_override: str | None = None,
    slurm_transport: Any = None,
) -> Gateway:
    """Construct the gateway with its managed Slurm transport wiring."""
    if state_root is None:
        state_root = _configured_state_root(config)
    gateway = Gateway(
        config,
        transport_override=transport_override,
        state_root=state_root,
        token_file_override=token_file_override,
        slurm_transport=slurm_transport,
    )
    gateway.route_opener = _production_route_opener(gateway)
    return gateway


async def _amain(args: argparse.Namespace) -> int:
    config = load_config(args.config, token_file=args.token_file)
    if args.listen:
        config = dataclasses.replace(
            config, server=dataclasses.replace(config.server, listen=args.listen)
        )
    if args.port:
        config = dataclasses.replace(
            config, server=dataclasses.replace(config.server, port=args.port)
        )
    state_root = args.state_dir if getattr(args, "state_dir", None) else None
    gateway = build_production_gateway(
        config,
        transport_override=args.transport,
        state_root=state_root,
        token_file_override=args.token_file,
    )
    app = gateway.create_app()
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, config.server.listen, config.server.port)
    await site.start()
    log.info(
        "gateway listening on http://%s:%d (%d targets, %d clients)",
        config.server.listen,
        config.server.port,
        len(config.targets),
        len(config.clients),
    )

    stop_event = asyncio.Event()

    def _signal(*_):
        stop_event.set()

    async def _reload_signal():
        try:
            report = await gateway.reload()
            log.info("reloaded via SIGHUP: %s", report)
        except Exception:  # noqa: BLE001
            log.exception("reload via SIGHUP failed; keeping previous configuration")

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, _signal)
    if hasattr(signal, "SIGHUP"):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(
                signal.SIGHUP, lambda: asyncio.create_task(_reload_signal())
            )

    try:
        if args.no_console or not sys.stdin.isatty():
            await stop_event.wait()
        else:
            console = asyncio.create_task(gateway.run_console())
            stop_wait = asyncio.create_task(stop_event.wait())
            try:
                done, _pending = await asyncio.wait(
                    {console, stop_wait},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if console in done:
                    stop_event.set()
            finally:
                stop_wait.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await stop_wait
                if not console.done():
                    console.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await console
    finally:
        await runner.cleanup()
    return 0


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=getattr(logging, args.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        if args.generate_tokens:
            return generate_tokens(args.config, args.generate_tokens, args.token_file)
        if args.bootstrap:
            from .setup import Wizard, WizardAbort, run_bootstrap

            config_arg = args.config or default_config_path()
            if args.config_dir:
                target_path = Path(args.config_dir) / Path(default_config_path()).name
            else:
                target_path = Path(config_arg)
            try:
                wizard = Wizard(terminal=False if args.non_interactive else None)
                return run_bootstrap(
                    target_path,
                    force=args.force,
                    wizard=wizard,
                    config_version=args.config_version,
                )
            except WizardAbort as exc:
                print(f"bootstrap: {exc}", file=sys.stderr)
                return 2
        return asyncio.run(_amain(args))
    except ConfigError as exc:
        print(f"configuration error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
