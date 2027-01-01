#!/usr/bin/env python3
# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Fixed-operation Slurm helper for computeMCP managed targets.

This helper is shipped as package data in the provisioning bundle and runs on
the Slurm login node.  It speaks a single bounded JSON request/response protocol
over stdin/stdout (direct transport) or over a typed multiplexer stream:

    request:  one JSON object, UTF-8, protocol_version = 1
    response: one JSON object, UTF-8, RemoteResult fields:
              status, code, records, observed_at, parser_version, remote_cost

There is no generic EXEC operation and no shell command construction.  Every
request carries typed fields only; the helper validates each field, builds a
fixed argv list for a fixed scheduler executable, runs it with a clean
environment (fixed TZ=UTC), drains stdout and stderr concurrently under one
shared byte budget, parses machine data from stdout only, enforces a
wall-clock timeout and kills the whole process group on
timeout/truncation/cancellation.

Supported operations:

* ``INSPECT``    - fixed projections over sinfo/squeue/sacct/sacctmgr
* ``TEST_ONLY``  - validated ``sbatch --test-only`` with the trusted script on
                   stdin; never submits, reserves or provisions anything
* ``SUBMIT``     - validated ``sbatch --parsable`` for the managed lifecycle
* ``OBSERVE``    - own job state via fixed squeue (sacct fallback when absent);
                   without a scheduler id, recover an accepted managed job by
                   its canonical job-name token over fixed, user-scoped
                   squeue/sacct templates
* ``CANCEL``     - fixed ``scancel <scheduler_id>`` only
* ``ATTACH``     - fixed login ``prepare``/``attach`` bundle stage with frozen
                   per-job settings; starts/reuses the relay and reports the
                   loopback endpoint (never a new login and never a legacy
                   target-default stage)
* ``DETACH``     - fixed relay stop; never cancels the scheduler job
* ``DATA_PROBE`` - pure-Python source-directory observation on the route node
* ``DATA_CREATE_SOURCE`` - single-level approved source-directory creation on
                   the route node; never creates parent directories
* ``DATA_ACTIVATE`` - bounded one-use data-activation decision file write

``--version`` prints the helper protocol version, ``--capabilities`` prints a
JSON capability document and ``--help`` documents the fixed interface.

Standard library only and compatible with Python 3.8; this runs with whatever
``python3`` the login node provides.
"""

import argparse
import base64
import binascii
import datetime
import errno
import fcntl
import fractions
import hashlib
import json
import math
import os
import pwd
import re
import select
import signal
import stat
import subprocess
import sys
import threading
import time
import unicodedata

MIN_PYTHON = (3, 8)
PROTOCOL_VERSION = 1
HELPER_NAME = "computemcp-slurm-ops"
PARSER_VERSION = "computemcp-slurm-ops-parser-v8"
RENDERER_REVISION = "computemcp-slurm-renderer-v3"

OPERATIONS = (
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
INSPECT_KINDS = (
    "partitions",
    "jobs",
    "accounting",
    "diagnose",
    "discover_partitions",
    "own_associations",
    "nodes",
)
INSPECT_COSTS = {
    "partitions": 1,
    "jobs": 1,
    "accounting": 1,
    "diagnose": 1,
    "discover_partitions": 2,
    "own_associations": 1,
    "nodes": 1,
}

# Request/response bounds.  The gateway applies the same limits before sending;
# the helper repeats them so a direct caller cannot bypass them.
MAX_REQUEST_BYTES = 65536
#: Serialized helper response line bound; mirrors the mux and gateway
#: MAX_TYPED_RESPONSE_BYTES/MAX_HELPER_RESPONSE_BYTES bounds.  JSON row
#: expansion can exceed the raw scheduler stdout budget, so emit_result
#: replaces any larger payload with a typed output_truncated result instead of
#: letting the mux kill the helper mid-response.
MAX_RESPONSE_BYTES = 256 * 1024
MAX_SCRIPT_BYTES = 65536
MAX_TIMEOUT_SECONDS = 120
DEFAULT_TIMEOUT_SECONDS = 10
MAX_OUTPUT_BYTES_LIMIT = 1048576
DEFAULT_MAX_OUTPUT_BYTES = 262144
KILL_GRACE_SECONDS = 2.0
READ_CHUNK = 4096

# Fixed login-node search directories.  A site can point the helper at another
# trusted directory with COMPUTEMCP_SLURM_TOOLS_DIR (absolute path, single
# directory, no PATH list); it is prepended to the fixed system directories so
# the scheduler and the batch job keep bash/mkdir/flock/python3 available.
# COMPUTEMCP_SLURM_PATH carries optional trusted site directories and
# COMPUTEMCP_SLURM_CONF selects an explicit slurm.conf (exported to scheduler
# children as SLURM_CONF); inherited SLURM_CONF is never forwarded.
TOOLS_DIR_ENV = "COMPUTEMCP_SLURM_TOOLS_DIR"
HELPER_PATH_ENV = "COMPUTEMCP_SLURM_PATH"
SLURM_CONF_ENV = "COMPUTEMCP_SLURM_CONF"
SYSTEM_PATH_DIRS = ("/usr/local/bin", "/usr/bin", "/bin")

# Fixed projections.  SINFO/sacct projections use printable delimiters; squeue
# projections use ASCII unit separator so free-text job names cannot inject
# fields.  Parsers are versioned through parser_version.
SQUEUE_DELIMITER = "\x1f"
UNIFIED_SINFO_FORMAT = "%N|%P|%a|%l|%D|%T|%c|%m|%G|%f"
NODES_SINFO_FORMAT = "%N|%P|%a|%T|%E|%c|%m|%G|%f"
SQUEUE_FORMAT = SQUEUE_DELIMITER.join(
    ("%i", "%T", "%P", "%j", "%u", "%C", "%D", "%M", "%r", "%N", "%S", "%k")
)
#: Fixed owned-job accounting projections.  Slurm 23.11 ``sacct`` does not
#: expose the ``TimedOut`` field; newer versions are expected to expose it
#: (24.05 remains a site check), so the helper probes the site's
#: ``sacct --helpformat`` once per process and selects exactly one of these
#: variants.  The parser accepts only the selected variant's field
#: count for that process; ``NodeList``, ``DerivedExitCode`` and ``Reason``
#: are required in both variants.
SACCT_BASE_FIELDS = (
    "JobID",
    "State",
    "Partition",
    "Account",
    "User",
    "Elapsed",
    "ExitCode",
    "Start",
    "End",
    "Submit",
    "JobName",
    "Comment",
    "Cluster",
    "NodeList",
    "DerivedExitCode",
    "Reason",
)
SACCT_TIMED_OUT_FIELDS = (
    "JobID",
    "State",
    "Partition",
    "Account",
    "User",
    "Elapsed",
    "ExitCode",
    "Start",
    "End",
    "Submit",
    "JobName",
    "Comment",
    "Cluster",
    "NodeList",
    "TimedOut",
    "DerivedExitCode",
    "Reason",
)
SACCT_VARIANT_TIMED_OUT = "timed_out"
SACCT_VARIANT_BASE = "base"
SACCT_VARIANTS = {
    SACCT_VARIANT_TIMED_OUT: {
        "fields": SACCT_TIMED_OUT_FIELDS,
        "format": ",".join(SACCT_TIMED_OUT_FIELDS),
        "has_timed_out": True,
    },
    SACCT_VARIANT_BASE: {
        "fields": SACCT_BASE_FIELDS,
        "format": ",".join(SACCT_BASE_FIELDS),
        "has_timed_out": False,
    },
}
SACCT_FORMAT_TIMED_OUT = SACCT_VARIANTS[SACCT_VARIANT_TIMED_OUT]["format"]
SACCT_FORMAT_BASE = SACCT_VARIANTS[SACCT_VARIANT_BASE]["format"]
# Legacy alias used by direct embedders/tests; the active variant is selected
# per process by the sacct probe and defaults to the 17-field variant only
# until the probe resolves the site's field list.
SACCT_FORMAT = SACCT_FORMAT_TIMED_OUT
SACCT_FIELDS = SACCT_TIMED_OUT_FIELDS
SACCT_FIELD_COUNT = len(SACCT_FIELDS)
_SACCT_JOBID_INDEX = SACCT_FIELDS.index("JobID")
_SACCT_JOBNAME_INDEX = SACCT_FIELDS.index("JobName")
_SACCT_ACTIVE_VARIANT = SACCT_VARIANT_TIMED_OUT
_SACCT_PROBE_CACHE = None
SACCT_PROBE_FORMAT_MAX_OUTPUT_BYTES = 65536
SACCTMGR_FORMAT = "User,Account,Partition,QOS,DefaultQOS,MaxNodes"
# Fixed binding-recovery projections: own user only, no caller-supplied job
# id or filter. The managed binding is verified through the canonical
# ``computemcp-<20hex>`` JobName token produced by SUBMIT; no site accounting
# option is required and comments are ignored.  Operators must confirm via
# canary that the site's Slurm renders zone-less sacct timestamps in UTC under
# the helper's fixed TZ=UTC environment.
SQUEUE_BINDING_FORMAT = SQUEUE_DELIMITER.join(
    ("%i", "%T", "%P", "%j", "%u")
)
SACCT_BINDING_FORMAT = (
    "JobID,State,Partition,Account,User,JobName,Cluster,Submit,Start,End"
)
SACCT_BINDING_STARTTIME = "now-1days"
DEFAULT_ACCOUNTING_LOOKBACK_SECONDS = 24 * 60 * 60
MAX_ACCOUNTING_LOOKBACK_SECONDS = 30 * 24 * 60 * 60
BINDING_JOB_NAME_PREFIX = "computemcp-"

SINFO_PARSER = "sinfo-delimited-v2"
NODES_PARSER = "nodes-delimited-v1"
SQUEUE_PARSER = "squeue-delimited-v4"
SACCT_PARSER = "sacct-delimited-v4"
SACCTMGR_PARSER = "sacctmgr-delimited-v1"
SQUEUE_BINDING_PARSER = "squeue-binding-v4"
SACCT_BINDING_PARSER = "sacct-binding-v4"
SBATCH_PARSER = "sbatch-delimited-v1"
PROVISION_ATTACH_PARSER = "computemcp-provision-attach-v1"
PROVISION_DETACH_PARSER = "computemcp-provision-detach-v1"
DEFAULT_LIFECYCLE_TIMEOUT_SECONDS = 900
MAX_LIFECYCLE_TIMEOUT_SECONDS = 7200
MAX_SETTINGS_BYTES = 65536

#: Exact allowlist of protected per-job settings keys (no secrets; the public
#: SSH key is not secret).  Unknown keys are rejected so a caller can never
#: smuggle arbitrary host environment into the login-side helper.
MANAGED_SETTINGS_KEYS = frozenset(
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
        "COMPUTEMCP_CLEAN_SOURCE",
        "COMPUTEMCP_DERIVED_SOURCE_REVISION",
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
        "COMPUTEMCP_QUEUE",
        "COMPUTEMCP_ENVIRONMENT",
        "COMPUTEMCP_DEPLOYMENT_ID",
        "COMPUTEMCP_RECIPE_BUILD_REVISION",
        "COMPUTEMCP_ENVIRONMENT_DIR",
        "COMPUTEMCP_IMAGE_DIR",
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR",
        "COMPUTEMCP_IMAGE_DIGEST",
        "COMPUTEMCP_ARCHITECTURE",
        "COMPUTEMCP_COMPUTE_PROVISION_ENV",
        "COMPUTEMCP_BUILD_REVISION",
        "COMPUTEMCP_BUILD_SETUP_DIGEST",
        "COMPUTEMCP_BUILD_HELPER_REVISION",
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
MANAGED_SETTINGS_REQUIRED = frozenset(
    {
        "COMPUTEMCP_SYSTEM",
        "COMPUTEMCP_STORAGE_ROOT",
        "COMPUTEMCP_STATE_DIR",
        "COMPUTEMCP_JOB_ID",
        "COMPUTEMCP_JOB_KIND",
        "COMPUTEMCP_ROOT_MODE",
        "COMPUTEMCP_CONTAINER_RUNTIME",
    }
)
MANAGED_SETTINGS_MULTILINE = frozenset(
    {
        "COMPUTEMCP_SBATCH_ARGS",
        "COMPUTEMCP_SRUN_ARGS",
        "COMPUTEMCP_PROVISION_ENV",
        "COMPUTEMCP_COMPUTE_PROVISION_ENV",
    }
)
_MANAGED_PATH_RE = re.compile(r"^/[A-Za-z0-9._/@+=-]*$")
_JOB_SCRIPT_MARKER = 'SETTINGS="${1:-${COMPUTEMCP_SRUN_SETTINGS_FILE:-}}"'

# Option names accepted in rendered sbatch argv.  Names outside this set are
# rejected; the explicit forbidden set exists to give a stable code for the
# dangerous spellings the guide calls out.
ALLOCATION_SBATCH_OPTIONS = frozenset(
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
# Placement filters are accepted only for sbatch; the managed srun allowlist
# remains ALLOCATION_SBATCH_OPTIONS (unchanged) and rejects them.
PLACEMENT_SBATCH_OPTIONS = frozenset({"exclude", "nodelist"})
SBATCH_ALLOCATION_OPTIONS = ALLOCATION_SBATCH_OPTIONS | PLACEMENT_SBATCH_OPTIONS
TEST_ONLY_SBATCH_OPTIONS = SBATCH_ALLOCATION_OPTIONS | frozenset({"test-only"})
SUBMIT_SBATCH_OPTIONS = SBATCH_ALLOCATION_OPTIONS | frozenset(
    {"parsable", "job-name", "output", "error"}
)
FLAG_SBATCH_OPTIONS = frozenset({"exclusive", "test-only", "parsable"})
FORBIDDEN_SBATCH_OPTIONS = frozenset(
    {
        "wrap",
        "export",
        "get-user-env",
        "array",
        "dependency",
        "dependencies",
        "dependency-after",
        "kill-on-invalid-dep",
        "reservation",
        "license",
        "licenses",
        "het-group",
        "spank",
        "plugin",
        "plugins",
        "requeue",
        "no-requeue",
        "mail-type",
        "mail-user",
    }
)
IDENTIFIER_SBATCH_OPTIONS = frozenset({"account", "partition", "qos"})
GPU_SBATCH_OPTIONS = frozenset({"gres", "gpus", "gpus-per-node", "gpus-per-task"})
CPU_SBATCH_OPTIONS = frozenset({"cpus-per-task", "cpus-per-gpu"})
MEMORY_SBATCH_OPTIONS = frozenset({"mem", "mem-per-cpu", "mem-per-gpu"})
# Allocation options are single-valued in Slurm and by design never repeat; the
# managed config loader must reject array values for them (the renderer would
# otherwise emit duplicate --option= lines, which parse_sbatch_options rejects
# fail-closed).
REPEATABLE_SBATCH_OPTIONS = frozenset()
SUBMIT_BINDING_OPTIONS = frozenset({"job-name", "parsable", "output", "error"})
FORBIDDEN_SRUN_OPTIONS = FORBIDDEN_SBATCH_OPTIONS | frozenset(
    {
        "begin",
        "bb",
        "chdir",
        "cluster",
        "clusters",
        "container",
        "export-file",
        "gid",
        "uid",
    }
)
# Reserve a portion of the SUBMIT lifecycle budget for the scheduler call so
# prepare + sbatch never exceed the request timeout.
MIN_SUBMIT_PREPARE_SECONDS = 1
MIN_SUBMIT_SBATCH_SECONDS = 1

_IDENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_JOB_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_SCHEDULER_ID_RE = re.compile(r"^[0-9]{1,20}$")
_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_CANONICAL_JOB_NAME_RE = re.compile(r"^computemcp-[0-9a-f]{20}$")
_JOB_NAME_TOKEN_RE = re.compile(r"^[0-9a-f]{20}$")
_JOB_NAME_TOKEN_DOMAIN = b"computemcp-job-name-v1:"
_USER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.+-]{0,63}$")
_PLAN_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{8,128}$")
_DATA_ID_RE = re.compile(r"^data_[A-Za-z0-9_-]{16,64}$")
_DATA_GRANT_ID_RE = re.compile(r"^dgrant_[A-Za-z0-9_-]{16,64}$")
_DATA_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_DATA_MAX_HANDLES = 32
_DATA_MAX_REVISION = 2 ** 31 - 1
_DATA_NONCE_MAX = 256
_DATA_TARGET_MAX = 256
_DATA_REASON_MAX = 128
_DATA_PATH_MAX_BYTES = 1024
_OPTION_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,63}$")
_OPTION_VALUE_RE = re.compile(r"^[A-Za-z0-9_./:@+,=%+-]{1,512}$")
_SAFE_WORD_RE = re.compile(r"^[A-Za-z0-9_.:@+-]{1,256}$")
_FEATURE_RE = re.compile(r"^[A-Za-z0-9_.:@+(),-]{1,256}$")
MAX_PARTITION_LIST_ITEMS = 16
MAX_ROW_SKIPS = 64
MAX_ROW_WARNINGS = 10
_COMPONENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_CONTAINER_USER_RE = re.compile(r"^[a-z_][a-z0-9_-]*$")
_ARCHITECTURE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,31}$")
_RECIPE_REVISION_RE = re.compile(r"^sha256:[0-9a-f]{8,128}$")
_IMAGE_DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")
_BUILD_REVISION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_BUILD_MANIFEST_VERSION = 2
_CLEAN_STAMP_TOKEN_RE = re.compile(r"^[0-9a-f]{32}$")
_V2_IDENTITY_KEYS = (
    "COMPUTEMCP_QUEUE",
    "COMPUTEMCP_ENVIRONMENT",
    "COMPUTEMCP_DEPLOYMENT_ID",
    "COMPUTEMCP_RECIPE_BUILD_REVISION",
    "COMPUTEMCP_ENVIRONMENT_DIR",
    "COMPUTEMCP_IMAGE_DIR",
)

#: Helper capability flags and parser schema identities advertised by
#: ``--capabilities`` and the bundle manifest (protocol 1 additive).
JOB_NAME_BINDING_CAPABILITY = "job_name_binding_v1"
STDOUT_STDERR_CAPABILITY = "stdout_stderr_separated"
TEST_ONLY_ESTIMATE_CAPABILITY = "test_only_estimate"
JOB_ARTIFACTS_CAPABILITY = "job_artifacts_v1"
PLACEMENT_OVERRIDES_CAPABILITY = "placement_overrides_v1"
TEST_ONLY_PLACEMENT_VERIFY_CAPABILITY = "test_only_placement_verify_v1"
PARSER_VERSIONS = {
    "sinfo": SINFO_PARSER,
    "nodes": NODES_PARSER,
    "squeue": SQUEUE_PARSER,
    "sacct": SACCT_PARSER,
    "sacctmgr": SACCTMGR_PARSER,
    "squeue_binding": SQUEUE_BINDING_PARSER,
    "sacct_binding": SACCT_BINDING_PARSER,
    "sbatch": SBATCH_PARSER,
}

#: Canonical scheduler state mapping.  Mirrored by jobs.py and slurm_inspect.
SCHEDULER_TERMINAL_STATES = frozenset(
    {
        "COMPLETED",
        "CANCELLED",
        "FAILED",
        "TIMEOUT",
        "NODE_FAIL",
        "PREEMPTED",
        "OUT_OF_MEMORY",
        "BOOT_FAIL",
        "DEADLINE",
        "REVOKED",
    }
)
SCHEDULER_PENDING_STATES = frozenset({"PENDING", "CONFIGURING"})
SCHEDULER_RUNNING_STATES = frozenset({"RUNNING", "COMPLETING"})
SCHEDULER_OTHER_STATES = frozenset(
    {
        "REQUEUED",
        "REQUEUE_HOLD",
        "REQUEUE_FED",
        "SUSPENDED",
        "STOPPED",
        "RESIZING",
        "SIGNALING",
        "STAGE_OUT",
        "SPECIAL_EXIT",
        "POWER_UP_NODE",
        "RESV_DEL_HOLD",
        "CANCELLING",
    }
)
_SCHEDULER_STATE_TOKEN_RE = re.compile(r"^[A-Z][A-Z0-9_]*$")


def normalize_scheduler_state(state):
    """Return the canonical leading Slurm state token or None.

    Slurm may render ``CANCELLED by 1000``, ``CANCELLED+``, ``CANCELED`` or
    parenthesized suffixes.  Unknown/empty text is returned as None so callers
    can retain uncertainty instead of guessing a terminal state.
    """
    if state is None:
        return None
    if isinstance(state, bytes):
        try:
            state = state.decode("utf-8")
        except UnicodeDecodeError:
            return None
    try:
        text = str(state).strip().upper()
    except Exception:  # pragma: no cover - defensive
        return None
    if not text:
        return None
    head = re.split(r"[\s(]", text, 1)[0]
    while head.endswith("+"):
        head = head[:-1]
    if not head or not _SCHEDULER_STATE_TOKEN_RE.match(head):
        return None
    if head == "CANCELED":
        head = "CANCELLED"
    return head


def scheduler_state_is_terminal(state):
    return normalize_scheduler_state(state) in SCHEDULER_TERMINAL_STATES


def scheduler_state_class(state):
    normalized = normalize_scheduler_state(state)
    if normalized is None:
        return "unknown"
    if normalized in SCHEDULER_TERMINAL_STATES:
        return "terminal"
    if normalized in SCHEDULER_PENDING_STATES:
        return "pending"
    if normalized in SCHEDULER_RUNNING_STATES:
        return "running"
    if normalized in SCHEDULER_OTHER_STATES:
        return "other"
    return "unknown"


_UNKNOWN_TIME_VALUES = frozenset(
    {"", "unknown", "none", "n/a", "(null)", "invalid"}
)
_SCHEDULER_TIMESTAMP_RE = re.compile(
    r"^(?P<year>[0-9]{4})-(?P<month>[0-9]{2})-(?P<day>[0-9]{2})"
    r"[T ](?P<hour>[0-9]{2}):(?P<minute>[0-9]{2}):(?P<second>[0-9]{2})"
    r"(?:\.(?P<fraction>[0-9]{1,9}))?"
    r"(?P<zone>Z|[+-][0-9]{2}:?[0-9]{2})?$"
)
_EPOCH_TIMESTAMP_RE = re.compile(
    r"^(?P<seconds>[0-9]{1,12})(?:\.(?P<fraction>[0-9]{1,9}))?$"
)


def normalize_scheduler_timestamp(raw):
    """Return an ISO-8601 UTC timestamp with explicit ``Z`` and precision.

    The helper runs scheduler children with ``TZ=UTC``; zone-less Slurm
    standard timestamps are therefore explicitly interpreted at this boundary
    as UTC.  Explicit offsets/Z and numeric epoch seconds are accepted and
    converted to UTC.  Missing, ``Unknown`` and unparseable values return None
    so accounting evidence remains unknown rather than affirmative.  The
    gateway only accepts explicit-zone/epoch accounting evidence; an operator
    canary must still confirm that the pilot site's sacct renders zone-less
    local timestamps in UTC when run under TZ=UTC before enabling recovery.
    """
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, (int, float)):
        try:
            raw = repr(raw)
        except Exception:  # pragma: no cover - defensive
            return None
    if not isinstance(raw, str):
        return None
    text = raw.strip()
    if text.lower() in _UNKNOWN_TIME_VALUES:
        return None
    match = _SCHEDULER_TIMESTAMP_RE.match(text)
    if match is not None:
        try:
            base = datetime.datetime(
                int(match.group("year")),
                int(match.group("month")),
                int(match.group("day")),
                int(match.group("hour")),
                int(match.group("minute")),
                int(match.group("second")),
                tzinfo=datetime.timezone.utc,
            )
            zone = match.group("zone")
            if zone and zone != "Z":
                sign = 1 if zone[0] == "+" else -1
                digits = zone[1:].replace(":", "")
                hours = int(digits[:2])
                minutes = int(digits[2:4])
                if hours > 23 or minutes > 59:
                    return None
                offset = datetime.timedelta(
                    hours=hours, minutes=minutes
                )
                tzinfo = datetime.timezone(sign * offset)
                base = base.replace(tzinfo=tzinfo).astimezone(
                    datetime.timezone.utc
                )
        except (ValueError, OverflowError):
            return None
        stamp = base.strftime("%Y-%m-%dT%H:%M:%S")
        fraction = match.group("fraction")
        if fraction:
            stamp += "." + fraction
        return stamp + "Z"
    match = _EPOCH_TIMESTAMP_RE.match(text)
    if match is not None:
        try:
            seconds = int(match.group("seconds"))
            base = datetime.datetime.fromtimestamp(
                seconds, tz=datetime.timezone.utc
            )
        except (ValueError, OverflowError, OSError):
            return None
        stamp = base.strftime("%Y-%m-%dT%H:%M:%S")
        fraction = match.group("fraction")
        if fraction:
            stamp += "." + fraction
        return stamp + "Z"
    return None


def scheduler_timestamp_epoch(canonical):
    """Return integer epoch seconds for a canonical helper timestamp or None."""
    if not isinstance(canonical, str):
        return None
    match = _SCHEDULER_TIMESTAMP_RE.match(canonical)
    if match is None or match.group("zone") != "Z":
        return None
    try:
        base = datetime.datetime(
            int(match.group("year")),
            int(match.group("month")),
            int(match.group("day")),
            int(match.group("hour")),
            int(match.group("minute")),
            int(match.group("second")),
            tzinfo=datetime.timezone.utc,
        )
        return int(base.timestamp())
    except (ValueError, OverflowError, OSError):
        return None


def _split_hostlist_groups(value):
    groups = []
    start = 0
    depth = 0
    for index, ch in enumerate(value):
        if ch == "[":
            if depth:
                raise ParserError("nested hostlist range")
            depth = 1
        elif ch == "]":
            if not depth:
                raise ParserError("unmatched hostlist bracket")
            depth = 0
        elif ch == "," and depth == 0:
            part = value[start:index]
            if not part:
                raise ParserError("empty hostlist group")
            groups.append(part)
            start = index + 1
    if depth:
        raise ParserError("unterminated hostlist range")
    last = value[start:]
    if not last:
        raise ParserError("empty hostlist group")
    groups.append(last)
    if len(groups) > 64:
        raise ParserError("too many hostlist groups")
    return groups


def _validate_hostlist_range(content):
    if not content or len(content) > 256:
        raise ParserError("invalid hostlist range")
    if "[" in content or "]" in content:
        raise ParserError("nested hostlist range")
    items = content.split(",")
    if len(items) > 64:
        raise ParserError("too many hostlist range items")
    for item in items:
        if not item:
            raise ParserError("empty hostlist range item")
        if ":" in item:
            item, _sep, stride = item.partition(":")
            if not re.match(r"^[0-9]{1,6}$", stride) or int(stride) <= 0:
                raise ParserError("invalid hostlist range stride")
        if "-" in item:
            if item.count("-") != 1:
                raise ParserError("invalid hostlist range")
            low, high = item.split("-", 1)
            if not re.match(r"^[0-9]{1,18}$", low) or not re.match(
                r"^[0-9]{1,18}$", high
            ):
                raise ParserError("invalid hostlist range")
            if int(low) > int(high):
                raise ParserError("descending hostlist range")
        elif not re.match(r"^[0-9]{1,18}$", item):
            raise ParserError("invalid hostlist range item")


_HOSTLIST_MAX_NODES = 256


def _hostlist_range_node_count(content):
    total = 0
    for item in content.split(","):
        item_text, _sep, stride_text = item.partition(":")
        stride = int(stride_text) if stride_text else 1
        if "-" in item_text:
            low, high = item_text.split("-", 1)
            total += (int(high) - int(low)) // stride + 1
        else:
            total += 1
        if total > _HOSTLIST_MAX_NODES:
            raise ParserError("hostlist expands to too many nodes")
    return total


def validate_slurm_nodelist(raw):
    """Validate a bounded Slurm hostlist and return it unexpanded (or None).

    Supports plain names, comma-separated groups and bracketed numeric ranges
    such as ``gpu[01-02,06]`` and ``rack[1-2]node[01-02]``.  Ranges are never
    expanded and the whole node list is bounded to 512 bytes, 64 groups and
    256 expanded nodes.
    """
    if not isinstance(raw, str):
        raise ParserError("nodelist must be string")
    value = raw.strip()
    if value.lower() in ("", "(null)", "none", "n/a", "unknown"):
        return None
    if len(value.encode("utf-8")) > 512:
        raise ParserError("nodelist too long")
    for ch in value:
        if ord(ch) < 0x20 or ord(ch) >= 0x7F or ch.isspace():
            raise ParserError("invalid character in nodelist")
    total_nodes = 0
    for group in _split_hostlist_groups(value):
        if not group or len(group) > 256:
            raise ParserError("invalid nodelist group")
        index = 0
        outside = []
        group_nodes = 1
        while index < len(group):
            ch = group[index]
            if ch == "[":
                end = group.find("]", index + 1)
                if end == -1:
                    raise ParserError("unterminated hostlist range")
                content = group[index + 1 : end]
                _validate_hostlist_range(content)
                group_nodes *= _hostlist_range_node_count(content)
                if group_nodes > _HOSTLIST_MAX_NODES:
                    raise ParserError("hostlist expands to too many nodes")
                outside.append("[range]")
                index = end + 1
            elif ch == "]":
                raise ParserError("unmatched hostlist bracket")
            elif re.match(r"^[A-Za-z0-9_.-]$", ch):
                outside.append(ch)
                index += 1
            else:
                raise ParserError("invalid nodelist character")
        skeleton = "".join(outside)
        if "[" not in skeleton and "]" not in skeleton:
            if not re.match(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$", skeleton):
                raise ParserError("invalid host name")
        else:
            # Every non-range piece must still be a plain hostname fragment.
            if not any(ch.isalnum() for ch in skeleton):
                raise ParserError("invalid hostlist group")
            if skeleton.startswith("-") or skeleton.startswith("."):
                raise ParserError("invalid hostlist group")
        total_nodes += group_nodes
        if total_nodes > _HOSTLIST_MAX_NODES:
            raise ParserError("hostlist expands to too many nodes")
    return value


_PLACEMENT_HOSTLIST_ALLOWED_RE = re.compile(r"^[A-Za-z0-9_.\[\],:-]+$")
_PLACEMENT_NODE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
_PLACEMENT_SPECIAL_TOKENS = frozenset({"(null)", "none", "n/a", "unknown"})
_PLACEMENT_MAX_NODES = 256


def _placement_split_groups(value):
    groups = []
    current = []
    depth = 0
    for ch in value:
        if ch == "[":
            depth += 1
            if depth > 1:
                raise ParserError("nested hostlist range")
            current.append(ch)
        elif ch == "]":
            if depth == 0:
                raise ParserError("unmatched hostlist bracket")
            depth -= 1
            current.append(ch)
        elif ch == "," and depth == 0:
            group = "".join(current)
            if not group:
                raise ParserError("empty hostlist group")
            groups.append(group)
            current = []
        else:
            current.append(ch)
    if depth:
        raise ParserError("unterminated hostlist range")
    group = "".join(current)
    if not group:
        raise ParserError("empty hostlist group")
    groups.append(group)
    if len(groups) > 64:
        raise ParserError("too many hostlist groups")
    return groups


def _placement_expand_bracket(content):
    if not content:
        raise ParserError("empty hostlist range")
    items = content.split(",")
    if len(items) > 64:
        raise ParserError("too many hostlist range items")
    expanded = []
    for item in items:
        if not item:
            raise ParserError("empty hostlist range item")
        if ":" in item:
            item_text, _sep, stride_text = item.partition(":")
            if ":" in stride_text or not re.match(r"^[0-9]{1,6}$", stride_text):
                raise ParserError("invalid hostlist range stride")
            stride = int(stride_text)
            if stride <= 0:
                raise ParserError("invalid hostlist range stride")
        else:
            item_text = item
            stride = 1
        if "-" in item_text:
            if item_text.count("-") != 1:
                raise ParserError("invalid hostlist range")
            low, high = item_text.split("-", 1)
        else:
            if stride != 1:
                raise ParserError("hostlist range stride requires a range")
            low = high = item_text
        if not re.match(r"^[0-9]{1,18}$", low) or not re.match(
            r"^[0-9]{1,18}$", high
        ):
            raise ParserError("invalid hostlist range")
        low_value = int(low)
        high_value = int(high)
        if low_value > high_value:
            raise ParserError("descending hostlist range")
        count = (high_value - low_value) // stride + 1
        if len(expanded) + count > _PLACEMENT_MAX_NODES:
            raise ParserError("hostlist expands to too many nodes")
        width = (
            max(len(low), len(high))
            if (len(low) > 1 and low.startswith("0"))
            or (len(high) > 1 and high.startswith("0"))
            else 0
        )
        for number in range(low_value, high_value + 1, stride):
            text = str(number)
            if width:
                text = text.zfill(width)
            expanded.append(text)
    return expanded


def _placement_expand_group(group):
    if len(group) > 256:
        raise ParserError("hostlist group too long")
    segments = []
    literal = []
    index = 0
    while index < len(group):
        ch = group[index]
        if ch == "[":
            end = group.find("]", index + 1)
            if end == -1:
                raise ParserError("unterminated hostlist range")
            content = group[index + 1 : end]
            if "[" in content or "]" in content:
                raise ParserError("nested hostlist range")
            if literal:
                segments.append(["".join(literal)])
                literal = []
            segments.append(_placement_expand_bracket(content))
            index = end + 1
        elif ch == "]":
            raise ParserError("unmatched hostlist bracket")
        elif re.match(r"^[A-Za-z0-9_.-]$", ch):
            literal.append(ch)
            index += 1
        else:
            raise ParserError("invalid hostlist character")
    if literal:
        segments.append(["".join(literal)])
    if not segments:
        raise ParserError("empty hostlist group")
    combinations = [""]
    for alternatives in segments:
        next_combinations = []
        for prefix in combinations:
            for alternative in alternatives:
                next_combinations.append(prefix + alternative)
                if len(next_combinations) > _PLACEMENT_MAX_NODES:
                    raise ParserError("hostlist expands to too many nodes")
        combinations = next_combinations
    return combinations


def expand_placement_hostlist(raw, field="hostlist"):
    if not isinstance(raw, str) or not raw:
        raise ParserError("%s must be a non-empty string" % field)
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in raw):
        raise ParserError("%s contains control characters" % field)
    if any(ch.isspace() for ch in raw):
        raise ParserError("%s contains whitespace" % field)
    if len(raw.encode("utf-8")) > 512:
        raise ParserError("%s too long" % field)
    if raw.startswith("-"):
        raise ParserError("%s must not start with '-'" % field)
    if raw.lower() in _PLACEMENT_SPECIAL_TOKENS:
        raise ParserError("%s uses a reserved special token" % field)
    if not _PLACEMENT_HOSTLIST_ALLOWED_RE.match(raw):
        raise ParserError("%s contains invalid characters" % field)
    groups = _placement_split_groups(raw)
    seen = set()
    expanded = []
    for group in groups:
        for name in _placement_expand_group(group):
            if not _PLACEMENT_NODE_RE.match(name):
                raise ParserError("%s contains an invalid host name" % field)
            if name.lower() in _PLACEMENT_SPECIAL_TOKENS:
                raise ParserError("%s uses a reserved special token" % field)
            if name in seen:
                raise ParserError("%s contains duplicate nodes" % field)
            seen.add(name)
            expanded.append(name)
            if len(expanded) > _PLACEMENT_MAX_NODES:
                raise ParserError("hostlist expands to too many nodes")
    canonical = ",".join(sorted(expanded))
    if len(canonical.encode("utf-8")) > 512:
        raise ParserError("%s canonical form is too long" % field)
    return canonical


_RENDERED_CONSTRAINT_RE = re.compile(
    r"^[A-Za-z0-9_./:@+,=%+*!~&|()\[\]-]{1,512}$"
)


def validate_rendered_constraint_token(value, field="constraint"):
    if not isinstance(value, str) or not value:
        raise ParserError("%s must be a non-empty string" % field)
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise ParserError("%s must not contain control characters" % field)
    if not _RENDERED_CONSTRAINT_RE.match(value):
        raise ParserError("%s contains invalid characters" % field)
    paren_depth = 0
    bracket_depth = 0
    segment = []
    previous_operator = True

    def flush():
        nonlocal previous_operator
        if not segment:
            return
        atom = "".join(segment)
        del segment[:]
        if len(atom.encode("utf-8")) > 64:
            raise ParserError("%s contains an oversized feature atom" % field)
        if not re.match(r"^[A-Za-z0-9_.:/@+=%+-]+$", atom):
            raise ParserError("%s contains an invalid feature atom" % field)
        previous_operator = False

    for index, ch in enumerate(value):
        if ch == "(":
            flush()
            paren_depth += 1
            if paren_depth > 16:
                raise ParserError("%s parentheses are too deeply nested" % field)
            previous_operator = True
        elif ch == ")":
            flush()
            if paren_depth == 0:
                raise ParserError("%s has an unmatched parenthesis" % field)
            paren_depth -= 1
            if index and value[index - 1] == "(":
                raise ParserError("%s has an empty parenthesis group" % field)
            previous_operator = False
        elif ch == "[":
            flush()
            bracket_depth += 1
            if bracket_depth > 16:
                raise ParserError("%s brackets are too deeply nested" % field)
            previous_operator = True
        elif ch == "]":
            flush()
            if bracket_depth == 0:
                raise ParserError("%s has an unmatched bracket" % field)
            bracket_depth -= 1
            if index and value[index - 1] == "[":
                raise ParserError("%s has an empty bracket group" % field)
            previous_operator = False
        elif ch in "&|,^":
            flush()
            if previous_operator:
                raise ParserError("%s has a misplaced operator" % field)
            previous_operator = True
        elif ch == "*":
            flush()
            count_start = index + 1
            count_end = count_start
            while count_end < len(value) and value[count_end].isdigit():
                count_end += 1
            if count_end == count_start:
                raise ParserError("%s has an invalid feature count" % field)
            previous_operator = False
        elif ch in "!~":
            if not previous_operator:
                raise ParserError("%s has a misplaced negation" % field)
            previous_operator = True
        else:
            segment.append(ch)
            previous_operator = False
    flush()
    if paren_depth:
        raise ParserError("%s has an unclosed parenthesis" % field)
    if bracket_depth:
        raise ParserError("%s has an unclosed bracket" % field)
    if previous_operator:
        raise ParserError("%s has a trailing operator" % field)
    return value


def parse_scheduler_job_id(raw, *, field="job id"):
    """Return ``(raw_id, is_plain_numeric)`` for a bounded Slurm job id.

    Accepts plain numeric ids plus Slurm array/step forms such as ``42_1``,
    ``42_[1-9]``, ``42_[1-9,12-14]`` and ``42.batch`` / ``42_1.0``.  Callers
    treat only plain numeric ids as managed scheduler ids; unrelated valid
    array/step rows are ignored, while a matching managed binding with an
    array/step id fails closed.
    """
    if not isinstance(raw, str):
        raise ParserError("invalid %s" % field)
    text = raw.strip()
    if not text or len(text) > 128:
        raise ParserError("invalid %s" % field)
    if re.match(r"^[0-9]{1,20}$", text):
        return text, True
    match = re.match(r"^([0-9]{1,20})(.*)$", text)
    if match is None:
        raise ParserError("invalid %s" % field)
    rest = match.group(2)
    index = 0
    while index < len(rest):
        ch = rest[index]
        if ch == "_":
            index += 1
            if index >= len(rest):
                raise ParserError("invalid %s" % field)
            if rest[index] == "[":
                end = rest.find("]", index + 1)
                if end == -1:
                    raise ParserError("invalid %s" % field)
                _validate_hostlist_range(rest[index + 1 : end])
                index = end + 1
            elif re.match(r"^[0-9]$", rest[index]):
                start = index
                while (
                    index < len(rest)
                    and re.match(r"^[0-9]$", rest[index])
                    and index - start < 20
                ):
                    index += 1
                if index - start > 20:
                    raise ParserError("invalid %s" % field)
            else:
                raise ParserError("invalid %s" % field)
        elif ch == ".":
            index += 1
            token = re.match(r"^[A-Za-z0-9_-]{1,32}", rest[index:])
            if token is None:
                raise ParserError("invalid %s" % field)
            index += len(token.group(0))
        elif ch == "+":
            index += 1
            start = index
            while index < len(rest) and re.match(r"^[0-9]$", rest[index]):
                index += 1
            if index == start or index - start > 20:
                raise ParserError("invalid %s" % field)
        else:
            raise ParserError("invalid %s" % field)
    return text, False


class RequestRejected(Exception):
    """The request was structurally invalid or violated the safety rules."""

    def __init__(self, code, message=""):
        Exception.__init__(self, message or code)
        self.code = code


class SubmitAckMismatch(Exception):
    """An exited sbatch returned a scheduler cluster that disagrees with the request."""

    def __init__(self, code):
        Exception.__init__(self, code)
        self.code = code


class Unsupported(Exception):
    """The request is valid protocol, but this helper does not support it."""

    def __init__(self, code, message=""):
        Exception.__init__(self, message or code)
        self.code = code


class FrameError(Exception):
    """Input is not a protocol v1 JSON frame at all (old/unknown frame)."""


class DuplicateKeyError(Exception):
    pass


class NonFiniteNumberError(Exception):
    pass


class RequestTooLargeError(Exception):
    pass


class ToolPathError(Exception):
    pass


class ParserError(Exception):
    pass


def check_python(version_info):
    """Abort with a clear message when the interpreter is too old."""
    major, minor = version_info[0], version_info[1]
    if (major, minor) < MIN_PYTHON:
        sys.stderr.write(
            "%s: Python >= %d.%d is required, found %d.%d.\n"
            % (
                HELPER_NAME,
                MIN_PYTHON[0],
                MIN_PYTHON[1],
                major,
                minor,
            )
        )
        raise SystemExit(2)


def utc_now():
    return datetime.datetime.now(datetime.timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )


# ---------------------------------------------------------------------------
# Protocol helpers
# ---------------------------------------------------------------------------


def _is_int(value):
    return type(value) is int


def _reject_duplicate_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise DuplicateKeyError(key)
        result[key] = value
    return result


def _reject_non_finite(text):
    raise NonFiniteNumberError(text)


def _check_finite(value):
    if isinstance(value, float) and not math.isfinite(value):
        raise NonFiniteNumberError("non-finite number")
    if isinstance(value, dict):
        for item in value.values():
            _check_finite(item)
    elif isinstance(value, list):
        for item in value:
            _check_finite(item)


def _json_object_end(data):
    """Index just past the first complete top-level JSON object, or None."""
    depth = 0
    in_string = False
    escape = False
    started = False
    for index, byte in enumerate(data):
        char = chr(byte)
        if in_string:
            if escape:
                escape = False
            elif char == "\\":
                escape = True
            elif char == '"':
                in_string = False
            continue
        if char == '"':
            in_string = True
        elif char in "{[":
            depth += 1
            started = True
        elif char in "}]":
            depth -= 1
            if started and depth == 0:
                return index + 1
        elif char in " \t\r\n":
            continue
        elif not started:
            # An old/unknown non-object frame: stop after the first chunk.
            return len(data)
    return None


def read_request_bytes(limit=MAX_REQUEST_BYTES):
    stream = getattr(sys.stdin, "buffer", sys.stdin)
    read_one = getattr(stream, "read1", None)
    data = bytearray()
    while True:
        if read_one is not None:
            chunk = read_one(READ_CHUNK)
        else:
            read_pos = getattr(stream, "tell", None)
            if read_pos is not None:
                chunk = stream.read(1)
            else:
                chunk = stream.read(READ_CHUNK)
        if not chunk:
            break
        if isinstance(chunk, str):
            chunk = chunk.encode("utf-8")
        data.extend(chunk)
        if len(data) > limit:
            raise RequestTooLargeError("request exceeds %d bytes" % limit)
        stripped = bytes(data).lstrip()
        if stripped and not stripped.startswith(b"{"):
            # Old/unknown non-object frame: do not wait for more input.
            end = _json_object_end(bytes(data))
            if end is not None:
                break
            continue
        end = _json_object_end(bytes(data))
        if end is not None and end <= len(data):
            # Complete object present; stop without requiring stream EOF.
            break
    return bytes(data)


def parse_request_object(data):
    if len(data) > MAX_REQUEST_BYTES:
        raise RequestTooLargeError("request exceeds %d bytes" % MAX_REQUEST_BYTES)
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise FrameError("invalid UTF-8")
    try:
        value = json.loads(
            text,
            object_pairs_hook=_reject_duplicate_keys,
            parse_constant=_reject_non_finite,
        )
        _check_finite(value)
    except DuplicateKeyError:
        raise RequestRejected("duplicate_key")
    except NonFiniteNumberError:
        raise RequestRejected("invalid_number")
    except json.JSONDecodeError:
        raise FrameError("invalid JSON")
    if not isinstance(value, dict):
        raise FrameError("request must be a JSON object")
    return value


def make_result(
    status,
    code,
    *,
    records=(),
    observed_at=None,
    parser_version=PARSER_VERSION,
    remote_cost=0,
    warnings=None,
    sacct_field_variant=None,
):
    result = {
        "status": status,
        "code": code,
        "records": list(records),
        "observed_at": observed_at,
        "parser_version": parser_version,
        "remote_cost": int(remote_cost),
    }
    if warnings:
        result["warnings"] = list(warnings)[:MAX_ROW_WARNINGS]
    if sacct_field_variant is not None:
        result["sacct_field_variant"] = sacct_field_variant
    return result


def _encode_result(result):
    payload = json.dumps(
        result, ensure_ascii=False, separators=(",", ":"), sort_keys=True
    )
    return (payload + "\n").encode("utf-8")


def _truncated_oversize_result(result):
    return make_result(
        "truncated",
        "output_truncated",
        parser_version=result.get("parser_version", PARSER_VERSION),
        remote_cost=result.get("remote_cost", 0),
    )


def _bound_result(result):
    if len(_encode_result(result)) <= MAX_RESPONSE_BYTES:
        return result
    return _truncated_oversize_result(result)


def emit_result(result):
    data = _encode_result(result)
    if len(data) > MAX_RESPONSE_BYTES:
        data = _encode_result(_truncated_oversize_result(result))
    stream = getattr(sys.stdout, "buffer", None)
    if stream is not None:
        stream.write(data)
        stream.flush()
    else:  # pragma: no cover - exotic embedded stdout
        sys.stdout.write(data.decode("utf-8"))
        sys.stdout.flush()


def _require_keys(obj, allowed, required=()):
    unknown = sorted(set(obj) - set(allowed))
    if unknown:
        raise RequestRejected("unknown_field")
    for key in required:
        if key not in obj:
            raise RequestRejected("missing_field")


def _validate_request_id(obj):
    request_id = obj.get("request_id")
    if not isinstance(request_id, str) or not _REQUEST_ID_RE.match(request_id):
        raise RequestRejected("invalid_request_id")
    return request_id


def _validate_optional_identifier(value, pattern, code):
    if value is None:
        return None
    if not isinstance(value, str) or not pattern.match(value):
        raise RequestRejected(code)
    return value


def _validate_plan_digest(value, *, required=False, code="invalid_plan_digest"):
    if value is None:
        if required:
            raise RequestRejected("missing_plan_digest")
        return None
    if not isinstance(value, str) or not _PLAN_DIGEST_RE.match(value):
        raise RequestRejected(code)
    return value


def _validate_runtime_text(value, code, pattern, max_len=256):
    if not isinstance(value, str):
        raise RequestRejected(code)
    if len(value) > max_len:
        raise RequestRejected(code)
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise RequestRejected(code)
    if not pattern.match(value):
        raise RequestRejected(code)
    return value


def _decode_base64_script(value):
    if not isinstance(value, str):
        raise RequestRejected("invalid_sbatch_script")
    if len(value) > MAX_SCRIPT_BYTES * 2:
        raise RequestRejected("invalid_sbatch_script")
    try:
        raw = value.encode("ascii")
        decoded = base64.b64decode(raw, validate=True)
    except (UnicodeEncodeError, ValueError, binascii.Error):
        raise RequestRejected("invalid_sbatch_script")
    if not decoded or len(decoded) > MAX_SCRIPT_BYTES:
        raise RequestRejected("invalid_sbatch_script")
    if b"\x00" in decoded:
        raise RequestRejected("invalid_sbatch_script")
    try:
        text = decoded.decode("utf-8")
    except UnicodeDecodeError:
        raise RequestRejected("invalid_sbatch_script")
    for line in text.splitlines():
        stripped = line.lstrip(" \t").upper()
        if (
            stripped.startswith("#SBATCH")
            or stripped.startswith("#PBS")
            or stripped.startswith("#BSUB")
        ):
            raise RequestRejected("prohibited_script_directive")
    return decoded


# ---------------------------------------------------------------------------
# Scheduler output parsing
# ---------------------------------------------------------------------------


def _split_records(text):
    if text == "":
        return []
    if text.endswith("\n"):
        text = text[:-1]
    lines = text.split("\n")
    for line in lines:
        if line == "":
            raise ParserError("blank record line")
    return lines


def _split_records_isolated(text):
    """Split records for per-row parsers (blank lines become skipped rows)."""
    if text == "":
        return []
    if text.endswith("\n"):
        text = text[:-1]
    return text.split("\n")


def _has_control_characters(text, allowed=""):
    for ch in text:
        if ord(ch) < 0x20 and ch != "\n" and ch not in allowed:
            return True
        if ord(ch) == 0x7F:
            return True
    return False


def _parse_nonnegative_int(text, field):
    if not isinstance(text, str) or not re.match(r"^[0-9]{1,18}$", text):
        raise ParserError("invalid integer for %s" % field)
    return int(text)


def _parse_positive_int(text, field):
    value = _parse_nonnegative_int(text, field)
    if value <= 0:
        raise ParserError("non-positive integer for %s" % field)
    return value


def parse_time_minutes(text):
    """Parse a Slurm time string into whole minutes, or raise ParserError.

    Slurm accepts ``minutes``, ``minutes:seconds``, ``hours:minutes:seconds``
    and the day forms ``days-hours``, ``days-hours:minutes`` and
    ``days-hours:minutes:seconds``.  In the day forms the post-dash fields are
    hours (optionally hours:minutes[:seconds]), never minutes:seconds.  A
    single minute field may exceed 59; colon-separated minute/second fields
    must stay below 60.  Non-zero seconds cannot be represented as whole
    minutes and are rejected rather than silently truncated.
    """
    if not isinstance(text, str):
        raise ParserError("time must be a string")
    value = text.strip()
    if not value:
        raise ParserError("empty time")
    days = 0
    has_days = "-" in value
    if has_days:
        left, _, right = value.partition("-")
        days = _parse_nonnegative_int(left, "time days")
        value = right
    parts = value.split(":")
    if len(parts) > 3:
        raise ParserError("invalid time")
    if has_days:
        if len(parts) == 1:
            hours = _parse_nonnegative_int(parts[0], "time hours")
            minutes = 0
            seconds = 0
        elif len(parts) == 2:
            hours = _parse_nonnegative_int(parts[0], "time hours")
            minutes = _parse_nonnegative_int(parts[1], "time minutes")
            seconds = 0
        else:
            hours = _parse_nonnegative_int(parts[0], "time hours")
            minutes = _parse_nonnegative_int(parts[1], "time minutes")
            seconds = _parse_nonnegative_int(parts[2], "time seconds")
        if minutes >= 60 or seconds >= 60:
            raise ParserError("time component out of range")
    else:
        if len(parts) == 1:
            hours = 0
            minutes = _parse_nonnegative_int(parts[0], "time minutes")
            seconds = 0
        elif len(parts) == 2:
            hours = 0
            minutes = _parse_nonnegative_int(parts[0], "time minutes")
            seconds = _parse_nonnegative_int(parts[1], "time seconds")
            if seconds >= 60:
                raise ParserError("time component out of range")
        else:
            hours = _parse_nonnegative_int(parts[0], "time hours")
            minutes = _parse_nonnegative_int(parts[1], "time minutes")
            seconds = _parse_nonnegative_int(parts[2], "time seconds")
            if minutes >= 60 or seconds >= 60:
                raise ParserError("time component out of range")
    if seconds != 0:
        raise ParserError("lossy time conversion")
    return days * 1440 + hours * 60 + minutes


def parse_memory_mib(text):
    """Parse a Slurm memory value into an exact MiB Fraction."""
    if not isinstance(text, str):
        raise ParserError("memory must be string")
    value = text.strip()
    match = re.match(r"^([0-9]+)([KkMmGgTt])?(?:[Ii]?[Bb]?)?$", value)
    if not match:
        raise ParserError("invalid memory value")
    amount = int(match.group(1))
    unit = (match.group(2) or "M").lower()
    scale = {
        "k": fractions.Fraction(1, 1024),
        "m": fractions.Fraction(1, 1),
        "g": fractions.Fraction(1024, 1),
        "t": fractions.Fraction(1024 * 1024, 1),
    }[unit]
    return fractions.Fraction(amount, 1) * scale


_NODE_UNAVAILABLE_STATES = frozenset(
    {
        "down",
        "draining",
        "drained",
        "drain",
        "fail",
        "failing",
        "failed",
        "maint",
        "maintenance",
        "unknown",
        "future",
        "power_down",
        "power_up",
        "powered_down",
        "powering_down",
        "powering_up",
        "reboot",
        "reboot_requested",
        "reboot_issued",
        "boot",
        "blocked",
        "not_responding",
    }
)
_NODE_AVAILABLE_STATES = frozenset(
    {
        "idle",
        "mixed",
        "allocated",
        "alloc",
        "completing",
        "reserved",
        "busy",
        "planned",
        "degraded",
    }
)
_NODE_STATE_ALIASES = {
    "idle": "idle",
    "mix": "mixed",
    "mixed": "mixed",
    "alloc": "allocated",
    "allocated": "allocated",
    "comp": "completing",
    "completing": "completing",
    "down": "down",
    "drng": "draining",
    "drain": "draining",
    "draining": "draining",
    "drnd": "drained",
    "drained": "drained",
    "fail": "failing",
    "failing": "failing",
    "failed": "failing",
    "failg": "failing",
    "maint": "maint",
    "maintenance": "maint",
    "resv": "reserved",
    "reserved": "reserved",
    "unk": "unknown",
    "unknown": "unknown",
    "plnd": "planned",
    "planned": "planned",
    "future": "future",
    "futr": "future",
    "deg": "degraded",
    "degraded": "degraded",
    "pow_dn": "power_down",
    "power_down": "power_down",
    "pow_up": "power_up",
    "power_up": "power_up",
    "powered_dn": "powered_down",
    "powered_down": "powered_down",
    "pow_dl": "powering_down",
    "powring_dn": "powering_down",
    "powering_down": "powering_down",
    "powering_up": "powering_up",
    "reboot": "reboot",
    "reboot_requested": "reboot_requested",
    "reboot_issued": "reboot_issued",
    "boot": "boot",
    "blocked": "blocked",
    "block": "blocked",
    "busy": "busy",
}


#: Documented Slurm sinfo/squeue node-state suffixes mapped to bounded,
#: projection-safe flag words (the wire schema allows no '*', '~', etc.).
#: Slurm's node_states/sinfo table: '*' not responding, '~' powered off,
#: '#' powering up, '!' pending power down, '%' powering down,
#: '$' maintenance reservation, '@' pending reboot, '^' reboot issued,
#: '-' backfill planned, '?' degraded TRES.  Planned and degraded nodes
#: remain schedulable capacity and are not marked unavailable.
_NODE_STATE_SUFFIX_FLAGS = {
    "*": "not_responding",
    "~": "powered_off",
    "#": "powering_up",
    "!": "pending_power_down",
    "%": "powering_down",
    "$": "maintenance",
    "@": "pending_reboot",
    "^": "reboot_issued",
    "-": "planned",
    "?": "degraded",
}
_NODE_STATE_MARKER_CHARS = "".join(_NODE_STATE_SUFFIX_FLAGS)
_NODE_STATE_UNAVAILABLE_FLAGS = frozenset(
    {
        "not_responding",
        "powered_off",
        "powering_up",
        "pending_power_down",
        "powering_down",
        "maintenance",
        "pending_reboot",
        "reboot_issued",
    }
)


def _strip_node_state_segment(segment, *, is_base):
    """Return (segment_without_suffix, [safe marker flags])."""
    if not segment:
        raise ParserError(
            "invalid node state" if is_base else "invalid node state flag"
        )
    markers = []
    text = segment
    while text and text[-1] in _NODE_STATE_MARKER_CHARS:
        markers.append(_NODE_STATE_SUFFIX_FLAGS[text[-1]])
        text = text[:-1]
    if not text or not re.match(r"^[a-z0-9_]+$", text):
        raise ParserError(
            "invalid node state" if is_base else "invalid node state flag"
        )
    return text, markers


def normalize_node_state(raw):
    """Return (state, flags, unavailable) for a Slurm node state token."""
    if not isinstance(raw, str):
        raise ParserError("node state must be string")
    text = raw.strip()
    if not text:
        raise ParserError("empty node state")
    if len(text) > 64:
        raise ParserError("node state too long")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in text):
        raise ParserError("invalid node state")
    base_text = text.lower()
    segments = base_text.split("+")
    # Slurm emits ALLOCATED+ / ALLOC+ for an allocated node with completing
    # jobs.  Accept exactly one empty trailing segment as the completing flag
    # before suffix stripping and alias lookup; other empty segments remain
    # malformed.
    trailing_completing = len(segments) > 1 and segments[-1] == ""
    if trailing_completing:
        segments.pop()
    base_text, marker_flags = _strip_node_state_segment(
        segments[0], is_base=True
    )
    flags = list(marker_flags)
    for segment in segments[1:]:
        flag, markers = _strip_node_state_segment(segment, is_base=False)
        flags.append(flag)
        flags.extend(markers)
    if trailing_completing:
        flags.append("completing")
    if len(flags) > 16:
        raise ParserError("too many node state flags")
    state = _NODE_STATE_ALIASES.get(base_text, base_text)
    unavailable = (
        state in _NODE_UNAVAILABLE_STATES
        or state not in _NODE_AVAILABLE_STATES
        or any(
            flag in _NODE_UNAVAILABLE_STATES
            or flag in _NODE_STATE_UNAVAILABLE_FLAGS
            for flag in flags
        )
    )
    return state, flags, unavailable


def normalize_partition_state(raw):
    if not isinstance(raw, str):
        raise ParserError("partition state must be string")
    text = raw.strip().lower()
    if not text:
        raise ParserError("empty partition state")
    while text and text[-1] in _NODE_STATE_MARKER_CHARS:
        text = text[:-1]
    aliases = {
        "up": "up",
        "down": "down",
        "drain": "draining",
        "draining": "draining",
        "drng": "draining",
        "inactive": "inactive",
        "inact": "inactive",
        "fail": "failing",
        "failing": "failing",
        "unknown": "unknown",
    }
    state = aliases.get(text)
    if state is None:
        if not re.match(r"^[a-z0-9_]+$", text):
            raise ParserError("invalid partition state")
        state = text
    return state, state != "up"


def _split_top_level_commas(text, *, field, max_items=64, max_len=256):
    """Split comma-separated entries outside parentheses, bounded."""
    if len(text) > max_len:
        raise ParserError("%s too long" % field)
    entries = []
    start = 0
    depth = 0
    for index, ch in enumerate(text):
        if ch == "(":
            depth += 1
            if depth > 2:
                raise ParserError("invalid %s parentheses" % field)
        elif ch == ")":
            depth -= 1
            if depth < 0:
                raise ParserError("unmatched %s parenthesis" % field)
        elif ch == "," and depth == 0:
            entry = text[start:index].strip()
            if not entry:
                raise ParserError("empty %s entry" % field)
            entries.append(entry)
            if len(entries) > max_items:
                raise ParserError("too many %s entries" % field)
            start = index + 1
    if depth:
        raise ParserError("unterminated %s parenthesis" % field)
    last = text[start:].strip()
    if not last:
        raise ParserError("empty %s entry" % field)
    entries.append(last)
    if len(entries) > max_items:
        raise ParserError("too many %s entries" % field)
    return entries


def _parse_gres_token(entry):
    """Return (kind, type_or_None, count) for one GRES entry."""
    token = entry.strip()
    if not token:
        raise ParserError("empty gres entry")
    if "(" in token or ")" in token:
        if (
            not token.endswith(")")
            or token.count("(") != 1
            or token.count(")") != 1
        ):
            raise ParserError("malformed gres entry")
        prefix, _, suffix = token.partition("(")
        suffix = suffix[:-1].strip()
        if not re.match(r"^[A-Za-z0-9_.:;=,+-]{0,64}$", suffix):
            raise ParserError("malformed gres entry")
        token = prefix.strip()
    if not token:
        raise ParserError("empty gres entry")
    parts = token.split(":")
    kind = parts[0]
    if not re.match(r"^[A-Za-z0-9_.-]+$", kind):
        raise ParserError("malformed gres entry")
    gpu_type = None
    count = 1
    if len(parts) == 1:
        pass
    elif len(parts) == 2:
        if re.match(r"^[0-9]+$", parts[1]):
            count = int(parts[1])
        elif re.match(r"^[A-Za-z0-9_.-]+$", parts[1]):
            gpu_type = parts[1]
        else:
            raise ParserError("malformed gres entry")
    elif len(parts) == 3:
        if not re.match(r"^[A-Za-z0-9_.-]+$", parts[1]) or not re.match(
            r"^[0-9]+$", parts[2]
        ):
            raise ParserError("malformed gres entry")
        gpu_type = parts[1]
        count = int(parts[2])
    else:
        raise ParserError("malformed gres entry")
    return kind, gpu_type, count


def parse_gres(raw):
    """Return (raw_text, gpus, gpu_count) for a Slurm %G value."""
    if not isinstance(raw, str):
        raise ParserError("gres must be string")
    text = raw.strip()
    if text in ("", "(null)", "N/A"):
        return "", [], 0
    gpus = []
    total = 0
    for entry in _split_top_level_commas(text, field="gres"):
        kind, gpu_type, count = _parse_gres_token(entry)
        if kind.lower() != "gpu":
            continue
        gpus.append({"type": gpu_type, "count": count})
        total += count
    return text, gpus, total


def parse_features(raw):
    if not isinstance(raw, str):
        raise ParserError("features must be string")
    text = raw.strip()
    if text in ("", "(null)"):
        return []
    features = []
    for item in _split_top_level_commas(
        text, field="features", max_items=128
    ):
        feature = item.strip()
        if not feature or not _FEATURE_RE.match(feature):
            raise ParserError("malformed feature")
        features.append(feature)
    return features


def parse_partition_time_limit(raw):
    if not isinstance(raw, str):
        raise ParserError("time limit must be string")
    text = raw.strip()
    if not text:
        raise ParserError("empty time limit")
    if text.lower() in ("infinite", "unlimited", "none"):
        return None, True
    return parse_time_minutes(text), False


def _validate_partition_field(
    raw, field, *, allow_empty=False, strip_star=False
):
    """Validate a bounded single partition or comma-separated partition list."""
    if not isinstance(raw, str):
        raise ParserError("%s must be string" % field)
    text = raw.strip()
    if strip_star:
        text = text.rstrip("*")
    if not text:
        if allow_empty:
            return ""
        raise ParserError("invalid %s" % field)
    if len(text) > 256:
        raise ParserError("%s too long" % field)
    parts = text.split(",")
    if len(parts) > MAX_PARTITION_LIST_ITEMS:
        raise ParserError("too many %s entries" % field)
    for part in parts:
        if not part or not _IDENT_RE.match(part):
            raise ParserError("invalid %s" % field)
    return ",".join(parts)


def _split_delimited_fields(line, delimiter, expected, label):
    fields = line.split(delimiter)
    if len(fields) != expected:
        raise ParserError("%s row has %d fields" % (label, len(fields)))
    for field in fields:
        if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in field):
            raise ParserError("control character in %s row" % label)
    return fields


def _parse_sinfo_row(line):
    fields = line.split("|")
    if len(fields) != 10:
        raise ParserError("sinfo row has %d fields" % len(fields))
    (
        node_raw,
        partition_raw,
        avail_raw,
        limit_raw,
        nodes_raw,
        state_raw,
        cpus_raw,
        memory_raw,
        gres_raw,
        features_raw,
    ) = fields
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in line):
        raise ParserError("control character in sinfo row")
    partition = _validate_partition_field(
        partition_raw, "partition name", strip_star=True
    )
    node = node_raw.strip()
    if not node or not _SAFE_WORD_RE.match(node):
        raise ParserError("invalid node name")
    partition_state, partition_unavailable = normalize_partition_state(
        avail_raw
    )
    time_limit, time_unlimited = parse_partition_time_limit(limit_raw)
    # ``sinfo -N`` reports the per-row node count (always 1), never the
    # partition total; validate the field but derive the partition node count
    # from the distinct node rows below.
    _parse_nonnegative_int(nodes_raw.strip(), "partition nodes")
    state, flags, unavailable = normalize_node_state(state_raw)
    cpus = _parse_positive_int(cpus_raw.strip(), "cpus")
    memory_text = memory_raw.strip()
    if memory_text == "":
        memory_mib = None
    else:
        memory_mib = _parse_nonnegative_int(memory_text, "memory")
    gres_text, gpus, gpu_count = parse_gres(gres_raw)
    features = parse_features(features_raw)
    return {
        "partition": partition,
        "node": node,
        "state": state,
        "state_flags": flags,
        "unavailable": unavailable,
        "cpus": cpus,
        "memory_mib": memory_mib,
        "gres": gres_text,
        "gpus": gpus,
        "gpu_count": gpu_count,
        "features": features,
        "partition_state": partition_state,
        "partition_unavailable": partition_unavailable,
        "partition_time_limit_minutes": time_limit,
        "partition_time_limit_unlimited": time_unlimited,
        "partition_node_count": 0,
    }


def parse_sinfo_rows(text, *, warnings=None):
    """Parse fixed ``sinfo -N`` rows with bounded per-row isolation.

    Malformed rows are skipped with a warning, but an all-malformed page,
    too many malformed rows, or repeated ``(partition, node)`` rows still fail
    closed.
    """
    rows = []
    seen = {}
    skipped = 0
    for index, line in enumerate(_split_records_isolated(text), 1):
        try:
            row = _parse_sinfo_row(line)
        except ParserError:
            skipped += 1
            if skipped > MAX_ROW_SKIPS:
                raise ParserError("too many malformed sinfo rows")
            if warnings is not None and len(warnings) < MAX_ROW_WARNINGS:
                warnings.append("skipped_malformed_sinfo_row_%d" % index)
            continue
        key = (row["partition"], row["node"])
        if key in seen:
            raise ParserError("duplicate node row")
        seen[key] = row
        rows.append(row)
    if skipped and not rows:
        raise ParserError("no valid sinfo rows")
    # ``-N`` emits one row per node-partition pair, so distinct nodes per
    # partition give the partition node count that non-``-N`` %D reports.
    partition_nodes = {}
    for row in rows:
        partition_nodes.setdefault(row["partition"], set()).add(row["node"])
    for row in rows:
        row["partition_node_count"] = len(partition_nodes[row["partition"]])
    return rows


def _validate_nodes_row_line(line):
    """Reject delimiter/control characters before splitting node fields."""
    if line.count("|") != NODES_SINFO_FORMAT.count("|"):
        raise ParserError(
            "nodes row has %d fields" % (line.count("|") + 1)
        )
    for ch in line:
        if ch == "|":
            continue
        code = ord(ch)
        if (
            code < 0x20
            or 0x7F <= code <= 0x9F
            or unicodedata.category(ch) in ("Cc", "Cf", "Cs", "Zl", "Zp")
        ):
            raise ParserError("invalid character in nodes row")


def _parse_nodes_row(line):
    _validate_nodes_row_line(line)
    fields = line.split("|")
    if len(fields) != 9:
        raise ParserError("nodes row has %d fields" % len(fields))
    (
        node_raw,
        partition_raw,
        avail_raw,
        state_raw,
        reason_raw,
        cpus_raw,
        memory_raw,
        gres_raw,
        features_raw,
    ) = fields
    partition = _validate_partition_field(
        partition_raw, "partition name", strip_star=True
    )
    if "," in partition:
        raise ParserError("invalid partition name")
    node = node_raw.strip()
    if not node or not _SAFE_WORD_RE.match(node):
        raise ParserError("invalid node name")
    partition_state, partition_unavailable = normalize_partition_state(
        avail_raw
    )
    state, flags, unavailable = normalize_node_state(state_raw)
    reason = _normalize_reason(reason_raw, unwrap=True)
    cpus = _parse_positive_int(cpus_raw.strip(), "cpus")
    memory_text = memory_raw.strip()
    if memory_text == "":
        memory_mib = None
    else:
        memory_mib = _parse_nonnegative_int(memory_text, "memory")
    gres_text, gpus, gpu_count = parse_gres(gres_raw)
    features = parse_features(features_raw)
    return {
        "partition": partition,
        "node": node,
        "state": state,
        "state_flags": flags,
        "unavailable": unavailable,
        "reason": reason,
        "cpus": cpus,
        "memory_mib": memory_mib,
        "gres": gres_text,
        "gpus": gpus,
        "gpu_count": gpu_count,
        "features": features,
        "partition_state": partition_state,
        "partition_unavailable": partition_unavailable,
    }


def parse_nodes_rows(text):
    """Parse fixed per-node ``sinfo -N -p`` rows fail-closed.

    Every row must be well-formed; malformed rows and wrong field counts
    raise instead of producing a partial page.  Repeated ``(partition, node)``
    rows (identical or conflicting) also fail closed.
    """
    rows = []
    seen = {}
    for line in _split_records_isolated(text):
        row = _parse_nodes_row(line)
        key = (row["partition"], row["node"])
        if key in seen:
            raise ParserError("duplicate node row")
        seen[key] = row
        rows.append(row)
    rows.sort(key=lambda row: (row["partition"], row["node"]))
    return rows


def _sanitize_text_field(value, field):
    if not isinstance(value, str):
        raise ParserError("%s must be string" % field)
    if len(value) > 256:
        raise ParserError("%s too long" % field)
    for ch in value:
        code = ord(ch)
        if (
            code < 0x20
            or code == 0x7F
            or unicodedata.category(ch) in ("Cc", "Cf")
        ):
            raise ParserError("control character in %s" % field)
    return value


def _parse_state_token(raw, field="state"):
    state = _sanitize_text_field(raw.strip(), field).strip()
    if not state or not re.match(r"^[A-Za-z0-9_+.-]+(?: .*)?$", state):
        raise ParserError("invalid %s" % field)
    return state, normalize_scheduler_state(state), scheduler_state_class(state)


REASON_MAX_LENGTH = 128
_REASON_RE = re.compile(r"^[A-Za-z0-9_.:+@ ,()/\[\]-]{1,128}$")
_REASON_NULL_TOKENS = ("none", "(null)", "n/a")


def _validate_reason_characters(value, field="reason"):
    if not isinstance(value, str):
        raise ParserError("%s must be string" % field)
    for ch in value:
        code = ord(ch)
        if (
            code < 0x20
            or 0x7F <= code <= 0x9F
            or unicodedata.category(ch) in ("Cc", "Cf", "Cs", "Zl", "Zp")
        ):
            raise ParserError("control character in %s" % field)
    return value


def _normalize_reason(raw, *, unwrap=False):
    """Apply the one shared reason rule: controls, 128 cap, null tokens."""
    if not isinstance(raw, str):
        raise ParserError("reason must be string")
    _validate_reason_characters(raw, "reason")
    text = raw.strip()
    if not text or text.lower() in _REASON_NULL_TOKENS:
        return None
    if len(text) > REASON_MAX_LENGTH:
        raise ParserError("reason too long")
    if unwrap and text.startswith("(") and text.endswith(")"):
        inner = text[1:-1].strip()
        if "(" not in inner and ")" not in inner:
            text = inner
            if not text or text.lower() in _REASON_NULL_TOKENS:
                return None
    if not _REASON_RE.match(text):
        raise ParserError("invalid reason")
    return text


def _parse_reason_field(raw):
    return _normalize_reason(raw, unwrap=True)


def _require_plain_job_id(raw, field):
    jobid, is_plain = parse_scheduler_job_id(raw, field=field)
    return jobid, is_plain


def _squeue_line_mentions_scheduler_id(line, protected_scheduler_id):
    """True only when the first (job-id) field matches the protected id.

    A short protected id must not be treated as managed merely because its
    digits appear in a timestamp, comment, or another job's longer id.  Exact
    plain ids and array/step prefixes of the delimited job-id field count.
    """
    if not protected_scheduler_id:
        return False
    jobid_field = line.split(SQUEUE_DELIMITER, 1)[0].strip()
    if jobid_field == protected_scheduler_id:
        return True
    return any(
        jobid_field.startswith(protected_scheduler_id + sep)
        for sep in ("_", ".", "[", "+")
    )


def _parse_squeue_row(line, *, protected_scheduler_id=None):
    fields = _split_delimited_fields(
        line, SQUEUE_DELIMITER, 12, "squeue"
    )
    (
        jobid_raw,
        state_raw,
        partition_raw,
        name,
        user,
        cpus,
        nodes,
        elapsed,
        reason_raw,
        nodelist_raw,
        start_raw,
        comment_raw,
    ) = fields
    jobid, is_plain = parse_scheduler_job_id(jobid_raw, field="job id")
    if not is_plain:
        # Unrelated valid array/step rows are not managed numeric ids.  Keep
        # rows that carry managed identity so verification still fails closed.
        if BINDING_JOB_NAME_PREFIX not in line and not (
            _squeue_line_mentions_scheduler_id(
                line, protected_scheduler_id
            )
        ):
            return None
    state, normalized_state, state_class = _parse_state_token(
        state_raw.strip(), "state"
    )
    partition = _validate_partition_field(
        partition_raw, "job partition", strip_star=True
    )
    name = _sanitize_text_field(name.strip(), "job name")
    user = user.strip()
    if not user or not _USER_RE.match(user):
        raise ParserError("invalid job user")
    cpus_value = _parse_nonnegative_int(cpus.strip(), "cpus")
    nodes_value = _parse_nonnegative_int(nodes.strip(), "nodes")
    elapsed = _sanitize_text_field(elapsed.strip(), "elapsed")
    if not re.match(r"^[0-9:-]+$", elapsed):
        raise ParserError("invalid elapsed time")
    reason = _parse_reason_field(reason_raw)
    nodelist = validate_slurm_nodelist(nodelist_raw)
    start_text = _sanitize_text_field(start_raw.strip(), "start time")
    estimated_start = normalize_scheduler_timestamp(start_text)
    comment = _sanitize_text_field(comment_raw.strip(), "comment")
    return {
        "source": "squeue",
        "scheduler_id": jobid,
        "state": state,
        "normalized_state": normalized_state,
        "state_class": state_class,
        "partition": partition,
        "job_name": name,
        "user": user,
        "cpus": cpus_value,
        "nodes": nodes_value,
        "time": elapsed,
        "nodelist": nodelist,
        "reason": reason,
        "estimated_start": estimated_start,
        "comment": comment,
    }


def parse_squeue_rows(text, *, warnings=None, protected_scheduler_id=None):
    rows = []
    skipped = 0
    for index, line in enumerate(_split_records_isolated(text), 1):
        try:
            row = _parse_squeue_row(
                line, protected_scheduler_id=protected_scheduler_id
            )
        except ParserError:
            if BINDING_JOB_NAME_PREFIX in line or (
                _squeue_line_mentions_scheduler_id(
                    line, protected_scheduler_id
                )
            ):
                raise ParserError("managed squeue row malformed")
            skipped += 1
            if skipped > MAX_ROW_SKIPS:
                raise ParserError("too many malformed squeue rows")
            if warnings is not None and len(warnings) < MAX_ROW_WARNINGS:
                warnings.append("skipped_malformed_squeue_row_%d" % index)
            continue
        if row is not None:
            rows.append(row)
    if skipped and not rows:
        raise ParserError("no valid squeue rows")
    return rows


def _sacct_variant_spec(variant=None):
    key = _SACCT_ACTIVE_VARIANT if variant is None else variant
    spec = SACCT_VARIANTS.get(key)
    if spec is None:
        raise ParserError("invalid sacct field variant")
    fields = spec["fields"]
    return key, spec, fields


def _sacct_row_mentions_managed(
    line,
    fields,
    *,
    variant=None,
    managed_job_id=None,
    protected_scheduler_id=None,
):
    """Whether a parsed sacct row claims the managed binding identity."""
    _key, _spec, expected_fields = _sacct_variant_spec(variant)
    jobid_field = fields[expected_fields.index("JobID")].strip()
    job_name = fields[expected_fields.index("JobName")].strip()
    if protected_scheduler_id and (
        jobid_field == protected_scheduler_id
        or any(
            jobid_field.startswith(protected_scheduler_id + sep)
            for sep in ("_", ".", "[", "+")
        )
    ):
        return True
    if BINDING_JOB_NAME_PREFIX in line:
        return True
    if managed_job_id and (
        job_name == managed_job_id
        or job_name == _binding_expected_job_name(managed_job_id)
    ):
        return True
    return False


def _sacct_line_mentions_managed(
    line,
    *,
    managed_job_id=None,
    protected_scheduler_id=None,
):
    """Whether any pipe token of a raw sacct row names the managed binding.

    Malformed rows are only skipped when they cannot be the managed job, so a
    shifted JobName or protected scheduler id still fails closed even when the
    pipe-split field count is wrong.
    """
    fields = [part.strip() for part in line.split("|")]
    jobid_field = fields[0]
    if protected_scheduler_id and (
        jobid_field == protected_scheduler_id
        or any(
            jobid_field.startswith(protected_scheduler_id + sep)
            for sep in ("_", ".", "[")
        )
    ):
        return True
    if BINDING_JOB_NAME_PREFIX in line:
        return True
    if managed_job_id:
        names = {managed_job_id}
        expected = _binding_expected_job_name(managed_job_id)
        if expected is not None:
            names.add(expected)
        if any(field in names for field in fields):
            return True
    return False


def _validate_sacct_row_line(line, field_count):
    """Reject delimiter/control/bidi characters before splitting fields."""
    if line.count("|") != field_count - 1:
        raise ParserError(
            "sacct row has %d fields" % (line.count("|") + 1)
        )
    for ch in line:
        if ch == "|":
            continue
        code = ord(ch)
        if (
            code < 0x20
            or 0x7F <= code <= 0x9F
            or unicodedata.category(ch) in ("Cc", "Cf", "Cs", "Zl", "Zp")
        ):
            raise ParserError("control character in sacct row")


def _parse_sacct_row(
    line,
    *,
    variant=None,
    managed_job_id=None,
    protected_scheduler_id=None,
):
    key, spec, expected_fields = _sacct_variant_spec(variant)
    field_count = len(expected_fields)
    _validate_sacct_row_line(line, field_count)
    fields = line.split("|")
    if len(fields) != field_count:
        raise ParserError("sacct row has %d fields" % len(fields))
    (
        jobid_raw,
        state_raw,
        partition,
        account,
        user,
        elapsed,
        exitcode,
        start,
        end,
        submit,
        job_name,
        comment,
        cluster_raw,
        node_list_raw,
        derived_exit_code_raw,
        reason_raw,
    ) = (
        fields[0],
        fields[1],
        fields[2],
        fields[3],
        fields[4],
        fields[5],
        fields[6],
        fields[7],
        fields[8],
        fields[9],
        fields[10],
        fields[11],
        fields[12],
        fields[expected_fields.index("NodeList")],
        fields[expected_fields.index("DerivedExitCode")],
        fields[expected_fields.index("Reason")],
    )
    timed_out_raw = None
    if spec["has_timed_out"]:
        timed_out_raw = fields[expected_fields.index("TimedOut")]
    jobid, is_plain = parse_scheduler_job_id(
        jobid_raw, field="sacct job id"
    )
    if not is_plain:
        if _sacct_row_mentions_managed(
            line,
            fields,
            variant=key,
            managed_job_id=managed_job_id,
            protected_scheduler_id=protected_scheduler_id,
        ):
            raise ParserError(
                "managed sacct row has non-numeric scheduler id"
            )
        return None
    state, normalized_state, state_class = _parse_state_token(
        state_raw.strip(), "sacct state"
    )
    partition = _validate_partition_field(
        partition, "sacct partition", allow_empty=True, strip_star=True
    )
    account = _sanitize_text_field(account.strip(), "account")
    if account and not _IDENT_RE.match(account):
        raise ParserError("invalid sacct account")
    user = user.strip()
    if not user or not _USER_RE.match(user):
        raise ParserError("invalid sacct user")
    elapsed = _sanitize_text_field(elapsed.strip(), "elapsed")
    if not re.match(r"^[0-9:-]+$", elapsed):
        raise ParserError("invalid sacct elapsed")
    exitcode = _sanitize_text_field(exitcode.strip(), "exit code")
    if not re.match(r"^[0-9]{1,4}:[0-9]{1,4}$", exitcode):
        raise ParserError("invalid sacct exit code")
    start_value = normalize_scheduler_timestamp(
        _sanitize_text_field(start.strip(), "start")
    )
    end_value = normalize_scheduler_timestamp(
        _sanitize_text_field(end.strip(), "end")
    )
    submit_value = normalize_scheduler_timestamp(
        _sanitize_text_field(submit.strip(), "submit")
    )
    job_name = _sanitize_text_field(job_name.strip(), "job name")
    comment = _sanitize_text_field(comment.strip(), "comment")
    cluster = cluster_raw.strip()
    if cluster.lower() in ("", "(null)", "none", "n/a"):
        cluster = None
    if cluster is not None and not _IDENT_RE.match(cluster):
        raise ParserError("invalid sacct cluster")
    node_list = validate_slurm_nodelist(node_list_raw)
    if spec["has_timed_out"]:
        timed_out_text = timed_out_raw.strip()
        if timed_out_text == "":
            timed_out = None
        elif timed_out_text == "0":
            timed_out = False
        elif timed_out_text == "1":
            timed_out = True
        else:
            raise ParserError("invalid sacct timed out")
    else:
        timed_out = None
    derived_exit_code_text = derived_exit_code_raw.strip()
    if derived_exit_code_text == "":
        derived_exit_code = None
    elif re.match(r"^[0-9]{1,4}:[0-9]{1,4}$", derived_exit_code_text):
        derived_exit_code = derived_exit_code_text
    else:
        raise ParserError("invalid sacct derived exit code")
    reason = _parse_reason_field(reason_raw)
    row = {
        "source": "sacct",
        "scheduler_id": jobid,
        "state": state,
        "normalized_state": normalized_state,
        "state_class": state_class,
        "partition": partition or None,
        "account": account or None,
        "user": user,
        "elapsed": elapsed,
        "exit_code": exitcode,
        "start": start_value,
        "end": end_value,
        "submit": submit_value,
        "job_name": job_name,
        "comment": comment,
        "cluster": cluster,
        "node_list": node_list,
        "derived_exit_code": derived_exit_code,
        "reason": reason,
    }
    if spec["has_timed_out"]:
        row["timed_out"] = timed_out
    return row


def parse_sacct_rows(
    text,
    *,
    variant=None,
    managed_job_id=None,
    protected_scheduler_id=None,
    warnings=None,
):
    rows = []
    skipped = 0
    for index, line in enumerate(_split_records_isolated(text), 1):
        try:
            row = _parse_sacct_row(
                line,
                variant=variant,
                managed_job_id=managed_job_id,
                protected_scheduler_id=protected_scheduler_id,
            )
        except ParserError:
            if _sacct_line_mentions_managed(
                line,
                managed_job_id=managed_job_id,
                protected_scheduler_id=protected_scheduler_id,
            ):
                raise ParserError("managed sacct row malformed")
            skipped += 1
            if skipped > MAX_ROW_SKIPS:
                raise ParserError("too many malformed sacct rows")
            if warnings is not None and len(warnings) < MAX_ROW_WARNINGS:
                warnings.append("skipped_malformed_sacct_row_%d" % index)
            continue
        if row is not None:
            rows.append(row)
    if skipped and not rows:
        raise ParserError("no valid sacct rows")
    return rows


def _parse_squeue_binding_row(line, cluster):
    fields = _split_delimited_fields(
        line, SQUEUE_DELIMITER, 5, "squeue binding"
    )
    jobid, state_raw, partition_raw, job_name, user = fields
    jobid, _is_plain = parse_scheduler_job_id(jobid, field="job id")
    state, normalized_state, state_class = _parse_state_token(
        state_raw.strip(), "state"
    )
    partition = _validate_partition_field(
        partition_raw, "job partition", strip_star=True
    )
    job_name = _sanitize_text_field(job_name.strip(), "job name")
    user = user.strip()
    if not user or not _USER_RE.match(user):
        raise ParserError("invalid job user")
    return {
        "source": "squeue",
        "scheduler_id": jobid,
        "state": state,
        "normalized_state": normalized_state,
        "state_class": state_class,
        "partition": partition,
        "job_name": job_name,
        "user": user,
        "cluster": cluster,
    }


def _parse_squeue_binding_rows_report(text, *, cluster=None):
    if cluster is not None:
        if not isinstance(cluster, str) or not _IDENT_RE.match(cluster):
            raise ParserError("invalid cluster")
    rows = []
    skipped_lines = []
    skipped = 0
    for line in _split_records_isolated(text):
        try:
            row = _parse_squeue_binding_row(line, cluster)
        except ParserError:
            skipped += 1
            if skipped > MAX_ROW_SKIPS:
                raise ParserError("too many malformed squeue binding rows")
            skipped_lines.append(line)
            continue
        rows.append(row)
    if skipped and not rows:
        raise ParserError("no valid squeue binding rows")
    return rows, skipped_lines, skipped


def parse_squeue_binding_rows(text, *, cluster=None, warnings=None):
    """Parse the fixed binding-recovery squeue projection (own user only)."""
    rows, _skipped_lines, skipped = _parse_squeue_binding_rows_report(
        text, cluster=cluster
    )
    if warnings is not None and skipped:
        warnings.append("skipped_malformed_squeue_binding_rows_%d" % skipped)
    return rows


def _binding_skipped_row_mentions(
    line, *, scheduler_id=None, job_name=None
):
    stripped = line.strip()
    if not stripped:
        return False
    fields = [part.strip() for part in stripped.split(SQUEUE_DELIMITER)]
    for field in fields:
        if job_name and field == job_name:
            return True
        if scheduler_id and (
            field == scheduler_id
            or field.startswith(scheduler_id + "_")
            or field.startswith(scheduler_id + ".")
            or field.startswith(scheduler_id + "[")
            or field.startswith(scheduler_id + "+")
        ):
            return True
    return False


def _parse_sacct_binding_row(line):
    fields = line.split("|")
    if len(fields) != 10:
        raise ParserError("sacct binding row has %d fields" % len(fields))
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in line):
        raise ParserError("control character in sacct binding row")
    (
        jobid_raw,
        state_raw,
        partition,
        account,
        user,
        job_name,
        cluster_raw,
        submit,
        start,
        end,
    ) = fields
    jobid, _is_plain = parse_scheduler_job_id(
        jobid_raw, field="sacct job id"
    )
    state, normalized_state, state_class = _parse_state_token(
        state_raw.strip(), "sacct state"
    )
    partition = _validate_partition_field(
        partition, "sacct partition", allow_empty=True, strip_star=True
    )
    account = _sanitize_text_field(account.strip(), "account")
    if account and not _IDENT_RE.match(account):
        raise ParserError("invalid sacct account")
    user = user.strip()
    if not user or not _USER_RE.match(user):
        raise ParserError("invalid sacct user")
    job_name = _sanitize_text_field(job_name.strip(), "job name")
    cluster = cluster_raw.strip()
    if cluster.lower() in ("", "(null)", "none", "n/a"):
        cluster = None
    if cluster is not None and not _IDENT_RE.match(cluster):
        raise ParserError("invalid sacct cluster")
    submit_value = normalize_scheduler_timestamp(
        _sanitize_text_field(submit.strip(), "submit")
    )
    start_value = normalize_scheduler_timestamp(
        _sanitize_text_field(start.strip(), "start")
    )
    end_value = normalize_scheduler_timestamp(
        _sanitize_text_field(end.strip(), "end")
    )
    return {
        "source": "sacct",
        "scheduler_id": jobid,
        "state": state,
        "normalized_state": normalized_state,
        "state_class": state_class,
        "partition": partition or None,
        "account": account or None,
        "user": user,
        "job_name": job_name,
        "cluster": cluster,
        "submit": submit_value,
        "start": start_value,
        "end": end_value,
    }


def _sacct_binding_skipped_row_mentions(
    line, *, scheduler_id=None, job_name=None
):
    fields = [part.strip() for part in line.split("|")]
    if job_name and any(field == job_name for field in fields):
        return True
    if scheduler_id and (
        fields[0] == scheduler_id
        or any(
            fields[0].startswith(scheduler_id + sep)
            for sep in ("_", ".", "[")
        )
    ):
        return True
    return False


def parse_sacct_binding_rows(
    text,
    *,
    scheduler_id=None,
    job_name=None,
):
    """Parse the fixed binding-recovery sacct projection (own user only)."""
    rows = []
    skipped = 0
    for line in _split_records_isolated(text):
        try:
            row = _parse_sacct_binding_row(line)
        except ParserError:
            if _sacct_binding_skipped_row_mentions(
                line, scheduler_id=scheduler_id, job_name=job_name
            ):
                raise ParserError("managed sacct binding row malformed")
            skipped += 1
            if skipped > MAX_ROW_SKIPS:
                raise ParserError("too many malformed sacct binding rows")
            continue
        rows.append(row)
    if skipped and not rows:
        raise ParserError("no valid sacct binding rows")
    return rows


def parse_sacctmgr_rows(text):
    rows = []
    for line in _split_records(text):
        fields = line.split("|")
        if len(fields) != 6:
            raise ParserError("sacctmgr row has %d fields" % len(fields))
        user, account, partition, qos, default_qos, max_nodes_raw = fields
        user = user.strip()
        if not user or not _USER_RE.match(user):
            raise ParserError("invalid association user")
        account = _sanitize_text_field(account.strip(), "account")
        if not account or not _IDENT_RE.match(account):
            raise ParserError("invalid association account")
        partition = partition.strip().rstrip("*")
        if partition and not _IDENT_RE.match(partition):
            raise ParserError("invalid association partition")
        qos_text = _sanitize_text_field(qos.strip(), "qos")
        if qos_text and not re.match(
            r"^[A-Za-z0-9_.+-]+(?:,[A-Za-z0-9_.+-]+)*$", qos_text
        ):
            raise ParserError("invalid association qos")
        default_text = _sanitize_text_field(
            default_qos.strip(), "default qos"
        )
        if default_text and not _IDENT_RE.match(default_text):
            raise ParserError("invalid association default qos")
        max_text = max_nodes_raw.strip()
        if max_text.lower() in (
            "",
            "(null)",
            "none",
            "unlimited",
            "infinite",
            "-1",
        ):
            # sacctmgr prints an empty MaxNodes for unlimited associations.
            max_nodes = None
            max_unlimited = True
        else:
            max_nodes = _parse_nonnegative_int(
                max_text, "association max nodes"
            )
            max_unlimited = False
        rows.append(
            {
                "source": "sacctmgr",
                "user": user,
                "account": account,
                "partition": partition or None,
                "qos": qos_text or None,
                "default_qos": default_text or None,
                "max_nodes": max_nodes,
                "max_nodes_unlimited": max_unlimited,
            }
        )
    return rows


# ---------------------------------------------------------------------------
# Fixed subprocess execution
# ---------------------------------------------------------------------------


class CommandOutcome(object):
    __slots__ = (
        "status",
        "code",
        "returncode",
        "stdout",
        "stderr",
        "truncated",
        "timed_out",
    )

    def __init__(
        self,
        status,
        code="",
        returncode=None,
        output=b"",
        truncated=False,
        timed_out=False,
        *,
        stdout=None,
        stderr=b""
    ):
        self.status = status
        self.code = code
        self.returncode = returncode
        self.stdout = output if stdout is None else stdout
        self.stderr = b"" if stderr is None else stderr
        self.truncated = truncated
        self.timed_out = timed_out

    @property
    def output(self):
        """Compatibility alias: parseable command data is stdout only."""
        return self.stdout


_ACTIVE_PROCESS = None
_ACTIVE_LOCK = threading.Lock()


def _kill_group_quiet(pgid, sig):
    try:
        os.killpg(pgid, sig)
    except (ProcessLookupError, PermissionError, OSError):
        pass


def _terminate_group(proc):
    pgid = proc.pid
    _kill_group_quiet(pgid, signal.SIGTERM)
    try:
        proc.wait(timeout=KILL_GRACE_SECONDS)
    except subprocess.TimeoutExpired:
        pass
    # Kill anything left in the group even when the leader exited early, so a
    # background child of a scheduler wrapper cannot survive a timeout.
    _kill_group_quiet(pgid, signal.SIGKILL)
    try:
        proc.wait(timeout=1.0)
    except subprocess.TimeoutExpired:
        pass


def _signal_handler(signum, frame):
    proc = _ACTIVE_PROCESS
    if proc is not None:
        _kill_group_quiet(proc.pid, signal.SIGKILL)
        try:
            proc.wait(timeout=1.0)
        except subprocess.TimeoutExpired:
            pass
    os._exit(128 + signum)


def install_signal_handlers():
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            signal.signal(sig, _signal_handler)
        except (ValueError, OSError):  # pragma: no cover - non-main thread
            pass


def _validate_trusted_directory(path, env_name):
    """Reject symlinked, foreign-owned or writable trusted PATH components.

    Every component from ``/`` to ``path`` must be a real directory owned by
    root or the current user and must not be group/world writable.  A
    root-owned sticky ancestor (notably ``/tmp``) is allowed so temporary test
    and operator trees remain usable; the final PATH entry itself must never be
    group/world writable, sticky or not.  Components are checked with
    ``lstat`` and then reopened relative to the parent descriptor with
    ``O_NOFOLLOW|O_DIRECTORY`` and re-checked with ``fstat`` so a symlink at
    any level is rejected and metadata cannot change between the two checks.
    The validated path string is still consumed by PATH lookup afterwards; an
    unprivileged actor cannot replace a validated component because ownership
    and write-bit checks deny it, while same-uid or root races remain trusted.
    """
    parts = [part for part in path.split("/") if part]
    current_uid = os.getuid()

    def check(st, component, is_final):
        if stat.S_ISLNK(st.st_mode):
            raise ToolPathError(
                "%s must not contain symlinks: %s" % (env_name, component)
            )
        if not stat.S_ISDIR(st.st_mode):
            raise ToolPathError(
                "%s is not a directory: %s" % (env_name, component)
            )
        if st.st_uid not in (0, current_uid):
            raise ToolPathError(
                "%s must be owned by the current user or root: %s"
                % (env_name, component)
            )
        if st.st_mode & 0o022:
            if not (
                not is_final
                and st.st_uid == 0
                and (st.st_mode & stat.S_ISVTX)
            ):
                raise ToolPathError(
                    "%s must not be group or world writable: %s"
                    % (env_name, component)
                )

    current = ""
    if not parts:
        try:
            st = os.lstat("/")
        except OSError:
            raise ToolPathError("%s cannot be inspected" % env_name)
        check(st, "/", True)
    else:
        for index, part in enumerate(parts):
            current += "/" + part
            try:
                st = os.lstat(current)
            except FileNotFoundError:
                raise ToolPathError("%s is not a directory" % env_name)
            except OSError:
                raise ToolPathError("%s cannot be inspected" % env_name)
            check(st, current, index == len(parts) - 1)
    try:
        if os.path.realpath(path) != path:
            raise ToolPathError(
                "%s must not traverse symlinks" % env_name
            )
    except OSError:
        raise ToolPathError("%s cannot be inspected" % env_name)
    open_flags = (
        os.O_RDONLY
        | getattr(os, "O_DIRECTORY", 0)
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_CLOEXEC", 0)
    )
    try:
        fd = os.open(
            "/",
            os.O_RDONLY
            | getattr(os, "O_DIRECTORY", 0)
            | getattr(os, "O_CLOEXEC", 0),
        )
    except OSError:
        raise ToolPathError("%s cannot be inspected" % env_name)
    try:
        for index, part in enumerate(parts):
            try:
                next_fd = os.open(part, open_flags, dir_fd=fd)
            except FileNotFoundError:
                raise ToolPathError("%s is not a directory" % env_name)
            except OSError as exc:
                if getattr(exc, "errno", None) == errno.ELOOP:
                    raise ToolPathError(
                        "%s must not contain symlinks" % env_name
                    )
                raise ToolPathError("%s cannot be inspected" % env_name)
            try:
                fst = os.fstat(next_fd)
                check(
                    fst,
                    "/" + "/".join(parts[: index + 1]),
                    index == len(parts) - 1,
                )
            except BaseException:
                os.close(next_fd)
                raise
            os.close(fd)
            fd = next_fd
        if not parts:
            try:
                fst = os.fstat(fd)
            except OSError:
                raise ToolPathError("%s cannot be inspected" % env_name)
            check(fst, "/", True)
    finally:
        os.close(fd)


def _configured_tools_dir():
    tools_dir = os.environ.get(TOOLS_DIR_ENV)
    if tools_dir is None:
        return None
    if (
        not isinstance(tools_dir, str)
        or not tools_dir
        or not tools_dir.startswith("/")
        or "\x00" in tools_dir
        or ":" in tools_dir
        or "\n" in tools_dir
        or "\r" in tools_dir
    ):
        raise ToolPathError("invalid %s" % TOOLS_DIR_ENV)
    _validate_trusted_directory(tools_dir, TOOLS_DIR_ENV)
    return tools_dir


def _configured_site_path_dirs():
    raw = os.environ.get(HELPER_PATH_ENV)
    if raw is None:
        return []
    if (
        not isinstance(raw, str)
        or not raw
        or len(raw) > 4096
        or "\x00" in raw
        or "\n" in raw
        or "\r" in raw
    ):
        raise ToolPathError("invalid %s" % HELPER_PATH_ENV)
    result = []
    for part in raw.split(os.pathsep):
        if (
            not part
            or not part.startswith("/")
            or len(part) > 1024
            or not re.match(r"^/[A-Za-z0-9._/@+=-]*$", part)
            or any(seg in ("", ".", "..") for seg in part.split("/")[1:])
        ):
            raise ToolPathError("invalid %s" % HELPER_PATH_ENV)
        _validate_trusted_directory(part, HELPER_PATH_ENV)
        result.append(part)
    return result


def _configured_slurm_conf():
    raw = os.environ.get(SLURM_CONF_ENV)
    if raw is None:
        return None
    if (
        not isinstance(raw, str)
        or not raw
        or len(raw) > 1024
        or "\x00" in raw
        or "\n" in raw
        or "\r" in raw
        or not raw.startswith("/")
        or not re.match(r"^/[A-Za-z0-9._/@+=-]*$", raw)
        or raw.endswith("/")
        or "//" in raw
        or any(seg in ("", ".", "..") for seg in raw.split("/")[1:])
    ):
        raise ToolPathError("invalid %s" % SLURM_CONF_ENV)
    return raw


def _configured_scheduler_path():
    dirs = []
    tools_dir = _configured_tools_dir()
    if tools_dir is not None:
        dirs.append(tools_dir)
    dirs.extend(_configured_site_path_dirs())
    dirs.extend(SYSTEM_PATH_DIRS)
    deduped = []
    for entry in dirs:
        if entry not in deduped:
            deduped.append(entry)
    return os.pathsep.join(deduped)


def _configured_child_home():
    try:
        entry = pwd.getpwuid(os.getuid())
    except (KeyError, OSError):
        return None
    home = getattr(entry, "pw_dir", None)
    if (
        isinstance(home, str)
        and home.startswith("/")
        and len(home) <= 1024
        and "\x00" not in home
        and "\n" not in home
        and "\r" not in home
    ):
        return home
    return None


def _route_account_home():
    """Return the physical home directory of the route account, or None.

    ``DATA_PROBE`` reports this so the gateway can resolve symbolic
    ``container.host_home`` spellings against the remote route account home
    instead of expanding the gateway process environment's ``$HOME``.
    """
    home = _configured_child_home()
    if not isinstance(home, str):
        return None
    try:
        resolved = os.path.realpath(home)
    except (OSError, ValueError):
        return None
    if (
        not isinstance(resolved, str)
        or not resolved.startswith("/")
        or resolved == "/"
        or resolved.endswith("/")
        or "//" in resolved
        or any(
            part in ("", ".", "..")
            for part in resolved.split("/")[1:]
        )
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in resolved)
    ):
        return None
    try:
        encoded = resolved.encode("utf-8")
    except UnicodeEncodeError:
        return None
    if len(encoded) > 1024:
        return None
    return resolved


def build_clean_environment():
    """Return the fixed child environment allowlist.

    Scheduler children always run with ``TZ=UTC``.  Sites must validate with
    a bounded operator canary that local/zone-less ``sacct`` timestamps are
    rendered in UTC under this environment (the gateway rejects zone-less
    accounting evidence; the helper interprets zone-less helper output as
    UTC only at this documented boundary).  ``PATH`` keeps the trusted tools
    directory and configured site directories ahead of the fixed system
    directories; ``HOME`` is derived from the account database (never
    inherited) so batch jobs and container runtimes have a sane home.
    """
    env = {
        "PATH": _configured_scheduler_path(),
        "LANG": "C",
        "LC_ALL": "C",
        "TZ": "UTC",
    }
    home = _configured_child_home()
    if home is not None:
        env["HOME"] = home
    slurm_conf = _configured_slurm_conf()
    if slurm_conf is not None:
        env["SLURM_CONF"] = slurm_conf
    return env


def _run_subprocess(
    argv,
    *,
    env,
    cwd,
    timeout_s,
    max_output_bytes,
    stdin_data=None,
):
    global _ACTIVE_PROCESS
    try:
        proc = subprocess.Popen(
            argv,
            stdin=(
                subprocess.PIPE
                if stdin_data is not None
                else subprocess.DEVNULL
            ),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
            cwd=cwd,
            start_new_session=True,
            shell=False,
            close_fds=True,
            bufsize=0,
        )
    except OSError:
        return CommandOutcome("exec_error", "tool_unavailable")

    with _ACTIVE_LOCK:
        _ACTIVE_PROCESS = proc

    writer = None
    if stdin_data is not None:

        def _write_stdin():
            try:
                view = memoryview(stdin_data)
                while view:
                    written = proc.stdin.write(view)
                    if not written:
                        break
                    view = view[written:]
                proc.stdin.close()
            except (BrokenPipeError, OSError, ValueError):
                pass

        writer = threading.Thread(target=_write_stdin, daemon=True)
        writer.start()

    stdout_fd = proc.stdout.fileno()
    stderr_fd = proc.stderr.fileno()
    open_fds = {stdout_fd: "stdout", stderr_fd: "stderr"}
    chunks = {"stdout": [], "stderr": []}
    total = 0
    deadline = time.monotonic() + timeout_s
    timed_out = False
    truncated = False
    try:
        while open_fds:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timed_out = True
                break
            try:
                ready, _, _ = select.select(
                    list(open_fds), [], [], min(remaining, 0.2)
                )
            except (OSError, ValueError):
                break
            if not ready:
                continue
            for fd in ready:
                name = open_fds.get(fd)
                if name is None:
                    continue
                try:
                    chunk = os.read(fd, READ_CHUNK)
                except OSError:
                    chunk = b""
                if not chunk:
                    open_fds.pop(fd, None)
                    continue
                if total + len(chunk) > max_output_bytes:
                    truncated = True
                    break
                chunks[name].append(chunk)
                total += len(chunk)
            if truncated:
                break
        if truncated or timed_out:
            _terminate_group(proc)
        else:
            wait_remaining = max(0.0, deadline - time.monotonic())
            try:
                proc.wait(timeout=wait_remaining)
            except subprocess.TimeoutExpired:
                timed_out = True
                _terminate_group(proc)
    finally:
        with _ACTIVE_LOCK:
            _ACTIVE_PROCESS = None
        if writer is not None:
            writer.join(timeout=1.0)
        for stream in (proc.stdin, proc.stdout, proc.stderr):
            if stream is not None:
                try:
                    stream.close()
                except OSError:
                    pass
        if proc.poll() is None:
            _terminate_group(proc)

    stdout_data = b"".join(chunks["stdout"])
    stderr_data = b"".join(chunks["stderr"])
    if timed_out:
        return CommandOutcome(
            "timeout",
            "timeout",
            proc.returncode,
            b"",
            truncated=False,
            timed_out=True,
            stderr=b"",
        )
    if truncated:
        return CommandOutcome(
            "truncated",
            "output_truncated",
            proc.returncode,
            b"",
            truncated=True,
            timed_out=False,
            stderr=b"",
        )
    return CommandOutcome(
        "ok", "", proc.returncode, stdout_data, stderr=stderr_data
    )


def run_fixed_command(
    executable,
    args,
    *,
    timeout_s,
    max_output_bytes,
    stdin_data=None,
):
    if not isinstance(executable, str) or not re.match(
        r"^[a-z][a-z0-9_-]{0,31}$", executable
    ):
        raise RequestRejected("invalid_executable")
    if not isinstance(args, (list, tuple)) or not all(
        isinstance(item, str) for item in args
    ):
        raise RequestRejected("invalid_arguments")
    try:
        child_env = build_clean_environment()
        tools_dir = _configured_tools_dir()
    except ToolPathError:
        return CommandOutcome("exec_error", "tool_path_invalid")
    if tools_dir is not None:
        candidate = os.path.join(tools_dir, executable)
        if not os.path.isfile(candidate) or not os.access(candidate, os.X_OK):
            return CommandOutcome("exec_error", "tool_unavailable")
    return _run_subprocess(
        [executable] + list(args),
        env=child_env,
        cwd=os.path.dirname(os.path.abspath(__file__)),
        timeout_s=timeout_s,
        max_output_bytes=max_output_bytes,
        stdin_data=stdin_data,
    )


def _current_user():
    try:
        name = pwd.getpwuid(os.getuid()).pw_name
    except (KeyError, OSError):
        raise RequestRejected("user_unavailable")
    if not isinstance(name, str) or not _USER_RE.match(name):
        raise RequestRejected("user_unavailable")
    return name


def _decode_bounded_output(outcome, parser_version):
    """Return (decoded_text_or_None, failure_result_or_None)."""
    if outcome.status == "timeout":
        return None, make_result(
            "timeout", "timeout", parser_version=parser_version
        )
    if outcome.status == "truncated":
        return None, make_result(
            "truncated", "output_truncated", parser_version=parser_version
        )
    if outcome.status == "exec_error":
        code = outcome.code or "tool_unavailable"
        return None, make_result(
            "unavailable", code, parser_version=parser_version
        )
    try:
        text = outcome.stdout.decode("utf-8")
    except UnicodeDecodeError:
        return None, make_result(
            "inconclusive", "parser_error", parser_version=parser_version
        )
    allowed = (
        SQUEUE_DELIMITER
        if parser_version in (SQUEUE_PARSER, SQUEUE_BINDING_PARSER)
        else ""
    )
    if _has_control_characters(text, allowed):
        return None, make_result(
            "inconclusive", "parser_error", parser_version=parser_version
        )
    return text, None


def _sanitized_diagnostic_lines(text, limit=10):
    lines = []
    for raw in text.splitlines():
        raw = _ANSI_ESCAPE_RE.sub("", raw)
        clean = "".join(
            " " if ord(ch) < 0x20 or ord(ch) == 0x7F else ch for ch in raw
        ).strip()
        if not clean:
            continue
        if len(clean) > 240:
            clean = clean[:240]
        lines.append(clean)
        if len(lines) >= limit:
            break
    return lines


def _bounded_text(data, limit):
    if isinstance(data, str):
        text = data
    else:
        text = bytes(data or b"").decode("utf-8", "replace")
    return text[:limit]


def _outcome_diagnostics(outcome, *, include_stdout=False, limit=10):
    """Return bounded sanitized diagnostics from stderr (and optionally stdout)."""
    lines = []
    if include_stdout:
        lines.extend(
            _sanitized_diagnostic_lines(
                _bounded_text(outcome.stdout, 8192), limit=limit
            )
        )
        if len(lines) >= limit:
            return lines[:limit]
    lines.extend(
        _sanitized_diagnostic_lines(
            _bounded_text(outcome.stderr, 8192), limit=limit - len(lines)
        )
    )
    return lines[:limit]


def _stderr_indicates_permission_denied(outcome):
    text = _bounded_text(outcome.stderr, 2048)
    return re.search(
        r"(?i)\b(permission denied|access denied|not permitted|"
        r"operation not permitted|authentication failure)\b",
        text,
    ) is not None


def _is_squeue_missing_job(outcome, scheduler_id):
    """Recognize only squeue's bounded single-id invalid-job response."""
    if scheduler_id is None or outcome.returncode in (None, 0):
        return False
    if outcome.stdout.strip():
        return False
    text = _bounded_text(outcome.stderr, 1024).strip()
    if not text or len(text) > 256:
        return False
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if len(lines) != 1:
        return False
    line = lines[0]
    patterns = (
        r"^(?:slurm_load_jobs error|squeue: error):\s*"
        r"invalid job id specified\.?$",
        r"^(?:slurm_load_jobs error|squeue: error):\s*"
        r"invalid job id\s+[0-9]{1,20}\.?$",
    )
    return any(re.match(pattern, line, re.I) for pattern in patterns)


def _command_failure_code(outcome, default_code):
    if _stderr_indicates_permission_denied(outcome):
        return "permission_denied"
    return default_code


# ---------------------------------------------------------------------------
# INSPECT
# ---------------------------------------------------------------------------


def _inspect_filter_object(obj):
    raw = obj.get("filters")
    if not isinstance(raw, dict):
        raise RequestRejected("invalid_filters")
    allowed = {
        "partition",
        "queue",
        "managed_job_id",
        "scheduler_id",
        "cluster",
    }
    unknown = sorted(set(raw) - allowed)
    if unknown:
        raise RequestRejected("unknown_field")
    partition = _validate_optional_identifier(
        raw.get("partition"), _IDENT_RE, "invalid_partition"
    )
    queue = _validate_optional_identifier(
        raw.get("queue"), _IDENT_RE, "invalid_queue"
    )
    managed_job_id = _validate_optional_identifier(
        raw.get("managed_job_id"), _JOB_ID_RE, "invalid_managed_job_id"
    )
    scheduler_id = _validate_optional_identifier(
        raw.get("scheduler_id"), _SCHEDULER_ID_RE, "invalid_scheduler_id"
    )
    cluster = _validate_optional_identifier(
        raw.get("cluster"), _IDENT_RE, "invalid_cluster"
    )
    if queue is not None and partition is None:
        # The helper never resolves policy queue aliases to physical
        # partitions; the gateway must pass the resolved partition.
        raise RequestRejected("partition_required")
    return {
        "partition": partition,
        "queue": queue,
        "managed_job_id": managed_job_id,
        "scheduler_id": scheduler_id,
        "cluster": cluster,
    }


def _validate_timeout_and_output(obj):
    timeout_s = obj.get("timeout_s")
    max_output_bytes = obj.get("max_output_bytes")
    if not _is_int(timeout_s) or not 1 <= timeout_s <= MAX_TIMEOUT_SECONDS:
        raise RequestRejected("invalid_timeout")
    if (
        not _is_int(max_output_bytes)
        or not 1 <= max_output_bytes <= MAX_OUTPUT_BYTES_LIMIT
    ):
        raise RequestRejected("invalid_max_output_bytes")
    return timeout_s, max_output_bytes


def _failure_cost(kind):
    return INSPECT_COSTS.get(kind, 1)


def _inspect_sinfo(filters, timeout_s, max_output_bytes):
    # ``sinfo -a`` includes hidden partitions so configured queues do not
    # silently disappear from partition discovery/inventory. Slurm rejects
    # ``-a`` combined with ``-p``; partition filters are applied to the parsed
    # rows client-side.
    args = ["-h", "-N", "-a", "-o", UNIFIED_SINFO_FORMAT]
    if filters.get("cluster") is not None:
        # sinfo rows carry no cluster column; scope the federated query to the
        # requested cluster instead of ignoring the filter and returning rows
        # from every configured cluster.
        args.append("--clusters=" + filters["cluster"])
    return run_fixed_command(
        "sinfo",
        args,
        timeout_s=timeout_s,
        max_output_bytes=max_output_bytes,
    )


def _inspect_nodes_sinfo(filters, timeout_s, max_output_bytes):
    # ``nodes`` is queue-scoped by the gateway: query only the selected
    # physical partition with a fixed projection.  The gateway still
    # intersects returned rows with the caller-authorized partition.
    partition = filters["partition"]
    if partition is None:
        raise RequestRejected("missing_required_filter")
    args = ["-h", "-N", "-p", partition, "-o", NODES_SINFO_FORMAT]
    if filters.get("cluster") is not None:
        args.append("--clusters=" + filters["cluster"])
    return run_fixed_command(
        "sinfo",
        args,
        timeout_s=timeout_s,
        max_output_bytes=max_output_bytes,
    )


def _squeue_argv(user, filters):
    # ``squeue --all`` includes jobs in hidden partitions so configured queue
    # jobs remain visible to INSPECT jobs/diagnose.
    args = ["-h", "-o", SQUEUE_FORMAT, "-u", user, "--all"]
    if filters["scheduler_id"] is not None:
        args.extend(["-j", filters["scheduler_id"]])
    if filters["partition"] is not None:
        args.extend(["-p", filters["partition"]])
    if filters.get("cluster") is not None:
        # squeue rows carry no cluster column; scope the federated query to the
        # requested cluster instead of returning rows from every cluster.
        args.append("--clusters=" + filters["cluster"])
    return args


def _inspect_squeue(filters, timeout_s, max_output_bytes, user):
    return run_fixed_command(
        "squeue",
        _squeue_argv(user, filters),
        timeout_s=timeout_s,
        max_output_bytes=max_output_bytes,
    )


class _SacctFieldProbeError(Exception):
    """Raised when the site's sacct field list cannot be determined."""

    def __init__(self, code):
        super().__init__(code)
        self.code = code


def _parse_sacct_helpformat_fields(text):
    """Return the field names listed by ``sacct --helpformat`` or raise."""
    if not isinstance(text, str) or not text.strip():
        raise _SacctFieldProbeError("accounting_unavailable")
    if "|" in text:
        raise _SacctFieldProbeError("accounting_unavailable")
    for ch in text:
        if ch in "\n\t":
            continue
        code = ord(ch)
        if (
            code < 0x20
            or 0x7F <= code <= 0x9F
            or unicodedata.category(ch) in ("Cc", "Cf", "Cs", "Zl", "Zp")
        ):
            raise _SacctFieldProbeError("accounting_unavailable")
    tokens = set(re.findall(r"[A-Za-z][A-Za-z0-9_]*", text))
    if not set(SACCT_BASE_FIELDS).issubset(tokens):
        raise _SacctFieldProbeError("accounting_unavailable")
    return tokens


def _resolve_sacct_field_variant(timeout_s):
    """Probe ``sacct --helpformat`` once per helper process and cache it.

    The helper handles one JSON request per process, so the cache normally
    avoids nothing across requests; it guarantees a single probe even if a
    request path resolves the variant more than once.  Any probe failure is
    cached and raised as fail-closed ``accounting_unavailable`` (or the
    scheduler permission/tool-path error), never silently downgraded.
    """
    global _SACCT_ACTIVE_VARIANT, _SACCT_PROBE_CACHE
    if _SACCT_PROBE_CACHE is not None:
        status, value = _SACCT_PROBE_CACHE
        if status == "error":
            raise _SacctFieldProbeError(value)
        _SACCT_ACTIVE_VARIANT = value
        return value
    probe_timeout = min(timeout_s, 10)
    outcome = run_fixed_command(
        "sacct",
        ["--helpformat"],
        timeout_s=probe_timeout,
        max_output_bytes=SACCT_PROBE_FORMAT_MAX_OUTPUT_BYTES,
    )
    if outcome.status != "ok" or outcome.returncode != 0:
        code = _command_failure_code(outcome, "accounting_unavailable")
        if getattr(outcome, "code", None) == "tool_path_invalid":
            code = "tool_path_invalid"
        _SACCT_PROBE_CACHE = ("error", code)
        raise _SacctFieldProbeError(code)
    try:
        text = outcome.stdout.decode("utf-8")
    except UnicodeDecodeError:
        _SACCT_PROBE_CACHE = ("error", "accounting_unavailable")
        raise _SacctFieldProbeError("accounting_unavailable")
    try:
        tokens = _parse_sacct_helpformat_fields(text)
    except _SacctFieldProbeError as exc:
        _SACCT_PROBE_CACHE = ("error", exc.code)
        raise
    variant = (
        SACCT_VARIANT_TIMED_OUT
        if "TimedOut" in tokens
        else SACCT_VARIANT_BASE
    )
    _SACCT_PROBE_CACHE = ("variant", variant)
    _SACCT_ACTIVE_VARIANT = variant
    return variant


def _sacct_argv(user, scheduler_id, cluster=None, variant=None):
    _key, spec, _fields = _sacct_variant_spec(variant)
    args = [
        "-X",
        "-n",
        "-P",
        "-j",
        scheduler_id,
        "-u",
        user,
        "--format=" + spec["format"],
    ]
    if cluster is not None:
        args.append("--clusters=" + cluster)
    else:
        # Without an explicit route cluster, do not let a federated accounting
        # query return another cluster's row for the same numeric id.
        args.append("--local")
    return args


def _inspect_sacct(filters, timeout_s, max_output_bytes, user, variant=None):
    return run_fixed_command(
        "sacct",
        _sacct_argv(
            user,
            filters["scheduler_id"],
            filters.get("cluster"),
            variant,
        ),
        timeout_s=timeout_s,
        max_output_bytes=max_output_bytes,
    )


def _sacctmgr_argv(user, cluster=None):
    args = [
        "-n",
        "-P",
        "show",
        "assoc",
        "where",
        "user=" + user,
    ]
    if cluster is not None:
        args.append("cluster=" + cluster)
    args.append("format=" + SACCTMGR_FORMAT)
    return args


def _inspect_sacctmgr(filters, timeout_s, max_output_bytes, user):
    return run_fixed_command(
        "sacctmgr",
        _sacctmgr_argv(user, filters.get("cluster")),
        timeout_s=timeout_s,
        max_output_bytes=max_output_bytes,
    )


def _filter_squeue_rows(rows, filters, user):
    kept = []
    for row in rows:
        sid = row.get("scheduler_id", "")
        if not re.match(r"^[0-9]{1,20}$", sid):
            target_id = filters["scheduler_id"]
            if BINDING_JOB_NAME_PREFIX in str(row.get("job_name", "")):
                raise ParserError("managed row has non-numeric scheduler id")
            if target_id is not None and (
                sid == target_id
                or sid.startswith(target_id + "_")
                or sid.startswith(target_id + ".")
                or sid.startswith(target_id + "[")
                or sid.startswith(target_id + "+")
            ):
                raise ParserError("target row has non-numeric scheduler id")
            continue
        if row["user"] != user:
            continue
        if (
            filters["scheduler_id"] is not None
            and row["scheduler_id"] != filters["scheduler_id"]
        ):
            continue
        if filters["partition"] is not None:
            row_partitions = str(row["partition"]).split(",")
            if filters["partition"] not in row_partitions:
                continue
        kept.append(row)
    return kept


def _filter_sacct_rows(rows, filters, user):
    kept = []
    for row in rows:
        if not re.match(r"^[0-9]{1,20}$", row.get("scheduler_id", "")):
            continue
        if row["user"] != user:
            continue
        if row["scheduler_id"] != filters["scheduler_id"]:
            continue
        if filters["partition"] is not None:
            row_partitions = (
                str(row["partition"]).split(",")
                if row.get("partition") is not None
                else []
            )
            if filters["partition"] not in row_partitions:
                continue
        if filters.get("cluster") is not None and (
            row.get("cluster") != filters["cluster"]
        ):
            continue
        kept.append(row)
    return kept


def _filter_association_rows(rows, filters, user):
    kept = []
    for row in rows:
        if row["user"] != user:
            continue
        if filters["partition"] is not None:
            row_partition = row["partition"]
            if row_partition is not None and row_partition != filters["partition"]:
                continue
        kept.append(row)
    return kept


def handle_inspect(obj):
    allowed = {
        "protocol_version",
        "request_id",
        "op",
        "kind",
        "filters",
        "timeout_s",
        "max_output_bytes",
    }
    _require_keys(obj, allowed, required=("request_id", "kind", "filters"))
    _validate_request_id(obj)
    kind = obj.get("kind")
    if not isinstance(kind, str) or kind not in INSPECT_KINDS:
        raise Unsupported("unsupported_kind")
    if "timeout_s" not in obj or "max_output_bytes" not in obj:
        raise RequestRejected("missing_field")
    filters = _inspect_filter_object(obj)
    timeout_s, max_output_bytes = _validate_timeout_and_output(obj)
    user = _current_user()

    if kind == "accounting":
        if filters["managed_job_id"] is None or filters["scheduler_id"] is None:
            raise RequestRejected("missing_required_filter")
    if kind == "nodes" and filters["partition"] is None:
        raise RequestRejected("missing_required_filter")

    cost = _failure_cost(kind)
    sacct_variant = None

    if kind in ("partitions", "discover_partitions"):
        outcome = _inspect_sinfo(filters, timeout_s, max_output_bytes)
        parser = SINFO_PARSER
    elif kind == "nodes":
        outcome = _inspect_nodes_sinfo(filters, timeout_s, max_output_bytes)
        parser = NODES_PARSER
    elif kind in ("jobs", "diagnose"):
        if kind == "diagnose" and filters["scheduler_id"] is None:
            raise RequestRejected("missing_required_filter")
        outcome = _inspect_squeue(
            filters, timeout_s, max_output_bytes, user
        )
        parser = SQUEUE_PARSER
    elif kind == "accounting":
        try:
            sacct_variant = _resolve_sacct_field_variant(timeout_s)
        except _SacctFieldProbeError as exc:
            return make_result(
                "unavailable",
                exc.code,
                parser_version=SACCT_PARSER,
                remote_cost=cost,
            )
        outcome = _inspect_sacct(
            filters,
            timeout_s,
            max_output_bytes,
            user,
            sacct_variant,
        )
        parser = SACCT_PARSER
    else:  # own_associations
        outcome = _inspect_sacctmgr(
            filters, timeout_s, max_output_bytes, user
        )
        parser = SACCTMGR_PARSER

    text, failure = _decode_bounded_output(outcome, parser)
    if failure is not None:
        failure["remote_cost"] = cost
        if failure["status"] == "unavailable" and failure["code"] != "tool_path_invalid":
            default_code = (
                "accounting_unavailable"
                if kind in ("accounting", "own_associations")
                else "scheduler_unavailable"
            )
            failure["code"] = _command_failure_code(outcome, default_code)
        return failure
    if outcome.returncode != 0:
        default_code = (
            "accounting_unavailable"
            if kind in ("accounting", "own_associations")
            else "scheduler_unavailable"
        )
        code = _command_failure_code(outcome, default_code)
        return make_result(
            "unavailable",
            code,
            parser_version=parser,
            remote_cost=cost,
        )
    warnings = []
    try:
        if kind in ("partitions", "discover_partitions"):
            rows = parse_sinfo_rows(text, warnings=warnings)
            if filters["partition"] is not None:
                rows = [
                    row
                    for row in rows
                    if row["partition"] == filters["partition"]
                ]
        elif kind == "nodes":
            rows = parse_nodes_rows(text)
            if filters["partition"] is not None:
                rows = [
                    row
                    for row in rows
                    if row["partition"] == filters["partition"]
                ]
        elif kind in ("jobs", "diagnose"):
            rows = _filter_squeue_rows(
                parse_squeue_rows(
                    text,
                    warnings=warnings,
                    protected_scheduler_id=filters["scheduler_id"],
                ),
                filters,
                user,
            )
        elif kind == "accounting":
            rows = _filter_sacct_rows(
                parse_sacct_rows(
                    text,
                    variant=sacct_variant,
                    managed_job_id=filters["managed_job_id"],
                    protected_scheduler_id=filters["scheduler_id"],
                    warnings=warnings,
                ),
                filters,
                user,
            )
        else:
            rows = _filter_association_rows(
                parse_sacctmgr_rows(text), filters, user
            )
    except ParserError:
        return make_result(
            "inconclusive",
            "parser_error",
            parser_version=parser,
            remote_cost=cost,
        )
    return _bound_result(
        make_result(
            "ok",
            "ok",
            records=rows,
            observed_at=utc_now(),
            parser_version=parser,
            remote_cost=cost,
            warnings=warnings,
            sacct_field_variant=sacct_variant,
        )
    )


# ---------------------------------------------------------------------------
# Rendered sbatch argv validation
# ---------------------------------------------------------------------------


def parse_sbatch_options(argv, allowed, *, mode):
    if not isinstance(argv, list) or not argv:
        raise RequestRejected("invalid_sbatch_argv")
    options = {}
    for arg in argv:
        if not isinstance(arg, str) or not arg:
            raise RequestRejected("invalid_sbatch_argv")
        if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in arg):
            raise RequestRejected("invalid_sbatch_argv")
        if not arg.startswith("--") or len(arg) <= 2:
            # Short options and positional script paths are never accepted:
            # the trusted script arrives on stdin, and the renderer uses the
            # long option spellings only.
            raise RequestRejected("forbidden_option")
        body = arg[2:]
        if "=" in body:
            name, value = body.split("=", 1)
            has_value = True
        else:
            name, value = body, None
            has_value = False
        if not _OPTION_NAME_RE.match(name):
            raise RequestRejected("forbidden_option")
        if (
            name in FORBIDDEN_SBATCH_OPTIONS
            or "plugin" in name
            or name.startswith("spank")
        ):
            raise RequestRejected("forbidden_option")
        if mode == "submit" and name == "test-only":
            raise RequestRejected("test_only_not_allowed")
        if name not in allowed:
            raise RequestRejected("forbidden_option")
        if name in options and name not in REPEATABLE_SBATCH_OPTIONS:
            raise RequestRejected("duplicate_option")
        if name in FLAG_SBATCH_OPTIONS:
            if has_value:
                raise RequestRejected("invalid_option_value")
            options[name] = True
            continue
        if not has_value:
            raise RequestRejected("invalid_option_value")
        if not isinstance(value, str):
            raise RequestRejected("invalid_option_value")
        if name == "constraint":
            try:
                validate_rendered_constraint_token(value, field="constraint")
                valid_value = True
            except ParserError:
                valid_value = None
        elif name in ("exclude", "nodelist"):
            try:
                expand_placement_hostlist(value, field=name)
                valid_value = True
            except ParserError:
                valid_value = None
        else:
            valid_value = _OPTION_VALUE_RE.match(value)
        if not valid_value:
            raise RequestRejected("invalid_option_value")
        if name in IDENTIFIER_SBATCH_OPTIONS and not _IDENT_RE.match(value):
            raise RequestRejected("invalid_option_value")
        options[name] = value
    return options


def _require_option_int(options, name, code="constraint_mismatch"):
    value = options.get(name)
    if not isinstance(value, str) or not re.match(r"^[0-9]{1,9}$", value):
        raise RequestRejected(code)
    return int(value)


def _require_time_minutes(options, name, expected, code="constraint_mismatch"):
    value = options.get(name)
    if not isinstance(value, str):
        raise RequestRejected(code)
    try:
        minutes = parse_time_minutes(value)
    except ParserError:
        raise RequestRejected(code)
    if expected is not None and minutes != expected:
        raise RequestRejected(code)
    return minutes


def _gpu_option_count(name, value):
    if name in ("gpus", "gpus-per-node", "gpus-per-task"):
        if not re.match(r"^[0-9]{1,6}$", value):
            raise RequestRejected("constraint_mismatch")
        return int(value)
    total = 0
    found = False
    try:
        entries = _split_top_level_commas(value, field="gres")
        for entry in entries:
            kind, _gpu_type, count = _parse_gres_token(entry)
            if kind.lower() == "gpu":
                found = True
                total += count
    except ParserError:
        raise RequestRejected("constraint_mismatch")
    return total if found else 0


def _validate_test_constraints(raw):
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
    # Additive protocol-1 site-default authorization bits.  Absent means
    # concrete (False) so pre-rework callers stay valid; when present they
    # must be real booleans and are mutually exclusive with named values.
    optional = {
        "use_site_account",
        "use_site_qos",
        "constraint",
        "exclude",
        "nodelist",
        "srun_constraint",
    }
    if not isinstance(raw, dict):
        raise RequestRejected("invalid_constraints")
    keys = set(raw)
    if not required.issubset(keys) or not keys.issubset(required | optional):
        raise RequestRejected("invalid_constraints")
    use_site_account = raw.get("use_site_account", False)
    use_site_qos = raw.get("use_site_qos", False)
    if type(use_site_account) is not bool or type(use_site_qos) is not bool:
        raise RequestRejected("invalid_constraints")
    account_raw = raw.get("account")
    if use_site_account:
        if account_raw is not None:
            raise RequestRejected("invalid_constraints")
        account = None
    else:
        account = _validate_optional_identifier(
            account_raw, _IDENT_RE, "invalid_constraints"
        )
        if account is None:
            raise RequestRejected("invalid_constraints")
    partition = _validate_optional_identifier(
        raw.get("partition"), _IDENT_RE, "invalid_constraints"
    )
    if partition is None:
        raise RequestRejected("invalid_constraints")
    qos_raw = raw.get("qos")
    if use_site_qos:
        if qos_raw is not None:
            raise RequestRejected("invalid_constraints")
        qos = None
    else:
        # qos=null remains the frozen "no --qos option" encoding;
        # use_site_qos=true additionally marks a policy site default and is
        # mutually exclusive with a named value.
        qos = _validate_optional_identifier(
            qos_raw, _IDENT_RE, "invalid_constraints"
        )
    bounds = {
        "time_minutes": (1, 525600),
        "nodes": (1, 100000),
        "gpus_per_node": (0, 100000),
        "cpus_per_node": (1, 1000000),
        "mem_mib_per_node": (1, 1000000000000),
    }
    values = {}
    for key, (minimum, maximum) in bounds.items():
        value = raw.get(key)
        if not _is_int(value) or not minimum <= value <= maximum:
            raise RequestRejected("invalid_constraints")
        values[key] = value
    placement = {}
    for key in ("constraint", "exclude", "nodelist", "srun_constraint"):
        value = raw.get(key)
        if value is not None:
            if not isinstance(value, str):
                raise RequestRejected("invalid_constraints")
            try:
                if key in ("constraint", "srun_constraint"):
                    validate_rendered_constraint_token(value, field=key)
                else:
                    expand_placement_hostlist(value, field=key)
            except ParserError:
                raise RequestRejected("invalid_constraints") from None
        placement[key] = value
    return {
        "account": account,
        "partition": partition,
        "qos": qos,
        "use_site_account": use_site_account,
        "use_site_qos": use_site_qos,
        **values,
        **placement,
    }


def _check_conflicting_families(options):
    gpu = [name for name in GPU_SBATCH_OPTIONS if name in options]
    if len(gpu) > 1:
        raise RequestRejected("conflicting_options")
    cpu = [name for name in CPU_SBATCH_OPTIONS if name in options]
    if len(cpu) > 1:
        raise RequestRejected("conflicting_options")
    memory = [name for name in MEMORY_SBATCH_OPTIONS if name in options]
    if len(memory) > 1:
        raise RequestRejected("conflicting_options")


def _verify_placement_constraints(options, constraints):
    for placement_key in ("constraint", "exclude", "nodelist"):
        expected = constraints.get(placement_key)
        actual = options.get(placement_key)
        if expected is None:
            if placement_key in options:
                raise RequestRejected("constraint_mismatch")
        elif actual != expected:
            raise RequestRejected("constraint_mismatch")


def _verify_srun_placement_against_constraints(srun_text, constraints):
    """Verify srun settings against the separately carried operator constraint.

    Agent placement overrides never render to srun; the constraints payload
    carries the operator-configured srun constraint independently from the
    effective sbatch constraint so identical operator sbatch/srun constraints
    stay valid while a leaked agent-only or effective sbatch expression fails.
    """
    if not isinstance(srun_text, str):
        raise RequestRejected("constraint_mismatch")
    expected_constraint = constraints.get("srun_constraint")
    seen_constraints = []
    lines = srun_text.split("\n") if srun_text else []
    for line in lines:
        if not line or not line.startswith("--"):
            continue
        body = line[2:]
        name, sep, value = body.partition("=")
        if name in ("exclude", "nodelist"):
            raise RequestRejected("constraint_mismatch")
        if name == "constraint":
            if not sep or not value:
                raise RequestRejected("constraint_mismatch")
            seen_constraints.append(value)
    if expected_constraint is None:
        if seen_constraints:
            raise RequestRejected("constraint_mismatch")
    elif seen_constraints != [expected_constraint]:
        raise RequestRejected("constraint_mismatch")


def _verify_test_only_argv(options, constraints):
    if "test-only" not in options:
        raise RequestRejected("test_only_required")
    _check_conflicting_families(options)
    _verify_placement_constraints(options, constraints)
    if constraints["use_site_account"]:
        # Explicit site-default account: the rendered plan must omit the
        # option and the helper never fabricates or adds one.
        if "account" in options:
            raise RequestRejected("constraint_mismatch")
    elif options.get("account") != constraints["account"]:
        raise RequestRejected("constraint_mismatch")
    if options.get("partition") != constraints["partition"]:
        raise RequestRejected("constraint_mismatch")
    if constraints["use_site_qos"]:
        if "qos" in options:
            raise RequestRejected("constraint_mismatch")
    elif constraints["qos"] is None:
        if "qos" in options:
            raise RequestRejected("constraint_mismatch")
    elif options.get("qos") != constraints["qos"]:
        raise RequestRejected("constraint_mismatch")
    _require_time_minutes(
        options, "time", constraints["time_minutes"]
    )
    nodes = _require_option_int(options, "nodes")
    if nodes != constraints["nodes"]:
        raise RequestRejected("constraint_mismatch")
    resource_settings = {
        "COMPUTEMCP_NODES": str(constraints["nodes"]),
        "COMPUTEMCP_CPUS_PER_NODE": str(constraints["cpus_per_node"]),
        "COMPUTEMCP_GPUS_PER_NODE": str(constraints["gpus_per_node"]),
        "COMPUTEMCP_MEMORY_PER_NODE_MIB": str(constraints["mem_mib_per_node"]),
    }
    _validate_submit_settings_match(
        options, resource_settings, {}, require_max_nodes=False
    )


def _validate_submit_argv(options, request):
    _check_conflicting_families(options)
    if "parsable" not in options:
        raise RequestRejected("parsable_required")
    site_account = request.get("use_site_account", False)
    site_qos = request.get("use_site_qos", False)
    required = ["partition", "time", "nodes", "job-name"]
    if not site_account:
        required.append("account")
    for required_name in required:
        if required_name not in options:
            raise RequestRejected("constraint_mismatch")
    if site_account and "account" in options:
        raise RequestRejected("constraint_mismatch")
    if site_qos and "qos" in options:
        raise RequestRejected("constraint_mismatch")
    _require_option_int(options, "nodes")
    _require_time_minutes(
        options, "time", request["rounded_walltime_minutes"]
    )
    expected_job_name = _binding_expected_job_name(request["managed_job_id"])
    if options.get("job-name") != expected_job_name:
        raise RequestRejected("constraint_mismatch")
    expected_partition = request.get("partition")
    if expected_partition is None:
        raise RequestRejected("partition_required")
    if options.get("partition") != expected_partition:
        raise RequestRejected("constraint_mismatch")


def _verify_submit_constraints(options, constraints, fields):
    """Bind a SUBMIT argv directly to the plan constraints, not only settings.

    The frozen settings file and COMPUTEMCP_SBATCH_ARGS already bind the
    renderer output, but real gateway traffic now carries the resolved plan
    constraints explicitly.  Validate account, QoS, partition, walltime and
    effective per-node resources against that plan so a renderer/settings
    defect or tampered request cannot silently submit a different allocation.
    """
    if constraints["use_site_account"]:
        if "account" in options:
            raise RequestRejected("constraint_mismatch")
    elif options.get("account") != constraints["account"]:
        raise RequestRejected("constraint_mismatch")
    if constraints["use_site_qos"]:
        if "qos" in options:
            raise RequestRejected("constraint_mismatch")
    elif constraints["qos"] is None:
        if "qos" in options:
            raise RequestRejected("constraint_mismatch")
    elif options.get("qos") != constraints["qos"]:
        raise RequestRejected("constraint_mismatch")
    if options.get("partition") != constraints["partition"]:
        raise RequestRejected("constraint_mismatch")
    _verify_placement_constraints(options, constraints)
    _require_time_minutes(options, "time", constraints["time_minutes"])
    resource_settings = {
        "COMPUTEMCP_NODES": str(constraints["nodes"]),
        "COMPUTEMCP_CPUS_PER_NODE": str(constraints["cpus_per_node"]),
        "COMPUTEMCP_GPUS_PER_NODE": str(constraints["gpus_per_node"]),
        "COMPUTEMCP_MEMORY_PER_NODE_MIB": str(constraints["mem_mib_per_node"]),
    }
    _validate_submit_settings_match(
        options, resource_settings, fields, require_max_nodes=False
    )


def _validate_submit_render_args(argv, settings):
    """Bind the submitted allocation argv to the frozen rendered settings.

    ``COMPUTEMCP_SBATCH_ARGS`` is produced from the plan renderer independently
    of the submitted argv.  It must be present and match every non-binding
    allocation option in argv in the renderer's deterministic order, which binds
    partition, account, QoS and manual multiplier options such as ntasks-per-
    node/mincpus/threads-per-core.
    """
    expected_text = settings.get("COMPUTEMCP_SBATCH_ARGS")
    if not isinstance(expected_text, str) or not expected_text:
        raise RequestRejected("constraint_mismatch")
    expected = expected_text.split("\n")
    if any(not line for line in expected):
        raise RequestRejected("constraint_mismatch")
    actual = []
    for arg in argv:
        body = arg[2:]
        name = body.split("=", 1)[0]
        if name in SUBMIT_BINDING_OPTIONS:
            continue
        actual.append(arg)
    if actual != expected:
        raise RequestRejected("constraint_mismatch")


_TEST_ONLY_START_RE = re.compile(
    r"(?i)\bto start at(?:\s+([^\s]+))?"
)


def parse_test_only_estimate(stdout_text):
    """Return (estimated_start_epoch_or_None, estimate_status)."""
    if not isinstance(stdout_text, str):
        return None, "absent"
    matches = list(_TEST_ONLY_START_RE.finditer(stdout_text))
    if not matches:
        return None, "absent"
    values = []
    for match in matches:
        token = match.group(1)
        if token is None:
            return None, "unparseable"
        token = token.rstrip(".,;:)")
        canonical = normalize_scheduler_timestamp(token)
        if canonical is None:
            return None, "unparseable"
        epoch = scheduler_timestamp_epoch(canonical)
        if epoch is None:
            return None, "unparseable"
        values.append(epoch)
    if len(set(values)) != 1:
        return None, "unparseable"
    return values[0], "parsed"


_ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]")


def _sanitized_test_only_output(outcome):
    """Return bounded control-free stdout+stderr text for estimate parsing.

    Slurm 22.05/23.02/24.05 write the ``--test-only`` estimate line to stderr
    while older releases used stdout.  Parsing both sanitized streams keeps
    the estimate independent of that split without widening diagnostics.
    """
    parts = []
    for data in (outcome.stdout, outcome.stderr):
        text = _ANSI_ESCAPE_RE.sub("", _bounded_text(data, 8192))
        clean = "".join(
            ch
            if ch == "\n"
            else (" " if ord(ch) < 0x20 or ord(ch) == 0x7F else ch)
            for ch in text
        )
        parts.append(clean)
    return "\n".join(parts)


#: A non-zero sbatch exit proves the scheduler refused the job only when its
#: diagnostics name a validation/admission rejection.  Transport, controller,
#: timeout and any unknown error stays inconclusive so the gateway reconciles
#: by binding instead of releasing a possibly-created allocation.
_SBATCH_AMBIGUOUS_DIAGNOSTIC_RE = re.compile(
    r"(?i)(?:timed?\s*out|timeout|socket|connection|connect|network|"
    r"transport|unreachable|slurm_load|controller|rm\s+failed|"
    r"unable\s+to|try\s+again|temporar|interrupt|signal|killed|"
    r"lost|unknown\s+error|internal\s+error)"
)
_SBATCH_REJECTION_DIAGNOSTIC_RE = re.compile(
    r"(?i)(?:invalid\s+(?:account|partition|qos|gres|gpu|gpus|memory|mem|"
    r"cpu|cpus|time|constraint|node|nodes|feature|licen[cs]e|reservation|"
    r"dependency|job|option|value|request)|"
    r"no\s+job\s+script\s+or\s+--wrap|"
    r"queue\s+is\s+full|"
    r"(?:requested\s+)?time\s+limit|"
    r"exceeds?\s+[^\n]*limit|"
    r"allocation\s+failure\s*:|"
    r"requested\s+node\s+configuration\s+is\s+not\s+available|"
    r"submit/allocate\s+failed:\s*invalid\s+)"
)


def _sbatch_stderr_proves_rejection(outcome):
    if outcome.returncode is None or outcome.returncode <= 0:
        return False
    text = _bounded_text(outcome.stderr, 4096)
    if not text.strip():
        return False
    if _SBATCH_AMBIGUOUS_DIAGNOSTIC_RE.search(text):
        return False
    return _SBATCH_REJECTION_DIAGNOSTIC_RE.search(text) is not None


def _sbatch_outcome_result(outcome, *, plan_digest, renderer_revision, mode, success_records):
    cost = 1
    if outcome.status == "timeout":
        return make_result(
            "timeout", "timeout", parser_version=SBATCH_PARSER, remote_cost=cost
        )
    if outcome.status == "truncated":
        return make_result(
            "truncated",
            "output_truncated",
            parser_version=SBATCH_PARSER,
            remote_cost=cost,
        )
    if outcome.status == "exec_error":
        code = (
            "tool_path_invalid"
            if outcome.code == "tool_path_invalid"
            else "sbatch_unavailable"
        )
        return make_result(
            "unavailable", code, parser_version=SBATCH_PARSER, remote_cost=cost
        )
    text = outcome.stdout.decode("utf-8", "replace")
    if outcome.returncode == 0:
        return make_result(
            "ok",
            "test_passed" if mode == "test_only" else "submitted",
            records=success_records(outcome, text),
            observed_at=utc_now(),
            parser_version=SBATCH_PARSER,
            remote_cost=cost,
        )
    diagnostics = _outcome_diagnostics(
        outcome, include_stdout=True, limit=10
    )
    record = {
        "submitted": False if mode == "test_only" else None,
        "test_only": mode == "test_only",
        "exit_status": outcome.returncode,
        "plan_digest": plan_digest,
        "renderer_revision": renderer_revision,
        "diagnostics": diagnostics,
    }
    if mode == "submit":
        record.pop("submitted", None)
    # A signaled process did not complete its work, so its exit is ambiguous
    # for both submit and test-only: the scheduler may have acted before the
    # signal.  Never classify a negative return code as a scheduler rejection.
    if outcome.returncode is None or outcome.returncode < 0:
        return make_result(
            "inconclusive",
            "submit_outcome_uncertain",
            records=[record],
            observed_at=utc_now(),
            parser_version=SBATCH_PARSER,
            remote_cost=cost,
        )
    # TEST_ONLY never submits, so any completed non-zero exit (timeouts and
    # exec errors are handled above) is a definitive scheduler rejection, even
    # when the diagnostic is an unfamiliar site message.  Diagnostics stay
    # bounded/sanitized in the record.
    if mode == "test_only":
        return make_result(
            "rejected",
            "scheduler_rejected",
            records=[record],
            observed_at=utc_now(),
            parser_version=SBATCH_PARSER,
            remote_cost=cost,
        )
    # A signal, non-zero exit with a possible acknowledgement on stdout, or an
    # unrecognised diagnostic is inconclusive: the scheduler may have created
    # the job before its reply was lost.  Only a proven rejection is terminal.
    if text.strip() or not _sbatch_stderr_proves_rejection(outcome):
        return make_result(
            "inconclusive",
            "submit_outcome_uncertain",
            records=[record],
            observed_at=utc_now(),
            parser_version=SBATCH_PARSER,
            remote_cost=cost,
        )
    return make_result(
        "rejected",
        "scheduler_rejected",
        records=[record],
        observed_at=utc_now(),
        parser_version=SBATCH_PARSER,
        remote_cost=cost,
    )


def _validate_test_only_settings(raw):
    """Validate the bounded TEST_ONLY srun-args carrier.

    TEST_ONLY reuses the submit carrier format (the protected
    ``COMPUTEMCP_SRUN_ARGS`` newline-separated option text) so the helper can
    verify operator srun placement settings against the same constraints as
    submit.  Only that single key is accepted.
    """
    if not isinstance(raw, dict) or not raw:
        raise RequestRejected("invalid_settings")
    if set(raw) != {"COMPUTEMCP_SRUN_ARGS"}:
        raise RequestRejected("invalid_settings")
    value = raw["COMPUTEMCP_SRUN_ARGS"]
    if not isinstance(value, str):
        raise RequestRejected("invalid_settings")
    if "\x00" in value or "\r" in value:
        raise RequestRejected("invalid_settings")
    if len(value) > 32768:
        raise RequestRejected("request_too_large")
    if len("COMPUTEMCP_SRUN_ARGS") + len(value) > 48000:
        raise RequestRejected("request_too_large")
    _validate_srun_args_text(value)
    return {"COMPUTEMCP_SRUN_ARGS": value}


def handle_test_only(obj):
    allowed = {
        "protocol_version",
        "request_id",
        "op",
        "plan_digest",
        "renderer_revision",
        "sbatch_argv",
        "sbatch_script",
        "constraints",
        "settings",
    }
    _require_keys(
        obj,
        allowed,
        required=(
            "request_id",
            "plan_digest",
            "renderer_revision",
            "sbatch_argv",
            "sbatch_script",
            "constraints",
            "settings",
        ),
    )
    _validate_request_id(obj)
    plan_digest = _validate_plan_digest(obj.get("plan_digest"), required=True)
    renderer_revision = obj.get("renderer_revision")
    if not isinstance(renderer_revision, str):
        raise RequestRejected("invalid_renderer_revision")
    if renderer_revision != RENDERER_REVISION:
        raise RequestRejected("renderer_revision_mismatch")
    constraints = _validate_test_constraints(obj.get("constraints"))
    srun_settings = _validate_test_only_settings(obj.get("settings"))
    script = _decode_base64_script(obj.get("sbatch_script"))
    argv = obj.get("sbatch_argv")
    options = parse_sbatch_options(
        argv, TEST_ONLY_SBATCH_OPTIONS, mode="test_only"
    )
    _verify_test_only_argv(options, constraints)
    _verify_srun_placement_against_constraints(
        srun_settings["COMPUTEMCP_SRUN_ARGS"], constraints
    )
    outcome = run_fixed_command(
        "sbatch",
        list(argv),
        timeout_s=DEFAULT_TIMEOUT_SECONDS,
        max_output_bytes=DEFAULT_MAX_OUTPUT_BYTES,
        stdin_data=script,
    )

    def _success_records(_outcome, _text):
        estimated_start, estimate_status = parse_test_only_estimate(
            _sanitized_test_only_output(_outcome)
        )
        return [
            {
                "submitted": False,
                "test_only": True,
                "exit_status": 0,
                "plan_digest": plan_digest,
                "renderer_revision": renderer_revision,
                "diagnostics": _outcome_diagnostics(_outcome, limit=10),
                "estimated_start": estimated_start,
                "estimate_status": estimate_status,
            }
        ]

    return _sbatch_outcome_result(
        outcome,
        plan_digest=plan_digest,
        renderer_revision=renderer_revision,
        mode="test_only",
        success_records=_success_records,
    )


# ---------------------------------------------------------------------------
# Managed lifecycle: protected settings and fixed bundle stage preparation
# ---------------------------------------------------------------------------


def _bundle_dir():
    return os.path.dirname(os.path.abspath(__file__))


def _validate_managed_path(value, code="invalid_settings"):
    if not isinstance(value, str) or not value or len(value) > 1024:
        raise RequestRejected(code)
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise RequestRejected(code)
    if not value.startswith("/") or not _MANAGED_PATH_RE.match(value):
        raise RequestRejected(code)
    if value.endswith("/") or "//" in value:
        raise RequestRejected(code)
    if any(part in ("", ".", "..") for part in value.split("/")[1:]):
        raise RequestRejected(code)
    return value


def _validate_lifecycle_timeout(request):
    timeout_s = request.get("timeout_s")
    if timeout_s is None:
        return DEFAULT_LIFECYCLE_TIMEOUT_SECONDS
    if not _is_int(timeout_s) or not 1 <= timeout_s <= MAX_LIFECYCLE_TIMEOUT_SECONDS:
        raise RequestRejected("invalid_timeout")
    return timeout_s


def _validate_accounting_lookback(value):
    if (
        not _is_int(value)
        or not 1 <= value <= MAX_ACCOUNTING_LOOKBACK_SECONDS
    ):
        raise RequestRejected("invalid_accounting_lookback")
    return value


def _binding_starttime(seconds):
    """Render a bounded Slurm relative starttime for the lookback window."""
    if seconds % 86400 == 0:
        return "now-%ddays" % (seconds // 86400)
    if seconds % 3600 == 0:
        return "now-%dhours" % (seconds // 3600)
    if seconds % 60 == 0:
        return "now-%dminutes" % (seconds // 60)
    return "now-%dseconds" % seconds


def _build_setup_digest_from_settings(settings):
    root_mode = settings.get("COMPUTEMCP_ROOT_MODE")
    build_location = settings.get("COMPUTEMCP_BUILD_LOCATION", "login")
    if root_mode != "fakeroot":
        build_location = "login"
    stage = "compute" if build_location == "compute" else "login"
    hook_key = (
        "COMPUTEMCP_COMPUTE_PROVISION_ENV"
        if stage == "compute"
        else "COMPUTEMCP_PROVISION_ENV"
    )
    hooks = [
        line
        for line in settings.get(hook_key, "").split("\n")
        if line
    ]
    payload = {"stage": stage, "hooks": hooks}
    canonical = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")
    return "sha256:" + hashlib.sha256(canonical).hexdigest()


def _source_identity(
    root_mode,
    image,
    clean_image,
    image_digest,
    clean_source="",
    derived_source_revision="",
):
    if root_mode == "clean":
        if not clean_source:
            if clean_image or image_digest:
                clean_source = "operator"
            elif derived_source_revision:
                clean_source = "derived"
        if clean_source == "derived":
            return {
                "kind": "derived-sandbox",
                "ref": derived_source_revision,
                "digest": None,
                "verified": False,
            }
        ref = clean_image or ""
        digest = image_digest or None
        verified = bool(
            digest and _IMAGE_DIGEST_RE.match(digest)
        )
        return {
            "kind": "clean-sif",
            "ref": ref,
            "digest": digest if verified else None,
            "verified": verified,
        }
    ref = image or ""
    match = re.search(r"@sha256:([0-9a-f]{64})$", ref)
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


def _v2_safe_path(value, code="invalid_settings"):
    return _validate_managed_path(value, code)


def _validate_v2_host_home(value):
    """Validate a canonical host_home path or ``$HOME``/``~`` spelling."""
    if not isinstance(value, str) or not value:
        raise RequestRejected("invalid_settings")
    if len(value) > 1024:
        raise RequestRejected("invalid_settings")
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise RequestRejected("invalid_settings")
    root = None
    if value == "$HOME" or value.startswith("$HOME/"):
        root = "$HOME"
    elif value == "~" or value.startswith("~/"):
        root = "~"
    if root is not None:
        suffix = value[len(root):]
        if suffix:
            if suffix.endswith("//"):
                raise RequestRejected("invalid_settings")
            if suffix.endswith("/"):
                suffix = suffix[:-1]
                if not suffix:
                    return root
            if (
                not suffix.startswith("/")
                or not _MANAGED_PATH_RE.match(suffix)
            ):
                raise RequestRejected("invalid_settings")
            parts = suffix.split("/")[1:]
            if any(part in ("", ".", "..") for part in parts):
                raise RequestRejected("invalid_settings")
        return root + suffix
    normalized = value
    if normalized != "/":
        if normalized.endswith("//"):
            raise RequestRejected("invalid_settings")
        if normalized.endswith("/"):
            normalized = normalized[:-1]
    if (
        not normalized.startswith("/")
        or not _MANAGED_PATH_RE.match(normalized)
    ):
        raise RequestRejected("invalid_settings")
    if normalized == "/":
        return normalized
    if "//" in normalized:
        raise RequestRejected("invalid_settings")
    if any(
        part in ("", ".", "..")
        for part in normalized.split("/")[1:]
    ):
        raise RequestRejected("invalid_settings")
    return normalized


def _v2_compare_path(path):
    if path == "~":
        return "$HOME"
    if path.startswith("~/"):
        return "$HOME/" + path[2:]
    return path


def _v2_path_contains(ancestor, path):
    base = _v2_compare_path(ancestor)
    candidate = _v2_compare_path(path)
    if base == "/":
        return candidate.startswith("/")
    return candidate == base or candidate.startswith(base + "/")


def _v2_symbolic_parts_may_overlap(symbolic_parts, absolute_parts):
    if not symbolic_parts:
        return True
    sym_len = len(symbolic_parts)
    abs_len = len(absolute_parts)
    for start in range(0, abs_len - sym_len + 1):
        if absolute_parts[start : start + sym_len] == symbolic_parts:
            return True
    for start in range(0, abs_len):
        suffix = absolute_parts[start:]
        if (
            suffix
            and len(suffix) <= sym_len
            and symbolic_parts[: len(suffix)] == suffix
        ):
            return True
    return False


def _v2_paths_overlap(first, second):
    if _v2_path_contains(first, second) or _v2_path_contains(
        second, first
    ):
        return True
    a = _v2_compare_path(first)
    b = _v2_compare_path(second)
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
    return _v2_symbolic_parts_may_overlap(symbolic_parts, absolute_parts)


def _validate_v2_settings(settings):
    """Validate the complete queue-local environment deployment identity."""
    for key in _V2_IDENTITY_KEYS:
        if not isinstance(settings.get(key), str) or not settings.get(key):
            raise RequestRejected("invalid_settings")
    system = settings.get("COMPUTEMCP_SYSTEM", "")
    queue = settings.get("COMPUTEMCP_QUEUE", "")
    environment = settings.get("COMPUTEMCP_ENVIRONMENT", "")
    for value in (system, queue, environment):
        if value in (".", "..") or not _COMPONENT_RE.match(value):
            raise RequestRejected("invalid_settings")
    deployment_id = "%s/queues/%s/environments/%s" % (
        system,
        queue,
        environment,
    )
    if settings.get("COMPUTEMCP_DEPLOYMENT_ID") != deployment_id:
        raise RequestRejected("invalid_settings")
    storage_root = _v2_safe_path(settings.get("COMPUTEMCP_STORAGE_ROOT"))
    environment_dir = _v2_safe_path(
        settings.get("COMPUTEMCP_ENVIRONMENT_DIR")
    )
    if environment_dir != "%s/%s" % (storage_root, deployment_id):
        raise RequestRejected("invalid_settings")
    image_dir = _v2_safe_path(settings.get("COMPUTEMCP_IMAGE_DIR"))
    prefix = "%s/images/" % environment_dir
    if not image_dir.startswith(prefix):
        raise RequestRejected("invalid_settings")
    generation = image_dir[len(prefix):]
    if (
        not generation
        or "/" in generation
        or generation in (".", "..")
        or not _COMPONENT_RE.match(generation)
    ):
        raise RequestRejected("invalid_settings")
    sandbox_dir = _v2_safe_path(settings.get("COMPUTEMCP_SANDBOX_DIR"))
    if sandbox_dir != "%s/sandbox" % image_dir:
        raise RequestRejected("invalid_settings")
    writable = _v2_safe_path(
        settings.get("COMPUTEMCP_WRITABLE_SANDBOX_DIR")
    )
    kind = settings.get("COMPUTEMCP_JOB_KIND", "")
    if kind == "private":
        client_id = settings.get("COMPUTEMCP_CLIENT_ID", "")
        if (
            not client_id
            or client_id in (".", "..")
            or not _COMPONENT_RE.match(client_id)
        ):
            raise RequestRejected("invalid_settings")
        expected_writable = (
            "%s/writable/%s/agents/%s/sandbox"
            % (environment_dir, generation, client_id)
        )
    elif kind == "shared":
        expected_writable = "%s/writable/%s/shared/sandbox" % (
            environment_dir,
            generation,
        )
    else:
        raise RequestRejected("invalid_settings")
    if writable != expected_writable:
        raise RequestRejected("invalid_settings")
    revision = settings.get("COMPUTEMCP_RECIPE_BUILD_REVISION", "")
    if not _RECIPE_REVISION_RE.match(revision):
        raise RequestRejected("invalid_settings")
    root_mode = settings.get("COMPUTEMCP_ROOT_MODE")
    if root_mode not in ("fakeroot", "clean"):
        raise RequestRejected("invalid_settings")
    container_user = settings.get("COMPUTEMCP_SSH_USER", "")
    if (
        not _CONTAINER_USER_RE.match(container_user)
        or container_user == "root"
    ):
        raise RequestRejected("invalid_settings")
    architecture = settings.get("COMPUTEMCP_ARCHITECTURE", "")
    if architecture and not _ARCHITECTURE_RE.match(architecture):
        raise RequestRejected("invalid_settings")
    clean_image = settings.get("COMPUTEMCP_CLEAN_IMAGE", "")
    image_digest = settings.get("COMPUTEMCP_IMAGE_DIGEST", "")
    clean_source = settings.get("COMPUTEMCP_CLEAN_SOURCE", "")
    derived_revision = settings.get(
        "COMPUTEMCP_DERIVED_SOURCE_REVISION", ""
    )
    if root_mode == "clean":
        if clean_source not in ("", "operator", "derived"):
            raise RequestRejected("invalid_settings")
        if not clean_source:
            if clean_image and image_digest:
                clean_source = "operator"
            elif not clean_image and not image_digest and derived_revision:
                clean_source = "derived"
            else:
                raise RequestRejected("invalid_settings")
        if clean_source == "operator":
            if not clean_image or not image_digest or derived_revision:
                raise RequestRejected("invalid_settings")
            _v2_safe_path(clean_image)
            if not _IMAGE_DIGEST_RE.match(image_digest):
                raise RequestRejected("invalid_settings")
        else:
            if clean_image or image_digest:
                raise RequestRejected("invalid_settings")
            if not _RECIPE_REVISION_RE.match(derived_revision):
                raise RequestRejected("invalid_settings")
            if not _COMPONENT_RE.match(
                derived_revision.split(":", 1)[-1]
            ):
                raise RequestRejected("invalid_settings")
    else:
        if clean_image or image_digest or clean_source or derived_revision:
            raise RequestRejected("invalid_settings")
        if not settings.get("COMPUTEMCP_IMAGE"):
            raise RequestRejected("invalid_settings")
    home_base = settings.get("COMPUTEMCP_HOME_BASE", "")
    if not home_base:
        raise RequestRejected("invalid_settings")
    home_base = _v2_safe_path(home_base)
    writable_root = "%s/writable/%s" % (environment_dir, generation)
    default_state_dir = "%s/%s/state" % (storage_root, system)
    default_deploy_dir = "%s/bundle" % storage_root
    forbidden_paths = [
        ("storage-root", storage_root),
        ("environment", environment_dir),
        ("image", image_dir),
        ("writable", writable_root),
        ("state", default_state_dir),
        ("deploy", default_deploy_dir),
    ]
    state_dir_setting = settings.get("COMPUTEMCP_STATE_DIR", "")
    state_dir = ""
    if state_dir_setting:
        state_dir = _v2_safe_path(state_dir_setting)
        if _v2_paths_overlap(
            home_base, state_dir
        ) or _v2_paths_overlap(home_base, default_state_dir):
            raise RequestRejected("invalid_settings")
        for forbidden in (
            environment_dir,
            image_dir,
            writable_root,
            default_deploy_dir,
        ):
            if _v2_paths_overlap(state_dir, forbidden):
                raise RequestRejected("invalid_settings")
        # An explicit state directory may live under storage-root (the default
        # layout), but it must not contain the storage root itself.
        if _v2_path_contains(state_dir, storage_root):
            raise RequestRejected("invalid_settings")
    host_home = settings.get("COMPUTEMCP_HOST_HOME", "")
    if host_home:
        host_home = _validate_v2_host_home(host_home)
        for _label, forbidden in forbidden_paths:
            if _v2_paths_overlap(host_home, forbidden):
                raise RequestRejected("invalid_settings")
        if state_dir and _v2_paths_overlap(host_home, state_dir):
            raise RequestRejected("invalid_settings")
    for _label, forbidden in forbidden_paths:
        if _v2_paths_overlap(home_base, forbidden):
            raise RequestRejected("invalid_settings")
    build_location = settings.get("COMPUTEMCP_BUILD_LOCATION", "login")
    if build_location not in ("login", "compute"):
        raise RequestRejected("invalid_settings")
    if revision.split(":", 1)[-1] != generation:
        raise RequestRejected("invalid_settings")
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
            raise RequestRejected("invalid_settings")
        if not _BUILD_REVISION_RE.match(settings["COMPUTEMCP_BUILD_REVISION"]):
            raise RequestRejected("invalid_settings")
        for key in (
            "COMPUTEMCP_BUILD_SETUP_DIGEST",
            "COMPUTEMCP_BUILD_HELPER_REVISION",
        ):
            if not _RECIPE_REVISION_RE.match(settings[key]):
                raise RequestRejected("invalid_settings")
        if _build_setup_digest_from_settings(settings) != settings[
            "COMPUTEMCP_BUILD_SETUP_DIGEST"
        ]:
            raise RequestRejected("invalid_settings")


def _file_sha256(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        while True:
            chunk = handle.read(65536)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _normalize_image(runtime, image):
    """Match ``normalize_image`` in computemcp-container.sh exactly."""
    value = image
    while value.startswith("docker://docker://"):
        value = value[len("docker://"):]
    if runtime == "apptainer":
        if (
            not value.startswith("docker://")
            and "://" not in value
            and "/" in value
            and not value.startswith("/")
            and not value.startswith(".")
        ):
            value = "docker://" + value
    return value


def _verify_environment_manifest(settings, *, require_exists):
    """Bind frozen settings to the on-disk immutable deployment manifest.

    Returns ``None`` when valid (or when a compute-node build defers the
    manifest and ``require_exists`` is false) or a stable failure code.  Never
    builds, hooks or mutates.
    """
    image_dir = settings.get("COMPUTEMCP_IMAGE_DIR", "")
    manifest_path = "%s/manifest.json" % image_dir
    try:
        st = os.lstat(manifest_path)
    except OSError:
        if require_exists:
            return "manifest_missing"
        return None
    if (
        os.path.islink(manifest_path)
        or not stat.S_ISREG(st.st_mode)
        or st.st_size <= 0
        or st.st_size > MAX_SETTINGS_BYTES
    ):
        return "deployment_mismatch"
    try:
        with open(manifest_path, "rb") as handle:
            raw = handle.read(MAX_SETTINGS_BYTES + 1)
        if len(raw) > MAX_SETTINGS_BYTES or b"\x00" in raw:
            return "deployment_mismatch"
        manifest = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=_reject_duplicate_keys,
            parse_constant=_reject_non_finite,
        )
    except Exception:
        return "deployment_mismatch"
    if not isinstance(manifest, dict):
        return "deployment_mismatch"
    root_mode = settings.get("COMPUTEMCP_ROOT_MODE")
    generation = image_dir.rsplit("/", 1)[-1]
    revision = settings.get("COMPUTEMCP_RECIPE_BUILD_REVISION", "")
    build_keys = (
        "COMPUTEMCP_BUILD_REVISION",
        "COMPUTEMCP_BUILD_SETUP_DIGEST",
        "COMPUTEMCP_BUILD_HELPER_REVISION",
    )
    if not all(settings.get(key) for key in build_keys):
        return "deployment_mismatch"
    expected = {
        "format_version": 2,
        "target": settings.get("COMPUTEMCP_SYSTEM"),
        "queue": settings.get("COMPUTEMCP_QUEUE"),
        "environment": settings.get("COMPUTEMCP_ENVIRONMENT"),
        "deployment_id": settings.get("COMPUTEMCP_DEPLOYMENT_ID"),
        "generation": generation,
        "recipe_build_revision": revision,
        "root_mode": root_mode,
        "container_user": settings.get("COMPUTEMCP_SSH_USER"),
        "gpus": [
            value
            for value in settings.get("COMPUTEMCP_GPU_VENDORS", "").split(",")
            if value
        ],
    }
    runtime = settings.get("COMPUTEMCP_CONTAINER_RUNTIME", "")
    expected["runtime"] = runtime
    raw_image = settings.get("COMPUTEMCP_IMAGE", "")
    normalized_image = (
        _normalize_image(runtime, raw_image)
        if isinstance(raw_image, str)
        else raw_image
    )
    clean_source = settings.get("COMPUTEMCP_CLEAN_SOURCE", "")
    derived_revision = settings.get(
        "COMPUTEMCP_DERIVED_SOURCE_REVISION", ""
    )
    if root_mode == "clean":
        if not clean_source:
            if settings.get("COMPUTEMCP_CLEAN_IMAGE") and settings.get(
                "COMPUTEMCP_IMAGE_DIGEST"
            ):
                clean_source = "operator"
            elif not settings.get("COMPUTEMCP_CLEAN_IMAGE") and not (
                settings.get("COMPUTEMCP_IMAGE_DIGEST")
            ) and derived_revision:
                clean_source = "derived"
        if clean_source == "derived":
            if (
                settings.get("COMPUTEMCP_CLEAN_IMAGE")
                or settings.get("COMPUTEMCP_IMAGE_DIGEST")
            ):
                return "deployment_mismatch"
            if not _RECIPE_REVISION_RE.match(derived_revision):
                return "deployment_mismatch"
            expected["clean_source"] = "derived"
            expected["derived_source_revision"] = derived_revision
        elif clean_source != "operator":
            return "deployment_mismatch"
        expected["clean_image"] = settings.get("COMPUTEMCP_CLEAN_IMAGE", "")
        expected["image_digest"] = settings.get("COMPUTEMCP_IMAGE_DIGEST", "")
    else:
        expected["image"] = normalized_image
        expected["architecture"] = settings.get(
            "COMPUTEMCP_ARCHITECTURE", ""
        )
        expected["build_location"] = settings.get(
            "COMPUTEMCP_BUILD_LOCATION", "login"
        )
    identity = _source_identity(
        root_mode,
        normalized_image,
        settings.get("COMPUTEMCP_CLEAN_IMAGE", ""),
        settings.get("COMPUTEMCP_IMAGE_DIGEST", ""),
        clean_source,
        derived_revision,
    )
    expected.update(
        {
            "build_manifest_version": _BUILD_MANIFEST_VERSION,
            "source_identity": identity,
            "source_identity_verified": bool(identity["verified"]),
            "build_setup_digest": settings.get(
                "COMPUTEMCP_BUILD_SETUP_DIGEST"
            ),
            "build_helper_revision": settings.get(
                "COMPUTEMCP_BUILD_HELPER_REVISION"
            ),
            "build_revision": settings.get("COMPUTEMCP_BUILD_REVISION"),
        }
    )
    for key, value in expected.items():
        actual = manifest.get(key)
        if root_mode != "clean" and key == "image" and isinstance(actual, str):
            actual = _normalize_image(runtime, actual)
        elif (
            root_mode != "clean"
            and key == "source_identity"
            and isinstance(actual, dict)
            and isinstance(actual.get("ref"), str)
        ):
            actual = dict(actual)
            actual["ref"] = _normalize_image(runtime, actual["ref"])
        if actual != value:
            return "deployment_mismatch"
    if root_mode == "clean":
        base = "%s/base.sif" % image_dir
        try:
            bst = os.lstat(base)
        except OSError:
            return "manifest_missing"
        if (
            os.path.islink(base)
            or not stat.S_ISREG(bst.st_mode)
            or bst.st_size <= 0
        ):
            return "deployment_mismatch"
        if clean_source == "derived":
            sif_digest = manifest.get("sif_digest")
            if not isinstance(sif_digest, str) or not _IMAGE_DIGEST_RE.match(
                sif_digest
            ):
                return "deployment_mismatch"
            derived_source = manifest.get("derived_source")
            source_gen = derived_revision.split(":", 1)[-1]
            if (
                not isinstance(derived_source, dict)
                or set(derived_source) != {"kind", "generation", "stamp"}
            ):
                return "deployment_mismatch"
            if derived_source.get("generation") != source_gen:
                return "deployment_mismatch"
            kind = derived_source.get("kind")
            if kind == "shared-sandbox":
                stamp = derived_source.get("stamp")
                if not isinstance(stamp, str) or not _CLEAN_STAMP_TOKEN_RE.match(
                    stamp
                ):
                    return "deployment_mismatch"
                environment_dir = os.path.dirname(os.path.dirname(image_dir))
                stamp_path = os.path.join(
                    environment_dir,
                    "writable",
                    source_gen,
                    "shared",
                    "sandbox.stamp",
                )
                try:
                    sst = os.lstat(stamp_path)
                except OSError:
                    return "manifest_missing"
                if (
                    os.path.islink(stamp_path)
                    or not stat.S_ISREG(sst.st_mode)
                    or sst.st_uid != os.geteuid()
                    or stat.S_IMODE(sst.st_mode) != 0o600
                    or sst.st_size <= 0
                    or sst.st_size > 4096
                ):
                    return "deployment_mismatch"
                try:
                    with open(stamp_path, "rb") as handle:
                        stamp_raw = handle.read(4097)
                    stamp_doc = _load_strict_json_object(stamp_raw)
                except OSError:
                    return "deployment_mismatch"
                if stamp_doc is None or set(stamp_doc) != {
                    "version",
                    "generation",
                    "token",
                }:
                    return "deployment_mismatch"
                if (
                    stamp_doc.get("version") != 1
                    or stamp_doc.get("generation") != source_gen
                    or stamp_doc.get("token") != stamp
                ):
                    return "deployment_mismatch"
            elif kind == "template":
                if derived_source.get("stamp") != "template":
                    return "deployment_mismatch"
            else:
                return "deployment_mismatch"
            expected_hex = sif_digest[len("sha256:"):]
        else:
            expected_hex = settings.get("COMPUTEMCP_IMAGE_DIGEST", "")
            if expected_hex.startswith("sha256:"):
                expected_hex = expected_hex[len("sha256:"):]
        try:
            actual = _file_sha256(base)
        except OSError:
            return "deployment_mismatch"
        if actual != expected_hex:
            return "deployment_mismatch"
    elif runtime not in ("docker", "podman"):
        sandbox_dir = settings.get("COMPUTEMCP_SANDBOX_DIR", "")
        if os.path.islink(sandbox_dir) or not os.path.isdir(sandbox_dir):
            return "deployment_mismatch"
    return None


_ENV_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}\Z")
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


_LOG_TAIL_BYTES = 32768
_RUN_PAYLOAD_B64_MAX = 16384
_LOG_RESULT_BYTES = 4096
_SETTINGS_BASENAME_RE = re.compile(r"^srun-[A-Za-z0-9][A-Za-z0-9._-]{0,127}\.settings$")

# Log paging, bounded CSI sanitizer and read-only retrieval bounds.
MAX_LOG_PAGING_LIMIT = 32768
MIN_LOG_PAGING_LIMIT = 4
LOG_ANSI_CSI_MAX_BYTES = 1024
LOGS_PARSER_VERSION = "computemcp-slurm-logs-v1"
MAX_ARTIFACT_ENTRY_LIMIT = 100
MIN_ARTIFACT_ENTRY_LIMIT = 1
ARTIFACT_LIST_DEFAULT_LIMIT = 50
ARTIFACT_READ_LIMIT = 65536
MIN_ARTIFACT_BYTE_LIMIT = 1
ARTIFACT_PATH_MAX_BYTES = 1024
ARTIFACT_PATH_COMPONENT_MAX_BYTES = 255
ARTIFACT_MAX_DEPTH = 8
ARTIFACT_MAX_SCAN_ENTRIES = 5000
ARTIFACT_CURSOR_MAX_CHARS = 4096
ARTIFACT_LIST_PARSER_VERSION = "computemcp-slurm-artifact-list-v1"
ARTIFACT_READ_PARSER_VERSION = "computemcp-slurm-artifact-read-v1"
_ARTIFACT_MOUNT_RE = re.compile(r"^(workspace|data_[A-Za-z0-9_-]{16,64})$")
_ARTIFACT_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_ARTIFACT_CURSOR_CHARS_RE = re.compile(r"^[A-Za-z0-9_-]+$")
_DATA_PLAN_MAX_BYTES = 65536

OBSERVE_ARTIFACT_FIELDS = frozenset(
    {
        "artifact_op",
        "artifact_mount",
        "artifact_path",
        "artifact_recursive",
        "artifact_cursor",
        "artifact_entry_limit",
        "artifact_offset",
        "artifact_byte_limit",
        "artifact_version",
    }
)
OBSERVE_LOG_PAGING_FIELDS = frozenset({"log_offset", "log_limit"})
OBSERVE_DATA_PLAN_DIGEST_FIELD = "expected_data_plan_digest"
OBSERVE_RETRIEVAL_EXTRA_FIELDS = (
    OBSERVE_ARTIFACT_FIELDS
    | OBSERVE_LOG_PAGING_FIELDS
    | {OBSERVE_DATA_PLAN_DIGEST_FIELD}
)


def _validate_workspace_and_run_settings(settings, *, data_mounts=None):
    """Validate additive workspace/headless keys in managed settings."""
    data_cwd_roots = []
    if data_mounts is not None:
        validated_mounts = _validate_data_mounts(data_mounts)
        for mount in validated_mounts["mounts"]:
            mount_path = mount["mount_path"]
            if (
                not isinstance(mount_path, str)
                or not mount_path.startswith("/")
                or ".." in mount_path.split("/")
                or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in mount_path)
            ):
                raise RequestRejected("invalid_data_mounts")
            data_cwd_roots.append(mount_path)
    workspace_dir = settings.get("COMPUTEMCP_WORKSPACE_DIR", "")
    workspace_mode = settings.get("COMPUTEMCP_WORKSPACE_MODE", "")
    workspace_scope = settings.get("COMPUTEMCP_WORKSPACE_SCOPE", "")
    if workspace_dir:
        workspace_dir = _validate_managed_path(
            workspace_dir, "invalid_settings"
        )
        if workspace_mode not in ("ro", "rw"):
            raise RequestRejected("invalid_settings")
        kind = settings.get("COMPUTEMCP_JOB_KIND")
        home_base = _validate_managed_path(
            settings.get("COMPUTEMCP_HOME_BASE", ""), "invalid_settings"
        )
        if not workspace_scope:
            workspace_scope = "shared" if kind == "shared" else "private"
        if workspace_scope not in ("private", "shared"):
            raise RequestRejected("invalid_settings")
        if kind == "shared" and workspace_scope != "shared":
            raise RequestRejected("invalid_settings")
        queue = settings.get("COMPUTEMCP_QUEUE", "")
        environment = settings.get("COMPUTEMCP_ENVIRONMENT", "")
        suffix = "/queues/%s/environments/%s" % (queue, environment)
        if not home_base.endswith(suffix):
            raise RequestRejected("invalid_settings")
        target_root = home_base[: -len(suffix)]
        expected_root = target_root + "/workspaces"
        if workspace_scope == "shared":
            expected = expected_root + "/shared"
        else:
            if kind != "private":
                raise RequestRejected("invalid_settings")
            client_id = settings.get("COMPUTEMCP_CLIENT_ID", "")
            expected = expected_root + "/agents/" + client_id
        if workspace_dir != expected:
            raise RequestRejected("invalid_settings")
        forbidden = [
            settings.get("COMPUTEMCP_STORAGE_ROOT", ""),
            settings.get("COMPUTEMCP_STATE_DIR", ""),
            settings.get("COMPUTEMCP_ENVIRONMENT_DIR", ""),
            settings.get("COMPUTEMCP_IMAGE_DIR", ""),
            settings.get("COMPUTEMCP_WRITABLE_SANDBOX_DIR", ""),
            settings.get("COMPUTEMCP_HOST_HOME", ""),
            settings.get("COMPUTEMCP_BUNDLE_DIR", ""),
        ]
        storage_root = settings.get("COMPUTEMCP_STORAGE_ROOT", "")
        if storage_root:
            forbidden.extend(
                [
                    storage_root + "/bundle",
                    storage_root + "/" + settings.get("COMPUTEMCP_SYSTEM", "")
                    + "/state",
                ]
            )
        for item in forbidden:
            if not item:
                continue
            if (
                workspace_dir == item
                or workspace_dir.startswith(item + "/")
                or item.startswith(workspace_dir + "/")
            ):
                raise RequestRejected("invalid_settings")
    elif workspace_mode or workspace_scope:
        raise RequestRejected("invalid_settings")

    run_mode = settings.get("COMPUTEMCP_RUN_MODE", "")
    run_payload = settings.get("COMPUTEMCP_RUN_PAYLOAD", "")
    if run_mode:
        if run_mode != "headless":
            raise RequestRejected("invalid_settings")
        if settings.get("COMPUTEMCP_JOB_KIND") != "private":
            raise RequestRejected("invalid_settings")
        if not run_payload:
            raise RequestRejected("invalid_settings")
        if len(run_payload) > _RUN_PAYLOAD_B64_MAX:
            raise RequestRejected("request_too_large")
        try:
            raw = base64.b64decode(run_payload.encode("ascii"), validate=True)
        except Exception:
            raise RequestRejected("invalid_settings") from None
        if len(raw) > 49152 or b"\x00" in raw:
            raise RequestRejected("invalid_settings")
        try:
            payload = json.loads(raw.decode("utf-8"))
        except Exception:
            raise RequestRejected("invalid_settings") from None
        if (
            not isinstance(payload, dict)
            or set(payload) != {"version", "argv", "env", "cwd"}
            or payload.get("version") != 1
        ):
            raise RequestRejected("invalid_settings")
        argv = payload.get("argv")
        if (
            not isinstance(argv, list)
            or not argv
            or any(
                not isinstance(item, str)
                or not item
                or "\x00" in item
                or "\r" in item
                for item in argv
            )
        ):
            raise RequestRejected("invalid_settings")
        if not argv[0]:
            raise RequestRejected("invalid_settings")
        env = payload.get("env")
        if not isinstance(env, dict) or len(env) > 64:
            raise RequestRejected("invalid_settings")
        total_env = 0
        for key, value in env.items():
            if (
                not isinstance(key, str)
                or not _ENV_KEY_RE.match(key)
                or key.startswith("COMPUTEMCP_")
                or key in _RUN_ENV_FORBIDDEN_KEYS
                or not isinstance(value, str)
                or "\x00" in value
                or "\r" in value
                or (key == "PATH" and not _run_env_path_value_valid(value))
                or (
                    key == "ONEAPI_ROOT"
                    and not _run_env_absolute_path_valid(value)
                )
            ):
                raise RequestRejected("invalid_settings")
            total_env += len(key) + len(value)
            if len(value) > 2048 or total_env > 8192:
                raise RequestRejected("invalid_settings")
        cwd = payload.get("cwd")
        if cwd is not None:
            if (
                not isinstance(cwd, str)
                or not cwd.startswith("/")
                or ".." in cwd.split("/")
                or any(
                    ord(ch) < 0x20 or ord(ch) == 0x7F
                    for ch in cwd
                )
            ):
                raise RequestRejected("invalid_settings")
            ssh_user = settings.get("COMPUTEMCP_SSH_USER", "")
            if not ssh_user or not _CONTAINER_USER_RE.match(ssh_user):
                raise RequestRejected("invalid_settings")
            allowed_cwd = ["/home/" + ssh_user]
            if workspace_dir:
                allowed_cwd.append("/computemcp/workspace")
            allowed_cwd.extend(data_cwd_roots)
            if not any(
                cwd == prefix or cwd.startswith(prefix + "/")
                for prefix in allowed_cwd
            ):
                raise RequestRejected("invalid_settings")
    elif run_payload:
        raise RequestRejected("invalid_settings")


_CSI_PARAM_BYTES = frozenset(b"0123456789;?")


def _utf8_scalar_info(lead):
    """Return (length, (second_lo, second_hi)) for a valid UTF-8 lead byte."""
    if lead < 0xC2:
        return None
    if lead <= 0xDF:
        return 2, (0x80, 0xBF)
    if lead <= 0xEF:
        if lead == 0xE0:
            return 3, (0xA0, 0xBF)
        if lead == 0xED:
            return 3, (0x80, 0x9F)
        return 3, (0x80, 0xBF)
    if lead <= 0xF4:
        if lead == 0xF0:
            return 4, (0x90, 0xBF)
        if lead == 0xF4:
            return 4, (0x80, 0x8F)
        return 4, (0x80, 0xBF)
    return None


def _utf8_continuation_ok(info, index, byte):
    if index == 1:
        lo, hi = info[1]
        return lo <= byte <= hi
    return 0x80 <= byte <= 0xBF


def _decode_utf8_scalar(data, index):
    """Decode one complete valid UTF-8 scalar at index, else return None."""
    lead = data[index]
    if lead < 0x80:
        return chr(lead), 1
    info = _utf8_scalar_info(lead)
    if info is None:
        return None
    length = info[0]
    if index + length > len(data):
        return None
    for offset in range(1, length):
        if not _utf8_continuation_ok(info, offset, data[index + offset]):
            return None
    try:
        return data[index : index + length].decode("utf-8"), length
    except UnicodeDecodeError:
        return None


def _parse_csi_end(data, start, limit):
    """Return the exclusive end of a bounded CSI at start within limit.

    Returns None when the grammar is invalid, no final byte is present before
    limit, or the sequence exceeds LOG_ANSI_CSI_MAX_BYTES.
    """
    if start + 1 >= limit:
        return None
    if data[start] != 0x1B or data[start + 1] != 0x5B:
        return None
    bound = min(limit, start + LOG_ANSI_CSI_MAX_BYTES)
    index = start + 2
    while index < bound and data[index] in _CSI_PARAM_BYTES:
        index += 1
    while index < bound and 0x20 <= data[index] <= 0x2F:
        index += 1
    if index < bound and 0x40 <= data[index] <= 0x7E:
        end = index + 1
        if end - start <= LOG_ANSI_CSI_MAX_BYTES:
            return end
    return None


def _sanitize_log_bytes(data):
    """Deterministic bounded byte sanitizer shared by legacy and paged logs."""
    if data is None:
        return ""
    out = []
    index = 0
    length = len(data)
    while index < length:
        byte = data[index]
        if byte == 0x1B and index + 1 < length and data[index + 1] == 0x5B:
            end = _parse_csi_end(data, index, length)
            if end is not None:
                index = end
                continue
            out.append(" ")
            index += 1
            continue
        if byte < 0x80:
            ch = chr(byte)
            index += 1
        else:
            decoded = _decode_utf8_scalar(data, index)
            if decoded is None:
                out.append("\ufffd")
                index += 1
                continue
            ch, scalar_length = decoded
            index += scalar_length
        if ch in ("\n", "\t"):
            out.append(ch)
            continue
        code = ord(ch)
        if code < 0x20 or code == 0x7F or unicodedata.category(ch) in ("Cc", "Cf"):
            out.append(" ")
        else:
            out.append(ch)
    return "".join(out)


def _trailing_utf8_incomplete(data, boundary):
    """Find the longest trailing suffix of data[:boundary] that is an
    incomplete prefix of a valid UTF-8 scalar.

    Returns (start, scalar_end_or_None).  scalar_end is the exclusive end of
    the completed scalar when all completion bytes are present and valid.
    """
    if boundary <= 0:
        return None, None
    earliest = max(0, boundary - 3)
    for start in range(earliest, boundary):
        info = _utf8_scalar_info(data[start])
        if info is None:
            continue
        scalar_length = info[0]
        present = boundary - start
        if present >= scalar_length:
            continue
        prefix_ok = True
        for offset in range(1, present):
            if not _utf8_continuation_ok(info, offset, data[start + offset]):
                prefix_ok = False
                break
        if not prefix_ok:
            continue
        scalar_end = None
        end = start + scalar_length
        if end <= len(data):
            completion_ok = True
            for offset in range(present, scalar_length):
                if not _utf8_continuation_ok(
                    info, offset, data[start + offset]
                ):
                    completion_ok = False
                    break
            if completion_ok:
                scalar_end = end
        return start, scalar_end
    return None, None


def _find_crossing_csi(data, boundary):
    """Find a bounded CSI starting before boundary and ending after it."""
    upper = min(boundary, len(data))
    if upper <= 0:
        return None, None
    start = data.rfind(b"\x1b", 0, upper)
    if start < 0:
        return None, None
    end = _parse_csi_end(data, start, len(data))
    if end is None or end <= boundary:
        return None, None
    return start, end


def _log_page_safe_cut(window, limit):
    """Choose a safe raw cut <= len(window) for one non-EOF log page."""
    if not window:
        return 0
    boundary = min(limit, len(window))
    if boundary <= 0:
        return 1
    backups = []
    extension = None
    utf8_start, scalar_end = _trailing_utf8_incomplete(window, boundary)
    if utf8_start is not None:
        if utf8_start > 0:
            backups.append(utf8_start)
        elif scalar_end is not None and scalar_end <= len(window):
            extension = scalar_end
    csi_start, csi_end = _find_crossing_csi(window, boundary)
    if csi_start is not None:
        if csi_start > 0:
            backups.append(csi_start)
        elif csi_end <= len(window):
            extension = csi_end
    if extension is not None and not backups:
        cut = extension
    else:
        cut = min([boundary] + backups)
    if cut <= 0:
        cut = 1
    if cut > len(window):
        cut = len(window)
    if cut < 1:
        cut = 1
    return cut


def _read_bounded_log_file(path, max_bytes, code="logs_unavailable"):
    """Return (bytes_or_None, truncated) for a regular owner file, no symlinks."""
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return None, False
    except OSError:
        raise RequestRejected(code)
    if (
        os.path.islink(path)
        or not stat.S_ISREG(st.st_mode)
        or st.st_uid != os.getuid()
    ):
        raise RequestRejected("invalid_log_file")
    size = st.st_size
    truncated = size > max_bytes
    try:
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(path, flags)
        with os.fdopen(fd, "rb") as handle:
            if truncated:
                handle.seek(size - max_bytes)
            data = handle.read(max_bytes + 1)
    except OSError:
        raise RequestRejected(code)
    if len(data) > max_bytes:
        data = data[-max_bytes:]
        truncated = True
    return data, truncated


def _validate_log_state_dir(settings_path, managed_job_id):
    path = _validate_managed_path(settings_path, "invalid_settings_path")
    parts = path.split("/")
    if (
        len(parts) < 5
        or parts[-2] != managed_job_id
        or parts[-3] != "jobs"
        or parts[-4] != "state"
        or not _SETTINGS_BASENAME_RE.match(parts[-1])
    ):
        raise RequestRejected("invalid_settings_path")
    state_dir = os.path.dirname(path)
    jobs_dir = os.path.dirname(state_dir)
    state_root = os.path.dirname(jobs_dir)
    for directory in (state_root, jobs_dir, state_dir):
        try:
            st = os.lstat(directory)
        except FileNotFoundError:
            raise RequestRejected("logs_unavailable")
        except OSError:
            raise RequestRejected("logs_unavailable")
        if (
            os.path.islink(directory)
            or not stat.S_ISDIR(st.st_mode)
            or st.st_uid != os.getuid()
            or (st.st_mode & 0o022)
        ):
            raise RequestRejected("invalid_settings_path")
    try:
        real_dir = os.path.realpath(state_dir)
    except OSError:
        raise RequestRejected("logs_unavailable")
    if not real_dir.endswith("/state/jobs/" + managed_job_id):
        raise RequestRejected("invalid_settings_path")
    return state_dir


def _summarize_result_payload(payload, *, strict=True):
    try:
        if not isinstance(payload, dict):
            return None
        result = {}
        for key in (
            "version",
            "job_id",
            "slurm_job_id",
            "exit_code",
            "state",
            "finished_at",
        ):
            if key not in payload:
                continue
            value = payload[key]
            if key in ("version", "exit_code"):
                if strict:
                    if type(value) is not int:
                        return None
                    result[key] = value
                elif isinstance(value, int) and not isinstance(value, bool):
                    result[key] = value
            elif key == "finished_at":
                if strict:
                    if type(value) is int:
                        result[key] = value
                    elif type(value) is float:
                        if not math.isfinite(value):
                            return None
                        result[key] = value
                    else:
                        return None
                elif isinstance(value, (int, float)) and not isinstance(
                    value, bool
                ):
                    result[key] = value
            elif strict:
                if type(value) is not str:
                    return None
                if len(value) > 256:
                    continue
                try:
                    value.encode("utf-8")
                except UnicodeEncodeError:
                    return None
                result[key] = value
            elif isinstance(value, str) and len(value) <= 256:
                result[key] = value
        return result or None
    except Exception:
        return None


def _read_log_result(state_dir):
    raw, _truncated = _read_bounded_log_file(
        os.path.join(state_dir, "result.json"), _LOG_RESULT_BYTES
    )
    if raw is None:
        return None
    try:
        payload = json.loads(raw.decode("utf-8"))
    except Exception:
        return None
    return _summarize_result_payload(payload, strict=False)


def _read_guarded_result(state_dir, expected_job_id, expected_scheduler_id):
    """Best-effort guarded result metadata for paging logs and artifacts."""
    try:
        raw, _truncated = _read_bounded_log_file(
            os.path.join(state_dir, "result.json"), _LOG_RESULT_BYTES
        )
        if raw is None:
            return None
        payload = _load_strict_json_object(raw)
        if payload is None:
            return None
        if "job_id" in payload and payload.get("job_id") != expected_job_id:
            return None
        if (
            expected_scheduler_id is not None
            and "slurm_job_id" in payload
            and payload.get("slurm_job_id") != expected_scheduler_id
        ):
            return None
        summary = _summarize_result_payload(payload)
        if summary is None:
            return None
        _encode_result(summary)
        return summary
    except Exception:
        return None


def _validate_retrieval_state_dir(settings_path, managed_job_id):
    if not isinstance(settings_path, str) or not settings_path:
        raise RequestRejected("missing_required_filter")
    try:
        path = _validate_managed_path(settings_path, "state_dir_invalid")
    except RequestRejected:
        raise RequestRejected("state_dir_invalid")
    parts = path.split("/")
    if (
        len(parts) < 5
        or parts[-2] != managed_job_id
        or parts[-3] != "jobs"
        or parts[-4] != "state"
        or not _SETTINGS_BASENAME_RE.match(parts[-1])
    ):
        raise RequestRejected("state_dir_invalid")
    state_dir = os.path.dirname(path)
    jobs_dir = os.path.dirname(state_dir)
    state_root = os.path.dirname(jobs_dir)
    for directory in (state_root, jobs_dir, state_dir):
        try:
            st = os.lstat(directory)
        except FileNotFoundError:
            raise RequestRejected("job_state_missing")
        except OSError:
            raise RequestRejected("job_state_unreadable")
        if (
            stat.S_ISLNK(st.st_mode)
            or not stat.S_ISDIR(st.st_mode)
            or st.st_uid != os.getuid()
            or (st.st_mode & 0o022)
        ):
            raise RequestRejected("state_dir_invalid")
    try:
        real_dir = os.path.realpath(state_dir)
    except OSError:
        raise RequestRejected("job_state_unreadable")
    if not real_dir.endswith("/state/jobs/" + managed_job_id):
        raise RequestRejected("state_dir_invalid")
    return state_dir


def _verify_settings_file_retrieval(settings_path, managed_job_id):
    path = _validate_managed_path(settings_path, "state_dir_invalid")
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        raise RequestRejected("settings_missing")
    except OSError:
        raise RequestRejected("job_state_unreadable")
    if (
        stat.S_ISLNK(st.st_mode)
        or not stat.S_ISREG(st.st_mode)
        or st.st_uid != os.getuid()
        or (st.st_mode & 0o077)
    ):
        raise RequestRejected("settings_insecure")
    if st.st_size <= 0 or st.st_size > MAX_SETTINGS_BYTES:
        raise RequestRejected("settings_invalid")
    flags = (
        os.O_RDONLY
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_NONBLOCK", 0)
    )
    try:
        fd = os.open(path, flags)
    except FileNotFoundError:
        raise RequestRejected("settings_missing")
    except OSError:
        raise RequestRejected("job_state_unreadable")
    try:
        fst = os.fstat(fd)
    except OSError:
        os.close(fd)
        raise RequestRejected("job_state_unreadable")
    if (
        not stat.S_ISREG(fst.st_mode)
        or fst.st_uid != os.getuid()
        or (fst.st_dev, fst.st_ino) != (st.st_dev, st.st_ino)
    ):
        os.close(fd)
        raise RequestRejected("settings_insecure")
    try:
        with os.fdopen(fd, "rb") as handle:
            data = handle.read(MAX_SETTINGS_BYTES + 1)
    except OSError:
        raise RequestRejected("job_state_unreadable")
    if len(data) > MAX_SETTINGS_BYTES or b"\x00" in data or b"\r" in data:
        raise RequestRejected("settings_invalid")
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise RequestRejected("settings_invalid")
    frozen = _parse_frozen_settings_text(text, managed_job_id)
    return "sha256:" + hashlib.sha256(data).hexdigest(), frozen


def _load_retrieval_data_plan(state_dir, expected_data_plan_digest):
    if expected_data_plan_digest is not None:
        if (
            not isinstance(expected_data_plan_digest, str)
            or not _ARTIFACT_HEX64_RE.match(expected_data_plan_digest)
        ):
            raise RequestRejected("invalid_request")
    path = os.path.join(state_dir, "data-plan.json")
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        if expected_data_plan_digest is not None:
            raise RequestRejected("data_plan_missing")
        return None
    except OSError:
        raise RequestRejected("job_state_unreadable")
    if expected_data_plan_digest is None:
        raise RequestRejected("constraint_mismatch")
    if (
        stat.S_ISLNK(st.st_mode)
        or not stat.S_ISREG(st.st_mode)
        or st.st_uid != os.getuid()
        or st.st_size > _DATA_PLAN_MAX_BYTES
    ):
        raise RequestRejected("data_plan_invalid")
    flags = (
        os.O_RDONLY
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_NONBLOCK", 0)
    )
    try:
        fd = os.open(path, flags)
    except FileNotFoundError:
        raise RequestRejected("data_plan_missing")
    except OSError:
        raise RequestRejected("job_state_unreadable")
    try:
        fst = os.fstat(fd)
    except OSError:
        os.close(fd)
        raise RequestRejected("job_state_unreadable")
    if (
        not stat.S_ISREG(fst.st_mode)
        or fst.st_uid != os.getuid()
        or fst.st_size > _DATA_PLAN_MAX_BYTES
        or (fst.st_dev, fst.st_ino) != (st.st_dev, st.st_ino)
    ):
        os.close(fd)
        raise RequestRejected("data_plan_invalid")
    try:
        with os.fdopen(fd, "rb") as handle:
            raw = handle.read(_DATA_PLAN_MAX_BYTES + 1)
    except OSError:
        raise RequestRejected("job_state_unreadable")
    if len(raw) > _DATA_PLAN_MAX_BYTES:
        raise RequestRejected("data_plan_invalid")
    doc = _load_strict_json_object(raw)
    if doc is None:
        raise RequestRejected("data_plan_invalid")
    try:
        plan = _validate_data_mounts(doc)
    except RequestRejected:
        raise RequestRejected("data_plan_invalid")
    if plan["plan_digest"] != "sha256:" + expected_data_plan_digest:
        raise RequestRejected("constraint_mismatch")
    return plan


def _validate_retrieval_settings(
    frozen, managed_job_id, settings_path, expected_data_plan_digest
):
    if expected_data_plan_digest is not None:
        if (
            not isinstance(expected_data_plan_digest, str)
            or not _ARTIFACT_HEX64_RE.match(expected_data_plan_digest)
        ):
            raise RequestRejected("invalid_request")
    if not isinstance(frozen, dict) or not frozen:
        raise RequestRejected("settings_invalid")
    if not isinstance(managed_job_id, str) or not _JOB_ID_RE.match(managed_job_id):
        raise RequestRejected("invalid_request")
    try:
        path = _validate_managed_path(settings_path, "state_dir_invalid")
    except RequestRejected:
        raise RequestRejected("state_dir_invalid")
    if MANAGED_SETTINGS_REQUIRED - set(frozen):
        raise RequestRejected("settings_invalid")
    result = dict(frozen)
    if result.get("COMPUTEMCP_JOB_ID") != managed_job_id:
        raise RequestRejected("constraint_mismatch")
    if result.get("COMPUTEMCP_JOB_KIND") != "private":
        raise RequestRejected("constraint_mismatch")
    if result.get("COMPUTEMCP_RUN_MODE") != "headless":
        raise RequestRejected("constraint_mismatch")
    system = result.get("COMPUTEMCP_SYSTEM")
    if not isinstance(system, str) or system in (".", "..") or not _IDENT_RE.match(system):
        raise RequestRejected("settings_invalid")
    try:
        storage_root = _validate_managed_path(
            result.get("COMPUTEMCP_STORAGE_ROOT"), "settings_invalid"
        )
        state_dir_setting = _validate_managed_path(
            result.get("COMPUTEMCP_STATE_DIR"), "settings_invalid"
        )
    except RequestRejected:
        raise RequestRejected("settings_invalid")
    expected_state = "%s/%s/state/jobs/%s" % (
        storage_root,
        system,
        managed_job_id,
    )
    if state_dir_setting != expected_state:
        raise RequestRejected("constraint_mismatch")
    expected_path = "%s/srun-%s.settings" % (state_dir_setting, system)
    if path != expected_path:
        raise RequestRejected("constraint_mismatch")
    client_id = result.get("COMPUTEMCP_CLIENT_ID", "")
    if not client_id or client_id in (".", "..") or not _IDENT_RE.match(client_id):
        raise RequestRejected("settings_invalid")
    if result.get("COMPUTEMCP_ROOT_MODE") not in ("fakeroot", "clean"):
        raise RequestRejected("settings_invalid")
    if result.get("COMPUTEMCP_CONTAINER_RUNTIME") not in (
        "apptainer",
        "docker",
        "podman",
    ):
        raise RequestRejected("settings_invalid")
    bundle_dir = _bundle_dir()
    if "COMPUTEMCP_BUNDLE_DIR" in result:
        if result["COMPUTEMCP_BUNDLE_DIR"] != bundle_dir:
            raise RequestRejected("constraint_mismatch")
    result["COMPUTEMCP_BUNDLE_DIR"] = bundle_dir
    if "COMPUTEMCP_DEPLOYMENT_GENERATION" in result:
        if not re.match(
            r"^[0-9]{1,12}$", result["COMPUTEMCP_DEPLOYMENT_GENERATION"]
        ):
            raise RequestRejected("settings_invalid")
    if "COMPUTEMCP_DATA_ACTIVATION_TIMEOUT" in result:
        activation_timeout = result["COMPUTEMCP_DATA_ACTIVATION_TIMEOUT"]
        if not re.match(r"^[0-9]{1,5}$", activation_timeout):
            raise RequestRejected("settings_invalid")
        if not 1 <= int(activation_timeout) <= 3600:
            raise RequestRejected("settings_invalid")
    if "COMPUTEMCP_PREPARED_SANDBOX" in result:
        if result["COMPUTEMCP_PREPARED_SANDBOX"] not in ("0", "1"):
            raise RequestRejected("settings_invalid")
    if "COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS" in result:
        wait_value = result["COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS"]
        if not isinstance(wait_value, str) or not re.match(
            r"^[0-9]+(?:\.[0-9]+)?$", wait_value
        ):
            raise RequestRejected("settings_invalid")
        try:
            wait_seconds = float(wait_value)
        except ValueError:
            raise RequestRejected("settings_invalid")
        if wait_seconds < 0 or wait_seconds > 86400:
            raise RequestRejected("settings_invalid")
    try:
        _validate_v2_settings(result)
    except RequestRejected as exc:
        if exc.code == "invalid_settings":
            raise RequestRejected("settings_invalid") from None
        raise
    state_dir = os.path.dirname(path)
    validated_plan = _load_retrieval_data_plan(
        state_dir, expected_data_plan_digest
    )
    data_selected = (
        "COMPUTEMCP_DEPLOYMENT_GENERATION" in result
        or "COMPUTEMCP_DATA_ACTIVATION_TIMEOUT" in result
    )
    if data_selected and validated_plan is None:
        raise RequestRejected("data_plan_missing")
    try:
        _validate_workspace_and_run_settings(result, data_mounts=validated_plan)
    except RequestRejected as exc:
        if exc.code in ("invalid_settings", "request_too_large"):
            raise RequestRejected("settings_invalid") from None
        if exc.code == "invalid_data_mounts":
            raise RequestRejected("invalid_data_mounts") from None
        raise
    if "COMPUTEMCP_SRUN_ARGS" in result:
        try:
            _validate_srun_args_text(result["COMPUTEMCP_SRUN_ARGS"])
        except RequestRejected as exc:
            if exc.code in ("invalid_settings", "forbidden_option"):
                raise RequestRejected("settings_invalid") from None
            raise
    return result, validated_plan


def _open_log_for_page(path):
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return None, None
    except OSError:
        raise RequestRejected("logs_unavailable")
    if (
        stat.S_ISLNK(st.st_mode)
        or not stat.S_ISREG(st.st_mode)
        or st.st_uid != os.getuid()
    ):
        raise RequestRejected("invalid_log_file")
    flags = (
        os.O_RDONLY
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_NONBLOCK", 0)
    )
    try:
        fd = os.open(path, flags)
    except FileNotFoundError:
        return None, None
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise RequestRejected("invalid_log_file")
        raise RequestRejected("logs_unavailable")
    try:
        fst = os.fstat(fd)
    except OSError:
        os.close(fd)
        raise RequestRejected("logs_unavailable")
    if (
        not stat.S_ISREG(fst.st_mode)
        or fst.st_uid != os.getuid()
        or (fst.st_dev, fst.st_ino) != (st.st_dev, st.st_ino)
    ):
        os.close(fd)
        raise RequestRejected("invalid_log_file")
    return fd, fst


def _pread_log_bytes(fd, offset, count):
    buf = bytearray()
    while len(buf) < count:
        try:
            chunk = os.pread(fd, count - len(buf), offset + len(buf))
        except InterruptedError:
            continue
        except OSError:
            raise RequestRejected("logs_unavailable")
        if not chunk:
            break
        buf.extend(chunk)
    return bytes(buf)


def _paginate_log_stream(state_dir, scheduler_id, suffix, offset, limit):
    path = os.path.join(state_dir, "slurm-%s.%s" % (scheduler_id, suffix))
    fd, st = _open_log_for_page(path)
    if fd is None:
        return {
            "text": "",
            "present": False,
            "offset": offset,
            "next_offset": offset,
            "size": None,
            "eof": True,
            "complete": True,
            "truncated": False,
        }
    try:
        size = st.st_size
        if offset >= size:
            raw_page = b""
            next_offset = size
        else:
            remaining = size - offset
            read_count = (
                remaining
                if remaining <= limit
                else min(remaining, limit + LOG_ANSI_CSI_MAX_BYTES)
            )
            window = _pread_log_bytes(fd, offset, read_count)
            if not window:
                try:
                    fst = os.fstat(fd)
                except OSError:
                    raise RequestRejected("logs_unavailable")
                new_size = fst.st_size
                if new_size <= offset:
                    size = new_size
                    raw_page = b""
                    next_offset = new_size
                else:
                    size = new_size
                    remaining = size - offset
                    read_count = (
                        remaining
                        if remaining <= limit
                        else min(
                            remaining, limit + LOG_ANSI_CSI_MAX_BYTES
                        )
                    )
                    window = _pread_log_bytes(fd, offset, read_count)
                    if not window:
                        raise RequestRejected("logs_unavailable")
                    raw_page = None
            else:
                raw_page = None
            if raw_page is None:
                remaining = size - offset
                if remaining <= limit:
                    raw_page = window
                    next_offset = offset + len(raw_page)
                else:
                    cut = _log_page_safe_cut(window, limit)
                    if cut < 1:
                        cut = 1
                    if cut > len(window):
                        cut = len(window)
                    raw_page = window[:cut]
                    next_offset = offset + len(raw_page)
                    if next_offset > size:
                        next_offset = size
                    if next_offset <= offset:
                        if raw_page:
                            next_offset = offset + len(raw_page)
                        else:
                            next_offset = size
        eof = next_offset >= size
        return {
            "text": _sanitize_log_bytes(raw_page),
            "present": True,
            "offset": offset,
            "next_offset": next_offset,
            "size": size,
            "eof": eof,
            "complete": eof,
            "truncated": next_offset < size,
        }
    finally:
        os.close(fd)


def _validate_expected_data_plan_digest(obj):
    value = obj.get(OBSERVE_DATA_PLAN_DIGEST_FIELD)
    if value is None:
        return None
    if not isinstance(value, str) or not _ARTIFACT_HEX64_RE.match(value):
        raise RequestRejected("invalid_request")
    return value


def _validate_log_paging_request(obj):
    if "log_offset" not in obj:
        if "log_limit" in obj:
            raise RequestRejected("invalid_request")
        return None, None
    offset = obj.get("log_offset")
    if not _is_int(offset) or offset < 0:
        raise RequestRejected("invalid_request")
    if "log_limit" in obj:
        limit = obj.get("log_limit")
    else:
        limit = MAX_LOG_PAGING_LIMIT
    if (
        not _is_int(limit)
        or not MIN_LOG_PAGING_LIMIT <= limit <= MAX_LOG_PAGING_LIMIT
    ):
        raise RequestRejected("invalid_request")
    _validate_expected_data_plan_digest(obj)
    return offset, limit


def _handle_logs_read(obj, fields):
    managed_job_id = fields["managed_job_id"]
    scheduler_id = fields["scheduler_id"]
    settings_path = obj.get("settings_path")
    if (
        not isinstance(managed_job_id, str)
        or not managed_job_id
        or not isinstance(scheduler_id, str)
        or not scheduler_id
        or not isinstance(settings_path, str)
        or not settings_path
    ):
        raise RequestRejected("missing_required_filter")
    paging = "log_offset" in obj or "log_limit" in obj
    if paging:
        offset, limit = _validate_log_paging_request(obj)
        if not isinstance(scheduler_id, str) or not _SCHEDULER_ID_RE.match(
            scheduler_id
        ):
            raise RequestRejected("invalid_request")
        expected_digest = _validate_expected_data_plan_digest(obj)
        state_dir = _validate_retrieval_state_dir(
            settings_path, managed_job_id
        )
        _settings_sha, frozen = _verify_settings_file_retrieval(
            settings_path, managed_job_id
        )
        _validate_retrieval_settings(
            frozen, managed_job_id, settings_path, expected_digest
        )
        out_fields = _paginate_log_stream(
            state_dir, scheduler_id, "out", offset, limit
        )
        err_fields = _paginate_log_stream(
            state_dir, scheduler_id, "err", offset, limit
        )
        guarded = _read_guarded_result(
            state_dir, managed_job_id, scheduler_id
        )
        record = {
            "managed_job_id": managed_job_id,
            "scheduler_id": scheduler_id,
            "stdout": out_fields["text"],
            "stderr": err_fields["text"],
            "stdout_present": out_fields["present"],
            "stderr_present": err_fields["present"],
            "stdout_truncated": out_fields["truncated"],
            "stderr_truncated": err_fields["truncated"],
            "stdout_offset": offset,
            "stdout_next_offset": out_fields["next_offset"],
            "stdout_size": out_fields["size"],
            "stdout_eof": out_fields["eof"],
            "stdout_complete": out_fields["complete"],
            "stderr_offset": offset,
            "stderr_next_offset": err_fields["next_offset"],
            "stderr_size": err_fields["size"],
            "stderr_eof": err_fields["eof"],
            "stderr_complete": err_fields["complete"],
            "paging": True,
            "log_offset": offset,
            "log_limit": limit,
            "result": guarded,
        }
        return make_result(
            "ok",
            "ok",
            records=[record],
            observed_at=utc_now(),
            parser_version=LOGS_PARSER_VERSION,
            remote_cost=1,
        )
    state_dir = _validate_log_state_dir(settings_path, managed_job_id)
    stdout_raw, stdout_truncated = _read_bounded_log_file(
        os.path.join(state_dir, "slurm-%s.out" % scheduler_id),
        _LOG_TAIL_BYTES,
    )
    stderr_raw, stderr_truncated = _read_bounded_log_file(
        os.path.join(state_dir, "slurm-%s.err" % scheduler_id),
        _LOG_TAIL_BYTES,
    )
    record = {
        "managed_job_id": managed_job_id,
        "scheduler_id": scheduler_id,
        "stdout": _sanitize_log_bytes(stdout_raw),
        "stderr": _sanitize_log_bytes(stderr_raw),
        "stdout_present": stdout_raw is not None,
        "stderr_present": stderr_raw is not None,
        "stdout_truncated": stdout_truncated,
        "stderr_truncated": stderr_truncated,
        "result": _read_log_result(state_dir),
    }
    return make_result(
        "ok",
        "ok",
        records=[record],
        observed_at=utc_now(),
        parser_version=LOGS_PARSER_VERSION,
        remote_cost=1,
    )


def _validate_artifact_relative_path(value, *, allow_empty):
    if not isinstance(value, str):
        raise RequestRejected("path_invalid")
    if value == "":
        if allow_empty:
            return value
        raise RequestRejected("path_invalid")
    if "\\" in value:
        raise RequestRejected("path_invalid")
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError:
        raise RequestRejected("path_invalid")
    if len(encoded) > ARTIFACT_PATH_MAX_BYTES:
        raise RequestRejected("path_invalid")
    for ch in value:
        code = ord(ch)
        if code < 0x20 or code == 0x7F:
            raise RequestRejected("path_invalid")
        if unicodedata.category(ch) in ("Cc", "Cf", "Cs"):
            raise RequestRejected("path_invalid")
    if value.startswith("/") or value.endswith("/") or "//" in value:
        raise RequestRejected("path_invalid")
    for part in value.split("/"):
        if part in ("", ".", ".."):
            raise RequestRejected("path_invalid")
        try:
            part_bytes = part.encode("utf-8")
        except UnicodeEncodeError:
            raise RequestRejected("path_invalid")
        if len(part_bytes) > ARTIFACT_PATH_COMPONENT_MAX_BYTES:
            raise RequestRejected("path_invalid")
    return value


def _artifact_cursor_encode(after_path):
    payload = json.dumps(
        {"after": after_path, "v": 1},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    token = base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")
    if len(token) > ARTIFACT_CURSOR_MAX_CHARS:
        raise RequestRejected("path_invalid")
    return token


def _artifact_cursor_decode(value):
    if (
        not isinstance(value, str)
        or not value
        or len(value) > ARTIFACT_CURSOR_MAX_CHARS
        or not _ARTIFACT_CURSOR_CHARS_RE.match(value)
    ):
        raise RequestRejected("invalid_cursor")
    padded = value + "=" * ((4 - len(value) % 4) % 4)
    try:
        raw = base64.b64decode(
            padded.encode("ascii"), altchars=b"-_", validate=True
        )
    except (binascii.Error, ValueError, UnicodeEncodeError):
        raise RequestRejected("invalid_cursor")
    try:
        raw.decode("utf-8")
    except UnicodeDecodeError:
        raise RequestRejected("invalid_cursor")
    doc = _load_strict_json_object(raw)
    if not isinstance(doc, dict) or set(doc) != {"after", "v"}:
        raise RequestRejected("invalid_cursor")
    if type(doc.get("v")) is not int or doc.get("v") != 1:
        raise RequestRejected("invalid_cursor")
    after = doc.get("after")
    if not isinstance(after, str):
        raise RequestRejected("invalid_cursor")
    try:
        _validate_artifact_relative_path(after, allow_empty=False)
    except RequestRejected:
        raise RequestRejected("invalid_cursor")
    try:
        canonical = _artifact_cursor_encode(after)
    except RequestRejected:
        raise RequestRejected("invalid_cursor")
    if canonical != value:
        raise RequestRejected("invalid_cursor")
    return after


def _open_artifact_root(root):
    try:
        st = os.lstat(root)
    except FileNotFoundError:
        raise RequestRejected("mount_unavailable")
    except OSError:
        raise RequestRejected("mount_unavailable")
    if stat.S_ISLNK(st.st_mode):
        raise RequestRejected("symlink_rejected")
    if not stat.S_ISDIR(st.st_mode):
        raise RequestRejected("mount_unavailable")
    flags = (
        os.O_RDONLY
        | getattr(os, "O_DIRECTORY", 0)
        | getattr(os, "O_NOFOLLOW", 0)
    )
    try:
        fd = os.open(root, flags)
    except OSError as exc:
        if exc.errno == errno.ELOOP:
            raise RequestRejected("symlink_rejected")
        raise RequestRejected("mount_unavailable")
    try:
        fst = os.fstat(fd)
    except OSError:
        os.close(fd)
        raise RequestRejected("mount_unavailable")
    if not stat.S_ISDIR(fst.st_mode):
        os.close(fd)
        raise RequestRejected("path_invalid")
    if (fst.st_dev, fst.st_ino) != (st.st_dev, st.st_ino):
        os.close(fd)
        raise RequestRejected("symlink_rejected")
    return fd, fst


def _stat_artifact_component(parent_fd, name):
    try:
        return os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    except FileNotFoundError:
        raise RequestRejected("artifact_not_found")
    except OSError:
        raise RequestRejected("path_invalid")


def _walk_artifact_path(root_fd, relative_path, *, want_dir):
    parts = relative_path.split("/") if relative_path else []
    if not parts:
        if not want_dir:
            raise RequestRejected("path_invalid")
        try:
            return os.dup(root_fd)
        except OSError:
            raise RequestRejected("path_invalid")
    current_fd = None
    dir_fd = root_fd
    dir_flags = (
        os.O_RDONLY
        | getattr(os, "O_DIRECTORY", 0)
        | getattr(os, "O_NOFOLLOW", 0)
    )
    file_flags = (
        os.O_RDONLY
        | getattr(os, "O_NOFOLLOW", 0)
        | getattr(os, "O_NONBLOCK", 0)
    )
    try:
        for index, part in enumerate(parts):
            is_last = index == len(parts) - 1
            if is_last and not want_dir:
                st = _stat_artifact_component(dir_fd, part)
                if stat.S_ISLNK(st.st_mode):
                    raise RequestRejected("symlink_rejected")
                if not stat.S_ISREG(st.st_mode):
                    raise RequestRejected("path_invalid")
                try:
                    fd = os.open(part, file_flags, dir_fd=dir_fd)
                except FileNotFoundError:
                    raise RequestRejected("artifact_not_found")
                except OSError as exc:
                    if exc.errno == errno.ELOOP:
                        raise RequestRejected("symlink_rejected")
                    raise RequestRejected("path_invalid")
                try:
                    fst = os.fstat(fd)
                except OSError:
                    os.close(fd)
                    raise RequestRejected("path_invalid")
                if (
                    not stat.S_ISREG(fst.st_mode)
                    or (fst.st_dev, fst.st_ino) != (st.st_dev, st.st_ino)
                ):
                    os.close(fd)
                    raise RequestRejected("artifact_changed")
                if current_fd is not None:
                    os.close(current_fd)
                    current_fd = None
                return fd
            st = _stat_artifact_component(dir_fd, part)
            if stat.S_ISLNK(st.st_mode):
                raise RequestRejected("symlink_rejected")
            if not stat.S_ISDIR(st.st_mode):
                raise RequestRejected("path_invalid")
            try:
                fd = os.open(part, dir_flags, dir_fd=dir_fd)
            except FileNotFoundError:
                raise RequestRejected("artifact_not_found")
            except OSError as exc:
                if exc.errno == errno.ELOOP:
                    raise RequestRejected("symlink_rejected")
                raise RequestRejected("path_invalid")
            try:
                fst = os.fstat(fd)
            except OSError:
                os.close(fd)
                raise RequestRejected("path_invalid")
            if (
                not stat.S_ISDIR(fst.st_mode)
                or (fst.st_dev, fst.st_ino) != (st.st_dev, st.st_ino)
            ):
                os.close(fd)
                raise RequestRejected("path_invalid")
            if current_fd is not None:
                os.close(current_fd)
            current_fd = fd
            dir_fd = fd
        result_fd = current_fd
        current_fd = None
        if result_fd is None:
            result_fd = os.dup(root_fd)
        return result_fd
    finally:
        if current_fd is not None:
            os.close(current_fd)


def _resolve_artifact_root(
    artifact_mount, settings, validated_plan, state_dir
):
    workspace_dir = settings.get("COMPUTEMCP_WORKSPACE_DIR", "")
    if artifact_mount == "workspace":
        if not workspace_dir:
            raise RequestRejected("mount_not_selected")
        try:
            root = _validate_managed_path(workspace_dir, "mount_unavailable")
        except RequestRejected:
            raise RequestRejected("mount_unavailable")
    else:
        if validated_plan is None:
            raise RequestRejected("mount_not_selected")
        handle_mount = None
        for item in validated_plan["mounts"]:
            if item["handle"] == artifact_mount:
                handle_mount = item
                break
        if handle_mount is None:
            raise RequestRejected("mount_not_selected")
        try:
            root = _validate_data_path(
                handle_mount["native_path"], "invalid_data_mounts"
            )
        except RequestRejected:
            raise RequestRejected("invalid_data_mounts")
    if root == "/":
        raise RequestRejected("mount_unavailable")
    protected = [
        state_dir,
        settings.get("COMPUTEMCP_STATE_DIR", ""),
        settings.get("COMPUTEMCP_STORAGE_ROOT", ""),
        settings.get("COMPUTEMCP_ENVIRONMENT_DIR", ""),
        settings.get("COMPUTEMCP_IMAGE_DIR", ""),
        settings.get("COMPUTEMCP_WRITABLE_SANDBOX_DIR", ""),
        settings.get("COMPUTEMCP_HOST_HOME", ""),
        settings.get("COMPUTEMCP_BUNDLE_DIR", ""),
        settings.get("COMPUTEMCP_HOME_BASE", ""),
        workspace_dir,
        _bundle_dir(),
    ]
    for item in protected:
        if not item:
            continue
        if artifact_mount == "workspace" and item == root:
            continue
        if _v2_paths_overlap(root, item):
            raise RequestRejected("mount_unavailable")
    return root


def _list_artifacts(base_fd, base_path, recursive, after_path, limit):
    entries = []
    truncated = False
    scanned = 0

    def scan_dir(dir_fd, rel_prefix, depth):
        nonlocal truncated, scanned
        try:
            iterator = os.scandir(dir_fd)
        except OSError:
            raise RequestRejected("path_invalid")
        with iterator:
            for entry in iterator:
                if truncated:
                    break
                scanned += 1
                if scanned > ARTIFACT_MAX_SCAN_ENTRIES:
                    truncated = True
                    break
                name = entry.name
                full_path = (
                    rel_prefix + "/" + name if rel_prefix else name
                )
                try:
                    _validate_artifact_relative_path(
                        full_path, allow_empty=False
                    )
                except RequestRejected:
                    continue
                try:
                    st = os.stat(
                        name, dir_fd=dir_fd, follow_symlinks=False
                    )
                except OSError:
                    continue
                if stat.S_ISLNK(st.st_mode):
                    continue
                if stat.S_ISREG(st.st_mode):
                    entries.append(
                        {
                            "path": full_path,
                            "type": "file",
                            "size": st.st_size,
                        }
                    )
                    continue
                if stat.S_ISDIR(st.st_mode):
                    entries.append(
                        {
                            "path": full_path,
                            "type": "directory",
                            "size": None,
                        }
                    )
                    if not recursive:
                        continue
                    entry_depth = depth + 1
                    if entry_depth >= ARTIFACT_MAX_DEPTH:
                        truncated = True
                        break
                    child_fd = None
                    try:
                        child_flags = (
                            os.O_RDONLY
                            | getattr(os, "O_DIRECTORY", 0)
                            | getattr(os, "O_NOFOLLOW", 0)
                        )
                        child_fd = os.open(
                            name, child_flags, dir_fd=dir_fd
                        )
                        child_st = os.fstat(child_fd)
                        if (
                            stat.S_ISDIR(child_st.st_mode)
                            and (child_st.st_dev, child_st.st_ino)
                            == (st.st_dev, st.st_ino)
                        ):
                            scan_dir(child_fd, full_path, entry_depth)
                    except OSError:
                        continue
                    finally:
                        if child_fd is not None:
                            os.close(child_fd)
                    continue
                continue

    scan_dir(base_fd, base_path, 0)
    entries.sort(key=lambda item: item["path"])
    if after_path is not None:
        entries = [
            item for item in entries if item["path"] > after_path
        ]
    page = entries[:limit]
    if truncated:
        return page, None, True, False
    if len(entries) > limit:
        return page, _artifact_cursor_encode(page[-1]["path"]), False, False
    return page, None, False, True


def _artifact_identity(st):
    return (
        st.st_dev,
        st.st_ino,
        st.st_size,
        st.st_mtime_ns,
        st.st_ctime_ns,
    )


def _artifact_version_token(st):
    payload = "%d:%d:%d:%d:%d" % _artifact_identity(st)
    return hashlib.sha256(payload.encode("ascii")).hexdigest()


def _read_artifact_page(fd, offset, byte_limit, supplied_version):
    try:
        pre = os.fstat(fd)
    except OSError:
        raise RequestRejected("artifact_changed")
    if not stat.S_ISREG(pre.st_mode):
        raise RequestRejected("path_invalid")
    pre_identity = _artifact_identity(pre)
    pre_token = _artifact_version_token(pre)
    if supplied_version is not None and supplied_version != pre_token:
        raise RequestRejected("artifact_changed")
    size = pre.st_size
    if offset >= size:
        buf = b""
        try:
            post = os.fstat(fd)
        except OSError:
            raise RequestRejected("artifact_changed")
        if _artifact_identity(post) != pre_identity:
            raise RequestRejected("artifact_changed")
        post_token = _artifact_version_token(post)
        if post_token != pre_token:
            raise RequestRejected("artifact_changed")
        next_offset = size
        eof = True
        truncated = False
    else:
        buf_array = bytearray()
        while (
            len(buf_array) < byte_limit
            and offset + len(buf_array) < size
        ):
            remaining = byte_limit - len(buf_array)
            try:
                chunk = os.pread(
                    fd, remaining, offset + len(buf_array)
                )
            except InterruptedError:
                continue
            except OSError:
                raise RequestRejected("artifact_changed")
            if not chunk:
                break
            buf_array.extend(chunk)
        try:
            post = os.fstat(fd)
        except OSError:
            raise RequestRejected("artifact_changed")
        if _artifact_identity(post) != pre_identity:
            raise RequestRejected("artifact_changed")
        post_token = _artifact_version_token(post)
        if post_token != pre_token:
            raise RequestRejected("artifact_changed")
        if not buf_array:
            raise RequestRejected("artifact_changed")
        buf = bytes(buf_array)
        next_offset = offset + len(buf)
        if next_offset > size:
            raise RequestRejected("artifact_changed")
        eof = next_offset >= size
        truncated = next_offset < size
    return {
        "size": size,
        "offset": offset,
        "next_offset": next_offset,
        "eof": eof,
        "complete": eof,
        "truncated": truncated,
        "bytes_read": len(buf),
        "sha256": hashlib.sha256(buf).hexdigest(),
        "data_b64": base64.b64encode(buf).decode("ascii"),
        "artifact_version": post_token,
    }


def _handle_artifact(obj, fields):
    managed_job_id = fields.get("managed_job_id")
    scheduler_id = fields.get("scheduler_id")
    settings_path = obj.get("settings_path")
    if "settings_path" not in obj or managed_job_id is None:
        raise RequestRejected("missing_required_filter")
    if (
        not isinstance(managed_job_id, str)
        or not _JOB_ID_RE.match(managed_job_id)
    ):
        raise RequestRejected("invalid_request")
    if not isinstance(settings_path, str):
        if settings_path is None:
            raise RequestRejected("missing_required_filter")
        raise RequestRejected("invalid_request")
    if not settings_path:
        raise RequestRejected("missing_required_filter")
    op = obj.get("artifact_op")
    if op not in ("list", "read"):
        raise RequestRejected("invalid_request")
    if "artifact_mount" not in obj or "artifact_path" not in obj:
        raise RequestRejected("missing_required_filter")
    mount = obj.get("artifact_mount")
    if not isinstance(mount, str) or not _ARTIFACT_MOUNT_RE.match(mount):
        raise RequestRejected("invalid_request")
    raw_path = obj.get("artifact_path")
    if not isinstance(raw_path, str):
        raise RequestRejected("invalid_request")
    artifact_path = _validate_artifact_relative_path(
        raw_path, allow_empty=(op == "list")
    )
    expected_digest = _validate_expected_data_plan_digest(obj)
    if op == "list":
        for field in (
            "artifact_offset",
            "artifact_byte_limit",
            "artifact_version",
        ):
            if field in obj:
                raise RequestRejected("invalid_request")
        recursive = obj.get("artifact_recursive", False)
        if type(recursive) is not bool:
            raise RequestRejected("invalid_request")
        cursor = obj.get("artifact_cursor")
        after_path = None
        if cursor is not None:
            if not isinstance(cursor, str):
                raise RequestRejected("invalid_request")
            after_path = _artifact_cursor_decode(cursor)
        entry_limit = obj.get(
            "artifact_entry_limit", ARTIFACT_LIST_DEFAULT_LIMIT
        )
        if (
            not _is_int(entry_limit)
            or not MIN_ARTIFACT_ENTRY_LIMIT
            <= entry_limit
            <= MAX_ARTIFACT_ENTRY_LIMIT
        ):
            raise RequestRejected("invalid_request")
    else:
        for field in (
            "artifact_recursive",
            "artifact_cursor",
            "artifact_entry_limit",
        ):
            if field in obj:
                raise RequestRejected("invalid_request")
        offset = obj.get("artifact_offset", 0)
        if not _is_int(offset) or offset < 0:
            raise RequestRejected("invalid_request")
        byte_limit = obj.get("artifact_byte_limit", ARTIFACT_READ_LIMIT)
        if (
            not _is_int(byte_limit)
            or not MIN_ARTIFACT_BYTE_LIMIT
            <= byte_limit
            <= ARTIFACT_READ_LIMIT
        ):
            raise RequestRejected("invalid_request")
        supplied_version = obj.get("artifact_version")
        if supplied_version is not None:
            if (
                not isinstance(supplied_version, str)
                or not _ARTIFACT_HEX64_RE.match(supplied_version)
            ):
                raise RequestRejected("invalid_request")
    state_dir = _validate_retrieval_state_dir(settings_path, managed_job_id)
    _settings_sha, frozen = _verify_settings_file_retrieval(
        settings_path, managed_job_id
    )
    retrieval_settings, validated_plan = _validate_retrieval_settings(
        frozen, managed_job_id, settings_path, expected_digest
    )
    root = _resolve_artifact_root(
        mount, retrieval_settings, validated_plan, state_dir
    )
    root_fd, _root_st = _open_artifact_root(root)
    try:
        if op == "list":
            base_fd = _walk_artifact_path(
                root_fd, artifact_path, want_dir=True
            )
            try:
                entries, next_cursor, truncated, complete = (
                    _list_artifacts(
                        base_fd,
                        artifact_path,
                        recursive,
                        after_path,
                        entry_limit,
                    )
                )
            finally:
                os.close(base_fd)
            record = {
                "managed_job_id": managed_job_id,
                "artifact_op": "list",
                "mount": mount,
                "path": artifact_path,
                "recursive": recursive,
                "entries": entries,
                "next_cursor": next_cursor,
                "truncated": truncated,
                "complete": complete,
                "result": _read_guarded_result(
                    state_dir, managed_job_id, scheduler_id
                ),
            }
            return make_result(
                "ok",
                "ok",
                records=[record],
                observed_at=utc_now(),
                parser_version=ARTIFACT_LIST_PARSER_VERSION,
                remote_cost=1,
            )
        file_fd = _walk_artifact_path(root_fd, artifact_path, want_dir=False)
        try:
            page = _read_artifact_page(
                file_fd, offset, byte_limit, supplied_version
            )
        finally:
            os.close(file_fd)
        record = {
            "managed_job_id": managed_job_id,
            "artifact_op": "read",
            "mount": mount,
            "path": artifact_path,
        }
        record.update(page)
        record["result"] = _read_guarded_result(
            state_dir, managed_job_id, scheduler_id
        )
        return make_result(
            "ok",
            "ok",
            records=[record],
            observed_at=utc_now(),
            parser_version=ARTIFACT_READ_PARSER_VERSION,
            remote_cost=1,
        )
    finally:
        os.close(root_fd)


def _validate_srun_args_text(value):
    """Defense-in-depth check for frozen srun stage arguments.

    The policy renderer owns the managed srun allowlist; the helper never runs
    srun directly.  Reject dangerous directives here so a renderer defect
    cannot persist them into the per-job settings used by later steps.
    """
    if not isinstance(value, str):
        raise RequestRejected("invalid_settings")
    if value == "":
        return
    for line in value.split("\n"):
        if not line:
            raise RequestRejected("invalid_settings")
        if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in line):
            raise RequestRejected("invalid_settings")
        if line == "--":
            raise RequestRejected("invalid_settings")
        if not line.startswith("--") or len(line) <= 2:
            raise RequestRejected("forbidden_option")
        body = line[2:]
        name, sep, value = body.partition("=")
        if (
            name in FORBIDDEN_SRUN_OPTIONS
            or name not in ALLOCATION_SBATCH_OPTIONS
            or "plugin" in name
            or name.startswith("spank")
        ):
            raise RequestRejected("forbidden_option")
        if name == "constraint":
            if not sep or not value:
                raise RequestRejected("invalid_settings")
            try:
                validate_rendered_constraint_token(value, field="constraint")
            except ParserError:
                raise RequestRejected("invalid_settings") from None


def _read_persisted_data_plan(state_dir):
    """Return the validated persisted data plan for a job, or None if absent."""
    path = os.path.join(state_dir, "data-plan.json")
    exists, raw = _read_bounded_state_file(path, 65536)
    if not exists:
        return None
    if raw is None:
        raise RequestRejected("invalid_data_mounts")
    doc = _load_strict_json_object(raw)
    if doc is None:
        raise RequestRejected("invalid_data_mounts")
    return _validate_data_mounts(doc)


def _validate_managed_settings(
    raw,
    *,
    managed_job_id,
    settings_path,
    data_mounts=None,
    load_persisted_plan=False,
):
    if not isinstance(raw, dict) or not raw:
        raise RequestRejected("invalid_settings")
    result = {}
    total = 0
    for key, value in raw.items():
        if not isinstance(key, str) or not isinstance(value, str):
            raise RequestRejected("invalid_settings")
        if key not in MANAGED_SETTINGS_KEYS:
            raise RequestRejected("invalid_settings")
        if "\x00" in value or "\r" in value:
            raise RequestRejected("invalid_settings")
        if "\n" in value and key not in MANAGED_SETTINGS_MULTILINE:
            raise RequestRejected("invalid_settings")
        if len(value) > 32768:
            raise RequestRejected("request_too_large")
        total += len(key) + len(value)
        result[key] = value
    if total > 48000:
        raise RequestRejected("request_too_large")
    if MANAGED_SETTINGS_REQUIRED - set(result):
        raise RequestRejected("invalid_settings")
    path = _validate_managed_path(settings_path, "invalid_settings_path")
    if not isinstance(managed_job_id, str) or not _JOB_ID_RE.match(managed_job_id):
        raise RequestRejected("invalid_managed_job_id")
    if result["COMPUTEMCP_JOB_ID"] != managed_job_id:
        raise RequestRejected("constraint_mismatch")
    system = result["COMPUTEMCP_SYSTEM"]
    if system in (".", "..") or not _IDENT_RE.match(system):
        raise RequestRejected("invalid_settings")
    storage_root = _validate_managed_path(result["COMPUTEMCP_STORAGE_ROOT"])
    state_dir = _validate_managed_path(result["COMPUTEMCP_STATE_DIR"])
    expected_state = "%s/%s/state/jobs/%s" % (
        storage_root,
        system,
        managed_job_id,
    )
    if state_dir != expected_state:
        raise RequestRejected("constraint_mismatch")
    expected_path = "%s/srun-%s.settings" % (state_dir, system)
    if path != expected_path:
        raise RequestRejected("settings_path_mismatch")
    kind = result["COMPUTEMCP_JOB_KIND"]
    if kind not in ("private", "shared"):
        raise RequestRejected("invalid_settings")
    if kind == "private":
        client_id = result.get("COMPUTEMCP_CLIENT_ID", "")
        if (
            not client_id
            or client_id in (".", "..")
            or not _IDENT_RE.match(client_id)
        ):
            raise RequestRejected("invalid_settings")
    if result["COMPUTEMCP_ROOT_MODE"] not in ("fakeroot", "clean"):
        raise RequestRejected("invalid_settings")
    if result["COMPUTEMCP_CONTAINER_RUNTIME"] not in (
        "apptainer",
        "docker",
        "podman",
    ):
        raise RequestRejected("invalid_settings")
    bundle_dir = _bundle_dir()
    if "COMPUTEMCP_BUNDLE_DIR" in result:
        if result["COMPUTEMCP_BUNDLE_DIR"] != bundle_dir:
            raise RequestRejected("constraint_mismatch")
    result["COMPUTEMCP_BUNDLE_DIR"] = bundle_dir
    if "COMPUTEMCP_DEPLOYMENT_GENERATION" in result:
        if not re.match(
            r"^[0-9]{1,12}$", result["COMPUTEMCP_DEPLOYMENT_GENERATION"]
        ):
            raise RequestRejected("invalid_settings")
    if "COMPUTEMCP_DATA_ACTIVATION_TIMEOUT" in result:
        activation_timeout = result["COMPUTEMCP_DATA_ACTIVATION_TIMEOUT"]
        if not re.match(r"^[0-9]{1,5}$", activation_timeout):
            raise RequestRejected("invalid_settings")
        if not 1 <= int(activation_timeout) <= 3600:
            raise RequestRejected("invalid_settings")
    if "COMPUTEMCP_PREPARED_SANDBOX" in result:
        if result["COMPUTEMCP_PREPARED_SANDBOX"] not in ("0", "1"):
            raise RequestRejected("invalid_settings")
    if "COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS" in result:
        wait_value = result["COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS"]
        if not re.match(r"^[0-9]+(?:\.[0-9]+)?$", wait_value):
            raise RequestRejected("invalid_settings")
        try:
            wait_seconds = float(wait_value)
        except ValueError:
            raise RequestRejected("invalid_settings")
        if wait_seconds < 0 or wait_seconds > 86400:
            raise RequestRejected("invalid_settings")
    _validate_v2_settings(result)
    data_selected = (
        "COMPUTEMCP_DEPLOYMENT_GENERATION" in result
        or "COMPUTEMCP_DATA_ACTIVATION_TIMEOUT" in result
    )
    validated_data_mounts = None
    if data_mounts is not None:
        validated_data_mounts = _validate_data_mounts(data_mounts)
    elif load_persisted_plan:
        validated_data_mounts = _read_persisted_data_plan(state_dir)
    if data_selected:
        if validated_data_mounts is None:
            raise RequestRejected("invalid_data_mounts")
    elif validated_data_mounts is not None:
        raise RequestRejected("invalid_data_mounts")
    _validate_workspace_and_run_settings(
        result, data_mounts=validated_data_mounts
    )
    if "COMPUTEMCP_SRUN_ARGS" in result:
        _validate_srun_args_text(result["COMPUTEMCP_SRUN_ARGS"])
    return result


def _submit_tasks_per_node(options, nodes):
    """Return effective (tasks_per_node, total_tasks) for sbatch options."""
    tpn_present = "ntasks-per-node" in options
    ntasks_present = "ntasks" in options
    tpn = None
    ntasks = None
    if tpn_present:
        tpn = _require_option_int(options, "ntasks-per-node")
        if tpn < 1:
            raise RequestRejected("constraint_mismatch")
    if ntasks_present:
        ntasks = _require_option_int(options, "ntasks")
        if ntasks < 1:
            raise RequestRejected("constraint_mismatch")
    if tpn_present and ntasks_present:
        if ntasks != tpn * nodes:
            raise RequestRejected("constraint_mismatch")
        return tpn, ntasks
    if tpn_present:
        return tpn, tpn * nodes
    if ntasks_present:
        if ntasks % nodes != 0:
            raise RequestRejected("constraint_mismatch")
        derived = ntasks // nodes
        if derived < 1:
            raise RequestRejected("constraint_mismatch")
        return derived, ntasks
    return 1, nodes


def _validate_submit_settings_match(
    options, settings, fields, *, require_max_nodes=True
):
    def _expected_int(key, code="constraint_mismatch"):
        value = settings.get(key)
        if not isinstance(value, str) or not re.match(r"^[0-9]{1,12}$", value):
            raise RequestRejected(code)
        return int(value)

    if "COMPUTEMCP_STATE_DIR" in settings:
        if settings.get("COMPUTEMCP_RUN_MODE") == "headless":
            state_dir = settings.get("COMPUTEMCP_STATE_DIR")
            expected_out = str(state_dir) + "/slurm-%j.out"
            expected_err = str(state_dir) + "/slurm-%j.err"
            if options.get("output") != expected_out or options.get("error") != expected_err:
                raise RequestRejected("constraint_mismatch")
        elif "output" in options or "error" in options:
            raise RequestRejected("constraint_mismatch")
    nodes = _require_option_int(options, "nodes")
    if nodes < 1:
        raise RequestRejected("constraint_mismatch")
    if _expected_int("COMPUTEMCP_NODES") != nodes:
        raise RequestRejected("constraint_mismatch")
    if require_max_nodes or "COMPUTEMCP_MAX_NODES" in settings:
        max_nodes = _expected_int("COMPUTEMCP_MAX_NODES")
        if nodes > max_nodes:
            raise RequestRejected("constraint_mismatch")
    tasks_per_node, total_tasks = _submit_tasks_per_node(options, nodes)

    expected_cpus = _expected_int("COMPUTEMCP_CPUS_PER_NODE")
    cpu_names = [name for name in CPU_SBATCH_OPTIONS if name in options]
    if len(cpu_names) != 1:
        raise RequestRejected("constraint_mismatch")
    cpu_name = cpu_names[0]
    cpu_value = _require_option_int(options, cpu_name)
    if cpu_value < 1:
        raise RequestRejected("constraint_mismatch")

    gpu_text = settings.get("COMPUTEMCP_GPUS_PER_NODE")
    if gpu_text == "":
        expected_gpus = 0
    else:
        expected_gpus = _expected_int("COMPUTEMCP_GPUS_PER_NODE")
    gpu_names = [name for name in GPU_SBATCH_OPTIONS if name in options]
    if expected_gpus == 0:
        if gpu_names:
            raise RequestRejected("constraint_mismatch")
    elif len(gpu_names) == 1:
        gpu_name = gpu_names[0]
        if gpu_name in ("gpus", "gpus-per-node", "gpus-per-task"):
            count = _require_option_int(options, gpu_name)
            if count < 1:
                raise RequestRejected("constraint_mismatch")
        else:
            count = _gpu_option_count(gpu_name, options[gpu_name])
        expected_total_gpus = expected_gpus * nodes
        if gpu_name == "gpus":
            actual_total = count
        elif gpu_name == "gpus-per-task":
            actual_total = count * total_tasks
        else:
            actual_total = count * nodes
        if actual_total != expected_total_gpus:
            raise RequestRejected("constraint_mismatch")
    else:
        raise RequestRejected("constraint_mismatch")

    if cpu_name == "cpus-per-task":
        cpus_per_node = cpu_value * tasks_per_node
    else:
        # --cpus-per-gpu allocates CPUs per requested GPU, not per node.
        if expected_gpus < 1:
            raise RequestRejected("constraint_mismatch")
        cpus_per_node = cpu_value * expected_gpus
    if "mincpus" in options:
        mincpus = _require_option_int(options, "mincpus")
        if mincpus < 1:
            raise RequestRejected("constraint_mismatch")
        cpus_per_node = max(cpus_per_node, mincpus)
    if cpus_per_node != expected_cpus:
        raise RequestRejected("constraint_mismatch")
    for option_name in ("threads-per-core", "ntasks-per-core"):
        if option_name in options:
            value = _require_option_int(options, option_name)
            if value < 1:
                raise RequestRejected("constraint_mismatch")

    expected_memory = fractions.Fraction(
        _expected_int("COMPUTEMCP_MEMORY_PER_NODE_MIB"), 1
    )
    memory_names = [name for name in MEMORY_SBATCH_OPTIONS if name in options]
    if len(memory_names) != 1:
        raise RequestRejected("constraint_mismatch")
    memory_name = memory_names[0]
    try:
        memory_value = parse_memory_mib(options[memory_name])
    except ParserError:
        raise RequestRejected("constraint_mismatch")
    if memory_name == "mem":
        memory_per_node = memory_value
    elif memory_name == "mem-per-cpu":
        memory_per_node = memory_value * cpus_per_node
    else:
        if expected_gpus < 1:
            raise RequestRejected("constraint_mismatch")
        memory_per_node = memory_value * expected_gpus
    if memory_per_node != expected_memory:
        raise RequestRejected("constraint_mismatch")

    if "COMPUTEMCP_EXCLUSIVE" in settings:
        exclusive_value = settings.get("COMPUTEMCP_EXCLUSIVE")
        if exclusive_value not in ("true", "false"):
            raise RequestRejected("constraint_mismatch")
        if ("exclusive" in options) != (exclusive_value == "true"):
            raise RequestRejected("constraint_mismatch")
    elif "COMPUTEMCP_MODE" in settings:
        if settings.get("COMPUTEMCP_MODE") == "exclusive" and (
            "exclusive" not in options
        ):
            raise RequestRejected("constraint_mismatch")



def _expected_bound_script(settings_path):
    path = os.path.join(_bundle_dir(), "computemcp-job.sh")
    if os.path.islink(path) or not os.path.isfile(path):
        raise Unsupported("operator_action_required")
    try:
        with open(path, "rb") as handle:
            data = handle.read(MAX_SCRIPT_BYTES + 1)
    except OSError:
        raise Unsupported("operator_action_required")
    if len(data) > MAX_SCRIPT_BYTES or b"\x00" in data:
        raise Unsupported("operator_action_required")
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise Unsupported("operator_action_required")
    lines = text.splitlines(keepends=True)
    markers = [
        index
        for index, line in enumerate(lines)
        if line.rstrip("\r\n") == _JOB_SCRIPT_MARKER
    ]
    if len(markers) != 1:
        raise Unsupported("operator_action_required")
    lines.insert(
        markers[0],
        "export COMPUTEMCP_SRUN_SETTINGS_FILE='%s'\n" % settings_path,
    )
    return "".join(lines).encode("utf-8")


def _ensure_state_dir(state_dir):
    path = _validate_managed_path(state_dir)
    owner_uid = os.getuid()

    def _check_existing():
        try:
            st = os.lstat(path)
        except FileNotFoundError:
            return False
        except OSError:
            raise RequestRejected("state_dir_invalid")
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
            raise RequestRejected("state_dir_invalid")
        if st.st_uid != owner_uid:
            raise RequestRejected("state_dir_invalid")
        return True

    if not _check_existing():
        missing = [path]
        current = os.path.dirname(path)
        while current and current != os.path.dirname(current):
            try:
                os.lstat(current)
                break
            except FileNotFoundError:
                missing.append(current)
            except OSError:
                raise RequestRejected("state_dir_invalid")
            current = os.path.dirname(current)
        for directory in reversed(missing):
            try:
                os.mkdir(directory, 0o700)
            except FileExistsError:
                continue
            except OSError:
                raise RequestRejected("state_dir_invalid")
            try:
                os.chmod(directory, 0o700)
            except OSError:
                pass
        if not _check_existing():
            raise RequestRejected("state_dir_invalid")
    try:
        os.chmod(path, 0o700)
    except OSError:
        pass
    return path


def _write_state_file(state_dir, name, data):
    path = os.path.join(_validate_managed_path(state_dir), name)
    if os.path.islink(path):
        raise RequestRejected("state_dir_invalid")
    tmp = "%s.tmp.%d" % (path, os.getpid())
    fd = None
    try:
        fd = os.open(
            tmp,
            os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW,
            0o600,
        )
        os.write(fd, data)
        os.fsync(fd)
    except OSError:
        raise RequestRejected("state_write_failed")
    finally:
        if fd is not None:
            os.close(fd)
    try:
        os.replace(tmp, path)
    except OSError:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise RequestRejected("state_write_failed")


def _data_control_free(value, max_length):
    if not isinstance(value, str) or not value or len(value) > max_length:
        return False
    for ch in value:
        if ord(ch) < 0x20 or ord(ch) == 0x7F:
            return False
        if unicodedata.category(ch) == "Cc":
            return False
    return True


def _validate_data_path(value, code="invalid_target_path"):
    if not isinstance(value, str) or not value:
        raise RequestRejected(code)
    if value[0] == "-" or value[0].isspace():
        raise RequestRejected(code)
    if len(value) > _DATA_PATH_MAX_BYTES * 4:
        raise RequestRejected(code)
    if not _data_control_free(value, len(value)):
        raise RequestRejected(code)
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError:
        raise RequestRejected(code)
    if len(encoded) > _DATA_PATH_MAX_BYTES:
        raise RequestRejected(code)
    if not value.startswith("/") or "//" in value:
        raise RequestRejected(code)
    if "," in value or ":" in value:
        raise RequestRejected(code)
    if value == "/":
        raise RequestRejected(code)
    if value.endswith("/"):
        value = value[:-1]
    if "//" in value:
        raise RequestRejected(code)
    for part in value[1:].split("/"):
        if part in ("", ".", ".."):
            raise RequestRejected(code)
    return value


def _data_plan_digest(*, handles, mounts, shared, audience):
    """Canonical mount-plan digest matching schemas.data.compute_digest.

    Private plans include the full mount spec (grant identity and revision).
    Shared plans hash client-independent frozen facts only: handle, paths,
    effective access and resource revision; per-client grant identity/revision
    stays outside the digest as audience evidence.
    """
    mount_payloads = []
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
    return "sha256:" + hashlib.sha256(
        json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("utf-8")
    ).hexdigest()


def _validate_data_mounts(raw):
    if not isinstance(raw, dict):
        raise RequestRejected("invalid_data_mounts")
    allowed = {"plan_digest", "shared", "mounts", "handles", "audience"}
    keys = set(raw)
    if keys - allowed:
        raise RequestRejected("unknown_field")
    if not {"plan_digest", "shared", "mounts"} <= keys:
        raise RequestRejected("invalid_data_mounts")
    plan_digest = raw.get("plan_digest")
    if not isinstance(plan_digest, str) or not _DATA_DIGEST_RE.match(plan_digest):
        raise RequestRejected("invalid_data_mounts")
    shared = raw.get("shared")
    if type(shared) is not bool:
        raise RequestRejected("invalid_data_mounts")
    raw_mounts = raw.get("mounts")
    if not isinstance(raw_mounts, list):
        raise RequestRejected("invalid_data_mounts")
    if not 1 <= len(raw_mounts) <= _DATA_MAX_HANDLES:
        raise RequestRejected("invalid_data_mounts")
    mount_keys = {
        "handle",
        "grant_id",
        "native_path",
        "mount_path",
        "access",
        "resource_revision",
        "grant_revision",
    }
    mounts = []
    previous_handle = None
    destinations = []
    for item in raw_mounts:
        if not isinstance(item, dict):
            raise RequestRejected("invalid_data_mounts")
        item_keys = set(item)
        if item_keys - mount_keys:
            raise RequestRejected("unknown_field")
        if item_keys != mount_keys:
            raise RequestRejected("invalid_data_mounts")
        handle = item.get("handle")
        if not isinstance(handle, str) or not _DATA_ID_RE.match(handle):
            raise RequestRejected("invalid_data_mounts")
        grant_id = item.get("grant_id")
        if not isinstance(grant_id, str) or not _DATA_GRANT_ID_RE.match(grant_id):
            raise RequestRejected("invalid_data_mounts")
        if previous_handle is not None and handle <= previous_handle:
            raise RequestRejected("invalid_data_mounts")
        previous_handle = handle
        native_path = _validate_data_path(
            item.get("native_path"), "invalid_data_mounts"
        )
        mount_path = _validate_data_path(
            item.get("mount_path"), "invalid_data_mounts"
        )
        for existing in destinations:
            if (
                mount_path == existing
                or mount_path.startswith(existing + "/")
                or existing.startswith(mount_path + "/")
            ):
                raise RequestRejected("invalid_data_mounts")
        destinations.append(mount_path)
        access = item.get("access")
        if access not in ("ro", "rw"):
            raise RequestRejected("invalid_data_mounts")
        resource_revision = item.get("resource_revision")
        grant_revision = item.get("grant_revision")
        for revision in (resource_revision, grant_revision):
            if (
                not _is_int(revision)
                or not 1 <= revision <= _DATA_MAX_REVISION
            ):
                raise RequestRejected("invalid_data_mounts")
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
    derived_handles = [item["handle"] for item in mounts]
    if "handles" in raw:
        declared_handles = raw.get("handles")
        if (
            not isinstance(declared_handles, list)
            or any(not isinstance(item, str) for item in declared_handles)
            or declared_handles != derived_handles
        ):
            raise RequestRejected("invalid_data_mounts")
        handles = declared_handles
    else:
        handles = derived_handles
    if "audience" in raw:
        audience = raw.get("audience")
        if (
            not isinstance(audience, list)
            or any(
                not isinstance(item, str) or not item or len(item) > 256
                for item in audience
            )
            or audience != sorted(audience)
            or len(set(audience)) != len(audience)
        ):
            raise RequestRejected("invalid_data_mounts")
    else:
        audience = []
    if not shared and audience:
        raise RequestRejected("invalid_data_mounts")
    expected_digest = _data_plan_digest(
        handles=handles,
        mounts=mounts,
        shared=shared,
        audience=audience,
    )
    if plan_digest != expected_digest:
        raise RequestRejected("invalid_data_mounts")
    return {
        "plan_digest": plan_digest,
        "shared": shared,
        "handles": list(handles),
        "audience": list(audience),
        "mounts": mounts,
    }


def _write_data_plan(state_dir, data_mounts):
    raw = {
        "plan_digest": data_mounts["plan_digest"],
        "shared": data_mounts["shared"],
        "mounts": data_mounts["mounts"],
    }
    if "handles" in data_mounts:
        raw["handles"] = data_mounts["handles"]
    if "audience" in data_mounts:
        raw["audience"] = data_mounts["audience"]
    normalized = _validate_data_mounts(raw)
    payload = {
        "plan_digest": normalized["plan_digest"],
        "shared": normalized["shared"],
        "handles": normalized["handles"],
        "audience": normalized["audience"],
        "mounts": normalized["mounts"],
    }
    data = (
        json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")
    _write_state_file(state_dir, "data-plan.json", data)


def _read_bounded_state_file(path, max_bytes):
    """Return (existed, bytes_or_None) for a regular owner file, no symlinks."""
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return False, None
    except OSError:
        return True, None
    if (
        os.path.islink(path)
        or not stat.S_ISREG(st.st_mode)
        or st.st_uid != os.getuid()
        or st.st_size > max_bytes
    ):
        return True, None
    try:
        flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(path, flags)
        with os.fdopen(fd, "rb") as handle:
            data = handle.read(max_bytes + 1)
    except OSError:
        return True, None
    if len(data) > max_bytes:
        return True, None
    return True, data


def _load_strict_json_object(data):
    try:
        text = data.decode("utf-8")
        value = json.loads(
            text,
            object_pairs_hook=_reject_duplicate_keys,
            parse_constant=_reject_non_finite,
        )
    except Exception:
        return None
    if not isinstance(value, dict):
        return None
    try:
        _check_finite(value)
    except Exception:
        return None
    return value


def _validate_activation_request_document(doc, expected_job_id=None):
    allowed = {
        "job_id",
        "deployment_generation",
        "nonce",
        "plan_digest",
        "target",
        "shared",
        "handles",
        "requested_at",
    }
    if not isinstance(doc, dict) or set(doc) != allowed:
        return None
    job_id = doc.get("job_id")
    if not isinstance(job_id, str) or not _JOB_ID_RE.match(job_id):
        return None
    if expected_job_id is not None and job_id != expected_job_id:
        return None
    generation = doc.get("deployment_generation")
    if not _is_int(generation) or not 0 <= generation <= _DATA_MAX_REVISION:
        return None
    nonce = doc.get("nonce")
    if not _data_control_free(nonce, _DATA_NONCE_MAX):
        return None
    plan_digest = doc.get("plan_digest")
    if not isinstance(plan_digest, str) or not _DATA_DIGEST_RE.match(plan_digest):
        return None
    target = doc.get("target")
    if not _data_control_free(target, _DATA_TARGET_MAX):
        return None
    shared = doc.get("shared")
    if type(shared) is not bool:
        return None
    handles = doc.get("handles")
    if not isinstance(handles, list) or not 1 <= len(handles) <= _DATA_MAX_HANDLES:
        return None
    previous = None
    for handle in handles:
        if not isinstance(handle, str) or not _DATA_ID_RE.match(handle):
            return None
        if previous is not None and handle <= previous:
            return None
        previous = handle
    requested_at = doc.get("requested_at")
    if (
        isinstance(requested_at, bool)
        or not isinstance(requested_at, (int, float))
        or not math.isfinite(float(requested_at))
        or requested_at < 0
    ):
        return None
    return {
        "job_id": job_id,
        "deployment_generation": generation,
        "nonce": nonce,
        "plan_digest": plan_digest,
        "target": target,
        "shared": shared,
        "handles": list(handles),
        "requested_at": float(requested_at),
    }


def _read_activation_request(state_dir, expected_job_id):
    exists, data = _read_bounded_state_file(
        os.path.join(state_dir, "data-activation-request.json"), 65536
    )
    if not exists or data is None:
        return None
    doc = _load_strict_json_object(data)
    if doc is None:
        return None
    return _validate_activation_request_document(doc, expected_job_id)


def _validate_decision_document(doc, expected_job_id=None):
    allowed = {
        "job_id",
        "deployment_generation",
        "nonce",
        "plan_digest",
        "allowed",
        "reason_code",
        "issued_at",
        "expires_at",
    }
    if not isinstance(doc, dict) or set(doc) != allowed:
        return None
    job_id = doc.get("job_id")
    if not isinstance(job_id, str) or not _JOB_ID_RE.match(job_id):
        return None
    if expected_job_id is not None and job_id != expected_job_id:
        return None
    generation = doc.get("deployment_generation")
    if not _is_int(generation) or not 0 <= generation <= _DATA_MAX_REVISION:
        return None
    nonce = doc.get("nonce")
    if not _data_control_free(nonce, _DATA_NONCE_MAX):
        return None
    plan_digest = doc.get("plan_digest")
    if not isinstance(plan_digest, str) or not _DATA_DIGEST_RE.match(plan_digest):
        return None
    allowed_decision = doc.get("allowed")
    if type(allowed_decision) is not bool:
        return None
    reason_code = doc.get("reason_code")
    if reason_code is not None and not _data_control_free(
        reason_code, _DATA_REASON_MAX
    ):
        return None
    if allowed_decision and reason_code is not None:
        return None
    issued_at = doc.get("issued_at")
    expires_at = doc.get("expires_at")
    for timestamp in (issued_at, expires_at):
        if (
            isinstance(timestamp, bool)
            or not isinstance(timestamp, (int, float))
            or not math.isfinite(float(timestamp))
            or timestamp < 0
        ):
            return None
    if expires_at < issued_at:
        return None
    return {
        "job_id": job_id,
        "deployment_generation": generation,
        "nonce": nonce,
        "plan_digest": plan_digest,
        "allowed": allowed_decision,
        "reason_code": reason_code,
        "issued_at": float(issued_at),
        "expires_at": float(expires_at),
    }


def _validate_data_activation_payload(obj):
    allowed = {
        "protocol_version",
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
    _require_keys(
        obj,
        allowed,
        required=(
            "request_id",
            "job_id",
            "deployment_generation",
            "nonce",
            "plan_digest",
            "allowed",
            "reason_code",
            "issued_at",
            "expires_at",
            "settings_path",
        ),
    )
    _validate_request_id(obj)
    job_id = obj.get("job_id")
    if not isinstance(job_id, str) or not _JOB_ID_RE.match(job_id):
        raise RequestRejected("invalid_managed_job_id")
    generation = obj.get("deployment_generation")
    if not _is_int(generation) or not 0 <= generation <= _DATA_MAX_REVISION:
        raise RequestRejected("invalid_data_activation")
    nonce = obj.get("nonce")
    if not _data_control_free(nonce, _DATA_NONCE_MAX):
        raise RequestRejected("invalid_data_activation")
    plan_digest = obj.get("plan_digest")
    if not isinstance(plan_digest, str) or not _DATA_DIGEST_RE.match(plan_digest):
        raise RequestRejected("invalid_data_activation")
    allowed_decision = obj.get("allowed")
    if type(allowed_decision) is not bool:
        raise RequestRejected("invalid_data_activation")
    reason_code = obj.get("reason_code")
    if reason_code is not None and not _data_control_free(
        reason_code, _DATA_REASON_MAX
    ):
        raise RequestRejected("invalid_data_activation")
    if allowed_decision and reason_code is not None:
        raise RequestRejected("invalid_data_activation")
    issued_at = obj.get("issued_at")
    expires_at = obj.get("expires_at")
    for timestamp in (issued_at, expires_at):
        if (
            isinstance(timestamp, bool)
            or not isinstance(timestamp, (int, float))
            or not math.isfinite(float(timestamp))
            or timestamp < 0
        ):
            raise RequestRejected("invalid_data_activation")
    if expires_at < issued_at:
        raise RequestRejected("invalid_data_activation")
    state_dir = _validate_log_state_dir(obj.get("settings_path"), job_id)
    decision = {
        "job_id": job_id,
        "deployment_generation": generation,
        "nonce": nonce,
        "plan_digest": plan_digest,
        "allowed": allowed_decision,
        "reason_code": reason_code,
        "issued_at": float(issued_at),
        "expires_at": float(expires_at),
    }
    return state_dir, decision


def _decision_bytes(decision):
    return (
        json.dumps(
            decision,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")


def handle_data_activate(obj):
    state_dir, decision = _validate_data_activation_payload(obj)
    try:
        dir_fd = os.open(
            state_dir, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
        )
    except OSError:
        raise RequestRejected("invalid_settings_path")
    try:
        try:
            fcntl.flock(dir_fd, fcntl.LOCK_EX)
        except OSError:
            raise RequestRejected("state_write_failed")
        decision_path = os.path.join(
            state_dir, "data-activation-decision.json"
        )
        exists, existing_raw = _read_bounded_state_file(
            decision_path, 65536
        )
        if exists:
            if existing_raw is None:
                raise RequestRejected("data_activation_conflict")
            doc = _load_strict_json_object(existing_raw)
            if doc is None:
                raise RequestRejected("data_activation_conflict")
            existing = _validate_decision_document(doc, decision["job_id"])
            if existing is None or existing != decision:
                raise RequestRejected("data_activation_conflict")
        else:
            _write_state_file(
                state_dir,
                "data-activation-decision.json",
                _decision_bytes(decision),
            )
    finally:
        try:
            fcntl.flock(dir_fd, fcntl.LOCK_UN)
        except OSError:
            pass
        os.close(dir_fd)
    return make_result(
        "ok",
        "ok",
        records=[decision],
        observed_at=utc_now(),
        parser_version="computemcp-data-activation-v1",
        remote_cost=0,
    )


def _parent_chain_trusted(path):
    """Compatibility flag for DATA_PROBE source ancestry.

    HPC intermediate directories may be owned by other users, use permissive
    modes or contain symlinks; path replacement risk is accepted on shared
    storage.  Path syntax is validated by the caller and the final source
    checks determine existence, type and accessibility, so any absolute path
    is reported as trusted here.
    """
    return isinstance(path, str) and path.startswith("/")


def _decode_mountinfo_field(field):
    out = []
    index = 0
    length = len(field)
    while index < length:
        ch = field[index]
        if (
            ch == "\\"
            and index + 3 < length
            and all(c in "01234567" for c in field[index + 1:index + 4])
        ):
            out.append(chr(int(field[index + 1:index + 4], 8)))
            index += 4
        else:
            out.append(ch)
            index += 1
    return "".join(out)


def _mountpoints_from_mountinfo(text):
    mountpoints = []
    for line in text.splitlines():
        fields = line.split()
        if len(fields) < 6:
            continue
        mountpoints.append(_decode_mountinfo_field(fields[4]))
    return mountpoints


def _has_nested_mounts(root):
    try:
        with open("/proc/self/mountinfo", "rb") as handle:
            raw = handle.read(4 * 1024 * 1024 + 1)
    except OSError:
        return True
    if len(raw) > 4 * 1024 * 1024:
        return True
    text = raw.decode("utf-8", "surrogateescape")
    if root == "/":
        return True
    prefix = root + "/"
    for mountpoint in _mountpoints_from_mountinfo(text):
        if mountpoint != mountpoint.rstrip("/") and mountpoint != "/":
            mountpoint = mountpoint.rstrip("/")
        if mountpoint.startswith(prefix):
            return True
    return False


def _data_probe_parent_fields(target_path):
    parent = os.path.dirname(target_path)
    parent_exists = False
    parent_is_directory = False
    try:
        parent_stat = os.stat(parent)
    except OSError:
        parent_stat = None
    if parent_stat is not None:
        parent_exists = True
        parent_is_directory = stat.S_ISDIR(parent_stat.st_mode)
    parent_canonical_path = None
    parent_writable = False
    if parent_exists and parent_is_directory:
        try:
            parent_canonical_path = os.path.realpath(parent)
        except OSError:
            parent_canonical_path = None
        parent_writable = os.access(parent, os.W_OK | os.X_OK)
    return {
        "parent_canonical_path": parent_canonical_path,
        "parent_exists": parent_exists,
        "parent_is_directory": parent_is_directory,
        "parent_writable": parent_writable,
    }


def _data_probe_record(target_path):
    record = {
        "exists": False,
        "is_directory": False,
        "is_symlink": False,
        "canonical_path": None,
        "account_home": _route_account_home(),
        "readable": False,
        "writable": False,
        "parent_chain_trusted": False,
        "nested_mounts": False,
        "uid": None,
        "gid": None,
        "mode": None,
        "code": None,
    }
    record.update(_data_probe_parent_fields(target_path))
    try:
        lst = os.lstat(target_path)
    except FileNotFoundError:
        record["parent_chain_trusted"] = _parent_chain_trusted(target_path)
        record["code"] = "data_source_missing"
        return record
    except NotADirectoryError:
        record["parent_chain_trusted"] = _parent_chain_trusted(target_path)
        record["code"] = "data_source_not_directory"
        return record
    except OSError:
        record["parent_chain_trusted"] = _parent_chain_trusted(target_path)
        record["code"] = "data_source_unavailable"
        return record
    record["exists"] = True
    record["is_symlink"] = stat.S_ISLNK(lst.st_mode)
    try:
        st = os.stat(target_path)
    except FileNotFoundError:
        record["parent_chain_trusted"] = _parent_chain_trusted(target_path)
        record["code"] = "data_source_missing"
        return record
    except NotADirectoryError:
        record["parent_chain_trusted"] = _parent_chain_trusted(target_path)
        record["code"] = "data_source_not_directory"
        return record
    except OSError:
        record["parent_chain_trusted"] = _parent_chain_trusted(target_path)
        record["code"] = "data_source_unavailable"
        return record
    record["is_directory"] = stat.S_ISDIR(st.st_mode)
    canonical = os.path.realpath(target_path)
    record["canonical_path"] = canonical
    if record["is_directory"]:
        # A grant root must be both readable and searchable (executable) like
        # the compute-node mount validators require; a read-only directory
        # cannot be traversed by the container helper.  Writability is based
        # on actual access and is required for rw approval.
        record["readable"] = os.access(target_path, os.R_OK | os.X_OK)
        record["writable"] = os.access(target_path, os.W_OK | os.X_OK)
    else:
        record["readable"] = os.access(target_path, os.R_OK)
        record["writable"] = os.access(target_path, os.W_OK)
    record["uid"] = st.st_uid
    record["gid"] = st.st_gid
    record["mode"] = format(stat.S_IMODE(st.st_mode), "04o")
    trusted = _parent_chain_trusted(target_path)
    if record["is_symlink"] and canonical != target_path:
        trusted = trusted and _parent_chain_trusted(canonical)
    record["parent_chain_trusted"] = trusted
    if record["is_directory"]:
        record["nested_mounts"] = _has_nested_mounts(canonical)
    else:
        record["code"] = "data_source_not_directory"
    return record


def _data_probe_result(record):
    return make_result(
        "ok",
        "ok",
        records=[record],
        observed_at=utc_now(),
        parser_version="computemcp-data-probe-v1",
        remote_cost=0,
    )


def handle_data_probe(obj):
    allowed = {"protocol_version", "request_id", "op", "target_path"}
    _require_keys(obj, allowed, required=("request_id", "target_path"))
    _validate_request_id(obj)
    target_path = _validate_data_path(obj.get("target_path"))
    return _data_probe_result(_data_probe_record(target_path))


def _validate_data_parent_path(value, code="invalid_target_path"):
    if value == "/":
        return "/"
    if isinstance(value, str) and value.endswith("/"):
        raise RequestRejected(code)
    return _validate_data_path(value, code=code)


def _data_create_source_record(target_path, basename, created, code):
    return {
        "path": target_path,
        "basename": basename,
        "created": created,
        "code": code,
    }


def handle_data_create_source(obj):
    allowed = {
        "protocol_version",
        "request_id",
        "op",
        "target_path",
        "expected_parent",
    }
    _require_keys(
        obj,
        allowed,
        required=("request_id", "target_path", "expected_parent"),
    )
    _validate_request_id(obj)
    target_path = _validate_data_path(obj.get("target_path"))
    expected_parent = _validate_data_parent_path(obj.get("expected_parent"))
    request_parent = os.path.dirname(target_path)
    basename = os.path.basename(target_path)

    def _fail(code):
        record = _data_create_source_record(
            target_path, basename, False, code
        )
        return _data_probe_result(record)

    try:
        os.lstat(target_path)
    except FileNotFoundError:
        pass
    except OSError as exc:
        if exc.errno != errno.ENOTDIR:
            return _fail("data_source_unavailable")
    else:
        return _fail("data_source_changed")

    try:
        resolved_parent = os.path.realpath(request_parent)
    except OSError:
        return _fail("data_source_unavailable")
    if resolved_parent != expected_parent:
        return _fail("data_source_changed")

    try:
        parent_stat = os.stat(expected_parent)
    except FileNotFoundError:
        return _fail("data_source_missing")
    except OSError:
        return _fail("data_source_unavailable")
    if not stat.S_ISDIR(parent_stat.st_mode):
        return _fail("data_source_not_directory")
    if not os.access(expected_parent, os.W_OK | os.X_OK):
        return _fail("data_source_unavailable")

    flags = (
        os.O_RDONLY
        | getattr(os, "O_DIRECTORY", 0)
        | getattr(os, "O_NOFOLLOW", 0)
    )
    try:
        dir_fd = os.open(expected_parent, flags)
    except FileNotFoundError:
        return _fail("data_source_missing")
    except NotADirectoryError:
        return _fail("data_source_not_directory")
    except OSError:
        return _fail("data_source_unavailable")
    try:
        try:
            os.mkdir(basename, 0o755, dir_fd=dir_fd)
        except OSError as exc:
            if exc.errno == errno.EEXIST:
                return _fail("data_source_changed")
            if exc.errno == errno.ENOENT:
                return _fail("data_source_missing")
            return _fail("data_source_unavailable")
    finally:
        os.close(dir_fd)

    record = _data_probe_record(target_path)
    record["path"] = target_path
    record["basename"] = basename
    record["created"] = True
    return _data_probe_result(record)


def _unquote_bash_printf_q(encoded):
    """Decode one bash ``printf %q`` word as written by provision.sh."""
    if not isinstance(encoded, str) or not encoded:
        raise ValueError("empty quoted word")
    if encoded == "''":
        return ""
    if encoded.startswith("$'") and encoded.endswith("'"):
        body = encoded[2:-1]
        output = bytearray()
        index = 0
        simple = {
            "\\": "\\",
            "'": "'",
            '"': '"',
            "a": "\a",
            "b": "\b",
            "e": "\x1b",
            "E": "\x1b",
            "f": "\f",
            "n": "\n",
            "r": "\r",
            "t": "\t",
            "v": "\v",
            "?": "?",
        }
        while index < len(body):
            ch = body[index]
            if ch != "\\":
                output.extend(ch.encode("utf-8"))
                index += 1
                continue
            index += 1
            if index >= len(body):
                raise ValueError("trailing backslash")
            esc = body[index]
            index += 1
            if esc in simple:
                output.extend(simple[esc].encode("latin1"))
                continue
            if esc in ("x", "u", "U"):
                width = {"x": 2, "u": 4, "U": 8}[esc]
                digits = body[index : index + width]
                if len(digits) != width or any(
                    c not in "0123456789abcdefABCDEF" for c in digits
                ):
                    raise ValueError("invalid hex escape")
                index += width
                value = int(digits, 16)
                if esc == "x":
                    output.append(value & 0xFF)
                else:
                    output.extend(chr(value).encode("utf-8"))
                continue
            if esc in "01234567":
                digits = esc
                while (
                    len(digits) < 3
                    and index < len(body)
                    and body[index] in "01234567"
                ):
                    digits += body[index]
                    index += 1
                output.append(int(digits, 8) & 0xFF)
                continue
            output.extend(esc.encode("utf-8"))
        try:
            return output.decode("utf-8")
        except UnicodeDecodeError:
            raise ValueError("invalid utf-8 in quoted word")
    result = []
    index = 0
    while index < len(encoded):
        ch = encoded[index]
        if ch == "\\":
            index += 1
            if index >= len(encoded):
                raise ValueError("trailing backslash")
            result.append(encoded[index])
            index += 1
        elif ch.isspace() or ch in ("'", '"'):
            raise ValueError("unescaped shell character")
        else:
            result.append(ch)
            index += 1
    return "".join(result)


def _parse_frozen_settings_text(text, managed_job_id):
    lines = text.splitlines()
    first = lines[0] if lines else ""
    if not first.startswith(
        "# computeMCP per-job settings for job %s (" % managed_job_id
    ):
        raise RequestRejected("settings_invalid")
    frozen = {}
    for line in lines[1:]:
        if not line:
            continue
        if line.startswith("#"):
            continue
        match = re.match(r"^export ([A-Za-z0-9_]+)=(.*)$", line)
        if not match:
            raise RequestRejected("settings_invalid")
        key, encoded = match.group(1), match.group(2)
        if key not in MANAGED_SETTINGS_KEYS or key in frozen:
            raise RequestRejected("settings_invalid")
        try:
            value = _unquote_bash_printf_q(encoded)
        except ValueError:
            raise RequestRejected("settings_invalid")
        if "\x00" in value or "\r" in value:
            raise RequestRejected("settings_invalid")
        if "\n" in value and key not in MANAGED_SETTINGS_MULTILINE:
            raise RequestRejected("settings_invalid")
        frozen[key] = value
    if frozen.get("COMPUTEMCP_JOB_ID") != managed_job_id:
        raise RequestRejected("settings_invalid")
    if "COMPUTEMCP_STATE_DIR" not in frozen:
        raise RequestRejected("settings_invalid")
    return frozen


def _compare_frozen_settings(frozen, expected_settings):
    for key in ("COMPUTEMCP_PROVISION_ENV", "COMPUTEMCP_COMPUTE_PROVISION_ENV"):
        if frozen.get(key, "") != expected_settings.get(key, ""):
            raise RequestRejected("settings_mismatch")
    for key in MANAGED_SETTINGS_REQUIRED:
        if key in expected_settings and key not in frozen:
            raise RequestRejected("settings_mismatch")
    for key, value in frozen.items():
        # HOST_HOME is resolved per job by provision.sh from HOME_BASE and the
        # private/shared layout, so the request may carry the target default.
        if key == "COMPUTEMCP_HOST_HOME":
            continue
        if key in expected_settings and expected_settings[key] != value:
            raise RequestRejected("settings_mismatch")


def _verify_settings_file(settings_path, managed_job_id, expected_settings=None):
    path = _validate_managed_path(settings_path, "invalid_settings_path")
    try:
        st = os.lstat(path)
    except OSError:
        raise RequestRejected("settings_missing")
    if (
        os.path.islink(path)
        or not stat.S_ISREG(st.st_mode)
        or (st.st_mode & 0o077)
    ):
        raise RequestRejected("settings_insecure")
    if st.st_size <= 0 or st.st_size > MAX_SETTINGS_BYTES:
        raise RequestRejected("settings_invalid")
    try:
        with open(path, "rb") as handle:
            data = handle.read(MAX_SETTINGS_BYTES + 1)
    except OSError:
        raise RequestRejected("settings_invalid")
    if len(data) > MAX_SETTINGS_BYTES or b"\x00" in data or b"\r" in data:
        raise RequestRejected("settings_invalid")
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise RequestRejected("settings_invalid")
    frozen = _parse_frozen_settings_text(text, managed_job_id)
    if expected_settings is not None:
        _compare_frozen_settings(frozen, expected_settings)
    return "sha256:" + hashlib.sha256(data).hexdigest(), frozen


def _provision_path_for_child():
    return _configured_scheduler_path()


def _defer_apptainer_writable_prepare(settings, data_mounts=None):
    """True for login-side prepare of every managed Apptainer fakeroot job.

    Interactive private/shared and headless jobs may be queued while another
    job holds the persistent writable sandbox lock.  Only the immutable
    template is verified/built on login; the compute node configures the shared
    writable sandbox and host home under the acquired writable-sandbox lock
    before container start or headless execution.  Clean root mode and other
    runtimes never take the persistent writable-sandbox lock.
    """
    return (
        settings.get("COMPUTEMCP_CONTAINER_RUNTIME") == "apptainer"
        and settings.get("COMPUTEMCP_ROOT_MODE") == "fakeroot"
    )


_PREPARED_SANDBOX_PREPARE_EXIT_CODES = {
    75: "sandbox_busy",
    1: "prepared_sandbox_failed",
    2: "invalid_settings",
}


def _prepare_failure_code(settings, outcome):
    """Stable prepare failure code; prepared readers map sandbox exit codes.

    Writers (and every job without ``COMPUTEMCP_PREPARED_SANDBOX=1``) keep
    the historical ``prepare_failed`` code so absent-flag behaviour is
    unchanged.  Reader login-side verification maps exit 75 (marker/lock
    busy), exit 1 (overlay probe or missing prepared sandbox) and exit 2
    (invalid argument or settings).
    """
    if settings.get("COMPUTEMCP_PREPARED_SANDBOX") != "1":
        return "prepare_failed"
    if outcome.status != "ok":
        return "prepare_failed"
    return _PREPARED_SANDBOX_PREPARE_EXIT_CODES.get(
        outcome.returncode, "prepare_failed"
    )


def _provision_environment(
    settings,
    *,
    action,
    timeout_s,
    frozen_settings=None,
    defer_docker_container=False,
    defer_apptainer_writable=False,
):
    env = {
        "PATH": _provision_path_for_child(),
        "LANG": "C",
        "LC_ALL": "C",
        "TZ": "UTC",
    }
    try:
        entry = pwd.getpwuid(os.getuid())
    except (KeyError, OSError):
        entry = None
    if entry is not None and entry.pw_dir:
        env["HOME"] = entry.pw_dir
    if entry is not None and entry.pw_name:
        env["USER"] = entry.pw_name
        env["LOGNAME"] = entry.pw_name
    env.update(settings)
    if frozen_settings is not None:
        # The on-disk frozen settings are authoritative for ATTACH/DETACH
        # (including hook lines and the resolved host home).
        env.update(frozen_settings)
    slurm_conf = _configured_slurm_conf()
    if slurm_conf is not None:
        env["SLURM_CONF"] = slurm_conf
    env["COMPUTEMCP_BUNDLE_DIR"] = _bundle_dir()
    if defer_docker_container:
        # Login-side prepare may build the derived Docker image, but container
        # creation and data mounts happen only on the compute node after the
        # activation gate in computemcp-job.sh.
        env["COMPUTEMCP_DEFER_DOCKER_CONTAINER"] = "1"
    if defer_apptainer_writable:
        # Headless Apptainer data jobs may be queued while another job for the
        # same client/environment holds the persistent writable sandbox lock.
        # Verify/build the immutable template on login; configuring the
        # writable copy happens on the compute node after the activation gate.
        env["COMPUTEMCP_DEFER_APPTAINER_WRITABLE"] = "1"
    if action == "attach" and not env.get("COMPUTEMCP_WAIT_SECONDS"):
        wait = max(1, int(timeout_s) - 5)
        env["COMPUTEMCP_WAIT_SECONDS"] = str(wait)
    return env


def _validate_attach_state_file(path, pattern, code):
    try:
        with open(path, "rb") as handle:
            data = handle.read(1024)
    except OSError:
        raise RequestRejected(code)
    try:
        text = data.decode("utf-8").strip()
    except UnicodeDecodeError:
        raise RequestRejected(code)
    if not text or not pattern.match(text):
        raise RequestRejected(code)
    return text


def _run_bundle_provision(
    action,
    job_id,
    settings,
    *,
    timeout_s,
    frozen_settings=None,
    defer_docker_container=False,
    defer_apptainer_writable=False,
):
    if action not in ("prepare", "attach", "detach"):
        raise RequestRejected("invalid_action")
    bundle = _bundle_dir()
    script = os.path.join(bundle, "computemcp-provision.sh")
    if os.path.islink(script) or not os.path.isfile(script):
        return CommandOutcome("exec_error", "provision_unavailable")
    if os.path.dirname(os.path.realpath(script)) != os.path.realpath(bundle):
        return CommandOutcome("exec_error", "provision_unavailable")
    try:
        env = _provision_environment(
            settings,
            action=action,
            timeout_s=timeout_s,
            frozen_settings=frozen_settings,
            defer_docker_container=defer_docker_container,
            defer_apptainer_writable=defer_apptainer_writable,
        )
    except ToolPathError:
        return CommandOutcome("exec_error", "tool_path_invalid")
    return _run_subprocess(
        ["bash", script, action, job_id],
        env=env,
        cwd=bundle,
        timeout_s=timeout_s,
        max_output_bytes=DEFAULT_MAX_OUTPUT_BYTES,
    )


def _provision_failure_result(outcome, parser_version, failure_code, cost=1):
    if outcome.status == "timeout":
        return make_result(
            "timeout", "timeout", parser_version=parser_version, remote_cost=cost
        )
    if outcome.status == "truncated":
        return make_result(
            "truncated",
            "output_truncated",
            parser_version=parser_version,
            remote_cost=cost,
        )
    if outcome.status == "exec_error":
        code = (
            "tool_path_invalid"
            if outcome.code == "tool_path_invalid"
            else "provision_unavailable"
        )
        return make_result(
            "unavailable", code, parser_version=parser_version, remote_cost=cost
        )
    diagnostics = _outcome_diagnostics(
        outcome, include_stdout=True, limit=10
    )
    return make_result(
        "unavailable",
        failure_code,
        records=[
            {
                "exit_status": outcome.returncode,
                "diagnostics": diagnostics,
            }
        ],
        observed_at=utc_now(),
        parser_version=parser_version,
        remote_cost=cost,
    )


def _parse_attach_output(data):
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise RequestRejected("attach_output_invalid")
    if _has_control_characters(text):
        raise RequestRejected("attach_output_invalid")
    values = {}
    for line in text.splitlines():
        if not line.strip():
            continue
        key, sep, value = line.partition(" ")
        if not sep or key not in (
            "ENDPOINT",
            "NODE",
            "CONTAINER_PORT",
            "SLURM_JOB_ID",
            "JOB_ID",
            "STATE",
            "CLUSTER",
        ):
            raise RequestRejected("attach_output_invalid")
        if key in values:
            raise RequestRejected("attach_output_invalid")
        values[key] = value.strip()
    endpoint = values.get("ENDPOINT")
    if not isinstance(endpoint, str) or not re.match(
        r"^127\.0\.0\.1:[0-9]{1,5}$", endpoint
    ):
        raise RequestRejected("attach_output_invalid")
    port = int(endpoint.rsplit(":", 1)[1])
    if not 1 <= port <= 65535:
        raise RequestRejected("attach_output_invalid")
    return values, endpoint


# ---------------------------------------------------------------------------
# Management lifecycle operations
# ---------------------------------------------------------------------------


def _lifecycle_common(obj):
    plan_digest = _validate_plan_digest(obj.get("plan_digest"))
    managed_job_id = _validate_optional_identifier(
        obj.get("managed_job_id"), _JOB_ID_RE, "invalid_managed_job_id"
    )
    scheduler_id = _validate_optional_identifier(
        obj.get("scheduler_id"), _SCHEDULER_ID_RE, "invalid_scheduler_id"
    )
    partition = _validate_optional_identifier(
        obj.get("partition"), _IDENT_RE, "invalid_partition"
    )
    cluster = _validate_optional_identifier(
        obj.get("cluster"), _IDENT_RE, "invalid_cluster"
    )
    site_user = _validate_optional_identifier(
        obj.get("site_user"), _USER_RE, "invalid_site_user"
    )
    rounded = obj.get("rounded_walltime_minutes")
    if rounded is not None:
        if not _is_int(rounded) or not 1 <= rounded <= 525600:
            raise RequestRejected("invalid_rounded_walltime")
    accounting_lookback_seconds = None
    if obj.get("accounting_lookback_seconds") is not None:
        accounting_lookback_seconds = _validate_accounting_lookback(
            obj.get("accounting_lookback_seconds")
        )
    return {
        "plan_digest": plan_digest,
        "managed_job_id": managed_job_id,
        "scheduler_id": scheduler_id,
        "rounded_walltime_minutes": rounded,
        "partition": partition,
        "cluster": cluster,
        "site_user": site_user,
        "accounting_lookback_seconds": accounting_lookback_seconds,
    }


def _cancel_mismatched_submission(scheduler_id, cluster, submit_deadline):
    """Best-effort safe scancel for a mismatched sbatch acknowledgment.

    Returns bounded fields describing whether the cancel was attempted and
    accepted.  Any failure stays inconclusive/cancel_unproven so the caller
    keeps uncertainty and charge until authoritative reconciliation.
    """
    info = {
        "cancel_attempted": False,
        "cancel_requested": False,
        "cancel_status": "skipped",
        "cancel_code": "cancel_unproven",
        "cancel_unproven": True,
    }
    if not isinstance(scheduler_id, str) or not _SCHEDULER_ID_RE.match(
        scheduler_id
    ):
        info["cancel_status"] = "invalid_scheduler_id"
        info["cancel_code"] = "invalid_scheduler_id"
        return info
    if not isinstance(cluster, str) or not _IDENT_RE.match(cluster):
        info["cancel_status"] = "invalid_cluster"
        info["cancel_code"] = "invalid_cluster"
        return info
    info["cancel_attempted"] = True
    remaining = submit_deadline - time.monotonic()
    timeout_s = min(
        DEFAULT_TIMEOUT_SECONDS,
        max(1.0, remaining),
    )
    try:
        outcome = run_fixed_command(
            "scancel",
            _scancel_argv(scheduler_id, cluster),
            timeout_s=timeout_s,
            max_output_bytes=DEFAULT_MAX_OUTPUT_BYTES,
        )
    except ToolPathError:
        info["cancel_status"] = "exec_error"
        info["cancel_code"] = "tool_path_invalid"
        return info
    if outcome.status == "timeout":
        info["cancel_status"] = "timeout"
        info["cancel_code"] = "timeout"
        return info
    if outcome.status == "truncated":
        info["cancel_status"] = "truncated"
        info["cancel_code"] = "output_truncated"
        return info
    if outcome.status == "exec_error":
        info["cancel_status"] = "exec_error"
        info["cancel_code"] = (
            "tool_path_invalid"
            if outcome.code == "tool_path_invalid"
            else "scancel_unavailable"
        )
        return info
    if outcome.returncode != 0:
        info["cancel_status"] = "rejected"
        info["cancel_code"] = "cancel_rejected"
        return info
    info["cancel_status"] = "ok"
    info["cancel_code"] = "cancel_requested"
    info["cancel_requested"] = True
    # scancel acceptance is not terminal proof; the caller must keep the
    # reservation uncertain and charged until authoritative reconciliation.
    info["cancel_unproven"] = True
    return info


def _handle_submit(obj, fields):
    allowed = {
        "protocol_version",
        "request_id",
        "op",
        "plan_digest",
        "managed_job_id",
        "scheduler_id",
        "rounded_walltime_minutes",
        "sbatch_argv",
        "sbatch_script",
        "constraints",
        "use_site_account",
        "use_site_qos",
        "renderer_revision",
        "settings",
        "settings_path",
        "timeout_s",
        "partition",
        "cluster",
        "site_user",
        "accounting_lookback_seconds",
        "data_mounts",
    }
    _require_keys(
        obj,
        allowed,
        required=(
            "request_id",
            "sbatch_argv",
            "sbatch_script",
            "renderer_revision",
            "settings",
            "settings_path",
        ),
    )
    _validate_request_id(obj)
    data_mounts = None
    if "data_mounts" in obj:
        data_mounts = _validate_data_mounts(obj.get("data_mounts"))
    renderer_revision = obj.get("renderer_revision")
    if not isinstance(renderer_revision, str) or not renderer_revision:
        raise RequestRejected("invalid_renderer_revision")
    if renderer_revision != RENDERER_REVISION:
        raise RequestRejected("renderer_revision_mismatch")
    if fields["plan_digest"] is None:
        raise RequestRejected("missing_plan_digest")
    if fields["managed_job_id"] is None:
        raise RequestRejected("missing_managed_job_id")
    if fields["rounded_walltime_minutes"] is None:
        raise RequestRejected("missing_rounded_walltime")
    if fields["scheduler_id"] is not None:
        raise RequestRejected("invalid_scheduler_id")
    timeout_s = _validate_lifecycle_timeout(obj)
    submit_deadline = time.monotonic() + timeout_s
    if "constraints" not in obj or obj.get("constraints") is None:
        raise RequestRejected("missing_constraints")
    constraints = _validate_test_constraints(obj.get("constraints"))
    if fields["partition"] is None:
        raise RequestRejected("partition_required")
    use_site_account = obj.get("use_site_account", False)
    use_site_qos = obj.get("use_site_qos", False)
    if type(use_site_account) is not bool or type(use_site_qos) is not bool:
        raise RequestRejected("invalid_constraints")
    if (
        "use_site_account" in obj
        and use_site_account != constraints["use_site_account"]
    ) or (
        "use_site_qos" in obj
        and use_site_qos != constraints["use_site_qos"]
    ):
        raise RequestRejected("constraint_mismatch")
    use_site_account = constraints["use_site_account"]
    use_site_qos = constraints["use_site_qos"]
    script = _decode_base64_script(obj.get("sbatch_script"))
    argv = obj.get("sbatch_argv")
    options = parse_sbatch_options(argv, SUBMIT_SBATCH_OPTIONS, mode="submit")
    _validate_submit_argv(
        options,
        {
            **fields,
            "use_site_account": use_site_account,
            "use_site_qos": use_site_qos,
        },
    )
    settings_path = _validate_managed_path(
        obj.get("settings_path"), "invalid_settings_path"
    )
    settings = _validate_managed_settings(
        obj.get("settings"),
        managed_job_id=fields["managed_job_id"],
        settings_path=settings_path,
        data_mounts=data_mounts,
    )
    _validate_submit_render_args(argv, settings)
    _validate_submit_settings_match(options, settings, fields)
    _verify_submit_constraints(options, constraints, fields)
    _verify_srun_placement_against_constraints(
        settings.get("COMPUTEMCP_SRUN_ARGS", ""), constraints
    )
    try:
        expected = _expected_bound_script(settings_path)
    except Unsupported as exc:
        return make_result(
            "unsupported",
            exc.code,
            parser_version="computemcp-provision-prepare-v1",
            remote_cost=0,
        )
    if script != expected:
        raise RequestRejected("untrusted_script")
    state_dir = settings["COMPUTEMCP_STATE_DIR"]
    try:
        _ensure_state_dir(state_dir)
    except RequestRejected as exc:
        return make_result(
            "rejected",
            exc.code,
            parser_version="computemcp-provision-prepare-v1",
            remote_cost=1,
        )
    sbatch_reserve = min(
        DEFAULT_TIMEOUT_SECONDS,
        max(0, timeout_s - MIN_SUBMIT_PREPARE_SECONDS),
    )
    prepare_timeout_s = timeout_s - sbatch_reserve
    if prepare_timeout_s < 1:
        prepare_timeout_s = timeout_s
    outcome = _run_bundle_provision(
        "prepare",
        fields["managed_job_id"],
        settings,
        timeout_s=prepare_timeout_s,
        defer_docker_container=data_mounts is not None,
        defer_apptainer_writable=_defer_apptainer_writable_prepare(
            settings, data_mounts
        ),
    )
    if outcome.status == "ok" and outcome.returncode == 0:
        pass
    else:
        # prepare runs before sbatch: every pre-dispatch failure (including
        # timeout/truncated/exec_error) proves no scheduler job was created and
        # is therefore a definitive rejection that releases the reservation.
        record = {
            "exit_status": outcome.returncode,
            "diagnostics": _outcome_diagnostics(
                outcome, include_stdout=True, limit=10
            ),
        }
        if outcome.status != "ok":
            record["status"] = outcome.status
        return make_result(
            "rejected",
            _prepare_failure_code(settings, outcome),
            records=[record],
            observed_at=utc_now(),
            parser_version="computemcp-provision-prepare-v1",
            remote_cost=1,
        )
    build_location = settings.get("COMPUTEMCP_BUILD_LOCATION", "login")
    root_mode = settings.get("COMPUTEMCP_ROOT_MODE")
    require_manifest = not (
        root_mode != "clean" and build_location == "compute"
    )
    manifest_error = _verify_environment_manifest(
        settings, require_exists=require_manifest
    )
    if manifest_error is not None:
        return make_result(
            "rejected",
            manifest_error,
            parser_version="computemcp-provision-prepare-v1",
            remote_cost=1,
        )
    try:
        settings_digest, _frozen_settings = _verify_settings_file(
            settings_path, fields["managed_job_id"], settings
        )
    except RequestRejected as exc:
        return make_result(
            "rejected",
            exc.code,
            parser_version="computemcp-provision-prepare-v1",
            remote_cost=1,
        )
    if data_mounts is not None:
        try:
            _write_data_plan(state_dir, data_mounts)
        except RequestRejected as exc:
            return make_result(
                "rejected",
                exc.code,
                parser_version="computemcp-provision-prepare-v1",
                remote_cost=0,
            )
    remaining = submit_deadline - time.monotonic()
    sbatch_timeout_s = min(
        DEFAULT_TIMEOUT_SECONDS,
        max(MIN_SUBMIT_SBATCH_SECONDS, remaining),
    )
    outcome = run_fixed_command(
        "sbatch",
        list(argv),
        timeout_s=sbatch_timeout_s,
        max_output_bytes=DEFAULT_MAX_OUTPUT_BYTES,
        stdin_data=script,
    )

    mismatch_info = {}

    def _success_records(_outcome, text):
        lines = [line.strip() for line in text.splitlines() if line.strip()]
        if len(lines) != 1:
            raise ParserError("malformed sbatch acknowledgment")
        match = re.match(
            r"^([0-9]{1,20})(?:;([A-Za-z0-9_.-]{1,128}))?$", lines[0]
        )
        if not match:
            raise ParserError("malformed sbatch acknowledgment")
        ack_cluster = match.group(2)
        expected_cluster = fields["cluster"]
        if (
            expected_cluster is not None
            and ack_cluster is not None
            and ack_cluster != expected_cluster
        ):
            # Preserve the parsed scheduler binding before raising so the
            # outer handler can report it and attempt a safe cancellation.
            mismatch_info.update(
                {
                    "scheduler_id": match.group(1),
                    "cluster": ack_cluster,
                    "diagnostics": _outcome_diagnostics(_outcome, limit=10),
                }
            )
            raise SubmitAckMismatch("cluster_mismatch")
        record = {
            "scheduler_id": match.group(1),
            "cluster": ack_cluster,
            "managed_job_id": fields["managed_job_id"],
            "plan_digest": fields["plan_digest"],
            "settings_path": settings_path,
            "settings_digest": settings_digest,
            "diagnostics": _outcome_diagnostics(_outcome, limit=10),
        }
        return [record]

    try:
        result = _sbatch_outcome_result(
            outcome,
            plan_digest=fields["plan_digest"],
            renderer_revision=RENDERER_REVISION,
            mode="submit",
            success_records=_success_records,
        )
    except SubmitAckMismatch as exc:
        # sbatch exited 0 but returned a different scheduler cluster: the job
        # may exist outside the expected cluster.  Preserve the parsed id and
        # cluster, attempt a fixed safe scancel scoped to that returned
        # cluster, and keep the reservation uncertain/charged (never ok, never
        # a definitive rejection) because cancellation is not proof of
        # termination.
        mismatch_sid = mismatch_info.get("scheduler_id")
        mismatch_cluster = mismatch_info.get("cluster")
        cancel_info = _cancel_mismatched_submission(
            mismatch_sid, mismatch_cluster, submit_deadline
        )
        record = {
            "scheduler_id": mismatch_sid,
            "cluster": mismatch_cluster,
            "expected_cluster": fields["cluster"],
            "managed_job_id": fields["managed_job_id"],
            "plan_digest": fields["plan_digest"],
            "settings_path": settings_path,
            "settings_digest": settings_digest,
            "diagnostics": mismatch_info.get("diagnostics", []),
            "uncertain": True,
            "charged": True,
            **cancel_info,
        }
        return make_result(
            "inconclusive",
            exc.code,
            records=[record],
            observed_at=utc_now(),
            parser_version=SBATCH_PARSER,
            remote_cost=1,
        )
    except ParserError:
        # sbatch exited 0 but did not return a parsable binding: the
        # submission is uncertain, never retried and never reported as ok.
        return make_result(
            "inconclusive",
            "submit_ack_malformed",
            parser_version=SBATCH_PARSER,
            remote_cost=1,
        )
    if result.get("status") == "ok" and result.get("records"):
        rec = result["records"][0]
        try:
            _write_state_file(
                state_dir,
                "jobid",
                (str(rec["scheduler_id"]) + "\n").encode("utf-8"),
            )
            if rec.get("cluster"):
                _write_state_file(
                    state_dir,
                    "cluster",
                    (str(rec["cluster"]) + "\n").encode("utf-8"),
                )
        except RequestRejected:
            # The gateway persists the authoritative identity; ATTACH rewrites
            # jobid from its frozen record so the job stays attachable.
            pass
    return result


def _handle_attach(obj, fields):
    allowed = {
        "protocol_version",
        "request_id",
        "op",
        "plan_digest",
        "managed_job_id",
        "scheduler_id",
        "rounded_walltime_minutes",
        "settings",
        "settings_path",
        "timeout_s",
        "partition",
        "cluster",
        "site_user",
        "accounting_lookback_seconds",
    }
    _require_keys(
        obj,
        allowed,
        required=("request_id", "settings", "settings_path"),
    )
    _validate_request_id(obj)
    if fields["plan_digest"] is None:
        raise RequestRejected("missing_plan_digest")
    if fields["managed_job_id"] is None:
        raise RequestRejected("missing_managed_job_id")
    if fields["scheduler_id"] is None:
        raise RequestRejected("missing_required_filter")
    timeout_s = _validate_lifecycle_timeout(obj)
    settings_path = _validate_managed_path(
        obj.get("settings_path"), "invalid_settings_path"
    )
    settings = _validate_managed_settings(
        obj.get("settings"),
        managed_job_id=fields["managed_job_id"],
        settings_path=settings_path,
        load_persisted_plan=True,
    )
    manifest_error = _verify_environment_manifest(
        settings, require_exists=True
    )
    if manifest_error is not None:
        return make_result(
            "unavailable",
            manifest_error,
            parser_version=PROVISION_ATTACH_PARSER,
            remote_cost=1,
        )
    try:
        _settings_digest, frozen_settings = _verify_settings_file(
            settings_path, fields["managed_job_id"], settings
        )
    except RequestRejected as exc:
        return make_result(
            "unavailable",
            exc.code,
            parser_version=PROVISION_ATTACH_PARSER,
            remote_cost=1,
        )
    state_dir = settings["COMPUTEMCP_STATE_DIR"]
    try:
        _ensure_state_dir(state_dir)
        _write_state_file(
            state_dir,
            "jobid",
            (fields["scheduler_id"] + "\n").encode("utf-8"),
        )
    except RequestRejected as exc:
        return make_result(
            "unavailable",
            exc.code,
            parser_version=PROVISION_ATTACH_PARSER,
            remote_cost=1,
        )
    outcome = _run_bundle_provision(
        "attach",
        fields["managed_job_id"],
        settings,
        timeout_s=timeout_s,
        frozen_settings=frozen_settings,
    )
    if outcome.status != "ok" or outcome.returncode != 0:
        return _provision_failure_result(
            outcome,
            PROVISION_ATTACH_PARSER,
            "attach_failed",
            cost=1,
        )
    try:
        _parsed, endpoint = _parse_attach_output(outcome.stdout)
    except RequestRejected as exc:
        return make_result(
            "unavailable",
            exc.code,
            parser_version=PROVISION_ATTACH_PARSER,
            remote_cost=1,
        )
    try:
        node = _validate_attach_state_file(
            os.path.join(state_dir, "ready"),
            re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$"),
            "attach_state_invalid",
        )
    except RequestRejected as exc:
        return make_result(
            "unavailable",
            exc.code,
            parser_version=PROVISION_ATTACH_PARSER,
            remote_cost=1,
        )
    container_port = None
    for name, pattern in (
        ("container.port", re.compile(r"^[0-9]{1,5}$")),
        (
            "container.endpoint",
            re.compile(r"^127\.0\.0\.1:[0-9]{1,5}$"),
        ),
    ):
        try:
            value = _validate_attach_state_file(
                os.path.join(state_dir, name), pattern, "attach_state_invalid"
            )
        except RequestRejected:
            continue
        if name == "container.endpoint":
            value = value.rsplit(":", 1)[1]
        port = int(value)
        if 1 <= port <= 65535:
            container_port = port
            break
    record = {
        "managed_job_id": fields["managed_job_id"],
        "scheduler_id": fields["scheduler_id"],
        "node": node,
        "relay_endpoint": endpoint,
        "diagnostics": _outcome_diagnostics(outcome, limit=10),
    }
    if container_port is not None:
        record["container_endpoint"] = "%s:%d" % (node, container_port)
    return make_result(
        "ok",
        "attached",
        records=[record],
        observed_at=utc_now(),
        parser_version=PROVISION_ATTACH_PARSER,
        remote_cost=1,
    )


def _handle_detach(obj, fields):
    allowed = {
        "protocol_version",
        "request_id",
        "op",
        "plan_digest",
        "managed_job_id",
        "scheduler_id",
        "rounded_walltime_minutes",
        "settings",
        "settings_path",
        "timeout_s",
        "partition",
        "cluster",
        "site_user",
        "accounting_lookback_seconds",
    }
    _require_keys(
        obj,
        allowed,
        required=("request_id", "settings", "settings_path"),
    )
    _validate_request_id(obj)
    if fields["plan_digest"] is None:
        raise RequestRejected("missing_plan_digest")
    if fields["managed_job_id"] is None:
        raise RequestRejected("missing_managed_job_id")
    timeout_s = _validate_lifecycle_timeout(obj)
    settings_path = _validate_managed_path(
        obj.get("settings_path"), "invalid_settings_path"
    )
    settings = _validate_managed_settings(
        obj.get("settings"),
        managed_job_id=fields["managed_job_id"],
        settings_path=settings_path,
        load_persisted_plan=True,
    )
    try:
        _settings_digest, frozen_settings = _verify_settings_file(
            settings_path, fields["managed_job_id"], settings
        )
    except RequestRejected as exc:
        return make_result(
            "unavailable",
            exc.code,
            parser_version=PROVISION_DETACH_PARSER,
            remote_cost=1,
        )
    outcome = _run_bundle_provision(
        "detach",
        fields["managed_job_id"],
        settings,
        timeout_s=timeout_s,
        frozen_settings=frozen_settings,
    )
    if outcome.status != "ok" or outcome.returncode != 0:
        return _provision_failure_result(
            outcome,
            PROVISION_DETACH_PARSER,
            "detach_failed",
            cost=1,
        )
    return make_result(
        "ok",
        "detached",
        records=[
            {
                "managed_job_id": fields["managed_job_id"],
                "detached": True,
            }
        ],
        observed_at=utc_now(),
        parser_version=PROVISION_DETACH_PARSER,
        remote_cost=1,
    )


def job_name_token(job_id):
    """Return the deterministic non-secret token embedded in the Slurm JobName."""
    if not isinstance(job_id, str) or not job_id:
        return None
    return hashlib.sha256(
        _JOB_NAME_TOKEN_DOMAIN + job_id.encode("utf-8")
    ).hexdigest()[:20]


def _binding_expected_job_name(managed_job_id):
    token = job_name_token(managed_job_id)
    if token is None:
        return None
    return BINDING_JOB_NAME_PREFIX + token


def _binding_failure(code, parser_version, *, status="inconclusive"):
    return make_result(
        status,
        code,
        records=[],
        parser_version=parser_version,
        remote_cost=1,
    )


def _binding_command_failure(outcome, parser_version, default_code):
    if outcome.status == "timeout":
        return make_result(
            "timeout", "timeout", parser_version=parser_version, remote_cost=1
        )
    if outcome.status == "truncated":
        return make_result(
            "truncated",
            "output_truncated",
            parser_version=parser_version,
            remote_cost=1,
        )
    if outcome.status == "exec_error":
        code = (
            "tool_path_invalid"
            if outcome.code == "tool_path_invalid"
            else default_code
        )
        return make_result(
            "unavailable", code, parser_version=parser_version, remote_cost=1
        )
    return None


def _decode_binding_stdout(outcome, parser_version):
    text, failure = _decode_bounded_output(outcome, parser_version)
    if failure is not None:
        failure["remote_cost"] = 1
        return None, failure
    return text, None


def _verify_binding_rows(
    rows,
    *,
    scheduler_id,
    job_name,
    user,
    partition,
    cluster,
    parser_version,
    ambiguous_code="ambiguous_binding",
    require_active=False,
):
    """Verify a unique managed binding row, ignoring unrelated array rows.

    Returns ``("ok", row)``, ``("not_found", None)`` or
    ``("fail", failure_result)``.  Only plain decimal scheduler ids can be a
    managed id; a matching canonical job name on an array/step or foreign id
    fails closed.  Duplicate/contradictory rows never guess; comments are
    ignored.  When ``require_active`` is set, a terminal row cannot authorize
    cancellation.
    """
    if not isinstance(job_name, str) or not _CANONICAL_JOB_NAME_RE.match(job_name):
        return ("fail", _binding_failure("binding_mismatch", parser_version))
    candidates = []
    for row in rows:
        sid = row.get("scheduler_id")
        if not isinstance(sid, str):
            return (
                "fail",
                _binding_failure("binding_mismatch", parser_version),
            )
        try:
            _raw, is_plain = parse_scheduler_job_id(sid)
        except ParserError:
            return (
                "fail",
                _binding_failure("parser_error", parser_version),
            )
        identity = (
            row.get("user") == user
            and row.get("job_name") == job_name
        )
        if scheduler_id is not None:
            if sid == scheduler_id:
                candidates.append(row)
            elif identity:
                # A different/array id carrying this managed binding cannot
                # be treated as the requested numeric job.
                return (
                    "fail",
                    _binding_failure(ambiguous_code, parser_version),
                )
            continue
        if not identity:
            continue
        if not is_plain:
            return (
                "fail",
                _binding_failure(ambiguous_code, parser_version),
            )
        candidates.append(row)
    if not candidates:
        return "not_found", None
    candidate_ids = {row.get("scheduler_id") for row in candidates}
    relevant = [
        row for row in rows if row.get("scheduler_id") in candidate_ids
    ]
    if len(relevant) != len(candidates) or len(relevant) != 1:
        return (
            "fail",
            _binding_failure(ambiguous_code, parser_version),
        )
    row = relevant[0]
    try:
        _raw, is_plain = parse_scheduler_job_id(row.get("scheduler_id", ""))
    except ParserError:
        return ("fail", _binding_failure("parser_error", parser_version))
    if not is_plain:
        return ("fail", _binding_failure(
            ambiguous_code, parser_version
        ))
    if scheduler_id is not None and row.get("scheduler_id") != scheduler_id:
        return ("fail", _binding_failure("binding_mismatch", parser_version))
    if partition is not None and row.get("partition") != partition:
        return ("fail", _binding_failure("binding_mismatch", parser_version))
    if (
        row.get("job_name") != job_name
        or row.get("user") != user
    ):
        return ("fail", _binding_failure("binding_mismatch", parser_version))
    if cluster is not None and row.get("cluster") != cluster:
        return ("fail", _binding_failure("binding_mismatch", parser_version))
    if row.get("source") == "squeue":
        if require_active and scheduler_state_is_terminal(row.get("state")):
            return (
                "fail",
                _binding_failure("binding_mismatch", parser_version),
            )
    if row.get("source") == "sacct":
        if require_active:
            return (
                "fail",
                _binding_failure("binding_mismatch", parser_version),
            )
        # Usable accounting evidence needs an independent submit identity and
        # a terminal end bound; missing/unparseable times stay unknown and
        # cannot authorize a terminal transition.
        if not row.get("submit"):
            return (
                "fail",
                _binding_failure(
                    "accounting_unavailable",
                    parser_version,
                    status="unavailable",
                ),
            )
        if scheduler_state_is_terminal(row.get("state")) and not row.get("end"):
            return (
                "fail",
                _binding_failure(
                    "accounting_unavailable",
                    parser_version,
                    status="unavailable",
                ),
            )
    return "ok", row


def _squeue_known_id_argv(user, scheduler_id, cluster):
    args = [
        "-h",
        "-o",
        SQUEUE_BINDING_FORMAT,
        "-u",
        user,
        "-j",
        scheduler_id,
    ]
    if cluster is not None:
        args.append("--clusters=" + cluster)
    return args


def _sacct_known_id_argv(user, scheduler_id, cluster=None):
    args = [
        "-X",
        "-n",
        "-P",
        "-j",
        scheduler_id,
        "-u",
        user,
        "--format=" + SACCT_BINDING_FORMAT,
    ]
    if cluster is not None:
        args.append("--clusters=" + cluster)
    else:
        args.append("--local")
    return args


def _sacct_recovery_argv(
    user, accounting_lookback_seconds=None, cluster=None
):
    if accounting_lookback_seconds in (
        None,
        DEFAULT_ACCOUNTING_LOOKBACK_SECONDS,
    ):
        starttime = SACCT_BINDING_STARTTIME
    else:
        seconds = _validate_accounting_lookback(
            accounting_lookback_seconds
        )
        starttime = _binding_starttime(seconds)
    args = [
        "-X",
        "-n",
        "-P",
        "-u",
        user,
        "--starttime=" + starttime,
        "--format=" + SACCT_BINDING_FORMAT,
    ]
    if cluster is not None:
        args.append("--clusters=" + cluster)
    else:
        args.append("--local")
    return args


def _scancel_argv(scheduler_id, cluster=None):
    if cluster is not None:
        return ["--clusters=" + cluster, scheduler_id]
    return [scheduler_id]


def _resolve_known_id_binding(
    fields,
    *,
    user,
    scheduler_id,
    allow_accounting=True,
    require_active=False,
):
    managed_job_id = fields["managed_job_id"]
    partition = fields["partition"]
    cluster = fields["cluster"]
    job_name = _binding_expected_job_name(managed_job_id)
    if job_name is None:
        return (
            _binding_failure("invalid_managed_job_id", SQUEUE_BINDING_PARSER),
            None,
        )
    squeue_argv = _squeue_known_id_argv(user, scheduler_id, cluster)
    outcome = run_fixed_command(
        "squeue",
        squeue_argv,
        timeout_s=DEFAULT_TIMEOUT_SECONDS,
        max_output_bytes=DEFAULT_MAX_OUTPUT_BYTES,
    )
    failure = _binding_command_failure(
        outcome, SQUEUE_BINDING_PARSER, "scheduler_unavailable"
    )
    if failure is not None:
        return failure, None
    missing_job = False
    if outcome.returncode != 0:
        if _is_squeue_missing_job(outcome, scheduler_id):
            missing_job = True
        else:
            code = _command_failure_code(outcome, "scheduler_unavailable")
            return (
                _binding_failure(
                    code, SQUEUE_BINDING_PARSER, status="unavailable"
                ),
                None,
            )
    if not missing_job:
        text, failure = _decode_binding_stdout(
            outcome, SQUEUE_BINDING_PARSER
        )
        if failure is not None:
            return failure, None
        try:
            rows, skipped_lines, _skipped = _parse_squeue_binding_rows_report(
                text, cluster=cluster
            )
        except ParserError:
            return (
                _binding_failure("parser_error", SQUEUE_BINDING_PARSER),
                None,
            )
        if any(
            _binding_skipped_row_mentions(
                line,
                scheduler_id=scheduler_id,
                job_name=job_name,
            )
            for line in skipped_lines
        ):
            return (
                _binding_failure("parser_error", SQUEUE_BINDING_PARSER),
                None,
            )
        status, payload = _verify_binding_rows(
            rows,
            scheduler_id=scheduler_id,
            job_name=job_name,
            user=user,
            partition=partition,
            cluster=cluster,
            parser_version=SQUEUE_BINDING_PARSER,
            ambiguous_code="ambiguous_binding",
            require_active=require_active,
        )
        if status == "ok":
            row = payload
            if require_active:
                if scheduler_state_is_terminal(row.get("state")):
                    return (
                        _binding_failure(
                            "binding_mismatch", SQUEUE_BINDING_PARSER
                        ),
                        None,
                    )
                return None, (row, SQUEUE_BINDING_PARSER)
            if not scheduler_state_is_terminal(row.get("state")):
                return None, (row, SQUEUE_BINDING_PARSER)
            # A terminal squeue row must not terminalize without accounting
            # timing evidence: fall through to the fixed sacct query.
        elif status == "fail":
            return payload, None
        # not found -> bounded own-user accounting fallback
    if not allow_accounting:
        # Strict cancellation and other live-only paths never authorize
        # scancel from accounting-only evidence or an absent active row.
        return (
            _binding_failure("binding_not_found", SQUEUE_BINDING_PARSER),
            None,
        )
    outcome = run_fixed_command(
        "sacct",
        _sacct_known_id_argv(user, scheduler_id, cluster),
        timeout_s=DEFAULT_TIMEOUT_SECONDS,
        max_output_bytes=DEFAULT_MAX_OUTPUT_BYTES,
    )
    failure = _binding_command_failure(
        outcome, SACCT_BINDING_PARSER, "accounting_unavailable"
    )
    if failure is not None:
        return failure, None
    if outcome.returncode != 0:
        code = _command_failure_code(outcome, "accounting_unavailable")
        return (
            _binding_failure(
                code, SACCT_BINDING_PARSER, status="unavailable"
            ),
            None,
        )
    text, failure = _decode_binding_stdout(outcome, SACCT_BINDING_PARSER)
    if failure is not None:
        return failure, None
    try:
        rows = parse_sacct_binding_rows(
            text, scheduler_id=scheduler_id, job_name=job_name
        )
    except ParserError:
        return (
            _binding_failure("parser_error", SACCT_BINDING_PARSER),
            None,
        )
    status, payload = _verify_binding_rows(
        rows,
        scheduler_id=scheduler_id,
        job_name=job_name,
        user=user,
        partition=partition,
        cluster=cluster,
        parser_version=SACCT_BINDING_PARSER,
        ambiguous_code="accounting_ambiguous",
    )
    if status == "ok":
        return None, (payload, SACCT_BINDING_PARSER)
    if status == "fail":
        return payload, None
    return (
        _binding_failure("binding_not_found", SACCT_BINDING_PARSER),
        None,
    )


def _observe_by_binding(
    managed_job_id,
    *,
    expected_partition=None,
    expected_cluster=None,
    current_user=None,
    accounting_lookback_seconds=None,
):
    """Recover an accepted managed job by its durable job-name token.

    Queries only the authenticated login user's jobs with fixed squeue/sacct
    argv templates (no caller-supplied id or filter), bounded output and the
    default timeout.  A unique canonical job-name match is required;
    unrelated valid array/step rows are ignored while matching array rows or
    duplicates fail closed.  The own-user sacct fallback window is bounded to
    the configured accounting lookback (default one day); expired/purged jobs
    outside the window fail closed as inconclusive ``binding_not_found``.
    Comments are ignored and no site accounting option is required.
    """
    user = current_user if current_user is not None else _current_user()
    job_name = _binding_expected_job_name(managed_job_id)
    if job_name is None:
        return _binding_failure(
            "invalid_managed_job_id", SQUEUE_BINDING_PARSER
        )
    argv = ["-h", "-o", SQUEUE_BINDING_FORMAT, "-u", user]
    if expected_cluster is not None:
        argv.append("--clusters=" + expected_cluster)
    outcome = run_fixed_command(
        "squeue",
        argv,
        timeout_s=DEFAULT_TIMEOUT_SECONDS,
        max_output_bytes=DEFAULT_MAX_OUTPUT_BYTES,
    )
    failure = _binding_command_failure(
        outcome, SQUEUE_BINDING_PARSER, "scheduler_unavailable"
    )
    if failure is not None:
        return failure
    if outcome.returncode != 0:
        code = _command_failure_code(outcome, "scheduler_unavailable")
        return _binding_failure(
            code, SQUEUE_BINDING_PARSER, status="unavailable"
        )
    text, failure = _decode_binding_stdout(outcome, SQUEUE_BINDING_PARSER)
    if failure is not None:
        return failure
    try:
        rows, skipped_lines, _skipped = _parse_squeue_binding_rows_report(
            text, cluster=expected_cluster
        )
    except ParserError:
        return _binding_failure("parser_error", SQUEUE_BINDING_PARSER)
    if any(
        _binding_skipped_row_mentions(line, job_name=job_name)
        for line in skipped_lines
    ):
        return _binding_failure("parser_error", SQUEUE_BINDING_PARSER)
    status, payload = _verify_binding_rows(
        rows,
        scheduler_id=None,
        job_name=job_name,
        user=user,
        partition=expected_partition,
        cluster=expected_cluster,
        parser_version=SQUEUE_BINDING_PARSER,
        ambiguous_code="ambiguous_binding",
    )
    terminal_scheduler_id = None
    if status == "ok":
        row = dict(payload)
        if not scheduler_state_is_terminal(row.get("state")):
            row["managed_job_id"] = managed_job_id
            return make_result(
                "ok",
                "ok",
                records=[row],
                observed_at=utc_now(),
                parser_version=SQUEUE_BINDING_PARSER,
                remote_cost=1,
            )
        # A terminal squeue row must never terminalize without accounting
        # timing evidence: fall through to the fixed sacct query for the same
        # scheduler id, exactly like the known-ID path.
        terminal_scheduler_id = row.get("scheduler_id")
    if status == "fail":
        return payload
    # squeue hides terminal/purged jobs; bounded own-user sacct lookup for the
    # same fixed binding supplies the scheduler id without widening scope.  A
    # terminal squeue row uses the exact known-id accounting query instead.
    if terminal_scheduler_id is not None:
        sacct_argv = _sacct_known_id_argv(
            user, terminal_scheduler_id, expected_cluster
        )
        sacct_scheduler_id = terminal_scheduler_id
    else:
        sacct_argv = _sacct_recovery_argv(
            user, accounting_lookback_seconds, expected_cluster
        )
        sacct_scheduler_id = None
    outcome = run_fixed_command(
        "sacct",
        sacct_argv,
        timeout_s=DEFAULT_TIMEOUT_SECONDS,
        max_output_bytes=DEFAULT_MAX_OUTPUT_BYTES,
    )
    failure = _binding_command_failure(
        outcome, SACCT_BINDING_PARSER, "accounting_unavailable"
    )
    if failure is not None:
        return failure
    if outcome.returncode != 0:
        code = _command_failure_code(outcome, "accounting_unavailable")
        return _binding_failure(
            code, SACCT_BINDING_PARSER, status="unavailable"
        )
    text, failure = _decode_binding_stdout(outcome, SACCT_BINDING_PARSER)
    if failure is not None:
        return failure
    try:
        rows = parse_sacct_binding_rows(text, job_name=job_name)
    except ParserError:
        return _binding_failure("parser_error", SACCT_BINDING_PARSER)
    status, payload = _verify_binding_rows(
        rows,
        scheduler_id=sacct_scheduler_id,
        job_name=job_name,
        user=user,
        partition=expected_partition,
        cluster=expected_cluster,
        parser_version=SACCT_BINDING_PARSER,
        ambiguous_code="ambiguous_binding",
    )
    if status == "ok":
        row = dict(payload)
        row["managed_job_id"] = managed_job_id
        return make_result(
            "ok",
            "ok",
            records=[row],
            observed_at=utc_now(),
            parser_version=SACCT_BINDING_PARSER,
            remote_cost=1,
        )
    if status == "fail":
        return payload
    return _binding_failure("binding_not_found", SACCT_BINDING_PARSER)


def _require_current_site_user(fields, user):
    expected = fields.get("site_user")
    if expected is not None and expected != user:
        raise RequestRejected("site_user_mismatch")


def _handle_observe(obj, fields):
    allowed = {
        "protocol_version",
        "request_id",
        "op",
        "plan_digest",
        "managed_job_id",
        "scheduler_id",
        "rounded_walltime_minutes",
        "partition",
        "cluster",
        "site_user",
        "accounting_lookback_seconds",
        "include_logs",
        "include_data_activation",
        "settings_path",
    } | set(OBSERVE_RETRIEVAL_EXTRA_FIELDS)
    _require_keys(obj, allowed, required=("request_id",))
    _validate_request_id(obj)
    include_logs = obj.get("include_logs", False)
    include_data_activation = obj.get("include_data_activation", False)
    if type(include_logs) is not bool or type(include_data_activation) is not bool:
        raise RequestRejected("invalid_request")
    user = _current_user()
    _require_current_site_user(fields, user)
    scheduler_id = fields["scheduler_id"]
    managed_job_id = fields["managed_job_id"]
    has_artifact_op = "artifact_op" in obj
    artifact_only_present = any(
        key in obj
        for key in OBSERVE_ARTIFACT_FIELDS
        if key != "artifact_op"
    )
    if artifact_only_present and not has_artifact_op:
        raise RequestRejected("unknown_field")
    if has_artifact_op:
        if include_logs or include_data_activation:
            raise RequestRejected("invalid_request")
        if "log_offset" in obj or "log_limit" in obj:
            raise RequestRejected("unknown_field")
        return _handle_artifact(obj, fields)
    has_log_paging_field = (
        "log_offset" in obj or "log_limit" in obj
    )
    paging_logs = include_logs and has_log_paging_field
    if has_log_paging_field:
        if include_logs is not True:
            raise RequestRejected("unknown_field")
        _validate_log_paging_request(obj)
    if OBSERVE_DATA_PLAN_DIGEST_FIELD in obj and not paging_logs:
        raise RequestRejected("unknown_field")
    state_dir = None
    if include_logs or include_data_activation:
        if "settings_path" not in obj or managed_job_id is None:
            raise RequestRejected("missing_required_filter")
        if paging_logs:
            state_dir = _validate_retrieval_state_dir(
                obj.get("settings_path"), managed_job_id
            )
        else:
            state_dir = _validate_log_state_dir(
                obj.get("settings_path"), managed_job_id
            )
    elif "settings_path" in obj:
        raise RequestRejected("unknown_field")
    if include_logs:
        result = _handle_logs_read(obj, fields)
        if (
            result.get("status") == "ok"
            and result.get("records")
            and isinstance(result["records"][0], dict)
        ):
            activation = (
                _read_activation_request(state_dir, managed_job_id)
                if include_data_activation
                else None
            )
            if activation is not None:
                record = dict(result["records"][0])
                record["data_activation_request"] = activation
                result = dict(result)
                result["records"] = [record]
        return result
    if scheduler_id is None:
        if managed_job_id is None:
            raise RequestRejected("missing_required_filter")
        result = _observe_by_binding(
            managed_job_id,
            expected_partition=fields["partition"],
            expected_cluster=fields["cluster"],
            current_user=user,
            accounting_lookback_seconds=fields[
                "accounting_lookback_seconds"
            ],
        )
    else:
        if managed_job_id is None or fields["partition"] is None:
            raise RequestRejected("missing_required_filter")
        failure, verified = _resolve_known_id_binding(
            fields, user=user, scheduler_id=scheduler_id
        )
        if failure is not None:
            return failure
        row, parser_version = verified
        record = dict(row)
        record["managed_job_id"] = managed_job_id
        result = make_result(
            "ok",
            "ok",
            records=[record],
            observed_at=utc_now(),
            parser_version=parser_version,
            remote_cost=1,
        )
    if (
        include_data_activation
        and result.get("status") == "ok"
        and result.get("records")
        and isinstance(result["records"][0], dict)
    ):
        activation = _read_activation_request(state_dir, managed_job_id)
        if activation is not None:
            record = dict(result["records"][0])
            record["data_activation_request"] = activation
            result = dict(result)
            result["records"] = [record]
    return result


def _handle_cancel(obj, fields):
    allowed = {
        "protocol_version",
        "request_id",
        "op",
        "plan_digest",
        "managed_job_id",
        "scheduler_id",
        "rounded_walltime_minutes",
        "partition",
        "cluster",
        "site_user",
        "accounting_lookback_seconds",
    }
    _require_keys(obj, allowed, required=("request_id",))
    _validate_request_id(obj)
    scheduler_id = fields["scheduler_id"]
    if fields["accounting_lookback_seconds"] is not None:
        raise RequestRejected("unknown_field")
    if scheduler_id is None:
        raise RequestRejected("missing_required_filter")
    if fields["managed_job_id"] is None or fields["partition"] is None:
        raise RequestRejected("missing_required_filter")
    user = _current_user()
    _require_current_site_user(fields, user)
    failure, verified = _resolve_known_id_binding(
        fields,
        user=user,
        scheduler_id=scheduler_id,
        allow_accounting=False,
        require_active=True,
    )
    if failure is not None:
        # Never invoke scancel unless exactly one verified active matching row
        # exists in the live squeue view.
        return failure
    _row, _parser_version = verified
    outcome = run_fixed_command(
        "scancel",
        _scancel_argv(scheduler_id, fields["cluster"]),
        timeout_s=DEFAULT_TIMEOUT_SECONDS,
        max_output_bytes=DEFAULT_MAX_OUTPUT_BYTES,
    )
    cost = 1
    if outcome.status == "timeout":
        return make_result(
            "timeout", "timeout", parser_version="scancel-v1", remote_cost=cost
        )
    if outcome.status == "truncated":
        return make_result(
            "truncated",
            "output_truncated",
            parser_version="scancel-v1",
            remote_cost=cost,
        )
    if outcome.status == "exec_error":
        code = (
            "tool_path_invalid"
            if outcome.code == "tool_path_invalid"
            else "scancel_unavailable"
        )
        return make_result(
            "unavailable", code, parser_version="scancel-v1", remote_cost=cost
        )
    if outcome.returncode != 0:
        return make_result(
            "rejected",
            "cancel_rejected",
            records=[
                {
                    "scheduler_id": scheduler_id,
                    "exit_status": outcome.returncode,
                    "diagnostics": _outcome_diagnostics(
                        outcome, include_stdout=True, limit=10
                    ),
                }
            ],
            observed_at=utc_now(),
            parser_version="scancel-v1",
            remote_cost=cost,
        )
    return make_result(
        "ok",
        "cancel_requested",
        records=[{"scheduler_id": scheduler_id, "cancel_requested": True}],
        observed_at=utc_now(),
        parser_version="scancel-v1",
        remote_cost=cost,
    )


def handle_lifecycle(obj):
    common = {
        "protocol_version",
        "request_id",
        "op",
        "plan_digest",
        "managed_job_id",
        "scheduler_id",
        "rounded_walltime_minutes",
    }
    binding_extra = {"partition", "cluster", "site_user"}
    observe_extra = {"accounting_lookback_seconds"}
    submit_extra = {
        "sbatch_argv",
        "sbatch_script",
        "constraints",
        "use_site_account",
        "use_site_qos",
        "renderer_revision",
        "data_mounts",
    }
    managed_extra = {"settings", "settings_path", "timeout_s"}
    op = obj.get("op")
    if op == "SUBMIT":
        allowed = common | submit_extra | managed_extra | binding_extra | observe_extra
    elif op in ("ATTACH", "DETACH"):
        allowed = common | managed_extra | binding_extra | observe_extra
    elif op == "OBSERVE":
        allowed = (
            common
            | binding_extra
            | observe_extra
            | {
                "include_logs",
                "include_data_activation",
                "settings_path",
            }
            | set(OBSERVE_RETRIEVAL_EXTRA_FIELDS)
        )
    elif op == "CANCEL":
        allowed = common | binding_extra | observe_extra
    else:
        allowed = common
    unknown = sorted(set(obj) - allowed)
    if unknown:
        raise RequestRejected("unknown_field")
    if op == "SUBMIT":
        if "sbatch_argv" not in obj or "sbatch_script" not in obj:
            raise Unsupported("submit_argv_required")
        if "request_id" not in obj:
            raise RequestRejected("missing_field")
        fields = _lifecycle_common(obj)
        return _handle_submit(obj, fields)
    if op in ("ATTACH", "DETACH"):
        if "request_id" not in obj:
            raise RequestRejected("missing_field")
        fields = _lifecycle_common(obj)
        if op == "ATTACH":
            return _handle_attach(obj, fields)
        return _handle_detach(obj, fields)
    if "request_id" not in obj:
        raise RequestRejected("missing_field")
    fields = _lifecycle_common(obj)
    if op == "OBSERVE":
        return _handle_observe(obj, fields)
    if any(key in obj for key in (submit_extra | managed_extra)):
        raise RequestRejected("unknown_field")
    return _handle_cancel(obj, fields)


# ---------------------------------------------------------------------------
# Capabilities and entry point
# ---------------------------------------------------------------------------


def capabilities_payload():
    return {
        "helper": HELPER_NAME,
        "protocol_version": PROTOCOL_VERSION,
        "min_protocol_version": PROTOCOL_VERSION,
        "operations": list(OPERATIONS),
        "inspect_kinds": list(INSPECT_KINDS),
        "renderer_revision": RENDERER_REVISION,
        "parser_version": PARSER_VERSION,
        "max_request_bytes": MAX_REQUEST_BYTES,
        "max_script_bytes": MAX_SCRIPT_BYTES,
        "default_timeout_seconds": DEFAULT_TIMEOUT_SECONDS,
        "default_max_output_bytes": DEFAULT_MAX_OUTPUT_BYTES,
        "max_output_bytes_limit": MAX_OUTPUT_BYTES_LIMIT,
        "tools_dir_env": TOOLS_DIR_ENV,
        "environment_support": True,
        "job_name_binding_v1": True,
        "stdout_stderr_separated": True,
        "test_only_estimate": True,
        "build_manifest_v2": True,
        "headless_jobs_v1": True,
        "target_workspace_v1": True,
        "data_mounts_v1": True,
        "data_source_create_v1": True,
        "job_artifacts_v1": True,
        "placement_overrides_v1": True,
        "test_only_placement_verify_v1": True,
        "derived_clean_v1": True,
        "parser_versions": dict(PARSER_VERSIONS),
    }


def run_request(raw):
    try:
        obj = parse_request_object(raw)
    except RequestTooLargeError:
        return make_result("rejected", "request_too_large")
    except FrameError:
        return make_result("unsupported", "unsupported_frame")
    except RequestRejected as exc:
        return make_result("rejected", exc.code)
    if "protocol_version" not in obj:
        return make_result("unsupported", "unsupported_protocol_version")
    version = obj.get("protocol_version")
    if not _is_int(version) or version != PROTOCOL_VERSION:
        return make_result("unsupported", "unsupported_protocol_version")
    op = obj.get("op")
    if not isinstance(op, str) or op not in OPERATIONS:
        return make_result("unsupported", "unsupported_operation")
    try:
        if op == "INSPECT":
            return handle_inspect(obj)
        if op == "TEST_ONLY":
            return handle_test_only(obj)
        if op == "DATA_PROBE":
            return handle_data_probe(obj)
        if op == "DATA_CREATE_SOURCE":
            return handle_data_create_source(obj)
        if op == "DATA_ACTIVATE":
            return handle_data_activate(obj)
        return handle_lifecycle(obj)
    except Unsupported as exc:
        return make_result("unsupported", exc.code)
    except RequestRejected as exc:
        return make_result("rejected", exc.code)


def main(argv=None):
    check_python(sys.version_info)
    parser = argparse.ArgumentParser(
        prog=HELPER_NAME,
        description=(
            "Fixed typed Slurm operations helper for computeMCP. "
            "Reads one JSON request on stdin unless --version, "
            "--capabilities or --help is given."
        ),
        epilog=(
            "Operations: INSPECT, TEST_ONLY, SUBMIT, OBSERVE, CANCEL, ATTACH, "
            "DETACH, DATA_PROBE, DATA_CREATE_SOURCE, DATA_ACTIVATE. "
            "No generic EXEC and no arbitrary scheduler argv."
        ),
    )
    group = parser.add_mutually_exclusive_group()
    group.add_argument(
        "--version",
        action="store_true",
        help="print the helper protocol version and exit",
    )
    group.add_argument(
        "--capabilities",
        action="store_true",
        help="print the JSON capability document and exit",
    )
    args = parser.parse_args(argv)
    if args.version:
        sys.stdout.write(
            "%s protocol %d\n" % (HELPER_NAME, PROTOCOL_VERSION)
        )
        return 0
    if args.capabilities:
        sys.stdout.write(
            json.dumps(
                capabilities_payload(),
                sort_keys=True,
                separators=(",", ":"),
            )
            + "\n"
        )
        return 0
    install_signal_handlers()
    try:
        raw = read_request_bytes()
    except RequestTooLargeError:
        emit_result(make_result("rejected", "request_too_large"))
        return 0
    emit_result(run_request(raw))
    return 0


if __name__ == "__main__":
    sys.exit(main())
