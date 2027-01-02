#!/usr/bin/env bash
# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
#
# computeMCP container runtime dispatcher.
#
# Actions: build | configure | prepare-run | update | start | stop | shell | fingerprint | endpoint | run | data-gate | sandbox-marker
#
# The runtime is selected by COMPUTEMCP_CONTAINER_RUNTIME (apptainer|docker|podman).
# Every path, name and resource comes from the COMPUTEMCP_* environment that
# the gateway injects; nothing is tied to a specific site.  This file is the
# only place that knows how to build/configure/start a container.  The Slurm
# batch job calls it with "start" on the compute node; the provisioning helper
# calls it with "build"/"configure" on the login node.
#
# COMPUTEMCP_IMAGE is normalized once at startup: repeated ``docker://``
# prefixes are collapsed to one, and for Apptainer a bare registry reference
# (``nvcr.io/...``) is accepted and prefixed with ``docker://``.  Other schemes
# and local paths are left untouched.
set -euo pipefail
umask 077

# The calling job/provisioner retains its locks. Runtime monitors such as
# conmon outlive this helper and must not inherit job (8) or provision (9) locks.
exec 8>&- 9>&-

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
SUDO_SHIM_TEMPLATE="$SCRIPT_DIR/computemcp-sudo.sh"

# Keep bash/mkdir/apptainer/python3 resolvable even when a restrictive
# scheduler export leaves a minimal PATH; fixed system dirs are appended only
# when missing.  HOME stays caller-owned so explicit no-HOME callers fail with
# their documented absolute-path requirement instead of guessing a directory.
for _SYSTEM_DIR in /usr/local/bin /usr/bin /bin; do
    case ":${PATH:-}:" in
        *":$_SYSTEM_DIR:"*) ;;
        *) PATH="${PATH:+$PATH:}$_SYSTEM_DIR" ;;
    esac
done
export PATH

ACTION="${1:-start}"

case "$ACTION" in
    build|configure|prepare-run|update|start|stop|shell|fingerprint|endpoint|run|data-gate|sandbox-marker) ;;
    *)
        echo "Usage: bash $0 [build|configure|prepare-run|update|start|stop|shell|fingerprint|endpoint|run|data-gate|sandbox-marker]" >&2
        exit 2
        ;;
esac

# Data-directory activation gate.  Invoked by computemcp-job.sh before any
# compute-node build, container start or user command when the per-job mount
# plan exists.  This fixed internal action takes exactly six arguments and runs
# only embedded Python; it must be dispatched before any runtime prerequisite
# or environment-driven runtime action.
if [ "$ACTION" = data-gate ]; then
    shift || true
    if [ "$#" -ne 6 ]; then
        echo "Usage: bash $0 data-gate STATE PLAN JOB_ID GENERATION TARGET TIMEOUT" >&2
        exit 2
    fi
    python3 - "$1" "$2" "$3" "$4" "$5" "$6" <<'PYDATAACTIVATE'
import hashlib
import json
import math
import os
import re
import secrets
import stat
import sys
import time
import unicodedata

state, plan_path, job_id, generation_text, target, timeout_text = sys.argv[1:7]

MAX_PLAN_BYTES = 65536
MAX_DECISION_BYTES = 65536
MAX_MOUNTS = 32
PATH_MAX_BYTES = 1024
DATA_ID_RE = re.compile(r"^data_[A-Za-z0-9_-]{16,64}\Z")
GRANT_ID_RE = re.compile(r"^dgrant_[A-Za-z0-9_-]{16,64}\Z")
DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}\Z")
JOB_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
TARGET_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
MOUNT_KEYS = frozenset(
    {
        "handle",
        "grant_id",
        "native_path",
        "mount_path",
        "access",
        "resource_revision",
        "grant_revision",
    }
)
PLAN_KEYS = frozenset({"plan_digest", "shared", "mounts", "handles", "audience"})
DECISION_KEYS = frozenset(
    {
        "job_id",
        "deployment_generation",
        "nonce",
        "plan_digest",
        "allowed",
        "reason_code",
        "issued_at",
        "expires_at",
    }
)


def die(code, message):
    sys.stderr.write("data activation gate failed [%s]: %s\n" % (code, message))
    raise SystemExit(2)


def has_control(value):
    for ch in value:
        if ord(ch) < 0x20 or ord(ch) == 0x7F:
            return True
        if unicodedata.category(ch) == "Cc":
            return True
    return False


def normalize_path(value, what):
    if not isinstance(value, str) or not value:
        die("data_source_invalid", "%s must be a non-empty string" % what)
    if value[0] == "-" or value[0].isspace():
        die("data_source_invalid", "%s must not start with whitespace or an option marker" % what)
    if has_control(value):
        die("data_source_invalid", "%s contains control characters" % what)
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError:
        die("data_source_invalid", "%s is not valid UTF-8" % what)
    if len(encoded) > PATH_MAX_BYTES:
        die("data_source_invalid", "%s is too long" % what)
    if not value.startswith("/"):
        die("data_source_invalid", "%s must be absolute" % what)
    if "//" in value:
        die("data_source_invalid", "%s contains duplicate separators" % what)
    if "," in value or ":" in value:
        die("data_source_invalid", "%s contains bind delimiter characters" % what)
    if value == "/":
        die("data_source_invalid", "%s must not be the root path" % what)
    if value.endswith("/"):
        value = value[:-1]
    if "//" in value:
        die("data_source_invalid", "%s contains duplicate separators" % what)
    for component in value[1:].split("/"):
        if component in ("", ".", ".."):
            die("data_source_invalid", "%s contains an invalid component" % what)
    return value


def contains_path(base, path):
    if base == "/":
        return path.startswith("/") and path != "/"
    return path == base or path.startswith(base + "/")


def paths_overlap(first, second):
    if first == second:
        return True
    return contains_path(first, second) or contains_path(second, first)


def reject_duplicate_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def reject_constant(value):
    raise ValueError("non-finite JSON number")


def load_json_bytes(raw):
    try:
        text = raw.decode("utf-8")
        return json.loads(
            text,
            object_pairs_hook=reject_duplicate_keys,
            parse_constant=reject_constant,
        )
    except (UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
        die("data_source_invalid", "invalid JSON document: %s" % exc)


def read_regular_bounded(path, limit, missing_code, missing_message, invalid_code, label):
    try:
        lst = os.lstat(path)
    except FileNotFoundError:
        die(missing_code, missing_message)
    except OSError as exc:
        die(invalid_code, "%s is inaccessible: %s" % (label, exc))
    if stat.S_ISLNK(lst.st_mode) or not stat.S_ISREG(lst.st_mode):
        die(invalid_code, "%s is not a regular file" % label)
    if lst.st_size > limit:
        die(invalid_code, "%s is too large" % label)
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        die(missing_code, missing_message)
    except OSError as exc:
        die(invalid_code, "%s cannot be opened safely: %s" % (label, exc))
    try:
        fst = os.fstat(fd)
        if not stat.S_ISREG(fst.st_mode) or fst.st_size > limit:
            die(invalid_code, "%s is not a bounded regular file" % label)
        chunks = []
        total = 0
        while True:
            chunk = os.read(fd, min(8192, limit + 1 - total))
            if not chunk:
                break
            total += len(chunk)
            if total > limit:
                die(invalid_code, "%s is too large" % label)
            chunks.append(chunk)
        return b"".join(chunks), fst
    finally:
        os.close(fd)


def decode_mountinfo_field(value):
    def repl(match):
        return chr(int(match.group(1), 8))

    return re.sub(r"\\([0-7]{3})", repl, value)


def nested_mountpoints(source):
    try:
        with open("/proc/self/mountinfo", "r", encoding="utf-8", errors="replace") as stream:
            lines = stream.read(4 * 1024 * 1024).splitlines()
    except OSError as exc:
        die("data_source_unavailable", "cannot read /proc/self/mountinfo: %s" % exc)
    found = []
    for line in lines:
        fields = line.split()
        if len(fields) < 5:
            continue
        mount_point = os.path.normpath(decode_mountinfo_field(fields[4]))
        if mount_point == source:
            continue
        if contains_path(source, mount_point):
            found.append(mount_point)
    return found


def validate_source(source, access):
    try:
        lst = os.lstat(source)
    except FileNotFoundError:
        die("data_source_missing", "source directory is missing: %s" % source)
    except OSError as exc:
        die("data_source_unavailable", "source directory is inaccessible: %s (%s)" % (source, exc))
    if stat.S_ISLNK(lst.st_mode):
        die("data_source_changed", "source root must not be a symlink: %s" % source)
    if not stat.S_ISDIR(lst.st_mode):
        die("data_source_not_directory", "source is not a directory: %s" % source)
    try:
        real = os.path.realpath(source)
    except OSError as exc:
        die("data_source_changed", "source canonical path cannot be resolved: %s" % source)
    if real != source:
        die("data_source_changed", "source is not canonical: %s" % source)
    if not os.access(source, os.R_OK | os.X_OK):
        die("data_source_unavailable", "source directory is not readable and searchable: %s" % source)
    if access == "rw" and not os.access(source, os.W_OK | os.X_OK):
        die("data_source_unavailable", "source directory is not writable and searchable for rw access: %s" % source)
    # Intermediate ancestors may be owned by other users, use permissive
    # modes or contain symlinks; on shared HPC storage path replacement risk is
    # accepted.  Only the final canonical source root is validated here.
    nested = nested_mountpoints(source)
    if nested:
        die("data_source_unavailable", "source contains a nested mountpoint: %s" % nested[0])


def validate_plan(plan):
    if not isinstance(plan, dict):
        die("data_source_invalid", "data plan must be a JSON object")
    if set(plan) != PLAN_KEYS:
        die("data_source_invalid", "data plan has unexpected or missing fields")
    plan_digest = plan["plan_digest"]
    if not isinstance(plan_digest, str) or not DIGEST_RE.fullmatch(plan_digest):
        die("data_source_invalid", "plan_digest must be a sha256 digest")
    shared = plan["shared"]
    if not isinstance(shared, bool):
        die("data_source_invalid", "shared must be a boolean")
    mounts = plan["mounts"]
    if not isinstance(mounts, list) or not (1 <= len(mounts) <= MAX_MOUNTS):
        die("data_source_invalid", "plan mounts must contain 1..32 entries")
    normalized = []
    for index, mount in enumerate(mounts):
        if not isinstance(mount, dict) or set(mount) != MOUNT_KEYS:
            die("data_source_invalid", "mount %d has unexpected or missing fields" % index)
        handle = mount["handle"]
        grant_id = mount["grant_id"]
        if not isinstance(handle, str) or not DATA_ID_RE.fullmatch(handle):
            die("data_source_invalid", "mount %d has an invalid handle" % index)
        if not isinstance(grant_id, str) or not GRANT_ID_RE.fullmatch(grant_id):
            die("data_source_invalid", "mount %d has an invalid grant_id" % index)
        access = mount["access"]
        if access not in ("ro", "rw"):
            die("data_source_invalid", "mount %d has an invalid access mode" % index)
        native = normalize_path(mount["native_path"], "native_path")
        destination = normalize_path(mount["mount_path"], "mount_path")
        resource_revision = mount["resource_revision"]
        grant_revision = mount["grant_revision"]
        for label, value in (
            ("resource_revision", resource_revision),
            ("grant_revision", grant_revision),
        ):
            if (
                isinstance(value, bool)
                or not isinstance(value, int)
                or value < 1
                or value > 2**63 - 1
            ):
                die("data_source_invalid", "mount %d has an invalid %s" % (index, label))
        normalized.append(
            {
                "handle": handle,
                "grant_id": grant_id,
                "native_path": native,
                "mount_path": destination,
                "access": access,
                "resource_revision": resource_revision,
                "grant_revision": grant_revision,
            }
        )
    handles = [item["handle"] for item in normalized]
    if handles != sorted(handles) or len(set(handles)) != len(handles):
        die("data_source_invalid", "plan handles must be sorted and unique")
    declared = plan["handles"]
    if (
        not isinstance(declared, list)
        or any(not isinstance(item, str) for item in declared)
        or declared != handles
    ):
        die("data_source_invalid", "plan handles do not match mounts")
    audience = plan["audience"]
    if (
        not isinstance(audience, list)
        or any(
            not isinstance(item, str) or not item or len(item) > 256
            for item in audience
        )
        or audience != sorted(audience)
        or len(set(audience)) != len(audience)
    ):
        die("data_source_invalid", "plan audience must be sorted and unique")
    if not shared and audience:
        die("data_source_invalid", "private plan must not carry an audience")
    mount_payloads = []
    for item in normalized:
        if shared:
            mount_payloads.append(
                {
                    "handle": item["handle"],
                    "native_path": item["native_path"],
                    "mount_path": item["mount_path"],
                    "access": item["access"],
                    "resource_revision": item["resource_revision"],
                }
            )
        else:
            mount_payloads.append(item)
    payload = {
        "handles": handles,
        "mounts": mount_payloads,
        "shared": shared,
        "audience": audience,
    }
    expected = "sha256:" + hashlib.sha256(
        json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("utf-8")
    ).hexdigest()
    if plan_digest != expected:
        die("data_source_invalid", "plan_digest does not match the plan contents")
    for i, first in enumerate(normalized):
        for second in normalized[i + 1:]:
            if paths_overlap(first["mount_path"], second["mount_path"]):
                die("mount_path_conflict", "selected mount destinations overlap")
            if (
                paths_overlap(first["native_path"], second["native_path"])
                and first["access"] != second["access"]
            ):
                die("mount_path_conflict", "overlapping sources use contradictory access modes")
    return plan_digest, shared, handles, normalized


def atomic_write(path, payload):
    tmp = "%s.tmp.%d.%s" % (path, os.getpid(), secrets.token_hex(4))
    fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    try:
        os.fchmod(fd, 0o600)
        data = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("utf-8") + b"\n"
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("short write")
            view = view[written:]
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, path)


if not isinstance(job_id, str) or not JOB_ID_RE.fullmatch(job_id):
    die("data_activation_invalid", "COMPUTEMCP_JOB_ID is missing or invalid for a data-enabled job")
if not isinstance(target, str) or not TARGET_RE.fullmatch(target):
    die("data_activation_invalid", "COMPUTEMCP_SYSTEM is missing or invalid for a data-enabled job")
if not re.fullmatch(r"[0-9]{1,18}", generation_text or ""):
    die("data_activation_invalid", "COMPUTEMCP_DEPLOYMENT_GENERATION must be a non-negative integer")
deployment_generation = int(generation_text)
if not re.fullmatch(r"[0-9]{1,4}", timeout_text or ""):
    die("data_activation_invalid", "COMPUTEMCP_DATA_ACTIVATION_TIMEOUT must be an integer")
timeout = int(timeout_text)
if timeout < 1 or timeout > 3600:
    die("data_activation_invalid", "COMPUTEMCP_DATA_ACTIVATION_TIMEOUT must be between 1 and 3600")
storage_root = os.environ.get("COMPUTEMCP_STORAGE_ROOT", "")
system_env = os.environ.get("COMPUTEMCP_SYSTEM", "")
if not isinstance(storage_root, str) or not storage_root:
    die("data_activation_invalid", "COMPUTEMCP_STORAGE_ROOT is required for data-gate")
storage_root = normalize_path(storage_root, "storage root")
if not isinstance(system_env, str) or system_env != target:
    die("data_activation_invalid", "COMPUTEMCP_SYSTEM does not match the data-gate target")
if not isinstance(state, str) or not state:
    die("data_activation_invalid", "data-gate state directory is invalid")
state = normalize_path(state, "state directory")
expected_state = "%s/%s/state/jobs/%s" % (storage_root, target, job_id)
if state != expected_state:
    die("data_activation_invalid", "data-gate state directory is outside the managed job state path")
try:
    state_stat = os.lstat(state)
except OSError as exc:
    die("data_activation_invalid", "data-gate state directory is inaccessible: %s" % exc)
if stat.S_ISLNK(state_stat.st_mode) or not stat.S_ISDIR(state_stat.st_mode):
    die("data_activation_invalid", "data-gate state directory is not a real directory")
if state_stat.st_uid != os.getuid() or (state_stat.st_mode & 0o022):
    die("data_activation_invalid", "data-gate state directory has unsafe ownership or permissions")
if not isinstance(plan_path, str) or not plan_path:
    die("data_source_invalid", "data plan path is invalid")
plan_path = normalize_path(plan_path, "data plan path")
if plan_path != os.path.join(state, "data-plan.json"):
    die("data_source_invalid", "data plan path is outside the managed job state directory")

raw_plan, _plan_stat = read_regular_bounded(
    plan_path,
    MAX_PLAN_BYTES,
    "data_source_missing",
    "data plan file is missing",
    "data_source_invalid",
    "data plan",
)
plan = load_json_bytes(raw_plan)
plan_digest, shared, handles, mounts = validate_plan(plan)
# Publish the bounded activation request before validating source directories:
# the gateway may auto-create a missing granted rw source in response to the
# request.  All sources are re-validated after the one-use decision and before
# any mount or user command runs.

decision_path = os.path.join(state, "data-activation-decision.json")
lease_path = os.path.join(state, "data-activation-consumed.json")
for stale_path in (decision_path, lease_path):
    try:
        os.unlink(stale_path)
    except FileNotFoundError:
        pass
    except OSError as exc:
        die("data_activation_invalid", "cannot clear stale activation state: %s" % exc)

request = {
    "job_id": job_id,
    "deployment_generation": deployment_generation,
    "nonce": secrets.token_hex(16),
    "plan_digest": plan_digest,
    "target": target,
    "shared": shared,
    "handles": handles,
    "requested_at": time.time(),
}
request_path = os.path.join(state, "data-activation-request.json")
try:
    atomic_write(request_path, request)
except OSError as exc:
    die("data_activation_invalid", "cannot publish activation request: %s" % exc)

deadline = time.monotonic() + timeout
while True:
    if os.path.lexists(decision_path):
        try:
            lst = os.lstat(decision_path)
        except FileNotFoundError:
            lst = None
        if lst is not None:
            if stat.S_ISLNK(lst.st_mode) or not stat.S_ISREG(lst.st_mode):
                die("data_activation_mismatch", "activation decision is not a regular file")
            raw_decision, fst = read_regular_bounded(
                decision_path,
                MAX_DECISION_BYTES,
                "data_activation_mismatch",
                "activation decision disappeared",
                "data_activation_mismatch",
                "activation decision",
            )
            decision = load_json_bytes(raw_decision)
            if not isinstance(decision, dict):
                die("data_activation_mismatch", "activation decision must be a JSON object")
            if set(decision) - DECISION_KEYS or not (
                DECISION_KEYS - {"reason_code"}
            ) <= set(decision):
                die("data_activation_mismatch", "activation decision has unexpected or missing fields")
            reason_code = decision.get("reason_code")
            if (
                not isinstance(decision.get("job_id"), str)
                or not isinstance(decision.get("deployment_generation"), int)
                or isinstance(decision.get("deployment_generation"), bool)
                or decision["deployment_generation"] < 0
                or not isinstance(decision.get("nonce"), str)
                or not 1 <= len(decision["nonce"]) <= 256
                or not isinstance(decision.get("plan_digest"), str)
                or not DIGEST_RE.fullmatch(decision["plan_digest"])
                or not isinstance(decision.get("allowed"), bool)
                or (
                    reason_code is not None
                    and (
                        not isinstance(reason_code, str)
                        or not 1 <= len(reason_code) <= 128
                        or has_control(reason_code)
                    )
                )
                or isinstance(decision.get("issued_at"), bool)
                or not isinstance(decision.get("issued_at"), (int, float))
                or not math.isfinite(decision["issued_at"])
                or isinstance(decision.get("expires_at"), bool)
                or not isinstance(decision.get("expires_at"), (int, float))
                or not math.isfinite(decision["expires_at"])
            ):
                die("data_activation_mismatch", "activation decision is malformed")
            if decision["expires_at"] < decision["issued_at"]:
                die("data_activation_mismatch", "activation decision expiry precedes issuance")
            if decision["allowed"] and reason_code is not None:
                die("data_activation_mismatch", "allowed activation decision carries a reason code")
            if decision["job_id"] != job_id:
                die("data_activation_mismatch", "activation decision job id does not match")
            if decision["deployment_generation"] != deployment_generation:
                die("data_activation_mismatch", "activation decision deployment generation does not match")
            if decision["nonce"] != request["nonce"]:
                die("data_activation_mismatch", "activation decision nonce does not match")
            if decision["plan_digest"] != plan_digest:
                die("data_activation_mismatch", "activation decision plan digest does not match")
            if not decision["allowed"]:
                # Preserve specific source-gate diagnostics (code and path)
                # that pre-request validation reported before the activation
                # ordering change; authorization denials on valid sources keep
                # the generic data_activation_denied wrapper.
                for mount in mounts:
                    validate_source(mount["native_path"], mount["access"])
                die(
                    "data_activation_denied",
                    "activation denied: %s" % (reason_code or "denied"),
                )
            if decision["expires_at"] < time.time():
                die("data_activation_expired", "activation decision has expired")
            consumed = "%s.consumed.%d.%s" % (
                decision_path,
                os.getpid(),
                secrets.token_hex(4),
            )
            try:
                os.rename(decision_path, consumed)
            except FileNotFoundError:
                die("data_activation_mismatch", "activation decision disappeared before consumption")
            except OSError as exc:
                die("data_activation_mismatch", "cannot consume activation decision: %s" % exc)
            try:
                cst = os.lstat(consumed)
            except OSError as exc:
                die("data_activation_mismatch", "cannot verify consumed activation decision: %s" % exc)
            if (cst.st_dev, cst.st_ino) != (fst.st_dev, fst.st_ino):
                try:
                    os.unlink(consumed)
                except OSError:
                    pass
                die("data_activation_mismatch", "activation decision was replaced during validation")
            lease_path = os.path.join(state, "data-activation-consumed.json")
            lease = {
                "version": 1,
                "job_id": job_id,
                "deployment_generation": deployment_generation,
                "plan_digest": plan_digest,
                "issued_at": decision["issued_at"],
                "expires_at": decision["expires_at"],
                "consumed_at": time.time(),
            }
            try:
                atomic_write(lease_path, lease)
            except OSError as exc:
                try:
                    os.unlink(consumed)
                except OSError:
                    pass
                die("data_activation_invalid", "cannot persist consumed activation lease: %s" % exc)
            try:
                os.unlink(consumed)
            except OSError as exc:
                die("data_activation_mismatch", "cannot finalize consumed activation decision: %s" % exc)
            break
    now = time.monotonic()
    if now >= deadline:
        die("data_activation_timeout", "timed out waiting for activation decision")
    time.sleep(min(0.2, max(0.01, deadline - now)))

for mount in mounts:
    validate_source(mount["native_path"], mount["access"])
PYDATAACTIVATE
    exit $?
fi

# --- Configuration from the gateway environment ---------------------------
SYSTEM="${COMPUTEMCP_SYSTEM:-computemcp}"
# Compute nodes may run the job step with HOME stripped (``--export=NONE`` or a
# custom export policy), so never reference a bare $HOME under ``set -u``.  The
# normal compute-node case carries an absolute COMPUTEMCP_STORAGE_ROOT from the
# per-job settings file and is used verbatim.  A literal $HOME/~ prefix from the
# login node is expanded only when HOME is present; with neither an absolute
# storage root nor HOME the script fails with a clear message, not an
# unbound-variable crash.
# $HOME without symlinked components: the deployment paths refuse symlinks,
# and many sites reach home directories through one (/home -> /data/home).
physical_home() {
    (cd -P -- "${HOME:-}" 2>/dev/null && pwd -P) || printf '%s\n' "${HOME:-}"
}

STORAGE_ROOT="${COMPUTEMCP_STORAGE_ROOT:-}"
if [[ "$STORAGE_ROOT" =~ ^\$HOME(/|$) ]]; then
    [ -n "${HOME:-}" ] || {
        echo 'COMPUTEMCP_STORAGE_ROOT starts with $HOME but HOME is unset on this node.' >&2
        exit 2
    }
    STORAGE_ROOT="$(physical_home)${STORAGE_ROOT#\$HOME}"
elif [[ "$STORAGE_ROOT" =~ ^~(/|$) ]]; then
    [ -n "${HOME:-}" ] || {
        echo 'COMPUTEMCP_STORAGE_ROOT starts with ~ but HOME is unset on this node.' >&2
        exit 2
    }
    STORAGE_ROOT="$(physical_home)${STORAGE_ROOT#\~}"
fi
if [ -z "$STORAGE_ROOT" ]; then
    if [ -n "${HOME:-}" ]; then
        STORAGE_ROOT="$(physical_home)/.local/share/computemcp"
    else
        echo 'Neither COMPUTEMCP_STORAGE_ROOT nor HOME is set on this node; provide an absolute COMPUTEMCP_STORAGE_ROOT.' >&2
        exit 2
    fi
fi
if [ -n "${COMPUTEMCP_HOME_BASE:-}" ]; then
    if [[ "$COMPUTEMCP_HOME_BASE" =~ ^\$HOME(/|$) ]]; then
        [ -n "${HOME:-}" ] || {
            echo 'COMPUTEMCP_HOME_BASE starts with $HOME but HOME is unset on this node.' >&2
            exit 2
        }
        COMPUTEMCP_HOME_BASE="$(physical_home)${COMPUTEMCP_HOME_BASE#\$HOME}"
    elif [[ "$COMPUTEMCP_HOME_BASE" =~ ^~(/|$) ]]; then
        [ -n "${HOME:-}" ] || {
            echo 'COMPUTEMCP_HOME_BASE starts with ~ but HOME is unset on this node.' >&2
            exit 2
        }
        COMPUTEMCP_HOME_BASE="$(physical_home)${COMPUTEMCP_HOME_BASE#\~}"
    fi
fi
SYSTEM_DIR="$STORAGE_ROOT/$SYSTEM"
SANDBOX="${COMPUTEMCP_SANDBOX_DIR:-$SYSTEM_DIR/sandbox}"
HOST_HOME="${COMPUTEMCP_HOST_HOME:-$SYSTEM_DIR/home}"
if [[ "$HOST_HOME" =~ ^\$HOME(/|$) ]]; then
    [ -n "${HOME:-}" ] || {
        echo 'COMPUTEMCP_HOST_HOME starts with $HOME but HOME is unset on this node.' >&2
        exit 2
    }
    HOST_HOME="$(physical_home)${HOST_HOME#\$HOME}"
elif [[ "$HOST_HOME" =~ ^~(/|$) ]]; then
    [ -n "${HOME:-}" ] || {
        echo 'COMPUTEMCP_HOST_HOME starts with ~ but HOME is unset on this node.' >&2
        exit 2
    }
    HOST_HOME="$(physical_home)${HOST_HOME#\~}"
fi
# A per-job caller (the Slurm batch job) passes its own state directory so the
# container's endpoint/port/runtime files never collide with a co-located job.
# Direct/legacy callers keep the target-level state directory.
STATE="${COMPUTEMCP_STATE_DIR:-$SYSTEM_DIR/state}"

# Runtime name.  Docker is daemon-global and Apptainer instances are per-host,
# so the target name alone collides for two users on the same node.  The remote
# numeric uid is the only discriminator available on the remote host and is
# stable across login and compute nodes; include it.  COMPUTEMCP_CONTAINER_NAME
# is an optional operator/test override and is validated exactly like the
# derived value.
REMOTE_UID="$(id -u 2>/dev/null || true)"
JOB_ID="${COMPUTEMCP_JOB_ID:-default}"
if ! { [[ "$JOB_ID" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] &&
       [ "$JOB_ID" != . ] && [ "$JOB_ID" != .. ]; }; then
    echo "Invalid job id: $JOB_ID" >&2
    exit 2
fi
# Keep this derivation identical to computemcp-provision.sh.
deployment_key_suffix() {
    if [ -n "${COMPUTEMCP_DEPLOYMENT_ID:-}" ]; then
        python3 -c 'import hashlib, sys
print("-" + hashlib.sha256(sys.argv[1].encode("utf-8")).hexdigest()[:12])' "$COMPUTEMCP_DEPLOYMENT_ID"
    fi
}
if [ -n "${COMPUTEMCP_CONTAINER_NAME:-}" ]; then
    NAME="$COMPUTEMCP_CONTAINER_NAME"
elif [ -n "$REMOTE_UID" ]; then
    NAME="computemcp-$REMOTE_UID-$SYSTEM$(deployment_key_suffix)"
    [ "$JOB_ID" = default ] || NAME="$NAME-$JOB_ID"
else
    NAME="computemcp-$SYSTEM$(deployment_key_suffix)"
    [ "$JOB_ID" = default ] || NAME="$NAME-$JOB_ID"
fi
if ! { [[ "$NAME" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]*$ ]] && [ "$NAME" != . ] && [ "$NAME" != .. ]; }; then
    echo "Invalid container name: $NAME" >&2
    exit 2
fi

RUNTIME="${COMPUTEMCP_CONTAINER_RUNTIME:-}"
IMAGE="${COMPUTEMCP_IMAGE:-}"
GPU_VENDORS="${COMPUTEMCP_GPU_VENDORS:-}"

# Canonicalize COMPUTEMCP_IMAGE.  A doubled ``docker://`` prefix is a common
# typo (e.g. retyped on top of the wizard default); apptainer would then treat
# ``docker://`` as the source transport host and fail with "lookup docker: no
# such host".  Collapse any run of ``docker://`` prefixes to exactly one, and
# for Apptainer accept a bare registry reference (contains a ``/`` but no
# scheme and not a local path) by prefixing it.  Anything with another scheme
# (``oras://``, ``shub://``, ``library://``, ``file://``) or a local path
# (leading ``/`` or ``./``) is left for Apptainer/Docker to handle unchanged.
normalize_image() {
    local VALUE="$1"
    while [[ "$VALUE" == docker://docker://* ]]; do
        VALUE="${VALUE#docker://}"
    done
    if [ "$RUNTIME" = apptainer ]; then
        if [[ "$VALUE" != docker://* ]] && [[ "$VALUE" != *://* ]] &&
            [[ "$VALUE" == */* ]] && [[ "$VALUE" != /* ]] && [[ "$VALUE" != .* ]]; then
            VALUE="docker://$VALUE"
        fi
    fi
    printf '%s' "$VALUE"
}
IMAGE="$(normalize_image "$IMAGE")"
CONTAINER_PORT="${COMPUTEMCP_CONTAINER_PORT:-2222}"
SSH_WAIT_SECONDS="${COMPUTEMCP_SSH_WAIT_SECONDS:-120}"

# Root mode.  ``fakeroot`` is the persistent writable per-target sandbox;
# ``clean`` is an operator-prepared immutable SIF whose digest is recorded and
# which gets its own writable runtime directories per job.
# The sandbox runtime contract marker prevents old writable copies or templates
# with a global libfakeroot login/start wrapper from being reused silently.
SANDBOX_RUNTIME_CONTRACT="2"
ROOT_MODE="${COMPUTEMCP_ROOT_MODE:-fakeroot}"
case "$ROOT_MODE" in
    fakeroot|clean) ;;
    *)
        echo "Invalid COMPUTEMCP_ROOT_MODE: $ROOT_MODE (expected fakeroot or clean)." >&2
        exit 2
        ;;
esac
CLEAN_IMAGE="${COMPUTEMCP_CLEAN_IMAGE:-}"
CLEAN_SOURCE="${COMPUTEMCP_CLEAN_SOURCE:-}"
DERIVED_SOURCE_REVISION="${COMPUTEMCP_DERIVED_SOURCE_REVISION:-}"
if [ "$ROOT_MODE" = clean ]; then
    if [ "$RUNTIME" = docker ] || [ "$RUNTIME" = podman ]; then
        echo 'clean root mode requires Apptainer (an immutable SIF), not Docker or Podman.' >&2
        exit 2
    fi
fi

# Docker-only defaults.  The gateway never needs to know these.
SSH_USER="${COMPUTEMCP_SSH_USER:-ubuntu}"
if ! { [[ "$SSH_USER" =~ ^[a-z_][a-z0-9_-]*$ ]] && [ "$SSH_USER" != root ]; }; then
    echo "Invalid COMPUTEMCP_SSH_USER: $SSH_USER" >&2
    exit 2
fi
DOCKER_IMAGE="${NAME,,}:latest"
DOCKER_RESTART="unless-stopped"
# Podman 4.9 hangs in every command while a container crashes in a loop.
[ "$RUNTIME" != podman ] || DOCKER_RESTART="on-failure:3"
BUILD_LOCATION="${COMPUTEMCP_BUILD_LOCATION:-login}"
case "$BUILD_LOCATION" in
    login|compute) ;;
    *)
        echo "Invalid COMPUTEMCP_BUILD_LOCATION: $BUILD_LOCATION (expected login or compute)." >&2
        exit 2
        ;;
esac

# --- Queue-local environment deployment identity (config v2) ----------------
V2_ENV=0
if [ -n "${COMPUTEMCP_ENVIRONMENT:-}${COMPUTEMCP_QUEUE:-}${COMPUTEMCP_DEPLOYMENT_ID:-}${COMPUTEMCP_RECIPE_BUILD_REVISION:-}${COMPUTEMCP_ENVIRONMENT_DIR:-}${COMPUTEMCP_IMAGE_DIR:-}" ]; then
    V2_ENV=1
fi
ENVIRONMENT="${COMPUTEMCP_ENVIRONMENT:-}"
QUEUE="${COMPUTEMCP_QUEUE:-}"
DEPLOYMENT_ID="${COMPUTEMCP_DEPLOYMENT_ID:-}"
RECIPE_BUILD_REVISION="${COMPUTEMCP_RECIPE_BUILD_REVISION:-}"
ENVIRONMENT_DIR="${COMPUTEMCP_ENVIRONMENT_DIR:-}"
IMAGE_DIR="${COMPUTEMCP_IMAGE_DIR:-}"
WRITABLE_SANDBOX="${COMPUTEMCP_WRITABLE_SANDBOX_DIR:-}"
IMAGE_DIGEST="${COMPUTEMCP_IMAGE_DIGEST:-}"
ARCHITECTURE="${COMPUTEMCP_ARCHITECTURE:-}"
BUILD_REVISION="${COMPUTEMCP_BUILD_REVISION:-}"
BUILD_SETUP_DIGEST="${COMPUTEMCP_BUILD_SETUP_DIGEST:-}"
BUILD_HELPER_REVISION="${COMPUTEMCP_BUILD_HELPER_REVISION:-}"
JOB_KIND="${COMPUTEMCP_JOB_KIND:-shared}"
CLIENT_ID="${COMPUTEMCP_CLIENT_ID:-}"
WORKSPACE_DIR="${COMPUTEMCP_WORKSPACE_DIR:-}"
WORKSPACE_MODE="${COMPUTEMCP_WORKSPACE_MODE:-rw}"
case "$CLEAN_SOURCE" in
    ""|operator|derived) ;;
    *)
        echo "Invalid COMPUTEMCP_CLEAN_SOURCE: $CLEAN_SOURCE (expected operator or derived)." >&2
        exit 2
        ;;
esac
if [ "$ROOT_MODE" = clean ]; then
    if [ "$V2_ENV" = 0 ]; then
        if [ "$CLEAN_SOURCE" = derived ] || [ -n "$DERIVED_SOURCE_REVISION" ]; then
            echo 'derived clean root mode requires a queue environment.' >&2
            exit 2
        fi
        if [ -z "$CLEAN_SOURCE" ]; then
            CLEAN_SOURCE=operator
        fi
        [ -n "$CLEAN_IMAGE" ] || {
            echo 'COMPUTEMCP_CLEAN_IMAGE is required for clean root mode.' >&2
            exit 2
        }
        if ! [[ "$IMAGE_DIGEST" =~ ^sha256:[0-9a-f]{64}$ ]]; then
            echo 'operator clean root mode requires COMPUTEMCP_IMAGE_DIGEST (sha256:<64 hex>).' >&2
            exit 2
        fi
    else
        if [ -z "$CLEAN_SOURCE" ]; then
            if [ -n "$CLEAN_IMAGE" ] || [ -n "$IMAGE_DIGEST" ]; then
                CLEAN_SOURCE=operator
            elif [ -n "$DERIVED_SOURCE_REVISION" ]; then
                CLEAN_SOURCE=derived
            else
                echo 'COMPUTEMCP_CLEAN_IMAGE is required for clean root mode.' >&2
                exit 2
            fi
        fi
        if [ "$CLEAN_SOURCE" = derived ]; then
            if [ -n "$CLEAN_IMAGE" ] || [ -n "$IMAGE_DIGEST" ]; then
                echo 'derived clean root mode must not set COMPUTEMCP_CLEAN_IMAGE or COMPUTEMCP_IMAGE_DIGEST.' >&2
                exit 2
            fi
            if ! [[ "$DERIVED_SOURCE_REVISION" =~ ^sha256:[0-9a-f]{8,128}$ ]]; then
                echo 'derived clean root mode requires a valid COMPUTEMCP_DERIVED_SOURCE_REVISION.' >&2
                exit 2
            fi
        else
            [ -n "$CLEAN_IMAGE" ] || {
                echo 'COMPUTEMCP_CLEAN_IMAGE is required for clean root mode.' >&2
                exit 2
            }
            if ! [[ "$IMAGE_DIGEST" =~ ^sha256:[0-9a-f]{64}$ ]]; then
                echo 'operator clean root mode requires COMPUTEMCP_IMAGE_DIGEST (sha256:<64 hex>).' >&2
                exit 2
            fi
            if [ -n "$DERIVED_SOURCE_REVISION" ]; then
                echo 'COMPUTEMCP_DERIVED_SOURCE_REVISION requires COMPUTEMCP_CLEAN_SOURCE=derived.' >&2
                exit 2
            fi
        fi
    fi
elif [ -n "$CLEAN_SOURCE" ] || [ -n "$DERIVED_SOURCE_REVISION" ]; then
    echo 'clean source settings require root mode clean.' >&2
    exit 2
fi
DATA_START_BIND=()
DATA_DOCKER_MOUNT=()
DATA_MOUNT_PATHS=()
DATA_MOUNT_SOURCES=()
DATA_MOUNT_ACCESS=()
DATA_MOUNT_EXPECTED_DEVID=()
DATA_MOUNT_ESCAPED=()
VERIFY_RECORDS=()
DATA_VERIFY_SH=""
RUN_MODE="${COMPUTEMCP_RUN_MODE:-}"
LOCK_WAIT_SECONDS="${COMPUTEMCP_LOCK_WAIT_SECONDS:-10}"
# Prepared-sandbox reader: reuse the existing persistent Apptainer fakeroot
# sandbox read-only with a per-job --writable-tmpfs overlay.  Opt-in per job;
# absent/0 takes no new start branch and keeps the plan digest unchanged.
PREPARED_SANDBOX="${COMPUTEMCP_PREPARED_SANDBOX:-0}"
case "$PREPARED_SANDBOX" in
    0|1) ;;
    *)
        echo "Invalid COMPUTEMCP_PREPARED_SANDBOX: $PREPARED_SANDBOX (expected 0 or 1)." >&2
        exit 2
        ;;
esac
if [ "$PREPARED_SANDBOX" = 1 ] && { [ "$RUNTIME" != apptainer ] || [ "$ROOT_MODE" != fakeroot ]; }; then
    echo 'prepared_sandbox requires Apptainer fakeroot root mode, not clean or Docker/Podman.' >&2
    exit 2
fi

# Configured limits of a Docker or Podman container: empty is not configured,
# 0 no limit.  The swap limit is the total of memory and swap.
CONTAINER_CPUS="${COMPUTEMCP_CONTAINER_CPUS:-}"
CONTAINER_MEMORY_MIB="${COMPUTEMCP_CONTAINER_MEMORY_MIB:-}"
CONTAINER_MEMORY_SWAP_MIB="${COMPUTEMCP_CONTAINER_MEMORY_SWAP_MIB:-}"
CONTAINER_SHM_SIZE_MIB="${COMPUTEMCP_CONTAINER_SHM_SIZE_MIB:-}"
CONTAINER_OOM_SCORE_ADJ="${COMPUTEMCP_CONTAINER_OOM_SCORE_ADJ:-}"
[[ "$CONTAINER_CPUS" =~ ^[0-9]*$ ]] || { echo "Invalid CPU limit: $CONTAINER_CPUS" >&2; exit 2; }
[[ "$CONTAINER_MEMORY_MIB" =~ ^[0-9]*$ ]] || { echo "Invalid memory limit: $CONTAINER_MEMORY_MIB" >&2; exit 2; }
[[ "$CONTAINER_MEMORY_SWAP_MIB" =~ ^[0-9]*$ ]] || { echo "Invalid memory and swap limit: $CONTAINER_MEMORY_SWAP_MIB" >&2; exit 2; }
[[ "$CONTAINER_SHM_SIZE_MIB" =~ ^[0-9]*$ ]] || { echo "Invalid /dev/shm size: $CONTAINER_SHM_SIZE_MIB" >&2; exit 2; }
[[ "$CONTAINER_OOM_SCORE_ADJ" =~ ^[0-9]*$ ]] || { echo "Invalid OOM score adjustment: $CONTAINER_OOM_SCORE_ADJ" >&2; exit 2; }

if ! { [[ "$SYSTEM" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] && [ "$SYSTEM" != . ] && [ "$SYSTEM" != .. ]; }; then
    echo "Invalid system name: $SYSTEM" >&2
    exit 2
fi
case "$RUNTIME" in
    apptainer|docker|podman) ;;
    "") echo 'COMPUTEMCP_CONTAINER_RUNTIME must be apptainer or docker or podman.' >&2; exit 2 ;;
    *) echo "Unsupported container runtime: $RUNTIME" >&2; exit 2 ;;
esac
# Without a queue environment only the home of a Podman container gets an
# SELinux label, so other mounts would not be accessible.
if [ "$RUNTIME" = podman ] && [ "$V2_ENV" != 1 ] && { [ "$ACTION" = run ] ||
    [ -n "$RUN_MODE$WORKSPACE_DIR${COMPUTEMCP_DATA_PLAN_FILE:-}" ]; }; then
    echo 'Podman runs headless jobs, job workspaces and data mounts only in a Slurm queue environment.' >&2
    exit 2
fi
EFFECTIVE_HOME_BASE="${COMPUTEMCP_HOME_BASE:-}"
if [ "$V2_ENV" = 1 ] && [ -z "${COMPUTEMCP_HOST_HOME:-}" ]; then
    # provision.sh exports the resolved per-job home into the settings file;
    # direct v2 invocations without it must not fall back to a home beneath
    # the storage root (the container mounts it read-write).  Mirror the
    # Python layout fallback: a sibling "<storage-root>-homes" base.
    if [ -n "${COMPUTEMCP_HOME_BASE:-}" ]; then
        _V2_HOME_BASE="$COMPUTEMCP_HOME_BASE"
    elif [ "$STORAGE_ROOT" = / ]; then
        echo "invalid queue environment layout: set COMPUTEMCP_HOME_BASE or a non-root storage root" >&2
        exit 2
    else
        _V2_HOME_BASE="${STORAGE_ROOT}-homes/$DEPLOYMENT_ID"
    fi
    EFFECTIVE_HOME_BASE="$_V2_HOME_BASE"
    case "$JOB_KIND" in
        shared) HOST_HOME="$_V2_HOME_BASE/shared" ;;
        private)
            if [ -n "$CLIENT_ID" ]; then
                HOST_HOME="$_V2_HOME_BASE/agents/$CLIENT_ID"
            fi
            ;;
    esac
    unset _V2_HOME_BASE
fi
if [ "$V2_ENV" = 1 ]; then
    python3 - "$SYSTEM" "$QUEUE" "$ENVIRONMENT" "$DEPLOYMENT_ID" \
        "$RECIPE_BUILD_REVISION" "$STORAGE_ROOT" "$ENVIRONMENT_DIR" \
        "$IMAGE_DIR" "$SANDBOX" "$WRITABLE_SANDBOX" "$ROOT_MODE" \
        "$SSH_USER" "$CLEAN_IMAGE" "$IMAGE_DIGEST" "$ARCHITECTURE" \
        "$JOB_KIND" "$CLIENT_ID" "$HOST_HOME" "$IMAGE" "$BUILD_LOCATION" \
        "$RUNTIME" "$STATE" "$EFFECTIVE_HOME_BASE" \
        "$CLEAN_SOURCE" "$DERIVED_SOURCE_REVISION" <<'PYLAYOUT'
import re
import sys


def fail(message):
    sys.stderr.write("invalid queue environment layout: %s\n" % message)
    raise SystemExit(2)


(
    system,
    queue,
    environment,
    deployment_id,
    revision,
    storage_root,
    environment_dir,
    image_dir,
    sandbox_dir,
    writable,
    root_mode,
    container_user,
    clean_image,
    image_digest,
    architecture,
    job_kind,
    client_id,
    host_home,
    image,
    build_location,
    runtime,
    state_dir,
    home_base,
    clean_source,
    derived_source_revision,
) = sys.argv[1:26]

COMPONENT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
PATH_RE = re.compile(r"^/[A-Za-z0-9._/@+=-]*\Z")
USER_RE = re.compile(r"^[a-z_][a-z0-9_-]*\Z")
ARCH_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,31}\Z")
REV_RE = re.compile(r"^sha256:[0-9a-f]{8,128}\Z")
DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}\Z")


def component(value, what):
    if value in (".", "..") or not COMPONENT.fullmatch(value):
        fail("invalid %s" % what)
    return value


def safe_path(value, what):
    if (
        not value
        or len(value) > 1024
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value)
        or not value.startswith("/")
        or not PATH_RE.fullmatch(value)
    ):
        fail("invalid %s" % what)
    if value == "/":
        return value
    if value.endswith("/") or "//" in value:
        fail("invalid %s" % what)
    if any(part in ("", ".", "..") for part in value.split("/")[1:]):
        fail("invalid %s" % what)
    return value


component(system, "target")
component(queue, "queue")
component(environment, "environment")
if deployment_id != "%s/queues/%s/environments/%s" % (
    system,
    queue,
    environment,
):
    fail("deployment id does not match target/queue/environment")
safe_path(storage_root, "storage root")
safe_path(environment_dir, "environment dir")
if environment_dir != "%s/%s" % (storage_root, deployment_id):
    fail("environment dir does not match the deployment id")
safe_path(image_dir, "image dir")
prefix = "%s/images/" % environment_dir
if not image_dir.startswith(prefix):
    fail("image dir is outside the environment")
generation = image_dir[len(prefix):]
if "/" in generation or generation in (".", "..") or not COMPONENT.fullmatch(generation):
    fail("invalid generation")
safe_path(sandbox_dir, "sandbox dir")
if sandbox_dir != "%s/sandbox" % image_dir:
    fail("sandbox template path mismatch")
safe_path(writable, "writable sandbox dir")
if job_kind == "private":
    component(client_id, "client id")
    expected_writable = "%s/writable/%s/agents/%s/sandbox" % (
        environment_dir,
        generation,
        client_id,
    )
elif job_kind == "shared":
    expected_writable = "%s/writable/%s/shared/sandbox" % (
        environment_dir,
        generation,
    )
else:
    fail("invalid job kind")
if writable != expected_writable:
    fail("writable sandbox path mismatch")
if not REV_RE.fullmatch(revision):
    fail("invalid recipe build revision")
if revision.split(":", 1)[-1] != generation:
    fail("recipe build revision does not match generation")
if root_mode not in ("fakeroot", "clean"):
    fail("invalid root mode")
if container_user == "root" or not USER_RE.fullmatch(container_user):
    fail("invalid container_user")
if architecture and not ARCH_RE.fullmatch(architecture):
    fail("invalid architecture")
if root_mode == "clean":
    if clean_source not in ("", "operator", "derived"):
        fail("invalid clean source")
    if not clean_source:
        if clean_image or image_digest:
            clean_source = "operator"
        elif derived_source_revision:
            clean_source = "derived"
    if clean_source == "derived":
        if clean_image or image_digest:
            fail("derived clean root mode must not set clean-image/image-digest")
        if not REV_RE.fullmatch(derived_source_revision):
            fail("derived clean root mode requires a valid derived-source-revision")
        if not COMPONENT.fullmatch(derived_source_revision.split(":", 1)[-1]):
            fail("invalid derived source revision")
    else:
        if not clean_image:
            fail("clean root mode requires clean-image")
        safe_path(clean_image, "clean image")
        if not DIGEST_RE.fullmatch(image_digest):
            fail("clean root mode requires a valid image-digest")
        if derived_source_revision:
            fail("derived-source-revision requires clean_source derived")
elif clean_image or image_digest:
    fail("clean-image/image-digest require root mode clean")
elif clean_source or derived_source_revision:
    fail("clean source settings require root mode clean")
elif not image:
    fail("fakeroot root mode requires an image")
safe_path(host_home, "home")


def contains(base, path):
    if base == "/":
        return path.startswith("/")
    return path == base or path.startswith(base + "/")


def overlaps(first, second):
    return contains(first, second) or contains(second, first)


# container.sh receives the already-resolved per-client/shared host home.
# Reject any ancestor/descendant overlap with the storage root, environment
# deployment, image or writable sandbox tree, state tree and default deploy
# tree: the container mounts the home read-write, so state/settings under any
# overlapping tree become writable.  The explicit COMPUTEMCP_STATE_DIR (not
# only the default state path) is validated against every protected path.
writable_path = "%s/writable/%s" % (environment_dir, generation)
default_state_dir = "%s/%s/state" % (storage_root, system)
deploy_dir = "%s/bundle" % storage_root
safe_path(state_dir, "state dir")
if home_base:
    safe_path(home_base, "home base")
home_protected = (
    ("storage-root", storage_root),
    ("environment", environment_dir),
    ("image", image_dir),
    ("writable", writable_path),
    ("state", state_dir),
    ("state-default", default_state_dir),
    ("deploy", deploy_dir),
)
for label, forbidden in home_protected:
    if overlaps(host_home, forbidden):
        fail(
            "home overlaps storage, environment, image or writable paths "
            "(%s)" % label
        )
if home_base:
    for label, forbidden in (
        ("storage-root", storage_root),
        ("deploy", deploy_dir),
        ("environment", environment_dir),
        ("image", image_dir),
        ("writable", writable_path),
        ("state", state_dir),
        ("state-default", default_state_dir),
    ):
        if overlaps(home_base, forbidden):
            fail("home base overlaps the %s path" % label)
for label, forbidden in (
    ("deploy", deploy_dir),
    ("environment", environment_dir),
    ("image", image_dir),
    ("writable", writable_path),
    ("home", host_home),
):
    if overlaps(state_dir, forbidden):
        fail("state dir overlaps the %s path" % label)
if home_base and overlaps(state_dir, home_base):
    fail("state dir overlaps the home base path")
if contains(state_dir, storage_root):
    fail("state dir overlaps the storage-root path")
if build_location not in ("login", "compute"):
    fail("invalid build location")
if runtime not in ("apptainer", "docker", "podman"):
    fail("invalid container runtime")
if root_mode == "clean" and runtime != "apptainer":
    fail("clean root mode requires Apptainer")
PYLAYOUT
    if [ "$ROOT_MODE" = clean ]; then
        BUILD_LOCATION=login
    fi
fi
# Apptainer prerequisite probe.  A legacy Singularity (major < 1) or an install
# whose --fakeroot cannot work fails later with an opaque error, so fail up front
# with an actionable message.  An unknown version output is only a warning: a
# site wrapper may hide it, and the real operation still reports its own error.
#
# The CLI binary is not the setuid component: a setuid Apptainer install puts the
# bit on the ``starter-suid`` (or legacy ``starter``) helper.  Testing
# ``[ -u "$BIN" ]`` therefore falsely rejected valid setuid installs on hosts
# that also restrict unprivileged user namespaces (Ubuntu 24.04).  Probe the
# capability instead: run a bounded no-op container under ``--fakeroot`` (with
# the sandbox or clean SIF when one already exists), accept a setuid starter
# helper as a fallback, and only then report the site policy.

# Run a command with a bounded wall clock.  ``timeout`` is part of coreutils on
# every supported node; when it is absent run without it rather than fail the
# probe for a missing utility.
run_bounded() {
    local LIMIT="${COMPUTEMCP_APPTAINER_PROBE_TIMEOUT:-20}"
    if command -v timeout >/dev/null 2>&1; then
        timeout "$LIMIT" "$@"
    else
        "$@"
    fi
}

# Functional --fakeroot probe.  COMPUTEMCP_APPTAINER_PROBE is an operator/test
# override: when set it is run instead of apptainer and its exit status decides.
# This keeps tests and site wrappers independent of the host's setuid and
# user-namespace policy.
apptainer_fakeroot_works() {
    local BIN="$1" PROBE_IMAGE=""
    if [ -n "${COMPUTEMCP_APPTAINER_PROBE:-}" ]; then
        run_bounded "$COMPUTEMCP_APPTAINER_PROBE" >/dev/null 2>&1
        return $?
    fi
    # ``exec`` needs a container argument.  Use an existing sandbox or clean SIF
    # when available; on a fresh build none exists yet, so let apptainer reject
    # the bare no-op quickly and fall through to the other capability checks.
    if [ -d "$SANDBOX" ]; then
        PROBE_IMAGE="$SANDBOX"
    elif [ -r "$CLEAN_IMAGE" ]; then
        PROBE_IMAGE="$CLEAN_IMAGE"
    fi
    if [ -n "$PROBE_IMAGE" ]; then
        run_bounded "$BIN" exec --fakeroot "$PROBE_IMAGE" true >/dev/null 2>&1 && return 0
        run_bounded "$BIN" exec --userns "$PROBE_IMAGE" true >/dev/null 2>&1 && return 0
    else
        run_bounded "$BIN" exec --fakeroot true >/dev/null 2>&1 && return 0
        run_bounded "$BIN" exec --userns true >/dev/null 2>&1 && return 0
    fi
    return 1
}

# True when a setuid starter helper sits beside the CLI or in a standard
# libexec directory.
apptainer_setuid_starter_present() {
    local BIN="$1" DIR CANDIDATE
    DIR="$(dirname -- "$BIN")"
    for CANDIDATE in \
        "$DIR/starter-suid" \
        "$DIR/starter" \
        "$DIR/../libexec/apptainer/bin/starter-suid" \
        "$DIR/../libexec/apptainer/bin/starter" \
        "$DIR/../lib/apptainer/bin/starter-suid" \
        /usr/local/libexec/apptainer/bin/starter-suid \
        /usr/local/libexec/apptainer/bin/starter \
        /usr/libexec/apptainer/bin/starter-suid \
        /usr/libexec/apptainer/bin/starter \
        /usr/local/lib/apptainer/bin/starter-suid \
        /usr/lib/apptainer/bin/starter-suid; do
        [ -u "$CANDIDATE" ] && return 0
    done
    return 1
}

# Unprivileged user namespaces.  COMPUTEMCP_APPTAINER_USERNS_PROBE is the same
# kind of override as above, so a test can force this branch off on a host that
# allows user namespaces.
apptainer_userns_works() {
    if [ -n "${COMPUTEMCP_APPTAINER_USERNS_PROBE:-}" ]; then
        "$COMPUTEMCP_APPTAINER_USERNS_PROBE" >/dev/null 2>&1
        return $?
    fi
    command -v unshare >/dev/null 2>&1 &&
        unshare --user --map-root-user true >/dev/null 2>&1
}

# The fakeroot runtime executes Dropbear, the login shell and headless commands
# in Apptainer's plain root-mapped user namespace without relying on a global
# libfakeroot preload.  Verify that stripping the preload still leaves UID 0
# inside the container; fail closed when the site provides only a fakeroot
# preload over a non-root namespace.
apptainer_root_mapped_userns_works() {
    local BIN="$1" IMAGE="$2"
    [ -n "$IMAGE" ] && [ -e "$IMAGE" ] || return 1
    [ "$(id -u)" = 0 ] && return 0
    if [ -n "${COMPUTEMCP_APPTAINER_ROOT_MAPPED_PROBE:-}" ]; then
        "$COMPUTEMCP_APPTAINER_ROOT_MAPPED_PROBE" >/dev/null 2>&1
        return $?
    fi
    [ -n "$BIN" ] || BIN="$(command -v apptainer || true)"
    [ -n "$BIN" ] || return 1
    run_bounded "$BIN" exec --fakeroot "$IMAGE" /bin/sh -c \
        'unset LD_PRELOAD FAKEROOTKEY FAKEROOTUID FAKEROOTGID FAKEROOTEUID FAKEROOTEGID FAKEROOTFUID FAKEROOTFGID FAKEROOTSUID FAKEROOTSGID FAKEROOTDONTTRYCHOWN FAKEROOTNOCHOWN FAKEROOT_FD_BASE FAKED_MODE COMPUTEMCP_SUDO_FAKEROOT_ACTIVE; test "$(id -u)" -eq 0' \
        >/dev/null 2>&1
}

check_apptainer_prerequisites() {
    local BIN VERSION_RAW MAJOR
    BIN="$(command -v apptainer || true)"
    [ -n "$BIN" ] || { echo 'apptainer not found.' >&2; exit 1; }
    VERSION_RAW="$("$BIN" --version 2>/dev/null || true)"
    VERSION_RAW="$(printf '%s\n' "$VERSION_RAW" |
        grep -Eo '[0-9]+\.[0-9]+(\.[0-9]+)?' | head -n 1 || true)"
    if [ -n "$VERSION_RAW" ]; then
        MAJOR="${VERSION_RAW%%.*}"
        if [[ "$MAJOR" =~ ^[0-9]+$ ]] && (( MAJOR < 1 )); then
            echo "Apptainer 1.x or newer is required (found '$VERSION_RAW' at $BIN). Install Apptainer, not legacy Singularity." >&2
            exit 1
        fi
    else
        echo "WARNING: could not determine the Apptainer version from '$BIN --version'; continuing." >&2
    fi
    # Root needs no probe.  Otherwise accept the first working capability.
    if [ "$(id -u)" = 0 ]; then
        return 0
    fi
    if apptainer_fakeroot_works "$BIN" ||
        apptainer_setuid_starter_present "$BIN" ||
        apptainer_userns_works; then
        if [ "$ROOT_MODE" = fakeroot ] && [ -d "$SANDBOX" ]; then
            if ! apptainer_root_mapped_userns_works "$BIN" "$SANDBOX"; then
                echo "Apptainer root-mapped user namespace is unavailable for $SANDBOX: the fakeroot runtime requires a plain root-mapped user namespace without a global libfakeroot preload. Verify Apptainer --fakeroot support on this node; see the bundle README." >&2
                exit 1
            fi
        fi
        return 0
    fi
    echo "Apptainer --fakeroot is unavailable: '$BIN' cannot start a fakeroot container, no setuid starter-suid/starter helper was found, and unprivileged user namespaces are disabled by site policy. Ask your site administrators to enable unprivileged user namespaces or install the setuid Apptainer package (apptainer-suid); see the bundle README." >&2
    exit 1
}

# Environment hygiene for the Apptainer path.  A bind list inherited from the
# login node or the scheduler spool environment (APPTAINER_BIND/BINDPATH or the
# legacy SINGULARITY_BIND/BINDPATH) would silently change the mount set of
# ``instance start``; drop it once, before any apptainer invocation.  Done after
# the availability check so a missing binary still fails with the established
# message.
if [ "$RUNTIME" = apptainer ]; then
    command -v apptainer >/dev/null || { echo 'apptainer not found.' >&2; exit 1; }
    unset APPTAINER_BIND APPTAINER_BINDPATH SINGULARITY_BIND SINGULARITY_BINDPATH
    case "$ACTION" in
        build|configure|update|start|run) check_apptainer_prerequisites ;;
        prepare-run)
            # Deferred login prepare only verifies the immutable template; the
            # compute node probes Apptainer before mutating the writable sandbox.
            if [ "${COMPUTEMCP_DEFER_APPTAINER_WRITABLE:-0}" != 1 ]; then
                check_apptainer_prerequisites
            fi
            ;;
    esac
fi
# ``0`` means "pick a free ephemeral port on this node"; a fixed value must be
# an unprivileged TCP port.  Docker and Podman need a concrete container port.
if [ "$RUNTIME" != apptainer ] && [ "$CONTAINER_PORT" = 0 ]; then
    CONTAINER_PORT=2222
fi
if ! { [[ "$CONTAINER_PORT" =~ ^[0-9]+$ ]] &&
       { [ "$CONTAINER_PORT" = 0 ] ||
         (( CONTAINER_PORT >= 1024 && CONTAINER_PORT <= 65535 )); }; }; then
    echo "Invalid container port: $CONTAINER_PORT" >&2
    exit 2
fi
if ! { [[ "$SSH_WAIT_SECONDS" =~ ^[0-9]+$ ]] && (( SSH_WAIT_SECONDS > 0 )); }; then
    echo "Invalid SSH wait seconds: $SSH_WAIT_SECONDS" >&2
    exit 2
fi

mkdir -p "$SYSTEM_DIR" "$STATE"

# Normalize the comma-separated vendor list into space-separated tokens.
VENDORS=()
if [ -n "$GPU_VENDORS" ]; then
    IFS=',' read -r -a VENDORS <<< "$GPU_VENDORS"
fi
has_vendor() {
    local WANTED="$1" VENDOR
    for VENDOR in ${VENDORS[@]+"${VENDORS[@]}"}; do
        [ "$VENDOR" = "$WANTED" ] && return 0
    done
    return 1
}

VENDOR_VISIBILITY_VARS=(
    CUDA_VISIBLE_DEVICES
    HIP_VISIBLE_DEVICES
    ROCR_VISIBLE_DEVICES
    GPU_DEVICE_ORDINAL
    ZE_AFFINITY_MASK
    ONEAPI_DEVICE_SELECTOR
    SYCL_DEVICE_FILTER
)

host_has_char_device() {
    [ -c "$1" ]
}

host_has_dir() {
    [ -d "$1" ]
}

export_vendor_visibility_env() {
    local VAR
    for VAR in "${VENDOR_VISIBILITY_VARS[@]}"; do
        if [[ -v "$VAR" ]]; then
            export "APPTAINERENV_$VAR=${!VAR}"
        fi
    done
}

# Wait until a TCP endpoint serves an SSH banner; used by start.  One
# wall-clock deadline bounds the whole wait, including reads: a server that
# dribbles bytes without completing a valid banner cannot keep the read alive
# past SSH_WAIT_SECONDS.
wait_for_banner() {
    local HOST="$1" PORT="$2"
    python3 - "$HOST" "$PORT" "$SSH_WAIT_SECONDS" <<'PY'
import socket
import sys
import time

host, port, timeout = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
deadline = time.monotonic() + timeout


def time_left():
    return deadline - time.monotonic()


while time_left() > 0:
    try:
        with socket.create_connection(
            (host, port), timeout=max(0.05, min(2.0, time_left()))
        ) as conn:
            buffer = b""
            lines = 0
            while time_left() > 0 and lines < 20:
                conn.settimeout(max(0.05, min(2.0, time_left())))
                try:
                    chunk = conn.recv(4096)
                except socket.timeout:
                    break
                if not chunk:
                    if buffer.startswith(b"SSH-"):
                        raise SystemExit(0)
                    break
                buffer += chunk
                while lines < 20:
                    newline = buffer.find(b"\n")
                    if newline >= 0:
                        line = buffer[:newline]
                        buffer = buffer[newline + 1:]
                    elif len(buffer) >= 4096:
                        line = buffer[:4096]
                        buffer = buffer[4096:]
                    else:
                        break
                    lines += 1
                    if line.startswith(b"SSH-"):
                        raise SystemExit(0)
    except OSError:
        pass
    left = time_left()
    if left <= 0:
        break
    time.sleep(min(1.0, left))
raise SystemExit("Container SSH server did not become ready on port %d" % port)
PY
}

install_authorized_key() {
    if [ "${COMPUTEMCP_SKIP_SSH_KEY:-0}" = 1 ]; then
        return 0
    fi
    [ -n "${COMPUTEMCP_SSH_PUBLIC_KEY:-}" ] || {
        echo 'COMPUTEMCP_SSH_PUBLIC_KEY is required to install the SSH key.' >&2
        return 1
    }
    local KEY="$COMPUTEMCP_SSH_PUBLIC_KEY"
    python3 - "$HOST_HOME" "$KEY" <<'PYKEY' || return $?
import os
import secrets
import stat
import sys


def fail(message, code=1):
    sys.stderr.write("cannot install authorized_keys: %s\n" % message)
    raise SystemExit(code)


def write_all(fd, data):
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError("short write")
        view = view[written:]


def create_temp(dir_fd, prefix):
    for _ in range(100):
        name = prefix + secrets.token_hex(8)
        try:
            fd = os.open(
                name,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                0o600,
                dir_fd=dir_fd,
            )
        except FileExistsError:
            continue
        os.fchmod(fd, 0o600)
        return name, fd
    fail("could not create a temporary file")


def remove_temp(dir_fd, name):
    try:
        os.unlink(name, dir_fd=dir_fd)
    except OSError:
        pass


home, key = sys.argv[1], sys.argv[2]
new_content = (key + "\n").encode("utf-8")
home_fd = -1
ssh_fd = -1
try:
    try:
        if not home.startswith("/") or os.path.normpath(home) != home:
            fail("invalid home path: %s" % home, 2)
        current = "/"
        for part in home.split("/")[1:]:
            current = os.path.join(current, part)
            try:
                st = os.lstat(current)
            except FileNotFoundError:
                os.mkdir(current, 0o700)
                os.chmod(current, 0o700)
                continue
            if stat.S_ISLNK(st.st_mode):
                fail("refusing symlink in path: %s" % current, 2)
            if not stat.S_ISDIR(st.st_mode):
                fail("path component is not a directory: %s" % current, 2)
        home_fd = os.open(home, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        os.fchmod(home_fd, 0o700)
    except SystemExit:
        raise
    except OSError as exc:
        fail("host home: %s" % exc)
    try:
        os.mkdir(".ssh", 0o700, dir_fd=home_fd)
    except FileExistsError:
        pass
    except OSError as exc:
        fail(".ssh: %s" % exc)
    try:
        ssh_fd = os.open(
            ".ssh",
            os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
            dir_fd=home_fd,
        )
    except OSError as exc:
        fail(".ssh is not a real directory: %s" % exc)
    try:
        os.fchmod(ssh_fd, 0o700)
    except OSError as exc:
        fail(".ssh: %s" % exc)
    auth_stat = None
    try:
        auth_stat = os.lstat("authorized_keys", dir_fd=ssh_fd)
    except FileNotFoundError:
        pass
    except OSError as exc:
        fail("authorized_keys: %s" % exc)
    if auth_stat is not None:
        if stat.S_ISLNK(auth_stat.st_mode):
            fail("authorized_keys is a symlink")
        if not stat.S_ISREG(auth_stat.st_mode):
            fail("authorized_keys is not a regular file")
    old_content = None
    if auth_stat is not None:
        auth_fd = -1
        try:
            auth_fd = os.open(
                "authorized_keys",
                os.O_RDONLY | os.O_NOFOLLOW,
                dir_fd=ssh_fd,
            )
            if not stat.S_ISREG(os.fstat(auth_fd).st_mode):
                fail("authorized_keys is not a regular file")
            with os.fdopen(auth_fd, "rb") as stream:
                auth_fd = -1
                old_content = stream.read()
        except SystemExit:
            raise
        except OSError as exc:
            fail("authorized_keys: %s" % exc)
        finally:
            if auth_fd >= 0:
                os.close(auth_fd)
    if old_content is not None and old_content != new_content:
        backup_name, backup_fd = create_temp(ssh_fd, "authorized_keys.backup.")
        try:
            try:
                write_all(backup_fd, old_content)
                os.fsync(backup_fd)
            finally:
                os.close(backup_fd)
        except BaseException:
            remove_temp(ssh_fd, backup_name)
            raise
        sys.stderr.write(
            "Previous authorized_keys backed up to %s\n"
            % os.path.join(home, ".ssh", backup_name)
        )
    temp_name, temp_fd = create_temp(ssh_fd, ".authorized_keys.")
    try:
        try:
            write_all(temp_fd, new_content)
            os.fsync(temp_fd)
        finally:
            os.close(temp_fd)
        os.replace(
            temp_name,
            "authorized_keys",
            src_dir_fd=ssh_fd,
            dst_dir_fd=ssh_fd,
        )
    except BaseException:
        remove_temp(ssh_fd, temp_name)
        raise
except OSError as exc:
    fail(str(exc))
finally:
    if ssh_fd >= 0:
        os.close(ssh_fd)
    if home_fd >= 0:
        os.close(home_fd)
PYKEY
}

# ---------------------------------------------------------------------------
# Architecture check (Apptainer sandbox vs compute node)
# ---------------------------------------------------------------------------
# A sandbox built on a login node of another architecture (e.g. an x86-64
# sandbox started on an aarch64 NVIDIA Grace partition) fails deep inside
# Apptainer with an opaque ``exec format error``.  Detect the mismatch up
# front and print an actionable error instead.
#
# The sandbox ``/bin/sh`` is a reliably-present ELF binary; its e_machine
# (offset 18 of the ELF header) names the architecture without depending on
# ``file`` being installed.  ``od`` is part of coreutils and always present.
#
# COMPUTEMCP_NODE_ARCH is a test/override-only escape hatch: when set it
# replaces ``uname -m`` for this check.  It is validated against the known
# architecture tokens and otherwise ignored.

# Map an ELF e_machine value (hex, no ``0x``) to a canonical architecture
# token.  Arch names are normalized so ``uname -m`` and the ELF value compare
# canonically.  Unknown machines print nothing so callers can warn and proceed.
elf_machine_to_arch() {
    case "${1,,}" in
        003e|3e) printf 'x86_64' ;;
        00b7|b7) printf 'aarch64' ;;
        0003|03) printf 'i386' ;;
        0028|28) printf 'arm' ;;
        0008|08|000a|0a) printf 'mips' ;;
        002a|2a) printf 'sh' ;;
        00f3|f3) printf 'riscv' ;;
        *) printf '' ;;
    esac
}

# Canonicalize an architecture token (uname -m or ELF/recipe spelling).
canonical_arch() {
    local RAW="$1"
    case "${RAW,,}" in
        x86_64|amd64) printf 'x86_64' ;;
        aarch64|arm64) printf 'aarch64' ;;
        i386|i486|i586|i686|x86) printf 'i386' ;;
        armv5*|armv6*|armv7*|arm) printf 'arm' ;;
        mips|mips64) printf 'mips' ;;
        sh|sh4) printf 'sh' ;;
        riscv64|riscv) printf 'riscv' ;;
        *) printf '' ;;
    esac
}

# Canonicalize this node's architecture.  Honors COMPUTEMCP_NODE_ARCH when it
# is a recognized token; an invalid override is ignored with a warning and
# falls back to ``uname -m``.
node_arch() {
    local RAW="${COMPUTEMCP_NODE_ARCH:-}" NORMALIZED
    if [ -n "$RAW" ]; then
        NORMALIZED="$(canonical_arch "$RAW")"
        if [ -n "$NORMALIZED" ]; then
            printf '%s' "$NORMALIZED"
            return 0
        fi
        echo "WARNING: ignoring invalid COMPUTEMCP_NODE_ARCH='$RAW'; using uname -m." >&2
    fi
    RAW="$(uname -m 2>/dev/null || true)"
    canonical_arch "$RAW"
}

# Reject a requested environment architecture that differs from this node.
check_requested_arch() {
    [ -n "$ARCHITECTURE" ] || return 0
    local REQUESTED NODE
    REQUESTED="$(canonical_arch "$ARCHITECTURE")"
    NODE="$(node_arch)"
    if [ -z "$REQUESTED" ]; then
        echo "Unknown requested environment architecture: $ARCHITECTURE" >&2
        exit 1
    fi
    if [ -n "$NODE" ] && [ "$REQUESTED" != "$NODE" ]; then
        echo "Requested environment architecture '$ARCHITECTURE' does not match this node '$NODE'." >&2
        exit 1
    fi
    return 0
}

# Print the sandbox architecture token, or return non-zero when the binary is
# missing/unreadable or is not an ELF file.  A readable ELF with an unknown
# e_machine returns 0 with empty output (the caller warns and proceeds).
sandbox_arch() {
    local BIN="$1" HEADER
    [ -n "$BIN" ] && [ -r "$BIN" ] || return 1
    # ``od`` wraps its output every 16 bytes; collapse the newlines before
    # splitting the whitespace-separated hex bytes.
    HEADER="$(od -An -v -tx1 -N20 -- "$BIN" 2>/dev/null | tr '\n' ' ')" || return 1
    local -a BYTES=()
    read -r -a BYTES <<< "$HEADER" || return 1
    [ "${#BYTES[@]}" -ge 20 ] || return 1
    [ "${BYTES[0]}" = 7f ] && [ "${BYTES[1]}" = 45 ] &&
        [ "${BYTES[2]}" = 4c ] && [ "${BYTES[3]}" = 46 ] || return 1
    local MACHINE
    if [ "${BYTES[5]}" = 02 ]; then
        MACHINE="${BYTES[18]}${BYTES[19]}"   # big-endian e_machine
    else
        MACHINE="${BYTES[19]}${BYTES[18]}"   # little-endian e_machine
    fi
    elf_machine_to_arch "$MACHINE"
}

# Reject a sandbox whose architecture differs from this node's.  A sandbox we
# cannot classify (missing/non-ELF binary, unknown e_machine, unknown node
# arch) only warns: blocking a working setup is worse than the opaque error.
check_sandbox_arch() {
    local SANDBOX_PATH="${1:-$SANDBOX}"
    check_requested_arch
    local TARGET="$SANDBOX_PATH/bin/sh"
    if [ ! -e "$TARGET" ]; then
        TARGET="$SANDBOX_PATH/usr/bin/sh"
    fi
    local SANDBOX_ARCH NODE_ARCH
    if ! SANDBOX_ARCH="$(sandbox_arch "$TARGET")"; then
        echo "WARNING: could not determine the sandbox architecture of $TARGET; proceeding." >&2
        return 0
    fi
    if [ -z "$SANDBOX_ARCH" ]; then
        echo "WARNING: unrecognized ELF machine in $TARGET; proceeding." >&2
        return 0
    fi
    NODE_ARCH="$(node_arch)"
    if [ -z "$NODE_ARCH" ]; then
        echo "WARNING: could not determine this node's architecture; proceeding." >&2
        return 0
    fi
    if [ "$SANDBOX_ARCH" != "$NODE_ARCH" ]; then
        echo "Sandbox architecture '$SANDBOX_ARCH' does not match this node '$NODE_ARCH': $TARGET. Build the sandbox for the compute-node architecture (build it on a node of this partition, or use a matching image); starting it here would fail with 'exec format error'." >&2
        exit 1
    fi
}

# ---------------------------------------------------------------------------
# Apptainer runtime
# ---------------------------------------------------------------------------
apptainer_build() {
    command -v apptainer >/dev/null || return 1
    # IMAGE was normalized above: a bare registry ref was prefixed with
    # docker:// and repeated prefixes were collapsed to one.  What remains
    # here is either a docker:// ref or an unsupported scheme/local path that
    # must be rejected rather than silently rewritten.
    [ -n "$IMAGE" ] || { echo 'COMPUTEMCP_IMAGE is required to build a sandbox.' >&2; return 1; }
    [ "${IMAGE#docker://}" != "$IMAGE" ] || { echo 'Apptainer IMAGE must use docker://.' >&2; return 2; }
    if [ -e "$SANDBOX" ]; then
        echo "Sandbox exists; use configure/start, not build." >&2
        return 1
    fi
    local DEF
    DEF="$(mktemp)"
    trap 'rm -f -- "$DEF"' EXIT
    printf 'Bootstrap: docker\nFrom: %s\n' "${IMAGE#docker://}" > "$DEF"
    cat >> "$DEF" <<'DEF'
%post
    set -eu
    export DEBIAN_FRONTEND=noninteractive
    export FAKEROOTDONTTRYCHOWN=1
    printf '#!/bin/sh\nexit 101\n' > /usr/sbin/policy-rc.d
    chmod 755 /usr/sbin/policy-rc.d
    printf 'APT::Sandbox::User "root";\n' > /etc/apt/apt.conf.d/99-root-mapped

    if ! getent group _ssh >/dev/null; then
        SSH_GID="$(
            awk -F: '
                { USED[$3] = 1 }
                END {
                    for (GID = 100; GID < 1000; GID++) {
                        if (!(GID in USED)) { print GID; exit }
                    }
                    exit 1
                }
            ' /etc/group
        )"
        printf '_ssh:x:%s:\n' "$SSH_GID" >> /etc/group
    fi
    if [ -f /etc/gshadow ] && ! grep -q '^_ssh:' /etc/gshadow; then
        printf '_ssh:!::\n' >> /etc/gshadow
    fi
    getent group _ssh
    apt-get update
    apt-get install -y --no-install-recommends fakeroot

    env -u LD_PRELOAD -u LD_LIBRARY_PATH -u FAKEROOTKEY -u FAKEROOTUID \
        -u FAKEROOTGID -u FAKEROOTEUID -u FAKEROOTEGID -u FAKEROOTFUID -u FAKEROOTFGID -u FAKEROOTSUID -u FAKEROOTSGID -u FAKEROOTDONTTRYCHOWN \
        -u FAKEROOTNOCHOWN -u FAKEROOT_FD_BASE -u FAKED_MODE \
        -u COMPUTEMCP_SUDO_FAKEROOT_ACTIVE \
        FAKEROOTDONTTRYCHOWN=1 \
        /usr/bin/fakeroot-sysv /bin/bash -eu <<'CONTAINER_SETUP'
export DEBIAN_FRONTEND=noninteractive
apt-get install -y --no-install-recommends \
    dropbear-bin openssh-sftp-server openssh-client ca-certificates \
    git curl build-essential cmake ninja-build python3 passwd
mkdir -p /root /home/ubuntu /etc/dropbear /.singularity.d/libs /usr/libexec
# Some base images (e.g. the NVIDIA CUDA images) ship no ``ubuntu`` account.
# Create it so ``configure`` has an account to rename to the gateway's login
# user.  Guarded: an image without the shadow tools still builds, and
# ``configure`` creates the account itself when none exists.
if ! grep -q '^ubuntu:' /etc/group 2>/dev/null &&
    command -v groupadd >/dev/null 2>&1; then
    groupadd --gid 1000 ubuntu || true
fi
if ! grep -q '^ubuntu:' /etc/passwd 2>/dev/null &&
    command -v useradd >/dev/null 2>&1; then
    useradd --uid 1000 --gid 1000 --create-home --home-dir /home/ubuntu \
        --shell /bin/bash ubuntu || true
fi
touch /usr/bin/nvidia-smi
test -x /usr/lib/openssh/sftp-server
for DESTINATION in /usr/lib/sftp-server /usr/libexec/sftp-server; do
    if [ ! -e "$DESTINATION" ] && [ ! -L "$DESTINATION" ]; then
        ln -s /usr/lib/openssh/sftp-server "$DESTINATION"
    fi
done
dropbearkey -t ed25519 -f /etc/dropbear/dropbear_ed25519_host_key
chmod 600 /etc/dropbear/dropbear_ed25519_host_key
CONTAINER_SETUP
DEF
    local BUILD_STATUS=0
    apptainer build --fakeroot --sandbox "$SANDBOX" "$DEF" || BUILD_STATUS=$?
    if [ "$BUILD_STATUS" -ne 0 ]; then
        rm -f -- "$DEF"
        trap - EXIT
        if [ -n "$SANDBOX" ]; then
            rm -rf -- "$SANDBOX"
        fi
        echo "Apptainer build failed (status $BUILD_STATUS); removed partial sandbox $SANDBOX." >&2
        return "$BUILD_STATUS"
    fi
    rm -f -- "$DEF"
    trap - EXIT
    if ! apptainer_root_mapped_userns_works "$(command -v apptainer)" "$SANDBOX"; then
        rm -rf -- "$SANDBOX"
        echo "Apptainer root-mapped user namespace probe failed for the new sandbox; removed partial sandbox $SANDBOX." >&2
        return 1
    fi
}

apptainer_configure() {
    command -v apptainer >/dev/null || return 1
    [ -d "$SANDBOX" ] || { echo "Missing sandbox; use build first." >&2; return 1; }
    command -v python3 >/dev/null || return 1
    local SHIM_TEMPLATE="${SUDO_SHIM_TEMPLATE:-${SCRIPT_DIR:-}/computemcp-sudo.sh}"
    if [ ! -r "$SHIM_TEMPLATE" ]; then
        local DERIVED_DIR
        DERIVED_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]:-$0}")" 2>/dev/null && pwd || true)"
        if [ -n "$DERIVED_DIR" ] && [ -r "$DERIVED_DIR/computemcp-sudo.sh" ]; then
            SHIM_TEMPLATE="$DERIVED_DIR/computemcp-sudo.sh"
        fi
    fi
    [ -r "$SHIM_TEMPLATE" ] || {
        echo "Missing sudo shim template: $SHIM_TEMPLATE" >&2
        return 1
    }
    local CONFIGURE_STATUS=0
    # Edit the actual sandbox files, not Apptainer's runtime /etc/passwd mount.
    # No host account files are changed. Existing Ubuntu UID/GID are retained.
    # The pre-existing ``ubuntu`` account is renamed to the gateway's login
    # account (``COMPUTEMCP_SSH_USER``, default ``ubuntu``) so the same account
    # the gateway dials exists inside the sandbox.  Keeping one account and
    # renaming it (rather than adding a second) avoids a duplicate UID/GID and
    # every downstream reference (home, shell, authorized_keys, startscript)
    # follows the renamed account.  The emitted account line goes to stderr so
    # the helper keeps stdout clean for the gateway's ENDPOINT parse.
    python3 - "$SANDBOX" "$CONTAINER_PORT" "$SSH_USER" "$SHIM_TEMPLATE" >&2 <<'CONFIGURE' || CONFIGURE_STATUS=$?
import os
import re
import shutil
import stat
import sys
import tempfile
from pathlib import Path

root = Path(sys.argv[1]).resolve(strict=True)
port = int(sys.argv[2])
user = sys.argv[3]
shim_path = Path(sys.argv[4])
if not __import__("re").fullmatch(r"[a-z_][a-z0-9_-]*", user) or user == "root":
    raise SystemExit(f"Invalid container user: {user!r}")
try:
    sudo_shim = shim_path.read_text(encoding="utf-8")
except OSError as exc:
    raise SystemExit(f"Unable to read sudo shim template: {exc}")
if not sudo_shim.startswith("#!/bin/sh\n") or "\x00" in sudo_shim:
    raise SystemExit("Invalid sudo shim template")
home = "/home/" + user
shell = "/usr/local/bin/computemcp-" + user + "-shell"


def target(relative):
    path = root / relative
    resolved = path.resolve(strict=False)
    # Python 3.8 floor: Path.is_relative_to is 3.9+.  A path is contained in
    # root when it is root itself or root is one of its parents.
    if not (root == resolved or root in resolved.parents) or path.is_symlink():
        raise SystemExit(f"Refusing configuration through symlink: {path}")
    return path


def write(relative, content, mode=0o644):
    path = target(relative)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".computemcp-", dir=path.parent)
    try:
        with os.fdopen(fd, "w") as stream:
            stream.write(content)
        os.chmod(temporary, mode)
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def safe_sandbox_path(relative, allow_leaf_symlink=False):
    parts = relative.split("/")
    if not parts or any(part in ("", ".", "..") for part in parts):
        raise SystemExit(f"Refusing invalid sandbox path: {relative}")
    current = root
    for index, part in enumerate(parts):
        current = current / part
        try:
            st = os.lstat(current)
        except FileNotFoundError:
            continue
        except OSError as exc:
            raise SystemExit(f"Unable to inspect sandbox path {current}: {exc}")
        is_leaf = index == len(parts) - 1
        if stat.S_ISLNK(st.st_mode):
            if is_leaf and allow_leaf_symlink:
                continue
            raise SystemExit(f"Refusing configuration through symlink: {current}")
        if not is_leaf and not stat.S_ISDIR(st.st_mode):
            raise SystemExit(
                f"Refusing configuration through non-directory: {current}"
            )
    return root / relative


def container_resolved_path(relative, max_links=40):
    pending = [part for part in relative.split("/") if part not in ("", ".")]
    current = []
    links = 0
    while pending:
        part = pending.pop(0)
        if part == "..":
            if not current:
                raise SystemExit(f"Refusing sandbox symlink escape: {relative}")
            current.pop()
            continue
        candidate = root.joinpath(*current, part)
        try:
            st = os.lstat(candidate)
        except FileNotFoundError:
            current.append(part)
            continue
        except OSError as exc:
            raise SystemExit(f"Unable to inspect sandbox path {candidate}: {exc}")
        if stat.S_ISLNK(st.st_mode):
            links += 1
            if links > max_links:
                raise SystemExit(f"Refusing sandbox symlink loop: {relative}")
            link_target = os.readlink(candidate)
            link_parts = [
                piece for piece in link_target.split("/") if piece not in ("", ".")
            ]
            if link_target.startswith("/"):
                current = []
            pending = link_parts + pending
            continue
        current.append(part)
    return "/" + "/".join(current)


for relative in (
    "usr/bin/fakeroot", "usr/sbin/dropbear", "usr/lib/openssh/sftp-server"
):
    if not os.access(root / relative, os.X_OK):
        raise SystemExit(f"Missing executable: {relative}")
key_path = root / "etc/dropbear/dropbear_ed25519_host_key"
if key_path.is_symlink() or key_path.exists():
    raise SystemExit(
        "Refusing to configure a writable sandbox that contains a Dropbear "
        "host key; the operator identity must stay outside writable layers"
    )

passwd = target("etc/passwd")
rows = [line.split(":") for line in passwd.read_text().splitlines()]
# Idempotency: a first configure renames the base-image ``ubuntu`` account to
# the requested user, so a second configure (every ``ensure_container``) sees no
# ``ubuntu`` account and must reconfigure the already-renamed one in place
# instead of aborting.  More than one candidate (both ``ubuntu`` and ``user``,
# or duplicates) is ambiguous and rejected.
#
# A change of the configured container user (e.g. the default moved from
# ``agent`` to ``ubuntu``) must not require rebuilding the sandbox.  When
# neither the base ``ubuntu`` account nor one already named ``user`` exists, a
# previously-managed account is detected by its computeMCP shell path
# ``/usr/local/bin/computemcp-<name>-shell``; it is renamed in place, so no
# marker file is needed and old sandboxes keep working.
#
# Some base images (the NVIDIA CUDA images, for example) ship no non-root
# account at all.  When no candidate exists, create one with a free non-root
# UID/GID instead of aborting; ``%post`` also tries to create ``ubuntu`` but is
# skipped on images without the shadow tools.
ubuntu_accounts = [row for row in rows if row[0] == "ubuntu"]
user_accounts = [row for row in rows if row[0] == user]
managed = [
    row for row in rows
    if len(row) == 7
    and re.fullmatch(r"/usr/local/bin/computemcp-.+-shell", row[6])
]
candidates = []
if len(ubuntu_accounts) == 1 and len(ubuntu_accounts[0]) == 7:
    candidates.append(ubuntu_accounts[0])
if (
    user != "ubuntu"
    and len(user_accounts) == 1
    and len(user_accounts[0]) == 7
    and user_accounts[0] not in candidates
):
    candidates.append(user_accounts[0])
if (
    len(managed) == 1
    and managed[0] not in candidates
    and managed[0][2] != "0"
):
    candidates.append(managed[0])
# Any category with more than one matching row is ambiguous, even when it
# produced no candidate (two ``ubuntu`` rows, or two managed accounts).  Do not
# mistake that ambiguity for "no account at all" and create a third one.
ambiguous = (
    len(ubuntu_accounts) > 1
    or len(user_accounts) > 1
    or len(managed) > 1
    or len(candidates) > 1
)
if ambiguous:
    found = ", ".join(f"{row[0]}(uid={row[2]})" for row in rows)
    raise SystemExit(
        f"Expected exactly one 'ubuntu' or '{user}' account; found: {found}"
    )
created = not candidates
if created:
    group_path = target("etc/group")
    group_rows = (
        [line.split(":") for line in group_path.read_text().splitlines()]
        if group_path.exists() else []
    )
    used_uids = {
        int(row[2]) for row in rows if len(row) > 2 and row[2].isdigit()
    }
    used_gids = {
        int(row[2]) for row in group_rows if len(row) > 2 and row[2].isdigit()
    }
    for value in [1000] + list(range(1001, 60000)):
        if value not in used_uids and value not in used_gids:
            account_id = value
            break
    else:
        raise SystemExit("Could not find a free non-root UID/GID for the account")
    account = [user, "*", str(account_id), str(account_id), user, home, shell]
    rows.append(account)
else:
    account = candidates[0]
if account[2] == "0":
    raise SystemExit(f"Refusing account {account[0]!r} with UID 0")

for relative in ("etc/passwd", "etc/shadow", "etc/group"):
    path = target(relative)
    backup = target(relative + ".computemcp-backup")
    if path.exists() and not backup.exists():
        shutil.copy2(path, backup)

if created:
    group_path = target("etc/group")
    group_rows = (
        [line.split(":") for line in group_path.read_text().splitlines()]
        if group_path.exists() else []
    )
    if not any(
        len(row) > 2 and row[2] == account[2] for row in group_rows
    ):
        group_rows.append([user, "x", account[2], ""])
        write(
            "etc/group",
            "".join(":".join(row) + "\n" for row in group_rows),
            stat.S_IMODE(group_path.stat().st_mode)
            if group_path.exists() else 0o644,
        )
    shadow_path = target("etc/shadow")
    shadow_content = shadow_path.read_text() if shadow_path.exists() else ""
    if not any(
        line.split(":")[0] == user for line in shadow_content.splitlines()
    ):
        if shadow_content and not shadow_content.endswith("\n"):
            shadow_content += "\n"
        shadow_content += f"{user}:*:19000:0:99999:7:::\n"
        write(
            "etc/shadow",
            shadow_content,
            stat.S_IMODE(shadow_path.stat().st_mode)
            if shadow_path.exists() else 0o640,
        )

# Rename the sandbox account to the gateway's login account, keeping UID/GID.
original_name = account[0]
account[0] = user
account[1] = "*"  # Public-key access only; no usable password.
account[5] = home
account[6] = shell
write("etc/passwd", "".join(":".join(row) + "\n" for row in rows),
      stat.S_IMODE(passwd.stat().st_mode))
shadow = target("etc/shadow")
if shadow.exists():
    rows = [line.split(":") for line in shadow.read_text().splitlines()]
    for row in rows:
        # Match the account under either its pre-rename or post-rename name so
        # a reconfigure of an already-renamed sandbox still normalizes shadow.
        if row[0] in (original_name, user) and len(row) > 1:
            row[0] = user
            row[1] = "*"
    write("etc/shadow", "".join(":".join(row) + "\n" for row in rows),
          stat.S_IMODE(shadow.stat().st_mode))

for relative in ("root", "home/" + user, "usr/local/bin", "usr/libexec",
                 ".singularity.d/libs", "run", "computemcp-runtime",
                 "computemcp-identity", "computemcp/workspace"):
    target(relative).mkdir(parents=True, exist_ok=True)

write("usr/local/bin/sudo", sudo_shim, 0o755)
write("etc/computemcp/runtime-contract", "2\n", 0o644)

write(shell.lstrip("/"), '''#!/bin/sh
export HOME=%s USER=%s LOGNAME=%s
export LANG=C.UTF-8 LC_ALL=C.UTF-8
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
exec env -u LD_PRELOAD -u FAKEROOTKEY -u FAKEROOTUID -u FAKEROOTGID \\
    -u FAKEROOTEUID -u FAKEROOTEGID -u FAKEROOTFUID -u FAKEROOTFGID -u FAKEROOTSUID -u FAKEROOTSGID -u FAKEROOTDONTTRYCHOWN \\
    -u FAKEROOTNOCHOWN -u FAKEROOT_FD_BASE -u FAKED_MODE \\
    -u COMPUTEMCP_SUDO_FAKEROOT_ACTIVE \\
    /bin/bash "$@"
''' % (home, user, user), 0o755)
shells = target("etc/shells")
content = shells.read_text() if shells.exists() else ""
if shell not in content.splitlines():
    write("etc/shells", content.rstrip("\n") + "\n" + shell + "\n")
write("etc/apt/apt.conf.d/99-root-mapped", 'APT::Sandbox::User "root";\n')

sftp_wrapper = '''#!/bin/sh
exec env -u LD_PRELOAD -u FAKEROOTKEY -u FAKEROOTUID -u FAKEROOTGID \\
    -u FAKEROOTEUID -u FAKEROOTEGID -u FAKEROOTFUID -u FAKEROOTFGID -u FAKEROOTSUID -u FAKEROOTSGID -u FAKEROOTDONTTRYCHOWN \\
    -u FAKEROOTNOCHOWN -u FAKEROOT_FD_BASE -u FAKED_MODE \\
    -u COMPUTEMCP_SUDO_FAKEROOT_ACTIVE \\
    /usr/lib/openssh/sftp-server "$@"
'''
sftp_wrapper_paths = ("usr/lib/sftp-server", "usr/libexec/sftp-server")
for relative in sftp_wrapper_paths:
    safe_sandbox_path(relative, allow_leaf_symlink=True)
sftp_server_resolved = container_resolved_path("usr/lib/openssh/sftp-server")
if sftp_server_resolved.lstrip("/") in sftp_wrapper_paths:
    raise SystemExit(
        "Refusing SFTP wrapper recursion: /usr/lib/openssh/sftp-server resolves to "
        f"{sftp_server_resolved}, which is replaced by the computeMCP SFTP wrapper"
    )
for relative in sftp_wrapper_paths:
    path = safe_sandbox_path(relative, allow_leaf_symlink=True)
    if path.is_dir() and not path.is_symlink():
        raise SystemExit(f"Refusing SFTP wrapper over directory: {path}")
    if os.path.lexists(path):
        os.unlink(path)
    write(relative, sftp_wrapper, 0o755)

# The Dropbear port is a RUNTIME setting: baking it into the shared sandbox
# startscript makes two co-located jobs collide.  The start reads the port and
# writes its PID into the per-job runtime directory bound at
# /computemcp-runtime, so each job has its own port and PID file.
write(".singularity.d/startscript", '''#!/bin/sh
set -eu
test -s %s/.ssh/authorized_keys
export LANG=C.UTF-8 LC_ALL=C.UTF-8
RUNTIME_DIR=/computemcp-runtime
[ -s "$RUNTIME_DIR/container.port" ] || {
    echo "computemcp: missing $RUNTIME_DIR/container.port" >&2
    exit 1
}
PORT="$(cat "$RUNTIME_DIR/container.port")"
# Dropbear needs a minimal fakeroot environment for login/setuid/account
# switching in the root-mapped userns without subuid mappings.  Strip stale
# fakeroot state first; the login shell and SFTP wrappers unset the fakeroot
# environment again for user-visible processes and their descendants.
exec env -u LD_PRELOAD -u FAKEROOTKEY -u FAKEROOTUID -u FAKEROOTGID \\
    -u FAKEROOTEUID -u FAKEROOTEGID -u FAKEROOTFUID -u FAKEROOTFGID -u FAKEROOTSUID -u FAKEROOTSGID -u FAKEROOTDONTTRYCHOWN \\
    -u FAKEROOTNOCHOWN -u FAKEROOT_FD_BASE -u FAKED_MODE \\
    -u COMPUTEMCP_SUDO_FAKEROOT_ACTIVE \\
    FAKEROOTDONTTRYCHOWN=1 \\
    /usr/bin/fakeroot /usr/sbin/dropbear -F -E -e -s -j -k \\
    -p 127.0.0.1:$PORT -P "$RUNTIME_DIR/dropbear.pid" \\
    -r /computemcp-identity/dropbear_ed25519_host_key
''' % (home,), 0o755)
print(":".join(account))
CONFIGURE
    if [ "$CONFIGURE_STATUS" -ne 0 ]; then
        return "$CONFIGURE_STATUS"
    fi
    install_authorized_key || return $?
    echo "Configured sandbox $SSH_USER account and authorized_keys." >&2
}

# Reject sandboxes created by an older runtime generation.  Old login/start
# wrappers ran every user process under a global libfakeroot preload; the
# current contract keeps only Dropbear's minimal fakeroot wrapper, cleans the
# login shell/SFTP/headless user paths and installs the sudo shim instead.
check_sandbox_runtime_contract() {
    local ROOT_PATH="$1" CONTRACT_FILE VALUE="" GUIDANCE=""
    CONTRACT_FILE="$ROOT_PATH/etc/computemcp/runtime-contract"
    if [ "${V2_ENV:-0}" = 1 ]; then
        GUIDANCE="remove the stale v2 deployment generation and rebuild it (a bundle update changes the build helper revision); v2 configure does not upgrade stale sandbox copies"
    else
        GUIDANCE="run configure to upgrade this legacy sandbox or rebuild it"
    fi
    if [ ! -f "$CONTRACT_FILE" ] || [ -L "$CONTRACT_FILE" ]; then
        echo "Sandbox runtime contract is missing in $ROOT_PATH; $GUIDANCE." >&2
        return 1
    fi
    VALUE="$(head -n 1 "$CONTRACT_FILE" 2>/dev/null || true)"
    if [ "$VALUE" != "$SANDBOX_RUNTIME_CONTRACT" ]; then
        echo "Sandbox runtime contract '$VALUE' in $ROOT_PATH is stale (expected '$SANDBOX_RUNTIME_CONTRACT'); $GUIDANCE." >&2
        return 1
    fi
    return 0
}

# --- Runtime instance helpers ----------------------------------------------
# The Dropbear port is chosen per job at start time (CONTAINER_PORT=0 asks for
# an ephemeral port) and published in the job state and in the per-job runtime
# directory bound into the instance.  This is what lets two jobs on one compute
# node coexist without sharing a port, PID file or startscript value.
pick_ephemeral_port() {
    python3 - <<'PYPORT'
import socket
with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    print(sock.getsockname()[1])
PYPORT
}

select_container_port() {
    if [ -z "${CONTAINER_PORT:-}" ] || [ "$CONTAINER_PORT" = 0 ]; then
        CONTAINER_PORT="$(pick_ephemeral_port)"
    fi
}

publish_runtime_port() {
    local RUNTIME_DIR="$1"
    mkdir -p "$RUNTIME_DIR"
    printf '%s\n' "$CONTAINER_PORT" > "$RUNTIME_DIR/container.port"
    chmod 600 "$RUNTIME_DIR/container.port"
    printf '%s\n' "$CONTAINER_PORT" > "$STATE/container.port.tmp.$$"
    mv -f "$STATE/container.port.tmp.$$" "$STATE/container.port"
}

setup_gpu_args() {
    GPU_ARGS=()
    if has_vendor nvidia; then
        GPU_ARGS+=(--nv)
    fi
    if has_vendor amd; then
        if host_has_char_device /dev/kfd; then
            # --rocm binds the host ROCm runtime libraries and GPU nodes; no
            # duplicate /dev/kfd or /dev/dri binds are added.
            GPU_ARGS+=(--rocm)
        else
            echo 'AMD selected but /dev/kfd is absent; skipping it.' >&2
        fi
    fi
    if has_vendor intel; then
        if host_has_dir /dev/dri; then
            GPU_ARGS+=(--bind /dev/dri)
        else
            echo 'Intel selected but /dev/dri is absent; skipping it.' >&2
        fi
    fi
}

check_port_free() {
    if command -v ss >/dev/null && [ -n "$(ss -H -ltn "sport = :$CONTAINER_PORT")" ]; then
        echo "STOP: port $CONTAINER_PORT is already in use." >&2
        exit 1
    fi
}

# Classify the named instance from one instance-list snapshot.  Sets
# APPTAINER_INSTANCE_STATE to listed, absent or unknown and
# APPTAINER_INSTANCE_LIST_RC to the list command status.  A list failure, a
# missing awk or any awk status other than 0 (found) / 1 (not found) yields
# unknown and a non-zero return, so callers fail closed instead of guessing.
classify_apptainer_instance() {
    local TARGET_NAME="$1" LIST_OUTPUT LIST_RC=0 AWK_RC=0
    APPTAINER_INSTANCE_STATE="unknown"
    APPTAINER_INSTANCE_LIST_RC=0
    LIST_OUTPUT="$(apptainer instance list)" || LIST_RC=$?
    APPTAINER_INSTANCE_LIST_RC="$LIST_RC"
    [ "$LIST_RC" -eq 0 ] || return 1
    command -v awk >/dev/null 2>&1 || return 1
    awk -v NAME="$TARGET_NAME" '$1 == NAME {FOUND=1} END {exit !FOUND}' <<< "$LIST_OUTPUT" ||
        AWK_RC=$?
    case "$AWK_RC" in
        0) APPTAINER_INSTANCE_STATE="listed" ;;
        1) APPTAINER_INSTANCE_STATE="absent" ;;
        *) return 1 ;;
    esac
    return 0
}

instance_exists() {
    # An unclassified instance list fails closed as already running.
    classify_apptainer_instance "$NAME" || return 0
    [ "$APPTAINER_INSTANCE_STATE" = listed ]
}

# Prove the named instance is absent on this node.  An unreadable instance list
# or a missing/failing awk (anything other than awk's "not found" status 1)
# fails closed.  Cleanup releases this job's own mount references only with
# this proof or a stop return of 0.
apptainer_instance_absent() {
    classify_apptainer_instance "$1" || return 1
    [ "$APPTAINER_INSTANCE_STATE" = absent ]
}

# Stop the named instance and report whether its absence is proven: a stop
# that returned 0, or a failed stop followed by an instance list without it.
apptainer_instance_stop_proven() {
    local STOP_RC=0
    apptainer instance stop "$1" >/dev/null 2>&1 || STOP_RC=$?
    [ "$STOP_RC" -eq 0 ] && return 0
    apptainer_instance_absent "$1"
}

clean_digest() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$CLEAN_IMAGE" | awk '{print $1}'
    else
        python3 - "$CLEAN_IMAGE" <<'PYDIGEST'
import hashlib
import sys
with open(sys.argv[1], "rb") as stream:
    print(hashlib.sha256(stream.read()).hexdigest())
PYDIGEST
    fi
}

record_clean_digest() {
    local DIGEST EXPECTED RECORDED
    DIGEST="$(clean_digest)"
    # An operator-pinned expected digest (COMPUTEMCP_IMAGE_DIGEST, with an
    # optional ``sha256:`` prefix) must match exactly: a mismatch means the
    # immutable base was swapped and the run must not continue silently.
    EXPECTED="$(printf '%s' "${COMPUTEMCP_IMAGE_DIGEST:-}" | tr 'A-F' 'a-f')"
    case "$EXPECTED" in
        sha256:*) EXPECTED="${EXPECTED#sha256:}" ;;
    esac
    if [ -n "$EXPECTED" ]; then
        if [ "$EXPECTED" != "$DIGEST" ]; then
            echo "Clean image digest mismatch for $CLEAN_IMAGE: expected $EXPECTED, got $DIGEST. Refusing to use a different base than the pinned digest." >&2
            exit 1
        fi
    elif [ -r "$STATE/image.digest" ]; then
        # Without a pin, compare against the digest recorded on first use and
        # warn when the base changed underneath the sandbox.
        RECORDED="$(head -n 1 "$STATE/image.digest" || true)"
        if [ -n "$RECORDED" ] && [ "$RECORDED" != "$DIGEST" ]; then
            echo "WARNING: clean image $CLEAN_IMAGE digest changed since it was recorded ($RECORDED -> $DIGEST); updating the record." >&2
        fi
    fi
    printf '%s\n' "$DIGEST" > "$STATE/image.digest.tmp.$$"
    mv -f "$STATE/image.digest.tmp.$$" "$STATE/image.digest"
    echo "Clean base $CLEAN_IMAGE digest $DIGEST" >&2
}

clean_configure() {
    if [ "$V2_ENV" = 1 ]; then
        v2_clean_configure
        return 0
    fi
    command -v apptainer >/dev/null
    v2_clean_base_digest "$CLEAN_IMAGE" "clean image" >/dev/null || exit 1
    record_clean_digest
    install_authorized_key
    echo "Configured clean base $CLEAN_IMAGE; digest recorded." >&2
}

validate_workspace_mount() {
    [ -n "${WORKSPACE_DIR:-}" ] || return 0
    case "${WORKSPACE_MODE:-}" in
        ro|rw) ;;
        *)
            echo "Invalid COMPUTEMCP_WORKSPACE_MODE: ${WORKSPACE_MODE:-}" >&2
            exit 2
            ;;
    esac
    python3 - "$WORKSPACE_DIR" "$STATE" "$HOST_HOME" "${STORAGE_ROOT:-}" \
        "${WRITABLE_SANDBOX:-}" "${ENVIRONMENT_DIR:-}" "${IMAGE_DIR:-}" \
        "${COMPUTEMCP_BUNDLE_DIR:-}" <<'PYWS'
import os
import re
import stat
import sys

workspace, state, host_home, storage, writable, envdir, imagedir, bundledir = sys.argv[1:9]
PATH_RE = re.compile(r"^/[A-Za-z0-9._/@+=-]*\Z")


def fail(message):
    sys.stderr.write("invalid workspace mount: %s\n" % message)
    raise SystemExit(2)


if (
    not workspace
    or len(workspace) > 1024
    or not workspace.startswith("/")
    or not PATH_RE.match(workspace)
    or workspace == "/"
    or workspace.endswith("/")
    or "//" in workspace
    or any(part in ("", ".", "..") for part in workspace.split("/")[1:])
):
    fail("unsafe path")
parts = workspace.split("/")[1:]
workspaces_index = None
if len(parts) >= 2 and parts[-2] == "workspaces" and parts[-1] == "shared":
    workspaces_index = len(parts) - 2
elif (
    len(parts) >= 3
    and parts[-3] == "workspaces"
    and parts[-2] == "agents"
):
    workspaces_index = len(parts) - 3
if workspaces_index is not None:
    current = ""
    for index, part in enumerate(parts):
        current += "/" + part
        if index < workspaces_index:
            continue
        try:
            st = os.lstat(current)
        except OSError:
            fail("path is missing")
        if stat.S_ISLNK(st.st_mode):
            fail("symlink component")
else:
    try:
        st = os.lstat(workspace)
    except OSError:
        fail("path is missing")
    if stat.S_ISLNK(st.st_mode):
        fail("symlink component")
if not os.path.isdir(workspace):
    fail("not a directory")
uid = os.getuid()
st = os.lstat(workspace)
if st.st_uid != uid:
    fail("unexpected owner")
if stat.S_IMODE(st.st_mode) & 0o022:
    fail("workspace is group/world writable")
try:
    workspace_real = os.path.realpath(workspace)
except OSError:
    fail("path is not canonical")


def contains(base, path):
    if not base:
        return False
    if base == "/":
        return path.startswith("/")
    return path == base or path.startswith(base + "/")


workspace_paths = {workspace, workspace_real}
for other in (state, host_home, storage, writable, envdir, imagedir, bundledir):
    if not other:
        continue
    try:
        other_real = os.path.realpath(other)
    except OSError:
        other_real = other
    for left in workspace_paths:
        for right in {other, other_real}:
            if contains(right, left) or contains(left, right):
                fail("overlaps a protected path")
PYWS
}

workspace_start_mounts() {
    WORKSPACE_START_BIND=()
    WORKSPACE_DOCKER_MOUNT=()
    [ -n "${WORKSPACE_DIR:-}" ] || return 0
    validate_workspace_mount
    if [ "${WORKSPACE_MODE:-}" = ro ]; then
        WORKSPACE_START_BIND=(--bind "$WORKSPACE_DIR:/computemcp/workspace:ro")
        WORKSPACE_DOCKER_MOUNT=(--mount "type=bind,src=$WORKSPACE_DIR,dst=/computemcp/workspace,readonly")
    else
        WORKSPACE_START_BIND=(--bind "$WORKSPACE_DIR:/computemcp/workspace")
        WORKSPACE_DOCKER_MOUNT=(--mount "type=bind,src=$WORKSPACE_DIR,dst=/computemcp/workspace")
    fi
}

# Data-directory mounts.  The trusted provisioning helper writes the validated
# mount plan; this loader re-validates the plan, every source directory and
# every destination immediately before the runtime argv is constructed.  It is
# intentionally separate from validate_workspace_mount: research directories
# may be group-owned or group-writable.  Paths are transported as argv arrays
# (never eval or whitespace splitting), and Docker binds use ``--mount`` rather
# than ``-v`` so a missing source is never auto-created.
inspect_data_destinations_with_runtime() {
    local KIND="$1" IMAGE="$2"
    local INSPECT_SCRIPT
    INSPECT_SCRIPT='
for p in "$@"; do
  rest="${p#/}"
  cur=""
  conflict=""
  while [ -n "$rest" ]; do
    comp="${rest%%/*}"
    if [ "$comp" = "$rest" ]; then rest=""; else rest="${rest#*/}"; fi
    cur="$cur/$comp"
    if [ -L "$cur" ]; then conflict=symlink; break; fi
    if [ -e "$cur" ]; then
      if [ ! -d "$cur" ]; then conflict=not_directory; break; fi
      if [ -z "$rest" ]; then
        found=0
        for item in "$cur"/* "$cur"/.[!.]* "$cur"/..?*; do
          if [ -e "$item" ] || [ -L "$item" ]; then found=1; break; fi
        done
        [ "$found" = 0 ] || conflict=non_empty_directory
      fi
    else
      break
    fi
  done
  if [ -n "$conflict" ]; then printf "%s\t%s\n" "$conflict" "$p"; fi
done
'
    local TIMEOUT="${COMPUTEMCP_DATA_INSPECT_TIMEOUT:-30}"
    if ! { [[ "$TIMEOUT" =~ ^[0-9]+$ ]] && (( TIMEOUT >= 1 && TIMEOUT <= 300 )); }; then
        TIMEOUT=30
    fi
    local OUTPUT RC=0
    if [ "$KIND" = docker ]; then
        if command -v timeout >/dev/null 2>&1; then
            OUTPUT="$(timeout "$TIMEOUT" "${DOCKER_CMD[@]}" run --rm --network none \
                ${PODMAN_ARGS[@]+"${PODMAN_ARGS[@]}"} \
                --entrypoint /bin/sh "$IMAGE" -c "$INSPECT_SCRIPT" \
                computemcp-inspect "${DATA_MOUNT_PATHS[@]}")" || RC=$?
        else
            OUTPUT="$("${DOCKER_CMD[@]}" run --rm --network none \
                ${PODMAN_ARGS[@]+"${PODMAN_ARGS[@]}"} \
                --entrypoint /bin/sh "$IMAGE" -c "$INSPECT_SCRIPT" \
                computemcp-inspect "${DATA_MOUNT_PATHS[@]}")" || RC=$?
        fi
    else
        if command -v timeout >/dev/null 2>&1; then
            OUTPUT="$(timeout "$TIMEOUT" apptainer exec --fakeroot \
                --no-mount "home,cwd,hostfs,bind-paths" --cleanenv \
                "$IMAGE" /bin/sh -c "$INSPECT_SCRIPT" \
                computemcp-inspect "${DATA_MOUNT_PATHS[@]}")" || RC=$?
        else
            OUTPUT="$(apptainer exec --fakeroot \
                --no-mount "home,cwd,hostfs,bind-paths" --cleanenv \
                "$IMAGE" /bin/sh -c "$INSPECT_SCRIPT" \
                computemcp-inspect "${DATA_MOUNT_PATHS[@]}")" || RC=$?
        fi
    fi
    if [ "$RC" -ne 0 ]; then
        echo "data mount rejected [mount_path_conflict]: could not verify container destinations in $IMAGE" >&2
        exit 2
    fi
    local CONFLICT DEST
    while IFS=$'\t' read -r CONFLICT DEST; do
        [ -n "$CONFLICT" ] || continue
        echo "data mount rejected [mount_path_conflict]: destination $DEST conflicts with existing image content ($CONFLICT)" >&2
        exit 2
    done <<< "$OUTPUT"
}

validate_data_mount_destinations() {
    [ "${#DATA_MOUNT_PATHS[@]}" -gt 0 ] || return 0
    if [ "${RUNTIME:-}" = apptainer ]; then
        if [ "${ROOT_MODE:-fakeroot}" = clean ]; then
            local INSPECT_IMAGE=""
            if [ "${V2_ENV:-0}" = 1 ]; then
                if [ -n "${IMAGE_DIR:-}" ] && [ -f "$IMAGE_DIR/base.sif" ] && [ ! -L "$IMAGE_DIR/base.sif" ]; then
                    INSPECT_IMAGE="$IMAGE_DIR/base.sif"
                fi
            elif [ -n "${CLEAN_IMAGE:-}" ] && [ -f "$CLEAN_IMAGE" ] && [ ! -L "$CLEAN_IMAGE" ]; then
                INSPECT_IMAGE="$CLEAN_IMAGE"
            fi
            if [ -n "$INSPECT_IMAGE" ]; then
                inspect_data_destinations_with_runtime apptainer "$INSPECT_IMAGE"
            fi
            return 0
        fi
        local SURFACES=()
        local SURFACE_FLAGS=()
        local SURFACE ALLOW_NONEMPTY
        for SURFACE in "${SANDBOX:-}" "${WRITABLE_SANDBOX:-}"; do
            [ -n "$SURFACE" ] || continue
            if [ -d "$SURFACE" ] && [ ! -L "$SURFACE" ]; then
                SURFACES+=("$SURFACE")
                ALLOW_NONEMPTY=0
                if [ "${V2_ENV:-0}" != 1 ]; then
                    ALLOW_NONEMPTY=1
                elif [ "$SURFACE" = "${WRITABLE_SANDBOX:-}" ]; then
                    ALLOW_NONEMPTY=1
                fi
                SURFACE_FLAGS+=("$ALLOW_NONEMPTY")
            fi
        done
        if [ "${#SURFACES[@]}" -eq 0 ]; then
            return 0
        fi
        python3 - "${#SURFACES[@]}" "${SURFACES[@]}" "${SURFACE_FLAGS[@]}" \
            "${DATA_MOUNT_PATHS[@]}" <<'PYDATASURFACE'
import os
import stat
import sys

count = int(sys.argv[1])
surfaces = sys.argv[2:2 + count]
flags = sys.argv[2 + count:2 + 2 * count]
destinations = sys.argv[2 + 2 * count:]


def fail(conflict, destination, surface):
    sys.stderr.write(
        "data mount rejected [mount_path_conflict]: destination %s conflicts "
        "with existing sandbox content (%s in %s)\n"
        % (destination, conflict, surface)
    )
    raise SystemExit(2)


for destination in destinations:
    parts = destination.split("/")[1:]
    for surface, flag in zip(surfaces, flags):
        allow_nonempty_leaf = flag == "1"
        try:
            surface_stat = os.lstat(surface)
        except OSError:
            fail("unreadable", destination, surface)
        if stat.S_ISLNK(surface_stat.st_mode) or not stat.S_ISDIR(surface_stat.st_mode):
            fail("not_directory", destination, surface)
        surface_dev = surface_stat.st_dev
        current = surface
        for index, part in enumerate(parts):
            current = current + "/" + part
            try:
                st = os.lstat(current)
            except FileNotFoundError:
                break
            except OSError:
                fail("unreadable", destination, surface)
            if st.st_dev != surface_dev:
                fail("filesystem_boundary", destination, surface)
            if stat.S_ISLNK(st.st_mode):
                fail("symlink", destination, surface)
            last = index == len(parts) - 1
            if last:
                if stat.S_ISREG(st.st_mode):
                    if allow_nonempty_leaf:
                        break
                    fail("not_directory", destination, surface)
                if not stat.S_ISDIR(st.st_mode):
                    fail("not_directory", destination, surface)
                try:
                    with os.scandir(current) as entries:
                        if next(entries, None) is not None and not allow_nonempty_leaf:
                            fail("non_empty_directory", destination, surface)
                except OSError:
                    fail("unreadable", destination, surface)
            elif not stat.S_ISDIR(st.st_mode):
                fail("not_directory", destination, surface)
PYDATASURFACE
        return 0
    fi
    if [ "${RUNTIME:-}" = docker ] || [ "${RUNTIME:-}" = podman ]; then
        if "${DOCKER_CMD[@]}" image inspect "$DOCKER_IMAGE" >/dev/null 2>&1; then
            inspect_data_destinations_with_runtime docker "$DOCKER_IMAGE"
        fi
    fi
}

load_data_mounts() {
    DATA_START_BIND=()
    DATA_DOCKER_MOUNT=()
    DATA_MOUNT_PATHS=()
    DATA_MOUNT_SOURCES=()
    DATA_MOUNT_ACCESS=()
    DATA_MOUNT_EXPECTED_DEVID=()
    DATA_MOUNT_ESCAPED=()
    VERIFY_RECORDS=()
    DATA_VERIFY_SH=""
    local PLAN_FILE="${COMPUTEMCP_DATA_PLAN_FILE:-}"
    [ -n "$PLAN_FILE" ] || return 0
    local MOUNT_LINES
    MOUNT_LINES="$(python3 - "$PLAN_FILE" "$SSH_USER" "${WORKSPACE_DIR:-}" \
        "${WORKSPACE_MODE:-rw}" "${HOST_HOME:-}" <<'PYDATA_MOUNTS'
import hashlib
import json
import math
import os
import re
import stat
import sys
import time
import unicodedata

plan_path, ssh_user, workspace_dir, workspace_mode, host_home = sys.argv[1:6]
JOB_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
LEASE_KEYS = frozenset(
    {
        "version",
        "job_id",
        "deployment_generation",
        "plan_digest",
        "issued_at",
        "expires_at",
        "consumed_at",
    }
)

MAX_PLAN_BYTES = 65536
MAX_MOUNTS = 32
PATH_MAX_BYTES = 1024
DATA_ID_RE = re.compile(r"^data_[A-Za-z0-9_-]{16,64}\Z")
GRANT_ID_RE = re.compile(r"^dgrant_[A-Za-z0-9_-]{16,64}\Z")
DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}\Z")
USER_RE = re.compile(r"^[a-z_][a-z0-9_-]*\Z")
MOUNT_KEYS = frozenset(
    {
        "handle",
        "grant_id",
        "native_path",
        "mount_path",
        "access",
        "resource_revision",
        "grant_revision",
    }
)
PLAN_KEYS = frozenset({"plan_digest", "shared", "mounts", "handles", "audience"})
PROTECTED_DESTINATIONS = (
    "/computemcp",
    "/computemcp/workspace",
    "/computemcp-identity",
    "/computemcp-runtime",
    "/proc",
    "/sys",
    "/dev",
    "/etc",
    "/usr",
    "/bin",
    "/sbin",
    "/lib",
    "/lib32",
    "/lib64",
    "/libx32",
    "/run",
    "/tmp",
    "/boot",
    "/var",
    "/opt",
    "/root",
)


def die(code, message):
    sys.stderr.write("data mount rejected [%s]: %s\n" % (code, message))
    raise SystemExit(2)


def has_control(value):
    for ch in value:
        if ord(ch) < 0x20 or ord(ch) == 0x7F:
            return True
        if unicodedata.category(ch) == "Cc":
            return True
    return False


def normalize_path(value, what, allow_root=False):
    if not isinstance(value, str) or not value:
        die("data_source_invalid", "%s must be a non-empty string" % what)
    if value[0] == "-" or value[0].isspace():
        die("data_source_invalid", "%s must not start with whitespace or an option marker" % what)
    if has_control(value):
        die("data_source_invalid", "%s contains control characters" % what)
    try:
        encoded = value.encode("utf-8")
    except UnicodeEncodeError:
        die("data_source_invalid", "%s is not valid UTF-8" % what)
    if len(encoded) > PATH_MAX_BYTES:
        die("data_source_invalid", "%s is too long" % what)
    if not value.startswith("/"):
        die("data_source_invalid", "%s must be absolute" % what)
    if "//" in value:
        die("data_source_invalid", "%s contains duplicate separators" % what)
    if "," in value or ":" in value:
        die("data_source_invalid", "%s contains bind delimiter characters" % what)
    if value == "/":
        if allow_root:
            return "/"
        die("data_source_invalid", "%s must not be the root path" % what)
    if value.endswith("/"):
        value = value[:-1]
    if "//" in value:
        die("data_source_invalid", "%s contains duplicate separators" % what)
    for component in value[1:].split("/"):
        if component in ("", ".", ".."):
            die("data_source_invalid", "%s contains an invalid component" % what)
    return value


def contains_path(base, path):
    if base == "/":
        return path.startswith("/") and path != "/"
    return path == base or path.startswith(base + "/")


def paths_overlap(first, second):
    if first == second:
        return True
    return contains_path(first, second) or contains_path(second, first)


def reject_duplicate_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def reject_constant(value):
    raise ValueError("non-finite JSON number")


def load_json_bytes(raw):
    try:
        text = raw.decode("utf-8")
        return json.loads(
            text,
            object_pairs_hook=reject_duplicate_keys,
            parse_constant=reject_constant,
        )
    except (UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
        die("data_source_invalid", "invalid JSON document: %s" % exc)


def read_plan(path):
    try:
        lst = os.lstat(path)
    except FileNotFoundError:
        die("data_source_missing", "data plan file is missing")
    except OSError as exc:
        die("data_source_invalid", "data plan is inaccessible: %s" % exc)
    if stat.S_ISLNK(lst.st_mode) or not stat.S_ISREG(lst.st_mode):
        die("data_source_invalid", "data plan is not a regular file")
    if lst.st_size > MAX_PLAN_BYTES:
        die("data_source_invalid", "data plan is too large")
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except OSError as exc:
        die("data_source_invalid", "data plan cannot be opened safely: %s" % exc)
    try:
        fst = os.fstat(fd)
        if not stat.S_ISREG(fst.st_mode) or fst.st_size > MAX_PLAN_BYTES:
            die("data_source_invalid", "data plan is not a bounded regular file")
        chunks = []
        total = 0
        while True:
            chunk = os.read(fd, min(8192, MAX_PLAN_BYTES + 1 - total))
            if not chunk:
                break
            total += len(chunk)
            if total > MAX_PLAN_BYTES:
                die("data_source_invalid", "data plan is too large")
            chunks.append(chunk)
        return b"".join(chunks)
    finally:
        os.close(fd)


def decode_mountinfo_field(value):
    def repl(match):
        return chr(int(match.group(1), 8))

    return re.sub(r"\\([0-7]{3})", repl, value)


def encode_mountinfo_field(value):
    return (
        value.replace("\\", "\\134")
        .replace(" ", "\\040")
        .replace("\t", "\\011")
        .replace("\n", "\\012")
    )


def nested_mountpoints(source):
    try:
        with open("/proc/self/mountinfo", "r", encoding="utf-8", errors="replace") as stream:
            lines = stream.read(4 * 1024 * 1024).splitlines()
    except OSError as exc:
        die("data_source_unavailable", "cannot read /proc/self/mountinfo: %s" % exc)
    found = []
    for line in lines:
        fields = line.split()
        if len(fields) < 5:
            continue
        mount_point = os.path.normpath(decode_mountinfo_field(fields[4]))
        if mount_point == source:
            continue
        if contains_path(source, mount_point):
            found.append(mount_point)
    return found


def validate_source(source, access):
    try:
        lst = os.lstat(source)
    except FileNotFoundError:
        die("data_source_missing", "source directory is missing: %s" % source)
    except OSError as exc:
        die("data_source_unavailable", "source directory is inaccessible: %s (%s)" % (source, exc))
    if stat.S_ISLNK(lst.st_mode):
        die("data_source_changed", "source root must not be a symlink: %s" % source)
    if not stat.S_ISDIR(lst.st_mode):
        die("data_source_not_directory", "source is not a directory: %s" % source)
    try:
        real = os.path.realpath(source)
    except OSError:
        die("data_source_changed", "source canonical path cannot be resolved: %s" % source)
    if real != source:
        die("data_source_changed", "source is not canonical: %s" % source)
    if not os.access(source, os.R_OK | os.X_OK):
        die("data_source_unavailable", "source directory is not readable and searchable: %s" % source)
    if access == "rw" and not os.access(source, os.W_OK | os.X_OK):
        die("data_source_unavailable", "source directory is not writable and searchable for rw access: %s" % source)
    # Intermediate ancestors may be owned by other users, use permissive
    # modes or contain symlinks; on shared HPC storage path replacement risk is
    # accepted.  Only the final canonical source root is validated here.
    nested = nested_mountpoints(source)
    if nested:
        die("data_source_unavailable", "source contains a nested mountpoint: %s" % nested[0])


def validate_plan(plan):
    if not isinstance(plan, dict):
        die("data_source_invalid", "data plan must be a JSON object")
    if set(plan) != PLAN_KEYS:
        die("data_source_invalid", "data plan has unexpected or missing fields")
    plan_digest = plan["plan_digest"]
    if not isinstance(plan_digest, str) or not DIGEST_RE.fullmatch(plan_digest):
        die("data_source_invalid", "plan_digest must be a sha256 digest")
    shared = plan["shared"]
    if not isinstance(shared, bool):
        die("data_source_invalid", "shared must be a boolean")
    mounts = plan["mounts"]
    if not isinstance(mounts, list) or not (1 <= len(mounts) <= MAX_MOUNTS):
        die("data_source_invalid", "plan mounts must contain 1..32 entries")
    normalized = []
    for index, mount in enumerate(mounts):
        if not isinstance(mount, dict) or set(mount) != MOUNT_KEYS:
            die("data_source_invalid", "mount %d has unexpected or missing fields" % index)
        handle = mount["handle"]
        grant_id = mount["grant_id"]
        if not isinstance(handle, str) or not DATA_ID_RE.fullmatch(handle):
            die("data_source_invalid", "mount %d has an invalid handle" % index)
        if not isinstance(grant_id, str) or not GRANT_ID_RE.fullmatch(grant_id):
            die("data_source_invalid", "mount %d has an invalid grant_id" % index)
        access = mount["access"]
        if access not in ("ro", "rw"):
            die("data_source_invalid", "mount %d has an invalid access mode" % index)
        native = normalize_path(mount["native_path"], "native_path")
        destination = normalize_path(mount["mount_path"], "mount_path")
        resource_revision = mount["resource_revision"]
        grant_revision = mount["grant_revision"]
        for label, value in (
            ("resource_revision", resource_revision),
            ("grant_revision", grant_revision),
        ):
            if (
                isinstance(value, bool)
                or not isinstance(value, int)
                or value < 1
                or value > 2**63 - 1
            ):
                die("data_source_invalid", "mount %d has an invalid %s" % (index, label))
        normalized.append(
            {
                "handle": handle,
                "grant_id": grant_id,
                "native_path": native,
                "mount_path": destination,
                "access": access,
                "resource_revision": resource_revision,
                "grant_revision": grant_revision,
            }
        )
    handles = [item["handle"] for item in normalized]
    if handles != sorted(handles) or len(set(handles)) != len(handles):
        die("data_source_invalid", "plan handles must be sorted and unique")
    declared = plan["handles"]
    if (
        not isinstance(declared, list)
        or any(not isinstance(item, str) for item in declared)
        or declared != handles
    ):
        die("data_source_invalid", "plan handles do not match mounts")
    audience = plan["audience"]
    if (
        not isinstance(audience, list)
        or any(
            not isinstance(item, str) or not item or len(item) > 256
            for item in audience
        )
        or audience != sorted(audience)
        or len(set(audience)) != len(audience)
    ):
        die("data_source_invalid", "plan audience must be sorted and unique")
    if not shared and audience:
        die("data_source_invalid", "private plan must not carry an audience")
    mount_payloads = []
    for item in normalized:
        if shared:
            mount_payloads.append(
                {
                    "handle": item["handle"],
                    "native_path": item["native_path"],
                    "mount_path": item["mount_path"],
                    "access": item["access"],
                    "resource_revision": item["resource_revision"],
                }
            )
        else:
            mount_payloads.append(item)
    payload = {
        "handles": handles,
        "mounts": mount_payloads,
        "shared": shared,
        "audience": audience,
    }
    expected = "sha256:" + hashlib.sha256(
        json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("utf-8")
    ).hexdigest()
    if plan_digest != expected:
        die("data_source_invalid", "plan_digest does not match the plan contents")
    for i, first in enumerate(normalized):
        for second in normalized[i + 1:]:
            if paths_overlap(first["mount_path"], second["mount_path"]):
                die("mount_path_conflict", "selected mount destinations overlap")
            if (
                paths_overlap(first["native_path"], second["native_path"])
                and first["access"] != second["access"]
            ):
                die("mount_path_conflict", "overlapping sources use contradictory access modes")
    return plan_digest, shared, normalized


if not plan_path or not plan_path.startswith("/") or has_control(plan_path):
    die("data_source_invalid", "data plan path is invalid")
if not isinstance(ssh_user, str) or not USER_RE.fullmatch(ssh_user) or ssh_user == "root":
    die("data_source_invalid", "container user is invalid")

_plan_digest, _shared, mounts = validate_plan(load_json_bytes(read_plan(plan_path)))


def validate_consumed_activation_lease(expected_digest):
    if os.environ.get("COMPUTEMCP_DATA_ACTIVATION_LEASE_REQUIRED") != "1":
        return
    lease_path = os.path.join(os.path.dirname(plan_path), "data-activation-consumed.json")
    try:
        lst = os.lstat(lease_path)
    except OSError as exc:
        die("data_activation_invalid", "consumed activation lease is missing or inaccessible: %s" % exc)
    if stat.S_ISLNK(lst.st_mode) or not stat.S_ISREG(lst.st_mode):
        die("data_activation_invalid", "consumed activation lease is not a regular file")
    if lst.st_uid != os.getuid() or stat.S_IMODE(lst.st_mode) & 0o077:
        die("data_activation_invalid", "consumed activation lease has unsafe owner or mode")
    if lst.st_size <= 0 or lst.st_size > 4096:
        die("data_activation_invalid", "consumed activation lease size is invalid")
    try:
        fd = os.open(lease_path, os.O_RDONLY | os.O_NOFOLLOW)
    except OSError as exc:
        die("data_activation_invalid", "consumed activation lease cannot be opened safely: %s" % exc)
    try:
        fst = os.fstat(fd)
        if (
            not stat.S_ISREG(fst.st_mode)
            or fst.st_uid != os.getuid()
            or stat.S_IMODE(fst.st_mode) & 0o077
            or fst.st_size <= 0
            or fst.st_size > 4096
        ):
            die("data_activation_invalid", "consumed activation lease changed during validation")
        raw = os.read(fd, 4097)
    finally:
        os.close(fd)
    try:
        doc = json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=reject_duplicate_keys,
            parse_constant=reject_constant,
        )
    except (UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
        die("data_activation_invalid", "consumed activation lease is invalid JSON: %s" % exc)
    if not isinstance(doc, dict) or set(doc) != LEASE_KEYS:
        die("data_activation_invalid", "consumed activation lease has an invalid shape")
    if type(doc.get("version")) is not int or doc.get("version") != 1:
        die("data_activation_invalid", "consumed activation lease version is invalid")
    job_id = os.environ.get("COMPUTEMCP_JOB_ID", "")
    generation = os.environ.get("COMPUTEMCP_DEPLOYMENT_GENERATION", "")
    if (
        not isinstance(doc.get("job_id"), str)
        or not JOB_ID_RE.fullmatch(doc["job_id"])
        or doc["job_id"] != job_id
    ):
        die("data_activation_invalid", "consumed activation lease job identity mismatch")
    if (
        type(doc.get("deployment_generation")) is not int
        or doc["deployment_generation"] < 0
        or not re.fullmatch(r"[0-9]{1,18}", generation or "")
        or doc["deployment_generation"] != int(generation)
    ):
        die("data_activation_invalid", "consumed activation lease generation mismatch")
    if doc.get("plan_digest") != expected_digest:
        die("data_activation_invalid", "consumed activation lease plan digest mismatch")
    for label in ("issued_at", "expires_at", "consumed_at"):
        value = doc.get(label)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            die("data_activation_invalid", "consumed activation lease %s is invalid" % label)
    if doc["expires_at"] < doc["issued_at"]:
        die("data_activation_invalid", "consumed activation lease expiry precedes issuance")
    if doc["expires_at"] < time.time():
        die("data_activation_expired", "consumed activation lease expired while waiting for the writable-sandbox lock")


validate_consumed_activation_lease(_plan_digest)

other_binds = []
if host_home:
    other_binds.append((normalize_path(host_home, "host home", allow_root=True), "rw"))
if workspace_dir:
    if workspace_mode not in ("ro", "rw"):
        die("data_source_invalid", "workspace access mode is invalid")
    other_binds.append(
        (normalize_path(workspace_dir, "workspace dir", allow_root=True), workspace_mode)
    )

managed_homes = ("/root", "/home/" + ssh_user)
for mount in mounts:
    destination = mount["mount_path"]
    for protected in PROTECTED_DESTINATIONS:
        if paths_overlap(destination, protected):
            die("mount_path_conflict", "destination overlaps protected container path %s" % protected)
    for home in managed_homes:
        if paths_overlap(destination, home):
            die("mount_path_conflict", "destination overlaps managed container home %s" % home)
    for source, access in other_binds:
        if paths_overlap(mount["native_path"], source) and (
            mount["access"] != access
            or (mount["access"] == "ro" and access == "rw")
        ):
            die("mount_path_conflict", "mount source overlaps another bind with a contradictory mode")

for mount in mounts:
    validate_source(mount["native_path"], mount["access"])
    source_stat = os.lstat(mount["native_path"])
    sys.stdout.write(
        "%s\t%s\t%s\t%d:%d\t%s\n"
        % (
            mount["access"],
            mount["native_path"],
            mount["mount_path"],
            int(source_stat.st_dev),
            int(source_stat.st_ino),
            encode_mountinfo_field(mount["mount_path"]),
        )
    )
PYDATA_MOUNTS
)"
    local ACCESS SRC DST EXPECTED ESCAPED
    while IFS=$'\t' read -r ACCESS SRC DST EXPECTED ESCAPED; do
        [ -n "$ACCESS" ] || continue
        case "$ACCESS" in
            ro)
                DATA_START_BIND+=(--bind "$SRC:$DST:ro")
                DATA_DOCKER_MOUNT+=(--mount "type=bind,src=$SRC,dst=$DST,readonly")
                ;;
            rw)
                DATA_START_BIND+=(--bind "$SRC:$DST")
                DATA_DOCKER_MOUNT+=(--mount "type=bind,src=$SRC,dst=$DST")
                ;;
            *)
                echo "data mount rejected [data_source_invalid]: invalid mount mode" >&2
                exit 2
                ;;
        esac
        DATA_MOUNT_PATHS+=("$DST")
        DATA_MOUNT_SOURCES+=("$SRC")
        DATA_MOUNT_ACCESS+=("$ACCESS")
        DATA_MOUNT_EXPECTED_DEVID+=("$EXPECTED")
        DATA_MOUNT_ESCAPED+=("$ESCAPED")
        VERIFY_RECORDS+=("$ACCESS" "$EXPECTED" "$DST" "$ESCAPED")
    done <<< "$MOUNT_LINES"
    if [ "${#DATA_MOUNT_PATHS[@]}" -eq 0 ]; then
        echo "data mount rejected [data_source_invalid]: data plan contains no mounts" >&2
        exit 2
    fi
    DATA_VERIFY_SH="$(data_mount_verify_script_content)"
    validate_data_mount_destinations
}

# POSIX shell verifier for active data bind mounts.  The host passes records
# as argv groups (access, expected source dev:ino, raw destination, mountinfo
# escaped destination); in exec mode the next arguments are the working
# directory and the user command.  It fails closed when mountinfo or stat is
# unavailable, when the mountpoint is absent/duplicated, when access differs,
# or when the destination inode is not the validated host source directory.
data_mount_verify_script_content() {
    cat <<'DATA_VERIFY_SH'
#!/bin/sh
set -eu
VERIFY_SAVED_LD_SET=0
VERIFY_SAVED_LD=""
if [ "${LD_LIBRARY_PATH+x}" = x ]; then
    VERIFY_SAVED_LD_SET=1
    VERIFY_SAVED_LD="$LD_LIBRARY_PATH"
fi
unset LD_LIBRARY_PATH LD_PRELOAD LD_AUDIT LD_DEBUG 2>/dev/null || true
if [ "$#" -lt 2 ]; then
    echo 'data mount rejected [mount_verify_unavailable]: invalid mount verifier invocation' >&2
    exit 2
fi
VERIFY_MODE="$1"
VERIFY_COUNT="$2"
shift 2
case "$VERIFY_MODE" in
    verify|exec) ;;
    *)
        echo 'data mount rejected [mount_verify_unavailable]: invalid mount verifier mode' >&2
        exit 2
        ;;
esac
case "$VERIFY_COUNT" in
    ''|*[!0-9]*)
        echo 'data mount rejected [mount_verify_unavailable]: invalid mount count' >&2
        exit 2
        ;;
esac
if [ "$VERIFY_COUNT" -lt 1 ] || [ "$VERIFY_COUNT" -gt 32 ]; then
    echo 'data mount rejected [mount_verify_unavailable]: invalid mount count' >&2
    exit 2
fi
VERIFY_NEEDED=$((VERIFY_COUNT * 4))
if [ "$#" -lt "$VERIFY_NEEDED" ]; then
    echo 'data mount rejected [mount_verify_unavailable]: incomplete mount verification records' >&2
    exit 2
fi
if ! command -v stat >/dev/null 2>&1; then
    echo 'data mount rejected [mount_verify_unavailable]: stat is unavailable' >&2
    exit 2
fi
if [ ! -r /proc/self/mountinfo ]; then
    echo 'data mount rejected [mount_verify_unavailable]: /proc/self/mountinfo is unavailable' >&2
    exit 2
fi
# Diagnostic helpers run on a minimal image and must never abort the verifier:
# only shell builtins flatten and truncate the collected text, and directory
# listing stops after a bounded prefix when find/head or ls/head/dd exist.
verify_diag_flatten() {
    VERIFY_DIAG_RESULT=""
    VERIFY_DIAG_REST="$VERIFY_DIAG_INPUT"
    while [ -n "$VERIFY_DIAG_REST" ] && [ "${#VERIFY_DIAG_RESULT}" -lt "$VERIFY_DIAG_LIMIT" ]; do
        case "$VERIFY_DIAG_REST" in
            *'
'*)
                VERIFY_DIAG_LINE="${VERIFY_DIAG_REST%%
*}"
                VERIFY_DIAG_REST="${VERIFY_DIAG_REST#*
}"
                VERIFY_DIAG_RESULT="${VERIFY_DIAG_RESULT}${VERIFY_DIAG_LINE} "
                ;;
            *)
                VERIFY_DIAG_RESULT="${VERIFY_DIAG_RESULT}${VERIFY_DIAG_REST}"
                VERIFY_DIAG_REST=""
                ;;
        esac
    done
    VERIFY_DIAG_RESULT="$(printf "%.${VERIFY_DIAG_LIMIT}s" "$VERIFY_DIAG_RESULT")"
}
verify_read_parent_entries() {
    VERIFY_FAIL_PARENT_ENTRIES=""
    if [ ! -r "$1" ] || [ ! -x "$1" ]; then
        return 0
    fi
    VERIFY_DIAG_LISTING=""
    if command -v find >/dev/null 2>&1 && command -v head >/dev/null 2>&1; then
        VERIFY_DIAG_LISTING="$(
            (cd "$1" 2>/dev/null && find . -mindepth 1 -maxdepth 1 -print 2>/dev/null) |
                head -c 512
        )" || VERIFY_DIAG_LISTING=""
    elif command -v ls >/dev/null 2>&1 && command -v head >/dev/null 2>&1; then
        VERIFY_DIAG_LISTING="$(ls -A -- "$1" 2>/dev/null | head -c 512)" || VERIFY_DIAG_LISTING=""
    elif command -v ls >/dev/null 2>&1 && command -v dd >/dev/null 2>&1; then
        VERIFY_DIAG_LISTING="$(ls -A -- "$1" 2>/dev/null | dd bs=512 count=1 2>/dev/null)" || VERIFY_DIAG_LISTING=""
    fi
    VERIFY_DIAG_INPUT="$VERIFY_DIAG_LISTING"
    VERIFY_DIAG_LIMIT=512
    verify_diag_flatten
    VERIFY_FAIL_PARENT_ENTRIES="$VERIFY_DIAG_RESULT"
}
VERIFY_INDEX=0
while [ "$VERIFY_INDEX" -lt "$VERIFY_COUNT" ]; do
    VERIFY_ACCESS="$1"
    VERIFY_EXPECTED="$2"
    VERIFY_DEST="$3"
    VERIFY_ESCAPED="$4"
    shift 4
    if [ -z "$VERIFY_DEST" ] || [ -z "$VERIFY_ESCAPED" ] || [ -z "$VERIFY_EXPECTED" ]; then
        echo 'data mount rejected [mount_verify_unavailable]: empty mount verification record' >&2
        exit 2
    fi
    case "$VERIFY_ACCESS" in
        ro|rw) ;;
        *)
            echo 'data mount rejected [mount_verify_unavailable]: invalid mount access record' >&2
            exit 2
            ;;
    esac
    case "$VERIFY_EXPECTED" in
        *[!0-9:]*|''|:*|*:|*:*:*)
            echo 'data mount rejected [mount_verify_unavailable]: invalid expected source identity' >&2
            exit 2
            ;;
    esac
    VERIFY_MATCH_COUNT=0
    VERIFY_MATCH_OPTS=""
    while IFS=' ' read -r VF1 VF2 VF3 VF4 VERIFY_MP VERIFY_OPTS VF_REST; do
        if [ -z "${VERIFY_MP:-}" ] || [ -z "${VERIFY_OPTS:-}" ]; then
            continue
        fi
        if [ "$VERIFY_MP" = "$VERIFY_ESCAPED" ]; then
            VERIFY_MATCH_COUNT=$((VERIFY_MATCH_COUNT + 1))
            VERIFY_MATCH_OPTS="$VERIFY_OPTS"
        fi
    done < /proc/self/mountinfo
    if [ "$VERIFY_MATCH_COUNT" -ne 1 ]; then
        if [ "$VERIFY_MATCH_COUNT" -eq 0 ]; then
            echo "data mount rejected [mount_not_active]: destination is not an active bind mount: $VERIFY_DEST" >&2
        else
            echo "data mount rejected [mount_not_active]: duplicate mount entries for destination: $VERIFY_DEST" >&2
        fi
        exit 2
    fi
    VERIFY_IS_RO=0
    case ",$VERIFY_MATCH_OPTS," in
        *,ro,*) VERIFY_IS_RO=1 ;;
    esac
    if [ "$VERIFY_ACCESS" = ro ] && [ "$VERIFY_IS_RO" -ne 1 ]; then
        echo "data mount rejected [mount_access_mismatch]: expected read-only mount for destination: $VERIFY_DEST" >&2
        exit 2
    fi
    if [ "$VERIFY_ACCESS" = rw ] && [ "$VERIFY_IS_RO" -eq 1 ]; then
        echo "data mount rejected [mount_access_mismatch]: expected read-write mount for destination: $VERIFY_DEST" >&2
        exit 2
    fi
    VERIFY_STAT_OUT=""
    if ! VERIFY_STAT_OUT="$(stat -Lc '%d:%i' -- "$VERIFY_DEST" 2>&1)"; then
        # Name the real failure instead of a single conflated message: the
        # errno class, the destination state and the parent directory listing
        # separate a removed bind target (enoent) from a permission problem or
        # a broken loader.  The parent is inspected only for the diagnostic.
        VERIFY_FAIL_ERRNO="other"
        case "$VERIFY_STAT_OUT" in
            *"No such file or directory"*) VERIFY_FAIL_ERRNO="enoent" ;;
            *"Permission denied"*) VERIFY_FAIL_ERRNO="eacces" ;;
            *"Not a directory"*) VERIFY_FAIL_ERRNO="enotdir" ;;
            *"Stale file handle"*) VERIFY_FAIL_ERRNO="estale" ;;
        esac
        VERIFY_FAIL_DEST="missing"
        if [ "$VERIFY_FAIL_ERRNO" != enoent ]; then
            VERIFY_FAIL_DEST="unknown"
        fi
        if [ -L "$VERIFY_DEST" ]; then
            VERIFY_FAIL_DEST="symlink"
        elif [ -e "$VERIFY_DEST" ]; then
            VERIFY_FAIL_DEST="present"
        fi
        VERIFY_FAIL_PARENT="${VERIFY_DEST%/*}"
        if [ -z "$VERIFY_FAIL_PARENT" ]; then
            VERIFY_FAIL_PARENT="/"
        fi
        VERIFY_FAIL_PARENT_STATE="absent"
        VERIFY_FAIL_PARENT_ENTRIES=""
        if [ -d "$VERIFY_FAIL_PARENT" ]; then
            VERIFY_FAIL_PARENT_STATE="present"
            verify_read_parent_entries "$VERIFY_FAIL_PARENT"
        fi
        VERIFY_DIAG_INPUT="$VERIFY_STAT_OUT"
        VERIFY_DIAG_LIMIT=256
        verify_diag_flatten
        VERIFY_FAIL_STAT_ERROR="$VERIFY_DIAG_RESULT"
        echo "data mount rejected [mount_verify_unavailable]: cannot stat destination: $VERIFY_DEST (errno=$VERIFY_FAIL_ERRNO dest=$VERIFY_FAIL_DEST parent=$VERIFY_FAIL_PARENT parent_state=$VERIFY_FAIL_PARENT_STATE parent_entries=[$VERIFY_FAIL_PARENT_ENTRIES] mount_matches=$VERIFY_MATCH_COUNT stat_error=$VERIFY_FAIL_STAT_ERROR)" >&2
        exit 2
    fi
    VERIFY_ACTUAL="$VERIFY_STAT_OUT"
    if [ "$VERIFY_ACTUAL" != "$VERIFY_EXPECTED" ]; then
        echo "data mount rejected [mount_not_active]: destination inode does not match the validated source: $VERIFY_DEST ($VERIFY_ACTUAL != $VERIFY_EXPECTED)" >&2
        exit 2
    fi
    VERIFY_INDEX=$((VERIFY_INDEX + 1))
done
if [ "$VERIFY_MODE" = exec ]; then
    if [ "$#" -lt 2 ]; then
        echo 'data mount rejected [mount_verify_unavailable]: missing exec cwd or command' >&2
        exit 2
    fi
    VERIFY_CWD="$1"
    shift
    if [ -z "$VERIFY_CWD" ]; then
        echo 'data mount rejected [headless_cwd_unavailable]: headless cwd unavailable' >&2
        exit 2
    fi
    if ! CDPATH= cd "$VERIFY_CWD" 2>/dev/null; then
        echo "data mount rejected [headless_cwd_unavailable]: headless cwd unavailable: $VERIFY_CWD" >&2
        exit 2
    fi
    # Verification runs without loader variables; restore the clean container
    # base LD_LIBRARY_PATH only at the user-command exec boundary so the
    # wrapper can merge it with explicit job and GPU runtime paths.
    if [ "$VERIFY_SAVED_LD_SET" = 1 ]; then
        LD_LIBRARY_PATH="$VERIFY_SAVED_LD"
        export LD_LIBRARY_PATH
    fi
    exec "$@"
fi
if [ "$#" -ne 0 ]; then
    echo 'data mount rejected [mount_verify_unavailable]: unexpected verifier arguments' >&2
    exit 2
fi
exit 0
DATA_VERIFY_SH
}

verify_apptainer_instance_data_mounts() {
    local INSTANCE_NAME="$1" CLEANUP_ROOT="$2"
    [ "${#DATA_MOUNT_PATHS[@]}" -gt 0 ] || return 0
    local VERIFY_RC=0
    # Join the user-namespace instance with --userns.  --fakeroot is ignored
    # on instance joins and makes setuid Apptainer select the suid starter,
    # which refuses to join a user namespace.
    apptainer exec --userns --cleanenv "instance://$INSTANCE_NAME" \
        /bin/sh -c "$DATA_VERIFY_SH" computemcp-verify-mounts verify \
        "${#DATA_MOUNT_PATHS[@]}" "${VERIFY_RECORDS[@]}" || VERIFY_RC=$?
    if [ "$VERIFY_RC" -ne 0 ]; then
        local STOPPED=0
        if apptainer_instance_stop_proven "$INSTANCE_NAME"; then
            STOPPED=1
        fi
        if [ -n "$CLEANUP_ROOT" ]; then
            cleanup_data_mount_destinations "$CLEANUP_ROOT" "$STOPPED" || true
        fi
        # Keep the holder (and with it the marker PID and marker lock) alive
        # when teardown is unproven: releasing it would let a later cleanup
        # classify this owner as dead and prune a destination the possibly
        # live instance still has mounted.
        if [ "$STOPPED" = 1 ]; then
            stop_writable_lock_holder || true
        fi
        exit 1
    fi
}

verify_docker_interactive_data_mounts() {
    [ "${#DATA_MOUNT_PATHS[@]}" -gt 0 ] || return 0
    local VERIFY_RC=0
    "${DOCKER_CMD[@]}" exec "$NAME" /bin/sh -c "$DATA_VERIFY_SH" \
        computemcp-verify-mounts verify "${#DATA_MOUNT_PATHS[@]}" \
        "${VERIFY_RECORDS[@]}" || VERIFY_RC=$?
    if [ "$VERIFY_RC" -ne 0 ]; then
        "${DOCKER_CMD[@]}" logs --tail 60 "$NAME" >&2 || true
        "${DOCKER_CMD[@]}" stop "$NAME" >&2 || true
        return 1
    fi
}

apptainer_headless_pwd_and_cmd() {
    local RUN_CWD_ARG="$1"
    if [ "${#DATA_MOUNT_PATHS[@]}" -gt 0 ]; then
        APPTAINER_PWD_ARGS=(--pwd /)
        # Run the mount verifier with the clean container environment, then
        # apply the saved user environment (including LD_LIBRARY_PATH) only
        # for the user command.  The verifier unsets loader variables before
        # exec, so the environment must be applied after verification.
        APPTAINER_EXEC_CMD=(
            /bin/sh -c "$DATA_VERIFY_SH"
            computemcp-verify-mounts exec "${#DATA_MOUNT_PATHS[@]}"
            "${VERIFY_RECORDS[@]}" "$RUN_CWD_ARG"
            "${USER_CMD_ENV[@]}" "${RUN_ARGV[@]}"
        )
    else
        APPTAINER_PWD_ARGS=(--pwd "$RUN_CWD_ARG")
        APPTAINER_EXEC_CMD=("${USER_CMD_ENV[@]}" "${RUN_ARGV[@]}")
    fi
}

# Track and clean mountpoint directories created inside a writable Apptainer
# sandbox.  Tracking uses a sibling container-owned file next to the sandbox
# (same directory as the writable lock) so it is shared by every job reusing
# that sandbox and stays invisible inside the container.  Entries carry
# per-job owner references; cleanup removes only references of jobs that are
# provably dead and a directory only when no reference remains.  Job liveness
# is the held state job-run.lock, or a per-owner liveness marker in the job
# state directory carrying host/PID/process-start evidence plus a separately
# held per-owner lock for cross-host probes.  An existing unlocked
# job-run.lock never masks a live marker.  Markers and locks are opened with
# O_NOFOLLOW and validated (owner, mode, size, strict shape).
#
# Pruning is only safe while no job can be between destination preparation and
# its bind/exec window, so cleanup runs quiescent with respect to the
# writable-sandbox lock: it reuses the lock already held by this process (fd 6
# from a direct start, fd 7 from computemcp-job.sh) or takes it without
# waiting.  When another process holds that lock, cleanup still runs but fails
# closed for every owner whose death it cannot prove on this host, leaving the
# empty directory tracked for a later retry.  The optional second argument
# marks the invoking job's own runtime as stopped only when a stop returned 0
# or a follow-up instance list proved the instance absent; stop/start failure
# paths pass 0 unless teardown is proven and keep the detached writable-lock
# holder alive so its PID/marker lock continue to prove the owner live for any
# later cleanup.  Legacy version 1 tracking files are refused with manual
# remediation.
cleanup_data_mount_destinations() {
    local SANDBOX_ROOT="${1:-}"
    local TOKEN_STOPPED="${2:-0}"
    [ -n "$SANDBOX_ROOT" ] || return 0
    [ "$TOKEN_STOPPED" = 1 ] || TOKEN_STOPPED=0
    local GENERATION_ID=""
    if [ -n "${IMAGE_DIR:-}" ]; then
        GENERATION_ID="${IMAGE_DIR##*/}"
    fi
    local CLEANUP_MODE="shared"
    local CLEANUP_LOCK_FD=""
    local CLEANUP_PARENT="${SANDBOX_ROOT%/*}"
    if [ -z "$CLEANUP_PARENT" ]; then
        CLEANUP_PARENT="/"
    fi
    local CLEANUP_LOCK_NAME="${SANDBOX_ROOT##*/}.lock"
    local CLEANUP_LOCK_PATH
    if [ "$CLEANUP_PARENT" = "/" ]; then
        CLEANUP_LOCK_PATH="/$CLEANUP_LOCK_NAME"
    else
        CLEANUP_LOCK_PATH="$CLEANUP_PARENT/$CLEANUP_LOCK_NAME"
    fi
    local CLEANUP_PARENT_CANON CLEANUP_LOCK_CANON
    CLEANUP_PARENT_CANON="$(readlink -f -- "$CLEANUP_PARENT" 2>/dev/null || printf '%s' "$CLEANUP_PARENT")"
    if [ -z "$CLEANUP_PARENT_CANON" ] || [ "$CLEANUP_PARENT_CANON" = "/" ]; then
        CLEANUP_LOCK_CANON="/$CLEANUP_LOCK_NAME"
    else
        CLEANUP_LOCK_CANON="${CLEANUP_PARENT_CANON%/}/$CLEANUP_LOCK_NAME"
    fi
    local CLEANUP_FD
    for CLEANUP_FD in 6 7; do
        if [ "$(readlink -f "/proc/self/fd/$CLEANUP_FD" 2>/dev/null || true)" = \
            "$CLEANUP_LOCK_CANON" ] &&
            flock -n "$CLEANUP_FD" 2>/dev/null; then
            CLEANUP_MODE="quiescent"
            break
        fi
    done
    if [ "$CLEANUP_MODE" != quiescent ] && [ -d "$CLEANUP_PARENT" ]; then
        # Validate the writable-sandbox lock path like computemcp-job.sh does
        # (absolute, no symlink component, regular lock file owned by the
        # container user with no group/other bits), then open it append-only
        # without truncation.  Shell append redirection has no O_NOFOLLOW, so
        # the opened descriptor is re-validated below: the path is lstat-ed
        # again (regular, non-symlink) and must resolve to the same dev:inode
        # as the descriptor, and to the recorded dev:inode when the file
        # already existed.  A final-component symlink or swap before that
        # check fails closed to shared mode.  This does not close the TOCTOU
        # window entirely: a path swap after the post-open check, or a raced
        # parent-directory component, can still leave fd 9 locking an inode
        # unrelated to the path later opened by another job.  The shell never
        # writes to fd 9; flock is advisory, so this only serializes jobs that
        # cooperate through the same validated file, and cleanup stays safe
        # only because unproven owners are never pruned.
        local CLEANUP_LOCK_IDENTITY=""
        if CLEANUP_LOCK_IDENTITY="$(python3 - "$CLEANUP_LOCK_PATH" <<'PYCLEANLOCK'
import os
import re
import stat
import sys

lock = sys.argv[1]
if (
    not lock.startswith("/")
    or lock.endswith("/")
    or "//" in lock
    or any(ch in lock for ch in "\x00\r\n")
    or not re.match(r"^/[A-Za-z0-9._/@+=-]*$", lock)
):
    raise SystemExit(1)
parts = lock.split("/")[1:]
if any(part in ("", ".", "..") for part in parts):
    raise SystemExit(1)
current = "/"
for part in parts[:-1]:
    current = os.path.join(current, part)
    if os.path.islink(current):
        raise SystemExit(1)
    st = os.lstat(current)
    if not stat.S_ISDIR(st.st_mode):
        raise SystemExit(1)
final = os.path.join(current, parts[-1])
try:
    final_stat = os.lstat(final)
except FileNotFoundError:
    print("absent")
else:
    if stat.S_ISLNK(final_stat.st_mode):
        raise SystemExit(1)
    if not stat.S_ISREG(final_stat.st_mode):
        raise SystemExit(1)
    if final_stat.st_uid != os.getuid():
        raise SystemExit(1)
    if stat.S_IMODE(final_stat.st_mode) & 0o077:
        raise SystemExit(1)
    print("%d:%d" % (final_stat.st_dev, final_stat.st_ino))
PYCLEANLOCK
        )"; then
            if [ ! -L "$CLEANUP_LOCK_PATH" ] &&
                { exec 9>>"$CLEANUP_LOCK_PATH"; } 2>/dev/null; then
                if python3 - "$CLEANUP_LOCK_PATH" "$CLEANUP_LOCK_IDENTITY" 9 \
                    <<'PYCLEANLOCKFD'
import os
import stat
import sys

expected_path, expected_identity, fd_text = sys.argv[1:4]
try:
    fd = int(fd_text)
    st = os.fstat(fd)
except (ValueError, OSError):
    raise SystemExit(1)
if (
    not stat.S_ISREG(st.st_mode)
    or st.st_uid != os.getuid()
    or stat.S_IMODE(st.st_mode) & 0o077
):
    raise SystemExit(1)
try:
    path_st = os.lstat(expected_path)
except OSError:
    raise SystemExit(1)
if stat.S_ISLNK(path_st.st_mode) or not stat.S_ISREG(path_st.st_mode):
    raise SystemExit(1)
if path_st.st_dev != st.st_dev or path_st.st_ino != st.st_ino:
    raise SystemExit(1)
if expected_identity != "absent":
    try:
        want_dev, want_ino = (
            int(part) for part in expected_identity.split(":", 1)
        )
    except (TypeError, ValueError):
        raise SystemExit(1)
    if int(st.st_dev) != want_dev or int(st.st_ino) != want_ino:
        raise SystemExit(1)
try:
    actual_path = os.readlink("/proc/self/fd/%d" % fd)
except OSError:
    actual_path = ""
if not actual_path or actual_path.endswith(" (deleted)"):
    raise SystemExit(1)
if os.path.realpath(actual_path) != os.path.realpath(expected_path):
    raise SystemExit(1)
PYCLEANLOCKFD
                then
                    if flock -n 9 2>/dev/null; then
                        CLEANUP_MODE="quiescent"
                        CLEANUP_LOCK_FD=9
                    else
                        exec 9>&-
                    fi
                else
                    exec 9>&-
                fi
            fi
        fi
    fi
    local CLEANUP_RC=0
    COMPUTEMCP_DATA_CLEANUP_MODE="$CLEANUP_MODE" \
    COMPUTEMCP_DATA_CLEANUP_TOKEN_STOPPED="$TOKEN_STOPPED" \
    python3 - "$SANDBOX_ROOT" "${SSH_USER:-}" "${DEPLOYMENT_ID:-}" \
        "$GENERATION_ID" "${JOB_ID:-}" "${STATE:-}" <<'PYDATACLEAN' || CLEANUP_RC=$?
import errno
import fcntl
import hashlib
import json
import os
import re
import stat
import sys

root, ssh_user, deployment_id, generation, job_id, state_path = sys.argv[1:7]
CLEANUP_MODE = os.environ.get("COMPUTEMCP_DATA_CLEANUP_MODE", "")
if CLEANUP_MODE not in ("quiescent", "shared"):
    # Invoked without the shell wrapper: do not assume the writable-sandbox
    # lock is held, so cross-node liveness probes fail closed.
    CLEANUP_MODE = "shared"
TOKEN_STOPPED = (
    os.environ.get("COMPUTEMCP_DATA_CLEANUP_TOKEN_STOPPED", "") == "1"
)
SIDECAR_SUFFIX = ".data-mount-dirs.json"
LOCK_SUFFIX = ".data-mount-dirs.lock"
MARKER_PREFIX = "data-mount-dirs.active."
MARKER_LOCK_SUFFIX = ".lock"
TRACKING_VERSION = 2
MARKER_VERSION = 2
MARKER_KEYS = {"version", "job", "sandbox", "host", "pid", "start_time"}
MAX_TRACKING_BYTES = 262144
MAX_TRACKED_PATHS = 1024
JOB_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,1023}\Z")
TOKEN_RE = re.compile(r"^[0-9a-f]{32}\Z")
PROTECTED = (
    "/computemcp",
    "/computemcp/workspace",
    "/computemcp-identity",
    "/computemcp-runtime",
    "/proc",
    "/sys",
    "/dev",
    "/etc",
    "/usr",
    "/bin",
    "/sbin",
    "/lib",
    "/lib32",
    "/lib64",
    "/libx32",
    "/run",
    "/tmp",
    "/boot",
    "/var",
    "/opt",
    "/root",
)


def fail(code, message):
    sys.stderr.write(
        "data mount cleanup failed [%s]: %s\n" % (code, message)
    )
    raise SystemExit(2)


def overlaps(first, second):
    if first == second:
        return True
    if first == "/":
        return True
    return first.startswith(second + "/") or second.startswith(first + "/")


def valid_state_path(value):
    if (
        not isinstance(value, str)
        or not value
        or not value.startswith("/")
        or value == "/"
        or value.endswith("/")
        or "//" in value
        or len(value.encode("utf-8")) > 1024
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value)
    ):
        return False
    return not any(part in ("", ".", "..") for part in value.split("/")[1:])


def owner_token(job, state):
    return hashlib.sha256(
        (job + "\0" + state).encode("utf-8")
    ).hexdigest()[:32]


def host_identity():
    try:
        with open(
            "/proc/sys/kernel/random/boot_id", "r", encoding="utf-8"
        ) as handle:
            value = handle.read().strip()
        if (
            value
            and len(value) <= 128
            and all(32 <= ord(ch) < 127 for ch in value)
        ):
            return value
    except OSError:
        pass
    return os.uname().nodename


def process_start_time(pid):
    if type(pid) is not int or pid <= 0:
        return None
    try:
        with open(
            "/proc/%d/stat" % pid,
            "r",
            encoding="ascii",
            errors="replace",
        ) as handle:
            data = handle.read()
    except OSError:
        return None
    index = data.rfind(")")
    if index < 0:
        return None
    parts = data[index + 2 :].split()
    if len(parts) < 20:
        return None
    try:
        return int(parts[19])
    except ValueError:
        return None


def pid_state(pid, start_time):
    """Return "live", "dead" or "unknown" for a recorded owner process."""
    if type(pid) is not int or pid <= 0:
        return "unknown"
    try:
        with open(
            "/proc/self/stat", "r", encoding="ascii", errors="replace"
        ) as handle:
            handle.read(1)
    except OSError:
        # Without a usable /proc a missing PID directory proves nothing.
        return "unknown"
    actual = process_start_time(pid)
    if actual is None:
        try:
            os.lstat("/proc/%d" % pid)
        except FileNotFoundError:
            return "dead"
        except OSError:
            return "unknown"
        return "unknown"
    if actual != start_time:
        # The PID was reused by a younger, unrelated process.
        return "dead"
    return "live"


def validate_marker_doc(doc, job, sandbox):
    if (
        not isinstance(doc, dict)
        or set(doc) != MARKER_KEYS
        or type(doc.get("version")) is not int
        or doc.get("version") != MARKER_VERSION
        or not isinstance(doc.get("job"), str)
        or doc.get("job") != job
        or not isinstance(doc.get("sandbox"), str)
        or doc.get("sandbox") != sandbox
        or not isinstance(doc.get("host"), str)
        or not doc.get("host")
        or len(doc.get("host")) > 128
        or any(
            ord(ch) < 0x20 or ord(ch) == 0x7F for ch in doc.get("host")
        )
        or type(doc.get("pid")) is not int
        or doc.get("pid") <= 0
        or doc.get("pid") > 2**31 - 1
        or type(doc.get("start_time")) is not int
        or doc.get("start_time") < 0
    ):
        fail("state_invalid", "liveness marker has an invalid shape")
    return doc


def read_marker(state_dir, token, job, sandbox):
    path = os.path.join(state_dir, MARKER_PREFIX + token)
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return None
    except OSError as exc:
        fail("state_invalid", "cannot inspect liveness marker: %s" % exc)
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
        fail("state_invalid", "liveness marker is not a regular non-symlink file")
    if st.st_uid != os.getuid():
        fail("state_invalid", "liveness marker is not owned by the container user")
    if stat.S_IMODE(st.st_mode) & 0o077:
        fail("state_invalid", "liveness marker permissions are too broad")
    if st.st_size <= 0 or st.st_size > 4096:
        fail("state_invalid", "liveness marker size is invalid")
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return None
    except OSError as exc:
        fail("state_invalid", "cannot open liveness marker safely: %s" % exc)
    try:
        fst = os.fstat(fd)
        if (
            not stat.S_ISREG(fst.st_mode)
            or fst.st_uid != os.getuid()
            or stat.S_IMODE(fst.st_mode) & 0o077
            or fst.st_size <= 0
            or fst.st_size > 4096
        ):
            fail("state_invalid", "liveness marker changed during validation")
        raw = os.read(fd, 4097)
    finally:
        os.close(fd)
    try:
        doc = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
        fail("state_invalid", "liveness marker is not valid JSON: %s" % exc)
    return validate_marker_doc(doc, job, sandbox)


def marker_lock_path(state_dir, token):
    return os.path.join(
        state_dir, MARKER_PREFIX + token + MARKER_LOCK_SUFFIX
    )


def validate_marker_lock_file(state_dir, token):
    path = marker_lock_path(state_dir, token)
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return None
    except OSError as exc:
        fail("state_invalid", "cannot inspect liveness marker lock: %s" % exc)
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
        fail(
            "state_invalid",
            "liveness marker lock is not a regular non-symlink file",
        )
    if st.st_uid != os.getuid():
        fail(
            "state_invalid",
            "liveness marker lock is not owned by the container user",
        )
    if stat.S_IMODE(st.st_mode) & 0o077:
        fail("state_invalid", "liveness marker lock permissions are too broad")
    if st.st_size > 4096:
        fail("state_invalid", "liveness marker lock size is invalid")
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return None
    except OSError as exc:
        fail(
            "state_invalid",
            "cannot open liveness marker lock safely: %s" % exc,
        )
    try:
        fst = os.fstat(fd)
        if (
            not stat.S_ISREG(fst.st_mode)
            or fst.st_uid != os.getuid()
            or stat.S_IMODE(fst.st_mode) & 0o077
            or fst.st_size > 4096
        ):
            fail(
                "state_invalid",
                "liveness marker lock changed during validation",
            )
    finally:
        os.close(fd)
    return path


def probe_marker_lock(state_dir, token):
    path = validate_marker_lock_file(state_dir, token)
    if path is None:
        return False
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return False
    except OSError as exc:
        fail("state_invalid", "cannot open liveness marker lock safely: %s" % exc)
    try:
        fst = os.fstat(fd)
        if (
            not stat.S_ISREG(fst.st_mode)
            or fst.st_uid != os.getuid()
            or stat.S_IMODE(fst.st_mode) & 0o077
            or fst.st_size > 4096
        ):
            fail(
                "state_invalid",
                "liveness marker lock changed during validation",
            )
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        except OSError as exc:
            if exc.errno in (errno.EAGAIN, errno.EACCES):
                return True
            fail(
                "state_invalid",
                "cannot probe liveness marker lock: %s" % exc,
            )
        else:
            fcntl.flock(fd, fcntl.LOCK_UN)
            return False
    finally:
        os.close(fd)


def owner_liveness(token, owner):
    """Return "live", "dead" or "unknown" for one tracked owner.

    "dead" requires definitive evidence: a marker on this host whose recorded
    process is gone, or a free cross-node holder lock observed while this
    cleanup holds the writable-sandbox lock (every job that published
    destinations holds it).  Missing owner state and cross-node probes under a
    busy lock fail closed as "unknown"; the entry stays tracked.
    """
    state = owner["state"]
    job = owner["job"]
    try:
        st = os.lstat(state)
    except FileNotFoundError:
        return "unknown"
    except OSError as exc:
        fail("state_invalid", "cannot inspect tracked owner state: %s" % exc)
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        fail("state_invalid", "tracked owner state is not a real directory")
    marker_doc = read_marker(state, token, job, root)
    # The invoking job's parent holds job-run.lock while stop runs, so the
    # lock is never probed for the current token.
    lock_path = os.path.join(state, "job-run.lock")
    lst = None
    if token != current_token:
        try:
            lst = os.lstat(lock_path)
        except FileNotFoundError:
            lst = None
        except OSError as exc:
            fail("state_invalid", "cannot inspect owner job lock: %s" % exc)
    if lst is not None:
        if stat.S_ISLNK(lst.st_mode) or not stat.S_ISREG(lst.st_mode):
            fail("state_invalid", "owner job lock is not a regular non-symlink file")
        if lst.st_uid != os.getuid():
            fail("state_invalid", "owner job lock is not owned by the container user")
        if stat.S_IMODE(lst.st_mode) & 0o077:
            fail("state_invalid", "owner job lock permissions are too broad")
        try:
            fd = os.open(lock_path, os.O_RDONLY | os.O_NOFOLLOW)
        except OSError as exc:
            fail("state_invalid", "cannot open owner job lock safely: %s" % exc)
        try:
            fst = os.fstat(fd)
            if (
                not stat.S_ISREG(fst.st_mode)
                or fst.st_uid != os.getuid()
                or stat.S_IMODE(fst.st_mode) & 0o077
            ):
                fail("state_invalid", "owner job lock changed during validation")
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return "live"
            except OSError as exc:
                if exc.errno in (errno.EAGAIN, errno.EACCES):
                    return "live"
                fail("state_invalid", "cannot probe owner job lock: %s" % exc)
            else:
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)
    # Validate and probe the marker lock before the missing-marker and
    # same-host PID fast paths: a tampered, symlinked or too-broad marker
    # lock must fail closed as state_invalid, and a live holder lock keeps
    # the owner live even when the marker file is gone.
    lock_live = probe_marker_lock(state, token)
    if marker_doc is None:
        if lock_live:
            return "live"
        if token == current_token or CLEANUP_MODE == "quiescent":
            # prepare writes the marker before it publishes references, so an
            # in-flight run of this job always has one.
            return "dead"
        return "unknown"
    if marker_doc["host"] == host_identity():
        return pid_state(marker_doc["pid"], marker_doc["start_time"])
    if lock_live:
        return "live"
    if CLEANUP_MODE == "quiescent":
        return "dead"
    return "unknown"


def current_marker_liveness():
    if TOKEN_STOPPED:
        return "dead"
    return owner_liveness(
        current_token, {"job": job_id, "state": state_path}
    )


def remove_current_marker(token):
    lock_path = validate_marker_lock_file(state_path, token)
    path = os.path.join(state_path, MARKER_PREFIX + token)
    if read_marker(state_path, token, job_id, root) is not None:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        except OSError as exc:
            fail("state_invalid", "cannot remove liveness marker: %s" % exc)
    if lock_path is not None:
        try:
            os.unlink(lock_path)
        except FileNotFoundError:
            pass
        except OSError as exc:
            fail("state_invalid", "cannot remove liveness marker lock: %s" % exc)


def acquire_tracking_lock(missing_ok=False):
    lock_path = root + LOCK_SUFFIX
    try:
        st = os.lstat(lock_path)
    except FileNotFoundError:
        st = None
    except OSError as exc:
        fail("state_invalid", "cannot inspect tracking lock: %s" % exc)
    if st is not None:
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            fail("state_invalid", "tracking lock is not a regular non-symlink file")
        if st.st_uid != os.getuid():
            fail("state_invalid", "tracking lock is not owned by the container user")
        if stat.S_IMODE(st.st_mode) & 0o077:
            fail("state_invalid", "tracking lock permissions are too broad")
    try:
        fd = os.open(
            lock_path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600
        )
    except FileNotFoundError:
        if missing_ok:
            return None
        fail("state_invalid", "cannot write tracking file: missing parent directory")
    except OSError as exc:
        fail("state_invalid", "cannot write tracking file: %s" % exc)
    try:
        fst = os.fstat(fd)
        if (
            not stat.S_ISREG(fst.st_mode)
            or fst.st_uid != os.getuid()
            or stat.S_IMODE(fst.st_mode) & 0o077
        ):
            fail("state_invalid", "tracking lock changed during validation")
        try:
            os.fchmod(fd, 0o600)
        except OSError as exc:
            fail("state_invalid", "cannot secure tracking lock: %s" % exc)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
        except OSError as exc:
            fail("state_invalid", "cannot lock tracking state: %s" % exc)
    except BaseException:
        os.close(fd)
        raise
    return fd


def write_sidecar(entries, owners):
    referenced = sorted(
        {token for entry in entries for token in entry["owners"]}
    )
    payload = {
        "version": TRACKING_VERSION,
        "sandbox": root,
        "deployment_id": deployment_id,
        "generation": generation,
        "sandbox_dev": int(root_fstat.st_dev),
        "sandbox_ino": int(root_fstat.st_ino),
        "owners": {token: owners[token] for token in referenced},
        "entries": sorted(entries, key=lambda item: item["path"]),
    }
    data = (
        json.dumps(
            payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True
        )
        + "\n"
    ).encode("utf-8")
    if len(data) > MAX_TRACKING_BYTES:
        fail("state_invalid", "tracking state exceeds size limit")
    tmp = "%s.tmp.%d.%s" % (sidecar, os.getpid(), os.urandom(8).hex())
    fd = None
    try:
        fd = os.open(
            tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600
        )
        os.fchmod(fd, 0o600)
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("short write")
            view = view[written:]
        os.fsync(fd)
        os.close(fd)
        fd = None
        os.replace(tmp, sidecar)
    except OSError as exc:
        fail("state_invalid", "cannot write tracking file: %s" % exc)
    finally:
        if fd is not None:
            os.close(fd)
        try:
            os.unlink(tmp)
        except OSError:
            pass


def remove_sidecar():
    try:
        os.unlink(sidecar)
    except FileNotFoundError:
        return
    except OSError as exc:
        fail("state_invalid", "cannot remove tracking file: %s" % exc)


if (
    not root
    or not root.startswith("/")
    or root == "/"
    or root.endswith("/")
    or "//" in root
    or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in root)
    or any(part in ("", ".", "..") for part in root.split("/")[1:])
):
    fail("data_source_invalid", "invalid sandbox root")
if ssh_user and not re.fullmatch(r"[a-z_][a-z0-9_-]*", ssh_user):
    fail("state_invalid", "invalid container user for cleanup")
if not JOB_ID_RE.fullmatch(job_id) or not valid_state_path(state_path):
    fail("state_invalid", "invalid job identity for cleanup")
for label, value in (
    ("deployment id", deployment_id),
    ("generation", generation),
):
    if len(value) > 1024 or any(
        ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value
    ):
        fail("state_invalid", "invalid %s for cleanup" % label)

current_token = owner_token(job_id, state_path)
sidecar = root + SIDECAR_SUFFIX
lock_fd = None
try:
    lock_fd = acquire_tracking_lock(True)
    if lock_fd is None:
        if current_marker_liveness() == "dead":
            remove_current_marker(current_token)
        raise SystemExit(0)
    validate_marker_lock_file(state_path, current_token)
    read_marker(state_path, current_token, job_id, root)
    try:
        root_stat = os.lstat(root)
    except FileNotFoundError:
        remove_sidecar()
        if current_marker_liveness() == "dead":
            remove_current_marker(current_token)
        raise SystemExit(0)
    except OSError as exc:
        fail("data_source_invalid", "sandbox root is inaccessible: %s" % exc)
    if stat.S_ISLNK(root_stat.st_mode) or not stat.S_ISDIR(root_stat.st_mode):
        fail("data_source_invalid", "sandbox root is not a real directory")
    root_fd = None
    try:
        try:
            root_fd = os.open(
                root,
                os.O_RDONLY
                | os.O_DIRECTORY
                | os.O_NOFOLLOW
                | getattr(os, "O_CLOEXEC", 0),
            )
        except OSError as exc:
            fail("data_source_invalid", "cannot open sandbox root safely: %s" % exc)
        root_fstat = os.fstat(root_fd)
        try:
            st = os.lstat(sidecar)
        except FileNotFoundError:
            if current_marker_liveness() == "dead":
                remove_current_marker(current_token)
            raise SystemExit(0)
        except OSError as exc:
            fail("state_invalid", "cannot inspect tracking file: %s" % exc)
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            fail("state_invalid", "tracking file is not a regular non-symlink file")
        if st.st_uid != os.getuid():
            fail("state_invalid", "tracking file is not owned by the container user")
        if stat.S_IMODE(st.st_mode) & 0o077:
            fail("state_invalid", "tracking file permissions are too broad")
        if st.st_size <= 0 or st.st_size > MAX_TRACKING_BYTES:
            fail("state_invalid", "tracking file size is invalid")
        try:
            fd = os.open(sidecar, os.O_RDONLY | os.O_NOFOLLOW)
        except FileNotFoundError:
            if current_marker_liveness() == "dead":
                remove_current_marker(current_token)
            raise SystemExit(0)
        except OSError as exc:
            fail("state_invalid", "cannot open tracking file safely: %s" % exc)
        try:
            fst = os.fstat(fd)
            if (
                not stat.S_ISREG(fst.st_mode)
                or fst.st_uid != os.getuid()
                or stat.S_IMODE(fst.st_mode) & 0o077
                or fst.st_size <= 0
                or fst.st_size > MAX_TRACKING_BYTES
            ):
                fail("state_invalid", "tracking file changed during validation")
            chunks = []
            total = 0
            while True:
                chunk = os.read(fd, 8192)
                if not chunk:
                    break
                total += len(chunk)
                if total > MAX_TRACKING_BYTES:
                    fail("state_invalid", "tracking file is too large")
                chunks.append(chunk)
            raw = b"".join(chunks)
        finally:
            os.close(fd)
        try:
            text = raw.decode("utf-8")
            doc = json.loads(text)
        except (UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
            fail("state_invalid", "tracking file is not valid JSON: %s" % exc)
        REQUIRED_KEYS = {
            "version",
            "sandbox",
            "deployment_id",
            "generation",
            "owners",
            "entries",
        }
        OPTIONAL_KEYS = {"sandbox_dev", "sandbox_ino"}
        if not isinstance(doc, dict):
            fail("state_invalid", "tracking file has an invalid shape")
        version = doc.get("version")
        if type(version) is int and version == 1:
            fail(
                "state_invalid",
                "legacy version 1 tracking file has no per-job owners; "
                "refusing to modify it. Stop any container using sandbox %s, "
                "inspect the recorded entries, remove stale empty mountpoint "
                "directories, delete %s, and retry (see README: Upgrading "
                "from v1 tracking state)." % (root, sidecar),
            )
        if (
            not REQUIRED_KEYS.issubset(doc)
            or not set(doc).issubset(REQUIRED_KEYS | OPTIONAL_KEYS)
        ):
            fail("state_invalid", "tracking file has an invalid shape")
        if version != TRACKING_VERSION:
            fail("state_invalid", "tracking file has an unsupported version")
        if doc.get("sandbox") != root:
            fail("state_invalid", "tracking file belongs to a different sandbox path")
        if doc.get("deployment_id") != deployment_id:
            fail("state_invalid", "tracking file deployment identity mismatch")
        if doc.get("generation") != generation:
            fail("state_invalid", "tracking file generation identity mismatch")
        for optional_int in ("sandbox_dev", "sandbox_ino"):
            if optional_int in doc and type(doc[optional_int]) is not int:
                fail("state_invalid", "tracking file has invalid sandbox metadata")
        owners = doc.get("owners")
        if not isinstance(owners, dict) or not owners or len(owners) > MAX_TRACKED_PATHS:
            fail("state_invalid", "tracking file has an invalid owner list")
        validated_owners = {}
        for token, owner in owners.items():
            if (
                not isinstance(token, str)
                or not TOKEN_RE.fullmatch(token)
                or not isinstance(owner, dict)
                or set(owner) != {"job", "state"}
            ):
                fail("state_invalid", "tracking file has an invalid owner")
            job_value = owner.get("job")
            state_value = owner.get("state")
            if (
                not isinstance(job_value, str)
                or not JOB_ID_RE.fullmatch(job_value)
                or not valid_state_path(state_value)
                or owner_token(job_value, state_value) != token
            ):
                fail("state_invalid", "tracking file has an invalid owner identity")
            validated_owners[token] = {
                "job": job_value,
                "state": state_value,
            }
        entries = doc.get("entries")
        if not isinstance(entries, list) or len(entries) > MAX_TRACKED_PATHS:
            fail("state_invalid", "tracking file has an invalid entry list")
        clean_entries = []
        kept_candidates = []
        seen = set()
        for entry in entries:
            if (
                not isinstance(entry, dict)
                or "path" not in entry
                or "owners" not in entry
                or not set(entry).issubset({"path", "dev", "ino", "owners"})
            ):
                fail("state_invalid", "tracking file has an invalid entry")
            for optional_int in ("dev", "ino"):
                if optional_int in entry and type(entry[optional_int]) is not int:
                    fail("state_invalid", "tracking file has an invalid entry metadata")
            rel = entry.get("path")
            if (
                not isinstance(rel, str)
                or not rel
                or len(rel.encode("utf-8")) > 1024
                or rel.startswith("/")
                or rel.endswith("/")
                or "//" in rel
                or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in rel)
            ):
                fail("state_invalid", "tracking file contains an invalid path")
            parts = rel.split("/")
            if any(part in ("", ".", "..") for part in parts):
                fail("state_invalid", "tracking file contains an invalid path")
            destination = "/" + rel
            for protected in PROTECTED:
                if overlaps(destination, protected):
                    fail(
                        "state_invalid",
                        "tracking file path overlaps protected container path %s"
                        % protected,
                    )
            if ssh_user and overlaps(destination, "/home/" + ssh_user):
                fail(
                    "state_invalid",
                    "tracking file path overlaps managed container home",
                )
            entry_owners = entry.get("owners")
            if (
                not isinstance(entry_owners, list)
                or not entry_owners
                or len(entry_owners) > len(validated_owners)
                or any(
                    not isinstance(token, str)
                    or token not in validated_owners
                    for token in entry_owners
                )
                or len(set(entry_owners)) != len(entry_owners)
            ):
                fail("state_invalid", "tracking file has invalid entry owners")
            if rel in seen:
                fail("state_invalid", "tracking file contains a duplicate path")
            seen.add(rel)
            kept_candidates.append((rel, entry))

        # Every owner, including the invoking job, is pruned only when its
        # liveness proof is definitive.  "live" and "unknown" keep the
        # reference (and its empty directory) for a later cleanup.
        current_state = current_marker_liveness()
        live_cache = {current_token: current_state}
        kept_entries = []
        changed = False
        for rel, entry in kept_candidates:
            remaining = []
            original_owners = entry["owners"]
            for token in original_owners:
                if token not in live_cache:
                    live_cache[token] = owner_liveness(
                        token, validated_owners[token]
                    )
                if live_cache[token] == "dead":
                    changed = True
                    continue
                remaining.append(token)
            if remaining:
                if remaining != original_owners:
                    entry = dict(entry)
                    entry["owners"] = remaining
                kept_entries.append(entry)
            else:
                changed = True
                clean_entries.append(rel)

        ordered = sorted(
            clean_entries,
            key=lambda item: (item.count("/") + 1, len(item)),
            reverse=True,
        )
        for rel in ordered:
            parts = rel.split("/")
            fd = os.dup(root_fd)
            try:
                usable = True
                for component in parts[:-1]:
                    try:
                        next_fd = os.open(
                            component,
                            os.O_RDONLY
                            | os.O_DIRECTORY
                            | os.O_NOFOLLOW
                            | getattr(os, "O_CLOEXEC", 0),
                            dir_fd=fd,
                        )
                    except OSError:
                        usable = False
                        break
                    os.close(fd)
                    fd = next_fd
                if not usable:
                    continue
                leaf = parts[-1]
                try:
                    leaf_stat = os.lstat(leaf, dir_fd=fd)
                except OSError:
                    continue
                if stat.S_ISLNK(leaf_stat.st_mode) or not stat.S_ISDIR(
                    leaf_stat.st_mode
                ):
                    continue
                try:
                    os.rmdir(leaf, dir_fd=fd)
                except OSError:
                    # Never remove non-empty directories or entries we do not own.
                    continue
            finally:
                os.close(fd)

        if changed:
            if kept_entries:
                write_sidecar(kept_entries, validated_owners)
            else:
                remove_sidecar()
        # Keep a live or unproven marker: removing it would let a later
        # cleanup mistake an in-flight run for a dead owner.
        if current_state == "dead":
            remove_current_marker(current_token)
    finally:
        if root_fd is not None:
            os.close(root_fd)
finally:
    if lock_fd is not None:
        os.close(lock_fd)

PYDATACLEAN
    if [ -n "$CLEANUP_LOCK_FD" ]; then
        exec 9>&-
    fi
    return "$CLEANUP_RC"
}

# Prepare empty mountpoint directories inside a writable Apptainer sandbox.
# Apptainer with --writable on a sandbox has no overlay/underlay layer and
# refuses bind mounts whose destination is missing, so create only missing
# empty directories (with their parents) after validation.  Traversal uses
# directory file descriptors with O_NOFOLLOW; existing non-empty directories,
# files and symlinks remain conflicts and are never modified.  Every directory
# created here is recorded in the shared tracking file and removed by
# cleanup_data_mount_destinations when it is still empty; pre-existing
# directories are never tracked or removed.
prepare_data_mount_destinations() {
    local SANDBOX_ROOT="${1:-}"
    [ "${#DATA_MOUNT_PATHS[@]}" -gt 0 ] || return 0
    [ -n "$SANDBOX_ROOT" ] || return 0
    local GENERATION_ID=""
    if [ -n "${IMAGE_DIR:-}" ]; then
        GENERATION_ID="${IMAGE_DIR##*/}"
    fi
    python3 - "$SANDBOX_ROOT" "${DEPLOYMENT_ID:-}" "$GENERATION_ID" \
        "${JOB_ID:-}" "${STATE:-}" "${DATA_MOUNT_LIVENESS_PID:-$$}" \
        "${DATA_MOUNT_PATHS[@]}" <<'PYDATAPREP'
import errno
import fcntl
import hashlib
import json
import os
import re
import stat
import sys
import time

root = sys.argv[1]
deployment_id = sys.argv[2]
generation = sys.argv[3]
job_id = sys.argv[4]
state_path = sys.argv[5]
owner_pid_text = sys.argv[6]
destinations = sys.argv[7:]
SIDECAR_SUFFIX = ".data-mount-dirs.json"
LOCK_SUFFIX = ".data-mount-dirs.lock"
MARKER_PREFIX = "data-mount-dirs.active."
MARKER_LOCK_SUFFIX = ".lock"
TRACKING_VERSION = 2
MARKER_VERSION = 2
MARKER_KEYS = {"version", "job", "sandbox", "host", "pid", "start_time"}
MAX_TRACKING_BYTES = 262144
MAX_TRACKED_PATHS = 1024
MAX_INT_PLACEHOLDER = 99999999999999999999
QUARANTINE_DIR_NAME = "data-mount-quarantine"
MANIFEST_NAME = "manifest.json"
QUARANTINE_VERSION = 1
MAX_QUARANTINE_ENTRIES = 1024
MAX_MANIFEST_BYTES = 65536
QUARANTINE_ID_RE = re.compile(r"^q-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{12}-[0-9a-f]{8}\Z")
MANIFEST_KEYS = frozenset(
    {
        "version",
        "state",
        "quarantine_id",
        "created_at",
        "sandbox",
        "sandbox_dev",
        "sandbox_ino",
        "deployment_id",
        "generation",
        "job_id",
        "owner_token",
        "destination",
        "relative_path",
        "content_type",
        "source_dev",
        "source_ino",
        "payload",
        "tracking_paths_removed",
        "reason",
    }
)
JOB_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,1023}\Z")
TOKEN_RE = re.compile(r"^[0-9a-f]{32}\Z")
PROTECTED = (
    "/computemcp",
    "/computemcp/workspace",
    "/computemcp-identity",
    "/computemcp-runtime",
    "/proc",
    "/sys",
    "/dev",
    "/etc",
    "/usr",
    "/bin",
    "/sbin",
    "/lib",
    "/lib32",
    "/lib64",
    "/libx32",
    "/run",
    "/tmp",
    "/boot",
    "/var",
    "/opt",
    "/root",
)


def overlaps(first, second):
    if first == second:
        return True
    if first == "/":
        return True
    return first.startswith(second + "/") or second.startswith(first + "/")


def fail(code, message):
    sys.stderr.write(
        "data mount preparation failed [%s]: %s\n" % (code, message)
    )
    raise SystemExit(2)


def valid_state_path(value):
    if (
        not isinstance(value, str)
        or not value
        or not value.startswith("/")
        or value == "/"
        or value.endswith("/")
        or "//" in value
        or len(value.encode("utf-8")) > 1024
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value)
    ):
        return False
    return not any(part in ("", ".", "..") for part in value.split("/")[1:])


def owner_token(job, state):
    return hashlib.sha256(
        (job + "\0" + state).encode("utf-8")
    ).hexdigest()[:32]


def validate_tracking_identity(value, label):
    if len(value) > 1024 or any(
        ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value
    ):
        fail("state_invalid", "invalid %s" % label)


def host_identity():
    try:
        with open(
            "/proc/sys/kernel/random/boot_id", "r", encoding="utf-8"
        ) as handle:
            value = handle.read().strip()
        if (
            value
            and len(value) <= 128
            and all(32 <= ord(ch) < 127 for ch in value)
        ):
            return value
    except OSError:
        pass
    return os.uname().nodename


def process_start_time(pid):
    if type(pid) is not int or pid <= 0:
        return None
    try:
        with open(
            "/proc/%d/stat" % pid,
            "r",
            encoding="ascii",
            errors="replace",
        ) as handle:
            data = handle.read()
    except OSError:
        return None
    index = data.rfind(")")
    if index < 0:
        return None
    parts = data[index + 2 :].split()
    if len(parts) < 20:
        return None
    try:
        return int(parts[19])
    except ValueError:
        return None


def pid_state(pid, start_time):
    """Return "live", "dead" or "unknown" for a recorded owner process."""
    if type(pid) is not int or pid <= 0:
        return "unknown"
    try:
        with open(
            "/proc/self/stat", "r", encoding="ascii", errors="replace"
        ) as handle:
            handle.read(1)
    except OSError:
        # Without a usable /proc a missing PID directory proves nothing.
        return "unknown"
    actual = process_start_time(pid)
    if actual is None:
        try:
            os.lstat("/proc/%d" % pid)
        except FileNotFoundError:
            return "dead"
        except OSError:
            return "unknown"
        return "unknown"
    if actual != start_time:
        # The PID was reused by a younger, unrelated process.
        return "dead"
    return "live"


def validate_marker_doc(doc, job, sandbox):
    if (
        not isinstance(doc, dict)
        or set(doc) != MARKER_KEYS
        or type(doc.get("version")) is not int
        or doc.get("version") != MARKER_VERSION
        or not isinstance(doc.get("job"), str)
        or doc.get("job") != job
        or not isinstance(doc.get("sandbox"), str)
        or doc.get("sandbox") != sandbox
        or not isinstance(doc.get("host"), str)
        or not doc.get("host")
        or len(doc.get("host")) > 128
        or any(
            ord(ch) < 0x20 or ord(ch) == 0x7F for ch in doc.get("host")
        )
        or type(doc.get("pid")) is not int
        or doc.get("pid") <= 0
        or doc.get("pid") > 2**31 - 1
        or type(doc.get("start_time")) is not int
        or doc.get("start_time") < 0
    ):
        fail("state_invalid", "liveness marker has an invalid shape")
    return doc


def read_marker(state_dir, token, job, sandbox):
    path = os.path.join(state_dir, MARKER_PREFIX + token)
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return None
    except OSError as exc:
        fail("state_invalid", "cannot inspect liveness marker: %s" % exc)
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
        fail("state_invalid", "liveness marker is not a regular non-symlink file")
    if st.st_uid != os.getuid():
        fail("state_invalid", "liveness marker is not owned by the container user")
    if stat.S_IMODE(st.st_mode) & 0o077:
        fail("state_invalid", "liveness marker permissions are too broad")
    if st.st_size <= 0 or st.st_size > 4096:
        fail("state_invalid", "liveness marker size is invalid")
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return None
    except OSError as exc:
        fail("state_invalid", "cannot open liveness marker safely: %s" % exc)
    try:
        fst = os.fstat(fd)
        if (
            not stat.S_ISREG(fst.st_mode)
            or fst.st_uid != os.getuid()
            or stat.S_IMODE(fst.st_mode) & 0o077
            or fst.st_size <= 0
            or fst.st_size > 4096
        ):
            fail("state_invalid", "liveness marker changed during validation")
        raw = os.read(fd, 4097)
    finally:
        os.close(fd)
    try:
        doc = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
        fail("state_invalid", "liveness marker is not valid JSON: %s" % exc)
    return validate_marker_doc(doc, job, sandbox)


def marker_lock_path(state_dir, token):
    return os.path.join(
        state_dir, MARKER_PREFIX + token + MARKER_LOCK_SUFFIX
    )


def validate_marker_lock_file(state_dir, token):
    path = marker_lock_path(state_dir, token)
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return None
    except OSError as exc:
        fail("state_invalid", "cannot inspect liveness marker lock: %s" % exc)
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
        fail(
            "state_invalid",
            "liveness marker lock is not a regular non-symlink file",
        )
    if st.st_uid != os.getuid():
        fail(
            "state_invalid",
            "liveness marker lock is not owned by the container user",
        )
    if stat.S_IMODE(st.st_mode) & 0o077:
        fail("state_invalid", "liveness marker lock permissions are too broad")
    if st.st_size > 4096:
        fail("state_invalid", "liveness marker lock size is invalid")
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return None
    except OSError as exc:
        fail(
            "state_invalid",
            "cannot open liveness marker lock safely: %s" % exc,
        )
    try:
        fst = os.fstat(fd)
        if (
            not stat.S_ISREG(fst.st_mode)
            or fst.st_uid != os.getuid()
            or stat.S_IMODE(fst.st_mode) & 0o077
            or fst.st_size > 4096
        ):
            fail(
                "state_invalid",
                "liveness marker lock changed during validation",
            )
    finally:
        os.close(fd)
    return path


def probe_marker_lock(state_dir, token):
    path = validate_marker_lock_file(state_dir, token)
    if path is None:
        return False
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return False
    except OSError as exc:
        fail("state_invalid", "cannot open liveness marker lock safely: %s" % exc)
    try:
        fst = os.fstat(fd)
        if (
            not stat.S_ISREG(fst.st_mode)
            or fst.st_uid != os.getuid()
            or stat.S_IMODE(fst.st_mode) & 0o077
            or fst.st_size > 4096
        ):
            fail(
                "state_invalid",
                "liveness marker lock changed during validation",
            )
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        except OSError as exc:
            if exc.errno in (errno.EAGAIN, errno.EACCES):
                return True
            fail(
                "state_invalid",
                "cannot probe liveness marker lock: %s" % exc,
            )
        else:
            fcntl.flock(fd, fcntl.LOCK_UN)
            return False
    finally:
        os.close(fd)


def owner_liveness(token, owner):
    """Return "live", "dead" or "unknown"; preparation keeps the reference
    unless the owner is provably dead."""
    state = owner["state"]
    job = owner["job"]
    try:
        st = os.lstat(state)
    except FileNotFoundError:
        return "unknown"
    except OSError as exc:
        fail("state_invalid", "cannot inspect tracked owner state: %s" % exc)
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        fail("state_invalid", "tracked owner state is not a real directory")
    marker_doc = read_marker(state, token, job, root)
    lock_path = os.path.join(state, "job-run.lock")
    try:
        lst = os.lstat(lock_path)
    except FileNotFoundError:
        lst = None
    except OSError as exc:
        fail("state_invalid", "cannot inspect owner job lock: %s" % exc)
    if lst is not None:
        if stat.S_ISLNK(lst.st_mode) or not stat.S_ISREG(lst.st_mode):
            fail("state_invalid", "owner job lock is not a regular non-symlink file")
        if lst.st_uid != os.getuid():
            fail("state_invalid", "owner job lock is not owned by the container user")
        if stat.S_IMODE(lst.st_mode) & 0o077:
            fail("state_invalid", "owner job lock permissions are too broad")
        try:
            fd = os.open(lock_path, os.O_RDONLY | os.O_NOFOLLOW)
        except OSError as exc:
            fail("state_invalid", "cannot open owner job lock safely: %s" % exc)
        try:
            fst = os.fstat(fd)
            if (
                not stat.S_ISREG(fst.st_mode)
                or fst.st_uid != os.getuid()
                or stat.S_IMODE(fst.st_mode) & 0o077
            ):
                fail("state_invalid", "owner job lock changed during validation")
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return "live"
            except OSError as exc:
                if exc.errno in (errno.EAGAIN, errno.EACCES):
                    return "live"
                fail("state_invalid", "cannot probe owner job lock: %s" % exc)
            else:
                fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)
    # Validate and probe the marker lock before the missing-marker and
    # same-host PID fast paths: a tampered, symlinked or too-broad marker
    # lock must fail closed as state_invalid, and a live holder lock keeps
    # the owner live even when the marker file is gone.
    lock_live = probe_marker_lock(state, token)
    if marker_doc is None:
        # No marker: death is not provable during preparation; keep the
        # reference so a quiescent cleanup can retry.
        return "live" if lock_live else "unknown"
    if marker_doc["host"] == host_identity():
        return pid_state(marker_doc["pid"], marker_doc["start_time"])
    if lock_live:
        return "live"
    return "unknown"


def write_marker(token):
    try:
        st = os.lstat(state_path)
    except FileNotFoundError:
        try:
            os.makedirs(state_path, 0o700)
        except OSError as exc:
            fail("state_invalid", "cannot create liveness state directory: %s" % exc)
        st = os.lstat(state_path)
    except OSError as exc:
        fail("state_invalid", "cannot inspect liveness state directory: %s" % exc)
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        fail("state_invalid", "liveness state path is not a real directory")
    if st.st_uid != os.getuid():
        fail("state_invalid", "liveness state directory is not owned by the container user")
    marker_lock = validate_marker_lock_file(state_path, token)
    if marker_lock is not None and not probe_marker_lock(state_path, token):
        fail(
            "state_invalid",
            "liveness marker lock is not held; refusing to write tracking state",
        )
    path = os.path.join(state_path, MARKER_PREFIX + token)
    try:
        mst = os.lstat(path)
    except FileNotFoundError:
        mst = None
    except OSError as exc:
        fail("state_invalid", "cannot inspect liveness marker: %s" % exc)
    if mst is not None:
        read_marker(state_path, token, job_id, root)
    start_time = process_start_time(owner_pid)
    if start_time is None:
        fail(
            "state_invalid",
            "cannot determine owner process liveness metadata",
        )
    payload = {
        "version": MARKER_VERSION,
        "job": job_id,
        "sandbox": root,
        "host": host_identity(),
        "pid": owner_pid,
        "start_time": start_time,
    }
    data = (
        json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        + "\n"
    ).encode("utf-8")
    tmp = "%s.tmp.%d.%s" % (path, os.getpid(), os.urandom(8).hex())
    fd = None
    try:
        fd = os.open(
            tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600
        )
        os.fchmod(fd, 0o600)
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("short write")
            view = view[written:]
        os.fsync(fd)
        os.close(fd)
        fd = None
        os.replace(tmp, path)
    except OSError as exc:
        fail("state_invalid", "cannot write liveness marker: %s" % exc)
    finally:
        if fd is not None:
            os.close(fd)
        try:
            os.unlink(tmp)
        except OSError:
            pass


def remove_current_marker(token):
    path = os.path.join(state_path, MARKER_PREFIX + token)
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return
    except OSError:
        return
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
        return
    if st.st_uid != os.getuid() or stat.S_IMODE(st.st_mode) & 0o077:
        return
    try:
        os.unlink(path)
    except OSError:
        pass


def acquire_tracking_lock():
    lock_path = root + LOCK_SUFFIX
    try:
        st = os.lstat(lock_path)
    except FileNotFoundError:
        st = None
    except OSError as exc:
        fail("state_invalid", "cannot inspect tracking lock: %s" % exc)
    if st is not None:
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            fail("state_invalid", "tracking lock is not a regular non-symlink file")
        if st.st_uid != os.getuid():
            fail("state_invalid", "tracking lock is not owned by the container user")
        if stat.S_IMODE(st.st_mode) & 0o077:
            fail("state_invalid", "tracking lock permissions are too broad")
    try:
        fd = os.open(
            lock_path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600
        )
    except OSError as exc:
        fail("state_invalid", "cannot write tracking file: %s" % exc)
    try:
        fst = os.fstat(fd)
        if (
            not stat.S_ISREG(fst.st_mode)
            or fst.st_uid != os.getuid()
            or stat.S_IMODE(fst.st_mode) & 0o077
        ):
            fail("state_invalid", "tracking lock changed during validation")
        try:
            os.fchmod(fd, 0o600)
        except OSError as exc:
            fail("state_invalid", "cannot secure tracking lock: %s" % exc)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
        except OSError as exc:
            fail("state_invalid", "cannot lock tracking state: %s" % exc)
    except BaseException:
        os.close(fd)
        raise
    return fd


if (
    not root
    or not root.startswith("/")
    or root == "/"
    or root.endswith("/")
    or "//" in root
    or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in root)
    or any(part in ("", ".", "..") for part in root.split("/")[1:])
):
    fail("data_source_invalid", "invalid sandbox root")
validate_tracking_identity(deployment_id, "deployment identity")
validate_tracking_identity(generation, "generation identity")
if not JOB_ID_RE.fullmatch(job_id) or not valid_state_path(state_path):
    fail("state_invalid", "invalid job identity for preparation")
if not re.fullmatch(r"[1-9][0-9]{0,9}", owner_pid_text):
    fail("state_invalid", "invalid owner process identity for preparation")
owner_pid = int(owner_pid_text)
if owner_pid > 2**31 - 1:
    fail("state_invalid", "invalid owner process identity for preparation")
try:
    root_stat = os.lstat(root)
except OSError as exc:
    fail("data_source_invalid", "sandbox root is inaccessible: %s (%s)" % (root, exc))
if stat.S_ISLNK(root_stat.st_mode) or not stat.S_ISDIR(root_stat.st_mode):
    fail("data_source_invalid", "sandbox root is not a real directory")
flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0)
try:
    root_fd = os.open(root, flags)
except OSError as exc:
    fail("data_source_invalid", "cannot open sandbox root safely: %s" % exc)
root_fstat = os.fstat(root_fd)
sidecar = root + SIDECAR_SUFFIX
current_token = owner_token(job_id, state_path)


def validate_destination(destination):
    if (
        not destination
        or not destination.startswith("/")
        or destination == "/"
        or destination.endswith("/")
        or "//" in destination
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in destination)
    ):
        fail("data_source_invalid", "invalid mount destination")
    parts = destination.split("/")[1:]
    if any(part in ("", ".", "..") for part in parts):
        fail("data_source_invalid", "invalid mount destination")
    for protected in PROTECTED:
        if overlaps(destination, protected):
            fail(
                "mount_path_conflict",
                "destination overlaps protected container path %s" % protected,
            )
    return parts


def preflight_destination(parts, destination):
    fd = os.dup(root_fd)
    try:
        for index, part in enumerate(parts):
            last = index == len(parts) - 1
            try:
                st = os.lstat(part, dir_fd=fd)
            except FileNotFoundError:
                for remaining in range(index, len(parts)):
                    rel = "/".join(parts[: remaining + 1])
                    if rel not in planned_seen:
                        planned_seen.add(rel)
                        planned_paths.append(rel)
                return None
            except OSError as exc:
                fail(
                    "mount_path_conflict",
                    "cannot inspect destination %s: %s" % (destination, exc),
                )
            if int(st.st_dev) != int(root_fstat.st_dev):
                fail(
                    "mount_path_conflict",
                    "destination crosses a filesystem boundary: %s"
                    % destination,
                )
            if stat.S_ISLNK(st.st_mode):
                fail(
                    "mount_path_conflict",
                    "destination contains a symlink component: %s" % destination,
                )
            if last:
                rel = "/".join(parts)
                if stat.S_ISREG(st.st_mode):
                    return {
                        "destination": destination,
                        "rel": rel,
                        "content_type": "file",
                        "dev": int(st.st_dev),
                        "ino": int(st.st_ino),
                    }
                if not stat.S_ISDIR(st.st_mode):
                    fail(
                        "mount_path_conflict",
                        "destination contains a non-directory component: %s"
                        % destination,
                    )
                try:
                    next_fd = os.open(part, flags, dir_fd=fd)
                except OSError as exc:
                    fail(
                        "mount_path_conflict",
                        "cannot open destination component safely: %s (%s)"
                        % (destination, exc),
                    )
                os.close(fd)
                fd = next_fd
                nst = os.fstat(fd)
                if int(nst.st_dev) != int(root_fstat.st_dev):
                    fail(
                        "mount_path_conflict",
                        "destination crosses a filesystem boundary: %s"
                        % destination,
                    )
                try:
                    with os.scandir(fd) as entries:
                        nonempty = next(entries, None) is not None
                except OSError as exc:
                    fail(
                        "mount_path_conflict",
                        "cannot inspect destination %s: %s"
                        % (destination, exc),
                    )
                if not nonempty:
                    return None
                return {
                    "destination": destination,
                    "rel": rel,
                    "content_type": "directory",
                    "dev": int(nst.st_dev),
                    "ino": int(nst.st_ino),
                }
            if not stat.S_ISDIR(st.st_mode):
                fail(
                    "mount_path_conflict",
                    "destination contains a non-directory component: %s"
                    % destination,
                )
            try:
                next_fd = os.open(part, flags, dir_fd=fd)
            except OSError as exc:
                fail(
                    "mount_path_conflict",
                    "cannot open destination component safely: %s (%s)"
                    % (destination, exc),
                )
            os.close(fd)
            fd = next_fd
            nst = os.fstat(fd)
            if int(nst.st_dev) != int(root_fstat.st_dev):
                fail(
                    "mount_path_conflict",
                    "destination crosses a filesystem boundary: %s"
                    % destination,
                )
        return None
    finally:
        os.close(fd)


def fsync_fd(fd, what):
    try:
        os.fsync(fd)
    except OSError as exc:
        fail("quarantine_failed", "cannot fsync %s: %s" % (what, exc))


def valid_relative_path(rel):
    if (
        not isinstance(rel, str)
        or not rel
        or len(rel.encode("utf-8")) > 1024
        or rel.startswith("/")
        or rel.endswith("/")
        or "//" in rel
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in rel)
    ):
        return False
    parts = rel.split("/")
    return not any(part in ("", ".", "..") for part in parts)


def reject_manifest_duplicate_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def reject_manifest_constant(value):
    raise ValueError("non-finite JSON number")


def open_quarantine_base(create):
    parent = os.path.dirname(root)
    if not parent or parent == "/" or parent == root:
        fail("quarantine_failed", "invalid sandbox parent for quarantine")
    base_path = os.path.join(parent, QUARANTINE_DIR_NAME)
    if not create:
        try:
            os.lstat(base_path)
        except FileNotFoundError:
            return base_path, None
        except OSError as exc:
            fail("quarantine_failed", "cannot inspect quarantine base: %s" % exc)
    try:
        pst = os.lstat(parent)
    except OSError as exc:
        fail("quarantine_failed", "cannot inspect quarantine parent: %s" % exc)
    if stat.S_ISLNK(pst.st_mode) or not stat.S_ISDIR(pst.st_mode):
        fail("quarantine_failed", "quarantine parent is not a real directory")
    if pst.st_uid != os.getuid():
        fail("quarantine_failed", "quarantine parent is not owned by the container user")
    if int(pst.st_dev) != int(root_fstat.st_dev):
        fail(
            "quarantine_failed",
            "quarantine parent is on a different filesystem than the sandbox",
        )
    pflags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0)
    try:
        parent_fd = os.open(parent, pflags)
    except OSError as exc:
        fail("quarantine_failed", "cannot open quarantine parent safely: %s" % exc)
    try:
        pfst = os.fstat(parent_fd)
        if (
            stat.S_ISLNK(pfst.st_mode)
            or not stat.S_ISDIR(pfst.st_mode)
            or pfst.st_uid != os.getuid()
            or int(pfst.st_dev) != int(root_fstat.st_dev)
        ):
            fail("quarantine_failed", "quarantine parent changed during validation")
        try:
            bst = os.lstat(QUARANTINE_DIR_NAME, dir_fd=parent_fd)
        except FileNotFoundError:
            bst = None
        except OSError as exc:
            fail("quarantine_failed", "cannot inspect quarantine base: %s" % exc)
        if bst is None:
            if not create:
                return base_path, None
            try:
                os.mkdir(QUARANTINE_DIR_NAME, 0o700, dir_fd=parent_fd)
                fsync_fd(parent_fd, "quarantine base parent")
            except FileExistsError:
                pass
            except OSError as exc:
                fail("quarantine_failed", "cannot create quarantine base: %s" % exc)
            try:
                bst = os.lstat(QUARANTINE_DIR_NAME, dir_fd=parent_fd)
            except OSError as exc:
                fail(
                    "quarantine_failed",
                    "cannot inspect quarantine base after creation: %s" % exc,
                )
        if stat.S_ISLNK(bst.st_mode) or not stat.S_ISDIR(bst.st_mode):
            fail("quarantine_failed", "quarantine base is not a real directory")
        if bst.st_uid != os.getuid():
            fail("quarantine_failed", "quarantine base is not owned by the container user")
        if stat.S_IMODE(bst.st_mode) != 0o700:
            fail("quarantine_failed", "quarantine base permissions must be 0700")
        if int(bst.st_dev) != int(root_fstat.st_dev):
            fail(
                "quarantine_failed",
                "quarantine base is on a different filesystem than the sandbox",
            )
        try:
            base_fd = os.open(QUARANTINE_DIR_NAME, pflags, dir_fd=parent_fd)
        except OSError as exc:
            fail("quarantine_failed", "cannot open quarantine base safely: %s" % exc)
        try:
            bfst = os.fstat(base_fd)
            if (
                not stat.S_ISDIR(bfst.st_mode)
                or bfst.st_uid != os.getuid()
                or stat.S_IMODE(bfst.st_mode) != 0o700
                or int(bfst.st_dev) != int(root_fstat.st_dev)
            ):
                fail("quarantine_failed", "quarantine base changed during validation")
        except BaseException:
            os.close(base_fd)
            raise
        return base_path, base_fd
    finally:
        os.close(parent_fd)


def write_quarantine_manifest(qdir_fd, doc, qpath):
    data = (
        json.dumps(doc, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        + "\n"
    ).encode("utf-8")
    if len(data) > MAX_MANIFEST_BYTES:
        fail("quarantine_failed", "quarantine manifest is too large in %s" % qpath)
    tmp = "%s.tmp.%d.%s" % (MANIFEST_NAME, os.getpid(), os.urandom(8).hex())
    fd = None
    try:
        fd = os.open(
            tmp,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600,
            dir_fd=qdir_fd,
        )
        os.fchmod(fd, 0o600)
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("short write")
            view = view[written:]
        os.fsync(fd)
        os.close(fd)
        fd = None
        os.replace(
            tmp,
            MANIFEST_NAME,
            src_dir_fd=qdir_fd,
            dst_dir_fd=qdir_fd,
        )
        fsync_fd(qdir_fd, "quarantine directory")
    except OSError as exc:
        fail("quarantine_failed", "cannot write quarantine manifest in %s: %s" % (qpath, exc))
    finally:
        if fd is not None:
            os.close(fd)
        try:
            os.unlink(tmp, dir_fd=qdir_fd)
        except OSError:
            pass


def read_quarantine_manifest(qdir_fd, qpath):
    try:
        lst = os.lstat(MANIFEST_NAME, dir_fd=qdir_fd)
    except OSError as exc:
        fail("quarantine_state_invalid", "cannot inspect quarantine manifest in %s: %s" % (qpath, exc))
    if stat.S_ISLNK(lst.st_mode) or not stat.S_ISREG(lst.st_mode):
        fail("quarantine_state_invalid", "quarantine manifest is not a regular file in %s" % qpath)
    if lst.st_uid != os.getuid() or stat.S_IMODE(lst.st_mode) != 0o600:
        fail("quarantine_state_invalid", "quarantine manifest owner or mode is invalid in %s" % qpath)
    if lst.st_size <= 0 or lst.st_size > MAX_MANIFEST_BYTES:
        fail("quarantine_state_invalid", "quarantine manifest size is invalid in %s" % qpath)
    try:
        fd = os.open(MANIFEST_NAME, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=qdir_fd)
    except OSError as exc:
        fail("quarantine_state_invalid", "cannot open quarantine manifest in %s: %s" % (qpath, exc))
    try:
        fst = os.fstat(fd)
        if (
            not stat.S_ISREG(fst.st_mode)
            or fst.st_uid != os.getuid()
            or stat.S_IMODE(fst.st_mode) != 0o600
            or fst.st_size <= 0
            or fst.st_size > MAX_MANIFEST_BYTES
        ):
            fail("quarantine_state_invalid", "quarantine manifest changed during validation in %s" % qpath)
        raw = os.read(fd, MAX_MANIFEST_BYTES + 1)
    finally:
        os.close(fd)
    if len(raw) > MAX_MANIFEST_BYTES:
        fail("quarantine_state_invalid", "quarantine manifest is too large in %s" % qpath)
    try:
        return json.loads(
            raw.decode("utf-8"),
            object_pairs_hook=reject_manifest_duplicate_keys,
            parse_constant=reject_manifest_constant,
        )
    except (UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
        fail("quarantine_state_invalid", "quarantine manifest is invalid JSON in %s: %s" % (qpath, exc))


def validate_quarantine_manifest(doc, qid, qpath):
    if not isinstance(doc, dict) or set(doc) != MANIFEST_KEYS:
        fail("quarantine_state_invalid", "quarantine manifest shape is invalid in %s" % qpath)
    if type(doc.get("version")) is not int or doc.get("version") != QUARANTINE_VERSION:
        fail("quarantine_state_invalid", "quarantine manifest version is invalid in %s" % qpath)
    state = doc.get("state")
    if state not in ("prepared", "complete", "aborted"):
        fail("quarantine_state_invalid", "quarantine manifest state is invalid in %s" % qpath)
    if doc.get("quarantine_id") != qid:
        fail("quarantine_state_invalid", "quarantine manifest id mismatch in %s" % qpath)
    created_at = doc.get("created_at")
    if (
        not isinstance(created_at, str)
        or not created_at
        or len(created_at) > 64
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in created_at)
    ):
        fail("quarantine_state_invalid", "quarantine manifest timestamp is invalid in %s" % qpath)
    if doc.get("sandbox") != root:
        fail("quarantine_state_invalid", "quarantine manifest sandbox mismatch in %s" % qpath)
    for label in ("sandbox_dev", "sandbox_ino"):
        if type(doc.get(label)) is not int or doc.get(label) < 0:
            fail("quarantine_state_invalid", "quarantine manifest %s is invalid in %s" % (label, qpath))
    if doc.get("deployment_id") != deployment_id or doc.get("generation") != generation:
        fail("quarantine_state_invalid", "quarantine manifest identity mismatch in %s" % qpath)
    if not isinstance(doc.get("job_id"), str) or not JOB_ID_RE.fullmatch(doc.get("job_id")):
        fail("quarantine_state_invalid", "quarantine manifest job identity is invalid in %s" % qpath)
    if not isinstance(doc.get("owner_token"), str) or not TOKEN_RE.fullmatch(doc.get("owner_token")):
        fail("quarantine_state_invalid", "quarantine manifest owner token is invalid in %s" % qpath)
    rel = doc.get("relative_path")
    destination = doc.get("destination")
    if not valid_relative_path(rel) or destination != "/" + rel:
        fail("quarantine_state_invalid", "quarantine manifest destination is invalid in %s" % qpath)
    for protected in PROTECTED:
        if overlaps(destination, protected):
            fail("quarantine_state_invalid", "quarantine manifest destination overlaps protected path in %s" % qpath)
    if doc.get("content_type") not in ("directory", "file"):
        fail("quarantine_state_invalid", "quarantine manifest content type is invalid in %s" % qpath)
    for label in ("source_dev", "source_ino"):
        value = doc.get(label)
        if type(value) is not int or value < 0:
            fail("quarantine_state_invalid", "quarantine manifest %s is invalid in %s" % (label, qpath))
    if doc.get("payload") != "payload":
        fail("quarantine_state_invalid", "quarantine manifest payload field is invalid in %s" % qpath)
    removed = doc.get("tracking_paths_removed")
    if (
        not isinstance(removed, list)
        or len(removed) > MAX_TRACKED_PATHS
        or any(not valid_relative_path(item) for item in removed)
    ):
        fail("quarantine_state_invalid", "quarantine manifest tracking list is invalid in %s" % qpath)
    reason = doc.get("reason")
    if (
        not isinstance(reason, str)
        or not reason
        or len(reason) > 1024
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in reason)
    ):
        fail("quarantine_state_invalid", "quarantine manifest reason is invalid in %s" % qpath)
    return doc


def inspect_quarantine_directory(qdir_fd, qpath):
    tmp_names = []
    payload_stat = None
    try:
        with os.scandir(qdir_fd) as entries:
            for entry in entries:
                name = entry.name
                if name == MANIFEST_NAME:
                    continue
                if name == "payload":
                    lst = os.lstat(name, dir_fd=qdir_fd)
                    if stat.S_ISLNK(lst.st_mode):
                        fail("quarantine_state_invalid", "quarantine payload is a symlink in %s" % qpath)
                    if not (stat.S_ISDIR(lst.st_mode) or stat.S_ISREG(lst.st_mode)):
                        fail("quarantine_state_invalid", "quarantine payload has an invalid type in %s" % qpath)
                    payload_stat = lst
                    continue
                if name.startswith(MANIFEST_NAME + ".tmp."):
                    lst = os.lstat(name, dir_fd=qdir_fd)
                    if (
                        stat.S_ISLNK(lst.st_mode)
                        or not stat.S_ISREG(lst.st_mode)
                        or lst.st_uid != os.getuid()
                        or stat.S_IMODE(lst.st_mode) != 0o600
                        or lst.st_size > MAX_MANIFEST_BYTES
                    ):
                        fail("quarantine_state_invalid", "quarantine temp manifest is invalid in %s" % qpath)
                    tmp_names.append(name)
                    continue
                fail("quarantine_state_invalid", "unexpected entry in quarantine directory %s: %s" % (qpath, name))
    except OSError as exc:
        fail("quarantine_state_invalid", "cannot inspect quarantine directory %s: %s" % (qpath, exc))
    return tmp_names, payload_stat


def inspect_existing_destination(destination):
    parts = destination.split("/")[1:]
    fd = os.dup(root_fd)
    try:
        for index, part in enumerate(parts):
            last = index == len(parts) - 1
            try:
                st = os.lstat(part, dir_fd=fd)
            except FileNotFoundError:
                return None
            except OSError as exc:
                fail("quarantine_state_invalid", "cannot inspect quarantine destination %s: %s" % (destination, exc))
            if int(st.st_dev) != int(root_fstat.st_dev):
                fail("quarantine_state_invalid", "quarantine destination crosses filesystem boundary: %s" % destination)
            if stat.S_ISLNK(st.st_mode):
                fail("quarantine_state_invalid", "quarantine destination contains a symlink: %s" % destination)
            if last:
                if stat.S_ISREG(st.st_mode):
                    return {"type": "file", "dev": int(st.st_dev), "ino": int(st.st_ino), "empty": False}
                if not stat.S_ISDIR(st.st_mode):
                    fail("quarantine_state_invalid", "quarantine destination has an invalid type: %s" % destination)
                try:
                    next_fd = os.open(part, flags, dir_fd=fd)
                except OSError as exc:
                    fail("quarantine_state_invalid", "cannot open quarantine destination %s: %s" % (destination, exc))
                os.close(fd)
                fd = next_fd
                fst = os.fstat(fd)
                if int(fst.st_dev) != int(root_fstat.st_dev):
                    fail("quarantine_state_invalid", "quarantine destination crosses filesystem boundary: %s" % destination)
                try:
                    with os.scandir(fd) as entries:
                        empty = next(entries, None) is None
                except OSError as exc:
                    fail("quarantine_state_invalid", "cannot inspect quarantine destination %s: %s" % (destination, exc))
                return {"type": "directory", "dev": int(fst.st_dev), "ino": int(fst.st_ino), "empty": empty}
            if not stat.S_ISDIR(st.st_mode):
                fail("quarantine_state_invalid", "quarantine destination ancestor is not a directory: %s" % destination)
            try:
                next_fd = os.open(part, flags, dir_fd=fd)
            except OSError as exc:
                fail("quarantine_state_invalid", "cannot open quarantine destination %s: %s" % (destination, exc))
            os.close(fd)
            fd = next_fd
            fst = os.fstat(fd)
            if int(fst.st_dev) != int(root_fstat.st_dev):
                fail("quarantine_state_invalid", "quarantine destination crosses filesystem boundary: %s" % destination)
        return None
    finally:
        os.close(fd)


def remove_aborted_quarantine_dir(base_fd, base_path, name, qdir_fd, tmp_names, qpath):
    for tmp in tmp_names:
        try:
            os.unlink(tmp, dir_fd=qdir_fd)
        except FileNotFoundError:
            pass
        except OSError as exc:
            fail("quarantine_state_invalid", "cannot remove quarantine temp file in %s: %s" % (qpath, exc))
    try:
        os.unlink(MANIFEST_NAME, dir_fd=qdir_fd)
    except FileNotFoundError:
        pass
    except OSError as exc:
        fail("quarantine_state_invalid", "cannot remove quarantine manifest in %s: %s" % (qpath, exc))
    fsync_fd(qdir_fd, "quarantine directory")


def remove_empty_quarantine_dir(base_fd, name, qpath):
    try:
        os.rmdir(name, dir_fd=base_fd)
    except OSError as exc:
        fail("quarantine_state_invalid", "cannot remove empty quarantine directory %s: %s" % (qpath, exc))
    fsync_fd(base_fd, "quarantine base")


def recover_quarantine(base_fd, base_path):
    names = []
    try:
        with os.scandir(base_fd) as entries:
            for entry in entries:
                names.append(entry.name)
                if len(names) > MAX_QUARANTINE_ENTRIES:
                    fail(
                        "quarantine_state_invalid",
                        "quarantine base %s exceeds %d entries"
                        % (base_path, MAX_QUARANTINE_ENTRIES),
                    )
    except OSError as exc:
        fail("quarantine_state_invalid", "cannot scan quarantine base %s: %s" % (base_path, exc))
    qflags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0)
    for name in sorted(names):
        qpath = os.path.join(base_path, name)
        if not QUARANTINE_ID_RE.fullmatch(name):
            fail("quarantine_state_invalid", "unexpected quarantine entry in %s: %s" % (base_path, name))
        try:
            qst = os.lstat(name, dir_fd=base_fd)
        except OSError as exc:
            fail("quarantine_state_invalid", "cannot inspect quarantine directory %s: %s" % (qpath, exc))
        if stat.S_ISLNK(qst.st_mode) or not stat.S_ISDIR(qst.st_mode):
            fail("quarantine_state_invalid", "quarantine entry is not a real directory: %s" % qpath)
        if qst.st_uid != os.getuid() or stat.S_IMODE(qst.st_mode) != 0o700:
            fail("quarantine_state_invalid", "quarantine directory owner or mode is invalid: %s" % qpath)
        if int(qst.st_dev) != int(root_fstat.st_dev):
            fail("quarantine_state_invalid", "quarantine directory is on a different filesystem: %s" % qpath)
        try:
            qdir_fd = os.open(name, qflags, dir_fd=base_fd)
        except OSError as exc:
            fail("quarantine_state_invalid", "cannot open quarantine directory %s: %s" % (qpath, exc))
        try:
            qfst = os.fstat(qdir_fd)
            if (
                not stat.S_ISDIR(qfst.st_mode)
                or qfst.st_uid != os.getuid()
                or stat.S_IMODE(qfst.st_mode) != 0o700
                or int(qfst.st_dev) != int(root_fstat.st_dev)
            ):
                fail("quarantine_state_invalid", "quarantine directory changed during validation: %s" % qpath)
            tmp_names, payload_stat = inspect_quarantine_directory(qdir_fd, qpath)
            try:
                os.lstat(MANIFEST_NAME, dir_fd=qdir_fd)
                manifest_present = True
            except FileNotFoundError:
                manifest_present = False
            except OSError as exc:
                fail("quarantine_state_invalid", "cannot inspect quarantine manifest in %s: %s" % (qpath, exc))
            if not manifest_present:
                if payload_stat is not None:
                    fail("quarantine_state_invalid", "quarantine payload exists without manifest in %s" % qpath)
                remove_aborted_quarantine_dir(base_fd, base_path, name, qdir_fd, tmp_names, qpath)
                os.close(qdir_fd)
                qdir_fd = None
                remove_empty_quarantine_dir(base_fd, name, qpath)
                continue
            doc = validate_quarantine_manifest(
                read_quarantine_manifest(qdir_fd, qpath), name, qpath
            )
            content_type = doc["content_type"]
            source_dev = doc["source_dev"]
            source_ino = doc["source_ino"]
            if payload_stat is not None:
                is_dir = stat.S_ISDIR(payload_stat.st_mode)
                actual_type = "directory" if is_dir else "file"
                if (
                    actual_type != content_type
                    or int(payload_stat.st_dev) != source_dev
                    or int(payload_stat.st_ino) != source_ino
                ):
                    fail("quarantine_state_invalid", "quarantine payload metadata mismatch in %s" % qpath)
            state = doc["state"]
            sandbox_changed = (
                doc["sandbox_dev"] != int(root_fstat.st_dev)
                or doc["sandbox_ino"] != int(root_fstat.st_ino)
            )
            if sandbox_changed:
                if state == "aborted":
                    if payload_stat is not None:
                        fail("quarantine_state_invalid", "aborted quarantine still contains payload in %s" % qpath)
                    remove_aborted_quarantine_dir(base_fd, base_path, name, qdir_fd, tmp_names, qpath)
                    os.close(qdir_fd)
                    qdir_fd = None
                    remove_empty_quarantine_dir(base_fd, name, qpath)
                    continue
                if payload_stat is None:
                    # Old sandbox generation aborted before moving content; no
                    # payload exists and the old destination is gone, so the
                    # abandoned transaction directory can be removed safely.
                    remove_aborted_quarantine_dir(base_fd, base_path, name, qdir_fd, tmp_names, qpath)
                    os.close(qdir_fd)
                    qdir_fd = None
                    remove_empty_quarantine_dir(base_fd, name, qpath)
                    continue
                if state == "prepared":
                    doc = dict(doc)
                    doc["state"] = "complete"
                    write_quarantine_manifest(qdir_fd, doc, qpath)
                continue
            dest_info = inspect_existing_destination(doc["destination"])
            dest_matches_source = bool(
                dest_info is not None
                and dest_info["type"] == content_type
                and dest_info["dev"] == source_dev
                and dest_info["ino"] == source_ino
            )
            if state == "complete":
                if payload_stat is None:
                    fail("quarantine_state_invalid", "complete quarantine is missing payload in %s" % qpath)
                if dest_matches_source:
                    fail("quarantine_state_invalid", "quarantine destination still matches preserved payload in %s" % qpath)
                continue
            if state == "aborted":
                if payload_stat is not None:
                    fail("quarantine_state_invalid", "aborted quarantine still contains payload in %s" % qpath)
                if not dest_matches_source:
                    fail("quarantine_state_invalid", "aborted quarantine destination is ambiguous in %s" % qpath)
                remove_aborted_quarantine_dir(base_fd, base_path, name, qdir_fd, tmp_names, qpath)
                os.close(qdir_fd)
                qdir_fd = None
                remove_empty_quarantine_dir(base_fd, name, qpath)
                continue
            if payload_stat is not None:
                if dest_info is not None and not (dest_info["type"] == "directory" and dest_info["empty"]):
                    fail("quarantine_state_invalid", "quarantine payload and non-empty destination both exist in %s" % qpath)
                doc = dict(doc)
                doc["state"] = "complete"
                write_quarantine_manifest(qdir_fd, doc, qpath)
                continue
            if not dest_matches_source:
                fail("quarantine_state_invalid", "prepared quarantine has no payload and ambiguous destination in %s" % qpath)
            remove_aborted_quarantine_dir(base_fd, base_path, name, qdir_fd, tmp_names, qpath)
            os.close(qdir_fd)
            qdir_fd = None
            remove_empty_quarantine_dir(base_fd, name, qpath)
        finally:
            if qdir_fd is not None:
                os.close(qdir_fd)


def quarantine_destination(candidate, base_fd, base_path):
    destination = candidate["destination"]
    rel = candidate["rel"]
    parts = rel.split("/")
    parent_fd = os.dup(root_fd)
    qdir_fd = None
    try:
        try:
            for component in parts[:-1]:
                next_fd = os.open(component, flags, dir_fd=parent_fd)
                os.close(parent_fd)
                parent_fd = next_fd
            lst = os.lstat(parts[-1], dir_fd=parent_fd)
        except OSError as exc:
            fail("quarantine_failed", "cannot re-open destination %s: %s" % (destination, exc))
        if (
            stat.S_ISLNK(lst.st_mode)
            or int(lst.st_dev) != candidate["dev"]
            or int(lst.st_ino) != candidate["ino"]
        ):
            fail("mount_path_conflict", "destination changed during preparation: %s" % destination)
        if candidate["content_type"] == "file":
            if not stat.S_ISREG(lst.st_mode):
                fail("mount_path_conflict", "destination changed during preparation: %s" % destination)
        else:
            if not stat.S_ISDIR(lst.st_mode):
                fail("mount_path_conflict", "destination changed during preparation: %s" % destination)
            try:
                leaf_fd = os.open(parts[-1], flags, dir_fd=parent_fd)
            except OSError as exc:
                fail("mount_path_conflict", "cannot inspect destination %s: %s" % (destination, exc))
            try:
                with os.scandir(leaf_fd) as entries:
                    still_nonempty = next(entries, None) is not None
            finally:
                os.close(leaf_fd)
            if not still_nonempty:
                fail("mount_path_conflict", "destination changed during preparation: %s" % destination)
        qid = None
        for attempt in range(16):
            candidate_id = "q-%s-%s-%s" % (
                time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()),
                current_token[:12],
                os.urandom(4).hex(),
            )
            try:
                os.mkdir(candidate_id, 0o700, dir_fd=base_fd)
                fsync_fd(base_fd, "quarantine base")
                qid = candidate_id
                break
            except FileExistsError:
                continue
            except OSError as exc:
                fail("quarantine_failed", "cannot create quarantine directory: %s" % exc)
        if qid is None:
            fail("quarantine_failed", "cannot allocate unique quarantine directory")
        qpath = os.path.join(base_path, qid)
        try:
            qdir_fd = os.open(
                qid,
                os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0),
                dir_fd=base_fd,
            )
        except OSError as exc:
            fail("quarantine_failed", "cannot open quarantine directory %s: %s" % (qpath, exc))
        qfst = os.fstat(qdir_fd)
        if (
            not stat.S_ISDIR(qfst.st_mode)
            or qfst.st_uid != os.getuid()
            or stat.S_IMODE(qfst.st_mode) != 0o700
            or int(qfst.st_dev) != int(root_fstat.st_dev)
        ):
            fail("quarantine_failed", "quarantine directory validation failed: %s" % qpath)
        doc = {
            "version": QUARANTINE_VERSION,
            "state": "prepared",
            "quarantine_id": qid,
            "created_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "sandbox": root,
            "sandbox_dev": int(root_fstat.st_dev),
            "sandbox_ino": int(root_fstat.st_ino),
            "deployment_id": deployment_id,
            "generation": generation,
            "job_id": job_id,
            "owner_token": current_token,
            "destination": destination,
            "relative_path": rel,
            "content_type": candidate["content_type"],
            "source_dev": candidate["dev"],
            "source_ino": candidate["ino"],
            "payload": "payload",
            "tracking_paths_removed": list(candidate["tracking_paths_removed"]),
            "reason": "pre-existing sandbox destination content",
        }
        write_quarantine_manifest(qdir_fd, doc, qpath)
        try:
            os.rename(parts[-1], "payload", src_dir_fd=parent_fd, dst_dir_fd=qdir_fd)
        except OSError as exc:
            fail(
                "quarantine_failed",
                "cannot move destination %s into quarantine %s: %s"
                % (destination, qpath, exc),
            )
        fsync_fd(parent_fd, "sandbox destination parent")
        fsync_fd(qdir_fd, "quarantine directory")
        complete = dict(doc)
        complete["state"] = "complete"
        write_quarantine_manifest(qdir_fd, complete, qpath)
        sys.stderr.write(
            "data mount warning [destination_quarantined]: preserved pre-existing "
            "sandbox content for %s at %s (manifest %s)\n"
            % (destination, qpath, os.path.join(qpath, MANIFEST_NAME))
        )
    finally:
        os.close(parent_fd)
        if qdir_fd is not None:
            os.close(qdir_fd)

def rollback_created(entries):
    ordered = sorted(
        entries.keys(),
        key=lambda item: (item.count("/") + 1, len(item)),
        reverse=True,
    )
    for rel in ordered:
        parts = rel.split("/")
        fd = os.dup(root_fd)
        try:
            usable = True
            for component in parts[:-1]:
                try:
                    next_fd = os.open(component, flags, dir_fd=fd)
                except OSError:
                    usable = False
                    break
                os.close(fd)
                fd = next_fd
            if not usable:
                continue
            leaf = parts[-1]
            try:
                leaf_stat = os.lstat(leaf, dir_fd=fd)
            except OSError:
                continue
            if stat.S_ISLNK(leaf_stat.st_mode) or not stat.S_ISDIR(
                leaf_stat.st_mode
            ):
                continue
            try:
                os.rmdir(leaf, dir_fd=fd)
            except OSError:
                continue
        finally:
            os.close(fd)


def write_tracking(entries, owners):
    referenced = sorted(
        {token for entry in entries.values() for token in entry["owners"]}
    )
    payload = {
        "version": TRACKING_VERSION,
        "sandbox": root,
        "deployment_id": deployment_id,
        "generation": generation,
        "sandbox_dev": int(root_fstat.st_dev),
        "sandbox_ino": int(root_fstat.st_ino),
        "owners": {token: owners[token] for token in referenced},
        "entries": sorted(entries.values(), key=lambda item: item["path"]),
    }
    data = (
        json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        + "\n"
    ).encode("utf-8")
    if len(data) > MAX_TRACKING_BYTES:
        fail("state_invalid", "tracking state exceeds size limit")
    tmp = "%s.tmp.%d.%s" % (sidecar, os.getpid(), os.urandom(8).hex())
    fd = None
    try:
        fd = os.open(
            tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600
        )
        os.fchmod(fd, 0o600)
        view = memoryview(data)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("short write")
            view = view[written:]
        os.fsync(fd)
        os.close(fd)
        fd = None
        os.replace(tmp, sidecar)
    except OSError as exc:
        fail("state_invalid", "cannot write tracking file: %s" % exc)
    finally:
        if fd is not None:
            os.close(fd)
        try:
            os.unlink(tmp)
        except OSError:
            pass


lock_fd = acquire_tracking_lock()
try:
    existing_entries = {}
    owners = {}
    sidecar_existed = False
    try:
        st = os.lstat(sidecar)
    except FileNotFoundError:
        st = None
    except OSError as exc:
        fail("state_invalid", "cannot inspect tracking file: %s" % exc)
    if st is not None:
        sidecar_existed = True
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            fail("state_invalid", "tracking file is not a regular non-symlink file")
        if st.st_uid != os.getuid():
            fail("state_invalid", "tracking file is not owned by the container user")
        if stat.S_IMODE(st.st_mode) & 0o077:
            fail("state_invalid", "tracking file permissions are too broad")
        if st.st_size <= 0 or st.st_size > MAX_TRACKING_BYTES:
            fail("state_invalid", "tracking file size is invalid")
        try:
            fd = os.open(sidecar, os.O_RDONLY | os.O_NOFOLLOW)
        except FileNotFoundError:
            sidecar_existed = False
            st = None
        except OSError as exc:
            fail("state_invalid", "cannot open tracking file safely: %s" % exc)
        else:
            try:
                fst = os.fstat(fd)
                if (
                    not stat.S_ISREG(fst.st_mode)
                    or fst.st_uid != os.getuid()
                    or stat.S_IMODE(fst.st_mode) & 0o077
                    or fst.st_size <= 0
                    or fst.st_size > MAX_TRACKING_BYTES
                ):
                    fail("state_invalid", "tracking file changed during validation")
                chunks = []
                total = 0
                while True:
                    chunk = os.read(fd, 8192)
                    if not chunk:
                        break
                    total += len(chunk)
                    if total > MAX_TRACKING_BYTES:
                        fail("state_invalid", "tracking file is too large")
                    chunks.append(chunk)
                raw = b"".join(chunks)
            finally:
                os.close(fd)
            try:
                doc = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
                fail("state_invalid", "tracking file is not valid JSON: %s" % exc)
            REQUIRED_KEYS = {
                "version",
                "sandbox",
                "deployment_id",
                "generation",
                "owners",
                "entries",
            }
            OPTIONAL_KEYS = {"sandbox_dev", "sandbox_ino"}
            if not isinstance(doc, dict):
                fail("state_invalid", "tracking file has an invalid shape")
            version = doc.get("version")
            if type(version) is int and version == 1:
                fail(
                    "state_invalid",
                    "legacy version 1 tracking file has no per-job owners; "
                    "refusing to modify it. Stop any container using sandbox %s, "
                    "inspect the recorded entries, remove stale empty mountpoint "
                    "directories, delete %s, and retry (see README: Upgrading "
                    "from v1 tracking state)." % (root, sidecar),
                )
            if (
                not REQUIRED_KEYS.issubset(doc)
                or not set(doc).issubset(REQUIRED_KEYS | OPTIONAL_KEYS)
            ):
                fail("state_invalid", "tracking file has an invalid shape")
            if version != TRACKING_VERSION:
                fail("state_invalid", "tracking file has an unsupported version")
            if doc.get("sandbox") != root:
                fail("state_invalid", "tracking file belongs to a different sandbox path")
            if doc.get("deployment_id") != deployment_id:
                fail("state_invalid", "tracking file deployment identity mismatch")
            if doc.get("generation") != generation:
                fail("state_invalid", "tracking file generation identity mismatch")
            for optional_int in ("sandbox_dev", "sandbox_ino"):
                if optional_int in doc and type(doc[optional_int]) is not int:
                    fail("state_invalid", "tracking file has invalid sandbox metadata")
            doc_owners = doc.get("owners")
            if (
                not isinstance(doc_owners, dict)
                or not doc_owners
                or len(doc_owners) > MAX_TRACKED_PATHS
            ):
                fail("state_invalid", "tracking file has an invalid owner list")
            for token, owner in doc_owners.items():
                if (
                    not isinstance(token, str)
                    or not TOKEN_RE.fullmatch(token)
                    or not isinstance(owner, dict)
                    or set(owner) != {"job", "state"}
                ):
                    fail("state_invalid", "tracking file has an invalid owner")
                job_value = owner.get("job")
                state_value = owner.get("state")
                if (
                    not isinstance(job_value, str)
                    or not JOB_ID_RE.fullmatch(job_value)
                    or not valid_state_path(state_value)
                    or owner_token(job_value, state_value) != token
                ):
                    fail("state_invalid", "tracking file has an invalid owner identity")
                owners[token] = {"job": job_value, "state": state_value}
            doc_entries = doc.get("entries")
            if not isinstance(doc_entries, list) or len(doc_entries) > MAX_TRACKED_PATHS:
                fail("state_invalid", "tracking file has an invalid entry list")
            live_cache = {}
            for entry in doc_entries:
                if (
                    not isinstance(entry, dict)
                    or "path" not in entry
                    or "owners" not in entry
                    or not set(entry).issubset({"path", "dev", "ino", "owners"})
                ):
                    fail("state_invalid", "tracking file has an invalid entry")
                for optional_int in ("dev", "ino"):
                    if optional_int in entry and type(entry[optional_int]) is not int:
                        fail("state_invalid", "tracking file has an invalid entry metadata")
                rel = entry.get("path")
                if (
                    not isinstance(rel, str)
                    or not rel
                    or len(rel.encode("utf-8")) > 1024
                    or rel.startswith("/")
                    or rel.endswith("/")
                    or "//" in rel
                    or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in rel)
                ):
                    fail("state_invalid", "tracking file contains an invalid path")
                parts = rel.split("/")
                if any(part in ("", ".", "..") for part in parts):
                    fail("state_invalid", "tracking file contains an invalid path")
                destination = "/" + rel
                for protected in PROTECTED:
                    if overlaps(destination, protected):
                        fail(
                            "state_invalid",
                            "tracking file path overlaps protected container path %s"
                            % protected,
                        )
                entry_owners = entry.get("owners")
                if (
                    not isinstance(entry_owners, list)
                    or not entry_owners
                    or len(entry_owners) > len(owners)
                    or any(
                        not isinstance(token, str) or token not in owners
                        for token in entry_owners
                    )
                    or len(set(entry_owners)) != len(entry_owners)
                ):
                    fail("state_invalid", "tracking file has invalid entry owners")
                if rel in existing_entries:
                    fail("state_invalid", "tracking file contains a duplicate path")
                remaining = []
                for token in entry_owners:
                    if token == current_token:
                        remaining.append(token)
                        continue
                    if token not in live_cache:
                        live_cache[token] = owner_liveness(token, owners[token])
                    if live_cache[token] != "dead":
                        remaining.append(token)
                if remaining:
                    existing_entries[rel] = {
                        "path": rel,
                        "dev": entry.get("dev", 0),
                        "ino": entry.get("ino", 0),
                        "owners": remaining,
                    }

    owners[current_token] = {"job": job_id, "state": state_path}

    planned_paths = []
    planned_seen = set()
    quarantine_candidates = []
    for destination in destinations:
        parts = validate_destination(destination)
        candidate = preflight_destination(parts, destination)
        if candidate is not None:
            rel = candidate["rel"]
            if rel not in planned_seen:
                planned_seen.add(rel)
                planned_paths.append(rel)
            quarantine_candidates.append(candidate)

    removed_tracking = set()
    for candidate in quarantine_candidates:
        rel = candidate["rel"]
        removed = []
        for erel in sorted(existing_entries):
            if erel == rel or erel.startswith(rel + "/"):
                removed.append(erel)
                for token in existing_entries[erel]["owners"]:
                    if token != current_token:
                        fail(
                            "mount_path_conflict",
                            "destination is in use by a live job: %s"
                            % candidate["destination"],
                        )
        candidate["tracking_paths_removed"] = removed
        removed_tracking.update(removed)
    if removed_tracking:
        existing_entries = {
            rel: entry
            for rel, entry in existing_entries.items()
            if rel not in removed_tracking
        }

    # Reconcile any interrupted quarantine transaction before validating or
    # mutating destinations.  Opening without create leaves the quarantine base
    # absent on fail-closed validation errors and clean runs.
    _recovery_base_path, recovery_base_fd = open_quarantine_base(False)
    if recovery_base_fd is not None:
        try:
            recover_quarantine(recovery_base_fd, _recovery_base_path)
        finally:
            os.close(recovery_base_fd)

    claimed_existing = set()
    for destination in destinations:
        parts = destination.split("/")[1:]
        for index in range(len(parts)):
            rel = "/".join(parts[: index + 1])
            if rel in existing_entries:
                claimed_existing.add(rel)
    will_track = bool(planned_paths or claimed_existing)

    prospective_entries = {}
    for rel, entry in existing_entries.items():
        tokens = set(entry["owners"])
        if rel in claimed_existing:
            tokens.add(current_token)
        prospective_entries[rel] = {
            "path": rel,
            "dev": MAX_INT_PLACEHOLDER,
            "ino": MAX_INT_PLACEHOLDER,
            "owners": sorted(tokens),
        }
    for rel in planned_paths:
        old = prospective_entries.get(rel)
        tokens = {current_token}
        if old is not None:
            tokens.update(old["owners"])
        prospective_entries[rel] = {
            "path": rel,
            "dev": MAX_INT_PLACEHOLDER,
            "ino": MAX_INT_PLACEHOLDER,
            "owners": sorted(tokens),
        }
    referenced_prospective = {
        token
        for entry in prospective_entries.values()
        for token in entry["owners"]
    }
    prospective_owner_map = {
        token: owners[token]
        for token in sorted(referenced_prospective)
    }
    if len(prospective_entries) > MAX_TRACKED_PATHS:
        fail(
            "state_invalid",
            "too many tracked mountpoint directories (%d > %d)"
            % (len(prospective_entries), MAX_TRACKED_PATHS),
        )
    if prospective_entries:
        preview = {
            "version": TRACKING_VERSION,
            "sandbox": root,
            "deployment_id": deployment_id,
            "generation": generation,
            "sandbox_dev": MAX_INT_PLACEHOLDER,
            "sandbox_ino": MAX_INT_PLACEHOLDER,
            "owners": prospective_owner_map,
            "entries": sorted(
                prospective_entries.values(), key=lambda item: item["path"]
            ),
        }
        preview_size = len(
            (
                json.dumps(
                    preview,
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=True,
                )
                + "\n"
            ).encode("utf-8")
        )
        if preview_size > MAX_TRACKING_BYTES:
            fail(
                "state_invalid",
                "tracking state would exceed size limit (%d > %d)"
                % (preview_size, MAX_TRACKING_BYTES),
            )

    marker_written = False
    if will_track:
        write_marker(current_token)
        marker_written = True

    created_entries = {}
    try:
        if quarantine_candidates:
            quarantine_base_path, quarantine_base_fd = open_quarantine_base(True)
            if quarantine_base_fd is None:
                fail("quarantine_failed", "quarantine base is unavailable")
            try:
                for candidate in quarantine_candidates:
                    quarantine_destination(
                        candidate, quarantine_base_fd, quarantine_base_path
                    )
                fsync_fd(quarantine_base_fd, "quarantine base")
            finally:
                os.close(quarantine_base_fd)
        for destination in destinations:
            parts = destination.split("/")[1:]
            fd = os.dup(root_fd)
            try:
                for index, part in enumerate(parts):
                    last = index == len(parts) - 1
                    try:
                        st = os.lstat(part, dir_fd=fd)
                    except FileNotFoundError:
                        st = None
                    except OSError as exc:
                        fail(
                            "mount_path_conflict",
                            "cannot inspect destination %s: %s"
                            % (destination, exc),
                        )
                    if st is None:
                        created = False
                        created_stat = None
                        try:
                            os.mkdir(part, 0o755, dir_fd=fd)
                            created = True
                            created_stat = os.lstat(part, dir_fd=fd)
                        except FileExistsError:
                            pass
                        except OSError as exc:
                            fail(
                                "mount_path_conflict",
                                "cannot create destination %s: %s"
                                % (destination, exc),
                            )
                        rel = "/".join(parts[: index + 1])
                        if created and created_stat is not None:
                            old = existing_entries.get(rel)
                            tokens = {current_token}
                            if old is not None:
                                tokens.update(old["owners"])
                            existing_entries[rel] = {
                                "path": rel,
                                "dev": int(created_stat.st_dev),
                                "ino": int(created_stat.st_ino),
                                "owners": sorted(tokens),
                            }
                            created_entries[rel] = True
                        elif rel in existing_entries:
                            old = existing_entries[rel]
                            if current_token not in old["owners"]:
                                existing_entries[rel] = {
                                    "path": rel,
                                    "dev": old.get("dev", 0),
                                    "ino": old.get("ino", 0),
                                    "owners": sorted(
                                        set(old["owners"]) | {current_token}
                                    ),
                                }
                        try:
                            next_fd = os.open(part, flags, dir_fd=fd)
                        except OSError as exc:
                            fail(
                                "mount_path_conflict",
                                "destination component is not a real directory: %s (%s)"
                                % (destination, exc),
                            )
                        if created:
                            # container.sh runs under umask 077; keep created
                            # mountpoint directories traversable by the
                            # container account (0755) without touching
                            # existing dirs.
                            try:
                                os.fchmod(next_fd, 0o755)
                            except OSError as exc:
                                os.close(next_fd)
                                fail(
                                    "mount_path_conflict",
                                    "cannot set destination mode %s: %s"
                                    % (destination, exc),
                                )
                        if last:
                            try:
                                with os.scandir(next_fd) as entries:
                                    if next(entries, None) is not None:
                                        fail(
                                            "mount_path_conflict",
                                            "destination exists and is not empty: %s"
                                            % destination,
                                        )
                            except OSError as exc:
                                fail(
                                    "mount_path_conflict",
                                    "cannot inspect destination %s: %s"
                                    % (destination, exc),
                                )
                    else:
                        if stat.S_ISLNK(st.st_mode):
                            fail(
                                "mount_path_conflict",
                                "destination contains a symlink component: %s"
                                % destination,
                            )
                        if not stat.S_ISDIR(st.st_mode):
                            fail(
                                "mount_path_conflict",
                                "destination contains a non-directory component: %s"
                                % destination,
                            )
                        try:
                            next_fd = os.open(part, flags, dir_fd=fd)
                        except OSError as exc:
                            fail(
                                "mount_path_conflict",
                                "cannot open destination component safely: %s (%s)"
                                % (destination, exc),
                            )
                        rel = "/".join(parts[: index + 1])
                        if rel in existing_entries:
                            old = existing_entries[rel]
                            if current_token not in old["owners"]:
                                existing_entries[rel] = {
                                    "path": rel,
                                    "dev": old.get("dev", 0),
                                    "ino": old.get("ino", 0),
                                    "owners": sorted(
                                        set(old["owners"]) | {current_token}
                                    ),
                                }
                        if last:
                            try:
                                with os.scandir(next_fd) as entries:
                                    if next(entries, None) is not None:
                                        fail(
                                            "mount_path_conflict",
                                            "destination exists and is not empty: %s"
                                            % destination,
                                        )
                            except OSError as exc:
                                fail(
                                    "mount_path_conflict",
                                    "cannot inspect destination %s: %s"
                                    % (destination, exc),
                                )
                    os.close(fd)
                    fd = next_fd
            finally:
                os.close(fd)

        if existing_entries:
            if sidecar_existed or will_track or created_entries:
                write_tracking(existing_entries, owners)
        elif sidecar_existed:
            try:
                os.unlink(sidecar)
            except FileNotFoundError:
                pass
            except OSError as exc:
                fail("state_invalid", "cannot remove tracking file: %s" % exc)
    except BaseException:
        if created_entries:
            rollback_created(created_entries)
        if marker_written:
            remove_current_marker(current_token)
        raise
finally:
    os.close(root_fd)
    if lock_fd is not None:
        os.close(lock_fd)

PYDATAPREP
}

load_run_spec() {
    RUN_ARGV=()
    RUN_ENV=()
    RUN_CWD=""
    local ARGV_FILE="$STATE/run.argv" ENV_FILE="$STATE/run.env" CWD_FILE="$STATE/run.cwd"
    for f in "$ARGV_FILE" "$ENV_FILE" "$CWD_FILE"; do
        [ -f "$f" ] && [ ! -L "$f" ] || {
            echo "Missing headless run spec file: $f" >&2
            exit 1
        }
    done
    mapfile -d '' -t RUN_ARGV < "$ARGV_FILE"
    [ "${#RUN_ARGV[@]}" -gt 0 ] || {
        echo "Headless run argv is empty." >&2
        exit 1
    }
    mapfile -d '' -t RUN_ENV < "$ENV_FILE" || true
    RUN_CWD="$(head -n 1 "$CWD_FILE" 2>/dev/null || true)"
    [ -n "$RUN_CWD" ] || RUN_CWD="/home/$SSH_USER"
    python3 - "$RUN_CWD" "$SSH_USER" "${WORKSPACE_DIR:-}" \
        ${DATA_MOUNT_PATHS[@]+"${DATA_MOUNT_PATHS[@]}"} <<'PYCWD'
import sys
cwd, user, workspace = sys.argv[1:4]
data_roots = [item for item in sys.argv[4:] if item]
if (
    not cwd.startswith("/")
    or cwd.endswith("/")
    or "//" in cwd
    or ".." in cwd.split("/")
    or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in cwd)
):
    raise SystemExit("invalid run cwd")
allowed = ["/home/" + user]
if workspace:
    allowed.append("/computemcp/workspace")
allowed.extend(data_roots)
if not any(cwd == p or cwd.startswith(p + "/") for p in allowed):
    raise SystemExit("run cwd is outside the allowed mounts")
PYCWD
}

build_run_path_value() {
    local JOB_PATH="$1" DEFAULT_PATH="$2" PART ITEM DUP=0 RESULT=""
    local -a PARTS=() OUT=()
    IFS=':' read -r -a PARTS <<< "$JOB_PATH:$DEFAULT_PATH"
    for PART in "${PARTS[@]}"; do
        case "$PART" in
            /*) ;;
            *) continue ;;
        esac
        DUP=0
        for ITEM in ${OUT[@]+"${OUT[@]}"}; do
            if [ "$ITEM" = "$PART" ]; then
                DUP=1
                break
            fi
        done
        [ "$DUP" = 1 ] && continue
        OUT+=("$PART")
    done
    local IFS=':'
    RESULT="${OUT[*]}"
    printf '%s' "$RESULT"
}

build_run_env_args() {
    RUN_ENV_ARGS=()
    RUN_ENV_ARGS+=("HOME=/home/$SSH_USER" "USER=$SSH_USER" "LOGNAME=$SSH_USER")
    RUN_ENV_ARGS+=("LANG=C.UTF-8" "LC_ALL=C.UTF-8")
    local ITEM VAR JOB_PATH=""
    for ITEM in ${RUN_ENV[@]+"${RUN_ENV[@]}"}; do
        case "$ITEM" in
            PATH=*) JOB_PATH="${ITEM#PATH=}" ;;
        esac
    done
    if [ -n "$JOB_PATH" ]; then
        local CLEANED_PATH
        CLEANED_PATH="$(build_run_path_value "$JOB_PATH" "")"
        if [ -n "$CLEANED_PATH" ]; then
            # Containers merge this module PATH ahead of existing GPU tool bin
            # directories, the base PATH and fixed system directories.
            RUN_ENV_ARGS+=("PATH=$CLEANED_PATH")
        else
            echo 'WARNING: ignoring headless PATH without absolute directories.' >&2
        fi
    fi
    for VAR in "${VENDOR_VISIBILITY_VARS[@]}"; do
        if [[ -v "$VAR" ]]; then
            RUN_ENV_ARGS+=("$VAR=${!VAR}")
        fi
    done
    for ITEM in ${RUN_ENV[@]+"${RUN_ENV[@]}"}; do
        case "$ITEM" in
            PATH=*) continue ;;
        esac
        RUN_ENV_ARGS+=("$ITEM")
    done
}

build_gpu_lib_dir_candidates() {
    GPU_LIB_DIR_CANDIDATES=(
        "/.singularity.d/libs"
        "/usr/local/nvidia/lib"
        "/usr/local/nvidia/lib64"
        "/usr/local/cuda/lib64"
        "/opt/rocm/lib"
        "/opt/rocm/lib64"
        "/opt/intel/oneapi/compiler/latest/lib"
        "/opt/intel/oneapi/compiler/latest/lib/intel64"
        "/opt/intel/oneapi/mpi/latest/lib"
        "/opt/intel/oneapi/mpi/latest/lib/release"
        "/opt/intel/oneapi/tbb/latest/lib"
        "/opt/intel/oneapi/mkl/latest/lib"
    )
}

build_gpu_bin_dir_candidates() {
    GPU_BIN_DIR_CANDIDATES=(
        "/usr/local/cuda/bin"
        "/usr/local/nvidia/bin"
        "/opt/rocm/bin"
        "/opt/intel/oneapi/compiler/latest/bin"
        "/opt/intel/oneapi/compiler/latest/linux/bin"
        "/opt/intel/oneapi/mpi/latest/bin"
        "/opt/intel/oneapi/tbb/latest/bin"
        "/opt/intel/oneapi/mkl/latest/bin"
    )
}

apptainer_user_cmd_prelude_content() {
    cat <<'APPTAINER_RUN_ENV_PRELUDE'
#!/bin/sh
if [ "$#" -lt 4 ]; then
    echo 'computemcp: invalid headless environment wrapper invocation' >&2
    exit 2
fi
CMCP_ENV_COUNT="$1"
CMCP_DIR_COUNT="$2"
CMCP_BIN_COUNT="$3"
CMCP_CMD_COUNT="$4"
shift 4
case "$CMCP_ENV_COUNT" in
    ''|*[!0-9]*)
        echo 'computemcp: invalid headless environment count' >&2
        exit 2
        ;;
esac
case "$CMCP_DIR_COUNT" in
    ''|*[!0-9]*)
        echo 'computemcp: invalid headless library directory count' >&2
        exit 2
        ;;
esac
case "$CMCP_BIN_COUNT" in
    ''|*[!0-9]*)
        echo 'computemcp: invalid headless binary directory count' >&2
        exit 2
        ;;
esac
case "$CMCP_CMD_COUNT" in
    ''|*[!0-9]*)
        echo 'computemcp: invalid headless command count' >&2
        exit 2
        ;;
esac
if [ "$CMCP_CMD_COUNT" -eq 0 ]; then
    echo 'computemcp: invalid headless command count' >&2
    exit 2
fi
if [ "$#" -ne $((CMCP_ENV_COUNT + CMCP_DIR_COUNT + CMCP_BIN_COUNT + CMCP_CMD_COUNT)) ]; then
    echo 'computemcp: invalid headless environment wrapper argument count' >&2
    exit 2
fi
CMCP_BASE_LD=""
if [ "${LD_LIBRARY_PATH+x}" = x ]; then
    CMCP_BASE_LD="$LD_LIBRARY_PATH"
fi
CMCP_BASE_PATH=""
if [ "${PATH+x}" = x ]; then
    CMCP_BASE_PATH="$PATH"
fi
CMCP_GPU_DIRS=""
CMCP_INDEX=0
while [ "$CMCP_INDEX" -lt "$CMCP_DIR_COUNT" ]; do
    CMCP_DIR="$1"
    shift
    CMCP_INDEX=$((CMCP_INDEX + 1))
    CMCP_GPU_DIRS="$CMCP_GPU_DIRS$CMCP_DIR
"
done
CMCP_GPU_BINS=""
CMCP_INDEX=0
while [ "$CMCP_INDEX" -lt "$CMCP_BIN_COUNT" ]; do
    CMCP_BIN="${1:-}"
    shift
    CMCP_INDEX=$((CMCP_INDEX + 1))
    CMCP_GPU_BINS="$CMCP_GPU_BINS$CMCP_BIN
"
done
unset LD_PRELOAD LD_AUDIT FAKEROOTKEY FAKEROOTUID FAKEROOTGID \
    FAKEROOTEUID FAKEROOTEGID FAKEROOTFUID FAKEROOTFGID FAKEROOTSUID \
    FAKEROOTSGID FAKEROOTDONTTRYCHOWN FAKEROOTNOCHOWN FAKEROOT_FD_BASE \
    FAKED_MODE COMPUTEMCP_SUDO_FAKEROOT_ACTIVE 2>/dev/null || true
CMCP_JOB_LD=""
CMCP_JOB_PATH=""
CMCP_INDEX=0
while [ "$CMCP_INDEX" -lt "$CMCP_ENV_COUNT" ]; do
    CMCP_ITEM="$1"
    shift
    CMCP_INDEX=$((CMCP_INDEX + 1))
    case "$CMCP_ITEM" in
        *=*) ;;
        *)
            echo 'computemcp: invalid headless environment entry' >&2
            exit 2
            ;;
    esac
    CMCP_KEY="${CMCP_ITEM%%=*}"
    CMCP_VALUE="${CMCP_ITEM#*=}"
    case "$CMCP_KEY" in
        ''|[!A-Za-z_]*|*[!A-Za-z0-9_]*)
            echo 'computemcp: invalid headless environment key' >&2
            exit 2
            ;;
        LD_PRELOAD|LD_AUDIT|FAKED_MODE|COMPUTEMCP_SUDO_FAKEROOT_ACTIVE|COMPUTEMCP_*|FAKEROOT*)
            continue
            ;;
        LD_LIBRARY_PATH)
            CMCP_JOB_LD="$CMCP_VALUE"
            continue
            ;;
        PATH)
            CMCP_JOB_PATH="$CMCP_VALUE"
            continue
            ;;
    esac
    export "$CMCP_KEY=$CMCP_VALUE"
done
CMCP_MERGED_LD=""
_cmcp_merge_ld_entry() {
    case "$1" in
        /*) ;;
        *) return 0 ;;
    esac
    _cmcp_seen="$CMCP_MERGED_LD"
    while [ -n "$_cmcp_seen" ]; do
        case "$_cmcp_seen" in
            *:*)
                _cmcp_existing="${_cmcp_seen%%:*}"
                _cmcp_seen="${_cmcp_seen#*:}"
                ;;
            *)
                _cmcp_existing="$_cmcp_seen"
                _cmcp_seen=""
                ;;
        esac
        if [ "$_cmcp_existing" = "$1" ]; then
            return 0
        fi
    done
    if [ -z "$CMCP_MERGED_LD" ]; then
        CMCP_MERGED_LD="$1"
    else
        CMCP_MERGED_LD="$CMCP_MERGED_LD:$1"
    fi
}
_cmcp_merge_ld_list() {
    _cmcp_rest="$1"
    while [ -n "$_cmcp_rest" ]; do
        case "$_cmcp_rest" in
            *:*)
                _cmcp_part="${_cmcp_rest%%:*}"
                _cmcp_rest="${_cmcp_rest#*:}"
                ;;
            *)
                _cmcp_part="$_cmcp_rest"
                _cmcp_rest=""
                ;;
        esac
        _cmcp_merge_ld_entry "$_cmcp_part"
    done
}
_cmcp_valid_abs_path() {
    case "$1" in
        /*) ;;
        *) return 1 ;;
    esac
    [ "$1" != "/" ] || return 1
    case "$1" in
        */|*//*|*:*|*[[:cntrl:]]*) return 1 ;;
    esac
    _cmcp_path_rest="${1#/}"
    while [ -n "$_cmcp_path_rest" ]; do
        case "$_cmcp_path_rest" in
            */*)
                _cmcp_path_seg="${_cmcp_path_rest%%/*}"
                _cmcp_path_rest="${_cmcp_path_rest#*/}"
                ;;
            *)
                _cmcp_path_seg="$_cmcp_path_rest"
                _cmcp_path_rest=""
                ;;
        esac
        case "$_cmcp_path_seg" in
            ''|.|..) return 1 ;;
        esac
    done
    return 0
}
_cmcp_merge_ld_list "$CMCP_JOB_LD"
while IFS= read -r _cmcp_dir; do
    [ -n "$_cmcp_dir" ] || continue
    [ -d "$_cmcp_dir" ] || continue
    _cmcp_merge_ld_entry "$_cmcp_dir"
done <<EOF_GPU_LIB_DIRS
$CMCP_GPU_DIRS
EOF_GPU_LIB_DIRS
if [ -n "${ONEAPI_ROOT:-}" ] && _cmcp_valid_abs_path "$ONEAPI_ROOT"; then
    for _cmcp_rel in \
        compiler/latest/lib \
        compiler/latest/lib/intel64 \
        mpi/latest/lib \
        mpi/latest/lib/release \
        tbb/latest/lib \
        mkl/latest/lib; do
        _cmcp_dir="$ONEAPI_ROOT/$_cmcp_rel"
        if [ -d "$_cmcp_dir" ]; then
            _cmcp_merge_ld_entry "$_cmcp_dir"
        fi
    done
fi
_cmcp_merge_ld_list "$CMCP_BASE_LD"
if [ -n "$CMCP_MERGED_LD" ]; then
    export LD_LIBRARY_PATH="$CMCP_MERGED_LD"
else
    unset LD_LIBRARY_PATH 2>/dev/null || true
fi
CMCP_MERGED_PATH=""
_cmcp_merge_path_entry() {
    case "$1" in
        /*) ;;
        *) return 0 ;;
    esac
    _cmcp_seen="$CMCP_MERGED_PATH"
    while [ -n "$_cmcp_seen" ]; do
        case "$_cmcp_seen" in
            *:*)
                _cmcp_existing="${_cmcp_seen%%:*}"
                _cmcp_seen="${_cmcp_seen#*:}"
                ;;
            *)
                _cmcp_existing="$_cmcp_seen"
                _cmcp_seen=""
                ;;
        esac
        if [ "$_cmcp_existing" = "$1" ]; then
            return 0
        fi
    done
    if [ -z "$CMCP_MERGED_PATH" ]; then
        CMCP_MERGED_PATH="$1"
    else
        CMCP_MERGED_PATH="$CMCP_MERGED_PATH:$1"
    fi
}
_cmcp_merge_path_list() {
    _cmcp_rest="$1"
    while [ -n "$_cmcp_rest" ]; do
        case "$_cmcp_rest" in
            *:*)
                _cmcp_part="${_cmcp_rest%%:*}"
                _cmcp_rest="${_cmcp_rest#*:}"
                ;;
            *)
                _cmcp_part="$_cmcp_rest"
                _cmcp_rest=""
                ;;
        esac
        _cmcp_merge_path_entry "$_cmcp_part"
    done
}
_cmcp_merge_path_list "$CMCP_JOB_PATH"
while IFS= read -r _cmcp_bin; do
    [ -n "$_cmcp_bin" ] || continue
    [ -d "$_cmcp_bin" ] || continue
    _cmcp_merge_path_entry "$_cmcp_bin"
done <<EOF_GPU_BIN_DIRS
$CMCP_GPU_BINS
EOF_GPU_BIN_DIRS
if [ -n "${ONEAPI_ROOT:-}" ] && _cmcp_valid_abs_path "$ONEAPI_ROOT"; then
    for _cmcp_rel in \
        compiler/latest/bin \
        compiler/latest/linux/bin \
        mpi/latest/bin \
        tbb/latest/bin \
        mkl/latest/bin; do
        _cmcp_bin="$ONEAPI_ROOT/$_cmcp_rel"
        if [ -d "$_cmcp_bin" ]; then
            _cmcp_merge_path_entry "$_cmcp_bin"
        fi
    done
fi
for _cmcp_bin in /usr/local/cuda-*/bin; do
    [ -d "$_cmcp_bin" ] || continue
    _cmcp_merge_path_entry "$_cmcp_bin"
done
_cmcp_merge_path_list "$CMCP_BASE_PATH"
_cmcp_merge_path_list "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
export PATH="$CMCP_MERGED_PATH"
exec "$@"
APPTAINER_RUN_ENV_PRELUDE
}

apptainer_run() {
    command -v apptainer >/dev/null || { echo 'apptainer not found.' >&2; exit 1; }
    [ "${RUN_MODE:-}" = headless ] || { echo 'run requires COMPUTEMCP_RUN_MODE=headless' >&2; exit 2; }
    validate_workspace_mount
    setup_gpu_args
    local WS_BIND=()
    if [ -n "$WORKSPACE_DIR" ]; then
        if [ "$WORKSPACE_MODE" = ro ]; then
            WS_BIND=(--bind "$WORKSPACE_DIR:/computemcp/workspace:ro")
        else
            WS_BIND=(--bind "$WORKSPACE_DIR:/computemcp/workspace")
        fi
    fi
    local RESOLV_BIND=()
    if [ -r /etc/resolv.conf ]; then
        RESOLV_BIND=(--bind /etc/resolv.conf:/etc/resolv.conf:ro)
    fi
    # Pass the explicit headless environment through a fixed POSIX shell
    # prelude instead of Apptainer --cleanenv/--env APPTAINERENV_ translation,
    # which refuses HOME/PATH overrides and can drop user variables.  Because
    # --cleanenv also drops the container LD_LIBRARY_PATH (including GPU
    # runtime staging such as /.singularity.d/libs), the prelude rebuilds it
    # from explicit job entries, existing container GPU directories and the
    # clean container base value, while stripping stale fakeroot state.
    local USER_CMD_ENV=()
    local -a APPTAINER_PWD_ARGS=()
    local -a APPTAINER_EXEC_CMD=()
    build_apptainer_user_cmd_env() {
        build_run_env_args
        build_gpu_lib_dir_candidates
        build_gpu_bin_dir_candidates
        local PRELUDE
        PRELUDE="$(apptainer_user_cmd_prelude_content)"
        USER_CMD_ENV=(
            /bin/sh -c "$PRELUDE"
            computemcp-run-env
            "${#RUN_ENV_ARGS[@]}"
            "${#GPU_LIB_DIR_CANDIDATES[@]}"
            "${#GPU_BIN_DIR_CANDIDATES[@]}"
            "${#RUN_ARGV[@]}"
            ${GPU_LIB_DIR_CANDIDATES[@]+"${GPU_LIB_DIR_CANDIDATES[@]}"}
            ${GPU_BIN_DIR_CANDIDATES[@]+"${GPU_BIN_DIR_CANDIDATES[@]}"}
            ${RUN_ENV_ARGS[@]+"${RUN_ENV_ARGS[@]}"}
        )
    }
    local BASE
    if [ "$V2_ENV" = 1 ]; then
        if [ "$ROOT_MODE" = clean ]; then
            BASE="$IMAGE_DIR/base.sif"
            v2_clean_verify_snapshot "$BASE"
            check_requested_arch
            v2_clean_verify_account "$BASE" || exit 1
            if declare -F load_data_mounts >/dev/null 2>&1; then
                load_data_mounts
            fi
            # Clean SIFs stay immutable: --writable-tmpfs selects Apptainer's
            # overlay layer, which creates missing bind destinations inside the
            # disposable overlay without touching the base image.
            load_run_spec
            build_apptainer_user_cmd_env
            apptainer_headless_pwd_and_cmd "$RUN_CWD"
            local RUNTIME_DIR="$STATE/runtime"
            mkdir -p "$RUNTIME_DIR/run" "$RUNTIME_DIR/tmp"
            cd /
            exec 5>&- 6>&- 7>&- 8>&-
            exec apptainer exec --fakeroot --containall --cleanenv \
                --no-mount "home,cwd,hostfs,bind-paths" --writable-tmpfs \
                "${APPTAINER_PWD_ARGS[@]}" \
                --bind "$HOST_HOME:/root" \
                --bind "$HOST_HOME:/home/$SSH_USER" \
                --bind "$RUNTIME_DIR/run:/run" \
                --bind "$RUNTIME_DIR/tmp:/tmp" \
                ${WS_BIND[@]+"${WS_BIND[@]}"} \
                ${DATA_START_BIND[@]+"${DATA_START_BIND[@]}"} \
                ${RESOLV_BIND[@]+"${RESOLV_BIND[@]}"} \
                ${GPU_ARGS[@]+"${GPU_ARGS[@]}"} \
                "$BASE" "${APPTAINER_EXEC_CMD[@]}"
        elif [ "$PREPARED_SANDBOX" = 1 ]; then
            if [ "$JOB_ID" = default ]; then
                echo 'prepared_sandbox requires a managed job identity; direct runs are not supported.' >&2
                exit 2
            fi
            if [ "${COMPUTEMCP_SANDBOX_MARKER_HELD:-0}" != 1 ]; then
                echo 'prepared_sandbox headless run requires a managed job reader marker.' >&2
                exit 2
            fi
            [ -d "$WRITABLE_SANDBOX" ] && [ ! -L "$WRITABLE_SANDBOX" ] || { echo 'Missing writable sandbox.' >&2; exit 1; }
            [ -e "$IMAGE_DIR/manifest.json" ] || { echo 'Deployment manifest missing.' >&2; exit 1; }
            v2_verify_manifest || exit 1
            check_sandbox_arch "$WRITABLE_SANDBOX"
            verify_no_writable_host_key "$WRITABLE_SANDBOX" || exit 1
            check_sandbox_runtime_contract "$WRITABLE_SANDBOX" || exit 1
            if declare -F load_data_mounts >/dev/null 2>&1; then
                load_data_mounts
            fi
            load_run_spec
            build_apptainer_user_cmd_env
            apptainer_headless_pwd_and_cmd "$RUN_CWD"
            local PROBE_SCRIPT
            PROBE_SCRIPT="$(v2_assert_prepared_overlay)"
            APPTAINER_EXEC_CMD=(
                /bin/sh -c "${PROBE_SCRIPT}"' && exec "$@"'
                computemcp-overlay-probe
                "${APPTAINER_EXEC_CMD[@]}"
            )
            local RUNTIME_DIR_READER="$STATE/runtime"
            mkdir -p "$RUNTIME_DIR_READER/run" "$RUNTIME_DIR_READER/tmp"
            cd /
            exec 5>&- 6>&- 7>&- 8>&-
            exec apptainer exec --fakeroot --containall --cleanenv \
                --no-mount "home,cwd,hostfs,bind-paths" --writable-tmpfs \
                "${APPTAINER_PWD_ARGS[@]}" \
                --bind "$HOST_HOME:/root" \
                --bind "$HOST_HOME:/home/$SSH_USER" \
                --bind "$RUNTIME_DIR_READER/run:/run" \
                --bind "$RUNTIME_DIR_READER/tmp:/tmp" \
                ${WS_BIND[@]+"${WS_BIND[@]}"} \
                ${DATA_START_BIND[@]+"${DATA_START_BIND[@]}"} \
                ${RESOLV_BIND[@]+"${RESOLV_BIND[@]}"} \
                ${GPU_ARGS[@]+"${GPU_ARGS[@]}"} \
                "$WRITABLE_SANDBOX" "${APPTAINER_EXEC_CMD[@]}"
        else
            [ -d "$SANDBOX" ] && [ ! -L "$SANDBOX" ] || { echo 'Missing sandbox template.' >&2; exit 1; }
            [ -d "$WRITABLE_SANDBOX" ] && [ ! -L "$WRITABLE_SANDBOX" ] || { echo 'Missing writable sandbox.' >&2; exit 1; }
            [ -e "$IMAGE_DIR/manifest.json" ] || { echo 'Deployment manifest missing.' >&2; exit 1; }
            v2_verify_manifest || exit 1
            check_sandbox_arch "$WRITABLE_SANDBOX"
            verify_no_writable_host_key "$WRITABLE_SANDBOX" || exit 1
            check_sandbox_runtime_contract "$WRITABLE_SANDBOX" || exit 1
            if declare -F cleanup_data_mount_destinations >/dev/null 2>&1; then
                cleanup_data_mount_destinations "$WRITABLE_SANDBOX"
            fi
            if declare -F load_data_mounts >/dev/null 2>&1; then
                load_data_mounts
            fi
            if [ "${#DATA_MOUNT_PATHS[@]}" -gt 0 ]; then
                exec 6</dev/null
                start_writable_lock_holder pid "$$" "$WRITABLE_SANDBOX" 1 || exit 1
            fi
            if ! prepare_data_mount_destinations "$WRITABLE_SANDBOX"; then
                exit 1
            fi
            load_run_spec
            build_apptainer_user_cmd_env
            apptainer_headless_pwd_and_cmd "$RUN_CWD"
            cd /
            # Re-assert the tracked destinations under the writable-sandbox
            # lock immediately before the binds are mounted: host-side
            # preparation recreates a destination that vanished and fails
            # closed on any conflict, never inside the container verifier.
            if ! prepare_data_mount_destinations "$WRITABLE_SANDBOX"; then
                exit 1
            fi
            exec 5>&- 6>&- 7>&- 8>&-
            exec apptainer exec --fakeroot --writable --containall --cleanenv \
                --no-mount "home,cwd,hostfs,bind-paths" \
                "${APPTAINER_PWD_ARGS[@]}" \
                --bind "$HOST_HOME:/root" \
                --bind "$HOST_HOME:/home/$SSH_USER" \
                ${WS_BIND[@]+"${WS_BIND[@]}"} \
                ${DATA_START_BIND[@]+"${DATA_START_BIND[@]}"} \
                ${RESOLV_BIND[@]+"${RESOLV_BIND[@]}"} \
                ${GPU_ARGS[@]+"${GPU_ARGS[@]}"} \
                "$WRITABLE_SANDBOX" \
                "${APPTAINER_EXEC_CMD[@]}"
        fi
    else
        [ -d "$SANDBOX" ] || { echo 'Missing sandbox.' >&2; exit 1; }
        check_sandbox_arch "$SANDBOX"
        check_sandbox_runtime_contract "$SANDBOX" || exit 1
        if declare -F cleanup_data_mount_destinations >/dev/null 2>&1; then
            cleanup_data_mount_destinations "$SANDBOX"
        fi
        if declare -F load_data_mounts >/dev/null 2>&1; then
            load_data_mounts
        fi
        if [ "${#DATA_MOUNT_PATHS[@]}" -gt 0 ]; then
            exec 6</dev/null
            start_writable_lock_holder pid "$$" "$SANDBOX" 1 || exit 1
        fi
        if ! prepare_data_mount_destinations "$SANDBOX"; then
            exit 1
        fi
        load_run_spec
        build_apptainer_user_cmd_env
        apptainer_headless_pwd_and_cmd "$RUN_CWD"
        cd /
        # Re-assert the tracked destinations under the writable-sandbox lock
        # immediately before the binds are mounted: host-side preparation
        # recreates a destination that vanished and fails closed on any
        # conflict, never inside the container verifier.
        if ! prepare_data_mount_destinations "$SANDBOX"; then
            exit 1
        fi
        exec 5>&- 6>&- 7>&- 8>&-
        exec apptainer exec --fakeroot --writable --containall --cleanenv \
            --no-mount "home,cwd,hostfs,bind-paths" \
            "${APPTAINER_PWD_ARGS[@]}" \
            --bind "$HOST_HOME:/root" \
            --bind "$HOST_HOME:/home/$SSH_USER" \
            ${WS_BIND[@]+"${WS_BIND[@]}"} \
            ${DATA_START_BIND[@]+"${DATA_START_BIND[@]}"} \
            ${RESOLV_BIND[@]+"${RESOLV_BIND[@]}"} \
            ${GPU_ARGS[@]+"${GPU_ARGS[@]}"} \
            "$SANDBOX" "${APPTAINER_EXEC_CMD[@]}"
    fi
}

docker_run() {
    validate_workspace_mount
    if [ "$V2_ENV" = 1 ]; then v2_validate_docker_manifest; fi
    "${DOCKER_CMD[@]}" image inspect "$DOCKER_IMAGE" >/dev/null 2>&1 || {
        echo 'Missing derived Docker image; run build first.' >&2
        exit 1
    }
    if declare -F load_data_mounts >/dev/null 2>&1; then
        load_data_mounts
    fi
    load_run_spec
    local VERIFY_SPEC_FILE="$STATE/data-mount-verify-spec"
    local VERIFY_SPEC_MOUNTED=0
    if [ "${#DATA_MOUNT_PATHS[@]}" -gt 0 ]; then
        rm -f -- "$VERIFY_SPEC_FILE"
        : > "$VERIFY_SPEC_FILE"
        chmod 600 "$VERIFY_SPEC_FILE"
        local IDX
        for ((IDX = 0; IDX < ${#DATA_MOUNT_PATHS[@]}; IDX++)); do
            printf '%s\0%s\0%s\0%s\0' \
                "${DATA_MOUNT_ACCESS[$IDX]}" \
                "${DATA_MOUNT_EXPECTED_DEVID[$IDX]}" \
                "${DATA_MOUNT_PATHS[$IDX]}" \
                "${DATA_MOUNT_ESCAPED[$IDX]}" >> "$VERIFY_SPEC_FILE"
        done
        VERIFY_SPEC_MOUNTED=1
    else
        rm -f -- "$VERIFY_SPEC_FILE"
    fi
    ensure_safe_dir "$HOST_HOME" 700 || exit 2
    local AGENT_UID AGENT_GID CPUS
    CPUS="$(docker_cpu_limit)" || exit 2
    AGENT_UID="$(stat -c %u "$HOST_HOME")"
    AGENT_GID="$(stat -c %g "$HOST_HOME")"
    "${DOCKER_CMD[@]}" rm -f "$NAME" >/dev/null 2>&1 || true
    rm -f "$STATE/headless.cid"
    local ENTRYPOINT_FILE="$STATE/headless-entrypoint"
    local WRAPPER_FILE="$STATE/headless-wrapper"
    docker_entrypoint_content > "$ENTRYPOINT_FILE"
    docker_headless_wrapper_content > "$WRAPPER_FILE"
    chmod 755 "$ENTRYPOINT_FILE" "$WRAPPER_FILE"
    local ARGS=(run --rm --name "$NAME" --cidfile "$STATE/headless.cid")
    ARGS+=(--label "org.computemcp.owner-uid=$(id -u)" --label "org.computemcp.system=$SYSTEM")
    ARGS+=(${PODMAN_ARGS[@]+"${PODMAN_ARGS[@]}"})
    if [ "$RUNTIME" = podman ] || [ "${#DATA_MOUNT_PATHS[@]}" -gt 0 ]; then
        # Keep container startup outside the requested cwd until the wrapper
        # verifies data mounts; Podman also enters as root, which a private
        # home on a network file system refuses.
        ARGS+=(--workdir /)
    else
        ARGS+=(--workdir "$RUN_CWD")
    fi
    ARGS+=(--mount "type=bind,src=$HOST_HOME,dst=/home/$SSH_USER")
    ARGS+=(--mount "type=bind,src=$ENTRYPOINT_FILE,dst=/usr/local/bin/computemcp-entrypoint,readonly")
    ARGS+=(--mount "type=bind,src=$WRAPPER_FILE,dst=/usr/local/bin/computemcp-headless-exec,readonly")
    local JOB_LOCK_MOUNTED=0
    if [ -f "$STATE/job-run.lock" ] && [ ! -L "$STATE/job-run.lock" ]; then
        ARGS+=(--mount "type=bind,src=$STATE/job-run.lock,dst=/run/computemcp-job.lock,readonly")
        JOB_LOCK_MOUNTED=1
    fi
    local HEARTBEAT_MOUNTED=0
    if [ -f "$STATE/headless-heartbeat" ] && [ ! -L "$STATE/headless-heartbeat" ]; then
        ARGS+=(--mount "type=bind,src=$STATE/headless-heartbeat,dst=/run/computemcp-heartbeat,readonly")
        HEARTBEAT_MOUNTED=1
    fi
    if [ -n "$WORKSPACE_DIR" ]; then
        if [ "$WORKSPACE_MODE" = ro ]; then
            ARGS+=(--mount "type=bind,src=$WORKSPACE_DIR,dst=/computemcp/workspace,readonly")
        else
            ARGS+=(--mount "type=bind,src=$WORKSPACE_DIR,dst=/computemcp/workspace")
        fi
    fi
    if [ "${#DATA_DOCKER_MOUNT[@]}" -gt 0 ]; then
        ARGS+=("${DATA_DOCKER_MOUNT[@]}")
    fi
    if [ "$VERIFY_SPEC_MOUNTED" = 1 ]; then
        ARGS+=(--mount "type=bind,src=$VERIFY_SPEC_FILE,dst=/run/computemcp-mount-spec,readonly")
        ARGS+=(--env "COMPUTEMCP_DATA_MOUNT_SPEC=/run/computemcp-mount-spec")
    fi
    build_run_env_args
    local ENV_FILE="$STATE/headless-env"
    : > "$ENV_FILE"
    chmod 600 "$ENV_FILE"
    local ITEM
    for ITEM in "${RUN_ENV_ARGS[@]}"; do
        printf '%s\0' "$ITEM" >> "$ENV_FILE"
    done
    ARGS+=(--mount "type=bind,src=$ENV_FILE,dst=/run/computemcp-run.env,readonly")
    ARGS+=(--env "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin")
    if [ -n "$CONTAINER_MEMORY_MIB" ]; then
        [ "$CONTAINER_MEMORY_MIB" = 0 ] || ARGS+=(--memory "${CONTAINER_MEMORY_MIB}m")
    elif [ -n "${COMPUTEMCP_MEMORY_PER_NODE_MIB:-}" ]; then
        ARGS+=(--memory "${COMPUTEMCP_MEMORY_PER_NODE_MIB}m")
    fi
    if [ -n "$CPUS" ] && [ "$CPUS" != 0 ]; then
        ARGS+=(--cpus "$CPUS")
    fi
    local DEVICE GID
    local -A DEVICE_GROUPS=()
    if has_vendor nvidia; then
        ARGS+=("${NVIDIA_ARGS[@]}")
        for DEVICE in /dev/nvidia*; do
            [ "$RUNTIME" = docker ] && [ -c "$DEVICE" ] || continue
            DEVICE_GROUPS["$(stat -c %g "$DEVICE")"]=1
        done
    fi
    if has_vendor amd; then
        if [ -c /dev/kfd ]; then
            ARGS+=(--device /dev/kfd --security-opt seccomp=unconfined)
            DEVICE_GROUPS["$(stat -c %g /dev/kfd)"]=1
        else
            echo 'AMD selected but /dev/kfd is absent on this host; skipping it.' >&2
        fi
    fi
    if has_vendor amd || has_vendor intel; then
        if [ -d /dev/dri ]; then
            ARGS+=(--device /dev/dri:/dev/dri)
            for DEVICE in /dev/dri/*; do
                [ -c "$DEVICE" ] || continue
                DEVICE_GROUPS["$(stat -c %g "$DEVICE")"]=1
            done
        else
            echo 'AMD/Intel selected but /dev/dri is absent on this host; skipping it.' >&2
        fi
    fi
    if [ "${#DEVICE_GROUPS[@]}" -gt 0 ]; then
        for GID in "${!DEVICE_GROUPS[@]}"; do
            [ "$GID" = 0 ] || ARGS+=(--group-add "$GID")
        done
    fi
    local ENTRY_PORT="$CONTAINER_PORT"
    if ! [[ "$ENTRY_PORT" =~ ^[0-9]+$ ]] || (( ENTRY_PORT < 1024 || ENTRY_PORT > 65535 )); then
        ENTRY_PORT=2222
    fi
    ARGS+=(--env "AGENT_UID=$AGENT_UID" --env "AGENT_GID=$AGENT_GID")
    ARGS+=(--env "SSH_USER=$SSH_USER" --env "CONTAINER_PORT=$ENTRY_PORT")
    ARGS+=(--env "COMPUTEMCP_RUN_HEADLESS=1" --env "COMPUTEMCP_RUN_CWD=$RUN_CWD")
    ARGS+=(--env "COMPUTEMCP_RUN_ENV_FILE=/run/computemcp-run.env")
    if [ "$JOB_LOCK_MOUNTED" = 1 ]; then
        ARGS+=(--env "COMPUTEMCP_JOB_LOCK=/run/computemcp-job.lock")
    fi
    if [ "$HEARTBEAT_MOUNTED" = 1 ]; then
        ARGS+=(--env "COMPUTEMCP_JOB_HEARTBEAT=/run/computemcp-heartbeat")
    fi
    ARGS+=("$DOCKER_IMAGE")
    exec "${DOCKER_CMD[@]}" "${ARGS[@]}" "${RUN_ARGV[@]}"
}

apptainer_start() {
    command -v apptainer >/dev/null
    if [ "$V2_ENV" = 1 ]; then
        if [ "$ROOT_MODE" = clean ]; then
            v2_clean_start
        elif [ "$PREPARED_SANDBOX" = 1 ]; then
            v2_prepared_start
        else
            v2_fakeroot_start
        fi
        return 0
    fi
    if [ "$ROOT_MODE" = clean ]; then
        clean_start
        return
    fi
    [ -d "$SANDBOX" ] || { echo "Missing sandbox; use build first." >&2; exit 1; }
    check_sandbox_runtime_contract "$SANDBOX" || exit 1
    test -x "$SANDBOX$(printf '/usr/local/bin/computemcp-%s-shell' "$SSH_USER")" || {
        echo "Run configure once before starting this existing sandbox." >&2
        exit 1
    }
    test -s "$HOST_HOME/.ssh/authorized_keys" || {
        echo "Missing authorized_keys; run configure first." >&2
        exit 1
    }
    if instance_exists; then
        echo "STOP: $NAME is already running on this node." >&2
        exit 1
    fi
    select_container_port
    setup_gpu_args
    check_port_free
    export_vendor_visibility_env
    # A sandbox built for another architecture cannot start here; fail with an
    # actionable message before Apptainer emits its opaque exec-format error.
    check_sandbox_arch
    local RUNTIME_DIR="$STATE/runtime"
    mkdir -p "$RUNTIME_DIR/run"
    local HOST_IDENTITY_DIR
    HOST_IDENTITY_DIR="$(host_identity_dir)"
    verify_protected_host_key "$HOST_IDENTITY_DIR" || exit 1
    verify_no_writable_host_key "$SANDBOX" || exit 1
    publish_runtime_port "$RUNTIME_DIR"
    local COMMON=(--fakeroot --writable --containall --no-mount "home,cwd,hostfs,bind-paths")
    # Bind /etc/resolv.conf only when the node has one; a missing file makes
    # Apptainer's bind fail and the whole start aborts.
    local RESOLV_BIND=()
    if [ -r /etc/resolv.conf ]; then
        RESOLV_BIND=(--bind /etc/resolv.conf:/etc/resolv.conf:ro)
    fi
    cleanup_data_mount_destinations "$SANDBOX"
    workspace_start_mounts
    load_data_mounts
    if [ "${#DATA_MOUNT_PATHS[@]}" -gt 0 ]; then
        exec 6</dev/null
        if ! start_writable_lock_holder instance "$$" "$SANDBOX" 1; then
            echo 'Failed to acquire mountpoint liveness state before preparation.' >&2
            local STOPPED=0
            if apptainer_instance_absent "$NAME"; then
                STOPPED=1
            fi
            cleanup_data_mount_destinations "$SANDBOX" "$STOPPED" || true
            exit 1
        fi
    fi
    if ! prepare_data_mount_destinations "$SANDBOX"; then
        stop_writable_lock_holder || true
        exit 1
    fi
    # Start from a directory that exists on this node: an inherited batch CWD
    # may be a path that is absent on the compute node, which makes Apptainer
    # warn and fall back to '/'.  The bind set and instance-start arguments are
    # unchanged; only the invoking cwd is normalized.
    cd /
    if ! apptainer instance start "${COMMON[@]}" \
        --bind "$HOST_HOME:/root" \
        --bind "$HOST_HOME:/home/$SSH_USER" \
        --bind "$HOST_IDENTITY_DIR:/computemcp-identity:ro" \
        --bind "$RUNTIME_DIR:/computemcp-runtime" \
        --bind "$RUNTIME_DIR/run:/run" \
        ${WORKSPACE_START_BIND[@]+"${WORKSPACE_START_BIND[@]}"} \
        ${DATA_START_BIND[@]+"${DATA_START_BIND[@]}"} \
        ${RESOLV_BIND[@]+"${RESOLV_BIND[@]}"} \
        ${GPU_ARGS[@]+"${GPU_ARGS[@]}"} "$SANDBOX" "$NAME"; then
        local STOPPED=0
        if apptainer_instance_stop_proven "$NAME"; then
            STOPPED=1
        fi
        cleanup_data_mount_destinations "$SANDBOX" "$STOPPED" || true
        # An unproven stop keeps the holder alive as the marker's live anchor.
        if [ "$STOPPED" = 1 ]; then
            stop_writable_lock_holder || true
        fi
        exit 1
    fi
    verify_apptainer_instance_data_mounts "$NAME" "$SANDBOX"
    wait_for_banner 127.0.0.1 "$CONTAINER_PORT" || {
        echo 'Apptainer SSH endpoint did not become ready.' >&2
        local STOPPED=0
        if apptainer_instance_stop_proven "$NAME"; then
            STOPPED=1
        fi
        cleanup_data_mount_destinations "$SANDBOX" "$STOPPED" || true
        # An unproven stop keeps the holder alive as the marker's live anchor.
        if [ "$STOPPED" = 1 ]; then
            stop_writable_lock_holder || true
        fi
        exit 1
    }
    printf '%s\n' "127.0.0.1:$CONTAINER_PORT" > "$STATE/container.endpoint"
    echo "Container ready on $(hostname -s), port $CONTAINER_PORT." >&2
}

clean_start() {
    command -v apptainer >/dev/null
    v2_clean_base_digest "$CLEAN_IMAGE" "clean image" >/dev/null || exit 1
    test -s "$HOST_HOME/.ssh/authorized_keys" || {
        echo "Missing authorized_keys; run configure first." >&2
        exit 1
    }
    if instance_exists; then
        echo "STOP: $NAME is already running on this node." >&2
        exit 1
    fi
    record_clean_digest
    select_container_port
    setup_gpu_args
    check_port_free
    export_vendor_visibility_env
    local RUNTIME_DIR="$STATE/runtime"
    mkdir -p "$RUNTIME_DIR/run" "$RUNTIME_DIR/tmp"
    publish_runtime_port "$RUNTIME_DIR"
    # Bind /etc/resolv.conf only when the node has one; a missing file makes
    # Apptainer's bind fail and the whole start aborts.
    local RESOLV_BIND=()
    if [ -r /etc/resolv.conf ]; then
        RESOLV_BIND=(--bind /etc/resolv.conf:/etc/resolv.conf:ro)
    fi
    workspace_start_mounts
    load_data_mounts
    # An immutable base is never modified: the instance gets ephemeral writable
    # overlays for /run and /tmp plus the per-job runtime directory.  The
    # prepared base's startscript reads /computemcp-runtime/container.port.
    cd /
    APPTAINERENV_COMPUTEMCP_CONTAINER_PORT="$CONTAINER_PORT" \
    APPTAINERENV_COMPUTEMCP_RUNTIME_DIR=/computemcp-runtime \
    apptainer instance start --fakeroot --containall \
        --no-mount "home,cwd,hostfs,bind-paths" --writable-tmpfs \
        --bind "$HOST_HOME:/root" \
        --bind "$HOST_HOME:/home/$SSH_USER" \
        --bind "$RUNTIME_DIR:/computemcp-runtime" \
        --bind "$RUNTIME_DIR/run:/run" \
        --bind "$RUNTIME_DIR/tmp:/tmp" \
        ${WORKSPACE_START_BIND[@]+"${WORKSPACE_START_BIND[@]}"} \
        ${DATA_START_BIND[@]+"${DATA_START_BIND[@]}"} \
        ${RESOLV_BIND[@]+"${RESOLV_BIND[@]}"} \
        ${GPU_ARGS[@]+"${GPU_ARGS[@]}"} "$CLEAN_IMAGE" "$NAME"
    verify_apptainer_instance_data_mounts "$NAME" ""
    wait_for_banner 127.0.0.1 "$CONTAINER_PORT" || {
        echo 'Apptainer SSH endpoint did not become ready.' >&2
        # Route the clean-start banner failure through the same proven-stop
        # helper; clean modes have no tracked destination cleanup root.
        apptainer_instance_stop_proven "$NAME" || true
        exit 1
    }
    printf '%s\n' "127.0.0.1:$CONTAINER_PORT" > "$STATE/container.endpoint"
    echo "Clean container ready on $(hostname -s), port $CONTAINER_PORT." >&2
}

apptainer_stop() {
    # Absence is harmless; failure to list or stop must preserve endpoint state
    # and keep the sandbox marker held until the container is stopped and
    # cleaned up.
    local CLEANUP_ROOT="" CLEANUP_RC=0
    local STOP_HOLD_FILE="$STATE/writable-lock.stop-hold"
    local STOP_HOLD_ACTIVE=0
    if [ "${ROOT_MODE:-fakeroot}" != clean ] && [ "${PREPARED_SANDBOX:-0}" != 1 ]; then
        if [ -n "${WRITABLE_SANDBOX:-}" ]; then
            CLEANUP_ROOT="$WRITABLE_SANDBOX"
        else
            CLEANUP_ROOT="${SANDBOX:-}"
        fi
    fi
    if [ -n "$CLEANUP_ROOT" ] && [ -s "$STATE/writable-lock.holder.pid" ]; then
        # Direct starts release the writable-sandbox lock from a detached
        # holder that can notice the stopped instance before cleanup finishes.
        # Record this stop process as live so the holder retains the lock until
        # cleanup completes; a crashed stop process leaves a dead-PID marker
        # that the holder ignores, so this cannot deadlock.
        if ! python3 - "$STOP_HOLD_FILE" "$$" <<'PYSTOPHOLD'
import os
import sys

path, pid = sys.argv[1], sys.argv[2]
tmp = "%s.tmp.%d" % (path, os.getpid())
try:
    try:
        os.unlink(tmp)
    except FileNotFoundError:
        pass
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        os.fchmod(fd, 0o600)
        os.write(fd, (pid + "\n").encode("utf-8"))
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, path)
except OSError as exc:
    sys.stderr.write("cannot create stop lock hold marker: %s\n" % exc)
    try:
        os.unlink(tmp)
    except OSError:
        pass
    raise SystemExit(1)
PYSTOPHOLD
        then
            return 1
        fi
        STOP_HOLD_ACTIVE=1
    fi
    if ! classify_apptainer_instance "$NAME"; then
        # The instance list could not be classified (list failure, missing or
        # failing awk).  Preserve endpoint state and keep the holder and its
        # destination references; fail closed instead of assuming absence.
        if [ "$STOP_HOLD_ACTIVE" = 1 ]; then
            rm -f -- "$STOP_HOLD_FILE" || true
        fi
        if [ "${APPTAINER_INSTANCE_LIST_RC:-0}" -ne 0 ]; then
            return "$APPTAINER_INSTANCE_LIST_RC"
        fi
        return 1
    fi
    local INSTANCE_STOPPED=0
    if [ "$APPTAINER_INSTANCE_STATE" = listed ]; then
        local INSTANCE_RC=0
        apptainer instance stop "$NAME" || INSTANCE_RC=$?
        if [ "$INSTANCE_RC" -ne 0 ]; then
            if [ "$STOP_HOLD_ACTIVE" = 1 ]; then
                rm -f -- "$STOP_HOLD_FILE" || true
            fi
            return "$INSTANCE_RC"
        fi
        INSTANCE_STOPPED=1
    elif [ "$APPTAINER_INSTANCE_STATE" = absent ] &&
        [ "${PREPARED_SANDBOX:-0}" != 1 ] &&
        writable_lock_holder_live; then
        # A readable instance list without this name, for a direct interactive
        # start whose recorded writable-lock holder is live, proves the
        # instance ended.  Readers never take the writer proof.  Headless exec
        # starts have no writable-lock holder
        # (or a dead holder PID file cannot prove liveness); they keep the
        # fail-closed marker liveness check (INSTANCE_STOPPED stays 0) because
        # an absent instance does not prove the exec process ended.
        INSTANCE_STOPPED=1
    fi
    rm -f "$STATE/container.endpoint" "$STATE/container.port" || true
    if [ -n "$CLEANUP_ROOT" ]; then
        # Release this job's own references only with a proven teardown: a
        # successful stop, or (for a direct instance holder) a readable
        # instance list without the instance.  A failed/unverified stop passes
        # 0 and the marker liveness check keeps them.
        cleanup_data_mount_destinations "$CLEANUP_ROOT" "$INSTANCE_STOPPED" || CLEANUP_RC=$?
    fi
    if [ "$STOP_HOLD_ACTIVE" = 1 ]; then
        rm -f -- "$STOP_HOLD_FILE" || true
    fi
    if [ "$CLEANUP_RC" = 0 ]; then
        v2_write_terminal_evidence || true
        if [ "${PREPARED_SANDBOX:-0}" = 1 ]; then
            if [ "${COMPUTEMCP_SANDBOX_MARKER_HELD:-0}" != 1 ]; then
                v2_sandbox_marker reader-release || true
            fi
        elif [ "${INSTANCE_STOPPED:-0}" = 1 ] &&
            [ "${ROOT_MODE:-fakeroot}" != clean ] &&
            [ "${WRITABLE_SANDBOX:-}" != "" ]; then
            # Bump the clean-source stamp only after a proven stop and cleanup,
            # before releasing the writer marker.
            if [ "${V2_ENV:-0}" = 1 ] && [ "${JOB_KIND:-shared}" = shared ]; then
                if ! v2_clean_stamp_write "$WRITABLE_SANDBOX"; then
                    echo "Failed to record the clean source stamp after stopping $WRITABLE_SANDBOX; keeping the writer marker." >&2
                    if ! write_writer_marker_hold; then
                        echo "Failed to record the writer marker hold flag for $WRITABLE_SANDBOX." >&2
                    fi
                    return 1
                fi
            fi
            # The sandbox is stopped and freshly stamped: a surviving hold flag
            # must not outlive the stop path.  If it cannot be cleared safely,
            # keep the writer marker held.
            if ! clear_writer_marker_hold; then
                echo "Failed to clear the writer marker hold flag for $WRITABLE_SANDBOX; keeping the writer marker." >&2
                return 1
            fi
            v2_sandbox_marker writer-release || true
        fi
    fi
    # Keep the holder alive when teardown is unproven; it retains the marker
    # PID and marker lock so later cleanup cannot prune a destination the
    # possibly-live instance may still have mounted.
    if [ "$INSTANCE_STOPPED" = 1 ]; then
        stop_writable_lock_holder || true
    fi
    return "$CLEANUP_RC"
}

apptainer_shell() {
    # Instances are started with --fakeroot in a user namespace; join with
    # --userns so a setuid Apptainer install uses the non-suid starter.
    exec apptainer exec --userns --pwd "/home/$SSH_USER" "instance://$NAME" \
        "$(printf '/usr/local/bin/computemcp-%s-shell' "$SSH_USER")" -l
}

apptainer_fingerprint() {
    local KEY_PATH
    if [ "$ROOT_MODE" = clean ]; then
        KEY_PATH=/etc/dropbear/dropbear_ed25519_host_key
    else
        KEY_PATH="$(host_key_runtime_path)"
    fi
    exec apptainer exec --userns --pwd / "instance://$NAME" \
        /usr/bin/dropbearkey -y -f "$KEY_PATH"
}

# ---------------------------------------------------------------------------
# Docker and Podman runtime
# ---------------------------------------------------------------------------
DOCKER_CMD=("$RUNTIME")
NVIDIA_ARGS=(--gpus all)
PODMAN_ARGS=()
if [ "$RUNTIME" = podman ]; then
    # CDI injects the devices; "void" turns the older NVIDIA hook off.
    # SELinux would deny the container access to the injected devices.
    NVIDIA_ARGS=(--device nvidia.com/gpu=all --security-opt label=disable
        --env NVIDIA_VISIBLE_DEVICES=void)
    # keep-id preserves the ownership of the home on the host.  It also makes
    # the host account the default user, so the entrypoint asks for root:
    # sudo and visudo refuse files that root does not own.  The entrypoint
    # creates the login account itself and refuses a UID that is taken, so
    # Podman writes a comment to /etc/passwd instead of the host account
    # (``podman create`` has --passwd=false only since version 6.2).
    PODMAN_ARGS=(--userns keep-id --user root --passwd-entry '#')
    if [ "$V2_ENV" = 1 ]; then
        # The container of a Slurm job stays in the cgroup of the job: the
        # allocation limits it, and Slurm ends it with the job.  Jobs share
        # mounts, so these cannot get a private SELinux label.
        PODMAN_ARGS+=(--cgroups disabled --security-opt label=disable)
        CONTAINER_CPUS=0
        CONTAINER_MEMORY_MIB=0
    fi
fi

docker_headless_wrapper_content() {
    cat <<'WRAPPER'
#!/usr/bin/env bash
set -euo pipefail
if [ "$(id -u)" = 0 ]; then
    if [ "${1:-}" = "--drop-user" ]; then
        DROP_USER="${2:-}"
        [ -n "$DROP_USER" ] || { echo 'Missing drop user.' >&2; exit 1; }
        shift 2
        ENV_FILE="${1:-}"
        RUN_CWD_WRAPPER="${2:-}"
        shift 2 || exit 1
        if command -v runuser >/dev/null 2>&1; then
            exec runuser -u "$DROP_USER" -- "$0" "$ENV_FILE" "$RUN_CWD_WRAPPER" "$@"
        fi
        if command -v setpriv >/dev/null 2>&1; then
            EXEC_UID="$(id -u "$DROP_USER")"
            EXEC_GID="$(id -g "$DROP_USER")"
            exec setpriv --reuid "$EXEC_UID" --regid "$EXEC_GID" --init-groups -- "$0" "$ENV_FILE" "$RUN_CWD_WRAPPER" "$@"
        fi
        echo 'No privilege-drop tool available.' >&2
        exit 1
    fi
    echo 'Refusing headless exec wrapper as root.' >&2
    exit 1
fi
ENV_FILE="${1:-}"
RUN_CWD_WRAPPER="${2:-}"
shift 2 || exit 1
if [ "$ENV_FILE" != "/run/computemcp-run.env" ]; then
    echo 'Invalid headless environment file path.' >&2
    exit 1
fi
if [ ! -f "$ENV_FILE" ] || [ -L "$ENV_FILE" ]; then
    echo 'Missing headless environment file.' >&2
    exit 1
fi
if [ -z "$RUN_CWD_WRAPPER" ]; then
    echo 'Missing headless working directory.' >&2
    exit 1
fi
VERIFY_SCRIPT=$(cat <<'VERIFY_SH_EOF'
WRAPPER
    data_mount_verify_script_content
    cat <<'WRAPPER_MIDDLE'
VERIFY_SH_EOF
)
if [ -n "${COMPUTEMCP_DATA_MOUNT_SPEC:-}" ]; then
    SPEC_FILE="$COMPUTEMCP_DATA_MOUNT_SPEC"
    if [ "$SPEC_FILE" != "/run/computemcp-mount-spec" ] || [ ! -f "$SPEC_FILE" ] || [ -L "$SPEC_FILE" ]; then
        echo 'data mount rejected [mount_verify_unavailable]: missing or invalid mount verification spec.' >&2
        exit 2
    fi
    declare -a SPEC_ARGS=()
    while IFS= read -r -d '' ITEM; do
        SPEC_ARGS+=("$ITEM")
    done < "$SPEC_FILE"
    if [ "${#SPEC_ARGS[@]}" -eq 0 ] || [ $(( ${#SPEC_ARGS[@]} % 4 )) -ne 0 ]; then
        echo 'data mount rejected [mount_verify_unavailable]: invalid mount verification spec.' >&2
        exit 2
    fi
    SPEC_COUNT=$(( ${#SPEC_ARGS[@]} / 4 ))
    /bin/sh -c "$VERIFY_SCRIPT" computemcp-verify-mounts verify "$SPEC_COUNT" "${SPEC_ARGS[@]}"
fi
if ! cd -- "$RUN_CWD_WRAPPER"; then
    echo "headless cwd unavailable: $RUN_CWD_WRAPPER" >&2
    exit 1
fi
WRAPPER_MIDDLE
    cat <<'WRAPPER_TAIL'
declare -a ENV_PAIRS=()
while IFS= read -r -d '' ENTRY; do
    [ -n "$ENTRY" ] || continue
    ENV_PAIRS+=("$ENTRY")
done < "$ENV_FILE"

# env -i below discards the container runtime environment, including the
# NVIDIA/ROCm/oneAPI library path injected for GPU containers.  Rebuild valid
# LD_LIBRARY_PATH and PATH values from explicit job entries, existing GPU
# runtime directories and the base value (docker_run fixes PATH to the system
# PATH; the container base LD_LIBRARY_PATH is preserved), strip forbidden
# loader/fakeroot variables, and preserve a base ONEAPI_ROOT in the child env.
BASE_LD_LIBRARY_PATH="${LD_LIBRARY_PATH-}"
BASE_PATH_WRAPPER="${PATH-}"
MERGED_LD_LIBRARY_PATH=""
MERGED_WRAPPER_PATH=""
JOB_WRAPPER_PATH=""
JOB_ONEAPI_SET=0
JOB_ONEAPI_ROOT=""
merge_ld_entry() {
    case "$1" in
        /*) ;;
        *) return 0 ;;
    esac
    local seen="$MERGED_LD_LIBRARY_PATH" item
    while [ -n "$seen" ]; do
        case "$seen" in
            *:*) item="${seen%%:*}"; seen="${seen#*:}" ;;
            *) item="$seen"; seen="" ;;
        esac
        [ "$item" = "$1" ] && return 0
    done
    if [ -z "$MERGED_LD_LIBRARY_PATH" ]; then
        MERGED_LD_LIBRARY_PATH="$1"
    else
        MERGED_LD_LIBRARY_PATH="$MERGED_LD_LIBRARY_PATH:$1"
    fi
}
merge_ld_list() {
    local rest="$1" part
    while [ -n "$rest" ]; do
        case "$rest" in
            *:*) part="${rest%%:*}"; rest="${rest#*:}" ;;
            *) part="$rest"; rest="" ;;
        esac
        merge_ld_entry "$part"
    done
}
merge_wrapper_path_entry() {
    case "$1" in
        /*) ;;
        *) return 0 ;;
    esac
    local seen="$MERGED_WRAPPER_PATH" item
    while [ -n "$seen" ]; do
        case "$seen" in
            *:*) item="${seen%%:*}"; seen="${seen#*:}" ;;
            *) item="$seen"; seen="" ;;
        esac
        [ "$item" = "$1" ] && return 0
    done
    if [ -z "$MERGED_WRAPPER_PATH" ]; then
        MERGED_WRAPPER_PATH="$1"
    else
        MERGED_WRAPPER_PATH="$MERGED_WRAPPER_PATH:$1"
    fi
}
merge_wrapper_path_list() {
    local rest="$1" part
    while [ -n "$rest" ]; do
        case "$rest" in
            *:*) part="${rest%%:*}"; rest="${rest#*:}" ;;
            *) part="$rest"; rest="" ;;
        esac
        merge_wrapper_path_entry "$part"
    done
}
valid_wrapper_abs_path() {
    case "$1" in
        /*) ;;
        *) return 1 ;;
    esac
    [ "$1" != "/" ] || return 1
    case "$1" in
        */|*//*|*:*|*[[:cntrl:]]*) return 1 ;;
    esac
    local rest="${1#/}" segment
    while [ -n "$rest" ]; do
        case "$rest" in
            */*) segment="${rest%%/*}"; rest="${rest#*/}" ;;
            *) segment="$rest"; rest="" ;;
        esac
        case "$segment" in
            ''|.|..) return 1 ;;
        esac
    done
    return 0
}
for ENTRY in ${ENV_PAIRS[@]+"${ENV_PAIRS[@]}"}; do
    case "$ENTRY" in
        *=*) KEY="${ENTRY%%=*}"; VALUE="${ENTRY#*=}" ;;
        *) continue ;;
    esac
    case "$KEY" in
        LD_LIBRARY_PATH) merge_ld_list "$VALUE" ;;
        PATH) JOB_WRAPPER_PATH="$VALUE" ;;
        ONEAPI_ROOT)
            JOB_ONEAPI_ROOT="$VALUE"
            JOB_ONEAPI_SET=1
            ;;
    esac
done
for DIR in \
    /.singularity.d/libs \
    /usr/local/nvidia/lib \
    /usr/local/nvidia/lib64 \
    /usr/local/cuda/lib64 \
    /opt/rocm/lib \
    /opt/rocm/lib64 \
    /opt/intel/oneapi/compiler/latest/lib \
    /opt/intel/oneapi/compiler/latest/lib/intel64 \
    /opt/intel/oneapi/mpi/latest/lib \
    /opt/intel/oneapi/mpi/latest/lib/release \
    /opt/intel/oneapi/tbb/latest/lib \
    /opt/intel/oneapi/mkl/latest/lib; do
    [ -d "$DIR" ] || continue
    merge_ld_entry "$DIR"
done
if [ "$JOB_ONEAPI_SET" = 1 ]; then
    ONEAPI_ROOT_FOR_LD="$JOB_ONEAPI_ROOT"
else
    ONEAPI_ROOT_FOR_LD="${ONEAPI_ROOT-}"
fi
if [ -n "$ONEAPI_ROOT_FOR_LD" ] && valid_wrapper_abs_path "$ONEAPI_ROOT_FOR_LD"; then
    for REL in \
        compiler/latest/lib \
        compiler/latest/lib/intel64 \
        mpi/latest/lib \
        mpi/latest/lib/release \
        tbb/latest/lib \
        mkl/latest/lib; do
        if [ -d "$ONEAPI_ROOT_FOR_LD/$REL" ]; then
            merge_ld_entry "$ONEAPI_ROOT_FOR_LD/$REL"
        fi
    done
fi
merge_ld_list "$BASE_LD_LIBRARY_PATH"
merge_wrapper_path_list "$JOB_WRAPPER_PATH"
for DIR in \
    /usr/local/cuda/bin \
    /usr/local/nvidia/bin \
    /opt/rocm/bin \
    /opt/intel/oneapi/compiler/latest/bin \
    /opt/intel/oneapi/compiler/latest/linux/bin \
    /opt/intel/oneapi/mpi/latest/bin \
    /opt/intel/oneapi/tbb/latest/bin \
    /opt/intel/oneapi/mkl/latest/bin \
    /usr/local/cuda-*/bin; do
    [ -d "$DIR" ] || continue
    merge_wrapper_path_entry "$DIR"
done
if [ -n "$ONEAPI_ROOT_FOR_LD" ] && valid_wrapper_abs_path "$ONEAPI_ROOT_FOR_LD"; then
    for REL in \
        compiler/latest/bin \
        compiler/latest/linux/bin \
        mpi/latest/bin \
        tbb/latest/bin \
        mkl/latest/bin; do
        if [ -d "$ONEAPI_ROOT_FOR_LD/$REL" ]; then
            merge_wrapper_path_entry "$ONEAPI_ROOT_FOR_LD/$REL"
        fi
    done
fi
merge_wrapper_path_list "$BASE_PATH_WRAPPER"
merge_wrapper_path_list \
    "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
declare -a FILTERED_ENV_PAIRS=()
for ENTRY in ${ENV_PAIRS[@]+"${ENV_PAIRS[@]}"}; do
    case "$ENTRY" in
        *=*) KEY="${ENTRY%%=*}" ;;
        *) KEY="$ENTRY" ;;
    esac
    case "$KEY" in
        LD_PRELOAD|LD_AUDIT|FAKED_MODE|COMPUTEMCP_SUDO_FAKEROOT_ACTIVE|COMPUTEMCP_*|FAKEROOT*)
            continue
            ;;
        PATH|LD_LIBRARY_PATH)
            continue
            ;;
    esac
    FILTERED_ENV_PAIRS+=("$ENTRY")
done
if [ "$JOB_ONEAPI_SET" = 0 ] && [ -n "${ONEAPI_ROOT-}" ]; then
    FILTERED_ENV_PAIRS+=("ONEAPI_ROOT=$ONEAPI_ROOT")
fi
if [ -n "$MERGED_LD_LIBRARY_PATH" ]; then
    FILTERED_ENV_PAIRS+=("LD_LIBRARY_PATH=$MERGED_LD_LIBRARY_PATH")
fi
if [ -n "$MERGED_WRAPPER_PATH" ]; then
    FILTERED_ENV_PAIRS+=("PATH=$MERGED_WRAPPER_PATH")
fi
ENV_PAIRS=(${FILTERED_ENV_PAIRS[@]+"${FILTERED_ENV_PAIRS[@]}"})

HEARTBEAT_FILE="/run/computemcp-heartbeat"
JOB_LOCK_FILE="/run/computemcp-job.lock"
if [ ! -f "$HEARTBEAT_FILE" ] && [ ! -f "$JOB_LOCK_FILE" ]; then
    exec env -i "${ENV_PAIRS[@]}" "$@"
fi

env -i "${ENV_PAIRS[@]}" "$@" &
CHILD=$!
stop_child() {
    kill -TERM "$CHILD" 2>/dev/null || true
    sleep 1
    kill -KILL "$CHILD" 2>/dev/null || true
    wait "$CHILD" 2>/dev/null || true
}
trap 'stop_child; exit 143' TERM INT
LAST_HEARTBEAT=""
STALE_POLLS=0
INVALID_POLLS=0
while kill -0 "$CHILD" 2>/dev/null; do
    DEAD=0
    if [ -f "$HEARTBEAT_FILE" ]; then
        RAW="$(cat "$HEARTBEAT_FILE" 2>/dev/null || true)"
        RAW="${RAW//$'\r'/}"
        RAW="${RAW//$'\n'/}"
        RAW="${RAW// /}"
        VALID=0
        if [[ "$RAW" =~ ^[0-9]{10,}$ ]]; then
            LAST_HEARTBEAT="$RAW"
            INVALID_POLLS=0
            VALID=1
        fi
        if [ "$VALID" = 0 ]; then
            INVALID_POLLS=$((INVALID_POLLS + 1))
            if [ -z "$LAST_HEARTBEAT" ] && [ "$INVALID_POLLS" -ge 5 ]; then
                DEAD=1
            fi
            if [ -z "$LAST_HEARTBEAT" ] && [ -f "$JOB_LOCK_FILE" ] && command -v flock >/dev/null 2>&1; then
                if flock -n "$JOB_LOCK_FILE" true 2>/dev/null; then
                    DEAD=1
                fi
            fi
        fi
        if [ -n "$LAST_HEARTBEAT" ]; then
            NOW_EPOCH="$(date +%s 2>/dev/null || true)"
            if [[ "$NOW_EPOCH" =~ ^[0-9]+$ ]]; then
                AGE=$((NOW_EPOCH - LAST_HEARTBEAT))
                if [ "$AGE" -gt 10 ] || [ "$AGE" -lt -60 ]; then
                    STALE_POLLS=$((STALE_POLLS + 1))
                else
                    STALE_POLLS=0
                fi
                if [ "$STALE_POLLS" -ge 3 ]; then
                    DEAD=1
                fi
            fi
        fi
    elif [ -f "$JOB_LOCK_FILE" ] && command -v flock >/dev/null 2>&1; then
        if flock -n "$JOB_LOCK_FILE" true 2>/dev/null; then
            DEAD=1
        fi
    fi
    if [ "$DEAD" = 1 ]; then
        echo "Orchestrator job is gone; stopping headless container." >&2
        stop_child
        exit 143
    fi
    sleep 1
done
wait "$CHILD"
exit $?
WRAPPER_TAIL
}

docker_entrypoint_content() {
    cat <<'ENTRYPOINT'
#!/usr/bin/env bash
# Runs as root INSIDE the container, never on the host.
set -euo pipefail
: "${AGENT_UID:?}" "${AGENT_GID:?}" "${SSH_USER:?}" "${CONTAINER_PORT:?}"
[[ "$AGENT_UID" =~ ^[0-9]+$ && "$AGENT_GID" =~ ^[0-9]+$ ]] && (( AGENT_UID > 0 ))
[[ "$SSH_USER" =~ ^[a-z_][a-z0-9_-]*$ ]] && [ "$SSH_USER" != root ]
[[ "$CONTAINER_PORT" =~ ^[0-9]+$ ]] && (( CONTAINER_PORT >= 1024 && CONTAINER_PORT <= 65535 ))
CONTAINER_HOME="/home/$SSH_USER"

USER_EXISTS=0
CURRENT_UID=""
EXISTING="$(getent passwd "$AGENT_UID" | cut -d: -f1 || true)"
if id -u "$SSH_USER" >/dev/null 2>&1; then
    USER_EXISTS=1
    CURRENT_UID="$(id -u "$SSH_USER")"
    if [ "$CURRENT_UID" != "$AGENT_UID" ]; then
        if [ -n "$EXISTING" ] && [ "$EXISTING" != "$SSH_USER" ]; then
            echo "Container UID $AGENT_UID is already used by account '$EXISTING'; refusing to change the UID of '$SSH_USER'. Set container_user to an unused name or remove the conflicting account." >&2
            exit 1
        fi
    fi
fi
if ! getent group "$AGENT_GID" >/dev/null; then
    GROUP_NAME="$SSH_USER"
    if getent group "$GROUP_NAME" >/dev/null; then GROUP_NAME="computemcp-$AGENT_GID"; fi
    while getent group "$GROUP_NAME" >/dev/null; do
        GROUP_NAME="${GROUP_NAME}-extra"
    done
    if ! groupadd --gid "$AGENT_GID" "$GROUP_NAME"; then
        echo "Cannot create container group for GID $AGENT_GID; refusing to change ownership." >&2
        exit 1
    fi
fi
# With a new UID or GID usermod also changes the files in the home, where the
# root of a rootless container has no rights on a network file system.
no_home() { usermod --home /nonexistent "$1"; }
if [ "$USER_EXISTS" = 1 ]; then
    no_home "$SSH_USER"
    if [ "$CURRENT_UID" != "$AGENT_UID" ]; then
        usermod --uid "$AGENT_UID" "$SSH_USER"
    fi
elif [ -n "$EXISTING" ]; then
    no_home "$EXISTING"
    usermod --login "$SSH_USER" "$EXISTING"
else
    useradd --uid "$AGENT_UID" --gid "$AGENT_GID" --no-create-home \
        --home-dir "$CONTAINER_HOME" --shell /usr/local/bin/computemcp-shell "$SSH_USER"
fi
[ "$(id -u "$SSH_USER")" = "$AGENT_UID" ] || {
    echo "Container account '$SSH_USER' does not have UID $AGENT_UID; refusing to change ownership." >&2; exit 1;
}
if ! usermod --gid "$AGENT_GID" --shell /usr/local/bin/computemcp-shell \
    --password '*' "$SSH_USER" || ! usermod --home "$CONTAINER_HOME" "$SSH_USER"; then
    echo "Cannot assign GID $AGENT_GID to container account '$SSH_USER'; refusing to change ownership." >&2
    exit 1
fi
[ "$(id -g "$SSH_USER")" = "$AGENT_GID" ] || {
    echo "Container account '$SSH_USER' does not have GID $AGENT_GID; refusing to change ownership." >&2; exit 1;
}
# Discover supplementary groups AND actual GPU device ownership.
# sshd initializes agent groups from /etc/group, so membership must be explicit.
fix_gpu_groups() {
    local DEVICE EXTRA_GID EXTRA_GROUP
    local -A GPU_GROUP_IDS=()
    for EXTRA_GID in $(id -G); do GPU_GROUP_IDS["$EXTRA_GID"]=1; done
    for DEVICE in /dev/kfd /dev/dri/* /dev/nvidia*; do
        [ -c "$DEVICE" ] || continue
        GPU_GROUP_IDS["$(stat -c %g "$DEVICE")"]=1
    done
    # Bash < 4.4 treats "${!map[@]}" on an empty associative array as unset
    # under ``set -u``; guard the key expansion by the (always safe) count.
    if [ "${#GPU_GROUP_IDS[@]}" -gt 0 ]; then
        for EXTRA_GID in "${!GPU_GROUP_IDS[@]}"; do
            [ "$EXTRA_GID" != 0 ] && [ "$EXTRA_GID" != "$AGENT_GID" ] || continue
            if ! getent group "$EXTRA_GID" >/dev/null; then
                EXTRA_GROUP="host-gpu-$EXTRA_GID"
                while getent group "$EXTRA_GROUP" >/dev/null; do
                    EXTRA_GROUP="${EXTRA_GROUP}-extra"
                done
                groupadd --gid "$EXTRA_GID" "$EXTRA_GROUP"
            fi
            usermod --append --groups "$EXTRA_GID" "$SSH_USER"
        done
    fi
}
fix_gpu_groups
if [ "${COMPUTEMCP_RUN_HEADLESS:-0}" != 1 ] && [ "${1:-}" = --fix-groups ]; then exit 0; fi
# Shared root setup needed by both interactive and headless containers:
# passwordless sudo for the container account and registration of libraries
# injected by NVIDIA's Docker runtime.
printf '%s ALL=(ALL) NOPASSWD:ALL\n' "$SSH_USER" > /etc/sudoers.d/computemcp
chmod 440 /etc/sudoers.d/computemcp
visudo -c
ldconfig
run_as_user() {
    if command -v runuser >/dev/null 2>&1; then
        runuser -u "$SSH_USER" -- "$@"
        return $?
    fi
    if command -v setpriv >/dev/null 2>&1; then
        setpriv --reuid "$AGENT_UID" --regid "$AGENT_GID" --init-groups -- "$@"
        return $?
    fi
    echo 'No privilege-drop tool available.' >&2
    return 1
}
if [ "${COMPUTEMCP_RUN_HEADLESS:-0}" = 1 ]; then
    if [ -n "${COMPUTEMCP_RUN_ENV_FILE:-}" ]; then
        run_as_user /usr/local/bin/computemcp-headless-exec \
            "$COMPUTEMCP_RUN_ENV_FILE" "${COMPUTEMCP_RUN_CWD:-/home/$SSH_USER}" "$@"
    else
        cd "${COMPUTEMCP_RUN_CWD:-/home/$SSH_USER}"
        run_as_user "$@"
    fi
    exit $?
fi

# The root of a rootless container is a foreign account for a network file
# system, which keeps it out of private files.  Act as the login account where
# root cannot read FILE.
with_access_to() {
    local FILE="$1"; shift
    if [ -r "$FILE" ]; then "$@"; else run_as_user "$@"; fi
}
in_home() { with_access_to "$CONTAINER_HOME/.ssh/authorized_keys" "$@"; }
in_home test -s "$CONTAINER_HOME/.ssh/authorized_keys"
in_home chmod 700 "$CONTAINER_HOME" "$CONTAINER_HOME/.ssh"
in_home chmod 600 "$CONTAINER_HOME/.ssh/authorized_keys"
# Only change the mount root/key ownership, never recursively change user files.
in_home chown "$AGENT_UID:$AGENT_GID" "$CONTAINER_HOME" "$CONTAINER_HOME/.ssh" \
    "$CONTAINER_HOME/.ssh/authorized_keys"
mkdir -p /run/sshd
HOST_KEY=/etc/ssh/ssh_host_ed25519_key
if [ -n "${COMPUTEMCP_DOCKER_HOST_KEY:-}" ] &&
    with_access_to "$COMPUTEMCP_DOCKER_HOST_KEY" test -s "$COMPUTEMCP_DOCKER_HOST_KEY"; then
    # Stage a root-owned 0600 copy for sshd; the mounted host identity stays
    # read-only and is owned by the outer target account.
    with_access_to "$COMPUTEMCP_DOCKER_HOST_KEY" cat "$COMPUTEMCP_DOCKER_HOST_KEY" |
        install -m 600 -o root -g root /dev/stdin "$HOST_KEY"
else
    ssh-keygen -A
fi

cat > /etc/ssh/sshd_config_computemcp <<SSHD
Port $CONTAINER_PORT
ListenAddress 0.0.0.0
HostKey $HOST_KEY
PidFile /run/sshd-computemcp.pid
AllowUsers $SSH_USER
PermitRootLogin no
PubkeyAuthentication yes
AuthenticationMethods publickey
AuthorizedKeysFile .ssh/authorized_keys
PasswordAuthentication no
KbdInteractiveAuthentication no
PermitEmptyPasswords no
UsePAM no
AllowAgentForwarding no
AllowTcpForwarding no
X11Forwarding no
PermitTunnel no
# Every client of this container shares one connection.  The default of 10
# refuses the eleventh command, session or file transfer running at a time.
MaxSessions 100
Subsystem sftp internal-sftp
SSHD
/usr/sbin/sshd -t -f /etc/ssh/sshd_config_computemcp
exec /usr/sbin/sshd -D -e -f /etc/ssh/sshd_config_computemcp
ENTRYPOINT
}

docker_exists() { "${DOCKER_CMD[@]}" container inspect "$NAME" >/dev/null 2>&1; }

docker_check_owner() {
    local OWNER SYSTEM_LABEL
    OWNER="$("${DOCKER_CMD[@]}" container inspect --format '{{index .Config.Labels "org.computemcp.owner-uid"}}' "$NAME")"
    SYSTEM_LABEL="$("${DOCKER_CMD[@]}" container inspect --format '{{index .Config.Labels "org.computemcp.system"}}' "$NAME")"
    if ! { [ "$OWNER" = "$(id -u)" ] && [ "$SYSTEM_LABEL" = "$SYSTEM" ]; }; then
        echo "STOP: $NAME does not have the expected owner/system labels; it was not modified." >&2
        exit 1
    fi
}

docker_build_image() {
    [ -n "$IMAGE" ] || { echo 'COMPUTEMCP_IMAGE is required to build a container image.' >&2; exit 1; }
    local BASE_IMAGE="${IMAGE#docker://}" CONTEXT
    CONTEXT="$(mktemp -d "$STATE/build.XXXXXX")"
    docker_entrypoint_content > "$CONTEXT/computemcp-entrypoint"
    cat > "$CONTEXT/Dockerfile" <<DOCKERFILE
ARG BASE_IMAGE=$BASE_IMAGE
FROM \${BASE_IMAGE}
USER root
RUN printf '#!/bin/sh\nexit 101\n' > /usr/sbin/policy-rc.d \\
    && chmod 755 /usr/sbin/policy-rc.d \\
    && apt-get update \\
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \\
        openssh-server sudo ca-certificates git curl build-essential cmake ninja-build python3 \\
    && rm -rf /var/lib/apt/lists/* /etc/ssh/ssh_host_* \\
    && mkdir -p /run/sshd /computemcp/workspace
COPY computemcp-entrypoint /usr/local/bin/computemcp-entrypoint
RUN chmod 755 /usr/local/bin/computemcp-entrypoint \\
    && printf '%s\n' '#!/bin/sh' \\
       'export PATH="\$HOME/.local/bin:/usr/local/cuda/bin:/usr/local/nvidia/bin:\$PATH"' \\
       'exec /bin/bash "\$@"' > /usr/local/bin/computemcp-shell \\
    && chmod 755 /usr/local/bin/computemcp-shell \\
    && printf '%s\n' /usr/local/bin/computemcp-shell >> /etc/shells
ENTRYPOINT ["/usr/local/bin/computemcp-entrypoint"]
DOCKERFILE
    if "${DOCKER_CMD[@]}" build --build-arg "BASE_IMAGE=$BASE_IMAGE" --tag "$DOCKER_IMAGE" "$CONTEXT" >&2; then
        rm -rf -- "$CONTEXT"
    else
        rm -rf -- "$CONTEXT"
        return 1
    fi
}

docker_install_entrypoint() {
    local TEMP_ENTRYPOINT
    TEMP_ENTRYPOINT="$(mktemp "$STATE/entrypoint.XXXXXX")"
    docker_entrypoint_content > "$TEMP_ENTRYPOINT"
    chmod 755 "$TEMP_ENTRYPOINT"
    if "${DOCKER_CMD[@]}" cp "$TEMP_ENTRYPOINT" "$NAME:/usr/local/bin/computemcp-entrypoint" >&2; then
        rm -f -- "$TEMP_ENTRYPOINT"
    else
        rm -f -- "$TEMP_ENTRYPOINT"
        return 1
    fi
}

# Resolve the CPU count for a Docker container.  An explicit ``container.cpus``
# wins; otherwise the allocation/plan value, or the scheduler's own allocation
# count inside a Slurm job without a rendered plan value.  Empty means no cap:
# Docker omits ``--cpus`` and the container can use all host cores.
docker_cpu_limit() {
    local VALUE=""
    if [ -n "$CONTAINER_CPUS" ]; then
        printf '%s\n' "$CONTAINER_CPUS"
        return 0
    fi
    if [ -n "${COMPUTEMCP_CPUS_PER_NODE:-}" ]; then
        VALUE="$COMPUTEMCP_CPUS_PER_NODE"
    elif [ -n "${SLURM_JOB_ID:-}" ]; then
        VALUE="${SLURM_CPUS_ON_NODE:-}"
        if [ -z "$VALUE" ] && [ -n "${SLURM_JOB_CPUS_PER_NODE:-}" ]; then
            VALUE="${SLURM_JOB_CPUS_PER_NODE%%,*}"
            VALUE="${VALUE%%(*}"
        fi
        # Preserve the conservative single-core cap for a Slurm allocation
        # whose CPU count cannot be determined, instead of uncapping it.
        [ -n "$VALUE" ] || VALUE=1
    fi
    if [ -n "$VALUE" ] && ! [[ "$VALUE" =~ ^[1-9][0-9]*$ ]]; then
        echo "Invalid CPU count: $VALUE" >&2
        return 2
    fi
    printf '%s\n' "$VALUE"
}

# Resolve the container memory limit in MiB.  An explicit container memory
# override wins, then the Slurm per-node allocation.  When the per-node value
# is unset the historical 20G default applies; an explicitly empty value means
# no limit.  Empty output means no memory limit applies.
docker_memory_limit_mib() {
    if [ -n "$CONTAINER_MEMORY_MIB" ]; then
        printf '%s\n' "$CONTAINER_MEMORY_MIB"
    elif [ -n "${COMPUTEMCP_MEMORY_PER_NODE_MIB:-}" ]; then
        printf '%s\n' "$COMPUTEMCP_MEMORY_PER_NODE_MIB"
    elif [ -z "${COMPUTEMCP_MEMORY_PER_NODE_MIB+x}" ]; then
        printf '20480\n'
    fi
}

# BEGIN computemcp-testable-functions: docker_host_identity
docker_host_identity_dir() {
    [ "$V2_ENV" = 1 ] || return 1
    printf '%s/identity' "$IMAGE_DIR"
}

docker_ensure_host_key() {
    [ "$V2_ENV" = 1 ] || return 0
    if ! command -v ssh-keygen >/dev/null 2>&1; then
        echo 'ssh-keygen is required on the Docker host to create and regenerate the config v2 protected container host identity; install OpenSSH client tools and ensure ssh-keygen is on PATH.' >&2
        return 1
    fi
    local IDENTITY_DIR KEY_FILE PUBLIC_FILE
    IDENTITY_DIR="$(docker_host_identity_dir)" || return 1
    ensure_safe_dir "$IMAGE_DIR" 700 || return 2
    KEY_FILE="$IDENTITY_DIR/ssh_host_ed25519_key"
    PUBLIC_FILE="$KEY_FILE.pub"
    python3 - "$IMAGE_DIR" "$IDENTITY_DIR" "$KEY_FILE" "$PUBLIC_FILE" \
        "${WRITABLE_SANDBOX:-}" <<'PYDOCKERKEY'
import fcntl
import os
import stat
import subprocess
import sys
import tempfile

image_dir, identity_dir, key_path, pub_path, writable = sys.argv[1:6]
lock_path = os.path.join(identity_dir, ".ssh_host_key.lock")


def fail(message):
    sys.stderr.write("docker host identity: %s\n" % message)
    raise SystemExit(1)


def check(path, mode, label):
    try:
        info = os.lstat(path)
    except OSError as exc:
        fail("%s is missing: %s" % (label, exc))
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        fail("%s is not a regular file: %s" % (label, path))
    if info.st_uid != os.getuid():
        fail("%s is not owned by the current account: %s" % (label, path))
    if stat.S_IMODE(info.st_mode) != mode:
        fail("%s has unsafe permissions (expected %s): %s" % (label, oct(mode), path))


def inside(child, parent):
    if not parent:
        return False
    try:
        child_real = os.path.realpath(child)
        parent_real = os.path.realpath(parent)
        return os.path.commonpath([child_real, parent_real]) == parent_real
    except ValueError:
        return False


# The protected identity directory must already be private or be created 0700;
# existing broad/symlinked/foreign directories fail closed instead of chmod.
try:
    id_info = os.lstat(identity_dir)
except FileNotFoundError:
    try:
        os.mkdir(identity_dir, 0o700)
    except FileExistsError:
        pass
    try:
        id_info = os.lstat(identity_dir)
    except OSError as exc:
        fail("protected host identity directory is unavailable: %s" % exc)
except OSError as exc:
    fail("cannot inspect protected host identity directory: %s" % exc)
if stat.S_ISLNK(id_info.st_mode):
    fail("protected host identity directory is a symlink: %s" % identity_dir)
if not stat.S_ISDIR(id_info.st_mode):
    fail("protected host identity directory is not a directory: %s" % identity_dir)
if id_info.st_uid != os.getuid():
    fail("protected host identity directory is not owned by the current account: %s" % identity_dir)
if stat.S_IMODE(id_info.st_mode) != 0o700:
    fail(
        "protected host identity directory has unsafe permissions "
        "(expected 0o700): %s" % identity_dir
    )
if writable and (inside(identity_dir, writable) or inside(writable, identity_dir)):
    fail("protected host identity directory overlaps a writable layer: %s" % identity_dir)

try:
    fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
except OSError as exc:
    fail("cannot open Docker host key lock: %s" % exc)
lock_info = os.fstat(fd)
if not stat.S_ISREG(lock_info.st_mode) or lock_info.st_uid != os.getuid():
    os.close(fd)
    fail("Docker host key lock is not an owned regular file: %s" % lock_path)
if stat.S_IMODE(lock_info.st_mode) & 0o077:
    os.close(fd)
    fail("Docker host key lock permissions are too broad: %s" % lock_path)
try:
    fcntl.flock(fd, fcntl.LOCK_EX)
    if os.path.lexists(key_path):
        check(key_path, 0o600, "protected Docker host key")
    else:
        stage = tempfile.mkdtemp(prefix=".docker-host-key-", dir=image_dir)
        try:
            os.chmod(stage, 0o700)
            staged_key = os.path.join(stage, "ssh_host_ed25519_key")
            subprocess.run(
                ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-C",
                 "computemcp-docker-host", "-f", staged_key],
                check=True,
            )
            staged_pub = staged_key + ".pub"
            os.chmod(staged_key, 0o600)
            os.chmod(staged_pub, 0o644)
            check(staged_key, 0o600, "generated Docker host key")
            check(staged_pub, 0o644, "generated Docker host public key")
            os.replace(staged_key, key_path)
            os.replace(staged_pub, pub_path)
        finally:
            for name in os.listdir(stage):
                os.unlink(os.path.join(stage, name))
            os.rmdir(stage)
    if not os.path.lexists(pub_path):
        result = subprocess.run(
            ["ssh-keygen", "-y", "-f", key_path],
            check=True,
            capture_output=True,
            text=True,
        )
        tmp_fd, tmp_name = tempfile.mkstemp(prefix=".docker-host-pub-", dir=identity_dir)
        try:
            with os.fdopen(tmp_fd, "w", encoding="utf-8") as handle:
                handle.write(result.stdout)
            os.chmod(tmp_name, 0o644)
            os.replace(tmp_name, pub_path)
        finally:
            if os.path.exists(tmp_name):
                os.unlink(tmp_name)
    check(key_path, 0o600, "protected Docker host key")
    check(pub_path, 0o644, "protected Docker host public key")
finally:
    os.close(fd)
PYDOCKERKEY
}
# END computemcp-testable-functions: docker_host_identity

docker_create_container() {
    "${DOCKER_CMD[@]}" image inspect "$DOCKER_IMAGE" >/dev/null 2>&1 || {
        echo 'Missing derived container image; run build first.' >&2
        exit 1
    }
    workspace_start_mounts
    load_data_mounts
    install_authorized_key
    local ARGS AGENT_UID AGENT_GID CPUS MEMORY RELABEL=""
    CPUS="$(docker_cpu_limit)" || exit 2
    MEMORY="$(docker_memory_limit_mib)"
    AGENT_UID="$(stat -c %u "$HOST_HOME")"
    AGENT_GID="$(stat -c %g "$HOST_HOME")"
    printf 'Container home will use %s (uid:gid %s:%s)\n' "$HOST_HOME" "$AGENT_UID" "$AGENT_GID" >&2
    [ "$RUNTIME" = docker ] || [ "$V2_ENV" = 1 ] || RELABEL=",relabel=private"
    ARGS=(--name "$NAME" --restart "$DOCKER_RESTART"
        --label "org.computemcp.owner-uid=$(id -u)" --label "org.computemcp.system=$SYSTEM"
        --publish "127.0.0.1::$CONTAINER_PORT"
        --mount "type=bind,src=$HOST_HOME,dst=/home/$SSH_USER$RELABEL"
        --env "AGENT_UID=$AGENT_UID" --env "AGENT_GID=$AGENT_GID"
        --env "SSH_USER=$SSH_USER" --env "CONTAINER_PORT=$CONTAINER_PORT")
    if [ "$V2_ENV" = 1 ]; then
        docker_ensure_host_key || return 1
        ARGS+=(--mount "type=bind,src=$IMAGE_DIR/identity,dst=/run/computemcp-identity,readonly")
        ARGS+=(--env "COMPUTEMCP_DOCKER_HOST_KEY=/run/computemcp-identity/ssh_host_ed25519_key")
    fi
    if [ "${#WORKSPACE_DOCKER_MOUNT[@]}" -gt 0 ]; then
        ARGS+=("${WORKSPACE_DOCKER_MOUNT[@]}")
    fi
    if [ "${#DATA_DOCKER_MOUNT[@]}" -gt 0 ]; then
        ARGS+=("${DATA_DOCKER_MOUNT[@]}")
    fi
    if [ -n "$MEMORY" ] && [ "$MEMORY" != 0 ]; then
        if [ -z "$CONTAINER_MEMORY_MIB" ] && [ -z "${COMPUTEMCP_MEMORY_PER_NODE_MIB+x}" ]; then
            ARGS+=(--memory 20G)
        else
            ARGS+=(--memory "${MEMORY}m")
        fi
    fi
    # Empty or explicit 0 means no limit; omit --cpus so Docker keeps
    # NanoCpus=0 and the container sees every host core.
    if [ -n "$CPUS" ] && [ "$CPUS" != 0 ]; then
        ARGS+=(--cpus "$CPUS")
    fi
    [ -z "$CONTAINER_MEMORY_SWAP_MIB" ] || ARGS+=(--memory-swap "${CONTAINER_MEMORY_SWAP_MIB}m")
    [ -z "$CONTAINER_SHM_SIZE_MIB" ] || ARGS+=(--shm-size "${CONTAINER_SHM_SIZE_MIB}m")
    [ -z "$CONTAINER_OOM_SCORE_ADJ" ] || ARGS+=(--oom-score-adj "$CONTAINER_OOM_SCORE_ADJ")
    ARGS+=(${PODMAN_ARGS[@]+"${PODMAN_ARGS[@]}"})
    local DEVICE GID
    local -A DEVICE_GROUPS=()
    if has_vendor nvidia; then
        ARGS+=("${NVIDIA_ARGS[@]}")
        for DEVICE in /dev/nvidia*; do
            [ "$RUNTIME" = docker ] && [ -c "$DEVICE" ] || continue
            DEVICE_GROUPS["$(stat -c %g "$DEVICE")"]=1
        done
    fi
    if has_vendor amd; then
        if [ -c /dev/kfd ]; then
            ARGS+=(--device /dev/kfd --security-opt seccomp=unconfined)
            DEVICE_GROUPS["$(stat -c %g /dev/kfd)"]=1
        else
            echo 'AMD selected but /dev/kfd is absent on this host; skipping it.' >&2
        fi
    fi
    if has_vendor amd || has_vendor intel; then
        if [ -d /dev/dri ]; then
            ARGS+=(--device /dev/dri:/dev/dri)
            for DEVICE in /dev/dri/*; do
                [ -c "$DEVICE" ] || continue
                DEVICE_GROUPS["$(stat -c %g "$DEVICE")"]=1
            done
        else
            echo 'AMD/Intel selected but /dev/dri is absent on this host; skipping it.' >&2
        fi
    fi
    # Bash < 4.4 treats "${!map[@]}" on an empty associative array as unset
    # under ``set -u``; guard the key expansion by the (always safe) count.
    if [ "${#DEVICE_GROUPS[@]}" -gt 0 ]; then
        for GID in "${!DEVICE_GROUPS[@]}"; do
            [ "$GID" = 0 ] || ARGS+=(--group-add "$GID")
        done
    fi
    "${DOCKER_CMD[@]}" create "${ARGS[@]}" "$DOCKER_IMAGE" >&2
    docker_install_entrypoint
}

docker_endpoint() {
    local MAPPING PORT
    MAPPING="$("${DOCKER_CMD[@]}" container port "$NAME" "$CONTAINER_PORT/tcp")" || {
        echo "Could not resolve SSH port for $NAME." >&2
        return 1
    }
    [[ "$MAPPING" =~ ^127\.0\.0\.1:([1-9][0-9]*)$ ]] || {
        echo "Unexpected SSH mapping for $NAME: $MAPPING" >&2
        return 1
    }
    PORT="${BASH_REMATCH[1]}"
    if (( 10#$PORT > 65535 )); then
        echo "Unexpected SSH mapping for $NAME: $MAPPING" >&2
        return 1
    fi
    printf '%s\n' "$MAPPING"
}

# Bring an existing container to the configured limits.  ``docker update`` ignores
# 0, so "no limit" becomes the size of the host, and it refuses a memory limit
# above the old swap limit, so both are set (twice the memory, as at creation,
# unless a swap limit is configured).
docker_update_limits() {
    local CPUS MEMORY SWAP="$CONTAINER_MEMORY_SWAP_MIB"
    local ARGS=() HAVE HAVE_CPUS HAVE_MEMORY HAVE_SWAP
    CPUS="$(docker_cpu_limit)" || return 2
    MEMORY="$(docker_memory_limit_mib)"
    HAVE="$("${DOCKER_CMD[@]}" container inspect --format '{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}} {{.HostConfig.MemorySwap}}' "$NAME")"
    read -r HAVE_CPUS HAVE_MEMORY HAVE_SWAP <<< "$HAVE"
    # Unconfigured/unlimited CPUs (empty or 0) must not keep an older cap
    # (for example a container created with the old one-core default).
    if [ -z "$CPUS" ] || [ "$CPUS" = 0 ]; then
        if [ "$HAVE_CPUS" != 0 ]; then
            CPUS="$(getconf _NPROCESSORS_ONLN)"
            [ "$HAVE_CPUS" = "$((CPUS * 1000000000))" ] || ARGS+=(--cpus "$CPUS")
        fi
    else
        [ "$HAVE_CPUS" = "$((CPUS * 1000000000))" ] || ARGS+=(--cpus "$CPUS")
    fi
    # "No limit" (empty or 0) must heal an older cap to host memory.
    if [ -z "$MEMORY" ] || [ "$MEMORY" = 0 ]; then
        if [ "$HAVE_MEMORY" != 0 ]; then
            MEMORY="$(awk '/^MemTotal:/ {print int($2 / 1024)}' /proc/meminfo)"
        else
            MEMORY=0
        fi
    fi
    if [ "$MEMORY" != 0 ]; then
        if [ "$HAVE_MEMORY" != "$((MEMORY * 1048576))" ] ||
            { [ -n "$SWAP" ] && [ "$HAVE_SWAP" != "$((SWAP * 1048576))" ]; }; then
            ARGS+=(--memory "${MEMORY}m" --memory-swap "${SWAP:-$((MEMORY * 2))}m")
        fi
    fi
    [ "${#ARGS[@]}" -gt 0 ] || return 0
    # A refused limit must not keep the container from starting, unless it would
    # start with another swap limit than the configured one.
    "${DOCKER_CMD[@]}" update "${ARGS[@]}" "$NAME" >&2 || {
        echo "Could not change the limits of $NAME; it keeps its old ones." >&2
        [ -z "$SWAP" ] || [ "$HAVE_SWAP" = "$((SWAP * 1048576))" ] || return 1
    }
}

docker_workspace_mount_current() {
    local MOUNTS
    MOUNTS="$("${DOCKER_CMD[@]}" container inspect --format '{{range .Mounts}}{{.Destination}}={{.Source}}={{.RW}};{{end}}' "$NAME" 2>/dev/null)" || return 1
    if [ -z "${WORKSPACE_DIR:-}" ]; then
        case "$MOUNTS" in
            *"/computemcp/workspace="*) return 1 ;;
            *) return 0 ;;
        esac
    fi
    local EXPECTED_RW="false"
    [ "${WORKSPACE_MODE:-rw}" = rw ] && EXPECTED_RW="true"
    case "$MOUNTS" in
        *"/computemcp/workspace=$WORKSPACE_DIR=$EXPECTED_RW;"*) return 0 ;;
        *) return 1 ;;
    esac
}

docker_data_mounts_current() {
    local PLAN_FILE="${COMPUTEMCP_DATA_PLAN_FILE:-}"
    if [ -z "$PLAN_FILE" ] && [ "${#DATA_MOUNT_PATHS[@]}" -eq 0 ]; then
        return 0
    fi
    local MOUNTS
    MOUNTS="$("${DOCKER_CMD[@]}" container inspect --format $'{{range .Mounts}}{{.Destination}}\t{{.Source}}\t{{.RW}}\n{{end}}' "$NAME" 2>/dev/null)" || return 1
    local IDX DST SRC ACCESS EXPECTED_RW FOUND M_DST M_SRC M_RW
    local COUNT=0 FIXED_HOME="/home/${SSH_USER:-}"
    while IFS=$'\t' read -r M_DST M_SRC M_RW; do
        [ -n "$M_DST" ] || continue
        case "$M_DST" in
            "$FIXED_HOME"|/computemcp/workspace|/run/computemcp-identity) continue ;;
        esac
        FOUND=0
        for ((IDX = 0; IDX < ${#DATA_MOUNT_PATHS[@]}; IDX++)); do
            DST="${DATA_MOUNT_PATHS[$IDX]}"
            SRC="${DATA_MOUNT_SOURCES[$IDX]}"
            ACCESS="${DATA_MOUNT_ACCESS[$IDX]}"
            EXPECTED_RW="true"
            [ "$ACCESS" = ro ] && EXPECTED_RW="false"
            if [ "$M_DST" = "$DST" ] && [ "$M_SRC" = "$SRC" ] && [ "$M_RW" = "$EXPECTED_RW" ]; then
                FOUND=1
                break
            fi
        done
        [ "$FOUND" = 1 ] || return 1
        COUNT=$((COUNT + 1))
    done <<< "$MOUNTS"
    [ "$COUNT" -eq "${#DATA_MOUNT_PATHS[@]}" ] || return 1
    return 0
}

docker_identity_current() {
    [ "$V2_ENV" = 1 ] || return 0
    local MOUNTS ENVS ENTRY FOUND=0
    MOUNTS="$("${DOCKER_CMD[@]}" container inspect --format '{{range .Mounts}}{{.Destination}}={{.Source}}={{.RW}};{{end}}' "$NAME" 2>/dev/null)" || return 1
    case "$MOUNTS" in
        *"/run/computemcp-identity=$IMAGE_DIR/identity=false;"*) ;;
        *) return 1 ;;
    esac
    ENVS="$("${DOCKER_CMD[@]}" container inspect --format '{{range .Config.Env}}{{println .}}{{end}}' "$NAME" 2>/dev/null)" || return 1
    while IFS= read -r ENTRY; do
        if [ "$ENTRY" = "COMPUTEMCP_DOCKER_HOST_KEY=/run/computemcp-identity/ssh_host_ed25519_key" ]; then
            FOUND=1
            break
        fi
    done <<< "$ENVS"
    [ "$FOUND" = 1 ]
}

docker_ensure_started() {
    if [ "$V2_ENV" = 1 ]; then v2_validate_docker_manifest; fi
    load_data_mounts
    local EXISTED=false STARTED_NOW=false RECREATE=false
    if docker_exists; then
        docker_check_owner
        if ! docker_workspace_mount_current || ! docker_data_mounts_current; then
            echo "Existing container $NAME has different mounts; recreating it." >&2
            RECREATE=true
        elif ! docker_identity_current; then
            echo "Existing container $NAME is missing the config v2 protected host identity mount/env; recreating it." >&2
            RECREATE=true
        fi
        if [ "$RECREATE" = true ]; then
            "${DOCKER_CMD[@]}" rm -f "$NAME" >&2 || return 1
        else
            docker_update_limits
            EXISTED=true
        fi
    fi
    if [ "$EXISTED" = false ]; then
        docker_create_container
    fi
    if [ "$("${DOCKER_CMD[@]}" container inspect --format '{{.State.Running}}' "$NAME")" != true ]; then
        # An older container gets the current entrypoint, which writes the sshd
        # configuration at every start.
        [ "$EXISTED" = false ] || docker_install_entrypoint
        STARTED_NOW=true
        if ! "${DOCKER_CMD[@]}" start "$NAME" >&2; then
            "${DOCKER_CMD[@]}" stop "$NAME" >&2 || true
            return 1
        fi
    fi
    if ! verify_docker_interactive_data_mounts; then
        return 1
    fi
    local HOSTENDPOINT HOSTPORT
    if ! HOSTENDPOINT="$(docker_endpoint)"; then
        "${DOCKER_CMD[@]}" logs --tail 60 "$NAME" >&2 || true
        if [ "$STARTED_NOW" = true ]; then
            "${DOCKER_CMD[@]}" stop "$NAME" >&2 || true
        fi
        return 1
    fi
    HOSTPORT="${HOSTENDPOINT##*:}"
    if ! wait_for_banner "${HOSTENDPOINT%:*}" "$HOSTPORT"; then
        "${DOCKER_CMD[@]}" logs --tail 60 "$NAME" >&2 || true
        if [ "$STARTED_NOW" = true ]; then
            "${DOCKER_CMD[@]}" stop "$NAME" >&2 || true
        fi
        return 1
    fi
    printf '%s\n' "$HOSTENDPOINT" > "$STATE/container.endpoint"
    # Docker publishes the container port on an EPHEMERAL host port.  The
    # node-local SSH endpoint the allocation, the readiness check and the relay
    # must dial is that published host port, not the requested container port
    # (which may still be the literal ``0`` asked for an ephemeral mapping).
    # Publish it as container.port so job.sh and provision.sh read one value.
    printf '%s\n' "$HOSTPORT" > "$STATE/container.port.tmp.$$"
    mv -f "$STATE/container.port.tmp.$$" "$STATE/container.port"
}

# ---------------------------------------------------------------------------
# Queue-local environment deployment helpers (config v2)
# ---------------------------------------------------------------------------
# BEGIN computemcp-testable-functions: ensure_safe_dir
ensure_safe_dir() {
    local PATH_VALUE="$1" MODE="${2:-700}"
    python3 - "$PATH_VALUE" "$MODE" <<'PYSAFE'
import os
import sys

path, mode = sys.argv[1], int(sys.argv[2], 8)
if (
    not path
    or len(path) > 1024
    or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in path)
    or not path.startswith("/")
    or path.endswith("/")
    or "//" in path
    or not __import__("re").match(r"^/[A-Za-z0-9._/@+=-]*$", path)
):
    raise SystemExit("invalid path: %s" % path)
parts = path.split("/")[1:]
if any(part in ("", ".", "..") for part in parts):
    raise SystemExit("invalid path: %s" % path)
current = "/"
for part in parts:
    current = os.path.join(current, part)
    if os.path.islink(current):
        raise SystemExit("refusing symlink in path: %s" % current)
    try:
        os.mkdir(current, mode)
    except FileExistsError:
        if os.path.islink(current) or not os.path.isdir(current):
            raise SystemExit("path component is not a directory: %s" % current)
os.chmod(path, mode)
PYSAFE
}
# END computemcp-testable-functions: ensure_safe_dir

# ---------------------------------------------------------------------------
# Protected Dropbear host identity (outside every writable sandbox)
# ---------------------------------------------------------------------------
# The SSH host key is operator-only identity: it must never live in the
# template or any writable sandbox copied from it.  The image build generates
# a fresh key inside the staging sandbox, immediately moves it into a 0700/0600
# operator-only identity directory, and removes it from the sandbox tree.  At
# runtime the identity directory is bound read-only at /computemcp-identity.
host_identity_dir() {
    if [ "$V2_ENV" = 1 ]; then
        printf '%s/identity' "$IMAGE_DIR"
    else
        printf '%s/identity' "$(dirname -- "$SANDBOX")"
    fi
}

host_key_runtime_path() {
    printf '/computemcp-identity/dropbear_ed25519_host_key'
}

protect_host_key_from_sandbox() {
    local TREE="$1" IDENTITY_DIR="$2"
    ensure_safe_dir "$IDENTITY_DIR" 700 || return 2
    python3 - "$TREE" "$IDENTITY_DIR" "${WRITABLE_SANDBOX:-}" <<'PYK'
import os
import stat
import sys
import tempfile

tree, identity_dir, writable = sys.argv[1:4]
key_rel = "etc/dropbear/dropbear_ed25519_host_key"
src = os.path.join(tree, key_rel)
dst = os.path.join(identity_dir, "dropbear_ed25519_host_key")


def fail(message):
    raise SystemExit(message)


def inside(child, parent):
    if not parent:
        return False
    child = os.path.realpath(child)
    parent = os.path.realpath(parent)
    try:
        return os.path.commonpath([child, parent]) == parent
    except ValueError:
        return False


def check_key(path, label):
    try:
        st = os.lstat(path)
    except OSError:
        return None
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode) or st.st_size <= 0:
        fail("%s is not a regular non-empty key file: %s" % (label, path))
    if st.st_uid != os.getuid():
        fail("%s is not owned by the operator account: %s" % (label, path))
    return st


if os.path.islink(identity_dir) or not os.path.isdir(identity_dir):
    fail("protected host identity directory is invalid: %s" % identity_dir)
if inside(identity_dir, tree) or inside(identity_dir, writable):
    fail("protected host identity directory overlaps a writable layer: %s" % identity_dir)

existing = check_key(dst, "protected host key")
if existing is not None:
    if stat.S_IMODE(existing.st_mode) & 0o077:
        fail("protected host key has unsafe permissions (expected 0600): %s" % dst)

from_sandbox = check_key(src, "sandbox host key")
if from_sandbox is not None:
    if existing is None:
        with open(src, "rb") as handle:
            data = handle.read()
        if not data:
            fail("sandbox host key is empty: %s" % src)
        fd, tmp = tempfile.mkstemp(prefix=".hostkey-", dir=identity_dir)
        try:
            with os.fdopen(fd, "wb") as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            os.chmod(tmp, 0o600)
            os.replace(tmp, dst)
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)
        try:
            dfd = os.open(identity_dir, os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        except OSError:
            pass
    # The sandbox tree must never retain the key (template or writable copy).
    os.unlink(src)
    try:
        os.chmod(os.path.dirname(src), 0o755)
    except OSError:
        pass
elif existing is None:
    fail("missing Dropbear host key after build (neither sandbox nor protected identity has one)")

os.chmod(identity_dir, 0o700)
os.chmod(dst, 0o600)
final = check_key(dst, "protected host key")
if final is None:
    fail("protected host key disappeared: %s" % dst)
if stat.S_IMODE(final.st_mode) & 0o077:
    fail("protected host key permissions are too broad: %s" % dst)
PYK
}

verify_protected_host_key() {
    local IDENTITY_DIR="${1:-}"
    [ -n "$IDENTITY_DIR" ] || IDENTITY_DIR="$(host_identity_dir)"
    python3 - "$IDENTITY_DIR" "${WRITABLE_SANDBOX:-}" "${SANDBOX:-}" <<'PYK'
import os
import stat
import sys

identity_dir, writable, sandbox = sys.argv[1:4]
key = os.path.join(identity_dir, "dropbear_ed25519_host_key")


def fail(message):
    raise SystemExit(message)


def inside(child, parent):
    if not parent:
        return False
    try:
        return os.path.commonpath(
            [os.path.realpath(child), os.path.realpath(parent)]
        ) == os.path.realpath(parent)
    except ValueError:
        return False


for label, path, expected in (
    ("protected host identity directory", identity_dir, 0o700),
):
    try:
        st = os.lstat(path)
    except OSError:
        fail("%s missing: %s" % (label, path))
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        fail("%s is not a real directory: %s" % (label, path))
    if st.st_uid != os.getuid():
        fail("%s is not owned by the operator account: %s" % (label, path))
    if stat.S_IMODE(st.st_mode) != expected:
        fail("%s must have mode 0700: %s" % (label, path))
for parent in (writable, sandbox):
    if inside(identity_dir, parent):
        fail("protected host identity overlaps a writable layer: %s" % identity_dir)
try:
    st = os.lstat(key)
except OSError:
    fail("protected Dropbear host key missing: %s" % key)
if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode) or st.st_size <= 0:
    fail("protected Dropbear host key is not a regular non-empty file: %s" % key)
if st.st_uid != os.getuid():
    fail("protected Dropbear host key is not owned by the operator account: %s" % key)
if stat.S_IMODE(st.st_mode) != 0o600:
    fail("protected Dropbear host key must have mode 0600: %s" % key)
PYK
}

verify_no_writable_host_key() {
    local TREE="$1"
    python3 - "$TREE" <<'PYK'
import os
import stat
import sys

tree = sys.argv[1]
path = os.path.join(tree, "etc/dropbear/dropbear_ed25519_host_key")


def fail(message):
    raise SystemExit(message)


if os.path.islink(os.path.join(tree, "etc")) or os.path.islink(
    os.path.join(tree, "etc/dropbear")
):
    fail("refusing symlink in sandbox dropbear directory: %s" % tree)
if os.path.lexists(path):
    fail(
        "writable sandbox contains a Dropbear host key (%s); protected operator "
        "identity must stay outside writable layers" % path
    )
PYK
}

v2_verify_source_regular() {
    python3 - "$1" "$2" <<'PYSRC'
import os
import stat
import sys

path, label = sys.argv[1], sys.argv[2]
sentence = label[:1].upper() + label[1:]
try:
    st = os.lstat(path)
except OSError:
    raise SystemExit("%s missing/unreadable: %s" % (label, path))
if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode) or st.st_size <= 0:
    raise SystemExit("%s must be a regular non-symlink file: %s" % (label, path))
if st.st_mode & (stat.S_ISUID | stat.S_ISGID):
    raise SystemExit("%s has unsafe setuid/setgid mode bits: %s" % (sentence, path))
if st.st_mode & 0o022:
    raise SystemExit(
        "%s has unsafe group/other write mode bits: %s" % (sentence, path)
    )
if not os.access(path, os.R_OK):
    raise SystemExit("%s is not readable: %s" % (label, path))
PYSRC
}

file_sha256_hex() {
    local FILE="$1"
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum -- "$FILE" | awk '{print $1}'
    else
        python3 - "$FILE" <<'PYHASH'
import hashlib
import sys

digest = hashlib.sha256()
with open(sys.argv[1], "rb") as handle:
    while True:
        chunk = handle.read(65536)
        if not chunk:
            break
        digest.update(chunk)
print(digest.hexdigest())
PYHASH
    fi
}

v2_write_derived_manifest() {
    local DEST="$1" GEN="$2" SIF_DIGEST="$3" KIND="$4" STAMP="$5"
    v2_write_manifest "$DEST" "$GEN" "$KIND" "$STAMP" "$SIF_DIGEST"
}

v2_write_manifest() {
    local DEST="$1" GEN="${2:-${IMAGE_DIR##*/}}"
    local DERIVED_KIND="${3:-}" DERIVED_STAMP="${4:-}" DERIVED_DIGEST="${5:-}"
    python3 - "$DEST" "$GEN" "$SYSTEM" "$QUEUE" "$ENVIRONMENT" "$DEPLOYMENT_ID" \
        "$IMAGE_DIR" "$RECIPE_BUILD_REVISION" "$ROOT_MODE" "$SSH_USER" \
        "$RUNTIME" "$IMAGE" "$GPU_VENDORS" "$BUILD_LOCATION" "$ARCHITECTURE" \
        "$CLEAN_IMAGE" "$IMAGE_DIGEST" "$CLEAN_SOURCE" \
        "$DERIVED_SOURCE_REVISION" "$DERIVED_KIND" "$DERIVED_STAMP" \
        "$DERIVED_DIGEST" <<'PYMANIFEST'
import json
import os
import re
import sys

(
    dest,
    generation,
    target,
    queue,
    environment,
    deployment_id,
    image_dir,
    revision,
    root_mode,
    container_user,
    runtime,
    image,
    gpu_vendors,
    build_location,
    architecture,
    clean_image,
    image_digest,
    clean_source,
    derived_source_revision,
    derived_kind,
    derived_stamp,
    derived_digest,
) = sys.argv[1:23]
build_revision = os.environ.get("COMPUTEMCP_BUILD_REVISION", "")
build_setup_digest = os.environ.get("COMPUTEMCP_BUILD_SETUP_DIGEST", "")
build_helper_revision = os.environ.get("COMPUTEMCP_BUILD_HELPER_REVISION", "")
new_fields = (build_revision, build_setup_digest, build_helper_revision)
if not all(new_fields):
    raise SystemExit(
        "build manifest v2 requires COMPUTEMCP_BUILD_REVISION, "
        "COMPUTEMCP_BUILD_SETUP_DIGEST and COMPUTEMCP_BUILD_HELPER_REVISION"
    )
if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", build_revision):
    raise SystemExit("invalid COMPUTEMCP_BUILD_REVISION")
for label, value in (
    ("COMPUTEMCP_BUILD_SETUP_DIGEST", build_setup_digest),
    ("COMPUTEMCP_BUILD_HELPER_REVISION", build_helper_revision),
):
    if not re.fullmatch(r"sha256:[0-9a-f]{8,128}", value):
        raise SystemExit("invalid %s" % label)


def source_identity():
    if root_mode == "clean":
        if clean_source == "derived":
            return {
                "kind": "derived-sandbox",
                "ref": derived_source_revision,
                "digest": None,
                "verified": False,
            }
        ref = clean_image or ""
        digest = image_digest or None
        verified = bool(digest and re.fullmatch(r"sha256:[0-9a-f]{64}", digest))
        return {
            "kind": "clean-sif",
            "ref": ref,
            "digest": digest if verified else None,
            "verified": verified,
        }
    ref = image or ""
    match = re.search(r"@sha256:([0-9a-f]{64})\Z", ref)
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


payload = {
    "format_version": 2,
    "target": target,
    "queue": queue,
    "environment": environment,
    "deployment_id": deployment_id,
    "generation": generation,
    "recipe_build_revision": revision,
    "root_mode": root_mode,
    "container_user": container_user,
    "runtime": runtime,
    "image": image if root_mode == "fakeroot" else "",
    "gpus": [value for value in gpu_vendors.split(",") if value],
    "build_location": (
        build_location if root_mode == "fakeroot" else "login"
    ),
    "architecture": architecture,
    "clean_image": clean_image if root_mode == "clean" else "",
    "image_digest": image_digest if root_mode == "clean" else "",
}
if root_mode == "clean" and clean_source == "derived":
    if not re.fullmatch(r"sha256:[0-9a-f]{8,128}", derived_source_revision):
        raise SystemExit("invalid derived source revision")
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", derived_digest):
        raise SystemExit("invalid derived clean SIF digest")
    source_generation = derived_source_revision.split(":", 1)[1]
    if derived_kind not in ("shared-sandbox", "template"):
        raise SystemExit("invalid derived source kind")
    if derived_kind == "shared-sandbox":
        if not re.fullmatch(r"[0-9a-f]{32}", derived_stamp):
            raise SystemExit("invalid derived source stamp")
    elif derived_stamp != "template":
        raise SystemExit("invalid derived source stamp")
    payload.update(
        {
            "clean_source": "derived",
            "derived_source_revision": derived_source_revision,
            "derived_source": {
                "kind": derived_kind,
                "generation": source_generation,
                "stamp": derived_stamp,
            },
            "sif_digest": derived_digest,
        }
    )
elif root_mode == "clean" and clean_source not in ("", "operator"):
    raise SystemExit("invalid clean source")
identity = source_identity()
payload.update(
    {
        "build_manifest_version": 2,
        "source_identity": identity,
        "source_identity_verified": bool(identity["verified"]),
        "build_setup_digest": build_setup_digest,
        "build_helper_revision": build_helper_revision,
        "build_revision": build_revision,
    }
)
if os.path.lexists(dest):
    raise SystemExit("refusing to overwrite existing deployment manifest: %s" % dest)
tmp = "%s.tmp.%d" % (dest, os.getpid())
data = (
    json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True
    )
    + "\n"
).encode("utf-8")
fd = os.open(
    tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600
)
try:
    os.write(fd, data)
    os.fsync(fd)
finally:
    os.close(fd)
os.chmod(tmp, 0o444)
os.replace(tmp, dest)
try:
    dfd = os.open(os.path.dirname(dest) or ".", os.O_RDONLY)
    try:
        os.fsync(dfd)
    finally:
        os.close(dfd)
except OSError:
    pass
PYMANIFEST
}

v2_verify_manifest() {
    local MANIFEST_PATH="${1:-$IMAGE_DIR/manifest.json}"
    local VERIFY_IMAGE_DIR="${2:-$IMAGE_DIR}"
    local VERIFY_ROOT_MODE="${3:-$ROOT_MODE}"
    local VERIFY_REVISION="${4:-$RECIPE_BUILD_REVISION}"
    local VERIFY_CLEAN_SOURCE="${5-$CLEAN_SOURCE}"
    local VERIFY_DERIVED_REVISION="${6-$DERIVED_SOURCE_REVISION}"
    python3 - "$MANIFEST_PATH" "$SYSTEM" "$QUEUE" "$ENVIRONMENT" \
        "$DEPLOYMENT_ID" "$VERIFY_IMAGE_DIR" "$VERIFY_REVISION" \
        "$VERIFY_ROOT_MODE" "$SSH_USER" "$RUNTIME" "$IMAGE" "$GPU_VENDORS" \
        "$BUILD_LOCATION" "$ARCHITECTURE" "$CLEAN_IMAGE" "$IMAGE_DIGEST" \
        "$VERIFY_CLEAN_SOURCE" "$VERIFY_DERIVED_REVISION" <<'PYVERIFY'
import hashlib
import json
import os
import re
import stat
import sys

(
    path,
    target,
    queue,
    environment,
    deployment_id,
    image_dir,
    revision,
    root_mode,
    container_user,
    runtime,
    image,
    gpu_vendors,
    build_location,
    architecture,
    clean_image,
    image_digest,
    clean_source,
    derived_source_revision,
) = sys.argv[1:19]
build_revision = os.environ.get("COMPUTEMCP_BUILD_REVISION", "")
build_setup_digest = os.environ.get("COMPUTEMCP_BUILD_SETUP_DIGEST", "")
build_helper_revision = os.environ.get("COMPUTEMCP_BUILD_HELPER_REVISION", "")
new_fields = (build_revision, build_setup_digest, build_helper_revision)
if not all(new_fields):
    raise SystemExit(
        "build manifest v2 requires COMPUTEMCP_BUILD_REVISION, "
        "COMPUTEMCP_BUILD_SETUP_DIGEST and COMPUTEMCP_BUILD_HELPER_REVISION"
    )
if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", build_revision):
    raise SystemExit("invalid COMPUTEMCP_BUILD_REVISION")
for label, value in (
    ("COMPUTEMCP_BUILD_SETUP_DIGEST", build_setup_digest),
    ("COMPUTEMCP_BUILD_HELPER_REVISION", build_helper_revision),
):
    if not re.fullmatch(r"sha256:[0-9a-f]{8,128}", value):
        raise SystemExit("invalid %s" % label)
if root_mode == "clean":
    if clean_source not in ("", "operator", "derived"):
        raise SystemExit("invalid clean source")
    if not clean_source:
        if clean_image or image_digest:
            clean_source = "operator"
        elif derived_source_revision:
            clean_source = "derived"
    if clean_source == "operator" and derived_source_revision:
        raise SystemExit("deployment manifest mismatch for derived_source_revision")
    if clean_source == "derived":
        if not re.fullmatch(r"sha256:[0-9a-f]{8,128}", derived_source_revision):
            raise SystemExit("invalid derived source revision")
        if clean_image or image_digest:
            raise SystemExit("deployment manifest mismatch for clean_image")
else:
    clean_source = ""
    derived_source_revision = ""
if os.path.islink(path):
    raise SystemExit("deployment manifest is a symlink: %s" % path)
try:
    st = os.lstat(path)
except OSError:
    raise SystemExit("deployment manifest missing: %s" % path)
if not stat.S_ISREG(st.st_mode) or st.st_size <= 0 or st.st_size > 131072:
    raise SystemExit("deployment manifest invalid: %s" % path)
try:
    with open(path, "rb") as handle:
        raw = handle.read(131073)
    manifest = json.loads(raw.decode("utf-8"))
except Exception:
    raise SystemExit("deployment manifest unreadable: %s" % path)
if not isinstance(manifest, dict):
    raise SystemExit("deployment manifest is not an object")
generation = image_dir.rsplit("/", 1)[-1]
if revision.split(":", 1)[-1] != generation:
    raise SystemExit("deployment manifest generation does not match recipe revision")
expected = {
    "format_version": 2,
    "target": target,
    "queue": queue,
    "environment": environment,
    "deployment_id": deployment_id,
    "generation": generation,
    "recipe_build_revision": revision,
    "root_mode": root_mode,
    "container_user": container_user,
    "runtime": runtime,
    "image": image if root_mode == "fakeroot" else "",
    "gpus": [value for value in gpu_vendors.split(",") if value],
    "build_location": (
        build_location if root_mode == "fakeroot" else "login"
    ),
    "architecture": architecture,
    "clean_image": clean_image if root_mode == "clean" else "",
    "image_digest": image_digest if root_mode == "clean" else "",
}


def source_identity():
    if root_mode == "clean":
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
            digest and re.fullmatch(r"sha256:[0-9a-f]{64}", digest)
        )
        return {
            "kind": "clean-sif",
            "ref": ref,
            "digest": digest if verified else None,
            "verified": verified,
        }
    ref = image or ""
    match = re.search(r"@sha256:([0-9a-f]{64})\Z", ref)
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


identity = source_identity()
expected.update(
    {
        "build_manifest_version": 2,
        "source_identity": identity,
        "source_identity_verified": bool(identity["verified"]),
        "build_setup_digest": build_setup_digest,
        "build_helper_revision": build_helper_revision,
        "build_revision": build_revision,
    }
)
if root_mode == "clean" and clean_source == "derived":
    source_generation = derived_source_revision.split(":", 1)[1]
    expected["clean_source"] = "derived"
    expected["derived_source_revision"] = derived_source_revision
# Verify source-generation fakeroot templates without an image reference in
# clean derivation settings: the recipe revision already binds the image,
# build-location and build-setup stage.  Clean settings always carry the login
# build-location/digest, so accept the source generation's compute stage when
# its setup digest matches the emitted compute hooks.
relaxed_fakeroot_image = root_mode == "fakeroot" and not image
if relaxed_fakeroot_image:
    for key in (
        "image",
        "source_identity",
        "source_identity_verified",
        "build_location",
        "build_setup_digest",
    ):
        expected.pop(key, None)
for key, value in expected.items():
    if manifest.get(key) != value:
        raise SystemExit("deployment manifest mismatch for %s" % key)
if relaxed_fakeroot_image:
    sid = manifest.get("source_identity")
    if not isinstance(sid, dict) or sid.get("kind") not in (
        "oci-digest",
        "mutable-tag",
    ):
        raise SystemExit("deployment manifest mismatch for source_identity")
    if manifest.get("source_identity_verified") != bool(sid.get("verified")):
        raise SystemExit(
            "deployment manifest mismatch for source_identity_verified"
        )
    manifest_location = manifest.get("build_location")
    manifest_setup_digest = manifest.get("build_setup_digest")
    if manifest_location not in ("login", "compute"):
        raise SystemExit("deployment manifest mismatch for build_location")
    if not isinstance(manifest_setup_digest, str) or not re.fullmatch(
        r"sha256:[0-9a-f]{8,128}", manifest_setup_digest
    ):
        raise SystemExit("deployment manifest mismatch for build_setup_digest")
    allowed_stages = {(build_location, build_setup_digest)}
    compute_hooks = [
        line
        for line in os.environ.get(
            "COMPUTEMCP_COMPUTE_PROVISION_ENV", ""
        ).split("\n")
        if line
    ]
    compute_canonical = json.dumps(
        {"stage": "compute", "hooks": compute_hooks},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    ).encode("utf-8")
    compute_digest = (
        "sha256:" + hashlib.sha256(compute_canonical).hexdigest()
    )
    allowed_stages.add(("compute", compute_digest))
    if (manifest_location, manifest_setup_digest) not in allowed_stages:
        raise SystemExit("deployment manifest mismatch for build_location")
if root_mode == "clean" and clean_source == "derived":
    sif_digest = manifest.get("sif_digest")
    if not isinstance(sif_digest, str) or not re.fullmatch(
        r"sha256:[0-9a-f]{64}", sif_digest
    ):
        raise SystemExit("deployment manifest mismatch for sif_digest")
    derived_source = manifest.get("derived_source")
    if (
        not isinstance(derived_source, dict)
        or set(derived_source) != {"kind", "generation", "stamp"}
    ):
        raise SystemExit("deployment manifest mismatch for derived_source")
    if derived_source.get("generation") != source_generation:
        raise SystemExit("deployment manifest mismatch for derived_source")
    kind = derived_source.get("kind")
    if kind == "shared-sandbox":
        stamp = derived_source.get("stamp")
        if not isinstance(stamp, str) or not re.fullmatch(r"[0-9a-f]{32}", stamp):
            raise SystemExit("deployment manifest mismatch for derived_source")
    elif kind == "template":
        if derived_source.get("stamp") != "template":
            raise SystemExit("deployment manifest mismatch for derived_source")
    else:
        raise SystemExit("deployment manifest mismatch for derived_source")
elif root_mode == "clean":
    if "clean_source" in manifest and manifest.get("clean_source") != "operator":
        raise SystemExit("deployment manifest mismatch for clean_source")
PYVERIFY
}

v2_lock_generation() {
    ensure_safe_dir "$ENVIRONMENT_DIR" 700 || exit 2
    ensure_safe_dir "$ENVIRONMENT_DIR/images" 700 || exit 2
    local GENERATION="${IMAGE_DIR##*/}"
    exec 5>"$ENVIRONMENT_DIR/images/.generation-$GENERATION.lock"
    if ! flock -w "$LOCK_WAIT_SECONDS" 5; then
        echo "Deployment generation $IMAGE_DIR is busy; retry later." >&2
        exit 75
    fi
}

# Shared-storage reader/writer marker backstop next to the writable sandbox.
# The gateway admission check is authoritative; this marker stops a direct
# helper or a raced submission on a shared filesystem from crossing a writer
# and a reader.  writer-acquire creates <sandbox>.writer with O_CREAT|O_EXCL
# and then scans <sandbox>.readers; reader-acquire creates its own marker and
# then checks <sandbox>.writer.  If both run concurrently at least one scan
# observes the other's already-created entry, so both can never proceed.
# Conflicts fail fast with exit 75.  Stale writer markers are never pruned
# automatically; a stale reader marker is pruned by a writer only when the
# owning job's state directory carries a regular non-symlink terminal.json.
# The jobs directory is derived from this job's per-job COMPUTEMCP_STATE_DIR
# (<storage>/<system>/state/jobs/<job_id>) when it has the canonical managed
# layout, with <COMPUTEMCP_STORAGE_ROOT>/<COMPUTEMCP_SYSTEM>/state/jobs as the
# fallback: <jobs>/<reader_job_id>/terminal.json is the exact path written by
# the job shell cleanup/stop and mirrored by the gateway JobStore and OBSERVE.
v2_sandbox_marker() {
    local SUBCOMMAND="${1:-}"
    case "$SUBCOMMAND" in
        writer-acquire|writer-release|reader-acquire|reader-release) ;;
        *)
            echo "Usage: bash $0 sandbox-marker [writer-acquire|writer-release|reader-acquire|reader-release]" >&2
            exit 2
            ;;
    esac
    [ -n "${WRITABLE_SANDBOX:-}" ] || {
        echo 'COMPUTEMCP_WRITABLE_SANDBOX_DIR is required for sandbox-marker.' >&2
        exit 2
    }
    python3 - "$SUBCOMMAND" "$WRITABLE_SANDBOX" "$JOB_ID" "$STORAGE_ROOT" \
        "$SYSTEM" "$$" "$STATE" <<'PYMARKER'
import json
import os
import re
import stat
import sys
import time

(
    subcommand,
    sandbox,
    job_id,
    storage_root,
    system,
    owner_pid,
    state_dir,
) = sys.argv[1:8]
host = os.uname().nodename
JOB_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
PATH_RE = re.compile(r"^/[A-Za-z0-9._/@+=-]*\Z")
# Gateway-mirrored terminal records can be much larger than the shell marker:
# scheduler evidence is bounded at 2048 characters, records may carry
# scheduler id lists, and the mirror is pretty-printed JSON.
TERMINAL_EVIDENCE_MAX_BYTES = 65536
BUSY = "Prepared sandbox %s is busy: readers are active or a writer marker is present."


def die(message, code=75):
    sys.stderr.write(message + "\n")
    raise SystemExit(code)


def validate_sandbox_path(path):
    if (
        not path
        or len(path) > 1024
        or not path.startswith("/")
        or path.endswith("/")
        or "//" in path
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in path)
        or not PATH_RE.fullmatch(path)
    ):
        die("invalid writable sandbox marker path")
    parts = path.split("/")[1:]
    if any(part in ("", ".", "..") for part in parts):
        die("invalid writable sandbox marker path")


def ensure_parent_dir(path):
    current = "/"
    for part in path.split("/")[1:-1]:
        current = os.path.join(current, part)
        try:
            st = os.lstat(current)
        except FileNotFoundError:
            try:
                os.mkdir(current, 0o700)
            except OSError as exc:
                die("cannot create writable sandbox parent directory %s: %s" % (current, exc))
            continue
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
            die("refusing unsafe writable sandbox path component: %s" % current)
    try:
        os.chmod(current, 0o700)
    except OSError:
        pass


def validate_sandbox_dir(path):
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return
    except OSError as exc:
        die("cannot inspect writable sandbox %s: %s" % (path, exc))
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        die("invalid writable sandbox path: %s" % path)


def marker_content():
    return "job_id=%s\npid=%s\nhost=%s\nat=%d\n" % (
        job_id,
        owner_pid,
        host,
        int(time.time()),
    )


def write_marker(path, content):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    try:
        os.fchmod(fd, 0o600)
        os.write(fd, content.encode("utf-8"))
        os.fsync(fd)
    finally:
        os.close(fd)


def read_marker_fields(path):
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except OSError:
        return None
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or st.st_size > 4096:
            return None
        raw = os.read(fd, 4097).decode("utf-8", "replace")
    except OSError:
        return None
    finally:
        os.close(fd)
    fields = {}
    for line in raw.splitlines():
        if "=" in line:
            key, value = line.split("=", 1)
            fields[key] = value
    return fields


def terminal_evidence_valid(path, name):
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    except OSError:
        return False
    try:
        st = os.fstat(fd)
        if (
            not stat.S_ISREG(st.st_mode)
            or st.st_size <= 0
            or st.st_size > TERMINAL_EVIDENCE_MAX_BYTES
        ):
            return False
        raw = os.read(fd, TERMINAL_EVIDENCE_MAX_BYTES + 1)
    except OSError:
        return False
    finally:
        os.close(fd)
    if not raw or len(raw) > TERMINAL_EVIDENCE_MAX_BYTES:
        return False
    try:
        doc = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        return False
    return (
        isinstance(doc, dict)
        and doc.get("job_id") == name
        and (doc.get("terminal") is True or doc.get("state") == "terminal")
    )


def prune_stale_readers(readers_dir):
    try:
        st = os.lstat(readers_dir)
    except FileNotFoundError:
        return
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        die("refusing unsafe reader marker directory: %s" % readers_dir)
    try:
        names = os.listdir(readers_dir)
    except OSError as exc:
        die("cannot list reader marker directory %s: %s" % (readers_dir, exc))
    jobs_dir = None
    if (
        isinstance(state_dir, str)
        and state_dir.startswith("/")
        and "//" not in state_dir
        and not state_dir.endswith("/")
    ):
        parts = state_dir.split("/")
        if (
            len(parts) >= 5
            and parts[-2] == "jobs"
            and parts[-3] == "state"
            and all(parts[1:])
        ):
            jobs_dir = "/".join(parts[:-1])
    if jobs_dir is None:
        jobs_dir = os.path.join(storage_root, system, "state", "jobs")
    for name in names:
        # direct-<pid>-<host> markers have no owning job state directory and
        # are never auto-pruned; unknown jobs are treated as live.
        if name.startswith("direct-") or not JOB_ID_RE.fullmatch(name):
            continue
        marker = os.path.join(readers_dir, name)
        try:
            marker_st = os.lstat(marker)
        except OSError:
            continue
        if stat.S_ISLNK(marker_st.st_mode) or not stat.S_ISREG(marker_st.st_mode):
            continue
        job_state = os.path.join(jobs_dir, name)
        try:
            state_st = os.lstat(job_state)
        except OSError:
            continue
        if stat.S_ISLNK(state_st.st_mode) or not stat.S_ISDIR(state_st.st_mode):
            continue
        if terminal_evidence_valid(os.path.join(job_state, "terminal.json"), name):
            try:
                os.unlink(marker)
            except OSError:
                pass


validate_sandbox_path(sandbox)
if job_id == "default" and subcommand in ("reader-acquire", "reader-release"):
    die(
        "prepared_sandbox requires a managed job identity; "
        "direct reader markers are not supported.",
        2,
    )
writer_path = sandbox + ".writer"
readers_dir = sandbox + ".readers"

if subcommand == "writer-acquire":
    ensure_parent_dir(sandbox)
    validate_sandbox_dir(sandbox)
    prune_stale_readers(readers_dir)
    try:
        write_marker(writer_path, marker_content())
    except FileExistsError:
        die(BUSY % sandbox)
    except OSError as exc:
        die("cannot create writer marker %s: %s" % (writer_path, exc))
    try:
        readers_exist = os.path.lexists(readers_dir)
    except OSError:
        readers_exist = True
    if readers_exist:
        try:
            readers_st = os.lstat(readers_dir)
        except OSError:
            readers_st = None
        active = True
        if readers_st is not None and stat.S_ISDIR(readers_st.st_mode) and not stat.S_ISLNK(readers_st.st_mode):
            try:
                active = bool(os.listdir(readers_dir))
            except OSError:
                active = True
        if active:
            try:
                os.unlink(writer_path)
            except OSError:
                pass
            die(BUSY % sandbox)
    raise SystemExit(0)

if subcommand == "writer-release":
    try:
        st = os.lstat(writer_path)
    except FileNotFoundError:
        raise SystemExit(0)
    except OSError:
        raise SystemExit(0)
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
        raise SystemExit(0)
    fields = read_marker_fields(writer_path)
    if fields is None:
        raise SystemExit(0)
    # Each helper invocation is a separate process, so the recorded pid is
    # diagnostic; ownership is matched by job id and host.
    if fields.get("job_id") == job_id and fields.get("host") == host:
        try:
            os.unlink(writer_path)
        except OSError:
            pass
    raise SystemExit(0)

if subcommand == "reader-acquire":
    try:
        sandbox_st = os.lstat(sandbox)
    except FileNotFoundError:
        die("Missing writable sandbox; prepare it with a writer job first.", 1)
    except OSError as exc:
        die("cannot inspect writable sandbox %s: %s" % (sandbox, exc), 1)
    if stat.S_ISLNK(sandbox_st.st_mode) or not stat.S_ISDIR(sandbox_st.st_mode):
        die("invalid writable sandbox path: %s" % sandbox, 1)
    try:
        readers_st = os.lstat(readers_dir)
    except FileNotFoundError:
        try:
            os.mkdir(readers_dir, 0o700)
        except FileExistsError:
            pass
        except OSError as exc:
            die("cannot create reader marker directory %s: %s" % (readers_dir, exc))
        try:
            readers_st = os.lstat(readers_dir)
        except OSError as exc:
            die("cannot inspect reader marker directory %s: %s" % (readers_dir, exc))
    except OSError as exc:
        die("cannot inspect reader marker directory %s: %s" % (readers_dir, exc))
    if stat.S_ISLNK(readers_st.st_mode) or not stat.S_ISDIR(readers_st.st_mode):
        die("refusing unsafe reader marker directory: %s" % readers_dir)
    try:
        os.chmod(readers_dir, 0o700)
    except OSError:
        pass
    name = job_id
    if not name or "/" in name or name in (".", "..") or any(ord(ch) < 0x20 for ch in name):
        die("invalid reader marker name")
    marker = os.path.join(readers_dir, name)
    try:
        write_marker(marker, marker_content())
    except FileExistsError:
        die("Prepared sandbox reader marker %s already exists." % marker)
    except OSError as exc:
        die("cannot create reader marker %s: %s" % (marker, exc))
    if os.path.lexists(writer_path):
        try:
            os.unlink(marker)
        except OSError:
            pass
        die("Prepared sandbox %s is being written; refusing a reader." % sandbox)
    raise SystemExit(0)

# reader-release
name = job_id
if name and "/" not in name and name not in (".", ".."):
    marker = os.path.join(readers_dir, name)
    try:
        st = os.lstat(marker)
    except OSError:
        st = None
    if st is not None and stat.S_ISREG(st.st_mode) and not stat.S_ISLNK(st.st_mode):
        try:
            os.unlink(marker)
        except OSError:
            pass
try:
    os.rmdir(readers_dir)
except OSError:
    pass
PYMARKER
}

# Persist this job's terminal evidence as $COMPUTEMCP_STATE_DIR/terminal.json
# so stale reader markers can be pruned even when the gateway cannot see the
# shared storage.  Atomic 0600 temp + rename, refusing symlinks; skipped for
# the default direct-helper job id.  The file name matches the gateway
# JobStore mirror and the ops helper OBSERVE writer.
v2_write_terminal_evidence() {
    local SOURCE="${1:-computemcp-container:stop}"
    [ "${JOB_ID:-default}" != default ] || return 0
    [ "${RUNTIME:-apptainer}" = apptainer ] || return 0
    [ "${ROOT_MODE:-fakeroot}" != clean ] || return 0
    [ -n "${STATE:-}" ] || return 0
    python3 - "$STATE" "$JOB_ID" "$SOURCE" <<'PYTERMINAL'
import json
import os
import stat
import sys
import time

state_dir, job_id, source = sys.argv[1:4]
try:
    st = os.lstat(state_dir)
except OSError:
    raise SystemExit(0)
if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
    raise SystemExit(1)
target = os.path.join(state_dir, "terminal.json")
try:
    target_st = os.lstat(target)
except FileNotFoundError:
    target_st = None
except OSError as exc:
    sys.stderr.write("cannot inspect terminal marker: %s\n" % exc)
    raise SystemExit(1)
if target_st is not None and (
    stat.S_ISLNK(target_st.st_mode) or not stat.S_ISREG(target_st.st_mode)
):
    sys.stderr.write("refusing non-regular terminal marker: %s\n" % target)
    raise SystemExit(1)
document = {
    "job_id": job_id,
    "terminal": True,
    "state": "terminal",
    "source": source,
    "written_at": int(time.time()),
}
data = (
    json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n"
).encode("utf-8")
tmp = os.path.join(state_dir, ".terminal.json.tmp-%d" % os.getpid())
try:
    os.unlink(tmp)
except OSError:
    pass
fd = os.open(
    tmp,
    os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW,
    0o600,
)
try:
    try:
        os.fchmod(fd, 0o600)
        written = 0
        while written < len(data):
            n = os.write(fd, data[written:])
            if n <= 0:
                raise OSError("short write")
            written += n
        if written != len(data):
            raise OSError("short write")
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, target)
finally:
    try:
        os.unlink(tmp)
    except OSError:
        pass
try:
    dfd = os.open(state_dir, os.O_RDONLY)
    try:
        os.fsync(dfd)
    finally:
        os.close(dfd)
except OSError:
    pass
PYTERMINAL
}

v2_lock_writable() {
    if [ "${COMPUTEMCP_WRITABLE_LOCK_HELD:-}" = 1 ]; then
        return 0
    fi
    if [ "${COMPUTEMCP_SANDBOX_MARKER_HELD:-0}" != 1 ]; then
        v2_sandbox_marker writer-acquire
        COMPUTEMCP_SANDBOX_MARKER_HELD=1
        export COMPUTEMCP_SANDBOX_MARKER_HELD
        V2_WRITER_MARKER_ACQUIRED=1
        trap 'v2_sandbox_marker writer-release || true; unset COMPUTEMCP_SANDBOX_MARKER_HELD' EXIT
    fi
    local PARENT="${WRITABLE_SANDBOX%/*}"
    ensure_safe_dir "$PARENT" 700 || exit 2
    exec 6>"$WRITABLE_SANDBOX.lock"
    if ! flock -w "$LOCK_WAIT_SECONDS" 6; then
        echo "Writable sandbox $WRITABLE_SANDBOX is busy; retry later." >&2
        exit 75
    fi
}

v2_lock_writable_start() {
    if [ "${COMPUTEMCP_SANDBOX_MARKER_HELD:-0}" != 1 ]; then
        v2_sandbox_marker writer-acquire
        COMPUTEMCP_SANDBOX_MARKER_HELD=1
        export COMPUTEMCP_SANDBOX_MARKER_HELD
        V2_WRITER_MARKER_ACQUIRED=1
        trap 'v2_sandbox_marker writer-release || true; unset COMPUTEMCP_SANDBOX_MARKER_HELD' EXIT
    fi
    local PARENT="${WRITABLE_SANDBOX%/*}"
    ensure_safe_dir "$PARENT" 700 || exit 2
    exec 6>"$WRITABLE_SANDBOX.lock"
    if ! flock -n 6; then
        echo "Writable sandbox $WRITABLE_SANDBOX is already in use." >&2
        exit 75
    fi
}

# Direct starts have no outer job process that keeps the writable-sandbox lock
# alive.  Spawn a detached holder that inherits fd 6 (the open file description
# carrying the flock) and keeps it open for the container lifetime.  The holder
# also holds the per-owner mountpoint liveness lock when tracking created a
# marker, and stamps its own PID/start time into the marker so same-host
# cleanup can probe process liveness.  It exits when the instance disappears,
# when a runtime pid file shows the container process ended, or when `stop`
# signals it.  If the runtime is not observable it stays alive until `stop`,
# failing closed rather than silently releasing the lock while an instance may
# still be mutating the sandbox.  In `pid` mode the holder instead anchors
# liveness to the invoking headless run process.
start_writable_lock_holder() {
    local HOLDER_MODE="${1:-instance}"
    local HOLDER_PID_ARG="${2:-}"
    local HOLDER_ROOT="${3:-${WRITABLE_SANDBOX:-}}"
    local HOLDER_EXPECT_MARKER="${4:-0}"
    local PID_FILE="$STATE/writable-lock.holder.pid"
    if [ "$HOLDER_MODE" = pid ]; then
        PID_FILE="$STATE/data-mount-dirs.holder.pid"
    fi
    local MARKER="computemcp-writable-lock-holder:${WRITABLE_SANDBOX}"
    local APPTAINER_BIN
    APPTAINER_BIN="$(command -v apptainer || true)"
    [ -n "$APPTAINER_BIN" ] || return 1
    mkdir -p "$STATE" "$STATE/runtime"
    rm -f -- "$PID_FILE"
    python3 - "$PID_FILE" "$NAME" "$APPTAINER_BIN" "$MARKER" "$STATE" \
        "${JOB_ID:-}" "$HOLDER_ROOT" "$HOLDER_MODE" "$HOLDER_PID_ARG" \
        "$HOLDER_EXPECT_MARKER" <<'PYHOLDER' 6>&6 5>&- 7>&- 8>&- >/dev/null 2>&1 &
import fcntl
import hashlib
import json
import os
import select
import signal
import stat
import subprocess
import sys
import threading

(
    pid_file,
    name,
    apptainer,
    marker,
    state_dir,
    job_id,
    sandbox,
    wait_mode,
    wait_pid_text,
    expect_marker_text,
) = sys.argv[1:11]
expect_marker = expect_marker_text == "1"
stop_hold_file = os.path.join(state_dir, "writable-lock.stop-hold")

try:
    os.setsid()
except OSError:
    pass
try:
    signal.signal(signal.SIGHUP, signal.SIG_IGN)
except Exception:
    pass
stop = threading.Event()


def _request_stop(signum, frame):
    stop.set()


for signum in (signal.SIGTERM, signal.SIGINT):
    try:
        signal.signal(signum, _request_stop)
    except Exception:
        pass


def _publish_pid():
    tmp = "%s.tmp.%d.%s" % (pid_file, os.getpid(), os.urandom(8).hex())
    try:
        with open(tmp, "w", encoding="utf-8") as handle:
            handle.write(str(os.getpid()) + "\n")
        try:
            os.chmod(tmp, 0o600)
        except OSError:
            pass
        os.replace(tmp, pid_file)
    except OSError:
        try:
            os.unlink(tmp)
        except OSError:
            pass


def _pid_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _process_start_time(pid):
    if not isinstance(pid, int) or pid <= 0:
        return None
    try:
        with open(
            "/proc/%d/stat" % pid,
            "r",
            encoding="ascii",
            errors="replace",
        ) as handle:
            data = handle.read()
    except OSError:
        return None
    index = data.rfind(")")
    if index < 0:
        return None
    parts = data[index + 2 :].split()
    if len(parts) < 20:
        return None
    try:
        return int(parts[19])
    except ValueError:
        return None


def _host_identity():
    try:
        with open(
            "/proc/sys/kernel/random/boot_id", "r", encoding="utf-8"
        ) as handle:
            value = handle.read().strip()
        if (
            value
            and len(value) <= 128
            and all(32 <= ord(ch) < 127 for ch in value)
        ):
            return value
    except OSError:
        pass
    return os.uname().nodename


def _setup_marker_lock():
    if not job_id or not sandbox:
        return None
    token = hashlib.sha256(
        (job_id + "\0" + state_dir).encode("utf-8")
    ).hexdigest()[:32]
    marker_path = os.path.join(
        state_dir, "data-mount-dirs.active." + token
    )
    try:
        st = os.lstat(state_dir)
    except FileNotFoundError:
        try:
            os.makedirs(state_dir, 0o700)
        except OSError:
            raise SystemExit(1)
        try:
            st = os.lstat(state_dir)
        except OSError:
            raise SystemExit(1)
    except OSError:
        raise SystemExit(1)
    if (
        stat.S_ISLNK(st.st_mode)
        or not stat.S_ISDIR(st.st_mode)
        or st.st_uid != os.getuid()
    ):
        raise SystemExit(1)
    try:
        mst = os.lstat(marker_path)
    except FileNotFoundError:
        mst = None
    except OSError:
        raise SystemExit(1)
    if mst is None:
        if not expect_marker:
            return None
    else:
        if (
            stat.S_ISLNK(mst.st_mode)
            or not stat.S_ISREG(mst.st_mode)
            or mst.st_uid != os.getuid()
            or stat.S_IMODE(mst.st_mode) & 0o077
            or mst.st_size <= 0
            or mst.st_size > 4096
        ):
            raise SystemExit(1)
        try:
            fd = os.open(marker_path, os.O_RDONLY | os.O_NOFOLLOW)
        except OSError:
            raise SystemExit(1)
        try:
            fst = os.fstat(fd)
            if (
                not stat.S_ISREG(fst.st_mode)
                or fst.st_uid != os.getuid()
                or stat.S_IMODE(fst.st_mode) & 0o077
                or fst.st_size <= 0
                or fst.st_size > 4096
            ):
                raise SystemExit(1)
            raw = os.read(fd, 4097)
        finally:
            os.close(fd)
        try:
            doc = json.loads(raw.decode("utf-8"))
        except Exception:
            raise SystemExit(1)
        expected_keys = {
            "version",
            "job",
            "sandbox",
            "host",
            "pid",
            "start_time",
        }
        if (
            not isinstance(doc, dict)
            or set(doc) != expected_keys
            or type(doc.get("version")) is not int
            or doc.get("version") != 2
            or doc.get("job") != job_id
            or doc.get("sandbox") != sandbox
            or not isinstance(doc.get("host"), str)
            or not doc.get("host")
            or len(doc.get("host")) > 128
            or any(
                ord(ch) < 0x20 or ord(ch) == 0x7F
                for ch in doc.get("host")
            )
            or type(doc.get("pid")) is not int
            or doc.get("pid") <= 0
            or doc.get("pid") > 2**31 - 1
            or type(doc.get("start_time")) is not int
            or doc.get("start_time") < 0
        ):
            raise SystemExit(1)
    lock_path = marker_path + ".lock"
    try:
        lst = os.lstat(lock_path)
    except FileNotFoundError:
        lst = None
    except OSError:
        raise SystemExit(1)
    if lst is not None:
        if (
            stat.S_ISLNK(lst.st_mode)
            or not stat.S_ISREG(lst.st_mode)
            or lst.st_uid != os.getuid()
            or stat.S_IMODE(lst.st_mode) & 0o077
            or lst.st_size > 4096
        ):
            raise SystemExit(1)
    try:
        lock_fd = os.open(
            lock_path,
            os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW,
            0o600,
        )
    except OSError:
        raise SystemExit(1)
    try:
        fst = os.fstat(lock_fd)
        if (
            not stat.S_ISREG(fst.st_mode)
            or fst.st_uid != os.getuid()
            or stat.S_IMODE(fst.st_mode) & 0o077
            or fst.st_size > 4096
        ):
            raise SystemExit(1)
        try:
            os.fchmod(lock_fd, 0o600)
        except OSError:
            raise SystemExit(1)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            raise SystemExit(1)
    except BaseException:
        os.close(lock_fd)
        raise
    return lock_fd


def _stop_hold_active():
    try:
        with open(stop_hold_file, "r", encoding="utf-8") as handle:
            value = handle.read(64).strip()
    except FileNotFoundError:
        return False
    except OSError:
        return False
    if not value.isdigit():
        return False
    if _pid_alive(int(value)):
        return True
    try:
        os.unlink(stop_hold_file)
    except OSError:
        pass
    return False


def _runtime_pid_state():
    runtime = os.path.join(state_dir, "runtime")
    try:
        entries = os.listdir(runtime)
    except OSError:
        return None
    found = False
    alive = False
    for entry in entries:
        if not entry.endswith(".pid"):
            continue
        # dropbear.pid is written inside the container PID namespace; its
        # numeric PID does not identify a host process and must not be probed
        # with kill(0) on the host.
        if entry == "dropbear.pid":
            continue
        path = os.path.join(runtime, entry)
        if os.path.islink(path) or not os.path.isfile(path):
            continue
        found = True
        try:
            with open(path, "r", encoding="utf-8") as handle:
                value = handle.read().strip()
            if value.isdigit() and _pid_alive(int(value)):
                alive = True
        except OSError:
            pass
    if not found:
        return None
    return alive


def _instance_listed():
    try:
        proc = subprocess.run(
            [apptainer, "instance", "list"],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=20,
        )
    except Exception:
        return None
    if proc.returncode != 0:
        return None
    return any(
        line.split()[:1] == [name] for line in proc.stdout.splitlines()
    )


marker_lock_fd = _setup_marker_lock()
if wait_mode == "pid":
    if marker_lock_fd is None:
        raise SystemExit(0)
    if not wait_pid_text.isdigit():
        raise SystemExit(1)
    target_pid = int(wait_pid_text)
    expected_start = _process_start_time(target_pid)
    if expected_start is None:
        raise SystemExit(0)
    _publish_pid()
    try:
        try:
            pidfd = os.pidfd_open(target_pid, 0)
        except (AttributeError, OSError):
            pidfd = None
        if pidfd is not None:
            poller = select.poll()
            poller.register(pidfd, select.POLLIN)
            while not stop.is_set():
                if poller.poll(500):
                    break
            os.close(pidfd)
        else:
            while not stop.is_set():
                if _process_start_time(target_pid) != expected_start:
                    break
                stop.wait(0.05)
    finally:
        try:
            with open(pid_file, "r", encoding="utf-8") as handle:
                current = handle.read().strip()
            if current == str(os.getpid()):
                os.unlink(pid_file)
        except OSError:
            pass
    raise SystemExit(0)

parent_pid = None
parent_start = None
parent_exited = False
if wait_mode == "instance" and wait_pid_text.isdigit():
    parent_pid = int(wait_pid_text)
    parent_start = _process_start_time(parent_pid)
    if parent_start is None:
        parent_exited = True
_publish_pid()
seen_alive = False
try:
    while not stop.is_set():
        if parent_pid is not None and not parent_exited:
            if _process_start_time(parent_pid) != parent_start:
                parent_exited = True
        runtime = _runtime_pid_state()
        if runtime is True:
            alive = True
        elif runtime is False:
            listed = _instance_listed()
            if listed is True:
                alive = True
            elif listed is False:
                alive = False
            else:
                # Runtime pid is gone but the instance list could not be
                # observed (timeout or non-zero status).  Fail closed and keep
                # the lock holder alive until stop resolves the state.
                alive = None
        else:
            listed = _instance_listed()
            if listed is True:
                alive = True
            elif listed is False and seen_alive:
                alive = False
            else:
                alive = None
        if alive is True:
            seen_alive = True
        elif alive is False and (seen_alive or parent_exited):
            if _stop_hold_active():
                # The stop process is cleaning tracked mountpoint dirs while
                # this holder retains the writable-sandbox lock.
                stop.wait(1.0)
                continue
            break
        stop.wait(1.0)
finally:
    try:
        with open(pid_file, "r", encoding="utf-8") as handle:
            current = handle.read().strip()
        if current == str(os.getpid()):
            os.unlink(pid_file)
    except OSError:
        pass
PYHOLDER
    local HOLDER_PID=$!
    if [ "$HOLDER_MODE" = pid ]; then
        local I
        for (( I = 0; I < 50; I++ )); do
            if [ -s "$PID_FILE" ] && kill -0 "$HOLDER_PID" 2>/dev/null; then
                return 0
            fi
            if ! kill -0 "$HOLDER_PID" 2>/dev/null; then
                wait "$HOLDER_PID" 2>/dev/null
                return $?
            fi
            sleep 0.02
        done
        kill -TERM "$HOLDER_PID" 2>/dev/null || true
        rm -f -- "$PID_FILE"
        return 1
    fi
    local I
    for (( I = 0; I < 50; I++ )); do
        if [ -s "$PID_FILE" ] && kill -0 "$HOLDER_PID" 2>/dev/null; then
            DATA_MOUNT_LIVENESS_PID="$(head -n 1 "$PID_FILE" 2>/dev/null || true)"
            return 0
        fi
        if ! kill -0 "$HOLDER_PID" 2>/dev/null; then
            wait "$HOLDER_PID" 2>/dev/null
            return $?
        fi
        sleep 0.1
    done
    kill -TERM "$HOLDER_PID" 2>/dev/null || true
    rm -f -- "$PID_FILE"
    return 1
}

# Return 0 when the recorded writable-lock holder PID is live.  When the job's
# owner marker records that PID with a process start time, the live PID must
# also match that start time so a reused PID cannot prove a stop.
writable_lock_holder_live() {
    local PID_FILE="$STATE/writable-lock.holder.pid"
    [ -s "$PID_FILE" ] || return 1
    python3 - "$PID_FILE" "$STATE" "${JOB_ID:-}" <<'PYHOLDERLIVE'
import hashlib
import json
import os
import stat
import sys

pid_file, state_path, job_id = sys.argv[1:4]
try:
    pid_fd = os.open(pid_file, os.O_RDONLY | os.O_NOFOLLOW)
except OSError:
    raise SystemExit(1)
try:
    pst = os.fstat(pid_fd)
    if not stat.S_ISREG(pst.st_mode) or pst.st_size > 128:
        raise SystemExit(1)
    raw = os.read(pid_fd, 129).decode("utf-8", "replace")
finally:
    os.close(pid_fd)
text = raw.strip()
if not text.isdigit():
    raise SystemExit(1)
pid = int(text)
if pid <= 0 or pid > 2**31 - 1:
    raise SystemExit(1)
try:
    os.kill(pid, 0)
except ProcessLookupError:
    raise SystemExit(1)
except PermissionError:
    pass
except OSError:
    raise SystemExit(1)


def _process_start_time(target):
    try:
        with open(
            "/proc/%d/stat" % target,
            "r",
            encoding="ascii",
            errors="replace",
        ) as handle:
            data = handle.read()
    except OSError:
        return None
    index = data.rfind(")")
    if index < 0:
        return None
    parts = data[index + 2 :].split()
    if len(parts) < 20:
        return None
    try:
        return int(parts[19])
    except ValueError:
        return None


if job_id and state_path:
    token = hashlib.sha256(
        (job_id + "\0" + state_path).encode("utf-8")
    ).hexdigest()[:32]
    marker_path = os.path.join(
        state_path, "data-mount-dirs.active." + token
    )
    try:
        marker_fd = os.open(marker_path, os.O_RDONLY | os.O_NOFOLLOW)
    except FileNotFoundError:
        marker_fd = None
    except OSError:
        raise SystemExit(1)
    if marker_fd is not None:
        try:
            mst = os.fstat(marker_fd)
            if (
                not stat.S_ISREG(mst.st_mode)
                or mst.st_uid != os.getuid()
                or stat.S_IMODE(mst.st_mode) & 0o077
                or mst.st_size <= 0
                or mst.st_size > 4096
            ):
                raise SystemExit(1)
            raw_marker = os.read(marker_fd, 4097).decode("utf-8")
        except (OSError, UnicodeDecodeError):
            raise SystemExit(1)
        finally:
            os.close(marker_fd)
        try:
            doc = json.loads(raw_marker)
        except ValueError:
            raise SystemExit(1)
        if not isinstance(doc, dict):
            raise SystemExit(1)
        marker_pid = doc.get("pid")
        start_time = doc.get("start_time")
        if type(marker_pid) is int and marker_pid == pid:
            if type(start_time) is not int or start_time < 0:
                raise SystemExit(1)
            actual = _process_start_time(pid)
            if actual is None or actual != start_time:
                raise SystemExit(1)
PYHOLDERLIVE
}

stop_writable_lock_holder() {
    local PID_FILE="$STATE/writable-lock.holder.pid"
    [ -s "$PID_FILE" ] || { rm -f -- "$PID_FILE"; return 0; }
    local MARKER="computemcp-writable-lock-holder:${WRITABLE_SANDBOX:-}"
    local PID I
    PID="$(head -n 1 "$PID_FILE" 2>/dev/null || true)"
    if [[ "$PID" =~ ^[0-9]+$ ]] && kill -0 "$PID" 2>/dev/null; then
        if [ -r "/proc/$PID/cmdline" ] &&
            tr '\0' '\n' < "/proc/$PID/cmdline" | grep -Fxq -- "$MARKER"; then
            kill -TERM "$PID" 2>/dev/null || true
            for (( I = 0; I < 50; I++ )); do
                kill -0 "$PID" 2>/dev/null || break
                sleep 0.1
            done
            kill -KILL "$PID" 2>/dev/null || true
        fi
    fi
    rm -f -- "$PID_FILE"
}

v2_fsync_dir() {
    python3 - "$1" <<'PYFSYNC'
import os
import sys
path = sys.argv[1]
try:
    fd = os.open(path, os.O_RDONLY)
except OSError:
    raise SystemExit(0)
try:
    os.fsync(fd)
finally:
    os.close(fd)
PYFSYNC
}

v2_ensure_manifest() {
    if [ -e "$IMAGE_DIR/manifest.json" ] || [ -L "$IMAGE_DIR/manifest.json" ]; then
        v2_verify_manifest || {
            echo "Deployment manifest mismatch for $IMAGE_DIR; refusing to continue." >&2
            exit 1
        }
    else
        v2_write_manifest "$IMAGE_DIR/manifest.json"
    fi
}

write_writer_marker_hold() {
    python3 - "$STATE" "$STATE/writer-marker-hold" <<'PYHOLD'
import os
import stat
import sys

state, path = sys.argv[1:3]
try:
    st = os.lstat(state)
except OSError as exc:
    raise SystemExit("cannot inspect job state directory for writer marker hold: %s" % exc)
if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
    raise SystemExit("writer marker hold state path is not a real directory")
if st.st_uid != os.getuid():
    raise SystemExit("writer marker hold state directory is not owned by the container user")
if st.st_mode & (stat.S_IWGRP | stat.S_IWOTH):
    raise SystemExit("writer marker hold state directory is group or other writable")
try:
    current = os.lstat(path)
except FileNotFoundError:
    current = None
except OSError as exc:
    raise SystemExit("cannot inspect writer marker hold: %s" % exc)
if current is not None:
    if stat.S_ISLNK(current.st_mode) or not stat.S_ISREG(current.st_mode):
        raise SystemExit("writer marker hold is not a regular non-symlink file")
    if current.st_uid != os.getuid():
        raise SystemExit("writer marker hold is not owned by the container user")
try:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
except OSError as exc:
    raise SystemExit("cannot write writer marker hold: %s" % exc)
try:
    os.fchmod(fd, 0o600)
    os.fsync(fd)
finally:
    os.close(fd)
try:
    dfd = os.open(state, os.O_RDONLY)
    try:
        os.fsync(dfd)
    finally:
        os.close(dfd)
except OSError:
    pass
PYHOLD
}

clear_writer_marker_hold() {
    python3 - "$STATE" "$STATE/writer-marker-hold" <<'PYCLEARHOLD'
import os
import stat
import sys

state, path = sys.argv[1:3]
try:
    st = os.lstat(state)
except FileNotFoundError:
    raise SystemExit(0)
except OSError as exc:
    raise SystemExit("cannot inspect job state directory for writer marker hold: %s" % exc)
if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
    raise SystemExit("writer marker hold state path is not a real directory")
if st.st_uid != os.getuid():
    raise SystemExit("writer marker hold state directory is not owned by the container user")
try:
    current = os.lstat(path)
except FileNotFoundError:
    raise SystemExit(0)
except OSError as exc:
    raise SystemExit("cannot inspect writer marker hold: %s" % exc)
if stat.S_ISLNK(current.st_mode) or not stat.S_ISREG(current.st_mode):
    raise SystemExit("writer marker hold is not a regular non-symlink file")
if current.st_uid != os.getuid():
    raise SystemExit("writer marker hold is not owned by the container user")
try:
    os.unlink(path)
except OSError as exc:
    raise SystemExit("cannot remove writer marker hold: %s" % exc)
try:
    dfd = os.open(state, os.O_RDONLY)
    try:
        os.fsync(dfd)
    finally:
        os.close(dfd)
except OSError:
    pass
PYCLEARHOLD
}

# Keep the writer marker when this helper owns it and a failure makes the
# shared sandbox untrustworthy.  Clearing the EXIT trap stops the automatic
# release; exit 76 tells a managing job.sh that the marker must stay held even
# when the hold flag could not be verified.
v2_keep_owned_writer_marker() {
    if [ "${V2_WRITER_MARKER_ACQUIRED:-0}" = 1 ]; then
        trap - EXIT
        unset V2_WRITER_MARKER_ACQUIRED
        unset COMPUTEMCP_SANDBOX_MARKER_HELD
    fi
}

write_writable_deferred_marker() {
    python3 - "$STATE" "$STATE/writable-deferred" <<'PYDEFER'
import os
import stat
import sys

state, path = sys.argv[1:3]
try:
    st = os.lstat(state)
except OSError as exc:
    raise SystemExit("cannot inspect job state directory for deferred configure: %s" % exc)
if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
    raise SystemExit("deferred configuration state path is not a real directory")
if st.st_uid != os.getuid():
    raise SystemExit("deferred configuration state directory is not owned by the container user")
try:
    current = os.lstat(path)
except FileNotFoundError:
    current = None
except OSError as exc:
    raise SystemExit("cannot inspect writable-deferred marker: %s" % exc)
if current is not None and (stat.S_ISLNK(current.st_mode) or not stat.S_ISREG(current.st_mode)):
    raise SystemExit("writable-deferred marker is not a regular non-symlink file")
try:
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
except OSError as exc:
    raise SystemExit("cannot write writable-deferred marker: %s" % exc)
try:
    os.fchmod(fd, 0o600)
    os.fsync(fd)
finally:
    os.close(fd)
PYDEFER
}

# Verify-only reader prepare (configure/update/prepare-run with
# COMPUTEMCP_PREPARED_SANDBOX=1).  It never builds, copies, chmods or
# configures the sandbox; the only host write is the per-client home key
# installation that every login prepare performs.
v2_verify_prepared_sandbox() {
    [ -n "$IMAGE" ] || { echo 'COMPUTEMCP_IMAGE is required.' >&2; exit 1; }
    [ -d "$WRITABLE_SANDBOX" ] && [ ! -L "$WRITABLE_SANDBOX" ] || {
        echo "Missing writable sandbox; prepare it with a writer job first." >&2
        exit 1
    }
    [ -e "$IMAGE_DIR/manifest.json" ] || {
        echo "Deployment manifest missing for $IMAGE_DIR." >&2
        exit 1
    }
    v2_verify_manifest || exit 1
    check_sandbox_arch "$WRITABLE_SANDBOX"
    verify_no_writable_host_key "$WRITABLE_SANDBOX" || exit 1
    check_sandbox_runtime_contract "$WRITABLE_SANDBOX" || exit 1
    test -x "$WRITABLE_SANDBOX/usr/local/bin/computemcp-$SSH_USER-shell" || {
        echo "Run configure once before starting this existing sandbox." >&2
        exit 1
    }
    test -s "$WRITABLE_SANDBOX/.singularity.d/startscript" || {
        echo "Prepared sandbox is not configured (missing startscript); run a writer configure job." >&2
        exit 1
    }
    ensure_safe_dir "$HOST_HOME" 700 || exit 2
    install_authorized_key || exit 1
    return 0
}

v2_fakeroot_prepare() {
    local MODE="$1"
    [ -n "$IMAGE" ] || { echo 'COMPUTEMCP_IMAGE is required.' >&2; exit 1; }
    local DEFER_WRITABLE=0
    if [ "${COMPUTEMCP_DEFER_APPTAINER_WRITABLE:-0}" = 1 ]; then
        DEFER_WRITABLE=1
    fi
    # Serialize every writable-sandbox and persistent-home mutation (prepare,
    # configure/update and build) against a live job using the same private or
    # shared sandbox.  Take the writable lock BEFORE creating or chmodding the
    # environment or host home so a refused prepare leaves a fresh home/clean
    # home tree untouched.  Also take the shared generation lock before
    # creating the host home: distinct clients have distinct writable locks
    # but share the generation, so generation contention must not leave a
    # fresh home behind either.  A job that already owns the writable lock
    # exports COMPUTEMCP_WRITABLE_LOCK_HELD=1 and keeps the inherited
    # descriptor open.  Every data-selection Apptainer job (interactive
    # private/shared and headless) defers writable-sandbox/home mutation to the
    # compute node after the activation gate; login prepare only verifies or
    # builds the immutable generation template.
    if [ "$DEFER_WRITABLE" = 1 ]; then
        v2_lock_generation
    else
        v2_lock_writable
        v2_lock_generation
        # Fail closed: holding the writer marker is the default while the shared
        # writable sandbox is cleaned, created, configured and stamped.  Record
        # the hold flag BEFORE any writable-sandbox mutation (including the
        # tracked mountpoint cleanup below) so a failure, crash or kill from
        # this point onward leaves the flag in place and job.sh cleanup keeps
        # the marker instead of releasing it against a possibly modified
        # sandbox.  A successful configure+stamp clears it.
        if [ "${JOB_KIND:-shared}" = shared ]; then
            if ! write_writer_marker_hold; then
                echo "Failed to record the writer marker hold flag for $WRITABLE_SANDBOX; keeping the writer marker." >&2
                v2_keep_owned_writer_marker
                exit 76
            fi
            # The flag now makes holding the default for every failure below.  A
            # helper that acquired the marker itself must not auto-release it from
            # the EXIT trap when cleanup, configure or stamping fails; the success
            # path clears the flag and releases explicitly.
            if [ "${V2_WRITER_MARKER_ACQUIRED:-0}" = 1 ]; then
                trap - EXIT
            fi
        fi
        ensure_safe_dir "$HOST_HOME" 700 || exit 2
        # Under the writable-sandbox lock, clean tracked mountpoint dirs left
        # by a failed/crashed prior job before configuring this job.
        cleanup_data_mount_destinations "$WRITABLE_SANDBOX"
    fi
    local TEMPLATE="$SANDBOX"
    local GENERATION="${IMAGE_DIR##*/}"
    if [ ! -e "$IMAGE_DIR" ] && [ ! -L "$IMAGE_DIR" ]; then
        if [ "$MODE" != build ]; then
            echo "Missing sandbox template; use build first." >&2
            exit 1
        fi
        check_requested_arch
        local STAGE
        STAGE="$(mktemp -d "$ENVIRONMENT_DIR/images/.staging-$GENERATION.XXXXXX")"
        chmod 700 "$STAGE"
        local STAGE_TEMPLATE="$STAGE/sandbox"
        if ! SANDBOX="$STAGE_TEMPLATE" apptainer_build; then
            rm -rf -- "$STAGE"
            exit 1
        fi
        # Move the generated host key out of the staging tree before configure
        # and before any writable copy can ever be made.
        if ! protect_host_key_from_sandbox "$STAGE_TEMPLATE" "$STAGE/identity"; then
            rm -rf -- "$STAGE"
            exit 1
        fi
        if ! verify_protected_host_key "$STAGE/identity"; then
            rm -rf -- "$STAGE"
            exit 1
        fi
        # Deferred login prepare must not create or mutate HOST_HOME before the
        # activation gate; configure the immutable template account/startscript
        # while skipping host authorized-key installation.  The compute node
        # configures the writable sandbox and installs the key after the gate.
        local CONFIGURE_RC=0
        if [ "$DEFER_WRITABLE" = 1 ]; then
            COMPUTEMCP_SKIP_SSH_KEY=1 SANDBOX="$STAGE_TEMPLATE" \
                apptainer_configure || CONFIGURE_RC=$?
        else
            SANDBOX="$STAGE_TEMPLATE" apptainer_configure || CONFIGURE_RC=$?
        fi
        if [ "$CONFIGURE_RC" -ne 0 ]; then
            rm -rf -- "$STAGE"
            exit 1
        fi
        if ! verify_no_writable_host_key "$STAGE_TEMPLATE"; then
            rm -rf -- "$STAGE"
            exit 1
        fi
        chmod 700 "$STAGE_TEMPLATE"
        if ! v2_write_manifest "$STAGE/manifest.json" "$GENERATION"; then
            rm -rf -- "$STAGE"
            exit 1
        fi
        v2_fsync_dir "$STAGE_TEMPLATE"
        v2_fsync_dir "$STAGE/identity"
        v2_fsync_dir "$STAGE"
        if [ -e "$IMAGE_DIR" ] || [ -L "$IMAGE_DIR" ]; then
            rm -rf -- "$STAGE"
            echo "Deployment generation appeared concurrently: $IMAGE_DIR" >&2
            exit 75
        fi
        if ! mv -- "$STAGE" "$IMAGE_DIR"; then
            rm -rf -- "$STAGE"
            exit 1
        fi
        v2_fsync_dir "$ENVIRONMENT_DIR/images"
    elif [ -d "$IMAGE_DIR" ] && [ ! -L "$IMAGE_DIR" ]; then
        if [ ! -d "$TEMPLATE" ] || [ -L "$TEMPLATE" ]; then
            echo "Incomplete deployment generation $IMAGE_DIR: missing sandbox template; refusing to reuse partial artifacts." >&2
            exit 1
        fi
        if [ ! -e "$IMAGE_DIR/manifest.json" ] || [ -L "$IMAGE_DIR/manifest.json" ]; then
            echo "Incomplete deployment generation $IMAGE_DIR: missing manifest; refusing to reuse partial artifacts." >&2
            exit 1
        fi
        v2_verify_manifest || {
            echo "Deployment manifest mismatch for $IMAGE_DIR; refusing to continue." >&2
            exit 1
        }
        verify_protected_host_key "$IMAGE_DIR/identity" || exit 1
        verify_no_writable_host_key "$TEMPLATE" || exit 1
        check_sandbox_runtime_contract "$TEMPLATE" || exit 1
    else
        echo "Refusing symlink/invalid generation directory: $IMAGE_DIR" >&2
        exit 1
    fi
    if [ "$DEFER_WRITABLE" = 1 ]; then
        # Immutable template is verified/built; the compute node configures the
        # shared writable sandbox and host home after acquiring the writable
        # sandbox lock (and after the data activation gate for data jobs).
        write_writable_deferred_marker || exit 1
        return 0
    fi
    local WRITABLE_PARENT="${WRITABLE_SANDBOX%/*}"
    ensure_safe_dir "$WRITABLE_PARENT" 700 || exit 2
    if [ -e "$WRITABLE_SANDBOX" ] || [ -L "$WRITABLE_SANDBOX" ]; then
        [ -d "$WRITABLE_SANDBOX" ] && [ ! -L "$WRITABLE_SANDBOX" ] || {
            echo "Refusing symlink/invalid writable sandbox: $WRITABLE_SANDBOX" >&2
            exit 1
        }
        verify_no_writable_host_key "$WRITABLE_SANDBOX" || exit 1
        check_sandbox_runtime_contract "$WRITABLE_SANDBOX" || exit 1
    else
        local TMPW="${WRITABLE_SANDBOX}.tmp.$$"
        rm -rf -- "$TMPW"
        verify_no_writable_host_key "$TEMPLATE" || exit 1
        cp -a -- "$TEMPLATE" "$TMPW"
        if ! verify_no_writable_host_key "$TMPW"; then
            rm -rf -- "$TMPW"
            exit 1
        fi
        chmod 700 "$TMPW"
        mv -- "$TMPW" "$WRITABLE_SANDBOX"
    fi
    chmod 700 "$WRITABLE_SANDBOX"
    SANDBOX="$WRITABLE_SANDBOX" apptainer_configure
    # A configured shared writer sandbox becomes a derivable clean source only
    # after this stamp is durable.  Readers/prepared jobs never write it.  The
    # hold flag was recorded before configure; on failure keep the writer
    # marker held so a later derived prepare cannot reuse a stale stamp.
    if [ "${JOB_KIND:-shared}" = shared ]; then
        if ! v2_clean_stamp_write "$WRITABLE_SANDBOX"; then
            echo "Failed to record the clean source stamp for $WRITABLE_SANDBOX; keeping the writer marker." >&2
            local HOLD_RC=1
            if ! write_writer_marker_hold; then
                echo "Failed to record the writer marker hold flag for $WRITABLE_SANDBOX." >&2
                HOLD_RC=76
            fi
            v2_keep_owned_writer_marker
            exit "$HOLD_RC"
        fi
        if ! clear_writer_marker_hold; then
            echo "Failed to clear the writer marker hold flag for $WRITABLE_SANDBOX; keeping the writer marker." >&2
            v2_keep_owned_writer_marker
            exit 76
        fi
    fi
    chmod 700 "$HOST_HOME"
    rm -f -- "$STATE/writable-deferred" 2>/dev/null || true
    if [ "${V2_WRITER_MARKER_ACQUIRED:-0}" = 1 ]; then
        trap - EXIT
        v2_sandbox_marker writer-release || true
        unset V2_WRITER_MARKER_ACQUIRED
        unset COMPUTEMCP_SANDBOX_MARKER_HELD
    fi
}

v2_clean_verify_account() {
    local BASE="$1" BIN UID_OUT
    if [ -n "$ARCHITECTURE" ]; then
        local REQUESTED NODE
        REQUESTED="$(canonical_arch "$ARCHITECTURE")"
        NODE="$(node_arch)"
        if [ -n "$NODE" ] && [ "$REQUESTED" != "$NODE" ]; then
            echo "Architecture mismatch on this node; deferring clean account verification to the matching compute node." >&2
            return 0
        fi
    fi
    BIN="$(command -v apptainer || true)"
    [ -n "$BIN" ] || { echo 'apptainer not found.' >&2; return 1; }
    if ! UID_OUT="$(run_bounded "$BIN" exec --fakeroot --containall "$BASE" /bin/sh -c 'exec id -u "$1"' sh "$SSH_USER" 2>/dev/null)"; then
        echo "Prepared clean image does not support container account '$SSH_USER'." >&2
        return 1
    fi
    UID_OUT="$(printf '%s\n' "$UID_OUT" | sed -n '$p' | tr -d '[:space:]')"
    if ! [[ "$UID_OUT" =~ ^[0-9]+$ ]] || [ "$UID_OUT" = 0 ]; then
        echo "Prepared clean image account '$SSH_USER' is not a non-root account." >&2
        return 1
    fi
    if [ -n "${WORKSPACE_DIR:-}" ]; then
        if ! run_bounded "$BIN" exec --fakeroot --containall "$BASE" \
            /bin/sh -c 'test -d /computemcp/workspace' >/dev/null 2>&1; then
            echo "Prepared clean image lacks /computemcp/workspace required for workspace mounts." >&2
            return 1
        fi
    fi
}

v2_clean_stamp_read() {
    python3 - "$1" "$2" <<'PYSTAMPREAD'
import json
import os
import re
import stat
import sys

path, generation = sys.argv[1:3]
parent = os.path.dirname(os.path.normpath(path))
for component in (
    os.path.dirname(os.path.dirname(parent)),
    os.path.dirname(parent),
    parent,
):
    try:
        pst = os.lstat(component)
    except FileNotFoundError:
        raise SystemExit(3)
    except OSError as exc:
        sys.stderr.write("cannot inspect clean source stamp parent %s: %s\n" % (component, exc))
        raise SystemExit(1)
    if stat.S_ISLNK(pst.st_mode) or not stat.S_ISDIR(pst.st_mode):
        sys.stderr.write("clean source stamp parent is not a real directory: %s\n" % component)
        raise SystemExit(1)
try:
    st = os.lstat(path)
except FileNotFoundError:
    raise SystemExit(3)
except OSError as exc:
    sys.stderr.write("cannot inspect clean source stamp %s: %s\n" % (path, exc))
    raise SystemExit(1)
if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
    sys.stderr.write("clean source stamp is not a regular non-symlink file: %s\n" % path)
    raise SystemExit(1)
if st.st_uid != os.getuid():
    sys.stderr.write("clean source stamp is not owned by the operator account: %s\n" % path)
    raise SystemExit(1)
if stat.S_IMODE(st.st_mode) != 0o600:
    sys.stderr.write("clean source stamp must have mode 0600: %s\n" % path)
    raise SystemExit(1)
if st.st_size <= 0 or st.st_size > 4096:
    sys.stderr.write("clean source stamp has an invalid size: %s\n" % path)
    raise SystemExit(1)
try:
    with open(path, "r", encoding="utf-8") as handle:
        data = json.loads(handle.read(4097))
except Exception:
    sys.stderr.write("clean source stamp is not valid JSON: %s\n" % path)
    raise SystemExit(1)
if not isinstance(data, dict) or set(data) != {"version", "generation", "token"}:
    sys.stderr.write("clean source stamp has an invalid shape: %s\n" % path)
    raise SystemExit(1)
if data.get("version") != 1 or data.get("generation") != generation:
    sys.stderr.write("clean source stamp does not match generation %s: %s\n" % (generation, path))
    raise SystemExit(1)
token = data.get("token")
if not isinstance(token, str) or not re.fullmatch(r"[0-9a-f]{32}", token):
    sys.stderr.write("clean source stamp token is invalid: %s\n" % path)
    raise SystemExit(1)
print(token)
PYSTAMPREAD
}

v2_clean_stamp_write() {
    local SANDBOX_PATH="$1"
    [ -n "$SANDBOX_PATH" ] || { echo 'No sandbox path for clean stamp.' >&2; return 1; }
    python3 - "$SANDBOX_PATH" <<'PYSTAMPWRITE'
import json
import os
import re
import secrets
import stat
import sys

sandbox = sys.argv[1]
if os.path.islink(sandbox) or not os.path.isdir(sandbox):
    raise SystemExit("refusing to stamp non-directory sandbox: %s" % sandbox)
parts = os.path.normpath(sandbox).split(os.sep)
if len(parts) < 4 or parts[-1] != "sandbox" or parts[-2] != "shared":
    raise SystemExit("refusing to stamp non-shared sandbox: %s" % sandbox)
generation = parts[-3]
if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", generation):
    raise SystemExit("invalid sandbox generation for clean stamp: %s" % generation)
stamp = sandbox + ".stamp"
parent = os.path.dirname(stamp)
try:
    pst = os.lstat(parent)
except OSError:
    raise SystemExit("missing writable parent for clean stamp: %s" % parent)
if stat.S_ISLNK(pst.st_mode) or not stat.S_ISDIR(pst.st_mode):
    raise SystemExit("refusing unsafe clean stamp parent: %s" % parent)
if pst.st_uid != os.getuid():
    raise SystemExit("clean stamp parent is not owned by the operator account: %s" % parent)
payload = (
    json.dumps(
        {
            "version": 1,
            "generation": generation,
            "token": secrets.token_hex(16),
        },
        sort_keys=True,
        separators=(",", ":"),
    )
    + "\n"
).encode("utf-8")
tmp = "%s.tmp.%d" % (stamp, os.getpid())
try:
    try:
        fd = os.open(
            tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600
        )
    except FileExistsError:
        os.unlink(tmp)
        fd = os.open(
            tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600
        )
    try:
        os.fchmod(fd, 0o600)
        view = memoryview(payload)
        while view:
            written = os.write(fd, view)
            if written <= 0:
                raise OSError("short write")
            view = view[written:]
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, stamp)
finally:
    try:
        os.unlink(tmp)
    except OSError:
        pass
dfd = os.open(parent, os.O_RDONLY)
try:
    os.fsync(dfd)
finally:
    os.close(dfd)
PYSTAMPWRITE
}

v2_clean_source_layout() {
    if ! [[ "${DERIVED_SOURCE_REVISION:-}" =~ ^sha256:([0-9a-f]{8,128})$ ]]; then
        echo "Invalid COMPUTEMCP_DERIVED_SOURCE_REVISION: ${DERIVED_SOURCE_REVISION:-}" >&2
        exit 2
    fi
    SOURCE_GEN="${DERIVED_SOURCE_REVISION#sha256:}"
    SOURCE_IMAGE_DIR="$ENVIRONMENT_DIR/images/$SOURCE_GEN"
    SOURCE_SHARED="$ENVIRONMENT_DIR/writable/$SOURCE_GEN/shared/sandbox"
    SOURCE_TEMPLATE="$SOURCE_IMAGE_DIR/sandbox"
    SOURCE_STAMP="$SOURCE_SHARED.stamp"
}

v2_clean_source_paths() {
    v2_clean_source_layout
    SOURCE_KIND=""
    SOURCE_SANDBOX=""
    SOURCE_STAMP_TOKEN=""
    SOURCE_STAMP_VALUE=""
    if [ -L "$ENVIRONMENT_DIR" ] || [ -L "$ENVIRONMENT_DIR/images" ] || \
        [ -L "$SOURCE_IMAGE_DIR" ] || [ -L "$SOURCE_TEMPLATE" ] || \
        [ -L "$SOURCE_IMAGE_DIR/manifest.json" ] || \
        [ -L "$ENVIRONMENT_DIR/writable" ] || \
        [ -L "$ENVIRONMENT_DIR/writable/$SOURCE_GEN" ] || \
        [ -L "$ENVIRONMENT_DIR/writable/$SOURCE_GEN/shared" ] || \
        [ -L "$SOURCE_SHARED" ] || [ -L "$SOURCE_STAMP" ]; then
        echo "Clean source path is a symlink: $SOURCE_IMAGE_DIR" >&2
        exit 1
    fi
    if [ -e "$SOURCE_SHARED.writer" ] || [ -L "$SOURCE_SHARED.writer" ]; then
        echo "Clean source sandbox has an active or stale writer marker: $SOURCE_SHARED.writer" >&2
        exit 1
    fi
    if [ -e "$SOURCE_SHARED" ]; then
        if [ ! -d "$SOURCE_SHARED" ]; then
            echo "Clean source sandbox is not a directory: $SOURCE_SHARED" >&2
            exit 1
        fi
        if [ -e "$SOURCE_STAMP" ]; then
            local TOKEN=""
            if TOKEN="$(v2_clean_stamp_read "$SOURCE_STAMP" "$SOURCE_GEN")"; then
                SOURCE_KIND="shared-sandbox"
                SOURCE_SANDBOX="$SOURCE_SHARED"
                SOURCE_STAMP_TOKEN="$TOKEN"
                SOURCE_STAMP_VALUE="$TOKEN"
            else
                echo "Invalid clean source stamp: $SOURCE_STAMP" >&2
                exit 1
            fi
        fi
    fi
    if [ -z "$SOURCE_KIND" ]; then
        if [ ! -d "$SOURCE_TEMPLATE" ] || [ ! -e "$SOURCE_IMAGE_DIR/manifest.json" ]; then
            echo "clean source sandbox missing: $SOURCE_SHARED" >&2
            exit 1
        fi
        if v2_verify_manifest "$SOURCE_IMAGE_DIR/manifest.json" "$SOURCE_IMAGE_DIR" fakeroot "$DERIVED_SOURCE_REVISION" "" ""; then
            SOURCE_KIND="template"
            SOURCE_SANDBOX="$SOURCE_TEMPLATE"
            SOURCE_STAMP_VALUE="template"
        else
            echo "Clean source template manifest verification failed: $SOURCE_IMAGE_DIR" >&2
            exit 1
        fi
    fi
}

v2_clean_source_recheck() {
    if [ -e "$SOURCE_SHARED.writer" ] || [ -L "$SOURCE_SHARED.writer" ]; then
        echo "Clean source writer marker appeared during snapshot: $SOURCE_SHARED.writer" >&2
        return 1
    fi
    if [ "$SOURCE_KIND" = shared-sandbox ]; then
        local TOKEN=""
        if ! TOKEN="$(v2_clean_stamp_read "$SOURCE_STAMP" "$SOURCE_GEN")" ||
            [ "$TOKEN" != "$SOURCE_STAMP_TOKEN" ]; then
            echo "Clean source stamp changed during snapshot: $SOURCE_STAMP" >&2
            return 1
        fi
    fi
    return 0
}

v2_prepare_clean_stage() {
    local SOURCE_SANDBOX="$1" STAGE="$2"
    if [ ! -d "$SOURCE_SANDBOX" ] || [ -L "$SOURCE_SANDBOX" ]; then
        echo "Clean source sandbox missing: $SOURCE_SANDBOX" >&2
        return 1
    fi
    if [ ! -d "$STAGE" ] || [ -L "$STAGE" ]; then
        echo "Invalid clean staging directory: $STAGE" >&2
        return 1
    fi
    if ! cp -a -- "$SOURCE_SANDBOX" "$STAGE/sandbox"; then
        echo "Copying clean source sandbox failed: $SOURCE_SANDBOX" >&2
        return 1
    fi
    if ! python3 - "$STAGE/sandbox" "$SSH_USER" <<'PYPREPSTAGE'
import os
import shutil
import stat
import sys
from pathlib import Path

root = Path(sys.argv[1])
user = sys.argv[2]


def fail(message):
    sys.stderr.write("invalid derived clean stage: %s\n" % message)
    raise SystemExit(1)


if root.is_symlink() or not root.is_dir():
    fail("sandbox is not a real directory: %s" % root)


def reject_symlinks(relative):
    current = root
    for part in relative.split("/"):
        current = current / part
        if current.is_symlink():
            fail("symlink in sandbox path: %s" % current)
    return current


def remove_path(path):
    if path.is_symlink() or path.is_file():
        path.unlink()
    elif path.is_dir():
        shutil.rmtree(path)


def clear_dir(relative):
    directory = reject_symlinks(relative)
    if directory.exists():
        if not directory.is_dir():
            fail("runtime path is not a directory: %s" % directory)
    else:
        directory.mkdir(parents=True, exist_ok=True)
    for child in directory.iterdir():
        if child.is_dir() and not child.is_symlink():
            shutil.rmtree(child)
        else:
            child.unlink()


workspace = reject_symlinks("computemcp/workspace")
workspace.mkdir(parents=True, exist_ok=True)

startscript = reject_symlinks(".singularity.d/startscript")
if not startscript.is_file():
    fail("missing startscript: %s" % startscript)
text = startscript.read_text(encoding="utf-8")
old_key_path = "/computemcp-identity/dropbear_ed25519_host_key"
new_key_path = "/etc/dropbear/dropbear_ed25519_host_key"
if old_key_path in text:
    text = text.replace(old_key_path, new_key_path)
elif new_key_path not in text:
    fail("clean startscript lacks a recognized host key path")
startscript.write_text(text, encoding="utf-8")
os.chmod(startscript, 0o755)

key_dir = reject_symlinks("etc/dropbear")
if key_dir.exists() and not key_dir.is_dir():
    fail("dropbear path is not a directory: %s" % key_dir)
key_dir.mkdir(parents=True, exist_ok=True)
for child in key_dir.iterdir():
    if child.is_dir() and not child.is_symlink():
        shutil.rmtree(child)
    else:
        child.unlink()

for relative in (
    "computemcp-identity",
    "root/.ssh",
    "home/" + user + "/.ssh",
):
    path = reject_symlinks(relative)
    if path.exists() or path.is_symlink():
        remove_path(path)

for relative in ("computemcp-runtime", "run", "tmp"):
    clear_dir(relative)

ssh_dir = reject_symlinks("etc/ssh")
if ssh_dir.is_dir():
    for child in ssh_dir.iterdir():
        if child.name.startswith("ssh_host_"):
            remove_path(child)

contract = reject_symlinks("etc/computemcp/runtime-contract")
if not contract.is_file():
    fail("missing runtime contract: %s" % contract)
if contract.read_text(encoding="utf-8").splitlines()[:1] != ["2"]:
    fail("stale runtime contract: %s" % contract)

sudo_shim = reject_symlinks("usr/local/bin/sudo")
if not sudo_shim.is_file() or not os.access(sudo_shim, os.X_OK):
    fail("missing sudo shim: %s" % sudo_shim)

passwd = reject_symlinks("etc/passwd")
rows = [
    line.split(":")
    for line in passwd.read_text(encoding="utf-8").splitlines()
]
accounts = [row for row in rows if row and row[0] == user]
if len(accounts) != 1 or len(accounts[0]) != 7:
    fail("expected exactly one '%s' account" % user)
account = accounts[0]
if not account[2].isdigit() or int(account[2]) == 0:
    fail("account '%s' is not a non-root account" % user)
if account[5] != "/home/" + user:
    fail("account '%s' has an unexpected home" % user)
shell_path = "/usr/local/bin/computemcp-%s-shell" % user
if account[6] != shell_path:
    fail("account '%s' has an unexpected shell" % user)
shell_file = reject_symlinks(shell_path.lstrip("/"))
if not shell_file.is_file() or not os.access(shell_file, os.X_OK):
    fail("container login shell is missing or not executable: %s" % shell_path)
home_dir = reject_symlinks("home/" + user)
if home_dir.is_symlink() or not home_dir.is_dir():
    fail("container home directory is missing: %s" % home_dir)
PYPREPSTAGE
    then
        return 1
    fi
    if ! env APPTAINER_TMPDIR="$STAGE/tmp" TMPDIR="$STAGE/tmp" \
        apptainer exec --fakeroot --writable --pwd / \
        --no-mount "home,cwd,hostfs,bind-paths" \
        "$STAGE/sandbox" /bin/sh -c \
        'set -eu; rm -f /etc/dropbear/dropbear_ed25519_host_key; dropbearkey -t ed25519 -f /etc/dropbear/dropbear_ed25519_host_key >/dev/null; chmod 600 /etc/dropbear/dropbear_ed25519_host_key' >&2; then
        echo "Generating a fresh Dropbear host key in the derived clean stage failed." >&2
        return 1
    fi
    check_sandbox_runtime_contract "$STAGE/sandbox" || return 1
    local FRESH_KEY="$STAGE/sandbox/etc/dropbear/dropbear_ed25519_host_key"
    if [ -L "$FRESH_KEY" ] || [ ! -f "$FRESH_KEY" ] || [ ! -s "$FRESH_KEY" ]; then
        echo "Fresh Dropbear host key missing from derived clean stage: $FRESH_KEY" >&2
        return 1
    fi
    return 0
}

v2_build_clean_sif() {
    local STAGE="$1"
    if [ ! -d "$STAGE/sandbox" ] || [ -L "$STAGE/sandbox" ]; then
        echo "Clean staging sandbox missing: $STAGE/sandbox" >&2
        return 1
    fi
    if ! env APPTAINER_TMPDIR="$STAGE/tmp" TMPDIR="$STAGE/tmp" \
        apptainer build --fakeroot "$STAGE/base.sif" "$STAGE/sandbox" >&2; then
        echo "Derived clean SIF build failed for $STAGE/sandbox." >&2
        return 1
    fi
    local HEX=""
    if ! HEX="$(python3 - "$STAGE/base.sif" <<'PYBUILDSIF'
import hashlib
import os
import stat
import sys

path = sys.argv[1]
try:
    st = os.lstat(path)
except OSError:
    sys.stderr.write("Derived clean SIF missing: %s\n" % path)
    raise SystemExit(1)
if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
    sys.stderr.write("Derived clean SIF is not a regular non-symlink file: %s\n" % path)
    raise SystemExit(1)
if st.st_size <= 0:
    sys.stderr.write("Derived clean SIF is empty: %s\n" % path)
    raise SystemExit(1)
if st.st_mode & (stat.S_ISUID | stat.S_ISGID):
    sys.stderr.write("Derived clean SIF has unsafe setuid/setgid mode bits: %s\n" % path)
    raise SystemExit(1)
if st.st_mode & 0o022:
    sys.stderr.write(
        "Derived clean SIF has unsafe group/other write mode bits: %s\n" % path
    )
    raise SystemExit(1)
if st.st_uid == os.getuid():
    os.chmod(path, 0o444)
elif st.st_uid != 0:
    sys.stderr.write(
        "Derived clean SIF is not owned by the operator account or root "
        "(a setuid Apptainer --fakeroot build may produce root-owned images): %s\n"
        % path
    )
    raise SystemExit(1)
try:
    fd = os.open(path, os.O_RDONLY)
except OSError:
    sys.stderr.write(
        "Derived clean SIF is not readable by the operator account: %s\n" % path
    )
    raise SystemExit(1)
try:
    os.fsync(fd)
finally:
    os.close(fd)
digest = hashlib.sha256()
with open(path, "rb") as handle:
    while True:
        chunk = handle.read(65536)
        if not chunk:
            break
        digest.update(chunk)
print(digest.hexdigest())
PYBUILDSIF
    )"; then
        return 1
    fi
    printf 'sha256:%s\n' "$HEX"
}

v2_clean_manifest_derived_info() {
    python3 - "$1" <<'PYDERIVEDINFO'
import json
import re
import sys

path = sys.argv[1]
try:
    with open(path, "r", encoding="utf-8") as handle:
        manifest = json.loads(handle.read(131073))
except Exception as exc:
    sys.stderr.write("invalid derived manifest %s: %s\n" % (path, exc))
    raise SystemExit(1)
if not isinstance(manifest, dict):
    raise SystemExit("invalid derived manifest")
sif_digest = manifest.get("sif_digest")
if not isinstance(sif_digest, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", sif_digest):
    raise SystemExit("invalid derived manifest sif_digest")
derived_source = manifest.get("derived_source")
if not isinstance(derived_source, dict) or set(derived_source) != {"kind", "generation", "stamp"}:
    raise SystemExit("invalid derived manifest derived_source")
kind = derived_source.get("kind")
generation = derived_source.get("generation")
stamp = derived_source.get("stamp")
if not isinstance(generation, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", generation):
    raise SystemExit("invalid derived manifest generation")
if kind == "shared-sandbox":
    if not isinstance(stamp, str) or not re.fullmatch(r"[0-9a-f]{32}", stamp):
        raise SystemExit("invalid derived manifest stamp")
elif kind == "template":
    if stamp != "template":
        raise SystemExit("invalid derived manifest stamp")
else:
    raise SystemExit("invalid derived manifest kind")
print(sif_digest)
print(kind)
print(stamp)
print(generation)
PYDERIVEDINFO
}

v2_clean_base_digest() {
    python3 - "$1" "${2:-materialized clean base}" <<'PYBASEDIGEST'
import hashlib
import os
import stat
import sys

path, label = sys.argv[1], sys.argv[2]
sentence = label[:1].upper() + label[1:]
try:
    st = os.lstat(path)
except OSError:
    sys.stderr.write("Missing %s: %s\n" % (label, path))
    raise SystemExit(1)
if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode) or st.st_size <= 0:
    sys.stderr.write("%s is not a regular non-symlink file: %s\n" % (sentence, path))
    raise SystemExit(1)
if st.st_mode & (stat.S_ISUID | stat.S_ISGID):
    sys.stderr.write("%s has unsafe setuid/setgid mode bits: %s\n" % (sentence, path))
    raise SystemExit(1)
if st.st_mode & 0o022:
    sys.stderr.write(
        "%s has unsafe group/other write mode bits: %s\n" % (sentence, path)
    )
    raise SystemExit(1)
if st.st_uid == 0:
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        sys.stderr.write(
            "%s is not readable by the operator account: %s\n" % (sentence, path)
        )
        raise SystemExit(1)
    os.close(fd)
elif st.st_uid != os.getuid():
    sys.stderr.write(
        "%s is not owned by the operator account or root: %s\n" % (sentence, path)
    )
    raise SystemExit(1)
digest = hashlib.sha256()
with open(path, "rb") as handle:
    while True:
        chunk = handle.read(65536)
        if not chunk:
            break
        digest.update(chunk)
print(digest.hexdigest())
PYBASEDIGEST
}

v2_publish_clean_generation() {
    local STAGE="$1" DEST="$2"
    if [ -e "$DEST" ] || [ -L "$DEST" ]; then
        rm -rf -- "$STAGE"
        echo "Deployment generation appeared concurrently: $DEST" >&2
        exit 75
    fi
    if ! mv -- "$STAGE" "$DEST"; then
        rm -rf -- "$STAGE"
        exit 1
    fi
    v2_fsync_dir "$(dirname -- "$DEST")"
}

v2_clean_verify_snapshot() {
    local BASE="$1"
    [ -f "$BASE" ] && [ ! -L "$BASE" ] || {
        echo "Missing materialized clean base: $BASE" >&2
        exit 1
    }
    [ -e "$IMAGE_DIR/manifest.json" ] && [ ! -L "$IMAGE_DIR/manifest.json" ] || {
        echo "Deployment manifest missing for $IMAGE_DIR." >&2
        exit 1
    }
    v2_verify_manifest || {
        echo "Deployment manifest mismatch for $IMAGE_DIR; refusing to continue." >&2
        exit 1
    }
    # Operator clean verifies its own materialized base against the pinned
    # digest configured for the environment (which may come from a different
    # image than fakeroot); it never consults a fakeroot generation or stamp.
    if [ "${CLEAN_SOURCE:-operator}" = derived ]; then
        v2_clean_source_layout
        local INFO SIF_DIGEST RECORDED_KIND RECORDED_STAMP RECORDED_GEN EXPECTED ACTUAL
        if ! INFO="$(v2_clean_manifest_derived_info "$IMAGE_DIR/manifest.json")"; then
            echo "Invalid derived deployment manifest for $IMAGE_DIR." >&2
            exit 1
        fi
        {
            read -r SIF_DIGEST
            read -r RECORDED_KIND
            read -r RECORDED_STAMP
            read -r RECORDED_GEN
        } <<< "$INFO"
        ACTUAL="$(v2_clean_base_digest "$BASE")"
        EXPECTED="${SIF_DIGEST#sha256:}"
        if [ "$ACTUAL" != "$EXPECTED" ]; then
            echo "Clean snapshot mismatch for $BASE: expected $EXPECTED, got $ACTUAL." >&2
            exit 1
        fi
        if [ "$RECORDED_GEN" != "$SOURCE_GEN" ]; then
            echo "Clean snapshot mismatch for $BASE: expected source generation $SOURCE_GEN, got $RECORDED_GEN." >&2
            exit 1
        fi
        if [ "$RECORDED_KIND" = shared-sandbox ]; then
            local TOKEN=""
            if ! TOKEN="$(v2_clean_stamp_read "$SOURCE_STAMP" "$SOURCE_GEN" 2>/dev/null)" ||
                [ "$TOKEN" != "$RECORDED_STAMP" ]; then
                echo "Clean snapshot is stale: $SOURCE_STAMP" >&2
                exit 1
            fi
        fi
        V2_CLEAN_DIGEST_HEX="$ACTUAL"
    else
        local EXPECTED ACTUAL
        EXPECTED="${IMAGE_DIGEST#sha256:}"
        ACTUAL="$(v2_clean_base_digest "$BASE")"
        if [ "$ACTUAL" != "$EXPECTED" ]; then
            echo "Clean base digest mismatch for $BASE: expected $EXPECTED, got $ACTUAL." >&2
            exit 1
        fi
        V2_CLEAN_DIGEST_HEX="$ACTUAL"
    fi
}

v2_clean_configure_derived() {
    if [ -n "$CLEAN_IMAGE" ] || [ -n "$IMAGE_DIGEST" ]; then
        echo 'derived clean root mode must not set COMPUTEMCP_CLEAN_IMAGE or COMPUTEMCP_IMAGE_DIGEST.' >&2
        exit 2
    fi
    v2_lock_generation
    v2_clean_source_paths
    ensure_safe_dir "$HOST_HOME" 700 || exit 2
    local GENERATION="${IMAGE_DIR##*/}"
    local BASE="$IMAGE_DIR/base.sif"
    local MANIFEST="$IMAGE_DIR/manifest.json"
    local HEX
    if [ -e "$IMAGE_DIR" ] || [ -L "$IMAGE_DIR" ]; then
        if [ ! -d "$IMAGE_DIR" ] || [ -L "$IMAGE_DIR" ]; then
            echo "Refusing symlink/invalid clean generation directory: $IMAGE_DIR" >&2
            exit 1
        fi
        if [ ! -e "$BASE" ] && [ ! -L "$BASE" ]; then
            echo "Incomplete deployment generation $IMAGE_DIR: missing base.sif; refusing to reuse partial artifacts." >&2
            exit 1
        fi
        if [ ! -f "$BASE" ] || [ -L "$BASE" ]; then
            echo "Materialized clean base is not a regular file: $BASE" >&2
            exit 1
        fi
        if [ ! -e "$MANIFEST" ] || [ -L "$MANIFEST" ]; then
            echo "Deployment manifest missing for $IMAGE_DIR." >&2
            exit 1
        fi
        v2_verify_manifest || {
            echo "Deployment manifest mismatch for $IMAGE_DIR; refusing to continue." >&2
            exit 1
        }
        local INFO SIF_DIGEST RECORDED_KIND RECORDED_STAMP RECORDED_GEN BASE_DIGEST EXPECTED
        if ! INFO="$(v2_clean_manifest_derived_info "$MANIFEST")"; then
            echo "Invalid derived deployment manifest for $IMAGE_DIR." >&2
            exit 1
        fi
        {
            read -r SIF_DIGEST
            read -r RECORDED_KIND
            read -r RECORDED_STAMP
            read -r RECORDED_GEN
        } <<< "$INFO"
        BASE_DIGEST="$(v2_clean_base_digest "$BASE")"
        EXPECTED="${SIF_DIGEST#sha256:}"
        if [ "$BASE_DIGEST" != "$EXPECTED" ]; then
            echo "Clean snapshot mismatch for $BASE: expected $EXPECTED, got $BASE_DIGEST." >&2
            exit 1
        fi
        if [ "$RECORDED_GEN" != "$SOURCE_GEN" ]; then
            echo "Clean snapshot mismatch for $BASE: expected source generation $SOURCE_GEN, got $RECORDED_GEN." >&2
            exit 1
        fi
        if [ "$RECORDED_KIND" = "$SOURCE_KIND" ] && { [ "$SOURCE_KIND" = template ] || [ "$RECORDED_STAMP" = "$SOURCE_STAMP_TOKEN" ]; }; then
            v2_clean_verify_account "$BASE" || exit 1
            install_authorized_key
            printf '%s\n' "$BASE_DIGEST" > "$STATE/image.digest.tmp.$$"
            mv -f "$STATE/image.digest.tmp.$$" "$STATE/image.digest"
            echo "Reused derived clean base $BASE; digest $BASE_DIGEST recorded." >&2
            return 0
        fi
        local STAGE NEW_DIGEST
        STAGE="$(mktemp -d "$ENVIRONMENT_DIR/images/.staging-$GENERATION.XXXXXX")"
        chmod 700 "$STAGE"
        install -d -m 0700 "$STAGE/tmp"
        if ! v2_prepare_clean_stage "$SOURCE_SANDBOX" "$STAGE"; then
            rm -rf -- "$STAGE"
            exit 1
        fi
        if ! v2_clean_source_recheck; then
            rm -rf -- "$STAGE"
            exit 75
        fi
        if ! NEW_DIGEST="$(v2_build_clean_sif "$STAGE")"; then
            rm -rf -- "$STAGE"
            exit 1
        fi
        if ! v2_clean_verify_account "$STAGE/base.sif"; then
            rm -rf -- "$STAGE"
            exit 1
        fi
        rm -rf -- "$STAGE/sandbox" "$STAGE/tmp"
        if ! v2_write_derived_manifest "$STAGE/manifest.json" "$GENERATION" "$NEW_DIGEST" "$SOURCE_KIND" "$SOURCE_STAMP_VALUE"; then
            rm -rf -- "$STAGE"
            exit 1
        fi
        v2_fsync_dir "$STAGE"
        if ! v2_clean_source_recheck; then
            rm -rf -- "$STAGE"
            exit 75
        fi
        if [ ! -d "$IMAGE_DIR" ] || [ -L "$IMAGE_DIR" ]; then
            rm -rf -- "$STAGE"
            echo "Refusing symlink/invalid clean generation directory: $IMAGE_DIR" >&2
            exit 1
        fi
        if ! mv -f -- "$STAGE/base.sif" "$IMAGE_DIR/base.sif"; then
            rm -rf -- "$STAGE"
            exit 1
        fi
        v2_fsync_dir "$IMAGE_DIR"
        if ! mv -f -- "$STAGE/manifest.json" "$IMAGE_DIR/manifest.json"; then
            rm -rf -- "$STAGE"
            exit 1
        fi
        v2_fsync_dir "$IMAGE_DIR"
        rm -rf -- "$STAGE"
        install_authorized_key
        HEX="${NEW_DIGEST#sha256:}"
        printf '%s\n' "$HEX" > "$STATE/image.digest.tmp.$$"
        mv -f "$STATE/image.digest.tmp.$$" "$STATE/image.digest"
        echo "Rebuilt derived clean base $IMAGE_DIR/base.sif; digest $HEX recorded." >&2
        return 0
    fi
    local STAGE SIF_DIGEST
    STAGE="$(mktemp -d "$ENVIRONMENT_DIR/images/.staging-$GENERATION.XXXXXX")"
    chmod 700 "$STAGE"
    install -d -m 0700 "$STAGE/tmp"
    if ! v2_prepare_clean_stage "$SOURCE_SANDBOX" "$STAGE"; then
        rm -rf -- "$STAGE"
        exit 1
    fi
    if ! v2_clean_source_recheck; then
        rm -rf -- "$STAGE"
        exit 75
    fi
    if ! SIF_DIGEST="$(v2_build_clean_sif "$STAGE")"; then
        rm -rf -- "$STAGE"
        exit 1
    fi
    if ! v2_clean_verify_account "$STAGE/base.sif"; then
        rm -rf -- "$STAGE"
        exit 1
    fi
    rm -rf -- "$STAGE/sandbox" "$STAGE/tmp"
    if ! v2_write_derived_manifest "$STAGE/manifest.json" "$GENERATION" "$SIF_DIGEST" "$SOURCE_KIND" "$SOURCE_STAMP_VALUE"; then
        rm -rf -- "$STAGE"
        exit 1
    fi
    v2_fsync_dir "$STAGE"
    if ! v2_clean_source_recheck; then
        rm -rf -- "$STAGE"
        exit 75
    fi
    v2_publish_clean_generation "$STAGE" "$IMAGE_DIR"
    install_authorized_key
    HEX="${SIF_DIGEST#sha256:}"
    printf '%s\n' "$HEX" > "$STATE/image.digest.tmp.$$"
    mv -f "$STATE/image.digest.tmp.$$" "$STATE/image.digest"
    echo "Configured derived clean base $IMAGE_DIR/base.sif; digest $HEX recorded." >&2
}

v2_clean_configure() {
    command -v apptainer >/dev/null || { echo 'apptainer not found.' >&2; exit 1; }
    # Operator clean uses COMPUTEMCP_CLEAN_IMAGE/COMPUTEMCP_IMAGE_DIGEST and may
    # point at a completely different image than the fakeroot template.  Only
    # an explicit derived clean source (both keys absent) derives from the
    # fakeroot generation, and operator mode never consults it or its stamp.
    if [ "${CLEAN_SOURCE:-operator}" = derived ]; then
        v2_clean_configure_derived
        return 0
    fi
    [ -n "$CLEAN_IMAGE" ] || { echo 'COMPUTEMCP_CLEAN_IMAGE is required for clean root mode.' >&2; exit 2; }
    [[ "$IMAGE_DIGEST" =~ ^sha256:[0-9a-f]{64}$ ]] || {
        echo "A canonical clean deployment requires COMPUTEMCP_IMAGE_DIGEST (sha256:<64 hex>)." >&2
        exit 1
    }
    # The operator-provided source SIF is only read and copied; it may be
    # owned by root or an Apptainer userns-mapped uid.  Validate it as a
    # source artifact and enforce the strict materialized-base owner/mode rule
    # on the operator-owned 0444 copy below.
    v2_verify_source_regular "$CLEAN_IMAGE" "clean image" || exit 1
    local SOURCE_DIGEST
    SOURCE_DIGEST="$(file_sha256_hex "$CLEAN_IMAGE")" || exit 1
    # Take the shared generation lock before creating the host home so a
    # refused clean configure leaves a fresh home/clean_home tree untouched.
    v2_lock_generation
    ensure_safe_dir "$HOST_HOME" 700 || exit 2
    local EXPECTED BASE GENERATION
    EXPECTED="${IMAGE_DIGEST#sha256:}"
    if [ "$SOURCE_DIGEST" != "$EXPECTED" ]; then
        echo "Clean image digest mismatch for $CLEAN_IMAGE: expected $EXPECTED, got $SOURCE_DIGEST. Refusing to use a different base than the pinned digest." >&2
        exit 1
    fi
    BASE="$IMAGE_DIR/base.sif"
    GENERATION="${IMAGE_DIR##*/}"
    if [ -e "$IMAGE_DIR" ] || [ -L "$IMAGE_DIR" ]; then
        [ -d "$IMAGE_DIR" ] && [ ! -L "$IMAGE_DIR" ] || {
            echo "Refusing symlink/invalid clean generation directory: $IMAGE_DIR" >&2
            exit 1
        }
        if [ ! -e "$BASE" ] && [ ! -L "$BASE" ]; then
            echo "Incomplete deployment generation $IMAGE_DIR: missing base.sif; refusing to reuse partial artifacts." >&2
            exit 1
        fi
        [ -f "$BASE" ] && [ ! -L "$BASE" ] || {
            echo "Materialized clean base is not a regular file: $BASE" >&2
            exit 1
        }
        local BASE_DIGEST
        BASE_DIGEST="$(v2_clean_base_digest "$BASE")"
        if [ "$BASE_DIGEST" != "$EXPECTED" ]; then
            echo "Materialized clean base digest mismatch for $BASE: expected $EXPECTED, got $BASE_DIGEST." >&2
            exit 1
        fi
        if [ ! -e "$IMAGE_DIR/manifest.json" ]; then
            echo "Deployment manifest missing for existing clean base $BASE." >&2
            exit 1
        fi
        v2_verify_manifest || {
            echo "Deployment manifest mismatch for $IMAGE_DIR; refusing to continue." >&2
            exit 1
        }
        v2_clean_verify_account "$BASE" || exit 1
    else
        local STAGE
        STAGE="$(mktemp -d "$ENVIRONMENT_DIR/images/.staging-$GENERATION.XXXXXX")"
        chmod 700 "$STAGE"
        cp -- "$CLEAN_IMAGE" "$STAGE/base.sif"
        chmod 444 "$STAGE/base.sif"
        local STAGE_DIGEST
        if ! STAGE_DIGEST="$(v2_clean_base_digest "$STAGE/base.sif")"; then
            rm -rf -- "$STAGE"
            exit 1
        fi
        if [ "$STAGE_DIGEST" != "$EXPECTED" ]; then
            rm -rf -- "$STAGE"
            echo "Clean image digest mismatch for $STAGE/base.sif: expected $EXPECTED, got $STAGE_DIGEST. Refusing to use a different base than the pinned digest." >&2
            exit 1
        fi
        if ! v2_write_manifest "$STAGE/manifest.json" "$GENERATION"; then
            rm -rf -- "$STAGE"
            exit 1
        fi
        if ! v2_clean_verify_account "$STAGE/base.sif"; then
            rm -rf -- "$STAGE"
            exit 1
        fi
        v2_fsync_dir "$STAGE"
        if [ -e "$IMAGE_DIR" ] || [ -L "$IMAGE_DIR" ]; then
            rm -rf -- "$STAGE"
            echo "Deployment generation appeared concurrently: $IMAGE_DIR" >&2
            exit 75
        fi
        if ! mv -- "$STAGE" "$IMAGE_DIR"; then
            rm -rf -- "$STAGE"
            exit 1
        fi
        v2_fsync_dir "$ENVIRONMENT_DIR/images"
        chmod 444 "$IMAGE_DIR/base.sif"
    fi
    install_authorized_key
    printf '%s\n' "$EXPECTED" > "$STATE/image.digest.tmp.$$"
    mv -f "$STATE/image.digest.tmp.$$" "$STATE/image.digest"
    echo "Configured clean base $IMAGE_DIR/base.sif; digest $EXPECTED recorded." >&2
}

v2_clean_start() {
    command -v apptainer >/dev/null || { echo 'apptainer not found.' >&2; exit 1; }
    local BASE="$IMAGE_DIR/base.sif"
    v2_clean_verify_snapshot "$BASE"
    check_requested_arch
    v2_clean_verify_account "$BASE" || exit 1
    test -s "$HOST_HOME/.ssh/authorized_keys" || {
        echo "Missing authorized_keys; run configure first." >&2
        exit 1
    }
    if instance_exists; then
        echo "STOP: $NAME is already running on this node." >&2
        exit 1
    fi
    select_container_port
    setup_gpu_args
    check_port_free
    export_vendor_visibility_env
    local RUNTIME_DIR="$STATE/runtime"
    mkdir -p "$RUNTIME_DIR/run" "$RUNTIME_DIR/tmp"
    publish_runtime_port "$RUNTIME_DIR"
    local RESOLV_BIND=()
    if [ -r /etc/resolv.conf ]; then
        RESOLV_BIND=(--bind /etc/resolv.conf:/etc/resolv.conf:ro)
    fi
    workspace_start_mounts
    load_data_mounts
    # Clean SIFs are immutable; --writable-tmpfs selects the overlay layer,
    # which creates missing bind destinations inside the disposable overlay.
    cd /
    APPTAINERENV_COMPUTEMCP_CONTAINER_PORT="$CONTAINER_PORT" \
    APPTAINERENV_COMPUTEMCP_RUNTIME_DIR=/computemcp-runtime \
    apptainer instance start --fakeroot --containall \
        --no-mount "home,cwd,hostfs,bind-paths" --writable-tmpfs \
        --bind "$HOST_HOME:/root" \
        --bind "$HOST_HOME:/home/$SSH_USER" \
        --bind "$RUNTIME_DIR:/computemcp-runtime" \
        --bind "$RUNTIME_DIR/run:/run" \
        --bind "$RUNTIME_DIR/tmp:/tmp" \
        ${WORKSPACE_START_BIND[@]+"${WORKSPACE_START_BIND[@]}"} \
        ${DATA_START_BIND[@]+"${DATA_START_BIND[@]}"} \
        ${RESOLV_BIND[@]+"${RESOLV_BIND[@]}"} \
        ${GPU_ARGS[@]+"${GPU_ARGS[@]}"} "$BASE" "$NAME"
    verify_apptainer_instance_data_mounts "$NAME" ""
    wait_for_banner 127.0.0.1 "$CONTAINER_PORT" || {
        echo 'Apptainer SSH endpoint did not become ready.' >&2
        # Route the clean-start banner failure through the same proven-stop
        # helper; clean modes have no tracked destination cleanup root.
        apptainer_instance_stop_proven "$NAME" || true
        exit 1
    }
    printf '%s\n' "127.0.0.1:$CONTAINER_PORT" > "$STATE/container.endpoint"
    printf '%s\n' "$V2_CLEAN_DIGEST_HEX" > "$STATE/image.digest.tmp.$$"
    mv -f "$STATE/image.digest.tmp.$$" "$STATE/image.digest"
    echo "Clean container ready on $(hostname -s), port $CONTAINER_PORT." >&2
}

v2_fakeroot_start() {
    command -v apptainer >/dev/null || { echo 'apptainer not found.' >&2; exit 1; }
    [ -d "$SANDBOX" ] && [ ! -L "$SANDBOX" ] || {
        echo "Missing sandbox template; use build first." >&2
        exit 1
    }
    [ -e "$IMAGE_DIR/manifest.json" ] || {
        echo "Deployment manifest missing for $IMAGE_DIR." >&2
        exit 1
    }
    v2_verify_manifest || {
        echo "Deployment manifest mismatch for $IMAGE_DIR; refusing to start." >&2
        exit 1
    }
    [ -d "$WRITABLE_SANDBOX" ] && [ ! -L "$WRITABLE_SANDBOX" ] || {
        echo "Missing writable sandbox; configure first." >&2
        exit 1
    }
    check_sandbox_runtime_contract "$WRITABLE_SANDBOX" || exit 1
    test -x "$WRITABLE_SANDBOX/usr/local/bin/computemcp-$SSH_USER-shell" || {
        echo "Run configure once before starting this existing sandbox." >&2
        exit 1
    }
    test -s "$HOST_HOME/.ssh/authorized_keys" || {
        echo "Missing authorized_keys; run configure first." >&2
        exit 1
    }
    local NEED_WRITABLE_HOLDER=0
    if [ "${COMPUTEMCP_WRITABLE_LOCK_HELD:-}" != 1 ]; then
        v2_lock_writable_start
        NEED_WRITABLE_HOLDER=1
    fi
    if instance_exists; then
        echo "STOP: $NAME is already running on this node." >&2
        exit 1
    fi
    check_requested_arch
    select_container_port
    setup_gpu_args
    check_port_free
    export_vendor_visibility_env
    check_sandbox_arch "$WRITABLE_SANDBOX"
    local RUNTIME_DIR="$STATE/runtime"
    mkdir -p "$RUNTIME_DIR/run"
    local HOST_IDENTITY_DIR="$IMAGE_DIR/identity"
    verify_protected_host_key "$HOST_IDENTITY_DIR" || exit 1
    verify_no_writable_host_key "$WRITABLE_SANDBOX" || exit 1
    publish_runtime_port "$RUNTIME_DIR"
    local COMMON=(--fakeroot --writable --containall --no-mount "home,cwd,hostfs,bind-paths")
    local RESOLV_BIND=()
    if [ -r /etc/resolv.conf ]; then
        RESOLV_BIND=(--bind /etc/resolv.conf:/etc/resolv.conf:ro)
    fi
    cleanup_data_mount_destinations "$WRITABLE_SANDBOX"
    workspace_start_mounts
    load_data_mounts
    local EXPECT_MARKER=0
    if [ "${#DATA_MOUNT_PATHS[@]}" -gt 0 ]; then
        EXPECT_MARKER=1
    fi
    if [ "$NEED_WRITABLE_HOLDER" = 1 ]; then
        if ! start_writable_lock_holder instance "$$" "$WRITABLE_SANDBOX" "$EXPECT_MARKER"; then
            echo 'Failed to acquire the writable sandbox lock and mountpoint liveness state.' >&2
            local STOPPED=0
            if apptainer_instance_absent "$NAME"; then
                STOPPED=1
            fi
            cleanup_data_mount_destinations "$WRITABLE_SANDBOX" "$STOPPED" || true
            exit 1
        fi
    elif [ "$EXPECT_MARKER" = 1 ]; then
        # The managed allocation already holds the writable-sandbox lock on its
        # inherited fd 7.  Duplicate that open lock description to fd 6 (or use
        # /dev/null when the flag was exported without an inherited descriptor)
        # and still spawn the detached holder so the marker PID/marker lock
        # stay anchored, and the sandbox lock stays held, if the allocation
        # exits while the runtime is unobservable.
        if [ -e /proc/self/fd/7 ] &&
            [ "$(readlink -f /proc/self/fd/7 2>/dev/null || true)" = \
                "$(readlink -f -- "$WRITABLE_SANDBOX.lock" 2>/dev/null || printf '%s' "$WRITABLE_SANDBOX.lock")" ]; then
            exec 6>&7
        else
            exec 6</dev/null
        fi
        if ! start_writable_lock_holder instance "$$" "$WRITABLE_SANDBOX" "$EXPECT_MARKER"; then
            echo 'Failed to acquire mountpoint liveness state.' >&2
            local STOPPED=0
            if apptainer_instance_absent "$NAME"; then
                STOPPED=1
            fi
            cleanup_data_mount_destinations "$WRITABLE_SANDBOX" "$STOPPED" || true
            exit 1
        fi
    fi
    if ! prepare_data_mount_destinations "$WRITABLE_SANDBOX"; then
        stop_writable_lock_holder || true
        exit 1
    fi
    # Keep the parent's writable-sandbox descriptor (6) open until the detached
    # holder inherits it; close it only in the apptainer child so the instance
    # does not inherit the lock itself.  Also strip the caller's job lock (7)
    # and any generation lock (5) from the child.
    exec 5>&- 7>&-
    cd /
    if ! apptainer instance start "${COMMON[@]}" \
        --bind "$HOST_HOME:/root" \
        --bind "$HOST_HOME:/home/$SSH_USER" \
        --bind "$HOST_IDENTITY_DIR:/computemcp-identity:ro" \
        --bind "$RUNTIME_DIR:/computemcp-runtime" \
        --bind "$RUNTIME_DIR/run:/run" \
        ${WORKSPACE_START_BIND[@]+"${WORKSPACE_START_BIND[@]}"} \
        ${DATA_START_BIND[@]+"${DATA_START_BIND[@]}"} \
        ${RESOLV_BIND[@]+"${RESOLV_BIND[@]}"} \
        ${GPU_ARGS[@]+"${GPU_ARGS[@]}"} "$WRITABLE_SANDBOX" "$NAME" 6>&-; then
        local STOPPED=0
        if apptainer_instance_stop_proven "$NAME"; then
            STOPPED=1
        fi
        cleanup_data_mount_destinations "$WRITABLE_SANDBOX" "$STOPPED" || true
        # An unproven stop keeps the holder alive as the marker's live anchor.
        if [ "$STOPPED" = 1 ]; then
            stop_writable_lock_holder || true
        fi
        exit 1
    fi
    verify_apptainer_instance_data_mounts "$NAME" "$WRITABLE_SANDBOX"
    wait_for_banner 127.0.0.1 "$CONTAINER_PORT" || {
        echo 'Apptainer SSH endpoint did not become ready.' >&2
        local STOPPED=0
        if apptainer_instance_stop_proven "$NAME"; then
            STOPPED=1
        fi
        cleanup_data_mount_destinations "$WRITABLE_SANDBOX" "$STOPPED" || true
        # An unproven stop keeps the holder alive as the marker's live anchor.
        if [ "$STOPPED" = 1 ]; then
            stop_writable_lock_holder || true
        fi
        exit 1
    }
    printf '%s\n' "127.0.0.1:$CONTAINER_PORT" > "$STATE/container.endpoint"
    echo "Container ready on $(hostname -s), port $CONTAINER_PORT." >&2
    # The direct-start writer marker now belongs to the running instance and
    # is released by `stop`; do not remove it on this successful exit.
    trap - EXIT
}

# Fail-closed overlay probe.  Prints the POSIX shell script executed INSIDE a
# started reader container: Apptainer silently downgrades --writable-tmpfs to a
# read-only rootfs when the sandbox lower filesystem is incompatible (GPFS and
# friends without fuse-overlayfs), so the reader must prove that `/` is an
# overlay mount and that a rootfs write+unlink succeeds before any user code
# runs.  The mountinfo fstype is the discriminator; statfs cannot distinguish a
# FUSE overlay on every kernel.  Inputs come from environment variables for
# tests only (defaults are the in-container paths), so production wrapper
# invocations can pass the real user command through untouched.  The probe
# body runs in a subshell so its positional-parameter parsing never clobbers
# the caller's `$@` user argv before `exec "$@"`.
v2_assert_prepared_overlay() {
    cat <<'PROBE'
(
mountinfo="${COMPUTEMCP_OVERLAY_MOUNTINFO:-/proc/self/mountinfo}"
probe_root="${COMPUTEMCP_OVERLAY_PROBE_ROOT:-/}"
root_fstype=""
while IFS= read -r line; do
    set -f
    # shellcheck disable=SC2086
    set -- $line
    set +f
    [ "${5:-}" = "/" ] || continue
    while [ "$#" -gt 0 ] && [ "$1" != "-" ]; do
        shift
    done
    if [ "$#" -gt 1 ]; then
        root_fstype="$2"
    fi
    break
done < "$mountinfo"
case "$root_fstype" in
    *overlay*) ;;
    *)
        printf 'prepared_sandbox requires a writable tmpfs overlay: root filesystem is %s, not overlay\n' "${root_fstype:-unknown}" >&2
        exit 1
        ;;
esac
if [ "$probe_root" = "/" ]; then
    probe_file="/.computemcp-overlay-probe.$$"
else
    probe_file="${probe_root%/}/.computemcp-overlay-probe.$$"
fi
if ! err="$( ( : > "$probe_file" ) 2>&1 )"; then
    printf 'prepared_sandbox requires a writable tmpfs overlay: root filesystem write failed: %s\n' "$err" >&2
    exit 1
fi
if ! err="$( rm -f -- "$probe_file" 2>&1 )"; then
    printf 'prepared_sandbox requires a writable tmpfs overlay: root filesystem write failed: %s\n' "$err" >&2
    exit 1
fi
)
PROBE
}

v2_prepared_start() {
    command -v apptainer >/dev/null || { echo 'apptainer not found.' >&2; exit 1; }
    [ -e "$IMAGE_DIR/manifest.json" ] || {
        echo "Deployment manifest missing for $IMAGE_DIR." >&2
        exit 1
    }
    v2_verify_manifest || {
        echo "Deployment manifest mismatch for $IMAGE_DIR; refusing to start." >&2
        exit 1
    }
    [ -d "$WRITABLE_SANDBOX" ] && [ ! -L "$WRITABLE_SANDBOX" ] || {
        echo "Missing writable sandbox; configure first." >&2
        exit 1
    }
    check_sandbox_runtime_contract "$WRITABLE_SANDBOX" || exit 1
    test -x "$WRITABLE_SANDBOX/usr/local/bin/computemcp-$SSH_USER-shell" || {
        echo "Run configure once before starting this existing sandbox." >&2
        exit 1
    }
    test -s "$HOST_HOME/.ssh/authorized_keys" || {
        echo "Missing authorized_keys; run configure first." >&2
        exit 1
    }
    if [ "$JOB_ID" = default ]; then
        echo 'prepared_sandbox requires a managed job identity; direct starts are not supported.' >&2
        exit 2
    fi
    if [ "${COMPUTEMCP_SANDBOX_MARKER_HELD:-0}" != 1 ]; then
        v2_sandbox_marker reader-acquire
        trap 'v2_write_terminal_evidence computemcp-container:start-failed || true; v2_sandbox_marker reader-release || true' EXIT
    fi
    if instance_exists; then
        echo "STOP: $NAME is already running on this node." >&2
        exit 1
    fi
    check_requested_arch
    select_container_port
    setup_gpu_args
    check_port_free
    export_vendor_visibility_env
    check_sandbox_arch "$WRITABLE_SANDBOX"
    local RUNTIME_DIR="$STATE/runtime"
    mkdir -p "$RUNTIME_DIR/run" "$RUNTIME_DIR/tmp"
    local HOST_IDENTITY_DIR="$IMAGE_DIR/identity"
    verify_protected_host_key "$HOST_IDENTITY_DIR" || exit 1
    verify_no_writable_host_key "$WRITABLE_SANDBOX" || exit 1
    publish_runtime_port "$RUNTIME_DIR"
    local COMMON=(--fakeroot --containall --writable-tmpfs --no-mount "home,cwd,hostfs,bind-paths")
    local RESOLV_BIND=()
    if [ -r /etc/resolv.conf ]; then
        RESOLV_BIND=(--bind /etc/resolv.conf:/etc/resolv.conf:ro)
    fi
    workspace_start_mounts
    load_data_mounts
    local PROBE_SCRIPT
    PROBE_SCRIPT="$(v2_assert_prepared_overlay)"
    exec 5>&- 7>&-
    cd /
    if ! apptainer instance start "${COMMON[@]}" \
        --bind "$HOST_HOME:/root" \
        --bind "$HOST_HOME:/home/$SSH_USER" \
        --bind "$HOST_IDENTITY_DIR:/computemcp-identity:ro" \
        --bind "$RUNTIME_DIR:/computemcp-runtime" \
        --bind "$RUNTIME_DIR/run:/run" \
        --bind "$RUNTIME_DIR/tmp:/tmp" \
        ${WORKSPACE_START_BIND[@]+"${WORKSPACE_START_BIND[@]}"} \
        ${DATA_START_BIND[@]+"${DATA_START_BIND[@]}"} \
        ${RESOLV_BIND[@]+"${RESOLV_BIND[@]}"} \
        ${GPU_ARGS[@]+"${GPU_ARGS[@]}"} "$WRITABLE_SANDBOX" "$NAME" 6>&-; then
        exit 1
    fi
    if ! apptainer exec --userns --cleanenv "instance://$NAME" \
        /bin/sh -c "$PROBE_SCRIPT" computemcp-overlay-probe; then
        apptainer instance stop "$NAME" >/dev/null 2>&1 || true
        exit 1
    fi
    verify_apptainer_instance_data_mounts "$NAME" ""
    wait_for_banner 127.0.0.1 "$CONTAINER_PORT" || {
        echo 'Apptainer SSH endpoint did not become ready.' >&2
        apptainer instance stop "$NAME" >/dev/null 2>&1 || true
        exit 1
    }
    printf '%s\n' "127.0.0.1:$CONTAINER_PORT" > "$STATE/container.endpoint"
    echo "Container ready on $(hostname -s), port $CONTAINER_PORT." >&2
    trap - EXIT
}

v2_validate_docker_manifest() {
    if [ ! -e "$IMAGE_DIR/manifest.json" ] && [ ! -L "$IMAGE_DIR/manifest.json" ]; then
        echo "Deployment manifest missing for $IMAGE_DIR." >&2
        exit 1
    fi
    v2_verify_manifest || {
        echo "Deployment manifest mismatch for $IMAGE_DIR; refusing to continue." >&2
        exit 1
    }
}

v2_validate_docker_manifest_if_present() {
    if [ -e "$IMAGE_DIR/manifest.json" ] || [ -L "$IMAGE_DIR/manifest.json" ]; then
        v2_validate_docker_manifest
    fi
}

v2_ensure_docker_manifest() {
    ensure_safe_dir "$ENVIRONMENT_DIR" 700 || exit 2
    ensure_safe_dir "$IMAGE_DIR" 700 || exit 2
    v2_ensure_manifest
}

published_container_port() {
    local PORT_VALUE=""
    if [ -s "$STATE/container.port" ]; then
        PORT_VALUE="$(head -n 1 "$STATE/container.port" 2>/dev/null || true)"
    fi
    if ! { [[ "$PORT_VALUE" =~ ^[0-9]+$ ]] &&
           (( PORT_VALUE >= 1 && PORT_VALUE <= 65535 )); }; then
        if [ -s "$STATE/container.endpoint" ]; then
            local ENDPOINT_VALUE
            ENDPOINT_VALUE="$(head -n 1 "$STATE/container.endpoint" 2>/dev/null || true)"
            PORT_VALUE="${ENDPOINT_VALUE##*:}"
        fi
    fi
    if ! { [[ "$PORT_VALUE" =~ ^[0-9]+$ ]] &&
           (( PORT_VALUE >= 1 && PORT_VALUE <= 65535 )); }; then
        return 1
    fi
    printf '%s\n' "$PORT_VALUE"
}

# ---------------------------------------------------------------------------
# Dispatch
# ---------------------------------------------------------------------------
case "$RUNTIME" in
    apptainer)
        case "$ACTION" in
            build)
                if [ "$ROOT_MODE" = clean ]; then
                    echo 'clean root mode uses a prepared immutable image; no build.' >&2
                    clean_configure
                elif [ "$V2_ENV" = 1 ]; then
                    v2_fakeroot_prepare build
                else
                    apptainer_build
                    protect_host_key_from_sandbox "$SANDBOX" "$(host_identity_dir)"
                    verify_protected_host_key "$(host_identity_dir)" || exit 1
                    verify_no_writable_host_key "$SANDBOX" || exit 1
                    apptainer_configure
                fi
                ;;
            configure)
                if [ "$ROOT_MODE" = clean ]; then
                    clean_configure
                elif [ "$V2_ENV" = 1 ]; then
                    if [ "$PREPARED_SANDBOX" = 1 ]; then
                        v2_verify_prepared_sandbox
                    else
                        v2_fakeroot_prepare configure
                    fi
                else
                    [ -d "$SANDBOX" ] || { echo "Missing sandbox; use build first." >&2; exit 1; }
                    verify_protected_host_key "$(host_identity_dir)" || exit 1
                    verify_no_writable_host_key "$SANDBOX" || exit 1
                    apptainer_configure
                fi
                ;;
            update)
                if [ "$ROOT_MODE" = clean ]; then
                    clean_configure
                elif [ "$V2_ENV" = 1 ]; then
                    if [ "$PREPARED_SANDBOX" = 1 ]; then
                        v2_verify_prepared_sandbox
                    else
                        v2_fakeroot_prepare configure
                    fi
                else
                    [ -d "$SANDBOX" ] || { echo "Missing sandbox; use build first." >&2; exit 1; }
                    verify_protected_host_key "$(host_identity_dir)" || exit 1
                    verify_no_writable_host_key "$SANDBOX" || exit 1
                    apptainer_configure
                fi
                ;;
            prepare-run)
                export COMPUTEMCP_SKIP_SSH_KEY=1
                if [ "$ROOT_MODE" = clean ]; then
                    if [ "$V2_ENV" = 1 ]; then
                        v2_clean_configure
                    else
                        clean_configure
                    fi
                elif [ "$V2_ENV" = 1 ]; then
                    if [ "$PREPARED_SANDBOX" = 1 ]; then
                        v2_verify_prepared_sandbox
                    elif [ ! -e "$IMAGE_DIR" ] && [ ! -L "$IMAGE_DIR" ]; then
                        v2_fakeroot_prepare build
                    else
                        v2_fakeroot_prepare configure
                    fi
                else
                    [ -d "$SANDBOX" ] || { echo "Missing sandbox; use build first." >&2; exit 1; }
                    verify_protected_host_key "$(host_identity_dir)" || exit 1
                    verify_no_writable_host_key "$SANDBOX" || exit 1
                    apptainer_configure
                fi
                ;;
            start)      apptainer_start ;;
            run)        apptainer_run ;;
            stop)       apptainer_stop ;;
            sandbox-marker) v2_sandbox_marker "${2:-}" ;;
            shell)      apptainer_shell ;;
            fingerprint) apptainer_fingerprint ;;
            endpoint)
                if [ "$ROOT_MODE" = clean ]; then
                    if [ "$V2_ENV" = 1 ]; then
                        [ -f "$IMAGE_DIR/base.sif" ] && [ ! -L "$IMAGE_DIR/base.sif" ] || { echo 'Missing clean image.' >&2; exit 1; }
                    else
                        [ -r "$CLEAN_IMAGE" ] || { echo 'Missing clean image.' >&2; exit 1; }
                    fi
                else
                    [ -d "$SANDBOX" ] || { echo 'Missing sandbox.' >&2; exit 1; }
                fi
                if ! ACTUAL_PORT="$(published_container_port)"; then
                    if [[ "$CONTAINER_PORT" =~ ^[0-9]+$ ]] &&
                       (( CONTAINER_PORT >= 1 && CONTAINER_PORT <= 65535 )); then
                        ACTUAL_PORT="$CONTAINER_PORT"
                    else
                        echo "Container port was not published in $STATE/container.port (or $STATE/container.endpoint)." >&2
                        exit 1
                    fi
                fi
                printf 'ENDPOINT 127.0.0.1:%s\n' "$ACTUAL_PORT"
                ;;
        esac
        ;;
    docker|podman)
        for CMD in "${DOCKER_CMD[0]}" python3; do command -v "$CMD" >/dev/null; done
        "${DOCKER_CMD[@]}" info >/dev/null
        case "$ACTION" in
            build)
                if [ "$V2_ENV" = 1 ]; then v2_validate_docker_manifest_if_present; fi
                docker_exists && { docker_check_owner; echo "STOP: $NAME already exists; use update." >&2; exit 1; }
                if [ "$V2_ENV" = 1 ]; then v2_ensure_docker_manifest; fi
                docker_build_image
                docker_create_container
                echo "Created $NAME. Run start to launch it." >&2
                ;;
            prepare-run)
                export COMPUTEMCP_SKIP_SSH_KEY=1
                if [ "${COMPUTEMCP_DEFER_DOCKER_CONTAINER:-0}" != 1 ]; then
                    ensure_safe_dir "$HOST_HOME" 700 || exit 2
                fi
                if [ "$V2_ENV" = 1 ]; then v2_validate_docker_manifest_if_present; fi
                if [ "$V2_ENV" = 1 ]; then v2_ensure_docker_manifest; fi
                if ! "${DOCKER_CMD[@]}" image inspect "$DOCKER_IMAGE" >/dev/null 2>&1; then
                    docker_build_image
                fi
                ;;
            configure)
                if [ "$V2_ENV" = 1 ]; then v2_validate_docker_manifest_if_present; fi
                if [ "$V2_ENV" = 1 ]; then v2_ensure_docker_manifest; fi
                if docker_exists; then docker_check_owner; fi
                install_authorized_key
                echo "Configured SSH public key in $HOST_HOME." >&2
                ;;
            update)
                if [ "$V2_ENV" = 1 ]; then v2_validate_docker_manifest; fi
                docker_exists || { echo 'No container to update; use build first.' >&2; exit 1; }
                docker_check_owner
                docker_install_entrypoint
                if [ "$("${DOCKER_CMD[@]}" container inspect --format '{{.State.Running}}' "$NAME")" = true ]; then
                    "${DOCKER_CMD[@]}" exec --user root "$NAME" \
                        /usr/local/bin/computemcp-entrypoint --fix-groups >&2
                fi
                ;;
            start)      docker_ensure_started ;;
            run)        docker_run ;;
            stop)       docker_exists && { docker_check_owner; "${DOCKER_CMD[@]}" stop "$NAME" >&2; }; rm -f "$STATE/container.endpoint" "$STATE/container.port" ;;
            shell)      docker_ensure_started; exec "${DOCKER_CMD[@]}" exec -it --user "$SSH_USER" --workdir "/home/$SSH_USER" "$NAME" /usr/local/bin/computemcp-shell -l ;;
            fingerprint)
                docker_ensure_started
                if [ "$V2_ENV" = 1 ]; then
                    # A network file system shows the identity only to its
                    # owner, in rootless Podman the login account, not root.
                    IDENTITY_READER=root
                    [ "$RUNTIME" != podman ] || IDENTITY_READER="$SSH_USER"
                    exec "${DOCKER_CMD[@]}" exec --user "$IDENTITY_READER" "$NAME" \
                        ssh-keygen -lf /run/computemcp-identity/ssh_host_ed25519_key.pub
                fi
                exec "${DOCKER_CMD[@]}" exec "$NAME" ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub
                ;;
            endpoint)
                docker_exists || {
                    echo "No container to query for $NAME; use build/start first." >&2
                    exit 1
                }
                docker_check_owner
                if ! ENDPOINT_VALUE="$(docker_endpoint)"; then
                    exit 1
                fi
                printf 'ENDPOINT %s\n' "$ENDPOINT_VALUE"
                ;;
        esac
        ;;
esac
