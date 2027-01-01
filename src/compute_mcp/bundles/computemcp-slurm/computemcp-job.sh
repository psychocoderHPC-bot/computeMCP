#!/usr/bin/env bash
# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
#
# computeMCP Slurm batch job: starts the container on the compute node via
# computemcp-container.sh and keeps the allocation alive.  Settings come from
# the per-job settings file passed as the first positional argument.
set -euo pipefail
umask 077

# Keep a usable non-interactive search path even if the submission exported a
# minimal environment: trusted site/tools directories stay first and the
# fixed system directories are appended only when missing.
for _SYSTEM_DIR in /usr/local/bin /usr/bin /bin; do
    case ":${PATH:-}:" in
        *":$_SYSTEM_DIR:"*) ;;
        *) PATH="${PATH:+$PATH:}$_SYSTEM_DIR" ;;
    esac
done
export PATH

: "${SLURM_JOB_ID:?Must run inside a Slurm allocation}"

# The provisioning helper passes the per-job settings file path as the first
# positional argument, which Slurm delivers verbatim even with --export=NONE.
# Source it FIRST: it exports the whole container configuration (STATE, port,
# banner timeout, runtime, ...) in THIS batch shell, so a restrictive export
# policy that strips the gateway's COMPUTEMCP_* variables cannot leave the
# direct container start below with defaults.
SETTINGS="${1:-${COMPUTEMCP_SRUN_SETTINGS_FILE:-}}"
if [ -n "$SETTINGS" ] && [ -r "$SETTINGS" ]; then
    # shellcheck disable=SC1090
    source "$SETTINGS"
fi

# Podman asks the systemd user session for a scope of its own whenever it runs,
# which would move the container out of the job: past its limits, and alive
# after its end.  Without a session bus Podman stays in the job's cgroup.
if [ "${COMPUTEMCP_CONTAINER_RUNTIME:-apptainer}" = podman ]; then
    export DBUS_SESSION_BUS_ADDRESS=unix:path=/nonexistent
fi

STATE="${COMPUTEMCP_STATE_DIR:?COMPUTEMCP_STATE_DIR is required}"
CONTAINER_PORT="${COMPUTEMCP_CONTAINER_PORT:-0}"
SSH_WAIT_SECONDS="${COMPUTEMCP_SSH_WAIT_SECONDS:-120}"

# Set when a helper reports (exit 76) that the writer marker must stay held even
# though its hold flag could not be verified.  Fail closed on the cleanup path.
WRITER_MARKER_FORCE_HOLD=0

# True (exit 0) when $STATE/writer-marker-hold exists or cannot be inspected.
# A symlink, non-regular path, foreign-owned regular file or state-directory
# inspection failure all mean hold; only a provably absent flag allows release.
writer_marker_hold_active() {
    python3 - "$STATE" "$STATE/writer-marker-hold" <<'PYHOLDCHECK'
import os
import stat
import sys

state, path = sys.argv[1:3]
try:
    st = os.lstat(state)
except OSError:
    raise SystemExit(0)
if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
    raise SystemExit(0)
if st.st_uid != os.getuid():
    raise SystemExit(0)
try:
    current = os.lstat(path)
except FileNotFoundError:
    raise SystemExit(1)
except OSError:
    raise SystemExit(0)
if stat.S_ISLNK(current.st_mode) or not stat.S_ISREG(current.st_mode):
    raise SystemExit(0)
if current.st_uid != os.getuid():
    raise SystemExit(0)
raise SystemExit(0)
PYHOLDCHECK
}

# Clear a stale hold flag from a prior attempt in this job state directory.
# Only a regular non-symlink file owned by this user is removed; anything else
# stays in place and fails the attempt closed.
clear_stale_writer_marker_hold() {
    python3 - "$STATE" "$STATE/writer-marker-hold" <<'PYSTALECLEAR'
import os
import stat
import sys

state, path = sys.argv[1:3]
try:
    st = os.lstat(state)
except FileNotFoundError:
    raise SystemExit(0)
except OSError:
    raise SystemExit(1)
if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
    raise SystemExit(1)
if st.st_uid != os.getuid():
    raise SystemExit(1)
try:
    current = os.lstat(path)
except FileNotFoundError:
    raise SystemExit(0)
except OSError:
    raise SystemExit(1)
if stat.S_ISLNK(current.st_mode) or not stat.S_ISREG(current.st_mode):
    raise SystemExit(1)
if current.st_uid != os.getuid():
    raise SystemExit(1)
try:
    os.unlink(path)
except OSError:
    raise SystemExit(1)
raise SystemExit(0)
PYSTALECLEAR
}

if [ "${COMPUTEMCP_RUN_MODE:-}" = headless ]; then
    mkdir -p "$STATE"
    HEADLESS_RESULT_WRITTEN=0
    write_headless_result() {
        local HEADLESS_RESULT_RC="$1"
        python3 - "$STATE" "$HEADLESS_RESULT_RC" "$SLURM_JOB_ID" "${COMPUTEMCP_JOB_ID:-}" <<'PYRESULT'
import json
import os
import sys
import time

state, rc_text, slurm_id, job_id = sys.argv[1:5]
try:
    rc = int(rc_text)
except ValueError:
    rc = 1
result = {
    "version": 1,
    "job_id": job_id,
    "slurm_job_id": slurm_id,
    "exit_code": rc,
    "state": "completed" if rc == 0 else "failed",
    "finished_at": time.time(),
}
path = os.path.join(state, "result.json")
tmp = "%s.tmp.%d" % (path, os.getpid())
fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
try:
    os.write(fd, json.dumps(result, sort_keys=True, separators=(",", ":")).encode("utf-8") + b"\n")
    os.fsync(fd)
finally:
    os.close(fd)
os.replace(tmp, path)
PYRESULT
        HEADLESS_RESULT_WRITTEN=1
    }
    headless_exit_result() {
        local RC=$?
        trap - EXIT
        if [ "${HEADLESS_RESULT_WRITTEN:-0}" != 1 ]; then
            write_headless_result "$RC" || true
        fi
        exit "$RC"
    }
    trap headless_exit_result EXIT
    HEADLESS_CHILD_PID=""
    HEADLESS_SIGNAL_RC=""
    HEADLESS_STARTED=0
    HEADLESS_STOP_FAILED=0
    headless_signal() {
        local SIGNAL_NUM="$1"
        trap '' TERM INT
        HEADLESS_SIGNAL_RC=$((128 + SIGNAL_NUM))
        if [ -n "$HEADLESS_CHILD_PID" ]; then
            kill -TERM "$HEADLESS_CHILD_PID" 2>/dev/null || true
            local WAIT_COUNT=0
            while kill -0 "$HEADLESS_CHILD_PID" 2>/dev/null && [ "$WAIT_COUNT" -lt 50 ]; do
                sleep 0.1
                WAIT_COUNT=$((WAIT_COUNT + 1))
            done
            if kill -0 "$HEADLESS_CHILD_PID" 2>/dev/null; then
                kill -KILL "$HEADLESS_CHILD_PID" 2>/dev/null || true
            fi
            wait "$HEADLESS_CHILD_PID" 2>/dev/null || true
            HEADLESS_CHILD_PID=""
        fi
        write_headless_result "$HEADLESS_SIGNAL_RC"
        exit "$HEADLESS_SIGNAL_RC"
    }
    trap 'headless_signal 15' TERM
    trap 'headless_signal 2' INT
fi

# Resolve the bundle directory.  Slurm may copy this batch script into its spool
# directory (e.g. JURECA /var/spool/parastation/jobs), so ``BASH_SOURCE`` points
# at the spool copy where the sibling helpers do not exist.  The provisioning
# helper exports COMPUTEMCP_BUNDLE_DIR (inherited from the environment or, more
# reliably, carried by the sourced settings file) and that is authoritative.
if [ -n "${COMPUTEMCP_BUNDLE_DIR:-}" ]; then
    SCRIPT_DIR="$COMPUTEMCP_BUNDLE_DIR"
else
    SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
fi
CONTAINER_SCRIPT="$SCRIPT_DIR/computemcp-container.sh"
[ -r "$CONTAINER_SCRIPT" ] || {
    echo "Missing container script: $CONTAINER_SCRIPT (resolved from COMPUTEMCP_BUNDLE_DIR='${COMPUTEMCP_BUNDLE_DIR:-}')" >&2
    exit 1
}

# Run a container helper action that may mutate the shared writable sandbox.
# Exit 76 means the helper could not record a verified marker hold flag and
# the marker must not be released by this job's cleanup.
run_marker_guarded_container() {
    local RC=0
    bash "$CONTAINER_SCRIPT" "$@" || RC=$?
    if [ "$RC" -eq 76 ]; then
        WRITER_MARKER_FORCE_HOLD=1
    fi
    return "$RC"
}

# A restrictive export policy can strip HOME/USER/LOGNAME.  Recover the
# account identity BEFORE the compute hook: module/Lmod initialization and
# hook lines commonly read $HOME/$USER under ``set -u``, and the container
# helpers must not run without a home either.
if [ -z "${HOME:-}" ] || [ -z "${USER:-}" ] || [ -z "${LOGNAME:-}" ]; then
    _PASSWD_ENTRY="$(getent passwd "$(id -u)" 2>/dev/null || true)"
    if [ -z "${HOME:-}" ]; then
        HOME="$(printf '%s\n' "$_PASSWD_ENTRY" | cut -d: -f6 || true)"
        if [ -z "$HOME" ]; then
            HOME="$(python3 -c 'import os,pwd; print(pwd.getpwuid(os.getuid()).pw_dir)' 2>/dev/null || true)"
        fi
        [ -n "$HOME" ] && export HOME
    fi
    if [ -z "${USER:-}" ]; then
        USER="$(id -un 2>/dev/null || true)"
        if [ -z "$USER" ]; then
            USER="$(printf '%s\n' "$_PASSWD_ENTRY" | cut -d: -f1 || true)"
        fi
        if [ -z "$USER" ]; then
            USER="$(python3 -c 'import os,pwd; print(pwd.getpwuid(os.getuid()).pw_name)' 2>/dev/null || true)"
        fi
        [ -n "$USER" ] && export USER
    fi
    if [ -z "${LOGNAME:-}" ] && [ -n "${USER:-}" ]; then
        LOGNAME="$USER"
        export LOGNAME
    fi
    unset _PASSWD_ENTRY
fi

mkdir -p "$STATE"
exec 8>"$STATE/job-run.lock"
flock -n 8 || { echo 'Another job is already using this state directory.' >&2; exit 1; }

# Fence runtime publication to this attempt (Slurm requeue/preemption reuses
# the per-job state directory); run before the compute provision hook.
rm -f "$STATE/ready" "$STATE/container.port" "$STATE/container.endpoint"
if ! clear_stale_writer_marker_hold; then
    echo "Refusing to clear unsafe writer marker hold flag at $STATE/writer-marker-hold." >&2
    exit 1
fi
for _STALE_FILE in "$STATE"/ready.* "$STATE"/container.port.tmp.* \
    "$STATE"/container.endpoint.tmp.* "$STATE"/.terminal.json.tmp-*; do
    [ -e "$_STALE_FILE" ] || continue
    rm -f -- "$_STALE_FILE"
done
unset _STALE_FILE

# Re-apply the compute provision hook; a login-node module load does not
# propagate into the allocation.  Empty is a strict no-op.
if [ -n "${COMPUTEMCP_DEPLOYMENT_ID:-}" ]; then
    COMPUTE_HOOK="${COMPUTEMCP_COMPUTE_PROVISION_ENV:-}"
else
    COMPUTE_HOOK="${COMPUTEMCP_PROVISION_ENV:-}"
fi
if [ -n "$COMPUTE_HOOK" ]; then
    while IFS= read -r LINE; do
        [ -n "$LINE" ] || continue
        TRIMMED="${LINE#"${LINE%%[![:space:]]*}"}"
        if [[ "$TRIMMED" =~ ^module([[:space:]]|$) ]] &&
            ! type -t module >/dev/null 2>&1; then
            echo "Provision hook (compute) runs 'module' but the module system is not initialized in this non-interactive shell. Add an explicit trusted site initialization line before it (for example 'source /etc/profile.d/modules.sh') to the queue compute provision-env; the full login environment is not inherited." >&2
            exit 1
        fi
        eval "$LINE"
    done <<< "$COMPUTE_HOOK"
fi

# Per-job readiness marker.  The batch job owns one state directory, so the
# name need not carry the Slurm id (and must not collide across co-located jobs).
READY="$STATE/ready"
STARTED=0
HEADLESS_STARTED=0
# Write $COMPUTEMCP_STATE_DIR/terminal.json atomically (0600, no symlink).
write_terminal_evidence() {
    [ "${COMPUTEMCP_JOB_ID:-default}" != default ] || return 0
    [ "${COMPUTEMCP_CONTAINER_RUNTIME:-apptainer}" = apptainer ] || return 0
    [ "${COMPUTEMCP_ROOT_MODE:-fakeroot}" != clean ] || return 0
    [ -n "${STATE:-}" ] || return 0
    python3 - "$STATE" "$COMPUTEMCP_JOB_ID" "computemcp-job:cleanup" <<'PYTERMINAL'
import json, os, stat, sys, time
state, job, source = sys.argv[1:4]
try:
    st = os.lstat(state)
except OSError:
    raise SystemExit(0)
if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
    raise SystemExit(1)
target = os.path.join(state, "terminal.json")
try:
    tst = os.lstat(target)
except FileNotFoundError:
    pass
except OSError:
    raise SystemExit(1)
else:
    if stat.S_ISLNK(tst.st_mode) or not stat.S_ISREG(tst.st_mode):
        raise SystemExit(1)
data = (json.dumps({"job_id": job, "terminal": True, "state": "terminal",
    "source": source, "written_at": int(time.time())},
    sort_keys=True, separators=(",", ":")) + "\n").encode()
tmp = "%s/.terminal.json.tmp-%d" % (state, os.getpid())
try:
    os.unlink(tmp)
except OSError:
    pass
fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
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
    dfd = os.open(state, os.O_RDONLY)
    try:
        os.fsync(dfd)
    finally:
        os.close(dfd)
except OSError:
    pass
PYTERMINAL
}
cleanup() {
    local STOP_RC=0
    rm -f "$READY" "$STATE/ready".* 2>/dev/null || true
    if [ "$STARTED" = 1 ]; then
        bash "$CONTAINER_SCRIPT" stop || STOP_RC=$?
    elif [ "${HEADLESS_STARTED:-0}" = 1 ]; then
        bash "$CONTAINER_SCRIPT" stop >/dev/null 2>&1 || STOP_RC=$?
        if [ "${COMPUTEMCP_CONTAINER_RUNTIME:-apptainer}" != apptainer ]; then
            rm -f "$STATE/headless.cid" 2>/dev/null || true
        fi
    fi
    if [ -n "${HEADLESS_HEARTBEAT_PID:-}" ]; then
        kill "$HEADLESS_HEARTBEAT_PID" 2>/dev/null || true
        wait "$HEADLESS_HEARTBEAT_PID" 2>/dev/null || true
        HEADLESS_HEARTBEAT_PID=""
    fi
    if [ "$STOP_RC" = 0 ] && [ "${HEADLESS_STOP_FAILED:-0}" != 1 ]; then
        write_terminal_evidence || true
        if [ "${COMPUTEMCP_SANDBOX_MARKER_HELD:-0}" = 1 ]; then
            if [ "${COMPUTEMCP_PREPARED_SANDBOX:-0}" = 1 ]; then
                bash "$CONTAINER_SCRIPT" sandbox-marker reader-release >/dev/null 2>&1 || true
            elif [ "${WRITER_MARKER_FORCE_HOLD:-0}" = 1 ] || writer_marker_hold_active; then
                # The deferred configure/build failed or its hold flag could
                # not be verified; keep the writer marker so a later derived
                # prepare refuses the stale stamp/sandbox.
                :
            else
                bash "$CONTAINER_SCRIPT" sandbox-marker writer-release >/dev/null 2>&1 || true
            fi
        fi
        rm -f "$STATE/container.port" "$STATE/container.endpoint" \
            "$STATE/container.port.tmp".* "$STATE/container.endpoint.tmp".* 2>/dev/null || true
    fi
}
cleanup_and_result() {
    local RC=$?
    trap - EXIT
    cleanup || true
    if [ "${HEADLESS_RESULT_WRITTEN:-0}" != 1 ]; then
        write_headless_result "$RC" || true
    fi
    exit "$RC"
}
if [ "${COMPUTEMCP_RUN_MODE:-}" = headless ]; then
    trap cleanup_and_result EXIT
else
    trap cleanup EXIT
    trap 'exit 0' TERM INT
fi
rm -f "$READY" 2>/dev/null || true

# Data-directory activation gate.  Jobs submitted with a nonempty data
# selection have a validated mount plan written to ``$STATE/data-plan.json`` by
# the trusted provisioning helper.  On the allocated compute node the deployed
# container helper validates sources, publishes the bounded activation request,
# waits for the one-use gateway decision, consumes it and re-validates sources
# before any build, container start or user command.  Jobs without a plan file
# keep the unchanged baseline startup path.
DATA_PLAN_FILE="$STATE/data-plan.json"
if [ -e "$DATA_PLAN_FILE" ] || [ -L "$DATA_PLAN_FILE" ]; then
    bash "$CONTAINER_SCRIPT" data-gate "$STATE" "$DATA_PLAN_FILE" \
        "${COMPUTEMCP_JOB_ID:-}" "${COMPUTEMCP_DEPLOYMENT_GENERATION:-}" \
        "${COMPUTEMCP_SYSTEM:-}" "${COMPUTEMCP_DATA_ACTIVATION_TIMEOUT:-600}"
    export COMPUTEMCP_DATA_PLAN_FILE="$DATA_PLAN_FILE"
    export COMPUTEMCP_DATA_ACTIVATION_LEASE_REQUIRED=1
elif [ -n "${COMPUTEMCP_DEPLOYMENT_GENERATION:-}" ] || [ -n "${COMPUTEMCP_DATA_ACTIVATION_TIMEOUT:-}" ]; then
    echo "Data-enabled job is missing its mount plan: $DATA_PLAN_FILE" >&2
    exit 2
else
    unset COMPUTEMCP_DATA_PLAN_FILE
fi

# Apptainer fakeroot writers serialize on the selected writable sandbox.
if [ -n "${COMPUTEMCP_DEPLOYMENT_ID:-}" ] && [ "${COMPUTEMCP_ROOT_MODE:-fakeroot}" != clean ] && [ "${COMPUTEMCP_CONTAINER_RUNTIME:-apptainer}" = apptainer ] && [ "${COMPUTEMCP_PREPARED_SANDBOX:-0}" != 1 ]; then
    WRITABLE_SANDBOX="${COMPUTEMCP_WRITABLE_SANDBOX_DIR:?COMPUTEMCP_WRITABLE_SANDBOX_DIR is required}"
    WRITABLE_LOCK="${WRITABLE_SANDBOX}.lock"
    python3 - "$WRITABLE_LOCK" <<'PYLOCK'
import os
import re
import stat
import sys

lock = sys.argv[1]
parent = lock.rsplit("/", 1)[0]
if (
    not lock.startswith("/")
    or lock.endswith("/")
    or "//" in lock
    or any(ch in lock for ch in "\x00\r\n")
    or not re.match(r"^/[A-Za-z0-9._/@+=-]*$", lock)
):
    raise SystemExit("invalid writable sandbox lock path")
parts = lock.split("/")[1:]
if any(part in ("", ".", "..") for part in parts):
    raise SystemExit("invalid writable sandbox lock path")
current = "/"
for part in parts[:-1]:
    current = os.path.join(current, part)
    if os.path.islink(current):
        raise SystemExit("refusing symlink in writable sandbox path: %s" % current)
    try:
        os.mkdir(current, 0o700)
    except FileExistsError:
        if os.path.islink(current) or not os.path.isdir(current):
            raise SystemExit("invalid writable sandbox path component: %s" % current)
final = os.path.join(current, parts[-1])
try:
    final_stat = os.lstat(final)
except FileNotFoundError:
    pass
else:
    if stat.S_ISLNK(final_stat.st_mode):
        raise SystemExit("refusing symlink in writable sandbox path: %s" % final)
    if not stat.S_ISREG(final_stat.st_mode):
        raise SystemExit("invalid writable sandbox lock path component: %s" % final)
os.chmod(parent, 0o700)
PYLOCK
    exec 7>"$WRITABLE_LOCK"
    current_ms() {
        local N
        N="$(date +%s%N 2>/dev/null || true)"
        if [[ "$N" =~ ^[0-9]{19}$ ]]; then echo $((10#$N / 1000000)); else echo $(( $(date +%s) * 1000 )); fi
    }
    LOCK_DEADLINE="$(python3 - "${COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS:-}" "${SLURM_JOB_END_TIME:-}" <<'PYLOCKWAIT'
import math, sys, time
DEFAULT_WAIT_SECONDS = 3600.0
MAX_WAIT_SECONDS = 86400.0
budget, end = sys.argv[1:3]
now = time.time()
value = DEFAULT_WAIT_SECONDS
if budget:
    try:
        value = float(budget)
    except ValueError:
        raise SystemExit("invalid COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS")
    if not budget.replace(".", "", 1).isdigit() or budget.count(".") > 1 or value < 0 or not math.isfinite(value) or value > MAX_WAIT_SECONDS:
        raise SystemExit("invalid COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS")
    if value == 0:
        value = DEFAULT_WAIT_SECONDS
deadline = now + value
if end and end.isdigit():
    deadline = min(deadline, max(now, int(end) - 30))
print(int(deadline * 1000))
PYLOCKWAIT
)" || { echo "Invalid writable-sandbox lock wait configuration." >&2; exit 2; }
    if ! flock -n 7; then
        WAIT_START="$(current_ms)"
        lock_timeout() { printf 'Writable sandbox %s remained busy after %d.%03ds (timed out waiting for the writable-sandbox lock); refusing a concurrent writer.\n' "$WRITABLE_SANDBOX" "$((($1-WAIT_START)/1000))" "$((($1-WAIT_START)%1000))" >&2; exit 75; }
        echo "Writable sandbox $WRITABLE_SANDBOX is busy; waiting for the current writer to finish." >&2
        while :; do
            NOW="$(current_ms)"
            if [ "$LOCK_DEADLINE" != unlimited ] && [ "$NOW" -ge "$LOCK_DEADLINE" ]; then lock_timeout "$NOW"; fi
            SLEEP_MS=1000
            if [ "$LOCK_DEADLINE" != unlimited ]; then
                LEFT=$((LOCK_DEADLINE - NOW))
                [ "$LEFT" -gt 0 ] || LEFT=1
                [ "$LEFT" -lt "$SLEEP_MS" ] && SLEEP_MS="$LEFT"
            fi
            sleep "$(printf '%d.%03d' "$((SLEEP_MS / 1000))" "$((SLEEP_MS % 1000))")" 7>&- 8>&- &
            wait "$!" || true
            NOW="$(current_ms)"
            if [ "$LOCK_DEADLINE" != unlimited ] && [ "$NOW" -ge "$LOCK_DEADLINE" ]; then lock_timeout "$NOW"; fi
            if flock -n 7; then break; fi
        done
        NOW="$(current_ms)"
        printf 'Acquired writable sandbox lock for %s after %d.%03ds.\n' "$WRITABLE_SANDBOX" "$(((NOW-WAIT_START)/1000))" "$(((NOW-WAIT_START)%1000))" >&2
    fi
    bash "$CONTAINER_SCRIPT" sandbox-marker writer-acquire >/dev/null
    export COMPUTEMCP_SANDBOX_MARKER_HELD=1
    export COMPUTEMCP_WRITABLE_LOCK_HELD=1
fi
# Prepared-sandbox readers take a shared-storage reader marker, no flock.
if [ -n "${COMPUTEMCP_DEPLOYMENT_ID:-}" ] && [ "${COMPUTEMCP_ROOT_MODE:-fakeroot}" != clean ] && [ "${COMPUTEMCP_CONTAINER_RUNTIME:-apptainer}" = apptainer ] && [ "${COMPUTEMCP_PREPARED_SANDBOX:-0}" = 1 ]; then
    WRITABLE_SANDBOX="${COMPUTEMCP_WRITABLE_SANDBOX_DIR:?COMPUTEMCP_WRITABLE_SANDBOX_DIR is required}"
    bash "$CONTAINER_SCRIPT" sandbox-marker reader-acquire >/dev/null
    export COMPUTEMCP_SANDBOX_MARKER_HELD=1
fi

# True when the runtime artifact a compute-node build would create exists.
docker_container_exists() {
    local NAME JOB_ID SYSTEM SUFFIX REMOTE_UID
    JOB_ID="${COMPUTEMCP_JOB_ID:-default}"
    SYSTEM="${COMPUTEMCP_SYSTEM:-computemcp}"
    if [ -n "${COMPUTEMCP_CONTAINER_NAME:-}" ]; then
        NAME="$COMPUTEMCP_CONTAINER_NAME"
    else
        SUFFIX=""
        if [ -n "${COMPUTEMCP_DEPLOYMENT_ID:-}" ]; then
            SUFFIX="$(python3 -c 'import hashlib, sys
print("-" + hashlib.sha256(sys.argv[1].encode("utf-8")).hexdigest()[:12])' "$COMPUTEMCP_DEPLOYMENT_ID")"
        fi
        REMOTE_UID="$(id -u 2>/dev/null || true)"
        if [ -n "$REMOTE_UID" ]; then
            NAME="computemcp-$REMOTE_UID-$SYSTEM$SUFFIX"
        else
            NAME="computemcp-$SYSTEM$SUFFIX"
        fi
        [ "$JOB_ID" = default ] || NAME="$NAME-$JOB_ID"
    fi
    command -v "$COMPUTEMCP_CONTAINER_RUNTIME" >/dev/null 2>&1 || return 1
    "$COMPUTEMCP_CONTAINER_RUNTIME" container inspect "$NAME" >/dev/null 2>&1
}

COMPUTE_RUNTIME_CONFIGURED=0
# build-location = compute builds/configures the sandbox on this first
# allocated node; login (default) is a no-op here.
if [ "${COMPUTEMCP_RUN_MODE:-}" != headless ] && [ "${COMPUTEMCP_BUILD_LOCATION:-login}" = compute ] && [ "${COMPUTEMCP_ROOT_MODE:-fakeroot}" != clean ] && [ "${COMPUTEMCP_PREPARED_SANDBOX:-0}" != 1 ]; then
    if [ "${COMPUTEMCP_CONTAINER_RUNTIME:-apptainer}" != apptainer ]; then
        if ! docker_container_exists; then
            echo "Container missing; building and creating it on the compute node (build-location = compute)." >&2
            run_marker_guarded_container build
            COMPUTE_RUNTIME_CONFIGURED=1
        fi
    else
        BUILD_SANDBOX="${COMPUTEMCP_SANDBOX_DIR:-}"
        if [ -z "$BUILD_SANDBOX" ]; then
            BUILD_SANDBOX="${COMPUTEMCP_STORAGE_ROOT:?COMPUTEMCP_SANDBOX_DIR or COMPUTEMCP_STORAGE_ROOT is required}/${COMPUTEMCP_SYSTEM:?COMPUTEMCP_SYSTEM is required}/sandbox"
        fi
        if [ ! -d "$BUILD_SANDBOX" ]; then
            echo "Sandbox missing; building and configuring it on the compute node (build-location = compute)." >&2
            # ``build`` runs the runtime build and the immediate configure (the
            # container script's build action ends in configure for both runtimes),
            # so the SSH key from the settings file is installed here too.
            run_marker_guarded_container build
            COMPUTE_RUNTIME_CONFIGURED=1
        elif [ -n "${COMPUTEMCP_DEPLOYMENT_ID:-}" ] && [ -n "${COMPUTEMCP_WRITABLE_SANDBOX_DIR:-}" ] && [ ! -d "${COMPUTEMCP_WRITABLE_SANDBOX_DIR}" ]; then
            echo "Writable sandbox missing; creating it from the protected template on the compute node." >&2
            run_marker_guarded_container configure
            COMPUTE_RUNTIME_CONFIGURED=1
        fi
    fi
fi

# Interactive Apptainer fakeroot jobs defer writable/home preparation to the
# compute node; configure under the inherited lock before start when deferred.
if [ "${COMPUTEMCP_RUN_MODE:-}" != headless ] \
    && [ "${COMPUTE_RUNTIME_CONFIGURED:-0}" != 1 ] \
    && [ "${COMPUTEMCP_CONTAINER_RUNTIME:-apptainer}" = apptainer ] \
    && [ "${COMPUTEMCP_ROOT_MODE:-fakeroot}" != clean ] \
    && [ "${COMPUTEMCP_PREPARED_SANDBOX:-0}" != 1 ] \
    && [ -n "${COMPUTEMCP_DEPLOYMENT_ID:-}" ] \
    && [ -n "${COMPUTEMCP_WRITABLE_SANDBOX_DIR:-}" ] \
    && { [ -f "$STATE/writable-deferred" ] || [ -n "${COMPUTEMCP_DATA_PLAN_FILE:-}" ] || [ ! -d "$COMPUTEMCP_WRITABLE_SANDBOX_DIR" ]; }; then
    echo "Preparing Apptainer writable sandbox and home on the compute node under the writable-sandbox lock." >&2
    run_marker_guarded_container configure
fi

# Headless one-shot execution: no sshd, no relay, no ready marker.  The
# protected run payload was validated by the trusted helper; decode it into
# NUL-delimited files in the per-job state directory and execute the command
# through the runtime's one-shot path.  The container process inherits only
# the explicit runtime environment built by computemcp-container.sh.
if [ "${COMPUTEMCP_RUN_MODE:-}" = headless ]; then
    if [ "${COMPUTEMCP_JOB_KIND:-}" != private ]; then
        echo "Headless jobs must be private." >&2
        exit 2
    fi
    RUN_PAYLOAD="${COMPUTEMCP_RUN_PAYLOAD:-}"
    if [ -z "$RUN_PAYLOAD" ]; then
        echo "COMPUTEMCP_RUN_PAYLOAD is required for a headless job." >&2
        exit 2
    fi
    mkdir -p "$STATE"
    python3 - "$RUN_PAYLOAD" "$STATE" <<'PYRUN'
import base64
import json
import os
import sys

payload_b64, state = sys.argv[1:3]
try:
    raw = base64.b64decode(payload_b64.encode("ascii"), validate=True)
    if len(raw) > 49152 or b"\x00" in raw:
        raise ValueError("payload too large")
    payload = json.loads(raw.decode("utf-8"))
except Exception as exc:
    raise SystemExit("invalid headless run payload: %s" % exc)
if not isinstance(payload, dict) or set(payload) != {"version", "argv", "env", "cwd"}:
    raise SystemExit("invalid headless run payload shape")
if payload.get("version") != 1:
    raise SystemExit("invalid headless run payload version")
argv = payload.get("argv")
env = payload.get("env")
cwd = payload.get("cwd")
if (
    not isinstance(argv, list)
    or not argv
    or any(not isinstance(item, str) or not item or "\x00" in item or "\r" in item for item in argv)
):
    raise SystemExit("invalid headless argv")
if not argv[0]:
    raise SystemExit("invalid headless executable")
if not isinstance(env, dict) or any(
    not isinstance(key, str) or not isinstance(value, str)
    for key, value in env.items()
):
    raise SystemExit("invalid headless env")
if cwd is not None and not isinstance(cwd, str):
    raise SystemExit("invalid headless cwd")


def atomic_write(name, data):
    path = os.path.join(state, name)
    if os.path.islink(path):
        raise SystemExit("refusing symlink: " + path)
    tmp = "%s.tmp.%d" % (path, os.getpid())
    fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    try:
        os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, path)


atomic_write("run.argv", b"".join(item.encode("utf-8") + b"\x00" for item in argv))
atomic_write(
    "run.env",
    b"".join(
        (key + "=" + value).encode("utf-8") + b"\x00"
        for key, value in sorted(env.items())
    ),
)
atomic_write("run.cwd", ((cwd or "") + "\n").encode("utf-8"))
PYRUN
    set +e
    COMPUTEMCP_SKIP_SSH_KEY=1 bash "$CONTAINER_SCRIPT" prepare-run &
    HEADLESS_CHILD_PID=$!
    wait "$HEADLESS_CHILD_PID"
    HEADLESS_RC=$?
    HEADLESS_CHILD_PID=""
    if [ "$HEADLESS_RC" -eq 76 ]; then
        WRITER_MARKER_FORCE_HOLD=1
    fi
    if [ -z "$HEADLESS_SIGNAL_RC" ] && [ "$HEADLESS_RC" -eq 0 ]; then
        if [ "${COMPUTEMCP_CONTAINER_RUNTIME:-apptainer}" != apptainer ]; then
            if ! printf '%010d\n' "$(date +%s)" > "$STATE/headless-heartbeat"; then
                echo "Failed to initialize headless heartbeat." >&2
                HEADLESS_RC=1
            else
                (
                    exec 5>&- 6>&- 7>&- 8>&-
                    exec python3 - "$STATE/headless-heartbeat" <<'PYHEARTBEAT'
import os
import sys
import time

fd = os.open(sys.argv[1], os.O_WRONLY)
try:
    while True:
        data = ("%010d\n" % int(time.time())).encode("ascii")
        os.lseek(fd, 0, os.SEEK_SET)
        os.write(fd, data)
        time.sleep(2)
finally:
    os.close(fd)
PYHEARTBEAT
                ) &
                HEADLESS_HEARTBEAT_PID=$!
            fi
        fi
        if [ "$HEADLESS_RC" -eq 0 ]; then
            HEADLESS_STARTED=1
            COMPUTEMCP_SKIP_SSH_KEY=1 bash "$CONTAINER_SCRIPT" run &
            HEADLESS_CHILD_PID=$!
            wait "$HEADLESS_CHILD_PID"
            HEADLESS_RC=$?
            HEADLESS_CHILD_PID=""
            HEADLESS_STARTED=0
            if [ "${COMPUTEMCP_CONTAINER_RUNTIME:-apptainer}" = apptainer ] && [ "${COMPUTEMCP_ROOT_MODE:-fakeroot}" != clean ]; then
                bash "$CONTAINER_SCRIPT" stop >/dev/null 2>&1 || HEADLESS_STOP_FAILED=1
            fi
        fi
        if [ -n "${HEADLESS_HEARTBEAT_PID:-}" ]; then
            kill "$HEADLESS_HEARTBEAT_PID" 2>/dev/null || true
            wait "$HEADLESS_HEARTBEAT_PID" 2>/dev/null || true
            HEADLESS_HEARTBEAT_PID=""
        fi
    fi
    if [ -n "$HEADLESS_SIGNAL_RC" ]; then
        HEADLESS_RC="$HEADLESS_SIGNAL_RC"
    fi
    set -e
    write_headless_result "$HEADLESS_RC"
    exit "$HEADLESS_RC"
fi

# Start the container directly on this batch node (not inside an srun step:
# the instance lifetime is tied to the step).  Mark the attempt before
# invoking container.sh so cleanup stops a runtime left by a post-start failure.
STARTED=1
bash "$CONTAINER_SCRIPT" start

# Wait for the banner on the published port, never on the raw request value
# (Slurm default 0 means "pick an ephemeral port").
ACTUAL_CONTAINER_PORT=""
if [ -s "$STATE/container.port" ]; then
    ACTUAL_CONTAINER_PORT="$(head -n 1 "$STATE/container.port" || true)"
fi
if ! { [[ "$ACTUAL_CONTAINER_PORT" =~ ^[0-9]+$ ]] &&
       (( ACTUAL_CONTAINER_PORT >= 1 && ACTUAL_CONTAINER_PORT <= 65535 )); }; then
    ACTUAL_CONTAINER_PORT=""
fi
# Fall back to the published endpoint host port when container.port is missing
# (older container script, or a Docker run that only wrote container.endpoint).
if [ -z "$ACTUAL_CONTAINER_PORT" ] && [ -s "$STATE/container.endpoint" ]; then
    ENDPOINT_VALUE="$(head -n 1 "$STATE/container.endpoint" || true)"
    ENDPOINT_PORT="${ENDPOINT_VALUE##*:}"
    if [[ "$ENDPOINT_PORT" =~ ^[0-9]+$ ]] &&
        (( ENDPOINT_PORT >= 1 && ENDPOINT_PORT <= 65535 )); then
        ACTUAL_CONTAINER_PORT="$ENDPOINT_PORT"
    fi
fi
# Last resort: a concrete nonzero request (direct/legacy calls only).
if [ -z "$ACTUAL_CONTAINER_PORT" ] && [[ "$CONTAINER_PORT" =~ ^[0-9]+$ ]] &&
    (( CONTAINER_PORT >= 1 && CONTAINER_PORT <= 65535 )); then
    ACTUAL_CONTAINER_PORT="$CONTAINER_PORT"
fi
if [ -z "$ACTUAL_CONTAINER_PORT" ]; then
    echo "Container port was not published in $STATE/container.port (or $STATE/container.endpoint), and the request value '$CONTAINER_PORT' is not a usable port (0 means ephemeral)." >&2
    exit 1
fi

# Publish the node only after the container serves an SSH banner.  One
# wall-clock deadline bounds the whole wait, including reads: a server that
# dribbles bytes without completing a valid banner cannot keep the read alive
# past SSH_WAIT_SECONDS.
python3 - "$ACTUAL_CONTAINER_PORT" "$SSH_WAIT_SECONDS" <<'PY'
import socket
import time
import sys

port = int(sys.argv[1])
deadline = time.monotonic() + int(sys.argv[2])


def time_left():
    return deadline - time.monotonic()


while time_left() > 0:
    try:
        with socket.create_connection(
            ("127.0.0.1", port), timeout=max(0.05, min(2.0, time_left()))
        ) as sock:
            buffer = b""
            lines = 0
            while time_left() > 0 and lines < 20:
                sock.settimeout(max(0.05, min(2.0, time_left())))
                try:
                    chunk = sock.recv(4096)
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
raise SystemExit(f"Container SSH server did not become ready on port {port}")
PY

NODE="$(hostname -s)"
TEMP_READY="$(mktemp "$STATE/ready.XXXXXX")"
printf '%s\n' "$NODE" > "$TEMP_READY"
mv -- "$TEMP_READY" "$READY"
echo "Container ready on $NODE, port $ACTUAL_CONTAINER_PORT." >&2

# Keep the allocation alive; the EXIT trap stops the container on termination.
while :; do
    sleep 10 7>&- 8>&- &
    wait "$!"
done
