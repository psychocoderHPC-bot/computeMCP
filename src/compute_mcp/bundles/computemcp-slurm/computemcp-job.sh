#!/usr/bin/env bash
# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
#
# computeMCP Slurm batch job.
#
# Runs inside the allocation on the compute node.  It starts the container via
# computemcp-container.sh (on the first node) and then keeps the allocation
# alive.  The container configuration comes from the per-job settings file whose
# path the provisioning helper passes as the first positional argument (with
# COMPUTEMCP_SRUN_SETTINGS_FILE as an environment fallback).  The settings file
# also carries COMPUTEMCP_SRUN_ARGS for the relay's ``--connect`` job steps; the
# relay reads them via COMPUTEMCP_CPU_BIND from the environment the login node
# exported, so this batch script does not parse them.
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

STATE="${COMPUTEMCP_STATE_DIR:?COMPUTEMCP_STATE_DIR is required}"
CONTAINER_PORT="${COMPUTEMCP_CONTAINER_PORT:-0}"
SSH_WAIT_SECONDS="${COMPUTEMCP_SSH_WAIT_SECONDS:-120}"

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

# Apply the provision hook again on the compute node: a login-node ``module
# load`` / ``source`` does not propagate into the allocation.  For canonical
# queue-local environments the compute hook is the separate, independently
# resolved COMPUTEMCP_COMPUTE_PROVISION_ENV; legacy targets keep the original
# COMPUTEMCP_PROVISION_ENV behavior.  Absent/empty is a strict no-op;
# set -euo pipefail aborts on any failing line.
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

mkdir -p "$STATE"
exec 8>"$STATE/job-run.lock"
flock -n 8 || { echo 'Another job is already using this state directory.' >&2; exit 1; }

# Fence per-attempt runtime publication to THIS allocation attempt.  Slurm
# requeue/preemption re-runs this batch script on the same per-job state
# directory; a ready node or container port/endpoint left by the previous
# (dead) attempt must never make observe/attach report the old node or dial
# the old port after the new attempt starts.
rm -f "$STATE/ready" "$STATE/container.port" "$STATE/container.endpoint"
for _STALE_FILE in "$STATE"/ready.* "$STATE"/container.port.tmp.* \
    "$STATE"/container.endpoint.tmp.*; do
    [ -e "$_STALE_FILE" ] || continue
    rm -f -- "$_STALE_FILE"
done
unset _STALE_FILE

# Canonical fakeroot deployments serialize writers with an exclusive lifetime
# lock on the job's selected private/shared writable sandbox.  A second job for
# the same client/environment (or shared copy) is refused before any build or
# container write; different clients have distinct lock paths and run safely in
# parallel.  Clean deployments use disposable tmpfs writes and need no lock.
if [ -n "${COMPUTEMCP_DEPLOYMENT_ID:-}" ] && [ "${COMPUTEMCP_ROOT_MODE:-fakeroot}" != clean ]; then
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
    if ! flock -n 7; then
        echo "Writable sandbox $WRITABLE_SANDBOX is already in use; refusing a concurrent writer." >&2
        exit 75
    fi
    export COMPUTEMCP_WRITABLE_LOCK_HELD=1
fi

# Per-job readiness marker.  The batch job owns one state directory, so the
# name need not carry the Slurm id (and must not collide across co-located jobs).
READY="$STATE/ready"
STARTED=0
cleanup() {
    rm -f "$READY" "$STATE/ready".* "$STATE/container.port" \
        "$STATE/container.endpoint" 2>/dev/null || true
    if [ "$STARTED" = 1 ]; then
        bash "$CONTAINER_SCRIPT" stop || true
    fi
    rm -f "$STATE/container.port" "$STATE/container.endpoint" \
        "$STATE/container.port.tmp".* "$STATE/container.endpoint.tmp".*
}
trap cleanup EXIT
trap 'exit 0' TERM INT
rm -f "$READY" 2>/dev/null || true

# True when this node already has the runtime artifact a compute-node build
# would create.  Apptainer tracks its sandbox template directory; Docker
# containers live in the daemon and never create COMPUTEMCP_SANDBOX_DIR, so
# probe the daemon by the same derived name container.sh uses.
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
    command -v docker >/dev/null 2>&1 || return 1
    docker container inspect "$NAME" >/dev/null 2>&1
}

# Compute-node build.  When the gateway configures ``build-location = compute``
# (an architecture-mismatched partition, e.g. an ARM partition whose login nodes
# are x86-64), the login node skipped the build and this batch script -- which
# runs ON the first allocated node -- builds and configures the sandbox here, so
# the sandbox matches the compute architecture.  build_location = login (the
# default) is a strict no-op: the existing container is started below.  The
# settings file already exported COMPUTEMCP_SSH_PUBLIC_KEY (or the provision
# helper's resolve_ssh_key fallback ran on the login node), so configure installs
# the key.  The sandbox path falls back the same way as the other scripts.
if [ "${COMPUTEMCP_BUILD_LOCATION:-login}" = compute ] && [ "${COMPUTEMCP_ROOT_MODE:-fakeroot}" != clean ]; then
    if [ "${COMPUTEMCP_CONTAINER_RUNTIME:-apptainer}" = docker ]; then
        if ! docker_container_exists; then
            echo "Docker container missing; building and creating it on the compute node (build-location = compute)." >&2
            bash "$CONTAINER_SCRIPT" build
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
            bash "$CONTAINER_SCRIPT" build
        elif [ -n "${COMPUTEMCP_DEPLOYMENT_ID:-}" ] && [ -n "${COMPUTEMCP_WRITABLE_SANDBOX_DIR:-}" ] && [ ! -d "${COMPUTEMCP_WRITABLE_SANDBOX_DIR}" ]; then
            echo "Writable sandbox missing; creating it from the protected template on the compute node." >&2
            bash "$CONTAINER_SCRIPT" configure
        fi
    fi
fi

# Start the container DIRECTLY on this batch node.  It must NOT run inside an
# ``srun`` job step: under fakeroot/root-mapped Apptainer the instance's
# lifetime is tied to the step, so when the step command exits the scheduler
# tears down the step cgroup and kills the instance ("no instance found" moments
# later, even though ``instance start`` reported success).  The batch process
# keeps the allocation alive, so the instance it starts here survives.  The
# settings file was already sourced above, so this shell owns the full
# COMPUTEMCP_* environment regardless of the user's --export policy.  SRUN_ARGS
# apply only to the relay's internal ``--connect`` steps, not to starting the
# instance, so they are not passed here.
# Mark the start as attempted BEFORE invoking container.sh: a post-start
# failure (banner/endpoint publication) can leave a running Docker container
# or Apptainer instance behind even though the script exits non-zero.  Cleanup
# must stop that runtime object instead of leaking it with the allocation.
STARTED=1
bash "$CONTAINER_SCRIPT" start

# The container script picks the actual reachable port at start time and
# publishes it in the per-job state directory.  Apptainer publishes the node
# loopback port; Docker publishes the concrete EPHEMERAL HOST port its
# ``127.0.0.1::<container-port>`` mapping was assigned, because that host port
# (not the in-container port) is what a process on the compute node can dial.
# Wait for the banner on THAT port, never on the raw request value: the Slurm
# default request is 0 (\"pick an ephemeral port\"), which is not a readiness
# value and must be rejected rather than waited on.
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
