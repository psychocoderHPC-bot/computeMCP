#!/usr/bin/env bash
# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
#
# computeMCP Slurm provisioning entry point, run on the Slurm login node.
#
# Actions:
#   submit   - submit one allocation (sbatch --parsable), persist its native id
#              and return immediately; no queue wait and no relay.
#   observe  - report the current job state (pending/starting/ready/terminal)
#              without blocking and without starting anything.
#   attach   - wait/poll until the allocation publishes readiness, then start
#              (or reuse) this job's login-node relay and print ENDPOINT.
#   cancel   - explicit, authorized scancel of this job plus relay shutdown.
#   detach   - stop the relay only; never scancel.  Used by shutdown.
#   stop     - direct targets stop their container; Slurm targets detach.
#   status   - print the tracked job state/endpoint.
#   shell    - interactive shell in the tracked allocation.
#
# The command may be given as ``computemcp-provision.sh <action> [job_id]``.
# ``job_id`` is the opaque computeMCP job identity; when omitted it comes from
# COMPUTEMCP_JOB_ID and otherwise defaults to the stable legacy id ``default``.
# Each job owns a state directory under ``<state-root>/jobs/<job_id>/`` so
# co-located jobs never share a jobid, relay port, PID or readiness file.
#
# Stages are strictly separate: SBATCH_ARGS request the allocation; the batch
# script sources the settings file for the container configuration and starts
# the container directly on the batch node; SRUN_ARGS are consumed by the
# relay's per-connection srun steps.  They are never copied between each other
# or merged.
#
# Settings-file transport: the helper writes a per-job settings file (the
# container configuration plus COMPUTEMCP_SRUN_ARGS) and passes its path to the
# batch script as a positional argument (``sbatch ... job.sh SETTINGS``).
# Slurm passes positional arguments to the batch script verbatim, so this
# survives ``--export=NONE`` and any custom export policy without the helper
# touching the user's ``--export``.
set -euo pipefail
umask 077

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
CONTAINER_SCRIPT="$SCRIPT_DIR/computemcp-container.sh"
JOB_SCRIPT="$SCRIPT_DIR/computemcp-job.sh"
RELAY="$SCRIPT_DIR/computemcp-relay.py"
# The scheduler may copy computemcp-job.sh into its spool directory and run it
# there, so the batch script cannot rely on BASH_SOURCE to find its siblings.
# Export the real bundle directory and transport it through the per-job
# settings file (see write_settings) so the job finds computemcp-container.sh.
export COMPUTEMCP_BUNDLE_DIR="$SCRIPT_DIR"

ACTION="${1:-}"
shift || true
case "$ACTION" in
    prepare|submit|observe|attach|cancel|detach|stop|shell|status) ;;
    *)
        echo "Usage: bash $0 [prepare|submit|observe|attach|cancel|detach|stop|shell|status] [job_id]" >&2
        exit 2
        ;;
esac

# --- Job identity -----------------------------------------------------------
# The positional argument wins over the environment so a caller can address a
# specific job explicitly.  ``default`` keeps the pre-multi-job single-job path
# working (and is the only id the current gateway knows).
JOB_ID_ARG="${1:-}"
if [ -n "$JOB_ID_ARG" ]; then
    shift
fi
if [ -z "$JOB_ID_ARG" ] && [ -z "${COMPUTEMCP_JOB_ID:-}" ] &&
    [ -n "${COMPUTEMCP_STATE_DIR:-}" ] &&
    [ "$(basename -- "$(dirname -- "$COMPUTEMCP_STATE_DIR")")" = jobs ]; then
    # The caller addressed the job by its per-job state directory.
    JOB_ID_ARG="$(basename -- "$COMPUTEMCP_STATE_DIR")"
fi
JOB_ID="${JOB_ID_ARG:-${COMPUTEMCP_JOB_ID:-default}}"
if ! { [[ "$JOB_ID" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] &&
       [ "$JOB_ID" != . ] && [ "$JOB_ID" != .. ]; }; then
    echo "Invalid job id: $JOB_ID" >&2
    exit 2
fi
export COMPUTEMCP_JOB_ID="$JOB_ID"

# --- Pre-provision environment hook -----------------------------------------
# The gateway exports COMPUTEMCP_PROVISION_ENV as the configured ``module load``
# / ``source`` lines joined by newlines (no trailing newline).  Each line runs
# in THIS shell so the hook takes effect here; set -euo pipefail aborts on
# failure.  The hook runs once before tool/prerequisite detection and is
# reused by prepare/submit/attach/shell without re-evaluating operator lines.
# The same helper is applied inside computemcp-job.sh, because a login-node
# module load does not propagate to the compute node.
PROVISION_ENV_APPLIED=0
apply_provision_env() {
    if [ "$PROVISION_ENV_APPLIED" = 1 ]; then
        return 0
    fi
    if [ -n "${COMPUTEMCP_PROVISION_ENV:-}" ]; then
        local LINE TRIMMED
        while IFS= read -r LINE; do
            [ -n "$LINE" ] || continue
            TRIMMED="${LINE#"${LINE%%[![:space:]]*}"}"
            if [[ "$TRIMMED" =~ ^module([[:space:]]|$) ]] &&
                ! type -t module >/dev/null 2>&1; then
                echo "Provision hook (login) runs 'module' but the module system is not initialized in this non-interactive shell. Add an explicit trusted site initialization line before it (for example 'source /etc/profile.d/modules.sh') to the queue login provision-env; the full login environment is not inherited." >&2
                return 1
            fi
            eval "$LINE"
        done <<< "$COMPUTEMCP_PROVISION_ENV"
    fi
    PROVISION_ENV_APPLIED=1
    return 0
}
apply_provision_env

# --- Gateway environment and fallbacks -------------------------------------
SYSTEM="${COMPUTEMCP_SYSTEM:-}"
if [ -n "${COMPUTEMCP_STATE_DIR:-}" ] && [ -z "$SYSTEM" ]; then
    # Derive the system name from "<storage>/<system>/state/jobs/<id>" or the
    # legacy "<storage>/<system>/state" so env-less stop/status keep working.
    STATE_PARENT="$(dirname -- "$COMPUTEMCP_STATE_DIR")"
    if [ "$(basename -- "$STATE_PARENT")" = jobs ]; then
        STATE_PARENT="$(dirname -- "$STATE_PARENT")"
    fi
    if [ "$(basename -- "$STATE_PARENT")" = state ]; then
        STATE_PARENT="$(dirname -- "$STATE_PARENT")"
    fi
    DERIVED_SYSTEM="$(basename -- "$STATE_PARENT")"
    if [ -n "$DERIVED_SYSTEM" ] && [ "$DERIVED_SYSTEM" != / ] &&
        [ "$DERIVED_SYSTEM" != . ] && [ "$DERIVED_SYSTEM" != .. ] &&
        [[ "$DERIVED_SYSTEM" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]]; then
        SYSTEM="$DERIVED_SYSTEM"
    fi
fi
SYSTEM="${SYSTEM:-computemcp}"
if ! { [[ "$SYSTEM" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] && [ "$SYSTEM" != . ] && [ "$SYSTEM" != .. ]; }; then
    echo "Invalid system name: $SYSTEM" >&2
    exit 2
fi

# $HOME without symlinked components: the deployment paths refuse symlinks,
# and many sites reach home directories through one (/home -> /data/home).
physical_home() {
    (cd -P -- "${HOME:-}" 2>/dev/null && pwd -P) || printf '%s\n' "${HOME:-}"
}

expand_home_prefix() {
    local VALUE="$1"
    if [[ "$VALUE" =~ ^\$HOME(/|$) ]]; then
        [ -n "${HOME:-}" ] || {
            echo 'A configured path starts with $HOME but HOME is unset; provide an absolute path.' >&2
            exit 2
        }
        VALUE="$(physical_home)${VALUE#\$HOME}"
    elif [[ "$VALUE" =~ ^~(/|$) ]]; then
        [ -n "${HOME:-}" ] || {
            echo 'A configured path starts with ~ but HOME is unset; provide an absolute path.' >&2
            exit 2
        }
        VALUE="$(physical_home)${VALUE#\~}"
    fi
    printf '%s\n' "$VALUE"
}

STORAGE_ROOT="${COMPUTEMCP_STORAGE_ROOT:-}"
STORAGE_ROOT="$(expand_home_prefix "$STORAGE_ROOT")"
if [ -z "$STORAGE_ROOT" ]; then
    if [ -n "${HOME:-}" ]; then
        STORAGE_ROOT="$(physical_home)/.local/share/computemcp"
    elif [ -n "${COMPUTEMCP_STATE_DIR:-}" ]; then
        STATE_PARENT="$(dirname -- "$COMPUTEMCP_STATE_DIR")"
        if [ "$(basename -- "$STATE_PARENT")" = jobs ]; then
            STATE_PARENT="$(dirname -- "$STATE_PARENT")"
        fi
        if [ "$(basename -- "$STATE_PARENT")" = state ]; then
            STATE_PARENT="$(dirname -- "$STATE_PARENT")"
        fi
        STORAGE_ROOT="$(dirname -- "$STATE_PARENT")"
    else
        echo 'Neither COMPUTEMCP_STORAGE_ROOT nor HOME is set; provide an absolute COMPUTEMCP_STORAGE_ROOT.' >&2
        exit 2
    fi
fi
if [ -n "${COMPUTEMCP_HOME_BASE:-}" ]; then
    COMPUTEMCP_HOME_BASE="$(expand_home_prefix "$COMPUTEMCP_HOME_BASE")"
fi
if [ -n "${COMPUTEMCP_HOST_HOME:-}" ]; then
    COMPUTEMCP_HOST_HOME="$(expand_home_prefix "$COMPUTEMCP_HOST_HOME")"
fi
SYSTEM_DIR="$STORAGE_ROOT/$SYSTEM"
STATE_ROOT="${COMPUTEMCP_STATE_DIR:-$SYSTEM_DIR/state}"
# The state directory may already point at a per-job directory (an explicit
# caller) or at the target root.  Normalize to the target root so the per-job
# layout is stable.
if [ "$(basename -- "$(dirname -- "$STATE_ROOT")")" = jobs ]; then
    STATE_ROOT="$(dirname -- "$(dirname -- "$STATE_ROOT")")"
fi
JOB_STATE="$STATE_ROOT/jobs/$JOB_ID"

# --- Slurm detection --------------------------------------------------------
# SLURM mode keeps the allocation/srun/relay path; DIRECT mode (no Slurm on the
# box) runs the container on this login/remote node and exposes its loopback
# port.  A configured provision_command is chosen by the gateway before this
# bundle helper runs, so it still takes precedence.
HAVE_SLURM=0
if command -v sbatch >/dev/null 2>&1 && command -v srun >/dev/null 2>&1; then
    HAVE_SLURM=1
fi

# --- Runtime name -----------------------------------------------------------
# Docker is daemon-global and Apptainer instances are per-host, so the target
# name alone collides for two users on the same node.  The remote numeric uid
# is the only discriminator available on the remote host and is stable across
# login and compute nodes; include it.  A non-default job id is appended so two
# jobs on one compute node get distinct instance names.  Keep this derivation
# identical to computemcp-container.sh so both scripts agree byte-for-byte.
REMOTE_UID="$(id -u 2>/dev/null || true)"
job_name_suffix() {
    if [ "$JOB_ID" != default ]; then
        printf -- '-%s' "$JOB_ID"
    fi
}
deployment_key_suffix() {
    if [ -n "${COMPUTEMCP_DEPLOYMENT_ID:-}" ]; then
        python3 -c 'import hashlib, sys
print("-" + hashlib.sha256(sys.argv[1].encode("utf-8")).hexdigest()[:12])' "$COMPUTEMCP_DEPLOYMENT_ID"
    fi
}
if [ -n "${COMPUTEMCP_CONTAINER_NAME:-}" ]; then
    NAME="$COMPUTEMCP_CONTAINER_NAME"
elif [ -n "$REMOTE_UID" ]; then
    NAME="computemcp-$REMOTE_UID-$SYSTEM$(deployment_key_suffix)$(job_name_suffix)"
else
    NAME="computemcp-$SYSTEM$(deployment_key_suffix)$(job_name_suffix)"
fi
if ! { [[ "$NAME" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]*$ ]] && [ "$NAME" != . ] && [ "$NAME" != .. ]; }; then
    echo "Invalid container name: $NAME" >&2
    exit 2
fi

SANDBOX="${COMPUTEMCP_SANDBOX_DIR:-$SYSTEM_DIR/sandbox}"
# Do not derive the legacy $SYSTEM_DIR/home default here: it would leak into
# container settings for actions that never call select_home (notably shell
# and stop).  select_home derives the effective home for prepare/submit, and
# load_action_home resolves the recorded deployment home for container actions.
HOST_HOME="${COMPUTEMCP_HOST_HOME:-}"
RUNTIME="${COMPUTEMCP_CONTAINER_RUNTIME:-}"
IMAGE="${COMPUTEMCP_IMAGE:-}"
GPU_VENDORS="${COMPUTEMCP_GPU_VENDORS:-}"
BUILD_LOCATION="${COMPUTEMCP_BUILD_LOCATION:-login}"
case "$BUILD_LOCATION" in
    login|compute) ;;
    *)
        echo "Invalid COMPUTEMCP_BUILD_LOCATION: $BUILD_LOCATION (expected login or compute)." >&2
        exit 2
        ;;
esac

# --- Root mode (fakeroot vs clean) -----------------------------------------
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
case "$CLEAN_SOURCE" in
    ""|operator|derived) ;;
    *)
        echo "Invalid COMPUTEMCP_CLEAN_SOURCE: $CLEAN_SOURCE (expected operator or derived)." >&2
        exit 2
        ;;
esac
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

CONTAINER_PORT="${COMPUTEMCP_CONTAINER_PORT:-}"
if [ "$HAVE_SLURM" != 1 ] && [ -z "$CONTAINER_PORT" ]; then
    CONTAINER_PORT=2222
fi
if [ -z "$CONTAINER_PORT" ]; then
    # Empty means "let the compute node pick a free ephemeral port"; each job
    # publishes the concrete port in its own state directory.
    CONTAINER_PORT=0
fi
SSH_WAIT_SECONDS="${COMPUTEMCP_SSH_WAIT_SECONDS:-120}"
FORWARD_PORT_OVERRIDE="${COMPUTEMCP_FORWARD_PORT:-}"
PORT=0
if [ -n "$FORWARD_PORT_OVERRIDE" ]; then
    if ! { [[ "$FORWARD_PORT_OVERRIDE" =~ ^[0-9]+$ ]] &&
           (( FORWARD_PORT_OVERRIDE >= 1 && FORWARD_PORT_OVERRIDE <= 65535 )); }; then
        echo "Invalid COMPUTEMCP_FORWARD_PORT: $FORWARD_PORT_OVERRIDE (expected an integer 1..65535)." >&2
        exit 2
    fi
    PORT="$FORWARD_PORT_OVERRIDE"
fi
WAIT_SECONDS="${COMPUTEMCP_WAIT_SECONDS:-900}"
LOCK_WAIT_SECONDS=10
NODES="${COMPUTEMCP_NODES:-1}"

# --- Home selection ---------------------------------------------------------
# Shared jobs use <home-base>/shared/; private jobs use
# <home-base>/agents/<client_id>/ with an optional clean_home resolved beneath
# that private home.  A client id, clean_home and clean_home path components
# are validated and symlink escapes are rejected.  The heavy lifting is in
# Python so the same check is safe against concurrent changes.  Resolution is
# validation-only: the container helper creates and chmods the home after it
# acquires the writable-sandbox lock, so lock contention leaves a fresh
# home/clean_home tree untouched.
COMPUTEMCP_HOME_BASE="${COMPUTEMCP_HOME_BASE:-}"
JOB_KIND="${COMPUTEMCP_JOB_KIND:-shared}"
case "$JOB_KIND" in
    shared|private) ;;
    *)
        echo "Invalid COMPUTEMCP_JOB_KIND: $JOB_KIND (expected shared or private)." >&2
        exit 2
        ;;
esac
CLIENT_ID="${COMPUTEMCP_CLIENT_ID:-}"
CLEAN_HOME="${COMPUTEMCP_CLEAN_HOME:-}"
WORKSPACE_DIR="${COMPUTEMCP_WORKSPACE_DIR:-}"
WORKSPACE_MODE="${COMPUTEMCP_WORKSPACE_MODE:-}"
WORKSPACE_SCOPE="${COMPUTEMCP_WORKSPACE_SCOPE:-}"
RUN_MODE="${COMPUTEMCP_RUN_MODE:-}"
RUN_PAYLOAD="${COMPUTEMCP_RUN_PAYLOAD:-}"

# --- Queue-local environment deployment identity (config v2) ----------------
# A complete v2 identity is present when any core key is set; partial,
# malformed, mismatched or traversal-bearing identities fail closed before any
# hook, build or scheduler action.  Legacy targets (no v2 key) keep the old
# behavior unchanged.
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
COMPUTE_PROVISION_ENV="${COMPUTEMCP_COMPUTE_PROVISION_ENV:-}"
if [ "$ROOT_MODE" = clean ]; then
    if [ "$V2_ENV" = 0 ]; then
        if [ "$CLEAN_SOURCE" = derived ] || [ -n "$DERIVED_SOURCE_REVISION" ]; then
            echo 'derived clean root mode requires a queue environment.' >&2
            exit 2
        fi
    elif [ -z "$CLEAN_SOURCE" ]; then
        if [ -n "$CLEAN_IMAGE" ] || [ -n "$IMAGE_DIGEST" ]; then
            CLEAN_SOURCE=operator
        elif [ -n "$DERIVED_SOURCE_REVISION" ]; then
            CLEAN_SOURCE=derived
        fi
    fi
elif [ -n "$CLEAN_SOURCE" ] || [ -n "$DERIVED_SOURCE_REVISION" ]; then
    echo 'clean source settings require root mode clean.' >&2
    exit 2
fi
if [ "$V2_ENV" = 1 ]; then
    if [ -z "${COMPUTEMCP_HOME_BASE:-}" ]; then
        # Mirror the Python layout resolver and computemcp-container.sh: a
        # derived queue-local home base is a sibling of the storage root, never
        # a path nested inside the environment tree the container mounts
        # read-write.
        if [ "$STORAGE_ROOT" = / ]; then
            echo "invalid queue environment layout: cannot derive a default home_base from container.storage-root '/'; set COMPUTEMCP_HOME_BASE or a non-root storage root" >&2
            exit 2
        fi
        COMPUTEMCP_HOME_BASE="${STORAGE_ROOT}-homes/$DEPLOYMENT_ID"
    fi
    python3 - "$SYSTEM" "$QUEUE" "$ENVIRONMENT" "$DEPLOYMENT_ID" \
        "$RECIPE_BUILD_REVISION" "$STORAGE_ROOT" "$ENVIRONMENT_DIR" \
        "$IMAGE_DIR" "$SANDBOX" "$WRITABLE_SANDBOX" "$ROOT_MODE" \
        "${COMPUTEMCP_SSH_USER:-ubuntu}" "$CLEAN_IMAGE" "$IMAGE_DIGEST" \
        "$ARCHITECTURE" "$JOB_KIND" "$CLIENT_ID" "$COMPUTEMCP_HOME_BASE" \
        "$IMAGE" "$BUILD_LOCATION" "$RUNTIME" \
        "$BUILD_REVISION" "$BUILD_SETUP_DIGEST" "$BUILD_HELPER_REVISION" \
        "$STATE_ROOT" "${COMPUTEMCP_HOST_HOME:-}" \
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
    home_base,
    image,
    build_location,
    runtime,
    build_revision,
    build_setup_digest,
    build_helper_revision,
    state_root,
    host_home_explicit,
    clean_source,
    derived_source_revision,
) = sys.argv[1:29]

COMPONENT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
PATH_RE = re.compile(r"^/[A-Za-z0-9._/@+=-]*\Z")
USER_RE = re.compile(r"^[a-z_][a-z0-9_-]*\Z")
ARCH_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,31}\Z")
REV_RE = re.compile(r"^sha256:[0-9a-f]{8,128}\Z")
DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}\Z")


def component(value, what):
    if value in (".", "..") or not COMPONENT.match(value):
        fail("invalid %s" % what)
    return value


def safe_path(value, what):
    if (
        not value
        or len(value) > 1024
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value)
        or not value.startswith("/")
        or not PATH_RE.match(value)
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
if "/" in generation or generation in (".", "..") or not COMPONENT.match(generation):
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
if not REV_RE.match(revision):
    fail("invalid recipe build revision")
if root_mode not in ("fakeroot", "clean"):
    fail("invalid root mode")
if container_user == "root" or not USER_RE.match(container_user):
    fail("invalid container_user")
if architecture and not ARCH_RE.match(architecture):
    fail("invalid architecture")
if root_mode == "clean":
    if clean_source not in ("", "operator", "derived"):
        fail("invalid clean source")
    if not clean_source:
        if clean_image or image_digest:
            clean_source = "operator"
        elif derived_source_revision:
            clean_source = "derived"
        else:
            clean_source = "operator"
    if clean_source == "derived":
        if clean_image or image_digest:
            fail("derived clean root mode must not set clean-image/image-digest")
        if not REV_RE.match(derived_source_revision):
            fail("derived clean root mode requires a valid derived-source-revision")
        if not COMPONENT.match(derived_source_revision.split(":", 1)[-1]):
            fail("invalid derived source revision")
    else:
        if not clean_image:
            fail("clean root mode requires clean-image")
        safe_path(clean_image, "clean image")
        if not DIGEST_RE.match(image_digest):
            fail("clean root mode requires a valid image-digest")
        if derived_source_revision:
            fail("derived-source-revision requires clean_source derived")
elif clean_image or image_digest:
    fail("clean-image/image-digest require root mode clean")
elif clean_source or derived_source_revision:
    fail("clean source settings require root mode clean")
elif not image:
    fail("fakeroot root mode requires an image")
safe_path(home_base, "home base")


def contains(base, path):
    if base == "/":
        return path.startswith("/")
    return path == base or path.startswith(base + "/")


def overlaps(first, second):
    return contains(first, second) or contains(second, first)


# The container mounts the resolved per-job home read-write.  Reject any
# ancestor/descendant overlap with the storage root, the environment tree, its
# image or writable sandbox, the target state tree (including an explicit
# COMPUTEMCP_STATE_DIR) and the default bundle deploy directory; container.sh
# enforces the same runtime rule.
writable_path = "%s/writable/%s" % (environment_dir, generation)
default_state_dir = "%s/%s/state" % (storage_root, system)
safe_path(state_root, "state root")
state_dir = state_root
safe_path(state_dir, "state dir")
deploy_dir = "%s/bundle" % storage_root
home_forbidden = [
    ("storage-root", storage_root),
    ("environment", environment_dir),
    ("image", image_dir),
    ("writable", writable_path),
    ("state", default_state_dir),
    ("deploy", deploy_dir),
]
if state_dir != default_state_dir:
    home_forbidden.append(("state", state_dir))
for label, forbidden in home_forbidden:
    if overlaps(home_base, forbidden):
        fail("home base overlaps the %s path" % label)
if host_home_explicit:
    safe_path(host_home_explicit, "host home")
    for label, forbidden in (
        ("storage-root", storage_root),
        ("environment", environment_dir),
        ("image", image_dir),
        ("writable", writable_path),
        ("deploy", deploy_dir),
        ("state", default_state_dir),
    ):
        if overlaps(host_home_explicit, forbidden):
            fail("host home overlaps the %s path" % label)
# An explicit/custom state directory must stay disjoint from mounted homes,
# deploy and environment trees.  It may live under storage-root (the canonical
# state tree), but must not contain storage-root itself.
for label, forbidden in (
    ("deploy", deploy_dir),
    ("environment", environment_dir),
    ("image", image_dir),
    ("writable", writable_path),
):
    if overlaps(state_dir, forbidden):
        fail("state dir overlaps the %s path" % label)
if overlaps(state_dir, home_base):
    fail("state dir overlaps the home base path")
if host_home_explicit and overlaps(state_dir, host_home_explicit):
    fail("state dir overlaps the host home path")
if contains(state_dir, storage_root):
    fail("state dir overlaps the storage-root path")
if build_location not in ("login", "compute"):
    fail("invalid build location")
if runtime not in ("apptainer", "docker", "podman"):
    fail("invalid container runtime")
if root_mode == "clean" and runtime != "apptainer":
    fail("clean root mode requires Apptainer")
BUILD_REV_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
build_fields = (build_revision, build_setup_digest, build_helper_revision)
if any(build_fields) and not all(build_fields):
    fail("incomplete build manifest identity")
if all(build_fields):
    if not BUILD_REV_RE.match(build_revision):
        fail("invalid build revision")
    if not REV_RE.match(build_setup_digest):
        fail("invalid build setup digest")
    if not REV_RE.match(build_helper_revision):
        fail("invalid build helper revision")
PYLAYOUT
    if [ "$ROOT_MODE" = clean ]; then
        BUILD_LOCATION=login
    fi
    export COMPUTEMCP_QUEUE="$QUEUE"
    export COMPUTEMCP_ENVIRONMENT="$ENVIRONMENT"
    export COMPUTEMCP_DEPLOYMENT_ID="$DEPLOYMENT_ID"
    export COMPUTEMCP_RECIPE_BUILD_REVISION="$RECIPE_BUILD_REVISION"
    export COMPUTEMCP_ENVIRONMENT_DIR="$ENVIRONMENT_DIR"
    export COMPUTEMCP_IMAGE_DIR="$IMAGE_DIR"
    export COMPUTEMCP_SANDBOX_DIR="$SANDBOX"
    export COMPUTEMCP_WRITABLE_SANDBOX_DIR="$WRITABLE_SANDBOX"
    export COMPUTEMCP_IMAGE_DIGEST="$IMAGE_DIGEST"
    export COMPUTEMCP_CLEAN_SOURCE="$CLEAN_SOURCE"
    export COMPUTEMCP_DERIVED_SOURCE_REVISION="$DERIVED_SOURCE_REVISION"
    export COMPUTEMCP_ARCHITECTURE="$ARCHITECTURE"
    export COMPUTEMCP_COMPUTE_PROVISION_ENV="$COMPUTE_PROVISION_ENV"
    export COMPUTEMCP_HOME_BASE="$COMPUTEMCP_HOME_BASE"
    export COMPUTEMCP_BUILD_LOCATION="$BUILD_LOCATION"
    export COMPUTEMCP_BUILD_REVISION="$BUILD_REVISION"
    export COMPUTEMCP_BUILD_SETUP_DIGEST="$BUILD_SETUP_DIGEST"
    export COMPUTEMCP_BUILD_HELPER_REVISION="$BUILD_HELPER_REVISION"
fi

resolve_home() {
    local BASE="$1" KIND="$2" CLIENT="$3" CLEAN="$4"
    python3 - "$BASE" "$KIND" "$CLIENT" "$CLEAN" <<'PY'
import os
import re
import sys

base, kind, client, clean = sys.argv[1:5]
if kind not in ("shared", "private"):
    raise SystemExit("invalid job kind")
if kind == "private":
    if not client:
        raise SystemExit("COMPUTEMCP_CLIENT_ID is required for a private job")
    if client in (".", "..") or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", client):
        raise SystemExit("invalid COMPUTEMCP_CLIENT_ID")
if kind == "shared" and clean:
    raise SystemExit("COMPUTEMCP_CLEAN_HOME is only valid for private jobs")

base = os.path.abspath(base)
if os.path.lexists(base) and not os.path.isdir(base):
    raise SystemExit("home base is not a directory: " + base)
base = os.path.realpath(base)
current = "/"
for part in [part for part in base.split("/") if part]:
    current = os.path.join(current, part)
    if os.path.islink(current):
        raise SystemExit("refusing a symlink in the home path: " + current)
    if os.path.lexists(current) and not os.path.isdir(current):
        raise SystemExit("home path component is not a directory: " + current)
if kind == "private":
    rel = ["agents", client]
else:
    rel = ["shared"]
if clean:
    value = clean
    if value.startswith("/"):
        value = value[1:]
    parts = [part for part in value.split("/") if part not in ("", ".")]
    if not parts:
        raise SystemExit("COMPUTEMCP_CLEAN_HOME must name a directory")
    if any(part == ".." for part in parts):
        raise SystemExit("COMPUTEMCP_CLEAN_HOME must not contain '..'")
    rel.extend(parts)

current = base
for part in rel:
    current = os.path.join(current, part)
    if os.path.islink(current):
        raise SystemExit("refusing a symlink in the home path: " + current)
    if os.path.lexists(current) and not os.path.isdir(current):
        raise SystemExit("home path component is not a directory: " + current)
resolved = os.path.realpath(current)
if os.path.commonpath([base, resolved]) != base:
    raise SystemExit("resolved home escapes the home base")
print(resolved)
PY
}

select_home() {
    local EXPLICIT_BASE="${COMPUTEMCP_HOME_BASE:-}"
    if [ "$V2_ENV" = 1 ]; then
        local V2_BASE
        # The v2 layout block above always resolves COMPUTEMCP_HOME_BASE to a
        # validated safe base (explicit or the <storage-root>-homes sibling
        # fallback), so never fall back to a path inside the environment tree.
        V2_BASE="${EXPLICIT_BASE:-${COMPUTEMCP_HOME_BASE:-}}"
        if [ -z "$V2_BASE" ]; then
            echo "invalid queue environment layout: missing home base" >&2
            exit 2
        fi
        V2_BASE="$(expand_home_prefix "$V2_BASE")"
        HOST_HOME="$(resolve_home "$V2_BASE" "$JOB_KIND" "$CLIENT_ID" "$CLEAN_HOME")" || exit 2
        export COMPUTEMCP_HOST_HOME="$HOST_HOME"
        return 0
    fi
    # Preserve the previous host-home behavior when neither the new home base
    # nor a private/clean-home selection was requested.  A direct target always
    # keeps its old default; a Slurm target honors an explicit host-home from an
    # older gateway and otherwise uses the new shared home.
    if [ -z "$EXPLICIT_BASE" ] && [ -z "${COMPUTEMCP_JOB_KIND:-}" ] &&
        [ -z "$CLIENT_ID" ] && [ -z "$CLEAN_HOME" ]; then
        if [ "$HAVE_SLURM" != 1 ]; then
            HOST_HOME="${COMPUTEMCP_HOST_HOME:-$SYSTEM_DIR/home}"
            export COMPUTEMCP_HOST_HOME="$HOST_HOME"
            return 0
        fi
        if [ -n "${COMPUTEMCP_HOST_HOME:-}" ]; then
            HOST_HOME="$COMPUTEMCP_HOST_HOME"
            export COMPUTEMCP_HOST_HOME="$HOST_HOME"
            return 0
        fi
    fi
    local BASE RESOLVED
    BASE="${EXPLICIT_BASE:-$SYSTEM_DIR/home}"
    BASE="$(expand_home_prefix "$BASE")"
    RESOLVED="$(resolve_home "$BASE" "$JOB_KIND" "$CLIENT_ID" "$CLEAN_HOME")" || exit 2
    HOST_HOME="$RESOLVED"
    export COMPUTEMCP_HOST_HOME="$HOST_HOME"
}

validate_recorded_home() {
    local VALUE="$1"
    local EXPECTED_BASE="${2:-}"
    python3 - "$VALUE" "$EXPECTED_BASE" <<'PY'
import os
import re
import sys

value, base = sys.argv[1:3]


def fail(message):
    sys.stderr.write("invalid recorded host home: %s\n" % message)
    raise SystemExit(2)


if not value:
    fail("empty path")
if len(value) > 1024:
    fail("path too long")
if (
    not value.startswith("/")
    or value == "/"
    or value.endswith("/")
    or "//" in value
):
    fail("path must be absolute and canonical")
if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
    fail("path contains control characters")
parts = value.split("/")[1:]
if any(part in ("", ".", "..") for part in parts):
    fail("path contains unsafe components")
if base:
    if (
        not base.startswith("/")
        or base == "/"
        or base.endswith("/")
        or "//" in base
    ):
        fail("configured home base is not canonical")
    if not re.fullmatch(r"/[A-Za-z0-9._/@+=-]*", base):
        fail("configured home base contains unsupported characters")
    if not re.fullmatch(r"/[A-Za-z0-9._/@+=-]*", value):
        fail("path contains unsupported characters")
    if value == base or not value.startswith(base + "/"):
        fail("path is outside the configured home base")
current = "/"
for part in parts:
    current = os.path.join(current, part)
    if os.path.islink(current):
        fail("refusing a symlink in the home path: " + current)
    if os.path.lexists(current) and not os.path.isdir(current):
        fail("home path component is not a directory: " + current)
PY
}

load_action_home() {
    local RECORDED_FILE="$STATE/home"
    if [ -e "$RECORDED_FILE" ] || [ -L "$RECORDED_FILE" ]; then
        if [ -L "$RECORDED_FILE" ] || [ ! -f "$RECORDED_FILE" ]; then
            echo "Invalid recorded host home state: $RECORDED_FILE is not a regular file." >&2
            exit 2
        fi
        local RECORDED
        RECORDED="$(head -n 1 -- "$RECORDED_FILE" 2>/dev/null || true)"
        validate_recorded_home "$RECORDED" "${COMPUTEMCP_HOME_BASE:-}" || exit 2
        HOST_HOME="$RECORDED"
        export COMPUTEMCP_HOST_HOME="$HOST_HOME"
        return 0
    fi
    if [ "$V2_ENV" = 1 ]; then
        # No recorded home yet: resolve from the validated v2 layout rather
        # than leaking the legacy $SYSTEM_DIR/home default.
        select_home
        return 0
    fi
    HOST_HOME="${COMPUTEMCP_HOST_HOME:-$SYSTEM_DIR/home}"
    export COMPUTEMCP_HOST_HOME="$HOST_HOME"
}

select_workspace() {
    if [ -z "$WORKSPACE_DIR" ]; then
        [ -z "$WORKSPACE_MODE" ] || {
            echo "COMPUTEMCP_WORKSPACE_MODE requires COMPUTEMCP_WORKSPACE_DIR" >&2
            exit 2
        }
        return 0
    fi
    if [ "$V2_ENV" != 1 ]; then
        echo "COMPUTEMCP_WORKSPACE_DIR requires a config v2 environment" >&2
        exit 2
    fi
    case "$WORKSPACE_MODE" in
        ro|rw) ;;
        *)
            echo "Invalid COMPUTEMCP_WORKSPACE_MODE: $WORKSPACE_MODE" >&2
            exit 2
            ;;
    esac
    local HOME_ENV_BASE="${COMPUTEMCP_HOME_BASE:-}"
    [ -n "$HOME_ENV_BASE" ] || {
        echo "COMPUTEMCP_HOME_BASE is required for a workspace mount" >&2
        exit 2
    }
    if [ -z "$WORKSPACE_SCOPE" ]; then
        if [ "$JOB_KIND" = shared ]; then
            WORKSPACE_SCOPE=shared
        else
            WORKSPACE_SCOPE=private
        fi
    fi
    case "$WORKSPACE_SCOPE" in
        private|shared) ;;
        *)
            echo "Invalid COMPUTEMCP_WORKSPACE_SCOPE: $WORKSPACE_SCOPE" >&2
            exit 2
            ;;
    esac
    local RESOLVED
    RESOLVED="$(python3 - "$WORKSPACE_DIR" "$WORKSPACE_MODE" "$WORKSPACE_SCOPE" "$JOB_KIND" \
        "$CLIENT_ID" "$QUEUE" "$ENVIRONMENT" "$HOME_ENV_BASE" \
        "$STORAGE_ROOT" "$ENVIRONMENT_DIR" "$STATE_ROOT" \
        "${COMPUTEMCP_HOST_HOME:-}" "$SYSTEM" "${COMPUTEMCP_BUNDLE_DIR:-}" <<'PYWS'
import os
import re
import sys

(
    workspace_dir,
    workspace_mode,
    workspace_scope,
    kind,
    client,
    queue,
    environment,
    home_base,
    storage_root,
    environment_dir,
    state_root,
    host_home,
    system,
    bundle_dir,
) = sys.argv[1:15]

PATH_RE = re.compile(r"^/[A-Za-z0-9._/@+=-]*\Z")
COMPONENT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")


def fail(message):
    sys.stderr.write("invalid workspace layout: %s\n" % message)
    raise SystemExit(2)


def safe(value, what):
    if (
        not value
        or len(value) > 1024
        or any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value)
        or not value.startswith("/")
        or not PATH_RE.match(value)
    ):
        fail("invalid %s" % what)
    if value != "/" and (
        value.endswith("/")
        or "//" in value
        or any(part in ("", ".", "..") for part in value.split("/")[1:])
    ):
        fail("invalid %s" % what)
    return value


def contains(base, path):
    if base == "/":
        return path.startswith("/")
    return path == base or path.startswith(base + "/")


def overlaps(a, b):
    return contains(a, b) or contains(b, a)


safe(workspace_dir, "workspace dir")
safe(home_base, "home base")
safe(storage_root, "storage root")
safe(environment_dir, "environment dir")
safe(state_root, "state root")
if workspace_mode not in ("ro", "rw"):
    fail("invalid workspace mode")
if kind not in ("private", "shared"):
    fail("invalid job kind")
if workspace_scope not in ("private", "shared"):
    fail("invalid workspace scope")
if kind == "shared" and workspace_scope != "shared":
    fail("shared jobs require the shared workspace scope")
if kind == "private":
    if not client or client in (".", "..") or not COMPONENT.match(client):
        fail("invalid client id")
if not COMPONENT.match(queue) or not COMPONENT.match(environment):
    fail("invalid queue or environment")
suffix = "/queues/%s/environments/%s" % (queue, environment)
if not home_base.endswith(suffix):
    fail("home base does not match the deployment identity")
target_root = home_base[: -len(suffix)]
safe(target_root, "target home root")
expected_root = target_root + "/workspaces"
if workspace_scope == "shared":
    expected = expected_root + "/shared"
else:
    expected = expected_root + "/agents/" + client
if workspace_dir != expected:
    fail("workspace dir does not match the target workspace layout")
for forbidden in (
    storage_root,
    environment_dir,
    state_root,
    storage_root + "/bundle",
    storage_root + "/" + system + "/state",
    bundle_dir,
):
    if not forbidden:
        continue
    safe(forbidden, "protected path")
    if overlaps(workspace_dir, forbidden) or overlaps(expected_root, forbidden):
        fail("workspace overlaps a protected path")
if host_home:
    safe(host_home, "host home")
    if overlaps(workspace_dir, host_home):
        fail("workspace overlaps the host home")

# Create the target root and leaf with no-symlink checks; never delete or
# recursively change existing content.  A fresh v2 target has no home root
# until the first workspace prepare, so create missing target-root components
# without following symlinks (matching container.sh ensure_safe_dir).  An
# existing target root keeps the historical lstat check below it.
current = target_root
try:
    os.lstat(current)
except FileNotFoundError:
    current = "/"
    for part in target_root.split("/")[1:]:
        current = os.path.join(current, part)
        if os.path.islink(current):
            fail("refusing symlink in target home root: " + current)
        try:
            os.mkdir(current, 0o700)
        except FileExistsError:
            if os.path.islink(current) or not os.path.isdir(current):
                fail("target home root path component is not a directory: " + current)
        except OSError:
            fail("cannot create target home root: " + current)
    try:
        os.chmod(target_root, 0o700)
    except OSError:
        fail("cannot set target home permissions: " + target_root)
except OSError:
    fail("cannot inspect target home root: " + current)
else:
    if os.path.islink(current) or not os.path.isdir(current):
        fail("target home root is not a directory")
if workspace_scope == "shared":
    rel = ["workspaces", "shared"]
else:
    rel = ["workspaces", "agents", client]
for part in rel:
    current = os.path.join(current, part)
    if os.path.islink(current):
        fail("refusing symlink in workspace path: " + current)
    try:
        os.mkdir(current, 0o700)
    except FileExistsError:
        if os.path.islink(current) or not os.path.isdir(current):
            fail("workspace path component is not a directory: " + current)
    try:
        os.chmod(current, 0o700)
    except OSError:
        fail("cannot set workspace permissions: " + current)
if current != workspace_dir:
    fail("workspace path mismatch")
print(workspace_dir)
PYWS
)" || exit 2
    WORKSPACE_DIR="$RESOLVED"
    export COMPUTEMCP_WORKSPACE_DIR="$WORKSPACE_DIR"
    export COMPUTEMCP_WORKSPACE_MODE="$WORKSPACE_MODE"
    export COMPUTEMCP_WORKSPACE_SCOPE="$WORKSPACE_SCOPE"
}

# Re-export the resolved layout so computemcp-container.sh uses the same paths
# on the login node and the compute node.
export COMPUTEMCP_SYSTEM="$SYSTEM"
export COMPUTEMCP_STATE_DIR="$JOB_STATE"
export COMPUTEMCP_SANDBOX_DIR="$SANDBOX"
[ -z "$HOST_HOME" ] || export COMPUTEMCP_HOST_HOME="$HOST_HOME"
export COMPUTEMCP_CONTAINER_RUNTIME="$RUNTIME"
export COMPUTEMCP_IMAGE="$IMAGE"
export COMPUTEMCP_GPU_VENDORS="$GPU_VENDORS"
export COMPUTEMCP_BUILD_LOCATION="$BUILD_LOCATION"
export COMPUTEMCP_CONTAINER_PORT="$CONTAINER_PORT"
export COMPUTEMCP_SSH_WAIT_SECONDS="$SSH_WAIT_SECONDS"
export COMPUTEMCP_SSH_USER="${COMPUTEMCP_SSH_USER:-ubuntu}"
export COMPUTEMCP_CONTAINER_NAME="$NAME"
export COMPUTEMCP_ROOT_MODE="$ROOT_MODE"
if [ "$PREPARED_SANDBOX" = 1 ]; then
    export COMPUTEMCP_PREPARED_SANDBOX=1
fi
export COMPUTEMCP_CLEAN_IMAGE="$CLEAN_IMAGE"
export COMPUTEMCP_CLEAN_SOURCE="${CLEAN_SOURCE:-}"
export COMPUTEMCP_DERIVED_SOURCE_REVISION="${DERIVED_SOURCE_REVISION:-}"
export COMPUTEMCP_JOB_KIND="$JOB_KIND"
export COMPUTEMCP_CLIENT_ID="$CLIENT_ID"
export COMPUTEMCP_CLEAN_HOME="$CLEAN_HOME"
export COMPUTEMCP_HOME_BASE="${COMPUTEMCP_HOME_BASE:-}"
[ -z "$WORKSPACE_DIR" ] || export COMPUTEMCP_WORKSPACE_DIR="$WORKSPACE_DIR"
[ -z "$WORKSPACE_MODE" ] || export COMPUTEMCP_WORKSPACE_MODE="$WORKSPACE_MODE"
[ -z "$RUN_MODE" ] || export COMPUTEMCP_RUN_MODE="$RUN_MODE"
[ -z "$RUN_PAYLOAD" ] || export COMPUTEMCP_RUN_PAYLOAD="$RUN_PAYLOAD"
if [ "$V2_ENV" = 1 ]; then
    export COMPUTEMCP_QUEUE="$QUEUE"
    export COMPUTEMCP_ENVIRONMENT="$ENVIRONMENT"
    export COMPUTEMCP_DEPLOYMENT_ID="$DEPLOYMENT_ID"
    export COMPUTEMCP_RECIPE_BUILD_REVISION="$RECIPE_BUILD_REVISION"
    export COMPUTEMCP_ENVIRONMENT_DIR="$ENVIRONMENT_DIR"
    export COMPUTEMCP_IMAGE_DIR="$IMAGE_DIR"
    export COMPUTEMCP_SANDBOX_DIR="$SANDBOX"
    export COMPUTEMCP_WRITABLE_SANDBOX_DIR="$WRITABLE_SANDBOX"
    export COMPUTEMCP_IMAGE_DIGEST="$IMAGE_DIGEST"
    export COMPUTEMCP_ARCHITECTURE="$ARCHITECTURE"
    export COMPUTEMCP_COMPUTE_PROVISION_ENV="$COMPUTE_PROVISION_ENV"
    export COMPUTEMCP_BUILD_REVISION="$BUILD_REVISION"
    export COMPUTEMCP_BUILD_SETUP_DIGEST="$BUILD_SETUP_DIGEST"
    export COMPUTEMCP_BUILD_HELPER_REVISION="$BUILD_HELPER_REVISION"
fi

# Resolve the SSH public key to install in the container.
resolve_ssh_key() {
    if [ -n "${COMPUTEMCP_SSH_PUBLIC_KEY:-}" ]; then
        return 0
    fi
    if [ -n "${COMPUTEMCP_SSH_PUBLIC_KEY_FILE:-}" ]; then
        [ -r "$COMPUTEMCP_SSH_PUBLIC_KEY_FILE" ] || {
            echo "Unreadable SSH public key file: $COMPUTEMCP_SSH_PUBLIC_KEY_FILE" >&2
            exit 1
        }
        COMPUTEMCP_SSH_PUBLIC_KEY="$(head -n 1 "$COMPUTEMCP_SSH_PUBLIC_KEY_FILE")"
        export COMPUTEMCP_SSH_PUBLIC_KEY
        return 0
    fi
    if [ -s "$HOST_HOME/.ssh/authorized_keys" ]; then
        COMPUTEMCP_SSH_PUBLIC_KEY="$(head -n 1 "$HOST_HOME/.ssh/authorized_keys")"
        export COMPUTEMCP_SSH_PUBLIC_KEY
        return 0
    fi
    echo 'No SSH public key available: set COMPUTEMCP_SSH_PUBLIC_KEY.' >&2
    exit 1
}

# --- Parse the two argv-style stages ---------------------------------------
SBATCH_ARGS=()
if [ -n "${COMPUTEMCP_SBATCH_ARGS:-}" ]; then
    mapfile -t SBATCH_ARGS <<< "$COMPUTEMCP_SBATCH_ARGS"
fi
SRUN_ARGS=()
if [ -n "${COMPUTEMCP_SRUN_ARGS:-}" ]; then
    mapfile -t SRUN_ARGS <<< "$COMPUTEMCP_SRUN_ARGS"
fi

CPU_BIND="none"
for (( IDX = 0; IDX < ${#SRUN_ARGS[@]}; IDX++ )); do
    ARG="${SRUN_ARGS[IDX]}"
    case "$ARG" in
        --cpu-bind=*) CPU_BIND="${ARG#--cpu-bind=}" ;;
        --cpu-bind) if (( IDX + 1 < ${#SRUN_ARGS[@]} )); then CPU_BIND="${SRUN_ARGS[IDX + 1]}"; fi ;;
    esac
done
export COMPUTEMCP_CPU_BIND="$CPU_BIND"


# --- Validation -------------------------------------------------------------
# The gateway validates policy node caps; repeat a strict positive bound here
# before any scheduler call so a malformed environment fails closed.  Legacy
# targets without an explicit node ceiling stay at one node; only an explicit
# allocation.max-nodes (or a queue profile's effective bound) is passed as
# COMPUTEMCP_MAX_NODES.  Multi-node allocation keeps the existing provisioning
# lifecycle: the container and relay run on the first allocated node;
# per-node container steps and system MPI remain deferred.
MAX_NODES="${COMPUTEMCP_MAX_NODES:-1}"
if ! [[ "$NODES" =~ ^[1-9][0-9]{0,5}$ ]] || (( NODES > 100000 )); then
    echo "Invalid node count: $NODES (expected 1..100000)" >&2
    exit 2
fi
if ! [[ "$MAX_NODES" =~ ^[1-9][0-9]{0,8}$ ]]; then
    echo "Invalid maximum node count: $MAX_NODES (expected a positive integer)" >&2
    exit 2
fi
if (( NODES > MAX_NODES )); then
    echo "Invalid node count: $NODES (exceeds configured maximum $MAX_NODES)" >&2
    exit 2
fi
for VALUE in "$CONTAINER_PORT" "$SSH_WAIT_SECONDS" "$PORT" "$WAIT_SECONDS"; do
    [[ "$VALUE" =~ ^[0-9]+$ ]] || { echo "Expected integer: $VALUE" >&2; exit 2; }
done
# CONTAINER_PORT 0 means "pick a free ephemeral port on the compute node"; an
# explicit value must be a usable unprivileged port.
if (( CONTAINER_PORT != 0 )) && (( CONTAINER_PORT < 1024 || CONTAINER_PORT > 65535 )); then
    echo 'Invalid container port.' >&2
    exit 2
fi
(( PORT >= 0 && PORT <= 65535 && SSH_WAIT_SECONDS > 0 && WAIT_SECONDS > 0 )) || {
    echo 'Invalid timeout or port configuration.' >&2
    exit 2
}
if [ "$CONTAINER_PORT" != 0 ] && [ "$PORT" != 0 ] && [ "$PORT" = "$CONTAINER_PORT" ]; then
    echo 'Forward and container ports must differ.' >&2
    exit 2
fi
# Only the stages that build/start a container need the clean base; stop
# and status must keep working without re-supplying it.
if [ "$ROOT_MODE" = clean ] && { [ "$ACTION" = prepare ] || [ "$ACTION" = submit ]; }; then
    if [ "$RUNTIME" = docker ] || [ "$RUNTIME" = podman ]; then
        echo 'clean root mode requires Apptainer (an immutable SIF), not Docker or Podman.' >&2
        exit 2
    fi
    if [ "$CLEAN_SOURCE" = derived ]; then
        [ "$V2_ENV" = 1 ] || { echo 'derived clean root mode requires a queue environment.' >&2; exit 2; }
    else
        [ -n "$CLEAN_IMAGE" ] || { echo 'COMPUTEMCP_CLEAN_IMAGE is required for clean root mode.' >&2; exit 2; }
    fi
    if [ "$BUILD_LOCATION" = compute ] && [ "$V2_ENV" != 1 ]; then
        echo 'clean root mode uses a prepared image; build-location = compute is not supported.' >&2
        exit 2
    fi
fi
if [ "$RUNTIME" = podman ] && [ "$HAVE_SLURM" = 1 ] && [ "$V2_ENV" != 1 ] &&
    { [ "$ACTION" = prepare ] || [ "$ACTION" = submit ]; }; then
    echo 'This host has sbatch and srun: Podman needs a Slurm target with a queue environment here.' >&2
    exit 2
fi

# The relay and batch script are only needed in Slurm mode; direct mode neither
# submits an allocation nor starts a relay.
if [ "$HAVE_SLURM" = 1 ]; then
    for CMD in sbatch squeue scancel python3 flock; do command -v "$CMD" >/dev/null; done
    for FILE in "$RELAY" "$JOB_SCRIPT"; do
        [ -r "$FILE" ] || { echo "Missing/unreadable helper: $FILE" >&2; exit 1; }
    done
else
    for CMD in python3 flock; do command -v "$CMD" >/dev/null; done
fi
[ -r "$CONTAINER_SCRIPT" ] || { echo "Missing/unreadable helper: $CONTAINER_SCRIPT" >&2; exit 1; }

# --- Mode and state selection ----------------------------------------------
# Slurm jobs get a per-job state directory; direct mode keeps the target-level
# directory so the existing Docker shared-container workflow is unchanged.
TRACKED_MODE=""
if [ -s "$JOB_STATE/mode" ]; then
    TRACKED_MODE="$(head -n 1 "$JOB_STATE/mode" || true)"
elif [ -s "$STATE_ROOT/mode" ]; then
    TRACKED_MODE="$(head -n 1 "$STATE_ROOT/mode" || true)"
fi
case "$TRACKED_MODE" in
    ""|slurm|direct) ;;
    *) echo 'Invalid tracked mode.' >&2; exit 1 ;;
esac
MODE="${TRACKED_MODE:-}"
if [ -z "$MODE" ]; then
    [ "$HAVE_SLURM" = 1 ] && MODE=slurm || MODE=direct
fi
if [ "$MODE" = direct ]; then
    STATE="$STATE_ROOT"
else
    STATE="$JOB_STATE"
fi
export COMPUTEMCP_STATE_DIR="$STATE"
mkdir -p "$STATE"

# --- Locking ----------------------------------------------------------------
exec 9>"$STATE/provision.lock"
if ! flock -w "$LOCK_WAIT_SECONDS" 9; then
    echo "Target $SYSTEM busy: could not acquire $STATE/provision.lock within ${LOCK_WAIT_SECONDS}s. Retry after the active operation finishes; if stuck, inspect holders with fuser -v. Do not delete the lock file." >&2
    exit 75
fi

JOBID="$(cat "$STATE/jobid" 2>/dev/null || true)"
CLUSTER="$(cat "$STATE/cluster" 2>/dev/null || true)"
[[ -z "$JOBID" || "$JOBID" =~ ^[0-9]+$ ]] || { echo 'Invalid tracked job ID.' >&2; exit 1; }
[[ -z "$CLUSTER" || "$CLUSTER" =~ ^[A-Za-z0-9._-]+$ ]] || { echo 'Invalid tracked cluster.' >&2; exit 1; }
export COMPUTEMCP_SYSTEM="$SYSTEM"
export COMPUTEMCP_STORAGE_ROOT="$STORAGE_ROOT"
export COMPUTEMCP_STATE_DIR="$STATE"

# --- Canonical Slurm job-name token -----------------------------------------
# Non-secret, deterministic token derived from the immutable computeMCP job id;
# the 31-char canonical JobName is the single durable scheduler binding and
# requires no site accounting-store configuration.
job_name_token() {
    python3 -c 'import hashlib, sys
print(hashlib.sha256(b"computemcp-job-name-v1:" + sys.argv[1].encode("utf-8")).hexdigest()[:20])' "$JOB_ID"
}
resolve_job_name_token() {
    local TOKEN
    TOKEN="$(job_name_token)"
    [[ "$TOKEN" =~ ^[0-9a-f]{20}$ ]] || {
        echo "Invalid job-name token derivation." >&2
        exit 2
    }
    printf '%s\n' "$TOKEN" > "$STATE/job_name_token.tmp.$$"
    mv -f "$STATE/job_name_token.tmp.$$" "$STATE/job_name_token"
    printf '%s\n' "$TOKEN"
}
slurm_job_name() {
    printf 'computemcp-%s\n' "$(job_name_token)"
}

# --- Runtime derivation for stop/status/shell -------------------------------
if [ "$ACTION" = stop ] || [ "$ACTION" = status ] ||
    [ "$ACTION" = detach ] || [ "$ACTION" = cancel ] ||
    [ "$ACTION" = shell ]; then
    if [ -z "$RUNTIME" ] && [ -s "$STATE/container.runtime" ]; then
        RECORDED_RUNTIME="$(head -n 1 "$STATE/container.runtime" || true)"
        case "$RECORDED_RUNTIME" in
            apptainer|docker|podman) RUNTIME="$RECORDED_RUNTIME" ;;
        esac
    fi
    if [ -z "$RUNTIME" ]; then
        if command -v docker >/dev/null 2>&1; then
            RUNTIME=docker
        elif command -v apptainer >/dev/null 2>&1; then
            RUNTIME=apptainer
        elif command -v podman >/dev/null 2>&1; then
            RUNTIME=podman
        fi
    fi
    export COMPUTEMCP_CONTAINER_RUNTIME="$RUNTIME"
    if [ -n "${COMPUTEMCP_STATE_DIR:-}" ] && [ "$MODE" = direct ]; then
        DERIVED_SYSTEM_DIR="$(dirname -- "$STATE_ROOT")"
        DERIVED_ROOT="$(dirname -- "$DERIVED_SYSTEM_DIR")"
        export COMPUTEMCP_SYSTEM="$SYSTEM"
        export COMPUTEMCP_STORAGE_ROOT="$DERIVED_ROOT"
        export COMPUTEMCP_STATE_DIR="$STATE_ROOT"
        export COMPUTEMCP_SANDBOX_DIR="$SANDBOX"
        [ -z "$HOST_HOME" ] || export COMPUTEMCP_HOST_HOME="$HOST_HOME"
        export COMPUTEMCP_CONTAINER_PORT="$CONTAINER_PORT"
    fi
fi

# --- Container endpoint helpers (direct mode) -------------------------------
is_valid_endpoint() {
    local VALUE="$1" ENDPOINT_PORT="${1##*:}"
    [[ "$VALUE" =~ ^127\.0\.0\.1:[0-9]{1,5}$ ]] || return 1
    [[ "$ENDPOINT_PORT" =~ ^[0-9]+$ ]] || return 1
    (( ENDPOINT_PORT >= 1 && ENDPOINT_PORT <= 65535 ))
}

resolve_container_endpoint() {
    local CACHED="" LINE=""
    if [ -s "$STATE/container.endpoint" ]; then
        CACHED="$(head -n 1 "$STATE/container.endpoint" || true)"
        is_valid_endpoint "$CACHED" || CACHED=""
    fi
    case "$RUNTIME" in
        docker|podman)
            if command -v "$RUNTIME" >/dev/null 2>&1; then
                while IFS= read -r LINE; do
                    if is_valid_endpoint "$LINE"; then
                        if [ "$LINE" != "$CACHED" ]; then
                            printf '%s\n' "$LINE" > "$STATE/container.endpoint"
                        fi
                        printf '%s\n' "$LINE"
                        return 0
                    fi
                done < <("$RUNTIME" container port "$NAME" "$CONTAINER_PORT/tcp" 2>/dev/null || true)
            fi
            if [ -n "$CACHED" ]; then
                printf '%s\n' "$CACHED"
                return 0
            fi
            printf '127.0.0.1:%s\n' "$CONTAINER_PORT"
            return 0
            ;;
        apptainer)
            # Port 0 picks an ephemeral port that container.sh publishes in
            # container.port and container.endpoint after start.
            if [ -n "$CACHED" ]; then
                printf '%s\n' "$CACHED"
                return 0
            fi
            if [ -s "$STATE/container.port" ]; then
                LINE="$(head -n 1 "$STATE/container.port" || true)"
                if [[ "$LINE" =~ ^[0-9]+$ ]] && (( LINE >= 1 && LINE <= 65535 )); then
                    printf '127.0.0.1:%s\n' "$LINE"
                    return 0
                fi
            fi
            if [[ "$CONTAINER_PORT" =~ ^[0-9]+$ ]] &&
                (( CONTAINER_PORT >= 1 && CONTAINER_PORT <= 65535 )); then
                printf '127.0.0.1:%s\n' "$CONTAINER_PORT"
                return 0
            fi
            return 1
            ;;
    esac
    if [ -n "$CACHED" ]; then
        printf '%s\n' "$CACHED"
        return 0
    fi
    return 1
}

# --- Job-state helpers ------------------------------------------------------
# Query return convention shared by raw_job_state/sacct_job_state:
#   0 -> state printed on stdout (job found)
#   1 -> command succeeded and the tracked id was absent from this view
#   2 -> command failed (nonzero exit/RPC outage) -- never proof of absence
#   3 -> optional command not installed (sacct only)
# Canonicalize a native Slurm state the same way the typed helper does:
# strip leading/trailing whitespace, keep the leading state token before
# whitespace or a parenthetical suffix, uppercase it, drop trailing '+'
# flags, and map the US spelling CANCELED to CANCELLED.
normalize_job_state() {
    local RAW="${1:-}" STATE=""
    if [[ "$RAW" =~ ^[[:space:]]*([A-Za-z0-9_+]+) ]]; then
        STATE="${BASH_REMATCH[1]}"
    fi
    STATE="${STATE^^}"
    while [[ "$STATE" == *+ ]]; do
        STATE="${STATE%+}"
    done
    if [ "$STATE" = CANCELED ]; then
        STATE=CANCELLED
    fi
    printf '%s\n' "$STATE"
}
state_is_terminal() {
    case "$(normalize_job_state "$1")" in
        COMPLETED|CANCELLED|CANCELED|FAILED|TIMEOUT|NODE_FAIL|PREEMPTED|OUT_OF_MEMORY|BOOT_FAIL|DEADLINE|REVOKED)
            return 0
            ;;
        *) return 1 ;;
    esac
}
raw_job_state() {
    [ -n "$JOBID" ] || return 1
    local USER_NAME SLURM_JOB_NAME QARGS ERR_FILE ERR OUTPUT RC=0 FOUND
    local SEP=$'\x1f' QFMT
    USER_NAME="$(id -un)"
    SLURM_JOB_NAME="$(slurm_job_name)"
    # Build the argv on every call so a cluster recovered after startup is
    # honored.  Asking for the tracked id across all partitions and states
    # exposes a job hidden from the default per-user queue view.  The exact
    # canonical job name and authenticated user bind the active row.  Use the
    # ASCII unit separator so a pipe inside JobName can never shift fields.
    QFMT="%i${SEP}%T${SEP}%u${SEP}%j"
    QARGS=(--noheader --user "$USER_NAME" --format "$QFMT" --jobs "$JOBID" --all --states=all)
    [ -z "$CLUSTER" ] || QARGS+=(--clusters="$CLUSTER")
    ERR_FILE="$STATE/.squeue.err.$$"
    OUTPUT="$(squeue "${QARGS[@]}" 2>"$ERR_FILE")" || RC=$?
    if [ "$RC" -ne 0 ]; then
        ERR="$(cat "$ERR_FILE" 2>/dev/null || true)"
        rm -f -- "$ERR_FILE"
        # squeue -j reports an unknown/purged id as a bounded nonzero error;
        # that is absence from the active view, not a controller outage.
        if printf '%s\n' "$ERR" | grep -Eqi '^(slurm_load_jobs error|squeue: error):[[:space:]]*invalid job id([[:space:]]+[0-9]{1,20})?([[:space:]]+specified)?\.?$'; then
            return 1
        fi
        return 2
    fi
    rm -f -- "$ERR_FILE"
    FOUND="$(printf '%s\n' "$OUTPUT" | awk -F "$SEP" -v job="$JOBID" -v user="$USER_NAME" -v expected="$SLURM_JOB_NAME" '
        $0 == "" { next }
        NF != 4 { bad = 1; next }
        {
            if ($1 != job) {
                if ($4 == expected) bad = 1
                next
            }
            if ($3 != user || $4 != expected) { bad = 1; next }
            if ($2 == "") { bad = 1; next }
            count++
            states[count] = $2
        }
        END {
            if (bad || count > 1) exit 2
            if (count == 1) { print states[1]; exit 0 }
            exit 0
        }')" || return 2
    FOUND="$(normalize_job_state "$FOUND")"
    if [ -n "$FOUND" ] && state_is_terminal "$FOUND"; then
        # Terminal rows belong to accounting; keep the active-view contract.
        return 1
    fi
    [ -n "$FOUND" ] || return 1
    printf '%s\n' "$FOUND"
    return 0
}
# A terminal job leaves the default squeue view.  `sacct` keeps a record after
# that (and after an active query was purged), so use it as the fallback when
# squeue cannot see the tracked id.  The allocation row is selected (`-X`) so
# job steps are ignored.
sacct_job_state() {
    [ -n "$JOBID" ] || return 1
    command -v sacct >/dev/null 2>&1 || return 3
    local USER_NAME SLURM_JOB_NAME
    USER_NAME="$(id -un)"
    SLURM_JOB_NAME="$(slurm_job_name)"
    local SARGS=(-X -n -P -j "$JOBID" -u "$USER_NAME"
        --format=JobID,State,Cluster,User,JobName)
    if [ -n "$CLUSTER" ]; then
        SARGS+=(--clusters="$CLUSTER")
    else
        # Federated accounting without a route cluster must stay local instead
        # of taking the first matching row from another cluster.
        SARGS+=(--local)
    fi
    local OUTPUT RC=0 FOUND
    OUTPUT="$(sacct "${SARGS[@]}" 2>/dev/null)" || RC=$?
    [ "$RC" -eq 0 ] || return 2
    FOUND="$(printf '%s\n' "$OUTPUT" | awk -F '|' \
        -v job="$JOBID" -v cluster="$CLUSTER" -v user="$USER_NAME" -v expected="$SLURM_JOB_NAME" '
        function canon(value,    state) {
            state = value
            sub(/^[[:space:]]+/, "", state)
            sub(/[[:space:](].*$/, "", state)
            state = toupper(state)
            while (state ~ /\+$/) {
                sub(/\+$/, "", state)
            }
            if (state == "CANCELED") state = "CANCELLED"
            return state
        }
        $0 == "" { next }
        NF != 5 { bad = 1; next }
        {
            if ($1 != job) {
                if ($5 == expected) bad = 1
                next
            }
            if (cluster != "" && $3 != "" && $3 != cluster) { bad = 1; next }
            if ($4 != user) { bad = 1; next }
            if ($5 != expected) { bad = 1; next }
            state = canon($2)
            if (state == "") { bad = 1; next }
            count++
            states[count] = state
        }
        END {
            if (bad) {
                print "sacct returned a row that does not match the tracked job-name binding for job " job > "/dev/stderr"
                exit 2
            }
            if (count == 0) exit 1
            if (count > 1) {
                print "sacct returned multiple matching rows for job " job " (ambiguous)" > "/dev/stderr"
                exit 2
            }
            print states[1]
            exit 0
        }')" || RC=$?
    case "$RC" in
        0) printf '%s\n' "$FOUND"; return 0 ;;
        1) return 1 ;;
        *) return 2 ;;
    esac
}
# Consult the active queue first, then accounting before declaring a tracked
# id absent.  An active job missing from the default squeue view (hidden
# partition or state) must never look terminal or purged.
tracked_job_state() {
    [ -n "$JOBID" ] || return 1
    local RAW RC=0
    RAW="$(raw_job_state)" || RC=$?
    if [ "$RC" -eq 0 ]; then
        printf '%s\n' "$RAW"
        return 0
    fi
    if [ "$RC" -ne 1 ]; then
        return "$RC"
    fi
    RC=0
    RAW="$(sacct_job_state)" || RC=$?
    if [ "$RC" -eq 0 ]; then
        printf '%s\n' "$RAW"
        return 0
    fi
    if [ "$RC" -eq 1 ] || [ "$RC" -eq 3 ]; then
        return 1
    fi
    return "$RC"
}
# Translate a native Slurm state plus the per-job readiness publication to the
# small computeMCP vocabulary the gateway understands.  PENDING, CONFIGURING
# and RUNNING stay distinct; only documented terminal states map to terminal.
# Requeue/suspend/unknown states stay non-terminal so a transient state or a
# future Slurm token can never release the quota slot.
state_vocab() {
    local RAW NODE="$2"
    RAW="$(normalize_job_state "$1")"
    case "$RAW" in
        PENDING) printf 'pending\n' ;;
        CONFIGURING|REQUEUED|REQUEUE_HOLD|REQUEUE_FED|RESIZING|COMPLETING|SUSPENDED|STOPPED|SIGNALING|STAGE_OUT|RESV_DEL_HOLD|CANCELLING|POWER_UP_NODE|SPECIAL_EXIT)
            printf 'starting\n'
            ;;
        RUNNING)
            if [ -n "$NODE" ]; then
                printf 'ready\n'
            else
                printf 'starting\n'
            fi
            ;;
        COMPLETED|CANCELLED|CANCELED|FAILED|TIMEOUT|NODE_FAIL|PREEMPTED|OUT_OF_MEMORY|BOOT_FAIL|DEADLINE|REVOKED)
            printf 'terminal\n'
            ;;
        "") printf '\n' ;;
        *) printf 'starting\n' ;;
    esac
}
mapped_state() {
    local RAW NODE="" RC=0
    [ -s "$STATE/ready" ] && { read -r NODE < "$STATE/ready" || true; }
    RC=0
    RAW="$(raw_job_state)" || RC=$?
    if [ "$RC" -eq 0 ]; then
        state_vocab "$RAW" "$NODE"
        return 0
    fi
    if [ "$RC" -eq 2 ]; then
        echo "Slurm state query failed; reporting unavailable (not terminal)." >&2
        printf 'unavailable\n'
        return 0
    fi
    RC=0
    RAW="$(sacct_job_state)" || RC=$?
    if [ "$RC" -eq 0 ]; then
        state_vocab "$RAW" "$NODE"
        return 0
    fi
    if [ "$RC" -eq 2 ]; then
        echo "Slurm accounting query failed; reporting unavailable (not terminal)." >&2
        printf 'unavailable\n'
        return 0
    fi
    if [ "$RC" -eq 3 ]; then
        # squeue succeeded without the id and sacct is not installed; keep the
        # legacy purged/terminal mapping for a tracked id.
        if [ -n "$JOBID" ]; then
            printf 'terminal\n'
        else
            printf 'absent\n'
        fi
        return 0
    fi
    # Both commands succeeded without a row for the tracked id: proven absence
    # from the active view and from accounting is purged/terminal.
    if [ -n "$JOBID" ]; then
        printf 'terminal\n'
    else
        printf 'absent\n'
    fi
}

# --- Job-name token (crash-window recovery) ---------------------------------
# The deterministic token is persisted BEFORE sbatch runs and embedded in the
# canonical Slurm JobName.  If the helper dies between sbatch acceptance and
# writing state/jobid, observe and attach can find the allocation again by its
# job name instead of leaking it.
job_name_token_state() {
    [ -s "$STATE/job_name_token" ] || return 1
    local TOKEN
    TOKEN="$(head -n 1 "$STATE/job_name_token")"
    [[ "$TOKEN" =~ ^[0-9a-f]{20}$ ]] || return 1
    printf '%s\n' "$TOKEN"
}
# Find a tracked job by its canonical JobName token: squeue for active jobs,
# then sacct for jobs that already left the default view (or were purged from
# it).  Fail closed on duplicates, malformed rows or identity mismatches.
# Return convention: 0 -> "id|cluster" printed; 1 -> proven absent (both
# successful views had no matching row); 2 -> query failed/ambiguous/malformed.
recover_jobid_by_job_name() {
    local SLURM_JOB_NAME="$1" ID="" CLUSTER_HINT="" SUPERSEDED=""
    [ -n "$SLURM_JOB_NAME" ] || return 1
    if [ -s "$STATE/superseded_jobids" ]; then
        SUPERSEDED="$(awk '/^[0-9]+$/ { printf "%s%s", sep, $0; sep=" " }' \
            "$STATE/superseded_jobids")"
    fi
    if command -v squeue >/dev/null 2>&1; then
        local SEP=$'\x1f' QFMT QARGS
        QFMT="%i${SEP}%j"
        QARGS=(--noheader --user "$(id -un)" --format "$QFMT" --all)
        [ -z "$CLUSTER" ] || QARGS+=(--clusters="$CLUSTER")
        local QOUT QRC=0
        QOUT="$(squeue "${QARGS[@]}" 2>/dev/null)" || QRC=$?
        [ "$QRC" -eq 0 ] || return 2
        ID="$(printf '%s\n' "$QOUT" |
            awk -F "$SEP" -v expected="$SLURM_JOB_NAME" -v superseded="$SUPERSEDED" '
            BEGIN {
                n = split(superseded, list, " ")
                for (i = 1; i <= n; i++) if (list[i] != "") sup[list[i]] = 1
            }
            $0 == "" { next }
            NF != 2 { bad = 1; next }
            {
                id = $1
                name = $2
                if (id in sup) next
                if (name == expected) {
                    if (id !~ /^[0-9]+$/) { bad = 1; next }
                    if (id in seen_other) { bad = 1; next }
                    count++
                    ids[count] = id
                    matched[id] = 1
                } else {
                    if (id in matched) { bad = 1; next }
                    seen_other[id] = 1
                }
            }
            END {
                if (bad || count > 1) exit 2
                if (count == 1) { print ids[1]; exit 0 }
                exit 0
            }')" || return 2
    fi
    if [ -z "$ID" ] && command -v sacct >/dev/null 2>&1; then
        local SARGS=(--noheader --parsable2 --allocations
            --format=JobID,State,Cluster,JobName)
        if [ -n "$CLUSTER" ]; then
            SARGS+=(--clusters="$CLUSTER")
        else
            SARGS+=(--local)
        fi
        local SOUT SRC=0
        SOUT="$(sacct "${SARGS[@]}" -u "$(id -un)" -S now-30days 2>/dev/null)" || SRC=$?
        [ "$SRC" -eq 0 ] || return 2
        local MATCH
        MATCH="$(printf '%s\n' "$SOUT" | awk -F '|' \
            -v expected="$SLURM_JOB_NAME" -v cluster="$CLUSTER" \
            -v superseded="$SUPERSEDED" '
            function canon(value,    state) {
                state = value
                sub(/^[[:space:]]+/, "", state)
                sub(/[[:space:](].*$/, "", state)
                state = toupper(state)
                while (state ~ /\+$/) sub(/\+$/, "", state)
                if (state == "CANCELED") state = "CANCELLED"
                return state
            }
            BEGIN {
                n = split(superseded, list, " ")
                for (i = 1; i <= n; i++) if (list[i] != "") sup[list[i]] = 1
            }
            $0 == "" { next }
            NF != 4 { bad = 1; next }
            {
                id = $1
                if (id in sup) next
                row_state = canon($2)
                row_cluster = $3
                name = $4
                if (name != expected) {
                    if (id in matched) { bad = 1; next }
                    seen_other[id] = 1
                    next
                }
                if (id !~ /^[0-9]+$/) { bad = 1; next }
                if (cluster != "" && row_cluster != "" && row_cluster != cluster) { bad = 1; next }
                if (row_state == "") { bad = 1; next }
                if (id in seen_other) { bad = 1; next }
                count++
                ids[count] = id
                clusters[count] = row_cluster
                matched[id] = 1
            }
            END {
                if (bad || count > 1) exit 2
                if (count == 1) { print ids[1] "|" clusters[1]; exit 0 }
                exit 0
            }')" || return 2
        ID="${MATCH%%|*}"
        if [[ "$MATCH" == *'|'* ]]; then
            CLUSTER_HINT="${MATCH#*|}"
        fi
    fi
    [ -n "$ID" ] || return 1
    [[ "$ID" =~ ^[0-9]+$ ]] || return 2
    if [ -n "$CLUSTER_HINT" ] && ! [[ "$CLUSTER_HINT" =~ ^[A-Za-z0-9._-]+$ ]]; then
        return 2
    fi
    printf '%s|%s\n' "$ID" "$CLUSTER_HINT"
    return 0
}
# Recover and persist the numeric id (and, from accounting, the cluster) when
# it was lost after sbatch accepted the allocation.  A no-op when the id is
# already tracked.  0 success, 1 proven absent, 2 query error/malformed.
ensure_jobid() {
    if [ -n "$JOBID" ]; then
        [[ "$JOBID" =~ ^[0-9]+$ ]] || return 2
        return 0
    fi
    local SLURM_JOB_NAME RECOVERED RC=0
    SLURM_JOB_NAME="$(slurm_job_name)"
    RECOVERED="$(recover_jobid_by_job_name "$SLURM_JOB_NAME")" || RC=$?
    [ "$RC" -eq 0 ] || return "$RC"
    local RECOVERED_ID="${RECOVERED%%|*}" RECOVERED_CLUSTER=""
    if [[ "$RECOVERED" == *'|'* ]]; then
        RECOVERED_CLUSTER="${RECOVERED#*|}"
    fi
    [[ "$RECOVERED_ID" =~ ^[0-9]+$ ]] || return 2
    if [ -n "$RECOVERED_CLUSTER" ] && [ -n "$CLUSTER" ] &&
        [ "$CLUSTER" != "$RECOVERED_CLUSTER" ]; then
        echo "Recovered cluster $RECOVERED_CLUSTER does not match tracked cluster $CLUSTER." >&2
        return 2
    fi
    JOBID="$RECOVERED_ID"
    printf '%s\n' "$JOBID" > "$STATE/jobid"
    if [ -n "$RECOVERED_CLUSTER" ]; then
        CLUSTER="$RECOVERED_CLUSTER"
        printf '%s\n' "$CLUSTER" > "$STATE/cluster"
    fi
    echo "Recovered Slurm job $JOBID from job-name token." >&2
    return 0
}

# Verify that a live PID really is THIS job's relay, not a recycled PID that
# now belongs to another process (for example another job's relay using the
# shared bundle script path).  The command line must name this relay script,
# carry this job id and this state directory's ready file, and agree on the
# federation cluster when one is tracked.
relay_pid_owned() {
    local PID="$1"
    local -a ARGV=()
    [[ "$PID" =~ ^[0-9]+$ ]] || return 1
    kill -0 "$PID" 2>/dev/null || return 1
    [ -r "/proc/$PID/cmdline" ] || return 1
    mapfile -d '' -t ARGV < "/proc/$PID/cmdline" 2>/dev/null || return 1
    local SCRIPT_OK=0 JOB_OK=0 READY_OK=0 CLUSTER_FOUND=0
    local EXPECT_CLUSTER="${CLUSTER:-}"
    local I=0 ARG VALUE
    while (( I < ${#ARGV[@]} )); do
        ARG="${ARGV[I]}"
        case "$ARG" in
            "$RELAY"|"$STATE/relay.py") SCRIPT_OK=1 ;;
            "$STATE/relay.ready") READY_OK=1 ;;
            --job-id)
                if (( I + 1 < ${#ARGV[@]} )); then
                    I=$((I + 1))
                    [ "${ARGV[I]}" = "$JOB_ID" ] && JOB_OK=1
                fi
                ;;
            --job-id=*)
                [ "${ARG#--job-id=}" = "$JOB_ID" ] && JOB_OK=1
                ;;
            --ready-file)
                if (( I + 1 < ${#ARGV[@]} )); then
                    I=$((I + 1))
                    [ "${ARGV[I]}" = "$STATE/relay.ready" ] && READY_OK=1
                fi
                ;;
            --ready-file=*)
                [ "${ARG#--ready-file=}" = "$STATE/relay.ready" ] && READY_OK=1
                ;;
            --cluster)
                if (( I + 1 < ${#ARGV[@]} )); then
                    I=$((I + 1))
                    VALUE="${ARGV[I]}"
                    [ "$VALUE" = "$EXPECT_CLUSTER" ] || return 1
                    CLUSTER_FOUND=1
                fi
                ;;
            --cluster=*)
                VALUE="${ARG#--cluster=}"
                [ "$VALUE" = "$EXPECT_CLUSTER" ] || return 1
                CLUSTER_FOUND=1
                ;;
        esac
        I=$((I + 1))
    done
    [ "$SCRIPT_OK" = 1 ] && [ "$JOB_OK" = 1 ] && [ "$READY_OK" = 1 ] || return 1
    if [ -n "$EXPECT_CLUSTER" ] && [ "$CLUSTER_FOUND" != 1 ]; then
        return 1
    fi
    return 0
}
relay_running() {
    local PID
    PID="$(cat "$STATE/relay.pid" 2>/dev/null || true)"
    relay_pid_owned "$PID"
}
relay_ready_port() {
    local LINE READY_PID READY_PORT
    [ -s "$STATE/relay.ready" ] || return 1
    read -r READY_PID READY_PORT < "$STATE/relay.ready" || true
    [[ "$READY_PORT" =~ ^[0-9]+$ ]] || return 1
    (( READY_PORT >= 1 && READY_PORT <= 65535 )) || return 1
    printf '%s\n' "$READY_PORT"
}
stop_relay() {
    local PID
    PID="$(cat "$STATE/relay.pid" 2>/dev/null || true)"
    if relay_pid_owned "$PID"; then
        kill "$PID" 2>/dev/null || true
        for (( I = 0; I < 50; I++ )); do
            relay_pid_owned "$PID" || break
            sleep 0.1
        done
    fi
    rm -f "$STATE/relay.pid" "$STATE/tunnel-job" "$STATE/relay.ready" "$STATE/relay.port"
}
job_container_port() {
    local VALUE
    if [ -s "$STATE/container.port" ]; then
        VALUE="$(head -n 1 "$STATE/container.port" || true)"
        if [[ "$VALUE" =~ ^[0-9]+$ ]] && (( VALUE >= 1 && VALUE <= 65535 )); then
            printf '%s\n' "$VALUE"
            return 0
        fi
    fi
    # Docker maps the container port to an ephemeral HOST port, which is what a
    # process on the compute node dials.  Fall back to the host port published
    # in container.endpoint when container.port was not written (an older
    # container helper).  A literal 0 is "ephemeral", never a readiness value.
    if [ -s "$STATE/container.endpoint" ]; then
        VALUE="$(head -n 1 "$STATE/container.endpoint" || true)"
        VALUE="${VALUE##*:}"
        if [[ "$VALUE" =~ ^[0-9]+$ ]] && (( VALUE >= 1 && VALUE <= 65535 )); then
            printf '%s\n' "$VALUE"
            return 0
        fi
    fi
    if [[ "$CONTAINER_PORT" =~ ^[0-9]+$ ]] &&
        (( CONTAINER_PORT >= 1 && CONTAINER_PORT <= 65535 )); then
        printf '%s\n' "$CONTAINER_PORT"
        return 0
    fi
    return 1
}
# Drop the readiness/publication files of a PREVIOUS allocation before a new
# sbatch.  A re-submit reuses the per-job state directory, so a stale ready
# node, container port/endpoint or cancellation marker would make observe and
# attach report (or dial) the dead allocation's endpoint.
# Also forget the previous allocation's native id and cluster: if the new
# sbatch fails or the helper dies before persisting its answer, ensure_jobid
# must run job-name recovery for the new attempt instead of accepting the old
# id as current.
# The previous allocation's data plan and headless result are per-attempt
# state as well: a stale plan would make a data-less resubmit enter the data
# gate, and a stale result would report the old allocation until the new one
# finishes.  A data-enabled submission rewrites its plan after prepare and a
# headless job writes its result at exit, so dropping them here is safe.
clear_stale_runtime_state() {
    local MARKER SUPERSEDED_FILE
    stop_relay
    # Remember the allocation this attempt supersedes so job-name recovery can
    # never resurrect it after the new attempt fails or dies before writing id.
    if [ -n "$JOBID" ] && [[ "$JOBID" =~ ^[0-9]+$ ]]; then
        SUPERSEDED_FILE="$STATE/superseded_jobids"
        if ! { [ -s "$SUPERSEDED_FILE" ] && grep -Fxq -- "$JOBID" "$SUPERSEDED_FILE"; }; then
            printf '%s\n' "$JOBID" >> "$SUPERSEDED_FILE"
        fi
    fi
    rm -f -- "$STATE/ready" "$STATE/container.port" \
        "$STATE/container.endpoint" "$STATE/cancelled" \
        "$STATE/relay.pid" "$STATE/relay.ready" "$STATE/relay.port" \
        "$STATE/tunnel-job" "$STATE/jobid" "$STATE/cluster" \
        "$STATE/data-plan.json" "$STATE/result.json"
    JOBID=""
    CLUSTER=""
    for MARKER in "$STATE"/ready.* "$STATE"/container.port.tmp.* \
        "$STATE"/container.endpoint.tmp.* "$STATE"/data-plan.json.tmp.* \
        "$STATE"/result.json.tmp.*; do
        [ -e "$MARKER" ] || continue
        rm -f -- "$MARKER"
    done
}

# --- Direct (non-Slurm) mode helpers ---------------------------------------
container_state() {
    case "$RUNTIME" in
        apptainer)
            if apptainer instance list 2>/dev/null | awk -v NAME="$NAME" '$1 == NAME {FOUND=1} END {exit !FOUND}'; then
                return 0
            fi
            [ -d "$SANDBOX" ] && return 1
            return 2
            ;;
        docker|podman)
            if "$RUNTIME" container inspect "$NAME" >/dev/null 2>&1; then
                [ "$("$RUNTIME" container inspect --format '{{.State.Running}}' "$NAME")" = true ] && return 0
                return 1
            fi
            return 2
            ;;
        *) return 2 ;;
    esac
}

runtime_tool() {
    case "$RUNTIME" in
        apptainer) command -v apptainer >/dev/null || { echo 'apptainer not found.' >&2; exit 1; } ;;
        docker|podman) command -v "$RUNTIME" >/dev/null || { echo "$RUNTIME not found." >&2; exit 1; } ;;
        *)
            if command -v apptainer >/dev/null; then RUNTIME=apptainer
            elif command -v docker >/dev/null; then RUNTIME=docker
            elif command -v podman >/dev/null; then RUNTIME=podman
            else echo 'Set COMPUTEMCP_CONTAINER_RUNTIME to apptainer, docker or podman.' >&2; exit 1
            fi
            export COMPUTEMCP_CONTAINER_RUNTIME="$RUNTIME"
            ;;
    esac
}
container_missing() {
    if [ "$ROOT_MODE" = clean ]; then
        if [ "${CLEAN_SOURCE:-}" = derived ]; then
            [ ! -f "$IMAGE_DIR/base.sif" ] || [ -L "$IMAGE_DIR/base.sif" ]
        else
            [ ! -r "$CLEAN_IMAGE" ]
        fi
        return
    fi
    case "$RUNTIME" in
        apptainer) [ ! -d "$SANDBOX" ] ;;
        docker|podman) ! "$RUNTIME" image inspect "${NAME,,}:latest" >/dev/null 2>&1 ;;
        *) return 1 ;;
    esac
}

COMPUTE_BUILD=0
if [ "$BUILD_LOCATION" = compute ]; then
    if [ "$HAVE_SLURM" = 1 ]; then
        COMPUTE_BUILD=1
    else
        echo "WARNING: build-location = compute requires Slurm; falling back to building on the login/remote node." >&2
    fi
fi

# Data-enabled managed jobs defer Docker container creation to the compute
# node, where job.sh runs the activation gate before container.sh creates and
# mounts the container.  The trusted helper sets this marker only for the
# login-side prepare of a job with a nonempty data plan.  Building the derived
# image on the login node is still required for build-location = login, so use
# the image-only prepare-run action instead of build (which also creates the
# container).
DEFER_DOCKER_CONTAINER=0
if [ "${COMPUTEMCP_DEFER_DOCKER_CONTAINER:-0}" = 1 ]; then
    DEFER_DOCKER_CONTAINER=1
fi

ensure_container() {
    runtime_tool
    if [ "$RUN_MODE" = headless ]; then
        if [ "$ROOT_MODE" = clean ]; then
            if [ "${CLEAN_SOURCE:-}" != derived ]; then
                [ -r "$CLEAN_IMAGE" ] || { echo "Clean image missing/unreadable: $CLEAN_IMAGE" >&2; exit 1; }
            fi
            COMPUTEMCP_SKIP_SSH_KEY=1 bash "$CONTAINER_SCRIPT" prepare-run
            return 0
        fi
        [ -n "$IMAGE" ] || { echo 'COMPUTEMCP_IMAGE is required.' >&2; exit 1; }
        if [ "$PREPARED_SANDBOX" = 1 ]; then
            # A reader only verifies an already-prepared sandbox; the
            # prepare-run dispatch collapses to the verify-only path and never
            # builds or configures on the login or compute node.
            COMPUTEMCP_SKIP_SSH_KEY=1 bash "$CONTAINER_SCRIPT" prepare-run
            return 0
        fi
        if [ "$COMPUTE_BUILD" = 1 ] && container_missing; then
            echo "Runtime artifact missing; it will be prepared on the compute node (build-location = compute)." >&2
            return 0
        fi
        COMPUTEMCP_SKIP_SSH_KEY=1 bash "$CONTAINER_SCRIPT" prepare-run
        return 0
    fi
    resolve_ssh_key
    if [ "$ROOT_MODE" = clean ]; then
        if [ "${CLEAN_SOURCE:-}" != derived ]; then
            [ -r "$CLEAN_IMAGE" ] || { echo "Clean image missing/unreadable: $CLEAN_IMAGE" >&2; exit 1; }
        fi
        bash "$CONTAINER_SCRIPT" configure
        return 0
    fi
    [ -n "$IMAGE" ] || { echo 'COMPUTEMCP_IMAGE is required.' >&2; exit 1; }
    if [ "$PREPARED_SANDBOX" = 1 ]; then
        echo "Verifying the prepared Apptainer sandbox on the login node." >&2
        bash "$CONTAINER_SCRIPT" configure
        return 0
    fi
    if [ "$COMPUTE_BUILD" = 1 ]; then
        if container_missing; then
            echo "Sandbox missing; it will be built on the compute node (build-location = compute)." >&2
            return 0
        fi
        echo "Container present; configuring it on the login node." >&2
        bash "$CONTAINER_SCRIPT" configure
        return 0
    fi
    if [ "$RUNTIME" != apptainer ] && [ "$DEFER_DOCKER_CONTAINER" = 1 ]; then
        if container_missing; then
            echo "Docker image missing; building it on the login node; container creation is deferred to the compute node after the data activation gate." >&2
            COMPUTEMCP_SKIP_SSH_KEY=1 bash "$CONTAINER_SCRIPT" prepare-run
        fi
        return 0
    fi
    if container_missing; then
        echo "Container missing; building it on the login node." >&2
        bash "$CONTAINER_SCRIPT" build
    else
        echo "Container present; configuring it on the login node." >&2
        bash "$CONTAINER_SCRIPT" configure
    fi
}

direct_provision() {
    if container_state; then
        echo "Reusing running container $NAME." >&2
    else
        echo "Starting container $NAME on the remote node." >&2
        bash "$CONTAINER_SCRIPT" start
    fi
    printf '%s\n' "$RUNTIME" > "$STATE/container.runtime"
    local ENDPOINT
    ENDPOINT="$(resolve_container_endpoint)" || {
        echo "Could not determine the container endpoint for $NAME." >&2
        exit 1
    }
    printf 'ENDPOINT %s\n' "$ENDPOINT"
}

# --- Per-job settings file -------------------------------------------------
# Validate the data-activation settings the Slurm bundle accepts in the
# environment/settings allowlists.  Values are emission-only when present; an
# invalid value fails closed instead of being sanitized silently.
validate_data_activation_settings() {
    if [ "${COMPUTEMCP_DEPLOYMENT_GENERATION+x}" = x ]; then
        local GENERATION="${COMPUTEMCP_DEPLOYMENT_GENERATION}"
        if ! [[ "$GENERATION" =~ ^[0-9]{1,12}$ ]]; then
            echo 'Invalid COMPUTEMCP_DEPLOYMENT_GENERATION (expected an integer with 1..12 digits).' >&2
            exit 2
        fi
    fi
    if [ "${COMPUTEMCP_DATA_ACTIVATION_TIMEOUT+x}" = x ]; then
        local TIMEOUT="${COMPUTEMCP_DATA_ACTIVATION_TIMEOUT}"
        if ! [[ "$TIMEOUT" =~ ^[0-9]{1,5}$ ]] ||
            (( 10#$TIMEOUT < 1 || 10#$TIMEOUT > 3600 )); then
            echo 'Invalid COMPUTEMCP_DATA_ACTIVATION_TIMEOUT (expected an integer 1..3600).' >&2
            exit 2
        fi
    fi
}

write_settings() {
    local FILE="$1"
    validate_data_activation_settings
    local WRITABLE_LOCK_WAIT="${COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS:-}"
    if [ -n "$WRITABLE_LOCK_WAIT" ]; then
        if ! python3 - "$WRITABLE_LOCK_WAIT" <<'PYWAIT'
import math, re, sys
value = sys.argv[1]
if not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", value):
    raise SystemExit(1)
parsed = float(value)
if not math.isfinite(parsed) or parsed < 0 or parsed > 86400:
    raise SystemExit(1)
PYWAIT
        then
            echo "Invalid COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS: expected 0..86400 seconds (empty/0 uses the 3600 s default)." >&2
            exit 2
        fi
    fi
    {
        printf '# computeMCP per-job settings for job %s (slurm %s)\n' "$JOB_ID" "${JOBID:-none}"
        printf '# Sourced by computemcp-job.sh; generated by computemcp-provision.sh.\n'
        printf 'export COMPUTEMCP_SYSTEM=%q\n' "$SYSTEM"
        printf 'export COMPUTEMCP_STORAGE_ROOT=%q\n' "$STORAGE_ROOT"
        printf 'export COMPUTEMCP_STATE_DIR=%q\n' "$STATE"
        printf 'export COMPUTEMCP_JOB_ID=%q\n' "$JOB_ID"
        printf 'export COMPUTEMCP_CONTAINER_NAME=%q\n' "$NAME"
        printf 'export COMPUTEMCP_BUNDLE_DIR=%q\n' "$COMPUTEMCP_BUNDLE_DIR"
        printf 'export COMPUTEMCP_SANDBOX_DIR=%q\n' "$SANDBOX"
        printf 'export COMPUTEMCP_HOST_HOME=%q\n' "$HOST_HOME"
        printf 'export COMPUTEMCP_CONTAINER_RUNTIME=%q\n' "$RUNTIME"
        printf 'export COMPUTEMCP_ROOT_MODE=%q\n' "$ROOT_MODE"
        printf 'export COMPUTEMCP_CLEAN_IMAGE=%q\n' "$CLEAN_IMAGE"
        printf 'export COMPUTEMCP_JOB_KIND=%q\n' "$JOB_KIND"
        printf 'export COMPUTEMCP_CLIENT_ID=%q\n' "$CLIENT_ID"
        printf 'export COMPUTEMCP_CLEAN_HOME=%q\n' "$CLEAN_HOME"
        printf 'export COMPUTEMCP_IMAGE=%q\n' "$IMAGE"
        printf 'export COMPUTEMCP_GPU_VENDORS=%q\n' "$GPU_VENDORS"
        printf 'export COMPUTEMCP_BUILD_LOCATION=%q\n' "$BUILD_LOCATION"
        printf 'export COMPUTEMCP_CPUS_PER_NODE=%q\n' "${COMPUTEMCP_CPUS_PER_NODE:-}"
        printf 'export COMPUTEMCP_GPUS_PER_NODE=%q\n' "${COMPUTEMCP_GPUS_PER_NODE:-}"
        printf 'export COMPUTEMCP_MEMORY_PER_NODE_MIB=%q\n' "${COMPUTEMCP_MEMORY_PER_NODE_MIB:-}"
        printf 'export COMPUTEMCP_CONTAINER_PORT=%q\n' "$CONTAINER_PORT"
        printf 'export COMPUTEMCP_SSH_WAIT_SECONDS=%q\n' "$SSH_WAIT_SECONDS"
        printf 'export COMPUTEMCP_SSH_USER=%q\n' "${COMPUTEMCP_SSH_USER:-ubuntu}"
        printf 'export COMPUTEMCP_SSH_PUBLIC_KEY=%q\n' "${COMPUTEMCP_SSH_PUBLIC_KEY:-}"
        printf 'export COMPUTEMCP_CPU_BIND=%q\n' "$CPU_BIND"
        printf 'export COMPUTEMCP_SRUN_ARGS=%q\n' "${COMPUTEMCP_SRUN_ARGS:-}"
        printf 'export COMPUTEMCP_PROVISION_ENV=%q\n' "${COMPUTEMCP_PROVISION_ENV:-}"
        printf 'export COMPUTEMCP_HOME_BASE=%q\n' "${COMPUTEMCP_HOME_BASE:-}"
        if [ -n "$WORKSPACE_DIR" ]; then
            printf 'export COMPUTEMCP_WORKSPACE_DIR=%q\n' "$WORKSPACE_DIR"
            printf 'export COMPUTEMCP_WORKSPACE_MODE=%q\n' "$WORKSPACE_MODE"
            printf 'export COMPUTEMCP_WORKSPACE_SCOPE=%q\n' "$WORKSPACE_SCOPE"
        fi
        [ -z "$RUN_MODE" ] || printf 'export COMPUTEMCP_RUN_MODE=%q\n' "$RUN_MODE"
        [ -z "$RUN_PAYLOAD" ] || printf 'export COMPUTEMCP_RUN_PAYLOAD=%q\n' "$RUN_PAYLOAD"
        if [ "${COMPUTEMCP_DEPLOYMENT_GENERATION+x}" = x ]; then
            printf 'export COMPUTEMCP_DEPLOYMENT_GENERATION=%q\n' "$COMPUTEMCP_DEPLOYMENT_GENERATION"
        fi
        if [ "${COMPUTEMCP_DATA_ACTIVATION_TIMEOUT+x}" = x ]; then
            printf 'export COMPUTEMCP_DATA_ACTIVATION_TIMEOUT=%q\n' "$COMPUTEMCP_DATA_ACTIVATION_TIMEOUT"
        fi
        if [ -n "$WRITABLE_LOCK_WAIT" ]; then
            printf 'export COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS=%q\n' "$WRITABLE_LOCK_WAIT"
        fi
        [ "$PREPARED_SANDBOX" = 0 ] || printf 'export COMPUTEMCP_PREPARED_SANDBOX=%q\n' "$PREPARED_SANDBOX"
        if [ "$V2_ENV" = 1 ]; then
            printf 'export COMPUTEMCP_QUEUE=%q\n' "$QUEUE"
            printf 'export COMPUTEMCP_ENVIRONMENT=%q\n' "$ENVIRONMENT"
            printf 'export COMPUTEMCP_DEPLOYMENT_ID=%q\n' "$DEPLOYMENT_ID"
            printf 'export COMPUTEMCP_RECIPE_BUILD_REVISION=%q\n' "$RECIPE_BUILD_REVISION"
            printf 'export COMPUTEMCP_ENVIRONMENT_DIR=%q\n' "$ENVIRONMENT_DIR"
            printf 'export COMPUTEMCP_IMAGE_DIR=%q\n' "$IMAGE_DIR"
            printf 'export COMPUTEMCP_WRITABLE_SANDBOX_DIR=%q\n' "$WRITABLE_SANDBOX"
            printf 'export COMPUTEMCP_IMAGE_DIGEST=%q\n' "$IMAGE_DIGEST"
            if [ "$ROOT_MODE" = clean ]; then
                printf 'export COMPUTEMCP_CLEAN_SOURCE=%q\n' "$CLEAN_SOURCE"
                printf 'export COMPUTEMCP_DERIVED_SOURCE_REVISION=%q\n' "$DERIVED_SOURCE_REVISION"
            fi
            printf 'export COMPUTEMCP_ARCHITECTURE=%q\n' "$ARCHITECTURE"
            printf 'export COMPUTEMCP_COMPUTE_PROVISION_ENV=%q\n' "$COMPUTE_PROVISION_ENV"
            printf 'export COMPUTEMCP_BUILD_REVISION=%q\n' "$BUILD_REVISION"
            printf 'export COMPUTEMCP_BUILD_SETUP_DIGEST=%q\n' "$BUILD_SETUP_DIGEST"
            printf 'export COMPUTEMCP_BUILD_HELPER_REVISION=%q\n' "$BUILD_HELPER_REVISION"
        fi
    } > "$FILE.tmp"
    mv -- "$FILE.tmp" "$FILE"
    chmod 600 "$FILE"
}

# --- Prepare stage (managed typed helper) ----------------------------------
# Runs the trusted login-side preparation (hooks + container ensure/configure +
# durable state + protected per-job settings file) WITHOUT running sbatch.  The
# typed helper calls this immediately before its own validated sbatch so an
# allocation can never be created before its settings exist.
prepare_allocation() {
    apply_provision_env
    validate_data_activation_settings
    select_home
    select_workspace
    export COMPUTEMCP_HOST_HOME="$HOST_HOME"
    ensure_container
    printf '%s\n' slurm > "$STATE/mode"
    printf '%s\n' "$ROOT_MODE" > "$STATE/root_mode"
    printf '%s\n' "$JOB_KIND" > "$STATE/job_kind"
    [ -z "$CLEAN_HOME" ] || printf '%s\n' "$CLEAN_HOME" > "$STATE/clean_home"
    printf '%s\n' "$HOST_HOME" > "$STATE/home"
    printf '%s\n' "$NAME" > "$STATE/instance"
    printf '%s\n' "$RUNTIME" > "$STATE/container.runtime"
    clear_stale_runtime_state
    local SETTINGS="$STATE/srun-$SYSTEM.settings"
    write_settings "$SETTINGS"
    printf 'STATE_DIR %s\n' "$STATE"
    printf 'SETTINGS_PATH %s\n' "$SETTINGS"
}

# --- Submit stage -----------------------------------------------------------
submit_allocation() {
    apply_provision_env
    validate_data_activation_settings
    select_home
    select_workspace
    export COMPUTEMCP_HOST_HOME="$HOST_HOME"
    ensure_container
    printf '%s\n' slurm > "$STATE/mode"
    printf '%s\n' "$ROOT_MODE" > "$STATE/root_mode"
    printf '%s\n' "$JOB_KIND" > "$STATE/job_kind"
    [ -z "$CLEAN_HOME" ] || printf '%s\n' "$CLEAN_HOME" > "$STATE/clean_home"
    printf '%s\n' "$HOST_HOME" > "$STATE/home"
    printf '%s\n' "$NAME" > "$STATE/instance"
    printf '%s\n' "$RUNTIME" > "$STATE/container.runtime"

    # Every submit is a fresh allocation: forget the previous run's readiness.
    clear_stale_runtime_state

    local SETTINGS="$STATE/srun-$SYSTEM.settings"
    local SLURM_JOB_NAME
    SLURM_JOB_NAME="$(slurm_job_name)"
    local HELPER_ARGS=(--parsable --job-name="$SLURM_JOB_NAME")
    sbatch_has() {
        local WANTED="$1" ARG
        for ARG in ${SBATCH_ARGS[@]+"${SBATCH_ARGS[@]}"}; do
            case "$ARG" in "$WANTED"|"$WANTED"=*) return 0 ;; esac
        done
        return 1
    }
    sbatch_has --output || sbatch_has -o || HELPER_ARGS+=(--output="$STATE/slurm-%j.log")
    sbatch_has --error  || sbatch_has -e || HELPER_ARGS+=(--error="$STATE/slurm-%j.log")
    # Persist the derived job-name token before sbatch so a lost numeric id
    # is recoverable from the durable canonical JobName.
    resolve_job_name_token >/dev/null
    write_settings "$SETTINGS"
    local RESULT
    RESULT="$(sbatch ${SBATCH_ARGS[@]+"${SBATCH_ARGS[@]}"} "${HELPER_ARGS[@]}" "$JOB_SCRIPT" "$SETTINGS")"
    JOBID="${RESULT%%;*}"
    [[ "$JOBID" =~ ^[0-9]+$ ]] || { echo "Invalid sbatch result: $RESULT" >&2; exit 1; }
    CLUSTER=""
    if [[ "$RESULT" == *';'* ]]; then CLUSTER="${RESULT#*;}"; fi
    # Persist the native id immediately: a later crash must not lose it.  The
    # job-name token was persisted before sbatch, so even this window is
    # recoverable.
    printf '%s\n' "$JOBID" > "$STATE/jobid"
    printf '%s\n' "$CLUSTER" > "$STATE/cluster"
    echo "Submitted job $JOB_ID as Slurm $JOBID (cluster ${CLUSTER:-default})." >&2
    printf 'JOB_ID %s\n' "$JOB_ID"
    printf 'SLURM_JOB_ID %s\n' "$JOBID"
    printf 'CLUSTER %s\n' "${CLUSTER:-default}"
    printf 'STATE pending\n'
}

# --- Observe stage ----------------------------------------------------------
observe_job() {
    local RECOVER_RC=0
    ensure_jobid || RECOVER_RC=$?
    if [ "$RECOVER_RC" -eq 2 ]; then
        echo "Slurm job recovery query failed; reporting unavailable (not terminal)." >&2
        printf 'STATE unavailable\n'
        return 0
    fi
    local STATE_NAME
    STATE_NAME="$(mapped_state)"
    printf 'STATE %s\n' "$STATE_NAME"
    [ -z "$JOBID" ] || printf 'SLURM_JOB_ID %s\n' "$JOBID"
    [ -z "$CLUSTER" ] || printf 'CLUSTER %s\n' "$CLUSTER"
    # Readiness files are per-attempt state.  Only report them when the
    # scheduler confirms this allocation is RUNNING and ready, never while it
    # is requeued/preempted (a stale old-attempt ready file would otherwise
    # point observe at the dead node and port).
    if [ "$STATE_NAME" = ready ] && [ -s "$STATE/ready" ]; then
        printf 'NODE %s\n' "$(head -n 1 "$STATE/ready")"
    fi
    local CPORT
    if [ "$STATE_NAME" = ready ] && CPORT="$(job_container_port 2>/dev/null)"; then
        printf 'CONTAINER_PORT %s\n' "$CPORT"
    fi
    return 0
}

# --- Attach stage -----------------------------------------------------------
attach_job() {
    apply_provision_env
    local RECOVER_RC=0
    ensure_jobid || RECOVER_RC=$?
    if [ "$RECOVER_RC" -eq 2 ]; then
        echo "Slurm job recovery query failed; refusing to attach." >&2
        exit 1
    fi
    [ -n "$JOBID" ] || { echo 'No tracked job; submit first.' >&2; exit 1; }
    local END=$((SECONDS + WAIT_SECONDS))
    local NODE="" RAW="" VOCAB=""
    while (( SECONDS < END )); do
        RAW="$(raw_job_state || true)"
        NODE=""
        if [ -s "$STATE/ready" ]; then
            read -r NODE < "$STATE/ready" || true
        fi
        # Use the same mapping as observe (mapped_state/state_vocab) so the
        # two stages can never disagree about a state.  SUSPENDED, COMPLETING,
        # CONFIGURING, REQUEUED and RESIZING are non-terminal there, so attach
        # keeps waiting for them instead of aborting on its own private list.
        VOCAB="$(mapped_state)"
        case "$VOCAB" in
            ready)
                [ -n "$NODE" ] && break
                ;;
            pending|starting)
                # A ready file from an earlier allocation attempt is stale
                # while the scheduler is requeued/pending/starting; never let
                # it survive a timeout and look like a ready node.
                NODE=""
                ;;
            terminal)
                tail -n 60 "$STATE/slurm-$JOBID.log" >&2 2>/dev/null || true
                echo "Job $JOBID is terminal ($RAW)." >&2
                exit 1
                ;;
            unavailable)
                echo "Job $JOBID scheduler state is unavailable ($RAW); refusing to guess." >&2
                exit 1
                ;;
            *)
                tail -n 60 "$STATE/slurm-$JOBID.log" >&2 2>/dev/null || true
                echo "Job $JOBID is in an unknown state ($RAW)." >&2
                exit 1
                ;;
        esac
        sleep 2
    done
    [ -n "$NODE" ] || {
        echo "Timed out waiting for job $JOBID; it stays tracked for the next call." >&2
        exit 1
    }
    [[ "$NODE" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || { echo "Invalid node name: $NODE" >&2; exit 1; }

    local CPORT
    CPORT="$(job_container_port)" || {
        echo 'Container port is not published yet.' >&2
        exit 1
    }
    export COMPUTEMCP_CONTAINER_PORT="$CPORT"
    export COMPUTEMCP_CPU_BIND="$CPU_BIND"

    if [ -z "$FORWARD_PORT_OVERRIDE" ]; then
        if relay_running && [ -s "$STATE/relay.port" ]; then
            RECORDED_PORT="$(head -n 1 "$STATE/relay.port" 2>/dev/null || true)"
            if [[ "$RECORDED_PORT" =~ ^[0-9]+$ ]] &&
               (( RECORDED_PORT >= 1 && RECORDED_PORT <= 65535 )); then
                PORT="$RECORDED_PORT"
            else
                PORT=0
            fi
        else
            PORT=0
        fi
    fi

    local WANTED="${CLUSTER:-default} $JOBID $NODE $PORT $CPORT"
    if ! relay_running || [ "$(cat "$STATE/tunnel-job" 2>/dev/null || true)" != "$WANTED" ]; then
        stop_relay
        local RELAY_ARGS=(--job-id "$JOB_ID")
        [ -z "$CLUSTER" ] || RELAY_ARGS+=(--cluster "$CLUSTER")
        nohup python3 "$RELAY" "${RELAY_ARGS[@]}" --ready-file "$STATE/relay.ready" \
            "$PORT" "$JOBID" "$NODE" \
            </dev/null >>"$STATE/relay.log" 2>&1 9>&- &
        printf '%s\n' "$!" > "$STATE/relay.pid"
        for (( I = 0; I < 50; I++ )); do
            [ -s "$STATE/relay.ready" ] && break
            kill -0 "$(cat "$STATE/relay.pid")" 2>/dev/null || break
            sleep 0.1
        done
        if ! { relay_running && [ -s "$STATE/relay.ready" ]; }; then
            echo "Relay failed; see $STATE/relay.log" >&2
            stop_relay
            exit 1
        fi
    fi

    local PARSED_PORT
    PARSED_PORT="$(relay_ready_port || true)"
    if [ -z "$PARSED_PORT" ]; then
        echo "Relay ready file $STATE/relay.ready is missing or malformed." >&2
        if [ -n "$FORWARD_PORT_OVERRIDE" ]; then
            PORT="$FORWARD_PORT_OVERRIDE"
        else
            echo "Cannot determine the relay port; see $STATE/relay.log" >&2
            stop_relay
            exit 1
        fi
    else
        PORT="$PARSED_PORT"
    fi
    PORT_TMP="$STATE/relay.port.tmp.$$"
    printf '%s\n' "$PORT" > "$PORT_TMP"
    mv -f "$PORT_TMP" "$STATE/relay.port"
    # Rebuild WANTED with the concrete bound port so a reconnect sees a match
    # and reuses the relay instead of restarting it.
    WANTED="${CLUSTER:-default} $JOBID $NODE $PORT $CPORT"
    printf '%s\n' "$WANTED" > "$STATE/tunnel-job"

    local READY=0
    for (( I = 0; I < 3; I++ )); do
        if python3 "$RELAY" --check "$PORT"; then READY=1; break; fi
        relay_running || { echo "Relay failed; see $STATE/relay.log" >&2; exit 1; }
        sleep 1
    done
    [ "$READY" = 1 ] || { echo 'Container SSH endpoint is unavailable.' >&2; exit 1; }

    echo "Ready: job $JOB_ID (Slurm $JOBID) on $NODE, local port $PORT, container port $CPORT." >&2
    printf 'ENDPOINT 127.0.0.1:%s\n' "$PORT"
}

# --- Cancel and detach ------------------------------------------------------
cancel_job() {
    if [ "$MODE" = direct ]; then
        load_action_home
        bash "$CONTAINER_SCRIPT" stop
        echo "Stopped direct container ${SYSTEM}; files remain." >&2
        return 0
    fi
    local RECOVER_RC=0
    ensure_jobid || RECOVER_RC=$?
    if [ "$RECOVER_RC" -eq 2 ]; then
        echo "Slurm job recovery query failed; refusing to report cancellation." >&2
        return 1
    fi
    if [ -n "$JOBID" ]; then
        [[ "$JOBID" =~ ^[0-9]+$ ]] || {
            echo "Invalid tracked scalar job ID: $JOBID" >&2
            return 1
        }
        local RAW_STATE STATE_RC=0
        # Strict cancel: only a unique active non-terminal squeue row with the
        # exact tracked id, user and canonical job name authorizes scancel.
        RAW_STATE="$(raw_job_state)" || STATE_RC=$?
        case "$STATE_RC" in
            0)
                if state_is_terminal "$RAW_STATE"; then
                    # Terminal rows never authorize scancel.
                    :
                else
                    local SCANCEL_ARGS=("$JOBID")
                    [ -z "$CLUSTER" ] || SCANCEL_ARGS=(--clusters="$CLUSTER" "$JOBID")
                    local SCANCEL_RC=0
                    scancel "${SCANCEL_ARGS[@]}" || SCANCEL_RC=$?
                    if [ "$SCANCEL_RC" -ne 0 ]; then
                        echo "scancel failed for Slurm job $JOBID (exit $SCANCEL_RC); cancellation not confirmed." >&2
                        return "$SCANCEL_RC"
                    fi
                fi
                ;;
            1)
                # Absent from the active view (already terminal/purged or no
                # exact active identity match): idempotent no-op, no scancel.
                ;;
            2)
                echo "Slurm state query failed; refusing to report cancellation of $JOBID." >&2
                return 1
                ;;
            *)
                echo "Unexpected Slurm state query status ($STATE_RC); refusing to report cancellation." >&2
                return 1
                ;;
        esac
    fi
    stop_relay
    printf '%s\n' cancelled > "$STATE/cancelled.tmp.$$"
    mv -f "$STATE/cancelled.tmp.$$" "$STATE/cancelled"
    echo "Cancelled job ${JOB_ID} (Slurm ${JOBID:-none}); durable files remain." >&2
}

detach_job() {
    if [ "$MODE" = direct ]; then
        echo "Detached direct target ${SYSTEM}; the container keeps running." >&2
        return 0
    fi
    stop_relay
    echo "Detached job ${JOB_ID} (Slurm ${JOBID:-none}); it keeps running under Slurm." >&2
}

# --- Action dispatch --------------------------------------------------------
case "$ACTION" in
    stop)
        if [ "$MODE" = direct ]; then
            load_action_home
            bash "$CONTAINER_SCRIPT" stop
            echo "Stopped direct container ${SYSTEM}; files remain." >&2
        else
            # Slurm stop detaches, it never scancels.  Cancellation is a
            # separate explicit operation.
            detach_job
        fi
        exit 0
        ;;
    detach)
        detach_job
        exit 0
        ;;
    cancel)
        cancel_job
        exit $?
        ;;
    status)
        if [ "$MODE" = direct ]; then
            ENDPOINT="$(resolve_container_endpoint || true)"
            [ -n "$ENDPOINT" ] || ENDPOINT="127.0.0.1:$CONTAINER_PORT"
            printf 'mode: direct\nstate: %s\nendpoint: %s\n' \
                "$([ -s "$STATE/container.endpoint" ] && echo running || echo stopped)" \
                "$ENDPOINT"
            exit 0
        fi
        RECOVER_RC=0
        ensure_jobid || RECOVER_RC=$?
        if [ "$RECOVER_RC" -eq 2 ]; then
            STATUS_STATE=unavailable
        else
            STATUS_STATE="$(mapped_state)"
        fi
        printf 'job_id: %s\njobid: %s\ncluster: %s\nstate: %s\n' \
            "$JOB_ID" "${JOBID:-none}" "${CLUSTER:-none}" "$STATUS_STATE"
        if [ -s "$STATE/ready" ]; then
            printf 'node: %s\n' "$(head -n 1 "$STATE/ready")"
        fi
        STATUS_PORT="$(relay_ready_port 2>/dev/null || true)"
        if [ -z "$STATUS_PORT" ] && [ -s "$STATE/relay.port" ]; then
            STATUS_PORT="$(head -n 1 "$STATE/relay.port" 2>/dev/null || true)"
        fi
        if [ -z "$STATUS_PORT" ] && [ -n "$FORWARD_PORT_OVERRIDE" ]; then
            STATUS_PORT="$FORWARD_PORT_OVERRIDE"
        fi
        [ -n "$STATUS_PORT" ] || STATUS_PORT=none
        printf 'endpoint: 127.0.0.1:%s\n' "$STATUS_PORT"
        exit 0
        ;;
    prepare)
        prepare_allocation
        exit 0
        ;;
    observe)
        observe_job
        exit 0
        ;;
    submit)
        if [ "$HAVE_SLURM" != 1 ]; then
            apply_provision_env
            select_home
            export COMPUTEMCP_HOST_HOME="$HOST_HOME"
            ensure_container
            printf '%s\n' direct > "$STATE/mode"
            printf '%s\n' "$HOST_HOME" > "$STATE/home"
            direct_provision
            exit 0
        fi
        submit_allocation
        exit 0
        ;;
    attach)
        attach_job
        exit 0
        ;;
esac

# --- Interactive shell into the tracked allocation -------------------------
if [ "$ACTION" = shell ]; then
    apply_provision_env
    [ -n "$JOBID" ] || { echo 'No tracked job; run submit first.' >&2; exit 1; }
    NODE=""
    [ -s "$STATE/ready" ] && read -r NODE < "$STATE/ready"
    [ -n "$NODE" ] || { echo 'Tracked job has no ready node.' >&2; exit 1; }
    load_action_home
    SHELL_SRUN_ARGS=()
    [ -z "$CLUSTER" ] || SHELL_SRUN_ARGS+=(--clusters="$CLUSTER")
    exec srun "${SHELL_SRUN_ARGS[@]}" --jobid="$JOBID" --overlap --nodes=1 --ntasks=1 --cpus-per-task=1 \
        --cpu-bind="$CPU_BIND" --nodelist="$NODE" --pty \
        bash "$CONTAINER_SCRIPT" shell
fi

echo "Unhandled action: $ACTION" >&2
exit 2
