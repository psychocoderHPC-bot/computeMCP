#!/usr/bin/env bash
# computeMCP container runtime dispatcher.
#
# Actions: build | configure | update | start | stop | close | shell | fingerprint | endpoint
#
# The runtime is selected by COMPUTEMCP_CONTAINER_RUNTIME (apptainer|docker).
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

ACTION="${1:-start}"

case "$ACTION" in
    build|configure|update|start|stop|close|shell|fingerprint|endpoint) ;;
    *)
        echo "Usage: bash $0 [build|configure|update|start|stop|close|shell|fingerprint|endpoint]" >&2
        exit 2
        ;;
esac

# --- Configuration from the gateway environment ---------------------------
SYSTEM="${COMPUTEMCP_SYSTEM:-computemcp}"
# Compute nodes may run the job step with HOME stripped (``--export=NONE`` or a
# custom export policy), so never reference a bare $HOME under ``set -u``.  The
# normal compute-node case carries an absolute COMPUTEMCP_STORAGE_ROOT from the
# per-job settings file and is used verbatim.  A literal $HOME/~ prefix from the
# login node is expanded only when HOME is present; with neither an absolute
# storage root nor HOME the script fails with a clear message, not an
# unbound-variable crash.
STORAGE_ROOT="${COMPUTEMCP_STORAGE_ROOT:-}"
if [[ "$STORAGE_ROOT" =~ ^\$HOME(/|$) ]]; then
    [ -n "${HOME:-}" ] || {
        echo 'COMPUTEMCP_STORAGE_ROOT starts with $HOME but HOME is unset on this node.' >&2
        exit 2
    }
    STORAGE_ROOT="$HOME${STORAGE_ROOT#\$HOME}"
elif [[ "$STORAGE_ROOT" =~ ^~(/|$) ]]; then
    [ -n "${HOME:-}" ] || {
        echo 'COMPUTEMCP_STORAGE_ROOT starts with ~ but HOME is unset on this node.' >&2
        exit 2
    }
    STORAGE_ROOT="$HOME${STORAGE_ROOT#\~}"
fi
if [ -z "$STORAGE_ROOT" ]; then
    if [ -n "${HOME:-}" ]; then
        STORAGE_ROOT="$HOME/.local/share/computemcp"
    else
        echo 'Neither COMPUTEMCP_STORAGE_ROOT nor HOME is set on this node; provide an absolute COMPUTEMCP_STORAGE_ROOT.' >&2
        exit 2
    fi
fi
SYSTEM_DIR="$STORAGE_ROOT/$SYSTEM"
SANDBOX="${COMPUTEMCP_SANDBOX_DIR:-$SYSTEM_DIR/sandbox}"
HOST_HOME="${COMPUTEMCP_HOST_HOME:-$SYSTEM_DIR/home}"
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
if [ -n "${COMPUTEMCP_CONTAINER_NAME:-}" ]; then
    NAME="$COMPUTEMCP_CONTAINER_NAME"
elif [ -n "$REMOTE_UID" ]; then
    NAME="computemcp-$REMOTE_UID-$SYSTEM"
    [ "$JOB_ID" = default ] || NAME="$NAME-$JOB_ID"
else
    NAME="computemcp-$SYSTEM"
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
ROOT_MODE="${COMPUTEMCP_ROOT_MODE:-fakeroot}"
case "$ROOT_MODE" in
    fakeroot|clean) ;;
    *)
        echo "Invalid COMPUTEMCP_ROOT_MODE: $ROOT_MODE (expected fakeroot or clean)." >&2
        exit 2
        ;;
esac
CLEAN_IMAGE="${COMPUTEMCP_CLEAN_IMAGE:-}"
if [ "$ROOT_MODE" = clean ]; then
    if [ "$RUNTIME" = docker ]; then
        echo 'clean root mode requires Apptainer (an immutable SIF), not Docker.' >&2
        exit 2
    fi
    [ -n "$CLEAN_IMAGE" ] || {
        echo 'COMPUTEMCP_CLEAN_IMAGE is required for clean root mode.' >&2
        exit 2
    }
fi

# Docker-only defaults.  The gateway never needs to know these.
SSH_USER="${COMPUTEMCP_SSH_USER:-ubuntu}"
if ! { [[ "$SSH_USER" =~ ^[a-z_][a-z0-9_-]*$ ]] && [ "$SSH_USER" != root ]; }; then
    echo "Invalid COMPUTEMCP_SSH_USER: $SSH_USER" >&2
    exit 2
fi
DOCKER_IMAGE="${NAME,,}:latest"
DOCKER_RESTART="unless-stopped"

# Legacy/manual fallbacks used only when the gateway DID NOT provide the
# corresponding COMPUTEMCP_* variable.  They never override gateway values.
LEGACY_CPUS="${COMPUTEMCP_CPUS:-1}"
LEGACY_MEMORY="${COMPUTEMCP_MEMORY:-20G}"
# Configured limits of a Docker container: empty is not configured, 0 no limit.
CONTAINER_CPUS="${COMPUTEMCP_CONTAINER_CPUS:-}"
CONTAINER_MEMORY_MIB="${COMPUTEMCP_CONTAINER_MEMORY_MIB:-}"
[[ "$CONTAINER_CPUS" =~ ^[0-9]*$ ]] || { echo "Invalid CPU limit: $CONTAINER_CPUS" >&2; exit 2; }
[[ "$CONTAINER_MEMORY_MIB" =~ ^[0-9]*$ ]] || { echo "Invalid memory limit: $CONTAINER_MEMORY_MIB" >&2; exit 2; }
# Further ``docker create`` flags, one per line, checked by the gateway at load.
CONTAINER_DOCKER_ARGS="${COMPUTEMCP_CONTAINER_DOCKER_ARGS:-}"
DOCKER_EXTRA_ARGS=()
if [ -n "$CONTAINER_DOCKER_ARGS" ]; then
    mapfile -t DOCKER_EXTRA_ARGS <<< "$CONTAINER_DOCKER_ARGS"
fi
# The label records them tab-separated: a label value with line breaks is awkward.
CONTAINER_DOCKER_ARGS_LABEL="${CONTAINER_DOCKER_ARGS//$'\n'/$'\t'}"
# The swap limit among them, which ``docker update`` has to keep.
CONTAINER_MEMORY_SWAP=""
for ARG in "${DOCKER_EXTRA_ARGS[@]+"${DOCKER_EXTRA_ARGS[@]}"}"; do
    case "$ARG" in --memory-swap=*) CONTAINER_MEMORY_SWAP="${ARG#--memory-swap=}" ;; esac
done

if ! { [[ "$SYSTEM" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] && [ "$SYSTEM" != . ] && [ "$SYSTEM" != .. ]; }; then
    echo "Invalid system name: $SYSTEM" >&2
    exit 2
fi
case "$RUNTIME" in
    apptainer|docker) ;;
    "") echo 'COMPUTEMCP_CONTAINER_RUNTIME must be apptainer or docker.' >&2; exit 2 ;;
    *) echo "Unsupported container runtime: $RUNTIME" >&2; exit 2 ;;
esac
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
    if apptainer_fakeroot_works "$BIN"; then
        return 0
    fi
    if apptainer_setuid_starter_present "$BIN"; then
        return 0
    fi
    if apptainer_userns_works; then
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
        build|configure|update|start) check_apptainer_prerequisites ;;
    esac
fi
# ``0`` means "pick a free ephemeral port on this node"; a fixed value must be
# an unprivileged TCP port.  Docker always needs a concrete container port.
if [ "$RUNTIME" = docker ] && [ "$CONTAINER_PORT" = 0 ]; then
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

# Wait until a TCP endpoint serves an SSH banner; used by start.
wait_for_banner() {
    local HOST="$1" PORT="$2"
    python3 - "$HOST" "$PORT" "$SSH_WAIT_SECONDS" <<'PY'
import socket
import sys
import time

host, port, timeout = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
deadline = time.monotonic() + timeout
while time.monotonic() < deadline:
    try:
        with socket.create_connection((host, port), timeout=2) as conn:
            with conn.makefile("rb") as stream:
                for _ in range(20):
                    line = stream.readline(4096)
                    if line.startswith(b"SSH-"):
                        raise SystemExit(0)
                    if not line:
                        break
    except OSError:
        pass
    time.sleep(1)
raise SystemExit("Container SSH server did not become ready on port %d" % port)
PY
}

install_authorized_key() {
    [ -n "${COMPUTEMCP_SSH_PUBLIC_KEY:-}" ] || {
        echo 'COMPUTEMCP_SSH_PUBLIC_KEY is required to install the SSH key.' >&2
        exit 1
    }
    local AUTH="$HOST_HOME/.ssh/authorized_keys" KEY="$COMPUTEMCP_SSH_PUBLIC_KEY"
    mkdir -p "$HOST_HOME"
    chmod 700 "$HOST_HOME"
    install -d -m 700 "$HOST_HOME/.ssh"
    if [ -e "$AUTH" ] && ! cmp -s "$AUTH" <(printf '%s\n' "$KEY"); then
        local BACKUP
        BACKUP="$(mktemp "$HOST_HOME/.ssh/authorized_keys.backup.XXXXXX")"
        cp -- "$AUTH" "$BACKUP"
        chmod 600 "$BACKUP"
        echo "Previous authorized_keys backed up to $BACKUP" >&2
    fi
    printf '%s\n' "$KEY" > "$AUTH"
    chmod 600 "$AUTH"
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

# Canonicalize this node's architecture.  Honors COMPUTEMCP_NODE_ARCH when it
# is a recognized token; otherwise falls back to ``uname -m``.
node_arch() {
    local RAW="${COMPUTEMCP_NODE_ARCH:-}"
    if [ -z "$RAW" ]; then
        RAW="$(uname -m 2>/dev/null || true)"
    fi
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
    local TARGET="$SANDBOX/bin/sh"
    if [ ! -e "$TARGET" ]; then
        TARGET="$SANDBOX/usr/bin/sh"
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
    command -v apptainer >/dev/null
    # IMAGE was normalized above: a bare registry ref was prefixed with
    # docker:// and repeated prefixes were collapsed to one.  What remains
    # here is either a docker:// ref or an unsupported scheme/local path that
    # must be rejected rather than silently rewritten.
    [ -n "$IMAGE" ] || { echo 'COMPUTEMCP_IMAGE is required to build a sandbox.' >&2; exit 1; }
    [ "${IMAGE#docker://}" != "$IMAGE" ] || { echo 'Apptainer IMAGE must use docker://.' >&2; exit 2; }
    if [ -e "$SANDBOX" ]; then
        echo "Sandbox exists; use configure/start, not build." >&2
        exit 1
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

    env -u LD_PRELOAD -u LD_LIBRARY_PATH -u FAKEROOTKEY \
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
    apptainer build --fakeroot --sandbox "$SANDBOX" "$DEF"
    rm -f -- "$DEF"
    trap - EXIT
}

apptainer_configure() {
    command -v apptainer >/dev/null
    [ -d "$SANDBOX" ] || { echo "Missing sandbox; use build first." >&2; exit 1; }
    command -v python3 >/dev/null
    # Edit the actual sandbox files, not Apptainer's runtime /etc/passwd mount.
    # No host account files are changed. Existing Ubuntu UID/GID are retained.
    # The pre-existing ``ubuntu`` account is renamed to the gateway's login
    # account (``COMPUTEMCP_SSH_USER``, default ``ubuntu``) so the same account
    # the gateway dials exists inside the sandbox.  Keeping one account and
    # renaming it (rather than adding a second) avoids a duplicate UID/GID and
    # every downstream reference (home, shell, authorized_keys, startscript)
    # follows the renamed account.  The emitted account line goes to stderr so
    # the helper keeps stdout clean for the gateway's ENDPOINT parse.
    python3 - "$SANDBOX" "$CONTAINER_PORT" "$SSH_USER" >&2 <<'CONFIGURE'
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
if not __import__("re").fullmatch(r"[a-z_][a-z0-9_-]*", user) or user == "root":
    raise SystemExit(f"Invalid container user: {user!r}")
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


for relative in (
    "usr/bin/fakeroot", "usr/sbin/dropbear", "usr/lib/openssh/sftp-server"
):
    if not os.access(root / relative, os.X_OK):
        raise SystemExit(f"Missing executable: {relative}")
if not target("etc/dropbear/dropbear_ed25519_host_key").stat().st_size:
    raise SystemExit("Missing Dropbear host key")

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
                 ".singularity.d/libs", "run", "computemcp-runtime"):
    target(relative).mkdir(parents=True, exist_ok=True)

write(shell.lstrip("/"), '''#!/bin/sh
export HOME=%s USER=%s LOGNAME=%s
export LANG=C.UTF-8 LC_ALL=C.UTF-8
export PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
exec env -u LD_PRELOAD -u FAKEROOTKEY -u FAKEROOTUID -u FAKEROOTGID \\
    -u FAKEROOTEUID -u FAKEROOTEGID FAKEROOTDONTTRYCHOWN=1 \\
    /usr/bin/fakeroot /bin/bash "$@"
''' % (home, user, user), 0o755)
shells = target("etc/shells")
content = shells.read_text() if shells.exists() else ""
if shell not in content.splitlines():
    write("etc/shells", content.rstrip("\n") + "\n" + shell + "\n")
write("etc/apt/apt.conf.d/99-root-mapped", 'APT::Sandbox::User "root";\n')

for relative in ("usr/lib/sftp-server", "usr/libexec/sftp-server"):
    path = root / relative
    # Absolute symlinks point into the container when it is running.
    if not path.exists() and not path.is_symlink():
        path.symlink_to("/usr/lib/openssh/sftp-server")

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
# User namespaces are not required for the fakeroot-command fallback.
exec env -u LD_PRELOAD -u FAKEROOTKEY FAKEROOTDONTTRYCHOWN=1 \\
    /usr/bin/fakeroot /usr/sbin/dropbear -F -E -e -s -j -k \\
    -p 127.0.0.1:$PORT -P "$RUNTIME_DIR/dropbear.pid" \\
    -r /etc/dropbear/dropbear_ed25519_host_key
''' % (home,), 0o755)
print(":".join(account))
CONFIGURE

    install_authorized_key
    echo "Configured sandbox $SSH_USER account and authorized_keys." >&2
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
        if [ -c /dev/kfd ]; then GPU_ARGS+=(--bind /dev/kfd); else echo 'AMD selected but /dev/kfd is absent; skipping it.' >&2; fi
    fi
    if has_vendor amd || has_vendor intel; then
        if [ -d /dev/dri ]; then GPU_ARGS+=(--bind /dev/dri); else echo 'AMD/Intel selected but /dev/dri is absent; skipping it.' >&2; fi
    fi
}

check_port_free() {
    if command -v ss >/dev/null && [ -n "$(ss -H -ltn "sport = :$CONTAINER_PORT")" ]; then
        echo "STOP: port $CONTAINER_PORT is already in use." >&2
        exit 1
    fi
}

instance_exists() {
    apptainer instance list | awk -v NAME="$NAME" '$1 == NAME {FOUND=1} END {exit !FOUND}'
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
    command -v apptainer >/dev/null
    [ -r "$CLEAN_IMAGE" ] || { echo "Clean image missing/unreadable: $CLEAN_IMAGE" >&2; exit 1; }
    record_clean_digest
    install_authorized_key
    echo "Configured clean base $CLEAN_IMAGE; digest recorded." >&2
}

apptainer_start() {
    command -v apptainer >/dev/null
    if [ "$ROOT_MODE" = clean ]; then
        clean_start
        return
    fi
    [ -d "$SANDBOX" ] || { echo "Missing sandbox; use build first." >&2; exit 1; }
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
    if [ "${CUDA_VISIBLE_DEVICES+x}" = x ]; then
        export APPTAINERENV_CUDA_VISIBLE_DEVICES="$CUDA_VISIBLE_DEVICES"
    fi
    # A sandbox built for another architecture cannot start here; fail with an
    # actionable message before Apptainer emits its opaque exec-format error.
    check_sandbox_arch
    local RUNTIME_DIR="$STATE/runtime"
    mkdir -p "$RUNTIME_DIR/run"
    publish_runtime_port "$RUNTIME_DIR"
    local COMMON=(--fakeroot --writable --containall --no-mount "home,cwd,hostfs,bind-paths")
    # Bind /etc/resolv.conf only when the node has one; a missing file makes
    # Apptainer's bind fail and the whole start aborts.
    local RESOLV_BIND=()
    if [ -r /etc/resolv.conf ]; then
        RESOLV_BIND=(--bind /etc/resolv.conf:/etc/resolv.conf:ro)
    fi
    # Start from a directory that exists on this node: an inherited batch CWD
    # may be a path that is absent on the compute node, which makes Apptainer
    # warn and fall back to '/'.  The bind set and instance-start arguments are
    # unchanged; only the invoking cwd is normalized.
    cd /
    apptainer instance start "${COMMON[@]}" \
        --bind "$HOST_HOME:/root" \
        --bind "$HOST_HOME:/home/$SSH_USER" \
        --bind "$RUNTIME_DIR:/computemcp-runtime" \
        --bind "$RUNTIME_DIR/run:/run" \
        ${RESOLV_BIND[@]+"${RESOLV_BIND[@]}"} \
        ${GPU_ARGS[@]+"${GPU_ARGS[@]}"} "$SANDBOX" "$NAME"
    wait_for_banner 127.0.0.1 "$CONTAINER_PORT" || {
        echo 'Apptainer SSH endpoint did not become ready.' >&2
        exit 1
    }
    printf '%s\n' "127.0.0.1:$CONTAINER_PORT" > "$STATE/container.endpoint"
    echo "Container ready on $(hostname -s), port $CONTAINER_PORT." >&2
}

clean_start() {
    command -v apptainer >/dev/null
    [ -r "$CLEAN_IMAGE" ] || { echo "Clean image missing/unreadable: $CLEAN_IMAGE" >&2; exit 1; }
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
    if [ "${CUDA_VISIBLE_DEVICES+x}" = x ]; then
        export APPTAINERENV_CUDA_VISIBLE_DEVICES="$CUDA_VISIBLE_DEVICES"
    fi
    local RUNTIME_DIR="$STATE/runtime"
    mkdir -p "$RUNTIME_DIR/run" "$RUNTIME_DIR/tmp"
    publish_runtime_port "$RUNTIME_DIR"
    # Bind /etc/resolv.conf only when the node has one; a missing file makes
    # Apptainer's bind fail and the whole start aborts.
    local RESOLV_BIND=()
    if [ -r /etc/resolv.conf ]; then
        RESOLV_BIND=(--bind /etc/resolv.conf:/etc/resolv.conf:ro)
    fi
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
        ${RESOLV_BIND[@]+"${RESOLV_BIND[@]}"} \
        ${GPU_ARGS[@]+"${GPU_ARGS[@]}"} "$CLEAN_IMAGE" "$NAME"
    wait_for_banner 127.0.0.1 "$CONTAINER_PORT" || {
        echo 'Apptainer SSH endpoint did not become ready.' >&2
        exit 1
    }
    printf '%s\n' "127.0.0.1:$CONTAINER_PORT" > "$STATE/container.endpoint"
    echo "Clean container ready on $(hostname -s), port $CONTAINER_PORT." >&2
}

apptainer_stop() {
    # Absence is harmless; failure to list or stop must preserve endpoint state.
    local INSTANCES
    INSTANCES="$(apptainer instance list)"
    if awk -v NAME="$NAME" '$1 == NAME {FOUND=1} END {exit !FOUND}' <<< "$INSTANCES"; then
        apptainer instance stop "$NAME"
    fi
    rm -f "$STATE/container.endpoint" "$STATE/container.port"
}

apptainer_shell() {
    exec apptainer exec --pwd "/home/$SSH_USER" "instance://$NAME" \
        "$(printf '/usr/local/bin/computemcp-%s-shell' "$SSH_USER")" -l
}

apptainer_fingerprint() {
    exec apptainer exec --pwd / "instance://$NAME" \
        /usr/bin/dropbearkey -y -f /etc/dropbear/dropbear_ed25519_host_key
}

# ---------------------------------------------------------------------------
# Docker runtime
# ---------------------------------------------------------------------------
DOCKER_CMD=(docker)

docker_entrypoint_content() {
    cat <<'ENTRYPOINT'
#!/usr/bin/env bash
# Runs as real root INSIDE Docker, never on the host.
set -euo pipefail
: "${AGENT_UID:?}" "${AGENT_GID:?}" "${SSH_USER:?}" "${CONTAINER_PORT:?}"
[[ "$AGENT_UID" =~ ^[0-9]+$ && "$AGENT_GID" =~ ^[0-9]+$ ]] && (( AGENT_UID > 0 ))
[[ "$SSH_USER" =~ ^[a-z_][a-z0-9_-]*$ ]] && [ "$SSH_USER" != root ]
[[ "$CONTAINER_PORT" =~ ^[0-9]+$ ]] && (( CONTAINER_PORT >= 1024 && CONTAINER_PORT <= 65535 ))
CONTAINER_HOME="/home/$SSH_USER"

if ! getent group "$AGENT_GID" >/dev/null; then
    GROUP_NAME="$SSH_USER"
    if getent group "$GROUP_NAME" >/dev/null; then GROUP_NAME="computemcp-$AGENT_GID"; fi
    groupadd --gid "$AGENT_GID" "$GROUP_NAME"
fi
if ! id -u "$SSH_USER" >/dev/null 2>&1; then
    EXISTING="$(getent passwd "$AGENT_UID" | cut -d: -f1 || true)"
    if [ -n "$EXISTING" ]; then
        usermod --login "$SSH_USER" "$EXISTING"
    else
        useradd --uid "$AGENT_UID" --gid "$AGENT_GID" --no-create-home \
            --home-dir "$CONTAINER_HOME" --shell /usr/local/bin/computemcp-shell "$SSH_USER"
    fi
fi
[ "$(id -u "$SSH_USER")" = "$AGENT_UID" ] || {
    echo 'Existing container account has a different UID; refusing to change ownership.' >&2; exit 1;
}
usermod --gid "$AGENT_GID" --home "$CONTAINER_HOME" \
    --shell /usr/local/bin/computemcp-shell --password '*' "$SSH_USER"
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
if [ "${1:-}" = --fix-groups ]; then exit 0; fi

test -s "$CONTAINER_HOME/.ssh/authorized_keys"
chmod 700 "$CONTAINER_HOME" "$CONTAINER_HOME/.ssh"
chmod 600 "$CONTAINER_HOME/.ssh/authorized_keys"
# Only change the mount root/key ownership, never recursively change user files.
chown "$AGENT_UID:$AGENT_GID" "$CONTAINER_HOME" "$CONTAINER_HOME/.ssh" \
    "$CONTAINER_HOME/.ssh/authorized_keys"
printf '%s ALL=(ALL) NOPASSWD:ALL\n' "$SSH_USER" > /etc/sudoers.d/computemcp
chmod 440 /etc/sudoers.d/computemcp
visudo -c
mkdir -p /run/sshd
ssh-keygen -A

cat > /etc/ssh/sshd_config_computemcp <<SSHD
Port $CONTAINER_PORT
ListenAddress 0.0.0.0
HostKey /etc/ssh/ssh_host_ed25519_key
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
# Register libraries injected by NVIDIA's Docker runtime for SSH sessions.
ldconfig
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
    [ -n "$IMAGE" ] || { echo 'COMPUTEMCP_IMAGE is required to build a Docker image.' >&2; exit 1; }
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
    && mkdir -p /run/sshd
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

docker_create_container() {
    "${DOCKER_CMD[@]}" image inspect "$DOCKER_IMAGE" >/dev/null 2>&1 || {
        echo 'Missing derived Docker image; run build first.' >&2
        exit 1
    }
    install_authorized_key
    local ARGS AGENT_UID AGENT_GID CPUS
    CPUS="${COMPUTEMCP_CPUS_PER_NODE:-$LEGACY_CPUS}"
    if ! { [[ "$CPUS" =~ ^[0-9]+$ ]] && (( CPUS > 0 )); }; then
        echo "Invalid CPU count: $CPUS" >&2
        exit 2
    fi
    AGENT_UID="$(stat -c %u "$HOST_HOME")"
    AGENT_GID="$(stat -c %g "$HOST_HOME")"
    printf 'Container home will use %s (uid:gid %s:%s)\n' "$HOST_HOME" "$AGENT_UID" "$AGENT_GID" >&2
    ARGS=(--name "$NAME" --restart "$DOCKER_RESTART"
        --label "org.computemcp.owner-uid=$(id -u)" --label "org.computemcp.system=$SYSTEM"
        --label "org.computemcp.docker-args=$CONTAINER_DOCKER_ARGS_LABEL"
        --publish "127.0.0.1::$CONTAINER_PORT"
        --mount "type=bind,src=$HOST_HOME,dst=/home/$SSH_USER"
        --env "AGENT_UID=$AGENT_UID" --env "AGENT_GID=$AGENT_GID"
        --env "SSH_USER=$SSH_USER" --env "CONTAINER_PORT=$CONTAINER_PORT")
    if [ -n "$CONTAINER_MEMORY_MIB" ]; then
        [ "$CONTAINER_MEMORY_MIB" = 0 ] || ARGS+=(--memory "${CONTAINER_MEMORY_MIB}m")
    elif [ -n "${COMPUTEMCP_MEMORY_PER_NODE_MIB:-}" ]; then
        ARGS+=(--memory "${COMPUTEMCP_MEMORY_PER_NODE_MIB}m")
    elif [ -n "$LEGACY_MEMORY" ]; then
        ARGS+=(--memory "$LEGACY_MEMORY")
    fi
    if [ -n "$CONTAINER_CPUS" ]; then
        [ "$CONTAINER_CPUS" = 0 ] || ARGS+=(--cpus "$CONTAINER_CPUS")
    else
        ARGS+=(--cpus "$CPUS")
    fi
    if has_vendor nvidia; then ARGS+=(--gpus all); fi
    local DEVICE GID
    local -A DEVICE_GROUPS=()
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
    # Last, so that the user's --memory-swap replaces Docker's default.
    ARGS+=("${DOCKER_EXTRA_ARGS[@]+"${DOCKER_EXTRA_ARGS[@]}"}")
    "${DOCKER_CMD[@]}" create "${ARGS[@]}" "$DOCKER_IMAGE" >&2
    docker_install_entrypoint
}

docker_endpoint() {
    local MAPPING
    MAPPING="$("${DOCKER_CMD[@]}" container port "$NAME" "$CONTAINER_PORT/tcp")"
    [[ "$MAPPING" =~ ^127\.0\.0\.1:([0-9]+)$ ]] || {
        echo "Unexpected SSH mapping for $NAME: $MAPPING" >&2
        exit 1
    }
    printf '%s\n' "$MAPPING"
}

# Bring an existing container to the configured limits.  ``docker update`` ignores
# 0, so "no limit" becomes the size of the host, and it refuses a memory limit
# above the old swap limit, so both are set: the configured --memory-swap, or
# twice the memory, which is Docker's default at creation.
docker_update_limits() {
    local CPUS="$CONTAINER_CPUS" MEMORY="$CONTAINER_MEMORY_MIB"
    local ARGS=() HAVE HAVE_CPUS HAVE_MEMORY
    [ -n "$CPUS$MEMORY" ] || return 0
    HAVE="$("${DOCKER_CMD[@]}" container inspect --format '{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}' "$NAME")"
    read -r HAVE_CPUS HAVE_MEMORY <<< "$HAVE"
    # A container created without a limit already has none.
    if [ -n "$CPUS" ] && ! { [ "$CPUS" = 0 ] && [ "$HAVE_CPUS" = 0 ]; }; then
        [ "$CPUS" != 0 ] || CPUS="$(getconf _NPROCESSORS_ONLN)"
        [ "$HAVE_CPUS" = "$((CPUS * 1000000000))" ] || ARGS+=(--cpus "$CPUS")
    fi
    if [ -n "$MEMORY" ] && ! { [ "$MEMORY" = 0 ] && [ "$HAVE_MEMORY" = 0 ]; }; then
        [ "$MEMORY" != 0 ] || MEMORY="$(awk '/^MemTotal:/ {print int($2 / 1024)}' /proc/meminfo)"
        [ "$HAVE_MEMORY" = "$((MEMORY * 1048576))" ] ||
            ARGS+=(--memory "${MEMORY}m" --memory-swap "${CONTAINER_MEMORY_SWAP:-$((MEMORY * 2))m}")
    fi
    [ "${#ARGS[@]}" -gt 0 ] || return 0
    # A refused limit must not keep the container from starting.
    "${DOCKER_CMD[@]}" update "${ARGS[@]}" "$NAME" >&2 ||
        echo "Could not change the limits of $NAME; it keeps its old ones." >&2
}

# The docker-args a container was created with; empty for one created before.
docker_created_args() {
    local ARGS
    ARGS="$("${DOCKER_CMD[@]}" container inspect --format '{{index .Config.Labels "org.computemcp.docker-args"}}' "$NAME")"
    [ "$ARGS" = "<no value>" ] || printf '%s' "$ARGS"
}

docker_args_changed() { [ "$(docker_created_args)" != "$CONTAINER_DOCKER_ARGS_LABEL" ]; }

docker_running() {
    [ "$("${DOCKER_CMD[@]}" container inspect --format '{{.State.Running}}' "$NAME")" = true ]
}

# Docker cannot change these flags on a container, so a running one keeps its own.
docker_note_changed_args() {
    if docker_running && docker_args_changed; then
        echo "The docker-args of $NAME changed; they take effect when it is restarted." >&2
    fi
}

docker_ensure_started() {
    local EXISTED=false
    if docker_exists; then
        docker_check_owner
        if ! docker_args_changed; then
            docker_update_limits
            EXISTED=true
        elif docker_running; then
            docker_note_changed_args
            EXISTED=true
        else
            echo "The docker-args of $NAME changed; recreating it. Only its home directory is kept." >&2
            "${DOCKER_CMD[@]}" rm "$NAME" >&2
            docker_create_container
        fi
    else
        docker_create_container
    fi
    if [ "$("${DOCKER_CMD[@]}" container inspect --format '{{.State.Running}}' "$NAME")" != true ]; then
        # An older container gets the current entrypoint, which writes the sshd
        # configuration at every start.
        [ "$EXISTED" = false ] || docker_install_entrypoint
        "${DOCKER_CMD[@]}" start "$NAME" >&2
    fi
    local HOSTENDPOINT HOSTPORT
    HOSTENDPOINT="$(docker_endpoint)"
    HOSTPORT="${HOSTENDPOINT##*:}"
    if ! wait_for_banner "${HOSTENDPOINT%:*}" "$HOSTPORT"; then
        "${DOCKER_CMD[@]}" logs --tail 60 "$NAME" >&2 || true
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
# Dispatch
# ---------------------------------------------------------------------------
case "$RUNTIME" in
    apptainer)
        case "$ACTION" in
            build)
                if [ "$ROOT_MODE" = clean ]; then
                    echo 'clean root mode uses a prepared immutable image; no build.' >&2
                    clean_configure
                else
                    apptainer_build
                    apptainer_configure
                fi
                ;;
            configure)
                if [ "$ROOT_MODE" = clean ]; then
                    clean_configure
                else
                    apptainer_configure
                fi
                ;;
            update)
                if [ "$ROOT_MODE" = clean ]; then
                    clean_configure
                else
                    apptainer_configure
                fi
                ;;
            start)      apptainer_start ;;
            stop|close) apptainer_stop ;;
            shell)      apptainer_shell ;;
            fingerprint) apptainer_fingerprint ;;
            endpoint)
                if [ "$ROOT_MODE" = clean ]; then
                    [ -r "$CLEAN_IMAGE" ] || { echo 'Missing clean image.' >&2; exit 1; }
                else
                    [ -d "$SANDBOX" ] || { echo 'Missing sandbox.' >&2; exit 1; }
                fi
                printf 'ENDPOINT 127.0.0.1:%s\n' "$CONTAINER_PORT"
                ;;
        esac
        ;;
    docker)
        for CMD in "${DOCKER_CMD[0]}" python3; do command -v "$CMD" >/dev/null; done
        "${DOCKER_CMD[@]}" info >/dev/null
        case "$ACTION" in
            build)
                docker_exists && { docker_check_owner; echo "STOP: $NAME already exists; use update." >&2; exit 1; }
                docker_build_image
                docker_create_container
                echo "Created $NAME. Run start to launch it." >&2
                ;;
            configure)
                if docker_exists; then docker_check_owner; docker_note_changed_args; fi
                install_authorized_key
                echo "Configured SSH public key in $HOST_HOME." >&2
                ;;
            update)
                docker_exists || { echo 'No container to update; use build first.' >&2; exit 1; }
                docker_check_owner
                docker_install_entrypoint
                if [ "$("${DOCKER_CMD[@]}" container inspect --format '{{.State.Running}}' "$NAME")" = true ]; then
                    "${DOCKER_CMD[@]}" exec --user root "$NAME" \
                        /usr/local/bin/computemcp-entrypoint --fix-groups >&2
                fi
                ;;
            start)      docker_ensure_started ;;
            stop|close) docker_exists && { docker_check_owner; "${DOCKER_CMD[@]}" stop "$NAME" >&2; }; rm -f "$STATE/container.endpoint" "$STATE/container.port" ;;
            shell)      docker_ensure_started; exec "${DOCKER_CMD[@]}" exec -it --user "$SSH_USER" --workdir "/home/$SSH_USER" "$NAME" /usr/local/bin/computemcp-shell -l ;;
            fingerprint) docker_ensure_started; exec "${DOCKER_CMD[@]}" exec "$NAME" ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub ;;
            endpoint)
                docker_exists && docker_check_owner
                printf 'ENDPOINT %s\n' "$(docker_endpoint)"
                ;;
        esac
        ;;
esac
