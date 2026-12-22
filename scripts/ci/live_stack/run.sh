#!/usr/bin/env bash
# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
#
# Run the live workflow and MCP surface tests against the provisioned stack and
# collect diagnostics into /tmp/cmcp-live-logs for artifact upload.

set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/ci/live_stack/common.sh
source "${SCRIPT_DIR}/common.sh"

RUNTIME="${1:-${COMPUTEMCP_LIVE_RUNTIME:-}}"
HOST_KEY_MODE="${2:-${COMPUTEMCP_LIVE_HOST_KEY_MODE:-}}"
case "$RUNTIME" in
    docker|apptainer) ;;
    *) die "usage: run.sh <docker|apptainer> <off|secured> (got '${RUNTIME:-}')" ;;
esac
case "$HOST_KEY_MODE" in
    off|secured) ;;
    *) die "usage: run.sh <docker|apptainer> <off|secured> (got host-key mode '${HOST_KEY_MODE:-}')" ;;
esac

[ -f "$LIVE_ENV_FILE" ] || die "live stack is not provisioned (missing ${LIVE_ENV_FILE})"
set -a
# shellcheck disable=SC1090
source "$LIVE_ENV_FILE"
set +a
[ "${COMPUTEMCP_LIVE_RUNTIME:-}" = "$RUNTIME" ] \
    || die "provisioned runtime '${COMPUTEMCP_LIVE_RUNTIME:-}' does not match requested '${RUNTIME}'"
[ "${COMPUTEMCP_LIVE_HOST_KEY_MODE:-}" = "$HOST_KEY_MODE" ] \
    || die "provisioned host-key mode '${COMPUTEMCP_LIVE_HOST_KEY_MODE:-}' does not match requested '${HOST_KEY_MODE}'"

copy_matching_job_logs() {
    local label="$1"
    local root="$2"
    local depth="${3:-8}"
    local dest="${log_dir}/state/job-logs/${label}"
    [ -d "$root" ] || return 0
    mkdir -p "$dest" 2>/dev/null || true
    while IFS= read -r -d '' file; do
        local rel="${file#"$root"/}"
        local target="${dest}/${rel}"
        mkdir -p "$(dirname "$target")" 2>/dev/null || true
        sudo cp -f "$file" "$target" 2>/dev/null \
            || cp -f "$file" "$target" 2>/dev/null \
            || true
    done < <(
        sudo find "$root" -maxdepth "$depth" -type f \
            \( -name 'slurm-*' -o -name 'slurm-*.out' \
               -o -name 'slurm-*.err' -o -name 'slurm-*.log' \) \
            -print0 2>/dev/null || true
    )
}

collect_diagnostics() {
    local route_user="${COMPUTEMCP_LIVE_ROUTE_USER:-runner}"
    local log_dir="$LIVE_LOGS"
    mkdir -p "${log_dir}/state" "${log_dir}/containers" "${log_dir}/pytest-artifacts" || true

    curl -fsS --max-time 5 "${COMPUTEMCP_LIVE_GATEWAY}/v1/health" \
        > "${log_dir}/gateway-health.json" 2>&1 || true

    if [ -d "$LIVE_STATE" ]; then
        cp -a "$LIVE_STATE/." "${log_dir}/state/gateway-state" 2>/dev/null || true
    fi
    if [ -d "${COMPUTEMCP_LIVE_STORAGE}/live/state" ]; then
        mkdir -p "${log_dir}/state/target-state"
        cp -a "${COMPUTEMCP_LIVE_STORAGE}/live/state/." \
            "${log_dir}/state/target-state" 2>/dev/null || true
    fi
    if [ -d "${COMPUTEMCP_LIVE_DIRECT_STORAGE}/direct/state" ]; then
        mkdir -p "${log_dir}/state/direct-target-state"
        cp -a "${COMPUTEMCP_LIVE_DIRECT_STORAGE}/direct/state/." \
            "${log_dir}/state/direct-target-state" 2>/dev/null || true
    fi
    # Capture Slurm job stdout/stderr wherever they landed (bundle cwd,
    # target state/storage, gateway state, route home) before cleanup removes
    # them; preserve relative paths to keep per-job files distinguishable.
    mkdir -p "${log_dir}/state/job-logs" || true
    copy_matching_job_logs bundle "$LIVE_BUNDLE" 4
    copy_matching_job_logs storage "${COMPUTEMCP_LIVE_STORAGE:-/nonexistent}" 8
    copy_matching_job_logs gateway-state "$LIVE_STATE" 8
    route_home="$(getent passwd "$route_user" | cut -d: -f6 || true)"
    if [ -n "$route_home" ]; then
        copy_matching_job_logs route-home "$route_home" 2
    fi
    if [ -f "$SLURM_CONF" ]; then
        cp -f "$SLURM_CONF" "${log_dir}/state/slurm.conf" 2>/dev/null || true
        {
            as_route_user "$route_user" env SLURM_CONF="$SLURM_CONF" sinfo -a || true
            as_route_user "$route_user" env SLURM_CONF="$SLURM_CONF" squeue -a || true
            as_route_user "$route_user" env SLURM_CONF="$SLURM_CONF" scontrol show node || true
            as_route_user "$route_user" env SLURM_CONF="$SLURM_CONF" scontrol show jobs || true
            for jobid in $(as_route_user "$route_user" env SLURM_CONF="$SLURM_CONF" \
                squeue -a -h -o '%i' 2>/dev/null || true); do
                echo "=== scontrol show job ${jobid} ==="
                as_route_user "$route_user" env SLURM_CONF="$SLURM_CONF" \
                    scontrol show job "$jobid" || true
            done
        } > "${log_dir}/state/slurm-state.txt" 2>&1 || true
        {
            echo "=== sacctmgr list cluster ==="
            as_route_user "$route_user" env SLURM_CONF="$SLURM_CONF" \
                sacctmgr -n list cluster || true
            echo "=== sacctmgr list association ==="
            as_route_user "$route_user" env SLURM_CONF="$SLURM_CONF" \
                sacctmgr -n list association format=Cluster,Account,User,DefaultAccount,DefaultQOS || true
            echo "=== sacct ==="
            as_route_user "$route_user" env SLURM_CONF="$SLURM_CONF" \
                sacct -a -X -P -n \
                --starttime="$(date -u -d '1 day ago' +%Y-%m-%dT%H:%M:%S)" \
                --format=JobID,JobName,State,User,Partition,Elapsed,ExitCode,Cluster || true
        } > "${log_dir}/state/slurm-accounting.txt" 2>&1 || true
    fi

    if [ "$RUNTIME" = "docker" ]; then
        {
            echo "=== docker version ==="
            sudo docker version || true
            echo "=== docker images ==="
            sudo docker images || true
            echo "=== docker ps -a ==="
            sudo docker ps -a || true
        } > "${log_dir}/containers/docker-overview.txt" 2>&1 || true
        while IFS= read -r name; do
            [ -n "$name" ] || continue
            safe_name="$(printf '%s' "$name" | tr -c 'A-Za-z0-9_.-' '_')"
            sudo docker inspect "$name" > "${log_dir}/containers/${safe_name}.inspect.json" 2>&1 || true
            sudo docker logs "$name" > "${log_dir}/containers/${safe_name}.log" 2>&1 || true
        done < <(sudo docker ps -a --format '{{.Names}}' 2>/dev/null || true)
    else
        {
            echo "=== apptainer version ==="
            as_route_user "$route_user" apptainer --version || true
            echo "=== apptainer instances ==="
            as_route_user "$route_user" apptainer instance list || true
        } > "${log_dir}/containers/apptainer-overview.txt" 2>&1 || true
        find "${COMPUTEMCP_LIVE_STORAGE:-/nonexistent}" -maxdepth 6 -name '*.log' \
            -exec sh -c 'for f do cp -f "$f" "$1/containers/$(basename "$(dirname "$f")")-$(basename "$f")" 2>/dev/null || true; done' _ "$log_dir" {} + \
            2>/dev/null || true
    fi

    mkdir -p "${log_dir}/pytest-artifacts"
    find "${log_dir}/pytest-artifacts" -maxdepth 2 -type f -exec chmod a+r {} + 2>/dev/null || true
    find "$log_dir" -type f -exec chmod a+r {} + 2>/dev/null || true
    sudo find "$log_dir" -type d -exec chmod a+rx {} + 2>/dev/null || true
    sudo find "$log_dir" -type f -exec chmod a+r {} + 2>/dev/null || true
}

log "verifying provisioned stack (${RUNTIME}, host-key-mode ${HOST_KEY_MODE})"
require_cmd curl
curl -fsS --max-time 5 "${COMPUTEMCP_LIVE_GATEWAY}/v1/health" >/dev/null \
    || die "gateway health check failed"

slurm_line="$(as_route_user "${COMPUTEMCP_LIVE_ROUTE_USER:-runner}" \
    env SLURM_CONF="$SLURM_CONF" sinfo -h -N -o '%T %c %m' 2>/dev/null | head -n 1 || true)"
case "$slurm_line" in
    idle*" 2 "*|alloc*" 2 "*) ;;
    *) die "unexpected Slurm node state: '${slurm_line}'" ;;
esac

PYTHON_BIN="${PYTHON_BIN:-$(command -v python || true)}"
if [ -z "$PYTHON_BIN" ]; then
    PYTHON_BIN="$(command -v python3)"
fi
[ -n "$PYTHON_BIN" ] || die "no python interpreter found"

delete_live_log_artifacts() {
    local root="$LIVE_LOGS"
    [ -d "$root" ] || return 0
    sudo find "$root" -type f -delete 2>/dev/null \
        || find "$root" -type f -delete 2>/dev/null \
        || true
}

redact_live_tokens() {
    local root="$LIVE_LOGS"
    [ -d "$root" ] || return 0
    # sshd/MariaDB/Munge and copied state files may be owned by daemon users
    # (or root) with mode 0600/0400; make the log tree readable before scanning
    # and rewrites. The route-owned log directory still permits atomic replace.
    sudo find "$root" -type d -exec chmod a+rx {} + 2>/dev/null || true
    sudo find "$root" -type f -exec chmod a+r {} + 2>/dev/null || true
    if ! "$PYTHON_BIN" "${SCRIPT_DIR}/redact_tokens.py" "$root"; then
        log "ERROR: token redaction failed; deleting log artifacts to prevent secret leakage"
        delete_live_log_artifacts
        return 1
    fi
}

RAW_PYTEST_DIR=""
cleanup_raw_pytest() {
    if [ -n "${RAW_PYTEST_DIR:-}" ] && [ -d "$RAW_PYTEST_DIR" ]; then
        rm -rf -- "$RAW_PYTEST_DIR"
    fi
    RAW_PYTEST_DIR=""
}
trap cleanup_raw_pytest EXIT
trap 'cleanup_raw_pytest; exit 130' INT
trap 'cleanup_raw_pytest; exit 143' TERM

export COMPUTEMCP_LIVE_CI=1
export COMPUTEMCP_LIVE_RUNTIME="$RUNTIME"
export COMPUTEMCP_LIVE_HOST_KEY_MODE="$HOST_KEY_MODE"
mkdir -p "${LIVE_LOGS}/pytest-artifacts"
export COMPUTEMCP_LIVE_PYTEST_ARTIFACTS="${LIVE_LOGS}/pytest-artifacts"

RAW_PYTEST_DIR="$(mktemp -d "${LIVE_ROOT}/pytest-raw.XXXXXX")"
chmod 700 "$RAW_PYTEST_DIR"
RAW_PYTEST_LOG="$(mktemp "${RAW_PYTEST_DIR}/pytest-raw.XXXXXX")"
chmod 600 "$RAW_PYTEST_LOG"

set +e
"$PYTHON_BIN" -m pytest -q tests_live -m live \
    --junitxml="${LIVE_LOGS}/pytest.xml" \
    -o junit_family=xunit2 \
    --basetemp="${LIVE_LOGS}/pytest-artifacts/tmp" \
    --durations=25 > "$RAW_PYTEST_LOG" 2>&1
rc=$?
set -e

if ! "$PYTHON_BIN" "${SCRIPT_DIR}/redact_tokens.py" "$RAW_PYTEST_DIR"; then
    log "ERROR: pytest output redaction failed; suppressing raw output and deleting log artifacts"
    cleanup_raw_pytest
    rm -f "${LIVE_LOGS}/pytest.log" "${LIVE_LOGS}/pytest.xml"
    delete_live_log_artifacts
    if [ "$rc" -eq 0 ]; then
        rc=1
    fi
    exit "$rc"
fi
mv -f -- "$RAW_PYTEST_LOG" "${LIVE_LOGS}/pytest.log"
cleanup_raw_pytest
log "pytest exit code: ${rc}"
cat "${LIVE_LOGS}/pytest.log"
if ! redact_live_tokens; then
    if [ "$rc" -eq 0 ]; then
        rc=1
    fi
fi
collect_diagnostics || true
if ! redact_live_tokens; then
    if [ "$rc" -eq 0 ]; then
        rc=1
    fi
fi
exit "$rc"
