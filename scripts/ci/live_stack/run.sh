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
# shellcheck source=scripts/ci/live_stack/pytest_capture.sh
source "${SCRIPT_DIR}/pytest_capture.sh"

RUNTIME="${1:-${COMPUTEMCP_LIVE_RUNTIME:-}}"
HOST_KEY_MODE="${2:-${COMPUTEMCP_LIVE_HOST_KEY_MODE:-}}"
case "$RUNTIME" in
    docker|podman|apptainer) ;;
    *) die "usage: run.sh <docker|podman|apptainer> <off|secured> (got '${RUNTIME:-}')" ;;
esac
case "$HOST_KEY_MODE" in
    off|secured) ;;
    *) die "usage: run.sh <docker|podman|apptainer> <off|secured> (got host-key mode '${HOST_KEY_MODE:-}')" ;;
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

copy_data_activation_artifacts() {
    local label="$1"
    local root="$2"
    local dest="${log_dir}/state/data-artifacts/${label}"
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
        sudo find "$root" -maxdepth 10 -type f \
            \( -name 'data-plan.json' \
               -o -name 'data-activation-request.json' \
               -o -name 'data-activation-decision.json' \) \
            -print0 2>/dev/null || true
    )
}

collect_diagnostics() {
    local route_user="${COMPUTEMCP_LIVE_ROUTE_USER:-runner}"
    local log_dir="$LIVE_LOGS"
    mkdir -p "${log_dir}/state" "${log_dir}/containers" "${log_dir}/pytest-artifacts" || true

    curl -fsS --max-time 5 "${COMPUTEMCP_LIVE_GATEWAY}/v1/health" \
        > "${log_dir}/gateway-health.json" 2>&1 || true

    local gateway_state="${COMPUTEMCP_LIVE_GATEWAY_STATE:-$LIVE_STATE}"
    if [ -d "$gateway_state" ]; then
        cp -a "$gateway_state/." "${log_dir}/state/gateway-state" 2>/dev/null || true
    fi
    if [ -d "${gateway_state}/data" ]; then
        mkdir -p "${log_dir}/state/data-store"
        cp -a "${gateway_state}/data/." "${log_dir}/state/data-store/" \
            2>/dev/null || true
    fi
    if [ -d "${COMPUTEMCP_LIVE_STORAGE}/live/state" ]; then
        mkdir -p "${log_dir}/state/target-state"
        cp -a "${COMPUTEMCP_LIVE_STORAGE}/live/state/." \
            "${log_dir}/state/target-state" 2>/dev/null || true
    fi
    if [ -d "${COMPUTEMCP_LIVE_STORAGE}/live_direct/state" ]; then
        mkdir -p "${log_dir}/state/live-direct-target-state"
        cp -a "${COMPUTEMCP_LIVE_STORAGE}/live_direct/state/." \
            "${log_dir}/state/live-direct-target-state" 2>/dev/null || true
    fi
    if [ -d "${COMPUTEMCP_LIVE_DIRECT_STORAGE}/direct/state" ]; then
        mkdir -p "${log_dir}/state/direct-target-state"
        cp -a "${COMPUTEMCP_LIVE_DIRECT_STORAGE}/direct/state/." \
            "${log_dir}/state/direct-target-state" 2>/dev/null || true
    fi
    copy_data_activation_artifacts gateway "$gateway_state"
    copy_data_activation_artifacts storage "${COMPUTEMCP_LIVE_STORAGE:-/nonexistent}"
    copy_data_activation_artifacts direct-storage "${COMPUTEMCP_LIVE_DIRECT_STORAGE:-/nonexistent}"
    # Fixture metadata only (paths, modes, sizes and symlink targets); never
    # copy dataset file contents into uploaded diagnostics.
    if [ -n "${COMPUTEMCP_LIVE_DATA_ROOT:-}" ] && [ -d "${COMPUTEMCP_LIVE_DATA_ROOT}" ]; then
        {
            printf 'data_root=%s\n' "${COMPUTEMCP_LIVE_DATA_ROOT}"
            sudo find "${COMPUTEMCP_LIVE_DATA_ROOT}" -maxdepth 4 \
                -printf '%M %u %g %s %p -> %l\n' 2>/dev/null || true
        } > "${log_dir}/state/data-fixtures.txt" 2>&1 || true
    fi
    # Capture Slurm job stdout/stderr wherever they landed (bundle cwd,
    # target state/storage, gateway state, route home) before cleanup removes
    # them; preserve relative paths to keep per-job files distinguishable.
    mkdir -p "${log_dir}/state/job-logs" || true
    copy_matching_job_logs bundle "$LIVE_BUNDLE" 4
    copy_matching_job_logs storage "${COMPUTEMCP_LIVE_STORAGE:-/nonexistent}" 8
    copy_matching_job_logs gateway-state "$gateway_state" 8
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

    if [ "$RUNTIME" != "apptainer" ]; then
        local container_cli=(sudo docker)
        [ "$RUNTIME" = "docker" ] || container_cli=(as_route_user "$route_user" podman)
        {
            echo "=== ${RUNTIME} version ==="
            "${container_cli[@]}" version || true
            echo "=== ${RUNTIME} images ==="
            "${container_cli[@]}" images || true
            echo "=== ${RUNTIME} ps -a ==="
            "${container_cli[@]}" ps -a || true
        } > "${log_dir}/containers/${RUNTIME}-overview.txt" 2>&1 || true
        while IFS= read -r name; do
            [ -n "$name" ] || continue
            safe_name="$(printf '%s' "$name" | tr -c 'A-Za-z0-9_.-' '_')"
            "${container_cli[@]}" inspect "$name" > "${log_dir}/containers/${safe_name}.inspect.json" 2>&1 || true
            "${container_cli[@]}" logs "$name" > "${log_dir}/containers/${safe_name}.log" 2>&1 || true
        done < <("${container_cli[@]}" ps -a --format '{{.Names}}' 2>/dev/null || true)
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

export COMPUTEMCP_LIVE_CI=1
export COMPUTEMCP_LIVE_RUNTIME="$RUNTIME"
export COMPUTEMCP_LIVE_HOST_KEY_MODE="$HOST_KEY_MODE"
mkdir -p "${LIVE_LOGS}"

set +e
run_pytest_capture
rc=$?
set -e

if [ "${PYTEST_CAPTURE_FAILED:-0}" = 1 ]; then
    exit "$rc"
fi

log "pytest exit code: ${rc}"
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
