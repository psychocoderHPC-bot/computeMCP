#!/usr/bin/env bash
# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
#
# Best-effort teardown of the live CI stack: stop the gateway, Slurm, munge,
# route sshd, containers/instances and remove /tmp/cmcp-live-* state.

set -uo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/ci/live_stack/common.sh
source "${SCRIPT_DIR}/common.sh"
# common.sh enables errexit; cleanup is best-effort teardown and must continue
# through individual failures.
set +e

if [ -f "$LIVE_ENV_FILE" ]; then
    # shellcheck disable=SC1090
    source "$LIVE_ENV_FILE" || true
fi

ROUTE_USER="${COMPUTEMCP_LIVE_ROUTE_USER:-runner}"
if ! getent passwd "$ROUTE_USER" >/dev/null 2>&1; then
    ROUTE_USER="$(id -un)"
fi
# provision.sh sets a random discarded password hash on the ephemeral route
# account so sshd allows pubkey auth with UsePAM off; no restore is needed here.

log "stopping computeMCP gateway"
stop_pidfile "${LIVE_GATEWAY}/gateway.pid"
pkill -f "${LIVE_GATEWAY}/config.toml" 2>/dev/null || true

if [ -f "$SLURM_CONF" ]; then
    log "cancelling Slurm jobs and stopping Slurm daemons"
    sudo -u "$ROUTE_USER" -H env SLURM_CONF="$SLURM_CONF" \
        scancel --user="$ROUTE_USER" 2>/dev/null || true
    sleep 1
fi
stop_pidfile_sudo "${LIVE_SLURM}/slurmctld/slurmctld.pid"
stop_pidfile_sudo "${LIVE_SLURM}/slurmd/slurmd.pid"
stop_pidfile_sudo "${LIVE_SLURM}/slurmdbd/slurmdbd.pid"
stop_pidfile_sudo "${MARIADB_PID}"
stop_pidfile_sudo "${LIVE_SLURM}/munge/munged.pid"
sudo pkill -f "slurmctld -f ${SLURM_CONF}" 2>/dev/null || true
sudo pkill -f "slurmd -f ${SLURM_CONF}" 2>/dev/null || true
sudo pkill -f "/usr/sbin/slurmdbd" 2>/dev/null || true
sudo pkill -f "mariadbd.*--datadir=${MARIADB_DIR}" 2>/dev/null || true
sudo pkill -f "munged.*${LIVE_SLURM}/munge/munge.key" 2>/dev/null || true

log "stopping route sshd"
stop_pidfile_sudo "${LIVE_SSH}/sshd.pid"
sudo pkill -f "sshd.*${LIVE_SSH}/sshd_config" 2>/dev/null || true

log "stopping container runtime objects"
if command -v docker >/dev/null 2>&1; then
    for cid in $(sudo docker ps -aq --filter "label=org.computemcp.system=live" 2>/dev/null || true); do
        sudo docker rm -f "$cid" >/dev/null 2>&1 || true
    done
    for cid in $(sudo docker ps -aq 2>/dev/null | head -n 50 || true); do
        name="$(sudo docker inspect --format '{{.Name}}' "$cid" 2>/dev/null || true)"
        case "$name" in
            */computemcp-*) sudo docker rm -f "$cid" >/dev/null 2>&1 || true ;;
        esac
    done
    for image in $(sudo docker images --format '{{.Repository}}:{{.Tag}}' 2>/dev/null | grep -E '^computemcp-' || true); do
        sudo docker rmi -f "$image" >/dev/null 2>&1 || true
    done
fi
if [ "${COMPUTEMCP_LIVE_RUNTIME:-}" = podman ]; then
    for cid in $(as_route_user "$ROUTE_USER" podman ps -aq --filter "name=^computemcp-"); do
        as_route_user "$ROUTE_USER" podman rm -f "$cid" >/dev/null 2>&1 || true
    done
    for image in $(as_route_user "$ROUTE_USER" podman images --format '{{.Repository}}:{{.Tag}}' | grep -E '^localhost/computemcp-'); do
        as_route_user "$ROUTE_USER" podman rmi -f "$image" >/dev/null 2>&1 || true
    done
fi
if command -v apptainer >/dev/null 2>&1; then
    for instance in $(sudo -u "$ROUTE_USER" -H apptainer instance list 2>/dev/null \
        | awk 'NR > 1 && $1 ~ /^computemcp-/ {print $1}'); do
        sudo -u "$ROUTE_USER" -H apptainer instance stop "$instance" >/dev/null 2>&1 || true
    done
fi
# Stop any leftover relay/helper processes started by the route user.
pkill -u "$ROUTE_USER" -f "${LIVE_STORAGE}/live/state/jobs" 2>/dev/null || true
pkill -u "$ROUTE_USER" -f "${LIVE_BUNDLE}" 2>/dev/null || true

# Resolve the recorded data fixture root before removing LIVE_ROOT so cleanup
# still works when provisioning failed before state.env was rendered.
DATA_ROOT="${COMPUTEMCP_LIVE_DATA_ROOT:-}"
if [ -z "$DATA_ROOT" ] && [ -r "${LIVE_ROOT}/data-root.txt" ]; then
    DATA_ROOT="$(head -n 1 "${LIVE_ROOT}/data-root.txt" 2>/dev/null | tr -d '[:space:]')"
fi

log "removing /tmp/cmcp-live-* state"
sudo rm -rf \
    "$LIVE_ROOT" \
    "$LIVE_LOGS" \
    "$LIVE_SSH" \
    "$LIVE_SLURM" \
    "$LIVE_STORAGE" \
    "$LIVE_HOMES" \
    "$LIVE_HOST_HOME" \
    "$LIVE_BUNDLE" \
    "$LIVE_DIRECT_STORAGE" \
    "$LIVE_DIRECT_HOMES" \
    "$LIVE_DIRECT_BUNDLE" \
    "$LIVE_DIRECT_BIN" \
    "$LIVE_GATEWAY" \
    "$LIVE_DEBS"

# Remove only the validated CI-owned data fixture root recorded by
# provision.sh in state.env/state.  Never glob or accept an arbitrary path here.
if [ -n "$DATA_ROOT" ]; then
    if [[ "$DATA_ROOT" =~ ^/cmcp-live-data-[A-Za-z0-9][A-Za-z0-9._-]*$ ]]; then
        log "removing data fixture root ${DATA_ROOT}"
        sudo rm -rf -- "$DATA_ROOT"
    else
        log "WARNING: refusing to remove invalid data fixture root: ${DATA_ROOT}"
    fi
fi
sudo rm -f /run/munge/munge.socket.2 2>/dev/null || true
if [ -n "${LIVE_MPI_PREFIX:-}" ] && [ "$LIVE_MPI_PREFIX" = "/opt/cmcp-live-openmpi" ]; then
    sudo rm -rf -- "$LIVE_MPI_PREFIX" 2>/dev/null || true
fi

log "cleanup complete"
