#!/usr/bin/env bash
# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
#
# Stop and relaunch the provisioned computeMCP gateway with the same config,
# state directory, launch command and PID file recorded by provision.sh.  Used
# by the live restart test; safe to call repeatedly and leaves the pidfile in
# the same location cleanup.sh stops.

set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/ci/live_stack/common.sh
source "${SCRIPT_DIR}/common.sh"

if [ ! -f "$LIVE_ENV_FILE" ]; then
    die "live stack is not provisioned (missing ${LIVE_ENV_FILE})"
fi
set -a
# shellcheck disable=SC1090
source "$LIVE_ENV_FILE"
set +a

COMMAND="${COMPUTEMCP_LIVE_GATEWAY_CMD_FILE:-${LIVE_GATEWAY}/gateway.cmd}"
PID_FILE="${COMPUTEMCP_LIVE_GATEWAY_PID_FILE:-${LIVE_GATEWAY}/gateway.pid}"
CONFIG_FILE="${COMPUTEMCP_LIVE_CONFIG_FILE:-${LIVE_GATEWAY}/config.toml}"
LOG_FILE="${COMPUTEMCP_LIVE_GATEWAY_LOG:-${LIVE_LOGS}/gateway.log}"
GATEWAY_URL="${COMPUTEMCP_LIVE_GATEWAY:?missing COMPUTEMCP_LIVE_GATEWAY}"

[ -x "$COMMAND" ] || die "gateway launch command missing: ${COMMAND}"
[ -f "$CONFIG_FILE" ] || die "gateway config missing: ${CONFIG_FILE}"
mkdir -p "$(dirname "$PID_FILE")" "$(dirname "$LOG_FILE")"

log "stopping computeMCP gateway for restart"
if [ -s "$PID_FILE" ]; then
    stop_pidfile "$PID_FILE"
fi
pkill -f -- "${CONFIG_FILE}" 2>/dev/null || true
deadline=$((SECONDS + 20))
while pgrep -f -- "${CONFIG_FILE}" >/dev/null 2>&1; do
    if [ "$SECONDS" -ge "$deadline" ]; then
        pkill -KILL -f -- "${CONFIG_FILE}" 2>/dev/null || true
        break
    fi
    sleep 0.2
done
rm -f "$PID_FILE"

log "relaunching computeMCP gateway from ${COMMAND}"
(
    cd "$LIVE_ROOT"
    exec nohup "$COMMAND"
) >> "$LOG_FILE" 2>&1 < /dev/null &
pid=$!
printf '%s\n' "$pid" > "$PID_FILE"

health_ok=0
for _ in $(seq 1 150); do
    if curl -fsS --max-time 2 "${GATEWAY_URL}/v1/health" >/dev/null 2>&1; then
        health_ok=1
        break
    fi
    if ! kill -0 "$pid" 2>/dev/null; then
        break
    fi
    sleep 0.2
done
if [ "$health_ok" -ne 1 ]; then
    tail -n 80 "$LOG_FILE" >&2 2>/dev/null || true
    die "computeMCP gateway did not become healthy after restart"
fi
if [ -n "${COMPUTEMCP_LIVE_TOKEN_LIVE:-}" ]; then
    curl -fsS --max-time 5 \
        -H "Authorization: Bearer ${COMPUTEMCP_LIVE_TOKEN_LIVE}" \
        "${GATEWAY_URL}/v1/targets" >/dev/null \
        || die "gateway target list failed after restart"
fi
log "computeMCP gateway healthy after restart (pid ${pid})"
