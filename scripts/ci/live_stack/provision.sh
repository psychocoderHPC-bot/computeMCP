#!/usr/bin/env bash
# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
#
# Provision the GitHub-hosted live computeMCP stack:
#   localhost route sshd, real single-node CPU-only Slurm (CPUs=2),
#   real Docker or Apptainer runtime, runtime-only config v2 and gateway.
#
# Usage: provision.sh [docker|apptainer]

set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/ci/live_stack/common.sh
source "${SCRIPT_DIR}/common.sh"

RUNTIME="${1:-${COMPUTEMCP_LIVE_RUNTIME:-}}"
case "$RUNTIME" in
    docker|apptainer) ;;
    *) die "usage: provision.sh <docker|apptainer> (got '${RUNTIME:-}')" ;;
esac

log "provisioning live stack with runtime=${RUNTIME}"

[ "$(id -u)" -ne 0 ] || die "provision.sh must run as the non-root CI user (it uses sudo)"
sudo -n true || die "passwordless sudo is required"

if getent passwd runner >/dev/null 2>&1 && [ "$(id -u runner)" -ne 0 ]; then
    ROUTE_USER="runner"
elif [ "$(id -u)" -ne 0 ]; then
    ROUTE_USER="$(id -un)"
else
    die "no usable non-root route user (runner not found)"
fi
ROUTE_HOME="$(getent passwd "$ROUTE_USER" | cut -d: -f6)"
[ -n "$ROUTE_HOME" ] && [ -d "$ROUTE_HOME" ] || die "route user ${ROUTE_USER} has no home directory"
log "route user: ${ROUTE_USER} (${ROUTE_HOME})"

install -d -m 0777 "$LIVE_LOGS"
install -d -m 0755 "$LIVE_ROOT"
exec > >(tee -a "${LIVE_LOGS}/provision.log") 2>&1

log "installing base packages"
sudo apt-get update -qq
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    openssl \
    openssh-server \
    openssh-client \
    procps \
    munge \
    slurm-wlm \
    python3

for svc in slurmctld slurmd slurmrestd munge; do
    sudo systemctl stop "$svc" >/dev/null 2>&1 || true
    sudo systemctl disable "$svc" >/dev/null 2>&1 || true
done

[ -x /usr/sbin/sshd ] || die "/usr/sbin/sshd is missing"
[ -x /usr/lib/openssh/sftp-server ] || [ -x /usr/libexec/openssh/sftp-server ] || die "OpenSSH sftp-server is missing"
for tool in sbatch srun squeue sinfo scancel scontrol sacct; do
    require_cmd "$tool"
done
require_cmd munge
[ -x /usr/sbin/munged ] || die "/usr/sbin/munged is missing"
[ -x /usr/sbin/slurmctld ] || die "/usr/sbin/slurmctld is missing"
[ -x /usr/sbin/slurmd ] || die "/usr/sbin/slurmd is missing"

for account in munge slurm; do
    if ! getent passwd "$account" >/dev/null 2>&1; then
        die "package installation did not create the required '${account}' account"
    fi
done
SLURM_USER="slurm"

# OpenSSH rejects a locked account ("account is locked") when UsePAM is off,
# even for pubkey-only authentication. The GitHub runner account ships with a
# locked shadow password field. Set a random, immediately discarded password
# hash so sshd accepts the account while PasswordAuthentication and
# KbdInteractiveAuthentication stay disabled. This is an ephemeral runner; no
# password restore is needed (cleanup never touches the account's shadow).
log "unlocking route user ${ROUTE_USER} for pubkey-only sshd authentication"
require_cmd openssl
ROUTE_PASSWORD="$(openssl rand -hex 32)"
ROUTE_HASH="$(printf '%s\n' "$ROUTE_PASSWORD" | openssl passwd -6 -stdin)"
unset ROUTE_PASSWORD
[ -n "$ROUTE_HASH" ] || die "failed to generate a random route password hash"
if command -v chpasswd >/dev/null 2>&1; then
    printf '%s:%s\n' "$ROUTE_USER" "$ROUTE_HASH" | sudo chpasswd -e
else
    sudo usermod -p "$ROUTE_HASH" "$ROUTE_USER"
fi
unset ROUTE_HASH
ROUTE_SHADOW_FIELD="$(sudo getent shadow "$ROUTE_USER" | cut -d: -f2)"
case "$ROUTE_SHADOW_FIELD" in
    ""|'!'*|'*'*)
        die "route user ${ROUTE_USER} still has a locked password field; sshd would reject key authentication"
        ;;
esac
unset ROUTE_SHADOW_FIELD
log "route user ${ROUTE_USER} unlocked for pubkey-only sshd (password auth disabled)"

if [ "$RUNTIME" = "docker" ]; then
    require_cmd docker
    sudo docker info >/dev/null || die "Docker daemon is not reachable"
    if getent group docker >/dev/null 2>&1; then
        sudo usermod -aG docker "$ROUTE_USER"
    fi
    log "pre-pulling ubuntu:24.04 for Docker"
    sudo docker pull ubuntu:24.04
    sudo docker image inspect ubuntu:24.04 >/dev/null
else
    bash "${SCRIPT_DIR}/install-apptainer.sh" "$LIVE_DEBS"
fi

log "creating isolated state directories under /tmp/cmcp-live-*"
sudo install -d -m 0755 "$LIVE_SSH" "$LIVE_SLURM"
sudo install -d -o "$ROUTE_USER" -g "$(id -gn "$ROUTE_USER")" -m 0700 \
    "$LIVE_SSH/client" \
    "$LIVE_STORAGE" \
    "$LIVE_HOMES" \
    "$LIVE_HOST_HOME" \
    "$LIVE_BUNDLE" \
    "$LIVE_GATEWAY" \
    "$LIVE_STATE"
# Queue-local environment workspaces live under <home_base>/<target>/workspaces
# and select_workspace rejects a missing target home root before any container
# prepare can create it. Pre-create the target root/workspace parents owned by
# the route user so the first shared-job prepare cannot fail on a missing
# directory (a private prepare would otherwise create them only later).
sudo install -d -o "$ROUTE_USER" -g "$(id -gn "$ROUTE_USER")" -m 0700 \
    "$LIVE_HOMES/live" \
    "$LIVE_HOMES/live/workspaces" \
    "$LIVE_HOMES/live/workspaces/shared" \
    "$LIVE_HOMES/live/workspaces/agents" \
    "$LIVE_HOMES/live/queues/cpu/environments/ubuntu"
for dir in \
    "$LIVE_SSH/client" \
    "$LIVE_STORAGE" \
    "$LIVE_HOMES/live" \
    "$LIVE_HOMES/live/workspaces/shared" \
    "$LIVE_HOMES/live/workspaces/agents" \
    "$LIVE_HOMES/live/queues/cpu/environments/ubuntu" \
    "$LIVE_HOST_HOME" \
    "$LIVE_BUNDLE" \
    "$LIVE_GATEWAY"; do
    sudo -u "$ROUTE_USER" test -d "$dir" \
        || die "required directory missing: $dir"
    sudo -u "$ROUTE_USER" test -w "$dir" \
        || die "route user ${ROUTE_USER} cannot write ${dir}"
done
log "home/workspace/storage parent directories ready for ${ROUTE_USER}"
sudo install -d -o munge -g munge -m 0700 "$LIVE_SLURM/munge"
sudo install -d -o slurm -g slurm -m 0700 "$LIVE_SLURM/slurmctld"
sudo install -d -o root -g root -m 0755 "$LIVE_SLURM/slurmd"
sudo install -d -o slurm -g slurm -m 0700 "$LIVE_SLURM/state-slurmctld"
sudo install -d -o root -g root -m 0755 "$LIVE_SLURM/spool-slurmd"
sudo install -d -m 0777 "$LIVE_LOGS"
sudo chown "$ROUTE_USER:$(id -gn "$ROUTE_USER")" "$LIVE_LOGS" "$LIVE_ROOT"
# Slurm daemons drop to slurm/root and chdir/log under LIVE_LOGS; keep the
# ephemeral log directory traversable and writable by all daemons while
# state/config directories remain private (0700/0600).
sudo chmod 0777 "$LIVE_LOGS"

log "generating ed25519 route and container keys"
sudo rm -f \
    "$LIVE_SSH/route_host_ed25519" "$LIVE_SSH/route_host_ed25519.pub" \
    "$LIVE_SSH/authorized_keys"
sudo ssh-keygen -q -t ed25519 -N "" -C "cmcp-live-route-host" \
    -f "$LIVE_SSH/route_host_ed25519"
sudo chown root:root "$LIVE_SSH/route_host_ed25519" "$LIVE_SSH/route_host_ed25519.pub"
sudo chmod 600 "$LIVE_SSH/route_host_ed25519"
sudo chmod 644 "$LIVE_SSH/route_host_ed25519.pub"

rm -f \
    "$LIVE_SSH/client/route_client_ed25519" "$LIVE_SSH/client/route_client_ed25519.pub" \
    "$LIVE_SSH/client/container_client_ed25519" "$LIVE_SSH/client/container_client_ed25519.pub"
as_route_user "$ROUTE_USER" ssh-keygen -q -t ed25519 -N "" \
    -C "cmcp-live-route-client" -f "$LIVE_SSH/client/route_client_ed25519"
as_route_user "$ROUTE_USER" ssh-keygen -q -t ed25519 -N "" \
    -C "cmcp-live-container-client" -f "$LIVE_SSH/client/container_client_ed25519"
sudo install -o "$ROUTE_USER" -g "$(id -gn "$ROUTE_USER")" -m 0644 \
    "$LIVE_SSH/client/route_client_ed25519.pub" "$LIVE_SSH/authorized_keys"
ROUTE_PIN="$(fingerprint_of "$LIVE_SSH/route_host_ed25519.pub")"
case "$ROUTE_PIN" in
    SHA256:*) ;;
    *) die "failed to compute route host key fingerprint" ;;
esac
log "route host key fingerprint: ${ROUTE_PIN}"

ROUTE_PORT="$(free_tcp_port)"
GATEWAY_PORT="$(free_tcp_port)"
while [ "$GATEWAY_PORT" = "$ROUTE_PORT" ]; do
    GATEWAY_PORT="$(free_tcp_port)"
done
SLURMCTLD_PORT="$(free_tcp_port)"
SLURMD_PORT="$(free_tcp_port)"
while [ "$SLURMD_PORT" = "$SLURMCTLD_PORT" ] || [ "$SLURMD_PORT" = "$ROUTE_PORT" ] || [ "$SLURMD_PORT" = "$GATEWAY_PORT" ]; do
    SLURMD_PORT="$(free_tcp_port)"
done

log "rendering route sshd config and client ssh config"
sed \
    -e "s|@ROUTE_PORT@|${ROUTE_PORT}|g" \
    -e "s|@SSH_DIR@|${LIVE_SSH}|g" \
    -e "s|@ROUTE_USER@|${ROUTE_USER}|g" \
    "${SCRIPT_DIR}/sshd_config.template" | sudo tee "$LIVE_SSH/sshd_config" >/dev/null
sudo chmod 600 "$LIVE_SSH/sshd_config"

cat > "${LIVE_SSH}/client/ssh_config" <<EOF
Host cmcp-live-route
  HostName 127.0.0.1
  Port ${ROUTE_PORT}
  User ${ROUTE_USER}
  IdentityFile ${LIVE_SSH}/client/route_client_ed25519
  IdentitiesOnly yes
  StrictHostKeyChecking no
  UserKnownHostsFile /dev/null
  LogLevel ERROR
  BatchMode yes

Host *
  PubkeyAuthentication yes
  PasswordAuthentication no
  KbdInteractiveAuthentication no
  IdentitiesOnly yes
EOF
chmod 600 "${LIVE_SSH}/client/ssh_config"

sudo mkdir -p /run/sshd
sudo /usr/sbin/sshd -t -f "$LIVE_SSH/sshd_config"
sudo /usr/sbin/sshd -f "$LIVE_SSH/sshd_config" -E "${LIVE_LOGS}/sshd.log"
wait_for_pid_sudo "$LIVE_SSH/sshd.pid" 20 || die "route sshd did not start"
route_probe="$(ssh -F "${LIVE_SSH}/client/ssh_config" \
    -o BatchMode=yes -o ConnectTimeout=10 \
    cmcp-live-route 'id -un')"
[ "$route_probe" = "$ROUTE_USER" ] || die "route ssh returned '${route_probe}', expected '${ROUTE_USER}'"
log "route sshd listening on 127.0.0.1:${ROUTE_PORT}"

log "starting munge"
MUNGE_KEY="${LIVE_SLURM}/munge/munge.key"
MUNGE_PID="${LIVE_SLURM}/munge/munged.pid"
sudo rm -f "$MUNGE_KEY" "$MUNGE_PID"
sudo bash -c "umask 077; dd if=/dev/urandom of='${MUNGE_KEY}' bs=1024 count=1 status=none"
sudo chown munge:munge "$MUNGE_KEY"
sudo chmod 400 "$MUNGE_KEY"
sudo install -d -o munge -g munge -m 0755 /run/munge
sudo rm -f /run/munge/munge.socket.2
sudo touch "${LIVE_LOGS}/munged.log" "${LIVE_LOGS}/munged.stdout.log"
sudo chown munge:munge "${LIVE_LOGS}/munged.log" "${LIVE_LOGS}/munged.stdout.log"
sudo chmod 0644 "${LIVE_LOGS}/munged.log" "${LIVE_LOGS}/munged.stdout.log"
sudo -u munge bash -c "nohup /usr/sbin/munged --foreground --force \
    --key-file '${MUNGE_KEY}' \
    --socket /run/munge/munge.socket.2 \
    --pid-file '${MUNGE_PID}' \
    --log-file '${LIVE_LOGS}/munged.log' \
    >'${LIVE_LOGS}/munged.stdout.log' 2>&1 &"
wait_for_socket /run/munge/munge.socket.2 20 || {
    sudo tail -n 50 "${LIVE_LOGS}/munged.stdout.log" "${LIVE_LOGS}/munged.log" || true
    die "munge socket did not appear"
}
munge_probe=""
for _ in $(seq 1 50); do
    if munge_probe="$(munge -n 2>/dev/null | unmunge 2>/dev/null)"; then
        break
    fi
    munge_probe=""
    sleep 0.2
done
[ -n "$munge_probe" ] || die "munge round-trip failed"
log "munge ready"

log "rendering Slurm config"
NODE_NAME="$(hostname -s)"
[ -n "$NODE_NAME" ] || die "cannot determine hostname"
sudo rm -f "$SLURM_CONF"
sed \
    -e "s|@CLUSTER_NAME@|cmcp-live|g" \
    -e "s|@NODE_NAME@|${NODE_NAME}|g" \
    -e "s|@SLURM_USER@|${SLURM_USER}|g" \
    -e "s|@SLURMCTLD_PORT@|${SLURMCTLD_PORT}|g" \
    -e "s|@SLURMD_PORT@|${SLURMD_PORT}|g" \
    -e "s|@SLURM_DIR@|${LIVE_SLURM}|g" \
    -e "s|@LOG_DIR@|${LIVE_LOGS}|g" \
    -e "s|@NODE_CPUS@|2|g" \
    -e "s|@NODE_MEMORY_MIB@|2048|g" \
    -e "s|@PARTITION@|cpu|g" \
    "${SCRIPT_DIR}/slurm.conf.in" > "${LIVE_ROOT}/slurm.conf.rendered"
sudo install -o root -g root -m 0644 \
    "${LIVE_ROOT}/slurm.conf.rendered" "$SLURM_CONF"
rm -f "${LIVE_ROOT}/slurm.conf.rendered"

sudo touch "${LIVE_LOGS}/slurmctld.log" "${LIVE_LOGS}/slurmd.log"
sudo chown slurm:slurm "${LIVE_LOGS}/slurmctld.log"
sudo chown root:root "${LIVE_LOGS}/slurmd.log"
sudo chmod 0644 "${LIVE_LOGS}/slurmctld.log" "${LIVE_LOGS}/slurmd.log"

SLURMCTLD_PID="${LIVE_SLURM}/slurmctld/slurmctld.pid"
SLURMD_PID="${LIVE_SLURM}/slurmd/slurmd.pid"
grep -qx "SlurmctldPidFile=${SLURMCTLD_PID}" "$SLURM_CONF" \
    || die "rendered ${SLURM_CONF} does not match SlurmctldPidFile=${SLURMCTLD_PID}"
grep -qx "SlurmdPidFile=${SLURMD_PID}" "$SLURM_CONF" \
    || die "rendered ${SLURM_CONF} does not match SlurmdPidFile=${SLURMD_PID}"
log "Slurm pidfiles: slurmctld=${SLURMCTLD_PID} slurmd=${SLURMD_PID}"
log "Slurm logs: slurmctld=${LIVE_LOGS}/slurmctld.log slurmd=${LIVE_LOGS}/slurmd.log"

sudo -u "$SLURM_USER" test -w "$(dirname "$SLURMCTLD_PID")" \
    || die "slurmctld pid directory is not writable by ${SLURM_USER}"
sudo test -w "$(dirname "$SLURMD_PID")" \
    || die "slurmd pid directory is not writable by root"
sudo -u "$SLURM_USER" test -w "$LIVE_SLURM/state-slurmctld" \
    || die "Slurm state directory is not writable by ${SLURM_USER}"
sudo test -w "$LIVE_SLURM/spool-slurmd" \
    || die "Slurmd spool directory is not writable by root"
sudo -u "$SLURM_USER" test -w "${LIVE_LOGS}/slurmctld.log" \
    || die "slurmctld log is not writable by ${SLURM_USER}"
sudo test -w "${LIVE_LOGS}/slurmd.log" \
    || die "slurmd log is not writable by root"

log "starting slurmctld (config=${SLURM_CONF}, pidfile=${SLURMCTLD_PID})"
if ! sudo /usr/sbin/slurmctld -f "$SLURM_CONF"; then
    sudo tail -n 80 "${LIVE_LOGS}/slurmctld.log" 2>&1 || true
    die "slurmctld failed to launch"
fi
wait_for_daemon "slurmctld" "$SLURMCTLD_PID" \
    "/usr/sbin/slurmctld -f ${SLURM_CONF}" "${LIVE_LOGS}/slurmctld.log" 30 \
    || die "slurmctld did not start (see ${LIVE_LOGS}/slurmctld.log)"

log "starting slurmd (config=${SLURM_CONF}, pidfile=${SLURMD_PID})"
if ! sudo /usr/sbin/slurmd -f "$SLURM_CONF"; then
    sudo tail -n 80 "${LIVE_LOGS}/slurmd.log" 2>&1 || true
    die "slurmd failed to launch"
fi
wait_for_daemon "slurmd" "$SLURMD_PID" \
    "/usr/sbin/slurmd -f ${SLURM_CONF}" "${LIVE_LOGS}/slurmd.log" 30 \
    || die "slurmd did not start (see ${LIVE_LOGS}/slurmd.log)"

slurm_ready=0
for _ in $(seq 1 120); do
    state="$(as_route_user "$ROUTE_USER" env SLURM_CONF="$SLURM_CONF" \
        sinfo -h -N -o '%T' 2>/dev/null | head -n 1 | tr -d '*~#!%@^$?' || true)"
    if [ "$state" = "idle" ]; then
        slurm_ready=1
        break
    fi
    sleep 0.5
done
if [ "$slurm_ready" -ne 1 ]; then
    as_route_user "$ROUTE_USER" env SLURM_CONF="$SLURM_CONF" scontrol show node || true
    sudo tail -n 80 "${LIVE_LOGS}/slurmctld.log" || true
    sudo tail -n 80 "${LIVE_LOGS}/slurmd.log" || true
    die "Slurm node did not become idle"
fi
log "Slurm node ${NODE_NAME} idle (CPUs=2, RealMemory=2048, partition=cpu)"

log "running Slurm probe job"
as_route_user "$ROUTE_USER" env SLURM_CONF="$SLURM_CONF" \
    sbatch --wait --parsable \
    --partition=cpu --nodes=1 --ntasks=1 --cpus-per-task=1 --time=00:01:00 \
    --output="${LIVE_LOGS}/slurm-probe.out" \
    --wrap='id -un' > "${LIVE_LOGS}/slurm-probe.sbatch.log"
if ! grep -qx "$ROUTE_USER" "${LIVE_LOGS}/slurm-probe.out"; then
    cat "${LIVE_LOGS}/slurm-probe.out" "${LIVE_LOGS}/slurm-probe.sbatch.log" || true
    die "Slurm probe job did not execute as ${ROUTE_USER}"
fi
log "Slurm probe job completed"

log "verifying real container runtime (${RUNTIME})"
if [ "$RUNTIME" = "docker" ]; then
    docker_probe="$(as_route_user "$ROUTE_USER" docker run --rm ubuntu:24.04 \
        /bin/sh -c 'id -u; echo docker-runtime-ok' 2>&1)" || {
        printf '%s\n' "$docker_probe" >&2
        die "Docker runtime probe failed for route user ${ROUTE_USER}"
    }
    printf '%s\n' "$docker_probe" | grep -q 'docker-runtime-ok' || die "unexpected Docker probe output: ${docker_probe}"
else
    apptainer_probe="$(as_route_user "$ROUTE_USER" timeout 600 \
        apptainer exec --fakeroot --containall \
        --no-mount home,cwd,hostfs,bind-paths \
        docker://ubuntu:24.04 /bin/sh -c 'id -u; echo apptainer-runtime-ok' 2>&1)" || {
        printf '%s\n' "$apptainer_probe" >&2
        die "Apptainer fakeroot runtime probe failed for route user ${ROUTE_USER}"
    }
    printf '%s\n' "$apptainer_probe" | grep -q 'apptainer-runtime-ok' || die "unexpected Apptainer probe output: ${apptainer_probe}"
fi
log "container runtime probe passed"

{
    date -u
    uname -a
    cat /etc/os-release
    printf 'route_user=%s\n' "$ROUTE_USER"
    printf 'runtime=%s\n' "$RUNTIME"
    ssh -V 2>&1 || true
    docker --version 2>&1 || true
    apptainer --version 2>&1 || true
    munge -V 2>&1 || true
    sinfo --version 2>&1 || true
    scontrol --version 2>&1 || true
    python3 --version 2>&1 || true
    as_route_user "$ROUTE_USER" env SLURM_CONF="$SLURM_CONF" scontrol show node 2>&1 || true
    as_route_user "$ROUTE_USER" env SLURM_CONF="$SLURM_CONF" sinfo -a 2>&1 || true
} > "${LIVE_LOGS}/versions.txt" 2>&1 || true

log "rendering runtime-only gateway configuration"
python3 "${SCRIPT_DIR}/render_config.py" \
    --runtime "$RUNTIME" \
    --config-file "${LIVE_GATEWAY}/config.toml" \
    --tokens-file "${LIVE_GATEWAY}/tokens.toml" \
    --env-file "$LIVE_ENV_FILE" \
    --route-user "$ROUTE_USER" \
    --route-pin "$ROUTE_PIN" \
    --ssh-config "${LIVE_SSH}/client/ssh_config" \
    --container-key "${LIVE_SSH}/client/container_client_ed25519" \
    --gateway-port "$GATEWAY_PORT" \
    --root "$LIVE_ROOT" \
    --logs "$LIVE_LOGS" \
    --storage-root "$LIVE_STORAGE" \
    --home-base "$LIVE_HOMES" \
    --host-home "$LIVE_HOST_HOME" \
    --bundle-dir "$LIVE_BUNDLE" \
    --slurm-conf "$SLURM_CONF"

set -a
# shellcheck disable=SC1090
source "$LIVE_ENV_FILE"
set +a

GATEWAY_BIN="$(command -v computeMCP-gateway || true)"
if [ -z "$GATEWAY_BIN" ]; then
    # Fall back to invoking the installed module entry point via the active
    # interpreter when the console script directory is not on PATH.
    die "computeMCP-gateway not found on PATH; install the project with pip install -e '.[test]'"
fi

log "starting computeMCP-gateway on 127.0.0.1:${GATEWAY_PORT}"
(
    cd "$LIVE_ROOT"
    export COMPUTEMCP_SLURM_CONF="$SLURM_CONF"
    exec nohup "$GATEWAY_BIN" \
        --config "${LIVE_GATEWAY}/config.toml" \
        --state-dir "$LIVE_STATE" \
        --no-console \
        --log-level INFO
) > "${LIVE_LOGS}/gateway.log" 2>&1 &
GATEWAY_PID=$!
printf '%s\n' "$GATEWAY_PID" > "${LIVE_GATEWAY}/gateway.pid"

health_ok=0
for _ in $(seq 1 100); do
    if curl -fsS --max-time 2 "${COMPUTEMCP_LIVE_GATEWAY}/v1/health" >/dev/null 2>&1; then
        health_ok=1
        break
    fi
    if ! kill -0 "$GATEWAY_PID" 2>/dev/null; then
        break
    fi
    sleep 0.2
done
if [ "$health_ok" -ne 1 ]; then
    cat "${LIVE_LOGS}/gateway.log" >&2 || true
    die "computeMCP-gateway did not become healthy"
fi
curl -fsS --max-time 5 \
    -H "Authorization: Bearer ${COMPUTEMCP_LIVE_TOKEN_LIVE}" \
    "${COMPUTEMCP_LIVE_GATEWAY}/v1/targets" >/dev/null \
    || die "gateway target list failed with the generated live token"
log "computeMCP-gateway healthy (pid ${GATEWAY_PID})"

log "live stack provisioned successfully"
