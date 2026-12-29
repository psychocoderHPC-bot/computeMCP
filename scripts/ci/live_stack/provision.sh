#!/usr/bin/env bash
# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
#
# Provision the GitHub-hosted live computeMCP stack:
#   localhost route sshd, real single-node CPU-only Slurm (CPUs=2),
#   real Docker, Podman or Apptainer runtime, runtime-only config v2 and gateway.
#
# Usage: provision.sh [docker|podman|apptainer]

set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/ci/live_stack/common.sh
source "${SCRIPT_DIR}/common.sh"

RUNTIME="${1:-${COMPUTEMCP_LIVE_RUNTIME:-}}"
HOST_KEY_MODE="${2:-${COMPUTEMCP_LIVE_HOST_KEY_MODE:-off}}"
case "$RUNTIME" in
    docker|podman|apptainer) ;;
    *) die "usage: provision.sh <docker|podman|apptainer> <off|secured> (got '${RUNTIME:-}')" ;;
esac
case "$HOST_KEY_MODE" in
    off|secured) ;;
    *) die "usage: provision.sh <docker|podman|apptainer> <off|secured> (got host-key mode '${HOST_KEY_MODE}')" ;;
esac

log "provisioning live stack with runtime=${RUNTIME} host-key-mode=${HOST_KEY_MODE}"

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
    dropbear-bin \
    munge \
    slurm-wlm \
    slurmdbd \
    mariadb-server \
    python3

for svc in slurmctld slurmd slurmdbd slurmrestd munge mariadb; do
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
[ -x /usr/sbin/slurmdbd ] || die "/usr/sbin/slurmdbd is missing"
[ -x /usr/sbin/mariadbd ] || die "/usr/sbin/mariadbd is missing"
require_cmd mariadb
require_cmd mariadb-install-db
require_cmd dropbearkey

for account in munge slurm mysql; do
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
elif [ "$RUNTIME" = "podman" ]; then
    sudo DEBIAN_FRONTEND=noninteractive apt-get install -y podman uidmap
    grep -q "^${ROUTE_USER}:" /etc/subuid && grep -q "^${ROUTE_USER}:" /etc/subgid \
        || sudo usermod --add-subuids 100000-165535 --add-subgids 100000-165535 "$ROUTE_USER"
    # The limits of a rootless container need the systemd instance of the account.
    sudo loginctl enable-linger "$ROUTE_USER"
    wait_for_socket "/run/user/$(id -u "$ROUTE_USER")/bus" 30 \
        || die "no systemd user instance for ${ROUTE_USER}"
    log "pre-pulling ubuntu:24.04 for Podman"
    as_route_user "$ROUTE_USER" podman pull docker.io/library/ubuntu:24.04
else
    bash "${SCRIPT_DIR}/install-apptainer.sh" "$LIVE_DEBS"
    log "installing host module system and OpenMPI for clean-container live test"
    sudo DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        environment-modules \
        openmpi-bin \
        libopenmpi-dev
    require_cmd mpirun
    [ -r /etc/profile.d/modules.sh ] || [ -r /usr/share/modules/init/bash ] \
        || die "environment-modules installed without a shell initialization file"
    sudo install -d -m 0755 "$LIVE_MPI_PREFIX" "$LIVE_MPI_PREFIX/bin" "$LIVE_MODULEPATH"
    sudo tee "$LIVE_MPI_PREFIX/bin/mpirun" >/dev/null <<'EOF'
#!/bin/sh
exec /usr/bin/mpirun "$@"
EOF
    sudo chmod 0755 "$LIVE_MPI_PREFIX/bin/mpirun"
    OPENMPI_LIB_DIRS="/usr/lib/x86_64-linux-gnu"
    for lib_dir in /usr/lib/x86_64-linux-gnu/openmpi/lib /usr/lib/x86_64-linux-gnu/openmpi/lib/openmpi3; do
        if [ -d "$lib_dir" ]; then
            OPENMPI_LIB_DIRS="${lib_dir}:${OPENMPI_LIB_DIRS}"
        fi
    done
    OPENMPI_INCLUDE_DIR=""
    if command -v dpkg >/dev/null 2>&1; then
        OPENMPI_INCLUDE_DIR="$(dpkg -L libopenmpi-dev 2>/dev/null \
            | while IFS= read -r header; do
                case "$header" in
                    */mpi.h) dirname "$header"; break ;;
                esac
            done || true)"
    fi
    if [ -z "$OPENMPI_INCLUDE_DIR" ]; then
        for include_dir in /usr/lib/x86_64-linux-gnu/openmpi/include /usr/include/x86_64-linux-gnu/openmpi /usr/include/openmpi; do
            if [ -d "$include_dir" ]; then
                OPENMPI_INCLUDE_DIR="$include_dir"
                break
            fi
        done
    fi
    [ -d "$OPENMPI_INCLUDE_DIR" ] || die "OpenMPI include directory not found"
    OPENMPI_PATH_DIRS="/opt/cmcp-live-openmpi/bin"
    if [ -d /usr/lib/x86_64-linux-gnu/openmpi/bin ]; then
        # Modulefiles prepend in execution order, so list internal helpers
        # before the /opt wrapper to keep the wrapper first on PATH.
        OPENMPI_PATH_DIRS="/usr/lib/x86_64-linux-gnu/openmpi/bin:/opt/cmcp-live-openmpi/bin"
    fi
    {
        printf '%s\n' '#%Module1.0'
        saved_ifs="$IFS"
        IFS=':'
        for bin_dir in $OPENMPI_PATH_DIRS; do
            [ -n "$bin_dir" ] || continue
            printf '%s\n' "prepend-path PATH $bin_dir"
        done
        for lib_dir in $OPENMPI_LIB_DIRS; do
            [ -n "$lib_dir" ] || continue
            printf '%s\n' \
                "prepend-path LD_LIBRARY_PATH $lib_dir" \
                "prepend-path LIBRARY_PATH $lib_dir"
        done
        IFS="$saved_ifs"
        printf '%s\n' \
            "prepend-path CPATH $OPENMPI_INCLUDE_DIR" \
            'setenv OMPI_ALLOW_RUN_AS_ROOT 1' \
            'setenv OMPI_ALLOW_RUN_AS_ROOT_CONFIRM 1' \
            'setenv OMPI_MCA_btl_vader_single_copy_mechanism none' \
            'setenv OMPI_MCA_rmaps_base_oversubscribe 1'
    } | sudo tee "$LIVE_MODULEPATH/openmpi" >/dev/null
    sudo chmod 0644 "$LIVE_MODULEPATH/openmpi"
    log "host OpenMPI module fixture ready under ${LIVE_MODULEPATH}"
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
    "$LIVE_STATE" \
    "$LIVE_DIRECT_STORAGE" \
    "$LIVE_DIRECT_HOMES" \
    "$LIVE_DIRECT_HOMES/shared" \
    "$LIVE_DIRECT_BUNDLE" \
    "$LIVE_STORAGE/live" \
    "$LIVE_STORAGE/live/state" \
    "$LIVE_STORAGE/live_direct" \
    "$LIVE_STORAGE/live_direct/state"
sudo install -d -o "$ROUTE_USER" -g "$(id -gn "$ROUTE_USER")" -m 0755 "$LIVE_DIRECT_BIN"
# Queue-local environment workspaces live under <home_base>/<target>/workspaces
# and select_workspace rejects a missing target home root before any container
# prepare can create it. Pre-create the target root/workspace parents owned by
# the route user so the first shared-job prepare cannot fail on a missing
# directory (a private prepare would otherwise create them only later).
# GNU install -d only applies ownership/mode to each named leaf, so name every
# intermediate queue/environment directory explicitly to keep the whole home
# tree route-user owned and private rather than root-owned 0755 parents.
sudo install -d -o "$ROUTE_USER" -g "$(id -gn "$ROUTE_USER")" -m 0700 \
    "$LIVE_HOMES/live" \
    "$LIVE_HOMES/live/workspaces" \
    "$LIVE_HOMES/live/workspaces/shared" \
    "$LIVE_HOMES/live/workspaces/agents" \
    "$LIVE_HOMES/live/queues" \
    "$LIVE_HOMES/live/queues/cpu" \
    "$LIVE_HOMES/live/queues/cpu/environments" \
    "$LIVE_HOMES/live/queues/cpu/environments/ubuntu" \
    "$LIVE_HOMES/live_direct" \
    "$LIVE_HOMES/live_direct/workspaces" \
    "$LIVE_HOMES/live_direct/workspaces/shared" \
    "$LIVE_HOMES/live_direct/workspaces/agents" \
    "$LIVE_HOMES/live_direct/queues" \
    "$LIVE_HOMES/live_direct/queues/cpu" \
    "$LIVE_HOMES/live_direct/queues/cpu/environments" \
    "$LIVE_HOMES/live_direct/queues/cpu/environments/ubuntu"
# Neutral CI-owned data fixture tree: outside home/workspace/state/Apptainer
# default binds.  Root permissions are 0755 owned by the route user; the
# fixture contents are deliberately world-writable so ro-mount assertions test
# the bind mode rather than host permission bits.
DATA_RUN_ID="${COMPUTEMCP_LIVE_DATA_RUN_ID:-$(date -u +%Y%m%d%H%M%S)-$$}"
case "$DATA_RUN_ID" in
    *[!A-Za-z0-9._-]*) die "invalid data run id: ${DATA_RUN_ID}" ;;
esac
LIVE_DATA_ROOT="/cmcp-live-data-${DATA_RUN_ID}"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/../../.." && pwd)"
FOREIGN_UID=65534
FOREIGN_GID=65534
[ "$(id -u "$ROUTE_USER")" != "$FOREIGN_UID" ] || FOREIGN_UID=0
[ "$(id -g "$ROUTE_USER")" != "$FOREIGN_GID" ] || FOREIGN_GID=0
FOREIGN_OWNER="${FOREIGN_UID}:${FOREIGN_GID}"
sudo install -d -o "$ROUTE_USER" -g "$(id -gn "$ROUTE_USER")" -m 0755 "$LIVE_DATA_ROOT"
printf '%s\n' "$LIVE_DATA_ROOT" > "${LIVE_ROOT}/data-root.txt"
as_route_user "$ROUTE_USER" python3 "${REPO_ROOT}/tests_live/data_fixtures.py" \
    create --root "$LIVE_DATA_ROOT" --foreign-owner "$FOREIGN_OWNER" \
    || die "failed to create data fixtures under ${LIVE_DATA_ROOT}"
as_route_user "$ROUTE_USER" python3 "${REPO_ROOT}/tests_live/data_fixtures.py" \
    verify --root "$LIVE_DATA_ROOT" --foreign-owner "$FOREIGN_OWNER" \
    || die "data fixture verification failed under ${LIVE_DATA_ROOT}"
log "data fixtures ready under ${LIVE_DATA_ROOT}"
for dir in \
    "$LIVE_SSH/client" \
    "$LIVE_STORAGE" \
    "$LIVE_STORAGE/live" \
    "$LIVE_STORAGE/live/state" \
    "$LIVE_STORAGE/live_direct" \
    "$LIVE_STORAGE/live_direct/state" \
    "$LIVE_HOMES/live" \
    "$LIVE_HOMES/live/workspaces/shared" \
    "$LIVE_HOMES/live/workspaces/agents" \
    "$LIVE_HOMES/live/queues/cpu/environments" \
    "$LIVE_HOMES/live/queues/cpu/environments/ubuntu" \
    "$LIVE_HOMES/live_direct" \
    "$LIVE_HOMES/live_direct/workspaces/shared" \
    "$LIVE_HOMES/live_direct/workspaces/agents" \
    "$LIVE_HOMES/live_direct/queues/cpu/environments" \
    "$LIVE_HOMES/live_direct/queues/cpu/environments/ubuntu" \
    "$LIVE_DATA_ROOT" \
    "$LIVE_HOST_HOME" \
    "$LIVE_BUNDLE" \
    "$LIVE_DIRECT_STORAGE" \
    "$LIVE_DIRECT_HOMES" \
    "$LIVE_DIRECT_HOMES/shared" \
    "$LIVE_DIRECT_BUNDLE" \
    "$LIVE_DIRECT_BIN" \
    "$LIVE_GATEWAY"; do
    sudo -u "$ROUTE_USER" test -d "$dir" \
        || die "required directory missing: $dir"
    sudo -u "$ROUTE_USER" test -w "$dir" \
        || die "route user ${ROUTE_USER} cannot write ${dir}"
done
log "home/workspace/storage parent directories ready for ${ROUTE_USER}"
for tool in /usr/bin/*; do
    [ -e "$tool" ] || continue
    [ -d "$tool" ] && continue
    name="$(basename -- "$tool")"
    case "$name" in
        sbatch|srun|squeue|scancel|sinfo|scontrol|sacct|sacctmgr|salloc|sstat|sbcast|slurm*)
            continue
            ;;
    esac
    as_route_user "$ROUTE_USER" ln -sfn "$tool" "$LIVE_DIRECT_BIN/$name"
done
log "prepared direct-target tool PATH without Slurm commands: ${LIVE_DIRECT_BIN}"
sudo install -d -o munge -g munge -m 0700 "$LIVE_SLURM/munge"
sudo install -d -o slurm -g slurm -m 0700 "$LIVE_SLURM/slurmdbd"
sudo install -d -o mysql -g mysql -m 0700 "$MARIADB_DIR"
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

allocate_unique_port() {
    local candidate used conflict
    while :; do
        candidate="$(free_tcp_port)"
        conflict=0
        for used in "$@"; do
            if [ -n "$used" ] && [ "$candidate" = "$used" ]; then
                conflict=1
                break
            fi
        done
        if [ "$conflict" -eq 0 ]; then
            printf '%s\n' "$candidate"
            return 0
        fi
    done
}

ROUTE_PORT="$(allocate_unique_port)"
GATEWAY_PORT="$(allocate_unique_port "$ROUTE_PORT")"
SLURMCTLD_PORT="$(allocate_unique_port "$ROUTE_PORT" "$GATEWAY_PORT")"
SLURMD_PORT="$(allocate_unique_port "$ROUTE_PORT" "$GATEWAY_PORT" "$SLURMCTLD_PORT")"
SLURMDBD_PORT="$(allocate_unique_port "$ROUTE_PORT" "$GATEWAY_PORT" "$SLURMCTLD_PORT" "$SLURMD_PORT")"
MARIADB_PORT="$(allocate_unique_port "$ROUTE_PORT" "$GATEWAY_PORT" "$SLURMCTLD_PORT" "$SLURMD_PORT" "$SLURMDBD_PORT")"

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
    -e "s|@SLURMDBD_PORT@|${SLURMDBD_PORT}|g" \
    -e "s|@PARTITION@|cpu|g" \
    "${SCRIPT_DIR}/slurm.conf.in" > "${LIVE_ROOT}/slurm.conf.rendered"
sudo install -o root -g root -m 0644 \
    "${LIVE_ROOT}/slurm.conf.rendered" "$SLURM_CONF"
rm -f "${LIVE_ROOT}/slurm.conf.rendered"

log "starting local MariaDB for Slurm accounting"
sudo rm -rf "$MARIADB_DIR"
sudo install -d -o mysql -g mysql -m 0700 "$MARIADB_DIR"
sudo touch "${LIVE_LOGS}/mariadb.log" "${LIVE_LOGS}/mariadb.stdout.log"
sudo chown mysql:mysql "${LIVE_LOGS}/mariadb.log" "${LIVE_LOGS}/mariadb.stdout.log"
sudo chmod 0644 "${LIVE_LOGS}/mariadb.log" "${LIVE_LOGS}/mariadb.stdout.log"
sudo mariadb-install-db \
    --user=mysql \
    --datadir="$MARIADB_DIR" \
    --auth-root-authentication-method=normal \
    --skip-test-db >/dev/null
sudo -u mysql bash -c "nohup /usr/sbin/mariadbd --no-defaults \
    --user=mysql \
    --datadir='${MARIADB_DIR}' \
    --socket='${MARIADB_SOCKET}' \
    --pid-file='${MARIADB_PID}' \
    --log-error='${LIVE_LOGS}/mariadb.log' \
    --bind-address=127.0.0.1 \
    --port='${MARIADB_PORT}' \
    --skip-name-resolve \
    >'${LIVE_LOGS}/mariadb.stdout.log' 2>&1 &"
wait_for_socket_sudo "$MARIADB_SOCKET" 30 || {
    sudo ls -la "$MARIADB_DIR" 2>&1 || true
    sudo tail -n 80 "${LIVE_LOGS}/mariadb.log" "${LIVE_LOGS}/mariadb.stdout.log" || true
    die "MariaDB socket did not appear"
}
mariadb_ready=0
for _ in $(seq 1 60); do
    if sudo mariadb --no-defaults --protocol=socket --socket="$MARIADB_SOCKET" \
        -u root -e 'SELECT 1' >/dev/null 2>&1; then
        mariadb_ready=1
        break
    fi
    sleep 0.5
done
if [ "$mariadb_ready" -ne 1 ]; then
    sudo tail -n 80 "${LIVE_LOGS}/mariadb.log" || true
    die "MariaDB did not accept local root connections"
fi
SLURM_DB_PASSWORD="$(openssl rand -hex 24)"
sudo mariadb --no-defaults --protocol=socket --socket="$MARIADB_SOCKET" \
    -u root >/dev/null <<SQL
CREATE DATABASE IF NOT EXISTS slurm_acct_db;
CREATE USER IF NOT EXISTS 'slurm'@'localhost' IDENTIFIED BY '${SLURM_DB_PASSWORD}';
CREATE USER IF NOT EXISTS 'slurm'@'127.0.0.1' IDENTIFIED BY '${SLURM_DB_PASSWORD}';
GRANT ALL PRIVILEGES ON slurm_acct_db.* TO 'slurm'@'localhost';
GRANT ALL PRIVILEGES ON slurm_acct_db.* TO 'slurm'@'127.0.0.1';
FLUSH PRIVILEGES;
SQL
log "MariaDB ready on 127.0.0.1:${MARIADB_PORT}"

log "starting slurmdbd"
# Slurm 23.11 resolves slurmdbd.conf from the SLURM_CONF directory (the
# SLURMDBD_CONF env override is not honored by Ubuntu's build), so common.sh
# places it next to slurm.conf.
SLURMDBD_PID="${LIVE_SLURM}/slurmdbd/slurmdbd.pid"
sudo touch "${LIVE_LOGS}/slurmdbd.log"
sudo chown slurm:slurm "${LIVE_LOGS}/slurmdbd.log"
sudo chmod 0644 "${LIVE_LOGS}/slurmdbd.log"
(
    umask 077
    cat > "${LIVE_ROOT}/slurmdbd.conf.rendered" <<EOF
AuthType=auth/munge
DbdHost=localhost
DbdPort=${SLURMDBD_PORT}
SlurmUser=${SLURM_USER}
LogFile=${LIVE_LOGS}/slurmdbd.log
PidFile=${SLURMDBD_PID}
StorageType=accounting_storage/mysql
StorageHost=127.0.0.1
StoragePort=${MARIADB_PORT}
StoragePass=${SLURM_DB_PASSWORD}
StorageUser=slurm
StorageLoc=slurm_acct_db
DebugLevel=info
EOF
)
unset SLURM_DB_PASSWORD
sudo install -o slurm -g slurm -m 0600 \
    "${LIVE_ROOT}/slurmdbd.conf.rendered" "$SLURMDBD_CONF"
rm -f "${LIVE_ROOT}/slurmdbd.conf.rendered"
if ! sudo -u slurm env SLURMDBD_CONF="$SLURMDBD_CONF" SLURM_CONF="$SLURM_CONF" \
    /usr/sbin/slurmdbd; then
    sudo tail -n 80 "${LIVE_LOGS}/slurmdbd.log" 2>&1 || true
    die "slurmdbd failed to launch"
fi
wait_for_daemon "slurmdbd" "$SLURMDBD_PID" "/usr/sbin/slurmdbd" \
    "${LIVE_LOGS}/slurmdbd.log" 30 \
    || die "slurmdbd did not start (see ${LIVE_LOGS}/slurmdbd.log)"

log "registering Slurm cluster and runner association in accounting"
sacctmgr_ready=0
for _ in $(seq 1 60); do
    if sudo env SLURM_CONF="$SLURM_CONF" sacctmgr -n list cluster \
        >/dev/null 2>&1; then
        sacctmgr_ready=1
        break
    fi
    sleep 0.5
done
if [ "$sacctmgr_ready" -ne 1 ]; then
    sudo tail -n 80 "${LIVE_LOGS}/slurmdbd.log" || true
    die "sacctmgr could not reach slurmdbd"
fi
sudo env SLURM_CONF="$SLURM_CONF" sacctmgr -i add cluster cmcp-live \
    || { sudo env SLURM_CONF="$SLURM_CONF" sacctmgr -n list cluster || true; die "could not register cluster cmcp-live"; }
sudo env SLURM_CONF="$SLURM_CONF" sacctmgr -i add account live \
    Description="Live CI" Organization="LiveCI" \
    || die "could not create accounting account live"
sudo env SLURM_CONF="$SLURM_CONF" sacctmgr -i add user "$ROUTE_USER" \
    DefaultAccount=live Account=live \
    || die "could not create accounting association for ${ROUTE_USER}"
sudo env SLURM_CONF="$SLURM_CONF" sacctmgr -n list cluster > "${LIVE_LOGS}/sacctmgr-cluster.txt"
log "Slurm accounting cluster cmcp-live registered"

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
PROBE_JOB_ID="$(head -n 1 "${LIVE_LOGS}/slurm-probe.sbatch.log" | cut -d';' -f1 | tr -d '[:space:]')"
[[ "$PROBE_JOB_ID" =~ ^[0-9]+$ ]] || die "cannot parse probe Slurm job id: $(cat "${LIVE_LOGS}/slurm-probe.sbatch.log")"
sacct_verified=0
for _ in $(seq 1 60); do
    probe_sacct="$(as_route_user "$ROUTE_USER" env SLURM_CONF="$SLURM_CONF" \
        sacct -X -n -P -j "$PROBE_JOB_ID" -u "$ROUTE_USER" \
        --format=JobID,State,Cluster,User,JobName 2>/dev/null || true)"
    if printf '%s\n' "$probe_sacct" | awk -F'|' \
        -v id="$PROBE_JOB_ID" -v user="$ROUTE_USER" \
        '$1 == id && $2 ~ /^COMPLETED/ && $3 == "cmcp-live" && $4 == user { found = 1 } END { exit !found }'; then
        printf '%s\n' "$probe_sacct" > "${LIVE_LOGS}/accounting-probe.txt"
        sacct_verified=1
        break
    fi
    sleep 0.5
done
if [ "$sacct_verified" -ne 1 ]; then
    as_route_user "$ROUTE_USER" env SLURM_CONF="$SLURM_CONF" \
        sacct -X -n -P -j "$PROBE_JOB_ID" || true
    sudo tail -n 80 "${LIVE_LOGS}/slurmdbd.log" || true
    die "sacct did not return the completed probe job ${PROBE_JOB_ID}"
fi
log "Slurm probe job completed and sacct accounting verified (job ${PROBE_JOB_ID})"

log "verifying real container runtime (${RUNTIME})"
if [ "$RUNTIME" = "docker" ]; then
    docker_probe="$(as_route_user "$ROUTE_USER" docker run --rm ubuntu:24.04 \
        /bin/sh -c 'id -u; echo docker-runtime-ok' 2>&1)" || {
        printf '%s\n' "$docker_probe" >&2
        die "Docker runtime probe failed for route user ${ROUTE_USER}"
    }
    printf '%s\n' "$docker_probe" | grep -q 'docker-runtime-ok' || die "unexpected Docker probe output: ${docker_probe}"
elif [ "$RUNTIME" = "podman" ]; then
    podman_probe="$(as_route_user "$ROUTE_USER" podman run --rm --memory 256m \
        docker.io/library/ubuntu:24.04 /bin/sh -c 'cat /sys/fs/cgroup/memory.max' 2>&1)" \
        || die "Podman runtime probe failed for route user ${ROUTE_USER}: ${podman_probe}"
    printf '%s\n' "$podman_probe" | grep -qx 268435456 || die "Podman does not apply limits: ${podman_probe}"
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
    podman --version 2>&1 || true
    apptainer --version 2>&1 || true
    munge -V 2>&1 || true
    sinfo --version 2>&1 || true
    scontrol --version 2>&1 || true
    python3 --version 2>&1 || true
    as_route_user "$ROUTE_USER" env SLURM_CONF="$SLURM_CONF" scontrol show node 2>&1 || true
    as_route_user "$ROUTE_USER" env SLURM_CONF="$SLURM_CONF" sinfo -a 2>&1 || true
} > "${LIVE_LOGS}/versions.txt" 2>&1 || true

CLEAN_IMAGE_PATH="${LIVE_ROOT}/clean/ubuntu-clean.sif"
CLEAN_IMAGE_DIGEST=""
CLEAN_HOST_KEY_PIN=""

render_gateway_config() {
    local container_pin="$1"
    local direct_container_pin="${2:-}"
    local clean_args=()
    if [ "$RUNTIME" = "apptainer" ]; then
        local digest="${CLEAN_IMAGE_DIGEST:-sha256:0000000000000000000000000000000000000000000000000000000000000000}"
        local pin="${CLEAN_HOST_KEY_PIN:-SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA}"
        clean_args=(--clean-image "$CLEAN_IMAGE_PATH" --clean-image-digest "$digest" --clean-host-key-pin "$pin")
    fi
    python3 "${SCRIPT_DIR}/render_config.py" \
        --runtime "$RUNTIME" \
        --host-key-mode "$HOST_KEY_MODE" \
        --container-host-key-pin "$container_pin" \
        --direct-container-host-key-pin "$direct_container_pin" \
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
        --slurm-conf "$SLURM_CONF" \
        --direct-storage-root "$LIVE_DIRECT_STORAGE" \
        --direct-home-base "$LIVE_DIRECT_HOMES" \
        --direct-bundle-dir "$LIVE_DIRECT_BUNDLE" \
        --direct-bin "$LIVE_DIRECT_BIN" \
        --data-root "$LIVE_DATA_ROOT" \
        "${clean_args[@]}"
}

create_configured_environment_dirs() {
    local env_dirs=()
    local dir
    mapfile -t env_dirs < <(python3 - "$LIVE_GATEWAY/config.toml" "$LIVE_HOMES" <<'PYCONFIGENVS'
import re
import sys
import tomllib
from pathlib import Path

config_path = Path(sys.argv[1])
home_root = Path(sys.argv[2])
name_re = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
config = tomllib.loads(config_path.read_text(encoding="utf-8"))
for target_name, target in sorted(config.get("targets", {}).items()):
    queues = target.get("queues")
    if not isinstance(queues, dict) or not queues:
        continue
    if target.get("home_base") != str(home_root):
        raise SystemExit(
            f"target {target_name!r} does not use expected home_base {home_root}"
        )
    if not name_re.fullmatch(target_name):
        raise SystemExit(f"invalid target name: {target_name!r}")
    workspaces = home_root / target_name / "workspaces"
    for path in (workspaces, workspaces / "shared", workspaces / "agents"):
        print(path)
    for queue_name, queue in sorted(queues.items()):
        if not name_re.fullmatch(queue_name):
            raise SystemExit(f"invalid queue name: {queue_name!r}")
        environments = queue.get("environments")
        if not isinstance(environments, dict):
            continue
        for env_name in sorted(environments):
            if not name_re.fullmatch(env_name):
                raise SystemExit(f"invalid environment name: {env_name!r}")
            print(
                home_root
                / target_name
                / "queues"
                / queue_name
                / "environments"
                / env_name
            )
PYCONFIGENVS
)
    [ "${#env_dirs[@]}" -gt 0 ] \
        || die "rendered config has no queue-local environments to provision"
    local route_group
    route_group="$(id -gn "$ROUTE_USER")"
    for dir in "${env_dirs[@]}"; do
        sudo install -d -o "$ROUTE_USER" -g "$route_group" -m 0700 "$dir"
    done
    for dir in "${env_dirs[@]}"; do
        sudo -u "$ROUTE_USER" test -d "$dir" \
            || die "required directory missing: $dir"
        sudo -u "$ROUTE_USER" test -w "$dir" \
            || die "route user ${ROUTE_USER} cannot write ${dir}"
    done
}

log "rendering runtime-only gateway configuration"
if [ "$HOST_KEY_MODE" = "secured" ]; then
    # The prebuild helper resolves the environment through config v2, so render
    # placeholder valid pins first and replace them with the real fingerprints.
    render_gateway_config \
        "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA" \
        "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
else
    render_gateway_config "" ""
fi
create_configured_environment_dirs

log "prebuilding ${RUNTIME} runtime environment and container host identity"
PYTHON_BIN="$(command -v python3)"
[ -n "$PYTHON_BIN" ] || die "python3 is not available"
REPO_ROOT="$(cd -- "${SCRIPT_DIR}/../../.." && pwd)"
PREBUILD_PIN="$(as_route_user "$ROUTE_USER" env \
    PYTHONPATH="${REPO_ROOT}/src" \
    "$PYTHON_BIN" "${SCRIPT_DIR}/prebuild_runtime.py" \
    --config-file "${LIVE_GATEWAY}/config.toml" \
    --bundle-source "${REPO_ROOT}/src/compute_mcp/bundles/computemcp-slurm" \
    --public-key-file "${LIVE_SSH}/client/container_client_ed25519.pub" \
    --log-file "${LIVE_LOGS}/prebuild-runtime.log")" || {
    tail -n 80 "${LIVE_LOGS}/prebuild-runtime.log" 2>/dev/null || true
    die "runtime prebuild failed (see ${LIVE_LOGS}/prebuild-runtime.log)"
}
case "$PREBUILD_PIN" in
    SHA256:*) ;;
    *) die "prebuild produced an invalid host key fingerprint: ${PREBUILD_PIN}" ;;
esac
log "prebuilt container host key fingerprint: ${PREBUILD_PIN}"

DIRECT_PREBUILD_PIN="$(as_route_user "$ROUTE_USER" env \
    PYTHONPATH="${REPO_ROOT}/src" \
    "$PYTHON_BIN" - \
    "${LIVE_GATEWAY}/config.toml" \
    "${REPO_ROOT}/src/compute_mcp/bundles/computemcp-slurm" \
    "${LIVE_SSH}/client/container_client_ed25519.pub" \
    "${LIVE_LOGS}/direct-prebuild-runtime.log" \
    "${SCRIPT_DIR}/prebuild_runtime.py" <<'PYDIRECTPREBUILD'
import importlib.util
import os
import subprocess
import sys
from pathlib import Path

from compute_mcp.bundle import environment_settings_for_plan
from compute_mcp.config import load_config
from compute_mcp.slurm_policy import PlanInput, resolve_effective_plan

config_file, bundle_source, public_key_file, log_file, helper_file = (
    Path(value) for value in sys.argv[1:6]
)
spec = importlib.util.spec_from_file_location(
    "live_stack_prebuild_runtime", helper_file
)
if spec is None or spec.loader is None:
    raise SystemExit(f"cannot load prebuild helper: {helper_file}")
helper = importlib.util.module_from_spec(spec)
spec.loader.exec_module(helper)

config = load_config(config_file)
target = config.targets["live_direct"]
snapshot = config.policy_snapshot
if snapshot is None:
    raise SystemExit("config has no policy snapshot")
plan = resolve_effective_plan(
    snapshot,
    PlanInput(
        principal="live",
        target="live_direct",
        kind="private",
        queue="cpu",
        environment="ubuntu",
    ),
    mode="submit",
)
settings = dict(
    environment_settings_for_plan(
        target,
        plan,
        principal=None,
        kind="private",
    )
)
public_key = public_key_file.read_text(encoding="utf-8").strip()
if not public_key:
    raise SystemExit("container public key file is empty")
storage_root = settings["COMPUTEMCP_STORAGE_ROOT"]
home_base = settings["COMPUTEMCP_HOME_BASE"]
settings.update(
    {
        "COMPUTEMCP_JOB_KIND": "private",
        "COMPUTEMCP_CLIENT_ID": "live",
        "COMPUTEMCP_STATE_DIR": f"{storage_root}/live_direct/state",
        "COMPUTEMCP_HOST_HOME": f"{home_base}/shared",
        "COMPUTEMCP_SSH_PUBLIC_KEY": public_key,
        "COMPUTEMCP_BUNDLE_DIR": str(bundle_source),
    }
)
runtime = settings.get("COMPUTEMCP_CONTAINER_RUNTIME")
if runtime not in ("docker", "podman", "apptainer"):
    raise SystemExit(f"unsupported container runtime: {runtime!r}")
image_dir = Path(settings["COMPUTEMCP_IMAGE_DIR"])
if runtime != "apptainer":
    writable = settings.get("COMPUTEMCP_WRITABLE_SANDBOX_DIR")
    print(
        helper._ensure_docker_host_key(
            image_dir, Path(writable) if writable else None
        )
    )
    raise SystemExit(0)
script = bundle_source / "computemcp-container.sh"
if not script.is_file():
    raise SystemExit(f"container helper missing: {script}")
log_file.parent.mkdir(parents=True, exist_ok=True)
env = os.environ.copy()
env.update(settings)
env.setdefault("HOME", str(Path.home()))
with log_file.open("ab") as log:
    result = subprocess.run(
        ["bash", str(script), "build"],
        cwd=str(bundle_source),
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
        check=False,
    )
if result.returncode != 0:
    raise SystemExit(
        f"direct target prebuild failed with exit {result.returncode}; "
        f"see {log_file}"
    )
key_path = image_dir / "identity" / "dropbear_ed25519_host_key"
if not key_path.is_file():
    raise SystemExit(f"protected direct host identity missing: {key_path}")
print(helper._fingerprint_dropbear(key_path))
PYDIRECTPREBUILD
)" || {
    tail -n 80 "${LIVE_LOGS}/direct-prebuild-runtime.log" 2>/dev/null || true
    die "direct target prebuild failed (see ${LIVE_LOGS}/direct-prebuild-runtime.log)"
}
case "$DIRECT_PREBUILD_PIN" in
    SHA256:*) ;;
    *) die "direct prebuild produced an invalid host key fingerprint: ${DIRECT_PREBUILD_PIN}" ;;
esac
log "prebuilt direct container host key fingerprint: ${DIRECT_PREBUILD_PIN}"

build_clean_sif() {
    local template stage clean_digest
    template="$(sudo -u "$ROUTE_USER" find \
        "${LIVE_STORAGE}/live/queues/cpu/environments/ubuntu/images" \
        -mindepth 2 -maxdepth 4 -type d -name sandbox -print -quit 2>/dev/null || true)"
    [ -n "$template" ] || die "prebuilt Apptainer sandbox template not found for clean SIF"
    sudo install -d -o "$ROUTE_USER" -g "$(id -gn "$ROUTE_USER")" -m 0700 \
        "${LIVE_ROOT}/clean"
    sudo rm -rf "${LIVE_ROOT}/clean/stage"
    stage="${LIVE_ROOT}/clean/stage"
    as_route_user "$ROUTE_USER" install -d -m 0700 "$stage"
    as_route_user "$ROUTE_USER" cp -a "$template" "${stage}/sandbox"
    as_route_user "$ROUTE_USER" python3 - "${stage}/sandbox" <<'PYCLEANPREP'
import os
import stat
import sys
from pathlib import Path

root = Path(sys.argv[1])
workspace = root / "computemcp" / "workspace"
workspace.mkdir(parents=True, exist_ok=True)
start = root / ".singularity.d" / "startscript"
text = start.read_text(encoding="utf-8")
old = "/computemcp-identity/dropbear_ed25519_host_key"
new = "/etc/dropbear/dropbear_ed25519_host_key"
if old in text:
    text = text.replace(old, new)
elif new not in text:
    raise SystemExit("clean startscript lacks a recognized host key path")
start.write_text(text, encoding="utf-8")
os.chmod(start, 0o755)
key_dir = root / "etc" / "dropbear"
key_dir.mkdir(parents=True, exist_ok=True)
for stale in key_dir.iterdir():
    if stale.is_file() or stale.is_symlink():
        stale.unlink()
PYCLEANPREP
    log "installing OpenMPI into the clean SIF sandbox"
    if ! as_route_user "$ROUTE_USER" env \
        APPTAINER_TMPDIR="${LIVE_ROOT}/clean/tmp" \
        TMPDIR="${LIVE_ROOT}/clean/tmp" \
        timeout 900 apptainer exec --fakeroot --writable --pwd / \
        --no-mount "home,cwd,hostfs,bind-paths" \
        --bind /etc/resolv.conf:/etc/resolv.conf:ro \
        "${stage}/sandbox" /bin/sh -c \
        'set -eu; export DEBIAN_FRONTEND=noninteractive; apt-get update -qq; apt-get install -y --no-install-recommends openmpi-bin libopenmpi-dev' \
        > "${LIVE_LOGS}/clean-sif-mpi.log" 2>&1; then
        tail -n 100 "${LIVE_LOGS}/clean-sif-mpi.log" >&2 || true
        die "installing OpenMPI into clean SIF sandbox failed (see ${LIVE_LOGS}/clean-sif-mpi.log)"
    fi
    as_route_user "$ROUTE_USER" install -d -m 0755 \
        "${stage}/sandbox/opt/cmcp-live-openmpi/bin"
    as_route_user "$ROUTE_USER" install -m 0755 \
        "${LIVE_MPI_PREFIX}/bin/mpirun" \
        "${stage}/sandbox/opt/cmcp-live-openmpi/bin/mpirun"
    as_route_user "$ROUTE_USER" dropbearkey -t ed25519 \
        -f "${stage}/sandbox/etc/dropbear/dropbear_ed25519_host_key" >/dev/null
    as_route_user "$ROUTE_USER" chmod 600 \
        "${stage}/sandbox/etc/dropbear/dropbear_ed25519_host_key"
    local clean_pub_line
    clean_pub_line="$(as_route_user "$ROUTE_USER" dropbearkey -y \
        -f "${stage}/sandbox/etc/dropbear/dropbear_ed25519_host_key" \
        | grep '^ssh-ed25519 ' | head -n 1 || true)"
    [ -n "$clean_pub_line" ] || die "cannot derive clean SIF host public key"
    CLEAN_HOST_KEY_PIN="$(printf '%s\n' "$clean_pub_line" \
        | ssh-keygen -lf - -E sha256 | awk '{print $2}')"
    case "$CLEAN_HOST_KEY_PIN" in
        SHA256:*) ;;
        *) die "failed to compute clean SIF host key fingerprint: ${CLEAN_HOST_KEY_PIN}" ;;
    esac
    log "clean SIF host key fingerprint: ${CLEAN_HOST_KEY_PIN}"
    log "building prepared clean-root Apptainer SIF (${CLEAN_IMAGE_PATH})"
    if ! as_route_user "$ROUTE_USER" env \
        APPTAINER_TMPDIR="${LIVE_ROOT}/clean/tmp" \
        TMPDIR="${LIVE_ROOT}/clean/tmp" \
        timeout 900 apptainer build --fakeroot "$CLEAN_IMAGE_PATH" \
        "${stage}/sandbox" > "${LIVE_LOGS}/clean-sif.log" 2>&1; then
        tail -n 100 "${LIVE_LOGS}/clean-sif.log" >&2 || true
        die "clean SIF build failed (see ${LIVE_LOGS}/clean-sif.log)"
    fi
    as_route_user "$ROUTE_USER" test -f "$CLEAN_IMAGE_PATH" \
        || die "clean SIF was not created at ${CLEAN_IMAGE_PATH}"
    # The SUID Apptainer --fakeroot build path creates the SIF as root, so the
    # route user cannot chmod it even when the mode is already permissive.
    sudo chmod 0644 "$CLEAN_IMAGE_PATH" \
        || die "cannot set permissions on clean SIF ${CLEAN_IMAGE_PATH}"
    as_route_user "$ROUTE_USER" test -r "$CLEAN_IMAGE_PATH" \
        || die "clean SIF is not readable by route user at ${CLEAN_IMAGE_PATH}"
    clean_digest="$(as_route_user "$ROUTE_USER" sha256sum "$CLEAN_IMAGE_PATH" \
        | awk '{print $1}')"
    [ -n "$clean_digest" ] || die "cannot hash clean SIF ${CLEAN_IMAGE_PATH}"
    CLEAN_IMAGE_DIGEST="sha256:${clean_digest}"
    log "prepared clean SIF digest ${CLEAN_IMAGE_DIGEST}"
    sudo rm -rf "${LIVE_ROOT}/clean/stage" "${LIVE_ROOT}/clean/tmp"
}

if [ "$RUNTIME" = "apptainer" ]; then
    as_route_user "$ROUTE_USER" install -d -m 0700 "${LIVE_ROOT}/clean/tmp"
    build_clean_sif
fi
if [ "$HOST_KEY_MODE" = "secured" ] || [ "$RUNTIME" = "apptainer" ]; then
    render_gateway_config "$PREBUILD_PIN" "$DIRECT_PREBUILD_PIN"
fi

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

GATEWAY_CMD_FILE="${LIVE_GATEWAY}/gateway.cmd"
GATEWAY_PID_FILE="${LIVE_GATEWAY}/gateway.pid"
{
    printf '#!/usr/bin/env bash\n'
    printf 'set -euo pipefail\n'
    printf 'cd %q\n' "$LIVE_ROOT"
    printf 'export COMPUTEMCP_SLURM_CONF=%q\n' "$SLURM_CONF"
    printf 'for token_var in $(compgen -v COMPUTEMCP_LIVE_TOKEN_ 2>/dev/null || true); do\n'
    printf '    [ -z "$token_var" ] || unset "$token_var"\n'
    printf 'done\n'
    printf 'unset COMPUTEMCP_TOKEN\n'
    printf 'exec %q --config %q --state-dir %q --no-console --log-level INFO\n' \
        "$GATEWAY_BIN" "${LIVE_GATEWAY}/config.toml" "$LIVE_STATE"
} > "$GATEWAY_CMD_FILE"
chmod 0700 "$GATEWAY_CMD_FILE"

log "starting computeMCP-gateway on 127.0.0.1:${GATEWAY_PORT}"
(
    cd "$LIVE_ROOT"
    # The gateway authenticates through the hashed token file; the launch
    # wrapper clears plaintext bearer tokens from its process environment.
    exec nohup "$GATEWAY_CMD_FILE"
) > "${LIVE_LOGS}/gateway.log" 2>&1 < /dev/null &
GATEWAY_PID=$!
printf '%s\n' "$GATEWAY_PID" > "$GATEWAY_PID_FILE"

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
