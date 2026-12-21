#!/usr/bin/env bash
# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
#
# Install Apptainer 1.6.1 on Ubuntu 24.04 x86_64 with pinned SHA-256 checksums.
# Fails visibly when the host is unsupported or the package does not work.

set -euo pipefail

APPTAINER_VERSION="1.6.1"
APPTAINER_URL="https://github.com/apptainer/apptainer/releases/download/v${APPTAINER_VERSION}"
APPTAINER_DEB="apptainer_${APPTAINER_VERSION}_amd64.deb"
APPTAINER_SHA256="e1354c1906e464874c569f1403d9cca52d9e829abd10238344910a4b493e3586"
APPTAINER_SUID_DEB="apptainer-suid_${APPTAINER_VERSION}_amd64.deb"
APPTAINER_SUID_SHA256="58b88438a43b6e5104d9163caed7e33471cbc3bb97c733792facab3a56e6e033"

die() {
    printf '[install-apptainer] ERROR: %s\n' "$*" >&2
    exit 1
}

log() {
    printf '[install-apptainer] %s\n' "$*"
}

[ "$(id -u)" -ne 0 ] || die "run this script as the non-root CI user; it uses sudo"
sudo -n true || die "passwordless sudo is required to install Apptainer"

if [ ! -r /etc/os-release ]; then
    die "/etc/os-release is missing; cannot verify Ubuntu 24.04"
fi
# shellcheck disable=SC1091
. /etc/os-release
[ "${ID:-}" = "ubuntu" ] || die "unsupported distribution '${ID:-unknown}'; expected Ubuntu 24.04"
[ "${VERSION_ID:-}" = "24.04" ] || die "unsupported Ubuntu version '${VERSION_ID:-unknown}'; expected 24.04"
[ "$(dpkg --print-architecture)" = "amd64" ] || die "unsupported architecture '$(dpkg --print-architecture)'; official pinned packages require amd64"

DEB_DIR="${1:-/tmp/cmcp-live-apptainer-debs}"
sudo install -d -m 0755 "$DEB_DIR"
sudo chown "$(id -u):$(id -g)" "$DEB_DIR"

fetch_verified() {
    local name="$1"
    local expected="$2"
    local destination="${DEB_DIR}/${name}"
    if [ ! -f "$destination" ] || [ "$(sha256sum "$destination" | awk '{print $1}')" != "$expected" ]; then
        log "downloading ${name}"
        curl -fsSL --retry 4 --retry-delay 2 --connect-timeout 20 \
            -o "${destination}.tmp" "${APPTAINER_URL}/${name}"
        local actual
        actual="$(sha256sum "${destination}.tmp" | awk '{print $1}')"
        if [ "$actual" != "$expected" ]; then
            rm -f "${destination}.tmp"
            die "checksum mismatch for ${name}: expected ${expected}, got ${actual}"
        fi
        mv -f "${destination}.tmp" "$destination"
    fi
    log "verified ${name} ${expected}"
}

fetch_verified "$APPTAINER_DEB" "$APPTAINER_SHA256"
fetch_verified "$APPTAINER_SUID_DEB" "$APPTAINER_SUID_SHA256"

log "installing runtime dependencies"
sudo apt-get update -qq
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    squashfs-tools \
    fuse3 \
    e2fsprogs \
    uidmap \
    fakeroot \
    libseccomp2

log "installing Apptainer ${APPTAINER_VERSION} (setuid package)"
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y \
    "${DEB_DIR}/${APPTAINER_DEB}"
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y \
    "${DEB_DIR}/${APPTAINER_SUID_DEB}"

# Apptainer fakeroot uses root-mapped unprivileged user namespaces. Ubuntu 24.04
# ships an AppArmor restriction that can deny that path on unconfined CI jobs;
# relax it when the sysctl exists (ephemeral GitHub-hosted runner only).
for sysctl_key in kernel.apparmor_restrict_unprivileged_userns kernel.unprivileged_userns_clone; do
    if [ -e "/proc/sys/${sysctl_key//./\/}" ]; then
        sudo sysctl -w "${sysctl_key}=0" >/dev/null 2>&1 || true
    fi
done
if [ -e /proc/sys/kernel/unprivileged_userns_clone ]; then
    sudo sysctl -w kernel.unprivileged_userns_clone=1 >/dev/null 2>&1 || true
fi

command -v apptainer >/dev/null 2>&1 || die "apptainer binary missing after install"
version_output="$(apptainer --version 2>&1)" || die "apptainer --version failed: ${version_output}"
printf '%s\n' "$version_output"
case "$version_output" in
    *"${APPTAINER_VERSION}"*) ;;
    *) die "unexpected apptainer version: ${version_output}" ;;
esac

log "Apptainer ${APPTAINER_VERSION} installed and checksum-verified"
