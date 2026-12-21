#!/usr/bin/env python3
# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Pre-build the live runtime environment and print its host-key fingerprint.

The managed queue environment pins its container SSH host key before any job
is admitted.  Apptainer builds the shared environment generation and derives
the fingerprint from the protected Dropbear identity key; Docker persists an
ed25519 OpenSSH host key in the same protected per-generation identity
directory, which job containers bind read-only into `/run/computemcp-identity`.
"""

from __future__ import annotations

import argparse
import fcntl
import os
import stat
import subprocess
import sys
import tempfile
from pathlib import Path


def _check_regular(path: Path, mode: int, label: str) -> None:
    try:
        info = os.lstat(path)
    except OSError as exc:
        raise SystemExit(f"{label} is missing or unreadable: {path}: {exc}") from exc
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        raise SystemExit(f"{label} is not a regular file: {path}")
    if info.st_uid != os.getuid():
        raise SystemExit(f"{label} is not owned by the current operator: {path}")
    if stat.S_IMODE(info.st_mode) != mode:
        raise SystemExit(
            f"{label} has unexpected permissions {oct(stat.S_IMODE(info.st_mode))}: {path}"
        )


def _fingerprint_file(path: Path) -> str:
    keygen = subprocess.run(
        ["ssh-keygen", "-lf", str(path), "-E", "sha256"],
        check=True,
        capture_output=True,
        text=True,
    )
    fields = keygen.stdout.split()
    if len(fields) < 2 or not fields[1].startswith("SHA256:"):
        raise SystemExit(
            f"unexpected ssh-keygen fingerprint output for {path}: {keygen.stdout!r}"
        )
    return fields[1]


def _ensure_docker_host_key(image_dir: Path) -> str:
    identity_dir = image_dir / "identity"
    if os.path.islink(image_dir):
        raise SystemExit(f"refusing symlinked image directory: {image_dir}")
    identity_dir.mkdir(parents=True, exist_ok=True)
    if os.path.islink(identity_dir) or not identity_dir.is_dir():
        raise SystemExit(f"invalid protected identity directory: {identity_dir}")
    os.chmod(image_dir, 0o700)
    os.chmod(identity_dir, 0o700)
    key_path = identity_dir / "ssh_host_ed25519_key"
    pub_path = identity_dir / "ssh_host_ed25519_key.pub"
    lock_path = identity_dir / ".ssh_host_key.lock"
    lock_fd = os.open(lock_path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX)
        if not os.path.lexists(key_path):
            stage = Path(tempfile.mkdtemp(prefix=".docker-host-key-", dir=image_dir))
            try:
                os.chmod(stage, 0o700)
                staged_key = stage / "ssh_host_ed25519_key"
                subprocess.run(
                    [
                        "ssh-keygen",
                        "-q",
                        "-t",
                        "ed25519",
                        "-N",
                        "",
                        "-C",
                        "computemcp-docker-host",
                        "-f",
                        str(staged_key),
                    ],
                    check=True,
                    capture_output=True,
                    text=True,
                )
                staged_pub = stage / "ssh_host_ed25519_key.pub"
                os.chmod(staged_key, 0o600)
                os.chmod(staged_pub, 0o644)
                _check_regular(staged_key, 0o600, "generated Docker host key")
                _check_regular(staged_pub, 0o644, "generated Docker host public key")
                os.replace(staged_key, key_path)
                os.replace(staged_pub, pub_path)
            finally:
                for leftover in stage.iterdir():
                    leftover.unlink()
                stage.rmdir()
        elif not os.path.lexists(pub_path):
            result = subprocess.run(
                ["ssh-keygen", "-y", "-f", str(key_path)],
                check=True,
                capture_output=True,
                text=True,
            )
            fd, tmp = tempfile.mkstemp(prefix=".docker-host-pub-", dir=identity_dir)
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as handle:
                    handle.write(result.stdout)
                os.chmod(tmp, 0o644)
                os.replace(tmp, pub_path)
            finally:
                if os.path.exists(tmp):
                    os.unlink(tmp)
        _check_regular(key_path, 0o600, "protected Docker host key")
        _check_regular(pub_path, 0o644, "protected Docker host public key")
        return _fingerprint_file(pub_path)
    finally:
        os.close(lock_fd)


def _fingerprint_dropbear(key_path: Path) -> str:
    _check_regular(key_path, 0o600, "protected Apptainer host key")
    dropbearkey = subprocess.run(
        ["dropbearkey", "-y", "-f", str(key_path)],
        check=True,
        capture_output=True,
        text=True,
    )
    pub_line = next(
        (
            line.strip()
            for line in dropbearkey.stdout.splitlines()
            if line.strip().startswith("ssh-ed25519 ")
        ),
        None,
    )
    if pub_line is None:
        raise SystemExit(
            f"dropbearkey did not print an ssh-ed25519 public key for {key_path}"
        )
    keygen = subprocess.run(
        ["ssh-keygen", "-lf", "-", "-E", "sha256"],
        input=pub_line + "\n",
        check=True,
        capture_output=True,
        text=True,
    )
    fields = keygen.stdout.split()
    if len(fields) < 2 or not fields[1].startswith("SHA256:"):
        raise SystemExit(f"unexpected ssh-keygen fingerprint output: {keygen.stdout!r}")
    return fields[1]


def _settings(config_file: Path, public_key_file: Path, bundle_source: Path) -> dict[str, str]:
    from compute_mcp.bundle import environment_settings_for_plan
    from compute_mcp.config import load_config
    from compute_mcp.slurm_policy import PlanInput, resolve_effective_plan

    config = load_config(config_file)
    target = config.targets["live"]
    snapshot = config.policy_snapshot
    if snapshot is None:
        raise SystemExit("config has no policy snapshot")
    plan = resolve_effective_plan(
        snapshot,
        PlanInput(
            principal="live",
            target="live",
            kind="shared",
            queue="cpu",
            environment="ubuntu",
        ),
        mode="shared_create",
    )
    settings = dict(
        environment_settings_for_plan(
            target,
            plan,
            principal=None,
            kind="shared",
        )
    )
    public_key = public_key_file.read_text(encoding="utf-8").strip()
    if not public_key:
        raise SystemExit("container public key file is empty")
    storage_root = settings["COMPUTEMCP_STORAGE_ROOT"]
    home_base = settings["COMPUTEMCP_HOME_BASE"]
    settings.update(
        {
            "COMPUTEMCP_JOB_KIND": "shared",
            "COMPUTEMCP_CLIENT_ID": "",
            "COMPUTEMCP_STATE_DIR": f"{storage_root}/live/state",
            "COMPUTEMCP_HOST_HOME": f"{home_base}/shared",
            "COMPUTEMCP_SSH_PUBLIC_KEY": public_key,
            "COMPUTEMCP_BUNDLE_DIR": str(bundle_source),
        }
    )
    return settings


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config-file", required=True, type=Path)
    parser.add_argument("--bundle-source", required=True, type=Path)
    parser.add_argument("--public-key-file", required=True, type=Path)
    parser.add_argument("--log-file", required=True, type=Path)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    settings = _settings(args.config_file, args.public_key_file, args.bundle_source)
    runtime = settings.get("COMPUTEMCP_CONTAINER_RUNTIME")
    if runtime not in ("docker", "apptainer"):
        raise SystemExit(f"unsupported container runtime: {runtime!r}")
    image_dir = Path(settings["COMPUTEMCP_IMAGE_DIR"])
    if args.dry_run:
        for key in (
            "COMPUTEMCP_STATE_DIR",
            "COMPUTEMCP_HOST_HOME",
            "COMPUTEMCP_IMAGE_DIR",
            "COMPUTEMCP_CONTAINER_RUNTIME",
        ):
            print(f"{key}={settings[key]}")
        return 0

    if runtime == "docker":
        print(_ensure_docker_host_key(image_dir))
        return 0

    script = args.bundle_source / "computemcp-container.sh"
    if not script.is_file():
        raise SystemExit(f"container helper missing: {script}")
    args.log_file.parent.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env.update(settings)
    env.setdefault("HOME", str(Path.home()))
    with args.log_file.open("ab") as log:
        result = subprocess.run(
            ["bash", str(script), "build"],
            cwd=str(args.bundle_source),
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            check=False,
        )
    if result.returncode != 0:
        raise SystemExit(
            f"Apptainer prebuild failed with exit {result.returncode}; see {args.log_file}"
        )
    key_path = image_dir / "identity" / "dropbear_ed25519_host_key"
    if not key_path.is_file():
        raise SystemExit(f"protected Apptainer host identity missing: {key_path}")
    print(_fingerprint_dropbear(key_path))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
