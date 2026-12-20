# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Deterministic offline coverage for Docker GPU device arguments.

The shipped ``computemcp-container.sh`` builds the ``docker create`` argv from
the configured ``COMPUTEMCP_GPU_VENDORS`` list and the device nodes present on
the host.  Real GPU hosts are not available in the offline suite, and the host
``/dev`` must never be touched.  These tests run the shipped script through a
fresh ``docker``/``stat`` PATH stub, using a copy whose device detection paths
(``/dev/kfd``, ``/dev/dri/*``) point at a temporary fake ``/dev`` root while
the emitted Docker flags stay unchanged.  A missing ``--gpus``/device flag is
therefore attributable to the real container script logic, not real hardware.
"""

from __future__ import annotations

import os
import shlex
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
CONTAINER_SCRIPT = (
    REPO / "src" / "compute_mcp" / "bundles" / "computemcp-slurm"
    / "computemcp-container.sh"
)
REAL_STAT = "/usr/bin/stat"
VIDEO_GID = "44"
RENDER_GID = "109"

DOCKER_STUB = r'''#!/usr/bin/env bash
set -euo pipefail
LOG="${DOCKER_STUB_LOG:?}"
printf 'docker %s\n' "$*" >> "$LOG"
CMD="${1:-}"
shift || true
case "$CMD" in
    info) exit 0 ;;
    image) exit 0 ;;
    build) exit 0 ;;
    container)
        # Fresh test state: the container does not exist yet, so the script
        # runs its create path.
        exit 1
        ;;
    create) exit 0 ;;
    cp)
        if [ -n "${DOCKER_STUB_CP_LOG:-}" ] && [ -f "${1:-}" ]; then
            cp -- "$1" "$DOCKER_STUB_CP_LOG"
        fi
        exit 0
        ;;
    *) exit 0 ;;
esac
'''

STAT_STUB = f'''#!/usr/bin/env bash
set -euo pipefail
LAST=""
for ARG in "$@"; do LAST="$ARG"; done
case "$LAST" in
    "$GPU_DEVICE_ROOT/kfd"|"$GPU_DEVICE_ROOT"/dri/card0)
        printf '%s\\n' '{VIDEO_GID}'
        exit 0
        ;;
    "$GPU_DEVICE_ROOT"/dri/renderD128)
        printf '%s\\n' '{RENDER_GID}'
        exit 0
        ;;
esac
exec {REAL_STAT} "$@"
'''


def _test_container_script(tmp_path: Path) -> Path:
    """Copy the shipped script, rewriting only fake device detection paths."""
    text = CONTAINER_SCRIPT.read_text(encoding="utf-8")
    start = text.index("docker_create_container() {")
    end = text.index("docker_endpoint() {", start)
    block = text[start:end]
    replacements = (
        ("[ -c /dev/kfd ]", '[ -c "$GPU_DEVICE_ROOT/kfd" ]'),
        ("stat -c %g /dev/kfd", 'stat -c %g "$GPU_DEVICE_ROOT/kfd"'),
        ("[ -d /dev/dri ]", '[ -d "$GPU_DEVICE_ROOT/dri" ]'),
        (
            "for DEVICE in /dev/dri/*; do",
            'for DEVICE in "$GPU_DEVICE_ROOT"/dri/*; do',
        ),
    )
    for old, new in replacements:
        assert block.count(old) == 1, old
        block = block.replace(old, new, 1)
    script = tmp_path / "computemcp-container.sh"
    script.write_text(text[:start] + block + text[end:], encoding="utf-8")
    return script


def _write_fake_devices(root: Path) -> None:
    root.mkdir()
    (root / "dri").mkdir()
    # Symlinks to /dev/null are character devices for test -c, without
    # creating or modifying anything under the host /dev.
    (root / "kfd").symlink_to("/dev/null")
    (root / "dri" / "card0").symlink_to("/dev/null")
    (root / "dri" / "renderD128").symlink_to("/dev/null")


def _run_build(tmp_path: Path, vendors: str, *, devices: bool):
    case = tmp_path / f"case-{vendors.replace(',', '_') or 'none'}-{'dev' if devices else 'nodev'}"
    case.mkdir()
    stubbin = case / "bin"
    stubbin.mkdir()
    for name, content in (("docker", DOCKER_STUB), ("stat", STAT_STUB)):
        path = stubbin / name
        path.write_text(content, encoding="utf-8")
        path.chmod(0o755)
    device_root = case / "fake-dev"
    if devices:
        _write_fake_devices(device_root)
    else:
        device_root.mkdir()
    script = _test_container_script(case)

    log = case / "docker.log"
    entrypoint_log = case / "entrypoint.log"
    env = dict(os.environ)
    for key in list(env):
        if key.startswith("COMPUTEMCP_") or key in (
            "SLURM_JOB_ID",
            "SLURM_CPUS_ON_NODE",
            "SLURM_JOB_CPUS_PER_NODE",
        ):
            env.pop(key, None)
    env.update(
        {
            "HOME": str(case / "home"),
            "COMPUTEMCP_SYSTEM": "gputest",
            "COMPUTEMCP_STORAGE_ROOT": str(case / "storage"),
            "COMPUTEMCP_CONTAINER_RUNTIME": "docker",
            "COMPUTEMCP_IMAGE": "docker://ubuntu:22.04",
            "COMPUTEMCP_CONTAINER_PORT": "2222",
            "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAATEST fixture@test",
            "COMPUTEMCP_SSH_USER": "ubuntu",
            "COMPUTEMCP_GPU_VENDORS": vendors,
            "PATH": str(stubbin) + os.pathsep + os.environ.get("PATH", ""),
            "GPU_DEVICE_ROOT": str(device_root),
            "DOCKER_STUB_LOG": str(log),
            "DOCKER_STUB_CP_LOG": str(entrypoint_log),
        }
    )
    result = subprocess.run(
        ["bash", str(script), "build"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=case,
    )
    assert result.returncode == 0, (result.returncode, result.stderr)
    create_lines = [
        line
        for line in log.read_text(encoding="utf-8").splitlines()
        if line.startswith("docker create ")
    ]
    assert len(create_lines) == 1, log.read_text(encoding="utf-8")
    argv = shlex.split(create_lines[0])
    entrypoint = entrypoint_log.read_text(encoding="utf-8")
    return argv, result.stderr, entrypoint


def _flag_values(argv: list[str], flag: str) -> list[str]:
    return [
        argv[index + 1]
        for index, token in enumerate(argv[:-1])
        if token == flag
    ]


def test_docker_amd_vendor_exposes_kfd_dri_and_video_render_groups(tmp_path):
    argv, stderr, entrypoint = _run_build(tmp_path, "amd", devices=True)

    assert "--gpus" not in argv
    assert _flag_values(argv, "--device") == [
        "/dev/kfd",
        "/dev/dri:/dev/dri",
    ]
    assert _flag_values(argv, "--security-opt") == ["seccomp=unconfined"]
    groups = _flag_values(argv, "--group-add")
    assert sorted(groups) == sorted([VIDEO_GID, RENDER_GID])
    assert "absent; skipping" not in stderr
    # The generated in-container entrypoint maps host GPU device groups,
    # including NVIDIA nodes, for SSH session users.
    assert "for DEVICE in /dev/kfd /dev/dri/* /dev/nvidia*; do" in entrypoint


def test_docker_amd_vendor_without_devices_skips_flags_with_warning(tmp_path):
    argv, stderr, _entrypoint = _run_build(tmp_path, "amd", devices=False)

    assert "--gpus" not in argv
    assert "--device" not in argv
    assert "--security-opt" not in argv
    assert "--group-add" not in argv
    assert (
        "AMD selected but /dev/kfd is absent on this host; skipping it."
    ) in stderr
    assert (
        "AMD/Intel selected but /dev/dri is absent on this host; skipping it."
    ) in stderr


def test_docker_nvidia_vendor_uses_gpus_all_and_leaves_nvidia_nodes_to_runtime(
    tmp_path,
):
    argv, _stderr, entrypoint = _run_build(tmp_path, "nvidia", devices=False)

    assert _flag_values(argv, "--gpus") == ["all"]
    assert "--device" not in argv
    assert "--security-opt" not in argv
    assert "--group-add" not in argv
    # Docker's NVIDIA runtime injects /dev/nvidia* from --gpus; the start
    # command must not hard-code host device paths.
    assert not any("/dev/nvidia" in token for token in argv)
    assert "for DEVICE in /dev/kfd /dev/dri/* /dev/nvidia*; do" in entrypoint


def test_docker_mixed_vendor_keeps_deterministic_both_flag_sets(tmp_path):
    argv, stderr, _entrypoint = _run_build(
        tmp_path, "nvidia,amd", devices=True
    )

    assert _flag_values(argv, "--gpus") == ["all"]
    assert _flag_values(argv, "--device") == [
        "/dev/kfd",
        "/dev/dri:/dev/dri",
    ]
    assert sorted(_flag_values(argv, "--group-add")) == sorted(
        [VIDEO_GID, RENDER_GID]
    )
    assert "absent; skipping" not in stderr
