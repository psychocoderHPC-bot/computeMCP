# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Deterministic offline coverage for Docker GPU device arguments.

The shipped ``computemcp-container.sh`` builds the ``docker create`` argv from
the configured ``COMPUTEMCP_GPU_VENDORS`` list and the device nodes present on
the host.  Real GPU hosts are not available in the offline suite, and the host
``/dev`` must never be touched.  These tests run the shipped script through a
fresh ``docker``/``stat`` PATH stub, using a copy whose device detection paths
(``/dev/kfd``, ``/dev/dri/*``, ``/dev/nvidia*``) point at a temporary fake
``/dev`` root while the emitted Docker flags stay unchanged.  A missing
``--gpus``/device flag is therefore attributable to the real container script
logic, not real hardware.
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
NVIDIA_GID = "151"
NVIDIA_CTL_GID = "152"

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
    "$GPU_DEVICE_ROOT/nvidia0")
        printf '%s\\n' '{NVIDIA_GID}'
        exit 0
        ;;
    "$GPU_DEVICE_ROOT/nvidiactl")
        printf '%s\\n' '{NVIDIA_CTL_GID}'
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
        (
            "for DEVICE in /dev/nvidia*; do",
            'for DEVICE in "$GPU_DEVICE_ROOT"/nvidia*; do',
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
    (root / "nvidia0").symlink_to("/dev/null")
    (root / "nvidiactl").symlink_to("/dev/null")


def _run_build(
    tmp_path: Path,
    vendors: str,
    *,
    devices: bool,
    runtime: str = "docker",
    extra_env: dict[str, str] | None = None,
):
    case = tmp_path / f"case-{vendors.replace(',', '_') or 'none'}-{'dev' if devices else 'nodev'}"
    case.mkdir()
    stubbin = case / "bin"
    stubbin.mkdir()
    engine_stub = DOCKER_STUB.replace("docker %s", f"{runtime} %s")
    for name, content in ((runtime, engine_stub), ("stat", STAT_STUB)):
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
            "COMPUTEMCP_CONTAINER_RUNTIME": runtime,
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
    if extra_env:
        env.update(extra_env)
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
        if line.startswith(f"{runtime} create ")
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


def test_docker_nvidia_vendor_adds_device_groups_for_nvidia_nodes(tmp_path):
    argv, _stderr, _entrypoint = _run_build(tmp_path, "nvidia", devices=True)

    assert _flag_values(argv, "--gpus") == ["all"]
    assert "--device" not in argv
    assert "--security-opt" not in argv
    assert sorted(_flag_values(argv, "--group-add")) == sorted(
        [NVIDIA_GID, NVIDIA_CTL_GID]
    )
    assert not any("/dev/nvidia" in token for token in argv)


def test_podman_gets_nvidia_nodes_through_cdi_without_host_groups(tmp_path):
    argv, _stderr, _entrypoint = _run_build(
        tmp_path, "nvidia", devices=True, runtime="podman"
    )

    assert _flag_values(argv, "--device") == ["nvidia.com/gpu=all"]
    # A host group has no meaning in the user namespace of rootless Podman.
    assert "--group-add" not in argv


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
        [VIDEO_GID, RENDER_GID, NVIDIA_GID, NVIDIA_CTL_GID]
    )
    assert "absent; skipping" not in stderr


def test_docker_interactive_forwards_vendor_visibility_env(tmp_path):
    expected = {
        "CUDA_VISIBLE_DEVICES": "0",
        "HIP_VISIBLE_DEVICES": "1",
        "ROCR_VISIBLE_DEVICES": "0",
        "GPU_DEVICE_ORDINAL": "0",
        "ZE_AFFINITY_MASK": "0",
        "ONEAPI_DEVICE_SELECTOR": "level_zero:0",
        "SYCL_DEVICE_FILTER": "opencl:gpu",
    }
    argv, _stderr, _entrypoint = _run_build(
        tmp_path, "nvidia,amd", devices=True, extra_env=expected
    )
    env_values = _flag_values(argv, "--env")
    for key, value in expected.items():
        assert f"{key}={value}" in env_values, (key, env_values)


FAKE_ACCOUNT_TOOL = r'''#!/usr/bin/env python3
import os
import sys
from pathlib import Path

state = Path(os.environ["FAKE_ACCOUNT_STATE"])
tool = Path(sys.argv[0]).name
args = sys.argv[1:]
with (state / "calls.log").open("a", encoding="utf-8") as log:
    log.write(tool + (" " + " ".join(args) if args else "") + "\n")


def lines(name):
    path = state / name
    try:
        return path.read_text(encoding="utf-8").splitlines()
    except FileNotFoundError:
        return []


def write_lines(name, values):
    (state / name).write_text(
        "".join(line + "\n" for line in values), encoding="utf-8"
    )


def passwd_rows():
    return [line.split(":") for line in lines("passwd") if line]


def group_rows():
    return [line.split(":") for line in lines("group") if line]


def find_user(key):
    for row in passwd_rows():
        if row[0] == key or (key.isdigit() and row[2] == key):
            return row
    return None


def find_group(key):
    for row in group_rows():
        if row[0] == key or (key.isdigit() and row[2] == key):
            return row
    return None


if tool == "getent":
    if len(args) >= 2 and args[0] in ("passwd", "group"):
        row = find_user(args[1]) if args[0] == "passwd" else find_group(args[1])
        if row is not None:
            print(":".join(row))
            raise SystemExit(0)
    raise SystemExit(2)

if tool == "id":
    if args == ["-G"]:
        print("0")
        raise SystemExit(0)
    if len(args) == 2 and args[0] in ("-u", "-g"):
        row = find_user(args[1])
        if row is None:
            raise SystemExit(1)
        print(row[2] if args[0] == "-u" else row[3])
        raise SystemExit(0)
    raise SystemExit(2)

if tool == "groupadd":
    gid = name = None
    index = 0
    while index < len(args):
        if args[index] == "--gid":
            gid = args[index + 1]
            index += 2
        else:
            name = args[index]
            index += 1
    if find_group(gid) or find_group(name):
        print("groupadd: group exists", file=sys.stderr)
        raise SystemExit(9)
    rows = lines("group")
    rows.append(f"{name}:x:{gid}:")
    write_lines("group", rows)
    raise SystemExit(0)

if tool == "useradd":
    uid = gid = home = shell = name = None
    index = 0
    while index < len(args):
        arg = args[index]
        if arg == "--uid":
            uid = args[index + 1]
            index += 2
        elif arg == "--gid":
            gid = args[index + 1]
            index += 2
        elif arg == "--home-dir":
            home = args[index + 1]
            index += 2
        elif arg == "--shell":
            shell = args[index + 1]
            index += 2
        elif arg == "--no-create-home":
            index += 1
        elif arg.startswith("-"):
            index += 1
        else:
            name = arg
            index += 1
    if find_user(name) or find_user(uid):
        print("useradd: account or uid exists", file=sys.stderr)
        raise SystemExit(9)
    if find_group(gid) is None:
        print("useradd: group does not exist", file=sys.stderr)
        raise SystemExit(6)
    rows = lines("passwd")
    rows.append(
        f"{name}:x:{uid}:{gid}:{name}:{home or '/home/' + name}:"
        f"{shell or '/bin/sh'}"
    )
    write_lines("passwd", rows)
    raise SystemExit(0)

if tool == "usermod":
    options = {
        "--login": None,
        "--uid": None,
        "--gid": None,
        "--home": None,
        "--shell": None,
        "--password": None,
        "--groups": None,
    }
    user = None
    index = 0
    while index < len(args):
        arg = args[index]
        if arg in options:
            options[arg] = args[index + 1]
            index += 2
        elif arg.startswith("-"):
            index += 1
        else:
            user = arg
            index += 1
    rows = passwd_rows()
    target = next(
        (idx for idx, row in enumerate(rows) if row[0] == user), None
    )
    if target is None:
        print("usermod: user does not exist", file=sys.stderr)
        raise SystemExit(6)
    row = rows[target]
    if options["--login"]:
        new_name = options["--login"]
        if new_name != user and find_user(new_name):
            print("usermod: account exists", file=sys.stderr)
            raise SystemExit(6)
        row[0] = new_name
    if options["--uid"]:
        new_uid = options["--uid"]
        if any(
            idx != target and other[2] == new_uid
            for idx, other in enumerate(rows)
        ):
            print("usermod: uid is in use", file=sys.stderr)
            raise SystemExit(6)
        row[2] = new_uid
    if options["--gid"]:
        new_gid = options["--gid"]
        if find_group(new_gid) is None:
            print("usermod: group does not exist", file=sys.stderr)
            raise SystemExit(6)
        row[3] = new_gid
    if options["--home"]:
        row[5] = options["--home"]
    if options["--shell"]:
        row[6] = options["--shell"]
    rows[target] = row
    write_lines("passwd", [":".join(entry) for entry in rows])
    raise SystemExit(0)

raise SystemExit(2)
'''


def _entrypoint_from_build(tmp_path: Path) -> str:
    _argv, _stderr, entrypoint = _run_build(tmp_path, "", devices=False)
    return entrypoint


def _run_entrypoint_fix_groups(
    tmp_path: Path,
    entrypoint: str,
    *,
    passwd: list[str],
    groups: list[str],
    uid: int,
    gid: int,
):
    case = tmp_path / "entrypoint-case"
    case.mkdir()
    state = case / "state"
    state.mkdir()
    (state / "passwd").write_text(
        "".join(line + "\n" for line in passwd), encoding="utf-8"
    )
    (state / "group").write_text(
        "".join(line + "\n" for line in groups), encoding="utf-8"
    )
    stubbin = case / "bin"
    stubbin.mkdir()
    tool = stubbin / "fake-account-tool"
    tool.write_text(FAKE_ACCOUNT_TOOL, encoding="utf-8")
    tool.chmod(0o755)
    for name in ("getent", "id", "usermod", "useradd", "groupadd"):
        (stubbin / name).symlink_to(tool)
    script = case / "entrypoint"
    script.write_text(entrypoint, encoding="utf-8")
    env = dict(os.environ)
    env.update(
        {
            "PATH": str(stubbin) + os.pathsep + os.environ.get("PATH", ""),
            "FAKE_ACCOUNT_STATE": str(state),
            "AGENT_UID": str(uid),
            "AGENT_GID": str(gid),
            "SSH_USER": "ubuntu",
            "CONTAINER_PORT": "2222",
        }
    )
    result = subprocess.run(
        ["bash", str(script), "--fix-groups"],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
        cwd=case,
    )
    calls_path = state / "calls.log"
    calls = (
        calls_path.read_text(encoding="utf-8").splitlines()
        if calls_path.exists()
        else []
    )
    return (
        result,
        calls,
        (state / "passwd").read_text(encoding="utf-8"),
        (state / "group").read_text(encoding="utf-8"),
    )


def test_docker_entrypoint_adjusts_existing_account_uid_and_gid(tmp_path):
    entrypoint = _entrypoint_from_build(tmp_path)

    result, calls, passwd, group = _run_entrypoint_fix_groups(
        tmp_path,
        entrypoint,
        passwd=[
            "root:x:0:0:root:/root:/bin/bash",
            "ubuntu:x:1000:1000:Ubuntu:/home/ubuntu:/bin/bash",
        ],
        groups=["root:x:0:", "ubuntu:x:1000:"],
        uid=1003,
        gid=1004,
    )

    assert result.returncode == 0, result.stderr
    assert (
        "ubuntu:x:1003:1004:Ubuntu:/home/ubuntu:"
        "/usr/local/bin/computemcp-shell" in passwd
    )
    assert "computemcp-1004:x:1004:" in group
    assert "usermod --uid 1003 ubuntu" in calls
    assert any(
        call.startswith("usermod --gid 1004 ") and call.endswith(" ubuntu")
        for call in calls
    )
    # The bind-mounted home and SSH files still receive the host home UID/GID.
    assert 'chown "$AGENT_UID:$AGENT_GID" "$CONTAINER_HOME"' in entrypoint
    assert '"$CONTAINER_HOME/.ssh/authorized_keys"' in entrypoint


def test_docker_entrypoint_refuses_uid_conflict_with_other_account(tmp_path):
    entrypoint = _entrypoint_from_build(tmp_path)

    result, calls, passwd, _group = _run_entrypoint_fix_groups(
        tmp_path,
        entrypoint,
        passwd=[
            "root:x:0:0:root:/root:/bin/bash",
            "ubuntu:x:1000:1000:Ubuntu:/home/ubuntu:/bin/bash",
            "builder:x:1003:1003:Builder:/home/builder:/bin/bash",
        ],
        groups=["root:x:0:", "ubuntu:x:1000:", "builder:x:1003:"],
        uid=1003,
        gid=1004,
    )

    assert result.returncode != 0
    assert "already used by account 'builder'" in result.stderr
    assert "container_user" in result.stderr
    assert "ubuntu:x:1000:1000:" in passwd
    assert not any(call.startswith("usermod") for call in calls)
    assert not any(call.startswith("groupadd") for call in calls)


def test_docker_entrypoint_reuses_existing_target_gid_group(tmp_path):
    entrypoint = _entrypoint_from_build(tmp_path)

    result, calls, passwd, _group = _run_entrypoint_fix_groups(
        tmp_path,
        entrypoint,
        passwd=[
            "root:x:0:0:root:/root:/bin/bash",
            "ubuntu:x:1000:1000:Ubuntu:/home/ubuntu:/bin/bash",
        ],
        groups=[
            "root:x:0:",
            "ubuntu:x:1000:",
            "hostgroup:x:1004:",
        ],
        uid=1003,
        gid=1004,
    )

    assert result.returncode == 0, result.stderr
    assert (
        "ubuntu:x:1003:1004:Ubuntu:/home/ubuntu:"
        "/usr/local/bin/computemcp-shell" in passwd
    )
    assert not any(call.startswith("groupadd --gid 1004 ") for call in calls)


def test_docker_entrypoint_renames_existing_target_uid_account(tmp_path):
    entrypoint = _entrypoint_from_build(tmp_path)

    result, calls, passwd, group = _run_entrypoint_fix_groups(
        tmp_path,
        entrypoint,
        passwd=[
            "root:x:0:0:root:/root:/bin/bash",
            "builder:x:1003:2000:Builder:/home/builder:/bin/bash",
        ],
        groups=["root:x:0:", "builder:x:2000:"],
        uid=1003,
        gid=1004,
    )

    assert result.returncode == 0, result.stderr
    assert (
        "ubuntu:x:1003:1004:Builder:/home/ubuntu:"
        "/usr/local/bin/computemcp-shell" in passwd
    )
    assert "ubuntu:x:1004:" in group
    assert "usermod --login ubuntu builder" in calls
    assert not any(call.startswith("usermod --uid") for call in calls)


def test_docker_entrypoint_is_idempotent_after_uid_adjustment(tmp_path):
    entrypoint = _entrypoint_from_build(tmp_path)

    result, calls, passwd, group = _run_entrypoint_fix_groups(
        tmp_path,
        entrypoint,
        passwd=[
            "root:x:0:0:root:/root:/bin/bash",
            "ubuntu:x:1003:1004:Ubuntu:/home/ubuntu:"
            "/usr/local/bin/computemcp-shell",
        ],
        groups=["root:x:0:", "ubuntu:x:1000:", "computemcp-1004:x:1004:"],
        uid=1003,
        gid=1004,
    )

    assert result.returncode == 0, result.stderr
    assert "ubuntu:x:1003:1004:Ubuntu:/home/ubuntu:" in passwd
    assert "computemcp-1004:x:1004:" in group
    assert not any(call.startswith("usermod --uid") for call in calls)
    assert not any(call.startswith("groupadd --gid 1004 ") for call in calls)
