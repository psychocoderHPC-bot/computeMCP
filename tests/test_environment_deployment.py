# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Queue-local environment deployment tests.

Exercises the real shipped shell helpers and typed helper against fake
container/scheduler harnesses and temporary roots.  Covers isolated
deployments, pin/generation, frozen reattach, hooks/build separation, no side
effects in validation/TEST_ONLY, two accounts, mismatched manifest/SIF
fail-closed, home_base, clients, shared/clean_home, traversal,
persistence/rebuild, clean vs fakeroot, digest/materialize, base unchanged,
private writable isolation and concurrent writer lock.
"""

from __future__ import annotations

import base64
import contextlib
import fcntl
import hashlib
import json
import os
import pathlib
import re
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parent.parent
_TESTS = Path(__file__).resolve().parent
if str(_TESTS) not in sys.path:
    sys.path.insert(0, str(_TESTS))

from test_bundle_v2 import (  # noqa: E402
    _load,
    _plan,
    _validated_settings,
    _write_config,
)

from compute_mcp.bundle import (  # noqa: E402
    deployment_manifest_payload,
    environment_deployment_layout,
    environment_settings_for_plan,
)
from compute_mcp.config import load_config  # noqa: E402

BUNDLE_DIR = _REPO / "src" / "compute_mcp" / "bundles" / "computemcp-slurm"
PROVISION = BUNDLE_DIR / "computemcp-provision.sh"
CONTAINER = BUNDLE_DIR / "computemcp-container.sh"
JOB = BUNDLE_DIR / "computemcp-job.sh"
HELPER = BUNDLE_DIR / "computemcp-slurm-ops.py"

TEST_ONLY_ARGV = [
    "--account=proj",
    "--partition=gpu-q1",
    "--qos=normal",
    "--time=00:10:00",
    "--ntasks-per-node=1",
    "--nodes=1",
    "--gres=gpu:1",
    "--cpus-per-task=24",
    "--mem=64000M",
    "--test-only",
]
TEST_CONSTRAINTS = {
    "account": "proj",
    "partition": "gpu-q1",
    "qos": "normal",
    "time_minutes": 10,
    "nodes": 1,
    "gpus_per_node": 1,
    "cpus_per_node": 24,
    "mem_mib_per_node": 64000,
}
PLAN_DIGEST = "sha256:" + "a" * 64


def _banner_server(path: Path) -> None:
    path.write_text(
        textwrap.dedent(
            """\
            import socket, sys
            port = int(sys.argv[1])
            listener = socket.socket()
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind(("127.0.0.1", port))
            listener.listen(16)
            while True:
                conn, _ = listener.accept()
                try:
                    conn.sendall(b"SSH-2.0-test\\r\\n")
                    conn.settimeout(2)
                    while conn.recv(4096):
                        pass
                except OSError:
                    pass
                finally:
                    conn.close()
            """
        ).lstrip(),
        encoding="utf-8",
    )


def _write_tool(path: Path, body: str) -> None:
    path.write_text(body, encoding="utf-8")
    path.chmod(0o755)


def _make_tools(
    tmp_path: Path,
    *,
    exec_fail: bool = False,
    exec_fail_userns_instance: bool = False,
    build_fail: bool = False,
    configure_fail: bool = False,
    instance_list_fail: bool = False,
    verify_fail: bool = False,
):
    bindir = tmp_path / "fakebin"
    bindir.mkdir(parents=True, exist_ok=True)
    log = tmp_path / "apptainer.log"
    module_log = tmp_path / "module.log"
    banner = tmp_path / "banner_server.py"
    _banner_server(banner)
    _write_tool(
        bindir / "apptainer",
        textwrap.dedent(
            f"""\
            #!/usr/bin/env bash
            set -euo pipefail
            printf 'apptainer %s\\n' "$*" >> {log}
            case "$1" in
              --version) echo "apptainer version 1.3.3"; exit 0 ;;
              build)
                HAS_SANDBOX=0
                SANDBOX_DIR=""
                OUT=""
                SRC=""
                shift
                while [ $# -gt 0 ]; do
                  case "$1" in
                    --sandbox) HAS_SANDBOX=1; SANDBOX_DIR="$2"; shift 2 ;;
                    -*) shift ;;
                    *) if [ -z "$OUT" ]; then OUT="$1"; else SRC="$1"; fi; shift ;;
                  esac
                done
                if [ "$HAS_SANDBOX" = 1 ]; then
                  [ -n "$SANDBOX_DIR" ]
                  mkdir -p "$SANDBOX_DIR/usr/bin" "$SANDBOX_DIR/usr/sbin" \\
                      "$SANDBOX_DIR/usr/lib/openssh" "$SANDBOX_DIR/etc/dropbear" \\
                      "$SANDBOX_DIR/.singularity.d"
                  for rel in usr/bin/fakeroot usr/sbin/dropbear usr/lib/openssh/sftp-server; do
                    printf '#!/bin/sh\\nexit 0\\n' > "$SANDBOX_DIR/$rel"
                    chmod 755 "$SANDBOX_DIR/$rel"
                  done
                  printf 'not-a-real-key\\n' > "$SANDBOX_DIR/etc/dropbear/dropbear_ed25519_host_key"
                  printf 'root:x:0:0:root:/root:/bin/bash\\nubuntu:x:1000:1000:ubuntu:/home/ubuntu:/bin/bash\\n' > "$SANDBOX_DIR/etc/passwd"
                  printf 'root:*:19000:0:99999:7:::\\nubuntu:*:19000:0:99999:7:::\\n' > "$SANDBOX_DIR/etc/shadow"
                  printf 'root:x:0:\\nubuntu:x:1000:\\n' > "$SANDBOX_DIR/etc/group"
                  printf '/bin/sh\\n/bin/bash\\n' > "$SANDBOX_DIR/etc/shells"
                  if [ "{1 if configure_fail else 0}" = 1 ]; then
                    rm -f "$SANDBOX_DIR/usr/bin/fakeroot"
                  fi
                  if [ "{1 if build_fail else 0}" = 1 ]; then exit 3; fi
                  exit 0
                fi
                [ -n "$OUT" ] && [ -n "$SRC" ] || exit 9
                mkdir -p "$(dirname "$OUT")"
                {{
                  printf 'fake-derived-sif-v1\\n'
                  printf 'tree:\\n'
                  (cd "$SRC" && find . -mindepth 1 | LC_ALL=C sort)
                  printf 'key:\\n'
                  cat "$SRC/etc/dropbear/dropbear_ed25519_host_key" 2>/dev/null || true
                  printf '\\nstartscript:\\n'
                  cat "$SRC/.singularity.d/startscript" 2>/dev/null || true
                  printf '\\n'
                }} > "$OUT"
                if [ -n "${{FAKE_APPTAINER_DERIVED_SIF_MODE:-}}" ]; then
                  chmod "$FAKE_APPTAINER_DERIVED_SIF_MODE" "$OUT"
                fi
                if [ -n "${{FAKE_APPTAINER_BUILD_CREATE_IMAGE_DIR:-}}" ]; then
                  mkdir -p "$FAKE_APPTAINER_BUILD_CREATE_IMAGE_DIR"
                fi
                if [ "{1 if build_fail else 0}" = 1 ]; then exit 3; fi
                exit 0 ;;
              exec)
                if [ "{1 if exec_fail else 0}" = 1 ]; then exit 1; fi
                if [ "{1 if exec_fail_userns_instance else 0}" = 1 ] && [[ "$*" == *--userns* ]] && [[ "$*" == *instance://* ]]; then exit 1; fi
                if [[ "$*" == *computemcp-inspect* ]]; then exit 0; fi
                if [ "{1 if verify_fail else 0}" = 1 ] && [[ "$*" == *computemcp-verify-mounts* ]]; then
                  echo "data mount rejected [mount_not_active]: test verification failure" >&2
                  exit 2
                fi
                if [[ "$*" == *dropbearkey* ]]; then
                  for arg in "$@"; do
                    if [[ "$arg" == */sandbox ]] && [ -d "$arg" ]; then
                      mkdir -p "$arg/etc/dropbear"
                      printf 'fresh-derived-host-key\\n' > "$arg/etc/dropbear/dropbear_ed25519_host_key"
                      chmod 600 "$arg/etc/dropbear/dropbear_ed25519_host_key"
                    fi
                  done
                  if [ -n "${{FAKE_APPTAINER_RACE_WRITER:-}}" ]; then
                    printf 'busy\\n' > "$FAKE_APPTAINER_RACE_WRITER"
                    chmod 600 "$FAKE_APPTAINER_RACE_WRITER"
                  fi
                  if [ -n "${{FAKE_APPTAINER_RACE_STAMP:-}}" ]; then
                    sed -E -i 's/"token":"[0-9a-f]{{32}}"/"token":"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"/' "$FAKE_APPTAINER_RACE_STAMP"
                  fi
                  exit 0
                fi
                if [[ "$*" == *"id -u"* ]]; then
                  echo "${{FAKE_APPTAINER_ACCOUNT_UID:-1000}}"
                  exit 0
                fi
                echo 1000
                exit 0 ;;
              instance)
                case "$2" in
                  list) exit {1 if instance_list_fail else 0} ;;
                  start)
                    PORT="$(cat "$COMPUTEMCP_STATE_DIR/runtime/container.port")"
                    nohup python3 "{banner}" "$PORT" >"$COMPUTEMCP_STATE_DIR/runtime/banner.out" 2>&1 </dev/null 9>&- &
                    echo "$!" > "$COMPUTEMCP_STATE_DIR/runtime/banner.pid"
                    exit 0 ;;
                  stop)
                    if [ -f "$COMPUTEMCP_STATE_DIR/runtime/banner.pid" ]; then
                      kill "$(cat "$COMPUTEMCP_STATE_DIR/runtime/banner.pid")" 2>/dev/null || true
                    fi
                    exit 0 ;;
                esac ;;
              *) exit 0 ;;
            esac
            """
        ),
    )
    _write_tool(
        bindir / "module",
        f"#!/usr/bin/env bash\nprintf 'module %s\\n' \"$*\" >> {module_log}\nexit 0\n",
    )
    for tool in ("sbatch", "srun", "squeue", "scancel", "sacct", "sinfo"):
        _write_tool(bindir / tool, "#!/usr/bin/env bash\nexit 0\n")
    return {
        "bindir": bindir,
        "log": log,
        "module_log": module_log,
        "banner": banner,
    }


def _env_for(
    target,
    plan,
    tmp_path: Path,
    tools,
    *,
    job_id: str = "job-1",
    client: str = "alpaka",
    kind: str = "private",
    clean_home: str = "",
    extra: dict | None = None,
):
    settings = environment_settings_for_plan(
        target, plan, principal=client, kind=kind
    )
    storage = settings["COMPUTEMCP_STORAGE_ROOT"]
    state = f"{storage}/{settings['COMPUTEMCP_SYSTEM']}/state/jobs/{job_id}"
    env = dict(os.environ)
    env.update(settings)
    env.update(
        {
            "COMPUTEMCP_STATE_DIR": state,
            "COMPUTEMCP_JOB_ID": job_id,
            "COMPUTEMCP_JOB_KIND": kind,
            "COMPUTEMCP_CLIENT_ID": client if kind == "private" else "",
            "COMPUTEMCP_CLEAN_HOME": clean_home if kind == "private" else "",
            "COMPUTEMCP_NODES": "1",
            "COMPUTEMCP_CPUS_PER_NODE": "12",
            "COMPUTEMCP_GPUS_PER_NODE": "1",
            "COMPUTEMCP_MEMORY_PER_NODE_MIB": "75000",
            "COMPUTEMCP_SBATCH_ARGS": "",
            "COMPUTEMCP_SRUN_ARGS": "",
            "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAATEST fixture@test",
            "COMPUTEMCP_SSH_WAIT_SECONDS": "10",
            "COMPUTEMCP_CONTAINER_PORT": "0",
            "COMPUTEMCP_WAIT_SECONDS": "30",
            "PATH": str(tools["bindir"]) + os.pathsep + os.environ.get("PATH", ""),
        }
    )
    if extra:
        env.update({str(k): str(v) for k, v in extra.items()})
    return env, settings, Path(state)


def _prepare(env, cwd, job_id):
    return subprocess.run(
        ["bash", str(PROVISION), "prepare", job_id],
        capture_output=True,
        text=True,
        timeout=120,
        env=env,
        cwd=cwd,
    )


def _settings_path_from(result) -> Path:
    for line in result.stdout.splitlines():
        if line.startswith("SETTINGS_PATH "):
            return Path(line.split(" ", 1)[1].strip())
    raise AssertionError(result.stdout + result.stderr)


def _start_container(settings_file: Path, env, cwd, *, overrides=None):
    exports = "".join(
        f"export {key}={value!r}; "
        for key, value in (overrides or {}).items()
    )
    return subprocess.run(
        [
            "bash",
            "-c",
            f"source {settings_file}; {exports}exec bash {CONTAINER} start",
        ],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=cwd,
    )


def _kill_banner(state_dir: Path) -> None:
    pidfile = state_dir / "runtime" / "banner.pid"
    if pidfile.exists():
        with contextlib.suppress(OSError, ValueError):
            os.kill(int(pidfile.read_text().strip()), signal.SIGTERM)
    holder = state_dir / "writable-lock.holder.pid"
    if holder.exists():
        with contextlib.suppress(OSError, ValueError):
            os.kill(int(holder.read_text().strip()), signal.SIGTERM)
        for _ in range(100):
            if not holder.exists():
                break
            time.sleep(0.02)
        with contextlib.suppress(OSError):
            holder.unlink()


def _provision_log(path: Path) -> list[str]:
    if not path.exists():
        return []
    return [
        line
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.startswith("ACTION ")
    ]


def _helper_run(bundle_dir: Path, tools_dir: Path, request: dict):
    env = {
        "COMPUTEMCP_SLURM_TOOLS_DIR": str(tools_dir),
        "PATH": "/usr/bin:/bin",
        "LANG": "C",
    }
    proc = subprocess.run(
        [sys.executable, str(bundle_dir / "computemcp-slurm-ops.py")],
        input=json.dumps(request).encode("utf-8"),
        capture_output=True,
        timeout=30,
        env=env,
    )
    assert proc.returncode == 0, (proc.returncode, proc.stdout, proc.stderr)
    lines = [line for line in proc.stdout.splitlines() if line.strip()]
    assert len(lines) == 1, proc.stdout
    return json.loads(lines[0].decode("utf-8"))


# -- validation/TEST_ONLY side-effect freedom + hook separation -----------


def test_helper_inspect_and_test_only_never_run_hooks_build_or_submit(
    tmp_path,
):
    bundle_dir = tmp_path / "bundle"
    shutil.copytree(BUNDLE_DIR, bundle_dir)
    marker = tmp_path / "provision-called"
    (bundle_dir / "computemcp-provision.sh").write_text(
        f"#!/usr/bin/env bash\ntouch {marker}\nexit 0\n", encoding="utf-8"
    )
    (bundle_dir / "computemcp-provision.sh").chmod(0o755)
    tools = tmp_path / "tools"
    tools.mkdir()
    sbatch_log = tmp_path / "sbatch.log"
    for tool in ("sinfo", "sbatch", "srun", "squeue", "scancel", "sacct"):
        if tool == "sbatch":
            body = (
                "#!/bin/sh\n"
                f"printf '%s\\n' \"$*\" >> {sbatch_log}\n"
                "echo 'sbatch: Job validation passed (test-only)'\n"
                "exit 0\n"
            )
        else:
            body = "#!/bin/sh\nexit 0\n"
        _write_tool(tools / tool, body)

    inspect = _helper_run(
        bundle_dir,
        tools,
        {
            "protocol_version": 1,
            "request_id": "req-inspect",
            "op": "INSPECT",
            "kind": "partitions",
            "filters": {
                "partition": None,
                "queue": None,
                "managed_job_id": None,
                "scheduler_id": None,
            },
            "timeout_s": 5,
            "max_output_bytes": 10000,
        },
    )
    assert inspect["status"] == "ok", inspect
    test_only = _helper_run(
        bundle_dir,
        tools,
        {
            "protocol_version": 1,
            "request_id": "req-test",
            "op": "TEST_ONLY",
            "plan_digest": PLAN_DIGEST,
            "renderer_revision": "computemcp-slurm-renderer-v3",
            "sbatch_argv": list(TEST_ONLY_ARGV),
            "sbatch_script": base64.b64encode(b"#!/bin/bash\ntrue\n").decode(
                "ascii"
            ),
            "constraints": dict(TEST_CONSTRAINTS),
            "settings": {"COMPUTEMCP_SRUN_ARGS": ""},
        },
    )
    assert test_only["status"] == "ok", test_only
    assert test_only["code"] == "test_passed"
    assert not marker.exists(), "INSPECT/TEST_ONLY ran the provision bundle"
    assert not (tmp_path / "storage").exists()
    lines = sbatch_log.read_text(encoding="utf-8").splitlines()
    assert len(lines) == 1 and "--test-only" in lines[0], lines
    assert "--parsable" not in lines[0]
    caps = subprocess.run(
        [sys.executable, str(HELPER), "--capabilities"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert caps.returncode == 0
    payload = json.loads(caps.stdout)
    assert payload["environment_support"] is True
    assert payload["protocol_version"] == 1


def test_distinct_login_compute_hooks_apply_only_in_their_stage(
    tmp_path,
):
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, settings, _state = _env_for(target, plan, tmp_path, tools)
    login_marker = tmp_path / "login-hook"
    compute_marker = tmp_path / "compute-hook"
    assert not login_marker.exists() and not compute_marker.exists()
    prepared = _prepare(env, tmp_path, "job-hook")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = _settings_path_from(prepared)
    # Login hook runs on the login prepare stage; compute hook must not.
    assert login_marker.exists()
    assert not compute_marker.exists()
    text = settings_file.read_text(encoding="utf-8")
    assert "COMPUTEMCP_PROVISION_ENV" in text
    assert "COMPUTEMCP_COMPUTE_PROVISION_ENV" in text
    # The settings file round-trips both hooks separately.
    roundtrip = subprocess.run(
        [
            "bash",
            "-c",
            f"source {settings_file}; printf '%s|%s' "
            "\"$COMPUTEMCP_PROVISION_ENV\" \"$COMPUTEMCP_COMPUTE_PROVISION_ENV\"",
        ],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
    )
    assert roundtrip.returncode == 0, roundtrip.stderr
    login_val, compute_val = roundtrip.stdout.split("|", 1)
    assert "login-hook" in login_val and "compute-hook" not in login_val
    assert "compute-hook" in compute_val and "login-hook" not in compute_val
    # Distinct stage paths/build locations for the second queue.
    plan_q2 = _plan(config, queue="q2")
    env_q2, settings_q2, _ = _env_for(target, plan_q2, tmp_path, tools, job_id="job-q2")
    assert settings_q2["COMPUTEMCP_IMAGE_DIR"] != settings["COMPUTEMCP_IMAGE_DIR"]
    assert settings_q2["COMPUTEMCP_BUILD_LOCATION"] == "compute"
    assert "q2-login" in settings_q2["COMPUTEMCP_PROVISION_ENV"]
    assert "login-hook" not in settings_q2["COMPUTEMCP_PROVISION_ENV"]

    # job.sh applies the compute hook (not the login hook) on the compute node.
    # Point COMPUTEMCP_BUNDLE_DIR at a stub container script that fails fast so
    # the script returns immediately after applying the hook lines.
    job_bundle = tmp_path / "job-bundle"
    job_bundle.mkdir()
    _write_tool(job_bundle / "computemcp-container.sh", "#!/usr/bin/env bash\nexit 1\n")
    login_marker.unlink()
    job_settings = tmp_path / "job-settings"
    job_settings.write_text(
        text.rstrip("\n")
        + f"\nexport COMPUTEMCP_BUNDLE_DIR={job_bundle}\n",
        encoding="utf-8",
    )
    job_env = dict(env)
    job_env["SLURM_JOB_ID"] = "12345"
    ran = subprocess.run(
        ["bash", str(JOB), str(job_settings)],
        capture_output=True,
        text=True,
        timeout=30,
        env=job_env,
        cwd=tmp_path,
    )
    assert ran.returncode != 0  # stub container start fails after the hook
    assert compute_marker.exists(), ran.stderr
    assert not login_marker.exists(), "login hook re-ran on the compute node"


# -- home_base, clean_home, shared, traversal, persistence/rebuild ---------


def test_home_base_clean_home_shared_traversal_mount_and_rebuild(tmp_path):
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, settings, state = _env_for(
        target, plan, tmp_path, tools, job_id="home-a", clean_home="benchmarks/run-42"
    )
    prepared = _prepare(env, tmp_path, "home-a")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = _settings_path_from(prepared)
    resolved = subprocess.run(
        ["bash", "-c", f"source {settings_file}; printf '%s' \"$COMPUTEMCP_HOST_HOME\""],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
    )
    assert resolved.returncode == 0, resolved.stderr
    home_path = Path(resolved.stdout)
    expected = (
        tmp_path
        / "homes"
        / "site"
        / "queues"
        / "q1"
        / "environments"
        / "dev"
        / "agents"
        / "alpaka"
        / "benchmarks"
        / "run-42"
    )
    assert home_path == expected.resolve()
    assert home_path.is_dir()
    assert (home_path.stat().st_mode & 0o777) == 0o700
    # Per-client root home keyed by client, not container username.
    assert "developer" not in str(home_path)
    (home_path / "data.txt").write_text("persistent\n", encoding="utf-8")
    # Template/writable layout and manifest exist; home is outside them.
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    assert Path(layout.sandbox_template).is_dir()
    assert Path(layout.private_sandbox).is_dir()
    assert Path(layout.manifest_path).is_file()
    assert layout.home_base not in str(layout.private_sandbox)

    # Mount: the container binds the resolved home at /home/<container_user>
    # and preserves the /root mapping.
    started = _start_container(settings_file, env, tmp_path)
    assert started.returncode == 0, started.stderr
    try:
        log_text = tools["log"].read_text(encoding="utf-8")
        start_line = [
            line for line in log_text.splitlines() if "instance start" in line
        ][-1]
        assert f"{expected.resolve()}:/home/developer" in start_line
        assert f"{expected.resolve()}:/root" in start_line
    finally:
        _kill_banner(settings_file.parent)

    # Shared job uses home_base/shared and rejects clean_home.
    shared_env, shared_settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="home-shared", kind="shared"
    )
    shared_prepared = _prepare(shared_env, tmp_path, "home-shared")
    assert shared_prepared.returncode == 0, shared_prepared.stderr
    shared_file = _settings_path_from(shared_prepared)
    shared_resolved = subprocess.run(
        ["bash", "-c", f"source {shared_file}; printf '%s' \"$COMPUTEMCP_HOST_HOME\""],
        capture_output=True,
        text=True,
        timeout=30,
        env=shared_env,
    )
    assert Path(shared_resolved.stdout) == (
        tmp_path
        / "homes"
        / "site"
        / "queues"
        / "q1"
        / "environments"
        / "dev"
        / "shared"
    ).resolve()
    bad_shared = _prepare(
        {**shared_env, "COMPUTEMCP_CLEAN_HOME": "x"},
        tmp_path,
        "home-shared-bad",
    )
    assert bad_shared.returncode != 0
    assert "CLEAN_HOME" in bad_shared.stderr or "private" in bad_shared.stderr

    # Traversal and symlink escapes are rejected before any hook/container use.
    traversal_env, _, _ = _env_for(
        target, plan, tmp_path, tools, job_id="home-trav", clean_home="../escape"
    )
    traversal = _prepare(traversal_env, tmp_path, "home-trav")
    assert traversal.returncode != 0
    assert ".." in traversal.stderr or "invalid" in traversal.stderr
    outside = tmp_path / "outside"
    outside.mkdir()
    link_parent = (
        tmp_path
        / "homes"
        / "site"
        / "queues"
        / "q1"
        / "environments"
        / "dev"
        / "agents"
        / "alpaka"
    )
    link_parent.mkdir(parents=True, exist_ok=True)
    (link_parent / "link").symlink_to(outside, target_is_directory=True)
    symlink_env, _, _ = _env_for(
        target, plan, tmp_path, tools, job_id="home-link", clean_home="link"
    )
    symlink = _prepare(symlink_env, tmp_path, "home-link")
    assert symlink.returncode != 0
    assert "symlink" in symlink.stderr.lower()

    # Rebuild (new recipe generation) keeps the client's persistent home data.
    _write_config(tmp_path, dev_image="docker://ubuntu:24.04-v2")
    config2 = load_config(path, token_file=str(tmp_path / "tokens.toml"))
    reload_target = config2.targets["site"]
    plan2 = _plan(config2, queue="q1")
    env2, settings2, _ = _env_for(
        reload_target, plan2, tmp_path, tools, job_id="home-a2", clean_home="benchmarks/run-42"
    )
    assert settings2["COMPUTEMCP_IMAGE_DIR"] != settings["COMPUTEMCP_IMAGE_DIR"]
    prepared2 = _prepare(env2, tmp_path, "home-a2")
    assert prepared2.returncode == 0, prepared2.stderr
    assert (home_path / "data.txt").read_text(encoding="utf-8") == "persistent\n"


# -- fakeroot isolation/concurrency + clean SIF strictness ----------------


def test_fakeroot_private_isolation_template_unchanged_and_lock(tmp_path):
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env_a, settings_a, _ = _env_for(target, plan, tmp_path, tools, job_id="fake-a")
    prep_a = _prepare(env_a, tmp_path, "fake-a")
    assert prep_a.returncode == 0, prep_a.stderr
    settings_file_a = _settings_path_from(prep_a)
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    template = Path(layout.sandbox_template)
    writable_a = Path(layout.private_sandbox)
    manifest = Path(layout.manifest_path)
    assert template.is_dir() and writable_a.is_dir()
    assert manifest.is_file()
    manifest_before = manifest.read_bytes()
    template_before = (template / "etc/passwd").read_bytes()
    # Modifications in client A's persistent sandbox never touch the template
    # or another client's sandbox.
    (writable_a / "etc/agent-marker").write_text("A\n", encoding="utf-8")
    env_b, settings_b, _ = _env_for(
        target,
        plan,
        tmp_path,
        tools,
        job_id="fake-b",
        client="restricted",
    )
    prep_b = _prepare(env_b, tmp_path, "fake-b")
    assert prep_b.returncode == 0, prep_b.stderr
    settings_file_b = _settings_path_from(prep_b)
    layout_b = environment_deployment_layout(
        target, "q1", "dev", principal="restricted"
    )
    writable_b = Path(layout_b.private_sandbox)
    assert writable_a != writable_b
    assert not (writable_b / "etc/agent-marker").exists()
    assert not (template / "etc/agent-marker").exists()
    assert (writable_a / "etc/agent-marker").exists()
    assert manifest.read_bytes() == manifest_before
    assert (template / "etc/passwd").read_bytes() == template_before
    # Template was built once; the second prepare only configured a copy.
    builds = [
        line
        for line in tools["log"].read_text().splitlines()
        if line.startswith("apptainer build")
    ]
    assert len(builds) == 1, builds

    # Concurrent writers: while one job holds the writable-sandbox lock a
    # second start for the same client is refused; another client's distinct
    # lock path can start safely.
    lock_path = Path(str(writable_a) + ".lock")
    lock_file = open(lock_path, "a+")
    try:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        refused = _start_container(settings_file_a, env_a, tmp_path)
        assert refused.returncode == 75, (refused.returncode, refused.stderr)
        assert "already in use" in refused.stderr
        started_b = _start_container(settings_file_b, env_b, tmp_path)
        assert started_b.returncode == 0, started_b.stderr
        _kill_banner(settings_file_b.parent)
    finally:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        lock_file.close()
    # Once released the same client's start succeeds on its private copy.
    started_a = _start_container(settings_file_a, env_a, tmp_path)
    assert started_a.returncode == 0, started_a.stderr
    _kill_banner(settings_file_a.parent)
    # The writer marker persists until `stop`; release it to exercise the
    # architecture check below rather than the marker refusal.
    released = subprocess.run(
        [
            "bash",
            "-c",
            (
                f"source {shlex.quote(str(settings_file_a))}; "
                f"exec bash {shlex.quote(str(CONTAINER))} sandbox-marker writer-release"
            ),
        ],
        capture_output=True,
        text=True,
        timeout=30,
        env=env_a,
        cwd=tmp_path,
    )
    assert released.returncode == 0, released.stderr
    # Architecture mismatch is rejected before instance start.
    arch = _start_container(
        settings_file_a,
        env_a,
        tmp_path,
        overrides={
            "COMPUTEMCP_ARCHITECTURE": "aarch64",
            "COMPUTEMCP_NODE_ARCH": "x86_64",
        },
    )
    assert arch.returncode != 0
    assert "architecture" in arch.stderr.lower()


def test_fakeroot_build_failure_is_not_promoted(tmp_path):
    """A failed apptainer build in the conditional staging path must fail.

    ``v2_fakeroot_prepare`` calls ``apptainer_build`` inside ``if !``, where
    bash suppresses errexit for the whole function body.  The build status must
    be checked explicitly, the staged partial sandbox removed, and no image
    generation published even when the failed stub left a complete tree.
    """
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path, build_fail=True)
    env, _settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="build-fail"
    )
    prepared = _prepare(env, tmp_path, "build-fail")
    assert prepared.returncode != 0, (
        prepared.returncode,
        prepared.stdout,
        prepared.stderr,
    )
    assert "Apptainer build failed" in prepared.stderr, prepared.stderr
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    assert not Path(layout.image_dir).exists(), layout.image_dir
    images_dir = Path(layout.image_dir).parent
    assert not images_dir.exists() or not list(images_dir.glob(".staging-*"))


def test_fakeroot_build_unsupported_image_scheme_leaves_no_staging(tmp_path):
    """An unsupported image scheme must fail without leaking ``.staging-*``.

    ``v2_fakeroot_prepare`` invokes ``apptainer_build`` inside ``if !`` and
    cleans up STAGE only when the function returns non-zero.  An early
    ``exit`` terminates the script before that cleanup.
    """
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, _settings, _ = _env_for(
        target,
        plan,
        tmp_path,
        tools,
        job_id="unsupported-image",
        extra={"COMPUTEMCP_IMAGE": "oras://registry.local/example/image:latest"},
    )
    prepared = _prepare(env, tmp_path, "unsupported-image")
    assert prepared.returncode != 0, (
        prepared.returncode,
        prepared.stdout,
        prepared.stderr,
    )
    assert "Apptainer IMAGE must use docker://" in prepared.stderr, prepared.stderr
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    assert not Path(layout.image_dir).exists(), layout.image_dir
    images_dir = Path(layout.image_dir).parent
    assert not images_dir.exists() or not list(images_dir.glob(".staging-*"))


def test_fakeroot_configure_failure_is_not_promoted(tmp_path):
    """A failed apptainer configure in staging removes STAGE and publishes nothing.

    ``v2_fakeroot_prepare`` calls ``apptainer_configure`` inside ``if !``,
    where bash suppresses errexit for the function body.  A Python config
    failure must still return non-zero so the caller removes STAGE and never
    publishes IMAGE_DIR.
    """
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path, configure_fail=True)
    env, _settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="configure-fail"
    )
    prepared = _prepare(env, tmp_path, "configure-fail")
    assert prepared.returncode != 0, (
        prepared.returncode,
        prepared.stdout,
        prepared.stderr,
    )
    assert "Missing executable" in prepared.stderr, prepared.stderr
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    assert not Path(layout.image_dir).exists(), layout.image_dir
    images_dir = Path(layout.image_dir).parent
    assert not images_dir.exists() or not list(images_dir.glob(".staging-*"))


def test_writable_sandbox_lock_blocks_prepare_and_preserves_files(tmp_path):
    """prepare/configure must take <writable>.lock before touching sandbox/home."""
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env_a, _settings_a, _ = _env_for(
        target, plan, tmp_path, tools, job_id="lock-a"
    )
    first = _prepare(env_a, tmp_path, "lock-a")
    assert first.returncode == 0, first.stderr
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    writable = Path(layout.private_sandbox)
    template = Path(layout.sandbox_template)
    host_home = Path(layout.private_home)
    rootfs_files = (
        writable / "etc/passwd",
        writable / ".singularity.d/startscript",
    )
    home_files = (host_home / ".ssh/authorized_keys",)
    protected = tuple(
        item
        for item in rootfs_files + home_files + (template / "etc/passwd",)
        if item.exists()
    )
    assert set(rootfs_files + home_files).issubset(protected)
    snapshot = {item: item.read_bytes() for item in protected}
    lock_path = Path(str(writable) + ".lock")
    lock_file = open(lock_path, "a+")
    try:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        blocked_env, _settings, _ = _env_for(
            target,
            plan,
            tmp_path,
            tools,
            job_id="lock-b",
            extra={"COMPUTEMCP_LOCK_WAIT_SECONDS": "1"},
        )
        blocked = _prepare(blocked_env, tmp_path, "lock-b")
        assert blocked.returncode == 75, (blocked.returncode, blocked.stderr)
        assert "is busy" in blocked.stderr, blocked.stderr
        for item, before in snapshot.items():
            assert item.read_bytes() == before, item

        # The exported held-lock contract used by job.sh skips re-locking.
        held_env, _settings, _ = _env_for(
            target,
            plan,
            tmp_path,
            tools,
            job_id="lock-held",
            extra={"COMPUTEMCP_WRITABLE_LOCK_HELD": "1"},
        )
        held = _prepare(held_env, tmp_path, "lock-held")
        assert held.returncode == 0, held.stderr
    finally:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        lock_file.close()

    normal_env, _settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="lock-c"
    )
    normal = _prepare(normal_env, tmp_path, "lock-c")
    assert normal.returncode == 0, normal.stderr


def test_stale_writable_runtime_contract_is_not_reused(tmp_path):
    """Old writable sandboxes with old wrappers are rejected, not reused."""
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, _settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="contract-a"
    )
    prepared = _prepare(env, tmp_path, "contract-a")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = _settings_path_from(prepared)
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    writable = Path(layout.private_sandbox)
    template = Path(layout.sandbox_template)
    marker = writable / "etc/computemcp/runtime-contract"
    template_marker = template / "etc/computemcp/runtime-contract"
    assert marker.read_text(encoding="utf-8") == "2\n"
    assert template_marker.read_text(encoding="utf-8") == "2\n"
    marker.write_text("1\n", encoding="utf-8")

    started = _start_container(settings_file, env, tmp_path)
    assert started.returncode != 0, (started.returncode, started.stderr)
    assert "runtime contract" in started.stderr, started.stderr
    assert "remove the stale v2 deployment generation" in started.stderr, (
        started.stderr
    )

    second_env, _second_settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="contract-b"
    )
    second_prepare = _prepare(second_env, tmp_path, "contract-b")
    assert second_prepare.returncode != 0, (
        second_prepare.returncode,
        second_prepare.stderr,
    )
    assert "runtime contract" in second_prepare.stderr, second_prepare.stderr
    assert "remove the stale v2 deployment generation" in second_prepare.stderr, (
        second_prepare.stderr
    )
    assert marker.read_text(encoding="utf-8") == "1\n"


def test_old_generation_manifest_rejected_before_reuse(tmp_path):
    """A generation built by an older helper cannot be reused by new settings."""
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, _settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="oldgen-a"
    )
    prepared = _prepare(env, tmp_path, "oldgen-a")
    assert prepared.returncode == 0, prepared.stderr
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    manifest = Path(layout.manifest_path)
    payload = json.loads(manifest.read_text(encoding="utf-8"))
    payload["build_helper_revision"] = "sha256:" + "0" * 64
    manifest.chmod(0o644)
    manifest.write_text(
        json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    manifest.chmod(0o444)
    second_env, _second_settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="oldgen-b"
    )
    second_prepare = _prepare(second_env, tmp_path, "oldgen-b")
    assert second_prepare.returncode != 0, (
        second_prepare.returncode,
        second_prepare.stderr,
    )
    assert "manifest mismatch" in second_prepare.stderr, second_prepare.stderr


def test_direct_start_retains_writable_lock_for_container_lifetime(tmp_path):
    """A direct v2 apptainer start keeps <writable>.lock until the container ends."""
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="live-lock"
    )
    prepared = _prepare(env, tmp_path, "live-lock")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = _settings_path_from(prepared)
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    writable = Path(layout.private_sandbox)
    lock_path = Path(str(writable) + ".lock")
    started = _start_container(settings_file, env, tmp_path)
    assert started.returncode == 0, started.stderr
    try:
        with lock_path.open("a+") as lock:
            with pytest.raises(BlockingIOError):
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        blocked_env, _settings, _ = _env_for(
            target,
            plan,
            tmp_path,
            tools,
            job_id="live-lock-other",
            extra={"COMPUTEMCP_LOCK_WAIT_SECONDS": "1"},
        )
        blocked = _prepare(blocked_env, tmp_path, "live-lock-other")
        assert blocked.returncode == 75, (blocked.returncode, blocked.stderr)
        assert "is busy" in blocked.stderr, blocked.stderr
        second_start = _start_container(settings_file, env, tmp_path)
        assert second_start.returncode == 75, (
            second_start.returncode,
            second_start.stderr,
        )
        assert (
            "already in use" in second_start.stderr
            or "is busy" in second_start.stderr
        ), second_start.stderr
    finally:
        _kill_banner(settings_file.parent)
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        with lock_path.open("a+") as lock:
            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                time.sleep(0.05)
            else:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
                break
    else:
        raise AssertionError("writable lock was not released after container exit")


def test_writable_lock_holder_ignores_container_namespace_pid_file(tmp_path):
    """dropbear.pid is a container PID and must not keep the host lock alive."""
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, _settings, state = _env_for(
        target, plan, tmp_path, tools, job_id="pidns-lock"
    )
    prepared = _prepare(env, tmp_path, "pidns-lock")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = _settings_path_from(prepared)
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    writable = Path(layout.private_sandbox)
    lock_path = Path(str(writable) + ".lock")
    started = _start_container(settings_file, env, tmp_path)
    assert started.returncode == 0, started.stderr
    try:
        runtime = state / "runtime"
        # Simulate a container-namespace PID that collides with this live host
        # process; the holder must not treat that number as a host PID.
        (runtime / "dropbear.pid").write_text(
            f"{os.getpid()}\n", encoding="utf-8"
        )
        banner_pid = int((runtime / "banner.pid").read_text().strip())
        with contextlib.suppress(OSError):
            os.kill(banner_pid, signal.SIGTERM)
        deadline = time.monotonic() + 5.0
        released = False
        while time.monotonic() < deadline:
            with lock_path.open("a+") as lock:
                try:
                    fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    time.sleep(0.05)
                else:
                    fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
                    released = True
                    break
        assert released, "holder kept the lock via container-namespace dropbear.pid"
    finally:
        _kill_banner(state)


def test_writable_lock_holder_keeps_lock_when_instance_list_unobservable(
    tmp_path,
):
    """A dead runtime pid plus an unobservable instance list must fail closed."""
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, _settings, state = _env_for(
        target, plan, tmp_path, tools, job_id="unobservable-lock"
    )
    prepared = _prepare(env, tmp_path, "unobservable-lock")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = _settings_path_from(prepared)
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    writable = Path(layout.private_sandbox)
    lock_path = Path(str(writable) + ".lock")
    started = _start_container(settings_file, env, tmp_path)
    assert started.returncode == 0, started.stderr
    # Start now fails closed on an unclassifiable instance list, so make the
    # list unobservable only after the instance is running.
    _write_tool(
        tools["bindir"] / "apptainer",
        "#!/usr/bin/env bash\n"
        f"printf 'apptainer %s\\n' \"$*\" >> {tools['log']}\n"
        'if [ "$1" = "instance" ] && [ "$2" = "list" ]; then exit 1; fi\n'
        "exit 0\n",
    )
    try:
        runtime = state / "runtime"
        banner_pid = int((runtime / "banner.pid").read_text().strip())
        with contextlib.suppress(OSError):
            os.kill(banner_pid, signal.SIGTERM)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            try:
                os.kill(banner_pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.05)
        # Let the holder run several poll intervals with runtime=False and
        # list=None; it must retain both the lock and the holder pid file.
        time.sleep(2.5)
        holder = state / "writable-lock.holder.pid"
        assert holder.is_file(), "holder exited on an unobservable instance list"
        os.kill(int(holder.read_text().strip()), 0)
        with lock_path.open("a+") as lock:
            with pytest.raises(BlockingIOError):
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    finally:
        _kill_banner(state)
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        with lock_path.open("a+") as lock:
            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                time.sleep(0.05)
            else:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
                break
    else:
        raise AssertionError("writable lock was not released after holder stop")


def test_apptainer_endpoint_reports_published_ephemeral_port(tmp_path):
    """Endpoint action must emit the actual nonzero port published by start."""
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, _settings, state = _env_for(
        target, plan, tmp_path, tools, job_id="endpoint-port"
    )
    prepared = _prepare(env, tmp_path, "endpoint-port")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = _settings_path_from(prepared)
    started = _start_container(settings_file, env, tmp_path)
    assert started.returncode == 0, started.stderr
    try:
        published = int((state / "container.port").read_text().strip())
        assert published > 0
        result = subprocess.run(
            [
                "bash",
                "-c",
                (
                    f"source {shlex.quote(str(settings_file))}; "
                    "export COMPUTEMCP_CONTAINER_PORT=0; "
                    f"exec bash {shlex.quote(str(CONTAINER))} endpoint"
                ),
            ],
            capture_output=True,
            text=True,
            timeout=30,
            env=env,
            cwd=tmp_path,
        )
        assert result.returncode == 0, result.stderr
        assert result.stdout.strip() == f"ENDPOINT 127.0.0.1:{published}"
        assert ":0" not in result.stdout, result.stdout
    finally:
        _kill_banner(state)


def test_v2_docker_build_and_configure_validate_manifest_before_mutation(tmp_path):
    """A mismatched v2 Docker manifest must block before build/configure writes."""
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, settings, _state = _env_for(
        target, plan, tmp_path, tools, job_id="docker-manifest"
    )
    settings = dict(settings)
    settings["COMPUTEMCP_CONTAINER_RUNTIME"] = "docker"
    env["COMPUTEMCP_CONTAINER_RUNTIME"] = "docker"
    layout, payload = _write_manifest_for_settings(
        tmp_path, target, plan, settings, client="alpaka", kind="private"
    )
    host_home = Path(layout.private_home)
    env["COMPUTEMCP_HOST_HOME"] = str(host_home)
    env["COMPUTEMCP_HOME_BASE"] = layout.home_base
    tampered = dict(payload)
    tampered["container_user"] = "wrong-user"
    Path(layout.manifest_path).write_text(
        json.dumps(tampered, sort_keys=True) + "\n", encoding="utf-8"
    )
    build_marker = tmp_path / "docker-build-called"
    create_marker = tmp_path / "docker-create-called"
    log = tmp_path / "docker.log"
    _write_tool(
        tools["bindir"] / "docker",
        "#!/usr/bin/env bash\n"
        f"printf 'docker %s\\n' \"$*\" >> {log}\n"
        'if [ "$1" = build ]; then touch '
        f"{build_marker}; exit 0; fi\n"
        'if [ "$1" = create ]; then touch '
        f"{create_marker}; exit 0; fi\n"
        'if [ "$1" = container ] && [ "$2" = inspect ]; then exit 1; fi\n'
        "exit 0\n",
    )
    built = subprocess.run(
        ["bash", str(CONTAINER), "build"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert built.returncode != 0, built.stderr
    assert "manifest" in built.stderr.lower(), built.stderr
    assert not build_marker.exists(), "docker build ran before manifest validation"
    assert not create_marker.exists(), "docker create ran before manifest validation"
    configured = subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert configured.returncode != 0, configured.stderr
    assert "manifest" in configured.stderr.lower(), configured.stderr
    assert not (host_home / ".ssh").exists(), (
        "configure wrote authorized_keys before manifest validation"
    )
    assert json.loads(Path(layout.manifest_path).read_text()) == tampered


def test_v2_docker_start_and_update_validate_manifest_before_mutation(tmp_path):
    """A mismatched v2 Docker manifest must block start/update before Docker runs."""
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, settings, _state = _env_for(
        target, plan, tmp_path, tools, job_id="docker-manifest-start"
    )
    settings = dict(settings)
    settings["COMPUTEMCP_CONTAINER_RUNTIME"] = "docker"
    env["COMPUTEMCP_CONTAINER_RUNTIME"] = "docker"
    layout, payload = _write_manifest_for_settings(
        tmp_path, target, plan, settings, client="alpaka", kind="private"
    )
    host_home = Path(layout.private_home)
    env["COMPUTEMCP_HOST_HOME"] = str(host_home)
    env["COMPUTEMCP_HOME_BASE"] = layout.home_base
    tampered = dict(payload)
    tampered["container_user"] = "wrong-user"
    Path(layout.manifest_path).write_text(
        json.dumps(tampered, sort_keys=True) + "\n", encoding="utf-8"
    )
    log = tmp_path / "docker.log"
    _write_tool(
        tools["bindir"] / "docker",
        "#!/usr/bin/env bash\n"
        f"printf 'docker %s\\n' \"$*\" >> {log}\n"
        "exit 0\n",
    )
    for action in ("start", "update"):
        log.unlink(missing_ok=True)
        result = subprocess.run(
            ["bash", str(CONTAINER), action],
            capture_output=True,
            text=True,
            timeout=60,
            env=env,
            cwd=tmp_path,
        )
        assert result.returncode != 0, (action, result.returncode, result.stderr)
        assert "manifest" in result.stderr.lower(), result.stderr
        commands = log.read_text().splitlines() if log.exists() else []
        assert commands == ["docker info"], (action, commands)


def test_v2_docker_missing_manifest_fails_closed_before_docker_mutation(tmp_path):
    """A missing v2 Docker manifest must block start/update/run/shell/fingerprint."""
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, settings, _state = _env_for(
        target, plan, tmp_path, tools, job_id="docker-manifest-missing"
    )
    settings = dict(settings)
    settings["COMPUTEMCP_CONTAINER_RUNTIME"] = "docker"
    env["COMPUTEMCP_CONTAINER_RUNTIME"] = "docker"
    layout, _payload = _write_manifest_for_settings(
        tmp_path, target, plan, settings, client="alpaka", kind="private"
    )
    host_home = Path(layout.private_home)
    env["COMPUTEMCP_HOST_HOME"] = str(host_home)
    env["COMPUTEMCP_HOME_BASE"] = layout.home_base
    manifest = Path(layout.manifest_path)
    manifest.unlink()
    log = tmp_path / "docker.log"
    _write_tool(
        tools["bindir"] / "docker",
        "#!/usr/bin/env bash\n"
        f"printf 'docker %s\\n' \"$*\" >> {log}\n"
        'if [ "$1" = container ] && [ "$2" = inspect ]; then exit 1; fi\n'
        "exit 0\n",
    )
    for action in ("start", "update", "run", "shell", "fingerprint"):
        log.unlink(missing_ok=True)
        result = subprocess.run(
            ["bash", str(CONTAINER), action],
            capture_output=True,
            text=True,
            timeout=60,
            env=env,
            cwd=tmp_path,
        )
        assert result.returncode != 0, (action, result.returncode, result.stderr)
        assert "manifest missing" in result.stderr.lower(), (
            action,
            result.stderr,
        )
        commands = log.read_text().splitlines() if log.exists() else []
        assert commands == ["docker info"], (action, commands)
        assert not manifest.exists(), (action, "created missing manifest")
    # Fresh configuration still initializes the deployment manifest.
    configured = subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert configured.returncode == 0, configured.stderr
    assert manifest.is_file()


@pytest.mark.parametrize(
    ("field", "message"),
    [
        ("COMPUTEMCP_BUILD_REVISION", "invalid COMPUTEMCP_BUILD_REVISION"),
        (
            "COMPUTEMCP_BUILD_SETUP_DIGEST",
            "invalid COMPUTEMCP_BUILD_SETUP_DIGEST",
        ),
        (
            "COMPUTEMCP_BUILD_HELPER_REVISION",
            "invalid COMPUTEMCP_BUILD_HELPER_REVISION",
        ),
    ],
)
def test_v2_docker_manifest_write_rejects_trailing_newline_build_identity(
    tmp_path, field, message
):
    """v2_write_manifest must reject trailing-newline build identity fields."""
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, _settings, _state = _env_for(
        target, plan, tmp_path, tools, job_id="manifest-write-nl"
    )
    env["COMPUTEMCP_CONTAINER_RUNTIME"] = "docker"
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    host_home = Path(layout.private_home)
    env["COMPUTEMCP_HOST_HOME"] = str(host_home)
    env["COMPUTEMCP_HOME_BASE"] = layout.home_base
    env[field] = env[field] + "\n"
    _write_tool(
        tools["bindir"] / "docker",
        "#!/usr/bin/env bash\n"
        'if [ "$1" = container ] && [ "$2" = inspect ]; then exit 1; fi\n'
        "exit 0\n",
    )
    configured = subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert configured.returncode != 0, configured.stderr
    assert message in configured.stderr, configured.stderr
    assert not Path(layout.manifest_path).exists()
    assert not (host_home / ".ssh").exists()


@pytest.mark.parametrize(
    ("field", "message"),
    [
        ("COMPUTEMCP_BUILD_REVISION", "invalid COMPUTEMCP_BUILD_REVISION"),
        (
            "COMPUTEMCP_BUILD_SETUP_DIGEST",
            "invalid COMPUTEMCP_BUILD_SETUP_DIGEST",
        ),
        (
            "COMPUTEMCP_BUILD_HELPER_REVISION",
            "invalid COMPUTEMCP_BUILD_HELPER_REVISION",
        ),
    ],
)
def test_v2_docker_manifest_verify_rejects_trailing_newline_build_identity(
    tmp_path, field, message
):
    """v2_verify_manifest must not accept a crafted newline build identity."""
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, settings, _state = _env_for(
        target, plan, tmp_path, tools, job_id="manifest-verify-nl"
    )
    settings = dict(settings)
    settings["COMPUTEMCP_CONTAINER_RUNTIME"] = "docker"
    env["COMPUTEMCP_CONTAINER_RUNTIME"] = "docker"
    settings[field] = settings[field] + "\n"
    env[field] = settings[field]
    layout, _payload = _write_manifest_for_settings(
        tmp_path, target, plan, settings, client="alpaka", kind="private"
    )
    host_home = Path(layout.private_home)
    env["COMPUTEMCP_HOST_HOME"] = str(host_home)
    env["COMPUTEMCP_HOME_BASE"] = layout.home_base
    _write_tool(
        tools["bindir"] / "docker",
        "#!/usr/bin/env bash\n"
        'if [ "$1" = container ] && [ "$2" = inspect ]; then exit 1; fi\n'
        "exit 0\n",
    )
    configured = subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert configured.returncode != 0, configured.stderr
    assert message in configured.stderr, configured.stderr
    assert not (host_home / ".ssh").exists()


def test_prepare_takes_writable_lock_before_home_mutations(tmp_path):
    """A refused prepare must not create or chmod a fresh host-home/clean-home."""
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, _settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="prep-lock"
    )
    first = _prepare(env, tmp_path, "prep-lock")
    assert first.returncode == 0, first.stderr
    settings_file = _settings_path_from(first)
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    writable = Path(layout.private_sandbox)
    lock_path = Path(str(writable) + ".lock")
    fresh_root = tmp_path / "fresh-homes"
    fresh_home = fresh_root / "agents" / "alpaka" / "fresh-clean-home"
    lock_file = open(lock_path, "a+")
    try:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        configured = subprocess.run(
            [
                "bash",
                "-c",
                (
                    f"source {shlex.quote(str(settings_file))}; "
                    f"export COMPUTEMCP_HOST_HOME={shlex.quote(str(fresh_home))}; "
                    "export COMPUTEMCP_LOCK_WAIT_SECONDS=1; "
                    f"exec bash {shlex.quote(str(CONTAINER))} configure"
                ),
            ],
            capture_output=True,
            text=True,
            timeout=60,
            env=env,
            cwd=tmp_path,
        )
        assert configured.returncode == 75, (
            configured.returncode,
            configured.stderr,
        )
        assert "is busy" in configured.stderr, configured.stderr
        assert not fresh_root.exists(), list(fresh_root.rglob("*"))
    finally:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        lock_file.close()


@pytest.mark.parametrize(
    ("environment", "client"),
    [("dev", "restricted"), ("bench", "alpaka")],
)
def test_prepare_takes_generation_lock_before_home_mutations(
    tmp_path, environment, client
):
    """Generation-lock contention must not leave a fresh clean_home tree."""
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1", environment=environment)
    tools = _make_tools(tmp_path)
    seed_env, _settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="gen-seed"
    )
    seeded = _prepare(seed_env, tmp_path, "gen-seed")
    assert seeded.returncode == 0, seeded.stderr
    seed_layout = environment_deployment_layout(
        target, "q1", environment, principal="alpaka"
    )
    lock_path = (
        Path(seed_layout.environment_dir)
        / "images"
        / f".generation-{seed_layout.generation}.lock"
    )
    fresh_root = tmp_path / "generation-fresh-homes"
    fresh_home = fresh_root / "agents" / client / "fresh-clean-home"
    blocked_env, _settings, _ = _env_for(
        target,
        plan,
        tmp_path,
        tools,
        job_id="gen-blocked",
        client=client,
        clean_home="fresh-clean-home",
        extra={
            "COMPUTEMCP_HOME_BASE": str(fresh_root),
            "COMPUTEMCP_LOCK_WAIT_SECONDS": "1",
        },
    )
    lock_file = open(lock_path, "a+")
    try:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        blocked = _prepare(blocked_env, tmp_path, "gen-blocked")
        assert blocked.returncode == 75, (
            blocked.returncode,
            blocked.stderr,
        )
        assert "is busy" in blocked.stderr, blocked.stderr
        assert not fresh_home.exists()
        assert not fresh_root.exists(), list(fresh_root.rglob("*"))
    finally:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        lock_file.close()


def test_clean_sif_materialization_digest_missing_base_unchanged_and_no_downgrade(
    tmp_path,
):
    path, config, target = _load(tmp_path)
    clean_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(tmp_path)
    env, settings, _ = _env_for(
        target, clean_plan, tmp_path, tools, job_id="clean-1"
    )
    builds_before = len(
        [
            line
            for line in (tools["log"].read_text() if tools["log"].exists() else "").splitlines()
            if line.startswith("apptainer build")
        ]
    )
    prepared = _prepare(env, tmp_path, "clean-1")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = _settings_path_from(prepared)
    layout = environment_deployment_layout(
        target, "q1", "bench", principal="alpaka"
    )
    base = Path(layout.clean_image_target)
    manifest = Path(layout.manifest_path)
    writable = Path(layout.private_sandbox)
    source = Path(settings["COMPUTEMCP_CLEAN_IMAGE"])
    assert base.is_file()
    assert base.read_bytes() == source.read_bytes()
    assert (base.stat().st_mode & 0o777) == 0o444
    assert manifest.is_file()
    manifest_payload = json.loads(manifest.read_text(encoding="utf-8"))
    assert manifest_payload["root_mode"] == "clean"
    assert manifest_payload["container_user"] == "runner"
    assert manifest_payload["image_digest"] == settings["COMPUTEMCP_IMAGE_DIGEST"]
    assert manifest_payload["generation"] == layout.generation
    assert not writable.exists(), "clean deployment created a writable sandbox"
    builds_after = len(
        [
            line
            for line in tools["log"].read_text().splitlines()
            if line.startswith("apptainer build")
        ]
    )
    assert builds_after == builds_before, "clean deployment ran a sandbox build"
    base_bytes = base.read_bytes()
    base_mtime = base.stat().st_mtime_ns
    started = _start_container(settings_file, env, tmp_path)
    assert started.returncode == 0, started.stderr
    try:
        start_lines = [
            line
            for line in tools["log"].read_text().splitlines()
            if "instance start" in line
        ]
        clean_line = start_lines[-1]
        assert "--writable-tmpfs" in clean_line
        assert "--fakeroot" in clean_line
        assert " --writable " not in clean_line
        assert f"{layout.clean_image_target}" in clean_line
        assert f"{layout.private_home}:/home/runner" in clean_line
        assert f"{layout.private_home}:/root" in clean_line
    finally:
        _kill_banner(settings_file.parent)
    assert base.read_bytes() == base_bytes
    assert base.stat().st_mtime_ns == base_mtime
    assert not writable.exists()

    # Wrong source digest fails closed before materializing anything.
    source.write_bytes(b"tampered clean sif\n")
    wrong_digest_env, _, _ = _env_for(
        target, clean_plan, tmp_path, tools, job_id="clean-wrong", client="restricted"
    )
    wrong = _prepare(wrong_digest_env, tmp_path, "clean-wrong")
    assert wrong.returncode != 0
    assert "digest mismatch" in wrong.stderr.lower()
    # Missing source artifact fails closed.
    source.unlink()
    missing = _prepare(wrong_digest_env, tmp_path, "clean-missing")
    assert missing.returncode != 0
    assert "missing/unreadable" in missing.stderr.lower() or "missing" in missing.stderr.lower()
    # Restore matching source; tampering the materialized base fails closed and
    # never silently overwrites the immutable base.
    source.write_bytes(base_bytes)
    os.chmod(base, 0o644)
    base.write_bytes(base_bytes + b"tamper")
    os.chmod(base, 0o444)
    tampered_base = _prepare(wrong_digest_env, tmp_path, "clean-base")
    assert tampered_base.returncode != 0
    assert "base" in tampered_base.stderr.lower()
    assert base.read_bytes() == base_bytes + b"tamper"
    # Tampering the manifest fails closed at start/configure.
    source.write_bytes(base_bytes)
    os.chmod(base, 0o644)
    base.write_bytes(base_bytes)
    os.chmod(base, 0o444)
    bad_manifest = dict(manifest_payload)
    bad_manifest["container_user"] = "ubuntu"
    os.chmod(manifest, 0o644)
    manifest.write_text(json.dumps(bad_manifest), encoding="utf-8")
    os.chmod(manifest, 0o444)
    tampered_manifest = _start_container(settings_file, env, tmp_path)
    assert tampered_manifest.returncode != 0
    assert "manifest" in tampered_manifest.stderr.lower()
    # No downgrade: fakeroot settings carrying clean artifacts are rejected by
    # validation; a forged fakeroot start against the existing clean manifest
    # is rejected as a deployment mismatch; clean without a digest is rejected.
    forged = dict(_validated_settings(settings, job_id="clean-1")[0])
    forged["COMPUTEMCP_ROOT_MODE"] = "fakeroot"
    forged["COMPUTEMCP_IMAGE"] = "docker://ubuntu:24.04"
    import compute_mcp.bundle as bundle_module

    with pytest.raises(bundle_module._RequestRejected):
        bundle_module._validate_managed_binding_fields(
            settings=forged,
            settings_path=f"{forged['COMPUTEMCP_STATE_DIR']}/srun-site.settings",
            managed_job_id="clean-1",
        )
    downgrade = dict(forged)
    downgrade["COMPUTEMCP_CLEAN_IMAGE"] = ""
    downgrade["COMPUTEMCP_IMAGE_DIGEST"] = ""
    downgrade["COMPUTEMCP_CLEAN_SOURCE"] = ""
    downgrade["COMPUTEMCP_DERIVED_SOURCE_REVISION"] = ""
    # Make the forged fakeroot start pass the template-presence check so the
    # immutable clean manifest itself is what rejects the downgrade.
    Path(layout.sandbox_template).mkdir(parents=True, exist_ok=True)
    forged_settings_file = tmp_path / "forged.settings"
    lines = [
        f"export {key}={value!r}"
        for key, value in downgrade.items()
        if key.startswith("COMPUTEMCP_")
    ]
    forged_settings_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
    downgraded = _start_container(forged_settings_file, env, tmp_path)
    assert downgraded.returncode != 0
    assert "manifest" in downgraded.stderr.lower()
    no_digest = dict(_validated_settings(settings, job_id="clean-1")[0])
    no_digest["COMPUTEMCP_IMAGE_DIGEST"] = ""
    with pytest.raises(bundle_module._RequestRejected):
        bundle_module._validate_managed_binding_fields(
            settings=no_digest,
            settings_path=f"{no_digest['COMPUTEMCP_STATE_DIR']}/srun-site.settings",
            managed_job_id="clean-1",
        )


def test_clean_account_verify_failure_removes_staging_and_publishes_nothing(
    tmp_path,
):
    """A clean-account verify failure must return so STAGE cleanup still runs."""
    path, config, target = _load(tmp_path)
    clean_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(tmp_path, exec_fail=True)
    env, _settings, _ = _env_for(
        target,
        clean_plan,
        tmp_path,
        tools,
        job_id="clean-verify-fail",
        extra={"COMPUTEMCP_APPTAINER_PROBE": "true"},
    )
    prepared = _prepare(env, tmp_path, "clean-verify-fail")
    assert prepared.returncode != 0, (
        prepared.returncode,
        prepared.stdout,
        prepared.stderr,
    )
    assert "does not support container account" in prepared.stderr, prepared.stderr
    layout = environment_deployment_layout(
        target, "q1", "bench", principal="alpaka"
    )
    assert not Path(layout.image_dir).exists(), layout.image_dir
    assert not Path(layout.clean_image_target).exists()
    images_dir = Path(layout.image_dir).parent
    assert not images_dir.exists() or not list(images_dir.glob(".staging-*"))


# -- helper SUBMIT/ATTACH manifest binding & account mismatch -------------


def _helper_bundle(tmp_path: Path):
    bundle_dir = tmp_path / "helper-bundle"
    shutil.copytree(BUNDLE_DIR, bundle_dir)
    log = tmp_path / "helper-provision.log"
    stub = bundle_dir / "computemcp-provision.sh"
    stub.write_text(
        textwrap.dedent(
            f"""\
            #!/usr/bin/env bash
            set -euo pipefail
            ACTION="${{1:-}}"; JOB_ID="${{2:-}}"
            printf 'ACTION %s\\n' "$ACTION" >> {log}
            if [ "$ACTION" = prepare ]; then
              STATE="${{COMPUTEMCP_STATE_DIR:?}}"
              SYSTEM="${{COMPUTEMCP_SYSTEM:?}}"
              mkdir -p "$STATE"; chmod 700 "$STATE"
              SETTINGS="$STATE/srun-$SYSTEM.settings"
              {{
                printf '# computeMCP per-job settings for job %s (slurm none)\\n' "$JOB_ID"
                printf 'export COMPUTEMCP_SYSTEM=%q\\n' "$SYSTEM"
                printf 'export COMPUTEMCP_STORAGE_ROOT=%q\\n' "${{COMPUTEMCP_STORAGE_ROOT:?}}"
                printf 'export COMPUTEMCP_JOB_ID=%q\\n' "$JOB_ID"
                printf 'export COMPUTEMCP_STATE_DIR=%q\\n' "$STATE"
                printf 'export COMPUTEMCP_JOB_KIND=%q\\n' "${{COMPUTEMCP_JOB_KIND:?}}"
                printf 'export COMPUTEMCP_ROOT_MODE=%q\\n' "${{COMPUTEMCP_ROOT_MODE:?}}"
                printf 'export COMPUTEMCP_CONTAINER_RUNTIME=%q\\n' "${{COMPUTEMCP_CONTAINER_RUNTIME:?}}"
                printf 'export COMPUTEMCP_PROVISION_ENV=%q\\n' "${{COMPUTEMCP_PROVISION_ENV:-}}"
                printf 'export COMPUTEMCP_COMPUTE_PROVISION_ENV=%q\\n' "${{COMPUTEMCP_COMPUTE_PROVISION_ENV:-}}"
              }} > "$SETTINGS.tmp"
              chmod 600 "$SETTINGS.tmp"
              mv -- "$SETTINGS.tmp" "$SETTINGS"
            elif [ "$ACTION" = attach ]; then
              STATE="${{COMPUTEMCP_STATE_DIR:?}}"
              printf 'cn1\\n' > "$STATE/ready"
              printf '2345\\n' > "$STATE/container.port"
              printf 'ENDPOINT 127.0.0.1:43210\\n'
            elif [ "$ACTION" = detach ]; then
              :
            else
              exit 2
            fi
            """
        ),
        encoding="utf-8",
    )
    stub.chmod(0o755)
    tools = tmp_path / "helper-tools"
    tools.mkdir()
    sbatch_log = tmp_path / "helper-sbatch.log"
    for tool in ("sbatch", "squeue", "sacct", "scancel", "srun", "sinfo"):
        if tool == "sbatch":
            body = (
                "#!/bin/sh\n"
                f"printf '%s\\n' \"$*\" >> {sbatch_log}\n"
                "echo '9001;testcluster'\n"
                "exit 0\n"
            )
        else:
            body = "#!/bin/sh\nexit 0\n"
        _write_tool(tools / tool, body)
    return bundle_dir, tools, log, sbatch_log


def _write_manifest_for_settings(
    tmp_path: Path,
    target,
    plan,
    settings,
    *,
    client,
    kind,
    manifest_image: str | None = None,
):
    layout = environment_deployment_layout(
        target,
        settings["COMPUTEMCP_QUEUE"],
        settings["COMPUTEMCP_ENVIRONMENT"],
        principal=client,
        kind=kind,
    )
    Path(layout.image_dir).mkdir(parents=True, exist_ok=True)
    if settings["COMPUTEMCP_ROOT_MODE"] == "fakeroot":
        Path(layout.sandbox_template).mkdir(parents=True, exist_ok=True)
    payload = deployment_manifest_payload(
        layout,
        recipe_build_revision=settings["COMPUTEMCP_RECIPE_BUILD_REVISION"],
        root_mode=settings["COMPUTEMCP_ROOT_MODE"],
        container_user=settings["COMPUTEMCP_SSH_USER"],
        runtime=settings["COMPUTEMCP_CONTAINER_RUNTIME"],
        image=(
            settings["COMPUTEMCP_IMAGE"]
            if manifest_image is None
            else manifest_image
        ),
        gpus=settings["COMPUTEMCP_GPU_VENDORS"],
        build_location=settings["COMPUTEMCP_BUILD_LOCATION"],
        architecture=settings["COMPUTEMCP_ARCHITECTURE"],
        clean_image=settings["COMPUTEMCP_CLEAN_IMAGE"],
        image_digest=settings["COMPUTEMCP_IMAGE_DIGEST"],
        build_manifest_version=2,
        build_setup_digest=settings["COMPUTEMCP_BUILD_SETUP_DIGEST"],
        build_helper_revision=settings["COMPUTEMCP_BUILD_HELPER_REVISION"],
        build_revision=settings["COMPUTEMCP_BUILD_REVISION"],
    )
    Path(layout.manifest_path).write_text(
        json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    if settings["COMPUTEMCP_ROOT_MODE"] == "clean":
        Path(layout.clean_image_target).write_bytes(b"clean base")
    return layout, payload


def _bound_script(bundle_dir: Path, settings_path: str) -> bytes:
    job = (bundle_dir / "computemcp-job.sh").read_bytes()
    marker = b'SETTINGS="${1:-${COMPUTEMCP_SRUN_SETTINGS_FILE:-}}"' + b"\n"
    bound = job.replace(
        marker,
        f"export COMPUTEMCP_SRUN_SETTINGS_FILE='{settings_path}'\n".encode(
            "utf-8"
        )
        + marker,
        1,
    )
    assert bound != job
    return bound


def _submit_request(
    bundle_dir: Path,
    settings,
    job_id: str,
):
    settings_path = f"{settings['COMPUTEMCP_STATE_DIR']}/srun-{settings['COMPUTEMCP_SYSTEM']}.settings"
    argv = [
        "--account=proj",
        "--partition=gpu-q1",
        "--qos=normal",
        "--time=00:10:00",
        "--ntasks-per-node=1",
        "--nodes=1",
        "--gres=gpu:1",
        "--cpus-per-task=24",
        "--mem=64000M",
        f"--job-name=computemcp-{hashlib.sha256(('computemcp-job-name-v1:' + job_id).encode('utf-8')).hexdigest()[:20]}",
        "--parsable",
    ]
    request_settings = dict(settings)
    request_settings.setdefault("COMPUTEMCP_MAX_NODES", "1")
    request_settings["COMPUTEMCP_SBATCH_ARGS"] = "\n".join(
        arg
        for arg in argv
        if arg.split("=", 1)[0]
        not in ("--job-name", "--parsable")
    )
    return {
        "protocol_version": 1,
        "request_id": "req-submit",
        "op": "SUBMIT",
        "plan_digest": PLAN_DIGEST,
        "managed_job_id": job_id,
        "scheduler_id": None,
        "rounded_walltime_minutes": 10,
        "renderer_revision": "computemcp-slurm-renderer-v3",
        "sbatch_argv": argv,
        "sbatch_script": base64.b64encode(
            _bound_script(bundle_dir, settings_path)
        ).decode("ascii"),
        "settings": request_settings,
        "settings_path": settings_path,
        "timeout_s": 30,
        "partition": "gpu-q1",
        "constraints": {
            "account": "proj",
            "partition": "gpu-q1",
            "qos": "normal",
            "time_minutes": 10,
            "nodes": 1,
            "gpus_per_node": 1,
            "cpus_per_node": 24,
            "mem_mib_per_node": 64000,
        },
    }


def test_helper_reattach_manifest_binding_account_mismatch_and_cleanup(
    tmp_path,
):
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    settings = environment_settings_for_plan(target, plan)
    wire_settings, _ = _validated_settings(settings, job_id="job-1")
    wire_settings["COMPUTEMCP_CPUS_PER_NODE"] = "24"
    wire_settings["COMPUTEMCP_MEMORY_PER_NODE_MIB"] = "64000"
    layout, manifest_payload = _write_manifest_for_settings(
        tmp_path, target, plan, wire_settings, client="alpaka", kind="private"
    )
    bundle_dir, tools, provision_log, sbatch_log = _helper_bundle(tmp_path)
    submitted = _helper_run(
        bundle_dir,
        tools,
        _submit_request(bundle_dir, wire_settings, "job-1"),
    )
    assert submitted["status"] == "ok", submitted
    assert submitted["code"] == "submitted"
    assert _provision_log(provision_log) == ["ACTION prepare"]
    assert len(sbatch_log.read_text().splitlines()) == 1

    def attach(request_id: str, settings_obj: dict):
        return _helper_run(
            bundle_dir,
            tools,
            {
                "protocol_version": 1,
                "request_id": request_id,
                "op": "ATTACH",
                "plan_digest": PLAN_DIGEST,
                "managed_job_id": "job-1",
                "scheduler_id": "9001",
                "rounded_walltime_minutes": 10,
                "settings": settings_obj,
                "settings_path": f"{settings_obj['COMPUTEMCP_STATE_DIR']}/srun-{settings_obj['COMPUTEMCP_SYSTEM']}.settings",
                "timeout_s": 30,
            },
        )

    attached = attach("req-attach-old", wire_settings)
    assert attached["status"] == "ok", attached
    assert attached["code"] == "attached"
    assert _provision_log(provision_log) == ["ACTION prepare", "ACTION attach"]
    # Reattach after config reload still uses the frozen original deployment;
    # the old manifest is untouched.  A new generation is a different path and
    # lacks its own manifest, so it fails closed instead of falling back.
    reload_path, reload_config, reload_target = _load(
        tmp_path / "reload",
        dev_image="docker://ubuntu:24.04-v2",
    )
    new_plan = _plan(reload_config, queue="q1")
    new_settings = environment_settings_for_plan(reload_target, new_plan)
    new_settings.update(
        {
            "COMPUTEMCP_SYSTEM": "site",
            "COMPUTEMCP_STORAGE_ROOT": str(tmp_path / "reload" / "storage"),
            "COMPUTEMCP_STATE_DIR": str(
                tmp_path / "reload" / "storage" / "site" / "state" / "jobs" / "job-1"
            ),
            "COMPUTEMCP_JOB_ID": "job-1",
            "COMPUTEMCP_JOB_KIND": "private",
            "COMPUTEMCP_CLIENT_ID": "alpaka",
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAA test",
            "COMPUTEMCP_NODES": "1",
            "COMPUTEMCP_CPUS_PER_NODE": "24",
            "COMPUTEMCP_GPUS_PER_NODE": "1",
            "COMPUTEMCP_MEMORY_PER_NODE_MIB": "64000",
            "COMPUTEMCP_SBATCH_ARGS": "",
            "COMPUTEMCP_SRUN_ARGS": "",
        }
    )
    failed_new = attach("req-attach-new", new_settings)
    assert failed_new["status"] == "unavailable"
    assert failed_new["code"] == "manifest_missing"
    assert _provision_log(provision_log) == ["ACTION prepare", "ACTION attach"]

    # Manifest/account mismatch fails closed before running the attach stage.
    tampered_manifest = dict(manifest_payload)
    tampered_manifest["container_user"] = "runner"
    Path(layout.manifest_path).write_text(
        json.dumps(tampered_manifest, sort_keys=True) + "\n", encoding="utf-8"
    )
    mismatched = attach("req-attach-tampered", wire_settings)
    assert mismatched["status"] == "unavailable"
    assert mismatched["code"] == "deployment_mismatch"
    assert _provision_log(provision_log) == ["ACTION prepare", "ACTION attach"]
    # Restore manifest; a settings object claiming the other account still
    # fails closed without fallback to the route user or ubuntu.
    Path(layout.manifest_path).write_text(
        json.dumps(manifest_payload, sort_keys=True) + "\n", encoding="utf-8"
    )
    other_account = dict(wire_settings)
    other_account["COMPUTEMCP_SSH_USER"] = "runner"
    account_mismatch = attach("req-attach-account", other_account)
    assert account_mismatch["status"] == "unavailable"
    assert account_mismatch["code"] == "deployment_mismatch"
    # Cleanup/detach still works even with the manifest missing/tampered.
    Path(layout.manifest_path).unlink()
    detached = _helper_run(
        bundle_dir,
        tools,
        {
            "protocol_version": 1,
            "request_id": "req-detach",
            "op": "DETACH",
            "plan_digest": PLAN_DIGEST,
            "managed_job_id": "job-1",
            "scheduler_id": "9001",
            "settings": wire_settings,
            "settings_path": f"{wire_settings['COMPUTEMCP_STATE_DIR']}/srun-site.settings",
            "timeout_s": 30,
        },
    )
    assert detached["status"] == "ok", detached
    assert _provision_log(provision_log)[-1] == "ACTION detach"


@pytest.mark.parametrize(
    ("configured_image", "manifest_image"),
    [
        (
            "docker://docker://nvcr.io/nvidia/cuda:13.4.2-devel-ubuntu24.04",
            "docker://nvcr.io/nvidia/cuda:13.4.2-devel-ubuntu24.04",
        ),
        (
            "nvcr.io/nvidia/cuda:13.4.2-devel-ubuntu24.04",
            "docker://nvcr.io/nvidia/cuda:13.4.2-devel-ubuntu24.04",
        ),
    ],
)
def test_helper_accepts_raw_image_spellings_against_normalized_manifest(
    tmp_path, configured_image, manifest_image
):
    """The shell-normalized manifest binds raw configured image spellings."""
    path, config, target = _load(tmp_path, dev_image=configured_image)
    plan = _plan(config, queue="q1")
    settings = environment_settings_for_plan(target, plan)
    wire_settings, _ = _validated_settings(settings, job_id="job-1")
    wire_settings["COMPUTEMCP_CPUS_PER_NODE"] = "24"
    wire_settings["COMPUTEMCP_MEMORY_PER_NODE_MIB"] = "64000"
    assert wire_settings["COMPUTEMCP_IMAGE"] == configured_image
    layout, manifest = _write_manifest_for_settings(
        tmp_path,
        target,
        plan,
        wire_settings,
        client="alpaka",
        kind="private",
        manifest_image=manifest_image,
    )
    assert manifest["image"] == manifest_image
    assert manifest["source_identity"]["ref"] == manifest_image
    bundle_dir, tools, provision_log, sbatch_log = _helper_bundle(tmp_path)
    submitted = _helper_run(
        bundle_dir,
        tools,
        _submit_request(bundle_dir, wire_settings, "job-1"),
    )
    assert submitted["status"] == "ok", submitted
    assert submitted["code"] == "submitted"
    attached = _helper_run(
        bundle_dir,
        tools,
        {
            "protocol_version": 1,
            "request_id": "req-attach-image",
            "op": "ATTACH",
            "plan_digest": PLAN_DIGEST,
            "managed_job_id": "job-1",
            "scheduler_id": "9001",
            "rounded_walltime_minutes": 10,
            "settings": wire_settings,
            "settings_path": f"{wire_settings['COMPUTEMCP_STATE_DIR']}/srun-site.settings",
            "timeout_s": 30,
        },
    )
    assert attached["status"] == "ok", attached
    assert attached["code"] == "attached"
    assert _provision_log(provision_log) == ["ACTION prepare", "ACTION attach"]
    assert len(sbatch_log.read_text().splitlines()) == 1
    # A different image in the manifest still fails closed.
    different = dict(manifest)
    different["image"] = "docker://other.example/image:tag"
    different["source_identity"] = dict(manifest["source_identity"])
    different["source_identity"]["ref"] = different["image"]
    Path(layout.manifest_path).write_text(
        json.dumps(different, sort_keys=True) + "\n", encoding="utf-8"
    )
    rejected = _helper_run(
        bundle_dir,
        tools,
        {
            "protocol_version": 1,
            "request_id": "req-attach-different-image",
            "op": "ATTACH",
            "plan_digest": PLAN_DIGEST,
            "managed_job_id": "job-1",
            "scheduler_id": "9001",
            "rounded_walltime_minutes": 10,
            "settings": wire_settings,
            "settings_path": f"{wire_settings['COMPUTEMCP_STATE_DIR']}/srun-site.settings",
            "timeout_s": 30,
        },
    )
    assert rejected["status"] == "unavailable", rejected
    assert rejected["code"] == "deployment_mismatch", rejected


def test_no_home_base_fallback_starts_and_runtime_rejects_overlap(tmp_path):
    path, _config, _target = _load(tmp_path)
    text = path.read_text(encoding="utf-8")
    home_line = f'home_base = "{tmp_path / "homes"}"\n'
    assert home_line in text
    path.write_text(text.replace(home_line, ""), encoding="utf-8")
    config = load_config(path, token_file=str(tmp_path / "tokens.toml"))
    target = config.targets["site"]
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, settings, _state = _env_for(
        target, plan, tmp_path, tools, job_id="fallback"
    )
    expected_base = (
        f"{settings['COMPUTEMCP_STORAGE_ROOT']}-homes"
        "/site/queues/q1/environments/dev"
    )
    assert settings["COMPUTEMCP_HOME_BASE"] == expected_base
    assert settings["COMPUTEMCP_HOME_BASE"] != (
        f"{settings['COMPUTEMCP_ENVIRONMENT_DIR']}/home"
    )
    prepared = _prepare(env, tmp_path, "fallback")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = _settings_path_from(prepared)
    resolved = subprocess.run(
        [
            "bash",
            "-c",
            f"source {settings_file}; printf '%s' \"$COMPUTEMCP_HOST_HOME\"",
        ],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
    )
    assert resolved.returncode == 0, resolved.stderr
    expected_home = (
        tmp_path
        / "storage-homes"
        / "site"
        / "queues"
        / "q1"
        / "environments"
        / "dev"
        / "agents"
        / "alpaka"
    )
    assert Path(resolved.stdout) == expected_home.resolve()
    assert expected_home.resolve().is_dir()
    started = _start_container(settings_file, env, tmp_path)
    assert started.returncode == 0, started.stderr
    try:
        log_text = tools["log"].read_text(encoding="utf-8")
        start_line = [
            line for line in log_text.splitlines() if "instance start" in line
        ][-1]
        assert f"{expected_home.resolve()}:/home/developer" in start_line
    finally:
        _kill_banner(settings_file.parent)

    # The runtime container helper still rejects a dangerous home override
    # under storage-root or the environment tree (config/bundle now reject
    # these earlier, and direct/manual overrides fail closed here).
    for bad_home in (
        f"{settings['COMPUTEMCP_STORAGE_ROOT']}/home",
        f"{settings['COMPUTEMCP_ENVIRONMENT_DIR']}/home",
    ):
        rejected = _start_container(
            settings_file,
            env,
            tmp_path,
            overrides={"COMPUTEMCP_HOST_HOME": bad_home},
        )
        assert rejected.returncode != 0
        assert "home overlaps storage, environment, image or writable paths" in (
            rejected.stderr
        )


def test_direct_v2_provision_safe_fallback_and_overlap_rejection(tmp_path):
    """Direct v2 provision derives a sibling home base and rejects overlaps."""
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, settings, state = _env_for(
        target, plan, tmp_path, tools, job_id="direct-fb"
    )
    direct_env = dict(env)
    direct_env.pop("COMPUTEMCP_HOME_BASE", None)
    expected_base = (
        f"{settings['COMPUTEMCP_STORAGE_ROOT']}-homes"
        "/site/queues/q1/environments/dev"
    )
    prepared = _prepare(direct_env, tmp_path, "direct-fb")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = _settings_path_from(prepared)
    resolved = subprocess.run(
        [
            "bash",
            "-c",
            f"source {settings_file}; printf '%s|%s' "
            '"$COMPUTEMCP_HOME_BASE" "$COMPUTEMCP_HOST_HOME"',
        ],
        capture_output=True,
        text=True,
        timeout=30,
        env=direct_env,
    )
    assert resolved.returncode == 0, resolved.stderr
    base_value, home_value = resolved.stdout.split("|", 1)
    assert base_value == expected_base
    expected_home = Path(expected_base + "/agents/alpaka").resolve()
    assert Path(home_value) == expected_home
    assert expected_home.is_dir()
    assert (expected_home.stat().st_mode & 0o777) == 0o700

    log_path = tools["log"]
    before_log = log_path.read_text(encoding="utf-8") if log_path.exists() else ""
    storage_root = env["COMPUTEMCP_STORAGE_ROOT"]
    environment_dir = env["COMPUTEMCP_ENVIRONMENT_DIR"]
    generation = Path(env["COMPUTEMCP_IMAGE_DIR"]).name
    forbidden = {
        "storage-root": storage_root,
        "environment": environment_dir,
        "image": env["COMPUTEMCP_IMAGE_DIR"],
        "writable": f"{environment_dir}/writable/{generation}",
        "state-root": f"{storage_root}/site/state",
        "state-job": env["COMPUTEMCP_STATE_DIR"],
        "deploy": f"{storage_root}/bundle",
        "ancestor": str(Path(storage_root).parent),
    }
    for label, bad_home in forbidden.items():
        bad_env = dict(env)
        bad_env["COMPUTEMCP_HOME_BASE"] = bad_home
        rejected = _prepare(bad_env, tmp_path, f"bad-{label}")
        assert rejected.returncode == 2, (
            label,
            rejected.returncode,
            rejected.stderr,
        )
        assert "overlap" in rejected.stderr, (label, rejected.stderr)
    after_log = log_path.read_text(encoding="utf-8") if log_path.exists() else ""
    assert after_log == before_log

    root_env = dict(direct_env)
    root_env["COMPUTEMCP_STORAGE_ROOT"] = "/"
    rejected_root = _prepare(root_env, tmp_path, "bad-root")
    assert rejected_root.returncode == 2
    assert "cannot derive a default home_base" in rejected_root.stderr


# -- shared clean SIF across two queues ------------------------------------

SHARED_CLEAN_PIN = "SHA256:" + "P" * 43
SHARED_ROUTE_PIN = "SHA256:" + "R" * 43


def _shared_clean_config(
    tmp_path: Path,
    *,
    sif_bytes: bytes = b"shared immutable clean sif\n",
    q2_digest: str | None = None,
    q1_pin: str = SHARED_CLEAN_PIN,
    q2_pin: str = SHARED_CLEAN_PIN,
):
    tmp_path.mkdir(parents=True, exist_ok=True)
    sif = tmp_path / "prepared" / "ubuntu2604.sif"
    sif.parent.mkdir(parents=True, exist_ok=True)
    sif.write_bytes(sif_bytes)
    digest = "sha256:" + hashlib.sha256(sif_bytes).hexdigest()
    tokens = tmp_path / "tokens.toml"
    tokens.write_text('[tokens]\nalpaka = "tok-alpaka"\n', encoding="utf-8")
    q2_digest_line = (
        f'image-digest = "{q2_digest}"\n' if q2_digest is not None else ""
    )
    text = f'''config-version = 2

[auth]
token_file = "{tokens}"

[resource_pools.pool]
max-active-jobs = 4
max-total-nodes = 4
max-total-gpus = 16
max-total-cpus = 192
max-total-memory = "1200000M"
max-submissions-per-minute = 10
max-inspections-per-minute = 30
max-tests-per-minute = 4

[targets.site]
ssh_targets = ["site"]
user = "site-login"
container_user = "ubuntu"
client_key = "{tmp_path / "client_key"}"
route_host_key_sha256 = "{SHARED_ROUTE_PIN}"
host_key_check = "on"
job_transport = "mux"
home_base = "{tmp_path / "homes"}"
root_mode = "fakeroot"
auto_connect = false

[targets.site.bundle]
source = "computemcp-container"
provision-env = ["true"]

[targets.site.container]
runtime = "apptainer"
storage-root = "{tmp_path / "storage"}"
image = "docker://ubuntu:24.04"
gpus = ["nvidia"]
build-location = "login"

[targets.site.allocation]
single-node = "gpu-proportional"
multi-node = "full"
max-nodes = 2

[targets.site.slurm]
resource-pool = "pool"
default-queue = "gpu-v100"

[targets.site.slurm.inspect]
operations = ["partitions", "jobs"]
fields = ["node-shapes"]

[targets.site.slurm.sbatch]
ntasks-per-node = 1

[targets.site.slurm.sbatch.mapping]
nodes = "nodes"
gpus-per-node = "gres"
cpus-per-node = "cpus-per-task"
memory-per-node = "mem"
exclusive = "exclusive"

[targets.site.slurm.srun]
ntasks-per-node = 1
cpu-bind = "none"

[targets.site.slurm.srun.mapping]
nodes = "nodes"
cpus-per-node = "cpus-per-task"

[targets.site.environments.ubuntu2604]
root_mode = "clean"
clean-image = "{sif}"
image-digest = "{digest}"
container_user = "ubuntu"
architecture = "x86_64"

[targets.site.queues.gpu-h100]
partition = "gpu-h100"
account = "default"
qos = "qos_default"
default-environment = "ubuntu2604"
default-time = "00:10:00"

[targets.site.queues.gpu-h100.limits]
nodes = 1
time = "00:20:00"

[targets.site.queues.gpu-h100.node]
cpus = 192
gpus = 8
memory = "2112000M"

[targets.site.queues.gpu-h100.environments.ubuntu2604]
host_key_sha256 = "{q1_pin}"
nodes = 1
gpus-per-node = 1
cpus-per-node = 16
mem-per-node = "95000M"
walltime = "00:10:00"

[targets.site.queues.gpu-v100]
partition = "gpu-v100"
account = "default"
qos = "qos_default"
default-environment = "ubuntu2604"
default-time = "00:10:00"

[targets.site.queues.gpu-v100.limits]
nodes = 1
time = "00:20:00"

[targets.site.queues.gpu-v100.node]
cpus = 64
gpus = 4
memory = "380000M"

[targets.site.queues.gpu-v100.environments.ubuntu2604]
host_key_sha256 = "{q2_pin}"
{q2_digest_line}nodes = 1
gpus-per-node = 1
cpus-per-node = 16
mem-per-node = "95000M"
walltime = "00:10:00"

[clients.alpaka]
label = "Alpaka"

[clients.alpaka.access.site]
max-jobs = 2

[clients.alpaka.access.site.queues.gpu-h100]
environments = ["ubuntu2604"]
max-jobs = 2

[clients.alpaka.access.site.queues.gpu-v100]
environments = ["ubuntu2604"]
max-jobs = 2
'''
    path = tmp_path / "config.toml"
    path.write_text(text, encoding="utf-8")
    config = load_config(path, token_file=str(tokens))
    return path, config, config.targets["site"], sif, digest


def _build_lines(tools) -> list[str]:
    log = tools["log"]
    if not log.exists():
        return []
    return [
        line
        for line in log.read_text(encoding="utf-8").splitlines()
        if line.startswith("apptainer build")
    ]


def _start_lines(tools) -> list[str]:
    log = tools["log"]
    if not log.exists():
        return []
    return [
        line
        for line in log.read_text(encoding="utf-8").splitlines()
        if "instance start" in line
    ]


def test_clean_sif_shared_two_queues_byte_identical_no_rebuild_and_reuse(tmp_path):
    path, config, target, source_sif, digest = _shared_clean_config(tmp_path)
    tools = _make_tools(tmp_path)
    assert _build_lines(tools) == []

    h100_plan = _plan(config, queue="gpu-h100", environment="ubuntu2604")
    v100_plan = _plan(config, queue="gpu-v100", environment="ubuntu2604")
    env_h100, settings_h100, _ = _env_for(
        target, h100_plan, tmp_path, tools, job_id="h100-job1"
    )
    env_v100, settings_v100, _ = _env_for(
        target, v100_plan, tmp_path, tools, job_id="v100-job1"
    )
    assert settings_h100["COMPUTEMCP_IMAGE_DIGEST"] == digest
    assert settings_v100["COMPUTEMCP_IMAGE_DIGEST"] == digest
    assert settings_h100["COMPUTEMCP_CLEAN_IMAGE"] == str(source_sif)
    assert settings_v100["COMPUTEMCP_CLEAN_IMAGE"] == str(source_sif)

    prepared_h100 = _prepare(env_h100, tmp_path, "h100-job1")
    assert prepared_h100.returncode == 0, prepared_h100.stderr
    layout_h100 = environment_deployment_layout(
        target, "gpu-h100", "ubuntu2604", principal="alpaka"
    )
    base_h100 = Path(layout_h100.clean_image_target)
    manifest_h100 = Path(layout_h100.manifest_path)
    assert base_h100.is_file()
    assert base_h100.read_bytes() == source_sif.read_bytes()
    assert (base_h100.stat().st_mode & 0o777) == 0o444
    assert not Path(layout_h100.private_sandbox).exists()
    assert not Path(layout_h100.sandbox_template).exists()
    assert _build_lines(tools) == []
    payload_h100 = json.loads(manifest_h100.read_text(encoding="utf-8"))
    assert payload_h100["root_mode"] == "clean"
    assert payload_h100["image_digest"] == digest
    assert payload_h100["source_identity"]["kind"] == "clean-sif"
    assert payload_h100["source_identity"]["digest"] == digest
    assert payload_h100["source_identity_verified"] is True
    h100_bytes = base_h100.read_bytes()
    h100_mtime = base_h100.stat().st_mtime_ns
    h100_inode = base_h100.stat().st_ino
    source_mtime = source_sif.stat().st_mtime_ns

    prepared_v100 = _prepare(env_v100, tmp_path, "v100-job1")
    assert prepared_v100.returncode == 0, prepared_v100.stderr
    layout_v100 = environment_deployment_layout(
        target, "gpu-v100", "ubuntu2604", principal="alpaka"
    )
    base_v100 = Path(layout_v100.clean_image_target)
    manifest_v100 = Path(layout_v100.manifest_path)
    assert layout_v100.clean_image_target != layout_h100.clean_image_target
    assert base_v100.is_file()
    assert base_v100.read_bytes() == source_sif.read_bytes() == h100_bytes
    assert (base_v100.stat().st_mode & 0o777) == 0o444
    assert not Path(layout_v100.private_sandbox).exists()
    assert not Path(layout_v100.sandbox_template).exists()
    assert _build_lines(tools) == []
    payload_v100 = json.loads(manifest_v100.read_text(encoding="utf-8"))
    assert payload_v100["root_mode"] == "clean"
    assert payload_v100["image_digest"] == digest
    assert payload_v100["source_identity"] == payload_h100["source_identity"]
    assert payload_v100["source_identity_verified"] is True
    # The first queue's immutable base was not rebuilt or recopied.
    assert base_h100.stat().st_mtime_ns == h100_mtime
    assert base_h100.stat().st_ino == h100_inode
    assert base_h100.read_bytes() == h100_bytes
    assert source_sif.stat().st_mtime_ns == source_mtime
    assert (source_sif.stat().st_mode & 0o777) == 0o644

    # Both queue environments start the immutable SIF with --writable-tmpfs and
    # no writable sandbox; the second loop point has no build.
    started_v100 = _start_container(
        _settings_path_from(prepared_v100), env_v100, tmp_path
    )
    assert started_v100.returncode == 0, started_v100.stderr
    try:
        starts = _start_lines(tools)
        assert starts
        v100_start = starts[-1]
        assert "--writable-tmpfs" in v100_start
        assert "--fakeroot" in v100_start
        assert " --writable " not in v100_start
        assert str(base_v100) in v100_start
        assert str(base_h100) not in v100_start
    finally:
        _kill_banner(Path(env_v100["COMPUTEMCP_STATE_DIR"]))
    assert _build_lines(tools) == []
    assert not Path(layout_v100.private_sandbox).exists()
    assert base_h100.stat().st_mtime_ns == h100_mtime
    v100_mtime = base_v100.stat().st_mtime_ns
    v100_inode = base_v100.stat().st_ino

    # A second job on the same queue reuses the materialized base verbatim:
    # same inode and mtime, no rebuild, no sandbox, no source mutation.
    reused_v100_env, _, _ = _env_for(
        target, v100_plan, tmp_path, tools, job_id="v100-job2"
    )
    reused_v100 = _prepare(reused_v100_env, tmp_path, "v100-job2")
    assert reused_v100.returncode == 0, reused_v100.stderr
    assert base_v100.stat().st_ino == v100_inode
    assert base_v100.stat().st_mtime_ns == v100_mtime
    assert base_v100.read_bytes() == h100_bytes
    assert _build_lines(tools) == []
    assert not Path(layout_v100.private_sandbox).exists()
    assert not Path(layout_v100.sandbox_template).exists()
    assert source_sif.read_bytes() == h100_bytes
    assert source_sif.stat().st_mtime_ns == source_mtime


def test_clean_sif_shared_second_queue_digest_mismatch_fails_closed(tmp_path):
    root = tmp_path / "digest-mismatch"
    wrong = "sha256:" + "0" * 64
    path, config, target, source_sif, digest = _shared_clean_config(
        root, q2_digest=wrong
    )
    assert wrong != digest
    plan = _plan(config, queue="gpu-v100", environment="ubuntu2604")
    tools = _make_tools(root)
    env, settings, _ = _env_for(
        target, plan, root, tools, job_id="v100-bad-digest"
    )
    assert settings["COMPUTEMCP_IMAGE_DIGEST"] == wrong
    rejected = _prepare(env, root, "v100-bad-digest")
    assert rejected.returncode != 0
    assert "digest mismatch" in rejected.stderr.lower()
    layout = environment_deployment_layout(
        target, "gpu-v100", "ubuntu2604", principal="alpaka"
    )
    assert not Path(layout.clean_image_target).exists()
    assert not Path(layout.image_dir).exists()
    assert not Path(layout.private_sandbox).exists()
    assert _build_lines(tools) == []
    assert source_sif.read_bytes() == b"shared immutable clean sif\n"
    assert (source_sif.stat().st_mode & 0o777) == 0o644


async def test_clean_sif_shared_host_key_pin_mismatch_rejected(tmp_path):
    import dataclasses

    asyncssh = pytest.importorskip("asyncssh")
    from test_host_keys import LOCALHOST, RouteServer

    from compute_mcp.bundle import environment_host_key_pin
    from compute_mcp.ssh_backend import SSHBackend, SSHError

    server_key = asyncssh.generate_private_key("ssh-ed25519")
    other_key = asyncssh.generate_private_key("ssh-ed25519")
    shared_pin = server_key.get_fingerprint("sha256")
    wrong_pin = other_key.get_fingerprint("sha256")
    assert shared_pin != wrong_pin

    root = tmp_path / "host-key"
    _, config, target, source_sif, digest = _shared_clean_config(
        root, q1_pin=shared_pin, q2_pin=wrong_pin
    )
    assert environment_host_key_pin(target, "gpu-h100", "ubuntu2604") == shared_pin
    assert environment_host_key_pin(target, "gpu-v100", "ubuntu2604") == wrong_pin
    recipe = target.environment_recipes["ubuntu2604"]
    assert getattr(recipe, "host_key_sha256", None) is None
    # The source SIF and digest are shared while the second queue pin differs.
    for queue in ("gpu-h100", "gpu-v100"):
        plan = _plan(config, queue=queue, environment="ubuntu2604")
        assert plan.environment == "ubuntu2604"
        assert plan.root_mode == "clean"

    client_key = asyncssh.generate_private_key("ssh-ed25519")
    Path(target.client_key).write_text(
        client_key.export_private_key().decode("ascii"), encoding="ascii"
    )
    Path(target.client_key).chmod(0o600)

    async with asyncssh.listen(
        LOCALHOST,
        0,
        server_factory=RouteServer,
        server_host_keys=[server_key],
    ) as server:
        backend = SSHBackend()
        try:
            dial_base = dataclasses.replace(
                target,
                container_user="ubuntu",
                host_key_check="on",
                host_key_algorithms=("ssh-ed25519",),
                known_hosts=None,
                interactive_auth=False,
                auto_connect=False,
            )
            rejected_target = dataclasses.replace(
                dial_base, host_key_sha256=wrong_pin
            )
            with pytest.raises(SSHError, match="Host key"):
                await backend.connection(
                    rejected_target, LOCALHOST, server.get_port()
                )
            accepted_target = dataclasses.replace(
                dial_base, host_key_sha256=shared_pin
            )
            connection = await backend.connection(
                accepted_target, LOCALHOST, server.get_port()
            )
            assert connection is not None
        finally:
            await backend.close_all()


def test_container_v2_layout_rejects_revision_generation_mismatch_and_newlines(
    tmp_path,
):
    storage = tmp_path / "storage"
    generation = "a" * 16
    deployment_id = "site/queues/q1/environments/dev"
    environment_dir = storage / deployment_id
    image_dir = environment_dir / "images" / generation
    writable = environment_dir / "writable" / generation / "shared" / "sandbox"
    base_env = {
        "PATH": "/usr/bin:/bin",
        "COMPUTEMCP_SYSTEM": "site",
        "COMPUTEMCP_STORAGE_ROOT": str(storage),
        "COMPUTEMCP_QUEUE": "q1",
        "COMPUTEMCP_ENVIRONMENT": "dev",
        "COMPUTEMCP_DEPLOYMENT_ID": deployment_id,
        "COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation,
        "COMPUTEMCP_ENVIRONMENT_DIR": str(environment_dir),
        "COMPUTEMCP_IMAGE_DIR": str(image_dir),
        "COMPUTEMCP_SANDBOX_DIR": str(image_dir / "sandbox"),
        "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
        "COMPUTEMCP_ROOT_MODE": "fakeroot",
        "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
        "COMPUTEMCP_SSH_USER": "agent",
        "COMPUTEMCP_CLEAN_IMAGE": "",
        "COMPUTEMCP_IMAGE_DIGEST": "",
        "COMPUTEMCP_ARCHITECTURE": "",
        "COMPUTEMCP_JOB_KIND": "shared",
        "COMPUTEMCP_CLIENT_ID": "",
        "COMPUTEMCP_IMAGE": "docker://ubuntu:24.04",
        "COMPUTEMCP_BUILD_LOCATION": "login",
        "COMPUTEMCP_STATE_DIR": str(tmp_path / "state" / "job-1"),
        "COMPUTEMCP_HOST_HOME": str(tmp_path / "safe-home"),
        "COMPUTEMCP_JOB_ID": "job-1",
        "COMPUTEMCP_CONTAINER_PORT": "0",
    }
    cases = (
        (
            "revision-generation-mismatch",
            {"COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + "b" * 16},
            "does not match generation",
        ),
        (
            "revision-newline",
            {"COMPUTEMCP_RECIPE_BUILD_REVISION": "sha256:" + generation + "\n"},
            "invalid recipe build revision",
        ),
        (
            "architecture-newline",
            {"COMPUTEMCP_ARCHITECTURE": "x86_64\n"},
            "invalid architecture",
        ),
        (
            "storage-root-newline",
            {"COMPUTEMCP_STORAGE_ROOT": str(storage) + "\n"},
            "invalid storage root",
        ),
    )
    for label, overrides, expected in cases:
        env = dict(base_env)
        env.update(overrides)
        result = subprocess.run(
            ["bash", str(CONTAINER), "endpoint"],
            capture_output=True,
            text=True,
            timeout=30,
            env=env,
            cwd=tmp_path,
        )
        assert result.returncode == 2, (label, result.stdout, result.stderr)
        assert expected in result.stderr, (label, result.stderr)
        assert not storage.exists(), label


def _writer_contention_env(
    root: Path,
    *,
    job_id: str,
    writable: Path,
    counter: Path,
    events: Path,
    wait_seconds: str = "20",
) -> dict[str, str]:
    bundle = root / "bundle"
    bundle.mkdir()
    container = bundle / "computemcp-container.sh"
    container.write_text(
        textwrap.dedent(
            """\
            #!/usr/bin/env bash
            set -euo pipefail
            case "$1" in
              prepare-run|configure|stop|sandbox-marker) exit 0 ;;
              run)
                python3 - "$COUNTER_FILE" "$EVENT_FILE" "$JOB_TAG" inc <<'PY'
            import fcntl, os, sys, time
            path, events, tag, action = sys.argv[1:5]
            with open(path, "a+", encoding="utf-8") as handle:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
                handle.seek(0)
                raw = handle.read().strip()
                cur, peak = (map(int, raw.split()) if raw else (0, 0))
                cur += 1 if action == "inc" else -1
                peak = max(peak, cur)
                handle.seek(0)
                handle.truncate()
                handle.write("%d %d" % (cur, peak))
                handle.flush()
                os.fsync(handle.fileno())
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            with open(events, "a", encoding="utf-8") as log:
                log.write("%s %s %.6f\\n" % (action, tag, time.time()))
            PY
                sleep 0.5
                python3 - "$COUNTER_FILE" "$EVENT_FILE" "$JOB_TAG" dec <<'PY'
            import fcntl, os, sys, time
            path, events, tag, action = sys.argv[1:5]
            with open(path, "a+", encoding="utf-8") as handle:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
                handle.seek(0)
                raw = handle.read().strip()
                cur, peak = (map(int, raw.split()) if raw else (0, 0))
                cur += 1 if action == "inc" else -1
                peak = max(peak, cur)
                handle.seek(0)
                handle.truncate()
                handle.write("%d %d" % (cur, peak))
                handle.flush()
                os.fsync(handle.fileno())
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            with open(events, "a", encoding="utf-8") as log:
                log.write("%s %s %.6f\\n" % (action, tag, time.time()))
            PY
                exit 0 ;;
              *) exit 2 ;;
            esac
            """
        ),
        encoding="utf-8",
    )
    container.chmod(0o755)
    state = root / "state"
    state.mkdir(mode=0o700)
    payload = base64.b64encode(
        json.dumps(
            {
                "version": 1,
                "argv": ["/bin/true"],
                "env": {},
                "cwd": "/home/ubuntu",
            }
        ).encode("utf-8")
    ).decode("ascii")
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("COMPUTEMCP_", "SLURM_"))
    }
    env.update(
        {
            "PATH": "/usr/bin:/bin",
            "HOME": str(root),
            "USER": "agent",
            "LOGNAME": "agent",
            "SLURM_JOB_ID": "7777",
            "COMPUTEMCP_STATE_DIR": str(state),
            "COMPUTEMCP_BUNDLE_DIR": str(bundle),
            "COMPUTEMCP_JOB_ID": job_id,
            "COMPUTEMCP_SYSTEM": "site",
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_RUN_PAYLOAD": payload,
            "COMPUTEMCP_JOB_KIND": "private",
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_DEPLOYMENT_ID": "site/queues/q1/environments/dev",
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
            "COMPUTEMCP_WRITABLE_LOCK_WAIT_SECONDS": wait_seconds,
            "COUNTER_FILE": str(counter),
            "EVENT_FILE": str(events),
            "JOB_TAG": job_id,
        }
    )
    return env


def test_three_managed_fakeroot_jobs_wait_and_run_serially(tmp_path):
    writable = tmp_path / "writable-a" / "sandbox"
    writable.mkdir(parents=True)
    counter = tmp_path / "counter"
    counter.write_text("0 0", encoding="utf-8")
    events = tmp_path / "events.log"
    procs = []
    for index in range(3):
        root = tmp_path / f"job-{index}"
        root.mkdir()
        env = _writer_contention_env(
            root,
            job_id=f"serial-{index}",
            writable=writable,
            counter=counter,
            events=events,
        )
        procs.append(
            subprocess.Popen(
                ["bash", str(JOB)],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
        )
    results = [proc.communicate(timeout=30) for proc in procs]
    assert [proc.returncode for proc in procs] == [0, 0, 0], results
    assert all("remained busy" not in stderr for _out, stderr in results)
    assert any(
        "Writable sandbox" in stderr and "waiting" in stderr
        for _out, stderr in results
    )
    for index in range(3):
        payload = json.loads(
            (tmp_path / f"job-{index}" / "state" / "result.json").read_text(
                encoding="utf-8"
            )
        )
        assert payload["exit_code"] == 0
    cur, peak = map(int, counter.read_text(encoding="utf-8").split())
    assert cur == 0
    assert peak == 1
    lines = events.read_text(encoding="utf-8").splitlines()
    starts = [line for line in lines if line.startswith("inc ")]
    ends = [line for line in lines if line.startswith("dec ")]
    assert len(starts) == 3 and len(ends) == 3


def test_distinct_client_writable_sandboxes_run_concurrently(tmp_path):
    counter = tmp_path / "counter"
    counter.write_text("0 0", encoding="utf-8")
    events = tmp_path / "events.log"
    procs = []
    for label in ("client-a", "client-b"):
        root = tmp_path / label
        root.mkdir()
        writable = root / "writable" / "sandbox"
        writable.mkdir(parents=True)
        env = _writer_contention_env(
            root,
            job_id=label,
            writable=writable,
            counter=counter,
            events=events,
        )
        procs.append(
            subprocess.Popen(
                ["bash", str(JOB)],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
        )
    results = [proc.communicate(timeout=30) for proc in procs]
    assert [proc.returncode for proc in procs] == [0, 0], results
    cur, peak = map(int, counter.read_text(encoding="utf-8").split())
    assert cur == 0
    assert peak == 2


def _write_runtime_data_plan(
    root: Path,
    source: Path,
    destination: str = "/mnt/computemcp/data",
    access: str = "ro",
) -> Path:
    import hashlib

    handle = "data_" + "a" * 16
    grant = "dgrant_" + "b" * 16
    mount = {
        "handle": handle,
        "grant_id": grant,
        "native_path": str(source),
        "mount_path": destination,
        "access": access,
        "resource_revision": 1,
        "grant_revision": 1,
    }
    payload = {
        "handles": [handle],
        "mounts": [mount],
        "shared": False,
        "audience": [],
    }
    digest = "sha256:" + hashlib.sha256(
        json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        ).encode("utf-8")
    ).hexdigest()
    plan = {
        "plan_digest": digest,
        "shared": False,
        "handles": [handle],
        "audience": [],
        "mounts": [mount],
    }
    path = root / "data-plan.json"
    path.write_text(json.dumps(plan, sort_keys=True), encoding="utf-8")
    path.chmod(0o600)
    return path


def _runtime_log_text(log: Path) -> str:
    return log.read_text(encoding="utf-8")


def _assert_apptainer_join_uses_userns(log_text: str) -> None:
    blocks: list[list[str]] = []
    current: list[str] | None = None
    for line in log_text.splitlines():
        if line.startswith("apptainer "):
            if current is not None:
                blocks.append(current)
            current = [line]
        elif current is not None:
            current.append(line)
    if current is not None:
        blocks.append(current)
    joins = 0
    for block in blocks:
        first = block[0]
        if not (first.startswith("apptainer exec ") and "instance://" in first):
            continue
        tokens = first.split()
        assert "--userns" in tokens, first
        assert "--fakeroot" not in tokens, first
        if "computemcp-verify-mounts" in "\n".join(block):
            assert "--cleanenv" in tokens, first
        joins += 1
    assert joins, log_text


def test_apptainer_join_helper_requires_cleanenv_only_for_verifier():
    _assert_apptainer_join_uses_userns(
        "apptainer exec --userns --pwd /home/ubuntu instance://cmcp-j "
        "/usr/local/bin/computemcp-ubuntu-shell -l\n"
        "apptainer exec --userns --cleanenv instance://cmcp-j /bin/sh -c "
        "#!/bin/sh\n"
        "exit 0 computemcp-verify-mounts verify 1 ro 1:2 /data /data\n"
    )
    with pytest.raises(AssertionError):
        _assert_apptainer_join_uses_userns(
            "apptainer exec --userns instance://cmcp-j /bin/sh -c #!/bin/sh\n"
            "exit 0 computemcp-verify-mounts verify 1 ro 1:2 /data /data\n"
        )


def test_v2_fakeroot_and_clean_interactive_verify_mounts_before_endpoint(
    tmp_path,
):
    path, config, target = _load(tmp_path)
    source = tmp_path / "verify-source"
    source.mkdir()
    plan_path = _write_runtime_data_plan(tmp_path, source)
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )

    # v2 fakeroot: failed verification stops before banner/endpoint and cleans
    # up the tracked destination plus detached writable-lock holder.
    fail_root = tmp_path / "fakeroot-fail"
    fail_root.mkdir()
    fail_tools = _make_tools(fail_root, verify_fail=True)
    env, _settings, state = _env_for(
        target,
        _plan(config, queue="q1"),
        tmp_path,
        fail_tools,
        job_id="v2-verify-fakeroot-fail",
    )
    prepared = _prepare(env, tmp_path, "v2-verify-fakeroot-fail")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = _settings_path_from(prepared)
    failed = _start_container(
        settings_file,
        env,
        tmp_path,
        overrides={"COMPUTEMCP_DATA_PLAN_FILE": str(plan_path)},
    )
    assert failed.returncode != 0
    assert "mount_not_active" in failed.stderr
    log_text = _runtime_log_text(fail_tools["log"])
    start_index = log_text.index("instance start")
    verify_index = log_text.index("computemcp-verify-mounts", start_index)
    stop_index = log_text.index("instance stop", verify_index)
    assert start_index < verify_index < stop_index
    _assert_apptainer_join_uses_userns(log_text)
    assert not (state / "container.endpoint").exists()
    assert not (state / "ready").exists()
    assert not (Path(layout.private_sandbox) / "mnt/computemcp/data").exists()
    assert not (state / "writable-lock.holder.pid").exists()
    with contextlib.suppress(OSError):
        _kill_banner(state)

    # v2 fakeroot: successful verification publishes the endpoint and keeps
    # the instance running.
    ok_root = tmp_path / "fakeroot-ok"
    ok_root.mkdir()
    ok_tools = _make_tools(ok_root)
    env, _settings, state = _env_for(
        target,
        _plan(config, queue="q1"),
        tmp_path,
        ok_tools,
        job_id="v2-verify-fakeroot-ok",
    )
    prepared = _prepare(env, tmp_path, "v2-verify-fakeroot-ok")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = _settings_path_from(prepared)
    started = _start_container(
        settings_file,
        env,
        tmp_path,
        overrides={"COMPUTEMCP_DATA_PLAN_FILE": str(plan_path)},
    )
    try:
        assert started.returncode == 0, started.stderr
        assert (state / "container.endpoint").is_file()
        log_text = _runtime_log_text(ok_tools["log"])
        assert "instance start" in log_text
        assert "computemcp-verify-mounts" in log_text[log_text.index("instance start"):]
        _assert_apptainer_join_uses_userns(log_text)
        assert "instance stop" not in log_text
    finally:
        _kill_banner(state)

    # v2 clean SIF: failed verification stops before endpoint/digest publish.
    clean_root = tmp_path / "clean-fail"
    clean_root.mkdir()
    clean_tools = _make_tools(clean_root, verify_fail=True)
    clean_plan = _plan(config, queue="q1", environment="bench")
    env, _settings, clean_state = _env_for(
        target,
        clean_plan,
        tmp_path,
        clean_tools,
        job_id="v2-verify-clean-fail",
    )
    prepared = _prepare(env, tmp_path, "v2-verify-clean-fail")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = _settings_path_from(prepared)
    failed = _start_container(
        settings_file,
        env,
        tmp_path,
        overrides={"COMPUTEMCP_DATA_PLAN_FILE": str(plan_path)},
    )
    assert failed.returncode != 0
    assert "mount_not_active" in failed.stderr
    log_text = _runtime_log_text(clean_tools["log"])
    start_index = log_text.index("instance start")
    verify_index = log_text.index("computemcp-verify-mounts", start_index)
    stop_index = log_text.index("instance stop", verify_index)
    assert start_index < verify_index < stop_index
    _assert_apptainer_join_uses_userns(log_text)
    assert not (clean_state / "container.endpoint").exists()
    assert not (clean_state / "ready").exists()
    with contextlib.suppress(OSError):
        _kill_banner(clean_state)

    # v2 clean SIF: successful verification allows endpoint publication.
    clean_ok_root = tmp_path / "clean-ok"
    clean_ok_root.mkdir()
    clean_ok_tools = _make_tools(clean_ok_root)
    env, _settings, clean_state = _env_for(
        target,
        clean_plan,
        tmp_path,
        clean_ok_tools,
        job_id="v2-verify-clean-ok",
    )
    prepared = _prepare(env, tmp_path, "v2-verify-clean-ok")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = _settings_path_from(prepared)
    started = _start_container(
        settings_file,
        env,
        tmp_path,
        overrides={"COMPUTEMCP_DATA_PLAN_FILE": str(plan_path)},
    )
    try:
        assert started.returncode == 0, started.stderr
        assert (clean_state / "container.endpoint").is_file()
        assert (clean_state / "image.digest").is_file()
        log_text = _runtime_log_text(clean_ok_tools["log"])
        assert "computemcp-verify-mounts" in log_text
        _assert_apptainer_join_uses_userns(log_text)
    finally:
        _kill_banner(clean_state)


# -- prepared_sandbox reader reuse -----------------------------------------


def _tree_fingerprint(root: Path) -> list[tuple]:
    entries: list[tuple] = []
    for path in sorted(root.rglob("*")):
        rel = str(path.relative_to(root))
        st = path.lstat()
        if path.is_symlink():
            entries.append((rel, "link", os.readlink(path)))
        elif path.is_dir():
            entries.append((rel, "dir", st.st_mode & 0o777))
        else:
            entries.append(
                (
                    rel,
                    "file",
                    st.st_mode & 0o777,
                    hashlib.sha256(path.read_bytes()).hexdigest(),
                )
            )
    return entries


def _stop_container(settings_file: Path, env, cwd):
    return subprocess.run(
        [
            "bash",
            "-c",
            (
                f"source {shlex.quote(str(settings_file))}; "
                f"exec bash {shlex.quote(str(CONTAINER))} stop"
            ),
        ],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=cwd,
    )


def _marker_env(tmp_path: Path, writable: Path, job_id: str, state_name: str):
    bindir = tmp_path / "marker-bin"
    bindir.mkdir(exist_ok=True)
    _write_tool(bindir / "apptainer", "#!/bin/sh\nexit 0\n")
    state = tmp_path / "marker-states" / state_name
    state.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    env.pop("COMPUTEMCP_PREPARED_SANDBOX", None)
    env.update(
        {
            "PATH": str(bindir) + os.pathsep + os.environ.get("PATH", ""),
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "COMPUTEMCP_SYSTEM": "marker",
            "COMPUTEMCP_STORAGE_ROOT": str(tmp_path / "marker-storage"),
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
            "COMPUTEMCP_JOB_ID": job_id,
            "COMPUTEMCP_STATE_DIR": str(state),
            "COMPUTEMCP_CONTAINER_PORT": "0",
            "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAA test",
        }
    )
    return env


def _sandbox_marker(env, cwd, subcommand):
    return subprocess.run(
        ["bash", str(CONTAINER), "sandbox-marker", subcommand],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=cwd,
    )


def _prepared_overlay_probe_script() -> str:
    text = CONTAINER.read_text(encoding="utf-8")
    start = text.index("v2_assert_prepared_overlay() {")
    end = text.index("\n}\n", start) + 3
    result = subprocess.run(
        [
            "bash",
            "-c",
            "set -euo pipefail\n"
            + text[start:end]
            + "\nv2_assert_prepared_overlay",
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


def test_prepared_sandbox_absent_preserves_writer_path(tmp_path):
    """Without the flag the fakeroot writer argv and settings stay unchanged."""
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, settings, _state = _env_for(
        target, plan, tmp_path, tools, job_id="writer-default"
    )
    prepared = _prepare(env, tmp_path, "writer-default")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = _settings_path_from(prepared)
    assert "COMPUTEMCP_PREPARED_SANDBOX" not in settings_file.read_text(
        encoding="utf-8"
    )
    started = _start_container(settings_file, env, tmp_path)
    assert started.returncode == 0, started.stderr
    try:
        log_text = _runtime_log_text(tools["log"])
        start_line = [
            line for line in log_text.splitlines() if "instance start" in line
        ][-1]
        assert (
            "instance start --fakeroot --writable --containall "
            "--no-mount home,cwd,hostfs,bind-paths" in start_line
        ), start_line
        assert "--writable-tmpfs" not in start_line, start_line
        assert f"--bind {_state}/runtime/tmp:/tmp" not in start_line, start_line
        assert "computemcp-overlay-probe" not in log_text, log_text
    finally:
        _stop_container(settings_file, env, tmp_path)
        _kill_banner(Path(env["COMPUTEMCP_STATE_DIR"]))


def test_prepared_sandbox_reader_interactive_argv_marker_and_no_sandbox_write(
    tmp_path,
):
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)

    missing_env, _settings, _ = _env_for(
        target,
        plan,
        tmp_path,
        tools,
        job_id="reader-missing",
        extra={"COMPUTEMCP_PREPARED_SANDBOX": "1"},
    )
    missing = _prepare(missing_env, tmp_path, "reader-missing")
    assert missing.returncode == 1, (missing.returncode, missing.stderr)
    assert (
        "Missing writable sandbox; prepare it with a writer job first."
        in missing.stderr
    ), missing.stderr

    writer_env, writer_settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="writer-prep"
    )
    writer_prep = _prepare(writer_env, tmp_path, "writer-prep")
    assert writer_prep.returncode == 0, writer_prep.stderr
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    writable = Path(layout.private_sandbox)
    before = _tree_fingerprint(writable)

    reader_env, settings, reader_state = _env_for(
        target,
        plan,
        tmp_path,
        tools,
        job_id="reader-int",
        extra={"COMPUTEMCP_PREPARED_SANDBOX": "1"},
    )
    reader_prep = _prepare(reader_env, tmp_path, "reader-int")
    assert reader_prep.returncode == 0, reader_prep.stderr
    settings_file = _settings_path_from(reader_prep)
    settings_text = settings_file.read_text(encoding="utf-8")
    assert "COMPUTEMCP_PREPARED_SANDBOX" in settings_text
    assert _tree_fingerprint(writable) == before
    assert not Path(str(writable) + ".writer").exists()
    host_home = Path(layout.private_home).resolve()
    identity_dir = Path(settings["COMPUTEMCP_IMAGE_DIR"]) / "identity"
    assert (host_home / ".ssh" / "authorized_keys").is_file()

    started = _start_container(settings_file, reader_env, tmp_path)
    assert started.returncode == 0, started.stderr
    try:
        log_text = _runtime_log_text(tools["log"])
        start_line = [
            line for line in log_text.splitlines() if "instance start" in line
        ][-1]
        assert (
            "instance start --fakeroot --containall --writable-tmpfs "
            "--no-mount home,cwd,hostfs,bind-paths" in start_line
        ), start_line
        assert " --writable " not in start_line, start_line
        assert f"--bind {host_home}:/root" in start_line, start_line
        assert (
            f"--bind {host_home}:/home/{settings['COMPUTEMCP_SSH_USER']}"
            in start_line
        ), start_line
        assert (
            f"--bind {identity_dir}:/computemcp-identity:ro" in start_line
        ), start_line
        assert (
            f"--bind {reader_state}/runtime:/computemcp-runtime" in start_line
        ), start_line
        assert f"--bind {reader_state}/runtime/run:/run" in start_line, start_line
        assert f"--bind {reader_state}/runtime/tmp:/tmp" in start_line, start_line
        assert str(writable) in start_line, start_line
        assert layout.sandbox_template not in start_line, start_line
        probe_calls = [
            line
            for line in log_text.splitlines()
            if line.startswith("apptainer exec --userns --cleanenv instance://")
        ]
        assert probe_calls, log_text
        assert "computemcp-overlay-probe" in log_text, log_text
        marker = Path(str(writable) + ".readers") / "reader-int"
        assert marker.is_file()
        assert (marker.stat().st_mode & 0o777) == 0o600
        assert not (reader_state / "writable-lock.holder.pid").exists()
        lock_path = Path(str(writable) + ".lock")
        with lock_path.open("a+") as lock:
            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
    finally:
        stopped = _stop_container(settings_file, reader_env, tmp_path)
        _kill_banner(reader_state)
    assert stopped.returncode == 0, stopped.stderr
    assert not Path(str(writable) + ".readers").exists()
    terminal = reader_state / "terminal.json"
    assert terminal.is_file() and not terminal.is_symlink()
    assert (terminal.stat().st_mode & 0o777) == 0o600
    assert list(reader_state.glob(".terminal.json.tmp*")) == []
    terminal_payload = json.loads(terminal.read_text(encoding="utf-8"))
    assert terminal_payload["job_id"] == "reader-int"
    assert terminal_payload["terminal"] is True
    assert _tree_fingerprint(writable) == before


def test_prepared_sandbox_reader_interactive_probe_failure_cleans_marker(
    tmp_path,
):
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    writer_root = tmp_path / "probe-fail-writer-tools"
    writer_root.mkdir()
    writer_tools = _make_tools(writer_root)
    writer_env, _settings, _ = _env_for(
        target, plan, tmp_path, writer_tools, job_id="probe-fail-writer"
    )
    writer_prep = _prepare(writer_env, tmp_path, "probe-fail-writer")
    assert writer_prep.returncode == 0, writer_prep.stderr
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    writable = Path(layout.private_sandbox)
    before = _tree_fingerprint(writable)

    fail_root = tmp_path / "probe-fail-reader-tools"
    fail_root.mkdir()
    fail_tools = _make_tools(fail_root, exec_fail_userns_instance=True)
    prep_env, _settings, _ = _env_for(
        target,
        plan,
        tmp_path,
        writer_tools,
        job_id="probe-fail-reader",
        extra={"COMPUTEMCP_PREPARED_SANDBOX": "1"},
    )
    reader_prep = _prepare(prep_env, tmp_path, "probe-fail-reader")
    assert reader_prep.returncode == 0, reader_prep.stderr
    settings_file = _settings_path_from(reader_prep)
    reader_env, _settings, reader_state = _env_for(
        target,
        plan,
        tmp_path,
        fail_tools,
        job_id="probe-fail-reader",
        extra={"COMPUTEMCP_PREPARED_SANDBOX": "1"},
    )

    started = _start_container(settings_file, reader_env, tmp_path)
    assert started.returncode == 1, (started.returncode, started.stderr)
    log_text = _runtime_log_text(fail_tools["log"])
    assert "instance start" in log_text
    assert "exec --userns --cleanenv instance://" in log_text
    assert "instance stop" in log_text
    readers_dir = Path(str(writable) + ".readers")
    assert not (readers_dir / "probe-fail-reader").exists()
    assert not readers_dir.exists()
    terminal = reader_state / "terminal.json"
    assert terminal.is_file() and not terminal.is_symlink()
    assert (terminal.stat().st_mode & 0o777) == 0o600
    assert list(reader_state.glob(".terminal.json.tmp*")) == []
    payload = json.loads(terminal.read_text(encoding="utf-8"))
    assert payload["job_id"] == "probe-fail-reader"
    assert payload["terminal"] is True
    assert payload["source"] == "computemcp-container:start-failed"
    _kill_banner(reader_state)
    assert _tree_fingerprint(writable) == before


def test_prepared_sandbox_reader_interactive_data_mount_skips_prep_and_cleanup(
    tmp_path,
):
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    writer_env, _settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="dm-writer"
    )
    writer_prep = _prepare(writer_env, tmp_path, "dm-writer")
    assert writer_prep.returncode == 0, writer_prep.stderr
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    writable = Path(layout.private_sandbox)
    source = tmp_path / "dm-source"
    source.mkdir()
    plan_path = _write_runtime_data_plan(tmp_path, source)
    destination = "/mnt/computemcp/data"
    # A malformed tracking sidecar would fail both destination preparation
    # and cleanup; the reader must skip both and leave it untouched.
    sidecar = Path(str(writable) + ".data-mount-dirs.json")
    sidecar.write_text("not-json\n", encoding="utf-8")
    sidecar.chmod(0o600)
    before = _tree_fingerprint(writable)

    reader_env, _settings, reader_state = _env_for(
        target,
        plan,
        tmp_path,
        tools,
        job_id="dm-reader",
        extra={"COMPUTEMCP_PREPARED_SANDBOX": "1"},
    )
    reader_prep = _prepare(reader_env, tmp_path, "dm-reader")
    assert reader_prep.returncode == 0, reader_prep.stderr
    settings_file = _settings_path_from(reader_prep)
    started = _start_container(
        settings_file,
        reader_env,
        tmp_path,
        overrides={"COMPUTEMCP_DATA_PLAN_FILE": str(plan_path)},
    )
    try:
        assert started.returncode == 0, started.stderr
        log_text = _runtime_log_text(tools["log"])
        start_line = [
            line for line in log_text.splitlines() if "instance start" in line
        ][-1]
        assert f"--bind {source}:{destination}:ro" in start_line, start_line
        assert not (writable / destination.lstrip("/")).exists()
        assert sidecar.read_text(encoding="utf-8") == "not-json\n"
        assert not list(reader_state.glob("data-mount-dirs.active.*"))
        stopped = _stop_container(settings_file, reader_env, tmp_path)
    finally:
        _kill_banner(reader_state)
    assert stopped.returncode == 0, stopped.stderr
    assert not (writable / destination.lstrip("/")).exists()
    assert sidecar.read_text(encoding="utf-8") == "not-json\n"
    assert not list(reader_state.glob("data-mount-dirs.active.*"))
    assert (reader_state / "terminal.json").is_file()
    assert _tree_fingerprint(writable) == before


def test_prepared_sandbox_reader_headless_argv_and_marker_requirement(tmp_path):
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    writer_env, _settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="writer-h"
    )
    writer_prep = _prepare(writer_env, tmp_path, "writer-h")
    assert writer_prep.returncode == 0, writer_prep.stderr
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    writable = Path(layout.private_sandbox)
    before = _tree_fingerprint(writable)

    reader_env, settings, reader_state = _env_for(
        target,
        plan,
        tmp_path,
        tools,
        job_id="reader-h",
        extra={"COMPUTEMCP_PREPARED_SANDBOX": "1"},
    )
    reader_prep = _prepare(reader_env, tmp_path, "reader-h")
    assert reader_prep.returncode == 0, reader_prep.stderr
    settings_file = _settings_path_from(reader_prep)
    (reader_state / "run.argv").write_bytes(b"/bin/true\x00")
    (reader_state / "run.env").write_bytes(b"")
    (reader_state / "run.cwd").write_text(
        f"/home/{settings['COMPUTEMCP_SSH_USER']}\n", encoding="utf-8"
    )

    def run_headless(held: bool):
        exports = "export COMPUTEMCP_RUN_MODE=headless; "
        if held:
            exports += "export COMPUTEMCP_SANDBOX_MARKER_HELD=1; "
        else:
            exports += "unset COMPUTEMCP_SANDBOX_MARKER_HELD; "
        return subprocess.run(
            [
                "bash",
                "-c",
                f"source {shlex.quote(str(settings_file))}; {exports}"
                f"exec bash {shlex.quote(str(CONTAINER))} run",
            ],
            capture_output=True,
            text=True,
            timeout=60,
            env=reader_env,
            cwd=tmp_path,
        )

    refused = run_headless(held=False)
    assert refused.returncode == 2, (refused.returncode, refused.stderr)
    assert (
        "prepared_sandbox headless run requires a managed job reader marker."
        in refused.stderr
    ), refused.stderr

    ran = run_headless(held=True)
    assert ran.returncode == 0, (ran.returncode, ran.stderr)
    log_text = _runtime_log_text(tools["log"])
    host_home = Path(layout.private_home).resolve()
    run_lines = [
        line
        for line in log_text.splitlines()
        if line.startswith("apptainer exec --fakeroot --containall --cleanenv")
    ]
    assert run_lines, log_text
    run_line = run_lines[-1]
    assert (
        "exec --fakeroot --containall --cleanenv "
        "--no-mount home,cwd,hostfs,bind-paths --writable-tmpfs --pwd"
    ) in run_line, run_line
    assert " --writable " not in run_line, run_line
    assert f"--bind {host_home}:/root" in run_line
    assert (
        f"--bind {host_home}:/home/{settings['COMPUTEMCP_SSH_USER']}"
        in run_line
    )
    assert f"--bind {reader_state}/runtime/run:/run" in run_line
    assert f"--bind {reader_state}/runtime/tmp:/tmp" in run_line
    assert str(writable) in run_line
    assert layout.sandbox_template not in run_line
    assert "/bin/sh -c" in run_line
    assert "prepared_sandbox requires a writable tmpfs overlay" in log_text
    assert _tree_fingerprint(writable) == before


def test_prepared_sandbox_headless_direct_reader_refused(tmp_path):
    _path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    writer_env, _settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="headless-direct-writer"
    )
    writer_prep = _prepare(writer_env, tmp_path, "headless-direct-writer")
    assert writer_prep.returncode == 0, writer_prep.stderr
    reader_env, settings, reader_state = _env_for(
        target,
        plan,
        tmp_path,
        tools,
        job_id="headless-direct-reader",
        extra={"COMPUTEMCP_PREPARED_SANDBOX": "1"},
    )
    reader_prep = _prepare(reader_env, tmp_path, "headless-direct-reader")
    assert reader_prep.returncode == 0, reader_prep.stderr
    settings_file = _settings_path_from(reader_prep)
    (reader_state / "run.argv").write_bytes(b"/bin/true\x00")
    (reader_state / "run.env").write_bytes(b"")
    (reader_state / "run.cwd").write_text(
        f"/home/{settings['COMPUTEMCP_SSH_USER']}\n", encoding="utf-8"
    )
    target_state = (
        Path(settings["COMPUTEMCP_STORAGE_ROOT"])
        / settings["COMPUTEMCP_SYSTEM"]
        / "state"
    )
    apptainer_log = Path(tools["log"])
    before_log = (
        apptainer_log.read_text(encoding="utf-8")
        if apptainer_log.exists()
        else ""
    )
    run_env = dict(reader_env)
    run_env["COMPUTEMCP_APPTAINER_PROBE"] = "true"
    run_env["COMPUTEMCP_APPTAINER_ROOT_MAPPED_PROBE"] = "true"
    refused = subprocess.run(
        [
            "bash",
            "-c",
            f"source {shlex.quote(str(settings_file))}; "
            "export COMPUTEMCP_RUN_MODE=headless; "
            "export COMPUTEMCP_SANDBOX_MARKER_HELD=1; "
            "export COMPUTEMCP_JOB_ID=default; "
            f"export COMPUTEMCP_STATE_DIR={shlex.quote(str(target_state))}; "
            f"exec bash {shlex.quote(str(CONTAINER))} run",
        ],
        capture_output=True,
        text=True,
        timeout=60,
        env=run_env,
        cwd=tmp_path,
    )
    assert refused.returncode == 2, (refused.returncode, refused.stderr)
    assert "direct runs are not supported." in refused.stderr, refused.stderr
    after_log = (
        apptainer_log.read_text(encoding="utf-8")
        if apptainer_log.exists()
        else ""
    )
    new_log_lines = after_log[len(before_log):].splitlines()
    # Only the runtime prerequisite version check may run; no container exec,
    # instance or build invocation may happen for a refused direct reader.
    assert all(
        line == "apptainer --version" for line in new_log_lines
    ), new_log_lines


def _run_overlay_probe(
    probe: str, mountinfo: Path, probe_root: Path | None = None
):
    env = dict(os.environ)
    env["COMPUTEMCP_OVERLAY_MOUNTINFO"] = str(mountinfo)
    if probe_root is None:
        env.pop("COMPUTEMCP_OVERLAY_PROBE_ROOT", None)
    else:
        env["COMPUTEMCP_OVERLAY_PROBE_ROOT"] = str(probe_root)
    return subprocess.run(
        ["/bin/sh", "-c", probe, "computemcp-overlay-probe"],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
    )


def test_prepared_sandbox_overlay_probe_fail_closed(tmp_path):
    probe = _prepared_overlay_probe_script()
    assert "computemcp-overlay-probe.$$" in probe
    assert "COMPUTEMCP_OVERLAY_MOUNTINFO" in probe
    assert "COMPUTEMCP_OVERLAY_PROBE_ROOT" in probe
    non_overlay = tmp_path / "mountinfo-ext4"
    non_overlay.write_text(
        "36 35 0:1 / / rw,relatime - ext4 /dev/root rw\n", encoding="utf-8"
    )
    failed = _run_overlay_probe(probe, non_overlay)
    assert failed.returncode == 1, failed.stderr
    assert (
        "prepared_sandbox requires a writable tmpfs overlay: "
        "root filesystem is ext4, not overlay" in failed.stderr
    ), failed.stderr

    overlay_root = tmp_path / "probe-root"
    overlay_root.mkdir()
    overlay = tmp_path / "mountinfo-overlay"
    overlay.write_text(
        "36 35 0:1 / / rw,relatime shared:1 - overlay overlay rw\n",
        encoding="utf-8",
    )
    ok = _run_overlay_probe(probe, overlay, overlay_root)
    assert ok.returncode == 0, ok.stderr
    assert list(overlay_root.iterdir()) == []

    fuse = tmp_path / "mountinfo-fuse"
    fuse.write_text(
        "36 35 0:1 / / rw,relatime - fuse-overlayfs overlay rw\n",
        encoding="utf-8",
    )
    fuse_ok = _run_overlay_probe(probe, fuse, overlay_root)
    assert fuse_ok.returncode == 0, fuse_ok.stderr

    missing_root = tmp_path / "missing-probe-root"
    write_failed = _run_overlay_probe(probe, overlay, missing_root)
    assert write_failed.returncode == 1, write_failed.stderr
    assert (
        "prepared_sandbox requires a writable tmpfs overlay: "
        "root filesystem write failed:" in write_failed.stderr
    ), write_failed.stderr


def test_prepared_sandbox_headless_overlay_probe_wrapper_passes_user_argv(
    tmp_path,
):
    """The constructed headless wrapper keeps the user argv intact.

    The probe runs first inside the reader container; environment variables
    supply the test mountinfo/root while the real user command follows as
    positional arguments (`$@`) until `exec "$@"`.
    """
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    writer_env, _settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="probe-src-writer"
    )
    writer_prep = _prepare(writer_env, tmp_path, "probe-src-writer")
    assert writer_prep.returncode == 0, writer_prep.stderr

    reader_env, settings, reader_state = _env_for(
        target,
        plan,
        tmp_path,
        tools,
        job_id="probe-src-reader",
        extra={"COMPUTEMCP_PREPARED_SANDBOX": "1"},
    )
    reader_prep = _prepare(reader_env, tmp_path, "probe-src-reader")
    assert reader_prep.returncode == 0, reader_prep.stderr
    settings_file = _settings_path_from(reader_prep)
    sentinel = tmp_path / "probe-src-user-ran"
    run_command = f"printf 'USER_RAN\\n'; : > {sentinel}"
    (reader_state / "run.argv").write_bytes(
        b"/bin/sh\x00-c\x00" + run_command.encode("utf-8") + b"\x00"
    )
    (reader_state / "run.env").write_bytes(b"")
    (reader_state / "run.cwd").write_text(
        f"/home/{settings['COMPUTEMCP_SSH_USER']}\n", encoding="utf-8"
    )

    log = tools["log"]
    _write_tool(
        tools["bindir"] / "apptainer",
        textwrap.dedent(
            f"""\
            #!/usr/bin/env bash
            set -euo pipefail
            printf 'apptainer %s\\n' "$*" >> {log}
            case "${{1:-}}" in
              --version) echo "apptainer version 1.3.3"; exit 0 ;;
              exec)
                args=("$@")
                is_wrapper=0
                for ((i = 1; i < ${{#args[@]}}; i++)); do
                  if [ "${{args[$i]}}" = "computemcp-overlay-probe" ]; then
                    is_wrapper=1
                    break
                  fi
                done
                if [ "$is_wrapper" != 1 ]; then
                  exit 0
                fi
                for ((i = 1; i < ${{#args[@]}}; i++)); do
                  if [ "${{args[$i]}}" = "/bin/sh" ]; then
                    exec "${{args[@]:$i}}"
                  fi
                done
                exit 1 ;;
              *) exit 0 ;;
            esac
            """
        ),
    )

    overlay_root = tmp_path / "wrapper-probe-root"
    overlay_root.mkdir()
    overlay = tmp_path / "wrapper-mountinfo-overlay"
    overlay.write_text(
        "36 35 0:1 / / rw,relatime shared:1 - overlay overlay rw\n",
        encoding="utf-8",
    )
    non_overlay = tmp_path / "wrapper-mountinfo-ext4"
    non_overlay.write_text(
        "36 35 0:1 / / rw,relatime - ext4 /dev/root rw\n", encoding="utf-8"
    )

    def run_headless(mountinfo: Path):
        env = dict(reader_env)
        env["COMPUTEMCP_OVERLAY_MOUNTINFO"] = str(mountinfo)
        env["COMPUTEMCP_OVERLAY_PROBE_ROOT"] = str(overlay_root)
        exports = (
            "export COMPUTEMCP_RUN_MODE=headless; "
            "export COMPUTEMCP_SANDBOX_MARKER_HELD=1; "
        )
        return subprocess.run(
            [
                "bash",
                "-c",
                f"source {shlex.quote(str(settings_file))}; {exports}"
                f"exec bash {shlex.quote(str(CONTAINER))} run",
            ],
            capture_output=True,
            text=True,
            timeout=60,
            env=env,
            cwd=tmp_path,
        )

    ok = run_headless(overlay)
    assert ok.returncode == 0, (ok.returncode, ok.stdout, ok.stderr)
    assert "USER_RAN" in ok.stdout, (ok.stdout, ok.stderr)
    assert sentinel.is_file()
    assert list(overlay_root.iterdir()) == []

    sentinel.unlink()
    refused = run_headless(non_overlay)
    assert refused.returncode == 1, (refused.returncode, refused.stderr)
    assert (
        "prepared_sandbox requires a writable tmpfs overlay: "
        "root filesystem is ext4, not overlay" in refused.stderr
    ), refused.stderr
    assert not sentinel.exists(), refused.stdout
    assert "USER_RAN" not in refused.stdout


def test_prepared_sandbox_marker_protocol_both_directions_and_pruning(tmp_path):
    writable = tmp_path / "writable" / "sandbox"
    writable.mkdir(parents=True)
    writer_path = Path(str(writable) + ".writer")
    readers_dir = Path(str(writable) + ".readers")
    storage_root = tmp_path / "marker-storage"
    system = "marker"

    env_one = _marker_env(tmp_path, writable, "job-one", "s1")
    env_two = _marker_env(tmp_path, writable, "job-two", "s2")
    env_reader = _marker_env(tmp_path, writable, "job-reader", "s3")

    acquired = _sandbox_marker(env_one, tmp_path, "writer-acquire")
    assert acquired.returncode == 0, acquired.stderr
    assert writer_path.is_file()
    assert (writer_path.stat().st_mode & 0o777) == 0o600
    content = writer_path.read_text(encoding="utf-8")
    assert "job_id=job-one" in content
    assert "pid=" in content and "host=" in content and "at=" in content

    second_writer = _sandbox_marker(env_two, tmp_path, "writer-acquire")
    assert second_writer.returncode == 75, second_writer.stderr
    assert (
        f"Prepared sandbox {writable} is busy: readers are active or a "
        "writer marker is present." in second_writer.stderr
    ), second_writer.stderr
    assert writer_path.is_file()

    blocked_reader = _sandbox_marker(env_reader, tmp_path, "reader-acquire")
    assert blocked_reader.returncode == 75, blocked_reader.stderr
    assert (
        f"Prepared sandbox {writable} is being written; refusing a reader."
        in blocked_reader.stderr
    ), blocked_reader.stderr
    assert not (readers_dir / "job-reader").exists()

    wrong_release = _sandbox_marker(env_two, tmp_path, "writer-release")
    assert wrong_release.returncode == 0
    assert writer_path.is_file()
    released = _sandbox_marker(env_one, tmp_path, "writer-release")
    assert released.returncode == 0
    assert not writer_path.exists()

    reader_ok = _sandbox_marker(env_reader, tmp_path, "reader-acquire")
    assert reader_ok.returncode == 0, reader_ok.stderr
    marker = readers_dir / "job-reader"
    assert marker.is_file()
    assert (marker.stat().st_mode & 0o777) == 0o600
    assert "job_id=job-reader" in marker.read_text(encoding="utf-8")

    duplicate = _sandbox_marker(env_reader, tmp_path, "reader-acquire")
    assert duplicate.returncode == 75, duplicate.stderr
    assert (
        f"Prepared sandbox reader marker {marker} already exists."
        in duplicate.stderr
    ), duplicate.stderr

    blocked_writer = _sandbox_marker(env_one, tmp_path, "writer-acquire")
    assert blocked_writer.returncode == 75, blocked_writer.stderr
    assert "is busy" in blocked_writer.stderr, blocked_writer.stderr
    assert not writer_path.exists()
    assert marker.is_file()

    reader_released = _sandbox_marker(env_reader, tmp_path, "reader-release")
    assert reader_released.returncode == 0
    assert not marker.exists()
    assert not readers_dir.exists()

    # A stale reader marker is pruned by a writer only when the owning job's
    # state directory holds a regular non-symlink terminal.json.
    stale = readers_dir / "terminal-job"
    readers_dir.mkdir(mode=0o700)
    stale.write_text("job_id=terminal-job\n", encoding="utf-8")
    job_state = storage_root / system / "state" / "jobs" / "terminal-job"
    job_state.mkdir(parents=True)
    live_env = _marker_env(tmp_path, writable, "job-live", "s-live")
    no_terminal = _sandbox_marker(live_env, tmp_path, "writer-acquire")
    assert no_terminal.returncode == 75, no_terminal.stderr
    assert stale.exists()

    (job_state / "terminal.json").symlink_to(tmp_path / "does-not-exist")
    symlink_terminal = _sandbox_marker(live_env, tmp_path, "writer-acquire")
    assert symlink_terminal.returncode == 75, symlink_terminal.stderr
    assert stale.exists()
    (job_state / "terminal.json").unlink()

    # An empty or contentless terminal file is not terminal evidence.
    (job_state / "terminal.json").write_text("", encoding="utf-8")
    empty_terminal = _sandbox_marker(live_env, tmp_path, "writer-acquire")
    assert empty_terminal.returncode == 75, empty_terminal.stderr
    assert stale.exists()
    (job_state / "terminal.json").write_text("  \n", encoding="utf-8")
    blank_terminal = _sandbox_marker(live_env, tmp_path, "writer-acquire")
    assert blank_terminal.returncode == 75, blank_terminal.stderr
    assert stale.exists()
    (job_state / "terminal.json").write_text("{}\n", encoding="utf-8")
    contentless_terminal = _sandbox_marker(live_env, tmp_path, "writer-acquire")
    assert contentless_terminal.returncode == 75, contentless_terminal.stderr
    assert stale.exists()
    (job_state / "terminal.json").write_text("not-json\n", encoding="utf-8")
    malformed_terminal = _sandbox_marker(live_env, tmp_path, "writer-acquire")
    assert malformed_terminal.returncode == 75, malformed_terminal.stderr
    assert stale.exists()
    (job_state / "terminal.json").write_text(
        '{"job_id":"terminal-job","terminal":true,"state":"terminal"}\n',
        encoding="utf-8",
    )
    pruned = _sandbox_marker(live_env, tmp_path, "writer-acquire")
    assert pruned.returncode == 0, pruned.stderr
    assert not stale.exists()
    assert writer_path.is_file()
    assert _sandbox_marker(live_env, tmp_path, "writer-release").returncode == 0

    # Gateway-mirrored terminal records carry state without a "terminal" key;
    # pruning accepts them, while non-terminal or foreign records refuse.
    stale.write_text("job_id=terminal-job\n", encoding="utf-8")
    (job_state / "terminal.json").write_text(
        '{"job_id":"terminal-job","state":"running"}\n', encoding="utf-8"
    )
    running_terminal = _sandbox_marker(live_env, tmp_path, "writer-acquire")
    assert running_terminal.returncode == 75, running_terminal.stderr
    assert stale.exists()
    (job_state / "terminal.json").write_text(
        '{"job_id":"other-job","terminal":true,"state":"terminal"}\n',
        encoding="utf-8",
    )
    foreign_terminal = _sandbox_marker(live_env, tmp_path, "writer-acquire")
    assert foreign_terminal.returncode == 75, foreign_terminal.stderr
    assert stale.exists()
    (job_state / "terminal.json").write_text(
        '{"job_id":"terminal-job","state":"terminal"}\n', encoding="utf-8"
    )
    state_only = _sandbox_marker(live_env, tmp_path, "writer-acquire")
    assert state_only.returncode == 0, state_only.stderr
    assert not stale.exists()
    assert writer_path.is_file()
    assert _sandbox_marker(live_env, tmp_path, "writer-release").returncode == 0

    # A large pretty-printed gateway mirror (scheduler evidence plus id lists)
    # exceeds the old 4096-byte cap but remains valid terminal evidence.
    stale.write_text("job_id=terminal-job\n", encoding="utf-8")
    large_document = {
        "job_id": "terminal-job",
        "state": "terminal",
        "scheduler_evidence": "e" * 2048,
        "conflicting_slurm_job_ids": [str(i) for i in range(100)],
        "resolved_slurm_job_ids": [str(i) for i in range(100)],
        "slurm_job_ids": [str(i) for i in range(100)],
        "marker_source": "gateway:job-store",
    }
    large_text = json.dumps(large_document, sort_keys=True, indent=2) + "\n"
    assert len(large_text.encode("utf-8")) > 4096
    (job_state / "terminal.json").write_text(large_text, encoding="utf-8")
    large_pruned = _sandbox_marker(live_env, tmp_path, "writer-acquire")
    assert large_pruned.returncode == 0, large_pruned.stderr
    assert not stale.exists()
    assert writer_path.is_file()
    assert _sandbox_marker(live_env, tmp_path, "writer-release").returncode == 0

    # A canonical per-job COMPUTEMCP_STATE_DIR derives the sibling jobs
    # directory (<storage>/<system>/state/jobs/<id>), matching the path the
    # gateway JobStore mirror and the OBSERVE helper write.
    canonical_state = (
        tmp_path / "cluster" / "live" / "state" / "jobs" / "sibling-writer"
    )
    canonical_state.mkdir(parents=True)
    sibling_dir = canonical_state.parent / "sibling-reader"
    sibling_dir.mkdir()
    (sibling_dir / "terminal.json").write_text(
        '{"job_id":"sibling-reader","terminal":true,"state":"terminal"}\n',
        encoding="utf-8",
    )
    sibling_marker = readers_dir / "sibling-reader"
    readers_dir.mkdir(mode=0o700, exist_ok=True)
    sibling_marker.write_text("job_id=sibling-reader\n", encoding="utf-8")
    canonical_env = _marker_env(tmp_path, writable, "sibling-writer", "canonical")
    canonical_env["COMPUTEMCP_STATE_DIR"] = str(canonical_state)
    canonical_prune = _sandbox_marker(canonical_env, tmp_path, "writer-acquire")
    assert canonical_prune.returncode == 0, canonical_prune.stderr
    assert not sibling_marker.exists()
    assert (
        _sandbox_marker(canonical_env, tmp_path, "writer-release").returncode
        == 0
    )

    # A stale writer marker is never pruned automatically, even when its job
    # has a terminal.json.
    stale_writer = writer_path
    stale_writer.write_text(
        "job_id=dead-job\npid=1\nhost=nowhere\nat=1\n", encoding="utf-8"
    )
    dead_state = storage_root / system / "state" / "jobs" / "dead-job"
    dead_state.mkdir(parents=True)
    (dead_state / "terminal.json").write_text(
        '{"job_id":"dead-job","terminal":true,"state":"terminal"}\n',
        encoding="utf-8",
    )
    refused = _sandbox_marker(env_one, tmp_path, "writer-acquire")
    assert refused.returncode == 75, refused.stderr
    assert stale_writer.is_file()
    stale_reader = _sandbox_marker(env_reader, tmp_path, "reader-acquire")
    assert stale_reader.returncode == 75, stale_reader.stderr
    assert "is being written; refusing a reader." in stale_reader.stderr


def test_prepared_sandbox_marker_refuses_symlink_reader_marker_directory(
    tmp_path,
):
    writable = tmp_path / "writable-symlink" / "sandbox"
    writable.mkdir(parents=True)
    readers_dir = Path(str(writable) + ".readers")
    target_dir = tmp_path / "symlink-target"
    target_dir.mkdir()
    readers_dir.symlink_to(target_dir, target_is_directory=True)
    reader_env = _marker_env(tmp_path, writable, "symlink-reader", "sr1")
    writer_env = _marker_env(tmp_path, writable, "symlink-writer", "sr2")

    for env, subcommand in (
        (reader_env, "reader-acquire"),
        (writer_env, "writer-acquire"),
    ):
        refused = _sandbox_marker(env, tmp_path, subcommand)
        assert refused.returncode == 75, (subcommand, refused.stderr)
        assert (
            "refusing unsafe reader marker directory: "
            f"{readers_dir}" in refused.stderr
        ), (subcommand, refused.stderr)
    assert list(target_dir.iterdir()) == []
    assert not Path(str(writable) + ".writer").exists()
    assert not Path(str(writable) + ".writer").is_symlink()

    readers_dir.unlink()
    writer_target = tmp_path / "writer-symlink-target"
    writer_target.mkdir()
    writer_path = Path(str(writable) + ".writer")
    writer_path.symlink_to(writer_target / "marker")
    writer_refused = _sandbox_marker(writer_env, tmp_path, "writer-acquire")
    assert writer_refused.returncode == 75, writer_refused.stderr
    assert list(writer_target.iterdir()) == []
    assert writer_path.is_symlink()


def test_prepared_sandbox_reader_acquire_refuses_missing_sandbox_without_dirs(
    tmp_path,
):
    writable = tmp_path / "missing-parent" / "sandbox"
    env = _marker_env(tmp_path, writable, "missing-reader", "missing")
    refused = _sandbox_marker(env, tmp_path, "reader-acquire")
    assert refused.returncode == 1, refused.stderr
    assert (
        "Missing writable sandbox; prepare it with a writer job first."
        in refused.stderr
    ), refused.stderr
    assert not writable.exists()
    assert not writable.parent.exists()
    assert not Path(str(writable) + ".readers").exists()


def test_prepared_sandbox_direct_reader_invocations_refuse_and_isolate_state(
    tmp_path,
):
    writable = tmp_path / "writable-direct" / "sandbox"
    writable.mkdir(parents=True)
    readers_dir = Path(str(writable) + ".readers")
    # Two direct/legacy invocations share the target-level state directory.
    env_a = _marker_env(tmp_path, writable, "default", "target-state")
    env_b = _marker_env(tmp_path, writable, "default", "target-state")
    shared_state = Path(env_a["COMPUTEMCP_STATE_DIR"])
    for env in (env_a, env_b):
        acquired = _sandbox_marker(env, tmp_path, "reader-acquire")
        assert acquired.returncode == 2, (acquired.returncode, acquired.stderr)
        assert (
            "prepared_sandbox requires a managed job identity"
            in acquired.stderr
        ), acquired.stderr
    assert not readers_dir.exists()
    assert not (shared_state / "sandbox-marker.reader").exists()
    # Neither release can see or delete an existing legacy direct marker.
    readers_dir.mkdir(mode=0o700)
    sentinel = readers_dir / "direct-999-otherhost"
    sentinel.write_text("job_id=default\n", encoding="utf-8")
    for env in (env_a, env_b):
        released = _sandbox_marker(env, tmp_path, "reader-release")
        assert released.returncode == 2, (released.returncode, released.stderr)
        assert (
            "prepared_sandbox requires a managed job identity"
            in released.stderr
        ), released.stderr
    assert sentinel.is_file()
    assert not (shared_state / "sandbox-marker.reader").exists()


def test_prepared_sandbox_direct_start_without_managed_job_id_refused(tmp_path):
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    writer_env, _settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="direct-refuse-writer"
    )
    writer_prep = _prepare(writer_env, tmp_path, "direct-refuse-writer")
    assert writer_prep.returncode == 0, writer_prep.stderr
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    writable = Path(layout.private_sandbox)
    reader_env, settings, _reader_state = _env_for(
        target,
        plan,
        tmp_path,
        tools,
        job_id="direct-refuse-reader",
        extra={"COMPUTEMCP_PREPARED_SANDBOX": "1"},
    )
    reader_prep = _prepare(reader_env, tmp_path, "direct-refuse-reader")
    assert reader_prep.returncode == 0, reader_prep.stderr
    settings_file = _settings_path_from(reader_prep)
    target_state = (
        Path(settings["COMPUTEMCP_STORAGE_ROOT"])
        / settings["COMPUTEMCP_SYSTEM"]
        / "state"
    )
    started = _start_container(
        settings_file,
        reader_env,
        tmp_path,
        overrides={
            "COMPUTEMCP_JOB_ID": "default",
            "COMPUTEMCP_STATE_DIR": str(target_state),
        },
    )
    assert started.returncode == 2, (started.returncode, started.stderr)
    assert (
        "prepared_sandbox requires a managed job identity"
        in started.stderr
    ), started.stderr
    assert not Path(str(writable) + ".readers").exists()
    assert not (target_state / "sandbox-marker.reader").exists()


def _stop_order_env(tmp_path):
    writable = tmp_path / "stop-order-writable" / "sandbox"
    writable.mkdir(parents=True)
    readers_dir = Path(str(writable) + ".readers")
    readers_dir.mkdir(mode=0o700)
    marker = readers_dir / "reader-stop"
    marker.write_text("job_id=reader-stop\n", encoding="utf-8")
    state = tmp_path / "stop-order-state"
    state.mkdir(mode=0o700)
    terminal = state / "terminal.json"
    log = tmp_path / "stop-order.log"
    bindir = tmp_path / "stop-order-bin"
    bindir.mkdir()
    _write_tool(
        bindir / "apptainer",
        f"""#!/usr/bin/env bash
set -euo pipefail
case "$*" in
  'instance list')
    printf 'INSTANCE NAME PID IP IMAGE\\n'
    printf 'computemcp-stop-order 123 local image\\n' ;;
  'instance stop computemcp-stop-order')
    printf 'stop|terminal=%s|marker=%s\\n' "$([ -f {terminal} ] && echo yes || echo no)" "$([ -f {marker} ] && echo yes || echo no)" >> {log}
    exit "${{TEST_STOP_RC:-0}}" ;;
  *) exit 99 ;;
esac
""",
    )
    env = _marker_env(tmp_path, writable, "reader-stop", "stop-order")
    env["COMPUTEMCP_STATE_DIR"] = str(state)
    env["COMPUTEMCP_PREPARED_SANDBOX"] = "1"
    env["COMPUTEMCP_CONTAINER_NAME"] = "computemcp-stop-order"
    env["PATH"] = str(bindir) + os.pathsep + os.environ.get("PATH", "")
    return env, terminal, marker, readers_dir, log


def test_prepared_sandbox_container_stop_orders_terminal_before_marker_release(
    tmp_path,
):
    env, terminal, marker, readers_dir, log = _stop_order_env(tmp_path)
    env["TEST_STOP_RC"] = "0"
    stopped = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert stopped.returncode == 0, stopped.stderr
    assert log.read_text(encoding="utf-8").strip() == (
        "stop|terminal=no|marker=yes"
    )
    assert terminal.is_file() and not terminal.is_symlink()
    assert (terminal.stat().st_mode & 0o777) == 0o600
    assert list(terminal.parent.glob(".terminal.json.tmp*")) == []
    payload = json.loads(terminal.read_text(encoding="utf-8"))
    assert payload["job_id"] == "reader-stop"
    assert payload["terminal"] is True
    assert not marker.exists()
    assert not readers_dir.exists()


def test_prepared_sandbox_container_stop_failure_keeps_marker(tmp_path):
    env, terminal, marker, readers_dir, log = _stop_order_env(tmp_path)
    env["TEST_STOP_RC"] = "23"
    stopped = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert stopped.returncode == 23, stopped.stderr
    assert log.read_text(encoding="utf-8").strip() == (
        "stop|terminal=no|marker=yes"
    )
    assert not terminal.exists()
    assert marker.is_file()
    assert readers_dir.is_dir()


def _terminal_writer_script(shell_script: Path) -> str:
    text = shell_script.read_text(encoding="utf-8")
    opener = "<<'PYTERMINAL'\n"
    start = text.index(opener) + len(opener)
    end = text.index("\nPYTERMINAL\n", start)
    return text[start:end] + "\n"


def _run_terminal_writer_with_patch(
    tmp_path, writer_script: Path, label: str, patch: str
):
    script_path = tmp_path / f"terminal-writer-{label}.py"
    script_path.write_text(
        _terminal_writer_script(writer_script), encoding="utf-8"
    )
    wrapper = (
        "import os, sys\n"
        "script_path = sys.argv[1]\n"
        "sys.argv = [sys.argv[0]] + sys.argv[2:]\n"
        + patch
        + "with open(script_path, encoding='utf-8') as handle:\n"
        "    source = handle.read()\n"
        "exec(compile(source, script_path, 'exec'), {'__name__': '__main__'})\n"
    )
    state = tmp_path / f"terminal-writer-state-{label}"
    state.mkdir(mode=0o700)
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            wrapper,
            str(script_path),
            str(state),
            "terminal-writer-job",
            "test:writer",
        ],
        capture_output=True,
        text=True,
        timeout=30,
    )
    return result, state


@pytest.mark.parametrize(
    "writer_script", [CONTAINER, JOB], ids=["container", "job"]
)
def test_terminal_evidence_writer_handles_partial_writes(
    tmp_path, writer_script
):
    result, state = _run_terminal_writer_with_patch(
        tmp_path,
        writer_script,
        writer_script.stem,
        "real_write = os.write\n"
        "def partial_write(fd, data):\n"
        "    return real_write(fd, bytes(data)[:7])\n"
        "os.write = partial_write\n",
    )
    assert result.returncode == 0, result.stderr
    terminal = state / "terminal.json"
    assert terminal.is_file() and not terminal.is_symlink()
    assert (terminal.stat().st_mode & 0o777) == 0o600
    assert list(state.glob(".terminal.json.tmp-*")) == []
    payload = json.loads(terminal.read_text(encoding="utf-8"))
    assert payload["job_id"] == "terminal-writer-job"
    assert payload["terminal"] is True
    assert payload["state"] == "terminal"


@pytest.mark.parametrize(
    "writer_script", [CONTAINER, JOB], ids=["container", "job"]
)
def test_terminal_evidence_writer_removes_temp_on_rename_failure(
    tmp_path, writer_script
):
    result, state = _run_terminal_writer_with_patch(
        tmp_path,
        writer_script,
        writer_script.stem,
        "def failing_replace(src, dst):\n"
        "    raise OSError(5, 'simulated rename failure', src, dst)\n"
        "os.replace = failing_replace\n",
    )
    assert result.returncode != 0
    assert "simulated rename failure" in result.stderr
    assert not (state / "terminal.json").exists()
    assert list(state.glob(".terminal.json.tmp-*")) == []


def _run_fake_prepared_interactive_job(tmp_path, stop_rc):
    bundle = tmp_path / f"fake-job-bundle-{stop_rc}"
    bundle.mkdir()
    action_log = tmp_path / f"job-actions-{stop_rc}.log"
    writable = tmp_path / f"job-writable-{stop_rc}" / "sandbox"
    writable.mkdir(parents=True)
    fake_container = bundle / "computemcp-container.sh"
    fake_container.write_text(
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        "marker=\"${COMPUTEMCP_WRITABLE_SANDBOX_DIR}.readers/${COMPUTEMCP_JOB_ID}\"\n"
        "terminal=\"${COMPUTEMCP_STATE_DIR}/terminal.json\"\n"
        f"log={shlex.quote(str(action_log))}\n"
        "record() {\n"
        "  local t=no m=no\n"
        "  [ -f \"$terminal\" ] && t=yes\n"
        "  [ -f \"$marker\" ] && m=yes\n"
        "  printf '%s|terminal=%s|marker=%s\\n' \"$1\" \"$t\" \"$m\" >> \"$log\"\n"
        "}\n"
        "case \"${1:-}\" in\n"
        "  sandbox-marker)\n"
        "    case \"${2:-}\" in\n"
        "      reader-acquire)\n"
        "        mkdir -p \"${COMPUTEMCP_WRITABLE_SANDBOX_DIR}.readers\"\n"
        "        printf 'job_id=%s\\n' \"$COMPUTEMCP_JOB_ID\" > \"$marker\"\n"
        "        record reader-acquire ;;\n"
        "      reader-release)\n"
        "        record reader-release\n"
        "        rm -f \"$marker\"\n"
        "        rmdir \"${COMPUTEMCP_WRITABLE_SANDBOX_DIR}.readers\" 2>/dev/null || true ;;\n"
        "      *) exit 9 ;;\n"
        "    esac ;;\n"
        "  start) record start; exit 1 ;;\n"
        f"  stop) record stop; exit {stop_rc} ;;\n"
        "  *) exit 2 ;;\n"
        "esac\n",
        encoding="utf-8",
    )
    fake_container.chmod(0o755)
    state = tmp_path / f"job-state-{stop_rc}"
    state.mkdir(mode=0o700)
    (state / ".terminal.json.tmp-stale").write_text(
        "stale\n", encoding="utf-8"
    )
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("COMPUTEMCP_", "SLURM_"))
    }
    env.update(
        {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(tmp_path),
            "USER": "agent",
            "LOGNAME": "agent",
            "SLURM_JOB_ID": "9999",
            "COMPUTEMCP_STATE_DIR": str(state),
            "COMPUTEMCP_BUNDLE_DIR": str(bundle),
            "COMPUTEMCP_JOB_ID": "reader-order",
            "COMPUTEMCP_SYSTEM": "site",
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_DEPLOYMENT_ID": "site/queues/q1/environments/dev",
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
            "COMPUTEMCP_PREPARED_SANDBOX": "1",
        }
    )
    result = subprocess.run(
        ["bash", str(JOB)],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    lines = action_log.read_text(encoding="utf-8").splitlines()
    marker = Path(str(writable) + ".readers") / "reader-order"
    return result, lines, state / "terminal.json", marker


def test_prepared_sandbox_job_interactive_orders_stop_terminal_release(tmp_path):
    result, lines, terminal, marker = _run_fake_prepared_interactive_job(
        tmp_path, 0
    )
    assert result.returncode == 1, (result.returncode, result.stderr)
    assert lines == [
        "reader-acquire|terminal=no|marker=yes",
        "start|terminal=no|marker=yes",
        "stop|terminal=no|marker=yes",
        "reader-release|terminal=yes|marker=yes",
    ], lines
    assert terminal.is_file() and not terminal.is_symlink()
    assert (terminal.stat().st_mode & 0o777) == 0o600
    assert list(terminal.parent.glob(".terminal.json.tmp*")) == []
    payload = json.loads(terminal.read_text(encoding="utf-8"))
    assert payload["job_id"] == "reader-order"
    assert payload["terminal"] is True
    assert payload["source"] == "computemcp-job:cleanup"
    assert not marker.exists()


def test_prepared_sandbox_job_interactive_failed_stop_keeps_marker(tmp_path):
    result, lines, terminal, marker = _run_fake_prepared_interactive_job(
        tmp_path, 1
    )
    assert result.returncode == 1, (result.returncode, result.stderr)
    assert lines == [
        "reader-acquire|terminal=no|marker=yes",
        "start|terminal=no|marker=yes",
        "stop|terminal=no|marker=yes",
    ], lines
    assert not terminal.exists()
    assert marker.is_file()
    assert list(terminal.parent.glob(".terminal.json.tmp-*")) == []


def test_prepared_sandbox_invalid_env_rejected_by_helper_and_provision(tmp_path):
    writable = tmp_path / "writable-invalid" / "sandbox"
    writable.mkdir(parents=True)
    env = _marker_env(tmp_path, writable, "job-invalid", "invalid")
    env["COMPUTEMCP_PREPARED_SANDBOX"] = "2"
    bad = _sandbox_marker(env, tmp_path, "writer-release")
    assert bad.returncode == 2, (bad.returncode, bad.stderr)
    assert (
        "Invalid COMPUTEMCP_PREPARED_SANDBOX: 2 (expected 0 or 1)."
        in bad.stderr
    ), bad.stderr

    env = _marker_env(tmp_path, writable, "job-invalid", "invalid2")
    env["COMPUTEMCP_PREPARED_SANDBOX"] = "1"
    env["COMPUTEMCP_CONTAINER_RUNTIME"] = "docker"
    bad_runtime = _sandbox_marker(env, tmp_path, "writer-release")
    assert bad_runtime.returncode == 2, (bad_runtime.returncode, bad_runtime.stderr)
    assert (
        "prepared_sandbox requires Apptainer fakeroot root mode, not clean or "
        "Docker/Podman." in bad_runtime.stderr
    ), bad_runtime.stderr

    env = _marker_env(tmp_path, writable, "job-invalid", "invalid3")
    env["COMPUTEMCP_PREPARED_SANDBOX"] = "1"
    env["COMPUTEMCP_ROOT_MODE"] = "clean"
    env["COMPUTEMCP_CLEAN_IMAGE"] = str(tmp_path / "base.sif")
    env["COMPUTEMCP_IMAGE_DIGEST"] = "sha256:" + "0" * 64
    bad_clean = _sandbox_marker(env, tmp_path, "writer-release")
    assert bad_clean.returncode == 2, (bad_clean.returncode, bad_clean.stderr)
    assert "prepared_sandbox requires Apptainer fakeroot root mode" in bad_clean.stderr

    provision_env = {
        "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
        "HOME": str(tmp_path / "home"),
        "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
        "COMPUTEMCP_ROOT_MODE": "fakeroot",
        "COMPUTEMCP_STORAGE_ROOT": str(tmp_path / "prov-storage"),
        "COMPUTEMCP_PREPARED_SANDBOX": "2",
    }
    rejected = subprocess.run(
        ["bash", str(PROVISION), "status", "job-prov"],
        capture_output=True,
        text=True,
        timeout=30,
        env=provision_env,
        cwd=tmp_path,
    )
    assert rejected.returncode == 2, (rejected.returncode, rejected.stderr)
    assert (
        "Invalid COMPUTEMCP_PREPARED_SANDBOX: 2 (expected 0 or 1)."
        in rejected.stderr
    ), rejected.stderr


def test_prepared_sandbox_job_reader_skips_writer_blocks(tmp_path):
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    action_log = tmp_path / "actions.log"
    writable = tmp_path / "job-writable" / "sandbox"
    writable.mkdir(parents=True)
    fake_container = bundle / "computemcp-container.sh"
    fake_container.write_text(
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"printf '%s|held=%s\\n' \"$*\" \"${{COMPUTEMCP_SANDBOX_MARKER_HELD:-0}}\" >> {action_log}\n"
        "case \"${1:-}\" in\n"
        "  sandbox-marker)\n"
        "    case \"${2:-}\" in reader-acquire|reader-release) exit 0 ;; *) exit 9 ;; esac ;;\n"
        "  prepare-run|run|stop) exit 0 ;;\n"
        "  *) exit 2 ;;\n"
        "esac\n",
        encoding="utf-8",
    )
    fake_container.chmod(0o755)
    state = tmp_path / "state"
    state.mkdir(mode=0o700)
    payload = base64.b64encode(
        json.dumps(
            {
                "version": 1,
                "argv": ["/bin/true"],
                "env": {},
                "cwd": "/home/agent",
            }
        ).encode("utf-8")
    ).decode("ascii")
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("COMPUTEMCP_", "SLURM_"))
    }
    env.update(
        {
            "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
            "HOME": str(tmp_path),
            "USER": "agent",
            "LOGNAME": "agent",
            "SLURM_JOB_ID": "8888",
            "COMPUTEMCP_STATE_DIR": str(state),
            "COMPUTEMCP_BUNDLE_DIR": str(bundle),
            "COMPUTEMCP_JOB_ID": "reader-job",
            "COMPUTEMCP_SYSTEM": "site",
            "COMPUTEMCP_RUN_MODE": "headless",
            "COMPUTEMCP_RUN_PAYLOAD": payload,
            "COMPUTEMCP_JOB_KIND": "private",
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_DEPLOYMENT_ID": "site/queues/q1/environments/dev",
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(writable),
            "COMPUTEMCP_PREPARED_SANDBOX": "1",
            "COMPUTEMCP_SSH_WAIT_SECONDS": "5",
        }
    )
    ran = subprocess.run(
        ["bash", str(JOB)],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert ran.returncode == 0, (ran.returncode, ran.stdout, ran.stderr)
    lines = action_log.read_text(encoding="utf-8").splitlines()
    actions = [line.rsplit("|held=", 1)[0] for line in lines]
    assert any(line.startswith("sandbox-marker reader-acquire") for line in actions), lines
    assert any(line.startswith("prepare-run") for line in actions), lines
    assert any(line.startswith("run") for line in actions), lines
    assert any(line.startswith("stop") for line in actions), lines
    assert any(
        line.startswith("sandbox-marker reader-release") for line in actions
    ), lines
    assert not any("writer-acquire" in line for line in actions), lines
    assert not any(line.startswith("configure") for line in actions), lines
    assert not any(line.startswith("build") for line in actions), lines
    assert not Path(str(writable) + ".lock").exists()
    assert not Path(str(writable) + ".writer").exists()
    assert all(
        line.endswith("|held=1")
        for line in lines
        if not line.startswith("sandbox-marker reader-acquire")
    ), lines
    result = json.loads((state / "result.json").read_text(encoding="utf-8"))
    assert result["exit_code"] == 0
    terminal = state / "terminal.json"
    assert terminal.is_file() and not terminal.is_symlink()
    assert (terminal.stat().st_mode & 0o777) == 0o600
    terminal_payload = json.loads(terminal.read_text(encoding="utf-8"))
    assert terminal_payload["job_id"] == "reader-job"
    assert terminal_payload["terminal"] is True
    assert terminal_payload["source"].startswith("computemcp-")


def test_v2_managed_interactive_data_start_spawns_writable_lock_holder(tmp_path):
    path, config, target = _load(tmp_path)
    source = tmp_path / "managed-source"
    source.mkdir()
    plan_path = _write_runtime_data_plan(tmp_path, source)
    tools = _make_tools(tmp_path)
    env, _settings, state = _env_for(
        target,
        _plan(config, queue="q1"),
        tmp_path,
        tools,
        job_id="v2-managed-holder",
    )
    prepared = _prepare(env, tmp_path, "v2-managed-holder")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = _settings_path_from(prepared)
    layout = environment_deployment_layout(
        target, "q1", "dev", principal="alpaka"
    )
    writable = Path(layout.private_sandbox)
    lock_path = Path(str(writable) + ".lock")
    holder_pid_file = state / "writable-lock.holder.pid"
    script = (
        f"source {shlex.quote(str(settings_file))}\n"
        f"exec 7>>{shlex.quote(str(lock_path))}\n"
        "flock -n 7 || exit 97\n"
        "export COMPUTEMCP_WRITABLE_LOCK_HELD=1\n"
        f"export COMPUTEMCP_DATA_PLAN_FILE={shlex.quote(str(plan_path))}\n"
        f"exec bash {shlex.quote(str(CONTAINER))} start\n"
    )
    started = subprocess.run(
        ["bash", "-c", script],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    try:
        assert started.returncode == 0, started.stderr
        assert (state / "container.endpoint").is_file()
        assert holder_pid_file.is_file()
        holder_pid = int(holder_pid_file.read_text(encoding="utf-8").strip())
        os.kill(holder_pid, 0)
        markers = [
            marker
            for marker in state.glob("data-mount-dirs.active.*")
            if not marker.name.endswith(".lock")
        ]
        assert len(markers) == 1, markers
        marker_doc = json.loads(markers[0].read_text(encoding="utf-8"))
        assert marker_doc["pid"] == holder_pid
        marker_lock = Path(str(markers[0]) + ".lock")
        with marker_lock.open("a+") as handle:
            with pytest.raises(BlockingIOError):
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        # The start helper exited; the detached holder keeps the inherited
        # writable-sandbox lock open for the running instance.
        with lock_path.open("a+") as handle:
            with pytest.raises(BlockingIOError):
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert (writable / "mnt/computemcp/data").is_dir()
    finally:
        _kill_banner(state)
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        with lock_path.open("a+") as handle:
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                time.sleep(0.02)
            else:
                fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
                break
    else:
        raise AssertionError(
            "writable sandbox lock was not released after holder stop"
        )


# -- derived clean shell build/stage/reuse/start -----------------------------


def _derived_config(tmp_path):
    return _load(tmp_path, bench_derived=True, bench_pin=False)


def _source_fakeroot_env(
    tmp_path, target, derived_plan, derived_settings, tools, job_id
):
    layout = environment_deployment_layout(
        target, "q1", "bench", principal="alpaka", kind="shared"
    )
    source_rev = derived_settings["COMPUTEMCP_DERIVED_SOURCE_REVISION"]
    source_gen = source_rev.split(":", 1)[1]
    src_image_dir = f"{layout.environment_dir}/images/{source_gen}"
    src_sandbox = f"{src_image_dir}/sandbox"
    src_writable = (
        f"{layout.environment_dir}/writable/{source_gen}/shared/sandbox"
    )
    env, _, _ = _env_for(
        target,
        derived_plan,
        tmp_path,
        tools,
        job_id=job_id,
        kind="shared",
    )
    env.update(
        {
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "COMPUTEMCP_IMAGE": "docker://ubuntu:24.04",
            "COMPUTEMCP_RECIPE_BUILD_REVISION": source_rev,
            "COMPUTEMCP_IMAGE_DIR": src_image_dir,
            "COMPUTEMCP_SANDBOX_DIR": src_sandbox,
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": src_writable,
            "COMPUTEMCP_CLEAN_SOURCE": "",
            "COMPUTEMCP_DERIVED_SOURCE_REVISION": "",
            "COMPUTEMCP_CLEAN_IMAGE": "",
            "COMPUTEMCP_IMAGE_DIGEST": "",
            "COMPUTEMCP_JOB_KIND": "shared",
            "COMPUTEMCP_CLIENT_ID": "",
            "COMPUTEMCP_BUILD_LOCATION": "login",
        }
    )
    return env, layout, source_rev


def _prepare_source_fakeroot_shared(tmp_path, target, derived_plan, derived_settings, tools, job_id):
    env, layout, source_rev = _source_fakeroot_env(
        tmp_path, target, derived_plan, derived_settings, tools, job_id
    )
    prepared = _prepare(env, tmp_path, job_id)
    assert prepared.returncode == 0, (prepared.stdout, prepared.stderr)
    src_writable = Path(env["COMPUTEMCP_WRITABLE_SANDBOX_DIR"])
    assert src_writable.is_dir()
    assert Path(layout.source_stamp).is_file()
    hold = Path(env["COMPUTEMCP_STATE_DIR"]) / "writer-marker-hold"
    assert not hold.exists() and not hold.is_symlink(), (
        "writer marker hold flag must be cleared after successful configure+stamp"
    )
    return layout, source_rev, src_writable


def _write_lstat_uid_shim(case_root, target_path, *, name, delta=12345):
    shim_dir = case_root / name
    shim_dir.mkdir()
    (shim_dir / "sitecustomize.py").write_text(
        "import os\n"
        f"_TARGET = {str(target_path)!r}\n"
        f"_DELTA = {delta!r}\n"
        "_real_lstat = os.lstat\n"
        "def _lstat(path, *args, **kwargs):\n"
        "    st = _real_lstat(path, *args, **kwargs)\n"
        "    try:\n"
        "        if os.fspath(path) == _TARGET:\n"
        "            return os.stat_result(\n"
        "                (st.st_mode, st.st_ino, st.st_dev, st.st_nlink,\n"
        "                 st.st_uid + _DELTA, st.st_gid, st.st_size,\n"
        "                 st.st_atime, st.st_mtime, st.st_ctime)\n"
        "            )\n"
        "    except Exception:\n"
        "        pass\n"
        "    return st\n"
        "os.lstat = _lstat\n",
        encoding="utf-8",
    )
    pythonpath = str(shim_dir)
    inherited = os.environ.get("PYTHONPATH")
    if inherited:
        pythonpath += os.pathsep + inherited
    return pythonpath


def _build_count(tools):
    return len(_build_lines(tools))


def test_derived_clean_build_strip_reuse_start_rebuild_and_fail_closed(tmp_path):
    path, config, target = _derived_config(tmp_path)
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(tmp_path)
    layout, source_rev, source_writable = _prepare_source_fakeroot_shared(
        tmp_path,
        target,
        derived_plan,
        environment_settings_for_plan(
            target, derived_plan, principal="alpaka", kind="private"
        ),
        tools,
        "src-shared",
    )
    source_gen = source_rev.split(":", 1)[1]
    source_sandbox = Path(layout.source_shared_sandbox)
    assert source_sandbox == source_writable
    # Inject host identity, home keys, runtime state and stale dropbear files
    # that the derived stage must strip.
    for rel in (
        "computemcp-identity/OLD_IDENTITY",
        "root/.ssh/OLD_ROOT_KEY",
        "home/runner/.ssh/OLD_AUTH",
        "computemcp-runtime/OLD_RUNTIME",
        "run/OLD_RUN",
        "tmp/OLD_TMP",
        "etc/ssh/ssh_host_OLD",
        "etc/dropbear/OLD_DROPBEAR",
    ):
        marker = source_sandbox / rel
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.write_text("old\n", encoding="utf-8")
    original_stamp = Path(layout.source_stamp).read_text(encoding="utf-8")
    original_stamp_token = json.loads(original_stamp)["token"]
    builds_before = _build_count(tools)

    derived_env, derived_settings, _ = _env_for(
        target, derived_plan, tmp_path, tools, job_id="derived-1"
    )
    prepared = _prepare(derived_env, tmp_path, "derived-1")
    assert prepared.returncode == 0, (prepared.stdout, prepared.stderr)
    assert _build_count(tools) == builds_before + 1
    base = Path(layout.clean_image_target)
    manifest_path = Path(layout.manifest_path)
    assert base.is_file() and not base.is_symlink()
    assert (base.stat().st_mode & 0o777) == 0o444
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    sif_text = base.read_text(encoding="utf-8")
    assert manifest["clean_source"] == "derived"
    assert manifest["derived_source_revision"] == source_rev
    assert manifest["source_identity"] == {
        "kind": "derived-sandbox",
        "ref": source_rev,
        "digest": None,
        "verified": False,
    }
    assert manifest["source_identity_verified"] is False
    assert manifest["derived_source"] == {
        "kind": "shared-sandbox",
        "generation": source_gen,
        "stamp": original_stamp_token,
    }
    base_hex = hashlib.sha256(base.read_bytes()).hexdigest()
    assert manifest["sif_digest"] == "sha256:" + base_hex
    assert not list(Path(layout.environment_dir, "images").glob(".staging-*"))
    # Staging preserves the workspace and fresh key, strips host identity/home
    # markers, and updates the startscript host-key path.
    assert "./computemcp/workspace" in sif_text
    assert "fresh-derived-host-key" in sif_text
    assert "OLD_" not in sif_text
    assert "not-a-real-key" not in sif_text
    assert "/computemcp-identity/dropbear_ed25519_host_key" not in sif_text
    assert "/etc/dropbear/dropbear_ed25519_host_key" in sif_text
    # Source sandbox is not mutated by the snapshot.
    assert (source_sandbox / "computemcp-identity/OLD_IDENTITY").is_file()
    assert (source_sandbox / "run/OLD_RUN").is_file()

    # Reuse without rebuild when kind and stamp match.
    settings_file = _settings_path_from(prepared)
    base_inode = base.stat().st_ino
    base_mtime = base.stat().st_mtime_ns
    manifest_before = manifest_path.read_bytes()
    reused = _prepare(derived_env, tmp_path, "derived-1")
    assert reused.returncode == 0, reused.stderr
    assert _build_count(tools) == builds_before + 1
    assert base.stat().st_ino == base_inode
    assert base.stat().st_mtime_ns == base_mtime
    assert manifest_path.read_bytes() == manifest_before

    # Clean start verifies manifest + sif_digest + stamp, never builds, and
    # takes no generation lock (held here to prove it is lock-free).
    lock_path = Path(layout.environment_dir) / "images" / (
        f".generation-{layout.generation}.lock"
    )
    with open(lock_path, "a+") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            started = _start_container(settings_file, derived_env, tmp_path)
            assert started.returncode == 0, started.stderr
            try:
                assert _build_count(tools) == builds_before + 1
                start_line = [
                    line
                    for line in tools["log"].read_text(encoding="utf-8").splitlines()
                    if "instance start" in line
                ][-1]
                assert str(base) in start_line
                assert "--writable-tmpfs" in start_line
            finally:
                _kill_banner(settings_file.parent)
        finally:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)

    # Stale stamp, tampered base, missing base and missing manifest fail closed
    # at start.
    stamp_path = Path(layout.source_stamp)
    stamp_path.write_text(
        json.dumps(
            {"version": 1, "generation": source_gen, "token": "c" * 32},
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n",
        encoding="utf-8",
    )
    os.chmod(stamp_path, 0o600)
    stale = _start_container(settings_file, derived_env, tmp_path)
    assert stale.returncode != 0
    assert "Clean snapshot is stale" in stale.stderr, stale.stderr
    stamp_path.write_text(original_stamp, encoding="utf-8")
    os.chmod(stamp_path, 0o600)

    os.chmod(base, 0o644)
    base.write_bytes(base.read_bytes() + b"tamper")
    os.chmod(base, 0o444)
    tampered = _start_container(settings_file, derived_env, tmp_path)
    assert tampered.returncode != 0
    assert "Clean snapshot mismatch" in tampered.stderr, tampered.stderr
    os.chmod(base, 0o644)
    base.write_text(sif_text, encoding="utf-8")
    os.chmod(base, 0o444)

    base_hidden = base.with_name("base.sif.hidden")
    base.rename(base_hidden)
    missing_base = _start_container(settings_file, derived_env, tmp_path)
    assert missing_base.returncode != 0
    assert "Missing materialized clean base" in missing_base.stderr
    base_hidden.rename(base)

    manifest_hidden = manifest_path.with_name("manifest.json.hidden")
    manifest_path.rename(manifest_hidden)
    missing_manifest = _start_container(settings_file, derived_env, tmp_path)
    assert missing_manifest.returncode != 0
    assert "Deployment manifest missing" in missing_manifest.stderr
    manifest_hidden.rename(manifest_path)

    wrong_revision = _start_container(
        settings_file,
        derived_env,
        tmp_path,
        overrides={
            "COMPUTEMCP_DERIVED_SOURCE_REVISION": "sha256:" + "c" * 64
        },
    )
    assert wrong_revision.returncode == 1, wrong_revision.stderr

    # A changed source stamp rebuilds base.sif in place under the lock.
    (source_sandbox / "marker-after-update").write_text(
        "updated\n", encoding="utf-8"
    )
    stamp_path.write_text(
        json.dumps(
            {"version": 1, "generation": source_gen, "token": "d" * 32},
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n",
        encoding="utf-8",
    )
    os.chmod(stamp_path, 0o600)
    rebuilt = _prepare(derived_env, tmp_path, "derived-1")
    assert rebuilt.returncode == 0, rebuilt.stderr
    assert _build_count(tools) == builds_before + 2
    rebuilt_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert rebuilt_manifest["derived_source"]["stamp"] == "d" * 32
    rebuilt_text = base.read_text(encoding="utf-8")
    assert "marker-after-update" in rebuilt_text
    assert rebuilt_manifest["sif_digest"] == (
        "sha256:" + hashlib.sha256(base.read_bytes()).hexdigest()
    )
    assert (base.stat().st_mode & 0o777) == 0o444
    restarted = _start_container(settings_file, derived_env, tmp_path)
    assert restarted.returncode == 0, restarted.stderr
    _kill_banner(settings_file.parent)

    # A .writer marker refuses a derived snapshot instead of falling back.
    writer_marker = Path(str(layout.source_shared_sandbox) + ".writer")
    writer_marker.write_text("busy\n", encoding="utf-8")
    os.chmod(writer_marker, 0o600)
    builds_before_refusal = _build_count(tools)
    try:
        refused = _prepare(derived_env, tmp_path, "derived-1")
        assert refused.returncode == 1, (refused.returncode, refused.stderr)
        assert _build_count(tools) == builds_before_refusal
    finally:
        writer_marker.unlink()

    # Generation-lock contention returns 75 before building.
    builds_locked = _build_count(tools)
    with open(lock_path, "a+") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            busy_env = dict(derived_env)
            busy_env["COMPUTEMCP_LOCK_WAIT_SECONDS"] = "1"
            busy = _prepare(busy_env, tmp_path, "derived-busy")
            assert busy.returncode == 75, (busy.returncode, busy.stderr)
        finally:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
    assert _build_count(tools) == builds_locked


def test_derived_clean_template_fallback_and_publish_race(tmp_path):
    root = tmp_path / "template"
    path, config, target = _derived_config(root)
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(root)
    derived_settings = environment_settings_for_plan(
        target, derived_plan, principal="alpaka", kind="private"
    )
    layout, source_rev, source_writable = _prepare_source_fakeroot_shared(
        root, target, derived_plan, derived_settings, tools, "src-shared"
    )
    # Remove the shared writable sandbox and stamp so only the verified
    # fakeroot template remains as the derived source.
    shutil.rmtree(Path(layout.source_shared_sandbox))
    Path(layout.source_stamp).unlink()
    derived_env, _, _ = _env_for(
        target, derived_plan, root, tools, job_id="derived-tpl"
    )
    prepared = _prepare(derived_env, root, "derived-tpl")
    assert prepared.returncode == 0, (prepared.stdout, prepared.stderr)
    manifest = json.loads(Path(layout.manifest_path).read_text(encoding="utf-8"))
    assert manifest["derived_source"] == {
        "kind": "template",
        "generation": source_rev.split(":", 1)[1],
        "stamp": "template",
    }
    base = Path(layout.clean_image_target)
    assert manifest["sif_digest"] == (
        "sha256:" + hashlib.sha256(base.read_bytes()).hexdigest()
    )
    settings_file = _settings_path_from(prepared)
    started = _start_container(settings_file, derived_env, root)
    assert started.returncode == 0, started.stderr
    _kill_banner(settings_file.parent)

    # Concurrent appearance of the destination during the derived build is
    # rejected with exit 75 and leaves no staging directory.
    race_root = tmp_path / "race"
    path, config, target = _derived_config(race_root)
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(race_root)
    derived_settings = environment_settings_for_plan(
        target, derived_plan, principal="alpaka", kind="private"
    )
    race_layout, _, _ = _prepare_source_fakeroot_shared(
        race_root, target, derived_plan, derived_settings, tools, "src-shared"
    )
    race_env, _, _ = _env_for(
        target,
        derived_plan,
        race_root,
        tools,
        job_id="derived-race",
        extra={
            "FAKE_APPTAINER_BUILD_CREATE_IMAGE_DIR": race_layout.image_dir
        },
    )
    raced = _prepare(race_env, race_root, "derived-race")
    assert raced.returncode == 75, (raced.returncode, raced.stderr)
    assert not list(
        Path(race_layout.environment_dir, "images").glob(".staging-*")
    )

    # Shared sandbox present without a stamp falls back to the template.
    nostamp_root = tmp_path / "nostamp"
    path, config, target = _derived_config(nostamp_root)
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(nostamp_root)
    derived_settings = environment_settings_for_plan(
        target, derived_plan, principal="alpaka", kind="private"
    )
    layout, _, _ = _prepare_source_fakeroot_shared(
        nostamp_root, target, derived_plan, derived_settings, tools, "src-nostamp"
    )
    Path(layout.source_stamp).unlink()
    derived_env, _, _ = _env_for(
        target, derived_plan, nostamp_root, tools, job_id="derived-nostamp"
    )
    prepared = _prepare(derived_env, nostamp_root, "derived-nostamp")
    assert prepared.returncode == 0, (prepared.stdout, prepared.stderr)
    manifest = json.loads(
        Path(layout.manifest_path).read_text(encoding="utf-8")
    )
    assert manifest["derived_source"]["kind"] == "template"

    # Shared sandbox present with an INVALID stamp fails closed rather than
    # falling back to the verified template.
    badstamp_root = tmp_path / "badstamp"
    path, config, target = _derived_config(badstamp_root)
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(badstamp_root)
    derived_settings = environment_settings_for_plan(
        target, derived_plan, principal="alpaka", kind="private"
    )
    layout, _, _ = _prepare_source_fakeroot_shared(
        badstamp_root, target, derived_plan, derived_settings, tools, "src-badstamp"
    )
    stamp_path = Path(layout.source_stamp)
    stamp_path.write_text("not-a-valid-stamp\n", encoding="utf-8")
    os.chmod(stamp_path, 0o600)
    derived_env, _, _ = _env_for(
        target, derived_plan, badstamp_root, tools, job_id="derived-badstamp"
    )
    builds_before = _build_count(tools)
    failed = _prepare(derived_env, badstamp_root, "derived-badstamp")
    assert failed.returncode == 1, (failed.returncode, failed.stderr)
    assert not Path(layout.image_dir).exists()
    assert not list(
        Path(layout.environment_dir, "images").glob(".staging-*")
    )
    assert _build_count(tools) == builds_before

    # A writer marker refuses even when the shared sandbox is absent and a
    # valid template exists.
    writer_root = tmp_path / "writer-no-shared"
    path, config, target = _derived_config(writer_root)
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(writer_root)
    derived_settings = environment_settings_for_plan(
        target, derived_plan, principal="alpaka", kind="private"
    )
    layout, _, _ = _prepare_source_fakeroot_shared(
        writer_root, target, derived_plan, derived_settings, tools, "src-writer"
    )
    shutil.rmtree(Path(layout.source_shared_sandbox))
    Path(layout.source_stamp).unlink()
    writer_marker = Path(str(layout.source_shared_sandbox) + ".writer")
    writer_marker.write_text("busy\n", encoding="utf-8")
    os.chmod(writer_marker, 0o600)
    derived_env, _, _ = _env_for(
        target, derived_plan, writer_root, tools, job_id="derived-writer"
    )
    assert (Path(layout.source_image_dir) / "sandbox").is_dir()
    refused = _prepare(derived_env, writer_root, "derived-writer")
    assert refused.returncode == 1, (refused.returncode, refused.stderr)
    assert not Path(layout.image_dir).exists()
    assert not list(
        Path(layout.environment_dir, "images").glob(".staging-*")
    )


def test_derived_clean_account_verify_failure_and_operator_clean_untouched(
    tmp_path,
):
    root = tmp_path / "account"
    path, config, target = _derived_config(root)
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(root)
    derived_settings = environment_settings_for_plan(
        target, derived_plan, principal="alpaka", kind="private"
    )
    layout, _, _ = _prepare_source_fakeroot_shared(
        root, target, derived_plan, derived_settings, tools, "src-shared"
    )
    derived_env, _, _ = _env_for(
        target,
        derived_plan,
        root,
        tools,
        job_id="derived-account",
        extra={"FAKE_APPTAINER_ACCOUNT_UID": "0"},
    )
    failed = _prepare(derived_env, root, "derived-account")
    assert failed.returncode == 1, (failed.returncode, failed.stderr)
    assert not Path(layout.image_dir).exists()
    assert not list(Path(layout.environment_dir, "images").glob(".staging-*"))

    # A derived SIF build failure removes staging and publishes nothing.
    build_tools = _make_tools(root / "buildfail-tools", build_fail=True)
    build_env, _, _ = _env_for(
        target,
        derived_plan,
        root,
        build_tools,
        job_id="derived-build-fail",
    )
    build_failed = _prepare(build_env, root, "derived-build-fail")
    assert build_failed.returncode == 1, (
        build_failed.returncode,
        build_failed.stderr,
    )
    assert not Path(layout.image_dir).exists()
    assert not list(Path(layout.environment_dir, "images").glob(".staging-*"))

    # A corrupt source (missing runtime contract, sudo shim or startscript)
    # fails during staging preparation and leaves no staging directory.
    source_sandbox = Path(layout.source_shared_sandbox)
    for label, relative in (
        ("contract", "etc/computemcp/runtime-contract"),
        ("sudo", "usr/local/bin/sudo"),
        ("startscript", ".singularity.d/startscript"),
    ):
        corrupt = source_sandbox / relative
        saved_bytes = corrupt.read_bytes()
        saved_mode = corrupt.stat().st_mode & 0o777
        corrupt.unlink()
        corrupt_env, _, _ = _env_for(
            target,
            derived_plan,
            root,
            tools,
            job_id=f"derived-corrupt-{label}",
        )
        corrupt_result = _prepare(
            corrupt_env, root, f"derived-corrupt-{label}"
        )
        corrupt.write_bytes(saved_bytes)
        os.chmod(corrupt, saved_mode)
        assert corrupt_result.returncode == 1, (
            label,
            corrupt_result.returncode,
            corrupt_result.stderr,
        )
        assert not Path(layout.image_dir).exists(), label
        assert not list(
            Path(layout.environment_dir, "images").glob(".staging-*")
        ), label

    # Operator clean materializes the explicit different image without any
    # derived stamp, lock-free fields or manifest additions.
    op_root = tmp_path / "operator"
    op_path, op_config, op_target = _load(op_root)
    op_plan = _plan(op_config, queue="q1", environment="bench")
    op_tools = _make_tools(op_root)
    op_env, op_settings, _ = _env_for(
        op_target, op_plan, op_root, op_tools, job_id="operator-clean"
    )
    prepared = _prepare(op_env, op_root, "operator-clean")
    assert prepared.returncode == 0, prepared.stderr
    op_layout = environment_deployment_layout(
        op_target, "q1", "bench", principal="alpaka"
    )
    op_manifest = json.loads(
        Path(op_layout.manifest_path).read_text(encoding="utf-8")
    )
    for key in (
        "clean_source",
        "derived_source_revision",
        "derived_source",
        "sif_digest",
    ):
        assert key not in op_manifest, key
    assert op_manifest["source_identity"]["kind"] == "clean-sif"
    assert Path(op_layout.clean_image_target).read_bytes() == Path(
        op_settings["COMPUTEMCP_CLEAN_IMAGE"]
    ).read_bytes()
    writable_root = Path(op_layout.environment_dir, "writable")
    assert not writable_root.exists() or not list(writable_root.rglob("*.stamp"))
    assert _build_count(op_tools) == 0


def test_derived_clean_snapshot_rechecks_source_writer_and_stamp(tmp_path):
    for mode in ("writer", "stamp"):
        root = tmp_path / mode
        path, config, target = _derived_config(root)
        derived_plan = _plan(config, queue="q1", environment="bench")
        tools = _make_tools(root)
        derived_settings = environment_settings_for_plan(
            target, derived_plan, principal="alpaka", kind="private"
        )
        layout, _, _ = _prepare_source_fakeroot_shared(
            root, target, derived_plan, derived_settings, tools, f"src-{mode}"
        )
        builds_before = _build_count(tools)
        extra = (
            {
                "FAKE_APPTAINER_RACE_WRITER": str(
                    layout.source_shared_sandbox
                )
                + ".writer"
            }
            if mode == "writer"
            else {"FAKE_APPTAINER_RACE_STAMP": str(layout.source_stamp)}
        )
        derived_env, _, _ = _env_for(
            target, derived_plan, root, tools, job_id=f"derived-{mode}", extra=extra
        )
        prepared = _prepare(derived_env, root, f"derived-{mode}")
        assert prepared.returncode == 75, (prepared.returncode, prepared.stderr)
        assert not Path(layout.image_dir).exists()
        assert not list(
            Path(layout.environment_dir, "images").glob(".staging-*")
        )
        assert _build_count(tools) == builds_before


def test_derived_clean_stamp_failure_keeps_writer_marker(tmp_path):
    path, config, target = _derived_config(tmp_path)
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(tmp_path)
    derived_settings = environment_settings_for_plan(
        target, derived_plan, principal="alpaka", kind="private"
    )
    layout = environment_deployment_layout(
        target, "q1", "bench", principal="alpaka", kind="shared"
    )
    source_rev = derived_settings["COMPUTEMCP_DERIVED_SOURCE_REVISION"]
    source_gen = source_rev.split(":", 1)[1]
    stamp_path = Path(layout.source_stamp)
    stamp_path.parent.mkdir(parents=True, exist_ok=True)
    # A directory at the stamp path makes the atomic replace fail after the
    # sandbox has been configured.
    stamp_path.mkdir()
    env, _, _ = _env_for(
        target,
        derived_plan,
        tmp_path,
        tools,
        job_id="src-stamp-fail",
        kind="shared",
    )
    env.update(
        {
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "COMPUTEMCP_IMAGE": "docker://ubuntu:24.04",
            "COMPUTEMCP_RECIPE_BUILD_REVISION": source_rev,
            "COMPUTEMCP_IMAGE_DIR": (
                f"{layout.environment_dir}/images/{source_gen}"
            ),
            "COMPUTEMCP_SANDBOX_DIR": (
                f"{layout.environment_dir}/images/{source_gen}/sandbox"
            ),
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(
                layout.source_shared_sandbox
            ),
            "COMPUTEMCP_CLEAN_SOURCE": "",
            "COMPUTEMCP_DERIVED_SOURCE_REVISION": "",
            "COMPUTEMCP_CLEAN_IMAGE": "",
            "COMPUTEMCP_IMAGE_DIGEST": "",
            "COMPUTEMCP_JOB_KIND": "shared",
            "COMPUTEMCP_CLIENT_ID": "",
            "COMPUTEMCP_BUILD_LOCATION": "login",
        }
    )
    failed = _prepare(env, tmp_path, "src-stamp-fail")
    assert failed.returncode == 1, (failed.stdout, failed.stderr)
    writer = Path(str(layout.source_shared_sandbox) + ".writer")
    assert writer.exists(), failed.stderr
    hold = Path(env["COMPUTEMCP_STATE_DIR"]) / "writer-marker-hold"
    assert hold.is_file(), failed.stderr

    # When an outer job holds the marker (managed deferred configure exports
    # COMPUTEMCP_SANDBOX_MARKER_HELD=1), a failing stamp write records the hold
    # flag so job.sh skips writer-release and the marker survives.
    hold.unlink()
    held_env = dict(env)
    held_env["COMPUTEMCP_SANDBOX_MARKER_HELD"] = "1"
    externally_held = subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=held_env,
        cwd=tmp_path,
    )
    assert externally_held.returncode == 1, (
        externally_held.returncode,
        externally_held.stderr,
    )
    assert writer.exists(), externally_held.stderr
    assert hold.is_file(), externally_held.stderr

    # The stop path also keeps the writer marker when its stamp write fails,
    # after the instance stop has succeeded.
    hold.unlink()
    stop_log = tmp_path / "stamp-stop.log"
    stop_bin = tmp_path / "stamp-stop-bin"
    stop_bin.mkdir()
    _write_tool(
        stop_bin / "apptainer",
        f"""#!/usr/bin/env bash
set -euo pipefail
case "$*" in
  'instance list')
    printf 'INSTANCE NAME PID IP IMAGE\n'
    printf '%s 123 local image\n' "$COMPUTEMCP_CONTAINER_NAME" ;;
  "instance stop $COMPUTEMCP_CONTAINER_NAME")
    printf 'stop\n' >> {shlex.quote(str(stop_log))}
    exit "${{TEST_STOP_RC:-0}}" ;;
  *) exit 0 ;;
esac
""",
    )
    stop_env = dict(env)
    stop_env["PATH"] = str(stop_bin) + os.pathsep + env["PATH"]
    stop_env["COMPUTEMCP_CONTAINER_NAME"] = "computemcp-stamp-fail-stop"
    stopped = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        capture_output=True,
        text=True,
        timeout=60,
        env=stop_env,
        cwd=tmp_path,
    )
    assert stopped.returncode == 1, (stopped.returncode, stopped.stderr)
    assert stop_log.read_text(encoding="utf-8").splitlines() == ["stop"]
    assert writer.exists()
    assert hold.is_file(), stopped.stderr

    derived_env, _, _ = _env_for(
        target,
        derived_plan,
        tmp_path,
        tools,
        job_id="derived-after-stamp-failure",
    )
    refused = _prepare(
        derived_env, tmp_path, "derived-after-stamp-failure"
    )
    assert refused.returncode == 1, (refused.returncode, refused.stderr)
    assert not Path(layout.image_dir).exists()
    assert not list(Path(layout.environment_dir, "images").glob(".staging-*"))

    # A successful stop writes the stamp, clears the hold flag and releases the
    # writer marker so a later job is not blocked.
    shutil.rmtree(stamp_path)
    recovered = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        capture_output=True,
        text=True,
        timeout=60,
        env=stop_env,
        cwd=tmp_path,
    )
    assert recovered.returncode == 0, (recovered.returncode, recovered.stderr)
    assert stop_log.read_text(encoding="utf-8").splitlines() == ["stop", "stop"]
    assert not writer.exists(), recovered.stderr
    assert not hold.exists() and not hold.is_symlink(), recovered.stderr


def test_derived_clean_writer_marker_hold_precedes_configure(tmp_path):
    path, config, target = _derived_config(tmp_path)
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(tmp_path)
    derived_settings = environment_settings_for_plan(
        target, derived_plan, principal="alpaka", kind="private"
    )
    env, layout, _ = _source_fakeroot_env(
        tmp_path, target, derived_plan, derived_settings, tools, "src-guard"
    )
    prepared = _prepare(env, tmp_path, "src-guard")
    assert prepared.returncode == 0, (prepared.stdout, prepared.stderr)
    hold = Path(env["COMPUTEMCP_STATE_DIR"]) / "writer-marker-hold"
    writer = Path(str(layout.source_shared_sandbox) + ".writer")
    assert not hold.exists() and not writer.exists()

    # Make apptainer_configure fail at its first check (missing sudo shim) so
    # the failure lands at the start of the configure attempt.  The hold flag
    # must already have been recorded before that failure.
    guard_bundle = tmp_path / "guard-bundle"
    shutil.copytree(BUNDLE_DIR, guard_bundle)
    (guard_bundle / "computemcp-sudo.sh").unlink()
    failed = subprocess.run(
        ["bash", str(guard_bundle / "computemcp-container.sh"), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert failed.returncode == 1, (failed.returncode, failed.stderr)
    assert "Missing sudo shim template" in failed.stderr, failed.stderr
    assert hold.is_file(), failed.stderr
    assert writer.exists(), failed.stderr


def test_derived_clean_writer_marker_hold_rejects_unsafe_state_dir(tmp_path):
    root = tmp_path / "unsafe-state"
    path, config, target = _derived_config(root)
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(root)
    derived_settings = environment_settings_for_plan(
        target, derived_plan, principal="alpaka", kind="private"
    )
    env, layout, _ = _source_fakeroot_env(
        root, target, derived_plan, derived_settings, tools, "src-mode"
    )
    prepared = _prepare(env, root, "src-mode")
    assert prepared.returncode == 0, (prepared.stdout, prepared.stderr)
    state_dir = Path(env["COMPUTEMCP_STATE_DIR"])
    hold = state_dir / "writer-marker-hold"
    writer = Path(str(layout.source_shared_sandbox) + ".writer")
    assert not hold.exists() and not writer.exists()
    os.chmod(state_dir, 0o775)
    failed = subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=root,
    )
    assert failed.returncode == 76, (failed.returncode, failed.stderr)
    assert "group or other writable" in failed.stderr, failed.stderr
    assert not hold.exists() and not hold.is_symlink(), failed.stderr
    assert writer.exists(), "unsafe hold state must fail closed and keep the marker"


@pytest.mark.parametrize(
    "case",
    ("foreign-flag", "foreign-state", "symlink-state", "non-directory-state"),
)
def test_derived_clean_writer_marker_hold_rejects_unsafe_state_paths(
    tmp_path, case
):
    root = tmp_path / case
    path, config, target = _derived_config(root)
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(root)
    derived_settings = environment_settings_for_plan(
        target, derived_plan, principal="alpaka", kind="private"
    )
    env, layout, _ = _source_fakeroot_env(
        root, target, derived_plan, derived_settings, tools, f"src-{case}"
    )
    prepared = _prepare(env, root, f"src-{case}")
    assert prepared.returncode == 0, (prepared.stdout, prepared.stderr)
    state_dir = Path(env["COMPUTEMCP_STATE_DIR"])
    hold = state_dir / "writer-marker-hold"
    writer = Path(str(layout.source_shared_sandbox) + ".writer")
    assert not hold.exists() and not writer.exists()
    if case == "foreign-flag":
        hold.write_text("", encoding="utf-8")
        os.chmod(hold, 0o600)
        env["PYTHONPATH"] = _write_lstat_uid_shim(
            root, hold, name="flag-owner-shim"
        )
    elif case == "foreign-state":
        env["PYTHONPATH"] = _write_lstat_uid_shim(
            root, state_dir, name="state-owner-shim"
        )
    elif case == "symlink-state":
        real_state = state_dir.with_name(state_dir.name + ".real")
        state_dir.rename(real_state)
        state_dir.symlink_to(real_state, target_is_directory=True)
    else:
        real_state = state_dir.with_name(state_dir.name + ".real")
        state_dir.rename(real_state)
        state_dir.write_text("not a directory\n", encoding="utf-8")
    failed = subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=root,
    )
    if case == "non-directory-state":
        # The helper rejects a non-directory state path at its early state
        # directory creation before acquiring the writer marker.
        assert failed.returncode != 0, (failed.returncode, failed.stderr)
        assert "File exists" in failed.stderr, failed.stderr
        assert not writer.exists()
        return
    assert failed.returncode == 76, (failed.returncode, failed.stderr)
    assert "Failed to record the writer marker hold flag" in failed.stderr, (
        failed.stderr
    )
    assert writer.exists(), f"{case} must fail closed and keep the marker"
    if case == "foreign-flag":
        assert hold.is_file()
    else:
        assert not hold.exists() and not hold.is_symlink()


def test_derived_clean_writer_marker_hold_clear_failure_exits_76(tmp_path):
    root = tmp_path / "clear-fail"
    path, config, target = _derived_config(root)
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(root)
    derived_settings = environment_settings_for_plan(
        target, derived_plan, principal="alpaka", kind="private"
    )
    env, layout, _ = _source_fakeroot_env(
        root, target, derived_plan, derived_settings, tools, "src-clear"
    )
    prepared = _prepare(env, root, "src-clear")
    assert prepared.returncode == 0, (prepared.stdout, prepared.stderr)
    state_dir = Path(env["COMPUTEMCP_STATE_DIR"])
    hold = state_dir / "writer-marker-hold"
    writer = Path(str(layout.source_shared_sandbox) + ".writer")
    assert not hold.exists() and not writer.exists()
    # The flag is created during configure, then the clear step sees a
    # foreign-owned flag and must keep the marker and exit 76.
    env["PYTHONPATH"] = _write_lstat_uid_shim(
        root, hold, name="clear-owner-shim"
    )
    failed = subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=root,
    )
    assert failed.returncode == 76, (failed.returncode, failed.stderr)
    assert "Failed to clear the writer marker hold flag" in failed.stderr, (
        failed.stderr
    )
    assert hold.is_file(), failed.stderr
    assert writer.exists(), "failed flag clear must keep the writer marker"


def test_derived_clean_mount_cleanup_failure_keeps_writer_marker(tmp_path):
    root = tmp_path / "cleanup-fail"
    path, config, target = _derived_config(root)
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(root)
    derived_settings = environment_settings_for_plan(
        target, derived_plan, principal="alpaka", kind="private"
    )
    env, layout, _ = _source_fakeroot_env(
        root, target, derived_plan, derived_settings, tools, "src-cleanup"
    )
    prepared = _prepare(env, root, "src-cleanup")
    assert prepared.returncode == 0, (prepared.stdout, prepared.stderr)
    state_dir = Path(env["COMPUTEMCP_STATE_DIR"])
    hold = state_dir / "writer-marker-hold"
    writer = Path(str(layout.source_shared_sandbox) + ".writer")
    sidecar = Path(str(layout.source_shared_sandbox) + ".data-mount-dirs.json")
    sidecar.mkdir()
    failed = subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=root,
    )
    assert failed.returncode == 2, (failed.returncode, failed.stderr)
    assert "data mount cleanup failed" in failed.stderr, failed.stderr
    assert hold.is_file(), failed.stderr
    assert writer.exists(), "cleanup failure must keep the writer marker"


def test_derived_clean_direct_helper_sigkill_leaves_flag_and_marker(tmp_path):
    root = tmp_path / "sigkill"
    path, config, target = _derived_config(root)
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(root)
    derived_settings = environment_settings_for_plan(
        target, derived_plan, principal="alpaka", kind="private"
    )
    env, layout, _ = _source_fakeroot_env(
        root, target, derived_plan, derived_settings, tools, "src-sigkill"
    )
    prepared = _prepare(env, root, "src-sigkill")
    assert prepared.returncode == 0, (prepared.stdout, prepared.stderr)
    state_dir = Path(env["COMPUTEMCP_STATE_DIR"])
    hold = state_dir / "writer-marker-hold"
    writer = Path(str(layout.source_shared_sandbox) + ".writer")
    assert not hold.exists() and not writer.exists()
    ready = root / "configure-ready"
    shim_dir = root / "block-shim"
    shim_dir.mkdir()
    (shim_dir / "sitecustomize.py").write_text(
        "import os\n"
        "import sys\n"
        "import time\n"
        f"_SANDBOX = {str(layout.source_shared_sandbox)!r}\n"
        f"_READY = {str(ready)!r}\n"
        "if (\n"
        "    len(sys.argv) == 5\n"
        "    and sys.argv[0] == '-'\n"
        "    and os.fspath(sys.argv[1]) == _SANDBOX\n"
        "    and sys.argv[4].endswith('/computemcp-sudo.sh')\n"
        "):\n"
        "    with open(_READY, 'w', encoding='utf-8') as handle:\n"
        "        handle.write('ready\\n')\n"
        "    time.sleep(60)\n",
        encoding="utf-8",
    )
    pythonpath = str(shim_dir)
    inherited = os.environ.get("PYTHONPATH")
    if inherited:
        pythonpath += os.pathsep + inherited
    env["PYTHONPATH"] = pythonpath
    proc = subprocess.Popen(
        ["bash", str(CONTAINER), "configure"],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
        cwd=root,
        start_new_session=True,
    )
    try:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            if ready.is_file():
                break
            if proc.poll() is not None:
                break
            time.sleep(0.05)
        assert ready.is_file(), (
            proc.poll(),
            proc.stderr.read() if proc.poll() is not None else "",
        )
        assert hold.is_file(), "hold flag must be present before configure"
        assert writer.exists(), "writer marker must be held during configure"
        os.killpg(proc.pid, signal.SIGKILL)
        proc.wait(timeout=10)
    finally:
        if proc.poll() is None:
            with contextlib.suppress(OSError):
                os.killpg(proc.pid, signal.SIGKILL)
            proc.wait(timeout=10)
        with contextlib.suppress(Exception):
            if proc.stdout is not None:
                proc.stdout.close()
            if proc.stderr is not None:
                proc.stderr.close()
    assert proc.returncode == -signal.SIGKILL, proc.returncode
    assert hold.is_file(), "SIGKILL must leave the hold flag in place"
    assert writer.exists(), "SIGKILL must leave the writer marker held"


def test_deferred_configure_stamp_failure_job_cleanup_keeps_writer_marker(tmp_path):
    path, config, target = _derived_config(tmp_path)
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(tmp_path)
    derived_settings = environment_settings_for_plan(
        target, derived_plan, principal="alpaka", kind="private"
    )
    layout, source_rev, _ = _prepare_source_fakeroot_shared(
        tmp_path,
        target,
        derived_plan,
        derived_settings,
        tools,
        "src-combined",
    )
    source_gen = source_rev.split(":", 1)[1]
    stamp_path = Path(layout.source_stamp)
    stamp_path.unlink()
    stamp_path.mkdir()
    env, _, state = _env_for(
        target,
        derived_plan,
        tmp_path,
        tools,
        job_id="job-combined",
        kind="shared",
    )
    env.update(
        {
            "COMPUTEMCP_BUNDLE_DIR": str(BUNDLE_DIR),
            "COMPUTEMCP_STATE_DIR": str(state),
            "COMPUTEMCP_JOB_ID": "job-combined",
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_CONTAINER_PORT": "0",
            "COMPUTEMCP_SSH_WAIT_SECONDS": "5",
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "COMPUTEMCP_IMAGE": "docker://ubuntu:24.04",
            "COMPUTEMCP_RECIPE_BUILD_REVISION": source_rev,
            "COMPUTEMCP_IMAGE_DIR": (
                f"{layout.environment_dir}/images/{source_gen}"
            ),
            "COMPUTEMCP_SANDBOX_DIR": (
                f"{layout.environment_dir}/images/{source_gen}/sandbox"
            ),
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(
                layout.source_shared_sandbox
            ),
            "COMPUTEMCP_CLEAN_SOURCE": "",
            "COMPUTEMCP_DERIVED_SOURCE_REVISION": "",
            "COMPUTEMCP_CLEAN_IMAGE": "",
            "COMPUTEMCP_IMAGE_DIGEST": "",
            "COMPUTEMCP_JOB_KIND": "shared",
            "COMPUTEMCP_CLIENT_ID": "",
            "COMPUTEMCP_BUILD_LOCATION": "login",
        }
    )
    state.mkdir(parents=True, exist_ok=True)
    os.chmod(state, 0o700)
    (state / "writable-deferred").write_text("", encoding="utf-8")
    settings = tmp_path / "combined-job.settings"
    exports = [
        f"export {key}={shlex.quote(value)}"
        for key, value in sorted(env.items())
        if (key.startswith("COMPUTEMCP_") or key in ("PATH", "HOME", "USER", "LOGNAME"))
        and isinstance(value, str)
    ]
    settings.write_text("\n".join(exports) + "\n", encoding="utf-8")
    writer = Path(str(layout.source_shared_sandbox) + ".writer")
    hold = state / "writer-marker-hold"
    assert not writer.exists() and not hold.exists()
    # Real job.sh drives real container.sh configure (fake apptainer shim);
    # the stamp write fails and job.sh's real cleanup must keep the marker.
    result = subprocess.run(
        ["/bin/bash", str(JOB), str(settings)],
        capture_output=True,
        text=True,
        timeout=120,
        env={"SLURM_JOB_ID": "9101", "PATH": env["PATH"]},
        cwd=tmp_path,
    )
    assert result.returncode == 1, (result.returncode, result.stdout, result.stderr)
    assert "Failed to record the clean source stamp" in result.stderr, result.stderr
    assert writer.is_file(), result.stderr
    assert hold.is_file(), result.stderr


def test_deferred_configure_group_writable_state_keeps_writer_marker(tmp_path):
    root = tmp_path / "mode-job"
    path, config, target = _derived_config(root)
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(root)
    derived_settings = environment_settings_for_plan(
        target, derived_plan, principal="alpaka", kind="private"
    )
    layout, source_rev, _ = _prepare_source_fakeroot_shared(
        root,
        target,
        derived_plan,
        derived_settings,
        tools,
        "src-mode-job",
    )
    source_gen = source_rev.split(":", 1)[1]
    env, _, state = _env_for(
        target,
        derived_plan,
        root,
        tools,
        job_id="job-mode",
        kind="shared",
    )
    env.update(
        {
            "COMPUTEMCP_BUNDLE_DIR": str(BUNDLE_DIR),
            "COMPUTEMCP_STATE_DIR": str(state),
            "COMPUTEMCP_JOB_ID": "job-mode",
            "COMPUTEMCP_CONTAINER_RUNTIME": "apptainer",
            "COMPUTEMCP_CONTAINER_PORT": "0",
            "COMPUTEMCP_SSH_WAIT_SECONDS": "5",
            "COMPUTEMCP_ROOT_MODE": "fakeroot",
            "COMPUTEMCP_IMAGE": "docker://ubuntu:24.04",
            "COMPUTEMCP_RECIPE_BUILD_REVISION": source_rev,
            "COMPUTEMCP_IMAGE_DIR": (
                f"{layout.environment_dir}/images/{source_gen}"
            ),
            "COMPUTEMCP_SANDBOX_DIR": (
                f"{layout.environment_dir}/images/{source_gen}/sandbox"
            ),
            "COMPUTEMCP_WRITABLE_SANDBOX_DIR": str(
                layout.source_shared_sandbox
            ),
            "COMPUTEMCP_CLEAN_SOURCE": "",
            "COMPUTEMCP_DERIVED_SOURCE_REVISION": "",
            "COMPUTEMCP_CLEAN_IMAGE": "",
            "COMPUTEMCP_IMAGE_DIGEST": "",
            "COMPUTEMCP_JOB_KIND": "shared",
            "COMPUTEMCP_CLIENT_ID": "",
            "COMPUTEMCP_BUILD_LOCATION": "login",
        }
    )
    state.mkdir(parents=True, exist_ok=True)
    os.chmod(state, 0o775)
    (state / "writable-deferred").write_text("", encoding="utf-8")
    settings = root / "mode-job.settings"
    exports = [
        f"export {key}={shlex.quote(value)}"
        for key, value in sorted(env.items())
        if (key.startswith("COMPUTEMCP_") or key in ("PATH", "HOME", "USER", "LOGNAME"))
        and isinstance(value, str)
    ]
    settings.write_text("\n".join(exports) + "\n", encoding="utf-8")
    writer = Path(str(layout.source_shared_sandbox) + ".writer")
    hold = state / "writer-marker-hold"
    assert not writer.exists() and not hold.exists()
    # Real job.sh drives real container.sh configure; the helper rejects the
    # group-writable state directory with exit 76 and job.sh must keep the
    # writer marker it acquired.
    result = subprocess.run(
        ["/bin/bash", str(JOB), str(settings)],
        capture_output=True,
        text=True,
        timeout=120,
        env={"SLURM_JOB_ID": "9102", "PATH": env["PATH"]},
        cwd=root,
    )
    assert result.returncode == 76, (result.returncode, result.stdout, result.stderr)
    assert "group or other writable" in result.stderr, result.stderr
    assert writer.is_file(), result.stderr
    assert not hold.exists() and not hold.is_symlink(), result.stderr


def test_derived_clean_headless_run_verifies_snapshot_without_building(tmp_path):
    path, config, target = _derived_config(tmp_path)
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(tmp_path)
    derived_settings = environment_settings_for_plan(
        target, derived_plan, principal="alpaka", kind="private"
    )
    _layout, _source_rev, _ = _prepare_source_fakeroot_shared(
        tmp_path,
        target,
        derived_plan,
        derived_settings,
        tools,
        "src-run",
    )
    derived_env, settings, state = _env_for(
        target, derived_plan, tmp_path, tools, job_id="derived-run"
    )
    prepared = _prepare(derived_env, tmp_path, "derived-run")
    assert prepared.returncode == 0, (prepared.stdout, prepared.stderr)
    settings_file = _settings_path_from(prepared)
    layout = environment_deployment_layout(
        target, "q1", "bench", principal="alpaka"
    )
    (state / "run.argv").write_bytes(b"/bin/true\x00")
    (state / "run.env").write_bytes(b"")
    (state / "run.cwd").write_text(
        f"/home/{settings['COMPUTEMCP_SSH_USER']}\n", encoding="utf-8"
    )
    base = Path(layout.clean_image_target)
    stamp_path = Path(layout.source_stamp)
    manifest_path = Path(layout.manifest_path)
    original_stamp = stamp_path.read_text(encoding="utf-8")
    original_manifest = manifest_path.read_bytes()
    original_base = base.read_bytes()
    builds = _build_count(tools)

    def run_headless():
        return subprocess.run(
            [
                "bash",
                "-c",
                f"source {shlex.quote(str(settings_file))}; "
                "export COMPUTEMCP_RUN_MODE=headless; "
                f"exec bash {shlex.quote(str(CONTAINER))} run",
            ],
            capture_output=True,
            text=True,
            timeout=60,
            env=derived_env,
            cwd=tmp_path,
        )

    ran = run_headless()
    assert ran.returncode == 0, (ran.returncode, ran.stdout, ran.stderr)
    assert _build_count(tools) == builds
    assert manifest_path.read_bytes() == original_manifest

    # Stale stamp fails closed without building.
    stamp_path.write_text(
        json.dumps(
            {
                "version": 1,
                "generation": json.loads(original_manifest)[
                    "derived_source"
                ]["generation"],
                "token": "9" * 32,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n",
        encoding="utf-8",
    )
    os.chmod(stamp_path, 0o600)
    stale = run_headless()
    assert stale.returncode == 1, (stale.returncode, stale.stderr)
    assert "Clean snapshot is stale" in stale.stderr, stale.stderr
    assert _build_count(tools) == builds
    assert manifest_path.read_bytes() == original_manifest
    stamp_path.write_text(original_stamp, encoding="utf-8")
    os.chmod(stamp_path, 0o600)

    # Tampered base fails closed without building.
    os.chmod(base, 0o644)
    base.write_bytes(original_base + b"tamper")
    os.chmod(base, 0o444)
    tampered = run_headless()
    assert tampered.returncode == 1, (tampered.returncode, tampered.stderr)
    assert "Clean snapshot mismatch" in tampered.stderr, tampered.stderr
    assert _build_count(tools) == builds
    os.chmod(base, 0o644)
    base.write_bytes(original_base)
    os.chmod(base, 0o444)

    # Missing base fails closed without building.
    base_hidden = base.with_name("base.sif.hidden")
    base.rename(base_hidden)
    try:
        missing = run_headless()
        assert missing.returncode == 1, (missing.returncode, missing.stderr)
        assert "Missing materialized clean base" in missing.stderr, missing.stderr
        assert _build_count(tools) == builds
    finally:
        base_hidden.rename(base)
    assert manifest_path.read_bytes() == original_manifest


def test_shared_fakeroot_stamp_ordered_around_configure_and_stop(tmp_path):
    root = tmp_path / "order"
    path, config, target = _derived_config(root)
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(root)
    derived_settings = environment_settings_for_plan(
        target, derived_plan, principal="alpaka", kind="private"
    )
    env, layout, source_rev = _source_fakeroot_env(
        root, target, derived_plan, derived_settings, tools, "src-order"
    )
    prepared = _prepare(env, root, "src-order")
    assert prepared.returncode == 0, (prepared.stdout, prepared.stderr)
    stamp = Path(layout.source_stamp)
    shared = Path(layout.source_shared_sandbox)
    writer = Path(str(shared) + ".writer")
    assert stamp.is_file()
    assert not writer.exists()
    template = Path(layout.source_image_dir) / "sandbox"

    # A configure failure before the writable stamp step leaves no stamp and
    # fails closed: the hold flag records the attempt and keeps the writer
    # marker held so a derived prepare cannot reuse a stale stamp.
    stamp.unlink()
    shutil.rmtree(shared)
    fakeroot_bin = template / "usr/bin/fakeroot"
    saved_fakeroot = fakeroot_bin.read_bytes()
    fakeroot_bin.unlink()
    configure_failed = _prepare(env, root, "src-order")
    assert configure_failed.returncode == 1, (
        configure_failed.returncode,
        configure_failed.stderr,
    )
    assert not stamp.exists()
    hold = Path(env["COMPUTEMCP_STATE_DIR"]) / "writer-marker-hold"
    assert hold.is_file(), configure_failed.stderr
    assert writer.exists(), configure_failed.stderr
    fakeroot_bin.write_bytes(saved_fakeroot)
    os.chmod(fakeroot_bin, 0o755)
    shutil.rmtree(shared)
    # Operator recovery after a deliberate failed configure: drop the hold
    # flag and release this job's marker before a fresh configure attempt.
    hold.unlink()
    released = _sandbox_marker(env, root, "writer-release")
    assert released.returncode == 0, released.stderr

    # A successful configure writes the stamp and releases the writer marker.
    configured = _prepare(env, root, "src-order")
    assert configured.returncode == 0, (configured.stdout, configured.stderr)
    assert stamp.is_file()
    assert not writer.exists()
    original_stamp = stamp.read_text(encoding="utf-8")
    original_doc = json.loads(original_stamp)

    # Hold the writer marker, then prove stop observes the old stamp, a failed
    # stop keeps stamp+marker, and a proven stop bumps the stamp before
    # releasing the marker.
    acquired = _sandbox_marker(env, root, "writer-acquire")
    assert acquired.returncode == 0, acquired.stderr
    observed_stamp = root / "stop-observed-stamp.json"
    observed_marker = root / "stop-observed-marker.txt"
    stop_bin = root / "stop-bin"
    stop_bin.mkdir()
    _write_tool(
        stop_bin / "apptainer",
        f"""#!/usr/bin/env bash
set -euo pipefail
case "$*" in
  'instance list')
    printf 'INSTANCE NAME PID IP IMAGE\n'
    printf '%s 123 local image\n' "$COMPUTEMCP_CONTAINER_NAME" ;;
  "instance stop $COMPUTEMCP_CONTAINER_NAME")
    cp -- {shlex.quote(str(stamp))} {shlex.quote(str(observed_stamp))}
    if [ -f {shlex.quote(str(writer))} ]; then
      printf 'present\n' > {shlex.quote(str(observed_marker))}
    else
      printf 'absent\n' > {shlex.quote(str(observed_marker))}
    fi
    exit "${{TEST_STOP_RC:-0}}" ;;
  *) exit 0 ;;
esac
""",
    )
    stop_env = dict(env)
    stop_env["PATH"] = str(stop_bin) + os.pathsep + env["PATH"]
    stop_env["COMPUTEMCP_CONTAINER_NAME"] = "computemcp-stamp-order"
    failed_env = dict(stop_env)
    failed_env["TEST_STOP_RC"] = "23"
    failed_stop = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        capture_output=True,
        text=True,
        timeout=60,
        env=failed_env,
        cwd=root,
    )
    assert failed_stop.returncode == 23, (failed_stop.returncode, failed_stop.stderr)
    assert observed_stamp.read_text(encoding="utf-8") == original_stamp
    assert observed_marker.read_text(encoding="utf-8") == "present\n"
    assert stamp.read_text(encoding="utf-8") == original_stamp
    assert writer.is_file()

    stopped = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        capture_output=True,
        text=True,
        timeout=60,
        env=stop_env,
        cwd=root,
    )
    assert stopped.returncode == 0, (stopped.returncode, stopped.stderr)
    assert observed_stamp.read_text(encoding="utf-8") == original_stamp
    assert observed_marker.read_text(encoding="utf-8") == "present\n"
    assert not writer.exists()
    new_doc = json.loads(stamp.read_text(encoding="utf-8"))
    assert new_doc["version"] == original_doc["version"] == 1
    assert new_doc["generation"] == original_doc["generation"]
    assert new_doc["token"] != original_doc["token"]
    assert re.fullmatch(r"[0-9a-f]{32}", new_doc["token"])
    assert (stamp.stat().st_mode & 0o777) == 0o600


def test_derived_clean_template_fallback_accepts_compute_source_manifest(
    tmp_path,
):
    path, config, target = _derived_config(tmp_path)
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(tmp_path)
    derived_settings = environment_settings_for_plan(
        target, derived_plan, principal="alpaka", kind="private"
    )
    layout, source_rev, _ = _prepare_source_fakeroot_shared(
        tmp_path, target, derived_plan, derived_settings, tools, "src-tpl-c"
    )
    source_gen = source_rev.split(":", 1)[1]
    shutil.rmtree(Path(layout.source_shared_sandbox))
    Path(layout.source_stamp).unlink()
    src_manifest_path = (
        Path(layout.environment_dir) / "images" / source_gen / "manifest.json"
    )
    manifest = json.loads(src_manifest_path.read_text(encoding="utf-8"))
    from compute_mcp.slurm_policy import build_setup_digest_from_hooks

    compute_hooks = [
        line
        for line in derived_settings.get(
            "COMPUTEMCP_COMPUTE_PROVISION_ENV", ""
        ).split("\n")
        if line
    ]
    manifest["build_location"] = "compute"
    manifest["build_setup_digest"] = build_setup_digest_from_hooks(
        "compute", compute_hooks
    )
    os.chmod(src_manifest_path, 0o644)
    src_manifest_path.write_text(
        json.dumps(manifest, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    os.chmod(src_manifest_path, 0o444)
    derived_env, _, _ = _env_for(
        target, derived_plan, tmp_path, tools, job_id="derived-tpl-compute"
    )
    prepared = _prepare(derived_env, tmp_path, "derived-tpl-compute")
    assert prepared.returncode == 0, (prepared.stdout, prepared.stderr)
    out_manifest = json.loads(
        Path(layout.manifest_path).read_text(encoding="utf-8")
    )
    assert out_manifest["derived_source"]["kind"] == "template"
    assert out_manifest["build_location"] == "login"


def test_operator_clean_top_gate_requires_image_digest(tmp_path):
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(tmp_path)
    env, _, _ = _env_for(
        target, plan, tmp_path, tools, job_id="operator-empty-digest"
    )
    env["COMPUTEMCP_IMAGE_DIGEST"] = ""
    result = subprocess.run(
        ["bash", str(CONTAINER), "configure"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert result.returncode == 2, (result.returncode, result.stderr)
    layout = environment_deployment_layout(
        target, "q1", "bench", principal="alpaka"
    )
    assert not Path(layout.image_dir).exists()


def test_operator_clean_enforces_sif_ownership_and_mode_rules(tmp_path):
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(tmp_path)
    env, settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="operator-mode"
    )
    layout = environment_deployment_layout(
        target, "q1", "bench", principal="alpaka"
    )
    source = Path(settings["COMPUTEMCP_CLEAN_IMAGE"])
    base = Path(layout.clean_image_target)

    # Unsafe source mode is rejected at configure with the same SIF helper.
    original_source_mode = stat.S_IMODE(source.stat().st_mode)
    try:
        os.chmod(source, 0o666)
        rejected_source = _prepare(env, tmp_path, "operator-mode")
        assert rejected_source.returncode == 1, (
            rejected_source.returncode,
            rejected_source.stderr,
        )
        assert "unsafe group/other write mode bits" in rejected_source.stderr
        assert not base.exists()
    finally:
        os.chmod(source, original_source_mode)

    prepared = _prepare(env, tmp_path, "operator-mode")
    assert prepared.returncode == 0, prepared.stderr
    settings_file = _settings_path_from(prepared)

    # Unsafe materialized base is rejected by start and daemonless run.
    os.chmod(base, 0o664)
    try:
        started = _start_container(settings_file, env, tmp_path)
        assert started.returncode == 1, (started.returncode, started.stderr)
        assert "unsafe group/other write mode bits" in started.stderr
        ran = subprocess.run(
            ["bash", str(CONTAINER), "run"],
            capture_output=True,
            text=True,
            timeout=60,
            env=dict(env, COMPUTEMCP_RUN_MODE="headless"),
            cwd=tmp_path,
        )
        assert ran.returncode != 0
        assert "unsafe group/other write mode bits" in ran.stderr
    finally:
        os.chmod(base, 0o444)


def test_operator_clean_live_layout_source_outside_environment_succeeds(tmp_path):
    """Operator clean configure/start with the live-stack layout.

    The operator SIF lives outside the environment tree and may be owned by
    root or an Apptainer userns-mapped uid after ``sudo chmod 0444``.  The
    source is copied into the generation as an operator-owned 0444 base whose
    strict owner/mode rule still applies, and the digest pin is verified on
    the materialized copy.
    """
    import textwrap

    for name, spoof_uid in (("root-0444", 0), ("mapped-0444", 65534)):
        case_root = tmp_path / name
        path, config, target = _load(case_root)
        plan = _plan(config, queue="q1", environment="bench")
        tools = _make_tools(case_root)
        env, settings, _state = _env_for(
            target, plan, case_root, tools, job_id=f"operator-{name}"
        )
        layout = environment_deployment_layout(
            target, "q1", "bench", principal="alpaka"
        )
        source = Path(settings["COMPUTEMCP_CLEAN_IMAGE"])
        assert not str(source).startswith(
            str(settings["COMPUTEMCP_ENVIRONMENT_DIR"]) + "/"
        )
        os.chmod(source, 0o444)
        shim = case_root / "source-owner-shim"
        shim.mkdir()
        (shim / "sitecustomize.py").write_text(
            textwrap.dedent(
                f"""                import os
                _REAL_LSTAT = os.lstat
                _TARGET = {str(source)!r}
                def _lstat(path, *args, **kwargs):
                    st = _REAL_LSTAT(path, *args, **kwargs)
                    if os.fspath(path) == _TARGET:
                        st = os.stat_result(
                            (st.st_mode, st.st_ino, st.st_dev, st.st_nlink,
                             {spoof_uid!r}, st.st_gid, st.st_size,
                             st.st_atime, st.st_mtime, st.st_ctime)
                        )
                    return st
                os.lstat = _lstat
                """
            ),
            encoding="utf-8",
        )
        pythonpath = str(shim)
        if env.get("PYTHONPATH"):
            pythonpath += os.pathsep + env["PYTHONPATH"]
        env["PYTHONPATH"] = pythonpath

        prepared = _prepare(env, case_root, f"operator-{name}")
        assert prepared.returncode == 0, (name, prepared.stderr)
        settings_file = _settings_path_from(prepared)
        base = Path(layout.clean_image_target)
        base_stat = base.stat()
        assert base_stat.st_uid == os.getuid(), (name, base_stat)
        assert (base_stat.st_mode & 0o7777) == 0o444, (name, oct(base_stat.st_mode))

        started = _start_container(settings_file, env, case_root)
        assert started.returncode == 0, (name, started.stderr)
        _kill_banner(_state)


def test_derived_clean_rejects_symlink_and_unsafe_source_or_stamp(tmp_path):
    # Symlinked writable parent is refused at prepare; start fails closed on
    # the stale snapshot after a later symlink swap.
    path, config, target = _derived_config(tmp_path / "writable")
    derived_plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(tmp_path / "writable")
    derived_settings = environment_settings_for_plan(
        target, derived_plan, principal="alpaka", kind="private"
    )
    layout, source_rev, _ = _prepare_source_fakeroot_shared(
        tmp_path / "writable",
        target,
        derived_plan,
        derived_settings,
        tools,
        "src-symlink",
    )
    source_gen = source_rev.split(":", 1)[1]
    writable_gen = Path(layout.environment_dir) / "writable" / source_gen
    real = writable_gen.with_name(source_gen + ".real")
    writable_gen.rename(real)
    writable_gen.symlink_to(real, target_is_directory=True)
    try:
        derived_env, _, _ = _env_for(
            target,
            derived_plan,
            tmp_path / "writable",
            tools,
            job_id="derived-symlink",
        )
        prepared = _prepare(derived_env, tmp_path / "writable", "derived-symlink")
        assert prepared.returncode == 1, (prepared.returncode, prepared.stderr)
        assert not Path(layout.image_dir).exists()
    finally:
        writable_gen.unlink()
        real.rename(writable_gen)

    derived_env, _, _ = _env_for(
        target,
        derived_plan,
        tmp_path / "writable",
        tools,
        job_id="derived-symlink-build",
    )
    prepared = _prepare(
        derived_env, tmp_path / "writable", "derived-symlink-build"
    )
    assert prepared.returncode == 0, (prepared.stdout, prepared.stderr)
    settings_file = _settings_path_from(prepared)
    writable_gen.rename(real)
    writable_gen.symlink_to(real, target_is_directory=True)
    try:
        started = _start_container(settings_file, derived_env, tmp_path / "writable")
        assert started.returncode == 1, (started.returncode, started.stderr)
        assert "Clean snapshot is stale" in started.stderr, started.stderr
    finally:
        writable_gen.unlink()
        real.rename(writable_gen)

    def prepare_rejected(name, mutate):
        case_root = tmp_path / name
        path, config, target = _derived_config(case_root)
        derived_plan = _plan(config, queue="q1", environment="bench")
        tools = _make_tools(case_root)
        derived_settings = environment_settings_for_plan(
            target, derived_plan, principal="alpaka", kind="private"
        )
        layout, _, _ = _prepare_source_fakeroot_shared(
            case_root,
            target,
            derived_plan,
            derived_settings,
            tools,
            f"src-{name}",
        )
        extra = mutate(case_root, layout) or {}
        derived_env, _, _ = _env_for(
            target,
            derived_plan,
            case_root,
            tools,
            job_id=f"derived-{name}",
            extra=extra,
        )
        result = _prepare(derived_env, case_root, f"derived-{name}")
        assert result.returncode == 1, (name, result.returncode, result.stderr)
        assert not Path(layout.image_dir).exists(), name
        assert not list(
            Path(layout.environment_dir, "images").glob(".staging-*")
        ), name

    def symlink_source_image_dir(_root, layout):
        image_dir = Path(layout.source_image_dir)
        real_dir = image_dir.with_name(image_dir.name + ".real")
        image_dir.rename(real_dir)
        image_dir.symlink_to(real_dir, target_is_directory=True)

    def symlink_manifest(_root, layout):
        manifest = Path(layout.source_image_dir) / "manifest.json"
        real_manifest = manifest.with_name("manifest.json.real")
        manifest.rename(real_manifest)
        manifest.symlink_to(real_manifest)

    def symlink_template(_root, layout):
        template = Path(layout.source_image_dir) / "sandbox"
        real_template = template.with_name("sandbox.real")
        template.rename(real_template)
        template.symlink_to(real_template, target_is_directory=True)

    def symlink_stamp(_root, layout):
        stamp = Path(layout.source_stamp)
        real_stamp = stamp.with_name("sandbox.stamp.real")
        stamp.rename(real_stamp)
        stamp.symlink_to(real_stamp)

    def broad_stamp(_root, layout):
        os.chmod(layout.source_stamp, 0o644)

    def foreign_stamp_owner(case_root, layout):
        shim_dir = case_root / "stamp-owner-shim"
        shim_dir.mkdir()
        target_path = str(Path(layout.source_stamp))
        (shim_dir / "sitecustomize.py").write_text(
            "import os\n"
            f"_TARGET = {target_path!r}\n"
            "_real_lstat = os.lstat\n"
            "def _lstat(path, *args, **kwargs):\n"
            "    st = _real_lstat(path, *args, **kwargs)\n"
            "    try:\n"
            "        if os.fspath(path) == _TARGET:\n"
            "            return os.stat_result(\n"
            "                (st.st_mode, st.st_ino, st.st_dev, st.st_nlink,\n"
            "                 st.st_uid + 12345, st.st_gid, st.st_size,\n"
            "                 st.st_atime, st.st_mtime, st.st_ctime)\n"
            "            )\n"
            "    except Exception:\n"
            "        pass\n"
            "    return st\n"
            "os.lstat = _lstat\n",
            encoding="utf-8",
        )
        pythonpath = str(shim_dir)
        inherited = os.environ.get("PYTHONPATH")
        if inherited:
            pythonpath += os.pathsep + inherited
        return {"PYTHONPATH": pythonpath}

    def sandbox_not_directory(_root, layout):
        shared = Path(layout.source_shared_sandbox)
        shutil.rmtree(shared)
        shared.write_text("not a directory\n", encoding="utf-8")

    def symlink_writer_marker(case_root, layout):
        marker = Path(str(layout.source_shared_sandbox) + ".writer")
        target_file = case_root / "writer-target"
        target_file.write_text("busy\n", encoding="utf-8")
        marker.symlink_to(target_file)

    for name, mutate in (
        ("symlink-source-image", symlink_source_image_dir),
        ("symlink-manifest", symlink_manifest),
        ("symlink-template", symlink_template),
        ("symlink-stamp", symlink_stamp),
        ("mode-0644", broad_stamp),
        ("foreign-owner", foreign_stamp_owner),
        ("sandbox-not-directory", sandbox_not_directory),
        ("symlink-writer", symlink_writer_marker),
    ):
        prepare_rejected(name, mutate)


def test_derived_clean_sif_ownership_and_mode_rules(tmp_path):
    def write_owner_shim(case_root, *, spoof_uid, chmod_log):
        shim_dir = case_root / "sif-owner-shim"
        shim_dir.mkdir()
        (shim_dir / "sitecustomize.py").write_text(
            "import os\n"
            "_REAL_LSTAT = os.lstat\n"
            "_REAL_CHMOD = os.chmod\n"
            f"_SPOOF_UID = {spoof_uid!r}\n"
            f"_CHMOD_LOG = {str(chmod_log)!r}\n"
            "def _is_sif(path):\n"
            "    try:\n"
            "        return os.fspath(path).endswith('/base.sif')\n"
            "    except TypeError:\n"
            "        return False\n"
            "def _lstat(path, *args, **kwargs):\n"
            "    st = _REAL_LSTAT(path, *args, **kwargs)\n"
            "    if _SPOOF_UID is not None and _is_sif(path):\n"
            "        return os.stat_result(\n"
            "            (st.st_mode, st.st_ino, st.st_dev, st.st_nlink,\n"
            "             _SPOOF_UID, st.st_gid, st.st_size,\n"
            "             st.st_atime, st.st_mtime, st.st_ctime)\n"
            "        )\n"
            "    return st\n"
            "def _chmod(path, mode, *args, **kwargs):\n"
            "    if _is_sif(path):\n"
            "        with open(_CHMOD_LOG, 'a', encoding='utf-8') as handle:\n"
            "            handle.write('%s %o\\n' % (os.fspath(path), mode))\n"
            "        if _SPOOF_UID == 0:\n"
            "            raise PermissionError(\n"
            "                1, 'Operation not permitted', os.fspath(path)\n"
            "            )\n"
            "    return _REAL_CHMOD(path, mode, *args, **kwargs)\n"
            "os.lstat = _lstat\n"
            "os.chmod = _chmod\n",
            encoding="utf-8",
        )
        pythonpath = str(shim_dir)
        inherited = os.environ.get("PYTHONPATH")
        if inherited:
            pythonpath += os.pathsep + inherited
        return pythonpath

    def run_case(
        name, mode, spoof_uid, *, expect_success, expected_error=None
    ):
        case_root = tmp_path / name
        path, config, target = _derived_config(case_root)
        derived_plan = _plan(config, queue="q1", environment="bench")
        tools = _make_tools(case_root)
        derived_settings = environment_settings_for_plan(
            target, derived_plan, principal="alpaka", kind="private"
        )
        layout, _, _ = _prepare_source_fakeroot_shared(
            case_root,
            target,
            derived_plan,
            derived_settings,
            tools,
            f"src-{name}",
        )
        chmod_log = case_root / "chmod.log"
        pythonpath = write_owner_shim(
            case_root, spoof_uid=spoof_uid, chmod_log=chmod_log
        )
        derived_env, _, _ = _env_for(
            target,
            derived_plan,
            case_root,
            tools,
            job_id=f"derived-{name}",
            extra={
                "PYTHONPATH": pythonpath,
                "FAKE_APPTAINER_DERIVED_SIF_MODE": mode,
            },
        )
        result = _prepare(derived_env, case_root, f"derived-{name}")
        chmod_entries = (
            chmod_log.read_text(encoding="utf-8").splitlines()
            if chmod_log.exists()
            else []
        )
        if not expect_success:
            assert result.returncode == 1, (name, result.returncode, result.stderr)
            assert expected_error in result.stderr, (name, result.stderr)
            assert not Path(layout.image_dir).exists(), name
            assert not list(
                Path(layout.environment_dir, "images").glob(".staging-*")
            ), name
            assert chmod_entries == [], (name, chmod_entries)
            return
        assert result.returncode == 0, (name, result.stdout, result.stderr)
        base = Path(layout.clean_image_target)
        assert (base.stat().st_mode & 0o7777) == 0o444, name
        manifest = json.loads(
            Path(layout.manifest_path).read_text(encoding="utf-8")
        )
        assert manifest["sif_digest"] == (
            "sha256:" + hashlib.sha256(base.read_bytes()).hexdigest()
        ), name
        if spoof_uid == 0:
            assert chmod_entries == [], (name, chmod_entries)
            settings_file = _settings_path_from(result)
            started = _start_container(settings_file, derived_env, case_root)
            assert started.returncode == 0, (name, started.stderr)
            _kill_banner(settings_file.parent)
        else:
            assert any(entry.endswith(" 444") for entry in chmod_entries), (
                name,
                chmod_entries,
            )

    # Root-owned 0444 from a setuid Apptainer build is accepted without chmod
    # and still passes digest-only start verification.
    run_case("root-0444", "0444", 0, expect_success=True)
    # Root-owned broad or setuid mode bits and unreadable root files fail.
    run_case(
        "root-0666",
        "0666",
        0,
        expect_success=False,
        expected_error="unsafe group/other write mode bits",
    )
    run_case(
        "root-04755",
        "04755",
        0,
        expect_success=False,
        expected_error="unsafe setuid/setgid mode bits",
    )
    run_case(
        "root-unreadable",
        "0000",
        0,
        expect_success=False,
        expected_error="not readable by the operator account",
    )
    # Another owner uid fails closed; an operator-owned 0644 is chmodded 0444.
    run_case(
        "other-owner",
        "0444",
        os.getuid() + 12345,
        expect_success=False,
        expected_error="not owned by the operator account or root",
    )
    run_case("euid-0644", "0644", None, expect_success=True)


# -- typed helper derived manifest verification ------------------------------


def test_helper_derived_clean_manifest_verification_and_operator_old_path(
    tmp_path,
):
    path, config, target = _load(
        tmp_path / "derived", bench_derived=True, bench_pin=False
    )
    plan = _plan(config, queue="q1", environment="bench")
    settings = environment_settings_for_plan(target, plan)
    wire_settings, _ = _validated_settings(settings, job_id="job-1")
    wire_settings["COMPUTEMCP_CPUS_PER_NODE"] = "24"
    wire_settings["COMPUTEMCP_MEMORY_PER_NODE_MIB"] = "64000"
    layout = environment_deployment_layout(
        target, "q1", "bench", principal="alpaka"
    )
    revision = wire_settings["COMPUTEMCP_DERIVED_SOURCE_REVISION"]
    source_gen = revision.split(":", 1)[1]
    base_bytes = b"derived clean base\n"
    stamp_token = "a" * 32
    base = Path(layout.clean_image_target)
    manifest_path = Path(layout.manifest_path)
    stamp_path = Path(layout.source_stamp)
    base_bytes_sha = "sha256:" + hashlib.sha256(base_bytes).hexdigest()
    payload = deployment_manifest_payload(
        layout,
        recipe_build_revision=wire_settings[
            "COMPUTEMCP_RECIPE_BUILD_REVISION"
        ],
        root_mode="clean",
        container_user=wire_settings["COMPUTEMCP_SSH_USER"],
        runtime=wire_settings["COMPUTEMCP_CONTAINER_RUNTIME"],
        image=wire_settings["COMPUTEMCP_IMAGE"],
        gpus=wire_settings["COMPUTEMCP_GPU_VENDORS"],
        build_location=wire_settings["COMPUTEMCP_BUILD_LOCATION"],
        architecture=wire_settings["COMPUTEMCP_ARCHITECTURE"],
        clean_image="",
        image_digest="",
        build_manifest_version=2,
        build_setup_digest=wire_settings["COMPUTEMCP_BUILD_SETUP_DIGEST"],
        build_helper_revision=wire_settings[
            "COMPUTEMCP_BUILD_HELPER_REVISION"
        ],
        build_revision=wire_settings["COMPUTEMCP_BUILD_REVISION"],
        clean_source="derived",
        derived_source_revision=revision,
        derived_source={
            "kind": "shared-sandbox",
            "generation": source_gen,
            "stamp": stamp_token,
        },
        sif_digest=base_bytes_sha,
    )

    def restore_fixture():
        base.parent.mkdir(parents=True, exist_ok=True)
        if base.exists():
            os.chmod(base, 0o644)
        base.write_bytes(base_bytes)
        os.chmod(base, 0o444)
        if manifest_path.exists():
            os.chmod(manifest_path, 0o644)
        manifest_path.write_text(
            json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n",
            encoding="utf-8",
        )
        os.chmod(manifest_path, 0o444)
        stamp_path.parent.mkdir(parents=True, exist_ok=True)
        stamp_path.write_text(
            json.dumps(
                {
                    "version": 1,
                    "generation": source_gen,
                    "token": stamp_token,
                },
                sort_keys=True,
                separators=(",", ":"),
            )
            + "\n",
            encoding="utf-8",
        )
        os.chmod(stamp_path, 0o600)

    restore_fixture()
    bundle_dir, tools, _provision_log_path, _sbatch_log = _helper_bundle(
        tmp_path
    )

    def submit(settings_obj):
        return _helper_run(
            bundle_dir,
            tools,
            _submit_request(bundle_dir, settings_obj, "job-1"),
        )

    accepted = submit(wire_settings)
    assert accepted["status"] == "ok", accepted
    assert accepted["code"] == "submitted"

    # Missing base/manifest/stamp fail closed as manifest_missing.
    base_hidden = base.with_name("base.sif.hidden")
    base.rename(base_hidden)
    missing_base = submit(wire_settings)
    assert missing_base["code"] == "manifest_missing"
    base_hidden.rename(base)

    manifest_hidden = manifest_path.with_name("manifest.json.hidden")
    manifest_path.rename(manifest_hidden)
    missing_manifest = submit(wire_settings)
    assert missing_manifest["code"] == "manifest_missing"
    manifest_hidden.rename(manifest_path)

    stamp_hidden = stamp_path.with_name("sandbox.stamp.hidden")
    stamp_path.rename(stamp_hidden)
    missing_stamp = submit(wire_settings)
    assert missing_stamp["code"] == "manifest_missing"
    stamp_hidden.rename(stamp_path)

    # Forged sif_digest or stale stamp fail closed as deployment_mismatch.
    forged = dict(payload)
    forged["sif_digest"] = "sha256:" + "f" * 64
    os.chmod(manifest_path, 0o644)
    manifest_path.write_text(json.dumps(forged) + "\n", encoding="utf-8")
    forged_result = submit(wire_settings)
    assert forged_result["code"] == "deployment_mismatch"
    restore_fixture()

    stamp_path.write_text(
        json.dumps(
            {"version": 1, "generation": source_gen, "token": "b" * 32},
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n",
        encoding="utf-8",
    )
    os.chmod(stamp_path, 0o600)
    stale = submit(wire_settings)
    assert stale["code"] == "deployment_mismatch"
    restore_fixture()

    # A stamp with broad permissions or a symlink stamp fails closed.
    os.chmod(stamp_path, 0o644)
    broad_stamp = submit(wire_settings)
    assert broad_stamp["code"] == "deployment_mismatch"
    restore_fixture()

    real_stamp = stamp_path.with_name("sandbox.stamp.real")
    stamp_path.rename(real_stamp)
    stamp_path.symlink_to(real_stamp)
    try:
        symlink_stamp = submit(wire_settings)
        assert symlink_stamp["code"] == "deployment_mismatch"
    finally:
        stamp_path.unlink()
        real_stamp.rename(stamp_path)
    restore_fixture()

    #Wrong derived revision or clean_source fail closed.
    wrong_revision = dict(wire_settings)
    wrong_revision["COMPUTEMCP_DERIVED_SOURCE_REVISION"] = (
        "sha256:" + "c" * 64
    )
    wrong_rev_result = submit(wrong_revision)
    assert wrong_rev_result["code"] == "deployment_mismatch"

    wrong_source = dict(wire_settings)
    wrong_source["COMPUTEMCP_CLEAN_SOURCE"] = "operator"
    wrong_source["COMPUTEMCP_CLEAN_IMAGE"] = "/scratch/clean.sif"
    wrong_source["COMPUTEMCP_IMAGE_DIGEST"] = "sha256:" + "d" * 64
    wrong_source["COMPUTEMCP_DERIVED_SOURCE_REVISION"] = ""
    wrong_source_result = submit(wrong_source)
    assert wrong_source_result["code"] == "deployment_mismatch"

    mixed = dict(wire_settings)
    mixed["COMPUTEMCP_CLEAN_IMAGE"] = "/scratch/clean.sif"
    mixed_result = submit(mixed)
    assert mixed_result["status"] == "rejected"
    assert mixed_result["code"] == "invalid_settings"

    # Operator clean still follows the old manifest path.
    op_path, op_config, op_target = _load(tmp_path / "operator")
    op_plan = _plan(op_config, queue="q1", environment="bench")
    op_settings = environment_settings_for_plan(op_target, op_plan)
    op_wire, _ = _validated_settings(op_settings, job_id="job-1")
    op_wire["COMPUTEMCP_CPUS_PER_NODE"] = "24"
    op_wire["COMPUTEMCP_MEMORY_PER_NODE_MIB"] = "64000"
    op_layout = environment_deployment_layout(
        op_target, "q1", "bench", principal="alpaka"
    )
    op_base = Path(op_layout.clean_image_target)
    op_base.parent.mkdir(parents=True, exist_ok=True)
    op_source = Path(op_settings["COMPUTEMCP_CLEAN_IMAGE"])
    op_base.write_bytes(op_source.read_bytes())
    os.chmod(op_base, 0o444)
    op_payload = deployment_manifest_payload(
        op_layout,
        recipe_build_revision=op_wire["COMPUTEMCP_RECIPE_BUILD_REVISION"],
        root_mode="clean",
        container_user=op_wire["COMPUTEMCP_SSH_USER"],
        runtime=op_wire["COMPUTEMCP_CONTAINER_RUNTIME"],
        image=op_wire["COMPUTEMCP_IMAGE"],
        gpus=op_wire["COMPUTEMCP_GPU_VENDORS"],
        build_location=op_wire["COMPUTEMCP_BUILD_LOCATION"],
        architecture=op_wire["COMPUTEMCP_ARCHITECTURE"],
        clean_image=op_wire["COMPUTEMCP_CLEAN_IMAGE"],
        image_digest=op_wire["COMPUTEMCP_IMAGE_DIGEST"],
        build_manifest_version=2,
        build_setup_digest=op_wire["COMPUTEMCP_BUILD_SETUP_DIGEST"],
        build_helper_revision=op_wire["COMPUTEMCP_BUILD_HELPER_REVISION"],
        build_revision=op_wire["COMPUTEMCP_BUILD_REVISION"],
    )
    Path(op_layout.manifest_path).write_text(
        json.dumps(op_payload, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8",
    )
    op_accepted = submit(op_wire)
    assert op_accepted["status"] == "ok", op_accepted
    assert op_accepted["code"] == "submitted"


def test_legacy_operator_clean_settings_without_clean_source_still_accepted(
    tmp_path,
):
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1", environment="bench")
    tools = _make_tools(tmp_path)
    env, settings, _ = _env_for(
        target, plan, tmp_path, tools, job_id="legacy-clean"
    )
    legacy_env = dict(env)
    legacy_env.pop("COMPUTEMCP_CLEAN_SOURCE", None)
    legacy_env.pop("COMPUTEMCP_DERIVED_SOURCE_REVISION", None)
    prepared = _prepare(legacy_env, tmp_path, "legacy-clean")
    assert prepared.returncode == 0, (prepared.stdout, prepared.stderr)
    layout = environment_deployment_layout(
        target, "q1", "bench", principal="alpaka"
    )
    manifest = json.loads(
        Path(layout.manifest_path).read_text(encoding="utf-8")
    )
    assert manifest["source_identity"]["kind"] == "clean-sif"
    assert manifest["source_identity"]["verified"] is True
    for key in (
        "clean_source",
        "derived_source_revision",
        "derived_source",
        "sif_digest",
    ):
        assert key not in manifest, key
    settings_file = _settings_path_from(prepared)
    started = _start_container(settings_file, legacy_env, tmp_path)
    assert started.returncode == 0, started.stderr
    _kill_banner(settings_file.parent)
    assert _build_lines(tools) == []
