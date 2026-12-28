# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Hermetic coverage for protected Docker container host identities.

Exercises the shipped Docker container helper and the live-stack prebuild
helper without a Docker daemon: key generation, permissions/ownership,
symlink and writable-overlap refusal, missing public-key regeneration,
concurrent locking, prebuild fingerprinting and container mount/env wiring.
"""

from __future__ import annotations

import importlib.util
import os
import shlex
import shutil
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

_TESTS = Path(__file__).resolve().parent
if str(_TESTS) not in sys.path:
    sys.path.insert(0, str(_TESTS))

from test_environment_deployment import (  # noqa: E402
    CONTAINER,
    _env_for,
    _load,
    _make_tools,
    _plan,
    _write_manifest_for_settings,
)

PREBUILD = (
    Path(__file__).resolve().parent.parent
    / "scripts"
    / "ci"
    / "live_stack"
    / "prebuild_runtime.py"
)
REAL_SSH_KEYGEN = shutil.which("ssh-keygen") or "/usr/bin/ssh-keygen"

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
    container) exit 1 ;;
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


def _load_prebuild_module():
    spec = importlib.util.spec_from_file_location(
        "live_stack_prebuild_runtime", PREBUILD
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _docker_build_env(tmp_path: Path, runtime: str = "docker"):
    path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, settings, state = _env_for(
        target, plan, tmp_path, tools, job_id="docker-host"
    )
    settings = dict(settings)
    settings["COMPUTEMCP_CONTAINER_RUNTIME"] = runtime
    env["COMPUTEMCP_CONTAINER_RUNTIME"] = runtime
    layout, _payload = _write_manifest_for_settings(
        tmp_path, target, plan, settings, client="alpaka", kind="private"
    )
    env["COMPUTEMCP_HOST_HOME"] = str(layout.private_home)
    env["COMPUTEMCP_HOME_BASE"] = layout.home_base
    docker = tools["bindir"] / "docker"
    docker.write_text(DOCKER_STUB, encoding="utf-8")
    docker.chmod(0o755)
    log = tmp_path / "docker.log"
    env["DOCKER_STUB_LOG"] = str(log)
    env["DOCKER_STUB_CP_LOG"] = str(tmp_path / "entrypoint.sh")
    return env, layout, log, state


def _run_docker_build(env, cwd):
    return subprocess.run(
        ["bash", str(CONTAINER), "build"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=cwd,
    )


def _identity_paths(layout):
    identity_dir = Path(layout.image_dir) / "identity"
    key = identity_dir / "ssh_host_ed25519_key"
    return identity_dir, key, key.with_name(key.name + ".pub")


def _fingerprint(key_pub: Path) -> str:
    result = subprocess.run(
        ["ssh-keygen", "-lf", str(key_pub), "-E", "sha256"],
        check=True,
        capture_output=True,
        text=True,
    )
    return result.stdout.split()[1]


def _start_banner_listener():
    listener = socket.socket()
    listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    listener.bind(("127.0.0.1", 0))
    listener.listen(16)
    listener.settimeout(0.1)
    port = listener.getsockname()[1]
    stop = threading.Event()

    def serve():
        while not stop.is_set():
            try:
                conn, _ = listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                conn.sendall(b"SSH-2.0-test\r\n")
                conn.settimeout(0.2)
                while conn.recv(4096):
                    pass
            except OSError:
                pass
            finally:
                conn.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()

    def close():
        stop.set()
        try:
            listener.close()
        except OSError:
            pass
        thread.join(timeout=2)

    return port, close


def _testable_function_block(text: str, name: str) -> str:
    begin = f"# BEGIN computemcp-testable-functions: {name}\n"
    end = f"# END computemcp-testable-functions: {name}\n"
    start = text.index(begin) + len(begin)
    stop = text.index(end, start)
    return text[start:stop]


def _container_host_key_functions() -> str:
    text = CONTAINER.read_text(encoding="utf-8")
    return (
        _testable_function_block(text, "ensure_safe_dir")
        + "\n"
        + _testable_function_block(text, "docker_host_identity")
    )


def _write_container_host_key_wrapper(tmp_path: Path) -> Path:
    wrapper = tmp_path / "docker-host-key.sh"
    wrapper.write_text(
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        + _container_host_key_functions()
        + "\n"
        + 'docker_ensure_host_key\n',
        encoding="utf-8",
    )
    wrapper.chmod(0o755)
    return wrapper


def _slow_ssh_keygen_bin(tmp_path: Path, log: Path, delay: float = 0.4) -> Path:
    bindir = tmp_path / "slow-ssh-keygen-bin"
    bindir.mkdir()
    script = bindir / "ssh-keygen"
    script.write_text(
        "#!/usr/bin/env bash\n"
        "set -euo pipefail\n"
        f"printf '%s\\n' \"$*\" >> {shlex.quote(str(log))}\n"
        "for arg in \"$@\"; do\n"
        f"  if [ \"$arg\" = '-t' ]; then sleep {delay}; fi\n"
        "done\n"
        f"exec {shlex.quote(REAL_SSH_KEYGEN)} \"$@\"\n",
        encoding="utf-8",
    )
    script.chmod(0o755)
    return bindir


def test_docker_host_identity_dir_is_v2_only(tmp_path):
    funcs = _container_host_key_functions()
    script = tmp_path / "identity-dir.sh"
    script.write_text(
        "#!/usr/bin/env bash\nset -euo pipefail\n"
        + funcs
        + "\ndocker_host_identity_dir\n",
        encoding="utf-8",
    )
    env = dict(os.environ)
    env.update({"V2_ENV": "1", "IMAGE_DIR": str(tmp_path / "image")})
    result = subprocess.run(
        ["bash", str(script)],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == str(tmp_path / "image" / "identity")
    env["V2_ENV"] = "0"
    not_v2 = subprocess.run(
        ["bash", str(script)],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
    )
    assert not_v2.returncode != 0
    assert not_v2.stdout.strip() == ""


def _hide_ssh_keygen_env(tmp_path: Path, env: dict[str, str]) -> None:
    bash_env = tmp_path / "hide-ssh-keygen.sh"
    bash_env.write_text(
        "command() {\n"
        "  if [ \"${1:-}\" = \"-v\" ] && [ \"${2:-}\" = \"ssh-keygen\" ]; then\n"
        "    return 1\n"
        "  fi\n"
        "  builtin command \"$@\"\n"
        "}\n",
        encoding="utf-8",
    )
    env["BASH_ENV"] = str(bash_env)


STATEFUL_DOCKER_STUB = r'''#!/usr/bin/env bash
set -euo pipefail
STATE_DIR="${DOCKER_STUB_STATE:?}"
LOG="${DOCKER_STUB_LOG:?}"
mkdir -p "$STATE_DIR"
printf 'docker %s\n' "$*" >> "$LOG"
CMD="${1:-}"
shift || true
ctr_dir() { printf '%s/ctr-%s' "$STATE_DIR" "$1"; }
case "$CMD" in
    info|image|cp|logs|update) exit 0 ;;
    rm)
        NAME=""
        while [ "$#" -gt 0 ]; do
            case "$1" in
                -f|--force) shift ;;
                *) NAME="$1"; shift ;;
            esac
        done
        rm -rf "$(ctr_dir "$NAME")"
        exit 0
        ;;
    stop)
        NAME="${1:-}"
        rm -f "$(ctr_dir "$NAME")/running"
        exit 0
        ;;
    create)
        NAME=""
        MOUNTS=""
        ENVS=""
        while [ "$#" -gt 0 ]; do
            case "$1" in
                --name)
                    NAME="$2"
                    shift 2
                    ;;
                --mount)
                    M="$2"
                    shift 2
                    SRC=""
                    DST=""
                    RW="true"
                    IFS=',' read -r -a PARTS <<< "$M"
                    for P in "${PARTS[@]}"; do
                        case "$P" in
                            src=*) SRC="${P#src=}" ;;
                            dst=*) DST="${P#dst=}" ;;
                            readonly) RW="false" ;;
                        esac
                    done
                    MOUNTS+="${DST}=${SRC}=${RW};"
                    ;;
                --env)
                    ENVS+="$2"$'\n'
                    shift 2
                    ;;
                --label|--publish|--memory|--cpus|--device|--security-opt|--group-add|--restart)
                    shift 2
                    ;;
                *) shift ;;
            esac
        done
        DIR="$(ctr_dir "$NAME")"
        mkdir -p "$DIR"
        id -u > "$DIR/owner"
        printf '%s\n' "${COMPUTEMCP_SYSTEM:-computemcp}" > "$DIR/system"
        printf '%s' "$MOUNTS" > "$DIR/mounts"
        printf '%s' "$ENVS" > "$DIR/envs"
        printf 'false\n' > "$DIR/running"
        exit 0
        ;;
    container)
        SUB="${1:-}"
        shift || true
        case "$SUB" in
            inspect)
                FORMAT=""
                NAME=""
                while [ "$#" -gt 0 ]; do
                    case "$1" in
                        --format)
                            FORMAT="$2"
                            shift 2
                            ;;
                        *)
                            NAME="$1"
                            shift
                            ;;
                    esac
                done
                DIR="$(ctr_dir "$NAME")"
                [ -d "$DIR" ] || exit 1
                [ -n "$FORMAT" ] || exit 0
                case "$FORMAT" in
                    *owner-uid*) cat "$DIR/owner" ;;
                    *org.computemcp.system*) cat "$DIR/system" ;;
                    *HostConfig.NanoCpus*) echo "0 0" ;;
                    *State.Running*) cat "$DIR/running" ;;
                    *Mounts*) cat "$DIR/mounts" ;;
                    *Config.Env*) cat "$DIR/envs" ;;
                    *) echo "$NAME" ;;
                esac
                exit 0
                ;;
            port)
                NAME="$1"
                DIR="$(ctr_dir "$NAME")"
                [ "$(cat "$DIR/running" 2>/dev/null || true)" = true ] || exit 1
                printf '127.0.0.1:%s\n' "${DOCKER_STUB_ENDPOINT_PORT:?}"
                exit 0
                ;;
            *) exit 0 ;;
        esac
        ;;
    start)
        NAME="$1"
        printf 'true\n' > "$(ctr_dir "$NAME")/running"
        exit 0
        ;;
    *) exit 0 ;;
esac
'''


LEGACY_DOCKER_STUB = r'''#!/usr/bin/env bash
set -euo pipefail
printf 'docker %s\n' "$*" >> "${DOCKER_STUB_LOG:?}"
CMD="${1:-}"
shift || true
case "$CMD" in
    info) exit 0 ;;
    image) exit 0 ;;
    build|create|cp|stop|rm) exit 0 ;;
    container)
        SUB="${1:-}"
        shift || true
        case "$SUB" in
            inspect)
                if [ "${1:-}" = "--format" ]; then
                    FORMAT="${2:-}"
                    case "$FORMAT" in
                        *owner-uid*) id -u ;;
                        *org.computemcp.system*) printf '%s\n' "${COMPUTEMCP_SYSTEM:-computemcp}" ;;
                        *State.Running*) echo true ;;
                        *) true ;;
                    esac
                    exit 0
                fi
                [ "${DOCKER_STUB_EXISTS:-0}" = 1 ] && exit 0 || exit 1
                ;;
            port)
                printf '%s\n' "${DOCKER_STUB_ENDPOINT:-127.0.0.1:2222}"
                exit 0
                ;;
        esac
        ;;
    *) exit 0 ;;
esac
'''


def _legacy_docker_env(tmp_path: Path, *, exists: bool):
    bindir = tmp_path / "legacy-bin"
    bindir.mkdir()
    log = tmp_path / "legacy-docker.log"
    docker = bindir / "docker"
    docker.write_text(LEGACY_DOCKER_STUB, encoding="utf-8")
    docker.chmod(0o755)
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
            "HOME": str(tmp_path / "legacy-home"),
            "COMPUTEMCP_SYSTEM": "legacy",
            "COMPUTEMCP_STORAGE_ROOT": str(tmp_path / "legacy-storage"),
            "COMPUTEMCP_CONTAINER_RUNTIME": "docker",
            "COMPUTEMCP_IMAGE": "docker://ubuntu:24.04",
            "COMPUTEMCP_CONTAINER_PORT": "2222",
            "COMPUTEMCP_SSH_USER": "ubuntu",
            "COMPUTEMCP_SSH_PUBLIC_KEY": "ssh-ed25519 AAAATEST fixture@test",
            "COMPUTEMCP_GPU_VENDORS": "",
            "PATH": str(bindir) + os.pathsep + os.environ.get("PATH", ""),
            "DOCKER_STUB_LOG": str(log),
            "DOCKER_STUB_EXISTS": "1" if exists else "0",
            "DOCKER_STUB_ENDPOINT": "127.0.0.1:2222",
        }
    )
    _hide_ssh_keygen_env(tmp_path, env)
    return env, log


def test_docker_v2_host_identity_requires_ssh_keygen(tmp_path):
    env, layout, _log, _state = _docker_build_env(tmp_path)
    _hide_ssh_keygen_env(tmp_path, env)
    hidden = subprocess.run(
        ["bash", "-c", "command -v ssh-keygen"],
        check=False,
        capture_output=True,
        text=True,
        env=env,
        timeout=30,
    )
    assert hidden.returncode != 0
    built = _run_docker_build(env, tmp_path)
    assert built.returncode != 0
    assert "ssh-keygen is required" in built.stderr
    identity_dir, _key, _pub = _identity_paths(layout)
    assert not identity_dir.exists()


def test_docker_legacy_actions_do_not_require_ssh_keygen(tmp_path):
    env, log = _legacy_docker_env(tmp_path, exists=False)
    hidden = subprocess.run(
        ["bash", "-c", "command -v ssh-keygen"],
        check=False,
        capture_output=True,
        text=True,
        env=env,
        timeout=30,
    )
    assert hidden.returncode != 0

    built = subprocess.run(
        ["bash", str(CONTAINER), "build"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert built.returncode == 0, built.stderr
    docker_log = log.read_text(encoding="utf-8")
    assert "docker build " in docker_log
    assert "docker create " in docker_log

    env["DOCKER_STUB_EXISTS"] = "1"
    stopped = subprocess.run(
        ["bash", str(CONTAINER), "stop"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert stopped.returncode == 0, stopped.stderr
    assert "docker stop " in log.read_text(encoding="utf-8")

    endpoint = subprocess.run(
        ["bash", str(CONTAINER), "endpoint"],
        capture_output=True,
        text=True,
        timeout=60,
        env=env,
        cwd=tmp_path,
    )
    assert endpoint.returncode == 0, endpoint.stderr
    assert endpoint.stdout.strip() == "ENDPOINT 127.0.0.1:2222"


def test_docker_container_build_persists_host_identity_and_wires_mount(tmp_path):
    env, layout, log, _state = _docker_build_env(tmp_path)
    built = _run_docker_build(env, tmp_path)
    assert built.returncode == 0, built.stderr

    identity_dir, key, pub = _identity_paths(layout)
    uid = os.getuid()
    for path, expected_mode in (
        (identity_dir, 0o700),
        (key, 0o600),
        (pub, 0o644),
    ):
        assert path.is_file() or path.is_dir()
        assert not path.is_symlink()
        assert (path.stat().st_mode & 0o777) == expected_mode, path
        assert path.stat().st_uid == uid, path
    assert _fingerprint(pub).startswith("SHA256:")

    create_lines = [
        line
        for line in log.read_text(encoding="utf-8").splitlines()
        if line.startswith("docker create ")
    ]
    assert len(create_lines) == 1
    argv = shlex.split(create_lines[0])
    mounts = [argv[i + 1] for i, token in enumerate(argv) if token == "--mount"]
    envs = [argv[i + 1] for i, token in enumerate(argv) if token == "--env"]
    assert (
        f"type=bind,src={identity_dir},dst=/run/computemcp-identity,readonly"
        in mounts
    )
    assert (
        "COMPUTEMCP_DOCKER_HOST_KEY=/run/computemcp-identity/ssh_host_ed25519_key"
        in envs
    )

    entrypoint = Path(env["DOCKER_STUB_CP_LOG"]).read_text(encoding="utf-8")
    assert 'HOST_KEY=/etc/ssh/ssh_host_ed25519_key' in entrypoint
    assert (
        'install -m 600 -o root -g root /dev/stdin "$HOST_KEY"'
        in entrypoint
    )
    assert "HostKey $HOST_KEY" in entrypoint


@pytest.mark.parametrize(
    ("has_mount", "has_env", "expected_recreate"),
    [
        (True, True, False),
        (False, True, True),
        (True, False, True),
        (False, False, True),
    ],
)
def test_docker_ensure_started_recreates_v2_container_missing_host_identity(
    tmp_path, has_mount, has_env, expected_recreate
):
    env, layout, _log, _state = _docker_build_env(tmp_path)
    bindir = Path(env["PATH"].split(os.pathsep)[0])
    docker = bindir / "docker"
    docker.write_text(STATEFUL_DOCKER_STUB, encoding="utf-8")
    docker.chmod(0o755)

    name = "computemcp-docker-identity-reuse"
    workdir = tmp_path / "ensure-started"
    workdir.mkdir()
    state_dir = workdir / "dockerstate"
    log = workdir / "docker.log"
    port, close = _start_banner_listener()
    try:
        existing = state_dir / f"ctr-{name}"
        existing.mkdir(parents=True)
        (existing / "owner").write_text(f"{os.getuid()}\n", encoding="utf-8")
        (existing / "system").write_text(
            env["COMPUTEMCP_SYSTEM"] + "\n", encoding="utf-8"
        )
        identity_dir = Path(layout.image_dir) / "identity"
        mounts = "/home/ubuntu=/tmp/home=true;"
        if has_mount:
            mounts += f"/run/computemcp-identity={identity_dir}=false;"
        (existing / "mounts").write_text(mounts, encoding="utf-8")
        envs = ["SSH_USER=ubuntu"]
        if has_env:
            envs.append(
                "COMPUTEMCP_DOCKER_HOST_KEY="
                "/run/computemcp-identity/ssh_host_ed25519_key"
            )
        (existing / "envs").write_text("\n".join(envs) + "\n", encoding="utf-8")
        (existing / "running").write_text("true\n", encoding="utf-8")

        run_env = dict(env)
        run_env.pop("COMPUTEMCP_WORKSPACE_DIR", None)
        run_env.pop("COMPUTEMCP_WORKSPACE_MODE", None)
        run_env.update(
            {
                "COMPUTEMCP_CONTAINER_NAME": name,
                "COMPUTEMCP_CONTAINER_PORT": str(port),
                "COMPUTEMCP_SSH_WAIT_SECONDS": "5",
                "DOCKER_STUB_LOG": str(log),
                "DOCKER_STUB_STATE": str(state_dir),
                "DOCKER_STUB_ENDPOINT_PORT": str(port),
            }
        )
        result = subprocess.run(
            ["bash", str(CONTAINER), "start"],
            capture_output=True,
            text=True,
            timeout=60,
            env=run_env,
            cwd=workdir,
        )
        assert result.returncode == 0, (result.stdout, result.stderr)
        lines = log.read_text(encoding="utf-8").splitlines()
        create_lines = [
            line for line in lines if line.startswith("docker create ")
        ]
        rm_lines = [line for line in lines if line.startswith("docker rm ")]
        if not expected_recreate:
            assert not rm_lines, lines
            assert not create_lines, lines
            return
        assert rm_lines, lines
        assert len(create_lines) == 1, lines
        argv = shlex.split(create_lines[0])
        mounts_arg = [
            argv[i + 1] for i, token in enumerate(argv) if token == "--mount"
        ]
        envs_arg = [
            argv[i + 1] for i, token in enumerate(argv) if token == "--env"
        ]
        assert (
            f"type=bind,src={identity_dir},"
            "dst=/run/computemcp-identity,readonly"
        ) in mounts_arg
        assert (
            "COMPUTEMCP_DOCKER_HOST_KEY="
            "/run/computemcp-identity/ssh_host_ed25519_key"
        ) in envs_arg
        assert (identity_dir / "ssh_host_ed25519_key").is_file()
        assert (identity_dir / "ssh_host_ed25519_key.pub").is_file()
    finally:
        close()


@pytest.mark.parametrize("runtime", ["docker", "podman"])
def test_fingerprint_reads_the_identity_as_the_host_account(tmp_path, runtime):
    """On a network file system the root of rootless Podman cannot read it."""
    env, _layout, log, _state = _docker_build_env(tmp_path, runtime)
    executable = Path(env["PATH"].split(os.pathsep)[0]) / runtime
    executable.write_text(STATEFUL_DOCKER_STUB, encoding="utf-8")
    executable.chmod(0o755)
    port, close = _start_banner_listener()
    env.update(
        COMPUTEMCP_CONTAINER_PORT=str(port),
        COMPUTEMCP_SSH_WAIT_SECONDS="5",
        DOCKER_STUB_STATE=str(tmp_path / "dockerstate"),
        DOCKER_STUB_ENDPOINT_PORT=str(port),
    )
    try:
        result = subprocess.run(
            ["bash", str(CONTAINER), "fingerprint"],
            capture_output=True, text=True, timeout=60, env=env, cwd=tmp_path,
        )
    finally:
        close()
    assert result.returncode == 0, (result.stdout, result.stderr)
    (call,) = [
        shlex.split(line)
        for line in log.read_text(encoding="utf-8").splitlines()
        if "ssh-keygen -lf" in line
    ]
    reader = env["COMPUTEMCP_SSH_USER"] if runtime == "podman" else "root"
    assert call[1:4] == ["exec", "--user", reader]
    assert call[-1] == "/run/computemcp-identity/ssh_host_ed25519_key.pub"


@pytest.mark.parametrize("root_reads", [True, False])
def test_entrypoint_stages_the_host_key_with_whichever_account_can_read_it(
    tmp_path, root_reads
):
    """A new host key would break the configured pin of the client."""
    text = CONTAINER.read_text(encoding="utf-8")
    start = text.index("with_access_to() {")
    staging = text[start:text.index("cat > /etc/ssh/sshd_config_computemcp", start)]
    key, staged = tmp_path / "identity", tmp_path / "staged"
    home = tmp_path / "home"
    (home / ".ssh").mkdir(parents=True)
    (home / ".ssh" / "authorized_keys").write_text("key\n")
    key.write_text("the pinned key\n")
    key.chmod(0o600 if root_reads else 0)
    script = f"""
set -euo pipefail
# The login account reads the key only if root does not, and the other way round.
run_as_user() {{
    [ {int(root_reads)} = 0 ] || return 1
    chmod 600 "$COMPUTEMCP_DOCKER_HOST_KEY"; "$@"; chmod 0 "$COMPUTEMCP_DOCKER_HOST_KEY"
}}
install() {{ cat > "${{@: -1}}"; }}
chown() {{ :; }}
ssh-keygen() {{ echo generated > "$HOST_KEY"; }}
{staging.replace("/etc/ssh/ssh_host_ed25519_key", str(staged)).replace("/run/sshd", str(tmp_path / "run"))}
"""
    result = subprocess.run(
        ["bash", "-c", script],
        env={
            **os.environ,
            "CONTAINER_HOME": str(home),
            "COMPUTEMCP_DOCKER_HOST_KEY": str(key),
            "AGENT_UID": "0",
            "AGENT_GID": "0",
        },
        capture_output=True, text=True, timeout=10,
    )
    assert result.returncode == 0, result.stderr
    assert staged.read_text() == "the pinned key\n"


def test_docker_container_host_identity_refuses_unsafe_modes_symlinks_and_overlap(
    tmp_path,
):
    env, layout, _log, _state = _docker_build_env(tmp_path)
    built = _run_docker_build(env, tmp_path)
    assert built.returncode == 0, built.stderr
    identity_dir, key, _pub = _identity_paths(layout)

    # Existing broad identity directory mode fails closed, not chmod-repaired.
    identity_dir.chmod(0o755)
    broad_dir = _run_docker_build(env, tmp_path)
    assert broad_dir.returncode != 0
    assert "unsafe permissions (expected 0o700)" in broad_dir.stderr
    identity_dir.chmod(0o700)

    # Wrong protected key mode fails closed.
    key.chmod(0o644)
    unsafe_key = _run_docker_build(env, tmp_path)
    assert unsafe_key.returncode != 0
    assert "unsafe permissions (expected 0o600)" in unsafe_key.stderr
    key.chmod(0o600)

    # Symlinked protected identity directory fails closed.
    real_identity = identity_dir.with_name("identity.real")
    identity_dir.rename(real_identity)
    identity_dir.symlink_to(real_identity, target_is_directory=True)
    try:
        linked_dir = _run_docker_build(env, tmp_path)
        assert linked_dir.returncode != 0
        assert "symlink" in linked_dir.stderr
    finally:
        identity_dir.unlink()
        real_identity.rename(identity_dir)

    # Symlinked host key fails closed.
    real_key = key.with_name("ssh_host_ed25519_key.real")
    key.rename(real_key)
    key.symlink_to(real_key)
    try:
        linked_key = _run_docker_build(env, tmp_path)
        assert linked_key.returncode != 0
        assert "not a regular file" in linked_key.stderr
    finally:
        key.unlink()
        real_key.rename(key)

    # A writable sandbox path overlapping the protected identity fails closed.
    writable = Path(layout.private_sandbox)
    writable.parent.mkdir(parents=True, exist_ok=True)
    writable.symlink_to(identity_dir, target_is_directory=True)
    try:
        overlap = _run_docker_build(env, tmp_path)
        assert overlap.returncode != 0
        assert "overlaps a writable layer" in overlap.stderr
    finally:
        writable.unlink()


def test_docker_container_host_identity_regenerates_missing_public_key(tmp_path):
    env, layout, _log, _state = _docker_build_env(tmp_path)
    built = _run_docker_build(env, tmp_path)
    assert built.returncode == 0, built.stderr
    _identity_dir, key, pub = _identity_paths(layout)
    original_key = key.read_bytes()
    original_fp = _fingerprint(pub)
    pub.unlink()

    regenerated = _run_docker_build(env, tmp_path)
    assert regenerated.returncode == 0, regenerated.stderr
    assert pub.is_file() and not pub.is_symlink()
    assert (pub.stat().st_mode & 0o777) == 0o644
    assert key.read_bytes() == original_key
    assert _fingerprint(pub) == original_fp


def test_docker_ensure_host_key_concurrent_processes_share_one_generation(
    tmp_path,
):
    image_dir = tmp_path / "storage" / "images" / "gen"
    writable = tmp_path / "storage" / "writable" / "sandbox"
    wrapper = _write_container_host_key_wrapper(tmp_path)
    key_log = tmp_path / "ssh-keygen.log"
    bindir = _slow_ssh_keygen_bin(tmp_path, key_log, delay=0.5)
    env = dict(os.environ)
    env.update(
        {
            "V2_ENV": "1",
            "IMAGE_DIR": str(image_dir),
            "WRITABLE_SANDBOX": str(writable),
            "PATH": str(bindir) + os.pathsep + os.environ.get("PATH", ""),
        }
    )
    procs = [
        subprocess.Popen(
            ["bash", str(wrapper)],
            env=env,
            cwd=tmp_path,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        for _ in range(2)
    ]
    results = [proc.communicate(timeout=30) for proc in procs]
    for proc, (stdout, stderr) in zip(procs, results):
        assert proc.returncode == 0, (stdout, stderr)
    calls = key_log.read_text(encoding="utf-8").splitlines()
    assert len([call for call in calls if " -t " in f" {call} "]) == 1, calls
    identity_dir = image_dir / "identity"
    key = identity_dir / "ssh_host_ed25519_key"
    pub = key.with_name(key.name + ".pub")
    assert (identity_dir.stat().st_mode & 0o777) == 0o700
    assert key.is_file() and pub.is_file()
    assert _fingerprint(pub).startswith("SHA256:")


def test_prebuild_docker_host_key_fingerprint_regeneration_and_security(
    tmp_path, monkeypatch
):
    module = _load_prebuild_module()
    image_dir = tmp_path / "storage" / "images" / "gen"
    writable = tmp_path / "storage" / "writable" / "sandbox"
    fp = module._ensure_docker_host_key(image_dir, writable)
    identity_dir = image_dir / "identity"
    key = identity_dir / "ssh_host_ed25519_key"
    pub = key.with_name(key.name + ".pub")
    assert fp == _fingerprint(pub)
    assert fp.startswith("SHA256:")
    uid = os.getuid()
    for path, expected_mode in (
        (image_dir, 0o700),
        (identity_dir, 0o700),
        (key, 0o600),
        (pub, 0o644),
    ):
        assert (path.stat().st_mode & 0o777) == expected_mode, path
        assert path.stat().st_uid == uid, path
    original_key = key.read_bytes()
    assert module._ensure_docker_host_key(image_dir, writable) == fp
    assert key.read_bytes() == original_key

    pub.unlink()
    assert module._ensure_docker_host_key(image_dir, writable) == fp
    assert key.read_bytes() == original_key
    assert (pub.stat().st_mode & 0o777) == 0o644

    # Wrong key permissions and wrong identity-directory permissions fail closed.
    key.chmod(0o644)
    with pytest.raises(SystemExit, match="unexpected permissions"):
        module._ensure_docker_host_key(image_dir, writable)
    key.chmod(0o600)
    identity_dir.chmod(0o755)
    with pytest.raises(SystemExit, match="unsafe permissions"):
        module._ensure_docker_host_key(image_dir, writable)
    identity_dir.chmod(0o700)

    # Symlinked identity directory and symlinked parent path are refused.
    real_identity = identity_dir.with_name("identity.real")
    identity_dir.rename(real_identity)
    identity_dir.symlink_to(real_identity, target_is_directory=True)
    try:
        with pytest.raises(SystemExit, match="symlink"):
            module._ensure_docker_host_key(image_dir, writable)
    finally:
        identity_dir.unlink()
        real_identity.rename(identity_dir)

    real_parent = tmp_path / "real-parent"
    real_parent.mkdir()
    link_parent = tmp_path / "link-parent"
    link_parent.symlink_to(real_parent, target_is_directory=True)
    with pytest.raises(SystemExit, match="refusing symlink"):
        module._ensure_docker_host_key(link_parent / "images" / "gen", None)

    # Writable overlap in either direction fails closed.
    with pytest.raises(SystemExit, match="overlaps a writable layer"):
        module._ensure_docker_host_key(image_dir, identity_dir / "nested")
    with pytest.raises(SystemExit, match="overlaps a writable layer"):
        module._ensure_docker_host_key(image_dir, image_dir)

    # Owner mismatch fails closed (simulated without needing another UID).
    with monkeypatch.context() as context:
        context.setattr(module.os, "getuid", lambda: uid + 1)
        with pytest.raises(SystemExit, match="not owned"):
            module._ensure_docker_host_key(image_dir, writable)


def test_prebuild_docker_host_key_concurrent_processes_share_one_generation(
    tmp_path,
):
    image_dir = tmp_path / "storage" / "images" / "gen"
    writable = tmp_path / "storage" / "writable" / "sandbox"
    key_log = tmp_path / "ssh-keygen.log"
    bindir = _slow_ssh_keygen_bin(tmp_path, key_log, delay=0.5)
    env = dict(os.environ)
    env.update(
        {
            "PYTHONPATH": str(
                Path(__file__).resolve().parent.parent / "src"
            ),
            "PATH": str(bindir) + os.pathsep + os.environ.get("PATH", ""),
        }
    )
    code = (
        "import importlib.util, sys\n"
        "from pathlib import Path\n"
        f"spec = importlib.util.spec_from_file_location('prebuild', {str(PREBUILD)!r})\n"
        "mod = importlib.util.module_from_spec(spec)\n"
        "spec.loader.exec_module(mod)\n"
        f"print(mod._ensure_docker_host_key(Path({str(image_dir)!r}), "
        f"Path({str(writable)!r})))\n"
    )
    procs = [
        subprocess.Popen(
            [sys.executable, "-c", code],
            env=env,
            cwd=tmp_path,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        for _ in range(2)
    ]
    results = [proc.communicate(timeout=30) for proc in procs]
    fps = []
    for proc, (stdout, stderr) in zip(procs, results):
        assert proc.returncode == 0, (stdout, stderr)
        fps.append(stdout.strip())
    assert fps[0] == fps[1] and fps[0].startswith("SHA256:")
    calls = key_log.read_text(encoding="utf-8").splitlines()
    assert len([call for call in calls if " -t " in f" {call} "]) == 1, calls
