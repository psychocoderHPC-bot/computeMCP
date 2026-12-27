# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
# SPDX-License-Identifier: ISC
"""Runtime safety regressions use stub CLIs, never an installed runtime."""

import fcntl
import shlex
import subprocess

import pytest
from test_provision_shell import (
    CONTAINER,
    PROVISION,
    _base_env,
    _cleanup,
    _free_port,
    _published_port,
    stubs as stubs,
)

TARGET = "runtime-test"
CONTAINER_NAME = f"computemcp-{TARGET}"


@pytest.fixture(params=("docker", "podman"))
def runtime_env(request, tmp_path, stubs):
    """Record the actual executable used; never invoke an installed runtime."""
    runtime = request.param
    env = _base_env(TARGET, tmp_path / "storage", _free_port())
    env.update(
        COMPUTEMCP_CONTAINER_RUNTIME=runtime,
        DOCKER_STUB_LOG=str(tmp_path / "runtime.log"),
        DOCKER_STUB_STATE=str(tmp_path / "runtime-state"),
        DOCKER_STUB_DOCKERFILE_LOG=str(tmp_path / "Dockerfile"),
        DOCKER_STUB_PUBLISHED_PORT=str(
            _published_port(int(env["COMPUTEMCP_CONTAINER_PORT"]))
        ),
        PATH=stubs.direct.shell_path,
    )
    try:
        yield env
    finally:
        _cleanup()


def _run(script, action, env):
    """Run the shipped helper against the stub environment."""
    result = subprocess.run(
        ["bash", str(script), action],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    return result.stdout


def _trace(tmp_path):
    return (tmp_path / "runtime.log").read_text().splitlines()


def _call(tmp_path, verb):
    """The arguments of the only runtime call of this kind."""
    (line,) = [line for line in _trace(tmp_path) if line.split()[1] == verb]
    return shlex.split(line)


def _value(args, option):
    return args[args.index(option) + 1]


def _fails(script, action, env):
    result = subprocess.run(
        ["bash", str(script), action],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode != 0, result.stdout
    return result.stderr


def test_provision_releases_lock_with_container_running(runtime_env, tmp_path):
    """A persistent runtime monitor must not keep the provisioner's lock alive."""
    _run(PROVISION, "submit", runtime_env)
    lock_path = tmp_path / "storage" / TARGET / "state" / "provision.lock"
    with lock_path.open("r+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)


def test_runtime_preserves_parent_locks_without_inheriting_them(runtime_env, tmp_path):
    """Only the caller owns the job (8) and provisioning (9) lock lifetimes."""
    _run(CONTAINER, "build", runtime_env)
    job_lock = tmp_path / "job-run.lock"
    provision_lock = tmp_path / "provision.lock"
    result = subprocess.run(
        [
            "bash",
            "-euc",
            """
            exec 8>"$1" 9>"$2"
            flock -n 8
            flock -n 9
            bash "$3" start
            if flock -n "$1" true; then echo 'parent job lock lost' >&2; exit 1; fi
            if flock -n "$2" true; then echo 'parent provision lock lost' >&2; exit 1; fi
            """,
            "lock-owner",
            str(job_lock),
            str(provision_lock),
            str(CONTAINER),
        ],
        env=runtime_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    for path in (job_lock, provision_lock):
        with path.open("r+") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)


def test_busy_provisioner_fails_without_starting_runtime(runtime_env, tmp_path):
    """Contention is reported promptly, independently of allocation wait time."""
    state = tmp_path / "storage" / TARGET / "state"
    state.mkdir(parents=True)
    lock_path = state / "provision.lock"
    with lock_path.open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        result = subprocess.run(
            ["bash", str(PROVISION), "submit"],
            env=runtime_env,
            capture_output=True,
            text=True,
            timeout=20,
        )
    assert result.returncode == 75
    assert f"Target {TARGET} busy" in result.stderr
    assert str(lock_path) in result.stderr
    assert "within 10s" in result.stderr
    assert not (tmp_path / "runtime.log").exists()


def test_runtime_stop_failure_reaches_provisioner(runtime_env, tmp_path, stubs):
    """Refresh can only fail closed if the bundle reports runtime failures."""
    _run(PROVISION, "submit", runtime_env)
    runtime = stubs.direct.bin / runtime_env["COMPUTEMCP_CONTAINER_RUNTIME"]
    source = runtime.read_text()
    assert "    stop)\n" in source
    runtime.write_text(
        source.replace(
            "    stop)\n",
            '    stop)\n        echo "runtime stop failed" >&2; exit 23\n',
        )
    )
    result = subprocess.run(
        ["bash", str(PROVISION), "stop"],
        env=runtime_env,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert result.returncode == 23
    assert "runtime stop failed" in result.stderr


def test_creation_limits(runtime_env, tmp_path):
    runtime_env.update(
        COMPUTEMCP_CONTAINER_CPUS="0",
        COMPUTEMCP_CONTAINER_MEMORY_MIB="1024",
        COMPUTEMCP_CONTAINER_MEMORY_SWAP_MIB="1024",
        COMPUTEMCP_CONTAINER_SHM_SIZE_MIB="512",
    )
    _run(CONTAINER, "build", runtime_env)
    create = _call(tmp_path, "create")
    assert "--cpus" not in create
    assert _value(create, "--memory") == "1024m"
    assert _value(create, "--memory-swap") == "1024m"
    assert _value(create, "--shm-size") == "512m"


@pytest.mark.parametrize(
    "existing, swap, expected",
    [
        # NanoCpus, Memory and MemorySwap of the existing container.
        ("2000000000 1073741824 2147483648", "1024", "--memory 1024m --memory-swap 1024m"),
        ("2000000000 1073741824 1073741824", "1024", None),
        ("2000000000 536870912 1073741824", None, "--memory 1024m --memory-swap 2048m"),
        ("1000000000 1073741824 2147483648", None, "--cpus 2"),
    ],
    ids=["swap-only", "unchanged", "memory-only", "cpus-only"],
)
def test_restart_updates_the_limits(runtime_env, tmp_path, existing, swap, expected):
    """A refresh changes the limits of the container without recreating it."""
    runtime = runtime_env["COMPUTEMCP_CONTAINER_RUNTIME"]
    _run(PROVISION, "submit", runtime_env)
    _run(PROVISION, "stop", runtime_env)
    (tmp_path / "runtime.log").write_text("")
    runtime_env.update(
        COMPUTEMCP_CONTAINER_CPUS="2",
        COMPUTEMCP_CONTAINER_MEMORY_MIB="1024",
        DOCKER_STUB_LIMITS=existing,
    )
    if swap is not None:
        runtime_env["COMPUTEMCP_CONTAINER_MEMORY_SWAP_MIB"] = swap
    _run(PROVISION, "submit", runtime_env)
    trace = _trace(tmp_path)
    assert not [line for line in trace if line.startswith(f"{runtime} create ")]
    assert trace.count(f"{runtime} start {CONTAINER_NAME}") == 1
    updates = [line for line in trace if line.startswith(f"{runtime} update ")]
    if expected is None:
        assert not updates
    else:
        assert updates == [f"{runtime} update {expected} {CONTAINER_NAME}"]


@pytest.mark.parametrize("swap", [None, "1024"])
def test_refused_limit_update(runtime_env, tmp_path, swap):
    """The container starts with its old limits, but not with too much swap."""
    runtime = runtime_env["COMPUTEMCP_CONTAINER_RUNTIME"]
    _run(PROVISION, "submit", runtime_env)
    _run(PROVISION, "stop", runtime_env)
    runtime_env.update(
        COMPUTEMCP_CONTAINER_MEMORY_MIB="1024",
        DOCKER_STUB_LIMITS="0 2147483648 4294967296",
        DOCKER_STUB_UPDATE_EXIT="1",
    )
    if swap is None:
        _run(PROVISION, "submit", runtime_env)
    else:
        runtime_env["COMPUTEMCP_CONTAINER_MEMORY_SWAP_MIB"] = swap
        assert "Could not change the limits" in _fails(PROVISION, "submit", runtime_env)
    starts = _trace(tmp_path).count(f"{runtime} start {CONTAINER_NAME}")
    assert starts == (2 if swap is None else 1)
