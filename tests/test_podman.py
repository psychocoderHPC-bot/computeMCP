# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
# SPDX-License-Identifier: ISC
"""Podman configuration and shared lifecycle, using stub CLIs only."""

import os
import shlex
import subprocess
import tomllib
from pathlib import Path

import pytest
from compute_mcp.config import ConfigError, parse_config
from compute_mcp.gateway import _container_env_fields
from compute_mcp.setup import collect_target, render_target_block
from test_config import _canonical_v2_raw, base_raw
from test_environment_deployment import (
    _env_for,
    _load,
    _make_tools,
    _plan,
    _write_manifest_for_settings,
    _write_tool,
)
from test_provision_shell import (
    CONTAINER,
    PROVISION,
    stubs as stubs,
)
from test_runtime_safety import (
    CONTAINER_NAME,
    TARGET,
    _call,
    _fails,
    _run,
    _trace,
    _value,
    runtime_env as runtime_env,
)
from test_setup import _wizard

LOOPBACK = "127.0.0.1"
NVIDIA_DEVICE = "nvidia.com/gpu=all"
PODMAN_IMAGE = "docker.io/library/ubuntu:24.04"

podman_only = pytest.mark.parametrize("runtime_env", ["podman"], indirect=True)


def _container(**container):
    return parse_config(base_raw(container=container)).targets["hal"].container


def test_settings_reach_the_provisioner():
    raw = base_raw(
        client_key="key",
        bundle={"source": "computemcp-container"},
        container={
            "runtime": "podman",
            "storage-root": "/srv/computemcp",
            "memory": "4G",
            "memory-swap": "4G",
            "oom-score-adj": 0,
        },
        environments={"build": {"memory-swap": "6G", "oom-score-adj": 500}},
    )
    targets = parse_config(raw).targets
    keys = ("CONTAINER_MEMORY_SWAP_MIB", "CONTAINER_OOM_SCORE_ADJ")
    for name, expected in (("hal", ["4096", "0"]), ("hal.build", ["6144", "500"])):
        fields = _container_env_fields(targets[name])
        assert fields["COMPUTEMCP_CONTAINER_RUNTIME"] == "podman"
        assert [fields[f"COMPUTEMCP_{key}"] for key in keys] == expected


@pytest.mark.parametrize("runtime", ["docker", "podman"])
def test_new_settings_are_omitted_by_default(runtime):
    target = parse_config(base_raw(container={"runtime": runtime})).targets["hal"]
    fields = _container_env_fields(target)
    assert not [key for key in fields if "SWAP" in key or "OOM" in key]


@pytest.mark.parametrize(
    "runtime, score",
    [
        ("podman", -1),
        ("podman", 1001),
        ("podman", True),
        ("podman", "500"),
        ("docker", 500),
        ("apptainer", 500),
    ],
)
def test_invalid_oom_score(runtime, score):
    with pytest.raises(ConfigError, match="oom-score-adj"):
        _container(**{"runtime": runtime, "oom-score-adj": score})


@pytest.mark.parametrize("vendor", ["amd", "intel"])
def test_podman_refuses_gpus_without_cdi(vendor):
    with pytest.raises(ConfigError, match="supports only 'nvidia'"):
        _container(runtime="podman", gpus=[vendor])


def test_slurm_target_takes_podman_without_an_oom_score():
    raw = _canonical_v2_raw()
    site = raw["targets"]["site"]
    del site["queues"]["q1"]["environments"]["dev"]["root_mode"]  # Apptainer only
    container = site["container"]
    container["runtime"] = "podman"
    assert parse_config(raw).targets["site"].container.runtime == "podman"
    container["oom-score-adj"] = 500
    with pytest.raises(ConfigError, match="oom-score-adj is not supported on a Slurm"):
        parse_config(raw)


def test_podman_wizard_round_trip(tmp_path):
    """The wizard names a registry and asks again for unsupported GPUs."""
    answers = collect_target(
        _wizard(
            [
                TARGET, "tunnel", TARGET, "agent", str(tmp_path / "key"), "", "n",
                "y",  # auto-connect on gateway start
                "client",
                "y", "podman", "/srv/computemcp", "",
                "amd", "nvidia",  # amd is refused and asked again
                "y",  # build and start this container? yes
                "",  # pre-provision environment (none)
                "n",  # behind a Slurm scheduler? no
            ]
        ),
        set(),
    )
    container = tomllib.loads(render_target_block(answers))["targets"][TARGET]["container"]
    assert container["runtime"] == "podman"
    assert container["image"] == PODMAN_IMAGE
    assert container["gpus"] == ["nvidia"]


@pytest.mark.parametrize("gpu", [False, True])
def test_runtime_lifecycle(runtime_env, tmp_path, gpu):
    """Build once, reuse, find the recorded runtime, stop and restart."""
    env = runtime_env
    runtime = env["COMPUTEMCP_CONTAINER_RUNTIME"]
    env["COMPUTEMCP_GPU_VENDORS"] = "nvidia" if gpu else ""
    endpoint = f"{LOOPBACK}:{env['DOCKER_STUB_PUBLISHED_PORT']}"
    state = tmp_path / "storage" / TARGET / "state"
    for _ in range(2):
        assert f"ENDPOINT {endpoint}" in _run(PROVISION, "submit", env)
    assert (state / "container.runtime").read_text().strip() == runtime

    trace = _trace(tmp_path)
    assert all(line.startswith(f"{runtime} ") for line in trace)
    assert sum(line.startswith(f"{runtime} build ") for line in trace) == 1
    assert sum(line.startswith(f"{runtime} start ") for line in trace) == 1
    create = _call(tmp_path, "create")
    assert (
        _value(create, "--publish") == f"{LOOPBACK}::{env['COMPUTEMCP_CONTAINER_PORT']}"
    )
    assert not {"--oom-score-adj", "--shm-size", "--memory-swap"} & set(create)
    assert f"AGENT_UID={os.getuid()}" in create
    assert f"AGENT_GID={os.getgid()}" in create
    podman = runtime == "podman"
    assert _value(create, "--restart") == ("on-failure:3" if podman else "unless-stopped")
    assert ("relabel=private" in _value(create, "--mount")) == podman
    assert (NVIDIA_DEVICE in create) == (podman and gpu)
    assert ("label=disable" in create) == (podman and gpu)
    assert ("--gpus" in create) == (not podman and gpu)
    if podman:
        assert _value(create, "--userns") == "keep-id"
        assert _value(create, "--user") == "root"
        assert _value(create, "--passwd-entry") == "#"
    else:
        assert "--userns" not in create and "--user" not in create

    # Without the gateway's environment the recorded runtime decides, although
    # both executables are installed.
    restored = {
        key: value for key, value in env.items() if not key.startswith("COMPUTEMCP_")
    }
    restored.update(
        COMPUTEMCP_STATE_DIR=str(state), COMPUTEMCP_CONTAINER_NAME=CONTAINER_NAME
    )
    assert endpoint in _run(PROVISION, "status", restored)
    _run(CONTAINER, "update", env)
    _run(PROVISION, "stop", restored)
    assert f"ENDPOINT {endpoint}" in _run(PROVISION, "submit", env)
    trace = _trace(tmp_path)
    assert all(line.startswith(f"{runtime} ") for line in trace)
    assert trace.count(f"{runtime} start {CONTAINER_NAME}") == 2
    assert trace.count(f"{runtime} stop {CONTAINER_NAME}") == 1


@podman_only
def test_oom_score_at_creation(runtime_env, tmp_path):
    runtime_env["COMPUTEMCP_CONTAINER_OOM_SCORE_ADJ"] = "0"
    _run(CONTAINER, "build", runtime_env)
    assert _value(_call(tmp_path, "create"), "--oom-score-adj") == "0"


@podman_only
@pytest.mark.parametrize(
    "extra",
    [
        {"COMPUTEMCP_WORKSPACE_DIR": "/srv/workspace"},
        {"COMPUTEMCP_DATA_PLAN_FILE": "/srv/plan"},
        {"COMPUTEMCP_RUN_MODE": "headless"},
    ],
    ids=["workspace", "data", "headless"],
)
def test_queue_features_need_a_queue_environment(runtime_env, tmp_path, extra):
    """No mount or job runs without the SELinux setting of a job."""
    runtime_env.update(extra)
    assert "only in a Slurm queue environment" in _fails(
        CONTAINER, "start", runtime_env
    )
    assert not (tmp_path / "runtime.log").exists()


@podman_only
def test_slurm_host_needs_a_queue_environment(runtime_env, tmp_path, stubs):
    runtime_env["PATH"] = stubs.slurm.shell_path
    assert "needs a Slurm target with a queue environment" in _fails(
        PROVISION, "submit", runtime_env
    )
    assert not (tmp_path / "runtime.log").exists()


@pytest.mark.parametrize("action, verb", [("build", "create"), ("run", "run")])
def test_slurm_job_limits_the_container(tmp_path, action, verb):
    """The container stays in the cgroup of the job, also in a headless job."""
    _path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, settings, state = _env_for(target, plan, tmp_path, tools)
    env["COMPUTEMCP_CONTAINER_RUNTIME"] = "podman"
    layout, _payload = _write_manifest_for_settings(
        tmp_path,
        target,
        plan,
        settings | {"COMPUTEMCP_CONTAINER_RUNTIME": "podman"},
        client="alpaka",
        kind="private",
    )
    env["COMPUTEMCP_HOST_HOME"] = layout.private_home
    env["COMPUTEMCP_HOME_BASE"] = layout.home_base
    log = tmp_path / "podman.log"
    _write_tool(
        tools["bindir"] / "podman",
        "#!/usr/bin/env bash\n"
        f"printf '%q ' \"$@\" >> {log}; echo >> {log}\n"
        '[ "$1 $2" != "container inspect" ]\n',
    )
    state.mkdir(parents=True, mode=0o700)
    (state / "run.argv").write_bytes(b"/bin/true\0")
    (state / "run.env").write_bytes(b"")
    (state / "run.cwd").write_text(f"/home/{env['COMPUTEMCP_SSH_USER']}\n")
    result = subprocess.run(
        ["bash", str(CONTAINER), action],
        env=env,
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    calls = [shlex.split(line) for line in log.read_text().splitlines()]
    (args,) = [call for call in calls if call[0] == verb]
    assert _value(args, "--cgroups") == "disabled"
    assert not {"--cpus", "--memory", "--gpus"} & set(args)
    assert _value(args, "--userns") == "keep-id"
    assert "label=disable" in args
    assert not [arg for arg in args if "relabel" in arg]
    if action == "run":
        # A network file system keeps the container's root out of the home.
        assert _value(args, "--workdir") == "/"


def test_podman_headless_preserves_space_and_non_ascii_env(tmp_path):
    _path, config, target = _load(tmp_path)
    plan = _plan(config, queue="q1")
    tools = _make_tools(tmp_path)
    env, settings, state = _env_for(target, plan, tmp_path, tools)
    env["COMPUTEMCP_CONTAINER_RUNTIME"] = "podman"
    layout, _payload = _write_manifest_for_settings(
        tmp_path,
        target,
        plan,
        settings | {"COMPUTEMCP_CONTAINER_RUNTIME": "podman"},
        client="alpaka",
        kind="private",
    )
    env["COMPUTEMCP_HOST_HOME"] = layout.private_home
    env["COMPUTEMCP_HOME_BASE"] = layout.home_base
    env["COMPUTEMCP_RUN_MODE"] = "headless"
    log = tmp_path / "podman.log"
    _write_tool(
        tools["bindir"] / "podman",
        "#!/usr/bin/env bash\n"
        f"printf '%q ' \"$@\" >> {log}; echo >> {log}\n"
        '[ "$1 $2" != "container inspect" ]\n',
    )
    state.mkdir(parents=True, mode=0o700)
    path_value = "/opt/module bin/bin:/opt/üñïçødé/bin:/usr/bin"
    ld_value = "/opt/module lib/lib:/opt/ñöñ-äscii/lib"
    custom = "hello wörld with spaces"
    (state / "run.argv").write_bytes(b"/bin/echo\x00command arg \xc3\xbc\x00")
    (state / "run.env").write_bytes(
        f"PATH={path_value}\0LD_LIBRARY_PATH={ld_value}\0"
        f"CUSTOM={custom}\0".encode("utf-8")
    )
    (state / "run.cwd").write_text(f"/home/{env['COMPUTEMCP_SSH_USER']}\n")
    result = subprocess.run(
        ["bash", str(CONTAINER), "run"],
        env=env,
        cwd=tmp_path,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
    calls = [shlex.split(line) for line in log.read_text().splitlines()]
    (args,) = [call for call in calls if call and call[0] == "run"]
    assert args[-2:] == ["/bin/echo", "command arg ü"]
    env_mount = next(
        arg
        for arg in args
        if arg.startswith("type=bind,src=")
        and "dst=/run/computemcp-run.env," in arg
    )
    source = env_mount.split(",src=", 1)[1].split(",dst=", 1)[0]
    entries = Path(source).read_bytes().split(b"\0")
    decoded = [entry.decode("utf-8") for entry in entries if entry]
    assert f"PATH={path_value}" in decoded, decoded
    assert f"LD_LIBRARY_PATH={ld_value}" in decoded, decoded
    assert f"CUSTOM={custom}" in decoded, decoded


def test_foreign_container_is_not_touched(runtime_env, tmp_path):
    _run(PROVISION, "submit", runtime_env)
    owner = tmp_path / "runtime-state" / f"ctr-{CONTAINER_NAME}" / "owner"
    owner.write_text(str(os.getuid() + 1))
    assert "expected owner/system labels" in _fails(CONTAINER, "stop", runtime_env)
