# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
# SPDX-License-Identifier: ISC
"""Podman configuration and shared lifecycle, using stub CLIs only."""

import os
import tomllib

import pytest
from compute_mcp.config import ConfigError, parse_config
from compute_mcp.gateway import _container_env_fields
from compute_mcp.setup import collect_target, render_target_block
from test_config import _canonical_v2_raw, base_raw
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


def test_slurm_target_refuses_podman():
    raw = _canonical_v2_raw()
    raw["targets"]["site"]["container"]["runtime"] = "podman"
    with pytest.raises(ConfigError, match="runtime = 'podman' is not supported on a Slurm"):
        parse_config(raw)


def test_podman_wizard_round_trip(tmp_path):
    """The wizard names a registry and does not ask for a Slurm scheduler."""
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
def test_podman_refuses_queue_features(runtime_env, tmp_path, extra):
    """No mount or job runs without the rootless ID mapping and labels."""
    runtime_env.update(extra)
    assert "Podman serves non-Slurm hosts only" in _fails(
        CONTAINER, "start", runtime_env
    )
    assert not (tmp_path / "runtime.log").exists()


@podman_only
def test_podman_is_refused_on_a_slurm_host(runtime_env, tmp_path, stubs):
    runtime_env["PATH"] = stubs.slurm.shell_path
    assert "Podman serves non-Slurm hosts only" in _fails(
        PROVISION, "submit", runtime_env
    )
    assert not (tmp_path / "runtime.log").exists()


def test_foreign_container_is_not_touched(runtime_env, tmp_path):
    _run(PROVISION, "submit", runtime_env)
    owner = tmp_path / "runtime-state" / f"ctr-{CONTAINER_NAME}" / "owner"
    owner.write_text(str(os.getuid() + 1))
    assert "expected owner/system labels" in _fails(CONTAINER, "stop", runtime_env)
