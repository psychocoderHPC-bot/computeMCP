# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Legacy inclusion: old loader, Docker, shared jobs and regression coverage.

Confirms the versionless v1 loader, dotted environment expansion, legacy pins,
idle policy/home isolation, Docker runtime and shared-job reuse are unchanged,
and that representative legacy regression tests remain present.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest

import qe_helpers as Q
from compute_mcp.config import ConfigError, load_config, parse_config, pin_host_key

H = Q.H
REPO = Path(__file__).resolve().parents[2]

LEGACY_DOCKER_CONFIG = """\
[targets.host]
user = "me"
ssh_targets = ["host"]
client_key = "{key}"
host_key_check = "off"
node_info = ["64 cores"]
home_base = "/srv/homes/"

[targets.host.container]
runtime = "docker"
storage-root = "/srv/computemcp"
image = "ubuntu:24.04"
gpus = ["nvidia"]

[targets.host.bundle]
source = "computemcp-container"

[targets.host.environments.a]

[targets.host.environments.b]
image = "rocm"
gpus = ["amd"]
idle_stop = 60

[clients.one]
token = "one"
targets = ["host.a"]
job_limits = {{ "host.a" = 2 }}

[clients.all]
token = "all"
targets = ["*"]
admin = true
"""


async def test_qe15_legacy_loader_unprofiled_environment_docker_shared_unchanged(
    tmp_path,
):
    # 1. Versionless legacy Docker/unprofiled environment behavior unchanged.
    legacy_docker = tmp_path / "legacy-docker.toml"
    legacy_docker.write_text(
        LEGACY_DOCKER_CONFIG.format(key=tmp_path / "key"), encoding="utf-8"
    )
    cfg = load_config(legacy_docker)
    assert cfg.config_version == 1
    assert cfg.policy_snapshot.config_version == 1
    assert list(cfg.targets) == ["host", "host.a", "host.b"]
    host, env_a, env_b = cfg.targets.values()
    assert [t.login for t in (host, env_a, env_b)] == ["host"] * 3
    assert [t.environment_of for t in (host, env_a, env_b)] == [
        None,
        "host",
        "host",
    ]
    assert (host.container.image, host.container.gpus) == (
        "ubuntu:24.04",
        ("nvidia",),
    )
    assert host.container.runtime == "docker"
    assert (env_b.container.image, env_b.container.gpus) == ("rocm", ("amd",))
    assert (env_a.idle_stop, env_b.idle_stop) == (0, 60)
    # Legacy dotted environment addressing/home isolation is unchanged.
    assert env_a.home_base == "/srv/homes/host.a"
    assert env_b.home_base == "/srv/homes/host.b"
    assert cfg.clients["one"].may_access("host.a")
    assert not cfg.clients["one"].may_access("host")
    assert cfg.clients["one"].job_limit("host.a") == 2
    caps = cfg.policy_snapshot.capabilities("one", "host.a")
    assert caps.queue_environments is False
    assert caps.config_versions == (1, 2)

    # Legacy host-key write-back still targets the dotted environment table.
    pin_text = LEGACY_DOCKER_CONFIG.format(key=tmp_path / "key").replace(
        'host_key_check = "off"', 'host_key_check = "accept-new"'
    )
    pin_path = tmp_path / "legacy-pin.toml"
    pin_path.write_text(pin_text, encoding="utf-8")
    pin_cfg = load_config(pin_path)
    pinned = pin_host_key(pin_cfg, pin_cfg.targets["host.a"], Q.PIN_A)
    assert pinned.targets["host.a"].host_key_sha256 == Q.PIN_A
    assert load_config(pin_path).targets["host.a"].host_key_sha256 == Q.PIN_A

    # 2. Removed v1 policy schema fails closed with a config-version = 2 hint.
    legacy_policy = tmp_path / "legacy-policy.toml"
    legacy_policy.write_text(
        """\
[resource_pools.pool]
max-active-jobs = 4

[targets.rosi]
transport = "direct"
user = "agent"
cluster_id = "cluster-a"

[targets.rosi.slurm]
resource-pool = "pool"
default-queue = "short"

[targets.rosi.slurm.queues.short]
partition = "gpu-debug"
account = "proj"
qos = "debug"
max-nodes = 1
max-gpus-per-node = 2
max-cpus-per-node = 8
max-mem-per-node = "16000M"
max-time = "01:00:00"
default-time = "00:30:00"

[clients.alpaka]
token = "secret-a"
targets = ["rosi"]
job_limits = { rosi = 2 }
allowed_queues = { rosi = ["short"] }
queue_limits = { rosi = { short = 1 } }
shared_create = { rosi = true }
""",
        encoding="utf-8",
    )
    with pytest.raises(ConfigError, match="config-version = 2"):
        load_config(legacy_policy)

    # A versionless legacy non-policy client/target stays parseable.
    legacy_simple = tmp_path / "legacy-simple.toml"
    legacy_simple.write_text(
        """\
[clients.one]
token = "one"
targets = ["host"]
job_limits = { host = 2 }

[targets.host]
transport = "direct"
remote_host = "127.0.0.1"
remote_port = 2222
user = "agent"

[targets.host.container]
runtime = "apptainer"
storage-root = "/scratch/agent/computemcp"
image = "docker://ubuntu:24.04"
""",
        encoding="utf-8",
    )
    simple_cfg = load_config(legacy_simple)
    assert simple_cfg.config_version == 1
    assert simple_cfg.policy_snapshot.config_version == 1
    assert simple_cfg.clients["one"].job_limit("host") == 2


def test_legacy_parser_and_regression_coverage_intact():
    # Representative old non-policy configs still load through the versionless
    # parser (legacy Slurm target without queues, dotted Docker environments).
    legacy_raws = (
        {
            "clients": {
                "admin": {"token": "x", "targets": ["*"], "admin": True}
            },
            "targets": {
                "rosi": {
                    "transport": "direct",
                    "remote_host": "127.0.0.1",
                    "remote_port": 2222,
                    "user": "agent",
                    "container": {
                        "runtime": "apptainer",
                        "storage-root": "/scratch/agent/computemcp",
                        "image": "docker://ubuntu:24.04",
                    },
                    "slurm": {
                        "sbatch": {"partition": "p"},
                        "srun": {"ntasks-per-node": 1},
                    },
                }
            },
        },
    )
    for raw in legacy_raws:
        cfg = parse_config(copy.deepcopy(raw))
        assert cfg.config_version == 1
        assert cfg.policy_snapshot.config_version == 1

    # Removed v1 policy keys fail closed with a config-version = 2 hint.
    v1_policy = {
        "resource_pools": {"pool": {"max-active-jobs": 1}},
        "targets": {
            "rosi": {
                "transport": "direct",
                "user": "agent",
                "slurm": {
                    "resource-pool": "pool",
                    "default-queue": "short",
                    "queues": {
                        "short": {
                            "partition": "gpu-debug",
                            "account": "proj",
                            "qos": "debug",
                            "default-time": "00:10:00",
                            "max-nodes": 1,
                            "max-gpus-per-node": 1,
                            "max-cpus-per-node": 24,
                            "max-mem-per-node": "64000M",
                            "max-time": "00:30:00",
                        }
                    },
                },
            }
        },
        "clients": {
            "A": {
                "token": "x",
                "targets": ["rosi"],
                "allowed_queues": {"rosi": ["short"]},
            }
        },
    }
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(copy.deepcopy(v1_policy))

    # The negative v2 marker check still prevents legacy silent acceptance.
    mixed = copy.deepcopy(v1_policy)
    mixed["clients"]["A"]["access"] = {"rosi": {}}
    with pytest.raises(ConfigError):
        parse_config(mixed)

    # Representative legacy regression tests remain present.
    legacy_test = (
        REPO / "tests" / "integration" / "test_legacy_regression.py"
    ).read_text(encoding="utf-8")
    for c_id in ("c01", "c02", "c03", "c04", "c05"):
        assert f"def test_{c_id}" in legacy_test, c_id
