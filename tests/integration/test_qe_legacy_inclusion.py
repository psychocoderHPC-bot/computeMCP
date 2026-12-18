# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""QE15/QE23 legacy inclusion: old loader, Docker, shared jobs and matrix.

Confirms the versionless v1 loader, dotted environment expansion, legacy pins,
idle policy/home isolation, Docker runtime and shared-job reuse are unchanged,
and that the acceptance matrix retains the phase-1 IDs alongside QE01-QE23.
"""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest

import qe_helpers as Q
from compute_mcp.config import load_config, parse_config, pin_host_key
from compute_mcp.slurm_policy import effective_target_max_jobs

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

    # 2. Legacy v1 managed shared jobs, pins, home isolation and idle policy are
    # unchanged: shared creation/reuse uses the legacy pinned plan and does not
    # emit v2 environment identity settings.
    legacy_dir = tmp_path / "legacy-managed"
    legacy_dir.mkdir()
    legacy_raw = H.managed_raw(legacy_dir / "storage")
    legacy_raw["targets"]["rosi"]["idle_stop"] = 45
    config_path = legacy_dir / "config.toml"
    managed = await H.open_managed(
        legacy_dir,
        raw=legacy_raw,
        config_path=config_path,
    )
    try:
        parsed_legacy = load_config(config_path)
        assert parsed_legacy.config_version == 1
        assert parsed_legacy.targets["rosi"].idle_stop == 45
        assert parsed_legacy.targets["rosi"].container.host_home == str(
            legacy_dir / "storage" / "home"
        )
        async with H.running_client(managed.gw) as client:
            shared_preview = await client.post(
                "/v1/targets/rosi/preview",
                headers=H.auth(H.A_TOKEN),
                json={"kind": "shared"},
            )
            assert shared_preview.status == 200, await shared_preview.text()
            preview_body = await shared_preview.json()
            assert preview_body["queue"] == "short"
            shared = await client.post(
                "/v1/targets/rosi/shared",
                headers=H.auth(H.A_TOKEN),
                json={},
            )
            assert shared.status == 200, await shared.text()
            shared_body = await shared.json()
            shared_id = shared_body["job_id"]
            assert shared_body["job"]["kind"] == "shared"
            assert managed.helper.submission_requests == 1
            reuse = await client.post(
                "/v1/targets/rosi/shared",
                headers=H.auth(H.A_TOKEN),
                json={},
            )
            assert reuse.status == 200
            assert (await reuse.json())["job_id"] == shared_id
            assert managed.helper.submission_requests == 1
            submit_req = [
                r
                for r in managed.helper.requests
                if r.get("op") == "SUBMIT"
            ][-1]
            submit_settings = dict(submit_req.get("settings") or {})
            # Legacy managed submit keeps the old settings shape (no v2
            # queue/environment deployment identity keys).
            assert "COMPUTEMCP_ENVIRONMENT" not in submit_settings
            assert "COMPUTEMCP_QUEUE" not in submit_settings
            assert "COMPUTEMCP_DEPLOYMENT_ID" not in submit_settings
            assert submit_settings.get("COMPUTEMCP_ROOT_MODE") in ("fakeroot", "clean")
            # Non-creator B cannot create a new allocation; if legacy reuse is
            # allowed it returns the same shared job and never dispatches.
            b_shared = await client.post(
                "/v1/targets/rosi/shared",
                headers=H.auth(H.B_TOKEN),
                json={},
            )
            assert b_shared.status in (200, 403)
            if b_shared.status == 200:
                assert (await b_shared.json())["job_id"] == shared_id
            assert managed.helper.submission_requests == 1
    finally:
        await managed.gw.stop()

    # Legacy policy-only config (no legacy queues) stays parseable unchanged.
    legacy_policy = tmp_path / "legacy-policy.toml"
    legacy_policy.write_text(
        """\
[resource_pools.pool]
max-active-jobs = 4
max-total-nodes = 4
max-total-gpus = 8
max-total-cpus = 64
max-total-memory = "256000M"
max-submissions-per-minute = 10
max-inspections-per-minute = 30
max-tests-per-minute = 4

[targets.rosi]
transport = "direct"
user = "agent"
cluster_id = "cluster-a"

[targets.rosi.container]
runtime = "apptainer"
storage-root = "/scratch/agent/computemcp"
image = "docker://ubuntu:24.04"

[targets.rosi.node]
cpus = 8
gpus = 2
memory = "16000M"

[targets.rosi.allocation]
single-node = "gpu-proportional"
multi-node = "full"
max-nodes = 1

[targets.rosi.slurm]
resource-pool = "pool"
default-queue = "short"
shared-queue = "short"

[targets.rosi.slurm.sbatch]
ntasks-per-node = 1

[targets.rosi.slurm.sbatch-map]
nodes = "nodes"
gpus-per-node = "gres"
cpus-per-node = "cpus-per-task"
memory-per-node = "mem"

[targets.rosi.slurm.srun]
ntasks-per-node = 1

[targets.rosi.slurm.srun-map]
nodes = "nodes"
cpus-per-node = "cpus-per-task"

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
    legacy_cfg = load_config(legacy_policy)
    assert legacy_cfg.config_version == 1
    assert legacy_cfg.policy_snapshot.config_version == 1
    lclient = legacy_cfg.policy_snapshot.clients["alpaka"]
    assert lclient.allowed_queues["rosi"] == frozenset({"short"})
    assert lclient.queue_limits["rosi"]["short"] == 1
    assert lclient.shared_create["rosi"] is True
    assert legacy_cfg.clients["alpaka"].job_limit("rosi") == 2


def test_qe23_legacy_parser_and_acceptance_matrix_legacy_ids_intact():
    # Representative old configs still load through the versionless parser.
    legacy_raws = (
        Q.v1_managed_raw(),
        H.managed_raw(),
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

    # The negative v2 marker check still prevents legacy silent acceptance.
    from compute_mcp.config import ConfigError

    mixed = copy.deepcopy(H.managed_raw())
    mixed["clients"]["A"]["access"] = {"rosi": {}}
    with pytest.raises(ConfigError):
        parse_config(mixed)

    # The legacy 32-ID matrix remains mapped alongside QE01-QE23.
    matrix = (REPO / "docs" / "acceptance-matrix.md").read_text(
        encoding="utf-8"
    )
    legacy_ids = (
        "C01",
        "C02",
        "C03",
        "C04",
        "C05",
        "P01",
        "P02",
        "P03",
        "P04",
        "P05",
        "Q01",
        "Q02",
        "Q03",
        "Q04",
        "Q05",
        "Q06",
        "I01",
        "I02",
        "I03",
        "I04",
        "D01",
        "D02",
        "D03",
        "D04",
        "D05",
        "T01",
        "T02",
        "T03",
        "T04",
        "E01",
        "E02",
        "E03",
    )
    for legacy_id in legacy_ids:
        assert legacy_id in matrix, legacy_id
    for qe in (f"QE{i:02d}" for i in range(1, 24)):
        assert qe in matrix, qe
    legacy_test = (
        REPO / "tests" / "integration" / "test_legacy_regression.py"
    ).read_text(encoding="utf-8")
    for c_id in ("c01", "c02", "c03", "c04", "c05"):
        assert f"def test_{c_id}" in legacy_test, c_id
