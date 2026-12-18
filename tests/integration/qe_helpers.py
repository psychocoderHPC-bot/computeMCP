# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Shared fixtures and local harnesses for the F2 QE01-QE23 acceptance suite.

Everything here is synthetic and offline: temporary config trees, token files,
in-process aiohttp TestServer gateways, fake typed Slurm transports and helpers
that reuse the shipped shell helpers with fake executable harnesses.  No live
scheduler, SSH route, container runtime or network host is contacted.
"""

from __future__ import annotations

import asyncio
import contextlib
import copy
import json
import os
import sys
import tomllib
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from typing import Any, Mapping

_DIR = Path(__file__).resolve().parent
_TESTS_DIR = _DIR.parent
for _entry in (_DIR, _TESTS_DIR):
    if str(_entry) not in sys.path:
        sys.path.insert(0, str(_entry))

import i1_helpers as H  # noqa: E402

from compute_mcp.auth import hash_token  # noqa: E402
from compute_mcp.bundle import SlurmOpsTransport  # noqa: E402
from compute_mcp.config import (  # noqa: E402
    ClientConfig,
    ConfigError,
    GatewayConfig,
    load_config,
    parse_config,
)
from compute_mcp.gateway import Gateway  # noqa: E402
from compute_mcp.jobs import JobRecord  # noqa: E402

# ---------------------------------------------------------------------------
# Synthetic constants (identical to the follow-up example)
# ---------------------------------------------------------------------------

PIN_A = "SHA256:" + "A" * 43
PIN_B = "SHA256:" + "B" * 42 + "A"
PIN_C = "SHA256:" + "C" * 42 + "A"
PIN_D = "SHA256:" + "D" * 42 + "A"
PIN_E = "SHA256:" + "E" * 43
CLEAN_IMAGE = "/scratch/operator/prepared/benchmark.sif"
IMAGE_DIGEST = "sha256:" + "0123456789abcdef" * 4
STORAGE_ROOT = "/scratch/operator/computemcp"
HOME_BASE = "/scratch/operator/homes"
CLIENT_KEY_PATH = "/home/operator/.ssh/computemcp"
KNOWN_HOSTS_PATH = "/home/operator/.ssh/known_hosts_path"
OBSERVED_AT = "2023-11-14T22:13:20Z"

DEFAULT_TOKENS: dict[str, str] = {
    "alpaka": "token-alpaka",
    "restricted": "token-restricted",
    "cpuonly": "token-cpuonly",
    "stubtest": "token-stubtest",
    "assoconly": "token-assoconly",
    "outsider": "token-outsider",
    "operator": "token-operator",
    "admin": "token-admin",
    "newci": "token-newci",
}


# ---------------------------------------------------------------------------
# Exact fixtures from computeMCP-queue-environments-follow-up.md
# ---------------------------------------------------------------------------

# Complete v2 example (202 lines): synthetic fixture, not a working site config.
COMPLETE_V2_EXAMPLE = """\
# Proposed computeMCP v2. Synthetic fixture, NOT a working site configuration.
# Replace SSH aliases, pins, images, modules, accounts, paths and hardware.
# Provide tokens separately. Never install this example over an existing file.
config-version = 2

[auth]
token_file = "/etc/computemcp/tokens.toml"

# Physical cluster budget, shared by every target pointing to this cluster.
[resource_pools.rosi-site]
max-active-jobs = 8
max-total-nodes = 8
max-total-gpus = 32
max-total-cpus = 768
max-total-memory = "8192000M"
max-submissions-per-minute = 10
max-inspections-per-minute = 30
max-tests-per-minute = 4

# Physical partition budget, shared even across logical aliases.
[resource_pools.rosi-site.partitions.gpu-v100-int]
max-active-jobs = 4
max-total-nodes = 4
max-total-gpus = 16

# One login and one deployment service. No per-queue SSH credentials.
[targets.rosi]
ssh_targets = ["rosi"]
user = "site-login"
container_user = "ubuntu"
client_key = "/home/operator/.ssh/computemcp"
route_host_key_sha256 = "SHA256:DDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDDA"
host_key_check = "on"
job_transport = "mux"
home_base = "/scratch/operator/homes"
root_mode = "fakeroot"
auto_connect = false

[targets.rosi.bundle]
source = "computemcp-container"
provision-env = ["module load apptainer"]

[targets.rosi.container]
runtime = "apptainer"
storage-root = "/scratch/operator/computemcp"
image = "docker://ubuntu:24.04"
gpus = ["nvidia"]
build-location = "login"

[targets.rosi.allocation]
single-node = "gpu-proportional"
multi-node = "full"
max-nodes = 2

[targets.rosi.slurm]
resource-pool = "rosi-site"
default-queue = "gpu-v100"

[targets.rosi.slurm.inspect]
operations = ["partitions", "jobs", "accounting", "diagnose"]
fields = ["partition-limits", "node-shapes", "gpu-types", "own-associations"]
timeout-seconds = 10
max-output-bytes = 262144
cache-seconds = 30

[targets.rosi.slurm.sbatch]
ntasks-per-node = 1

[targets.rosi.slurm.sbatch-map]
nodes = "nodes"
gpus-per-node = "gres"
cpus-per-node = "cpus-per-task"
memory-per-node = "mem"
exclusive = "exclusive"

[targets.rosi.slurm.srun]
ntasks-per-node = 1
cpu-bind = "none"

[targets.rosi.slurm.srun-map]
nodes = "nodes"
cpus-per-node = "cpus-per-task"

# Reusable recipe, not an independent authorization or deployment.
[targets.rosi.environments.development]
image = "docker://ubuntu:24.04"
gpus = ["nvidia"]
container_user = "developer"
build-location = "login"

# Full runnable queue: purchasing limits, physical node and two environments.
[targets.rosi.queues.gpu-v100]
partition = "gpu-v100-int"
account = "project123"
qos = "normal"
default-environment = "development"
default-time = "01:00:00"
max-time = "12:00:00"
max-nodes = 2
max-gpus-per-node = 4
max-cpus-per-node = 48
max-mem-per-node = "300000M"

[targets.rosi.queues.gpu-v100.node]
cpus = 48
gpus = 4
memory = "300000M"

[targets.rosi.queues.gpu-v100.provision-env]
login = ["module load apptainer"]
compute = ["module load apptainer", "module load openmpi/4.1"]

[targets.rosi.queues.gpu-v100.environments.development]
architecture = "x86_64"
root_mode = "fakeroot"
host_key_sha256 = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
gpus-per-node = 1
walltime = "02:00:00"

[targets.rosi.queues.gpu-v100.environments.benchmark]
architecture = "x86_64"
container_user = "runner"
root_mode = "clean"
clean-image = "/scratch/operator/prepared/benchmark.sif"
image-digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
host_key_sha256 = "SHA256:BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBA"
gpus-per-node = 4
walltime = "06:00:00"

# The same recipe deployed separately on a different physical partition.
[targets.rosi.queues.gpu-h100]
partition = "gpu-h100"
account = "project123"
qos = "normal"
default-environment = "development"
default-time = "00:30:00"
max-time = "04:00:00"
max-nodes = 1
max-gpus-per-node = 8
max-cpus-per-node = 128
max-mem-per-node = "1024000M"

[targets.rosi.queues.gpu-h100.node]
cpus = 128
gpus = 8
memory = "1024000M"

[targets.rosi.queues.gpu-h100.environments.development]
architecture = "x86_64"
build-location = "compute"
host_key_sha256 = "SHA256:CCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCA"
gpus-per-node = 2
walltime = "01:00:00"

# Hardware unknown: inspect only, alias equals the Slurm partition.
[targets.rosi.queues.cpu-new]

# Hardware unknown: inspect and optionally validate a bounded draft, never submit.
[targets.rosi.queues.next]
partition = "gpu-next"

[targets.rosi.queues.next.test]
pairs = [{account = "project123", qos = "normal"}]
max-nodes = 1
max-gpus-per-node = 1
max-cpus-per-node = 16
max-mem-per-node = "64000M"
max-time = "00:10:00"
max-attempts-per-draft = 5
min-interval-seconds = 15

# Client policy: all grants and job limits for a target are together.
[clients.alpaka]
label = "Alpaka development"

[clients.alpaka.access.rosi]
max-jobs = 2

[clients.alpaka.access.rosi.queues.gpu-v100]
environments = ["development", "benchmark"]
max-jobs = 2

[clients.alpaka.access.rosi.queues.gpu-h100]
environments = ["development"]
max-jobs = 1

# Empty grant: inspect this queue only.
[clients.alpaka.access.rosi.queues.cpu-new]

[clients.alpaka.access.rosi.queues.next]
test = true
associations = true

[clients.restricted]
label = "Development only"

[clients.restricted.access.rosi]
max-jobs = 1

[clients.restricted.access.rosi.queues.gpu-v100]
environments = ["development"]
max-jobs = 1
"""

# Example A: two environments and one reusable recipe (lines 33-84).
EXAMPLE_A = """\
[targets.rosi.slurm]
resource-pool = "rosi-site"
default-queue = "gpu-v100"

[targets.rosi.environments.development]
image = "docker://ubuntu:24.04"
gpus = ["nvidia"]
build-location = "login"

[targets.rosi.queues.gpu-v100]
partition = "gpu-v100-int"
account = "project123"
qos = "normal"
default-environment = "development"
default-time = "01:00:00"
max-time = "12:00:00"
max-nodes = 2
max-gpus-per-node = 4
max-cpus-per-node = 48
max-mem-per-node = "300000M"

[targets.rosi.queues.gpu-v100.node]
cpus = 48
gpus = 4
memory = "300000M"

[targets.rosi.queues.gpu-v100.allocation]
single-node = "gpu-proportional"
multi-node = "full"
max-nodes = 2

[targets.rosi.queues.gpu-v100.provision-env]
login = ["module load apptainer"]
compute = ["module load apptainer", "module load openmpi/4.1"]

[targets.rosi.queues.gpu-v100.environments.development]
architecture = "x86_64"
host_key_sha256 = "SHA256:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
nodes = 1
gpus-per-node = 1
walltime = "02:00:00"

[targets.rosi.queues.gpu-v100.environments.benchmark]
image = "docker://example.invalid/benchmark:1"
gpus = ["nvidia"]
architecture = "x86_64"
build-location = "compute"
host_key_sha256 = "SHA256:BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBA"
nodes = 1
gpus-per-node = 4
walltime = "06:00:00"
"""

# Example B: reuse development on another queue (lines 90-114).
EXAMPLE_B = """\
[targets.rosi.queues.gpu-h100]
partition = "gpu-h100"
account = "project123"
qos = "normal"
default-environment = "development"
default-time = "00:30:00"
max-time = "04:00:00"
max-nodes = 1
max-gpus-per-node = 8
max-cpus-per-node = 128
max-mem-per-node = "1024000M"

[targets.rosi.queues.gpu-h100.node]
cpus = 128
gpus = 8
memory = "1024000M"

[targets.rosi.queues.gpu-h100.environments.development]
architecture = "x86_64"
build-location = "compute"
host_key_sha256 = "SHA256:CCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCCA"
gpus-per-node = 2
walltime = "01:00:00"
"""

# Example C: one access tree per client (lines 122-140).
EXAMPLE_C = """\
[clients.alpaka.access.rosi]
max-jobs = 2

[clients.alpaka.access.rosi.queues.gpu-v100]
environments = ["development", "benchmark"]
max-jobs = 2

[clients.alpaka.access.rosi.queues.gpu-h100]
environments = ["development"]
max-jobs = 1

[clients.restricted.access.rosi]
max-jobs = 1

[clients.restricted.access.rosi.queues.gpu-v100]
environments = ["development"]
max-jobs = 1
"""

# Example D: allow discovery before the hardware is known (lines 146-167).
EXAMPLE_D = """\
[targets.rosi.queues.cpu-new]

[targets.rosi.queues.next]
partition = "gpu-next"

[targets.rosi.queues.next.test]
pairs = [{account = "project123", qos = "normal"}]
max-nodes = 1
max-gpus-per-node = 1
max-cpus-per-node = 16
max-mem-per-node = "64000M"
max-time = "00:10:00"
max-attempts-per-draft = 5
min-interval-seconds = 15

[clients.alpaka.access.rosi.queues.cpu-new]

[clients.alpaka.access.rosi.queues.next]
test = true
associations = true
"""

# Example E: operator and agent experience (lines 214-245).
EXAMPLE_E_CLI_COMMANDS = (
    "computeMCP-gatewayctl slurm-inspect rosi partitions",
    "computeMCP-gatewayctl target-sbatch rosi --queue gpu-v100 "
    "--environment benchmark --dry-run",
    "computeMCP-gatewayctl target-sbatch rosi --queue gpu-v100 "
    "--environment development --set gpus-per-node=2 --dry-run",
    "computeMCP-gatewayctl target-sbatch-test rosi --queue gpu-v100 "
    "--environment benchmark",
)
EXAMPLE_E_PYTHON = """\
computeMCP_job_preview(target="rosi", queue="gpu-v100", environment="benchmark")
computeMCP_job_preview(target="rosi", queue="gpu-v100",
                       environment="development", overrides={"gpus-per-node": 2})
computeMCP_job_start(target="rosi", queue="gpu-v100", environment="development",
                     kind="private", request_id="example-42")
"""
EXAMPLE_E_HTTP_BODY = {
    "queue": "gpu-v100",
    "environment": "development",
    "overrides": {"gpus-per-node": 2},
}
EXAMPLE_E_TABLE = (
    {
        "label": "authorized default",
        "request": {},
        "queue": "gpu-v100",
        "environment": "development",
        "nodes": 1,
        "gpus_per_node": 1,
        "cpus_per_node": 12,
        "memory_mib_per_node": 75000,
        "walltime": "02:00:00",
        "walltime_minutes": 120,
    },
    {
        "label": "development two GPUs",
        "request": {
            "queue": "gpu-v100",
            "environment": "development",
            "overrides": {"gpus-per-node": 2},
        },
        "queue": "gpu-v100",
        "environment": "development",
        "nodes": 1,
        "gpus_per_node": 2,
        "cpus_per_node": 24,
        "memory_mib_per_node": 150000,
        "walltime": "02:00:00",
        "walltime_minutes": 120,
    },
    {
        "label": "benchmark",
        "request": {"queue": "gpu-v100", "environment": "benchmark"},
        "queue": "gpu-v100",
        "environment": "benchmark",
        "nodes": 1,
        "gpus_per_node": 4,
        "cpus_per_node": 48,
        "memory_mib_per_node": 300000,
        "walltime": "06:00:00",
        "walltime_minutes": 360,
    },
    {
        "label": "development two full nodes",
        "request": {
            "queue": "gpu-v100",
            "environment": "development",
            "overrides": {"nodes": 2},
        },
        "queue": "gpu-v100",
        "environment": "development",
        "nodes": 2,
        "gpus_per_node": 4,
        "cpus_per_node": 48,
        "memory_mib_per_node": 300000,
        "walltime": "02:00:00",
        "walltime_minutes": 120,
    },
)

# Complete managed target fixture that Examples A-D merge into.  It mirrors the
# "already configured managed target" prose: connection, bundle, container,
# allocation, stages and inspection policies, but no queue/env/client tables.
EXAMPLES_BASE_TOML = f"""\
[resource_pools.rosi-site]
max-active-jobs = 8
max-total-nodes = 8
max-total-gpus = 32
max-total-cpus = 768
max-total-memory = "8192000M"
max-submissions-per-minute = 10
max-inspections-per-minute = 30
max-tests-per-minute = 4

[resource_pools.rosi-site.partitions.gpu-v100-int]
max-active-jobs = 4
max-total-nodes = 4
max-total-gpus = 16

[targets.rosi]
ssh_targets = ["rosi"]
user = "site-login"
container_user = "ubuntu"
client_key = "{CLIENT_KEY_PATH}"
route_host_key_sha256 = "{PIN_D}"
host_key_check = "on"
job_transport = "mux"
home_base = "{HOME_BASE}"
root_mode = "fakeroot"
auto_connect = false

[targets.rosi.bundle]
source = "computemcp-container"

[targets.rosi.container]
runtime = "apptainer"
storage-root = "{STORAGE_ROOT}"
image = "docker://ubuntu:24.04"
gpus = ["nvidia"]
build-location = "login"

[targets.rosi.allocation]
single-node = "gpu-proportional"
multi-node = "full"
max-nodes = 2

[targets.rosi.slurm.inspect]
operations = ["partitions", "jobs", "accounting", "diagnose"]
fields = ["partition-limits", "node-shapes", "gpu-types", "own-associations"]
timeout-seconds = 10
max-output-bytes = 262144
cache-seconds = 30

[targets.rosi.slurm.sbatch]
ntasks-per-node = 1

[targets.rosi.slurm.sbatch-map]
nodes = "nodes"
gpus-per-node = "gres"
cpus-per-node = "cpus-per-task"
memory-per-node = "mem"
exclusive = "exclusive"

[targets.rosi.slurm.srun]
ntasks-per-node = 1
cpu-bind = "none"

[targets.rosi.slurm.srun-map]
nodes = "nodes"
cpus-per-node = "cpus-per-task"
"""


# ---------------------------------------------------------------------------
# Config/token writers
# ---------------------------------------------------------------------------


def write_tokens(path: Path, tokens: Mapping[str, str] | None = None) -> Path:
    entries = dict(DEFAULT_TOKENS if tokens is None else tokens)
    lines = ["[tokens]"]
    for name, token in entries.items():
        lines.append(f'{json.dumps(name)} = {json.dumps(token)}')
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    path.chmod(0o600)
    return path


def complete_accounts_tokens(extra: Mapping[str, str] | None = None) -> dict[str, str]:
    tokens = dict(DEFAULT_TOKENS)
    tokens.setdefault("newci", "token-newci")
    if extra:
        tokens.update(extra)
    return tokens


def complete_example_raw() -> dict:
    """Parse the embedded complete v2 example into a mutable raw table."""
    return copy.deepcopy(tomllib.loads(COMPLETE_V2_EXAMPLE))


def v2_raw() -> dict:
    """Complete v2 fixture with every client token inline (no token file)."""
    raw = complete_example_raw()
    raw.pop("auth", None)
    tokens = complete_accounts_tokens()
    for client_id, table in raw["clients"].items():
        table["token"] = tokens.get(client_id, f"token-{client_id}")
    return raw


def write_raw_config(
    path: Path,
    raw: Mapping[str, Any],
    *,
    tokens_path: Path | None = None,
) -> Path:
    data = copy.deepcopy(dict(raw))
    if tokens_path is not None:
        data.setdefault("auth", {})["token_file"] = str(tokens_path)
    H.write_config(Path(path), data)
    Path(path).chmod(0o600)
    return Path(path)


def write_v2_config(
    tmp_path: Path,
    raw: Mapping[str, Any] | None = None,
    *,
    tokens: Mapping[str, str] | None = None,
    name: str = "config.toml",
    admin: bool = False,
    allow_enrollment: bool = False,
) -> SimpleNamespace:
    tmp_path = Path(tmp_path)
    tmp_path.mkdir(parents=True, exist_ok=True)
    data = copy.deepcopy(dict(raw if raw is not None else v2_raw()))
    token_map = dict(DEFAULT_TOKENS if tokens is None else tokens)
    if admin:
        token_map.setdefault("operator", "token-operator")
        data.setdefault("clients", {})["operator"] = {
            "label": "Operator",
            "admin": True,
            "access": {},
        }
    if allow_enrollment:
        data.setdefault("server", {})["allow_enrollment"] = True
    tokens_path = write_tokens(tmp_path / "tokens.toml", token_map)
    config_path = tmp_path / name
    write_raw_config(config_path, data, tokens_path=tokens_path)
    return SimpleNamespace(
        config_path=config_path,
        tokens_path=tokens_path,
        raw=data,
        tokens=token_map,
    )


def write_example_config(
    tmp_path: Path,
    *,
    mutate=None,
    tokens: Mapping[str, str] | None = None,
    admin: bool = False,
    allow_enrollment: bool = False,
) -> SimpleNamespace:
    tmp_path = Path(tmp_path)
    tmp_path.mkdir(parents=True, exist_ok=True)
    data = complete_example_raw()
    if admin:
        data.setdefault("clients", {})["operator"] = {
            "label": "Operator",
            "admin": True,
            "access": {},
        }
    if allow_enrollment:
        data.setdefault("server", {})["allow_enrollment"] = True
    if mutate is not None:
        mutate(data)
    token_map = dict(
        complete_accounts_tokens() if tokens is None else tokens
    )
    if admin:
        token_map.setdefault("operator", "token-operator")
    tokens_path = write_tokens(tmp_path / "tokens.toml", token_map)
    config_path = tmp_path / "config.toml"
    write_raw_config(config_path, data, tokens_path=tokens_path)
    return SimpleNamespace(
        config_path=config_path,
        tokens_path=tokens_path,
        raw=data,
        tokens=token_map,
    )


def examples_a_d_fixture(
    tmp_path: Path,
    *,
    tokens: Mapping[str, str] | None = None,
) -> SimpleNamespace:
    """Write the exact Example A-D extracts over the complete target fixture."""
    tmp_path = Path(tmp_path)
    systems = tmp_path / "systems"
    systems.mkdir(parents=True, exist_ok=True)
    files = {
        "base.toml": EXAMPLES_BASE_TOML,
        "example_a.toml": EXAMPLE_A,
        "example_b.toml": EXAMPLE_B,
        "example_c.toml": EXAMPLE_C,
        "example_d.toml": EXAMPLE_D,
    }
    for name, text in files.items():
        (systems / name).write_text(text, encoding="utf-8")
    token_map = dict(
        {
            "alpaka": "token-alpaka",
            "restricted": "token-restricted",
            "operator": "token-operator",
        }
        if tokens is None
        else tokens
    )
    tokens_path = write_tokens(tmp_path / "tokens.toml", token_map)
    entry = tmp_path / "gateway.toml"
    includes = ", ".join(f'"systems/{name}"' for name in files)
    entry.write_text(
        "config-version = 2\n"
        f"include = [{includes}]\n"
        "\n[auth]\n"
        f'token_file = {json.dumps(str(tokens_path))}\n',
        encoding="utf-8",
    )
    entry.chmod(0o600)
    return SimpleNamespace(
        entry=entry,
        config_path=entry,
        tokens_path=tokens_path,
        systems=systems,
        files=[entry, *(systems / name for name in files)],
        tokens=token_map,
    )


def write_v1_split_graph(
    tmp_path: Path,
    raw: Mapping[str, Any],
    *,
    name: str = "gateway.toml",
) -> SimpleNamespace:
    tmp_path = Path(tmp_path)
    systems = tmp_path / "systems"
    systems.mkdir(parents=True, exist_ok=True)
    data = copy.deepcopy(dict(raw))
    pool = systems / "pool.toml"
    target_file = systems / "target.toml"
    slurm_file = systems / "slurm.toml"
    clients = systems / "clients.toml"
    pool.write_text(
        H.dump_toml({"resource_pools": data["resource_pools"]}), encoding="utf-8"
    )
    target_body = {
        k: v for k, v in data["targets"]["rosi"].items() if k != "slurm"
    }
    target_file.write_text(
        H.dump_toml({"targets": {"rosi": target_body}}), encoding="utf-8"
    )
    slurm_file.write_text(
        H.dump_toml(
            {"targets": {"rosi": {"slurm": data["targets"]["rosi"]["slurm"]}}}
        ),
        encoding="utf-8",
    )
    clients.write_text(H.dump_toml({"clients": data["clients"]}), encoding="utf-8")
    entry = tmp_path / name
    entry.write_text(
        H.dump_toml(
            {
                "include": [
                    "systems/pool.toml",
                    "systems/target.toml",
                    "systems/slurm.toml",
                    "systems/clients.toml",
                ]
            }
        ),
        encoding="utf-8",
    )
    return SimpleNamespace(
        entry=entry,
        config_path=entry,
        files=[entry, pool, target_file, slurm_file, clients],
        raw=data,
    )


def v1_managed_raw() -> dict:
    """Synthetic versionless v1 managed Slurm target with a single explicit env."""
    return copy.deepcopy(
        {
            "resource_pools": {
                "pool": {
                    "max-active-jobs": 4,
                    "max-total-nodes": 4,
                    "max-total-gpus": 16,
                    "max-total-cpus": 192,
                    "max-total-memory": "1200000M",
                    "max-submissions-per-minute": 10,
                    "max-inspections-per-minute": 30,
                    "max-tests-per-minute": 4,
                }
            },
            "targets": {
                "rosi": {
                    "ssh_targets": ["rosi"],
                    "user": "agent",
                    "cluster_id": "rosi-cluster",
                    "host_key_sha256": "SHA256:" + "C" * 42 + "A",
                    "client_key": "/home/operator/.ssh/computemcp",
                    "bundle": {
                        "source": "computemcp-container",
                        "provision-env": ["module load apptainer"],
                    },
                    "node": {"cpus": 48, "gpus": 4, "memory": "300000M"},
                    "allocation": {
                        "single-node": "gpu-proportional",
                        "multi-node": "full",
                        "max-nodes": 2,
                    },
                    "container": {
                        "runtime": "apptainer",
                        "storage-root": "/scratch/operator/computemcp",
                        "image": "docker://ubuntu:24.04",
                        "gpus": ["nvidia"],
                        "build-location": "login",
                    },
                    "environments": {
                        "development": {
                            "image": "docker://ubuntu:24.04",
                            "gpus": ["nvidia"],
                            "build-location": "login",
                            "host_key_sha256": "SHA256:" + "B" * 42 + "A",
                        }
                    },
                    "slurm": {
                        "resource-pool": "pool",
                        "default-queue": "gpu-v100",
                        "shared-queue": "gpu-v100",
                        "inspect": {
                            "operations": [
                                "partitions",
                                "jobs",
                                "accounting",
                                "diagnose",
                            ],
                            "timeout-seconds": 10,
                            "max-output-bytes": 262144,
                            "cache-seconds": 30,
                        },
                        "discovery": {
                            "partitions": ["gpu-v100-int"],
                            "fields": [
                                "partition-limits",
                                "node-shapes",
                                "gpu-types",
                                "own-associations",
                            ],
                        },
                        "tests": {
                            "gpu-v100-int": {
                                "pairs": [
                                    {"account": "project123", "qos": "normal"}
                                ],
                                "max-nodes": 1,
                                "max-gpus-per-node": 1,
                                "max-cpus-per-node": 16,
                                "max-mem-per-node": "64000M",
                                "max-time": "00:10:00",
                            }
                        },
                        "sbatch": {"ntasks-per-node": 1},
                        "sbatch-map": {
                            "nodes": "nodes",
                            "gpus-per-node": "gres",
                            "cpus-per-node": "cpus-per-task",
                            "memory-per-node": "mem",
                            "exclusive": "exclusive",
                        },
                        "srun": {"ntasks-per-node": 1, "cpu-bind": "none"},
                        "srun-map": {
                            "nodes": "nodes",
                            "cpus-per-node": "cpus-per-task",
                        },
                        "queues": {
                            "gpu-v100": {
                                "partition": "gpu-v100-int",
                                "account": "project123",
                                "qos": "normal",
                                "max-nodes": 2,
                                "max-gpus-per-node": 4,
                                "max-cpus-per-node": 48,
                                "max-mem-per-node": "300000M",
                                "max-time": "12:00:00",
                                "default-time": "01:00:00",
                            }
                        },
                    },
                }
            },
            "clients": {
                "alpaka": {
                    "token": "secret-a",
                    "targets": ["rosi.development"],
                    "job_limits": {"rosi.development": 2},
                    "allowed_queues": {"rosi.development": ["gpu-v100"]},
                    "queue_limits": {"rosi.development": {"gpu-v100": 1}},
                    "slurm_discovery": {
                        "rosi.development": ["gpu-v100-int"]
                    },
                    "slurm_tests": {"rosi.development": ["gpu-v100-int"]},
                    "shared_create": {"rosi.development": True},
                    "resource_limits": {
                        "pool": {
                            "max-active-jobs": 2,
                            "max-total-gpus": 8,
                        }
                    },
                }
            },
        }
    )


# ---------------------------------------------------------------------------
# Fake typed transport, tunnel and gateway harness
# ---------------------------------------------------------------------------

PARTITION_SHAPES: dict[str, tuple[int, int, int]] = {
    "gpu-v100-int": (48, 300000, 4),
    "gpu-h100": (128, 1024000, 8),
    "gpu-next": (48, 300000, 1),
    "cpu-new": (48, 300000, 0),
    "cpu": (64, 64000, 0),
    "gpu-q1": (48, 300000, 4),
    "gpu-q2": (128, 1024000, 8),
}


def node_record(
    partition: str,
    node: str = "n1",
    *,
    cpus: int = 48,
    memory_mib: int = 300000,
    gpus: int = 0,
) -> dict:
    return {
        "partition": partition,
        "node": node,
        "state": "idle",
        "state_flags": [],
        "unavailable": False,
        "cpus": cpus,
        "memory_mib": memory_mib,
        "gres": f"gpu:a100:{gpus}" if gpus else "",
        "gpus": [{"type": "a100", "count": gpus}] if gpus else [],
        "gpu_count": gpus,
        "features": ["gpu"] if gpus else [],
        "partition_state": "up",
        "partition_unavailable": False,
        "partition_time_limit_minutes": 60,
        "partition_time_limit_unlimited": False,
        "partition_node_count": 1,
    }


class QETunnel:
    """Tunnel-shaped route stand-in with no mux or real network connection."""

    def __init__(self, route: str = "rosi") -> None:
        self.target = None
        self.route = route
        self.local_port = None
        self.provisioned_endpoint = None
        self.connection = object()
        self.mux = None
        self._alive = True

    def is_alive(self) -> bool:
        return self._alive

    async def stop(self, *, close_connection: bool = True) -> None:
        self._alive = False


class QETransport:
    """Typed Slurm transport double recording every call and never submitting."""

    def __init__(
        self,
        *,
        env_support: bool = True,
        fail_submit: object = None,
        submit_gate: asyncio.Event | None = None,
        partitions: Mapping[str, tuple[int, int, int]] | None = None,
    ) -> None:
        self.env_support = env_support
        self.fail_submit = fail_submit
        self.submit_gate = submit_gate
        self.submit_entered = asyncio.Event()
        self.partitions = dict(PARTITION_SHAPES if partitions is None else partitions)
        self.submits: list[tuple[object, object, str, str]] = []
        self.submit_settings: list[dict[str, str]] = []
        self.test_calls: list[object] = []
        self.inspect_calls: list[object] = []
        self.attach_calls: list[dict[str, object]] = []
        self.observe_calls: list[dict[str, object]] = []
        self.cancel_calls: list[dict[str, object]] = []
        self.detach_calls: list[dict[str, object]] = []
        self.association_rows: list[dict] = []
        self._seq = 55554

    def capabilities(self, target=None) -> dict[str, object]:
        return {
            "available": True,
            "operations": [
                "INSPECT",
                "TEST_ONLY",
                "SUBMIT",
                "ATTACH",
                "DETACH",
                "OBSERVE",
                "CANCEL",
            ],
            "inspect_kinds": [
                "partitions",
                "jobs",
                "accounting",
                "diagnose",
                "discover_partitions",
                "own_associations",
            ],
            "protocol": 1,
            "helper_protocol": 1,
            "min_helper_protocol": 1,
            "mux_protocol": 1,
            "environment_support": self.env_support,
            "managed_binding_v1": True,
            "stdout_stderr_separated": True,
            "test_only_estimate": True,
            "build_manifest_v2": True,
            "parser_versions": {
                "sinfo": "sinfo-delimited-v1",
                "squeue": "squeue-delimited-v3",
                "sacct": "sacct-delimited-v2",
                "sacctmgr": "sacctmgr-delimited-v1",
                "squeue_binding": "squeue-binding-v2",
                "sacct_binding": "sacct-binding-v2",
                "sbatch": "sbatch-delimited-v1",
            },
        }

    async def inspect(self, target, request, *, timeout=None):
        self.inspect_calls.append(request)
        kind = getattr(request, "kind", None) or getattr(request, "op", None)
        filters = getattr(request, "filters", None)
        partition = getattr(filters, "partition", None) if filters is not None else None
        records = []
        if kind in ("partitions", "discover_partitions"):
            for name, (cpus, memory_mib, gpus) in self.partitions.items():
                if partition and partition != name:
                    continue
                records.append(
                    node_record(
                        name,
                        f"node-{name}",
                        cpus=cpus,
                        memory_mib=memory_mib,
                        gpus=gpus,
                    )
                )
        elif kind == "own_associations":
            records = list(self.association_rows)
        parser = {
            "partitions": "sinfo-delimited-v1",
            "discover_partitions": "sinfo-delimited-v1",
            "jobs": "squeue-delimited-v3",
            "diagnose": "squeue-delimited-v3",
            "accounting": "sacct-delimited-v2",
            "own_associations": "sacctmgr-delimited-v1",
        }.get(kind, "computemcp-slurm-ops-parser-v3")
        return SimpleNamespace(
            status="ok",
            code="ok",
            records=tuple(records),
            observed_at=OBSERVED_AT,
            parser_version=parser,
            remote_cost=1,
        )

    async def test_only(self, target, request, *, timeout=None):
        self.test_calls.append(request)
        return SimpleNamespace(
            status="ok",
            code="test_passed",
            records=[
                {
                    "submitted": False,
                    "test_only": True,
                    "exit_status": 0,
                    "diagnostics": [],
                    "estimated_start": None,
                    "estimate_status": "absent",
                }
            ],
            observed_at=OBSERVED_AT,
            parser_version="sbatch-delimited-v1",
            remote_cost=1,
        )

    async def submit_plan(self, target, plan, **kwargs):
        if self.submit_gate is not None:
            self.submit_entered.set()
            await self.submit_gate.wait()
        settings = kwargs.get("settings")
        if isinstance(self.fail_submit, tuple):
            status, code = self.fail_submit
            self.submits.append((plan, settings, status, code))
            if isinstance(settings, dict):
                self.submit_settings.append(dict(settings))
            return SimpleNamespace(status=status, code=code, records=())
        if self.fail_submit == "raise":
            self.submits.append((plan, settings, "raise", ""))
            if isinstance(settings, dict):
                self.submit_settings.append(dict(settings))
            raise RuntimeError("simulated lost submit acknowledgment")
        self._seq += 1
        self.submits.append((plan, settings, "ok", "accepted"))
        if isinstance(settings, dict):
            self.submit_settings.append(dict(settings))
        return SimpleNamespace(
            status="ok",
            code="accepted",
            records=[
                {
                    "scheduler_id": str(self._seq),
                    "cluster": "testcluster",
                }
            ],
            observed_at=OBSERVED_AT,
            parser_version="sbatch-delimited-v1",
            remote_cost=0,
        )

    async def attach_job(self, target, **kwargs):
        self.attach_calls.append(dict(kwargs))
        return SimpleNamespace(
            status="ok",
            code="ok",
            records=[
                {
                    "relay_endpoint": "127.0.0.1:4567",
                    "node": "node-1",
                    "container_endpoint": "127.0.0.1:2222",
                }
            ],
            observed_at=OBSERVED_AT,
            parser_version="computemcp-provision-attach-v1",
            remote_cost=0,
        )

    async def detach_job(self, target, **kwargs):
        self.detach_calls.append(dict(kwargs))
        return SimpleNamespace(
            status="ok", code="detached", records=(),
            observed_at=OBSERVED_AT,
            parser_version="computemcp-provision-detach-v1", remote_cost=0,
        )

    async def observe_job(self, target, **kwargs):
        self.observe_calls.append(dict(kwargs))
        scheduler_id = kwargs.get("scheduler_id")
        records: tuple[dict, ...] = ()
        if scheduler_id is not None:
            row = {
                "source": "squeue",
                "scheduler_id": str(scheduler_id),
                "state": getattr(self, "observe_state", "PENDING"),
                "partition": kwargs.get("partition"),
                "job_name": "computemcp-" + str(kwargs.get("managed_job_id")),
                "comment": kwargs.get("correlation_token"),
                "user": kwargs.get("site_user"),
                "managed_job_id": kwargs.get("managed_job_id"),
            }
            if kwargs.get("cluster") is not None:
                row["cluster"] = kwargs["cluster"]
            records = (row,)
        return SimpleNamespace(
            status="ok", code="ok", records=records,
            observed_at=OBSERVED_AT,
            parser_version="squeue-binding-v2", remote_cost=1,
        )

    async def cancel_job(self, target, **kwargs):
        self.cancel_calls.append(dict(kwargs))
        return SimpleNamespace(
            status="ok", code="cancel_requested", records=(),
            observed_at=OBSERVED_AT, parser_version="scancel-v1", remote_cost=1,
        )


async def open_qe_gateway(
    tmp_path: Path,
    *,
    raw: Mapping[str, Any] | None = None,
    config_path: Path | None = None,
    text: str | None = None,
    tokens: Mapping[str, str] | None = None,
    transport: QETransport | None = None,
    state_name: str = "state",
    open_route: bool = True,
    target: str = "rosi",
    admin: bool = False,
    allow_enrollment: bool = False,
    tokens_path: Path | None = None,
):
    """Write/load a real config file and start a Gateway behind a TestServer."""
    tmp_path = Path(tmp_path)
    tmp_path.mkdir(parents=True, exist_ok=True)
    if config_path is None:
        if text is not None:
            token_map = dict(DEFAULT_TOKENS if tokens is None else tokens)
            if admin:
                token_map.setdefault("operator", "token-operator")
            tokens_path = write_tokens(tmp_path / "tokens.toml", token_map)
            config_text = text.replace(
                "/etc/computemcp/tokens.toml", str(tokens_path)
            )
            config_path = tmp_path / "config.toml"
            config_path.write_text(config_text, encoding="utf-8")
            config_path.chmod(0o600)
        else:
            written = write_v2_config(
                tmp_path,
                raw,
                tokens=tokens,
                admin=admin,
                allow_enrollment=allow_enrollment,
            )
            config_path = written.config_path
            tokens_path = written.tokens_path
    else:
        config_path = Path(config_path)
        if tokens_path is None:
            candidate = tmp_path / "tokens.toml"
            if candidate.exists():
                tokens_path = candidate
            elif tokens is not None:
                tokens_path = write_tokens(candidate, tokens)
    cfg = load_config(
        config_path,
        token_file=str(tokens_path) if tokens_path is not None else None,
    )
    transport = transport or QETransport()
    gw = Gateway(
        cfg,
        state_root=tmp_path / state_name,
        slurm_transport=transport,
    )

    async def opener(target_cfg, route, factor=None, generation=0):
        return QETunnel(route=route)

    gw.route_opener = opener
    if open_route and target in cfg.targets:
        await gw.open_target(target)
    return SimpleNamespace(
        gw=gw,
        cfg=cfg,
        raw=raw,
        transport=transport,
        config_path=config_path,
        tokens_path=tokens_path,
        state_root=tmp_path / state_name,
        tmp_path=tmp_path,
        tokens=dict(DEFAULT_TOKENS if tokens is None else tokens),
    )


def add_legacy_schema2_record(store, *, request_id="legacy-history", owner="alpaka"):
    """Persist an active pre-v3 legacy record on a canonical v2 pool."""
    record = JobRecord(
        job_id="job-" + "0" * 32,
        request_id=request_id,
        owner_client_id=owner,
        target="rosi",
        kind="private",
        schema_version=2,
        state="pending",
        pool_id="rosi-site",
        partition="gpu-v100-int",
        queue="gpu-v100",
        environment=None,
        resources=SimpleNamespace(
            nodes=1, gpus=1, cpus=12, memory_mib=75000
        ),
        walltime_minutes=120,
        charged=True,
    )
    store.save_record(record)
    return record


def assert_no_secrets(
    text: str,
    *,
    extra: tuple[str, ...] = (),
) -> None:
    """Fail if synthetic credentials, pins or protected paths leak."""
    for secret in (
        PIN_A,
        PIN_B,
        PIN_C,
        PIN_D,
        CLEAN_IMAGE,
        HOME_BASE,
        STORAGE_ROOT,
        CLIENT_KEY_PATH,
        KNOWN_HOSTS_PATH,
        "token-alpaka",
        "token-restricted",
        "token-cpuonly",
        "token-stubtest",
        "token-operator",
        *extra,
    ):
        assert secret not in text, f"secret leaked: {secret!r}"


def deployment_support():
    """Return the D1F shell/fake-runtime harness module."""
    import test_environment_deployment as module

    return module


def bundle_fixture_support():
    """Return the D1F config/target fixture builder module."""
    import test_bundle_v2 as module

    return module


__all__ = [
    "CLEAN_IMAGE",
    "CLIENT_KEY_PATH",
    "COMPLETE_V2_EXAMPLE",
    "DEFAULT_TOKENS",
    "EXAMPLE_A",
    "EXAMPLE_B",
    "EXAMPLE_C",
    "EXAMPLE_D",
    "EXAMPLE_E_CLI_COMMANDS",
    "EXAMPLE_E_HTTP_BODY",
    "EXAMPLE_E_PYTHON",
    "EXAMPLE_E_TABLE",
    "EXAMPLES_BASE_TOML",
    "HOME_BASE",
    "IMAGE_DIGEST",
    "KNOWN_HOSTS_PATH",
    "OBSERVED_AT",
    "PARTITION_SHAPES",
    "PIN_A",
    "PIN_B",
    "PIN_C",
    "PIN_D",
    "PIN_E",
    "QETransport",
    "QETunnel",
    "STORAGE_ROOT",
    "add_legacy_schema2_record",
    "assert_no_secrets",
    "auth",
    "bundle_fixture_support",
    "complete_accounts_tokens",
    "complete_example_raw",
    "deployment_support",
    "examples_a_d_fixture",
    "H",
    "node_record",
    "open_qe_gateway",
    "parse_config",
    "running_client",
    "server_url",
    "v1_managed_raw",
    "v2_raw",
    "write_example_config",
    "write_raw_config",
    "write_tokens",
    "write_v1_split_graph",
    "write_v2_config",
]

auth = H.auth
running_client = H.running_client
server_url = H.server_url
