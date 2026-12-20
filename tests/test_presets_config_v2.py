# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Config v2 locked-preset loader, writer and round-trip acceptance tests (P01-P05 config scope).

Covers the Task B config surface only: v2-only ``[presets.<alias>]`` and
``[clients.<id>.presets.<alias>]`` parsing through the pure presets module,
strict schema/graph/reference/grant validation at initial load, legacy/v1
rejection, include/empty-table handling and write-back preservation through
``append_client`` and the host-key pin writers.  No gateway, transport, Slurm
RPC or live cluster is involved.
"""

from __future__ import annotations

import copy
import textwrap
import tomllib
from dataclasses import replace
from pathlib import Path
from types import MappingProxyType

import pytest

from compute_mcp.config import (
    CONFIG_VERSION_KEY,
    MAX_POLICY_COUNT,
    ConfigError,
    _load_toml_files,
    append_client,
    append_include,
    load_config,
    parse_config,
    pin_host_key,
    pin_queue_environment_host_key,
)

PIN_A = "SHA256:" + "A" * 43
PIN_B = "SHA256:" + "B" * 43
PIN_C = "SHA256:" + "C" * 43
PIN_D = "SHA256:" + "D" * 43

BASE_TOML = f"""\
config-version = 2

[resource_pools.pool]
max-active-jobs = 4
max-total-nodes = 4
max-total-gpus = 16
max-total-cpus = 192
max-total-memory = "1200000M"
max-submissions-per-minute = 10
max-inspections-per-minute = 30
max-tests-per-minute = 4

[targets.rosi]
ssh_targets = ["rosi"]
user = "site-login"
container_user = "ubuntu"
client_key = "/home/operator/.ssh/computemcp"
route_host_key_sha256 = "{PIN_D}"
host_key_check = "on"
job_transport = "mux"
home_base = "/scratch/operator/homes"
root_mode = "fakeroot"
auto_connect = false

[targets.rosi.bundle]
source = "computemcp-container"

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
resource-pool = "pool"
default-queue = "gpu-v100"

[targets.rosi.slurm.inspect]
operations = ["partitions", "jobs", "accounting", "diagnose"]
fields = ["partition-limits", "node-shapes", "gpu-types", "own-associations"]

[targets.rosi.slurm.sbatch]
ntasks-per-node = 1

[targets.rosi.slurm.sbatch.mapping]
nodes = "nodes"
gpus-per-node = "gres"
cpus-per-node = "cpus-per-task"
memory-per-node = "mem"
exclusive = "exclusive"

[targets.rosi.slurm.srun]
ntasks-per-node = 1
cpu-bind = "none"

[targets.rosi.slurm.srun.mapping]
nodes = "nodes"
cpus-per-node = "cpus-per-task"

[targets.rosi.queues.gpu-v100]
partition = "gpu-v100-int"
account = "project123"
qos = "normal"
default-environment = "development"
default-time = "01:00:00"

[targets.rosi.queues.gpu-v100.limits]
time = "12:00:00"
nodes = 2
gpus-per-node = 4
cpus-per-node = 48
mem-per-node = "300000M"

[targets.rosi.queues.gpu-v100.node]
cpus = 48
gpus = 4
memory = "300000M"

[targets.rosi.queues.gpu-v100.environments.development]
architecture = "x86_64"
root_mode = "fakeroot"
host_key_sha256 = "{PIN_A}"
gpus-per-node = 1
walltime = "02:00:00"

[targets.rosi.queues.gpu-v100.environments.benchmark]
architecture = "x86_64"
build-location = "compute"
host_key_sha256 = "{PIN_B}"
gpus-per-node = 4
walltime = "04:00:00"

[targets.rosi.queues.gpu-h100]
partition = "gpu-h100"
account = "project123"
qos = "normal"
default-environment = "development"
default-time = "00:30:00"

[targets.rosi.queues.gpu-h100.limits]
time = "04:00:00"
nodes = 1
gpus-per-node = 8
cpus-per-node = 128
mem-per-node = "1024000M"

[targets.rosi.queues.gpu-h100.node]
cpus = 128
gpus = 8
memory = "1024000M"

[targets.rosi.queues.gpu-h100.environments.development]
architecture = "x86_64"
build-location = "compute"
host_key_sha256 = "{PIN_C}"
gpus-per-node = 2
walltime = "01:00:00"

[targets.rosi.queues.gpu-stub]

[clients.alpaka]
token = "alpaka-token"
label = "Alpaka development"

[clients.alpaka.access.rosi]
max-jobs = 2

[clients.alpaka.access.rosi.queues.gpu-v100]
environments = ["development", "benchmark"]
max-jobs = 2

[clients.alpaka.access.rosi.queues.gpu-h100]
environments = ["development"]
max-jobs = 1

[clients.ci]
token = "ci-token"
label = "Restricted CI"

[clients.ci.access.rosi]
max-jobs = 2
"""

PRESETS_TOML = """\
[presets.rosi-base]
target = "rosi"
queue = "gpu-v100"
environment = "development"
slurm.sbatch.time = "02:00:00"

[presets.rosi-short]
inherits = "rosi-base"
slurm.sbatch.time = "00:30:00"
allocation.nodes = 1
allocation.gpus-per-node = 1

[presets.rosi-scaling]
inherits = "rosi-base"
slurm.sbatch.time = "01:00:00"

[presets.rosi-benchmark]
target = "rosi"
queue = "gpu-v100"
environment = "benchmark"
allocation.nodes = 1
allocation.gpus-per-node = 4
slurm.sbatch.time = "06:00:00"

[presets."rosi.quick"]
target = "rosi"
slurm.sbatch.time = "00:15:00"
"""

GRANTS_TOML = """\
[clients.alpaka.presets.rosi-short]
max-jobs = 1

[clients.alpaka.presets.rosi-scaling]
max-jobs = 2

[clients.alpaka.presets.rosi-benchmark]
max-jobs = 1

[clients.alpaka.presets."rosi.quick"]
max-jobs = 1

[clients.ci.presets.rosi-short]
max-jobs = 1

[clients.ci.presets.rosi-benchmark]
max-jobs = 1
"""

FULL_TOML = BASE_TOML + "\n" + PRESETS_TOML + "\n" + GRANTS_TOML


def _raw() -> dict:
    return copy.deepcopy(tomllib.loads(FULL_TOML))


def _base_no_presets_raw() -> dict:
    return copy.deepcopy(tomllib.loads(BASE_TOML))


def _write(tmp_path: Path, name: str, text: str) -> Path:
    path = tmp_path / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    return path


def _with_presets(presets_toml: str) -> dict:
    raw = _base_no_presets_raw()
    raw["presets"] = tomllib.loads(presets_toml).get("presets", {})
    return raw


def _with_client_presets(client_presets_toml: str) -> dict:
    raw = _with_presets(
        """\
        [presets.rosi-base]
        target = "rosi"
        queue = "gpu-v100"
        environment = "development"
        slurm.sbatch.time = "02:00:00"

        [presets.rosi-short]
        inherits = "rosi-base"
        slurm.sbatch.time = "00:30:00"
        """
    )
    parsed = tomllib.loads(textwrap.dedent(client_presets_toml))
    for client_id, table in parsed.get("clients", {}).items():
        raw.setdefault("clients", {}).setdefault(client_id, {}).update(table)
    return raw


# ---------------------------------------------------------------------------
# P01: combined design examples, no-preset compat, empty outer tables
# ---------------------------------------------------------------------------


def test_p01_combined_design_examples_load_and_store_definitions_and_grants():
    config = parse_config(_raw())
    assert config.config_version == 2
    assert isinstance(config.preset_definitions, MappingProxyType)
    assert list(config.preset_definitions) == [
        "rosi-base",
        "rosi-benchmark",
        "rosi-scaling",
        "rosi-short",
        "rosi.quick",
    ]
    base = config.preset_definitions["rosi-base"]
    assert base.alias == "rosi-base"
    assert base.target == "rosi"
    assert base.inherits is None
    assert dict(base.explicit_locks) == {
        "environment": "development",
        "queue": "gpu-v100",
        "slurm.sbatch.time": 120,
    }
    assert base.source_path == "presets.rosi-base"
    short = config.preset_definitions["rosi-short"]
    assert short.target is None and short.inherits == "rosi-base"
    assert dict(short.explicit_locks) == {
        "allocation.gpus-per-node": 1,
        "allocation.nodes": 1,
        "slurm.sbatch.time": 30,
    }
    assert config.preset_definitions["rosi.quick"].alias == "rosi.quick"
    assert config.preset_definitions["rosi.quick"].source_path == (
        "presets.rosi.quick"
    )

    ci = config.clients["ci"]
    assert isinstance(ci.preset_grants, MappingProxyType)
    assert list(ci.preset_grants) == ["rosi-benchmark", "rosi-short"]
    assert ci.preset_grants["rosi-short"].max_jobs == 1
    assert ci.preset_grants["rosi-short"].client_id == "ci"
    assert ci.preset_grants["rosi-short"].alias == "rosi-short"
    assert ci.preset_grants["rosi-short"].source_path == (
        "clients.ci.presets.rosi-short"
    )
    assert ci.targets == ("rosi",)
    # Physical anchor alone grants no runnable queue or direct queue access.
    ci_policy = config.policy_snapshot.clients["ci"]
    assert ci_policy.access["rosi"].queues == {}
    assert ci_policy.access["rosi"].max_jobs == 2

    alpaka = config.clients["alpaka"]
    assert set(alpaka.preset_grants) == {
        "rosi-benchmark",
        "rosi.quick",
        "rosi-scaling",
        "rosi-short",
    }
    quick = alpaka.preset_grants["rosi.quick"]
    assert quick.max_jobs == 1
    assert quick.source_path == "clients.alpaka.presets.rosi.quick"
    assert "rosi-base" not in alpaka.preset_grants
    # The parent is a definition, not an implicit grant.
    assert "rosi-base" not in config.clients["ci"].preset_grants
    # Secret values stay hashed/redacted in config fields.
    assert config.clients["ci"].token_sha256.startswith("sha256:")
    assert config.clients["ci"].token_sha256 != "ci-token"


def test_p01_empty_outer_presets_tables_are_noops_and_keep_no_preset_identity():
    absent = parse_config(_base_no_presets_raw())
    raw = _base_no_presets_raw()
    raw["presets"] = {}
    raw["clients"]["ci"]["presets"] = {}
    raw["clients"]["alpaka"]["presets"] = {}
    empty = parse_config(raw)
    assert dict(empty.preset_definitions) == {}
    assert dict(absent.preset_definitions) == {}
    assert all(not c.preset_grants for c in empty.clients.values())
    assert all(not c.preset_grants for c in absent.clients.values())
    assert empty.policy_snapshot.revision == absent.policy_snapshot.revision
    assert empty.clients["ci"].targets == absent.clients["ci"].targets

    # A plain v2 config with no preset tables is unchanged and keeps config v1
    # rejections/dispatch intact.
    no_preset = parse_config(_base_no_presets_raw())
    assert no_preset.preset_definitions == {}
    assert no_preset.policy_snapshot.revision == absent.policy_snapshot.revision


@pytest.mark.parametrize(
    ("text", "fragment"),
    [
        ("[presets.empty]\n", "presets.empty"),
        (
            """
            [presets.bad]
            target = "rosi"
            limits = 4
            """,
            "limits",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            node.gpus = 2
            """,
            "node.gpus",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            partition = "other"
            """,
            "partition",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            account = "other"
            """,
            "account",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            qos = "debug"
            """,
            "qos",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            stages = {}
            """,
            "stages",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            routes = {}
            """,
            "routes",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            pool = "other"
            """,
            "pool",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            ssh = {}
            """,
            "ssh",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            image = "docker://other"
            """,
            "image",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            provision-env = []
            """,
            "provision-env",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            commands = []
            """,
            "commands",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            hooks = {}
            """,
            "hooks",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            runtime = "docker"
            """,
            "runtime",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            default-preset = "x"
            """,
            "default-preset",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            bindings = {}
            """,
            "bindings",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            preset = "x"
            """,
            "preset",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            presets = {}
            """,
            "presets",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            [presets.bad.allocation]
            limits = {}
            """,
            "limits",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            [presets.bad.slurm]
            limits = {}
            """,
            "limits",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            slurm.sbatch.wrap = "bash"
            """,
            "slurm.sbatch.wrap",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            slurm.sbatch.partition = "other"
            """,
            "slurm.sbatch.partition",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            slurm.sbatch.gres = "gpu:1"
            """,
            "slurm.sbatch.gres",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            slurm.srun.options = {}
            """,
            "slurm.srun",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            "slurm.sbatch.time" = "01:00:00"
            """,
            "slurm.sbatch.time",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            "allocation.nodes" = 1
            """,
            "allocation.nodes",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            allocation.nodes = true
            """,
            "allocation.nodes",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            allocation.nodes = 1.0
            """,
            "allocation.nodes",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            allocation.nodes = "1"
            """,
            "allocation.nodes",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            allocation.gpus-per-node = false
            """,
            "allocation.gpus-per-node",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            allocation.cpus-per-node = 0
            """,
            "allocation.cpus-per-node",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            allocation.mem-per-node = "0.5M"
            """,
            "allocation.mem-per-node",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            allocation.mem-per-node = "512K"
            """,
            "allocation.mem-per-node",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            slurm.sbatch.time = "00:00:30"
            """,
            "slurm.sbatch.time",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            slurm.sbatch.time = "00:30"
            """,
            "slurm.sbatch.time",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            slurm.sbatch.time = "UNLIMITED"
            """,
            "slurm.sbatch.time",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            slurm.sbatch.time = 30
            """,
            "slurm.sbatch.time",
        ),
        (
            """
            [presets.bad]
            target = "missing"
            """,
            "presets.bad.target",
        ),
        (
            """
            [presets.bad]
            target = "bad/target"
            """,
            "presets.bad.target",
        ),
        (
            """
            [presets."bad*"]
            target = "rosi"
            """,
            "bad*",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            inherits = "rosi-base"
            """,
            "mutually exclusive",
        ),
        (
            """
            [presets.rosi-base]
            target = "rosi"
            [presets.bad]
            """,
            "presets.bad",
        ),
        (
            """
            [presets.bad]
            inherits = "missing"
            """,
            "presets.bad.inherits",
        ),
        (
            """
            [presets.rosi]
            target = "rosi"
            """,
            "collides",
        ),
        (
            """
            [presets.""]
            target = "rosi"
            """,
            "non-empty",
        ),
        (
            """
            [presets.rosi.quick]
            target = "rosi"
            """,
            "presets.rosi",
        ),
    ],
)
def test_p01_p03_definition_schema_and_forbidden_keys_rejected(text, fragment):
    raw = _with_presets(textwrap.dedent(text))
    with pytest.raises(ConfigError) as excinfo:
        parse_config(raw)
    assert fragment in str(excinfo.value)


def test_p01_legacy_request_and_v1_preset_tables_rejected():
    # Config v2 keeps rejecting the old queue/target/client preset selectors.
    for where, key in (
        ("queue", "presets"),
        ("queue", "default-preset"),
        ("queue", "bindings"),
        ("target", "presets"),
        ("target", "default-preset"),
        ("target", "bindings"),
    ):
        raw = _base_no_presets_raw()
        if where == "queue":
            raw["targets"]["rosi"]["queues"]["gpu-v100"][key] = {}
        else:
            raw["targets"]["rosi"][key] = {}
        with pytest.raises(ConfigError):
            parse_config(raw)

    # Versionless legacy configs, including preset tables, are rejected.
    v1 = {
        "server": {"listen": "127.0.0.1", "port": 2222},
        "auth": {},
        "targets": {
            "hal": {
                "transport": "direct",
                "remote_host": "127.0.0.1",
                "remote_port": 2222,
                "user": "agent",
                "host_key_sha256": PIN_A,
                "native_access": True,
            }
        },
        "clients": {"alpaka": {"token": "secret", "targets": ["hal"]}},
    }
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(copy.deepcopy(v1))
    bad = copy.deepcopy(v1)
    bad["presets"] = {"rosi": {"target": "hal"}}
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(bad)
    bad = copy.deepcopy(v1)
    bad["clients"]["alpaka"]["presets"] = {"short": {"max-jobs": 1}}
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(bad)


def test_p01_presets_and_grants_require_mapping_tables():
    for bad in ("bad", [], 1, True):
        raw = _base_no_presets_raw()
        raw["presets"] = bad
        with pytest.raises(ConfigError):
            parse_config(raw)
    for bad in ("bad", [], 1, True):
        raw = _base_no_presets_raw()
        raw["clients"]["ci"]["presets"] = bad
        with pytest.raises(ConfigError):
            parse_config(raw)
    raw = _with_client_presets(
        """\
        [clients.alpaka.presets.rosi-short]
        max-jobs = "one"
        """
    )
    with pytest.raises(ConfigError, match="max-jobs"):
        parse_config(raw)
    # Unquoted dotted grant table is nested tables, not a literal alias.
    raw = _with_client_presets(
        """\
        [clients.alpaka.presets.rosi.quick]
        max-jobs = 1
        """
    )
    with pytest.raises(ConfigError):
        parse_config(raw)


# ---------------------------------------------------------------------------
# P02: graph, dotted names, empty tables and includes
# ---------------------------------------------------------------------------


def test_p02_forward_reference_child_override_siblings_and_dotted_names():
    raw = _with_presets(
        """\
        [presets.child]
        inherits = "parent"
        slurm.sbatch.time = "00:30:00"

        [presets.parent]
        target = "rosi"
        queue = "gpu-v100"
        environment = "development"
        slurm.sbatch.time = "02:00:00"
        allocation.nodes = 1

        [presets.sibling]
        inherits = "parent"
        allocation.gpus-per-node = 2

        [presets."rosi.quick"]
        target = "rosi"
        queue = "gpu-v100"
        environment = "benchmark"
        allocation.gpus-per-node = 4
        slurm.sbatch.time = "06:00:00"
        """
    )
    config = parse_config(raw)
    defs = config.preset_definitions
    assert defs["child"].inherits == "parent"
    assert defs["parent"].target == "rosi"
    assert defs["sibling"].explicit_locks == {
        "allocation.gpus-per-node": 2,
    }
    # Definition objects keep only explicit locks; resolution merges parents
    # without mutating or sharing child/sibling lock maps.
    assert dict(defs["parent"].explicit_locks) == {
        "allocation.nodes": 1,
        "environment": "development",
        "queue": "gpu-v100",
        "slurm.sbatch.time": 120,
    }
    assert "allocation.gpus-per-node" not in defs["parent"].explicit_locks
    assert defs["rosi.quick"].alias == "rosi.quick"
    # Definitions never create automatic grants for any client.
    assert all(not client.preset_grants for client in config.clients.values())


def test_p02_cycle_depth_unknown_parent_and_queue_change_without_environment_rejected():
    cases = [
        (
            """\
            [presets.a]
            inherits = "a"
            """,
            "cycle",
        ),
        (
            """\
            [presets.a]
            inherits = "b"
            [presets.b]
            inherits = "a"
            """,
            "cycle",
        ),
        (
            """\
            [presets.a]
            inherits = "missing"
            """,
            "unknown preset alias",
        ),
        (
            """\
            [presets.base]
            target = "rosi"
            queue = "gpu-v100"
            environment = "development"
            [presets.child]
            inherits = "base"
            queue = "gpu-h100"
            """,
            "explicit environment",
        ),
        (
            """\
            [presets.bad]
            target = "rosi"
            environment = "development"
            """,
            "fixed queue",
        ),
        (
            """\
            [presets.bad]
            target = "rosi"
            queue = "gpu-stub"
            environment = "development"
            """,
            "stub queue",
        ),
        (
            """\
            [presets.bad]
            target = "rosi"
            queue = "gpu-v100"
            environment = "foreign"
            """,
            "environment",
        ),
        (
            """\
            [presets.bad]
            target = "rosi"
            queue = "missing"
            """,
            "unknown queue",
        ),
        (
            """\
            [presets.bad]
            target = "rosi"
            queue = "gpu-v100"
            environment = "development"
            slurm.sbatch.time = "13:00:00"
            """,
            "time",
        ),
        (
            """\
            [presets.bad]
            target = "rosi"
            queue = "gpu-v100"
            environment = "development"
            allocation.nodes = 3
            """,
            "node",
        ),
        (
            """\
            [presets.bad]
            target = "rosi"
            queue = "gpu-v100"
            environment = "development"
            allocation.gpus-per-node = 5
            """,
            "gpus-per-node",
        ),
        (
            """\
            [presets.bad]
            target = "rosi"
            queue = "gpu-v100"
            environment = "development"
            allocation.gpus-per-node = 0
            """,
            "gpus-per-node",
        ),
        (
            """\
            [presets.bad]
            target = "rosi"
            queue = "gpu-v100"
            environment = "development"
            allocation.mode = "full"
            """,
            "mode",
        ),
    ]
    for text, fragment in cases:
        raw = _with_presets(text)
        with pytest.raises(ConfigError) as excinfo:
            parse_config(raw)
        assert fragment.lower() in str(excinfo.value).lower(), (
            fragment,
            str(excinfo.value),
        )

    # Queue change with an explicit replacement environment is valid.
    raw = _with_presets(
        """\
        [presets.base]
        target = "rosi"
        queue = "gpu-v100"
        environment = "development"
        [presets.child]
        inherits = "base"
        queue = "gpu-h100"
        environment = "development"
        """
    )
    assert parse_config(raw).preset_definitions["child"].inherits == "base"


def test_p02_depth_16_definition_chain_accepted_and_17_rejected():
    def chain(depth: int) -> str:
        lines = [
            "[presets.p1]\n"
            'target = "rosi"\n'
            'queue = "gpu-v100"\n'
            'environment = "development"\n'
        ]
        for i in range(2, depth + 1):
            lines.append(
                f'[presets.p{i}]\ninherits = "p{i - 1}"\n'
            )
        return "".join(lines)

    config = parse_config(_with_presets(chain(16)))
    assert len(config.preset_definitions) == 16
    with pytest.raises(ConfigError, match="depth"):
        parse_config(_with_presets(chain(17)))


def test_p02_unquoted_nested_alias_tables_rejected_quoted_accepted():
    quoted = _with_presets(
        """\
        [presets."rosi.quick"]
        target = "rosi"
        slurm.sbatch.time = "00:15:00"
        """
    )
    assert parse_config(quoted).preset_definitions["rosi.quick"].alias == (
        "rosi.quick"
    )
    unquoted = _with_presets(
        """\
        [presets.rosi.quick]
        target = "rosi"
        slurm.sbatch.time = "00:15:00"
        """
    )
    assert "rosi" in unquoted["presets"]
    with pytest.raises(ConfigError):
        parse_config(unquoted)


def test_p02_empty_definition_and_grant_tables_survive_include_merge(tmp_path: Path):
    # Empty outer tables are no-ops across includes.
    entry = _write(
        tmp_path,
        "gateway.toml",
        BASE_TOML.replace(
            "config-version = 2\n",
            'config-version = 2\ninclude = ["empty.toml"]\n',
            1,
        ),
    )
    _write(
        tmp_path,
        "empty.toml",
        "[presets]\n\n[clients.ci.presets]\n",
    )
    config = load_config(entry)
    assert dict(config.preset_definitions) == {}
    assert dict(config.clients["ci"].preset_grants) == {}
    assert config.raw["presets"] == {}
    assert config.raw["clients"]["ci"]["presets"] == {}

    # Empty alias definition survives flattening and fails strict validation.
    entry.write_text(
        BASE_TOML.replace(
            "config-version = 2\n",
            'config-version = 2\ninclude = ["empty-def.toml"]\n',
            1,
        )
    )
    _write(tmp_path, "empty-def.toml", "[presets.empty]\n")
    with pytest.raises(ConfigError, match="presets.empty"):
        load_config(entry)

    # Empty client grant survives flattening and fails missing max-jobs.
    entry.write_text(
        BASE_TOML.replace(
            "config-version = 2\n",
            'config-version = 2\ninclude = ["empty-grant.toml"]\n',
            1,
        )
    )
    _write(
        tmp_path,
        "empty-grant.toml",
        '[clients.ci.access]\n[clients.ci.presets.rosi-short]\n',
    )
    with pytest.raises(ConfigError, match="max-jobs"):
        load_config(entry)


def test_p02_include_presets_roundtrip_and_duplicate_alias_or_leaf_rejected(tmp_path: Path):
    base = BASE_TOML.replace(
        "config-version = 2\n",
        'config-version = 2\ninclude = ["presets.toml", "grants.toml"]\n',
        1,
    )
    entry = _write(tmp_path, "gateway.toml", base)
    _write(tmp_path, "presets.toml", PRESETS_TOML)
    _write(tmp_path, "grants.toml", GRANTS_TOML)
    config = load_config(entry)
    assert list(config.preset_definitions) == [
        "rosi-base",
        "rosi-benchmark",
        "rosi-scaling",
        "rosi-short",
        "rosi.quick",
    ]
    assert config.clients["ci"].preset_grants["rosi-short"].max_jobs == 1
    assert config.raw["presets"]["rosi-short"]["inherits"] == "rosi-base"
    assert config.include_paths == (
        str((tmp_path / "presets.toml").resolve()),
        str((tmp_path / "grants.toml").resolve()),
    )
    # Raw flatten preserves quoted literal aliases as one key, not nested.
    merged, _, sources = _load_toml_files(entry)
    assert any(
        leaf[:2] == ("presets", "rosi.quick") for leaf in sources
    )

    # Duplicate alias split across files is a collision, even with disjoint
    # leaves or one empty declaration.
    _write(tmp_path, "dup.toml", '[presets.rosi-short]\nallocation.nodes = 2\n')
    entry.write_text(
        BASE_TOML.replace(
            "config-version = 2\n",
            'config-version = 2\ninclude = ["presets.toml", "dup.toml"]\n',
            1,
        )
    )
    with pytest.raises(ConfigError, match="duplicate preset alias"):
        load_config(entry)

    entry.write_text(
        BASE_TOML.replace(
            "config-version = 2\n",
            'config-version = 2\ninclude = ["empty-foo.toml", "foo-def.toml"]\n',
            1,
        )
    )
    _write(tmp_path, "empty-foo.toml", "[presets.foo]\n")
    _write(
        tmp_path,
        "foo-def.toml",
        '[presets.foo]\ntarget = "rosi"\n',
    )
    with pytest.raises(ConfigError, match="duplicate preset alias"):
        load_config(entry)

    # Duplicate grant alias across files is also rejected.
    entry.write_text(
        BASE_TOML.replace(
            "config-version = 2\n",
            'config-version = 2\ninclude = ["presets.toml", "g1.toml", "g2.toml"]\n',
            1,
        )
    )
    _write(
        tmp_path,
        "g1.toml",
        "[clients.ci.presets.rosi-short]\nmax-jobs = 1\n",
    )
    _write(
        tmp_path,
        "g2.toml",
        "[clients.ci.presets.rosi-short]\nmax-jobs = 1\n",
    )
    with pytest.raises(ConfigError, match="duplicate preset alias"):
        load_config(entry)


# ---------------------------------------------------------------------------
# P03/P04/P05: grants, anchors, max-jobs, direct intersections
# ---------------------------------------------------------------------------


def test_p05_valid_grants_with_anchor_ceiling_and_dotted_alias():
    config = parse_config(_raw())
    alpaka = config.clients["alpaka"]
    assert alpaka.preset_grants["rosi-short"].max_jobs == 1
    assert alpaka.preset_grants["rosi-scaling"].max_jobs == 2
    assert alpaka.preset_grants["rosi.quick"].max_jobs == 1
    ci = config.clients["ci"]
    assert ci.preset_grants["rosi-short"].max_jobs == 1
    assert ci.preset_grants["rosi-benchmark"].max_jobs == 1

    # Anchor omitting max-jobs defaults to one for grant bounds.
    raw = _with_client_presets(
        """\
        [clients.newci]
        token = "newci-token"
        [clients.newci.access.rosi]
        [clients.newci.presets.rosi-short]
        max-jobs = 1
        """
    )
    cfg = parse_config(raw)
    assert cfg.clients["newci"].preset_grants["rosi-short"].max_jobs == 1
    raw["clients"]["newci"]["presets"]["rosi-short"]["max-jobs"] = 2
    with pytest.raises(ConfigError, match="max-jobs"):
        parse_config(raw)


def test_p05_grant_rejections_missing_anchor_unknown_alias_max_jobs_and_conflicts():
    base = _with_presets(
        """\
        [presets.fixed]
        target = "rosi"
        queue = "gpu-v100"
        environment = "benchmark"
        allocation.gpus-per-node = 4
        slurm.sbatch.time = "06:00:00"

        [presets.open]
        target = "rosi"
        slurm.sbatch.time = "00:15:00"
        """
    )

    def add_client(table: dict, access: dict | None = None) -> dict:
        raw = copy.deepcopy(base)
        client = {"token": "c-token", "presets": table}
        if access is not None:
            client["access"] = access
        raw["clients"]["newcl"] = client
        return raw

    good_access = {"rosi": {"max-jobs": 2}}

    # Missing anchor table (client has an empty access table) is rejected.
    with pytest.raises(ConfigError, match="access.rosi"):
        parse_config(add_client({"fixed": {"max-jobs": 1}}, access={}))
    # Missing access key entirely still fails schema.
    with pytest.raises(ConfigError, match="access"):
        parse_config(add_client({"fixed": {"max-jobs": 1}}, access=None))
    # Anchor with target but max-jobs = 0 cannot back a positive grant.
    with pytest.raises(ConfigError, match="max-jobs"):
        parse_config(
            add_client(
                {"fixed": {"max-jobs": 1}},
                access={"rosi": {"max-jobs": 0}},
            )
        )
    # Unknown alias.
    with pytest.raises(ConfigError, match="unknown preset alias"):
        parse_config(add_client({"missing": {"max-jobs": 1}}, access=good_access))
    # max-jobs schema: missing, zero, negative, bool, float, string, too big.
    for bad in (
        {},
        {"max-jobs": 0},
        {"max-jobs": -1},
        {"max-jobs": True},
        {"max-jobs": 1.0},
        {"max-jobs": "1"},
        {"max-jobs": 1, "extra": 2},
        {"max-jobs": 1, "limits": 1},
    ):
        with pytest.raises(ConfigError):
            parse_config(add_client({"fixed": bad}, access=good_access))
    # max-jobs greater than the anchor ceiling.
    with pytest.raises(ConfigError, match="max-jobs"):
        parse_config(add_client({"fixed": {"max-jobs": 3}}, access=good_access))
    # Open alias with anchor but no direct queue grants has no authorized pair.
    with pytest.raises(ConfigError):
        parse_config(add_client({"open": {"max-jobs": 1}}, access=good_access))
    # Fixed pair contradicting an explicit direct queue entry is rejected.
    with pytest.raises(ConfigError, match="contradicts"):
        parse_config(
            add_client(
                {"fixed": {"max-jobs": 1}},
                access={
                    "rosi": {
                        "max-jobs": 2,
                        "queues": {
                            "gpu-v100": {
                                "environments": ["development"],
                                "max-jobs": 1,
                            }
                        },
                    }
                },
            )
        )
    # A direct entry for another queue is not a contradiction.
    ok = parse_config(
        add_client(
            {"fixed": {"max-jobs": 1}},
            access={
                "rosi": {
                    "max-jobs": 2,
                    "queues": {
                        "gpu-h100": {
                            "environments": ["development"],
                            "max-jobs": 1,
                        }
                    },
                }
            },
        )
    )
    assert ok.clients["newcl"].preset_grants["fixed"].max_jobs == 1
    # A direct entry for the same queue including the environment is valid.
    ok = parse_config(
        add_client(
            {"fixed": {"max-jobs": 1}},
            access={
                "rosi": {
                    "max-jobs": 2,
                    "queues": {
                        "gpu-v100": {
                            "environments": ["benchmark"],
                            "max-jobs": 1,
                        }
                    },
                }
            },
        )
    )
    assert ok.clients["newcl"].preset_grants["fixed"].max_jobs == 1


def test_p05_admin_flag_grants_full_queue_access_but_presets_stay_explicit():
    raw = _with_presets(
        """\
        [presets.short]
        target = "rosi"
        queue = "gpu-v100"
        environment = "development"
        slurm.sbatch.time = "00:30:00"
        """
    )
    raw["clients"]["admin_only"] = {
        "token": "admin-token",
        "admin": True,
        "access": {},
    }
    # Without an explicit preset grant admin gets no preset-alias rights, but
    # the synthesized effective access tree covers every configured queue.
    cfg = parse_config(raw)
    admin_client = cfg.clients["admin_only"]
    assert admin_client.admin is True
    assert dict(admin_client.preset_grants) == {}
    target_access = admin_client.slurm_policy.access["rosi"]
    assert target_access.max_jobs == MAX_POLICY_COUNT
    assert set(target_access.queues) == {"gpu-v100", "gpu-h100", "gpu-stub"}
    assert set(target_access.queues["gpu-v100"].environments) == {
        "development",
        "benchmark",
    }
    # A preset grant may anchor on the admin's implicit full target budget;
    # explicit access entries never narrow it.
    raw["clients"]["admin_only"]["access"] = {"rosi": {"max-jobs": 2}}
    raw["clients"]["admin_only"]["presets"] = {"short": {"max-jobs": 1}}
    cfg = parse_config(raw)
    assert cfg.clients["admin_only"].admin is True
    assert cfg.clients["admin_only"].preset_grants["short"].max_jobs == 1
    full_access = cfg.clients["admin_only"].slurm_policy.access["rosi"]
    assert full_access.max_jobs == MAX_POLICY_COUNT
    assert full_access.queues["gpu-v100"].max_jobs == MAX_POLICY_COUNT
    assert set(full_access.queues["gpu-v100"].environments) == {
        "development",
        "benchmark",
    }


def test_queue_limits_nested_schema_is_consumed_by_preset_validation():
    raw = _raw()
    queue = raw["targets"]["rosi"]["queues"]["gpu-v100"]
    queue["limits"] = {
        "nodes": 2,
        "time": "12:00:00",
        "gpus-per-node": 4,
        "cpus-per-node": 48,
        "mem-per-node": "300000M",
    }
    # Keep standalone environment defaults within the tightened ceiling so the
    # failure below comes from preset lock validation, not environment defaults.
    for environment in ("development", "benchmark"):
        queue["environments"][environment]["walltime"] = "00:15:00"
    cfg = parse_config(copy.deepcopy(raw))
    assert cfg.preset_definitions["rosi-short"].explicit_locks[
        "slurm.sbatch.time"
    ] == 30
    # Tightening the queue ceiling invalidates inherited locks at load time.
    tightened = copy.deepcopy(raw)
    tightened["targets"]["rosi"]["queues"]["gpu-v100"]["default-time"] = "00:10:00"
    tightened["targets"]["rosi"]["queues"]["gpu-v100"]["limits"]["time"] = "00:20:00"
    with pytest.raises(ConfigError) as excinfo:
        parse_config(tightened)
    assert "presets.rosi-base" in str(excinfo.value)


def test_p02_alias_collides_with_dotted_environment_selector_name():
    raw = {
        CONFIG_VERSION_KEY: 2,
        "targets": {
            "host": {
                "ssh_targets": ["host"],
                "user": "agent",
                "client_key": "/tmp/operator-key",
                "host_key_check": "on",
                "home_base": "/srv/homes",
                "container": {
                    "runtime": "docker",
                    "storage-root": "/srv/computemcp",
                    "image": "ubuntu:24.04",
                    "gpus": ["nvidia"],
                },
                "bundle": {"source": "computemcp-container"},
                "environments": {"a": {}, "b": {}},
            }
        },
        "clients": {
            "one": {
                "token": "one-token",
                "access": {"host.a": {"max-jobs": 1}},
            }
        },
        "presets": {"host.a": {"target": "host"}},
    }
    with pytest.raises(ConfigError, match="collides"):
        parse_config(raw)


# ---------------------------------------------------------------------------
# Writers, pins, round-trip preservation
# ---------------------------------------------------------------------------


def _file_config(tmp_path: Path) -> Path:
    _write(
        tmp_path,
        "tokens.toml",
        "[tokens]\n"
        'newci = "newci-token"\n'
        'badclient = "badclient-token"\n'
        'plainci = "plainci-token"\n',
    )
    path = _write(tmp_path, "gateway.toml", "# operator comment\n" + FULL_TOML)
    return path


def test_p12_append_client_v2_presets_render_validate_and_preserve(tmp_path: Path):
    path = _file_config(tmp_path)
    original = path.read_text()
    append_client(
        path,
        "newci",
        label="New CI",
        access={
            "rosi": {
                "max-jobs": 2,
                "queues": {
                    "gpu-v100": {
                        "environments": ["development"],
                        "max-jobs": 1,
                    }
                },
            }
        },
        presets={
            "rosi-short": {"max-jobs": 1},
            "rosi.quick": {"max-jobs": 1},
        },
    )
    text = path.read_text()
    assert text.startswith(original)
    assert '[clients.newci.presets."rosi.quick"]' in text
    assert "[clients.newci.presets.rosi-short]" in text
    assert "max-jobs = 1" in text
    reloaded = load_config(path)
    assert reloaded.clients["newci"].preset_grants["rosi-short"].max_jobs == 1
    assert reloaded.clients["newci"].preset_grants["rosi.quick"].max_jobs == 1
    # Existing preset definitions and grants were preserved untouched.
    assert dict(reloaded.clients["ci"].preset_grants) == {
        "rosi-benchmark": reloaded.clients["ci"].preset_grants["rosi-benchmark"],
        "rosi-short": reloaded.clients["ci"].preset_grants["rosi-short"],
    }
    assert reloaded.preset_definitions["rosi-short"].definition_digest == (
        parse_config(_raw()).preset_definitions["rosi-short"].definition_digest
    )

    after_valid = path.read_text()
    # Invalid preset writers roll back the appended block atomically.
    invalid_calls = [
        {"presets": {"unknown": {"max-jobs": 1}}},
        {"presets": {"rosi-short": {}}},
        {"presets": {"rosi-short": {"max-jobs": 0}}},
        {"presets": {"rosi-short": {"max-jobs": 1, "extra": 1}}},
        {"presets": {"rosi-short": {"max-jobs": 1, "max_jobs": 1}}},
        {"presets": {"rosi-short": {"max-jobs": 3}}},
        {"access": {}, "presets": {"rosi-short": {"max-jobs": 1}}},
        {"presets": ["bad"]},
    ]
    for kwargs in invalid_calls:
        call = {
            "label": "Bad",
            "access": {"rosi": {"max-jobs": 2}},
        }
        call.update(kwargs)
        with pytest.raises(ConfigError):
            append_client(path, "badclient", **call)
        assert path.read_text() == after_valid
        assert "badclient" not in path.read_text()

    # Appending without presets neither synthesizes nor drops existing grants.
    append_client(
        path,
        "plainci",
        access={"rosi": {"max-jobs": 1}},
    )
    final = load_config(path)
    assert dict(final.clients["plainci"].preset_grants) == {}
    assert set(final.clients["newci"].preset_grants) == {
        "rosi.quick",
        "rosi-short",
    }
    assert set(final.clients["ci"].preset_grants) == {
        "rosi-benchmark",
        "rosi-short",
    }


def test_p12_append_client_v1_rejects_presets_and_preserves_file(tmp_path: Path):
    v1_text = (
        "[targets.hal]\ntransport = \"direct\"\nuser = \"agent\"\n"
        "[clients.c]\ntoken = \"c\"\ntargets = [\"hal\"]\n"
    )
    path = _write(tmp_path, "legacy.toml", v1_text)
    with pytest.raises(ConfigError, match="config-version = 2"):
        append_client(
            path,
            "new",
            access={"hal": {}},
            presets={"short": {"max-jobs": 1}},
        )
    assert path.read_text() == v1_text
    with pytest.raises(TypeError):
        append_client(
            path,
            "new",
            ("hal",),
            presets={"short": {"max-jobs": 1}},
        )
    assert path.read_text() == v1_text


def test_p12_pin_writers_preserve_presets_comments_and_roundtrip(tmp_path: Path):
    text = FULL_TOML.replace('host_key_check = "on"', 'host_key_check = "accept-new"')
    text = "# operator comment\n" + text
    path = _write(tmp_path, "gateway.toml", text)
    config = load_config(path)
    definitions_before = dict(config.preset_definitions)
    ci_grants_before = dict(config.clients["ci"].preset_grants)
    original_revision = config.policy_snapshot.revision

    pinned = pin_host_key(config, config.targets["rosi"], PIN_A)
    assert pinned.targets["rosi"].host_key_sha256 == PIN_A
    assert dict(pinned.preset_definitions) == definitions_before
    assert dict(pinned.clients["ci"].preset_grants) == ci_grants_before
    pinned_text = path.read_text()
    assert "# operator comment" in pinned_text
    assert "[presets.rosi-short]" in pinned_text
    assert '[presets."rosi.quick"]' in pinned_text
    assert "[clients.ci.presets.rosi-short]" in pinned_text
    assert "rosi-base" in pinned_text
    reloaded = load_config(path)
    assert dict(reloaded.preset_definitions) == definitions_before
    assert reloaded.clients["ci"].preset_grants["rosi-short"].max_jobs == 1
    assert pinned.policy_snapshot is not None

    # Queue-local environment pin write-back preserves presets and comments
    # and reparses/validates them through parse_config.
    pin_text = FULL_TOML.replace(
        'host_key_check = "on"', 'host_key_check = "accept-new"'
    ).replace(
        f'host_key_sha256 = "{PIN_C}"\n', ""
    )
    pin_text = "# operator comment\n" + pin_text
    env_path = _write(tmp_path, "env-gateway.toml", pin_text)
    env_config = load_config(env_path)
    old_env_revision = env_config.policy_snapshot.revision
    env_pinned = pin_queue_environment_host_key(
        env_config, "rosi", "gpu-h100", "development", PIN_C
    )
    env_text = env_path.read_text()
    assert "# operator comment" in env_text
    assert "[presets.rosi-short]" in env_text
    assert "[clients.ci.presets.rosi-short]" in env_text
    assert dict(env_pinned.preset_definitions) == definitions_before
    assert (
        env_pinned.policy_snapshot.targets["rosi"]
        .queues["gpu-h100"]
        .environments["development"]
        .host_key_sha256
        == PIN_C
    )
    assert env_pinned.policy_snapshot.revision != old_env_revision
    env_reloaded = load_config(env_path)
    assert dict(env_reloaded.preset_definitions) == definitions_before
    assert set(env_reloaded.clients["ci"].preset_grants) == {
        "rosi-benchmark",
        "rosi-short",
    }
    # Pin paths never invent alias tables or write into preset tables.
    assert "presets.rosi-short.host_key_sha256" not in env_text


def test_p12_pin_writer_preserves_unknown_future_tables(tmp_path: Path):
    text = FULL_TOML.replace('host_key_check = "on"', 'host_key_check = "accept-new"')
    path = _write(tmp_path, "gateway.toml", text)
    config = load_config(path)
    # A later schema may add unrelated tables.  Once the parser accepts them,
    # the default pin writer must round-trip them without rewriting the file.
    path.write_text(text + '\n[future_extension]\nvalue = 1\n')
    merged, _, _ = _load_toml_files(path)
    config_with_future = replace(config, raw=merged)
    pinned = pin_host_key(
        config_with_future, config_with_future.targets["rosi"], PIN_A
    )
    parsed = tomllib.loads(path.read_text())
    assert parsed["future_extension"]["value"] == 1
    assert parsed["targets"]["rosi"]["host_key_sha256"] == PIN_A
    assert parsed["presets"]["rosi-short"]["inherits"] == "rosi-base"
    assert parsed["clients"]["ci"]["presets"]["rosi-short"]["max-jobs"] == 1
    assert dict(pinned.preset_definitions) == dict(config.preset_definitions)


def test_p12_append_include_preserves_presets_and_reverts_duplicate_alias(tmp_path: Path):
    path = _write(tmp_path, "gateway.toml", "# keep this comment\n" + BASE_TOML)
    _write(tmp_path, "extra.toml", PRESETS_TOML)
    append_include(path, "extra.toml")
    text_after_include = path.read_text()
    assert "# keep this comment" in text_after_include
    assert "include = [\"extra.toml\"]" in text_after_include
    config = load_config(path)
    assert list(config.preset_definitions) == [
        "rosi-base",
        "rosi-benchmark",
        "rosi-scaling",
        "rosi-short",
        "rosi.quick",
    ]
    assert "[presets.rosi-short]" not in text_after_include

    _write(
        tmp_path,
        "dup.toml",
        '[presets.rosi-short]\nallocation.nodes = 2\n',
    )
    before = path.read_text()
    with pytest.raises(ConfigError, match="duplicate preset alias"):
        append_include(path, "dup.toml")
    assert path.read_text() == before
    assert load_config(path).preset_definitions["rosi-short"].explicit_locks[
        "allocation.nodes"
    ] == 1
