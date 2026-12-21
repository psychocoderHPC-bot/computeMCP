# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Pure unit tests for locked preset definitions, graphs, digests and grants.

Covers the Task A P01-P05 pure core: closed leaf registry, strict v2 definition
and grant parsing, single-parent inheritance resolution, canonical lock/binding/
provenance digests, pure lock comparison helpers, immutable policy structures
and structural/reference/candidate policy validation.  No gateway, store,
transport, Slurm RPC or live cluster is involved.
"""

from __future__ import annotations

import textwrap
import tomllib
from dataclasses import FrozenInstanceError
from types import MappingProxyType, SimpleNamespace

import pytest

from compute_mcp.config import (
    ALLOCATION_MODES,
    MAX_POLICY_COUNT,
    AllocationConfig,
    ConfigError,
    TargetConfig,
    TransportConfig,
)
from compute_mcp.presets import (
    PRESET_LOCK_PATHS,
    PRESET_LOCKED_CODE,
    PRESET_MAX_INHERITANCE_DEPTH,
    PRESET_QUOTA_CODE,
    PRESET_REQUEST_LOCK_PATHS,
    PRESET_SCHEMA_VERSION,
    PRESET_LEAF_REGISTRY,
    PresetBinding,
    PresetDefinition,
    PresetGrant,
    PresetLeafSpec,
    PresetLockConflict,
    PresetPolicy,
    ResolvedPreset,
    ResolvedPresetPolicy,
    canonical_binding_payload,
    canonical_digest,
    canonical_path_for_override_key,
    compare_lock_value,
    grants_from_config,
    lock_digest_for,
    make_preset_binding,
    normalize_lock_value,
    override_key_for_lock_path,
    parse_client_preset_grants_v2,
    parse_preset_definitions_v2,
    preset_definition_digest,
    request_overrides_from_locks,
    resolve_preset_definitions,
    resolve_preset_policy,
    walltime_minutes_from_locks,
)
from compute_mcp.slurm_policy import (
    Association,
    ClientSlurmPolicy,
    NodeShape,
    QueueAccess,
    QueueEnvironment,
    QueueProfile,
    StubQueue,
    TargetAccess,
    TargetSlurmPolicy,
    _digest,
)

SHA_PREFIX = "sha256:"


def _parse(toml_text: str, *, targets: tuple[str, ...] = ("rosi",)):
    raw = tomllib.loads(textwrap.dedent(toml_text))
    return parse_preset_definitions_v2(
        raw.get("presets"), real_target_names=frozenset(targets)
    )


def _make_target_config(name: str = "rosi") -> TargetConfig:
    return TargetConfig(
        name=name,
        user="agent",
        transport=TransportConfig(
            kind="direct", remote_host="127.0.0.1", remote_port=2222
        ),
        host_key_sha256="SHA256:" + "A" * 43,
        home_base="/home",
    )


def _make_profile(
    name: str = "gpu-v100",
    *,
    environments: dict[str, QueueEnvironment] | None = None,
    max_nodes: int = 4,
    node_gpus: int = 4,
    max_gpus_per_node: int = 4,
    single_node_mode: str | None = None,
) -> QueueProfile:
    env_map = environments or {
        "development": QueueEnvironment(name="development", image="dev.sif")
    }
    return QueueProfile(
        name=name,
        partition=name,
        association=Association(
            account=None,
            use_site_account=True,
            qos=None,
            use_site_qos=True,
        ),
        node=NodeShape(cpus=24, gpus=node_gpus, memory_mib=378000),
        allocation=AllocationConfig(single_node=single_node_mode),
        stages={},
        max_nodes=max_nodes,
        max_gpus_per_node=max_gpus_per_node,
        max_cpus_per_node=24,
        max_mem_mib_per_node=378000,
        max_time_minutes=360,
        default_time_minutes=60,
        environments=env_map,
        default_environment=next(iter(env_map), None),
    )


def _make_snapshot(
    *,
    queues=None,
    access=None,
    config_version: int = 2,
):
    target_config = _make_target_config()
    if queues is None:
        queues = {"gpu-v100": _make_profile()}
    target_policy = TargetSlurmPolicy(
        default_queue=next(iter(queues), None), queues=queues
    )
    if access is None:
        access = {
            "ci": {"rosi": TargetAccess(max_jobs=2, queues={})},
        }
    clients = {
        client_id: ClientSlurmPolicy(access=dict(access_map))
        for client_id, access_map in access.items()
    }
    config_clients = {
        client_id: SimpleNamespace(client_id=client_id, preset_grants={})
        for client_id in clients
    }
    config = SimpleNamespace(
        targets={"rosi": target_config}, clients=config_clients
    )
    snapshot = SimpleNamespace(
        config=config,
        targets={"rosi": target_policy},
        clients=clients,
        config_version=config_version,
    )
    return snapshot, config_clients, target_policy


def _grant(client_id: str, alias: str, max_jobs: int = 1) -> PresetGrant:
    return PresetGrant(
        client_id=client_id,
        alias=alias,
        max_jobs=max_jobs,
        source_path=f"clients.{client_id}.presets.{alias}",
    )


# ---------------------------------------------------------------------------
# Registry / leaf parsers
# ---------------------------------------------------------------------------


def test_leaf_registry_is_closed_immutable_and_complete():
    expected = {
        "target",
        "queue",
        "environment",
        "allocation.nodes",
        "allocation.mode",
        "allocation.gpus-per-node",
        "allocation.cpus-per-node",
        "allocation.mem-per-node",
        "slurm.sbatch.time",
    }
    assert set(PRESET_LEAF_REGISTRY) == expected
    assert PRESET_LOCK_PATHS == expected - {"target"}
    assert PRESET_REQUEST_LOCK_PATHS == expected - {
        "target",
        "queue",
        "environment",
    }
    for path, spec in PRESET_LEAF_REGISTRY.items():
        assert isinstance(spec, PresetLeafSpec)
        assert spec.path == path
        assert spec.diagnostic_path == path
        assert callable(spec.parse)
        assert callable(spec.final_accessor)
        assert ".".join(spec.toml_parts) == path
    assert override_key_for_lock_path("allocation.nodes") == "nodes"
    assert override_key_for_lock_path("slurm.sbatch.time") == "walltime"
    assert canonical_path_for_override_key("mem-per-node") == (
        "allocation.mem-per-node"
    )
    with pytest.raises(TypeError):
        PRESET_LEAF_REGISTRY["extra"] = PRESET_LEAF_REGISTRY["target"]  # type: ignore[index]
    with pytest.raises(FrozenInstanceError):
        PRESET_LEAF_REGISTRY["target"].path = "queue"  # type: ignore[misc]


@pytest.mark.parametrize(
    ("path", "value", "expected"),
    [
        ("target", "rosi", "rosi"),
        ("queue", "gpu-v100", "gpu-v100"),
        ("environment", "dev", "dev"),
        ("target", "rosi.quick", "rosi.quick"),
        ("allocation.nodes", 1, 1),
        ("allocation.nodes", 42, 42),
        ("allocation.mode", "gpu-proportional", "gpu-proportional"),
        ("allocation.mode", "cpu-proportional", "cpu-proportional"),
        ("allocation.mode", "full", "full"),
        ("allocation.mode", "exclusive", "exclusive"),
        ("allocation.gpus-per-node", 0, 0),
        ("allocation.gpus-per-node", 4, 4),
        ("allocation.cpus-per-node", 1, 1),
        ("allocation.mem-per-node", 1024, 1024),
        ("allocation.mem-per-node", "1024M", 1024),
        ("allocation.mem-per-node", "1G", 1024),
        ("allocation.mem-per-node", "200GiB", 204800),
        ("allocation.mem-per-node", "0.5G", 512),
        ("slurm.sbatch.time", "00:30:00", 30),
        ("slurm.sbatch.time", "30", 30),
        ("slurm.sbatch.time", "1-00:00:00", 1440),
    ],
)
def test_leaf_parsers_valid(path, value, expected):
    spec = PRESET_LEAF_REGISTRY[path]
    assert spec.parse(value, path) == expected


@pytest.mark.parametrize(
    ("path", "value"),
    [
        ("target", None),
        ("target", True),
        ("target", 1),
        ("target", ""),
        ("target", "*"),
        ("target", "-bad"),
        ("target", "bad name"),
        ("queue", "a/b"),
        ("queue", "a b"),
        ("environment", "bad|name"),
        ("allocation.nodes", 0),
        ("allocation.nodes", -1),
        ("allocation.nodes", True),
        ("allocation.nodes", False),
        ("allocation.nodes", 1.0),
        ("allocation.nodes", "1"),
        ("allocation.nodes", MAX_POLICY_COUNT + 1),
        ("allocation.nodes", [1]),
        ("allocation.nodes", None),
        ("allocation.gpus-per-node", -1),
        ("allocation.gpus-per-node", True),
        ("allocation.gpus-per-node", 1.0),
        ("allocation.gpus-per-node", "0"),
        ("allocation.gpus-per-node", MAX_POLICY_COUNT + 1),
        ("allocation.cpus-per-node", 0),
        ("allocation.cpus-per-node", -1),
        ("allocation.cpus-per-node", True),
        ("allocation.cpus-per-node", "1"),
        ("allocation.cpus-per-node", MAX_POLICY_COUNT + 1),
        ("allocation.mode", "bogus"),
        ("allocation.mode", True),
        ("allocation.mode", 1),
        ("allocation.mode", None),
        ("allocation.mode", ""),
        ("allocation.mem-per-node", 0),
        ("allocation.mem-per-node", -1),
        ("allocation.mem-per-node", True),
        ("allocation.mem-per-node", False),
        ("allocation.mem-per-node", 1.5),
        ("allocation.mem-per-node", "0M"),
        ("allocation.mem-per-node", "0.5M"),
        ("allocation.mem-per-node", "512K"),
        ("allocation.mem-per-node", "1.5.3G"),
        ("allocation.mem-per-node", "garbage"),
        ("allocation.mem-per-node", "1PB"),
        ("allocation.mem-per-node", ""),
        ("allocation.mem-per-node", "999999999999999999999T"),
        ("slurm.sbatch.time", 30),
        ("slurm.sbatch.time", True),
        ("slurm.sbatch.time", None),
        ("slurm.sbatch.time", 1.5),
        ("slurm.sbatch.time", "00:00:00"),
        ("slurm.sbatch.time", "00:00:30"),
        ("slurm.sbatch.time", "00:30"),
        ("slurm.sbatch.time", "00:30:30"),
        ("slurm.sbatch.time", "00:30"),
        ("slurm.sbatch.time", "1-24:00:00"),
        ("slurm.sbatch.time", "UNLIMITED"),
        ("slurm.sbatch.time", "INFINITE"),
        ("slurm.sbatch.time", "INF"),
        ("slurm.sbatch.time", "bogus"),
        ("slurm.sbatch.time", ""),
    ],
)
def test_leaf_parsers_invalid(path, value):
    spec = PRESET_LEAF_REGISTRY[path]
    with pytest.raises(ConfigError) as excinfo:
        spec.parse(value, path)
    assert path in str(excinfo.value)


def test_leaf_final_accessors_use_plan_values_and_prove_per_node():
    plan = SimpleNamespace(
        target="rosi",
        queue="gpu-v100",
        environment="development",
        allocation_mode="full",
        walltime_minutes=30,
        resources=SimpleNamespace(
            nodes=2, gpus=2, cpus=12, memory_mib=189000
        ),
    )
    assert PRESET_LEAF_REGISTRY["target"].final_accessor(plan) == "rosi"
    assert PRESET_LEAF_REGISTRY["queue"].final_accessor(plan) == "gpu-v100"
    assert (
        PRESET_LEAF_REGISTRY["environment"].final_accessor(plan)
        == "development"
    )
    assert PRESET_LEAF_REGISTRY["allocation.nodes"].final_accessor(plan) == 2
    assert PRESET_LEAF_REGISTRY["allocation.mode"].final_accessor(plan) == "full"
    assert (
        PRESET_LEAF_REGISTRY["allocation.gpus-per-node"].final_accessor(plan)
        == 1
    )
    assert (
        PRESET_LEAF_REGISTRY["allocation.cpus-per-node"].final_accessor(plan)
        == 6
    )
    assert (
        PRESET_LEAF_REGISTRY["allocation.mem-per-node"].final_accessor(plan)
        == 94500
    )
    assert (
        PRESET_LEAF_REGISTRY["slurm.sbatch.time"].final_accessor(plan) == 30
    )
    non_uniform = SimpleNamespace(
        resources=SimpleNamespace(
            nodes=2, gpus=3, cpus=12, memory_mib=189000
        )
    )
    assert (
        PRESET_LEAF_REGISTRY["allocation.gpus-per-node"].final_accessor(
            non_uniform
        )
        is None
    )


# ---------------------------------------------------------------------------
# Strict definition parsing
# ---------------------------------------------------------------------------


def test_parse_design_examples_and_typed_locks():
    definitions = _parse(
        """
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
    )
    assert list(definitions) == [
        "rosi-base",
        "rosi-benchmark",
        "rosi-scaling",
        "rosi-short",
        "rosi.quick",
    ]
    base = definitions["rosi-base"]
    assert base.target == "rosi"
    assert base.inherits is None
    assert dict(base.explicit_locks) == {
        "environment": "development",
        "queue": "gpu-v100",
        "slurm.sbatch.time": 120,
    }
    assert base.source_path == "presets.rosi-base"
    assert base.definition_digest.startswith(SHA_PREFIX)

    short = definitions["rosi-short"]
    assert short.target is None
    assert short.inherits == "rosi-base"
    assert dict(short.explicit_locks) == {
        "allocation.gpus-per-node": 1,
        "allocation.nodes": 1,
        "slurm.sbatch.time": 30,
    }
    assert isinstance(short.explicit_locks, MappingProxyType)

    benchmark = definitions["rosi-benchmark"]
    assert dict(benchmark.explicit_locks) == {
        "allocation.gpus-per-node": 4,
        "allocation.nodes": 1,
        "environment": "benchmark",
        "queue": "gpu-v100",
        "slurm.sbatch.time": 360,
    }
    quick = definitions["rosi.quick"]
    assert quick.alias == "rosi.quick"
    assert quick.target == "rosi"
    assert dict(quick.explicit_locks) == {"slurm.sbatch.time": 15}
    assert quick.source_path == "presets.rosi.quick"


def test_parse_definitions_absent_and_empty_outer_tables():
    real = frozenset({"rosi"})
    assert dict(parse_preset_definitions_v2(None, real_target_names=real)) == {}
    assert dict(parse_preset_definitions_v2({}, real_target_names=real)) == {}
    raw = tomllib.loads("[presets]\n")
    assert dict(
        parse_preset_definitions_v2(raw["presets"], real_target_names=real)
    ) == {}
    with pytest.raises(ConfigError):
        parse_preset_definitions_v2([], real_target_names=real)


@pytest.mark.parametrize(
    ("toml_text", "expected_fragment"),
    [
        ("[presets.empty]\n", "presets.empty"),
        (
            """
            [presets.bad]
            target = "rosi"
            inherits = "base"
            """,
            "presets.bad",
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
            target = "rosi"
            queue = "gpu-v100"
            limits = 4
            """,
            "presets.bad.limits",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            [presets.bad.allocation]
            limits = {}
            """,
            "presets.bad.allocation.limits",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            [presets.bad.slurm]
            limits = {}
            """,
            "presets.bad.slurm.limits",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            slurm.sbatch.wrap = "bash"
            """,
            "presets.bad.slurm.sbatch.wrap",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            slurm.sbatch.partition = "other"
            """,
            "presets.bad.slurm.sbatch.partition",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            slurm.srun.options = {}
            """,
            "presets.bad.slurm.srun",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            slurm.sbatch.gres = "gpu:1"
            """,
            "presets.bad.slurm.sbatch.gres",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            slurm.sbatch.mem = "1G"
            """,
            "presets.bad.slurm.sbatch.mem",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            slurm.sbatch.cpus-per-task = 1
            """,
            "presets.bad.slurm.sbatch.cpus-per-task",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            slurm.sbatch.output = "out"
            """,
            "presets.bad.slurm.sbatch.output",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            node.gpus = 2
            """,
            "presets.bad.node.gpus",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            partition = "other"
            """,
            "presets.bad.partition",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            account = "acct"
            """,
            "presets.bad.account",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            qos = "q"
            """,
            "presets.bad.qos",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            image = "img.sif"
            """,
            "presets.bad.image",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            image-digest = "sha256:abc"
            """,
            "presets.bad.image-digest",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            build-location = "compute"
            """,
            "presets.bad.build-location",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            provision-env = ["x"]
            """,
            "presets.bad.provision-env",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            commands = ["x"]
            """,
            "presets.bad.commands",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            hooks = {}
            """,
            "presets.bad.hooks",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            ssh = "host"
            """,
            "presets.bad.ssh",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            root_mode = "clean"
            """,
            "presets.bad.root_mode",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            runtime = "apptainer"
            """,
            "presets.bad.runtime",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            default-preset = "x"
            """,
            "presets.bad.default-preset",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            bindings = {}
            """,
            "presets.bad.bindings",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            presets = {}
            """,
            "presets.bad.presets",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            time = "01:00:00"
            """,
            "presets.bad.time",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            allocation = 1
            """,
            "presets.bad.allocation",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            slurm = "x"
            """,
            "presets.bad.slurm",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            slurm.sbatch = "x"
            """,
            "presets.bad.slurm.sbatch",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            allocation.nodes = true
            """,
            "presets.bad.allocation.nodes",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            allocation.nodes = "1"
            """,
            "presets.bad.allocation.nodes",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            allocation.nodes = 0
            """,
            "presets.bad.allocation.nodes",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            allocation.gpus_per_node = 1
            """,
            "gpus-per-node",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            allocation.mode = "bogus"
            """,
            "presets.bad.allocation.mode",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            allocation.mem-per-node = "0.5M"
            """,
            "presets.bad.allocation.mem-per-node",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            slurm.sbatch.time = "00:30:30"
            """,
            "presets.bad.slurm.sbatch.time",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            slurm.sbatch.time = "UNLIMITED"
            """,
            "presets.bad.slurm.sbatch.time",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            "slurm.sbatch.time" = "02:00:00"
            """,
            "presets.bad.slurm.sbatch.time",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            "allocation.nodes" = 1
            """,
            "presets.bad.allocation.nodes",
        ),
        (
            """
            [presets.bad]
            target = "rosi"
            allocation.nodes = 1
            allocation.devices = 2
            """,
            "presets.bad.allocation.devices",
        ),
    ],
)
def test_parse_definitions_rejects_invalid_schema(toml_text, expected_fragment):
    with pytest.raises(ConfigError) as excinfo:
        _parse(toml_text)
    message = str(excinfo.value)
    assert expected_fragment in message


def test_parse_definitions_limits_hint_and_dotted_key_message():
    with pytest.raises(ConfigError) as excinfo:
        _parse('[presets.bad]\ntarget = "rosi"\nlimits = 4\n')
    message = str(excinfo.value)
    assert "presets.bad.limits" in message
    assert "queue ceiling" in message
    assert "not a preset lock" in message

    with pytest.raises(ConfigError) as excinfo:
        _parse(
            """
            [presets.bad]
            target = "rosi"
            "slurm.sbatch.time" = "02:00:00"
            """
        )
    message = str(excinfo.value)
    assert "presets.bad.slurm.sbatch.time" in message
    assert "quoted literal dotted key" in message


def test_definition_names_collisions_and_quoted_dotted_aliases():
    # Quoted literal dotted alias is one alias, never split.
    definitions = _parse(
        """
        [presets."rosi.quick"]
        target = "rosi"
        slurm.sbatch.time = "00:15:00"
        """
    )
    assert list(definitions) == ["rosi.quick"]
    assert definitions["rosi.quick"].alias == "rosi.quick"

    # Unquoted nested table is not an alias named rosi.quick.
    with pytest.raises(ConfigError) as excinfo:
        _parse(
            """
            [presets.rosi.quick]
            target = "rosi"
            """
        )
    assert "presets.rosi.quick" in str(excinfo.value)

    # Collision with a real target and with a legacy dotted selector name.
    with pytest.raises(ConfigError) as excinfo:
        _parse(
            """
            [presets.rosi]
            target = "rosi"
            """,
            targets=("rosi",),
        )
    assert "presets.rosi" in str(excinfo.value)

    with pytest.raises(ConfigError) as excinfo:
        parse_preset_definitions_v2(
            {"rosi.quick": {"target": "rosi"}},
            real_target_names=frozenset({"rosi", "rosi.quick"}),
        )
    assert "presets.rosi.quick" in str(excinfo.value)
    # An alias must not be used as the target reference.
    with pytest.raises(ConfigError) as excinfo:
        parse_preset_definitions_v2(
            {"alias": {"target": "alias"}},
            real_target_names=frozenset(),
        )
    assert "presets.alias.target" in str(excinfo.value)

    with pytest.raises(ConfigError):
        parse_preset_definitions_v2(
            {"": {"target": "rosi"}},
            real_target_names=frozenset({"rosi"}),
        )
    for alias in ("*", "-bad", "bad name", "bad/name"):
        with pytest.raises(ConfigError):
            parse_preset_definitions_v2(
                {alias: {"target": "rosi"}},
                real_target_names=frozenset({"rosi"}),
            )


def test_definition_strict_keys_never_normalize_underscores():
    with pytest.raises(ConfigError) as excinfo:
        _parse(
            """
            [presets.bad]
            target = "rosi"
            [presets.bad.allocation]
            gpus_per_node = 1
            """
        )
    message = str(excinfo.value)
    assert "use 'gpus-per-node'" in message
    assert "presets.bad.allocation.gpus_per_node" in message


# ---------------------------------------------------------------------------
# Inheritance graph resolution, digests
# ---------------------------------------------------------------------------


def _example_definitions():
    return _parse(
        """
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
    )


def test_resolve_examples_inheritance_overrides_and_siblings():
    definitions = _example_definitions()
    resolved = resolve_preset_definitions(definitions)

    base = resolved["rosi-base"]
    assert base.target == "rosi"
    assert base.queue == "gpu-v100"
    assert base.environment == "development"
    assert dict(base.locks) == {
        "environment": "development",
        "queue": "gpu-v100",
        "slurm.sbatch.time": 120,
    }
    assert dict(base.request_locks) == {"slurm.sbatch.time": 120}
    assert base.lock_paths == (
        "environment",
        "queue",
        "slurm.sbatch.time",
    )
    assert base.parent_chain == ("rosi-base",)
    assert base.is_fixed_pair
    assert base.definition_digest == definitions["rosi-base"].definition_digest
    assert base.ancestor_definition_digests == (
        definitions["rosi-base"].definition_digest,
    )

    short = resolved["rosi-short"]
    assert short.target == "rosi"
    assert short.queue == "gpu-v100"
    assert short.environment == "development"
    assert dict(short.locks) == {
        "allocation.gpus-per-node": 1,
        "allocation.nodes": 1,
        "environment": "development",
        "queue": "gpu-v100",
        "slurm.sbatch.time": 30,
    }
    assert dict(short.request_locks) == {
        "allocation.gpus-per-node": 1,
        "allocation.nodes": 1,
        "slurm.sbatch.time": 30,
    }
    assert short.lock_paths == (
        "allocation.gpus-per-node",
        "allocation.nodes",
        "environment",
        "queue",
        "slurm.sbatch.time",
    )
    assert short.parent_chain == ("rosi-base", "rosi-short")
    assert short.ancestor_definition_digests == (
        definitions["rosi-base"].definition_digest,
        definitions["rosi-short"].definition_digest,
    )
    assert short.definition_digest == definitions["rosi-short"].definition_digest
    assert short.is_fixed_pair

    scaling = resolved["rosi-scaling"]
    assert dict(scaling.locks) == {
        "environment": "development",
        "queue": "gpu-v100",
        "slurm.sbatch.time": 60,
    }
    assert "allocation.nodes" not in scaling.locks
    assert "allocation.gpus-per-node" not in scaling.locks
    assert scaling.is_fixed_pair

    # Sibling isolation: scaling never acquires short's resource locks.
    assert scaling.lock_digest != short.lock_digest
    assert scaling.binding_digest != short.binding_digest

    benchmark = resolved["rosi-benchmark"]
    assert benchmark.environment == "benchmark"
    assert benchmark.locks["allocation.gpus-per-node"] == 4
    assert benchmark.locks["slurm.sbatch.time"] == 360

    quick = resolved["rosi.quick"]
    assert quick.target == "rosi"
    assert quick.queue is None
    assert quick.environment is None
    assert not quick.is_fixed_pair
    assert dict(quick.locks) == {"slurm.sbatch.time": 15}
    assert quick.parent_chain == ("rosi.quick",)

    for item in resolved.values():
        for digest in (
            item.definition_digest,
            item.provenance_digest,
            item.binding_digest,
            item.lock_digest,
        ):
            assert digest.startswith(SHA_PREFIX)
            assert len(digest) == len(SHA_PREFIX) + 64


def test_forward_reference_and_key_order_digest_stability():
    forward = _parse(
        """
        [presets.child]
        inherits = "parent"
        allocation.nodes = 1

        [presets.parent]
        target = "rosi"
        queue = "gpu-v100"
        environment = "development"
        slurm.sbatch.time = "01:00:00"
        """
    )
    reverse = _parse(
        """
        [presets.parent]
        slurm.sbatch.time = "01:00:00"
        environment = "development"
        queue = "gpu-v100"
        target = "rosi"

        [presets.child]
        allocation.nodes = 1
        inherits = "parent"
        """
    )
    resolved_forward = resolve_preset_definitions(forward)
    resolved_reverse = resolve_preset_definitions(reverse)
    for alias in ("parent", "child"):
        a = resolved_forward[alias]
        b = resolved_reverse[alias]
        assert a.definition_digest == b.definition_digest
        assert a.provenance_digest == b.provenance_digest
        assert a.binding_digest == b.binding_digest
        assert a.lock_digest == b.lock_digest
        assert dict(a.locks) == dict(b.locks)
    child = resolved_forward["child"]
    assert child.queue == "gpu-v100"
    assert child.environment == "development"
    assert child.locks["allocation.nodes"] == 1
    assert child.locks["slurm.sbatch.time"] == 60


def test_graph_unknown_parent_and_cycles():
    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_definitions(
            _parse(
                """
                [presets.child]
                inherits = "missing"
                """
            )
        )
    assert "presets.child.inherits" in str(excinfo.value)

    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_definitions(
            _parse(
                """
                [presets.self]
                inherits = "self"
                """
            )
        )
    message = str(excinfo.value)
    assert "cycle" in message
    assert "self -> self" in message

    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_definitions(
            _parse(
                """
                [presets.a]
                inherits = "b"

                [presets.b]
                inherits = "a"
                """
            )
        )
    message = str(excinfo.value)
    assert "cycle" in message
    assert "a -> b -> a" in message or "b -> a -> b" in message

    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_definitions(
            _parse(
                """
                [presets.a]
                inherits = "b"

                [presets.b]
                inherits = "c"

                [presets.c]
                inherits = "a"
                """
            )
        )
    message = str(excinfo.value)
    assert "cycle" in message
    assert "a -> b -> c -> a" in message or "b -> c -> a -> b" in message


def test_graph_depth_limit_is_16_definitions_inclusive():
    def chain_definition(depth: int):
        lines = [
            '[presets.p1]\ntarget = "rosi"\n'
        ]
        for index in range(2, depth + 1):
            lines.append(
                f'[presets.p{index}]\ninherits = "p{index - 1}"\n'
            )
        return "\n".join(lines)

    sixteen = resolve_preset_definitions(_parse(chain_definition(16)))
    assert len(sixteen) == 16
    leaf = sixteen["p16"]
    assert len(leaf.parent_chain) == PRESET_MAX_INHERITANCE_DEPTH
    assert leaf.parent_chain[0] == "p1"
    assert leaf.parent_chain[-1] == "p16"
    assert len(leaf.ancestor_definition_digests) == 16

    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_definitions(_parse(chain_definition(17)))
    message = str(excinfo.value)
    assert "depth" in message
    assert "17" in message or "exceeds maximum" in message


def test_hand_built_definition_graph_errors_and_target_immutability():
    root = PresetDefinition(
        alias="root",
        target="rosi",
        inherits=None,
        explicit_locks=MappingProxyType({"queue": "gpu-v100"}),
        source_path="presets.root",
    )
    both = PresetDefinition(
        alias="bad",
        target="rosi",
        inherits="root",
        explicit_locks=MappingProxyType({}),
        source_path="presets.bad",
    )
    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_definitions({"root": root, "bad": both})
    assert "mutually exclusive" in str(excinfo.value)

    neither = PresetDefinition(
        alias="bad2",
        target=None,
        inherits=None,
        explicit_locks=MappingProxyType({}),
        source_path="presets.bad2",
    )
    with pytest.raises(ConfigError):
        resolve_preset_definitions({"root": root, "bad2": neither})

    child = PresetDefinition(
        alias="child",
        target=None,
        inherits="root",
        explicit_locks=MappingProxyType({"allocation.nodes": 1}),
        source_path="presets.child",
    )
    resolved = resolve_preset_definitions({"root": root, "child": child})
    assert resolved["child"].target == "rosi"
    assert resolved["child"].queue == "gpu-v100"
    assert resolved["child"].locks["allocation.nodes"] == 1


def test_queue_change_requires_explicit_environment_replacement():
    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_definitions(
            _parse(
                """
                [presets.base]
                target = "rosi"
                queue = "gpu-v100"
                environment = "development"

                [presets.child]
                inherits = "base"
                queue = "gpu-h100"
                """
            )
        )
    message = str(excinfo.value)
    assert "presets.child" in message
    assert "environment" in message

    replaced = resolve_preset_definitions(
        _parse(
            """
            [presets.base]
            target = "rosi"
            queue = "gpu-v100"
            environment = "development"
            slurm.sbatch.time = "01:00:00"

            [presets.child]
            inherits = "base"
            queue = "gpu-h100"
            environment = "benchmark"
            """
        )
    )["child"]
    assert replaced.queue == "gpu-h100"
    assert replaced.environment == "benchmark"
    assert replaced.locks["environment"] == "benchmark"
    assert replaced.locks["queue"] == "gpu-h100"
    assert replaced.locks["slurm.sbatch.time"] == 60

    # Explicitly repeating the same queue does not clear the inherited env.
    same_queue = resolve_preset_definitions(
        _parse(
            """
            [presets.base]
            target = "rosi"
            queue = "gpu-v100"
            environment = "development"

            [presets.child]
            inherits = "base"
            queue = "gpu-v100"
            """
        )
    )["child"]
    assert same_queue.environment == "development"

    # Changing to a queue when the parent has no environment is allowed.
    no_parent_env = resolve_preset_definitions(
        _parse(
            """
            [presets.base]
            target = "rosi"
            queue = "gpu-v100"

            [presets.child]
            inherits = "base"
            queue = "gpu-h100"
            """
        )
    )["child"]
    assert no_parent_env.queue == "gpu-h100"
    assert no_parent_env.environment is None

    # Adding a queue to a target-only parent is allowed without an env.
    added_queue = resolve_preset_definitions(
        _parse(
            """
            [presets.base]
            target = "rosi"

            [presets.child]
            inherits = "base"
            queue = "gpu-v100"
            """
        )
    )["child"]
    assert added_queue.queue == "gpu-v100"
    assert added_queue.environment is None


def test_environment_requires_fixed_queue_in_graph():
    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_definitions(
            _parse(
                """
                [presets.bad]
                target = "rosi"
                environment = "development"
                """
            )
        )
    message = str(excinfo.value)
    assert "presets.bad.environment" in message
    assert "queue" in message

    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_definitions(
            _parse(
                """
                [presets.base]
                target = "rosi"

                [presets.child]
                inherits = "base"
                environment = "development"
                """
            )
        )
    assert "presets.child.environment" in str(excinfo.value)


def test_equal_default_lock_differs_from_no_lock_and_parent_edits_invalidate_child():
    definitions = _parse(
        """
        [presets.with-lock]
        target = "rosi"
        queue = "gpu-v100"
        environment = "development"
        slurm.sbatch.time = "01:00:00"

        [presets.no-lock]
        target = "rosi"
        queue = "gpu-v100"
        environment = "development"
        """
    )
    resolved = resolve_preset_definitions(definitions)
    with_lock = resolved["with-lock"]
    no_lock = resolved["no-lock"]
    assert "slurm.sbatch.time" not in no_lock.locks
    assert with_lock.locks["slurm.sbatch.time"] == 60
    assert with_lock.lock_digest != no_lock.lock_digest
    assert with_lock.binding_digest != no_lock.binding_digest

    base = _parse(
        """
        [presets.base]
        target = "rosi"
        queue = "gpu-v100"
        environment = "development"
        allocation.nodes = 2

        [presets.child]
        inherits = "base"
        allocation.nodes = 1
        """
    )["base"]
    child = _parse(
        """
        [presets.child]
        inherits = "base"
        allocation.nodes = 1
        """
    )["child"]
    before = resolve_preset_definitions({"base": base, "child": child})["child"]

    edited_base = _parse(
        """
        [presets.base]
        target = "rosi"
        queue = "gpu-v100"
        environment = "development"
        allocation.nodes = 3
        """
    )["base"]
    after_parent_edit = resolve_preset_definitions(
        {"base": edited_base, "child": child}
    )["child"]
    assert before.locks["allocation.nodes"] == 1
    assert after_parent_edit.locks["allocation.nodes"] == 1
    assert before.definition_digest == after_parent_edit.definition_digest
    assert before.provenance_digest != after_parent_edit.provenance_digest
    assert before.binding_digest != after_parent_edit.binding_digest


# ---------------------------------------------------------------------------
# Grants
# ---------------------------------------------------------------------------


def _grant_definitions():
    return _parse(
        """
        [presets.base]
        target = "rosi"
        queue = "gpu-v100"
        environment = "development"
        slurm.sbatch.time = "01:00:00"

        [presets.short]
        inherits = "base"
        slurm.sbatch.time = "00:30:00"

        [presets.quick]
        target = "rosi"

        [presets."rosi.quick"]
        target = "rosi"
        slurm.sbatch.time = "00:15:00"
        """
    )


def _target_access_map(**queue_envs):
    queues = {}
    for queue_name, (environments, max_jobs) in queue_envs.items():
        queues[queue_name] = QueueAccess(
            environments=frozenset(environments),
            max_jobs=max_jobs,
        )
    return {"rosi": TargetAccess(max_jobs=2, queues=queues)}


def test_grants_parse_valid_and_source_paths_and_dotted_aliases():
    definitions = _grant_definitions()
    access = _target_access_map()
    raw = tomllib.loads(
        textwrap.dedent(
            """
            [clients.ci.presets.short]
            max-jobs = 1

            [clients.ci.presets."rosi.quick"]
            max-jobs = 1
            """
        )
    )["clients"]["ci"]["presets"]
    grants = parse_client_preset_grants_v2(
        "ci",
        raw,
        definitions,
        target_access=access,
        effective_target_max_jobs=lambda target: 2,
    )
    assert list(grants) == ["rosi.quick", "short"]
    assert grants["short"].client_id == "ci"
    assert grants["short"].alias == "short"
    assert grants["short"].max_jobs == 1
    assert grants["short"].source_path == "clients.ci.presets.short"
    assert grants["rosi.quick"].source_path == (
        "clients.ci.presets.rosi.quick"
    )
    assert isinstance(grants, MappingProxyType)

    assert dict(
        parse_client_preset_grants_v2(
            "ci",
            None,
            definitions,
            target_access=access,
            effective_target_max_jobs=lambda target: 2,
        )
    ) == {}
    assert dict(
        parse_client_preset_grants_v2(
            "ci",
            {},
            definitions,
            target_access=access,
            effective_target_max_jobs=lambda target: 2,
        )
    ) == {}


def test_grants_parse_rejects_missing_anchor_unknown_alias_and_bad_tables():
    definitions = _grant_definitions()
    access = _target_access_map()
    good = {"short": {"max-jobs": 1}}

    with pytest.raises(ConfigError) as excinfo:
        parse_client_preset_grants_v2(
            "ci",
            {"missing": {"max-jobs": 1}},
            definitions,
            target_access=access,
            effective_target_max_jobs=lambda target: 2,
        )
    assert "clients.ci.presets.missing" in str(excinfo.value)

    with pytest.raises(ConfigError) as excinfo:
        parse_client_preset_grants_v2(
            "ci",
            good,
            definitions,
            target_access={},
            effective_target_max_jobs=lambda target: 2,
        )
    assert "clients.ci.presets.short" in str(excinfo.value)
    assert "access.rosi" in str(excinfo.value)

    with pytest.raises(ConfigError) as excinfo:
        parse_client_preset_grants_v2(
            "ci",
            good,
            definitions,
            target_access={"rosi": None},
            effective_target_max_jobs=lambda target: 2,
        )
    assert "access.rosi" in str(excinfo.value)

    for raw in (
        {"short": {}},
        {"short": {"max-jobs": 1, "limits": 2}},
        {"short": {"max-jobs": 1, "extra": 2}},
        {"short": {"max_jobs": 1}},
        {"short": "bad"},
    ):
        with pytest.raises(ConfigError):
            parse_client_preset_grants_v2(
                "ci",
                raw,
                definitions,
                target_access=access,
                effective_target_max_jobs=lambda target: 2,
            )

    with pytest.raises(ConfigError):
        parse_client_preset_grants_v2(
            "ci",
            [],
            definitions,
            target_access=access,
            effective_target_max_jobs=lambda target: 2,
        )


@pytest.mark.parametrize(
    "bad_value",
    [0, -1, True, False, 1.0, "1", None, [1], MAX_POLICY_COUNT + 1],
)
def test_grants_parse_rejects_invalid_max_jobs(bad_value):
    definitions = _grant_definitions()
    access = _target_access_map()
    with pytest.raises(ConfigError) as excinfo:
        parse_client_preset_grants_v2(
            "ci",
            {"short": {"max-jobs": bad_value}},
            definitions,
            target_access=access,
            effective_target_max_jobs=lambda target: 2,
        )
    assert "clients.ci.presets.short.max-jobs" in str(excinfo.value)


def test_grants_parse_max_jobs_bounds_and_anchor_ceiling():
    definitions = _grant_definitions()
    access = _target_access_map()
    assert (
        parse_client_preset_grants_v2(
            "ci",
            {"short": {"max-jobs": 2}},
            definitions,
            target_access=access,
            effective_target_max_jobs=lambda target: 2,
        )["short"].max_jobs
        == 2
    )
    with pytest.raises(ConfigError) as excinfo:
        parse_client_preset_grants_v2(
            "ci",
            {"short": {"max-jobs": 3}},
            definitions,
            target_access=access,
            effective_target_max_jobs=lambda target: 2,
        )
    assert "clients.ci.presets.short.max-jobs" in str(excinfo.value)

    for ceiling in (0, -1):
        with pytest.raises(ConfigError):
            parse_client_preset_grants_v2(
                "ci",
                {"short": {"max-jobs": 1}},
                definitions,
                target_access=access,
                effective_target_max_jobs=lambda target, c=ceiling: c,
            )


def test_grants_parse_fixed_pair_direct_queue_constraint_and_unquoted_alias():
    definitions = _grant_definitions()
    # Explicit direct entry for the same queue must include the env and have
    # positive effective max jobs.
    contradictory = _target_access_map(
        **{"gpu-v100": (frozenset({"other"}), 1)}
    )
    with pytest.raises(ConfigError) as excinfo:
        parse_client_preset_grants_v2(
            "ci",
            {"short": {"max-jobs": 1}},
            definitions,
            target_access=contradictory,
            effective_target_max_jobs=lambda target: 2,
        )
    assert "contradicts" in str(excinfo.value)

    zero_queue = _target_access_map(
        **{"gpu-v100": (frozenset({"development"}), 0)}
    )
    with pytest.raises(ConfigError):
        parse_client_preset_grants_v2(
            "ci",
            {"short": {"max-jobs": 1}},
            definitions,
            target_access=zero_queue,
            effective_target_max_jobs=lambda target: 2,
        )

    satisfying = _target_access_map(
        **{"gpu-v100": (frozenset({"development"}), 1)}
    )
    assert (
        parse_client_preset_grants_v2(
            "ci",
            {"short": {"max-jobs": 1}},
            definitions,
            target_access=satisfying,
            effective_target_max_jobs=lambda target: 2,
        )["short"].max_jobs
        == 1
    )
    unlimited_queue = _target_access_map(
        **{"gpu-v100": (frozenset({"development"}), None)}
    )
    assert (
        parse_client_preset_grants_v2(
            "ci",
            {"short": {"max-jobs": 2}},
            definitions,
            target_access=unlimited_queue,
            effective_target_max_jobs=lambda target: 2,
        )["short"].max_jobs
        == 2
    )
    # A direct entry for another queue is not a contradiction.
    other_queue = _target_access_map(
        **{"gpu-h100": (frozenset({"other"}), 1)}
    )
    assert (
        parse_client_preset_grants_v2(
            "ci",
            {"short": {"max-jobs": 1}},
            definitions,
            target_access=other_queue,
            effective_target_max_jobs=lambda target: 2,
        )["short"].max_jobs
        == 1
    )
    # Open alias is not constrained at parse time.
    assert (
        parse_client_preset_grants_v2(
            "ci",
            {"quick": {"max-jobs": 1}},
            definitions,
            target_access=contradictory,
            effective_target_max_jobs=lambda target: 2,
        )["quick"].max_jobs
        == 1
    )

    with pytest.raises(ConfigError) as excinfo:
        parse_client_preset_grants_v2(
            "ci",
            {"rosi": {"quick": {"max-jobs": 1}}},
            definitions,
            target_access=_target_access_map(),
            effective_target_max_jobs=lambda target: 2,
        )
    assert "clients.ci.presets.rosi.quick" in str(excinfo.value)


def test_grants_from_config_materializes_map_and_rejects_bad_types():
    definitions = _grant_definitions()
    grants = parse_client_preset_grants_v2(
        "ci",
        {"short": {"max-jobs": 1}},
        definitions,
        target_access=_target_access_map(),
        effective_target_max_jobs=lambda target: 2,
    )
    config = SimpleNamespace(
        clients={
            "ci": SimpleNamespace(preset_grants=grants),
            "other": SimpleNamespace(preset_grants={}),
        }
    )
    mapped = grants_from_config(config)
    assert list(mapped) == [("ci", "short")]
    assert mapped[("ci", "short")].max_jobs == 1
    assert isinstance(mapped, MappingProxyType)
    assert dict(
        grants_from_config(
            SimpleNamespace(clients={"none": SimpleNamespace()})
        )
    ) == {}
    with pytest.raises(ConfigError):
        grants_from_config(
            SimpleNamespace(
                clients={"ci": SimpleNamespace(preset_grants={"short": "bad"})}
            )
        )


# ---------------------------------------------------------------------------
# Lock normalization/comparison and digest helpers
# ---------------------------------------------------------------------------


def test_lock_normalization_and_equal_value_forms():
    assert (
        normalize_lock_value("slurm.sbatch.time", "00:30:00") == 30
    )
    assert normalize_lock_value("walltime", "30") == 30
    assert normalize_lock_value("allocation.mem-per-node", "1G") == 1024
    assert normalize_lock_value("allocation.nodes", 1) == 1
    with pytest.raises(ConfigError):
        normalize_lock_value("unknown", 1)
    with pytest.raises(ConfigError):
        normalize_lock_value("target", "rosi")

    equal_cases = [
        ("slurm.sbatch.time", "00:30:00", 30),
        ("slurm.sbatch.time", "30", 30),
        ("allocation.mem-per-node", "1024M", 1024),
        ("allocation.mem-per-node", "1G", 1024),
        ("allocation.mem-per-node", 1024, 1024),
        ("allocation.nodes", 2, 2),
        ("allocation.mode", "full", "full"),
        ("queue", "gpu-v100", "gpu-v100"),
    ]
    for path, supplied, lock in equal_cases:
        assert compare_lock_value(path, supplied, lock) == (True, lock, "")

    assert compare_lock_value(
        "slurm.sbatch.time", "00:10:00", 30
    ) == (False, 10, "value_conflict")
    assert compare_lock_value(
        "allocation.mem-per-node", "2G", 1024
    ) == (False, 2048, "value_conflict")
    assert compare_lock_value("nodes", 3, 2) == (False, 3, "value_conflict")


def test_lock_comparison_precision_and_invalid_values():
    for path, supplied in [
        ("slurm.sbatch.time", "00:00:30"),
        ("slurm.sbatch.time", "00:30"),
        ("slurm.sbatch.time", "00:30:30"),
        ("slurm.sbatch.time", 1.5),
        ("slurm.sbatch.time", True),
        ("allocation.mem-per-node", "0.5M"),
        ("allocation.mem-per-node", "512K"),
        ("allocation.mem-per-node", 1.0),
        ("allocation.mem-per-node", False),
        ("allocation.nodes", 1.0),
        ("allocation.nodes", True),
    ]:
        equal, normalized, reason = compare_lock_value(path, supplied, 30)
        assert not equal
        assert normalized is None
        assert reason == "unsupported_precision"

    for path, supplied in [
        ("allocation.nodes", None),
        ("allocation.nodes", []),
        ("allocation.nodes", {}),
        ("allocation.nodes", "1"),
        ("allocation.mode", None),
        ("slurm.sbatch.time", 30),
        ("allocation.mem-per-node", -1),
        # Invalid values mentioning precision/rounding in the echoed input
        # must map to invalid_value, not unsupported_precision.
        ("allocation.mem-per-node", "precision"),
        ("allocation.mem-per-node", "rounding"),
        ("allocation.mem-per-node", "1precision"),
        ("slurm.sbatch.time", "precision"),
        ("slurm.sbatch.time", "rounding"),
        ("allocation.nodes", "precision"),
    ]:
        equal, normalized, reason = compare_lock_value(path, supplied, 30)
        assert not equal
        assert normalized is None
        assert reason == "invalid_value"

    # A where label containing precision/rounding must not flip genuine
    # precision refusals or invalid values.
    assert compare_lock_value(
        "slurm.sbatch.time", "00:00:30", 30, where="precision"
    ) == (False, None, "unsupported_precision")
    assert compare_lock_value(
        "slurm.sbatch.time", "precision", 30, where="rounding"
    ) == (False, None, "invalid_value")
    assert compare_lock_value(
        "allocation.mem-per-node", "0.5M", 30, where="rounding"
    ) == (False, None, "unsupported_precision")
    assert compare_lock_value(
        "allocation.mem-per-node", "rounding", 30, where="precision"
    ) == (False, None, "invalid_value")

    with pytest.raises(ConfigError):
        compare_lock_value("not-a-path", 1, 1)


def test_preset_lock_conflict_is_safe_and_contains_only_path():
    default = PresetLockConflict("slurm.sbatch.time")
    assert default.path == "slurm.sbatch.time"
    assert default.reason == "value_conflict"
    assert "slurm.sbatch.time" in str(default)
    assert "00:30:00" not in str(default)
    assert "secret" not in str(default)

    precision = PresetLockConflict(
        "allocation.mem-per-node", reason="unsupported_precision"
    )
    assert precision.reason == "unsupported_precision"
    assert "allocation.mem-per-node" in str(precision)
    assert PRESET_LOCKED_CODE == "preset_locked"
    assert PRESET_QUOTA_CODE == "preset_quota_exceeded"


def test_request_lock_helpers_and_digest_inputs():
    locks = {
        "queue": "gpu-v100",
        "environment": "development",
        "allocation.nodes": 1,
        "allocation.mode": "full",
        "allocation.gpus-per-node": 1,
        "allocation.cpus-per-node": 6,
        "allocation.mem-per-node": 94500,
        "slurm.sbatch.time": 30,
    }
    overrides = request_overrides_from_locks(locks)
    assert dict(overrides) == {
        "nodes": 1,
        "mode": "full",
        "gpus-per-node": 1,
        "cpus-per-node": 6,
        "mem-per-node": 94500,
    }
    assert walltime_minutes_from_locks(locks) == 30
    assert walltime_minutes_from_locks({"queue": "q"}) is None
    assert isinstance(overrides, MappingProxyType)

    lock_payload = {
        "schema": PRESET_SCHEMA_VERSION,
        "locks": {
            "allocation.nodes": 1,
            "queue": "gpu-v100",
        },
    }
    assert lock_digest_for(
        {"queue": "gpu-v100", "allocation.nodes": 1}
    ) == canonical_digest(lock_payload)
    assert canonical_digest(lock_payload) == _digest(lock_payload)
    definition_digest = preset_definition_digest(
        "a", "rosi", None, {"queue": "gpu-v100"}
    )
    assert definition_digest == preset_definition_digest(
        "a", "rosi", None, {"queue": "gpu-v100"}
    )
    assert definition_digest != preset_definition_digest(
        "a", "rosi", None, {"queue": "gpu-h100"}
    )


def test_canonical_digest_deterministic_and_matches_policy_encoder():
    assert canonical_digest({"b": 2, "a": 1}) == canonical_digest(
        {"a": 1, "b": 2}
    )
    assert canonical_digest({"b": 2, "a": 1}) == _digest({"a": 1, "b": 2})
    sample = {"nested": {"x": [1, 2, "three"]}, "flag": True, "nil": None}
    first = canonical_digest(sample)
    assert first.startswith(SHA_PREFIX)
    assert len(first) == len(SHA_PREFIX) + 64
    assert first == canonical_digest(dict(reversed(list(sample.items()))))
    assert canonical_digest({1, 2, 3}) == canonical_digest({3, 2, 1})


# ---------------------------------------------------------------------------
# Binding / policy structures and discovery
# ---------------------------------------------------------------------------


def test_binding_payload_matches_digest_and_copies_resolved_fields():
    resolved = resolve_preset_definitions(_example_definitions())["rosi-short"]
    binding = make_preset_binding(resolved)
    assert isinstance(binding, PresetBinding)
    assert binding.alias == resolved.alias
    assert binding.target == resolved.target
    assert binding.queue == resolved.queue
    assert binding.environment == resolved.environment
    assert dict(binding.locks) == dict(resolved.locks)
    assert binding.lock_paths == resolved.lock_paths
    assert binding.parent_chain == resolved.parent_chain
    assert binding.binding_digest == resolved.binding_digest
    assert binding.lock_digest == resolved.lock_digest
    assert binding.definition_digest == resolved.definition_digest
    assert binding.provenance_digest == resolved.provenance_digest
    assert (
        binding.ancestor_definition_digests
        == resolved.ancestor_definition_digests
    )
    payload = canonical_binding_payload(resolved)
    assert canonical_binding_payload(binding) == payload
    assert canonical_digest(payload) == resolved.binding_digest
    assert payload["schema"] == PRESET_SCHEMA_VERSION
    assert payload["alias"] == "rosi-short"
    assert payload["target"] == "rosi"
    assert payload["queue"] == "gpu-v100"
    assert payload["environment"] == "development"
    assert list(payload["locks"]) == sorted(payload["locks"])
    assert payload["parent_chain"] == ["rosi-base", "rosi-short"]
    assert payload["ancestor_definition_digests"] == list(
        resolved.ancestor_definition_digests
    )
    with pytest.raises(TypeError):
        canonical_binding_payload(object())  # type: ignore[arg-type]


def test_resolved_policy_empty_stability_and_canonical_payload():
    empty = ResolvedPresetPolicy.empty()
    assert isinstance(empty, PresetPolicy)
    assert dict(empty.definitions) == {}
    assert dict(empty.grants) == {}
    assert empty.granted_for("ci") == ()
    assert empty.get_grant("ci", "short") is None
    payload = empty.canonical_payload()
    assert payload == {
        "schema": PRESET_SCHEMA_VERSION,
        "definitions": {},
        "grants": [],
    }
    assert empty.revision == canonical_digest(payload)
    assert empty == ResolvedPresetPolicy.empty()
    assert empty.revision == ResolvedPresetPolicy.empty().revision
    assert dict(empty.discovery_for(None, "ci", "rosi")) == {}

    snapshot, _, _ = _make_snapshot()
    policy = resolve_preset_policy(snapshot, {}, {})
    assert policy == empty
    assert policy.revision == empty.revision
    assert policy.canonical_payload() == payload


def test_discovery_rejects_grant_above_target_ceiling_and_non_int_max_jobs():
    snapshot, _, _ = _make_snapshot(
        access={
            "ci": {"rosi": TargetAccess(max_jobs=2, queues={})},
        }
    )
    definitions = dict(_grant_definitions())
    definitions.update(
        _parse(
            """
            [presets.rosi-short]
            inherits = "base"
            slurm.sbatch.time = "00:30:00"
            allocation.nodes = 1
            allocation.gpus-per-node = 1
            """
        )
    )
    valid = resolve_preset_policy(
        snapshot,
        definitions,
        {("ci", "rosi-short"): _grant("ci", "rosi-short", 2)},
    )
    assert (
        valid.discovery_for(snapshot, "ci", "rosi")["rosi-short"]["can_submit"]
        is True
    )
    for bad_max in (3, 0, True, False, "2", 2.0):
        policy = ResolvedPresetPolicy(
            definitions=valid.definitions,
            grants={
                ("ci", "rosi-short"): _grant("ci", "rosi-short", bad_max),
            },
            candidates=valid.candidates,
        )
        assert dict(policy.discovery_for(snapshot, "ci", "rosi")) == {}


def test_policy_validation_structural_reference_and_candidate_failures():
    snapshot, _, _ = _make_snapshot()
    empty_policy = resolve_preset_policy(snapshot, {}, {})
    assert empty_policy.definitions == {}

    # Missing target (snapshot has no such target).
    defs = _parse('[presets.a]\ntarget = "missing"\n', targets=("missing",))
    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_policy(snapshot, defs, {})
    assert "presets.a.target" in str(excinfo.value)

    # Missing queue.
    defs = _parse(
        """
        [presets.a]
        target = "rosi"
        queue = "missing"
        """
    )
    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_policy(snapshot, defs, {})
    assert "presets.a.queue" in str(excinfo.value)

    # Stub queue.
    stub = StubQueue(name="stubq", partition="stub-partition")
    stub_snapshot, _, _ = _make_snapshot(queues={"stubq": stub})
    defs = _parse(
        """
        [presets.a]
        target = "rosi"
        queue = "stubq"
        """
    )
    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_policy(stub_snapshot, defs, {})
    assert "presets.a.queue" in str(excinfo.value)
    assert "stub" in str(excinfo.value)

    # Foreign environment.
    defs = _parse(
        """
        [presets.a]
        target = "rosi"
        queue = "gpu-v100"
        environment = "foreign"
        """
    )
    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_policy(snapshot, defs, {})
    assert "presets.a.environment" in str(excinfo.value)

    # Out-of-policy time.
    defs = _parse(
        """
        [presets.a]
        target = "rosi"
        queue = "gpu-v100"
        environment = "development"
        slurm.sbatch.time = "10:00:00"
        """
    )
    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_policy(snapshot, defs, {})
    assert "presets.a.slurm.sbatch.time" in str(excinfo.value)

    # Excessive node count.
    defs = _parse(
        """
        [presets.a]
        target = "rosi"
        queue = "gpu-v100"
        environment = "development"
        allocation.nodes = 9
        """
    )
    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_policy(snapshot, defs, {})
    assert "presets.a.allocation.nodes" in str(excinfo.value)

    # Excessive GPU count.
    defs = _parse(
        """
        [presets.a]
        target = "rosi"
        queue = "gpu-v100"
        environment = "development"
        allocation.gpus-per-node = 5
        """
    )
    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_policy(snapshot, defs, {})
    assert "presets.a.allocation.gpus-per-node" in str(excinfo.value)

    # Mode change on a named queue.
    defs = _parse(
        """
        [presets.a]
        target = "rosi"
        queue = "gpu-v100"
        environment = "development"
        allocation.mode = "full"
        """
    )
    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_policy(snapshot, defs, {})
    assert "presets.a.allocation.mode" in str(excinfo.value)

    # Impossible multi-node full shape with a per-node lock.
    defs = _parse(
        """
        [presets.a]
        target = "rosi"
        queue = "gpu-v100"
        environment = "development"
        allocation.nodes = 2
        allocation.gpus-per-node = 1
        """
    )
    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_policy(snapshot, defs, {})
    assert "presets.a" in str(excinfo.value)


def test_policy_accepts_valid_cpu_only_zero_gpu_lock_and_rejects_gpu_zero_on_gpu_node():
    cpu_queue = _make_profile(
        "cpu-q",
        environments={
            "development": QueueEnvironment(name="development", image="dev.sif")
        },
        node_gpus=0,
        max_gpus_per_node=0,
        single_node_mode="cpu-proportional",
    )
    snapshot, _, _ = _make_snapshot(queues={"cpu-q": cpu_queue})
    defs = _parse(
        """
        [presets.cpu]
        target = "rosi"
        queue = "cpu-q"
        environment = "development"
        allocation.gpus-per-node = 0
        slurm.sbatch.time = "00:20:00"
        """
    )
    policy = resolve_preset_policy(snapshot, defs, {})
    assert policy.definitions["cpu"].locks["allocation.gpus-per-node"] == 0

    gpu_snapshot, _, _ = _make_snapshot()
    defs_bad = _parse(
        """
        [presets.bad]
        target = "rosi"
        queue = "gpu-v100"
        environment = "development"
        allocation.gpus-per-node = 0
        """
    )
    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_policy(gpu_snapshot, defs_bad, {})
    assert "presets.bad.allocation.gpus-per-node" in str(excinfo.value)


def test_policy_grant_validation_anchor_candidates_and_discovery():
    snapshot, config_clients, _ = _make_snapshot(
        access={
            "ci": {"rosi": TargetAccess(max_jobs=2, queues={})},
            "alpaka": {
                "rosi": TargetAccess(
                    max_jobs=2,
                    queues={
                        "gpu-v100": QueueAccess(
                            environments=frozenset({"development"}),
                            max_jobs=1,
                        )
                    },
                )
            },
        }
    )
    definitions = dict(_grant_definitions())
    definitions.update(
        _parse(
            """
            [presets.rosi-short]
            inherits = "base"
            slurm.sbatch.time = "00:30:00"
            allocation.nodes = 1
            allocation.gpus-per-node = 1

            [presets.rosi-scaling]
            inherits = "base"
            slurm.sbatch.time = "01:00:00"
            """
        )
    )
    grants = {
        ("ci", "rosi-short"): _grant("ci", "rosi-short", 1),
        ("alpaka", "quick"): _grant("alpaka", "quick", 1),
        ("alpaka", "rosi-scaling"): _grant("alpaka", "rosi-scaling", 2),
    }
    policy = resolve_preset_policy(snapshot, definitions, grants)
    assert [r.alias for r in policy.granted_for("ci")] == ["rosi-short"]
    assert [r.alias for r in policy.granted_for("alpaka")] == [
        "quick",
        "rosi-scaling",
    ]
    assert policy.get_grant("ci", "rosi-short").max_jobs == 1
    assert policy.get_grant("ci", "base") is None
    assert policy.get_grant("ci", "rosi-short").max_jobs == 1
    # Ungranted parent is not exposed for discovery.
    ci_discovery = policy.discovery_for(snapshot, "ci", "rosi")
    assert set(ci_discovery) == {"rosi-short"}
    assert "parent_chain" not in ci_discovery["rosi-short"]
    assert ci_discovery["rosi-short"]["fixed_pair"] is True
    assert ci_discovery["rosi-short"]["lock_paths"] == list(
        policy.definitions["rosi-short"].lock_paths
    )
    assert ci_discovery["rosi-short"]["max_jobs"] == 1
    assert ci_discovery["rosi-short"]["can_submit"] is True
    assert ci_discovery["rosi-short"]["permitted_choices"] == [
        {"queue": "gpu-v100", "environment": "development"}
    ]
    alpaka_discovery = policy.discovery_for(snapshot, "alpaka", "rosi")
    assert set(alpaka_discovery) == {"quick", "rosi-scaling"}
    assert alpaka_discovery["quick"]["permitted_choices"] == [
        {"queue": "gpu-v100", "environment": "development"}
    ]
    # Discovery never includes an alias for another target or ungranted parent.
    assert dict(policy.discovery_for(snapshot, "ci", "other")) == {}

    # Missing anchor: client has no access.rosi anchor at all.
    no_anchor_snapshot, _, _ = _make_snapshot(access={"ci": {}})
    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_policy(
            no_anchor_snapshot,
            definitions,
            {("ci", "rosi-short"): _grant("ci", "rosi-short", 1)},
        )
    assert "clients.ci.presets.rosi-short" in str(excinfo.value)
    assert "access.rosi" in str(excinfo.value)

    # Unknown alias / client / bad max-jobs bounds.
    with pytest.raises(ConfigError):
        resolve_preset_policy(
            snapshot,
            definitions,
            {("ci", "missing"): _grant("ci", "missing", 1)},
        )
    with pytest.raises(ConfigError):
        resolve_preset_policy(
            snapshot,
            definitions,
            {("ghost", "rosi-short"): _grant("ghost", "rosi-short", 1)},
        )
    with pytest.raises(ConfigError):
        resolve_preset_policy(
            snapshot,
            definitions,
            {("ci", "rosi-short"): _grant("ci", "rosi-short", 3)},
        )
    with pytest.raises(ConfigError):
        resolve_preset_policy(
            snapshot,
            definitions,
            {("ci", "rosi-short"): _grant("ci", "rosi-short", 0)},
        )

    # Open alias needs a direct-authorized pair; anchor-only ci has none.
    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_policy(
            snapshot,
            definitions,
            {("ci", "quick"): _grant("ci", "quick", 1)},
        )
    assert "no authorized compatible" in str(excinfo.value)

    # Contradictory fixed pair against an explicit direct queue entry.
    contradict_snapshot, _, _ = _make_snapshot(
        access={
            "ci": {
                "rosi": TargetAccess(
                    max_jobs=2,
                    queues={
                        "gpu-v100": QueueAccess(
                            environments=frozenset({"other"}),
                            max_jobs=1,
                        )
                    },
                )
            }
        }
    )
    with pytest.raises(ConfigError) as excinfo:
        resolve_preset_policy(
            contradict_snapshot,
            definitions,
            {("ci", "rosi-short"): _grant("ci", "rosi-short", 1)},
        )
    assert "contradicts" in str(excinfo.value)

    # Direct queue max-jobs zero revokes open alias candidates.
    zero_snapshot, _, _ = _make_snapshot(
        access={
            "alpaka": {
                "rosi": TargetAccess(
                    max_jobs=2,
                    queues={
                        "gpu-v100": QueueAccess(
                            environments=frozenset({"development"}),
                            max_jobs=0,
                        )
                    },
                )
            }
        }
    )
    with pytest.raises(ConfigError):
        resolve_preset_policy(
            zero_snapshot,
            definitions,
            {("alpaka", "quick"): _grant("alpaka", "quick", 1)},
        )


def test_policy_open_alias_intersects_direct_pairs_with_locks():
    snapshot, _, _ = _make_snapshot(
        queues={
            "gpu-v100": _make_profile(
                "gpu-v100",
                environments={
                    "development": QueueEnvironment(
                        name="development", image="dev.sif"
                    ),
                    "benchmark": QueueEnvironment(
                        name="benchmark", image="bench.sif"
                    ),
                },
            ),
            "gpu-h100": _make_profile("gpu-h100"),
        },
        access={
            "alpaka": {
                "rosi": TargetAccess(
                    max_jobs=2,
                    queues={
                        "gpu-v100": QueueAccess(
                            environments=frozenset({"development", "benchmark"}),
                            max_jobs=1,
                        ),
                        "gpu-h100": QueueAccess(
                            environments=frozenset({"development"}),
                            max_jobs=1,
                        ),
                    },
                )
            }
        },
    )
    definitions = _parse(
        """
        [presets.open]
        target = "rosi"
        slurm.sbatch.time = "00:30:00"

        [presets.queue-locked]
        target = "rosi"
        queue = "gpu-v100"
        slurm.sbatch.time = "00:30:00"
        """
    )
    policy = resolve_preset_policy(
        snapshot,
        definitions,
        {
            ("alpaka", "open"): _grant("alpaka", "open", 1),
            ("alpaka", "queue-locked"): _grant(
                "alpaka", "queue-locked", 1
            ),
        },
    )
    discovery = policy.discovery_for(snapshot, "alpaka", "rosi")
    assert discovery["open"]["permitted_choices"] == [
        {"queue": "gpu-h100", "environment": "development"},
        {"queue": "gpu-v100", "environment": "benchmark"},
        {"queue": "gpu-v100", "environment": "development"},
    ]
    assert discovery["queue-locked"]["permitted_choices"] == [
        {"queue": "gpu-v100", "environment": "benchmark"},
        {"queue": "gpu-v100", "environment": "development"},
    ]
    assert discovery["queue-locked"]["fixed_pair"] is False
    assert discovery["queue-locked"]["queue"] == "gpu-v100"
    assert discovery["queue-locked"]["environment"] is None


def test_policy_revision_changes_for_parent_edit_and_grants_and_is_order_stable():
    snapshot, _, _ = _make_snapshot()
    base_defs = _parse(
        """
        [presets.base]
        target = "rosi"
        queue = "gpu-v100"
        environment = "development"
        allocation.nodes = 2

        [presets.child]
        inherits = "base"
        allocation.nodes = 1
        """
    )
    defs_a = parse_preset_definitions_v2(
        tomllib.loads(
            """
            [presets.base]
            target = "rosi"
            queue = "gpu-v100"
            environment = "development"
            allocation.nodes = 2

            [presets.child]
            inherits = "base"
            allocation.nodes = 1
            """
        )["presets"],
        real_target_names=frozenset({"rosi"}),
    )
    defs_b = parse_preset_definitions_v2(
        tomllib.loads(
            """
            [presets.child]
            allocation.nodes = 1
            inherits = "base"

            [presets.base]
            environment = "development"
            allocation.nodes = 2
            queue = "gpu-v100"
            target = "rosi"
            """
        )["presets"],
        real_target_names=frozenset({"rosi"}),
    )
    grant = {("ci", "child"): _grant("ci", "child", 1)}
    policy_a = resolve_preset_policy(snapshot, defs_a, grant)
    policy_b = resolve_preset_policy(snapshot, defs_b, grant)
    assert policy_a.revision == policy_b.revision
    assert policy_a.canonical_payload() == policy_b.canonical_payload()

    edited_defs = parse_preset_definitions_v2(
        tomllib.loads(
            """
            [presets.base]
            target = "rosi"
            queue = "gpu-v100"
            environment = "development"
            allocation.nodes = 3

            [presets.child]
            inherits = "base"
            allocation.nodes = 1
            """
        )["presets"],
        real_target_names=frozenset({"rosi"}),
    )
    policy_edited = resolve_preset_policy(snapshot, edited_defs, grant)
    assert policy_edited.revision != policy_a.revision
    assert (
        policy_edited.definitions["child"].binding_digest
        != policy_a.definitions["child"].binding_digest
    )

    policy_grant_changed = resolve_preset_policy(
        snapshot, defs_a, {("ci", "child"): _grant("ci", "child", 2)}
    )
    assert policy_grant_changed.revision != policy_a.revision
    assert policy_grant_changed.canonical_payload()["grants"] == [
        {"client_id": "ci", "alias": "child", "max_jobs": 2}
    ]

    # Canonical payload exposes deterministic sorted definitions/grants.
    payload = policy_a.canonical_payload()
    assert list(payload["definitions"]) == ["base", "child"]
    assert payload["grants"] == [
        {"client_id": "ci", "alias": "child", "max_jobs": 1}
    ]
    child_payload = payload["definitions"]["child"]
    assert child_payload["binding_digest"] == (
        policy_a.definitions["child"].binding_digest
    )
    assert child_payload["provenance_digest"] == (
        policy_a.definitions["child"].provenance_digest
    )
    assert child_payload["lock_digest"] == (
        policy_a.definitions["child"].lock_digest
    )
    assert child_payload["lock_paths"] == list(
        policy_a.definitions["child"].lock_paths
    )
    assert child_payload["parent_chain"] == ["base", "child"]


# ---------------------------------------------------------------------------
# Immutability
# ---------------------------------------------------------------------------


def test_resolved_structures_and_mappings_are_immutable():
    definitions = _example_definitions()
    base = definitions["rosi-base"]
    with pytest.raises(TypeError):
        base.explicit_locks["queue"] = "other"  # type: ignore[index]
    with pytest.raises(FrozenInstanceError):
        base.target = "other"  # type: ignore[misc]

    resolved = resolve_preset_definitions(definitions)
    short = resolved["rosi-short"]
    with pytest.raises(TypeError):
        short.locks["queue"] = "other"  # type: ignore[index]
    with pytest.raises(TypeError):
        short.request_locks["allocation.nodes"] = 2  # type: ignore[index]
    with pytest.raises(FrozenInstanceError):
        short.environment = "other"  # type: ignore[misc]
    assert isinstance(short.parent_chain, tuple)
    assert isinstance(short.ancestor_definition_digests, tuple)
    with pytest.raises(TypeError):
        resolved["extra"] = short  # type: ignore[index]

    binding = make_preset_binding(short)
    with pytest.raises(TypeError):
        binding.locks["queue"] = "other"  # type: ignore[index]
    with pytest.raises(FrozenInstanceError):
        binding.alias = "other"  # type: ignore[misc]

    policy = ResolvedPresetPolicy(
        definitions=resolved,
        grants={
            ("ci", "rosi-short"): _grant("ci", "rosi-short", 1),
        },
    )
    with pytest.raises(TypeError):
        policy.definitions["other"] = short  # type: ignore[index]
    with pytest.raises(TypeError):
        policy.grants[("ci", "other")] = _grant("ci", "other", 1)  # type: ignore[index]
    payload_before = policy.canonical_payload()
    payload_before["definitions"]["rosi-short"]["locks"][
        "queue"
    ] = "tampered"
    assert (
        policy.canonical_payload()["definitions"]["rosi-short"]["locks"][
            "queue"
        ]
        == "gpu-v100"
    )
