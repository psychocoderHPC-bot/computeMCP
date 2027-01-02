# SPDX-FileCopyrightText: René Widera
# SPDX-FileCopyrightText: 2026 Jiri Vyskocil
#
# SPDX-License-Identifier: ISC
"""Queue-local environment policy v2 and resolver tests.

Covers policy types, selection, precedence, access, stubs and capabilities via
the pure resolver only (no scheduler, network or RPC). Config parsing,
allocation helpers, jobs and end-to-end interfaces are covered by their own
test modules.
"""

from __future__ import annotations

import copy
import dataclasses
import json
from types import MappingProxyType, SimpleNamespace

import pytest

from compute_mcp.config import (
    AllocationConfig,
    BundleConfig,
    ClientConfig,
    ConfigError,
    ContainerConfig,
    GatewayConfig,
    NodeConfig,
    SSHConfig,
    ServerConfig,
    SessionConfig,
    SlurmStageConfig,
    TargetConfig,
    TransportConfig,
    parse_config,
)
from compute_mcp.slurm_policy import (
    Association,
    ClientSlurmPolicy,
    CAPABILITY_VERSION,
    InspectionPolicy,
    NodeShape,
    PlanInput,
    PlanInvalid,
    PolicyDenied,
    PolicyError,
    PoolLimits,
    PresetLocked,
    QueueAccess,
    QueueEnvironment,
    QueueProfile,
    QueueProvisionEnv,
    ResourcePoolPolicy,
    StubQueue,
    TargetAccess,
    TargetSlurmPolicy,
    TestPolicy as QueueTestPolicy,
    build_helper_revision,
    build_manifest_inputs_for,
    build_policy_snapshot,
    build_setup_digest_for,
    build_setup_digest_from_hooks,
    clean_source_for,
    deployment_digest_for,
    deployment_id_for,
    deployment_identity_for,
    derived_source_revision_for,
    effective_access_summary,
    effective_pool_limits,
    effective_queue_max_jobs,
    effective_target_max_jobs,
    environment_granted,
    environment_limit,
    plan_summary,
    queue_access,
    queue_environments_granted,
    queue_runnable_reasons,
    queue_visible,
    recipe_build_revision_for,
    render_plan,
    resolve_effective_plan,
    resolve_partition_selector,
    resolve_queue_environment,
    shared_create_granted,
    shared_use_granted,
    target_access,
    association_matches_test_policy,
    validate_target_policy,
    verify_preset_locks,
    verify_rendered_plan,
)

PIN_A = "SHA256:" + "A" * 43
PIN_B = "SHA256:" + "B" * 43
PIN_C = "SHA256:" + "C" * 43
ROUTE_PIN = "SHA256:" + "D" * 43
CLEAN_IMAGE = "/scratch/operator/prepared/benchmark.sif"
IMAGE_DIGEST = "sha256:" + "0123456789abcdef" * 4
SECRET_TOKEN_HASH = "secret-token-hash-must-not-leak"

CONTAINER = ContainerConfig(
    runtime="apptainer",
    storage_root="/scratch/operator/computemcp",
    image="docker://ubuntu:24.04",
    gpus=("nvidia",),
    build_location="login",
)
DEV_RECIPE = SimpleNamespace(
    image="docker://ubuntu:24.04",
    gpus=("nvidia",),
    sandbox=None,
    build_location="login",
    architecture=None,
    container_user="developer",
    root_mode=None,
    clean_image=None,
    image_digest=None,
)


def _gpu_stages() -> Mapping[str, SlurmStageConfig]:
    return MappingProxyType(
        {
            "sbatch": SlurmStageConfig(
                options={"ntasks-per-node": 1},
                mapping={
                    "nodes": "nodes",
                    "gpus-per-node": "gres",
                    "cpus-per-node": "cpus-per-task",
                    "memory-per-node": "mem",
                    "exclusive": "exclusive",
                },
            ),
            "srun": SlurmStageConfig(
                options={"ntasks-per-node": 1, "cpu-bind": "none"},
                mapping={
                    "nodes": "nodes",
                    "cpus-per-node": "cpus-per-task",
                },
            ),
        }
    )


def _cpu_stages() -> Mapping[str, SlurmStageConfig]:
    return MappingProxyType(
        {
            "sbatch": SlurmStageConfig(
                options={"ntasks-per-node": 1},
                mapping={
                    "nodes": "nodes",
                    "cpus-per-node": "cpus-per-task",
                    "memory-per-node": "mem",
                },
            ),
            "srun": SlurmStageConfig(
                options={"ntasks-per-node": 1, "cpu-bind": "none"},
                mapping={
                    "nodes": "nodes",
                    "cpus-per-node": "cpus-per-task",
                },
            ),
        }
    )


def _profile(
    name: str,
    partition: str,
    node: tuple[int, int, int],
    allocation: AllocationConfig,
    caps: tuple[int, int, int, int],
    times: tuple[int, int],
    environments: dict[str, QueueEnvironment],
    *,
    default_environment: str | None = None,
    provision_env: QueueProvisionEnv | None = None,
    test: QueueTestPolicy | None = None,
    account: str = "project123",
    qos: str = "normal",
    stages: Mapping[str, SlurmStageConfig] | None = None,
) -> QueueProfile:
    return QueueProfile(
        name=name,
        partition=partition,
        association=Association(
            account=account, use_site_account=False, qos=qos, use_site_qos=False
        ),
        node=NodeShape(cpus=node[0], gpus=node[1], memory_mib=node[2]),
        allocation=allocation,
        stages=stages or _gpu_stages(),
        max_nodes=caps[0],
        max_gpus_per_node=caps[1],
        max_cpus_per_node=caps[2],
        max_mem_mib_per_node=caps[3],
        max_time_minutes=times[0],
        default_time_minutes=times[1],
        environments=MappingProxyType(environments),
        default_environment=default_environment,
        provision_env=provision_env or QueueProvisionEnv(),
        test=test,
    )


def _dev_env_v100() -> QueueEnvironment:
    return resolve_queue_environment(
        "development",
        container=CONTAINER,
        recipe=DEV_RECIPE,
        local={
            "architecture": "x86_64",
            "root_mode": "fakeroot",
            "host_key_sha256": PIN_A,
            "gpus-per-node": 1,
            "walltime": "02:00:00",
        },
    )


def _benchmark_env() -> QueueEnvironment:
    return resolve_queue_environment(
        "benchmark",
        container=CONTAINER,
        recipe=None,
        local={
            "architecture": "x86_64",
            "container_user": "runner",
            "root_mode": "clean",
            "clean-image": CLEAN_IMAGE,
            "image-digest": IMAGE_DIGEST,
            "host_key_sha256": PIN_B,
            "gpus-per-node": 4,
            "walltime": "06:00:00",
        },
    )


def _dev_env_h100() -> QueueEnvironment:
    return resolve_queue_environment(
        "development",
        container=CONTAINER,
        recipe=DEV_RECIPE,
        local={
            "architecture": "x86_64",
            "build-location": "compute",
            "host_key_sha256": PIN_C,
            "gpus-per-node": 2,
            "walltime": "01:00:00",
        },
    )


def _next_test_policy() -> QueueTestPolicy:
    return QueueTestPolicy(
        partition="gpu-next",
        accounts=None,
        qos=None,
        pairs=(("project123", "normal"),),
        max_nodes=1,
        max_gpus_per_node=1,
        max_cpus_per_node=16,
        max_mem_mib_per_node=64000,
        max_time_minutes=10,
        max_attempts_per_draft=5,
        min_interval_seconds=15,
    )


def _complete_policy(
    *,
    v100_profile: QueueProfile | None = None,
    h100_profile: QueueProfile | None = None,
    shared_queue: str | None = None,
    default_queue: str | None = "gpu-v100",
    inspect_fields: frozenset[str] | None = None,
) -> TargetSlurmPolicy:
    v100_envs = {
        "development": _dev_env_v100(),
        "benchmark": _benchmark_env(),
    }
    h100_envs = {"development": _dev_env_h100()}
    v100 = v100_profile or _profile(
        "gpu-v100",
        "gpu-v100-int",
        (48, 4, 300000),
        AllocationConfig(
            single_node="gpu-proportional",
            multi_node="full",
            max_nodes=2,
        ),
        (2, 4, 48, 300000),
        (720, 60),
        v100_envs,
        default_environment="development",
        provision_env=QueueProvisionEnv(
            login=("module load apptainer",),
            compute=("module load apptainer", "module load openmpi/4.1"),
        ),
    )
    h100 = h100_profile or _profile(
        "gpu-h100",
        "gpu-h100",
        (128, 8, 1024000),
        AllocationConfig(
            single_node="gpu-proportional",
            multi_node="full",
            max_nodes=2,
        ),
        (1, 8, 128, 1024000),
        (240, 30),
        h100_envs,
        default_environment="development",
    )
    stub_cpu = StubQueue(
        name="cpu-new", partition="cpu-new", explicit_partition=False
    )
    stub_next = StubQueue(
        name="next",
        partition="gpu-next",
        explicit_partition=True,
        test=_next_test_policy(),
    )
    fields = (
        inspect_fields
        if inspect_fields is not None
        else frozenset(
            {
                "partition-limits",
                "node-shapes",
                "gpu-types",
                "own-associations",
            }
        )
    )
    return TargetSlurmPolicy(
        cluster_id=None,
        resource_pool="rosi-site",
        default_queue=default_queue,
        shared_queue=shared_queue,
        inspect=InspectionPolicy(
            operations=frozenset(
                {"partitions", "jobs", "accounting", "diagnose"}
            ),
            timeout_seconds=10,
            max_output_bytes=262144,
            cache_seconds=30,
            fields=fields,
        ),
        queues=MappingProxyType(
            {
                "gpu-v100": v100,
                "gpu-h100": h100,
                "cpu-new": stub_cpu,
                "next": stub_next,
            }
        ),
    )


def _complete_recipes() -> MappingProxyType:
    return MappingProxyType({"development": DEV_RECIPE})


def _with_target_field(target: TargetConfig, **updates):
    known = {field.name for field in dataclasses.fields(target)}
    replace_kwargs = {
        key: value for key, value in updates.items() if key in known
    }
    extra = {
        key: value for key, value in updates.items() if key not in known
    }
    result = (
        dataclasses.replace(target, **replace_kwargs)
        if replace_kwargs
        else target
    )
    for key, value in extra.items():
        object.__setattr__(result, key, value)
    return result


def _make_target(
    policy: TargetSlurmPolicy | None = None,
    *,
    container: ContainerConfig = CONTAINER,
    home_base: str | None = "/scratch/operator/homes",
) -> TargetConfig:
    target = TargetConfig(
        name="rosi",
        user="site-login",
        transport=TransportConfig(kind="tunnel", ssh_targets=("rosi",)),
        container_user="ubuntu",
        client_key="/home/operator/.ssh/computemcp",
        route_host_key_sha256=ROUTE_PIN,
        host_key_check="on",
        job_transport="mux",
        home_base=home_base,
        root_mode="fakeroot",
        container=container,
        bundle=BundleConfig(source="computemcp-container"),
        allocation=AllocationConfig(
            single_node="gpu-proportional",
            multi_node="full",
            max_nodes=2,
        ),
        slurm_policy=policy if policy is not None else _complete_policy(),
    )
    return _with_target_field(
        target, environment_recipes=_complete_recipes()
    )


def _alpaka_policy() -> ClientSlurmPolicy:
    return ClientSlurmPolicy(
        access=MappingProxyType(
            {
                "rosi": TargetAccess(
                    max_jobs=2,
                    shared_create=False,
                    queues=MappingProxyType(
                        {
                            "gpu-v100": QueueAccess(
                                environments=frozenset(
                                    {"development", "benchmark"}
                                ),
                                max_jobs=2,
                            ),
                            "gpu-h100": QueueAccess(
                                environments=frozenset({"development"}),
                                max_jobs=1,
                            ),
                            "cpu-new": QueueAccess(),
                            "next": QueueAccess(
                                test=True, associations=True
                            ),
                        }
                    ),
                )
            }
        )
    )


def _restricted_policy() -> ClientSlurmPolicy:
    return ClientSlurmPolicy(
        access=MappingProxyType(
            {
                "rosi": TargetAccess(
                    max_jobs=1,
                    shared_create=False,
                    queues=MappingProxyType(
                        {
                            "gpu-v100": QueueAccess(
                                environments=frozenset({"development"}),
                                max_jobs=1,
                            )
                        }
                    ),
                )
            }
        )
    )


def _make_clients() -> dict[str, ClientConfig]:
    return {
        "alpaka": ClientConfig(
            client_id="alpaka",
            token_sha256=SECRET_TOKEN_HASH,
            targets=("rosi",),
            label="Alpaka development",
            slurm_policy=_alpaka_policy(),
        ),
        "restricted": ClientConfig(
            client_id="restricted",
            token_sha256="restricted-token-hash",
            targets=("rosi",),
            label="Development only",
            slurm_policy=_restricted_policy(),
        ),
    }


def _pool() -> ResourcePoolPolicy:
    return ResourcePoolPolicy(
        name="rosi-site",
        max_active_jobs=8,
        max_total_nodes=8,
        max_total_gpus=32,
        max_total_cpus=768,
        max_total_memory_mib=8192000,
        max_submissions_per_minute=10,
        max_inspections_per_minute=30,
        max_tests_per_minute=4,
        partitions=MappingProxyType(
            {
                "gpu-v100-int": PoolLimits(
                    max_active_jobs=4,
                    max_total_nodes=4,
                    max_total_gpus=16,
                )
            }
        ),
    )


def _build(
    target: TargetConfig,
    clients: dict[str, ClientConfig],
    *,
    config_version: int = 2,
):
    kwargs = dict(
        server=ServerConfig(),
        ssh=SSHConfig(),
        sessions=SessionConfig(),
        targets={"rosi": target},
        clients=clients,
        config_path="/tmp/computeMCP-v2-fixture.toml",
        raw={},
        resource_pools=MappingProxyType({"rosi-site": _pool()}),
    )
    try:
        config = GatewayConfig(config_version=config_version, **kwargs)
    except TypeError:
        config = GatewayConfig(**kwargs)
        object.__setattr__(config, "config_version", config_version)
    snapshot = build_policy_snapshot(config)
    object.__setattr__(config, "policy_snapshot", snapshot)
    return config, snapshot


def _fixture(
    *,
    policy: TargetSlurmPolicy | None = None,
    target: TargetConfig | None = None,
    clients: dict[str, ClientConfig] | None = None,
    config_version: int = 2,
):
    target_obj = target if target is not None else _make_target(policy)
    client_map = clients if clients is not None else _make_clients()
    config, snapshot = _build(
        target_obj, client_map, config_version=config_version
    )
    return config, snapshot, target_obj


def _plan(
    snapshot,
    *,
    principal: str = "alpaka",
    target: str = "rosi",
    mode: str = "preview",
    **kwargs,
):
    return resolve_effective_plan(
        snapshot,
        PlanInput(principal=principal, target=target, **kwargs),
        mode=mode,
    )


def _per_node(plan) -> tuple[int, int, int, int]:
    nodes = plan.resources.nodes
    return (
        nodes,
        plan.resources.gpus // nodes,
        plan.resources.cpus // nodes,
        plan.resources.memory_mib // nodes,
    )


def _replace_queue(
    policy: TargetSlurmPolicy, name: str, queue: QueueProfile | StubQueue
) -> TargetSlurmPolicy:
    queues = dict(policy.queues)
    queues[name] = queue
    return dataclasses.replace(
        policy, queues=MappingProxyType(queues)
    )


def _replace_client_policy(
    clients: dict[str, ClientConfig],
    principal: str,
    policy: ClientSlurmPolicy,
) -> dict[str, ClientConfig]:
    updated = dict(clients)
    old = updated[principal]
    updated[principal] = dataclasses.replace(old, slurm_policy=policy)
    return updated


_LOCKED_CPU_MEM_DEFINITIONS = """
[presets.locked-cpu-mem]
target = "rosi"
queue = "q-v100"
environment = "development"
allocation.nodes = 1
allocation.gpus-per-node = 1
allocation.cpus-per-node = 12
allocation.mem-per-node = "75000M"
slurm.sbatch.time = "00:30:00"
"""


def _locked_cpu_mem_plan():
    import test_presets_policy_v2 as preset_fixture

    _, snapshot = preset_fixture._build(
        definitions_toml=_LOCKED_CPU_MEM_DEFINITIONS,
        grants={"ci": (("locked-cpu-mem", 1),)},
    )
    return resolve_effective_plan(
        snapshot,
        PlanInput(principal="ci", target="locked-cpu-mem"),
        mode="preview",
    )


# -- Example A-D fixtures and recipe precedence ---------------------------

def test_examples_a_d_complete_fixture_recipe_precedence_no_synthetic_targets():
    config, snapshot, target = _fixture()
    validate_target_policy(target)
    assert snapshot.config_version == 2
    assert set(config.targets) == {"rosi"}
    assert target.environment_of is None
    assert snapshot.targets["rosi"].queues.keys() == {
        "gpu-v100",
        "gpu-h100",
        "cpu-new",
        "next",
    }
    v100 = snapshot.targets["rosi"].queues["gpu-v100"]
    h100 = snapshot.targets["rosi"].queues["gpu-h100"]
    cpu_new = snapshot.targets["rosi"].queues["cpu-new"]
    nxt = snapshot.targets["rosi"].queues["next"]
    assert isinstance(cpu_new, StubQueue) and cpu_new.explicit_partition is False
    assert cpu_new.partition == "cpu-new"
    assert isinstance(nxt, StubQueue) and nxt.explicit_partition is True
    assert nxt.partition == "gpu-next" and nxt.test is not None

    # Recipe precedence: T.container -> same-named T.environments -> local.
    dev_v100 = v100.environments["development"]
    assert dev_v100.image == "docker://ubuntu:24.04"
    assert dev_v100.gpus == ("nvidia",)
    assert dev_v100.container_user == "developer"
    assert dev_v100.build_location == "login"
    assert dev_v100.architecture == "x86_64"
    assert dev_v100.host_key_sha256 == PIN_A
    assert dev_v100.defaults_origin["image"] == "recipe"
    assert dev_v100.defaults_origin["gpus"] == "recipe"
    assert dev_v100.defaults_origin["container_user"] == "recipe"
    assert dev_v100.defaults_origin["architecture"] == "local"
    assert dev_v100.defaults_origin["host_key_sha256"] == "local"

    benchmark = v100.environments["benchmark"]
    # Benchmark is local only and inherits the generic container defaults.
    assert benchmark.container_user == "runner"
    assert benchmark.root_mode == "clean"
    assert benchmark.clean_image == CLEAN_IMAGE
    assert benchmark.image_digest == IMAGE_DIGEST
    assert benchmark.build_location == "login"
    assert benchmark.defaults_origin["image"] == "container"
    assert benchmark.defaults_origin["build_location"] == "container"
    assert benchmark.defaults_origin["root_mode"] == "local"
    assert benchmark.defaults_origin["container_user"] == "local"
    assert benchmark.host_key_sha256 == PIN_B

    dev_h100 = h100.environments["development"]
    assert dev_h100.image == "docker://ubuntu:24.04"
    assert dev_h100.container_user == "developer"
    assert dev_h100.build_location == "compute"
    assert dev_h100.defaults_origin["build_location"] == "local"
    assert dev_h100.gpus_per_node == 2
    assert dev_h100.host_key_sha256 == PIN_C

    # Example A-style local-only benchmark keeps its explicit image path.
    example_benchmark = resolve_queue_environment(
        "benchmark",
        container=CONTAINER,
        recipe=None,
        local={
            "image": "docker://example.invalid/benchmark:1",
            "gpus": ["nvidia"],
            "architecture": "x86_64",
            "build-location": "compute",
            "host_key_sha256": PIN_B,
            "nodes": 1,
            "gpus-per-node": 4,
            "walltime": "06:00:00",
        },
    )
    assert example_benchmark.image == "docker://example.invalid/benchmark:1"
    assert example_benchmark.build_location == "compute"
    assert example_benchmark.defaults_origin["image"] == "local"
    # An empty vendor list clears inherited GPU integration.
    cleared = resolve_queue_environment(
        "cpu",
        container=CONTAINER,
        recipe=DEV_RECIPE,
        local={"gpus": []},
    )
    assert cleared.gpus == ()
    assert cleared.defaults_origin["gpus"] == "local"

    # Three queue-local deployments; the target recipe creates no child target.
    ids = {
        deployment_id_for("rosi", "gpu-v100", "development"),
        deployment_id_for("rosi", "gpu-v100", "benchmark"),
        deployment_id_for("rosi", "gpu-h100", "development"),
    }
    assert ids == {
        "rosi/queues/gpu-v100/environments/development",
        "rosi/queues/gpu-v100/environments/benchmark",
        "rosi/queues/gpu-h100/environments/development",
    }
    assert "rosi.development" not in config.targets
    assert (
        recipe_build_revision_for(target, v100, "development")
        != recipe_build_revision_for(target, h100, "development")
    )
    assert (
        deployment_digest_for(target, v100, "development")
        != deployment_digest_for(target, h100, "development")
    )
    # Recipes cannot own host pins, allocation defaults or inheritance chains.
    for bad_recipe in (
        {"image": "docker://ubuntu:24.04", "host_key_sha256": PIN_A},
        {"image": "docker://ubuntu:24.04", "nodes": 1},
        {"inherit": "development"},
        {"host-home": "/root"},
    ):
        with pytest.raises(ConfigError):
            resolve_queue_environment(
                "bad", container=CONTAINER, recipe=bad_recipe
            )


# -- Environment default selection and fail-closed fallback --------------

def test_environment_default_implicit_and_failure_no_fallback():
    _cfg, snapshot, _target = _fixture()
    # Omitted queue and environment select the configured defaults.
    plan = _plan(snapshot)
    assert plan.queue == "gpu-v100"
    assert plan.environment == "development"
    assert dict(plan.requested_selectors) == {
        "queue": {"omitted": True},
        "environment": {"omitted": True},
    }
    explicit = _plan(snapshot, queue="gpu-v100", environment="benchmark")
    assert explicit.environment == "benchmark"
    assert dict(explicit.requested_selectors) == {
        "queue": {"named": "gpu-v100"},
        "environment": {"named": "benchmark"},
    }

    # Exactly one environment may omit default-environment and is implicit.
    policy = _complete_policy()
    h100 = policy.queues["gpu-h100"]
    assert isinstance(h100, QueueProfile)
    policy = _replace_queue(
        policy,
        "gpu-h100",
        dataclasses.replace(h100, default_environment=None),
    )
    _c2, snap2, _ = _fixture(policy=policy)
    implicit = _plan(snap2, queue="gpu-h100")
    assert implicit.environment == "development"

    # Multiple environments without a default fail deterministically.
    policy = _complete_policy()
    v100 = policy.queues["gpu-v100"]
    assert isinstance(v100, QueueProfile)
    policy = _replace_queue(
        policy,
        "gpu-v100",
        dataclasses.replace(v100, default_environment=None),
    )
    _c3, snap3, _ = _fixture(policy=policy)
    errors = []
    for _ in range(2):
        with pytest.raises(PolicyError) as excinfo:
            _plan(snap3, queue="gpu-v100")
        errors.append((excinfo.value.code, excinfo.value.safe_message))
    assert errors[0] == errors[1]
    assert "development" not in errors[0][1]
    assert "benchmark" not in errors[0][1]
    # An explicit authorized alternative still works.
    assert _plan(snap3, queue="gpu-v100", environment="development").environment == "development"
    assert _plan(snap3, queue="gpu-v100", environment="benchmark").environment == "benchmark"

    # Missing default reference fails closed without fallback.
    policy = _complete_policy()
    v100 = policy.queues["gpu-v100"]
    policy = _replace_queue(
        policy,
        "gpu-v100",
        dataclasses.replace(v100, default_environment="missing"),
    )
    _c4, snap4, _ = _fixture(policy=policy)
    with pytest.raises(PolicyError):
        _plan(snap4, queue="gpu-v100")
    assert _plan(snap4, queue="gpu-v100", environment="development").environment == "development"

    # Unauthorized default fails closed and never falls back to a granted env.
    policy = _complete_policy()
    v100 = policy.queues["gpu-v100"]
    policy = _replace_queue(
        policy,
        "gpu-v100",
        dataclasses.replace(v100, default_environment="benchmark"),
    )
    _c5, snap5, _ = _fixture(policy=policy)
    with pytest.raises(PolicyDenied) as excinfo:
        _plan(snap5, principal="restricted", queue="gpu-v100")
    assert "benchmark" not in excinfo.value.safe_message
    assert (
        _plan(
            snap5,
            principal="restricted",
            queue="gpu-v100",
            environment="development",
        ).environment
        == "development"
    )


# -- Example E plan table, CPU-only queues and node conflicts ------------

def test_example_e_table_cpu_only_caps_full_node_conflicts_no_remote(
    monkeypatch,
):
    import socket

    def _no_network(*_args, **_kwargs):  # pragma: no cover - must not run
        raise AssertionError("resolver must not open a socket")

    monkeypatch.setattr(socket, "socket", _no_network)
    _cfg, snapshot, _target = _fixture()

    rows = [
        ({}, (1, 1, 12, 75000), 120, "development"),
        ({"queue": "gpu-v100", "environment": "development", "overrides": {"gpus-per-node": 2}}, (1, 2, 24, 150000), 120, "development"),
        ({"queue": "gpu-v100", "environment": "benchmark"}, (1, 4, 48, 300000), 360, "benchmark"),
        ({"queue": "gpu-v100", "environment": "development", "overrides": {"nodes": 2}}, (2, 4, 48, 300000), 120, "development"),
    ]
    plans = []
    for kwargs, (nodes, gpus, cpus, mem), walltime, env_name in rows:
        plan = _plan(snapshot, **kwargs)
        assert _per_node(plan) == (nodes, gpus, cpus, mem)
        assert plan.walltime_minutes == walltime
        assert plan.environment == env_name
        verify_rendered_plan(plan, plan.rendered)
        plans.append(plan)

    default_plan, dev2, benchmark, multifull = plans
    assert "--gres=gpu:1" in default_plan.rendered.sbatch_argv
    assert "--cpus-per-task=12" in default_plan.rendered.sbatch_argv
    assert "--mem=75000M" in default_plan.rendered.sbatch_argv
    assert "--time=02:00:00" in default_plan.rendered.sbatch_argv
    assert default_plan.defaults_origin["walltime_minutes"] == "environment"
    assert default_plan.defaults_origin["gpus-per-node"] == "environment"
    assert dev2.defaults_origin["gpus-per-node"] == "request"
    assert benchmark.root_mode == "clean"
    assert benchmark.clean_image == CLEAN_IMAGE
    assert benchmark.container_user == "runner"
    assert multifull.allocation_mode == "full"
    assert multifull.resources.nodes == 2
    # Environment partial default was cleared for the multi-node full request.
    assert "gpus-per-node" not in multifull.defaults_origin
    assert "-gres=gpu:2" not in multifull.rendered.sbatch_argv
    assert "--gres=gpu:4" in multifull.rendered.sbatch_argv

    # Over-cap overrides and full-node conflicts are rejected before dispatch.
    for bad in (
        {"overrides": {"gpus-per-node": 5}},
        {"overrides": {"cpus-per-node": 49}},
        {"overrides": {"mem-per-node": "300001M"}},
        {"overrides": {"nodes": 3}},
        {"walltime": "12:00:01"},
        {"overrides": {"nodes": 2, "gpus-per-node": 2}},
    ):
        with pytest.raises(PolicyError):
            _plan(snapshot, queue="gpu-v100", **bad)

    # The max-nodes check in the allocation merge helper is translated at the
    # resolver boundary instead of leaking a raw ConfigError.
    with pytest.raises(PlanInvalid) as excinfo:
        _plan(snapshot, queue="gpu-v100", overrides={"nodes": 3})
    assert excinfo.value.code == "plan_invalid"
    assert "max-nodes" in excinfo.value.safe_message

    # The same fail-closed translation applies when a queue max-nodes cap is
    # lower than the configured allocation cap.
    low_caps_policy = _complete_policy(
        v100_profile=dataclasses.replace(
            _complete_policy().queues["gpu-v100"], max_nodes=1
        )
    )
    _c_low, snap_low, _ = _fixture(policy=low_caps_policy)
    with pytest.raises(PlanInvalid) as excinfo:
        _plan(snap_low, queue="gpu-v100", overrides={"nodes": 2})
    assert excinfo.value.code == "plan_invalid"
    assert "max-nodes" in excinfo.value.safe_message

    # Named-queue mode changes keep invalid_request semantics even when the
    # merge helper would reject the multi-node mode first.
    for bad_mode in ("gpu-proportional", "exclusive"):
        with pytest.raises(PolicyError) as excinfo:
            _plan(
                snapshot,
                queue="gpu-v100",
                overrides={"nodes": 2, "mode": bad_mode},
            )
        assert excinfo.value.code == "invalid_request"

    # Inconsistent environment defaults are rejected at validation time.
    policy = _complete_policy()
    v100 = policy.queues["gpu-v100"]
    bad_env = dataclasses.replace(
        v100.environments["development"],
        nodes=2,
        gpus_per_node=1,
    )
    bad_profile = dataclasses.replace(
        v100,
        environments=MappingProxyType(
            {
                "development": bad_env,
                "benchmark": v100.environments["benchmark"],
            }
        ),
    )
    policy = _replace_queue(policy, "gpu-v100", bad_profile)
    _c_bad, snap_bad, target_bad = _fixture(policy=policy)
    with pytest.raises(ConfigError):
        validate_target_policy(target_bad)
    with pytest.raises(PlanInvalid) as excinfo:
        _plan(snap_bad, queue="gpu-v100", environment="development")
    assert excinfo.value.code == "plan_invalid"

    # CPU-only queue: gpus = [] clears inherited vendor integration and the
    # plan/renderer emits no GPU request.
    cpu_env = resolve_queue_environment(
        "cpu",
        container=CONTAINER,
        recipe=DEV_RECIPE,
        local={
            "gpus": [],
            "architecture": "x86_64",
            "host_key_sha256": PIN_A,
            "cpus-per-node": 8,
            "walltime": "00:30:00",
        },
    )
    assert cpu_env.gpus == ()
    cpu_profile = _profile(
        "cpu",
        "cpu",
        (64, 0, 128000),
        AllocationConfig(
            single_node="cpu-proportional",
            multi_node="full",
            max_nodes=1,
        ),
        (1, 0, 64, 128000),
        (120, 20),
        {"cpu": cpu_env},
        default_environment="cpu",
        stages=_cpu_stages(),
    )
    policy = _complete_policy()
    policy = dataclasses.replace(
        policy,
        queues=MappingProxyType({**policy.queues, "cpu": cpu_profile}),
    )
    clients = _make_clients()
    alpaka_access = clients["alpaka"].slurm_policy.access["rosi"]
    alpaka_alpaka = dataclasses.replace(
        alpaka_access,
        queues=MappingProxyType(
            {
                **alpaka_access.queues,
                "cpu": QueueAccess(
                    environments=frozenset({"cpu"}), max_jobs=1
                ),
            }
        ),
    )
    clients["alpaka"] = dataclasses.replace(
        clients["alpaka"],
        slurm_policy=dataclasses.replace(
            clients["alpaka"].slurm_policy,
            access=MappingProxyType({"rosi": alpaka_alpaka}),
        ),
    )
    _c_cpu, snap_cpu, _ = _fixture(policy=policy, clients=clients)
    cpu_plan = _plan(snap_cpu, queue="cpu")
    assert _per_node(cpu_plan) == (1, 0, 8, 16000)
    assert cpu_plan.allocation_mode == "cpu-proportional"
    assert not any("gres" in arg or "gpu" in arg for arg in cpu_plan.rendered.sbatch_argv)
    assert "--cpus-per-task=8" in cpu_plan.rendered.sbatch_argv
    with pytest.raises(PolicyError):
        _plan(snap_cpu, queue="cpu", overrides={"gpus-per-node": 1})


# -- Access isolation, inherited environments, dotted/wildcard ----------

def test_two_users_local_inherited_envs_dotted_wildcard_hidden_no_disclosure():
    cfg, snapshot, _target = _fixture()
    caps_a = snapshot.capabilities("alpaka", "rosi")
    caps_r = snapshot.capabilities("restricted", "rosi")
    assert set(caps_a.queue_profiles) == {
        "gpu-v100",
        "gpu-h100",
        "cpu-new",
        "next",
    }
    assert set(caps_r.queue_profiles) == {"gpu-v100"}
    assert set(
        caps_a.queue_profiles["gpu-v100"]["environments"]
    ) == {"development", "benchmark"}
    assert set(
        caps_r.queue_profiles["gpu-v100"]["environments"]
    ) == {"development"}
    dumped_r = json.dumps(caps_r.to_dict())
    for hidden in (
        "benchmark",
        "gpu-h100",
        "cpu-new",
        "next",
        "gpu-next",
        "module load",
        PIN_A,
        PIN_B,
        PIN_C,
    ):
        assert hidden not in dumped_r
    assert SECRET_TOKEN_HASH not in json.dumps(
        caps_a.to_dict(), sort_keys=True
    )

    # No second entry point: unauthorized environment/queue are indistinguishable
    # from unknown names, and dotted/legacy-looking selectors do not bypass.
    with pytest.raises(PolicyError) as hidden_env:
        _plan(
            snapshot,
            principal="restricted",
            queue="gpu-v100",
            environment="benchmark",
        )
    with pytest.raises(PolicyError) as unknown_env:
        _plan(
            snapshot,
            principal="restricted",
            queue="gpu-v100",
            environment="not-a-real-env",
        )
    assert hidden_env.value.code == unknown_env.value.code == "not_found"
    assert hidden_env.value.safe_message == unknown_env.value.safe_message
    with pytest.raises(PolicyError) as hidden_queue:
        _plan(snapshot, principal="restricted", queue="gpu-h100")
    with pytest.raises(PolicyError) as unknown_queue:
        _plan(snapshot, principal="restricted", queue="nope")
    assert hidden_queue.value.code == unknown_queue.value.code == "not_found"
    assert "gpu-h100" not in hidden_queue.value.safe_message
    with pytest.raises(PolicyError):
        _plan(snapshot, principal="restricted", queue="gpu-v100.development")
    with pytest.raises(PolicyError):
        _plan(snapshot, target="rosi.development")
    # Same environment name on another queue is a separate grant.
    with pytest.raises(PolicyError):
        _plan(
            snapshot,
            principal="restricted",
            queue="gpu-h100",
            environment="development",
        )

    # A target-level access entry without a queue entry grants no queue rights
    # and exposes no queue names.
    clients = _make_clients()
    clients["targetonly"] = ClientConfig(
        client_id="targetonly",
        token_sha256="target-only-hash",
        targets=("rosi",),
        slurm_policy=ClientSlurmPolicy(
            access=MappingProxyType(
                {
                    "rosi": TargetAccess(
                        max_jobs=1,
                        shared_create=False,
                        queues=MappingProxyType({}),
                    )
                }
            )
        ),
    )
    _c2, snap2, _ = _fixture(clients=clients)
    caps_t = snap2.capabilities("targetonly", "rosi")
    assert dict(caps_t.queue_profiles) == {}
    assert caps_t.queue_environments is True
    with pytest.raises(PolicyError):
        _plan(snap2, principal="targetonly", queue="gpu-v100")
    with pytest.raises(PolicyDenied):
        _plan(snap2, principal="targetonly")
    assert "gpu-v100" not in json.dumps(caps_t.to_dict())
    assert "development" not in json.dumps(caps_t.to_dict())

    # Wildcards/duplicates are rejected by the policy types.
    with pytest.raises(ConfigError):
        QueueAccess(environments=frozenset({"*"}))
    with pytest.raises(ConfigError):
        TargetAccess(queues={"*": QueueAccess()})
    with pytest.raises(ConfigError):
        QueueEnvironment(name="*", image="docker://ubuntu:24.04")
    assert environment_granted(
        _alpaka_policy(), "rosi", "gpu-v100", "development"
    )
    assert not environment_granted(
        _restricted_policy(), "rosi", "gpu-v100", "benchmark"
    )
    assert queue_environments_granted(
        _restricted_policy(), "rosi", "gpu-v100"
    ) == frozenset({"development"})


# -- Privileged keys, injected values and target validation guards -------

@pytest.mark.parametrize(
    "key",
    [
        "partition",
        "account",
        "qos",
        "max-nodes",
        "max-gpus-per-node",
        "max-cpus-per-node",
        "max-mem-per-node",
        "max-time",
        "default-time",
        "stages",
        "provision-env",
        "runtime",
        "route",
        "commands",
        "host-home",
        "private_key",
        "client_key",
        "default-environment",
    ],
)
def test_privileged_local_keys_and_injected_values_rejected(key):
    with pytest.raises(ConfigError):
        resolve_queue_environment(
            "development",
            container=CONTAINER,
            recipe=DEV_RECIPE,
            local={key: "value"},
        )


def test_clean_root_container_user_and_validate_target_guards(monkeypatch):
    # Injected shell/option text is rejected in every editable field.
    for local in (
        {"image": "ubuntu:24.04 --wrap=evil"},
        {"image": "ubuntu:24.04\n--wrap=evil"},
        {"architecture": "x86_64;rm"},
        {"container_user": "root"},
        {"container_user": "Bad User"},
        {"root_mode": "root"},
        {"clean-image": "/scratch/../etc/passwd"},
        {"image-digest": "sha256:short"},
    ):
        with pytest.raises(ConfigError):
            resolve_queue_environment(
                "development", container=CONTAINER, local=local
            )
    # Clean mode requires both artifact and digest; explicit local/recipe image
    # or build-location conflicts are rejected; inherited container defaults are
    # accepted (already verified by the benchmark fixture).
    for local in (
        {"root_mode": "clean", "clean-image": CLEAN_IMAGE},
        {"root_mode": "clean", "image-digest": IMAGE_DIGEST},
        {
            "root_mode": "clean",
            "clean-image": CLEAN_IMAGE,
            "image-digest": IMAGE_DIGEST,
            "image": "docker://example.invalid/benchmark:1",
        },
        {
            "root_mode": "clean",
            "clean-image": CLEAN_IMAGE,
            "image-digest": IMAGE_DIGEST,
            "build-location": "compute",
        },
    ):
        with pytest.raises(ConfigError):
            resolve_queue_environment(
                "benchmark", container=CONTAINER, local=local
            )
    recipe_conflict = SimpleNamespace(
        image="docker://ubuntu:24.04",
        gpus=("nvidia",),
        sandbox=None,
        build_location="compute",
        architecture=None,
        container_user="runner",
        root_mode="clean",
        clean_image=CLEAN_IMAGE,
        image_digest=IMAGE_DIGEST,
    )
    with pytest.raises(ConfigError):
        resolve_queue_environment(
            "benchmark", container=CONTAINER, recipe=recipe_conflict
        )
    # Explicit root_mode conflict is rejected; effective root user is validated.
    _c, snap, _t = _fixture()
    with pytest.raises(PlanInvalid):
        _plan(
            snap,
            queue="gpu-v100",
            environment="development",
            root_mode="clean",
        )
    with pytest.raises(PlanInvalid):
        _plan(
            snap,
            queue="gpu-v100",
            environment="benchmark",
            root_mode="fakeroot",
        )
    # Clean mode target default fails closed without artifact/digest on a
    # fakeroot-only environment.
    policy = _complete_policy()
    v100 = policy.queues["gpu-v100"]
    dev_no_clean = dataclasses.replace(
        v100.environments["development"], root_mode=None
    )
    policy = _replace_queue(
        policy,
        "gpu-v100",
        dataclasses.replace(
            v100,
            environments=MappingProxyType(
                {
                    "development": dev_no_clean,
                    "benchmark": v100.environments["benchmark"],
                }
            ),
        ),
    )
    target = _with_target_field(
        _make_target(policy), root_mode="clean"
    )
    _c2, snap2, _ = _fixture(target=target)
    with pytest.raises(PlanInvalid):
        _plan(snap2, queue="gpu-v100", environment="development")
    # Invalid effective gateway container user fails closed when neither local
    # nor recipe nor target fixes the account.
    monkeypatch.setenv("COMPUTEMCP_SSH_USER", "root")
    policy_no_user = _complete_policy()
    v100_nu = policy_no_user.queues["gpu-v100"]
    dev_nu = dataclasses.replace(
        v100_nu.environments["development"], container_user=None
    )
    policy_no_user = _replace_queue(
        policy_no_user,
        "gpu-v100",
        dataclasses.replace(
            v100_nu,
            environments=MappingProxyType(
                {
                    "development": dev_nu,
                    "benchmark": v100_nu.environments["benchmark"],
                }
            ),
        ),
    )
    target_no_user = _with_target_field(
        _make_target(policy=policy_no_user), container_user=None
    )
    _c3, snap3, _ = _fixture(target=target_no_user)
    with pytest.raises(PlanInvalid):
        _plan(snap3, queue="gpu-v100", environment="development")

    # Policy-level fail-closed guards for v2 target tables.
    base = _complete_policy()
    with pytest.raises(ConfigError):
        validate_target_policy(
            _make_target(
                dataclasses.replace(
                    base,
                    queues=MappingProxyType(
                        {
                            **base.queues,
                            "cpu-new": StubQueue(
                                name="cpu-new",
                                partition="cpu-new",
                                explicit_partition=False,
                            ),
                        }
                    ),
                    default_queue="cpu-new",
                )
            )
        )


# -- Policy parity, costs, summaries and disclosure ----------------------

def test_policy_equal_plans_costs_summaries_and_no_protected_disclosure():
    _cfg, snapshot, _target = _fixture()
    first = _plan(snapshot, queue="gpu-v100", environment="benchmark")
    second = _plan(snapshot, queue="gpu-v100", environment="benchmark")
    assert first.plan_digest == second.plan_digest
    assert first.intent_digest == second.intent_digest
    assert first.rendered.sbatch_argv == second.rendered.sbatch_argv
    assert plan_summary(first) == plan_summary(second)
    summary = plan_summary(first)
    assert summary["environment"] == "benchmark"
    assert summary["deployment_id"] == (
        "rosi/queues/gpu-v100/environments/benchmark"
    )
    assert summary["root_mode"] == "clean"
    assert summary["container_user"] == "runner"
    assert summary["image_digest"] == IMAGE_DIGEST
    assert summary["defaults_origin"]["walltime_minutes"] == "environment"
    assert summary["defaults_origin"]["root_mode"] == "local"
    assert summary["requested_selectors"] == {
        "queue": {"named": "gpu-v100"},
        "environment": {"named": "benchmark"},
    }
    # Sanitized preview/summary/capabilities never expose protected details.
    dumped = json.dumps(summary, sort_keys=True)
    caps_dumped = json.dumps(
        snapshot.capabilities(
            "alpaka", "rosi", environment_support=True
        ).to_dict(),
        sort_keys=True,
    )
    for protected in (
        PIN_A,
        PIN_B,
        PIN_C,
        CLEAN_IMAGE,
        "/scratch/operator/homes",
        "module load",
        SECRET_TOKEN_HASH,
        "ssh_targets",
        "client_key",
    ):
        assert protected not in dumped
        assert protected not in caps_dumped
    assert "/scratch/operator/computemcp" not in dumped
    # Deterministic errors across repeated identical invalid calls.
    errors = []
    for _ in range(2):
        with pytest.raises(PolicyError) as excinfo:
            _plan(snapshot, queue="gpu-v100", overrides={"gpus-per-node": 9})
        errors.append((excinfo.value.code, excinfo.value.safe_message))
    assert errors[0] == errors[1]

    # Capability v2 is additive over legacy fields and reflects transport env
    # support; environment defaults match the Example E table.
    caps_legacy = snapshot.capabilities("alpaka", "rosi")
    caps_env = snapshot.capabilities(
        "alpaka", "rosi", environment_support=True
    )
    assert caps_legacy.capability_version == CAPABILITY_VERSION == 2
    assert caps_legacy.queue_environments is True
    assert caps_legacy.config_versions == (2,)
    assert caps_legacy.environment_support is False
    assert caps_env.environment_support is True
    payload = caps_env.to_dict()
    for key in (
        "target",
        "policy_revision",
        "operations",
        "inspect_operations",
        "queue_profiles",
        "drafts",
        "scheduler_test",
        "shared_create",
        "shared_queue",
        "helper_protocol",
        "capability_version",
        "queue_environments",
        "config_versions",
        "environment_support",
    ):
        assert key in payload
    v100 = payload["queue_profiles"]["gpu-v100"]
    assert v100["environments"]["development"] == {
        "nodes": 1,
        "gpus_per_node": 1,
        "cpus_per_node": 12,
        "mem_per_node_mib": 75000,
        "walltime_minutes": 120,
        "architecture": "x86_64",
    }
    assert v100["environments"]["benchmark"]["gpus_per_node"] == 4
    assert v100["environments"]["benchmark"]["walltime_minutes"] == 360
    assert payload["queue_profiles"]["gpu-h100"]["environments"][
        "development"
    ]["gpus_per_node"] == 2


# -- Empty stubs, guessed aliases and defaults ---------------------------

def test_empty_stub_guessed_alias_defaults_shared_and_no_allocation():
    _cfg, snapshot, _target = _fixture()
    caps_a = snapshot.capabilities("alpaka", "rosi")
    assert caps_a.queue_profiles["cpu-new"]["stub"] is True
    assert caps_a.queue_profiles["cpu-new"]["discovery_only"] is True
    assert caps_a.queue_profiles["cpu-new"]["runnable"] is False
    assert caps_a.queue_profiles["cpu-new"]["can_submit"] is False
    assert caps_a.queue_profiles["cpu-new"]["can_test"] is False
    assert caps_a.queue_profiles["cpu-new"]["can_associate"] is False
    assert caps_a.queue_profiles["cpu-new"]["default_environment"] is None
    assert dict(caps_a.queue_profiles["cpu-new"]["environments"]) == {}
    assert caps_a.queue_profiles["cpu-new"]["partition"] == "cpu-new"

    clients = _make_clients()
    clients["stubonly"] = ClientConfig(
        client_id="stubonly",
        token_sha256="stub-only-hash",
        targets=("rosi",),
        slurm_policy=ClientSlurmPolicy(
            access=MappingProxyType(
                {
                    "rosi": TargetAccess(
                        max_jobs=1,
                        queues=MappingProxyType(
                            {
                                "cpu-new": QueueAccess(),
                                "next": QueueAccess(
                                    test=True, associations=True
                                ),
                            }
                        ),
                    )
                }
            )
        ),
    )
    clients["cpuonly"] = ClientConfig(
        client_id="cpuonly",
        token_sha256="cpu-only-hash",
        targets=("rosi",),
        slurm_policy=ClientSlurmPolicy(
            access=MappingProxyType(
                {
                    "rosi": TargetAccess(
                        max_jobs=1,
                        queues=MappingProxyType({"cpu-new": QueueAccess()}),
                    )
                }
            )
        ),
    )
    _c2, snap2, _ = _fixture(clients=clients)
    caps_cpu = snap2.capabilities("cpuonly", "rosi")
    assert dict(caps_cpu.queue_profiles).keys() == {"cpu-new"}
    assert caps_cpu.drafts is True
    assert "inspect" in caps_cpu.operations
    assert "discover_partitions" in caps_cpu.operations
    assert "preview" not in caps_cpu.operations
    assert "submit" not in caps_cpu.operations
    assert "test" not in caps_cpu.operations
    assert "shared_use" not in caps_cpu.operations
    caps_next = snap2.capabilities("stubonly", "rosi")
    assert "test" in caps_next.operations
    assert "own_associations" in caps_next.operations
    assert "preview" not in caps_next.operations
    assert "submit" not in caps_next.operations

    # Without the matching client entry the stub is hidden entirely.
    caps_r = snap2.capabilities("restricted", "rosi")
    assert "cpu-new" not in caps_r.queue_profiles
    assert "next" not in caps_r.queue_profiles
    for principal, queue in (
        ("restricted", "cpu-new"),
        ("restricted", "next"),
        ("restricted", "gpu-next"),
        ("alpaka", "gpu-next"),
        ("alpaka", "gpu-v100-int"),
    ):
        with pytest.raises(PolicyError) as excinfo:
            _plan(snap2, principal=principal, queue=queue)
        assert excinfo.value.code == "not_found"
    # Guessed alias / physical partition / default-queue stub never fall back.
    for principal in ("alpaka", "stubonly"):
        for queue in ("cpu-new", "next"):
            with pytest.raises(PolicyDenied):
                _plan(snap2, principal=principal, queue=queue)
        with pytest.raises(PolicyDenied):
            _plan(
                snap2,
                principal=principal,
                queue="next",
                kind="shared",
                mode="shared_create",
            )
        with pytest.raises(PolicyError):
            _plan(
                snap2,
                principal=principal,
                queue="next",
                environment="development",
            )
    # A stub can never be default-queue; explicit failure and no fallback.
    policy = _complete_policy()
    policy = dataclasses.replace(policy, default_queue="cpu-new")
    _c3, snap3, _ = _fixture(policy=policy)
    with pytest.raises(PolicyDenied) as excinfo:
        _plan(snap3, principal="alpaka")
    assert "gpu-v100" not in excinfo.value.safe_message
    # A discovery stub with no test policy cannot be tested.
    with pytest.raises(PolicyDenied):
        _plan(snap2, principal="alpaka", queue="cpu-new", mode="test")
    # Shared-use on a stub is not runnable even if configured as shared-queue.
    policy = _complete_policy(shared_queue="next")
    _c4, snap4, _ = _fixture(policy=policy)
    with pytest.raises(PolicyDenied):
        _plan(
            snap4,
            principal="alpaka",
            kind="shared",
            mode="shared_create",
        )


# -- Stub test grants, hidden associations and activation ---------------

def test_stub_test_grant_missing_pair_hidden_assoc_activation_no_submit():
    _cfg, snapshot, _target = _fixture()
    probe = _plan(snapshot, queue="next", mode="test")
    assert probe.rendered.mode == "test_only"
    assert "--test-only" in probe.rendered.sbatch_argv
    assert "--parsable" not in probe.rendered.sbatch_argv
    assert probe.partition == "gpu-next"
    assert probe.association.account == "project123"
    assert probe.association.qos == "normal"
    assert _per_node(probe) == (1, 1, 16, 64000)
    assert probe.walltime_minutes == 10
    assert probe.environment is None
    assert probe.deployment_id is None
    verify_rendered_plan(probe, probe.rendered)
    assert "test" in snapshot.capabilities("alpaka", "rosi").operations
    assert "submit" in snapshot.capabilities("alpaka", "rosi").operations  # via gpu-v100
    caps_cpuonly = snapshot.capabilities("alpaka", "rosi")
    assert caps_cpuonly.queue_profiles["next"]["can_test"] is True
    assert caps_cpuonly.queue_profiles["next"]["can_submit"] is False

    # Only the explicit test grant allows the stub probe.
    clients = _make_clients()
    clients["assoconly"] = ClientConfig(
        client_id="assoconly",
        token_sha256="assoc-only-hash",
        targets=("rosi",),
        slurm_policy=ClientSlurmPolicy(
            access=MappingProxyType(
                {
                    "rosi": TargetAccess(
                        max_jobs=1,
                        queues=MappingProxyType(
                            {"next": QueueAccess(associations=True)}
                        ),
                    )
                }
            )
        ),
    )
    _c2, snap2, _ = _fixture(clients=clients)
    with pytest.raises(PolicyDenied):
        _plan(snap2, principal="assoconly", queue="next", mode="test")
    caps_assoc = snap2.capabilities("assoconly", "rosi")
    assert caps_assoc.queue_profiles["next"]["can_test"] is False
    assert caps_assoc.queue_profiles["next"]["can_associate"] is True

    # Missing or partial test policy associations are rejected by the model.
    for changes in (
        {"pairs": ()},
        {"pairs": None, "accounts": None, "qos": None},
    ):
        with pytest.raises(ConfigError):
            dataclasses.replace(_next_test_policy(), **changes)

    # Below-maximum per-node overrides are accepted by the stub test probe;
    # test-policy maxima remain enforced as upper bounds.
    scaled = _plan(
        snapshot,
        queue="next",
        mode="test",
        overrides={"cpus-per-node": 8},
    )
    assert scaled.rendered.mode == "test_only"
    assert _per_node(scaled) == (1, 1, 8, 32000)
    verify_rendered_plan(scaled, scaled.rendered)
    with pytest.raises(PlanInvalid):
        _plan(
            snapshot,
            queue="next",
            mode="test",
            overrides={"cpus-per-node": 17},
        )
    with pytest.raises(PlanInvalid):
        _plan(
            snapshot,
            queue="next",
            mode="test",
            overrides={"mem-per-node": "64001M"},
        )

    # Hidden association: own-associations requires both field and client flag.
    policy_no_assoc = _complete_policy(
        inspect_fields=frozenset({"partition-limits"})
    )
    _c5, snap5, _ = _fixture(policy=policy_no_assoc)
    caps5 = snap5.capabilities("alpaka", "rosi")
    assert caps5.queue_profiles["next"]["can_associate"] is False
    assert "own_associations" not in caps5.operations
    with pytest.raises(PolicyError):
        _plan(
            snap5,
            queue="next",
            mode="test",
            overrides={"nodes": 2},
        )

    # Activation after configuration: promote the stub to a full queue; the
    # existing test/association-only client gains no environment or submission.
    env = resolve_queue_environment(
        "development",
        container=CONTAINER,
        recipe=DEV_RECIPE,
        local={
            "architecture": "x86_64",
            "host_key_sha256": PIN_A,
            "gpus-per-node": 1,
            "walltime": "00:10:00",
        },
    )
    promoted = _profile(
        "next",
        "gpu-next",
        (64, 1, 64000),
        AllocationConfig(
            single_node="gpu-proportional",
            multi_node="full",
            max_nodes=1,
        ),
        (1, 1, 16, 64000),
        (10, 10),
        {"development": env},
        default_environment="development",
        test=dataclasses.replace(
            _next_test_policy(),
            accounts=("project123",),
            qos=("normal",),
            pairs=None,
        ),
    )
    policy = _replace_queue(_complete_policy(), "next", promoted)
    clients6 = _make_clients()
    clients6["testonly"] = ClientConfig(
        client_id="testonly",
        token_sha256="test-only-hash",
        targets=("rosi",),
        slurm_policy=ClientSlurmPolicy(
            access=MappingProxyType(
                {
                    "rosi": TargetAccess(
                        max_jobs=1,
                        queues=MappingProxyType(
                            {"next": QueueAccess(test=True)}
                        ),
                    )
                }
            )
        ),
    )
    _c6, snap6, _ = _fixture(policy=policy, clients=clients6)
    caps_t = snap6.capabilities("testonly", "rosi")
    assert caps_t.queue_profiles["next"]["runnable"] is False
    assert caps_t.queue_profiles["next"]["can_submit"] is False
    assert caps_t.queue_profiles["next"]["can_test"] is False
    assert "submit" not in caps_t.operations
    assert "preview" not in caps_t.operations
    with pytest.raises(PolicyDenied):
        _plan(snap6, principal="testonly", queue="next", mode="test")
    with pytest.raises(PolicyDenied):
        _plan(snap6, principal="testonly", queue="next")
    # The original alpaka grant still has environments for next? No: its
    # original entry was test/associations only, so promotion grants nothing.
    with pytest.raises(PolicyDenied):
        _plan(snap6, principal="alpaka", queue="next")


# -- Caps inheritance, zero queues and summaries -------------------------

def test_caps_inheritance_zero_queue_parent_shared_and_summary():
    cfg, snapshot, _target = _fixture()
    assert effective_target_max_jobs(_alpaka_policy(), "rosi") == 2
    assert effective_queue_max_jobs(_alpaka_policy(), "rosi", "gpu-v100") == 2
    assert effective_queue_max_jobs(_alpaka_policy(), "rosi", "gpu-h100") == 1
    assert effective_queue_max_jobs(
        _restricted_policy(), "rosi", "gpu-v100"
    ) == 1
    assert effective_target_max_jobs(
        _restricted_policy(), "rosi"
    ) == 1
    assert effective_queue_max_jobs(
        _alpaka_policy(), "rosi", "hidden-queue"
    ) == 0
    # Missing queue cap inherits target; queue cap never raises parent.
    queues = {
        "gpu-v100": QueueAccess(
            environments=frozenset({"development"})
        ),
        "gpu-h100": QueueAccess(
            environments=frozenset({"development"}), max_jobs=5
        ),
        "cpu-new": QueueAccess(),
    }
    policy = ClientSlurmPolicy(
        access=MappingProxyType(
            {
                "rosi": TargetAccess(
                    max_jobs=2,
                    shared_create=True,
                    queues=MappingProxyType(queues),
                    environment_limits=MappingProxyType({"development": 1}),
                )
            }
        )
    )
    assert effective_target_max_jobs(policy, "rosi") == 2
    assert effective_queue_max_jobs(policy, "rosi", "gpu-v100") == 2
    assert effective_queue_max_jobs(policy, "rosi", "gpu-h100") == 2
    assert environment_limit(policy, "rosi", "development") == 1
    assert environment_limit(policy, "rosi", "benchmark") is None
    zero_policy = ClientSlurmPolicy(
        access=MappingProxyType(
            {
                "rosi": TargetAccess(
                    max_jobs=2,
                    queues=MappingProxyType(
                        {
                            "gpu-v100": QueueAccess(
                                environments=frozenset({"development"}),
                                max_jobs=0,
                            )
                        }
                    ),
                )
            }
        )
    )
    assert effective_queue_max_jobs(zero_policy, "rosi", "gpu-v100") == 0
    reasons = queue_runnable_reasons(
        snapshot.targets["rosi"],
        zero_policy,
        "rosi",
        "gpu-v100",
        cfg.clients["alpaka"],
    )
    assert "max_jobs_zero" in reasons
    # Omitted target max-jobs defaults to one.
    default_policy = ClientSlurmPolicy(
        access=MappingProxyType(
            {
                "rosi": TargetAccess(
                    queues=MappingProxyType(
                        {
                            "gpu-v100": QueueAccess(
                                environments=frozenset({"development"})
                            )
                        }
                    )
                )
            }
        )
    )
    assert effective_target_max_jobs(default_policy, "rosi") == 1
    assert effective_queue_max_jobs(default_policy, "rosi", "gpu-v100") == 1

    # Zero disables new starts in capabilities/summary while preview remains.
    clients = _make_clients()
    clients["zero"] = ClientConfig(
        client_id="zero",
        token_sha256="zero-hash",
        targets=("rosi",),
        slurm_policy=zero_policy,
    )
    _c2, snap2, _ = _fixture(clients=clients)
    caps_z = snap2.capabilities("zero", "rosi")
    assert caps_z.queue_profiles["gpu-v100"]["effective_max_jobs"] == 0
    assert caps_z.queue_profiles["gpu-v100"]["can_submit"] is False
    assert caps_z.queue_profiles["gpu-v100"]["runnable"] is True
    assert "preview" in caps_z.operations
    assert "submit" not in caps_z.operations
    assert _plan(snap2, principal="zero", queue="gpu-v100").environment == "development"

    # Effective access summary is sanitized and carries rights/reasons/limits.
    summary = effective_access_summary(snapshot, "restricted")
    assert set(summary) == {"rosi"}
    assert set(summary["rosi"]["queues"]) == {"gpu-v100"}
    q = summary["rosi"]["queues"]["gpu-v100"]
    assert q["effective_max_jobs"] == 1
    assert q["environments"] == ["development"]
    assert q["default_environment"] == "development"
    assert q["runnable"] is True
    assert "benchmark" not in json.dumps(summary, sort_keys=True)
    # Shared rights are additive on the pinned queue and require positive caps.
    shared_queues = MappingProxyType(
        {
            "gpu-v100": QueueAccess(
                environments=frozenset({"development"}),
                max_jobs=2,
                shared_use=True,
            )
        }
    )
    shared_policy = ClientSlurmPolicy(
        access=MappingProxyType(
            {
                "rosi": TargetAccess(
                    max_jobs=2,
                    shared_create=True,
                    queues=shared_queues,
                )
            }
        )
    )
    shared_snapshot_policy = _complete_policy(shared_queue="gpu-v100")
    shared_clients = _make_clients()
    shared_clients["sharer"] = ClientConfig(
        client_id="sharer",
        token_sha256="sharer-hash",
        targets=("rosi",),
        slurm_policy=shared_policy,
    )
    _c3, snap3, _ = _fixture(
        policy=shared_snapshot_policy, clients=shared_clients
    )
    assert shared_use_granted(shared_policy, "rosi", "gpu-v100") is True
    assert shared_use_granted(_alpaka_policy(), "rosi", "gpu-v100") is False
    assert shared_create_granted(
        shared_policy, "rosi", "gpu-v100", shared_clients["sharer"]
    ) is True
    shared_preview = _plan(
        snap3, principal="sharer", kind="shared", mode="preview"
    )
    assert shared_preview.shared is True
    assert shared_preview.environment == "development"
    shared_created = _plan(
        snap3, principal="sharer", kind="shared", mode="shared_create"
    )
    assert shared_created.plan_digest == shared_preview.plan_digest
    caps_sh = snap3.capabilities("sharer", "rosi")
    assert "shared_use" in caps_sh.operations
    assert "shared_create" in caps_sh.operations
    assert caps_sh.shared_queue == "gpu-v100"
    assert caps_sh.shared_create is True
    # Different requested environment/settings on the pinned shared plan fail.
    with pytest.raises(PolicyDenied):
        _plan(
            snap3,
            principal="sharer",
            kind="shared",
            mode="shared_create",
            environment="benchmark",
        )
    with pytest.raises(PolicyError):
        _plan(
            snap3,
            principal="sharer",
            kind="shared",
            mode="shared_create",
            overrides={"nodes": 1},
        )
    # No shared_create flag / zero allowance denies creation but not preview use.
    no_create = dataclasses.replace(
        shared_policy.access["rosi"], shared_create=False
    )
    no_create_policy = dataclasses.replace(
        shared_policy, access=MappingProxyType({"rosi": no_create})
    )
    shared_clients2 = _make_clients()
    shared_clients2["sharer"] = dataclasses.replace(
        shared_clients["sharer"], slurm_policy=no_create_policy
    )
    _c4, snap4, _ = _fixture(
        policy=shared_snapshot_policy, clients=shared_clients2
    )
    with pytest.raises(PolicyDenied):
        _plan(
            snap4,
            principal="sharer",
            kind="shared",
            mode="shared_create",
        )
    assert _plan(
        snap4, principal="sharer", kind="shared", mode="preview"
    ).shared is True


# -- Alias isolation, wildcards, revisions and deployment identity -------

def test_alias_isolation_wildcards_revision_and_deployment_identity():
    cfg, snapshot, target = _fixture()
    policy = snapshot.targets["rosi"]
    # Duplicate physical aliases require a logical alias; never union grants.
    duplicate_policy = _complete_policy()
    v100 = duplicate_policy.queues["gpu-v100"]
    dup_alias = dataclasses.replace(v100, name="gpu-v100-dup")
    duplicate_policy = dataclasses.replace(
        duplicate_policy,
        queues=MappingProxyType(
            {**duplicate_policy.queues, "gpu-v100-dup": dup_alias}
        ),
    )
    with pytest.raises(PlanInvalid):
        resolve_partition_selector(
            duplicate_policy, "gpu-v100-int"
        )
    assert (
        resolve_partition_selector(
            duplicate_policy,
            "gpu-v100-int",
            permitted_queues=frozenset({"gpu-v100"}),
        )
        == "gpu-v100"
    )
    assert (
        resolve_partition_selector(
            duplicate_policy,
            "gpu-v100-int",
            permitted_queues=frozenset({"gpu-v100-dup"}),
        )
        == "gpu-v100-dup"
    )
    assert (
        resolve_partition_selector(duplicate_policy, "gpu-v100")
        == "gpu-v100"
    )
    assert (
        resolve_partition_selector(policy, "gpu-v100-int") == "gpu-v100"
    )
    assert resolve_partition_selector(policy, "gpu-next") == "next"
    with pytest.raises(PolicyError):
        resolve_partition_selector(
            policy,
            "gpu-v100",
            permitted_queues=frozenset({"gpu-h100"}),
        )
    with pytest.raises(PolicyError):
        resolve_partition_selector(policy, "gpu-v100-int", permitted_queues=frozenset({"gpu-h100"}))
    # Wildcard environment/target selectors are invalid type values.
    with pytest.raises(ConfigError):
        QueueEnvironment(name="wild*", image="docker://ubuntu:24.04")

    # Deployment identity/path isolation: same recipe on two queues has
    # distinct path identity; rotating one queue pin changes only its digest.
    v100 = policy.queues["gpu-v100"]
    h100 = policy.queues["gpu-h100"]
    id_v100 = deployment_id_for("rosi", "gpu-v100", "development")
    id_h100 = deployment_id_for("rosi", "gpu-h100", "development")
    assert id_v100 != id_h100
    digest_v100 = deployment_digest_for(target, v100, "development")
    digest_h100 = deployment_digest_for(target, h100, "development")
    assert digest_v100 != digest_h100
    h_env = h100.environments["development"]
    rotated_h = dataclasses.replace(
        h_env, host_key_sha256="SHA256:" + "E" * 43
    )
    h_profile_rotated = dataclasses.replace(
        h100,
        environments=MappingProxyType({"development": rotated_h}),
    )
    assert (
        deployment_digest_for(target, h_profile_rotated, "development")
        != digest_h100
    )
    assert (
        deployment_digest_for(target, v100, "development")
        == digest_v100
    )
    identity = deployment_identity_for(target, v100, "development")
    assert identity["deployment_id"] == id_v100
    assert identity["partition"] == "gpu-v100-int"
    assert identity["root_mode"] == "fakeroot"
    assert identity["container_user"] == "developer"
    assert identity["home_base"] == (
        "/scratch/operator/homes/rosi/queues/gpu-v100/environments/development"
    )
    assert identity["recipe_build_revision"].startswith("sha256:")
    # Explicit home_base replaces D/home once (no legacy dotted suffix).
    assert not identity["home_base"].endswith("/development/development")

    # Fallback path (resolver unavailable) mirrors the sibling home base and
    # never nests the home inside the environment tree.
    from compute_mcp import bundle as bundle_module
    from compute_mcp import slurm_policy as slurm_policy_module

    original_resolver = bundle_module.resolved_home_base
    try:
        bundle_module.resolved_home_base = None
        no_home = _make_target(
            container=dataclasses.replace(
                CONTAINER, storage_root="/scratch/operator/computemcp"
            ),
            home_base=None,
        )
        fallback_home = slurm_policy_module._resolve_home_base(
            no_home, "gpu-v100", "development"
        )
        assert fallback_home == (
            "/scratch/operator/computemcp-homes/rosi/queues/"
            "gpu-v100/environments/development"
        )
        environment_dir = (
            "/scratch/operator/computemcp/rosi/queues/"
            "gpu-v100/environments/development"
        )
        assert fallback_home != environment_dir + "/home"
        assert not fallback_home.startswith(environment_dir + "/")
        assert not environment_dir.startswith(fallback_home + "/")
        assert slurm_policy_module._resolve_home_base(
            target, "gpu-v100", "development"
        ) == (
            "/scratch/operator/homes/rosi/queues/gpu-v100/environments/"
            "development"
        )
        root_target = _make_target(
            container=dataclasses.replace(CONTAINER, storage_root="/"),
            home_base=None,
        )
        with pytest.raises(PlanInvalid, match="explicit home_base"):
            slurm_policy_module._resolve_home_base(
                root_target, "gpu-v100", "development"
            )
    finally:
        bundle_module.resolved_home_base = original_resolver

    # Policy revision deterministic, sensitive to pins/grants/recipes, excludes
    # client token hashes and never embeds a secret.
    _cfg2, snapshot2, _ = _fixture()
    assert snapshot2.revision == snapshot.revision
    clients = _make_clients()
    clients["alpaka"] = dataclasses.replace(
        clients["alpaka"], token_sha256="changed-token-hash"
    )
    _c_token, snap_token, _ = _fixture(clients=clients)
    assert snap_token.revision == snapshot.revision
    # Change an access grant.
    changed_access = _alpaka_policy()
    access_obj = changed_access.access["rosi"]
    queues_map = dict(access_obj.queues)
    queues_map["gpu-v100"] = dataclasses.replace(
        queues_map["gpu-v100"], max_jobs=1
    )
    changed_policy = dataclasses.replace(
        changed_access,
        access=MappingProxyType(
            {
                "rosi": dataclasses.replace(
                    access_obj, queues=MappingProxyType(queues_map)
                )
            }
        ),
    )
    clients_grant = _make_clients()
    clients_grant["alpaka"] = dataclasses.replace(
        clients_grant["alpaka"], slurm_policy=changed_policy
    )
    _c_grant, snap_grant, _ = _fixture(clients=clients_grant)
    assert snap_grant.revision != snapshot.revision
    # Change a queue-local recipe pin.
    policy_pin = _complete_policy()
    v100_pin = policy_pin.queues["gpu-v100"]
    env_pin = dataclasses.replace(
        v100_pin.environments["development"],
        host_key_sha256="SHA256:" + "F" * 43,
    )
    policy_pin = _replace_queue(
        policy_pin,
        "gpu-v100",
        dataclasses.replace(
            v100_pin,
            environments=MappingProxyType(
                {
                    "development": env_pin,
                    "benchmark": v100_pin.environments["benchmark"],
                }
            ),
        ),
    )
    _c_pin, snap_pin, _ = _fixture(policy=policy_pin)
    assert snap_pin.revision != snapshot.revision
    assert SECRET_TOKEN_HASH not in str(snapshot.revision)
    # A non-Slurm/dotted target environment still cannot be reached as a queue.
    with pytest.raises(PolicyError):
        _plan(snapshot, queue="rosi.development")


# -- Fixture roundtrip, capabilities, immutability and legacy parser -----

def test_fixture_roundtrip_capability_immutability_and_v1_rejection():
    config, snapshot, target = _fixture()
    validate_target_policy(target)
    assert snapshot.config_version == 2
    # Round-trip the complete example grants/limits through frozen helpers.
    alpaka = snapshot.clients["alpaka"]
    restricted = snapshot.clients["restricted"]
    assert target_access(alpaka, "rosi").max_jobs == 2
    assert queue_access(alpaka, "rosi", "gpu-v100").max_jobs == 2
    assert queue_environments_granted(
        alpaka, "rosi", "gpu-v100"
    ) == frozenset({"development", "benchmark"})
    assert queue_environments_granted(
        alpaka, "rosi", "gpu-h100"
    ) == frozenset({"development"})
    assert queue_access(alpaka, "rosi", "cpu-new") == QueueAccess()
    assert queue_access(alpaka, "rosi", "next").test is True
    assert queue_access(alpaka, "rosi", "next").associations is True
    assert target_access(restricted, "rosi").max_jobs == 1
    assert effective_target_max_jobs(restricted, "rosi") == 1
    assert effective_queue_max_jobs(
        restricted, "rosi", "gpu-v100"
    ) == 1
    assert queue_visible(snapshot, "alpaka", "rosi", "next") is True
    assert queue_visible(snapshot, "restricted", "rosi", "next") is False
    assert queue_visible(snapshot, "restricted", "rosi", "nope") is False

    # Frozen snapshot/types are immutable.
    with pytest.raises(dataclasses.FrozenInstanceError):
        snapshot.revision = "sha256:other"  # type: ignore[misc]
    with pytest.raises(TypeError):
        snapshot.targets["rosi"].queues["new"] = None  # type: ignore[index]
    profile = snapshot.targets["rosi"].queues["gpu-v100"]
    with pytest.raises(TypeError):
        profile.environments["new"] = None  # type: ignore[index]
    env = profile.environments["development"]
    with pytest.raises(dataclasses.FrozenInstanceError):
        env.host_key_sha256 = PIN_B  # type: ignore[misc]
    with pytest.raises(TypeError):
        env.defaults_origin["image"] = "local"  # type: ignore[index]
    stage = profile.stages["sbatch"]
    with pytest.raises(TypeError):
        stage.options["ntasks-per-node"] = 2  # type: ignore[index]
    with pytest.raises(TypeError):
        stage.mapping["nodes"] = "gres"  # type: ignore[index]
    with pytest.raises(TypeError):
        snapshot.clients["alpaka"].access["rosi"] = None  # type: ignore[index]
    with pytest.raises(TypeError):
        snapshot.clients["alpaka"].access["rosi"].queues["x"] = None  # type: ignore[index]
    with pytest.raises(dataclasses.FrozenInstanceError):
        snapshot.clients["alpaka"].access["rosi"].max_jobs = 9  # type: ignore[misc]

    # Capability fields round-trip and remain additive for legacy targets.
    caps_payload = snapshot.capabilities(
        "alpaka", "rosi", environment_support=True
    ).to_dict()
    assert caps_payload["capability_version"] == 2
    assert caps_payload["queue_environments"] is True
    assert caps_payload["config_versions"] == [2]
    assert caps_payload["environment_support"] is True
    assert caps_payload["shared_queue"] is None
    assert caps_payload["shared_create"] is False

    # Versionless legacy configs are rejected; there is no fallback parser.
    legacy_raw = {
        "clients": {
            "legacy": {
                "token": "legacy-token",
                "targets": ["legacy"],
            }
        },
        "targets": {
            "legacy": {
                "transport": "direct",
                "user": "agent",
                "container": {
                    "runtime": "docker",
                    "image": "ubuntu:24.04",
                },
            }
        },
    }
    with pytest.raises(ConfigError, match="config-version = 2"):
        parse_config(legacy_raw)


def test_snapshot_deep_freezes_stage_options_and_ignores_source_mutation():
    base = _complete_policy()
    v100 = base.queues["gpu-v100"]
    source_options = {
        "ntasks-per-node": 1,
        "array-option": ["alpha", "beta"],
    }
    source_mapping = dict(v100.stages["sbatch"].mapping)
    source_stages = {
        "sbatch": SlurmStageConfig(
            options=source_options,
            mapping=source_mapping,
        ),
        "srun": SlurmStageConfig(
            options=dict(v100.stages["srun"].options),
            mapping=dict(v100.stages["srun"].mapping),
        ),
    }
    modified_v100 = dataclasses.replace(v100, stages=source_stages)
    policy = _replace_queue(base, "gpu-v100", modified_v100)
    _config, snapshot, _target = _fixture(policy=policy)
    stage = snapshot.targets["rosi"].queues["gpu-v100"].stages["sbatch"]
    assert stage.options["array-option"] == ("alpha", "beta")
    with pytest.raises(TypeError):
        stage.options["ntasks-per-node"] = 2  # type: ignore[index]
    with pytest.raises(TypeError):
        stage.options["array-option"][0] = "gamma"  # type: ignore[index]
    with pytest.raises(TypeError):
        stage.mapping["nodes"] = "gres"  # type: ignore[index]
    source_options["array-option"].append("gamma")
    source_options["ntasks-per-node"] = 9
    source_mapping.pop("nodes")
    assert stage.options["array-option"] == ("alpha", "beta")
    assert stage.options["ntasks-per-node"] == 1
    assert stage.mapping["nodes"] == "nodes"

    # A live snapshot keeps rendering and its plan digest after source edits.
    render_base = _complete_policy()
    render_v100 = render_base.queues["gpu-v100"]
    render_sbatch_options = dict(render_v100.stages["sbatch"].options)
    render_sbatch_mapping = dict(render_v100.stages["sbatch"].mapping)
    render_source_stages = {
        "sbatch": SlurmStageConfig(
            options=render_sbatch_options,
            mapping=render_sbatch_mapping,
        ),
        "srun": SlurmStageConfig(
            options=dict(render_v100.stages["srun"].options),
            mapping=dict(render_v100.stages["srun"].mapping),
        ),
    }
    render_policy = _replace_queue(
        render_base,
        "gpu-v100",
        dataclasses.replace(render_v100, stages=render_source_stages),
    )
    _config, render_snapshot, _target = _fixture(policy=render_policy)
    before = _plan(
        render_snapshot, queue="gpu-v100", environment="development"
    )
    before_revision = render_snapshot.revision
    render_source_stages["sbatch"] = SlurmStageConfig(
        options={"ntasks-per-node": 7}, mapping={}
    )
    after = _plan(
        render_snapshot, queue="gpu-v100", environment="development"
    )
    assert after.rendered.sbatch_argv == before.rendered.sbatch_argv
    assert after.plan_digest == before.plan_digest
    assert render_snapshot.revision == before_revision
    assert "--ntasks-per-node=1" in after.rendered.sbatch_argv
    assert "--nodes=1" in after.rendered.sbatch_argv


# -- Versioned build manifest / generation identity -------------------------


def test_login_build_depends_on_login_setup_compute_runtime_edit_does_not():
    _cfg, _snapshot, target = _fixture()
    policy = _complete_policy()
    profile = policy.queues["gpu-v100"]
    original = recipe_build_revision_for(target, profile, "development")
    manifest = build_manifest_inputs_for(target, profile, "development")
    assert manifest["build_manifest_version"] == 2
    assert manifest["build_location"] == "login"
    assert manifest["build_setup_digest"] == build_setup_digest_for(
        profile, build_location="login"
    )
    assert manifest["build_helper_revision"] == build_helper_revision()
    assert manifest["build_revision"] == "0"
    assert manifest["source_identity"]["kind"] == "mutable-tag"
    assert manifest["source_identity"]["verified"] is False
    assert manifest["source_identity_verified"] is False

    # A runtime-only compute hook edit does not affect a login-node build.
    compute_only = dataclasses.replace(
        profile,
        provision_env=QueueProvisionEnv(
            login=("module load apptainer",),
            compute=("module load openmpi/4.1", "module load hdf5"),
        ),
    )
    assert (
        recipe_build_revision_for(target, compute_only, "development")
        == original
    )

    # A login setup change does change the login build generation.
    login_changed = dataclasses.replace(
        profile,
        provision_env=QueueProvisionEnv(
            login=("module load apptainer/1.4",),
            compute=("module load apptainer", "module load openmpi/4.1"),
        ),
    )
    assert (
        recipe_build_revision_for(target, login_changed, "development")
        != original
    )


def test_build_setup_digest_falls_back_to_bundle_provision_env_per_stage():
    _cfg, _snapshot, target = _fixture()
    policy = _complete_policy()
    empty_profile = dataclasses.replace(
        policy.queues["gpu-v100"],
        provision_env=QueueProvisionEnv(),
    )
    bundle = ("source /etc/profile.d/lmod.sh", "module load apptainer")
    assert build_setup_digest_for(
        empty_profile,
        build_location="login",
        bundle_provision_env=bundle,
    ) == build_setup_digest_from_hooks("login", bundle)
    assert build_setup_digest_for(
        empty_profile,
        build_location="compute",
        bundle_provision_env=bundle,
    ) == build_setup_digest_from_hooks("compute", bundle)
    login_only = dataclasses.replace(
        empty_profile,
        provision_env=QueueProvisionEnv(login=("module load apptainer/1.5",)),
    )
    assert build_setup_digest_for(
        login_only,
        build_location="login",
        bundle_provision_env=bundle,
    ) == build_setup_digest_from_hooks("login", ("module load apptainer/1.5",))
    assert build_setup_digest_for(
        login_only,
        build_location="compute",
        bundle_provision_env=bundle,
    ) == build_setup_digest_from_hooks("compute", bundle)


@pytest.mark.parametrize("stage", ["login", "compute"])
def test_build_setup_digest_rejects_hook_with_embedded_newline(stage):
    hook = "module load apptainer\nmodule load openmpi/4.1"
    with pytest.raises(PlanInvalid, match="LF"):
        build_setup_digest_from_hooks(stage, (hook,))
    with pytest.raises(PlanInvalid, match="LF"):
        build_setup_digest_from_hooks(stage, ("module load apptainer", hook))


def test_provision_env_hooks_reject_embedded_newlines():
    hook = "module load apptainer\nmodule load openmpi/4.1"
    with pytest.raises(ConfigError, match="newline"):
        QueueProvisionEnv(login=(hook,))
    with pytest.raises(ConfigError, match="newline"):
        QueueProvisionEnv(compute=(hook,))
    with pytest.raises(ConfigError, match="newline"):
        BundleConfig(
            source="computemcp-container",
            provision_env=(hook,),
        )


def test_compute_build_depends_on_compute_setup_login_edit_does_not():
    _cfg, _snapshot, target = _fixture()
    policy = _complete_policy()
    profile = policy.queues["gpu-v100"]
    assert profile.environments["development"].build_location == "login"
    compute_profile = dataclasses.replace(
        profile,
        environments=MappingProxyType(
            {
                **dict(profile.environments),
                "development": dataclasses.replace(
                    profile.environments["development"],
                    build_location="compute",
                ),
            }
        ),
    )
    original = recipe_build_revision_for(
        target, compute_profile, "development"
    )
    manifest = build_manifest_inputs_for(
        target, compute_profile, "development"
    )
    assert manifest["build_location"] == "compute"
    assert manifest["build_setup_digest"] == build_setup_digest_for(
        compute_profile, build_location="compute"
    )

    # Login hook change is runtime-only for a compute-node build.
    login_only = dataclasses.replace(
        compute_profile,
        provision_env=QueueProvisionEnv(
            login=("module load apptainer/9",),
            compute=("module load apptainer", "module load openmpi/4.1"),
        ),
    )
    assert (
        recipe_build_revision_for(target, login_only, "development")
        == original
    )

    # Compute hook change forces a new compute build generation.
    compute_changed = dataclasses.replace(
        compute_profile,
        provision_env=QueueProvisionEnv(
            login=("module load apptainer",),
            compute=("module load apptainer", "module load openmpi/5.0"),
        ),
    )
    assert (
        recipe_build_revision_for(target, changed := compute_changed, "development")
        != original
    )
    assert build_setup_digest_for(
        compute_changed, build_location="compute"
    ) != manifest["build_setup_digest"]


def test_clean_manifest_and_identity_force_login_build_location():
    policy = _complete_policy()
    target = _make_target(policy)
    profile = policy.queues["gpu-v100"]
    compute_container = dataclasses.replace(CONTAINER, build_location="compute")
    clean_env = resolve_queue_environment(
        "benchmark",
        container=compute_container,
        recipe=None,
        local={
            "architecture": "x86_64",
            "container_user": "runner",
            "root_mode": "clean",
            "clean-image": CLEAN_IMAGE,
            "image-digest": IMAGE_DIGEST,
            "host_key_sha256": PIN_B,
            "gpus-per-node": 4,
            "walltime": "06:00:00",
        },
    )
    assert clean_env.root_mode == "clean"
    assert clean_env.build_location == "compute"
    assert clean_env.defaults_origin["build_location"] == "container"
    compute_profile = dataclasses.replace(
        profile,
        environments=MappingProxyType(
            {**dict(profile.environments), "benchmark": clean_env}
        ),
    )
    manifest = build_manifest_inputs_for(target, compute_profile, "benchmark")
    assert manifest["build_location"] == "login"
    assert manifest["build_setup_digest"] == build_setup_digest_for(
        compute_profile, build_location="login"
    )
    identity = deployment_identity_for(target, compute_profile, "benchmark")
    assert identity["root_mode"] == "clean"
    assert identity["build_location"] == "login"

    login_env = dataclasses.replace(clean_env, build_location="login")
    login_profile = dataclasses.replace(
        profile,
        environments=MappingProxyType(
            {**dict(profile.environments), "benchmark": login_env}
        ),
    )
    assert manifest == build_manifest_inputs_for(
        target, login_profile, "benchmark"
    )
    assert recipe_build_revision_for(
        target, compute_profile, "benchmark"
    ) == recipe_build_revision_for(target, login_profile, "benchmark")
    assert identity == deployment_identity_for(
        target, login_profile, "benchmark"
    )


def test_build_revision_rotates_mutable_tag_and_digest_pin_is_verified():
    _cfg, _snapshot, target = _fixture()
    policy = _complete_policy()
    profile = policy.queues["gpu-v100"]
    dev = profile.environments["development"]
    assert dev.build_revision == "0"
    original = recipe_build_revision_for(target, profile, dev)
    rotated_env = dataclasses.replace(dev, build_revision="rebuild-2026-12")
    rotated_profile = dataclasses.replace(
        profile,
        environments=MappingProxyType(
            {**dict(profile.environments), "development": rotated_env}
        ),
    )
    assert (
        recipe_build_revision_for(target, rotated_profile, "development")
        != original
    )
    rotated = build_manifest_inputs_for(
        target, rotated_profile, "development"
    )
    assert rotated["build_revision"] == "rebuild-2026-12"
    assert rotated["source_identity"]["kind"] == "mutable-tag"
    assert rotated["source_identity"]["verified"] is False

    digest_ref = "docker://ubuntu:24.04@sha256:" + "a" * 64
    pinned = resolve_queue_environment(
        "development",
        container=CONTAINER,
        recipe=DEV_RECIPE,
        local={
            "image": digest_ref,
            "architecture": "x86_64",
            "root_mode": "fakeroot",
            "host_key_sha256": PIN_A,
            "build-revision": "pin-1",
        },
    )
    pinned_profile = dataclasses.replace(
        profile,
        environments=MappingProxyType(
            {**dict(profile.environments), "development": pinned}
        ),
    )
    pinned_manifest = build_manifest_inputs_for(
        target, pinned_profile, "development"
    )
    assert pinned_manifest["source_identity"] == {
        "kind": "oci-digest",
        "ref": digest_ref,
        "digest": "sha256:" + "a" * 64,
        "verified": True,
    }
    assert pinned_manifest["source_identity_verified"] is True
    assert pinned_manifest["build_revision"] == "pin-1"
    assert recipe_build_revision_for(
        target, pinned_profile, "development"
    ) != original

    # Invalid build-revision tokens fail closed at type construction.
    with pytest.raises(ConfigError):
        resolve_queue_environment(
            "badrev",
            container=CONTAINER,
            recipe=DEV_RECIPE,
            local={"build-revision": "bad token/with slash"},
        )


def test_validate_target_policy_requires_container_for_canonical_queues_only():
    policy = _complete_policy()
    target = TargetConfig(
        name="rosi",
        user="site-login",
        transport=TransportConfig(kind="tunnel", ssh_targets=("rosi",)),
        slurm_policy=policy,
    )
    with pytest.raises(ConfigError) as excinfo:
        validate_target_policy(target)
    text = str(excinfo.value)
    assert "[targets.rosi]" in text
    assert "container" in text
    assert "storage-root" in text

    no_storage = dataclasses.replace(
        target,
        container=ContainerConfig(runtime="apptainer", storage_root=None),
    )
    with pytest.raises(ConfigError) as excinfo:
        validate_target_policy(no_storage)
    text = str(excinfo.value)
    assert "[targets.rosi.container]" in text
    assert "storage-root" in text

    # A non-Slurm policy carrying only cluster_id stays queue-free and valid.
    non_slurm = dataclasses.replace(
        target, slurm_policy=TargetSlurmPolicy(cluster_id="cluster-only")
    )
    validate_target_policy(non_slurm)


def test_effective_pool_limits_combines_partition_and_client_with_min():
    pool = _pool()
    client = ClientSlurmPolicy(
        resource_limits=MappingProxyType(
            {
                "rosi-site": MappingProxyType(
                    {
                        "max-active-jobs": 7,
                        "max-total-nodes": 2,
                        "max-total-gpus": 30,
                        "max-total-cpus": 100,
                        "max-total-memory": 1024,
                    }
                )
            }
        )
    )
    limits = effective_pool_limits(pool, client, "gpu-v100-int")
    assert limits.max_active_jobs == 4
    assert limits.max_total_nodes == 2
    assert limits.max_total_gpus == 16
    assert limits.max_total_cpus == 100
    assert limits.max_total_memory_mib == 1024

    zero = ClientSlurmPolicy(
        resource_limits=MappingProxyType(
            {"rosi-site": MappingProxyType({"max-active-jobs": 0})}
        )
    )
    assert (
        effective_pool_limits(pool, zero, "gpu-v100-int").max_active_jobs == 0
    )


@pytest.mark.parametrize("option", ["comment", "job-name", "output", "error"])
def test_managed_submission_only_sbatch_option_rejected_at_preview(option):
    policy = _complete_policy()
    v100 = policy.queues["gpu-v100"]
    stages = dict(v100.stages)
    stages["sbatch"] = dataclasses.replace(
        stages["sbatch"],
        options={**stages["sbatch"].options, option: "fixed"},
    )
    profile = dataclasses.replace(
        v100, stages=MappingProxyType(stages)
    )
    _config, snapshot, _target = _fixture(
        policy=_replace_queue(policy, "gpu-v100", profile)
    )
    with pytest.raises(PlanInvalid) as excinfo:
        _plan(
            snapshot,
            queue="gpu-v100",
            environment="development",
        )
    assert option in excinfo.value.safe_message
    if option == "comment":
        assert "not permitted" in excinfo.value.safe_message
    else:
        assert "managed renderer" in excinfo.value.safe_message


def test_deployment_identity_freezes_target_off_policy_and_default_omits_it():
    _cfg, snapshot, target = _fixture()
    profile = snapshot.targets["rosi"].queues["gpu-v100"]
    base_identity = deployment_identity_for(target, profile, "development")
    base_digest = deployment_digest_for(target, profile, "development")
    assert "host_key_check" not in base_identity

    off_target = _with_target_field(_make_target(), host_key_check="off")
    off_identity = deployment_identity_for(off_target, profile, "development")
    off_digest = deployment_digest_for(off_target, profile, "development")
    assert off_identity["host_key_check"] == "off"
    assert off_identity["host_key_sha256"] == base_identity["host_key_sha256"]
    assert off_digest != base_digest

    # The process default is off: a target built without host_key_check freezes
    # the opt-out just like an explicit off value.
    default_value = TargetConfig.__dataclass_fields__["host_key_check"].default
    assert default_value == "off"
    default_target = dataclasses.replace(target, host_key_check=default_value)
    assert (
        deployment_identity_for(
            default_target, profile, "development"
        )["host_key_check"]
        == "off"
    )


def test_host_home_and_clean_home_rotate_policy_revision_and_deployment_digest():
    _cfg, snapshot, target = _fixture()
    profile = snapshot.targets["rosi"].queues["gpu-v100"]
    base_identity = deployment_identity_for(target, profile, "development")
    base_digest = deployment_digest_for(target, profile, "development")
    assert base_identity["host_home"] is None
    assert base_identity["clean_home"] is None

    rotated_container = dataclasses.replace(
        CONTAINER, host_home="/scratch/operator/rotated-host-home"
    )
    host_target = _make_target(container=rotated_container)
    _cfg_host, snap_host, _ = _fixture(target=host_target)
    host_identity = deployment_identity_for(
        host_target, profile, "development"
    )
    host_digest = deployment_digest_for(host_target, profile, "development")
    assert snap_host.revision != snapshot.revision
    assert host_digest != base_digest
    assert host_identity["host_home"] == "/scratch/operator/rotated-host-home"

    clean_target = _with_target_field(
        _make_target(), clean_home="work/clean"
    )
    _cfg_clean, snap_clean, _ = _fixture(target=clean_target)
    clean_identity = deployment_identity_for(
        clean_target, profile, "development"
    )
    clean_digest = deployment_digest_for(clean_target, profile, "development")
    assert snap_clean.revision != snapshot.revision
    assert snap_clean.revision != snap_host.revision
    assert clean_digest != base_digest
    assert clean_digest != host_digest
    assert clean_identity["clean_home"] == "work/clean"


# ---------------------------------------------------------------------------
# Policy regressions
# ---------------------------------------------------------------------------

def test_site_default_test_policies_require_explicit_sentinel_authorization():
    base = _next_test_policy()
    site_account = Association(
        account=None, use_site_account=True, qos="normal", use_site_qos=False
    )
    site_qos = Association(
        account="project123", use_site_account=False, qos=None, use_site_qos=True
    )
    both_site = Association(
        account=None, use_site_account=True, qos=None, use_site_qos=True
    )
    # A concrete pair never widens to an inferred scheduler site default.
    concrete_pairs = dataclasses.replace(base, pairs=(("project123", "normal"),))
    for association in (site_account, site_qos, both_site):
        assert association_matches_test_policy(concrete_pairs, association) is False
    explicit = dataclasses.replace(
        base,
        pairs=(
            ("@site-default", "normal"),
            ("project123", "@site-default"),
            ("@site-default", "@site-default"),
        ),
    )
    for association in (site_account, site_qos, both_site):
        assert association_matches_test_policy(explicit, association) is True
    # accounts/qos lists require the sentinel for a site-default dimension too.
    concrete_lists = dataclasses.replace(
        base, pairs=None, accounts=("project123",), qos=("normal",)
    )
    assert association_matches_test_policy(concrete_lists, site_account) is False
    sentinel_lists = dataclasses.replace(
        base,
        pairs=None,
        accounts=("@site-default",),
        qos=("normal",),
    )
    assert association_matches_test_policy(sentinel_lists, site_account) is True
    assert association_matches_test_policy(sentinel_lists, site_qos) is False

    # End-to-end runnable queue test mode: concrete pair denies a site-default
    # queue association; the explicit sentinel pair authorizes it.
    policy = _complete_policy()
    v100 = policy.queues["gpu-v100"]
    concrete_test = QueueTestPolicy(
        partition=v100.partition,
        accounts=None,
        qos=None,
        pairs=(("project123", "normal"),),
        max_nodes=1,
        max_gpus_per_node=1,
        max_cpus_per_node=24,
        max_mem_mib_per_node=150000,
        max_time_minutes=120,
        max_attempts_per_draft=5,
        min_interval_seconds=15,
    )
    site_queue = dataclasses.replace(
        v100, association=both_site, test=concrete_test
    )
    clients = _make_clients()
    client_policy = _alpaka_policy()
    target_access_v = client_policy.access["rosi"]
    queues_v = dict(target_access_v.queues)
    old_access = queues_v["gpu-v100"]
    queues_v["gpu-v100"] = dataclasses.replace(old_access, test=True)
    updated = dataclasses.replace(
        client_policy,
        access=MappingProxyType(
            {
                "rosi": dataclasses.replace(
                    target_access_v, queues=MappingProxyType(queues_v)
                )
            }
        ),
    )
    clients["alpaka"] = dataclasses.replace(
        clients["alpaka"], slurm_policy=updated
    )
    _c, snap, _ = _fixture(
        policy=_replace_queue(policy, "gpu-v100", site_queue),
        clients=clients,
    )
    with pytest.raises(PolicyDenied):
        _plan(
            snap,
            principal="alpaka",
            queue="gpu-v100",
            environment="development",
            mode="test",
        )
    sentinel_queue = dataclasses.replace(
        site_queue,
        test=dataclasses.replace(
            concrete_test, pairs=(("@site-default", "@site-default"),)
        ),
    )
    _c2, snap2, _ = _fixture(
        policy=_replace_queue(policy, "gpu-v100", sentinel_queue),
        clients=clients,
    )
    plan = _plan(
        snap2,
        principal="alpaka",
        queue="gpu-v100",
        environment="development",
        mode="test",
    )
    assert plan.rendered.mode == "test_only"


def test_default_and_shared_queue_denials_do_not_reveal_existence():
    hidden_default = _complete_policy(default_queue="gpu-h100")
    _c1, snap_hidden_default, _ = _fixture(policy=hidden_default)
    absent_default = _complete_policy(default_queue=None)
    _c2, snap_absent_default, _ = _fixture(policy=absent_default)
    with pytest.raises(PolicyDenied) as hidden:
        _plan(snap_hidden_default, principal="restricted")
    with pytest.raises(PolicyDenied) as absent:
        _plan(snap_absent_default, principal="restricted")
    assert hidden.value.code == absent.value.code
    assert hidden.value.safe_message == absent.value.safe_message

    hidden_shared = _complete_policy(shared_queue="gpu-h100")
    _c3, snap_hidden_shared, _ = _fixture(policy=hidden_shared)
    absent_shared = _complete_policy(shared_queue=None)
    _c4, snap_absent_shared, _ = _fixture(policy=absent_shared)
    with pytest.raises(PolicyDenied) as hidden_sh:
        _plan(
            snap_hidden_shared,
            principal="restricted",
            kind="shared",
            mode="preview",
        )
    with pytest.raises(PolicyDenied) as absent_sh:
        _plan(
            snap_absent_shared,
            principal="restricted",
            kind="shared",
            mode="preview",
        )
    assert hidden_sh.value.code == absent_sh.value.code
    assert hidden_sh.value.safe_message == absent_sh.value.safe_message


def test_stage_option_order_changes_policy_revision_and_plan_digest_with_argv():
    def ordered_policy(options):
        policy = _complete_policy()
        v100 = policy.queues["gpu-v100"]
        stages = dict(v100.stages)
        old = stages["sbatch"]
        stages["sbatch"] = dataclasses.replace(
            old, options=dict(options), mapping=dict(old.mapping)
        )
        queue = dataclasses.replace(
            v100, stages=MappingProxyType(stages)
        )
        return _replace_queue(policy, "gpu-v100", queue)

    _c1, snap_a, _ = _fixture(
        policy=ordered_policy(
            {"ntasks-per-node": 1, "constraint": "gpu"}
        )
    )
    _c2, snap_b, _ = _fixture(
        policy=ordered_policy(
            {"constraint": "gpu", "ntasks-per-node": 1}
        )
    )
    plan_a = _plan(snap_a, queue="gpu-v100", environment="development")
    plan_b = _plan(snap_b, queue="gpu-v100", environment="development")
    assert plan_a.rendered.sbatch_argv != plan_b.rendered.sbatch_argv
    assert plan_a.plan_digest != plan_b.plan_digest
    verify_rendered_plan(plan_a, plan_a.rendered)
    verify_rendered_plan(plan_b, plan_b.rendered)


def test_huge_walltime_is_invalid_request_not_value_error():
    _c, snapshot, _ = _fixture()
    with pytest.raises(PolicyError) as excinfo:
        _plan(
            snapshot,
            queue="gpu-v100",
            environment="development",
            walltime="1" * 5000,
        )
    assert excinfo.value.code == "invalid_request"


@pytest.mark.parametrize(
    "directive",
    [
        b"#!/bin/sh\n#PBS -l nodes=1\n",
        b"#!/bin/sh\n#BSUB -n 4\n",
        b"#!/bin/sh\n   #pbs -q evil\n",
        b"#!/bin/sh\n#BSUB -J x\n",
    ],
)
def test_script_filter_rejects_pbs_and_bsub_directives(directive):
    _c, snapshot, _ = _fixture()
    plan = _plan(snapshot, queue="gpu-v100", environment="development")
    tampered = dataclasses.replace(
        plan.rendered, sbatch_script=directive
    )
    with pytest.raises(PlanInvalid, match="scheduler directives"):
        verify_rendered_plan(plan, tampered)


def test_short_option_n_maps_to_ntasks():
    from compute_mcp import slurm_policy as policy_module

    assert policy_module._canonical_opt_name("n") == "ntasks"
    assert policy_module._canonical_opt_name("N") == "nodes"


@pytest.mark.parametrize("stage", ("sbatch", "srun"))
def test_nonpreset_mincpus_above_plan_cpus_is_rejected_in_preview(stage):
    policy = _complete_policy()
    v100 = policy.queues["gpu-v100"]
    assert isinstance(v100, QueueProfile)
    stages = dict(v100.stages)
    stages[stage] = dataclasses.replace(
        stages[stage],
        options={**stages[stage].options, "mincpus": 48},
    )
    policy = _replace_queue(
        policy,
        "gpu-v100",
        dataclasses.replace(v100, stages=MappingProxyType(stages)),
    )
    _cfg, snapshot, _ = _fixture(policy=policy)
    with pytest.raises(PlanInvalid, match="CPU request does not match"):
        _plan(snapshot, queue="gpu-v100", environment="development")


def test_nonpreset_mincpus_within_plan_cpus_is_accepted_in_preview():
    policy = _complete_policy()
    v100 = policy.queues["gpu-v100"]
    assert isinstance(v100, QueueProfile)
    stages = dict(v100.stages)
    stages["sbatch"] = dataclasses.replace(
        stages["sbatch"],
        options={**stages["sbatch"].options, "mincpus": 8},
    )
    policy = _replace_queue(
        policy,
        "gpu-v100",
        dataclasses.replace(v100, stages=MappingProxyType(stages)),
    )
    _cfg, snapshot, _ = _fixture(policy=policy)
    plan = _plan(snapshot, queue="gpu-v100", environment="development")
    assert "--mincpus=8" in plan.rendered.sbatch_argv
    verify_rendered_plan(plan, plan.rendered)


def test_verify_preset_locks_cpu_lock_accounts_for_mincpus_and_tasks():
    plan = _locked_cpu_mem_plan()
    verify_preset_locks(plan, plan.rendered, plan)
    assert "--cpus-per-task=12" in plan.rendered.sbatch_argv

    def replace_arg(argv, old, new):
        return tuple(new if arg == old else arg for arg in argv)

    for stage in ("sbatch", "srun"):
        argv = getattr(plan.rendered, f"{stage}_argv")
        tampered_cases = (
            argv + ("--mincpus=48",),
            replace_arg(
                argv, "--ntasks-per-node=1", "--ntasks-per-node=2"
            ),
        )
        for tampered_argv in tampered_cases:
            with pytest.raises(PresetLocked) as excinfo:
                verify_preset_locks(
                    plan,
                    dataclasses.replace(
                        plan.rendered, **{f"{stage}_argv": tampered_argv}
                    ),
                    plan,
                )
            assert excinfo.value.path == "allocation.cpus-per-node"
            assert excinfo.value.reason == "planner_mismatch"
        # A valid multi-task layout whose product still matches the lock passes.
        valid_tasks = replace_arg(
            replace_arg(argv, "--ntasks-per-node=1", "--ntasks-per-node=2"),
            "--cpus-per-task=12",
            "--cpus-per-task=6",
        )
        verify_preset_locks(
            plan,
            dataclasses.replace(plan.rendered, **{f"{stage}_argv": valid_tasks}),
            plan,
        )
    # A mincpus floor within the locked CPU value does not change the request.
    valid = dataclasses.replace(
        plan.rendered,
        sbatch_argv=plan.rendered.sbatch_argv + ("--mincpus=8",),
    )
    verify_preset_locks(plan, valid, plan)


def test_verify_preset_locks_memory_family_includes_mem_per_gpu():
    plan = _locked_cpu_mem_plan()
    verify_preset_locks(plan, plan.rendered, plan)
    assert "--mem=75000M" in plan.rendered.sbatch_argv
    valid_srun = dataclasses.replace(
        plan.rendered,
        srun_argv=plan.rendered.srun_argv + ("--mem=75000M",),
    )
    verify_preset_locks(plan, valid_srun, plan)
    for stage in ("sbatch", "srun"):
        argv = getattr(plan.rendered, f"{stage}_argv")
        extra = (
            ("--mem=75000M", "--mem-per-gpu=100M")
            if stage == "srun"
            else ("--mem-per-gpu=100M",)
        )
        tampered = dataclasses.replace(
            plan.rendered, **{f"{stage}_argv": argv + extra}
        )
        with pytest.raises(PresetLocked) as excinfo:
            verify_preset_locks(plan, tampered, plan)
        assert excinfo.value.path == "allocation.mem-per-node"
        assert excinfo.value.reason == "planner_mismatch"

    from compute_mcp import slurm_policy as policy_module

    for stage in ("sbatch", "srun"):
        with pytest.raises(PlanInvalid, match="duplicate memory option aliases"):
            policy_module._validate_argv(
                ("--mem=75000M", "--mem-per-gpu=100M"),
                stage=stage,
                mode="submit",
                managed=True,
            )
    policy_module._validate_argv(
        ("--mem=75000M", "--parsable"),
        stage="sbatch",
        mode="submit",
        managed=True,
    )
    policy_module._validate_argv(
        ("--mem=75000M",),
        stage="srun",
        mode="submit",
        managed=True,
    )


def test_test_policy_validates_normalizes_and_isolates_inputs():
    base = _next_test_policy()
    pairs = [["project123", "normal"]]
    list_policy = QueueTestPolicy(
        partition=base.partition,
        accounts=None,
        qos=None,
        pairs=pairs,
        max_nodes=base.max_nodes,
        max_gpus_per_node=base.max_gpus_per_node,
        max_cpus_per_node=base.max_cpus_per_node,
        max_mem_mib_per_node=base.max_mem_mib_per_node,
        max_time_minutes=base.max_time_minutes,
        max_attempts_per_draft=base.max_attempts_per_draft,
        min_interval_seconds=base.min_interval_seconds,
    )
    assert list_policy.pairs == (("project123", "normal"),)
    assert association_matches_test_policy(
        list_policy,
        Association(account="project123", use_site_account=False, qos="normal", use_site_qos=False),
    )
    pairs[0][0] = "evil"
    pairs.append(["other", "normal"])
    assert list_policy.pairs == (("project123", "normal"),)
    assert association_matches_test_policy(
        list_policy,
        Association(account="project123", use_site_account=False, qos="normal", use_site_qos=False),
    )
    assert not association_matches_test_policy(
        list_policy,
        Association(account="evil", use_site_account=False, qos="normal", use_site_qos=False),
    )

    accounts = ["project123"]
    qos = ["normal"]
    list_form = QueueTestPolicy(
        partition=base.partition,
        accounts=accounts,
        qos=qos,
        pairs=None,
        max_nodes=base.max_nodes,
        max_gpus_per_node=base.max_gpus_per_node,
        max_cpus_per_node=base.max_cpus_per_node,
        max_mem_mib_per_node=base.max_mem_mib_per_node,
        max_time_minutes=base.max_time_minutes,
        max_attempts_per_draft=base.max_attempts_per_draft,
        min_interval_seconds=base.min_interval_seconds,
    )
    assert list_form.accounts == ("project123",)
    assert list_form.qos == ("normal",)
    accounts.append("evil")
    qos[0] = "debug"
    assert list_form.accounts == ("project123",)
    assert list_form.qos == ("normal",)

    # Snapshot freezing copies the test policy and preserves decisions.
    stub = StubQueue(
        name="next",
        partition=base.partition,
        explicit_partition=True,
        test=list_policy,
    )
    snapshot = build_policy_snapshot(
        _fixture(policy=_replace_queue(_complete_policy(), "next", stub))[0]
    )
    snapshot_test = snapshot.targets["rosi"].queues["next"].test
    assert snapshot_test is not None
    assert snapshot_test.pairs == (("project123", "normal"),)
    assert snapshot_test is not list_policy
    assert association_matches_test_policy(
        snapshot_test,
        Association(account="project123", use_site_account=False, qos="normal", use_site_qos=False),
    )

    inherited = dataclasses.replace(
        base, max_attempts_per_draft=None, min_interval_seconds=None
    )
    assert inherited.max_attempts_per_draft is None
    assert inherited.min_interval_seconds is None

    malformed = [
        {"partition": "bad partition"},
        {"partition": 123},
        {"accounts": "project123", "qos": ("normal",), "pairs": None},
        {"accounts": [123], "qos": ("normal",), "pairs": None},
        {"accounts": None, "qos": None, "pairs": None},
        {"accounts": (), "qos": ("normal",), "pairs": None},
        {"accounts": ("project123",), "qos": None, "pairs": None},
        {"accounts": None, "qos": ("normal",), "pairs": None},
        {"accounts": (), "qos": (), "pairs": None},
        {"accounts": ("project123",), "qos": ("normal",), "pairs": ()},
        {"accounts": ("project123",), "qos": (), "pairs": None},
        {"pairs": ()},
        {"pairs": [], "accounts": None, "qos": None},
        {"accounts": ("project123",), "qos": ("normal",), "pairs": (("project123", "normal"),)},
        {"pairs": [("project123",)]},
        {"pairs": [["project123", "normal", "extra"]]},
        {"pairs": [("", "normal")]},
        {"pairs": [("bad account", "normal")]},
        {"pairs": [("project123", "normal"), ("project123", "normal")]},
        {"pairs": [("project123", "normal")], "accounts": ("project123",), "qos": ("normal",)},
        {"pairs": [("project123", "normal")], "accounts": ("project123",), "qos": None},
        {"max_nodes": True},
        {"max_nodes": 0},
        {"max_nodes": -1},
        {"max_gpus_per_node": -1},
        {"max_cpus_per_node": 0},
        {"max_mem_mib_per_node": 0},
        {"max_mem_mib_per_node": True},
        {"max_time_minutes": 0},
        {"max_attempts_per_draft": 0},
        {"min_interval_seconds": -1},
        {"min_interval_seconds": True},
        {"max_nodes": 2**31},
    ]
    for changes in malformed:
        with pytest.raises(ConfigError):
            dataclasses.replace(base, **changes)


def test_inspection_policy_validates_normalizes_and_isolates_inputs():
    base = _complete_policy().inspect
    assert base is not None
    operations = ["partitions", "jobs"]
    fields = ["partition-limits", "node-shapes"]
    policy = InspectionPolicy(
        operations=operations,
        timeout_seconds=10,
        max_output_bytes=262144,
        cache_seconds=0,
        fields=fields,
    )
    assert policy.operations == frozenset({"partitions", "jobs"})
    assert policy.fields == frozenset({"partition-limits", "node-shapes"})
    empty_policy = InspectionPolicy(
        operations=[],
        timeout_seconds=10,
        max_output_bytes=262144,
        cache_seconds=30,
        fields=[],
    )
    assert empty_policy.operations == frozenset()
    assert empty_policy.fields == frozenset()
    operations.append("diagnose")
    fields[0] = "own-associations"
    assert policy.operations == frozenset({"partitions", "jobs"})
    assert policy.fields == frozenset({"partition-limits", "node-shapes"})

    # Snapshot freezing copies and freezes inspection policy collections.
    target_policy = _replace_queue(
        _complete_policy(),
        "next",
        StubQueue(
            name="next",
            partition="gpu-next",
            explicit_partition=True,
            test=_next_test_policy(),
        ),
    )
    frozen_policy = dataclasses.replace(target_policy, inspect=policy)
    snapshot = build_policy_snapshot(
        _fixture(policy=frozen_policy)[0]
    )
    snapshot_inspect = snapshot.targets["rosi"].inspect
    assert snapshot_inspect is not None
    assert snapshot_inspect.operations == frozenset({"partitions", "jobs"})
    assert snapshot_inspect.fields == frozenset({"partition-limits", "node-shapes"})
    assert snapshot_inspect is not policy

    malformed = [
        {"operations": "jobs"},
        {"operations": ["jobs", "unknown"]},
        {"operations": ["jobs", 1]},
        {"fields": "node-shapes"},
        {"fields": ["node-shapes", "unknown"]},
        {"fields": ["node-shapes", 1]},
        {"cache_seconds": -1},
        {"cache_seconds": True},
        {"cache_seconds": 1.5},
        {"cache_seconds": 2**31},
        {"timeout_seconds": 0},
        {"timeout_seconds": True},
        {"max_output_bytes": 0},
        {"accounting_lookback_seconds": 0},
    ]
    for changes in malformed:
        with pytest.raises(ConfigError):
            dataclasses.replace(base, **changes)


def test_short_option_aliases_canonicalize_attached_forms():
    from compute_mcp import slurm_policy as policy_module

    for short, canonical in (
        ("G", "gpus"),
        ("c", "cpus-per-task"),
        ("D", "chdir"),
        ("M", "clusters"),
    ):
        assert policy_module._canonical_opt_name(short) == canonical
    assert policy_module._option_name("-G1") == ("G", "1")
    assert policy_module._option_name("-G=1") == ("G", "1")
    assert policy_module._option_name("-c8") == ("c", "8")
    assert policy_module._option_name("-D/tmp") == ("D", "/tmp")
    assert policy_module._option_name("-D=/tmp") == ("D", "/tmp")
    assert policy_module._option_name("-Mcluster") == ("M", "cluster")
    assert policy_module._argv_items(("-G1", "-D=/tmp", "-Mx")) == [
        ("G", "gpus", "1"),
        ("D", "chdir", "/tmp"),
        ("M", "clusters", "x"),
    ]


def test_short_option_prohibitions_and_managed_helper_rejection():
    from compute_mcp import slurm_policy as policy_module

    for token in ("-D/tmp", "-D=/tmp", "-Mcluster"):
        with pytest.raises(PlanInvalid):
            policy_module._validate_argv(
                (token,), stage="sbatch", mode="submit"
            )
    with pytest.raises(PlanInvalid):
        policy_module._validate_argv(
            ("-Z1",), stage="sbatch", mode="submit"
        )
    for token in ("-G1", "-c8", "-D=/tmp", "-n2"):
        with pytest.raises(PlanInvalid):
            policy_module._validate_argv(
                (token, "--parsable"),
                stage="sbatch",
                mode="submit",
                managed=True,
            )


def test_docker_inherits_container_compute_build_location_and_rejects_overrides():
    docker_container = ContainerConfig(
        runtime="docker",
        storage_root="/scratch/operator/computemcp",
        image="ubuntu:24.04",
        gpus=("nvidia",),
        build_location="compute",
    )
    local_defaults = {
        "architecture": "x86_64",
        "host_key_sha256": PIN_A,
        "gpus-per-node": 1,
        "walltime": "02:00:00",
    }
    inherited = resolve_queue_environment(
        "development",
        container=docker_container,
        recipe=None,
        local=local_defaults,
    )
    assert inherited.build_location == "compute"
    assert inherited.defaults_origin["build_location"] == "container"

    base_policy = _complete_policy()
    base_v100 = base_policy.queues["gpu-v100"]
    assert isinstance(base_v100, QueueProfile)

    def _docker_target(environment):
        policy = dataclasses.replace(
            base_policy,
            queues=MappingProxyType(
                {
                    "gpu-v100": dataclasses.replace(
                        base_v100,
                        environments=MappingProxyType(
                            {"development": environment}
                        ),
                        default_environment="development",
                    )
                }
            ),
        )
        return _make_target(policy, container=docker_container)

    target = _docker_target(inherited)
    validate_target_policy(target)
    _cfg, snapshot, _target = _fixture(target=target)
    plan = _plan(snapshot, queue="gpu-v100", environment="development")
    assert plan.environment == "development"

    local_override = resolve_queue_environment(
        "development",
        container=docker_container,
        recipe=None,
        local={**local_defaults, "build-location": "compute"},
    )
    assert local_override.defaults_origin["build_location"] == "local"
    recipe_override = resolve_queue_environment(
        "development",
        container=docker_container,
        recipe={
            "image": "ubuntu:24.04",
            "gpus": ["nvidia"],
            "build_location": "compute",
        },
        local=local_defaults,
    )
    assert recipe_override.defaults_origin["build_location"] == "recipe"
    for override in (local_override, recipe_override):
        with pytest.raises(
            ConfigError, match="require container runtime 'apptainer'"
        ):
            validate_target_policy(_docker_target(override))


# -- derived clean root mode ------------------------------------------------


def _derived_benchmark_env():
    return resolve_queue_environment(
        "benchmark",
        container=CONTAINER,
        recipe=None,
        local={
            "architecture": "x86_64",
            "container_user": "runner",
            "root_mode": "clean",
            "gpus-per-node": 4,
            "walltime": "06:00:00",
        },
    )


def _derived_profile(env=None):
    policy = _complete_policy()
    v100 = policy.queues["gpu-v100"]
    return dataclasses.replace(
        v100,
        environments=MappingProxyType(
            {
                **dict(v100.environments),
                "benchmark": env if env is not None else _derived_benchmark_env(),
            }
        ),
    )


def test_derived_clean_source_policy_identity_and_manifest():
    assert clean_source_for("clean", CLEAN_IMAGE, IMAGE_DIGEST) == "operator"
    assert clean_source_for("clean", None, None) == "derived"
    assert clean_source_for("fakeroot", None, None) is None
    for args in (
        ("clean", CLEAN_IMAGE, None),
        ("clean", None, IMAGE_DIGEST),
        ("fakeroot", CLEAN_IMAGE, None),
        ("fakeroot", None, IMAGE_DIGEST),
        ("fakeroot", CLEAN_IMAGE, IMAGE_DIGEST),
    ):
        with pytest.raises(ValueError):
            clean_source_for(*args)

    env = _derived_benchmark_env()
    assert env.root_mode == "clean"
    assert env.clean_image is None and env.image_digest is None
    assert env.image == CONTAINER.image
    assert env.defaults_origin["image"] == "container"
    assert env.defaults_origin["build_location"] == "container"
    profile = _derived_profile(env)
    target = _make_target()
    expected_source_rev = recipe_build_revision_for(
        target, profile, env, root_mode="fakeroot", container_user="runner"
    )
    assert (
        derived_source_revision_for(
            target, profile, env, container_user="runner"
        )
        == expected_source_rev
    )
    assert recipe_build_revision_for(target, profile, env) != expected_source_rev

    manifest = build_manifest_inputs_for(target, profile, env)
    assert manifest["clean_source"] == "derived"
    assert manifest["derived_source_revision"] == expected_source_rev
    assert manifest["source_identity"] == {
        "kind": "derived-sandbox",
        "ref": expected_source_rev,
        "digest": None,
        "verified": False,
    }
    assert manifest["source_identity_verified"] is False

    identity = deployment_identity_for(target, profile, env)
    assert identity["clean_source"] == "derived"
    assert identity["derived_source_revision"] == expected_source_rev

    # Operator clean may point at a different image than the fakeroot image
    # and keeps its previous identity/manifest shape (no derived-only fields).
    operator_env = _benchmark_env()
    assert operator_env.clean_image == CLEAN_IMAGE
    assert operator_env.clean_image != target.container.image
    operator_profile = _complete_policy().queues["gpu-v100"]
    operator_manifest = build_manifest_inputs_for(
        target, operator_profile, operator_env
    )
    for key in ("clean_source", "derived_source_revision"):
        assert key not in operator_manifest
    assert operator_manifest["source_identity"]["kind"] == "clean-sif"
    assert operator_manifest["source_identity"]["verified"] is True
    operator_identity = deployment_identity_for(
        target, operator_profile, operator_env
    )
    for key in ("clean_source", "derived_source_revision"):
        assert key not in operator_identity


def test_derived_clean_refuses_mixed_explicit_and_pinned_configs():
    base_local = {
        "architecture": "x86_64",
        "container_user": "runner",
        "root_mode": "clean",
        "gpus-per-node": 4,
        "walltime": "06:00:00",
    }
    for extra in (
        {"clean-image": CLEAN_IMAGE},
        {"image-digest": IMAGE_DIGEST},
        {"image": "docker://example.invalid/benchmark:1"},
        {"build-location": "compute"},
        {"host_key_sha256": PIN_B},
    ):
        with pytest.raises(ConfigError):
            resolve_queue_environment(
                "benchmark",
                container=CONTAINER,
                local={**base_local, **extra},
            )
    for recipe in (
        {**vars(DEV_RECIPE), "image": "docker://ubuntu:24.04"},
        {
            **vars(DEV_RECIPE),
            "image": None,
            "build_location": "compute",
        },
    ):
        recipe_obj = SimpleNamespace(**recipe)
        with pytest.raises(ConfigError):
            resolve_queue_environment(
                "benchmark",
                container=CONTAINER,
                recipe=recipe_obj,
                local=base_local,
            )
    env = _derived_benchmark_env()
    profile = _derived_profile(env)
    docker_container = dataclasses.replace(CONTAINER, runtime="docker")
    docker_target = _make_target(container=docker_container)
    with pytest.raises(PlanInvalid, match="apptainer"):
        deployment_identity_for(docker_target, profile, env)


def _derived_override_env(root_mode=None, **extra):
    local = {
        "architecture": "x86_64",
        "container_user": "runner",
        "gpus-per-node": 1,
        "walltime": "02:00:00",
        **extra,
    }
    if root_mode is not None:
        local["root_mode"] = root_mode
    return resolve_queue_environment(
        "development", container=CONTAINER, recipe=None, local=local
    )


def _derived_override_fixture(env, *, container=CONTAINER):
    policy = _complete_policy()
    v100 = policy.queues["gpu-v100"]
    profile = dataclasses.replace(
        v100,
        environments=MappingProxyType(
            {**dict(v100.environments), "development": env}
        ),
    )
    policy = _replace_queue(policy, "gpu-v100", profile)
    target = _make_target(policy, container=container)
    _c, snap, _ = _fixture(target=target)
    return target, profile, snap


@pytest.mark.parametrize("configured_root", [None, "fakeroot"])
def test_request_clean_derives_from_inherited_or_fakeroot_environment(
    configured_root,
):
    env = _derived_override_env(configured_root)
    assert env.root_mode == configured_root
    assert env.clean_image is None and env.image_digest is None
    assert env.host_key_sha256 is None
    assert env.defaults_origin["image"] == "container"
    assert env.defaults_origin["build_location"] == "container"
    target, profile, snapshot = _derived_override_fixture(env)
    expected_source = recipe_build_revision_for(
        target, profile, env, root_mode="fakeroot", container_user="runner"
    )
    assert (
        derived_source_revision_for(
            target, profile, env, container_user="runner"
        )
        == expected_source
    )

    plans = {}
    for mode in ("preview", "submit"):
        plans[mode] = _plan(
            snapshot,
            queue="gpu-v100",
            environment="development",
            root_mode="clean",
            mode=mode,
        )
    preview, submit = plans["preview"], plans["submit"]
    for plan in (preview, submit):
        assert plan.root_mode == "clean"
        assert plan.clean_source == "derived"
        assert plan.clean_image is None and plan.image_digest is None
        assert plan.derived_source_revision == expected_source
        assert plan.container_user == "runner"
        assert plan.defaults_origin["root_mode"] == "request"
    assert preview.plan_digest == submit.plan_digest
    assert preview.recipe_build_revision == submit.recipe_build_revision
    assert preview.deployment_digest == submit.deployment_digest

    manifest = build_manifest_inputs_for(
        target, profile, env, root_mode="clean", container_user="runner"
    )
    assert manifest["root_mode"] == "clean"
    assert manifest["clean_source"] == "derived"
    assert manifest["derived_source_revision"] == expected_source
    assert manifest["source_identity"] == {
        "kind": "derived-sandbox",
        "ref": expected_source,
        "digest": None,
        "verified": False,
    }
    identity = deployment_identity_for(
        target, profile, env, root_mode="clean", container_user="runner"
    )
    assert identity["root_mode"] == "clean"
    assert identity["clean_source"] == "derived"
    assert identity["derived_source_revision"] == expected_source


def test_request_clean_operator_environment_stays_operator_clean():
    _cfg, snapshot, _target = _fixture()
    plan = _plan(
        snapshot,
        queue="gpu-v100",
        environment="benchmark",
        root_mode="clean",
    )
    assert plan.root_mode == "clean"
    assert plan.clean_source == "operator"
    assert plan.clean_image == CLEAN_IMAGE
    assert plan.image_digest == IMAGE_DIGEST
    assert plan.derived_source_revision is None


@pytest.mark.parametrize("configured_root", [None, "fakeroot"])
def test_request_clean_refuses_pinned_host_key(configured_root):
    env = _derived_override_env(configured_root, host_key_sha256=PIN_A)
    target, _profile, snapshot = _derived_override_fixture(env)
    assert target.root_mode == "fakeroot"
    with pytest.raises(PlanInvalid, match="host_key_sha256 pin"):
        _plan(
            snapshot,
            queue="gpu-v100",
            environment="development",
            root_mode="clean",
        )


@pytest.mark.parametrize("configured_root", [None, "fakeroot"])
def test_request_clean_refuses_non_apptainer_runtime(configured_root):
    env = _derived_override_env(configured_root)
    docker_container = dataclasses.replace(CONTAINER, runtime="docker")
    _target, _profile, snapshot = _derived_override_fixture(
        env, container=docker_container
    )
    with pytest.raises(PlanInvalid, match="apptainer"):
        _plan(
            snapshot,
            queue="gpu-v100",
            environment="development",
            root_mode="clean",
        )


@pytest.mark.parametrize("configured_root", [None, "fakeroot"])
@pytest.mark.parametrize(
    ("extra", "message"),
    [
        ({"image": "docker://example.invalid/override:1"}, "explicit image"),
        ({"build-location": "compute"}, "build-location"),
    ],
)
def test_request_clean_refuses_explicit_image_or_build_location(
    configured_root, extra, message
):
    env = _derived_override_env(configured_root, **extra)
    _target, _profile, snapshot = _derived_override_fixture(env)
    with pytest.raises(PlanInvalid, match=message):
        _plan(
            snapshot,
            queue="gpu-v100",
            environment="development",
            root_mode="clean",
        )


def test_available_root_modes_policy_surface():
    inherited_env = _derived_override_env(None)
    _target, _profile, snapshot = _derived_override_fixture(inherited_env)
    default_plan = _plan(
        snapshot, queue="gpu-v100", environment="development"
    )
    assert default_plan.root_mode == "fakeroot"
    assert dict(default_plan.available_root_modes) == {
        "fakeroot": "target",
        "clean": "derived",
    }
    clean_plan = _plan(
        snapshot,
        queue="gpu-v100",
        environment="development",
        root_mode="clean",
    )
    assert clean_plan.root_mode == "clean"
    assert dict(clean_plan.available_root_modes) == {
        "fakeroot": "target",
        "clean": "derived",
    }
    assert clean_plan.defaults_origin["root_mode"] == "request"
    assert plan_summary(clean_plan)["available_root_modes"] == {
        "fakeroot": "target",
        "clean": "derived",
    }

    explicit_env = _derived_override_env("fakeroot")
    _target, _profile, snapshot = _derived_override_fixture(explicit_env)
    explicit_plan = _plan(
        snapshot, queue="gpu-v100", environment="development"
    )
    assert dict(explicit_plan.available_root_modes) == {
        "fakeroot": "local",
        "clean": "derived",
    }

    configured_derived_env = _derived_benchmark_env()
    _target, _profile, snapshot = _derived_override_fixture(
        configured_derived_env
    )
    configured_derived_plan = _plan(
        snapshot, queue="gpu-v100", environment="development"
    )
    assert configured_derived_plan.root_mode == "clean"
    assert dict(configured_derived_plan.available_root_modes) == {
        "clean": "derived"
    }

    _cfg, snapshot, _target = _fixture()
    operator_plan = _plan(
        snapshot, queue="gpu-v100", environment="benchmark"
    )
    assert operator_plan.root_mode == "clean"
    assert dict(operator_plan.available_root_modes) == {
        "clean": "operator"
    }
    assert plan_summary(operator_plan)["available_root_modes"] == {
        "clean": "operator"
    }


def test_available_root_modes_excludes_unavailable_clean():
    docker_env = _derived_override_env(None)
    docker_container = dataclasses.replace(CONTAINER, runtime="docker")
    _target, _profile, snapshot = _derived_override_fixture(
        docker_env, container=docker_container
    )
    docker_plan = _plan(
        snapshot, queue="gpu-v100", environment="development"
    )
    assert docker_plan.root_mode == "fakeroot"
    assert dict(docker_plan.available_root_modes) == {
        "fakeroot": "target"
    }

    pinned_env = _derived_override_env(None, host_key_sha256=PIN_A)
    _target, _profile, snapshot = _derived_override_fixture(pinned_env)
    pinned_plan = _plan(
        snapshot, queue="gpu-v100", environment="development"
    )
    assert pinned_plan.root_mode == "fakeroot"
    assert dict(pinned_plan.available_root_modes) == {
        "fakeroot": "target"
    }

    for extra in (
        {"image": "docker://example.invalid/override:1"},
        {"build-location": "compute"},
    ):
        provenance_env = _derived_override_env("fakeroot", **extra)
        _target, _profile, snapshot = _derived_override_fixture(
            provenance_env
        )
        provenance_plan = _plan(
            snapshot, queue="gpu-v100", environment="development"
        )
        assert provenance_plan.root_mode == "fakeroot"
        assert dict(provenance_plan.available_root_modes) == {
            "fakeroot": "local"
        }


def test_request_fakeroot_against_clean_environment_is_refused():
    _cfg, snapshot, _target = _fixture()
    with pytest.raises(PlanInvalid, match="root_mode override conflicts"):
        _plan(
            snapshot,
            queue="gpu-v100",
            environment="benchmark",
            root_mode="fakeroot",
        )
