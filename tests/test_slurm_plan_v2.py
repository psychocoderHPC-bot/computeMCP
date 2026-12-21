# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
"""Allocation/render tests for queue-local environments.

These tests exercise ``merge_plan_defaults`` and
``validate_environment_defaults`` together with the existing single renderer
(``allocation.compute_plan`` / ``render_args``) and the policy renderer for
equivalent legacy plans. The lightweight queue/environment/profile dataclasses
below mirror the v2 policy types so queue-limit scenarios are verified at the
allocation interface independent of the v2 config parser.

Canonical renderer parity is asserted through the real ``parse_config`` /
``resolve_effective_plan`` / ``verify_rendered_plan`` path.
"""

from __future__ import annotations

from dataclasses import dataclass, replace
from types import MappingProxyType
from typing import Any, Mapping

import pytest

from compute_mcp.allocation import (
    compute_plan,
    merge_plan_defaults,
    render_args,
    validate_conflicts,
    validate_environment_defaults,
    validate_managed_stages,
)
from compute_mcp.config import (
    AllocationConfig,
    ConfigError,
    NodeConfig,
    SlurmConfig,
    SlurmStageConfig,
    TargetConfig,
    TransportConfig,
    format_duration_minutes,
    parse_config,
    parse_duration_minutes_exact,
)
from compute_mcp.slurm_policy import (
    PlanInput,
    PlanInvalid,
    ResourceVector,
    resolve_effective_plan,
    verify_rendered_plan,
)


# ---------------------------------------------------------------------------
# Lightweight stubs mirroring the v2 queue/environment types
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class StubNodeShape:
    cpus: int
    gpus: int
    memory_mib: int


@dataclass(frozen=True)
class StubEnvironment:
    name: str
    nodes: int | None = None
    gpus_per_node: int | None = None
    cpus_per_node: int | None = None
    mem_per_node_mib: int | None = None
    walltime_minutes: int | None = None
    gpus: tuple[str, ...] = ("nvidia",)


@dataclass(frozen=True)
class StubQueueProfile:
    name: str
    partition: str
    account: str
    qos: str
    node: StubNodeShape
    allocation: AllocationConfig
    stages: Mapping[str, SlurmStageConfig]
    max_nodes: int
    max_gpus_per_node: int
    max_cpus_per_node: int
    max_mem_mib_per_node: int
    default_time_minutes: int
    max_time_minutes: int
    environments: Mapping[str, StubEnvironment]
    default_environment: str


@dataclass(frozen=True)
class StubPlan:
    environment: str
    nodes: int
    gpus_per_node: int
    cpus_per_node: int
    memory_per_node_mib: int
    walltime_minutes: int
    mode: str
    resources: ResourceVector
    overrides: Mapping[str, Any]
    origins: Mapping[str, str]
    cleared: tuple[str, ...]
    sbatch_argv: tuple[str, ...]
    srun_argv: tuple[str, ...]


class SubmitSpy:
    """Models a gateway submission that must never run on an invalid plan."""

    def __init__(self) -> None:
        self.plans: list[StubPlan] = []

    @property
    def calls(self) -> int:
        return len(self.plans)

    def submit(
        self,
        queue: StubQueueProfile,
        environment: str | None = None,
        *,
        overrides: Mapping[str, Any] | None = None,
        walltime: str | None = None,
    ) -> StubPlan:
        plan = resolve_stub_plan(
            queue,
            environment,
            overrides=overrides,
            walltime=walltime,
        )
        self.plans.append(plan)
        return plan


def _effective_max_nodes(queue: StubQueueProfile) -> int:
    if queue.allocation.max_nodes is None:
        return queue.max_nodes
    return min(queue.max_nodes, queue.allocation.max_nodes)


def _profile_stages(
    queue: StubQueueProfile, walltime_minutes: int
) -> Mapping[str, SlurmStageConfig]:
    sbatch_template = queue.stages.get("sbatch", SlurmStageConfig())
    srun_template = queue.stages.get("srun", SlurmStageConfig())
    sbatch_options: dict[str, object] = {"partition": queue.partition}
    if queue.qos is not None:
        sbatch_options["qos"] = queue.qos
    sbatch_options["time"] = format_duration_minutes(walltime_minutes)
    for key, value in sbatch_template.options.items():
        if key in ("partition", "qos", "time", "account"):
            continue
        sbatch_options[key] = value
    srun_options = {
        key: value
        for key, value in srun_template.options.items()
        if key not in ("partition", "qos", "time", "account")
    }
    return MappingProxyType(
        {
            "sbatch": SlurmStageConfig(
                options=sbatch_options,
                mapping=dict(sbatch_template.mapping),
                account=queue.account,
            ),
            "srun": SlurmStageConfig(
                options=srun_options,
                mapping=dict(srun_template.mapping),
                account=None,
            ),
        }
    )


def _derived_target(
    queue: StubQueueProfile,
    stages: Mapping[str, SlurmStageConfig],
) -> TargetConfig:
    allocation = replace(
        queue.allocation, max_nodes=_effective_max_nodes(queue)
    )
    node = NodeConfig(
        cpus=queue.node.cpus,
        gpus=queue.node.gpus if queue.node.gpus > 0 else None,
        memory=f"{queue.node.memory_mib}M",
    )
    return TargetConfig(
        name="rosi",
        user="agent",
        host_key_sha256="SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
        transport=TransportConfig(
            kind="direct", remote_host="127.0.0.1", remote_port=22
        ),
        node=node,
        allocation=allocation,
        slurm=SlurmConfig(
            sbatch=stages.get("sbatch", SlurmStageConfig()),
            srun=stages.get("srun", SlurmStageConfig()),
        ),
    )


def resolve_stub_plan(
    queue: StubQueueProfile,
    environment: str | None = None,
    *,
    overrides: Mapping[str, Any] | None = None,
    walltime: str | None = None,
) -> StubPlan:
    """Mirror the canonical v2 allocation path for one request."""
    env_name = environment if environment is not None else queue.default_environment
    env = queue.environments.get(env_name)
    if env is None:
        raise PlanInvalid("unknown environment")

    queue_defaults: dict[str, Any] = {}
    if queue.allocation.default_gpus is not None:
        queue_defaults["gpus-per-node"] = queue.allocation.default_gpus
    if queue.allocation.default_cpus is not None:
        queue_defaults["cpus-per-node"] = queue.allocation.default_cpus
    environment_defaults: dict[str, Any] = {}
    for key, value in (
        ("nodes", env.nodes),
        ("gpus-per-node", env.gpus_per_node),
        ("cpus-per-node", env.cpus_per_node),
        ("mem-per-node", env.mem_per_node_mib),
    ):
        if value is not None:
            environment_defaults[key] = value

    try:
        validate_environment_defaults(
            queue_defaults=queue_defaults,
            environment_defaults=environment_defaults,
        )
        merged = merge_plan_defaults(
            queue_defaults=queue_defaults,
            environment_defaults=environment_defaults,
            explicit_overrides=dict(overrides or {}),
            queue_mode=queue.allocation.multi_node,
            max_nodes=_effective_max_nodes(queue),
        )
    except ConfigError as exc:
        raise PlanInvalid(str(exc)) from exc

    if walltime is not None:
        try:
            walltime_minutes = parse_duration_minutes_exact(
                walltime, where="walltime"
            )
        except ConfigError as exc:
            raise PlanInvalid("invalid walltime") from exc
    elif env.walltime_minutes is not None:
        walltime_minutes = env.walltime_minutes
    else:
        walltime_minutes = queue.default_time_minutes
    if walltime_minutes <= 0 or walltime_minutes > queue.max_time_minutes:
        raise PlanInvalid("requested duration exceeds the permitted queue bounds")

    stages = _profile_stages(queue, walltime_minutes)
    derived = _derived_target(queue, stages)
    try:
        validate_managed_stages(derived)
        validate_conflicts(derived)
        resolved = compute_plan(derived, dict(merged.overrides))
        sbatch_args, srun_args = render_args(derived, resolved)
    except ConfigError as exc:
        raise PlanInvalid(str(exc)) from exc
    except AssertionError as exc:
        raise PlanInvalid("the effective plan does not render to valid flags") from exc

    nodes = resolved.nodes
    gpus_per = resolved.gpus_per_node if resolved.gpus_per_node is not None else 0
    cpus_per = resolved.cpus_per_node
    mem_per = resolved.memory_per_node_mib
    if cpus_per is None or cpus_per < 1 or mem_per is None or mem_per < 1 or gpus_per < 0:
        raise PlanInvalid("resource cost cannot be bounded")
    if (
        gpus_per > queue.node.gpus
        or cpus_per > queue.node.cpus
        or mem_per > queue.node.memory_mib
    ):
        raise PlanInvalid("requested resources exceed the node shape")
    if (
        nodes > queue.max_nodes
        or gpus_per > queue.max_gpus_per_node
        or cpus_per > queue.max_cpus_per_node
        or mem_per > queue.max_mem_mib_per_node
    ):
        raise PlanInvalid("requested resources exceed the permitted queue bounds")
    if resolved.mode in ("full", "exclusive"):
        if (
            cpus_per != queue.node.cpus
            or gpus_per != queue.node.gpus
            or mem_per != queue.node.memory_mib
        ):
            raise PlanInvalid(
                "partial overrides are not permitted for full or exclusive allocation"
            )
    resources = ResourceVector(
        nodes=nodes,
        gpus=nodes * gpus_per,
        cpus=nodes * cpus_per,
        memory_mib=nodes * mem_per,
    )
    return StubPlan(
        environment=env_name,
        nodes=nodes,
        gpus_per_node=gpus_per,
        cpus_per_node=cpus_per,
        memory_per_node_mib=mem_per,
        walltime_minutes=walltime_minutes,
        mode=resolved.mode,
        resources=resources,
        overrides=dict(merged.overrides),
        origins=dict(merged.origins),
        cleared=merged.cleared,
        sbatch_argv=tuple(sbatch_args) + ("--parsable",),
        srun_argv=tuple(srun_args),
    )


# ---------------------------------------------------------------------------
# Fixtures: Example A (complete v2 example) queue and CPU-only variant
# ---------------------------------------------------------------------------

EXAMPLE_E_STAGES = MappingProxyType(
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
            mapping={"nodes": "nodes", "cpus-per-node": "cpus-per-task"},
        ),
    }
)


def example_e_queue(
    *,
    single_node: str = "gpu-proportional",
    multi_node: str = "full",
) -> StubQueueProfile:
    environments = MappingProxyType(
        {
            "development": StubEnvironment(
                name="development",
                nodes=1,
                gpus_per_node=1,
                walltime_minutes=120,
                gpus=("nvidia",),
            ),
            "benchmark": StubEnvironment(
                name="benchmark",
                nodes=1,
                gpus_per_node=4,
                walltime_minutes=360,
                gpus=("nvidia",),
            ),
        }
    )
    return StubQueueProfile(
        name="gpu-v100",
        partition="gpu-v100-int",
        account="project123",
        qos="normal",
        node=StubNodeShape(cpus=48, gpus=4, memory_mib=300000),
        allocation=AllocationConfig(
            single_node=single_node,
            multi_node=multi_node,
            max_nodes=2,
        ),
        stages=EXAMPLE_E_STAGES,
        max_nodes=2,
        max_gpus_per_node=4,
        max_cpus_per_node=48,
        max_mem_mib_per_node=300000,
        default_time_minutes=60,
        max_time_minutes=720,
        environments=environments,
        default_environment="development",
    )


CPU_STAGES = MappingProxyType(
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
            mapping={"nodes": "nodes", "cpus-per-node": "cpus-per-task"},
        ),
    }
)


def cpu_only_queue() -> StubQueueProfile:
    environment = StubEnvironment(
        name="cpu",
        nodes=1,
        cpus_per_node=16,
        mem_per_node_mib=32000,
        walltime_minutes=60,
        gpus=(),
    )
    return StubQueueProfile(
        name="cpu",
        partition="cpu",
        account="project123",
        qos="normal",
        node=StubNodeShape(cpus=64, gpus=0, memory_mib=128000),
        allocation=AllocationConfig(
            default_cpus=8,
            single_node="cpu-proportional",
            multi_node="full",
            max_nodes=1,
        ),
        stages=CPU_STAGES,
        max_nodes=1,
        max_gpus_per_node=0,
        max_cpus_per_node=64,
        max_mem_mib_per_node=128000,
        default_time_minutes=20,
        max_time_minutes=120,
        environments=MappingProxyType({"cpu": environment}),
        default_environment="cpu",
    )


# ---------------------------------------------------------------------------
# Example E plan table and exact rendered arguments
# ---------------------------------------------------------------------------

def test_example_e_table_exact_plans_and_rendered_argv():
    queue = example_e_queue()
    base_sbatch = (
        "--account=project123",
        "--partition=gpu-v100-int",
        "--qos=normal",
    )
    base_srun = ("--ntasks-per-node=1", "--cpu-bind=none")

    cases = [
        (
            None,
            {},
            "development",
            1,
            1,
            12,
            75000,
            120,
            "gpu-proportional",
            ResourceVector(1, 1, 12, 75000),
            {"nodes": "environment", "gpus-per-node": "environment"},
            (),
            base_sbatch
            + (
                "--time=02:00:00",
                "--ntasks-per-node=1",
                "--nodes=1",
                "--gres=gpu:1",
                "--cpus-per-task=12",
                "--mem=75000M",
                "--parsable",
            ),
            base_srun + ("--nodes=1", "--cpus-per-task=12"),
        ),
        (
            "development",
            {"gpus-per-node": 2},
            "development",
            1,
            2,
            24,
            150000,
            120,
            "gpu-proportional",
            ResourceVector(1, 2, 24, 150000),
            {"nodes": "environment", "gpus-per-node": "request"},
            (),
            base_sbatch
            + (
                "--time=02:00:00",
                "--ntasks-per-node=1",
                "--nodes=1",
                "--gres=gpu:2",
                "--cpus-per-task=24",
                "--mem=150000M",
                "--parsable",
            ),
            base_srun + ("--nodes=1", "--cpus-per-task=24"),
        ),
        (
            "benchmark",
            {},
            "benchmark",
            1,
            4,
            48,
            300000,
            360,
            "gpu-proportional",
            ResourceVector(1, 4, 48, 300000),
            {"nodes": "environment", "gpus-per-node": "environment"},
            (),
            base_sbatch
            + (
                "--time=06:00:00",
                "--ntasks-per-node=1",
                "--nodes=1",
                "--gres=gpu:4",
                "--cpus-per-task=48",
                "--mem=300000M",
                "--parsable",
            ),
            base_srun + ("--nodes=1", "--cpus-per-task=48"),
        ),
        (
            "development",
            {"nodes": 2},
            "development",
            2,
            4,
            48,
            300000,
            120,
            "full",
            ResourceVector(2, 8, 96, 600000),
            {"nodes": "request"},
            ("gpus-per-node",),
            base_sbatch
            + (
                "--time=02:00:00",
                "--ntasks-per-node=1",
                "--nodes=2",
                "--gres=gpu:4",
                "--cpus-per-task=48",
                "--mem=300000M",
                "--parsable",
            ),
            base_srun + ("--nodes=2", "--cpus-per-task=48"),
        ),
    ]
    for (
        environment,
        overrides,
        expected_env,
        nodes,
        gpus_per,
        cpus_per,
        mem_per,
        walltime,
        mode,
        resources,
        origins,
        cleared,
        sbatch,
        srun,
    ) in cases:
        plan = resolve_stub_plan(
            queue, environment, overrides=overrides
        )
        assert plan.environment == expected_env
        assert (
            plan.nodes,
            plan.gpus_per_node,
            plan.cpus_per_node,
            plan.memory_per_node_mib,
            plan.walltime_minutes,
            plan.mode,
        ) == (nodes, gpus_per, cpus_per, mem_per, walltime, mode)
        assert plan.resources == resources
        assert plan.origins == origins
        assert plan.cleared == cleared
        assert plan.sbatch_argv == sbatch
        assert plan.srun_argv == srun


def test_example_e_cpu_only_queue_no_gpu_request_or_flags():
    queue = cpu_only_queue()
    env = queue.environments["cpu"]
    assert env.gpus == ()

    plan = resolve_stub_plan(queue, "cpu")
    assert plan.mode == "cpu-proportional"
    assert (
        plan.nodes,
        plan.gpus_per_node,
        plan.cpus_per_node,
        plan.memory_per_node_mib,
        plan.walltime_minutes,
    ) == (1, 0, 16, 32000, 60)
    assert plan.resources == ResourceVector(1, 0, 16, 32000)
    assert plan.origins == {
        "nodes": "environment",
        "cpus-per-node": "environment",
        "mem-per-node": "environment",
    }
    assert plan.sbatch_argv == (
        "--account=project123",
        "--partition=cpu",
        "--qos=normal",
        "--time=01:00:00",
        "--ntasks-per-node=1",
        "--nodes=1",
        "--cpus-per-task=16",
        "--mem=32000M",
        "--parsable",
    )
    assert plan.srun_argv == (
        "--ntasks-per-node=1",
        "--cpu-bind=none",
        "--nodes=1",
        "--cpus-per-task=16",
    )
    for arg in plan.sbatch_argv + plan.srun_argv:
        assert "gpu" not in arg.lower()
        assert "gres" not in arg.lower()

    # Queue global CPU default applies when the environment omits CPUs and the
    # explicitly configured values stay explicit after merging.
    queue_without_env_cpus = replace(
        queue,
        environments=MappingProxyType(
            {
                "cpu": replace(
                    env,
                    cpus_per_node=None,
                    mem_per_node_mib=32000,
                )
            }
        ),
    )
    from_queue = resolve_stub_plan(queue_without_env_cpus, "cpu")
    assert (from_queue.cpus_per_node, from_queue.memory_per_node_mib) == (8, 32000)
    assert from_queue.origins["cpus-per-node"] == "queue"
    assert from_queue.origins["mem-per-node"] == "environment"

    spy = SubmitSpy()
    with pytest.raises(PlanInvalid):
        spy.submit(queue, "cpu", overrides={"gpus-per-node": 1})
    assert spy.calls == 0


# ---------------------------------------------------------------------------
# over-cap override rejection before remote submission
# ---------------------------------------------------------------------------

def test_over_cap_override_rejected_before_submit():
    queue = example_e_queue()
    spy = SubmitSpy()
    rejected = [
        ("development", {"gpus-per-node": 5}, None),
        ("development", {"cpus-per-node": 49}, None),
        ("development", {"mem-per-node": "300001M"}, None),
        ("development", {"nodes": 3}, None),
        ("development", {"gpus-per-node": 0}, None),
        ("development", {"gpus-per-node": True}, None),
        ("development", {"mem-per-node": "1.5M"}, None),
        ("development", {}, "13:00:00"),
    ]
    for environment, overrides, walltime in rejected:
        with pytest.raises(PlanInvalid):
            spy.submit(
                queue,
                environment,
                overrides=overrides,
                walltime=walltime,
            )
        assert spy.calls == 0


def test_boundary_requests_within_caps_are_accepted():
    queue = example_e_queue()
    spy = SubmitSpy()
    one = spy.submit(
        queue,
        "development",
        overrides={"gpus-per-node": 4},
        walltime="12:00:00",
    )
    assert one.resources == ResourceVector(1, 4, 48, 300000)
    assert one.walltime_minutes == 720
    assert spy.calls == 1

    two = spy.submit(queue, "development", overrides={"nodes": 2})
    assert two.resources == ResourceVector(2, 8, 96, 600000)
    assert spy.calls == 2


# ---------------------------------------------------------------------------
# full-node/exclusive conflicts and partial-default rejection
# ---------------------------------------------------------------------------

def test_full_node_conflicts_and_multi_partial_defaults_rejected():
    queue = example_e_queue()
    spy = SubmitSpy()
    for overrides in (
        {"nodes": 2, "gpus-per-node": 2},
        {"nodes": 2, "cpus-per-node": 24},
        {"nodes": 2, "mem-per-node": "150000M"},
        {"nodes": 2, "gpus-per-node": 4},
        {
            "nodes": 2,
            "gpus-per-node": 4,
            "cpus-per-node": 48,
            "mem-per-node": "300000M",
        },
    ):
        with pytest.raises(PlanInvalid):
            spy.submit(queue, "development", overrides=overrides)
        assert spy.calls == 0

    # A layer that itself defaults multiple nodes and partial per-node values
    # is inconsistent and rejected before any plan is built.
    with pytest.raises(ConfigError, match="partial per-node"):
        validate_environment_defaults(
            queue_defaults={},
            environment_defaults={
                "nodes": 2,
                "gpus-per-node": 1,
                "cpus-per-node": 12,
            },
        )
    with pytest.raises(ConfigError, match="partial per-node"):
        validate_environment_defaults(
            queue_defaults={"nodes": 2, "gpus-per-node": 1},
            environment_defaults={},
        )
    with pytest.raises(ConfigError, match="partial per-node"):
        merge_plan_defaults(
            environment_defaults={"nodes": 2, "mem-per-node": "75000M"}
        )

    # Single-node full/exclusive with inherited partial defaults is also a
    # conflict: full-node billing requires the complete node shape.
    full_single = replace(
        queue,
        allocation=AllocationConfig(
            single_node="full", multi_node="full", max_nodes=2
        ),
    )
    with pytest.raises(PlanInvalid):
        spy.submit(full_single, "development")
    assert spy.calls == 0


def test_multi_node_exclusive_clears_partials_and_renders_exclusive():
    queue = example_e_queue(multi_node="exclusive")
    spy = SubmitSpy()
    plan = spy.submit(queue, "development", overrides={"nodes": 2})
    assert plan.mode == "exclusive"
    assert plan.cleared == ("gpus-per-node",)
    assert plan.origins == {"nodes": "request"}
    assert (
        plan.nodes,
        plan.gpus_per_node,
        plan.cpus_per_node,
        plan.memory_per_node_mib,
    ) == (2, 4, 48, 300000)
    assert plan.resources == ResourceVector(2, 8, 96, 600000)
    assert plan.sbatch_argv == (
        "--account=project123",
        "--partition=gpu-v100-int",
        "--qos=normal",
        "--time=02:00:00",
        "--ntasks-per-node=1",
        "--nodes=2",
        "--gres=gpu:4",
        "--cpus-per-task=48",
        "--mem=300000M",
        "--exclusive",
        "--parsable",
    )
    assert plan.srun_argv == (
        "--ntasks-per-node=1",
        "--cpu-bind=none",
        "--nodes=2",
        "--cpus-per-task=48",
    )
    assert spy.calls == 1

    with pytest.raises(PlanInvalid):
        spy.submit(
            queue,
            "development",
            overrides={"nodes": 2, "gpus-per-node": 2},
        )
    assert spy.calls == 1


# ---------------------------------------------------------------------------
# defaults origin/precedence and explicit clearing through the interface
# ---------------------------------------------------------------------------

def test_defaults_origins_precedence_walltime_and_clearing():
    queue = replace(
        example_e_queue(),
        allocation=AllocationConfig(
            default_gpus=2,
            default_cpus=10,
            single_node="gpu-proportional",
            multi_node="full",
            max_nodes=2,
        ),
    )
    # Environment defaults override the queue defaults; queue CPU default is
    # inherited and remains explicit rather than being recalculated.
    default_plan = resolve_stub_plan(queue, "development")
    assert default_plan.origins == {
        "nodes": "environment",
        "gpus-per-node": "environment",
        "cpus-per-node": "queue",
    }
    assert (
        default_plan.nodes,
        default_plan.gpus_per_node,
        default_plan.cpus_per_node,
        default_plan.memory_per_node_mib,
        default_plan.walltime_minutes,
    ) == (1, 1, 10, 75000, 120)
    assert default_plan.cleared == ()

    # Request overrides win; explicitly configured CPU/memory stay explicit.
    requested = resolve_stub_plan(
        queue,
        "development",
        overrides={"gpus-per-node": 2},
    )
    assert requested.origins == {
        "nodes": "environment",
        "gpus-per-node": "request",
        "cpus-per-node": "queue",
    }
    assert (
        requested.gpus_per_node,
        requested.cpus_per_node,
        requested.memory_per_node_mib,
    ) == (2, 10, 150000)

    cpu_override = resolve_stub_plan(
        queue,
        "development",
        overrides={"cpus-per-node": 24},
    )
    assert cpu_override.origins["cpus-per-node"] == "request"
    assert cpu_override.cpus_per_node == 24
    assert cpu_override.origins["gpus-per-node"] == "environment"

    # An environment that omits nodes relies on the one-node default (no node
    # entry in the merged overrides or origins).
    queue_no_env_nodes = replace(
        queue,
        environments=MappingProxyType(
            {
                "development": replace(
                    queue.environments["development"], nodes=None
                ),
                "benchmark": queue.environments["benchmark"],
            }
        ),
    )
    no_nodes = resolve_stub_plan(queue_no_env_nodes, "development")
    assert no_nodes.nodes == 1
    assert "nodes" not in no_nodes.overrides
    assert "nodes" not in no_nodes.origins

    # Walltime precedence: request > environment > queue default-time.
    assert resolve_stub_plan(queue, "development").walltime_minutes == 120
    assert resolve_stub_plan(queue, "benchmark").walltime_minutes == 360
    assert (
        resolve_stub_plan(
            queue, "development", walltime="00:45:00"
        ).walltime_minutes
        == 45
    )
    queue_no_env_walltime = replace(
        queue,
        environments=MappingProxyType(
            {
                "development": replace(
                    queue.environments["development"], walltime_minutes=None
                ),
                "benchmark": queue.environments["benchmark"],
            }
        ),
    )
    assert (
        resolve_stub_plan(queue_no_env_walltime, "development").walltime_minutes
        == 60
    )

    # Explicit clearing of inherited partial defaults on multi-node full:
    # queue CPU/GPU defaults disappear; the request node count stays.
    multi = resolve_stub_plan(queue, "development", overrides={"nodes": 2})
    assert multi.cleared == ("gpus-per-node", "cpus-per-node")
    assert multi.origins == {"nodes": "request"}
    assert multi.overrides == {"nodes": 2}
    assert multi.resources == ResourceVector(2, 8, 96, 600000)


# ---------------------------------------------------------------------------
# ResourceVector charging per node * nodes
# ---------------------------------------------------------------------------

def test_resource_vector_charges_per_node_times_nodes():
    queue = example_e_queue()
    single = resolve_stub_plan(queue, "benchmark")
    assert single.resources == ResourceVector(
        nodes=single.nodes,
        gpus=single.nodes * single.gpus_per_node,
        cpus=single.nodes * single.cpus_per_node,
        memory_mib=single.nodes * single.memory_per_node_mib,
    )
    assert single.resources.gpus == 4
    assert single.resources.cpus == 48
    assert single.resources.memory_mib == 300000

    multi = resolve_stub_plan(queue, "development", overrides={"nodes": 2})
    assert multi.resources.nodes == 2
    assert multi.resources.gpus == 2 * multi.gpus_per_node == 8
    assert multi.resources.cpus == 2 * multi.cpus_per_node == 96
    assert multi.resources.memory_mib == 2 * multi.memory_per_node_mib == 600000

    exclusive = resolve_stub_plan(
        example_e_queue(multi_node="exclusive"),
        "development",
        overrides={"nodes": 2},
    )
    assert exclusive.resources == ResourceVector(2, 8, 96, 600000)

    cpu = resolve_stub_plan(cpu_only_queue(), "cpu")
    assert cpu.resources == ResourceVector(1, 0, 16, 32000)


# ---------------------------------------------------------------------------
# C05: canonical v2 policy path uses the same renderer and verifier as stubs
# ---------------------------------------------------------------------------

def _canonical_example_a_raw() -> dict:
    pin_a = "SHA256:" + "A" * 43
    pin_b = "SHA256:" + "B" * 43
    return {
        "config-version": 2,
        "clients": {
            "alpaka": {
                "token": "secret-alpaka",
                "access": {
                    "rosi": {
                        "max-jobs": 4,
                        "queues": {
                            "gpu-v100": {
                                "environments": ["development"],
                                "max-jobs": 2,
                            }
                        },
                    }
                },
            }
        },
        "resource_pools": {
            "rosi-site": {
                "max-active-jobs": 8,
                "max-total-nodes": 8,
                "max-total-gpus": 32,
                "max-total-cpus": 768,
                "max-total-memory": "8192000M",
                "max-submissions-per-minute": 10,
                "max-inspections-per-minute": 30,
                "max-tests-per-minute": 4,
            }
        },
        "targets": {
            "rosi": {
                "transport": "tunnel",
                "ssh_targets": ["rosi"],
                "user": "site-login",
                "container_user": "ubuntu",
                "client_key": "/home/operator/.ssh/computemcp",
                "cluster_id": "rosi-cluster",
                "bundle": {"source": "computemcp-container"},
                "container": {
                    "runtime": "apptainer",
                    "storage-root": "/scratch/operator/computemcp",
                    "image": "docker://ubuntu:24.04",
                    "gpus": ["nvidia"],
                    "build-location": "login",
                },
                "node": {"cpus": 48, "gpus": 4, "memory": "300000M"},
                "allocation": {
                    "single-node": "gpu-proportional",
                    "multi-node": "full",
                    "max-nodes": 2,
                },
                "slurm": {
                    "resource-pool": "rosi-site",
                    "default-queue": "gpu-v100",
                    "sbatch": {
                        "ntasks-per-node": 1,
                        "mapping": {
                            "nodes": "nodes",
                            "gpus-per-node": "gres",
                            "cpus-per-node": "cpus-per-task",
                            "memory-per-node": "mem",
                            "exclusive": "exclusive",
                        },
                    },
                    "srun": {
                        "ntasks-per-node": 1,
                        "cpu-bind": "none",
                        "mapping": {
                            "nodes": "nodes",
                            "cpus-per-node": "cpus-per-task",
                        },
                    },
                },
                "queues": {
                    "gpu-v100": {
                        "partition": "gpu-v100-int",
                        "account": "project123",
                        "qos": "normal",
                        "default-environment": "development",
                        "default-time": "02:00:00",
                        "limits": {"nodes": 2, "time": "12:00:00"},
                        "environments": {
                            "development": {
                                "architecture": "x86_64",
                                "root_mode": "fakeroot",
                                "host_key_sha256": pin_a,
                                "gpus-per-node": 1,
                                "walltime": "02:00:00",
                            },
                            "benchmark": {
                                "architecture": "x86_64",
                                "root_mode": "fakeroot",
                                "host_key_sha256": pin_b,
                                "gpus-per-node": 4,
                                "walltime": "06:00:00",
                            },
                        },
                    }
                },
            }
        },
    }


def test_stub_render_matches_policy_render_verify_for_equivalent_canonical():
    snapshot = parse_config(_canonical_example_a_raw()).policy_snapshot
    assert snapshot is not None
    queue = example_e_queue()

    cases = [
        ("development", {}, None),
        ("development", {"gpus-per-node": 2}, None),
        ("benchmark", {"gpus-per-node": 4}, "06:00:00"),
        ("development", {"nodes": 2}, None),
    ]
    for environment, overrides, walltime in cases:
        stub = resolve_stub_plan(
            queue,
            environment,
            overrides=overrides,
            walltime=walltime,
        )
        request_overrides = dict(overrides)
        if environment == "benchmark":
            request_overrides = {"gpus-per-node": 4}
        legacy = resolve_effective_plan(
            snapshot,
            PlanInput(
                principal="alpaka",
                target="rosi",
                kind="private",
                queue="gpu-v100",
                walltime=walltime,
                overrides=request_overrides,
            ),
            mode="preview",
        )
        assert legacy.rendered.sbatch_argv == stub.sbatch_argv
        assert legacy.rendered.srun_argv == stub.srun_argv
        assert legacy.resources == stub.resources
        verify_rendered_plan(legacy, legacy.rendered)


def test_canonical_plan_accepts_supported_sbatch_option_and_verifies():
    raw = _canonical_example_a_raw()
    raw["targets"]["rosi"]["slurm"]["sbatch"]["constraint"] = "gpu"
    raw["targets"]["rosi"]["slurm"]["sbatch"]["threads-per-core"] = 1
    snapshot = parse_config(raw).policy_snapshot
    assert snapshot is not None
    plan = resolve_effective_plan(
        snapshot,
        PlanInput(principal="alpaka", target="rosi", kind="private", queue="gpu-v100"),
        mode="preview",
    )
    assert "--constraint=gpu" in plan.rendered.sbatch_argv
    assert "--threads-per-core=1" in plan.rendered.sbatch_argv
    verify_rendered_plan(plan, plan.rendered)


def test_canonical_preview_rejects_mem_per_gpu_with_mapped_memory_per_node():
    raw = _canonical_example_a_raw()
    cfg = parse_config(raw)
    target = cfg.targets["rosi"]
    bad_sbatch = replace(
        target.slurm.sbatch,
        options={**target.slurm.sbatch.options, "mem-per-gpu": "4G"},
    )
    bad_target = replace(
        target, slurm=replace(target.slurm, sbatch=bad_sbatch)
    )
    with pytest.raises(ConfigError, match="mem-per-gpu.*conflicts|conflicts.*memory-per-node"):
        compute_plan(bad_target)


def test_canonical_preview_and_verify_reject_unsupported_sbatch_option():
    raw = _canonical_example_a_raw()
    cfg = parse_config(raw)
    target = cfg.targets["rosi"]
    # Programmatic preview path (bypassing config load) must reject the same
    # option the provisioning helper would reject.
    bad_sbatch = replace(
        target.slurm.sbatch,
        options={**target.slurm.sbatch.options, "mail-type": "END"},
    )
    bad_target = replace(
        target, slurm=replace(target.slurm, sbatch=bad_sbatch)
    )
    with pytest.raises(ConfigError, match="mail-type.*not permitted|unsupported"):
        compute_plan(bad_target)

    snapshot = cfg.policy_snapshot
    assert snapshot is not None
    plan = resolve_effective_plan(
        snapshot,
        PlanInput(principal="alpaka", target="rosi", kind="private", queue="gpu-v100"),
        mode="preview",
    )
    bad_rendered = replace(
        plan.rendered,
        sbatch_argv=plan.rendered.sbatch_argv[:-1]
        + ("--requeue",)
        + plan.rendered.sbatch_argv[-1:],
    )
    with pytest.raises(PlanInvalid, match="requeue|unsupported|not permitted"):
        verify_rendered_plan(plan, bad_rendered)
