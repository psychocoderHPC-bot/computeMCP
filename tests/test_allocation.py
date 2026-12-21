# SPDX-FileCopyrightText: René Widera
#
# SPDX-License-Identifier: ISC
import json

import pytest

from compute_mcp.allocation import (
    MERGED_DEFAULT_KEYS,
    PROTOCOL_OPTIONS,
    compute_plan,
    manual_resource_family_keys,
    manual_resource_owners,
    merge_plan_defaults,
    parse_memory_mib,
    plan_summary,
    render_args,
    validate_conflicts,
    validate_environment_defaults,
    validate_managed_stages,
)
from compute_mcp.config import (
    MAX_POLICY_MEMORY_MIB,
    AllocationConfig,
    ConfigError,
    NodeConfig,
    SlurmConfig,
    SlurmStageConfig,
    TargetConfig,
    TransportConfig,
)


def make_target(
    name="hal",
    *,
    alloc=None,
    node=None,
    slurm=None,
    **overrides,
):
    kwargs = {
        "name": name,
        "user": "agent",
        "transport": TransportConfig(
            kind="direct", remote_host="127.0.0.1", remote_port=2222
        ),
        "host_key_sha256": "SHA256:abcdefghijklmnopqrstuvwxyz0123456789",
    }
    if alloc is not None:
        kwargs["allocation"] = alloc
    if node is not None:
        kwargs["node"] = node
    if slurm is not None:
        kwargs["slurm"] = slurm
    kwargs.update(overrides)
    return TargetConfig(**kwargs)


# Canonical Slurm node from the design doc (ROSI machine description).
ROSI_NODE = NodeConfig(cpus=24, gpus=4, memory="378000M")


# ---------------------------------------------------------------------------
# parse_memory_mib
# ---------------------------------------------------------------------------

def test_parse_memory_mib_matrix():
    assert parse_memory_mib("378000M") == 378000
    assert parse_memory_mib("100G") == 102400
    assert parse_memory_mib("200GiB") == 204800
    assert parse_memory_mib("1T") == 1048576
    assert parse_memory_mib("0.5G") == 512
    assert parse_memory_mib(378000) == 378000
    assert parse_memory_mib(1) == 1


def test_parse_memory_mib_rejects_garbage():
    for bad in ("garbage", "1PB", "", "1.2.3G", " G", "1 Jain"):
        with pytest.raises(ConfigError):
            parse_memory_mib(bad)


def test_parse_memory_mib_rejects_non_positive():
    for bad in (0, -1, "0M", "512K", "-5G"):
        with pytest.raises(ConfigError):
            parse_memory_mib(bad)


def test_parse_memory_mib_rejects_wrong_type():
    for bad in (True, 1.5, None, ["1G"]):
        with pytest.raises(ConfigError):
            parse_memory_mib(bad)


@pytest.mark.parametrize("value", ("1.1M", "0.3G", "1024.5K", "1.001G"))
def test_parse_memory_mib_rejects_non_integral_mib_without_rounding(value):
    with pytest.raises(ConfigError, match="without rounding"):
        parse_memory_mib(value)


def test_parse_memory_mib_exact_fractional_and_overflow():
    assert parse_memory_mib("1.5G") == 1536
    assert parse_memory_mib("0.25G") == 256
    assert parse_memory_mib("1024K") == 1
    for value in (
        MAX_POLICY_MEMORY_MIB + 1,
        f"{MAX_POLICY_MEMORY_MIB + 1}M",
        "9" * 5000 + "M",
    ):
        with pytest.raises(ConfigError):
            parse_memory_mib(value)


# ---------------------------------------------------------------------------
# compute_plan: modes and rounding
# ---------------------------------------------------------------------------

def test_gpu_proportional_default_is_one_gpu():
    target = make_target(node=ROSI_NODE)
    plan = compute_plan(target)
    # Integer per-GPU share first: 24//4 = 6 CPUs, 378000//4 = 94500 MiB;
    # one GPU gets 6 CPUs / 94500 MiB.
    assert plan.mode == "gpu-proportional"
    assert plan.nodes == 1
    assert plan.gpus_per_node == 1
    assert plan.cpus_per_node == 6
    assert plan.memory_per_node_mib == 94500
    assert plan.defaults_used is True
    assert plan.overrides == {}


def test_gpu_proportional_rosi_two_gpus_case():
    """Design-doc case: 2 GPUs of the 24 CPU / 378000 MiB ROSI node.

    Per-GPU share: 24//4 = 6 CPUs, 378000//4 = 94500 MiB.
    2 GPUs get 12 CPUs / 189000 MiB — the documented values.
    """
    target = make_target(node=ROSI_NODE)
    plan = compute_plan(target, {"gpus-per-node": 2})
    assert plan.gpus_per_node == 2
    assert plan.cpus_per_node == 12
    assert plan.memory_per_node_mib == 189000
    assert plan.defaults_used is True
    assert plan.overrides == {"gpus-per-node": 2}


def test_gpu_proportional_rejects_fractional_gpu_share():
    # The design doc requires integer *per-GPU* shares ("an integer per-GPU
    # CPU share is derived first"); 2 CPUs for 4 GPUs would give 0.5.
    target = make_target(node=NodeConfig(cpus=2, gpus=4, memory="64G"))
    with pytest.raises(ConfigError, match="at least one CPU per GPU"):
        compute_plan(target)


def test_gpu_proportional_over_capacity_gpus_rejected():
    # ROSI node has 4 GPUs; requesting 5 exceeds capacity.
    target = make_target(node=ROSI_NODE)
    with pytest.raises(ConfigError, match="exceed the node capacity"):
        compute_plan(target, {"gpus-per-node": 5})


def test_gpu_proportional_cpu_only_node_uses_full_capacity():
    target = make_target(node=NodeConfig(cpus=16))
    plan = compute_plan(target)
    # No usable per-GPU share: the full per-node CPU capacity.  The one-GPU
    # default still applies even though the node has no GPU capacity, while
    # an unset memory description stays None (rendered as no emit).
    assert plan.gpus_per_node == 1
    assert plan.cpus_per_node == 16
    assert plan.memory_per_node_mib is None


def test_full_uses_configured_capacities():
    target = make_target(node=ROSI_NODE, alloc=AllocationConfig(single_node="full"))
    plan = compute_plan(target)
    assert plan.mode == "full"
    assert plan.gpus_per_node == 4
    assert plan.cpus_per_node == 24
    assert plan.memory_per_node_mib == 378000
    assert plan.exclusive is False
    assert plan.defaults_used is True


def test_exclusive_sets_intent_only():
    target = make_target(
        node=ROSI_NODE, alloc=AllocationConfig(single_node="exclusive")
    )
    plan = compute_plan(target)
    assert plan.mode == "exclusive"
    assert plan.exclusive is True
    assert plan.gpus_per_node == 4
    assert plan.cpus_per_node == 24


def test_cpu_proportional_memory_scales_with_cpus():
    target = make_target(
        node=NodeConfig(cpus=32, memory="128G"),
        alloc=AllocationConfig(single_node="cpu-proportional"),
    )
    plan = compute_plan(target)
    assert plan.mode == "cpu-proportional"
    assert plan.cpus_per_node == 32
    assert plan.memory_per_node_mib == 131072

    plan = compute_plan(target, {"cpus-per-node": 8})
    assert plan.cpus_per_node == 8
    assert plan.memory_per_node_mib == 32768


def test_cpu_proportional_rejects_gpus_above_node_capacity():
    target = make_target(
        node=ROSI_NODE,
        alloc=AllocationConfig(single_node="cpu-proportional"),
    )
    with pytest.raises(ConfigError, match="exceed the node capacity"):
        compute_plan(target, {"gpus-per-node": 5})


def test_cpu_proportional_default_gpu_derivation_sets_defaults_used():
    target = make_target(
        node=ROSI_NODE,
        alloc=AllocationConfig(single_node="cpu-proportional"),
    )
    explicit = {"nodes": 1, "cpus-per-node": 8, "mem-per-node": "1G"}
    plan = compute_plan(target, explicit)
    assert plan.mode == "cpu-proportional"
    assert plan.gpus_per_node == 4
    assert plan.defaults_used is True

    plan = compute_plan(target, {**explicit, "gpus-per-node": 2})
    assert plan.gpus_per_node == 2
    assert plan.defaults_used is False


def test_cpu_proportional_uses_default_cpus_without_capacity():
    target = make_target(
        alloc=AllocationConfig(single_node="cpu-proportional", default_cpus=4)
    )
    plan = compute_plan(target)
    assert plan.cpus_per_node == 4
    # No memory description: nothing to scale; the plan exposes 0 rather than
    # "at least 1 MiB" (a CPU allocation keeps its memory field at its default).
    assert plan.memory_per_node_mib == 0
    assert plan.defaults_used is True


def test_unconfigured_max_nodes_has_no_legacy_single_node_ceiling():
    """Without allocation.max-nodes only the absolute ceiling applies."""
    target = make_target(node=ROSI_NODE)
    plan = compute_plan(target, {"nodes": 2})
    assert plan.nodes == 2
    assert plan.mode == "full"
    with pytest.raises(ConfigError, match="supported maximum of 100000"):
        compute_plan(target, {"nodes": 100001})


def test_multi_node_uses_full_by_default():
    target = make_target(
        node=ROSI_NODE, alloc=AllocationConfig(max_nodes=2)
    )
    plan = compute_plan(target, {"nodes": 2})
    assert plan.mode == "full"
    assert plan.nodes == 2
    assert plan.gpus_per_node == 4
    assert plan.cpus_per_node == 24
    assert plan.memory_per_node_mib == 378000


def test_multi_node_accepts_exclusive_configured_policy():
    target = make_target(
        node=ROSI_NODE,
        alloc=AllocationConfig(multi_node="exclusive", max_nodes=2),
    )
    plan = compute_plan(target, {"nodes": 2})
    assert plan.mode == "exclusive"
    assert plan.exclusive is True


def test_multi_node_only_full_and_exclusive():
    # T1 restricts the multi-node vocabulary to full/exclusive at load time.
    for bad in ("gpu-proportional", "cpu-proportional"):
        with pytest.raises(ConfigError, match="must be one of"):
            AllocationConfig(multi_node=bad)


def test_multi_node_rejects_partial_quantity_override():
    target = make_target(
        node=ROSI_NODE,
        alloc=AllocationConfig(multi_node="full", max_nodes=2),
    )
    for override in ({"gpus-per-node": 2}, {"cpus-per-node": 12}):
        with pytest.raises(ConfigError, match="conflicts with the multi-node"):
            compute_plan(target, {"nodes": 2, **override})


# ---------------------------------------------------------------------------
# Multi-node --set mode override
# ---------------------------------------------------------------------------

def test_multi_node_rejects_explicit_partial_mode():
    """An explicit --set mode conflicting with the multi-node contract is an
    error, not silently replaced: the partial modes are only for single node,
    and an operator must not get a proportional plan they did not ask for
    while requesting two nodes."""
    target = make_target(
        node=ROSI_NODE,
        alloc=AllocationConfig(multi_node="full", max_nodes=2),
    )
    for bad in ("gpu-proportional", "cpu-proportional"):
        with pytest.raises(
            ConfigError, match="requested multi-node mode .* not allowed"
        ):
            compute_plan(target, {"nodes": 2, "mode": bad})


def test_multi_node_honors_explicit_exclusive_mode():
    """An explicit compatible mode is honoured even when the target configures
    a different multi-node policy: exclusive intent (and hence the
    --exclusive flag) must reach the plan and the mappings."""
    target = make_target(
        node=ROSI_NODE,
        alloc=AllocationConfig(multi_node="full", max_nodes=2),
    )
    plan = compute_plan(target, {"nodes": 2, "mode": "exclusive"})
    assert plan.mode == "exclusive"
    assert plan.exclusive is True
    assert plan.nodes == 2
    # Full per-node capacities on each node (the multi-node contract).
    assert plan.gpus_per_node == 4
    assert plan.cpus_per_node == 24
    assert plan.memory_per_node_mib == 378000


def test_multi_node_honors_explicit_full_mode():
    target = make_target(
        node=ROSI_NODE,
        alloc=AllocationConfig(multi_node="exclusive", max_nodes=2),
    )
    plan = compute_plan(target, {"nodes": 2, "mode": "full"})
    assert plan.mode == "full"
    assert plan.exclusive is False
    assert plan.nodes == 2
    assert plan.gpus_per_node == 4
    assert plan.cpus_per_node == 24
    assert plan.memory_per_node_mib == 378000


def test_max_nodes_ceiling_enforced():
    with pytest.raises(ConfigError, match="must not exceed 100000"):
        AllocationConfig(max_nodes=100001)
    assert AllocationConfig(max_nodes=100000).max_nodes == 100000
    target = make_target(node=ROSI_NODE, alloc=AllocationConfig(max_nodes=2))
    compute_plan(target, {"nodes": 2})
    with pytest.raises(ConfigError, match="exceed max-nodes"):
        compute_plan(target, {"nodes": 3})
    # The absolute protocol ceiling still rejects one above the helper bound.
    unlimited = make_target(
        node=ROSI_NODE, alloc=AllocationConfig(max_nodes=100000)
    )
    compute_plan(unlimited, {"nodes": 2})
    with pytest.raises(ConfigError, match="supported maximum of 100000"):
        compute_plan(unlimited, {"nodes": 100001})


def test_capacity_ceiling_rejects_request_above_capacity():
    target = make_target(node=ROSI_NODE, alloc=AllocationConfig(single_node="full"))
    for override in (
        {"cpus-per-node": 25},
        {"gpus-per-node": 5},
        {"mem-per-node": "400000M"},
    ):
        with pytest.raises(ConfigError, match="exceed the node capacity"):
            compute_plan(target, override)


def test_gpu_proportional_rejects_explicit_memory_above_capacity():
    """gpu-proportional must apply the same node-capacity ceiling to an
    explicit ``--set mem-per-node`` that cpu-proportional/full/exclusive do;
    the same ceiling must NOT reject the computed per-GPU share."""
    target = make_target(node=ROSI_NODE)  # 378000 MiB capacity
    # 400000 MiB > 378000 MiB node capacity: the explicit request is refused,
    # naming the target, the requested MiB, and the node capacity.
    with pytest.raises(
        ConfigError,
        match=r"hal.*400000 MiB per node.*node capacity of 378000 MiB",
    ):
        compute_plan(target, {"mem-per-node": "400000M"})
    # At exactly the capacity the request is accepted (= full node memory).
    plan = compute_plan(target, {"mem-per-node": "378000M"})
    assert plan.memory_per_node_mib == 378000
    # A computed per-GPU share always stays at or below capacity and is never
    # rejected by the new check: 2 GPUs = 189000 MiB < 378000 MiB.
    plan = compute_plan(target, {"gpus-per-node": 2})
    assert plan.memory_per_node_mib == 189000


def test_ordering_manual_before_mapped_in_configuration_order():
    target = make_target(
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                options={"partition": "gpu", "ntasks-per-node": 1},
                mapping={"nodes": "nodes", "gpus-per-node": "gres"},
            ),
            srun=SlurmStageConfig(),
        ),
    )
    plan = compute_plan(target)
    sbatch, _ = render_args(target, plan)
    # Manual options keep configuration order; mapped options follow them.
    assert sbatch == (
        "--partition=gpu",
        "--ntasks-per-node=1",
        "--nodes=1",
        "--gres=gpu:1",
    )


def test_override_parsing_rejects_unknown_key_and_bad_values():
    target = make_target(node=ROSI_NODE)
    with pytest.raises(ConfigError, match="unknown --set key"):
        compute_plan(target, {"bogus": 1})
    with pytest.raises(ConfigError):
        compute_plan(target, {"nodes": 0})
    with pytest.raises(ConfigError):
        compute_plan(target, {"nodes": -2})
    with pytest.raises(ConfigError):
        compute_plan(target, {"cpus-per-node": True})
    with pytest.raises(ConfigError):
        compute_plan(target, {"mem-per-node": "12"})  # unitless string
    with pytest.raises(ConfigError, match="--set mode"):
        compute_plan(target, {"mode": "sometimes"})
    with pytest.raises(ConfigError, match="--set mode"):
        compute_plan(target, {"mode": 3})


def test_override_handled_before_mapping():
    """--set mem-per-node wins over the calculated value of a mapping."""
    target = make_target(
        node=ROSI_NODE,
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(options={}, mapping={"memory-per-node": "mem"}),
            srun=SlurmStageConfig(),
        ),
    )
    plan = compute_plan(target, {"mem-per-node": "1G"})
    assert plan.memory_per_node_mib == 1024
    sbatch, srun = render_args(target, plan)
    # Memory is explicitly mapped, so it keeps the configured mapping position;
    # the other fields fall back to their implicit sbatch defaults.
    assert sbatch == (
        "--mem=1024M",
        "--nodes=1",
        "--gpus-per-node=1",
        "--ntasks-per-node=1",
        "--cpus-per-task=6",
    )
    assert srun == ()


def test_mode_override_allowed_for_single_node():
    target = make_target(node=ROSI_NODE, alloc=AllocationConfig(single_node="gpu-proportional"))
    plan = compute_plan(target, {"mode": "full"})
    assert plan.mode == "full"
    assert plan.cpus_per_node == 24
    assert plan.gpus_per_node == 4


# ---------------------------------------------------------------------------
# validate_conflicts
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    ("calculated", "manual_key", "resource"),
    [
        ("nodes", "nodes", "n1"),
        ("nodes", "n", "nodes"),
        ("gpus-per-node", "gres", "gpu:1"),
        ("gpus-per-node", "gpus", "1"),
        ("gpus-per-node", "gpus-per-task", "1"),
        ("gpus-per-node", "gpus-per-node", "1"),
        ("cpus-per-node", "cpus-per-task", "6"),
        ("cpus-per-node", "cpus-per-node", "6"),
        ("cpus-per-node", "cpus-per-gpu", "6"),
        ("memory-per-node", "mem", "64G"),
        ("memory-per-node", "mem-per-cpu", "100M"),
        ("memory-per-node", "mem-per-gpu", "4G"),
        ("exclusive", "exclusive", True),
    ],
)
def test_conflicts_between_mapping_and_manual_options(calculated, manual_key, resource):
    target = make_target(
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                options={manual_key: resource}, mapping={calculated: "_"}
            ),
            srun=SlurmStageConfig(),
        )
    )
    with pytest.raises(ConfigError, match="conflicts with the enabled mapping"):
        validate_conflicts(target)


def test_preview_rejects_mapped_memory_per_node_with_manual_mem_per_gpu():
    target = make_target(
        node=ROSI_NODE,
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                options={"mem-per-gpu": "4G"},
                mapping={"memory-per-node": "mem"},
            ),
            srun=SlurmStageConfig(),
        ),
    )
    with pytest.raises(ConfigError, match="conflicts with the enabled mapping"):
        compute_plan(target)


@pytest.mark.parametrize("key", ("ntasks-per-node", "ntasks"))
def test_cpus_mapping_requires_one_task_per_node(key):
    target = make_target(
        alloc=AllocationConfig(max_nodes=1),
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                options={key: 2}, mapping={"cpus-per-node": "cpus-per-task"}
            ),
            srun=SlurmStageConfig(),
        ),
    )
    with pytest.raises(ConfigError, match="one task per node"):
        validate_conflicts(target)


def test_cpus_mapping_satisfied_by_ntasks_one():
    target = make_target(
        node=ROSI_NODE,
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                options={"ntasks": 1}, mapping={"cpus-per-node": "cpus-per-task"}
            ),
            srun=SlurmStageConfig(),
        )
    )
    validate_conflicts(target)
    plan = compute_plan(target)
    sbatch, _ = render_args(target, plan)
    assert sbatch == (
        "--ntasks=1",
        "--cpus-per-task=6",
        "--nodes=1",
        "--gpus-per-node=1",
        "--mem=94500M",
    )


@pytest.mark.parametrize(
    "options",
    [
        {"cpus-per-task": 6, "cpus-per-node": 6},
        {"cpus-per-task": 6, "cpus-per-gpu": 6},
        {"cpus-per-node": 6, "cpus-per-gpu": 6},
    ],
)
def test_conflicting_manual_cpu_spellings_rejected(options):
    target = make_target(
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(options=options),
            srun=SlurmStageConfig(),
        )
    )
    with pytest.raises(ConfigError, match="duplicate CPU option alias"):
        validate_conflicts(target)


@pytest.mark.parametrize("bad_nodes", ("\u00b2", "\u2460", "\u0663"))
def test_unicode_digit_manual_nodes_is_config_error(bad_nodes):
    target = make_target(
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                options={"nodes": bad_nodes},
                mapping={"cpus-per-node": "cpus-per-task"},
            ),
            srun=SlurmStageConfig(),
        )
    )
    with pytest.raises(ConfigError, match="positive ASCII integer"):
        validate_conflicts(target)


def test_long_ascii_digit_manual_nodes_is_config_error():
    target = make_target(
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                options={"nodes": "9" * 5000},
                mapping={"cpus-per-node": "cpus-per-task"},
            ),
            srun=SlurmStageConfig(),
        )
    )
    with pytest.raises(ConfigError, match="out of range"):
        validate_conflicts(target)


def test_stages_checked_independently():
    """A manual option in a different stage never conflicts."""
    target = make_target(
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(mapping={"gpus-per-node": "gres"}),
            srun=SlurmStageConfig(options={"gres": "gpu:1"}),
        )
    )
    validate_conflicts(target)


def test_no_slurm_block_never_conflicts():
    validate_conflicts(make_target())
    validate_conflicts(make_target(node=ROSI_NODE, alloc=AllocationConfig()))


def test_multi_node_full_rejects_memory_override():
    target = make_target(
        node=ROSI_NODE,
        alloc=AllocationConfig(multi_node="full", max_nodes=2),
    )
    with pytest.raises(ConfigError, match="conflicts with the multi-node"):
        compute_plan(target, {"nodes": 2, "mem-per-node": "100G"})


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("nodes", 2),
        ("n", 2),
        ("gres", "gpu:1"),
        ("gpus", 1),
        ("gpus-per-task", 1),
        ("gpus-per-node", 1),
        ("cpus-per-task", 6),
        ("cpus-per-node", 6),
        ("cpus-per-gpu", 6),
        ("mem", "1G"),
        ("mem-per-cpu", "1G"),
        ("mem-per-gpu", "1G"),
        ("exclusive", True),
    ],
)
def test_validate_managed_stages_rejects_manual_resource_owners(key, value):
    for stage in ("sbatch", "srun"):
        kwargs = {"sbatch": SlurmStageConfig(), "srun": SlurmStageConfig()}
        kwargs[stage] = SlurmStageConfig(options={key: value})
        target = make_target(node=ROSI_NODE, slurm=SlurmConfig(**kwargs))
        with pytest.raises(ConfigError, match="managed policy stage"):
            validate_managed_stages(target)


def test_mem_per_gpu_owns_memory_family_and_suppresses_default():
    assert manual_resource_owners({"mem-per-gpu": "8G"}) == {
        "memory-per-node": "mem-per-gpu"
    }
    assert manual_resource_family_keys({"mem": "1G", "mem-per-gpu": "8G"}) == (
        frozenset({"mem", "mem-per-cpu", "mem-per-gpu"})
    )
    target = make_target(
        node=ROSI_NODE,
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(options={"mem-per-gpu": "8G"}),
            srun=SlurmStageConfig(),
        ),
    )
    plan = compute_plan(target)
    sbatch, _ = render_args(target, plan)
    assert "--mem-per-gpu=8G" in sbatch
    assert not any(arg.startswith("--mem=") for arg in sbatch)


def test_validate_managed_stages_allows_mappings_and_placement_options():
    target = make_target(
        node=ROSI_NODE,
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                options={"ntasks-per-node": 1, "constraint": "gpu"},
                mapping={
                    "nodes": "nodes",
                    "gpus-per-node": "gres",
                    "cpus-per-node": "cpus-per-task",
                    "memory-per-node": "mem",
                },
            ),
            srun=SlurmStageConfig(
                options={"ntasks-per-node": 1, "cpu-bind": "none"},
                mapping={"nodes": "nodes", "cpus-per-node": "cpus-per-task"},
            ),
        ),
    )
    validate_managed_stages(target)


def test_render_rejects_unsupported_mapping_representation():
    target = make_target(
        node=ROSI_NODE,
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                mapping={"gpus-per-node": "unsupported"}
            ),
            srun=SlurmStageConfig(),
        ),
    )
    plan = compute_plan(target)
    with pytest.raises(ConfigError, match="unsupported mapping"):
        render_args(target, plan)


# ---------------------------------------------------------------------------
# render_args
# ---------------------------------------------------------------------------

def test_render_manual_options_strings_bools_and_arrays():
    target = make_target(
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                options={
                    "partition": "gpu",
                    "ntasks-per-node": 1,
                    "writable": True,
                    "read-only": False,
                    "exclude": ("cn1", "cn2"),
                }
            ),
            srun=SlurmStageConfig(options={"bind": "cores"}),
        )
    )
    plan = compute_plan(target)
    sbatch, srun = render_args(target, plan)
    assert sbatch == (
        "--partition=gpu",
        "--ntasks-per-node=1",
        "--writable",
        "--exclude=cn1",
        "--exclude=cn2",
        "--nodes=1",
        "--gpus-per-node=1",
    )
    assert srun == ("--bind=cores",)


def test_render_account_leads_stage_args_before_manual_options():
    target = make_target(
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                account="proj",
                options={"partition": "gpu", "ntasks-per-node": 1},
                mapping={"nodes": "nodes"},
            ),
            srun=SlurmStageConfig(),
        ),
    )
    plan = compute_plan(target)
    sbatch, srun = render_args(target, plan)
    # The account leads the stage's arguments regardless of manual order.
    assert sbatch == (
        "--account=proj",
        "--partition=gpu",
        "--ntasks-per-node=1",
        "--nodes=1",
        "--gpus-per-node=1",
    )
    assert srun == ()


def test_render_account_empty_or_none_emits_nothing():
    for value in (None, ""):
        target = make_target(
            slurm=SlurmConfig(
                sbatch=SlurmStageConfig(account=value, options={"partition": "gpu"}),
                srun=SlurmStageConfig(),
            ),
        )
        plan = compute_plan(target)
        sbatch, _ = render_args(target, plan)
        assert sbatch == (
            "--partition=gpu",
            "--nodes=1",
            "--gpus-per-node=1",
        )


def test_render_account_not_copied_to_other_stage():
    target = make_target(
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(account="proj", options={"partition": "gpu"}),
            srun=SlurmStageConfig(options={"ntasks-per-node": 1}),
        ),
    )
    plan = compute_plan(target)
    sbatch, srun = render_args(target, plan)
    assert "--account=proj" in sbatch
    assert all("account" not in arg for arg in srun)


def test_render_multiple_stages_independently():
    target = make_target(
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                mapping={
                    "nodes": "nodes",
                    "gpus-per-node": "gres",
                    "memory-per-node": "mem",
                }
            ),
            srun=SlurmStageConfig(
                mapping={"gpus-per-node": "gpus-per-node"}
            ),
        ),
    )
    # No node description: no calculated memory, so that mapping emits nothing
    # while the GPU mapping still resolves (one GPU by default).
    plan = compute_plan(target)
    sbatch, srun = render_args(target, plan)
    assert sbatch == ("--nodes=1", "--gres=gpu:1")
    assert srun == ("--gpus-per-node=1",)
    assert target.slurm is not None  # sanity


def test_render_gpus_per_node_representation():
    for rep, expected in (
        ("gres", "--gres=gpu:2"),
        ("gpus-per-node", "--gpus-per-node=2"),
    ):
        target = make_target(
            slurm=SlurmConfig(
                sbatch=SlurmStageConfig(mapping={"gpus-per-node": rep}),
                srun=SlurmStageConfig(),
            )
        )
        plan = compute_plan(target, {"gpus-per-node": 2})
        sbatch, _ = render_args(target, plan)
        assert expected in sbatch, (rep, sbatch)


def test_render_exclusive_only_when_plan_exclusive():
    target = make_target(
        alloc=AllocationConfig(single_node="exclusive"),
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                mapping={"nodes": "nodes", "exclusive": "exclusive"}
            ),
            srun=SlurmStageConfig(),
        ),
    )
    plan = compute_plan(target)
    sbatch, _ = render_args(target, plan)
    assert "--exclusive" in sbatch

    # A non-exclusive plan never implies the flag.
    target2 = make_target(
        alloc=AllocationConfig(single_node="full"),
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                mapping={"nodes": "nodes", "exclusive": "exclusive"}
            ),
            srun=SlurmStageConfig(),
        ),
    )
    plan2 = compute_plan(target2)
    assert plan2.exclusive is False
    sbatch2, _ = render_args(target2, plan2)
    assert "--exclusive" not in sbatch2


def test_render_rejects_protocol_options():
    for key in PROTOCOL_OPTIONS:
        target = make_target(
            slurm=SlurmConfig(
                sbatch=SlurmStageConfig(options={key: "x"}),
                srun=SlurmStageConfig(),
            )
        )
        plan = compute_plan(target)
        with pytest.raises(ConfigError, match="protocol option"):
            render_args(target, plan)


def test_render_rejects_value_injections():
    target = make_target(
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(options={"a": "x\ny", "b": "z\rw", "c": "q\x00r"}),
            srun=SlurmStageConfig(),
        )
    )
    plan = compute_plan(target)
    with pytest.raises(ConfigError, match="must not contain"):
        render_args(target, plan)


@pytest.mark.parametrize("bad", ("x\ty", "x\x7fy"))
def test_render_rejects_control_chars_and_del_in_option_values(bad):
    target = make_target(
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(options={"comment": bad}),
            srun=SlurmStageConfig(),
        )
    )
    plan = compute_plan(target)
    with pytest.raises(ConfigError, match="control characters"):
        render_args(target, plan)


def test_render_rejects_invalid_option_names():
    for key in ("bad\nkey", " lead", "trail ", "--injected", "-x", chr(39) + "q" + chr(39)):
        target = make_target(
            slurm=SlurmConfig(
                sbatch=SlurmStageConfig(options={key: "v"}),
                srun=SlurmStageConfig(),
            )
        )
        plan = compute_plan(target)
        with pytest.raises(ConfigError):
            render_args(target, plan)


def test_render_manual_over_strings_and_ints_only():
    target = make_target(
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                options={"bad": 1.5, "badarray": ["ok", 2.5]}
            ),
            srun=SlurmStageConfig(),
        )
    )
    plan = compute_plan(target)
    with pytest.raises(ConfigError):
        render_args(target, plan)


@pytest.mark.parametrize(
    "options",
    [
        {"constraint": 1.5},
        {"bad": None},
        {"bad": {"nested": 1}},
        {"bad": ["ok", 2.5]},
        {"bad": ["ok", True]},
    ],
)
def test_render_manual_rejects_invalid_scalar_and_array_values(options):
    target = make_target(
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(options=options),
            srun=SlurmStageConfig(),
        )
    )
    plan = compute_plan(target)
    with pytest.raises(
        ConfigError,
        match="must be a string, an integer or an array|must contain only strings or integers",
    ):
        render_args(target, plan)


def test_render_no_slurm_block_yields_empty_tuples():
    plan = compute_plan(make_target())
    assert render_args(make_target(), plan) == ((), ())


def test_render_duplicate_setting_is_a_bug_not_deduped():
    """A mapping and its manual option of the same family must not both emit."""
    target = make_target(
        node=None,
        slurm=SlurmConfig(
            # nodes is always available, so the mapping and option conflict.
            sbatch=SlurmStageConfig(options={"nodes": 1}),
            srun=SlurmStageConfig(),
        ),
    )
    plan = compute_plan(target)
    sbatch, srun = render_args(target, plan)
    # No mapping configured here, so no duplicate: a single manual nodes emit
    # suppresses the implicit default, while the other defaults still apply.
    assert sbatch == ("--nodes=1", "--gpus-per-node=1")
    assert srun == ()


# ---------------------------------------------------------------------------
# Implicit sbatch defaults (design §8)
# ---------------------------------------------------------------------------

def make_slurm_target(
    *,
    node=ROSI_NODE,
    alloc=None,
    sbatch_options=None,
    sbatch_mapping=None,
    srun_options=None,
    srun_mapping=None,
):
    return make_target(
        node=node,
        alloc=alloc,
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                options=sbatch_options or {}, mapping=sbatch_mapping or {}
            ),
            srun=SlurmStageConfig(
                options=srun_options or {}, mapping=srun_mapping or {}
            ),
        ),
    )


def test_default_sbatch_emits_all_fields_without_mapping_table():
    target = make_slurm_target()
    plan = compute_plan(target)
    sbatch, srun = render_args(target, plan)
    assert sbatch == (
        "--nodes=1",
        "--gpus-per-node=1",
        "--ntasks-per-node=1",
        "--cpus-per-task=6",
        "--mem=94500M",
    )
    # srun never inherits the sbatch allocation defaults.
    assert srun == ()


def test_default_nodes_emission():
    target = make_slurm_target(node=None)
    plan = compute_plan(target)
    sbatch, _ = render_args(target, plan)
    assert "--nodes=1" in sbatch


def test_zero_gpu_override_requires_known_cpu_only_node():
    with pytest.raises(ConfigError, match="CPU-only"):
        compute_plan(make_target(node=None), {"gpus-per-node": 0})
    with pytest.raises(ConfigError, match="CPU-only"):
        compute_plan(make_slurm_target(), {"gpus-per-node": 0})
    cpu_node = NodeConfig(cpus=16, memory="64000M")
    plan = compute_plan(
        make_target(
            node=cpu_node,
            alloc=AllocationConfig(single_node="cpu-proportional"),
        ),
        {"gpus-per-node": 0},
    )
    assert plan.gpus_per_node == 0
    assert plan.cpus_per_node == 16


def test_default_gpus_emission():
    target = make_slurm_target()
    plan = compute_plan(target)
    sbatch, _ = render_args(target, plan)
    assert "--gpus-per-node=1" in sbatch


def test_default_cpus_and_task_layout_emission():
    target = make_slurm_target()
    plan = compute_plan(target)
    sbatch, _ = render_args(target, plan)
    assert "--cpus-per-task=6" in sbatch
    # Unspecified layout is pinned to one task per node before the CPU request.
    assert sbatch.index("--ntasks-per-node=1") < sbatch.index("--cpus-per-task=6")


def test_default_memory_emission():
    target = make_slurm_target()
    plan = compute_plan(target)
    sbatch, _ = render_args(target, plan)
    assert "--mem=94500M" in sbatch


def test_default_exclusive_emission():
    target = make_slurm_target(alloc=AllocationConfig(single_node="exclusive"))
    plan = compute_plan(target)
    assert plan.exclusive is True
    sbatch, _ = render_args(target, plan)
    assert "--exclusive" in sbatch


def test_manual_ntasks_one_prevents_extra_task_pin():
    target = make_slurm_target(sbatch_options={"ntasks-per-node": 1})
    plan = compute_plan(target)
    sbatch, _ = render_args(target, plan)
    assert sbatch.count("--ntasks-per-node=1") == 1
    assert "--cpus-per-task=6" in sbatch


def test_default_cpu_layout_rejects_multi_task_size():
    target = make_slurm_target(sbatch_options={"ntasks-per-node": 2})
    plan = compute_plan(target)
    with pytest.raises(ConfigError, match="multi-task layout"):
        render_args(target, plan)


def test_explicit_gres_mapping_overrides_only_gpu_field():
    target = make_slurm_target(sbatch_mapping={"gpus-per-node": "gres"})
    plan = compute_plan(target, {"gpus-per-node": 2})
    sbatch, _ = render_args(target, plan)
    assert "--gres=gpu:2" in sbatch
    assert not any(arg.startswith("--gpus-per-node") for arg in sbatch)
    # Every other field keeps its implicit default (2 GPUs => 12 CPUs/189000M).
    assert "--nodes=1" in sbatch
    assert "--cpus-per-task=12" in sbatch
    assert "--mem=189000M" in sbatch


def test_manual_memory_suppresses_default_and_is_reported():
    target = make_slurm_target(sbatch_options={"mem": "100G"})
    plan = compute_plan(target)
    sbatch, _ = render_args(target, plan)
    assert "--mem=100G" in sbatch
    assert "--mem=94500M" not in sbatch
    summary = plan_summary(target, plan)
    assert summary["suppressed"]["sbatch"] == {"memory-per-node": "mem"}
    assert "memory-per-node" not in summary["defaulted"]["sbatch"]
    assert "memory-per-node" not in summary["emitted"]["sbatch"]
    assert "memory-per-node" not in summary["not_emitted"]


def test_manual_nodes_suppresses_default_and_is_reported():
    target = make_slurm_target(sbatch_options={"n": 2})
    plan = compute_plan(target)
    sbatch, _ = render_args(target, plan)
    assert "--n=2" in sbatch
    assert "--nodes=1" not in sbatch
    summary = plan_summary(target, plan)
    assert summary["suppressed"]["sbatch"] == {"nodes": "n"}


@pytest.mark.parametrize(
    ("manual_key", "value"),
    [
        ("gres", "gpu:1"),
        ("gpus", 1),
        ("gpus-per-task", 1),
        ("gpus-per-node", 1),
    ],
)
def test_manual_gpu_option_suppresses_default(manual_key, value):
    target = make_slurm_target(sbatch_options={manual_key: value})
    plan = compute_plan(target)
    sbatch, _ = render_args(target, plan)
    summary = plan_summary(target, plan)
    assert summary["suppressed"]["sbatch"] == {"gpus-per-node": manual_key}
    assert sbatch.count("--gpus-per-node=1") <= 1
    if manual_key != "gpus-per-node":
        assert not any(arg.startswith("--gpus-per-node") for arg in sbatch)


def test_manual_cpus_suppresses_default_and_is_reported():
    target = make_slurm_target(sbatch_options={"cpus-per-task": 3})
    plan = compute_plan(target)
    sbatch, _ = render_args(target, plan)
    assert "--cpus-per-task=3" in sbatch
    assert "--cpus-per-task=6" not in sbatch
    summary = plan_summary(target, plan)
    assert summary["suppressed"]["sbatch"] == {"cpus-per-node": "cpus-per-task"}


def test_manual_exclusive_false_suppresses_default():
    target = make_slurm_target(
        alloc=AllocationConfig(single_node="exclusive"),
        sbatch_options={"exclusive": False},
    )
    plan = compute_plan(target)
    assert plan.exclusive is True
    sbatch, _ = render_args(target, plan)
    assert "--exclusive" not in sbatch
    summary = plan_summary(target, plan)
    assert summary["suppressed"]["sbatch"] == {"exclusive": "exclusive"}


def test_reject_set_swallowed_by_manual_owner():
    target = make_slurm_target(sbatch_options={"mem": "100G"})
    with pytest.raises(ConfigError, match="would be ignored"):
        compute_plan(target, {"mem-per-node": "1G"})
    target = make_slurm_target(sbatch_options={"gres": "gpu:1"})
    with pytest.raises(ConfigError, match="would be ignored"):
        compute_plan(target, {"gpus-per-node": 2})


def test_srun_independent_of_sbatch_defaults():
    target = make_slurm_target(srun_options={"ntasks-per-node": 1})
    plan = compute_plan(target)
    sbatch, srun = render_args(target, plan)
    assert sbatch == (
        "--nodes=1",
        "--gpus-per-node=1",
        "--ntasks-per-node=1",
        "--cpus-per-task=6",
        "--mem=94500M",
    )
    assert srun == ("--ntasks-per-node=1",)


def test_srun_mapping_does_not_mutate_sbatch():
    target = make_slurm_target(srun_mapping={"gpus-per-node": "gres"})
    plan = compute_plan(target)
    sbatch, srun = render_args(target, plan)
    assert "--gpus-per-node=1" in sbatch
    assert "--gres=gpu:1" in srun
    assert render_args(target, plan) == (sbatch, srun)


def test_preview_and_execution_argv_parity_matrix():
    cases = [
        (make_slurm_target(), None),
        (
            make_slurm_target(sbatch_mapping={"gpus-per-node": "gres"}),
            {"gpus-per-node": 2},
        ),
        (
            make_slurm_target(alloc=AllocationConfig(single_node="exclusive")),
            None,
        ),
        (make_slurm_target(sbatch_options={"mem": "100G"}), None),
        (
            make_slurm_target(
                node=NodeConfig(cpus=32, memory="128G"),
                alloc=AllocationConfig(single_node="cpu-proportional"),
            ),
            {"cpus-per-node": 8},
        ),
    ]
    for target, overrides in cases:
        plan = compute_plan(target, overrides)
        preview = plan_summary(target, plan)["args"]
        executed_sbatch, executed_srun = render_args(target, plan)
        assert preview["sbatch"] == list(executed_sbatch)
        assert preview["srun"] == list(executed_srun)
        # Determinism: a second render is byte-for-byte identical.
        assert render_args(target, plan) == (executed_sbatch, executed_srun)


def test_render_does_not_mutate_stage_inputs():
    target = make_slurm_target(
        sbatch_options={"ntasks-per-node": 1, "mem": "100G"},
        srun_mapping={"gpus-per-node": "gres"},
    )
    sbatch_options = dict(target.slurm.sbatch.options)
    srun_mapping = dict(target.slurm.srun.mapping)
    plan = compute_plan(target)
    render_args(target, plan)
    plan_summary(target, plan)
    assert target.slurm.sbatch.options == sbatch_options
    assert target.slurm.srun.mapping == srun_mapping


# ---------------------------------------------------------------------------
# plan_summary
# ---------------------------------------------------------------------------

def test_plan_summary_is_json_serializable_and_complete():
    target = make_target(
        node=ROSI_NODE,
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                options={"ntasks-per-node": 1},
                mapping={"nodes": "nodes", "gpus-per-node": "gres"},
            ),
            srun=SlurmStageConfig(
                options={"ntasks": 1}, mapping={"cpus-per-node": "cpus-per-task"}
            ),
        ),
    )
    plan = compute_plan(target)
    summary = plan_summary(target, plan)
    text = json.dumps(summary)
    assert summary["target"] == "hal"
    assert summary["plan"]["nodes"] == 1
    assert summary["plan"]["cpus_per_node"] == 6
    assert summary["plan"]["gpus_per_node"] == 1
    assert summary["plan"]["memory_per_node_mib"] == 94500
    assert summary["plan"]["exclusive"] is False
    assert summary["plan"]["mode"] == "gpu-proportional"
    assert summary["args"]["sbatch"] == [
        "--ntasks-per-node=1",
        "--nodes=1",
        "--gres=gpu:1",
        "--cpus-per-task=6",
        "--mem=94500M",
    ]
    assert summary["args"]["srun"] == ["--ntasks=1", "--cpus-per-task=6"]
    assert summary["mapped"]["sbatch"] == ["nodes", "gpus-per-node"]
    assert summary["defaulted"]["sbatch"] == ["cpus-per-node", "memory-per-node"]
    assert summary["emitted"]["sbatch"] == [
        "nodes",
        "gpus-per-node",
        "cpus-per-node",
        "memory-per-node",
    ]
    # Every calculated field is now either mapped or defaulted in sbatch.
    assert summary["not_emitted"] == []
    assert summary["suppressed"] == {"sbatch": {}, "srun": {}}
    assert json.loads(text)["plan"]["gpus_per_node"] == 1


def test_plan_summary_surfaces_account_per_stage():
    target = make_target(
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(account="proj"),
            srun=SlurmStageConfig(),
        ),
    )
    plan = compute_plan(target)
    summary = plan_summary(target, plan)
    assert summary["account"] == {"sbatch": "proj", "srun": None}
    assert json.loads(json.dumps(summary))["account"]["sbatch"] == "proj"


# ---------------------------------------------------------------------------
# C04: typed defaults merge, origins, explicit clearing and legacy parity
# ---------------------------------------------------------------------------

def test_c04_merge_plan_defaults_precedence_and_origins():
    merged = merge_plan_defaults(
        queue_defaults={
            "gpus-per-node": 1,
            "cpus-per-node": 12,
            "mem-per-node": "100G",
        },
        environment_defaults={
            "nodes": 1,
            "gpus-per-node": 2,
            "mem-per-node": "150G",
        },
        explicit_overrides={"gpus-per-node": 3},
    )
    assert MERGED_DEFAULT_KEYS == (
        "nodes",
        "gpus-per-node",
        "cpus-per-node",
        "mem-per-node",
    )
    # Later layers replace earlier scalars; memory normalizes to whole MiB.
    assert dict(merged.overrides) == {
        "nodes": 1,
        "gpus-per-node": 3,
        "cpus-per-node": 12,
        "mem-per-node": 150 * 1024,
    }
    assert dict(merged.origins) == {
        "nodes": "environment",
        "gpus-per-node": "request",
        "cpus-per-node": "queue",
        "mem-per-node": "environment",
    }
    assert merged.cleared == ()


def test_c04_merge_plan_defaults_skips_none_and_omits_absent_nodes():
    merged = merge_plan_defaults(
        queue_defaults={"nodes": None, "cpus-per-node": None},
        environment_defaults={"nodes": None},
        explicit_overrides=None,
    )
    assert merged.overrides == {}
    assert merged.origins == {}
    assert merged.cleared == ()
    # Legacy compute_plan still resolves its normal defaults when nothing is set.
    target = make_target(node=ROSI_NODE)
    plan = compute_plan(target, dict(merged.overrides))
    assert (plan.nodes, plan.gpus_per_node, plan.cpus_per_node) == (1, 1, 6)
    assert plan.memory_per_node_mib == 94500


def test_c04_merge_plan_defaults_normalizes_and_validates_typed_values():
    merged = merge_plan_defaults(
        environment_defaults={
            "nodes": 1,
            "gpus-per-node": 1,
            "cpus-per-node": 4,
            "mem-per-node": "2G",
        }
    )
    assert merged.overrides["mem-per-node"] == 2048
    assert merged.origins["mem-per-node"] == "environment"

    for kwargs in (
        {"queue_defaults": {"bogus": 1}},
        {"environment_defaults": {"partition": "gpu"}},
        {"explicit_overrides": {"wrap": "true"}},
        {"queue_defaults": {"nodes": True}},
        {"environment_defaults": {"nodes": 0}},
        {"environment_defaults": {"gpus-per-node": -1}},
        {"environment_defaults": {"mem-per-node": "garbage"}},
        {"environment_defaults": {"mem-per-node": "0M"}},
        {"environment_defaults": {"mem-per-node": 1.5}},
        {"explicit_overrides": {"mode": "sometimes"}},
        {"explicit_overrides": {"nodes": None}},
        {"queue_defaults": ["nodes"]},
    ):
        with pytest.raises(ConfigError):
            merge_plan_defaults(**kwargs)


def test_c04_merge_plan_defaults_max_nodes_and_multi_mode_validation():
    with pytest.raises(ConfigError, match="exceed max-nodes"):
        merge_plan_defaults(
            environment_defaults={"nodes": 2},
            max_nodes=1,
        )
    with pytest.raises(ConfigError):
        merge_plan_defaults(queue_defaults={"nodes": 2}, max_nodes=0)
    with pytest.raises(ConfigError, match="multi-node mode"):
        merge_plan_defaults(
            environment_defaults={"nodes": 2},
            queue_mode="gpu-proportional",
        )
    with pytest.raises(ConfigError, match="multi-node mode"):
        merge_plan_defaults(
            explicit_overrides={"nodes": 2, "mode": "cpu-proportional"},
        )
    # queue_mode is a multi-node policy only; it is ignored for one node.
    single = merge_plan_defaults(
        environment_defaults={"nodes": 1},
        queue_mode="gpu-proportional",
    )
    assert single.overrides == {"nodes": 1}


def test_c04_merge_plan_defaults_clears_inherited_partials_for_multi_full():
    merged = merge_plan_defaults(
        queue_defaults={
            "gpus-per-node": 1,
            "cpus-per-node": 12,
            "mem-per-node": "75000M",
        },
        environment_defaults={"nodes": 1, "gpus-per-node": 1},
        explicit_overrides={"nodes": 2},
        queue_mode="full",
        max_nodes=2,
    )
    assert dict(merged.overrides) == {"nodes": 2}
    assert dict(merged.origins) == {"nodes": "request"}
    assert merged.cleared == (
        "gpus-per-node",
        "cpus-per-node",
        "mem-per-node",
    )
    target = make_target(
        node=ROSI_NODE,
        alloc=AllocationConfig(multi_node="full", max_nodes=2),
    )
    plan = compute_plan(target, dict(merged.overrides))
    assert plan.mode == "full"
    assert (plan.nodes, plan.gpus_per_node, plan.cpus_per_node) == (2, 4, 24)
    assert plan.memory_per_node_mib == 378000
    assert plan.gpus_per_node * plan.nodes == 8
    assert plan.memory_per_node_mib * plan.nodes == 756000


def test_c04_merge_plan_defaults_clears_for_exclusive_and_explicit_mode():
    base = {
        "queue_defaults": {"cpus-per-node": 12},
        "environment_defaults": {"nodes": 1, "gpus-per-node": 1},
        "explicit_overrides": {"nodes": 2},
    }
    exclusive = merge_plan_defaults(
        **base, queue_mode="exclusive", max_nodes=2
    )
    assert dict(exclusive.overrides) == {"nodes": 2}
    assert exclusive.cleared == ("gpus-per-node", "cpus-per-node")
    target = make_target(
        node=ROSI_NODE,
        alloc=AllocationConfig(multi_node="exclusive", max_nodes=2),
    )
    plan = compute_plan(target, dict(exclusive.overrides))
    assert plan.mode == "exclusive"
    assert plan.exclusive is True

    explicit = merge_plan_defaults(
        queue_defaults={"cpus-per-node": 12},
        environment_defaults={"nodes": 1, "gpus-per-node": 1},
        explicit_overrides={"nodes": 2, "mode": "exclusive"},
        queue_mode="full",
        max_nodes=2,
    )
    assert dict(explicit.overrides) == {"nodes": 2, "mode": "exclusive"}
    assert explicit.cleared == ("gpus-per-node", "cpus-per-node")


def test_c04_merge_plan_defaults_keeps_explicit_partial_overrides_for_rejection():
    target = make_target(
        node=ROSI_NODE,
        alloc=AllocationConfig(multi_node="full", max_nodes=2),
    )
    for explicit, cleared in (
        ({"nodes": 2, "gpus-per-node": 2}, ("cpus-per-node",)),
        ({"nodes": 2, "cpus-per-node": 6}, ("gpus-per-node",)),
        (
            {"nodes": 2, "mem-per-node": "100G"},
            ("gpus-per-node", "cpus-per-node"),
        ),
    ):
        merged = merge_plan_defaults(
            queue_defaults={"gpus-per-node": 1, "cpus-per-node": 12},
            environment_defaults={"nodes": 1, "gpus-per-node": 1},
            explicit_overrides=explicit,
            queue_mode="full",
            max_nodes=2,
        )
        assert merged.cleared == cleared
        for key in explicit:
            if key != "nodes":
                assert merged.origins[key] == "request"
                assert key in merged.overrides
        with pytest.raises(ConfigError, match="conflicts with the multi-node"):
            compute_plan(target, dict(merged.overrides))


def test_c04_merge_plan_defaults_single_node_keeps_defaults_and_explicit_cpu():
    merged = merge_plan_defaults(
        queue_defaults={"cpus-per-node": 10},
        environment_defaults={"nodes": 1, "gpus-per-node": 1},
        explicit_overrides={"gpus-per-node": 2},
        queue_mode="full",
    )
    assert merged.cleared == ()
    assert dict(merged.overrides) == {
        "nodes": 1,
        "gpus-per-node": 2,
        "cpus-per-node": 10,
    }
    target = make_target(
        node=ROSI_NODE,
        alloc=AllocationConfig(single_node="gpu-proportional"),
    )
    plan = compute_plan(target, dict(merged.overrides))
    # Explicitly configured CPU stays explicit; memory stays proportional.
    assert plan.cpus_per_node == 10
    assert plan.memory_per_node_mib == 189000


def test_c04_merge_plan_defaults_env_nodes_multi_clears_queue_partials():
    merged = merge_plan_defaults(
        queue_defaults={"gpus-per-node": 1, "cpus-per-node": 12},
        environment_defaults={"nodes": 2},
        queue_mode="full",
        max_nodes=2,
    )
    assert dict(merged.overrides) == {"nodes": 2}
    assert dict(merged.origins) == {"nodes": "environment"}
    assert merged.cleared == ("gpus-per-node", "cpus-per-node")


def test_c04_validate_environment_defaults_accepts_and_rejects_matrix():
    for queue_defaults, environment_defaults in (
        (None, None),
        ({"gpus-per-node": 1, "cpus-per-node": 12}, {"nodes": 1, "gpus-per-node": 2}),
        ({}, {"nodes": 2}),
        ({"nodes": 2}, {}),
        ({"gpus-per-node": None}, {"mem-per-node": None}),
    ):
        validate_environment_defaults(
            queue_defaults=queue_defaults,
            environment_defaults=environment_defaults,
        )

    for queue_defaults, environment_defaults in (
        ({}, {"nodes": 2, "gpus-per-node": 1}),
        ({}, {"nodes": 2, "cpus-per-node": 4}),
        ({}, {"nodes": 2, "mem-per-node": "1G"}),
        ({"nodes": 2, "gpus-per-node": 1}, {}),
        ({"nodes": 2, "mem-per-node": "1G"}, {}),
    ):
        with pytest.raises(ConfigError, match="partial per-node"):
            validate_environment_defaults(
                queue_defaults=queue_defaults,
                environment_defaults=environment_defaults,
            )

    # The merge helper rejects the same inconsistent layer defaults.
    with pytest.raises(ConfigError, match="partial per-node"):
        merge_plan_defaults(
            environment_defaults={"nodes": 2, "gpus-per-node": 1}
        )
    for bad in (
        {"gpus-per-node": 0},
        {"nodes": True},
        {"mem-per-node": "nonsense"},
        {"partition": "gpu"},
    ):
        with pytest.raises(ConfigError):
            validate_environment_defaults(
                queue_defaults={}, environment_defaults=bad
            )


def test_c04_merge_plan_defaults_walltime_origin_validation_only():
    merged = merge_plan_defaults(
        queue_defaults={"cpus-per-node": 12, "walltime": "01:00:00"},
        environment_defaults={"nodes": 1, "walltime": "02:00:00"},
    )
    # Walltime is resolved by the policy layer; merge only validates/tracks it.
    assert dict(merged.overrides) == {"nodes": 1, "cpus-per-node": 12}
    assert dict(merged.origins) == {
        "nodes": "environment",
        "cpus-per-node": "queue",
        "walltime": "environment",
    }
    with pytest.raises(ConfigError, match="unknown --set key"):
        merge_plan_defaults(
            explicit_overrides={"walltime": "00:30:00"}
        )
    for bad in ("UNLIMITED", "00:00:30", 0, True, -5):
        with pytest.raises(ConfigError):
            merge_plan_defaults(
                environment_defaults={"walltime": bad}
            )


def test_c04_legacy_compute_plan_and_render_unchanged_by_merge_helpers():
    target = make_target(
        node=ROSI_NODE,
        alloc=AllocationConfig(
            default_gpus=3,
            default_cpus=9,
            single_node="gpu-proportional",
            multi_node="full",
            max_nodes=2,
        ),
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(options={"ntasks-per-node": 1}),
            srun=SlurmStageConfig(),
        ),
    )
    # Legacy compute_plan still ignores default_gpus and computes the same plan
    # and argv byte-for-byte; the merge helpers are strictly opt-in.
    plan = compute_plan(target)
    assert (plan.nodes, plan.gpus_per_node, plan.cpus_per_node) == (1, 1, 6)
    assert plan.memory_per_node_mib == 94500
    assert render_args(target, plan) == (
        (
            "--ntasks-per-node=1",
            "--nodes=1",
            "--gpus-per-node=1",
            "--cpus-per-task=6",
            "--mem=94500M",
        ),
        (),
    )
    multi = compute_plan(target, {"nodes": 2})
    assert (multi.nodes, multi.gpus_per_node, multi.cpus_per_node) == (2, 4, 24)
    assert multi.memory_per_node_mib == 378000


def _multi_node_ntasks_target(*, options, mapping=None):
    return make_target(
        node=ROSI_NODE,
        alloc=AllocationConfig(
            single_node="gpu-proportional",
            multi_node="full",
            max_nodes=2,
        ),
        slurm=SlurmConfig(
            sbatch=SlurmStageConfig(
                options=dict(options), mapping=dict(mapping or {})
            ),
            srun=SlurmStageConfig(),
        ),
    )


def test_multinode_total_ntasks_is_divided_by_nodes_for_task_layout():
    target = _multi_node_ntasks_target(
        options={"ntasks": 2},
        mapping={"nodes": "nodes", "cpus-per-node": "cpus-per-task"},
    )
    validate_conflicts(target, nodes=2)
    plan = compute_plan(target, {"nodes": 2})
    sbatch, srun = render_args(target, plan)
    assert sbatch == (
        "--ntasks=2",
        "--nodes=2",
        "--cpus-per-task=24",
        "--gpus-per-node=4",
        "--mem=378000M",
    )
    assert srun == ()
    assert plan_summary(target, plan)["args"]["sbatch"] == list(sbatch)


def test_multinode_total_ntasks_matches_default_cpu_layout():
    target = _multi_node_ntasks_target(options={"ntasks": 2})
    plan = compute_plan(target, {"nodes": 2})
    sbatch, _ = render_args(target, plan)
    assert sbatch == (
        "--ntasks=2",
        "--nodes=2",
        "--gpus-per-node=4",
        "--cpus-per-task=24",
        "--mem=378000M",
    )
    assert "--ntasks-per-node=1" not in sbatch


def test_multinode_total_ntasks_indivisible_or_one_rejected():
    # ntasks=1 across two nodes is not one task per node and cannot be
    # mistaken for a per-node count.
    mapped = _multi_node_ntasks_target(
        options={"ntasks": 1},
        mapping={"nodes": "nodes", "cpus-per-node": "cpus-per-task"},
    )
    with pytest.raises(ConfigError, match="divisible"):
        compute_plan(mapped, {"nodes": 2})
    default = _multi_node_ntasks_target(options={"ntasks": 1})
    plan = compute_plan(default, {"nodes": 2})
    with pytest.raises(ConfigError, match="divisible"):
        render_args(default, plan)


def test_multinode_total_ntasks_multiple_tasks_per_node_rejected():
    mapped = _multi_node_ntasks_target(
        options={"ntasks": 4},
        mapping={"nodes": "nodes", "cpus-per-node": "cpus-per-task"},
    )
    with pytest.raises(ConfigError, match="one task per node"):
        compute_plan(mapped, {"nodes": 2})
    default = _multi_node_ntasks_target(options={"ntasks": 4})
    plan = compute_plan(default, {"nodes": 2})
    with pytest.raises(ConfigError, match="multi-task layout"):
        render_args(default, plan)


def test_single_node_total_ntasks_semantics_unchanged():
    mapped = _multi_node_ntasks_target(
        options={"ntasks": 2},
        mapping={"nodes": "nodes", "cpus-per-node": "cpus-per-task"},
    )
    with pytest.raises(ConfigError, match="one task per node"):
        compute_plan(mapped, {"nodes": 1})
    default = _multi_node_ntasks_target(options={"ntasks": 2})
    plan = compute_plan(default, {"nodes": 1})
    with pytest.raises(ConfigError, match="multi-task layout"):
        render_args(default, plan)
